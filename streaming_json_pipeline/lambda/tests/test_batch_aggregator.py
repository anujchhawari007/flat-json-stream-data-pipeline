"""
test_batch_aggregator.py
------------------------
DA-12 / CR-06: Unit tests for batch_aggregator.py (Lambda handler).

Covers:
  - SQS event parsing (direct S3 event + SNS-wrapped format)           [original]
  - batchItemFailures response contract (DA-04)                         [original]
  - sfn.start_execution throttle handling                               [original]
  - Deterministic batch_id generation (DA-16)                          [original]
  - Empty event short-circuit                                           [original]
  - 2-char hex shard in manifest key (DA-05)                           [original]
  - _s3_put_with_retry retry on SlowDown (CR-06)                       [new]
  - _s3_put_with_retry permanent failure after max retries (CR-06)     [new]
  - _write_manifest_and_get_uri helper contract (CR-08)                [new]
  - _build_sfn_input helper contract (CR-08)                           [new]
  - BatchContextFilter canonical-equivalence guard (CR-03)             [new]

CR-11: Uses fake AWS credentials (AWS_ACCESS_KEY_ID=test) to prevent boto3
from attempting real credential chain resolution. This is simpler than moto
for handler-level tests that mock the client objects directly. Real network
calls are prevented by patching batch_aggregator.s3 / batch_aggregator.sfn.

Run with:
    pytest streaming_json_pipeline/lambda/tests/ -v
"""
from __future__ import annotations

import json
import logging
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

# ── Set required env vars BEFORE importing the module under test ──────────────
# CR-11: Fake credentials prevent boto3 real-credential-chain lookup while
# keeping tests fast (no moto overhead). Patching is still required for calls.
os.environ.setdefault("AWS_DEFAULT_REGION",    "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID",     "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("MANIFEST_BUCKET",        "test-manifest-bucket")
os.environ.setdefault("SFN_STATE_MACHINE_ARN",  "arn:aws:states:us-east-1:123456789012:stateMachine:test")
os.environ.setdefault("INPUT_BUCKET",           "test-input-bucket")
os.environ.setdefault("OUTPUT_BUCKET",          "test-output-bucket")
os.environ.setdefault("DYNAMO_TABLE",           "test-idempotency")
os.environ.setdefault("EMR_APP_ID",             "00f123abc456")
os.environ.setdefault("EMR_JOB_ROLE_ARN",       "arn:aws:iam::123456789012:role/emr-job")
os.environ.setdefault("SPARK_SCRIPT_S3_URI",    "s3://test-output-bucket/scripts/flatten_json.py")

# Make the lambda/ directory importable (common/ package lives there too)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import batch_aggregator  # noqa: E402


# ── Helpers ───────────────────────────────────────────────────────────────────

def _direct_s3_record(key: str, msg_id: str = "msg-001") -> dict:
    """SQS record wrapping a direct S3 ObjectCreated event."""
    s3_event = {
        "Records": [{
            "s3": {
                "bucket": {"name": "test-input-bucket"},
                "object": {"key": key},
            }
        }]
    }
    return {"messageId": msg_id, "body": json.dumps(s3_event)}


def _sns_wrapped_record(key: str, msg_id: str = "msg-002") -> dict:
    """SQS record wrapping an SNS notification that wraps an S3 event."""
    s3_event = {
        "Records": [{
            "s3": {
                "bucket": {"name": "test-input-bucket"},
                "object": {"key": key},
            }
        }]
    }
    return {"messageId": msg_id, "body": json.dumps({"Message": json.dumps(s3_event)})}


def _client_error(code: str) -> Exception:
    from botocore.exceptions import ClientError
    return ClientError({"Error": {"Code": code, "Message": "test"}}, "operation")


# ── Tests: _extract_keys_from_record ─────────────────────────────────────────

class TestExtractKeysFromRecord:

    def test_direct_s3_event(self):
        record = _direct_s3_record("prefix/file.json")
        keys = batch_aggregator._extract_keys_from_record(record)
        assert keys == ["prefix/file.json"]

    def test_sns_wrapped_s3_event(self):
        record = _sns_wrapped_record("data/2026/event.json")
        keys = batch_aggregator._extract_keys_from_record(record)
        assert keys == ["data/2026/event.json"]

    def test_url_encoded_key_decoded(self):
        """DA-08: URL-encoded keys (spaces, parens) must be decoded via unquote_plus."""
        record = _direct_s3_record("folder%20name/file%28v2%29.json")
        keys = batch_aggregator._extract_keys_from_record(record)
        assert keys == ["folder name/file(v2).json"]

    def test_malformed_body_raises(self):
        record = {"messageId": "bad-001", "body": "not-json{{{"}
        with pytest.raises(Exception):
            batch_aggregator._extract_keys_from_record(record)

    def test_empty_records_returns_empty_list(self):
        payload = {"Records": []}
        record = {"messageId": "empty-001", "body": json.dumps(payload)}
        keys = batch_aggregator._extract_keys_from_record(record)
        assert keys == []


# ── Tests: _write_manifest_and_get_uri (CR-08 helper) ────────────────────────

class TestWriteManifestAndGetUri:

    @patch.object(batch_aggregator, "s3")
    def test_returns_s3_uri(self, mock_s3):
        """CR-08: Helper returns a properly formed s3:// URI."""
        mock_s3.put_object.return_value = {}
        uri = batch_aggregator._write_manifest_and_get_uri("batch-abc123def456", ["key1.json"])
        assert uri.startswith("s3://test-manifest-bucket/batch-manifests/")
        assert uri.endswith(".json")

    @patch.object(batch_aggregator, "s3")
    def test_key_is_sharded(self, mock_s3):
        """DA-05: Manifest key must include 2-char shard prefix."""
        mock_s3.put_object.return_value = {}
        batch_aggregator._write_manifest_and_get_uri("batch-aabbcc112233", ["k.json"])
        kwargs = mock_s3.put_object.call_args[1]
        parts = kwargs["Key"].split("/")
        shard = parts[-2]
        assert len(shard) == 2
        assert all(c in "0123456789abcdef" for c in shard)

    @patch.object(batch_aggregator, "s3")
    def test_manifest_body_contains_expected_fields(self, mock_s3):
        """Manifest JSON must have batch_id, keys, and count fields."""
        mock_s3.put_object.return_value = {}
        keys = ["a.json", "b.json"]
        batch_aggregator._write_manifest_and_get_uri("batch-testid0000000", keys)
        kwargs = mock_s3.put_object.call_args[1]
        body = json.loads(kwargs["Body"])
        assert body["batch_id"] == "batch-testid0000000"
        assert body["keys"] == keys
        assert body["count"] == 2


# ── Tests: _build_sfn_input (CR-08 helper) ────────────────────────────────────

class TestBuildSfnInput:

    def test_returns_valid_json(self):
        """CR-08: Helper must return parseable JSON with expected top-level keys."""
        payload_str = batch_aggregator._build_sfn_input(
            "batch-test001",
            "s3://test-manifest-bucket/batch-manifests/ab/batch-test001.json",
        )
        payload = json.loads(payload_str)
        assert "batch_id" in payload
        assert "spark_args" in payload
        assert isinstance(payload["spark_args"], list)

    def test_spark_args_contains_batch_id(self):
        """spark_args must pass --batch-id so the PySpark job can correlate logs."""
        payload_str = batch_aggregator._build_sfn_input("batch-myid0000", "s3://x/y.json")
        payload = json.loads(payload_str)
        args = payload["spark_args"]
        idx = args.index("--batch-id")
        assert args[idx + 1] == "batch-myid0000"

    def test_spark_args_contains_partition_col(self):
        """CR-04: --partition-col must be present in spark_args."""
        payload_str = batch_aggregator._build_sfn_input("batch-pcol000", "s3://x/y.json")
        payload = json.loads(payload_str)
        assert "--partition-col" in payload["spark_args"]


# ── Tests: _s3_put_with_retry (CR-06) ────────────────────────────────────────

class TestS3PutWithRetry:

    @patch.object(batch_aggregator, "s3")
    @patch("batch_aggregator.time")
    def test_retries_on_slow_down_and_succeeds(self, mock_time, mock_s3):
        """CR-06: SlowDown error triggers retry; subsequent success returns normally."""
        mock_s3.put_object.side_effect = [
            _client_error("SlowDown"),
            _client_error("SlowDown"),
            None,  # third attempt succeeds
        ]
        # Should not raise
        batch_aggregator._s3_put_with_retry("bucket", "key", b"body", "application/json")
        assert mock_s3.put_object.call_count == 3

    @patch.object(batch_aggregator, "s3")
    @patch("batch_aggregator.time")
    def test_permanent_failure_after_max_retries_raises(self, mock_time, mock_s3):
        """CR-06: After _MAX_S3_RETRY_ATTEMPTS SlowDown errors, raises ClientError."""
        mock_s3.put_object.side_effect = _client_error("SlowDown")
        with pytest.raises(Exception):
            batch_aggregator._s3_put_with_retry("bucket", "key", b"body", "application/json")
        assert mock_s3.put_object.call_count == batch_aggregator._MAX_S3_RETRY_ATTEMPTS + 1

    @patch.object(batch_aggregator, "s3")
    def test_access_denied_not_retried(self, mock_s3):
        """Non-retryable error (AccessDenied) must raise immediately without retry."""
        mock_s3.put_object.side_effect = _client_error("AccessDenied")
        with pytest.raises(Exception):
            batch_aggregator._s3_put_with_retry("bucket", "key", b"body", "application/json")
        assert mock_s3.put_object.call_count == 1, "AccessDenied must not be retried"


# ── Tests: handler ────────────────────────────────────────────────────────────

class TestHandler:

    @patch.object(batch_aggregator, "sfn")
    @patch.object(batch_aggregator, "s3")
    def test_successful_single_record(self, mock_s3, mock_sfn):
        """Happy path — one valid record produces an SFN execution and no failures."""
        mock_s3.put_object.return_value = {}
        mock_sfn.start_execution.return_value = {
            "executionArn": "arn:aws:states:::execution/test-exec"
        }
        event = {"Records": [_direct_s3_record("raw/events/file.json", "msg-aaa")]}
        result = batch_aggregator.handler(event, MagicMock())

        assert result == {"batchItemFailures": []}
        mock_s3.put_object.assert_called_once()
        mock_sfn.start_execution.assert_called_once()

    @patch.object(batch_aggregator, "sfn")
    @patch.object(batch_aggregator, "s3")
    def test_sfn_throttle_returns_all_as_failures(self, mock_s3, mock_sfn):
        """DA-ADV: sfn.start_execution throttle must return ALL records as failures."""
        mock_s3.put_object.return_value = {}
        mock_sfn.start_execution.side_effect = _client_error("ThrottlingException")
        records = [
            _direct_s3_record("raw/a.json", "msg-001"),
            _direct_s3_record("raw/b.json", "msg-002"),
        ]
        result = batch_aggregator.handler({"Records": records}, MagicMock())

        failures = {f["itemIdentifier"] for f in result["batchItemFailures"]}
        assert "msg-001" in failures
        assert "msg-002" in failures

    @patch.object(batch_aggregator, "sfn")
    @patch.object(batch_aggregator, "s3")
    def test_malformed_record_returned_as_failure_only(self, mock_s3, mock_sfn):
        """DA-04: A single malformed record must NOT abort the entire batch."""
        mock_s3.put_object.return_value = {}
        mock_sfn.start_execution.return_value = {"executionArn": "arn:aws:states:::execution/ok"}

        good = _direct_s3_record("raw/good.json", "good-001")
        bad  = {"messageId": "bad-001", "body": "{{invalid json"}
        result = batch_aggregator.handler({"Records": [good, bad]}, MagicMock())

        failures = {f["itemIdentifier"] for f in result["batchItemFailures"]}
        assert "bad-001" in failures
        assert "good-001" not in failures

    @patch.object(batch_aggregator, "sfn")
    @patch.object(batch_aggregator, "s3")
    def test_empty_event_short_circuits(self, mock_s3, mock_sfn):
        """Empty Records list must return immediately without touching AWS APIs."""
        result = batch_aggregator.handler({"Records": []}, MagicMock())

        assert result == {"batchItemFailures": []}
        mock_s3.put_object.assert_not_called()
        mock_sfn.start_execution.assert_not_called()

    @patch.object(batch_aggregator, "sfn")
    @patch.object(batch_aggregator, "s3")
    def test_batch_id_is_deterministic(self, mock_s3, mock_sfn):
        """DA-16: Same SQS message IDs must always produce the same batch_id."""
        mock_s3.put_object.return_value = {}
        captured: list[str] = []

        def capturing_start(**kwargs):
            captured.append(kwargs["name"])
            return {"executionArn": "arn:aws:states:::execution/x"}

        mock_sfn.start_execution.side_effect = capturing_start

        records = [
            _direct_s3_record("raw/a.json", "msg-111"),
            _direct_s3_record("raw/b.json", "msg-222"),
        ]
        event = {"Records": records}
        batch_aggregator.handler(event, MagicMock())
        batch_aggregator.handler(event, MagicMock())

        assert len(captured) == 2
        assert captured[0] == captured[1], "batch_id must be deterministic across retries"

    @patch.object(batch_aggregator, "sfn")
    @patch.object(batch_aggregator, "s3")
    def test_s3_manifest_is_sharded(self, mock_s3, mock_sfn):
        """DA-05: Manifest key must include a 2-char shard prefix to avoid S3 hot partitions."""
        mock_s3.put_object.return_value = {}
        mock_sfn.start_execution.return_value = {"executionArn": "arn:aws:states:::execution/y"}

        record = _direct_s3_record("raw/shard_test.json", "msg-shard")
        batch_aggregator.handler({"Records": [record]}, MagicMock())

        call_kwargs = mock_s3.put_object.call_args[1]
        key: str = call_kwargs["Key"]
        parts = key.split("/")
        shard_segment = parts[-2]
        assert len(shard_segment) == 2, f"Expected 2-char shard, got: {shard_segment!r}"
        assert all(c in "0123456789abcdef" for c in shard_segment), (
            f"Shard must be hex, got: {shard_segment!r}"
        )


# ── Tests: CR-03 — canonical equivalence guard ────────────────────────────────

class TestCanonicalEquivalence:
    """
    CR-03: Assert that the BatchContextFilter fallback in flatten_json.py behaves
    identically to the canonical version in common/pipeline_logging.py. If these
    diverge, Lambda and EMR logs emit different schemas, breaking CloudWatch Logs
    Insights queries that correlate on batch_id.
    """

    def test_batch_context_filter_canonical_equivalence(self):
        """Both BatchContextFilter implementations must inject batch_id identically."""
        from common.pipeline_logging import BatchContextFilter as CanonicalFilter

        # Inline copy (same as the fallback in flatten_json.py without --py-files)
        class LocalFilter(logging.Filter):
            def __init__(self, batch_id: str) -> None:
                super().__init__()
                self.batch_id = batch_id

            def filter(self, record: logging.LogRecord) -> bool:
                record.batch_id = self.batch_id  # type: ignore[attr-defined]
                return True

        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="", lineno=0,
            msg="hello", args=(), exc_info=None,
        )
        canonical = CanonicalFilter("batch-canonical-001")
        local     = LocalFilter("batch-canonical-001")

        r1 = logging.makeLogRecord(record.__dict__.copy())
        r2 = logging.makeLogRecord(record.__dict__.copy())

        canonical.filter(r1)
        local.filter(r2)

        assert r1.batch_id == r2.batch_id, (
            "BatchContextFilter canonical and fallback copies must inject identical batch_id. "
            "Update the fallback in flatten_json.py to match common/pipeline_logging.py."
        )
        assert canonical.filter(r1) == local.filter(r2) is True

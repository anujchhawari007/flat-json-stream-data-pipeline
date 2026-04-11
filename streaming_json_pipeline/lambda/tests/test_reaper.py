"""
test_reaper.py
--------------
CR-06: Unit tests for reaper.py — previously had zero coverage.

Tests cover:
  - Happy path: stale PROCESSING item → SQS sent → UpdateItem called
  - ConditionalCheckFailedException on UpdateItem → logged, not counted as error
  - SQS failure → item NOT marked FAILED (continue loop so next cycle retries)
  - Pagination: LastEvaluatedKey present → next query page fetched
  - CR-02: Query page ClientError → errors+1, still returns summary (not raises)
  - CR-04: Validated STALE_THRESHOLD_MINUTES startup guard (tested via env)
  - CR-09: FileStatus constants used (not bare strings)

Run with:
    pytest streaming_json_pipeline/lambda/tests/test_reaper.py -v
"""
from __future__ import annotations

import json
import os
import sys
import importlib
from datetime import datetime, timedelta, timezone
from types import ModuleType
from unittest.mock import MagicMock, call, patch

import pytest

# ── Set required env vars BEFORE importing the module under test ──────────────
os.environ.setdefault("AWS_DEFAULT_REGION",    "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID",     "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("DYNAMO_TABLE",          "test-idempotency")
os.environ.setdefault("RECOVERY_QUEUE_URL",    "https://sqs.us-east-1.amazonaws.com/123/test-recovery")
os.environ.setdefault("INPUT_BUCKET",          "test-input-bucket")
os.environ.setdefault("STALE_THRESHOLD_MINUTES", "30")

# Make the lambda/ directory importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import reaper  # noqa: E402
from common.constants import FileStatus  # noqa: E402


# ── Helpers ───────────────────────────────────────────────────────────────────

def _stale_item(file_hash: str = "abc123", minutes_ago: int = 45) -> dict:
    """Build a DynamoDB item that looks stale (claimed > threshold minutes ago)."""
    claimed_at = (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat()
    return {
        "file_hash": file_hash,
        "s3_uri":    f"s3://test-input-bucket/raw/{file_hash}.json",
        "batch_id":  "batch-old001",
        "claimed_at": claimed_at,
        "status":    FileStatus.PROCESSING,
    }


def _dynamo_response(items: list[dict], last_key: dict | None = None) -> dict:
    resp = {"Items": items, "Count": len(items)}
    if last_key:
        resp["LastEvaluatedKey"] = last_key
    return resp


def _client_error(code: str) -> Exception:
    from botocore.exceptions import ClientError
    return ClientError({"Error": {"Code": code, "Message": "test"}}, "operation")


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestReaperHandler:

    @patch.object(reaper, "_sqs")
    @patch.object(reaper, "_dynamo")
    def test_happy_path_single_stale_item(self, mock_dynamo, mock_sqs):
        """Stale PROCESSING item → published to SQS → marked FAILED in DynamoDB."""
        item = _stale_item("hash-001")
        mock_table = MagicMock()
        mock_table.query.return_value = _dynamo_response([item])
        mock_table.update_item.return_value = {}
        mock_dynamo.Table.return_value = mock_table
        mock_sqs.send_message.return_value = {}

        result = reaper.handler({}, MagicMock())

        assert result["stale"] == 1
        assert result["resent"] == 1
        assert result["errors"] == 0

        # Verify SQS was called with the correct s3_uri
        mock_sqs.send_message.assert_called_once()
        call_kwargs = mock_sqs.send_message.call_args[1]
        assert call_kwargs["MessageBody"] == item["s3_uri"]
        assert call_kwargs["MessageAttributes"]["source"]["StringValue"] == "reaper"

        # Verify DynamoDB UpdateItem was called with ConditionExpression
        mock_table.update_item.assert_called_once()
        update_kwargs = mock_table.update_item.call_args[1]
        assert update_kwargs["Key"] == {"file_hash": "hash-001"}
        assert ":failed" in update_kwargs["ExpressionAttributeValues"]
        assert update_kwargs["ExpressionAttributeValues"][":failed"] == FileStatus.FAILED
        assert "ConditionExpression" in update_kwargs, "UpdateItem must be conditional"

    @patch.object(reaper, "_sqs")
    @patch.object(reaper, "_dynamo")
    def test_conditional_check_failed_is_not_an_error(self, mock_dynamo, mock_sqs):
        """
        ConditionalCheckFailedException on UpdateItem means another concurrent
        reaper already handled this item — should log and skip, NOT increment errors.
        """
        item = _stale_item("hash-concurrent")
        mock_table = MagicMock()
        mock_table.query.return_value = _dynamo_response([item])
        mock_table.update_item.side_effect = _client_error("ConditionalCheckFailedException")
        mock_dynamo.Table.return_value = mock_table
        mock_sqs.send_message.return_value = {}

        result = reaper.handler({}, MagicMock())

        assert result["errors"] == 0, "ConditionalCheckFailedException must NOT increment errors"
        assert result["resent"] == 1, "SQS publish should still have succeeded"

    @patch.object(reaper, "_sqs")
    @patch.object(reaper, "_dynamo")
    def test_sqs_failure_skips_mark_failed(self, mock_dynamo, mock_sqs):
        """
        When SQS send_message fails, the item must NOT be marked FAILED in DynamoDB.
        The next reaper cycle must be able to retry publishing the item.
        """
        item = _stale_item("hash-sqs-fail")
        mock_table = MagicMock()
        mock_table.query.return_value = _dynamo_response([item])
        mock_dynamo.Table.return_value = mock_table
        mock_sqs.send_message.side_effect = _client_error("ServiceUnavailable")

        result = reaper.handler({}, MagicMock())

        assert result["errors"] == 1
        assert result["resent"] == 0
        # Most importantly: update_item must NOT have been called
        mock_table.update_item.assert_not_called()

    @patch.object(reaper, "_sqs")
    @patch.object(reaper, "_dynamo")
    def test_pagination_fetches_all_pages(self, mock_dynamo, mock_sqs):
        """LastEvaluatedKey in response triggers a second Query page."""
        page1_item = _stale_item("hash-page1")
        page2_item = _stale_item("hash-page2")
        last_key   = {"file_hash": "hash-page1", "status": "PROCESSING"}

        mock_table = MagicMock()
        mock_table.query.side_effect = [
            _dynamo_response([page1_item], last_key=last_key),
            _dynamo_response([page2_item]),
        ]
        mock_table.update_item.return_value = {}
        mock_dynamo.Table.return_value = mock_table
        mock_sqs.send_message.return_value = {}

        result = reaper.handler({}, MagicMock())

        assert result["stale"] == 2
        assert result["resent"] == 2
        assert mock_table.query.call_count == 2

        # Second call must include ExclusiveStartKey from page 1
        second_call_kwargs = mock_table.query.call_args_list[1][1]
        assert "ExclusiveStartKey" in second_call_kwargs

    @patch.object(reaper, "_sqs")
    @patch.object(reaper, "_dynamo")
    def test_query_error_increments_errors_and_returns_summary(self, mock_dynamo, mock_sqs):
        """
        CR-02: A DynamoDB Query ClientError must NOT raise or return early without
        a summary. Instead: errors+=1, break pagination loop, return counts.
        """
        mock_table = MagicMock()
        mock_table.query.side_effect = _client_error("ProvisionedThroughputExceededException")
        mock_dynamo.Table.return_value = mock_table

        result = reaper.handler({}, MagicMock())

        assert result["errors"] == 1
        assert result["stale"] == 0
        assert result["resent"] == 0
        # Must return a dict — not raise, not return None
        assert isinstance(result, dict)

    @patch.object(reaper, "_sqs")
    @patch.object(reaper, "_dynamo")
    def test_empty_result_returns_zero_counts(self, mock_dynamo, mock_sqs):
        """No stale items → all counts zero, no SQS or DynamoDB writes."""
        mock_table = MagicMock()
        mock_table.query.return_value = _dynamo_response([])
        mock_dynamo.Table.return_value = mock_table

        result = reaper.handler({}, MagicMock())

        assert result == {"stale": 0, "resent": 0, "errors": 0}
        mock_sqs.send_message.assert_not_called()
        mock_table.update_item.assert_not_called()


class TestReaperStartupValidation:

    def test_invalid_threshold_string_raises_runtime_error(self):
        """
        CR-04: STALE_THRESHOLD_MINUTES='' must raise RuntimeError at import time,
        not an opaque ValueError later during execution.
        """
        original = os.environ.get("STALE_THRESHOLD_MINUTES")
        os.environ["STALE_THRESHOLD_MINUTES"] = "not_a_number"
        try:
            # Force reimport to trigger module-level validation
            if "reaper" in sys.modules:
                del sys.modules["reaper"]
            with pytest.raises(RuntimeError, match="STALE_THRESHOLD_MINUTES"):
                import reaper as _  # noqa: F401
        finally:
            # Restore so subsequent tests work
            if original is not None:
                os.environ["STALE_THRESHOLD_MINUTES"] = original
            else:
                os.environ.pop("STALE_THRESHOLD_MINUTES", None)
            # Re-import the valid version
            if "reaper" in sys.modules:
                del sys.modules["reaper"]
            os.environ.setdefault("STALE_THRESHOLD_MINUTES", "30")
            import reaper as _reaper  # noqa: F401
            sys.modules["reaper"] = _reaper

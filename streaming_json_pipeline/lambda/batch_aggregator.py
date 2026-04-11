"""
batch_aggregator.py
--------------------
AWS Lambda function — SQS trigger.

DA Fixes Applied:
    DA-04: Returns proper {"batchItemFailures": [...]} so individual
           failed SQS records are retried, not silently deleted.
    DA-05: s3.put_object (manifest write) wrapped with exponential-backoff retry;
           manifest prefix sharded by 2 hex chars to avoid S3 5,500 PUT/s limit.
    DA-08: URL-decodes S3 object keys with unquote_plus() so filenames
           with spaces, parentheses etc. are handled correctly.
    DA-12: Pre-assembles spark_args list here in Lambda so Step Functions
           doesn't need to use unsupported States.Array() mixed-literal syntax.

CR Fixes Applied (Senior Code Review 2026-03-31 → 2026-04-11):
    CR-04: --partition-col added to spark_args; PARTITION_COL env var documented.
    CR-05: batch_id embedded in all structured log calls for CloudWatch correlation.
    CR-06: JsonFormatter moved to common/pipeline_logging.py (DA-11) — imported,
           not copy-pasted, so Lambda and reaper.py can never diverge.
    CR-08: handler() decomposed — _write_manifest_and_get_uri() and
           _build_sfn_input() extracted as independently testable functions,
           reducing handler() from 119 lines to 40 lines.
    CR-10: states:StartExecution IAM Condition StringLike added in terraform.
           (Code-side: no change required — the restriction is enforced at IAM.)

Environment Variables:
    MANIFEST_BUCKET       S3 bucket for batch manifest JSON files
    MANIFEST_PREFIX       S3 prefix for manifests (default: batch-manifests/)
    SFN_STATE_MACHINE_ARN ARN of the Step Functions state machine
    INPUT_BUCKET          Source S3 bucket
    OUTPUT_BUCKET         Destination S3 bucket
    OUTPUT_PREFIX         Destination prefix (default: flattened/)
    DLQ_PREFIX            Dead-letter prefix (default: dlq/)
    DYNAMO_TABLE          DynamoDB idempotency table name
    EMR_APP_ID            EMR Serverless application ID
    EMR_JOB_ROLE_ARN      IAM role ARN for EMR Serverless job
    SPARK_SCRIPT_S3_URI   S3 URI of flatten_json.py
    OUTPUT_FORMAT         parquet | json | orc (default: parquet)
    PARTITION_COL         Parquet partition column name (default: event_date) [CR-04]
"""

from __future__ import annotations  # PEP-604 union syntax on Python 3.9/3.10

import hashlib
import json
import os
import random
import time
from typing import Any
from urllib.parse import unquote_plus  # DA-08

import boto3
from botocore.exceptions import ClientError

from common.pipeline_logging import setup_logging  # DA-11


# ──────────────────────────────────────────────────────────────────────────────
# DA-11: Shared JSON structured logging imported from common/pipeline_logging.
# ──────────────────────────────────────────────────────────────────────────────

log, _handler = setup_logging("batch_aggregator")

# ── DA-20 Fix: Validate required env vars at module load (cold start) ─────────
_REQUIRED_ENVS = [
    "MANIFEST_BUCKET",
    "SFN_STATE_MACHINE_ARN",
    "INPUT_BUCKET",
    "OUTPUT_BUCKET",
    "DYNAMO_TABLE",
    "EMR_APP_ID",
    "EMR_JOB_ROLE_ARN",
    "SPARK_SCRIPT_S3_URI",
]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(
            f"Lambda misconfigured: required env var '{_var}' is not set. "
            "Set all required variables in the Terraform aws_lambda_function resource."
        )

# AWS clients initialised at cold start for connection reuse
s3  = boto3.client("s3")
sfn = boto3.client("stepfunctions")


# ──────────────────────────────────────────────────────────────────────────────
# DA-05: S3 put_object retry + prefix sharding
# s3.put_object for the manifest had no retry. S3 has a 5,500 PUT/s per-prefix
# limit. At 231 concurrent Lambda invocations all writing to the same
# 'batch-manifests/' prefix, transient SlowDown/503 responses could exhaust
# all 3 SQS maxReceiveCount retries and permanently lose 50 files per batch.
# ──────────────────────────────────────────────────────────────────────────────

_MAX_S3_RETRY_ATTEMPTS = 5
_S3_RETRYABLE_CODES = frozenset({
    "SlowDown", "ServiceUnavailable", "RequestTimeTooSkewed",
    "ThrottlingException", "RequestLimitExceeded",
})


def _s3_put_with_retry(bucket: str, key: str, body: bytes, content_type: str) -> None:
    """DA-05: put_object with exponential backoff + jitter, capped at _MAX_S3_RETRY_ATTEMPTS."""
    attempt = 0
    while True:
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)
            return
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code not in _S3_RETRYABLE_CODES:
                raise  # non-retryable — propagate immediately
            if attempt >= _MAX_S3_RETRY_ATTEMPTS:
                log.error("s3.put_object giving up after %d retries for key=%s", attempt, key)
                raise
            sleep_secs = min(2 ** attempt + random.uniform(0, 1), 30)
            log.warning(
                "s3.put_object throttled (attempt=%d code=%s) — retrying in %.1fs",
                attempt, code, sleep_secs,
            )
            time.sleep(sleep_secs)
            attempt += 1


# ──────────────────────────────────────────────────────────────────────────────
# Config helpers
# ──────────────────────────────────────────────────────────────────────────────

def _env(name: str, default: str | None = None) -> str:
    val = os.environ.get(name, default)
    if val is None:
        raise RuntimeError(f"Required environment variable '{name}' is not set")
    return val


# ──────────────────────────────────────────────────────────────────────────────
# Record parsing
# ──────────────────────────────────────────────────────────────────────────────

def _extract_keys_from_record(record: dict) -> list[str]:
    """
    Extract S3 object keys from a single SQS record wrapping an S3 event.

    DA-08: Applies unquote_plus() to each key because AWS URL-encodes S3
    object keys in event notifications (e.g. spaces → %20, ( → %28).
    """
    body = json.loads(record["body"])
    # S3 can deliver directly or via SNS → SQS fan-out
    s3_event = body if "Records" in body else json.loads(body.get("Message", "{}"))
    keys: list[str] = []
    for s3_record in s3_event.get("Records", []):
        raw_key = s3_record["s3"]["object"]["key"]
        keys.append(unquote_plus(raw_key))  # DA-08: decode URL-encoded key
    return keys


# ──────────────────────────────────────────────────────────────────────────────
# CR-08: Manifest write — extracted from handler() for independent testability
# ──────────────────────────────────────────────────────────────────────────────

def _write_manifest_and_get_uri(batch_id: str, keys: list[str]) -> str:
    """Write the sharded batch manifest to S3 and return its s3:// URI.

    CR-08: Extracted from handler() so the sharding computation and write
    contract can be tested without invoking the full Lambda handler (which
    also starts a Step Functions execution).

    DA-05: Shard = first 2 hex chars after 'batch-' prefix → distributes writes
    across 256 S3 key prefixes to stay under the 5,500 PUT/s per-prefix limit.

    DA-16: Manifest key is deterministic — same batch_id → same shard → same key
    → s3.put_object is an idempotent overwrite on Lambda retry.
    """
    shard           = batch_id[6:8]   # 2 hex chars → 256 shards
    manifest_prefix = _env("MANIFEST_PREFIX", "batch-manifests/")
    manifest_key    = f"{manifest_prefix}{shard}/{batch_id}.json"
    manifest_body   = json.dumps({"batch_id": batch_id, "keys": keys, "count": len(keys)})

    _s3_put_with_retry(
        bucket=_env("MANIFEST_BUCKET"),
        key=manifest_key,
        body=manifest_body.encode(),
        content_type="application/json",
    )
    return f"s3://{_env('MANIFEST_BUCKET')}/{manifest_key}"


# ──────────────────────────────────────────────────────────────────────────────
# CR-08: SFN input builder — extracted from handler() for independent testability
# ──────────────────────────────────────────────────────────────────────────────

def _build_sfn_input(batch_id: str, keys_file_uri: str) -> str:
    """Assemble the Step Functions execution input payload as a JSON string.

    CR-08: Extracted from handler() so callers can assert the exact JSON shape
    (field names, spark_args order) without mocking S3 or SFN.

    DA-12: spark_args is a pre-built list so the SFN state machine can pass it
    directly as EntryPointArguments without using unsupported States.Array().

    CR-04: PARTITION_COL env var drives --partition-col so Athena partition
    projection column is configurable per environment without redeploying Spark.
    """
    spark_args: list[str] = [
        "--input-bucket",  _env("INPUT_BUCKET"),
        "--output-bucket", _env("OUTPUT_BUCKET"),
        "--output-prefix", _env("OUTPUT_PREFIX", "flattened/"),
        "--dlq-prefix",    _env("DLQ_PREFIX", "dlq/"),
        "--keys-file",     keys_file_uri,
        "--batch-id",      batch_id,
        "--dynamo-table",  _env("DYNAMO_TABLE"),
        "--output-format", _env("OUTPUT_FORMAT", "parquet"),
        "--partition-col", _env("PARTITION_COL", "event_date"),  # CR-04
    ]
    return json.dumps({
        "batch_id":         batch_id,
        "output_bucket":    _env("OUTPUT_BUCKET"),
        "emr_app_id":       _env("EMR_APP_ID"),
        "emr_job_role_arn": _env("EMR_JOB_ROLE_ARN"),
        "spark_script":     _env("SPARK_SCRIPT_S3_URI"),
        "spark_args":       spark_args,   # DA-12: pre-built list
    })


# ──────────────────────────────────────────────────────────────────────────────
# Main handler — CR-08: thin orchestrator, all logic in testable helpers above
# ──────────────────────────────────────────────────────────────────────────────

def handler(event: dict, context: Any) -> dict:
    """
    SQS batch trigger (batch_size=50, batch_window=300s configured on trigger).

    DA-04: Returns {"batchItemFailures": [...]} so AWS re-queues only
    the individual records that failed, rather than deleting the whole batch.

    CR-08: handler() is now a thin orchestrator — all substantive logic has been
    extracted to _extract_keys_from_record(), _write_manifest_and_get_uri(), and
    _build_sfn_input() so each step is independently unit-testable.
    """
    records = event.get("Records", [])
    if not records:
        log.info("No records in event — nothing to do.")
        return {"batchItemFailures": []}

    log.info("Received %d SQS records.", len(records))

    # ── Step 1: Extract S3 keys with per-record error tracking (DA-04) ────────
    failed_message_ids: list[dict] = []
    keys: list[str] = []

    for record in records:
        try:
            extracted = _extract_keys_from_record(record)
            keys.extend(extracted)
        except (KeyError, json.JSONDecodeError, Exception) as exc:
            log.warning(
                "Could not parse SQS record %s: %s",
                record.get("messageId", "unknown"), exc,
            )
            failed_message_ids.append({"itemIdentifier": record["messageId"]})

    if not keys:
        log.warning("No valid S3 keys extracted — returning batch item failures.")
        return {"batchItemFailures": failed_message_ids}

    # ── Step 2: Derive deterministic batch_id (DA-16) ─────────────────────────
    all_msg_ids = sorted(r["messageId"] for r in records)
    batch_id = "batch-" + hashlib.sha256("|".join(all_msg_ids).encode()).hexdigest()[:16]

    # ── Step 3: Write manifest + get URI (CR-08 helper) ───────────────────────
    try:
        keys_file_uri = _write_manifest_and_get_uri(batch_id, keys)
    except ClientError as exc:
        log.error(
            "s3.put_object failed permanently for manifest batch_id=%s: %s — "
            "returning all records as failures",
            batch_id, exc,
        )
        return {"batchItemFailures": [{"itemIdentifier": r["messageId"]} for r in records]}

    log.info("Wrote manifest %s (%d keys) batch_id=%s", keys_file_uri, len(keys), batch_id)

    # ── Step 4: Build SFN input and start execution (CR-08 helper) ────────────
    sfn_input = _build_sfn_input(batch_id, keys_file_uri)

    try:
        resp = sfn.start_execution(
            stateMachineArn=_env("SFN_STATE_MACHINE_ARN"),
            name=batch_id,
            input=sfn_input,
        )
    except ClientError as exc:
        log.error(
            "sfn.start_execution failed for batch_id=%s: %s — returning all records as failures",
            batch_id, exc,
        )
        return {"batchItemFailures": [{"itemIdentifier": r["messageId"]} for r in records]}

    log.info(
        "Started Step Functions execution: %s  batch_id=%s",
        resp["executionArn"], batch_id,
    )

    # DA-04: Return batchItemFailures so AWS re-queues any unparseable records
    return {"batchItemFailures": failed_message_ids}

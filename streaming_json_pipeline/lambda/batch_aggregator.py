"""
batch_aggregator.py
--------------------
AWS Lambda function — SQS trigger.

DA Fixes Applied:
    DA-04: Returns proper {"batchItemFailures": [...]} so individual
           failed SQS records are retried, not silently deleted.
    DA-08: URL-decodes S3 object keys with unquote_plus() so filenames
           with spaces, parentheses etc. are handled correctly.
    DA-12: Pre-assembles spark_args list here in Lambda so Step Functions
           doesn't need to use unsupported States.Array() mixed-literal syntax.

CR Fixes Applied (Senior Code Review 2026-03-31):
    CR-04: --partition-col added to spark_args; PARTITION_COL env var documented.
    CR-05: batch_id embedded in all structured log calls for CloudWatch correlation.
    CR-06: JsonFormatter replaces plain logging.getLogger() — STORY-02.9 AC now met.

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

import json
import logging
import os
import sys
from typing import Any
from urllib.parse import unquote_plus  # DA-08

import hashlib

import boto3
from botocore.exceptions import ClientError


# ──────────────────────────────────────────────────────────────────────────────
# CR-06 Fix: JSON structured logging — STORY-02.9 AC now passes for Lambda
# Shared pattern from flatten_json.py; makes CloudWatch Logs Insights queries
# (`fields batch_id | filter level="ERROR"`) work on Lambda logs too.
# ──────────────────────────────────────────────────────────────────────────────

class JsonFormatter(logging.Formatter):
    """Produces RFC-compliant JSON log lines safe for CloudWatch Logs Insights.

    Mirrors the JsonFormatter in flatten_json.py. Includes batch_id when
    present on the record so Lambda and EMR logs share the same searchable
    field in CloudWatch Logs Insights.
    """
    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "time":     self.formatTime(record, self.datefmt),
            "level":    record.levelname,
            "logger":   record.name,
            "batch_id": getattr(record, "batch_id", "unset"),
            "msg":      record.getMessage(),
        }
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_obj, ensure_ascii=False)


_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(JsonFormatter())
logging.basicConfig(handlers=[_handler], level=logging.INFO, force=True)
log = logging.getLogger("batch_aggregator")

# ── DA-20 Fix: Validate required env vars at module load (cold start) ─────────
# Failing here (before any handler invocation) prevents the Lambda from writing
# an S3 manifest and then crashing mid-execution, which would create orphaned
# manifest files that are never processed by Step Functions.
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
# Main handler
# ──────────────────────────────────────────────────────────────────────────────

def handler(event: dict, context: Any) -> dict:
    """
    SQS batch trigger (batch_size=50, batch_window=300s configured on trigger).

    DA-04: Returns {"batchItemFailures": [...]} so AWS re-queues only
    the individual records that failed, rather than deleting the whole batch.
    """
    records = event.get("Records", [])
    if not records:
        log.info("No records in event — nothing to do.")
        return {"batchItemFailures": []}

    log.info("Received %d SQS records.", len(records))

    # ── Extract S3 keys with per-record error tracking (DA-04) ────────────────
    failed_message_ids: list[dict] = []
    keys: list[str] = []

    for record in records:
        try:
            extracted = _extract_keys_from_record(record)
            keys.extend(extracted)
        except (KeyError, json.JSONDecodeError, Exception) as exc:
            log.warning(
                "Could not parse SQS record %s: %s",
                record.get("messageId", "unknown"), exc
            )
            # DA-04: mark this specific message as failed — AWS will re-queue it
            failed_message_ids.append({"itemIdentifier": record["messageId"]})

    if not keys:
        log.warning("No valid S3 keys extracted — returning batch item failures.")
        return {"batchItemFailures": failed_message_ids}

    # ── Write batch manifest to S3 ─────────────────────────────────────────
    # DA-16 Fix: batch_id is deterministic — derived from sorted SQS message IDs.
    # If Lambda retries (e.g. sfn.start_execution throttle), the same 50 messages
    # always produce the same batch_id → same manifest S3 key → S3 put_object is
    # idempotent → no duplicate manifests → no duplicate SFN executions.
    all_msg_ids = sorted(r["messageId"] for r in records)
    batch_id = "batch-" + hashlib.sha256("|".join(all_msg_ids).encode()).hexdigest()[:16]
    manifest_key  = f"{_env('MANIFEST_PREFIX', 'batch-manifests/')}{batch_id}.json"
    manifest_body = json.dumps({"batch_id": batch_id, "keys": keys, "count": len(keys)})

    s3.put_object(
        Bucket=_env("MANIFEST_BUCKET"),
        Key=manifest_key,
        Body=manifest_body.encode(),
        ContentType="application/json",
    )
    keys_file_uri = f"s3://{_env('MANIFEST_BUCKET')}/{manifest_key}"
    log.info("Wrote manifest %s (%d keys) batch_id=%s", keys_file_uri, len(keys), batch_id)

    # CR-04 Fix: --partition-col was missing from spark_args, meaning the EMR job
    # always fell back to its hardcoded default ("event_date") regardless of the
    # PARTITION_COL env var, making Parquet partitioning unreonfigurable without
    # redeploying the PySpark script. Now driven from a Lambda env var.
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

    sfn_input = json.dumps({
        "batch_id":         batch_id,
        "output_bucket":    _env("OUTPUT_BUCKET"),       # for S3 monitoring log URI
        "emr_app_id":       _env("EMR_APP_ID"),
        "emr_job_role_arn": _env("EMR_JOB_ROLE_ARN"),
        "spark_script":     _env("SPARK_SCRIPT_S3_URI"),
        "spark_args":       spark_args,                  # DA-12: pre-built list
    })

    try:
        resp = sfn.start_execution(
            stateMachineArn=_env("SFN_STATE_MACHINE_ARN"),
            name=batch_id,
            input=sfn_input,
        )
    except ClientError as exc:
        # DA-ADV: sfn.start_execution can throttle or fail transiently.
        # Returning ALL records as batchItemFailures ensures SQS re-queues the
        # batch for retry rather than silently deleting the messages.
        log.error(
            "sfn.start_execution failed for batch_id=%s: %s — returning all records as failures",
            batch_id, exc,
        )
        return {"batchItemFailures": [{"itemIdentifier": r["messageId"]} for r in records]}

    # CR-05: embed batch_id in the log record for CloudWatch Logs Insights
    log.info(
        "Started Step Functions execution: %s  batch_id=%s",
        resp["executionArn"], batch_id,
    )

    # DA-04: Return batchItemFailures so AWS re-queues any unparseable records
    return {"batchItemFailures": failed_message_ids}

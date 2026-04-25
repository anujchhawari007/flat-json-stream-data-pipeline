"""
transformer/handler.py
-----------------------
AWS Lambda function — SQS trigger.

Triggered by SQS events, each of which wraps an S3 ObjectCreated notification.
For every S3 object:
  1. Downloads the JSON file from the source S3 bucket.
  2. Flattens nested JSON to a single-level dict using json_flattener.py.
  3. Writes the transformed JSON to the destination S3 bucket.
  4. Emits CloudWatch custom metrics for monitoring.

Scale design (1M+ files/hour):
  - SQS batch_size=10, batching_window=5s: ~28 concurrent Lambda invocations
    at steady-state 278 files/second throughput.
  - reserved_concurrent_executions=500: headroom for burst traffic without
    consuming the account-level Lambda concurrency limit.
  - SQS visibility_timeout = 6 × lambda_timeout: prevents the same message
    from being re-delivered while Lambda is still processing it.
  - batchItemFailures: only failed SQS records are re-queued, not the whole
    batch — at 1M files/hour a whole-batch retry wastes significant throughput.

Error handling:
  - Per-record try/except: each S3 file is processed independently.
  - Failed message IDs returned in batchItemFailures for selective SQS retry.
  - After max_receive_count (3) failed retries, SQS routes to the DLQ.
  - S3 PutObject failures use exponential backoff before failing the record.

Environment Variables (injected by CDK stack at deploy time):
  SOURCE_BUCKET       S3 bucket to read JSON files from.
  DEST_BUCKET         S3 bucket to write flattened JSON to.
  OUTPUT_PREFIX       S3 prefix for output files (default: "flattened/").
  ENVIRONMENT         Deployment environment name (prod/staging/dev).
  LOG_LEVEL           Python logging level (default: INFO).
  FLATTEN_SEPARATOR   Key separator for flattened fields (default: "_").
  FLATTEN_MAX_DEPTH   Maximum recursion depth for flattening (default: 20).
"""
from __future__ import annotations

import json
import logging
import os
import random
import sys
import time
from typing import Any
from urllib.parse import unquote_plus  # DA-08 equivalent: S3 keys are URL-encoded in events

import boto3
from botocore.exceptions import ClientError

from json_flattener import add_pipeline_metadata, flatten_json


# ──────────────────────────────────────────────────────────────────────────────
# Structured JSON logging — mirrors JsonFormatter in common/pipeline_logging.py.
# Inline here (not imported) because Lambda packages are self-contained; sharing
# a module would require a Lambda layer or complex packaging.
# ──────────────────────────────────────────────────────────────────────────────

class _JsonFormatter(logging.Formatter):
    """RFC-compliant JSON log lines for CloudWatch Logs Insights queries."""

    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "time":       self.formatTime(record, self.datefmt),
            "level":      record.levelname,
            "logger":     record.name,
            "request_id": getattr(record, "request_id", "unset"),
            "msg":        record.getMessage(),
        }
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_obj, ensure_ascii=False)


def _setup_logging(name: str) -> tuple[logging.Logger, logging.StreamHandler]:
    handler: logging.StreamHandler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    level = getattr(logging, os.environ.get("LOG_LEVEL", "INFO").upper(), logging.INFO)
    logging.basicConfig(handlers=[handler], level=level, force=True)
    return logging.getLogger(name), handler


log, _log_handler = _setup_logging("transformer")


# ──────────────────────────────────────────────────────────────────────────────
# Validate required environment variables at cold start.
# Fail loudly here rather than silently at record-processing time.
# ──────────────────────────────────────────────────────────────────────────────

_REQUIRED_ENVS = ["SOURCE_BUCKET", "DEST_BUCKET"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(
            f"Lambda misconfigured: required env var '{_var}' is not set. "
            "Set all required variables in the CDK JsonPipelineStack."
        )

SOURCE_BUCKET: str = os.environ["SOURCE_BUCKET"]
DEST_BUCKET: str = os.environ["DEST_BUCKET"]
OUTPUT_PREFIX: str = os.environ.get("OUTPUT_PREFIX", "flattened/")
ENVIRONMENT: str = os.environ.get("ENVIRONMENT", "unknown")

# Flattening configuration (passed from CDK context via environment variables)
FLATTEN_SEPARATOR: str = os.environ.get("FLATTEN_SEPARATOR", "_")
FLATTEN_MAX_DEPTH: int = int(os.environ.get("FLATTEN_MAX_DEPTH", "20"))


# ──────────────────────────────────────────────────────────────────────────────
# AWS clients — created once at cold start, reused across warm invocations.
# Connection pooling via boto3's built-in urllib3 pool significantly reduces
# per-invocation latency when Lambda is warm.
# ──────────────────────────────────────────────────────────────────────────────

s3_client = boto3.client("s3")
cw_client = boto3.client("cloudwatch")


# ──────────────────────────────────────────────────────────────────────────────
# S3 PutObject with exponential backoff + jitter.
# Mirrors _s3_put_with_retry() in batch_aggregator.py.
# Retries on: SlowDown (S3 throttle), ServiceUnavailable, ThrottlingException.
# ──────────────────────────────────────────────────────────────────────────────

_RETRYABLE_ERRORS = frozenset(["SlowDown", "ServiceUnavailable", "ThrottlingException"])
_MAX_PUT_RETRIES = 3


def _s3_put_with_retry(
    bucket: str,
    key: str,
    body: bytes,
    content_type: str = "application/json",
) -> None:
    """Write body to S3 with exponential backoff on throttle errors.

    Args:
        bucket:       Target S3 bucket name.
        key:          Target object key.
        body:         Raw bytes to write.
        content_type: MIME type for the S3 object.

    Raises:
        ClientError: If all retries are exhausted or the error is not retryable.
    """
    base_delay = 1.0  # seconds
    for attempt in range(_MAX_PUT_RETRIES):
        try:
            s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=body,
                ContentType=content_type,
            )
            return  # success — exit retry loop
        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            if error_code not in _RETRYABLE_ERRORS or attempt == _MAX_PUT_RETRIES - 1:
                raise  # non-retryable or final attempt — propagate
            # Exponential backoff with full jitter (avoids thundering herd)
            delay = base_delay * (2 ** attempt) * random.uniform(0.5, 1.5)
            log.warning(
                "S3 PutObject throttled; retrying",
                extra={
                    "bucket": bucket,
                    "key": key,
                    "attempt": attempt + 1,
                    "delay_s": round(delay, 2),
                    "error_code": error_code,
                },
            )
            time.sleep(delay)


# ──────────────────────────────────────────────────────────────────────────────
# CloudWatch metrics emission.
# Mirrors _emit_metrics() in flatten_json.py (PySpark pipeline).
# ──────────────────────────────────────────────────────────────────────────────

_METRIC_NAMESPACE = "JsonPipeline"


def _emit_metrics(
    processed: int,
    failed: int,
    transform_ms: float,
    environment: str,
) -> None:
    """Publish custom CloudWatch metrics for the current Lambda invocation.

    Metrics:
        FilesTransformed     — count of successfully processed files.
        FilesFailedTransform — count of files that could not be processed.
        TransformDurationMs  — total milliseconds spent on transformation (p99 matters).

    These metrics are consumed by CloudWatch Alarms in the CDK stack.
    Failure to emit metrics is logged but never raises — metrics are
    observability, not business logic.
    """
    try:
        dimensions = [{"Name": "Environment", "Value": environment}]
        cw_client.put_metric_data(
            Namespace=_METRIC_NAMESPACE,
            MetricData=[
                {
                    "MetricName": "FilesTransformed",
                    "Dimensions": dimensions,
                    "Value": float(processed),
                    "Unit": "Count",
                },
                {
                    "MetricName": "FilesFailedTransform",
                    "Dimensions": dimensions,
                    "Value": float(failed),
                    "Unit": "Count",
                },
                {
                    "MetricName": "TransformDurationMs",
                    "Dimensions": dimensions,
                    "Value": transform_ms,
                    "Unit": "Milliseconds",
                },
            ],
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Failed to emit CloudWatch metrics", extra={"error": str(exc)})


# ──────────────────────────────────────────────────────────────────────────────
# Core transformation logic
# ──────────────────────────────────────────────────────────────────────────────

def _parse_s3_records(sqs_record: dict[str, Any]) -> list[tuple[str, str]]:
    """Extract (bucket, key) pairs from a single SQS record.

    S3 event notifications are delivered as JSON inside the SQS message body.
    Each SQS message may contain multiple S3 records (though in practice S3
    sends one ObjectCreated event per SQS message for most configurations).

    The S3 object key is URL-encoded in the event payload — unquote_plus()
    decodes it correctly, including spaces encoded as '+' (DA-08 equivalent).

    Args:
        sqs_record: A single element from event["Records"].

    Returns:
        List of (bucket_name, object_key) tuples. Empty list if the message
        cannot be parsed or contains no S3 records (e.g., S3 test events).
    """
    try:
        body = json.loads(sqs_record["body"])
    except (json.JSONDecodeError, KeyError) as exc:
        log.warning(
            "Cannot parse SQS message body as JSON",
            extra={"error": str(exc), "body_preview": str(sqs_record.get("body", ""))[:200]},
        )
        return []

    # S3 sends a "s3:TestEvent" when the notification is first configured.
    # These have no "Records" key and should be silently acknowledged.
    s3_records = body.get("Records", [])
    if not s3_records:
        log.info("SQS message contained no S3 records (may be a test event)")
        return []

    pairs: list[tuple[str, str]] = []
    for s3_rec in s3_records:
        try:
            bucket = s3_rec["s3"]["bucket"]["name"]
            raw_key = s3_rec["s3"]["object"]["key"]
            key = unquote_plus(raw_key)  # decode %20, +, %2B, etc.
            pairs.append((bucket, key))
        except KeyError as exc:
            log.warning(
                "Malformed S3 record in SQS message",
                extra={"missing_field": str(exc), "s3_record": str(s3_rec)[:500]},
            )
    return pairs


def _transform_one_file(
    source_bucket: str,
    source_key: str,
    request_id: str,
) -> None:
    """Read, flatten, and write a single JSON file.

    Args:
        source_bucket: S3 bucket to read from (should equal SOURCE_BUCKET).
        source_key:    S3 object key (already URL-decoded).
        request_id:    Lambda request ID injected into metadata and logs.

    Raises:
        ClientError:       If the S3 GetObject or PutObject ultimately fails.
        json.JSONDecodeError: If the file content is not valid JSON.
        ValueError:        If the file content is empty.
    """
    # 1. Download the JSON file from S3
    log.info("Downloading file", extra={"bucket": source_bucket, "key": source_key})
    response = s3_client.get_object(Bucket=source_bucket, Key=source_key)

    content_length = response.get("ContentLength", 0)
    if content_length == 0:
        # Empty files cannot be valid JSON; skip them rather than routing to DLQ.
        # The batchItemFailures contract requires we raise to signal failure,
        # but an empty file is not retryable — log and return (acknowledge).
        log.warning(
            "Skipping empty file",
            extra={"bucket": source_bucket, "key": source_key},
        )
        return

    raw_bytes = response["Body"].read()

    # 2. Parse JSON
    try:
        nested = json.loads(raw_bytes)
    except json.JSONDecodeError as exc:
        log.error(
            "File is not valid JSON",
            extra={"bucket": source_bucket, "key": source_key, "error": str(exc)},
        )
        raise  # bubble up → batchItemFailures → SQS retry → DLQ after 3 attempts

    # 3. Flatten the nested JSON structure
    flat = flatten_json(nested, separator=FLATTEN_SEPARATOR, max_depth=FLATTEN_MAX_DEPTH)

    # 4. Inject pipeline metadata fields (for auditability and debugging)
    flat = add_pipeline_metadata(flat, source_bucket, source_key, request_id)

    # 5. Serialise the flat dict back to JSON bytes
    output_bytes = json.dumps(flat, ensure_ascii=False, default=str).encode("utf-8")

    # 6. Determine destination key.
    #    Preserve the full input key path under OUTPUT_PREFIX for auditability.
    #    Input:  raw/2026/04/25/event-abc.json
    #    Output: flattened/raw/2026/04/25/event-abc.json
    dest_key = OUTPUT_PREFIX.rstrip("/") + "/" + source_key.lstrip("/")

    # 7. Write to destination S3 (with retry)
    log.info(
        "Writing transformed file",
        extra={"dest_bucket": DEST_BUCKET, "dest_key": dest_key, "size_bytes": len(output_bytes)},
    )
    _s3_put_with_retry(bucket=DEST_BUCKET, key=dest_key, body=output_bytes)

    log.info(
        "File transformed successfully",
        extra={"source_key": source_key, "dest_key": dest_key},
    )


# ──────────────────────────────────────────────────────────────────────────────
# Lambda handler — thin orchestrator (CR-08 pattern)
# ──────────────────────────────────────────────────────────────────────────────

def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """SQS-triggered Lambda handler.

    Processes a batch of up to 10 SQS records (configured in the CDK stack
    via SqsEventSource batch_size=10, max_batching_window=5s).

    Each SQS record contains an S3 ObjectCreated event notification.
    For each record:
      - Parse the S3 bucket and key from the SQS body.
      - Download, flatten, and upload the JSON file.
      - On failure, add the SQS message ID to batchItemFailures.

    The batchItemFailures list tells the SQS event source mapping which
    specific messages failed, so only those are re-delivered (not the whole
    batch). After max_receive_count (3) failures, a message routes to the DLQ.

    Args:
        event:   SQS event dict with a "Records" list.
        context: Lambda context object (provides request_id for logging).

    Returns:
        {"batchItemFailures": [{"itemIdentifier": msg_id}, ...]}
        An empty list means all records were processed successfully.
    """
    request_id: str = getattr(context, "aws_request_id", "local")
    records = event.get("Records", [])

    log.info(
        "Lambda invocation started",
        extra={"request_id": request_id, "record_count": len(records)},
    )

    batch_item_failures: list[dict[str, str]] = []
    processed_count = 0
    failed_count = 0
    transform_start = time.monotonic()

    for record in records:
        message_id: str = record.get("messageId", "unknown")
        record_failed = False

        try:
            # Extract (bucket, key) pairs from this SQS record.
            # One SQS message → one S3 event → typically one S3 record.
            s3_pairs = _parse_s3_records(record)

            for source_bucket, source_key in s3_pairs:
                _transform_one_file(
                    source_bucket=source_bucket,
                    source_key=source_key,
                    request_id=request_id,
                )
                processed_count += 1

        except Exception as exc:  # noqa: BLE001
            # Catch-all per record: one file's failure must not abort the batch.
            # The SQS message will be re-delivered up to max_receive_count times.
            log.error(
                "Record processing failed",
                extra={
                    "message_id": message_id,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "request_id": request_id,
                },
                exc_info=True,
            )
            batch_item_failures.append({"itemIdentifier": message_id})
            failed_count += 1
            record_failed = True

        if not record_failed and not s3_pairs:
            # Message had no S3 records (e.g. test event); count as processed
            # so we don't spuriously add it to batchItemFailures.
            processed_count += 1

    transform_ms = (time.monotonic() - transform_start) * 1000.0

    log.info(
        "Lambda invocation complete",
        extra={
            "request_id": request_id,
            "processed": processed_count,
            "failed": failed_count,
            "batch_item_failures": len(batch_item_failures),
            "duration_ms": round(transform_ms, 1),
        },
    )

    # Emit metrics regardless of success/failure (mirrors DA-15 fix in PySpark pipeline)
    _emit_metrics(
        processed=processed_count,
        failed=failed_count,
        transform_ms=transform_ms,
        environment=ENVIRONMENT,
    )

    return {"batchItemFailures": batch_item_failures}

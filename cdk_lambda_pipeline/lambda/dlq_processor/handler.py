"""
dlq_processor/handler.py
-------------------------
AWS Lambda function — Dead Letter Queue (DLQ) processor.

Triggered by SQS events from the DLQ. Each message in the DLQ represents
a JSON file that failed transformation after max_receive_count (3) retries.

Responsibilities:
  1. Log each failed message with full context for post-incident debugging.
  2. Publish an SNS alert so on-call engineers are notified of failures.
  3. Optionally re-queue messages to the main processing queue (controlled by
     the REQUEUE_TO_MAIN_QUEUE_URL environment variable).

Design philosophy:
  - DLQ traffic should be rare in a healthy system. Alerting on every message
    is appropriate (unlike the main queue where alerting on individual records
    would produce too much noise).
  - The DLQ processor does NOT use batchItemFailures. If it fails to process
    a DLQ message, the message stays in the DLQ (DLQ has no further DLQ by
    default) and will be re-delivered when the event source mapping retries.
  - Message bodies are NOT included in SNS alerts to avoid accidentally leaking
    sensitive data (PII, credentials, etc.) to email subscribers.

Environment Variables (injected by CDK stack at deploy time):
  DLQ_ALERT_TOPIC_ARN       ARN of the SNS topic to publish failure alerts to.
  ENVIRONMENT               Deployment environment name (prod/staging/dev).
  REQUEUE_TO_MAIN_QUEUE_URL (optional) If set, failed messages are re-queued
                            to this SQS queue URL for another processing attempt.
                            Useful for retrying after a Lambda bug fix is deployed.
  LOG_LEVEL                 Python logging level (default: INFO).
"""
from __future__ import annotations

import json
import logging
import os
import sys
from typing import Any

import boto3
from botocore.exceptions import ClientError


# ──────────────────────────────────────────────────────────────────────────────
# Structured JSON logging — identical pattern to transformer/handler.py.
# ──────────────────────────────────────────────────────────────────────────────

class _JsonFormatter(logging.Formatter):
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


def _setup_logging(name: str) -> logging.Logger:
    handler: logging.StreamHandler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    level = getattr(logging, os.environ.get("LOG_LEVEL", "INFO").upper(), logging.INFO)
    logging.basicConfig(handlers=[handler], level=level, force=True)
    return logging.getLogger(name)


log = _setup_logging("dlq_processor")


# ──────────────────────────────────────────────────────────────────────────────
# Validate required environment variables at cold start.
# ──────────────────────────────────────────────────────────────────────────────

_REQUIRED_ENVS = ["DLQ_ALERT_TOPIC_ARN", "ENVIRONMENT"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(
            f"DLQ processor misconfigured: required env var '{_var}' is not set."
        )

DLQ_ALERT_TOPIC_ARN: str = os.environ["DLQ_ALERT_TOPIC_ARN"]
ENVIRONMENT: str = os.environ["ENVIRONMENT"]
REQUEUE_URL: str = os.environ.get("REQUEUE_TO_MAIN_QUEUE_URL", "")


# ──────────────────────────────────────────────────────────────────────────────
# AWS clients — created once at cold start.
# ──────────────────────────────────────────────────────────────────────────────

sns_client = boto3.client("sns")
sqs_client = boto3.client("sqs")


# ──────────────────────────────────────────────────────────────────────────────
# Helper functions
# ──────────────────────────────────────────────────────────────────────────────

def _extract_s3_context(body: str) -> dict[str, str]:
    """Parse the SQS message body to extract S3 bucket/key context for logging.

    The body contains the original S3 event notification that was sent to the
    main queue but failed transformation. We extract the S3 context here to
    include in the SNS alert without exposing the full raw message body.

    Returns a dict with "bucket" and "key" keys, or empty strings on parse error.
    """
    try:
        parsed = json.loads(body)
        records = parsed.get("Records", [])
        if records:
            s3_info = records[0].get("s3", {})
            bucket = s3_info.get("bucket", {}).get("name", "unknown")
            key = s3_info.get("object", {}).get("key", "unknown")
            return {"bucket": bucket, "key": key}
    except (json.JSONDecodeError, KeyError, TypeError):
        pass
    return {"bucket": "parse_error", "key": "parse_error"}


def _publish_alert(
    failed_files: list[dict[str, str]],
    message_ids: list[str],
    request_id: str,
) -> None:
    """Publish a DLQ failure alert to SNS.

    Alert includes:
      - Environment and request ID for correlation.
      - Count of failed files.
      - S3 bucket/key context for each file (NOT the raw message body).
      - CloudWatch Logs query to find transformer logs for these files.

    Args:
        failed_files:  List of {"bucket": ..., "key": ...} dicts.
        message_ids:   SQS message IDs for cross-referencing with SQS console.
        request_id:    Lambda request ID for CloudWatch Logs correlation.
    """
    file_summary = "\n".join(
        f"  - s3://{f['bucket']}/{f['key']}" for f in failed_files
    )

    message = (
        f"[{ENVIRONMENT.upper()}] JSON Transform Pipeline — DLQ Alert\n\n"
        f"Lambda Request ID: {request_id}\n"
        f"Failed Files ({len(failed_files)}):\n{file_summary}\n\n"
        f"SQS Message IDs:\n  {', '.join(message_ids)}\n\n"
        f"These files failed transformation after all SQS retries were exhausted.\n"
        f"Check the transformer Lambda logs for the root cause:\n"
        f"  CloudWatch Logs: /aws/lambda/json-cdk-transformer-{ENVIRONMENT}\n\n"
        f"To investigate:\n"
        f"  1. Search CloudWatch Logs for the SQS message ID.\n"
        f"  2. Fix the underlying issue (code bug, malformed file, IAM permission).\n"
        f"  3. Re-enable REQUEUE_TO_MAIN_QUEUE_URL to retry DLQ messages,\n"
        f"     or manually send the messages back to the main queue.\n"
    )

    try:
        sns_client.publish(
            TopicArn=DLQ_ALERT_TOPIC_ARN,
            Subject=f"[{ENVIRONMENT.upper()}] JSON Pipeline DLQ Alert — {len(failed_files)} files failed",
            Message=message,
        )
        log.info(
            "SNS alert published",
            extra={"topic": DLQ_ALERT_TOPIC_ARN, "failed_count": len(failed_files)},
        )
    except ClientError as exc:
        # SNS publish failure: log loudly but don't raise — we still want to
        # acknowledge DLQ messages even if alerting fails.
        log.error(
            "Failed to publish SNS alert",
            extra={"error": str(exc), "topic": DLQ_ALERT_TOPIC_ARN},
            exc_info=True,
        )


def _requeue_message(message_body: str, message_id: str) -> bool:
    """Re-send a DLQ message to the main processing queue.

    Used when REQUEUE_TO_MAIN_QUEUE_URL is set — typically after a Lambda
    bug fix is deployed and we want to retry previously failed files.

    Args:
        message_body: Original SQS message body (S3 event JSON).
        message_id:   Original SQS message ID (for logging).

    Returns:
        True if the message was sent successfully, False otherwise.
    """
    try:
        sqs_client.send_message(
            QueueUrl=REQUEUE_URL,
            MessageBody=message_body,
            MessageAttributes={
                # Record that this message was requeued from the DLQ for debugging
                "X-Requeue-Source": {
                    "DataType": "String",
                    "StringValue": "dlq_processor",
                },
                "X-Original-Message-Id": {
                    "DataType": "String",
                    "StringValue": message_id,
                },
            },
        )
        log.info(
            "Message re-queued to main queue",
            extra={"message_id": message_id, "queue_url": REQUEUE_URL},
        )
        return True
    except ClientError as exc:
        log.error(
            "Failed to re-queue message",
            extra={"message_id": message_id, "error": str(exc)},
            exc_info=True,
        )
        return False


# ──────────────────────────────────────────────────────────────────────────────
# Lambda handler
# ──────────────────────────────────────────────────────────────────────────────

def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """DLQ processor Lambda handler.

    Processes a batch of SQS messages from the Dead Letter Queue. Each message
    represents a JSON file that failed transformation after max_receive_count
    retries in the main queue.

    Actions per message:
      1. Extract S3 context (bucket/key) for the alert.
      2. Log the failure with full context.
      3. Collect for batch SNS alert.
      4. Optionally re-queue to main queue if REQUEUE_TO_MAIN_QUEUE_URL is set.

    Note: This handler does NOT use batchItemFailures. All records are processed
    (even if some fail to be re-queued or alerted). A processing failure here
    keeps the DLQ message in the queue for re-delivery by the Lambda event source.

    Args:
        event:   SQS event dict with a "Records" list from the DLQ.
        context: Lambda context object.

    Returns:
        {"processed": int, "requeued": int} — for visibility in CloudWatch Logs.
    """
    request_id: str = getattr(context, "aws_request_id", "local")
    records = event.get("Records", [])

    log.info(
        "DLQ processor invoked",
        extra={"request_id": request_id, "record_count": len(records)},
    )

    failed_files: list[dict[str, str]] = []
    message_ids: list[str] = []
    requeued_count = 0

    for record in records:
        message_id: str = record.get("messageId", "unknown")
        body: str = record.get("body", "")
        approximate_receive_count: str = record.get(
            "attributes", {}
        ).get("ApproximateReceiveCount", "unknown")

        # Extract S3 context for the alert (does not include raw message body)
        s3_context = _extract_s3_context(body)
        failed_files.append(s3_context)
        message_ids.append(message_id)

        # Log each DLQ message with full context for debugging
        log.error(
            "DLQ message received — file transformation failed permanently",
            extra={
                "message_id": message_id,
                "s3_bucket": s3_context["bucket"],
                "s3_key": s3_context["key"],
                "approximate_receive_count": approximate_receive_count,
                "request_id": request_id,
            },
        )

        # Optionally re-queue to the main processing queue
        if REQUEUE_URL:
            if _requeue_message(body, message_id):
                requeued_count += 1

    # Publish a single SNS alert for the entire batch
    if failed_files:
        _publish_alert(failed_files, message_ids, request_id)

    log.info(
        "DLQ processor complete",
        extra={
            "request_id": request_id,
            "processed": len(records),
            "requeued": requeued_count,
        },
    )

    return {"processed": len(records), "requeued": requeued_count}

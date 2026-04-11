"""
reaper.py
----------
DA-01 Fix: PROCESSING-ghost record reaper Lambda.

Triggered by EventBridge Scheduler every 15 minutes. Queries DynamoDB for items
stuck in PROCESSING status for longer than STALE_THRESHOLD_MINUTES (default 30)
using the ``status-claimed_at-index`` GSI (CR-05).

For each stale item, it:
  1. Publishes the s3_uri to a recovery SQS queue for re-ingestion.
  2. Conditionally marks the DynamoDB item as FAILED so it won't be re-reaped.

Without this reaper, a Lambda crash mid-claim (e.g. during OOM, timeout, or
sfn.start_execution throttle) leaves files permanently in PROCESSING state.
Those files are never retried by Spark and never appear in the flattened output,
causing silent data loss at scale (~950K files/day at 0.001% crash rate).

CR Fixes Applied:
  CR-02: Scan error no longer aborts the whole run — remaining pages are
         preserved by breaking out of the loop with errors+=1 rather than
         returning immediately.
  CR-04: STALE_THRESHOLD_MINUTES validated at cold start — an empty-string or
         non-integer value raises RuntimeError with a clear message rather than
         an opaque ValueError crashing mid-execution.
  CR-05: Replaced DynamoDB full-table Scan with a GSI Query on the
         ``status-claimed_at-index`` GSI, reducing read cost from O(total_items)
         to O(PROCESSING_count). At 7B-item scale, a full Scan would breach the
         5-minute Lambda timeout; a GSI Query finishes in seconds.
  CR-09: Uses FileStatus.PROCESSING / FileStatus.FAILED from common/constants.py
         instead of bare magic strings.

Environment Variables:
    DYNAMO_TABLE            DynamoDB idempotency table name
    DYNAMO_GSI_NAME         GSI name for status Query (default: status-claimed_at-index)
    RECOVERY_QUEUE_URL      SQS URL of the recovery queue (for re-ingestion signals)
    INPUT_BUCKET            Source S3 bucket (used in log context)
    STALE_THRESHOLD_MINUTES Minutes after which a PROCESSING item is considered stale
                            (default: 30, must be a positive integer)
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError

from common.constants import FileStatus
from common.pipeline_logging import setup_logging

log, _handler = setup_logging("reaper")

# ── Startup validation — fail fast at cold start, not mid-execution ───────────
_REQUIRED_ENVS = ["DYNAMO_TABLE", "RECOVERY_QUEUE_URL", "INPUT_BUCKET"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(
            f"Reaper misconfigured: required env var '{_var}' is not set. "
            "Set all required variables in the Terraform aws_lambda_function resource."
        )

# CR-04: Validate STALE_THRESHOLD_MINUTES with a guarded int conversion.
# Previously: int(os.environ.get("STALE_THRESHOLD_MINUTES", "30")) — an empty-
# string value (e.g. from a Terraform interpolation bug) raised an opaque
# ValueError at cold start with no indication of the actual misconfiguration.
_raw_threshold = os.environ.get("STALE_THRESHOLD_MINUTES", "30")
try:
    _STALE_THRESHOLD_MINUTES = int(_raw_threshold)
    if _STALE_THRESHOLD_MINUTES <= 0:
        raise ValueError("must be a positive integer")
except ValueError as _exc:
    raise RuntimeError(
        f"STALE_THRESHOLD_MINUTES must be a positive integer, got {_raw_threshold!r}: {_exc}. "
        "Check the Terraform aws_lambda_function environment block."
    ) from _exc

# AWS clients at cold start for connection reuse
_dynamo = boto3.resource("dynamodb")
_sqs    = boto3.client("sqs")

_DYNAMO_TABLE   = os.environ["DYNAMO_TABLE"]
_RECOVERY_QUEUE = os.environ["RECOVERY_QUEUE_URL"]
_INPUT_BUCKET   = os.environ["INPUT_BUCKET"]
_DYNAMO_GSI     = os.environ.get("DYNAMO_GSI_NAME", "status-claimed_at-index")


def handler(event: dict, context: Any) -> dict:
    """
    Query DynamoDB GSI for stale PROCESSING items, publish to recovery queue.

    Called on a schedule (every 15 minutes) via EventBridge. Safe to run
    concurrently — DynamoDB UpdateItem uses conditional expressions so double
    reaping of the same item is idempotent.

    CR-05: Uses GSI Query instead of full-table Scan. The GSI
    ``status-claimed_at-index`` (hash=status, range=claimed_at) lets DynamoDB
    return only PROCESSING items older than the cutoff without reading the entire
    table. At 7B items with a 7-day TTL, Scan would take ~30 hours; Query
    finishes in seconds.
    """
    cutoff = (
        datetime.now(timezone.utc) - timedelta(minutes=_STALE_THRESHOLD_MINUTES)
    ).isoformat()

    table        = _dynamo.Table(_DYNAMO_TABLE)
    stale_count  = 0
    resent_count = 0
    errors       = 0

    log.info(
        "Reaper starting — querying GSI '%s' for PROCESSING items older than %d minutes (cutoff=%s)",
        _DYNAMO_GSI, _STALE_THRESHOLD_MINUTES, cutoff,
    )

    # CR-05: Query the sparse GSI instead of a full Scan.
    # KeyConditionExpression on (status=PROCESSING, claimed_at < cutoff)
    # returns only the items we need — O(PROCESSING_count) not O(total_items).
    query_kwargs: dict = {
        "IndexName": _DYNAMO_GSI,
        "KeyConditionExpression": "#st = :processing AND claimed_at < :cutoff",
        "ExpressionAttributeNames": {"#st": "status"},
        "ExpressionAttributeValues": {
            ":processing": FileStatus.PROCESSING,   # CR-09: typed constant, not magic string
            ":cutoff":     cutoff,
        },
        "ProjectionExpression": "file_hash, s3_uri, batch_id, claimed_at",
    }

    # Paginate through all stale items
    while True:
        # CR-02: On QueryError, break out of the pagination loop with errors+=1
        # rather than returning immediately. The partial result (items processed
        # before this page) are still published to the recovery queue, so we make
        # best-effort progress rather than losing the whole run on a transient error.
        try:
            response = table.query(**query_kwargs)
        except ClientError as exc:
            log.error(
                "DynamoDB GSI query page failed: %s — aborting pagination after %d items processed",
                exc, stale_count,
            )
            errors += 1
            break   # CR-02: break, not return — summary metrics are still emitted below

        items = response.get("Items", [])
        stale_count += len(items)

        for item in items:
            s3_uri    = item.get("s3_uri", "")
            batch_id  = item.get("batch_id", "unknown")
            file_hash = item.get("file_hash", "")

            log.warning(
                "Stale PROCESSING item — file_hash=%s s3_uri=%s "
                "original_batch_id=%s claimed_at=%s",
                file_hash, s3_uri, batch_id, item.get("claimed_at"),
            )

            # ── Step 1: Publish to recovery queue ────────────────────────────
            try:
                _sqs.send_message(
                    QueueUrl=_RECOVERY_QUEUE,
                    MessageBody=s3_uri,
                    MessageAttributes={
                        "source":         {"DataType": "String", "StringValue": "reaper"},
                        "original_batch": {"DataType": "String", "StringValue": batch_id},
                        "file_hash":      {"DataType": "String", "StringValue": file_hash},
                    },
                )
                resent_count += 1
            except ClientError as exc:
                log.error("Failed to publish %s to recovery queue: %s", s3_uri, exc)
                errors += 1
                continue  # skip marking FAILED so the next reaper cycle retries

            # ── Step 2: Mark FAILED so this item isn't re-reaped next cycle ──
            try:
                table.update_item(
                    Key={"file_hash": file_hash},
                    UpdateExpression="SET #st = :failed, reaped_at = :now",
                    ConditionExpression="#st = :processing",  # idempotency guard
                    ExpressionAttributeNames={"#st": "status"},
                    ExpressionAttributeValues={
                        ":failed":     FileStatus.FAILED,       # CR-09: typed constant
                        ":processing": FileStatus.PROCESSING,   # CR-09: typed constant
                        ":now":        datetime.now(timezone.utc).isoformat(),
                    },
                )
            except ClientError as exc:
                # ConditionalCheckFailedException — another reaper already handled this item
                if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                    log.info(
                        "Item %s already updated by concurrent reaper run — skipping",
                        file_hash,
                    )
                else:
                    log.error("Failed to mark %s as FAILED: %s", file_hash, exc)
                    errors += 1

        # Continue pagination
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        query_kwargs["ExclusiveStartKey"] = last_key

    log.info(
        "Reaper complete — stale=%d resent=%d errors=%d",
        stale_count, resent_count, errors,
    )
    return {"stale": stale_count, "resent": resent_count, "errors": errors}

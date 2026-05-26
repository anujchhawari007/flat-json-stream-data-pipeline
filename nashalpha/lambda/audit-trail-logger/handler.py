"""audit-trail-logger Lambda — the ONLY writer to ``nashalpha-audit``.

Triggered by SQS standard queue ``nashalpha-audit-events``. Performs an
idempotent ``PutItem`` using ``decision_id`` as a conditional key so
duplicate publishes from retries collapse to a single immutable row
(BRD §6.3 lineage). Failed records bubble back via ``batchItemFailures``.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_TABLE_NAME = os.environ["AUDIT_TABLE_NAME"]
_dynamo = boto3.resource("dynamodb").Table(_TABLE_NAME)


def lambda_handler(event: dict[str, Any], _context) -> dict[str, Any]:
    failures: list[dict[str, str]] = []
    for record in event.get("Records", []):
        message_id = record["messageId"]
        try:
            body = json.loads(record["body"])
            _put_item(body)
        except Exception:  # noqa: BLE001
            logger.exception("Failed to persist audit record %s", message_id)
            failures.append({"itemIdentifier": message_id})
    return {"batchItemFailures": failures}


def _put_item(body: dict) -> None:
    decision_id = body["decision_id"]
    try:
        _dynamo.put_item(
            Item=body,
            ConditionExpression="attribute_not_exists(decision_id)",
        )
        logger.info("Wrote audit row %s", decision_id)
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            # Idempotent duplicate publish — already written, nothing to do.
            logger.info("Audit row %s already exists; skipping", decision_id)
            return
        raise

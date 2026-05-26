"""feature-store-writer Lambda.

Reads scored signals from MSK / Kinesis and upserts them into DynamoDB
``nashalpha-feature-cache`` keyed by (ticker, engine_horizon). The TTL
attribute ``expires_at`` is set to 24h ahead so stale signals fall off
automatically (avoids the cache acting on yesterday's worldview).
"""

from __future__ import annotations

import base64
import json
import logging
import os
import time
from typing import Any

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_TABLE_NAME = os.environ["FEATURE_CACHE_TABLE_NAME"]
_TTL_SECONDS = int(os.environ.get("FEATURE_TTL_SECONDS", str(24 * 3600)))
_table = boto3.resource("dynamodb").Table(_TABLE_NAME)


def lambda_handler(event: dict[str, Any], _context) -> dict[str, Any]:
    failures = []
    for record in event.get("Records", []):
        try:
            raw = base64.b64decode(record["kinesis"]["data"]) if "kinesis" in record else record["body"].encode()
            payload = json.loads(raw)
            _upsert(payload)
        except Exception:  # noqa: BLE001
            logger.exception("Failed to upsert feature record")
            failures.append({"itemIdentifier": record.get("messageId") or record.get("eventID", "")})
    return {"batchItemFailures": failures}


def _upsert(payload: dict) -> None:
    item = {
        "ticker": payload["ticker"],
        "engine_horizon": payload["engine_horizon"],
        "value": payload["value"],
        "model_version": payload.get("model_version", "unknown"),
        "updated_at": int(time.time()),
        "expires_at": int(time.time()) + _TTL_SECONDS,
    }
    _table.put_item(Item=item)

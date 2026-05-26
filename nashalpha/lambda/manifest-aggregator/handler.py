"""manifest-aggregator Lambda.

Aggregates batches of S3 keys arriving on a Kinesis stream into a single
manifest file written to ``s3://nashalpha-curated/manifests/``. Downstream
Glue / Athena / SageMaker batch jobs read the manifest instead of
listing the raw prefix, which is far cheaper at scale.

The manifest is written with an idempotency key — a duplicate Kinesis
delivery will not produce a duplicate manifest.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
from typing import Any

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_BUCKET = os.environ["CURATED_BUCKET"]
_PREFIX = os.environ.get("MANIFEST_PREFIX", "manifests/")
_s3 = boto3.client("s3")


def lambda_handler(event: dict[str, Any], _context) -> dict[str, Any]:
    keys: list[str] = []
    failures = []
    for record in event.get("Records", []):
        try:
            raw = base64.b64decode(record["kinesis"]["data"])
            payload = json.loads(raw)
            keys.extend(payload.get("keys", []))
        except Exception:  # noqa: BLE001
            logger.exception("Failed to decode record")
            failures.append({"itemIdentifier": record.get("eventID", "")})

    if not keys:
        return {"batchItemFailures": failures}

    manifest_id = hashlib.sha256(",".join(sorted(keys)).encode()).hexdigest()[:16]
    key = f"{_PREFIX}{manifest_id}.json"
    body = json.dumps({"id": manifest_id, "entries": keys}).encode()
    _s3.put_object(Bucket=_BUCKET, Key=key, Body=body, ContentType="application/json")
    logger.info("Wrote manifest s3://%s/%s with %d entries", _BUCKET, key, len(keys))
    return {"batchItemFailures": failures, "manifest_key": key}

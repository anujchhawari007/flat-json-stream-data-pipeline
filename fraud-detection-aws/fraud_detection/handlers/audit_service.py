"""Lambda handler — Audit & Compliance Service (EventBridge trigger, all events).

Writes an immutable audit record for every fraud-detection event to S3:
  key: audit/{year}/{month}/{day}/{transaction_id}/{event_type}_{timestamp_ms}.json

Immutability guarantees:
  - S3 Object Lock (COMPLIANCE mode) prevents deletion — configured via Terraform.
  - SHA-256 hash of the payload stored in S3 object Metadata for tamper detection.
  - Key includes millisecond timestamp so duplicate event deliveries produce
    distinct objects (never overwrites; append-only per transaction).

StorageClass=STANDARD_IA at write; Terraform lifecycle policy transitions to
GLACIER after 90 days for long-term regulatory retention.

Environment variables (validated at cold start):
  AUDIT_BUCKET  — S3 bucket with Object Lock enabled
"""
from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from typing import Any

import boto3

from fraud_detection.common.logging_setup import TransactionContextFilter, setup_logging

log, _log_handler = setup_logging("audit_service")

if not os.environ.get("AUDIT_BUCKET"):
    raise RuntimeError("Lambda misconfigured: required env var 'AUDIT_BUCKET' is not set.")

_s3 = boto3.client("s3")


def _audit_key(txn_id: str, event_type: str, ts: datetime) -> str:
    ts_ms = int(ts.timestamp() * 1000)
    return (
        f"audit/{ts.year:04d}/{ts.month:02d}/{ts.day:02d}"
        f"/{txn_id}/{event_type}_{ts_ms}.json"
    )


def handler(event: dict, context: Any) -> dict:
    """EventBridge wildcard trigger — logs every fraud-detection event type."""
    detail     = event.get("detail", {})
    txn_id     = detail.get("transaction_id", "unknown")
    event_type = event.get("detail-type", "UNKNOWN")
    now        = datetime.now(timezone.utc)

    _log_handler.addFilter(TransactionContextFilter(txn_id))

    audit_payload = {
        "event_source":    event.get("source", "fraud-detection"),
        "event_type":      event_type,
        "transaction_id":  txn_id,
        "detail":          detail,
        "logged_at":       now.isoformat(),
    }

    body      = json.dumps(audit_payload, sort_keys=True, ensure_ascii=False).encode()
    sha256    = hashlib.sha256(body).hexdigest()
    s3_key    = _audit_key(txn_id, event_type, now)
    bucket    = os.environ["AUDIT_BUCKET"]

    _s3.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=body,
        ContentType="application/json",
        StorageClass="STANDARD_IA",
        Metadata={"sha256": sha256},
    )

    log.info("Audit record written s3_key=%s sha256=%s", s3_key, sha256[:16])

    return {
        "transaction_id": txn_id,
        "s3_key":         s3_key,
        "sha256":         sha256,
    }

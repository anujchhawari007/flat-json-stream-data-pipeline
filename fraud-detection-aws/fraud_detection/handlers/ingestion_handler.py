"""Lambda handler — Transaction Ingestion (API Gateway proxy).

Flow:
  API Gateway POST /transactions
    → validate body
    → store in DynamoDB (status=PENDING, idempotent on transaction_id)
    → async fire-and-forget to Kinesis + EventBridge
    → return 202 Accepted

Environment variables (validated at cold start):
  FRAUD_TRANSACTIONS_TABLE  — DynamoDB table name
  KINESIS_STREAM_NAME       — Kinesis data stream name
  EVENTBRIDGE_BUS_NAME      — EventBridge custom bus name
"""
from __future__ import annotations

import json
import os
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError

from fraud_detection.common.aws_retry import _DYNAMO_RETRYABLE_CODES, with_retry
from fraud_detection.common.constants import EventType, FraudStatus
from fraud_detection.common.logging_setup import TransactionContextFilter, setup_logging

log, _handler = setup_logging("ingestion_handler")

# ── Cold-start: validate required env vars ────────────────────────────────────
_REQUIRED_ENVS = ["FRAUD_TRANSACTIONS_TABLE", "KINESIS_STREAM_NAME", "EVENTBRIDGE_BUS_NAME"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(f"Lambda misconfigured: required env var '{_var}' is not set.")

# ── Module-level boto3 clients (connection reuse across warm invocations) ─────
_dynamo   = boto3.resource("dynamodb").Table(os.environ["FRAUD_TRANSACTIONS_TABLE"])
_kinesis  = boto3.client("kinesis")
_events   = boto3.client("events")


def _env(name: str, default: str | None = None) -> str:
    val = os.environ.get(name, default)
    if val is None:
        raise RuntimeError(f"Required environment variable '{name}' is not set")
    return val


_REQUIRED_FIELDS: dict[str, type] = {
    "user_id":            str,
    "amount":             (int, float),
    "currency":           str,
    "merchant_id":        str,
    "merchant_category":  str,
    "ip_address":         str,
    "device_fingerprint": str,
    "payment_method":     str,
    "card_last4":         str,
}


def _validate_transaction(body: dict) -> None:
    for field, expected_type in _REQUIRED_FIELDS.items():
        if field not in body:
            raise ValueError(f"Missing required field: '{field}'")
        if not isinstance(body[field], expected_type):
            raise ValueError(f"Field '{field}' must be {expected_type.__name__}")
    if body.get("amount", 0) <= 0:
        raise ValueError("Field 'amount' must be positive")


def _store_transaction(txn_id: str, body: dict, now: datetime) -> bool:
    """Write transaction to DynamoDB. Returns False on duplicate (idempotent)."""
    item = {
        "transaction_id":    txn_id,
        "user_id":           body["user_id"],
        "amount":            str(body["amount"]),
        "currency":          body["currency"],
        "merchant_id":       body["merchant_id"],
        "merchant_category": body["merchant_category"],
        "ip_address":        body["ip_address"],
        "device_fingerprint":body["device_fingerprint"],
        "latitude":          str(body.get("latitude", "0")),
        "longitude":         str(body.get("longitude", "0")),
        "payment_method":    body["payment_method"],
        "card_last4":        body["card_last4"],
        "status":            FraudStatus.PENDING,
        "created_at":        now.isoformat(),
        "timestamp":         now.isoformat(),
        "ttl":               int(now.timestamp()) + 90 * 86400,
    }
    try:
        with_retry(
            _dynamo.put_item,
            Item=item,
            ConditionExpression="attribute_not_exists(transaction_id)",
            retryable_codes=_DYNAMO_RETRYABLE_CODES,
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            log.info("Duplicate transaction_id=%s — returning idempotent 202", txn_id)
            return False
        raise


def _build_event_payload(txn_id: str, body: dict, now: datetime) -> dict:
    return {
        "schema_version":    "1.0",
        "transaction_id":    txn_id,
        "user_id":           body["user_id"],
        "amount":            body["amount"],
        "currency":          body["currency"],
        "merchant_id":       body["merchant_id"],
        "merchant_category": body["merchant_category"],
        "timestamp":         now.isoformat(),
        "ip_address":        body["ip_address"],
        "device_fingerprint":body["device_fingerprint"],
        "latitude":          body.get("latitude", 0.0),
        "longitude":         body.get("longitude", 0.0),
        "payment_method":    body["payment_method"],
        "card_last4":        body["card_last4"],
    }


def _publish_to_kinesis(txn_id: str, payload: dict) -> None:
    _kinesis.put_record(
        StreamName=_env("KINESIS_STREAM_NAME"),
        Data=json.dumps(payload).encode(),
        PartitionKey=txn_id,
    )


def _publish_to_eventbridge(payload: dict) -> None:
    _events.put_events(Entries=[{
        "Source":       "fraud-detection",
        "DetailType":   EventType.TRANSACTION_SUBMITTED,
        "Detail":       json.dumps(payload),
        "EventBusName": _env("EVENTBRIDGE_BUS_NAME"),
    }])


def _publish_events_async(txn_id: str, payload: dict) -> None:
    """Fire-and-forget publish to Kinesis + EventBridge concurrently.

    Failures are logged as WARNING but never block the 202 response.
    Ingestion idempotency is guaranteed via DynamoDB; a retry will re-publish.
    """
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {
            pool.submit(_publish_to_kinesis,     txn_id, payload): "kinesis",
            pool.submit(_publish_to_eventbridge, payload):          "eventbridge",
        }
        for fut in as_completed(futures, timeout=5):
            target = futures[fut]
            try:
                fut.result()
                log.info("Published to %s transaction_id=%s", target, txn_id)
            except Exception as exc:
                log.warning("Publish to %s failed (non-blocking): %s", target, exc)


def handler(event: dict, context: Any) -> dict:
    """API Gateway proxy integration entry point."""
    try:
        body = json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return {"statusCode": 400, "body": json.dumps({"error": "Invalid JSON body"})}

    try:
        _validate_transaction(body)
    except ValueError as exc:
        return {"statusCode": 400, "body": json.dumps({"error": str(exc)})}

    txn_id = body.get("transaction_id") or str(uuid.uuid4())
    now    = datetime.now(timezone.utc)

    _handler.addFilter(TransactionContextFilter(txn_id))
    log.info("Processing transaction amount=%.2f merchant=%s", body["amount"], body["merchant_id"])

    try:
        _store_transaction(txn_id, body, now)
    except Exception as exc:
        log.error("Failed to store transaction: %s", exc)
        return {"statusCode": 502, "body": json.dumps({"error": "Failed to store transaction"})}

    payload = _build_event_payload(txn_id, body, now)
    _publish_events_async(txn_id, payload)

    return {
        "statusCode": 202,
        "body": json.dumps({"transaction_id": txn_id, "status": FraudStatus.PENDING}),
    }

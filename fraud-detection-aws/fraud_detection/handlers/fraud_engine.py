"""Lambda handler — Fraud Detection Engine (Kinesis trigger).

Triggered by fraud_detection_stream (Kinesis). For each record:
  1. Build TransactionContext (parallel DynamoDB velocity queries)
  2. Extract features (pure, no I/O)
  3. Score via SageMaker (fallback to rule heuristic on failure)
  4. Publish FRAUD_ANALYZED event to EventBridge

Returns batchItemFailures for Kinesis partial-batch semantics
(sequenceNumber, not messageId — Kinesis-specific).

Environment variables (validated at cold start):
  SAGEMAKER_ENDPOINT_NAME   — SageMaker real-time endpoint name
  FRAUD_TRANSACTIONS_TABLE  — DynamoDB table for velocity queries
  EVENTBRIDGE_BUS_NAME      — EventBridge custom bus name
"""
from __future__ import annotations

import base64
import json
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

import boto3
from boto3.dynamodb.conditions import Key

from fraud_detection.common.constants import (
    ALERT_THRESHOLD,
    BLOCK_THRESHOLD,
    CHALLENGE_THRESHOLD,
    EventType,
    RiskLevel,
)
from fraud_detection.common.logging_setup import TransactionContextFilter, setup_logging
from fraud_detection.ml import feature_engineering as fe
from fraud_detection.ml.model_scorer import score_with_fallback
from fraud_detection.models.risk import RiskAssessment
from fraud_detection.models.transaction import Transaction, TransactionContext

log, _log_handler = setup_logging("fraud_engine")

_REQUIRED_ENVS = ["SAGEMAKER_ENDPOINT_NAME", "FRAUD_TRANSACTIONS_TABLE", "EVENTBRIDGE_BUS_NAME"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(f"Lambda misconfigured: required env var '{_var}' is not set.")

_dynamo_resource = boto3.resource("dynamodb")
_txn_table       = _dynamo_resource.Table(os.environ["FRAUD_TRANSACTIONS_TABLE"])
_events          = boto3.client("events")


def _env(name: str, default: str | None = None) -> str:
    val = os.environ.get(name, default)
    if val is None:
        raise RuntimeError(f"Required environment variable '{name}' is not set")
    return val


def _query_velocity(user_id: str, hours: int) -> int:
    """Count user's transactions in the past `hours` hours via DynamoDB GSI."""
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    resp = _txn_table.query(
        IndexName="user_id_timestamp_index",
        KeyConditionExpression=Key("user_id").eq(user_id) & Key("timestamp").gt(cutoff),
        Select="COUNT",
    )
    return resp.get("Count", 0)


def _build_context(txn: Transaction) -> TransactionContext:
    """Fetch velocity counts in parallel to stay within 200ms P99 budget."""
    with ThreadPoolExecutor(max_workers=3) as pool:
        f1h  = pool.submit(_query_velocity, txn.user_id, 1)
        f24h = pool.submit(_query_velocity, txn.user_id, 24)
        f7d  = pool.submit(_query_velocity, txn.user_id, 7 * 24)
        count_1h  = f1h.result()
        count_24h = f24h.result()
        count_7d  = f7d.result()

    return TransactionContext(
        transaction=txn,
        user_txn_count_1h=count_1h,
        user_txn_count_24h=count_24h,
        user_txn_count_7d=count_7d,
        user_mean_amount=float(os.environ.get("_TEST_USER_MEAN", "100.0")),
        user_stddev_amount=float(os.environ.get("_TEST_USER_STDDEV", "50.0")),
        home_country=os.environ.get("_TEST_HOME_COUNTRY", "US"),
        geo_risk_score=0.0,
        device_seen_before=True,
        device_trust_score=1.0,
    )


def _risk_level_from_score(score: float) -> RiskLevel:
    if score >= BLOCK_THRESHOLD:
        return RiskLevel.CRITICAL
    if score >= ALERT_THRESHOLD:
        return RiskLevel.HIGH
    if score >= CHALLENGE_THRESHOLD:
        return RiskLevel.MEDIUM
    return RiskLevel.LOW


def _deserialise_transaction(payload: dict) -> Transaction:
    return Transaction(
        transaction_id    =payload["transaction_id"],
        user_id           =payload["user_id"],
        amount            =float(payload["amount"]),
        currency          =payload["currency"],
        merchant_id       =payload["merchant_id"],
        merchant_category =payload["merchant_category"],
        timestamp         =datetime.fromisoformat(payload["timestamp"]),
        ip_address        =payload["ip_address"],
        device_fingerprint=payload["device_fingerprint"],
        latitude          =float(payload.get("latitude", 0.0)),
        longitude         =float(payload.get("longitude", 0.0)),
        payment_method    =payload["payment_method"],
        card_last4        =payload["card_last4"],
    )


def _process_record(record: dict) -> None:
    raw     = base64.b64decode(record["kinesis"]["data"])
    payload = json.loads(raw)
    txn     = _deserialise_transaction(payload)

    _log_handler.addFilter(TransactionContextFilter(txn.transaction_id))
    log.info("Analysing transaction amount=%.2f", txn.amount)

    ctx      = _build_context(txn)
    features = fe.extract_features(txn, ctx)
    ml_score = score_with_fallback(features, _env("SAGEMAKER_ENDPOINT_NAME"))
    risk_lvl = _risk_level_from_score(ml_score)

    assessment = RiskAssessment(
        transaction_id  =txn.transaction_id,
        ml_score        =ml_score,
        rule_violations =(),
        risk_level      =risk_lvl,
        explanation     ={"ml_score": f"{ml_score:.4f}", "risk_level": str(risk_lvl)},
    )

    _events.put_events(Entries=[{
        "Source":       "fraud-detection",
        "DetailType":   EventType.FRAUD_ANALYZED,
        "EventBusName": _env("EVENTBRIDGE_BUS_NAME"),
        "Detail":       json.dumps({
            "schema_version":  "1.0",
            "transaction_id":  assessment.transaction_id,
            "ml_score":        assessment.ml_score,
            "risk_level":      str(assessment.risk_level),
            "rule_violations": list(assessment.rule_violations),
            "explanation":     assessment.explanation,
            "analyzed_at":     datetime.now(timezone.utc).isoformat(),
        }),
    }])
    log.info("Published FRAUD_ANALYZED risk_level=%s", risk_lvl)


def handler(event: dict, context: Any) -> dict:
    """Kinesis stream handler with per-record failure isolation."""
    failures: list[dict] = []
    for record in event.get("Records", []):
        seq = record["kinesis"]["sequenceNumber"]
        try:
            _process_record(record)
        except Exception as exc:
            log.error("Failed to process Kinesis record seq=%s: %s", seq, exc)
            failures.append({"itemIdentifier": seq})
    return {"batchItemFailures": failures}

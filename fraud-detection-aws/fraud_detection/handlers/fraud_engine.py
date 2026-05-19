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
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any

import boto3
from boto3.dynamodb.conditions import Key

from fraud_detection.common.config import validate_env_vars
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
from fraud_detection.models.transaction import TransactionContext, transaction_from_dict

log, _log_handler = setup_logging("fraud_engine")

validate_env_vars("SAGEMAKER_ENDPOINT_NAME", "FRAUD_TRANSACTIONS_TABLE", "EVENTBRIDGE_BUS_NAME")

_txn_table = boto3.resource("dynamodb").Table(os.environ["FRAUD_TRANSACTIONS_TABLE"])
_events    = boto3.client("events")


def _query_velocity(user_id: str, hours: int) -> int:
    """Count user's transactions in the past `hours` hours via DynamoDB GSI."""
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    resp = _txn_table.query(
        IndexName="user_id_timestamp_index",
        KeyConditionExpression=Key("user_id").eq(user_id) & Key("timestamp").gt(cutoff),
        Select="COUNT",
    )
    return resp.get("Count", 0)


def _build_context(txn) -> TransactionContext:
    """Fetch velocity counts in parallel to stay within 200ms P99 budget."""
    with ThreadPoolExecutor(max_workers=3) as pool:
        f1h  = pool.submit(_query_velocity, txn.user_id, 1)
        f24h = pool.submit(_query_velocity, txn.user_id, 24)
        f7d  = pool.submit(_query_velocity, txn.user_id, 7 * 24)
        count_1h, count_24h, count_7d = f1h.result(), f24h.result(), f7d.result()

    return TransactionContext(
        transaction       =txn,
        user_txn_count_1h =count_1h,
        user_txn_count_24h=count_24h,
        user_txn_count_7d =count_7d,
        # TODO: fetch from user-profile table (user_mean_amount, user_stddev_amount,
        #       home_country, device_seen_before). Using safe defaults for now.
        user_mean_amount  =100.0,
        user_stddev_amount=50.0,
        home_country      ="US",
        geo_risk_score    =0.0,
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


def _process_record(record: dict) -> None:
    raw     = base64.b64decode(record["kinesis"]["data"])
    payload = json.loads(raw)
    txn     = transaction_from_dict(payload)

    _log_handler.addFilter(TransactionContextFilter(txn.transaction_id))
    log.info("Analysing transaction amount=%.2f", txn.amount)

    ctx      = _build_context(txn)
    features = fe.extract_features(txn, ctx)
    ml_score = score_with_fallback(features, os.environ["SAGEMAKER_ENDPOINT_NAME"])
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
        "EventBusName": os.environ["EVENTBRIDGE_BUS_NAME"],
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

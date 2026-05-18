"""Lambda handler — Decision Engine (EventBridge trigger, FRAUD_ANALYZED).

Combines ML score + business rules into a final Approve/Block/Challenge decision:
  1. Extract RiskAssessment from EventBridge detail
  2. Re-fetch Transaction from DynamoDB (authoritative source)
  3. Build TransactionContext + run business rules
  4. Combine: final_score = 0.7 * ml_score + 0.3 * rule_ratio
     (if SageMaker was down ml_score=-1.0: use rule-only score × 1.5 cap)
  5. Conditional UpdateItem: PENDING/PROCESSING → final status (anti double-decision)
  6. Publish DECISION_MADE to EventBridge
  7. Send response to SQS callback queue

Environment variables (validated at cold start):
  FRAUD_TRANSACTIONS_TABLE  — DynamoDB table
  EVENTBRIDGE_BUS_NAME      — EventBridge custom bus name
  RESPONSE_QUEUE_URL        — SQS URL for async response callback
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

from fraud_detection.common.aws_retry import _DYNAMO_RETRYABLE_CODES, with_retry
from fraud_detection.common.constants import (
    BLOCK_THRESHOLD,
    CHALLENGE_THRESHOLD,
    DecisionType,
    EventType,
    FraudStatus,
    RiskLevel,
)
from fraud_detection.common.logging_setup import TransactionContextFilter, setup_logging
from fraud_detection.models.risk import FraudDecision, RiskAssessment
from fraud_detection.models.transaction import Transaction, TransactionContext
from fraud_detection.rules.business_rules import MAX_RULES, evaluate_rules

log, _log_handler = setup_logging("decision_engine")

_REQUIRED_ENVS = ["FRAUD_TRANSACTIONS_TABLE", "EVENTBRIDGE_BUS_NAME", "RESPONSE_QUEUE_URL"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(f"Lambda misconfigured: required env var '{_var}' is not set.")

_dynamo_resource = boto3.resource("dynamodb")
_txn_table       = _dynamo_resource.Table(os.environ["FRAUD_TRANSACTIONS_TABLE"])
_events          = boto3.client("events")
_sqs             = boto3.client("sqs")


def _env(name: str, default: str | None = None) -> str:
    val = os.environ.get(name, default)
    if val is None:
        raise RuntimeError(f"Required environment variable '{name}' is not set")
    return val


def _fetch_transaction(txn_id: str) -> dict:
    resp = _txn_table.get_item(Key={"transaction_id": txn_id})
    item = resp.get("Item")
    if not item:
        raise ValueError(f"Transaction not found: {txn_id}")
    return item


def _build_transaction(item: dict) -> Transaction:
    return Transaction(
        transaction_id    =item["transaction_id"],
        user_id           =item["user_id"],
        amount            =float(item["amount"]),
        currency          =item["currency"],
        merchant_id       =item["merchant_id"],
        merchant_category =item["merchant_category"],
        timestamp         =datetime.fromisoformat(item["timestamp"]),
        ip_address        =item["ip_address"],
        device_fingerprint=item["device_fingerprint"],
        latitude          =float(item.get("latitude", "0")),
        longitude         =float(item.get("longitude", "0")),
        payment_method    =item["payment_method"],
        card_last4        =item["card_last4"],
    )


def _build_minimal_context(txn: Transaction) -> TransactionContext:
    """Build a minimal context for rule evaluation.

    In production, enrich via the same DynamoDB GSI velocity queries as fraud_engine.
    Here we use stored item attributes or safe defaults.
    """
    return TransactionContext(
        transaction       =txn,
        user_txn_count_1h =0,
        user_txn_count_24h=0,
        user_txn_count_7d =0,
        user_mean_amount  =float(os.environ.get("_TEST_USER_MEAN", "100.0")),
        user_stddev_amount=float(os.environ.get("_TEST_USER_STDDEV", "50.0")),
        home_country      =os.environ.get("_TEST_HOME_COUNTRY", "US"),
        geo_risk_score    =0.0,
        device_seen_before=True,
        device_trust_score=1.0,
    )


def _combine_score(ml_score: float, violations: list[str]) -> float:
    """Combine ML score and rule violations into a single fraud probability.

    ML score is the primary signal; business rules provide an additive boost
    (max +0.15) so a clean model score is not diluted by zero rule hits.
    When SageMaker is down (ml_score < 0) we use rule score only, scaled by 1.5.
    """
    rule_score = len(violations) / max(MAX_RULES, 1)
    if ml_score < 0:
        return min(rule_score * 1.5, 1.0)
    return min(ml_score + 0.15 * rule_score, 1.0)


def _to_decision(final_score: float) -> DecisionType:
    if final_score >= BLOCK_THRESHOLD:
        return DecisionType.BLOCK
    if final_score >= CHALLENGE_THRESHOLD:
        return DecisionType.CHALLENGE
    return DecisionType.APPROVE


def _to_fraud_status(decision: DecisionType) -> FraudStatus:
    return {
        DecisionType.APPROVE:   FraudStatus.APPROVED,
        DecisionType.BLOCK:     FraudStatus.BLOCKED,
        DecisionType.CHALLENGE: FraudStatus.CHALLENGED,
    }[decision]


def _update_status(txn_id: str, status: FraudStatus, decision: DecisionType) -> bool:
    """Conditional update — returns False if another engine already decided (idempotent)."""
    try:
        with_retry(
            _txn_table.update_item,
            Key={"transaction_id": txn_id},
            UpdateExpression="SET #s = :status, decision = :decision, decided_at = :now",
            ConditionExpression=Attr("status").is_in([FraudStatus.PENDING, FraudStatus.PROCESSING]),
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":status":   str(status),
                ":decision": str(decision),
                ":now":      datetime.now(timezone.utc).isoformat(),
            },
            retryable_codes=_DYNAMO_RETRYABLE_CODES,
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            log.info("Double-decision guard: transaction_id=%s already decided", txn_id)
            return False
        raise


def handler(event: dict, context: Any) -> dict:
    """EventBridge FRAUD_ANALYZED handler."""
    start_ms = int(time.monotonic() * 1000)
    detail   = event.get("detail", {})
    txn_id   = detail.get("transaction_id", "unknown")

    _log_handler.addFilter(TransactionContextFilter(txn_id))
    log.info("Decision engine invoked ml_score=%.4f", detail.get("ml_score", -1.0))

    try:
        item = _fetch_transaction(txn_id)
        txn  = _build_transaction(item)
        ctx  = _build_minimal_context(txn)
    except Exception as exc:
        log.error("Failed to fetch transaction: %s", exc)
        raise

    violations  = evaluate_rules(txn, ctx)
    ml_score    = float(detail.get("ml_score", -1.0))
    final_score = _combine_score(ml_score, violations)
    decision    = _to_decision(final_score)
    status      = _to_fraud_status(decision)

    already_decided = not _update_status(txn_id, status, decision)

    latency_ms = int(time.monotonic() * 1000) - start_ms
    fraud_decision = FraudDecision(
        transaction_id=txn_id,
        decision      =decision,
        reason        =f"score={final_score:.4f} ml={ml_score:.4f} rules={violations}",
        confidence    =final_score,
        latency_ms    =latency_ms,
    )

    if not already_decided:
        now = datetime.now(timezone.utc)
        _events.put_events(Entries=[{
            "Source":       "fraud-detection",
            "DetailType":   EventType.DECISION_MADE,
            "EventBusName": _env("EVENTBRIDGE_BUS_NAME"),
            "Detail":       json.dumps({
                "schema_version": "1.0",
                "transaction_id": txn_id,
                "decision":       str(decision),
                "reason":         fraud_decision.reason,
                "confidence":     final_score,
                "latency_ms":     latency_ms,
                "decided_at":     now.isoformat(),
            }),
        }])

        _sqs.send_message(
            QueueUrl=_env("RESPONSE_QUEUE_URL"),
            MessageBody=json.dumps({
                "transaction_id": txn_id,
                "decision":       str(decision),
                "confidence":     final_score,
            }),
            MessageAttributes={
                "transaction_id": {"DataType": "String", "StringValue": txn_id},
            },
        )
        log.info("Decision=%s latency_ms=%d", decision, latency_ms)

    return {
        "transaction_id": txn_id,
        "decision":       str(fraud_decision.decision),
        "confidence":     fraud_decision.confidence,
        "latency_ms":     fraud_decision.latency_ms,
    }

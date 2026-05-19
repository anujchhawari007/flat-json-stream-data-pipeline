"""Lambda handler — Decision Engine (EventBridge trigger, FRAUD_ANALYZED).

Combines ML score + business rules into a final Approve/Block/Challenge decision:
  1. Re-fetch Transaction from DynamoDB (authoritative source)
  2. Build TransactionContext + run business rules
  3. Combine: final_score = ml_score + RULE_BOOST_WEIGHT * rule_ratio
     (if SageMaker was down ml_score=-1.0: rule-only score × RULE_FALLBACK_SCALE)
  4. Conditional UpdateItem: PENDING/PROCESSING → final status (anti double-decision)
  5. Publish DECISION_MADE to EventBridge + SQS response callback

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
from fraud_detection.common.config import validate_env_vars
from fraud_detection.common.constants import (
    BLOCK_THRESHOLD,
    CHALLENGE_THRESHOLD,
    DecisionType,
    EventType,
    FraudStatus,
)
from fraud_detection.common.logging_setup import TransactionContextFilter, setup_logging
from fraud_detection.models.risk import FraudDecision
from fraud_detection.models.transaction import TransactionContext, transaction_from_dict
from fraud_detection.rules.business_rules import MAX_RULES, evaluate_rules

log, _log_handler = setup_logging("decision_engine")

validate_env_vars("FRAUD_TRANSACTIONS_TABLE", "EVENTBRIDGE_BUS_NAME", "RESPONSE_QUEUE_URL")

_txn_table = boto3.resource("dynamodb").Table(os.environ["FRAUD_TRANSACTIONS_TABLE"])
_events    = boto3.client("events")
_sqs       = boto3.client("sqs")

# Scoring weights — named so they're obvious and easy to tune.
# ML score is primary signal; rules give an additive boost (max +15%).
# When SageMaker is unavailable (ml_score = -1.0), rule score is scaled up
# to compensate for the missing ML signal.
_RULE_BOOST_WEIGHT:    float = 0.15
_RULE_FALLBACK_SCALE:  float = 1.5


def _fetch_transaction(txn_id: str) -> dict:
    resp = _txn_table.get_item(Key={"transaction_id": txn_id})
    item = resp.get("Item")
    if not item:
        raise ValueError(f"Transaction not found: {txn_id}")
    return item


def _build_minimal_context(txn) -> TransactionContext:
    # TODO: fetch user_mean_amount, user_stddev_amount, home_country,
    #       device_seen_before from a user-profile DynamoDB table.
    #       Currently using safe defaults that lean conservative (no violations).
    return TransactionContext(
        transaction       =txn,
        user_txn_count_1h =0,
        user_txn_count_24h=0,
        user_txn_count_7d =0,
        user_mean_amount  =100.0,
        user_stddev_amount=50.0,
        home_country      ="US",
        geo_risk_score    =0.0,
        device_seen_before=True,
        device_trust_score=1.0,
    )


def _combine_score(ml_score: float, violations: list[str]) -> float:
    rule_score = len(violations) / max(MAX_RULES, 1)
    if ml_score < 0:
        return min(rule_score * _RULE_FALLBACK_SCALE, 1.0)
    return min(ml_score + _RULE_BOOST_WEIGHT * rule_score, 1.0)


def _to_decision(score: float) -> DecisionType:
    if score >= BLOCK_THRESHOLD:
        return DecisionType.BLOCK
    if score >= CHALLENGE_THRESHOLD:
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
        txn  = transaction_from_dict(item)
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
            "EventBusName": os.environ["EVENTBRIDGE_BUS_NAME"],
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
            QueueUrl=os.environ["RESPONSE_QUEUE_URL"],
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

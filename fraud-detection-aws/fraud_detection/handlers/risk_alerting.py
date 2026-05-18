"""Lambda handler — Risk Alerting Service (EventBridge trigger).

Triggered by EventBridge rule filtered to FRAUD_ANALYZED events where
risk_level IN [HIGH, CRITICAL].

  HIGH     → SNS email alert
  CRITICAL → SNS email + SMS (critical topic)

SNS failures are logged as WARNING but never raised — the alert path must
not block the decision path which runs in parallel.

Environment variables (validated at cold start):
  ALERT_SNS_TOPIC_ARN     — SNS topic for HIGH risk (email)
  CRITICAL_SNS_TOPIC_ARN  — SNS topic for CRITICAL risk (email + SMS)
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

import boto3

from fraud_detection.common.constants import EventType, RiskLevel
from fraud_detection.common.logging_setup import TransactionContextFilter, setup_logging

log, _log_handler = setup_logging("risk_alerting")

_REQUIRED_ENVS = ["ALERT_SNS_TOPIC_ARN", "CRITICAL_SNS_TOPIC_ARN"]
for _var in _REQUIRED_ENVS:
    if not os.environ.get(_var):
        raise RuntimeError(f"Lambda misconfigured: required env var '{_var}' is not set.")

_sns = boto3.client("sns")


def _send_alert(topic_arn: str, txn_id: str, risk_level: str, detail: dict) -> str | None:
    """Publish SNS alert. Returns MessageId on success, None on failure."""
    try:
        resp = _sns.publish(
            TopicArn=topic_arn,
            Subject=f"[FraudDetection] {risk_level} Risk Transaction Detected",
            Message=json.dumps({
                "transaction_id": txn_id,
                "risk_level":     risk_level,
                "ml_score":       detail.get("ml_score"),
                "rule_violations":detail.get("rule_violations", []),
                "explanation":    detail.get("explanation", {}),
                "alerted_at":     datetime.now(timezone.utc).isoformat(),
            }, indent=2),
            MessageAttributes={"risk_level": {"DataType": "String", "StringValue": risk_level}},
        )
        return resp["MessageId"]
    except Exception as exc:
        log.warning("SNS publish failed for %s alert transaction_id=%s: %s", risk_level, txn_id, exc)
        return None


def handler(event: dict, context: Any) -> dict:
    """EventBridge delivers one event per invocation."""
    detail   = event.get("detail", {})
    txn_id   = detail.get("transaction_id", "unknown")
    risk_lvl = detail.get("risk_level", "")

    _log_handler.addFilter(TransactionContextFilter(txn_id))
    log.info("Risk alert triggered risk_level=%s", risk_lvl)

    msg_id      = None
    alert_channel = "NONE"

    if risk_lvl == RiskLevel.CRITICAL:
        msg_id        = _send_alert(os.environ["CRITICAL_SNS_TOPIC_ARN"], txn_id, risk_lvl, detail)
        alert_channel = "EMAIL_SMS"
    elif risk_lvl == RiskLevel.HIGH:
        msg_id        = _send_alert(os.environ["ALERT_SNS_TOPIC_ARN"], txn_id, risk_lvl, detail)
        alert_channel = "EMAIL"

    if msg_id:
        log.info("Alert sent via %s sns_message_id=%s", alert_channel, msg_id)

    return {
        "transaction_id": txn_id,
        "risk_level":     risk_lvl,
        "alert_channel":  alert_channel,
        "sns_message_id": msg_id,
    }

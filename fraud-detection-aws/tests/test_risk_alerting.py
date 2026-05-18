"""Tests for risk_alerting handler."""
from __future__ import annotations

from unittest.mock import patch

from fraud_detection.handlers import risk_alerting as ra


def _make_event(risk_level: str, txn_id: str = "txn-001") -> dict:
    return {
        "source":      "fraud-detection",
        "detail-type": "FRAUD_ANALYZED",
        "detail": {
            "transaction_id": txn_id,
            "risk_level":     risk_level,
            "ml_score":       0.80,
            "rule_violations":[],
        },
    }


class TestAlertRouting:
    @patch.object(ra, "_sns")
    def test_critical_risk_uses_critical_sns_topic(self, mock_sns):
        mock_sns.publish.return_value = {"MessageId": "msg-critical"}
        import os
        critical_arn = os.environ["CRITICAL_SNS_TOPIC_ARN"]

        result = ra.handler(_make_event("CRITICAL"), None)

        mock_sns.publish.assert_called_once()
        call_kwargs = mock_sns.publish.call_args.kwargs
        assert call_kwargs["TopicArn"] == critical_arn
        assert result["alert_channel"] == "EMAIL_SMS"

    @patch.object(ra, "_sns")
    def test_high_risk_uses_standard_alert_topic(self, mock_sns):
        mock_sns.publish.return_value = {"MessageId": "msg-high"}
        import os
        alert_arn = os.environ["ALERT_SNS_TOPIC_ARN"]

        result = ra.handler(_make_event("HIGH"), None)

        call_kwargs = mock_sns.publish.call_args.kwargs
        assert call_kwargs["TopicArn"] == alert_arn
        assert result["alert_channel"] == "EMAIL"

    @patch.object(ra, "_sns")
    def test_sns_failure_does_not_raise(self, mock_sns):
        mock_sns.publish.side_effect = Exception("SNS down")

        result = ra.handler(_make_event("HIGH"), None)
        assert result["sns_message_id"] is None

    @patch.object(ra, "_sns")
    def test_low_risk_skips_sns(self, mock_sns):
        result = ra.handler(_make_event("LOW"), None)
        mock_sns.publish.assert_not_called()
        assert result["alert_channel"] == "NONE"

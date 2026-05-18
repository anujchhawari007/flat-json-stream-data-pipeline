"""Tests for decision_engine handler."""
from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from fraud_detection.handlers import decision_engine as de
from fraud_detection.common.constants import DecisionType


def _dynamo_item(txn_id: str = "txn-001", status: str = "PENDING") -> dict:
    return {
        "Item": {
            "transaction_id":    txn_id,
            "user_id":           "usr-001",
            "amount":            "250.0",
            "currency":          "USD",
            "merchant_id":       "merch-001",
            "merchant_category": "RETAIL",
            "timestamp":         "2026-05-18T14:00:00+00:00",
            "ip_address":        "203.0.113.1",
            "device_fingerprint":"fp-abc",
            "latitude":          "37.77",
            "longitude":         "-122.41",
            "payment_method":    "CARD",
            "card_last4":        "4242",
            "status":            status,
        }
    }


def _make_event(ml_score: float = 0.30, txn_id: str = "txn-001") -> dict:
    return {
        "source":      "fraud-detection",
        "detail-type": "FRAUD_ANALYZED",
        "detail": {
            "transaction_id": txn_id,
            "ml_score":       ml_score,
            "risk_level":     "LOW",
            "rule_violations":[],
        },
    }


def _conditional_check_error():
    return ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException", "Message": "already decided"}},
        "UpdateItem",
    )


class TestDecisionOutcomes:
    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    @patch.object(de, "_sqs")
    @patch.object(de, "_events")
    @patch.object(de, "_txn_table")
    def test_high_ml_score_blocks_transaction(self, mock_table, mock_events, mock_sqs, mock_bl):
        mock_table.get_item.return_value    = _dynamo_item()
        mock_table.update_item.return_value = {}
        mock_events.put_events.return_value = {}
        mock_sqs.send_message.return_value  = {}
        mock_bl.return_value.get_item.return_value = {}

        result = de.handler(_make_event(ml_score=0.92), None)
        assert result["decision"] == DecisionType.BLOCK

    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    @patch.object(de, "_sqs")
    @patch.object(de, "_events")
    @patch.object(de, "_txn_table")
    def test_medium_score_challenges_transaction(self, mock_table, mock_events, mock_sqs, mock_bl):
        mock_table.get_item.return_value    = _dynamo_item()
        mock_table.update_item.return_value = {}
        mock_events.put_events.return_value = {}
        mock_sqs.send_message.return_value  = {}
        mock_bl.return_value.get_item.return_value = {}

        result = de.handler(_make_event(ml_score=0.65), None)
        assert result["decision"] == DecisionType.CHALLENGE

    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    @patch.object(de, "_sqs")
    @patch.object(de, "_events")
    @patch.object(de, "_txn_table")
    def test_low_score_approves_transaction(self, mock_table, mock_events, mock_sqs, mock_bl):
        mock_table.get_item.return_value    = _dynamo_item()
        mock_table.update_item.return_value = {}
        mock_events.put_events.return_value = {}
        mock_sqs.send_message.return_value  = {}
        mock_bl.return_value.get_item.return_value = {}

        result = de.handler(_make_event(ml_score=0.20), None)
        assert result["decision"] == DecisionType.APPROVE


class TestIdempotency:
    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    @patch.object(de, "_sqs")
    @patch.object(de, "_events")
    @patch.object(de, "_txn_table")
    def test_double_decision_race_handled_gracefully(self, mock_table, mock_events, mock_sqs, mock_bl):
        mock_table.get_item.return_value    = _dynamo_item()
        mock_table.update_item.side_effect  = _conditional_check_error()
        mock_bl.return_value.get_item.return_value = {}

        result = de.handler(_make_event(ml_score=0.20), None)

        assert "decision" in result
        mock_events.put_events.assert_not_called()
        mock_sqs.send_message.assert_not_called()


class TestEventPublishing:
    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    @patch.object(de, "_sqs")
    @patch.object(de, "_events")
    @patch.object(de, "_txn_table")
    def test_decision_made_event_published_to_eventbridge(self, mock_table, mock_events, mock_sqs, mock_bl):
        mock_table.get_item.return_value    = _dynamo_item()
        mock_table.update_item.return_value = {}
        mock_events.put_events.return_value = {}
        mock_sqs.send_message.return_value  = {}
        mock_bl.return_value.get_item.return_value = {}

        de.handler(_make_event(ml_score=0.20), None)

        mock_events.put_events.assert_called_once()
        entry = mock_events.put_events.call_args.kwargs["Entries"][0]
        assert entry["DetailType"] == "DECISION_MADE"
        detail = json.loads(entry["Detail"])
        assert "decision" in detail
        assert "confidence" in detail

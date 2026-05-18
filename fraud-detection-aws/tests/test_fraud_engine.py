"""Tests for fraud_engine handler."""
from __future__ import annotations

import base64
import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from fraud_detection.handlers import fraud_engine as fe_handler
from fraud_detection.common.constants import RiskLevel


def _make_record(payload: dict, seq: str = "seq-001") -> dict:
    encoded = base64.b64encode(json.dumps(payload).encode()).decode()
    return {"kinesis": {"data": encoded, "sequenceNumber": seq}}


_BASE_PAYLOAD = {
    "transaction_id":    "txn-001",
    "user_id":           "usr-001",
    "amount":            150.0,
    "currency":          "USD",
    "merchant_id":       "merch-001",
    "merchant_category": "RETAIL",
    "timestamp":         "2026-05-18T14:00:00+00:00",
    "ip_address":        "203.0.113.1",
    "device_fingerprint":"fp-abc",
    "latitude":          37.77,
    "longitude":         -122.41,
    "payment_method":    "CARD",
    "card_last4":        "4242",
}


class TestHappyPath:
    @patch.object(fe_handler, "_events")
    @patch.object(fe_handler, "_txn_table")
    @patch("fraud_detection.ml.model_scorer.score")
    def test_single_record_processed_no_failures(self, mock_score, mock_table, mock_events):
        mock_score.return_value = 0.30
        mock_table.query.return_value = {"Count": 2}
        mock_events.put_events.return_value = {"FailedEntryCount": 0, "Entries": [{}]}

        event = {"Records": [_make_record(_BASE_PAYLOAD)]}
        result = fe_handler.handler(event, None)

        assert result["batchItemFailures"] == []
        mock_events.put_events.assert_called_once()


class TestSageMakerFallback:
    @patch.object(fe_handler, "_events")
    @patch.object(fe_handler, "_txn_table")
    @patch("fraud_detection.ml.model_scorer.score")
    def test_sagemaker_unavailable_uses_rule_fallback(self, mock_score, mock_table, mock_events):
        mock_score.return_value = -1.0  # SageMaker down
        mock_table.query.return_value = {"Count": 0}
        mock_events.put_events.return_value = {}

        event = {"Records": [_make_record(_BASE_PAYLOAD)]}
        result = fe_handler.handler(event, None)

        assert result["batchItemFailures"] == []
        # Engine should still publish FRAUD_ANALYZED via fallback
        mock_events.put_events.assert_called_once()


class TestPartialBatchFailure:
    @patch.object(fe_handler, "_events")
    @patch.object(fe_handler, "_txn_table")
    @patch("fraud_detection.ml.model_scorer.score")
    def test_corrupt_record_isolated_in_failures(self, mock_score, mock_table, mock_events):
        mock_score.return_value = 0.20
        mock_table.query.return_value = {"Count": 1}
        mock_events.put_events.return_value = {}

        corrupt_record = {"kinesis": {"data": "!!!not-base64!!!", "sequenceNumber": "seq-bad"}}
        good_record    = _make_record(_BASE_PAYLOAD, seq="seq-good")

        event = {"Records": [corrupt_record, good_record]}
        result = fe_handler.handler(event, None)

        failure_seqs = [f["itemIdentifier"] for f in result["batchItemFailures"]]
        assert "seq-bad"  in failure_seqs
        assert "seq-good" not in failure_seqs


class TestRiskLevels:
    @patch.object(fe_handler, "_events")
    @patch.object(fe_handler, "_txn_table")
    @patch("fraud_detection.ml.model_scorer.score")
    def test_high_score_produces_critical_risk_level(self, mock_score, mock_table, mock_events):
        mock_score.return_value = 0.92
        mock_table.query.return_value = {"Count": 0}
        captured = {}
        def capture_events(**kwargs):
            captured["entry"] = kwargs["Entries"][0]
            return {}
        mock_events.put_events.side_effect = capture_events

        event = {"Records": [_make_record(_BASE_PAYLOAD)]}
        fe_handler.handler(event, None)

        detail = json.loads(captured["entry"]["Detail"])
        assert detail["risk_level"] == RiskLevel.CRITICAL

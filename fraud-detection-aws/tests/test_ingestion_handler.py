"""Tests for ingestion_handler."""
from __future__ import annotations

import json
from unittest.mock import MagicMock, call, patch

import pytest
from botocore.exceptions import ClientError

# Handlers are imported after conftest sets env vars.
from fraud_detection.handlers import ingestion_handler as ih


def _make_event(body: dict | None = None, raw: str | None = None) -> dict:
    return {"body": raw if raw is not None else json.dumps(body or {})}


def _conditional_check_error():
    return ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException", "Message": "duplicate"}},
        "PutItem",
    )


def _throttle_error():
    return ClientError(
        {"Error": {"Code": "ThrottlingException", "Message": "throttled"}},
        "PutItem",
    )


_VALID_BODY = {
    "user_id":            "usr-001",
    "amount":             250.0,
    "currency":           "USD",
    "merchant_id":        "merch-001",
    "merchant_category":  "RETAIL",
    "ip_address":         "203.0.113.1",
    "device_fingerprint": "fp-abc",
    "payment_method":     "CARD",
    "card_last4":         "4242",
}


class TestHappyPath:
    @patch.object(ih, "_events")
    @patch.object(ih, "_kinesis")
    @patch.object(ih, "_dynamo")
    def test_returns_202_with_transaction_id(self, mock_dynamo, mock_kinesis, mock_events):
        mock_dynamo.put_item.return_value = {}
        mock_kinesis.put_record.return_value = {"ShardId": "shard-0", "SequenceNumber": "1"}
        mock_events.put_events.return_value = {"FailedEntryCount": 0, "Entries": [{}]}

        resp = ih.handler(_make_event(_VALID_BODY), None)

        assert resp["statusCode"] == 202
        body = json.loads(resp["body"])
        assert "transaction_id" in body
        assert body["status"] == "PENDING"
        mock_dynamo.put_item.assert_called_once()

    @patch.object(ih, "_events")
    @patch.object(ih, "_kinesis")
    @patch.object(ih, "_dynamo")
    def test_generates_uuid_when_not_provided(self, mock_dynamo, mock_kinesis, mock_events):
        mock_dynamo.put_item.return_value = {}
        mock_kinesis.put_record.return_value = {}
        mock_events.put_events.return_value = {}

        resp = ih.handler(_make_event(_VALID_BODY), None)
        txn_id = json.loads(resp["body"])["transaction_id"]

        assert len(txn_id) == 36  # UUID v4 format


class TestValidation:
    def test_missing_required_field_returns_400(self):
        body = {k: v for k, v in _VALID_BODY.items() if k != "amount"}
        resp = ih.handler(_make_event(body), None)
        assert resp["statusCode"] == 400
        assert "amount" in json.loads(resp["body"])["error"]

    def test_invalid_json_returns_400(self):
        resp = ih.handler(_make_event(raw="not-json"), None)
        assert resp["statusCode"] == 400

    def test_zero_amount_returns_400(self):
        body = {**_VALID_BODY, "amount": 0}
        resp = ih.handler(_make_event(body), None)
        assert resp["statusCode"] == 400


class TestIdempotency:
    @patch.object(ih, "_events")
    @patch.object(ih, "_kinesis")
    @patch.object(ih, "_dynamo")
    def test_duplicate_transaction_id_returns_202(self, mock_dynamo, mock_kinesis, mock_events):
        mock_dynamo.put_item.side_effect = _conditional_check_error()
        mock_kinesis.put_record.return_value = {}
        mock_events.put_events.return_value = {}

        body = {**_VALID_BODY, "transaction_id": "txn-existing"}
        resp = ih.handler(_make_event(body), None)

        assert resp["statusCode"] == 202
        assert json.loads(resp["body"])["transaction_id"] == "txn-existing"


class TestRetry:
    @patch("fraud_detection.common.aws_retry.time")
    @patch.object(ih, "_events")
    @patch.object(ih, "_kinesis")
    @patch.object(ih, "_dynamo")
    def test_dynamo_throttle_retries_and_succeeds(self, mock_dynamo, mock_kinesis, mock_events, mock_time):
        mock_time.sleep = MagicMock()
        mock_dynamo.put_item.side_effect = [_throttle_error(), _throttle_error(), {}]
        mock_kinesis.put_record.return_value = {}
        mock_events.put_events.return_value = {}

        resp = ih.handler(_make_event(_VALID_BODY), None)

        assert resp["statusCode"] == 202
        assert mock_dynamo.put_item.call_count == 3

    @patch.object(ih, "_events")
    @patch.object(ih, "_kinesis")
    @patch.object(ih, "_dynamo")
    def test_kinesis_failure_does_not_block_response(self, mock_dynamo, mock_kinesis, mock_events):
        mock_dynamo.put_item.return_value = {}
        mock_kinesis.put_record.side_effect = Exception("Kinesis down")
        mock_events.put_events.return_value = {}

        resp = ih.handler(_make_event(_VALID_BODY), None)
        assert resp["statusCode"] == 202

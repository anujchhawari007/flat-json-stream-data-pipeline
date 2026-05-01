"""Unit tests for the classifier Lambda handler."""
import json
import os
from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest

os.environ.setdefault("CLASSIFICATIONS_TABLE", "test-table")
os.environ.setdefault("COMMUNICATIONS_BUCKET", "test-bucket")
os.environ.setdefault("CLASSIFIER_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123/q")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

_RAW_MESSAGE = {"message": "I need a refund for order 123."}
_GOOD_BEDROCK_RESPONSE = json.dumps({"reason_code": "Refund Request", "reason_summary": "L1.\nL2."})


def _sqs_record(communication_id: str = "comm-1", seller_id: str = "seller-1", msg_id: str = "msg-1") -> dict:
    return {
        "messageId": msg_id,
        "body": json.dumps(
            {
                "communication_id": communication_id,
                "seller_id": seller_id,
                "s3_bucket": "test-bucket",
                "s3_key": f"communications/{communication_id}.json",
                "channel": "email",
                "created_at": "2024-01-01T00:00:00+00:00",
            }
        ),
    }


def _sqs_event(*records) -> dict:
    return {"Records": list(records)}


def _make_bedrock_body(code: str = "Refund Request", summary: str = "L1.\nL2.") -> dict:
    text = json.dumps({"reason_code": code, "reason_summary": summary})
    return {"body": BytesIO(json.dumps({"content": [{"text": text}]}).encode())}


@pytest.fixture()
def mock_dynamo_table():
    with patch("shared.dynamo_client.boto3.resource") as mock_resource:
        mock_table = MagicMock()
        mock_resource.return_value.Table.return_value = mock_table
        yield mock_table


@pytest.fixture()
def mock_s3_get():
    """Patch S3Client.get_communication to avoid boto3 client setup."""
    with patch("shared.s3_client.S3Client.get_communication", return_value=_RAW_MESSAGE) as mock_get:
        yield mock_get


@pytest.fixture()
def mock_bedrock():
    with patch("shared.bedrock_client.boto3.client") as mock_boto:
        mock_client = MagicMock()
        mock_boto.return_value = mock_client
        mock_client.invoke_model.return_value = _make_bedrock_body()
        yield mock_client


@pytest.fixture()
def mock_s3_put():
    """Patch S3Client.__init__ to suppress boto3 client creation for the empty-bucket client."""
    with patch("shared.s3_client.boto3.client") as mock_boto:
        mock_s3 = MagicMock()
        mock_boto.return_value = mock_s3
        yield mock_s3


def _reload_and_call(event: dict) -> dict:
    import importlib
    import lambdas.classifier.handler as h
    importlib.reload(h)
    return h.handler(event, None)


class TestClassifierHandler:
    def test_successful_classification_no_failures(
        self, mock_s3_put, mock_s3_get, mock_dynamo_table, mock_bedrock
    ):
        result = _reload_and_call(_sqs_event(_sqs_record()))
        assert result["batchItemFailures"] == []

    def test_dynamo_update_called_on_success(
        self, mock_s3_put, mock_s3_get, mock_dynamo_table, mock_bedrock
    ):
        _reload_and_call(_sqs_event(_sqs_record()))
        assert mock_dynamo_table.update_item.called

    def test_bedrock_failure_returns_batch_item_failure(
        self, mock_s3_put, mock_s3_get, mock_dynamo_table, mock_bedrock
    ):
        mock_bedrock.invoke_model.side_effect = Exception("Bedrock throttled")
        result = _reload_and_call(_sqs_event(_sqs_record()))
        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-1"

    def test_multiple_records_partial_failure(
        self, mock_s3_put, mock_s3_get, mock_dynamo_table, mock_bedrock
    ):
        call_count = 0

        def _side_effect(**kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise Exception("throttle")
            return _make_bedrock_body()

        mock_bedrock.invoke_model.side_effect = _side_effect

        r1 = _sqs_record("c1", msg_id="msg-1")
        r2 = _sqs_record("c2", msg_id="msg-2")
        result = _reload_and_call(_sqs_event(r1, r2))
        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-2"

    def test_empty_batch_succeeds(
        self, mock_s3_put, mock_s3_get, mock_dynamo_table, mock_bedrock
    ):
        result = _reload_and_call({"Records": []})
        assert result["batchItemFailures"] == []

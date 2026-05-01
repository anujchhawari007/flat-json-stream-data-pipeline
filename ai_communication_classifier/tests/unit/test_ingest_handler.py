"""Unit tests for the ingest Lambda handler."""
import json
import os
from unittest.mock import MagicMock, patch

import pytest

# Patch AWS clients before importing the handler
os.environ.setdefault("COMMUNICATIONS_BUCKET", "test-bucket")
os.environ.setdefault("CLASSIFICATIONS_TABLE", "test-table")
os.environ.setdefault("CLASSIFIER_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123/test-queue")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def _make_event(body: dict) -> dict:
    return {"body": json.dumps(body), "pathParameters": None, "queryStringParameters": None}


@pytest.fixture(autouse=True)
def patch_aws():
    with (
        patch("shared.s3_client.boto3.client") as mock_s3_boto,
        patch("shared.dynamo_client.boto3.resource") as mock_dynamo_boto,
        patch("lambdas.ingest.handler._sqs") as mock_sqs,
    ):
        # S3
        mock_s3 = MagicMock()
        mock_s3_boto.return_value = mock_s3
        mock_s3.put_object.return_value = {}

        # DynamoDB
        mock_table = MagicMock()
        mock_dynamo_boto.return_value.Table.return_value = mock_table
        mock_table.put_item.return_value = {}

        # SQS already patched via _sqs module-level
        mock_sqs.send_message.return_value = {"MessageId": "msg-1"}

        yield mock_s3, mock_table, mock_sqs


class TestIngestHandler:
    def _call(self, body: dict) -> dict:
        # Import here so env vars are set first
        import importlib
        import lambdas.ingest.handler as h
        importlib.reload(h)
        return h.handler(_make_event(body), None)

    def test_valid_request_returns_202(self, patch_aws):
        resp = self._call({"seller_id": "S1", "message": "I need help with my payment."})
        assert resp["statusCode"] == 202
        body = json.loads(resp["body"])
        assert body["status"] == "PENDING"
        assert "communication_id" in body

    def test_missing_seller_id_returns_400(self, patch_aws):
        resp = self._call({"message": "Some message"})
        assert resp["statusCode"] == 400

    def test_missing_message_returns_400(self, patch_aws):
        resp = self._call({"seller_id": "S1"})
        assert resp["statusCode"] == 400

    def test_message_too_long_returns_400(self, patch_aws):
        resp = self._call({"seller_id": "S1", "message": "x" * 10_001})
        assert resp["statusCode"] == 400

    def test_invalid_channel_returns_400(self, patch_aws):
        resp = self._call({"seller_id": "S1", "message": "hi", "channel": "fax"})
        assert resp["statusCode"] == 400

    def test_valid_chat_channel_accepted(self, patch_aws):
        resp = self._call({"seller_id": "S1", "message": "refund please", "channel": "chat"})
        assert resp["statusCode"] == 202

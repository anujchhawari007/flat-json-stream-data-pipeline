"""Unit tests for the query Lambda handler."""
import json
import os
from unittest.mock import MagicMock, patch

import pytest

os.environ.setdefault("CLASSIFICATIONS_TABLE", "test-table")
os.environ.setdefault("COMMUNICATIONS_BUCKET", "test-bucket")
os.environ.setdefault("CLASSIFIER_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123/q")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

_SAMPLE_ITEM = {
    "communication_id": "comm-abc",
    "seller_id": "seller-1",
    "channel": "email",
    "reason_code": "Refund Request",
    "reason_summary": "Seller wants a refund for an undelivered item.\nThe package was lost in transit.",
    "status": "CLASSIFIED",
    "created_at": "2024-01-01T00:00:00+00:00",
    "classified_at": "2024-01-01T00:01:00+00:00",
    "error_message": None,
    "message": "I want a refund.",
}


@pytest.fixture(autouse=True)
def patch_dynamo():
    with patch("shared.dynamo_client.boto3.resource") as mock_boto:
        mock_table = MagicMock()
        mock_boto.return_value.Table.return_value = mock_table
        mock_table.get_item.return_value = {"Item": _SAMPLE_ITEM}
        mock_table.query.return_value = {"Items": [_SAMPLE_ITEM]}
        yield mock_table


def _event_by_id(comm_id: str) -> dict:
    return {"pathParameters": {"id": comm_id}, "queryStringParameters": None}


def _event_by_seller(seller_id: str, limit: int = None) -> dict:
    qs = {"seller_id": seller_id}
    if limit:
        qs["limit"] = str(limit)
    return {"pathParameters": None, "queryStringParameters": qs}


class TestQueryHandler:
    def _call(self, event: dict) -> dict:
        import importlib
        import lambdas.query.handler as h
        importlib.reload(h)
        return h.handler(event, None)

    def test_get_by_id_returns_200(self, patch_dynamo):
        resp = self._call(_event_by_id("comm-abc"))
        assert resp["statusCode"] == 200
        body = json.loads(resp["body"])
        assert body["reason_code"] == "Refund Request"
        assert "message" not in body  # raw message stripped from response

    def test_get_by_id_not_found_returns_404(self, patch_dynamo):
        patch_dynamo.get_item.return_value = {}
        resp = self._call(_event_by_id("not-exist"))
        assert resp["statusCode"] == 404

    def test_list_by_seller_returns_200(self, patch_dynamo):
        resp = self._call(_event_by_seller("seller-1"))
        assert resp["statusCode"] == 200
        body = json.loads(resp["body"])
        assert body["count"] == 1
        assert body["items"][0]["reason_code"] == "Refund Request"

    def test_no_params_returns_400(self, patch_dynamo):
        resp = self._call({"pathParameters": None, "queryStringParameters": None})
        assert resp["statusCode"] == 400

    def test_limit_clamped_to_100(self, patch_dynamo):
        self._call(_event_by_seller("seller-1", limit=9999))
        call_kwargs = patch_dynamo.query.call_args
        assert call_kwargs.kwargs["Limit"] == 100

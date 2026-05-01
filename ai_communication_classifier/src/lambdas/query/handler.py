"""
Query Lambda — read-only API for retrieving classification results.

Routes:
  GET /communications/{id}          → single record by communication_id
  GET /communications?seller_id=X   → all records for a seller (GSI)
"""
from __future__ import annotations

import json
import logging
import os
import sys

sys.path.insert(0, "/opt/python")

from shared.dynamo_client import DynamoClient

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_TABLE = os.environ["CLASSIFICATIONS_TABLE"]
_REGION = os.environ.get("AWS_REGION", "us-east-1")

_dynamo = DynamoClient(table_name=_TABLE, region=_REGION)


def handler(event: dict, context) -> dict:
    try:
        path_params = event.get("pathParameters") or {}
        query_params = event.get("queryStringParameters") or {}

        communication_id = path_params.get("id")
        seller_id = query_params.get("seller_id")

        if communication_id:
            return _get_by_id(communication_id)
        if seller_id:
            return _list_by_seller(seller_id, query_params)

        return _response(400, {"error": "Provide path param 'id' or query param 'seller_id'"})

    except Exception as exc:
        logger.exception("Unexpected error in query handler: %s", exc)
        return _response(500, {"error": "Internal server error"})


# ------------------------------------------------------------------
# helpers
# ------------------------------------------------------------------

def _get_by_id(communication_id: str) -> dict:
    item = _dynamo.get_by_id(communication_id)
    if not item:
        return _response(404, {"error": f"communication_id '{communication_id}' not found"})
    return _response(200, _format_item(item))


def _list_by_seller(seller_id: str, query_params: dict) -> dict:
    try:
        limit = int(query_params.get("limit", 50))
        limit = max(1, min(limit, 100))
    except ValueError:
        limit = 50

    items = _dynamo.list_by_seller(seller_id=seller_id, limit=limit)
    return _response(200, {"seller_id": seller_id, "count": len(items), "items": [_format_item(i) for i in items]})


def _format_item(item: dict) -> dict:
    """Strip the raw message body from query responses to keep payloads lean."""
    return {
        "communication_id": item.get("communication_id"),
        "seller_id": item.get("seller_id"),
        "channel": item.get("channel"),
        "reason_code": item.get("reason_code"),
        "reason_summary": item.get("reason_summary"),
        "status": item.get("status"),
        "created_at": item.get("created_at"),
        "classified_at": item.get("classified_at"),
        "error_message": item.get("error_message"),
    }


def _response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
        },
        "body": json.dumps(body),
    }

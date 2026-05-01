"""
Ingest Lambda — entry point for seller communications.

Flow: API Gateway POST /communications
  → validate input
  → store raw payload in S3
  → write PENDING record to DynamoDB
  → enqueue SQS message for async classification
  → return 202 Accepted with communication_id
"""
from __future__ import annotations

import json
import logging
import os

import boto3

# Lambda layers / shared code lives one level up at runtime
import sys
sys.path.insert(0, "/opt/python")

from shared.dynamo_client import DynamoClient
from shared.models import SellerCommunication, SQSMessage
from shared.s3_client import S3Client

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Environment variables injected by CDK
_BUCKET = os.environ["COMMUNICATIONS_BUCKET"]
_TABLE = os.environ["CLASSIFICATIONS_TABLE"]
_QUEUE_URL = os.environ["CLASSIFIER_QUEUE_URL"]
_REGION = os.environ.get("AWS_REGION", "us-east-1")

_sqs = boto3.client("sqs", region_name=_REGION)
_s3_client = S3Client(bucket_name=_BUCKET, region=_REGION)
_dynamo = DynamoClient(table_name=_TABLE, region=_REGION)


def handler(event: dict, context) -> dict:
    try:
        body = _parse_body(event)
        communication = _build_communication(body)

        # 1. Persist raw message to S3
        s3_key = _s3_client.put_communication(
            communication_id=communication.communication_id,
            payload=communication.to_dict(),
        )

        # 2. Write PENDING record so callers can poll immediately
        _dynamo.put_pending(
            communication_id=communication.communication_id,
            seller_id=communication.seller_id,
            channel=communication.channel,
            created_at=communication.created_at,
        )

        # 3. Enqueue for async classification
        sqs_msg = SQSMessage(
            communication_id=communication.communication_id,
            seller_id=communication.seller_id,
            s3_bucket=_BUCKET,
            s3_key=s3_key,
            channel=communication.channel,
            created_at=communication.created_at,
        )
        _sqs.send_message(
            QueueUrl=_QUEUE_URL,
            MessageBody=json.dumps(sqs_msg.to_dict()),
            MessageAttributes={
                "seller_id": {
                    "DataType": "String",
                    "StringValue": communication.seller_id,
                }
            },
        )

        logger.info(
            "Ingested communication_id=%s seller_id=%s",
            communication.communication_id,
            communication.seller_id,
        )

        return _response(
            202,
            {
                "communication_id": communication.communication_id,
                "status": "PENDING",
                "message": "Communication accepted — classification in progress.",
            },
        )

    except (KeyError, ValueError) as exc:
        logger.warning("Bad request: %s", exc)
        return _response(400, {"error": str(exc)})
    except Exception as exc:
        logger.exception("Unexpected error during ingest: %s", exc)
        return _response(500, {"error": "Internal server error"})


# ------------------------------------------------------------------
# helpers
# ------------------------------------------------------------------

def _parse_body(event: dict) -> dict:
    raw = event.get("body") or "{}"
    if isinstance(raw, str):
        return json.loads(raw)
    return raw


def _build_communication(body: dict) -> SellerCommunication:
    seller_id = (body.get("seller_id") or "").strip()
    message = (body.get("message") or "").strip()
    channel = (body.get("channel") or "email").strip().lower()

    if not seller_id:
        raise ValueError("'seller_id' is required")
    if not message:
        raise ValueError("'message' is required")
    if len(message) > 10_000:
        raise ValueError("'message' exceeds 10,000 character limit")
    if channel not in {"email", "chat", "ticket"}:
        raise ValueError("'channel' must be one of: email, chat, ticket")

    return SellerCommunication(seller_id=seller_id, message=message, channel=channel)


def _response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
        },
        "body": json.dumps(body),
    }

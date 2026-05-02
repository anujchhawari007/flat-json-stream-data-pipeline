"""
Classifier Lambda — triggered by SQS.

Flow: SQS event (batch of 1-10 records)
  → fetch raw communication from S3
  → invoke Bedrock (Claude) for 2-word reason code + 2-line summary
  → persist ClassificationResult to DynamoDB
  → on failure: mark FAILED and let SQS retry / route to DLQ
"""
from __future__ import annotations

import json
import logging
import os
import sys

sys.path.insert(0, "/opt/python")

from shared.bedrock_client import BedrockClassifier
from shared.dynamo_client import DynamoClient
from shared.models import ClassificationResult, ClassificationStatus, SQSMessage
from shared.s3_client import S3Client

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_TABLE = os.environ["CLASSIFICATIONS_TABLE"]
_REGION = os.environ.get("AWS_REGION", "us-east-1")
_MODEL_ID = os.environ.get(
    "BEDROCK_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0"
)

_s3_client = S3Client(bucket_name="", region=_REGION)   # bucket resolved per-message
_dynamo = DynamoClient(table_name=_TABLE, region=_REGION)
_bedrock = BedrockClassifier(region=_REGION, model_id=_MODEL_ID)


def handler(event: dict, context) -> dict:
    """
    SQS trigger — process each record independently.
    Return batch item failures so SQS only retries failed records.
    """
    batch_item_failures = []

    for record in event.get("Records", []):
        message_id = record["messageId"]
        try:
            _process_record(record)
        except Exception as exc:
            logger.exception("Failed to process messageId=%s: %s", message_id, exc)
            batch_item_failures.append({"itemIdentifier": message_id})

    return {"batchItemFailures": batch_item_failures}


# ------------------------------------------------------------------
# core
# ------------------------------------------------------------------

def _process_record(record: dict) -> None:
    sqs_payload = json.loads(record["body"])
    msg = SQSMessage(
        communication_id=sqs_payload["communication_id"],
        seller_id=sqs_payload["seller_id"],
        s3_bucket=sqs_payload["s3_bucket"],
        s3_key=sqs_payload["s3_key"],
        channel=sqs_payload["channel"],
        created_at=sqs_payload["created_at"],
    )

    logger.info(
        "Classifying communication_id=%s seller_id=%s",
        msg.communication_id,
        msg.seller_id,
    )

    # Fetch raw message text from S3
    s3 = S3Client(bucket_name=msg.s3_bucket, region=_REGION)
    raw_payload = s3.get_communication(msg.s3_key)
    message_text: str = raw_payload["message"]

    try:
        reason_code, reason_summary = _bedrock.classify(message_text)
        status = ClassificationStatus.CLASSIFIED
        error_message = None
    except Exception as exc:
        logger.exception("Bedrock classification failed: %s", exc)
        _dynamo.update_failed(
            communication_id=msg.communication_id,
            error_message=str(exc),
        )
        raise  # let SQS retry

    result = ClassificationResult(
        communication_id=msg.communication_id,
        seller_id=msg.seller_id,
        message=message_text,
        reason_code=reason_code,
        reason_summary=reason_summary,
        status=status,
        channel=msg.channel,
        created_at=msg.created_at,
        error_message=error_message,
    )
    _dynamo.update_classified(result)

    logger.info(
        "Classified communication_id=%s reason_code=%r",
        msg.communication_id,
        reason_code,
    )

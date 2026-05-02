"""
DynamoDB client for persisting and querying classification results.
"""
from __future__ import annotations

import logging
from typing import Optional

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from shared.models import ClassificationResult, ClassificationStatus

logger = logging.getLogger(__name__)


class DynamoClient:
    def __init__(self, table_name: str, region: str = "us-east-1") -> None:
        self._table = boto3.resource("dynamodb", region_name=region).Table(table_name)

    # ------------------------------------------------------------------
    # writes
    # ------------------------------------------------------------------

    def put_pending(self, communication_id: str, seller_id: str, channel: str, created_at: str) -> None:
        """Insert a PENDING record immediately after ingest."""
        self._table.put_item(
            Item={
                "communication_id": communication_id,
                "seller_id": seller_id,
                "channel": channel,
                "created_at": created_at,
                "status": ClassificationStatus.PENDING.value,
                "reason_code": "",
                "reason_summary": "",
                "classified_at": "",
                "error_message": None,
            },
            ConditionExpression="attribute_not_exists(communication_id)",
        )
        logger.info("Inserted PENDING record communication_id=%s", communication_id)

    def update_classified(self, result: ClassificationResult) -> None:
        """Update record with AI classification output."""
        self._table.update_item(
            Key={"communication_id": result.communication_id},
            UpdateExpression=(
                "SET #st = :status, reason_code = :rc, reason_summary = :rs, "
                "classified_at = :cat, error_message = :err"
            ),
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":status": result.status.value,
                ":rc": result.reason_code,
                ":rs": result.reason_summary,
                ":cat": result.classified_at,
                ":err": result.error_message,
            },
        )
        logger.info(
            "Updated classification communication_id=%s status=%s",
            result.communication_id,
            result.status.value,
        )

    def update_failed(self, communication_id: str, error_message: str) -> None:
        """Mark a record as FAILED with an error message."""
        self._table.update_item(
            Key={"communication_id": communication_id},
            UpdateExpression="SET #st = :status, error_message = :err",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":status": ClassificationStatus.FAILED.value,
                ":err": error_message,
            },
        )
        logger.error("Marked FAILED communication_id=%s error=%s", communication_id, error_message)

    # ------------------------------------------------------------------
    # reads
    # ------------------------------------------------------------------

    def get_by_id(self, communication_id: str) -> Optional[dict]:
        """Fetch a single classification record by primary key."""
        try:
            response = self._table.get_item(Key={"communication_id": communication_id})
            return response.get("Item")
        except ClientError as exc:
            logger.exception("DynamoDB get_item failed: %s", exc)
            raise

    def list_by_seller(self, seller_id: str, limit: int = 50) -> list[dict]:
        """Query all records for a seller via the seller_id GSI."""
        try:
            response = self._table.query(
                IndexName="seller_id-index",
                KeyConditionExpression=Key("seller_id").eq(seller_id),
                Limit=limit,
                ScanIndexForward=False,  # newest first
            )
            return response.get("Items", [])
        except ClientError as exc:
            logger.exception("DynamoDB query failed: %s", exc)
            raise

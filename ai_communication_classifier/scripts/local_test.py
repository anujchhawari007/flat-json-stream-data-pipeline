#!/usr/bin/env python3
"""
Local smoke-test script — simulates the full pipeline using in-memory stubs.
No AWS credentials or deployed resources required.

Usage:
  PYTHONPATH=src:src/shared:src/lambdas python scripts/local_test.py
"""
from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timezone
from typing import Optional

# Add shared modules to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "shared"))

from models import (
    ClassificationResult,
    ClassificationStatus,
    SellerCommunication,
    SQSMessage,
)

# ---------------------------------------------------------------------------
# In-memory stores (simulate S3 + DynamoDB + SQS)
# ---------------------------------------------------------------------------
_S3_STORE: dict[str, dict] = {}
_DYNAMO_STORE: dict[str, dict] = {}
_SQS_QUEUE: list[dict] = []


class _FakeS3Client:
    def __init__(self, bucket_name: str, **_):
        self.bucket = bucket_name

    def put_communication(self, communication_id: str, payload: dict) -> str:
        key = f"communications/{communication_id}.json"
        _S3_STORE[key] = payload
        return key

    def get_communication(self, s3_key: str) -> dict:
        return _S3_STORE[s3_key]


class _FakeDynamoClient:
    def __init__(self, table_name: str, **_):
        self.table = table_name

    def put_pending(self, communication_id: str, seller_id: str, channel: str, created_at: str) -> None:
        _DYNAMO_STORE[communication_id] = {
            "communication_id": communication_id,
            "seller_id": seller_id,
            "channel": channel,
            "created_at": created_at,
            "status": ClassificationStatus.PENDING.value,
            "reason_code": "",
            "reason_summary": "",
        }

    def update_classified(self, result: ClassificationResult) -> None:
        _DYNAMO_STORE[result.communication_id].update({
            "status": result.status.value,
            "reason_code": result.reason_code,
            "reason_summary": result.reason_summary,
            "classified_at": result.classified_at,
        })

    def get_by_id(self, communication_id: str) -> Optional[dict]:
        return _DYNAMO_STORE.get(communication_id)

    def list_by_seller(self, seller_id: str, limit: int = 50) -> list[dict]:
        return [v for v in _DYNAMO_STORE.values() if v["seller_id"] == seller_id][:limit]


# ---------------------------------------------------------------------------
# Mock Bedrock classification responses
# ---------------------------------------------------------------------------
MOCK_CLASSIFICATIONS = [
    (
        "Payment Dispute",
        "The seller has not received payment for completed orders.\n"
        "The funds appear missing despite successful transaction records.",
    ),
    (
        "Account Suspended",
        "The seller's account has been suspended without prior notification.\n"
        "No policy violations were identified that would justify this action.",
    ),
    (
        "Refund Request",
        "A refund is needed for a damaged product received by the customer.\n"
        "The seller is unable to process the refund due to a system error.",
    ),
    (
        "Shipping Delay",
        "The shipping carrier has lost the seller's package in transit.\n"
        "The tracking shows delivery but the customer has not received the item.",
    ),
    (
        "Fee Dispute",
        "The seller is being charged a higher commission rate than contractually agreed.\n"
        "A review of the fee structure is required to correct the discrepancy.",
    ),
]

SAMPLE_COMMUNICATIONS = [
    {
        "seller_id": "seller-001",
        "message": "I have not received payment for my last 5 orders. Money is missing.",
        "channel": "email",
    },
    {
        "seller_id": "seller-002",
        "message": "My account was suspended without warning and no policy violations.",
        "channel": "ticket",
    },
    {
        "seller_id": "seller-003",
        "message": "Customer says package arrived damaged. Need to process a refund but system won't allow it.",
        "channel": "chat",
    },
    {
        "seller_id": "seller-004",
        "message": "Shipping carrier lost my package. Tracking shows delivered but customer got nothing.",
        "channel": "email",
    },
    {
        "seller_id": "seller-005",
        "message": "I'm being charged 15% commission but my contract says 12%. Review my fees.",
        "channel": "ticket",
    },
]


def run() -> None:
    print("\n" + "=" * 62)
    print("  AI Communication Classifier — Local Smoke Test")
    print("=" * 62)

    s3_client = _FakeS3Client(bucket_name="local-bucket")
    dynamo_client = _FakeDynamoClient(table_name="local-table")

    # ------------------------------------------------------------------
    # INGEST PHASE
    # ------------------------------------------------------------------
    print("\n--- INGEST PHASE ---")
    sqs_messages: list[SQSMessage] = []

    for comm_data in SAMPLE_COMMUNICATIONS:
        comm = SellerCommunication(
            seller_id=comm_data["seller_id"],
            message=comm_data["message"],
            channel=comm_data["channel"],
        )
        s3_key = s3_client.put_communication(comm.communication_id, comm.to_dict())
        dynamo_client.put_pending(
            communication_id=comm.communication_id,
            seller_id=comm.seller_id,
            channel=comm.channel,
            created_at=comm.created_at,
        )
        sqs_messages.append(
            SQSMessage(
                communication_id=comm.communication_id,
                seller_id=comm.seller_id,
                s3_bucket="local-bucket",
                s3_key=s3_key,
                channel=comm.channel,
                created_at=comm.created_at,
            )
        )
        print(f"  [+] Ingested seller={comm.seller_id}  id={comm.communication_id[:8]}…  status=PENDING")

    # ------------------------------------------------------------------
    # CLASSIFICATION PHASE
    # ------------------------------------------------------------------
    print("\n--- CLASSIFICATION PHASE (mock Bedrock) ---")

    for i, sqs_msg in enumerate(sqs_messages):
        raw = s3_client.get_communication(sqs_msg.s3_key)
        reason_code, reason_summary = MOCK_CLASSIFICATIONS[i]

        result = ClassificationResult(
            communication_id=sqs_msg.communication_id,
            seller_id=sqs_msg.seller_id,
            message=raw["message"],
            reason_code=reason_code,
            reason_summary=reason_summary,
            status=ClassificationStatus.CLASSIFIED,
            channel=sqs_msg.channel,
            created_at=sqs_msg.created_at,
        )
        dynamo_client.update_classified(result)
        print(f"  [+] seller={sqs_msg.seller_id}  reason_code=[{reason_code}]")

    # ------------------------------------------------------------------
    # QUERY PHASE
    # ------------------------------------------------------------------
    print("\n--- QUERY PHASE ---")
    for sqs_msg in sqs_messages:
        item = dynamo_client.get_by_id(sqs_msg.communication_id)
        assert item, f"Missing item {sqs_msg.communication_id}"
        assert item["status"] == "CLASSIFIED"
        words = item["reason_code"].split()
        assert len(words) == 2, f"reason_code not 2 words: {item['reason_code']!r}"
        lines = [l for l in item["reason_summary"].split("\n") if l.strip()]
        assert len(lines) == 2, f"reason_summary not 2 lines: {item['reason_summary']!r}"

        print(f"\n  communication_id : {item['communication_id']}")
        print(f"  seller_id        : {item['seller_id']}")
        print(f"  channel          : {item['channel']}")
        print(f"  status           : {item['status']}")
        print(f"  reason_code      : {item['reason_code']}")
        print(f"  reason_summary   :")
        for line in item["reason_summary"].split("\n"):
            if line.strip():
                print(f"    {line}")

    # Verify seller list query
    seller_items = dynamo_client.list_by_seller("seller-001")
    assert len(seller_items) == 1

    print("\n" + "=" * 62)
    print("  All assertions PASSED")
    print("=" * 62 + "\n")


if __name__ == "__main__":
    run()

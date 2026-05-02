"""
Integration tests — exercise the full pipeline against real AWS resources.

These tests are skipped unless all required environment variables are set.
Run with:
  INTEGRATION=1 \
  COMMUNICATIONS_BUCKET=<bucket> \
  CLASSIFICATIONS_TABLE=<table> \
  CLASSIFIER_QUEUE_URL=<url> \
  AWS_REGION=us-east-1 \
  pytest tests/integration/
"""
from __future__ import annotations

import json
import os
import time
import uuid

import boto3
import pytest

REQUIRED_VARS = (
    "COMMUNICATIONS_BUCKET",
    "CLASSIFICATIONS_TABLE",
    "CLASSIFIER_QUEUE_URL",
)

skip_unless_integration = pytest.mark.skipif(
    not os.environ.get("INTEGRATION"),
    reason="Set INTEGRATION=1 and AWS env vars to run integration tests",
)


@pytest.fixture(scope="module")
def aws_clients():
    region = os.environ.get("AWS_REGION", "us-east-1")
    return {
        "s3": boto3.client("s3", region_name=region),
        "dynamodb": boto3.resource("dynamodb", region_name=region),
        "sqs": boto3.client("sqs", region_name=region),
        "bedrock": boto3.client("bedrock-runtime", region_name=region),
    }


@skip_unless_integration
class TestEndToEnd:
    """
    Validates the full ingest → classify → query pipeline.
    Requires deployed AWS resources (use `cdk deploy` first).
    """

    def test_ingest_stores_in_s3(self, aws_clients):
        s3 = aws_clients["s3"]
        bucket = os.environ["COMMUNICATIONS_BUCKET"]
        comm_id = str(uuid.uuid4())
        payload = {
            "communication_id": comm_id,
            "seller_id": "integration-test-seller",
            "message": "I haven't received payment for my last 3 orders.",
            "channel": "email",
        }

        # Directly write to S3 (simulates ingest Lambda)
        key = f"communications/{comm_id}.json"
        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(payload))

        # Verify
        obj = s3.get_object(Bucket=bucket, Key=key)
        stored = json.loads(obj["Body"].read())
        assert stored["communication_id"] == comm_id

    def test_classifier_writes_to_dynamodb(self, aws_clients):
        """
        Sends an SQS message and polls DynamoDB until CLASSIFIED or timeout.
        """
        region = os.environ.get("AWS_REGION", "us-east-1")
        sqs = aws_clients["sqs"]
        table = aws_clients["dynamodb"].Table(os.environ["CLASSIFICATIONS_TABLE"])
        s3 = aws_clients["s3"]
        bucket = os.environ["COMMUNICATIONS_BUCKET"]
        queue_url = os.environ["CLASSIFIER_QUEUE_URL"]

        comm_id = str(uuid.uuid4())
        message = "My account was suspended without any prior notice and I need this resolved urgently."

        # Seed S3
        key = f"communications/{comm_id}.json"
        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps({"message": message}))

        # Seed DynamoDB as PENDING
        table.put_item(Item={
            "communication_id": comm_id,
            "seller_id": "int-test-seller",
            "channel": "ticket",
            "status": "PENDING",
            "created_at": "2024-01-01T00:00:00+00:00",
        })

        # Send SQS
        sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps({
                "communication_id": comm_id,
                "seller_id": "int-test-seller",
                "s3_bucket": bucket,
                "s3_key": key,
                "channel": "ticket",
                "created_at": "2024-01-01T00:00:00+00:00",
            }),
        )

        # Poll DynamoDB up to 60 s
        deadline = time.time() + 60
        item = None
        while time.time() < deadline:
            response = table.get_item(Key={"communication_id": comm_id})
            item = response.get("Item")
            if item and item.get("status") in ("CLASSIFIED", "FAILED"):
                break
            time.sleep(5)

        assert item is not None, "No DynamoDB item found"
        assert item["status"] == "CLASSIFIED", f"Unexpected status: {item['status']}"
        assert len(item["reason_code"].split()) == 2, f"reason_code not 2 words: {item['reason_code']}"
        summary_lines = [l for l in item["reason_summary"].split("\n") if l.strip()]
        assert len(summary_lines) >= 1, "reason_summary is empty"

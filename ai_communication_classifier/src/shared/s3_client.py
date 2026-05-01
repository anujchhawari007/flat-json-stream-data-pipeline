"""
S3 client for storing and retrieving raw seller communications.
"""
from __future__ import annotations

import json
import logging

import boto3
from botocore.config import Config

logger = logging.getLogger(__name__)


class S3Client:
    def __init__(self, bucket_name: str, region: str = "us-east-1") -> None:
        self._bucket = bucket_name
        self._s3 = boto3.client(
            "s3",
            region_name=region,
            config=Config(retries={"max_attempts": 3, "mode": "adaptive"}),
        )

    def put_communication(self, communication_id: str, payload: dict) -> str:
        """Store communication JSON and return the S3 key."""
        key = f"communications/{communication_id}.json"
        self._s3.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=json.dumps(payload, ensure_ascii=False),
            ContentType="application/json",
            ServerSideEncryption="AES256",
        )
        logger.info("Stored communication s3://%s/%s", self._bucket, key)
        return key

    def get_communication(self, s3_key: str) -> dict:
        """Fetch and parse a communication JSON from S3."""
        response = self._s3.get_object(Bucket=self._bucket, Key=s3_key)
        body = response["Body"].read().decode("utf-8")
        return json.loads(body)

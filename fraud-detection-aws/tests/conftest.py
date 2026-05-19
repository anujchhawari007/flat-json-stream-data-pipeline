"""Shared pytest fixtures and environment setup for fraud_detection tests."""
from __future__ import annotations

import os

# Prevent boto3 from hitting the real AWS credential chain.
os.environ.setdefault("AWS_ACCESS_KEY_ID",     "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("AWS_DEFAULT_REGION",    "us-east-1")

# Required env vars for all Lambda handlers.
os.environ.setdefault("FRAUD_TRANSACTIONS_TABLE",  "test-fraud-transactions")
os.environ.setdefault("FRAUD_BLACKLIST_TABLE",     "test-fraud-blacklist")
os.environ.setdefault("KINESIS_STREAM_NAME",       "test-fraud-stream")
os.environ.setdefault("EVENTBRIDGE_BUS_NAME",      "test-fraud-bus")
os.environ.setdefault("SAGEMAKER_ENDPOINT_NAME",   "test-fraud-endpoint")
os.environ.setdefault("ALERT_SNS_TOPIC_ARN",       "arn:aws:sns:us-east-1:123456789012:test-alerts")
os.environ.setdefault("CRITICAL_SNS_TOPIC_ARN",    "arn:aws:sns:us-east-1:123456789012:test-critical")
os.environ.setdefault("AUDIT_BUCKET",              "test-audit-bucket")
os.environ.setdefault("RESPONSE_QUEUE_URL",        "https://sqs.us-east-1.amazonaws.com/123456789012/test-response")

import pytest
from datetime import datetime, timezone
from fraud_detection.models.transaction import Transaction, TransactionContext


@pytest.fixture
def fake_transaction() -> Transaction:
    return Transaction(
        transaction_id    ="txn-test-001",
        user_id           ="usr-001",
        amount            =150.00,
        currency          ="USD",
        merchant_id       ="merch-001",
        merchant_category ="RETAIL",
        timestamp         =datetime(2026, 5, 18, 14, 0, 0, tzinfo=timezone.utc),
        ip_address        ="203.0.113.1",
        device_fingerprint="fp-abc123",
        latitude          =37.77,
        longitude         =-122.41,
        payment_method    ="CARD",
        card_last4        ="4242",
    )


@pytest.fixture
def fake_context(fake_transaction) -> TransactionContext:
    return TransactionContext(
        transaction       =fake_transaction,
        user_txn_count_1h =2,
        user_txn_count_24h=5,
        user_txn_count_7d =15,
        user_mean_amount  =100.0,
        user_stddev_amount=30.0,
        home_country      ="US",
        geo_risk_score    =0.1,
        device_seen_before=True,
        device_trust_score=0.9,
    )


def make_context(txn, **overrides) -> TransactionContext:
    """Build a TransactionContext with safe defaults, overridable per-test."""
    defaults = dict(
        transaction       =txn,
        user_txn_count_1h =2,
        user_txn_count_24h=5,
        user_txn_count_7d =15,
        user_mean_amount  =100.0,
        user_stddev_amount=30.0,
        home_country      ="US",
        geo_risk_score    =0.1,
        device_seen_before=True,
        device_trust_score=0.9,
    )
    defaults.update(overrides)
    return TransactionContext(**defaults)


def _client_error(code: str):
    """Factory for botocore ClientError with a given error code."""
    from botocore.exceptions import ClientError
    return ClientError(
        {"Error": {"Code": code, "Message": f"Test {code}"}},
        "test_operation",
    )

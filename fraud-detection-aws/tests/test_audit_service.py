"""Tests for audit_service handler."""
from __future__ import annotations

import hashlib
import json
import re
from unittest.mock import MagicMock, patch

from fraud_detection.handlers import audit_service as aus
from fraud_detection.handlers.audit_service import _audit_key


def _make_event(txn_id: str = "txn-001", event_type: str = "TRANSACTION_SUBMITTED") -> dict:
    return {
        "source":      "fraud-detection",
        "detail-type": event_type,
        "detail": {
            "transaction_id": txn_id,
            "amount":         150.0,
        },
    }


class TestAuditKey:
    def test_key_format(self):
        from datetime import datetime, timezone
        ts  = datetime(2026, 5, 18, 14, 30, 0, tzinfo=timezone.utc)
        key = _audit_key("txn-001", "TRANSACTION_SUBMITTED", ts)
        assert key.startswith("audit/2026/05/18/txn-001/TRANSACTION_SUBMITTED_")
        assert key.endswith(".json")

    def test_different_event_types_produce_distinct_keys(self):
        from datetime import datetime, timezone
        ts = datetime(2026, 5, 18, 14, 30, 0, tzinfo=timezone.utc)
        k1 = _audit_key("txn-001", "TRANSACTION_SUBMITTED", ts)
        k2 = _audit_key("txn-001", "FRAUD_ANALYZED", ts)
        assert k1 != k2

    def test_millisecond_timestamp_prevents_collision(self):
        from datetime import datetime, timezone
        import time
        ts1 = datetime(2026, 5, 18, 14, 30, 0, 0,      tzinfo=timezone.utc)
        ts2 = datetime(2026, 5, 18, 14, 30, 0, 1000,   tzinfo=timezone.utc)
        k1  = _audit_key("txn-001", "AUDIT_LOGGED", ts1)
        k2  = _audit_key("txn-001", "AUDIT_LOGGED", ts2)
        assert k1 != k2


class TestS3Write:
    @patch.object(aus, "_s3")
    def test_sha256_stored_in_metadata(self, mock_s3):
        mock_s3.put_object.return_value = {}
        aus.handler(_make_event(), None)

        call_kwargs = mock_s3.put_object.call_args.kwargs
        meta        = call_kwargs["Metadata"]
        body        = call_kwargs["Body"]
        expected    = hashlib.sha256(body).hexdigest()
        assert meta["sha256"] == expected

    @patch.object(aus, "_s3")
    def test_storage_class_is_standard_ia(self, mock_s3):
        mock_s3.put_object.return_value = {}
        aus.handler(_make_event(), None)
        call_kwargs = mock_s3.put_object.call_args.kwargs
        assert call_kwargs["StorageClass"] == "STANDARD_IA"

    @patch.object(aus, "_s3")
    def test_all_event_types_produce_unique_s3_keys(self, mock_s3):
        mock_s3.put_object.return_value = {}
        keys = []
        for et in ["TRANSACTION_SUBMITTED", "FRAUD_ANALYZED", "DECISION_MADE"]:
            aus.handler(_make_event(event_type=et), None)
            keys.append(mock_s3.put_object.call_args.kwargs["Key"])
        assert len(set(keys)) == 3

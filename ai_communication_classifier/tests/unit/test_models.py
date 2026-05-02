"""Unit tests for data models."""
import pytest
from shared.models import (
    ClassificationResult,
    ClassificationStatus,
    SellerCommunication,
    SQSMessage,
    VALID_REASON_CODES,
)


class TestSellerCommunication:
    def test_defaults_assigned(self):
        comm = SellerCommunication(seller_id="S1", message="test")
        assert comm.communication_id
        assert comm.channel == "email"
        assert comm.created_at

    def test_to_dict_has_all_keys(self):
        comm = SellerCommunication(seller_id="S1", message="hello")
        d = comm.to_dict()
        assert set(d) == {"communication_id", "seller_id", "message", "channel", "created_at"}

    def test_unique_ids(self):
        a = SellerCommunication(seller_id="S1", message="m")
        b = SellerCommunication(seller_id="S1", message="m")
        assert a.communication_id != b.communication_id


class TestClassificationResult:
    def _make(self, **kwargs):
        defaults = dict(
            communication_id="c1",
            seller_id="s1",
            message="msg",
            reason_code="Payment Dispute",
            reason_summary="Line 1.\nLine 2.",
            status=ClassificationStatus.CLASSIFIED,
        )
        defaults.update(kwargs)
        return ClassificationResult(**defaults)

    def test_to_dict_round_trip(self):
        r = self._make()
        d = r.to_dict()
        r2 = ClassificationResult.from_dict(d)
        assert r2.reason_code == "Payment Dispute"
        assert r2.status == ClassificationStatus.CLASSIFIED

    def test_status_values_are_strings(self):
        r = self._make()
        assert r.to_dict()["status"] == "CLASSIFIED"


class TestValidReasonCodes:
    def test_contains_expected_codes(self):
        expected = {"Payment Dispute", "Shipping Delay", "Refund Request", "Other Issue"}
        assert expected.issubset(VALID_REASON_CODES)

    def test_all_codes_are_two_words(self):
        for code in VALID_REASON_CODES:
            assert len(code.split()) == 2, f"Not 2 words: {code!r}"

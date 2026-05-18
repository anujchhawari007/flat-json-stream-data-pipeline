"""Tests for business_rules module."""
from __future__ import annotations

from unittest.mock import patch, MagicMock

import pytest

from fraud_detection.rules.business_rules import (
    evaluate_rules,
    _velocity_limit_1h,
    _amount_threshold,
    _unusual_amount,
    _new_device_high_amount,
    _blacklisted_merchant,
)
from fraud_detection.models.transaction import Transaction, TransactionContext


def _ctx(txn, **overrides):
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


class TestVelocityRule:
    def test_exceeds_hourly_limit(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("MAX_TXN_PER_HOUR", "10")
        ctx = _ctx(fake_transaction, user_txn_count_1h=11)
        assert _velocity_limit_1h(fake_transaction, ctx) is True

    def test_within_hourly_limit(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("MAX_TXN_PER_HOUR", "10")
        ctx = _ctx(fake_transaction, user_txn_count_1h=5)
        assert _velocity_limit_1h(fake_transaction, ctx) is False


class TestAmountThresholdRule:
    def test_exceeds_threshold(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("MAX_SINGLE_AMOUNT", "10000")
        from dataclasses import replace
        large_txn = Transaction(
            **{f: getattr(fake_transaction, f) for f in fake_transaction.__dataclass_fields__},  # type: ignore
        )
        # Replace amount — create new frozen dataclass
        import dataclasses
        large_txn = dataclasses.replace(fake_transaction, amount=15000.0)
        assert _amount_threshold(large_txn, _ctx(large_txn)) is True

    def test_below_threshold(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("MAX_SINGLE_AMOUNT", "10000")
        assert _amount_threshold(fake_transaction, _ctx(fake_transaction)) is False


class TestUnusualAmountRule:
    def test_amount_far_from_mean(self, fake_transaction):
        ctx = _ctx(fake_transaction, user_mean_amount=100.0, user_stddev_amount=10.0)
        import dataclasses
        large_txn = dataclasses.replace(fake_transaction, amount=700.0)
        assert _unusual_amount(large_txn, _ctx(large_txn, user_mean_amount=100.0, user_stddev_amount=10.0)) is True

    def test_typical_amount(self, fake_transaction):
        ctx = _ctx(fake_transaction, user_mean_amount=100.0, user_stddev_amount=30.0)
        assert _unusual_amount(fake_transaction, ctx) is False


class TestNewDeviceHighAmountRule:
    def test_new_device_high_amount_flagged(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("NEW_DEVICE_AMOUNT_THRESHOLD", "100")
        import dataclasses
        txn = dataclasses.replace(fake_transaction, amount=600.0)
        ctx = _ctx(txn, device_seen_before=False)
        assert _new_device_high_amount(txn, ctx) is True

    def test_known_device_not_flagged(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("NEW_DEVICE_AMOUNT_THRESHOLD", "100")
        ctx = _ctx(fake_transaction, device_seen_before=True)
        assert _new_device_high_amount(fake_transaction, ctx) is False


class TestBlacklistRule:
    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    def test_blacklisted_merchant_flagged(self, mock_get_table, fake_transaction, fake_context):
        mock_table = MagicMock()
        mock_table.get_item.return_value = {"Item": {"entity_id": "merch-001"}}
        mock_get_table.return_value = mock_table
        assert _blacklisted_merchant(fake_transaction, fake_context) is True

    @patch("fraud_detection.rules.business_rules._get_blacklist_table")
    def test_blacklist_lookup_failure_is_fail_open(self, mock_get_table, fake_transaction, fake_context):
        mock_table = MagicMock()
        mock_table.get_item.side_effect = Exception("DynamoDB timeout")
        mock_get_table.return_value = mock_table
        assert _blacklisted_merchant(fake_transaction, fake_context) is False


class TestEvaluateRules:
    def test_clean_transaction_no_violations(self, fake_transaction):
        ctx = _ctx(fake_transaction)
        violations = evaluate_rules(fake_transaction, ctx)
        assert violations == []

    def test_rule_exception_skipped_gracefully(self, fake_transaction):
        import fraud_detection.rules.business_rules as br
        bad_rule = MagicMock(side_effect=RuntimeError("boom"), __name__="bad_rule")
        original = br._ALL_RULES
        try:
            br._ALL_RULES = (bad_rule,)
            violations = evaluate_rules(fake_transaction, _ctx(fake_transaction))
            assert violations == []
        finally:
            br._ALL_RULES = original

    def test_multiple_simultaneous_violations(self, fake_transaction, monkeypatch):
        monkeypatch.setenv("MAX_TXN_PER_HOUR",  "1")
        monkeypatch.setenv("MAX_SINGLE_AMOUNT", "100")
        import dataclasses
        txn = dataclasses.replace(fake_transaction, amount=200.0)
        ctx = _ctx(txn, user_txn_count_1h=5)
        violations = evaluate_rules(txn, ctx)
        assert "_velocity_limit_1h" in violations
        assert "_amount_threshold"  in violations

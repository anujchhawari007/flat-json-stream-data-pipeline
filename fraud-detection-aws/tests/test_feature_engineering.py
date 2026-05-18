"""Tests for feature_engineering module."""
from __future__ import annotations

import math

import pytest

from fraud_detection.ml.feature_engineering import extract_features
from fraud_detection.models.transaction import Transaction, TransactionContext
from datetime import datetime, timezone


def _ctx(txn: Transaction, **overrides) -> TransactionContext:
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


class TestVelocityFeatures:
    def test_velocity_counts_pass_through(self, fake_transaction):
        ctx      = _ctx(fake_transaction, user_txn_count_1h=15)
        features = extract_features(fake_transaction, ctx)
        assert features["txn_count_1h"] == 15.0


class TestAmountFeatures:
    def test_amount_z_score_new_user_no_division_by_zero(self, fake_transaction):
        ctx      = _ctx(fake_transaction, user_stddev_amount=0.0)
        features = extract_features(fake_transaction, ctx)
        assert math.isfinite(features["amount_z_score"])

    def test_amount_log_is_log1p(self, fake_transaction):
        features = extract_features(fake_transaction, _ctx(fake_transaction))
        assert features["amount_log"] == pytest.approx(math.log1p(fake_transaction.amount))


class TestTemporalFeatures:
    def test_unusual_hour_detected_at_3am(self, fake_transaction):
        import dataclasses
        night_txn = dataclasses.replace(
            fake_transaction,
            timestamp=datetime(2026, 5, 18, 3, 0, 0, tzinfo=timezone.utc),
        )
        features = extract_features(night_txn, _ctx(night_txn))
        assert features["unusual_hour"] == 1.0

    def test_normal_hour_not_flagged(self, fake_transaction):
        features = extract_features(fake_transaction, _ctx(fake_transaction))
        assert features["unusual_hour"] == 0.0  # 14:00 is in range(6,22)


class TestDeterminism:
    def test_same_input_same_output(self, fake_transaction, fake_context):
        f1 = extract_features(fake_transaction, fake_context)
        f2 = extract_features(fake_transaction, fake_context)
        assert f1 == f2

    def test_output_keys_are_sorted(self, fake_transaction, fake_context):
        features = extract_features(fake_transaction, fake_context)
        assert list(features.keys()) == sorted(features.keys())

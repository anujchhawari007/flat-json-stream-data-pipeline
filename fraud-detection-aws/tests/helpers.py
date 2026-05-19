"""Shared test utilities (not fixtures — importable directly)."""
from __future__ import annotations

from fraud_detection.models.transaction import Transaction, TransactionContext


def make_context(txn: Transaction, **overrides) -> TransactionContext:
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

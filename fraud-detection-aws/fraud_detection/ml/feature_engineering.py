"""Feature extraction for the ML fraud scoring model.

Pure function — no I/O. All velocity counts and user history are pre-fetched
into TransactionContext by the fraud_engine handler before this is called,
keeping this module fully unit-testable without mocking AWS.
"""
from __future__ import annotations

import math
import os

from fraud_detection.models.transaction import Transaction, TransactionContext

# High-risk country codes loaded once at Lambda cold start.
# Set HIGH_RISK_COUNTRY_CODES env var to a comma-separated ISO-3166-1 alpha-2 list.
_HIGH_RISK_COUNTRIES: frozenset[str] = frozenset(
    c.strip().upper()
    for c in os.environ.get("HIGH_RISK_COUNTRY_CODES", "KP,IR,SY,CU").split(",")
    if c.strip()
)

# Merchant-category risk scores (0.0–1.0). Override via env var
# MERCHANT_RISK_JSON='{"GAMBLING":0.9,"CRYPTO":0.8}' at cold start.
_DEFAULT_MERCHANT_RISK: dict[str, float] = {
    "GAMBLING":      0.90,
    "CRYPTO":        0.80,
    "ADULT":         0.70,
    "MONEY_TRANSFER":0.65,
    "ELECTRONICS":   0.40,
    "TRAVEL":        0.30,
    "RETAIL":        0.20,
    "GROCERY":       0.10,
}

try:
    import json as _json
    _env_merchant = os.environ.get("MERCHANT_RISK_JSON")
    if _env_merchant:
        _DEFAULT_MERCHANT_RISK.update(_json.loads(_env_merchant))
except Exception:
    pass  # keep defaults if env var is malformed


def _ip_to_country(ip_address: str) -> str:
    """Placeholder — replace with MaxMind GeoLite2 or a DynamoDB geo-lookup.

    Returns ISO-3166-1 alpha-2 country code or empty string on failure.
    """
    return os.environ.get("_TEST_IP_COUNTRY", "")


def extract_features(
    transaction: Transaction,
    context: TransactionContext,
) -> dict[str, float]:
    """Extract a flat, ordered feature dict for the SageMaker scoring endpoint.

    Feature order is deterministic (alphabetical keys) to match the model's
    training feature schema. Callers must not alter the returned dict ordering.
    """
    # Epsilon guard: prevents ZeroDivisionError for new users with stddev == 0.
    stddev = max(context.user_stddev_amount, 0.01)
    mean   = context.user_mean_amount

    ip_country      = _ip_to_country(transaction.ip_address)
    high_risk_geo   = int(ip_country in _HIGH_RISK_COUNTRIES)
    foreign_txn     = int(bool(ip_country) and ip_country != context.home_country)
    merchant_risk   = _DEFAULT_MERCHANT_RISK.get(transaction.merchant_category, 0.50)

    features: dict[str, float] = {
        "amount_log":        math.log1p(transaction.amount),
        "amount_z_score":    (transaction.amount - mean) / stddev,
        "device_new":        float(not context.device_seen_before),
        "device_trust":      context.device_trust_score,
        "foreign_txn":       float(foreign_txn),
        "geo_high_risk":     float(high_risk_geo),
        "geo_risk_score":    context.geo_risk_score,
        "merchant_risk":     merchant_risk,
        "txn_count_1h":      float(context.user_txn_count_1h),
        "txn_count_24h":     float(context.user_txn_count_24h),
        "txn_count_7d":      float(context.user_txn_count_7d),
        "unusual_hour":      float(transaction.timestamp.hour not in range(6, 22)),
    }
    # Return in sorted-key order — deterministic for model inference.
    return dict(sorted(features.items()))

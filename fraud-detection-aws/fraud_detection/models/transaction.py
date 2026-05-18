"""Transaction data models."""
from __future__ import annotations

import dataclasses
import sys
from datetime import datetime

# slots=True (Python 3.10+) reduces per-instance memory ~30%; ignored on 3.9.
_DATACLASS_KWARGS: dict = {"frozen": True}
if sys.version_info >= (3, 10):
    _DATACLASS_KWARGS["slots"] = True


@dataclasses.dataclass(**_DATACLASS_KWARGS)
class Transaction:
    """Immutable representation of a single payment transaction."""
    transaction_id:     str
    user_id:            str
    amount:             float
    currency:           str
    merchant_id:        str
    merchant_category:  str
    timestamp:          datetime
    ip_address:         str
    device_fingerprint: str
    latitude:           float
    longitude:          float
    payment_method:     str
    card_last4:         str


@dataclasses.dataclass(**_DATACLASS_KWARGS)
class TransactionContext:
    """Enriched transaction with pre-fetched user history for feature engineering.

    Velocity counts are fetched from DynamoDB GSI (user_id_timestamp_index)
    before feature_engineering.extract_features() is called, keeping that
    function pure and I/O-free for easy testing.
    """
    transaction:          Transaction
    user_txn_count_1h:    int
    user_txn_count_24h:   int
    user_txn_count_7d:    int
    user_mean_amount:     float
    user_stddev_amount:   float
    home_country:         str
    geo_risk_score:       float
    device_seen_before:   bool
    device_trust_score:   float

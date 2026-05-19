"""Transaction data models."""
from __future__ import annotations

import dataclasses
from datetime import datetime


@dataclasses.dataclass(frozen=True)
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


@dataclasses.dataclass(frozen=True)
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


def transaction_from_dict(payload: dict) -> Transaction:
    """Deserialise a Transaction from a dict (Kinesis payload or DynamoDB item)."""
    return Transaction(
        transaction_id    =payload["transaction_id"],
        user_id           =payload["user_id"],
        amount            =float(payload["amount"]),
        currency          =payload["currency"],
        merchant_id       =payload["merchant_id"],
        merchant_category =payload["merchant_category"],
        timestamp         =datetime.fromisoformat(payload["timestamp"]),
        ip_address        =payload["ip_address"],
        device_fingerprint=payload["device_fingerprint"],
        latitude          =float(payload.get("latitude", 0.0)),
        longitude         =float(payload.get("longitude", 0.0)),
        payment_method    =payload["payment_method"],
        card_last4        =payload["card_last4"],
    )

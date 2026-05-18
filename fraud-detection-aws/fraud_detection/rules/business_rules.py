"""Business rules engine for fraud detection.

Rules are private functions following the convention:
    def _rule_name(t: Transaction, ctx: TransactionContext) -> bool

Returning True means the rule is VIOLATED (fraud signal present).
All rules are registered in _ALL_RULES and evaluated by evaluate_rules().

Each rule is wrapped in a try/except inside evaluate_rules() so a single
misbehaving rule never silences the others.
"""
from __future__ import annotations

import logging
import os
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from fraud_detection.models.transaction import Transaction, TransactionContext

log = logging.getLogger(__name__)

# 50ms tight timeout for blacklist lookup — fail-open on timeout to avoid
# blocking the decision path with a slow DynamoDB call.
_BLACKLIST_CLIENT_CONFIG = Config(
    connect_timeout=0.05,
    read_timeout=0.05,
    retries={"max_attempts": 0},
)

_blacklist_table: Any = None


def _get_blacklist_table() -> Any:
    global _blacklist_table
    if _blacklist_table is None:
        table_name = os.environ.get("FRAUD_BLACKLIST_TABLE", "fraud_blacklist")
        _blacklist_table = boto3.resource(
            "dynamodb", config=_BLACKLIST_CLIENT_CONFIG
        ).Table(table_name)
    return _blacklist_table


# ─── Individual rule functions ────────────────────────────────────────────────

def _velocity_limit_1h(t: Transaction, ctx: TransactionContext) -> bool:
    limit = int(os.environ.get("MAX_TXN_PER_HOUR", "10"))
    return ctx.user_txn_count_1h > limit


def _amount_threshold(t: Transaction, ctx: TransactionContext) -> bool:
    limit = float(os.environ.get("MAX_SINGLE_AMOUNT", "10000"))
    return t.amount > limit


def _foreign_transaction(t: Transaction, ctx: TransactionContext) -> bool:
    """Flag when IP-derived country differs from the card's home country."""
    from fraud_detection.ml.feature_engineering import _ip_to_country
    ip_country = _ip_to_country(t.ip_address)
    return bool(ip_country) and ip_country != ctx.home_country


def _blacklisted_merchant(t: Transaction, ctx: TransactionContext) -> bool:
    """DynamoDB lookup — fail-open (returns False) on any error or timeout."""
    try:
        resp = _get_blacklist_table().get_item(
            Key={"entity_id": t.merchant_id, "entity_type": "MERCHANT"},
        )
        return "Item" in resp
    except Exception as exc:
        log.warning("Blacklist lookup failed for merchant %s — fail-open: %s", t.merchant_id, exc)
        return False


def _unusual_amount(t: Transaction, ctx: TransactionContext) -> bool:
    stddev = max(ctx.user_stddev_amount, 0.01)
    return abs(t.amount - ctx.user_mean_amount) > 5 * stddev


def _new_device_high_amount(t: Transaction, ctx: TransactionContext) -> bool:
    threshold = float(os.environ.get("NEW_DEVICE_AMOUNT_THRESHOLD", "500"))
    return not ctx.device_seen_before and t.amount > threshold


# ─── Rule registry ────────────────────────────────────────────────────────────

_ALL_RULES = (
    _velocity_limit_1h,
    _amount_threshold,
    _foreign_transaction,
    _blacklisted_merchant,
    _unusual_amount,
    _new_device_high_amount,
)

MAX_RULES: int = len(_ALL_RULES)


# ─── Public API ───────────────────────────────────────────────────────────────

def evaluate_rules(
    transaction: Transaction,
    context: TransactionContext,
) -> list[str]:
    """Evaluate all business rules and return the list of violated rule names.

    Per-rule try/except ensures one misbehaving rule never silences the others.
    Empty list means no violations (clean transaction).
    """
    violations: list[str] = []
    for rule_fn in _ALL_RULES:
        try:
            if rule_fn(transaction, context):
                violations.append(rule_fn.__name__)
        except Exception as exc:
            log.warning("Rule %s raised unexpectedly — skipping: %s", rule_fn.__name__, exc)
    return violations

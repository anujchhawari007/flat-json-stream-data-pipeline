"""Order router service (BRD §6.3 audit-aware).

Receives signal dictionaries from the trading engines, applies risk
checks, writes an immutable audit row via the shared AuditLogger, and
enqueues the order onto SQS FIFO ``orders.outbound`` for the broker
connector to drain. The companion Lambda implementation lives in
../../../lambda/order-router (this module is the in-process equivalent
used by ECS-resident engines that bypass API Gateway).
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from typing import Any

from nashalpha.services.shared.audit_log import AuditLogger, DecisionRecord

logger = logging.getLogger(__name__)


@dataclass
class OrderRequest:
    ticker: str
    side: str           # "buy" | "sell"
    qty: int
    order_type: str     # "MKT" | "LMT"
    limit_price: float | None = None
    engine: str = "unknown"
    model_version: str = "unknown"
    model_weights_s3_uri: str = "unknown"
    signal_inputs: dict[str, Any] | None = None
    source_document_uris: list[str] | None = None


class RiskRejection(Exception):
    """Raised when an order violates a pre-trade risk check."""


class OrderRouter:
    """Validates + audits + enqueues. Network calls are optional so unit
    tests can run without AWS clients."""

    MAX_QTY = 10_000

    def __init__(self, sqs_client=None, queue_url: str | None = None, audit_logger: AuditLogger | None = None) -> None:
        self._sqs = sqs_client
        self._queue_url = queue_url or os.environ.get("NASHALPHA_ORDERS_QUEUE_URL")
        self._audit = audit_logger or AuditLogger()

    def _risk_check(self, order: OrderRequest) -> None:
        if order.qty <= 0:
            raise RiskRejection("qty must be positive")
        if order.qty > self.MAX_QTY:
            raise RiskRejection(f"qty {order.qty} exceeds MAX_QTY {self.MAX_QTY}")
        if order.side not in {"buy", "sell"}:
            raise RiskRejection(f"unknown side {order.side!r}")
        if order.order_type == "LMT" and order.limit_price is None:
            raise RiskRejection("limit_price required for LMT order")

    def submit(self, order: OrderRequest) -> str:
        self._risk_check(order)
        record = DecisionRecord(
            ticker=order.ticker,
            engine=order.engine,
            model_version=order.model_version,
            model_weights_s3_uri=order.model_weights_s3_uri,
            signal_inputs=order.signal_inputs or {},
            source_document_uris=order.source_document_uris or [],
            order_payload={
                "side": order.side, "qty": order.qty,
                "order_type": order.order_type, "limit_price": order.limit_price,
            },
        )
        decision_id = self._audit.publish(record)

        body = json.dumps({"decision_id": decision_id, "order": record.order_payload, "ticker": order.ticker})
        if not self._sqs or not self._queue_url:
            logger.info("SQS not wired; would enqueue order %s for %s", decision_id, order.ticker)
            return decision_id

        self._sqs.send_message(
            QueueUrl=self._queue_url,
            MessageBody=body,
            MessageGroupId=order.ticker,  # per-ticker FIFO ordering
        )
        return decision_id

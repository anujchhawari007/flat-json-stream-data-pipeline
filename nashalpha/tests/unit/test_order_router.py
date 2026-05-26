"""Unit tests for the order router (BRD §6.3 audit-aware enqueue)."""

import json

import pytest

from nashalpha.services.execution.order_router.router import (
    OrderRequest,
    OrderRouter,
    RiskRejection,
)
from nashalpha.services.shared.audit_log import AuditLogger


class _FakeSQS:
    def __init__(self):
        self.sent = []

    def send_message(self, **kwargs):
        self.sent.append(kwargs)
        return {"MessageId": "fake"}


def _order(**overrides) -> OrderRequest:
    base = dict(
        ticker="AAPL",
        side="buy",
        qty=100,
        order_type="MKT",
        engine="intraday-drl",
        model_version="drl-2026-05-19",
        model_weights_s3_uri="s3://nashalpha-models/drl/v1/",
        signal_inputs={"probit_p": 0.7},
        source_document_uris=["s3://nashalpha-raw/news/2026-05-25/abc.html"],
    )
    base.update(overrides)
    return OrderRequest(**base)


def test_happy_path_enqueues_and_audits():
    sqs = _FakeSQS()
    audit_sqs = _FakeSQS()
    audit = AuditLogger(sqs_client=audit_sqs, queue_url="https://sqs/local/audit")
    router = OrderRouter(sqs_client=sqs, queue_url="https://sqs/local/orders", audit_logger=audit)

    decision_id = router.submit(_order())

    assert isinstance(decision_id, str) and decision_id
    assert len(sqs.sent) == 1
    assert sqs.sent[0]["MessageGroupId"] == "AAPL"
    body = json.loads(sqs.sent[0]["MessageBody"])
    assert body["decision_id"] == decision_id
    assert body["order"]["qty"] == 100

    # One audit record must accompany every order.
    assert len(audit_sqs.sent) == 1


def test_zero_qty_rejected():
    router = OrderRouter()
    with pytest.raises(RiskRejection):
        router.submit(_order(qty=0))


def test_excessive_qty_rejected():
    router = OrderRouter()
    with pytest.raises(RiskRejection):
        router.submit(_order(qty=999_999))


def test_limit_without_price_rejected():
    router = OrderRouter()
    with pytest.raises(RiskRejection):
        router.submit(_order(order_type="LMT"))


def test_unknown_side_rejected():
    router = OrderRouter()
    with pytest.raises(RiskRejection):
        router.submit(_order(side="hodl"))

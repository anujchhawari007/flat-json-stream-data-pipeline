"""Unit tests for the AuditLogger / DecisionRecord (BRD §6.3 lineage)."""

import json

from nashalpha.services.shared.audit_log import AuditLogger, DecisionRecord


class _FakeSQS:
    def __init__(self):
        self.sent = []

    def send_message(self, **kwargs):
        self.sent.append(kwargs)
        return {"MessageId": "fake"}


def _record(**overrides) -> DecisionRecord:
    base = dict(
        ticker="NVDA",
        engine="intraday-drl",
        model_version="drl-2026-05-19",
        model_weights_s3_uri="s3://nashalpha-models/drl/drl-2026-05-19/",
        signal_inputs={"probit_p": 0.71, "regime": "bull"},
        source_document_uris=["s3://nashalpha-raw/news/2026-05-25/abc.html"],
        order_payload={"side": "buy", "qty": 100, "type": "MKT"},
    )
    base.update(overrides)
    return DecisionRecord(**base)


def test_decision_record_serialises_to_dict():
    r = _record()
    item = r.to_dynamo_item()
    assert item["ticker"] == "NVDA"
    assert item["engine"] == "intraday-drl"
    assert "decision_id" in item
    assert "ts" in item
    assert item["source_document_uris"] == ["s3://nashalpha-raw/news/2026-05-25/abc.html"]


def test_audit_logger_without_sqs_falls_back_to_log():
    logger = AuditLogger(sqs_client=None, queue_url=None)
    decision_id = logger.publish(_record())
    # Should return the decision_id even when SQS is not wired.
    assert isinstance(decision_id, str) and len(decision_id) > 0


def test_audit_logger_sends_to_sqs():
    sqs = _FakeSQS()
    logger = AuditLogger(sqs_client=sqs, queue_url="https://sqs/local/queue")
    record = _record()
    logger.publish(record)
    assert len(sqs.sent) == 1
    sent = sqs.sent[0]
    assert sent["QueueUrl"] == "https://sqs/local/queue"
    body = json.loads(sent["MessageBody"])
    assert body["decision_id"] == record.decision_id
    assert sent["MessageAttributes"]["engine"]["StringValue"] == "intraday-drl"

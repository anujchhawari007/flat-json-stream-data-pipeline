"""Audit-trail writer — BRD §6.3 immutable lineage.

The audit-trail-logger Lambda is the only writer with permission to PutItem
into DynamoDB ``nashalpha-audit``. Every other service publishes decision
records to the SQS standard queue ``nashalpha-audit-events`` and this module
is consumed by that Lambda. Calls here are also valid from any service that
wants to capture a decision row before it has been written to the canonical
trail — the Lambda performs a conditional Put so the publish is idempotent.
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class DecisionRecord:
    """A single immutable row in the audit trail.

    The ``source_document_uris`` field is the linchpin of BRD §6.3 lineage:
    each URI resolves to an Object-Lock object in the raw S3 bucket so the
    chain from trade back to disclosure can never be tampered with.
    """

    ticker: str
    engine: str
    model_version: str
    model_weights_s3_uri: str
    signal_inputs: dict[str, Any]
    source_document_uris: list[str]
    order_payload: dict[str, Any]
    decision_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    ts: str = field(default_factory=lambda: time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime()))

    def to_dynamo_item(self) -> dict[str, Any]:
        d = asdict(self)
        # DynamoDB SDKs handle native Python types when using the resource API,
        # but we round-trip via JSON to be defensive about nested dataclasses.
        return json.loads(json.dumps(d))


class AuditLogger:
    """Publishes ``DecisionRecord`` instances to the audit pipeline."""

    def __init__(self, sqs_client=None, queue_url: str | None = None) -> None:
        self._sqs = sqs_client
        self._queue_url = queue_url or os.environ.get("NASHALPHA_AUDIT_QUEUE_URL")

    def publish(self, record: DecisionRecord) -> str:
        if not self._sqs or not self._queue_url:
            logger.warning("AuditLogger not wired to SQS; record %s logged locally", record.decision_id)
            logger.info("AUDIT %s", json.dumps(record.to_dynamo_item()))
            return record.decision_id

        self._sqs.send_message(
            QueueUrl=self._queue_url,
            MessageBody=json.dumps(record.to_dynamo_item()),
            MessageAttributes={
                "engine": {"DataType": "String", "StringValue": record.engine},
                "ticker": {"DataType": "String", "StringValue": record.ticker},
            },
        )
        return record.decision_id

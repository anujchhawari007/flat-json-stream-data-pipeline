"""Structured JSON logging for Lambda functions in the Fraud Detection system.

Pattern copied from streaming_json_pipeline/lambda/common/pipeline_logging.py
with batch_id renamed to transaction_id for fraud correlation.
"""
from __future__ import annotations

import json
import logging
import sys
from typing import Any


class JsonFormatter(logging.Formatter):
    """Produces RFC-compliant JSON log lines safe for CloudWatch Logs Insights."""

    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "time":           self.formatTime(record, self.datefmt),
            "level":          record.levelname,
            "logger":         record.name,
            "transaction_id": getattr(record, "transaction_id", "unset"),
            "msg":            record.getMessage(),
        }
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_obj, ensure_ascii=False)


class TransactionContextFilter(logging.Filter):
    """Injects transaction_id into every log record for CloudWatch correlation."""

    def __init__(self, transaction_id: str) -> None:
        super().__init__()
        self.transaction_id = transaction_id

    def filter(self, record: logging.LogRecord) -> bool:
        record.transaction_id = self.transaction_id  # type: ignore[attr-defined]
        return True


def setup_logging(
    logger_name: str,
) -> tuple[logging.Logger, logging.StreamHandler]:
    """Initialise the module-level logger with JSON formatting.

    Returns:
        (logger, handler) — caller attaches TransactionContextFilter once
        transaction_id is known: handler.addFilter(TransactionContextFilter(txn_id))
    """
    handler: logging.StreamHandler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(handlers=[handler], level=logging.INFO, force=True)
    return logging.getLogger(logger_name), handler

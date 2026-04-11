"""
common/pipeline_logging.py
---------------------------
Shared structured JSON logging utilities for Lambda functions in the
Streaming JSON Flattening Pipeline.

DA-11 Fix: Extracted from batch_aggregator.py (and now reaper.py) to eliminate
copy-paste duplication. Both Lambda functions import from this single module so
that changes to the log format (e.g., adding x-ray trace_id, changing field
names) propagate everywhere simultaneously.

Note: flatten_json.py (PySpark job) retains its own inline copy because
packaging a shared module for EMR Serverless spark-submit --py-files requires a
separate build artefact. Keeping the PySpark job self-contained is safer.
"""
from __future__ import annotations

import json
import logging
import sys
from typing import Any


class JsonFormatter(logging.Formatter):
    """Produces RFC-compliant JSON log lines safe for CloudWatch Logs Insights.

    Includes batch_id when present on the record so Lambda and EMR logs share
    the same searchable field in CloudWatch Logs Insights:
        fields batch_id, msg | filter level = "ERROR"
    """

    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "time":     self.formatTime(record, self.datefmt),
            "level":    record.levelname,
            "logger":   record.name,
            "batch_id": getattr(record, "batch_id", "unset"),
            "msg":      record.getMessage(),
        }
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_obj, ensure_ascii=False)


class BatchContextFilter(logging.Filter):
    """Injects batch_id into every log record for the lifetime of the handler.

    Install once after batch_id is known. Every subsequent log line — including
    those from helper functions with no direct access to batch_id — will carry
    the correlation ID needed for CloudWatch Logs Insights queries.
    """

    def __init__(self, batch_id: str) -> None:
        super().__init__()
        self.batch_id = batch_id

    def filter(self, record: logging.LogRecord) -> bool:
        record.batch_id = self.batch_id  # type: ignore[attr-defined]
        return True


def setup_logging(logger_name: str) -> tuple[logging.Logger, logging.StreamHandler]:
    """Initialise the module-level logger with JSON formatting.

    Returns:
        (logger, handler) — the handler is returned so callers can attach a
        BatchContextFilter once a batch_id is available at runtime.
    """
    handler: logging.StreamHandler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(handlers=[handler], level=logging.INFO, force=True)
    return logging.getLogger(logger_name), handler

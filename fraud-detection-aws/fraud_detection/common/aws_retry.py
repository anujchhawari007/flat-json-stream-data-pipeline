"""Generic exponential-backoff retry wrapper for AWS boto3 calls.

Pattern derived from streaming_json_pipeline/lambda/batch_aggregator.py
(_s3_put_with_retry). Extracted as a reusable utility so all handlers share
the same retry semantics without copy-paste.
"""
from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from typing import Any, TypeVar

from botocore.exceptions import ClientError

log = logging.getLogger(__name__)

_MAX_RETRY_ATTEMPTS = 5

_DYNAMO_RETRYABLE_CODES: frozenset[str] = frozenset({
    "ProvisionedThroughputExceededException",
    "RequestLimitExceeded",
    "ThrottlingException",
    "ServiceUnavailable",
})

_S3_RETRYABLE_CODES: frozenset[str] = frozenset({
    "SlowDown",
    "ServiceUnavailable",
    "RequestTimeTooSkewed",
    "ThrottlingException",
    "RequestLimitExceeded",
})

_SNS_RETRYABLE_CODES: frozenset[str] = frozenset({
    "Throttling",
    "ServiceUnavailable",
    "ThrottlingException",
})

R = TypeVar("R")


def with_retry(
    fn: Callable[..., R],
    *args: Any,
    retryable_codes: frozenset[str] = _DYNAMO_RETRYABLE_CODES,
    max_attempts: int = _MAX_RETRY_ATTEMPTS,
    **kwargs: Any,
) -> R:
    """Call fn(*args, **kwargs) with exponential backoff on retryable ClientErrors.

    Backoff: min(2**attempt + random.uniform(0, 1), 30) seconds (matches
    source-repo pattern). Raises immediately on non-retryable errors.
    """
    attempt = 0
    while True:
        try:
            return fn(*args, **kwargs)
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code not in retryable_codes or attempt >= max_attempts:
                raise
            sleep_secs = min(2 ** attempt + random.uniform(0, 1), 30)
            log.warning(
                "AWS call throttled (code=%s attempt=%d) — retrying in %.1fs",
                code, attempt, sleep_secs,
            )
            time.sleep(sleep_secs)
            attempt += 1

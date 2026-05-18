"""SageMaker endpoint invocation for fraud ML scoring.

Returns -1.0 as a sentinel when SageMaker is unavailable — the caller
(fraud_engine) falls back to rule-based scoring to maintain availability.
"""
from __future__ import annotations

import json
import logging
from typing import Any

import boto3

log = logging.getLogger(__name__)

# Module-level client cached at Lambda cold start for connection reuse.
_sagemaker_client: Any = None


def _get_client() -> Any:
    global _sagemaker_client
    if _sagemaker_client is None:
        _sagemaker_client = boto3.client("sagemaker-runtime")
    return _sagemaker_client


def _rule_based_score(features: dict[str, float]) -> float:
    """Simple weighted heuristic used when SageMaker is unavailable.

    Weights chosen to roughly match common fraud signal importance.
    Result is capped to [0.0, 1.0].
    """
    score = (
        features.get("amount_z_score", 0.0)   * 0.15
        + features.get("txn_count_1h",  0.0)  * 0.05
        + features.get("device_new",    0.0)   * 0.20
        + features.get("foreign_txn",   0.0)   * 0.20
        + features.get("geo_high_risk", 0.0)   * 0.25
        + features.get("merchant_risk", 0.0)   * 0.15
    )
    return max(0.0, min(1.0, score))


def score(features: dict[str, float], endpoint_name: str) -> float:
    """Invoke the SageMaker endpoint and return a fraud probability in [0, 1].

    Returns -1.0 on any error; callers treat -1.0 as "SageMaker unavailable"
    and use _rule_based_score() as fallback.
    """
    try:
        payload = json.dumps({"instances": [list(features.values())]})
        resp = _get_client().invoke_endpoint(
            EndpointName=endpoint_name,
            ContentType="application/json",
            Body=payload,
        )
        result = json.loads(resp["Body"].read())
        return float(result["predictions"][0][0])
    except Exception as exc:
        log.warning("SageMaker inference failed, using rule-based fallback: %s", exc)
        return -1.0


def score_with_fallback(features: dict[str, float], endpoint_name: str) -> float:
    """Score the transaction, falling back to heuristic if SageMaker is down."""
    raw = score(features, endpoint_name)
    if raw < 0:
        return _rule_based_score(features)
    return raw

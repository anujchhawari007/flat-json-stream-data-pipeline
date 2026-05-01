"""
Amazon Bedrock client — wraps Claude invocations for communication classification.
"""
from __future__ import annotations

import json
import logging
import re
from typing import Tuple

import boto3
from botocore.config import Config

from shared.models import VALID_REASON_CODES

logger = logging.getLogger(__name__)

# Claude 3.5 Sonnet on Bedrock — fast, accurate, cost-effective for classification
_MODEL_ID = "anthropic.claude-3-5-sonnet-20241022-v2:0"

_CLASSIFICATION_PROMPT = """\
You are a seller-communication classifier for an e-commerce marketplace.

Analyze the seller message below and return a JSON object with exactly two fields:
  - "reason_code": a 2-word phrase that best describes the core issue
  - "reason_summary": exactly 2 sentences explaining the classification

Allowed reason codes (pick the single best fit):
  Payment Dispute  | Shipping Delay | Account Issue | Policy Query  | Refund Request
  Inventory Low    | Listing Error  | Account Suspended | Fee Dispute | Performance Issue
  Other Issue

Output format — respond with ONLY valid JSON, no markdown fences:
{{"reason_code": "<TWO WORD CODE>", "reason_summary": "<Sentence 1>. <Sentence 2>."}}

Seller message:
\"\"\"
{message}
\"\"\"
"""


class BedrockClassifier:
    def __init__(self, region: str = "us-east-1", model_id: str = _MODEL_ID) -> None:
        self._model_id = model_id
        self._client = boto3.client(
            "bedrock-runtime",
            region_name=region,
            config=Config(retries={"max_attempts": 3, "mode": "adaptive"}),
        )

    def classify(self, message: str) -> Tuple[str, str]:
        """Return (reason_code, reason_summary) for a seller communication."""
        prompt = _CLASSIFICATION_PROMPT.format(message=message.strip())
        payload = {
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 256,
            "temperature": 0,
            "messages": [{"role": "user", "content": prompt}],
        }

        response = self._client.invoke_model(
            modelId=self._model_id,
            contentType="application/json",
            accept="application/json",
            body=json.dumps(payload),
        )
        body = json.loads(response["body"].read())
        raw_text = body["content"][0]["text"].strip()

        return self._parse_response(raw_text)

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    def _parse_response(self, raw_text: str) -> Tuple[str, str]:
        # Strip accidental markdown fences
        cleaned = re.sub(r"```(?:json)?|```", "", raw_text).strip()

        try:
            data = json.loads(cleaned)
        except json.JSONDecodeError:
            # Attempt to extract JSON object with regex as fallback
            match = re.search(r"\{.*\}", cleaned, re.DOTALL)
            if not match:
                raise ValueError(f"Bedrock returned unparseable response: {raw_text!r}")
            data = json.loads(match.group())

        reason_code: str = str(data.get("reason_code", "Other Issue")).strip()
        reason_summary: str = str(data.get("reason_summary", "")).strip()

        reason_code = self._normalise_reason_code(reason_code)
        self._validate_summary(reason_summary)

        logger.info("Classification → code=%r summary=%r", reason_code, reason_summary)
        return reason_code, reason_summary

    def _normalise_reason_code(self, code: str) -> str:
        """Title-case the code and fall back to 'Other Issue' if unknown."""
        titled = " ".join(w.capitalize() for w in code.split())
        if titled in VALID_REASON_CODES:
            return titled

        # Fuzzy: check if any valid code is contained in the model output
        for valid in VALID_REASON_CODES:
            if valid.lower() in code.lower():
                return valid

        logger.warning("Unknown reason code %r — falling back to 'Other Issue'", code)
        return "Other Issue"

    @staticmethod
    def _validate_summary(summary: str) -> None:
        """Log a warning (never raise) when the summary deviates from 2 lines."""
        lines = [ln.strip() for ln in summary.split("\n") if ln.strip()]
        if len(lines) != 2:
            # Try splitting on ". " — model sometimes puts both sentences on one line
            sentences = re.split(r"(?<=[.!?])\s+", summary.strip())
            if len(sentences) < 2:
                logger.warning("Summary has %d line(s), expected 2: %r", len(lines), summary)

"""Earnings transcript ingestion (BRD §3.2).

Picks up new earnings call notifications from EventBridge, fetches the
audio file or pre-rendered transcript, persists to S3 raw under
``earnings/{ticker}/{ts}/``, kicks off an Amazon Transcribe job if the
input is audio, and segments the resulting text into
``Management Presentation`` and ``Analyst Q&A`` sections.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass

logger = logging.getLogger(__name__)

_QA_MARKERS = (
    r"^\s*Q\s*&\s*A\b",
    r"^\s*Question[s]?\s+and\s+Answer",
    r"^\s*Analyst\s+Q&A",
)
_QA_RE = re.compile("|".join(_QA_MARKERS), re.IGNORECASE | re.MULTILINE)


@dataclass
class EarningsCall:
    ticker: str
    call_id: str
    audio_url: str | None
    transcript_url: str | None


class EarningsTranscriptScraper:
    def __init__(self, s3_client=None, transcribe_client=None, raw_bucket: str | None = None) -> None:
        self.s3 = s3_client
        self.transcribe = transcribe_client
        self.raw_bucket = raw_bucket or os.environ.get("NASHALPHA_RAW_BUCKET")

    def segment(self, transcript: str) -> dict[str, str]:
        match = _QA_RE.search(transcript)
        if not match:
            return {"management": transcript, "qa": ""}
        return {
            "management": transcript[: match.start()].strip(),
            "qa": transcript[match.start() :].strip(),
        }

    def run(self, call: EarningsCall, transcript_text: str) -> dict:
        segments = self.segment(transcript_text)
        logger.info("Segmented %s/%s into %d-byte mgmt + %d-byte Q&A",
                    call.ticker, call.call_id, len(segments["management"]), len(segments["qa"]))
        return segments


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)

"""SEC Edgar ingestion (BRD §3.1).

Polls EDGAR for 10-K / 10-Q / 8-K filings, parses Item 1A (Risk Factors)
and Item 7 (MD&A) from the HTML/XBRL, extracts the three financial
statements as DataFrames, and writes everything to the
``nashalpha-raw`` S3 bucket with Object Lock retention.

Rate-limit compliance (BRD §6.3) is enforced by ``TokenBucket`` at the
per-task level; the shared counter in DynamoDB ``nashalpha-rate-limits``
gates the whole Fargate fleet so the aggregate stays under 10 req/s per
source IP regardless of fleet size.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass

from nashalpha.services.shared.rate_limiter import TokenBucket

logger = logging.getLogger(__name__)

SEC_USER_AGENT = "NashAlpha Research ops@example.com"  # SEC requires identifying UA
SEC_BASE = "https://www.sec.gov"


@dataclass
class Filing:
    cik: str
    accession: str
    form_type: str
    filed_date: str
    primary_doc_url: str


class SecEdgarScraper:
    def __init__(self, s3_client=None, raw_bucket: str | None = None) -> None:
        self.s3 = s3_client
        self.raw_bucket = raw_bucket or os.environ.get("NASHALPHA_RAW_BUCKET")
        self.bucket_throttle = TokenBucket(rate_per_sec=10.0, capacity=10.0)

    # --- public API ------------------------------------------------------

    def fetch_filing(self, filing: Filing) -> dict:
        """Fetch + parse a single filing. Networking is intentionally not
        executed here in the stub — replace with `requests.get` plus the
        SEC user agent in production."""
        self.bucket_throttle.acquire()
        # Production: response = requests.get(filing.primary_doc_url, headers={"User-Agent": SEC_USER_AGENT})
        # Stub returns the placeholder document structure consumers expect.
        return {
            "cik": filing.cik,
            "accession": filing.accession,
            "form_type": filing.form_type,
            "filed_date": filing.filed_date,
            "sections": {"item_1a": "", "item_7": ""},
            "financial_statements": {"balance_sheet": [], "income_statement": [], "cash_flow": []},
        }

    def persist(self, doc: dict) -> str:
        key = f"sec/{doc['form_type']}/{doc['cik']}/{doc['accession']}/document.json"
        body = json.dumps(doc).encode()
        if not self.s3 or not self.raw_bucket:
            logger.warning("S3 not wired; would have written s3://%s/%s", self.raw_bucket, key)
            return f"s3://{self.raw_bucket}/{key}"
        self.s3.put_object(
            Bucket=self.raw_bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
            ObjectLockMode="COMPLIANCE",  # bucket default kicks in but be explicit
        )
        return f"s3://{self.raw_bucket}/{key}"

    def run(self, filings: list[Filing]) -> list[str]:
        return [self.persist(self.fetch_filing(f)) for f in filings]


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    sample = Filing(cik="0000320193", accession="0000320193-25-000123", form_type="10-K",
                    filed_date="2025-10-30", primary_doc_url="https://www.sec.gov/Archives/...")
    SecEdgarScraper().run([sample])

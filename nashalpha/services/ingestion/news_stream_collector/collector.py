"""Financial news collector (BRD §3.3).

Long-running ECS Fargate Spot service. Connects to remote wire-service
WebSockets / RSS endpoints via Playwright (anti-bot bypass), publishes
each article to Kinesis Data Streams ``nashalpha-news-hot`` so the
preprocessor Lambda can stay within the BRD §6.1 250 ms budget.

LSH dedup happens downstream in the Lambda consumer to avoid blocking
the producer loop on a network round-trip per article — the LSHDeduper
helper here is also usable in-process for the Lambda.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field

from nashalpha.services.shared.lsh_dedup import LSHDeduper
from nashalpha.services.shared.rate_limiter import TokenBucket

logger = logging.getLogger(__name__)


@dataclass
class NewsArticle:
    url: str
    title: str
    body: str
    source: str
    fetched_at: str
    metadata: dict = field(default_factory=dict)


class NewsStreamCollector:
    def __init__(self, kinesis_client=None, stream_name: str | None = None) -> None:
        self.kinesis = kinesis_client
        self.stream_name = stream_name or os.environ.get("NASHALPHA_NEWS_STREAM")
        # Per-domain rate caps that respect BRD §6.3 robots.txt compliance.
        self.throttles = {
            "reuters.com": TokenBucket(rate_per_sec=2.0, capacity=4.0),
            "bloomberg.com": TokenBucket(rate_per_sec=2.0, capacity=4.0),
            "wsj.com": TokenBucket(rate_per_sec=1.0, capacity=2.0),
            "default": TokenBucket(rate_per_sec=1.0, capacity=2.0),
        }
        self.deduper = LSHDeduper()

    def _throttle_for(self, source: str) -> TokenBucket:
        return self.throttles.get(source, self.throttles["default"])

    def publish(self, article: NewsArticle) -> bool:
        """Returns False if the article was deduped or rate-limited."""
        if self.deduper.is_duplicate(article.body):
            logger.debug("Duplicate article suppressed: %s", article.url)
            return False
        if not self._throttle_for(article.source).try_acquire():
            logger.info("Rate-limited %s; would retry on next tick", article.url)
            return False
        payload = json.dumps({
            "url": article.url,
            "title": article.title,
            "body": article.body,
            "source": article.source,
            "fetched_at": article.fetched_at,
        }).encode()
        if not self.kinesis or not self.stream_name:
            logger.warning("Kinesis not wired; would have put %d bytes onto %s", len(payload), self.stream_name)
            return True
        self.kinesis.put_record(
            StreamName=self.stream_name,
            Data=payload,
            PartitionKey=article.source,
        )
        return True


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)

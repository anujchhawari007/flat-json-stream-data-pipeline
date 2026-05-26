"""Real-time market data collector (BRD §3.4).

Subscribes to public WebSocket price feeds (NASDAQ/NYSE basic Level 1,
or Level 2 depth-of-book where the exchange exposes it through a
browser session). Produces to MSK topics ``ticks.l1`` / ``ticks.l2``.

Backfill (10-yr historical OHLCV bars) is a separate Lambda that walks
exchange CSV archives and writes Parquet under ``s3://nashalpha-curated/
ticks/``; that code is intentionally not in the hot-path service.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class Tick:
    ticker: str
    price: float
    size: int
    side: str  # "bid" | "ask" | "trade"
    ts_ns: int  # nanoseconds since epoch
    exchange: str
    level: int = 1


class MarketDataCollector:
    def __init__(self, kafka_producer=None, topic_l1: str | None = None, topic_l2: str | None = None) -> None:
        self.kafka = kafka_producer
        self.topic_l1 = topic_l1 or os.environ.get("NASHALPHA_TICK_TOPIC_L1", "ticks.l1")
        self.topic_l2 = topic_l2 or os.environ.get("NASHALPHA_TICK_TOPIC_L2", "ticks.l2")

    def publish(self, tick: Tick) -> None:
        topic = self.topic_l1 if tick.level == 1 else self.topic_l2
        payload = json.dumps({
            "ticker": tick.ticker,
            "price": tick.price,
            "size": tick.size,
            "side": tick.side,
            "ts_ns": tick.ts_ns,
            "exchange": tick.exchange,
        }).encode()
        if not self.kafka:
            logger.debug("Kafka not wired; would have produced to %s: %s", topic, payload)
            return
        self.kafka.produce(topic=topic, key=tick.ticker.encode(), value=payload)


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)

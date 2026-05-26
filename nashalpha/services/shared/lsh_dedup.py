"""Locality-Sensitive Hashing dedup for the news ingestion path.

BRD §3.3 mandates de-duplication based on LSH so wire stories repeated
across networks (Reuters / Bloomberg / CNBC) collapse to a single article
before they reach the embedding model. MinHash gives us a fast Jaccard
proxy on shingled text.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable

_TOKEN_RE = re.compile(r"\w+")


def _shingles(text: str, k: int = 5) -> set[str]:
    tokens = _TOKEN_RE.findall(text.lower())
    if len(tokens) < k:
        return {" ".join(tokens)} if tokens else set()
    return {" ".join(tokens[i : i + k]) for i in range(len(tokens) - k + 1)}


def _minhash(shingles: Iterable[str], num_hashes: int = 64) -> list[int]:
    """Pure-stdlib MinHash. `datasketch` would be faster in production but
    we keep this stub dependency-free so tests run in any environment."""
    if not shingles:
        return [0] * num_hashes
    sigs = []
    for seed in range(num_hashes):
        prefix = f"{seed}|"
        h_min = None
        for s in shingles:
            h = int(hashlib.blake2b((prefix + s).encode(), digest_size=8).hexdigest(), 16)
            if h_min is None or h < h_min:
                h_min = h
        sigs.append(h_min or 0)
    return sigs


def _bands(signature: list[int], num_bands: int = 8) -> list[str]:
    rows_per_band = len(signature) // num_bands
    return [
        hashlib.blake2s(
            ",".join(str(x) for x in signature[i * rows_per_band : (i + 1) * rows_per_band]).encode(),
            digest_size=8,
        ).hexdigest()
        for i in range(num_bands)
    ]


class LSHDeduper:
    """In-memory MinHash-LSH dedup. Persistent state lives in DynamoDB
    ``nashalpha-news-seen`` keyed by (band, signature)."""

    def __init__(self, num_hashes: int = 64, num_bands: int = 8, shingle_size: int = 5) -> None:
        self.num_hashes = num_hashes
        self.num_bands = num_bands
        self.shingle_size = shingle_size
        self._seen_bands: set[tuple[int, str]] = set()

    def fingerprint(self, text: str) -> tuple[list[int], list[str]]:
        shingles = _shingles(text, k=self.shingle_size)
        sig = _minhash(shingles, num_hashes=self.num_hashes)
        bands = _bands(sig, num_bands=self.num_bands)
        return sig, bands

    def is_duplicate(self, text: str) -> bool:
        """Returns True if any band hash has been observed in this process.
        In production, replace the in-memory set with a DynamoDB lookup
        against ``nashalpha-news-seen``."""
        _, bands = self.fingerprint(text)
        for idx, band_hash in enumerate(bands):
            if (idx, band_hash) in self._seen_bands:
                return True
        for idx, band_hash in enumerate(bands):
            self._seen_bands.add((idx, band_hash))
        return False

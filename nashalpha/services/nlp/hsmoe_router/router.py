"""Heuristic Sparse Mixture-of-Experts router (BRD §4.3).

Routes each sentence to one of four experts via simple heuristic rules.
The actual expert models live behind the SageMaker endpoint
``nashalpha-hsmoe-v1`` — this router is the lightweight pre-step that
decides which expert head receives the input. Keeping the router on the
CPU side of the endpoint avoids spending GPU cycles on routing logic.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum


class Expert(str, Enum):
    DOMAIN = "domain"      # 10-K legal phrasing, regulatory language
    NUMERIC = "numeric"    # numeric relationships (guidance vs. actual)
    EVENT = "event"        # exogenous market-impact events
    LATENT = "latent"      # subtle tonal signals in Q&A


_NUMERIC_RE = re.compile(r"\$\s?\d|\d+\s?(percent|%|bps|bn|billion|million|m\b)", re.IGNORECASE)
_EVENT_KEYWORDS = (
    "approved", "denied", "investigation", "subpoena", "merger",
    "acquisition", "divestiture", "ceo", "cfo", "resign", "appoint",
    "fda", "fcc", "ftc", "doj",
)
_DOMAIN_KEYWORDS = (
    "pursuant to", "in accordance with", "the registrant", "hereby",
    "form 10-k", "form 10-q", "form 8-k", "risk factors",
)


@dataclass
class RoutingDecision:
    expert: Expert
    confidence: float
    reason: str


class HsmoeRouter:
    """Pure-Python heuristic gating function. Replace with a learnt
    gating network once the production data is available."""

    def route(self, sentence: str) -> RoutingDecision:
        s = sentence.lower()
        if any(k in s for k in _DOMAIN_KEYWORDS):
            return RoutingDecision(Expert.DOMAIN, 0.9, "matched legal/disclosure keyword")
        if _NUMERIC_RE.search(s):
            return RoutingDecision(Expert.NUMERIC, 0.8, "matched numeric pattern")
        if any(k in s for k in _EVENT_KEYWORDS):
            return RoutingDecision(Expert.EVENT, 0.75, "matched market-event keyword")
        return RoutingDecision(Expert.LATENT, 0.5, "default — latent tone path")

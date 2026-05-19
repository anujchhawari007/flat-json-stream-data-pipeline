"""Shared configuration helpers for Lambda cold-start validation."""
from __future__ import annotations

import os


def validate_env_vars(*required: str) -> None:
    """Raise RuntimeError at cold start if any required env var is missing or empty."""
    for var in required:
        if not os.environ.get(var):
            raise RuntimeError(
                f"Lambda misconfigured: required env var '{var}' is not set."
            )

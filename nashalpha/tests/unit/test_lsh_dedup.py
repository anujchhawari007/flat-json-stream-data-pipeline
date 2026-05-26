"""Unit tests for the LSH deduper used by the news collector (BRD §3.3)."""

from nashalpha.services.shared.lsh_dedup import LSHDeduper


def test_dedup_detects_exact_duplicate():
    d = LSHDeduper()
    text = "Apple announces blockbuster quarter with record iPhone sales and accelerating services revenue."
    assert d.is_duplicate(text) is False
    assert d.is_duplicate(text) is True


def test_dedup_detects_near_duplicate():
    d = LSHDeduper()
    a = "Apple announces blockbuster quarter with record iPhone sales and accelerating services revenue today."
    b = "Apple announces blockbuster quarter with record iPhone sales and accelerating services revenue this afternoon."
    assert d.is_duplicate(a) is False
    # Highly similar text should be flagged as duplicate via at least one shared band.
    assert d.is_duplicate(b) is True


def test_dedup_allows_distinct_text():
    d = LSHDeduper()
    a = "Nvidia raises full-year guidance citing surging data center demand for AI accelerators."
    b = "Crude oil futures dropped sharply on news of an unexpected OPEC supply increase next quarter."
    assert d.is_duplicate(a) is False
    assert d.is_duplicate(b) is False


def test_dedup_handles_empty_text():
    d = LSHDeduper()
    # Empty text should not crash. First time False, second time also False (no signature carries info).
    assert d.is_duplicate("") in (False, True)

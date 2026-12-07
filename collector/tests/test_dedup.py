"""Tests for BoundedEventDeduplicator."""

from __future__ import annotations

import pytest

from github_collector.dedup import BoundedEventDeduplicator


def test_deduplicator_rejects_duplicates_and_evicts_oldest() -> None:
    dedup = BoundedEventDeduplicator(max_size=3)

    assert dedup.add("e1") is True
    assert dedup.add("e2") is True
    assert dedup.add("e3") is True
    assert dedup.add("e2") is False
    assert len(dedup) == 3

    # Adding e4 should evict e1 (oldest)
    assert dedup.add("e4") is True
    assert len(dedup) == 3
    assert dedup.contains("e1") is False
    assert dedup.contains("e2") is True
    assert dedup.contains("e4") is True

    # e1 can now be added again once evicted
    assert dedup.add("e1") is True


def test_deduplicator_invalid_capacity() -> None:
    with pytest.raises(ValueError):
        BoundedEventDeduplicator(max_size=0)

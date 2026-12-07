"""Bounded in-memory deduplicator for GitHub event IDs."""

from __future__ import annotations

from collections import OrderedDict


class BoundedEventDeduplicator:
    """FIFO-evicting bounded set backed by OrderedDict to prevent duplicate event ingestion."""

    def __init__(self, max_size: int = 20000) -> None:
        if max_size < 1:
            raise ValueError("max_size must be at least 1")
        self._max_size = max_size
        self._seen: OrderedDict[str, None] = OrderedDict()

    def contains(self, event_id: str) -> bool:
        """Return True if event_id is already tracked."""
        return event_id in self._seen

    def add(self, event_id: str) -> bool:
        """Record event_id. Returns True if newly added, False if already present."""
        if event_id in self._seen:
            return False
        self._seen[event_id] = None
        while len(self._seen) > self._max_size:
            self._seen.popitem(last=False)
        return True

    def __len__(self) -> int:
        return len(self._seen)

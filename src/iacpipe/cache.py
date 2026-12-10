"""Read-through store for index counters.

Contract
--------
``Cache(index, capacity=64)``
    Front store of per-key counters keyed by ``(family, value)``.  The key
    tuple (never the bare value) keeps the five attribute families apart, so
    a resource and a band with the same spelling cannot collide.

``lookup(family, value, meter=None) -> {"n": int, "f": int} | None``
    Cached counters, or ``None`` when the entry is absent or has been
    invalidated by index growth.  One ``query_ops`` unit per call plus
    ``cache_hits`` / ``cache_misses``.

``store(family, value, stat, meter=None) -> None``
    Puts a copy of ``stat`` under the key, enforcing the capacity with LRU
    eviction.  A capacity of zero is treated as one resident (the acceptance
    rule is that zero or one both leave at most one entry).

``peek(family, value) -> dict | None``
    Reads without touching counters, recency or metrics.

``entries() -> [(family, value, n, f), ...]``
    Current residents in a deterministic order.

``dump() -> bytes``
    Encoding of the residents.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 64
HEADER = b"ICC2"
FAMILIES = ("resource", "control", "provider", "level", "band")
FAMILY_ORDER = {family: position for position, family in enumerate(FAMILIES)}


class Cache:
    """LRU front store of per-key index counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        # The published invariant is "at most one entry when capacity is 0 or
        # 1"; clamping to >= 1 gives capacity=0 that same behaviour.
        self._capacity = max(1, int(capacity))
        # key=(family, value) -> {"family", "value", "stat", "rev"}
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def _key(self, family, value):
        return (family, value)

    def lookup(self, family, value, meter=None):
        bump(meter, "query_ops")
        key = self._key(family, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        # The index grew after this entry was cached: the old counters must
        # never be served.  Drop the stale resident and report a miss so the
        # caller probes the index and refreshes the entry.
        if slot.get("rev") != self._index.revision:
            del self._items[key]
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        # Return a copy so a caller mutating the returned counters can never
        # alias and corrupt the resident slot.
        return dict(slot["stat"])

    def store(self, family, value, stat, meter=None):
        key = self._key(family, value)
        if key in self._items:
            slot = self._items[key]
            slot["stat"] = {"n": int(stat["n"]), "f": int(stat["f"])}
            slot["rev"] = self._index.revision
            self._items.move_to_end(key)
            return
        self._items[key] = {
            "family": family,
            "value": value,
            "stat": {"n": int(stat["n"]), "f": int(stat["f"])},
            "rev": self._index.revision,
        }
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, family, value):
        slot = self._items.get(self._key(family, value))
        return None if slot is None else dict(slot["stat"])

    def clear(self):
        self._items.clear()

    def __len__(self):
        return len(self._items)

    def entries(self):
        rows = [(slot["family"], slot["value"],
                 slot["stat"]["n"], slot["stat"]["f"])
                for slot in self._items.values()]
        rows.sort(key=lambda row: (FAMILY_ORDER.get(row[0], 99), row[1]))
        return rows

    def dump(self, meter=None):
        payload = [list(row) for row in self.entries()]
        return HEADER + json.dumps(payload, separators=(",", ":")).encode("utf-8")

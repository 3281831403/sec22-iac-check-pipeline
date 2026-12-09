"""IaC check index: per-key sighting and confirmed-hit counters.

Contract
--------
``FAMILIES``
    Ordered tuple of attribute families: the four coded/observed attributes
    (``resource``, ``control``, ``provider``, ``level``) followed by
    ``band``, a bucket derived from ``score``.  Every canonical batch that
    sweeps the generated value space leaves exactly 58 keys:
    40 resources + 6 controls + 4 providers + 4 levels + 4 score bands.

``band_of(score) -> str`` and ``key_of(family, record) -> str``
    Map a canonical observation to the value used for one family.

``Index.add(record, meter=None) -> None``
    Fold one canonical record into the counters.

``Index.examine(family, value, meter=None) -> {"n": int, "f": int}``
    Sighting and confirmed counts for that key, ``{"n": 0, "f": 0}`` when the
    key was never seen.

``Index.prior() -> float``
    Baseline confirmed rate for the scoring model.

``Index.entries() -> int`` and ``Index.keys() -> [(family, value), ...]``
    Current footprint of the counters.

``Index.sorted_cells() -> [(family, value, n, f), ...]``
    Deterministic ordering used by snapshots.

``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the counters together with the rows they came from.
"""

from __future__ import annotations

import json

from .ingest import F1, F2, F3, F4, bump

FAMILIES = (F1, F2, F3, F4, "band")
FAMILY_ORDER = {family: position for position, family in enumerate(FAMILIES)}
FIELD = {F1: F1, F2: F2, F3: F3, F4: F4}
SCORE_BANDS = (40, 70, 90)
BUILD_FAMILIES = FAMILIES
HEADER = b"ICX2"


def band_of(score):
    """Bucket a score into one of ``g0``..``g3``."""
    for position, edge in enumerate(SCORE_BANDS):
        if score < edge:
            return "g" + str(position)
    return "g3"


def key_of(family, record):
    """Value of ``family`` for a canonical record."""
    if family == "band":
        return band_of(record["score"])
    return record[FIELD[family]]


class Index:
    """Counters keyed by ``(family, value)`` plus the records they came from."""

    def __init__(self):
        self._stats = {}
        self.records = []
        # Monotonic revision: bumped once per folded record.  The cache uses
        # it to notice that its counters have outgrown the index.
        self._revision = 0

    @property
    def revision(self):
        return self._revision

    def add(self, record, meter=None):
        self.records.append(record)
        self._revision += 1
        label = record.get("label", 0)
        if not isinstance(label, int) or isinstance(label, bool):
            label = 0
        for family in BUILD_FAMILIES:
            bump(meter, "index_ops")
            value = key_of(family, record)
            cell = self._stats.get((family, value))
            if cell is None:
                cell = [0, 0]
                self._stats[(family, value)] = cell
            cell[0] += 1
            cell[1] += label

    def examine(self, family, value, meter=None):
        cell = self._stats.get((family, value))
        if cell is None:
            return {"n": 0, "f": 0}
        return {"n": int(cell[0]), "f": int(cell[1])}

    def prior(self):
        return 0.15

    def entries(self):
        return len(self._stats)

    def keys(self):
        return [key for key, _cell in self.sorted_items()]

    def sorted_items(self):
        """``[((family, value), [n, f]), ...]`` in stable snapshot order."""
        return sorted(
            self._stats.items(),
            key=lambda item: (FAMILY_ORDER.get(item[0][0], 99), item[0][1]),
        )

    def sorted_cells(self):
        """``[(family, value, n, f), ...]`` in stable snapshot order."""
        return [(family, value, cell[0], cell[1])
                for (family, value), cell in self.sorted_items()]

    def dump(self, meter=None):
        cells = [[family, value, cell[0], cell[1]]
                 for (family, value), cell in self.sorted_items()]
        payload = {"records": self.records, "cells": cells}
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            # Also accept a Pipeline snapshot (ICP1) so a persisted model can
            # be rebuilt through the index API as well.
            if data.startswith(b"ICP1"):
                payload = json.loads(data[4:].decode("utf-8"))
                instance = cls()
                for row in payload.get("cells", []):
                    family, value, n, f = row
                    instance._stats[(family, value)] = [int(n), int(f)]
                    instance._revision += 1
                return instance
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance.records = list(payload.get("records", []))
        for family, value, n, f in payload.get("cells", []):
            instance._stats[(family, value)] = [int(n), int(f)]
            instance._revision += 1
        return instance

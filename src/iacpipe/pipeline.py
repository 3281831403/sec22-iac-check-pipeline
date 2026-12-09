"""Pipeline: the entry point that wires intake, index, cache, query, report.

Contract
--------
``Pipeline()``
    Empty model.

``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Normalises a batch exactly once, folds the accepted canonical records
    into the index and invalidates the front cache (the index has grown).

``Pipeline.query(rows) -> [hit, ...]``
    Returns one decision per valid query row; bad query rows are skipped and
    counted.

``Pipeline.snapshot() -> bytes``
    One deterministic byte string for the whole counter model (the 58
    canonical ``(family, value)`` cells), independent of row insertion order.

``Pipeline.load_snapshot(data) -> Pipeline`` / ``Pipeline.from_snapshot(data)``
    Rebuild the counter model from a snapshot written by :meth:`snapshot`.

``Pipeline.metrics() -> dict``
    Counter mapping.

``Pipeline.report(truth=None) -> dict``
    :func:`iacpipe.report.build` over the last decisions.

``run(rows, queries, truth=None) -> {"decisions", "report", "snapshot",
"bytes"}``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import json

from . import cache as cache_module
from . import index as index_module
from . import ingest
from . import query as query_module
from . import report as report_module

HEADER = b"ICP1"


class Pipeline:
    """Model state for one infrastructure-as-code check corpus."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._hits = []
        self.rejections = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        # One normalization pass per row; accepted records are already
        # canonical and are folded straight into the index.
        batch = ingest.ingest_batch(rows, self._meter)
        accepted = batch["accepted"]
        rejected = batch["rejected"]
        for record in accepted:
            self._index.add(record, self._meter)
        # The counters changed: every cached resident is stale.  Drop the
        # front store so a later query repopulates it from the new index.
        self._cache.clear()
        self.rejections.extend(rejected)

        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(accepted))
        ingest.bump(self._meter, "rejected", len(rejected))
        return {"accepted": len(accepted), "rejected": len(rejected)}

    def query(self, rows):
        rows = list(rows)
        self._hits = query_module.decide(self._index, self._cache, rows, self._meter)
        ingest.bump(self._meter, "queries_seen", len(rows))
        ingest.bump(self._meter, "queries_answered", len(self._hits))
        return self._hits

    def metrics(self):
        return dict(self._meter)

    def _report_metrics(self):
        metrics = dict(self._meter)
        metrics["entries"] = self._index.entries()
        return metrics

    def snapshot(self):
        cells = [[family, value, n, f]
                 for family, value, n, f in self._index.sorted_cells()]
        payload = {"v": 1, "cells": cells}
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")

    def load_snapshot(self, data):
        """Restore counter cells from :meth:`snapshot` bytes in place."""
        if not data.startswith(HEADER):
            raise ValueError("bad pipeline snapshot header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        index = index_module.Index()
        for family, value, n, f in payload.get("cells", []):
            index._stats[(family, value)] = [int(n), int(f)]
            index._revision += 1
        self._index = index
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._hits = []
        self.rejections = []
        return self

    @classmethod
    def from_snapshot(cls, data):
        pipe = cls()
        pipe.load_snapshot(data)
        return pipe

    def report(self, truth=None):
        summary = report_module.build(self._hits, truth, self._report_metrics())
        summary["bytes"] = len(self.snapshot())
        return summary


def run(rows, queries, truth=None):
    """Ingest a batch, answer the queries and summarise one run."""
    pipe = Pipeline()
    pipe.ingest(rows)
    hits = pipe.query(queries)
    snapshot = pipe.snapshot()
    summary = report_module.build(hits, truth, pipe._report_metrics())
    summary["bytes"] = len(snapshot)
    return {"decisions": hits, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}

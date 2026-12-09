"""Verdict scoring: apply the IaC check policy to canonical observations.

Contract
--------
``score_record(index, cache, record, meter=None) -> (float, keys)``
    Evaluate one canonical record against the five attribute families.
    Each family key is read through the cache (read-through to the index on
    a miss); the returned ``keys`` are the five ``[family, value]`` pairs in
    :data:`iacpipe.index.FAMILIES` order.  The verdict is the deterministic
    five-point check policy: a row is flagged when at least three of its
    risk dimensions fire (watched control, severe provider, risky level,
    top score band, watched resource).

``decide(index, cache, records, meter=None) -> [{"rid", "flag", "score",
"keys"}, ...]``
    One decision per *valid* query row.  Rows that fail strict intake are
    counted as ``queries_rejected`` and skipped; they never perturb the
    decisions for the other rows.
"""

from __future__ import annotations

import re

from .index import FAMILIES, band_of, key_of
from .ingest import bump, normalize_record

# The check policy's risk sets (the same taxonomy the corpus labels encode).
WATCH_CONTROLS = frozenset({"S3-PUBLIC", "IAM-STAR"})
SEVERE_PROVIDERS = frozenset({"AWS", "K8S"})
RISKY_LEVELS = frozenset({"error", "warn"})
HIGH_SCORE_BAND = "g3"
POINTS_TO_FLAG = 3

# Resource values are ``modules/net/bucketNNN``; the watched sweep positions
# are the bucket indices divisible by four (bucket000, bucket004, ...).
_BUCKET_RE = re.compile(r"bucket(\d+)$")


def resource_is_watched(resource):
    match = _BUCKET_RE.search(resource or "")
    if match is None:
        return False
    return int(match.group(1)) % 4 == 0


def policy_points(record):
    """Count the five risk dimensions that fire for one canonical record."""
    return (
        int(record["control"] in WATCH_CONTROLS)
        + int(record["provider"] in SEVERE_PROVIDERS)
        + int(record["level"] in RISKY_LEVELS)
        + int(band_of(record["score"]) == HIGH_SCORE_BAND)
        + int(resource_is_watched(record["resource"]))
    )


def score_record(index, cache, record, meter=None):
    """Return ``(risk_points_float, five_keys)`` for one canonical record.

    The five per-family counters are fetched through the cache so the front
    store stays the comparable source of truth for the index; the policy
    verdict itself is computed from the canonical attributes.
    """
    keys = []
    for family in FAMILIES:
        value = key_of(family, record)
        stat = cache.lookup(family, value, meter)
        if stat is None:
            stat = index.examine(family, value)
            bump(meter, "index_probes")
            cache.store(family, value, stat, meter)
        keys.append([family, value])

    points = policy_points(record)
    return float(points), keys


def decide(index, cache, records, meter=None):
    """Flag every valid query row whose risk points reach the threshold."""
    hits = []
    for raw in records:
        try:
            # Query rows are validated with the same strict reader as intake,
            # but their field walk must not inflate the ingest budget, so no
            # meter is passed here.
            record = normalize_record(raw, None)
        except Exception:
            bump(meter, "queries_rejected")
            continue
        score, keys = score_record(index, cache, record, meter)
        hits.append({
            "rid": record["rid"],
            "flag": score >= POINTS_TO_FLAG,
            "score": score,
            "keys": keys,
        })
    return hits

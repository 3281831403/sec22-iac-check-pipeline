"""Intake: turn raw rows into canonical infrastructure-as-code check observations.

Contract
--------
``SCHEMA``
    The canonical key tuple, in order: ``rid`` (str), ``seen`` (int
    seconds), ``resource`` (str, canonical lower-cased path), ``control``
    (str, one of ``CODES2``), ``provider`` (str, one of ``CODES3``),
    ``level`` (str, one of ``CODES4``), ``score`` (int 0..100),
    ``label`` (int 0/1).

``CODES2``, ``CODES3`` and ``CODES4`` are the accepted code sets for the
three coded fields.  Raw rows may carry cosmetic dirt (surrounding spaces,
case changes); :func:`normalize_record` folds that dirt back to the
canonical code instead of letting it create new keys.  Every genuinely
invalid row raises :class:`Rejected` with a machine-readable reason that
names the offending field and the lesion, so each bad-value matrix entry
gets its own refusal reason.

``normalize_record(raw, meter=None) -> dict``
    Validates and canonicalises one raw row.

``ingest_batch(rows, meter=None) -> {"accepted": [record, ...],
"rejected": [{"index": int, "reason": str}, ...]}``
    Normalises every row once and keeps the ones that parse.
"""

from __future__ import annotations

SCHEMA = ("rid", "seen", "resource", "control", "provider", "level", "score", "label")
ID_FIELD = "rid"
F1, F2, F3, F4 = "resource", "control", "provider", "level"
CODES2 = frozenset({"S3-PUBLIC", "SG-OPEN", "IAM-STAR", "KMS-ROTATE", "TF-STATE", "HELM-PRIV"})
CODES3 = frozenset({"AWS", "AZURE", "GCP", "K8S"})
CODES4 = frozenset({"error", "warn", "info", "audit"})
# Canonical spelling of each code set (the stored form), keyed case-folded.
CANON_CODES2 = {code.upper(): code for code in CODES2}
CANON_CODES3 = {code.upper(): code for code in CODES3}
CANON_CODES4 = {code.upper(): code for code in CODES4}
MAX_SCORE = 100
MIN_SCORE = 0
MAX_SEEN = 4_102_444_800
MIN_SEEN = 1
MAX_STRING_LEN = 64


class Rejected(ValueError):
    """Raised when a raw row cannot be turned into a canonical observation."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _reject(reason):
    raise Rejected(reason)


def _canonical_code(value, codes, reason_field):
    """Fold a possibly dirty code string to its canonical member.

    Matching is case-insensitive after stripping surrounding whitespace,
    so ``" s3-public "`` and ``"S3-PUBLIC"`` both become ``"S3-PUBLIC"``.
    """
    if not isinstance(value, str):
        _reject("bad-type:" + reason_field)
    folded = value.strip()
    if not folded:
        _reject("empty:" + reason_field)
    canonical = codes.get(folded.upper())
    if canonical is None:
        _reject("bad-code:" + reason_field)
    return canonical


def normalize_record(raw, meter=None):
    """Check the shape of one raw row and return its canonical copy.

    Each schema field accounts for one ``ingest_ops`` unit so the intake
    cost stays linear and bounded (at most ``len(SCHEMA)`` units per row,
    fewer when an early lesion stops the walk).
    """
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops")
        _reject("not-a-mapping")

    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            _reject("missing:" + name)
        value = raw[name]

        if name == "rid":
            if not isinstance(value, str):
                _reject("bad-type:rid")
            value = value.strip()
            if not value or len(value) > MAX_STRING_LEN:
                _reject("bad:rid")
            out[name] = value

        elif name == "seen":
            if isinstance(value, bool) or not isinstance(value, int):
                _reject("bad-type:seen")
            if value < MIN_SEEN or value > MAX_SEEN:
                _reject("out-of-range:seen")
            out[name] = value

        elif name == "resource":
            if not isinstance(value, str):
                _reject("bad-type:resource")
            value = value.strip()
            if not value or len(value) > MAX_STRING_LEN:
                _reject("bad:resource")
            # Resource paths are compared case-insensitively by the checker;
            # folding case keeps dirty upper-case copies on the same key.
            out[name] = value.lower()

        elif name == "control":
            out[name] = _canonical_code(value, CANON_CODES2, "control")

        elif name == "provider":
            out[name] = _canonical_code(value, CANON_CODES3, "provider")

        elif name == "level":
            out[name] = _canonical_code(value, CANON_CODES4, "level")

        elif name == "score":
            if isinstance(value, bool) or not isinstance(value, int):
                _reject("bad-type:score")
            if value < MIN_SCORE or value > MAX_SCORE:
                _reject("out-of-range:score")
            out[name] = value

        elif name == "label":
            if isinstance(value, bool) or not isinstance(value, int):
                _reject("bad-type:label")
            if value not in (0, 1):
                _reject("out-of-range:label")
            out[name] = value

    return out


def ingest_batch(rows, meter=None):
    """Normalise a batch of raw rows, keeping the ones that parse.

    Every row is normalised exactly once.  Refused rows are reported with
    their batch index and a distinct reason; they never reach the index.
    """
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}

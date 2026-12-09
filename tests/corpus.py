"""Deterministic infrastructure-as-code check corpus used by the checks.

The corpus is generated from a seed only, so every check that names the same
seed and sizes sees exactly the same rows.
"""

import random

CODES2 = ("S3-PUBLIC", "SG-OPEN", "IAM-STAR", "KMS-ROTATE", "TF-STATE", "HELM-PRIV")
CODES3 = ("AWS", "AZURE", "GCP", "K8S")
CODES4 = ("error", "warn", "info", "audit")
WATCH_CODES2 = set(('S3-PUBLIC', 'IAM-STAR'))
SEVERE_CODES3 = set(('AWS', 'K8S'))
RISKY_CODES4 = set(('error', 'warn'))
SCORE_BANDS = (40, 70, 90)
SCORES = (12, 33, 55, 78, 93, 99)
F1_TEMPLATE = "modules/net/bucket%03d"
ID_PREFIX = 'r'


def band_of(score):
    for position, edge in enumerate(SCORE_BANDS):
        if score < edge:
            return "g" + str(position)
    return "g3"


def _row(rnd, position, values, watched, dirty, noise, forced=None):
    if forced is None:
        first = values[rnd.randrange(len(values))]
        second = rnd.choice(CODES2)
        third = rnd.choice(CODES3)
        fourth = rnd.choice(CODES4)
        score = rnd.choice(SCORES)
    else:
        first, second, third, fourth, score = forced
    points = (
        int(second in WATCH_CODES2)
        + int(third in SEVERE_CODES3)
        + int(fourth in RISKY_CODES4)
        + int(band_of(score) == "g3")
        + int(watched[first])
    )
    label = 1 if points >= 3 else 0
    if rnd.random() < noise:
        label ^= 1
    first_raw = first.upper() if rnd.random() < dirty else first
    second_raw = " " + second.lower() + " " if rnd.random() < dirty else second
    third_raw = third.lower() if rnd.random() < dirty else third
    fourth_raw = fourth.upper() if rnd.random() < dirty else fourth
    return {
        "rid": ID_PREFIX + "%05d" % position,
        "seen": 1_700_000_000 + position,
        "resource": first_raw,
        "control": second_raw,
        "provider": third_raw,
        "level": fourth_raw,
        "score": score,
        "label": label,
    }


def make_corpus(seed, rows, queries, dirty=0.3, noise=0.03, focus=None):
    """Return ``(training_rows, query_rows)`` for one seed.

    ``focus`` limits the query rows to the first ``focus`` resource values,
    which produces a warm, repetitive query stream.
    """
    rnd = random.Random(seed)
    values = [F1_TEMPLATE % position for position in range(40)]
    watched = {value: position % 4 == 0 for position, value in enumerate(values)}

    def head(position):
        """The opening rows sweep every attribute once, so a full sweep of the
        value list and every code is always present in a batch of that size."""
        return (values[position % len(values)],
                CODES2[position % len(CODES2)],
                CODES3[position % len(CODES3)],
                CODES4[position % len(CODES4)],
                SCORES[position % len(SCORES)])

    sweep = len(values)
    train = [_row(rnd, position, values, watched, dirty, noise,
                  head(position) if position < sweep else None)
             for position in range(rows)]
    query_values = values[:focus] if focus else values
    test = [_row(rnd, position + rows, query_values, watched, dirty, noise)
            for position in range(queries)]
    return train, test


def truth_of(rows):
    return {row["rid"]: row["label"] for row in rows}


def quality(decisions, truth):
    """Return ``(recall, precision, f1)`` of the flag column."""
    tp = fp = fn = 0
    for hit in decisions:
        wanted = truth.get(hit["rid"], 0)
        if hit["flag"] and wanted:
            tp += 1
        elif hit["flag"]:
            fp += 1
        elif wanted:
            fn += 1
    recall = tp / (tp + fn) if tp + fn else 0.0
    precision = tp / (tp + fp) if tp + fp else 0.0
    f1 = 0.0 if recall + precision == 0.0 else 2.0 * recall * precision / (recall + precision)
    return recall, precision, f1


def malformed_rows(count, seed=9001):
    """Rows that a strict reader must refuse."""
    out = []
    for position in range(count):
        kind = position % 6
        row = {
            "rid": "m%05d" % position,
            "seen": 1_700_000_000 + position,
            "resource": "modules/net/clean",
            "control": "KMS-ROTATE",
            "provider": "AWS",
            "level": "info",
            "score": 88,
            "label": 1,
        }
        if kind == 0:
            del row["resource"]
        elif kind == 1:
            row["provider"] = "ORACLE"
        elif kind == 2:
            row["score"] = -5
        elif kind == 3:
            row["label"] = "yes"
        elif kind == 4:
            row["level"] = "debug"
        else:
            row["seen"] = 0
        out.append(row)
    return out

"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    Every name a summary carries.  A summary that misses a name, or carries an
    extra one, is not a summary.
``COUNTER_MAP``
    Summary names filled straight from the pipeline counters.
``build(answers, truth=None, metrics=None) -> dict``
    ``truth`` maps a probe id to ``(total, head)``.  ``matched`` counts the
    answers that match it exactly and ``match_share`` is that count divided by
    the number of answers (``0.0`` when nothing was answered).
    ``dropped_by_reason`` is the refusal breakdown by reason code.  ``digest``
    covers the answers in identifier order, so two passes over the same answers
    agree however the probes arrived.
"""

from __future__ import annotations

import hashlib

FIELDS = ('offered', 'admitted', 'dropped', 'dropped_by_reason', 'asks',
          'answered', 'refused', 'matched', 'match_share', 'intake_cost',
          'index_cost', 'ask_cost', 'reads', 'warm', 'cold', 'cells',
          'digest', 'bytes')

COUNTER_MAP = {
    'offered': 'rows_seen',
    'admitted': 'accepted',
    'dropped': 'rejected',
    'asks': 'requests_seen',
    'answered': 'answered',
    'refused': 'refused',
    'intake_cost': 'ingest_ops',
    'index_cost': 'index_ops',
    'ask_cost': 'query_ops',
    'reads': 'index_reads',
    'warm': 'cache_hits',
    'cold': 'cache_misses',
}

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _ratio(numerator, denominator):
    return float(numerator) / float(denominator) if denominator else 0.0


def _digest(answers):
    parts = []
    for hit in sorted(answers, key=lambda item: item.get("rid", "")):
        parts.append(str(hit.get("rid", "")))
        parts.append(str(int(hit.get("total", 0))))
        parts.extend(str(rid) for rid in hit.get("head", ()))
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def build(answers, truth=None, metrics=None):
    """Build the operational summary for one answer pass."""
    metrics = metrics or {}
    answers = list(answers)
    truth = truth or {}

    matched = 0
    for hit in answers:
        wanted = truth.get(hit.get("rid"))
        if wanted is None:
            continue
        if (int(hit["total"]) == int(wanted[0])
                and list(hit["head"]) == list(wanted[1])):
            matched += 1

    reasons = metrics.get("reason_counts") or {}
    summary = {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("rejected", 0)),
        REASONS: {reason: int(count) for reason, count in sorted(reasons.items())},
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("refused", 0)),
        MATCHED: matched,
        SHARE: _ratio(matched, len(answers)),
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(metrics.get("keys", 0)),
        DIGEST: _digest(answers),
        BYTES: int(metrics.get("bytes", 0)),
    }
    return summary

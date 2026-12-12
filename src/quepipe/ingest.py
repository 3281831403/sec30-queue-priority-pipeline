"""Intake for the 排队取号与放行 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: ('ticket', 'lane', 'role', 'weight', 'wait', 'seats').
``FACETS``
    The queryable families: ('lane', 'role', 'waitb', 'seatb', 'pressb').  The
    two spelled families are read with the record rule; the three folded
    families carry a published code set and never depend on how a record was
    spelled.
``normalize_record(raw, meter=None) -> dict``
    Canonical record with exactly the keys in :data:`SCHEMA`.  The identifier
    keeps its case, a spelled family loses surrounding blanks and case, a code
    family belongs to its published set and a numeric field is an integer inside
    its range.  Anything else raises :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``; the key is
    folded through the same rule the family uses on records.
``ingest_batch(rows, meter=None, seen=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into parsed items and refused ones, keeping the position and
    the reason of every refusal.  A repeated identity -- ticket -- is refused as
    ``duplicate:ticket``.

Cost model
----------
A field costs one ``ingest_ops`` unit and a kept record one more for the
duplicate check.  Parsing a probe is not charged.
"""

from __future__ import annotations

import string

SCHEMA = ('ticket', 'lane', 'role', 'weight', 'wait', 'seats')
FACETS = ('lane', 'role', 'waitb', 'seatb', 'pressb')
MAX_HEAD = 6
MAX_ID = 18
MAX_WORD = 16
ID_FIELD = 'ticket'
IDENTITY = (('ticket',))

RULES = {
    'ticket': ('token', MAX_ID),
    'lane': ('word', MAX_WORD),
    'role': ('code', ('vanguard', 'duelist', 'support', 'controller')),
    'weight': ('int', 1, 9),
    'wait': ('int', 0, 45),
    'seats': ('int', 1, 5),
}
FACET_CODES = {
    'waitb': ('w0', 'w1', 'w2', 'w3'),
    'seatb': ('s1', 's2', 's3', 's4'),
    'pressb': ('p0', 'p1', 'p2', 'p3'),
}

_TOKEN = frozenset(string.ascii_letters + string.digits + "_-")
_WORD = frozenset(string.ascii_lowercase + string.digits + "_-")


class Rejected(ValueError):
    """Raised when a raw record or probe cannot be folded into its canonical form."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _TOKEN for char in text):
        raise Rejected("bad:" + field)
    return text


def _word(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _WORD for char in text):
        raise Rejected("bad:" + field)
    return text


def _code(value, field, allowed):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if text not in allowed:
        raise Rejected("bad:" + field)
    return text


def _int(value, field, low, high):
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad:" + field)
    if not low <= value <= high:
        raise Rejected("bad:" + field)
    return int(value)


_PARSERS = {
    "token": lambda value, field, spec: _token(value, field, spec[1]),
    "word": lambda value, field, spec: _word(value, field, spec[1]),
    "code": lambda value, field, spec: _code(value, field, spec[1]),
    "int": lambda value, field, spec: _int(value, field, spec[1], spec[2]),
}


def _read(name, value):
    """Fold one raw value through the rule published for its field."""
    spec = RULES[name]
    return _PARSERS[spec[0]](value, name, spec)


def normalize_record(raw, meter=None):
    """Copy one raw record field by field, charging one unit per field read."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = _read(name, raw[name])
    return out


def normalize_request(raw, meter=None):
    """Fold one raw probe into its canonical form or raise :class:`Rejected`."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    rid = _token(raw.get("rid"), "rid", MAX_ID)
    facet = _code(raw.get("facet"), "facet", FACETS)
    if facet in RULES:
        key = _read(facet, raw.get("key"))
    else:
        allowed = FACET_CODES[facet]
        key = _code(raw.get("key"), "key", allowed)
    want = _int(raw.get("want"), "want", 1, MAX_HEAD)
    return {"rid": rid, "facet": facet, "key": key, "want": want}


def _identity(item):
    return tuple(item[name] for name in IDENTITY)


def ingest_batch(rows, meter=None, seen=None):
    """Canonicalise a batch of records, dropping repeats and bad ones.

    A ticket already present in ``seen`` (or seen earlier in this batch) is
    refused as ``duplicate:ticket``.  Every refusal is tallied by reason in
    ``meter['reason_counts']``.
    """
    owned = seen is None
    if owned:
        seen = set()
    accepted = []
    rejected = []
    reasons = {}
    for position, raw in enumerate(rows):
        try:
            item = normalize_record(raw, meter)
        except Rejected as exc:
            reason = str(exc)
            rejected.append({"index": position, "reason": reason})
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        identity = _identity(item)
        bump(meter, "ingest_ops")
        if identity in seen:
            reason = "duplicate:ticket"
            rejected.append({"index": position, "reason": reason})
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        seen.add(identity)
        accepted.append(item)
    if meter is not None and reasons:
        tally = meter.setdefault("reason_counts", {})
        for reason, count in reasons.items():
            tally[reason] = tally.get(reason, 0) + count
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Canonicalise a batch of probes, dropping the bad ones.

    Probe parsing is free: no cost counters move.  Refusals keep their position
    and reason.
    """
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}

"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    Every family value is read through the store first; a miss reads the
    counters and fills the store.  ``total`` is the number of indexed records
    sharing that family value and ``head`` the first ``want`` identifiers in
    dispatch order.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.  ``cache=None`` reads the counters
    directly.

Cost model
----------
A stored read costs one ``query_ops`` unit.  A miss costs three more units and
one ``index_reads`` unit.
"""

from __future__ import annotations

from .index import rank_of
from .ingest import ID_FIELD, bump


def answer(index, cache, request, meter=None):
    """Answer one probe by walking the kept records."""
    kind = request.get("facet")
    value = request.get("key")
    want = request.get("want")
    total = 0
    heads = []
    for record in getattr(index, "records", []):
        bump(meter, "query_ops")
        if record.get(kind) == value:
            total += 1
            heads.append((rank_of(record), record[ID_FIELD]))
    heads.sort()
    return {"rid": request.get("rid"), "total": total,
            "head": [rid for _rank, rid in heads][:int(want or 0)]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]

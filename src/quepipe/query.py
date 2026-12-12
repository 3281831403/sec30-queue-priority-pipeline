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
one ``index_reads`` unit, so a miss is four ``query_ops`` in total.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe through the bounded store when one is available."""
    kind = request["facet"]
    value = request["key"]
    want = int(request["want"])
    if cache is None:
        stat = index.examine(kind, value, meter)
    else:
        stat = cache.lookup(kind, value, meter)
        if stat is None:
            bump(meter, "query_ops", 3)
            bump(meter, "index_reads")
            stat = index.examine(kind, value, meter)
            cache.store(kind, value, stat, meter)
    top = list(stat["top"])
    return {
        "rid": request["rid"],
        "total": int(stat["n"]),
        "head": top[:want],
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]

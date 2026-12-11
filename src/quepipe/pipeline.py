"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Canonicalises one batch, folds the accepted records into the counters and
    counts refusals by reason.  Refused records never reach the model.
``Pipeline.query(requests) -> [answer, ...]``
    Canonicalises the probes, refuses the bad ones and returns one answer per
    accepted probe, in input order.
``Pipeline.snapshot() -> bytes``
    One deterministic byte string for the whole model state.
``Pipeline.metrics() -> dict``
    Counter mapping, including ``keys`` and ``cached``.
``Pipeline.report(truth=None) -> dict``
    Summary of the last answer pass, with ``bytes`` filled from
    :meth:`snapshot`.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import json

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"QD1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._identities = set()

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        for raw in rows:
            try:
                ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                pass
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(rows))
        return {"accepted": len(rows), "rejected": 0}

    def query(self, requests):
        requests = list(requests)
        self._answers = query_module.answer_all(
            self._index, self._cache, requests, self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(requests))
        return self._answers

    def metrics(self):
        counters = dict(self._meter)
        counters["reason_counts"] = dict(self._meter.get("reason_counts") or {})
        counters["keys"] = self._index.entries()
        counters["cached"] = len(self._cache.entries())
        return counters

    def snapshot(self):
        payload = {"records": getattr(self._index, "records", []),
                   "cache": self._cache.entries()}
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")

    def report(self, truth=None):
        summary = report_module.build(self._answers, truth, self.metrics())
        summary[report_module.BYTES] = len(self.snapshot())
        return summary


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics())
    summary[report_module.BYTES] = len(snapshot)
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}

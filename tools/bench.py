"""Print the current value of every goal next to its allowance.

Run from the repository root::

    python tools/bench.py
    python tools/bench.py --scale large
    python tools/bench.py --scale tenfold

The batch is generated here, so a number moves only when the implementation
moves.
"""

import argparse
import random
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import (ID_FIELD, broken_requests, broken_rows, cell_count,
                    exact_answers, make_stream, quality)  # noqa: E402

import quepipe  # noqa: E402
import quepipe.index as index_module  # noqa: E402
from quepipe import report as report_module  # noqa: E402

ACC_MIN = 0.95
CACHE_CAPACITY = 36
PROFILES = {
    "small": {"seed": 3101, "rows": 260, "probes": 130,
              "probe_cost": 206, "bytes": 865},
    "large": {"seed": 3113, "rows": 780, "probes": 390,
              "probe_cost": 479, "reads": 24,
              "intake_cost": 5822, "index_cost": 4095,
              "bytes": 897, "second_bytes": 905,
              "mixed_intake": 1525},
    "tenfold": {"seed": 3153, "rows": 7800, "probes": 1950,
                "probe_cost": 2117, "reads": 24,
                "intake_cost": 57330, "index_cost": 40950,
                "bytes": 897, "peak": 4356},
}
DEFAULT_SCALES = ("small", "large")


def count_examine():
    calls = {"n": 0}
    original = index_module.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    index_module.Index.examine = counted
    return calls, original


def disagreements(pipe):
    gaps = 0
    for kind, value, n, top in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        if (n, list(top)) != (stat["n"], list(stat["top"])):
            gaps += 1
    return gaps


def safe(call, default=None):
    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the bench reports, it does not judge
        return "error:%s" % type(error).__name__


def verdict(value, ceiling):
    return isinstance(value, int) and value <= ceiling


def run(scale):
    profile = PROFILES[scale]
    feed, probes = make_stream(profile["seed"], profile["rows"], profile["probes"])
    wanted = exact_answers(feed, probes)
    calls, original = count_examine()
    tracemalloc.start()
    try:
        out = safe(lambda: quepipe.run(feed, probes, wanted), {})
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        index_module.Index.examine = original
    if not out:
        out = {"answers": [], "snapshot": b"", "report": {}}
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"] or {}

    pipe = quepipe.Pipeline()
    safe(lambda: pipe.ingest(feed))
    safe(lambda: pipe.query(probes))
    cached = safe(lambda: pipe.cache.entries(), []) or []
    gaps = safe(lambda: disagreements(pipe), "error")
    counters = safe(lambda: pipe.metrics(), {})
    if not isinstance(counters, dict):
        counters = {}

    def metric(name, counter):
        value = summary.get(name)
        if name == report_module.BYTES:
            if not isinstance(value, int) or value <= 0:
                return len(out.get("snapshot") or b"")
            return value
        if value is not None:
            return value
        return counters.get(counter)

    bad = broken_rows(60)
    before_keys = safe(lambda: pipe.index.entries(), "error")
    refused = safe(lambda: pipe.ingest(bad).get("rejected", "error"), "error")
    after_keys = safe(lambda: pipe.index.entries(), "error")
    growth = 0
    if isinstance(before_keys, int) and isinstance(after_keys, int):
        growth = after_keys - before_keys

    bad_probes = broken_requests(24)
    answered_before = safe(lambda: len(pipe.query(probes)), "error")
    answered_after = safe(
        lambda: len(pipe.query(probes[:40] + bad_probes + probes[40:])), "error")
    refused_probes = "error"
    if isinstance(answered_after, int):
        refused_probes = len(probes) + len(bad_probes) - answered_after

    probe = quepipe.Pipeline()
    safe(lambda: probe.ingest(feed))
    safe(lambda: probe.query(probes))
    first_pass = safe(lambda: probe.metrics().get("query_ops", 0), 0)
    safe(lambda: probe.query(probes))
    second_pass = safe(lambda: probe.metrics().get("query_ops", 0), 0)
    if isinstance(first_pass, int) and isinstance(second_pass, int):
        second_pass = second_pass - first_pass

    shuffled = list(feed)
    random.Random(4242).shuffle(shuffled)
    mixed = safe(lambda: quepipe.run(shuffled, probes, wanted), {})
    stable = bool(mixed) and out.get("snapshot") == mixed.get("snapshot")

    second_rows, _ = make_stream(profile["seed"] + 7, profile["rows"] // 2, 0)
    second_rows = [dict(row, **{ID_FIELD: "b" + str(row[ID_FIELD])}) for row in second_rows]
    growth_pipe = quepipe.Pipeline()
    safe(lambda: growth_pipe.ingest(feed))
    safe(lambda: growth_pipe.query(probes))
    safe(lambda: growth_pipe.ingest(second_rows))
    safe(lambda: growth_pipe.query(probes))
    second_bytes = safe(lambda: len(growth_pipe.snapshot()), "error")

    print("scale=%s rows=%d probes=%d" % (scale, profile["rows"], profile["probes"]))
    print("  %-16s current %-8s floor %.2f   ok=%s"
          % (report_module.SHARE, "%.4f" % accuracy, ACC_MIN, accuracy >= ACC_MIN))
    print("  %-16s current %-8s ceil %-6d ok=%s"
          % (report_module.PROBE_COST, metric(report_module.PROBE_COST, "query_ops"),
             profile["probe_cost"],
             verdict(metric(report_module.PROBE_COST, "query_ops"), profile["probe_cost"])))
    if "reads" in profile:
        print("  %-16s current %-8s ceil %-6d ok=%s (calls %d)"
              % (report_module.READS, metric(report_module.READS, "index_reads"),
                 profile["reads"],
                 verdict(metric(report_module.READS, "index_reads"), profile["reads"]),
                 calls["n"]))
    print("  %-16s current %-8s ceil %-6d ok=%s"
          % (report_module.BYTES, metric(report_module.BYTES, "bytes"),
             profile["bytes"],
             verdict(metric(report_module.BYTES, "bytes"), profile["bytes"])))
    if "second_bytes" in profile:
        print("  %-16s current %-8s ceil %-6d ok=%s"
              % (report_module.BYTES + "#2", second_bytes, profile["second_bytes"],
                 verdict(second_bytes, profile["second_bytes"])))
    if "intake_cost" in profile:
        print("  %-16s current %-8s ceil %-6d ok=%s"
              % (report_module.INTAKE, metric(report_module.INTAKE, "ingest_ops"),
                 profile["intake_cost"],
                 verdict(metric(report_module.INTAKE, "ingest_ops"), profile["intake_cost"])))
        print("  %-16s current %-8s ceil %-6d ok=%s"
              % (report_module.INDEX_COST, metric(report_module.INDEX_COST, "index_ops"),
                 profile["index_cost"],
                 verdict(metric(report_module.INDEX_COST, "index_ops"), profile["index_cost"])))
    if "peak" in profile:
        peak_kib = peak / 1024.0
        print("  %-16s current %-8.0f KiB ceil %-6d ok=%s"
              % ("peak_memory", peak_kib, profile["peak"], peak_kib <= profile["peak"]))
    print("  %-16s current %-8s need 0      ok=%s"
          % ("cache_gaps", gaps, gaps == 0 and bool(cached)))
    print("  %-16s current %-8d ceil %-6d ok=%s"
          % ("cached_entries", len(cached), CACHE_CAPACITY,
             0 < len(cached) <= CACHE_CAPACITY))
    print("  %-16s current %-8s need %-6s ok=%s"
          % (report_module.KEYS_FIELD, safe(lambda: pipe.index.entries(), "error"),
             cell_count(feed),
             safe(lambda: pipe.index.entries(), -1) == cell_count(feed)))
    print("  %-16s current %-8s need %-6d ok=%s"
          % ("refused_rows", refused, len(bad), refused == len(bad)))
    print("  %-16s current %-8s need %-6d ok=%s (answers %s then %s)"
          % ("refused_probes", refused_probes, len(bad_probes),
             refused_probes == len(bad_probes) and answered_after == len(probes),
             answered_before, answered_after))
    print("  %-16s current %-8d need 0      ok=%s" % ("entries_growth", growth, growth == 0))
    print("  %-16s current %-8s below %-6s ok=%s"
          % ("second_pass_ops", second_pass, first_pass,
             isinstance(second_pass, int) and isinstance(first_pass, int)
             and second_pass < first_pass))
    print("  %-16s current %-8s need yes    ok=%s" % ("order_stable", stable, stable))
    print("  %-16s current %-8s need %d    ok=%s"
          % ("summary_fields",
             len([name for name in report_module.FIELDS if name in summary]),
             len(report_module.FIELDS),
             all(name in summary for name in report_module.FIELDS)))
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=sorted(PROFILES), default=None)
    args = parser.parse_args()
    for scale in ([args.scale] if args.scale else DEFAULT_SCALES):
        run(scale)
        print()


if __name__ == "__main__":
    main()

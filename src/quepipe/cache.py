"""Bounded store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store bound to one index, keeping at most ``capacity`` entries and dropping
    the entry that was read or written longest ago.  Capacity ``0`` stores
    nothing; capacity ``1`` keeps only the most recently stored entry.  An entry
    filled before the index changed counts as absent.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    One ``query_ops`` unit per call plus ``cache_hits`` / ``cache_misses``.
    Returns fresh copies.
``store(kind, value, stat, meter=None) -> None``
    Stores a copy of ``stat`` stamped with the current index version.
``peek(kind, value) -> dict | None``
    Reads without touching the age order or the metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in sorted ``(kind, value)`` order.
``dump() -> bytes``
    Deterministic compact encoding of :meth:`entries`.
"""

from __future__ import annotations

from collections import OrderedDict

from .ingest import FACETS, FACET_CODES, bump

DEFAULT_CAPACITY = 36
HEADER = b"QDC1"

LANE_VALUES = ('ranked', 'casual', 'event', 'vault', 'ember', 'tide')
ROLE_VALUES = ('vanguard', 'duelist', 'support', 'controller')
VALUE_ENUMS = {
    'lane': LANE_VALUES,
    'role': ROLE_VALUES,
    'waitb': FACET_CODES['waitb'],
    'seatb': FACET_CODES['seatb'],
    'pressb': FACET_CODES['pressb'],
}


def _uvarint(n):
    out = bytearray()
    n = int(n)
    while True:
        byte = n & 0x7F
        n >>= 7
        if n:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _read_uvarint(data, pos):
    shift = 0
    value = 0
    while True:
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, pos
        shift += 7


def _pack_text(text):
    raw = text.encode("utf-8")
    return _uvarint(len(raw)) + raw


def _pack_rid_table(rids):
    """Compact identifier table: shared prefix plus varint numeric tails."""
    rids = sorted(set(rids))
    out = bytearray()
    if not rids:
        out.append(0)
        out.append(0)
        return bytes(out)
    shared = []
    for chars in zip(*rids):
        if chars.count(chars[0]) != len(chars):
            break
        shared.append(chars[0])
    prefix = "".join(shared)
    tails = [rid[len(prefix):] for rid in rids]
    numeric = bool(tails) and all(tail.isdigit() for tail in tails)
    out.append(1 if numeric else 0)
    out += _pack_text(prefix)
    out += _uvarint(len(rids))
    if numeric:
        for tail in tails:
            out.append(len(tail))
            out += _uvarint(int(tail))
    else:
        for tail in tails:
            out += _pack_text(tail)
    return bytes(out)


def _read_rid_table(data, pos):
    numeric = bool(data[pos])
    pos += 1
    length, pos = _read_uvarint(data, pos)
    prefix = data[pos:pos + length].decode("utf-8")
    pos += length
    size, pos = _read_uvarint(data, pos)
    table = []
    for _ in range(size):
        if numeric:
            width = data[pos]
            pos += 1
            value, pos = _read_uvarint(data, pos)
            table.append(prefix + (str(value).zfill(width) if width else str(value)))
        else:
            tail_len, pos = _read_uvarint(data, pos)
            table.append(prefix + data[pos:pos + tail_len].decode("utf-8"))
            pos += tail_len
    return table, pos


class Cache:
    """Store of per-key counters, keyed by ``(kind, value)``."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        self._items = OrderedDict()

    def _live(self, slot):
        return slot["version"] == getattr(self._index, "version", 0)

    def _purge_stale(self):
        for key in [key for key, slot in self._items.items() if not self._live(slot)]:
            del self._items[key]

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None or not self._live(slot):
            if slot is not None:
                del self._items[key]
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        stat = slot["stat"]
        return {"n": int(stat["n"]), "top": list(stat["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        key = (kind, value)
        self._items[key] = {
            "kind": kind,
            "stat": {"n": int(stat["n"]), "top": list(stat["top"])},
            "version": getattr(self._index, "version", 0),
        }
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None or not self._live(slot):
            return None
        stat = slot["stat"]
        return {"n": int(stat["n"]), "top": list(stat["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        self._purge_stale()
        return [
            (slot["kind"], key[1], int(slot["stat"]["n"]), list(slot["stat"]["top"]))
            for key, slot in sorted(self._items.items())
        ]

    def dump(self, meter=None):
        entries = self.entries()
        rids = sorted({rid for _kind, _value, _n, top in entries for rid in top})
        rid_pos = {rid: pos for pos, rid in enumerate(rids)}
        kind_pos = {kind: pos for pos, kind in enumerate(FACETS)}

        out = bytearray(HEADER)
        out += _pack_rid_table(rids)
        out += _uvarint(len(entries))
        for kind, value, n, top in entries:
            out.append(kind_pos[kind])
            choices = VALUE_ENUMS[kind]
            if value in choices:
                out.append(0x80 | choices.index(value))
            else:
                out.append(0x7F)
                out += _pack_text(value)
            out += _uvarint(n)
            out += _uvarint(len(top))
            for rid in top:
                out += _uvarint(rid_pos[rid])
        return bytes(out)

    @classmethod
    def load(cls, data, index):
        if not data.startswith(HEADER):
            raise ValueError("bad cache header")
        pos = len(HEADER)
        table, pos = _read_rid_table(data, pos)
        entry_count, pos = _read_uvarint(data, pos)
        instance = cls(index)
        version = getattr(index, "version", 0)
        for _ in range(entry_count):
            kind = FACETS[data[pos]]
            pos += 1
            marker = data[pos]
            pos += 1
            if marker == 0x7F:
                length, pos = _read_uvarint(data, pos)
                value = data[pos:pos + length].decode("utf-8")
                pos += length
            else:
                value = VALUE_ENUMS[kind][marker & 0x7F]
            n, pos = _read_uvarint(data, pos)
            top_size, pos = _read_uvarint(data, pos)
            top = []
            for _ in range(top_size):
                rid_pos, pos = _read_uvarint(data, pos)
                top.append(table[rid_pos])
            instance._items[(kind, value)] = {
                "kind": kind,
                "stat": {"n": n, "top": top},
                "version": version,
            }
        return instance

"""Counted cells, one per family and value.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families:
    ('lane', 'role', 'waitb', 'seatb', 'pressb').
``BANDS``
    For each folded family the source field, the fold edges and the published
    codes.  The third folded family is folded over weight * seats.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.  A folded family
    goes through its published fold, so a key never depends on how the record
    was spelled.
``RANK_FIELD`` / ``RANK_SIGN``
    The published dispatch order: weight highest first, then the identifier.
``TOP``
    Number of leading identifiers a key keeps; equal to the largest accepted
    result size.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters: one ``index_ops`` unit per
    family and one ``version`` step per record.  A key keeps the ``TOP`` best
    ranked identifiers, best first.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    ``{"n": 0, "top": []}`` for a key that was never seen.  Returns a fresh
    mapping and a fresh list.
``Index.entries() -> int`` / ``Index.keys() -> [(kind, value), ...]``
    Number of stored keys and the sorted key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Deterministic compact encoding: keys in sorted order, counters and the
    ranked head only.  A loaded index answers exactly like the one it came from.
"""

from __future__ import annotations

from .ingest import FACETS, FACET_CODES, ID_FIELD, bump

KINDS = ('lane', 'role', 'waitb', 'seatb', 'pressb')
TOP = 6
HEADER = b"QDI1"

BANDS = {
    'waitb': ('wait', (8, 18, 32), ('w0', 'w1', 'w2', 'w3')),
    'seatb': ('seats', (2, 3, 4), ('s1', 's2', 's3', 's4')),
}
CMP_KIND = 'pressb'
CMP_MODE = 'mul'
CMP_FIELDS = ('weight', 'seats')
CMP_EDGES = (10, 20, 32)
CMP_CODES = ('p0', 'p1', 'p2', 'p3')

# Every family draws its values from one published, positionally encoded set.
LANE_VALUES = ('ranked', 'casual', 'event', 'vault', 'ember', 'tide')
ROLE_VALUES = ('vanguard', 'duelist', 'support', 'controller')
VALUE_ENUMS = {
    'lane': LANE_VALUES,
    'role': ROLE_VALUES,
    'waitb': FACET_CODES['waitb'],
    'seatb': FACET_CODES['seatb'],
    'pressb': FACET_CODES['pressb'],
}

RANK_FIELD = 'weight'
RANK_SIGN = -1


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        if CMP_MODE == "mul":
            value = int(record[CMP_FIELDS[0]]) * int(record[CMP_FIELDS[1]])
        else:
            value = int(record[CMP_FIELDS[0]]) + int(record[CMP_FIELDS[1]])
        return _band(value, CMP_EDGES, CMP_CODES)
    return record[kind]


def rank_of(record):
    """Published dispatch rank of one record, identifier included."""
    return (RANK_SIGN * int(record[RANK_FIELD]), record[ID_FIELD])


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
    """Compact identifier table.

    When every identifier shares one textual prefix and its tail is digits, the
    prefix is stored once and each tail is a bare varint of its numeric value
    (the tail width is reconstructed from the width byte, so zero padding
    round-trips).  Any mixed table falls back to one length-prefixed string per
    identifier, which keeps the encoding general.
    """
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


def _offer(head, record):
    """Keep the ``TOP`` best ranked identifiers, best first."""
    entry = rank_of(record)
    for _rank, known in head:
        if known == entry[1]:
            return
    if len(head) < TOP:
        head.append(entry)
        head.sort()
    elif entry < head[-1]:
        head[-1] = entry
        head.sort()


class Index:
    """Counters keyed by ``(family, value)``; full records are never retained."""

    def __init__(self):
        self._stats = {}
        self.version = 0

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record)
        self.version += 1

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": [rid for _rank, rid in cell[1]]}

    def dump(self, meter=None):
        """Deterministic compact encoding of every cell and its ranked head."""
        items = sorted(self._stats.items())
        heads = []
        for (_kind, _value), cell in items:
            heads.extend(rid for _rank, rid in cell[1])
        table = sorted(set(heads))
        table_pos = {rid: pos for pos, rid in enumerate(table)}

        out = bytearray(HEADER)
        out += _pack_rid_table(table)
        out += _uvarint(len(items))
        kind_pos = {kind: pos for pos, kind in enumerate(FACETS)}
        for (kind, value), cell in items:
            out.append(kind_pos[kind])
            choices = VALUE_ENUMS[kind]
            if value in choices:
                # High bit marks a one-byte published code position.
                out.append(0x80 | choices.index(value))
            else:
                # General fallback for arbitrary in-range spelled values.
                out.append(0x7F)
                out += _pack_text(value)
            out += _uvarint(int(cell[0]))
            top = [rid for _rank, rid in cell[1]]
            out += _uvarint(len(top))
            for rid in top:
                out += _uvarint(table_pos[rid])
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        pos = len(HEADER)
        table, pos = _read_rid_table(data, pos)
        cell_count, pos = _read_uvarint(data, pos)
        instance = cls()
        for _ in range(cell_count):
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
            head_size, pos = _read_uvarint(data, pos)
            top = []
            for _ in range(head_size):
                rid_pos, pos = _read_uvarint(data, pos)
                top.append((0, table[rid_pos]))
            instance._stats[(kind, value)] = [n, top]
        instance.version = 0
        return instance

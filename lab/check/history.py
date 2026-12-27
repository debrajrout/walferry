"""Reads the true change history from Postgres's own test_decoding plugin.

This is the referee: it is not written by us, nor by any tool under test.
A change is (op, key, row): op is "c", "u" or "d"; values are the text Postgres
printed, None for NULL, or UNCHANGED for a large value the update did not touch.
"""
import re
from typing import NamedTuple

UNCHANGED = "<unchanged>"


class Change(NamedTuple):
    op: str
    key: tuple
    row: dict | None


_HEAD = re.compile(r'table ((?:"(?:[^"]|"")*"|[^."]+)\.(?:"(?:[^"]|"")*"|[^:"]+)): (INSERT|UPDATE|DELETE|TRUNCATE):')
_COL = re.compile(r' ("(?:[^"]|"")*"|[^\s\["]+)\[')


def _ident(s):
    return s[1:-1].replace('""', '"') if s.startswith('"') else s


def _type_end(s, i):
    """Type names may hold brackets and quotes: integer[], "My Type"."""
    depth, quoted = 1, False
    while depth:
        ch = s[i]
        if ch == '"':
            quoted = not quoted
        elif not quoted:
            depth += (ch == "[") - (ch == "]")
        i += 1
    return i


def _columns(s, i=0):
    """Parses ` name[type]:value ...` from position i. Returns ({name: (type, value)}, next position)."""
    out = {}
    while m := _COL.match(s, i):
        end = _type_end(s, m.end())
        typ = s[m.end():end - 1]
        if s[end] != ":":
            raise ValueError(f"expected ':' at {end}: {s[max(0, end - 40):end + 10]!r}")
        i = end + 1
        if s[i] == "'" or s.startswith("B'", i):
            i += 1 + (s[i] == "B")
            start = i
            while True:
                i = s.index("'", i)
                if s.startswith("''", i):
                    i += 2
                    continue
                break
            value = s[start:i].replace("''", "'")
            i += 1
        else:
            stop = s.find(" ", i)
            stop = len(s) if stop < 0 else stop
            word = s[i:stop]
            value = None if word == "null" else UNCHANGED if word == "unchanged-toast-datum" else word
            i = stop
        out[_ident(m.group(1))] = (typ, value)
    return out, i


def parse(line, key_columns):
    """One test_decoding line -> (table, [Change], {column: type}), or None for BEGIN/COMMIT."""
    m = _HEAD.match(line)
    if not m:
        if line.startswith(("BEGIN", "COMMIT")):
            return None
        raise ValueError(f"cannot read: {line[:200]!r}")
    table = ".".join(_ident(p) for p in re.findall(r'"(?:[^"]|"")*"|[^."]+', m.group(1)))
    op, rest = m.group(2), line[m.end():]
    keys = key_columns[table]
    if op == "TRUNCATE":
        raise ValueError("TRUNCATE is not supported by the checker yet")
    old = None
    if rest.startswith(" old-key:"):
        old, i = _columns(rest, len(" old-key:"))
        if not rest.startswith(" new-tuple:", i):
            raise ValueError(f"no new-tuple: {rest[:200]!r}")
        rest = rest[i + len(" new-tuple:"):]
    cols, end = _columns(rest)
    if end != len(rest) or not cols:
        raise ValueError(f"unread text at {end}: {rest[end:end + 80]!r}")
    types = {k: t for k, (t, _) in cols.items()}
    row = {k: v for k, (_, v) in cols.items()}
    key = tuple(row[k] for k in keys)
    if op == "DELETE":
        return table, [Change("d", key, None)], types
    if op == "INSERT":
        return table, [Change("c", key, row)], types
    old_key = tuple(old[k][1] for k in keys) if old else key
    if old_key != key:  # a changed key is a delete of the old row and a create of the new one
        return table, [Change("d", old_key, None), Change("c", key, row)], types
    return table, [Change("u", key, row)], types

"""Brings Postgres text and Debezium JSON values to one common form, by Postgres type.

An unknown type is an error, never a silent pass.
"""
import base64, datetime as dt, json
from decimal import Decimal
from history import UNCHANGED

UNAVAILABLE = "__debezium_unavailable_value"
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
US = dt.timedelta(microseconds=1)


def _time(s):
    if s in ("infinity", "-infinity"):
        return s
    d = dt.datetime.fromisoformat(s)
    return (d.replace(tzinfo=d.tzinfo or dt.timezone.utc) - EPOCH) // US


def _number(s):
    d = Decimal(str(s))
    return str(d) if not d.is_finite() else str(d.normalize() + 0)


def _base(t):
    return t.split("(")[0].strip()


INT, NUM = {"smallint", "integer", "bigint"}, {"numeric"}
FLOAT = {"real", "double precision"}
TEXT = {"text", "character varying", "character", "uuid"}


def from_postgres(typ, v):
    if v is None or v is UNCHANGED:
        return v
    t = _base(typ)
    if t in INT:
        return int(v)
    if t in NUM:
        return _number(v)
    if t in FLOAT:
        return repr(float(v))
    if t in TEXT:
        return v
    if t == "boolean":
        return v == "true"
    if t in ("json", "jsonb"):
        return json.dumps(json.loads(v, parse_float=Decimal), sort_keys=True, default=str)
    if t == "bytea":
        return bytes.fromhex(v.removeprefix("\\x"))
    if t == "date":
        return (dt.date.fromisoformat(v) - dt.date(1970, 1, 1)).days
    if t.startswith("timestamp"):
        return _time(v)
    raise ValueError(f"the checker does not know type {typ!r}")


def from_debezium(typ, v):
    """Expects decimal.handling.mode=string and time.precision.mode=adaptive_time_microseconds."""
    if v is None:
        return None
    t = _base(typ)
    if v == UNAVAILABLE or (t == "bytea" and base64.b64decode(v) == UNAVAILABLE.encode()):
        return UNCHANGED
    if t in INT or t in TEXT or t == "boolean":
        return v
    if t in NUM:
        return _number(v)
    if t in FLOAT:  # Avro has real 4-byte numbers, and Postgres prints the shortest text for them
        return repr(float(v))
    if t in ("json", "jsonb"):
        return json.dumps(json.loads(v, parse_float=Decimal), sort_keys=True, default=str)
    if t == "bytea":
        return base64.b64decode(v)
    if t == "date":
        return v
    if t.startswith("timestamp"):
        return _time(v) if isinstance(v, str) else v
    raise ValueError(f"the checker does not know type {typ!r}")

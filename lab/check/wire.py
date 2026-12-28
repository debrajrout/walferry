"""Reads Kafka messages, JSON or Avro. An Avro message starts with a zero and the number of its schema."""
import io, json, os, urllib.request

REGISTRY_PORT = 28181 + int(os.environ.get("LAB", 0))
SCHEMAS = {}


def registry(path, body=None, method=None):
    req = urllib.request.Request(f"http://127.0.0.1:{REGISTRY_PORT}{path}", json.dumps(body).encode() if body else None,
                                 {"Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.load(r)


def plain(schema):
    """Without the logical types, so that a reader gives the numbers and bytes as they were sent."""
    if isinstance(schema, dict):
        return {k: plain(v) for k, v in schema.items() if k not in ("logicalType", "precision", "scale")}
    return [plain(s) for s in schema] if isinstance(schema, list) else schema


def decode(data):
    """Returns the value, and the number of its schema if it has one."""
    if not data:
        return None, None
    if data[0] != 0:
        return json.loads(data), None
    import fastavro
    number = int.from_bytes(data[1:5], "big")
    if number not in SCHEMAS:
        raw = json.loads(registry(f"/schemas/ids/{number}")["schema"])
        SCHEMAS[number] = raw, fastavro.parse_schema(plain(raw))
    stream = io.BytesIO(data[5:])
    value = fastavro.schemaless_reader(stream, SCHEMAS[number][1])
    if stream.read():
        raise ValueError("bytes left over after an Avro value")
    return value, number

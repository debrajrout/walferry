#!/usr/bin/env python3
"""walferry and Debezium read the same changes; every message must be the same.

    same.py            JSON (LAB=7)
    same.py --avro     Avro with a schema registry (LAB=8); the schemas must be the same too
    same.py --theirs   only print what Debezium sends, for the tables named after it

Known differences on purpose are listed in DIFFERENT, with the reason."""
import json, os, sys, time
from concurrent.futures import ThreadPoolExecutor

AVRO, THEIRS = "--avro" in sys.argv, "--theirs" in sys.argv
os.environ.setdefault("LAB", "8" if AVRO else "7")
import crash, edge
from confluent_kafka import Consumer, KafkaError, TopicPartition
from crash import BROKER, HERE, KAFKA_PORT, PROJECT, TOOL_PORT, api, sh, wait
from edge import Tool, sql
from wire import REGISTRY_PORT, SCHEMAS, decode, registry

TYPES = {
    "i2": ("smallint", ["-32768", "7"]), "i4": ("int", ["-1", "2147483647"]), "i8": ("bigint", ["9223372036854775807", "0"]),
    "n": ("numeric", ["1.10", "100", "1200.50", "0.00", "123456789012345678901234567890.123456789", "-0.0"]), "n2": ("numeric(12,2)", ["1.1", "-99999.99", "0"]),
    "n0": ("numeric(5,0)", ["12", "-3"]), "nneg": ("numeric(3,-2)", ["12300", "-100", "0"]), "nsm": ("numeric(2,5)", ["0.00012"]), "f4": ("real", ["1.1", "1e30", "'NaN'", "-0.0"]), "f8": ("float8", ["0.1", "1e300", "5e-324", "'Infinity'", "100", "12345678"]),
    "b": ("bool", ["true", "false"]), "money": ("money", ["12.34", "-1234567.89"]),
    "t": ("text", ["'héllo \"q\" \\ \t \u2028 🎉'", "''", "E'\\x01\\x1f\\x7f'"]), "vc": ("varchar(9)", ["'a'"]), "ch": ("char(5)", ["'ab'"]), "nm": ("name", ["'nm'"]),
    "ci": ("citext", ["'MiXed'"]), "u": ("uuid", ["'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"]), "x": ("xml", ["'<a b=\"1\">x</a>'"]),
    "j": ("json", ["'{\"b\" : 1,  \"a\":[1.0, null]}'", "'3'"]), "jb": ("jsonb", ["'{\"b\" : 1,  \"a\":[1.0, null]}'"]), "h": ("hstore", ["'a=>1, b=>NULL, \"q\\\"k\"=>\"v,w\"'", "''"]),
    "by": ("bytea", ["'\\xdeadbeef00'", "''"]), "b1": ("bit(1)", ["B'1'", "B'0'"]), "b5": ("bit(5)", ["B'10110'"]), "bv": ("varbit(20)", ["B'1011000111'", "B'1'"]),
    "d": ("date", ["'2026-12-28'", "'1969-12-31'", "'0044-03-15 BC'", "'infinity'", "'-infinity'"]),
    "tm": ("time", ["'12:34:56.123456'", "'24:00:00'", "'00:00'"]), "tm3": ("time(3)", ["'12:34:56.123456'"]), "tz": ("timetz", ["'12:34:56.123456+05:30'", "'01:00-03'", "'23:59:59+00'"]),
    "ts": ("timestamp", ["'2026-12-28 01:02:03.456789'", "'1969-12-31 23:59:59.999999'", "'infinity'", "'-infinity'", "'0044-03-15 01:02:03 BC'"]), "ts3i": ("timestamp(3)", ["'infinity'", "'-infinity'"]),
    "tz3": ("timestamptz(3)", ["'2026-12-28 01:02:03.456789Z'", "'2026-12-28 01:02:03Z'", "'2026-12-28 01:02:03.5Z'"]), "tz0": ("timestamptz(0)", ["'2026-12-28 01:02:03.456789Z'"]),
    "mr": ("int4multirange", ["'{[1,3)}'"]), "pl": ("polygon", ["'((0,0),(1,1),(1,0))'"]), "ci2": ("circle", ["'<(1,2),3>'"]), "lsn": ("pg_lsn", ["'0/10'"]),
    "apt": ("point[]", ["'{\"(1,2)\"}'"]), "aby": ("bytea[]", ["ARRAY['\\x01'::bytea]"]), "aivl": ("interval[]", ["'{1 day}'"]), "atm": ("time[]", ["'{01:02:03}'"]), "amoney": ("money[]", ["'{1.5}'"]), "ann": ("numeric[]", ["'{1.50,NaN}'"]),
    "ts3": ("timestamp(3)", ["'2026-12-28 01:02:03.456789'"]), "ts0": ("timestamp(0)", ["'2026-12-28 01:02:03.9'"]),
    "tsz": ("timestamptz", ["'2026-12-28 01:02:03.456789+05:30'", "'2026-12-28 00:00:00Z'", "'2026-12-28 01:02:03.5Z'", "'infinity'", "'-infinity'"]),
    "iv": ("interval", ["'1 year 2 months 3 days 4:05:06.789'", "'-1 day 2 hours'", "'0'"]),
    "ip": ("inet", ["'10.0.0.1/8'", "'::1'"]), "cd": ("cidr", ["'10.0.0.0/8'"]), "ma": ("macaddr", ["'08:00:2b:01:02:03'"]), "m8": ("macaddr8", ["'08:00:2b:01:02:03:04:05'"]),
    "e": ("mood", ["'so \"so\"'"]), "dm": ("price", ["5.5"]), "o": ("oid", ["4000000000"]), "lt": ("ltree", ["'a.b.c'"]),
    "i4r": ("int4range", ["'[1,5)'", "'empty'"]), "i8r": ("int8range", ["'(,5)'"]), "nr": ("numrange", ["'[1.5,2.5]'"]), "dr": ("daterange", ["'[2026-01-01,2026-02-01)'"]),
    "tr": ("tsrange", ["'[2026-01-01 00:00,2026-02-01 00:00)'"]), "tzr": ("tstzrange", ["'[2026-01-01 00:00Z,2026-02-01 00:00Z)'"]),
    "ai": ("int[]", ["'{1,NULL,3}'", "'{}'"]), "aa": ("int[]", ["'{{1,2},{3,4}}'"]), "at": ("text[]", ["ARRAY['a,b', 'q\"q', NULL, 'NULL', '', '\\']"]), "an": ("numeric(9,2)[]", ["'{1.5,2}'"]), "ab": ("bool[]", ["'{t,f}'"]),
    "af": ("float8[]", ["'{1.5,2}'"]), "ad": ("date[]", ["'{2026-01-01}'"]), "ats": ("timestamp[]", ["'{\"2026-01-01 01:02:03.456789\"}'"]), "atz": ("timestamptz[]", ["'{\"2026-01-01 01:02:03.4Z\"}'"]),
    "aj": ("jsonb[]", ["ARRAY['{\"a\": 1}'::jsonb]"]), "au": ("uuid[]", ["'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'"]), "ae": ("mood[]", ["'{\"so \\\"so\\\"\",ok}'"]), "avc": ("varchar(5)[]", ["'{a,b}'"]),
    "pt": ("point", ["'(1.5,2)'"]), "bx": ("box", ["'(1,2),(3,4)'"]), "tv": ("tsvector", ["'a:1 b:2'"]), "comp": ("pair", ["'(1,x)'"]),
}
# Values that Postgres stores apart from the row, and does not send again when an update leaves them alone.
BIG = {
    "t": ("text", "repeat('a', 9000)"), "by": ("bytea", "decode(repeat('ab', 9000), 'hex')"), "n": ("numeric", "repeat('7', 20000)::numeric"),
    "nl": ("numeric(1000,2)", "repeat('7', 990)::numeric"),
    "j": ("json", "to_json(repeat('a', 9000))"), "jb": ("jsonb", "to_jsonb(repeat('a', 9000))"), "h": ("hstore", "hstore('a', repeat('b', 9000))"), "x": ("xml", "repeat('a', 9000)::xml"),
    "at": ("text[]", "array[repeat('c', 9000)]"), "ai": ("int[]", "array(select generate_series(1, 3000))"), "ai8": ("bigint[]", "array(select generate_series(1, 3000))"),
    "af": ("float8[]", "array(select generate_series(1, 3000))"), "ab": ("bool[]", "array_fill(true, array[9000])"), "ad": ("date[]", "array_fill('2026-01-01'::date, array[9000])"),
    "ats": ("timestamp[]", "array_fill('2026-01-01'::timestamp, array[9000])"), "atz": ("timestamptz[]", "array_fill('2026-01-01'::timestamptz, array[9000])"),
    "au": ("uuid[]", "array_fill('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid, array[900])"), "an": ("numeric(9,2)[]", "array_fill(1.5, array[3000])"), "aby": ("bytea[]", "array_fill('\\x01'::bytea, array[3000])"),
    "bv": ("varbit", "repeat('1', 90000)::varbit"), "pl": ("polygon", "polygon(500, circle '((0,0),1)')"),
}
OTHER = """create extension citext; create extension hstore; create extension ltree; create type mood as enum ('so "so"', 'ok');
create domain price as numeric(8,3); create type pair as (a int, b text); create publication p for all tables;
create table ops (id int primary key, v text); create table twokeys (a text, z int, v int, primary key (z, a));
create table fullid (id int primary key, v text, big text); alter table fullid replica identity full, alter big set storage external;
create table strict (id int primary key, v int not null, d text not null default 'q', e text default 'r');
create table nokey (a int, b text);
create table twice (id int primary key, a numeric, b numeric, p point, c circle, q point, l polygon, x box, n numeric[], d numeric(5,1), e numeric(5,1));
create table "we ird-T" ("Id x" int primary key, "é" text, "1a" text, "a.b" int); create table "9 dots.x" (id int primary key);
"""
COUNTS = {"ops": 8, "twokeys": 7, "fullid": 7, "strict": 2, "nokey": 1, "twice": 1, "we ird-T": 2, "9 dots.x": 1}
SETUP = OTHER + "".join(f"create table v_{n} (id int primary key, v {t});" for n, (t, _) in TYPES.items()) + "".join(
    f"create table big_{n} (id int primary key, v {t}, n int); alter table big_{n} alter v set storage external;" for n, (t, _) in BIG.items())
COUNTS |= {f"v_{n}": len(v) + 1 for n, (_, v) in TYPES.items()} | {f"big_{n}": 2 for n in BIG}
WORK = "\n".join(f"insert into v_{n} values ({i}, {v});" for n, (_, values) in TYPES.items() for i, v in enumerate(["null", *values])) + "".join(
    f"insert into big_{n} values (1, {v}, 1); update big_{n} set n = 2;" for n, (_, v) in BIG.items()) + """
insert into ops values (1, 'a'), (2, 'b'); update ops set v = 'c' where id = 1; update ops set id = 3 where id = 2; delete from ops where id = 1;
insert into twokeys values ('x', 1, 1); update twokeys set v = 2; update twokeys set a = 'y'; delete from twokeys;
insert into strict values (1, 5); update strict set e = null; insert into nokey values (1, 'a');
insert into twice values (1, 1.5, 2, '(1,2)', '<(1,2),3>', '(3,4)', '((0,0),(1,1))', '(1,2),(3,4)', '{1.5}', 1.5, 2);
insert into "we ird-T" values (1, 'a', 'b', 2); update "we ird-T" set "1a" = null; insert into "9 dots.x" values (1);
insert into fullid values (1, 'a', repeat('b', 9000)); update fullid set v = 'c'; update fullid set id = 2; delete from fullid;"""

# Each option set: Debezium's names, and ours.
FLAT = {"transforms": "u", "transforms.u.type": "io.debezium.transforms.ExtractNewRecordState", "transforms.u.add.fields": "op,ts_ms",
        "transforms.u.delete.tombstone.handling.mode": "rewrite"}
OPTIONS = {
    "a": ({"decimal.handling.mode": "string", "binary.handling.mode": "base64", "time.precision.mode": "connect", "interval.handling.mode": "string"},
          'types = { decimals = "string", binary = "base64", times = "connect", intervals = "string" }'),
    "b": ({"decimal.handling.mode": "precise", "hstore.handling.mode": "json"} | ({"binary.handling.mode": "bytes"} if AVRO else {}), 'types = { decimals = "precise" }'),
    "c": ({"decimal.handling.mode": "double", "binary.handling.mode": "hex", "time.precision.mode": "adaptive_time_microseconds"},
          'types = { decimals = "double", binary = "hex", times = "adaptive_time_microseconds" }'),
    "d": ({"decimal.handling.mode": "string", "binary.handling.mode": "hex"} | FLAT, 'format = "flat"\ntypes = { binary = "hex" }'),
}
# For Avro, null is also our only choice where no placeholder fits the type; we count and log it.
ERASED = "Debezium sends null for this large unchanged value, as if it was erased"
DIFFERENT = {
    "v_nm": "Debezium sends null for `name`", "v_ann": "Debezium loses an array that holds NaN", "v_aa": "Debezium sends null for arrays inside arrays",
    "v_nneg": "Debezium adds 2046 wrong decimals to a numeric with a negative scale", "strict": "Debezium sends the column's default for a null",
    **{f"v_{n}": "Debezium leaves the column out" for n in ("mr", "lsn", "apt", "aivl", "amoney", "comp")},
    **{f"big_{n}": ERASED for n in ("by", "ad", "atz", "an", "aby", "bv", *(() if AVRO else ("af", "ab", "ats", "pl", "n")))},
    **({"9 dots.x": "Debezium cannot send a table whose name starts with a digit"} if AVRO else {})}


def read(topic):
    c = Consumer({"bootstrap.servers": BROKER, "group.id": "same", "log_level": 0, "enable.partition.eof": True, "isolation.level": "read_committed"})
    if topic not in c.list_topics(timeout=15).topics:
        c.close()
        return []
    c.assign([TopicPartition(topic, 0, 0)])
    out = []
    while True:
        m = c.poll(20)
        if m is None or m.error():
            code = m and m.error().code()
            c.close()
            if code == KafkaError._PARTITION_EOF:
                return out
            raise RuntimeError(f"reading {topic}: {m and m.error()}")
        out.append((*decode(m.key()), *decode(m.value())))


def connector(name, options):
    if AVRO:
        for side in ("key", "value"):
            options |= {f"{side}.converter": "io.confluent.connect.avro.AvroConverter", f"{side}.converter.schema.registry.url": "http://registry:8081"}
        options |= {"schema.name.adjustment.mode": "avro", "field.name.adjustment.mode": "avro"}
    api("/connectors", {"name": name, "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.hostname": "postgres", "database.port": "5432",
        "database.user": "postgres", "database.password": "lab", "database.dbname": "same", "plugin.name": "pgoutput", "slot.name": f"dbz_{name}",
        "publication.name": "p", "publication.autocreate.mode": "disabled", "topic.prefix": f"dbz_{name}", "snapshot.mode": "no_data",
        # Count what the converter refuses as missing, instead of stopping at the first.
        "errors.tolerance": "all", **options}})


def topic(tool, name, table):
    return "".join(c if c.isascii() and (c.isalnum() or c in "._-") else "_" for c in f"{tool}_{name}.public.{table}")


def text(x):
    return json.dumps(x, default=lambda b: b.hex() if isinstance(b, bytes) else str(b))


def ours_like(schema, key):
    """Debezium's schema with our two differences: only the key's columns can never be null, and no
    defaults from Postgres. Also our own name and the server's."""
    s = json.loads(json.dumps(schema).replace("dbz_", "wal_"))
    rows = [f["type"][1] for f in s["fields"] if f["name"] == "before"] or [s]
    for row in rows if key is not None else []:
        for f in row["fields"]:
            if f["name"] in key or f["name"].startswith("__"):
                continue
            kinds = [t for t in (f["type"] if isinstance(f["type"], list) else [f["type"]]) if t != "null"]
            for t in kinds:
                if isinstance(t, dict):
                    t.pop("connect.default", None)
            f["type"], f["default"] = ["null", *(t["type"] if isinstance(t, dict) and t.keys() == {"type"} else t for t in kinds)], None
    return s


def main():
    os.environ["DEBEZIUM_VERSION"] = "3.8.0.Final"
    dc = lambda *args: sh("docker", "compose", "-p", PROJECT, "--progress", "quiet", "-f", str(HERE / "compose.yaml"), *args,
                          env={"KAFKA_PORT": str(KAFKA_PORT), "TOOL_PORT": str(TOOL_PORT), "REGISTRY_PORT": str(REGISTRY_PORT)})
    names = [f"{PROJECT}-same-{n}" for n in range(len(OPTIONS))]
    clean = lambda: (sh("docker", "rm", "-f", *names, check=False), dc("down", "-v", "--remove-orphans"))
    clean()
    try:
        dc("up", "-d", "--wait", "postgres", "kafka")
        dc("up", "-d", "--build", "debezium", *(["registry"] if AVRO else []))
        edge.database("same", SETUP)
        wait("Debezium", lambda: api("/connectors") == [], 90, 0.5)
        if AVRO:
            wait("the registry", lambda: registry("/subjects") == [], 90, 0.5)
        for port, (name, (theirs, ours)) in enumerate(OPTIONS.items()):
            connector(name, dict(theirs))
            if not THEIRS:
                tool = Tool("same", port, extra=("encoding = \"avro\"\n" if AVRO else "") + ours, backfill="never")
                tool.config = tool.config.replace('name = "same"', f'name = "same_{name}"').replace('slot = "same"', f'slot = "wal_{name}"').replace(
                    'topic_prefix = "same"', f'topic_prefix = "wal_{name}"')
                if AVRO:
                    tool.config = tool.config.replace("[[pipeline]]", '[schema_registry]\nurl = "http://registry:8081"\n[[pipeline]]')
                tool.start()
        tools = ("dbz",) if THEIRS else ("wal", "dbz")
        wait("the slots", lambda: sql("same", "select count(*) from pg_replication_slots where active") == str(len(tools) * len(OPTIONS)), 60, 0.5)
        sql("same", WORK)
        # The last table written; when it is there, everything before it had its chance.
        for name in OPTIONS:
            for tool in tools:
                wait(f"{tool} {name}", lambda: len(read(topic(tool, name, "fullid"))) >= (7 if name != "d" else 5), 90, 0.5)
        time.sleep(1)
        every = [(tool, name, table) for tool in tools for name in OPTIONS for table in COUNTS]
        with ThreadPoolExecutor(12) as pool:
            got = dict(zip(every, pool.map(lambda e: read(topic(*e)), every)))
        if THEIRS:
            wanted = [a for a in sys.argv[1:] if not a.startswith("--")]
            for (_, name, table), messages in got.items():
                if table in wanted or any(w.endswith("*") and table.startswith(w[:-1]) for w in wanted):
                    print(name, table, f"{len(messages)} of {COUNTS[table]}")
                    for key, _, value, number in messages:
                        print("    ", text(key), text(value and value.get("after", value))[:230], "| before", text(value and value.get("before"))[:80])
                    if AVRO and messages:
                        print("    ", json.dumps(SCHEMAS[messages[0][3]][0])[:int(os.environ.get("SHOW", "700"))])
            return 0
        differences, same = {}, 0
        differ = lambda what, *details: differences.setdefault(what, []).append(details)
        for name in OPTIONS:
            for table, count in COUNTS.items():
                ours, theirs = got["wal", name, table], got["dbz", name, table]
                if name == "d":  # no tombstones
                    count -= {"ops": 2, "twokeys": 2, "fullid": 2}.get(table, 0)
                if len(ours) != count:
                    differ(table, name, f"walferry sent {len(ours)} of {count}")
                if len(ours) != len(theirs):
                    differ(table, name, "count", len(ours), len(theirs))
                for (k1, ks1, v1, vs1), (k2, ks2, v2, vs2) in zip(ours, theirs):
                    same += 1
                    if AVRO:
                        for side, one, two in (("key", ks1, ks2), ("value", vs1, vs2)):
                            if (one is None) != (two is None) or one and SCHEMAS[one][0] != ours_like(SCHEMAS[two][0], (k2 or {}) if side == "value" else None):
                                differ(table, name, f"{side} schema", one and json.dumps(SCHEMAS[one][0]), two and json.dumps(SCHEMAS[two][0]))
                    if text(k1) != text(k2):
                        differ(table, name, "key", k1, k2)
                    if (v1 is None) != (v2 is None):
                        differ(table, name, "tombstone", v1, v2)
                    if not v1 or not v2:
                        continue
                    if list(v1) != list(v2):
                        differ(table, name, "fields", list(v1), list(v2))
                    if name == "d":
                        v1.pop("__ts_ms"), v2.pop("__ts_ms")
                        if text(v1) != text(v2):
                            differ(table, name, "row", v1, v2)
                        continue
                    s1, s2 = dict(v1["source"]), dict(v2["source"])
                    for s in (s1, s2):
                        s.pop("version"), s.pop("name"), s.pop("sequence")
                    if text(s1) != text(s2) or list(v1["source"]) != list(v2["source"]):
                        differ("source", name, table, v1["source"], v2["source"])
                    for part in ("op", "before", "after"):
                        if text(v1[part]) != text(v2[part]):
                            differ(table, name, part, v1[part], v2[part])
        sql("same", "insert into v_n values (90, 'NaN'), (91, 'Infinity'); insert into v_n2 values (90, 'NaN');")
        time.sleep(4)
        for name in OPTIONS:
            for table in ("v_n", "v_n2"):
                ours, theirs = ([(k["id"], v.get("after", v)["v"]) for k, _, v, _ in read(topic(t, name, table)) if k["id"] >= 90] for t in ("wal", "dbz"))
                if text(ours) != text(theirs):
                    task = api(f"/connectors/{name}/status")["tasks"][0]
                    differ(table, name, "special", ours, theirs, task["state"], str(task.get("trace"))[-300:])
        print(same, "messages compared")
        for table, why in DIFFERENT.items():
            print("known:", table, "-", why, "" if differences.pop(table, None) else "(NO LONGER DIFFERENT)")
        for table, d in differences.items():
            print(f"{table} ({TYPES.get(table[2:], ['-'])[0]}): {len(d)}")
            for x in d[:int(os.environ.get('SHOW', '3'))]:
                print("    ", *(str(y)[:int(os.environ.get('WIDTH', '330'))] for y in x), sep=" | ")
        return 1 if differences else 0
    except TimeoutError as e:
        print(e)
        for name in OPTIONS:
            print(name, str(api(f"/connectors/{name}/status")["tasks"])[:1500])
            print(sh("docker", "logs", "--tail", "4", f"{PROJECT}-same-{list(OPTIONS).index(name)}", check=False)[-1500:])
        return 1
    finally:
        clean()


if __name__ == "__main__":
    sys.exit(main())

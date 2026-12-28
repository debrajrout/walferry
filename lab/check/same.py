#!/usr/bin/env python3
"""walferry and Debezium read the same changes; every message must be the same. LAB=7 same.py

Known differences on purpose are listed in DIFFERENT, with the reason."""
import json, os, sys, time
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("LAB", "7")
import crash, edge
from crash import HERE, KAFKA_PORT, PROJECT, TOOL_PORT, api, sh, wait
from edge import Tool, arrives, read, sql

TYPES = {
    "i2": ("smallint", ["-32768", "7"]), "i4": ("int", ["-1", "2147483647"]), "i8": ("bigint", ["9223372036854775807", "0"]),
    "n": ("numeric", ["1.10", "100", "1200.50", "0.00", "123456789012345678901234567890.123456789", "-0.0"]), "n2": ("numeric(12,2)", ["1.1", "-99999.99", "0"]),
    "n0": ("numeric(5,0)", ["12", "-3"]), "f4": ("real", ["1.1", "1e30", "'NaN'", "-0.0"]), "f8": ("float8", ["0.1", "1e300", "5e-324", "'Infinity'", "100", "12345678"]),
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
    "ai": ("int[]", ["'{1,NULL,3}'", "'{}'"]), "at": ("text[]", ["ARRAY['a,b', 'q\"q', NULL, 'NULL', '', '\\']"]), "an": ("numeric(9,2)[]", ["'{1.5,2}'"]), "ab": ("bool[]", ["'{t,f}'"]),
    "af": ("float8[]", ["'{1.5,2}'"]), "ad": ("date[]", ["'{2026-01-01}'"]), "ats": ("timestamp[]", ["'{\"2026-01-01 01:02:03.456789\"}'"]), "atz": ("timestamptz[]", ["'{\"2026-01-01 01:02:03.4Z\"}'"]),
    "aj": ("jsonb[]", ["ARRAY['{\"a\": 1}'::jsonb]"]), "au": ("uuid[]", ["'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'"]), "ae": ("mood[]", ["'{\"so \\\"so\\\"\",ok}'"]), "avc": ("varchar(5)[]", ["'{a,b}'"]),
    "pt": ("point", ["'(1.5,2)'"]), "bx": ("box", ["'(1,2),(3,4)'"]), "tv": ("tsvector", ["'a:1 b:2'"]), "comp": ("pair", ["'(1,x)'"]),
}
SETUP = """create extension citext; create extension hstore; create extension ltree; create type mood as enum ('so "so"', 'ok');
create domain price as numeric(8,3); create type pair as (a int, b text); create publication p for all tables;
create table toast (id int primary key, a text, b bytea, c text[], n int); alter table toast alter a set storage external, alter b set storage external, alter c set storage external;
create table ops (id int primary key, v text); create table twokeys (a text, z int, v int, primary key (z, a));
create table fullid (id int primary key, v text, big text); alter table fullid replica identity full, alter big set storage external;
"""
# Each option set: Debezium's names, and ours.
OPTIONS = {
    "a": ({"decimal.handling.mode": "string", "binary.handling.mode": "base64", "time.precision.mode": "connect", "interval.handling.mode": "string"},
          'types = { decimals = "string", times = "connect", intervals = "string" }'),
    "b": ({"decimal.handling.mode": "precise", "hstore.handling.mode": "json"}, 'types = { decimals = "precise" }'),
    "c": ({"decimal.handling.mode": "double", "binary.handling.mode": "hex", "time.precision.mode": "adaptive_time_microseconds"},
          'types = { decimals = "double", binary = "hex", times = "adaptive_time_microseconds" }'),
}
# Values that make a Debezium task fail or that JSON cannot carry are tried one table at a time, so one does not hide the others.
DIFFERENT = {
    "v_nm": "Debezium sends null for `name`", "toast": "Debezium sends null for unchanged bytes in base64 mode", "v_ann": "Debezium loses an array that holds NaN",
    **{f"v_{n}": "Debezium leaves the column out" for n in ("mr", "lsn", "apt", "aivl", "amoney", "comp")}}


def connector(name, options):
    api("/connectors", {"name": name, "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.hostname": "postgres", "database.port": "5432",
        "database.user": "postgres", "database.password": "lab", "database.dbname": "same", "plugin.name": "pgoutput", "slot.name": f"dbz_{name}",
        "publication.name": "p", "publication.autocreate.mode": "disabled", "topic.prefix": f"dbz_{name}", "snapshot.mode": "no_data", **options}})


def main():
    os.environ["DEBEZIUM_VERSION"] = "3.8.0.Final"
    dc = lambda *args: sh("docker", "compose", "-p", PROJECT, "--progress", "quiet", "-f", str(HERE / "compose.yaml"), *args,
                          env={"KAFKA_PORT": str(KAFKA_PORT), "TOOL_PORT": str(TOOL_PORT)})
    clean = lambda: ([sh("docker", "rm", "-f", f"{PROJECT}-same-{n}", check=False) for n in range(3)], dc("down", "-v", "--remove-orphans"))
    clean()
    try:
        dc("up", "-d", "--wait", "postgres", "kafka")
        dc("up", "-d", "debezium")
        tables = "".join(f"create table v_{n} (id int primary key, v {t});" for n, (t, _) in TYPES.items())
        edge.database("same", SETUP + tables)
        wait("Debezium", lambda: api("/connectors") == [], 90, 0.5)
        tools = {}
        for port, (name, (theirs, ours)) in enumerate(OPTIONS.items()):
            connector(name, theirs)
            tool = Tool("same", port, extra=ours, backfill="never")
            tool.config = tool.config.replace('name = "same"', f'name = "same_{name}"').replace('slot = "same"', f'slot = "wal_{name}"').replace(
                'topic_prefix = "same"', f'topic_prefix = "wal_{name}"')
            tools[name] = tool.start()
        wait("the slots", lambda: sql("same", "select count(*) from pg_replication_slots where active") == "6", 60, 0.5)
        work = []
        for n, (_, values) in TYPES.items():
            work += [f"insert into v_{n} values ({i}, {v});" for i, v in enumerate(["null", *values])]
        sql("same", "\n".join(work) + """
            insert into ops values (1, 'a'), (2, 'b'); update ops set v = 'c' where id = 1; update ops set id = 3 where id = 2; delete from ops where id = 1;
            insert into twokeys values ('x', 1, 1); update twokeys set v = 2; update twokeys set a = 'y'; delete from twokeys;
            insert into toast values (1, repeat('a', 9000), decode(repeat('ab', 9000), 'hex'), array[repeat('c', 9000)], 1); update toast set n = 2;
            insert into fullid values (1, 'a', repeat('b', 9000)); update fullid set v = 'c'; update fullid set id = 2; delete from fullid;""")
        differences, same = {}, 0
        # The last table written; when it is there, everything before it had its chance.
        for name in OPTIONS:
            for tool in ("wal", "dbz"):
                arrives(f"{tool}_{name}.public.fullid", 7, 60)
        time.sleep(1)

        def fetch(topic):
            try:
                return topic, read(topic)
            except RuntimeError:  # it does not exist
                return topic, []
        every = [f"v_{n}" for n in TYPES] + ["ops", "twokeys", "toast", "fullid"]
        with ThreadPoolExecutor(16) as pool:
            got = dict(pool.map(fetch, [f"{tool}_{name}.public.{t}" for tool in ("wal", "dbz") for name in OPTIONS for t in every]))
        for name in OPTIONS:
            tables = {f"v_{n}": len(v) + 1 for n, (_, v) in TYPES.items()} | {"ops": 8, "twokeys": 7, "toast": 2, "fullid": 7}
            for table, count in tables.items():
                ours, theirs = got[f"wal_{name}.public.{table}"], got[f"dbz_{name}.public.{table}"]
                if len(ours) != count:
                    differences.setdefault(table, []).append((name, f"walferry sent {len(ours)} of {count}"))
                if len(ours) != len(theirs):
                    differences.setdefault(table, []).append((name, "count", len(ours), len(theirs)))
                for (k1, v1), (k2, v2) in zip(ours, theirs):
                    same += 1
                    if json.dumps(k1) != json.dumps(k2):
                        differences.setdefault(table, []).append((name, "key", k1, k2))
                    if (v1 is None) != (v2 is None):
                        differences.setdefault(table, []).append((name, "tombstone", v1, v2))
                    if not v1 or not v2:
                        continue
                    if list(v1) != list(v2):
                        differences.setdefault("envelope", []).append((name, "fields", list(v1), list(v2)))
                    s1, s2 = dict(v1["source"]), dict(v2["source"])
                    for s in (s1, s2):
                        s.pop("version"), s.pop("name"), s.pop("sequence")
                    if s1 != s2:
                        differences.setdefault("source", []).append((name, table, sorted(s1.items() ^ s2.items(), key=str) if s1.keys() == s2.keys() else (sorted(s1.keys() - s2.keys()), {k: s2[k] for k in s2.keys() - s1.keys()}, list(v2['source']))))
                    elif list(v1["source"]) != list(v2["source"]):
                        differences.setdefault("order of source fields", []).append((list(v1["source"]), list(v2["source"])))
                    for part in ("op", "before", "after"):
                        if json.dumps(v1[part]) != json.dumps(v2[part]):
                            differences.setdefault(table, []).append((name, part, v1[part], v2[part]))
        sql("same", "insert into v_n values (90, 'NaN'), (91, 'Infinity'); insert into v_n2 values (90, 'NaN');")
        time.sleep(4)
        for name in OPTIONS:
            for table in ("v_n", "v_n2"):
                ours, theirs = ([(k["id"], v["after"]["v"]) for k, v in read(f"{t}_{name}.public.{table}") if k["id"] >= 90] for t in ("wal", "dbz"))
                if ours != theirs:
                    task = api(f"/connectors/{name}/status")["tasks"][0]
                    differences.setdefault(table, []).append((name, "special", ours, theirs, task["state"], str(task.get("trace"))[-300:]))
        print(same, "messages compared")
        for table, why in DIFFERENT.items():
            print("known:", table, "-", why, "" if differences.pop(table, None) else "(NO LONGER DIFFERENT)")
        for table, d in differences.items():
            print(f"{table} ({TYPES.get(table[2:], ['-'])[0]}): {len(d)}")
            for x in d[:int(os.environ.get('SHOW', '3'))]:
                print("    ", *(str(y)[:330] for y in x), sep=" | ")
        return 1 if differences else 0
    finally:
        clean()


if __name__ == "__main__":
    sys.exit(main())

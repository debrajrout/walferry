#!/usr/bin/env python3
"""Odd situations, one stack, one after the other. Usage: LAB=5 edge.py [name ...]"""
import json, os, pathlib, subprocess, sys, time, urllib.error, urllib.request

os.environ.setdefault("LAB", "5")
import crash, wire
from confluent_kafka import Consumer, KafkaError, TopicPartition
from crash import BROKER, HERE, KAFKA_PORT, LAB, PROJECT, TOOL_PORT, psql, sh, wait

IMAGE = os.environ.get("WALFERRY_IMAGE", "walferry:dev")
TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


class Tool:
    """One walferry container, for one pipeline with its own database."""

    def __init__(self, name, port=0, db=None, extra="", tables=(), backfill="initial", memory="256m", tls='tls = "disable"', files=(), top=""):
        self.db, self.name, self.port = db or name, f"{PROJECT}-{name}-{port}", 28200 + LAB * 10 + port
        self.config = f"""
[http]
listen = "0.0.0.0:8083"
[kafka]
brokers = "kafka:9092"
{top}
[[pipeline]]
name = "{self.db}"
slot = "{self.db}"
publication = "p"
topic_prefix = "{self.db}"
backfill = "{backfill}"
tables = {json.dumps(list(tables))}
postgres = {{ host = "postgres", database = "{self.db}", user = "postgres", password = "lab", {tls} }}
{extra}
"""
        self.memory, self.files = memory, files

    def start(self, wait_for="running"):
        sh("docker", "rm", "-f", self.name, check=False)
        file = HERE / "run" / f"{self.name}.toml"
        file.parent.mkdir(exist_ok=True)
        file.write_text(self.config)
        sh("docker", "run", "-d", "--name", self.name, "--network", f"{PROJECT}_default", "--memory", self.memory, "-p",
           f"127.0.0.1:{self.port}:8083", "-v", f"{file}:/etc/walferry.toml:ro",
           *[x for f in self.files for x in ("-v", f"{f}:/{f.name}:ro")], IMAGE)
        if wait_for:
            self.wait(wait_for)
        return self

    def get(self, path="/status"):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=5) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()

    def status(self):
        return json.loads(self.get()[1])[0]

    def wait(self, phase, seconds=30):
        wait(f"{self.name} to be {phase}", lambda: self.status()["phase"] == phase, seconds)

    def copied(self):
        wait("the copy", lambda: all(t["status"] == "done" for t in self.status()["tables"].values()), 60)

    def stop(self):
        sh("docker", "stop", "-t", "20", self.name)

    def log(self):
        p = subprocess.run(["docker", "logs", self.name], capture_output=True, text=True)
        return p.stdout + p.stderr


def sql(db, text, check=True):
    return sh("docker", "exec", "-i", f"{PROJECT}-postgres-1", "psql", "-U", "postgres", "-d", db, "-qAtX", "-v", "ON_ERROR_STOP=1",
              stdin=text, check=check).strip()


def database(name, tables):
    psql(f"create database {name}")
    sql(name, tables)


def read(topic, committed=True):
    c = Consumer({"bootstrap.servers": BROKER, "group.id": "edge", "log_level": 0, "enable.partition.eof": True,
                  "fetch.message.max.bytes": 100_000_000, "fetch.max.bytes": 200_000_000, "receive.message.max.bytes": 300_000_000,
                  "isolation.level": "read_committed" if committed else "read_uncommitted"})
    c.assign([TopicPartition(topic, 0, 0)])
    out = []
    while True:
        m = c.poll(20)
        if m is None or m.error():
            if m is not None and m.error().code() == KafkaError._PARTITION_EOF:
                c.close()
                return out
            raise RuntimeError(f"reading {topic}: {m and m.error()}")
        out.append((wire.decode(m.key())[0], wire.decode(m.value())[0]))


def arrives(topic, count, seconds=30):
    """Waits until `count` messages are there, and returns all."""
    got = []

    def enough():
        got[:] = read(topic)
        return len(got) >= count
    try:
        wait(f"{count} messages in {topic}", enough, seconds, 0.3)
    except TimeoutError as e:
        raise AssertionError(f"{e}; got {len(got)}: {str(got)[:600]}") from None
    return got


def ops(messages):
    return "".join(v["op"] if v else "." for _, v in messages)


def eq(got, want, what=""):
    assert got == want, f"{what}: got {str(got)[:700]}, want {str(want)[:700]}"


@test
def lost_position():
    """Changes that are missing must stop the pipeline with a clear message, and never look healthy."""
    for name, damage, message in [
        ("dropped", "select pg_drop_replication_slot('{0}')", "is gone"),
        ("advanced", "insert into t values (9); select pg_replication_slot_advance('{0}', pg_current_wal_lsn())", "was moved"),
        ("another", "select pg_drop_replication_slot('{0}'); select pg_create_logical_replication_slot('{0}', 'test_decoding')", "not pgoutput"),
    ]:
        database(name, "create table t (id int primary key); create publication p for table t; insert into t values (1);")
        tool = Tool(name).start()
        arrives(f"{name}.public.t", 1)
        tool.copied()
        tool.stop()
        sql(name, damage.format(name))
        tool.start("stopped" if name != "another" else "retrying")
        assert message in tool.status()["error"], tool.status()
        code, body = tool.get("/readyz")
        eq(code, 503, "readyz")
        assert name in body and 'walferry_up{pipeline="%s"} 0' % name in tool.get("/metrics")[1]
        tool.stop()


@test
def reset():
    """After a lost slot: `walferry reset` and a start bring everything back. It refuses while the pipeline runs."""
    database("again", "create table t (id int primary key); create publication p for table t; insert into t select generate_series(1, 50);")
    tool = Tool("again").start()
    tool.copied()
    run = lambda: sh("docker", "run", "--rm", "--network", f"{PROJECT}_default", "-v", f"{HERE / 'run' / tool.name}.toml:/etc/walferry.toml:ro",
                     IMAGE, "reset", "/etc/walferry.toml", "again", check=False)
    assert "stop it first" in run(), "reset of a running pipeline"
    tool.stop()
    sql("again", "select pg_drop_replication_slot('again'); insert into t values (51); delete from t where id = 1")
    assert "from the beginning" in run()
    tool.start().copied()
    got = read("again.public.t")
    eq(ops(got), "r" * 100)
    eq([k["id"] for k, _ in got[50:]], list(range(2, 52)))


@test
def second_instance():
    """Two at once: the second waits. If the first hangs, the second takes over and the first can write nothing more."""
    database("twins", "create table t (id int primary key); create publication p for table t;")
    a, b = Tool("twins", 0).start(), Tool("twins", 1)
    b.start("retrying")
    assert "another walferry" in b.status()["error"], b.status()
    sql("twins", "insert into t select generate_series(1, 10)")
    arrives("twins.public.t", 10)
    sh("docker", "pause", a.name)
    sql("twins", "insert into t select generate_series(11, 20)")
    sql("twins", "select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'walferry' and datname = 'twins'")
    b.wait("running", 60)
    sql("twins", "insert into t select generate_series(21, 30)")
    arrives("twins.public.t", 30)
    sh("docker", "unpause", a.name)
    a.wait("retrying", 60)
    sql("twins", "insert into t select generate_series(31, 40)")
    time.sleep(3)
    eq([k["id"] for k, _ in arrives("twins.public.t", 40)], list(range(1, 41)), "each row once and in order")


@test
def altered_tables():
    database("ddl", "create table t (id int primary key, a text, b int); create publication p for table t;")
    Tool("ddl").start()
    sql("ddl", """insert into t values (1, 'x', 1);
        alter table t add c numeric(6,2) default 1.5; insert into t values (2, 'x', 1, 2.25);
        alter table t drop b; insert into t values (3, 'x', 3.5);
        alter table t rename a to z; update t set z = 'y' where id = 1;
        alter table t alter c type text; insert into t values (4, 'x', 'words');
        begin; alter table t add d bool; insert into t values (5, 'x', 'w', true); alter table t drop d; insert into t values (6, 'x', 'w'); commit;
        alter table t rename to t2; insert into t2 values (7, 'x', 'w');
        alter table t2 rename to t; alter table t drop constraint t_pkey, add primary key (id, z); insert into t values (8, 'x', 'w');""")
    got = arrives("ddl.public.t", 8)
    eq([sorted(v["after"]) for _, v in got], [["a", "b", "id"], ["a", "b", "c", "id"], ["a", "c", "id"], ["c", "id", "z"], ["c", "id", "z"],
                                              ["c", "d", "id", "z"], ["c", "id", "z"], ["c", "id", "z"]])
    eq(got[4][1]["after"]["c"], "words")
    eq(got[7][0], {"id": 8, "z": "x"})
    eq(len(arrives("ddl.public.t2", 1)), 1)


@test
def altered_while_copying():
    database("ddlcopy", "create table t (id int primary key, a text); insert into t select g, 'x' from generate_series(1, 150000) g;"
                        "create publication p for table t;")
    Tool("ddlcopy").start()
    for n in range(6):
        sql("ddlcopy", f"alter table t add c{n} int default {n}; update t set c{n} = 100 where id = {n + 1}")
        time.sleep(.2)
    sql("ddlcopy", "alter table t drop c0; insert into t (id) values (0)")
    wait("the last row", lambda: any(k["id"] == 0 for k, _ in read("ddlcopy.public.t")), 60, 1)
    last = {k["id"]: v["after"] for k, v in read("ddlcopy.public.t")}
    eq(len(last), 150001)
    eq([last[n + 1][f"c{n}"] for n in range(1, 6)], [100] * 5)


@test
def partitions_and_filters():
    database("parts", """create table t (id int, day date, v int, secret text, primary key (id, day)) partition by range (day);
        create table t1 partition of t for values from ('2026-01-01') to ('2026-02-01');
        create table t2 partition of t for values from ('2026-02-01') to ('2026-03-01');
        create table f (id int primary key, v int, secret text);
        insert into t select g, '2026-01-01'::date + g % 50, g, 's' from generate_series(1, 100) g;
        insert into f select g, g, 's' from generate_series(1, 10) g;
        create publication p for table t (id, day, v), f (id, v) where (id > 5) with (publish_via_partition_root = true);""")
    tool = Tool("parts").start()
    tool.copied()
    sql("parts", """update t set v = -1 where id = 1; update t set day = '2026-02-02' where id = 1;
        insert into f values (3000, 4, 's'); update f set v = 1 where id = 4; update f set v = 0 where id = 6; delete from f where id in (1, 7); insert into f values (0, 0, 's');""")
    t, f = arrives("parts.public.t", 104), arrives("parts.public.f", 9)
    assert not any(k["id"] in (0, 1, 4) for k, _ in f), "a filtered row was sent"
    eq(ops(t), "r" * 100 + "ud.c")
    eq(ops(f), "r" * 5 + "cud.")
    assert not any("secret" in str(v) for _, v in t + f), "a column that is not published was sent"
    eq(sorted(k["id"] for k, _ in f[:5]), [6, 7, 8, 9, 10])


@test
def keyless_and_truncate():
    database("nokey", """create table t (id int, a text); create table i (id int not null, a text); create unique index u on i (id);
        alter table i replica identity using index u; create table fu (id int primary key, a text, b int); alter table fu replica identity full;
        create table old (a text); insert into old select 'x' from generate_series(1, 30000);
        create publication p for table t, i, fu, old;""")
    tool = Tool("nokey").start()
    tool.copied()
    sql("nokey", """insert into t values (1, 'x'), (1, 'x'); insert into i values (1, 'x'); update i set id = 2; delete from i;
        insert into fu values (1, 'x', 1); update fu set b = 2; delete from fu; truncate t; insert into t values (2, 'y');""")
    t, i, fu = arrives("nokey.public.t", 3), arrives("nokey.public.i", 6), arrives("nokey.public.fu", 4)
    eq([k for k, _ in t], [None] * 3)
    eq(ops(read("nokey.public.old")), "r" * 30000)
    eq(ops(i), "cd.cd.")
    eq([k for k, _ in i], [{"id": n} for n in (1, 1, 1, 2, 2, 2)])
    eq(ops(fu), "cud.")
    eq(fu[1][1]["before"], {"id": 1, "a": "x", "b": 1})
    eq(fu[1][0], {"id": 1}, "with a full identity the key is still the primary key")
    assert 'walferry_truncates_ignored_total{pipeline="nokey"} 1' in tool.get("/metrics")[1]


@test
def quiet_table_busy_server():
    """The published table is quiet while others write a lot. Postgres must still be able to drop its log."""
    database("quiet", "create table t (id int primary key); create table noise (a text); create publication p for table t;")
    tool = Tool("quiet").start()
    behind = "select pg_current_wal_lsn() - confirmed_flush_lsn from pg_replication_slots where slot_name = 'quiet'"
    for _ in range(3):
        sql("quiet", "insert into noise select repeat('x', 500) from generate_series(1, 100000)")
    wait("the slot to follow", lambda: int(float(sql("quiet", behind))) < 5_000_000, 40, 1)
    tool.stop()
    sql("quiet", "insert into t values (1)")
    tool.start()
    eq(len(arrives("quiet.public.t", 1)), 1)


@test
def large_rows():
    database("large", "create table t (id int primary key, a text, b text); alter table t alter a set storage external; create publication p for table t;"
                      "insert into t select g, repeat('a', 20000000), 'x' from generate_series(1, 4) g;")
    Tool("large").start()
    sql("large", "insert into t values (5, repeat('b', 30000000), 'x'); update t set b = 'y' where id = 5")
    got = arrives("large.public.t", 6, 60)
    eq([len(v["after"]["a"]) for _, v in got], [20_000_000] * 4 + [30_000_000, len("__debezium_unavailable_value")])


@test
def huge_transaction():
    """2 million rows in one transaction and a slow Kafka, in 128 MB of memory."""
    database("huge", "create table t (id int primary key, a text); create publication p for table t;")
    tool = Tool("huge", memory="128m").start()
    kafka = f"{PROJECT}-kafka-1"
    sh("docker", "update", "--cpus", "0.5", kafka)
    try:
        sql("huge", "insert into t select g, md5(g::text) from generate_series(1, 2000000) g")
        wait("all rows", lambda: tool.status()["changes"] == 2_000_000 and tool.status()["lag_bytes"] < 1000, 120)
    finally:
        sh("docker", "update", "--cpus", "4", kafka)
    text = sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", tool.name)
    print("    memory:", text.strip())
    eq(tool.status()["restarts"], 0)


@test
def table_added_later():
    """A table that joins while walferry runs is copied without a restart, also rows from an open transaction."""
    database("later", "create table t (id int primary key); create table n (id int primary key, a text); create publication p for table t;"
                      "insert into n select g, 'old' from generate_series(1, 5000) g;")
    tool = Tool("later").start()
    old = subprocess.Popen(["docker", "exec", f"{PROJECT}-postgres-1", "psql", "-U", "postgres", "-d", "later", "-c",
                            "begin", "-c", "update n set a = 'open' where id = 7", "-c", "select pg_sleep(4)", "-c", "commit"], stdout=subprocess.DEVNULL)
    time.sleep(1)
    alter = subprocess.Popen(["docker", "exec", f"{PROJECT}-postgres-1", "psql", "-U", "postgres", "-d", "later", "-c",
                              "alter publication p add table n"], stdout=subprocess.DEVNULL)
    time.sleep(.5)
    old.wait(), alter.wait()
    sql("later", "insert into n values (6000, 'new')")
    wait("the copy", lambda: tool.status()["tables"].get("public.n", {}).get("status") == "done", 30)
    last = {k["id"]: v["after"]["a"] for k, v in read("later.public.n")}
    eq(len(last), 5001)
    eq((last[7], last[6000], last[8]), ("open", "new", "old"))


@test
def at_least_once():
    database("alo", "create table t (id int primary key); insert into t select generate_series(1, 5000); create publication p for table t;")
    tool = Tool("alo", extra='delivery = "at_least_once"').start()
    for n in range(4):
        sql("alo", f"insert into t select generate_series({10000 * (n + 1)}, {10000 * (n + 1) + 9999})")
        sh("docker", "kill", "-s", "KILL", tool.name)
        sh("docker", "start", tool.name)
        tool.wait("running")
    sql("alo", "insert into t values (0)")
    wait("the last row", lambda: any(k["id"] == 0 for k, _ in read("alo.public.t")), 60, 1)
    eq(len({k["id"] for k, _ in read("alo.public.t")}), 45001)


@test
def encrypted():
    """TLS to Postgres: a wrong or unknown certificate must be refused, on both connections."""
    database("tls", "create table t (id int primary key); insert into t values (1); create publication p for table t;")
    make = """cd /var/lib/postgresql/data && openssl req -x509 -newkey rsa:2048 -nodes -days 2 -keyout ca.key -out ca.crt -subj /CN=lab-ca 2>/dev/null &&
        for n in postgres other; do openssl req -newkey rsa:2048 -nodes -keyout $n.key -out $n.csr -subj /CN=$n 2>/dev/null &&
        printf "subjectAltName=DNS:$n\\nbasicConstraints=critical,CA:FALSE\\n" > $n.ext &&
        openssl x509 -req -in $n.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile $n.ext -out $n.crt 2>/dev/null; done; chmod 600 *.key; cat ca.crt"""
    ca = HERE / "run" / "ca.crt"
    ca.write_text(sh("docker", "exec", "-u", "postgres", f"{PROJECT}-postgres-1", "bash", "-c", make))

    def serve(name):
        psql(f"alter system set ssl_cert_file = '{name}.crt'; alter system set ssl_key_file = '{name}.key'; alter system set ssl = on;")
        psql("select pg_reload_conf()")
        time.sleep(1)
    try:
        serve("postgres")
        strict = 'tls = "verify-full", ca_file = "/ca.crt"'
        good = Tool("tls", 0, tls=strict, files=[ca]).start()
        eq(len(arrives("tls.public.t", 1)), 1)
        eq(sql("tls", "select count(*) from pg_stat_ssl s join pg_stat_activity a using (pid) where a.application_name = 'walferry' and s.ssl"), "2")
        good.stop()
        unknown = Tool("tls", 1, tls='tls = "verify-full"').start("retrying")
        assert "certificate" in unknown.status()["error"].lower(), unknown.status()
        unknown.stop()
        Tool("tls", 2, tls='tls = "require"').start().stop()
        serve("other")
        wrong = Tool("tls", 3, tls=strict, files=[ca]).start("retrying")
        assert "certificate" in wrong.status()["error"].lower(), wrong.status()
    finally:
        psql("alter system reset all")
        psql("select pg_reload_conf()")


@test
def odd_names():
    database("odd", """create schema "Sales-2026"; create table "Sales-2026"."Order Lines" ("Id" int, "a""b" text, "sélect" int, primary key ("sélect", "Id"));
        insert into "Sales-2026"."Order Lines" select g, E'q''\\\\\\n"', g % 3 from generate_series(1, 3000) g;
        create publication p for all tables;""")
    tool = Tool("odd").start()
    tool.copied()
    topic = "odd.Sales-2026.Order_Lines"
    got = arrives(topic, 3000)
    eq(got[0][1]["after"]["a\"b"], "q'\\\n\"")
    eq(len({(k["Id"], k["sélect"]) for k, _ in got}), 3000)


@test
def text_keys():
    """Copying goes on after the last key, so keys that sort strangely must not be skipped or repeated."""
    database("textkey", """create table t (a text collate "en_US.utf8", b numeric, c uuid, primary key (a, b, c));
        insert into t select (array['a', 'A', 'á', '', ' ', 'z''', E'\\\\', 'Z', '-', '_'])[g % 10 + 1] || (g % 700), (g % 5) / 3.0, md5(g::text)::uuid from generate_series(1, 30000) g;
        insert into t values ('n', 'NaN', md5('n')::uuid), ('n', 'Infinity', md5('n')::uuid);
        create publication p for table t;""")
    tool = Tool("textkey").start()
    tool.copied()
    got = read("textkey.public.t")
    eq(len(got), 30002)
    eq(len({json.dumps(k) for k, _ in got}), 30002)


@test
def avro_and_its_registry():
    """The registry goes away and comes back, tables change, and a change that readers cannot follow must wait for a person."""
    database("avro", """create table t (id int primary key, a text not null, b int);
        create publication p for all tables; insert into t values (1, 'x', 1);""")
    tool = Tool("avro", extra='encoding = "avro"', top='[schema_registry]\nurl = "http://registry:8081"').start(None)
    tool.wait("retrying", 60)
    assert "schema registry" in tool.status()["error"], tool.status()
    box = f"{PROJECT}-registry-1"
    env = {"KAFKA_PORT": str(KAFKA_PORT), "TOOL_PORT": str(TOOL_PORT), "REGISTRY_PORT": str(wire.REGISTRY_PORT)}
    sh("docker", "compose", "-p", PROJECT, "--progress", "quiet", "-f", str(HERE / "compose.yaml"), "up", "-d", "registry", env=env)
    try:
        wait("the registry", lambda: wire.registry("/subjects") is not None, 60, 0.5)
        tool.wait("running", 60)
        arrives("avro.public.t", 1, 60)
        # Columns that readers can follow: added (also NOT NULL), dropped, and made wider. A delete has no `a`, although it is NOT NULL.
        sql("avro", """alter table t add c numeric(9,2) not null default 1.5; insert into t values (2, 'y', 2, 2.5); alter table t drop b;
            insert into t values (3, 'z', 3.5); alter table t alter id type bigint; insert into t values (5000000000, 'w', 4); delete from t where id = 3;""")
        got = arrives("avro.public.t", 6)
        eq(ops(got), "rcccd.")
        eq([(v["after"] or v["before"]) for _, v in got if v], [
            {"id": 1, "a": "x", "b": 1}, {"id": 2, "a": "y", "b": 2, "c": "2.50"}, {"id": 3, "a": "z", "c": "3.50"},
            {"id": 5000000000, "a": "w", "c": "4.00"}, {"id": 3, "a": None, "c": None}])
        # Known tables go on while the registry is away; a table that is new must wait for it.
        sh("docker", "stop", "-t", "5", box)
        sql("avro", "insert into t values (6, 'away', 1)")
        arrives("avro.public.t", 7)
        sql("avro", "create table late (id int primary key); insert into late values (1)")
        tool.wait("retrying", 60)
        sh("docker", "start", box)
        eq(arrives("avro.public.late", 1, 90)[0][0], {"id": 1})
        # From text to a number: the registry refuses, nothing is lost, and it goes on when a person allows it.
        sql("avro", "alter table t alter a type int using length(a); insert into t values (7, 70, 1);")
        wait("the refusal", lambda: "compatibility" in (tool.status()["error"] or ""), 60, 0.5)
        assert tool.get("/readyz")[0] == 503, "not healthy while it cannot go on"
        wire.registry("/config/avro.public.t-value", {"compatibility": "NONE"}, "PUT")
        got = arrives("avro.public.t", 8, 60)
        eq((got[-1][1]["after"]["id"], got[-1][1]["after"]["a"]), (7, 70))
    finally:
        sh("docker", "rm", "-f", box, check=False)


def main():
    wanted = [t for t in TESTS if not sys.argv[1:] or t.__name__ in sys.argv[1:]]
    dc = lambda *args: sh("docker", "compose", "-p", PROJECT, "--progress", "quiet", "-f", str(HERE / "compose.yaml"), *args,
                          env={"KAFKA_PORT": str(KAFKA_PORT), "TOOL_PORT": str(TOOL_PORT), "REGISTRY_PORT": str(wire.REGISTRY_PORT)})

    def clean():
        names = sh("docker", "ps", "-aq", "--filter", f"name=^{PROJECT}-").split()
        if names:
            sh("docker", "rm", "-f", *names)
        dc("down", "-v", "--remove-orphans")
    clean()
    failed = 0
    try:
        dc("up", "-d", "--wait", "postgres", "kafka")
        for t in wanted:
            began, before = time.time(), failed
            try:
                t()
                print(f"ok      {t.__name__} {time.time() - began:.0f}s", flush=True)
            except Exception as e:
                failed += 1
                print(f"FAILED  {t.__name__}: {type(e).__name__}: {str(e)[:1200]}", flush=True)
            for name in sh("docker", "ps", "-aq", "--filter", f"ancestor={IMAGE}", "--filter", f"name=^{PROJECT}-").split():
                if failed > before:
                    print("   ", "\n    ".join(sh("docker", "logs", "--tail", "4", name).splitlines())[-900:])
                sh("docker", "rm", "-f", name)
    finally:
        clean()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

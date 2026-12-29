#!/usr/bin/env python3
"""Odd situations, one stack, one after the other. Usage: LAB=5 edge.py [name ...]"""
import json, os, pathlib, subprocess, sys, threading, time, urllib.error, urllib.request

os.environ.setdefault("LAB", "5")
import crash, wire
from confluent_kafka import Consumer, KafkaError, TopicPartition
from crash import BROKER, HERE, KAFKA_PORT, LAB, PROJECT, TOOL_PORT, psql, sh, wait

IMAGE = os.environ.get("WALFERRY_IMAGE", "walferry:dev")
TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


RUN = HERE / "run" / PROJECT  # each lab has its own, so that labs can run side by side
RUN.mkdir(parents=True, exist_ok=True)


class Tool:
    """One walferry container, for one pipeline with its own database."""

    def __init__(self, name, port=0, db=None, extra="", tables=(), backfill="initial", memory="256m", tls='tls = "disable"', files=(), top="",
                 brokers="kafka:9092", env=(), host="postgres"):
        self.db, self.name, self.port = db or name, f"{PROJECT}-{name}-{port}", 28200 + LAB * 10 + port
        self.config = f"""
[http]
listen = "0.0.0.0:8083"
[kafka]
brokers = "{brokers}"
{top}
[[pipeline]]
name = "{self.db}"
slot = "{self.db}"
publication = "p"
topic_prefix = "{self.db}"
backfill = "{backfill}"
tables = {json.dumps(list(tables))}
postgres = {{ host = "{host}", database = "{self.db}", user = "postgres", password = "lab", {tls} }}
{extra}
"""
        self.memory, self.files, self.env = memory, files, env

    def start(self, wait_for="running"):
        sh("docker", "rm", "-f", self.name, check=False)
        file = RUN / f"{self.name}.toml"
        file.write_text(self.config)
        sh("docker", "run", "-d", "--name", self.name, "--network", f"{PROJECT}_default", "--memory", self.memory, "-p",
           f"127.0.0.1:{self.port}:8083", "-v", f"{file}:/etc/walferry.toml:ro",
           *[x for f in self.files for x in ("-v", f"{f}:/{f.name}:ro" if isinstance(f, pathlib.Path) else f)],
           *[x for e in self.env for x in ("-e", e)], IMAGE)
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
        """Rows written before the first copy ends arrive twice: from the copy and from the stream. Tests that count
        messages wait for this first, also when the tables are empty."""
        def done():
            tables = self.status()["tables"].values()
            return tables and all(t["status"] == "done" for t in tables)
        wait("the copy", done, 60)
        return self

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


def read(topic, committed=True, broker=BROKER):
    c = Consumer({"bootstrap.servers": broker, "group.id": "edge", "log_level": 0, "enable.partition.eof": True,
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


def arrives(topic, count, seconds=30, broker=BROKER):
    """Waits until `count` messages are there, and returns all."""
    got = []

    def enough():
        got[:] = read(topic, broker=broker)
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
    run = lambda: sh("docker", "run", "--rm", "--network", f"{PROJECT}_default", "-v", f"{RUN / tool.name}.toml:/etc/walferry.toml:ro",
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
    a, b = Tool("twins", 0).start().copied(), Tool("twins", 1)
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
    Tool("ddl").start().copied()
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
    Tool("large").start().copied()
    sql("large", "insert into t values (5, repeat('b', 30000000), 'x'); update t set b = 'y' where id = 5")
    got = arrives("large.public.t", 6, 60)
    eq([len(v["after"]["a"]) for _, v in got], [20_000_000] * 4 + [30_000_000, len("__debezium_unavailable_value")])


@test
def large_values_read():
    """large_values = "read": real values instead of placeholders, never older than the change, and nothing gets stuck."""
    database("lread", """create table t (id int primary key, s text, big text, raw bytea, doc jsonb, list text[], pad char(9000), n int);
        alter table t alter big set storage external, alter raw set storage external, alter doc set storage external,
            alter list set storage external, alter pad set storage external;
        create table gone (id int primary key, s int, big text); alter table gone alter big set storage external;
        create table huge (id int primary key, s int, big text); alter table huge alter big set storage external;
        create publication p for table t, gone, huge;""")
    tool = Tool("lread", extra='large_values = "read"').start().copied()
    row = """insert into t select g, 'new', repeat('a', 9000), decode(repeat('ab', 9000), 'hex'), to_jsonb(repeat('j', 9000)), array[repeat('l', 9000), null], 'pad'"""
    sql("lread", f"{row} from generate_series(1, 5000) g; insert into gone select g, 0, repeat('g', 9000) from generate_series(1, 20) g;"
                 "insert into huge select g, 0, repeat(g::text, 5000000) from generate_series(1, 9) g;")
    arrives("lread.public.t", 5000, 60)
    began = time.time()
    sql("lread", "update t set s = 'x'")
    got = arrives("lread.public.t", 10000, 60)
    print(f"    5000 updates with 5 large values each: {time.time() - began:.1f} s")
    whole = [{k: v for k, v in m["after"].items() if k != "s"} for _, m in got]
    eq(whole[5000:], whole[:5000], "the same values as when they were inserted")
    # In one transaction: the last value counts, not the one from before it. A new key keeps the value. A deleted row has none.
    sql("lread", """begin; update t set big = repeat('b', 9000) where id = 1; update t set s = 'y' where id = 1; commit;
        update t set id = 9001 where id = 2;
        begin; update t set s = 'y' where id = 3; delete from t where id = 3; commit;""")
    got = [m["after"] and m["after"]["big"][:3] for _, m in arrives("lread.public.t", 10008)[10000:] if m]
    eq(got, ["bbb", "bbb", None, "aaa", "__d", None])
    # Rows of 5 MB each, more than fit into memory at once.
    sql("lread", "update huge set s = 1; update huge set s = 2")
    eq([m["after"]["big"] == str(k["id"]) * 5_000_000 for k, m in arrives("lread.public.huge", 27, 60)], [True] * 27)
    # Tables that changed or went away since then.
    sql("lread", """begin; update gone set s = 1 where id = 1; alter table gone rename to gone2; commit;
        begin; update gone2 set s = 1 where id = 2; alter table gone2 drop column big; commit;
        begin; update gone2 set s = 2 where id = 2; drop table gone2; commit; update t set s = 'z' where id = 4;""")
    eq([m["after"]["s"] for _, m in arrives("lread.public.t", 10009)[10008:]], ["z"])
    assert "walferry_rows_gone_total{pipeline=\"lread\"}" in tool.get("/metrics")[1]
    # A commit that waits for a standby is in the log, but nobody can see it yet. The old value must not be sent.
    psql("alter system set synchronous_standby_names = 'nobody'")
    psql("select pg_reload_conf()")
    try:
        slow = subprocess.Popen(["docker", "exec", f"{PROJECT}-postgres-1", "psql", "-U", "postgres", "-d", "lread", "-c",
                                 "begin; update t set big = repeat('c', 9000) where id = 5; update t set s = 'c' where id = 5; commit"], stdout=subprocess.DEVNULL)
        time.sleep(4)
        eq(len(read("lread.public.t")), 10009, "nothing is sent while the commit waits")
    finally:
        psql("alter system reset synchronous_standby_names")
        psql("select pg_reload_conf()")
    slow.wait(30)
    eq([m["after"]["big"][:3] for _, m in arrives("lread.public.t", 10011)[10009:]], ["ccc", "ccc"])
    eq(tool.status()["restarts"], 0)


@test
def huge_transaction():
    """2 million rows in one transaction and a slow Kafka, in 128 MB of memory."""
    database("huge", "create table t (id int primary key, a text); create publication p for table t;")
    tool = Tool("huge", memory="128m").start().copied()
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


def certificates(*names):
    """Makes a CA and a certificate for each name, in the data folder of Postgres. Returns the CA's certificate."""
    make = """cd /var/lib/postgresql/data && openssl req -x509 -newkey rsa:2048 -nodes -days 2 -keyout ca.key -out ca.crt -subj /CN=lab-ca 2>/dev/null &&
        for n in NAMES; do openssl req -newkey rsa:2048 -nodes -keyout $n.key -out $n.csr -subj /CN=$n 2>/dev/null &&
        printf "subjectAltName=DNS:$n\\nbasicConstraints=critical,CA:FALSE\\n" > $n.ext &&
        openssl x509 -req -in $n.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile $n.ext -out $n.crt 2>/dev/null; done; chmod 600 *.key; cat ca.crt"""
    return sh("docker", "exec", "-u", "postgres", f"{PROJECT}-postgres-1", "bash", "-c", make.replace("NAMES", " ".join(names)))


@test
def encrypted():
    """TLS to Postgres: a wrong or unknown certificate must be refused, on both connections."""
    database("tls", "create table t (id int primary key); insert into t values (1); create publication p for table t;")
    ca = RUN / "ca.crt"
    ca.write_text(certificates("postgres", "other"))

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
def encrypted_kafka():
    """TLS and a password to Kafka. A bad certificate, host name or password is refused, and /status says why."""
    run, box, port = RUN, f"{PROJECT}-securekafka", 29192 + LAB
    ca = run / "kafka-ca.crt"
    ca.write_text(certificates("securekafka", "elsewhere"))
    for name in ("securekafka", "elsewhere"):
        (run / f"{name}.pem").write_text(sh("docker", "exec", f"{PROJECT}-postgres-1", "sh", "-c", f"cd /var/lib/postgresql/data && cat {name}.key {name}.crt"))
    login = "org.apache.kafka.common.security.scram.ScramLoginModule required;"
    env = {"HEAP_OPTS": "-Xms384m -Xmx384m", "NODE_ID": "1", "PROCESS_ROLES": "broker,controller", "CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
           "LISTENERS": f"IN://:9092,CTL://:9093,TLS://:9094,LOGIN://:9095,WRONG://:9096,OUT://:{port}",
           "ADVERTISED_LISTENERS": f"IN://localhost:9092,TLS://securekafka:9094,LOGIN://securekafka:9095,WRONG://securekafka:9096,OUT://127.0.0.1:{port}",
           "LISTENER_SECURITY_PROTOCOL_MAP": "IN:PLAINTEXT,CTL:PLAINTEXT,OUT:PLAINTEXT,TLS:SSL,WRONG:SSL,LOGIN:SASL_SSL",
           "INTER_BROKER_LISTENER_NAME": "IN", "CONTROLLER_LISTENER_NAMES": "CTL", "SSL_KEYSTORE_TYPE": "PEM", "SSL_KEYSTORE_LOCATION": "/securekafka.pem",
           "LISTENER_NAME_WRONG_SSL_KEYSTORE_TYPE": "PEM", "LISTENER_NAME_WRONG_SSL_KEYSTORE_LOCATION": "/elsewhere.pem",
           "SASL_ENABLED_MECHANISMS": "SCRAM-SHA-512", "LISTENER_NAME_LOGIN_SCRAM___SHA___512_SASL_JAAS_CONFIG": login,
           "OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1", "TRANSACTION_STATE_LOG_MIN_ISR": "1"}
    sh("docker", "run", "-d", "--name", box, "--network", f"{PROJECT}_default", "--network-alias", "securekafka", "-p", f"127.0.0.1:{port}:{port}",
       *[x for k, v in env.items() for x in ("-e", f"KAFKA_{k}={v}")],
       *[x for n in ("securekafka", "elsewhere") for x in ("-v", f"{run / n}.pem:/{n}.pem:ro")], "apache/kafka:4.1.1")
    user = "/opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type users --entity-name cdc --add-config 'SCRAM-SHA-512=[password=right]'"
    wait("the user in Kafka", lambda: "Completed" in sh("docker", "exec", box, "sh", "-c", user), 60, 1)
    out = f"127.0.0.1:{port}"
    trust = '"ssl.ca.location" = "/kafka-ca.crt"'
    login = f'options = {{ "security.protocol" = "sasl_ssl", "sasl.mechanism" = "SCRAM-SHA-512", "sasl.username" = "cdc", {trust} }}\noptions_env = {{ "sasl.password" = "KAFKA_PASSWORD" }}'
    plain = lambda more="": f'options = {{ "security.protocol" = "ssl"{more} }}'
    tools = {}
    for n, (name, brokers, top, files, variables) in enumerate([
        ("ktls", "securekafka:9094", plain(", " + trust), [ca], []),
        # Without a setting, the system's own certificates count.
        ("ksystem", "securekafka:9094", plain(), [f"{ca}:/etc/ssl/certs/ca-certificates.crt:ro"], []),
        ("klogin", "securekafka:9095", login, [ca], ["KAFKA_PASSWORD=right"]),
        ("kunknown", "securekafka:9094", plain(), [], []),
        ("khost", "securekafka:9096", plain(", " + trust), [ca], []),
        ("kpassword", "securekafka:9095", login, [ca], ["KAFKA_PASSWORD=wrong"]),
    ]):
        database(name, "create table t (id int primary key); insert into t values (1); create publication p for table t;")
        tools[name] = Tool(name, n, top=top, files=files, brokers=brokers, env=variables).start(None)
    good = ["ktls", "ksystem", "klogin"]
    for name in good:
        tools[name].wait("running")
        arrives(f"{name}.public.t", 1, broker=out)
    # Kafka goes away in the middle and comes back: each row once.
    for name in good:
        sql(name, "insert into t select generate_series(2, 50000)")
    sh("docker", "restart", "-t", "0", box)
    for name in good:
        sql(name, "insert into t values (0)")
        wait(f"the last row of {name}", lambda: any(k["id"] == 0 for k, _ in read(f"{name}.public.t", broker=out)), 90, 1)
        eq([k["id"] for k, _ in read(f"{name}.public.t", broker=out)], [*range(1, 50001), 0], name)
    for name, why in [("kunknown", "certificate"), ("khost", "certificate"), ("kpassword", "authentication failed")]:
        tools[name].wait("retrying", 100)
        error = tools[name].status()["error"]
        print(f"    {name}: {error}")
        assert why in error.lower(), error
        assert "right" not in tools[name].log() and "=wrong" not in tools[name].log(), "a password in the log"


class Pair:
    """A primary and a standby that keeps a copy of the slot. walferry connects to the name of the pair."""

    def __init__(self, name, tables, copy_slots="on"):
        self.host, self.a, self.b = name, f"{PROJECT}-{name}-a", f"{PROJECT}-{name}-b"
        run = lambda box, *more: sh("docker", "run", "-d", "--name", box, "--network", f"{PROJECT}_default", "-e", "POSTGRES_PASSWORD=lab", *more)
        start = f"postgres -c wal_level=logical -c hot_standby_feedback=on -c sync_replication_slots={copy_slots}".split()
        run(self.a, "--network-alias", name, "postgres:17", *start)
        wait("the primary", lambda: sh("docker", "exec", self.a, "pg_isready", "-h", "127.0.0.1"), 60)
        sh("docker", "exec", self.a, "bash", "-c", "echo 'host replication all all scram-sha-256' >> $PGDATA/pg_hba.conf")
        self.sql(self.a, "select pg_reload_conf(); " + tables)
        copy = (f"pg_basebackup -d 'host={self.a} user=postgres password=lab dbname=postgres' -D $PGDATA -R -C -S standby -c fast && "
                f"chmod 700 $PGDATA && exec {' '.join(start)}")
        run(self.b, "-u", "postgres", "--entrypoint", "bash", "postgres:17", "-c", copy)
        wait("the standby", lambda: self.sql(self.b, "select status from pg_stat_wal_receiver") == "streaming", 60)

    def sql(self, box, text, check=True):
        return sh("docker", "exec", "-i", box, "psql", "-U", "postgres", "-qAtX", "-v", "ON_ERROR_STOP=1", stdin=text, check=check).strip()

    def set(self, setting):
        self.sql(self.a, f"alter system set {setting}")
        self.sql(self.a, "select pg_reload_conf()")

    def synced(self):
        """The standby copies slots only now and then, and needs some activity on the primary for the first copy."""
        def ready():
            self.sql(self.a, "select pg_log_standby_snapshot()")
            return self.sql(self.b, "select synced and not temporary and invalidation_reason is null from pg_replication_slots") == "t"
        wait("the slot on the standby", ready, 90, 1)

    def cut_off(self):
        sh("docker", "network", "disconnect", f"{PROJECT}_default", self.b)

    def fail_over(self):
        sh("docker", "kill", "-s", "KILL", self.a)
        self.sql(self.b, "select pg_promote()")
        sh("docker", "network", "disconnect", f"{PROJECT}_default", self.b, check=False)
        sh("docker", "network", "connect", "--alias", self.host, f"{PROJECT}_default", self.b)


def failover_keeps_all():
    """The primary dies under load. walferry goes on with the promoted standby, and Kafka has exactly its rows."""
    pair = Pair("pairone", "create table t (id bigint generated always as identity primary key, v int); create publication p for table t;")
    tool = Tool("pairone", 0, db="postgres", host="pairone", extra="").start()
    eq(pair.sql(pair.a, "select failover from pg_replication_slots where slot_name = 'postgres'"), "t")
    pair.synced()
    pair.set("synchronized_standby_slots = 'standby'")  # Kafka never gets what the standby does not have
    stop = threading.Event()

    def load():
        while not stop.is_set():
            pair.sql(pair.a, "insert into t (v) select 0 from generate_series(1, 20); update t set v = v + 1 where id > (select max(id) - 5 from t)", check=False)
    work = [threading.Thread(target=load) for _ in range(3)]
    [w.start() for w in work]
    time.sleep(5)
    pair.fail_over()
    stop.set()
    [w.join() for w in work]
    pair.sql(pair.b, "insert into t (v) values (-1)")
    topic = "postgres.public.t"
    wait("the last row", lambda: any(v["after"]["v"] == -1 for _, v in read(topic)), 90, 1)
    got, rows = read(topic), dict(tuple(map(int, line.split("|"))) for line in pair.sql(pair.b, "select id, v from t").splitlines())
    last = {k["id"]: v["after"]["v"] for k, v in got}
    eq(len(last), len(rows))
    eq(last, rows, "Kafka and the new primary")
    created = [k["id"] for k, v in got if v["op"] == "c"]
    eq(len(created), len(set(created)), "each row created once")
    assert len(rows) > 100 and "a failover; the new primary has everything" in tool.log(), (len(rows), tool.log()[-1500:])
    print(f"    {len(rows)} rows, {len(got)} messages")


def failover_loses_changes():
    """Kafka has rows that the promoted standby never got. The new primary then writes past our position, which hides the loss."""
    pair = Pair("pairtwo", "create table t (id int primary key, v text); create publication p for table t;")
    tool = Tool("pairtwo", 1, host="pairtwo", extra="")
    tool.config = tool.config.replace('database = "pairtwo"', 'database = "postgres"')
    tool.start().copied()
    pair.synced()
    pair.cut_off()
    pair.sql(pair.a, "insert into t select g, 'lost' from generate_series(1, 100) g")
    arrives("pairtwo.public.t", 100)
    tool.stop()
    pair.fail_over()
    pair.sql(pair.b, "insert into t select g, repeat('new', 100) from generate_series(1, 20000) g")
    tool.start("stopped")
    error = tool.status()["error"]
    print(f"    {error}")
    assert "it lost its newest changes in a failover" in error and "took over at" in error, error
    eq(tool.get("/readyz")[0], 503)
    eq(len(read("pairtwo.public.t")), 100, "nothing more was sent")


def failover_without_slot():
    """The standby never copied the slot. walferry must not make a new one by itself, because that would skip changes."""
    pair = Pair("pairthree", "create table t (id int primary key); create publication p for table t;", copy_slots="off")
    eq(pair.sql(pair.b, "show sync_replication_slots"), "off")
    tool = Tool("pairthree", 2, host="pairthree", extra="")
    tool.config = tool.config.replace('database = "pairthree"', 'database = "postgres"')
    tool.start().copied()
    pair.sql(pair.a, "insert into t select generate_series(1, 100)")
    arrives("pairthree.public.t", 100)
    wait("the rows on the standby", lambda: pair.sql(pair.b, "select count(*) from t") == "100", 30)
    eq(pair.sql(pair.b, "select count(*) from pg_replication_slots"), "0", "slots on the standby")
    pair.fail_over()
    pair.sql(pair.b, "insert into t values (101)")
    tool.wait("stopped", 90)
    error = tool.status()["error"]
    print(f"    {error}")
    assert "is gone" in error, error
    eq(tool.get("/readyz")[0], 503)
    eq(pair.sql(pair.b, "select count(*) from pg_replication_slots"), "0", "slots on the new primary")
    eq(len(read("pairthree.public.t")), 100, "nothing more was sent")


@test
def failover():
    """A real standby is promoted: with everything that Kafka has, without it, and without a copy of the slot."""
    problems = []

    def run(case):
        try:
            case()
        except Exception as e:
            problems.append(f"{case.__name__}: {type(e).__name__}: {e}")
    cases = [threading.Thread(target=run, args=(c,)) for c in (failover_keeps_all, failover_loses_changes, failover_without_slot)]
    [c.start() for c in cases]
    [c.join() for c in cases]
    assert not problems, problems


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
                    p = subprocess.run(["docker", "logs", "--tail", "4", name], capture_output=True, text=True)
                    print("   ", "\n    ".join((p.stdout + p.stderr).splitlines())[-900:])
                sh("docker", "rm", "-f", name)
    finally:
        clean()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

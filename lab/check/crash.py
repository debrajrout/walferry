#!/usr/bin/env python3
"""Stop or kill a CDC tool while it works, start it again, and compare Kafka with Postgres.

  copy: one COPY of many rows in one transaction (its rows can share a WAL position)
  mix:  inserts, updates, deletes, changed keys, large values and rollbacks from many sessions
  fill: the same work, while the tool copies the rows that existed before it started
"""
import argparse, json, os, pathlib, random, subprocess, sys, threading, time, urllib.request
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from compare import compare, compare_tables, final_state
import wire
from history import Change, parse
from values import from_debezium, from_postgres

HERE = pathlib.Path(__file__).parent
# LAB lets several labs run side by side.
LAB = int(os.environ.get("LAB", "0"))
PROJECT, KAFKA_PORT, TOOL_PORT = "walferry-check" + (str(LAB) if LAB else ""), 29092 + LAB, 28083 + LAB
BROKER, REST = f"127.0.0.1:{KAFKA_PORT}", f"http://127.0.0.1:{TOOL_PORT}"
KEYS = {"public.orders": ["id"], "public.marker": ["id"]}
# No default here may be volatile (such as clock_timestamp): COPY would then write one log
# record per row, rows would no longer share a WAL position, and the copy test would prove nothing.
SCHEMA = """
create table orders (id bigint primary key, customer int, status text, amount numeric(12,2), ratio float8,
                     paid boolean, tags jsonb, big text, raw bytea, day date, at timestamptz default now());
alter table orders alter big set storage external;
create table marker (id int primary key);
create publication p for table orders, marker;
"""


def sh(*cmd, stdin=None, env=None, check=True):
    p = subprocess.run(cmd, capture_output=True, text=True, input=stdin, env={**os.environ, **(env or {})})
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(cmd[:9])}: {(p.stderr or p.stdout)[-1500:]}")
    return p.stdout or ("" if check else p.stderr)


def psql(sql, check=True):
    return sh("docker", "exec", "-i", f"{PROJECT}-postgres-1", "psql", "-U", "postgres", "-qAtX",
              "-v", "ON_ERROR_STOP=1", stdin=sql, check=check)


def api(path, body=None):
    req = urllib.request.Request(REST + path, json.dumps(body).encode() if body else None, {"Content-Type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=15))


def wait(what, fn, timeout=90, every=0.1):
    end, last = time.time() + timeout, None
    while time.time() < end:
        try:
            if fn():
                return
        except Exception as e:
            last = e
        time.sleep(every)
    raise TimeoutError(f"timed out waiting for {what}: {last}")


class Topic:
    def __init__(self, name):
        self.tp = TopicPartition(name, 0, 0)
        self.c = Consumer({"bootstrap.servers": BROKER, "group.id": "check", "log_level": 0})

    def end(self):
        deadline = time.time() + 150
        while time.time() < deadline:  # Kafka may be down on purpose
            try:
                return self.c.get_watermark_offsets(self.tp, timeout=5)[1]
            except KafkaException:
                time.sleep(1)
        raise RuntimeError("Kafka did not come back")

    def read(self, isolation):
        """Kafka transactions leave gaps in the offsets, so read until Kafka says that this is the end."""
        c = Consumer({"bootstrap.servers": BROKER, "group.id": "check", "log_level": 0, "isolation.level": isolation,
                      "enable.partition.eof": True})
        c.assign([self.tp])
        out = []
        while True:
            for m in c.consume(5000, timeout=10) or [None]:
                if m is not None and m.error() and m.error().code() == KafkaError._PARTITION_EOF:
                    self.next = m.offset()
                    c.close()
                    return out
                if m is None or m.error():
                    raise RuntimeError(f"cannot read the topic: {m and m.error()}")
                if m.value():  # None is a tombstone
                    out.append(wire.decode(m.value())[0])


def truth(types, how="peek"):
    """how: peek leaves the changes in the slot, get takes them out."""
    changes = []
    for line in psql(f"select data from pg_logical_slot_{how}_changes('referee', null, null)").splitlines():
        got = parse(line, KEYS)
        if got and got[0] == "public.orders":
            types.update(got[2])
            changes += [Change(c.op, (from_postgres("bigint", c.key[0]),),
                               c.row and {k: from_postgres(types[k], v) for k, v in c.row.items()}) for c in got[1]]
    return changes


def delivered(messages, types):
    out = []
    for m in messages:
        row = m["before"] if m["op"] == "d" else m["after"]
        key = (row["id"],)
        out.append(Change(m["op"], key, None if m["op"] == "d" else {k: from_debezium(types[k], v) for k, v in row.items()}))
    return out


def slot_active():
    return psql("select active from pg_replication_slots where slot_name = 'tool'").strip() == "t"


class Debezium:
    service = "debezium"

    def __init__(self, version):
        self.name = f"debezium {version}"

    def running(self):
        return [t["state"] for t in api("/connectors/c/status")["tasks"]] == ["RUNNING"]

    def start(self, first):
        sh("docker", "start", f"{PROJECT}-debezium-1")
        wait("the tool", lambda: api("/connectors") == ([] if first else ["c"]), 90, 0.5)
        if first:
            api("/connectors", {"name": "c", "config": {
                "connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.hostname": "postgres",
                "database.port": "5432", "database.user": "postgres", "database.password": "lab", "database.dbname": "postgres",
                "plugin.name": "pgoutput", "slot.name": "tool", "publication.name": "p", "publication.autocreate.mode": "disabled",
                "topic.prefix": "t", "snapshot.mode": "no_data", "decimal.handling.mode": "string", "binary.handling.mode": "base64",
                "time.precision.mode": "adaptive_time_microseconds"}})
        wait("streaming", slot_active, 60, 0.3)

    def restart(self):
        req = urllib.request.Request(REST + "/connectors/c/tasks/0/restart", b"", {"Content-Type": "application/json"}, method="POST")
        urllib.request.urlopen(req, timeout=30).read()


class Walferry:
    service, name = "walferry", "walferry"

    def running(self):
        return api("/status")[0]["phase"] == "running"

    def start(self, first):
        sh("docker", "start", f"{PROJECT}-walferry-1")
        wait("the tool", self.running, 60)

    def restart(self):
        sh("docker", "restart", "-t", "30", f"{PROJECT}-walferry-1")


def stop_tool(tool, how):
    """kill: power loss. stop: a normal stop, where the tool saves its last position first.
    restart: a stop and a start in one step, so that many fit in one run."""
    if how == "restart":
        return tool.restart()
    if how == "stop":
        sh("docker", "stop", "-t", "30", f"{PROJECT}-{tool.service}-1")
    else:
        sh("docker", "kill", "-s", "KILL", f"{PROJECT}-{tool.service}-1")
    # Postgres notices a dead client on its next send; do not let the old session hold the slot.
    psql("select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = 'tool' and active", check=False)


def rows_sql(first, last):
    # From a file: rows that COPY writes together share a WAL position.
    return f"""copy (select g, g % 97, 'new', g / 100.0, g / 3.0, g % 2 = 0, '{{"a": 1}}', null, null, current_date
                     from generate_series({first}, {last}) g) to '/tmp/rows';
               copy orders (id, customer, status, amount, ratio, paid, tags, big, raw, day) from '/tmp/rows';"""


def copies(size, stop, count):
    """One large COPY after another, so that there is always one to interrupt."""
    first = 1
    ahead = f"""select pg_current_wal_flush_lsn() - confirmed_flush_lsn > {size * 130}
                from pg_replication_slots where slot_name = 'tool'"""
    while not stop.is_set():
        try:
            if psql(ahead).strip() == "t":  # keep the next one ready, but do not build up a pile
                time.sleep(.1)
                continue
            psql(rows_sql(first, first + size - 1))
            count.append(size)
        except RuntimeError:  # Postgres was crashed on purpose, maybe just after the commit
            time.sleep(.3)
        first += size


def work_sql(rnd, n, spread=0, transactions=20):
    """Random work on the keys of session n, so sessions do not wait for each other."""
    sql = []
    for _ in range(transactions):
        sql.append("begin;")
        for _ in range(rnd.randint(1, 6)):
            k, v, r = n * 1000 + rnd.randint(1, 200) + 6000 * rnd.randint(0, spread), rnd.randint(1, 10**6), rnd.random()
            big = f"repeat(md5('{v}'), 200)"
            if r < .35:
                sql.append(f"insert into orders (id, customer, status, amount, paid, tags, big) values ({k}, {v}, 'n', {v}/100.0, true, "
                           f"'{{\"v\": {v}}}', {big}) on conflict (id) do update set customer = excluded.customer, amount = excluded.amount;")
            elif r < .7:
                sql.append(f"update orders set customer = {v}, ratio = {v}/7.0 where id = {k};")
            elif r < .8:
                sql.append(f"update orders set big = {big} where id = {k};")
            elif r < .85:
                sql.append(f"update orders set id = {k + 500} where id = {k} and not exists (select 1 from orders where id = {k + 500});")
            elif r < .9:
                sql.append(f"update orders set amount = 'NaN' where id = {k};")
            else:
                sql.append(f"delete from orders where id in ({k}, {k + 500});")
        sql.append("rollback;" if rnd.random() < .1 else "commit;")
    return "\n".join(sql)


def session(n, stop, count, spread=0):
    rnd = random.Random(n)
    while not stop.is_set():
        try:
            psql(work_sql(rnd, n, spread))
            count.append(20)
        except RuntimeError:  # Postgres was crashed on purpose; what was committed is in its log
            time.sleep(.3)


def crash_server(name):
    """The server dies without any goodbye and comes back; the tool must recover by itself."""
    sh("docker", "kill", "-s", "KILL", f"{PROJECT}-{name}-1")
    sh("docker", "start", f"{PROJECT}-{name}-1")


def real_table(types):
    names = list(types)
    text = psql("select json_build_array(" + ", ".join(f'"{n}"::text' for n in names) + ") from orders")
    rows = [{n: from_postgres(types[n], v) for n, v in zip(names, json.loads(line))} for line in text.splitlines()]
    return {(r["id"],): r for r in rows}


def main():
    a = argparse.ArgumentParser()
    a.add_argument("scenario", choices=["copy", "mix", "fill"])
    a.add_argument("--tool", choices=["walferry", "debezium"], default="walferry")
    a.add_argument("--version", default="3.8.0.Final")
    a.add_argument("--rows", type=int, default=None, help="rows of one COPY, or rows that exist before the tool starts")
    a.add_argument("--stops", type=int, default=4)
    a.add_argument("--how", choices=["kill", "stop", "both", "restart"], default="both")
    a.add_argument("--servers", action="store_true", help="also crash Postgres and Kafka now and then")
    a.add_argument("--avro", action="store_true", help="for walferry: Avro messages, with a schema registry")
    a.add_argument("--large", action="store_true", help="for walferry: read large values that an update did not touch from the table")
    a.add_argument("--cpus", default=None, help="for walferry; slow means more kills land in the middle of something")
    a.add_argument("--seed", type=int, default=None)
    a = a.parse_args()
    a.rows = a.rows or (20_000 if a.scenario == "copy" and a.tool == "walferry" else 100_000 if a.scenario == "fill" else 300_000)
    seed = a.seed if a.seed is not None else random.randrange(10**6)
    rnd = random.Random(seed)
    ours = a.tool == "walferry"
    env = {"DEBEZIUM_VERSION": a.version, "WALFERRY_IMAGE": os.environ.get("WALFERRY_IMAGE", "walferry:dev"),
           "WALFERRY_CPUS": a.cpus or {"copy": "0.1", "mix": "2", "fill": "0.2"}[a.scenario],
           "KAFKA_PORT": str(KAFKA_PORT), "TOOL_PORT": str(TOOL_PORT), "REGISTRY_PORT": str(wire.REGISTRY_PORT),
           "WALFERRY_CONFIG": "avro.toml" if a.avro else "large.toml" if a.large else "walferry.toml"}
    tool = Walferry() if ours else Debezium(a.version)
    dc = lambda *args: sh("docker", "compose", "-p", PROJECT, "--progress", "quiet", "-f", str(HERE / "compose.yaml"), *args, env=env)
    began = time.time()
    dc("down", "-v", "--remove-orphans")
    try:
        if not ours:
            dc("build", "-q", tool.service)
        dc("up", "-d", "--wait", "postgres", "kafka")
        if a.avro:
            dc("up", "-d", "registry")
        dc("up", "--no-start", "--no-build", tool.service)
        psql(SCHEMA + "select pg_create_logical_replication_slot('referee', 'test_decoding');")
        admin = AdminClient({"bootstrap.servers": BROKER, "log_level": 0})
        for f in admin.create_topics([NewTopic(f"t.public.{t}", 1, 1) for t in ("orders", "marker")]).values():
            f.result(30)
        orders, marker = Topic("t.public.orders"), Topic("t.public.marker")
        if a.scenario == "fill":
            psql(rows_sql(1, a.rows))
        stop, count, stopped, busy = threading.Event(), [], [], 0
        if a.scenario == "copy" and ours:
            work = [threading.Thread(daemon=True, target=copies, args=(a.rows, stop, count))]
        elif a.scenario == "copy":
            work = [threading.Thread(daemon=True, target=psql, args=(rows_sql(1, a.rows),))]
        else:
            work = [threading.Thread(daemon=True, target=session, args=(n, stop, count, 30 if a.scenario == "fill" else 0)) for n in range(6)]
        if a.scenario == "fill":
            [w.start() for w in work]
        tool.start(first=True)
        if ours and a.scenario != "fill":  # the copy of the empty tables must not meet the first rows
            wait("the first copy", lambda: "copying" not in json.dumps(api("/status")) and '"done"' in json.dumps(api("/status")), 30)
        if a.scenario != "fill":
            [w.start() for w in work]
        for n in range(a.stops):
            if a.scenario == "copy" and not ours:
                goal = a.rows * (n + 1) // (a.stops + 2)
                wait("part of the copy", lambda: orders.end() >= goal and tool.running(), 90, 0.02)
            else:
                before = orders.end()
                wait("new rows", lambda: orders.end() > before, 90, 0.02)
                time.sleep(rnd.uniform(0, {"copy": 2, "mix": 1.5, "fill": .8}[a.scenario]))
            how = a.how if a.how != "both" else rnd.choice(["stop", "kill", "kill"])
            if ours and a.scenario == "fill":
                busy += '"copying"' in json.dumps(api("/status"))
            stop_tool(tool, how)
            stopped.append(how)
            if a.servers and rnd.random() < .15:
                name = rnd.choice(["postgres", "kafka"])
                if rnd.random() < .5 and how != "restart":  # while the tool is down, or while it runs
                    crash_server(name)
                    tool.start(first=False)
                else:
                    if how != "restart":
                        tool.start(first=False)
                    crash_server(name)
                stopped.append(name)
            elif how != "restart":
                tool.start(first=False)
        time.sleep(1)
        stop.set()
        [w.join() for w in work]
        # When this row arrives, everything before it was delivered or lost.
        wait("Postgres", lambda: psql("insert into marker values (1) on conflict do nothing; select 1").strip() == "1", 60)
        wait("the marker row", lambda: marker.end() >= 1, 120)
        time.sleep(1)
        if a.scenario == "copy":
            per_lsn = float(psql("select count(*) / count(distinct lsn)::float from pg_logical_slot_peek_changes('referee', null, null)"))
            if per_lsn < 5:
                raise RuntimeError(f"the test is not valid: only {per_lsn:.1f} rows share a WAL position")
        types, copied = {}, a.scenario == "fill"
        want = truth(types)
        # Readers that see rows before the tool commits them may see repeats, but never a gap or an old end.
        res = compare(want, delivered(orders.read("read_uncommitted"), types), copied, read=a.large)
        ok, once = not res["bad"], {}
        if ours:  # readers of committed rows only must see each change exactly once
            events = delivered(orders.read("read_committed"), types)
            once = compare(want, events, copied, once=True, read=a.large)
            table = compare_tables(real_table(types), final_state(events))
            ok = ok and not once["bad"] and not (table["missing"] or table["extra"] or table["different"])
            ok = ok and (copied or once["events"] == once["changes"])
            # Nobody may be left with a placeholder when the values are read from the table.
            ok = ok and not (a.large and table["unknown_values"])
            res["repeated"] = res["events"] - once["events"]
            copies_seen = sum(e.op == "r" for e in events)
            once = {"committed_events": once["events"], "copied": copies_seen, "committed_bad": once["bad"],
                    "committed_examples": once["examples"][:2], "table": table, "restarts": api("/status")[0]["restarts"]}
            if copied:
                once["stops_while_copying"] = busy
            # A run in which nothing was interrupted proves nothing.
            if a.stops and "kill" in stopped and not (busy if copied else res["repeated"]):
                raise RuntimeError(f"the test is not valid: no kill interrupted anything (seed {seed}, stops {stopped}): {res}")
        ways = {w: stopped.count(w) for w in dict.fromkeys(stopped)}
        res = {"tool": tool.name, "scenario": a.scenario, "avro": a.avro, "large": a.large, "ok": ok, "seed": seed, "stopped": ways, **res, **once}
    except Exception:
        for name in (tool.service, "kafka", "postgres"):
            box = f"{PROJECT}-{name}-1"
            state = sh("docker", "inspect", "-f", "{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} since={{.State.StartedAt}}", box, check=False)
            p = subprocess.run(["docker", "logs", "--tail", "40", box], capture_output=True, text=True)
            print(f"== {name}: {state}", (p.stdout + p.stderr)[-5000:], file=sys.stderr)
        raise
    finally:
        dc("down", "-v", "--remove-orphans")
    res["seconds"] = round(time.time() - began)
    print(json.dumps(res, default=str))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())

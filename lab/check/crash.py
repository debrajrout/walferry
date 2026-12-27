#!/usr/bin/env python3
"""Stop or kill a CDC tool while it works, start it again, and compare Kafka with Postgres.

  copy: one COPY of many rows in one transaction (its rows can share a WAL position)
  mix:  inserts, updates, deletes, changed keys, large values and rollbacks from many sessions
"""
import argparse, json, os, pathlib, random, subprocess, sys, threading, time, urllib.request
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from compare import compare
from history import Change, parse
from values import from_debezium, from_postgres

HERE = pathlib.Path(__file__).parent
PROJECT, BROKER, REST = "walferry-check", "127.0.0.1:29092", "http://127.0.0.1:28083"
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
    return p.stdout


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
        return self.c.get_watermark_offsets(self.tp, timeout=5)[1]

    def read(self):
        end, pos, out = self.end(), 0, []
        self.c.assign([self.tp])
        while pos < end:
            for m in self.c.consume(5000, timeout=10) or [None]:
                if m is None or m.error():
                    raise RuntimeError(f"stopped at {pos} of {end}: {m and m.error()}")
                pos = m.offset() + 1
                if m.value():  # None is a tombstone
                    out.append(json.loads(m.value()))
        return out


def truth(types):
    changes = []
    for line in psql("select data from pg_logical_slot_peek_changes('referee', null, null)").splitlines():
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


def task_running():
    return [t["state"] for t in api("/connectors/c/status")["tasks"]] == ["RUNNING"]


def start_tool(first):
    sh("docker", "start", f"{PROJECT}-tool-1")
    wait("the tool", lambda: api("/connectors") == ([] if first else ["c"]), 90, 0.5)
    if first:
        api("/connectors", {"name": "c", "config": {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.hostname": "postgres",
            "database.port": "5432", "database.user": "postgres", "database.password": "lab", "database.dbname": "postgres",
            "plugin.name": "pgoutput", "slot.name": "tool", "publication.name": "p", "publication.autocreate.mode": "disabled",
            "topic.prefix": "t", "snapshot.mode": "no_data", "decimal.handling.mode": "string", "binary.handling.mode": "base64",
            "time.precision.mode": "adaptive_time_microseconds"}})
    wait("streaming", lambda: psql("select active from pg_replication_slots where slot_name = 'tool'").strip() == "t", 60, 0.3)


def stop_tool(how):
    """kill: power loss. stop: a normal stop, where the tool saves its last position first.
    restart: the same as stop, but only for the pipeline inside the running process (fast, so many fit in one run)."""
    if how == "restart":
        req = urllib.request.Request(REST + "/connectors/c/tasks/0/restart", b"", {"Content-Type": "application/json"}, method="POST")
        urllib.request.urlopen(req, timeout=30).read()
        return
    if how == "stop":
        sh("docker", "stop", "-t", "30", f"{PROJECT}-tool-1")
    else:
        sh("docker", "kill", "-s", "KILL", f"{PROJECT}-tool-1")
    # Postgres notices a dead client on its next send; do not let the old session hold the slot.
    psql("select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = 'tool' and active", check=False)


def copy(rows):
    psql(f"""copy (select g, g % 97, 'new', g / 100.0, g / 3.0, g % 2 = 0, '{{"a": 1}}', null, null, current_date
                   from generate_series(1, {rows}) g) to '/tmp/rows';
             copy orders (id, customer, status, amount, ratio, paid, tags, big, raw, day) from '/tmp/rows';""")


def session(n, stop, count):
    """Random work on this session's own keys, so sessions do not wait for each other."""
    rnd = random.Random(n)
    while not stop.is_set():
        sql = []
        for _ in range(20):
            sql.append("begin;")
            for _ in range(rnd.randint(1, 6)):
                k, v, r = n * 1000 + rnd.randint(1, 200), rnd.randint(1, 10**6), rnd.random()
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
        psql("\n".join(sql))
        count.append(20)


def main():
    a = argparse.ArgumentParser()
    a.add_argument("scenario", choices=["copy", "mix"])
    a.add_argument("--version", default="3.8.0.Final")
    a.add_argument("--rows", type=int, default=300_000)
    a.add_argument("--stops", type=int, default=4)
    a.add_argument("--how", choices=["kill", "stop", "both", "restart"], default="both")
    a = a.parse_args()
    env = {"DEBEZIUM_VERSION": a.version}
    dc = lambda *args: sh("docker", "compose", "--progress", "quiet", "-f", str(HERE / "compose.yaml"), *args, env=env)
    began = time.time()
    dc("down", "-v", "--remove-orphans")
    try:
        dc("build", "-q", "tool")
        dc("up", "-d", "--wait", "postgres", "kafka")
        dc("up", "--no-start", "tool")
        psql(SCHEMA + "select pg_create_logical_replication_slot('referee', 'test_decoding');")
        admin = AdminClient({"bootstrap.servers": BROKER, "log_level": 0})
        for f in admin.create_topics([NewTopic(f"t.public.{t}", 1, 1) for t in ("orders", "marker")]).values():
            f.result(30)
        orders, marker = Topic("t.public.orders"), Topic("t.public.marker")
        start_tool(first=True)
        stopped = []
        if a.scenario == "copy":
            threading.Thread(target=copy, args=(a.rows,), daemon=True).start()
            for n in range(a.stops):
                goal = a.rows * (n + 1) // (a.stops + 2)
                wait("part of the copy", lambda: orders.end() >= goal and task_running(), 90, 0.02)
                how = a.how if a.how != "both" else ("stop", "kill")[n % 2]
                stop_tool(how)
                stopped.append(f"{how} at {orders.end()}")
                if how != "restart":
                    start_tool(first=False)
        else:
            stop, count = threading.Event(), []
            work = [threading.Thread(target=session, args=(n, stop, count)) for n in range(6)]
            [w.start() for w in work]
            for n in range(a.stops):
                time.sleep(random.uniform(1, 4))
                how = a.how if a.how != "both" else ("stop", "kill")[n % 2]
                stop_tool(how)
                stopped.append(f"{how} at {orders.end()}")
                if how != "restart":
                    start_tool(first=False)
            time.sleep(2)
            stop.set()
            [w.join() for w in work]
        # When this row arrives, everything before it was delivered or lost.
        psql("insert into marker values (1)")
        wait("the marker row", lambda: marker.end() >= 1, 120)
        time.sleep(1)
        if a.scenario == "copy":
            per_lsn = float(psql("select count(*) / count(distinct lsn)::float from pg_logical_slot_peek_changes('referee', null, null)"))
            if per_lsn < 5:
                raise RuntimeError(f"the test is not valid: only {per_lsn:.1f} rows share a WAL position")
        types = {}
        want = truth(types)
        res = compare(want, delivered(orders.read(), types))
        res = {"tool": f"debezium {a.version}", "scenario": a.scenario, "ok": not res["bad"], "stopped": stopped, **res}
    finally:
        dc("down", "-v", "--remove-orphans")
    res["seconds"] = round(time.time() - began)
    print(json.dumps(res, default=str))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())

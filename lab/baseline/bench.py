#!/usr/bin/env python3
"""Measure Postgres -> Kafka CDC tools on the same machine and workload.

One cell = one tool setting x one workload, on fresh containers:
  1. start the tool, wait until it streams, then stop it
  2. write a backlog while it is down
  3. start it and let it catch up                -> throughput, CPU, peak memory
  4. write at a fixed rate                       -> end-to-end latency
  5. compare every row version in Postgres with Kafka -> lost / repeated / out of order

A number from a cell that fails step 5 is reported as FAIL, never as a speed.
"""
import argparse, http.client, json, pathlib, shutil, socket, subprocess, sys, threading, time, urllib.request
from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

HERE = pathlib.Path(__file__).parent
RUN = HERE / "run"
PROJECT = "walferry-baseline"
BROKER = "127.0.0.1:19092"
# rows in the backlog (all pipelines together), bytes per row, rows per transaction
WORKLOADS = {"narrow": (1_000_000, 200, 1000), "wide": (32_000, 20_000, 100)}
RATE, RATE_SECONDS = 2000, 15


def sh(*cmd, env=None, stdin=None, check=True):
    p = subprocess.run(cmd, capture_output=True, text=True, input=stdin, env=env)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(cmd[:8])}: {p.stderr[-1500:] or p.stdout[-1500:]}")
    return p.stdout


def compose(*args, heap=""):
    import os
    return sh("docker", "compose", "--progress", "quiet", "-f", str(HERE / "compose.yaml"),
              "--profile", "debezium", "--profile", "deltaforge", "--profile", "walferry", *args, env={**os.environ, "HEAP": heap})


def psql(db, sql):
    return sh("docker", "exec", "-i", f"{PROJECT}-postgres-1", "psql", "-U", "postgres", "-d", db,
              "-qAtX", "-v", "ON_ERROR_STOP=1", stdin=sql)


def wait(what, fn, timeout=90, every=0.5):
    end, last = time.time() + timeout, None
    while time.time() < end:
        try:
            if fn():
                return
        except Exception as e:  # not ready yet; shown if it never is
            last = e
        time.sleep(every)
    raise TimeoutError(f"timed out waiting for {what}: {last}")


class DockerSocket(http.client.HTTPConnection):
    def connect(self):
        host = sh("docker", "context", "inspect", "-f", "{{.Endpoints.docker.Host}}").strip()
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.connect(host.removeprefix("unix://"))


class Stats(threading.Thread):
    """Samples anonymous memory (page cache excluded) and CPU once a second."""

    def __init__(self, container):
        super().__init__(daemon=True)
        self.container, self.mem, self.cpu, self.on = container, [], [], True
        self.start()

    def run(self):
        c = DockerSocket("docker")
        c.request("GET", f"/containers/{self.container}/stats?stream=1")
        r = c.getresponse()
        while self.on:
            line = r.readline()
            if not line:
                return
            s = json.loads(line)
            anon = s.get("memory_stats", {}).get("stats", {}).get("anon")
            if anon:
                self.mem.append(anon / 2**20)
                self.cpu.append(s["cpu_stats"]["cpu_usage"]["total_usage"] / 1e9)

    def stop(self):
        self.on = False


class Debezium:
    # Shorter polling and bigger batches than the defaults: lower delay, more speed.
    TUNED = {"poll.interval.ms": "10", "max.batch.size": "8192", "max.queue.size": "32768",
             "max.queue.size.in.bytes": "33554432"}

    def __init__(self, heap, tuned=False):
        self.name, self.service = f"debezium-3.8.0 heap={heap}{' tuned' if tuned else ''}", "debezium"
        self.heap, self.extra = f"-Xms{heap} -Xmx{heap}", self.TUNED if tuned else {}

    def topic(self, i):
        return f"p{i}.public.orders"

    def api(self, path, body=None):
        req = urllib.request.Request(f"http://127.0.0.1:18083{path}", json.dumps(body).encode() if body else None,
                                     {"Content-Type": "application/json"})
        return json.load(urllib.request.urlopen(req, timeout=30))

    def create(self, n):
        wait("Kafka Connect", lambda: self.api("/connectors") == [])
        for i in range(n):
            self.api("/connectors", {"name": f"p{i}", "config": {
                "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
                "database.hostname": "postgres", "database.port": "5432", "database.user": "postgres",
                "database.password": "lab", "database.dbname": f"b{i}", "plugin.name": "pgoutput",
                "slot.name": f"slot{i}", "publication.name": "bench_pub", "publication.autocreate.mode": "disabled",
                "table.include.list": "public.orders", "topic.prefix": f"p{i}", "snapshot.mode": "no_data", **self.extra}})

    def prepare(self, n):
        pass


class DeltaForge:
    name, heap, service = "deltaforge-0.1.0-rc.1", "", "deltaforge"

    def topic(self, i):
        return f"df{i}.orders"

    def create(self, n):
        pass  # reads its pipelines from /cfg at start

    def prepare(self, n):
        cfg = RUN / "deltaforge"
        shutil.rmtree(cfg, ignore_errors=True)
        cfg.mkdir(parents=True)
        for i in range(n):
            dsn = f"postgres://postgres:lab@postgres:5432/b{i}?sslmode=disable"
            (cfg / f"p{i}.yaml").write_text(f"""apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: p{i}, tenant: bench}}
spec:
  source:
    type: postgres
    config: {{id: pg{i}, dsn: "{dsn}", slot: slot{i}, publication: bench_pub, tables: [public.orders]}}
  processors: []
  sinks:
    - type: kafka
      config:
        id: k{i}
        brokers: kafka:9092
        topic: df{i}.orders
        envelope: {{type: debezium}}
        encoding: json
        required: true
        client_conf: {{security.protocol: plaintext}}
""")
            (RUN / "dsn").write_text(dsn)
            sh("docker", "run", "--rm", "--network", f"{PROJECT}_default", "-v", f"{RUN / 'dsn'}:/dsn:ro",
               "-v", f"{PROJECT}_state:/state", "ghcr.io/vnvo/deltaforge:0.1.0-rc.1", "pg-publication",
               "--dsn-file", "/dsn", "register", "--publication", "bench_pub", "--confirm",
               "--storage-path", "/state/df.db")


class Walferry:
    heap, service = "", "walferry"

    def __init__(self, delivery, compression=None):
        self.name, self.delivery, self.compression = f"walferry {delivery} {compression or ''}".strip(), delivery, compression

    def topic(self, i):
        return f"w{i}.public.orders"

    def create(self, n):
        pass

    def prepare(self, n):
        text = '[http]\nlisten = "0.0.0.0:8083"\n[kafka]\nbrokers = "kafka:9092"\n'
        if self.compression:
            text += f'options = {{ "compression.type" = "{self.compression}" }}\n'
        for i in range(n):
            text += f"""[[pipeline]]
name = "p{i}"
slot = "slot{i}"
publication = "bench_pub"
topic_prefix = "w{i}"
backfill = "never"
delivery = "{self.delivery}"
postgres = {{ host = "postgres", database = "b{i}", user = "postgres", password = "lab", tls = "disable" }}
"""
        (RUN / "walferry.toml").write_text(text)

    def sent(self):
        """Transactions leave extra records in the topic, so its offsets cannot be counted."""
        with urllib.request.urlopen("http://127.0.0.1:18083/status", timeout=5) as r:
            return sum(p["changes"] for p in json.load(r))


class Reader(threading.Thread):
    """Reads committed rows as they become visible, and notes how long that took."""

    def __init__(self, topics):
        super().__init__(daemon=True)
        self.c = Consumer({"bootstrap.servers": BROKER, "log_level": 0, "group.id": "live", "fetch.wait.max.ms": 5,
                           "isolation.level": "read_committed"})
        self.c.assign([TopicPartition(t, 0, self.c.get_watermark_offsets(TopicPartition(t, 0), timeout=10)[1]) for t in topics])
        ahead = []
        for _ in range(9):  # the containers' clock against ours
            a = time.time()
            there = int(sh("docker", "exec", f"{PROJECT}-postgres-1", "date", "+%s%N")) / 1e9
            ahead.append((time.time() - a, there - (a + time.time()) / 2))
        self.ahead, self.delays, self.on = min(ahead)[1], [], True
        self.start()

    def run(self):
        while self.on:
            for m in self.c.consume(500, timeout=0.005):
                if not m.error() and m.value():
                    now = time.time() + self.ahead
                    self.delays.append(now * 1000 - int(json.loads(m.value())["after"]["written_us"]) / 1000)


def slots_active(n):
    return psql("postgres", "select count(*) from pg_replication_slots where active").strip() == str(n)


def total_messages(topics):
    c = Consumer({"bootstrap.servers": BROKER, "log_level": 0, "group.id": "w"})
    try:
        return sum(c.get_watermark_offsets(TopicPartition(t, 0), timeout=10)[1] for t in topics)
    finally:
        c.close()


def read_topic(topic):
    """Every row event as (append time ms, id, version, written at us), in topic order."""
    c = Consumer({"bootstrap.servers": BROKER, "log_level": 0, "group.id": "r", "enable.auto.commit": False, "enable.partition.eof": True,
                  "fetch.max.bytes": 50_000_000, "max.partition.fetch.bytes": 50_000_000})
    c.assign([TopicPartition(topic, 0, 0)])
    out = []
    while True:
        for m in c.consume(5000, timeout=10) or [None]:
            if m is not None and m.error() and m.error().code() == KafkaError._PARTITION_EOF:
                c.close()
                return out
            if m is None or m.error():
                raise RuntimeError(f"{topic}: cannot read: {m and m.error()}")
            value = json.loads(m.value()) if m.value() else {}
            after = value.get("payload", value).get("after")  # some tools wrap the event in "payload"
            if after:
                out.append((m.timestamp()[1], int(after["id"]), int(after["version"]), int(after["written_us"])))


def check(events, rows):
    """rows: {id: final version}. Each version 0..final must be there, in order."""
    seen, repeated, disorder = {}, 0, 0
    for _, id_, v, _ in events:
        s = seen.setdefault(id_, set())
        if v in s:
            repeated += 1
        elif s and v < max(s):
            disorder += 1
        s.add(v)
    lost = sum(len(set(range(v + 1)) - seen.get(i, set())) for i, v in rows.items())
    return {"lost": lost, "repeated": repeated, "out_of_order": disorder, "unknown": len(seen.keys() - rows.keys())}


def pct(xs, p):
    return sorted(xs)[min(len(xs) - 1, int(len(xs) * p))] if xs else None


def cell(tool, workload, n):
    total, size, per_tx = WORKLOADS[workload]
    rows = total // n
    res = {"tool": tool.name, "workload": workload, "pipelines": n}
    compose("down", "-v", "--remove-orphans")
    try:
        compose("up", "-d", "--wait", "postgres", "kafka")
        for i in range(n):
            psql("postgres", f"create database b{i}")
            psql(f"b{i}", """
                create table orders (id bigint generated always as identity primary key, version int not null default 0,
                                     written_us bigint not null default extract(epoch from clock_timestamp()) * 1000000,
                                     status text not null default 'new', note text not null);
                alter table orders alter note set storage external;
                create publication bench_pub for table orders;""")
        topics = [tool.topic(i) for i in range(n)]
        admin = AdminClient({"bootstrap.servers": BROKER, "log_level": 0})  # must outlive the futures
        for f in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).values():
            f.result(30)
        compose("up", "--no-start", tool.service, heap=tool.heap)
        tool.prepare(n)
        box = f"{PROJECT}-{tool.service}-1"
        sh("docker", "start", box)
        tool.create(n)
        wait("all slots streaming", lambda: slots_active(n), 120)
        # One row through every pipeline proves it works before the clock starts.
        for i in range(n):
            psql(f"b{i}", "insert into orders (note) values ('warm-up')")
        wait("warm-up rows", lambda: total_messages(topics) >= n, 60)
        time.sleep(6)
        sh("docker", "stop", "-t", "30", box)

        fill = f"""do $$ begin for t in 1..{rows // per_tx} loop
            insert into orders (note) select repeat(md5(random()::text), {size // 32}) from generate_series(1, {per_tx});
            commit; end loop; end $$"""
        ts = [threading.Thread(target=psql, args=(f"b{i}", fill)) for i in range(n)]
        [t.start() for t in ts]; [t.join() for t in ts]

        count = (lambda: before + tool.sent()) if tool.service == "walferry" else (lambda: total_messages(topics))
        before = n if tool.service == "walferry" else total_messages(topics)
        want = before + rows // per_tx * per_tx * n
        sh("docker", "start", box)
        stats = Stats(box)
        wait("the backlog", lambda: count() >= want, 240)
        time.sleep(1.2)
        res["catch_up_peak_mb"], res["catch_up_cpu_s"] = round(max(stats.mem)), round(stats.cpu[-1], 1)
        mark = len(stats.mem)

        script = """\\set r random(1, 1000)
            insert into orders (note) values (repeat(md5(random()::text), 6));
            update orders set version = version + 1, written_us = extract(epoch from clock_timestamp()) * 1000000 where id = :r;"""
        def steady(i):
            sh("docker", "exec", "-i", f"{PROJECT}-postgres-1", "pgbench", "-n", "-U", "postgres", "-f", "/dev/stdin",
               "-c", "2", "-R", str(RATE / 2 / n), "-T", str(RATE_SECONDS), f"b{i}", stdin=script)
        reader = Reader(topics) if tool.service == "walferry" else None
        started = time.time() * 1000
        ts = [threading.Thread(target=steady, args=(i,)) for i in range(n)]
        [t.start() for t in ts]; [t.join() for t in ts]
        res["steady_peak_mb"] = round(max(stats.mem[mark:]))
        res["steady_cores"] = round((stats.cpu[-1] - stats.cpu[mark]) / (len(stats.cpu) - 1 - mark), 2)

        def versions(i):
            return {int(a): int(b) for a, b in (l.split("|") for l in psql(f"b{i}", "select id, version from orders").split())}
        final = [versions(i) for i in range(n)]
        want = sum(len(r) + sum(r.values()) for r in final)
        try:
            wait("the last events", lambda: count() >= want, 30)
        except TimeoutError:
            pass  # the check below reports exactly what is missing
        stats.stop()
        if reader:
            time.sleep(1)
            reader.on = False

        drained, latency, bad = [], [], {}
        for i, t in enumerate(topics):
            ev = read_topic(t)
            for k, v in check(ev, final[i]).items():
                bad[k] = bad.get(k, 0) + v
            drained += [e[0] for e in ev if 1 < e[1] <= 1 + rows and e[2] == 0]
            latency += [e[0] - e[3] / 1000 for e in ev if e[3] / 1000 > started]
        seconds = (max(drained) - min(drained)) / 1000
        res |= {"rows_per_s": round(len(drained) / seconds), "mb_per_s": round(len(drained) * size / seconds / 1e6, 1),
                "p50_ms": round(pct(latency, .5)), "p99_ms": round(pct(latency, .99)), "steady_events": len(latency), **bad}
        if reader:
            res |= {"visible_p50_ms": round(pct(reader.delays, .5)), "visible_p99_ms": round(pct(reader.delays, .99))}
        res["ok"] = not (bad["lost"] or bad["out_of_order"] or bad["unknown"])
    except Exception as e:
        res |= {"ok": False, "error": f"{type(e).__name__}: {e}"[:600]}
        p = subprocess.run(["docker", "logs", "--tail", "400", f"{PROJECT}-{tool.service}-1"], capture_output=True, text=True)
        logs = p.stdout + p.stderr
        RUN.mkdir(exist_ok=True)
        (RUN / f"fail-{tool.service}-{workload}-{n}-{int(time.time())}.log").write_text(logs)
    finally:
        compose("down", "-v", "--remove-orphans")
    return res


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--tools", default="debezium:512m,debezium:1g,debezium:1g:tuned,debezium:2g,deltaforge")
    a.add_argument("--cells", default="narrow:1,narrow:8,wide:8")
    a.add_argument("--out", default=str(RUN / "results.jsonl"))
    a = a.parse_args()
    RUN.mkdir(exist_ok=True)
    for t in a.tools.split(","):
        for c in a.cells.split(","):
            w, n = c.split(":")
            start = time.time()
            r = cell(Walferry(*t.split(":")[1:]) if t.startswith("walferry") else Debezium(t.split(":")[1], t.endswith(":tuned")) if t.startswith("debezium") else DeltaForge(), w, int(n))
            r["cell_s"] = round(time.time() - start)
            print(json.dumps(r), flush=True)
            with open(a.out, "a") as f:
                f.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    sys.exit(main())

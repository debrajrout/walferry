#!/usr/bin/env python3
"""One walferry under steady load for days, with a crash now and then.

Work runs in rounds. At the end of a round the work pauses, and everything that Kafka got in the
round is compared with Postgres, change by change. So nothing has to be kept for days. It stops at the first difference.
At the end, memory, disk and the Postgres log must not have kept growing. Each round is a line in lab/check/run/soak.jsonl
"""
import argparse, collections, json, os, random, signal, statistics, sys, threading, time
from confluent_kafka.admin import AdminClient, NewTopic
from compare import compare, compare_tables
from crash import (BROKER, HERE, LAB, PROJECT, SCHEMA, KAFKA_PORT, TOOL_PORT, Topic, Walferry, api, crash_server, delivered, psql,
                   real_table, sh, stop_tool, truth, wait, work_sql)
from history import UNCHANGED
import wire

SESSIONS = 4
WATCHED = {"memory_mb": 15, "wal_kept_mb": 200, "postgres_disk_mb": 500, "kafka_disk_mb": 500}


class Load:
    """Sessions that share one speed and can be paused between two transactions."""

    def __init__(self, rate, seed):
        self.rate, self.go, self.busy = rate, threading.Event(), [threading.Lock() for _ in range(SESSIONS)]
        for n in range(SESSIONS):
            threading.Thread(daemon=True, target=self.run, args=(n, random.Random(seed + n))).start()

    def run(self, n, rnd):
        while True:
            self.go.wait()
            began = time.time()
            with self.busy[n]:
                if not self.go.is_set():
                    continue
                try:
                    psql(work_sql(rnd, n, transactions=100))
                except RuntimeError:  # Postgres was crashed on purpose; what was committed is in its log
                    time.sleep(.3)
            # 100 transactions make about 230 changes: some touch no row, some are rolled back.
            time.sleep(max(0, 230 * SESSIONS / self.rate - (time.time() - began)))

    def pause(self):
        self.go.clear()
        for lock in self.busy:
            with lock:
                pass


def megabytes(text):
    units = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "B": 1 / 1024**2}
    unit = next(u for u in units if text.endswith(u))
    return float(text.removesuffix(unit)) * units[unit]


def measure():
    box = lambda name: f"{PROJECT}-{name}-1"
    status = api("/status")[0]
    return {
        "memory_mb": round(megabytes(sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", box("walferry")).split(" / ")[0].strip()), 1),
        "wal_kept_mb": int(psql("select pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint / 1048576 from pg_replication_slots where slot_name = 'tool'")),
        "postgres_disk_mb": int(sh("docker", "exec", box("postgres"), "sh", "-c", "du -sm $PGDATA 2>/dev/null; true").split()[0]),
        "kafka_disk_mb": int(sh("docker", "exec", box("kafka"), "sh", "-c", "du -sm /tmp/kafka-logs 2>/dev/null; true").split()[0]),
        "delay_ms": status.get("delay_ms"), "restarts": status["restarts"]}


def apply(table, events):
    """The table that a reader has after these events, going on from the last round."""
    for e in events:
        if e.op == "d":
            table.pop(e.key, None)
        else:
            old = table.get(e.key, {})
            table[e.key] = {k: old.get(k, v) if v == UNCHANGED else v for k, v in e.row.items()}


def grew(values, slack):
    """True if the last quarter is clearly above the second quarter. The first one is warming up."""
    n = len(values) // 4
    if n < 5:
        return False
    early, late = statistics.median(values[n:2 * n]), statistics.median(values[-n:])
    return late > early * 1.25 + slack


def longest(values, starts):
    """The longest stretch without a new start of walferry. A new start frees all memory, and would hide a leak."""
    edges = [0, *starts, len(values)]
    return max((values[a:b] for a, b in zip(edges, edges[1:])), key=len)


def remarks(changes, before, slept):
    """What is odd about the work of this round, and whether it leaves nothing to trust."""
    notes = [f"the computer slept {slept:.0f} s"] if slept >= 2 else []
    if before and changes < statistics.median(before) / 2:
        notes.append(f"only {changes / statistics.median(before):.0%} of the usual work")
    return notes, changes == 0 and slept < 2


def interrupt(tool, kind):
    if kind in ("postgres", "kafka"):
        crash_server(kind)
    else:
        stop_tool(tool, kind)
        tool.start(first=False)


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--hours", type=float, default=72)
    a.add_argument("--rate", type=int, default=1000, help="changes per second, about")
    a.add_argument("--round", type=int, default=60, help="seconds of work between two comparisons")
    a.add_argument("--stop-every", type=float, default=360, help="minutes between two crashes, about; 0 for none")
    a.add_argument("--seed", type=int, default=None)
    a = a.parse_args()
    seed = a.seed if a.seed is not None else random.randrange(10**6)
    rnd, tool = random.Random(seed), Walferry()
    image = os.environ.get("WALFERRY_IMAGE", "walferry:dev")
    env = {"WALFERRY_IMAGE": image, "KAFKA_PORT": str(KAFKA_PORT), "TOOL_PORT": str(TOOL_PORT), "REGISTRY_PORT": str(wire.REGISTRY_PORT)}
    dc = lambda *args: sh("docker", "compose", "-p", PROJECT, "--progress", "quiet", "-f", str(HERE / "compose.yaml"), *args, env=env)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    out = HERE / "run"
    out.mkdir(exist_ok=True)
    log = open(out / f"soak{LAB or ''}.jsonl", "w", buffering=1)
    dc("down", "-v", "--remove-orphans")
    dc("up", "-d", "--wait", "postgres", "kafka")
    dc("up", "--no-start", "--no-build", "walferry")
    psql(SCHEMA + "select pg_create_logical_replication_slot('referee', 'test_decoding');")
    # Kafka may forget what was compared long ago.
    keep = {"retention.bytes": str(2 * 1024**3), "segment.bytes": str(128 * 1024**2)}
    admin = AdminClient({"bootstrap.servers": BROKER, "log_level": 0})
    for f in admin.create_topics(
            [NewTopic(f"t.public.{t}", 1, 1, config=keep) for t in ("orders", "marker")]).values():
        f.result(30)
    orders, marker = Topic("t.public.orders"), Topic("t.public.marker")
    tool.start(first=True)
    wait("the first copy", lambda: "copying" not in json.dumps(api("/status")) and '"done"' in json.dumps(api("/status")), 30)
    print(f"soak test of {image}: {a.hours:g} hours, about {a.rate} changes per second, seed {seed}", flush=True)

    load, types, table, seen = Load(a.rate, seed), {}, {}, collections.defaultdict(list)
    total, stops, number, problem, starts = 0, collections.Counter(), 0, None, []
    began = time.time()
    crash_at = began + a.stop_every * 60 * rnd.uniform(.5, 1.5) if a.stop_every else float("inf")
    try:
        while time.time() - began < a.hours * 3600 and not problem:
            number, until, happened = number + 1, time.time() + a.round, []
            clocks = time.time() - time.monotonic()  # the second one stands still while the computer sleeps
            load.go.set()
            while time.time() < until:
                if time.time() >= crash_at:
                    kind = rnd.choice(["kill", "stop", "postgres", "kafka"])
                    interrupt(tool, kind)
                    happened.append(kind)
                    crash_at = time.time() + a.stop_every * 60 * rnd.uniform(.5, 1.5)
                time.sleep(.2)
            wait("the tool", tool.running, 120, .5)
            numbers = measure()
            load.pause()
            # When this row can be read, everything before it was delivered or lost.
            wait("Postgres", lambda: psql(f"insert into marker values ({number}) on conflict do nothing; select 1").strip() == "1", 60)

            def marked():
                got = [m["after"]["id"] for m in marker.read("read_committed")]
                marker.tp.offset = marker.next
                return number in got
            wait("the marker row", marked, 120, .3)
            want = truth(types, "get")
            psql("checkpoint")  # or a crash of Postgres would bring the changes back that were just taken
            got = delivered(orders.read("read_committed"), types)
            orders.tp.offset = orders.next
            res = compare(want, got, once=True)
            apply(table, got)
            tables = compare_tables(real_table(types), table)
            if res["bad"] or res["events"] != res["changes"] or tables["missing"] or tables["extra"] or tables["different"]:
                problem = {"round": number, **res, "table": tables}
            slept = max(0, time.time() - time.monotonic() - clocks)
            notes, empty = remarks(res["changes"], seen["changes"], slept)
            if empty:
                problem = problem or {"round": number, "error": "Postgres made no changes, so this round checked nothing"}
            seen["changes"].append(res["changes"])
            total += res["changes"]
            stops.update(happened)
            if {"kill", "stop"} & set(happened):
                starts.append(len(seen["memory_mb"]))
            for k in WATCHED:
                seen[k].append(numbers[k])
            minutes = int(time.time() - began) // 60
            log.write(json.dumps({"round": number, "minutes": minutes, "changes": res["changes"], "events": res["events"], "bad": res["bad"],
                                  "table": tables, "stops": happened, "slept": round(slept), **numbers}) + "\n")
            names = {"kill": "walferry killed", "stop": "walferry stopped", "postgres": "Postgres killed", "kafka": "Kafka killed"}
            print(f"{minutes // 60:3}:{minutes % 60:02}  {'FAILED' if problem else 'ok'}  {res['changes']:>7,} changes checked  {total:>13,} in total"
                  f"  memory {numbers['memory_mb']:>5.1f} MB  {', '.join([names[h] for h in happened] + notes)}".rstrip(), flush=True)
    except KeyboardInterrupt:
        print("stopped by hand", flush=True)
    except Exception as e:
        problem = {"round": number, "error": repr(e)}
    grown = [k for k, slack in WATCHED.items() if grew(longest(seen[k], starts) if k == "memory_mb" else seen[k], slack)]
    ok = not problem and not grown and number > 0
    print(json.dumps({"ok": ok, "image": image, "hours": round((time.time() - began) / 3600, 2), "rounds": number, "changes": total,
                      "stops": dict(stops), "seed": seed, "kept_growing": grown, "problem": problem,
                      **{k: {"middle": statistics.median(v), "highest": max(v), "last": v[-1]} for k, v in seen.items() if v and k in WATCHED}}, default=str))
    if problem:
        for name in ("walferry", "kafka", "postgres"):
            (out / f"soak{LAB or ''}-{name}.log").write_text(sh("sh", "-c", f"docker logs --tail 2000 {PROJECT}-{name}-1 2>&1", check=False))
        print(f"The servers are still up, to look at them. To remove them: docker compose -p {PROJECT} down -v", file=sys.stderr)
    else:
        dc("down", "-v", "--remove-orphans")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

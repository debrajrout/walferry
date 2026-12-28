#!/usr/bin/env python3
"""How much Kafka stores, and what it costs, for each format and compression. Every setting reads the same backlog.

Rows look like those of a shop: names, addresses, states, prices, times, a uuid and a small JSON document.
Usage: compress.py [rows]. Results: lab/baseline/run/compress.jsonl"""
import json, statistics, sys, time
from bench import PROJECT, RUN, Stats, compose, psql, sh, wait
import urllib.request

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 600_000
CODECS = [("none", None), ("lz4", None), ("zstd", 1), ("zstd", 3)]
SETTINGS = [(e, c, l) for e in ("json", "avro") for c, l in CODECS]
ROUNDS = 3
TABLE = """create table orders (id bigint generated always as identity primary key, number uuid not null default gen_random_uuid(),
    customer text not null, email text not null, city text, status text not null, amount numeric(12,2) not null, paid boolean not null,
    created_at timestamptz not null, updated_at timestamp not null, details jsonb);
create publication bench_pub for table orders;"""
FILL = f"""insert into orders (customer, email, city, status, amount, paid, created_at, updated_at, details)
select f || ' ' || l, lower(f) || '.' || lower(l) || g % 5000 || '@example.com', (array['Berlin','Lagos','Lima','Oslo','Pune','Quito','Seoul','Turin'])[1 + g % 8],
    (array['new','paid','packed','sent','delivered'])[1 + (random() * 4)::int], (random() * 900)::numeric(12,2), random() < .8,
    timestamptz '2026-01-01' + g * interval '7 seconds', timestamp '2026-01-01' + g * interval '7.123456 seconds',
    jsonb_build_object('items', (random() * 5)::int, 'coupon', case when random() < .2 then 'SAVE' || (random() * 99)::int end, 'channel', (array['web','app','shop'])[1 + g % 3])
from (select g, (array['Ada','Ben','Chioma','Dev','Elif','Farid','Grace','Hiro','Ines','Jonas'])[1 + (random() * 9)::int] f,
    (array['Adeyemi','Brown','Costa','Dutta','Eriksen','Fischer','Garcia','Haddad','Ito','Jensen'])[1 + (random() * 9)::int] l from generate_series({{}}, {{}}) g) x;"""


def config(name, encoding, codec, level):
    options = f'"compression.type" = "{codec}"' + (f', "compression.level" = "{level}"' if level else "")
    return f"""[http]
listen = "0.0.0.0:8083"
[kafka]
brokers = "kafka:9092"
options = {{ {options} }}
[schema_registry]
url = "http://registry:8081"
[[pipeline]]
name = "{name}"
slot = "{name}"
publication = "bench_pub"
topic_prefix = "{name}"
backfill = "never"
encoding = "{encoding}"
postgres = {{ host = "postgres", database = "postgres", user = "postgres", password = "lab", tls = "disable" }}
"""


def main():
    RUN.mkdir(exist_ok=True)
    compose("--profile", "registry", "down", "-v", "--remove-orphans")
    try:
        compose("--profile", "registry", "up", "-d", "--wait", "postgres", "kafka", "registry")
        psql("postgres", TABLE)
        names = {(i, r): f"s{i}_{r}" for r in range(ROUNDS) for i in range(len(SETTINGS))}
        for name in names.values():
            psql("postgres", f"select pg_create_logical_replication_slot('{name}', 'pgoutput')")
        for at in range(0, ROWS, 2000):
            psql("postgres", FILL.format(at + 1, at + 2000)) if ROWS <= 2000 else None
        if ROWS > 2000:
            psql("postgres", "do $$ begin for t in 0..%d loop %s commit; end loop; end $$" % (ROWS // 2000 - 1, FILL.format("t * 2000 + 1", "t * 2000 + 2000")))
        box, results = f"{PROJECT}-walferry-1", {}
        for (i, r), name in names.items():
            (RUN / "walferry.toml").write_text(config(name, *SETTINGS[i]))
            compose("up", "-d", "--force-recreate", "--no-deps", "walferry")
            stats, first = Stats(box), None

            def done():
                nonlocal first
                p = json.load(urllib.request.urlopen("http://127.0.0.1:18083/status", timeout=5))[0]
                if p["changes"] and first is None:
                    first = time.time(), p["changes"]
                return p["changes"] >= ROWS
            wait(f"{name}", done, 120, 0.01)
            speed = (ROWS - first[1]) / (time.time() - first[0])
            time.sleep(1.5)
            size = int(sh("docker", "exec", f"{PROJECT}-kafka-1", "sh", "-c", f"cat $(find / -path '*/{name}.public.orders-0/*.log' 2>/dev/null) | wc -c"))
            sh("docker", "stop", "-t", "20", box)
            results.setdefault(i, []).append((speed, size / ROWS, stats.cpu[-1] / ROWS * 1e6, max(stats.mem)))
        for i, (encoding, codec, level) in enumerate(SETTINGS):
            speed, size, cpu, memory = (statistics.median(x) for x in zip(*results[i]))
            res = {"encoding": encoding, "compression": codec + (f" {level}" if level else ""), "rows_per_s": round(speed), "bytes_per_row": round(size),
                   "cpu_us_per_row": round(cpu, 2), "peak_mb": round(memory), "all_rows_per_s": [round(x[0]) for x in results[i]]}
            print(json.dumps(res), flush=True)
            with open(RUN / "compress.jsonl", "a") as f:
                f.write(json.dumps({"at": time.strftime("%F %T"), "rows": ROWS, **res}) + "\n")
    finally:
        compose("--profile", "registry", "down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()

# Correctness checker and crash tests

This lab checks that a Postgres to Kafka tool loses, repeats or reorders no change. It runs the tool in
Docker, changes the data in Postgres, stops or kills the tool and the servers now and then, and then
compares what Postgres says with what is in Kafka, row by row.

The checker is a separate Python program. It shares no code with the connector.

## Files

| File | What it does |
|---|---|
| `crash.py` | Runs one scenario and stops or kills the tool while it works. Then it compares the result. |
| `quickstart.py` | Runs the commands of the quickstart page, in order, and compares the output with what the page shows. |
| `edge.py` | 19 special cases, one after the other on one stack. |
| `same.py` | Checks that walferry and Debezium write the same message for the same change. With `--avro` it compares Avro messages and their schemas. With `--theirs` it prints only what Debezium sends. |
| `gate.py` | Runs `crash.py` many times, on three labs side by side, until enough stops were survived. Its `mix` lab takes turns: Avro, then large values read from the table. |
| `soak.py` | One walferry under steady load for days, with a crash now and then. After each minute of work it compares what arrived, and it watches memory and disk. |
| `wire.py` | Helper for the other scripts: reads and decodes Kafka messages, JSON or Avro. An Avro message names its schema by number. |
| `test_check.py` | Tests of the checker itself. It must catch each kind of damage. |
| `compare.py`, `history.py`, `values.py` | Helpers: the expected history, the comparison and the value reading. |
| `compose.yaml`, `walferry.toml`, `avro.toml` | The Postgres 17, Kafka 4.1.1 and Schema Registry 8.3.0 stack, and the walferry configs for the lab (`avro.toml` for Avro). |

### `crash.py`

Scenarios:

- `copy`: one `COPY` of many rows in one transaction. Its rows can share one WAL position.
- `mix`: inserts, updates, deletes, changed keys, large values and rollbacks, from many sessions.
- `fill`: the same kind of work, while the tool copies the rows that existed before it started.

Main options: `--tool walferry|debezium`, `--version` (Debezium version, default `3.8.0.Final`),
`--rows`, `--stops` (default 4), `--how kill|stop|both|restart`, `--servers` (also crash Postgres and
Kafka now and then), `--avro` (for walferry: Avro messages, with a schema registry), `--cpus` (slows walferry,
so more kills land in the middle of work), `--seed`.

### `edge.py`

Odd situations, one after the other. Run all, or name the cases you want.

- `lost_position`: a missing change stops the pipeline with a clear message. It never looks healthy.
- `reset`: after a lost slot, `walferry reset` and a new start bring the data back. Reset refuses while the
  pipeline runs.
- `second_instance`: a second copy of a pipeline waits. If the first one hangs, the second takes over, and
  the first can write nothing more.
- `altered_tables`: columns are added, dropped, renamed and retyped, and the primary key changes, while
  walferry streams. Each message matches the table as it was at that moment.
- `altered_while_copying`: columns are added and dropped during a 150,000-row copy. All rows arrive with
  their final values.
- `partitions_and_filters`: a partitioned table, a row filter and a column list. Only the published rows and
  columns are sent.
- `keyless_and_truncate`: tables without a primary key, a unique index used as key, and `REPLICA IDENTITY
  FULL`. `TRUNCATE` is only counted and logged.
- `quiet_table_busy_server`: a published table is quiet while other tables get many writes. The slot still
  moves, so Postgres can drop old log files.
- `large_rows`: 20 MB and 30 MB text values arrive intact. An unchanged large value in an update arrives as
  Debezium's placeholder text.
- `large_values_read`: with `large_values = "read"`, updates carry real values: also in one transaction, with a new key,
  with rows of 5 MB, and when the table is renamed or dropped. A commit that nobody can see yet is waited for.
- `huge_transaction`: 2 million rows in one transaction and a slow Kafka, in a 128 MB container, without a restart.
- `table_added_later`: a table added to the publication while walferry runs is copied, including the rows of
  a transaction that was open at that time.
- `at_least_once`: four hard kills during inserts. Every row still arrives. Repeats are allowed in this mode.
- `encrypted`: TLS to Postgres. A wrong or unknown certificate is refused on both connections, with
  `verify-full`.
- `encrypted_kafka`: TLS and a password (SCRAM) to Kafka, also with the system's own certificates and while Kafka
  restarts. An unknown certificate, a wrong host name and a wrong password are refused, and `/status` says why.
- `failover`: a real standby is promoted. Once under load, when it has everything that Kafka has: walferry goes on and
  Kafka holds exactly the rows of the new primary. Once when Kafka has more: walferry stops, even though the new
  primary has already written past the old position. Once when the standby never copied the slot: walferry stops and
  does not make a new slot by itself, because that would skip changes.
- `odd_names`: spaces, quotes, dashes and non-ASCII letters in schema, table and column names. The topic for
  `"Order Lines"` is `Order_Lines`.
- `text_keys`: a table keyed by text, number and uuid, with tricky sort orders, `NaN` and `Infinity`. The
  copy neither skips nor repeats rows.
- `avro_and_its_registry`: the schema registry goes away and comes back, columns are added, dropped and widened,
  and a change that readers cannot follow waits until a person allows it.

### `same.py`

Walferry and Debezium read the same changes, and every message must be the same, field by field. The
known differences are listed on purpose in `DIFFERENT`, each with its reason.

### `gate.py`

Runs three labs side by side, each with one scenario. Each run of `copy` has 15 kills. Each run of `mix`
has 25 stops and `fill` has 12, both with server crashes. Each run starts on a fresh stack. It stops when the total
reaches `--stops` (default 1000), or at the first failed run. Results go to `run/gate.jsonl`. The log of a
failed run goes to `run/`.

### `soak.py`

The other tests start fresh each time. This one keeps the same servers and the same walferry for days, to find what only
time shows: a slow leak, a disk that fills up, a slot that stops moving.

It works in rounds of one minute. Then the work pauses for about 25 seconds, and every change of that round is compared with
Postgres, as in `crash.py`, for readers of committed rows. It also compares the whole table. The test stops at the first
difference and leaves the servers up, to look at them.
About every six hours it kills or stops walferry, or kills Postgres or Kafka.

A round also says when the computer slept or when Postgres made much less work than usual. A round without any change fails.

At the end it compares the last quarter of the run with the second one. The test fails if disk use or the log that Postgres
keeps for walferry went on growing. For memory it looks at the longest stretch without a new start of walferry.

```sh
export WALFERRY_IMAGE=ghcr.io/debrajrout/walferry:0.1.0-rc.1
nohup python lab/check/soak.py --hours 72 > soak.log 2>&1 &
tail -f soak.log
```

It needs about 4 cores, 8 GB of memory and 20 GB of disk, on a computer that does not sleep (a laptop also sleeps when you close its lid). Options: `--hours` (default 72),
`--rate` (changes per second, about; default 1000), `--round` (seconds), `--stop-every` (minutes between crashes, 0 for none) and
`--seed`. Each round is one line in `run/soak.jsonl`.

### `test_check.py`

Unit tests of the comparison. They feed it exact copies and damaged copies of a history, and check that
the damage is found.

## Running it

You need Docker with Compose, and Python 3 with the packages in `lab/requirements.txt`
(`confluent-kafka`).

```sh
python3 -m venv .venv && . .venv/bin/activate
pip install -r lab/requirements.txt
docker build -t walferry:dev .            # from the repository root, once per code change
```

Run these from the repository root:

```sh
python -m unittest discover lab/check            # checker tests, no containers
LAB=5 python lab/check/edge.py                   # all 19 cases
LAB=5 python lab/check/edge.py reset lost_position
LAB=7 python lab/check/same.py                   # walferry and Debezium messages
LAB=8 python lab/check/same.py --avro            # Avro messages and their schemas
LAB=7 python lab/check/same.py --theirs TABLE    # only what Debezium sends, for the named tables
python lab/check/crash.py mix --avro --servers --stops 25
python lab/check/crash.py mix --large --servers --stops 25   # large values read from the table
python lab/check/crash.py copy --stops 15 --how kill
python lab/check/crash.py mix --servers --stops 25
python lab/check/gate.py --stops 1000            # long run, three labs at once
python lab/check/soak.py --hours 1 --stop-every 8  # the several-day test, for one hour
```

To test Debezium, add `--tool debezium --version 3.8.0.Final` (or another version) to `crash.py`.
The Debezium image is built from `lab/baseline/connect`.

`LAB=<number>` sets the lab's own names and ports: Docker project `walferry-check<number>`, Kafka on
`29092+<number>`, and the tool on `28083+<number>`. Labs with different numbers can run side by side.
`LAB` defaults to 0 for `crash.py`, 5 for `edge.py` and 7 for `same.py`.

Each `crash.py` run prints one JSON line at the end: whether it passed, how many stops of each kind it
made, and how many changes it checked.

## Results

- With 300,000 rows in one `COPY` and 20 restarts, Debezium 3.6.0 lost 570 rows. The bug is fixed in later
  versions. Debezium 3.8.0 passes the same test.

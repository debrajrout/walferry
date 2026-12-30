# walferry

**Every Postgres change gets across. Sink it whenever you like.**

walferry is one small Rust program that carries every insert, update and delete from Postgres to Kafka (this is
called change data capture, or CDC). It writes the same messages as Debezium, so what reads Debezium topics can read
walferry's too. There is no JVM.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/images/race.png">
  <img src="docs/images/race.gif" width="100%" alt="Three ships carry a million rows from Postgres to Kafka. walferry needs 46 MB and 3.3 seconds, DeltaForge 199 MB and 4.5 seconds, Debezium 674 MB and 13 seconds.">
</picture>

**[Try it](examples/quickstart)** &nbsp; **[Docs](https://debrajrout.github.io/walferry/)** &nbsp; **[All numbers](lab/baseline/README.md)** &nbsp; **[Download](https://github.com/debrajrout/walferry/releases)**

> **Only a trial version is out** (`0.1.0-rc.1`), and nobody has used walferry in production yet. Debezium has many years of
> that. Do not use walferry for anything important before 0.1.

## Small and fast

| The same load for each tool | walferry | DeltaForge | Debezium |
|---|---:|---:|---:|
| Highest memory, small rows | **46 MB** | 199 MB | 674 MB |
| Catching up, small rows | **307,692 rows/s** | 224,719 rows/s | 77,065 rows/s |
| Catching up, 20 KB rows, 8 pipelines | 26,381 rows/s | **35,595 rows/s** | 5,680 rows/s |

One laptop, 2 cores for each tool. Debezium 3.8.0 had a 512 MB heap, and 2 GB for the 20 KB rows. DeltaForge wins with large
rows, and Debezium with a 1 GB heap had the lowest delay with one pipeline.
[All results and how to repeat them](lab/baseline/README.md). Two million rows in one transaction pass in a 128 MB container,
also when Kafka is slow. A shop row takes 81 bytes in Kafka with the default compression, and 802 without.

## We crash it on purpose

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/images/sunk.png">
  <img src="docs/images/sunk.gif" width="100%" alt="The ferry sinks with four rows on board. Postgres still has them, so they board again and arrive once. Then 1,056 marks appear, one for each stop or crash in the test. No row was lost.">
</picture>

A test kills walferry, Postgres and Kafka at random moments. Then it compares every change in Kafka with Postgres. In 1,056
stops and crashes and 14.5 million changes, nothing was lost or wrong, and readers of committed rows (`read_committed`)
got each change exactly once. That run was on 28 December 2026, on the build before encryption, failover and reading large
values were added; later builds passed shorter runs. [Run it yourself](lab/check/README.md), against walferry or against Debezium.

The next test keeps one walferry under load for days. This is the real output of its first trial, one hour on a laptop:
2,993,595 changes, 6 crashes of Postgres, Kafka and walferry, 0 differences. The highest memory measured was 53 MB.
The run of several days is the last step before 0.1.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/images/soak.png">
  <img src="docs/images/soak.gif" width="100%" alt="Output of the test, one line after another. Every line says ok, with the number of changes checked, the memory of walferry, and which server was killed.">
</picture>

## Keeps what Debezium loses

| In Postgres | Debezium 3.8.0 sends | walferry sends |
|---|---|---|
| A real `null` in a column with the default `'r'` | `"r"` | `null` |
| A numeric array that holds `NaN` | `null` for the whole array | the array |
| Arrays inside arrays | `null` for each inner array | the values |
| A large array of dates that the update did not touch | `null`, as if it was erased | a placeholder, or the real value if you ask for it |

[The full list, with a test for each line](docs/COMPARISON.md)

## Goals, in this order

1. **Correct.** No change is lost, changed or reordered, including when any part crashes.
   A public test kit shows it.
2. **A drop-in for Debezium's Postgres connector**: same topics, keys and message shape.
3. **Light.** No JVM. Memory has a fixed limit.
4. **Gentle on the source database.** No triggers, no extra tables, no blocked DDL.

Not planned for the first version: other databases, other destinations, a UI, custom transforms.
More sources and destinations come after it, see [ROADMAP.md](ROADMAP.md).

## Try it

[examples/quickstart](examples/quickstart) starts Postgres, Kafka and walferry with a demo table:

```sh
git clone https://github.com/debrajrout/walferry.git
cd walferry/examples/quickstart && docker compose up -d
```

## Set it up

1. Write a config file, `config.toml`. Each setting is explained in [docs/CONFIG.md](docs/CONFIG.md).

   ```toml
   [kafka]
   brokers = "localhost:9092"

   [[pipeline]]
   name = "shop"
   slot = "shop"
   publication = "shop"
   topic_prefix = "shop"

   [pipeline.postgres]
   host = "localhost"
   database = "shop"
   user = "cdc"
   password_env = "PG_PASSWORD"
   # For a local test database only. The default is "verify-full".
   tls = "disable"
   ```

   This reads the password from the `PG_PASSWORD` environment variable. The publication `shop` must exist
   already (see the Postgres section). Topics are named like `shop.public.orders`.

2. Check the file. This connects to nothing:

   ```sh
   walferry check config.toml
   ```

3. Run every pipeline in the file:

   ```sh
   walferry run config.toml
   ```

4. Only when a pipeline is stopped: forget its saved progress and drop its slot. Its next start copies
   every table again.

   ```sh
   walferry reset config.toml shop
   ```

There is an image for amd64 and arm64. Mount the config file at `/etc/walferry.toml`. Inside a
container the default address `127.0.0.1` cannot be reached from outside, so set
`[http] listen = "0.0.0.0:8080"` in that config:

```sh
docker run --rm -p 127.0.0.1:8080:8080 -v "$PWD/config.toml:/etc/walferry.toml:ro" ghcr.io/debrajrout/walferry:0.1.0-rc.1
```

To build it yourself, run `docker build -t walferry:dev .` and use `walferry:dev` as the image.

## What it does

- Reads changes from a Postgres replication slot (Postgres' built-in change log feed).
- Copies the rows that already exist when a table is first added (backfill). It does this while it streams.
- Writes each change to Kafka as a Debezium-shaped message, with one topic per table.
- Saves its position in a Kafka topic, so a restart continues where it stopped.
- Serves health, status and Prometheus metrics over HTTP.

## Postgres setup

- Postgres 15 or newer.
- `wal_level` set to `logical`. This needs a Postgres restart.
- A role with `REPLICATION` and `SELECT` on the tables:

  ```sql
  CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD 'change-me';
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc;
  ```

- walferry creates the replication slot itself.
- walferry creates the publication only if `tables` is set in the config and the publication does not
  exist. Otherwise create it yourself:

  ```sql
  CREATE PUBLICATION shop FOR TABLE public.orders, public.customers;
  ```

  If the publication is missing and `tables` is empty, walferry stops with an error that says so.

**Failover.** On Postgres 17 or newer, walferry can go on with a standby that was promoted:

- On the standby, set `sync_replication_slots = on`, `hot_standby_feedback = on`, a `primary_slot_name`, and a
  `dbname` in `primary_conninfo`. It then keeps a copy of walferry's slot.
- On the primary, put the standby's slot name in `synchronized_standby_slots`. Then Kafka never gets a change that
  the standby does not have yet.
- Point `host` at a name that always leads to the primary.

A slot that you made yourself, or that an older walferry made, needs its `failover` option turned on first.
Without the setting on the primary, Kafka can be ahead of the standby. walferry notices that after the
failover and stops with an error.

## Delivery

- `exactly_once` (the default): the rows and the saved position go to Kafka in one Kafka transaction.
  Readers must use `isolation.level=read_committed` to see each change once.
- `at_least_once`: no Kafka transactions. After a crash, the newest changes can come again.

## How it stays correct

- Postgres is told a change is done only after Kafka has the rows and walferry has saved its position.
- After a restart, a transaction that was not finished is sent again from its first change.
- A single transaction that takes more than 4 minutes to send is committed to Kafka in parts. Only then
  can a crash repeat rows in `exactly_once` mode.
- walferry stops with a clear error, and `/readyz` returns 503, when:
  - the replication slot is gone;
  - something else moved the slot;
  - Postgres dropped log files that walferry still needed;
  - the server lost its newest changes in a failover;
  - the config points at a different Postgres server.

## Backfill

The backfill copies the existing rows of each table. It takes turns with the stream, reads by primary
key, writes nothing to the source database, and resumes after a crash. A table without a key is copied
in one go. A table that joins the publication while walferry runs is noticed within about 10 seconds
and copied. Set `backfill = "never"` to stream new changes only.

## HTTP

The default address is `127.0.0.1:8080`. There is no login, so keep it on a private network.

- `/healthz`: says the process is up.
- `/readyz`: 200 when every pipeline is running. Otherwise 503, and it names the pipelines that are not.
- `/status`: JSON, one entry per pipeline.
- `/metrics`: Prometheus text format.

## Message formats

JSON, or Avro with a schema registry (`encoding = "avro"`). Both have Debezium's shape: the full envelope with
`before`, `after` and `source`, or flat rows. Messages are compressed with zstd by default.

With matching type settings, values are written the way Debezium 3.8.0 writes them. The test kit compares more
than 1,100 messages for each format, with about 70 types and values in 4 sets of options, field by field.
Where they differ, it is because Debezium loses or changes the value. [docs/COMPARISON.md](docs/COMPARISON.md)
lists every case.

A type that walferry does not know is written as the text Postgres prints for it. The pipeline keeps running.
The options for decimals, times, binary and intervals are in [docs/CONFIG.md](docs/CONFIG.md).

## Not there yet

- `TRUNCATE` is only counted and logged.
- PostGIS types come as text.
- Postgres versions before 15 are not supported.

## What is here

- [`docs/GOALS.md`](docs/GOALS.md): what we want to achieve, and what is not done yet
- [`docs/HOW-IT-WORKS.md`](docs/HOW-IT-WORKS.md): one change on its way from Postgres to Kafka, and what a crash does
- [`docs/OPERATE.md`](docs/OPERATE.md): Postgres setup, metrics, alerts and failover
- [`docs/CONFIG.md`](docs/CONFIG.md): every setting, its default and what it means
- [`docs/COMPARISON.md`](docs/COMPARISON.md): what differs from Debezium, with the test that shows it
- [`docs/PLAN.md`](docs/PLAN.md): design, phases and the gate for each phase
- [`lab/check`](lab/check): the correctness checker and the crash, edge-case and compatibility tests
- [`lab/baseline`](lab/baseline): measures other tools and walferry on one machine and workload

## Contributing

Help is welcome, also from people who are new to Rust or Postgres. [CONTRIBUTING.md](CONTRIBUTING.md) shows how
to set up and which tests to run. Questions go to
[Discussions](https://github.com/debrajrout/walferry/discussions), security problems to
[SECURITY.md](SECURITY.md).

## License

Apache-2.0

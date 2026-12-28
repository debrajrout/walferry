# walferry

A small Postgres change data capture (CDC) connector in Rust. CDC means: it reads every insert, update and
delete from Postgres and writes it to Kafka. walferry writes the same messages as Debezium's Postgres
connector, so tools that read Debezium topics can read walferry's topics too.

**Status: version 0.1.0, not released, never used in production.** The connector works in its tests.
Do not use it for anything important yet.

## Goals, in this order

1. **Correct.** No change is lost, changed or reordered, including when any part crashes.
   A public test kit shows it.
2. **A drop-in for Debezium's Postgres connector**: same topics, keys and message shape.
3. **Light.** No JVM. Memory has a fixed limit.
4. **Gentle on the source database.** No triggers, no extra tables, no blocked DDL.

Not planned for the first version: other databases, other destinations, a UI, custom transforms.

## Quick start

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

The repository has a `Dockerfile`. Build it, then mount the config file at `/etc/walferry.toml`. Inside a
container the default address `127.0.0.1` cannot be reached from outside, so set
`[http] listen = "0.0.0.0:8080"` in that config:

```sh
docker build -t walferry:dev .
docker run --rm -p 127.0.0.1:8080:8080 -v "$PWD/config.toml:/etc/walferry.toml:ro" walferry:dev
```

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

## Types

With matching type settings (see [docs/CONFIG.md](docs/CONFIG.md)), values are written the way Debezium 3.8.0
writes them. The test kit compared 684 messages with about 70 types and values, in 3 option sets. Each
message matched Debezium field by field.

These differences are kept on purpose, because Debezium loses data in these cases:

- `name` columns: Debezium sends null.
- Unchanged large `bytea` values in base64 mode: Debezium sends null.
- Numeric arrays that hold `NaN`: Debezium sends null for the whole array.
- Multirange, `pg_lsn`, `point[]`, `interval[]`, `money[]` and composite types: Debezium leaves the
  column out. walferry sends text or an array.

These differ by design: the `source.version` value, and the topic prefix (you set it).

A type that walferry does not know is written as the text Postgres prints for it. The pipeline keeps
running. The options for decimals, times, binary and intervals are in [docs/CONFIG.md](docs/CONFIG.md).

## Not there yet

- Avro and Schema Registry. Only JSON is written.
- Re-reading large values that did not change in an update.
- `TRUNCATE` is only counted and logged.
- PostGIS types come as text.
- Postgres versions before 15 are not supported.
- No TLS to Kafka unless it is built with `--features kafka-tls`. The Docker build takes the same
  flag as `--build-arg FEATURES=kafka-tls`.

## What is here

- [`docs/CONFIG.md`](docs/CONFIG.md): every setting, its default and what it means
- [`docs/PLAN.md`](docs/PLAN.md): design, phases and the gate for each phase
- [`lab/check`](lab/check): the correctness checker and the crash, edge-case and compatibility tests
- [`lab/baseline`](lab/baseline): measures other tools and walferry on one machine and workload

## License

Apache-2.0

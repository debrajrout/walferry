# What we want to achieve

Moving changes out of Postgres should not need a JVM (the Java runtime) with a gigabyte of memory. It should also
come with public proof that no row is lost. walferry is our try at both.

Debezium is a mature tool for this. It has many years of production use. walferry has none yet.

## The four goals, in order

These come from the [README](../README.md#goals-in-this-order). The list is in priority order, so the first goal
comes first.

1. **Correct.** No change is lost, changed or reordered, including when any part crashes. A public test kit shows
   it. See [lab/check](../lab/check/README.md).
2. **A drop-in for Debezium's Postgres connector.** Same topics, keys and message shape, so tools that read
   Debezium topics can read walferry's topics too. See [COMPARISON.md](COMPARISON.md) for the cases where the
   messages differ on purpose.
3. **Light.** No JVM. Memory has a fixed limit.
4. **Gentle on the source database.** No triggers, no extra tables, no blocked DDL.

## What is done

From the [ROADMAP](../ROADMAP.md):

- Streaming, backfill, exactly-once delivery, and JSON.
- Avro with a schema registry.
- 1,000 random stops in one test run, with nothing lost or wrong. The last run, on `0.1.0-rc.1`, had 1,052 stops and 14.5 million
  changes.
- An encrypted Kafka connection, and encryption in the default build.
- A Postgres failover to a standby.
- Two million rows in one transaction, with a slow Kafka, in 128 MB of memory.
- Real values for large columns that an update did not touch, with `large_values = "read"`. See
  [HOW-IT-WORKS.md](HOW-IT-WORKS.md#large-unchanged-values).

## What is not done yet

- A run of several days under load.
- `TRUNCATE` messages. Today they are only counted and logged.
- PostGIS types in Debezium's shape. Today they come as text.
- Protobuf.
- The first real release, v0.1. Only a trial version is out, and it has never been used in production.

## What it is not

- **Not a Debezium replacement for everyone.** Debezium has many databases, custom transforms and years of
  production use. If you need those, use Debezium.
- **Not a tool for every database.** Today it is Postgres to Kafka only. Other sources and destinations are planned
  after the first release, one at a time, each with the same crash test. See the [ROADMAP](../ROADMAP.md).
- **Not a warehouse writer.** Kafka keeps the changes safe, and many tools can read from there.
- **Not a UI.** No web interface, and no custom transforms.
- **Not for Postgres before version 15.**

## How to help

Help is welcome, also from people who are new to Rust or Postgres.

- Read [CONTRIBUTING.md](../CONTRIBUTING.md) to set up the project and see which tests to run.
- Run the lab tests. Found a case where walferry is wrong? [Open an issue](https://github.com/debrajrout/walferry/issues/new/choose).
- Have an idea that is not on the [ROADMAP](../ROADMAP.md)? Post it in
  [Discussions](https://github.com/debrajrout/walferry/discussions).
- Security problem? Please follow [SECURITY.md](../SECURITY.md) and do not open a public issue.

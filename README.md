# walferry

A small Postgres change data capture (CDC) connector in Rust. It reads row changes from Postgres and writes them to
Kafka in the format Debezium users already have.

**Status: early work. There is no connector here yet, only the test lab.** Do not use it for anything real.

## Goals, in this order

1. **Correct.** No change is lost, changed or reordered, including when any part crashes. A public test kit shows it.
2. **A drop-in for Debezium's Postgres connector**: same topics, keys and message shape.
3. **Light.** No JVM. Memory has a fixed limit.
4. **Gentle on the source database.** No triggers, no extra tables, no blocked DDL.

Not planned for the first version: other databases, other destinations, a UI, custom transforms.

## What is here

- [`docs/PLAN.md`](docs/PLAN.md): design, phases and the gate for each phase
- [`lab/baseline`](lab/baseline): measures existing tools on one machine and workload

## License

Apache-2.0

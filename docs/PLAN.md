# Plan

## Why another CDC tool

Low memory in Rust is already proven by other projects, so it is not a reason on its own. The gap is a drop-in
replacement for Debezium's Postgres connector that comes with public proof of correctness.

If the baseline shows that an existing tool is good enough, this project should say so and help that tool instead.

## Design

```
Postgres --WAL--> [reader] -> [decoder] -> [encoder] -> [Kafka producer] --> Kafka
             ^        ^                                         |
             |        +---- backfill chunks (by primary key)    |
             +---- "safe up to here" <--- [saved position] <----+
```

- **Position** = the end of the last whole transaction that was sent. An unfinished transaction is always sent
  again from its first change after a restart, so no change number inside a transaction is needed. The one
  exception is a very long transaction, which is committed to Kafka in parts (see the README).
- **Postgres is told "done" only after** Kafka has the data and the position is saved.
- **Delivery** is `exactly_once` by default: rows and position go to Kafka in one transaction, and readers use
  `read_committed`. `at_least_once` has no transactions, so a crash can repeat the newest changes.
- **Backfill** reads chunks by primary key while streaming continues, and can resume.
  It writes nothing to the source.
- **Memory** for waiting messages has a fixed limit per pipeline: in bytes (`buffer_mb`, or the largest allowed message
  if that is more: 65 MB by default) and in number (1,024 for each MB of `buffer_mb`). walferry does not write large
  transactions to disk. Postgres sends a transaction only after it commits, so walferry streams it through
  a fixed buffer. Two million rows in one transaction passed in a 128 MB container,
  while Kafka was slowed down.
- **A lost slot or an unreadable value stops the pipeline** with a clear error. Nothing is skipped silently.
  An unknown type is written as the text Postgres prints for it. It does not stop the pipeline.

## Phases

| Phase | Work | Gate | Status |
|---|---|---|---|
| 0. Baseline | Measure Debezium and DeltaForge on the same load | Is a new tool still worth building? | Done |
| 1. Checker | Compare Postgres with Kafka row by row | It finds a known data-loss bug in an old Debezium, and passes the fixed version | Done |
| 2. Streaming | Reader, decoder, position, Kafka, types | 1,000+ random kills: nothing lost or wrong | Done: 1,056 stops and 14.5 million changes in one run, nothing lost or wrong |
| 3. Backfill | Chunks, resume, partitions, large values, schema changes | Known backfill bugs of other tools all pass as tests | Done, except re-reading large values |
| 4. Drop-in | Debezium-compatible output | Same messages as Debezium for the same changes, apart from listed fields | Done for JSON and Avro |
| 5. Hardening | Failover, slot loss, broker outage, 7-day run, fuzzing | No open data bug | Partly |
| 6. Release | Docs, repeatable benchmark, signed images | v0.1 | Not started |

Results of the checks and the benchmark are in [lab/check/README.md](../lab/check/README.md) and
[lab/baseline/README.md](../lab/baseline/README.md).

A ClickHouse writer that needs no JVM is a separate, later project.

## Bugs in other tools that become tests here

| Problem | Reference |
|---|---|
| Restart in the middle of a `COPY` loses rows | debezium/dbz#1554 |
| Backfill sends an old value after a newer one | debezium/dbz#2804 |
| Backfill drops a large value when the row is updated at the same time | debezium/dbz#3362 |
| Memory grows with transaction size on restart | debezium/dbz#2905 |
| Restart from the start of a transaction loses it | debezium/dbz#3101 |
| `NaN` and `Infinity` become `NULL` | debezium/dbz#3196 |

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

- **Position** = commit LSN + number of the change inside its transaction. An LSN alone is not enough: rows written by
  one `COPY` can share it.
- **Postgres is told "done" only after** Kafka has the data and the position is saved.
- **At least once**, in order per row. Each message carries its position, so readers can remove repeats.
- **Backfill** reads chunks by primary key while streaming continues, and can resume. It writes nothing to the source.
- **Memory** has a limit per pipeline and for the process. Large transactions go to disk, not to memory.
- **A lost slot, an unknown type or an unreadable value stops the pipeline** with a clear error. Nothing is skipped silently.

## Phases

| Phase | Work | Gate |
|---|---|---|
| 0. Baseline | Measure Debezium and DeltaForge on the same load | Is a new tool still worth building? |
| 1. Checker | Compare Postgres with Kafka row by row | It finds a known data-loss bug in an old Debezium, and passes the fixed version |
| 2. Streaming | Reader, decoder, position, Kafka, types | 1,000+ random kills: nothing lost or wrong |
| 3. Backfill | Chunks, resume, partitions, large values, schema changes | Known backfill bugs of other tools all pass as tests |
| 4. Drop-in | Debezium-compatible output | Same messages as Debezium for the same changes, apart from listed fields |
| 5. Hardening | Failover, slot loss, broker outage, 7-day run, fuzzing | No open data bug |
| 6. Release | Docs, repeatable benchmark, signed images | v0.1 |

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

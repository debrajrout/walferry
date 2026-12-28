# Baseline: walferry and other tools on the same load

`bench.py` runs Postgres to Kafka tools one at a time on the same machine and the same workload.
It measures how fast each one catches up, how much memory it uses, and how long a new row takes to arrive.
It also checks every row, so a fast result that lost rows is marked as a failure.

Tools: Debezium 3.8.0 (four settings), DeltaForge 0.1.0-rc.1, and walferry (`exactly_once` or
`at_least_once`).

## How one cell works

A cell is one tool setting and one workload. Each cell starts with fresh containers:

1. Start the tool, wait until it streams, then stop it.
2. Write a backlog while the tool is down.
3. Start the tool and let it catch up. This gives rows/s, peak memory and CPU.
4. Write 2,000 rows per second for 15 seconds. This gives the delay (p99).
5. Compare every row version in Postgres with what is in Kafka. This gives lost, repeated and out-of-order
   counts.

A cell that fails step 5 is reported as a failure, never as a speed.

Two workloads, with all pipelines together:

- `narrow`: 1,000,000 rows of 200 bytes, 1,000 rows per transaction.
- `wide`: 32,000 rows of 20 KB, 100 rows per transaction.

The numbers after a colon are the pipelines: `narrow:8` means 8 pipelines share the 1,000,000 rows.

## Running it

Needs Docker with Compose, Python, and the walferry image. The containers use 2 cores (`cpuset: "0-1"`).

```sh
docker build -t walferry:dev .            # from the repository root
cd lab/baseline
python3 -m venv .venv && . .venv/bin/activate
pip install -r ../requirements.txt
python bench.py --tools walferry:exactly_once,walferry:at_least_once --cells narrow:1
```

`--tools` and `--cells` take a comma-separated list. Results are added to `run/results.jsonl`.
The `run/` folder is git-ignored.

## Results

One Apple-silicon laptop, with the tool limited to 2 cores. walferry `exactly_once` is the middle of 3 runs for 1
pipeline and the average of 2 runs for 8 pipelines, with the highest memory and delay seen. All other rows are one run.
Each number below passed the check: 0 lost, 0 repeated, 0 out of order.

Columns:

- rows/s: how fast the backlog was caught up (higher is better).
- peak memory MB: highest memory used by the tool's container, page cache not counted.
- p99 delay ms: the delay that 99 out of 100 rows stayed under (lower is better).

**This is a laptop: the same setting gave 309,000 rows/s in one run and 386,000 in another. Differences below
about 30% mean nothing here.**

### 1 pipeline, 200-byte rows (`narrow:1`)

| Tool | rows/s | peak memory MB | p99 delay ms |
|---|---:|---:|---:|
| walferry, exactly_once | 309,023 | 44 | 39 |
| walferry, at_least_once (older build) | 379,363 | 46 | 29 |
| DeltaForge 0.1.0-rc.1 | 227,531 | 189 | 68 |
| Debezium 3.8.0, heap 512m | 81,659 | 667 | 878 |
| Debezium 3.8.0, heap 1g | 87,781 | 1,192 | 913 |
| Debezium 3.8.0, heap 1g, tuned | 97,409 | 1,193 | 17 |
| Debezium 3.8.0, heap 2g | 83,167 | 2,065 | 904 |

### 8 pipelines, 200-byte rows (`narrow:8`)

| Tool | rows/s | peak memory MB | p99 delay ms |
|---|---:|---:|---:|
| walferry, exactly_once | 497,310 | 116 | 74 |
| DeltaForge 0.1.0-rc.1 | 439,367 | 165 | 46 |
| Debezium 3.8.0, heap 512m | failed | | |
| Debezium 3.8.0, heap 1g | 67,083 | 1,213 | 950 |
| Debezium 3.8.0, heap 1g, tuned | 74,162 | 1,072 | 24 |
| Debezium 3.8.0, heap 2g | 69,614 | 2,254 | 925 |

With heap 512m, Debezium ran out of memory. The process stayed up, but its pipelines were dead.

### 8 pipelines, 20 KB rows (`wide:8`)

| Tool | rows/s | peak memory MB | p99 delay ms |
|---|---:|---:|---:|
| walferry, exactly_once | 30,027 | 182 | 68 |
| DeltaForge 0.1.0-rc.1 | 36,782 | 210 | 46 |
| Debezium 3.8.0, heap 512m | did not finish in 240 s | | |
| Debezium 3.8.0, heap 1g | did not finish in 240 s | | |
| Debezium 3.8.0, heap 1g, tuned | did not finish in 240 s | | |
| Debezium 3.8.0, heap 2g | 7,828 | 2,246 | 932 |

The cause of the three unfinished Debezium runs was not checked.

## Size and CPU per format (`compress.py`)

`compress.py` runs every format and compression setting on the same backlog of realistic shop rows: names,
addresses, states, prices, times, a uuid and a small JSON document. Each setting runs three rounds, and the
table shows the median.

```sh
cd lab/baseline && python compress.py            # default 600,000 rows; results in run/compress.jsonl
```

Results on one laptop, 600,000 rows:

| Format and compression | Bytes stored in Kafka per row | CPU microseconds per row (walferry) |
|---|---:|---:|
| JSON, none | 802 | 3.66 |
| JSON, lz4 | 148 | 3.63 |
| JSON, zstd level 1 (walferry's default) | 81 | 3.73 |
| JSON, zstd level 3 | 84 | 3.98 |
| Avro, none | 362 | 3.48 |
| Avro, lz4 | 123 | 3.55 |
| Avro, zstd level 1 | 84 | 3.72 |
| Avro, zstd level 3 | 81 | 3.92 |

Speed was 248,000 to 256,000 rows per second for all of them, so compression was not what limited it.

This test catches up a backlog in large batches. With few rows per second, the batches are small and
compress less, so the stored sizes will be bigger.

## Notes

- "Tuned" for Debezium sets `poll.interval.ms=10`, `max.batch.size=8192`, `max.queue.size=32768` and
  `max.queue.size.in.bytes=33554432` (32 MB).
- walferry ran with its default settings, which allow up to 65 MB of waiting messages per pipeline.
- The walferry and DeltaForge rows were measured in one session, the Debezium rows the evening before, on the same laptop.
- walferry's delay is measured by a live reader that sees only committed rows. For the other tools, the
  delay is the time the broker stored the message. That is a little lower than what a reader sees, so
  the delays are not exactly the same measurement.

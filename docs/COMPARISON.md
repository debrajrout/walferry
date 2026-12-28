# walferry and Debezium, side by side

Each statement here comes from a test in this repository that you can run yourself. Debezium is a mature
project with many years of production use and many more databases and features. walferry has none of that
history yet. If you need those, use Debezium.

Compared version: Debezium 3.8.0 Postgres connector on Kafka Connect, `pgoutput` plugin.

## What Debezium loses or changes, and walferry keeps

`lab/check/same.py` runs both tools on the same database with the same changes, in four sets of options, and
compares every message field by field. It covers JSON, and Avro with a schema registry. All other fields were
the same. These were not:

| In Postgres | Debezium sends | walferry sends |
|---|---|---|
| A real `null` in a column that has a default | the default (`'r'` for `text default 'r'`) | `null` |
| A large value that the update did not touch, in many types (`bytea` as base64, arrays of dates, decimals or timestamps with time zone, bit strings) | `null`, as if it was erased | the placeholder `__debezium_unavailable_value`, or the real value with `large_values = "read"` |
| `numeric` with a negative scale, such as `numeric(3,-2)` | a number with 2,046 wrong decimals | the number |
| Arrays inside arrays | `null` for each inner array | the values |
| A numeric array that holds `NaN` | `null` for the whole array | the array |
| `name` columns | `null` | the text |
| Multirange, `pg_lsn`, `point[]`, `interval[]`, `money[]`, composite types | the column is missing | text or an array |
| Avro, a table whose name starts with a digit | no messages | the messages |

One limit of ours: Avro has no room for a placeholder in some types, such as an array of numbers. There
walferry has to send `null` too. It counts each case in `walferry_values_as_null_total` and logs it. With
`REPLICA IDENTITY FULL` on the table, the real value is sent.

## How they run

| | Debezium | walferry |
|---|---|---|
| Runs in | Kafka Connect, on a JVM | one program, no JVM |
| Memory | the JVM heap you set, plus the JVM itself | a fixed limit per pipeline |
| Exactly once | needs Kafka Connect in distributed mode with it switched on | on by default |
| Extra table in your database | needed for incremental snapshots with the default method | never |
| Databases | many | Postgres only |
| Custom transforms | yes | no |
| Years in production | many | none |

Speed and memory were measured on one machine: see [the results](../lab/baseline/README.md#results).

## Run it yourself

```sh
docker build -t walferry:dev .
python3 -m venv .venv && .venv/bin/pip install -r lab/requirements.txt
.venv/bin/python lab/check/same.py          # JSON
.venv/bin/python lab/check/same.py --avro   # Avro and its schemas
```

Found a case where walferry is the one that is wrong? Please
[open an issue](https://github.com/debrajrout/walferry/issues/new/choose).

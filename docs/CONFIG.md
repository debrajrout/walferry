# Configuration

walferry reads one TOML file. Check it with `walferry check config.toml`, then start it with
`walferry run config.toml`. Unknown keys are an error, so a typo stops the start.

Passwords are never written to the logs.

A full example:

```toml
[http]
listen = "0.0.0.0:8080"

[kafka]
brokers = "kafka-1:9092,kafka-2:9092"
partitions = 3
replication = 3
options = { "client.id" = "walferry-shop" }

[[pipeline]]
name = "shop"
slot = "shop"
publication = "shop"
tables = ["public.orders", "public.customers"]
topic_prefix = "shop"

[pipeline.postgres]
host = "db"
database = "shop"
user = "cdc"
password_file = "/run/secrets/pg-password"
ca_file = "/run/secrets/pg-ca.pem"

[pipeline.types]
decimals = "precise"
```

## `[http]` (optional)

- `listen`, default `"127.0.0.1:8080"`: the address for `/healthz`, `/readyz`, `/status` and `/metrics`.
  There is no login, so keep it on a private network.

## `[kafka]` (required)

- `brokers`, no default: Kafka bootstrap servers, for example `"broker-1:9092,broker-2:9092"`.
- `state_topic`, default `"walferry.state"`: the start of the name of the topics that hold the saved positions. Each
  pipeline has its own compacted topic, for example `walferry.state.shop`.
- `partitions`, default `1`: partitions for topics that walferry creates.
- `replication`, default `1`: replication factor for topics that walferry creates.
- `options`, default `{}`: extra settings for the Kafka client, passed as they are, for example `"client.id"`.
- `options_env`, default `{}`: like `options`, but each value is the name of an environment variable to read.

walferry refuses to start if you set one of these in `options` or `options_env`, because it depends on them:
`acks`, `request.required.acks`, `enable.idempotence`, `transactional.id`, `bootstrap.servers`,
`partitioner` and `delivery.report.only.error`.

## `[[pipeline]]` (one or more, required)

Each pipeline copies one Postgres database to Kafka. One process can run several pipelines.

- `name`, no default: the pipeline's name. Letters, digits, `.`, `_` and `-`. Unique in the file.
- `slot`, no default: the replication slot name. Only `a-z`, `0-9` and `_`, at most 63 characters.
  walferry creates the slot if it is missing.
- `publication`, no default: the publication name. walferry creates it only if `tables` is set and the
  publication does not exist.
- `tables`, default `[]`: a list of `"schema.table"`. Empty means every table in the publication.
- `topic_prefix`, no default: topics are named `prefix.schema.table`. Same characters as `name`. Unique in the
  file, so two pipelines never write to one topic.
- `format`, default `"debezium"`:
  - `"debezium"`: `before`, `after`, `source`, `op` and the time fields, as Debezium writes them.
  - `"flat"`: only the row, plus `__op`, `__ts_ms` and `__deleted`. This matches Debezium's unwrap transform
    with `add.fields=op,ts_ms` and `delete.tombstone.handling.mode=rewrite`.
- `delivery`, default `"exactly_once"`: `"exactly_once"` or `"at_least_once"`. See the README.
- `backfill`, default `"initial"`: `"initial"` copies the existing rows of each table that was not copied yet.
  `"never"` streams new changes only.
- `tombstones`, default `true`: after a delete, also send an empty message with the same key, so that Kafka
  can drop the key. Only for `format = "debezium"`, and only for tables that have a key.
- `commit_interval_ms`, default `10`: the shortest time between two commits. Lower means less delay and more
  work for Kafka.
- `buffer_mb`, default `32`: the memory for messages that wait for Kafka. Between 1 and 2048. It is never less than the largest
  allowed message plus 1 MB. That is 65 MB unless you lower `message.max.bytes` (64 MB) in `[kafka] options`.
- `types`: how values are written. See below.

### `postgres` (inside each pipeline, required)

- `host`, no default: the host name or address.
- `port`, default `5432`.
- `database`, no default: the database name.
- `user`, no default: the role that walferry logs in as. It needs `REPLICATION` and `SELECT`.
- `password`, `password_env` or `password_file`, no default: set exactly one.
  - `password`: the password, as text in the file.
  - `password_env`: the name of an environment variable that holds the password.
  - `password_file`: a file that holds the password. The final newline is removed.
- `tls`, default `"verify-full"`:
  - `"verify-full"`: encrypted, and the certificate must match the host.
  - `"require"`: encrypted, but the server's identity is not checked.
  - `"disable"`: not encrypted.
- `ca_file`, default none: a PEM file with the certificates to trust. Without it, walferry trusts the public
  certificate authorities.

### `types` (inside each pipeline)

- `decimals`, default `"string"`:
  - `"string"`: exact digits as text. It can hold `NaN` and infinity.
  - `"double"`: a floating-point number, which can lose digits.
  - `"precise"`: base64 of the unscaled integer. `NaN` and infinity become null.
- `times`, default `"adaptive"`:
  - `"adaptive"`: milliseconds or microseconds, depending on the column's precision.
  - `"adaptive_time_microseconds"`: like `adaptive`, but `time` columns are always microseconds.
  - `"connect"`: always milliseconds, so microseconds are dropped.
- `binary`, default `"base64"`: `bytea` values as base64. Or `"hex"`.
- `intervals`, default `"numeric"`: microseconds, with a month counted as 30.4375 days. Or `"string"`, the
  ISO 8601 form such as `P1Y2M3DT4H5M6S`.

walferry's default for `decimals` is `"string"`. Debezium's default is `"precise"`. To match Debezium's
output, set `decimals = "precise"`.

## Command line

- `walferry check FILE`: reads the file and reports mistakes. It connects to nothing.
- `walferry run FILE`: runs all pipelines in the file. Logs go to stderr as JSON. The log level comes from
  the environment variable `WALFERRY_LOG`, default `info,librdkafka=warn`.
- `walferry reset FILE PIPELINE`: forgets the saved progress of one pipeline and drops its slot. The next
  start copies every table again. It refuses while the pipeline runs.

On SIGTERM or Ctrl-C, walferry waits up to 25 seconds for the pipelines to stop. Anything that was not saved
is sent again by the next start.

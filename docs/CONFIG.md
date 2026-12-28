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
  walferry sets some defaults here too, which you may change (see below).
- `options_env`, default `{}`: like `options`, but each value is the name of an environment variable to read.

walferry refuses to start if you set one of these in `options` or `options_env`, because it depends on them:
`acks`, `request.required.acks`, `enable.idempotence`, `transactional.id`, `bootstrap.servers`,
`partitioner` and `delivery.report.only.error`.

walferry's own defaults for the Kafka client, which you can change in `options`:

- `compression.type = "zstd"`, with `compression.level = "1"` unless you set a level. This needs Kafka 2.1 or
  newer, in the brokers and in the readers. For older ones, use `"lz4"`.
- `linger.ms = "5"`: how long the client waits to fill a batch.
- `batch.size = "1000000"`: the largest batch, in bytes.
- `message.max.bytes = "67108864"`: the largest message, 64 MB.

Example: `options = { "compression.type" = "lz4" }` switches to lz4 and keeps the other defaults.

### Encryption and login to Kafka

Encrypted, with a user name and a password:

```toml
[kafka]
brokers = "kafka.example.com:9095"
options = { "security.protocol" = "sasl_ssl", "sasl.mechanism" = "SCRAM-SHA-512", "sasl.username" = "cdc" }
options_env = { "sasl.password" = "KAFKA_PASSWORD" }
```

- For encryption without a login, use `"security.protocol" = "ssl"` alone.
- walferry trusts the certificates of the system, and checks that the certificate matches the host. For your own
  certificate authority, set `"ssl.ca.location"` to its PEM file.
- If the certificate or the password is wrong, `/status` shows the reason after about a minute.

## `[schema_registry]` (only for `encoding = "avro"`)

Needed only when a pipeline has `encoding = "avro"`. Write it after `[kafka]`. There is one per file.

- `url`, no default: the registry's address. It starts with `http://` or `https://`.
- `user`, optional: the user name for HTTP basic login. If you set it, give exactly one of `password`,
  `password_env` or `password_file`, the same as for Postgres.
- `ca_file`, optional: a PEM file with the certificates to trust. Without it, walferry trusts the public
  certificate authorities.
- `register`, default `true`: when `false`, walferry only uses schemas that already exist in the registry.
  If one is missing, the error shows it, and the pipeline tries again until someone adds it.

Subjects are named `<topic>-key` and `<topic>-value`.

If the registry refuses a change as incompatible, the pipeline keeps retrying and `/readyz` returns 503.
Once the subject's compatibility setting allows the change, walferry goes on by itself. While the registry
is away, tables that were already seen keep working.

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
- `encoding`, default `"json"`: `"json"` for Debezium's JSON, or `"avro"` in Confluent's wire format. Avro needs
  a `[schema_registry]` section. See the Avro section below.
- `delivery`, default `"exactly_once"`: `"exactly_once"` or `"at_least_once"`. See the README.
- `backfill`, default `"initial"`: `"initial"` copies the existing rows of each table that was not copied yet.
  `"never"` streams new changes only.
- `tombstones`, default `true`: after a delete, also send an empty message with the same key, so that Kafka
  can drop the key. Only for `format = "debezium"`, and only for tables that have a key.
- `commit_interval_ms`, default `10`: the shortest time between two commits. Lower means less delay and more
  work for Kafka.
- `buffer_mb`, default `32`: the memory for messages that wait for Kafka. Between 1 and 2048. It is never less than the largest
  allowed message plus 1 MB. That is 65 MB unless you lower `message.max.bytes` (64 MB) in `[kafka] options`.
  At most 1,024 messages wait for each MB set here, because each message also needs some memory of its own.
- `large_values`, default `"placeholder"`: what to send for a large value that an update did not touch. `"read"` gets
  it from the table. See "Large unchanged values" below.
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
- `binary`, default `"bytes"`: `bytea` values as real bytes in Avro, and as base64 text in JSON
  (JSON has no bytes). Or `"base64"`: base64 text in both. Or `"hex"`: hex text in both.
- `intervals`, default `"numeric"`: microseconds, with a month counted as 30.4375 days. Or `"string"`, the
  ISO 8601 form such as `P1Y2M3DT4H5M6S`.

walferry's default for `decimals` is `"string"`. Debezium's default is `"precise"`. To match Debezium's
output, set `decimals = "precise"`.

## Avro

With `encoding = "avro"`, the schemas are the same as Debezium's with Confluent's Avro converter. Two things
differ on purpose:

- Only the columns of the key are declared never-null. A delete then needs no invented values, and adding or
  dropping columns stays compatible.
- Defaults from Postgres are not in the schema. Many readers, and Debezium itself, put the default in place of
  a real null.

Names: characters other than `A-Z`, `a-z`, `0-9` and `_` become `_`. A name that starts with a digit gets `_`
in front. For example, `order-id` becomes `order_id`, and `2nd` becomes `_2nd`. If two columns end up with the
same name, the pipeline stops with a message. Rename one column, or leave one out of the publication.

Arrays inside arrays are flattened in Avro. JSON keeps them nested.

## Large unchanged values

When an update does not change a large value, Postgres does not send it. With `REPLICA IDENTITY FULL`,
walferry fills the value in from the old row. Otherwise the pipeline's `large_values` setting decides:

- `"placeholder"` (default): the text `__debezium_unavailable_value`, as Debezium sends it.
- `"read"`: walferry reads the value from the table by primary key, in batches of up to 500 changes.

With `"read"`, a value that changed twice in a short time can show up early: the first message may already hold the
newer value. It is never older than its change, so readers always end with the right value. When the row is already
deleted, or the table has no key, or was altered at the same moment, the placeholder is sent. The metric
`walferry_rows_gone_total` counts these. It costs extra reads on the source database, only for such updates. For the
exact value at every step, use `REPLICA IDENTITY FULL`; Postgres then writes more log.

In Avro, some types cannot hold that placeholder. Arrays of floats, booleans or timestamps, precise numerics
and polygons are then sent as null. walferry counts them in the metric `walferry_values_as_null_total` and
logs them.

## Command line

- `walferry check FILE`: reads the file and reports mistakes. It connects to nothing.
- `walferry run FILE`: runs all pipelines in the file. Logs go to stderr as JSON. The log level comes from
  the environment variable `WALFERRY_LOG`, default `info,librdkafka=warn`.
- `walferry reset FILE PIPELINE`: forgets the saved progress of one pipeline and drops its slot. The next
  start copies every table again. It refuses while the pipeline runs.

On SIGTERM or Ctrl-C, walferry waits up to 25 seconds for the pipelines to stop. Anything that was not saved
is sent again by the next start.

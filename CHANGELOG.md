# Changelog

## Unreleased

No version has been released yet.

- Streaming from Postgres logical replication to Kafka. Saved positions are kept in Kafka.
- Backfill: copies the existing rows of each table by primary key while streaming goes on.
  It can resume after a restart.
- Exactly-once delivery by default, using Kafka transactions. At-least-once is available as an option.
- JSON and Avro messages in Debezium's shape, and a flat format for unwrapped rows.
- Schema registry support for Avro messages, in Confluent's wire format.
- A test kit: a correctness checker, crash tests, edge-case tests, a comparison with Debezium and a benchmark.

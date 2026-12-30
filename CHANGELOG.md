# Changelog

## Unreleased

- A test that keeps one walferry under load for days and checks every change: `lab/check/soak.py`.
- The quickstart downloads the published image instead of building walferry, and shows what you should see. CI follows it on every change.
- The big crash test now also reads large values from the table. `0.1.0-rc.1` passed 1,052 stops and 14.5 million changes.

## 0.1.0-rc.1

A trial version, to test how releases are made. Do not use it for anything important.

- Streaming from Postgres logical replication to Kafka. Saved positions are kept in Kafka.
- Backfill: copies the existing rows of each table by primary key while streaming goes on.
  It can resume after a restart.
- Exactly-once delivery by default, using Kafka transactions. At-least-once is available as an option.
- JSON and Avro messages in Debezium's shape, and a flat format for unwrapped rows.
- Schema registry support for Avro messages, in Confluent's wire format.
- Encryption and login to Kafka are part of the normal build. A password in the Kafka settings now really reaches Kafka. Connection errors show their real reason in `/status`.
- The program also runs on older Linux systems, such as Ubuntu 22.04, Debian 12 and RHEL 9, and does not need a zlib package.
- A docs site, made from the Markdown files in this repository.
- `large_values = "read"` sends the real value of a large column that an update did not touch, instead of a placeholder.
- After a failover walferry checks that the new primary has everything that Kafka has. New slots can be
  copied to a standby (Postgres 17 or newer).
- A test kit: a correctness checker, crash tests, edge-case tests, a comparison with Debezium and a benchmark.

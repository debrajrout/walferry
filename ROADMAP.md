# Roadmap

In this order. Items move when a test shows they are done, not on a date.

## Before a first release

- [x] Streaming, backfill, exactly-once delivery, JSON
- [x] Avro and a schema registry
- [ ] 1,000 random stops in one test run, with nothing lost or wrong
- [ ] Real values for large columns that an update did not touch, without `REPLICA IDENTITY FULL`
- [ ] A test with an encrypted Kafka connection, and encryption in the default build
- [ ] A test of a Postgres failover to a standby
- [x] Two million rows in one transaction with a slow Kafka, in 128 MB of memory
- [ ] A run of several days under load
- [ ] Signed images and binaries

## Later

- `TRUNCATE` messages
- PostGIS types in Debezium's shape
- Protobuf

## Not planned

- Other source databases
- Writing straight to a warehouse. Kafka keeps the changes safe, and many tools can read from there.
- Custom transforms and a web interface

Want to help? See [CONTRIBUTING.md](CONTRIBUTING.md). An idea that is not here is welcome in
[Discussions](https://github.com/debrajrout/walferry/discussions).

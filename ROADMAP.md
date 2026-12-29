# Roadmap

In this order. Items move when a test shows they are done, not on a date.

## Before a first release

- [x] Streaming, backfill, exactly-once delivery, JSON
- [x] Avro and a schema registry
- [x] 1,000 random stops in one test run, with nothing lost or wrong
- [x] Real values for large columns that an update did not touch, without `REPLICA IDENTITY FULL`
- [x] A test with an encrypted Kafka connection, and encryption in the default build
- [x] A test of a Postgres failover to a standby
- [x] Two million rows in one transaction with a slow Kafka, in 128 MB of memory
- [ ] A run of several days under load
- [x] Signed images and binaries

## Later

- `TRUNCATE` messages
- PostGIS types in Debezium's shape
- Protobuf

## More sources and destinations, after the first release

One at a time. Each one must pass the same crash test as Postgres to Kafka before we say that it works.

1. Redpanda. It speaks the Kafka protocol, so it may work already. It is not tested yet.
2. One new destination: NATS JetStream or Redis Streams. Tell us in
   [Discussions](https://github.com/debrajrout/walferry/discussions) which one you need.
3. MySQL as the second source. This is the largest step: its log, its types, copying tables and failover all work
   differently.

The hard part of a destination is a crash. In Kafka, the rows and walferry's position are saved together, in one
transaction. Each new destination needs its own safe way to do that, or its page must say what can repeat or get lost.

## Not planned

- Writing straight to a warehouse. Kafka keeps the changes safe, and many tools can read from there.
- Custom transforms and a web interface

Want to help? See [CONTRIBUTING.md](CONTRIBUTING.md). An idea that is not here is welcome in
[Discussions](https://github.com/debrajrout/walferry/discussions).

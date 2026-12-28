# How walferry works

This page follows one change from Postgres to Kafka. The example is an order whose status changes to `paid`.

Some words first:

- **Postgres**: the database your app writes to.
- **Kafka**: a log of messages. Other tools read them from named topics, such as `shop.public.orders`.
- **Write-ahead log (WAL)**: the log that Postgres writes every change to, in order, before it is kept in the tables.
- **Replication slot**: a named bookmark in the WAL. Postgres keeps the log from that bookmark on, so a reader
  does not miss changes.
- **Change data capture (CDC)**: reading every insert, update and delete from the WAL and sending it on.

## One change, step by step

Your app runs this and commits:

```sql
UPDATE orders SET status = 'paid' WHERE id = 1042;
```

After that:

1. Postgres writes the change to the WAL.
2. walferry reads the WAL through its replication slot.
3. walferry decodes the change. It knows the table, the row and the new values.
4. walferry writes one message to the topic `shop.public.orders`. The message has the same shape as Debezium's
   message: the row before and after the change, and some source details.
5. In one Kafka transaction, the message and walferry's new saved position go in together. The position is kept
   in the compacted topic `walferry.state.shop`.
6. Only after Kafka has the transaction, walferry tells Postgres that it is done up to this change. Postgres can
   then drop old WAL that nobody needs any more.

```mermaid
flowchart LR
    A["Your app: UPDATE orders SET status = 'paid'"] --> B["Postgres write-ahead log"]
    B --> C["Replication slot (walferry's bookmark)"]
    C --> D["walferry: decode and write a message"]
    D --> E["Kafka transaction: message + saved position"]
    E --> F["Tell Postgres: done up to here"]
```

The saved position is the end of the last whole transaction that was sent. A transaction is one commit in
Postgres. If one commit changed 3 rows, all 3 rows belong to one transaction.

With the default `exactly_once` setting, readers that use `isolation.level=read_committed` see the change once.

## When walferry is killed halfway

Say one transaction changes three orders: 1, 2 and 3. walferry has sent the messages for orders 1 and 2 into an
open Kafka transaction. Then the process is killed, before the commit.

- Kafka holds the messages for orders 1 and 2, but in a transaction that never committed. Readers that use
  `read_committed` do not see them.
- The saved position was not moved. It is written in the same Kafka transaction, so it still points before the
  change to order 1.
- When walferry starts again, it reads from the saved position. It sends the whole transaction again, from its
  first change: orders 1, 2 and 3.
- Kafka closes the old, unfinished transaction and throws it away.
- Readers see orders 1, 2 and 3, once each.

Two limits to know about:

- With `delivery = "at_least_once"` there are no Kafka transactions. After a crash, the newest changes can come
  again.
- A single transaction that takes more than 4 minutes to send is committed to Kafka in parts. Only then can a
  crash repeat rows, even in `exactly_once` mode.

## Copying existing rows while streaming

When a table is added to the publication, the rows that were already there must be copied too. This is the
backfill.

- It takes turns with the stream, so new changes keep flowing while the copy runs.
- It reads by primary key, in chunks. It writes nothing to the source database.
- Before it reads a chunk, walferry waits until the database shows it every change that it already sent. So a copied
  row is never older than a change that readers already have.
- If walferry crashes, the copy resumes. It does not start from zero.
- A table without a primary key is copied in one go.
- A table added to the publication while walferry runs is noticed within about 10 seconds, then copied.
- `backfill = "never"` skips the copy and streams new changes only.

## Memory limit

Each pipeline has a fixed memory limit for messages that wait for Kafka.

- `buffer_mb` sets the size. The default is 32. It is never less than the largest allowed message plus 1 MB.
  With the default 64 MB message limit, that is 65 MB.
- The number of waiting messages is also capped: at most 1,024 for each MB of `buffer_mb`.
- Postgres sends a transaction only after it commits. walferry streams it through this fixed buffer. It does not
  write large transactions to disk.

Example: one transaction with 2 million rows, while Kafka is slow. This passed in a 128 MB container, without a
restart. The test is `huge_transaction` in [../lab/check/README.md](../lab/check/README.md).

## Large unchanged values

Postgres does not send a large value (such as a big `text` or `bytea` column) when an update did not change it.

Example: `UPDATE orders SET status = 'shipped'` on a table with a large `invoice_pdf` column that did not change.

- **Default:** walferry sends Debezium's placeholder, `__debezium_unavailable_value`, in that column.
- **With `large_values = "read"` in the pipeline:** walferry reads the value from the table, by primary key, in
  batches of up to 500 changes.
  - The value can be newer than the change, if the row changed again meanwhile. It is never older.
  - A later message then carries the same value, so readers always end with the right one.
  - If the row is already deleted, the placeholder is sent. It is counted in `walferry_rows_gone_total`.
  - It costs extra reads on the source database, for those updates only.
  - It needs a primary key.
- **With `REPLICA IDENTITY FULL` on the table:** Postgres sends the full old row, so the exact value is known at
  every step. The cost is that Postgres writes more to its log.

## When walferry stops on purpose

walferry stops, and `/readyz` returns 503, when it cannot fix the problem by trying again:

- the replication slot is gone;
- something else moved the slot;
- Postgres dropped log files that walferry still needed;
- the server lost its newest changes in a failover;
- the config points at a different Postgres server.

Nothing is skipped silently. The error is in `/status`. See [OPERATE.md](OPERATE.md) for what to do next.

On SIGTERM or Ctrl-C, walferry waits up to 25 seconds for the pipelines to stop. Anything not saved yet is sent
again by the next start.

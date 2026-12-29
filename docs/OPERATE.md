# Run it in production

> **Only a trial version is out** (`0.1.0-rc.1`). It has never been used in production. This page describes how
> to run it once 0.1 is released. Do not use it for anything important yet. The release checklist is in
> [PLAN.md](PLAN.md) (phase 6) and [ROADMAP.md](../ROADMAP.md).

This page is for the person who runs walferry. For the settings, see [CONFIG.md](CONFIG.md). For how the
pieces fit together, see [HOW-IT-WORKS.md](HOW-IT-WORKS.md).

## Postgres setup

- Postgres 15 or newer.
- `wal_level` set to `logical`. This needs a Postgres restart.
- A role with `REPLICATION` and `SELECT` on the tables walferry reads:

  ```sql
  CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD 'change-me';
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc;
  ```

- The replication slot is created by walferry.
- The publication is created by walferry only if `tables` is set in the config and the publication does not
  exist. Otherwise, create it yourself:

  ```sql
  CREATE PUBLICATION shop FOR TABLE public.orders, public.customers;
  ```

  If the publication is missing and `tables` is empty, walferry stops with an error that says so.

### Cap how much log a stopped pipeline can keep

A replication slot makes Postgres keep all WAL from the slot's position on. If walferry is stopped for a long
time, the WAL keeps growing, and the disk can fill up.

Set a limit in `postgresql.conf`:

```
wal_level = logical
max_slot_wal_keep_size = '20GB'
```

Pick a size your disk can hold. You can see how much WAL each slot keeps with:

```sql
SELECT slot_name, active, wal_status FROM pg_replication_slots;
```

With the limit set, Postgres drops old WAL when a slot goes past it. The slot is then lost, and walferry stops with
an error that says Postgres dropped log files it still needed. To recover, run `walferry reset` (see below). The
next start copies every table again.

The size is a trade-off. A bigger size gives you more time to fix a stopped pipeline. A smaller size protects the
disk sooner.

## Health endpoints

walferry serves these over HTTP. The default address is `127.0.0.1:8080`. Change it with `listen` in the `[http]`
section. There is no login, so keep it on a private network.

- `/healthz`: says the process is up.
- `/readyz`: 200 when every pipeline is running. Otherwise 503, and the body names the pipelines that are not.
- `/status`: JSON, one entry per pipeline. It holds the phase, the error, the time in this phase, the number of
  changes, copied rows, `lag_bytes`, `delay_ms` and `restarts`.
- `/metrics`: Prometheus text format.

A pipeline's phase is one of:

- `starting`: it is starting up.
- `running`: it is working.
- `retrying`: it failed and will try again by itself.
- `stopped`: it failed in a way that trying again cannot fix. A person must act.

## Metrics

These are all the metrics from `/metrics`. They are defined in `crates/walferry/src/status.rs`.

| Metric | Type | Meaning |
|---|---|---|
| `walferry_up` | gauge | 1 while the pipeline is running, otherwise 0 |
| `walferry_changes_total` | counter | Row changes sent to Kafka |
| `walferry_copied_rows_total` | counter | Existing rows sent by backfills |
| `walferry_bytes_total` | counter | Bytes of messages before compression |
| `walferry_commits_total` | counter | Commits to Kafka |
| `walferry_restarts_total` | counter | Times the pipeline failed and started again |
| `walferry_truncates_ignored_total` | counter | `TRUNCATE` commands that were not passed on |
| `walferry_values_as_null_total` | counter | Values that the format cannot hold, sent as null: `NaN` and infinity in some settings, and in Avro the placeholder in some types |
| `walferry_split_transactions_total` | counter | Transactions too long for one Kafka commit, so sent in parts |
| `walferry_rows_read_back_total` | counter | Changes whose large values were read from the table (`large_values = "read"`) |
| `walferry_rows_gone_total` | counter | Changes sent with a placeholder because their row was already gone |
| `walferry_lag_bytes` | gauge | Log bytes that Postgres has and Kafka does not have yet |
| `walferry_delay_seconds` | gauge | Time from the last commit in Postgres to its commit in Kafka |

## What to alert on

These are the signs that something needs a person. The time limits are starting points. Tune them to your system.

- **`walferry_up` is 0** for more than a few minutes. The pipeline is not running.
- **`/readyz` returns 503**. A pipeline is stopped or retrying.
- **`walferry_lag_bytes` keeps growing.** Kafka is falling behind, or walferry is stuck.
- **`walferry_restarts_total` keeps rising.** The pipeline fails again and again. Read `/status` for the error.
- **Disk use on the Postgres server** keeps growing while walferry is stopped. This is the WAL kept by the slot.
  In `pg_replication_slots`, `safe_wal_size` says how many bytes are left before the slot is lost.

An example for Prometheus, to alert when restarts keep coming:

```
increase(walferry_restarts_total[15m]) > 0
```

## Failover to a standby

Failover means a standby server takes over when the primary goes down. walferry can keep going after a failover
on Postgres 17 or newer.

On the **standby**, in `postgresql.conf`:

```
sync_replication_slots = on
hot_standby_feedback = on
primary_slot_name = 'walferry_standby'
primary_conninfo = 'host=primary.internal port=5432 dbname=shop user=replicator'
```

The `dbname` in `primary_conninfo` is required. The standby then keeps a copy of walferry's slot.

On the **primary**, in `postgresql.conf`:

```
synchronized_standby_slots = 'walferry_standby'
```

This is the standby's slot name. With it, Kafka never gets a change that the standby does not have yet.

Also:

- Point `host` in the walferry config at a name that always leads to the primary, such as a DNS name that moves
  on failover.
- A slot that you created yourself, or that an older walferry created, needs its failover option turned on. Stop
  walferry, then send this over a replication connection:

  ```sh
  psql "host=primary.internal dbname=shop user=cdc replication=database" -c "ALTER_REPLICATION_SLOT shop (FAILOVER true)"
  ```

- Without the setting on the primary, Kafka can be ahead of the standby. After a failover, walferry notices this and
  stops with an error. The lab test for this is `failover` in [../lab/check/README.md](../lab/check/README.md).

## When a pipeline is stopped

A stopped pipeline has a reason in `/status`. Work through it in this order:

1. Read the error in `/status`:

   ```sh
   curl -s http://127.0.0.1:8080/status
   ```

2. Fix the cause. For example, bring back the replication slot, or fix the password or the server name.
3. Only if the slot is gone or you accept a full copy, run `walferry reset`. It forgets the saved progress of that
   pipeline and drops its slot. The next start copies every table again, so the topics get those rows again.

   ```sh
   walferry reset config.toml shop
   ```

`reset` refuses while the pipeline runs, so stop walferry first. On SIGTERM or Ctrl-C, walferry waits up to 25
seconds for its pipelines to stop.

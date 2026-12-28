//! One pipeline: Postgres to Kafka.
//!
//! The rules that keep it correct:
//!
//! 1. Postgres is told "done" only after Kafka has the rows *and* our saved position.
//! 2. After a restart a transaction is sent again from its first change. We never skip changes
//!    inside a transaction, so no saved position can point past something that was not sent.
//! 3. Backfill and stream take turns in one task. A chunk is read only while the stream stands
//!    still, and only from a snapshot that shows every transaction we already sent. So a copied
//!    row can never be older than a change that readers already have.
//! 4. Anything unexpected ends the run. The next run starts again from the saved position.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use bytes::Bytes;
use futures_util::{FutureExt as _, TryStreamExt as _};
use pgwire_replication::{ReplicationClient, ReplicationEvent};
use tokio::sync::watch;
use tokio_postgres::{Client, SimpleQueryMessage, SimpleQueryRow};

use crate::avro;
use crate::config::{Backfill, Kafka, LargeValues, Pipeline, SchemaRegistry};
use crate::event::{self, Column, Encoding, Format, Lsn, Op, Origin, Row, Table};
use crate::kafka::Sink;
use crate::pg::{self, Published, Snapshot};
use crate::pgoutput::{self, Cell, Message, Old, Relation};
use crate::registry::Registry;
use crate::state::{Copy, State};
use crate::status::{Phase, Status};
use crate::types::{self, Catalog};

/// A failure that trying again cannot fix.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct NeedsPerson(pub String);

macro_rules! needs_person {
    ($($arg:tt)*) => { return Err(anyhow::Error::new(NeedsPerson(format!($($arg)*)))) };
}

/// Commit at least this often while the stream is busy.
const BATCH_TIME: Duration = Duration::from_millis(100);
const BATCH_RECORDS: u64 = 100_000;
/// How often to look for tables that joined the publication.
const NEW_TABLES: Duration = Duration::from_secs(10);
/// How often an idle pipeline saves its position, so that Postgres can drop old log files.
const IDLE_SAVE: Duration = Duration::from_secs(10);
/// A single transaction that takes longer is committed to Kafka in parts (Kafka's own limit is 10 minutes).
const SPLIT_AFTER: Duration = Duration::from_secs(240);
/// Aim for chunks of this size, whatever the width of the rows.
const CHUNK_BYTES: usize = 8 << 20;
const CHUNK_ROWS: usize = 20_000;
/// How many changes wait at most for one reading of large values, and how many bytes of them.
const WAITING_ROWS: usize = 500;
const WAITING_BYTES: usize = 4 << 20;
/// Hold about this much of the values that were read. One value can be larger.
const FOUND_BYTES: usize = 16 << 20;

/// Microseconds from 1970 to 2000, where Postgres starts to count.
const PG_EPOCH_US: i64 = 946_684_800_000_000;

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(0)
}

async fn stopped(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|s| *s).await;
}

/// Runs a pipeline until `shutdown`, starting it again after failures.
pub async fn supervise(
    kafka: Kafka,
    registry: Option<SchemaRegistry>,
    cfg: Pipeline,
    status: Arc<Status>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut wait = Duration::from_secs(1);
    while !*shutdown.borrow() {
        let started = Instant::now();
        status.set(Phase::Starting, None);
        // A separate task, so that even a panic only ends this run and not the program.
        let run = {
            let (kafka, registry, cfg, status, shutdown) =
                (kafka.clone(), registry.clone(), cfg.clone(), Arc::clone(&status), shutdown.clone());
            tokio::spawn(
                async move { Box::pin(run(&kafka, registry.as_ref(), &cfg, &status, shutdown)).await },
            )
        };
        let error = match run.await {
            Ok(Ok(())) => return,
            Ok(Err(e)) => e,
            Err(e) => anyhow!("a bug in walferry ended the run: {e}"),
        };
        if error.is::<NeedsPerson>() {
            tracing::error!(pipeline = cfg.name, "stopped, a person must act: {error:#}");
            status.set(Phase::Stopped, Some(format!("{error:#}")));
            stopped(&mut shutdown).await;
            return;
        }
        if started.elapsed() > Duration::from_secs(60) {
            wait = Duration::from_secs(1);
        }
        status.restarts.fetch_add(1, Relaxed);
        status.set(Phase::Retrying, Some(format!("{error:#}")));
        tracing::warn!(pipeline = cfg.name, wait_s = wait.as_secs(), "failed, will start again: {error:#}");
        tokio::select! {
            () = stopped(&mut shutdown) => return,
            () = tokio::time::sleep(wait) => {}
        }
        wait = (wait * 2).min(Duration::from_secs(30));
    }
}

/// Forgets a pipeline's progress and drops its slot, so that its next start copies every table again.
pub async fn reset(kafka: &Kafka, cfg: &Pipeline) -> Result<()> {
    let pg = pg::connect(&cfg.postgres).await?;
    ensure!(pg::lock(&pg, &cfg.slot).await?, "the pipeline is running; stop it first");
    let mut sink = Sink::open(kafka, cfg).await?;
    sink.load_state().await?; // also creates the topic, if it is not there
    // The slot goes first. If this stops halfway, the saved progress without a slot is noticed at the next start.
    pg.execute(
        "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = $1",
        &[&cfg.slot],
    )
    .await
    .with_context(|| format!("dropping slot {}", cfg.slot))?;
    sink.clear_state().await
}

/// The Postgres transaction we are in the middle of.
struct Tx {
    xid: u32,
    commit_us: i64,
}

/// A table whose existing rows are being copied.
struct Copying {
    table: Published,
    /// Sessions that wrote to the table before its changes were sure to be in the stream.
    writers: HashSet<String>,
    rows_per_chunk: usize,
}

/// A change that waits for large values, or stands behind one that does.
struct Waiting {
    relation: u32,
    origin: Origin,
    data: Bytes,
}

/// The number of a waiting change, and its key as SQL values.
type RowKey = (usize, Vec<String>);

/// Values read from a table for one waiting change.
struct Found {
    row: SimpleQueryRow,
    /// Each column's place in the table, and in `row`.
    places: Arc<Vec<(usize, usize)>>,
}

impl Found {
    fn fill<'a>(&'a self, new: &mut Row<'a>) {
        for (column, place) in self.places.iter() {
            if let Some(cell) = new.get_mut(*column).filter(|c| **c == Cell::Unchanged) {
                *cell = self.row.get(*place).map_or(Cell::Null, |text| Cell::Text(text.as_bytes()));
            }
        }
    }
}

struct Engine<'a> {
    cfg: &'a Pipeline,
    status: &'a Status,
    pg: Client,
    sink: Sink,
    /// Only for Avro.
    registry: Option<Registry>,
    stream: ReplicationClient,
    state: State,
    catalog: Catalog,
    /// Tables by id. `None` is a table we were told to leave out.
    tables: HashMap<u32, Option<Arc<Table>>>,
    /// The types of their columns, as the stream described them.
    column_types: HashMap<u32, Vec<u32>>,
    /// Changes in order, not sent yet. Empty unless large values are read from the tables.
    waiting: Vec<Waiting>,
    waiting_bytes: usize,
    /// How many changes to read values for at once. Starts small, because the values can be huge.
    read_rows: usize,
    tx: Option<Tx>,
    /// Where the last whole transaction ended.
    position: Lsn,
    previous_commit: Lsn,
    commit_us: i64,
    /// Records since the last Kafka commit, and when the first of them came.
    records: u64,
    batch_started: Instant,
    last_commit: Instant,
    last_save: Instant,
    /// Sent transactions that a new snapshot may not show yet.
    unseen: Vec<u32>,
    to_copy: VecDeque<String>,
    copying: Option<Copying>,
    copy_not_before: Instant,
    tables_checked: Instant,
    key: Vec<u8>,
    value: Vec<u8>,
}

async fn run(
    kafka: &Kafka,
    registry: Option<&SchemaRegistry>,
    cfg: &Pipeline,
    status: &Status,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let registry = registry.filter(|_| cfg.encoding == Encoding::Avro).map(Registry::new).transpose()?;
    let pg = pg::connect(&cfg.postgres).await?;
    let server = pg::server(&pg).await?;
    ensure!(pg::lock(&pg, &cfg.slot).await?, "another walferry is running this pipeline");
    let tables = publication(&pg, cfg).await?;
    // Only after we hold the lock: this locks out the previous writer for good.
    let sink = Sink::open(kafka, cfg).await?;
    let saved = sink.load_state().await?.map(|b| State::read(&b)).transpose()?;
    let mut state = resume(&pg, cfg, &server, saved, &tables).await?;

    let start = state.lsn;
    let config = pg::replication_config(&cfg.postgres, &cfg.slot, &cfg.publication, start)?;
    let mut stream = ReplicationClient::connect_gated(config).await.context("starting the change stream")?;
    follow_failover(&mut stream, &mut state, cfg).await?;
    stream.start().await.context("starting the change stream")?;
    stream.wait_started().await.context("starting the change stream")?;
    tracing::info!(pipeline = cfg.name, position = %start, tables = tables.len(), "streaming");

    let to_copy = state
        .tables
        .iter()
        .filter(|(_, c)| matches!(c, Copy::Copying { .. }))
        .map(|(t, _)| t.clone())
        .collect();
    let now = Instant::now();
    let mut engine = Engine {
        cfg,
        status,
        unseen: pg::waiting_for_replica(&pg).await?,
        pg,
        sink,
        registry,
        stream,
        catalog: Catalog::new(),
        tables: HashMap::new(),
        column_types: HashMap::new(),
        waiting: Vec::new(),
        waiting_bytes: 0,
        read_rows: 8,
        tx: None,
        position: start,
        previous_commit: start,
        commit_us: 0,
        records: 0,
        batch_started: now,
        last_commit: now,
        // The first idle moment saves the state, so that a later start can notice a lost slot.
        last_save: now.checked_sub(IDLE_SAVE).unwrap_or(now),
        to_copy,
        copying: None,
        copy_not_before: now,
        tables_checked: now,
        key: Vec::with_capacity(256),
        value: Vec::with_capacity(4096),
        state,
    };
    status.set_tables(&engine.state.tables);
    status.set(Phase::Running, None);
    let result = engine.work(shutdown).await;
    if result.is_err() {
        engine.sink.abort().await;
    }
    result
}

/// The tables to follow, after checking that the publication really sends them.
async fn publication(pg: &Client, cfg: &Pipeline) -> Result<Vec<Published>> {
    let all = match pg::published(pg, &cfg.publication).await? {
        Some(tables) => tables,
        None if cfg.tables.is_empty() => {
            needs_person!(
                "publication {} does not exist; create it, or list `tables` and walferry will",
                cfg.publication
            )
        }
        None => {
            pg::create_publication(pg, &cfg.publication, &cfg.tables).await?;
            tracing::info!(pipeline = cfg.name, publication = cfg.publication, "created the publication");
            pg::published(pg, &cfg.publication).await?.unwrap_or_default()
        }
    };
    let names: HashSet<_> = all.iter().map(Published::full_name).collect();
    let missing: Vec<_> = cfg.tables.iter().filter(|t| !names.contains(*t)).cloned().collect();
    if !missing.is_empty() {
        needs_person!(
            "publication {p} does not send {}; run: ALTER PUBLICATION {p} ADD TABLE {}",
            missing.join(", "),
            missing.join(", "),
            p = cfg.publication
        );
    }
    let wanted: Vec<_> =
        all.into_iter().filter(|t| cfg.tables.is_empty() || cfg.tables.contains(&t.full_name())).collect();
    for t in &wanted {
        if t.replica_identity == "n" || (t.replica_identity == "d" && !t.has_primary_key) {
            tracing::warn!(
                pipeline = cfg.name,
                table = t.full_name(),
                "no primary key: Postgres refuses updates and deletes on it"
            );
        }
    }
    Ok(wanted)
}

/// Decides where to start, and refuses to start when changes would be missing.
async fn resume(
    pg: &Client,
    cfg: &Pipeline,
    server: &pg::Server,
    saved: Option<State>,
    tables: &[Published],
) -> Result<State> {
    let slot = pg::slot(pg, &cfg.slot).await?;
    let mut state = match (saved, slot) {
        (Some(state), slot) => {
            let again = "changes are missing, so the tables must be copied again: run `walferry reset`";
            if state.system_id != server.system_id {
                needs_person!(
                    "this is another Postgres server (id {}, was {}); {again}",
                    server.system_id,
                    state.system_id
                );
            }
            if state.slot != cfg.slot {
                needs_person!("the slot changed from {} to {}; {again}", state.slot, cfg.slot);
            }
            let Some(slot) = slot else { needs_person!("slot {} is gone; {again}", cfg.slot) };
            if slot.lost.is_some() {
                needs_person!("Postgres dropped log files that slot {} still needed; {again}", cfg.slot);
            }
            if slot.confirmed > state.lsn {
                needs_person!(
                    "slot {} was moved to {} by something else, but Kafka has only up to {}; {again}",
                    cfg.slot,
                    slot.confirmed,
                    state.lsn
                );
            }
            if state.lsn > server.wal_end {
                needs_person!(
                    "Kafka has changes up to {}, but this server ends at {}: it lost its newest changes, probably in a failover; {again}",
                    state.lsn,
                    server.wal_end
                );
            }
            state
        }
        (None, slot) => {
            let lsn = match slot {
                Some(slot) if slot.lost.is_some() => {
                    needs_person!("Postgres dropped log files that slot {} needed; drop the slot", cfg.slot)
                }
                Some(slot) => slot.confirmed,
                None => {
                    let lsn = pg::create_slot(pg, &cfg.slot).await?;
                    tracing::info!(pipeline = cfg.name, slot = cfg.slot, position = %lsn, "created the slot");
                    lsn
                }
            };
            State {
                version: State::VERSION,
                system_id: server.system_id.clone(),
                slot: cfg.slot.clone(),
                timeline: None,
                lsn,
                tables: [].into(),
            }
        }
    };
    state.tables.retain(|name, _| tables.iter().any(|t| t.full_name() == *name));
    if cfg.backfill == Backfill::Initial {
        for t in tables {
            state.tables.entry(t.full_name()).or_insert(Copy::START);
        }
    }
    Ok(state)
}

/// After a failover: goes on only if the new primary has everything that Kafka already has.
///
/// `resume` sees when the new primary's log ends before our position. But once the new primary has
/// written more, its log is longer and only the place where it left the old timeline shows the loss.
/// Asked on the stream's own connection, so it is about the server that the stream comes from.
async fn follow_failover(stream: &mut ReplicationClient, state: &mut State, cfg: &Pipeline) -> Result<()> {
    let now = stream.identify_system().await.context("asking for the timeline")?.timeline;
    if let Some(before) = state.timeline.filter(|before| *before != now) {
        let again = "the tables must be copied again: run `walferry reset`";
        // Timeline 1 has no history: nothing came before it.
        let left = if now > 1 {
            let history = stream.timeline_history(now).await.context("asking for the timeline's history")?;
            pg::left_timeline(&String::from_utf8_lossy(&history.content), before)
        } else {
            None
        };
        match left {
            None => needs_person!(
                "this server (timeline {now}) does not come from the one walferry read before (timeline {before}); {again}"
            ),
            Some(left) if state.lsn > left => needs_person!(
                "Kafka has changes up to {}, but this server took over at {left}: it lost its newest changes in a failover; {again}",
                state.lsn
            ),
            Some(left) => tracing::info!(
                pipeline = cfg.name,
                before,
                now,
                took_over_at = %left,
                "a failover; the new primary has everything that Kafka has"
            ),
        }
    }
    state.timeline = Some(now);
    Ok(())
}

/// The columns whose values an update left out and did not give in any other way. Empty if the row has no key
/// to find it by.
fn missing(table: &Table, message: &Message<'_>) -> Vec<usize> {
    match message {
        Message::Update { old, new, .. } if table.has_key() && !matches!(old, Some(Old::Full(_))) => {
            new.cells().enumerate().filter(|(_, c)| *c == Cell::Unchanged).map(|(i, _)| i).collect()
        }
        _ => Vec::new(),
    }
}

/// The query for large values: one row for each change, in order, with its number and whether the row exists.
/// Also says where each column is in the result. `None` if the table was altered so that nothing fits.
fn lookup(
    table: &Table,
    types: Option<&Vec<u32>>,
    now: &[pg::TableColumn],
    name: &str,
    columns: &BTreeSet<usize>,
    rows: &[RowKey],
) -> Option<(String, Vec<(usize, usize)>)> {
    let current = |i: usize, name: &str| {
        now.iter().find(|c| c.name == name && types.and_then(|t| t.get(i)) == Some(&c.type_oid))
    };
    let key: Vec<_> = table.key_columns().map(|(i, c)| current(i, &c.name)).collect::<Option<_>>()?;
    let kept: Vec<_> =
        columns.iter().filter_map(|i| Some((*i, current(*i, &table.columns.get(*i)?.name)?))).collect();
    let values: Vec<_> = rows
        .iter()
        .map(|(n, values)| {
            let casts = values.iter().zip(&key).map(|(v, c)| format!(", {v}::{}", c.type_name));
            format!("({n}{})", casts.collect::<String>())
        })
        .collect();
    let names: String = (0..key.len()).map(|i| format!(", k{i}")).collect();
    let on: Vec<_> =
        key.iter().enumerate().map(|(i, c)| format!("t.{} = v.k{i}", pg::ident(&c.name))).collect();
    let list: String = kept.iter().map(|(_, c)| format!(", t.{}", pg::ident(&c.name))).collect();
    let first = pg::ident(&key.first()?.name);
    let sql = format!(
        "select v.n, t.{first}{list} from (values {}) v (n{names}) left join {name} t on {} order by v.n",
        values.join(", "),
        on.join(" and "),
    );
    let places = kept.iter().enumerate().map(|(place, (i, _))| (*i, place + 2)).collect();
    Some((sql, places))
}

impl Engine<'_> {
    async fn work(&mut self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let interval = Duration::from_millis(self.cfg.commit_interval_ms);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            // Take what is already here without waiting. `None` means the stream is quiet right now.
            let mut next = tokio::task::unconstrained(self.stream.recv()).now_or_never();
            if next.is_none() && !self.waiting.is_empty() {
                self.send_waiting().await?;
                continue;
            }
            if next.is_none() {
                if self.tx.is_none() {
                    if self.records > 0 && self.last_commit.elapsed() >= interval {
                        self.commit().await?;
                        continue;
                    }
                    if self.copy_ready() {
                        self.copy_step().await?;
                        continue;
                    }
                }
                let quiet = self.tx.is_none();
                let commit_at = self.last_commit + interval;
                next = tokio::select! {
                    biased;
                    () = stopped(&mut shutdown) => return self.stop().await,
                    event = self.stream.recv() => Some(event),
                    () = tokio::time::sleep_until(commit_at.into()), if quiet && self.records > 0 => None,
                    () = tokio::time::sleep_until(self.copy_not_before.into()), if quiet && self.has_copy_work() => None,
                    _ = tick.tick() => { self.housekeeping().await?; None }
                };
            }
            let Some(event) = next else { continue };
            let event = event
                .context("the change stream failed")?
                .ok_or_else(|| anyhow!("Postgres ended the change stream"))?;
            let whole = self.handle(event).await?;

            if self.records > 0 {
                let age = self.batch_started.elapsed();
                if whole && self.tx.is_none() && (age >= BATCH_TIME || self.records >= BATCH_RECORDS) {
                    self.commit().await?;
                    if *shutdown.borrow() {
                        return self.stop().await;
                    }
                    self.housekeeping().await?;
                    if self.copy_ready() {
                        self.copy_step().await?;
                    }
                } else if self.tx.is_some() && age >= SPLIT_AFTER {
                    tracing::warn!(
                        pipeline = self.cfg.name,
                        "a very long transaction is committed to Kafka in parts; a crash now can repeat it"
                    );
                    self.status.split_transactions.fetch_add(1, Relaxed);
                    // The position stays before this transaction, so nothing of it can be lost.
                    self.send_waiting().await?;
                    self.sink.commit(None).await?;
                    self.records = 0;
                }
            }
        }
    }

    async fn stop(&mut self) -> Result<()> {
        if self.tx.is_none() {
            self.commit().await?;
        } else {
            self.sink.abort().await;
        }
        self.stream.stop();
        tracing::info!(pipeline = self.cfg.name, position = %self.state.lsn, "stopped");
        Ok(())
    }

    /// Commits rows and position to Kafka, then tells Postgres.
    async fn commit(&mut self) -> Result<()> {
        self.send_waiting().await?;
        self.state.lsn = self.position.max(self.state.lsn);
        self.sink.commit(Some(&self.state.write()?)).await?;
        self.stream.update_applied_lsn(pgwire_replication::Lsn::from_u64(self.state.lsn.0));
        if self.records > 0 && self.commit_us > 0 {
            self.status.delay_us.store(u64::try_from(now_us() - self.commit_us).unwrap_or(0), Relaxed);
        }
        self.status.commits.fetch_add(1, Relaxed);
        self.records = 0;
        self.last_commit = Instant::now();
        self.last_save = self.last_commit;
        Ok(())
    }

    async fn housekeeping(&mut self) -> Result<()> {
        // Our lock lives on this connection. Without it another walferry may take over.
        ensure!(!self.pg.is_closed(), "lost the control connection to Postgres");
        let nulls = types::SENT_AS_NULL.swap(0, Relaxed);
        if nulls > 0 {
            tracing::warn!(
                pipeline = self.cfg.name,
                nulls,
                "values that this format cannot hold were sent as null: NaN or infinity in a numeric column (decimals = \"string\" keeps them), or in Avro a large unchanged value of some types (REPLICA IDENTITY FULL keeps them)"
            );
            self.status.values_as_null.fetch_add(nulls, Relaxed);
        }
        let end = self.stream.metrics().last_wal_end().as_u64();
        self.status.lag_bytes.store(end.saturating_sub(self.state.lsn.0), Relaxed);
        if self.tx.is_none()
            && self.records == 0
            && self.position > self.state.lsn
            && self.last_save.elapsed() >= IDLE_SAVE
        {
            self.commit().await?;
        }
        if self.cfg.backfill == Backfill::Initial && self.tables_checked.elapsed() >= NEW_TABLES {
            self.tables_checked = Instant::now();
            self.check_tables().await?;
        }
        if self.unseen.len() > 50_000 {
            let snapshot = self.snapshot().await?;
            self.unseen.retain(|xid| !snapshot.sees(*xid));
        }
        Ok(())
    }

    /// Copies tables that joined the publication, and forgets those that left it: if one comes back,
    /// it has missed changes and must be copied again.
    async fn check_tables(&mut self) -> Result<()> {
        let all = pg::published(&self.pg, &self.cfg.publication).await?.unwrap_or_default();
        let names: HashSet<_> = all
            .iter()
            .map(Published::full_name)
            .filter(|n| self.cfg.tables.is_empty() || self.cfg.tables.contains(n))
            .collect();
        self.state.tables.retain(|name, _| names.contains(name));
        self.to_copy.retain(|name| names.contains(name));
        if self.copying.as_ref().is_some_and(|c| !names.contains(&c.table.full_name())) {
            self.copying = None;
        }
        for name in names {
            if !self.state.tables.contains_key(&name) {
                tracing::info!(pipeline = self.cfg.name, table = name, "a new table in the publication");
                self.state.tables.insert(name.clone(), Copy::START);
                self.to_copy.push_back(name);
            }
        }
        self.status.set_tables(&self.state.tables);
        Ok(())
    }

    async fn snapshot(&self) -> Result<Snapshot> {
        let row = self.pg.query_one("select pg_current_snapshot()::text", &[]).await?;
        Snapshot::parse(row.get(0)).ok_or_else(|| anyhow!("cannot read the snapshot"))
    }

    /// Returns true if a transaction ended.
    async fn handle(&mut self, event: ReplicationEvent) -> Result<bool> {
        match event {
            ReplicationEvent::Begin { xid, commit_time_micros, .. } => {
                ensure!(self.tx.is_none(), "a transaction started inside another");
                self.tx = Some(Tx { xid, commit_us: commit_time_micros + PG_EPOCH_US });
            }
            ReplicationEvent::XLogData { wal_start, data, .. } => {
                self.change(Lsn(wal_start.as_u64()), data).await?
            }
            ReplicationEvent::Commit { lsn, end_lsn, .. } => {
                let tx = self.tx.take().ok_or_else(|| anyhow!("a commit without a transaction"))?;
                self.position = Lsn(end_lsn.as_u64());
                self.previous_commit = Lsn(lsn.as_u64());
                self.commit_us = tx.commit_us;
                self.unseen.push(tx.xid);
                return Ok(true);
            }
            // Between transactions, everything before this position was already given to us.
            ReplicationEvent::KeepAlive { wal_end, .. } if self.tx.is_none() => {
                self.position = self.position.max(Lsn(wal_end.as_u64()));
            }
            ReplicationEvent::KeepAlive { .. } | ReplicationEvent::Message { .. } => {}
            ReplicationEvent::StoppedAt { .. } => bail!("the change stream stopped"),
        }
        Ok(false)
    }

    async fn change(&mut self, lsn: Lsn, data: Bytes) -> Result<()> {
        let message = pgoutput::decode(&data).context("reading the change stream")?;
        let relation = match message {
            Message::Relation(relation) => {
                // The waiting changes belong to the old description.
                self.send_waiting().await?;
                self.column_types.insert(relation.oid, relation.columns.iter().map(|c| c.type_oid).collect());
                let table = self.relation(&relation).await?;
                self.tables.insert(relation.oid, table);
                return Ok(());
            }
            Message::Truncate { relations } => {
                for table in relations.iter().filter_map(|r| self.tables.get(r)?.as_ref()) {
                    tracing::warn!(
                        pipeline = self.cfg.name,
                        table = table.name,
                        "TRUNCATE is not passed on; readers keep the old rows"
                    );
                    self.status.truncates_ignored.fetch_add(1, Relaxed);
                }
                return Ok(());
            }
            Message::Ignored => return Ok(()),
            Message::Insert { relation, .. }
            | Message::Update { relation, .. }
            | Message::Delete { relation, .. } => relation,
        };
        let Some(table) = self
            .tables
            .get(&relation)
            .ok_or_else(|| anyhow!("a change for table {relation}, which was not described"))?
        else {
            return Ok(());
        };
        let table = Arc::clone(table);
        let tx = self.tx.as_ref().ok_or_else(|| anyhow!("a change outside a transaction"))?;
        let origin = Origin {
            lsn,
            previous_commit: self.previous_commit,
            xid: Some(tx.xid),
            commit_us: tx.commit_us,
            now_us: now_us(),
        };
        if self.cfg.large_values == LargeValues::Read
            && (!self.waiting.is_empty() || !missing(&table, &message).is_empty())
        {
            self.waiting_bytes += data.len();
            self.waiting.push(Waiting { relation, origin, data });
            if self.waiting.len() >= WAITING_ROWS || self.waiting_bytes >= WAITING_BYTES {
                self.send_waiting().await?;
            }
            return Ok(());
        }
        self.send_change(&table, message, &origin, None).await
    }

    /// Sends every waiting change, in order.
    async fn send_waiting(&mut self) -> Result<()> {
        let mut waiting = std::mem::take(&mut self.waiting);
        self.waiting_bytes = 0;
        while !waiting.is_empty() {
            let asked = waiting.len().min(self.read_rows);
            let (mut found, ready) = self.read_large_values(waiting.get(..asked).unwrap_or_default()).await?;
            if ready < asked {
                self.read_rows = ready.max(1);
            } else if asked == self.read_rows {
                self.read_rows = (asked * 2).min(WAITING_ROWS);
            }
            for (n, w) in waiting.drain(..ready).enumerate() {
                let message = pgoutput::decode(&w.data).context("reading the change stream")?;
                let Some(table) = self.tables.get(&w.relation).and_then(Clone::clone) else { continue };
                if !missing(&table, &message).is_empty() {
                    let count = if found.contains_key(&n) {
                        &self.status.rows_read_back
                    } else {
                        &self.status.rows_gone
                    };
                    count.fetch_add(1, Relaxed);
                }
                self.send_change(&table, message, &w.origin, found.remove(&n).as_ref()).await?;
            }
        }
        Ok(())
    }

    /// Reads the large values that the waiting changes lack. Returns them by the number of the change, and
    /// how many changes can be sent now: the rest did not fit into memory.
    ///
    /// A value may be newer than its change. Then the stream still holds a later change with that value, so
    /// readers always end with the right one. It must never be older, because nothing would correct it.
    async fn read_large_values(&mut self, waiting: &[Waiting]) -> Result<(HashMap<usize, Found>, usize)> {
        let mut found = HashMap::new();
        // By table: the columns to read, and each change's number and key.
        let mut wanted: BTreeMap<u32, (BTreeSet<usize>, Vec<RowKey>)> = BTreeMap::new();
        for (n, w) in waiting.iter().enumerate() {
            let message = pgoutput::decode(&w.data).context("reading the change stream")?;
            let Some(Some(table)) = self.tables.get(&w.relation) else { continue };
            let columns = missing(table, &message);
            if let Message::Update { new, .. } = message
                && !columns.is_empty()
            {
                let new: Row<'_> = new.cells().collect();
                let key = table
                    .key_columns()
                    .map(|(i, _)| match new.get(i) {
                        Some(Cell::Text(text)) => Ok(pg::literal(std::str::from_utf8(text)?)),
                        _ => Ok("null".to_owned()),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let table = wanted.entry(w.relation).or_default();
                table.0.extend(columns);
                table.1.push((n, key));
            }
        }
        if wanted.is_empty() {
            return Ok((found, waiting.len()));
        }

        let oids: Vec<u32> = wanted.keys().copied().collect();
        let names = self.lock_and_see(&oids, waiting).await?;
        let (mut ready, mut bytes) = (waiting.len(), 0);
        for (oid, (columns, rows)) in &wanted {
            // A table that was dropped since then has nothing to read; its changes get the placeholder.
            let (Some(name), Some(Some(table))) = (names.get(oid), self.tables.get(oid)) else { continue };
            let Some((sql, places)) = lookup(
                table,
                self.column_types.get(oid),
                &pg::columns(&self.pg, *oid).await?,
                name,
                columns,
                rows,
            ) else {
                continue;
            };
            let places = Arc::new(places);
            let stream = self.pg.simple_query_raw(&sql).await;
            let stream = stream.with_context(|| format!("reading large values of {name}"))?;
            let mut stream = std::pin::pin!(stream);
            while let Some(message) =
                stream.try_next().await.with_context(|| format!("reading large values of {name}"))?
            {
                let SimpleQueryMessage::Row(row) = message else { continue };
                let n: usize = row.get(0).unwrap_or_default().parse().context("reading large values")?;
                if n >= ready {
                    break;
                }
                // The rows come in the order of the changes. The very first one is always kept, so there is progress.
                bytes += (0..row.len()).filter_map(|i| row.get(i)).map(str::len).sum::<usize>();
                if row.get(1).is_some() {
                    found.insert(n, Found { row, places: Arc::clone(&places) });
                }
                if bytes >= FOUND_BYTES {
                    ready = n + 1;
                    break;
                }
            }
        }
        self.pg.batch_execute("commit").await?;
        Ok((found, ready))
    }

    /// Opens a snapshot that shows every waiting change, with the tables locked so that their columns stay as
    /// they are. Returns the tables' names; they may have been renamed since the change.
    async fn lock_and_see(&mut self, oids: &[u32], waiting: &[Waiting]) -> Result<HashMap<u32, String>> {
        let started = Instant::now();
        let mut warned = false;
        loop {
            let names = pg::names(&self.pg, oids).await?;
            let mut begin =
                "begin isolation level repeatable read read only; set local lock_timeout = '3s'".to_owned();
            if !names.is_empty() {
                let list: Vec<_> = names.values().map(String::as_str).collect();
                begin = format!("{begin}; lock table {} in access share mode", list.join(", "));
            }
            let locked = self.pg.batch_execute(&begin).await;
            if let Err(e) = locked {
                self.pg.batch_execute("rollback").await?;
                let again = [
                    tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE,
                    tokio_postgres::error::SqlState::UNDEFINED_TABLE,
                ];
                if !e.code().is_some_and(|c| again.contains(c)) {
                    return Err(e).context("reading large values");
                }
            } else {
                let snapshot = self.snapshot().await?;
                // Postgres writes a commit to the log a moment before others can see it. Values read now could
                // be older than the change.
                if waiting.iter().filter_map(|w| w.origin.xid).all(|xid| snapshot.sees(xid)) {
                    self.unseen.retain(|xid| !snapshot.sees(*xid));
                    if self.unseen.is_empty() {
                        return Ok(names);
                    }
                }
                self.pg.batch_execute("rollback").await?;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            if !warned && started.elapsed() > Duration::from_secs(10) {
                warned = true;
                tracing::warn!(
                    pipeline = self.cfg.name,
                    "still waiting to read large values: a table is locked, or a commit waits for a standby"
                );
            }
        }
    }

    async fn send_change(
        &mut self,
        table: &Table,
        message: Message<'_>,
        origin: &Origin,
        found: Option<&Found>,
    ) -> Result<()> {
        let read = |tuple: pgoutput::Tuple<'_>| -> Result<()> {
            ensure!(
                tuple.len() == table.columns.len(),
                "{} has {} columns but a row has {}",
                table.name,
                table.columns.len(),
                tuple.len()
            );
            Ok(())
        };
        match message {
            Message::Insert { new, .. } => {
                read(new)?;
                let new: Row<'_> = new.cells().collect();
                self.emit(table, Op::Create, None, Some(&new), origin).await?;
            }
            Message::Update { old, new, .. } => {
                read(new)?;
                let mut new: Row<'_> = new.cells().collect();
                let old: Option<(Row<'_>, bool)> = match old {
                    Some(Old::Key(t)) => Some((t.cells().collect(), false)),
                    Some(Old::Full(t)) => Some((t.cells().collect(), true)),
                    None => None,
                };
                if let Some((old, true)) = &old {
                    event::fill_unchanged(&mut new, old);
                }
                if let Some(found) = found {
                    found.fill(&mut new);
                }
                match &old {
                    // A changed key is a delete of the old row and a create of the new one.
                    Some((old, _)) if table.has_key() && table.key_cells(old).ne(table.key_cells(&new)) => {
                        self.emit(table, Op::Delete, Some(old), None, origin).await?;
                        self.emit(table, Op::Create, None, Some(&new), origin).await?;
                    }
                    Some((old, true)) => self.emit(table, Op::Update, Some(old), Some(&new), origin).await?,
                    _ => self.emit(table, Op::Update, None, Some(&new), origin).await?,
                }
            }
            Message::Delete { old: Old::Key(old) | Old::Full(old), .. } => {
                read(old)?;
                let old: Row<'_> = old.cells().collect();
                self.emit(table, Op::Delete, Some(&old), None, origin).await?;
            }
            _ => {}
        }
        self.status.changes.fetch_add(1, Relaxed);
        Ok(())
    }

    async fn emit(
        &mut self,
        table: &Table,
        op: Op,
        before: Option<&[Cell<'_>]>,
        after: Option<&[Cell<'_>]>,
        origin: &Origin,
    ) -> Result<()> {
        let row = after.or(before).unwrap_or_default();
        let has_key = event::key(&mut self.key, table, row)?;
        event::message(&mut self.value, self.cfg.format, table, op, before, after, origin)?;
        let key = has_key.then_some(self.key.as_slice());
        if self.records == 0 {
            self.batch_started = Instant::now();
        }
        self.records += 1;
        self.sink.send(&table.topic, key, Some(&self.value)).await?;
        if op == Op::Delete && has_key && self.cfg.tombstones && self.cfg.format == Format::Debezium {
            self.sink.send(&table.topic, key, None).await?;
        }
        self.status.bytes.fetch_add((self.key.len() + self.value.len()) as u64, Relaxed);
        Ok(())
    }

    /// Prepares a table when Postgres describes it: at its first change, and again after it was altered.
    async fn relation(&mut self, r: &Relation) -> Result<Option<Arc<Table>>> {
        let full_name = format!("{}.{}", r.schema, r.name);
        if !self.cfg.tables.is_empty() && !self.cfg.tables.contains(&full_name) {
            return Ok(None);
        }
        pg::load_types(&self.pg, &mut self.catalog, r.columns.iter().map(|c| c.type_oid)).await?;
        let places: HashMap<String, i32> = pg::columns(&self.pg, r.oid)
            .await?
            .into_iter()
            .filter_map(|c| Some((c.name, c.key_position?)))
            .collect();
        // The stream marks the key's columns but not their order. With a full replica identity it marks
        // every column, so the real key must be asked for.
        let asked = matches!(r.replica_identity, b'f' | b'n');
        let columns: Vec<_> = r
            .columns
            .iter()
            .map(|c| {
                let place = places.get(&c.name).copied();
                let key = if asked { place } else { c.identity.then(|| place.unwrap_or(i32::MAX)) };
                (c.name.as_ref(), c.type_oid, c.type_modifier, key)
            })
            .collect();
        Ok(Some(Arc::new(self.prepare(&r.schema, &r.name, &columns).await?)))
    }

    /// Gets a table ready to be written: its topic, and for Avro its schemas.
    /// A column is its name, type, type modifier and place in the key.
    async fn prepare(
        &mut self,
        schema: &str,
        name: &str,
        columns: &[(&str, u32, i32, Option<i32>)],
    ) -> Result<Table> {
        let (prefix, database) = (&self.cfg.topic_prefix, &self.cfg.postgres.database);
        let of = |(name, oid, modifier, key): &(&str, u32, i32, Option<i32>)| {
            Column::new(name, types::resolve(*oid, *modifier, &self.catalog, self.cfg.types), *key)
        };
        let table = Table::new(schema, name, prefix, database, columns.iter().map(of).collect());
        self.sink.ensure_topic(&table.topic).await?;
        let Some(registry) = &mut self.registry else { return Ok(table) };
        let types: Vec<_> = columns
            .iter()
            .map(|(_, oid, modifier, _)| avro::column_type(*oid, *modifier, &self.catalog, self.cfg.types))
            .collect();
        let (key, value) =
            avro::schemas(&table, &types, prefix, self.cfg.format).map_err(|e| anyhow!("{e}"))?;
        let key = match key {
            Some(key) => Some(registry.id(&format!("{}-key", table.topic), &key).await?),
            None => None,
        };
        let value = registry.id(&format!("{}-value", table.topic), &value).await?;
        let prepared = avro::Prepared::new(&table, prefix, database, key, value);
        Ok(table.with_avro(prepared))
    }

    fn has_copy_work(&self) -> bool {
        self.copying.is_some() || !self.to_copy.is_empty()
    }

    fn copy_ready(&self) -> bool {
        self.has_copy_work() && Instant::now() >= self.copy_not_before
    }

    /// One small piece of copying. Runs only between transactions of the stream.
    async fn copy_step(&mut self) -> Result<()> {
        let Some(mut copying) = self.copying.take() else {
            let Some(name) = self.to_copy.pop_front() else { return Ok(()) };
            let all = pg::published(&self.pg, &self.cfg.publication).await?.unwrap_or_default();
            // It may have left the publication while it waited.
            let Some(table) = all.into_iter().find(|t| t.full_name() == name) else { return Ok(()) };
            // A transaction that wrote to the table before it was published is not in the stream, and
            // a snapshot does not show it before it ends. So wait for all such transactions first.
            let writers = pg::writers(&self.pg, table.oid).await?;
            tracing::info!(pipeline = self.cfg.name, table = name, waiting_for = writers.len(), "copying");
            self.copying = Some(Copying { table, writers, rows_per_chunk: 1000 });
            return Ok(());
        };
        if !copying.writers.is_empty() {
            let now = pg::writers(&self.pg, copying.table.oid).await?;
            copying.writers.retain(|w| now.contains(w));
        }
        if !copying.writers.is_empty() {
            self.copy_not_before = Instant::now() + Duration::from_millis(200);
            self.copying = Some(copying);
            return Ok(());
        }
        let done = self.copy_chunk(&mut copying).await?;
        if !done {
            self.copying = Some(copying);
        }
        self.status.set_tables(&self.state.tables);
        Ok(())
    }

    async fn copy_chunk(&mut self, copying: &mut Copying) -> Result<bool> {
        let table = &copying.table;
        let name = table.full_name();
        let Some(Copy::Copying { after, rows: rows_before }) = self.state.tables.get(&name).cloned() else {
            return Ok(true);
        };

        // The lock comes first, so the columns we read next stay as they are until the chunk is done.
        let begin = format!(
            "begin isolation level repeatable read read only; set local lock_timeout = '3s'; lock table {} in access share mode",
            table.sql_name()
        );
        if let Err(e) = self.pg.batch_execute(&begin).await {
            self.pg.batch_execute("rollback").await?;
            if e.code() != Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE) {
                return Err(e).with_context(|| format!("copying {name}"));
            }
            tracing::info!(pipeline = self.cfg.name, table = name, "the table is locked; the copy waits");
            self.copy_not_before = Instant::now() + Duration::from_secs(2);
            return Ok(false);
        }
        let snapshot = self.snapshot().await?;
        self.unseen.retain(|xid| !snapshot.sees(*xid));
        if !self.unseen.is_empty() {
            // Postgres writes a commit to the log a moment before others can see it. A chunk read now
            // could hold rows that are older than what we already sent.
            self.pg.batch_execute("rollback").await?;
            self.copy_not_before = Instant::now() + Duration::from_millis(2);
            return Ok(false);
        }

        let mut columns = pg::columns(&self.pg, table.oid).await?;
        columns.retain(|c| table.columns.contains(&c.name));
        pg::load_types(&self.pg, &mut self.catalog, columns.iter().map(|c| c.type_oid)).await?;
        let mut key: Vec<_> =
            columns.iter().enumerate().filter_map(|(i, c)| Some((c.key_position?, i, c))).collect();
        key.sort_by_key(|(position, ..)| *position);
        if key.is_empty() && rows_before > 0 {
            needs_person!("{name} lost its primary key during its copy; run `walferry reset` to copy again");
        }
        let key_list = key.iter().map(|(_, _, c)| pg::ident(&c.name)).collect::<Vec<_>>().join(", ");
        let mut conditions = Vec::new();
        if let Some(filter) = &table.filter {
            conditions.push(format!("({filter})"));
        }
        if let Some(after) = &after {
            ensure!(
                after.len() == key.len(),
                "the primary key of {name} changed during its copy; run the copy again"
            );
            let values: Vec<_> = after
                .iter()
                .zip(&key)
                .map(|(v, (_, _, c))| format!("{}::{}", pg::literal(v), c.type_name))
                .collect();
            conditions.push(format!("({key_list}) > ({})", values.join(", ")));
        }
        // Without a primary key there is no place to go on from, so the table is copied in one piece.
        let limit = if key.is_empty() { usize::MAX } else { copying.rows_per_chunk };
        let order =
            if key.is_empty() { String::new() } else { format!(" order by {key_list} limit {limit}") };
        let sql = format!(
            "select {} from {}{}{}{order}",
            columns.iter().map(|c| pg::ident(&c.name)).collect::<Vec<_>>().join(", "),
            table.sql_name(),
            if conditions.is_empty() { "" } else { " where " },
            conditions.join(" and "),
        );
        let key_places: Vec<usize> = key.iter().map(|(_, i, _)| *i).collect();
        let described: Vec<_> =
            columns.iter().map(|c| (c.name.as_str(), c.type_oid, c.type_modifier, c.key_position)).collect();
        let plan = self.prepare(&table.schema, &table.name, &described).await?;

        let now = now_us();
        let origin = Origin {
            lsn: self.position,
            previous_commit: self.previous_commit,
            xid: None,
            commit_us: now,
            now_us: now,
        };
        let (mut rows, mut bytes, mut last) = (0usize, 0usize, None);
        let stream = self.pg.simple_query_raw(&sql).await.with_context(|| format!("copying {name}"))?;
        let mut stream = std::pin::pin!(stream);
        while let Some(message) = stream.try_next().await.with_context(|| format!("copying {name}"))? {
            let SimpleQueryMessage::Row(row) = message else { continue };
            let cells: Row<'_> =
                (0..row.len()).map(|i| row.get(i).map_or(Cell::Null, |t| Cell::Text(t.as_bytes()))).collect();
            self.emit(&plan, Op::Read, None, Some(&cells), &origin).await?;
            rows += 1;
            bytes += self.value.len();
            if self.batch_started.elapsed() >= SPLIT_AFTER {
                tracing::warn!(
                    pipeline = self.cfg.name,
                    table = name,
                    "a very long copy is committed to Kafka in parts; a crash now can repeat it"
                );
                self.sink.commit(None).await?;
                self.records = 0;
            }
            if rows == limit {
                last = Some(
                    key_places.iter().map(|i| row.get(*i).unwrap_or_default().to_owned()).collect::<Vec<_>>(),
                );
            }
        }
        self.pg.batch_execute("commit").await?;

        let total = rows_before + rows as u64;
        let done = last.is_none();
        self.status.copied_rows.fetch_add(rows as u64, Relaxed);
        self.state.tables.insert(
            name.clone(),
            if done { Copy::Done { rows: total } } else { Copy::Copying { after: last, rows: total } },
        );
        self.commit().await?;
        if done {
            tracing::info!(pipeline = self.cfg.name, table = name, rows = total, "copied");
        } else if let Some(width) = bytes.checked_div(rows) {
            copying.rows_per_chunk = (CHUNK_BYTES / width.max(1)).clamp(50, CHUNK_ROWS).min(limit * 4);
        }
        Ok(done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Kind;

    #[test]
    fn reading_large_values() {
        let columns = vec![
            Column::new("b", Kind::Int, Some(2)),
            Column::new("a", Kind::Text, Some(1)),
            Column::new("big", Kind::Text, None),
            Column::new("other", Kind::Text, None),
        ];
        let table = Table::new("public", "t", "p", "d", columns);
        let column = |name: &str, type_oid, type_name: &str| pg::TableColumn {
            name: name.into(),
            type_oid,
            type_modifier: -1,
            type_name: type_name.into(),
            key_position: None,
        };
        let now = [column("a", 25, "text"), column("b", 23, "integer"), column("big", 25, "text")];
        let rows = [(3, vec!["'x'".into(), "'1'".into()]), (7, vec!["'y'".into(), "'2'".into()])];
        let types = vec![23, 25, 25, 25];
        // `other` was dropped since then, so it is not asked for.
        let (sql, places) =
            lookup(&table, Some(&types), &now, "\"public\".\"t\"", &BTreeSet::from([2, 3]), &rows).unwrap();
        assert_eq!(
            sql,
            "select v.n, t.\"a\", t.\"big\" from (values (3, 'x'::text, '1'::integer), (7, 'y'::text, '2'::integer)) \
             v (n, k0, k1) left join \"public\".\"t\" t on t.\"a\" = v.k0 and t.\"b\" = v.k1 order by v.n"
        );
        assert_eq!(places, [(2, 2)]);
        // The key has another type now: these rows cannot be found any more.
        let other = vec![20, 25, 25, 25];
        assert!(lookup(&table, Some(&other), &now, "t", &BTreeSet::from([2]), &rows).is_none());
    }
}

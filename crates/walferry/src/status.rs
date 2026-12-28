//! What a pipeline is doing, for people and for monitoring.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use serde::Serialize;

use crate::state::Copy;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Starting,
    Running,
    /// Failed, and will try again by itself.
    Retrying,
    /// Failed in a way that trying again cannot fix; a person must act.
    Stopped,
}

#[derive(Debug)]
struct Inner {
    phase: Phase,
    error: Option<String>,
    since: Instant,
    tables: BTreeMap<String, Copy>,
}

#[derive(Debug)]
pub struct Status {
    pub name: String,
    inner: Mutex<Inner>,
    pub changes: AtomicU64,
    pub copied_rows: AtomicU64,
    pub bytes: AtomicU64,
    pub commits: AtomicU64,
    pub restarts: AtomicU64,
    pub truncates_ignored: AtomicU64,
    pub values_as_null: AtomicU64,
    pub split_transactions: AtomicU64,
    /// Changes whose large values were read from the table, and those whose row was gone by then.
    pub rows_read_back: AtomicU64,
    pub rows_gone: AtomicU64,
    /// Log bytes that Postgres has and Kafka does not have yet.
    pub lag_bytes: AtomicU64,
    /// Time between the last commit in Postgres and its commit in Kafka.
    pub delay_us: AtomicU64,
}

impl Status {
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            inner: Mutex::new(Inner {
                phase: Phase::Starting,
                error: None,
                since: Instant::now(),
                tables: BTreeMap::new(),
            }),
            changes: AtomicU64::new(0),
            copied_rows: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            commits: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
            truncates_ignored: AtomicU64::new(0),
            values_as_null: AtomicU64::new(0),
            split_transactions: AtomicU64::new(0),
            rows_read_back: AtomicU64::new(0),
            rows_gone: AtomicU64::new(0),
            lag_bytes: AtomicU64::new(0),
            delay_us: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn set(&self, phase: Phase, error: Option<String>) {
        let mut inner = self.lock();
        if inner.phase != phase {
            inner.since = Instant::now();
        }
        inner.phase = phase;
        inner.error = error;
    }

    pub fn set_tables(&self, tables: &BTreeMap<String, Copy>) {
        self.lock().tables.clone_from(tables);
    }

    #[must_use]
    pub fn phase(&self) -> Phase {
        self.lock().phase
    }

    #[must_use]
    pub fn json(&self) -> serde_json::Value {
        let inner = self.lock();
        serde_json::json!({
            "name": self.name,
            "phase": inner.phase,
            "error": inner.error,
            "seconds_in_phase": inner.since.elapsed().as_secs(),
            "tables": inner.tables,
            "changes": self.changes.load(Relaxed),
            "copied_rows": self.copied_rows.load(Relaxed),
            "lag_bytes": self.lag_bytes.load(Relaxed),
            "delay_ms": self.delay_us.load(Relaxed) / 1000,
            "restarts": self.restarts.load(Relaxed),
        })
    }

    /// Prometheus text lines: (name, kind, help, value).
    #[must_use]
    pub fn metrics(&self) -> [(&'static str, &'static str, &'static str, f64); 13] {
        #[expect(clippy::cast_precision_loss, reason = "a gauge does not need more than 53 bits")]
        let n = |a: &AtomicU64| a.load(Relaxed) as f64;
        [
            (
                "walferry_up",
                "gauge",
                "1 while the pipeline is running",
                f64::from(u8::from(self.phase() == Phase::Running)),
            ),
            ("walferry_changes_total", "counter", "Row changes sent to Kafka", n(&self.changes)),
            (
                "walferry_copied_rows_total",
                "counter",
                "Existing rows sent by backfills",
                n(&self.copied_rows),
            ),
            ("walferry_bytes_total", "counter", "Bytes of messages before compression", n(&self.bytes)),
            ("walferry_commits_total", "counter", "Commits to Kafka", n(&self.commits)),
            (
                "walferry_restarts_total",
                "counter",
                "Times the pipeline failed and started again",
                n(&self.restarts),
            ),
            (
                "walferry_truncates_ignored_total",
                "counter",
                "TRUNCATE commands that were not passed on",
                n(&self.truncates_ignored),
            ),
            (
                "walferry_values_as_null_total",
                "counter",
                "Values that the format cannot hold, sent as null",
                n(&self.values_as_null),
            ),
            (
                "walferry_split_transactions_total",
                "counter",
                "Transactions too long for one Kafka commit",
                n(&self.split_transactions),
            ),
            (
                "walferry_rows_read_back_total",
                "counter",
                "Changes whose large values were read from the table",
                n(&self.rows_read_back),
            ),
            (
                "walferry_rows_gone_total",
                "counter",
                "Changes sent with a placeholder because their row was gone",
                n(&self.rows_gone),
            ),
            ("walferry_lag_bytes", "gauge", "Log bytes not yet in Kafka", n(&self.lag_bytes)),
            (
                "walferry_delay_seconds",
                "gauge",
                "From commit in Postgres to commit in Kafka",
                n(&self.delay_us) / 1e6,
            ),
        ]
    }
}

//! Health, status and metrics.

use std::fmt::Write as _;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};

use crate::status::{Phase, Status};

type Pipelines = Arc<Vec<Arc<Status>>>;

pub fn router(pipelines: Vec<Arc<Status>>) -> Router {
    Router::new()
        // Alive: the program answers.
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .route("/status", get(status))
        .route("/metrics", get(metrics))
        .with_state(Arc::new(pipelines))
}

/// Fails if any pipeline is not running, and names it. A dead pipeline must never look healthy.
async fn ready(State(pipelines): State<Pipelines>) -> impl IntoResponse {
    let down: Vec<_> =
        pipelines.iter().filter(|p| p.phase() != Phase::Running).map(|p| p.name.as_str()).collect();
    if down.is_empty() {
        (StatusCode::OK, "ok".to_owned())
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, format!("not running: {}", down.join(", ")))
    }
}

async fn status(State(pipelines): State<Pipelines>) -> impl IntoResponse {
    Json(pipelines.iter().map(|p| p.json()).collect::<Vec<_>>())
}

async fn metrics(State(pipelines): State<Pipelines>) -> impl IntoResponse {
    let mut out = String::new();
    let all: Vec<_> = pipelines.iter().map(|p| (p.name.as_str(), p.metrics())).collect();
    let count = all.first().map_or(0, |(_, m)| m.len());
    for i in 0..count {
        for (n, (pipeline, metrics)) in all.iter().enumerate() {
            let Some((name, kind, help, value)) = metrics.get(i) else { continue };
            if n == 0 {
                let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
            }
            // Pipeline names hold only letters, digits, '.', '_' and '-', so they need no escaping.
            let _ = writeln!(out, "{name}{{pipeline=\"{pipeline}\"}} {value}");
        }
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out)
}

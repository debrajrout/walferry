use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result};
use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tokio::task::JoinSet;
use walferry::config::Config;
use walferry::status::Status;
use walferry::{http, pipeline};

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Postgres change data capture to Kafka.
#[derive(Parser)]
#[command(version)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run every pipeline of the configuration file.
    Run { config: PathBuf },
    /// Read the configuration file and report mistakes, without connecting to anything.
    Check { config: PathBuf },
    /// Forget the progress of one stopped pipeline and drop its slot. Its next start copies every table again.
    Reset { config: PathBuf, pipeline: String },
}

async fn signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn run(config: Config) -> Result<()> {
    let (stop, stopping) = watch::channel(false);
    let mut pipelines = JoinSet::new();
    let mut statuses = Vec::new();
    for p in config.pipelines {
        let status = Arc::new(Status::new(&p.name));
        statuses.push(Arc::clone(&status));
        pipelines.spawn(pipeline::supervise(
            config.kafka.clone(),
            config.schema_registry.clone(),
            p,
            status,
            stopping.clone(),
        ));
    }
    let listener = tokio::net::TcpListener::bind(&config.http.listen)
        .await
        .with_context(|| format!("listening on {}", config.http.listen))?;
    tracing::info!(address = %listener.local_addr()?, "health, status and metrics");
    tokio::spawn(async move { axum::serve(listener, http::router(statuses)).await });

    signal().await;
    tracing::info!("stopping");
    stop.send_replace(true);
    let all = async { while pipelines.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_secs(25), all).await.is_err() {
        // Safe: what was not committed is sent again by the next start.
        tracing::warn!("some pipelines did not stop in time");
    }
    Ok(())
}

fn main() -> Result<()> {
    match Args::parse().command {
        Command::Check { config } => {
            let config = Config::load(&config)?;
            println!("ok: {} pipelines", config.pipelines.len());
            Ok(())
        }
        Command::Reset { config, pipeline } => {
            let config = Config::load(&config)?;
            let Some(p) = config.pipelines.iter().find(|p| p.name == pipeline) else {
                anyhow::bail!("there is no pipeline {pipeline:?} in the configuration");
            };
            tokio::runtime::Runtime::new()?.block_on(pipeline::reset(&config.kafka, p))?;
            println!("{pipeline} starts from the beginning next time");
            Ok(())
        }
        Command::Run { config } => {
            let filter = tracing_subscriber::EnvFilter::try_from_env("WALFERRY_LOG")
                .unwrap_or_else(|_| "info,librdkafka=warn".into());
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .json()
                .flatten_event(true)
                .with_writer(std::io::stderr)
                .init();
            let config = Config::load(&config)?;
            tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(config))
        }
    }
}

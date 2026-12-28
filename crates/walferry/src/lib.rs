//! Postgres change data capture to Kafka.

pub mod avro;
pub mod config;
pub mod event;
pub mod http;
pub mod json;
pub mod kafka;
pub mod pg;
pub mod pgoutput;
pub mod pipeline;
pub mod registry;
pub mod state;
pub mod status;
pub mod time;
pub mod types;

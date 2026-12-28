//! The configuration file (TOML).

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, bail, ensure};
use serde::Deserialize;

use crate::event::{Encoding, Format};
use crate::types::TypeOptions;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub http: Http,
    pub kafka: Kafka,
    #[serde(default)]
    pub schema_registry: Option<SchemaRegistry>,
    #[serde(rename = "pipeline")]
    pub pipelines: Vec<Pipeline>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Http {
    /// Health, status and metrics. There is no login, so the default is this machine only.
    pub listen: String,
}

impl Default for Http {
    fn default() -> Self {
        Self { listen: "127.0.0.1:8080".into() }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kafka {
    pub brokers: String,
    /// A compacted topic that remembers how far each pipeline is.
    #[serde(default = "state_topic")]
    pub state_topic: String,
    /// Used when walferry creates a topic.
    #[serde(default = "one")]
    pub partitions: i32,
    #[serde(default = "one")]
    pub replication: i32,
    /// Passed to librdkafka as they are, for example `security.protocol`.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// Like `options`, but each value is the name of an environment variable to read.
    #[serde(default)]
    pub options_env: BTreeMap<String, String>,
}

/// Where Avro schemas are kept.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistry {
    pub url: String,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    password_env: Option<String>,
    #[serde(default)]
    password_file: Option<PathBuf>,
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    /// If false, only use schemas that someone registered before.
    #[serde(default = "yes")]
    pub register: bool,
}

/// Never prints the password.
impl std::fmt::Debug for SchemaRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (user {:?})", self.url, self.user)
    }
}

impl SchemaRegistry {
    pub fn password(&self) -> Result<String> {
        secret(self.password.as_ref(), self.password_env.as_ref(), self.password_file.as_ref())
    }
}

/// Exactly one of three ways to give a password.
fn secret(text: Option<&String>, env: Option<&String>, file: Option<&PathBuf>) -> Result<String> {
    match (text, env, file) {
        (Some(p), None, None) => Ok(p.clone()),
        (None, Some(name), None) => {
            std::env::var(name).with_context(|| format!("environment variable {name}"))
        }
        (None, None, Some(path)) => Ok(std::fs::read_to_string(path)
            .with_context(|| format!("reading {}", path.display()))?
            .trim_end_matches(['\r', '\n'])
            .to_owned()),
        _ => bail!("set exactly one of password, password_env and password_file"),
    }
}

fn state_topic() -> String {
    "walferry.state".into()
}

fn one() -> i32 {
    1
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    pub name: String,
    pub postgres: Postgres,
    pub slot: String,
    pub publication: String,
    /// `schema.table`. Empty means every table of the publication.
    #[serde(default)]
    pub tables: Vec<String>,
    /// Topics are named `prefix.schema.table`.
    pub topic_prefix: String,
    #[serde(default)]
    pub format: Format,
    #[serde(default)]
    pub encoding: Encoding,
    #[serde(default)]
    pub types: TypeOptions,
    #[serde(default)]
    pub delivery: Delivery,
    #[serde(default)]
    pub backfill: Backfill,
    #[serde(default)]
    pub large_values: LargeValues,
    /// After a delete, also send an empty message so that Kafka can drop the key (`debezium` format only).
    #[serde(default = "yes")]
    pub tombstones: bool,
    /// The shortest time between two commits. Lower means less delay and more work for Kafka.
    #[serde(default = "commit_interval_ms")]
    pub commit_interval_ms: u64,
    /// The most memory for messages that wait for Kafka.
    #[serde(default = "buffer_mb")]
    pub buffer_mb: u32,
}

fn yes() -> bool {
    true
}

fn commit_interval_ms() -> u64 {
    10
}

fn buffer_mb() -> u32 {
    32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    /// Rows and progress are committed together in a Kafka transaction. Readers with
    /// `isolation.level=read_committed` see each change once.
    #[default]
    ExactlyOnce,
    /// No Kafka transactions. A crash can repeat the newest changes.
    AtLeastOnce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Backfill {
    /// Copy the existing rows of every table that was not copied yet.
    #[default]
    Initial,
    /// Only stream new changes.
    Never,
}

/// What to send for a large value that an update did not touch. Postgres leaves it out of the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LargeValues {
    /// The same text as Debezium.
    #[default]
    Placeholder,
    /// Read it from the table. It can be newer than the change, never older.
    Read,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Postgres {
    pub host: String,
    #[serde(default = "pg_port")]
    pub port: u16,
    pub database: String,
    pub user: String,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    password_env: Option<String>,
    #[serde(default)]
    password_file: Option<PathBuf>,
    #[serde(default)]
    pub tls: Tls,
    /// Certificates to trust, in PEM form. Without it, the public ones.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
}

fn pg_port() -> u16 {
    5432
}

/// Never prints the password.
impl std::fmt::Debug for Postgres {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}:{}/{} (tls {:?})", self.user, self.host, self.port, self.database, self.tls)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tls {
    Disable,
    /// Encrypted, but does not check who answers.
    Require,
    /// Encrypted, and the certificate must match the host.
    #[default]
    VerifyFull,
}

impl Postgres {
    pub fn password(&self) -> Result<String> {
        secret(self.password.as_ref(), self.password_env.as_ref(), self.password_file.as_ref())
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("in {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text)?;
        ensure!(!config.pipelines.is_empty(), "there is no [[pipeline]]");
        let (mut names, mut prefixes) = (HashSet::new(), HashSet::new());
        for p in &config.pipelines {
            let simple = |s: &str| {
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            };
            ensure!(simple(&p.name), "pipeline name {:?}: use letters, digits, '.', '_' and '-'", p.name);
            ensure!(simple(&p.topic_prefix), "{}: topic_prefix has the same rules as a name", p.name);
            ensure!(names.insert(&p.name), "two pipelines are named {}", p.name);
            // Two writers on one topic would mix their orders.
            ensure!(prefixes.insert(&p.topic_prefix), "two pipelines use topic_prefix {}", p.topic_prefix);
            let slot_ok = p.slot.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
            ensure!(
                !p.slot.is_empty() && p.slot.len() < 64 && slot_ok,
                "{}: slot uses a-z, 0-9 and '_'",
                p.name
            );
            ensure!(
                !p.publication.contains([',', ' ', '\0']) && !p.publication.is_empty(),
                "{}: publication name",
                p.name
            );
            for t in &p.tables {
                ensure!(
                    t.split_once('.').is_some_and(|(s, t)| !s.is_empty() && !t.is_empty()),
                    "{}: write {t:?} as schema.table",
                    p.name
                );
            }
            ensure!((1..=2048).contains(&p.buffer_mb), "{}: buffer_mb is between 1 and 2048", p.name);
        }
        if config.pipelines.iter().any(|p| p.encoding == Encoding::Avro) {
            let Some(registry) = &config.schema_registry else {
                bail!("encoding = \"avro\" needs a [schema_registry] with a url")
            };
            ensure!(
                registry.url.starts_with("http://") || registry.url.starts_with("https://"),
                "schema_registry: the url starts with http:// or https://"
            );
        }
        for key in config.kafka.options.keys().chain(config.kafka.options_env.keys()) {
            // Changing these would break a promise the rest of the program relies on.
            const OURS: [&str; 7] = [
                "acks",
                "request.required.acks",
                "enable.idempotence",
                "transactional.id",
                "bootstrap.servers",
                "partitioner",
                "delivery.report.only.error",
            ];
            ensure!(!OURS.contains(&key.as_str()), "kafka option {key} is set by walferry");
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = r#"
        [kafka]
        brokers = "localhost:9092"
        [[pipeline]]
        name = "shop"
        slot = "shop"
        publication = "shop"
        topic_prefix = "shop"
        postgres = { host = "db", database = "shop", user = "cdc", password = "secret-word" }
    "#;

    #[test]
    fn defaults_are_the_safe_ones() {
        let c = Config::parse(GOOD).unwrap();
        let p = &c.pipelines[0];
        assert_eq!(
            (p.delivery, p.backfill, p.postgres.tls),
            (Delivery::ExactlyOnce, Backfill::Initial, Tls::VerifyFull)
        );
        assert!(c.http.listen.starts_with("127.0.0.1"));
        assert_eq!(p.postgres.password().unwrap(), "secret-word");
        assert!(!format!("{c:?}").contains("secret-word"), "a password must never reach the log");
    }

    #[test]
    fn avro() {
        let text = GOOD.replace("slot =", "encoding = \"avro\"\nslot =")
            + "\n[schema_registry]\nurl = \"https://r\"\nuser = \"u\"\npassword = \"secret-word\"";
        let c = Config::parse(&text).unwrap();
        let registry = c.schema_registry.as_ref().unwrap();
        assert!(registry.register);
        assert_eq!(registry.password().unwrap(), "secret-word");
        assert!(!format!("{c:?}").contains("secret-word"), "a password must never reach the log");
    }

    #[test]
    fn mistakes_are_refused() {
        let second = &GOOD[GOOD.find("[[pipeline]]").unwrap()..];
        for (what, text) in [
            ("typo", GOOD.replace("slot =", "slott =")),
            ("no pipeline", "pipeline = []\n[kafka]\nbrokers = \"b\"".into()),
            ("same name twice", format!("{GOOD}{second}")),
            ("same topics twice", format!("{GOOD}{}", second.replace("name = \"shop\"", "name = \"b\""))),
            ("bad slot", GOOD.replace("slot = \"shop\"", "slot = \"Shop-1\"")),
            ("bad table", GOOD.replace("slot =", "tables = [\"orders\"]\nslot =")),
            ("avro without a registry", GOOD.replace("slot =", "encoding = \"avro\"\nslot =")),
            ("typo in the registry", format!("{GOOD}\n[schema_registry]\nurl = \"http://r\"\nusr = \"x\"")),
            ("unsafe option", GOOD.replace("[[pipeline]]", "options = { acks = \"1\" }\n[[pipeline]]")),
        ] {
            assert!(Config::parse(&text).is_err(), "{what}");
        }
    }
}

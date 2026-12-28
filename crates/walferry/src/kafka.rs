//! The Kafka side: messages and progress, written together.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, anyhow, bail};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, Consumer as _, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{DeliveryResult, Message as _};
use rdkafka::producer::{BaseRecord, Producer as _, ProducerContext, ThreadedProducer};
use rdkafka::{Offset, TopicPartitionList};

use crate::config::{Delivery, Kafka, Pipeline};

const STATE_KEY: &str = "state";
/// Kafka's own default is 1 MB, which a single wide row can pass.
const MAX_MESSAGE_BYTES: &str = "67108864";

/// The last thing that went wrong with a connection. The library tries again for ever, so a wrong password
/// or certificate would otherwise look like a plain timeout.
#[derive(Clone, Default)]
struct Trouble(Arc<Mutex<Option<String>>>);

impl Trouble {
    fn note(&self, e: &KafkaError, reason: &str) {
        // It follows every other error and says less.
        if !matches!(e, KafkaError::Global(RDKafkaErrorCode::AllBrokersDown)) {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(reason.to_owned());
        }
    }

    /// Adds the last trouble to a failure to reach Kafka.
    fn explain<T, E: Into<anyhow::Error>>(&self, result: Result<T, E>, doing: &'static str) -> Result<T> {
        result.map_err(|e| {
            let e = e.into();
            match &*self.0.lock().unwrap_or_else(PoisonError::into_inner) {
                Some(reason) => e.context(format!("{doing} (last connection error: {reason})")),
                None => e.context(doing),
            }
        })
    }
}

impl ClientContext for Trouble {
    fn error(&self, e: KafkaError, reason: &str) {
        self.note(&e, reason);
        DefaultClientContext.error(e, reason);
    }
}

/// Remembers the first message Kafka refused. librdkafka only reports failures to us.
#[derive(Default)]
struct Reports {
    failed: Mutex<Option<String>>,
    trouble: Trouble,
}

impl ClientContext for Reports {
    fn error(&self, e: KafkaError, reason: &str) {
        self.trouble.error(e, reason);
    }
}

/// librdkafka also reports "end of partition" as an error, which is what we wait for.
struct Reader;

impl ClientContext for Reader {
    fn error(&self, e: KafkaError, reason: &str) {
        if !matches!(e, KafkaError::Global(RDKafkaErrorCode::PartitionEOF)) {
            tracing::warn!(error = %e, reason, "Kafka");
        }
    }

    fn log(&self, level: RDKafkaLogLevel, fac: &str, message: &str) {
        // The user's settings are for writing; that a reader ignores some of them is no news.
        if fac != "CONFWARN" {
            DefaultClientContext.log(level, fac, message);
        }
    }
}

impl ConsumerContext for Reader {}

impl ProducerContext for Reports {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, (): ()) {
        if let Err((e, message)) = result {
            let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
            failed.get_or_insert_with(|| format!("topic {}: {e}", message.topic()));
        }
    }
}

impl Reports {
    fn check(&self) -> Result<()> {
        match &*self.failed.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(e) => bail!("Kafka did not take a message: {e}"),
            None => Ok(()),
        }
    }
}

fn client(cfg: &Kafka) -> Result<ClientConfig> {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", &cfg.brokers).set("client.id", "walferry");
    // OpenSSL is built in and does not know where this system keeps its certificates, so look in the usual places.
    let own_ca = |key: &String| key.starts_with("ssl.ca.");
    if cfg!(feature = "kafka-tls") && !cfg.options.keys().chain(cfg.options_env.keys()).any(own_ca) {
        c.set("ssl.ca.location", "probe");
    }
    for (key, value) in &cfg.options {
        c.set(key, value);
    }
    for (key, name) in &cfg.options_env {
        c.set(key, std::env::var(name).with_context(|| format!("environment variable {name}"))?);
    }
    Ok(c)
}

/// Adds our defaults for writing where the user chose nothing.
/// Never copy settings with `config_map`: it is made for printing and replaces passwords with a placeholder.
fn with_defaults(mut c: ClientConfig) -> ClientConfig {
    for (key, value) in [
        // At its fastest level: about half the size of lz4 for 3% more CPU (lab/baseline/compress.py).
        ("compression.type", "zstd"),
        ("linger.ms", "5"),
        ("batch.size", "1000000"),
        ("message.max.bytes", MAX_MESSAGE_BYTES),
    ] {
        if c.get(key).is_none() {
            c.set(key, value);
        }
    }
    c
}

/// Runs a blocking librdkafka call away from the async threads.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.context("a Kafka call was interrupted")
}

/// Waits until Kafka has every message.
///
/// The library's own `flush` sleeps in steps of 100 ms unless every single message reports back, and we
/// turned those reports off because they cost CPU. So ask often instead. Each call also tells the
/// senders not to wait for fuller batches.
fn drain(producer: &ThreadedProducer<Reports>, limit: Duration) -> Result<(), KafkaError> {
    let deadline = Instant::now() + limit;
    loop {
        match producer.flush(Duration::ZERO) {
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_micros(200));
            }
            other => return other,
        }
    }
}

pub struct Sink {
    producer: ThreadedProducer<Reports>,
    admin: AdminClient<Trouble>,
    kafka: Kafka,
    state_topic: String,
    transactional: bool,
    open: bool,
    known_topics: HashSet<String>,
    max_message: String,
}

impl Sink {
    /// Connects, and locks out any older walferry that still writes for this pipeline.
    pub async fn open(kafka: &Kafka, pipeline: &Pipeline) -> Result<Self> {
        let transactional = pipeline.delivery == Delivery::ExactlyOnce;
        let mut c = with_defaults(client(kafka)?);
        if c.get("compression.type") == Some("zstd") && c.get("compression.level").is_none() {
            c.set("compression.level", "1");
        }
        let max_message = c.get("message.max.bytes").unwrap_or(MAX_MESSAGE_BYTES).to_owned();
        let max_message_kb = max_message.parse::<u32>().context("message.max.bytes")? / 1024;
        c.set("acks", "all")
            .set("enable.idempotence", "true")
            // The same choice of partition as Kafka's Java clients.
            .set("partitioner", "murmur2_random")
            // A message larger than the whole buffer would wait for ever.
            .set(
                "queue.buffering.max.kbytes",
                (pipeline.buffer_mb * 1024).max(max_message_kb + 1024).to_string(),
            )
            // The limit above counts only the messages. The library also needs about 250 bytes for each,
            // so small ones are limited by their number.
            .set("queue.buffering.max.messages", (pipeline.buffer_mb * 1024).to_string())
            .set("delivery.report.only.error", "true");
        if transactional {
            c.set("transactional.id", format!("walferry-{}", pipeline.name))
                .set("transaction.timeout.ms", "600000");
        }
        let producer: ThreadedProducer<Reports> =
            c.create_with_context(Reports::default()).context("Kafka settings")?;
        let sink = Self {
            producer,
            admin: client(kafka)?.create_with_context(Trouble::default()).context("Kafka settings")?,
            kafka: kafka.clone(),
            state_topic: format!("{}.{}", kafka.state_topic, pipeline.name),
            transactional,
            open: false,
            known_topics: HashSet::new(),
            max_message,
        };
        if transactional {
            let p = sink.producer.clone();
            let result = blocking(move || p.init_transactions(Duration::from_secs(60))).await?;
            sink.producer.context().trouble.explain(result, "starting Kafka transactions")?;
        }
        Ok(sink)
    }

    async fn create(&self, topic: &str, partitions: i32, options: &[(&str, &str)]) -> Result<()> {
        let mut new = NewTopic::new(topic, partitions, TopicReplication::Fixed(self.kafka.replication));
        for (key, value) in options {
            new = new.set(key, value);
        }
        let timeout = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));
        let results = self.admin.create_topics([&new], &timeout).await;
        for result in self.admin.inner().context().explain(results, "creating topics")? {
            match result {
                Ok(_) => tracing::info!(topic, "created the topic"),
                Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((
                    _,
                    e @ (RDKafkaErrorCode::TopicAuthorizationFailed
                    | RDKafkaErrorCode::ClusterAuthorizationFailed),
                )) => {
                    tracing::warn!(topic, error = %e, "no right to create topics; it must exist already");
                }
                Err((_, e)) => bail!("creating topic {topic}: {e}"),
            }
        }
        Ok(())
    }

    /// Creates a topic for rows if it is not there yet.
    pub async fn ensure_topic(&mut self, topic: &str) -> Result<()> {
        if !self.known_topics.contains(topic) {
            self.create(topic, self.kafka.partitions, &[("max.message.bytes", &self.max_message)]).await?;
            self.known_topics.insert(topic.to_owned());
        }
        Ok(())
    }

    /// The last saved progress. Each pipeline has its own topic with one partition: once older
    /// writers are locked out, no open transaction can hide the newest record.
    pub async fn load_state(&self) -> Result<Option<Vec<u8>>> {
        self.create(&self.state_topic, 1, &[("cleanup.policy", "compact")]).await?;
        let consumer: BaseConsumer<Reader> = client(&self.kafka)?
            .set("group.id", format!("walferry-read-{}", self.state_topic))
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .set("enable.partition.eof", "true")
            .set("fetch.wait.max.ms", "20")
            .create_with_context(Reader)?;
        let topic = self.state_topic.clone();
        blocking(move || {
            let mut from = TopicPartitionList::new();
            from.add_partition_offset(&topic, 0, Offset::Beginning)?;
            consumer.assign(&from)?;
            let deadline = Instant::now() + Duration::from_secs(60);
            let mut last = None;
            while Instant::now() < deadline {
                match consumer.poll(Duration::from_millis(500)) {
                    None => {}
                    Some(Err(KafkaError::PartitionEOF(_))) => return Ok(last),
                    // A topic that was just created can take a moment to appear.
                    Some(Err(KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition))) => {}
                    Some(Err(e)) => return Err(e.into()),
                    Some(Ok(m)) if m.key() == Some(STATE_KEY.as_bytes()) => {
                        last = m.payload().map(<[u8]>::to_vec);
                    }
                    Some(Ok(_)) => {}
                }
            }
            Err(anyhow!("timed out reading {topic}"))
        })
        .await?
        .context("reading the saved progress")
    }

    /// Hands one message to librdkafka, which sends it in the background. Waits if its memory is full.
    pub async fn send(&mut self, topic: &str, key: Option<&[u8]>, value: Option<&[u8]>) -> Result<()> {
        if self.transactional && !self.open {
            self.producer.begin_transaction().context("starting a Kafka transaction")?;
        }
        self.open = true;
        let mut record = BaseRecord::<[u8], [u8]>::to(topic);
        record.key = key;
        record.payload = value;
        loop {
            match self.producer.send(record) {
                Ok(()) => return Ok(()),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                    self.producer.context().check()?;
                    record = back;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge), back)) => bail!(
                    "a row for topic {topic} is {} bytes, more than message.max.bytes; raise it in [kafka.options] and on the topic",
                    back.payload.map_or(0, <[u8]>::len)
                ),
                Err((e, _)) => {
                    self.producer.context().check()?;
                    return Err(e).with_context(|| format!("sending to {topic}"));
                }
            }
        }
    }

    /// Forgets the saved progress.
    pub async fn clear_state(&mut self) -> Result<()> {
        let topic = self.state_topic.clone();
        self.send(&topic, Some(STATE_KEY.as_bytes()), None).await?;
        self.commit(None).await
    }

    /// Makes everything sent so far final. With `state`, the progress becomes final in the same step.
    pub async fn commit(&mut self, state: Option<&[u8]>) -> Result<()> {
        // Without transactions the rows must be safe before the progress says so.
        if !self.transactional && self.open {
            self.flush().await?;
        }
        if let Some(state) = state {
            let topic = self.state_topic.clone();
            self.send(&topic, Some(STATE_KEY.as_bytes()), Some(state)).await?;
        }
        if !self.open {
            return Ok(());
        }
        if self.transactional {
            let p = self.producer.clone();
            let result = blocking(move || {
                drain(&p, Duration::from_secs(120))?;
                let deadline = Instant::now() + Duration::from_secs(120);
                loop {
                    match p.commit_transaction(Duration::from_secs(30)) {
                        // The outcome is not known yet; asking again is safe and gives the same answer.
                        Err(KafkaError::Transaction(e)) if e.is_retriable() && Instant::now() < deadline => {}
                        other => return other,
                    }
                }
            })
            .await?;
            if let Err(e) = result {
                self.producer.context().check()?;
                return Err(e).context("committing to Kafka");
            }
        } else {
            self.flush().await?;
        }
        self.open = false;
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        let p = self.producer.clone();
        blocking(move || drain(&p, Duration::from_secs(120))).await?.context("waiting for Kafka")?;
        self.producer.context().check()
    }

    /// Gives up the messages that are not committed.
    pub async fn abort(&mut self) {
        if self.transactional && self.open {
            let p = self.producer.clone();
            if let Ok(Err(e)) = blocking(move || p.abort_transaction(Duration::from_secs(10))).await {
                tracing::debug!(error = %e, "could not abort; the next start does it");
            }
        }
        self.open = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_reach_the_producer() {
        let kafka: Kafka = toml::from_str(
            r#"brokers = "k:1"
            options = { "sasl.password" = "secret", "ssl.key.password" = "other", "linger.ms" = "9" }"#,
        )
        .unwrap();
        let c = with_defaults(client(&kafka).unwrap());
        assert_eq!(c.get("sasl.password"), Some("secret"));
        assert_eq!(c.get("ssl.key.password"), Some("other"));
        assert_eq!(c.get("linger.ms"), Some("9"), "the user's choice wins");
        assert_eq!(c.get("compression.type"), Some("zstd"));
    }
}

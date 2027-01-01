use std::num::NonZeroUsize;
use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::BaseRecord;
use rdkafka::{Message, Offset, TopicPartitionList};
use rivule_client::{KafkaOptions, KafkaProducer};
use rivule_config::{Masked, Properties, java_int};
use serde::Deserialize;
use tokio::task::{JoinHandle, block_in_place, spawn, yield_now};
use uuid::Uuid;

use super::{Error, PREFIX, Record, Store, jackson_text};

const SERIALIZER: &str = "org.apache.kafka.common.serialization.StringSerializer";
const DESERIALIZER: &str = "org.apache.kafka.common.serialization.StringDeserializer";
const PARTITION: i32 = 0;
const ANSWER: Duration = Duration::from_secs(60);
const FIVE_YEARS: i64 = 5 * 365 * 24 * 60 * 60 * 1000;
const MAX_RETENTION: &str = "9223372036854775807";
const POLL_RECORDS: usize = 500;

#[derive(Debug, Deserialize)]
struct Settings {
    topic: Box<str>,
    #[serde(rename = "bootstrap.servers")]
    servers: Box<str>,
    #[serde(rename = "recovery.poll.interval.ms", default = "default_poll")]
    poll: u64,
    #[serde(rename = "recovery.attempts", default = "default_attempts")]
    attempts: i32,
    #[serde(rename = "query.timeout.ms", default = "default_query")]
    query: u64,
    #[serde(rename = "create.timeout.ms", default = "default_create")]
    create: u64,
    #[serde(rename = "buffer.batch.size", default = "default_batch")]
    batch: NonZeroUsize,
}

const fn default_poll() -> u64 {
    100
}

const fn default_attempts() -> i32 {
    100
}

const fn default_query() -> u64 {
    3000
}

const fn default_create() -> u64 {
    30_000
}

const fn default_batch() -> NonZeroUsize {
    NonZeroUsize::new(1024).expect("positive")
}

pub struct Plan {
    settings: Settings,
    name: Box<str>,
    producer: Vec<(Box<str>, Box<str>)>,
    consumer: Vec<(Box<str>, Box<str>)>,
}

fn options(properties: &Properties, section: &str) -> Vec<(Box<str>, Box<str>)> {
    properties
        .pairs(&format!("{PREFIX}{section}"))
        .map(|(key, value)| (key.into(), value.into()))
        .collect()
}

impl Plan {
    pub fn new(properties: &Properties, name: Option<&str>) -> Result<Self, Error> {
        let name = name.map_or_else(|| Uuid::new_v4().to_string().into(), Into::into);
        Ok(Self {
            settings: properties.lenient(&format!("{PREFIX}kafka."), &[])?,
            name,
            producer: options(properties, "producer."),
            consumer: options(properties, "consumer."),
        })
    }
}

pub struct Kafka {
    settings: Settings,
    producer: KafkaProducer,
    consumer: ClientConfig,
    admin: ClientConfig,
    checking: Checking,
    buffered: Option<usize>,
    line: Vec<u8>,
    scratch: Vec<u8>,
}

fn config<'a>(
    defaults: &[(&'a str, &'a str)],
    own: &'a [(Box<str>, Box<str>)],
) -> impl Iterator<Item = (&'a str, &'a str)> {
    let kept = defaults.iter().filter(|(key, _)| !own.iter().any(|(set, _)| **set == **key));
    kept.copied().chain(own.iter().map(|(key, value)| (&**key, &**value)))
}

fn owned((key, value): (&str, &str)) -> (String, String) {
    (key.into(), value.into())
}

fn client(options: &KafkaOptions) -> ClientConfig {
    options.pairs().map(owned).collect()
}

impl Kafka {
    pub fn start(plan: Plan) -> Result<Self, Error> {
        let Plan { settings, name, producer, consumer } = plan;
        let servers = &*settings.servers;
        let produce = [
            ("bootstrap.servers", servers),
            ("client.id", &*name),
            ("max.in.flight.requests.per.connection", "1"),
            ("enable.idempotence", "false"),
            ("batch.size", "32768"),
            ("buffer.memory", "1048576"),
            ("key.serializer", SERIALIZER),
            ("value.serializer", SERIALIZER),
        ];
        let consume = [
            ("bootstrap.servers", servers),
            ("client.id", &*name),
            ("group.id", &*name),
            ("fetch.min.bytes", "1"),
            ("enable.auto.commit", "false"),
            ("session.timeout.ms", "10000"),
            ("auto.offset.reset", "earliest"),
            ("key.deserializer", DESERIALIZER),
            ("value.deserializer", DESERIALIZER),
        ];
        if tracing::enabled!(tracing::Level::INFO) {
            let consumed = Masked::new(|| config(&consume, &consumer))?;
            let produced = Masked::new(|| config(&produce, &producer))?;
            tracing::info!("KafkaSchemaHistory Consumer config: {consumed}");
            tracing::info!("KafkaSchemaHistory Producer config: {produced}");
        }
        let producing = KafkaOptions::from_java(config(&produce, &producer))?;
        let client_id = config(&produce, &producer).filter(|(key, _)| *key == "client.id").last();
        let check = format!("{}-topic-check", client_id.map_or(&*name, |(_, id)| id));
        let checking = config(&produce, &producer).chain([("client.id", &*check)]);
        let checking = Check {
            topic: settings.topic.as_ref().into(),
            query: Duration::from_millis(settings.query),
            admin: client(&KafkaOptions::from_java(checking)?),
        };
        let consumer = client(&KafkaOptions::from_java(config(&consume, &consumer))?);
        Ok(Self {
            settings,
            producer: KafkaProducer::new(producing.pairs(), None)?,
            consumer,
            admin: client(&producing),
            checking: Checking::Ready(checking),
            buffered: None,
            line: Vec::new(),
            scratch: Vec::new(),
        })
    }

    fn consumer<C: rdkafka::config::FromClientConfig>(&self) -> Result<C, Error> {
        Ok(self.consumer.create()?)
    }

    fn end(&self, consumer: &impl Consumer, previous: Option<i64>) -> Result<i64, Error> {
        let topic = &*self.settings.topic;
        let (_, end) = block_in_place(|| consumer.fetch_watermarks(topic, PARTITION, ANSWER))?;
        if previous.is_some_and(|previous| previous != end) {
            tracing::warn!(
                previous,
                end,
                "the end offset of the schema history topic changed; make sure that the same history topic isn't shared by several connectors"
            );
        }
        Ok(end)
    }

    async fn create(&self) -> Result<(), KafkaError> {
        let admin = self.admin.create::<AdminClient<DefaultClientContext>>()?;
        let topic = NewTopic::new(&self.settings.topic, 1, TopicReplication::Fixed(-1))
            .set("cleanup.policy", "delete")
            .set("retention.ms", MAX_RETENTION)
            .set("retention.bytes", "-1");
        let wait =
            AdminOptions::new().request_timeout(Some(Duration::from_millis(self.settings.create)));
        for created in admin.create_topics([&topic], &wait).await? {
            match created {
                Ok(_) => {
                    tracing::info!(topic = %self.settings.topic, "the schema history topic was created");
                }
                Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {
                    tracing::info!(topic = %self.settings.topic, "the schema history topic already exists");
                }
                Err((_, code)) => return Err(KafkaError::AdminOp(code)),
            }
        }
        Ok(())
    }
}

struct Check {
    topic: Box<str>,
    query: Duration,
    admin: ClientConfig,
}

enum Checking {
    Ready(Check),
    Running(JoinHandle<Option<(Check, bool)>>),
    Done,
}

enum Verdict {
    Correct,
    Wrong(String),
    Unknown(String),
}

impl Check {
    async fn run(self) -> Option<(Self, bool)> {
        let topic = &*self.topic;
        match self.verdict().await {
            Ok(Verdict::Correct) => {
                tracing::info!("Database schema history topic '{topic}' has correct settings");
                Some((self, false))
            }
            Ok(Verdict::Wrong(problem)) => {
                tracing::warn!("Database schema history topic '{topic}' {problem}");
                Some((self, true))
            }
            Ok(Verdict::Unknown(problem)) => {
                tracing::info!("{problem}");
                Some((self, true))
            }
            Err(error) => {
                tracing::info!(%error, "Attempted to validate database schema history topic but failed");
                Some((self, false))
            }
        }
    }

    async fn verdict(&self) -> Result<Verdict, Error> {
        let topic = &*self.topic;
        let admin = self.admin.create::<AdminClient<DefaultClientContext>>()?;
        let wait = AdminOptions::new().request_timeout(Some(self.query));
        let described = admin.describe_configs([&ResourceSpecifier::Topic(topic)], &wait).await?;
        let failed =
            || Error::Store(format!("the settings of topic '{topic}' cannot be read").into());
        let resource = match described.as_slice() {
            [Ok(resource)] => resource,
            [Err(code)] => return Err(Error::from(KafkaError::AdminOp(*code))),
            other => {
                return Ok(Verdict::Unknown(format!(
                    "Expected one topic '{topic}' to match the query but got {}",
                    other.len()
                )));
            }
        };
        let value = |name: &str| resource.get(name).map(|entry| entry.value.as_deref());
        let policy = value("cleanup.policy").ok_or_else(failed)?;
        if policy != Some("delete") {
            let policy = policy.unwrap_or("null");
            return Ok(Verdict::Wrong(format!(
                "option 'cleanup.policy' should be 'delete' but is '{policy}'"
            )));
        }
        let number = |name| {
            let text = value(name).ok_or_else(failed)?;
            text.map(|text| text.parse::<i64>().map_err(|_| failed())).transpose()
        };
        if let Some(bytes) = number("retention.bytes")?.filter(|&bytes| bytes != -1) {
            return Ok(Verdict::Wrong(format!(
                "option 'retention.bytes' should be '-1' but is '{bytes}'"
            )));
        }
        if let Some(ms) = number("retention.ms")?.filter(|&ms| ms != -1 && ms < FIVE_YEARS) {
            return Ok(Verdict::Wrong(format!(
                "option 'retention.ms' should be '-1' or greater than '{FIVE_YEARS}' (5 years) but is '{ms}'"
            )));
        }
        let metadata = block_in_place(|| admin.inner().fetch_metadata(Some(topic), ANSWER))?;
        let Some(described) = metadata.topics().first() else {
            return Ok(Verdict::Unknown(format!(
                "Expected one topic '{topic}' to match the query but got 0"
            )));
        };
        if let Some(code) = described.error() {
            return Err(Error::from(KafkaError::MetadataFetch(code.into())));
        }
        let partitions = described.partitions().len();
        if partitions != 1 {
            return Ok(Verdict::Wrong(format!("should have one partiton but has '{partitions}'")));
        }
        Ok(Verdict::Correct)
    }
}

impl Store for Kafka {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.line.clear();
        record.pretty(&mut self.line, &mut self.scratch);
        let sent = BaseRecord::<[u8], [u8]>::to(&self.settings.topic)
            .partition(PARTITION)
            .payload(&self.line);
        self.producer.send(sent).await?;
        match &mut self.buffered {
            Some(pending) if *pending + 1 < self.settings.batch.get() => *pending += 1,
            Some(pending) => {
                *pending = 0;
                self.producer.flush().await?;
            }
            None => self.producer.flush().await?,
        }
        Ok(())
    }

    async fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let topic = &*self.settings.topic;
        let consumer = self.consumer::<BaseConsumer>()?;
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(topic, PARTITION, Offset::Beginning)
            .map_err(Error::from)?;
        consumer.assign(&assignment).map_err(Error::from)?;
        let poll = Duration::from_millis(self.settings.poll);
        let most = self.consumer.get("max.poll.records").and_then(java_int).unwrap_or(POLL_RECORDS);
        let (mut last, mut attempts) = (-1, 0);
        let mut end = self.end(&consumer, None)?;
        loop {
            if attempts > self.settings.attempts {
                return Err(Error::Store(
                    "The database schema history couldn't be recovered. Consider to increase the value for schema.history.internal.kafka.recovery.poll.interval.ms".into(),
                )
                .into());
            }
            let mut processed = 0;
            let mut wait = poll;
            for _ in 0..most {
                let message = match block_in_place(|| consumer.poll(wait)) {
                    None => break,
                    Some(Err(fatal @ KafkaError::MessageConsumptionFatal(_))) => {
                        return Err(Error::from(fatal).into());
                    }
                    Some(Err(error)) => {
                        tracing::warn!(%error, "the schema history topic could not be read, trying again");
                        break;
                    }
                    Some(Ok(message)) => message,
                };
                wait = Duration::ZERO;
                let offset = message.offset();
                if offset <= last {
                    continue;
                }
                let text = message.payload().map(String::from_utf8_lossy);
                let text = text.as_deref().map(|text| jackson_text(text.as_bytes()));
                match text.as_deref().map(Record::parse) {
                    Some(Err(error)) => {
                        tracing::error!(%error, topic, offset, "Error while deserializing history record");
                        continue;
                    }
                    None => tracing::warn!(topic, offset, "skipping a null schema history record"),
                    Some(Ok(record)) if record.is_valid() => each(record)?,
                    Some(Ok(_)) => {
                        tracing::warn!(topic, offset, "skipping an invalid schema history record");
                    }
                }
                last = offset;
                processed += 1;
            }
            yield_now().await;
            if processed == 0 {
                attempts += 1;
                end = self.end(&consumer, Some(end))?;
            } else {
                attempts = 0;
            }
            if last >= end - 1 {
                break;
            }
        }
        self.end(&consumer, Some(end))?;
        Ok(())
    }

    async fn exists(&mut self) -> Result<bool, Error> {
        if !self.storage_exists().await? {
            return Ok(false);
        }
        self.check_settings().await;
        let consumer = self.consumer::<BaseConsumer>()?;
        let topic = &*self.settings.topic;
        let (start, end) = block_in_place(|| consumer.fetch_watermarks(topic, PARTITION, ANSWER))?;
        Ok(end > start)
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        let consumer = self.consumer::<BaseConsumer>()?;
        let metadata = block_in_place(|| consumer.fetch_metadata(None, ANSWER))?;
        yield_now().await;
        Ok(metadata.topics().iter().any(|topic| topic.name() == &*self.settings.topic))
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        self.create().await.map_err(|error| {
            Error::Store(format!("Creation of database schema history topic failed, please create the topic manually: {error}").into())
        })
    }

    async fn stop(self) -> Result<(), Error> {
        Ok(self.producer.flush().await?)
    }

    async fn start_buffering(&mut self) {
        tracing::info!(batch = self.settings.batch, "starting buffered writes for schema history");
        self.buffered = Some(0);
    }

    async fn stop_buffering(&mut self) -> Result<(), Error> {
        tracing::info!(
            pending = self.buffered.unwrap_or_default(),
            "stopping buffered writes for schema history"
        );
        self.buffered = None;
        Ok(self.producer.flush().await?)
    }

    async fn check_settings(&mut self) {
        self.checking = match std::mem::replace(&mut self.checking, Checking::Done) {
            Checking::Ready(check) => Checking::Running(spawn(check.run())),
            Checking::Running(earlier) if earlier.is_finished() => match finished(earlier).await {
                Some((check, true)) => Checking::Running(spawn(check.run())),
                _ => Checking::Done,
            },
            Checking::Running(earlier) => Checking::Running(spawn(async move {
                let (check, _) = finished(earlier).await?;
                check.run().await
            })),
            Checking::Done => Checking::Done,
        };
    }
}

async fn finished(earlier: JoinHandle<Option<(Check, bool)>>) -> Option<(Check, bool)> {
    earlier.await.unwrap_or_else(|error| {
        tracing::warn!(%error, "the schema history topic check failed");
        None
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::{BaseProducer, Producer};

    use super::{BaseRecord, Checking, ClientConfig, Duration, Kafka, Plan, Properties, Store};

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unreadable_record_is_not_passed_over_like_java() -> Result<(), Box<dyn StdError>> {
        let cluster = MockCluster::new(1)?;
        let servers = cluster.bootstrap_servers();
        let good = r#"{"source":{},"position":{"p":1},"ddl":"x"}"#;
        for (topic, values) in [("broken", ["{", good, "{"]), ("mended", [good, "{", good])] {
            cluster.create_topic(topic, 1, 1)?;
            let producer =
                ClientConfig::new().set("bootstrap.servers", &servers).create::<BaseProducer>()?;
            for value in values {
                producer
                    .send(BaseRecord::<(), str>::to(topic).payload(value))
                    .map_err(|(error, _)| error)?;
            }
            producer.flush(Duration::from_secs(10))?;
            let text = format!(
                "debezium.source.schema.history.internal.kafka.topic={topic}\n\
                 debezium.source.schema.history.internal.kafka.bootstrap.servers={servers}\n\
                 debezium.source.schema.history.internal.kafka.recovery.attempts=3\n\
                 debezium.source.schema.history.internal.kafka.recovery.poll.interval.ms=200\n"
            );
            let mut store = Kafka::start(Plan::new(&Properties::parse(&text)?, Some("n"))?)?;
            let mut seen = 0;
            let recovered = store
                .recover(&mut |_| {
                    seen += 1;
                    Ok::<_, super::Error>(())
                })
                .await;
            assert_eq!((topic, recovered.is_ok()), (topic, topic == "mended"));
            assert_eq!(seen, if topic == "mended" { 2 } else { 1 });
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn attempts_are_counted_per_poll_like_java() -> Result<(), Box<dyn StdError>> {
        let cluster = MockCluster::new(1)?;
        let servers = cluster.bootstrap_servers();
        let good = r#"{"source":{},"position":{"p":1},"ddl":"x"}"#;
        cluster.create_topic("polled", 1, 1)?;
        let producer =
            ClientConfig::new().set("bootstrap.servers", &servers).create::<BaseProducer>()?;
        for value in ["{", "{", good] {
            producer
                .send(BaseRecord::<(), str>::to("polled").payload(value))
                .map_err(|(error, _)| error)?;
        }
        producer.flush(Duration::from_secs(10))?;
        for (records, recovered) in [
            ("", true),
            ("debezium.source.schema.history.internal.consumer.max.poll.records=1\n", false),
        ] {
            let text = format!(
                "debezium.source.schema.history.internal.kafka.topic=polled\n\
                 debezium.source.schema.history.internal.kafka.bootstrap.servers={servers}\n\
                 debezium.source.schema.history.internal.kafka.recovery.attempts=0\n\
                 debezium.source.schema.history.internal.kafka.recovery.poll.interval.ms=3000\n\
                 {records}"
            );
            let mut store = Kafka::start(Plan::new(&Properties::parse(&text)?, Some("n"))?)?;
            let mut seen = 0;
            let result = store
                .recover(&mut |_| {
                    seen += 1;
                    Ok::<_, super::Error>(())
                })
                .await;
            assert_eq!(
                (records, result.is_ok(), seen),
                (records, recovered, usize::from(recovered))
            );
        }
        Ok(())
    }

    #[test]
    fn java_only_client_options_are_translated_for_librdkafka() -> Result<(), Box<dyn StdError>> {
        let prefix = "debezium.source.schema.history.internal.";
        let jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";";
        let text = format!(
            "{prefix}kafka.topic=t\n{prefix}kafka.bootstrap.servers=localhost:1\n\
             {prefix}producer.security.protocol=SASL_PLAINTEXT\n{prefix}producer.sasl.mechanism=PLAIN\n\
             {prefix}producer.sasl.jaas.config={jaas}\n{prefix}producer.buffer.memory=2048\n\
             {prefix}producer.max.block.ms=1\n{prefix}consumer.max.poll.records=5\n\
             {prefix}consumer.security.protocol=SASL_PLAINTEXT\n{prefix}consumer.sasl.jaas.config={jaas}\n"
        );
        let store = Kafka::start(Plan::new(&Properties::parse(&text)?, Some("n"))?)?;
        assert_eq!(store.consumer.get("sasl.username"), Some("u"));
        assert_eq!(store.consumer.get("key.deserializer"), None);
        assert_eq!(store.admin.get("queue.buffering.max.kbytes"), Some("2"));
        let Checking::Ready(check) = &store.checking else {
            return Err("the topic check should wait for exists".into());
        };
        assert_eq!(check.admin.get("client.id"), Some("n-topic-check"));
        assert_eq!(check.admin.get("sasl.password"), Some("p"));
        Ok(())
    }
}

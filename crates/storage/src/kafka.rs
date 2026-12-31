use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::metadata::MetadataPartition;
use rdkafka::producer::BaseRecord;
use rdkafka::{Message, Offset, TopicPartitionList};
use rivule_client::{KafkaOptions, KafkaProducer, is_java_client_key};
use rivule_config::{Properties, java_trim};
use serde::Deserialize;

use super::Error;

fn owned((key, value): (&str, &str)) -> (String, String) {
    (key.into(), value.into())
}

const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Deserialize)]
pub struct Settings {
    topic: Option<String>,
    partitions: Option<i32>,
    #[serde(rename = "replication.factor")]
    replication: Option<i16>,
}

const OFFSETS: &str = "debezium-serveroffsets";
const SHARED_ADMIN: &str = "debezium-servershared-admin";
const MANDATORY: [&str; 4] = [
    "bootstrap.servers",
    "offset.storage.topic",
    "offset.storage.partitions",
    "offset.storage.replication.factor",
];
const PRODUCED: [(&str, &str); 4] = [
    ("acks", "all"),
    ("max.in.flight.requests.per.connection", "1"),
    ("delivery.timeout.ms", "2147483647"),
    ("enable.idempotence", "false"),
];
const CONSUMED: [(&str, &str); 2] =
    [("auto.offset.reset", "earliest"), ("enable.auto.commit", "false")];

pub struct Kafka {
    producer: KafkaProducer,
    consumer: BaseConsumer,
    topic: Box<str>,
}

fn missing(key: &str) -> Error {
    Error::Claim(
        format!(
            "Cannot initialize Kafka offset storage, mandatory configuration option '{key}' is missing"
        )
        .into(),
    )
}

fn client<'a>(
    originals: impl Iterator<Item = (&'a str, &'a str)>,
    id: &'a str,
    forced: &[(&'a str, &'a str)],
) -> Result<KafkaOptions, Error> {
    let forced = forced.iter().copied().chain([("client.id", id)]);
    Ok(KafkaOptions::from_java(originals.chain(forced))?)
}

fn consuming<'a>(
    originals: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<ClientConfig, Error> {
    let consumer = client(originals, OFFSETS, &CONSUMED)?;
    let group = consumer.get("group.id").is_none().then(|| owned(("group.id", "rivule-offsets")));
    Ok(group.into_iter().chain(consumer.pairs().map(owned)).collect())
}

impl Kafka {
    pub async fn open(properties: &Properties, settings: Settings) -> Result<Self, Error> {
        let worker = || properties.pairs("debezium.source.");
        if let Some(key) = MANDATORY.into_iter().find(|key| worker().all(|(name, _)| name != *key))
        {
            return Err(missing(key));
        }
        let Settings { topic, partitions, replication } = settings;
        let topic = topic
            .filter(|topic| !java_trim(topic).is_empty())
            .ok_or_else(|| Error::Claim("Offset storage topic must be specified".into()))?;
        let partitions = partitions.ok_or_else(|| missing("offset.storage.partitions"))?;
        let replication =
            replication.ok_or_else(|| missing("offset.storage.replication.factor"))?;
        let unused = worker().map(|(key, _)| key).filter(|key| !is_java_client_key(key));
        let unused = unused.collect::<Vec<_>>();
        if !unused.is_empty() {
            let unused = unused.join(", ");
            tracing::info!("These configurations '[{unused}]' were supplied but are not used yet.");
        }
        let originals = || {
            worker().filter(|(key, _)| *key != "heartbeat.interval.ms" && is_java_client_key(key))
        };
        let admin = client(originals(), SHARED_ADMIN, &[])?;
        let admin = admin.pairs().map(owned).collect::<ClientConfig>();
        let created = admin.create::<AdminClient<DefaultClientContext>>()?;
        let replication = TopicReplication::Fixed(replication.into());
        let compacted =
            NewTopic::new(&topic, partitions, replication).set("cleanup.policy", "compact");
        for created in created.create_topics(&[compacted], &AdminOptions::new()).await? {
            match created {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((_, code)) => return Err(KafkaError::AdminOp(code).into()),
            }
        }
        let producing = client(originals(), OFFSETS, &PRODUCED)?;
        let producer = KafkaProducer::new(producing.pairs(), Some(TIMEOUT))?;
        let consumer = consuming(originals())?.create()?;
        Ok(Self { producer, consumer, topic: topic.into() })
    }

    pub fn load(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let metadata = self.consumer.fetch_metadata(Some(&self.topic), TIMEOUT)?;
        let partitions =
            metadata.topics().iter().flat_map(rdkafka::metadata::MetadataTopic::partitions);
        let mut latest: Option<(i64, Option<Vec<u8>>)> = None;
        for partition in partitions.map(MetadataPartition::id) {
            let (start, end) = self.consumer.fetch_watermarks(&self.topic, partition, TIMEOUT)?;
            let mut assignment = TopicPartitionList::new();
            assignment.add_partition_offset(&self.topic, partition, Offset::Beginning)?;
            self.consumer.assign(&assignment)?;
            let mut next = start;
            while next < end {
                let timed_out = KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut);
                let message = self.consumer.poll(TIMEOUT).ok_or(timed_out)??;
                let time = message.timestamp().to_millis().unwrap_or_default();
                let newest = latest.as_ref().is_none_or(|(seen, _)| time >= *seen);
                if message.key() == Some(key.as_bytes()) && newest {
                    latest = Some((time, message.payload().map(Into::into)));
                }
                next = message.offset() + 1;
            }
        }
        Ok(latest.and_then(|(_, value)| value))
    }

    pub async fn save(&self, key: &str, value: &str) -> Result<(), Error> {
        let record = BaseRecord::to(&self.topic).key(key.as_bytes()).payload(value.as_bytes());
        self.producer.send(record).await?;
        Ok(self.producer.flush().await?)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_config::Properties;

    use super::{Kafka, OFFSETS, consuming};

    const WORKER: &str = "debezium.source.bootstrap.servers=localhost:1\n\
        debezium.source.offset.storage.topic=offsets\n\
        debezium.source.offset.storage.partitions=1\n\
        debezium.source.offset.storage.replication.factor=1\n";

    async fn opened(text: &str) -> Result<String, Box<dyn StdError>> {
        let properties = Properties::parse(text)?;
        let settings = properties.lenient("debezium.source.offset.storage.", &[])?;
        let failed = Kafka::open(&properties, settings).await.err();
        Ok(failed.map(|error| error.to_string()).unwrap_or_default())
    }

    #[tokio::test]
    async fn the_offset_topic_settings_are_mandatory_in_javas_order()
    -> Result<(), Box<dyn StdError>> {
        for key in [
            "bootstrap.servers",
            "offset.storage.topic",
            "offset.storage.partitions",
            "offset.storage.replication.factor",
        ] {
            let left = WORKER.lines().filter(|line| !line.contains(&format!(".{key}=")));
            assert_eq!(
                opened(&left.collect::<Vec<_>>().join("\n")).await?,
                format!(
                    "Cannot initialize Kafka offset storage, mandatory configuration option '{key}' is missing"
                )
            );
        }
        let blank = WORKER.replace("topic=offsets", "topic= ");
        assert_eq!(opened(&blank).await?, "Offset storage topic must be specified");
        Ok(())
    }

    #[test]
    fn the_consumer_reads_from_the_start_without_committing() -> Result<(), Box<dyn StdError>> {
        let java = [
            ("bootstrap.servers", "b:9092"),
            ("client.id", "mine"),
            ("enable.auto.commit", "true"),
            ("auto.offset.reset", "latest"),
        ];
        let consumer = consuming(java.into_iter())?;
        assert_eq!(consumer.get("client.id"), Some(OFFSETS));
        assert_eq!(consumer.get("enable.auto.commit"), Some("false"));
        assert_eq!(consumer.get("auto.offset.reset"), Some("earliest"));
        assert_eq!(consumer.get("group.id"), Some("rivule-offsets"));
        let consumer = consuming([("group.id", "g")].into_iter())?;
        assert_eq!(consumer.get("group.id"), Some("g"));
        Ok(())
    }
}

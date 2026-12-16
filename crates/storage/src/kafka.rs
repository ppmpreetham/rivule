use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::metadata::MetadataPartition;
use rdkafka::producer::BaseRecord;
use rdkafka::{Message, Offset, TopicPartitionList};
use rivule_client::KafkaProducer;
use serde::Deserialize;

use super::Error;

const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    topic: String,
    #[serde(default = "one")]
    partitions: i32,
    #[serde(rename = "replication.factor", default = "one")]
    replication: i32,
}

const fn one() -> i32 {
    1
}

pub struct Kafka {
    producer: KafkaProducer,
    consumer: BaseConsumer,
    topic: Box<str>,
}

impl Kafka {
    pub async fn open(servers: &str, settings: Settings) -> Result<Self, Error> {
        let Settings { topic, partitions, replication } = settings;
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", servers).set("acks", "all");
        let admin = config.create::<AdminClient<DefaultClientContext>>()?;
        let compacted = NewTopic::new(&topic, partitions, TopicReplication::Fixed(replication))
            .set("cleanup.policy", "compact");
        for created in admin.create_topics(&[compacted], &AdminOptions::new()).await? {
            match created {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((_, code)) => return Err(KafkaError::AdminOp(code).into()),
            }
        }
        let options = [("bootstrap.servers", servers)];
        let producer = KafkaProducer::new(options, Some(TIMEOUT))?;
        config.set("group.id", "rivule-offsets").set("enable.auto.commit", "false");
        Ok(Self { producer, consumer: config.create()?, topic: topic.into() })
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

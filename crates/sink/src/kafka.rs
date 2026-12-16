use std::time::Duration;

use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::BaseRecord;
use rivule_client::KafkaProducer;
use rivule_config::Properties;
use serde::Deserialize;

use super::batch::{Batch, Message};
use super::error::Error;

const PREFIX: &str = "debezium.sink.kafka.";
const PRODUCER: &str = "producer.";
const JAVA_ONLY: [&str; 2] = ["key.serializer", "value.serializer"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "wait.message.delivery.timeout.ms", default)]
    wait: u64,
}

pub struct Kafka(KafkaProducer);

impl Kafka {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let Settings { wait } = properties.section_without(PREFIX, &[PRODUCER])?;
        let options = properties
            .pairs("debezium.sink.kafka.producer.")
            .filter(|(key, _)| !JAVA_ONLY.contains(key));
        let wait = Some(wait).filter(|&wait| wait > 0).map(Duration::from_millis);
        Ok(Self(KafkaProducer::new(options, wait)?))
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        for message in batch.messages() {
            self.0.send(record(&message)).await?;
        }
        Ok(self.0.flush().await?)
    }
}

fn record<'b>(message: &Message<'b>) -> BaseRecord<'b, [u8], [u8]> {
    let headers = message.headers().fold(OwnedHeaders::new(), |headers, (key, value)| {
        headers.insert(Header { key, value: Some(value) })
    });
    let record = BaseRecord::to(message.topic).headers(headers);
    BaseRecord { partition: message.partition, key: message.key, payload: message.value, ..record }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;
    use std::iter::repeat_with;

    use rdkafka::Message as _;
    use rdkafka::config::ClientConfig;
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::message::Headers;
    use rdkafka::mocking::MockCluster;

    use super::{Batch, Duration, Kafka, Properties};

    fn put(text: &'static str) -> impl FnOnce(&mut Vec<u8>) -> Result<(), Infallible> {
        |out| {
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn values_headers_and_tombstones_are_delivered() -> Result<(), Box<dyn StdError>> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("t", 3, 1)?;
        let servers = cluster.bootstrap_servers();
        let text = format!(
            "debezium.sink.kafka.producer.bootstrap.servers={servers}\n\
             debezium.sink.kafka.producer.value.serializer=ignored\n"
        );
        let sink = Kafka::new(&Properties::parse(&text)?)?;
        let mut batch = Batch::default();
        let mut draft = batch.draft("t");
        draft.key(put("k"))?;
        draft.value(put("v"))?;
        draft.header("h", put("1"))?;
        draft.finish();
        let mut draft = batch.draft("t");
        draft.key(put("k"))?;
        draft.partition(Some(2));
        draft.finish();
        batch.seal();
        sink.write(&batch).await?;

        let consumer = ClientConfig::new()
            .set("bootstrap.servers", servers)
            .set("group.id", "g")
            .set("auto.offset.reset", "earliest")
            .create::<BaseConsumer>()?;
        consumer.subscribe(&["t"])?;
        let mut received = repeat_with(|| consumer.poll(Duration::from_secs(1))).take(30).flatten();
        let messages = [received.next(), received.next()].into_iter().flatten();
        let mut messages = messages.collect::<Result<Vec<_>, _>>()?;
        messages.sort_by_key(|message| message.payload().is_none());
        let [first, second] = &messages[..] else { return Err("not two messages".into()) };
        assert_eq!((first.key(), first.payload()), (Some(&b"k"[..]), Some(&b"v"[..])));
        let header = first.headers().ok_or("no headers")?.get(0);
        assert_eq!((header.key, header.value), ("h", Some(&b"1"[..])));
        assert_eq!((second.key(), second.payload()), (Some(&b"k"[..]), None));
        assert_eq!(second.partition(), 2);
        Ok(())
    }
}

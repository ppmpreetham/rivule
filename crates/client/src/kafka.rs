mod jaas;
mod options;

use std::sync::Mutex;
use std::time::Duration;

use rdkafka::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext};
use tokio::task::{block_in_place, yield_now};
use tokio::time::Instant;

pub use options::{KafkaOptions, is_java_client_key};

const DEFAULTS: [(&str, &str); 2] =
    [("enable.idempotence", "true"), ("partitioner", "murmur2_random")];
const POLL: Duration = Duration::from_millis(50);

#[derive(Default)]
struct Deliveries(Mutex<Option<KafkaError>>);

impl ClientContext for Deliveries {}

impl ProducerContext for Deliveries {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, (): ()) {
        if let (Err((error, _)), Ok(mut first)) = (result, self.0.lock()) {
            let code = error.rdkafka_error_code().unwrap_or(RDKafkaErrorCode::Fail);
            first.get_or_insert(KafkaError::MessageProduction(code));
        }
    }
}

pub struct KafkaProducer {
    producer: BaseProducer<Deliveries>,
    wait: Option<Duration>,
}

impl KafkaProducer {
    pub fn new<'a>(
        options: impl IntoIterator<Item = (&'a str, &'a str)>,
        wait: Option<Duration>,
    ) -> KafkaResult<Self> {
        let config = DEFAULTS
            .into_iter()
            .chain(options)
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect::<ClientConfig>();
        Ok(Self { producer: config.create_with_context(Deliveries::default())?, wait })
    }

    pub async fn send(&self, mut record: BaseRecord<'_, [u8], [u8]>) -> KafkaResult<()> {
        while let Err((error, rejected)) = self.producer.send(record) {
            if error.rdkafka_error_code() != Some(RDKafkaErrorCode::QueueFull) {
                return Err(error);
            }
            self.poll().await;
            record = rejected;
        }
        Ok(())
    }

    pub async fn flush(&self) -> KafkaResult<()> {
        let start = Instant::now();
        while self.producer.in_flight_count() > 0 {
            if self.wait.is_some_and(|wait| start.elapsed() > wait) {
                return Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut));
            }
            self.poll().await;
        }
        let failed = self.producer.context().0.lock().ok().and_then(|mut first| first.take());
        failed.map_or(Ok(()), Err)
    }

    async fn poll(&self) {
        block_in_place(|| self.producer.poll(POLL));
        yield_now().await;
    }
}

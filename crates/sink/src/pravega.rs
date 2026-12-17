use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Duration;

use pravega_client::client_factory::ClientFactoryAsync;
use pravega_client::event::{EventWriter, transactional_writer::TransactionalEventWriter};
use pravega_client_config::ClientConfigBuilder;
use pravega_client_shared::{PravegaNodeUri, Scope, ScopedStream, Stream, Timestamp, WriterId};
use rivule_config::{Properties, flag};
use serde::Deserialize;
use tokio::runtime::Handle;
use uuid::Uuid;

use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::within;

const PREFIX: &str = "debezium.sink.pravega.";
const LARGEST: usize = 8 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "controller.uri", default = "default_uri")]
    uri: String,
    scope: String,
    #[serde(default, deserialize_with = "flag")]
    transaction: bool,
}

fn default_uri() -> String {
    "tcp://localhost:9090".into()
}

enum Writer {
    Events(Box<EventWriter>),
    Transactions(Box<TransactionalEventWriter>),
}

pub struct Pravega {
    factory: ClientFactoryAsync,
    settings: Settings,
    writers: HashMap<Box<str>, Writer>,
}

impl Pravega {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section::<Settings>(PREFIX)?;
        let config = ClientConfigBuilder::default()
            .controller_uri(PravegaNodeUri::from(settings.uri.as_str()))
            .build()
            .map_err(Error::pravega)?;
        let factory = ClientFactoryAsync::new(config, Handle::current());
        Ok(Self { factory, settings, writers: HashMap::new() })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        within(TIMEOUT, self.publish(batch)).await
    }

    async fn publish(&mut self, batch: &Batch) -> Result<(), Error> {
        let messages = batch.sorted(|topic| topic);
        for messages in messages.chunk_by(|left, right| left.topic == right.topic) {
            let writer = match self.writers.entry(messages[0].topic.into()) {
                Entry::Occupied(writer) => writer.into_mut(),
                Entry::Vacant(place) => {
                    let stream = ScopedStream {
                        scope: Scope::from(self.settings.scope.as_str().to_owned()),
                        stream: Stream::from(messages[0].topic.to_owned()),
                    };
                    place.insert(if self.settings.transaction {
                        let id = WriterId(Uuid::now_v7().as_u128());
                        let writer = self.factory.create_transactional_event_writer(stream, id);
                        Writer::Transactions(Box::pin(writer).await.into())
                    } else {
                        Writer::Events(self.factory.create_event_writer(stream).into())
                    })
                }
            };
            Box::pin(writer.send(messages)).await?;
        }
        Ok(())
    }
}

impl Writer {
    async fn send(&mut self, messages: &[Message<'_>]) -> Result<(), Error> {
        let events = messages.iter().filter_map(|message| Some((message, message.value?)));
        match self {
            Self::Events(writer) => {
                let mut receipts = Vec::with_capacity(messages.len());
                for (message, value) in events {
                    if value.len() > LARGEST {
                        return Err(Error::TooLarge(value.len()));
                    }
                    receipts.push(match message.key_text()? {
                        Some(key) => {
                            writer.write_event_by_routing_key(key.into(), value.into()).await
                        }
                        None => writer.write_event(value.into()).await,
                    });
                }
                writer.flush().await.map_err(Error::pravega)?;
                for receipt in receipts {
                    receipt.await.map_err(Error::pravega)?.map_err(Error::pravega)?;
                }
                Ok(())
            }
            Self::Transactions(writer) => {
                let mut transaction = writer.begin().await.map_err(Error::pravega)?;
                for (message, value) in events {
                    let key = message.key_text()?.map(Into::into);
                    transaction.write_event(key, value.into()).await.map_err(Error::pravega)?;
                }
                transaction.commit(Timestamp(0)).await.map_err(Error::pravega)
            }
        }
    }
}

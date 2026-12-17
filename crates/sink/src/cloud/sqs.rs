use std::time::Duration;

use rivule_config::Properties;
use serde::{Deserialize, Serialize};

use super::{Aws, AwsSettings, FIFO};
use crate::batch::Batch;
use crate::error::Error;
use crate::retry::Retry;

const PREFIX: &str = "debezium.sink.sqs.";
const RETRY: Retry = Retry::constant(5, Duration::from_secs(1));

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "queue.url")]
    queue: String,
    #[serde(rename = "fifo.message.group.id", default = "default_group")]
    group: String,
}

fn default_group() -> String {
    "cdc-group".into()
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Request<'a> {
    queue_url: &'a str,
    message_body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_group_id: Option<&'a str>,
}

pub struct Sqs {
    aws: Aws,
    url: String,
    settings: Settings,
    body: Vec<u8>,
}

impl Sqs {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without(PREFIX, &AwsSettings::KEYS)?;
        let (aws, url) = Aws::new(properties, PREFIX, "sqs")?;
        Ok(Self { aws, url, settings, body: Vec::new() })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { aws, url, settings: Settings { queue, group }, body } = self;
        for message in batch.messages() {
            let request = Request {
                queue_url: queue,
                message_body: message.value_text()?,
                message_group_id: queue.ends_with(FIFO).then_some(group),
            };
            let send = async || {
                body.clear();
                serde_json::to_writer(&mut *body, &request)?;
                aws.call(url, "application/x-amz-json-1.0", "AmazonSQS.SendMessage", body).await
            };
            RETRY.run(send, Error::is_remote).await?;
        }
        Ok(())
    }
}

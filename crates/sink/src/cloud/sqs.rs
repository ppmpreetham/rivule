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
            RETRY.run(send, Error::is_client).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use rivule_config::Properties;

    use super::{Error, PREFIX, Sqs};
    use crate::batch::Batch;
    use crate::cloud::mock::Server;

    async fn send(server: &Server) -> Result<Result<(), Error>, Box<dyn StdError>> {
        let text = format!(
            "{PREFIX}region=eu-west-1\n{PREFIX}endpoint={0}\n{PREFIX}queue.url={0}q",
            server.url
        );
        let mut sink = Sqs::new(&Properties::parse(&text)?)?;
        sink.aws.signer = None;
        let mut batch = Batch::default();
        let mut draft = batch.draft("t");
        draft.value(|out| {
            out.extend_from_slice(b"{}");
            Ok::<_, Infallible>(())
        })?;
        draft.finish();
        batch.seal();
        Ok(sink.write(&batch).await)
    }

    #[tokio::test]
    async fn service_errors_stop_at_once() -> Result<(), Box<dyn StdError>> {
        const MISSING: &str = r#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist"}"#;
        let server = Server::start(&[(400, MISSING), (200, "{}")]).await?;
        let failed = send(&server).await?;
        assert!(matches!(failed, Err(Error::Refused(status, _)) if status == 400));
        assert_eq!(server.calls(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn lost_exchanges_are_tried_again_by_the_sink() -> Result<(), Box<dyn StdError>> {
        let server = Server::start(&[(0, ""), (0, ""), (0, ""), (0, ""), (200, "{}")]).await?;
        send(&server).await??;
        assert_eq!(server.calls(), 5);
        Ok(())
    }
}

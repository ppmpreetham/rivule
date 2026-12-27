use std::num::NonZeroUsize;
use std::time::Duration;

use rivule_config::Properties;
use serde::{Deserialize, Serialize};

use super::{Aws, AwsSettings, Encoded};
use crate::batch::{Batch, Message};
use crate::error::Error;
use crate::retry::Retry;

const PREFIX: &str = "debezium.sink.kinesis.";
const MOST: usize = 500;
const PAUSE: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "batch.size", default = "default::batch")]
    batch: NonZeroUsize,
    #[serde(rename = "default.retries", default = "default::retries")]
    retries: u32,
    #[serde(rename = "null.key", default = "default::null")]
    null_key: String,
}

mod default {
    use std::num::NonZeroUsize;

    pub const fn batch() -> NonZeroUsize {
        const { NonZeroUsize::new(super::MOST).expect("not zero") }
    }

    pub const fn retries() -> u32 {
        5
    }

    pub fn null() -> String {
        "default".into()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Request<'a, R> {
    stream_name: &'a str,
    records: R,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Record<'a> {
    data: Encoded<'a>,
    partition_key: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Answer {
    records: Vec<Outcome>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Outcome {
    error_code: Option<String>,
}

pub struct Kinesis {
    aws: Aws,
    url: String,
    settings: Settings,
    body: Vec<u8>,
}

impl Kinesis {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without::<Settings>(PREFIX, &AwsSettings::KEYS)?;
        if settings.batch.get() > MOST {
            return Err(Error::BatchSize(MOST));
        }
        let (aws, url) = Aws::new(properties, PREFIX, "kinesis")?;
        Ok(Self { aws, url, settings, body: Vec::new() })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let retry = Retry::constant(self.settings.retries, PAUSE);
        let messages = batch.sorted(|topic| topic);
        let mut pending = Vec::with_capacity(self.settings.batch.get().min(messages.len()));
        for messages in messages.chunk_by(|left, right| left.topic == right.topic) {
            for messages in messages.chunks(self.settings.batch.get()) {
                pending.extend_from_slice(messages);
                retry.run(async || self.put(&mut pending).await, Error::is_service).await?;
            }
        }
        Ok(())
    }

    async fn put(&mut self, pending: &mut Vec<Message<'_>>) -> Result<(), Error> {
        let null = self.settings.null_key.as_str();
        let records = pending.iter().map(|message| {
            let data = Encoded(message.value.unwrap_or_default());
            Ok(Record { data, partition_key: message.key_text()?.unwrap_or(null) })
        });
        let records = records.collect::<Result<Vec<_>, Error>>()?;
        self.body.clear();
        serde_json::to_writer(&mut self.body, &Request { stream_name: pending[0].topic, records })?;
        let (kind, target) = ("application/x-amz-json-1.1", "Kinesis_20131202.PutRecords");
        let answer = self.aws.call(&self.url, kind, target, &mut self.body).await?;
        let mut outcomes = serde_json::from_slice::<Answer>(&answer)?.records.into_iter();
        pending.retain(|_| outcomes.next().is_none_or(|outcome| outcome.error_code.is_some()));
        Error::rejected(pending.len())
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use rivule_config::Properties;

    use super::{Error, Kinesis, PREFIX};
    use crate::batch::Batch;
    use crate::cloud::mock::Server;

    const STORED: &str =
        r#"{"FailedRecordCount":0,"Records":[{"SequenceNumber":"1","ShardId":"s"}]}"#;
    const MISSING: &str = r#"{"__type":"ResourceNotFoundException","message":"no stream"}"#;

    async fn put(server: &Server) -> Result<Result<(), Error>, Box<dyn StdError>> {
        let text = format!(
            "{PREFIX}region=eu-west-1\n{PREFIX}endpoint={}\n{PREFIX}default.retries=2",
            server.url
        );
        let mut sink = Kinesis::new(&Properties::parse(&text)?)?;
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
    async fn the_sdk_retries_server_errors_within_one_attempt() -> Result<(), Box<dyn StdError>> {
        let server = Server::start(&[(500, ""), (503, ""), (200, STORED)]).await?;
        put(&server).await??;
        assert_eq!(server.calls(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn service_errors_are_tried_again_by_the_sink() -> Result<(), Box<dyn StdError>> {
        let server = Server::start(&[(400, MISSING), (400, MISSING)]).await?;
        let failed = put(&server).await?;
        assert!(matches!(failed, Err(Error::Refused(status, _)) if status == 400));
        assert_eq!(server.calls(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn lost_exchanges_stop_after_the_sdk_retries() -> Result<(), Box<dyn StdError>> {
        let server = Server::start(&[]).await?;
        let failed = put(&server).await?;
        assert!(matches!(failed, Err(Error::Http(_))));
        assert_eq!(server.calls(), 4);
        Ok(())
    }
}

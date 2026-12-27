use std::borrow::Cow;
use std::fmt::Write;
use std::mem::take;
use std::time::Duration;

use form_urlencoded::Serializer;
use rivule_config::{Properties, flag};
use serde::Deserialize;

use super::{Aws, AwsSettings, FIFO};
use crate::batch::{Batch, Message};
use crate::error::Error;
use crate::retry::Retry;

const PREFIX: &str = "debezium.sink.sns.";
const MOST: usize = 10;
const LARGEST: usize = 256 * 1024;
const PAUSE: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "topic.arn")]
    topic: Option<String>,
    #[serde(rename = "topic.arn.prefix")]
    prefix: Option<String>,
    #[serde(rename = "default.retries", default = "default::retries")]
    retries: u32,
    #[serde(
        rename = "message.group.id.header",
        alias = "fifo.message.group.id.header",
        default = "default::group_header"
    )]
    group_header: String,
    #[serde(rename = "fifo.message.dedup.id.header")]
    id_header: Option<String>,
    #[serde(
        rename = "message.group.id.default",
        alias = "fifo.default.group.id",
        default = "default::group"
    )]
    group: String,
    #[serde(rename = "message.group.id.enabled", default, deserialize_with = "flag")]
    grouped: bool,
}

mod default {
    pub const fn retries() -> u32 {
        5
    }

    pub fn group_header() -> String {
        "aggregateId".into()
    }

    pub fn group() -> String {
        "default".into()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Answer {
    publish_batch_result: Outcome,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Outcome {
    #[serde(default)]
    failed: Members,
}

#[derive(Default, Deserialize)]
struct Members {
    #[serde(default)]
    member: Vec<Failure>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Failure {
    id: usize,
}

pub struct Sns {
    aws: Aws,
    url: String,
    settings: Settings,
    form: Form,
}

#[derive(Default)]
struct Form {
    text: String,
    name: String,
}

fn target(shared: bool, topic: &str) -> &str {
    if shared && !topic.starts_with("arn:") { "" } else { topic }
}

impl Form {
    fn field(&mut self, entry: usize, name: std::fmt::Arguments<'_>, value: &str) {
        self.name.clear();
        let _ = write!(self.name, "PublishBatchRequestEntries.member.{entry}.{name}");
        Serializer::new(&mut self.text).append_pair(&self.name, value);
    }
}

impl Settings {
    fn arn<'a>(&'a self, topic: &'a str) -> Cow<'a, str> {
        match (&self.prefix, &self.topic) {
            _ if topic.starts_with("arn:") => topic.into(),
            (Some(prefix), _) => format!("{prefix}{topic}").into(),
            (None, Some(arn)) => arn.into(),
            (None, None) => topic.into(),
        }
    }

    fn fill(&self, form: &mut Form, arn: &str, messages: &[Message<'_>]) -> Result<(), Error> {
        form.text.clear();
        let mut head = Serializer::new(&mut form.text);
        head.append_pair("Action", "PublishBatch").append_pair("Version", "2010-03-31");
        head.append_pair("TopicArn", arn);
        let fifo = arn.ends_with(FIFO);
        for (at, message) in messages.iter().enumerate() {
            let (entry, text) = (at + 1, message.value_text()?);
            if text.len() > LARGEST {
                return Err(Error::TooLarge(text.len()));
            }
            form.field(entry, format_args!("Id"), &at.to_string());
            form.field(entry, format_args!("Message"), text);
            let header = |wanted: &str| {
                let mut headers = message.unique_headers().filter(|(name, _)| *name == wanted);
                headers.next().map(|(_, value)| str::from_utf8(value)).transpose()
            };
            for (at, (name, value)) in message.unique_headers().enumerate() {
                let path = format_args!("MessageAttributes.entry.{}", at + 1);
                form.field(entry, format_args!("{path}.Name"), name);
                form.field(entry, format_args!("{path}.Value.DataType"), "String");
                let value = str::from_utf8(value)?;
                form.field(entry, format_args!("{path}.Value.StringValue"), value);
            }
            if fifo || self.grouped {
                let group = match header(&self.group_header)? {
                    Some(group) => group,
                    None => message.key_text()?.unwrap_or(&self.group),
                };
                form.field(entry, format_args!("MessageGroupId"), group);
            }
            if fifo
                && let Some(name) = &self.id_header
                && let Some(id) = header(name)?
            {
                form.field(entry, format_args!("MessageDeduplicationId"), id);
            }
        }
        Ok(())
    }
}

impl Sns {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without(PREFIX, &AwsSettings::KEYS)?;
        let (aws, url) = Aws::new(properties, PREFIX, "sns")?;
        Ok(Self { aws, url, settings, form: Form::default() })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let retry = Retry::constant(self.settings.retries, PAUSE);
        let shared = self.settings.prefix.is_none() && self.settings.topic.is_some();
        let messages = batch.sorted(|topic| target(shared, topic));
        let mut pending = Vec::with_capacity(MOST);
        for messages in messages
            .chunk_by(|left, right| target(shared, left.topic) == target(shared, right.topic))
        {
            for messages in messages.chunks(MOST) {
                pending.extend_from_slice(messages);
                retry.run(async || self.publish(&mut pending).await, Error::is_service).await?;
            }
        }
        Ok(())
    }

    async fn publish(&mut self, pending: &mut Vec<Message<'_>>) -> Result<(), Error> {
        let Self { aws, url, settings, form } = self;
        settings.fill(form, &settings.arn(pending[0].topic), pending)?;
        let mut body = take(&mut form.text).into_bytes();
        let answer = aws.call(url, "application/x-www-form-urlencoded", "", &mut body).await;
        form.text = String::from_utf8(body).unwrap_or_default();
        let answer = quick_xml::de::from_reader::<_, Answer>(&*answer?)?;
        let failed = answer.publish_batch_result.failed.member;
        let mut ids = 0..;
        pending.retain(|_| {
            let id = ids.next();
            failed.iter().any(|failure| Some(failure.id) == id)
        });
        Error::rejected(pending.len())
    }
}

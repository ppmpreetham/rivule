use std::fmt::Write;

use arrayvec::ArrayString;
use redis::{Pipeline, Value};
use rivule_client::{RedisClient, RedisSettings};
use rivule_config::Properties;
use serde::Deserialize;

use super::{Error, Record, Store, jackson_text};

const PAGE: usize = 1000;

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(default = "default_key")]
    key: Box<str>,
    #[serde(rename = "retry.max.attempts", default = "default_attempts")]
    attempts: u32,
}

fn default_key() -> Box<str> {
    "metadata:debezium:schema_history".into()
}

const fn default_attempts() -> u32 {
    10
}

pub struct Plan(RedisSettings, Settings);

pub struct Redis {
    client: RedisClient,
    key: Box<str>,
    attempts: u32,
    pipeline: Pipeline,
    line: Vec<u8>,
}

fn failed(attempts: u32) -> impl FnOnce(redis::RedisError) -> Error {
    move |error| Error::Redis(attempts, error)
}

fn odd<T>(_: T) -> Error {
    Error::Store("Redis answered XRANGE with an unexpected reply".into())
}

fn text(value: &Value) -> Option<&[u8]> {
    match value {
        Value::BulkString(bytes) => Some(bytes),
        Value::SimpleString(text) => Some(text.as_bytes()),
        _ => None,
    }
}

fn after(id: &[u8]) -> Option<(u64, u64)> {
    let (time, sequence) = str::from_utf8(id).ok()?.split_once('-')?;
    let (time, sequence) = (time.parse::<u64>().ok()?, sequence.parse::<u64>().ok()?);
    match sequence.checked_add(1) {
        Some(next) => Some((time, next)),
        None => Some((time.checked_add(1)?, 0)),
    }
}

impl Plan {
    pub fn new(properties: &Properties, prefix: &str) -> Result<Self, Error> {
        let own = properties.lenient(prefix, &RedisSettings::KEYS)?;
        Ok(Self(properties.section(prefix)?, own))
    }
}

impl Redis {
    pub async fn start(Plan(settings, own): Plan) -> Result<Self, Error> {
        let Settings { key, attempts } = own;
        if let Some(error) = settings.delay_error() {
            return Err(Error::Store(error.into()));
        }
        let client = settings
            .connect_within("debezium:schema_history", attempts)
            .await
            .map_err(failed(attempts))?;
        Ok(Self { client, key, attempts, pipeline: Pipeline::with_capacity(1), line: Vec::new() })
    }
}

impl Store for Redis {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.line.clear();
        record.compact(&mut self.line);
        self.pipeline.clear();
        self.pipeline.cmd("XADD").arg(&*self.key).arg("*").arg("schema").arg(&self.line).ignore();
        self.client
            .write_within(
                &mut self.pipeline,
                (self.attempts, "Writing to database schema history stream"),
            )
            .await
            .map_err(failed(self.attempts))
    }

    async fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        const READING: &str = "Reading from database schema history stream";
        self.pipeline.clear();
        self.pipeline.cmd("XREVRANGE").arg(&*self.key).arg("+").arg("-").arg("COUNT").arg(1);
        let (last,): (Value,) = self
            .client
            .run_within(&self.pipeline, (self.attempts, READING))
            .await
            .map_err(failed(self.attempts))?;
        let Value::Array(last) = last else { return Err(odd(()).into()) };
        let Some(Value::Array(last)) = last.first() else { return Ok(()) };
        let mut end = ArrayString::<48>::new();
        let id = last.first().and_then(text).and_then(|id| str::from_utf8(id).ok());
        end.try_push_str(id.ok_or_else(|| odd(()))?).map_err(odd)?;
        let mut start = None;
        let mut first = ArrayString::<48>::new();
        loop {
            first.clear();
            match start {
                Some((time, sequence)) => write!(first, "{time}-{sequence}").map_err(odd)?,
                None => first.push('-'),
            }
            self.pipeline.clear();
            self.pipeline
                .cmd("XRANGE")
                .arg(&*self.key)
                .arg(&*first)
                .arg(&*end)
                .arg("COUNT")
                .arg(PAGE);
            let (page,): (Value,) = self
                .client
                .run_within(&self.pipeline, (self.attempts, READING))
                .await
                .map_err(failed(self.attempts))?;
            let Value::Array(entries) = page else { return Err(odd(()).into()) };
            for entry in &entries {
                let Value::Array(parts) = entry else { return Err(odd(()).into()) };
                let [id, Value::Array(fields)] = parts.as_slice() else {
                    return Err(odd(()).into());
                };
                let id = text(id).ok_or_else(|| odd(()))?;
                start = Some(after(id).ok_or_else(|| odd(()))?);
                let (pairs, _) = fields.as_chunks::<2>();
                let schema = pairs.iter().find(|[name, _]| text(name) == Some(b"schema"));
                let Some(line) = schema.and_then(|[_, value]| text(value)) else {
                    let id = String::from_utf8_lossy(id);
                    return Err(Error::Store(
                        format!("the Redis entry {id} has no schema field").into(),
                    )
                    .into());
                };
                let line = String::from_utf8_lossy(line);
                let line = jackson_text(line.as_bytes());
                match Record::parse(&line) {
                    Ok(record) => each(record)?,
                    Err(error) => {
                        tracing::error!(%error, "cannot read a schema history record from Redis, it is skipped");
                    }
                }
            }
            if entries.len() < PAGE {
                return Ok(());
            }
        }
    }

    async fn exists(&mut self) -> Result<bool, Error> {
        self.pipeline.clear();
        self.pipeline.cmd("XLEN").arg(&*self.key);
        let (length,): (u64,) = self
            .client
            .run_within(&self.pipeline, (self.attempts, "Check if previous record exists"))
            .await
            .map_err(failed(self.attempts))?;
        Ok(length > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::after;

    #[test]
    fn the_next_page_starts_right_after_the_last_entry() {
        assert_eq!(after(b"1700-0"), Some((1700, 1)));
        assert_eq!(after(b"1700-18446744073709551615"), Some((1701, 0)));
        assert_eq!(after(b"x"), None);
    }
}

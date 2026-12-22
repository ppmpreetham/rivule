use std::future::ready;
use std::time::Duration;

use bytes::Bytes;
use http::StatusCode;
use tokio::time::sleep;

use super::{Error, NEWLINE, Record, Store, each_line, lines};

pub trait Bucket: Sized {
    async fn container_exists(&self) -> Result<bool, Error>;

    async fn create_container(&self) -> Result<(), Error>;

    async fn read(&self) -> Result<Option<Bytes>, Error>;

    async fn write(&self, content: &Bytes) -> Result<(), Error>;
}

pub struct Retry {
    pub tries: u32,
    pub transient: fn(StatusCode, &[u8]) -> bool,
    pub delay: fn(u32, Option<StatusCode>) -> Duration,
}

impl Retry {
    pub async fn run<E: std::fmt::Display>(
        &self,
        mut call: impl AsyncFnMut() -> Result<(StatusCode, Bytes), E>,
    ) -> Result<(StatusCode, Bytes), E> {
        for attempt in 1..self.tries {
            let status = match call().await {
                Ok((status, body)) if !(self.transient)(status, &body) => {
                    return Ok((status, body));
                }
                Ok((status, _)) => {
                    tracing::warn!(%status, attempt, "the storage request failed, trying again");
                    Some(status)
                }
                Err(error) => {
                    tracing::warn!(%error, attempt, "the storage request failed, trying again");
                    None
                }
            };
            sleep((self.delay)(attempt, status)).await;
        }
        call().await
    }
}

pub struct Blob<B> {
    bucket: B,
    text: Vec<u8>,
}

impl<B: Bucket> Blob<B> {
    pub async fn start(bucket: B) -> Result<Self, Error> {
        if !bucket.container_exists().await? {
            bucket.create_container().await?;
        }
        let text = bucket.read().await?.map(Vec::from).unwrap_or_default();
        each_line(&text, &mut |_| Ok::<_, Error>(()))?;
        Ok(Self { bucket, text })
    }
}

impl<B: Bucket> Store for Blob<B> {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.text.extend_from_slice(NEWLINE);
        record.compact(&mut self.text);
        let content = Bytes::from(std::mem::take(&mut self.text));
        let written = self.bucket.write(&content).await;
        self.text = content.into();
        written
    }

    fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> impl Future<Output = Result<(), E>> {
        ready(each_line(&self.text, each))
    }

    fn exists(&mut self) -> impl Future<Output = Result<bool, Error>> {
        ready(Ok(lines(&self.text).next().is_some()))
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        self.bucket.container_exists().await
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        self.bucket.create_container().await
    }
}

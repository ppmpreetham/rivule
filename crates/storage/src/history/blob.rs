use std::future::ready;

use bytes::Bytes;

use super::{Error, Record, Store, each_line, unterminated};

pub trait Bucket: Sized {
    async fn container_exists(&self) -> Result<bool, Error>;

    async fn create_container(&self) -> Result<(), Error>;

    async fn read(&self) -> Result<Option<Bytes>, Error>;

    async fn write(&self, content: &Bytes) -> Result<(), Error>;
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
        self.text.push(b'\n');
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
        ready(Ok(self.text.split(|&byte| byte == b'\n').any(|line| !unterminated(line).is_empty())))
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        self.bucket.container_exists().await
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        self.bucket.create_container().await
    }
}

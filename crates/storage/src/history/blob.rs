use std::future::ready;

use bytes::Bytes;

use super::{Error, NEWLINE, Record, Store, each_line, lines};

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
        let stored = bucket.read().await?.unwrap_or_default();
        let mut text = Vec::with_capacity(stored.len());
        each_line(&stored, &mut |record| {
            text.extend_from_slice(NEWLINE);
            record.compact(&mut text);
            Ok::<_, Error>(())
        })?;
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

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::sync::Mutex;

    use bytes::Bytes;

    use super::{Blob, Bucket, Error, NEWLINE, Record, Store};

    #[derive(Default)]
    struct Fake {
        stored: Option<&'static str>,
        written: Mutex<Vec<u8>>,
    }

    impl Bucket for Fake {
        fn container_exists(&self) -> impl Future<Output = Result<bool, Error>> {
            ready(Ok(true))
        }

        fn create_container(&self) -> impl Future<Output = Result<(), Error>> {
            ready(Ok(()))
        }

        fn read(&self) -> impl Future<Output = Result<Option<Bytes>, Error>> {
            ready(Ok(self.stored.map(|text| Bytes::from_static(text.as_bytes()))))
        }

        fn write(&self, content: &Bytes) -> impl Future<Output = Result<(), Error>> {
            if let Ok(mut written) = self.written.lock() {
                *written = content.to_vec();
            }
            ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn stored_records_are_written_again_like_javas_documents() -> Result<(), Error> {
        let stored = "\r\n{ \"source\" : {}, \"position\" : {\"p\":1.50}, \"x\":\"\\/\" }\n\n{\"source\":null,\"position\":{},\"ts_ms\":\"t\"}\r";
        let mut blob = Blob::start(Fake { stored: Some(stored), ..Fake::default() }).await?;
        blob.record(&Record { ddl: Some("d".into()), ..Record::default() }).await?;
        let written =
            blob.bucket.written.lock().map(|written| written.to_vec()).unwrap_or_default();
        let lines = [
            r#"{"source":{},"position":{"p":1.5},"x":"/"}"#,
            r#"{"source":null,"position":{},"ts_ms":"t"}"#,
            r#"{"source":{},"position":{},"ddl":"d"}"#,
        ];
        let expected = lines.iter().flat_map(|line| [NEWLINE, line.as_bytes()]).flatten();
        assert_eq!(
            String::from_utf8_lossy(&written),
            String::from_utf8_lossy(&expected.copied().collect::<Vec<_>>())
        );
        Ok(())
    }
}

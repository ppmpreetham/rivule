use std::future::ready;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use tokio::fs::{OpenOptions, create_dir_all, metadata, read, try_exists};
use tokio::io::AsyncWriteExt;

use super::{Error, NEWLINE, Record, Store, each_line};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    filename: PathBuf,
}

pub struct File {
    path: Box<Path>,
    line: Vec<u8>,
    text: Vec<u8>,
}

fn failed(path: &Path) -> impl FnOnce(std::io::Error) -> Error {
    move |error| Error::File(path.into(), error)
}

async fn initialize(path: &Path) -> Result<(), Error> {
    if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        create_dir_all(parent).await.map_err(failed(path))?;
    }
    OpenOptions::new().create(true).append(true).open(path).await.map_err(failed(path))?;
    Ok(())
}

impl File {
    pub async fn start(settings: Settings) -> Result<Self, Error> {
        let path = settings.filename.into_boxed_path();
        if !try_exists(&path).await.map_err(failed(&path))? {
            initialize(&path).await?;
        }
        let text = read(&path).await.map_err(failed(&path))?;
        each_line(&text, &mut |_| Ok::<_, Error>(()))?;
        Ok(Self { path, line: Vec::new(), text })
    }
}

impl Store for File {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.line.clear();
        record.compact(&mut self.line);
        self.line.extend_from_slice(NEWLINE);
        self.text.extend_from_slice(&self.line);
        let mut handle =
            OpenOptions::new().append(true).open(&self.path).await.map_err(failed(&self.path))?;
        handle.write_all(&self.line).await.map_err(failed(&self.path))?;
        handle.flush().await.map_err(failed(&self.path))
    }

    fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> impl Future<Output = Result<(), E>> {
        ready(each_line(&self.text, each))
    }

    async fn exists(&mut self) -> Result<bool, Error> {
        Ok(match metadata(&self.path).await {
            Ok(metadata) => metadata.len() > 0,
            Err(error) => {
                if error.kind() != ErrorKind::NotFound {
                    let path = self.path.display();
                    tracing::error!(%error, %path, "cannot tell whether the schema history file is empty");
                }
                false
            }
        })
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        try_exists(&self.path).await.map_err(failed(&self.path))
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        initialize(&self.path).await
    }
}

#[cfg(test)]
mod tests {
    use serde_json::value::RawValue;

    use super::super::Document;
    use super::{File, Record, Settings, Store};

    #[tokio::test]
    async fn records_are_appended_one_per_line_and_read_back_in_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder = std::env::temp_dir().join(format!("rivule-history-{}", std::process::id()));
        let path = folder.join("nested").join("history.dat");
        let mut file =
            File::start(Settings { filename: folder.join("nested").join("history.dat") }).await?;
        assert!(file.storage_exists().await? && !file.exists().await?);
        let source = serde_json::from_str::<&RawValue>(r#"{"server":"s"}"#)?;
        for ddl in ["CREATE TABLE a (x INT)", "DROP TABLE a"] {
            file.record(&Record {
                source: Document(Some(source)),
                ddl: Some(ddl.into()),
                ..Record::default()
            })
            .await?;
        }
        std::fs::write(&path, [std::fs::read(&path)?, b"\r\n\n".to_vec()].concat())?;
        let mut seen = Vec::new();
        file.recover(&mut |record: Record<'_>| {
            seen.push(record.ddl.unwrap_or_default().into_owned());
            Ok::<_, super::Error>(())
        })
        .await?;
        assert_eq!(seen, ["CREATE TABLE a (x INT)", "DROP TABLE a"]);
        assert!(file.exists().await?);
        let text = std::fs::read_to_string(&path)?;
        assert!(text.starts_with(
            r#"{"source":{"server":"s"},"position":{},"ddl":"CREATE TABLE a (x INT)"}"#
        ));
        std::fs::remove_dir_all(folder)?;
        Ok(())
    }

    #[tokio::test]
    async fn a_bad_line_fails_the_start_and_later_writes_are_recovered_from_memory()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder =
            std::env::temp_dir().join(format!("rivule-history-bad-{}", std::process::id()));
        std::fs::create_dir_all(&folder)?;
        let path = folder.join("history.dat");
        std::fs::write(&path, "{\"ddl\":\"a\"}\n{oops\n")?;
        let started = File::start(Settings { filename: folder.join("history.dat") }).await;
        assert!(matches!(started, Err(super::Error::Json(_))));
        std::fs::write(&path, "{\"ddl\":\"a\"}\n")?;
        let mut file = File::start(Settings { filename: folder.join("history.dat") }).await?;
        std::fs::write(&path, "{\"ddl\":\"changed\"}\n")?;
        file.record(&Record { ddl: Some("b".into()), ..Record::default() }).await?;
        let mut seen = Vec::new();
        file.recover(&mut |record: Record<'_>| {
            seen.push(record.ddl.unwrap_or_default().into_owned());
            Ok::<_, super::Error>(())
        })
        .await?;
        assert_eq!(seen, ["a", "b"]);
        std::fs::remove_dir_all(folder)?;
        Ok(())
    }
}

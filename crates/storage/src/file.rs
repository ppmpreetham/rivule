use std::collections::BTreeMap;
use std::fs::{File as Draft, read, rename};
use std::io::ErrorKind;
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::value::RawValue;

use super::Error;

type Offsets = BTreeMap<String, Box<RawValue>>;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "file.filename")]
    path: PathBuf,
}

#[derive(Debug)]
pub struct File(PathBuf);

impl File {
    pub fn new(settings: Settings) -> Self {
        Self(settings.path)
    }

    pub fn load(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.read()?.remove(key).map(|value| value.get().into()))
    }

    pub fn save(&self, key: &str, value: &str) -> Result<(), Error> {
        let mut offsets = self.read()?;
        offsets.insert(key.into(), serde_json::from_str(value)?);
        let draft = self.0.with_extension("tmp");
        let mut file = Draft::create(&draft)?;
        serde_json::to_writer(&mut file, &offsets)?;
        file.sync_all()?;
        Ok(rename(draft, &self.0)?)
    }

    fn read(&self) -> Result<Offsets, Error> {
        match read(&self.0) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(Offsets::new()),
            bytes => Ok(serde_json::from_slice(&bytes?)?),
        }
    }
}

use std::future::ready;

use super::{Error, NEWLINE, Record, Store, each_line};

#[derive(Default)]
pub struct Memory {
    text: Vec<u8>,
}

impl Store for Memory {
    fn record(&mut self, record: &Record<'_>) -> impl Future<Output = Result<(), Error>> {
        record.compact(&mut self.text);
        self.text.extend_from_slice(NEWLINE);
        ready(Ok(()))
    }

    fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> impl Future<Output = Result<(), E>> {
        ready(each_line(&self.text, each))
    }

    fn exists(&mut self) -> impl Future<Output = Result<bool, Error>> {
        ready(Ok(!self.text.is_empty()))
    }
}

use rivule_core::{Fields, Form};
use rivule_format::Codec;
use rivule_sink::Draft;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use super::Error;

pub const OLD_KEY: &str = "__debezium.oldkey";
pub const NEW_KEY: &str = "__debezium.newkey";

pub const CHUNK: [&str; 4] = [
    "__debezium_timescaledb_chunk_table",
    "__debezium_timescaledb_chunk_schema",
    "__debezium_timescaledb_hypertable_table",
    "__debezium_timescaledb_hypertable_schema",
];

pub const CONTEXT: [&str; 4] = [
    "__debezium.context.connectorLogicalName",
    "__debezium.context.taskId",
    "__debezium.context.connectorName",
    "__debezium.context.runId",
];

pub type Constant = (Box<str>, Box<[u8]>);

pub struct Plain<T>(pub T, pub Form);

impl<T: Fields> Serialize for Plain<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.0.write(self.1, &mut map)?;
        map.end()
    }
}

pub fn write_moved(
    draft: &mut Draft<'_>,
    moved: Option<(&'static str, impl Fields)>,
    codec: Option<&Codec>,
) -> Result<(), Error> {
    let (Some((name, key)), Some(codec)) = (moved, codec) else { return Ok(()) };
    Ok(draft.header(name, |out| codec.encode(|form| Plain(key, form), out))?)
}

pub fn write_constants(constants: &[Constant], draft: &mut Draft<'_>) -> Result<(), Error> {
    constants.iter().try_for_each(|(name, value)| {
        draft.header(name, |out| {
            out.extend_from_slice(value);
            Ok(())
        })
    })
}

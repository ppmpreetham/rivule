use std::fmt::{Display, Formatter, Result as Formatted, Write as _};
use std::io::Write;

use rivule_config::{java_split, java_trim};

use arrayvec::ArrayString;
use num_bigint::BigInt;
use rivule_core::{Form, Operation, Row, Schema, Type};
use rivule_format::write_json;
use serde::ser::Error as SerError;
use serde::{Deserialize, Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;
use smallvec::SmallVec;

use super::Error;

const NODE_KEYS: [&str; 6] = [
    "node.mode",
    "node.labels",
    "node.id.properties",
    "node.properties.include",
    "node.properties.exclude",
    "node.delete.detach",
];
const RELATION_KEYS: [&str; 6] =
    ["type", "direction", "target.label", "target.id", "target.node.op", "properties"];

#[derive(Debug, Deserialize)]
pub struct CudSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "output.mode")]
    output: Option<String>,
    #[serde(rename = "tombstones.enabled")]
    tombstones: Option<String>,
    #[serde(rename = "field.missing.behavior")]
    missing: Option<String>,
}

const TOP_KEYS: [&str; 6] =
    ["type", "output.mode", "tombstones.enabled", "field.missing.behavior", "predicate", "negate"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Missing {
    Fail,
    Warn,
    Ignore,
}

#[derive(Debug)]
pub struct Cud {
    single: bool,
    pub tombstones: bool,
    missing: Missing,
    tables: Box<[Mapping]>,
}

type Names = Box<[Box<str>]>;

#[derive(Debug)]
struct Mapping {
    table: Box<str>,
    relationship: bool,
    labels: Names,
    ids: Names,
    include: Names,
    exclude: Names,
    detach: bool,
    relations: Box<[Relation]>,
}

#[derive(Debug)]
struct Relation {
    column: Box<str>,
    kind: Box<str>,
    incoming: bool,
    label: Box<str>,
    target: Box<str>,
    op: &'static str,
    properties: Names,
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Plain,
    Date,
    Time(i64),
    Timestamp(i64),
    Decimal,
    Scaled,
    Nested,
    Map,
    Maps,
    Bytes,
    Element,
}

#[derive(Debug)]
pub struct CudTable {
    single: bool,
    missing: Missing,
    table: Box<str>,
    names: Names,
    kinds: Box<[Kind]>,
    labels: Names,
    shape: Shape,
}

#[derive(Debug)]
enum Shape {
    Node {
        ids: Box<[(Box<str>, Option<usize>)]>,
        expected: usize,
        properties: Box<[usize]>,
        detach: bool,
        relations: Box<[Link]>,
    },
    Edge {
        from: End,
        to: End,
        kind: Box<str>,
        properties: Box<[usize]>,
    },
}

#[derive(Debug)]
struct Link {
    column: Box<str>,
    at: Option<usize>,
    kind: Box<str>,
    incoming: bool,
    label: Box<str>,
    target: Box<str>,
    op: &'static str,
    properties: Box<[Option<usize>]>,
}

#[derive(Debug)]
struct End {
    column: Box<str>,
    at: Option<usize>,
    label: Box<str>,
    target: Box<str>,
}

fn list(text: &str) -> Names {
    java_split(text, ',').map(|item| item.trim().into()).collect()
}

fn invalid(name: &str, value: Option<&str>, message: &str) -> Error {
    let value = value.unwrap_or("null");
    Error::Neo4j(format!("Invalid value {value} for configuration {name}: {message}").into())
}

impl Cud {
    pub fn new<'a>(
        settings: &CudSettings,
        options: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, Error> {
        let pick = |value: Option<&str>, name, choices: &[&'static str], listed: &str| match value
            .map(str::trim)
        {
            None => Ok(choices[0]),
            Some(value) => choices
                .iter()
                .find(|choice| choice.eq_ignore_ascii_case(value))
                .copied()
                .ok_or_else(|| {
                    invalid(name, Some(value), &format!("Value must be one of {listed}"))
                }),
        };
        let single =
            pick(settings.output.as_deref(), "output.mode", &["array", "single"], "single, array")?
                == "single";
        let missing = match pick(
            settings.missing.as_deref(),
            "field.missing.behavior",
            &["warn", "fail", "ignore"],
            "fail, warn, ignore",
        )? {
            "fail" => Missing::Fail,
            "ignore" => Missing::Ignore,
            _ => Missing::Warn,
        };
        let tombstones = !settings
            .tombstones
            .as_deref()
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("false"));
        let mut grouped: Vec<(&str, Vec<(&str, &str)>)> = Vec::new();
        let raw = [
            ".direction",
            ".node.delete.detach",
            ".target.id",
            ".type",
            ".target.label",
            ".target.node.op",
        ];
        let kept = |key: &str, value| {
            if raw.iter().any(|end| key.ends_with(end)) { value } else { java_trim(value) }
        };
        for (key, value) in options.map(|(key, value)| (key, kept(key, value))) {
            let Some(rest) = key.strip_prefix("table.") else {
                if !TOP_KEYS.contains(&key) {
                    tracing::warn!("Neo4jCudConverter ignores the unknown option {key}");
                }
                continue;
            };
            let Some((table, sub)) = rest.split_once('.') else { continue };
            match grouped.iter_mut().find(|(name, _)| *name == table) {
                Some((_, subs)) => subs.push((sub, value)),
                None => grouped.push((table, vec![(sub, value)])),
            }
        }
        let tables = grouped
            .iter()
            .map(|(table, subs)| Mapping::new(table, subs))
            .collect::<Result<Box<_>, _>>()?;
        if tables.is_empty() {
            return Err(invalid(
                "table.<table_name>.*",
                None,
                "At least one per-table mapping is required, for example table.<table_name>.node.id.properties",
            ));
        }
        Ok(Self { single, tombstones, missing, tables })
    }

    pub fn maps(&self, table: Option<&str>) -> bool {
        table.is_some_and(|table| self.tables.iter().any(|mapping| *mapping.table == *table))
    }

    pub fn compile(&self, table: &str, row: &Schema<'_>) -> Option<CudTable> {
        let mapping = self.tables.iter().find(|mapping| *mapping.table == *table)?;
        let fields = row.fields.as_deref().unwrap_or_default();
        let names = fields.iter().map(|field| field.name.as_ref().into()).collect::<Names>();
        let kinds = fields.iter().map(|field| Kind::of(field.schema.as_ref())).collect();
        let at = |name: &str| names.iter().position(|column| **column == *name);
        let keep = |at: usize, without: &[&str], within: &[Box<str>]| {
            let name = &*names[at];
            !without.contains(&name)
                && (within.is_empty() || within.iter().any(|kept| **kept == *name))
        };
        let shape = if mapping.relationship {
            let outgoing = mapping.relations.iter().find(|relation| !relation.incoming)?;
            let incoming = mapping.relations.iter().find(|relation| relation.incoming)?;
            let end = |relation: &Relation| End {
                column: relation.column.as_ref().into(),
                at: at(&relation.column),
                label: relation.label.as_ref().into(),
                target: relation.target.as_ref().into(),
            };
            let skipped = [&*outgoing.column, &*incoming.column];
            let properties =
                (0..names.len()).filter(|&at| keep(at, &skipped, &outgoing.properties)).collect();
            Shape::Edge {
                from: end(outgoing),
                to: end(incoming),
                kind: outgoing.kind.as_ref().into(),
                properties,
            }
        } else {
            let unique = |names: &'_ [Box<str>], at: usize| !names[..at].contains(&names[at]);
            let ids = (0..mapping.ids.len()).filter(|&index| unique(&mapping.ids, index));
            let ids = ids
                .map(|index| (mapping.ids[index].as_ref().into(), at(&mapping.ids[index])))
                .collect::<Box<_>>();
            let mut skipped = mapping.ids.iter().map(|id| &**id).collect::<Vec<_>>();
            skipped.extend(mapping.relations.iter().map(|relation| &*relation.column));
            skipped.extend(mapping.exclude.iter().map(|name| &**name));
            let properties =
                (0..names.len()).filter(|&at| keep(at, &skipped, &mapping.include)).collect();
            let relations = mapping.relations.iter().map(|relation| Link {
                column: relation.column.as_ref().into(),
                at: at(&relation.column),
                kind: relation.kind.as_ref().into(),
                incoming: relation.incoming,
                label: relation.label.as_ref().into(),
                target: relation.target.as_ref().into(),
                op: relation.op,
                properties: (0..relation.properties.len())
                    .filter(|&index| unique(&relation.properties, index))
                    .map(|index| at(&relation.properties[index]))
                    .collect(),
            });
            let expected = mapping.ids.len();
            Shape::Node {
                ids,
                expected,
                properties,
                detach: mapping.detach,
                relations: relations.collect(),
            }
        };
        let labels = mapping.labels.iter().map(|label| label.as_ref().into()).collect();
        Some(CudTable {
            single: self.single,
            missing: self.missing,
            table: table.into(),
            names,
            kinds,
            labels,
            shape,
        })
    }
}

impl Mapping {
    fn new(table: &str, subs: &[(&str, &str)]) -> Result<Self, Error> {
        let prefixed = |sub: &str| format!("table.{table}.{sub}");
        let get = |name: &str| subs.iter().find(|(sub, _)| *sub == name).map(|(_, value)| *value);
        let mut fks: Vec<&str> = Vec::new();
        for (sub, _) in subs {
            let known = NODE_KEYS.contains(sub)
                || sub
                    .strip_prefix("relationship.")
                    .and_then(|rest| rest.split_once('.'))
                    .is_some_and(|(fk, key)| !fk.is_empty() && RELATION_KEYS.contains(&key));
            if !known {
                return Err(invalid(
                    &prefixed(sub),
                    None,
                    &format!("Unknown configuration property for table '{table}'"),
                ));
            }
            if let Some((fk, _)) =
                sub.strip_prefix("relationship.").and_then(|rest| rest.split_once('.'))
                && !fks.contains(&fk)
            {
                fks.push(fk);
            }
        }
        let relationship =
            get("node.mode").is_some_and(|mode| mode.trim().eq_ignore_ascii_case("relationship"));
        let relations = fks
            .iter()
            .map(|fk| Relation::new(fk, &get, relationship))
            .collect::<Result<Box<_>, Error>>()?;
        let mapping = Self {
            table: table.into(),
            relationship,
            labels: get("node.labels").map(list).unwrap_or_default(),
            ids: get("node.id.properties").map(list).unwrap_or_default(),
            include: get("node.properties.include").map(list).unwrap_or_default(),
            exclude: get("node.properties.exclude").map(list).unwrap_or_default(),
            detach: get("node.delete.detach")
                .is_none_or(|value| value.eq_ignore_ascii_case("true")),
            relations,
        };
        if !relationship && mapping.ids.is_empty() {
            return Err(invalid(
                &prefixed("node.id.properties"),
                None,
                "Required when node.mode=node",
            ));
        }
        if !relationship && mapping.labels.is_empty() {
            return Err(invalid(&prefixed("node.labels"), None, "Required when node.mode=node"));
        }
        if relationship && mapping.relations.len() != 2 {
            let count = mapping.relations.len().to_string();
            return Err(invalid(
                &prefixed("relationship.*"),
                Some(&count),
                "node.mode=relationship requires exactly two relationship mappings (a source and a target endpoint)",
            ));
        }
        if relationship
            && mapping.relations.iter().filter(|relation| relation.incoming).count() != 1
        {
            return Err(invalid(
                &prefixed("relationship.<fk_column>.direction"),
                None,
                "node.mode=relationship requires exactly one outgoing (source) and one incoming (target) relationship endpoint",
            ));
        }
        if !mapping.include.is_empty() && !mapping.exclude.is_empty() {
            return Err(Error::Neo4j(format!("table.{table}.node.properties.include and table.{table}.node.properties.exclude are mutually exclusive").into()));
        }
        Ok(mapping)
    }
}

impl Relation {
    fn new<'s>(
        fk: &str,
        get: &impl Fn(&str) -> Option<&'s str>,
        relationship: bool,
    ) -> Result<Self, Error> {
        let of = |key: &str| get(&format!("relationship.{fk}.{key}"));
        let blank = |value: Option<&str>| value.is_none_or(|value| java_trim(value).is_empty());
        let key = |name: &str| format!("relationship.{fk}.{name}");
        if blank(of("type")) {
            return Err(invalid(&key("type"), None, "Required"));
        }
        if blank(of("target.label")) {
            return Err(invalid(&key("target.label"), None, "Required"));
        }
        let direction = of("direction").filter(|value| !java_trim(value).is_empty());
        let incoming = match direction {
            None if relationship => {
                return Err(invalid(
                    &key("direction"),
                    None,
                    "Required when node.mode=relationship; must be 'outgoing' or 'incoming'",
                ));
            }
            None => false,
            Some(value) if value.eq_ignore_ascii_case("outgoing") => false,
            Some(value) if value.eq_ignore_ascii_case("incoming") => true,
            Some(value) => {
                return Err(invalid(
                    &key("direction"),
                    Some(value),
                    "Must be 'outgoing' or 'incoming'",
                ));
            }
        };
        let op = match of("target.node.op").map(str::to_uppercase) {
            None => "match",
            Some(op) if op == "MATCH" => "match",
            Some(op) if op == "MERGE" => "merge",
            Some(op) if op == "DELETE" => "delete",
            Some(_) => {
                return Err(invalid(
                    &key("target.node.op"),
                    of("target.node.op"),
                    "Must be 'match' or 'merge'",
                ));
            }
        };
        Ok(Self {
            column: (*fk).into(),
            kind: of("type").unwrap_or_default().into(),
            incoming,
            label: of("target.label").unwrap_or_default().into(),
            target: of("target.id").unwrap_or(fk).into(),
            op,
            properties: of("properties").map(list).unwrap_or_default(),
        })
    }
}

impl Kind {
    fn of(schema: &Schema<'_>) -> Self {
        match (schema.name.as_deref(), schema.r#type) {
            (Some("io.debezium.time.Date" | "org.apache.kafka.connect.data.Date"), _) => Self::Date,
            (Some("io.debezium.time.Time" | "org.apache.kafka.connect.data.Time"), _) => {
                Self::Time(1_000_000)
            }
            (Some("io.debezium.time.MicroTime"), _) => Self::Time(1_000),
            (Some("io.debezium.time.NanoTime"), _) => Self::Time(1),
            (Some("io.debezium.time.Timestamp" | "org.apache.kafka.connect.data.Timestamp"), _) => {
                Self::Timestamp(1_000_000)
            }
            (Some("io.debezium.time.MicroTimestamp"), _) => Self::Timestamp(1_000),
            (Some("io.debezium.time.NanoTimestamp"), _) => Self::Timestamp(1),
            (Some("org.apache.kafka.connect.data.Decimal"), _) => Self::Decimal,
            (Some("io.debezium.data.VariableScaleDecimal"), _) => Self::Scaled,
            (_, Type::Struct) => Self::Nested,
            (_, Type::Map) => Self::Map,
            (_, Type::Array)
                if schema.items.as_ref().is_some_and(|items| items.r#type == Type::Map) =>
            {
                Self::Maps
            }
            (_, Type::Bytes) => Self::Bytes,
            _ => Self::Plain,
        }
    }
}

pub enum Verdict<R> {
    Emit(R, bool),
    Drop,
}

impl CudTable {
    fn missing(&self, problem: &dyn Display, action: &str) -> Result<(), Error> {
        match self.missing {
            Missing::Fail => Err(Error::Neo4j(
                format!("{problem}; failing record (field.missing.behavior=fail)").into(),
            )),
            Missing::Warn => {
                tracing::warn!("{problem}; {action} (field.missing.behavior=warn)");
                Ok(())
            }
            Missing::Ignore => {
                tracing::debug!("{problem}; {action} (field.missing.behavior=ignore)");
                Ok(())
            }
        }
    }

    pub fn verdict<R: Row>(
        &self,
        op: Operation,
        (before, after): (Option<R>, Option<R>),
    ) -> Result<Verdict<R>, Error> {
        let table = &self.table;
        let (code, data, image) = match op {
            Operation::Truncate | Operation::Message => {
                let code = if op == Operation::Truncate { "t" } else { "m" };
                tracing::warn!(
                    "Dropping non-DML operation '{code}' for mapped table '{table}'; the Neo4j CUD format cannot represent it (no label-scoped bulk delete and the event carries no row keys)"
                );
                return Ok(Verdict::Drop);
            }
            Operation::Delete => ("d", before, "before"),
            Operation::Create => ("c", after, "after"),
            Operation::Update => ("u", after, "after"),
            Operation::Read => ("r", after, "after"),
        };
        let delete = code == "d";
        let Some(row) = data else {
            let problem = format_args!(
                "Change event for table '{table}' (op={code}) has no '{image}' image; cannot build a CUD event"
            );
            self.missing(&problem, "dropping record")?;
            return Ok(Verdict::Drop);
        };
        let op = if delete { "delete" } else { "merge" };
        let present = |at: Option<usize>| at.is_some_and(|at| !null(&row, at));
        let emits = match &self.shape {
            Shape::Node { ids, expected, .. } => {
                let found = ids.iter().filter(|(_, at)| present(*at)).count();
                let names = Listed(ids);
                if found == *expected {
                    true
                } else if found == 0 {
                    let problem = format_args!(
                        "Record for table '{table}' (op={op}) has none of the configured id properties {names} present"
                    );
                    self.missing(&problem, "skipping record, because an unkeyed MERGE would collapse all rows into one node")?;
                    false
                } else {
                    let resolved = Resolved(ids, &row);
                    let problem = format_args!(
                        "Record for table '{table}' (op={op}) is missing some configured id properties; resolved key {resolved} of {names}"
                    );
                    if delete {
                        self.missing(&problem, "emitting a partial-key delete, which may match more nodes than intended")?;
                        true
                    } else {
                        self.missing(&problem, "skipping record, because a partial-key MERGE would collapse distinct entities into one node")?;
                        false
                    }
                }
            }
            Shape::Edge { from, to, .. } => {
                if let Some(end) = [from, to].into_iter().find(|end| end.at.is_none()) {
                    let column = &end.column;
                    let problem = format_args!(
                        "Table '{table}' is mapped as a relationship, but its foreign key column '{column}' is absent from the record schema; cannot build the relationship endpoint"
                    );
                    self.missing(&problem, "skipping record")?;
                }
                present(from.at) && present(to.at)
            }
        };
        if !emits {
            return Ok(Verdict::Drop);
        }
        if let Shape::Node { relations, .. } = &self.shape
            && !delete
        {
            for link in relations.iter().filter(|link| link.at.is_none()) {
                let (column, kind) = (&link.column, &link.kind);
                let problem = format_args!(
                    "Foreign key column '{column}' for relationship '{kind}' on table '{table}' is absent from the record schema"
                );
                self.missing(&problem, "skipping this relationship")?;
            }
        }
        let value = CudValue { table: self, row, delete };
        if write!(Discard, "{value}").is_err() {
            tracing::warn!(
                "Neo4jCudConverter cannot convert a value of table '{table}', the event is skipped"
            );
            return Ok(Verdict::Drop);
        }
        Ok(Verdict::Emit(row, delete))
    }
}

struct Discard;

impl std::fmt::Write for Discard {
    fn write_str(&mut self, _: &str) -> Formatted {
        Ok(())
    }
}

fn null<R: Row>(row: &R, at: usize) -> bool {
    row.value(at, Form::Java).is_none_or(|value| probe(&value) == Found::Null)
}

struct Listed<'a>(&'a [(Box<str>, Option<usize>)]);

impl Display for Listed<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_char('[')?;
        for (at, (name, _)) in self.0.iter().enumerate() {
            if at > 0 {
                f.write_str(", ")?;
            }
            f.write_str(name)?;
        }
        f.write_char(']')
    }
}

struct Resolved<'a, R>(&'a [(Box<str>, Option<usize>)], &'a R);

impl<R: Row> Display for Resolved<'_, R> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_char('[')?;
        let found = self.0.iter().filter(|(_, at)| at.is_some_and(|at| !null(self.1, at)));
        for (at, (name, _)) in found.enumerate() {
            if at > 0 {
                f.write_str(", ")?;
            }
            f.write_str(name)?;
        }
        f.write_char(']')
    }
}

pub struct CudValue<'a, R> {
    pub table: &'a CudTable,
    pub row: R,
    pub delete: bool,
}

impl<R: Row> Serialize for CudValue<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

struct Sink<'f, 'g>(&'f mut Formatter<'g>);

impl Write for Sink<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let text = str::from_utf8(bytes).map_err(std::io::Error::other)?;
        self.0.write_str(text).map_err(std::io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json(f: &mut Formatter<'_>, value: &impl Serialize) -> Formatted {
    write_json(value, &mut Sink(f)).map_err(|_| std::fmt::Error)
}

enum Labels<'a> {
    Many(&'a [Box<str>]),
    One(&'a str),
}

impl Serialize for Labels<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Many(labels) => serializer.collect_seq(labels.iter()),
            Self::One(label) => serializer.collect_seq([label]),
        }
    }
}

type Entries<'e> = &'e dyn Fn(&mut Formatter<'_>) -> Formatted;

impl<R: Row> CudValue<'_, R> {
    fn present(&self, at: Option<usize>) -> Option<usize> {
        at.filter(|&at| !null(&self.row, at))
    }

    fn map<'n>(
        &self,
        f: &mut Formatter<'_>,
        pairs: impl Iterator<Item = (&'n str, Option<usize>)>,
    ) -> Formatted {
        f.write_char('{')?;
        let mut first = true;
        for (name, at) in pairs {
            let Some(at) = self.present(at) else { continue };
            if !first {
                f.write_char(',')?;
            }
            first = false;
            json(f, &name)?;
            f.write_char(':')?;
            json(f, &Datum { row: &self.row, at, kind: self.table.kinds[at] })?;
        }
        f.write_char('}')
    }

    fn columns(&self, f: &mut Formatter<'_>, columns: &[usize]) -> Formatted {
        self.map(f, columns.iter().map(|&at| (&*self.table.names[at], Some(at))))
    }

    fn node(
        f: &mut Formatter<'_>,
        op: &str,
        labels: &Labels<'_>,
        ids: Entries<'_>,
        properties: Option<Entries<'_>>,
        detach: Option<bool>,
    ) -> Formatted {
        f.write_str(r#"{"type":"node","op":"#)?;
        json(f, &op)?;
        f.write_str(r#","labels":"#)?;
        json(f, labels)?;
        f.write_str(r#","ids":"#)?;
        ids(f)?;
        if let Some(properties) = properties {
            f.write_str(r#","properties":"#)?;
            properties(f)?;
        }
        if let Some(detach) = detach {
            write!(f, r#","detach":{detach}"#)?;
        }
        f.write_char('}')
    }

    fn end(f: &mut Formatter<'_>, labels: &Labels<'_>, ids: Entries<'_>, op: &str) -> Formatted {
        f.write_str(r#"{"labels":"#)?;
        json(f, labels)?;
        f.write_str(r#","ids":"#)?;
        ids(f)?;
        f.write_str(r#","op":"#)?;
        json(f, &op)?;
        f.write_char('}')
    }

    fn edge(
        f: &mut Formatter<'_>,
        op: &str,
        kind: &str,
        from: Entries<'_>,
        to: Entries<'_>,
        properties: Option<Entries<'_>>,
    ) -> Formatted {
        f.write_str(r#"{"type":"relationship","op":"#)?;
        json(f, &op)?;
        f.write_str(r#","rel_type":"#)?;
        json(f, &kind)?;
        f.write_str(r#","from":"#)?;
        from(f)?;
        f.write_str(r#","to":"#)?;
        to(f)?;
        if let Some(properties) = properties {
            f.write_str(r#","properties":"#)?;
            properties(f)?;
        }
        f.write_char('}')
    }
}

impl<R: Row> Display for CudValue<'_, R> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let table = self.table;
        let op = if self.delete { "delete" } else { "merge" };
        let mut count = 0_usize;
        if !table.single {
            f.write_char('[')?;
        }
        let mut emit = |f: &mut Formatter<'_>, event: Entries<'_>| {
            if table.single && count == 1 {
                return Ok(());
            }
            if count > 0 {
                f.write_char(',')?;
            }
            count += 1;
            event(f)
        };
        match &table.shape {
            Shape::Node { ids, properties, detach, relations, .. } => {
                let ids = |f: &mut Formatter<'_>| {
                    self.map(f, ids.iter().map(|(name, at)| (&**name, *at)))
                };
                let labels = Labels::Many(&table.labels);
                let props = |f: &mut Formatter<'_>| self.columns(f, properties);
                let props = (!self.delete).then_some(&props as Entries<'_>);
                let detach = self.delete.then_some(*detach);
                emit(f, &|f| Self::node(f, op, &labels, &ids, props, detach))?;
                if !self.delete {
                    for link in relations {
                        let Some(fk) = self.present(link.at) else { continue };
                        let target = |f: &mut Formatter<'_>| {
                            self.map(f, [(&*link.target, Some(fk))].into_iter())
                        };
                        let own = |f: &mut Formatter<'_>| Self::end(f, &labels, &ids, "merge");
                        let other = |f: &mut Formatter<'_>| {
                            Self::end(f, &Labels::One(&link.label), &target, link.op)
                        };
                        let names = &table.names;
                        let picked = |f: &mut Formatter<'_>| {
                            let columns = link.properties.iter().flatten();
                            self.map(f, columns.map(|&at| (&*names[at], Some(at))))
                        };
                        let (from, to): (Entries<'_>, Entries<'_>) =
                            if link.incoming { (&other, &own) } else { (&own, &other) };
                        emit(f, &|f| Self::edge(f, op, &link.kind, from, to, Some(&picked)))?;
                    }
                }
            }
            Shape::Edge { from, to, kind, properties } => {
                if let (Some(source), Some(target)) = (self.present(from.at), self.present(to.at)) {
                    let source_ids = |f: &mut Formatter<'_>| {
                        self.map(f, [(&*from.target, Some(source))].into_iter())
                    };
                    let target_ids = |f: &mut Formatter<'_>| {
                        self.map(f, [(&*to.target, Some(target))].into_iter())
                    };
                    let empty = |f: &mut Formatter<'_>| f.write_str("{}");
                    if !table.single && !self.delete {
                        let (from_labels, to_labels) =
                            (Labels::One(&from.label), Labels::One(&to.label));
                        emit(f, &|f| {
                            Self::node(f, "merge", &from_labels, &source_ids, Some(&empty), None)
                        })?;
                        emit(f, &|f| {
                            Self::node(f, "merge", &to_labels, &target_ids, Some(&empty), None)
                        })?;
                    }
                    let endpoint = if table.single { "merge" } else { "match" };
                    let start = |f: &mut Formatter<'_>| {
                        Self::end(f, &Labels::One(&from.label), &source_ids, endpoint)
                    };
                    let finish = |f: &mut Formatter<'_>| {
                        Self::end(f, &Labels::One(&to.label), &target_ids, endpoint)
                    };
                    let props = |f: &mut Formatter<'_>| self.columns(f, properties);
                    let props = (!self.delete).then_some(&props as Entries<'_>);
                    emit(f, &|f| Self::edge(f, op, kind, &start, &finish, props))?;
                }
            }
        }
        if !table.single {
            f.write_char(']')?;
        }
        Ok(())
    }
}

struct Datum<'a, R> {
    row: &'a R,
    at: usize,
    kind: Kind,
}

impl<R: Row> Serialize for Datum<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let form = if matches!(self.kind, Kind::Bytes | Kind::Map | Kind::Maps) {
            Form::TEXT
        } else {
            Form::Java
        };
        match self.row.value(self.at, form) {
            Some(value) if matches!(self.kind, Kind::Map) => serializer.collect_str(&Text(&value)),
            Some(value) if matches!(self.kind, Kind::Nested) => {
                serializer.collect_str(&Text(&Inner(&value)))
            }
            Some(value) => value.serialize(Convert { inner: serializer, kind: self.kind }),
            None => serializer.serialize_none(),
        }
    }
}

struct Text<'a, T: ?Sized>(&'a T);

impl<T: Serialize + ?Sized> Display for Text<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        json(f, &self.0)
    }
}

struct Convert<S> {
    inner: S,
    kind: Kind,
}

impl<S: Serializer> Convert<S> {
    fn number(self, value: i64) -> Result<S::Ok, S::Error> {
        match self.kind {
            Kind::Date => self.inner.collect_str(&Iso { days: Some(value), nanos: 0, time: false }),
            Kind::Time(unit) => {
                let nanos = value.checked_mul(unit).filter(|nanos| (0..=DAY).contains(nanos));
                let nanos = nanos.ok_or_else(|| {
                    S::Error::custom(
                        "Time values must be between 00:00:00 and 24:00:00 (inclusive)",
                    )
                })?;
                self.inner.collect_str(&Iso { days: None, nanos: nanos % DAY, time: true })
            }
            Kind::Timestamp(unit) => {
                let nanos = i128::from(value) * i128::from(unit);
                let days =
                    i64::try_from(nanos.div_euclid(i128::from(DAY))).map_err(S::Error::custom)?;
                let nanos =
                    i64::try_from(nanos.rem_euclid(i128::from(DAY))).map_err(S::Error::custom)?;
                self.inner.collect_str(&Iso { days: Some(days), nanos, time: true })
            }
            _ => self.inner.serialize_i64(value),
        }
    }
}

const DAY: i64 = 86_400_000_000_000;

struct Iso {
    days: Option<i64>,
    nanos: i64,
    time: bool,
}

fn civil(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

impl Display for Iso {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        if let Some(days) = self.days {
            let (year, month, day) = civil(days);
            match year {
                10_000.. => write!(f, "+{year}")?,
                0..10_000 => write!(f, "{year:04}")?,
                -9_999..0 => write!(f, "-{:04}", -year)?,
                _ => write!(f, "{year}")?,
            }
            write!(f, "-{month:02}-{day:02}")?;
            if !self.time {
                return Ok(());
            }
            f.write_char('T')?;
        }
        let seconds = self.nanos / 1_000_000_000;
        write!(f, "{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60)?;
        let fraction = self.nanos % 1_000_000_000;
        if fraction > 0 {
            let mut digits = ArrayString::<9>::new();
            write!(digits, "{fraction:09}")?;
            write!(f, ".{}", digits.trim_end_matches('0'))?;
        }
        f.write_char('Z')
    }
}

fn plain(text: &str) -> Option<ArrayString<1200>> {
    let (mantissa, exponent) = text.split_once(['E', 'e']).unwrap_or((text, "0"));
    let exponent = exponent.parse::<i64>().ok()?;
    let (sign, digits) = mantissa.strip_prefix('-').map_or(("", mantissa), |rest| ("-", rest));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let whole = whole.trim_start_matches('0');
    if whole.is_empty() && fraction.is_empty() {
        let mut zero = ArrayString::new();
        zero.try_push('0').ok()?;
        return Some(zero);
    }
    let point = i64::try_from(whole.len()).ok()? + exponent;
    let all = || whole.bytes().chain(fraction.bytes());
    let count = i64::try_from(whole.len() + fraction.len()).ok()?;
    let mut out = ArrayString::<1200>::new();
    out.try_push_str(sign).ok()?;
    if point <= 0 {
        out.try_push_str("0.").ok()?;
        (0..-point).try_for_each(|_| out.try_push('0')).ok()?;
        all().try_for_each(|digit| out.try_push(char::from(digit))).ok()?;
    } else {
        for (at, digit) in all().enumerate() {
            if at as i64 == point && at as i64 != count {
                out.try_push('.').ok()?;
            }
            out.try_push(char::from(digit)).ok()?;
        }
        (count..point).try_for_each(|_| out.try_push('0')).ok()?;
    }
    Some(out)
}

impl<S: Serializer> Serializer for Convert<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Items<S>;
    type SerializeMap = Fields<S::SerializeMap>;
    type SerializeStruct = Shaped<S>;

    serializer_unsupported! {
        err = (S::Error::custom("the value cannot be written for Neo4j"));
        char unit_struct newtype_variant tuple tuple_struct tuple_variant struct_variant i128 u128
    }

    fn serialize_bool(self, value: bool) -> Result<S::Ok, S::Error> {
        self.inner.serialize_bool(value)
    }

    fn serialize_i8(self, value: i8) -> Result<S::Ok, S::Error> {
        self.number(value.into())
    }

    fn serialize_i16(self, value: i16) -> Result<S::Ok, S::Error> {
        self.number(value.into())
    }

    fn serialize_i32(self, value: i32) -> Result<S::Ok, S::Error> {
        self.number(value.into())
    }

    fn serialize_i64(self, value: i64) -> Result<S::Ok, S::Error> {
        self.number(value)
    }

    fn serialize_u8(self, value: u8) -> Result<S::Ok, S::Error> {
        self.number(value.into())
    }

    fn serialize_u16(self, value: u16) -> Result<S::Ok, S::Error> {
        self.number(value.into())
    }

    fn serialize_u32(self, value: u32) -> Result<S::Ok, S::Error> {
        self.number(value.into())
    }

    fn serialize_u64(self, value: u64) -> Result<S::Ok, S::Error> {
        match i64::try_from(value) {
            Ok(value) => self.number(value),
            Err(_) => self.inner.serialize_u64(value),
        }
    }

    fn serialize_f32(self, value: f32) -> Result<S::Ok, S::Error> {
        self.inner.serialize_f64(value.into())
    }

    fn serialize_f64(self, value: f64) -> Result<S::Ok, S::Error> {
        self.inner.serialize_f64(value)
    }

    fn serialize_str(self, text: &str) -> Result<S::Ok, S::Error> {
        match self.kind {
            Kind::Decimal => self.inner.serialize_str(
                &plain(text).ok_or_else(|| S::Error::custom("the decimal is too long"))?,
            ),
            _ => self.inner.serialize_str(text),
        }
    }

    fn collect_str<T: Display + ?Sized>(self, text: &T) -> Result<S::Ok, S::Error> {
        if matches!(self.kind, Kind::Element) {
            let mut buffer = ArrayString::<1200>::new();
            if write!(buffer, "{text}").is_ok()
                && buffer
                    .bytes()
                    .next()
                    .is_some_and(|first| first == b'-' || first.is_ascii_digit())
                && let Ok(raw) = serde_json::from_str::<&serde_json::value::RawValue>(&buffer)
            {
                return raw.serialize(self.inner);
            }
            return self.inner.collect_str(text);
        }
        if matches!(self.kind, Kind::Decimal) {
            let mut buffer = ArrayString::<1200>::new();
            write!(buffer, "{text}").map_err(S::Error::custom)?;
            return self.serialize_str(&buffer);
        }
        self.inner.collect_str(text)
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<S::Ok, S::Error> {
        let encoded =
            base64::display::Base64Display::new(bytes, &base64::engine::general_purpose::STANDARD);
        self.inner.collect_str(&encoded)
    }

    fn serialize_none(self) -> Result<S::Ok, S::Error> {
        self.inner.serialize_none()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<S::Ok, S::Error> {
        self.inner.serialize_none()
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<S::Ok, S::Error> {
        self.inner.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        value.serialize(self)
    }

    fn serialize_seq(self, size: Option<usize>) -> Result<Items<S>, S::Error> {
        match self.kind {
            Kind::Element | Kind::Bytes => Ok(Items::Start(self.inner, size)),
            _ => Ok(Items::List(self.inner.serialize_seq(size)?)),
        }
    }

    fn serialize_map(self, size: Option<usize>) -> Result<Fields<S::SerializeMap>, S::Error> {
        Ok(Fields(self.inner.serialize_map(size)?))
    }

    fn serialize_struct(self, _: &'static str, size: usize) -> Result<Shaped<S>, S::Error> {
        match self.kind {
            Kind::Scaled => {
                Ok(Shaped::Scaled(Scaled { inner: self.inner, scale: 0, bytes: SmallVec::new() }))
            }
            _ => Ok(Shaped::Fields(Fields(self.inner.serialize_map(Some(size))?))),
        }
    }
}

pub enum Shaped<S: Serializer> {
    Scaled(Scaled<S>),
    Fields(Fields<S::SerializeMap>),
}

impl<S: Serializer> serde::ser::SerializeStruct for Shaped<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), S::Error> {
        match self {
            Self::Scaled(scaled) => scaled.serialize_field(key, value),
            Self::Fields(fields) => {
                serde::ser::SerializeStruct::serialize_field(fields, key, value)
            }
        }
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        match self {
            Self::Scaled(scaled) => serde::ser::SerializeStruct::end(scaled),
            Self::Fields(fields) => serde::ser::SerializeStruct::end(fields),
        }
    }
}

pub struct Scaled<S> {
    inner: S,
    scale: u32,
    bytes: SmallVec<[u8; 32]>,
}

impl<S: Serializer> serde::ser::SerializeStruct for Scaled<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), S::Error> {
        match key {
            "scale" => {
                self.scale = value.serialize(Capture).map_err(S::Error::custom)?.0;
            }
            _ => self.bytes = value.serialize(Capture).map_err(S::Error::custom)?.1,
        }
        Ok(())
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        let mut text = ArrayString::<1200>::new();
        if self.bytes.len() <= 16 {
            let sign =
                self.bytes.first().map_or(0, |&first| if first & 0x80 == 0 { 0 } else { -1 });
            let value =
                self.bytes.iter().fold(sign, |value: i128, &byte| value << 8 | i128::from(byte));
            write!(text, "{value}E-{}", self.scale).map_err(S::Error::custom)?;
        } else {
            write!(text, "{}E-{}", BigInt::from_signed_bytes_be(&self.bytes), self.scale)
                .map_err(S::Error::custom)?;
        }
        let plain = plain(&text).ok_or_else(|| S::Error::custom("the decimal is too long"))?;
        self.inner.serialize_str(&plain)
    }
}

struct Capture;

impl Serializer for Capture {
    type Ok = (u32, SmallVec<[u8; 32]>);
    type Error = Failed;

    serializer_unsupported! {
        err = (Failed);
        bool i8 i16 i32 i128 u8 u16 u128 f32 f64 char str none some unit unit_struct unit_variant
        newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map struct struct_variant
    }

    fn serialize_i64(self, value: i64) -> Result<Self::Ok, Failed> {
        Ok((u32::try_from(value).map_err(|_| Failed)?, SmallVec::new()))
    }

    fn serialize_u32(self, value: u32) -> Result<Self::Ok, Failed> {
        Ok((value, SmallVec::new()))
    }

    fn serialize_u64(self, value: u64) -> Result<Self::Ok, Failed> {
        Ok((u32::try_from(value).map_err(|_| Failed)?, SmallVec::new()))
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<Self::Ok, Failed> {
        Ok((0, SmallVec::from_slice(bytes)))
    }
}

#[derive(Debug)]
pub struct Failed;

impl Display for Failed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("the value cannot be read")
    }
}

impl std::error::Error for Failed {}

impl SerError for Failed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    Null,
    Map,
    Struct,
    Value,
}

impl Display for Found {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("probed")
    }
}

impl std::error::Error for Found {}

impl SerError for Found {
    fn custom<T: Display>(_: T) -> Self {
        Self::Value
    }
}

fn probe(value: &(impl Serialize + ?Sized)) -> Found {
    value.serialize(Probe).unwrap_or_else(|found| found)
}

struct Probe;

impl Serializer for Probe {
    type Ok = Found;
    type Error = Found;
    type SerializeSeq = serde::ser::Impossible<Found, Found>;
    type SerializeMap = serde::ser::Impossible<Found, Found>;
    type SerializeStruct = serde::ser::Impossible<Found, Found>;

    serializer_unsupported! {
        err = (Found::Value);
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str bytes unit_variant
        newtype_variant tuple tuple_struct tuple_variant struct_variant
    }

    fn collect_str<T: Display + ?Sized>(self, _: &T) -> Result<Found, Found> {
        Ok(Found::Value)
    }

    fn serialize_none(self) -> Result<Found, Found> {
        Ok(Found::Null)
    }

    fn serialize_unit(self) -> Result<Found, Found> {
        Ok(Found::Null)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<Found, Found> {
        Ok(Found::Null)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Found, Found> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Found, Found> {
        value.serialize(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, Found> {
        Err(Found::Value)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Found> {
        Err(Found::Map)
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeStruct, Found> {
        Err(Found::Struct)
    }
}

struct Deep<'a, T: ?Sized>(&'a T);

impl<T: Serialize + ?Sized> Serialize for Deep<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match probe(self.0) {
            Found::Map => serializer.collect_str(&Text(self.0)),
            Found::Struct => serializer.collect_str(&Text(&Inner(self.0))),
            _ => self.0.serialize(Convert { inner: serializer, kind: Kind::Element }),
        }
    }
}

struct Inner<'a, T: ?Sized>(&'a T);

impl<T: Serialize + ?Sized> Serialize for Inner<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(Convert { inner: serializer, kind: Kind::Nested })
    }
}

pub struct Fields<M>(M);

impl<M: serde::ser::SerializeMap> serde::ser::SerializeMap for Fields<M> {
    type Ok = M::Ok;
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.0.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        self.0.serialize_value(&Deep(value))
    }

    fn serialize_entry<K: Serialize + ?Sized, V: Serialize + ?Sized>(
        &mut self,
        key: &K,
        value: &V,
    ) -> Result<(), M::Error> {
        if probe(value) == Found::Null {
            return Ok(());
        }
        self.0.serialize_entry(key, &Deep(value))
    }

    fn end(self) -> Result<M::Ok, M::Error> {
        self.0.end()
    }
}

impl<M: serde::ser::SerializeMap> serde::ser::SerializeStruct for Fields<M> {
    type Ok = M::Ok;
    type Error = M::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), M::Error> {
        serde::ser::SerializeMap::serialize_entry(self, key, value)
    }

    fn end(self) -> Result<M::Ok, M::Error> {
        self.0.end()
    }
}

pub enum Items<S: Serializer> {
    Start(S, Option<usize>),
    List(S::SerializeSeq),
    Bytes(S, SmallVec<[u8; 64]>),
    Taken,
}

impl<S: Serializer> serde::ser::SerializeSeq for Items<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), S::Error> {
        if matches!(self, Self::Start(..))
            && let Self::Start(inner, size) = std::mem::replace(self, Self::Taken)
        {
            *self = match value.serialize(Byte) {
                Ok(_) => Self::Bytes(inner, SmallVec::new()),
                Err(_) => Self::List(inner.serialize_seq(size)?),
            };
        }
        match self {
            Self::List(seq) => match probe(value) {
                Found::Struct => seq.serialize_element(&Bean),
                Found::Map => seq.serialize_element(value),
                Found::Null | Found::Value => seq.serialize_element(&Deep(value)),
            },
            Self::Bytes(_, bytes) => {
                bytes.push(value.serialize(Byte).map_err(S::Error::custom)?);
                Ok(())
            }
            Self::Start(..) | Self::Taken => Err(S::Error::custom("the list cannot be written")),
        }
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        match self {
            Self::Start(inner, size) => inner.serialize_seq(size)?.end(),
            Self::Taken => Err(S::Error::custom("the list cannot be written")),
            Self::List(seq) => seq.end(),
            Self::Bytes(inner, bytes) => {
                let encoded = base64::display::Base64Display::new(
                    &bytes,
                    &base64::engine::general_purpose::STANDARD,
                );
                inner.collect_str(&encoded)
            }
        }
    }
}

struct Bean;

impl Serialize for Bean {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde::ser::SerializeMap::end(serializer.serialize_map(Some(0))?)
    }
}

struct Byte;

impl Serializer for Byte {
    type Ok = u8;
    type Error = Failed;

    serializer_unsupported! {
        err = (Failed);
        bool i8 i16 i32 i64 i128 u16 u32 u64 u128 f32 f64 char str bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map struct
        struct_variant
    }

    fn serialize_u8(self, value: u8) -> Result<u8, Failed> {
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;

    use super::{Convert, Kind};

    #[derive(Serialize)]
    struct Stamp {
        year: i32,
    }

    fn written(value: &impl Serialize) -> String {
        let mut out = Vec::new();
        let inner = &mut serde_json::Serializer::new(&mut out);
        value.serialize(Convert { inner, kind: Kind::Plain }).expect("written");
        String::from_utf8(out).expect("text")
    }

    #[test]
    fn list_items_are_written_as_jackson_writes_a_list() {
        assert_eq!(written(&[Stamp { year: 2020 }, Stamp { year: 1 }].as_slice()), "[{},{}]");
        let map = BTreeMap::from([("a", Some("b")), ("c", None)]);
        assert_eq!(written(&[map].as_slice()), r#"[{"a":"b","c":null}]"#);
        assert_eq!(written(&[Some(1), None].as_slice()), "[1,null]");
    }
}

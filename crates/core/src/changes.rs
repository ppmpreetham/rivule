use std::borrow::Cow;
use std::fmt;

use serde::de::{Error as _, IgnoredAny};
use serde::{Deserialize, Deserializer};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ChangeKind {
    Create,
    Alter,
    Drop,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TableId {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub table: String,
}

#[derive(Debug)]
pub struct TableChange<'a> {
    pub kind: ChangeKind,
    pub id: TableId,
    pub previous: Option<TableId>,
    pub table: Option<TableDefinition<'a>>,
}

#[derive(Debug, Deserialize)]
#[serde(from = "RawTable<'a>", bound(deserialize = "'de: 'a"))]
pub struct TableDefinition<'a> {
    pub charset: Option<Cow<'a, str>>,
    pub comment: Option<Cow<'a, str>>,
    pub columns: Vec<ColumnDefinition<'a>>,
    pub keys: Vec<Cow<'a, str>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnDefinition<'a> {
    #[serde(borrow)]
    pub name: Cow<'a, str>,
    pub jdbc_type: i32,
    #[serde(default, deserialize_with = "loose")]
    pub native_type: Option<i32>,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    pub type_name: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    pub type_expression: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    pub charset_name: Option<Cow<'a, str>>,
    #[serde(default, deserialize_with = "loose")]
    pub length: Option<i32>,
    #[serde(default, deserialize_with = "loose")]
    pub scale: Option<i32>,
    pub position: i32,
    pub optional: bool,
    pub auto_incremented: bool,
    pub generated: bool,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    pub comment: Option<Cow<'a, str>>,
    #[serde(default, deserialize_with = "loose")]
    pub has_default_value: Option<bool>,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    pub default_value_expression: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "loose_texts")]
    pub enum_values: Option<Vec<Cow<'a, str>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawChange<'a> {
    #[serde(rename = "type")]
    kind: ChangeKind,
    #[serde(borrow)]
    id: Cow<'a, str>,
    #[serde(borrow, default, deserialize_with = "present")]
    previous_id: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    table: Option<TableDefinition<'a>>,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    comment: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawTable<'a> {
    #[serde(borrow, default, deserialize_with = "loose_text")]
    default_charset_name: Option<Cow<'a, str>>,
    #[serde(borrow, default, deserialize_with = "loose_text")]
    comment: Option<Cow<'a, str>>,
    #[serde(borrow)]
    columns: Vec<ColumnDefinition<'a>>,
    #[serde(borrow)]
    primary_key_column_names: Vec<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Loose<T> {
    Is(T),
    Not(IgnoredAny),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum LooseText<'a> {
    Is(#[serde(borrow)] Cow<'a, str>),
    Not(IgnoredAny),
}

#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unparsed {
    #[error("Unexpected input: {0}")]
    Unexpected(char),
    #[error("Invalid identifier: {0}")]
    Identifier(Box<str>),
}

#[derive(Debug, thiserror::Error)]
pub enum Invalid {
    #[error("Invalid identifier: {0}")]
    Id(Box<str>),
    #[error("the {0:?} change of {1} has no table")]
    NoTable(ChangeKind, Box<str>),
    #[error(
        "The column \"{0}\" is referenced as PRIMARY KEY, but a matching column is not defined in table \"{1}\"!"
    )]
    Key(Box<str>, Box<str>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Parse {
    Start,
    Plain,
    Ended,
    Next,
    Quoted(char),
}

fn loose<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Ok(match Option::<Loose<T>>::deserialize(deserializer)? {
        Some(Loose::Is(value)) => Some(value),
        Some(Loose::Not(_)) | None => None,
    })
}

fn loose_text<'de: 'a, 'a, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Cow<'a, str>>, D::Error> {
    Ok(match Option::<LooseText<'a>>::deserialize(deserializer)? {
        Some(LooseText::Is(text)) => Some(text),
        Some(LooseText::Not(_)) | None => None,
    })
}

fn loose_texts<'de: 'a, 'a, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<Cow<'a, str>>>, D::Error> {
    Ok(loose::<D, Vec<Text<'a>>>(deserializer)?
        .map(|texts| texts.into_iter().map(|Text(text)| text).collect()))
}

fn present<'de: 'a, 'a, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Cow<'a, str>>, D::Error> {
    let text = Option::<Text<'a>>::deserialize(deserializer)?;
    Ok(Some(text.map_or(Cow::Borrowed(""), |Text(text)| text)))
}

#[must_use]
pub const fn java_whitespace(char: char) -> bool {
    matches!(
        char,
        '\t'..='\r'
            | '\u{1c}'..='\u{20}'
            | '\u{1680}'
            | '\u{2000}'..='\u{2006}'
            | '\u{2008}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

pub fn identifier_parts(text: &str) -> Result<Vec<String>, Unparsed> {
    let (mut parts, mut state, mut chars) =
        (Vec::<String>::new(), Parse::Start, text.chars().peekable());
    while let Some(char) = chars.next() {
        state = match (state, char) {
            (Parse::Plain, _) if java_whitespace(char) => Parse::Ended,
            (Parse::Start | Parse::Next | Parse::Ended, _) if java_whitespace(char) => state,
            (Parse::Plain | Parse::Ended, '.') => Parse::Next,
            (Parse::Ended, _) | (Parse::Start | Parse::Next, '.') => {
                return Err(Unparsed::Unexpected(char));
            }
            (Parse::Start | Parse::Next, '"' | '\'' | '`') => {
                parts.push(String::new());
                Parse::Quoted(char)
            }
            (Parse::Start | Parse::Next, _) => {
                parts.push(char.into());
                Parse::Plain
            }
            (Parse::Quoted(quote), _) if char == quote && chars.next_if_eq(&quote).is_none() => {
                Parse::Ended
            }
            (Parse::Plain | Parse::Quoted(_), _) => {
                parts.last_mut().into_iter().for_each(|part| part.push(char));
                state
            }
        };
    }
    match state {
        Parse::Plain | Parse::Ended => Ok(parts),
        _ => Err(Unparsed::Identifier(text.into())),
    }
}

pub fn table_id(text: &str) -> Result<String, Unparsed> {
    identifier_parts(text).map(|parts| parts[..parts.len().min(3)].join("."))
}

fn only(mut chars: impl Iterator<Item = char>, char: char) -> char {
    match (chars.next(), chars.next()) {
        (Some(only), None) => only,
        _ => char,
    }
}

const UNCASED_IN_JAVA_21: [(char, char); 8] = [
    ('\u{1c89}', '\u{1c89}'),
    ('\u{a7cb}', '\u{a7cf}'),
    ('\u{a7d2}', '\u{a7d5}'),
    ('\u{a7da}', '\u{a7e2}'),
    ('\u{ab6c}', '\u{ab6d}'),
    ('\u{10d50}', '\u{10d65}'),
    ('\u{16ea0}', '\u{16eb8}'),
    ('\u{1df40}', '\u{1df7e}'),
];

fn fold(char: char) -> char {
    if char == '\u{130}' {
        return 'i';
    }
    if UNCASED_IN_JAVA_21.iter().any(|&(first, last)| (first..=last).contains(&char)) {
        return char;
    }
    let upper = only(char.to_uppercase(), char);
    only(upper.to_lowercase(), upper)
}

#[must_use]
pub fn same_name(one: &str, other: &str) -> bool {
    one.chars().map(fold).eq(other.chars().map(fold))
}

fn same_lowercase(one: &str, other: &str) -> bool {
    one.to_lowercase() == other.to_lowercase()
}

impl<'a> TableChange<'a> {
    pub fn read(text: &'a str) -> serde_json::Result<Self> {
        let RawChange { kind, id, previous_id, table, comment } = serde_json::from_str(text)?;
        let id = TableId::parse(&id).map_err(serde_json::Error::custom)?;
        let previous = previous_id
            .map(|previous| TableId::parse(&previous))
            .transpose()
            .map_err(serde_json::Error::custom)?;
        let table = match (kind, table) {
            (ChangeKind::Drop, _) => None,
            (_, None) => {
                return Err(serde_json::Error::custom(Invalid::NoTable(
                    kind,
                    id.to_string().into(),
                )));
            }
            (_, Some(table)) => {
                table.check(&id).map_err(serde_json::Error::custom)?;
                Some(TableDefinition { comment: table.comment.or(comment), ..table })
            }
        };
        Ok(Self { kind, id, previous, table })
    }
}

impl TableId {
    pub fn parse(text: &str) -> Result<Self, Invalid> {
        let invalid = || Invalid::Id(text.into());
        let mut parts = identifier_parts(text).map_err(|_| invalid())?.into_iter();
        let (first, second, third) = (parts.next(), parts.next(), parts.next());
        Ok(match (first, second, third) {
            (Some(table), None, _) => Self { catalog: None, schema: None, table },
            (Some(schema), Some(table), None) => {
                Self { catalog: None, schema: Some(schema), table }
            }
            (Some(catalog), Some(schema), Some(table)) => {
                Self { catalog: Some(catalog), schema: Some(schema), table }
            }
            (None, ..) => return Err(invalid()),
        })
    }

    #[must_use]
    pub fn names(&self) -> Option<(&str, &str)> {
        match self {
            Self { catalog: None, schema: Some(schema), table } => Some((schema, table)),
            _ => None,
        }
    }
}

impl fmt::Display for TableId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { catalog, schema, table } = self;
        for part in [catalog, schema].into_iter().flatten() {
            write!(formatter, "{part}.")?;
        }
        formatter.write_str(table)
    }
}

impl TableDefinition<'_> {
    fn check(&self, id: &TableId) -> Result<(), Invalid> {
        let defined = |key: &&Cow<'_, str>| {
            self.columns.iter().any(|column| same_lowercase(&column.name, key))
        };
        let missing = self.keys.iter().find(|key| !defined(key));
        missing.map_or(Ok(()), |key| Err(Invalid::Key(key.as_ref().into(), id.to_string().into())))
    }

    #[must_use]
    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| same_name(&column.name, name))
    }

    #[must_use]
    pub fn key(&self, column: usize) -> Option<usize> {
        let name = &self.columns.get(column)?.name;
        self.keys.iter().position(|key| same_name(key, name))
    }
}

impl<'a> From<RawTable<'a>> for TableDefinition<'a> {
    fn from(raw: RawTable<'a>) -> Self {
        let RawTable { default_charset_name, comment, columns: listed, primary_key_column_names } =
            raw;
        let mut columns = Vec::<ColumnDefinition<'a>>::with_capacity(listed.len());
        for column in listed {
            let known = columns.iter_mut().find(|known| same_lowercase(&known.name, &column.name));
            if let Some(known) = known {
                *known = ColumnDefinition { position: known.position, ..column };
            } else {
                let position = i32::try_from(columns.len() + 1).unwrap_or(i32::MAX);
                columns.push(ColumnDefinition { position, ..column });
            }
        }
        Self { charset: default_charset_name, comment, columns, keys: primary_key_column_names }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ChangeKind, TableChange, TableId, identifier_parts, same_lowercase, same_name, table_id,
    };

    #[test]
    fn identifiers_skip_java_whitespace_only() {
        assert_eq!(identifier_parts("s .\u{1f}t\u{3000}"), Ok(vec!["s".into(), "t".into()]));
        assert_eq!(identifier_parts("s.\u{a0}t"), Ok(vec!["s".into(), "\u{a0}t".into()]));
        assert_eq!(identifier_parts("s.t\u{85}"), Ok(vec!["s".into(), "t\u{85}".into()]));
    }

    const ALTER: &str = r#"{
      "type" : "ALTER",
      "id" : "\"s1\".\"a\"",
      "table" : {
        "defaultCharsetName" : null,
        "primaryKeyColumnNames" : [ "pk", "aa" ],
        "columns" : [ {
          "name" : "pk", "jdbcType" : 4, "nativeType" : 23, "typeName" : "serial",
          "typeExpression" : "serial", "charsetName" : null, "length" : 10, "scale" : 0,
          "position" : 1, "optional" : false, "autoIncremented" : true, "generated" : false
        }, {
          "name" : "aa", "jdbcType" : 4, "nativeType" : 23, "typeName" : "int4",
          "typeExpression" : "int4", "charsetName" : null, "length" : 10, "scale" : 0,
          "position" : 2, "optional" : true, "autoIncremented" : false, "generated" : false
        } ]
      }
    }"#;

    fn column(name: &str, extra: &str) -> String {
        format!(
            r#"{{"name":"{name}","jdbcType":4,"position":9,"optional":true,"autoIncremented":false,"generated":false{extra}}}"#
        )
    }

    fn change(columns: &[String], keys: &str) -> String {
        let columns = columns.join(",");
        format!(
            r#"{{"type":"CREATE","id":"s.t","table":{{"columns":[{columns}],"primaryKeyColumnNames":[{keys}]}}}}"#
        )
    }

    #[test]
    fn a_change_from_the_java_signal_test_is_read() {
        let change = TableChange::read(ALTER).expect("a change");
        assert_eq!(change.kind, ChangeKind::Alter);
        assert_eq!(change.id.names(), Some(("s1", "a")));
        let table = change.table.expect("a table");
        let names = table.columns.iter().map(|column| (&*column.name, column.position));
        assert!(names.eq([("pk", 1), ("aa", 2)]));
        assert_eq!((table.key(0), table.key(1)), (Some(0), Some(1)));
        let pk = &table.columns[0];
        assert_eq!(
            (pk.native_type, pk.type_name.as_deref(), pk.length),
            (Some(23), Some("serial"), Some(10))
        );
        assert!(!pk.optional && pk.auto_incremented && pk.default_value_expression.is_none());
    }

    #[test]
    fn optional_fields_of_another_type_are_left_out() {
        let extra = r#","length":"7","scale":1.5,"nativeType":null,"comment":3,"typeName":"a\"b","enumValues":[1]"#;
        let text = change(&[column("a", extra)], "");
        let table = TableChange::read(&text).expect("a change").table.expect("a table");
        let column = &table.columns[0];
        assert_eq!((column.length, column.scale, column.native_type), (None, None, None));
        assert_eq!((column.comment.as_deref(), column.type_name.as_deref()), (None, Some("a\"b")));
        assert!(column.enum_values.is_none() && table.keys.is_empty());
    }

    #[test]
    fn columns_that_differ_only_by_case_replace_the_first() {
        let columns = [column("a", ""), column("b", ""), column("A", r#","length":3"#)];
        let text = change(&columns, r#""B""#);
        let table = TableChange::read(&text).expect("a change").table.expect("a table");
        let names =
            table.columns.iter().map(|column| (&*column.name, column.position, column.length));
        assert!(names.eq([("A", 1, Some(3)), ("b", 2, None)]));
        assert_eq!((table.key(0), table.key(1)), (None, Some(0)));
    }

    #[test]
    fn invalid_changes_are_refused() {
        let unknown_key = change(&[column("a", "")], r#""b""#);
        let no_optional = change(&[r#"{"name":"a","jdbcType":4,"position":1,"autoIncremented":false,"generated":false}"#.into()], "");
        let float_type =
            change(&[column("a", "").replace(r#""jdbcType":4"#, r#""jdbcType":4.0"#)], "");
        let texts = [
            unknown_key.as_str(),
            &no_optional,
            &float_type,
            r#"{"type":"ALTER","id":"s.t"}"#,
            r#"{"type":"alter","id":"s.t","table":{"columns":[],"primaryKeyColumnNames":[]}}"#,
            r#"{"type":"DROP","id":""}"#,
            r#"{"type":"DROP","id":"s.t","previousId":null}"#,
            r#"{"type":"DROP","id":"a..b"}"#,
            r#"{"type":"CREATE","id":"s.t","table":{"columns":[]}}"#,
        ];
        for text in texts {
            assert!(TableChange::read(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_drop_needs_no_table() {
        let change = TableChange::read(r#"{"type":"DROP","id":"d.s.t","previousId":"s.u"}"#);
        let change = change.expect("a change");
        assert!(change.table.is_none());
        assert_eq!(change.id.to_string(), "d.s.t");
        assert_eq!(change.id.names(), None);
        let previous = TableId { catalog: None, schema: Some("s".into()), table: "u".into() };
        assert_eq!(change.previous, Some(previous));
    }

    #[test]
    fn names_are_compared_like_java_equals_ignore_case() {
        assert!(same_name("ID", "id") && !same_name("Straße", "STRASSE") && !same_name("ab", "a"));
        assert!(same_name("İD", "id") && same_name("ıd", "ID") && same_name("µ", "μ"));
        assert!(same_name("ǅ", "ǆ") && same_name("\u{1f80}", "\u{1f88}"));
        assert!(!same_name("\u{a7cb}", "\u{264}") && !same_name("\u{10d50}", "\u{10d70}"));
        assert!(!same_name("\u{1c89}", "\u{1c8a}") && !same_name("\u{1df40}", "\u{1df41}"));
    }

    #[test]
    fn editor_names_are_compared_like_java_to_lower_case() {
        assert!(same_lowercase("ID", "id") && same_lowercase("ΟΔΟΣ", "οδος"));
        assert!(
            !same_lowercase("İD", "id") && !same_lowercase("ıd", "ID") && !same_lowercase("µ", "μ")
        );
    }

    #[test]
    fn table_ids_follow_java_parsing() {
        let ids = [" s1 . a ", r#""s.1"."a""b""#, "d.s.t.x", "a..b", r#""open"#, "s 1.a"];
        let expected = [Some("s1.a"), Some(r#"s.1.a"b"#), Some("d.s.t"), None, None, None];
        assert_eq!(ids.map(|id| table_id(id).ok()), expected.map(|id| id.map(String::from)));
        let ids = [r#"s"1.a"#, r#""".a"#, "`s`.'a'", "a."];
        let expected = [Some(r#"s"1.a"#), Some(".a"), Some("s.a"), None];
        assert_eq!(ids.map(|id| table_id(id).ok()), expected.map(|id| id.map(String::from)));
        let errors = ["a..b", ".a", "s 1.a", r#""open"#, "a.", " "].map(|id| table_id(id).err());
        let errors = errors.map(|error| error.map(|error| error.to_string()));
        let expected = [
            "Unexpected input: .",
            "Unexpected input: .",
            "Unexpected input: 1",
            r#"Invalid identifier: "open"#,
            "Invalid identifier: a.",
            "Invalid identifier:  ",
        ];
        assert_eq!(errors, expected.map(|text| Some(text.to_owned())));
        let one = TableId::parse("t").expect("an id");
        assert_eq!((one.names(), one.to_string()), (None, "t".into()));
    }
}

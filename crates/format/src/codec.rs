use std::borrow::Cow;
use std::io::Write;
use std::sync::LazyLock;

use arrayvec::ArrayVec;
use regex::Regex;
use rivule_config::{Properties, any_case, fields, flag, ignored_option, java_trim};
use rivule_core::{Decimals, Form, JsonOptions, Schema, Type, java_utf8};
use serde::{Deserialize, Serialize};
use serde_avro_fast::schema::SchemaMut;
use serde_avro_fast::ser::SerializerConfig;
use serde_json::Value;

use super::avro;
use super::cloud::{Cloud, CloudSettings, Serializer as CloudSerializer};
use super::proto::Root;
use super::protobuf;
use super::registry::{Apicurio, Auth, IfExists, Registry, Role, Secret, Token};
use super::text;
use super::written::Written;
use super::{DECIMAL, Error};

static DECIMAL_TAG: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(r#""logicalType":"decimal",|,"scale":-[0-9]+|"scale":-[0-9]+,"#).ok()
});
const MAGIC: u8 = 0;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    #[default]
    Json,
    JsonByteArray,
    SimpleString,
    Binary,
    Avro,
    Protobuf,
    CloudEvents,
}

#[derive(Debug, Deserialize)]
pub struct Settings {
    #[serde(default, rename = "")]
    encoding: Encoding,
    #[serde(rename = ".schemas.enable", default = "enabled", deserialize_with = "flag")]
    schemas: bool,
    #[serde(rename = ".schemas.cache.size", default)]
    _cache: Option<u32>,
    #[serde(rename = ".json.schemas.cache.size", default)]
    _cloud_cache: Option<u32>,
    #[serde(rename = ".decimal.format", default)]
    decimals: Option<Box<str>>,
    #[serde(rename = ".replace.null.with.default", default)]
    replaces_null: Option<Box<str>>,
    #[serde(rename = ".json.decimal.format", default)]
    ce_decimals: Option<Box<str>>,
    #[serde(rename = ".json.replace.null.with.default", default)]
    ce_replaces_null: Option<Box<str>>,
    #[serde(rename = ".json.converter.type", default)]
    ce_converter: Option<Box<str>>,
    #[serde(rename = ".delegate.converter.type.decimal.format", default)]
    delegate_decimals: Option<Box<str>>,
    #[serde(rename = ".delegate.converter.type.replace.null.with.default", default)]
    delegate_replaces_null: Option<Box<str>>,
    #[serde(rename = ".schema.registry.url")]
    registry: Option<String>,
    #[serde(rename = ".apicurio.registry.url")]
    apicurio: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.auto-register")]
    auto_register: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.auto-register.if-exists")]
    if_exists: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.find-latest")]
    find_latest: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.artifact.group-id")]
    group: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.artifact.artifact-id")]
    artifact: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.use-id")]
    use_id: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.canonicalize")]
    canonical: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.auth.username")]
    username: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.auth.password")]
    password: Option<Secret>,
    #[serde(rename = ".apicurio.registry.auth.service.token.endpoint")]
    endpoint: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.auth.client.id")]
    client: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.auth.client.secret")]
    secret: Option<Secret>,
    #[serde(rename = ".apicurio.registry.auth.client.scope")]
    scope: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.headers.enabled")]
    headers: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.headers.key.globalid.name")]
    key_global: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.headers.value.globalid.name")]
    value_global: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.headers.key.contentid.name")]
    key_content: Option<Box<str>>,
    #[serde(rename = ".apicurio.registry.headers.value.contentid.name")]
    value_content: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.url")]
    ce_apicurio: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.auto-register")]
    ce_auto_register: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.auto-register.if-exists")]
    ce_if_exists: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.find-latest")]
    ce_find_latest: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.artifact.group-id")]
    ce_group: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.artifact.artifact-id")]
    ce_artifact: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.use-id")]
    ce_use_id: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.canonicalize")]
    ce_canonical: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.auth.username")]
    ce_username: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.auth.password")]
    ce_password: Option<Secret>,
    #[serde(rename = ".avro.apicurio.registry.auth.service.token.endpoint")]
    ce_endpoint: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.auth.client.id")]
    ce_client: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.auth.client.secret")]
    ce_secret: Option<Secret>,
    #[serde(rename = ".avro.apicurio.registry.auth.client.scope")]
    ce_scope: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.headers.enabled")]
    ce_headers: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.headers.key.globalid.name")]
    ce_key_global: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.headers.value.globalid.name")]
    ce_value_global: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.headers.key.contentid.name")]
    ce_key_content: Option<Box<str>>,
    #[serde(rename = ".avro.apicurio.registry.headers.value.contentid.name")]
    ce_value_content: Option<Box<str>>,
    #[serde(rename = ".delegate.converter.type")]
    delegate: Option<String>,
    #[serde(
        rename = ".delegate.converter.type.schemas.enable",
        default = "enabled",
        deserialize_with = "flag"
    )]
    delegate_schemas: bool,
    #[serde(rename = ".serializer.type", default, deserialize_with = "any_case_option")]
    ce_serializer: Option<CloudSerializer>,
    #[serde(rename = ".data.serializer.type", default, deserialize_with = "any_case_option")]
    ce_data: Option<CloudSerializer>,
    #[serde(rename = ".json.schemas.enable", default)]
    ce_json_schemas: Option<Box<str>>,
    #[serde(rename = ".avro.schema.registry.url", default)]
    ce_registry: Option<Box<str>>,
    #[serde(rename = ".extension.attributes.enable", default)]
    ce_extensions: Option<Box<str>>,
    #[serde(rename = ".opentelemetry.tracing.attributes.enable", default)]
    ce_tracing: Option<Box<str>>,
    #[serde(rename = ".schema.name.adjustment.mode", default)]
    ce_adjustment: Option<Box<str>>,
    #[serde(rename = ".schema.cloudevents.name", default)]
    ce_name: Option<Box<str>>,
    #[serde(rename = ".schema.data.name.source.header.enable", default)]
    ce_header_name: Option<Box<str>>,
    #[serde(rename = ".metadata.source", default)]
    ce_metadata: Option<Box<str>>,
    #[serde(rename = ".schema.content", default)]
    schema_content: Option<Box<str>>,
    #[serde(rename = ".json.schema.content", default)]
    ce_schema_content: Option<Box<str>>,
    #[serde(rename = ".delegate.converter.type.schema.content", default)]
    delegate_schema_content: Option<Box<str>>,
}

const SCHEMA_CONTENT: &str =
    "Failed to parse schema in converter config due to serialization error: ";
pub const ROLES: [&str; 3] = [".key", ".value", ".header"];

impl Settings {
    pub fn ignore_unknown(properties: &Properties) {
        Self::unknown(properties).for_each(|key| ignored_option("debezium.format", key));
    }

    fn unknown(properties: &Properties) -> impl Iterator<Item = &str> {
        let known = fields::<Self>();
        properties.pairs("debezium.format").map(|(key, _)| key).filter(|key| {
            let own = ROLES.iter().find_map(|role| {
                key.strip_prefix(role).filter(|rest| rest.is_empty() || rest.starts_with('.'))
            });
            let own = own.unwrap_or(key);
            key.starts_with('.') && !known.iter().any(|name| name.eq_ignore_ascii_case(own))
        })
    }
}

fn schema_content(text: Option<&str>, replaces_null: bool) -> Result<(), Error> {
    let Some(text) = text.filter(|text| !text.is_empty()) else { return Ok(()) };
    let node = serde_json::Deserializer::from_str(text).into_iter::<Value>().next().transpose();
    let node = node.map_err(|_| Error::Converter(SCHEMA_CONTENT.into()))?;
    let checked = node.as_ref().map_or(Ok(()), |node| connect_schema(node, replaces_null));
    checked.map_err(|text| Error::Converter(text.into()))
}

fn connect_schema(node: &Value, replaces_null: bool) -> Result<(), Cow<'static, str>> {
    if node.is_null() {
        return Ok(());
    }
    match node.get("type").and_then(Value::as_str) {
        None => return Err("Schema must contain 'type' field".into()),
        Some(
            "boolean" | "int8" | "int16" | "int32" | "int64" | "float" | "double" | "bytes"
            | "string",
        ) => {}
        Some("array") => match node.get("items") {
            None | Some(Value::Null) => {
                return Err("Array schema did not specify the element type".into());
            }
            Some(items) => connect_schema(items, replaces_null)?,
        },
        Some("map") => {
            let keys = node.get("keys").ok_or("Map schema did not specify the key type")?;
            let values = node.get("values").ok_or("Map schema did not specify the value type")?;
            connect_schema(keys, replaces_null)?;
            connect_schema(values, replaces_null)?;
            if keys.is_null() {
                return Err("keySchema cannot be null.".into());
            }
            if values.is_null() {
                return Err("valueSchema cannot be null.".into());
            }
        }
        Some("struct") => {
            let fields = node.get("fields").and_then(Value::as_array);
            let fields = fields.ok_or("Struct schema's \"fields\" argument is not an array.")?;
            let mut names = Vec::with_capacity(fields.len());
            for field in fields {
                let name = field.get("field").and_then(Value::as_str);
                let name = name.ok_or("Struct schema's field name not specified properly")?;
                connect_schema(field, replaces_null)?;
                if name.is_empty() {
                    return Err("fieldName cannot be null.".into());
                }
                if names.contains(&name) {
                    let duplicate = "Cannot create field because of field name duplication";
                    return Err(format!("{duplicate} {name}").into());
                }
                names.push(name);
            }
        }
        Some(other) => return Err(format!("Unknown schema type: {other}").into()),
    }
    let parameters = node.get("parameters").and_then(Value::as_object);
    if parameters.is_some_and(|parameters| parameters.values().any(|value| !value.is_string())) {
        return Err("Schema parameters must have string values.".into());
    }
    super::content::check_default(node, replaces_null)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plain {
    Json { schemas: bool, options: JsonOptions },
    Text,
    Header,
}

#[derive(Debug)]
pub enum Format {
    Plain(Plain),
    Binary(Option<Plain>),
    Avro(Registry),
    Protobuf(Registry),
    CloudEvents(Box<Cloud>),
    Registered(Registry),
}

#[derive(Debug)]
pub struct Headed {
    name: Box<str>,
    id: ArrayVec<u8, 24>,
    encoding: &'static str,
}

#[derive(Debug)]
pub enum Codec {
    Json(JsonOptions),
    JsonSchema(Box<str>, JsonOptions),
    Text,
    Header,
    Raw,
    Avro {
        id: u32,
        schema: Box<serde_avro_fast::Schema>,
        header: Option<Box<Headed>>,
        written: Option<Box<Written>>,
    },
    Protobuf {
        id: u32,
        root: Root,
    },
    Bytes(Box<Self>),
    Null,
}

pub fn json_options(
    decimals: Option<&str>,
    replaces_null: Option<&str>,
) -> Result<JsonOptions, Error> {
    let invalid = |name: &str, value: &str, expected: &str| {
        Error::Converter(
            format!("Invalid value {value} for configuration {name}: {expected}").into(),
        )
    };
    let decimals = match decimals.map(java_trim) {
        None => Decimals::Base64,
        Some(text) if text.eq_ignore_ascii_case("base64") => Decimals::Base64,
        Some(text) if text.eq_ignore_ascii_case("numeric") => Decimals::Numeric,
        Some(text) => {
            let expected = "String must be one of (case insensitive): NUMERIC, BASE64";
            return Err(invalid("decimal.format", text, expected));
        }
    };
    let replaces_null = match replaces_null {
        None => true,
        Some(text) if java_trim(text).eq_ignore_ascii_case("true") => true,
        Some(text) if java_trim(text).eq_ignore_ascii_case("false") => false,
        Some(text) => {
            let expected = "Expected value to be either true or false";
            return Err(invalid("replace.null.with.default", text, expected));
        }
    };
    Ok(JsonOptions { decimals, replaces_null })
}

fn any_case_option<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<CloudSerializer>, D::Error> {
    any_case(deserializer).map(Some)
}

const fn enabled() -> bool {
    true
}

struct ApicurioText<'a> {
    url: Option<&'a str>,
    auto_register: Option<&'a str>,
    if_exists: Option<&'a str>,
    find_latest: Option<&'a str>,
    group: Option<&'a str>,
    artifact: Option<&'a str>,
    use_id: Option<&'a str>,
    canonical: Option<&'a str>,
    username: Option<&'a str>,
    password: Option<&'a str>,
    token: [Option<&'a str>; 4],
    headers: Option<&'a str>,
    names: [Option<&'a str>; 4],
}

fn trimmed(text: Option<&str>) -> Option<&str> {
    text.map(java_trim)
}

fn invalid_boolean(name: &str, value: &str) -> Error {
    Error::ApicurioOption(
        format!(
            "Invalid configuration property value for 'apicurio.registry.{name}'. Expected a boolean-like value, but got a '{value}'."
        )
        .into(),
    )
}

impl ApicurioText<'_> {
    fn registry(self) -> Result<Option<Registry>, Error> {
        let Some(url) = self.url else { return Ok(None) };
        let flag = |value: Option<&str>, name: &str| match value {
            None => Ok(false),
            Some(text) if java_trim(text).eq_ignore_ascii_case("true") => Ok(true),
            Some(text) if java_trim(text).eq_ignore_ascii_case("false") => Ok(false),
            Some(text) => Err(invalid_boolean(name, text)),
        };
        let missing = |text: &str| Error::ApicurioOption(text.into());
        let [endpoint, id, secret, scope] = self.token.map(trimmed);
        let auth = match ([endpoint, id, secret, scope], trimmed(self.username)) {
            ([Some(endpoint), id, secret, scope], _) => {
                let id = id.ok_or_else(|| {
                    missing("Missing registry auth clientId, set apicurio.registry.auth.client.id")
                })?;
                let secret = secret.ok_or_else(|| {
                    missing(
                        "Missing registry auth secret, set apicurio.registry.auth.client.secret",
                    )
                })?;
                Some(Auth::Token(Box::new(Token::new(endpoint, id, secret, scope))))
            }
            (_, Some(user)) => {
                let password = trimmed(self.password).ok_or_else(|| {
                    missing("Missing registry auth password, set apicurio.registry.auth.password")
                })?;
                Some(Auth::Basic(user.into(), password.into()))
            }
            _ => None,
        };
        let global_id = match self.use_id.map(str::trim) {
            None | Some("contentId") => false,
            Some("globalId") => true,
            Some(_) => return Err(Error::Apicurio("use-id")),
        };
        let if_exists = match self.if_exists.map(str::trim) {
            None | Some("FIND_OR_CREATE_VERSION") => IfExists::FindOrCreateVersion,
            Some("FAIL") => IfExists::Fail,
            Some("CREATE_VERSION") => IfExists::CreateVersion,
            Some(_) => return Err(Error::Apicurio("auto-register.if-exists")),
        };
        let headers = flag(self.headers, "headers.enabled")?.then(|| {
            let [key_global, value_global, key_content, value_content] = self.names;
            let named = |name: Option<&str>, default: &str| Box::from(name.unwrap_or(default));
            if global_id {
                [
                    named(key_global, "apicurio.key.globalId"),
                    named(value_global, "apicurio.value.globalId"),
                ]
            } else {
                [
                    named(key_content, "apicurio.key.contentId"),
                    named(value_content, "apicurio.value.contentId"),
                ]
            }
        });
        let apicurio = Apicurio {
            group: self.group.map(Into::into),
            artifact: self.artifact.map(Into::into),
            auto_register: flag(self.auto_register, "auto-register")?,
            if_exists,
            find_latest: flag(self.find_latest, "find-latest")?,
            canonical: flag(self.canonical, "canonicalize")?,
            global_id,
            auth,
            headers,
            header_bytes: false,
            known: std::sync::Mutex::default(),
        };
        Ok(Some(Registry::apicurio(url, apicurio)))
    }
}

impl Settings {
    fn apicurio(&self) -> Result<Option<Registry>, Error> {
        ApicurioText {
            url: self.apicurio.as_deref(),
            auto_register: self.auto_register.as_deref(),
            if_exists: self.if_exists.as_deref(),
            find_latest: self.find_latest.as_deref(),
            group: self.group.as_deref(),
            artifact: self.artifact.as_deref(),
            use_id: self.use_id.as_deref(),
            canonical: self.canonical.as_deref(),
            username: self.username.as_deref(),
            password: self.password.as_ref().map(Secret::expose),
            token: [
                self.endpoint.as_deref(),
                self.client.as_deref(),
                self.secret.as_ref().map(Secret::expose),
                self.scope.as_deref(),
            ],
            headers: self.headers.as_deref(),
            names: [
                self.key_global.as_deref(),
                self.value_global.as_deref(),
                self.key_content.as_deref(),
                self.value_content.as_deref(),
            ],
        }
        .registry()
    }

    fn cloud_apicurio(&self) -> Result<Option<Registry>, Error> {
        ApicurioText {
            url: self.ce_apicurio.as_deref(),
            auto_register: self.ce_auto_register.as_deref(),
            if_exists: self.ce_if_exists.as_deref(),
            find_latest: self.ce_find_latest.as_deref(),
            group: self.ce_group.as_deref(),
            artifact: self.ce_artifact.as_deref(),
            use_id: self.ce_use_id.as_deref(),
            canonical: self.ce_canonical.as_deref(),
            username: self.ce_username.as_deref(),
            password: self.ce_password.as_ref().map(Secret::expose),
            token: [
                self.ce_endpoint.as_deref(),
                self.ce_client.as_deref(),
                self.ce_secret.as_ref().map(Secret::expose),
                self.ce_scope.as_deref(),
            ],
            headers: self.ce_headers.as_deref(),
            names: [
                self.ce_key_global.as_deref(),
                self.ce_value_global.as_deref(),
                self.ce_key_content.as_deref(),
                self.ce_value_content.as_deref(),
            ],
        }
        .registry()
        .map(|registry| {
            registry.map(|mut registry| {
                registry.drop_id_headers();
                registry
            })
        })
    }

    fn cloud(&self) -> CloudSettings {
        let text = |value: &Option<Box<str>>| value.as_deref().map(Into::into);
        CloudSettings {
            json_decimals: text(&self.ce_decimals),
            json_replaces_null: text(&self.ce_replaces_null),
            serializer: self.ce_serializer,
            data: self.ce_data,
            json_schemas: text(&self.ce_json_schemas),
            registry: text(&self.ce_registry),
            extensions: text(&self.ce_extensions),
            tracing: text(&self.ce_tracing),
            adjustment: text(&self.ce_adjustment),
            name: text(&self.ce_name),
            header_name: text(&self.ce_header_name),
            metadata: text(&self.ce_metadata),
            apicurio_url: text(&self.ce_apicurio),
        }
    }

    fn delegate(&self) -> Result<Option<Plain>, Error> {
        Ok(match self.delegate.as_deref() {
            None => None,
            Some("org.apache.kafka.connect.json.JsonConverter") => {
                let options = json_options(
                    self.delegate_decimals.as_deref(),
                    self.delegate_replaces_null.as_deref(),
                )?;
                schema_content(self.delegate_schema_content.as_deref(), options.replaces_null)?;
                Some(Plain::Json { schemas: self.delegate_schemas, options })
            }
            Some("org.apache.kafka.connect.storage.StringConverter") => Some(Plain::Text),
            Some(other) => return Err(Error::Delegate(other.into())),
        })
    }
}

impl Settings {
    #[must_use]
    pub fn without_apicurio(self) -> Self {
        Self { apicurio: None, ..self }
    }

    #[must_use]
    pub const fn keeps_header_bytes(&self) -> bool {
        !matches!(self.encoding, Encoding::Json | Encoding::SimpleString)
    }
}

impl TryFrom<Settings> for Format {
    type Error = Error;

    fn try_from(settings: Settings) -> Result<Self, Error> {
        let apicurio = settings.apicurio()?;
        let plain_json = matches!(settings.encoding, Encoding::Json | Encoding::JsonByteArray)
            && settings.apicurio.is_none();
        let options = if plain_json {
            json_options(settings.decimals.as_deref(), settings.replaces_null.as_deref())?
        } else {
            JsonOptions::KAFKA
        };
        if !plain_json && (settings.decimals.is_some() || settings.replaces_null.is_some()) {
            tracing::warn!(
                "decimal.format and replace.null.with.default are ignored with this format"
            );
        }
        let registry = |name| {
            if let Some(apicurio) = apicurio {
                return Ok(apicurio);
            }
            let url = settings.registry.as_deref().ok_or(Error::NoRegistry(name))?;
            Ok::<_, Error>(Registry::new(url))
        };
        Ok(match settings.encoding {
            Encoding::Json | Encoding::JsonByteArray if settings.apicurio.is_some() => {
                Self::Registered(registry("json")?)
            }
            Encoding::Json | Encoding::JsonByteArray => {
                schema_content(settings.schema_content.as_deref(), options.replaces_null)?;
                Self::Plain(Plain::Json { schemas: settings.schemas, options })
            }
            Encoding::SimpleString => Self::Plain(Plain::Text),
            Encoding::Binary => Self::Binary(settings.delegate()?),
            Encoding::Avro => Self::Avro(registry("avro")?),
            Encoding::Protobuf => {
                let url = settings.registry.as_deref().ok_or(Error::NoRegistry("protobuf"))?;
                Self::Protobuf(Registry::new(url))
            }
            Encoding::CloudEvents => {
                if settings.ce_converter.is_some() {
                    tracing::warn!(
                        "json.converter.type has no effect on CloudEvents, as in Debezium"
                    );
                }
                if settings.ce_serializer.unwrap_or(CloudSerializer::Json) == CloudSerializer::Json
                {
                    let options = json_options(None, settings.ce_replaces_null.as_deref())?;
                    schema_content(settings.ce_schema_content.as_deref(), options.replaces_null)?;
                }
                let cloud = Cloud::new(settings.cloud(), settings.cloud_apicurio()?)?;
                Self::CloudEvents(Box::new(cloud))
            }
        })
    }
}

impl Plain {
    fn codec(self, schema: &Schema<'_>) -> Result<Codec, Error> {
        Ok(match self {
            Self::Text => Codec::Text,
            Self::Header => Codec::Header,
            Self::Json { schemas: false, options } => Codec::Json(options),
            Self::Json { schemas: true, options } => {
                let schema = text::json_text(&schema.shown(options.decimals), text::NESTING - 1)?;
                Codec::JsonSchema(format!(r#"{{"schema":{schema},"payload":"#).into(), options)
            }
        })
    }
}

impl Format {
    #[must_use]
    pub const fn with_header_bytes(mut self, kept: bool) -> Self {
        if let (true, Self::Avro(registry)) = (kept, &mut self) {
            registry.keep_header_bytes();
        }
        self
    }

    #[must_use]
    pub const fn depends_on_schema(&self) -> bool {
        !matches!(self, Self::Plain(Plain::Json { schemas: false, .. }))
    }

    #[must_use]
    pub const fn writes_null(&self) -> bool {
        matches!(
            self,
            Self::Plain(Plain::Json { .. })
                | Self::Binary(Some(Plain::Json { .. }))
                | Self::Registered(_)
        )
    }

    pub async fn codec(
        &self,
        topic: &str,
        role: Role,
        schema: &Schema<'_>,
    ) -> Result<Codec, Error> {
        match self {
            Self::Plain(plain) => plain.codec(schema),
            Self::Binary(_)
                if schema.r#type == Type::Bytes && schema.name.as_deref() != Some(DECIMAL) =>
            {
                Ok(Codec::Raw)
            }
            Self::Binary(delegate) if schema.r#type == Type::Bytes => {
                Ok(Codec::Bytes(Box::new(delegate.ok_or(Error::NoDelegate)?.codec(schema)?)))
            }
            Self::Binary(delegate) => delegate.ok_or(Error::NoDelegate)?.codec(schema),
            Self::Avro(registry) => match avro(registry, topic, role, schema).await?.0 {
                Codec::Avro { id, schema, written, .. } => {
                    let header = registry.id_header(role).map(|name| {
                        let encoding = match role {
                            Role::Key => "apicurio.key.encoding",
                            Role::Value => "apicurio.value.encoding",
                        };
                        let id = header_id(id, registry.keeps_header_bytes());
                        Box::new(Headed { name: name.into(), id, encoding })
                    });
                    Ok(Codec::Avro { id, schema, header, written })
                }
                other => Ok(other),
            },
            Self::Protobuf(registry) => {
                let root = Root::try_from(schema)?;
                let text = root.to_string();
                let id = registry.register(topic, role, "PROTOBUF", &text).await?;
                Ok(Codec::Protobuf { id, root })
            }
            Self::CloudEvents(_) => Ok(Codec::Null),
            Self::Registered(registry) => {
                let text = text::json_text(schema, text::NESTING)?;
                let id = registry.register(topic, role, "KCONNECT", &text).await?;
                let prefix = format!(r#"{{"schemaId":{id},"payload":"#).into();
                Ok(Codec::JsonSchema(prefix, JsonOptions::KAFKA))
            }
        }
    }
}

impl Codec {
    #[must_use]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    #[must_use]
    pub const fn writes_null(&self) -> bool {
        matches!(self, Self::Json(_) | Self::JsonSchema(..))
    }

    pub fn headers(&self) -> impl Iterator<Item = (&str, &[u8])> {
        let header = match self {
            Self::Avro { header: Some(header), .. } => Some(&**header),
            _ => None,
        };
        header.into_iter().flat_map(|Headed { name, id, encoding }| {
            [(&**name, &id[..]), (*encoding, &b"BINARY"[..])]
        })
    }

    pub fn encode<T: Serialize>(
        &self,
        view: impl FnOnce(Form) -> T,
        out: &mut Vec<u8>,
    ) -> Result<(), Error> {
        if let Self::Bytes(inner) = self {
            return inner.encode(view, out);
        }
        let value = &view(match self {
            Self::Json(options) | Self::JsonSchema(_, options) => Form::Text(*options),
            Self::Text | Self::Header => Form::String,
            Self::Protobuf { .. } => Form::Proto,
            Self::Raw | Self::Avro { .. } | Self::Bytes(_) | Self::Null => Form::Binary,
        });
        match self {
            Self::Json(_) => text::write_json(value, out)?,
            Self::JsonSchema(prefix, _) => {
                out.extend_from_slice(prefix.as_bytes());
                text::json_within(value, &mut *out, text::NESTING - 1)?;
                out.push(b'}');
            }
            Self::Text => text::encode(value, out)?,
            Self::Header => text::encode_header(value, out)?,
            Self::Raw => protobuf::raw(value, out)?,
            Self::Avro { id, schema, header, written } => {
                if header.is_none() {
                    frame(out, *id);
                }
                let start = out.len();
                let mut config = SerializerConfig::new(schema);
                serde_avro_fast::to_datum(
                    value,
                    out.by_ref(),
                    config.allow_slow_sequence_to_bytes(),
                )?;
                if let Some(written) = written {
                    written.rewrite(out, start)?;
                }
            }
            Self::Protobuf { id, root } => {
                frame(out, *id);
                protobuf::encode(root, value, out)?;
            }
            Self::Bytes(_) | Self::Null => {}
        }
        Ok(())
    }
}

pub async fn avro(
    registry: &Registry,
    topic: &str,
    role: Role,
    schema: &Schema<'_>,
) -> Result<(Codec, u32), Error> {
    registered(registry, topic, role, &avro::schema_text(schema)?).await
}

pub async fn registered(
    registry: &Registry,
    topic: &str,
    role: Role,
    text: &str,
) -> Result<(Codec, u32), Error> {
    let schema = Box::new(nodes(text)?.freeze()?);
    let (id, latest) = registry.lookup(topic, role, "AVRO", text).await?;
    let written = match latest {
        Some(latest) => Written::new(nodes(text)?, nodes(&latest)?, &latest).map(Box::new),
        None => None,
    };
    Ok((Codec::Avro { id, schema, header: None, written }, id))
}

fn nodes(text: &str) -> Result<SchemaMut, Error> {
    let plain = DECIMAL_TAG.as_ref().map_or(Cow::Borrowed(text), |tag| tag.replace_all(text, ""));
    Ok(plain.parse()?)
}

fn header_id(id: u32, bytes: bool) -> ArrayVec<u8, 24> {
    let id = u64::from(id).to_be_bytes();
    let mut text = ArrayVec::new();
    if bytes {
        text.extend(id);
    } else {
        java_utf8(&id, |part| text.extend(part.iter().copied()));
    }
    text
}

fn frame(out: &mut Vec<u8>, id: u32) {
    out.push(MAGIC);
    out.extend_from_slice(&id.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::error::Error as StdError;

    use allocation_counter::measure;
    use chrono::NaiveDate;
    use rivule_core::{
        Blob, Decimals, Form, JsonOptions, Moment, RawBytes, Scaled, Schema, Structure, Structured,
        Type,
    };
    use serde::Serialize;

    use super::{
        ApicurioText, Codec, DECIMAL, Error, Format, Headed, Plain, Root, Settings, header_id,
    };
    use crate::avro::{self, Names};
    use crate::registry::Role;

    fn settings(entries: &[(&str, &str)]) -> Result<Settings, serde_json::Error> {
        let map = entries.iter().map(|&(key, value)| (key.into(), value.into()));
        serde_json::from_value(serde_json::Value::Object(map.collect()))
    }

    struct Nest(usize);

    impl Serialize for Nest {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap as _;
            rivule_core::deep(|| match self.0 {
                0 => serializer.serialize_i32(1),
                depth => {
                    let mut map = serializer.serialize_map(Some(1))?;
                    map.serialize_entry("a", &Self(depth - 1))?;
                    map.end()
                }
            })
        }
    }

    fn nested(depth: usize) -> Schema<'static> {
        (0..depth).fold(Schema::from(Type::Int32).optional(), |inner, level| {
            Schema { name: Some(format!("n{level}").into()), ..Type::Struct.into() }
                .field("a", inner)
                .optional()
        })
    }

    #[test]
    fn deep_values_follow_the_nesting_limits_of_java() -> Result<(), Box<dyn StdError>> {
        let mut out = Vec::new();
        let json = Codec::Json(JsonOptions::KAFKA);
        json.encode(|_| Nest(1000), &mut out)?;
        assert_eq!((out.len(), out.get(4995..5003)), (6001, Some(&b"{\"a\":1}}"[..])));
        assert!(json.encode(|_| Nest(1001), &mut Vec::new()).is_err());
        let schemas = Plain::Json { schemas: true, options: JsonOptions::KAFKA };
        let codec = schemas.codec(&nested(400))?;
        out.clear();
        codec.encode(|_| Nest(400), &mut out)?;
        assert!(out.starts_with(br#"{"schema":{"type":"struct","fields":[{"type":"struct","#));
        assert!(schemas.codec(&nested(600)).is_err());
        let enveloped = Codec::JsonSchema(r#"{"schema":{},"payload":"#.into(), JsonOptions::KAFKA);
        assert!(enveloped.encode(|_| Nest(999), &mut Vec::new()).is_ok());
        assert!(enveloped.encode(|_| Nest(1000), &mut Vec::new()).is_err());
        let schema = nested(1000);
        let root = Root::try_from(&schema)?;
        assert!(root.to_string().contains("message n0 {"));
        let protobuf = Codec::Protobuf { id: 5, root };
        out.clear();
        protobuf.encode(|_| Nest(1000), &mut out)?;
        assert_eq!(out.len(), 6 + 128 + 936 * 3);
        assert!(matches!(avro::schema_text(&schema), Err(Error::AvroDepth(64))));
        assert!(avro::schema_text(&nested(63)).is_ok());
        Ok(())
    }

    #[test]
    fn unknown_format_options_are_listed_once() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.format.value=json\ndebezium.format.value.schemas.enable=false\n\
                    debezium.format.schemas.enable=false\ndebezium.format.key.Other=1\n\
                    debezium.format.x=1\ndebezium.format.header.schema.content={}\n\
                    debezium.format.keyx=1\ndebezium.format.apicurio.registry.headers.key.globalId.name=g";
        let properties = rivule_config::Properties::parse(text)?;
        let unknown: Vec<_> = Settings::unknown(&properties).collect();
        assert_eq!(unknown, [".key.Other", ".x", ".keyx"]);
        let value: Settings =
            properties.layered("debezium.format", "debezium.format.value", &super::ROLES)?;
        assert_eq!(value.key_global.as_deref(), Some("g"));
        assert!(value.schema_content.is_none());
        let bare = rivule_config::Properties::parse("debezium.format=avro")?;
        let value: Settings =
            bare.layered("debezium.format", "debezium.format.value", &super::ROLES)?;
        assert_eq!(value.encoding, super::Encoding::Json);
        Ok(())
    }

    #[test]
    fn schema_content_defaults_are_checked_like_kafkas_json_converter() {
        for line in include_str!("../data/defaults.tsv").lines() {
            let (content, java) = line.split_once('\t').unwrap_or((line, ""));
            let expected = java.split_once(": ").map(|(_, message)| message);
            let checked =
                super::schema_content(Some(content), true).err().map(|error| error.to_string());
            assert_eq!(checked.as_deref(), expected, "{content}");
        }
        let kept = r#"{"type":"array","items":{"type":"int32","default":7},"default":[null]}"#;
        let checked = super::schema_content(Some(kept), false).err().map(|error| error.to_string());
        assert_eq!(checked.as_deref(), Some("Invalid null value for required INT32 field"));
    }

    #[test]
    fn schema_content_is_checked_like_kafkas_json_converter() -> Result<(), Box<dyn StdError>> {
        let failure = |entries: &[(&str, &str)]| -> Result<Option<String>, Box<dyn StdError>> {
            Ok(Format::try_from(settings(entries)?).err().map(|error| error.to_string()))
        };
        let plain = |content: &str| failure(&[("", "json"), (".schema.content", content)]);
        let valid = r#"{"type":"struct","fields":[{"field":"a","type":"map","keys":{"type":"string"},"values":{"type":"array","items":{"type":"int32"}}}],"parameters":{"p":"v"}}"#;
        let trailing = format!("{valid} x");
        for fine in ["", "null", valid, &trailing] {
            assert_eq!(plain(fine)?, None, "{fine}");
        }
        let cases = [
            ("{", "Failed to parse schema in converter config due to serialization error: "),
            ("{}", "Schema must contain 'type' field"),
            (r#"{"type":1}"#, "Schema must contain 'type' field"),
            (r#"{"type":"date"}"#, "Unknown schema type: date"),
            (r#"{"type":"array"}"#, "Array schema did not specify the element type"),
            (r#"{"type":"array","items":null}"#, "Array schema did not specify the element type"),
            (
                r#"{"type":"map","values":{"type":"string"}}"#,
                "Map schema did not specify the key type",
            ),
            (
                r#"{"type":"map","keys":null,"values":{"type":"string"}}"#,
                "keySchema cannot be null.",
            ),
            (r#"{"type":"map","keys":null}"#, "Map schema did not specify the value type"),
            (
                r#"{"type":"map","keys":{"type":"string"},"values":null}"#,
                "valueSchema cannot be null.",
            ),
            (
                r#"{"type":"struct","fields":[{"field":"","type":"string"}]}"#,
                "fieldName cannot be null.",
            ),
            (
                r#"{"type":"map","keys":{"type":"string"}}"#,
                "Map schema did not specify the value type",
            ),
            (r#"{"type":"struct"}"#, "Struct schema's \"fields\" argument is not an array."),
            (
                r#"{"type":"struct","fields":[{"type":"string"}]}"#,
                "Struct schema's field name not specified properly",
            ),
            (r#"{"type":"struct","fields":[{"field":"a","type":"x"}]}"#, "Unknown schema type: x"),
            (
                r#"{"type":"struct","fields":[{"field":"a","type":"string"},{"field":"a","type":"string"}]}"#,
                "Cannot create field because of field name duplication a",
            ),
            (
                r#"{"type":"string","parameters":{"p":1}}"#,
                "Schema parameters must have string values.",
            ),
        ];
        for (content, message) in cases {
            assert_eq!(plain(content)?.as_deref(), Some(message), "{content}");
        }
        let cloud = |entries: &[(&str, &str)]| {
            failure(&[&[("", "cloudevents"), (".json.schema.content", "{")], entries].concat())
        };
        assert!(cloud(&[])?.is_some());
        assert_eq!(
            cloud(&[
                (".serializer.type", "avro"),
                (".data.serializer.type", "avro"),
                (".avro.schema.registry.url", "http://r")
            ])?,
            None
        );
        let binary = [
            ("", "binary"),
            (".delegate.converter.type", "org.apache.kafka.connect.json.JsonConverter"),
        ];
        assert!(
            failure(&[&binary[..], &[(".delegate.converter.type.schema.content", "{}")]].concat())?
                .is_some()
        );
        assert_eq!(failure(&[("", "simplestring"), (".schema.content", "{")])?, None);
        Ok(())
    }

    #[test]
    fn json_converter_options_follow_kafka() -> Result<(), Box<dyn StdError>> {
        let numeric = JsonOptions { decimals: Decimals::Numeric, replaces_null: false };
        let format = Format::try_from(settings(&[
            ("", "json"),
            (".decimal.format", " Numeric "),
            (".replace.null.with.default", " FALSE"),
        ])?)?;
        assert!(
            matches!(format, Format::Plain(Plain::Json { schemas: true, options }) if options == numeric)
        );
        let schema = Schema::logical(Type::Bytes, DECIMAL).parameter("scale", "2").optional();
        let schema = Schema { default: serde_json::value::to_raw_value("BM4=").ok(), ..schema };
        let codec = Plain::Json { schemas: true, options: numeric }.codec(&schema)?;
        let mut out = Vec::new();
        let mut seen = None;
        codec.encode(|form| seen = Some(form), &mut out)?;
        assert_eq!(seen, Some(Form::Text(numeric)));
        assert!(str::from_utf8(&out)?.contains(r#""default":12.30}"#), "{out:?}");
        let delegate = Format::try_from(settings(&[
            ("", "binary"),
            (".delegate.converter.type", "org.apache.kafka.connect.json.JsonConverter"),
            (".delegate.converter.type.decimal.format", "NUMERIC"),
        ])?)?;
        let expected = JsonOptions { replaces_null: true, ..numeric };
        assert!(
            matches!(delegate, Format::Binary(Some(Plain::Json { options, .. })) if options == expected)
        );
        for (key, value, message) in [
            (
                ".decimal.format",
                "foo",
                "Invalid value foo for configuration decimal.format: String must be one of (case insensitive): NUMERIC, BASE64",
            ),
            (
                ".replace.null.with.default",
                "yes",
                "Invalid value yes for configuration replace.null.with.default: Expected value to be either true or false",
            ),
        ] {
            let failed = Format::try_from(settings(&[("", "json"), (key, value)])?);
            assert_eq!(failed.err().map(|error| error.to_string()).as_deref(), Some(message));
        }
        let avro = Format::try_from(settings(&[
            ("", "avro"),
            (".schema.registry.url", "http://r"),
            (".decimal.format", "x"),
        ])?);
        assert!(avro.is_ok());
        let spaced =
            Format::try_from(settings(&[("", "json"), (".replace.null.with.default", " yes ")])?);
        assert!(
            spaced
                .err()
                .is_some_and(|error| error.to_string().starts_with("Invalid value  yes  for"))
        );
        let cloud = Format::try_from(settings(&[
            ("", "cloudevents"),
            (".json.decimal.format", "numeric"),
            (".json.converter.type", "not a type"),
        ])?)?;
        assert!(matches!(cloud, Format::CloudEvents(_)));
        assert!(
            Format::try_from(settings(&[("", "cloudevents"), (".json.decimal.format", "x")])?)
                .is_err()
        );
        Ok(())
    }

    #[derive(Serialize)]
    struct Event {
        id: i64,
        text: Option<&'static str>,
        tags: [&'static str; 2],
        raw: &'static [u8],
    }

    #[derive(Serialize)]
    struct Moments {
        d: i64,
        t: i64,
        s: i64,
    }

    #[derive(Serialize)]
    struct Entry {
        key: i16,
        value: f64,
    }

    #[derive(Serialize)]
    struct Sparse {
        v: [Entry; 1],
        w: [Entry; 0],
    }

    const EVENT: Event = Event { id: 300, text: Some("abc"), tags: ["x", "y"], raw: &[1, 2] };

    fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "a.Event")
            .field("id", Schema::from(Type::Int64))
            .field("text", Schema::from(Type::String).optional())
            .field("tags", Schema::array(Type::String.into()))
            .field("raw", Schema::from(Type::Bytes))
    }

    fn check(codec: &Codec, expected: &[u8]) -> Result<(), Box<dyn StdError>> {
        let mut out = Vec::with_capacity(256);
        let mut result = Ok(());
        let heap = measure(|| result = codec.encode(|_| EVENT, &mut out));
        result?;
        assert_eq!((out.as_slice(), heap.count_total), (expected, 0));
        Ok(())
    }

    #[test]
    fn avro_follows_the_specification_without_heap() -> Result<(), Box<dyn StdError>> {
        let text = Names::default().convert(&schema()).to_string();
        let codec =
            Codec::Avro { id: 5, schema: Box::new(text.parse()?), header: None, written: None };
        check(&codec, b"\0\0\0\0\x05\xd8\x04\x02\x06abc\x04\x02x\x02y\0\x04\x01\x02")
    }

    #[test]
    fn protobuf_follows_the_specification_without_heap() -> Result<(), Box<dyn StdError>> {
        let codec = Codec::Protobuf { id: 5, root: Root::try_from(&schema())? };
        check(&codec, b"\0\0\0\0\x05\0\x08\xac\x02\x12\x03abc\x1a\x01x\x1a\x01y\x22\x02\x01\x02")
    }

    #[test]
    fn avro_marks_connect_temporal_types() -> Result<(), Box<dyn StdError>> {
        let schema = Schema::from(Type::Struct)
            .field("d", Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Date"))
            .field("t", Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Time"))
            .field("s", Schema::logical(Type::Int64, "org.apache.kafka.connect.data.Timestamp"));
        let text = Names::default().convert(&schema).to_string();
        for logical in ["date", "time-millis", "timestamp-millis"] {
            assert!(text.contains(&format!(r#""logicalType":"{logical}""#)), "{text}");
        }
        let codec =
            Codec::Avro { id: 5, schema: Box::new(text.parse()?), header: None, written: None };
        let mut out = Vec::new();
        codec.encode(|_| Moments { d: 1, t: 2, s: 3 }, &mut out)?;
        assert_eq!(out, b"\0\0\0\0\x05\x02\x04\x06");
        Ok(())
    }

    #[test]
    fn avro_writes_maps_with_other_keys_as_entries() -> Result<(), Box<dyn StdError>> {
        let entries = || Schema::map(Type::Int16.into(), Type::Double.into());
        let schema = Schema::from(Type::Struct).field("v", entries()).field("w", entries());
        let text = Names::default().convert(&schema).to_string();
        let entry = r#"{"type":"array","items":{"type":"record","name":"MapEntry","namespace":"io.confluent.connect.avro","fields":[{"name":"key","type":{"type":"int","connect.type":"int16"}},{"name":"value","type":"double"}]}}"#;
        assert!(text.contains(entry), "{text}");
        assert!(text.contains(r#""type":{"type":"array","items":"MapEntry"}"#), "{text}");
        let codec =
            Codec::Avro { id: 5, schema: Box::new(text.parse()?), header: None, written: None };
        let mut out = Vec::new();
        codec.encode(|_| Sparse { v: [Entry { key: 3, value: 1.0 }], w: [] }, &mut out)?;
        assert_eq!(out, b"\0\0\0\0\x05\x02\x06\0\0\0\0\0\0\xf0\x3f\0\0");
        Ok(())
    }

    #[derive(Serialize)]
    struct Mapped {
        hs: Option<Vec<BTreeMap<&'static str, &'static str>>>,
        im: [Entry; 2],
        h: BTreeMap<&'static str, Option<&'static str>>,
    }

    #[test]
    fn protobuf_numbers_map_entries_like_confluent() -> Result<(), Box<dyn StdError>> {
        let maps = Schema::array(Schema::string_map().optional()).optional();
        let schema = Schema::logical(Type::Struct, "x.V")
            .field("hs", maps)
            .field("im", Schema::map(Type::Int16.into(), Type::Double.into()))
            .field("h", Schema::string_map().optional());
        let root = Root::try_from(&schema)?;
        let text = root.to_string();
        for line in [
            "  repeated ConnectDefault1Entry hs = 1;",
            "  repeated ConnectDefault2Entry im = 2;",
            "  repeated ConnectDefault3Entry h = 3;",
            "  message ConnectDefault1Entry {",
            r#"    int32 key = 1 [(confluent.field_meta) = { params: [{ key: "connect.type", value: "int16" }] }];"#,
            "    double value = 2;",
            "  message ConnectDefault3Entry {",
        ] {
            assert!(text.lines().any(|seen| seen == line), "{line}\n{text}");
        }
        let codec = Codec::Protobuf { id: 5, root };
        let im = [Entry { key: 3, value: 1.5 }, Entry { key: 1, value: 2.0 }];
        let h = BTreeMap::from([("a", None), ("", Some("x"))]);
        let mut out = Vec::new();
        codec.encode(|_| Mapped { hs: Some(Vec::new()), im, h }, &mut out)?;
        let java = b"\0\0\0\0\x05\0\x12\x0b\x08\x03\x11\0\0\0\0\0\0\xf8\x3f\x12\x0b\x08\x01\x11\0\0\0\0\0\0\0\x40\x1a\x03\x12\x01x\x1a\x03\x0a\x01a";
        assert_eq!(out, java);
        let im = [Entry { key: 3, value: 1.5 }, Entry { key: 1, value: 2.0 }];
        let hs = Some(vec![BTreeMap::new()]);
        assert!(codec.encode(|_| Mapped { hs, im, h: BTreeMap::new() }, &mut out).is_err());
        Ok(())
    }

    #[derive(Serialize)]
    struct Dated {
        d: Option<Structured>,
    }

    #[test]
    fn structured_temporals_write_int8_fields_without_heap() -> Result<(), Box<dyn StdError>> {
        let schema = Schema::from(Type::Struct).field("d", Structure::Date.schema().optional());
        let text = Names::default().convert(&schema).to_string();
        assert!(text.contains(r#"{"name":"month","type":["null",{"type":"int","connect.type":"int8"}],"default":null}"#), "{text}");
        let date = NaiveDate::from_ymd_opt(2020, 1, 2).ok_or("date")?;
        let event = || Dated {
            d: Some(Structured { structure: Structure::Date, moment: Moment::Date(date.into()) }),
        };
        let avro =
            Codec::Avro { id: 5, schema: Box::new(text.parse()?), header: None, written: None };
        let root = Root::try_from(&schema)?;
        let proto = root.to_string();
        assert!(proto.contains(r#"int32 month = 2 [(confluent.field_meta) = { params: [{ key: "connect.type", value: "int8" }] }];"#), "{proto}");
        let protobuf = Codec::Protobuf { id: 5, root };
        for (codec, expected) in [
            (avro, &b"\0\0\0\0\x05\x02\x02\xc8\x1f\x02\x02\x02\x04\0"[..]),
            (protobuf, b"\0\0\0\0\x05\0\x0a\x07\x08\xe4\x0f\x10\x01\x18\x02"),
        ] {
            let mut out = Vec::with_capacity(64);
            let mut result = Ok(());
            let heap = measure(|| result = codec.encode(|_| event(), &mut out));
            result?;
            assert_eq!((out.as_slice(), heap.count_total), (expected, 0));
        }
        Ok(())
    }

    #[test]
    fn protobuf_wraps_bare_values() -> Result<(), Box<dyn StdError>> {
        let codec = Codec::Protobuf { id: 5, root: Root::try_from(&Schema::from(Type::String))? };
        let mut out = Vec::new();
        codec.encode(|_| "k1", &mut out)?;
        assert_eq!(out, b"\0\0\0\0\x05\x02\x0e\x0a\x02k1");
        let nested = Schema::array(Schema::array(Type::Int32.into()));
        assert!(Root::try_from(&Schema::from(Type::Struct).field("a", nested)).is_err());
        Ok(())
    }

    #[derive(Serialize)]
    struct Hexed {
        id: i32,
        data: rivule_core::HexText<'static>,
    }

    #[test]
    fn protobuf_leaves_out_empty_hex_bytes_like_proto3() -> Result<(), Box<dyn StdError>> {
        let schema = Schema::logical(Type::Struct, "t.Value")
            .field("id", Schema::from(Type::Int32))
            .field("data", Schema::from(Type::Bytes));
        let codec = Codec::Protobuf { id: 5, root: Root::try_from(&schema)? };
        let (empty, full) = (b"\0\0\0\0\x05\0\x08\x02", b"\0\0\0\0\x05\0\x08\x02\x12\x01\xff");
        for (text, java) in [("", &empty[..]), ("ff", &full[..])] {
            let mut out = Vec::new();
            codec.encode(
                |form| Hexed { id: 2, data: rivule_core::HexText { text, form } },
                &mut out,
            )?;
            assert_eq!(out, java);
        }
        Ok(())
    }

    #[derive(Serialize)]
    struct Timed {
        id: i32,
        d: Option<i64>,
        t: i64,
        ts: Option<i64>,
        ds: [i64; 1],
        ts2: Option<i64>,
    }

    fn timed(day: i64, t: i64, ts: Option<i64>) -> Timed {
        Timed { id: 1, d: Some(day), t, ts, ds: [day], ts2: ts.map(|_| -1500) }
    }

    #[test]
    fn protobuf_writes_connect_temporals_as_google_messages() -> Result<(), Box<dyn StdError>> {
        let date = || Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Date");
        let time = || Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Time");
        let stamp = || Schema::logical(Type::Int64, "org.apache.kafka.connect.data.Timestamp");
        let schema = Schema::logical(Type::Struct, "srv.public.t.Value")
            .field("id", Schema::from(Type::Int32))
            .field("d", date().optional())
            .field("t", time())
            .field("ts", stamp().optional())
            .field("ds", Schema::array(date()).optional())
            .field("ts2", stamp().optional());
        let root = Root::try_from(&schema)?;
        let text = root.to_string();
        let head = "syntax = \"proto3\";\npackage srv.public.t;\n\nimport \"google/type/date.proto\";\nimport \"google/type/timeofday.proto\";\nimport \"google/protobuf/timestamp.proto\";\n\nmessage Value {\n  int32 id = 1;\n  google.type.Date d = 2;\n  google.type.TimeOfDay t = 3;\n  google.protobuf.Timestamp ts = 4;\n  repeated google.type.Date ds = 5;\n  google.protobuf.Timestamp ts2 = 6;\n}\n";
        assert_eq!(text, head);
        let codec = Codec::Protobuf { id: 5, root };
        let cases = [
            (
                timed(0, 0, Some(1234)),
                "0801120708b20f100118011a002207080110809dca6f2a0708b20f1001180132 1108feffffffffffffffff011080cab5ee01",
            ),
            (
                timed(19000, 45_296_789, None),
                "0801120708e60f100118081a0c080c1022183820c0de9cf8022a0708e60f10011808",
            ),
            (
                timed(-1, 45_296_789, Some(-86_400_001)),
                "0801120708b10f100c181f1a0c080c1022183820c0de9cf802221108ffdcfaffffffffffff0110c08faedc032a0708b10f100c181f32 1108feffffffffffffffff011080cab5ee01",
            ),
            (
                timed(-719_162, 45_296_789, Some(-719_162 * 86_400_000 + 1234)),
                "080112060801100118031a0c080c1022183820c0de9cf8022210088192b8c398feffffff0110809dca6f2a06080110011803321108feffffffffffffffff011080cab5ee01",
            ),
            (
                timed(-141_427, 45_296_789, None),
                "0801120708ae0c100a180f1a0c080c1022183820c0de9cf8022a0708ae0c100a180f",
            ),
            (
                timed(-719_893, 45_296_789, None),
                "080112060802100118031a0c080c1022183820c0de9cf8022a06080210011803",
            ),
            (timed(2_932_896, 86_400_000, None), "08011207088f4e100c181f1a002a07088f4e100c181f"),
        ];
        for (event, java) in cases {
            let mut out = Vec::new();
            codec.encode(|_| &event, &mut out)?;
            let java = hex::decode(format!("000000000500{}", java.replace(' ', "")))?;
            assert_eq!(out, java);
        }
        let mut out = Vec::new();
        let early =
            codec.encode(|_| timed(-719_528, 0, Some(-719_528 * 86_400_000 + 1234)), &mut out);
        assert_eq!(
            early.map_err(|error| error.to_string()),
            Err("cannot write Protobuf: Timestamp is not valid. See proto definition for valid values. Seconds (-62167219199) must be in range [-62,135,596,800, +253,402,300,799]. Nanos (234000000) must be in range [0, +999,999,999].".into())
        );
        let late = codec.encode(|_| timed(0, 86_400_001, None), &mut out);
        assert_eq!(
            late.map_err(|error| error.to_string()),
            Err("cannot write Protobuf: Time values must use number of millis greater than 0 and less than 86400000".into())
        );
        let pair = Schema::logical(Type::Struct, "a.b.C").field("t", time()).field("x", date());
        let text = Root::try_from(&pair)?.to_string();
        assert!(text.contains("import \"google/type/timeofday.proto\";\nimport \"google/type/date.proto\";\n\nmessage C {"), "{text}");
        for (schema, value, java) in
            [(stamp().optional(), 1234, "00080110809dca6f"), (date(), 1, "0008b20f10011802")]
        {
            let codec = Codec::Protobuf { id: 5, root: Root::try_from(&schema)? };
            let mut out = Vec::new();
            codec.encode(|_| value, &mut out)?;
            assert_eq!(out, hex::decode(format!("0000000005{java}"))?);
        }
        Ok(())
    }

    #[derive(Serialize)]
    struct Priced {
        d: RawBytes<'static>,
    }

    #[test]
    fn protobuf_decimals_carry_the_precision_of_the_value() -> Result<(), Box<dyn StdError>> {
        let decimal = || {
            Schema::logical(Type::Bytes, DECIMAL)
                .parameter("scale", "2")
                .parameter("connect.decimal.precision", "10")
        };
        let bare = Root::try_from(&decimal())?;
        assert_eq!(bare.to_string(), Root::try_from(&Schema::from(Type::Bytes))?.to_string());
        let bare = Codec::Protobuf { id: 5, root: bare };
        let wrapped = Root::try_from(&Schema::from(Type::Struct).field("d", decimal()))?;
        let wrapped = Codec::Protobuf { id: 5, root: wrapped };
        for (bytes, value) in [
            (&[0, 150][..], &b"\x0a\x02\0\x96\x10\x03\x18\x02"[..]),
            (&[0], b"\x0a\x01\0\x10\x01\x18\x02"),
            (&[0xff, 0x6a], b"\x0a\x02\xff\x6a\x10\x03\x18\x02"),
        ] {
            let mut out = Vec::new();
            bare.encode(|form| RawBytes(bytes, form), &mut out)?;
            assert_eq!(out, [&b"\0\0\0\0\x05\0"[..], value].concat());
            out.clear();
            wrapped.encode(|form| Priced { d: RawBytes(bytes, form) }, &mut out)?;
            let length = u8::try_from(value.len())?;
            assert_eq!(out, [&b"\0\0\0\0\x05\0\x0a"[..], &[length], value].concat());
        }
        Ok(())
    }

    #[derive(Serialize)]
    struct Listed {
        n: Scaled,
    }

    #[test]
    fn protobuf_decimals_keep_the_scale_of_the_value_like_protobuf_data()
    -> Result<(), Box<dyn StdError>> {
        let decimal = || Schema::logical(Type::Bytes, DECIMAL).parameter("scale", "0");
        let bare = Codec::Protobuf { id: 5, root: Root::try_from(&decimal())? };
        let wrapped = Root::try_from(&Schema::from(Type::Struct).field("n", decimal()))?;
        let wrapped = Codec::Protobuf { id: 5, root: wrapped };
        let scaled =
            |bytes: &[u8], scale, form| Scaled { value: Blob { bytes: bytes.into(), form }, scale };
        for (bytes, scale, value) in [
            (&[0, 150][..], 2, &b"\x0a\x08\x0a\x02\x00\x96\x10\x03\x18\x02"[..]),
            (&[12], 0, b"\x0a\x05\x0a\x01\x0c\x10\x02"),
            (&[0], 2, b"\x0a\x07\x0a\x01\x00\x10\x01\x18\x02"),
            (&[0x80], 2, b"\x0a\x07\x0a\x01\x80\x10\x03\x18\x02"),
            (&[0x30, 0x39], 3, b"\x0a\x08\x0a\x02\x30\x39\x10\x05\x18\x03"),
        ] {
            let mut out = Vec::new();
            wrapped.encode(|form| Listed { n: scaled(bytes, scale, form) }, &mut out)?;
            assert_eq!(out, [&b"\0\0\0\0\x05\0"[..], value].concat());
        }
        let mut out = Vec::new();
        bare.encode(|form| scaled(&[0, 150], 2, form), &mut out)?;
        assert_eq!(out, b"\0\0\0\0\x05\0\x0a\x02\x00\x96\x10\x03\x18\x02");
        let text =
            Root::try_from(&Schema::from(Type::Struct).field("n", Schema::from(Type::String)))?;
        let text = Codec::Protobuf { id: 5, root: text };
        let failed = text.encode(|form| Listed { n: scaled(&[1], 1, form) }, &mut Vec::new());
        assert!(failed.is_err());
        Ok(())
    }

    #[test]
    fn avro_decimals_with_a_negative_scale_are_plain_bytes_as_avro_ignores_them()
    -> Result<(), Box<dyn StdError>> {
        let decimal = Schema::logical(Type::Bytes, DECIMAL)
            .parameter("scale", "-2")
            .parameter("connect.decimal.precision", "5");
        let text = super::avro::schema_text(&Schema::from(Type::Struct).field("d", decimal))?;
        let schema = Box::new(super::nodes(&text)?.freeze()?);
        let codec = Codec::Avro { id: 5, schema, header: None, written: None };
        let mut out = Vec::new();
        codec.encode(|form| Priced { d: RawBytes(&[123], form) }, &mut out)?;
        assert_eq!(out, b"\0\0\0\0\x05\x02\x7b");
        Ok(())
    }

    #[test]
    fn protobuf_decimals_write_a_negative_scale_like_confluent() -> Result<(), Box<dyn StdError>> {
        let decimal = Schema::logical(Type::Bytes, DECIMAL)
            .parameter("scale", "-2")
            .parameter("connect.decimal.precision", "5");
        let wrapped = Root::try_from(&Schema::from(Type::Struct).field("d", decimal))?;
        assert!(wrapped.to_string().contains(r#""-2""#), "{wrapped}");
        let wrapped = Codec::Protobuf { id: 5, root: wrapped };
        let mut out = Vec::new();
        wrapped.encode(|form| Priced { d: RawBytes(&[123], form) }, &mut out)?;
        let value = b"\x0a\x10\x0a\x01\x7b\x10\x03\x18\xfe\xff\xff\xff\xff\xff\xff\xff\xff\x01";
        assert_eq!(out, [&b"\0\0\0\0\x05\0"[..], value].concat());
        Ok(())
    }

    #[test]
    fn decimal_precision_counts_digits_like_big_decimal() {
        let wide = |digits: &str| {
            let number = num_bigint::BigInt::parse_bytes(digits.as_bytes(), 10).unwrap_or_default();
            crate::protobuf::precision(&number.to_signed_bytes_be())
        };
        for digits in [
            "0",
            "-1",
            "9",
            "10",
            "99999999999999999999999999999999999999",
            "170141183460469231731687303715884105727",
            "-170141183460469231731687303715884105728",
            "340282366920938463463374607431768211456",
            "1000000000000000000000000000000000000000000000000000000000",
            "-999999999999999999999999999999999999999999999999999999999999999999999999",
        ] {
            let expected = digits.trim_start_matches('-').len() as u64;
            assert_eq!(wide(digits), expected, "{digits}");
        }
    }

    fn text(headers: Option<&'static str>, use_id: Option<&'static str>) -> ApicurioText<'static> {
        ApicurioText {
            url: Some("http://registry"),
            auto_register: None,
            if_exists: None,
            find_latest: None,
            group: None,
            artifact: None,
            use_id,
            canonical: None,
            username: None,
            password: None,
            token: [None; 4],
            headers,
            names: [None, Some("own"), None, None],
        }
    }

    #[test]
    fn apicurio_headers_follow_the_id_option() -> Result<(), Box<dyn StdError>> {
        let registry = text(Some("true"), None).registry()?.ok_or("no registry")?;
        let names = (registry.id_header(Role::Key), registry.id_header(Role::Value));
        assert_eq!(names, (Some("apicurio.key.contentId"), Some("apicurio.value.contentId")));
        let registry = text(Some("TRUE"), Some("globalId")).registry()?.ok_or("no registry")?;
        let names = (registry.id_header(Role::Key), registry.id_header(Role::Value));
        assert_eq!(names, (Some("apicurio.key.globalId"), Some("own")));
        let registry = text(None, None).registry()?.ok_or("no registry")?;
        assert_eq!(registry.id_header(Role::Value), None);
        let invalid = "Invalid configuration property value for 'apicurio.registry.headers.enabled'. Expected a boolean-like value, but got a ' yes'.";
        assert!(matches!(
            text(Some(" yes"), None).registry(),
            Err(Error::ApicurioOption(message)) if &*message == invalid
        ));
        let secret =
            ApicurioText { username: Some("u"), password: Some("hunter2"), ..text(None, None) };
        let shown = format!("{:?}", secret.registry()?.ok_or("no registry")?);
        assert!(shown.contains("********") && !shown.contains("hunter2"), "{shown}");
        let unset = ApicurioText { username: Some("u"), ..text(None, None) };
        let missing = "Missing registry auth password, set apicurio.registry.auth.password";
        assert!(matches!(unset.registry(), Err(Error::ApicurioOption(text)) if &*text == missing));
        let token = [Some("http://token"), None, Some("s"), None];
        let client = ApicurioText { username: Some("u"), token, ..text(None, None) };
        let missing = "Missing registry auth clientId, set apicurio.registry.auth.client.id";
        assert!(matches!(client.registry(), Err(Error::ApicurioOption(text)) if &*text == missing));
        let token = [Some("http://token"), Some("c"), Some("s"), None];
        let both = ApicurioText { username: Some("u"), token, ..text(None, None) };
        let shown = format!("{:?}", both.registry()?.ok_or("no registry")?);
        assert!(shown.contains("Token(") && !shown.contains("Basic("), "{shown}");
        let exists = ApicurioText { if_exists: Some("SKIP"), ..text(None, None) };
        assert!(matches!(exists.registry(), Err(Error::Apicurio("auto-register.if-exists"))));
        Ok(())
    }

    #[test]
    fn cloudevents_check_apicurio_headers_enabled_but_write_no_id_headers()
    -> Result<(), Box<dyn StdError>> {
        let cloud = |enabled| {
            settings(&[
                ("", "cloudevents"),
                (".avro.apicurio.registry.url", "http://registry"),
                (".avro.apicurio.registry.headers.enabled", enabled),
                (".avro.apicurio.registry.headers.value.contentid.name", "own"),
            ])
        };
        let registry = cloud("true")?.cloud_apicurio()?.ok_or("no registry")?;
        assert_eq!((registry.id_header(Role::Key), registry.id_header(Role::Value)), (None, None));
        let invalid = "Invalid configuration property value for 'apicurio.registry.headers.enabled'. Expected a boolean-like value, but got a ' yes'.";
        assert!(matches!(
            cloud(" yes")?.cloud_apicurio(),
            Err(Error::ApicurioOption(message)) if &*message == invalid
        ));
        Ok(())
    }

    #[test]
    fn avro_with_apicurio_headers_writes_no_frame() -> Result<(), Box<dyn StdError>> {
        let text = Names::default().convert(&schema()).to_string();
        let name = "apicurio.value.contentId".into();
        let header = Some(Box::new(Headed {
            name,
            id: 5u64.to_be_bytes().into_iter().collect(),
            encoding: "apicurio.value.encoding",
        }));
        let codec = Codec::Avro { id: 5, schema: Box::new(text.parse()?), header, written: None };
        check(&codec, b"\xd8\x04\x02\x06abc\x04\x02x\x02y\0\x04\x01\x02")?;
        let headers = codec.headers().collect::<Vec<_>>();
        let expected = [
            ("apicurio.value.contentId", &[0, 0, 0, 0, 0, 0, 0, 5][..]),
            ("apicurio.value.encoding", b"BINARY"),
        ];
        assert_eq!(headers, expected);
        Ok(())
    }

    #[test]
    fn apicurio_id_headers_become_java_utf8_text_unless_the_header_format_keeps_bytes() {
        assert_eq!(header_id(200, true).as_slice(), [0, 0, 0, 0, 0, 0, 0, 0xc8]);
        let cases = [
            (0xc8, "00000000000000efbfbd"),
            (0xc880, "000000000000c880"),
            (0xe080_ff80, "00000000efbfbdefbfbdefbfbdefbfbd"),
            (0x00f0_9f98, "0000000000efbfbd"),
            (0x00ed_a080, "0000000000efbfbd"),
            (0xf490_8080, "00000000efbfbdefbfbdefbfbdefbfbd"),
            (0xf09f_9880, "00000000f09f9880"),
            (0xf08f_8080, "00000000efbfbdefbfbdefbfbdefbfbd"),
            (0x00e0_a080, "0000000000e0a080"),
            (0xe0a0, "000000000000efbfbd"),
            (0x00e0_8041, "0000000000efbfbdefbfbd41"),
            (0xf090_4180, "00000000efbfbd41efbfbd"),
            (0x00f0_9041, "0000000000efbfbd41"),
            (0xc0af, "000000000000efbfbdefbfbd"),
            (0xf580_8080, "00000000efbfbdefbfbdefbfbdefbfbd"),
            (0xe2, "00000000000000efbfbd"),
            (0xf0, "00000000000000efbfbd"),
            (0xf080, "000000000000efbfbdefbfbd"),
            (0xf09f, "000000000000efbfbd"),
            (0x00e2_828a, "0000000000e2828a"),
            (0x80c2, "000000000000efbfbdefbfbd"),
        ];
        for (id, expected) in cases {
            let text = header_id(id, false);
            let hex = text.iter().fold(String::new(), |hex, byte| format!("{hex}{byte:02x}"));
            assert_eq!(hex, expected, "{id:x}");
        }
    }
}

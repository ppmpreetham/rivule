use std::collections::HashMap;
use std::env::var;
use std::time::{Duration, SystemTime};

use indexmap::IndexMap;
use opentelemetry::propagation::{Injector, TextMapCompositePropagator, TextMapPropagator};
use opentelemetry::trace::{SpanKind, TraceContextExt, Tracer as _, TracerProvider};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{ExporterBuildError, SpanExporter};
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider};
use rivule_config::{Properties, any_case};
use rivule_core::{Scalar, Source};
use serde::Deserialize;
use serde_json::{Map, Value, json, to_value};

use super::Error;
use super::context::Stamp;

const WRITE: &str = "db-log-write";

type Carrier = HashMap<String, String>;
pub type Carried = IndexMap<String, String>;

struct Ordered<'a>(&'a mut Carried);

impl Injector for Ordered<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_owned(), value);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    #[default]
    Properties,
    Json,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivateSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "tracing.span.context.field", default = "context_field")]
    pub field: String,
    #[serde(rename = "tracing.span.context.format", default, deserialize_with = "any_case")]
    pub encoding: Encoding,
    #[serde(rename = "tracing.operation.name", default = "operation")]
    pub operation: String,
    #[serde(rename = "tracing.with.context.field.only", default)]
    only: String,
}

impl ActivateSettings {
    pub fn required(&self) -> bool {
        self.only.trim().eq_ignore_ascii_case("true")
    }
}

pub const HEADERS: [&str; 3] = ["traceparent", "tracestate", "baggage"];

pub fn context<'a>(scalar: Option<&'a Scalar<'_>>) -> Option<&'a str> {
    match scalar {
        Some(Scalar::Text(text)) => Some(text),
        Some(Scalar::Hashed(hex)) => Some(hex.as_str()),
        _ => None,
    }
}

fn context_field() -> String {
    "tracingspancontext".into()
}

fn operation() -> String {
    "debezium-read".into()
}

pub struct Tracer {
    tracer: SdkTracer,
    propagator: TextMapCompositePropagator,
}

impl Encoding {
    fn parse(self, text: &str) -> Result<Carrier, Error> {
        Ok(match self {
            Self::Properties => {
                let properties = Properties::parse(text)?;
                properties.pairs("").map(|(key, value)| (key.into(), value.into())).collect()
            }
            Self::Json => {
                let members = serde_json::from_str::<Map<String, Value>>(text)?;
                let texts = members.into_iter().filter_map(|(key, value)| match value {
                    Value::String(text) => Some((key, text)),
                    _ => None,
                });
                texts.collect()
            }
        })
    }
}

fn start(of: &Value) -> Option<SystemTime> {
    let time = |name: &str| of[name].as_u64();
    let since = time("ts_ns").map(Duration::from_nanos);
    let since = since.or_else(|| time("ts_us").map(Duration::from_micros));
    let since = since.or_else(|| time("ts_ms").map(Duration::from_millis))?;
    SystemTime::UNIX_EPOCH.checked_add(since)
}

fn attributes(of: &Value) -> impl Iterator<Item = KeyValue> {
    of.as_object().into_iter().flatten().filter(|(_, value)| !value.is_null()).map(
        |(name, value)| {
            let name = match name.as_str() {
                "db" => "db.instance".into(),
                "connector" => "db.type".into(),
                "name" => "db.cdc-name".into(),
                name => format!("db.{name}"),
            };
            KeyValue::new(name, value.as_str().map_or_else(|| value.to_string(), Into::into))
        },
    )
}

impl Tracer {
    pub fn from_env() -> Result<Option<Self>, ExporterBuildError> {
        let is = |name, expected| var(name).is_ok_and(|value| value == expected);
        if !is("OTEL_ENABLED", "true") || !is("OTEL_SDK_DISABLED", "false") {
            return Ok(None);
        }
        let exporter = SpanExporter::builder().with_http().build()?;
        let provider = SdkTracerProvider::builder().with_batch_exporter(exporter).build();
        Ok(Some(Self::new(&provider)))
    }

    pub fn new(provider: &SdkTracerProvider) -> Self {
        let propagator = TextMapCompositePropagator::new(vec![
            Box::new(TraceContextPropagator::new()),
            Box::new(BaggagePropagator::new()),
        ]);
        Self { tracer: provider.tracer("rivule"), propagator }
    }

    pub fn carries(
        &self,
        context: Option<&str>,
        encoding: Encoding,
        header: &str,
    ) -> Result<bool, Error> {
        let context = context.map(|text| encoding.parse(text)).transpose()?.unwrap_or_default();
        if header == HEADERS[0] {
            return Ok(true);
        }
        let parent = self.propagator.extract_with_context(&Context::new(), &context);
        let mut headers = Carried::new();
        self.propagator.inject_context(&parent, &mut Ordered(&mut headers));
        Ok(headers.get(header).is_some_and(|value| !value.is_empty()))
    }

    pub fn record<S: Source>(
        &self,
        stamp: &Stamp<S>,
        operation: &str,
        context: Option<&str>,
        encoding: Encoding,
    ) -> Result<Carried, Error> {
        let context = context.map(|text| encoding.parse(text)).transpose()?.unwrap_or_default();
        let parent = self.propagator.extract_with_context(&Context::new(), &context);
        let source = to_value(stamp.source)?;
        let span = |name: &str, of: &Value| {
            let span = self.tracer.span_builder(name.to_owned()).with_kind(SpanKind::Internal);
            match start(of) {
                Some(time) => span.with_start_time(time),
                None => span,
            }
        };
        let write = span(WRITE, &source).with_attributes(attributes(&source));
        let parent = parent.with_span(write.start_with_context(&self.tracer, &parent));
        let times = json!({ "ts_ns": stamp.ts_ns, "ts_us": stamp.ts_us, "ts_ms": stamp.ts_ms });
        let op = json!(stamp.op).as_str().unwrap_or_default().to_owned();
        let time = KeyValue::new("ts_ms", stamp.ts_ms.to_string());
        let read = span(operation, &times).with_attributes([KeyValue::new("op", op), time]);
        drop(read.start_with_context(&self.tracer, &parent));
        let mut headers = Carried::new();
        self.propagator.inject_context(&parent, &mut Ordered(&mut headers));
        headers.retain(|_, value| !value.is_empty());
        Ok(headers)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use rivule_core::{Operation, Schema, Type, source};

    use super::{Encoding, SdkTracerProvider, Stamp, Tracer};

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    source! {
        #[derive(Clone, Copy)]
        pub struct Origin<'a>("test.Source") {
            db: &'a str => Schema::from(Type::String),
            ts_ms: i64 => Schema::from(Type::Int64),
            none: Option<i64> => Schema::from(Type::Int64),
        }
    }

    #[test]
    fn spans_continue_the_trace_of_the_row() -> Result<(), Box<dyn StdError>> {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).build();
        let tracer = Tracer::new(&provider);
        let stamp = Stamp::now(Origin { db: "d", ts_ms: 5, none: None }, Operation::Create);
        let parent = format!("00-{TRACE}-00f067aa0ba902b7-01");
        let properties = format!("#c\ntraceparent={parent}\n");
        let json = format!(r#"{{"traceparent":"{parent}","x":1}}"#);
        for (text, encoding) in [(properties, Encoding::Properties), (json, Encoding::Json)] {
            exporter.reset();
            let headers = tracer.record(&stamp, "read", Some(&text), encoding)?;
            let spans = exporter.get_finished_spans()?;
            let [read, write] = &spans[..] else { return Err("not two spans".into()) };
            assert_eq!((&*read.name, &*write.name), ("read", "db-log-write"));
            assert_eq!(read.parent_span_id, write.span_context.span_id());
            assert_eq!(write.attributes.len(), 2);
            let id = write.span_context.span_id();
            assert_eq!(headers.len(), 1);
            assert_eq!(headers["traceparent"], format!("00-{TRACE}-{id}-01"));
        }
        assert!(tracer.record(&stamp, "read", Some("[]"), Encoding::Json).is_err());
        Ok(())
    }
}

use serde::ser::{Error as _, SerializeMap, SerializeStruct};
use serde::{Serialize, Serializer};

use super::wkb::{Layout, Shaped, Spatial, postgis_srid};
use super::{Blob, Form, HexBytes, HexText, JavaFloat, Schema, Type};

pub const GEOMETRY: &str = "io.debezium.data.geometry.Geometry";
const EWKB_HEADER: usize = 9;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Shape {
    Point = 1,
    LineString = 2,
    Polygon = 3,
}

impl Shape {
    fn wkb(self, points: &[(f64, f64)], form: Form) -> Blob {
        let count = u32::try_from(points.len()).unwrap_or(u32::MAX);
        let (rings, count) = match self {
            Self::Point => (None, None),
            Self::LineString => (None, Some(count)),
            Self::Polygon => (Some(1), Some(count)),
        };
        let header = [self as u32].into_iter().chain(rings).chain(count);
        let points = points.iter().flat_map(|&(x, y)| [x, y]);
        let bytes = [1]
            .into_iter()
            .chain(header.flat_map(u32::to_le_bytes))
            .chain(points.flat_map(f64::to_le_bytes))
            .collect();
        Blob { bytes, form }
    }
}

#[derive(Debug, Serialize)]
pub struct Point {
    x: JavaFloat<f64>,
    y: JavaFloat<f64>,
    wkb: Blob,
    srid: Option<i32>,
}

impl Point {
    #[must_use]
    pub fn new(x: f64, y: f64, form: Form) -> Self {
        Self {
            x: JavaFloat(x, form),
            y: JavaFloat(y, form),
            wkb: Shape::Point.wkb(&[(x, y)], form),
            srid: None,
        }
    }

    #[must_use]
    pub fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "io.debezium.data.geometry.Point")
            .doc("Geometry (POINT)")
            .field("x", Schema::from(Type::Double))
            .field("y", Schema::from(Type::Double))
            .field("wkb", Schema::from(Type::Bytes).optional())
            .field("srid", Schema::from(Type::Int32).optional())
    }
}

#[derive(Debug, Serialize)]
pub struct Circle {
    pub center: Point,
    pub radius: JavaFloat<f64>,
}

impl Circle {
    #[must_use]
    pub fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "io.debezium.data.geometry.Circle")
            .doc("Geometry (CIRCLE)")
            .optional()
            .field("center", Point::schema())
            .field("radius", Schema::from(Type::Double))
    }
}

#[derive(Debug, Serialize)]
pub struct Line {
    pub a: JavaFloat<f64>,
    pub b: JavaFloat<f64>,
    pub c: JavaFloat<f64>,
}

impl Line {
    #[must_use]
    pub fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "io.debezium.data.geometry.Line")
            .doc("Geometry (LINE)")
            .optional()
            .field("a", Schema::from(Type::Double))
            .field("b", Schema::from(Type::Double))
            .field("c", Schema::from(Type::Double))
    }
}

#[derive(Debug, Serialize)]
pub struct Geometry {
    wkb: Blob,
    srid: Option<i32>,
    extensions: Extensions,
}

#[derive(Debug)]
struct Extensions {
    kind: &'static str,
    closed: Option<&'static str>,
    form: Form,
}

impl Serialize for Extensions {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { kind, closed, form } = *self;
        if form == Form::String {
            return match closed {
                Some(closed) => {
                    serializer.collect_str(&format_args!("{{type={kind}, closed={closed}}}"))
                }
                None => serializer.collect_str(&format_args!("{{type={kind}}}")),
            };
        }
        let mut map = serializer.serialize_map(Some(1 + usize::from(closed.is_some())))?;
        let hashed = form == Form::Binary;
        if let Some(closed) = closed.filter(|_| hashed) {
            map.serialize_entry("closed", closed)?;
        }
        map.serialize_entry("type", kind)?;
        if let Some(closed) = closed.filter(|_| !hashed) {
            map.serialize_entry("closed", closed)?;
        }
        map.end()
    }
}

impl Geometry {
    #[must_use]
    pub fn schema() -> Schema<'static> {
        let schema = Schema::logical(Type::Struct, GEOMETRY)
            .doc("Geometry")
            .optional()
            .field("wkb", Schema::from(Type::Bytes))
            .field("srid", Schema::from(Type::Int32).optional())
            .field("extensions", Schema::string_map().optional());
        Schema { version: Some(2), ..schema }
    }

    #[must_use]
    pub fn new(
        kind: &'static str,
        closed: Option<bool>,
        shape: Shape,
        points: &[(f64, f64)],
        form: Form,
    ) -> Self {
        Self {
            wkb: shape.wkb(points, form),
            srid: None,
            extensions: Extensions {
                kind,
                closed: closed.map(|closed| if closed { "true" } else { "false" }),
                form,
            },
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Ewkb<'a> {
    wkb: HexText<'a>,
    srid: Option<i32>,
    extended: bool,
}

impl<'a> Ewkb<'a> {
    #[must_use]
    pub fn parse(text: &'a str, extended: bool, form: Form) -> Option<Self> {
        let valid = text.len() >= EWKB_HEADER * 2
            && text.len().is_multiple_of(2)
            && text.bytes().all(|byte| byte.is_ascii_hexdigit());
        let srid = postgis_srid(text).ok().filter(|_| valid)?;
        Some(Self { wkb: HexText { text, form }, srid, extended })
    }

    #[must_use]
    pub fn schema(extended: bool) -> Schema<'static> {
        if extended {
            return Geometry::schema();
        }
        Schema::logical(Type::Struct, "io.debezium.data.geometry.Geography")
            .doc("Geography")
            .field("wkb", Schema::from(Type::Bytes))
            .field("srid", Schema::from(Type::Int32).optional())
    }
}

impl<'a> Ewkb<'a> {
    fn write<S: Serializer>(&self, serializer: S, wkb: &impl Serialize) -> Result<S::Ok, S::Error> {
        let name = if self.extended { "Geometry" } else { "Geography" };
        let mut shape = serializer.serialize_struct(name, 2 + usize::from(self.extended))?;
        shape.serialize_field("wkb", wkb)?;
        shape.serialize_field("srid", &self.srid)?;
        if self.extended {
            shape.serialize_field("extensions", &None::<()>)?;
        }
        shape.end()
    }

    #[must_use]
    pub const fn reshaped<'s>(self, steps: &'s [Spatial<'s>]) -> Reshaped<'a, 's> {
        Reshaped { ewkb: self, steps }
    }
}

impl Serialize for Ewkb<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.write(serializer, &HexBytes(self.wkb))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Reshaped<'a, 's> {
    ewkb: Ewkb<'a>,
    steps: &'s [Spatial<'s>],
}

impl Serialize for Reshaped<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Ewkb { wkb, srid, .. } = self.ewkb;
        let layout = Layout::new(wkb.text, srid, self.steps).map_err(S::Error::custom)?;
        if layout.unchanged() {
            return self.ewkb.serialize(serializer);
        }
        self.ewkb.write(serializer, &Shaped { layout, form: wkb.form })
    }
}

#[cfg(test)]
mod tests {
    use super::{Ewkb, Form, Geometry, Point, Shape};

    #[test]
    fn point_carries_its_wkb() {
        let json = serde_json::to_string(&Point::new(1.0, 1.0, Form::TEXT)).expect("json");
        assert_eq!(json, r#"{"x":1.0,"y":1.0,"wkb":"AQEAAAAAAAAAAADwPwAAAAAAAPA/","srid":null}"#);
    }

    #[test]
    fn ewkb_carries_its_srid() {
        let json = |text, extended| {
            let ewkb = Ewkb::parse(text, extended, Form::TEXT)?;
            serde_json::to_string(&ewkb).ok()
        };
        let point = "0101000020730C00001C7C613255DE6540787AA52C435C42C0";
        assert_eq!(
            json(point, true).as_deref(),
            Some(r#"{"wkb":"AQEAACBzDAAAHHxhMlXeZUB4eqUsQ1xCwA==","srid":3187,"extensions":null}"#)
        );
        let big = "00000000013FF00000000000003FF0000000000000";
        assert_eq!(
            json(big, false).as_deref(),
            Some(r#"{"wkb":"AAAAAAE/8AAAAAAAAD/wAAAAAAAA","srid":null}"#)
        );
        let empty = "010700000000000000";
        assert_eq!(
            json(empty, true).as_deref(),
            Some(r#"{"wkb":"AQcAAAAAAAAA","srid":null,"extensions":null}"#)
        );
        for broken in ["0107000000000000", "01070000000000000Z", "0107000000000000000"] {
            assert!(json(broken, true).is_none(), "{broken}");
        }
    }

    #[test]
    fn avro_path_extensions_follow_the_java_hash_map_order() {
        for (form, first) in [(Form::Binary, "closed"), (Form::TEXT, "type"), (Form::Proto, "type")]
        {
            let path = Geometry::new("path", Some(true), Shape::LineString, &[(1.0, 2.0)], form);
            let value = serde_json::to_value(&path).expect("json");
            let keys =
                value["extensions"].as_object().map(|map| map.keys().next().map(String::as_str));
            assert_eq!(keys, Some(Some(first)), "{form:?}");
        }
    }

    #[test]
    fn ewkb_prints_a_java_array_in_simple_strings() {
        let ewkb = Ewkb::parse("010700000000000000", false, Form::String).expect("ewkb");
        let text = serde_json::to_string(&ewkb).expect("json");
        assert_eq!(text, r#"{"wkb":"[B@5fb61a39","srid":null}"#);
    }
}

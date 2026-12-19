use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use super::{Blob, Form, Schema, Type};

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
    x: f64,
    y: f64,
    wkb: Blob,
    srid: Option<i32>,
}

impl Point {
    #[must_use]
    pub fn new(x: f64, y: f64, form: Form) -> Self {
        Self { x, y, wkb: Shape::Point.wkb(&[(x, y)], form), srid: None }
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
    pub radius: f64,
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
    pub a: f64,
    pub b: f64,
    pub c: f64,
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
        map.serialize_entry("type", kind)?;
        if let Some(closed) = closed {
            map.serialize_entry("closed", closed)?;
        }
        map.end()
    }
}

impl Geometry {
    #[must_use]
    pub fn schema() -> Schema<'static> {
        let schema = Schema::logical(Type::Struct, "io.debezium.data.geometry.Geometry")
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

#[cfg(test)]
mod tests {
    use super::{Form, Point};

    #[test]
    fn point_carries_its_wkb() {
        let json = serde_json::to_string(&Point::new(1.0, 1.0, Form::Text)).expect("json");
        assert_eq!(json, r#"{"x":1.0,"y":1.0,"wkb":"AQEAAAAAAAAAAADwPwAAAAAAAPA/","srid":null}"#);
    }
}

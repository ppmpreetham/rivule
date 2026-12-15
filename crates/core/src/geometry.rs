use serde::Serialize;

use super::Blob;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Shape {
    Point = 1,
    LineString = 2,
    Polygon = 3,
}

impl Shape {
    fn wkb(self, points: &[(f64, f64)]) -> Blob {
        let count = u32::try_from(points.len()).unwrap_or(u32::MAX);
        let (rings, count) = match self {
            Self::Point => (None, None),
            Self::LineString => (None, Some(count)),
            Self::Polygon => (Some(1), Some(count)),
        };
        let header = [self as u32].into_iter().chain(rings).chain(count);
        let points = points.iter().flat_map(|&(x, y)| [x, y]);
        Blob(
            [1].into_iter()
                .chain(header.flat_map(u32::to_le_bytes))
                .chain(points.flat_map(f64::to_le_bytes))
                .collect(),
        )
    }
}

#[derive(Debug, Serialize)]
pub struct Point {
    x: f64,
    y: f64,
    wkb: Blob,
    srid: Option<i32>,
}

impl From<(f64, f64)> for Point {
    fn from((x, y): (f64, f64)) -> Self {
        Self { x, y, wkb: Shape::Point.wkb(&[(x, y)]), srid: None }
    }
}

#[derive(Debug, Serialize)]
pub struct Circle {
    pub center: Point,
    pub radius: f64,
}

#[derive(Debug, Serialize)]
pub struct Line {
    pub a: f64,
    pub b: f64,
    pub c: f64,
}

#[derive(Debug, Serialize)]
pub struct Geometry {
    wkb: Blob,
    srid: Option<i32>,
    extensions: Extensions,
}

#[derive(Debug, Serialize)]
struct Extensions {
    r#type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    closed: Option<&'static str>,
}

impl Geometry {
    #[must_use]
    pub fn new(
        kind: &'static str,
        closed: Option<bool>,
        shape: Shape,
        points: &[(f64, f64)],
    ) -> Self {
        Self {
            wkb: shape.wkb(points),
            srid: None,
            extensions: Extensions {
                r#type: kind,
                closed: closed.map(|closed| if closed { "true" } else { "false" }),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Point;

    #[test]
    fn point_carries_its_wkb() {
        let json = serde_json::to_string(&Point::from((1.0, 1.0))).expect("json");
        assert_eq!(json, r#"{"x":1.0,"y":1.0,"wkb":"AQEAAAAAAAAAAADwPwAAAAAAAPA/","srid":null}"#);
    }
}

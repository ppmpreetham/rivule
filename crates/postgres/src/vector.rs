use std::fmt::{self, Display, Formatter};

use rivule_core::{Form, JavaOrder, JavaReal};
use serde::ser::{Error as _, SerializeSeq, SerializeStruct};
use serde::{Serialize, Serializer};
use smallvec::SmallVec;

#[derive(Debug, Clone, Copy)]
pub struct Dense<'a> {
    body: &'a str,
    single: bool,
}

impl<'a> Dense<'a> {
    pub fn parse(text: &'a str, single: bool) -> Option<Self> {
        let body = text.trim().strip_prefix('[')?.strip_suffix(']')?.trim_end_matches(',');
        let dense = Self { body, single };
        dense
            .parts()
            .all(
                |part| {
                    if single { part.parse::<f32>().is_ok() } else { part.parse::<f64>().is_ok() }
                },
            )
            .then_some(dense)
    }

    fn parts(self) -> impl Iterator<Item = &'a str> {
        let parts = (!self.body.is_empty()).then(|| self.body.split(','));
        parts.into_iter().flatten().map(str::trim)
    }
}

impl Serialize for Dense<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.parts().count()))?;
        for part in self.parts() {
            if self.single {
                seq.serialize_element(&part.parse::<f32>().map_err(S::Error::custom)?)?;
            } else {
                seq.serialize_element(&part.parse::<f64>().map_err(S::Error::custom)?)?;
            }
        }
        seq.end()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Sparse<'a> {
    body: &'a str,
    dimensions: i16,
    form: Form,
}

impl<'a> Sparse<'a> {
    pub fn parse(text: &'a str, form: Form) -> Option<Self> {
        let (vector, dimensions) = text.trim().trim_end_matches('/').split_once('/')?;
        let dimensions = dimensions.trim().parse().ok().filter(|_| !dimensions.contains('/'))?;
        let body = vector.trim().strip_prefix('{')?.strip_suffix('}')?.trim().trim_end_matches(',');
        let sparse = Self { body, dimensions, form };
        sparse.entries().all(|entry| entry.is_some()).then_some(sparse)
    }

    fn entries(self) -> impl Iterator<Item = Option<(i16, f64)>> + 'a {
        let parts = (!self.body.is_empty()).then(|| self.body.split(','));
        parts.into_iter().flatten().map(|part| {
            let part = part.trim_end_matches(':');
            let (index, value) = part.split_once(':').filter(|(_, value)| !value.contains(':'))?;
            Some((index.trim().parse().ok()?, value.trim().parse().ok()?))
        })
    }

    fn ordered(self) -> impl Iterator<Item = (i16, f64)> {
        let entries = self.entries().flatten().collect::<SmallVec<[_; 32]>>();
        let buckets = u32::try_from(entries.len()).unwrap_or(u32::MAX).next_power_of_two();
        let mut order = JavaOrder::default();
        let hashes = entries.iter().map(|&(index, _)| i32::from(index));
        order.sort_by(buckets, hashes, |left, right| entries[left].0.cmp(&entries[right].0));
        order.into_order().filter_map(move |at| entries.get(at).copied())
    }
}

impl Serialize for Sparse<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut shape = serializer.serialize_struct("SparseDoubleVector", 2)?;
        shape.serialize_field("dimensions", &self.dimensions)?;
        shape.serialize_field("vector", &Entries(*self))?;
        shape.end()
    }
}

pub struct Json<V>(pub V);

impl Display for Json<Dense<'_>> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("{ \"values\": [")?;
        for (at, part) in self.0.parts().enumerate() {
            f.write_str(if at == 0 { "" } else { ", " })?;
            if self.0.single {
                write!(f, "{}", JavaReal(part.parse::<f32>().map_err(|_| fmt::Error)?))?;
            } else {
                write!(f, "{}", JavaReal(part.parse::<f64>().map_err(|_| fmt::Error)?))?;
            }
        }
        f.write_str("] }")
    }
}

impl Display for Json<Sparse<'_>> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{{ \"dimensions\": {}, \"vector\": {{ ", self.0.dimensions)?;
        let entries = || self.0.entries().flatten();
        if entries().is_sorted_by(|(left, _), (right, _)| left < right) {
            write_entries(f, entries())?;
        } else {
            let mut sorted = entries().collect::<SmallVec<[_; 32]>>();
            sorted.sort_by_key(|&(index, _)| index);
            write_entries(f, sorted)?;
        }
        f.write_str(" } }")
    }
}

fn write_entries(
    f: &mut Formatter<'_>,
    entries: impl IntoIterator<Item = (i16, f64)>,
) -> fmt::Result {
    entries.into_iter().enumerate().try_for_each(|(at, (index, value))| {
        let comma = if at == 0 { "" } else { ", " };
        write!(f, "{comma}\"{index}\": {}", JavaReal(value))
    })
}

#[derive(Serialize)]
struct Entry {
    key: i16,
    value: f64,
}

struct Entries<'a>(Sparse<'a>);

impl Display for Entries<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("{")?;
        for (at, (index, value)) in self.0.ordered().enumerate() {
            let comma = if at == 0 { "" } else { ", " };
            write!(f, "{comma}{index}={}", JavaReal(value))?;
        }
        f.write_str("}")
    }
}

impl Serialize for Entries<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.form {
            Form::Text(_) => serializer.collect_seq(self.0.ordered()),
            Form::String => serializer.collect_str(self),
            Form::Java => serializer.collect_map(self.0.ordered()),
            Form::Binary | Form::Proto => {
                let entries = self.0.ordered().map(|(key, value)| Entry { key, value });
                serializer.collect_seq(entries)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::Form;
    use serde_json::{Value, json, to_value};

    use super::{Dense, Json, Sparse};

    fn sparse(text: &str, form: Form) -> Option<Value> {
        to_value(Sparse::parse(text, form)?).ok()
    }

    #[test]
    fn dense_vectors_are_lists_of_reals() {
        let dense = |text, single| to_value(Dense::parse(text, single)?).ok();
        assert_eq!(dense("[1,2.5,-3e-5]", false), Some(json!([1.0, 2.5, -3e-5])));
        assert_eq!(dense(" [ 0.1 , 2 ] ", true), Some(json!([0.1_f32, 2.0_f32])));
        assert_eq!(dense("[]", false), Some(json!([])));
        assert_eq!(dense("[1,2,,]", false), Some(json!([1.0, 2.0])));
        for broken in ["1,2", "[1,x]", "[1,,2]", "{1}", "[1, ]"] {
            assert_eq!(dense(broken, false), None, "{broken}");
        }
    }

    #[test]
    fn sparse_vectors_follow_java_hash_map_order() {
        let expected = json!({"dimensions": 5, "vector": [[1, 1.0], [5, 3.0], [3, 2.0]]});
        assert_eq!(sparse("{1:1,3:2,5:3}/5", Form::TEXT), Some(expected));
        let empty = json!({"dimensions": 9, "vector": []});
        assert_eq!(sparse("{}/9", Form::TEXT), Some(empty));
        let entries = json!({"dimensions": 3, "vector": [{"key": 2, "value": 0.5}]});
        assert_eq!(sparse("{2:0.5}/3", Form::Binary), Some(entries));
        let text = json!({"dimensions": 5, "vector": "{1=1.0, 5=3.0E-5, 3=2.0}"});
        assert_eq!(sparse("{1:1,3:2,5:0.00003}/5", Form::String), Some(text));
        let trailing = json!({"dimensions": 5, "vector": [[1, 1.0], [3, 2.0]]});
        assert_eq!(sparse("{1:1::,3:2,,}/5//", Form::TEXT), Some(trailing));
        let broken =
            ["{1:1}", "{1:1}/5/6", "{1:1}/40000", "{1-1}/5", "{1:1:2}/5", "[1:1]/5", "{1:}/5"];
        for broken in broken {
            assert_eq!(sparse(broken, Form::TEXT), None, "{broken}");
        }
    }

    #[test]
    fn vectors_print_as_java_json_text() {
        let dense = |text, single| Dense::parse(text, single).map(|dense| Json(dense).to_string());
        let doubles = dense("[1,2.5,-3e-5,1e7,123456789.125]", false);
        let expected = r#"{ "values": [1.0, 2.5, -3.0E-5, 1.0E7, 1.23456789125E8] }"#;
        assert_eq!(doubles.as_deref(), Some(expected));
        let floats = dense("[0.1,2,0.00001]", true);
        assert_eq!(floats.as_deref(), Some(r#"{ "values": [0.1, 2.0, 1.0E-5] }"#));
        assert_eq!(dense("[]", true).as_deref(), Some(r#"{ "values": [] }"#));
        let sparse = |text| Sparse::parse(text, Form::TEXT).map(|sparse| Json(sparse).to_string());
        let expected = r#"{ "dimensions": 30, "vector": { "3": 0.5, "17": 1.0E-9, "20": 1.0 } }"#;
        assert_eq!(sparse("{20:1,3:0.5,17:1e-9}/30").as_deref(), Some(expected));
        let sorted = r#"{ "dimensions": 5, "vector": { "1": 2.0, "3": 0.5 } }"#;
        assert_eq!(sparse("{1:2,3:0.5}/5").as_deref(), Some(sorted));
        let empty = r#"{ "dimensions": 3, "vector": {  } }"#;
        assert_eq!(sparse("{}/3").as_deref(), Some(empty));
    }
}

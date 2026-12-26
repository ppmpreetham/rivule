use std::fmt::Display;

use rivule_core::{JavaOrder, java_hash};

use super::Error;

const BUCKETS: u32 = 256;
const PREFIX: &str = "Connector configuration is not valid.";

#[derive(Debug, Default)]
pub struct Problems(Vec<(&'static str, String)>);

impl Problems {
    pub fn report(&mut self, field: &'static str, problem: impl Display) {
        self.0.push((field, problem.to_string()));
    }

    pub fn invalid(&mut self, field: &'static str, problem: &str) {
        self.report(field, format_args!("The '{field}' value is invalid: {problem}"));
    }

    pub fn check<T, E: Display>(
        &mut self,
        field: &'static str,
        checked: Result<T, E>,
    ) -> Option<T> {
        checked.map_err(|problem| self.report(field, problem)).ok()
    }

    #[must_use]
    pub fn concerns(&self, fields: &[&str]) -> bool {
        self.0.iter().any(|(field, _)| fields.contains(field))
    }

    pub fn finish(self) -> Result<(), Error> {
        if self.0.is_empty() {
            return Ok(());
        }
        let mut order = JavaOrder::default();
        order.sort(BUCKETS, self.0.iter().map(|(field, _)| java_hash(field).unwrap_or_default()));
        let mut text = String::from(PREFIX);
        for at in order.order() {
            text.push(' ');
            text.push_str(&self.0[at].1);
        }
        Err(Error::Invalid(text.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::Problems;

    #[test]
    fn problems_join_in_java_hash_map_order() {
        let mut problems = Problems::default();
        problems.invalid("notification.http.retries", "An non-negative integer is expected");
        problems.report("database.hostname", "Error while validating connector config: x");
        problems.invalid("snapshot.delay.ms", "A non-negative long value is expected");
        assert!(problems.concerns(&["database.hostname"]));
        assert!(!problems.concerns(&["slot.name"]));
        let text = problems.finish().err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected The 'notification.http.retries' value is invalid: An non-negative integer is expected Error while validating connector config: x"
            )
        );
        assert!(Problems::default().finish().is_ok());
    }
}

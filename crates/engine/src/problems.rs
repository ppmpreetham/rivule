use std::error::Error as StdError;
use std::fmt::Display;

use rivule_core::{JavaOrder, java_compare, java_hash};

use super::Error;

const BUCKETS: u32 = 256;
const PREFIX: &str = "Connector configuration is not valid.";

type Refusal = Box<dyn StdError + Send + Sync>;

#[derive(Debug, Default)]
pub struct Problems {
    found: Vec<(&'static str, String)>,
    refused: Option<Refusal>,
}

impl Problems {
    pub fn report(&mut self, field: &'static str, problem: impl Display) {
        self.found.push((field, problem.to_string()));
    }

    pub fn refuse(&mut self, refusal: impl Into<Refusal>) {
        self.refused.get_or_insert_with(|| refusal.into());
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
    pub const fn is_empty(&self) -> bool {
        self.found.is_empty()
    }

    pub fn finish(self) -> Result<(), Error> {
        let Self { found, refused } = self;
        if found.is_empty() {
            return refused.map_or(Ok(()), |refusal| Err(Error::Refused(refusal)));
        }
        let mut order = JavaOrder::default();
        let hashes = found.iter().map(|(field, _)| java_hash(field).unwrap_or_default());
        order.sort_by(BUCKETS, hashes, |left, right| java_compare(found[left].0, found[right].0));
        let mut text = String::from(PREFIX);
        for at in order.order() {
            text.push(' ');
            text.push_str(&found[at].1);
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
        assert!(!problems.is_empty());
        let text = problems.finish().err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected The 'notification.http.retries' value is invalid: An non-negative integer is expected Error while validating connector config: x"
            )
        );
        assert!(Problems::default().is_empty());
        assert!(Problems::default().finish().is_ok());
    }

    #[test]
    fn a_refusal_waits_for_the_config_problems() {
        let mut problems = Problems::default();
        problems.refuse("first");
        problems.refuse("second");
        assert!(problems.is_empty());
        let mut reported = Problems::default();
        reported.refuse("first");
        reported.invalid("snapshot.delay.ms", "A non-negative long value is expected");
        let texts = [problems, reported]
            .map(|problems| problems.finish().err().map(|error| error.to_string()));
        assert_eq!(
            texts.each_ref().map(Option::as_deref),
            [
                Some("first"),
                Some(
                    "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected"
                )
            ]
        );
    }
}

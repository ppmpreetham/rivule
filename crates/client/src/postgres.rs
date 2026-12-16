const CLASSES: [&str; 4] = ["08", "40", "53", "57"];
const STATES: [&str; 2] = ["25006", "55P03"];
const NO_FREE_SLOT: &str = "53400";

#[must_use]
pub fn is_temporary_state(code: &str) -> bool {
    code != NO_FREE_SLOT
        && (STATES.contains(&code) || CLASSES.iter().any(|class| code.starts_with(class)))
}

#[cfg(test)]
mod tests {
    use super::is_temporary_state;

    #[test]
    fn outages_are_temporary_and_refusals_are_not() {
        assert!(
            ["08006", "40P01", "53300", "57P03", "25006"].iter().all(|of| is_temporary_state(of))
        );
        assert!(!["42501", "53400", "28P01"].iter().any(|of| is_temporary_state(of)));
    }
}

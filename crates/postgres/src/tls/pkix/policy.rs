use std::collections::{HashMap, HashSet};

use x509_cert::der::oid::ObjectIdentifier;
use x509_cert::ext::pkix::{
    CertificatePolicies, InhibitAnyPolicy, PolicyConstraints, PolicyMapping, PolicyMappings,
};

use super::Cert;

const ANY: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.32.0");
const QUALIFIERS: &str = "critical policy qualifiers present in certificate";
const NULL_TREE: &str = "non-null policy tree required and policy tree is null";
const ISSUER_ANY: &str = "encountered an issuerDomainPolicy of ANY_POLICY";
const SUBJECT_ANY: &str = "encountered a subjectDomainPolicy of ANY_POLICY";

struct Node {
    valid: ObjectIdentifier,
    expected: Vec<ObjectIdentifier>,
}

pub struct Policy {
    nodes: Option<Vec<Node>>,
    explicit: usize,
    mapping: usize,
    any: usize,
}

impl Policy {
    pub fn new(length: usize) -> Self {
        let root = Node { valid: ANY, expected: vec![ANY] };
        let limit = length + 1;
        Self { nodes: Some(vec![root]), explicit: limit, mapping: limit, any: limit }
    }

    pub fn check(&mut self, cert: &Cert<'_>, last: bool) -> Result<(), &'static str> {
        let issued_by_itself = cert.self_issued();
        let policies = cert.tbs().get_extension::<CertificatePolicies>().ok().flatten();
        self.nodes = match (policies, self.nodes.take()) {
            (Some((critical, CertificatePolicies(policies))), Some(parents)) => {
                let mut children: Vec<Node> = Vec::new();
                let mut seen: HashSet<ObjectIdentifier> = HashSet::new();
                let expected: HashSet<ObjectIdentifier> =
                    parents.iter().flat_map(|parent| parent.expected.iter().copied()).collect();
                let open = parents.iter().any(|parent| parent.valid == ANY);
                let mut any = false;
                for information in &policies {
                    let policy = information.policy_identifier;
                    if policy == ANY {
                        any = true;
                        continue;
                    }
                    let qualified =
                        information.policy_qualifiers.as_ref().is_some_and(|all| !all.is_empty());
                    if qualified && critical {
                        return Err(QUALIFIERS);
                    }
                    if (open || expected.contains(&policy)) && seen.insert(policy) {
                        children.push(Node { valid: policy, expected: vec![policy] });
                    }
                }
                if any && (self.any > 0 || (!last && issued_by_itself)) {
                    for &policy in parents.iter().flat_map(|parent| parent.expected.iter()) {
                        if seen.insert(policy) {
                            children.push(Node { valid: policy, expected: vec![policy] });
                        }
                    }
                }
                (!children.is_empty()).then_some(children)
            }
            _ => None,
        };
        if !last && let Some(nodes) = &mut self.nodes {
            let mappings = cert.tbs().get_extension::<PolicyMappings>().ok().flatten();
            if let Some((_, PolicyMappings(mappings))) = mappings {
                map(nodes, &mappings, self.mapping > 0)?;
            }
            if nodes.is_empty() {
                self.nodes = None;
            }
        }
        let constraints = cert.tbs().get_extension::<PolicyConstraints>().ok().flatten();
        let constraints = constraints.map(|(_, constraints)| constraints);
        let required = constraints.as_ref().and_then(|found| found.require_explicit_policy);
        let required = required.and_then(|value| usize::try_from(value).ok());
        if last {
            if !issued_by_itself {
                self.explicit = self.explicit.saturating_sub(1);
            }
            if required == Some(0) {
                self.explicit = 0;
            }
        }
        if self.explicit == 0 && self.nodes.is_none() {
            return Err(NULL_TREE);
        }
        if !last {
            let lower = |counter: &mut usize, limit: Option<usize>| {
                if !issued_by_itself {
                    *counter = counter.saturating_sub(1);
                }
                if let Some(limit) = limit {
                    *counter = (*counter).min(limit);
                }
            };
            let inhibit = constraints.as_ref().and_then(|found| found.inhibit_policy_mapping);
            let skip = cert.tbs().get_extension::<InhibitAnyPolicy>().ok().flatten();
            let skip = skip.map(|(_, InhibitAnyPolicy(skip))| skip);
            let wide = |value: u32| usize::try_from(value).ok();
            lower(&mut self.explicit, required);
            lower(&mut self.mapping, inhibit.and_then(wide));
            lower(&mut self.any, skip.and_then(wide));
        }
        Ok(())
    }
}

fn map(
    nodes: &mut Vec<Node>,
    mappings: &[PolicyMapping],
    allowed: bool,
) -> Result<(), &'static str> {
    for mapping in mappings {
        if mapping.issuer_domain_policy == ANY {
            return Err(ISSUER_ANY);
        }
        if mapping.subject_domain_policy == ANY {
            return Err(SUBJECT_ANY);
        }
    }
    if !allowed {
        let issuers: HashSet<ObjectIdentifier> =
            mappings.iter().map(|mapping| mapping.issuer_domain_policy).collect();
        nodes.retain(|node| !issuers.contains(&node.valid));
        return Ok(());
    }
    let mut subjects: HashMap<ObjectIdentifier, Vec<ObjectIdentifier>> = HashMap::new();
    for mapping in mappings {
        let domain = subjects.entry(mapping.issuer_domain_policy).or_default();
        domain.push(mapping.subject_domain_policy);
    }
    let open = nodes.iter().any(|node| node.valid == ANY);
    let mut placed: HashSet<ObjectIdentifier> = HashSet::new();
    for node in nodes.iter_mut() {
        if let Some(mapped) = subjects.get(&node.valid) {
            node.expected.clear();
            node.expected.extend_from_slice(mapped);
            placed.insert(node.valid);
        }
    }
    if open {
        let mut issuers: Vec<ObjectIdentifier> = Vec::new();
        for mapping in mappings {
            let issuer = mapping.issuer_domain_policy;
            if placed.insert(issuer) {
                issuers.push(issuer);
            }
        }
        for issuer in issuers {
            let expected = subjects.remove(&issuer).unwrap_or_default();
            nodes.push(Node { valid: issuer, expected });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use x509_cert::der::oid::ObjectIdentifier;
    use x509_cert::ext::pkix::PolicyMapping;

    use super::{ANY, Node, map};

    #[test]
    fn thousands_of_mappings_are_applied_in_linear_time() {
        let policy = |arc: u32| ObjectIdentifier::new(&format!("1.2.3.{arc}")).expect("oid");
        let mappings: Vec<PolicyMapping> = (0..6000)
            .map(|arc| PolicyMapping {
                issuer_domain_policy: policy(arc % 3000),
                subject_domain_policy: policy(arc + 10_000),
            })
            .collect();
        let mut nodes = vec![Node { valid: ANY, expected: vec![ANY] }];
        assert!(map(&mut nodes, &mappings, true).is_ok());
        assert_eq!(nodes.len(), 3001);
        assert_eq!(nodes[1].expected, vec![policy(10_000), policy(13_000)]);
        let mut pruned = vec![Node { valid: policy(1), expected: vec![policy(1)] }];
        assert!(map(&mut pruned, &mappings, false).is_ok());
        assert!(pruned.is_empty());
    }
}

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
                    let expected = parents.iter().any(|parent| parent.expected.contains(&policy));
                    let open = parents.iter().any(|parent| parent.valid == ANY);
                    if (expected || open) && !children.iter().any(|child| child.valid == policy) {
                        children.push(Node { valid: policy, expected: vec![policy] });
                    }
                }
                if any && (self.any > 0 || (!last && issued_by_itself)) {
                    for policy in parents.iter().flat_map(|parent| parent.expected.iter()) {
                        if !children.iter().any(|child| child.valid == *policy) {
                            children.push(Node { valid: *policy, expected: vec![*policy] });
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
        nodes.retain(|node| {
            !mappings.iter().any(|mapping| mapping.issuer_domain_policy == node.valid)
        });
        return Ok(());
    }
    for mapping in mappings {
        let issuer = mapping.issuer_domain_policy;
        let subjects = mappings
            .iter()
            .filter(|other| other.issuer_domain_policy == issuer)
            .map(|other| other.subject_domain_policy);
        if let Some(node) = nodes.iter_mut().find(|node| node.valid == issuer) {
            node.expected = subjects.collect();
        } else if nodes.iter().any(|node| node.valid == ANY) {
            nodes.push(Node { valid: issuer, expected: subjects.collect() });
        }
    }
    Ok(())
}

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use x509_cert::der::Encode;
use x509_cert::der::asn1::Ia5StringRef;
use x509_cert::der::oid::ObjectIdentifier;
use x509_cert::der::oid::db::rfc4519::COMMON_NAME;
use x509_cert::ext::pkix::constraints::name::GeneralSubtree;
use x509_cert::ext::pkix::name::{DirectoryString, GeneralName};
use x509_cert::ext::pkix::{NameConstraints, SubjectAltName};
use x509_cert::name::Name;

use super::canonical;

pub const FAILED: &str = "name constraints check failed";
const MINIMUM: &str =
    "java.io.IOException: Non-zero minimum BaseDistance in name constraints not supported";
const MAXIMUM: &str = "java.io.IOException: Maximum BaseDistance in name constraints not supported";
const EMAIL_ADDRESS: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.9.1");

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Relation {
    Different,
    Match,
    Narrows,
    Widens,
    Same,
}

#[derive(Debug, PartialEq, Eq)]
enum Form {
    Dns(String),
    Email(String),
    Directory(Vec<Vec<String>>),
    Ip(Vec<u8>),
    Uri(Option<Host>),
    Other(u8, Vec<u8>),
}

#[derive(Debug, PartialEq, Eq)]
struct Host {
    text: String,
    dns: bool,
}

#[derive(Debug)]
pub struct Constraints {
    permitted: Vec<Form>,
    excluded: Vec<Form>,
    distance: Option<&'static str>,
}

#[derive(Debug)]
pub struct Unsupported(pub &'static str);

#[derive(Debug)]
pub struct Invalid;

impl Constraints {
    pub fn parse(constraints: &NameConstraints) -> Result<Self, Invalid> {
        let permitted_trees = constraints.permitted_subtrees.as_deref().unwrap_or_default();
        let excluded_trees = constraints.excluded_subtrees.as_deref().unwrap_or_default();
        let distance = permitted_trees.iter().chain(excluded_trees).find_map(|tree| {
            if tree.minimum != 0 {
                Some(MINIMUM)
            } else {
                tree.maximum.is_some().then_some(MAXIMUM)
            }
        });
        let permitted = subtrees(permitted_trees)?;
        let excluded = subtrees(excluded_trees)?;
        Ok(Self { permitted, excluded, distance })
    }

    fn allows(
        &self,
        relate: impl Fn(&Form) -> Result<Relation, Unsupported>,
    ) -> Result<bool, Unsupported> {
        for excluded in &self.excluded {
            if matches!(relate(excluded)?, Relation::Match | Relation::Narrows) {
                return Ok(false);
            }
        }
        let mut same = false;
        for permitted in &self.permitted {
            match relate(permitted)? {
                Relation::Different => {}
                Relation::Widens | Relation::Same => same = true,
                Relation::Match | Relation::Narrows => return Ok(true),
            }
        }
        Ok(!same)
    }
}

fn subtrees(trees: &[GeneralSubtree]) -> Result<Vec<Form>, Invalid> {
    trees.iter().map(|tree| form(&tree.base, true)).collect()
}

pub fn alternative(names: &SubjectAltName) -> Result<(), Invalid> {
    if names.0.is_empty() {
        return Err(Invalid);
    }
    names.0.iter().try_for_each(|name| form(name, false).map(drop))
}

pub fn permits(
    constraints: &[Constraints],
    named: &[Vec<String>],
    subject: &Name,
    alternative: Option<&SubjectAltName>,
) -> Result<bool, Unsupported> {
    if let Some(reason) = constraints.iter().find_map(|constraint| constraint.distance) {
        return Err(Unsupported(reason));
    }
    let parsed: Option<Vec<Form>> = alternative.and_then(|SubjectAltName(found)| {
        found.iter().map(|name| form(name, false).ok()).collect()
    });
    let mut alternatives = parsed.unwrap_or_else(|| {
        subject
            .iter()
            .filter(|attribute| attribute.oid == EMAIL_ADDRESS)
            .filter_map(|attribute| attribute.value.decode_as::<Ia5StringRef<'_>>().ok())
            .filter_map(|mail| email(mail.as_str()))
            .collect()
    });
    let common = subject.iter().filter(|attribute| attribute.oid == COMMON_NAME).last();
    let common = common.and_then(|attribute| {
        let text =
            DirectoryString::try_from(&attribute.value).ok().map(|text| text.value().into_owned());
        text.or_else(|| {
            let text = attribute.value.decode_as::<Ia5StringRef<'_>>().ok();
            text.map(|text| text.as_str().to_owned())
        })
    });
    if let Some(common) = common {
        let has_ip = alternatives.iter().any(|name| matches!(name, Form::Ip(_)));
        let has_dns = alternatives.iter().any(|name| matches!(name, Form::Dns(_)));
        match common.parse::<IpAddr>() {
            Ok(address) => {
                if !has_ip {
                    alternatives.push(Form::Ip(octets(address)));
                }
            }
            Err(_) => {
                if !has_dns && dns(&common, false) {
                    alternatives.push(Form::Dns(common));
                }
            }
        }
    }
    for constraint in constraints {
        let directory = |tree: &Form| match tree {
            Form::Directory(tree) => Ok(directory_relation(tree, named)),
            _ => Ok(Relation::Different),
        };
        if !subject.is_empty() && !constraint.allows(directory)? {
            return Ok(false);
        }
        for name in &alternatives {
            if !constraint.allows(|tree| relation(tree, name))? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn octets(address: IpAddr) -> Vec<u8> {
    match address {
        IpAddr::V4(address) => address.octets().to_vec(),
        IpAddr::V6(address) => address.octets().to_vec(),
    }
}

fn email(text: &str) -> Option<Form> {
    let domain = text.split_once('@').map_or(text, |(_, domain)| domain);
    let valid = !text.is_empty() && !domain.is_empty() && domain != ".";
    valid.then(|| Form::Email(text.to_owned()))
}

fn form(name: &GeneralName, constraint: bool) -> Result<Form, Invalid> {
    Ok(match name {
        GeneralName::DnsName(text) => Form::Dns(text.as_str().to_owned()),
        GeneralName::Rfc822Name(text) => email(text.as_str()).ok_or(Invalid)?,
        GeneralName::DirectoryName(name) => Form::Directory(canonical(name)),
        GeneralName::IpAddress(octets) => {
            let octets = octets.as_bytes();
            if ![4, 8, 16, 32].contains(&octets.len()) {
                return Err(Invalid);
            }
            Form::Ip(octets.to_vec())
        }
        GeneralName::UniformResourceIdentifier(text) => {
            if constraint {
                uri_constraint(text.as_str())?
            } else {
                uri(text.as_str())?
            }
        }
        GeneralName::OtherName(_) => other(0, name),
        GeneralName::EdiPartyName(_) => other(5, name),
        GeneralName::RegisteredId(_) => other(8, name),
    })
}

fn other(kind: u8, name: &GeneralName) -> Form {
    Form::Other(kind, name.to_der().unwrap_or_default())
}

fn dns(name: &str, wildcard: bool) -> bool {
    if name.is_empty() || name.contains(' ') || name.starts_with('.') || name.ends_with('.') {
        return false;
    }
    name.split('.').enumerate().all(|(index, label)| {
        let mut chars = label.chars();
        let Some(first) = chars.next() else { return false };
        if wildcard && index == 0 && label == "*" {
            return true;
        }
        first.is_ascii_alphanumeric()
            && chars.all(|char| char.is_ascii_alphanumeric() || char == '-')
    })
}

fn uri_constraint(text: &str) -> Result<Form, Invalid> {
    if scheme(text).is_some() {
        return Err(Invalid);
    }
    let bare = text.strip_prefix('.').unwrap_or(text);
    if !dns(bare, false) {
        return Err(Invalid);
    }
    Ok(Form::Uri(Some(Host { text: text.to_owned(), dns: true })))
}

fn scheme(text: &str) -> Option<&str> {
    let (scheme, rest) = text.split_once(':')?;
    let mut chars = scheme.chars();
    let valid = chars.next().is_some_and(|char| char.is_ascii_alphabetic())
        && chars.all(|char| char.is_ascii_alphanumeric() || matches!(char, '+' | '-' | '.'));
    valid.then_some(rest)
}

fn uri_syntax(text: &str) -> bool {
    let bytes = text.as_bytes();
    let escapes = bytes.iter().enumerate().filter(|&(_, &byte)| byte == b'%').all(|(at, _)| {
        bytes.get(at + 1..at + 3).is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
    });
    let legal = text.chars().all(|char| {
        !char.is_control()
            && !char.is_whitespace()
            && !matches!(char, '"' | '<' | '>' | '{' | '}' | '|' | '\\' | '^' | '`')
    });
    escapes && legal
}

fn hostname(host: &str) -> bool {
    let bare = host.strip_suffix('.').unwrap_or(host);
    let labels: Vec<&str> = bare.split('.').collect();
    let label = |label: &str| {
        let bytes = label.as_bytes();
        !bytes.is_empty()
            && bytes.iter().all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
            && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
            && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
    };
    labels.iter().all(|part| label(part))
        && labels
            .last()
            .and_then(|top| top.chars().next())
            .is_some_and(|char| char.is_ascii_alphabetic())
}

fn uri(text: &str) -> Result<Form, Invalid> {
    let rest = scheme(text).ok_or(Invalid)?;
    if rest.is_empty() || !uri_syntax(text) {
        return Err(Invalid);
    }
    let Some(authority) = rest.strip_prefix("//") else { return Ok(Form::Uri(None)) };
    let end = authority.find(['/', '?', '#']).unwrap_or(authority.len());
    let authority = &authority[..end];
    if authority.is_empty() {
        return Err(Invalid);
    }
    let authority = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
    if let Some(literal) = authority.strip_prefix('[') {
        let (literal, _) = literal.split_once(']').ok_or(Invalid)?;
        literal.parse::<Ipv6Addr>().map_err(|_| Invalid)?;
        return Ok(Form::Uri(Some(Host { text: format!("[{literal}]"), dns: false })));
    }
    let (host, port) = authority.rsplit_once(':').unwrap_or((authority, ""));
    if host.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Ok(Form::Uri(None));
    }
    let text = host.to_owned();
    if host.parse::<Ipv4Addr>().is_ok() {
        Ok(Form::Uri(Some(Host { text, dns: false })))
    } else if !hostname(host) {
        Ok(Form::Uri(None))
    } else if dns(host, false) {
        Ok(Form::Uri(Some(Host { text, dns: true })))
    } else {
        Err(Invalid)
    }
}

fn relation(constraint: &Form, name: &Form) -> Result<Relation, Unsupported> {
    Ok(match (constraint, name) {
        (Form::Dns(constraint), Form::Dns(name)) => dns_relation(constraint, name),
        (Form::Email(constraint), Form::Email(name)) => email_relation(constraint, name),
        (Form::Directory(constraint), Form::Directory(name)) => {
            directory_relation(constraint, name)
        }
        (Form::Ip(constraint), Form::Ip(name)) => ip_relation(constraint, name),
        (Form::Uri(constraint), Form::Uri(name)) => {
            uri_relation(constraint.as_ref(), name.as_ref())
        }
        (Form::Other(kind, constraint), Form::Other(other, name)) if kind == other => match kind {
            8 if constraint == name => Relation::Match,
            8 => return Err(Unsupported("Narrowing and widening are not supported for OIDNames")),
            5 => {
                return Err(Unsupported(
                    "Narrowing, widening, and matching of names not supported for EDIPartyName",
                ));
            }
            _ => {
                return Err(Unsupported(
                    "Narrowing, widening, and matching are not supported for OtherName.",
                ));
            }
        },
        _ => Relation::Different,
    })
}

fn before(text: &str, suffix: &str) -> Option<char> {
    text.len().checked_sub(suffix.len()).and_then(|at| text[..at].chars().last())
}

fn dns_relation(constraint: &str, name: &str) -> Relation {
    let (constraint, name) = (constraint.to_ascii_lowercase(), name.to_ascii_lowercase());
    if name == constraint {
        Relation::Match
    } else if constraint.ends_with(&name) {
        if before(&constraint, &name) == Some('.') { Relation::Widens } else { Relation::Same }
    } else if name.ends_with(&constraint) {
        if before(&name, &constraint) == Some('.') || constraint.starts_with('.') {
            Relation::Narrows
        } else {
            Relation::Same
        }
    } else {
        Relation::Same
    }
}

fn email_relation(constraint: &str, name: &str) -> Relation {
    let (constraint, name) = (constraint.to_ascii_lowercase(), name.to_ascii_lowercase());
    if name == constraint {
        Relation::Match
    } else if constraint.ends_with(&name) {
        if name.contains('@') {
            Relation::Same
        } else if name.starts_with('.') || before(&constraint, &name) == Some('@') {
            Relation::Widens
        } else {
            Relation::Same
        }
    } else if name.ends_with(&constraint) {
        if constraint.contains('@') {
            Relation::Same
        } else if constraint.starts_with('.') || before(&name, &constraint) == Some('@') {
            Relation::Narrows
        } else {
            Relation::Same
        }
    } else {
        Relation::Same
    }
}

fn within(name: &[Vec<String>], tree: &[Vec<String>]) -> bool {
    tree.is_empty() || (!name.is_empty() && name.len() >= tree.len() && name.starts_with(tree))
}

fn directory_relation(constraint: &[Vec<String>], name: &[Vec<String>]) -> Relation {
    if name == constraint {
        Relation::Match
    } else if name.is_empty() {
        Relation::Widens
    } else if constraint.is_empty() || within(name, constraint) {
        Relation::Narrows
    } else if within(constraint, name) {
        Relation::Widens
    } else {
        Relation::Same
    }
}

fn masked(address: &[u8], network: &[u8]) -> bool {
    let (prefix, mask) = network.split_at(network.len() / 2);
    address.iter().zip(mask).zip(prefix).all(|((&byte, &mask), &prefix)| byte & mask == prefix)
}

fn ip_relation(constraint: &[u8], name: &[u8]) -> Relation {
    if constraint == name {
        return Relation::Match;
    }
    match (constraint.len(), name.len()) {
        (8, 8) | (32, 32) => {
            let half = constraint.len() / 2;
            let empty = |network: &[u8]| {
                network[..half]
                    .iter()
                    .zip(&network[half..])
                    .any(|(&byte, &mask)| byte & mask != byte)
            };
            let (this_empty, other_empty) = (empty(constraint), empty(name));
            let subset = |inner: &[u8], outer: &[u8]| {
                (0..half).all(|at| {
                    inner[half + at] & outer[half + at] == inner[half + at]
                        && outer[at] & inner[half + at] == inner[at]
                })
            };
            if this_empty || other_empty {
                match (this_empty, other_empty) {
                    (true, true) => Relation::Match,
                    (true, false) => Relation::Widens,
                    _ => Relation::Narrows,
                }
            } else if subset(constraint, name) {
                Relation::Narrows
            } else if subset(name, constraint) {
                Relation::Widens
            } else {
                Relation::Same
            }
        }
        (8, 4) | (32, 16) if masked(name, constraint) => Relation::Narrows,
        (4, 8) | (16, 32) if masked(constraint, name) => Relation::Widens,
        _ => Relation::Same,
    }
}

fn uri_relation(constraint: Option<&Host>, name: Option<&Host>) -> Relation {
    let (Some(constraint), Some(name)) = (constraint, name) else { return Relation::Same };
    if name.text.eq_ignore_ascii_case(&constraint.text) {
        return Relation::Match;
    }
    if !constraint.dns || !name.dns {
        return Relation::Same;
    }
    let constraint_domain = constraint.text.starts_with('.');
    let name_domain = name.text.starts_with('.');
    let bare = |text: &str| text.strip_prefix('.').unwrap_or(text).to_owned();
    let relation = dns_relation(&bare(&constraint.text), &bare(&name.text));
    match relation {
        Relation::Widens | Relation::Narrows if !constraint_domain && !name_domain => {
            Relation::Same
        }
        Relation::Match if constraint_domain != name_domain => {
            if constraint_domain {
                Relation::Widens
            } else {
                Relation::Narrows
            }
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use x509_cert::der::asn1::Ia5String;
    use x509_cert::ext::pkix::NameConstraints;
    use x509_cert::ext::pkix::constraints::name::GeneralSubtree;
    use x509_cert::ext::pkix::name::GeneralName;
    use x509_cert::name::Name;

    use super::{
        Constraints, Invalid, MINIMUM, Relation, Unsupported, dns_relation, email_relation,
        ip_relation, permits, uri,
    };

    #[test]
    fn uri_names_parse_like_java_uri_name() {
        let rejected = |text| matches!(uri(text), Err(Invalid));
        for text in [
            "x",
            "x:",
            "http://",
            "http://a.example./",
            "http://[::1",
            "http://a b/",
            "http://a/%zz",
        ] {
            assert!(rejected(text), "{text}");
        }
        for text in
            ["mailto:a@b", "http://a_b.example/", "http://db.example:5432/x", "http://127.0.0.1/"]
        {
            assert!(uri(text).is_ok(), "{text}");
        }
    }

    #[test]
    fn base_distances_fail_only_when_a_name_is_checked() {
        let base = GeneralName::DnsName(Ia5String::new("example.com").expect("ia5"));
        let tree = GeneralSubtree { base, minimum: 1, maximum: None };
        let found =
            NameConstraints { permitted_subtrees: Some(vec![tree]), excluded_subtrees: None };
        let parsed = Constraints::parse(&found).expect("parse");
        let empty = NameConstraints { permitted_subtrees: None, excluded_subtrees: None };
        assert!(Constraints::parse(&empty).is_ok());
        assert!(matches!(
            permits(&[parsed], &[], &Name::default(), None),
            Err(Unsupported(reason)) if reason == MINIMUM
        ));
    }

    #[test]
    fn dns_constraints_follow_java_dns_name() {
        assert_eq!(dns_relation("example.com", "db.example.com"), Relation::Narrows);
        assert_eq!(dns_relation("example.com", "EXAMPLE.com"), Relation::Match);
        assert_eq!(dns_relation("example.com", "badexample.com"), Relation::Same);
        assert_eq!(dns_relation("db.example.com", "example.com"), Relation::Widens);
    }

    #[test]
    fn email_constraints_follow_java_rfc822_name() {
        assert_eq!(email_relation(".example.com", "a@db.example.com"), Relation::Narrows);
        assert_eq!(email_relation("example.com", "a@example.com"), Relation::Narrows);
        assert_eq!(email_relation("example.com", "a@db.example.com"), Relation::Same);
        assert_eq!(email_relation("a@example.com", "b@example.com"), Relation::Same);
    }

    #[test]
    fn ip_constraints_mask_host_addresses() {
        let subnet = [10, 0, 0, 0, 255, 0, 0, 0];
        assert_eq!(ip_relation(&subnet, &[10, 1, 2, 3]), Relation::Narrows);
        assert_eq!(ip_relation(&subnet, &[11, 1, 2, 3]), Relation::Same);
        assert_eq!(ip_relation(&[1, 2, 3, 4], &[1, 2, 3, 4]), Relation::Match);
    }
}

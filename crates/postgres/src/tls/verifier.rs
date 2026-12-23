use std::borrow::Cow;
use std::cmp::Reverse;
use std::net::{Ipv4Addr, Ipv6Addr};

use idna::domain_to_ascii;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::verify_server_cert_signed_by_trust_anchor;
use rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{DigitallySignedStruct, Error, RootCertStore, SignatureScheme};
use webpki::anchor_from_trusted_cert;
use x509_cert::Certificate;
use x509_cert::der::Decode;
use x509_cert::der::oid::db::rfc4519::COMMON_NAME;
use x509_cert::ext::pkix::SubjectAltName;
use x509_cert::ext::pkix::name::{DirectoryString, GeneralName};

const VERIFIER: &str = "PgjdbcHostnameVerifier";

#[derive(Debug)]
pub struct Verifier {
    pub roots: Option<RootCertStore>,
    pub host: Option<Box<str>>,
    pub algorithms: WebPkiSupportedAlgorithms,
}

impl Verifier {
    fn trusts(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<(), Error> {
        let Some(roots) = &self.roots else { return Ok(()) };
        let anchor = anchor_from_trusted_cert(end_entity).ok();
        let known = anchor.is_some_and(|own| {
            roots.roots.iter().any(|root| {
                root.subject == own.subject
                    && root.subject_public_key_info == own.subject_public_key_info
            })
        });
        if known {
            return Ok(());
        }
        let parsed = ParsedCertificate::try_from(end_entity)?;
        verify_server_cert_signed_by_trust_anchor(
            &parsed,
            roots,
            intermediates,
            now,
            self.algorithms.all,
        )
    }
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.trusts(end_entity, intermediates, now)?;
        match &self.host {
            Some(host) if !matches(host, end_entity) => Err(Error::General(format!(
                "The hostname {host} could not be verified by hostnameverifier {VERIFIER}."
            ))),
            _ => Ok(ServerCertVerified::assertion()),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(message, certificate, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(message, certificate, signature, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

fn canonical(host: &str) -> Option<Cow<'_, str>> {
    if let Some(literal) = host.strip_prefix('[').and_then(|host| host.strip_suffix(']')) {
        return Some(Cow::Borrowed(literal));
    }
    let ascii = if host.is_ascii() {
        Ok(Cow::Borrowed(host))
    } else {
        domain_to_ascii(host).map(Cow::Owned)
    };
    let ascii = ascii.ok().filter(|ascii| ascii.split('.').all(|label| label.len() <= 63));
    if ascii.is_none() {
        tracing::error!(host, "Hostname {host} is invalid");
    }
    ascii
}

fn matches(host: &str, end_entity: &[u8]) -> bool {
    let Some(host) = canonical(host) else { return false };
    let host = &*host;
    let Ok(certificate) = Certificate::from_der(end_entity) else { return false };
    let Ok(names) = certificate.tbs_certificate().get_extension::<SubjectAltName>() else {
        return false;
    };
    let names = names.map(|(_, SubjectAltName(names))| names).unwrap_or_default();
    let mut dns = false;
    for name in &names {
        let pattern = match name {
            GeneralName::DnsName(name) => {
                dns = true;
                name.as_str().to_owned()
            }
            GeneralName::IpAddress(address) => match address.as_bytes() {
                &[a, b, c, d] => Ipv4Addr::new(a, b, c, d).to_string(),
                bytes => match <[u8; 16]>::try_from(bytes) {
                    Ok(bytes) => java_ipv6(Ipv6Addr::from(bytes)),
                    Err(_) => continue,
                },
            },
            _ => continue,
        };
        if verify_host_name(host, &pattern) {
            return true;
        }
    }
    if dns {
        return false;
    }
    let subject = certificate.tbs_certificate().subject();
    let common = subject
        .iter()
        .filter(|attribute| attribute.oid == COMMON_NAME)
        .filter_map(|attribute| DirectoryString::try_from(&attribute.value).ok())
        .map(|name| name.value().into_owned())
        .max_by_key(|name| {
            let count = |wanted| name.chars().filter(|&char| char == wanted).count();
            (count('.'), Reverse(count('*')), name.len())
        });
    common.is_some_and(|name| verify_host_name(host, &name))
}

fn java_ipv6(address: Ipv6Addr) -> String {
    let groups = address.segments().map(|group| format!("{group:x}"));
    groups.join(":")
}

fn verify_host_name(host: &str, pattern: &str) -> bool {
    match pattern.rfind('*') {
        None => host.eq_ignore_ascii_case(pattern),
        Some(0) if pattern.contains('.') && host.len() + 1 >= pattern.len() => {
            let offset = host.len() + 1 - pattern.len();
            host.get(..offset).is_some_and(|label| !label.contains('.'))
                && host.get(offset..).is_some_and(|rest| rest.eq_ignore_ascii_case(&pattern[1..]))
        }
        Some(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;
    use std::time::Duration;

    use rustls::RootCertStore;
    use rustls::client::danger::ServerCertVerifier;
    use rustls::crypto::aws_lc_rs::default_provider;
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};

    use super::super::x509::certificate;
    use super::{Verifier, canonical, java_ipv6, verify_host_name};

    #[test]
    fn non_ascii_host_names_are_compared_in_ascii_like_idn() {
        assert_eq!(canonical("b\u{fc}cher.example").as_deref(), Some("xn--bcher-kva.example"));
        assert_eq!(canonical("Db.Example").as_deref(), Some("Db.Example"));
        assert_eq!(canonical("[::1]").as_deref(), Some("::1"));
        let long = "a".repeat(63);
        assert_eq!(
            canonical(&format!("{long}.example")).as_deref(),
            Some(&*format!("{long}.example"))
        );
        assert!(canonical(&format!("{long}a.example")).is_none());
        assert!(canonical(&format!("b\u{fc}{long}.example")).is_none());
        assert!(verify_host_name(&canonical("b\u{fc}cher.example").expect("ascii"), "*.example"));
    }

    const CA: &[u8] = include_bytes!("testdata/ca.crt");
    const SERVER: &[u8] = include_bytes!("testdata/server.crt");
    const SELF: &[u8] = include_bytes!("testdata/self.crt");
    const NOW: u64 = 1_800_000_000;

    fn verifier(root: Option<&[u8]>, host: Option<&str>) -> Verifier {
        let roots = root.map(|root| {
            let mut store = RootCertStore::empty();
            store.add_parsable_certificates([certificate(root).expect("root")]);
            store
        });
        let algorithms = default_provider().signature_verification_algorithms;
        Verifier { roots, host: host.map(Into::into), algorithms }
    }

    fn accepts(verifier: &Verifier, server: &[u8]) -> bool {
        let server: CertificateDer<'_> = certificate(server).expect("server");
        let name = ServerName::try_from("localhost").expect("name");
        let now = UnixTime::since_unix_epoch(Duration::from_secs(NOW));
        verifier.verify_server_cert(&server, &[], &name, &[], now).is_ok()
    }

    #[test]
    fn the_chain_is_checked_against_the_roots() {
        assert!(accepts(&verifier(Some(CA), None), SERVER));
        assert!(!accepts(&verifier(Some(SELF), None), SERVER));
        assert!(accepts(&verifier(None, None), SERVER));
    }

    #[test]
    fn a_trusted_server_certificate_is_its_own_root() {
        assert!(accepts(&verifier(Some(SELF), Some("LOCALHOST")), SELF));
        assert!(!accepts(&verifier(Some(CA), None), SELF));
    }

    #[test]
    fn the_host_name_follows_pgjdbc() {
        assert!(accepts(&verifier(Some(CA), Some("localhost")), SERVER));
        assert!(accepts(&verifier(Some(CA), Some("127.0.0.1")), SERVER));
        assert!(!accepts(&verifier(Some(CA), Some("db.example.com")), SERVER));
        assert!(accepts(&verifier(None, Some("localhost")), SELF));
        assert!(!accepts(&verifier(None, Some("127.0.0.1")), SELF));
    }

    #[test]
    fn wildcards_match_one_label_at_the_start() {
        assert!(verify_host_name("db.example.com", "*.example.com"));
        assert!(verify_host_name("DB.Example.com", "*.example.COM"));
        assert!(!verify_host_name("a.db.example.com", "*.example.com"));
        assert!(!verify_host_name("example.com", "*.example.com"));
        assert!(!verify_host_name("db.example.com", "d*.example.com"));
        assert!(!verify_host_name("localhost", "*"));
        assert!(verify_host_name("localhost", "LOCALHOST"));
    }

    #[test]
    fn ipv6_addresses_print_like_java() {
        assert_eq!(java_ipv6(Ipv6Addr::LOCALHOST), "0:0:0:0:0:0:0:1");
    }
}

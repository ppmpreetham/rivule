use std::borrow::Cow;
use std::cmp::Reverse;
use std::iter;
use std::net::{Ipv4Addr, Ipv6Addr};

use idna::domain_to_ascii;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::WebPkiSupportedAlgorithms;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, Error, SignatureScheme};
use x509_cert::Certificate;
use x509_cert::der::Decode;
use x509_cert::der::oid::db::rfc4519::COMMON_NAME;
use x509_cert::der::oid::db::rfc5912::ID_CE_SUBJECT_ALT_NAME;
use x509_cert::ext::pkix::SubjectAltName;
use x509_cert::ext::pkix::name::{DirectoryString, GeneralName};

use super::pkix::{Cert, Trust, alternative_names, handshake};

const PARSE: &str = "Failed to parse server certificates";
const LONGEST_CHAIN: usize = 10;

#[derive(Debug)]
pub struct Verifier {
    pub roots: Option<Vec<CertificateDer<'static>>>,
    pub algorithms: WebPkiSupportedAlgorithms,
}

impl Verifier {
    fn signed(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
        tls13: bool,
    ) -> Result<HandshakeSignatureValid, Error> {
        let (scheme, signed) = (signature.scheme, signature.signature());
        if handshake(&self.algorithms, certificate, scheme, message, signed, tls13) {
            Ok(HandshakeSignatureValid::assertion())
        } else {
            Err(Error::InvalidCertificate(CertificateError::BadSignature))
        }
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
        if intermediates.len() >= LONGEST_CHAIN {
            let length = LONGEST_CHAIN + 1;
            return Err(Error::General(format!(
                "The certificate chain length ({length}) exceeds the maximum allowed length ({LONGEST_CHAIN})"
            )));
        }
        let Some(roots) = &self.roots else { return Ok(ServerCertVerified::assertion()) };
        let chain: Option<Vec<Cert<'_>>> = iter::once(end_entity)
            .chain(intermediates)
            .map(|cert| {
                Cert::parse(cert)
                    .filter(|cert| cert.extensions_decode() && cert.constraints_sound())
            })
            .collect();
        let chain = chain.ok_or_else(|| Error::General(PARSE.into()))?;
        let trust = Trust::new(roots, &self.algorithms);
        trust
            .server(&chain, now.as_secs())
            .map_err(|refusal| Error::General(refusal.into_owned()))?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.signed(message, certificate, signature, false)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.signed(message, certificate, signature, true)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        let mut schemes = self.algorithms.supported_schemes();
        schemes.push(SignatureScheme::RSA_PKCS1_SHA1);
        schemes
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

pub fn matches(host: &str, end_entity: &[u8]) -> bool {
    let Some(host) = canonical(host) else { return false };
    let host = &*host;
    let Ok(certificate) = Certificate::from_der(end_entity) else { return false };
    let tbs = certificate.tbs_certificate();
    let names = alternative_names(tbs);
    let present = tbs
        .extensions()
        .into_iter()
        .flatten()
        .any(|extension| extension.extn_id == ID_CE_SUBJECT_ALT_NAME);
    if present && names.is_none() {
        tracing::error!(host, "Unable to parse certificates for hostname {host}");
        return false;
    }
    let names = names.map(|SubjectAltName(names)| names).unwrap_or_default();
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

    use rustls::client::danger::ServerCertVerifier;
    use rustls::crypto::aws_lc_rs::default_provider;
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};

    use super::super::x509::certificate;
    use super::{Verifier, canonical, java_ipv6, matches, verify_host_name};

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

    fn verifier(root: Option<&[u8]>) -> Verifier {
        let roots = root.map(|root| vec![certificate(root).expect("root")]);
        let algorithms = default_provider().signature_verification_algorithms;
        Verifier { roots, algorithms }
    }

    fn accepts(verifier: &Verifier, server: &[u8]) -> bool {
        let server: CertificateDer<'_> = certificate(server).expect("server");
        let name = ServerName::try_from("localhost").expect("name");
        let now = UnixTime::since_unix_epoch(Duration::from_secs(NOW));
        verifier.verify_server_cert(&server, &[], &name, &[], now).is_ok()
    }

    #[test]
    fn the_chain_is_checked_against_the_roots() {
        assert!(accepts(&verifier(Some(CA)), SERVER));
        assert!(!accepts(&verifier(Some(SELF)), SERVER));
        assert!(accepts(&verifier(None), SERVER));
    }

    #[test]
    fn chains_longer_than_java_allows_are_refused() {
        let server: CertificateDer<'_> = certificate(SERVER).expect("server");
        let intermediates: Vec<CertificateDer<'_>> =
            (0..11).map(|_| certificate(CA).expect("ca")).collect();
        let name = ServerName::try_from("localhost").expect("name");
        let now = UnixTime::since_unix_epoch(Duration::from_secs(NOW));
        let refused = verifier(None).verify_server_cert(&server, &intermediates, &name, &[], now);
        assert!(matches!(
            refused,
            Err(rustls::Error::General(text))
                if text == "The certificate chain length (11) exceeds the maximum allowed length (10)"
        ));
        assert!(
            verifier(None)
                .verify_server_cert(&server, &intermediates[..9], &name, &[], now)
                .is_ok()
        );
    }

    #[test]
    fn a_trusted_server_certificate_is_its_own_root() {
        assert!(accepts(&verifier(Some(SELF)), SELF));
        assert!(!accepts(&verifier(Some(CA)), SELF));
    }

    #[test]
    fn the_host_name_follows_pgjdbc() {
        let named = |host, certificate| {
            matches(host, &super::super::x509::certificate(certificate).expect("certificate"))
        };
        assert!(named("localhost", SERVER));
        assert!(named("127.0.0.1", SERVER));
        assert!(!named("db.example.com", SERVER));
        assert!(named("LOCALHOST", SELF));
        assert!(!named("127.0.0.1", SELF));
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

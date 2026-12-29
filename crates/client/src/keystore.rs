use std::fs::read;

use jks::{KeyStore, KeyStoreError as JksError};
use p12_keystore::{KeyStore as Pkcs12, KeyStoreEntry, Pkcs12ImportPolicy};
use pem::{Pem, encode, encode_many};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{WantsClientCert, verify_server_cert_signed_by_trust_anchor};
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::{Error as PemError, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{
    ClientConfig, ConfigBuilder, DEFAULT_VERSIONS, DigitallySignedStruct, Error, RootCertStore,
    SignatureScheme, SupportedProtocolVersion,
};
use rustls_native_certs::load_native_certs;

const JKS: [u8; 4] = [0xFE, 0xED, 0xFE, 0xED];

#[derive(Debug, thiserror::Error)]
pub enum KeystoreError {
    #[error("cannot read the keystore")]
    Io(#[from] std::io::Error),
    #[error("the JKS keystore or its password is not valid")]
    Jks(#[from] jks::KeyStoreError),
    #[error("the PKCS#12 keystore or its password is not valid")]
    Pkcs12(#[from] p12_keystore::error::Error),
    #[error("a certificate or key of the keystore is not valid")]
    Pem(#[from] PemError),
    #[error("the keystore cannot be used for TLS")]
    Tls(#[from] rustls::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Names {
    Checked,
    Unchecked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Roots {
    Stored,
    StoredOrSystem,
    Any,
}

#[derive(Debug)]
struct Chain {
    roots: RootCertStore,
    algorithms: WebPkiSupportedAlgorithms,
}

#[derive(Debug)]
struct Anything {
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for Anything {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        Ok(ServerCertVerified::assertion())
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

impl ServerCertVerifier for Chain {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let parsed = ParsedCertificate::try_from(end_entity)?;
        let all = self.algorithms.all;
        verify_server_cert_signed_by_trust_anchor(&parsed, &self.roots, intermediates, now, all)?;
        Ok(ServerCertVerified::assertion())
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

#[derive(Default)]
pub struct Keystore {
    pub trusted: String,
    pub chain: String,
    pub key: String,
}

#[derive(Default)]
struct Found {
    trusted: Vec<Vec<u8>>,
    store: Keystore,
}

pub fn certificates_pem<T: AsRef<[u8]>>(certificates: &[T]) -> String {
    let blocks = certificates.iter().map(|of| Pem::new("CERTIFICATE", of.as_ref()));
    encode_many(&blocks.collect::<Vec<_>>())
}

#[must_use]
pub fn java_protocols(algorithm: &str) -> Option<&'static [&'static SupportedProtocolVersion]> {
    const TLS12: &[&SupportedProtocolVersion] = &[&rustls::version::TLS12];
    let known = |name: &str| algorithm.eq_ignore_ascii_case(name);
    if ["TLS", "SSL", "TLSv1.3", "Default"].into_iter().any(known) {
        Some(DEFAULT_VERSIONS)
    } else if known("TLSv1.2") {
        Some(TLS12)
    } else {
        None
    }
}

fn certificates(text: &str) -> Result<Vec<CertificateDer<'static>>, PemError> {
    CertificateDer::pem_slice_iter(text.as_bytes()).collect()
}

pub fn system_roots() -> Vec<CertificateDer<'static>> {
    let native = load_native_certs();
    for error in &native.errors {
        tracing::warn!(%error, "a system certificate cannot be read");
    }
    native.certs
}

impl Found {
    fn key(&mut self, key: impl Into<Vec<u8>>, chain: Vec<Vec<u8>>) {
        self.store.chain = certificates_pem(&chain);
        self.store.key = encode(&Pem::new("PRIVATE KEY", key));
        self.trusted.extend(chain.into_iter().take(1));
    }
}

impl Keystore {
    pub fn read(path: &str, password: &str, key_password: &str) -> Result<Self, KeystoreError> {
        Self::parse(&read(path)?, Some(password), key_password)
    }

    pub fn read_without_password(path: &str) -> Result<Self, KeystoreError> {
        Self::parse(&read(path)?, None, "")
    }

    fn parse(
        bytes: &[u8],
        password: Option<&str>,
        key_password: &str,
    ) -> Result<Self, KeystoreError> {
        let mut found = Found::default();
        if bytes.starts_with(&JKS) {
            let mut store = KeyStore::new();
            match store.load(bytes, password.unwrap_or_default().as_bytes()) {
                Err(JksError::InvalidDigest) if password.is_none() => {}
                loaded => loaded?,
            }
            for alias in store.aliases() {
                if store.is_trusted_certificate_entry(&alias) {
                    let entry = store.get_trusted_certificate_entry(&alias)?;
                    found.trusted.push(entry.certificate.content);
                } else if password.is_none() {
                    let chain = store.get_private_key_entry_certificate_chain(&alias)?;
                    found.trusted.extend(chain.into_iter().take(1).map(|of| of.content));
                } else {
                    let entry = store.get_private_key_entry(&alias, key_password.as_bytes())?;
                    let chain = entry.certificate_chain.into_iter();
                    let chain = chain.map(|of| of.content).collect();
                    found.key(entry.private_key, chain);
                }
            }
        } else {
            let password = password.unwrap_or_default();
            let store = Pkcs12::from_pkcs12(bytes, password, Pkcs12ImportPolicy::Relaxed)?;
            for (_, entry) in store.entries() {
                match entry {
                    KeyStoreEntry::Certificate(of) => found.trusted.push(of.as_der().to_vec()),
                    KeyStoreEntry::PrivateKeyChain(of) => {
                        let chain = of.certs().iter().map(|of| of.as_der().to_vec()).collect();
                        found.key(of.key().as_der(), chain);
                    }
                    KeyStoreEntry::Secret(_) => {}
                }
            }
        }
        Ok(Self { trusted: certificates_pem(&found.trusted), ..found.store })
    }

    pub fn tls(&self) -> Result<ClientConfig, KeystoreError> {
        self.tls_with(Roots::Stored, Names::Checked, DEFAULT_VERSIONS)
    }

    pub fn tls_without_name_check(&self) -> Result<ClientConfig, KeystoreError> {
        self.tls_with(Roots::Stored, Names::Unchecked, DEFAULT_VERSIONS)
    }

    pub fn tls_or_system_roots(&self) -> Result<ClientConfig, KeystoreError> {
        self.tls_with(Roots::StoredOrSystem, Names::Checked, DEFAULT_VERSIONS)
    }

    pub fn tls_with(
        &self,
        trust: Roots,
        names: Names,
        versions: &[&'static SupportedProtocolVersion],
    ) -> Result<ClientConfig, KeystoreError> {
        let mut roots = RootCertStore::empty();
        certificates(&self.trusted)?.into_iter().try_for_each(|root| roots.add(root))?;
        if trust == Roots::StoredOrSystem && self.trusted.is_empty() {
            roots.add_parsable_certificates(system_roots());
        }

        let provider = default_provider();
        let algorithms = provider.signature_verification_algorithms;
        let builder = ClientConfig::builder_with_provider(provider.into())
            .with_protocol_versions(versions)?;
        let verifier: Box<dyn ServerCertVerifier> = match (trust, names) {
            (Roots::Any, _) => Box::new(Anything { algorithms }),
            (_, Names::Unchecked) => Box::new(Chain { roots, algorithms }),
            (_, Names::Checked) => {
                return self.identify(builder.with_root_certificates(roots));
            }
        };
        let builder = builder.dangerous().with_custom_certificate_verifier(verifier.into());
        self.identify(builder)
    }

    fn identify(
        &self,
        builder: ConfigBuilder<ClientConfig, WantsClientCert>,
    ) -> Result<ClientConfig, KeystoreError> {
        if self.key.is_empty() {
            return Ok(builder.with_no_client_auth());
        }
        let key = PrivateKeyDer::from_pem_slice(self.key.as_bytes())?;
        Ok(builder.with_client_auth_cert(certificates(&self.chain)?, key)?)
    }
}

#[cfg(test)]
mod tests {
    use rustls::RootCertStore;
    use rustls::client::danger::ServerCertVerifier;
    use rustls::crypto::aws_lc_rs::default_provider;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};

    use std::time::SystemTime;

    use jks::{Certificate, KeyStore, PrivateKeyEntry, TrustedCertificateEntry};

    use super::{Chain, Keystore};

    #[test]
    fn a_jks_truststore_without_password_is_read_unchecked()
    -> Result<(), Box<dyn std::error::Error>> {
        let certificate = |pem: &[u8]| -> Result<Certificate, Box<dyn std::error::Error>> {
            let content = CertificateDer::from_pem_slice(pem)?.to_vec();
            Ok(Certificate { cert_type: "X.509".into(), content })
        };
        let certificate_chain = vec![certificate(include_bytes!("testdata/server.crt"))?];
        let creation_time = SystemTime::now();
        let key = PrivateKeyEntry { creation_time, private_key: vec![1; 32], certificate_chain };
        let ca = certificate(include_bytes!("testdata/ca.crt"))?;
        let entry = TrustedCertificateEntry { creation_time, certificate: ca };
        let mut store = KeyStore::new();
        store.set_trusted_certificate_entry("ca", entry)?;
        store.set_private_key_entry("server", key, b"secret")?;
        let mut bytes = Vec::new();
        store.store(&mut bytes, b"secret")?;
        let unchecked = Keystore::parse(&bytes, None, "")?;
        assert_eq!(unchecked.trusted.matches("-----BEGIN CERTIFICATE-----").count(), 2);
        assert_eq!(unchecked.key, "");
        assert!(Keystore::parse(&bytes, Some(""), "").is_err());
        assert_ne!(Keystore::parse(&bytes, Some("secret"), "secret")?.key, "");
        Ok(())
    }

    fn verifies(root: &[u8], name: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from_pem_slice(root)?)?;
        let algorithms = default_provider().signature_verification_algorithms;
        let chain = Chain { roots, algorithms };
        let server = CertificateDer::from_pem_slice(include_bytes!("testdata/server.crt"))?;
        let name = ServerName::try_from(name)?;
        Ok(chain.verify_server_cert(&server, &[], &name, &[], UnixTime::now()).is_ok())
    }

    #[test]
    fn a_keystore_context_trusts_its_certificates_whatever_the_server_name()
    -> Result<(), Box<dyn std::error::Error>> {
        assert!(verifies(include_bytes!("testdata/ca.crt"), "localhost")?);
        assert!(verifies(include_bytes!("testdata/ca.crt"), "nats.example.com")?);
        assert!(!verifies(include_bytes!("testdata/self.crt"), "localhost")?);
        Ok(())
    }
}

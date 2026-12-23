use std::fs::read;

use jks::KeyStore;
use p12_keystore::{KeyStore as Pkcs12, KeyStoreEntry, Pkcs12ImportPolicy};
use pem::{Pem, encode, encode_many};
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::pki_types::pem::{Error as PemError, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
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
        Self::parse(&read(path)?, password, key_password)
    }

    fn parse(bytes: &[u8], password: &str, key_password: &str) -> Result<Self, KeystoreError> {
        let mut found = Found::default();
        if bytes.starts_with(&JKS) {
            let mut store = KeyStore::new();
            store.load(bytes, password.as_bytes())?;
            for alias in store.aliases() {
                if store.is_trusted_certificate_entry(&alias) {
                    let entry = store.get_trusted_certificate_entry(&alias)?;
                    found.trusted.push(entry.certificate.content);
                } else {
                    let entry = store.get_private_key_entry(&alias, key_password.as_bytes())?;
                    let chain = entry.certificate_chain.into_iter();
                    let chain = chain.map(|of| of.content).collect();
                    found.key(entry.private_key, chain);
                }
            }
        } else {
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
        self.config(false)
    }

    pub fn tls_or_system_roots(&self) -> Result<ClientConfig, KeystoreError> {
        self.config(self.trusted.is_empty())
    }

    fn config(&self, system: bool) -> Result<ClientConfig, KeystoreError> {
        let certificates = |text: &str| {
            CertificateDer::pem_slice_iter(text.as_bytes()).collect::<Result<Vec<_>, _>>()
        };
        let mut roots = RootCertStore::empty();
        certificates(&self.trusted)?.into_iter().try_for_each(|root| roots.add(root))?;
        if system {
            roots.add_parsable_certificates(system_roots());
        }

        let builder = ClientConfig::builder_with_provider(default_provider().into())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots);
        if self.key.is_empty() {
            return Ok(builder.with_no_client_auth());
        }
        let key = PrivateKeyDer::from_pem_slice(self.key.as_bytes())?;
        Ok(builder.with_client_auth_cert(certificates(&self.chain)?, key)?)
    }
}

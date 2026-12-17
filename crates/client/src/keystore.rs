use std::fs::read;

use jks::KeyStore;
use p12_keystore::{KeyStore as Pkcs12, KeyStoreEntry, Pkcs12ImportPolicy};
use pem::{Pem, encode, encode_many};

const JKS: [u8; 4] = [0xFE, 0xED, 0xFE, 0xED];

#[derive(Debug, thiserror::Error)]
pub enum KeystoreError {
    #[error("cannot read the keystore")]
    Io(#[from] std::io::Error),
    #[error("the JKS keystore or its password is not valid")]
    Jks(#[from] jks::KeyStoreError),
    #[error("the PKCS#12 keystore or its password is not valid")]
    Pkcs12(#[from] p12_keystore::error::Error),
}

#[derive(Debug, Default)]
pub struct Keystore {
    pub trusted: String,
    pub chain: String,
    pub key: String,
}

#[derive(Default)]
struct Found {
    trusted: Vec<Pem>,
    store: Keystore,
}

fn certificate(content: impl Into<Vec<u8>>) -> Pem {
    Pem::new("CERTIFICATE", content)
}

impl Found {
    fn key(&mut self, key: impl Into<Vec<u8>>, chain: Vec<Pem>) {
        self.store.chain = encode_many(&chain);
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
                    found.trusted.push(certificate(entry.certificate.content));
                } else {
                    let entry = store.get_private_key_entry(&alias, key_password.as_bytes())?;
                    let chain = entry.certificate_chain.into_iter();
                    let chain = chain.map(|of| certificate(of.content)).collect();
                    found.key(entry.private_key, chain);
                }
            }
        } else {
            let store = Pkcs12::from_pkcs12(bytes, password, Pkcs12ImportPolicy::Relaxed)?;
            for (_, entry) in store.entries() {
                match entry {
                    KeyStoreEntry::Certificate(of) => found.trusted.push(certificate(of.as_der())),
                    KeyStoreEntry::PrivateKeyChain(of) => {
                        let chain = of.certs().iter().map(|of| certificate(of.as_der())).collect();
                        found.key(of.key().as_der(), chain);
                    }
                    KeyStoreEntry::Secret(_) => {}
                }
            }
        }
        Ok(Self { trusted: encode_many(&found.trusted), ..found.store })
    }
}

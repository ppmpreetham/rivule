mod error;
mod files;
mod key;
mod pbe;
mod settings;
mod verifier;
mod x509;

use std::fs::OpenOptions;
#[cfg(unix)]
use std::fs::Permissions;
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use arrayvec::ArrayVec;
use pem::{Pem, encode};
use rivule_client::{certificates_pem, system_roots};
use rustls::client::ResolvesClientCert;
use rustls::client::danger::ServerCertVerifier;
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::{ClientConfig, RootCertStore};
#[cfg(unix)]
use tempfile::Builder;
use tempfile::TempDir;
#[cfg(not(unix))]
use tempfile::tempdir;
use tokio_postgres::config::{SslMode, SslNegotiation};
use tokio_postgres_rustls::MakeRustlsConnect;
use zeroize::Zeroizing;

pub use error::Error;

pub use settings::{Raw, Settings, keys};

use settings::{Factory, TlsMode};
use verifier::Verifier;

const ALPN: &[u8] = b"postgresql";

type Secret = Zeroizing<Vec<u8>>;

pub struct Identity {
    chain: Vec<CertificateDer<'static>>,
    key: Secret,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fallback {
    Never,
    Encrypted,
    Plain,
}

pub struct Session {
    mode: TlsMode,
    fallback: Fallback,
    direct: bool,
    roots: Option<Vec<CertificateDer<'static>>>,
    identity: Option<Identity>,
}

pub struct Files {
    pub mode: &'static str,
    pub direct: bool,
    directory: Option<TempDir>,
    names: ArrayVec<(&'static str, &'static str), 3>,
}

impl Settings {
    pub fn load(&self) -> Result<Session, Error> {
        self.load_as(self.mode)
    }

    pub fn encrypted(&self) -> Result<Session, Error> {
        self.load_as(TlsMode::Require)
    }

    fn load_as(&self, requested: TlsMode) -> Result<Session, Error> {
        let mode =
            if self.direct && requested == TlsMode::Prefer { TlsMode::Require } else { requested };
        let direct = self.direct && mode >= TlsMode::Require;
        let fallback = match requested {
            TlsMode::Allow => Fallback::Encrypted,
            TlsMode::Prefer => Fallback::Plain,
            _ => Fallback::Never,
        };
        if mode == TlsMode::Disable {
            return Ok(Session { mode, fallback, direct, roots: None, identity: None });
        }
        let roots = match &self.factory {
            Factory::LibPq(settings) if mode.verifies() => {
                let path = settings.root.as_deref();
                let path =
                    path.map_or_else(|| format!("{}root.crt", files::directory()), str::to_owned);
                Some(files::roots(&path)?)
            }
            Factory::LibPq(_) | Factory::NonValidating => None,
            Factory::DefaultJava => Some(system_roots()),
            Factory::SingleCertificate(source) => Some(vec![files::single(source)?]),
        };
        let identity = match &self.factory {
            Factory::LibPq(settings) => key::identity(settings, &files::directory())?,
            _ => None,
        };
        Ok(Session { mode, fallback, direct, roots, identity })
    }
}

impl Session {
    pub const fn ssl_mode(&self) -> SslMode {
        match self.mode {
            TlsMode::Disable | TlsMode::Allow => SslMode::Disable,
            TlsMode::Prefer => SslMode::Prefer,
            TlsMode::Require | TlsMode::VerifyCa | TlsMode::VerifyFull => SslMode::Require,
        }
    }

    pub const fn fallback(&self) -> Fallback {
        self.fallback
    }

    pub const fn negotiation(&self) -> SslNegotiation {
        if self.direct { SslNegotiation::Direct } else { SslNegotiation::Postgres }
    }

    pub fn connector(self, host: &str) -> Result<MakeRustlsConnect, Error> {
        let provider = default_provider();
        let roots = self.roots.map(|roots| {
            let mut store = RootCertStore::empty();
            let (_, ignored) = store.add_parsable_certificates(roots);
            if ignored > 0 {
                tracing::warn!(ignored, "root certificates that cannot be parsed are ignored");
            }
            store
        });
        let host = (self.mode == TlsMode::VerifyFull).then(|| host.into());
        let algorithms = provider.signature_verification_algorithms;
        let resolver: Option<Box<dyn ResolvesClientCert>> = match self.identity {
            Some(Identity { chain, key }) => {
                let key = provider
                    .key_provider
                    .load_private_key(PrivatePkcs8KeyDer::from(key.to_vec()).into())?;
                Some(Box::new(SingleCertAndKey::from(CertifiedKey::new(chain, key))))
            }
            None => None,
        };
        let verifier: Box<dyn ServerCertVerifier> = Box::new(Verifier { roots, host, algorithms });
        let builder = ClientConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(verifier.into());
        let mut config = match resolver {
            Some(resolver) => builder.with_client_cert_resolver(resolver.into()),
            None => builder.with_no_client_auth(),
        };
        if self.direct {
            config.alpn_protocols = vec![ALPN.to_vec()];
        }
        Ok(MakeRustlsConnect::new(config))
    }

    pub fn files(self) -> Result<Files, Error> {
        let mode = match (self.mode, &self.roots) {
            (TlsMode::Require | TlsMode::VerifyCa | TlsMode::VerifyFull, None) => TlsMode::Require,
            (TlsMode::Require, Some(_)) => TlsMode::VerifyCa,
            (mode, _) => mode,
        };
        let certificates = |chain: &[CertificateDer<'_>]| Zeroizing::new(certificates_pem(chain));
        let roots = self.roots.filter(|_| mode.verifies());
        let roots = roots.map(|roots| ("sslrootcert", "root.crt", certificates(&roots)));
        let identity = self.identity.map(|Identity { chain, key }| {
            let key = Zeroizing::new(encode(&Pem::new("PRIVATE KEY", key.as_slice())));
            [("sslcert", "client.crt", certificates(&chain)), ("sslkey", "client.key", key)]
        });
        let documents: ArrayVec<_, 3> =
            roots.into_iter().chain(identity.into_iter().flatten()).collect();
        let directory = if documents.is_empty() { None } else { Some(folder()?) };
        if let Some(folder) = &directory {
            for (_, name, text) in &documents {
                private(&folder.path().join(name), text)?;
            }
        }
        let names = documents.into_iter().map(|(option, name, _)| (option, name)).collect();
        Ok(Files { mode: mode.name(), direct: self.direct, directory, names })
    }
}

impl Files {
    pub fn close(self) {
        if let Some(folder) = self.directory
            && let Err(error) = folder.close()
        {
            tracing::warn!(%error, "the TLS files of the replication connection cannot be deleted");
        }
    }

    pub fn paths(&self) -> impl Iterator<Item = (&'static str, PathBuf)> {
        self.directory.iter().flat_map(|folder| {
            self.names.iter().map(|&(option, name)| (option, folder.path().join(name)))
        })
    }
}

#[cfg(unix)]
fn folder() -> io::Result<TempDir> {
    Builder::new().permissions(Permissions::from_mode(0o700)).tempdir()
}

#[cfg(not(unix))]
fn folder() -> io::Result<TempDir> {
    tempdir()
}

fn private(path: &Path, text: &str) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path)?.write_all(text.as_bytes())
}

#[cfg(test)]
mod tests {
    use std::fs::read_to_string;

    use tokio_postgres::config::SslMode;

    use super::Fallback;
    use super::settings::{Factory, LibPq, Settings, Source, TlsMode};

    const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/tls/testdata/");
    const CA: &str = include_str!("testdata/ca.crt");

    fn settings(mode: TlsMode, factory: Factory) -> Settings {
        Settings { mode, direct: false, factory }
    }

    fn written(settings: &Settings) -> (&'static str, Vec<(&'static str, String)>) {
        let files = settings.load().expect("session").files().expect("files");
        let paths =
            files.paths().map(|(option, path)| (option, read_to_string(path).expect("file")));
        (files.mode, paths.collect())
    }

    #[test]
    fn allow_starts_plain_and_prefer_falls_back_like_pgjdbc() {
        let session = |mode, direct| {
            let session = Settings { mode, direct, factory: Factory::NonValidating }.load();
            let session = session.expect("session");
            (session.ssl_mode(), session.fallback())
        };
        assert_eq!(session(TlsMode::Allow, false), (SslMode::Disable, Fallback::Encrypted));
        assert_eq!(session(TlsMode::Prefer, false), (SslMode::Prefer, Fallback::Plain));
        assert_eq!(session(TlsMode::Prefer, true), (SslMode::Require, Fallback::Plain));
        assert_eq!(session(TlsMode::Require, false), (SslMode::Require, Fallback::Never));
        assert_eq!(session(TlsMode::Disable, false), (SslMode::Disable, Fallback::Never));
    }

    #[test]
    fn unchecked_certificates_need_no_files() {
        assert_eq!(
            written(&settings(TlsMode::VerifyFull, Factory::NonValidating)),
            ("require", Vec::new())
        );
        assert_eq!(written(&settings(TlsMode::Prefer, Factory::default())), ("prefer", Vec::new()));
        assert_eq!(
            written(&settings(TlsMode::Disable, Factory::DefaultJava)),
            ("disable", Vec::new())
        );
    }

    #[test]
    fn checked_roots_are_written_as_pem() {
        let single = Factory::SingleCertificate(Source::Text(CA.into()));
        let (mode, files) = written(&settings(TlsMode::Require, single));
        assert_eq!((mode, files.len(), files[0].0), ("verify-ca", 1, "sslrootcert"));
        assert!(files[0].1.contains("BEGIN CERTIFICATE"));
        let root = LibPq { root: Some(format!("{DATA}ca.der")), ..LibPq::default() };
        let (mode, files) = written(&settings(TlsMode::VerifyFull, Factory::LibPq(root)));
        assert_eq!((mode, files.len()), ("verify-full", 1));
    }

    #[test]
    fn the_client_key_is_written_as_pkcs8_pem() {
        let identity = LibPq {
            certificate: Some(format!("{DATA}rsa.crt")),
            key: Some(format!("{DATA}rsa.p12")),
            password: Some("secret".into()),
            ..LibPq::default()
        };
        let (mode, files) = written(&settings(TlsMode::Require, Factory::LibPq(identity)));
        let options: Vec<_> = files.iter().map(|(option, _)| *option).collect();
        assert_eq!((mode, options), ("require", vec!["sslcert", "sslkey"]));
        assert!(files[1].1.contains("BEGIN PRIVATE KEY"));
    }

    #[test]
    fn direct_negotiation_turns_prefer_into_require() {
        let direct = Settings { mode: TlsMode::Prefer, direct: true, factory: Factory::default() };
        let files = direct.load().expect("session").files().expect("files");
        assert_eq!((files.mode, files.direct), ("require", true));
        let allow = Settings { mode: TlsMode::Allow, direct: true, factory: Factory::default() };
        let files = allow.load().expect("session").files().expect("files");
        assert_eq!((files.mode, files.direct), ("allow", false));
    }
}

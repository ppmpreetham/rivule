mod connect;
mod error;
mod files;
mod key;
mod pbe;
mod pkix;
mod settings;
mod verifier;
mod x509;

use std::sync::Arc;
use std::time::Duration;

use rivule_client::system_roots;
use rivule_config::java_int;
use rustls::ClientConfig;
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::pki_types::CertificateDer;
use tokio::sync::oneshot::{Receiver, channel};
use tokio_postgres::config::{SslMode, SslNegotiation};
use zeroize::Zeroizing;

pub use connect::{CONNECT_TIMEOUT, Connector, Failure, Tls, timed_out};
pub use error::Error;

pub use settings::{Raw, Settings, keys};

use connect::Client;
use pkix::Cert;
use settings::{Factory, TlsMode};
use verifier::Verifier;

const ALPN: &[u8] = b"postgresql";
const RESPONSE_MILLIS: u64 = 5000;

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

#[derive(Clone, Copy)]
pub struct Session<'s> {
    settings: &'s Settings,
    mode: TlsMode,
    fallback: Fallback,
    direct: bool,
}

struct Trust {
    roots: Option<Vec<CertificateDer<'static>>>,
    identity: Result<Option<Identity>, Error>,
}

impl Settings {
    pub const fn load(&self) -> Session<'_> {
        self.load_as(self.mode)
    }

    pub const fn encrypted(&self) -> Session<'_> {
        self.load_as(TlsMode::Require)
    }

    const fn load_as(&self, requested: TlsMode) -> Session<'_> {
        let mode = if self.direct && matches!(requested, TlsMode::Prefer) {
            TlsMode::Require
        } else {
            requested
        };
        let direct = self.direct && mode.encrypts();
        let fallback = match requested {
            TlsMode::Allow => Fallback::Encrypted,
            TlsMode::Prefer => Fallback::Plain,
            _ => Fallback::Never,
        };
        Session { settings: self, mode, fallback, direct }
    }
}

impl<'s> Session<'s> {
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

    pub fn response_timeout(&self) -> Result<Option<Duration>, Error> {
        let Some(text) = self.settings.response.as_deref() else {
            return Ok(Some(Duration::from_millis(RESPONSE_MILLIS)));
        };
        let millis = java_int::<i32>(text).ok_or_else(|| Error::ResponseTimeout(text.into()))?;
        let millis = u64::try_from(millis).map_err(|_| Error::NegativeTimeout(error::Negative))?;
        Ok((millis > 0).then(|| Duration::from_millis(millis)))
    }

    pub const fn connector(self) -> Connector<'s> {
        Connector(self)
    }

    const fn checks_name(&self) -> bool {
        matches!(self.mode, TlsMode::VerifyFull)
    }

    fn trust(&self) -> Result<Trust, Error> {
        if self.mode == TlsMode::Disable {
            return Ok(Trust { roots: None, identity: Ok(None) });
        }
        let identity = match &self.settings.factory {
            Factory::LibPq(settings) => key::identity(settings, &files::directory()),
            _ => Ok(None),
        };
        let roots = match &self.settings.factory {
            Factory::LibPq(settings) if self.mode.verifies() => {
                let path = settings.root.as_deref();
                let path =
                    path.map_or_else(|| format!("{}root.crt", files::directory()), str::to_owned);
                Some(files::roots(&path)?)
            }
            Factory::LibPq(_) | Factory::NonValidating => None,
            Factory::DefaultJava => Some(system_roots()),
            Factory::SingleCertificate(source) => Some(vec![files::single(source)?]),
        };
        Ok(Trust { roots, identity })
    }

    fn config(&self) -> Result<(ClientConfig, Receiver<Error>), Error> {
        let Trust { roots, identity } = self.trust()?;
        let provider = default_provider();
        let roots = roots.map(|mut roots| {
            let count = roots.len();
            roots.retain(|root| Cert::parse(root).is_some());
            let ignored = count - roots.len();
            if ignored > 0 {
                tracing::warn!(ignored, "root certificates that cannot be parsed are ignored");
            }
            roots
        });
        let (refused, refusal) = channel();
        let client = Client::new(identity, &provider, refused);
        let algorithms = provider.signature_verification_algorithms;
        let jdk = matches!(self.settings.factory, Factory::DefaultJava);
        let verifier = Verifier { roots, jdk, algorithms };
        let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_client_cert_resolver(Arc::new(client));
        if self.direct {
            config.alpn_protocols = vec![ALPN.to_vec()];
        }
        Ok((config, refusal))
    }
}

#[cfg(test)]
mod tests {
    use tokio_postgres::config::{SslMode, SslNegotiation};

    use super::Fallback;
    use super::settings::{Factory, LibPq, Settings, TlsMode};

    const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/tls/testdata/");

    fn settings(mode: TlsMode, factory: Factory) -> Settings {
        Settings { mode, direct: false, factory, response: None }
    }

    #[test]
    fn allow_starts_plain_and_prefer_falls_back_like_pgjdbc() {
        let session = |mode, direct| {
            let factory = Factory::NonValidating;
            let settings = Settings { mode, direct, factory, response: None };
            let session = settings.load();
            (session.ssl_mode(), session.fallback())
        };
        assert_eq!(session(TlsMode::Allow, false), (SslMode::Disable, Fallback::Encrypted));
        assert_eq!(session(TlsMode::Prefer, false), (SslMode::Prefer, Fallback::Plain));
        assert_eq!(session(TlsMode::Prefer, true), (SslMode::Require, Fallback::Plain));
        assert_eq!(session(TlsMode::Require, false), (SslMode::Require, Fallback::Never));
        assert_eq!(session(TlsMode::Disable, false), (SslMode::Disable, Fallback::Never));
    }

    #[test]
    fn the_ssl_response_timeout_is_read_like_pgjdbc() {
        let timeout = |response: Option<&str>| {
            let factory = Factory::default();
            let response = response.map(str::to_owned);
            let settings = Settings { mode: TlsMode::Prefer, direct: false, factory, response };
            let limit = settings.load().response_timeout();
            limit
                .map(|limit| limit.map(|limit| limit.as_millis()))
                .map_err(|error| error.to_string())
        };
        assert_eq!(timeout(None), Ok(Some(5000)));
        assert_eq!(timeout(Some("250")), Ok(Some(250)));
        assert_eq!(timeout(Some("0")), Ok(None));
        assert_eq!(
            timeout(Some("-1")),
            Err(
                "Something unusual has occurred to cause the driver to fail. Please report this exception."
                    .into()
            )
        );
        assert_eq!(
            timeout(Some("1s")),
            Err("sslResponseTimeout parameter value must be an integer but was: 1s".into())
        );
    }

    #[test]
    fn direct_negotiation_turns_prefer_into_require() {
        let session =
            |mode| Settings { mode, direct: true, factory: Factory::default(), response: None };
        let direct = session(TlsMode::Prefer);
        let direct = direct.load();
        assert_eq!(
            (direct.ssl_mode(), direct.negotiation()),
            (SslMode::Require, SslNegotiation::Direct)
        );
        let allow = session(TlsMode::Allow);
        let (plain, upgraded) = (allow.load(), allow.encrypted());
        assert_eq!(
            (plain.ssl_mode(), plain.negotiation()),
            (SslMode::Disable, SslNegotiation::Postgres)
        );
        assert_eq!(upgraded.negotiation(), SslNegotiation::Direct);
    }

    #[test]
    fn a_broken_client_key_waits_for_the_server_to_ask_for_it() {
        let broken = LibPq {
            certificate: Some(format!("{DATA}rsa.crt")),
            key: Some(format!("{DATA}missing.pk8")),
            ..LibPq::default()
        };
        let keyed = settings(TlsMode::Require, Factory::LibPq(broken));
        assert!(keyed.load().config().is_ok());
        let missing = LibPq { root: Some(format!("{DATA}missing.crt")), ..LibPq::default() };
        let rooted = settings(TlsMode::VerifyCa, Factory::LibPq(missing));
        assert!(matches!(rooted.load().config(), Err(super::Error::OpenRoot(..))));
    }
}

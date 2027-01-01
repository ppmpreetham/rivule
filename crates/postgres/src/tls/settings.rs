use std::fmt::{self, Debug, Formatter};

use serde::Deserialize;

use super::error::Error;

const LIBPQ: &str = "org.postgresql.ssl.LibPQFactory";
const LIBPQ_JDBC4: &str = "org.postgresql.ssl.jdbc4.LibPQFactory";
const NON_VALIDATING: &str = "org.postgresql.ssl.NonValidatingFactory";
const DEFAULT_JAVA: &str = "org.postgresql.ssl.DefaultJavaSSLFactory";
const SINGLE_CERTIFICATE: &str = "org.postgresql.ssl.SingleCertValidatingFactory";
const HOSTNAME_VERIFIER: &str = "org.postgresql.ssl.PGjdbcHostnameVerifier";
const DIRECT: &str = "direct";
const PEM: &str = ".pem";

const PREFIXES: [&str; 2] = ["database.", "driver."];
const NAMES: [&str; 13] = [
    "ssl",
    "sslmode",
    "sslcert",
    "sslkey",
    "sslpassword",
    "sslrootcert",
    "sslfactory",
    "sslfactoryarg",
    "sslNegotiation",
    "sslhostnameverifier",
    "sslpasswordcallback",
    "pemKeyAlgorithm",
    "sslResponseTimeout",
];

pub fn keys() -> impl Iterator<Item = String> {
    PREFIXES.into_iter().flat_map(|prefix| NAMES.map(|name| format!("{prefix}{name}")))
}

#[derive(Default, Deserialize)]
pub struct Raw {
    ssl: Option<String>,
    sslmode: Option<String>,
    sslcert: Option<String>,
    sslkey: Option<String>,
    sslpassword: Option<String>,
    sslrootcert: Option<String>,
    sslfactory: Option<String>,
    sslfactoryarg: Option<String>,
    sslnegotiation: Option<String>,
    sslhostnameverifier: Option<String>,
    sslpasswordcallback: Option<String>,
    pemkeyalgorithm: Option<String>,
    sslresponsetimeout: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum TlsMode {
    Disable,
    Allow,
    #[default]
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl TlsMode {
    const ALL: [Self; 6] =
        [Self::Disable, Self::Allow, Self::Prefer, Self::Require, Self::VerifyCa, Self::VerifyFull];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Allow => "allow",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }

    pub const fn encrypts(self) -> bool {
        matches!(self, Self::Require | Self::VerifyCa | Self::VerifyFull)
    }

    pub const fn verifies(self) -> bool {
        matches!(self, Self::VerifyCa | Self::VerifyFull)
    }

    fn new(mode: Option<&str>, ssl: Option<&str>) -> Result<Self, Error> {
        match (mode, ssl) {
            (Some(text), _) => Self::ALL
                .into_iter()
                .find(|mode| mode.name().eq_ignore_ascii_case(text))
                .ok_or_else(|| Error::Mode(text.into())),
            (None, None) => Ok(Self::Prefer),
            (None, Some(text)) if text.eq_ignore_ascii_case("false") => Ok(Self::Prefer),
            (None, Some(text)) if text.is_empty() || text.eq_ignore_ascii_case("true") => {
                Ok(Self::VerifyFull)
            }
            (None, Some(text)) => Err(Error::Ssl(text.into())),
        }
    }
}

#[derive(Debug, Default)]
pub struct Settings {
    pub(super) mode: TlsMode,
    pub(super) direct: bool,
    pub(super) factory: Factory,
    pub(super) response: Option<String>,
}

#[derive(Debug)]
pub(super) enum Factory {
    LibPq(LibPq),
    NonValidating,
    DefaultJava,
    SingleCertificate(Source),
}

impl Default for Factory {
    fn default() -> Self {
        Self::LibPq(LibPq::default())
    }
}

#[derive(Default)]
pub(super) struct LibPq {
    pub(super) certificate: Option<String>,
    pub(super) key: Option<String>,
    pub(super) password: Option<String>,
    pub(super) root: Option<String>,
    pub(super) algorithm: Option<String>,
}

impl Debug for LibPq {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LibPq")
            .field("certificate", &self.certificate)
            .field("key", &self.key)
            .field("root", &self.root)
            .field("algorithm", &self.algorithm)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) enum Source {
    File(String),
    Variable(String),
    Text(String),
}

impl TryFrom<Raw> for Settings {
    type Error = Error;

    fn try_from(mut raw: Raw) -> Result<Self, Error> {
        let mode = TlsMode::new(raw.sslmode.as_deref(), raw.ssl.as_deref())?;
        let direct = raw.sslnegotiation.as_deref() == Some(DIRECT);
        if mode == TlsMode::VerifyFull
            && let Some(name) = raw.sslhostnameverifier.as_deref()
            && name != HOSTNAME_VERIFIER
        {
            return Err(Error::HostnameVerifier(name.into()));
        }
        let response = raw.sslresponsetimeout.take();
        let factory = if mode == TlsMode::Disable { Factory::default() } else { factory(raw)? };
        Ok(Self { mode, direct, factory, response })
    }
}

fn factory(raw: Raw) -> Result<Factory, Error> {
    match raw.sslfactory.as_deref() {
        None | Some(LIBPQ | LIBPQ_JDBC4) => {
            let pem = raw.sslkey.as_deref().is_some_and(|key| ends_with(key, PEM));
            if let Some(name) = raw.sslpasswordcallback.filter(|_| !pem) {
                return Err(Error::PasswordCallback(name.into()));
            }
            Ok(Factory::LibPq(LibPq {
                certificate: raw.sslcert,
                key: raw.sslkey,
                password: raw.sslpassword,
                root: raw.sslrootcert,
                algorithm: raw.pemkeyalgorithm,
            }))
        }
        Some(NON_VALIDATING) => Ok(Factory::NonValidating),
        Some(DEFAULT_JAVA) => Ok(Factory::DefaultJava),
        Some(SINGLE_CERTIFICATE) => source(raw.sslfactoryarg).map(Factory::SingleCertificate),
        Some(name) => Err(Error::Factory(name.into())),
    }
}

fn source(argument: Option<String>) -> Result<Source, Error> {
    let argument = argument.filter(|text| !text.is_empty()).ok_or(Error::NoArgument)?;
    let prefixed = |prefix| argument.strip_prefix(prefix).map(str::to_owned);
    if let Some(path) = prefixed("file:") {
        return Ok(Source::File(path));
    }
    if let Some(name) = prefixed("env:") {
        return Ok(Source::Variable(name));
    }
    if let Some(prefix) =
        ["classpath:", "sys:"].into_iter().find(|prefix| argument.starts_with(prefix))
    {
        return Err(Error::JavaArgument(prefix));
    }
    if argument.starts_with("-----BEGIN CERTIFICATE-----") {
        return Ok(Source::Text(argument));
    }
    Err(Error::Argument)
}

pub(super) fn ends_with(value: &str, suffix: &str) -> bool {
    value
        .len()
        .checked_sub(suffix.len())
        .and_then(|start| value.get(start..))
        .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix))
}

#[cfg(test)]
mod tests {
    use super::{Error, Factory, Raw, Settings, Source, TlsMode};

    fn settings(raw: Raw) -> Result<Settings, Error> {
        Settings::try_from(raw)
    }

    #[test]
    fn the_mode_follows_sslmode_then_ssl() {
        let mode = |sslmode: Option<&str>, ssl: Option<&str>| {
            let raw = Raw {
                sslmode: sslmode.map(str::to_owned),
                ssl: ssl.map(str::to_owned),
                ..Raw::default()
            };
            settings(raw).map(|settings| settings.mode)
        };
        assert_eq!(mode(None, None).ok(), Some(TlsMode::Prefer));
        assert_eq!(mode(Some("Verify-CA"), Some("x")).ok(), Some(TlsMode::VerifyCa));
        assert_eq!(mode(None, Some("")).ok(), Some(TlsMode::VerifyFull));
        assert_eq!(mode(None, Some("TRUE")).ok(), Some(TlsMode::VerifyFull));
        assert_eq!(mode(None, Some("False")).ok(), Some(TlsMode::Prefer));
        assert!(matches!(mode(None, Some("yes")), Err(Error::Ssl(_))));
        assert!(matches!(mode(Some("verify"), None), Err(Error::Mode(_))));
    }

    #[test]
    fn only_known_factories_are_accepted() {
        let factory = |name: &str, argument: Option<&str>| {
            let raw = Raw {
                sslfactory: Some(name.into()),
                sslfactoryarg: argument.map(str::to_owned),
                ..Raw::default()
            };
            settings(raw).map(|settings| settings.factory)
        };
        let libpq = factory("org.postgresql.ssl.jdbc4.LibPQFactory", None);
        assert!(matches!(libpq, Ok(Factory::LibPq(_))));
        let none = factory("org.postgresql.ssl.NonValidatingFactory", None);
        assert!(matches!(none, Ok(Factory::NonValidating)));
        let java = factory("org.postgresql.ssl.DefaultJavaSSLFactory", None);
        assert!(matches!(java, Ok(Factory::DefaultJava)));
        let single = "org.postgresql.ssl.SingleCertValidatingFactory";
        let file = factory(single, Some("file:/a.crt"));
        assert!(
            matches!(file, Ok(Factory::SingleCertificate(Source::File(path))) if path == "/a.crt")
        );
        assert!(matches!(factory(single, None), Err(Error::NoArgument)));
        assert!(matches!(factory(single, Some("sys:x")), Err(Error::JavaArgument("sys:"))));
        assert!(matches!(factory(single, Some("x")), Err(Error::Argument)));
        assert!(matches!(factory("com.example.Factory", None), Err(Error::Factory(_))));
        let disabled = Raw {
            sslmode: Some("disable".into()),
            sslfactory: Some("com.example.Factory".into()),
            ..Raw::default()
        };
        assert!(settings(disabled).is_ok());
    }

    #[test]
    fn classes_are_refused_only_where_pgjdbc_loads_them() {
        let verifier = |mode: &str| Raw {
            sslmode: Some(mode.into()),
            sslhostnameverifier: Some("com.example.Verifier".into()),
            ..Raw::default()
        };
        assert!(settings(verifier("verify-ca")).is_ok());
        assert!(matches!(settings(verifier("verify-full")), Err(Error::HostnameVerifier(_))));
        let callback = |key: &str| Raw {
            sslkey: Some(key.into()),
            sslpasswordcallback: Some("com.example.Callback".into()),
            ..Raw::default()
        };
        assert!(settings(callback("client.PEM")).is_ok());
        assert!(matches!(settings(callback("client.pk8")), Err(Error::PasswordCallback(_))));
    }

    #[test]
    fn direct_negotiation_needs_the_exact_value() {
        let negotiation = |text: &str| Raw { sslnegotiation: Some(text.into()), ..Raw::default() };
        assert!(settings(negotiation("direct")).is_ok_and(|settings| settings.direct));
        assert!(settings(negotiation("Direct")).is_ok_and(|settings| !settings.direct));
    }
}

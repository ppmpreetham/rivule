use std::error::Error as _;
use std::fmt::{self, Display, Formatter};
use std::io::ErrorKind;
use std::iter::successors;
use std::time::Duration;

use rivule_engine::Problems;
use rustls::{AlertDescription, CertificateError};
use tokio::time::timeout;

use super::catalog::{self, Usage};
use super::config::Config;
use super::error::{Error, Pgjdbc};
use super::replication::Failure as Connecting;
use super::tls::{Error as TlsError, Failure as TlsFailure};

const HOST: &str = "database.hostname";
const READ_ONLY_VERSION: i32 = 13;
const ROLES: &str = "SELECT r.rolcanlogin AS rolcanlogin, r.rolreplication AS rolreplication, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rds_superuser') AS BOOL) IS TRUE AS aws_superuser, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rdsadmin') AS BOOL) IS TRUE AS aws_admin, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rdsrepladmin') AS BOOL) IS TRUE AS aws_repladmin, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rds_replication') AS BOOL) IS TRUE AS aws_replication \
    FROM pg_roles r WHERE r.rolname = current_user";

const REFUSED: &str = "Check that the hostname and port are correct and that the postmaster is accepting TCP/IP connections.";

enum Failure {
    Sql { error: Error, opening: bool },
    ReadOnly,
}

impl Failure {
    const fn opening(error: Error) -> Self {
        Self::Sql { error, opening: true }
    }
}

impl From<tokio_postgres::Error> for Failure {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Sql { error: error.into(), opening: false }
    }
}

struct Jdbc<'c>(&'c Config);

impl Display for Jdbc<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Config { host, port, database, .. } = self.0;
        write!(formatter, "jdbc:postgresql://{host}:{port}/{database}")
    }
}

const PKIX: &str = "PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target";

enum Opening<'e> {
    Refused,
    Failed,
    Protocol,
    NoTls,
    Setup,
    Handshake(&'e TlsFailure),
    Pkix,
    Alert(&'static str),
    Tls(&'e dyn std::error::Error),
}

fn rustls_error(failure: &TlsFailure) -> Option<&rustls::Error> {
    let TlsFailure::Handshake(io) = failure else { return None };
    io.get_ref()?.downcast_ref()
}

const fn jsse(alert: AlertDescription) -> Option<&'static str> {
    use AlertDescription as A;
    Some(match alert {
        A::CloseNotify => "close_notify",
        A::UnexpectedMessage => "unexpected_message",
        A::BadRecordMac => "bad_record_mac",
        A::DecryptionFailed => "decryption_failed",
        A::RecordOverflow => "record_overflow",
        A::DecompressionFailure => "decompression_failure",
        A::HandshakeFailure => "handshake_failure",
        A::NoCertificate => "no_certificate",
        A::BadCertificate => "bad_certificate",
        A::UnsupportedCertificate => "unsupported_certificate",
        A::CertificateRevoked => "certificate_revoked",
        A::CertificateExpired => "certificate_expired",
        A::CertificateUnknown => "certificate_unknown",
        A::IllegalParameter => "illegal_parameter",
        A::UnknownCA => "unknown_ca",
        A::AccessDenied => "access_denied",
        A::DecodeError => "decode_error",
        A::DecryptError => "decrypt_error",
        A::ExportRestriction => "export_restriction",
        A::ProtocolVersion => "protocol_version",
        A::InsufficientSecurity => "insufficient_security",
        A::InternalError => "internal_error",
        A::InappropriateFallback => "inappropriate_fallback",
        A::UserCanceled => "user_canceled",
        A::NoRenegotiation => "no_renegotiation",
        A::MissingExtension => "missing_extension",
        A::UnsupportedExtension => "unsupported_extension",
        A::CertificateUnobtainable => "certificate_unobtainable",
        A::UnrecognisedName => "unrecognized_name",
        A::BadCertificateStatusResponse => "bad_certificate_status_response",
        A::BadCertificateHashValue => "bad_certificate_hash_value",
        A::UnknownPSKIdentity => "unknown_psk_identity",
        A::CertificateRequired => "certificate_required",
        A::NoApplicationProtocol => "no_application_protocol",
        _ => return None,
    })
}

impl<'e> Opening<'e> {
    fn of(error: &'e Error) -> Option<Self> {
        match error {
            Error::Query(error) => Self::query(error),
            Error::Replication(failure) => Self::failure(failure),
            _ => None,
        }
    }

    fn query(error: &'e tokio_postgres::Error) -> Option<Self> {
        let text = error.to_string();
        match text.as_str() {
            "connection closed" => return Some(Self::Failed),
            "unexpected message from server" => return Some(Self::Protocol),
            _ => {}
        }
        error.source()?;
        (text == "error communicating with the server").then_some(Self::Failed)
    }

    fn failure(failure: &'e Connecting) -> Option<Self> {
        let opening = match failure {
            Connecting::Io(io) if io.kind() == ErrorKind::ConnectionRefused => Self::Refused,
            Connecting::Io(_) => Self::Failed,
            Connecting::NoTls => Self::NoTls,
            Connecting::Protocol => Self::Protocol,
            Connecting::SslSetup => Self::Setup,
            Connecting::Tls(failure) => Self::tls(failure),
            _ => return None,
        };
        Some(opening)
    }

    fn tls(failure: &'e TlsFailure) -> Self {
        match failure {
            TlsFailure::Handshake(_) => match rustls_error(failure) {
                Some(rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)) => {
                    Self::Pkix
                }
                Some(rustls::Error::AlertReceived(alert)) if let Some(name) = jsse(*alert) => {
                    Self::Alert(name)
                }
                _ => Self::Tls(failure),
            },
            failure => Self::Handshake(failure),
        }
    }
}

fn handshake(formatter: &mut Formatter<'_>, failure: &TlsFailure) -> fmt::Result {
    match failure {
        TlsFailure::Settings(TlsError::Unusable(cause)) => write!(formatter, "{failure}: {cause}"),
        _ => write!(formatter, "{failure}"),
    }
}

struct Cause<'e> {
    config: &'e Config,
    error: &'e Error,
    opening: bool,
}

impl Display for Cause<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Config { host, port, .. } = self.config;
        match self.error {
            Error::Query(error) if error.as_db_error().is_some() => {
                return Pgjdbc(self.error).fmt(formatter);
            }
            error
                if self.opening
                    && let Some(opening) = Opening::of(error) =>
            {
                return match opening {
                    Opening::Refused => {
                        write!(formatter, "Connection to {host}:{port} refused. {REFUSED}")
                    }
                    Opening::Failed => formatter.write_str("The connection attempt failed."),
                    Opening::Protocol => {
                        formatter.write_str("Protocol error.  Session setup failed.")
                    }
                    Opening::Pkix => write!(formatter, "SSL error: {PKIX}"),
                    Opening::Alert(alert) => {
                        write!(formatter, "SSL error: Received fatal alert: {alert}")
                    }
                    Opening::NoTls => formatter.write_str("The server does not support SSL."),
                    Opening::Setup => write!(formatter, "{}", Connecting::SslSetup),
                    Opening::Handshake(failure) => handshake(formatter, failure),
                    Opening::Tls(cause) => write!(formatter, "SSL error: {cause}"),
                };
            }
            Error::Tls(TlsError::Unusable(_) | TlsError::Files(_)) => {}
            Error::Tls(error) => return write!(formatter, "{error}"),
            _ => {}
        }
        write!(formatter, "{}", self.error)?;
        for cause in successors(self.error.source(), |&cause| cause.source()) {
            write!(formatter, ": {cause}")?;
        }
        Ok(())
    }
}

impl Config {
    pub async fn verify(&self, mut problems: Problems) -> Result<(), Error> {
        if problems.is_empty() {
            let millis = self.validation_timeout;
            let limit = Duration::from_millis(u64::try_from(millis).unwrap_or_default());
            match timeout(limit, self.test()).await {
                Ok(Ok(())) => {}
                Ok(Err(Failure::Sql { error, opening })) => {
                    let cause: &dyn std::error::Error = &error;
                    tracing::error!(
                        error = cause,
                        "Failed testing connection for {} with user '{}'",
                        Jdbc(self),
                        self.user
                    );
                    let cause = Cause { config: self, error: &error, opening };
                    problems.report(
                        HOST,
                        format_args!("Error while validating connector config: {cause}"),
                    );
                }
                Ok(Err(Failure::ReadOnly)) => {
                    tracing::error!("Operation connection-validation failed");
                    problems.report(
                        HOST,
                        format_args!(
                            "Error during connection validation: io.debezium.DebeziumException: Read only is not supported for version minor to {READ_ONLY_VERSION}"
                        ),
                    );
                }
                Err(_) => {
                    tracing::error!("Operation connection-validation timed out after {millis} ms");
                    problems.report(
                        HOST,
                        format_args!("Connection validation timed out after {millis} ms"),
                    );
                }
            }
        }
        Ok(problems.finish()?)
    }

    async fn test(&self) -> Result<(), Failure> {
        let (client, _shutdown) =
            catalog::connect(self, Usage::Validate).await.map_err(Failure::opening)?;
        client.simple_query("SELECT version()").await?;
        tracing::info!(
            "Successfully tested connection for {} with user '{}'",
            Jdbc(self),
            self.user
        );
        let version = "SELECT current_setting('server_version_num')::int4 / 10000";
        let major: i32 = client.query_one(version, &[]).await?.get(0);
        if self.read_only && major < READ_ONLY_VERSION {
            return Err(Failure::ReadOnly);
        }
        let row = client.query_opt(ROLES, &[]).await?;
        let granted = row.is_some_and(|row| {
            row.get::<_, bool>(0) && (1..6).any(|column| row.get::<_, bool>(column))
        });
        if !granted {
            tracing::error!(
                "Postgres roles LOGIN and REPLICATION are not assigned to user: {}",
                self.user
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivule_config::Properties;
    use rivule_engine::Problems;

    use rustls::AlertDescription;

    use super::{Config, jsse};

    #[test]
    fn alerts_are_named_like_jsse() {
        let named = [
            (AlertDescription::HandshakeFailure, "handshake_failure"),
            (AlertDescription::UnknownCA, "unknown_ca"),
            (AlertDescription::CertificateRequired, "certificate_required"),
            (AlertDescription::NoApplicationProtocol, "no_application_protocol"),
            (AlertDescription::UnknownPSKIdentity, "unknown_psk_identity"),
            (AlertDescription::UnrecognisedName, "unrecognized_name"),
        ];
        for (alert, name) in named {
            assert_eq!(jsse(alert), Some(name));
        }
        assert_eq!(jsse(AlertDescription::Unknown(200)), None);
    }

    #[tokio::test]
    async fn a_bad_option_skips_the_connection_check() -> Result<(), Box<dyn std::error::Error>> {
        let text = "debezium.source.topic.prefix=t\ndebezium.source.database.hostname=127.0.0.1\n\
            debezium.source.database.port=1\ndebezium.source.database.user=u\n\
            debezium.source.database.dbname=d\ndebezium.source.snapshot.delay.ms=-1\n";
        let mut problems = Problems::default();
        let config = Config::read(&mut Properties::parse(text)?, &mut problems)?;
        let text = config.verify(problems).await.err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected"
            )
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_connection_is_a_problem_of_the_host()
    -> Result<(), Box<dyn std::error::Error>> {
        let text = "debezium.source.topic.prefix=t\ndebezium.source.database.hostname=127.0.0.1\n\
            debezium.source.database.port=1\ndebezium.source.database.user=u\n\
            debezium.source.database.dbname=d\n";
        let config = Config::new(&mut Properties::parse(text)?)?;
        let text = config.verify(Problems::default()).await.err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. Error while validating connector config: Connection to 127.0.0.1:1 refused. Check that the hostname and port are correct and that the postmaster is accepting TCP/IP connections."
            )
        );
        Ok(())
    }

    #[tokio::test]
    async fn refusals_wait_for_the_connection_check() -> Result<(), Box<dyn std::error::Error>> {
        let text = "debezium.source.topic.prefix=t\ndebezium.source.database.hostname=host.invalid\n\
            debezium.source.database.user=u\ndebezium.source.database.dbname=d\n\
            debezium.source.snapshot.locking.mode=custom\n\
            debezium.source.snapshot.locking.mode.custom.name=mine\n";
        let mut problems = Problems::default();
        let config = Config::read(&mut Properties::parse(text)?, &mut problems)?;
        let text = config.verify(problems).await.err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. Error while validating connector config: The connection attempt failed."
            )
        );
        Ok(())
    }
}

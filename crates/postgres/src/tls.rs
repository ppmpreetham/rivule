use std::fs::read;

use native_tls::{Certificate, Identity, TlsConnector};
use postgres_native_tls::MakeTlsConnector;
use tokio_postgres::config::SslMode;

use super::config::{Config, TlsMode};
use super::error::Error;

const PEM: &[u8] = b"-----BEGIN";

pub const fn mode(mode: TlsMode) -> SslMode {
    match mode {
        TlsMode::Disable => SslMode::Disable,
        TlsMode::Allow | TlsMode::Prefer => SslMode::Prefer,
        TlsMode::Require | TlsMode::VerifyCa | TlsMode::VerifyFull => SslMode::Require,
    }
}

pub fn connector(config: &Config) -> Result<MakeTlsConnector, Error> {
    if config.tls == TlsMode::Disable {
        return Ok(MakeTlsConnector::new(TlsConnector::new()?));
    }
    let verifies = config.tls.verifies();
    let mut builder = TlsConnector::builder();
    builder
        .danger_accept_invalid_certs(!verifies)
        .danger_accept_invalid_hostnames(config.tls != TlsMode::VerifyFull);
    if verifies {
        let path = config.root_certificate.as_ref().ok_or(Error::NoRoot(config.tls.name()))?;
        builder.disable_built_in_roots(true);
        let file = read(path)?;
        if !file.starts_with(PEM) && !file.windows(PEM.len()).any(|part| part == PEM) {
            return Err(Error::NotPem(path.as_str().into()));
        }
        for root in Certificate::stack_from_pem(&file)? {
            builder.add_root_certificate(root);
        }
    }
    match (&config.certificate, &config.private_key) {
        (Some(certificate), Some(key)) => {
            builder.identity(Identity::from_pkcs8(&read(certificate)?, &read(key)?)?);
        }
        (None, None) => {}
        _ => return Err(Error::Identity),
    }
    Ok(MakeTlsConnector::new(builder.build()?))
}

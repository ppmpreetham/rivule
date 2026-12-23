use std::borrow::Cow;
use std::env::var;
use std::fs::read;
use std::path::MAIN_SEPARATOR;

use rustls::pki_types::CertificateDer;

use super::error::Error;
use super::settings::Source;
use super::x509::{certificate, certificates};

pub fn directory() -> String {
    let (home, folder) =
        if cfg!(windows) { ("APPDATA", "postgresql") } else { ("HOME", ".postgresql") };
    let home = var(home).unwrap_or_else(|_| "null".into());
    format!("{home}{MAIN_SEPARATOR}{folder}{MAIN_SEPARATOR}")
}

pub fn roots(path: &str) -> Result<Vec<CertificateDer<'static>>, Error> {
    let bytes = read(path).map_err(|source| Error::OpenRoot(path.into(), source))?;
    let chain = certificates(&bytes).ok().filter(|chain| !chain.is_empty());
    chain.ok_or_else(|| Error::LoadRoot(path.into()))
}

pub fn single(source: &Source) -> Result<CertificateDer<'static>, Error> {
    let bytes = match source {
        Source::File(path) => Cow::Owned(read(path).map_err(|_| Error::SingleCertificate)?),
        Source::Variable(name) => {
            let text = var(name).ok().filter(|text| !text.is_empty());
            Cow::Owned(text.ok_or(Error::EmptyVariable)?.into_bytes())
        }
        Source::Text(text) => Cow::Borrowed(text.as_bytes()),
    };
    certificate(&bytes).map_err(|_| Error::SingleCertificate)
}

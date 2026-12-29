use std::borrow::Cow;
use std::env::var;
use std::fs::read;
use std::path::MAIN_SEPARATOR;

use rustls::pki_types::CertificateDer;

use super::error::Error;
use super::settings::Source;
use super::x509::{certificate, certificates};

#[cfg(windows)]
pub fn directory() -> String {
    let home = var("APPDATA").unwrap_or_else(|_| "null".into());
    format!("{home}{MAIN_SEPARATOR}postgresql{MAIN_SEPARATOR}")
}

#[cfg(unix)]
pub fn directory() -> String {
    format!("{}{MAIN_SEPARATOR}.postgresql{MAIN_SEPARATOR}", user_home())
}

#[cfg(unix)]
fn user_home() -> String {
    use nix::unistd::{Uid, User};
    let user = User::from_uid(Uid::current()).ok().flatten();
    let entry = user.map(|user| user.dir.to_string_lossy().into_owned());
    java_home(entry, var("HOME").ok())
}

#[cfg(unix)]
fn java_home(entry: Option<String>, home: Option<String>) -> String {
    entry
        .filter(|entry| entry.len() > 1)
        .or_else(|| home.filter(|home| !home.is_empty()))
        .unwrap_or_else(|| "?".into())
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

#[cfg(all(test, unix))]
mod tests {
    use super::java_home;

    #[test]
    fn the_home_folder_is_read_like_java_user_home() {
        let some = |text: &str| Some(text.to_owned());
        assert_eq!(java_home(some("/home/u"), some("/elsewhere")), "/home/u");
        assert_eq!(java_home(some("/"), some("/elsewhere")), "/elsewhere");
        assert_eq!(java_home(some(""), some("/elsewhere")), "/elsewhere");
        assert_eq!(java_home(None, some("/elsewhere")), "/elsewhere");
        assert_eq!(java_home(some("/"), some("")), "?");
        assert_eq!(java_home(None, None), "?");
    }
}

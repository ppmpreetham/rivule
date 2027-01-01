use std::borrow::Cow;
use std::env::var;
use std::fs::read;
use std::path::MAIN_SEPARATOR;

use rustls::pki_types::CertificateDer;

use super::error::Error;
use super::pkix::Cert;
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

#[cfg(windows)]
const SEPARATORS: [char; 2] = ['/', '\\'];
#[cfg(not(windows))]
const SEPARATORS: [char; 1] = ['/'];

pub fn java_path(path: &str) -> String {
    let (mut root, rest) = root(path);
    let names = rest.split(SEPARATORS).filter(|name| !name.is_empty());
    for (at, name) in names.enumerate() {
        if at > 0 {
            root.push(MAIN_SEPARATOR);
        }
        root.push_str(name);
    }
    root
}

#[cfg(windows)]
fn root(path: &str) -> (String, &str) {
    let separated = |text: &str| text.starts_with(SEPARATORS);
    if let Some(rest) =
        path.get(2..).filter(|_| path.starts_with(SEPARATORS) && separated(&path[1..]))
    {
        let mut parts = rest.splitn(3, SEPARATORS);
        if let (Some(server), Some(share)) = (parts.next(), parts.next())
            && !server.is_empty()
            && !share.is_empty()
        {
            return (format!("\\\\{server}\\{share}\\"), parts.next().unwrap_or_default());
        }
    }
    let drive = path.as_bytes();
    if drive.len() >= 2 && drive[0].is_ascii_alphabetic() && drive[1] == b':' {
        let rest = &path[2..];
        let root = if separated(rest) { format!("{}\\", &path[..2]) } else { path[..2].to_owned() };
        return (root, rest);
    }
    if separated(path) { (MAIN_SEPARATOR.to_string(), path) } else { (String::new(), path) }
}

#[cfg(not(windows))]
fn root(path: &str) -> (String, &str) {
    if path.starts_with(SEPARATORS) {
        (MAIN_SEPARATOR.to_string(), path)
    } else {
        (String::new(), path)
    }
}

pub fn roots(path: &str) -> Result<Vec<CertificateDer<'static>>, Error> {
    let bytes = read(path).map_err(|source| Error::OpenRoot(path.into(), source))?;
    let chain = certificates(&bytes).ok();
    let chain = chain
        .filter(|chain| !chain.is_empty() && chain.iter().all(|root| Cert::parse(root).is_some()));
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

#[cfg(test)]
mod tests {
    use super::super::error::Error;
    use super::{java_path, roots};

    const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/tls/testdata/pkix/");

    #[test]
    fn a_root_without_a_subject_fails_the_trust_load_like_java() {
        assert!(roots(&format!("{DATA}ca.crt")).is_ok());
        assert!(matches!(roots(&format!("{DATA}empty.crt")), Err(Error::LoadRoot(_))));
    }

    #[cfg(windows)]
    #[test]
    fn key_paths_print_like_a_windows_java_path() {
        assert_eq!(java_path("C:/keys//client.pk8"), "C:\\keys\\client.pk8");
        assert_eq!(java_path("C:\\keys\\"), "C:\\keys");
        assert_eq!(java_path("C:/"), "C:\\");
        assert_eq!(java_path("c:keys/a"), "c:keys\\a");
        assert_eq!(java_path("//server/share//keys/a"), "\\\\server\\share\\keys\\a");
        assert_eq!(java_path("/keys/a/"), "\\keys\\a");
        assert_eq!(java_path("keys/a"), "keys\\a");
    }

    #[cfg(not(windows))]
    #[test]
    fn key_paths_print_like_a_unix_java_path() {
        assert_eq!(
            java_path("//home//u/.postgresql/postgresql.pk8"),
            "/home/u/.postgresql/postgresql.pk8"
        );
        assert_eq!(java_path("keys/a/"), "keys/a");
        assert_eq!(java_path("/"), "/");
        assert_eq!(java_path("a\\b"), "a\\b");
    }
}

#[cfg(all(test, unix))]
mod home {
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

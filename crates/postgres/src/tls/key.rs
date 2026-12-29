use std::borrow::Cow;
#[cfg(unix)]
use std::fs::metadata;
use std::fs::read;
use std::io::{self, ErrorKind};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use base64::Engine;
use p12_keystore::{KeyStore, KeyStoreEntry, Pkcs12ImportPolicy, PrivateKeyChain};
use pkcs8::der::Decode;
use pkcs8::{ObjectIdentifier, PrivateKeyInfoRef};
use rivule_config::java_trim;
use rustls::pki_types::CertificateDer;
use x509_cert::Certificate;
use zeroize::Zeroizing;

use super::error::Error;
#[cfg(any(unix, windows))]
use super::files::java_path;
use super::pbe;
use super::settings::{LibPq, ends_with};
use super::x509::{JAVA, certificates};
use super::{Identity, Secret};

const USER: &str = "user";
const PEM_HEADER: &[u8] = b"BEGIN PRIVATE KEY";
const PEM_SCANNED: usize = 65_536;
const RSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
const RSA_PSS: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.10");
const EC: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
const DSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10040.4.1");
const ED25519: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.101.112");
const ED448: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.101.113");
const P256: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.7");
const P384: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.132.0.34");
const P521: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.132.0.35");
const CURVES: [ObjectIdentifier; 3] = [P256, P384, P521];
const ALGORITHMS: [(&str, &[ObjectIdentifier]); 7] = [
    ("RSA", &[RSA]),
    ("RSASSA-PSS", &[RSA_PSS]),
    ("EC", &[EC]),
    ("DSA", &[DSA]),
    ("EdDSA", &[ED25519, ED448]),
    ("Ed25519", &[ED25519]),
    ("Ed448", &[ED448]),
];

pub fn identity(settings: &LibPq, directory: &str) -> Result<Option<Identity>, Error> {
    let defaulted = settings.key.is_none() || settings.certificate.is_none();
    let key = path(settings.key.as_deref(), directory, "postgresql.pk8");
    let certificate = path(settings.certificate.as_deref(), directory, "postgresql.crt");
    let password = settings.password.as_deref();
    let algorithm = settings.algorithm.as_deref().unwrap_or("RSA");
    let contents = || read(&*key).map(Zeroizing::new);
    let found = if ends_with(&key, ".p12") || ends_with(&key, ".pfx") {
        pkcs12(&key, contents(), password)?
    } else if ends_with(&key, ".pem") {
        pem(contents(), &certificate, algorithm, Some(&key))?
    } else {
        let exists = !ends_with(&key, ".der") && !key.is_empty() && Path::new(&*key).exists();
        #[cfg(any(unix, windows))]
        if exists {
            permissions(&key)?;
        }
        let contents = contents();
        if exists && contents.as_ref().is_ok_and(|bytes| looks_like_pem(bytes)) {
            pem(contents, &certificate, algorithm, None)?
        } else {
            der(&certificate, &key, contents, password, defaulted)?
        }
    };
    found.map(usable).transpose()
}

fn usable(identity: Identity) -> Result<Identity, Error> {
    let info = PrivateKeyInfoRef::from_der(&identity.key).map_err(|_| Error::PemKey)?;
    let curve =
        info.algorithm.parameters.and_then(|curve| curve.decode_as::<ObjectIdentifier>().ok());
    match (info.algorithm.oid, curve) {
        (RSA | ED25519, _) => Ok(identity),
        (EC, Some(curve)) if CURVES.contains(&curve) => Ok(identity),
        (algorithm, _) => Err(Error::KeyAlgorithm(algorithm.to_string().into())),
    }
}

fn path<'a>(set: Option<&'a str>, directory: &str, name: &str) -> Cow<'a, str> {
    set.map_or_else(|| Cow::Owned(format!("{directory}{name}")), Cow::Borrowed)
}

fn looks_like_pem(bytes: &[u8]) -> bool {
    bytes[..bytes.len().min(PEM_SCANNED)].windows(PEM_HEADER.len()).any(|part| part == PEM_HEADER)
}

fn optional<T>(result: io::Result<T>, defaulted: bool) -> io::Result<Option<T>> {
    match result {
        Ok(found) => Ok(Some(found)),
        Err(error) if defaulted && error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn der(
    certificate: &str,
    key: &str,
    contents: io::Result<Secret>,
    password: Option<&str>,
    defaulted: bool,
) -> Result<Option<Identity>, Error> {
    if certificate.is_empty() {
        return Ok(None);
    }
    let bytes = optional(read(certificate), defaulted)
        .map_err(|source| Error::OpenCertificate(certificate.into(), source))?;
    let Some(bytes) = bytes else { return Ok(None) };
    let chain = certificates(&bytes).map_err(|_| Error::LoadCertificate(certificate.into()))?;
    let Some(first) = chain.first().filter(|_| !key.is_empty()) else { return Ok(None) };
    let algorithm = Certificate::from_der(first)
        .map_err(|_| Error::LoadCertificate(certificate.into()))?
        .tbs_certificate()
        .subject_public_key_info()
        .algorithm
        .oid;
    let Some(data) = optional(contents, defaulted).map_err(|_| Error::ReadKey(key.into()))? else {
        return Ok(None);
    };
    let key = match plain(&data, &[algorithm]) {
        Some(plain) => plain,
        None => encrypted(&data, key, password, algorithm)?,
    };
    Ok(Some(Identity { chain, key }))
}

fn plain(data: &[u8], algorithms: &[ObjectIdentifier]) -> Option<Secret> {
    let info = PrivateKeyInfoRef::from_der(data).ok()?;
    algorithms.contains(&info.algorithm.oid).then(|| Zeroizing::new(data.to_vec()))
}

fn encrypted(
    data: &[u8],
    path: &str,
    password: Option<&str>,
    algorithm: ObjectIdentifier,
) -> Result<Secret, Error> {
    let document = pbe::decrypt(data, path, password)?;
    plain(&document, &[algorithm]).ok_or_else(|| Error::DecryptKey(path.into()))
}

fn pem(
    contents: io::Result<Secret>,
    certificate: &str,
    algorithm: &str,
    unchecked: Option<&str>,
) -> Result<Option<Identity>, Error> {
    let chain = read(certificate).ok().and_then(|bytes| certificates(&bytes).ok());
    let chain = chain.ok_or(Error::CertificateChain)?;
    if chain.is_empty() {
        return Ok(None);
    }
    #[cfg(any(unix, windows))]
    if let Some(key) = unchecked {
        permissions(key)?;
    }
    let contents = contents.map_err(|_| Error::PemKey)?;
    let text = str::from_utf8(&contents).map_err(|_| Error::PemKey)?;
    let body: Zeroizing<String> = Zeroizing::new(
        text.split(['\r', '\n'])
            .filter(|line| !line.contains("BEGIN PRIVATE KEY"))
            .take_while(|line| !line.contains("END PRIVATE KEY"))
            .map(java_trim)
            .collect(),
    );
    let data = Zeroizing::new(JAVA.decode(body.as_bytes()).map_err(|_| Error::PemKey)?);
    let (_, algorithms) = ALGORITHMS
        .into_iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(algorithm))
        .ok_or(Error::PemKey)?;
    let key = plain(&data, algorithms).ok_or(Error::PemKey)?;
    Ok(Some(Identity { chain, key }))
}

fn pkcs12(
    path: &str,
    contents: io::Result<Secret>,
    password: Option<&str>,
) -> Result<Option<Identity>, Error> {
    let password = password.ok_or(Error::NoPassword)?;
    let bytes = contents.map_err(|_| Error::ReadKey(path.into()))?;
    let store = KeyStore::from_pkcs12(&bytes, password, Pkcs12ImportPolicy::Relaxed)
        .map_err(|_| Error::ReadKey(path.into()))?;
    let user = store.entries().find_map(|(alias, entry)| match entry {
        KeyStoreEntry::PrivateKeyChain(chain)
            if alias.eq_ignore_ascii_case(USER) && !chain.certs().is_empty() =>
        {
            Some(chain)
        }
        _ => None,
    });
    Ok(user.map(owned))
}

fn owned(entry: &PrivateKeyChain) -> Identity {
    let chain = entry.certs().iter().map(|of| CertificateDer::from(of.as_der().to_vec())).collect();
    Identity { chain, key: Zeroizing::new(entry.key().as_der().to_vec()) }
}

#[cfg(unix)]
fn permissions(path: &str) -> Result<(), Error> {
    let found = metadata(path)
        .map_err(|source| Error::PermissionsUnreadable(java_path(path).into(), source))?;
    let mode = found.mode() & 0o777;
    let forbidden = if found.uid() == 0 { 0o037 } else { 0o077 };
    if mode & forbidden == 0 {
        return Ok(());
    }
    let letters = (0..9)
        .rev()
        .map(|bit| if (mode >> bit) & 1 == 1 { char::from(b"rwx"[(8 - bit) % 3]) } else { '-' });
    Err(Error::Permissions(java_path(path).into(), letters.collect()))
}

#[cfg(windows)]
fn permissions(path: &str) -> Result<(), Error> {
    use windows_permissions::constants::{AceType, SeObjectType, SecurityInformation};
    use windows_permissions::wrappers::{GetNamedSecurityInfo, LookupAccountSid};
    use windows_permissions::{Ace, Sid};

    fn decoded(ace: &Ace) -> Option<(&Sid, u32)> {
        let kind = ace.ace_type();
        let decoded =
            matches!(kind, AceType::ACCESS_ALLOWED_ACE_TYPE | AceType::ACCESS_DENIED_ACE_TYPE);
        decoded.then(|| ace.sid().map(|sid| (sid, ace.mask().bits()))).flatten()
    }

    const READS: u32 = 0x0001 | 0x0008 | 0x0080;
    let unreadable = |source| Error::AclUnreadable(java_path(path).into(), source);
    let wanted = SecurityInformation::Owner | SecurityInformation::Dacl;
    let found =
        GetNamedSecurityInfo(path, SeObjectType::SE_FILE_OBJECT, wanted).map_err(unreadable)?;
    let Some(acl) = found.dacl() else { return Ok(()) };
    let name = |sid: &Sid| match LookupAccountSid(sid) {
        Ok((name, domain)) => format!("{}\\{}", domain.to_string_lossy(), name.to_string_lossy()),
        Err(_) => sid.to_string(),
    };
    for (sid, mask) in (0..acl.len()).filter_map(|at| acl.get_ace(at)).filter_map(decoded) {
        let principal = name(sid);
        let trusted = found.owner() == Some(sid)
            || principal == "NT AUTHORITY\\SYSTEM"
            || principal == "BUILTIN\\Administrators"
            || principal.ends_with("\\Administrators");
        if !trusted && mask & READS != 0 {
            return Err(Error::Readable(java_path(path).into(), principal));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::copy;
    #[cfg(unix)]
    use std::fs::{Permissions, set_permissions};
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use tempfile::{TempDir, tempdir};

    use super::{Error, Identity, LibPq, identity};

    #[cfg(windows)]
    fn owner() -> String {
        std::env::var("USERNAME").expect("USERNAME")
    }

    #[cfg(windows)]
    fn icacls(path: &Path, arguments: &[&str]) {
        let run = std::process::Command::new("icacls").arg(path).args(arguments).output();
        assert!(run.expect("icacls").status.success());
    }

    const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/tls/testdata/");

    struct Files(TempDir);

    impl Files {
        fn new(names: &[&str]) -> Self {
            let folder = tempdir().expect("folder");
            for name in names {
                let target = folder.path().join(Path::new(name).file_name().expect("name"));
                copy(Path::new(DATA).join(name), &target).expect("copy");
                #[cfg(unix)]
                set_permissions(&target, Permissions::from_mode(0o600)).expect("mode");
                #[cfg(windows)]
                {
                    let owner = owner();
                    icacls(&target, &["/setowner", &owner]);
                    icacls(&target, &["/inheritance:r", "/grant:r", &format!("{owner}:F")]);
                }
            }
            Self(folder)
        }

        fn path(&self, name: &str) -> String {
            self.0.path().join(name).to_string_lossy().into_owned()
        }

        fn load(
            &self,
            certificate: &str,
            key: &str,
            password: Option<&str>,
        ) -> Result<Option<Identity>, Error> {
            let settings = LibPq {
                certificate: Some(self.path(certificate)),
                key: Some(self.path(key)),
                password: password.map(str::to_owned),
                ..LibPq::default()
            };
            identity(&settings, "")
        }
    }

    fn loaded(result: Result<Option<Identity>, Error>) -> bool {
        result.is_ok_and(|identity| identity.is_some_and(|found| !found.chain.is_empty()))
    }

    #[test]
    fn pkcs8_keys_are_read_as_der_or_pem() {
        let files = Files::new(&["rsa.crt", "rsa.pk8", "rsa.pem", "ec.crt", "ec.der", "ec.pem"]);
        assert!(loaded(files.load("rsa.crt", "rsa.pk8", None)));
        assert!(loaded(files.load("rsa.crt", "rsa.pem", None)));
        assert!(loaded(files.load("ec.crt", "ec.der", None)));
        assert!(matches!(files.load("ec.crt", "ec.pem", None), Err(Error::PemKey)));
        assert!(matches!(files.load("rsa.crt", "ec.der", None), Err(Error::ReadKey(_))));
        let settings = LibPq {
            certificate: Some(files.path("ec.crt")),
            key: Some(files.path("ec.pem")),
            algorithm: Some("ec".into()),
            ..LibPq::default()
        };
        assert!(loaded(identity(&settings, "")));
    }

    #[test]
    fn keys_that_rustls_cannot_sign_with_are_refused() {
        let files = Files::new(&["rsa.crt", "ed448.pem"]);
        let settings = LibPq {
            certificate: Some(files.path("rsa.crt")),
            key: Some(files.path("ed448.pem")),
            algorithm: Some("Ed448".into()),
            ..LibPq::default()
        };
        assert!(matches!(identity(&settings, ""), Err(Error::KeyAlgorithm(_))));
    }

    #[test]
    fn pkcs1_keys_are_refused() {
        let files = Files::new(&["rsa.crt", "rsa-pkcs1.key"]);
        assert!(matches!(files.load("rsa.crt", "rsa-pkcs1.key", None), Err(Error::ReadKey(_))));
    }

    #[test]
    fn encrypted_keys_need_the_password() {
        let files = Files::new(&["rsa.crt", "rsa-encrypted.pk8"]);
        let load = |password| files.load("rsa.crt", "rsa-encrypted.pk8", password);
        assert!(matches!(load(None), Err(Error::NoPassword)));
        assert!(matches!(load(Some("wrong")), Err(Error::DecryptKey(_))));
        assert!(loaded(load(Some("secret"))));
    }

    #[test]
    fn java_pbe_keys_are_checked_after_decryption() {
        let files = Files::new(&["rsa.crt", "pbe/sha1-rc4-40.pk8", "pbe/sha1-2des.pk8"]);
        let load = |name, password| files.load("rsa.crt", name, password);
        assert!(loaded(load("sha1-rc4-40.pk8", Some("secret"))));
        assert!(matches!(load("sha1-rc4-40.pk8", Some("wrong")), Err(Error::DecryptKey(_))));
        assert!(matches!(load("sha1-2des.pk8", None), Err(Error::Algorithm(_))));
    }

    #[test]
    fn pkcs12_stores_give_the_user_entry() {
        let files = Files::new(&["rsa.p12", "other.p12"]);
        assert!(loaded(files.load("", "rsa.p12", Some("secret"))));
        assert!(files.load("", "other.p12", Some("secret")).is_ok_and(|found| found.is_none()));
        assert!(matches!(files.load("", "rsa.p12", Some("wrong")), Err(Error::ReadKey(_))));
        assert!(matches!(files.load("", "rsa.p12", None), Err(Error::NoPassword)));
    }

    #[test]
    fn missing_default_files_send_no_certificate() {
        let files = Files::new(&[]);
        let directory = format!("{}/", files.path("postgresql"));
        assert!(identity(&LibPq::default(), &directory).is_ok_and(|found| found.is_none()));
        let explicit = LibPq { certificate: Some(files.path("none.crt")), ..LibPq::default() };
        assert!(identity(&explicit, &directory).is_ok_and(|found| found.is_none()));
        let both = LibPq {
            certificate: Some(files.path("none.crt")),
            key: Some(files.path("none.pk8")),
            ..LibPq::default()
        };
        assert!(matches!(identity(&both, &directory), Err(Error::OpenCertificate(..))));
    }

    #[cfg(unix)]
    #[test]
    fn readable_keys_are_refused() {
        let files = Files::new(&["rsa.crt", "rsa.pk8", "rsa.pem"]);
        for key in ["rsa.pk8", "rsa.pem"] {
            set_permissions(files.path(key), Permissions::from_mode(0o644)).expect("mode");
            assert!(matches!(files.load("rsa.crt", key, None), Err(Error::Permissions(..))));
        }
        let missing = files.load("rsa.crt", "none.pem", None);
        assert!(matches!(missing, Err(Error::PermissionsUnreadable(..))));
    }

    #[cfg(windows)]
    #[test]
    fn keys_readable_by_other_principals_are_refused() {
        let files = Files::new(&["rsa.crt", "rsa.pk8", "rsa.pem"]);
        for key in ["rsa.pk8", "rsa.pem"] {
            assert!(loaded(files.load("rsa.crt", key, None)));
            icacls(Path::new(&files.path(key)), &["/grant", "*S-1-1-0:R"]);
            assert!(matches!(files.load("rsa.crt", key, None), Err(Error::Readable(..))));
        }
        let missing = files.load("rsa.crt", "none.pem", None);
        assert!(matches!(missing, Err(Error::AclUnreadable(..))));
    }
}

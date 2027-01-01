use std::borrow::Cow;
use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Invalid sslmode value: {0}")]
    Mode(Box<str>),
    #[error("Invalid ssl value: {0}")]
    Ssl(Box<str>),
    #[error("The SSLSocketFactory class provided {0} could not be instantiated.")]
    Factory(Box<str>),
    #[error("The HostnameVerifier class provided {0} could not be instantiated.")]
    HostnameVerifier(Box<str>),
    #[error("The password callback class provided {0} could not be instantiated.")]
    PasswordCallback(Box<str>),
    #[error("The sslfactoryarg property may not be empty.")]
    NoArgument,
    #[error(
        "The sslfactoryarg property must start with the prefix file:, classpath:, env:, sys:, or -----BEGIN CERTIFICATE-----."
    )]
    Argument,
    #[error("the sslfactoryarg prefix {0} reads from a JVM and cannot be used")]
    JavaArgument(&'static str),
    #[error("The environment variable containing the server's SSL certificate must not be empty.")]
    EmptyVariable,
    #[error("An error occurred reading the certificate")]
    SingleCertificate,
    #[error("Could not open SSL root certificate file {0}.")]
    OpenRoot(Box<str>, #[source] io::Error),
    #[error("Loading the SSL root certificate {0} into a TrustManager failed.")]
    LoadRoot(Box<str>),
    #[error("Could not open SSL certificate file {0}.")]
    OpenCertificate(Box<str>, #[source] io::Error),
    #[error("Loading the SSL certificate {0} into a KeyManager failed.")]
    LoadCertificate(Box<str>),
    #[error("Could not read SSL key file {0}.")]
    ReadKey(Box<str>),
    #[error("Could not decrypt SSL key file {0}.")]
    DecryptKey(Box<str>),
    #[error(
        "Could not find a java cryptographic algorithm: Cannot find any provider supporting {0}."
    )]
    Algorithm(Cow<'static, str>),
    #[error("Could not read password for SSL key file, console is not available.")]
    NoPassword,
    #[error("Could not load the private key")]
    PemKey,
    #[error("the client key algorithm {0} cannot be used for TLS")]
    KeyAlgorithm(Box<str>),
    #[error("Could not load cert chain")]
    CertificateChain,
    #[cfg(unix)]
    #[error("Could not read permissions for private key file \"{0}\"")]
    PermissionsUnreadable(Box<str>, #[source] io::Error),
    #[cfg(unix)]
    #[error(
        "private key file \"{0}\" has group or world access; file must have permissions u=rw (0600) or less if owned by the current user, or permissions u=rw,g=r (0640) or less if owned by root. Current permissions: {1}"
    )]
    Permissions(Box<str>, String),
    #[cfg(windows)]
    #[error("Could not read ACL permissions for private key file \"{0}\"")]
    AclUnreadable(Box<str>, #[source] io::Error),
    #[cfg(windows)]
    #[error(
        "Private key file \"{0}\" has insecure permissions. Non-owner principal \"{1}\" has read access."
    )]
    Readable(Box<str>, String),
    #[error("sslResponseTimeout parameter value must be an integer but was: {0}")]
    ResponseTimeout(Box<str>),
    #[error(
        "Something unusual has occurred to cause the driver to fail. Please report this exception."
    )]
    NegativeTimeout(#[source] Negative),
    #[error("the TLS settings cannot be used")]
    Unusable(#[from] rustls::Error),
    #[error("cannot write the TLS files of the replication connection")]
    Files(#[from] io::Error),
}

#[derive(Debug, thiserror::Error)]
#[error("timeout can't be negative")]
pub struct Negative;

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use rustls::SignatureScheme;
use rustls::client::ResolvesClientCert;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use sha2::{Digest, Sha256, Sha384, Sha512};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::oneshot::Sender;
use tokio::time::timeout;
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream as Stream;
use x509_cert::Certificate;
use x509_cert::der::oid::ObjectIdentifier;
use x509_cert::der::oid::db::rfc5912::{
    ECDSA_WITH_SHA_256, ECDSA_WITH_SHA_384, ID_SHA_1, ID_SHA_256, ID_SHA_384, ID_SHA_512,
    SHA_1_WITH_RSA_ENCRYPTION, SHA_256_WITH_RSA_ENCRYPTION, SHA_384_WITH_RSA_ENCRYPTION,
    SHA_512_WITH_RSA_ENCRYPTION,
};
use x509_cert::der::{Decode, Encode};
use x509_cert::name::Name;

use super::error::Error;
use super::pkix::same_name;
use super::verifier::matches;
use super::{ALPN, Identity, Session};

const VERIFIER: &str = "PgjdbcHostnameVerifier";
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Settings(#[from] Error),
    #[error("Direct SSL connection was established without ALPN protocol negotiation extension.")]
    Alpn,
    #[error("The hostname {0} could not be verified by hostnameverifier {VERIFIER}.")]
    Hostname(Box<str>),
    #[error(transparent)]
    Handshake(#[from] io::Error),
}

pub struct Connector<'s>(pub(super) Session<'s>);

pub struct Handshake<'s> {
    session: Session<'s>,
    domain: Box<str>,
}

#[derive(Debug)]
pub(super) enum Client {
    Absent,
    Ready { issuer: Option<Vec<u8>>, key: SingleCertAndKey },
    Failed(Mutex<Option<(Error, Sender<Error>)>>),
}

pub struct Tls<S>(Stream<S>);

impl<'s, S> MakeTlsConnect<S> for Connector<'s>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = Tls<S>;
    type TlsConnect = Handshake<'s>;
    type Error = Infallible;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Handshake<'s>, Infallible> {
        Ok(Handshake { session: self.0, domain: domain.into() })
    }
}

impl<'s, S> TlsConnect<S> for Handshake<'s>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = Tls<S>;
    type Error = Failure;
    type Future = Pin<Box<dyn Future<Output = Result<Tls<S>, Failure>> + Send + 's>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(self.run(stream))
    }
}

impl Handshake<'_> {
    async fn run<S>(self, stream: S) -> Result<Tls<S>, Failure>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let Self { session, domain } = self;
        let (config, mut refused) = session.config()?;
        let name = ServerName::try_from(&*domain).map_or_else(
            |_| ServerName::IpAddress(Ipv4Addr::UNSPECIFIED.into()),
            |name| name.to_owned(),
        );
        let connecting = TlsConnector::from(Arc::new(config)).connect(name, stream);
        let stream = timeout(CONNECT_TIMEOUT, connecting).await.map_err(|_| timed_out())??;
        let (_, connection) = stream.get_ref();
        if session.direct && connection.alpn_protocol() != Some(ALPN) {
            return Err(Failure::Alpn);
        }
        if let Ok(error) = refused.try_recv() {
            return Err(error.into());
        }
        let peer = connection.peer_certificates().and_then(<[_]>::first);
        if session.checks_name() && !peer.is_some_and(|peer| matches(&domain, peer)) {
            return Err(Failure::Hostname(domain));
        }
        Ok(Tls(stream))
    }
}

pub fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "Read timed out")
}

impl Client {
    pub(super) fn new(
        identity: Result<Option<Identity>, Error>,
        provider: &CryptoProvider,
        refused: Sender<Error>,
    ) -> Self {
        let signing = |Identity { chain, key }| {
            let key = PrivatePkcs8KeyDer::from(key.to_vec()).into();
            let key = provider.key_provider.load_private_key(key)?;
            Ok::<_, Error>((issuer(&chain), CertifiedKey::new(chain, key)))
        };
        match identity.and_then(|identity| identity.map(signing).transpose()) {
            Ok(None) => Self::Absent,
            Ok(Some((issuer, key))) => Self::Ready { issuer, key: SingleCertAndKey::from(key) },
            Err(error) => Self::Failed(Mutex::new(Some((error, refused)))),
        }
    }
}

fn issuer(chain: &[CertificateDer<'_>]) -> Option<Vec<u8>> {
    let last = Certificate::from_der(chain.last()?).ok()?;
    last.tbs_certificate().issuer().to_der().ok()
}

impl ResolvesClientCert for Client {
    fn resolve(
        &self,
        authorities: &[&[u8]],
        schemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        match self {
            Self::Absent => None,
            Self::Ready { issuer, key } => {
                let own = issuer.as_deref().and_then(|own| Name::from_der(own).ok());
                let named_issuer = |name: &&[u8]| {
                    issuer.as_deref() == Some(*name)
                        || own
                            .as_ref()
                            .zip(Name::from_der(name).ok())
                            .is_some_and(|(own, name)| same_name(own, &name))
                };
                let named = authorities.is_empty() || authorities.iter().any(named_issuer);
                named.then(|| key.resolve(authorities, schemes)).flatten()
            }
            Self::Failed(failure) => {
                let taken = failure.lock().unwrap_or_else(PoisonError::into_inner).take();
                if let Some((error, refused)) = taken {
                    refused.send(error).ok();
                }
                None
            }
        }
    }

    fn has_certs(&self) -> bool {
        !matches!(self, Self::Absent)
    }
}

fn binding(certificate: &[u8]) -> Option<Vec<u8>> {
    let algorithm: ObjectIdentifier =
        Certificate::from_der(certificate).ok()?.signature_algorithm().oid;
    match algorithm {
        ID_SHA_1
        | ID_SHA_256
        | SHA_1_WITH_RSA_ENCRYPTION
        | SHA_256_WITH_RSA_ENCRYPTION
        | ECDSA_WITH_SHA_256 => Some(Sha256::digest(certificate).to_vec()),
        ID_SHA_384 | SHA_384_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_384 => {
            Some(Sha384::digest(certificate).to_vec())
        }
        ID_SHA_512 | SHA_512_WITH_RSA_ENCRYPTION => Some(Sha512::digest(certificate).to_vec()),
        _ => None,
    }
}

impl<S> Tls<S> {
    pub fn binding(&self) -> Option<Vec<u8>> {
        let (_, session) = self.0.get_ref();
        session.peer_certificates().and_then(<[_]>::first).and_then(|peer| binding(peer))
    }
}

impl<S> TlsStream for Tls<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn channel_binding(&self) -> ChannelBinding {
        self.binding().map_or_else(ChannelBinding::none, ChannelBinding::tls_server_end_point)
    }
}

impl<S> AsyncRead for Tls<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(context, buffer)
    }
}

impl<S> AsyncWrite for Tls<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(context)
    }
}

#[cfg(test)]
mod tests {
    use rustls::SignatureScheme;
    use rustls::client::ResolvesClientCert;
    use rustls::crypto::aws_lc_rs::default_provider;
    use tokio::sync::oneshot::channel;
    use x509_cert::Certificate;
    use x509_cert::der::{Decode, Encode};
    use zeroize::Zeroizing;

    use super::super::x509::{certificate, certificates};
    use super::super::{Error, Identity};
    use super::{Client, binding};

    const RSA: &[u8] = include_bytes!("testdata/rsa.crt");
    const KEY: &[u8] = include_bytes!("testdata/rsa.pk8");
    const SERVER: &[u8] = include_bytes!("testdata/server.crt");
    const SCHEMES: [SignatureScheme; 2] =
        [SignatureScheme::RSA_PSS_SHA256, SignatureScheme::RSA_PKCS1_SHA256];

    fn identity() -> Identity {
        let chain = certificates(RSA).expect("chain");
        Identity { chain, key: Zeroizing::new(KEY.to_vec()) }
    }

    fn issuer() -> Vec<u8> {
        let chain = certificates(RSA).expect("chain");
        let last = Certificate::from_der(chain.last().expect("last")).expect("certificate");
        last.tbs_certificate().issuer().to_der().expect("issuer")
    }

    #[test]
    fn the_certificate_goes_only_to_a_server_naming_its_issuer() {
        let (refused, _) = channel();
        let client = Client::new(Ok(Some(identity())), &default_provider(), refused);
        assert!(client.resolve(&[], &SCHEMES).is_some());
        assert!(client.resolve(&[&issuer()], &SCHEMES).is_some());
        assert!(client.resolve(&[b"0\0"], &SCHEMES).is_none());
        let (refused, _) = channel();
        let absent = Client::new(Ok(None), &default_provider(), refused);
        assert!(!absent.has_certs());
        assert!(absent.resolve(&[], &SCHEMES).is_none());
    }

    #[test]
    fn a_key_that_cannot_be_used_fails_only_when_the_server_asks_for_it() {
        let (refused, mut refusal) = channel();
        let client = Client::new(Err(Error::NoPassword), &default_provider(), refused);
        assert!(client.has_certs());
        assert!(refusal.try_recv().is_err());
        assert!(client.resolve(&[], &SCHEMES).is_none());
        assert!(matches!(refusal.try_recv(), Ok(Error::NoPassword)));
        assert!(client.resolve(&[], &SCHEMES).is_none());
    }

    #[test]
    fn channel_binding_hashes_the_certificate_with_its_signature_digest() {
        let server = certificate(SERVER).expect("server");
        assert_eq!(binding(&server).map(|hash| hash.len()), Some(32));
        assert_eq!(binding(b"not a certificate"), None);
    }
}

use std::borrow::Cow;
use std::fmt::Write as _;
use std::ptr;

use md2::Md2;
use md5::Md5;
use rivule_config::java_trim;
use rsa::pkcs1::RsaPssParams;
use rsa::pss::Pss;
use rsa::{BoxedUint, Pkcs1v15Sign, PublicKey as RsaKey};
use rustls::SignatureScheme;
use rustls::crypto::WebPkiSupportedAlgorithms;
use sha1::Sha1;
use sha2::digest::{Digest, FixedOutputReset};
use sha2::{Sha224, Sha256, Sha384, Sha512};
use unicode_normalization::UnicodeNormalization;
use x509_cert::certificate::{TbsCertificate, Version};
use x509_cert::der::asn1::{AnyRef, BitString, UintRef};
use x509_cert::der::oid::db::rfc5912::{
    DSA_WITH_SHA_1, DSA_WITH_SHA_224, DSA_WITH_SHA_256, ECDSA_WITH_SHA_224, ECDSA_WITH_SHA_256,
    ECDSA_WITH_SHA_384, ECDSA_WITH_SHA_512, ID_CE_BASIC_CONSTRAINTS, ID_CE_CERTIFICATE_POLICIES,
    ID_CE_EXT_KEY_USAGE, ID_CE_INHIBIT_ANY_POLICY, ID_CE_KEY_USAGE, ID_CE_NAME_CONSTRAINTS,
    ID_CE_POLICY_CONSTRAINTS, ID_CE_POLICY_MAPPINGS, ID_CE_SUBJECT_ALT_NAME,
    ID_CE_SUBJECT_KEY_IDENTIFIER, ID_DSA, ID_EC_PUBLIC_KEY, ID_KP_SERVER_AUTH, ID_MGF_1,
    ID_RSASSA_PSS, ID_SHA_1, ID_SHA_224, ID_SHA_256, ID_SHA_384, ID_SHA_512,
    MD_2_WITH_RSA_ENCRYPTION, MD_5_WITH_RSA_ENCRYPTION, RSA_ENCRYPTION, SECP_224_R_1, SECP_256_R_1,
    SECP_384_R_1, SECP_521_R_1, SHA_1_WITH_RSA_ENCRYPTION, SHA_224_WITH_RSA_ENCRYPTION,
    SHA_256_WITH_RSA_ENCRYPTION, SHA_384_WITH_RSA_ENCRYPTION, SHA_512_WITH_RSA_ENCRYPTION,
};
use x509_cert::der::oid::db::rfc8410::{ID_ED_448, ID_ED_25519};
use x509_cert::der::oid::{AssociatedOid, ObjectIdentifier};
use x509_cert::der::{self, Any, Decode, Encode, Reader, SliceReader};
use x509_cert::ext::pkix::name::DirectoryString;
use x509_cert::ext::pkix::{
    AuthorityKeyIdentifier, BasicConstraints, ExtendedKeyUsage, KeyUsage, NameConstraints,
    SubjectKeyIdentifier,
};
use x509_cert::name::Name;
use x509_cert::spki::{AlgorithmIdentifierOwned, SubjectPublicKeyInfoOwned};
use x509_cert::{Certificate, attr::AttributeTypeAndValue};

pub type Refusal = Cow<'static, str>;

const BUILD: &str = "PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target";
const VALIDATION: &str =
    "PKIX path validation failed: java.security.cert.CertPathValidatorException: ";
const NO_ANCHOR: &str = "Path does not chain with any of the trust anchors";
const NOT_CA: &str = "basic constraints check failed: this is not a CA certificate";
const TOO_LONG: &str = "basic constraints check failed: pathLenConstraint violated - this cert must be the last cert in the certification path";
const KEY_BITS: &str = "incorrect KeyUsage extension bits";
const CA_USAGE: &str = "CA key usage check failed: keyCertSign bit is not set";
const SIGNATURE: &str = "signature check failed";
const VALIDITY: &str = "validity check failed";
const CHAINING: &str = "subject/issuer name chaining check failed";
const CRITICAL: &str = "unrecognized critical extension(s)";
const SIGNING: &str = "KeyUsage does not allow digital signatures";
const SERVING: &str = "Extended key usage does not permit use for TLS server authentication";
const NETSCAPE_SERVING: &str = "Netscape cert type does not permit use for SSL server";
const USAGE: &str = "tls server";
const LONGEST: usize = 6;
const ECDSA_WITH_SHA_1: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.1");
const SECP_192_R_1: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.1");
const ANY_USAGE: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.37.0");
const MICROSOFT_SGC: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.6.1.4.1.311.10.3.3");
const NETSCAPE_SGC: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.16.840.1.113730.4.1");
const NETSCAPE_TYPE: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.16.840.1.113730.1.1");
const NETSCAPE_SSL_SERVER: u8 = 0x40;
const HANDLED: [ObjectIdentifier; 9] = [
    ID_CE_KEY_USAGE,
    ID_CE_EXT_KEY_USAGE,
    ID_CE_SUBJECT_ALT_NAME,
    ID_CE_BASIC_CONSTRAINTS,
    ID_CE_NAME_CONSTRAINTS,
    ID_CE_CERTIFICATE_POLICIES,
    ID_CE_POLICY_MAPPINGS,
    ID_CE_POLICY_CONSTRAINTS,
    ID_CE_INHIBIT_ANY_POLICY,
];
const KEYWORDS: [&str; 9] = [
    "2.5.4.3",
    "2.5.4.6",
    "2.5.4.7",
    "2.5.4.8",
    "2.5.4.9",
    "2.5.4.10",
    "2.5.4.11",
    "0.9.2342.19200300.100.1.1",
    "0.9.2342.19200300.100.1.25",
];

#[derive(Clone, Copy)]
enum Hash {
    Md2,
    Md5,
    Sha1,
    Sha224,
    Sha256,
    Sha384,
    Sha512,
}

pub struct Cert<'a> {
    der: &'a [u8],
    inner: Certificate,
}

pub struct Trust<'a> {
    anchors: Vec<Cert<'a>>,
    jdk: bool,
    algorithms: &'a WebPkiSupportedAlgorithms,
}

impl<'a> Cert<'a> {
    pub fn parse(der: &'a [u8]) -> Option<Self> {
        let inner = Certificate::from_der(der).ok()?;
        let extensions = inner.tbs_certificate().extensions().into_iter().flatten();
        let sound = extensions.filter(|extension| extension.critical).all(|extension| {
            let value = extension.extn_value.as_bytes();
            match extension.extn_id {
                ID_CE_KEY_USAGE => KeyUsage::from_der(value).is_ok(),
                ID_CE_EXT_KEY_USAGE => ExtendedKeyUsage::from_der(value).is_ok(),
                ID_CE_BASIC_CONSTRAINTS => BasicConstraints::from_der(value).is_ok(),
                ID_CE_NAME_CONSTRAINTS => NameConstraints::from_der(value).is_ok(),
                _ => true,
            }
        });
        sound.then_some(Self { der, inner })
    }

    fn tbs(&self) -> &TbsCertificate {
        self.inner.tbs_certificate()
    }

    fn subject(&self) -> &Name {
        self.tbs().subject()
    }

    fn issuer(&self) -> &Name {
        self.tbs().issuer()
    }

    fn key(&self) -> &SubjectPublicKeyInfoOwned {
        self.tbs().subject_public_key_info()
    }

    fn signed(&self) -> Option<&'a [u8]> {
        let outer = AnyRef::from_der(self.der).ok()?;
        SliceReader::new(outer.value()).ok()?.tlv_bytes().ok()
    }

    fn extension<T>(&self) -> Option<T>
    where
        T: for<'e> Decode<'e> + AssociatedOid,
    {
        self.tbs().get_extension::<T>().ok().flatten().map(|(_, extension)| extension)
    }

    fn raw_extension(&self, oid: ObjectIdentifier) -> Option<&[u8]> {
        let extensions = self.tbs().extensions()?;
        let found = extensions.iter().find(|extension| extension.extn_id == oid)?;
        Some(found.extn_value.as_bytes())
    }

    fn self_issued(&self) -> bool {
        same_name(self.subject(), self.issuer())
    }
}

impl<'a> Trust<'a> {
    pub fn new(
        roots: &'a [impl AsRef<[u8]>],
        jdk: bool,
        algorithms: &'a WebPkiSupportedAlgorithms,
    ) -> Self {
        let anchors = roots.iter().filter_map(|root| Cert::parse(root.as_ref())).collect();
        Self { anchors, jdk, algorithms }
    }

    pub fn server(&self, chain: &[Cert<'_>], now: u64) -> Result<(), Refusal> {
        let Some((leaf, _)) = chain.split_first() else { return Err(BUILD.into()) };
        if self.trusted(leaf) {
            return Ok(());
        }
        let mut issuer: Option<&Name> = None;
        for (at, cert) in chain.iter().enumerate() {
            if issuer.is_some_and(|issuer| !same_name(cert.subject(), issuer)) {
                return self.build(chain, now);
            }
            if at > 0 && self.trusted(cert) {
                return self.validate(&chain[..at], now).and_then(|()| serves(leaf));
            }
            issuer = Some(cert.issuer());
        }
        let top = chain.last().unwrap_or(leaf);
        let anchored = self.anchors.iter().any(|anchor| same_name(anchor.subject(), top.issuer()));
        if anchored {
            self.validate(chain, now).and_then(|()| serves(leaf))
        } else {
            self.build(chain, now)
        }
    }

    fn trusted(&self, cert: &Cert<'_>) -> bool {
        self.anchors.iter().any(|anchor| {
            anchor.der == cert.der
                || (same_name(anchor.subject(), cert.subject()) && anchor.key() == cert.key())
        })
    }

    fn validate(&self, chain: &[Cert<'_>], now: u64) -> Result<(), Refusal> {
        let path: Vec<&Cert<'_>> = chain.iter().collect();
        let Some(top) = path.last() else { return Err(BUILD.into()) };
        let mut failure = Cow::Borrowed(NO_ANCHOR);
        for anchor in self.anchors.iter().filter(|anchor| selects(anchor, top)) {
            match self.walk(anchor, &path, now) {
                Ok(()) => return Ok(()),
                Err(reason) => failure = reason,
            }
        }
        Err(format!("{VALIDATION}{failure}").into())
    }

    fn build(&self, chain: &[Cert<'_>], now: u64) -> Result<(), Refusal> {
        let Some((leaf, pool)) = chain.split_first() else { return Err(BUILD.into()) };
        let mut path = vec![leaf];
        if self.search(pool, &mut path, now) { serves(leaf) } else { Err(BUILD.into()) }
    }

    fn search<'c, 'x>(&self, pool: &'c [Cert<'x>], path: &mut Vec<&'c Cert<'x>>, now: u64) -> bool {
        let Some(&current) = path.last() else { return false };
        let issuer = current.issuer();
        let anchored = self.anchors.iter().any(|anchor| {
            same_name(anchor.subject(), issuer) && self.walk(anchor, path, now).is_ok()
        });
        if anchored {
            return true;
        }
        if path.len() >= LONGEST {
            return false;
        }
        for candidate in pool {
            let fresh = !path.iter().any(|&cert| ptr::eq(cert, candidate));
            if fresh && same_name(candidate.subject(), issuer) {
                path.push(candidate);
                if self.search(pool, path, now) {
                    return true;
                }
                path.pop();
            }
        }
        false
    }

    fn walk(&self, anchor: &Cert<'_>, path: &[&Cert<'_>], now: u64) -> Result<(), Refusal> {
        let length = path.len();
        let mut key = anchor.key();
        let mut subject = anchor.subject();
        let mut room = length;
        for (index, cert) in path.iter().rev().enumerate() {
            let position = index + 1;
            self.algorithm(cert, (position == 1).then_some(key))?;
            if position < length {
                if cert.extension::<KeyUsage>().is_some_and(|usage| !usage.key_cert_sign()) {
                    return Err(CA_USAGE.into());
                }
                room = constrained(cert, position, room)?;
            }
            let validity = cert.tbs().validity();
            let start = validity.not_before.to_unix_duration().as_secs();
            let end = validity.not_after.to_unix_duration().as_secs();
            if now < start || now > end {
                return Err(VALIDITY.into());
            }
            if !same_name(cert.issuer(), subject) {
                return Err(CHAINING.into());
            }
            if !self.signs(key, cert) {
                return Err(SIGNATURE.into());
            }
            if [ID_CE_POLICY_CONSTRAINTS, ID_CE_INHIBIT_ANY_POLICY, ID_CE_POLICY_MAPPINGS]
                .into_iter()
                .any(|oid| cert.raw_extension(oid).is_some())
            {
                let holder = principal(cert.subject());
                tracing::warn!(
                    certificate = holder,
                    "the policy constraints of a certificate are not checked"
                );
            }
            let extensions = cert.tbs().extensions().into_iter().flatten();
            let mut unknown = extensions.filter(|extension| extension.critical);
            if unknown.any(|extension| !HANDLED.contains(&extension.extn_id)) {
                return Err(CRITICAL.into());
            }
            key = cert.key();
            subject = cert.subject();
        }
        Ok(())
    }

    fn algorithm(
        &self,
        cert: &Cert<'_>,
        anchor: Option<&SubjectPublicKeyInfoOwned>,
    ) -> Result<(), Refusal> {
        let usage = cert.extension::<KeyUsage>();
        let unusable = usage.is_some_and(|usage| {
            !(usage.digital_signature()
                || usage.non_repudiation()
                || usage.key_encipherment()
                || usage.data_encipherment()
                || usage.key_agreement()
                || usage.key_cert_sign()
                || usage.crl_sign())
        });
        if unusable {
            return Err(KEY_BITS.into());
        }
        let signature = cert.inner.signature_algorithm().oid;
        if matches!(signature, MD_2_WITH_RSA_ENCRYPTION | MD_5_WITH_RSA_ENCRYPTION) {
            let name = java_name(signature);
            return Err(format!(
                "Algorithm constraints check failed on signature algorithm: {name}"
            )
            .into());
        }
        if let Some((family, bits)) = anchor.and_then(weak) {
            return Err(format!(
                "Algorithm constraints check failed on keysize limits: {family} {bits} bit key.. Usage was {USAGE}"
            )
            .into());
        }
        if self.jdk
            && matches!(signature, SHA_1_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_1 | DSA_WITH_SHA_1)
        {
            let holder = principal(cert.subject());
            return Err(format!(
                "Usage constraint TLSServer check failed: SHA1 used with certificate: {holder}. Usage was {USAGE}"
            )
            .into());
        }
        if let Some((family, bits)) = weak(cert.key()) {
            let holder = principal(cert.subject());
            return Err(format!(
                "Algorithm constraints check failed on keysize limits: {family} {bits} bit key used with certificate: {holder}. Usage was {USAGE}"
            )
            .into());
        }
        Ok(())
    }

    fn signs(&self, key: &SubjectPublicKeyInfoOwned, cert: &Cert<'_>) -> bool {
        let Some(message) = cert.signed() else { return false };
        let signature = cert.inner.signature().raw_bytes();
        let algorithm = cert.inner.signature_algorithm();
        if is_rsa(key) {
            let rsa = match algorithm.oid {
                MD_2_WITH_RSA_ENCRYPTION => Some((Hash::Md2, None)),
                MD_5_WITH_RSA_ENCRYPTION => Some((Hash::Md5, None)),
                SHA_1_WITH_RSA_ENCRYPTION => Some((Hash::Sha1, None)),
                SHA_224_WITH_RSA_ENCRYPTION => Some((Hash::Sha224, None)),
                SHA_256_WITH_RSA_ENCRYPTION => Some((Hash::Sha256, None)),
                SHA_384_WITH_RSA_ENCRYPTION => Some((Hash::Sha384, None)),
                SHA_512_WITH_RSA_ENCRYPTION => Some((Hash::Sha512, None)),
                ID_RSASSA_PSS => pss(algorithm),
                _ => None,
            };
            return rsa
                .is_some_and(|(hash, salt)| rsa_verifies(key, hash, salt, message, signature));
        }
        let (Some(key_id), Some(signature_id)) = (content(&key.algorithm), content(algorithm))
        else {
            return false;
        };
        self.algorithms
            .all
            .iter()
            .filter(|candidate| {
                candidate.public_key_alg_id().as_ref() == key_id
                    && candidate.signature_alg_id().as_ref() == signature_id
            })
            .any(|candidate| {
                let public = key.subject_public_key.raw_bytes();
                candidate.verify_signature(public, message, signature).is_ok()
            })
    }
}

pub fn handshake(
    algorithms: &WebPkiSupportedAlgorithms,
    certificate: &[u8],
    scheme: SignatureScheme,
    message: &[u8],
    signature: &[u8],
) -> bool {
    let Some(cert) = Cert::parse(certificate) else { return false };
    let key = cert.key();
    let rsa = match scheme {
        SignatureScheme::RSA_PKCS1_SHA1 => Some((Hash::Sha1, None)),
        SignatureScheme::RSA_PKCS1_SHA256 => Some((Hash::Sha256, None)),
        SignatureScheme::RSA_PKCS1_SHA384 => Some((Hash::Sha384, None)),
        SignatureScheme::RSA_PKCS1_SHA512 => Some((Hash::Sha512, None)),
        SignatureScheme::RSA_PSS_SHA256 => Some((Hash::Sha256, Some(32))),
        SignatureScheme::RSA_PSS_SHA384 => Some((Hash::Sha384, Some(48))),
        SignatureScheme::RSA_PSS_SHA512 => Some((Hash::Sha512, Some(64))),
        _ => None,
    };
    if let Some((hash, salt)) = rsa {
        return is_rsa(key) && rsa_verifies(key, hash, salt, message, signature);
    }
    let Some(key_id) = content(&key.algorithm) else { return false };
    algorithms
        .mapping
        .iter()
        .filter(|(offered, _)| *offered == scheme)
        .flat_map(|(_, candidates)| candidates.iter())
        .filter(|candidate| candidate.public_key_alg_id().as_ref() == key_id)
        .any(|candidate| {
            let public = key.subject_public_key.raw_bytes();
            candidate.verify_signature(public, message, signature).is_ok()
        })
}

fn selects(anchor: &Cert<'_>, top: &Cert<'_>) -> bool {
    if !same_name(anchor.subject(), top.issuer()) {
        return false;
    }
    let Some(authority) = top.extension::<AuthorityKeyIdentifier>() else { return true };
    let identified = authority.key_identifier.as_ref().is_none_or(|wanted| {
        anchor.raw_extension(ID_CE_SUBJECT_KEY_IDENTIFIER).is_none_or(|own| {
            SubjectKeyIdentifier::from_der(own)
                .is_ok_and(|SubjectKeyIdentifier(own)| own.as_bytes() == wanted.as_bytes())
        })
    });
    let numbered = anchor.tbs().version() != Version::V3
        || authority
            .authority_cert_serial_number
            .as_ref()
            .is_none_or(|wanted| anchor.tbs().serial_number().as_bytes() == wanted.as_bytes());
    identified && numbered
}

fn constrained(cert: &Cert<'_>, position: usize, room: usize) -> Result<usize, Refusal> {
    let limit = if cert.tbs().version() == Version::V3 {
        let constraints = cert.extension::<BasicConstraints>().filter(|constraints| constraints.ca);
        constraints
            .map(|constraints| constraints.path_len_constraint.map_or(usize::MAX, usize::from))
    } else {
        (position == 1 && cert.self_issued()).then_some(usize::MAX)
    };
    let Some(limit) = limit else { return Err(NOT_CA.into()) };
    if cert.extension::<NameConstraints>().is_some() {
        let holder = principal(cert.subject());
        tracing::warn!(
            certificate = holder,
            "the name constraints of a certificate are not checked"
        );
    }
    let room = if cert.self_issued() {
        room
    } else {
        room.checked_sub(1).ok_or(Cow::Borrowed(TOO_LONG))?
    };
    Ok(room.min(limit))
}

fn serves(leaf: &Cert<'_>) -> Result<(), Refusal> {
    if leaf.extension::<KeyUsage>().is_some_and(|usage| !usage.digital_signature()) {
        return Err(SIGNING.into());
    }
    let purposes = leaf.extension::<ExtendedKeyUsage>();
    let permitted = purposes.is_none_or(|ExtendedKeyUsage(purposes)| {
        [ID_KP_SERVER_AUTH, ANY_USAGE, MICROSOFT_SGC, NETSCAPE_SGC]
            .iter()
            .any(|purpose| purposes.contains(purpose))
    });
    if !permitted {
        return Err(SERVING.into());
    }
    let netscape = leaf.raw_extension(NETSCAPE_TYPE).map(BitString::from_der);
    let netscape_server = match netscape {
        None => true,
        Some(Ok(bits)) => {
            bits.raw_bytes().first().is_some_and(|&bits| bits & NETSCAPE_SSL_SERVER != 0)
        }
        Some(Err(_)) => false,
    };
    if netscape_server { Ok(()) } else { Err(NETSCAPE_SERVING.into()) }
}

const fn is_rsa(key: &SubjectPublicKeyInfoOwned) -> bool {
    matches!(key.algorithm.oid, RSA_ENCRYPTION | ID_RSASSA_PSS)
}

fn modulus(key: &SubjectPublicKeyInfoOwned) -> Option<(UintRef<'_>, UintRef<'_>)> {
    let mut reader = SliceReader::new(key.subject_public_key.raw_bytes()).ok()?;
    reader.sequence(|fields| Ok::<_, der::Error>((fields.decode()?, fields.decode()?))).ok()
}

fn bits(number: &[u8]) -> usize {
    number.first().map_or(0, |&top| number.len() * 8 - top.leading_zeros() as usize)
}

fn weak(key: &SubjectPublicKeyInfoOwned) -> Option<(&'static str, usize)> {
    let (family, size, least) = match key.algorithm.oid {
        RSA_ENCRYPTION | ID_RSASSA_PSS => ("RSA", bits(modulus(key)?.0.as_bytes()), 1024),
        ID_EC_PUBLIC_KEY => {
            let curve: ObjectIdentifier = key.algorithm.parameters.as_ref()?.decode_as().ok()?;
            let size = match curve {
                SECP_192_R_1 => 192,
                SECP_224_R_1 => 224,
                SECP_256_R_1 => 256,
                SECP_384_R_1 => 384,
                SECP_521_R_1 => 521,
                _ => return None,
            };
            ("EC", size, 224)
        }
        ID_DSA => {
            let parameters = key.algorithm.parameters.as_ref()?.to_der().ok()?;
            let mut reader = SliceReader::new(&parameters).ok()?;
            let prime = reader.sequence(|fields| {
                let prime: UintRef<'_> = fields.decode()?;
                fields.decode::<UintRef<'_>>()?;
                fields.decode::<UintRef<'_>>()?;
                Ok::<_, der::Error>(bits(prime.as_bytes()))
            });
            ("DSA", prime.ok()?, 1024)
        }
        _ => return None,
    };
    (size < least).then_some((family, size))
}

fn pss(algorithm: &AlgorithmIdentifierOwned) -> Option<(Hash, Option<usize>)> {
    let parameters = algorithm.parameters.as_ref()?.to_der().ok()?;
    let parameters = RsaPssParams::<Any>::from_der(&parameters).ok()?;
    let hash = match parameters.hash.oid {
        ID_SHA_1 => Hash::Sha1,
        ID_SHA_224 => Hash::Sha224,
        ID_SHA_256 => Hash::Sha256,
        ID_SHA_384 => Hash::Sha384,
        ID_SHA_512 => Hash::Sha512,
        _ => return None,
    };
    let mask = &parameters.mask_gen;
    let same = mask.parameters.as_ref().is_some_and(|inner| inner.oid == parameters.hash.oid);
    (mask.oid == ID_MGF_1 && same).then_some((hash, Some(usize::from(parameters.salt_len))))
}

fn rsa_verifies(
    key: &SubjectPublicKeyInfoOwned,
    hash: Hash,
    salt: Option<usize>,
    message: &[u8],
    signature: &[u8],
) -> bool {
    let Some((modulus, exponent)) = modulus(key) else { return false };
    let modulus = BoxedUint::from_be_slice_vartime(modulus.as_bytes());
    let exponent = BoxedUint::from_be_slice_vartime(exponent.as_bytes());
    let Ok(key) = RsaKey::new_with_size_limits(modulus, exponent, 0..=16384) else {
        return false;
    };
    match hash {
        Hash::Md2 => digest_verifies::<Md2>(&key, salt, message, signature),
        Hash::Md5 => digest_verifies::<Md5>(&key, salt, message, signature),
        Hash::Sha1 => digest_verifies::<Sha1>(&key, salt, message, signature),
        Hash::Sha224 => digest_verifies::<Sha224>(&key, salt, message, signature),
        Hash::Sha256 => digest_verifies::<Sha256>(&key, salt, message, signature),
        Hash::Sha384 => digest_verifies::<Sha384>(&key, salt, message, signature),
        Hash::Sha512 => digest_verifies::<Sha512>(&key, salt, message, signature),
    }
}

fn digest_verifies<D>(key: &RsaKey, salt: Option<usize>, message: &[u8], signature: &[u8]) -> bool
where
    D: Digest + FixedOutputReset + AssociatedOid,
{
    let hashed = D::digest(message);
    let checked = match salt {
        None => key.verify(Pkcs1v15Sign::new::<D>(), &hashed, signature),
        Some(salt) => key.verify(Pss::<D>::new_with_salt(salt), &hashed, signature),
    };
    checked.is_ok()
}

fn content(algorithm: &AlgorithmIdentifierOwned) -> Option<Vec<u8>> {
    let encoded = algorithm.to_der().ok()?;
    AnyRef::from_der(&encoded).ok().map(|any| any.value().to_vec())
}

fn java_name(oid: ObjectIdentifier) -> Cow<'static, str> {
    Cow::Borrowed(match oid {
        MD_2_WITH_RSA_ENCRYPTION => "MD2withRSA",
        MD_5_WITH_RSA_ENCRYPTION => "MD5withRSA",
        SHA_1_WITH_RSA_ENCRYPTION => "SHA1withRSA",
        SHA_224_WITH_RSA_ENCRYPTION => "SHA224withRSA",
        SHA_256_WITH_RSA_ENCRYPTION => "SHA256withRSA",
        SHA_384_WITH_RSA_ENCRYPTION => "SHA384withRSA",
        SHA_512_WITH_RSA_ENCRYPTION => "SHA512withRSA",
        ID_RSASSA_PSS => "RSASSA-PSS",
        ECDSA_WITH_SHA_1 => "SHA1withECDSA",
        ECDSA_WITH_SHA_224 => "SHA224withECDSA",
        ECDSA_WITH_SHA_256 => "SHA256withECDSA",
        ECDSA_WITH_SHA_384 => "SHA384withECDSA",
        ECDSA_WITH_SHA_512 => "SHA512withECDSA",
        DSA_WITH_SHA_1 => "SHA1withDSA",
        DSA_WITH_SHA_224 => "SHA224withDSA",
        DSA_WITH_SHA_256 => "SHA256withDSA",
        ID_ED_25519 => "Ed25519",
        ID_ED_448 => "Ed448",
        other => return Cow::Owned(other.to_string()),
    })
}

fn principal(name: &Name) -> String {
    let rdns: Vec<String> = name
        .iter_rdn()
        .map(|rdn| rdn.iter().map(ToString::to_string).collect::<Vec<_>>().join(" + "))
        .collect();
    rdns.into_iter().rev().collect::<Vec<_>>().join(", ")
}

pub fn same_name(left: &Name, right: &Name) -> bool {
    left == right || canonical(left) == canonical(right)
}

fn canonical(name: &Name) -> Vec<Vec<String>> {
    name.iter_rdn()
        .map(|rdn| {
            let mut values: Vec<String> = rdn.iter().map(canonical_value).collect();
            values.sort_unstable();
            values
        })
        .collect()
}

fn canonical_value(attribute: &AttributeTypeAndValue) -> String {
    let oid = attribute.oid.to_string();
    let text = KEYWORDS.contains(&oid.as_str()).then(|| text(&attribute.value)).flatten();
    let Some(text) = text else {
        let encoded = attribute.value.to_der().unwrap_or_default();
        let mut hex = format!("{oid}=#");
        for byte in encoded {
            write!(hex, "{byte:02x}").ok();
        }
        return hex;
    };
    let mut compact = String::with_capacity(text.len());
    let mut white = false;
    for char in text.chars() {
        let space = char == ' ';
        if !(space && white) {
            compact.push(char);
        }
        white = space;
    }
    let canonical = format!("{oid}={}", java_trim(&compact)).to_uppercase().to_lowercase();
    canonical.nfkd().collect()
}

fn text(value: &Any) -> Option<String> {
    match DirectoryString::try_from(value).ok()? {
        DirectoryString::PrintableString(text) => Some(text.to_string()),
        DirectoryString::Utf8String(text) => Some(text),
        DirectoryString::TeletexString(_) | DirectoryString::BmpString(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use rustls::SignatureScheme;
    use rustls::crypto::aws_lc_rs::default_provider;
    use x509_cert::der::Decode;
    use x509_cert::name::Name;

    use super::super::x509::{certificate, certificates};
    use super::{Cert, Trust, handshake, same_name};

    const NOW: u64 = 1_800_000_000;

    macro_rules! data {
        ($name:literal) => {
            include_bytes!(concat!("testdata/pkix/", $name))
        };
    }

    fn check(root: &[u8], server: &[u8]) -> Result<(), String> {
        let roots = certificates(root).expect("root");
        let chain = certificates(server).expect("server");
        let algorithms = default_provider().signature_verification_algorithms;
        let trust = Trust::new(&roots, false, &algorithms);
        let chain: Vec<Cert<'_>> =
            chain.iter().map(|cert| Cert::parse(cert).expect("parse")).collect();
        trust.server(&chain, NOW).map_err(Cow::into_owned)
    }

    const CA: &[u8] = data!("ca.crt");
    const VALIDATION: &str =
        "PKIX path validation failed: java.security.cert.CertPathValidatorException: ";
    const BUILD: &str = "PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target";

    #[test]
    fn what_java_accepts_under_a_private_ca_is_accepted() {
        for server in [
            data!("v1.crt").as_slice(),
            data!("sha1.crt"),
            data!("sha1v1.crt"),
            data!("r1024.crt"),
            data!("r1024v1.crt"),
            data!("caleaf.crt"),
            data!("ecv1.crt"),
            data!("chain_interv3.crt"),
            data!("v3.crt"),
        ] {
            assert_eq!(check(CA, server), Ok(()));
        }
        assert_eq!(check(data!("oldca.crt"), data!("by_old.crt")), Ok(()));
    }

    #[test]
    fn a_trusted_server_certificate_is_never_checked() {
        assert_eq!(check(data!("v1.crt"), data!("v1.crt")), Ok(()));
        assert_eq!(check(data!("expired.crt"), data!("expired.crt")), Ok(()));
    }

    #[test]
    fn refusals_read_like_jsse() {
        let validation = |reason: &str| Err(format!("{VALIDATION}{reason}"));
        assert_eq!(check(CA, data!("expired.crt")), validation("validity check failed"));
        assert_eq!(check(CA, data!("crit.crt")), validation("unrecognized critical extension(s)"));
        let not_ca = validation("basic constraints check failed: this is not a CA certificate");
        assert_eq!(check(CA, data!("chain_interv1.crt")), not_ca);
        assert_eq!(check(CA, data!("chain_internotca.crt")), not_ca);
        assert_eq!(
            check(CA, data!("client.crt")),
            Err("Extended key usage does not permit use for TLS server authentication".into())
        );
        assert_eq!(
            check(CA, data!("nosig.crt")),
            Err("KeyUsage does not allow digital signatures".into())
        );
        assert_eq!(check(CA, data!("by_interv3.crt")), Err(BUILD.into()));
        assert_eq!(check(data!("other.crt"), data!("v3.crt")), Err(BUILD.into()));
        assert_eq!(
            check(data!("newca.crt"), data!("v3.crt")),
            validation("Path does not chain with any of the trust anchors")
        );
        assert_eq!(
            check(CA, data!("md5.crt")),
            validation("Algorithm constraints check failed on signature algorithm: MD5withRSA")
        );
        assert_eq!(
            check(CA, data!("r512.crt")),
            validation(
                "Algorithm constraints check failed on keysize limits: RSA 512 bit key used with certificate: CN=localhost. Usage was tls server"
            )
        );
    }

    #[test]
    fn a_trusted_intermediate_ends_the_path() {
        let chain = [data!("by_interv3.crt").as_slice(), data!("interv3.crt")].concat();
        assert_eq!(check(data!("interv3.crt"), &chain), Ok(()));
        let shuffled =
            [data!("by_interv3.crt").as_slice(), data!("v3.crt"), data!("interv3.crt")].concat();
        assert_eq!(check(CA, &shuffled), Ok(()));
    }

    #[test]
    fn sha1_is_refused_only_under_the_system_roots() {
        let roots = certificates(CA).expect("root");
        let chain = certificates(data!("sha1.crt")).expect("server");
        let algorithms = default_provider().signature_verification_algorithms;
        let trust = Trust::new(&roots, true, &algorithms);
        let chain: Vec<Cert<'_>> =
            chain.iter().map(|cert| Cert::parse(cert).expect("parse")).collect();
        assert_eq!(
            trust.server(&chain, NOW).map_err(Cow::into_owned),
            Err(format!(
                "{VALIDATION}Usage constraint TLSServer check failed: SHA1 used with certificate: CN=localhost. Usage was tls server"
            ))
        );
    }

    #[test]
    fn small_rsa_keys_sign_the_handshake() {
        let algorithms = default_provider().signature_verification_algorithms;
        let server = certificate(data!("r1024.crt")).expect("server");
        let message = data!("message.txt");
        let pkcs1 = data!("message.pkcs1");
        let pss = data!("message.pss");
        assert!(handshake(&algorithms, &server, SignatureScheme::RSA_PKCS1_SHA256, message, pkcs1));
        assert!(handshake(&algorithms, &server, SignatureScheme::RSA_PSS_SHA256, message, pss));
        assert!(!handshake(&algorithms, &server, SignatureScheme::RSA_PSS_SHA256, message, pkcs1));
        assert!(!handshake(
            &algorithms,
            &server,
            SignatureScheme::RSA_PKCS1_SHA256,
            b"other",
            pkcs1
        ));
    }

    #[test]
    fn names_compare_like_x500_principal() {
        let name = |der: &[u8]| Name::from_der(der).expect("name");
        let printable = name(b"\x30\x11\x31\x0f\x30\x0d\x06\x03\x55\x04\x03\x13\x06Te  St");
        let utf8 = name(b"\x30\x12\x31\x10\x30\x0e\x06\x03\x55\x04\x03\x0c\x07 te st ");
        let other = name(b"\x30\x11\x31\x0f\x30\x0d\x06\x03\x55\x04\x03\x13\x06tee st");
        assert!(same_name(&printable, &utf8));
        assert!(!same_name(&printable, &other));
        let ia5 = name(b"\x30\x11\x31\x0f\x30\x0d\x06\x03\x55\x04\x03\x16\x06tee st");
        let ia5_upper = name(b"\x30\x11\x31\x0f\x30\x0d\x06\x03\x55\x04\x03\x16\x06TEE ST");
        assert!(!same_name(&ia5, &ia5_upper));
    }
}

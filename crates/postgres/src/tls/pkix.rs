mod names;
mod policy;
mod roots;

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
    ECDSA_WITH_SHA_384, ECDSA_WITH_SHA_512, ID_CE_AUTHORITY_KEY_IDENTIFIER,
    ID_CE_BASIC_CONSTRAINTS, ID_CE_CERTIFICATE_POLICIES, ID_CE_EXT_KEY_USAGE,
    ID_CE_INHIBIT_ANY_POLICY, ID_CE_KEY_USAGE, ID_CE_NAME_CONSTRAINTS, ID_CE_POLICY_CONSTRAINTS,
    ID_CE_POLICY_MAPPINGS, ID_CE_SUBJECT_ALT_NAME, ID_CE_SUBJECT_KEY_IDENTIFIER, ID_DSA,
    ID_EC_PUBLIC_KEY, ID_KP_SERVER_AUTH, ID_MGF_1, ID_RSASSA_PSS, ID_SHA_1, ID_SHA_224, ID_SHA_256,
    ID_SHA_384, ID_SHA_512, MD_2_WITH_RSA_ENCRYPTION, MD_5_WITH_RSA_ENCRYPTION, RSA_ENCRYPTION,
    SECP_224_R_1, SECP_256_R_1, SECP_384_R_1, SECP_521_R_1, SHA_1_WITH_RSA_ENCRYPTION,
    SHA_224_WITH_RSA_ENCRYPTION, SHA_256_WITH_RSA_ENCRYPTION, SHA_384_WITH_RSA_ENCRYPTION,
    SHA_512_WITH_RSA_ENCRYPTION,
};
use x509_cert::der::oid::db::rfc8410::{ID_ED_448, ID_ED_25519};
use x509_cert::der::oid::{AssociatedOid, ObjectIdentifier};
use x509_cert::der::{self, Any, Decode, Encode, Reader, SliceReader, Tag, Tagged};
use x509_cert::ext::Extension;
use x509_cert::ext::pkix::name::DirectoryString;
use x509_cert::ext::pkix::{
    AuthorityKeyIdentifier, BasicConstraints, CertificatePolicies, ExtendedKeyUsage,
    InhibitAnyPolicy, KeyUsage, NameConstraints, PolicyConstraints, PolicyMappings, SubjectAltName,
    SubjectKeyIdentifier,
};
use x509_cert::name::Name;
use x509_cert::spki::{AlgorithmIdentifierOwned, SubjectPublicKeyInfoOwned};
use x509_cert::{Certificate, attr::AttributeTypeAndValue};

use names::{Constraints, Stop};
use policy::Policy;

pub type Refusal = Cow<'static, str>;

enum Failure {
    Path(Refusal),
    Raw(Refusal),
}

impl From<&'static str> for Failure {
    fn from(reason: &'static str) -> Self {
        Self::Path(Cow::Borrowed(reason))
    }
}

impl From<Refusal> for Failure {
    fn from(reason: Refusal) -> Self {
        Self::Path(reason)
    }
}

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
const LONGEST: usize = 6;
const ATTEMPTS: usize = 256;
const DAY: u64 = 86_400;
const APRIL_16_2019: u64 = 18_002;
const DECEMBER_31_2019: u64 = 18_261;
const NOVEMBER_11_2024: u64 = 20_038;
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
const ESCAPED: &str = ",+<>;\"\\";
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

type Canonical = Vec<Vec<String>>;

pub struct Cert<'a> {
    der: &'a [u8],
    inner: Certificate,
    subject: Canonical,
    issuer: Canonical,
}

pub struct Trust<'a> {
    anchors: Vec<Cert<'a>>,
    algorithms: &'a WebPkiSupportedAlgorithms,
}

impl<'a> Cert<'a> {
    pub fn parse(der: &'a [u8]) -> Option<Self> {
        let inner = Certificate::from_der(der).ok()?;
        let tbs = inner.tbs_certificate();
        if !same_algorithm(tbs.signature(), inner.signature_algorithm()) {
            return None;
        }
        let extensions: &[Extension] = tbs.extensions().map_or(&[], Vec::as_slice);
        let mut identifiers: Vec<ObjectIdentifier> =
            extensions.iter().map(|extension| extension.extn_id).collect();
        identifiers.sort_unstable();
        let repeated = identifiers.windows(2).any(|pair| pair[0] == pair[1]);
        let sound = extensions.iter().filter(|extension| extension.critical).all(decodes);
        let alternative =
            extensions.iter().find(|extension| extension.extn_id == ID_CE_SUBJECT_ALT_NAME);
        let named = !tbs.subject().is_empty()
            || (tbs.version() == Version::V3
                && alternative.is_some_and(|alternative| {
                    alternative.critical
                        && SubjectAltName::from_der(alternative.extn_value.as_bytes())
                            .is_ok_and(|SubjectAltName(names)| !names.is_empty())
                }));
        let complete = named && !tbs.issuer().is_empty();
        if !(complete && !repeated && sound) {
            return None;
        }
        let subject = canonical(tbs.subject());
        let issuer = canonical(tbs.issuer());
        Some(Self { der, inner, subject, issuer })
    }

    fn tbs(&self) -> &TbsCertificate {
        self.inner.tbs_certificate()
    }

    fn subject(&self) -> &Name {
        self.tbs().subject()
    }

    pub fn extensions_decode(&self) -> bool {
        self.tbs().extensions().into_iter().flatten().all(decodes)
    }

    pub fn constraints_sound(&self) -> bool {
        let extensions = self.tbs().extensions().into_iter().flatten();
        let mut constraints =
            extensions.filter(|extension| extension.extn_id == ID_CE_NAME_CONSTRAINTS);
        constraints.all(|extension| {
            NameConstraints::from_der(extension.extn_value.as_bytes())
                .is_ok_and(|constraints| Constraints::parse(&constraints).is_ok())
        })
    }

    const fn named(&self) -> &Canonical {
        &self.subject
    }

    const fn issued(&self) -> &Canonical {
        &self.issuer
    }

    fn alternative(&self) -> Option<SubjectAltName> {
        alternative_names(self.tbs())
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
        self.subject == self.issuer
    }
}

impl<'a> Trust<'a> {
    pub fn new(roots: &'a [impl AsRef<[u8]>], algorithms: &'a WebPkiSupportedAlgorithms) -> Self {
        let anchors = roots.iter().filter_map(|root| Cert::parse(root.as_ref())).collect();
        Self { anchors, algorithms }
    }

    pub fn server(&self, chain: &[Cert<'_>], now: u64) -> Result<(), Refusal> {
        let Some((leaf, _)) = chain.split_first() else { return Err(BUILD.into()) };
        if self.trusted(leaf) {
            return Ok(());
        }
        let mut issuer: Option<&Canonical> = None;
        for (at, cert) in chain.iter().enumerate() {
            if issuer.is_some_and(|issuer| cert.named() != issuer) {
                return self.build(chain, now);
            }
            if at > 0 && self.trusted(cert) {
                let path = &chain[..at];
                let anchor = self.validate(path, now)?;
                return serves(leaf, path.get(1..).and_then(<[_]>::last), anchor);
            }
            issuer = Some(cert.issued());
        }
        let top = chain.last().unwrap_or(leaf);
        let anchored = self.anchors.iter().any(|anchor| anchor.named() == top.issued());
        if anchored {
            let anchor = self.validate(chain, now)?;
            serves(leaf, chain.get(1..).and_then(<[_]>::last), anchor)
        } else {
            self.build(chain, now)
        }
    }

    fn trusted(&self, cert: &Cert<'_>) -> bool {
        self.anchors.iter().any(|anchor| {
            anchor.der == cert.der || (anchor.named() == cert.named() && anchor.key() == cert.key())
        })
    }

    fn validate(&self, chain: &[Cert<'_>], now: u64) -> Result<&Cert<'a>, Refusal> {
        let path: Vec<&Cert<'_>> = chain.iter().collect();
        let Some(top) = path.last() else { return Err(BUILD.into()) };
        let mut failure = Cow::Borrowed(NO_ANCHOR);
        for anchor in self.anchors.iter().filter(|anchor| selects(anchor, top)) {
            match self.walk(anchor, &path, now) {
                Ok(()) => return Ok(anchor),
                Err(Failure::Path(reason)) => failure = reason,
                Err(Failure::Raw(reason)) => return Err(reason),
            }
        }
        Err(format!("{VALIDATION}{failure}").into())
    }

    fn build(&self, chain: &[Cert<'_>], now: u64) -> Result<(), Refusal> {
        let Some((leaf, pool)) = chain.split_first() else { return Err(BUILD.into()) };
        let mut path = vec![leaf];
        let mut budget = ATTEMPTS;
        let anchor = self.search(pool, &mut path, &mut budget, now)?.ok_or(Cow::Borrowed(BUILD))?;
        let sub = path.get(1..).and_then(<[_]>::last).copied();
        serves(leaf, sub, anchor)
    }

    fn search<'c, 'x>(
        &self,
        pool: &'c [Cert<'x>],
        path: &mut Vec<&'c Cert<'x>>,
        budget: &mut usize,
        now: u64,
    ) -> Result<Option<&Cert<'a>>, Refusal> {
        let (Some(left), Some(&current)) = (budget.checked_sub(1), path.last()) else {
            return Ok(None);
        };
        *budget = left;
        let issuer = current.issued();
        for anchor in self.anchors.iter().filter(|anchor| anchor.named() == issuer) {
            let Some(left) = budget.checked_sub(1) else { return Ok(None) };
            *budget = left;
            match self.walk(anchor, path, now) {
                Ok(()) => return Ok(Some(anchor)),
                Err(Failure::Raw(reason)) => return Err(reason),
                Err(Failure::Path(_)) => {}
            }
        }
        if path.len() >= LONGEST {
            return Ok(None);
        }
        for (at, candidate) in pool.iter().enumerate() {
            let repeated = pool[..at].iter().any(|earlier| earlier.der == candidate.der);
            let fresh = !path.iter().any(|&cert| ptr::eq(cert, candidate));
            if !repeated && fresh && candidate.named() == issuer {
                path.push(candidate);
                if let Some(anchor) = self.search(pool, path, budget, now)? {
                    return Ok(Some(anchor));
                }
                path.pop();
                if *budget == 0 {
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }

    fn linked(&self, anchor: &Cert<'_>, path: &[&Cert<'_>]) -> usize {
        let mut key = anchor.key();
        let mut subject = anchor.named();
        for (index, cert) in path.iter().rev().enumerate() {
            if cert.issued() != subject || !self.signs(key, cert) {
                return index;
            }
            key = cert.key();
            subject = cert.named();
        }
        path.len()
    }

    fn walk(&self, anchor: &Cert<'_>, path: &[&Cert<'_>], now: u64) -> Result<(), Failure> {
        let verified = self.linked(anchor, path);
        let length = path.len();
        let jdk = roots::JDK.contains(&fingerprint(anchor.der).as_str());
        let mut key = anchor.key();
        let mut subject = anchor.named();
        let mut room = length;
        let mut constraints: Vec<Constraints> = Vec::new();
        let mut policy = Policy::new(length);
        for (index, cert) in path.iter().rev().enumerate() {
            let position = index + 1;
            let last = position == length;
            let linked = index < verified;
            self.algorithm(cert, (position == 1).then_some(key), jdk)?;
            if !last {
                if cert.extension::<KeyUsage>().is_some_and(|usage| !usage.key_cert_sign()) {
                    return Err(CA_USAGE.into());
                }
                room = constrained(cert, position, room)?;
            }
            if linked && !constraints.is_empty() && (last || !cert.self_issued()) {
                let alternative = cert.alternative();
                match names::permits(
                    &constraints,
                    cert.named(),
                    cert.subject(),
                    alternative.as_ref(),
                ) {
                    Ok(true) => {}
                    Ok(false) => return Err(names::FAILED.into()),
                    Err(Stop::Path(reason)) => return Err(reason.into()),
                    Err(Stop::Raw(reason)) => return Err(Failure::Raw(reason.into())),
                }
            }
            if linked
                && let Some(found) = cert.extension::<NameConstraints>()
                && let Ok(parsed) = Constraints::parse(&found)
            {
                constraints.push(parsed);
            }
            if linked {
                policy.check(cert, last)?;
            }
            let validity = cert.tbs().validity();
            let start = validity.not_before.to_unix_duration().as_secs();
            let end = validity.not_after.to_unix_duration().as_secs();
            if now < start || now > end {
                return Err(VALIDITY.into());
            }
            if !linked && cert.issued() != subject {
                return Err(CHAINING.into());
            }
            if !linked && !self.signs(key, cert) {
                return Err(SIGNATURE.into());
            }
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
            let extensions = cert.tbs().extensions().into_iter().flatten();
            let mut unknown = extensions.filter(|extension| extension.critical);
            if unknown.any(|extension| !HANDLED.contains(&extension.extn_id)) {
                return Err(CRITICAL.into());
            }
            key = cert.key();
            subject = cert.named();
        }
        Ok(())
    }

    fn algorithm(
        &self,
        cert: &Cert<'_>,
        anchor: Option<&SubjectPublicKeyInfoOwned>,
        jdk: bool,
    ) -> Result<(), Refusal> {
        let algorithm = cert.inner.signature_algorithm();
        let signature = algorithm.oid;
        if matches!(signature, MD_2_WITH_RSA_ENCRYPTION | MD_5_WITH_RSA_ENCRYPTION) {
            let name = java_name(signature);
            return Err(format!(
                "Algorithm constraints check failed on signature algorithm: {name}"
            )
            .into());
        }
        if let Some((family, bits)) = anchor.and_then(weak) {
            return Err(format!(
                "Algorithm constraints check failed on keysize limits: {family} {bits} bit key."
            )
            .into());
        }
        let sha1 = match signature {
            SHA_1_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_1 | DSA_WITH_SHA_1 => true,
            ID_RSASSA_PSS => pss_hashes(algorithm).is_some_and(|hashes| hashes.contains(&ID_SHA_1)),
            _ => false,
        };
        if jdk && sha1 {
            let holder = principal(cert.subject());
            return Err(format!(
                "Usage constraint TLSServer check failed: SHA1 used with certificate: {holder}"
            )
            .into());
        }
        if let Some((family, bits)) = weak(cert.key()) {
            let holder = principal(cert.subject());
            return Err(format!(
                "Algorithm constraints check failed on keysize limits: {family} {bits} bit key used with certificate: {holder}"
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
            if key.algorithm.oid == ID_RSASSA_PSS {
                let restricted = key.algorithm.parameters.is_some();
                let compatible = algorithm.oid == ID_RSASSA_PSS
                    && (!restricted
                        || (pss_hashes(&key.algorithm) == pss_hashes(algorithm)
                            && pss(&key.algorithm)
                                .zip(pss(algorithm))
                                .is_some_and(|((_, own), (_, used))| own <= used)));
                if !compatible {
                    return false;
                }
            }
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
    tls13: bool,
) -> bool {
    let allowed = !tls13
        || matches!(
            scheme,
            SignatureScheme::ECDSA_NISTP256_SHA256
                | SignatureScheme::ECDSA_NISTP384_SHA384
                | SignatureScheme::ECDSA_NISTP521_SHA512
                | SignatureScheme::RSA_PSS_SHA256
                | SignatureScheme::RSA_PSS_SHA384
                | SignatureScheme::RSA_PSS_SHA512
                | SignatureScheme::ED25519
                | SignatureScheme::ED448
        );
    let Some(cert) = Cert::parse(certificate).filter(|_| allowed) else { return false };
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
        return key.algorithm.oid == RSA_ENCRYPTION
            && rsa_verifies(key, hash, salt, message, signature);
    }
    let Some(key_id) = content(&key.algorithm) else { return false };
    algorithms
        .mapping
        .iter()
        .filter(|(offered, _)| *offered == scheme)
        .flat_map(|(_, candidates)| {
            candidates.iter().take(if tls13 { 1 } else { candidates.len() })
        })
        .filter(|candidate| candidate.public_key_alg_id().as_ref() == key_id)
        .any(|candidate| {
            let public = key.subject_public_key.raw_bytes();
            candidate.verify_signature(public, message, signature).is_ok()
        })
}

fn decodes(extension: &Extension) -> bool {
    let value = extension.extn_value.as_bytes();
    match extension.extn_id {
        ID_CE_KEY_USAGE => KeyUsage::from_der(value).is_ok(),
        ID_CE_EXT_KEY_USAGE => ExtendedKeyUsage::from_der(value).is_ok(),
        ID_CE_BASIC_CONSTRAINTS => BasicConstraints::from_der(value).is_ok(),
        ID_CE_AUTHORITY_KEY_IDENTIFIER => AuthorityKeyIdentifier::from_der(value).is_ok(),
        ID_CE_SUBJECT_KEY_IDENTIFIER => SubjectKeyIdentifier::from_der(value).is_ok(),
        ID_CE_SUBJECT_ALT_NAME if extension.critical => SubjectAltName::from_der(value)
            .is_ok_and(|alternative| names::alternative(&alternative).is_ok()),
        ID_CE_CERTIFICATE_POLICIES => CertificatePolicies::from_der(value).is_ok(),
        ID_CE_POLICY_MAPPINGS => PolicyMappings::from_der(value).is_ok(),
        ID_CE_POLICY_CONSTRAINTS => PolicyConstraints::from_der(value).is_ok(),
        ID_CE_INHIBIT_ANY_POLICY => InhibitAnyPolicy::from_der(value).is_ok(),
        _ => true,
    }
}

fn selects(anchor: &Cert<'_>, top: &Cert<'_>) -> bool {
    if anchor.named() != top.issued() {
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
    let room = if cert.self_issued() {
        room
    } else {
        room.checked_sub(1).ok_or(Cow::Borrowed(TOO_LONG))?
    };
    Ok(room.min(limit))
}

fn serves(leaf: &Cert<'_>, sub: Option<&Cert<'_>>, anchor: &Cert<'_>) -> Result<(), Refusal> {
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
    if !netscape_server {
        return Err(NETSCAPE_SERVING.into());
    }
    let issued = leaf.tbs().validity().not_before.to_unix_duration().as_secs() / DAY;
    let trusted = fingerprint(anchor.der);
    if roots::SYMANTEC.contains(&trusted.as_str()) {
        let exempt =
            sub.filter(|sub| roots::SYMANTEC_EXEMPT.contains(&fingerprint(sub.der).as_str()));
        match exempt {
            Some(_) => return distrust(issued, DECEMBER_31_2019, "Symantec", anchor),
            None => distrust(issued, APRIL_16_2019, "Symantec", anchor)?,
        }
    }
    if roots::ENTRUST.contains(&trusted.as_str()) {
        distrust(issued, NOVEMBER_11_2024, "Entrust", anchor)?;
    }
    Ok(())
}

fn distrust(issued: u64, day: u64, owner: &str, holder: &Cert<'_>) -> Result<(), Refusal> {
    if issued <= day {
        return Ok(());
    }
    let date = match day {
        APRIL_16_2019 => "2019-04-16",
        DECEMBER_31_2019 => "2019-12-31",
        _ => "2024-11-11",
    };
    let holder = principal(holder.subject());
    Err(format!(
        "TLS Server certificate issued after {date} and anchored by a distrusted legacy {owner} root CA: {holder}"
    )
    .into())
}

fn fingerprint(der: &[u8]) -> String {
    let mut text = String::with_capacity(64);
    for byte in Sha256::digest(der) {
        write!(text, "{byte:02X}").ok();
    }
    text
}

fn same_algorithm(inner: &AlgorithmIdentifierOwned, outer: &AlgorithmIdentifierOwned) -> bool {
    let parameters = |algorithm: &AlgorithmIdentifierOwned| {
        algorithm
            .parameters
            .as_ref()
            .filter(|parameters| parameters.tag() != Tag::Null)
            .and_then(|parameters| parameters.to_der().ok())
    };
    inner.oid == outer.oid && parameters(inner) == parameters(outer)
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

fn pss_hashes(algorithm: &AlgorithmIdentifierOwned) -> Option<[ObjectIdentifier; 2]> {
    let parameters = algorithm.parameters.as_ref()?.to_der().ok()?;
    let parameters = RsaPssParams::<Any>::from_der(&parameters).ok()?;
    let mask = parameters.mask_gen.parameters.as_ref().map_or(ID_SHA_1, |inner| inner.oid);
    Some([parameters.hash.oid, mask])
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

pub fn alternative_names(tbs: &TbsCertificate) -> Option<SubjectAltName> {
    let found = tbs.get_extension::<SubjectAltName>().ok().flatten();
    found.map(|(_, names)| names).filter(|found| names::alternative(found).is_ok())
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
    let mut compact = String::with_capacity(text.len() + 1);
    let mut white = false;
    for (at, char) in text.chars().enumerate() {
        if (at == 0 && char == '#') || ESCAPED.contains(char) {
            compact.push('\\');
        }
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
    use super::{
        APRIL_16_2019, Cert, DECEMBER_31_2019, NOVEMBER_11_2024, Trust, distrust, fingerprint,
        handshake, roots, same_name,
    };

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
        let trust = Trust::new(&roots, &algorithms);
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
                "Algorithm constraints check failed on keysize limits: RSA 512 bit key used with certificate: CN=localhost"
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
    fn sha1_is_refused_only_under_a_jdk_root() {
        let roots = certificates(CA).expect("root");
        let algorithms = default_provider().signature_verification_algorithms;
        let trust = Trust::new(&roots, &algorithms);
        let server = certificate(data!("sha1.crt")).expect("server");
        let server = Cert::parse(&server).expect("parse");
        assert_eq!(
            trust.algorithm(&server, None, true).map_err(Cow::into_owned),
            Err(
                "Usage constraint TLSServer check failed: SHA1 used with certificate: CN=localhost"
                    .into()
            )
        );
        assert!(trust.algorithm(&server, None, false).is_ok());
        assert!(
            roots::JDK
                .contains(&"96BCEC06264976F37460779ACF28C5A7CFE8A3C0AAE11A8FFCEE05C0BDDF08C6")
        );
        assert!(!roots::JDK.contains(&fingerprint(&roots[0]).as_str()));
    }

    #[test]
    fn distrusted_roots_refuse_later_server_certificates() {
        let anchor = certificate(CA).expect("root");
        let anchor = Cert::parse(&anchor).expect("parse");
        assert!(distrust(NOVEMBER_11_2024, NOVEMBER_11_2024, "Entrust", &anchor).is_ok());
        assert_eq!(
            distrust(NOVEMBER_11_2024 + 1, NOVEMBER_11_2024, "Entrust", &anchor).map_err(Cow::into_owned),
            Err("TLS Server certificate issued after 2024-11-11 and anchored by a distrusted legacy Entrust root CA: CN=Test CA".into())
        );
    }

    #[test]
    fn name_constraints_of_intermediates_are_enforced() {
        assert_eq!(
            check(CA, data!("chain_ncinter_leaf.crt")),
            Err(format!("{VALIDATION}name constraints check failed"))
        );
        assert_eq!(check(CA, data!("chain_ncinter_leafex.crt")), Ok(()));
    }

    #[test]
    fn certificate_policies_are_checked_like_java() {
        let validation = |reason: &str| Err(format!("{VALIDATION}{reason}"));
        assert_eq!(
            check(CA, data!("chain_pcinter_leaf.crt")),
            validation("non-null policy tree required and policy tree is null")
        );
        assert_eq!(
            check(CA, data!("chain_mapinter_leaf.crt")),
            validation("encountered an issuerDomainPolicy of ANY_POLICY")
        );
        assert_eq!(
            check(CA, data!("qual.crt")),
            validation("critical policy qualifiers present in certificate")
        );
    }

    #[test]
    fn malformed_certificates_are_not_parsed() {
        for broken in [data!("dup.crt").as_slice(), data!("mismatch.crt")] {
            let broken = certificate(broken).expect("der");
            assert!(Cert::parse(&broken).is_none());
        }
    }

    #[test]
    fn empty_issuers_and_subjects_are_not_parsed_like_java() {
        for incomplete in [data!("by_empty.crt").as_slice(), data!("empty.crt")] {
            let incomplete = certificate(incomplete).expect("der");
            assert!(Cert::parse(&incomplete).is_none());
        }
    }

    #[test]
    fn symantec_roots_name_the_root_for_exempt_sub_cas_too() {
        let anchor = certificate(CA).expect("root");
        let anchor = Cert::parse(&anchor).expect("parse");
        assert_eq!(
            distrust(APRIL_16_2019 + 1, APRIL_16_2019, "Symantec", &anchor).map_err(Cow::into_owned),
            Err("TLS Server certificate issued after 2019-04-16 and anchored by a distrusted legacy Symantec root CA: CN=Test CA".into())
        );
        assert!(distrust(APRIL_16_2019, APRIL_16_2019, "Symantec", &anchor).is_ok());
        assert_eq!(APRIL_16_2019 * 86_400, 1_555_372_800);
        assert_eq!(DECEMBER_31_2019 * 86_400, 1_577_750_400);
        assert_eq!(NOVEMBER_11_2024 * 86_400, 1_731_283_200);
    }

    #[test]
    fn an_unparseable_alternative_name_is_absent_for_both_checks() {
        assert_eq!(check(CA, data!("chain_bank.crt")), Ok(()));
        let leaf = certificate(data!("bank.crt")).expect("leaf");
        assert!(!super::super::verifier::matches("db.bank.com", &leaf));
        assert!(!super::super::verifier::matches("x.p.example", &leaf));
        let parsed = Cert::parse(&leaf).expect("parse");
        assert!(parsed.alternative().is_none());
    }

    #[test]
    fn names_are_canonicalised_once_per_certificate() {
        let leaf = certificate(data!("v3.crt")).expect("leaf");
        let parsed = Cert::parse(&leaf).expect("parse");
        assert_eq!(parsed.named(), &super::canonical(parsed.subject()));
        assert_eq!(parsed.issued(), &super::canonical(parsed.tbs().issuer()));
        assert!(!parsed.self_issued());
    }

    #[test]
    fn undecodable_name_constraints_refuse_the_certificate() {
        let broken = certificate(data!("interx400.crt")).expect("der");
        let broken = Cert::parse(&broken).expect("parse");
        assert!(!broken.constraints_sound());
        let sound = certificate(data!("interv3.crt")).expect("der");
        assert!(Cert::parse(&sound).expect("parse").constraints_sound());
    }

    #[test]
    fn a_pss_key_verifies_only_pss_signatures() {
        let algorithms = default_provider().signature_verification_algorithms;
        let roots = certificates(CA).expect("root");
        let trust = Trust::new(&roots, &algorithms);
        let issuer = certificate(data!("r1024.crt")).expect("issuer");
        let issuer_pss = certificate(data!("r1024pss.crt")).expect("issuer");
        let leaf = certificate(data!("by_r1024.crt")).expect("leaf");
        let (issuer, issuer_pss) =
            (Cert::parse(&issuer).expect("parse"), Cert::parse(&issuer_pss).expect("parse"));
        let leaf = Cert::parse(&leaf).expect("parse");
        assert!(trust.signs(issuer.key(), &leaf));
        assert!(!trust.signs(issuer_pss.key(), &leaf));
        let message = data!("message.txt");
        for (scheme, signature) in [
            (SignatureScheme::RSA_PKCS1_SHA256, data!("message.pkcs1").as_slice()),
            (SignatureScheme::RSA_PSS_SHA256, data!("message.pss")),
        ] {
            assert!(!handshake(&algorithms, issuer_pss.der, scheme, message, signature, false));
        }
    }

    #[test]
    fn a_forged_chain_is_refused_before_policies_are_processed() {
        assert_eq!(
            check(CA, data!("chain_mapforged.crt")),
            Err(format!("{VALIDATION}signature check failed"))
        );
        assert_eq!(
            check(CA, data!("chain_mapinter_leaf.crt")),
            Err(format!("{VALIDATION}encountered an issuerDomainPolicy of ANY_POLICY"))
        );
        assert_eq!(
            check(CA, data!("chain_mapleafforged.crt")),
            Err(format!("{VALIDATION}encountered an issuerDomainPolicy of ANY_POLICY"))
        );
    }

    #[test]
    fn an_extension_that_does_not_decode_refuses_the_certificate() {
        let broken = certificate(data!("kuber.crt")).expect("der");
        assert!(Cert::parse(&broken).is_none());
        let loose = certificate(data!("akiber.crt")).expect("der");
        let loose = Cert::parse(&loose).expect("a non-critical extension does not stop parsing");
        assert!(!loose.extensions_decode());
        let sound = certificate(data!("v3.crt")).expect("der");
        assert!(Cert::parse(&sound).expect("parse").extensions_decode());
    }

    #[test]
    fn unsupported_name_comparisons_fail_the_handshake_like_java() {
        assert_eq!(
            check(CA, data!("chain_mailleaf.crt")),
            Err("Cannot invoke \"String.equalsIgnoreCase(String)\" because \"<local3>\" is null"
                .into())
        );
        assert_eq!(
            check(CA, data!("chain_ridleaf.crt")),
            Err("Unsupported handshake message: certificate".into())
        );
    }

    #[test]
    fn path_building_gives_up_within_its_budget() {
        assert_eq!(check(CA, data!("chain_loop9.crt")), Err(BUILD.into()));
    }

    #[test]
    fn small_rsa_keys_sign_the_handshake() {
        let algorithms = default_provider().signature_verification_algorithms;
        let server = certificate(data!("r1024.crt")).expect("server");
        let message = data!("message.txt");
        let pkcs1 = data!("message.pkcs1");
        let pss = data!("message.pss");
        let signed = |scheme, message: &[u8], signature: &[u8], tls13| {
            handshake(&algorithms, &server, scheme, message, signature, tls13)
        };
        assert!(signed(SignatureScheme::RSA_PKCS1_SHA256, message, pkcs1, false));
        assert!(signed(SignatureScheme::RSA_PSS_SHA256, message, pss, false));
        assert!(signed(SignatureScheme::RSA_PSS_SHA256, message, pss, true));
        assert!(!signed(SignatureScheme::RSA_PKCS1_SHA256, message, pkcs1, true));
        assert!(!signed(SignatureScheme::RSA_PSS_SHA256, message, pkcs1, false));
        assert!(!signed(SignatureScheme::RSA_PKCS1_SHA256, b"other", pkcs1, false));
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
        let hashed = name(b"\x30\x16\x31\x14\x30\x12\x06\x03\x55\x04\x03\x0c\x0b#1403616263");
        let teletex = name(b"\x30\x0e\x31\x0c\x30\x0a\x06\x03\x55\x04\x03\x14\x03abc");
        assert!(!same_name(&hashed, &teletex));
        let escaped = name(b"\x30\x10\x31\x0e\x30\x0c\x06\x03\x55\x04\x03\x0c\x05\\\\#ab");
        let plain = name(b"\x30\x0f\x31\x0d\x30\x0b\x06\x03\x55\x04\x03\x0c\x04\\#ab");
        let bare = name(b"\x30\x0e\x31\x0c\x30\x0a\x06\x03\x55\x04\x03\x0c\x03#ab");
        assert!(!same_name(&plain, &bare));
        assert!(!same_name(&escaped, &plain));
    }
}

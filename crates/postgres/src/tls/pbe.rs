use std::borrow::Cow;

use aes::{Aes128, Aes256};
use cbc::Decryptor;
use cbc::cipher::block_padding::Pkcs7;
use cbc::cipher::{BlockCipherDecrypt, BlockModeDecrypt, KeyInit, KeyIvInit, StreamCipher};
use des::{Des, TdesEde3};
use md5::{Digest, Md5};
use pbkdf2::pbkdf2_hmac;
use pkcs8::der::asn1::{AnyRef, OctetStringRef};
use pkcs8::der::{self, Decode, Reader, SliceReader};
use pkcs8::{AlgorithmIdentifierRef, ObjectIdentifier};
use pkcs12::kdf::{Pkcs12KeyType, derive_key};
use rc2::Rc2;
use rc4::Rc4;
use sha1::Sha1;
use sha2::{Sha224, Sha256, Sha384, Sha512, Sha512_224, Sha512_256};
use zeroize::{Zeroize, Zeroizing};

use super::Secret;
use super::error::Error;

const PBES2: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.13");
const PBKDF2: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.12");
const MD5_DES: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.3");
const AES_128: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.16.840.1.101.3.4.1.2");
const AES_256: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.16.840.1.101.3.4.1.42");
const PKCS12: [(ObjectIdentifier, Pkcs12Cipher); 5] = [
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.12.1.1"), Pkcs12Cipher::Rc4(16)),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.12.1.2"), Pkcs12Cipher::Rc4(5)),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.12.1.3"), Pkcs12Cipher::TripleDes),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.12.1.5"), Pkcs12Cipher::Rc2(16)),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.12.1.6"), Pkcs12Cipher::Rc2(5)),
];
const PRFS: [(ObjectIdentifier, Prf); 7] = [
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.7"), Prf::Sha1),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.8"), Prf::Sha224),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.9"), Prf::Sha256),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.10"), Prf::Sha384),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.11"), Prf::Sha512),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.12"), Prf::Sha512_224),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.2.13"), Prf::Sha512_256),
];
const NAMED: [(ObjectIdentifier, &str); 4] = [
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.6"), "PBEWithMD5AndRC2"),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.10"), "PBEWithSHA1AndDES"),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.11"), "PBEWithSHA1AndRC2"),
    (ObjectIdentifier::new_unwrap("1.2.840.113549.1.5.13"), "PBES2"),
];
const DES_SALT: usize = 8;
const SHORTEST_SALT: usize = 8;
const BLOCK: usize = 8;

#[derive(Clone, Copy)]
enum Pkcs12Cipher {
    Rc4(usize),
    TripleDes,
    Rc2(usize),
}

#[derive(Clone, Copy)]
enum Prf {
    Sha1,
    Sha224,
    Sha256,
    Sha384,
    Sha512,
    Sha512_224,
    Sha512_256,
}

enum Scheme<'a> {
    Md5Des(Salted<'a>),
    Pkcs12(Pkcs12Cipher, Salted<'a>),
    Pbes2 { prf: Prf, salted: Salted<'a>, wide: bool, iv: &'a [u8] },
}

struct Salted<'a> {
    salt: &'a [u8],
    count: i32,
}

pub fn decrypt(data: &[u8], path: &str, password: Option<&str>) -> Result<Secret, Error> {
    let (algorithm, content) = split(data).map_err(|_| Error::ReadKey(path.into()))?;
    let scheme = scheme(&algorithm, path)?;
    let password = password.ok_or(Error::NoPassword)?;
    scheme
        .zip(ascii(password))
        .and_then(|(scheme, password)| scheme.decrypt(password, content))
        .ok_or_else(|| Error::DecryptKey(path.into()))
}

fn split(data: &[u8]) -> der::Result<(AlgorithmIdentifierRef<'_>, &[u8])> {
    let mut reader = SliceReader::new(data)?;
    let parts = reader.sequence(|inner| {
        let algorithm = AlgorithmIdentifierRef::decode(inner)?;
        let content: &OctetStringRef = inner.decode()?;
        Ok::<_, der::Error>((algorithm, content.as_bytes()))
    })?;
    reader.finish()?;
    Ok(parts)
}

fn known<T: Copy>(table: &[(ObjectIdentifier, T)], oid: ObjectIdentifier) -> Option<T> {
    table.iter().find(|(known, _)| *known == oid).map(|&(_, found)| found)
}

fn scheme<'a>(
    algorithm: &AlgorithmIdentifierRef<'a>,
    path: &str,
) -> Result<Option<Scheme<'a>>, Error> {
    let unreadable = || Error::ReadKey(path.into());
    let parameters = algorithm.parameters.filter(|parameters| !parameters.is_null());
    let salted = || parameters.map(salted).transpose().map_err(|_| unreadable());
    match (algorithm.oid, parameters, known(&PKCS12, algorithm.oid)) {
        (PBES2, Some(parameters), _) => pbes2(parameters).map(Some).ok_or_else(unreadable),
        (MD5_DES, ..) => Ok(salted()?.map(Scheme::Md5Des)),
        (_, _, Some(cipher)) => Ok(salted()?.map(|salted| Scheme::Pkcs12(cipher, salted))),
        (oid, ..) => Err(Error::Algorithm(
            known(&NAMED, oid).map_or_else(|| Cow::Owned(oid.to_string()), Cow::Borrowed),
        )),
    }
}

fn salted(parameters: AnyRef<'_>) -> der::Result<Salted<'_>> {
    parameters.sequence(|reader| {
        let salt: &OctetStringRef = reader.decode()?;
        Ok::<_, der::Error>(Salted { salt: salt.as_bytes(), count: reader.decode()? })
    })
}

fn pbes2(parameters: AnyRef<'_>) -> Option<Scheme<'_>> {
    let parsed = parameters.sequence(|reader| {
        let (kdf, salted, prf) = reader.sequence(|kdf| {
            let oid: ObjectIdentifier = kdf.decode()?;
            let (salted, prf) = kdf.sequence(|inner| {
                let salt: &OctetStringRef = inner.decode()?;
                let count = inner.decode()?;
                inner.decode::<Option<i32>>()?;
                let prf: Option<AlgorithmIdentifierRef<'_>> = inner.decode()?;
                Ok::<_, der::Error>((Salted { salt: salt.as_bytes(), count }, prf))
            })?;
            Ok::<_, der::Error>((oid, salted, prf))
        })?;
        let (cipher, iv) = reader.sequence(|scheme| {
            let oid: ObjectIdentifier = scheme.decode()?;
            let iv: &OctetStringRef = scheme.decode()?;
            Ok::<_, der::Error>((oid, iv.as_bytes()))
        })?;
        Ok::<_, der::Error>((kdf, salted, prf, cipher, iv))
    });
    let (kdf, salted, prf, cipher, iv) = parsed.ok()?;
    let prf = match prf {
        None => Prf::Sha1,
        Some(prf) if prf.parameters.is_none_or(AnyRef::is_null) => known(&PRFS, prf.oid)?,
        Some(_) => return None,
    };
    let wide = match cipher {
        AES_128 => false,
        AES_256 => true,
        _ => return None,
    };
    (kdf == PBKDF2).then_some(Scheme::Pbes2 { prf, salted, wide, iv })
}

fn ascii(password: &str) -> Option<&[u8]> {
    let printable = password.bytes().all(|byte| (b' '..=b'~').contains(&byte));
    (printable || password == "\0").then_some(password.as_bytes())
}

impl Scheme<'_> {
    fn decrypt(self, password: &[u8], data: &[u8]) -> Option<Secret> {
        match self {
            Self::Md5Des(Salted { salt, count }) => {
                if salt.len() != DES_SALT || count < 1 {
                    return None;
                }
                let mut block = Md5::new().chain_update(password).chain_update(salt).finalize();
                for _ in 1..count {
                    block = Md5::digest(block);
                }
                let (key, iv) = block.split_at(BLOCK);
                let plain = cbc::<Des>(key, iv, data);
                block.zeroize();
                plain
            }
            Self::Pkcs12(cipher, salted) => {
                if salted.salt.len() < SHORTEST_SALT {
                    return None;
                }
                let bmp: Secret = Zeroizing::new(if password == b"\0" {
                    Vec::new()
                } else {
                    password.iter().flat_map(|&byte| [0, byte]).chain([0, 0]).collect()
                });
                let derive = |kind, length| {
                    derive_key::<Sha1>(&bmp, salted.salt, kind, salted.count, length)
                        .ok()
                        .map(Zeroizing::new)
                };
                let iv = || derive(Pkcs12KeyType::Iv, BLOCK);
                match cipher {
                    Pkcs12Cipher::Rc4(length) => {
                        let key = derive(Pkcs12KeyType::EncryptionKey, length)?;
                        let mut stream = Rc4::new_from_slice(&key).ok()?;
                        let mut plain = Zeroizing::new(data.to_vec());
                        stream.apply_keystream(&mut plain);
                        Some(plain)
                    }
                    Pkcs12Cipher::TripleDes => {
                        cbc::<TdesEde3>(&derive(Pkcs12KeyType::EncryptionKey, 24)?, &iv()?, data)
                    }
                    Pkcs12Cipher::Rc2(length) => {
                        cbc::<Rc2>(&derive(Pkcs12KeyType::EncryptionKey, length)?, &iv()?, data)
                    }
                }
            }
            Self::Pbes2 { prf, salted: Salted { salt, count }, wide, iv } => {
                let rounds = u32::try_from(count).ok().filter(|&rounds| rounds > 0)?;
                if salt.len() < SHORTEST_SALT {
                    return None;
                }
                let mut key = Zeroizing::new([0; 32]);
                let key = if wide { &mut key[..] } else { &mut key[..16] };
                let derive = match prf {
                    Prf::Sha1 => pbkdf2_hmac::<Sha1>,
                    Prf::Sha224 => pbkdf2_hmac::<Sha224>,
                    Prf::Sha256 => pbkdf2_hmac::<Sha256>,
                    Prf::Sha384 => pbkdf2_hmac::<Sha384>,
                    Prf::Sha512 => pbkdf2_hmac::<Sha512>,
                    Prf::Sha512_224 => pbkdf2_hmac::<Sha512_224>,
                    Prf::Sha512_256 => pbkdf2_hmac::<Sha512_256>,
                };
                derive(password, salt, rounds, key);
                if wide { cbc::<Aes256>(key, iv, data) } else { cbc::<Aes128>(key, iv, data) }
            }
        }
    }
}

fn cbc<C: BlockCipherDecrypt + KeyInit>(key: &[u8], iv: &[u8], data: &[u8]) -> Option<Secret> {
    let decryptor = Decryptor::<C>::new_from_slices(key, iv).ok()?;
    let mut plain = Zeroizing::new(data.to_vec());
    let length = decryptor.decrypt_padded::<Pkcs7>(&mut plain).ok()?.len();
    plain.truncate(length);
    Some(plain)
}

#[cfg(test)]
mod tests {
    use std::fs::read;

    use super::super::error::Error;
    use super::decrypt;

    const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/tls/testdata/pbe/");
    const PLAIN: &[u8] = include_bytes!("testdata/rsa.pk8");

    fn open(name: &str, password: Option<&str>) -> Result<Vec<u8>, Error> {
        let data = read(format!("{DATA}{name}")).expect("key");
        decrypt(&data, name, password).map(|plain| plain.to_vec())
    }

    #[test]
    fn java_pbe_ciphers_decrypt() {
        for name in [
            "md5-des.pk8",
            "sha1-3des.pk8",
            "sha1-rc2-40.pk8",
            "sha1-rc2-128.pk8",
            "sha1-rc4-40.pk8",
            "sha1-rc4-128.pk8",
            "aes-128.pk8",
            "aes-256.pk8",
            "sha1-aes-128.pk8",
            "sha224-aes-128.pk8",
            "sha384-aes-128.pk8",
            "sha512-aes-256.pk8",
            "sha512-224-aes-128.pk8",
            "sha512-256-aes-128.pk8",
        ] {
            assert_eq!(open(name, Some("secret")).ok().as_deref(), Some(PLAIN), "{name}");
            assert_ne!(open(name, Some("wrong")).ok().as_deref(), Some(PLAIN), "{name}");
            assert!(matches!(open(name, None), Err(Error::NoPassword)), "{name}");
        }
    }

    #[test]
    fn ciphers_java_cannot_find_are_named() {
        let named = |name| match open(name, None) {
            Err(Error::Algorithm(algorithm)) => algorithm.into_owned(),
            other => panic!("{name}: {:?}", other.err()),
        };
        assert_eq!(named("sha1-des.pk8"), "PBEWithSHA1AndDES");
        assert_eq!(named("md5-rc2.pk8"), "PBEWithMD5AndRC2");
        assert_eq!(named("sha1-2des.pk8"), "1.2.840.113549.1.12.1.4");
    }

    #[test]
    fn pbes2_without_pbkdf2_and_aes_128_or_256_is_unreadable() {
        for name in ["aes-192.pk8", "des.pk8", "3des.pk8", "scrypt.pk8"] {
            assert!(matches!(open(name, Some("secret")), Err(Error::ReadKey(_))), "{name}");
        }
    }

    #[test]
    fn passwords_must_be_printable_ascii() {
        assert!(matches!(open("aes-nonascii.pk8", Some("s\u{e9}cret")), Err(Error::DecryptKey(_))));
        assert!(matches!(
            open("md5-des-nonascii.pk8", Some("s\u{e9}cret")),
            Err(Error::DecryptKey(_))
        ));
        assert_eq!(open("aes-empty.pk8", Some("")).ok().as_deref(), Some(PLAIN));
        assert_eq!(open("sha1-3des-empty.pk8", Some("")).ok().as_deref(), Some(PLAIN));
    }
}

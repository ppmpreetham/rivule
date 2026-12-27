use std::iter;

use base64::Engine;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use rustls::pki_types::CertificateDer;
use x509_cert::Certificate;
use x509_cert::der::asn1::{AnyRef, IntRef, ObjectIdentifier};
use x509_cert::der::{self, Decode, Reader, SliceReader, Tagged};
use x509_cert::spki::AlgorithmIdentifierRef;

pub const JAVA: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(true),
);

const SEQUENCE: u8 = 0x30;
const CERTIFICATES: u8 = 0xA0;
const REVOCATIONS: u8 = 0xA1;
const SIGNED_DATA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.7.2");
const NETSCAPE_CHAIN: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.16.840.1.113730.2.5");
const HYPHENS: &[u8] = b"-----";

#[derive(Debug)]
pub struct Invalid;

pub fn certificates(mut input: &[u8]) -> Result<Vec<CertificateDer<'static>>, Invalid> {
    let filled = !input.is_empty();
    let Some(first) = block(&mut input)? else {
        return if filled { Err(Invalid) } else { Ok(Vec::new()) };
    };
    if let Some(chain) = [false, true].into_iter().find_map(|old| pkcs7(&first, old).ok()) {
        return Ok(chain);
    }
    iter::once(Ok(first))
        .chain(iter::from_fn(|| block(&mut input).transpose()))
        .map(|data| data.and_then(parse))
        .collect()
}

pub fn certificate(mut input: &[u8]) -> Result<CertificateDer<'static>, Invalid> {
    block(&mut input)?.ok_or(Invalid).and_then(parse)
}

fn parse(data: Vec<u8>) -> Result<CertificateDer<'static>, Invalid> {
    Certificate::from_der(&data).map_err(|_| Invalid)?;
    Ok(data.into())
}

fn pkcs7(data: &[u8], old: bool) -> der::Result<Vec<CertificateDer<'static>>> {
    let (kind, content) = content_info(&mut SliceReader::new(data)?, old)?;
    let content = content.ok_or_else(|| der::Tag::Sequence.value_error())?;
    match kind {
        SIGNED_DATA => content.sequence(signed_data),
        NETSCAPE_CHAIN => {
            content.tag().assert_eq(der::Tag::Sequence)?;
            let mut chain = Vec::new();
            each(content.value(), |certificate| {
                chain.push(owned(certificate)?);
                Ok(())
            })?;
            Ok(chain)
        }
        _ => Err(der::Tag::ObjectIdentifier.value_error().into()),
    }
}

fn content_info<'a>(
    reader: &mut SliceReader<'a>,
    old: bool,
) -> der::Result<(ObjectIdentifier, Option<AnyRef<'a>>)> {
    reader.sequence(|info| {
        let kind = info.decode()?;
        if info.is_finished() {
            return Ok((kind, None));
        }
        let wrapper: AnyRef<'a> = info.decode()?;
        let content = if old { wrapper } else { AnyRef::from_der(wrapper.value())? };
        Ok((kind, Some(content)))
    })
}

fn signed_data(reader: &mut SliceReader<'_>) -> der::Result<Vec<CertificateDer<'static>>> {
    reader.decode::<IntRef<'_>>()?;
    let digests: AnyRef<'_> = reader.decode()?;
    digests.tag().assert_eq(der::Tag::Set)?;
    each(digests.value(), |algorithm| AlgorithmIdentifierRef::from_der(algorithm).map(drop))?;
    content_info(reader, false)?;
    let mut chain = Vec::new();
    if reader.peek_byte() == Some(CERTIFICATES) {
        let certificates: AnyRef<'_> = reader.decode()?;
        each(certificates.value(), |certificate| {
            if certificate.first() == Some(&SEQUENCE) {
                chain.push(owned(certificate)?);
            } else {
                tracing::warn!("a PKCS#7 certificate that is not X.509 is ignored");
            }
            Ok(())
        })?;
    }
    if reader.peek_byte() == Some(REVOCATIONS) {
        let revocations: AnyRef<'_> = reader.decode()?;
        if !revocations.value().is_empty() {
            return Err(der::Tag::Set.value_error().into());
        }
    }
    let signers: AnyRef<'_> = reader.decode()?;
    signers.tag().assert_eq(der::Tag::Set)?;
    if !signers.value().is_empty() {
        return Err(der::Tag::Set.value_error().into());
    }
    Ok(chain)
}

fn each(value: &[u8], mut action: impl FnMut(&[u8]) -> der::Result<()>) -> der::Result<()> {
    let mut reader = SliceReader::new(value)?;
    while !reader.is_finished() {
        action(reader.tlv_bytes()?)?;
    }
    Ok(())
}

fn owned(data: &[u8]) -> der::Result<CertificateDer<'static>> {
    Certificate::from_der(data)?;
    Ok(data.to_vec().into())
}

fn block(input: &mut &[u8]) -> Result<Option<Vec<u8>>, Invalid> {
    match input.first() {
        None => Ok(None),
        Some(&SEQUENCE) => der(input).map(Some),
        Some(_) => pem(input),
    }
}

fn der(input: &mut &[u8]) -> Result<Vec<u8>, Invalid> {
    let mut reader = SliceReader::new(input).map_err(|_| Invalid)?;
    AnyRef::decode(&mut reader).map_err(|_| Invalid)?;
    let length = usize::try_from(reader.position()).map_err(|_| Invalid)?;
    let (data, rest) = input.split_at(length);
    *input = rest;
    Ok(data.to_vec())
}

fn pem(input: &mut &[u8]) -> Result<Option<Vec<u8>>, Invalid> {
    let start = (0..input.len()).find(|&at| {
        (at == 0 || matches!(input[at - 1], b'\r' | b'\n')) && input[at..].starts_with(HYPHENS)
    });
    let Some(start) = start else {
        *input = &[];
        return Ok(None);
    };
    let rest = &input[start + HYPHENS.len()..];
    let line = rest.iter().position(|byte| matches!(byte, b'\r' | b'\n')).ok_or(Invalid)?;
    let header = [HYPHENS, &rest[..line]].concat();
    let (end, mut data, skipped) = match (rest[line], rest.get(line + 1)) {
        (b'\n', _) => (b'\n', Vec::new(), 1),
        (_, None) => return Err(Invalid),
        (_, Some(&b'\n')) => (b'\n', Vec::new(), 2),
        (_, Some(&next)) => (b'\r', vec![next], 2),
    };
    let body = &rest[line + skipped..];
    let dash = body.iter().position(|&byte| byte == b'-').ok_or(Invalid)?;
    data.extend_from_slice(&body[..dash]);
    let tail = &body[dash + 1..];
    let stop = tail.iter().position(|&byte| byte == end || byte == b'\n').unwrap_or(tail.len());
    let footer: Vec<u8> = iter::once(b'-')
        .chain(tail[..stop].iter().copied().filter(|&byte| byte != b'\r'))
        .collect();
    *input = tail.get(stop + 1..).unwrap_or_default();
    if !matching(&header, &footer) {
        return Err(Invalid);
    }
    let text: Vec<u8> = data
        .into_iter()
        .filter(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'='))
        .collect();
    JAVA.decode(text).map(Some).map_err(|_| Invalid)
}

fn kind<'a>(text: &'a [u8], start: &[u8], shortest: usize) -> Option<&'a [u8]> {
    let text = text.trim_ascii_end();
    (text.len() >= shortest).then_some(text)?.strip_prefix(start)?.strip_suffix(HYPHENS)
}

fn matching(header: &[u8], footer: &[u8]) -> bool {
    matches!(
        (kind(header, b"-----BEGIN ", 16), kind(footer, b"-----END ", 14)),
        (Some(begin), Some(end)) if begin == end
    )
}

#[cfg(test)]
mod tests {
    use super::{certificate, certificates};

    const CA: &[u8] = include_bytes!("testdata/ca.crt");
    const CA_DER: &[u8] = include_bytes!("testdata/ca.der");
    const SERVER: &[u8] = include_bytes!("testdata/server.crt");
    const P7B: &[u8] = include_bytes!("testdata/chain.p7b");
    const P7B_DER: &[u8] = include_bytes!("testdata/chain.p7b.der");
    const EMPTY_P7B: &[u8] = include_bytes!("testdata/empty.p7b");
    const CRL_P7B: &[u8] = include_bytes!("testdata/crl.p7b");
    const SIGNED_P7B: &[u8] = include_bytes!("testdata/signed.p7b");
    const BROKEN: &str = "-----BEGIN CERTIFICATE-----\nMIIBszCCAVmgAwIBAgIUQ3o4m1qNn2l2vRk3Rd0Jx5o7m1UwCgYIKoZIzj0EAwIw\n-----END CERTIFICATE-----\n";

    #[test]
    fn empty_input_has_no_certificates_but_junk_is_refused() {
        assert!(certificates(b"").is_ok_and(|chain| chain.is_empty()));
        assert!(certificates(b"\n\n").is_err());
        assert!(certificate(b"").is_err());
    }

    #[test]
    fn a_broken_block_is_refused() {
        assert!(certificates(BROKEN.as_bytes()).is_err());
        assert!(certificates(b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END X509-----\n").is_err());
        assert!(certificates(b"\x30\x82\x01").is_err());
    }

    #[test]
    fn pem_and_der_blocks_are_read_in_any_order() {
        let der = certificates(CA_DER).expect("der");
        let pem = certificates(CA).expect("pem");
        assert_eq!(der, pem);
        let text: Vec<u8> = [b"Bag Attributes\r\n".as_slice(), SERVER, CA_DER, b"\n", CA].concat();
        let chain = certificates(&text).expect("chain");
        assert_eq!(chain.len(), 3);
        assert_eq!(chain[1], der[0]);
        assert_eq!(chain[2], der[0]);
    }

    #[test]
    fn pkcs7_bundles_give_their_certificates_like_java() {
        let ca = certificates(CA).expect("ca");
        let server = certificates(SERVER).expect("server");
        let chain = [server[0].as_ref(), ca[0].as_ref()];
        let bundle = |data: &[u8]| certificates(data).map(|found| found.len());
        assert!(certificates(P7B).is_ok_and(|found| found.iter().map(AsRef::as_ref).eq(chain)));
        assert!(certificates(P7B_DER).is_ok_and(|found| found.iter().map(AsRef::as_ref).eq(chain)));
        assert_eq!(bundle(&[P7B, SERVER].concat()).ok(), Some(2));
        assert!(certificates(&[SERVER, P7B].concat()).is_err());
        assert_eq!(bundle(EMPTY_P7B).ok(), Some(0));
        assert!(certificates(CRL_P7B).is_err());
        assert!(certificates(SIGNED_P7B).is_err());
    }

    #[test]
    fn one_certificate_is_the_first_block() {
        let text = [CA, SERVER].concat();
        assert_eq!(certificate(&text).ok(), certificates(CA).expect("pem").into_iter().next());
        assert!(certificate(b"-----BEGIN CERTIFICATE-----").is_err());
    }
}

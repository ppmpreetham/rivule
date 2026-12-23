use std::iter;

use base64::Engine;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use rustls::pki_types::CertificateDer;
use x509_cert::Certificate;
use x509_cert::der::asn1::AnyRef;
use x509_cert::der::{Decode, Reader, SliceReader};

pub const JAVA: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(true),
);

const SEQUENCE: u8 = 0x30;
const HYPHENS: &[u8] = b"-----";

#[derive(Debug)]
pub struct Invalid;

pub fn certificates(mut input: &[u8]) -> Result<Vec<CertificateDer<'static>>, Invalid> {
    let filled = !input.is_empty();
    let chain = iter::from_fn(|| block(&mut input).transpose())
        .map(|data| data.and_then(parse))
        .collect::<Result<Vec<_>, _>>()?;
    if filled && chain.is_empty() { Err(Invalid) } else { Ok(chain) }
}

pub fn certificate(mut input: &[u8]) -> Result<CertificateDer<'static>, Invalid> {
    block(&mut input)?.ok_or(Invalid).and_then(parse)
}

fn parse(data: Vec<u8>) -> Result<CertificateDer<'static>, Invalid> {
    Certificate::from_der(&data).map_err(|_| Invalid)?;
    Ok(data.into())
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
    fn one_certificate_is_the_first_block() {
        let text = [CA, SERVER].concat();
        assert_eq!(certificate(&text).ok(), certificates(CA).expect("pem").into_iter().next());
        assert!(certificate(b"-----BEGIN CERTIFICATE-----").is_err());
    }
}

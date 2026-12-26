//! Test-only self-contained mTLS PKI and Ed25519 signing fixture.
//! No external `openssl` process or host key store is needed, so the same
//! OS-process qualification runs on Linux and macOS hosts (including hosts
//! whose only `openssl` command is LibreSSL). The generated certificates are
//! real ECDSA P-256 X.509 v3 chains verified by the production TLS stack.
#![allow(dead_code)]
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{EcdsaKeyPair, Ed25519KeyPair, KeyPair, ECDSA_P256_SHA256_ASN1_SIGNING},
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

const CA_CN: &str = "Pangrova Test Root";
const LEAF_CN: &str = "127.0.0.1";
const VALID_FROM: &str = "200101000000Z";
const VALID_UNTIL: &str = "491231235959Z";
const OID_COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03];
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const OID_PRIME256V1: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
const OID_ECDSA_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];
const OID_BASIC_CONSTRAINTS: &[u8] = &[0x55, 0x1d, 0x13];
const OID_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x0f];
const OID_EXT_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x25];
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11];
const OID_SERVER_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01];
const OID_CLIENT_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x02];

fn write_private(path: &Path, bytes: &[u8]) {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).unwrap().write_all(bytes).unwrap();
}

fn tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(content.len() + 6);
    out.push(tag);
    let len = content.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.extend([0x81, len as u8]);
    } else if len <= 0xffff {
        out.extend([0x82, (len >> 8) as u8, len as u8]);
    } else {
        out.extend([0x83, (len >> 16) as u8, (len >> 8) as u8, len as u8]);
    }
    out.extend_from_slice(content);
    out
}

fn seq(items: &[Vec<u8>]) -> Vec<u8> {
    let mut content = Vec::new();
    for item in items {
        content.extend_from_slice(item);
    }
    tlv(0x30, &content)
}

fn set(items: &[Vec<u8>]) -> Vec<u8> {
    let mut content = Vec::new();
    for item in items {
        content.extend_from_slice(item);
    }
    tlv(0x31, &content)
}

fn oid(bytes: &[u8]) -> Vec<u8> {
    tlv(0x06, bytes)
}

fn integer(bytes: &[u8]) -> Vec<u8> {
    let mut start = 0;
    while start + 1 < bytes.len() && bytes[start] == 0 {
        start += 1;
    }
    let value = &bytes[start..];
    let mut content = Vec::with_capacity(value.len() + 1);
    if value[0] & 0x80 != 0 {
        content.push(0);
    }
    content.extend_from_slice(value);
    tlv(0x02, &content)
}

fn boolean(value: bool) -> Vec<u8> {
    tlv(0x01, &[if value { 0xff } else { 0x00 }])
}

fn bit_string(data: &[u8], unused_bits: u8) -> Vec<u8> {
    let mut content = Vec::with_capacity(data.len() + 1);
    content.push(unused_bits);
    content.extend_from_slice(data);
    tlv(0x03, &content)
}

fn octet_string(data: &[u8]) -> Vec<u8> {
    tlv(0x04, data)
}

fn utf8_string(value: &str) -> Vec<u8> {
    tlv(0x0c, value.as_bytes())
}

fn utc_time(value: &str) -> Vec<u8> {
    tlv(0x17, value.as_bytes())
}

fn explicit(tag: u8, content: &[u8]) -> Vec<u8> {
    tlv(0xa0 | tag, content)
}

fn name(common_name: &str) -> Vec<u8> {
    seq(&[set(&[seq(&[oid(OID_COMMON_NAME), utf8_string(common_name)])])])
}

fn subject_public_key_info(uncompressed_point: &[u8]) -> Vec<u8> {
    let algorithm = seq(&[oid(OID_EC_PUBLIC_KEY), oid(OID_PRIME256V1)]);
    seq(&[algorithm, bit_string(uncompressed_point, 0)])
}

fn extension(oid_bytes: &[u8], critical: bool, der_value: Vec<u8>) -> Vec<u8> {
    let mut fields = vec![oid(oid_bytes)];
    if critical {
        fields.push(boolean(true));
    }
    fields.push(octet_string(&der_value));
    seq(&fields)
}

fn serial(points: &[&[u8]]) -> Vec<u8> {
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-TEST-X509-SERIAL-V1\0");
    for point in points {
        digest.update(point);
    }
    let hash = digest.finalize();
    let mut raw = hash[..16].to_vec();
    raw[0] &= 0x7f;
    if raw[0] == 0 {
        raw[0] = 1;
    }
    raw
}

fn certificate(
    subject_cn: &str,
    subject_point: &[u8],
    is_ca: bool,
    signer_cn: &str,
    signer: &EcdsaKeyPair,
) -> Vec<u8> {
    let algorithm = seq(&[oid(OID_ECDSA_SHA256)]);
    let serial = integer(&serial(&[subject_point, subject_cn.as_bytes()]));
    let issuer = name(signer_cn);
    let subject = name(subject_cn);
    let validity = seq(&[utc_time(VALID_FROM), utc_time(VALID_UNTIL)]);
    let spki = subject_public_key_info(subject_point);
    let mut extensions = Vec::new();
    if is_ca {
        extensions.push(extension(
            OID_BASIC_CONSTRAINTS,
            true,
            seq(&[boolean(true)]),
        ));
        // keyCertSign (bit 5) and cRLSign (bit 6), one unused trailing bit.
        extensions.push(extension(
            OID_KEY_USAGE,
            true,
            bit_string(&[0x06], 1),
        ));
    } else {
        extensions.push(extension(
            OID_BASIC_CONSTRAINTS,
            true,
            seq(&[]),
        ));
        // digitalSignature (bit 0), seven unused trailing bits.
        extensions.push(extension(
            OID_KEY_USAGE,
            true,
            bit_string(&[0x80], 7),
        ));
        extensions.push(extension(
            OID_EXT_KEY_USAGE,
            false,
            seq(&[oid(OID_SERVER_AUTH), oid(OID_CLIENT_AUTH)]),
        ));
        // GeneralName iPAddress ::= [7] IMPLICIT OCTET STRING, loopback IPv4.
        extensions.push(extension(
            OID_SUBJECT_ALT_NAME,
            false,
            seq(&[tlv(0x87, &[127, 0, 0, 1])]),
        ));
    }
    let tbs = seq(&[
        explicit(0, &integer(&[2])),
        serial,
        algorithm.clone(),
        issuer,
        validity,
        subject,
        spki,
        explicit(3, &seq(&extensions)),
    ]);
    let signature = signer.sign(&SystemRandom::new(), &tbs).unwrap();
    seq(&[
        tbs,
        algorithm,
        bit_string(signature.as_ref(), 0),
    ])
}

fn base64(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let a = chunk[0];
        let b = chunk.get(1).copied().unwrap_or(0);
        let c = chunk.get(2).copied().unwrap_or(0);
        out.push(TABLE[(a >> 2) as usize] as char);
        out.push(TABLE[(((a & 0x03) << 4) | (b >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b & 0x0f) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(c & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn pem(label: &str, der: &[u8]) -> Vec<u8> {
    let encoded = base64(der);
    let mut out = format!("-----BEGIN {label}-----\n").into_bytes();
    for line in encoded.as_bytes().chunks(64) {
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    out.extend_from_slice(format!("-----END {label}-----\n").as_bytes());
    out
}

fn load_ec_key(path: &Path) -> EcdsaKeyPair {
    let der = fs::read(path).unwrap();
    EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &der).unwrap()
}

fn ec_key_pkcs8() -> (EcdsaKeyPair, Vec<u8>) {
    let key = EcdsaKeyPair::generate(&ECDSA_P256_SHA256_ASN1_SIGNING).unwrap();
    let pkcs8 = key.to_pkcs8v1().unwrap().as_ref().to_vec();
    (key, pkcs8)
}

/// Issue one self-signed CA certificate and write `ca.pem` and private `ca.key`.
pub fn write_ca(dir: &Path) {
    let (key, pkcs8) = ec_key_pkcs8();
    let cert = certificate(CA_CN, key.public_key().as_ref(), true, CA_CN, &key);
    write_private(&dir.join("ca.key"), &pkcs8);
    write_private(&dir.join("ca.pem"), &pem("CERTIFICATE", &cert));
}

/// Issue a leaf certificate signed by the directory's CA. Returns the leaf
/// certificate DER SHA-256. Files are `{name}.pem` and private `{name}.key`.
pub fn issue_cert(dir: &Path, name: &str) -> [u8; 32] {
    let ca = load_ec_key(&dir.join("ca.key"));
    let (key, pkcs8) = ec_key_pkcs8();
    let cert = certificate(LEAF_CN, key.public_key().as_ref(), false, CA_CN, &ca);
    let leaf_sha: [u8; 32] = Sha256::digest(&cert).into();
    write_private(&dir.join(format!("{name}.key")), &pem("PRIVATE KEY", &pkcs8));
    write_private(&dir.join(format!("{name}.pem")), &pem("CERTIFICATE", &cert));
    leaf_sha
}

/// Generate the test operator Ed25519 key. Writes DER PKCS#8 `operator.key`
/// and raw public key `operator.pub`, returning the raw public key.
pub fn operator_key(dir: &Path) -> [u8; 32] {
    let public = signer_key(dir, "operator");
    write_private(&dir.join("operator.pub"), &public);
    public
}

/// Give each authority its own key, independent from the TLS identities.
pub fn signer_key(dir: &Path, name: &str) -> [u8; 32] {
    let pkcs8 = Ed25519KeyPair::generate_pkcs8v1(&SystemRandom::new())
        .unwrap()
        .as_ref()
        .to_vec();
    let pair = Ed25519KeyPair::from_pkcs8(&pkcs8).unwrap();
    let public: [u8; 32] = pair.public_key().as_ref().try_into().unwrap();
    write_private(&dir.join(format!("{name}.key")), &pkcs8);
    public
}

/// Sign bytes with the directory's operator Ed25519 key.
pub fn sign_operator(dir: &Path, body: &[u8]) -> Vec<u8> {
    sign_ed25519(dir, "operator", body).to_vec()
}

pub fn sign_ed25519(dir: &Path, name: &str, body: &[u8]) -> [u8; 64] {
    let pkcs8 = fs::read(dir.join(format!("{name}.key"))).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(&pkcs8).unwrap();
    pair.sign(body).as_ref().try_into().unwrap()
}

/// Write `manifest.body`, `manifest.sig` and the signed `manifest.signed`
/// body for the real signed bootstrap input. Returns the signed path.
pub fn sign_manifest(dir: &Path, body: &[u8]) -> PathBuf {
    let signature = sign_operator(dir, body);
    assert_eq!(signature.len(), 64);
    write_private(&dir.join("manifest.body"), body);
    write_private(&dir.join("manifest.sig"), &signature);
    let mut signed = body.to_vec();
    signed.extend_from_slice(&signature);
    let path = dir.join("manifest.signed");
    write_private(&path, &signed);
    path
}

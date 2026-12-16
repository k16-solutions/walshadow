use anyhow::{Result, ensure};
use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der, PublicKeyX509Der};
use aws_lc_rs::rsa::{KeyPair, KeySize, PublicKey};
use aws_lc_rs::signature::KeyPair as _;
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

pub fn fingerprint(der: &[u8]) -> String {
    format!("SHA256:{}", STANDARD.encode(Sha256::digest(der)))
}

pub fn public_fingerprint(public: &str) -> Result<String> {
    Ok(fingerprint(&STANDARD.decode(public)?))
}

pub fn key_pair() -> Result<(String, String)> {
    let pair = KeyPair::generate(KeySize::Rsa2048)?;
    let public = AsDer::<PublicKeyX509Der>::as_der(pair.public_key())?;
    let der = AsDer::<Pkcs8V1Der>::as_der(&pair)?;
    let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
    for bytes in der.as_ref().chunks(48) {
        STANDARD.encode_string(bytes, &mut pem);
        pem.push('\n');
    }
    pem.push_str("-----END PRIVATE KEY-----\n");
    Ok((STANDARD.encode(public.as_ref()), pem))
}

pub fn validate_public_key(value: &str) -> Result<String> {
    let der = STANDARD.decode(value)?;
    let key = PublicKey::from_der(&der)?;
    let encoded = AsDer::<PublicKeyX509Der>::as_der(&key)?;
    ensure!(
        key.modulus_len() >= 256 && STANDARD.encode(encoded.as_ref()) == value,
        "invalid RSA public key"
    );
    Ok(fingerprint(&der))
}

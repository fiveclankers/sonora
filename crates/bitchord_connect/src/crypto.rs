//! Cryptography for BitChord Connect, byte-for-byte compatible with
//! `ConnectCrypto.kt` in BitChord Android and `desktop/src/connect/crypto.ts`.

use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{Aead, KeyInit},
};
use anyhow::{Context, Result, bail};
use hkdf::Hkdf;
use hmac::{Hmac, KeyInit as HmacKeyInit, Mac};
use p256::{PublicKey, SecretKey, ecdh::diffie_hellman, elliptic_curve::sec1::ToSec1Point};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

const PAIR_CONTEXT: &[u8] = b"bitchord-connect/v1 pair";
const KEY_INFO: &[u8] = b"bitchord-connect/v1 key";
const SESSION_INFO: &[u8] = b"bitchord-connect/v1 session";

/// Number of random bytes in each hello's nonce.
pub const NONCE_BYTES: usize = 16;

/// AES-256-GCM authentication tag size in bytes.
const TAG_BYTES: usize = 16;

/// Counter prefix size in bytes.
const COUNTER_BYTES: usize = 8;

/// An ephemeral P-256 keypair used for pairing.
pub struct KeyPair {
    secret: SecretKey,
    public: PublicKey,
}

impl KeyPair {
    /// Returns the public key half of this keypair.
    pub fn public_key(&self) -> &PublicKey {
        &self.public
    }

    /// Encodes the public key as a 65-byte uncompressed X9.62 point.
    pub fn encode_public(&self) -> [u8; 65] {
        encode_public(&self.public)
    }
}

/// Generates `NONCE_BYTES` cryptographically secure random bytes.
pub fn nonce() -> [u8; NONCE_BYTES] {
    let mut out = [0u8; NONCE_BYTES];
    getrandom::fill(&mut out).expect("system CSPRNG unavailable");
    out
}

/// Generates a 12-byte random device id encoded as 24 lowercase hex characters.
pub fn random_id() -> String {
    let mut bytes = [0u8; 12];
    getrandom::fill(&mut bytes).expect("system CSPRNG unavailable");
    to_hex(&bytes)
}

/// Generates a 16-byte random QR knock token encoded as 32 lowercase hex characters.
pub fn random_token() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("system CSPRNG unavailable");
    to_hex(&bytes)
}

/// Compares two byte slices in constant time.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

// ---- P-256 ----------------------------------------------------------------

/// Generates a fresh ephemeral NIST P-256 keypair.
pub fn generate_keypair() -> KeyPair {
    loop {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).expect("system CSPRNG unavailable");
        if let Ok(secret) = SecretKey::from_slice(&bytes) {
            let public = secret.public_key();
            return KeyPair { secret, public };
        }
    }
}

/// Encodes a P-256 public key in X9.62 uncompressed format: `0x04 || X(32) || Y(32)`.
pub fn encode_public(key: &PublicKey) -> [u8; 65] {
    let point = key.to_sec1_point(false);
    let bytes = point.as_bytes();
    debug_assert_eq!(bytes.len(), 65);
    let mut out = [0u8; 65];
    out.copy_from_slice(bytes);
    out
}

/// Decodes a 65-byte uncompressed X9.62 P-256 public key point.
pub fn decode_public(raw: &[u8]) -> Result<PublicKey> {
    if raw.len() != 65 || raw[0] != 0x04 {
        bail!("not an uncompressed P-256 point");
    }
    PublicKey::from_sec1_bytes(raw).map_err(|_| anyhow::anyhow!("invalid P-256 public key"))
}

/// Computes the 32-byte big-endian X coordinate shared secret via ECDH.
pub fn agree(own: &KeyPair, peer: &PublicKey) -> [u8; 32] {
    let shared = diffie_hellman(own.secret.to_nonzero_scalar(), peer.as_affine());
    let raw = shared.raw_secret_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(raw.as_slice());
    out
}

// ---- Pairing --------------------------------------------------------------

/// Computes the SHA-256 transcript over both devices' identities, nonces, and public keys
/// in the dialler's order.
pub fn transcript(
    client_id: &str,
    server_id: &str,
    client_nonce: &[u8],
    server_nonce: &[u8],
    client_pub: &[u8],
    server_pub: &[u8],
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(PAIR_CONTEXT);
    hasher.update([0u8]);
    hasher.update(client_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(server_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(client_nonce);
    hasher.update(server_nonce);
    hasher.update(client_pub);
    hasher.update(server_pub);
    hasher.finalize().into()
}

/// Derives the zero-padded 6-digit pairing verification code shown on both screens.
pub fn pairing_code(shared: &[u8], transcript: &[u8]) -> String {
    let mac = hmac_sha256(shared, transcript);
    let n = u32::from_be_bytes([mac[0], mac[1], mac[2], mac[3]]) & 0x7fff_ffff;
    format!("{:06}", n % 1_000_000)
}

/// Derives the long-lived 32-byte pairing key from the ECDH secret and transcript.
pub fn pairing_key(shared: &[u8], transcript: &[u8]) -> [u8; 32] {
    let okm = hkdf_sha256(shared, transcript, KEY_INFO, 32).expect("32 <= 255 * 32");
    let mut key = [0u8; 32];
    key.copy_from_slice(&okm);
    key
}

// ---- Sessions -------------------------------------------------------------

/// Derives `(c2s, s2c)` 32-byte AES-256-GCM session keys from the pairing key and both nonces.
pub fn session_keys(
    pairing_key: &[u8],
    client_nonce: &[u8],
    server_nonce: &[u8],
) -> ([u8; 32], [u8; 32]) {
    let mut salt = Vec::with_capacity(client_nonce.len() + server_nonce.len());
    salt.extend_from_slice(client_nonce);
    salt.extend_from_slice(server_nonce);
    let okm = hkdf_sha256(pairing_key, &salt, SESSION_INFO, 64).expect("64 <= 255 * 32");
    let mut c2s = [0u8; 32];
    let mut s2c = [0u8; 32];
    c2s.copy_from_slice(&okm[..32]);
    s2c.copy_from_slice(&okm[32..64]);
    (c2s, s2c)
}

/// Bidirectional encrypted framing with strictly monotonic replay-protected counters.
pub struct Channel {
    send_cipher: Aes256Gcm,
    recv_cipher: Aes256Gcm,
    sent: u64,
    received: u64,
}

impl Channel {
    /// Creates a new channel with distinct send and receive 32-byte AES-256-GCM keys.
    pub fn new(send_key: &[u8; 32], receive_key: &[u8; 32]) -> Self {
        let send_cipher = Aes256Gcm::new(send_key.into());
        let recv_cipher = Aes256Gcm::new(receive_key.into());
        Self {
            send_cipher,
            recv_cipher,
            sent: 0,
            received: 0,
        }
    }

    /// Seals `plaintext` into `[counter_be8][ciphertext][tag16]`.
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let counter = self
            .sent
            .checked_add(1)
            .filter(|&c| c <= i64::MAX as u64)
            .context("frame counter exhausted")?;
        let nonce_bytes = iv(counter);
        let nonce = Nonce::from(nonce_bytes);
        let sealed = self
            .send_cipher
            .encrypt(&nonce, plaintext)
            .map_err(|_| anyhow::anyhow!("AES-256-GCM encryption failed"))?;
        self.sent = counter;
        let mut frame = Vec::with_capacity(COUNTER_BYTES + sealed.len());
        frame.extend_from_slice(&counter.to_be_bytes());
        frame.extend_from_slice(&sealed);
        Ok(frame)
    }

    /// Opens a sealed frame, returning `Ok(None)` for forged, truncated, corrupted, or replayed frames.
    pub fn open(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>> {
        if frame.len() < COUNTER_BYTES + TAG_BYTES {
            return Ok(None);
        }
        let mut counter_bytes = [0u8; COUNTER_BYTES];
        counter_bytes.copy_from_slice(&frame[..COUNTER_BYTES]);
        let counter = u64::from_be_bytes(counter_bytes);
        if counter == 0 || counter > i64::MAX as u64 || counter <= self.received {
            return Ok(None);
        }
        let nonce_bytes = iv(counter);
        let nonce = Nonce::from(nonce_bytes);
        let Ok(plain) = self.recv_cipher.decrypt(&nonce, &frame[COUNTER_BYTES..]) else {
            return Ok(None);
        };
        self.received = counter;
        Ok(Some(plain))
    }
}

fn iv(counter: u64) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[4..12].copy_from_slice(&counter.to_be_bytes());
    out
}

// ---- Primitives -----------------------------------------------------------

/// Computes HMAC-SHA256.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac =
        <Hmac<Sha256> as HmacKeyInit>::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

/// Computes RFC 5869 HKDF-SHA256. An empty salt is treated as 32 zero bytes.
pub fn hkdf_sha256(ikm: &[u8], salt: &[u8], info: &[u8], length: usize) -> Result<Vec<u8>> {
    let salt_opt = if salt.is_empty() { None } else { Some(salt) };
    let hk = Hkdf::<Sha256>::new(salt_opt, ikm);
    let mut okm = vec![0u8; length];
    hk.expand(info, &mut okm)
        .map_err(|_| anyhow::anyhow!("HKDF output length {length} exceeds maximum"))?;
    Ok(okm)
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        assert_eq!(s.len() % 2, 0);
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn client_nonce() -> Vec<u8> {
        hex("000102030405060708090a0b0c0d0e0f")
    }

    fn server_nonce() -> Vec<u8> {
        hex("101112131415161718191a1b1c1d1e1f")
    }

    #[test]
    fn matches_the_desktop_vector() {
        let client_priv = hex(&"11".repeat(32));
        let client_pub = hex(
            "040217e617f0b6443928278f96999e69a23a4f2c152bdf6d6cdf66e5b80282d4ed\
             194a7debcb97712d2dda3ca85aa8765a56f45fc758599652f2897c65306e5794",
        );
        let server_pub = hex(
            "04d65a93977caa3d1b081852ff57a79e465f1660577304baead505dd3a48589cf3\
             50185e895372df6221ea3a137557e473fddb6755f05bd507c3c533fce9c91285",
        );
        let client_nonce = client_nonce();
        let server_nonce = server_nonce();

        let client_public = decode_public(&client_pub).unwrap();
        assert_eq!(
            encode_public(&client_public).as_slice(),
            client_pub.as_slice()
        );

        let client_secret = SecretKey::from_slice(&client_priv).unwrap();
        let pair = KeyPair {
            secret: client_secret,
            public: client_public,
        };
        let server_public = decode_public(&server_pub).unwrap();
        let shared = agree(&pair, &server_public);
        assert_eq!(
            shared.as_slice(),
            hex("ccfc261f58193c98ca4ad4a53bbac6f0ee29bc4d48438090446908622ca79af6").as_slice()
        );

        let tx = transcript(
            "pc-1",
            "phone-1",
            &client_nonce,
            &server_nonce,
            &client_pub,
            &server_pub,
        );
        assert_eq!(
            tx.as_slice(),
            hex("917f3df64a233368e3e6fd15c9a0299a88097a7e5f5c85373af37c212eb2cecd").as_slice()
        );
        assert_eq!(pairing_code(&shared, &tx), "015679");

        let key = pairing_key(&shared, &tx);
        assert_eq!(
            key.as_slice(),
            hex("4395c41fe2edb50476682d294cc441beb83c3721cb756b86afe3a516db84d6bb").as_slice()
        );

        let (c2s, s2c) = session_keys(&key, &client_nonce, &server_nonce);
        assert_eq!(
            c2s.as_slice(),
            hex("5a1cc364da8fec0cff7e5e1e14bab99412c950ea5b07f52ebad3144feed8c4cd").as_slice()
        );
        assert_eq!(
            s2c.as_slice(),
            hex("5e0773202f352971f0ee9669dadf26d312e69dcb487e563f048af3bf45471565").as_slice()
        );

        // The desktop's first sealed frame, opened by the phone's side of the channel.
        let frame =
            hex("0000000000000001127adc3851297a36a8a24bdb9988b8f379cba30a0503bff86b86cd81b0");
        let mut phone = Channel::new(&s2c, &c2s);
        assert_eq!(
            String::from_utf8(phone.open(&frame).unwrap().unwrap()).unwrap(),
            "{\"t\":\"ready\"}"
        );
        // And never twice.
        assert!(phone.open(&frame).unwrap().is_none());

        let mut desktop = Channel::new(&c2s, &s2c);
        assert_eq!(desktop.seal(br#"{"t":"ready"}"#).unwrap(), frame);
    }

    #[test]
    fn forged_frames_are_refused() {
        let key = [7u8; 32];
        let (c2s, s2c) = session_keys(&key, &client_nonce(), &server_nonce());
        let mut sealed = Channel::new(&c2s, &s2c).seal(b"hello").unwrap();
        let last = sealed.len() - 1;
        sealed[last] = sealed[last].wrapping_add(1);
        assert!(Channel::new(&s2c, &c2s).open(&sealed).unwrap().is_none());
    }

    #[test]
    fn replay_and_truncation_are_refused() {
        let key = [9u8; 32];
        let (c2s, s2c) = session_keys(&key, &client_nonce(), &server_nonce());
        let mut tx = Channel::new(&c2s, &s2c);
        let mut rx = Channel::new(&s2c, &c2s);

        let f1 = tx.seal(b"one").unwrap();
        let f2 = tx.seal(b"two").unwrap();
        let mut bad_f2 = f2.clone();
        bad_f2[10] ^= 0xff;

        assert!(rx.open(&[]).unwrap().is_none());
        assert!(rx.open(&f1[..10]).unwrap().is_none());
        assert!(rx.open(&bad_f2).unwrap().is_none());
        // Failed decrypt must not advance replay counter.
        assert_eq!(rx.open(&f1).unwrap().as_deref(), Some(b"one".as_slice()));
        assert!(rx.open(&f1).unwrap().is_none());
        assert_eq!(rx.open(&f2).unwrap().as_deref(), Some(b"two".as_slice()));
        assert!(rx.open(&f1).unwrap().is_none());
    }
}

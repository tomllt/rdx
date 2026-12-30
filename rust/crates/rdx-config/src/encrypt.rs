//! Password encryption and decryption faithfully porting
//! `com.wgzhao.addax.core.util.EncryptUtil`.
//!
//! Uses `PBKDF2WithHmacSHA512` (40,000 iterations, 128-bit AES key) with
//! `AES/GCM/NoPadding`, a 128-bit authentication tag, and the fixed 12-byte nonce
//! `SECRET_KEY[0..12]` (`b"F3M0PxSWod6c"`), matching Addax byte-for-byte.

use std::sync::OnceLock;

use aes_gcm::{
    Aes128Gcm, Key, Nonce,
    aead::{Aead, KeyInit},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use pbkdf2::pbkdf2_hmac;
use sha2::Sha512;

use crate::constants::ENC_PASSWORD_PREFIX;
use crate::error::{ConfigError, Result};

const SECRET_KEY: &str = "F3M0PxSWod6cyCejYUkpccU9gMsWwgrM";
const SALT: &[u8] = b"G2PuhRinJqKKFcBUT4eMaK3FKMx9iGmx";
const PBKDF2_ITERATIONS: u32 = 40_000;
const GCM_NONCE: [u8; 12] = *b"F3M0PxSWod6c";

fn derived_key() -> &'static [u8; 16] {
    static KEY: OnceLock<[u8; 16]> = OnceLock::new();
    KEY.get_or_init(|| {
        let mut key = [0u8; 16];
        pbkdf2_hmac::<Sha512>(SECRET_KEY.as_bytes(), SALT, PBKDF2_ITERATIONS, &mut key);
        key
    })
}

/// Namespace struct mirroring Java `EncryptUtil`.
pub struct EncryptUtil;

impl EncryptUtil {
    /// Encrypts `password` using Addax's deterministic AES-128-GCM scheme and returns
    /// standard Base64 (`ciphertext || 16-byte tag`).
    pub fn encrypt(password: &str) -> Result<String> {
        let key = Key::<Aes128Gcm>::from(*derived_key());
        let cipher = Aes128Gcm::new(&key);
        let nonce = Nonce::from(GCM_NONCE);

        let ciphertext = cipher
            .encrypt(&nonce, password.as_bytes())
            .map_err(|e| ConfigError::runtime(format!("Failed to encrypt password: {e}")))?;
        Ok(STANDARD.encode(ciphertext))
    }

    /// Decrypts a Base64-encoded ciphertext produced by Addax's `EncryptUtil.encrypt`.
    pub fn decrypt(encrypted: &str) -> Result<String> {
        let raw = STANDARD
            .decode(encrypted)
            .map_err(|e| ConfigError::illegal_value(format!("Invalid Base64 ciphertext: {e}")))?;

        let key = Key::<Aes128Gcm>::from(*derived_key());
        let cipher = Aes128Gcm::new(&key);
        let nonce = Nonce::from(GCM_NONCE);

        let plaintext = cipher
            .decrypt(&nonce, raw.as_slice())
            .map_err(|e| ConfigError::runtime(format!("Failed to decrypt password: {e}")))?;
        String::from_utf8(plaintext)
            .map_err(|e| ConfigError::encoding_error(format!("Decrypted bytes are not UTF-8: {e}")))
    }

    /// Encrypts `password` and wraps it in Addax's `${enc:<base64>}` literal syntax.
    pub fn wrap_encrypted(password: &str) -> Result<String> {
        let enc = Self::encrypt(password)?;
        Ok(format!("{ENC_PASSWORD_PREFIX}{enc}}}"))
    }

    /// If `value` is wrapped as `${enc:<base64>}`, decrypts and returns the plaintext;
    /// otherwise returns `value` unchanged.
    pub fn decrypt_if_wrapped(value: &str) -> Result<String> {
        if let Some(inner) = value
            .strip_prefix(ENC_PASSWORD_PREFIX)
            .and_then(|s| s.strip_suffix('}'))
        {
            Self::decrypt(inner)
        } else {
            Ok(value.to_string())
        }
    }
}

impl ConfigError {
    fn encoding_error(message: impl Into<String>) -> Self {
        Self::new(crate::error::ErrorCode::EncodingError, message)
    }
}

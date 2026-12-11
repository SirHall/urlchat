//! Sender tags: a keyed hash of a secret the sender passes with a post.
//!
//! The tag is HMAC-SHA256(server key, secret), first 80 bits, in base32. The
//! same secret always gives the same tag (while the key stays the same), and
//! without the server key nobody can test guesses of a secret against a tag
//! offline. The secret itself is never stored, logged or echoed.

use hmac::{Hmac, Mac};
use sha2::Sha256;

/// Readable base32: no 0, 1, l or o (the same alphabet as `/new`).
const ALPHABET: &[u8; 32] = b"abcdefghijkmnpqrstuvwxyz23456789";
/// Characters in a tag (5 bits each).
pub const TAG_LEN: usize = 16;
pub const MIN_SECRET: usize = 16;
pub const MAX_SECRET: usize = 256;

/// The 32-byte server key. `Debug` hides it, so printing a `Config` is safe.
#[derive(Clone, PartialEq, Eq)]
pub struct IdKey([u8; 32]);

impl std::fmt::Debug for IdKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IdKey(..)")
    }
}

impl IdKey {
    /// 64 hex digits.
    pub fn from_hex(s: &str) -> Option<IdKey> {
        let s = s.trim().as_bytes();
        if s.len() != 64 {
            return None;
        }
        let mut k = [0u8; 32];
        for (out, pair) in k.iter_mut().zip(s.as_chunks::<2>().0) {
            let hex = std::str::from_utf8(pair).ok()?;
            *out = u8::from_str_radix(hex, 16).ok()?;
        }
        Some(IdKey(k))
    }

    /// A fresh random key; tags made with it change on every restart.
    pub fn random() -> IdKey {
        let mut k = [0u8; 32];
        if getrandom::fill(&mut k).is_err() {
            // No system randomness: the standard library's per-process
            // random hasher seeds stand in.
            use std::hash::BuildHasher;
            let h = std::collections::hash_map::RandomState::new();
            for (i, chunk) in k.as_chunks_mut::<8>().0.iter_mut().enumerate() {
                *chunk = h.hash_one(i).to_le_bytes();
            }
        }
        IdKey(k)
    }

    pub fn tag(&self, secret: &str) -> String {
        let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(&self.0) else {
            // HMAC takes keys of any length; this cannot happen.
            return String::new();
        };
        mac.update(secret.as_bytes());
        let digest = mac.finalize().into_bytes();
        let mut bits: u128 = 0;
        for b in digest.iter().take(TAG_LEN * 5 / 8) {
            bits = bits << 8 | u128::from(*b);
        }
        (0..TAG_LEN)
            .rev()
            .map(|i| {
                let v = (bits >> (i * 5)) & 31;
                char::from(ALPHABET.get(v as usize).copied().unwrap_or(b'a'))
            })
            .collect()
    }
}

/// Why a secret is refused. The message never contains the secret.
pub fn check_secret(s: &str) -> Result<(), String> {
    if s.len() < MIN_SECRET || s.len() > MAX_SECRET {
        return Err(format!(
            "secret must be {MIN_SECRET} to {MAX_SECRET} bytes, use a long random string"
        ));
    }
    if s.chars().any(char::is_control) {
        return Err("secret has control characters".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_keys() {
        let hex = "00112233445566778899aabbccddeeff00112233445566778899AABBCCDDEEFF";
        let k = IdKey::from_hex(hex).unwrap();
        assert_eq!(k.0[1], 0x11);
        assert_eq!(k.0[31], 0xff);
        assert!(IdKey::from_hex(&hex[2..]).is_none());
        assert!(IdKey::from_hex(&hex.replace('0', "g")).is_none());
        assert!(IdKey::from_hex(&"é".repeat(32)).is_none());
        assert_eq!(format!("{k:?}"), "IdKey(..)");
    }

    #[test]
    fn tags_are_stable_distinct_and_keyed() {
        let k = IdKey([7; 32]);
        let t = k.tag("correct horse battery staple");
        assert_eq!(t.len(), TAG_LEN);
        assert!(t.bytes().all(|b| ALPHABET.contains(&b)));
        assert_eq!(t, k.tag("correct horse battery staple"));
        assert_ne!(t, k.tag("correct horse battery stapleX"));
        assert_ne!(t, IdKey([8; 32]).tag("correct horse battery staple"));
        // Known answer, so a change of algorithm or encoding is noticed.
        assert_eq!(IdKey([0; 32]).tag("aaaaaaaaaaaaaaaa"), KNOWN);
    }

    /// From Python: `hmac.new(bytes(32), b"a" * 16, sha256)`, same encoding.
    const KNOWN: &str = "jkfnqs6aigywxh7q";

    #[test]
    fn secrets_checked_without_echo() {
        let short = "hunter2";
        let e = check_secret(short).unwrap_err();
        assert!(!e.contains(short));
        assert!(check_secret(&"x".repeat(MAX_SECRET + 1)).is_err());
        assert!(check_secret("0123456789abcdef\u{7}").is_err());
        assert!(check_secret("a long random string, 32+ chars").is_ok());
    }
}

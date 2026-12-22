//! Keyed signatures for everything this service hands out and later has to
//! recognize. No instance remembers what it signed, so any of them can check it.

use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::STANDARD, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::{Serialize, de::DeserializeOwned};
use sha2::Sha256;

#[derive(Clone)]
struct Key {
    id: u8,
    secret: Vec<u8>,
}

/// The first key signs, all of them verify, so keys rotate without logging
/// anyone out: put the new one in front and drop the old one a day later.
#[derive(Clone)]
pub struct Keys(Vec<Key>);

impl Keys {
    /// Reads `id:base64,id:base64`.
    pub fn parse(text: &str) -> Result<Self> {
        let mut keys: Vec<Key> = Vec::new();
        for part in text.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (id, secret) = part.split_once(':').context("a key is written id:base64")?;
            let id = id.parse().context("a key id is a number from 0 to 255")?;
            let secret = STANDARD.decode(secret).context("a key is base64")?;
            if secret.len() < 32 {
                bail!("key {id} is shorter than 32 bytes");
            }
            if keys.iter().any(|k| k.id == id) {
                bail!("key id {id} is used twice");
            }
            keys.push(Key { id, secret });
        }
        if keys.is_empty() {
            bail!("no key given");
        }
        Ok(Self(keys))
    }

    pub fn generate(id: u8) -> String {
        format!("{id}:{}", STANDARD.encode(rand::random::<[u8; 32]>()))
    }

    pub fn current_id(&self) -> u8 {
        self.0[0].id
    }

    fn mac(key: &Key, parts: &[&[u8]]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&key.secret).expect("any length works");
        for part in parts {
            mac.update(part);
        }
        mac
    }

    /// Signs raw bytes with the current key.
    pub fn sign(&self, message: &[u8]) -> [u8; 32] {
        Self::mac(&self.0[0], &[message]).finalize().into_bytes().into()
    }

    /// Turns a value into text only this service can have written. `purpose`
    /// keeps one kind of text from passing as another.
    pub fn seal<T: Serialize>(&self, purpose: &str, value: &T) -> String {
        let key = &self.0[0];
        let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(value).expect("plain data"));
        let mac = Self::mac(key, &[purpose.as_bytes(), &[0, key.id], body.as_bytes()]);
        let mac = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        format!("{}.{body}.{mac}", key.id)
    }

    pub fn open<T: DeserializeOwned>(&self, purpose: &str, text: &str) -> Option<T> {
        let mut parts = text.splitn(3, '.');
        let id: u8 = parts.next()?.parse().ok()?;
        let body = parts.next()?;
        let given = URL_SAFE_NO_PAD.decode(parts.next()?).ok()?;
        let key = self.0.iter().find(|k| k.id == id)?;
        Self::mac(key, &[purpose.as_bytes(), &[0, key.id], body.as_bytes()])
            .verify_slice(&given)
            .ok()?;
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(body).ok()?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_text_opens_only_unchanged_and_for_its_purpose() {
        let keys = Keys::parse(&Keys::generate(1)).unwrap();
        let text = keys.seal("login", &"alice");
        assert_eq!(keys.open::<String>("login", &text).as_deref(), Some("alice"));
        assert_eq!(keys.open::<String>("challenge", &text), None);
        let forged = text.replacen(&text[4..5], if &text[4..5] == "A" { "B" } else { "A" }, 1);
        assert_eq!(keys.open::<String>("login", &forged), None);
        assert_eq!(keys.open::<String>("login", ""), None);
    }

    #[test]
    fn an_old_key_still_opens_after_a_rotation() {
        let (old, new) = (Keys::generate(1), Keys::generate(2));
        let text = Keys::parse(&old).unwrap().seal("login", &7);
        assert_eq!(Keys::parse(&format!("{new},{old}")).unwrap().open("login", &text), Some(7));
        assert_eq!(Keys::parse(&new).unwrap().open::<i32>("login", &text), None);
    }

    #[test]
    fn weak_or_repeated_keys_are_refused() {
        assert!(Keys::parse("").is_err());
        assert!(Keys::parse("1:c2hvcnQ=").is_err());
        let key = Keys::generate(1);
        assert!(Keys::parse(&format!("{key},{key}")).is_err());
    }
}

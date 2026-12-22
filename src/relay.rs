//! Relays: which ones are alive, and the tokens that let two peers use one.
//!
//! A relay never talks to the service about a pairing. It checks the token a
//! peer binds with, so any instance can hand out any relay.

use crate::{keys::Keys, protocol::RelayTicket};
use anyhow::Context;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

pub const TOKEN_VERSION: u8 = 1;
pub const TOKEN_SIZE: usize = 51;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Relay {
    pub id: String,
    /// Where peers reach it over UDP. It answers address probes there too.
    pub address: SocketAddr,
    #[serde(default)]
    pub region: String,
    /// Pairs it is carrying, as it last reported.
    #[serde(default)]
    pub load: u32,
}

/// A relay out of the configuration, always taken to be there.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixedRelay {
    pub id: String,
    /// Host and port. Names are looked up again every minute.
    pub address: String,
    #[serde(default)]
    pub region: String,
}

impl FixedRelay {
    /// `id@host:port`
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let parts = text.trim().split_once('@').filter(|(id, _)| !id.is_empty());
        let (id, address) = parts.context("a relay is written id@host:port")?;
        let port = address.rsplit_once(':').and_then(|(_, port)| port.parse::<u16>().ok());
        anyhow::ensure!(port.is_some_and(|p| p != 0), "{address} has no port");
        Ok(Self { id: id.into(), address: address.into(), region: String::new() })
    }

    pub fn at(&self, address: SocketAddr) -> Relay {
        Relay { id: self.id.clone(), address, region: self.region.clone(), load: 0 }
    }

    /// IPv4 if there is one, since znet connects peers over nothing else yet.
    pub async fn resolve(&self) -> Option<Relay> {
        let found: Vec<_> = tokio::net::lookup_host(&self.address).await.ok()?.collect();
        found.iter().find(|a| a.is_ipv4()).or(found.first()).map(|a| self.at(*a))
    }
}

/// What a token says. All numbers are big endian on the wire:
/// version 1, key id 1, pairing 16, relay 8, expiry 4, limit 4, side 1, and the
/// first 16 bytes of the HMAC-SHA256 over everything before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Token {
    pub pairing: [u8; 16],
    /// First 8 bytes of the SHA-256 of the relay's id.
    pub relay: [u8; 8],
    /// Unix seconds after which nobody may bind with it anymore.
    pub expires: u32,
    /// Kilobits per second for the pairing, zero for no limit.
    pub limit: u32,
    /// Zero or one. Each side holds its own token, so a third party that got
    /// hold of one can only take the place it belongs to.
    pub side: u8,
}

pub fn relay_tag(id: &str) -> [u8; 8] {
    Sha256::digest(id.as_bytes())[..8].try_into().expect("eight bytes")
}

impl Token {
    pub fn encode(&self, keys: &Keys) -> [u8; TOKEN_SIZE] {
        let mut out = [0; TOKEN_SIZE];
        out[0] = TOKEN_VERSION;
        out[1] = keys.current_id();
        out[2..18].copy_from_slice(&self.pairing);
        out[18..26].copy_from_slice(&self.relay);
        out[26..30].copy_from_slice(&self.expires.to_be_bytes());
        out[30..34].copy_from_slice(&self.limit.to_be_bytes());
        out[34] = self.side;
        let mac = keys.sign(&out[..35]);
        out[35..].copy_from_slice(&mac[..16]);
        out
    }
}

/// One ticket per side for the same pairing.
pub fn tickets(keys: &Keys, relay: &Relay, limit: u32, expires: u32) -> [RelayTicket; 2] {
    let pairing = rand::random();
    [0, 1].map(|side| {
        let token = Token { pairing, relay: relay_tag(&relay.id), expires, limit, side };
        RelayTicket { address: relay.address, token: URL_SAFE_NO_PAD.encode(token.encode(keys)) }
    })
}

/// The least loaded relay in the region, or anywhere if it has none.
pub fn choose<'a>(relays: &'a [Relay], region: &str) -> Option<&'a Relay> {
    relays.iter().min_by_key(|r| (r.region != region, r.load))
}

/// Two on different addresses let a peer tell what kind of NAT it is behind.
pub fn reflectors(relays: &[Relay], region: &str) -> Vec<SocketAddr> {
    let mut sorted: Vec<&Relay> = relays.iter().collect();
    sorted.sort_by_key(|r| (r.region != region, r.load));
    let mut found: Vec<SocketAddr> = Vec::new();
    for relay in sorted {
        if found.len() < 2 && found.iter().all(|a| a.ip() != relay.address.ip()) {
            found.push(relay.address);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relay(id: &str, ip: u8, region: &str, load: u32) -> Relay {
        let address = SocketAddr::from(([10, 0, 0, ip], 5002));
        Relay { id: id.into(), address, region: region.into(), load }
    }

    /// The relay checks these same bytes in another language. If this test has
    /// to change, so does `TOKEN_VERSION`.
    #[test]
    fn token_bytes_are_fixed() {
        let secret = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
        let keys = Keys::parse(&format!("3:{secret}")).unwrap();
        let token = Token {
            pairing: *b"0123456789abcdef",
            relay: relay_tag("eu-1"),
            expires: 1_800_000_000,
            limit: 128,
            side: 1,
        };
        let hex: String = token.encode(&keys).iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, include_str!("../tests/relay_token.hex").trim());
    }

    #[tokio::test]
    async fn fixed_relays_are_parsed_and_looked_up() {
        for broken in ["", "main", "main@", "@host:1", "main@host", "main@host:0", "main@host:x"] {
            assert!(FixedRelay::parse(broken).is_err(), "{broken}");
        }
        let relay = FixedRelay::parse(" main@localhost:5002").unwrap().resolve().await.unwrap();
        assert_eq!((relay.id.as_str(), relay.address), ("main", "127.0.0.1:5002".parse().unwrap()));
        assert!(FixedRelay::parse("a@nowhere.invalid:1").unwrap().resolve().await.is_none());
    }

    #[test]
    fn the_nearest_least_loaded_relay_wins() {
        let relays = [relay("a", 1, "us", 0), relay("b", 2, "eu", 9), relay("c", 3, "eu", 4)];
        assert_eq!(choose(&relays, "eu").unwrap().id, "c");
        assert_eq!(choose(&relays, "asia").unwrap().id, "a");
        assert!(choose(&[], "eu").is_none());
    }

    #[test]
    fn reflectors_sit_on_different_addresses() {
        let relays = [relay("a", 1, "eu", 0), relay("b", 1, "eu", 1), relay("c", 3, "us", 0)];
        let found = reflectors(&relays, "eu");
        assert_eq!(found, [relays[0].address, relays[2].address]);
    }
}

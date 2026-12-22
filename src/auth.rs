//! Logging in. A provider proves who somebody is, everything after that only
//! sees a player id.

use crate::{app::App, games::Game, protocol::Code};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;

const CHALLENGE_S: u64 = 60;

/// What a device signs in front of the challenge, so the signature is worthless
/// anywhere else.
pub const SIGN_PREFIX: &str = "zmustr login\n";

#[derive(Serialize, Deserialize)]
struct Challenge {
    game: String,
    nonce: String,
    expires: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Session {
    pub game: String,
    pub player: String,
    pub expires: u64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case")]
pub enum Proof {
    Device {
        challenge: String,
        /// Raw Ed25519 public key and signature, URL safe base64.
        public_key: String,
        signature: String,
    },
    Steam {
        /// Hex, from `GetAuthTicketForWebApi`.
        ticket: String,
    },
}

fn now_s() -> u64 {
    crate::store::now_ms() / 1000
}

/// The same person gets the same id in the same game, with no list kept.
pub fn player_id(game: &str, provider: &str, subject: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(format!("player\0{game}\0{provider}\0"));
    hash.update(subject);
    URL_SAFE_NO_PAD.encode(&hash.finalize()[..15])
}

pub fn challenge(app: &App, game: &Game) -> String {
    let nonce = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>());
    let expires = now_s() + CHALLENGE_S;
    app.secrets.keys.seal("challenge", &Challenge { game: game.game.clone(), nonce, expires })
}

fn check_signature(message: &str, public_key: &str, signature: &str) -> Option<Vec<u8>> {
    let key: [u8; 32] = URL_SAFE_NO_PAD.decode(public_key).ok()?.try_into().ok()?;
    let signature: [u8; 64] = URL_SAFE_NO_PAD.decode(signature).ok()?.try_into().ok()?;
    let signed = format!("{SIGN_PREFIX}{message}");
    VerifyingKey::from_bytes(&key)
        .ok()?
        .verify_strict(signed.as_bytes(), &Signature::from_bytes(&signature))
        .ok()?;
    Some(key.to_vec())
}

#[derive(Deserialize)]
struct SteamAnswer {
    response: SteamResponse,
}

#[derive(Deserialize)]
struct SteamResponse {
    params: Option<SteamParams>,
}

#[derive(Deserialize)]
struct SteamParams {
    result: String,
    steamid: String,
    #[serde(default)]
    publisherbanned: bool,
}

async fn check_steam(app: &App, game: &Game, ticket: &str) -> Result<Vec<u8>, Code> {
    let (Some(steam), Some(key)) = (&game.auth.steam, app.secrets.steam_key(&game.game)) else {
        return Err(Code::Unavailable);
    };
    if ticket.len() > 5000 || !ticket.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(Code::BadToken);
    }
    let url = format!("{}/ISteamUserAuth/AuthenticateUserTicket/v1/", app.config.steam_url);
    let app_id = steam.app_id.to_string();
    let query = [("key", key), ("appid", &app_id), ("ticket", ticket), ("identity", "zmustr")];
    let answer = app.http.get(url).query(&query).timeout(Duration::from_secs(5)).send().await;
    // the error would quote the address, and with it the key
    let answer = answer.map_err(|e| {
        tracing::warn!(timeout = e.is_timeout(), "Steam did not answer");
        Code::Unavailable
    })?;
    let answer: SteamAnswer = answer.json().await.map_err(|_| Code::Unavailable)?;
    match answer.response.params {
        Some(p) if p.publisherbanned => Err(Code::Banned),
        Some(p) if p.result == "OK" => Ok(p.steamid.into_bytes()),
        _ => Err(Code::BadToken),
    }
}

/// Checks a proof and returns a token for the socket.
pub async fn login(app: &App, game: &Game, proof: Proof) -> Result<(String, Session), Code> {
    let (provider, subject) = match proof {
        Proof::Device { challenge, public_key, signature } => {
            if !game.auth.device {
                return Err(Code::BadToken);
            }
            let sealed: Challenge =
                app.secrets.keys.open("challenge", &challenge).ok_or(Code::BadToken)?;
            if sealed.game != game.game || sealed.expires < now_s() {
                return Err(Code::BadToken);
            }
            let key = check_signature(&challenge, &public_key, &signature).ok_or(Code::BadToken)?;
            let window = Duration::from_secs(CHALLENGE_S * 2);
            if !app.store.use_once(&sealed.nonce, window).await.map_err(crate::app::down)? {
                return Err(Code::BadToken);
            }
            ("device", key)
        }
        Proof::Steam { ticket } => ("steam", check_steam(app, game, &ticket).await?),
    };
    let player = player_id(&game.game, provider, &subject);
    if let Some(db) = &app.db {
        if db.banned(&game.game, &player).await.map_err(crate::app::down)? {
            return Err(Code::Banned);
        }
        db.seen(&game.game, &player, provider).await.map_err(crate::app::down)?;
    }
    let expires = now_s() + app.config.tuning.token_hours * 3600;
    let session = Session { game: game.game.clone(), player, expires };
    Ok((app.secrets.keys.seal("session", &session), session))
}

pub fn open_session(app: &App, token: &str) -> Option<Session> {
    let session: Session = app.secrets.keys.open("session", token)?;
    (session.expires >= now_s()).then_some(session)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    #[test]
    fn only_the_key_holder_can_sign_a_challenge() {
        let key = SigningKey::from_bytes(&[3; 32]);
        let public = URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes());
        let sign = |text: &str| URL_SAFE_NO_PAD.encode(key.sign(text.as_bytes()).to_bytes());
        let good = sign(&format!("{SIGN_PREFIX}abc"));
        assert!(check_signature("abc", &public, &good).is_some());
        assert!(check_signature("abd", &public, &good).is_none());
        assert!(check_signature("abc", &public, &sign("abc")).is_none());
        assert!(check_signature("abc", "nonsense", &good).is_none());
    }

    #[test]
    fn ids_differ_between_games_and_providers() {
        let id = player_id("a", "device", b"x");
        assert_eq!(id, player_id("a", "device", b"x"));
        assert_eq!(id.len(), 20);
        assert_ne!(id, player_id("b", "device", b"x"));
        assert_ne!(id, player_id("a", "steam", b"x"));
    }
}

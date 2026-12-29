//! Settings of the service itself. Games are configured in their own files, and
//! secrets only come from the environment.

use crate::{keys::Keys, relay::FixedRelay};
use anyhow::{Context, Result};
use ipnet::IpNet;
use serde::Deserialize;
use std::{collections::HashMap, env, net::SocketAddr, path::PathBuf, time::Duration};

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    /// Metrics and health. Keep it off the internet.
    pub internal_listen: SocketAddr,
    /// Folder with one file per game.
    pub games: PathBuf,
    /// Also `ZMUSTR_REDIS`.
    pub redis: String,
    /// Also `ZMUSTR_DATABASE`. Bans and match history need it, the rest does not.
    pub database: String,
    /// Proxies whose `X-Forwarded-For` is believed.
    pub trusted_proxies: Vec<IpNet>,
    /// Relays that do not report themselves. `ZMUSTR_RELAYS` adds more.
    pub relays: Vec<FixedRelay>,
    /// Only tests change it.
    pub steam_url: String,
    pub tuning: Tuning,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tuning {
    /// Time between two looks at a queue.
    pub match_every_ms: u64,
    /// Possible partners considered for each player in one look.
    pub match_effort: usize,
    /// How long a lost connection keeps its search and lobby.
    pub reconnect_grace_s: u64,
    /// How long it keeps the place in a match. Longer than a few heartbeats.
    pub rejoin_window_s: u64,
    pub login_per_minute: u64,
    pub messages_per_second: f64,
    pub message_burst: f64,
    pub max_connections: usize,
    pub token_hours: u64,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            match_every_ms: 250,
            match_effort: 1000,
            reconnect_grace_s: 30,
            rejoin_window_s: 120,
            login_per_minute: 30,
            messages_per_second: 5.0,
            message_burst: 30.0,
            max_connections: 20_000,
            token_hours: 24,
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: ([0, 0, 0, 0], 8080).into(),
            internal_listen: ([127, 0, 0, 1], 9090).into(),
            games: "games".into(),
            redis: "redis://127.0.0.1:6379".into(),
            database: String::new(),
            trusted_proxies: Vec::new(),
            relays: Vec::new(),
            steam_url: "https://partner.steam-api.com".into(),
            tuning: Tuning::default(),
        }
    }
}

impl Tuning {
    pub fn grace(&self) -> Duration {
        Duration::from_secs(self.reconnect_grace_s)
    }
}

pub struct Secrets {
    /// Signs logins.
    pub keys: Keys,
    /// Shared with the relays.
    pub relay_keys: Option<Keys>,
    /// What a relay sends to report itself.
    pub relay_password: Option<String>,
    /// Publisher keys by game, from `ZMUSTR_STEAM_KEY_<GAME>`. Kept out of the game
    /// file, which players can read.
    pub steam: HashMap<String, String>,
}

fn variable(name: &str) -> Option<String> {
    env::var(name).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

impl Config {
    pub fn load(path: Option<&PathBuf>) -> Result<Self> {
        let mut config: Config = match path {
            Some(path) => {
                let text = std::fs::read_to_string(path)
                    .with_context(|| format!("{} cannot be read", path.display()))?;
                toml::from_str(&text).with_context(|| path.display().to_string())?
            }
            None => Config::default(),
        };
        if let Some(url) = variable("ZMUSTR_REDIS") {
            config.redis = url;
        }
        if let Some(url) = variable("ZMUSTR_DATABASE") {
            config.database = url;
        }
        for relay in variable("ZMUSTR_RELAYS").iter().flat_map(|v| v.split(',')) {
            config.relays.push(FixedRelay::parse(relay).context("ZMUSTR_RELAYS")?);
        }
        Ok(config)
    }
}

impl Secrets {
    pub fn load() -> Result<Self> {
        let keys =
            variable("ZMUSTR_KEYS").context("ZMUSTR_KEYS is not set. `zmustr keygen` makes one")?;
        let relay_keys = variable("ZMUSTR_RELAY_KEYS").map(|k| Keys::parse(&k)).transpose();
        Ok(Self {
            keys: Keys::parse(&keys).context("ZMUSTR_KEYS")?,
            relay_keys: relay_keys.context("ZMUSTR_RELAY_KEYS")?,
            relay_password: variable("ZMUSTR_RELAY_PASSWORD"),
            steam: env::vars()
                .filter_map(|(name, key)| {
                    Some((name.strip_prefix("ZMUSTR_STEAM_KEY_")?.to_string(), key))
                })
                .collect(),
        })
    }

    pub fn steam_key(&self, game: &str) -> Option<&str> {
        self.steam.get(&game.to_uppercase().replace('-', "_")).map(String::as_str)
    }
}

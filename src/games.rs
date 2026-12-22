//! Game definitions. One file per game, named after it, so adding a game is
//! adding a file. Files are read again when they change.

use anyhow::{Context, Result, bail};
use arc_swap::ArcSwap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

/// Everything the service has to know about one game. Holds no secrets: the
/// same file ships inside the game.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Game {
    /// For editors, which then complete and check the file.
    #[serde(rename = "$schema", default, skip_serializing_if = "String::is_empty")]
    pub schema: String,
    /// Has to match the file name when given.
    #[serde(default)]
    pub game: String,
    /// Where the game finds the service. Only the game reads it.
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub auth: Auth,
    /// Players in one queue only ever meet each other.
    #[serde(default)]
    pub queues: BTreeMap<String, Queue>,
    #[serde(default)]
    pub lobbies: Lobbies,
    #[serde(default)]
    pub relay: RelayRules,
}

/// How players prove who they are.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Auth {
    /// A key pair the game creates on first start. Nobody has to sign up.
    pub device: bool,
    /// Needs a publisher key in `ZMUSTR_STEAM_KEY_<GAME>`.
    pub steam: Option<Steam>,
}

impl Default for Auth {
    fn default() -> Self {
        Self { device: true, steam: None }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Steam {
    pub app_id: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Topology {
    /// Everybody connects to one player.
    #[default]
    Star,
    /// Everybody connects to everybody.
    Mesh,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    /// Fewest and most players in a match.
    pub players: [u32; 2],
    /// Seconds after which a match may start without being full.
    #[serde(default = "Queue::default_wait")]
    pub start_below_max_after: u32,
    /// Splits a match into this many teams of equal size. A party always stays
    /// in one team.
    #[serde(default = "Queue::default_teams")]
    pub teams: u32,
    /// Attributes everybody in a match has to agree on.
    #[serde(default)]
    pub same: Vec<String>,
    /// Stops insisting on an attribute after a while.
    #[serde(default)]
    pub widen: Vec<Widen>,
    /// Number attributes that have to be close, a rating for example.
    #[serde(default)]
    pub near: BTreeMap<String, Near>,
    #[serde(default)]
    pub topology: Topology,
    /// Seconds until the search gives up.
    #[serde(default = "Queue::default_timeout")]
    pub timeout: u32,
    /// Keeps finished matches in the database.
    #[serde(default)]
    pub history: bool,
}

impl Queue {
    fn default_wait() -> u32 {
        15
    }
    fn default_teams() -> u32 {
        1
    }
    fn default_timeout() -> u32 {
        300
    }
    pub fn min(&self) -> usize {
        self.players[0] as usize
    }
    pub fn max(&self) -> usize {
        self.players[1] as usize
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Widen {
    /// Seconds of waiting.
    pub after: u32,
    /// Name from `same`.
    pub drop: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Near {
    /// Largest difference inside a match.
    pub within: f64,
    /// How much `within` grows per second of waiting.
    #[serde(default)]
    pub grow: f64,
    /// Where it stops growing.
    #[serde(default)]
    pub at_most: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Lobbies {
    pub enabled: bool,
    pub max_players: u32,
    pub code_length: u32,
    pub topology: Topology,
}

impl Default for Lobbies {
    fn default() -> Self {
        Self { enabled: true, max_players: 8, code_length: 6, topology: Topology::Star }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayRules {
    pub enabled: bool,
    /// Both directions together, zero for no limit. Small messages cost more than
    /// their size: 60 a second of 60 bytes are 29 kbit/s and take 63.
    pub max_kbps_per_pair: u32,
}

impl Default for RelayRules {
    fn default() -> Self {
        Self { enabled: true, max_kbps_per_pair: 256 }
    }
}

pub fn valid_name(name: &str) -> bool {
    let fine = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_';
    (1..=32).contains(&name.len()) && name.chars().all(fine)
}

impl Game {
    fn read(path: &Path) -> Result<Self> {
        let id = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
        let text = std::fs::read_to_string(path).context("cannot be read")?;
        let mut game: Game = serde_json::from_str(&text)?;
        if game.game.is_empty() {
            game.game = id.to_string();
        }
        if game.game != id {
            bail!("says it is `{}`, but the file name says `{id}`", game.game);
        }
        game.check()?;
        Ok(game)
    }

    fn check(&self) -> Result<()> {
        if !valid_name(&self.game) {
            bail!("`{}` is no valid id: lowercase letters, digits, - and _ only", self.game);
        }
        if self.queues.is_empty() && !self.lobbies.enabled {
            bail!("has neither queues nor lobbies, so nobody could ever play");
        }
        if !self.auth.device && self.auth.steam.is_none() {
            bail!("auth: every way to log in is off");
        }
        let lobbies = &self.lobbies;
        if !(2..=64).contains(&lobbies.max_players) {
            bail!("lobbies.max_players: has to be 2 to 64");
        }
        if !(4..=12).contains(&lobbies.code_length) {
            bail!("lobbies.code_length: has to be 4 to 12");
        }
        for (name, queue) in &self.queues {
            queue.check(name).with_context(|| format!("queues.{name}"))?;
        }
        Ok(())
    }
}

impl Queue {
    fn check(&self, name: &str) -> Result<()> {
        if !valid_name(name) {
            bail!("no valid name: lowercase letters, digits, - and _ only");
        }
        let [min, max] = self.players;
        if min < 2 || max < min || max > 64 {
            bail!("players: has to be [fewest, most] between 2 and 64, not [{min}, {max}]");
        }
        if self.teams == 0 || max % self.teams != 0 || min < self.teams {
            bail!("teams: {max} players cannot be split into {} teams", self.teams);
        }
        if self.timeout == 0 || self.timeout > 3600 {
            bail!("timeout: has to be 1 to 3600 seconds");
        }
        for widen in &self.widen {
            if !self.same.contains(&widen.drop) {
                bail!("widen: `{}` is not in `same`", widen.drop);
            }
        }
        for (attribute, near) in &self.near {
            if near.within < 0.0 || near.grow < 0.0 || self.same.contains(attribute) {
                bail!("near.{attribute}: has to be positive and not in `same`");
            }
        }
        Ok(())
    }
}

type Loaded = BTreeMap<String, Arc<Game>>;

pub struct Games {
    folder: PathBuf,
    current: ArcSwap<Loaded>,
}

impl Games {
    /// Fails on any bad file. A typo should stop a deployment, not a game.
    pub fn load(folder: impl Into<PathBuf>) -> Result<Self> {
        let folder = folder.into();
        let (loaded, problems) = read_folder(&folder, &Loaded::new())?;
        if !problems.is_empty() {
            bail!("{}", problems.join("\n"));
        }
        if loaded.is_empty() {
            bail!("{} holds no .json file", folder.display());
        }
        Ok(Self { folder, current: ArcSwap::from_pointee(loaded) })
    }

    pub fn get(&self, id: &str) -> Option<Arc<Game>> {
        self.current.load().get(id).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Game>> {
        self.current.load().values().cloned().collect()
    }

    /// Reads the folder again. A game whose file broke keeps its last good one.
    pub fn reload(&self) -> Result<Vec<String>> {
        let (loaded, problems) = read_folder(&self.folder, &self.current.load())?;
        self.current.store(Arc::new(loaded));
        Ok(problems)
    }

    /// Changes whenever a file does.
    pub fn stamp(&self) -> Vec<(PathBuf, Option<SystemTime>, u64)> {
        files(&self.folder)
            .unwrap_or_default()
            .into_iter()
            .map(|path| {
                let meta = std::fs::metadata(&path).ok();
                let time = meta.as_ref().and_then(|m| m.modified().ok());
                (path, time, meta.map_or(0, |m| m.len()))
            })
            .collect()
    }
}

fn files(folder: &Path) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let entries = std::fs::read_dir(folder)
        .with_context(|| format!("the games folder {} cannot be read", folder.display()))?;
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "json") {
            found.push(path);
        }
    }
    found.sort();
    Ok(found)
}

fn read_folder(folder: &Path, last_good: &Loaded) -> Result<(Loaded, Vec<String>)> {
    let (mut loaded, mut problems) = (Loaded::new(), Vec::new());
    for path in files(folder)? {
        let id = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default().to_string();
        match Game::read(&path) {
            Ok(game) => {
                loaded.insert(id, Arc::new(game));
            }
            Err(error) => {
                problems.push(format!("{}: {error:#}", path.display()));
                if let Some(game) = last_good.get(&id) {
                    loaded.insert(id, game.clone());
                }
            }
        }
    }
    Ok((loaded, problems))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder(files: &[(&str, &str)]) -> PathBuf {
        let path = std::env::temp_dir().join(format!("zmustr-games-{:x}", rand::random::<u64>()));
        std::fs::create_dir_all(&path).unwrap();
        for (name, text) in files {
            std::fs::write(path.join(name), text).unwrap();
        }
        path
    }

    fn problem(text: &str) -> String {
        Games::load(folder(&[("demo.json", text)])).err().expect("should fail").to_string()
    }

    #[test]
    fn one_queue_is_all_a_game_needs() {
        let games =
            Games::load(folder(&[("demo.json", r#"{"queues":{"duo":{"players":[2,2]}}}"#)]));
        let game = games.unwrap().get("demo").unwrap();
        assert_eq!(game.game, "demo");
        assert!(game.auth.device && game.lobbies.enabled && game.relay.enabled);
        assert_eq!(game.queues["duo"].teams, 1);
    }

    #[test]
    fn mistakes_are_explained() {
        assert!(problem(r#"{"queues":{"a":{"players":[4,2]}}}"#).contains("queues.a: players"));
        assert!(problem(r#"{"queues":{"a":{"player":[2,2]}}}"#).contains("unknown field `player`"));
        assert!(problem(r#"{"game":"other"}"#).contains("file name"));
        let widen = r#"{"queues":{"a":{"players":[2,2],"widen":[{"after":5,"drop":"map"}]}}}"#;
        assert!(problem(widen).contains("not in `same`"));
        assert!(problem(r#"{"queues":{"a":{"players":[2,5],"teams":2}}}"#).contains("teams"));
    }

    #[test]
    fn a_broken_edit_keeps_the_last_good_version() {
        let path = folder(&[("demo.json", "{}"), ("other.json", "{}")]);
        let games = Games::load(&path).unwrap();
        std::fs::write(path.join("demo.json"), "{ oops").unwrap();
        std::fs::write(path.join("new.json"), "{}").unwrap();
        std::fs::remove_file(path.join("other.json")).unwrap();
        assert_eq!(games.reload().unwrap().len(), 1);
        assert!(games.get("demo").is_some() && games.get("new").is_some());
        assert!(games.get("other").is_none());
    }
}

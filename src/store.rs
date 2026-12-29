//! Everything live, in Redis. Instances share nothing else, so any of them can
//! disappear. All keys of a game carry its id as the hash tag, which keeps them
//! on one node of a cluster and lets the scripts below touch several at once.

use crate::games::Topology;
use crate::{
    matcher::Ticket,
    protocol::{Attributes, Gathering, MatchInfo},
    relay::Relay,
};
use anyhow::Result;
use redis::{AsyncCommands, Script, aio::ConnectionManager};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    sync::LazyLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// How long a player or match may sit untouched. Only cleans up after crashes.
const LONG: u64 = 6 * 3600;
/// Several heartbeats, so one that comes late costs nobody the connection.
const PRESENCE_MS: u64 = 30_000;
const LEASE_MS: u64 = 5000;
const INSTANCE_MS: u64 = 6000;
const RELAY_MS: u64 = 20_000;

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MatchRecord {
    pub info: MatchInfo,
    pub topology: Topology,
    /// To put everybody back in the queue if connecting fails.
    pub tickets: Vec<Ticket>,
    pub created: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Lobby {
    pub code: String,
    pub build: String,
    pub owner: String,
    pub max_players: u32,
    pub attributes: Attributes,
    pub members: Vec<crate::matcher::Seat>,
}

/// What a player is in the middle of.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PlayerState {
    pub ticket: Option<String>,
    pub lobby: Option<String>,
    pub r#match: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Presence {
    Here {
        instance: String,
        connection: String,
    },
    /// Lost the connection and may still come back.
    Away,
    Gone,
}

impl Presence {
    fn parse(value: Option<String>) -> Self {
        match value.as_deref().map(|v| v.split_once('/')) {
            None => Self::Gone,
            Some(None) => Self::Away,
            Some(Some((instance, connection))) => {
                Self::Here { instance: instance.into(), connection: connection.into() }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Committed {
    Yes,
    /// Another instance took over the queue.
    LostLease,
    /// A ticket or a player was no longer free.
    Changed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LobbyChange {
    Done,
    /// Somebody else changed it first.
    Conflict,
    /// The joining player already is in a lobby.
    Busy,
}

macro_rules! script {
    ($name:ident, $text:expr) => {
        static $name: LazyLock<Script> = LazyLock::new(|| Script::new($text));
    };
}

// Puts back what Redis lost, in a failover for example.
// KEYS presence, place  ARGV value, ttl, window
script!(
    REFRESH,
    "
local now = redis.call('GET', KEYS[1])
if now and now ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
redis.call('SET', KEYS[2], 1, 'EX', ARGV[3])
return 1"
);

// KEYS presence  ARGV value, grace
script!(
    DEPART,
    "
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], '-', 'PX', ARGV[2])
return 1"
);

// KEYS ticket, queue, splits, player...  ARGV id, json, created, ttl, split, long
script!(
    ENQUEUE,
    "
for i = 4, #KEYS do
  if redis.call('HEXISTS', KEYS[i], 'ticket') == 1 then return 'searching' end
  if redis.call('HEXISTS', KEYS[i], 'match') == 1 then return 'match' end
end
for i = 4, #KEYS do
  redis.call('HSET', KEYS[i], 'ticket', ARGV[1])
  redis.call('EXPIRE', KEYS[i], ARGV[6])
end
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[4])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[5])
return 'ok'"
);

// KEYS ticket, queue, player...  ARGV id
script!(
    DEQUEUE,
    "
local was = redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('DEL', KEYS[1])
for i = 3, #KEYS do
  if redis.call('HGET', KEYS[i], 'ticket') == ARGV[1] then redis.call('HDEL', KEYS[i], 'ticket') end
end
return was"
);

// KEYS guard, queue, match, inside, ticket * n, player...
// ARGV guard value, match id, json, ttl, n, ticket id * n, player name...
script!(
    COMMIT,
    "
if ARGV[1] ~= '' and redis.call('GET', KEYS[1]) ~= ARGV[1] then return 'lease' end
local n = tonumber(ARGV[5])
for i = 1, n do
  if not redis.call('ZSCORE', KEYS[2], ARGV[5 + i]) then return 'changed' end
end
for i = 5 + n, #KEYS do
  if redis.call('HEXISTS', KEYS[i], 'match') == 1 then return 'changed' end
  if n == 0 and redis.call('HEXISTS', KEYS[i], 'ticket') == 1 then return 'changed' end
end
for i = 1, n do
  redis.call('ZREM', KEYS[2], ARGV[5 + i])
  redis.call('DEL', KEYS[4 + i])
end
for i = 5 + n, #KEYS do
  redis.call('HDEL', KEYS[i], 'ticket')
  redis.call('HSET', KEYS[i], 'match', ARGV[2])
  redis.call('EXPIRE', KEYS[i], ARGV[4])
  redis.call('SADD', KEYS[4], ARGV[i + 1])
end
redis.call('SET', KEYS[3], ARGV[3], 'EX', ARGV[4])
redis.call('EXPIRE', KEYS[4], ARGV[4])
return 'ok'"
);

// KEYS match, inside, player...  ARGV id
script!(
    END_MATCH,
    "
local was = redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
for i = 3, #KEYS do
  if redis.call('HGET', KEYS[i], 'match') == ARGV[1] then redis.call('HDEL', KEYS[i], 'match') end
end
return was"
);

// KEYS match, inside, player  ARGV id, player name
script!(
    LEAVE_MATCH,
    "
if redis.call('HGET', KEYS[3], 'match') ~= ARGV[1] then return 0 end
redis.call('HDEL', KEYS[3], 'match')
redis.call('SREM', KEYS[2], ARGV[2])
if redis.call('SCARD', KEYS[2]) == 0 then redis.call('DEL', KEYS[1]) end
return 1"
);

// KEYS lobby, player...  ARGV old json or '', new json or '', ttl, code, join or leave
script!(LOBBY, "
local now = redis.call('GET', KEYS[1]) or ''
if now ~= ARGV[1] then return 'conflict' end
for i = 2, #KEYS do
  if ARGV[5] == 'join' and redis.call('HEXISTS', KEYS[i], 'lobby') == 1 then return 'busy' end
end
if ARGV[2] == '' then redis.call('DEL', KEYS[1]) else redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3]) end
for i = 2, #KEYS do
  if ARGV[5] == 'join' then
    redis.call('HSET', KEYS[i], 'lobby', ARGV[4])
    redis.call('EXPIRE', KEYS[i], ARGV[3])
  elseif redis.call('HGET', KEYS[i], 'lobby') == ARGV[4] then
    redis.call('HDEL', KEYS[i], 'lobby')
  end
end
return 'ok'");

// KEYS lease  ARGV value, ttl
script!(
    LEASE,
    "
local now = redis.call('GET', KEYS[1])
if now == ARGV[1] then redis.call('PEXPIRE', KEYS[1], ARGV[2]) return 1 end
if now then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 1"
);

// KEYS lease  ARGV value
script!(
    UNLEASE,
    "
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0"
);

// KEYS queue, splits  ARGV split
script!(
    FORGET,
    "
if redis.call('ZCARD', KEYS[1]) > 0 then return 0 end
return redis.call('SREM', KEYS[2], ARGV[1])"
);

// KEYS counter  ARGV window in seconds
script!(
    COUNT,
    "
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return n"
);

#[derive(Clone)]
pub struct Store {
    redis: ConnectionManager,
    client: redis::Client,
    /// Names this instance in leases and presences.
    pub instance: String,
}

fn key(game: &str, rest: &str) -> String {
    format!("zmustr:{{{game}}}:{rest}")
}

fn player_key(game: &str, player: &str) -> String {
    key(game, &format!("player:{player}"))
}

/// There as long as a place in a match is kept for the player.
fn place_key(game: &str, player: &str) -> String {
    key(game, &format!("place:{player}"))
}

fn queue_key(game: &str, split: &str) -> String {
    key(game, &format!("queue:{split}"))
}

/// Players with different builds never meet, so every build is its own queue.
pub fn split_of(queue: &str, build: &str) -> String {
    format!("{queue}/{build}")
}

fn read<T: DeserializeOwned>(text: Option<String>) -> Option<T> {
    serde_json::from_str(&text?).ok()
}

fn json(value: &impl Serialize) -> String {
    serde_json::to_string(value).expect("plain data")
}

impl Store {
    pub async fn connect(url: &str, instance: String) -> Result<Self> {
        let client = redis::Client::open(url)?;
        let config = redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(3)))
            .set_response_timeout(Some(Duration::from_secs(3)));
        let redis = client.get_connection_manager_with_config(config).await?;
        Ok(Self { redis, client, instance })
    }

    fn con(&self) -> ConnectionManager {
        self.redis.clone()
    }

    pub async fn ping(&self) -> Result<()> {
        redis::cmd("PING").query_async::<()>(&mut self.con()).await?;
        Ok(())
    }

    // Presence

    fn here(&self, connection: &str) -> String {
        format!("{}/{connection}", self.instance)
    }

    /// Returns where the player was connected before.
    pub async fn arrive(&self, game: &str, player: &str, conn: &str) -> Result<Presence> {
        let before: Option<String> = redis::cmd("SET")
            .arg(key(game, &format!("here:{player}")))
            .arg(self.here(conn))
            .arg("PX")
            .arg(PRESENCE_MS)
            .arg("GET")
            .query_async(&mut self.con())
            .await?;
        Ok(Presence::parse(before))
    }

    /// False once the player is connected somewhere else.
    pub async fn refresh(
        &self,
        game: &str,
        player: &str,
        conn: &str,
        window_s: u64,
    ) -> Result<bool> {
        let mut call = REFRESH.key(key(game, &format!("here:{player}")));
        call.key(place_key(game, player));
        call.arg(self.here(conn)).arg(PRESENCE_MS).arg(window_s);
        Ok(call.invoke_async::<i64>(&mut self.con()).await? == 1)
    }

    /// Keeps the place in a match from now on. False when the player was away for too long.
    pub async fn keep_place(&self, game: &str, player: &str, window_s: u64) -> Result<bool> {
        let before: Option<String> = redis::cmd("SET")
            .arg(place_key(game, player))
            .arg(1)
            .arg("EX")
            .arg(window_s)
            .arg("GET")
            .query_async(&mut self.con())
            .await?;
        Ok(before.is_some())
    }

    /// Whether any of them is here or may still come back.
    pub async fn any_place(&self, game: &str, players: &[&String]) -> Result<bool> {
        if players.is_empty() {
            return Ok(false);
        }
        let keys: Vec<String> = players.iter().map(|p| place_key(game, p)).collect();
        Ok(self.con().exists::<_, i64>(keys).await? > 0)
    }

    pub async fn depart(
        &self,
        game: &str,
        player: &str,
        conn: &str,
        grace: Duration,
    ) -> Result<bool> {
        let mut call = DEPART.key(key(game, &format!("here:{player}")));
        call.arg(self.here(conn)).arg(grace.as_millis() as u64);
        Ok(call.invoke_async::<i64>(&mut self.con()).await? == 1)
    }

    pub async fn presences(&self, game: &str, players: &[&str]) -> Result<Vec<Presence>> {
        let keys: Vec<String> = players.iter().map(|p| key(game, &format!("here:{p}"))).collect();
        Ok(self.many(&keys).await?.into_iter().map(Presence::parse).collect())
    }

    async fn many(&self, keys: &[String]) -> Result<Vec<Option<String>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        Ok(redis::cmd("MGET").arg(keys).query_async(&mut self.con()).await?)
    }

    pub async fn player(&self, game: &str, player: &str) -> Result<PlayerState> {
        let mut found: HashMap<String, String> =
            self.con().hgetall(player_key(game, player)).await?;
        Ok(PlayerState {
            ticket: found.remove("ticket"),
            lobby: found.remove("lobby"),
            r#match: found.remove("match"),
        })
    }

    pub async fn set_gathering(&self, game: &str, player: &str, found: &Gathering) -> Result<()> {
        let key = key(game, &format!("gathered:{player}"));
        Ok(self.con().set_ex(key, json(found), LONG).await?)
    }

    pub async fn gatherings(&self, game: &str, players: &[&str]) -> Result<Vec<Gathering>> {
        let keys: Vec<String> =
            players.iter().map(|p| key(game, &format!("gathered:{p}"))).collect();
        Ok(self.many(&keys).await?.into_iter().map(|g| read(g).unwrap_or_default()).collect())
    }

    // Queues

    /// `Err` holds what the player is doing instead: `searching` or `match`.
    pub async fn enqueue(
        &self,
        game: &str,
        ticket: &Ticket,
        ttl: u64,
    ) -> Result<Result<(), String>> {
        let split = split_of(&ticket.queue, &ticket.build);
        let mut call = ENQUEUE.key(key(game, &format!("ticket:{}", ticket.id)));
        call.key(queue_key(game, &split)).key(key(game, "splits"));
        for seat in &ticket.party {
            call.key(player_key(game, &seat.player));
        }
        call.arg(&ticket.id).arg(json(ticket)).arg(ticket.created).arg(ttl).arg(&split).arg(LONG);
        let answer: String = call.invoke_async(&mut self.con()).await?;
        Ok(if answer == "ok" { Ok(()) } else { Err(answer) })
    }

    pub async fn ticket(&self, game: &str, id: &str) -> Result<Option<Ticket>> {
        Ok(read(self.con().get(key(game, &format!("ticket:{id}"))).await?))
    }

    /// True for the one caller that really ended the search.
    pub async fn dequeue(&self, game: &str, ticket: &Ticket) -> Result<bool> {
        let split = split_of(&ticket.queue, &ticket.build);
        let mut call = DEQUEUE.key(key(game, &format!("ticket:{}", ticket.id)));
        call.key(queue_key(game, &split));
        for seat in &ticket.party {
            call.key(player_key(game, &seat.player));
        }
        Ok(call.arg(&ticket.id).invoke_async::<i64>(&mut self.con()).await? == 1)
    }

    pub async fn splits(&self, game: &str) -> Result<Vec<String>> {
        Ok(self.con().smembers(key(game, "splits")).await?)
    }

    /// Drops the name of an empty queue, which would cost a pass per tick.
    pub async fn forget_empty(&self, game: &str, split: &str) -> Result<()> {
        let mut call = FORGET.key(queue_key(game, split));
        call.key(key(game, "splits")).arg(split).invoke_async::<i64>(&mut self.con()).await?;
        Ok(())
    }

    /// Ticket ids, longest waiting first.
    pub async fn oldest(&self, game: &str, split: &str, most: usize) -> Result<Vec<String>> {
        Ok(self.con().zrange(queue_key(game, split), 0, most as isize - 1).await?)
    }

    /// None for a ticket that vanished.
    pub async fn tickets(&self, game: &str, ids: &[String]) -> Result<Vec<Option<Ticket>>> {
        let keys: Vec<String> = ids.iter().map(|id| key(game, &format!("ticket:{id}"))).collect();
        Ok(self.many(&keys).await?.into_iter().map(read).collect())
    }

    /// Drops a queue entry whose ticket is gone.
    pub async fn drop_entry(&self, game: &str, split: &str, id: &str) -> Result<()> {
        Ok(self.con().zrem(queue_key(game, split), id).await?)
    }

    fn lease_key(game: &str, split: &str) -> String {
        key(game, &format!("lease:{split}"))
    }

    /// Whether this instance may match the queue for the next seconds.
    pub async fn lease(&self, game: &str, split: &str) -> Result<bool> {
        let mut call = LEASE.key(Self::lease_key(game, split));
        call.arg(&self.instance).arg(LEASE_MS);
        Ok(call.invoke_async::<i64>(&mut self.con()).await? == 1)
    }

    pub async fn unlease(&self, game: &str, split: &str) -> Result<()> {
        let mut call = UNLEASE.key(Self::lease_key(game, split));
        call.arg(&self.instance).invoke_async::<i64>(&mut self.con()).await?;
        Ok(())
    }

    // Matches

    /// Takes the tickets out of the queue and puts their players into the match,
    /// all or nothing. Without a queue the players come out of a lobby.
    pub async fn commit(
        &self,
        game: &str,
        record: &MatchRecord,
        split: Option<&str>,
    ) -> Result<Committed> {
        let id = &record.info.r#match;
        let split_name = split.unwrap_or("-");
        let mut call = COMMIT.key(Self::lease_key(game, split_name));
        call.key(queue_key(game, split_name))
            .key(key(game, &format!("match:{id}")))
            .key(key(game, &format!("match:{id}:in")));
        call.arg(split.map_or("", |_| self.instance.as_str()));
        call.arg(id).arg(json(record)).arg(LONG).arg(record.tickets.len());
        for ticket in &record.tickets {
            call.key(key(game, &format!("ticket:{}", ticket.id))).arg(&ticket.id);
        }
        for player in &record.info.players {
            call.key(player_key(game, &player.player)).arg(&player.player);
        }
        let answer: String = call.invoke_async(&mut self.con()).await?;
        Ok(match answer.as_str() {
            "ok" => Committed::Yes,
            "lease" => Committed::LostLease,
            _ => Committed::Changed,
        })
    }

    pub async fn match_record(&self, game: &str, id: &str) -> Result<Option<MatchRecord>> {
        Ok(read(self.con().get(key(game, &format!("match:{id}"))).await?))
    }

    pub async fn inside(&self, game: &str, id: &str) -> Result<Vec<String>> {
        Ok(self.con().smembers(key(game, &format!("match:{id}:in"))).await?)
    }

    /// True for the one caller that really ended it.
    pub async fn end_match(&self, game: &str, info: &MatchInfo) -> Result<bool> {
        let id = &info.r#match;
        let mut call = END_MATCH.key(key(game, &format!("match:{id}")));
        call.key(key(game, &format!("match:{id}:in")));
        for player in &info.players {
            call.key(player_key(game, &player.player));
        }
        Ok(call.arg(id).invoke_async::<i64>(&mut self.con()).await? == 1)
    }

    pub async fn leave_match(&self, game: &str, id: &str, player: &str) -> Result<bool> {
        let mut call = LEAVE_MATCH.key(key(game, &format!("match:{id}")));
        call.key(key(game, &format!("match:{id}:in"))).key(player_key(game, player));
        Ok(call.arg(id).arg(player).invoke_async::<i64>(&mut self.con()).await? == 1)
    }

    // Lobbies

    /// The text is what `change_lobby` compares against.
    pub async fn lobby(&self, game: &str, code: &str) -> Result<Option<(Lobby, String)>> {
        let text: Option<String> = self.con().get(key(game, &format!("lobby:{code}"))).await?;
        Ok(text.and_then(|t| Some((serde_json::from_str(&t).ok()?, t))))
    }

    /// Replaces a lobby if it still is what the caller read, and moves players
    /// in or out with it. No `after` deletes it.
    pub async fn change_lobby(
        &self,
        game: &str,
        code: &str,
        before: Option<&str>,
        after: Option<&Lobby>,
        players: &[&str],
        join: bool,
    ) -> Result<LobbyChange> {
        let mut call = LOBBY.key(key(game, &format!("lobby:{code}")));
        for player in players {
            call.key(player_key(game, player));
        }
        call.arg(before.unwrap_or(""))
            .arg(after.map(json).unwrap_or_default())
            .arg(LONG)
            .arg(code)
            .arg(if join { "join" } else { "leave" });
        let answer: String = call.invoke_async(&mut self.con()).await?;
        Ok(match answer.as_str() {
            "ok" => LobbyChange::Done,
            "busy" => LobbyChange::Busy,
            _ => LobbyChange::Conflict,
        })
    }

    // Instances and relays

    pub async fn publish(&self, instance: &str, text: &str) -> Result<()> {
        Ok(self.con().publish(format!("zmustr:to:{instance}"), text).await?)
    }

    pub async fn subscribe(&self) -> Result<redis::aio::PubSub> {
        let mut pubsub = self.client.get_async_pubsub().await?;
        pubsub.subscribe(format!("zmustr:to:{}", self.instance)).await?;
        Ok(pubsub)
    }

    /// Reports this instance as alive for a game and returns everybody who is.
    /// Kept per game, since a new game reaches the instances one by one.
    pub async fn beat(&self, game: &str) -> Result<Vec<String>> {
        let (now, key) = (now_ms(), key(game, "instances"));
        let (alive,): (Vec<String>,) = redis::pipe()
            .zadd(&key, &self.instance, now)
            .ignore()
            .zrembyscore(&key, 0, now.saturating_sub(INSTANCE_MS))
            .ignore()
            .zrange(&key, 0, -1)
            .query_async(&mut self.con())
            .await?;
        Ok(alive)
    }

    pub async fn stop_beating(&self, game: &str) -> Result<()> {
        Ok(self.con().zrem(key(game, "instances"), &self.instance).await?)
    }

    pub async fn report_relay(&self, relay: &Relay) -> Result<()> {
        let text = json(&(relay, now_ms()));
        Ok(self.con().hset("zmustr:relays", &relay.id, text).await?)
    }

    pub async fn relays(&self) -> Result<Vec<Relay>> {
        let found: HashMap<String, String> = self.con().hgetall("zmustr:relays").await?;
        let oldest = now_ms().saturating_sub(RELAY_MS);
        let mut alive = Vec::new();
        for (id, text) in found {
            match read::<(Relay, u64)>(Some(text)) {
                Some((relay, seen)) if seen >= oldest => alive.push(relay),
                _ => self.con().hdel("zmustr:relays", id).await?,
            }
        }
        alive.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(alive)
    }

    // Limits

    /// True the first time only.
    pub async fn use_once(&self, name: &str, ttl: Duration) -> Result<bool> {
        let set: Option<String> = redis::cmd("SET")
            .arg(format!("zmustr:once:{name}"))
            .arg(1)
            .arg("NX")
            .arg("PX")
            .arg(ttl.as_millis() as u64)
            .query_async(&mut self.con())
            .await?;
        Ok(set.is_some())
    }

    /// Counts one more and returns the total inside the window.
    pub async fn count(&self, name: &str, window: Duration) -> Result<u64> {
        let mut call = COUNT.key(format!("zmustr:count:{name}"));
        Ok(call.arg(window.as_secs().max(1)).invoke_async(&mut self.con()).await?)
    }
}

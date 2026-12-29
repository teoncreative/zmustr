//! What players can do: search, gather in lobbies, play and leave. Every step
//! changes Redis first and tells the players afterwards.

use crate::{
    app::{App, down},
    games::{Game, Queue, Topology},
    matcher::{Group, Seat, Ticket},
    protocol::*,
    relay,
    store::{Committed, Lobby, LobbyChange, MatchRecord, now_ms, split_of},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::{collections::BTreeMap, time::Duration};

/// Who is asking.
#[derive(Clone, Copy)]
pub struct Caller<'a> {
    pub app: &'a App,
    pub game: &'a Game,
    pub player: &'a str,
    pub build: &'a str,
}

type Done = Result<(), Code>;

/// A match can only fail while its players are still connecting.
const CONNECTING_MS: u64 = 60_000;
/// Peers bind to the relay right away, and again when somebody comes back.
const RELAY_TOKEN_S: u64 = 120;
/// Unlike each other when read aloud or typed.
const CODE_LETTERS: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

fn new_id() -> String {
    URL_SAFE_NO_PAD.encode(rand::random::<[u8; 12]>())
}

fn lobby_code(length: u32) -> String {
    let letter = |_| CODE_LETTERS[rand::random_range(0..CODE_LETTERS.len())] as char;
    (0..length).map(letter).collect()
}

/// The same tiebreak as znet's `p2p::IsInitiator`.
pub fn is_initiator(punch_id: u64, own: &str, peer: &str) -> bool {
    (punch_id & 1 == 0) == (own < peer)
}

/// Offers for every pair that has to connect, or only those around one player.
fn offers(
    app: &App,
    game: &Game,
    record: &MatchRecord,
    found: &BTreeMap<String, Gathering>,
    around: Option<&str>,
) -> BTreeMap<String, Vec<Offer>> {
    let players: Vec<&str> = record.info.players.iter().map(|p| p.player.as_str()).collect();
    let mut offers: BTreeMap<String, Vec<Offer>> = BTreeMap::new();
    let region = found.get(&record.info.host).map_or("", |g| g.region.as_str());
    let relays = app.relays.load();
    let relay = relay::choose(&relays, region).filter(|_| game.relay.enabled);
    let expires = (now_ms() / 1000 + RELAY_TOKEN_S) as u32;
    for (i, &a) in players.iter().enumerate() {
        for &b in &players[i + 1..] {
            let star = record.topology == Topology::Star;
            if star && a != record.info.host && b != record.info.host {
                continue;
            }
            if around.is_some_and(|p| p != a && p != b)
                || !found.contains_key(a)
                || !found.contains_key(b)
            {
                continue;
            }
            let punch_id: u64 = rand::random();
            let mut tickets = match (relay, &app.secrets.relay_keys) {
                (Some(relay), Some(keys)) => {
                    relay::tickets(keys, relay, game.relay.max_kbps_per_pair, expires).map(Some)
                }
                _ => [None, None],
            };
            for (side, (own, peer)) in [(a, b), (b, a)].into_iter().enumerate() {
                offers.entry(own.to_string()).or_default().push(Offer {
                    peer: peer.to_string(),
                    punch_id: format!("{punch_id:016x}"),
                    initiator: is_initiator(punch_id, own, peer),
                    candidates: found[peer].candidates.clone(),
                    nat: found[peer].nat,
                    relay: tickets[side].take(),
                });
            }
        }
    }
    offers
}

fn names(players: &[String]) -> Vec<&str> {
    players.iter().map(String::as_str).collect()
}

fn seats(party: &[Seat]) -> Vec<&str> {
    party.iter().map(|s| s.player.as_str()).collect()
}

async fn gathered(
    app: &App,
    game: &str,
    players: &[String],
) -> Result<BTreeMap<String, Gathering>, Code> {
    let found = app.store.gatherings(game, &names(players)).await.map_err(down)?;
    Ok(players.iter().cloned().zip(found).collect())
}

/// What a new match is made of.
pub struct Plan {
    pub queue: String,
    pub topology: Topology,
    pub attributes: Attributes,
    pub tickets: Vec<Ticket>,
    pub players: Vec<Roster>,
}

impl Plan {
    pub fn from_group(queue: &Queue, name: &str, group: Group, tickets: &[Ticket]) -> Self {
        let mut players = Vec::new();
        for (&index, &team) in group.tickets.iter().zip(&group.teams) {
            for seat in &tickets[index].party {
                players.push(Roster { player: seat.player.clone(), team, data: seat.data.clone() });
            }
        }
        Self {
            queue: name.to_string(),
            topology: queue.topology,
            attributes: group.attributes,
            tickets: group.tickets.iter().map(|&i| tickets[i].clone()).collect(),
            players,
        }
    }
}

/// Puts the players into a match and introduces them. `split` is the queue they
/// come from, none for a lobby.
pub async fn start_match(
    app: &App,
    game: &Game,
    plan: Plan,
    split: Option<&str>,
) -> Result<Committed, Code> {
    let players: Vec<String> = plan.players.iter().map(|p| p.player.clone()).collect();
    let found = gathered(app, &game.game, &players).await?;
    // everybody has to reach the host, so not somebody only a relay can reach
    let host = players
        .iter()
        .find(|p| found[*p].nat != Nat::AddressDependent && !found[*p].candidates.is_empty())
        .unwrap_or(&players[0])
        .clone();
    let info = MatchInfo {
        r#match: new_id(),
        queue: plan.queue,
        host,
        seed: rand::random::<u32>() >> 1,
        attributes: plan.attributes,
        players: plan.players,
    };
    let record =
        MatchRecord { info, topology: plan.topology, tickets: plan.tickets, created: now_ms() };
    let committed = app.store.commit(&game.game, &record, split).await.map_err(down)?;
    if committed != Committed::Yes {
        return Ok(committed);
    }
    let mut offers = offers(app, game, &record, &found, None);
    let messages = players
        .into_iter()
        .map(|player| {
            let offers = offers.remove(&player).unwrap_or_default();
            (player, ServerMessage::Matched { info: record.info.clone(), offers })
        })
        .collect();
    app.tell(&game.game, messages).await.map_err(down)?;
    metrics::counter!("zmustr_matches_total", "game" => game.game.clone(), "queue" => record.info.queue.clone())
        .increment(1);
    for ticket in &record.tickets {
        let waited = record.created.saturating_sub(ticket.created) as f64 / 1000.0;
        metrics::histogram!("zmustr_wait_seconds", "game" => game.game.clone(), "queue" => record.info.queue.clone())
            .record(waited);
    }
    Ok(Committed::Yes)
}

/// Ends a search for the whole party.
pub async fn end_search(app: &App, game: &str, ticket: &Ticket, reason: Reason) -> Done {
    if app.store.dequeue(game, ticket).await.map_err(down)? {
        app.tell_all(game, &seats(&ticket.party), &ServerMessage::SearchEnded { reason })
            .await
            .map_err(down)?;
    }
    Ok(())
}

impl Caller<'_> {
    fn id(&self) -> &str {
        &self.game.game
    }

    // Searching

    pub async fn find(&self, queue: String, attributes: Attributes, data: String) -> Done {
        let rules = self.game.queues.get(&queue).ok_or(Code::UnknownQueue)?;
        if !valid_attributes(&attributes) || data.len() > MAX_DATA {
            return Err(Code::BadAttributes);
        }
        let named = rules.same.iter().all(|name| attributes.contains_key(name));
        let near = |name| matches!(attributes.get(name), Some(Attribute::Number(_)));
        if !named || !rules.near.keys().all(near) {
            return Err(Code::BadAttributes);
        }
        let state = self.app.store.player(self.id(), self.player).await.map_err(down)?;
        let party = match state.lobby {
            None => vec![Seat { player: self.player.to_string(), data }],
            Some(code) => {
                let (lobby, _) = self.fresh_lobby(&code).await?;
                if lobby.owner != self.player {
                    return Err(Code::NotOwner);
                }
                lobby.members
            }
        };
        if party.len() > rules.max() / rules.teams as usize {
            return Err(Code::LobbyFull);
        }
        let ticket = Ticket {
            id: new_id(),
            queue,
            build: self.build.to_string(),
            party,
            attributes,
            created: now_ms(),
            avoid: Vec::new(),
        };
        self.search(&ticket, rules).await
    }

    async fn search(&self, ticket: &Ticket, rules: &Queue) -> Done {
        search(self.app, self.game, ticket, rules).await
    }

    async fn ticket(&self) -> Result<Option<Ticket>, Code> {
        let state = self.app.store.player(self.id(), self.player).await.map_err(down)?;
        match state.ticket {
            Some(id) => self.app.store.ticket(self.id(), &id).await.map_err(down),
            None => Ok(None),
        }
    }

    pub async fn cancel(&self) -> Done {
        let ticket = self.ticket().await?.ok_or(Code::NotSearching)?;
        end_search(self.app, self.id(), &ticket, Reason::Cancelled).await
    }

    // Lobbies

    fn info(&self, lobby: &Lobby, searching: bool) -> LobbyInfo {
        let member = |s: &Seat| LobbyMember { player: s.player.clone(), data: s.data.clone() };
        LobbyInfo {
            code: lobby.code.clone(),
            owner: lobby.owner.clone(),
            max_players: lobby.max_players,
            attributes: lobby.attributes.clone(),
            members: lobby.members.iter().map(member).collect(),
            searching,
        }
    }

    async fn show(&self, lobby: &Lobby) -> Done {
        let owner = self.app.store.player(self.id(), &lobby.owner).await.map_err(down)?;
        let message = ServerMessage::Lobby(self.info(lobby, owner.ticket.is_some()));
        self.app.tell_all(self.id(), &seats(&lobby.members), &message).await.map_err(down)
    }

    /// Reads a lobby, without the members who are gone for good. Normally they
    /// left it, but not if their instance went down with them.
    async fn fresh_lobby(&self, code: &str) -> Result<(Lobby, String), Code> {
        for _ in 0..8 {
            let found = self.app.store.lobby(self.id(), code).await.map_err(down)?;
            let (lobby, text) = found.ok_or(Code::NoSuchLobby)?;
            let members = seats(&lobby.members);
            let presences = self.app.store.presences(self.id(), &members).await.map_err(down)?;
            let gone: Vec<String> = lobby
                .members
                .iter()
                .zip(presences)
                .filter(|(_, p)| *p == crate::store::Presence::Gone)
                .map(|(s, _)| s.player.clone())
                .collect();
            if gone.is_empty() {
                return Ok((lobby, text));
            }
            let after = without(&lobby, &gone);
            let left = names(&gone);
            let change = self
                .app
                .store
                .change_lobby(self.id(), code, Some(&text), after.as_ref(), &left, false)
                .await;
            if let (LobbyChange::Done, Some(after)) = (change.map_err(down)?, after) {
                self.show(&after).await?;
            }
        }
        Err(Code::Unavailable)
    }

    async fn own_lobby(&self) -> Result<(Lobby, String), Code> {
        let state = self.app.store.player(self.id(), self.player).await.map_err(down)?;
        let code = state.lobby.ok_or(Code::NotInLobby)?;
        self.fresh_lobby(&code)
            .await
            .map_err(|e| if e == Code::NoSuchLobby { Code::NotInLobby } else { e })
    }

    /// Applies a change to the lobby this player is in, again if somebody else
    /// got in between.
    async fn change(&self, edit: impl Fn(&mut Lobby) -> Done) -> Result<Lobby, Code> {
        for _ in 0..8 {
            let (mut lobby, text) = self.own_lobby().await?;
            edit(&mut lobby)?;
            let code = lobby.code.clone();
            let change = self
                .app
                .store
                .change_lobby(self.id(), &code, Some(&text), Some(&lobby), &[], false)
                .await;
            if change.map_err(down)? == LobbyChange::Done {
                self.show(&lobby).await?;
                return Ok(lobby);
            }
        }
        Err(Code::Unavailable)
    }

    pub async fn create_lobby(
        &self,
        attributes: Attributes,
        data: String,
        max: Option<u32>,
    ) -> Done {
        let rules = &self.game.lobbies;
        if !rules.enabled {
            return Err(Code::LobbiesOff);
        }
        if !valid_attributes(&attributes) || data.len() > MAX_DATA {
            return Err(Code::BadAttributes);
        }
        let mut lobby = Lobby {
            code: String::new(),
            build: self.build.to_string(),
            owner: self.player.to_string(),
            max_players: max.unwrap_or(rules.max_players).clamp(2, rules.max_players),
            attributes,
            members: vec![Seat { player: self.player.to_string(), data }],
        };
        for _ in 0..8 {
            lobby.code = lobby_code(rules.code_length);
            let players = [self.player];
            let change = self
                .app
                .store
                .change_lobby(self.id(), &lobby.code, None, Some(&lobby), &players, true)
                .await;
            match change.map_err(down)? {
                LobbyChange::Done => return self.show(&lobby).await,
                LobbyChange::Busy => return Err(Code::AlreadyInLobby),
                LobbyChange::Conflict => {}
            }
        }
        Err(Code::Unavailable)
    }

    pub async fn join_lobby(&self, code: &str, data: String) -> Done {
        let code = code.trim().to_uppercase();
        if data.len() > MAX_DATA {
            return Err(Code::BadAttributes);
        }
        // codes are short, so guessing them has to be slow
        let name = format!("join:{}:{}", self.id(), self.player);
        let tries = self.app.store.count(&name, Duration::from_secs(60)).await;
        if tries.map_err(down)? > 20 || !code.bytes().all(|b| CODE_LETTERS.contains(&b)) {
            return Err(Code::NoSuchLobby);
        }
        for _ in 0..8 {
            let (mut lobby, text) = self.fresh_lobby(&code).await?;
            if lobby.build != self.build {
                return Err(Code::NoSuchLobby);
            }
            if lobby.members.len() >= lobby.max_players as usize {
                return Err(Code::LobbyFull);
            }
            lobby.members.push(Seat { player: self.player.to_string(), data: data.clone() });
            let players = [self.player];
            let change = self
                .app
                .store
                .change_lobby(self.id(), &code, Some(&text), Some(&lobby), &players, true)
                .await;
            match change.map_err(down)? {
                LobbyChange::Done => {
                    self.stop_party_search(&lobby.owner).await?;
                    return self.show(&lobby).await;
                }
                LobbyChange::Busy => return Err(Code::AlreadyInLobby),
                LobbyChange::Conflict => {}
            }
        }
        Err(Code::Unavailable)
    }

    /// A party that changed has to search again.
    async fn stop_party_search(&self, member: &str) -> Done {
        let state = self.app.store.player(self.id(), member).await.map_err(down)?;
        if let Some(id) = state.ticket
            && let Some(ticket) = self.app.store.ticket(self.id(), &id).await.map_err(down)?
        {
            end_search(self.app, self.id(), &ticket, Reason::PartyChanged).await?;
        }
        Ok(())
    }

    async fn remove(&self, player: &str, reason: Reason, only_owner: bool) -> Done {
        for _ in 0..8 {
            let (lobby, text) = self.own_lobby().await?;
            if only_owner && lobby.owner != self.player {
                return Err(Code::NotOwner);
            }
            if !lobby.members.iter().any(|s| s.player == player) {
                return Err(Code::NotInLobby);
            }
            let after = without(&lobby, &[player.to_string()]);
            let change = self
                .app
                .store
                .change_lobby(self.id(), &lobby.code, Some(&text), after.as_ref(), &[player], false)
                .await;
            if change.map_err(down)? != LobbyChange::Done {
                continue;
            }
            self.stop_party_search(player).await?;
            let told = ServerMessage::LobbyEnded { reason };
            self.app.tell_all(self.id(), &[player], &told).await.map_err(down)?;
            return match after {
                Some(lobby) => self.show(&lobby).await,
                None => Ok(()),
            };
        }
        Err(Code::Unavailable)
    }

    pub async fn leave_lobby(&self) -> Done {
        self.remove(self.player, Reason::Left, false).await
    }

    pub async fn kick(&self, player: &str) -> Done {
        if player == self.player {
            return Err(Code::NotInLobby);
        }
        self.remove(player, Reason::Kicked, true).await
    }

    pub async fn set_lobby(&self, attributes: Attributes) -> Done {
        if !valid_attributes(&attributes) {
            return Err(Code::BadAttributes);
        }
        let edit = |lobby: &mut Lobby| {
            if lobby.owner != self.player {
                return Err(Code::NotOwner);
            }
            lobby.attributes = attributes.clone();
            Ok(())
        };
        self.change(edit).await.map(|_| ())
    }

    pub async fn set_data(&self, data: String) -> Done {
        if data.len() > MAX_DATA {
            return Err(Code::BadAttributes);
        }
        let edit = |lobby: &mut Lobby| {
            for seat in lobby.members.iter_mut().filter(|s| s.player == self.player) {
                seat.data = data.clone();
            }
            Ok(())
        };
        self.change(edit).await.map(|_| ())
    }

    pub async fn start_lobby(&self) -> Done {
        let (lobby, _) = self.own_lobby().await?;
        if lobby.owner != self.player {
            return Err(Code::NotOwner);
        }
        if lobby.members.len() < 2 {
            return Err(Code::TooFewPlayers);
        }
        let roster = |s: &Seat| Roster { player: s.player.clone(), team: 0, data: s.data.clone() };
        let plan = Plan {
            queue: String::new(),
            topology: self.game.lobbies.topology,
            attributes: lobby.attributes.clone(),
            tickets: Vec::new(),
            players: lobby.members.iter().map(roster).collect(),
        };
        match start_match(self.app, self.game, plan, None).await? {
            Committed::Yes => Ok(()),
            _ => Err(Code::AlreadyInMatch),
        }
    }

    // Matches

    async fn current_match(&self, id: &str) -> Result<MatchRecord, Code> {
        let state = self.app.store.player(self.id(), self.player).await.map_err(down)?;
        if state.r#match.as_deref() != Some(id) {
            return Err(Code::NotInMatch);
        }
        self.app.store.match_record(self.id(), id).await.map_err(down)?.ok_or(Code::NotInMatch)
    }

    pub async fn report(&self, id: &str, peer: &str, path: Path) -> Done {
        let record = self.current_match(id).await?;
        if !record.info.players.iter().any(|p| p.player == peer) || peer == self.player {
            return Err(Code::NotInMatch);
        }
        let label = match path {
            Path::Direct => "direct",
            Path::Relayed => "relayed",
            Path::Failed => "failed",
        };
        metrics::counter!("zmustr_paths_total", "game" => self.id().to_string(), "path" => label)
            .increment(1);
        let young = now_ms().saturating_sub(record.created) < CONNECTING_MS;
        if path == Path::Failed
            && young
            && self.app.store.end_match(self.id(), &record.info).await.map_err(down)?
        {
            self.search_again(&record, peer).await?;
        }
        Ok(())
    }

    /// Everybody keeps their place in the queue, and the two that could not
    /// reach each other are kept apart.
    async fn search_again(&self, record: &MatchRecord, peer: &str) -> Done {
        let players: Vec<&str> = record.info.players.iter().map(|p| p.player.as_str()).collect();
        let ended = ServerMessage::MatchEnded {
            r#match: record.info.r#match.clone(),
            reason: Reason::ConnectionFailed,
        };
        self.app.tell_all(self.id(), &players, &ended).await.map_err(down)?;
        let Some(rules) = self.game.queues.get(&record.info.queue) else {
            return Ok(());
        };
        for ticket in &record.tickets {
            let mut ticket = Ticket { id: new_id(), ..ticket.clone() };
            for (one, other) in [(self.player, peer), (peer, self.player)] {
                if ticket.party.iter().any(|s| s.player == one) {
                    ticket.avoid.push(other.to_string());
                }
            }
            // somebody who already does something else simply is not in it
            if let Err(code) = self.search(&ticket, rules).await {
                tracing::debug!(?code, "a ticket did not go back into the queue");
            }
        }
        Ok(())
    }

    /// Fresh offers for this player and everybody it plays with.
    pub async fn rejoin(&self, id: &str, peers: &[String]) -> Done {
        let record = self.current_match(id).await?;
        let inside = self.app.store.inside(self.id(), id).await.map_err(down)?;
        let found = gathered(self.app, self.id(), &inside).await?;
        let wanted = |player: &String| peers.is_empty() || peers.contains(player);
        let messages = offers(self.app, self.game, &record, &found, Some(self.player))
            .into_iter()
            .map(|(player, mut offers)| {
                // each pair has this player on one side
                offers.retain(|o| wanted(if player == self.player { &o.peer } else { &player }));
                (player, offers)
            })
            .filter(|(_, offers)| !offers.is_empty())
            .map(|(player, offers)| {
                (player, ServerMessage::Offers { r#match: id.to_string(), offers })
            })
            .collect();
        self.app.tell(self.id(), messages).await.map_err(down)
    }

    pub async fn leave_match(&self) -> Done {
        let state = self.app.store.player(self.id(), self.player).await.map_err(down)?;
        let id = state.r#match.ok_or(Code::NotInMatch)?;
        self.app.store.leave_match(self.id(), &id, self.player).await.map_err(down)?;
        let left = ServerMessage::MatchEnded { r#match: id, reason: Reason::Left };
        self.app.tell_all(self.id(), &[self.player], &left).await.map_err(down)
    }

    pub async fn finish_match(&self, id: &str, result: serde_json::Value) -> Done {
        let record = self.current_match(id).await?;
        if record.info.host != self.player {
            return Err(Code::NotHost);
        }
        let inside = self.app.store.inside(self.id(), id).await.map_err(down)?;
        if !self.app.store.end_match(self.id(), &record.info).await.map_err(down)? {
            return Err(Code::NotInMatch);
        }
        let keep = self.game.queues.get(&record.info.queue).is_some_and(|q| q.history);
        if let (true, Some(db)) = (keep, &self.app.db) {
            db.finished(self.id(), &record, &result).await.map_err(down)?;
        }
        let ended = ServerMessage::MatchEnded { r#match: id.to_string(), reason: Reason::Finished };
        self.app.tell_all(self.id(), &names(&inside), &ended).await.map_err(down)
    }

    // Coming and going

    /// What a returning player was in the middle of. The match only if its place was `kept`
    /// and somebody is left to play with, or it would stand in the way of the next one.
    pub async fn welcome(&self, kept: bool) -> Result<ServerMessage, Code> {
        let store = &self.app.store;
        let state = store.player(self.id(), self.player).await.map_err(down)?;
        let searching = match state.ticket {
            Some(id) => store.ticket(self.id(), &id).await.map_err(down)?.map(|t| t.queue),
            None => None,
        };
        let lobby = match &state.lobby {
            Some(code) => match self.fresh_lobby(code).await {
                Ok((lobby, _)) => {
                    let owner = store.player(self.id(), &lobby.owner).await.map_err(down)?;
                    Some(self.info(&lobby, owner.ticket.is_some()))
                }
                Err(Code::NoSuchLobby) => None,
                Err(code) => return Err(code),
            },
            None => None,
        };
        let r#match = match &state.r#match {
            Some(id) if kept && self.has_company(id).await? => {
                store.match_record(self.id(), id).await.map_err(down)?.map(|r| r.info)
            }
            Some(id) => {
                store.leave_match(self.id(), id, self.player).await.map_err(down)?;
                None
            }
            None => None,
        };
        Ok(ServerMessage::Welcome {
            player: self.player.to_string(),
            reflectors: relay::reflectors(&self.app.relays.load(), ""),
            searching,
            lobby,
            r#match,
        })
    }

    /// Whether anybody else is in the match, or may still come back to it.
    async fn has_company(&self, id: &str) -> Result<bool, Code> {
        let inside = self.app.store.inside(self.id(), id).await.map_err(down)?;
        let others: Vec<&String> = inside.iter().filter(|p| *p != self.player).collect();
        self.app.store.any_place(self.id(), &others).await.map_err(down)
    }

    /// The player did not come back in time. A match stays open longer for a rejoin.
    pub async fn give_up(&self) -> Done {
        if let Some(ticket) = self.ticket().await? {
            end_search(self.app, self.id(), &ticket, Reason::PartyChanged).await?;
        }
        match self.leave_lobby().await {
            Err(Code::NotInLobby) => Ok(()),
            other => other,
        }
    }
}

/// Queues a ticket and tells its party.
async fn search(app: &App, game: &Game, ticket: &Ticket, rules: &Queue) -> Done {
    // outlives the search, which the matcher ends
    let ttl = u64::from(rules.timeout) + 120;
    app.store.enqueue(&game.game, ticket, ttl).await.map_err(down)?.map_err(|busy| {
        if busy == "match" { Code::AlreadyInMatch } else { Code::AlreadySearching }
    })?;
    let party = seats(&ticket.party);
    let message =
        ServerMessage::Searching { ticket: ticket.id.clone(), queue: ticket.queue.clone() };
    app.tell_all(&game.game, &party, &message).await.map_err(down)
}

/// The lobby after some members left. The next in line owns it, and none is left
/// once it is empty.
fn without(lobby: &Lobby, players: &[String]) -> Option<Lobby> {
    let mut lobby = lobby.clone();
    lobby.members.retain(|s| !players.contains(&s.player));
    let first = lobby.members.first()?.player.clone();
    if players.contains(&lobby.owner) {
        lobby.owner = first;
    }
    Some(lobby)
}

/// The queue a ticket waits in.
pub fn split(ticket: &Ticket) -> String {
    split_of(&ticket.queue, &ticket.build)
}

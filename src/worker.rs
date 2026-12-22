//! Background work: forming matches, passing on messages from other instances
//! and keeping an eye on relays and game files.

use crate::{
    app::App,
    flow::{self, Plan},
    games::Game,
    matcher::{self, Ticket},
    protocol::Reason,
    store::{Committed, Presence, now_ms},
};
use anyhow::Result;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

/// Beyond this a queue is not shorter, only the newest wait to be looked at.
const LONGEST_QUEUE: usize = 50_000;
/// Tickets checked for lost players and lost patience in one round.
const CHECKED_PER_ROUND: usize = 500;
const AWAY_FOR: Duration = Duration::from_secs(1);

pub fn spawn(app: &Arc<App>) {
    let (a, b, c, d) = (app.clone(), app.clone(), app.clone(), app.clone());
    tokio::spawn(async move { d.stopping.clone().run_until_cancelled(look_up_relays(&d)).await });
    tokio::spawn(async move { a.stopping.clone().run_until_cancelled(listen(&a)).await });
    tokio::spawn(async move { b.stopping.clone().run_until_cancelled(housekeeping(&b)).await });
    tokio::spawn(async move {
        let mut matcher = Matcher::default();
        let stopping = c.stopping.clone();
        while !stopping.is_cancelled() {
            matcher.round(&c).await;
            tokio::time::sleep(Duration::from_millis(c.config.tuning.match_every_ms)).await;
        }
        // hand the queues over now instead of when the leases run out
        for (game, split) in matcher.held {
            c.store.unlease(&game, &split).await.ok();
        }
    });
}

async fn listen(app: &App) {
    loop {
        match app.store.subscribe().await {
            Ok(pubsub) => {
                let mut messages = pubsub.into_on_message();
                while let Some(message) = messages.next().await {
                    if let Ok(text) = message.get_payload::<String>() {
                        app.receive(&text);
                    }
                }
                tracing::warn!("lost the message channel, subscribing again");
            }
            Err(error) => tracing::error!("cannot subscribe: {error:#}"),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Configured relays can have a name whose address changes.
async fn look_up_relays(app: &App) {
    if app.config.relays.iter().all(|r| r.address.parse::<std::net::SocketAddr>().is_ok()) {
        return;
    }
    loop {
        let before = app.fixed_relays.load_full();
        let mut found = Vec::new();
        for relay in &app.config.relays {
            match relay
                .resolve()
                .await
                .or_else(|| before.iter().find(|b| b.id == relay.id).cloned())
            {
                Some(relay) => found.push(relay),
                None => tracing::warn!("relay {}: {} cannot be looked up", relay.id, relay.address),
            }
        }
        let all = found.len() == app.config.relays.len();
        app.fixed_relays.store(Arc::new(found));
        tokio::time::sleep(Duration::from_secs(if all { 60 } else { 5 })).await;
    }
}

async fn housekeeping(app: &App) {
    let mut stamp = app.games.stamp();
    loop {
        let mut peers = HashMap::new();
        for game in app.games.all() {
            match app.store.beat(&game.game).await {
                Ok(alive) => drop(peers.insert(game.game.clone(), alive)),
                Err(error) => tracing::error!("cannot report as alive: {error:#}"),
            }
        }
        app.peers.store(Arc::new(peers));
        match app.store.relays().await {
            Ok(mut relays) => {
                let known: HashSet<_> = relays.iter().map(|r| r.id.clone()).collect();
                let fixed = app.fixed_relays.load();
                relays.extend(fixed.iter().filter(|r| !known.contains(&r.id)).cloned());
                metrics::gauge!("zmustr_relays").set(relays.len() as f64);
                app.relays.store(Arc::new(relays));
            }
            Err(error) => tracing::error!("cannot read the relays: {error:#}"),
        }
        let now = app.games.stamp();
        if now != stamp {
            stamp = now;
            match app.games.reload() {
                Ok(problems) => {
                    tracing::info!(games = app.games.all().len(), "read the games again");
                    problems.iter().for_each(|p| tracing::error!("kept the old version of {p}"));
                    metrics::gauge!("zmustr_broken_games").set(problems.len() as f64);
                }
                Err(error) => tracing::error!("cannot read the games: {error:#}"),
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Gives every queue to the instance that hashes highest with it. All of them
/// come to the same answer, and one that leaves only moves its own queues.
fn responsible(own: &str, alive: &[String], queue: &(String, String)) -> bool {
    let score = |instance: &str| {
        let text = format!("{instance}\0{}\0{}", queue.0, queue.1);
        (<[u8; 32]>::from(Sha256::digest(text)), instance.to_string())
    };
    let own_score = score(own);
    alive.iter().all(|other| score(other) <= own_score)
}

#[derive(Default)]
struct Matcher {
    held: HashSet<(String, String)>,
    known: HashMap<(String, String), Known>,
    turn: usize,
}

impl Matcher {
    /// One look at every queue this instance is responsible for.
    async fn round(&mut self, app: &App) {
        self.turn = self.turn.wrapping_add(1);
        let (peers, mut mine) = (app.peers.load(), HashSet::new());
        for game in app.games.all() {
            let id = &game.game;
            let splits = match app.store.splits(id).await {
                Ok(splits) => splits,
                Err(error) => return tracing::error!("cannot read the queues: {error:#}"),
            };
            for split in splits {
                let name = (id.clone(), split);
                let alive = peers.get(id).map_or(&[][..], Vec::as_slice);
                if !responsible(&app.store.instance, alive, &name) {
                    if self.held.contains(&name) {
                        app.store.unlease(id, &name.1).await.ok();
                    }
                    continue;
                }
                // two instances may disagree about who is alive, the lease does not
                match app.store.lease(id, &name.1).await {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => return tracing::error!("cannot lease a queue: {error:#}"),
                }
                if let Err(error) = self.queue(app, &game, &name.1).await {
                    tracing::error!(game = id, split = name.1, "matching failed: {error:#}");
                }
                mine.insert(name);
            }
        }
        self.known.retain(|name, _| mine.contains(name));
        self.held = mine;
    }

    async fn queue(&mut self, app: &App, game: &Game, split: &str) -> Result<()> {
        let id = &game.game;
        let name = split.split_once('/').map_or(split, |(q, _)| q);
        let ids = app.store.oldest(id, split, LONGEST_QUEUE).await?;
        metrics::gauge!("zmustr_waiting", "game" => id.clone(), "queue" => name.to_string())
            .set(ids.len() as f64);
        if ids.is_empty() {
            return app.store.forget_empty(id, split).await;
        }
        let queue = self.known.entry((id.clone(), split.to_string())).or_default();
        queue.update(app, id, split, &ids).await?;
        let tickets: Vec<Ticket> =
            ids.iter().filter_map(|id| queue.tickets.get(id)).cloned().collect();
        let Some(rules) = game.queues.get(name) else {
            for ticket in &tickets {
                flow::end_search(app, id, ticket, Reason::Expired).await.ok();
            }
            return Ok(());
        };

        // everybody gets looked after once in a while
        let slices = tickets.len().div_ceil(CHECKED_PER_ROUND);
        let slice = tickets.chunks(CHECKED_PER_ROUND).nth(self.turn % slices).unwrap_or_default();
        let (now, patience) = (now_ms(), u64::from(rules.timeout) * 1000);
        for (ticket, state) in slice.iter().zip(party_states(app, id, slice).await?) {
            if state == Presence::Gone {
                flow::end_search(app, id, ticket, Reason::PartyChanged).await.ok();
            } else if now.saturating_sub(ticket.created) > patience {
                flow::end_search(app, id, ticket, Reason::Expired).await.ok();
            }
        }

        queue.away.retain(|_, since| since.elapsed() < AWAY_FOR);
        let ready: Vec<Ticket> =
            tickets.into_iter().filter(|t| !queue.away.contains_key(&t.id)).collect();
        for group in matcher::form(rules, &ready, now, app.config.tuning.match_effort) {
            let picked: Vec<Ticket> = group.tickets.iter().map(|&i| ready[i].clone()).collect();
            // whoever just lost the connection sits out until it is back
            let mut complete = true;
            for (ticket, state) in picked.iter().zip(party_states(app, id, &picked).await?) {
                if !matches!(state, Presence::Here { .. }) {
                    queue.away.insert(ticket.id.clone(), Instant::now());
                    complete = false;
                }
            }
            if !complete {
                continue;
            }
            let plan = Plan::from_group(rules, name, group, &ready);
            match flow::start_match(app, game, plan, Some(split)).await {
                Ok(Committed::LostLease) => break,
                Ok(_) => {}
                Err(code) => anyhow::bail!("a match could not start: {code:?}"),
            }
        }
        Ok(())
    }
}

/// What one instance remembers about a queue it matches.
#[derive(Default)]
struct Known {
    /// Tickets never change, so each is read once.
    tickets: HashMap<String, Ticket>,
    /// Tickets with somebody who was not connected when picked.
    away: HashMap<String, Instant>,
}

impl Known {
    async fn update(&mut self, app: &App, game: &str, split: &str, ids: &[String]) -> Result<()> {
        let current: HashSet<&String> = ids.iter().collect();
        self.tickets.retain(|id, _| current.contains(id));
        let missing: Vec<String> =
            ids.iter().filter(|id| !self.tickets.contains_key(*id)).cloned().collect();
        for ids in missing.chunks(CHECKED_PER_ROUND) {
            for (id, ticket) in ids.iter().zip(app.store.tickets(game, ids).await?) {
                match ticket {
                    Some(ticket) => {
                        self.tickets.insert(id.clone(), ticket);
                    }
                    None => app.store.drop_entry(game, split, id).await?,
                }
            }
        }
        Ok(())
    }
}

/// A party is as present as its least present member.
async fn party_states(app: &App, game: &str, tickets: &[Ticket]) -> Result<Vec<Presence>> {
    let players: Vec<&str> =
        tickets.iter().flat_map(|t| &t.party).map(|s| s.player.as_str()).collect();
    let mut presences = app.store.presences(game, &players).await?.into_iter();
    let worst = |a: Presence, b: Presence| match (&a, &b) {
        (Presence::Gone, _) | (Presence::Away, Presence::Here { .. }) => a,
        _ => b,
    };
    let mut state =
        |t: &Ticket| presences.by_ref().take(t.party.len()).reduce(worst).unwrap_or(Presence::Gone);
    Ok(tickets.iter().map(&mut state).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_queue_has_one_owner_and_few_move() {
        let mut alive: Vec<String> = (0..4).map(|i| format!("instance{i}")).collect();
        let queues: Vec<_> = (0..400).map(|i| ("game".to_string(), format!("q{i}"))).collect();
        let owner = |alive: &[String], queue| {
            let owners: Vec<_> = alive.iter().filter(|i| responsible(i, alive, queue)).collect();
            assert_eq!(owners.len(), 1);
            owners[0].clone()
        };
        let before: Vec<_> = queues.iter().map(|q| owner(&alive, q)).collect();
        for instance in &alive {
            let count = before.iter().filter(|o| *o == instance).count();
            assert!((60..=140).contains(&count), "{instance} has {count}");
        }
        let gone = alive.pop().unwrap();
        for (queue, before) in queues.iter().zip(before) {
            assert!(before == gone || owner(&alive, queue) == before);
        }
        assert!(responsible("alone", &[], &queues[0]));
    }
}

//! What every part of one instance shares, and how a message finds a player.

use crate::{
    config::{Config, Secrets},
    db::Db,
    games::Games,
    protocol::{Code, Reason, ServerMessage},
    relay::{self, Relay},
    store::{Presence, Store},
};
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Messages one slow client may be behind before it is cut off.
pub const OUTBOX: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
// short lived, and nearly always the large one
#[allow(clippy::large_enum_variant)]
pub enum Push {
    Send(ServerMessage),
    /// Says why and hangs up.
    Close(Reason),
}

#[derive(Serialize, Deserialize)]
struct Letter {
    connection: String,
    push: Push,
}

pub struct App {
    pub config: Config,
    pub secrets: Secrets,
    pub games: Games,
    pub store: Store,
    pub db: Option<Db>,
    pub http: reqwest::Client,
    /// Refreshed in the background.
    pub relays: ArcSwap<Vec<Relay>>,
    /// The part of them that is configured.
    pub fixed_relays: ArcSwap<Vec<Relay>>,
    /// Instances that know each game, refreshed in the background.
    pub peers: ArcSwap<HashMap<String, Vec<String>>>,
    /// Cancelled when the instance is told to stop.
    pub stopping: CancellationToken,
    connections: Mutex<HashMap<String, mpsc::Sender<Push>>>,
}

/// Redis or the database failed. The client may try again.
pub fn down(error: anyhow::Error) -> Code {
    tracing::error!("{error:#}");
    metrics::counter!("zmustr_backend_errors_total").increment(1);
    Code::Unavailable
}

impl App {
    pub fn new(
        config: Config,
        secrets: Secrets,
        games: Games,
        store: Store,
        db: Option<Db>,
    ) -> Arc<Self> {
        // names take a moment, see worker::look_up_relays
        let numeric = |r: &relay::FixedRelay| r.address.parse().ok().map(|a| r.at(a));
        let fixed: Vec<Relay> = config.relays.iter().filter_map(numeric).collect();
        let relays = ArcSwap::from_pointee(fixed.clone());
        Arc::new(Self {
            config,
            secrets,
            games,
            store,
            db,
            http: reqwest::Client::new(),
            relays,
            fixed_relays: ArcSwap::from_pointee(fixed),
            peers: ArcSwap::default(),
            stopping: CancellationToken::new(),
            connections: Mutex::default(),
        })
    }

    pub fn connected(&self) -> usize {
        self.connections.lock().unwrap().len()
    }

    /// None when the instance is full.
    pub fn open(&self, connection: &str) -> Option<mpsc::Receiver<Push>> {
        let mut connections = self.connections.lock().unwrap();
        if connections.len() >= self.config.tuning.max_connections {
            return None;
        }
        let (send, receive) = mpsc::channel(OUTBOX);
        connections.insert(connection.to_string(), send);
        metrics::gauge!("zmustr_connections").set(connections.len() as f64);
        Some(receive)
    }

    pub fn close(&self, connection: &str) {
        let mut connections = self.connections.lock().unwrap();
        connections.remove(connection);
        metrics::gauge!("zmustr_connections").set(connections.len() as f64);
    }

    /// Dropping the sender ends a connection that cannot keep up. Its player
    /// comes back and is told the current state.
    fn push_here(&self, connection: &str, push: Push) {
        let mut connections = self.connections.lock().unwrap();
        if let Some(outbox) = connections.get(connection)
            && outbox.try_send(push).is_err()
        {
            connections.remove(connection);
        }
    }

    /// What another instance published for a connection of this one.
    pub fn receive(&self, text: &str) {
        match serde_json::from_str::<Letter>(text) {
            Ok(letter) => self.push_here(&letter.connection, letter.push),
            Err(error) => tracing::warn!("unreadable message from another instance: {error}"),
        }
    }

    pub async fn push(&self, to: &Presence, push: Push) -> anyhow::Result<()> {
        let Presence::Here { instance, connection } = to else {
            return Ok(());
        };
        if *instance == self.store.instance {
            self.push_here(connection, push);
            return Ok(());
        }
        let letter = Letter { connection: connection.clone(), push };
        self.store.publish(instance, &serde_json::to_string(&letter)?).await
    }

    /// Sends each player a message. Whoever is away learns the state when coming
    /// back, so nothing is kept for them.
    pub async fn tell(
        &self,
        game: &str,
        messages: Vec<(String, ServerMessage)>,
    ) -> anyhow::Result<()> {
        let players: Vec<&str> = messages.iter().map(|(player, _)| player.as_str()).collect();
        let presences = self.store.presences(game, &players).await?;
        for (presence, (_, message)) in presences.iter().zip(messages) {
            self.push(presence, Push::Send(message)).await?;
        }
        Ok(())
    }

    pub async fn tell_all(
        &self,
        game: &str,
        players: &[&str],
        message: &ServerMessage,
    ) -> anyhow::Result<()> {
        self.tell(game, players.iter().map(|p| (p.to_string(), message.clone())).collect()).await
    }
}

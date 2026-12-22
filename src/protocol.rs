//! What clients and the service say to each other, as JSON over one WebSocket.
//! `PROTOCOL.md` describes it for people writing a client.

use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr};

/// Goes up when an older client could no longer talk to the service.
pub const PROTOCOL: u32 = 1;

pub const MAX_CANDIDATES: usize = 16;
pub const MAX_DATA: usize = 2048;
pub const MAX_ATTRIBUTES: usize = 16;

pub type Attributes = BTreeMap<String, Attribute>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Attribute {
    Flag(bool),
    Number(f64),
    Text(String),
}

impl PartialEq for Attribute {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Flag(a), Self::Flag(b)) => a == b,
            (Self::Number(a), Self::Number(b)) => a == b,
            (Self::Text(a), Self::Text(b)) => a == b,
            _ => false,
        }
    }
}

/// Where a peer can be reached. The names are znet's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateKind {
    Host,
    Reflexive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Candidate {
    pub kind: CandidateKind,
    pub address: SocketAddr,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Nat {
    #[default]
    Unknown,
    /// One public port for every destination, so a punch gets through.
    EndpointIndependent,
    /// Another port for every destination. Needs the relay most of the time.
    AddressDependent,
}

/// What `Agent::Gather` found.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gathering {
    #[serde(default)]
    pub candidates: Vec<Candidate>,
    #[serde(default)]
    pub nat: Nat,
    #[serde(default)]
    pub region: String,
}

impl Gathering {
    /// Other players are told to send packets to these addresses, so nothing
    /// that could not be a player's own passes.
    pub fn valid(&self) -> bool {
        self.candidates.len() <= MAX_CANDIDATES
            && self.region.len() <= 32
            && self.candidates.iter().all(|c| {
                let ip = c.address.ip();
                let broadcast = matches!(ip, std::net::IpAddr::V4(v4) if v4.is_broadcast());
                c.address.port() != 0 && !ip.is_unspecified() && !ip.is_multicast() && !broadcast
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Path {
    Direct,
    Relayed,
    Failed,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ClientFrame {
    /// Comes back in the answer to this message.
    #[serde(default)]
    pub id: Option<u32>,
    #[serde(flatten)]
    pub message: ClientMessage,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    /// Has to come first.
    Hello {
        token: String,
        protocol: u32,
        /// Only players with the same build meet.
        #[serde(default)]
        build: String,
    },
    /// Replaces what this player gathered before.
    Gathered(Gathering),
    /// Starts a search, alone or for the whole lobby.
    Find {
        queue: String,
        #[serde(default)]
        attributes: Attributes,
        #[serde(default)]
        data: String,
    },
    Cancel,
    CreateLobby {
        #[serde(default)]
        attributes: Attributes,
        #[serde(default)]
        data: String,
        #[serde(default)]
        max_players: Option<u32>,
    },
    JoinLobby {
        code: String,
        #[serde(default)]
        data: String,
    },
    LeaveLobby,
    /// Owner only.
    SetLobby {
        attributes: Attributes,
    },
    /// This player's own data, seen by the rest of the lobby.
    SetData {
        data: String,
    },
    /// Owner only.
    Kick {
        player: String,
    },
    /// Owner only. Turns the lobby into a match.
    StartLobby,
    /// How the connection to another player turned out.
    Report {
        r#match: String,
        peer: String,
        path: Path,
    },
    /// Asks for fresh offers after a reconnect. Send `gathered` first.
    Rejoin {
        r#match: String,
        /// Only these players, so that working connections stay. Empty for all.
        #[serde(default)]
        peers: Vec<String>,
    },
    LeaveMatch,
    /// Host only. Ends the match for everybody.
    FinishMatch {
        r#match: String,
        #[serde(default)]
        result: serde_json::Value,
    },
    Ping,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Code {
    BadMessage,
    BadToken,
    BadProtocol,
    Banned,
    TooFast,
    UnknownQueue,
    BadAttributes,
    AlreadySearching,
    AlreadyInMatch,
    AlreadyInLobby,
    NotSearching,
    NotInLobby,
    NotInMatch,
    NotOwner,
    NotHost,
    NoSuchLobby,
    LobbyFull,
    LobbiesOff,
    TooFewPlayers,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Roster {
    pub player: String,
    pub team: u32,
    pub data: String,
}

/// A place on a relay for one side of one pair.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayTicket {
    pub address: SocketAddr,
    /// Base64 without padding, URL alphabet.
    pub token: String,
}

/// Everything `Agent::Punch` needs to reach one player.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Offer {
    pub peer: String,
    /// Sixteen hex digits, since JSON numbers cannot hold it.
    pub punch_id: String,
    /// Exactly one of the two gets true.
    pub initiator: bool,
    pub candidates: Vec<Candidate>,
    pub nat: Nat,
    pub relay: Option<RelayTicket>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MatchInfo {
    pub r#match: String,
    /// Empty for a match out of a lobby.
    pub queue: String,
    pub host: String,
    /// The same for everybody, 31 bits.
    pub seed: u32,
    pub attributes: Attributes,
    pub players: Vec<Roster>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LobbyMember {
    pub player: String,
    pub data: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LobbyInfo {
    pub code: String,
    pub owner: String,
    pub max_players: u32,
    pub attributes: Attributes,
    pub members: Vec<LobbyMember>,
    pub searching: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    Cancelled,
    Expired,
    /// Somebody in the party left.
    PartyChanged,
    /// Two players could not reach each other. Everybody is searching again.
    ConnectionFailed,
    Finished,
    Kicked,
    Left,
    /// The same player connected somewhere else.
    Replaced,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Welcome {
        player: String,
        /// Probe these to learn the public address.
        reflectors: Vec<SocketAddr>,
        /// What a reconnected player was in the middle of.
        #[serde(skip_serializing_if = "Option::is_none", default)]
        searching: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        lobby: Option<LobbyInfo>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        r#match: Option<MatchInfo>,
    },
    Ok {
        id: Option<u32>,
    },
    Error {
        id: Option<u32>,
        code: Code,
    },
    Searching {
        ticket: String,
        queue: String,
    },
    SearchEnded {
        reason: Reason,
    },
    Matched {
        #[serde(flatten)]
        info: MatchInfo,
        offers: Vec<Offer>,
    },
    /// New offers inside a running match, after somebody came back.
    Offers {
        r#match: String,
        offers: Vec<Offer>,
    },
    MatchEnded {
        r#match: String,
        reason: Reason,
    },
    Lobby(LobbyInfo),
    LobbyEnded {
        reason: Reason,
    },
    Pong,
    /// The connection ends for good. Do not connect again on your own.
    Closed {
        reason: Reason,
    },
    /// This instance is going away. Connect again after the delay.
    Reconnect {
        after_ms: u32,
    },
}

pub fn valid_attributes(attributes: &Attributes) -> bool {
    attributes.len() <= MAX_ATTRIBUTES
        && attributes.iter().all(|(name, value)| {
            (1..=32).contains(&name.len())
                && match value {
                    Attribute::Text(text) => text.len() <= 64,
                    Attribute::Number(number) => number.is_finite(),
                    Attribute::Flag(_) => true,
                }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_read_with_and_without_an_id() {
        let text = r#"{"type":"find","id":7,"queue":"coop","attributes":{"map":2,"hard":true}}"#;
        let frame: ClientFrame = serde_json::from_str(text).unwrap();
        assert_eq!(frame.id, Some(7));
        assert!(matches!(frame.message, ClientMessage::Find { ref attributes, .. }
            if attributes["map"] == Attribute::Number(2.0) && attributes["hard"] == Attribute::Flag(true)));
        let frame: ClientFrame = serde_json::from_str(r#"{"type":"cancel"}"#).unwrap();
        assert!(frame.id.is_none() && matches!(frame.message, ClientMessage::Cancel));
        assert!(serde_json::from_str::<ClientFrame>(r#"{"type":"nonsense"}"#).is_err());
    }

    #[test]
    fn addresses_nobody_can_own_are_refused() {
        let with = |address: &str| Gathering {
            candidates: vec![Candidate {
                kind: CandidateKind::Reflexive,
                address: address.parse().unwrap(),
            }],
            ..Default::default()
        };
        assert!(with("93.184.216.34:4000").valid() && with("[2001:db8::1]:4000").valid());
        for bad in ["0.0.0.0:1", "224.0.0.1:5", "255.255.255.255:5", "1.2.3.4:0"] {
            assert!(!with(bad).valid(), "{bad}");
        }
    }
}

//! Whole instances against a real Redis, and Postgres where it matters. Point
//! `ZMUSTR_TEST_REDIS` and `ZMUSTR_TEST_DATABASE` at empty ones. `tests/run.sh` does.

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use ed25519_dalek::{Signer, SigningKey};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use zmustr::{
    app::App, config::*, db::Db, games::Games, keys::Keys, protocol::*, server, store::Store,
    worker,
};

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

const GAME: &str = r#"{
  "queues": {
    "duo": { "players": [2, 2], "history": true },
    "squad": { "players": [4, 4] },
    "mesh": { "players": [3, 3], "topology": "mesh" },
    "party": { "players": [3, 3] },
    "picky": { "players": [2, 2], "same": ["map"], "timeout": 2 }
  },
  "lobbies": { "max_players": 3 }
}"#;

/// One Redis database, one games folder and any number of instances.
struct World {
    redis: String,
    folder: PathBuf,
    keys: String,
    relay_keys: String,
    grace: u64,
    window: u64,
    database: Option<String>,
    steam_url: String,
}

struct Instance {
    app: Arc<App>,
    address: SocketAddr,
    server: JoinHandle<()>,
}

static NEXT_DATABASE: AtomicUsize = AtomicUsize::new(0);

impl World {
    /// None without a Redis to test against.
    async fn new() -> Option<Self> {
        let Ok(redis) = std::env::var("ZMUSTR_TEST_REDIS") else {
            eprintln!("skipped, ZMUSTR_TEST_REDIS is not set");
            return None;
        };
        let redis = format!("{redis}/{}", NEXT_DATABASE.fetch_add(1, Ordering::SeqCst));
        let client = redis::Client::open(redis.as_str()).unwrap();
        let mut con = client.get_multiplexed_async_connection().await.unwrap();
        redis::cmd("FLUSHDB").query_async::<()>(&mut con).await.unwrap();
        let folder = std::env::temp_dir().join(format!("zmustr-world-{:x}", rand::random::<u64>()));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("demo.json"), GAME).unwrap();
        Some(Self {
            redis,
            folder,
            keys: Keys::generate(1),
            relay_keys: Keys::generate(1),
            grace: 30,
            window: 120,
            database: None,
            steam_url: String::new(),
        })
    }

    async fn start(&self) -> Instance {
        let relay = |id: &str, ip: u8| zmustr::relay::FixedRelay {
            id: id.into(),
            address: format!("203.0.113.{ip}:5002"),
            region: "eu".into(),
        };
        let config = Config {
            redis: self.redis.clone(),
            relays: vec![relay("one", 1), relay("two", 2)],
            trusted_proxies: vec!["127.0.0.2/32".parse().unwrap()],
            steam_url: self.steam_url.clone(),
            tuning: Tuning {
                match_every_ms: 40,
                reconnect_grace_s: self.grace,
                rejoin_window_s: self.window,
                login_per_minute: 1000,
                ..Default::default()
            },
            ..Default::default()
        };
        let secrets = Secrets {
            keys: Keys::parse(&self.keys).unwrap(),
            relay_keys: Some(Keys::parse(&self.relay_keys).unwrap()),
            relay_password: Some("relays only".into()),
            steam: HashMap::from([("DEMO".to_string(), "publisher".to_string())]),
        };
        let name = format!("{:08x}", rand::random::<u32>());
        let store = Store::connect(&self.redis, name).await.unwrap();
        let db = match &self.database {
            Some(url) => Some(Db::connect(url).await.unwrap()),
            None => None,
        };
        let app = App::new(config, secrets, Games::load(&self.folder).unwrap(), store, db);
        worker::spawn(&app);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let service =
            server::routes(app.clone()).into_make_service_with_connect_info::<SocketAddr>();
        let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
        Instance { app, address, server }
    }
}

impl Instance {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let answer = reqwest::Client::new().post(self.url(path)).json(&body).send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap_or_default())
    }

    async fn login(&self, game: &str, key: &SigningKey) -> (u16, Value) {
        let (status, answer) = self.post("/v1/auth/challenge", json!({ "game": game })).await;
        if status != 200 {
            return (status, answer);
        }
        let challenge = answer["challenge"].as_str().unwrap();
        let signature = key.sign(format!("zmustr login\n{challenge}").as_bytes());
        let proof = json!({
            "game": game, "provider": "device", "challenge": challenge,
            "public_key": B64.encode(key.verifying_key().as_bytes()),
            "signature": B64.encode(signature.to_bytes()),
        });
        self.post("/v1/auth/login", proof).await
    }

    async fn join_as(&self, key: &SigningKey, build: &str) -> Player {
        let (status, answer) = self.login("demo", key).await;
        assert_eq!(status, 200, "{answer}");
        let mut player = Player {
            id: answer["player"].as_str().unwrap().into(),
            key: key.clone(),
            socket: connect_async(format!("ws://{}/v1/connect", self.address)).await.unwrap().0,
            welcome: Value::Null,
        };
        let hello =
            json!({"type": "hello", "token": answer["token"], "protocol": 1, "build": build});
        player.say(hello).await;
        player.welcome = player.next().await;
        player
    }

    async fn join(&self) -> Player {
        self.join_as(&SigningKey::from_bytes(&rand::random()), "1.0").await
    }

    /// Everybody gathered and connected.
    async fn players(&self, count: usize) -> Vec<Player> {
        let mut players = Vec::new();
        for i in 0..count {
            let mut player = self.join().await;
            player.gather(i as u8 + 1, "endpoint_independent").await;
            players.push(player);
        }
        players
    }
}

struct Player {
    id: String,
    key: SigningKey,
    socket: Socket,
    welcome: Value,
}

impl Player {
    async fn say(&mut self, message: Value) {
        self.socket.send(Message::text(message.to_string())).await.unwrap();
    }

    /// Gives up after a while, whatever else the service keeps sending.
    async fn try_next(&mut self) -> Option<Value> {
        let text = async {
            loop {
                match self.socket.next().await {
                    Some(Ok(Message::Text(text))) => return Some(text),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    _ => return None,
                }
            }
        };
        let text = timeout(Duration::from_secs(12), text).await.expect("an answer")?;
        Some(serde_json::from_str(&text).unwrap())
    }

    async fn next(&mut self) -> Value {
        self.try_next().await.expect("the connection is open")
    }

    /// Skips what is of no interest to a test.
    async fn wait_for(&mut self, kind: &str) -> Value {
        loop {
            let message = self.next().await;
            if message["type"] == kind {
                return message;
            }
        }
    }

    /// Sends a request and returns "ok" or the code of the error.
    async fn ask(&mut self, mut message: Value) -> String {
        let id = rand::random::<u16>();
        message["id"] = id.into();
        self.say(message).await;
        loop {
            let answer = self.next().await;
            if answer["id"] == id {
                return answer["code"].as_str().unwrap_or("ok").to_string();
            }
        }
    }

    async fn gather(&mut self, ip: u8, nat: &str) {
        let address = format!("198.51.100.{ip}:4000");
        let candidates = json!([{ "kind": "reflexive", "address": address }]);
        let found =
            json!({"type": "gathered", "nat": nat, "region": "eu", "candidates": candidates});
        assert_eq!(self.ask(found).await, "ok");
    }

    async fn find(&mut self, queue: &str) {
        assert_eq!(self.ask(json!({"type": "find", "queue": queue, "data": "hi"})).await, "ok");
    }

    fn offers(message: &Value) -> Vec<Offer> {
        serde_json::from_value(message["offers"].clone()).unwrap()
    }
}

macro_rules! world {
    () => {
        match World::new().await {
            Some(world) => world,
            None => return,
        }
    };
}

#[tokio::test(flavor = "multi_thread")]
async fn players_on_different_instances_meet() {
    let world = world!();
    let (one, two) = (world.start().await, world.start().await);
    let mut a = one.players(1).await.remove(0);
    let mut b = two.players(1).await.remove(0);
    assert_eq!(a.welcome["reflectors"], json!(["203.0.113.1:5002", "203.0.113.2:5002"]));
    a.find("duo").await;
    b.find("duo").await;
    let (at_a, at_b) = (a.wait_for("matched").await, b.wait_for("matched").await);
    for same in ["match", "seed", "host", "players"] {
        assert_eq!(at_a[same], at_b[same], "{same}");
    }
    assert_eq!(at_a["players"][0]["data"], "hi");
    let (to_b, to_a) = (Player::offers(&at_a).remove(0), Player::offers(&at_b).remove(0));
    assert_eq!((&to_b.peer, &to_a.peer), (&b.id, &a.id));
    assert_eq!(to_b.punch_id, to_a.punch_id);
    assert_ne!(to_b.initiator, to_a.initiator);
    let punch_id = u64::from_str_radix(&to_b.punch_id, 16).unwrap();
    assert_eq!(to_b.initiator, zmustr::flow::is_initiator(punch_id, &a.id, &b.id));
    let (relay_a, relay_b) = (to_b.relay.unwrap(), to_a.relay.unwrap());
    assert_eq!(relay_a.address, relay_b.address);
    let (token_a, token_b) =
        (B64.decode(relay_a.token).unwrap(), B64.decode(relay_b.token).unwrap());
    assert_eq!(token_a[2..34], token_b[2..34], "the same pairing");
    assert_ne!(token_a[34], token_b[34], "different sides");

    assert_eq!(a.ask(json!({"type": "find", "queue": "duo"})).await, "already_in_match");
    assert_eq!(b.ask(json!({"type": "leave_match"})).await, "ok");
    assert_eq!(b.ask(json!({"type": "find", "queue": "duo"})).await, "ok");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_star_only_connects_to_a_reachable_host() {
    let world = world!();
    let one = world.start().await;
    let mut players = one.players(4).await;
    players[0].gather(1, "address_dependent").await;
    let unreachable = players[0].id.clone();
    for player in &mut players {
        player.find("squad").await;
    }
    let mut links = 0;
    for player in &mut players {
        let matched = player.wait_for("matched").await;
        assert_ne!(matched["host"], unreachable);
        let offers = Player::offers(&matched);
        assert_eq!(offers.len(), if matched["host"] == player.id { 3 } else { 1 });
        links += offers.len();
    }
    assert_eq!(links, 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mesh_connects_everybody() {
    let world = world!();
    let one = world.start().await;
    let mut players = one.players(3).await;
    for player in &mut players {
        player.find("mesh").await;
    }
    for player in &mut players {
        let matched = player.wait_for("matched").await;
        let peers: HashSet<String> = Player::offers(&matched).into_iter().map(|o| o.peer).collect();
        assert!(peers.len() == 2 && !peers.contains(&player.id));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn searches_need_valid_input_and_time_out() {
    let world = world!();
    let one = world.start().await;
    let mut a = one.join().await;
    assert_eq!(a.ask(json!({"type": "find", "queue": "nope"})).await, "unknown_queue");
    assert_eq!(a.ask(json!({"type": "find", "queue": "picky"})).await, "bad_attributes");
    assert_eq!(a.ask(json!({"type": "cancel"})).await, "not_searching");
    let find = |map| json!({"type": "find", "queue": "picky", "attributes": {"map": map}});
    assert_eq!(a.ask(find(1)).await, "ok");
    assert_eq!(a.ask(find(1)).await, "already_searching");
    let mut b = one.join().await;
    assert_eq!(b.ask(find(2)).await, "ok");
    assert_eq!(a.wait_for("search_ended").await["reason"], "expired");
    assert_eq!(b.wait_for("search_ended").await["reason"], "expired");
    // different builds never meet
    let mut old = one.join_as(&SigningKey::from_bytes(&rand::random()), "0.9").await;
    old.find("duo").await;
    a.find("duo").await;
    let nothing = timeout(Duration::from_millis(500), a.wait_for("matched")).await;
    assert!(nothing.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn lobbies_fill_change_owner_and_start() {
    let world = world!();
    let (one, two) = (world.start().await, world.start().await);
    let mut a = one.players(1).await.remove(0);
    let mut b = two.players(1).await.remove(0);
    assert_eq!(a.ask(json!({"type": "create_lobby", "data": "fuse"})).await, "ok");
    assert_eq!(a.ask(json!({"type": "start_lobby"})).await, "too_few_players");
    assert_eq!(a.ask(json!({"type": "set_lobby", "attributes": {"map": 3}})).await, "ok");
    a.say(json!({"type": "set_data", "data": "echo"})).await;
    let code = loop {
        let lobby = a.wait_for("lobby").await;
        if lobby["members"][0]["data"] == "echo" {
            assert_eq!(lobby["attributes"]["map"].as_f64(), Some(3.0));
            break lobby["code"].as_str().unwrap().to_string();
        }
    };
    assert_eq!(b.ask(json!({"type": "join_lobby", "code": "ZZZZZZ"})).await, "no_such_lobby");
    let join = json!({"type": "join_lobby", "code": code.to_lowercase(), "data": "maw"});
    assert_eq!(b.ask(join.clone()).await, "ok");
    assert_eq!(b.ask(join.clone()).await, "already_in_lobby");
    assert_eq!(b.ask(json!({"type": "start_lobby"})).await, "not_owner");
    assert_eq!(b.ask(json!({"type": "kick", "player": a.id})).await, "not_owner");
    let (mut c, mut d) = (one.join().await, one.join().await);
    assert_eq!(c.ask(join.clone()).await, "ok");
    assert_eq!(d.ask(join.clone()).await, "lobby_full");
    assert_eq!(a.ask(json!({"type": "kick", "player": c.id})).await, "ok");
    assert_eq!(c.wait_for("lobby_ended").await["reason"], "kicked");

    assert_eq!(a.ask(json!({"type": "start_lobby"})).await, "ok");
    let matched = b.wait_for("matched").await;
    assert_eq!(matched["queue"], "");
    assert_eq!(matched["players"][0]["data"], "echo");
    assert_eq!(a.ask(json!({"type": "start_lobby"})).await, "already_in_match");

    // the lobby outlives the match, and the next in line gets it
    assert_eq!(a.ask(json!({"type": "leave_match"})).await, "ok");
    assert_eq!(a.ask(json!({"type": "leave_lobby"})).await, "ok");
    loop {
        let lobby = b.wait_for("lobby").await;
        if lobby["members"].as_array().unwrap().len() == 1 {
            assert_eq!(lobby["owner"], b.id);
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_party_searches_as_one() {
    let world = world!();
    let one = world.start().await;
    let mut players = one.players(3).await;
    let mut c = players.pop().unwrap();
    let mut b = players.pop().unwrap();
    let mut a = players.pop().unwrap();
    assert_eq!(a.ask(json!({"type": "create_lobby"})).await, "ok");
    a.say(json!({"type": "set_data", "data": "x"})).await;
    let code = a.wait_for("lobby").await["code"].clone();
    assert_eq!(b.ask(json!({"type": "join_lobby", "code": code})).await, "ok");
    assert_eq!(b.ask(json!({"type": "find", "queue": "party"})).await, "not_owner");
    assert_eq!(a.ask(json!({"type": "find", "queue": "party"})).await, "ok");
    assert_eq!(b.wait_for("searching").await["queue"], "party");
    // anybody can stop it, and the party can search again
    assert_eq!(b.ask(json!({"type": "cancel"})).await, "ok");
    assert_eq!(a.wait_for("search_ended").await["reason"], "cancelled");
    assert_eq!(a.ask(json!({"type": "find", "queue": "party"})).await, "ok");
    c.find("party").await;
    for player in [&mut a, &mut b, &mut c] {
        assert_eq!(player.wait_for("matched").await["players"].as_array().unwrap().len(), 3);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_connection_searches_again_without_that_player() {
    let world = world!();
    let one = world.start().await;
    let mut players = one.players(3).await;
    let mut c = players.pop().unwrap();
    let mut b = players.pop().unwrap();
    let mut a = players.pop().unwrap();
    a.find("duo").await;
    // within one millisecond nobody came first
    tokio::time::sleep(Duration::from_millis(5)).await;
    b.find("duo").await;
    let id = a.wait_for("matched").await["match"].clone();
    b.wait_for("matched").await;
    let report =
        |peer: &str| json!({"type": "report", "match": id, "peer": peer, "path": "failed"});
    assert_eq!(a.ask(report("nobody")).await, "not_in_match");
    a.say(report(&b.id)).await;
    for player in [&mut a, &mut b] {
        assert_eq!(player.wait_for("match_ended").await["reason"], "connection_failed");
        player.wait_for("searching").await;
    }
    assert!(timeout(Duration::from_millis(400), a.wait_for("matched")).await.is_err());
    c.find("duo").await;
    // whoever waited longest goes first
    let players: Vec<Value> = a.wait_for("matched").await["players"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["player"].clone())
        .collect();
    assert_eq!(players, [json!(a.id), json!(c.id)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_connection_picks_up_where_it_was() {
    let world = world!();
    let (one, two) = (world.start().await, world.start().await);
    let mut a = one.players(1).await.remove(0);
    let mut b = one.players(1).await.remove(0);
    a.find("duo").await;
    a.socket.close(None).await.ok();
    tokio::time::sleep(Duration::from_millis(100)).await;
    // nobody is matched with somebody who is away
    b.find("duo").await;
    assert!(timeout(Duration::from_millis(300), b.wait_for("matched")).await.is_err());
    let mut again = two.join_as(&a.key, "1.0").await;
    assert_eq!((again.id.as_str(), &again.welcome["searching"]), (a.id.as_str(), &json!("duo")));
    let id = again.wait_for("matched").await["match"].clone();
    b.wait_for("matched").await;

    // in a match: the other side gets new offers too
    let mut third = one.join_as(&a.key, "1.0").await;
    assert_eq!(third.welcome["match"]["match"], id);
    assert_eq!(again.wait_for("closed").await["reason"], "replaced");
    assert!(again.try_next().await.is_none());
    third.gather(77, "unknown").await;
    third.say(json!({"type": "rejoin", "match": id})).await;
    assert_eq!(Player::offers(&third.wait_for("offers").await)[0].peer, b.id);
    let offers = Player::offers(&b.wait_for("offers").await);
    assert_eq!(offers[0].candidates[0].address, "198.51.100.77:4000".parse().unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_is_held_in_a_match_the_others_left() {
    let world = world!();
    let one = world.start().await;
    let mut players = one.players(2).await;
    let mut b = players.pop().unwrap();
    let mut a = players.pop().unwrap();
    for player in [&mut a, &mut b] {
        player.find("duo").await;
    }
    a.wait_for("matched").await;
    b.wait_for("matched").await;
    // the game of a is closed in the match, and b leaves it the right way
    a.socket.close(None).await.ok();
    assert_eq!(b.ask(json!({"type": "leave_match"})).await, "ok");
    let mut again = one.join_as(&a.key, "1.0").await;
    assert_eq!(again.welcome["match"], Value::Null);
    assert_eq!(again.ask(json!({"type": "create_lobby"})).await, "ok");
    let code = again.wait_for("lobby").await["code"].clone();
    assert_eq!(b.ask(json!({"type": "join_lobby", "code": code})).await, "ok");
    assert_eq!(again.ask(json!({"type": "start_lobby"})).await, "ok");
    again.wait_for("matched").await;
    b.wait_for("matched").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_place_in_a_match_is_not_kept_forever() {
    let mut world = world!();
    world.window = 1;
    let (one, two) = (world.start().await, world.start().await);
    let mut players = one.players(2).await;
    let mut b = players.pop().unwrap();
    let mut a = players.pop().unwrap();
    for player in [&mut a, &mut b] {
        player.find("duo").await;
    }
    a.wait_for("matched").await;
    b.wait_for("matched").await;
    a.socket.close(None).await.ok();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // b did not leave, but a was away for too long. No instance has to remember that
    let mut again = two.join_as(&a.key, "1.0").await;
    assert_eq!(again.welcome["match"], Value::Null);
    assert_eq!(again.ask(json!({"type": "find", "queue": "duo"})).await, "ok");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejoin_can_name_who_is_missing() {
    let world = world!();
    let one = world.start().await;
    let mut players = one.players(3).await;
    assert_eq!(players[0].ask(json!({"type": "create_lobby"})).await, "ok");
    let code = players[0].wait_for("lobby").await["code"].clone();
    for player in &mut players[1..] {
        assert_eq!(player.ask(json!({"type": "join_lobby", "code": code})).await, "ok");
    }
    assert_eq!(players[0].ask(json!({"type": "start_lobby"})).await, "ok");
    let mut host = String::new();
    let mut id = Value::Null;
    for player in &mut players {
        let matched = player.wait_for("matched").await;
        host = matched["host"].as_str().unwrap().to_string();
        id = matched["match"].clone();
    }
    let at = players.iter().position(|p| p.id == host).unwrap();
    let mut owner = players.remove(at);
    let (mut b, mut c) = (players.remove(0), players.remove(0));
    owner.say(json!({"type": "rejoin", "match": id, "peers": [b.id]})).await;
    let peers = |message: &Value| -> Vec<String> {
        Player::offers(message).into_iter().map(|o| o.peer).collect()
    };
    assert_eq!(peers(&owner.wait_for("offers").await), [b.id.clone()]);
    assert_eq!(peers(&b.wait_for("offers").await), [host]);
    assert!(timeout(Duration::from_millis(300), c.wait_for("offers")).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_stays_away_is_let_go() {
    let mut world = world!();
    world.grace = 1;
    let one = world.start().await;
    let mut players = one.players(2).await;
    let mut b = players.pop().unwrap();
    let mut a = players.pop().unwrap();
    assert_eq!(a.ask(json!({"type": "create_lobby"})).await, "ok");
    a.say(json!({"type": "set_data", "data": "x"})).await;
    let code = a.wait_for("lobby").await["code"].clone();
    assert_eq!(b.ask(json!({"type": "join_lobby", "code": code})).await, "ok");
    assert_eq!(a.ask(json!({"type": "find", "queue": "party"})).await, "ok");
    a.socket.close(None).await.ok();
    assert_eq!(b.wait_for("search_ended").await["reason"], "party_changed");
    loop {
        if b.wait_for("lobby").await["owner"] == b.id {
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crashed_instance_loses_nobody() {
    let mut world = world!();
    world.grace = 30;
    let (one, two) = (world.start().await, world.start().await);
    // enough queues that both instances are matching some
    let mut waiting = Vec::new();
    for i in 0..12 {
        let build = format!("b{i}");
        let mut player = two.join_as(&SigningKey::from_bytes(&rand::random()), &build).await;
        player.find("duo").await;
        waiting.push((build, player));
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    // no goodbye: its leases and presence stay behind
    one.app.stopping.cancel();
    one.server.abort();
    for (build, player) in &mut waiting {
        let mut other = two.join_as(&SigningKey::from_bytes(&rand::random()), build).await;
        other.find("duo").await;
        other.wait_for("matched").await;
        player.wait_for("matched").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_game_is_one_more_file() {
    let world = world!();
    let one = world.start().await;
    let key = SigningKey::from_bytes(&rand::random());
    assert_eq!(one.login("other", &key).await.0, 404);
    std::fs::write(world.folder.join("other.json"), r#"{"queues":{"q":{"players":[2,2]}}}"#)
        .unwrap();
    std::fs::write(world.folder.join("demo.json"), "{ broken").unwrap();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if one.app.games.get("other").is_some() {
            break;
        }
    }
    let (status, other) = one.login("other", &key).await;
    assert_eq!(status, 200);
    let (status, demo) = one.login("demo", &key).await;
    assert_eq!(status, 200, "a broken file keeps the last good version");
    assert_ne!(other["player"], demo["player"], "games do not share players");
}

#[tokio::test(flavor = "multi_thread")]
async fn strangers_and_floods_are_turned_away() {
    let world = world!();
    let one = world.start().await;
    let key = SigningKey::from_bytes(&rand::random());

    // a challenge works once, and only for the game and the key it was signed with
    let (_, answer) = one.post("/v1/auth/challenge", json!({"game": "demo"})).await;
    let challenge = answer["challenge"].as_str().unwrap();
    let signed = key.sign(format!("zmustr login\n{challenge}").as_bytes());
    let proof = |key: &SigningKey| {
        json!({"game": "demo", "provider": "device", "challenge": challenge,
               "public_key": B64.encode(key.verifying_key().as_bytes()),
               "signature": B64.encode(signed.to_bytes())})
    };
    let stranger = SigningKey::from_bytes(&rand::random());
    assert_eq!(one.post("/v1/auth/login", proof(&stranger)).await.0, 401);
    assert_eq!(one.post("/v1/auth/login", proof(&key)).await.0, 200);
    assert_eq!(one.post("/v1/auth/login", proof(&key)).await.0, 401);

    let hello =
        |token: &str, protocol: u32| json!({"type": "hello", "token": token, "protocol": protocol});
    let good = one.login("demo", &key).await.1["token"].as_str().unwrap().to_string();
    for (first, code) in [
        (hello("nonsense", 1), "bad_token"),
        (hello(&good, 9), "bad_protocol"),
        (json!({"type": "cancel"}), "bad_message"),
    ] {
        let mut socket = connect_async(format!("ws://{}/v1/connect", one.address)).await.unwrap().0;
        socket.send(Message::text(first.to_string())).await.unwrap();
        let answer = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(answer.contains(code), "{answer}");
    }

    let mut noisy = one.join().await;
    let bad = json!({"type": "gathered", "candidates": [{"kind": "host", "address": "255.255.255.255:9"}]});
    assert_eq!(noisy.ask(bad).await, "bad_message");
    for _ in 0..80 {
        noisy.socket.send(Message::text(r#"{"type":"cancel"}"#)).await.ok();
    }
    let mut last = Value::Null;
    while let Some(message) = noisy.try_next().await {
        last = message;
    }
    assert_eq!(last["code"], "too_fast");
}

#[tokio::test(flavor = "multi_thread")]
async fn relays_report_themselves() {
    let world = world!();
    let one = world.start().await;
    let relay = json!({"id": "three", "address": "203.0.113.9:5002", "region": "eu"});
    assert_eq!(one.post("/v1/relays", relay.clone()).await.0, 401);
    let send = |password: &str| {
        let request = reqwest::Client::new().post(one.url("/v1/relays")).json(&relay);
        request.header("authorization", format!("Bearer {password}")).send()
    };
    assert_eq!(send("wrong").await.unwrap().status(), 401);
    assert_eq!(send("relays only").await.unwrap().status(), 204);
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if one.app.relays.load().len() == 3 {
            return;
        }
    }
    panic!("the relay never showed up");
}

#[tokio::test(flavor = "multi_thread")]
async fn steam_vouches_for_a_player() {
    use axum::{Json, Router, extract::Query, routing::get};
    let mut world = world!();
    let game = r#"{"auth":{"device":false,"steam":{"app_id":480}},"queues":{}}"#;
    std::fs::write(world.folder.join("demo.json"), game).unwrap();
    let answer = |Query(query): Query<HashMap<String, String>>| async move {
        assert_eq!((query["key"].as_str(), query["appid"].as_str()), ("publisher", "480"));
        Json(match query["ticket"].as_str() {
            "aa" => {
                json!({"response": {"params": {"result": "OK", "steamid": "7656", "ownersteamid": "7656", "vacbanned": false, "publisherbanned": false}}})
            }
            "bb" => {
                json!({"response": {"params": {"result": "OK", "steamid": "7657", "publisherbanned": true}}})
            }
            _ => json!({"response": {"error": {"errorcode": 101, "errordesc": "Invalid ticket"}}}),
        })
    };
    let steam = TcpListener::bind("127.0.0.1:0").await.unwrap();
    world.steam_url = format!("http://{}", steam.local_addr().unwrap());
    let routes = Router::new().route("/ISteamUserAuth/AuthenticateUserTicket/v1/", get(answer));
    tokio::spawn(async move { axum::serve(steam, routes).await });
    let one = world.start().await;
    let login = |ticket: &str| {
        one.post("/v1/auth/login", json!({"game": "demo", "provider": "steam", "ticket": ticket}))
    };
    let (first, second) = (login("aa").await, login("aa").await);
    assert_eq!((first.0, &first.1["player"]), (200, &second.1["player"]));
    assert_eq!(login("bb").await.0, 403);
    assert_eq!(login("cc").await.0, 401);
    assert_eq!(login("not hex").await.0, 401);
    let key = SigningKey::from_bytes(&rand::random());
    assert_eq!(one.login("demo", &key).await.0, 401, "device logins are off");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_database_keeps_bans_and_history() {
    let mut world = world!();
    let Ok(url) = std::env::var("ZMUSTR_TEST_DATABASE") else {
        eprintln!("skipped, ZMUSTR_TEST_DATABASE is not set");
        return;
    };
    world.database = Some(url.clone());
    let one = world.start().await;
    let mut players = one.players(2).await;
    let mut b = players.pop().unwrap();
    let mut a = players.pop().unwrap();
    a.find("duo").await;
    b.find("duo").await;
    let matched = a.wait_for("matched").await;
    let (id, host) = (matched["match"].clone(), matched["host"].clone());
    let finish = json!({"type": "finish_match", "match": id, "result": {"won": true}});
    let (hosting, guest) = if host == a.id { (&mut a, &mut b) } else { (&mut b, &mut a) };
    assert_eq!(guest.ask(finish.clone()).await, "not_host");
    assert_eq!(hosting.ask(finish).await, "ok");
    assert_eq!(guest.wait_for("match_ended").await["reason"], "finished");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let row: (String, bool) =
        sqlx::query_as("select queue, (result->>'won')::bool from matches where id = $1")
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row, ("duo".to_string(), true));

    let db = one.app.db.as_ref().unwrap();
    db.ban("demo", &a.id, Some(1), "cheating").await.unwrap();
    assert_eq!(one.login("demo", &a.key).await.0, 403);
    assert!(db.unban("demo", &a.id).await.unwrap());
    assert_eq!(one.login("demo", &a.key).await.0, 200);
    db.ban("demo", &a.id, Some(0), "over already").await.unwrap();
    assert_eq!(one.login("demo", &a.key).await.0, 200);
}

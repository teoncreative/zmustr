//! The outside: logging in over HTTP and one WebSocket per player.

use crate::{
    app::{App, Push, down},
    auth::{self, Proof},
    flow::Caller,
    games::Game,
    protocol::*,
    relay::Relay,
};
use axum::{
    Json, Router,
    extract::{
        ConnectInfo, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::{interval, timeout};

const MAX_MESSAGE: usize = 16 * 1024;
const HELLO_WITHIN: Duration = Duration::from_secs(5);
const HEARTBEAT: Duration = Duration::from_secs(10);
/// Missed heartbeats after which a connection counts as dead.
const SILENT_FOR: Duration = Duration::from_secs(25);

pub fn routes(app: Arc<App>) -> Router {
    Router::new()
        .route("/v1/auth/challenge", post(challenge))
        .route("/v1/auth/login", post(login))
        .route("/v1/connect", get(connect))
        .route("/v1/relays", post(report_relay))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_MESSAGE))
        .with_state(app)
}

/// For the load balancer: false while Redis is away or the instance stops.
async fn ready(State(app): State<Arc<App>>) -> StatusCode {
    let answers = timeout(Duration::from_secs(1), app.store.ping()).await;
    let fine = !app.stopping.is_cancelled() && matches!(answers, Ok(Ok(())));
    if fine { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }
}

struct Refusal(StatusCode, Code);

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({ "code": self.1 }))).into_response()
    }
}

impl From<Code> for Refusal {
    fn from(code: Code) -> Self {
        let status = match code {
            Code::TooFast => StatusCode::TOO_MANY_REQUESTS,
            Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Code::Banned => StatusCode::FORBIDDEN,
            _ => StatusCode::UNAUTHORIZED,
        };
        Self(status, code)
    }
}

/// The address to count logins by. Anybody can send the header, so only the hop
/// a trusted proxy added is believed.
fn client_ip(app: &App, headers: &HeaderMap, peer: SocketAddr) -> IpAddr {
    let trusted = |ip: &IpAddr| app.config.trusted_proxies.iter().any(|net| net.contains(ip));
    let mut ip = peer.ip().to_canonical();
    let hops = headers.get_all("x-forwarded-for").iter().filter_map(|v| v.to_str().ok());
    let hops: Vec<&str> = hops.flat_map(|v| v.split(',')).collect();
    for hop in hops.iter().rev() {
        match hop.trim().parse::<IpAddr>() {
            Ok(next) if trusted(&ip) => ip = next.to_canonical(),
            _ => break,
        }
    }
    ip
}

async fn not_too_fast(app: &App, headers: &HeaderMap, peer: SocketAddr) -> Result<(), Refusal> {
    let name = format!("login:{}", client_ip(app, headers, peer));
    let count = app.store.count(&name, Duration::from_secs(60)).await.map_err(down)?;
    // a login takes two requests
    if count > app.config.tuning.login_per_minute * 2 {
        return Err(Code::TooFast.into());
    }
    Ok(())
}

fn game(app: &App, id: &str) -> Result<Arc<Game>, Refusal> {
    app.games.get(id).ok_or(Refusal(StatusCode::NOT_FOUND, Code::BadMessage))
}

#[derive(Deserialize)]
struct ChallengeRequest {
    game: String,
}

#[derive(Serialize)]
struct ChallengeAnswer {
    challenge: String,
}

async fn challenge(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(request): Json<ChallengeRequest>,
) -> Result<Json<ChallengeAnswer>, Refusal> {
    not_too_fast(&app, &headers, peer).await?;
    let game = game(&app, &request.game)?;
    Ok(Json(ChallengeAnswer { challenge: auth::challenge(&app, &game) }))
}

#[derive(Deserialize)]
struct LoginRequest {
    game: String,
    #[serde(flatten)]
    proof: Proof,
}

#[derive(Serialize)]
struct LoginAnswer {
    token: String,
    player: String,
    /// Unix seconds.
    expires: u64,
}

async fn login(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(request): Json<LoginRequest>,
) -> Result<Json<LoginAnswer>, Refusal> {
    not_too_fast(&app, &headers, peer).await?;
    let game = game(&app, &request.game)?;
    let (token, session) = auth::login(&app, &game, request.proof).await?;
    Ok(Json(LoginAnswer { token, player: session.player, expires: session.expires }))
}

/// Relays call this every few seconds. One that stops is not handed out anymore.
async fn report_relay(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(relay): Json<Relay>,
) -> Result<StatusCode, Refusal> {
    let given = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let expected = app.secrets.relay_password.as_ref().map(|p| format!("Bearer {p}"));
    // compared as signatures, so the time it takes says nothing about the password
    let keys = &app.secrets.keys;
    if expected.is_none_or(|e| keys.sign(e.as_bytes()) != keys.sign(given.as_bytes())) {
        return Err(Code::BadToken.into());
    }
    if relay.id.is_empty() || relay.id.len() > 64 || relay.address.ip().is_unspecified() {
        return Err(Refusal(StatusCode::BAD_REQUEST, Code::BadMessage));
    }
    app.store.report_relay(&relay).await.map_err(down)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn connect(State(app): State<Arc<App>>, upgrade: WebSocketUpgrade) -> Response {
    if app.stopping.is_cancelled() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    upgrade.max_message_size(MAX_MESSAGE).on_upgrade(move |socket| run(app, socket))
}

fn text(message: &ServerMessage) -> Message {
    Message::text(serde_json::to_string(message).expect("plain data"))
}

/// Says goodbye and reads until the client has hung up. Closing with something
/// unread would reset the connection and take the last message with it.
async fn hang_up(mut socket: WebSocket, last: &ServerMessage) {
    socket.send(text(last)).await.ok();
    socket.send(Message::Close(None)).await.ok();
    let rest = async { while let Some(Ok(_)) = socket.recv().await {} };
    timeout(Duration::from_secs(2), rest).await.ok();
}

async fn refuse(socket: WebSocket, id: Option<u32>, code: Code) {
    hang_up(socket, &ServerMessage::Error { id, code }).await;
}

struct Hello {
    id: Option<u32>,
    game: Arc<Game>,
    player: String,
    build: String,
}

async fn hello(app: &App, socket: &mut WebSocket) -> Result<Hello, (Option<u32>, Code)> {
    let first = timeout(HELLO_WITHIN, socket.recv()).await;
    let Ok(Some(Ok(Message::Text(first)))) = first else {
        return Err((None, Code::BadMessage));
    };
    let frame: ClientFrame = serde_json::from_str(&first).map_err(|_| (None, Code::BadMessage))?;
    let ClientMessage::Hello { token, protocol, build } = frame.message else {
        return Err((frame.id, Code::BadMessage));
    };
    let refused = |code| (frame.id, code);
    if protocol != PROTOCOL {
        return Err(refused(Code::BadProtocol));
    }
    // becomes part of a key
    if build.len() > 64 || !build.chars().all(|c| c.is_ascii_graphic()) {
        return Err(refused(Code::BadMessage));
    }
    let session = auth::open_session(app, &token).ok_or(refused(Code::BadToken))?;
    let game = app.games.get(&session.game).ok_or(refused(Code::BadToken))?;
    if let Some(db) = &app.db
        && db.banned(&session.game, &session.player).await.map_err(|e| refused(down(e)))?
    {
        return Err(refused(Code::Banned));
    }
    Ok(Hello { id: frame.id, game, player: session.player, build })
}

/// Lets a burst through and then so many per second.
struct Bucket {
    level: f64,
    last: Instant,
}

impl Bucket {
    fn take(&mut self, per_second: f64, burst: f64) -> bool {
        let now = Instant::now();
        self.level = (self.level + (now - self.last).as_secs_f64() * per_second).min(burst);
        self.last = now;
        if self.level < 1.0 {
            return false;
        }
        self.level -= 1.0;
        true
    }
}

async fn run(app: Arc<App>, mut socket: WebSocket) {
    let hello = match hello(&app, &mut socket).await {
        Ok(hello) => hello,
        Err((id, code)) => return refuse(socket, id, code).await,
    };
    let connection = format!("{:016x}", rand::random::<u64>());
    let Some(outbox) = app.open(&connection) else {
        return refuse(socket, hello.id, Code::Unavailable).await;
    };
    let away =
        Session { app: &app, hello: &hello, connection: &connection }.serve(socket, outbox).await;
    app.close(&connection);
    if away {
        wait_for_return(app, hello, connection).await;
    }
}

/// Keeps search and lobby for a while, then gives them up.
async fn wait_for_return(app: Arc<App>, hello: Hello, connection: String) {
    let (id, player, grace) = (&hello.game.game, &hello.player, app.config.tuning.grace());
    match app.store.depart(id, player, &connection, grace).await {
        Ok(true) => {}
        // connected again already, maybe somewhere else
        Ok(false) => return,
        Err(error) => {
            down(error);
            return;
        }
    }
    if app
        .stopping
        .run_until_cancelled(tokio::time::sleep(grace + Duration::from_millis(200)))
        .await
        .is_none()
    {
        return;
    }
    let presence = app.store.presences(id, &[player.as_str()]).await;
    if matches!(presence.as_deref(), Ok([crate::store::Presence::Gone])) {
        let caller = Caller { app: &app, game: &hello.game, player, build: &hello.build };
        caller.give_up().await.ok();
    }
}

struct Session<'a> {
    app: &'a App,
    hello: &'a Hello,
    connection: &'a str,
}

impl Session<'_> {
    fn caller(&self) -> Caller<'_> {
        Caller {
            app: self.app,
            game: &self.hello.game,
            player: &self.hello.player,
            build: &self.hello.build,
        }
    }

    /// Greets the player, or says why not.
    async fn arrive(&self) -> Result<ServerMessage, Code> {
        let (app, id, player) = (self.app, &self.hello.game.game, &self.hello.player);
        let before = app.store.arrive(id, player, self.connection).await.map_err(down)?;
        app.push(&before, Push::Close(Reason::Replaced)).await.map_err(down)?;
        let window = app.config.tuning.rejoin_window_s;
        let kept = app.store.keep_place(id, player, window).await.map_err(down)?;
        self.caller().welcome(kept).await
    }

    /// Returns whether the player may still come back.
    async fn serve(
        &self,
        mut socket: WebSocket,
        mut outbox: tokio::sync::mpsc::Receiver<Push>,
    ) -> bool {
        match self.arrive().await {
            Ok(welcome) => {
                if socket.send(text(&welcome)).await.is_err() {
                    return true;
                }
            }
            Err(code) => {
                refuse(socket, self.hello.id, code).await;
                return true;
            }
        }
        let tuning = &self.app.config.tuning;
        let mut bucket = Bucket { level: tuning.message_burst, last: Instant::now() };
        let mut heartbeat = interval(HEARTBEAT);
        let mut heard = Instant::now();
        loop {
            tokio::select! {
                push = outbox.recv() => match push {
                    Some(Push::Send(message)) => {
                        if socket.send(text(&message)).await.is_err() {
                            return true;
                        }
                    }
                    Some(Push::Close(reason)) => {
                        hang_up(socket, &ServerMessage::Closed { reason }).await;
                        return false;
                    }
                    None => return true,
                },
                _ = heartbeat.tick() => {
                    if heard.elapsed() > SILENT_FOR || socket.send(Message::Ping("".into())).await.is_err() {
                        return true;
                    }
                    let (id, player) = (&self.hello.game.game, &self.hello.player);
                    let window = tuning.rejoin_window_s;
                    match self.app.store.refresh(id, player, self.connection, window).await {
                        Ok(true) => {}
                        Ok(false) => return false,
                        Err(error) => {
                            down(error);
                        }
                    }
                }
                _ = self.app.stopping.cancelled() => {
                    // not all at once, the others have to take them
                    let after_ms = rand::random_range(0..3000);
                    hang_up(socket, &ServerMessage::Reconnect { after_ms }).await;
                    return true;
                }
                received = socket.recv() => {
                    heard = Instant::now();
                    let frame = match received {
                        Some(Ok(Message::Text(frame))) => frame,
                        Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                        Some(Ok(Message::Binary(_))) => {
                            refuse(socket, None, Code::BadMessage).await;
                            return true;
                        }
                        _ => return true,
                    };
                    if !bucket.take(tuning.messages_per_second, tuning.message_burst) {
                        refuse(socket, None, Code::TooFast).await;
                        return true;
                    }
                    let answer = match serde_json::from_str::<ClientFrame>(&frame) {
                        Ok(ClientFrame { message: ClientMessage::Ping, .. }) => ServerMessage::Pong,
                        Ok(ClientFrame { id, message }) => match self.handle(message).await {
                            Ok(()) => ServerMessage::Ok { id },
                            Err(code) => ServerMessage::Error { id, code },
                        },
                        Err(_) => ServerMessage::Error { id: None, code: Code::BadMessage },
                    };
                    if socket.send(text(&answer)).await.is_err() {
                        return true;
                    }
                }
            }
        }
    }

    async fn handle(&self, message: ClientMessage) -> Result<(), Code> {
        let caller = self.caller();
        match message {
            ClientMessage::Hello { .. } => Err(Code::BadMessage),
            ClientMessage::Ping => Ok(()),
            ClientMessage::Gathered(found) => {
                if !found.valid() {
                    return Err(Code::BadMessage);
                }
                let (id, player) = (&self.hello.game.game, &self.hello.player);
                self.app.store.set_gathering(id, player, &found).await.map_err(down)
            }
            ClientMessage::Find { queue, attributes, data } => {
                caller.find(queue, attributes, data).await
            }
            ClientMessage::Cancel => caller.cancel().await,
            ClientMessage::CreateLobby { attributes, data, max_players } => {
                caller.create_lobby(attributes, data, max_players).await
            }
            ClientMessage::JoinLobby { code, data } => caller.join_lobby(&code, data).await,
            ClientMessage::LeaveLobby => caller.leave_lobby().await,
            ClientMessage::SetLobby { attributes } => caller.set_lobby(attributes).await,
            ClientMessage::SetData { data } => caller.set_data(data).await,
            ClientMessage::Kick { player } => caller.kick(&player).await,
            ClientMessage::StartLobby => caller.start_lobby().await,
            ClientMessage::Report { r#match, peer, path } => {
                caller.report(&r#match, &peer, path).await
            }
            ClientMessage::Rejoin { r#match, peers } => caller.rejoin(&r#match, &peers).await,
            ClientMessage::LeaveMatch => caller.leave_match().await,
            ClientMessage::FinishMatch { r#match, result } => {
                caller.finish_match(&r#match, result).await
            }
        }
    }
}

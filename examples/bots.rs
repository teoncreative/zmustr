//! Simulated players, to see what a deployment can take.
//!
//!     cargo run --release --example bots -- --players 2000 --queue squad
//!
//! With `--pairs` every player waits for one certain other player, and the second
//! half arrives `--second-half-after` seconds later. Stop an instance in between:
//! nobody may lose their place.

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use clap::Parser;
use ed25519_dalek::{Signer, SigningKey};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Parser)]
struct Options {
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    url: String,
    #[arg(long, default_value = "load")]
    game: String,
    #[arg(long, default_value = "squad")]
    queue: String,
    #[arg(long, default_value_t = 1000)]
    players: usize,
    /// Seconds over which they arrive.
    #[arg(long, default_value_t = 5.0)]
    over: f64,
    /// Seconds until a player who found nobody gives up.
    #[arg(long, default_value_t = 60)]
    patience: u64,
    #[arg(long)]
    pairs: bool,
    #[arg(long, default_value_t = 10.0)]
    second_half_after: f64,
}

#[derive(Default)]
struct Counts {
    searching: AtomicUsize,
    reconnects: AtomicUsize,
    login_errors: AtomicUsize,
    matched: AtomicUsize,
}

async fn login(http: &reqwest::Client, options: &Options, key: &SigningKey) -> Option<String> {
    let post = |path: &str, body: Value| {
        http.post(format!("{}{path}", options.url))
            .json(&body)
            .timeout(Duration::from_secs(10))
            .send()
    };
    let answer = post("/v1/auth/challenge", json!({ "game": options.game })).await.ok()?;
    let answer: Value = answer.json().await.ok()?;
    let challenge = answer["challenge"].as_str()?;
    let signature = key.sign(format!("zmustr login\n{challenge}").as_bytes());
    let proof = json!({
        "game": options.game, "provider": "device", "challenge": challenge,
        "public_key": B64.encode(key.verifying_key().as_bytes()),
        "signature": B64.encode(signature.to_bytes()),
    });
    let answer: Value = post("/v1/auth/login", proof).await.ok()?.json().await.ok()?;
    Some(answer["token"].as_str()?.to_string())
}

/// Plays until matched, connecting again as often as it takes. Returns the
/// seconds between searching and being matched.
async fn play(
    http: reqwest::Client,
    options: Arc<Options>,
    counts: Arc<Counts>,
    index: usize,
) -> Option<f64> {
    let key = SigningKey::from_bytes(&rand::random());
    let mut token = None;
    while token.is_none() {
        token = login(&http, &options, &key).await;
        if token.is_none() {
            counts.login_errors.fetch_add(1, Ordering::Relaxed);
            sleep(Duration::from_millis(rand::random_range(200..800))).await;
        }
    }
    let socket_url = format!("{}/v1/connect", options.url.replacen("http", "ws", 1));
    let mut since: Option<Instant> = None;
    let matched = |since: Option<Instant>| {
        counts.matched.fetch_add(1, Ordering::Relaxed);
        Some(since?.elapsed().as_secs_f64())
    };
    loop {
        if since.is_some_and(|s| s.elapsed().as_secs() > options.patience) {
            return None;
        }
        let Ok((mut socket, _)) = connect_async(&socket_url).await else {
            sleep(Duration::from_millis(rand::random_range(100..500))).await;
            continue;
        };
        let hello = json!({"type": "hello", "token": token, "protocol": 1, "build": "load"});
        socket.send(Message::text(hello.to_string())).await.ok();
        while let Ok(Some(Ok(message))) = timeout(Duration::from_secs(25), socket.next()).await {
            if since.is_some_and(|s| s.elapsed().as_secs() > options.patience) {
                return None;
            }
            let Message::Text(text) = message else { continue };
            let message: Value = serde_json::from_str(&text).ok()?;
            match message["type"].as_str()? {
                "welcome" if message["match"].is_object() => {
                    return matched(since);
                }
                "welcome" if message["searching"].is_null() => {
                    if since.is_none() {
                        since = Some(Instant::now());
                        counts.searching.fetch_add(1, Ordering::Relaxed);
                    } else {
                        eprintln!("player {index} lost its place");
                    }
                    let candidates = json!([{"kind": "reflexive", "address": "198.51.100.7:4000"},
                                            {"kind": "host", "address": "192.168.1.7:4000"}]);
                    let found =
                        json!({"type": "gathered", "candidates": candidates, "region": "eu"});
                    let pair = if options.pairs { index / 2 } else { 0 };
                    let find = json!({"type": "find", "queue": options.queue, "attributes": {"pair": pair}});
                    socket.send(Message::text(found.to_string())).await.ok();
                    socket.send(Message::text(find.to_string())).await.ok();
                }
                "matched" => return matched(since),
                "reconnect" => break,
                "error" => eprintln!("player {index}: {text}"),
                "search_ended" => eprintln!("player {index}: {text}"),
                _ => {}
            }
        }
        counts.reconnects.fetch_add(1, Ordering::Relaxed);
        sleep(Duration::from_millis(rand::random_range(50..500))).await;
    }
}

#[tokio::main]
async fn main() {
    let options = Arc::new(Options::parse());
    let (http, counts) = (reqwest::Client::new(), Arc::new(Counts::default()));
    let start = Instant::now();
    let mut bots = Vec::new();
    for i in 0..options.players {
        // the first half are the even ones, whose partners come later
        let (index, extra) = match (options.pairs, i < options.players / 2) {
            (false, _) => (i, 0.0),
            (true, true) => (i * 2, 0.0),
            (true, false) => ((i - options.players / 2) * 2 + 1, options.second_half_after),
        };
        let arrives = extra + options.over * rand::random::<f64>();
        let (http, options, counts) = (http.clone(), options.clone(), counts.clone());
        bots.push(tokio::spawn(async move {
            sleep(Duration::from_secs_f64(arrives)).await;
            play(http, options, counts, index).await
        }));
    }
    let watcher = tokio::spawn({
        let counts = counts.clone();
        async move {
            loop {
                sleep(Duration::from_secs(5)).await;
                eprintln!(
                    "{:3.0} s: {} searched, {} matched, {} reconnects",
                    start.elapsed().as_secs_f64(),
                    counts.searching.load(Ordering::Relaxed),
                    counts.matched.load(Ordering::Relaxed),
                    counts.reconnects.load(Ordering::Relaxed),
                );
            }
        }
    });
    let mut waits = Vec::new();
    for bot in bots {
        waits.extend(bot.await.ok().flatten());
    }
    watcher.abort();
    waits.sort_by(f64::total_cmp);
    let at =
        |part: f64| waits.get((waits.len() as f64 * part) as usize).copied().unwrap_or(f64::NAN);
    println!(
        "{} of {} matched in {:.1} s. Waited: median {:.2} s, 95% {:.2} s, 99% {:.2} s, longest {:.2} s. {} reconnects, {} failed logins",
        waits.len(),
        options.players,
        start.elapsed().as_secs_f64(),
        at(0.5),
        at(0.95),
        at(0.99),
        waits.last().copied().unwrap_or(f64::NAN),
        counts.reconnects.load(Ordering::Relaxed),
        counts.login_errors.load(Ordering::Relaxed),
    );
}

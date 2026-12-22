use anyhow::{Context, Result, bail};
use axum::{Router, routing::get};
use clap::{Parser, Subcommand};
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use tokio::net::TcpListener;
use zmustr::{
    app::App,
    config::{Config, Secrets},
    db::Db,
    games::{Game, Games},
    keys::Keys,
    server,
    store::Store,
    worker,
};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs one instance.
    Serve {
        /// Settings of the service. Defaults work with Redis on this machine.
        #[arg(long, env = "ZMUSTR_CONFIG")]
        config: Option<PathBuf>,
    },
    /// Checks the game files and says what is wrong with them.
    Check { folder: PathBuf },
    /// Prints the JSON schema of a game file, for editors.
    Schema,
    /// Makes a key for ZMUSTR_KEYS or ZMUSTR_RELAY_KEYS.
    Keygen {
        #[arg(default_value_t = 1)]
        id: u8,
    },
    /// Keeps a player out. Needs ZMUSTR_DATABASE.
    Ban {
        game: String,
        player: String,
        /// For good without it.
        #[arg(long)]
        hours: Option<u32>,
        #[arg(long, default_value = "")]
        reason: String,
    },
    /// Lets a player back in.
    Unban { game: String, player: String },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Serve { config } => serve(Config::load(config.as_ref())?).await,
        Command::Check { folder } => {
            for game in Games::load(folder)?.all() {
                println!("{}: {} queues, fine", game.game, game.queues.len());
            }
            Ok(())
        }
        Command::Schema => {
            println!("{}", serde_json::to_string_pretty(&schemars::schema_for!(Game))?);
            Ok(())
        }
        Command::Keygen { id } => {
            println!("{}", Keys::generate(id));
            Ok(())
        }
        Command::Ban { game, player, hours, reason } => {
            database().await?.ban(&game, &player, hours, &reason).await?;
            println!("banned. A running session ends with its next connection");
            Ok(())
        }
        Command::Unban { game, player } => {
            if !database().await?.unban(&game, &player).await? {
                bail!("{player} was not banned");
            }
            Ok(())
        }
    }
}

async fn database() -> Result<Db> {
    let config = Config::load(None)?;
    if config.database.is_empty() {
        bail!("ZMUSTR_DATABASE is not set");
    }
    Db::connect(&config.database).await
}

async fn serve(config: Config) -> Result<()> {
    let filter =
        tracing_subscriber::EnvFilter::try_from_env("ZMUSTR_LOG").unwrap_or_else(|_| "info".into());
    let log = tracing_subscriber::fmt().with_env_filter(filter);
    if std::env::var("ZMUSTR_LOG_JSON").is_ok_and(|v| v == "1") {
        log.json().init();
    } else {
        log.init();
    }
    let secrets = Secrets::load()?;
    let games = Games::load(&config.games)?;
    let instance = format!("{:08x}", rand::random::<u32>());
    let store = Store::connect(&config.redis, instance.clone()).await.context("Redis")?;
    let db = match config.database.as_str() {
        "" => None,
        url => Some(Db::connect(url).await.context("the database")?),
    };
    if db.is_none() && games.all().iter().any(|g| g.queues.values().any(|q| q.history)) {
        tracing::warn!("a queue wants history, but there is no database to keep it in");
    }
    if secrets.relay_keys.is_none() {
        tracing::warn!(
            "ZMUSTR_RELAY_KEYS is not set, so players who cannot connect directly are out of luck"
        );
    }

    let buckets = [0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 300.0];
    let metrics = metrics_exporter_prometheus::PrometheusBuilder::new()
        .set_buckets(&buckets)?
        .install_recorder()?;
    let internal = TcpListener::bind(config.internal_listen).await.context("internal_listen")?;
    let internal_routes =
        Router::new().route("/metrics", get(move || std::future::ready(metrics.render())));
    tokio::spawn(async move { axum::serve(internal, internal_routes).await });

    let listener = TcpListener::bind(config.listen).await.context("listen")?;
    let app = App::new(config, secrets, games, store, db);
    worker::spawn(&app);
    tracing::info!(instance, address = %listener.local_addr()?, games = app.games.all().len(), "ready");

    let stopping = app.stopping.clone();
    let service = server::routes(app.clone()).into_make_service_with_connect_info::<SocketAddr>();
    let done = axum::serve(listener, service)
        .with_graceful_shutdown(async move { stopping.cancelled().await });
    let serving = tokio::spawn(done.into_future());
    stop_signal().await;
    tracing::info!("stopping, players are asked to connect again");
    app.stopping.cancel();
    for game in app.games.all() {
        app.store.stop_beating(&game.game).await.ok();
    }
    // players leave on their own, a stuck one does not hold up the rest
    tokio::time::timeout(Duration::from_secs(8), serving).await.ok();
    Ok(())
}

async fn stop_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate()).expect("signals work");
    tokio::select! {
        _ = terminate.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

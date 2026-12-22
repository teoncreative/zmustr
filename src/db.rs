//! What has to survive, in Postgres: who played, who is banned and how matches
//! ended. The service runs without it.

use crate::store::MatchRecord;
use anyhow::Result;
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::time::Duration;

#[derive(Clone)]
pub struct Db(PgPool);

impl Db {
    pub async fn connect(url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5))
            .connect(url)
            .await?;
        // takes a lock, so instances starting together do it once
        sqlx::migrate!().run(&pool).await?;
        Ok(Self(pool))
    }

    pub async fn seen(&self, game: &str, player: &str, provider: &str) -> Result<()> {
        sqlx::query(
            "insert into players (game, player, provider) values ($1, $2, $3)
             on conflict (game, player) do update set last_seen = now()",
        )
        .bind(game)
        .bind(player)
        .bind(provider)
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub async fn banned(&self, game: &str, player: &str) -> Result<bool> {
        let row: (bool,) = sqlx::query_as(
            "select exists (select 1 from bans
             where game = $1 and player = $2 and (until is null or until > now()))",
        )
        .bind(game)
        .bind(player)
        .fetch_one(&self.0)
        .await?;
        Ok(row.0)
    }

    pub async fn ban(
        &self,
        game: &str,
        player: &str,
        hours: Option<u32>,
        reason: &str,
    ) -> Result<()> {
        sqlx::query(
            "insert into bans (game, player, reason, until)
             values ($1, $2, $3, now() + make_interval(hours => $4))
             on conflict (game, player) do update
             set reason = excluded.reason, until = excluded.until, created = now()",
        )
        .bind(game)
        .bind(player)
        .bind(reason)
        .bind(hours.map(|h| h as i32))
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub async fn unban(&self, game: &str, player: &str) -> Result<bool> {
        let done = sqlx::query("delete from bans where game = $1 and player = $2")
            .bind(game)
            .bind(player)
            .execute(&self.0)
            .await?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn finished(
        &self,
        game: &str,
        record: &MatchRecord,
        result: &serde_json::Value,
    ) -> Result<()> {
        sqlx::query(
            "insert into matches (game, id, queue, started, info, result)
             values ($1, $2, $3, to_timestamp($4), $5, $6) on conflict do nothing",
        )
        .bind(game)
        .bind(&record.info.r#match)
        .bind(&record.info.queue)
        .bind(record.created as f64 / 1000.0)
        .bind(sqlx::types::Json(&record.info))
        .bind(sqlx::types::Json(result))
        .execute(&self.0)
        .await?;
        Ok(())
    }
}

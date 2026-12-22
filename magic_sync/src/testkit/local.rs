//! What a replica's tests read of the engine's own state on the replica,
//! and set it to, without naming its tables: what waits to go up and since
//! when, what the server filed, when the history was last swept, and the
//! schema a build left — the states a scenario needs a replica in that a
//! test cannot wait or travel for.
//!
//! Each function takes the replica's connection, inside the caller's
//! transaction when it is one.
//!
//! **For tests only.** These write the engine's state behind its back, and
//! on a live replica they lose writes or hide them from the server:
//! [`filed`] deletes the notes of rows that were never sent, so they never
//! go up; [`applying`] or [`forgetting`] left behind — a drop or a panic
//! outside a transaction — lets the replica's later writes go unnoted, so
//! they never go up either; [`claim_schema_version`] records a version no
//! build wrote, and the next build migrates from the wrong one. Enable the
//! `testkit` feature under `[dev-dependencies]` only, never in a build that
//! ships.

use crate::row::{key_text, Key};
use crate::{Conn, Error};
use chrono::{DateTime, Utc};

/// A row the replica wrote that has not been filed by the server: not sent
/// yet, sent and not answered, or set aside.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Waiting {
    /// The row's table.
    pub table: String,
    /// The row's key, as the engine writes it: its parts joined by `|`.
    pub key: String,
    /// Since when it waits, by the replica's clock.
    pub noted_at: Option<DateTime<Utc>>,
    /// It went in an upload the server has not answered yet.
    pub sent: bool,
    /// Why it cannot go up as it is, until a build that can send it.
    pub set_aside: Option<String>,
}

/// Every row waiting to go up, the longest waiting first.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn waiting(conn: &mut Conn) -> Result<Vec<Waiting>, Error> {
    /// A note: its table, key, time, whether it went, and why it is aside.
    type Read = (String, String, Option<i64>, bool, Option<String>);
    let rows: Vec<Read> = sqlx::query_as(
        "SELECT relation, row_key, noted_at, upload IS NOT NULL, set_aside \
           FROM sync_notes ORDER BY noted_at, id",
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(table, key, noted_at, sent, set_aside)| Waiting {
            table,
            key,
            noted_at: noted_at.and_then(DateTime::from_timestamp_millis),
            sent,
            set_aside,
        })
        .collect())
}

/// The row `key` of `table` waits to go up — since `since` by the
/// replica's clock, or now — as the triggers note a write: a row the
/// server had filed goes up again, and a row already waiting is said to
/// have waited since `since`, the rest of its note as it was.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn waits(
    conn: &mut Conn,
    table: &str,
    key: &Key,
    since: Option<DateTime<Utc>>,
) -> Result<(), Error> {
    sqlx::query(
        "INSERT INTO sync_notes (relation, row_key, noted_at) VALUES ($1, $2, $3) \
         ON CONFLICT (relation, row_key) \
         DO UPDATE SET noted_at = coalesce(excluded.noted_at, sync_notes.noted_at)",
    )
    .bind(table)
    .bind(key_text(key))
    .bind(since.map(|at| at.timestamp_millis()))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Sets the row `key` of `table`, waiting to go up, aside for `reason`, as
/// the engine does with one it cannot send as it is: kept until the replica
/// runs again with a build that may. Whether it was waiting.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn set_aside(
    conn: &mut Conn,
    table: &str,
    key: &Key,
    reason: &str,
) -> Result<bool, Error> {
    let set =
        sqlx::query("UPDATE sync_notes SET set_aside = $3 WHERE relation = $1 AND row_key = $2")
            .bind(table)
            .bind(key_text(key))
            .bind(reason)
            .execute(&mut *conn)
            .await?;
    Ok(set.rows_affected() > 0)
}

/// The server filed `keys` of `table`, as its answer to an upload carrying
/// them says: they no longer wait. How many were waiting.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn filed(conn: &mut Conn, table: &str, keys: &[Key]) -> Result<u64, Error> {
    let keys: Vec<String> = keys.iter().map(key_text).collect();
    let filed = sqlx::query(
        "DELETE FROM sync_notes WHERE relation = $1 \
           AND row_key IN (SELECT value FROM json_each($2))",
    )
    .bind(table)
    .bind(serde_json::to_string(&keys).map_err(|e| Error::host(false, e.to_string()))?)
    .execute(&mut *conn)
    .await?;
    Ok(filed.rows_affected())
}

/// Runs `write` as the engine applies what the server sent: nothing it
/// writes is noted to go up, and no write is refused — for a test that
/// puts a replica's rows as the server would have sent them.
///
/// # Errors
///
/// [`Error::Database`] when the database fails before or after `write`;
/// `write`'s own outcome is its to return.
pub async fn applying<T>(
    conn: &mut Conn,
    write: impl AsyncFnOnce(&mut Conn) -> T,
) -> Result<T, Error> {
    sqlx::query("INSERT INTO sync_applying (id) VALUES (1)")
        .execute(&mut *conn)
        .await?;
    let written = write(conn).await;
    sqlx::query("DELETE FROM sync_applying")
        .execute(&mut *conn)
        .await?;
    Ok(written)
}

/// Runs `write` as the engine forgets rows of history: the one time a row
/// the server has not filed may be deleted. A row put back is noted again,
/// waiting to go up — for a test that rewrites history as though it had
/// been written so.
///
/// # Errors
///
/// [`Error::Database`] when the database fails before or after `write`;
/// `write`'s own outcome is its to return.
pub async fn forgetting<T>(
    conn: &mut Conn,
    write: impl AsyncFnOnce(&mut Conn) -> T,
) -> Result<T, Error> {
    sqlx::query("INSERT INTO sync_evicting (id) VALUES (1)")
        .execute(&mut *conn)
        .await?;
    let written = write(conn).await;
    sqlx::query("DELETE FROM sync_evicting")
        .execute(&mut *conn)
        .await?;
    Ok(written)
}

/// Every table the replica has swept was last swept at `at`, by its clock
/// (`replica::status`'s `evicted[].swept_at`): the next sweep is due as
/// long after it as the settings say. How many tables were swept before.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn swept_at(conn: &mut Conn, at: DateTime<Utc>) -> Result<u64, Error> {
    let swept = sqlx::query("UPDATE sync_evicted SET swept_at = $1 WHERE swept_at IS NOT NULL")
        .bind(at.timestamp_millis())
        .execute(&mut *conn)
        .await?;
    Ok(swept.rows_affected())
}

/// The version of the engine's schema the replica's database is at; `None`
/// before the engine installed it.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn schema_version(conn: &mut Conn) -> Result<Option<i32>, Error> {
    let installed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sync_version')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !installed {
        return Ok(None);
    }
    Ok(sqlx::query_scalar("SELECT version FROM sync_version")
        .fetch_optional(&mut *conn)
        .await?)
}

/// Says the replica's database is at `version` of the engine's schema, as a
/// build of another version left it: one later than
/// [`REPLICA_SCHEMA_VERSION`](crate::REPLICA_SCHEMA_VERSION) the engine
/// refuses to run on, saying so. Nothing else of the schema changes; a test
/// sets it back when it is done.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn claim_schema_version(conn: &mut Conn, version: i32) -> Result<(), Error> {
    sqlx::query("UPDATE sync_version SET version = $1")
        .bind(version)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

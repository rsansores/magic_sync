//! What a server's tests read of the engine's own state, and set it to,
//! without naming its tables: the declarations an earlier build left, the
//! digests waiting to be compared, the backlog a replica said, the wishes
//! and their answers, and the tables a role is granted on.
//!
//! **For tests only.** What sets the state writes it behind the engine's
//! back: on a live server, `declare_as` makes the next deploy think a
//! mapping changed or did not, `answer_wish` settles a wish no replica
//! carried out, and `says_backlog` hides what a replica holds unsent.

use super::messages;
use crate::status::WishState;
use crate::{Conn, Error};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Each table `audience` declared as the relay last ran, and the version of
/// its mapping it declared (empty for none). `None` when the audience was
/// never declared, or was kept only as a digest — as an engine before 0.8
/// kept it, until the next run declares it table by table.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn declared(
    conn: &mut Conn,
    audience: &str,
) -> Result<Option<BTreeMap<String, String>>, Error> {
    let tables: Option<Option<serde_json::Value>> =
        sqlx::query_scalar("SELECT tables FROM sync.audiences WHERE name = $1")
            .bind(audience)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(tables.flatten().and_then(|tables| {
        let kept = tables.get("tables")?.as_object()?;
        Some(
            kept.iter()
                .map(|(table, kept)| {
                    let version = kept.get("version").and_then(|v| v.as_str());
                    (table.clone(), version.unwrap_or_default().to_owned())
                })
                .collect(),
        )
    }))
}

/// Records that `audience` declared `table` at `version` of its mapping, as
/// a build that mapped it so left it: the next server started over it finds
/// the table's mapping changed, and refreshes it. Whether the audience
/// declared the table.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn declare_as(
    conn: &mut Conn,
    audience: &str,
    table: &str,
    version: &str,
) -> Result<bool, Error> {
    let changed = sqlx::query(
        "UPDATE sync.audiences \
            SET tables = jsonb_set(tables, ARRAY['tables', $2, 'version'], to_jsonb($3::text)) \
          WHERE name = $1 AND tables->'tables' ? $2",
    )
    .bind(audience)
    .bind(table)
    .bind(version)
    .execute(&mut *conn)
    .await?;
    Ok(changed.rows_affected() > 0)
}

/// Keeps `audience`'s declaration only as its digest, as an engine before
/// 0.8 kept it: the next server started over it takes it as it is, and
/// declares it table by table. Whether the audience was declared.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn declared_as_digest(conn: &mut Conn, audience: &str) -> Result<bool, Error> {
    let changed = sqlx::query("UPDATE sync.audiences SET tables = NULL WHERE name = $1")
        .bind(audience)
        .execute(&mut *conn)
        .await?;
    Ok(changed.rows_affected() > 0)
}

/// The digests `replica` said that wait to be compared
/// ([`Server::compare_now`], or the runner's own turn), table by table;
/// empty once compared, or when none wait.
///
/// [`Server::compare_now`]: crate::run::server::Server::compare_now
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn digests(conn: &mut Conn, replica: Uuid) -> Result<Vec<messages::Digest>, Error> {
    #[derive(serde::Deserialize)]
    struct Kept {
        table: String,
        count: u64,
        fingerprint: u64,
    }
    let kept: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT digests FROM sync.digests WHERE replica_id = $1")
            .bind(replica)
            .fetch_optional(&mut *conn)
            .await?;
    // Digests another build kept in a shape this one does not read are none
    // to compare, as the engine takes them.
    let kept: Vec<Kept> = kept
        .and_then(|digests| serde_json::from_value(digests).ok())
        .unwrap_or_default();
    Ok(kept
        .into_iter()
        .map(|d| messages::Digest {
            table: d.table,
            count: d.count,
            fingerprint: d.fingerprint,
        })
        .collect())
}

/// Records `backlog` as what `replica` says it holds unsent, now, as the
/// server files it from an upload — for a test of what a host reads of it
/// (`status::backlog_of`) that runs no server. A backlog the server would
/// refuse as malformed is left out, as the server leaves it.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn says_backlog(
    conn: &mut Conn,
    replica: Uuid,
    backlog: &messages::Backlog,
) -> Result<(), Error> {
    crate::filing::backlog(conn, replica, backlog).await
}

/// A wish of a setting, as the server keeps it.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct Wished {
    /// The wish's id: derived from the setting's table and key, so wishing
    /// the row again replaces it.
    pub id: Uuid,
    /// The replica the setting belongs to, which the wish goes to.
    pub replica: Uuid,
    /// The setting's table.
    pub table: String,
    /// The setting's row's key, as the engine writes it.
    pub key: String,
    /// The row as wished, as the setting's table writes it as JSON.
    pub wanted: serde_json::Value,
    /// Carried out only while the replica holds the version wished over.
    pub if_unchanged: bool,
    /// Who asked, and why.
    pub note: Option<String>,
    /// When it was wished.
    pub wished_at: DateTime<Utc>,
    /// Where it stands: the replica's answer to it, or `Pending`.
    pub state: WishState,
    /// The replica's words on its answer.
    pub reason: Option<String>,
    /// When the replica answered, by its clock.
    pub answered_at: Option<DateTime<Utc>>,
}

/// Every wish the server keeps, by id: what each wants, and how its replica
/// answered.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn wished(conn: &mut Conn) -> Result<Vec<Wished>, Error> {
    type Read = (
        Uuid,
        Uuid,
        String,
        String,
        serde_json::Value,
        bool,
        Option<String>,
        DateTime<Utc>,
        Option<String>,
        Option<String>,
        Option<DateTime<Utc>>,
    );
    let rows: Vec<Read> = sqlx::query_as(
        "SELECT id, replica_id, relation, row_key, wanted, if_unchanged, note, wished_at, \
                CASE WHEN answered = version THEN outcome END, \
                CASE WHEN answered = version THEN reason END, \
                CASE WHEN answered = version THEN answered_at END \
           FROM sync.sync_wishes ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(
                id,
                replica,
                table,
                key,
                wanted,
                if_unchanged,
                note,
                wished_at,
                outcome,
                reason,
                answered_at,
            )| Wished {
                id,
                replica,
                table,
                key,
                wanted,
                if_unchanged,
                note,
                wished_at,
                state: outcome
                    .as_deref()
                    .and_then(WishState::of)
                    .unwrap_or(WishState::Pending),
                reason,
                answered_at,
            },
        )
        .collect())
}

/// Records `replica`'s answer to the wish of the setting `table` / `key` as
/// it stands — `state` with `reason`, now — as the wish keeps an answer
/// filing one records; nothing else filing an upload does happens.
/// `Pending` takes the answer back. Whether there was such a wish.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn answer_wish(
    conn: &mut Conn,
    replica: Uuid,
    table: &str,
    key: &str,
    state: WishState,
    reason: Option<&str>,
) -> Result<bool, Error> {
    let answered = sqlx::query(
        "UPDATE sync.sync_wishes \
            SET answered = CASE WHEN $4 THEN NULL ELSE version END, \
                outcome = CASE WHEN $4 THEN NULL ELSE $5 END, \
                reason = CASE WHEN $4 THEN NULL ELSE $6 END, \
                answered_at = CASE WHEN $4 THEN NULL ELSE now() END \
          WHERE replica_id = $1 AND relation = $2 AND row_key = $3",
    )
    .bind(replica)
    .bind(table)
    .bind(key)
    .bind(state == WishState::Pending)
    .bind(state.as_str())
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(answered.rows_affected() > 0)
}

/// Every table of the engine's own schema, schema-qualified (`sync.…`), by
/// name: what a test of a database role's grants asks of each, without
/// naming them.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn tables(conn: &mut Conn) -> Result<Vec<String>, Error> {
    Ok(sqlx::query_scalar(
        "SELECT format('%I.%I', schemaname, tablename) FROM pg_catalog.pg_tables \
          WHERE schemaname = 'sync' ORDER BY tablename",
    )
    .fetch_all(&mut *conn)
    .await?)
}

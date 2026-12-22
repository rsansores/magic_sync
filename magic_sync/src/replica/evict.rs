//! A replica forgetting rows of its own history it no longer needs to keep:
//! as the host declares, table by table ([`Evictions`]), and as nothing
//! else does. Forgetting is not deleting: nothing goes up for a row
//! forgotten, its note goes with it, and a row the server had not filed is
//! counted as lost, for the host to take ([`OnLost`]) and the replica's
//! status to show.
//!
//! Only a record not keyed by its replica — history, whose rows go up and
//! never come down, and whose deletes do not go up — may be forgotten:
//! nothing the server sends a replica, nor anything it compares with one,
//! so nothing forgotten comes back, and nothing it holds goes.

use super::{codec_of, json, key_sql, MILLIS_NOW};
use crate::dialect::{ident, literal};
use crate::row::{Mirror, Row, Table};
use crate::wire::Codec;
use crate::{Conn, Error};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::SqlitePool;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// How many rows one transaction of a sweep forgets at most, and at
/// first: what a write of the host's waits behind, at worst. A chunk that
/// holds the write lock longer than [`HOLD`] halves the next, down to
/// [`FEWEST`]; one that holds it well under, doubles it.
pub(crate) const CHUNK: usize = 2000;
const FEWEST: usize = 50;
/// How long a chunk should hold the write lock at most.
const HOLD: Duration = Duration::from_millis(50);

/// How long each chunk held the write lock, for a measurement to read.
#[cfg(test)]
pub(crate) static HELD: std::sync::Mutex<Vec<std::time::Duration>> =
    std::sync::Mutex::new(Vec::new());

/// Which rows of a table a policy may forget to bring it under its
/// [`Evict::max_rows`]. Whatever it says, a row the server has not filed
/// is never forgotten for being old ([`Evict::max_age`]), and rows go
/// oldest first: in the order they were inserted, whatever the replica's
/// clock said.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Room {
    /// Only rows the server filed, at least `min_filed_age` ago: business
    /// data, of which the server keeps the only other copy — should it be
    /// restored from a backup older than that, the rows are still on the
    /// replica to be recovered from (nothing sends them again by itself).
    /// A row is filed `min_filed_age` after the engine first ran with the
    /// policy at the earliest.
    Filed {
        /// How long after the server filed a row it may go.
        min_filed_age: Duration,
    },
    /// Rows the server filed first, then the oldest it has not: telemetry,
    /// which may be lost — each counted as lost.
    Any,
    /// As [`Room::Filed`] while the host says storage is fine, and as
    /// [`Room::Any`] while it says it is critical
    /// ([`Replica::set_pressure`](crate::run::replica::Replica::set_pressure)).
    AnyWhenCritical {
        /// How long after the server filed a row it may go, while storage
        /// is fine.
        min_filed_age: Duration,
    },
}

/// How much of one table a replica keeps: declared per table in
/// [`Evictions`], and with no bound at all, refused. A table declared more
/// than once is swept by each, in order: a cap on rows the server filed,
/// and a larger one on any row, say.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Evict {
    /// Which rows may go.
    pub room: Room,
    /// The table holds at most this many rows after a sweep — unless the
    /// rows over it are ones `room` or `keep` keep, which the replica's
    /// status counts (`over`). A table keyed by its rowid keeps its newest
    /// row whatever this says.
    pub max_rows: Option<u64>,
    /// A row the server filed goes once the time in this column — text
    /// beginning with its date, as SQLite's date functions read it, and as
    /// sqlx writes a `chrono` time: `2026-12-01T10:00:00Z`,
    /// `2026-12-01 10:00:00.123456789+00:00` — is this old. A row the server
    /// has not filed never goes for its age, nor does one whose column is
    /// not such a text.
    pub max_age: Option<(&'static str, Duration)>,
    /// A condition in SQL over the row, as `t`: a row it does not hold
    /// false for stays, whatever the bounds say — a sale of a cut still
    /// open, a report of an order still held. It goes with the table's
    /// rows the engine forgets with this one (a record pointing at it), and
    /// must cover every read of the host's that takes the table's rows for
    /// what stands now.
    pub keep: Option<&'static str>,
}

impl Evict {
    /// A policy forgetting rows as `room` lets it: give it a bound.
    #[must_use]
    pub fn new(room: Room) -> Self {
        Evict {
            room,
            max_rows: None,
            max_age: None,
            keep: None,
        }
    }

    /// At most `rows` rows after a sweep.
    #[must_use]
    pub fn max_rows(self, rows: u64) -> Self {
        Evict {
            max_rows: Some(rows),
            ..self
        }
    }

    /// A row the server filed goes once `column` is `age` old.
    #[must_use]
    pub fn max_age(self, column: &'static str, age: Duration) -> Self {
        Evict {
            max_age: Some((column, age)),
            ..self
        }
    }

    /// Rows `condition` (SQL over the row as `t`) does not hold false for
    /// stay.
    #[must_use]
    pub fn keep(self, condition: &'static str) -> Self {
        Evict {
            keep: Some(condition),
            ..self
        }
    }

    /// How long a row filed waits before it may go, while storage is as it
    /// is: `None` when it need not have waited.
    fn wait(&self, pressure: Pressure) -> Option<Duration> {
        match (self.room, pressure) {
            (Room::Filed { min_filed_age }, _)
            | (Room::AnyWhenCritical { min_filed_age }, Pressure::Normal) => Some(min_filed_age),
            _ => None,
        }
    }

    /// Whether a row the server has not filed may go, to make room.
    fn loses(&self, pressure: Pressure) -> bool {
        matches!(
            (self.room, pressure),
            (Room::Any, _) | (Room::AnyWhenCritical { .. }, Pressure::Critical)
        )
    }

    /// Whether a row filed waits, ever.
    fn watches(&self) -> bool {
        !matches!(self.room, Room::Any)
    }
}

/// What the host says of the storage the replica's database lives on: only
/// it can tell, for the database is not all that fills it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Pressure {
    /// Room enough.
    #[default]
    Normal,
    /// About to run out: a [`Room::AnyWhenCritical`] table lets rows the
    /// server has not filed go too.
    Critical,
}

/// Rows of one table the replica forgot before the server filed them, not
/// yet taken by the host. A row forgotten while the upload carrying it was
/// on its way counts too, though the server may file it: the count errs
/// toward more loss, never less.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Lost {
    /// The table.
    pub table: String,
    /// How many rows.
    pub rows: u64,
    /// The span of them: by the policy's age column when it has one — the
    /// oldest and newest of the rows — else when they went.
    pub from: DateTime<Utc>,
    /// See `from`.
    pub to: DateTime<Utc>,
}

/// The host's hand in what the replica lost: told of each table's rows
/// lost since it last took them, inside a transaction of the engine's,
/// which marks them taken as it commits. Write the record of the loss on
/// `conn` — nothing else, and nothing outside the database — and answer
/// `Ok`: the record and the mark commit together, so each loss is recorded
/// once. An error rolls both back, and the loss is offered again after the
/// next sweep.
pub trait OnLost: Send + Sync + 'static {
    /// Records `lost`, on `conn`.
    fn lost<'a>(
        &'a self,
        conn: &'a mut Conn,
        lost: Lost,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a;
}

type Fut<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// An [`OnLost`], its type erased.
trait Report: Send + Sync {
    fn report<'a>(&'a self, conn: &'a mut Conn, lost: Lost) -> Fut<'a>;
}

impl<H: OnLost> Report for H {
    fn report<'a>(&'a self, conn: &'a mut Conn, lost: Lost) -> Fut<'a> {
        Box::pin(self.lost(conn, lost))
    }
}

/// What a replica forgets of its own history: a policy per table that may
/// go ([`Evict`]), and who is told of rows lost ([`OnLost`]). Empty, as it
/// is by default, the replica forgets nothing. `Replica::new` refuses a
/// policy of a table that is not history — the server's, a setting, a
/// record keyed by its replica (whose deletes go up) — or kept with no
/// rowid, a policy with no bound, an age column the table does not have,
/// and a `keep` that does not run against it.
#[derive(Clone, Default)]
pub struct Evictions {
    policies: Vec<(&'static str, Evict)>,
    on_lost: Option<Arc<dyn Report>>,
}

impl std::fmt::Debug for Evictions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Evictions")
            .field("policies", &self.policies)
            .field("on_lost", &self.on_lost.is_some())
            .finish()
    }
}

impl Evictions {
    /// None yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// `evict` bounds the table of `R`, after any policy given before.
    #[must_use]
    pub fn table<R: Row>(mut self, evict: Evict) -> Self {
        self.policies.push((R::TABLE, evict));
        self
    }

    /// `handler` is told of the rows lost, in place of one given before.
    #[must_use]
    pub fn on_lost<H: OnLost>(mut self, handler: H) -> Self {
        self.on_lost = Some(Arc::new(handler));
        self
    }

    /// Whether it forgets nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.policies.is_empty()
    }

    fn of<'a>(&'a self, table: &'a str) -> impl Iterator<Item = &'a Evict> + 'a {
        self.policies
            .iter()
            .filter(move |(t, _)| *t == table)
            .map(|(_, e)| e)
    }
}

/// What one table's sweep forgot: rows the server filed, rows it had not
/// (lost), and how many it held over its cap once done, every one left a
/// row its policy keeps.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Swept {
    /// The table.
    pub table: String,
    /// Rows the server filed that went.
    pub filed: u64,
    /// Rows it had not that went: lost.
    pub unfiled: u64,
    /// Rows over its cap still.
    pub over: u64,
}

/// What a replica forgot of one table since it was first swept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Evicted {
    /// The table.
    pub table: String,
    /// Rows the server had filed.
    pub filed: i64,
    /// Rows it had not: lost.
    pub unfiled: i64,
    /// Of those lost, the ones the host has not taken yet ([`OnLost`]).
    pub unreported: i64,
    /// Rows over its cap after the last sweep, every one kept by its
    /// policy: it grows past what the host declared.
    pub over: i64,
    /// When it was last swept.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub swept_at: Option<DateTime<Utc>>,
}

/// Every table something was forgotten of, or is over its cap.
pub(crate) async fn evicted(conn: &mut Conn) -> Result<Vec<Evicted>, Error> {
    let rows: Vec<(String, i64, i64, i64, i64, Option<i64>)> = sqlx::query_as(
        "SELECT relation, filed, unfiled, unreported, over, swept_at FROM sync_evicted \
          ORDER BY relation",
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(table, filed, unfiled, unreported, over, swept_at)| Evicted {
                table,
                filed,
                unfiled,
                unreported,
                over,
                swept_at: swept_at.and_then(DateTime::from_timestamp_millis),
            },
        )
        .collect())
}

/// Whether `codec`'s rows may be forgotten: history, whose deletes do not
/// go up.
fn history<P: Sync + 'static>(codec: &Codec<P>) -> bool {
    matches!(codec.table.mirror, Mirror::Record)
        && !codec.takes_deletes()
        && codec.table.name != crate::wish::TABLE
}

/// Refuses policies a replica cannot keep ([`Evictions`]).
pub(crate) async fn check<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    evictions: &Evictions,
) -> Result<(), Error> {
    let misuse =
        |table: &str, why: &str| Err(Error::Misuse(format!("an eviction of `{table}`: {why}")));
    for (table, evict) in &evictions.policies {
        let Some(codec) = codec_of(codecs, table) else {
            return misuse(table, "a table this replica does not hold");
        };
        if !matches!(codec.table.mirror, Mirror::Record) || codec.table.name == crate::wish::TABLE {
            return misuse(
                table,
                "not a record of the replica's — the server sends it, or compares it with \
                 the replica's: a row forgotten would come back, again and again",
            );
        }
        if codec.takes_deletes() {
            return misuse(
                table,
                "keyed by its replica, whose deletes go up: a row forgotten would be one \
                 deleted on the server",
            );
        }
        if !crate::dialect::has_rowid(conn, table).await? {
            return misuse(
                table,
                "a table without rowid: rows go in the order they were inserted, which its \
                 rowid says",
            );
        }
        if evict.max_rows.is_none() && evict.max_age.is_none() {
            return misuse(table, "no bound: give it `max_rows` or `max_age`");
        }
        if let Some((column, _)) = evict.max_age {
            let has: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pragma_table_xinfo(?1) WHERE name = ?2)",
            )
            .bind(table)
            .bind(column)
            .fetch_one(&mut *conn)
            .await?;
            if !has {
                return misuse(table, &format!("no column `{column}` to age its rows by"));
            }
        }
        if let Some(keep) = evict.keep {
            let ran = sqlx::query(&format!(
                "SELECT 1 FROM {} AS t WHERE NOT coalesce(({keep}), 1) LIMIT 0",
                ident(table)
            ))
            .fetch_optional(&mut *conn)
            .await;
            if let Err(e) = ran {
                return misuse(table, &format!("its `keep` does not run against it: {e}"));
            }
        }
    }
    Ok(())
}

/// A record of the replica's a policy's table's rows are forgotten with:
/// one pointing at them, whose deletes do not go up either.
struct Child<'a> {
    table: &'a Table,
    /// Its columns, and the parent's they hold.
    from: Vec<String>,
    to: Vec<String>,
}

/// The records pointing at `table` that may go with its rows: history the
/// host declared a policy of its own for. Any other row pointing at one
/// keeps it.
async fn children<'a, P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &'a [Codec<P>],
    evictions: &Evictions,
    table: &Table,
) -> Result<(Vec<Child<'a>>, Vec<crate::dialect::Pointer>), Error> {
    let pointers = crate::dialect::pointing(conn, table.name, table.key).await?;
    let mut children = Vec::new();
    let mut others = Vec::new();
    for pointer in pointers {
        let codec = codec_of(codecs, &pointer.child).filter(|c| {
            history(c)
                && !c.table.name.eq_ignore_ascii_case(table.name)
                && evictions.of(c.table.name).next().is_some()
        });
        let codec = match codec {
            Some(codec) if crate::dialect::has_rowid(conn, codec.table.name).await? => Some(codec),
            _ => None,
        };
        match codec {
            Some(codec) => children.push(Child {
                table: &codec.table,
                from: pointer.from,
                to: pointer.to,
            }),
            None => others.push(pointer),
        }
    }
    Ok((children, others))
}

/// The tables whose rows the engine records the filing time of: those a
/// policy forgets only rows filed a while ago from, and the records going
/// with their rows. Each is watched from the first time; one no longer is
/// forgets what was recorded of it.
pub(crate) async fn watch<P: Sync + 'static>(
    pool: &SqlitePool,
    codecs: &[Codec<P>],
    evictions: &Evictions,
) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    let mut watched = BTreeSet::new();
    for (table, evict) in &evictions.policies {
        let Some(codec) = codec_of(codecs, table).filter(|_| evict.watches()) else {
            continue;
        };
        watched.insert(codec.table.name);
        for child in children(&mut conn, codecs, evictions, &codec.table)
            .await?
            .0
        {
            watched.insert(child.table.name);
        }
    }
    let watched: Vec<&str> = watched.into_iter().collect();
    let mut tx = sqlx::Connection::begin_with(&mut *conn, "BEGIN IMMEDIATE").await?;
    for sql in [
        "DELETE FROM sync_filed WHERE relation NOT IN (SELECT value FROM json_each($1))",
        "DELETE FROM sync_watched WHERE relation NOT IN (SELECT value FROM json_each($1))",
        &format!(
            "INSERT INTO sync_watched (relation, since) \
             SELECT value, {MILLIS_NOW} FROM json_each($1) WHERE true \
             ON CONFLICT (relation) DO NOTHING"
        ),
        // A clock set back since: from now, which waits no less.
        &format!("UPDATE sync_watched SET since = {MILLIS_NOW} WHERE since > {MILLIS_NOW}"),
    ] {
        sqlx::query(sql)
            .bind(json(&watched))
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Forgets, once, the notes an earlier build left of history rows deleted
/// since — the note of each row the table no longer holds, as an upload
/// would have, with a key it can read: one it cannot judge stays.
pub(crate) async fn clear_orphans<P: Sync + 'static>(
    pool: &SqlitePool,
    codecs: &[Codec<P>],
) -> Result<(), Error> {
    let cleared: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM sync_orphans_cleared)")
        .fetch_one(pool)
        .await?;
    if cleared {
        return Ok(());
    }
    let mut forgot = 0u64;
    for codec in codecs.iter().filter(|c| history(c)) {
        let mut last = 0i64;
        loop {
            let notes: Vec<(i64, String)> = sqlx::query_as(
                "SELECT id, row_key FROM sync_notes WHERE relation = $1 AND id > $2 \
                  ORDER BY id LIMIT $3",
            )
            .bind(codec.table.name)
            .bind(last)
            .bind(i64::try_from(CHUNK).unwrap_or(i64::MAX))
            .fetch_all(pool)
            .await?;
            let Some((at, _)) = notes.last() else {
                break;
            };
            last = *at;
            let keyed: Vec<(i64, crate::row::Key)> = notes
                .iter()
                .filter_map(|(id, key)| {
                    let parts: Vec<String> = key.split('|').map(str::to_owned).collect();
                    codec.key(&parts).ok().map(|key| (*id, key))
                })
                .collect();
            let mut conn = pool.acquire().await?;
            let mut tx = sqlx::Connection::begin_with(&mut *conn, "BEGIN IMMEDIATE").await?;
            let keys: Vec<crate::row::Key> = keyed.iter().map(|(_, k)| k.clone()).collect();
            let held = codec.present(&mut tx, &keys).await?;
            let gone: Vec<i64> = keyed
                .iter()
                .filter(|(_, key)| !held.contains(key))
                .map(|(id, _)| *id)
                .collect();
            forgot +=
                sqlx::query("DELETE FROM sync_notes WHERE id IN (SELECT value FROM json_each($1))")
                    .bind(json(&gone))
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
            tx.commit().await?;
        }
    }
    sqlx::query("INSERT OR IGNORE INTO sync_orphans_cleared (id) VALUES (1)")
        .execute(pool)
        .await?;
    if forgot > 0 {
        tracing::info!(
            forgot,
            "sync: notes of history rows deleted before were forgotten"
        );
    }
    Ok(())
}

/// Which rows of a table a pass of a sweep takes.
#[derive(Clone, Copy)]
enum Phase {
    /// Rows the server filed, at least this long ago (milliseconds).
    FiledSince(i64),
    /// Rows the server filed.
    Filed,
    /// Any row.
    Any,
}

/// One table's rows, as a sweep's SQL reads them under `alias`.
struct Over<'a> {
    table: &'a Table,
    alias: &'static str,
    now: i64,
}

impl Over<'_> {
    fn key(&self) -> String {
        key_sql(self.table, self.alias)
    }

    fn name(&self) -> String {
        literal(self.table.name)
    }

    /// Whether the row has a note: the server has not filed it.
    fn noted(&self) -> String {
        format!(
            "EXISTS (SELECT 1 FROM sync_notes n WHERE n.relation = {} AND n.row_key = {})",
            self.name(),
            self.key()
        )
    }

    /// Whether `phase` takes the row.
    fn takes(&self, phase: Phase) -> String {
        match phase {
            Phase::Any => "1".to_owned(),
            Phase::Filed => format!("NOT {}", self.noted()),
            Phase::FiledSince(wait) => {
                let cut = self.now.saturating_sub(wait);
                format!(
                    "NOT {noted} \
                     AND NOT EXISTS (SELECT 1 FROM sync_filed f WHERE f.relation = {name} \
                                       AND f.row_key = {key} AND f.at > {cut}) \
                     AND EXISTS (SELECT 1 FROM sync_watched w WHERE w.relation = {name} \
                                   AND w.since <= {cut})",
                    noted = self.noted(),
                    name = self.name(),
                    key = self.key(),
                )
            }
        }
    }

    /// Whether every one of `keep` holds false for the row.
    fn not_kept(&self, keep: &[&str]) -> String {
        keep.iter()
            .map(|k| {
                // The host's condition reads the row as `t`.
                let k = if self.alias == "t" {
                    (*k).to_owned()
                } else {
                    format!(
                        "(SELECT ({k}) FROM {} AS t WHERE t.rowid = {}.rowid)",
                        ident(self.table.name),
                        self.alias
                    )
                };
                format!(" AND NOT coalesce(({k}), 1)")
            })
            .collect()
    }
}

/// For a table keyed by its rowid, the row holding the largest stays:
/// forgotten, its key would be given to the next row inserted — a key the
/// server filed already. Empty for a table not keyed by one integer; a key
/// that is not the rowid (a `BIGINT PRIMARY KEY`) is not held to it.
fn newest_stays(table: &Table, alias: &str) -> String {
    let columns = super::key_columns(table);
    match columns.as_slice() {
        [only] if only.key == Some(crate::row::KeyKind::Integer) => format!(
            " AND ({alias}.rowid < (SELECT max(rowid) FROM {}) OR {alias}.{} IS NOT {alias}.rowid)",
            ident(table.name),
            ident(only.name)
        ),
        _ => String::new(),
    }
}

/// `alias`'s columns `to` matched by `other`'s `from`.
fn matching(other: &str, from: &[String], alias: &str, to: &[String]) -> String {
    from.iter()
        .zip(to)
        .map(|(f, t)| format!("{other}.{} = {alias}.{}", ident(f), ident(t)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// No row of `pointers` points at the row `alias`.
fn unpointed(pointers: &[crate::dialect::Pointer], alias: &str, other: &str) -> String {
    pointers
        .iter()
        .map(|p| {
            format!(
                " AND NOT EXISTS (SELECT 1 FROM {} {other} WHERE {})",
                ident(&p.child),
                matching(other, &p.from, alias, &p.to)
            )
        })
        .collect()
}

/// One pass of a sweep over a policy's table.
struct Pass<'a> {
    table: &'a Table,
    /// Which of its rows the pass takes, as SQL over `t`.
    takes: String,
    /// The records going with them, each with which of its rows point at
    /// one of `t` (as `c`), and whether such a row has a note.
    children: Vec<(&'a Table, String, String)>,
    /// A row's time, in unix milliseconds, as SQL over `t`: of the
    /// policy's age column.
    aged: Option<String>,
}

/// The policy's age column of a row `alias` as unix milliseconds, when it
/// is text SQLite's date functions read.
fn millis_of(alias: &str, column: &str) -> String {
    format!(
        "CASE WHEN {} THEN CAST((julianday({alias}.{}) - 2440587.5) * 86400000 AS INTEGER) END",
        dated(alias, column),
        ident(column)
    )
}

/// Whether the row `alias`'s `column` is a time as text that begins with
/// its date — `2026-12-01…` — which SQLite's date functions read, and not
/// a number they would take for a Julian day.
fn dated(alias: &str, column: &str) -> String {
    let value = format!("{alias}.{}", ident(column));
    format!(
        "(typeof({value}) = 'text' AND {value} GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]*')"
    )
}

/// Every table's policies swept once, children before parents, as
/// `pressure` lets them: what went, per table — the tables of the policies,
/// and the records that went with their rows.
pub(crate) async fn sweep<P: Sync + 'static>(
    pool: &SqlitePool,
    codecs: &[Codec<P>],
    evictions: &Evictions,
    pressure: &(dyn Fn() -> Pressure + Sync),
) -> Result<Vec<Swept>, Error> {
    if evictions.is_empty() {
        return Ok(Vec::new());
    }
    let now = Utc::now().timestamp_millis();
    // What is recorded of filings older than any policy waits says no more
    // than no record does; one stamped ahead of the clock, which was set
    // back since, waits from now.
    let horizon = evictions
        .policies
        .iter()
        .filter_map(|(_, e)| e.wait(Pressure::Normal))
        .max()
        .unwrap_or_default()
        .saturating_add(Duration::from_secs(24 * 60 * 60));
    sqlx::query("DELETE FROM sync_filed WHERE at < $1")
        .bind(now.saturating_sub(super::millis(horizon)))
        .execute(pool)
        .await?;
    sqlx::query("UPDATE sync_filed SET at = $1 WHERE at > $1")
        .bind(now)
        .execute(pool)
        .await?;
    let mut swept: BTreeMap<&str, Swept> = BTreeMap::new();
    let sweep = Sweep {
        pool,
        codecs,
        evictions,
        pressure,
        now,
    };
    // A table that fails is left as it was; the rest are swept all the
    // same, and the first failure is answered once they are.
    let mut failed = None;
    for codec in codecs.iter().rev() {
        let table = &codec.table;
        let mut over = None::<u64>;
        for evict in evictions.of(table.name) {
            match sweep.policy(table, evict, &mut swept).await {
                Ok(left) => over = Some(over.unwrap_or_default().max(left)),
                // The rest are swept all the same.
                Err(e) if e.is_refusal() => {
                    tracing::error!(
                        table = table.name,
                        "sync: the database refuses to let rows of the table go — kept, until \
                         the next sweep: {e}"
                    );
                }
                Err(e) => {
                    tracing::error!(
                        table = table.name,
                        "sync: the table was not swept, and is at the next sweep: {e}"
                    );
                    failed.get_or_insert(e);
                    over = None;
                    break;
                }
            }
        }
        if let Some(over) = over {
            swept.entry(table.name).or_insert_with(|| Swept {
                table: table.name.to_owned(),
                ..Swept::default()
            });
            sqlx::query(
                "INSERT INTO sync_evicted (relation, over, swept_at) VALUES ($1, $2, $3) \
                 ON CONFLICT (relation) DO UPDATE SET over = excluded.over, \
                                                      swept_at = excluded.swept_at",
            )
            .bind(table.name)
            .bind(i64::try_from(over).unwrap_or(i64::MAX))
            .bind(now)
            .execute(pool)
            .await?;
            if let Some(s) = swept.get_mut(table.name) {
                s.over = over;
            }
        }
    }
    match failed {
        Some(e) => Err(e),
        None => Ok(swept.into_values().collect()),
    }
}

/// A sweep under way: what it sweeps, as storage stands, and when.
struct Sweep<'a, P: 'static> {
    pool: &'a SqlitePool,
    codecs: &'a [Codec<P>],
    evictions: &'a Evictions,
    /// What the host says of storage, asked again before each chunk that
    /// loses rows.
    pressure: &'a (dyn Fn() -> Pressure + Sync),
    /// Unix milliseconds.
    now: i64,
}

impl<'a, P: Sync + 'static> Sweep<'a, P> {
    /// One policy of `table` swept: its age, then its cap, rows the server
    /// filed first. Answers how many rows it holds over its cap still.
    async fn policy(
        &self,
        table: &'a Table,
        evict: &Evict,
        swept: &mut BTreeMap<&'a str, Swept>,
    ) -> Result<u64, Error> {
        let (pool, codecs, evictions, now) = (self.pool, self.codecs, self.evictions, self.now);
        let pressure = (self.pressure)();
        // Each pass is built as storage stood: once the host says otherwise,
        // it stops, and the next sweep — at once — goes as it says now.
        let same = || (self.pressure)() == pressure;
        let (kids, others) = {
            let mut conn = pool.acquire().await?;
            children(&mut conn, codecs, evictions, table).await?
        };
        // What points at each record going with the table's rows keeps that
        // one, and so its parent.
        let mut grandchildren = Vec::new();
        for kid in &kids {
            let mut conn = pool.acquire().await?;
            grandchildren
                .push(crate::dialect::pointing(&mut conn, kid.table.name, kid.table.key).await?);
        }
        let parent = Over {
            table,
            alias: "t",
            now,
        };
        let keep: Vec<&str> = evict.keep.into_iter().collect();
        let pass = |phase: Phase, also: &str| -> Pass<'a> {
            let mut takes = format!(
                "{}{}{}{}{also}",
                parent.takes(phase),
                parent.not_kept(&keep),
                unpointed(&others, "t", "o"),
                newest_stays(table, "t")
            );
            let mut children = Vec::new();
            for (kid, theirs) in kids.iter().zip(&grandchildren) {
                let child = Over {
                    table: kid.table,
                    alias: "c",
                    now,
                };
                // Its own policies hold too: it goes only as the stricter
                // of the two takes it.
                let theirs_policies: Vec<&Evict> = evictions.of(kid.table.name).collect();
                let kid_wait = theirs_policies
                    .iter()
                    .filter_map(|e| e.wait(pressure))
                    .max()
                    .map(super::millis);
                let kid_phase = match (phase, kid_wait) {
                    (Phase::Any, _) if theirs_policies.iter().all(|e| e.loses(pressure)) => {
                        Phase::Any
                    }
                    (Phase::FiledSince(ours), wait) => {
                        Phase::FiledSince(ours.max(wait.unwrap_or_default()))
                    }
                    (_, Some(wait)) => Phase::FiledSince(wait),
                    (_, None) => Phase::Filed,
                };
                let kid_keep: Vec<&str> = evictions
                    .of(kid.table.name)
                    .filter_map(|e| e.keep)
                    .collect();
                let points = matching("c", &kid.from, "t", &kid.to);
                // A record pointing at the row goes with it only as this pass
                // would take it itself; else the row stays.
                takes.push_str(&format!(
                    " AND NOT EXISTS (SELECT 1 FROM {} c WHERE {points} AND NOT ({}{}{}{}))",
                    ident(kid.table.name),
                    child.takes(kid_phase),
                    child.not_kept(&kid_keep),
                    unpointed(theirs, "c", "g"),
                    newest_stays(kid.table, "c")
                ));
                children.push((kid.table, points, child.noted()));
            }
            Pass {
                table,
                takes,
                children,
                aged: evict.max_age.map(|(column, _)| millis_of("t", column)),
            }
        };
        let filed = match evict.wait(pressure) {
            Some(wait) => Phase::FiledSince(super::millis(wait)),
            None => Phase::Filed,
        };
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {}", ident(table.name)))
            .fetch_one(pool)
            .await?;
        let mut held = u64::try_from(count).unwrap_or_default();
        if let Some((column, age)) = evict.max_age {
            let cut = (now.saturating_sub(super::millis(age))) as f64 / 86_400_000.0 + 2_440_587.5;
            let old = format!(
                " AND {} AND julianday(t.{}) < {cut:.9}",
                dated("t", column),
                ident(column)
            );
            held =
                held.saturating_sub(run(pool, &pass(filed, &old), None, now, swept, &same).await?);
        }
        let Some(max) = evict.max_rows else {
            return Ok(0);
        };
        if held > max {
            held = held.saturating_sub(
                run(pool, &pass(filed, ""), Some(held - max), now, swept, &same).await?,
            );
        }
        if held > max && evict.loses(pressure) {
            held = held.saturating_sub(
                run(
                    pool,
                    &pass(Phase::Any, ""),
                    Some(held - max),
                    now,
                    swept,
                    &same,
                )
                .await?,
            );
        }
        Ok(held.saturating_sub(max))
    }
}

/// Forgets the rows `pass` takes, oldest first, up to `most` — chosen
/// outside the write lock, a chunk at a time, and taken again inside it,
/// where each chunk goes in a transaction of its own with its records and
/// their notes, and is counted. After each, it lets the lock go for as long
/// as it held it: a write of the host's that waited on it — SQLite's busy
/// handler tries again after a while no longer than it has waited — gets
/// it before the next. Answers how many of the table's rows went.
async fn run<'a>(
    pool: &SqlitePool,
    pass: &Pass<'a>,
    most: Option<u64>,
    now: i64,
    swept: &mut BTreeMap<&'a str, Swept>,
    still: &(dyn Fn() -> bool + Sync),
) -> Result<u64, Error> {
    let table = ident(pass.table.name);
    let chosen = format!(
        "SELECT t.rowid FROM {table} t WHERE t.rowid > $1 AND {} ORDER BY t.rowid LIMIT $2",
        pass.takes
    );
    let mut last = i64::MIN;
    let mut gone = 0u64;
    let mut size = CHUNK;
    loop {
        let size64 = u64::try_from(size).unwrap_or(u64::MAX);
        let left = most.map_or(size64, |most| most.saturating_sub(gone).min(size64));
        if left == 0 || !still() {
            break;
        }
        let rows: Vec<i64> = sqlx::query_scalar(&chosen)
            .bind(last)
            .bind(i64::try_from(left).unwrap_or(i64::MAX))
            .fetch_all(pool)
            .await?;
        let Some(next) = rows.last() else {
            break;
        };
        last = *next;
        let (went, held) = chunk(pool, pass, &rows, now, swept).await?;
        gone += went;
        if held > HOLD {
            size = (size / 2).max(FEWEST);
        } else if held < HOLD / 4 {
            size = (size * 2).min(CHUNK);
        }
        tokio::time::sleep(held).await;
    }
    Ok(gone)
}

/// What went of one table in a chunk: rows filed, rows lost, and the span of
/// those lost.
#[derive(Default)]
struct Went {
    filed: i64,
    lost: i64,
    from: Option<i64>,
    to: Option<i64>,
}

/// The rows of `rows` `pass` still takes, forgotten in one transaction,
/// the records pointing at them first: answers how many of the table's
/// rows went, and how long it held the write lock.
async fn chunk<'a>(
    pool: &SqlitePool,
    pass: &Pass<'a>,
    rows: &[i64],
    now: i64,
    swept: &mut BTreeMap<&'a str, Swept>,
) -> Result<(u64, Duration), Error> {
    let mut conn = pool.acquire().await?;
    let done = forget(&mut conn, pass, rows, now).await;
    if done.is_err() {
        // The database may have rolled the transaction back under it: a
        // connection that no longer knows whether it is in one goes.
        conn.close_on_drop();
    }
    let (deleted, held, went) = done?;
    for (relation, w) in went {
        let entry = swept.entry(relation).or_insert_with(|| Swept {
            table: relation.to_owned(),
            ..Swept::default()
        });
        entry.filed += u64::try_from(w.filed).unwrap_or_default();
        entry.unfiled += u64::try_from(w.lost).unwrap_or_default();
    }
    Ok((deleted, held))
}

/// What went in a chunk: how many of the table's rows, how long it held
/// the write lock, and per table what went.
type Forgot<'a> = (u64, Duration, Vec<(&'a str, Went)>);

/// [`chunk`]'s transaction, on `conn`.
async fn forget<'a>(
    conn: &mut Conn,
    pass: &Pass<'a>,
    rows: &[i64],
    now: i64,
) -> Result<Forgot<'a>, Error> {
    let table = ident(pass.table.name);
    let mut tx = sqlx::Connection::begin_with(&mut *conn, "BEGIN IMMEDIATE").await?;
    let locked = std::time::Instant::now();
    sqlx::query("INSERT INTO sync_evicting (id) VALUES (1)")
        .execute(&mut *tx)
        .await?;
    let doomed: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT t.rowid FROM {table} t \
          WHERE t.rowid IN (SELECT value FROM json_each($1)) AND {}",
        pass.takes
    ))
    .bind(json(rows))
    .fetch_all(&mut *tx)
    .await?;
    let doomed = json(&doomed);
    let mut went: Vec<(&'a str, Went)> = Vec::new();
    for (kid, points, noted) in &pass.children {
        let theirs = format!(
            "FROM {} c WHERE EXISTS (SELECT 1 FROM {table} t \
                                      WHERE t.rowid IN (SELECT value FROM json_each($1)) AND {points})",
            ident(kid.name)
        );
        let (all, lost): (i64, i64) = sqlx::query_as(&format!(
            "SELECT count(*), coalesce(sum({noted}), 0) {theirs}"
        ))
        .bind(&doomed)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(&format!(
            "DELETE FROM {} WHERE rowid IN (SELECT c.rowid {theirs})",
            ident(kid.name)
        ))
        .bind(&doomed)
        .execute(&mut *tx)
        .await?;
        if all == 0 {
            continue;
        }
        went.push((
            kid.name,
            Went {
                filed: all - lost,
                lost,
                from: (lost > 0).then_some(now),
                to: (lost > 0).then_some(now),
            },
        ));
    }
    let noted = Over {
        table: pass.table,
        alias: "t",
        now,
    }
    .noted();
    let aged = pass.aged.clone().unwrap_or_else(|| "NULL".to_owned());
    let (all, lost, from, to): (i64, i64, Option<i64>, Option<i64>) = sqlx::query_as(&format!(
        "SELECT count(*), coalesce(sum({noted}), 0), \
                min(CASE WHEN {noted} THEN {aged} END), max(CASE WHEN {noted} THEN {aged} END) \
           FROM {table} t WHERE t.rowid IN (SELECT value FROM json_each($1))"
    ))
    .bind(&doomed)
    .fetch_one(&mut *tx)
    .await?;
    let deleted = sqlx::query(&format!(
        "DELETE FROM {table} WHERE rowid IN (SELECT value FROM json_each($1))"
    ))
    .bind(&doomed)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    went.push((
        pass.table.name,
        Went {
            filed: all - lost,
            lost,
            from: (lost > 0).then(|| from.unwrap_or(now)),
            to: (lost > 0).then(|| to.unwrap_or(now)),
        },
    ));
    for (relation, w) in &went {
        if w.filed + w.lost == 0 {
            continue;
        }
        sqlx::query(
            "INSERT INTO sync_evicted (relation, filed, unfiled, unreported, unreported_from, \
                                       unreported_to) VALUES ($1, $2, $3, $3, $4, $5) \
             ON CONFLICT (relation) DO UPDATE SET \
                filed = filed + excluded.filed, unfiled = unfiled + excluded.unfiled, \
                unreported = unreported + excluded.unreported, \
                unreported_from = min(coalesce(unreported_from, excluded.unreported_from), \
                                      coalesce(excluded.unreported_from, unreported_from)), \
                unreported_to = max(coalesce(unreported_to, excluded.unreported_to), \
                                    coalesce(excluded.unreported_to, unreported_to))",
        )
        .bind(relation)
        .bind(w.filed)
        .bind(w.lost)
        .bind(w.from)
        .bind(w.to)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query("DELETE FROM sync_evicting")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let held = locked.elapsed();
    #[cfg(test)]
    HELD.lock().unwrap().push(held);
    Ok((deleted, held, went))
}

/// Offers each table's rows lost and not taken yet to the host's
/// [`OnLost`], each in a transaction of its own that marks them taken as
/// it commits.
pub(crate) async fn report(pool: &SqlitePool, evictions: &Evictions) -> Result<(), Error> {
    let Some(reporter) = &evictions.on_lost else {
        return Ok(());
    };
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT relation FROM sync_evicted WHERE unreported > 0 ORDER BY relation",
    )
    .fetch_all(pool)
    .await?;
    for table in tables {
        let mut conn = pool.acquire().await?;
        let mut tx = sqlx::Connection::begin_with(&mut *conn, "BEGIN IMMEDIATE").await?;
        let row: Option<(i64, Option<i64>, Option<i64>)> = sqlx::query_as(
            "SELECT unreported, unreported_from, unreported_to FROM sync_evicted \
              WHERE relation = $1 AND unreported > 0",
        )
        .bind(&table)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((rows, from, to)) = row else {
            continue;
        };
        let at = |millis: Option<i64>| {
            millis
                .and_then(DateTime::from_timestamp_millis)
                .unwrap_or_else(Utc::now)
        };
        let lost = Lost {
            table: table.clone(),
            rows: u64::try_from(rows).unwrap_or_default(),
            from: at(from),
            to: at(to),
        };
        if let Err(e) = reporter.report(&mut tx, lost).await {
            tracing::warn!(
                table,
                "sync: the host did not take the rows lost, offered again after the next sweep: {e}"
            );
            drop(tx);
            conn.close_on_drop();
            continue;
        }
        sqlx::query(
            "UPDATE sync_evicted SET unreported = 0, unreported_from = NULL, unreported_to = NULL \
              WHERE relation = $1",
        )
        .bind(&table)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    }
    Ok(())
}

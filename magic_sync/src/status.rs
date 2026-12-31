//! What the engine answers about itself, for a dashboard or an alarm: whether
//! each replica holds what it should, how far along it is, where one row
//! stands, and what waits for a fix. Every read takes a [`Scope`], so a host
//! shows each viewer their own replicas and nothing else; the engine knows
//! replicas only by id and by the audience each is of, and the host puts
//! names on them.
//!
//! Each read is one snapshot: called on a connection outside a transaction,
//! it opens a `REPEATABLE READ` one of its own; called inside one, that
//! transaction must be `REPEATABLE READ` or `SERIALIZABLE`.
//!
//! Every answer a dashboard reads serializes as the JSON of contract
//! [`CONTRACT`], and carries that number.

use crate::plan::{parse_key, stale, Engine, Planner, REFUSED};

pub use crate::replica::UpProgress;
use crate::Error;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Database, TransactionManager};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;

use crate::Conn;

/// The version of the JSON the answers serialize as. A field added does not
/// change it, nor does a variant added to a value that is one of a few words
/// (`ReplicaState`, `RowState`, `NoteKind`): a reader shows a word it does not
/// know as unknown, and counts it. A field removed or renamed, a variant
/// removed or renamed, or a meaning changed — a word that now stands for
/// something else — does change it, and a dashboard refuses an answer of a
/// contract it does not read.
pub const CONTRACT: u32 = 2;

/// What a status judges a replica by: how long a row it wrote may wait to be
/// filed before it is behind, how many of the keepalives it says it keeps
/// it may be quiet for before it is silent, and since when a server has
/// listened. The relay keeps the server's settings in the database
/// (`sync.settings`) when it takes its lock, so that every process that
/// reads a status judges alike, whatever settings it was built with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Judging {
    pub(crate) behind_after: chrono::TimeDelta,
    pub(crate) silent_after: i32,
    /// When the relay last took its lock: no replica is silent for a time
    /// no server listened to it. Written by [`Judging::keep`], never read
    /// from what it is handed.
    pub(crate) started_at: Option<DateTime<Utc>>,
    /// Bytes of notes a replica held or suspended may retain before a
    /// status says so (`Settings::retention_alarm`): `None`, never.
    pub(crate) retention_alarm: Option<i64>,
    /// How long the relay keeps a note done (`Settings::prune_after`): a
    /// hold refuses a mark taken longer ago. `None`, unknown.
    pub(crate) prune_after: Option<chrono::TimeDelta>,
}

impl Judging {
    /// The judging the database keeps.
    async fn kept(conn: &mut Conn) -> Result<Self, Error> {
        let (micros, silent_after, started_at): (i64, i32, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT (extract(epoch FROM behind_after) * 1000000)::int8, \
                        silent_after_keepalives, started_at \
                   FROM sync.settings",
        )
        .fetch_one(&mut *conn)
        .await?;
        Ok(Judging {
            behind_after: chrono::TimeDelta::microseconds(micros),
            silent_after,
            started_at,
            retention_alarm: None,
            prune_after: None,
        })
    }

    /// Keeps the server's settings for every process to judge by, and now
    /// as when a server started listening: what the relay writes when it
    /// takes its lock.
    pub(crate) async fn keep(self, conn: &mut Conn) -> Result<(), Error> {
        sqlx::query(
            "UPDATE sync.settings \
                SET behind_after = $1, silent_after_keepalives = $2, started_at = now(), \
                    retention_alarm = $3, prune_after = $4",
        )
        .bind(self.behind_after)
        .bind(self.silent_after)
        .bind(self.retention_alarm)
        .bind(self.prune_after)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    /// Whether the replica `r` (an alias of `sync.replicas`) has been quiet
    /// for longer than it said it would, as SQL: counted from when it was
    /// last heard, or from when a server started listening if that is
    /// later — after an outage every replica first has its keepalives to
    /// speak. Never one that said no keepalive.
    fn silent(self, r: &str) -> String {
        let heard = match self.started_at {
            Some(at) => format!(
                "greatest({r}.last_heard_at, '{}'::timestamptz)",
                at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
            ),
            None => format!("{r}.last_heard_at"),
        };
        format!(
            "coalesce({heard} + {r}.keepalive * {} < now(), false)",
            self.silent_after
        )
    }
}

/// Which of a listing's entries a read answers: up to `limit` of them, from
/// `offset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Page {
    /// Entries skipped.
    pub offset: u32,
    /// Entries answered, at most.
    pub limit: u32,
}

impl Page {
    /// Up to `limit` entries, from `offset`.
    #[must_use]
    pub const fn new(offset: u32, limit: u32) -> Self {
        Page { offset, limit }
    }
}

/// Which replicas a read covers. Only live replicas are counted: a partition
/// or every replica means its live ones, and a list is narrowed to them.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Scope<'a> {
    /// These replicas: the ones a caller may see.
    Replicas(&'a [Uuid]),
    /// Every replica of one partition.
    Partition(Uuid),
    /// Every replica of one audience, by its name.
    Audience(&'a str),
    /// Every replica.
    All,
}

/// [`Engine::progress`]: how far each replica of a scope is from holding
/// what it should.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(description = "How far each replica of a scope is from holding what it should.")
)]
#[non_exhaustive]
pub struct Progress {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// Each replica of the scope.
    pub replicas: Vec<ReplicaProgress>,
}

/// How far one replica is from holding what it should.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct ReplicaProgress {
    /// The replica.
    pub replica: Uuid,
    /// The audience it is of.
    pub audience: String,
    /// Each table the server sends down, parents first.
    pub tables: Vec<TableProgress>,
}

/// One table on one replica, counted from what the replica acknowledged
/// applying. `holds - outdated` of `should` is how far along it is; the
/// numbers never count a row as held that the replica has not confirmed.
/// Every row the engine sent it is in exactly one of `holds`, `in_flight`
/// and `to_remove`, until it confirms having let go of it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct TableProgress {
    /// The table.
    pub table: String,
    /// Rows its rules say it should hold, and those it holds because another
    /// row it holds points at them. For a table that only travels with
    /// others, what the engine decided to send it.
    pub should: i64,
    /// Rows it should hold and has confirmed it holds.
    pub holds: i64,
    /// Of those, rows changed since: a newer version is on its way or owed.
    pub outdated: i64,
    /// Rows it should hold, sent and not confirmed yet.
    pub in_flight: i64,
    /// Rows it was sent and should no longer hold: on their way out, until
    /// it confirms it let go of them.
    pub to_remove: i64,
    /// Rows set aside for it until a fix.
    pub quarantined: i64,
}

impl TableProgress {
    /// Rows it holds as they should be.
    #[must_use]
    pub fn up_to_date(&self) -> i64 {
        self.holds - self.outdated
    }
}

/// [`Engine::counts`]: how much of one table each replica of a scope holds
/// and is owed.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(description = "How much of one table each replica of a scope holds and is owed.")
)]
#[non_exhaustive]
pub struct Counts {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The table.
    pub table: String,
    /// Each replica of the scope whose audience holds the table.
    pub replicas: Vec<TableCounts>,
}

/// How much of one table one replica holds and is owed, as the engine last
/// planned it: a change it has not planned yet is in `pending` and in no
/// other number. A row refused is in `quarantined` alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct TableCounts {
    /// The replica.
    pub replica: Uuid,
    /// The audience it is of.
    pub audience: String,
    /// How what it is owed of the table is being delivered.
    pub delivery: Delivery,
    /// Rows its rules say it should hold: those of `holds`, `sending` and
    /// `queued`, and those set aside that it should. For a table that only
    /// travels with others, what the engine decided to send it.
    pub should: i64,
    /// Rows it should hold and has confirmed it holds, of whatever version.
    pub holds: i64,
    /// Rows it should hold, sent — or sent again, changed — and not
    /// confirmed yet.
    pub sending: i64,
    /// Rows it should hold whose message has not been sent yet.
    pub queued: i64,
    /// Rows its rules do not send it, held because another row it holds
    /// points at them: in none of the other numbers. None for a table that
    /// only travels with others.
    pub referenced: i64,
    /// Rows it was sent and should no longer hold, until it confirms it let
    /// go of them.
    pub to_remove: i64,
    /// Rows set aside for it until a fix.
    pub quarantined: i64,
    /// Changes not planned yet that may change these numbers, those that
    /// wait for a fix included.
    pub pending: i64,
}

/// How what a replica is owed of a table is being delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Delivery {
    /// It confirmed everything planned for it.
    Settled,
    /// It is owed rows, and none of what waits for it has been sent yet: on
    /// a server that sends in turns, its turn has not come.
    Waiting,
    /// It is being sent what it is owed, or was sent all of it and has not
    /// confirmed it.
    Sending,
    /// It is owed rows, and sending to it fails, or it stopped confirming
    /// and lost its turn: it is sent the rest when it is tried again, or its
    /// turn comes again.
    Stalled,
}

/// [`Engine::row_progress`]: where one row stands on each replica of a scope
/// that holds it, should, or is owed it.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(
        description = "Where one row stands on each replica of a scope that holds it, should, or is owed it."
    )
)]
#[non_exhaustive]
pub struct RowProgress {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// Each replica of the scope the row is something to.
    pub places: Vec<RowPlace>,
}

/// Where one row stands on one replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RowPlace {
    /// The replica.
    pub replica: Uuid,
    /// The audience it is of.
    pub audience: String,
    /// What the row is to it.
    pub state: RowState,
}

/// What one row is to one replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RowState {
    /// It holds the row as it is.
    Holds,
    /// It holds an older version; the newer one is on its way or owed.
    Outdated,
    /// Sent, not yet confirmed.
    OnItsWay,
    /// It should hold the row and does not yet.
    Missing,
    /// It was sent the row and should no longer hold it, and has not
    /// confirmed that it let go of it.
    Leaving,
    /// Set aside for it until a fix.
    Quarantined,
}

pub use crate::lifecycle::{Lifecycle, Retained, Retention};
pub use crate::wish::WishState;

/// How many of a replica's wishes stand where: those it carried out are
/// the rest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct WishCounts {
    /// Not answered yet.
    pub pending: i64,
    /// Waiting until the replica can carry them out.
    pub waiting: i64,
    /// Refused by the replica.
    pub refused: i64,
    /// Superseded: the setting changed on the replica first.
    pub superseded: i64,
}

/// One wish, as [`Engine::wishes`] lists it.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(description = "One wish, as the wishes of a scope list it.")
)]
#[non_exhaustive]
pub struct WishEntry {
    /// The replica it is for.
    pub replica: Uuid,
    /// The setting's table.
    pub table: String,
    /// The setting row's key.
    pub key: String,
    /// Where it stands.
    pub state: WishState,
    /// Why, for an answer that says: refused, superseded or waiting.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub reason: Option<String>,
    /// What the host said of it when it wished it.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub note: Option<String>,
    /// When it was wished.
    pub wished_at: DateTime<Utc>,
    /// When the replica answered it, by its clock.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub answered_at: Option<DateTime<Utc>>,
}

/// [`Engine::wishes`]: one page of the wishes of a scope's replicas, those
/// that need attention first.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(
        description = "One page of the wishes of a scope's replicas, those that need attention first."
    )
)]
#[non_exhaustive]
pub struct WishListing {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The server's time when the answer was read.
    pub now: DateTime<Utc>,
    /// The state the page was asked for (`None`: every state).
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub state: Option<WishState>,
    /// Where in the list the page begins.
    pub offset: u32,
    /// The page.
    pub wishes: Listed<WishEntry>,
}

/// Where a replica stands, in one word: the first of these that applies.
/// Ordered worst first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReplicaState {
    /// Something of its own is set aside until a fix is deployed: a row it
    /// is owed and cannot be sent or could not take, a row it sent that
    /// could not be filed, or a change of it alone the planner could not
    /// plan.
    AwaitingFix,
    /// Sends to it fail; it is tried again at `retry_at`.
    Unreachable,
    /// It said how long it stays quiet at most, and has said nothing for
    /// several times that: it is off, or cut off — nothing on the server's
    /// side tells which.
    Silent,
    /// Changes are on their way to it, or from it, and wait — rows it wrote
    /// that have waited to be filed longer than the server lets them, or that
    /// cannot go as they are; rows that flow are not waiting — or held back: by a
    /// change the planner set aside that may concern it, or by the replica,
    /// a row of its own it deleted that waits to be sent again — or a wish
    /// of its settings it has not answered yet; or it is sent nothing,
    /// suspended or forgotten (its `lifecycle`), and the changes it lacks
    /// wait for it to resume.
    CatchingUp,
    /// It holds what it should, and the server has filed everything it last
    /// said it wrote.
    Synced,
}

/// How many replicas are in each state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct ReplicaCounts {
    /// Replicas whose state is `awaiting_fix`.
    pub awaiting_fix: i64,
    /// Replicas whose state is `unreachable`.
    pub unreachable: i64,
    /// Replicas whose state is `silent`.
    pub silent: i64,
    /// Replicas whose state is `catching_up`.
    pub catching_up: i64,
    /// Replicas whose state is `synced`.
    pub synced: i64,
}

impl ReplicaState {
    /// The state of a replica, the first of these that holds: changes of its
    /// own waiting for a fix, sends to it failing, its silence, anything on
    /// its way. Every read that says a replica's state settles it here.
    const fn settled(awaiting_fix: i64, failures: i32, silent: bool, catching_up: bool) -> Self {
        if awaiting_fix > 0 {
            ReplicaState::AwaitingFix
        } else if failures > 0 {
            ReplicaState::Unreachable
        } else if silent {
            ReplicaState::Silent
        } else if catching_up {
            ReplicaState::CatchingUp
        } else {
            ReplicaState::Synced
        }
    }
}

impl ReplicaCounts {
    fn of(&mut self, state: ReplicaState) -> &mut i64 {
        match state {
            ReplicaState::AwaitingFix => &mut self.awaiting_fix,
            ReplicaState::Unreachable => &mut self.unreachable,
            ReplicaState::Silent => &mut self.silent,
            ReplicaState::CatchingUp => &mut self.catching_up,
            ReplicaState::Synced => &mut self.synced,
        }
    }
}

/// One replica, from what the engine records about it: nothing here counts
/// the rows it should hold, so it costs the same for a fleet as for one.
/// Whether it is synced is exact all the same: a change it lacks is either a
/// note not yet planned, a message it has not confirmed, or set aside.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct ReplicaOverview {
    /// The replica.
    pub replica: Uuid,
    /// The audience it is of.
    pub audience: String,
    /// Where it stands, in one word.
    pub state: ReplicaState,
    /// Where it is in its life on the server: sent to (`provisioning`,
    /// `running`), `suspended`, or `forgotten` while the host counts it
    /// live. [`Engine::retention`] says what one suspended retains.
    pub lifecycle: Lifecycle,
    /// Since when it is in that state — for one sent to, since it was last
    /// made so: provisioned when it became live, or resumed.
    pub lifecycle_since: DateTime<Utc>,
    /// When the mark it is suspended at was taken: it has been sent
    /// nothing since, and the changes after it are kept for it. `None` for
    /// one not suspended, or suspended before it confirmed a snapshot.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub marked_at: Option<DateTime<Utc>>,
    /// Changes noted and not yet planned that may concern it.
    pub pending: i64,
    /// Messages written for it that the transport has not taken yet: what
    /// waits for it, in order, while it cannot be reached.
    pub owed: i64,
    /// Changes the planner set aside that may concern it.
    pub parked: i64,
    /// Whether it has messages it has not said it applied.
    pub unconfirmed: bool,
    /// Rows set aside for it until a fix.
    pub quarantined: i64,
    /// Rows it sent that wait in the inbox until a fix, those a device that
    /// was this replica before sent included.
    pub unfiled: i64,
    /// What of its own waits for a fix: its rows set aside until one (not
    /// those held back behind them), the rows it sent that wait in the
    /// inbox, and the changes of it alone the planner set aside. More than
    /// none is what makes it `awaiting_fix`.
    pub awaiting_fix: i64,
    /// Sends to it that failed in a row.
    pub failures: i32,
    /// The last failed send's error — or, failing none, why what waited for
    /// it was last dropped and it was provisioned again.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub last_error: Option<String>,
    /// When it is tried again, while it waits out a failure.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub retry_at: Option<DateTime<Utc>>,
    /// When it was last sent a message.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub sent_at: Option<DateTime<Utc>>,
    /// When it last said it applied one.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub applied_at: Option<DateTime<Utc>>,
    /// While it has messages it has not said it applied: since it last
    /// moved — its last send or its last confirmation, whichever came later.
    /// How long a replica has not answered.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub waiting_since: Option<DateTime<Utc>>,
    /// When the server last heard from it: an upload of any kind.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub last_heard_at: Option<DateTime<Utc>>,
    /// Why comparing its digests with what the server records last failed —
    /// it took longer than the server's `compare_timeout` setting, or the
    /// database failed — while no comparison has read what it holds to the
    /// end since: digests not due yet, dropped out of date, or of no table
    /// it compares, leave it shown.
    /// They are compared again when it next sends them. Its uploads are
    /// filed all the same.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub compare_failure: Option<String>,
    /// When that comparison failed.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub compare_failed_at: Option<DateTime<Utc>>,
    /// Digests of it kept to be compared and dropped out of date: the
    /// server sent it more, or a later upload of it changed what they are
    /// compared with — let go of a row it held, refused one, wrote a row of
    /// a setting or answered a wish — before they were compared, or before a
    /// difference they showed was acted on. Digests replaced by later ones
    /// are not counted. A count that keeps rising is a replica never
    /// compared: one so busy that what the server records of it moves on
    /// each time before its digests are read.
    pub digests_dropped: i64,
    /// When digests of it were last dropped out of date.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub digests_dropped_at: Option<DateTime<Utc>>,
    /// What it last said it wrote and the server has not filed, per table:
    /// `None` until it says.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub backlog: Option<Backlog>,
    /// When the server last filed a row of each table from it, by table.
    pub filed: Vec<TableFiled>,
    /// Its settings' wishes, by where they stand.
    pub wishes: WishCounts,
    /// The tables it maps at another version than its audience declares —
    /// one that never said a version maps every table at the empty one —
    /// or holds rows of sent while it did: a refresh of such a table is not
    /// sent it, and what was sent it meanwhile goes again once it says the
    /// version declared. Empty while it is of every version declared.
    pub lagging: Vec<TableLagging>,
}

/// A table a replica maps at another version than its audience declares,
/// or holds rows of it read otherwise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct TableLagging {
    /// The table.
    pub table: String,
    /// The version of its mapping the audience declares: empty, none.
    pub declared: String,
    /// The version the replica last said it maps it at: `None`, it never
    /// said one.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub said: Option<String>,
    /// Rows of it the replica holds that go again once it says the version
    /// declared: sent while it read the table otherwise, or written
    /// otherwise since.
    pub lagged: i64,
}

/// What a replica wrote and the server has not filed, as of when it said so.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Backlog {
    /// Each table with something on its way.
    pub tables: Vec<UpTable>,
    /// When the replica said so.
    pub at: DateTime<Utc>,
}

/// One table of a replica's backlog, and whether its rows wait.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct UpTable {
    /// What the replica said of it.
    #[serde(flatten)]
    pub progress: UpProgress,
    /// Its rows wait, and hold the replica back: some cannot go as they
    /// are, or the oldest was written longer than the server's
    /// `behind_after` setting ago — or, of a replica that says no age,
    /// some have not gone. Rows written a moment ago flow.
    pub waits: bool,
}

impl Backlog {
    /// What a replica said at `at` it holds unsent, each table judged as
    /// the server judges it `now`: one whose rows were written longer than
    /// `behind_after` ago waits. The one way a status and [`backlog_of`]
    /// read a backlog.
    fn judged(
        tables: Vec<crate::filing::Said>,
        at: DateTime<Utc>,
        now: DateTime<Utc>,
        judging: &Judging,
    ) -> Self {
        let since = now.checked_sub_signed(judging.behind_after);
        Backlog {
            tables: tables
                .into_iter()
                .map(|t| {
                    let progress = t.progress(at);
                    let waits = progress.waits(since);
                    UpTable { progress, waits }
                })
                .collect(),
            at,
        }
    }
}

/// What `replica` last said it wrote and the server has not filed, judged
/// as a status judges it — its overview's `backlog`, read alone, with no
/// engine and no scope: for a host's own question about one replica, such
/// as whether what it wrote of a table before a moment has all been filed.
/// `None` until it says, or for a replica the server has no record of.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn backlog_of(conn: &mut Conn, replica: Uuid) -> Result<Option<Backlog>, Error> {
    let judging = Judging::kept(conn).await?;
    /// What it said it holds unsent, when, and the server's time now.
    type Said = (
        Option<sqlx::types::Json<Vec<crate::filing::Said>>>,
        Option<DateTime<Utc>>,
        DateTime<Utc>,
    );
    let said: Option<Said> = sqlx::query_as(
        "SELECT backlog, backlog_at, now() FROM sync.replicas WHERE replica_id = $1",
    )
    .bind(replica)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((Some(tables), Some(at), now)) = said else {
        return Ok(None);
    };
    Ok(Some(Backlog::judged(tables.0, at, now, &judging)))
}

/// When the server last filed a row of one table from a replica: a table
/// whose rows flow was filed a moment ago.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct TableFiled {
    /// The table.
    pub table: String,
    /// When a row of it was last filed.
    pub last_filed_at: DateTime<Utc>,
}

/// One table over the replicas of a scope: every figure zero means each of
/// them holds it as it should. It is read without counting what any replica
/// should hold, or which of them a pending change will reach.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct TableOverview {
    /// The table.
    pub table: String,
    /// The audience it is the table of: a table two audiences hold is
    /// listed once for each, over its replicas.
    pub audience: String,
    /// Every figure below is zero.
    pub synced: bool,
    /// Changes to its rows not yet planned.
    pub pending: i64,
    /// Changes to its rows the planner set aside until a fix.
    pub parked: i64,
    /// Rows sent and not confirmed yet.
    pub in_flight: i64,
    /// Rows set aside until a fix.
    pub quarantined: i64,
    /// Uploaded rows waiting in the inbox until a fix.
    pub unfiled: i64,
    /// Replicas with a row of it in flight, set aside or unfiled. A change
    /// not yet planned is counted in `pending`, not here: who it goes to is
    /// what planning decides.
    pub replicas: i64,
}

/// What the engine is waiting on, over a scope: each entry is either the
/// infrastructure (wait) or a bug (deploy a fix) — never data to repair by
/// hand. Lists are cut at the limit the read was given; `total` is uncut.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Health {
    /// Nothing waits for a fix. A replica out of reach is not unhealthy — it
    /// is the network's to settle, and listed in `failing`; nor is a
    /// backlog, unless it stops draining, which `oldest` shows.
    pub healthy: bool,
    /// Changes noted and not yet planned.
    pub pending: i64,
    /// When the oldest change not yet planned was noted.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub oldest: Option<DateTime<Utc>>,
    /// Changes the planner set aside until a fix.
    pub parked: Listed<Parked>,
    /// Rows set aside for a replica until a fix.
    pub quarantine: Listed<Quarantined>,
    /// What replicas sent that waits in the inbox until a fix.
    pub inbox: Listed<Unfiled>,
    /// Replicas that sends keep failing to.
    pub failing: Listed<Failing>,
    /// Replicas whose state is `silent` — they have said nothing for longer
    /// than they said they would: off, or cut off — the longest quiet first.
    /// Not unhealthy, as one out of reach is not.
    pub silent: Listed<Silent>,
}

impl Default for Health {
    /// Nothing waits, so nothing needs a fix.
    fn default() -> Self {
        Health {
            healthy: true,
            pending: 0,
            oldest: None,
            parked: Listed::default(),
            quarantine: Listed::default(),
            inbox: Listed::default(),
            failing: Listed::default(),
            silent: Listed::default(),
        }
    }
}

/// The entries of a list a read asked for, and how many there are in all.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Listed<T> {
    /// How many there are in all.
    pub total: i64,
    /// The first of them, up to the limit the read was given.
    pub first: Vec<T>,
}

impl<T> Listed<T> {
    /// The first `limit` of `all`.
    fn of(all: Vec<T>, limit: u32) -> Self {
        Listed {
            total: i64::try_from(all.len()).unwrap_or(i64::MAX),
            first: all
                .into_iter()
                .take(usize::try_from(limit).unwrap_or(usize::MAX))
                .collect(),
        }
    }
}

impl<T> Default for Listed<T> {
    fn default() -> Self {
        Listed {
            total: 0,
            first: Vec::new(),
        }
    }
}

/// What a note asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NoteKind {
    /// A row of `table` changed.
    Row,
    /// A row joined or left a group.
    Members,
    /// A group was given to or taken from `replica`.
    Assigned,
    /// What a routed table's view reads of `table` changed: the view is
    /// asked again for every replica of a partition. Or a deploy changed
    /// `table`'s rule, or how its rows are written: what its rules send, or
    /// its rows as they are written now, compared with what each replica
    /// holds.
    Rerouted,
    /// `replica` is provisioned again.
    Resync,
}

/// A change the planner set aside.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Parked {
    /// The note's number.
    pub id: i64,
    /// What it asks for.
    pub kind: NoteKind,
    /// The table it is of, for a row or a group — for a re-route, as SQL
    /// names it.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub table: Option<String>,
    /// The row's key, for a row.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub key: Option<String>,
    /// The replica it is about.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub replica: Option<Uuid>,
    /// How many times it was planned and failed.
    pub attempts: i32,
    /// Why it failed last.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub last_error: Option<String>,
    /// When it was set aside.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub parked_at: Option<DateTime<Utc>>,
}

/// A row set aside for one replica.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Quarantined {
    /// The replica it is set aside for.
    pub replica: Uuid,
    /// Its table.
    pub table: String,
    /// Its key.
    pub key: String,
    /// Why it could not go, or could not be taken.
    pub reason: String,
    /// When it was first set aside.
    pub first_at: DateTime<Utc>,
    /// When it last failed.
    pub last_at: DateTime<Utc>,
    /// How many times it failed.
    pub attempts: i32,
}

/// What a replica sent that the server could not file: a row, or a delete.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Unfiled {
    /// Its number in the inbox.
    pub id: i64,
    /// The replica that sent it, or that the device that sent it was before.
    pub replica: Uuid,
    /// The table of the row, or of the delete.
    pub table: String,
    /// Why it could not be filed.
    pub reason: String,
    /// When it first could not be filed.
    pub first_at: DateTime<Utc>,
    /// When filing it last failed.
    pub last_at: DateTime<Utc>,
    /// How many times filing it failed.
    pub attempts: i32,
}

/// A replica that sends keep failing to.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Failing {
    /// The replica.
    pub replica: Uuid,
    /// Sends to it that failed in a row.
    pub failures: i32,
    /// The last failed send's error.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub last_error: Option<String>,
    /// When it is tried again.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub retry_at: Option<DateTime<Utc>>,
}

/// A replica that has said nothing for longer than it said it would.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Silent {
    /// The replica.
    pub replica: Uuid,
    /// When the server last heard from it.
    pub last_heard_at: DateTime<Utc>,
}

/// The stored forms of the answers' entries: the types are the contract's,
/// and how a table's row becomes one stays out of the API.
mod stored {
    use super::{Failing, NoteKind, Parked, Quarantined, Unfiled};
    use sqlx::postgres::PgRow;
    use sqlx::Row as _;

    /// A note of a kind this build does not know, a later build's, is
    /// `None`: the listing reads none — it asks for what [`READABLE`]
    /// admits — and the count counts it.
    ///
    /// [`READABLE`]: crate::plan::READABLE
    pub(super) fn parked(row: PgRow) -> sqlx::Result<Option<Parked>> {
        let kind = match row.try_get::<String, _>("kind")?.as_str() {
            "row" | "retry" => NoteKind::Row,
            "members" => NoteKind::Members,
            "assigned" => NoteKind::Assigned,
            "rerouted" | "reruled" | "refresh" | "rebase" => NoteKind::Rerouted,
            "resync" => NoteKind::Resync,
            _ => return Ok(None),
        };
        Ok(Some(Parked {
            id: row.try_get("id")?,
            kind,
            table: row.try_get("table")?,
            key: row.try_get("key")?,
            replica: row.try_get("replica")?,
            attempts: row.try_get("attempts")?,
            last_error: row.try_get("last_error")?,
            parked_at: row.try_get("parked_at")?,
        }))
    }

    pub(super) fn quarantined(row: PgRow) -> sqlx::Result<Quarantined> {
        Ok(Quarantined {
            replica: row.try_get("replica")?,
            table: row.try_get("table")?,
            key: row.try_get("key")?,
            reason: row.try_get("reason")?,
            first_at: row.try_get("first_at")?,
            last_at: row.try_get("last_at")?,
            attempts: row.try_get("attempts")?,
        })
    }

    pub(super) fn unfiled(row: PgRow) -> sqlx::Result<Unfiled> {
        Ok(Unfiled {
            id: row.try_get("id")?,
            replica: row.try_get("replica")?,
            table: row.try_get("table")?,
            reason: row.try_get("reason")?,
            first_at: row.try_get("first_at")?,
            last_at: row.try_get("last_at")?,
            attempts: row.try_get("attempts")?,
        })
    }

    /// A wish as [`Engine::wishes`](super::Engine::wishes) reads it, with
    /// how many its listing has in all.
    #[derive(sqlx::FromRow)]
    pub(super) struct Wished {
        replica: uuid::Uuid,
        table: String,
        key: String,
        state: String,
        reason: Option<String>,
        note: Option<String>,
        wished_at: chrono::DateTime<chrono::Utc>,
        answered_at: Option<chrono::DateTime<chrono::Utc>>,
        pub(super) total: i64,
    }

    impl Wished {
        pub(super) fn entry(self) -> super::WishEntry {
            super::WishEntry {
                replica: self.replica,
                table: self.table,
                key: self.key,
                state: super::WishState::shown(&self.state),
                reason: self.reason,
                note: self.note,
                wished_at: self.wished_at,
                answered_at: self.answered_at,
            }
        }
    }

    pub(super) fn failing(row: PgRow) -> sqlx::Result<Failing> {
        Ok(Failing {
            replica: row.try_get("replica")?,
            failures: row.try_get("failures")?,
            last_error: row.try_get("last_error")?,
            retry_at: row.try_get("retry_at")?,
        })
    }
}

/// [`Engine::overview`]: everything a dashboard shows first, in one read.
/// Its size does not grow with the fleet: the replicas are counted per
/// state, and listed worst first up to the limit; [`Engine::listing`] pages
/// through the rest.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(
        description = "Everything a dashboard shows first, in one read. Its size does not grow with the fleet: the replicas are counted per state, and listed worst first up to the limit; the listing pages through the rest."
    )
)]
#[non_exhaustive]
pub struct Overview {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The server's time when the answer was read: every time in it is the
    /// server's, and how long ago one was is measured from this.
    pub now: DateTime<Utc>,
    /// What the engine waits on.
    pub health: Health,
    /// How many replicas are in each state.
    pub states: ReplicaCounts,
    /// The replicas that need attention most, worst first.
    pub replicas: Listed<ReplicaOverview>,
    /// Each table the server sends down, parents first.
    pub tables: Vec<TableOverview>,
    /// How far the fingerprints of what replicas were sent before the
    /// engine kept them are taken: engine-wide, whatever the scope.
    pub baseline: Baseline,
}

/// The job that fingerprints each row a replica holds as it was sent
/// (`sync.held.sent_hash`), for the rows sent before the engine kept the
/// fingerprints: the relay takes them a batch at a time beside its passes,
/// sending nothing. Every row sent since has its fingerprint from the send.
/// Engine-wide: it counts every replica's rows, whatever the scope.
///
/// A row its replica refused is counted nowhere: what it holds the server
/// does not know, and the engine sends it again whatever it was sent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Baseline {
    /// The job went over every row held without a fingerprint, and took
    /// every one that can have one: `missing` is none. The rows in `never`
    /// do not hold it back.
    pub done: bool,
    /// Rows the job fingerprinted.
    pub hashed: i64,
    /// Rows held without a fingerprint that may still have one: exact once
    /// the job went over them all, and at most that many while a sweep goes
    /// — a row sent meanwhile has its fingerprint before the job reaches it.
    /// Those it went over and could not fingerprint yet — their table not
    /// loading, a row not encoding, a send of the row still to go, which
    /// fingerprints it — it tries again when the relay starts and on its
    /// retry timer, unless a send fingerprints them first.
    pub missing: i64,
    /// Rows held without a fingerprint that will never have one, by why:
    /// as the job found them, so far in a sweep under way.
    pub never: Unhashable,
    /// When the job should be done, at the pace it has gone so far: `None`
    /// when it is, or has not begun.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub finishes_at: Option<DateTime<Utc>>,
}

/// The rows held that the job that fingerprints what was sent before left
/// without a fingerprint for good, by why — each counted once, under the
/// first of these that holds. None holds `Baseline::done` back. A row sent
/// again has its fingerprint from the send, and leaves these; and another
/// sweep, begun while rows are `missing`, looks at them again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(
        description = "The rows held that the job that fingerprints what was sent before left without a fingerprint for good, by why: each counted once, under the first of these that holds. None holds the baseline's `done` back. A row sent again has its fingerprint from the send, and leaves these; and another sweep, begun while rows are `missing`, looks at them again."
    )
)]
#[non_exhaustive]
pub struct Unhashable {
    /// Its replica is of no audience this build declares, or its audience
    /// holds no such table: nothing the engine plans sends it.
    pub no_audience: i64,
    /// Its key no longer parses as its table's key, or not as the engine
    /// writes one: its type changed since it was sent.
    pub unparsable_key: i64,
    /// The row is gone from the server, and its replica did not refuse its
    /// delete: what goes of it is a delete, if anything.
    pub gone: i64,
    /// It changed since it was sent, and no change of it, retry, setting
    /// aside or provisioning of its replica is still to be planned: the
    /// engine does not send it again until it changes again.
    pub stale: i64,
}

impl Unhashable {
    /// Every row counted, whatever why.
    #[must_use]
    pub fn total(&self) -> i64 {
        self.no_audience + self.unparsable_key + self.gone + self.stale
    }
}

/// [`Engine::states`]: where every replica of a scope stands, in one word
/// each, worst first — what a map of the fleet colours it by, with no
/// figure beside.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(
        description = "Where every replica of a scope stands, in one word each, worst first: what a map of the fleet colours it by, with no figure beside."
    )
)]
#[non_exhaustive]
pub struct States {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The server's time when the answer was read.
    pub now: DateTime<Utc>,
    /// Every replica of the scope.
    pub replicas: Vec<StateEntry>,
}

/// Where one replica stands, in one word.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct StateEntry {
    /// The replica.
    pub replica: Uuid,
    /// The audience it is of.
    pub audience: String,
    /// Where it stands.
    pub state: ReplicaState,
}

/// [`Engine::listing`]: one page of the replicas, worst first.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(description = "One page of the replicas, worst first.")
)]
#[non_exhaustive]
pub struct Listing {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The server's time when the answer was read.
    pub now: DateTime<Utc>,
    /// The state the page was asked for (`None`: every state).
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub state: Option<ReplicaState>,
    /// Where in the list the page begins.
    pub offset: u32,
    /// The page.
    pub replicas: Listed<ReplicaOverview>,
}

// The engine's own words for what failed — a driver's error, a row's
// refusal, a comparison's failure, a panic a replica caught — name tables,
// columns and hosts a stranger reading an answer should not see. A server
// that keeps them in its log answers without them: every answer that can
// hold them has `redacted()` — `Overview`, `Listing` (and `Health` and
// `ReplicaOverview` within them) and `WishListing`. `States`, `Progress`,
// `RowProgress`, `Loads` and `Retention` hold none.
//
// Every type an answer holds is taken apart field by field below, with no
// `..`: a field added to any of them does not build until it is said here
// whether it carries such words. The names of tables, keys, audiences and
// versions are the answer's own, not the engine's words, and stay.

impl Overview {
    /// The answer without the engine's words for what failed: every
    /// `last_error` and `compare_failure` is `None`, every `reason` empty.
    /// How many failed, and when, stay.
    #[must_use]
    pub fn redacted(self) -> Self {
        self.redact()
    }
}

impl Listing {
    /// The page without the engine's words for what failed: each replica's
    /// `last_error` and `compare_failure` are `None`. How many failed, and
    /// when, stay.
    #[must_use]
    pub fn redacted(self) -> Self {
        self.redact()
    }
}

impl Health {
    /// What the engine waits on, without its words for what failed: every
    /// `last_error` is `None`, every `reason` empty.
    #[must_use]
    pub fn redacted(self) -> Self {
        self.redact()
    }
}

impl WishListing {
    /// The page without the words a replica's engine added to its own
    /// reasons: a reason that is the engine's and carried a database's
    /// error or a panic's message keeps the engine's part alone (`this
    /// replica's database refuses it`, `its handler panicked`). Every other
    /// reason — the engine's own sentences, and a handler's, which are the
    /// host's words — stays as it is, as does the host's `note`.
    #[must_use]
    pub fn redacted(self) -> Self {
        self.redact()
    }
}

impl ReplicaOverview {
    /// The replica without the engine's words for what failed:
    /// `last_error` and `compare_failure` are `None`; `compare_failed_at`
    /// stays.
    #[must_use]
    pub fn redacted(self) -> Self {
        self.redact()
    }
}

/// A part of an answer, without the engine's words for what failed.
trait Redact {
    fn redact(self) -> Self;
}

impl<T: Redact> Redact for Vec<T> {
    fn redact(self) -> Self {
        self.into_iter().map(Redact::redact).collect()
    }
}

impl<T: Redact> Redact for Option<T> {
    fn redact(self) -> Self {
        self.map(Redact::redact)
    }
}

impl<T: Redact> Redact for Listed<T> {
    fn redact(self) -> Self {
        let Listed { total, first } = self;
        Listed {
            total,
            first: first.redact(),
        }
    }
}

impl Redact for Overview {
    fn redact(self) -> Self {
        let Overview {
            contract,
            now,
            health,
            states,
            replicas,
            tables,
            baseline,
        } = self;
        Overview {
            contract,
            now,
            health: health.redact(),
            states: states.redact(),
            replicas: replicas.redact(),
            tables: tables.redact(),
            baseline: baseline.redact(),
        }
    }
}

impl Redact for WishListing {
    fn redact(self) -> Self {
        let WishListing {
            contract,
            now,
            state,
            offset,
            wishes,
        } = self;
        WishListing {
            contract,
            now,
            state,
            offset,
            wishes: wishes.redact(),
        }
    }
}

impl Redact for WishEntry {
    fn redact(self) -> Self {
        let WishEntry {
            replica,
            table,
            key,
            state,
            reason,
            note,
            wished_at,
            answered_at,
        } = self;
        WishEntry {
            replica,
            table,
            key,
            state,
            reason: reason.map(crate::wish::undetailed),
            note,
            wished_at,
            answered_at,
        }
    }
}

impl Redact for Listing {
    fn redact(self) -> Self {
        let Listing {
            contract,
            now,
            state,
            offset,
            replicas,
        } = self;
        Listing {
            contract,
            now,
            state,
            offset,
            replicas: replicas.redact(),
        }
    }
}

impl Redact for Health {
    fn redact(self) -> Self {
        let Health {
            healthy,
            pending,
            oldest,
            parked,
            quarantine,
            inbox,
            failing,
            silent,
        } = self;
        Health {
            healthy,
            pending,
            oldest,
            parked: parked.redact(),
            quarantine: quarantine.redact(),
            inbox: inbox.redact(),
            failing: failing.redact(),
            silent: silent.redact(),
        }
    }
}

impl Redact for ReplicaOverview {
    fn redact(self) -> Self {
        let ReplicaOverview {
            replica,
            audience,
            state,
            lifecycle,
            lifecycle_since,
            marked_at,
            pending,
            owed,
            parked,
            unconfirmed,
            quarantined,
            unfiled,
            awaiting_fix,
            failures,
            last_error: _,
            retry_at,
            sent_at,
            applied_at,
            waiting_since,
            last_heard_at,
            compare_failure: _,
            compare_failed_at,
            digests_dropped,
            digests_dropped_at,
            backlog,
            filed,
            wishes,
            lagging,
        } = self;
        ReplicaOverview {
            replica,
            audience,
            state,
            lifecycle,
            lifecycle_since,
            marked_at,
            pending,
            owed,
            parked,
            unconfirmed,
            quarantined,
            unfiled,
            awaiting_fix,
            failures,
            last_error: None,
            retry_at,
            sent_at,
            applied_at,
            waiting_since,
            last_heard_at,
            compare_failure: None,
            compare_failed_at,
            digests_dropped,
            digests_dropped_at,
            backlog: backlog.redact(),
            filed: filed.redact(),
            wishes: wishes.redact(),
            lagging: lagging.redact(),
        }
    }
}

impl Redact for Parked {
    fn redact(self) -> Self {
        let Parked {
            id,
            kind,
            table,
            key,
            replica,
            attempts,
            last_error: _,
            parked_at,
        } = self;
        Parked {
            id,
            kind,
            table,
            key,
            replica,
            attempts,
            last_error: None,
            parked_at,
        }
    }
}

impl Redact for Quarantined {
    fn redact(self) -> Self {
        let Quarantined {
            replica,
            table,
            key,
            reason: _,
            first_at,
            last_at,
            attempts,
        } = self;
        Quarantined {
            replica,
            table,
            key,
            reason: String::new(),
            first_at,
            last_at,
            attempts,
        }
    }
}

impl Redact for Unfiled {
    fn redact(self) -> Self {
        let Unfiled {
            id,
            replica,
            table,
            reason: _,
            first_at,
            last_at,
            attempts,
        } = self;
        Unfiled {
            id,
            replica,
            table,
            reason: String::new(),
            first_at,
            last_at,
            attempts,
        }
    }
}

impl Redact for Failing {
    fn redact(self) -> Self {
        let Failing {
            replica,
            failures,
            last_error: _,
            retry_at,
        } = self;
        Failing {
            replica,
            failures,
            last_error: None,
            retry_at,
        }
    }
}

impl Redact for Silent {
    fn redact(self) -> Self {
        let Silent {
            replica,
            last_heard_at,
        } = self;
        Silent {
            replica,
            last_heard_at,
        }
    }
}

impl Redact for ReplicaCounts {
    fn redact(self) -> Self {
        let ReplicaCounts {
            awaiting_fix,
            unreachable,
            silent,
            catching_up,
            synced,
        } = self;
        ReplicaCounts {
            awaiting_fix,
            unreachable,
            silent,
            catching_up,
            synced,
        }
    }
}

impl Redact for TableOverview {
    fn redact(self) -> Self {
        let TableOverview {
            table,
            audience,
            synced,
            pending,
            parked,
            in_flight,
            quarantined,
            unfiled,
            replicas,
        } = self;
        TableOverview {
            table,
            audience,
            synced,
            pending,
            parked,
            in_flight,
            quarantined,
            unfiled,
            replicas,
        }
    }
}

impl Redact for Baseline {
    fn redact(self) -> Self {
        let Baseline {
            done,
            hashed,
            missing,
            never,
            finishes_at,
        } = self;
        Baseline {
            done,
            hashed,
            missing,
            never: never.redact(),
            finishes_at,
        }
    }
}

impl Redact for Unhashable {
    fn redact(self) -> Self {
        let Unhashable {
            no_audience,
            unparsable_key,
            gone,
            stale,
        } = self;
        Unhashable {
            no_audience,
            unparsable_key,
            gone,
            stale,
        }
    }
}

impl Redact for Backlog {
    fn redact(self) -> Self {
        let Backlog { tables, at } = self;
        Backlog {
            tables: tables.redact(),
            at,
        }
    }
}

impl Redact for UpTable {
    fn redact(self) -> Self {
        let UpTable { progress, waits } = self;
        UpTable {
            progress: progress.redact(),
            waits,
        }
    }
}

impl Redact for UpProgress {
    fn redact(self) -> Self {
        let UpProgress {
            table,
            unsent,
            unfiled,
            set_aside,
            oldest_at,
        } = self;
        UpProgress {
            table,
            unsent,
            unfiled,
            set_aside,
            oldest_at,
        }
    }
}

impl Redact for TableFiled {
    fn redact(self) -> Self {
        let TableFiled {
            table,
            last_filed_at,
        } = self;
        TableFiled {
            table,
            last_filed_at,
        }
    }
}

impl Redact for WishCounts {
    fn redact(self) -> Self {
        let WishCounts {
            pending,
            waiting,
            refused,
            superseded,
        } = self;
        WishCounts {
            pending,
            waiting,
            refused,
            superseded,
        }
    }
}

impl Redact for TableLagging {
    fn redact(self) -> Self {
        let TableLagging {
            table,
            declared,
            said,
            lagged,
        } = self;
        TableLagging {
            table,
            declared,
            said,
            lagged,
        }
    }
}

/// A row of `sync.quarantine` that waits for a fix: one a replica held back
/// — a row of its own it deleted, the delete on its way — waits only for
/// the next retry, and raises no alarm.
const AWAITING_FIX: &str = "cause <> 'held_back'";

/// Whether a row a replica holds is confirmed: the message that carried it
/// is one the replica said it applied, in this epoch.
const CONFIRMED: &str =
    "coalesce(h.sequence <= r.applied_sequence AND r.applied_epoch = e.epoch, false)";

/// The newest pending change of each row of the table `$1`, joined once
/// to the rows replicas hold of it, `h`, as `p`: a held row is outdated when
/// it is older ([`stale`](crate::plan::stale)).
const PENDING: &str = "LEFT JOIN (SELECT row_key, max(id) AS noted FROM sync.notes \
                                  WHERE kind = 'row' AND done_at IS NULL AND relation = $1 \
                                  GROUP BY row_key) p ON p.row_key = h.row_key";

/// The pending notes a scope sees: `$1` every one, else those of the
/// partitions `$2` (or of none), about the replicas `$3` (or any).
const NOTES_IN_SCOPE: &str = "n.done_at IS NULL AND ($1 OR ( \
       (n.partition_id IS NULL OR n.partition_id = ANY($2)) \
   AND (n.replica_id IS NULL OR n.replica_id = ANY($3))))";

/// The live replicas a scope names, with their partitions.
struct Scoped {
    replicas: Vec<(Uuid, Option<Uuid>)>,
    /// Each replica's audience, by its place among the engine's.
    of: HashMap<Uuid, usize>,
    /// The audiences the scope covers, in the engine's order.
    audiences: Vec<usize>,
    /// The one audience the scope names, when it names one.
    only: Option<usize>,
    /// Every replica: nothing narrows the notes.
    all: bool,
    /// The partitions the notes are narrowed to.
    partitions: Vec<Uuid>,
}

impl Scoped {
    fn ids(&self) -> Vec<Uuid> {
        self.replicas.iter().map(|(r, _)| *r).collect()
    }

    /// The replicas of the audience `a`.
    fn ids_of(&self, a: usize) -> Vec<Uuid> {
        self.replicas
            .iter()
            .map(|(r, _)| *r)
            .filter(|r| self.of.get(r) == Some(&a))
            .collect()
    }
}

/// Pending notes, counted by what they may concern.
#[derive(sqlx::FromRow)]
struct NoteGroup {
    table: Option<String>,
    partition: Option<Uuid>,
    replica: Option<Uuid>,
    parked: bool,
    count: i64,
    oldest: DateTime<Utc>,
}

/// What the pending notes add up to for the replicas they may concern.
#[derive(Clone, Copy, Default)]
struct NoteCount {
    pending: i64,
    parked: i64,
    /// Parked, and about this replica alone.
    own_parked: i64,
}

impl std::ops::AddAssign for NoteCount {
    fn add_assign(&mut self, other: Self) {
        self.pending += other.pending;
        self.parked += other.parked;
        self.own_parked += other.own_parked;
    }
}

/// The notes folded once: what concerns every replica, each partition's,
/// and each replica's own. A replica's count is the sum of the three it
/// belongs to, so the fold costs the notes plus the replicas, never their
/// product.
#[derive(Default)]
struct Folded {
    everyone: NoteCount,
    partitions: HashMap<Uuid, NoteCount>,
    replicas: HashMap<Uuid, NoteCount>,
}

impl Folded {
    fn of<'a>(
        notes: impl IntoIterator<Item = &'a NoteGroup>,
        partition_of: &HashMap<Uuid, Option<Uuid>>,
    ) -> Self {
        let mut folded = Folded::default();
        for note in notes {
            let pending = if note.parked { 0 } else { note.count };
            let parked = note.count - pending;
            let shared = NoteCount {
                pending,
                parked,
                ..NoteCount::default()
            };
            match note.replica {
                Some(replica) => {
                    let partition = partition_of.get(&replica).copied().flatten();
                    if note.partition.is_none_or(|p| Some(p) == partition) {
                        *folded.replicas.entry(replica).or_default() += NoteCount {
                            own_parked: parked,
                            ..shared
                        };
                    }
                }
                None => match note.partition {
                    Some(p) => *folded.partitions.entry(p).or_default() += shared,
                    None => folded.everyone += shared,
                },
            }
        }
        folded
    }

    fn count(&self, replica: Uuid, partition: Option<Uuid>) -> NoteCount {
        let mut count = self.everyone;
        if let Some(p) = partition.and_then(|p| self.partitions.get(&p)) {
            count += *p;
        }
        if let Some(own) = self.replicas.get(&replica) {
            count += *own;
        }
        count
    }
}

/// The pending notes folded once for each audience of a scope: each
/// replica counts those its own audience plans.
struct Concern {
    folded: HashMap<usize, Folded>,
    partition_of: HashMap<Uuid, Option<Uuid>>,
}

impl Concern {
    /// What the notes add up to for `replica`.
    fn of(&self, scoped: &Scoped, replica: Uuid) -> NoteCount {
        scoped
            .of
            .get(&replica)
            .and_then(|a| self.folded.get(a))
            .map(|f| f.count(replica, self.partition_of.get(&replica).copied().flatten()))
            .unwrap_or_default()
    }
}

/// The counts beside each replica `s.id` of `$1` that say what of its own
/// waits for a fix: `q` its quarantine (`n` rows, `fix` of them for a fix)
/// and `i` its inbox (`n` rows).
fn fix_counts() -> String {
    format!(
        "LEFT JOIN (SELECT replica_id, count(*) AS n, \
                           count(*) FILTER (WHERE {AWAITING_FIX}) AS fix \
                      FROM sync.quarantine \
                     WHERE replica_id = ANY($1) GROUP BY 1) q ON q.replica_id = s.id \
         LEFT JOIN (SELECT replica_id, count(*) AS n FROM sync.inbox \
                     WHERE replica_id = ANY($1) GROUP BY 1) i ON i.replica_id = s.id"
    )
}

/// One replica as `sync.replicas` and the counts beside it record it.
#[derive(sqlx::FromRow)]
struct Recorded {
    replica: Uuid,
    lifecycle: Option<String>,
    lifecycle_at: Option<DateTime<Utc>>,
    marked_at: Option<DateTime<Utc>>,
    failures: Option<i32>,
    last_error: Option<String>,
    retry_at: Option<DateTime<Utc>>,
    sent_at: Option<DateTime<Utc>>,
    applied_at: Option<DateTime<Utc>>,
    unconfirmed: bool,
    backlog: Option<sqlx::types::Json<Vec<crate::filing::Said>>>,
    backlog_at: Option<DateTime<Utc>>,
    last_heard_at: Option<DateTime<Utc>>,
    compare_failure: Option<String>,
    compare_failed_at: Option<DateTime<Utc>>,
    digests_dropped: i64,
    digests_dropped_at: Option<DateTime<Utc>>,
    /// Quiet for longer than it said it would.
    silent: bool,
    filed: Option<sqlx::types::Json<BTreeMap<String, DateTime<Utc>>>>,
    waiting_since: Option<DateTime<Utc>>,
    quarantined: i64,
    /// Of those, the ones that wait for a fix.
    awaiting: i64,
    unfiled: i64,
    owed: i64,
    wishes_pending: i64,
    wishes_waiting: i64,
    wishes_refused: i64,
    wishes_superseded: i64,
}

/// Every replica of a scope, worst first, with how many are in each state.
struct Fleet {
    states: ReplicaCounts,
    replicas: Vec<ReplicaOverview>,
}

impl Fleet {
    /// Its silent replicas, the longest silent first, as
    /// [`Engine::health`] lists them.
    fn silent(&self) -> Vec<Silent> {
        let mut silent: Vec<Silent> = self
            .replicas
            .iter()
            .filter(|r| r.state == ReplicaState::Silent)
            .filter_map(|r| {
                r.last_heard_at.map(|last_heard_at| Silent {
                    replica: r.replica,
                    last_heard_at,
                })
            })
            .collect();
        silent.sort_by_key(|s| (s.last_heard_at, s.replica));
        silent
    }

    /// `limit` of the replicas in `state` (any, when `None`) from `offset`.
    fn page(
        &self,
        state: Option<ReplicaState>,
        offset: u32,
        limit: u32,
    ) -> Listed<ReplicaOverview> {
        let mut states = self.states;
        Listed {
            total: match state {
                Some(state) => *states.of(state),
                None => {
                    states.awaiting_fix
                        + states.unreachable
                        + states.silent
                        + states.catching_up
                        + states.synced
                }
            },
            first: self
                .replicas
                .iter()
                .filter(|r| state.is_none_or(|s| r.state == s))
                .skip(offset as usize)
                .take(limit as usize)
                .cloned()
                .collect(),
        }
    }
}

/// The read's one snapshot: its own `REPEATABLE READ` transaction, or a
/// savepoint in the caller's, which must give one snapshot too.
pub(crate) async fn snapshot(conn: &mut Conn) -> Result<sqlx::Transaction<'_, crate::Db>, Error> {
    type Manager = <crate::Db as Database>::TransactionManager;
    if Manager::get_transaction_depth(conn) == 0 {
        return Ok(conn
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?);
    }
    let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
        .fetch_one(&mut *conn)
        .await?;
    if isolation == "read committed" || isolation == "read uncommitted" {
        return Err(Error::Misuse(
            "a status read is one snapshot: call it outside a transaction, or in a \
             REPEATABLE READ one"
                .to_owned(),
        ));
    }
    Ok(conn.begin().await?)
}

impl Engine {
    /// How far each replica of `scope` is from holding what it should, per
    /// table of its audience, counted from what each has acknowledged
    /// applying — never from what was merely sent. See [`TableProgress`].
    /// It counts the rows each replica should hold: ask it for the replicas
    /// a person is looking at.
    ///
    /// # Errors
    ///
    /// [`Error::Database`] when the database fails; [`Error::Misuse`] when
    /// called inside a transaction weaker than `REPEATABLE READ`, for a
    /// [`Scope::Partition`] when no audience's replicas have a partition, or
    /// a [`Scope::Audience`] the engine has none of.
    pub async fn progress(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<Progress, Error> {
        let mut tx = snapshot(conn).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let quarantined: HashMap<(Uuid, String), i64> = sqlx::query_as(
            "SELECT replica_id, relation, count(*) FROM sync.quarantine \
              WHERE replica_id = ANY($1) GROUP BY 1, 2",
        )
        .bind(scoped.ids())
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|(replica, table, n): (Uuid, String, i64)| ((replica, table), n))
        .collect();
        let mut replicas = Vec::new();
        for &a in &scoped.audiences {
            let planner = &self.audiences[a];
            let ids = scoped.ids_of(a);
            if ids.is_empty() {
                continue;
            }
            let mut out: BTreeMap<Uuid, Vec<TableProgress>> =
                ids.iter().map(|r| (*r, Vec::new())).collect();
            for &i in &planner.order {
                let table = planner.plans[i].table;
                let (sql, ruled) = planner.progress_sql(i);
                let rows: Vec<(Uuid, i64, i64, i64, i64, i64)> = sqlx::query_as(&sql)
                    .bind(table)
                    .bind(&ids)
                    .bind(ruled)
                    .fetch_all(&mut *tx)
                    .await?;
                let mut counted: HashMap<Uuid, (i64, i64, i64, i64, i64)> = rows
                    .into_iter()
                    .map(|(r, should, holds, outdated, in_flight, to_remove)| {
                        (r, (should, holds, outdated, in_flight, to_remove))
                    })
                    .collect();
                for (replica, tables) in out.iter_mut() {
                    let (should, holds, outdated, in_flight, to_remove) =
                        counted.remove(replica).unwrap_or_default();
                    let quarantined = quarantined
                        .get(&(*replica, table.to_owned()))
                        .copied()
                        .unwrap_or(0);
                    tables.push(TableProgress {
                        table: table.to_owned(),
                        should: should + if ruled { 0 } else { quarantined },
                        holds,
                        outdated,
                        in_flight,
                        to_remove,
                        quarantined,
                    });
                }
            }
            replicas.extend(out.into_iter().map(|(replica, tables)| ReplicaProgress {
                replica,
                audience: planner.name.to_owned(),
                tables,
            }));
        }
        tx.commit().await?;
        replicas.sort_by_key(|r| r.replica);
        Ok(Progress {
            contract: CONTRACT,
            replicas,
        })
    }

    /// How much of `table` each replica of `scope` holds, has on its way and
    /// has yet to let go of, and whether it is being sent it or waits its
    /// turn. Read from counts the engine keeps as it plans and as replicas
    /// confirm, so it costs the same however many rows the table has: ask it
    /// for a whole fleet. Only the rows set aside, normally few, are counted
    /// one by one. [`Engine::progress`] counts the rows themselves,
    /// against the rules as they are now.
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`], and besides: [`Error::Misuse`] when no
    /// audience holds `table`.
    pub async fn counts(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        table: &str,
    ) -> Result<Counts, Error> {
        if self.audiences.iter().all(|p| p.index(table).is_none()) {
            return Err(Error::Misuse(format!("`{table}` is not mirrored")));
        }
        let mut tx = snapshot(conn).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let notes = self.notes(&mut tx, &scoped).await?;
        let partition_of: HashMap<Uuid, Option<Uuid>> = scoped.replicas.iter().copied().collect();
        let mut replicas = Vec::new();
        for &a in &scoped.audiences {
            let planner = &self.audiences[a];
            let ids = scoped.ids_of(a);
            let Some(i) = planner.index(table).filter(|_| !ids.is_empty()) else {
                continue;
            };
            let ruled = planner.wanted_sql(i, "true").is_some();
            let folded = Folded::of(
                notes.iter().filter(|n| {
                    n.table.as_deref().is_none_or(|t| planner.concerns(i, t)) || self.nobodys(n)
                }),
                &partition_of,
            );
            let mut set_aside = planner.set_aside(&mut tx, i, &ids).await?;
            let counted: Vec<Counted> = sqlx::query_as(&counts_sql())
                .bind(&ids)
                .bind(table)
                .fetch_all(&mut *tx)
                .await?;
            for c in counted {
                let (quarantined, lacking) = set_aside.remove(&c.replica).unwrap_or_default();
                let referenced = c.referenced_held + c.referenced_sending + c.referenced_queued;
                let of = |sent: i64, pointed: i64| if ruled { sent } else { sent + pointed };
                let holds = of(c.held, c.referenced_held);
                let sending = of(c.sending, c.referenced_sending);
                let queued = of(c.queued, c.referenced_queued);
                let owed = sending + queued + c.to_remove > 0
                    || c.referenced_sending + c.referenced_queued > 0;
                let notes =
                    folded.count(c.replica, partition_of.get(&c.replica).copied().flatten());
                replicas.push(TableCounts {
                    replica: c.replica,
                    audience: planner.name.to_owned(),
                    delivery: match (owed, c.turn) {
                        (false, _) => Delivery::Settled,
                        (true, _) if c.failing => Delivery::Stalled,
                        (true, Some(false)) => Delivery::Stalled,
                        (true, None) if c.unsent => Delivery::Waiting,
                        (true, _) => Delivery::Sending,
                    },
                    should: holds + sending + queued + lacking,
                    holds,
                    sending,
                    queued,
                    referenced: if ruled { referenced } else { 0 },
                    to_remove: c.to_remove,
                    quarantined,
                    pending: notes.pending + notes.parked,
                });
            }
        }
        tx.commit().await?;
        replicas.sort_by_key(|r| r.replica);
        Ok(Counts {
            contract: CONTRACT,
            table: table.to_owned(),
            replicas,
        })
    }

    /// Where one row stands on every replica of `scope` that holds it,
    /// should, or is owed it — the replicas of every audience that holds
    /// its table. `key` is the row's key as text, in the form
    /// [`Row::key_text`](crate::Row::key_text) writes: the parts of a key of
    /// several columns joined by `|`, a uuid lowercase and hyphenated.
    ///
    /// # Errors
    ///
    /// As the other reads, and besides: [`Error::Misuse`] when no audience
    /// holds `table`, [`Error::Malformed`] when `key` is not a key of it.
    pub async fn row_progress(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        table: &str,
        key: &str,
    ) -> Result<RowProgress, Error> {
        let holding: Vec<(usize, usize)> = self
            .audiences
            .iter()
            .enumerate()
            .filter_map(|(a, planner)| planner.index(table).map(|i| (a, i)))
            .collect();
        let Some(&(a, i)) = holding.first() else {
            return Err(Error::Misuse(format!("`{table}` is not mirrored")));
        };
        parse_key(&self.audiences[a].plans[i].key, key)?;
        let mut tx = snapshot(conn).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let keys = [key.to_owned()];
        let mut places = Vec::new();
        for (a, i) in holding {
            if !scoped.audiences.contains(&a) {
                continue;
            }
            let planner = &self.audiences[a];
            let ids = scoped.ids_of(a);
            let wanted: BTreeSet<Uuid> = planner
                .wanted(&mut tx, i, Some(&keys), Some(&ids))
                .await?
                .into_iter()
                .map(|(r, _)| r)
                .collect();
            let ruled = planner.wanted_sql(i, "true").is_some();
            let held: Vec<(Uuid, bool, bool, bool)> = sqlx::query_as(&format!(
                "SELECT h.replica_id, {CONFIRMED}, {}, h.referenced \
                   FROM sync.held h CROSS JOIN sync.epoch e \
                   LEFT JOIN sync.replicas r ON r.replica_id = h.replica_id {PENDING} \
                  WHERE h.relation = $1 AND h.row_key = $2 AND h.replica_id = ANY($3)",
                stale("p.noted")
            ))
            .bind(table)
            .bind(key)
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await?;
            let [leaving, quarantined] = ["sync.gone", "sync.quarantine"].map(|from| {
                format!(
                    "SELECT replica_id FROM {from} \
                      WHERE relation = $1 AND row_key = $2 AND replica_id = ANY($3)"
                )
            });
            let leaving: Vec<Uuid> = sqlx::query_scalar(&leaving)
                .bind(table)
                .bind(key)
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await?;
            let quarantined: Vec<Uuid> = sqlx::query_scalar(&quarantined)
                .bind(table)
                .bind(key)
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await?;
            let mut out: BTreeMap<Uuid, RowState> = leaving
                .into_iter()
                .map(|replica| (replica, RowState::Leaving))
                .chain(wanted.iter().map(|replica| (*replica, RowState::Missing)))
                .collect();
            for (replica, confirmed, outdated, referenced) in held {
                let state = if ruled && !referenced && !wanted.contains(&replica) {
                    RowState::Leaving
                } else if !confirmed {
                    RowState::OnItsWay
                } else if outdated {
                    RowState::Outdated
                } else {
                    RowState::Holds
                };
                out.insert(replica, state);
            }
            for replica in quarantined {
                out.insert(replica, RowState::Quarantined);
            }
            places.extend(out.into_iter().map(|(replica, state)| RowPlace {
                replica,
                audience: planner.name.to_owned(),
                state,
            }));
        }
        tx.commit().await?;
        places.sort_by_key(|p| p.replica);
        Ok(RowProgress {
            contract: CONTRACT,
            places,
        })
    }

    /// Everything a dashboard shows first, over `scope`: the engine's health
    /// with up to `limit` entries of each list, how many replicas are in each
    /// state with up to `limit` of them worst first, and each table's state,
    /// per audience.
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`].
    pub async fn overview(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        limit: u32,
    ) -> Result<Overview, Error> {
        let mut tx = snapshot(conn).await?;
        let now = Self::now(&mut tx).await?;
        let judging = Judging::kept(&mut tx).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let notes = self.notes(&mut tx, &scoped).await?;
        let concern = self.concern(&scoped, &notes);
        let fleet = self.fleet(&mut tx, &scoped, &concern, judging, now).await?;
        let silent = Listed::of(fleet.silent(), limit);
        let health = self
            .health_of(&mut tx, &scoped, &notes, limit, silent)
            .await?;
        let tables = self.tables_of(&mut tx, &scoped, &notes, &fleet).await?;
        let baseline = crate::baseline::read(&mut tx).await?;
        tx.commit().await?;
        Ok(Overview {
            contract: CONTRACT,
            now,
            health,
            states: fleet.states,
            replicas: fleet.page(None, 0, limit),
            tables,
            baseline,
        })
    }

    /// The replicas of `scope` in `state` (every one, when `None`), worst
    /// first: the `page` of them asked for. Worst first is by state, then
    /// the longest silent, then by id.
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`].
    pub async fn listing(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        state: Option<ReplicaState>,
        page: Page,
    ) -> Result<Listing, Error> {
        let Page { offset, limit } = page;
        let mut tx = snapshot(conn).await?;
        let now = Self::now(&mut tx).await?;
        let fleet = self.fleet_of(&mut tx, scope, now).await?;
        tx.commit().await?;
        Ok(Listing {
            contract: CONTRACT,
            now,
            state,
            offset,
            replicas: fleet.page(state, offset, limit),
        })
    }

    /// Where every replica of `scope` stands, in one word each, worst first
    /// as [`Engine::listing`] orders them: the state the overview counts,
    /// for every replica at once, and nothing else of them. It settles every
    /// replica's state as the overview does: some 15 ms over 4000 replicas,
    /// each with a backlog, while 2000 changes wait to be planned (a release
    /// build on PostgreSQL 18; `bench_every_state_of_4000_units`).
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`].
    pub async fn states(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<States, Error> {
        let mut tx = snapshot(conn).await?;
        let now = Self::now(&mut tx).await?;
        let fleet = self.fleet_of(&mut tx, scope, now).await?;
        tx.commit().await?;
        Ok(States {
            contract: CONTRACT,
            now,
            replicas: fleet
                .replicas
                .into_iter()
                .map(|r| StateEntry {
                    replica: r.replica,
                    audience: r.audience,
                    state: r.state,
                })
                .collect(),
        })
    }

    /// The wishes of the settings of `scope`'s replicas in `state` (every
    /// one, when `None`): the `page` of them asked for, those that need
    /// attention first — refused, superseded, waiting, pending, then the
    /// ones carried out — each the latest wished first. A reason may hold a
    /// replica's database error or a panic's message:
    /// [`WishListing::redacted`] answers without them.
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`].
    pub async fn wishes(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        state: Option<WishState>,
        page: Page,
    ) -> Result<WishListing, Error> {
        let Page { offset, limit } = page;
        let mut tx = snapshot(conn).await?;
        let now = Self::now(&mut tx).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let wanted = state.map(WishState::as_str);
        let state_sql = crate::wish::STATE;
        let rows: Vec<stored::Wished> = sqlx::query_as(&format!(
            "WITH w AS ( \
                 SELECT w.replica_id AS replica, w.relation AS table, w.row_key AS key, \
                        {state_sql} AS state, \
                        CASE WHEN w.answered IS NOT DISTINCT FROM w.version THEN w.reason END AS reason, \
                        w.note, w.wished_at, \
                        CASE WHEN w.answered IS NOT DISTINCT FROM w.version THEN w.answered_at END \
                          AS answered_at \
                   FROM sync.sync_wishes w WHERE w.replica_id = ANY($1)) \
             SELECT *, count(*) OVER () AS total FROM w \
              WHERE $2::text IS NULL OR w.state = $2 \
              ORDER BY array_position(ARRAY['refused', 'superseded', 'waiting', 'pending', 'applied'], \
                                      w.state), w.wished_at DESC, w.replica, w.table, w.key \
              OFFSET $3 LIMIT $4"
        ))
        .bind(scoped.ids())
        .bind(wanted)
        .bind(i64::from(offset))
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        let total = match rows.first() {
            Some(row) => row.total,
            None => {
                sqlx::query_scalar(&format!(
                    "SELECT count(*) FROM sync.sync_wishes w \
                      WHERE w.replica_id = ANY($1) AND ($2::text IS NULL OR {state_sql} = $2)"
                ))
                .bind(scoped.ids())
                .bind(wanted)
                .fetch_one(&mut *tx)
                .await?
            }
        };
        tx.commit().await?;
        Ok(WishListing {
            contract: CONTRACT,
            now,
            state,
            offset,
            wishes: Listed {
                total,
                first: rows.into_iter().map(stored::Wished::entry).collect(),
            },
        })
    }

    /// What the engine is waiting on over `scope`, with up to `limit`
    /// entries of each list.
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`].
    pub async fn health(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        limit: u32,
    ) -> Result<Health, Error> {
        let mut tx = snapshot(conn).await?;
        let judging = Judging::kept(&mut tx).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let notes = self.notes(&mut tx, &scoped).await?;
        let concern = self.concern(&scoped, &notes);
        let silent = self.silent_of(&mut tx, &scoped, &concern, judging).await?;
        let health = self
            .health_of(&mut tx, &scoped, &notes, limit, Listed::of(silent, limit))
            .await?;
        tx.commit().await?;
        Ok(health)
    }

    /// Every silent replica of `scope`, the longest silent first: what the
    /// watch warns of as each falls silent.
    pub(crate) async fn silent(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
    ) -> Result<Vec<Silent>, Error> {
        let mut tx = snapshot(conn).await?;
        let judging = Judging::kept(&mut tx).await?;
        let scoped = self.scoped(&mut tx, scope).await?;
        let notes = self.notes(&mut tx, &scoped).await?;
        let concern = self.concern(&scoped, &notes);
        let silent = self.silent_of(&mut tx, &scoped, &concern, judging).await?;
        tx.commit().await?;
        Ok(silent)
    }

    /// Every replica of `scope`, its state settled as of `now`, worst
    /// first.
    async fn fleet_of(
        &self,
        conn: &mut Conn,
        scope: Scope<'_>,
        now: DateTime<Utc>,
    ) -> Result<Fleet, Error> {
        let judging = Judging::kept(conn).await?;
        let scoped = self.scoped(conn, scope).await?;
        let notes = self.notes(conn, &scoped).await?;
        let concern = self.concern(&scoped, &notes);
        self.fleet(conn, &scoped, &concern, judging, now).await
    }

    async fn now(conn: &mut Conn) -> Result<DateTime<Utc>, Error> {
        Ok(sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *conn)
            .await?)
    }

    /// The live replicas a scope names, each with its audience.
    async fn scoped(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<Scoped, Error> {
        let (all, partition, ids, audience): (bool, Option<Uuid>, Option<&[Uuid]>, Option<usize>) =
            match scope {
                Scope::All => (true, None, None, None),
                Scope::Partition(partition) => {
                    if self
                        .audiences
                        .iter()
                        .all(|a| a.replicas.partition.is_none())
                    {
                        return Err(Error::Misuse("the replicas have no partition".to_owned()));
                    }
                    (false, Some(partition), None, None)
                }
                Scope::Replicas(ids) => (false, None, Some(ids), None),
                Scope::Audience(name) => {
                    let Some(a) = self.audience(name) else {
                        return Err(Error::Misuse(format!("no audience is named `{name}`")));
                    };
                    (false, None, None, Some(a))
                }
            };
        let mut replicas = Vec::new();
        let mut of = HashMap::new();
        let mut audiences = Vec::new();
        for (a, planner) in self.audiences.iter().enumerate() {
            if audience.is_some_and(|only| only != a) {
                continue;
            }
            let mine: Vec<(Uuid, Option<Uuid>)> = sqlx::query_as(&format!(
                "SELECT s.id, s.partition FROM {} \
                  WHERE $1 OR s.partition = $2 OR s.id = ANY($3) ORDER BY s.id",
                planner.listed_sql()
            ))
            .bind(all || audience.is_some())
            .bind(partition)
            .bind(ids)
            .fetch_all(&mut *conn)
            .await?;
            if all || audience.is_some() || !mine.is_empty() {
                audiences.push(a);
            }
            of.extend(mine.iter().map(|(r, _)| (*r, a)));
            replicas.extend(mine);
        }
        replicas.sort_unstable();
        let partitions = match partition {
            Some(p) => vec![p],
            None => replicas
                .iter()
                .filter_map(|(_, p)| *p)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
        };
        Ok(Scoped {
            replicas,
            of,
            audiences,
            only: audience,
            all,
            partitions,
        })
    }

    /// Whether the audience `a` plans the pending notes `note` counts: of
    /// one of its tables, a group of one, a parent one copies, a table a
    /// view routing one reads, or of a replica.
    fn plans_note(&self, a: usize, note: &NoteGroup) -> bool {
        let planner = &self.audiences[a];
        note.table
            .as_deref()
            .is_none_or(|t| planner.knows(t) || planner.depends_on(t) || planner.routes_through(t))
    }

    /// Whether no audience knows the table of `note`: every audience plans
    /// it, and it fails where it is planned.
    fn nobodys(&self, note: &NoteGroup) -> bool {
        (0..self.audiences.len()).all(|a| !self.plans_note(a, note))
    }

    /// The pending notes the scope sees, counted by what they may concern:
    /// of one audience, those it plans — a note of a table none knows, each
    /// does.
    async fn notes(&self, conn: &mut Conn, scoped: &Scoped) -> Result<Vec<NoteGroup>, Error> {
        let mut notes: Vec<NoteGroup> = sqlx::query_as(&format!(
            "SELECT n.relation AS table, n.partition_id AS partition, \
                    n.replica_id AS replica, n.parked_at IS NOT NULL AS parked, \
                    count(*) AS count, min(n.noted_at) AS oldest \
               FROM sync.notes n WHERE {NOTES_IN_SCOPE} GROUP BY 1, 2, 3, 4"
        ))
        .bind(scoped.all)
        .bind(&scoped.partitions)
        .bind(scoped.ids())
        .fetch_all(&mut *conn)
        .await?;
        if let Some(a) = scoped.only {
            notes.retain(|n| self.plans_note(a, n) || self.nobodys(n));
        }
        Ok(notes)
    }

    /// The notes, folded once for each audience of the scope.
    fn concern(&self, scoped: &Scoped, notes: &[NoteGroup]) -> Concern {
        let partition_of: HashMap<Uuid, Option<Uuid>> = scoped.replicas.iter().copied().collect();
        let folded = scoped
            .audiences
            .iter()
            .map(|&a| {
                let concerned = notes
                    .iter()
                    .filter(|n| self.plans_note(a, n) || self.nobodys(n));
                (a, Folded::of(concerned, &partition_of))
            })
            .collect();
        Concern {
            folded,
            partition_of,
        }
    }

    /// The silent replicas of the scope, the longest silent first: of the
    /// quiet ones, those [`ReplicaState::settled`] calls silent — without
    /// settling every replica's state.
    async fn silent_of(
        &self,
        conn: &mut Conn,
        scoped: &Scoped,
        concern: &Concern,
        judging: Judging,
    ) -> Result<Vec<Silent>, Error> {
        let quiet: Vec<(Uuid, DateTime<Utc>, i32, i64, i64)> = sqlx::query_as(&format!(
            "SELECT s.id, r.last_heard_at, r.failures, coalesce(q.fix, 0), coalesce(i.n, 0) \
               FROM unnest($1::uuid[]) AS s(id) \
               JOIN sync.replicas r ON r.replica_id = s.id \
               {} \
              WHERE {} \
              ORDER BY r.last_heard_at, s.id",
            fix_counts(),
            judging.silent("r"),
        ))
        .bind(scoped.ids())
        .fetch_all(&mut *conn)
        .await?;
        Ok(quiet
            .into_iter()
            .filter(|&(replica, _, failures, awaiting, unfiled)| {
                let own_parked = concern.of(scoped, replica).own_parked;
                ReplicaState::settled(awaiting + unfiled + own_parked, failures, true, false)
                    == ReplicaState::Silent
            })
            .map(|(replica, last_heard_at, ..)| Silent {
                replica,
                last_heard_at,
            })
            .collect())
    }

    async fn health_of(
        &self,
        conn: &mut Conn,
        scoped: &Scoped,
        notes: &[NoteGroup],
        limit: u32,
        silent: Listed<Silent>,
    ) -> Result<Health, Error> {
        let limit = i64::from(limit);
        let waiting = notes.iter().filter(|n| !n.parked);
        let pending = waiting.clone().map(|n| n.count).sum();
        let oldest = waiting.map(|n| n.oldest).min();
        let parked = Listed {
            total: notes.iter().filter(|n| n.parked).map(|n| n.count).sum(),
            first: sqlx::query(&format!(
                "SELECT n.id, n.kind, n.relation AS table, n.row_key AS key, \
                        n.replica_id AS replica, n.attempts, n.last_error, n.parked_at \
                   FROM sync.notes n WHERE {NOTES_IN_SCOPE} AND n.parked_at IS NOT NULL \
                    AND ({} OR (kind IN ('refresh', 'rebase') AND relation IS NOT NULL)) \
                  ORDER BY n.id LIMIT $4",
                crate::plan::READABLE
            ))
            .bind(scoped.all)
            .bind(&scoped.partitions)
            .bind(scoped.ids())
            .bind(limit)
            .try_map(stored::parked)
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .flatten()
            .collect(),
        };
        let ids = scoped.ids();
        // Live replicas only, as every read: one that is no longer sent to
        // is no one's to wait for.
        let mine = "replica_id = ANY($1)";
        let quarantine = Listed {
            total: sqlx::query_scalar(&format!(
                "SELECT count(*) FROM sync.quarantine WHERE {mine} AND {AWAITING_FIX}"
            ))
            .bind(&ids)
            .fetch_one(&mut *conn)
            .await?,
            first: sqlx::query(&format!(
                "SELECT replica_id AS replica, relation AS table, row_key AS key, reason, \
                        first_at, last_at, attempts \
                   FROM sync.quarantine WHERE {mine} AND {AWAITING_FIX} \
                  ORDER BY first_at, relation, row_key, replica_id LIMIT $2"
            ))
            .bind(&ids)
            .bind(limit)
            .try_map(stored::quarantined)
            .fetch_all(&mut *conn)
            .await?,
        };
        let inbox = Listed {
            total: sqlx::query_scalar(&format!("SELECT count(*) FROM sync.inbox WHERE {mine}"))
                .bind(&ids)
                .fetch_one(&mut *conn)
                .await?,
            first: sqlx::query(&format!(
                "SELECT id, replica_id AS replica, relation AS table, reason, \
                        first_at, last_at, attempts \
                   FROM sync.inbox WHERE {mine} ORDER BY id LIMIT $2"
            ))
            .bind(&ids)
            .bind(limit)
            .try_map(stored::unfiled)
            .fetch_all(&mut *conn)
            .await?,
        };
        let failing = Listed {
            total: sqlx::query_scalar(&format!(
                "SELECT count(*) FROM sync.replicas WHERE failures > 0 AND {mine}"
            ))
            .bind(&ids)
            .fetch_one(&mut *conn)
            .await?,
            first: sqlx::query(&format!(
                "SELECT replica_id AS replica, failures, last_error, retry_after AS retry_at \
                   FROM sync.replicas WHERE failures > 0 AND {mine} \
                  ORDER BY failures DESC, replica_id LIMIT $2"
            ))
            .bind(&ids)
            .bind(limit)
            .try_map(stored::failing)
            .fetch_all(&mut *conn)
            .await?,
        };
        Ok(Health {
            healthy: parked.total == 0 && quarantine.total == 0 && inbox.total == 0,
            pending,
            oldest,
            parked,
            quarantine,
            inbox,
            failing,
            silent,
        })
    }

    /// Every replica of the scope, its state settled as of `now`, worst
    /// first.
    async fn fleet(
        &self,
        conn: &mut Conn,
        scoped: &Scoped,
        concern: &Concern,
        judging: Judging,
        now: DateTime<Utc>,
    ) -> Result<Fleet, Error> {
        let recorded: Vec<Recorded> = sqlx::query_as(&format!(
            "SELECT s.id AS replica, {} AS lifecycle, r.lifecycle_at, mk.taken_at AS marked_at, \
                    r.failures, coalesce(r.last_error, c.dropped) AS last_error, \
                    r.retry_after AS retry_at, \
                    r.last_sent_at AS sent_at, r.applied_at, \
                    coalesce({}, false) AS unconfirmed, \
                    r.backlog, r.backlog_at, greatest(r.last_sent_at, r.applied_at) AS waiting_since, \
                    r.last_heard_at, r.compare_failure, r.compare_failed_at, \
                    r.digests_dropped, r.digests_dropped_at, \
                    {} AS silent, r.filed, \
                    coalesce(q.n, 0) AS quarantined, coalesce(q.fix, 0) AS awaiting, \
                    coalesce(i.n, 0) AS unfiled, \
                    coalesce(o.n, 0) AS owed, \
                    coalesce(w.pending, 0) AS wishes_pending, \
                    coalesce(w.waiting, 0) AS wishes_waiting, \
                    coalesce(w.refused, 0) AS wishes_refused, \
                    coalesce(w.superseded, 0) AS wishes_superseded \
               FROM unnest($1::uuid[]) AS s(id) \
               LEFT JOIN sync.replicas r ON r.replica_id = s.id \
               LEFT JOIN sync.chains c ON c.replica_id = s.id \
               LEFT JOIN sync.marks mk ON mk.id = r.mark \
               {} \
               LEFT JOIN (SELECT replica_id, count(*) AS n FROM sync.outbox \
                           WHERE replica_id = ANY($1) GROUP BY 1) o ON o.replica_id = s.id \
               LEFT JOIN (SELECT replica_id, \
                                 count(*) FILTER (WHERE state = 'pending') AS pending, \
                                 count(*) FILTER (WHERE state = 'waiting') AS waiting, \
                                 count(*) FILTER (WHERE state = 'refused') AS refused, \
                                 count(*) FILTER (WHERE state = 'superseded') AS superseded \
                            FROM (SELECT w.replica_id, {} AS state FROM sync.sync_wishes w \
                                   WHERE w.replica_id = ANY($1)) ws \
                           GROUP BY 1) w ON w.replica_id = s.id",
            crate::lifecycle::lifecycle_sql("r"),
            crate::relay::UNCONFIRMED,
            judging.silent("r"),
            fix_counts(),
            crate::wish::STATE,
        ))
        .bind(scoped.ids())
        .fetch_all(&mut *conn)
        .await?;
        let mut lagging = self.lagging(conn, scoped).await?;
        let mut states = ReplicaCounts::default();
        let mut replicas: Vec<ReplicaOverview> = recorded
            .into_iter()
            .map(|r| {
                let notes = concern.of(scoped, r.replica);
                let failures = r.failures.unwrap_or(0);
                let backlog = r
                    .backlog
                    .zip(r.backlog_at)
                    .map(|(tables, at)| Backlog::judged(tables.0, at, now, &judging));
                let behind = backlog
                    .as_ref()
                    .is_some_and(|b| b.tables.iter().any(|t| t.waits));
                let awaiting_fix = r.awaiting + r.unfiled + notes.own_parked;
                let lifecycle = r
                    .lifecycle
                    .as_deref()
                    .and_then(Lifecycle::of)
                    .unwrap_or(Lifecycle::Forgotten);
                // Sent nothing, by an operator's word: what it lacks the
                // engine no longer counts, and it is never synced.
                let held_back = matches!(lifecycle, Lifecycle::Suspended | Lifecycle::Forgotten);
                let on_its_way = held_back
                    || notes.pending > 0
                    || notes.parked > 0
                    || r.unconfirmed
                    || behind
                    || r.quarantined > 0
                    || r.wishes_pending > 0;
                let state = ReplicaState::settled(awaiting_fix, failures, r.silent, on_its_way);
                *states.of(state) += 1;
                ReplicaOverview {
                    replica: r.replica,
                    audience: scoped
                        .of
                        .get(&r.replica)
                        .map_or_else(String::new, |&a| self.audiences[a].name.to_owned()),
                    state,
                    lifecycle,
                    lifecycle_since: r.lifecycle_at.unwrap_or(now),
                    marked_at: r.marked_at,
                    pending: notes.pending,
                    owed: r.owed,
                    parked: notes.parked,
                    unconfirmed: r.unconfirmed,
                    quarantined: r.quarantined,
                    unfiled: r.unfiled,
                    awaiting_fix,
                    failures,
                    last_error: r.last_error,
                    retry_at: r.retry_at,
                    sent_at: r.sent_at,
                    applied_at: r.applied_at,
                    waiting_since: r.waiting_since.filter(|_| r.unconfirmed),
                    last_heard_at: r.last_heard_at,
                    compare_failure: r.compare_failure,
                    compare_failed_at: r.compare_failed_at,
                    digests_dropped: r.digests_dropped,
                    digests_dropped_at: r.digests_dropped_at,
                    backlog,
                    filed: r
                        .filed
                        .map(|filed| filed.0)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|(table, last_filed_at)| TableFiled {
                            table,
                            last_filed_at,
                        })
                        .collect(),
                    wishes: WishCounts {
                        pending: r.wishes_pending,
                        waiting: r.wishes_waiting,
                        refused: r.wishes_refused,
                        superseded: r.wishes_superseded,
                    },
                    lagging: lagging.remove(&r.replica).unwrap_or_default(),
                }
            })
            .collect();
        replicas.sort_by_key(|r| {
            (
                r.state,
                r.waiting_since.is_none(),
                r.waiting_since,
                r.replica,
            )
        });
        Ok(Fleet { states, replicas })
    }

    /// The tables each replica of the scope maps at another version than
    /// its audience declares, or holds rows of sent while it did, by
    /// replica.
    async fn lagging(
        &self,
        conn: &mut Conn,
        scoped: &Scoped,
    ) -> Result<HashMap<Uuid, Vec<TableLagging>>, Error> {
        let ids = scoped.ids();
        let said: Vec<(Uuid, String, String)> = sqlx::query_as(
            "SELECT replica_id, relation, version FROM sync.accepted WHERE replica_id = ANY($1)",
        )
        .bind(&ids)
        .fetch_all(&mut *conn)
        .await?;
        let said: HashMap<(Uuid, String), String> = said
            .into_iter()
            .map(|(replica, table, version)| ((replica, table), version))
            .collect();
        let lagged: Vec<(Uuid, String, i64)> = sqlx::query_as(&format!(
            "SELECT replica_id, relation, count(*) FROM sync.held h \
              WHERE replica_id = ANY($1) AND lagged AND NOT {REFUSED} GROUP BY 1, 2"
        ))
        .bind(&ids)
        .fetch_all(&mut *conn)
        .await?;
        // And what it was sent before it said a version it showed it read
        // otherwise.
        let misread: Vec<(Uuid, String, i64)> = sqlx::query_as(&format!(
            "SELECT a.replica_id, a.relation, \
                    (SELECT count(*) FROM sync.held h WHERE h.replica_id = a.replica_id \
                        AND h.relation = a.relation AND h.lagged IS NULL AND NOT {REFUSED}) \
               FROM sync.accepted a WHERE a.replica_id = ANY($1) AND a.misread"
        ))
        .bind(&ids)
        .fetch_all(&mut *conn)
        .await?;
        let mut counted: HashMap<(Uuid, String), i64> = HashMap::new();
        for (replica, table, n) in lagged.into_iter().chain(misread) {
            *counted.entry((replica, table)).or_default() += n;
        }
        let lagged = counted;
        let mut out: HashMap<Uuid, Vec<TableLagging>> = HashMap::new();
        for &(replica, _) in &scoped.replicas {
            let Some(&a) = scoped.of.get(&replica) else {
                continue;
            };
            for plan in &self.audiences[a].plans {
                let key = (replica, plan.table.to_owned());
                let said = said.get(&key);
                let lagged = lagged.get(&key).copied().unwrap_or(0);
                if said.map_or("", String::as_str) != plan.version || lagged > 0 {
                    out.entry(replica).or_default().push(TableLagging {
                        table: plan.table.to_owned(),
                        declared: plan.version.to_owned(),
                        said: said.cloned(),
                        lagged,
                    });
                }
            }
        }
        Ok(out)
    }

    /// Each table of each audience of the scope, over that audience's
    /// replicas: its pending changes are those of its rows or a group of
    /// it, and a change of a table no audience knows is the first's.
    async fn tables_of(
        &self,
        conn: &mut Conn,
        scoped: &Scoped,
        notes: &[NoteGroup],
        fleet: &Fleet,
    ) -> Result<Vec<TableOverview>, Error> {
        let mut all = Vec::new();
        for (n, &a) in scoped.audiences.iter().enumerate() {
            let planner = &self.audiences[a];
            let blank = |table: &str| TableOverview {
                table: table.to_owned(),
                audience: planner.name.to_owned(),
                ..TableOverview::default()
            };
            let mut out: BTreeMap<String, TableOverview> = planner
                .order
                .iter()
                .map(|&i| {
                    (
                        planner.plans[i].table.to_owned(),
                        blank(planner.plans[i].table),
                    )
                })
                .collect();
            for note in notes {
                let Some(table) = &note.table else { continue };
                // A parent the audience only copies is no table of its: its
                // changes count on the replicas, not here.
                let holds = planner.knows(table);
                if !(holds || n == 0 && self.nobodys(note)) {
                    continue;
                }
                let entry = out.entry(table.clone()).or_insert_with(|| blank(table));
                if note.parked {
                    entry.parked += note.count;
                } else {
                    entry.pending += note.count;
                }
            }
            // Only the replicas with a message unconfirmed have a row in
            // flight, and only the rows past what each confirmed are read.
            let unconfirmed: Vec<Uuid> = fleet
                .replicas
                .iter()
                .filter(|r| r.unconfirmed && scoped.of.get(&r.replica) == Some(&a))
                .map(|r| r.replica)
                .collect();
            let counted: Vec<(String, i64, i64, i64, i64)> = sqlx::query_as(&format!(
                "WITH c AS ( \
                     SELECT h.relation, h.replica_id, count(*) AS in_flight, 0 AS quarantined, 0 AS unfiled \
                       FROM sync.epoch e CROSS JOIN unnest($1::uuid[]) AS u(replica_id) \
                       LEFT JOIN sync.replicas r ON r.replica_id = u.replica_id \
                       JOIN sync.held h ON h.replica_id = u.replica_id \
                                       AND h.sequence > CASE WHEN r.applied_epoch = e.epoch \
                                                             THEN coalesce(r.applied_sequence, 0) ELSE 0 END \
                      WHERE NOT {REFUSED} \
                      GROUP BY 1, 2 \
                     UNION ALL \
                     SELECT relation, replica_id, 0, count(*), 0 FROM sync.quarantine \
                      WHERE replica_id = ANY($2) GROUP BY 1, 2 \
                     UNION ALL \
                     SELECT relation, replica_id, 0, 0, count(*) FROM sync.inbox \
                      WHERE replica_id = ANY($2) AND relation IS NOT NULL GROUP BY 1, 2) \
                 SELECT relation, sum(in_flight)::int8, sum(quarantined)::int8, sum(unfiled)::int8, \
                        count(DISTINCT replica_id) \
                   FROM c GROUP BY 1"),
            )
            .bind(&unconfirmed)
            .bind(scoped.ids_of(a))
            .fetch_all(&mut *conn)
            .await?;
            for (table, in_flight, quarantined, unfiled, replicas) in counted {
                let entry = out.entry(table.clone()).or_insert_with(|| blank(&table));
                entry.in_flight = in_flight;
                entry.quarantined = quarantined;
                entry.unfiled = unfiled;
                entry.replicas = replicas;
            }
            for entry in out.values_mut() {
                entry.synced = entry.pending == 0
                    && entry.parked == 0
                    && entry.in_flight == 0
                    && entry.quarantined == 0
                    && entry.unfiled == 0;
            }
            // Parents first, as the engine sends them; tables only an
            // upload names after.
            all.extend(
                planner
                    .order
                    .iter()
                    .filter_map(|&i| out.remove(planner.plans[i].table)),
            );
            all.extend(out.into_values());
        }
        Ok(all)
    }
}

impl Planner {
    /// How far the replicas `$2` are from holding what they should of the
    /// table `i` (named `$1`; `$3`: whether it has a rule): per replica,
    /// what it should hold, holds, holds outdated, has in flight and holds
    /// to be removed — each read once, joined as sets, never asked row by
    /// row. Whether the table has a rule.
    pub(crate) fn progress_sql(&self, i: usize) -> (String, bool) {
        // A table that only travels with others is owed what the engine
        // decided to send it: there is no rule to count it from.
        let wanted = self.wanted_among(i, "true", &self.listed_sql());
        let ruled = wanted.is_some();
        let wanted = wanted.unwrap_or_else(|| {
            "SELECT NULL::uuid AS replica_id, NULL::text AS key WHERE false".to_owned()
        });
        let sql = format!(
            "WITH w AS (SELECT replica_id, key FROM ({wanted}) x WHERE replica_id = ANY($2)), \
             h AS (SELECT h.replica_id, h.row_key AS key, {CONFIRMED} AS confirmed, \
                          {} AS outdated, NOT $3 OR h.referenced AS stays, false AS gone \
                     FROM sync.held h CROSS JOIN sync.epoch e \
                     LEFT JOIN sync.replicas r ON r.replica_id = h.replica_id {PENDING} \
                    WHERE h.relation = $1 AND h.replica_id = ANY($2) AND NOT {REFUSED} \
                   UNION ALL \
                   SELECT g.replica_id, g.row_key, false, false, false, true FROM sync.gone g \
                    WHERE g.relation = $1 AND g.replica_id = ANY($2)), \
             j AS (SELECT coalesce(w.replica_id, h.replica_id) AS replica_id, h.confirmed, h.outdated, \
                          coalesce(h.gone, false) AS gone, \
                          w.key IS NOT NULL OR h.stays AS stays, \
                          h.key IS NOT NULL AND NOT h.gone AS held \
                     FROM w FULL JOIN h ON w.replica_id = h.replica_id AND w.key = h.key) \
             SELECT replica_id, \
                    count(*) FILTER (WHERE stays), \
                    count(*) FILTER (WHERE stays AND held AND confirmed), \
                    count(*) FILTER (WHERE stays AND held AND confirmed AND outdated), \
                    count(*) FILTER (WHERE stays AND held AND NOT confirmed), \
                    count(*) FILTER (WHERE gone OR (held AND NOT stays)) \
               FROM j GROUP BY 1",
            stale("p.noted")
        );
        (sql, ruled)
    }

    /// The rows of the table `i` set aside for each of `replicas`: how many,
    /// and how many of them it should hold and is not recorded holding.
    async fn set_aside(
        &self,
        conn: &mut Conn,
        i: usize,
        replicas: &[Uuid],
    ) -> Result<HashMap<Uuid, (i64, i64)>, Error> {
        let names: Vec<&str> = self.plans[i].key.iter().map(|c| c.name).collect();
        let lacking = "(SELECT array_agg(DISTINCT row_key) FROM q WHERE lacking)";
        let among = crate::plan::key_in("t", &names, &self.plans[i].key, lacking);
        let wanted = self.wanted_among(
            i,
            &format!("{among} AND s.id = ANY($2)"),
            &self.listed_sql(),
        );
        let (should, join) = match wanted {
            Some(wanted) => (
                "q.lacking AND w.key IS NOT NULL",
                format!(
                    "LEFT JOIN ({wanted}) w ON w.replica_id = q.replica_id AND w.key = q.row_key"
                ),
            ),
            None => ("q.lacking", String::new()),
        };
        let rows: Vec<(Uuid, i64, i64)> = sqlx::query_as(&format!(
            "WITH q AS MATERIALIZED (SELECT q.replica_id, q.row_key, h.replica_id IS NULL AS lacking \
               FROM sync.quarantine q LEFT JOIN sync.held h \
                 ON h.replica_id = q.replica_id AND h.relation = q.relation \
                AND h.row_key = q.row_key AND NOT {REFUSED} \
              WHERE q.relation = $1 AND q.replica_id = ANY($2)) \
             SELECT q.replica_id, count(*), count(*) FILTER (WHERE {should}) \
               FROM q {join} GROUP BY 1"
        ))
        .bind(self.plans[i].table)
        .bind(replicas)
        .fetch_all(&mut *conn)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(replica, aside, lacking)| (replica, (aside, lacking)))
            .collect())
    }
}

/// What the engine keeps counted of a table for one replica.
#[derive(sqlx::FromRow)]
struct Counted {
    replica: Uuid,
    /// Rows a rule sends it, or of a table without rules: confirmed, sent
    /// and not, and not sent.
    held: i64,
    sending: i64,
    queued: i64,
    /// Rows held only because another points at them, likewise.
    referenced_held: i64,
    referenced_sending: i64,
    referenced_queued: i64,
    to_remove: i64,
    /// Whether the last send to it failed.
    failing: bool,
    /// Whether it is its turn; `None` when it was given none.
    turn: Option<bool>,
    /// Whether messages wait for it, and none sent it is unconfirmed.
    unsent: bool,
}

/// What is kept counted (`sync.tally`) of the table `$2` for each of the
/// replicas `$1`.
fn counts_sql() -> String {
    format!(
        "SELECT s.id AS replica, coalesce(r.failures > 0, false) AS failing, \
                CASE WHEN t.replica_id IS NOT NULL THEN t.taken_at IS NOT NULL END AS turn, \
                c.*, \
                o.first IS NOT NULL \
                  AND NOT EXISTS (SELECT 1 FROM sync.held x WHERE x.replica_id = s.id \
                                     AND x.sequence > a.applied AND x.sequence < o.first) \
                  AND NOT EXISTS (SELECT 1 FROM sync.gone x WHERE x.replica_id = s.id \
                                     AND x.sequence > a.applied AND x.sequence < o.first) AS unsent \
           FROM unnest($1::uuid[]) AS s(id) CROSS JOIN sync.epoch e \
           LEFT JOIN sync.replicas r ON r.replica_id = s.id \
           LEFT JOIN sync.turns t ON t.replica_id = s.id \
          CROSS JOIN LATERAL (SELECT CASE WHEN r.applied_epoch = e.epoch \
                                     THEN coalesce(r.applied_sequence, 0) ELSE 0 END AS applied) a \
          CROSS JOIN LATERAL (SELECT min(sequence) AS first FROM sync.outbox \
                               WHERE replica_id = s.id) o \
          CROSS JOIN LATERAL ( \
             SELECT coalesce(sum(h.held) FILTER (WHERE h.confirmed), 0)::int8 AS held, \
                    coalesce(sum(h.held) FILTER (WHERE NOT h.confirmed AND NOT h.unsent), 0)::int8 AS sending, \
                    coalesce(sum(h.held) FILTER (WHERE NOT h.confirmed AND h.unsent), 0)::int8 AS queued, \
                    coalesce(sum(h.referenced) FILTER (WHERE h.confirmed), 0)::int8 AS referenced_held, \
                    coalesce(sum(h.referenced) FILTER (WHERE NOT h.confirmed AND NOT h.unsent), 0)::int8 \
                      AS referenced_sending, \
                    coalesce(sum(h.referenced) FILTER (WHERE NOT h.confirmed AND h.unsent), 0)::int8 \
                      AS referenced_queued, \
                    coalesce(sum(h.gone), 0)::int8 AS to_remove \
               FROM (SELECT h.held, h.referenced, h.gone, {CONFIRMED} AS confirmed, \
                            coalesce(h.sequence >= o.first, false) AS unsent \
                       FROM sync.tally h WHERE h.replica_id = s.id AND h.relation = $2) h) c"
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Holds `text` against `dashboard/src/core/contract/<file>`, the copy
    /// the dashboard builds and tests against; `UPDATE_CONTRACT=1` writes it.
    pub(crate) fn matches_contract(file: &str, text: &str) {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../dashboard/src/core/contract")
            .join(file);
        if std::env::var_os("UPDATE_CONTRACT").is_some() {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, text).unwrap();
        }
        let written = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            written == text,
            "{file} is not what the engine answers: UPDATE_CONTRACT=1 rewrites it"
        );
    }

    /// The dashboard's types for the answers are these types, generated:
    /// a field renamed, added or typed otherwise here changes them there,
    /// and the dashboard's type-check reads its fixtures against them.
    #[test]
    fn the_dashboards_types_are_generated_from_these() {
        use ts_rs::TS;
        let cfg = ts_rs::Config::new().with_large_int("number");
        let decls = [
            (ReplicaState::docs(), ReplicaState::decl(&cfg)),
            (Lifecycle::docs(), Lifecycle::decl(&cfg)),
            (RowState::docs(), RowState::decl(&cfg)),
            (NoteKind::docs(), NoteKind::decl(&cfg)),
            (UpProgress::docs(), UpProgress::decl(&cfg)),
            (UpTable::docs(), UpTable::decl(&cfg)),
            (Backlog::docs(), Backlog::decl(&cfg)),
            (ReplicaOverview::docs(), ReplicaOverview::decl(&cfg)),
            (ReplicaCounts::docs(), ReplicaCounts::decl(&cfg)),
            (TableOverview::docs(), TableOverview::decl(&cfg)),
            (Listed::<()>::docs(), Listed::<()>::decl(&cfg)),
            (Parked::docs(), Parked::decl(&cfg)),
            (Quarantined::docs(), Quarantined::decl(&cfg)),
            (Unfiled::docs(), Unfiled::decl(&cfg)),
            (Failing::docs(), Failing::decl(&cfg)),
            (Silent::docs(), Silent::decl(&cfg)),
            (TableFiled::docs(), TableFiled::decl(&cfg)),
            (TableLagging::docs(), TableLagging::decl(&cfg)),
            (Health::docs(), Health::decl(&cfg)),
            (Unhashable::docs(), Unhashable::decl(&cfg)),
            (Baseline::docs(), Baseline::decl(&cfg)),
            (Overview::docs(), Overview::decl(&cfg)),
            (Listing::docs(), Listing::decl(&cfg)),
            (StateEntry::docs(), StateEntry::decl(&cfg)),
            (States::docs(), States::decl(&cfg)),
            (TableProgress::docs(), TableProgress::decl(&cfg)),
            (ReplicaProgress::docs(), ReplicaProgress::decl(&cfg)),
            (Progress::docs(), Progress::decl(&cfg)),
            (Delivery::docs(), Delivery::decl(&cfg)),
            (TableCounts::docs(), TableCounts::decl(&cfg)),
            (Counts::docs(), Counts::decl(&cfg)),
            (RowPlace::docs(), RowPlace::decl(&cfg)),
            (RowProgress::docs(), RowProgress::decl(&cfg)),
            (WishState::docs(), WishState::decl(&cfg)),
            (WishCounts::docs(), WishCounts::decl(&cfg)),
            (WishEntry::docs(), WishEntry::decl(&cfg)),
            (WishListing::docs(), WishListing::decl(&cfg)),
            (Retained::docs(), Retained::decl(&cfg)),
            (Retention::docs(), Retention::decl(&cfg)),
            (
                crate::bulk::BulkLoad::docs(),
                crate::bulk::BulkLoad::decl(&cfg),
            ),
            (crate::bulk::Loads::docs(), crate::bulk::Loads::decl(&cfg)),
        ];
        let mut text = format!(
            "// Generated from magic_sync::status by its test \
             `the_dashboards_types_are_generated_from_these`: UPDATE_CONTRACT=1 rewrites it.\n\n\
             /** The contract these types describe: an answer of another is refused. */\n\
             export const CONTRACT = {CONTRACT}\n"
        );
        for (docs, decl) in decls {
            text.push('\n');
            // Rust's intra-doc links read as plain code in TypeScript.
            text.push_str(
                &docs
                    .unwrap_or_default()
                    .replace("[`", "`")
                    .replace("`]", "`"),
            );
            text.push_str("export ");
            text.push_str(&decl);
            text.push('\n');
        }
        matches_contract("types.ts", &text);
    }

    /// An empty answer is one that waits for nothing.
    #[test]
    fn a_health_with_nothing_in_it_is_healthy() {
        let health = Health::default();
        assert!(health.healthy);
        assert_eq!(
            health.pending + health.parked.total + health.failing.total,
            0
        );
    }

    fn note(partition: Option<Uuid>, replica: Option<Uuid>, parked: bool) -> NoteGroup {
        NoteGroup {
            table: None,
            partition,
            replica,
            parked,
            count: 1,
            oldest: Utc::now(),
        }
    }

    /// The fold gives each replica what the scan over every note did: a note
    /// concerns a replica when its partition and the replica it is about each
    /// match or are absent.
    #[test]
    fn folding_the_notes_counts_what_may_concern_each_replica() {
        let (p, q) = (Uuid::now_v7(), Uuid::now_v7());
        let (a, b, c) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        let partition_of = HashMap::from([(a, Some(p)), (b, Some(p)), (c, Some(q))]);
        let mut notes = Vec::new();
        for partition in [None, Some(p), Some(q)] {
            for replica in [None, Some(a), Some(b), Some(c)] {
                for parked in [false, true] {
                    notes.push(note(partition, replica, parked));
                }
            }
        }
        let folded = Folded::of(&notes, &partition_of);
        for (&replica, &partition) in &partition_of {
            let concerns = |n: &&NoteGroup| {
                n.partition.is_none_or(|x| Some(x) == partition)
                    && n.replica.is_none_or(|r| r == replica)
            };
            let sum = |f: &dyn Fn(&NoteGroup) -> bool| -> i64 {
                notes
                    .iter()
                    .filter(concerns)
                    .filter(|n| f(n))
                    .map(|n| n.count)
                    .sum()
            };
            let counted = folded.count(replica, partition);
            assert_eq!(counted.pending, sum(&|n| !n.parked), "{replica}");
            assert_eq!(counted.parked, sum(&|n| n.parked), "{replica}");
            assert_eq!(
                counted.own_parked,
                sum(&|n| n.parked && n.replica.is_some()),
                "{replica}"
            );
        }
    }
}

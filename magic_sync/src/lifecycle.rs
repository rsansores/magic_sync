//! The life of a replica on the server, besides the host's word on whether
//! it is live ([`Replicas::live`](crate::plan::Replicas::live)): held at a
//! mark before it is live, suspended, forgotten.
//!
//! | State | Sent to | Its uploads | What the engine keeps for it |
//! |---|---|---|---|
//! | `pending` (at mark X) | no | — | the notes of its partition after X |
//! | `provisioning` | a snapshot | filed | what it holds, as the snapshot says |
//! | `running` | yes | filed | what it holds |
//! | `suspended` (at mark S) | no | filed | what it holds, and the notes of its partition after S |
//! | `forgotten` | no | as any replica's that holds nothing | nothing |
//!
//! A note is never written for one replica: a change is noted once, for all
//! of them. A state says only whether the notes are planned for a replica
//! (`provisioning`, `running`) and whether they are kept for it, done or
//! not, past `Settings::prune_after` (`pending`, `suspended`). Nothing here
//! has a time limit or a cap: the engine never forgets a replica by itself,
//! and [`Engine::retention`] shows what each one waiting retains, with an
//! alarm past what the host chose (`Settings::retention_alarm`).
//!
//! | From | To | By |
//! |---|---|---|
//! | none, or `forgotten` | `provisioning` | the host making it live |
//! | none, or `forgotten` | `pending` | [`Engine::hold`], at a mark taken within `Settings::prune_after` that no prune went past |
//! | `pending` | `provisioning`, by adoption from its mark | the host making it live in the partition it was held in |
//! | `provisioning` | `running` | the replica confirming its snapshot |
//! | `provisioning`, `running` | `suspended` | [`Engine::suspend`] |
//! | `suspended` | `provisioning`, by adoption from its mark | [`Engine::resume`], forgetting how sending to it went |
//! | `forgotten` while the host counts it live | `provisioning` | [`Engine::resume`], forgetting how sending to it went |
//! | `suspended` | `provisioning` | the host moving it to another partition, as any live replica moved |
//! | `pending`, `provisioning`, `running`, `suspended` | `forgotten` | [`Engine::forget`], or the host letting it go |
//! | `pending` | `forgotten` | the host placing it out of the partition it is held in, or deleting its row |
//! | `running` | `provisioning` | [`note_resync`](crate::plan::note_resync), or anything else that provisions it again |
//!
//! Each transition runs in the caller's transaction, as one statement or
//! a few: a host changes the engine's tables only through these.
//!
//! What follows a mark is never told by the clock. A mark is a snapshot of
//! the server's transactions ([`Engine::mark`]): a note changed after it when
//! its transaction is one the snapshot does not see — one still running
//! when the mark was taken changed after it, whenever it began.
//!
//! A replica held, or suspended, at a mark has what it should hold as of it:
//! the next provisioning of it is **by adoption** from the mark, once — a
//! row that did not change since goes as its key and its identity
//! ([`Codec::identity`](crate::wire::Codec::identity)), and the replica
//! keeps the row it has; any other goes whole. It is from scratch instead
//! for a replica whose last upload spoke a protocol that cannot read kept
//! rows, or one a provisioning was noted for while it waited.

use crate::plan::{resync_sql, Engine};
use crate::status::{Scope, CONTRACT};
use crate::{Conn, Error};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A point in the server's history, as [`Engine::mark`] took it: what a
/// replica held at it has every change committed before it, and none after.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Mark(i64);

impl Mark {
    /// The mark numbered `id`, as [`Mark::id`] answered it.
    #[must_use]
    pub const fn from_id(id: i64) -> Self {
        Mark(id)
    }

    /// Its number, for a host to keep and give back to [`Mark::from_id`].
    #[must_use]
    pub const fn id(self) -> i64 {
        self.0
    }
}

/// Where a replica is in its life on the server. Not how it is doing — that
/// is its `ReplicaState`, shown beside.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Lifecycle {
    /// Held at a mark — it has its partition as of the mark — and not live
    /// yet: sent nothing, and the notes of its partition after the mark are
    /// kept for it.
    Pending,
    /// Sent a snapshot of what it should hold, which it has not confirmed
    /// yet: a provisioning is noted for it, or its snapshot is on its way.
    Provisioning,
    /// Sent every change, as it is planned.
    Running,
    /// Sent nothing since a mark, while what it uploads is filed as ever;
    /// what it holds, and the notes of its partition after the mark or not
    /// sent it by then, are kept for it.
    Suspended,
    /// Nothing is kept for it, and nothing sent it until the host makes it
    /// live again — or, while the host still counts it live,
    /// [`Engine::resume`] provisions it again.
    Forgotten,
}

impl Lifecycle {
    /// The word it is written as, in JSON.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Lifecycle::Pending => "pending",
            Lifecycle::Provisioning => "provisioning",
            Lifecycle::Running => "running",
            Lifecycle::Suspended => "suspended",
            Lifecycle::Forgotten => "forgotten",
        }
    }

    /// The state `word` writes; `None` for a word of no state this build
    /// knows.
    #[must_use]
    pub fn of(word: &str) -> Option<Self> {
        [
            Lifecycle::Pending,
            Lifecycle::Provisioning,
            Lifecycle::Running,
            Lifecycle::Suspended,
            Lifecycle::Forgotten,
        ]
        .into_iter()
        .find(|l| l.as_str() == word)
    }
}

/// Whether the note aliased `n` changed after the mark aliased `m`
/// (`sync.marks`), as SQL: numbered past the last number the mark saw drawn,
/// written by a transaction its snapshot does not see, or by the one that
/// took it. A database moved to another cluster — `pg_dump` into
/// `pg_restore`, its transaction ids starting elsewhere — numbers its notes
/// on from where it was: a note numbered past a mark taken before the move
/// is after it, whatever its transaction id. A note written before a move,
/// against a mark taken after it, is judged by an id of another cluster:
/// one of a cluster behind is before the mark, as it is; one of a cluster
/// ahead is taken for after it — kept, and nothing lost.
pub(crate) fn after(n: &str, m: &str) -> String {
    format!(
        "({n}.id > {m}.noted OR NOT pg_visible_in_snapshot({n}.xact, {m}.snapshot) \
          OR {n}.xact IS NOT DISTINCT FROM {m}.xact)"
    )
}

/// Whether the replica aliased `r` (`sync.replicas`), held or suspended at
/// the mark aliased `m`, retains the note aliased `n`, as SQL: one of its
/// partition, or of none, written after the mark — what changed of what it
/// may hold since, whichever audience plans it — or, of one suspended (or
/// resumed, and not provisioned yet), not planned for it by then: still to
/// be, or planned by a pass that drew past what the mark saw drawn
/// (`sync.notes.done_by`), so for the others alone. A pass and a
/// suspension take turns ([`LOCK`]): a pass that planned a note before the
/// mark planned it for that replica too, and drew before the mark was
/// taken; one after, after. Never the clock. A provisioning is no change, nor is a retry
/// of what was set aside for some replica: it changes nothing a replica may
/// hold, and comes again every `retry_every` while the row stays set aside
/// — as it does for a replica sent nothing. But a provisioning noted for the
/// replica itself is retained, so the provisioning that ends its wait is
/// from scratch ([`adoptable`]).
pub(crate) fn retains(n: &str, r: &str, m: &str) -> String {
    format!(
        "((({n}.kind NOT IN ('resync', 'retry') \
           AND ({n}.partition_id IS NULL OR {n}.partition_id = {r}.partition_id)) \
          OR ({n}.kind = 'resync' AND {n}.replica_id = {r}.replica_id)) \
         AND ({} OR (({r}.lifecycle = 'suspended' OR {r}.adopting = 'held') \
                     AND ({n}.done_at IS NULL OR {n}.done_by > {m}.noted))))",
        after(n, m)
    )
}

/// Whether the bulk load aliased `b` may have written, unnoted, what the
/// replica aliased `r`, at the mark aliased `m`, lacks, as SQL: a load it is
/// not held by ([`crate::bulk::Load::held_by`]) — whose writes it has by
/// another way — that was not both finished as the mark sees it — every
/// write of it committed before the mark: `bulk::finish` waits for them —
/// and settled by a pass that drew no more than the mark saw drawn. A pass
/// and a suspension take turns ([`LOCK`]): a load settled before a replica
/// was suspended was settled for it — provisioned again, if of its
/// partition, or noted what it may be owed, which it retains while not
/// planned. A load still open, or not settled yet, may write what it lacks
/// until then. Never by the clock.
pub(crate) fn unseen(b: &str, r: &str, m: &str) -> String {
    format!(
        "(NOT EXISTS (SELECT 1 FROM sync.bulk_holders bh \
                       WHERE bh.load_id = {b}.id AND bh.replica_id = {r}.replica_id) \
          AND ({b}.settled_by IS NULL OR {b}.settled_by > {m}.noted \
               OR {b}.finished_xact IS NULL \
               OR NOT pg_visible_in_snapshot({b}.finished_xact, {m}.snapshot) \
               OR {b}.finished_xact IS NOT DISTINCT FROM {m}.xact))"
    )
}

/// Whether the replica aliased `r`, held or suspended at its mark, may be
/// provisioned by adoption from it, as SQL: it did not last speak a
/// protocol that cannot read one, and no provisioning was noted for it
/// since — one noted while it waited asks for one from scratch, whatever
/// asked: its digests, a gap, a database restored, an operator.
pub(crate) fn adoptable(r: &str) -> String {
    format!(
        "({r}.mark IS NOT NULL AND coalesce({r}.protocol, {kept}) >= {kept} \
          AND NOT EXISTS (SELECT 1 FROM sync.notes p JOIN sync.marks pm ON pm.id = {r}.mark \
                           WHERE p.kind = 'resync' AND p.replica_id = {r}.replica_id \
                             AND ({} OR p.done_at IS NULL OR p.done_by > pm.noted)))",
        after("p", "pm"),
        kept = crate::envelope::KEPT
    )
}

/// The replica aliased `r`'s [`Lifecycle`], as SQL: one sent to is
/// provisioning while a provisioning is noted for it, due or not — as a
/// filing that judges its uploads says — or until it confirms the end of a
/// snapshot of this epoch, and running after.
pub(crate) fn lifecycle_sql(r: &str) -> String {
    format!(
        "CASE WHEN {r}.lifecycle <> 'active' THEN {r}.lifecycle \
              WHEN EXISTS (SELECT 1 FROM sync.notes p WHERE p.kind = 'resync' \
                              AND p.replica_id = {r}.replica_id AND p.done_at IS NULL) \
                OR NOT EXISTS (SELECT 1 FROM sync.chains c CROSS JOIN sync.epoch e \
                                WHERE c.replica_id = {r}.replica_id AND c.snapshot_end IS NOT NULL \
                                  AND {r}.applied_epoch = e.epoch \
                                  AND {r}.applied_sequence >= c.snapshot_end) \
              THEN 'provisioning' ELSE 'running' END"
    )
}

/// The statement that takes a mark, `RETURNING id`: the snapshot, then the
/// last number drawn for a note — read after the snapshot was taken, so a
/// note numbered past it was written by a transaction the snapshot did not
/// see committed; 0 while none was drawn, so the first one is past it. Read
/// with what drawing one needs (`USAGE` on the sequence).
pub(crate) const MARK: &str = "INSERT INTO sync.marks (snapshot, noted, xact, taken_at) \
     SELECT pg_current_snapshot(), coalesce(pg_sequence_last_value('sync.notes_id_seq'), 0), \
            pg_current_xact_id_if_assigned(), clock_timestamp() \
     RETURNING id";

/// How sending to a replica went — failures, the last error, when it is
/// tried again, refusals, the heals' backoff — forgotten, as SQL to `SET`
/// on `sync.replicas`: a replica forgotten, or resumed, is not failing for
/// what failed before.
pub(crate) const UNSENT: &str =
    "failures = 0, retry_after = NULL, last_error = NULL, refusals = 0, heals = 0";

/// A note done, as SQL to `SET` on `sync.notes`: when (`done_at`, shown,
/// and how old it is for the prune), and by which pass (`done_by`), a
/// number drawn from the notes' sequence once for the statement. What a
/// suspended replica retains of what was not planned for it by then
/// ([`retains`]) is told by that number, never by the clock: a pass and a
/// change of lifecycle take turns ([`LOCK`]), so a statement of a pass that
/// commits before a suspension drew no more than the mark saw drawn
/// (`sync.marks.noted`), and one that commits after it drew past it. Every
/// statement that marks a note done stamps it so; one outside a pass —
/// a note nothing plans any more, closed when the relay looks at the
/// declarations — may draw before a suspension it commits after, and closes
/// only what no replica, suspended or not, is sent.
pub(crate) const DONE: &str = "done_at = now(), done_by = (SELECT nextval('sync.notes_id_seq'))";

/// Whether the mark `$1` may have lost a change to a prune, as a row —
/// none for a mark not taken, or let go of — locking the mark against a
/// prune letting it go, for [`Engine::hold`], once it locked how far the
/// prunes went (`sync.pruned`) against one going further: taken longer ago than
/// `prune_after`, as the relay keeps it (a rule of thumb); taken in a
/// cluster the database left, its snapshot ahead of this one's; or gone
/// past, the exact rule. A note pruned was committed before the prune that
/// deleted it: a mark whose snapshot sees the last prune that deleted any
/// lost none. One that does not lost one when a note pruned is numbered past
/// what it saw drawn, or its transaction is one its snapshot may not see —
/// at or past its oldest running — which the highest of them tells: a
/// prune may have gone past it, and it is refused. Never by the clock.
const PAST: &str = "SELECT coalesce(m.taken_at <= clock_timestamp() - s.prune_after, false), \
            pg_snapshot_xmax(m.snapshot) > pg_snapshot_xmax(pg_current_snapshot()), \
            coalesce(w.pruner < pg_snapshot_xmax(pg_current_snapshot()) \
                     AND NOT pg_visible_in_snapshot(w.pruner, m.snapshot) \
                     AND (w.noted > m.noted OR w.xact >= pg_snapshot_xmin(m.snapshot)), false) \
       FROM sync.marks m CROSS JOIN sync.settings s CROSS JOIN sync.pruned w \
      WHERE m.id = $1 \
        FOR KEY SHARE OF m";

/// The advisory lock ("SYNCLIFE") that orders a change of lifecycle against
/// a pass: a pass holds it shared from before its snapshot until it
/// committed ([`passing`], [`passed`]); a change takes it alone, for its
/// transaction ([`changing`]). So a pass never plans, against a snapshot
/// from before a change, for a replica the change suspended or forgot —
/// writing it messages, and recording rows held, after the change let go
/// of them: the change waits for the pass under way, and the next pass for
/// the change.
const LOCK: i64 = 0x5359_4e43_4c49_4645;

/// Takes [`LOCK`] shared for a pass, on the session: before the pass's
/// transaction begins, so its snapshot follows any change that held it.
/// Once on a session, whatever a [`passed`] that failed left: a hold left
/// behind is let go of by the next pass's.
pub(crate) async fn passing(conn: &mut Conn) -> Result<(), Error> {
    sqlx::query(
        "SELECT pg_advisory_lock_shared($1) WHERE NOT EXISTS ( \
           SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() \
              AND mode = 'ShareLock' AND objsubid = 1 \
              AND classid = ($1 >> 32)::oid AND objid = ($1 & 4294967295)::oid)",
    )
    .bind(LOCK)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Lets go of [`LOCK`] once the pass committed, or failed.
pub(crate) async fn passed(conn: &mut Conn) -> Result<(), Error> {
    sqlx::query("SELECT pg_advisory_unlock_shared($1)")
        .bind(LOCK)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// A transaction of the caller's — or one of its own, outside one — for a
/// change of lifecycle, holding [`LOCK`] alone until it ends: `READ
/// COMMITTED`, so what the change reads after the lock follows every pass
/// before it.
async fn changing(conn: &mut Conn) -> Result<sqlx::Transaction<'_, crate::Db>, Error> {
    let mut tx = read_committed(
        conn,
        "a replica's lifecycle changes in a READ COMMITTED transaction",
        "a pass may plan for it after the change, from a snapshot before",
    )
    .await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(LOCK)
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// A transaction nested in the caller's, which must be `READ COMMITTED` —
/// each statement then reads what committed before it, past the locks the
/// one before took — or one of its own, `READ COMMITTED`, outside one:
/// [`Error::Misuse`], saying `what` and `why`, in a transaction of another
/// level.
pub(crate) async fn read_committed<'c>(
    conn: &'c mut Conn,
    what: &str,
    why: &str,
) -> Result<sqlx::Transaction<'c, crate::Db>, Error> {
    use sqlx::{Connection as _, TransactionManager as _};
    type Manager = <crate::Db as sqlx::Database>::TransactionManager;
    if Manager::get_transaction_depth(conn) == 0 {
        return Ok(conn
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?);
    }
    let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
        .fetch_one(&mut *conn)
        .await?;
    if isolation != "read committed" {
        return Err(Error::Misuse(format!(
            "{what}, and this one is {isolation}: {why}"
        )));
    }
    Ok(conn.begin().await?)
}

/// What [`Engine::retention`] answers: every replica of a scope held or
/// suspended, and what the engine keeps for it.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "utoipa",
    schema(
        description = "Every replica of a scope held or suspended, and what the engine keeps for it."
    )
)]
#[non_exhaustive]
pub struct Retention {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The server's time when the answer was read.
    pub now: DateTime<Utc>,
    /// Bytes of notes past which a replica's retention is an alarm, as the
    /// relay last started with (its `retention_alarm` setting): `None`, never.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub alarm_bytes: Option<i64>,
    /// Each replica of the scope that is pending or suspended, those that
    /// retain the most first.
    pub replicas: Vec<Retained>,
}

/// One replica held or suspended, and what the engine keeps for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Retained {
    /// The replica.
    pub replica: Uuid,
    /// The audience it is of.
    pub audience: String,
    /// Its partition.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub partition: Option<Uuid>,
    /// `pending` or `suspended`.
    pub lifecycle: Lifecycle,
    /// Since when it is.
    pub since: DateTime<Utc>,
    /// The mark it is held or suspended at: `None` for one suspended before
    /// it confirmed a snapshot, which retains nothing — it is provisioned
    /// from scratch when it resumes.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub mark: Option<i64>,
    /// When that mark was taken.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub marked_at: Option<DateTime<Utc>>,
    /// Notes kept for it: of its partition, or of none, written after the
    /// mark — and, of one suspended, those not sent it by then.
    pub notes: i64,
    /// What they take, as stored.
    pub bytes: i64,
    /// Of those, the notes written in the last day: how fast it grows.
    pub notes_last_day: i64,
    /// What those take.
    pub bytes_last_day: i64,
    /// It retains more than `alarm_bytes`: an alarm, for an operator to
    /// resume it or forget it — the engine does neither.
    pub alarm: bool,
}

/// The replicas a scope names, as SQL over `sync.replicas r` with `$1` (every
/// one), `$2` (a partition), `$3` (ids) and `$4` (an audience's name)
/// bound by [`Engine::scope`].
const IN_SCOPE: &str = "($1 OR r.partition_id = $2 OR r.replica_id = ANY($3) OR r.audience = $4)";

/// A scope's binds for [`IN_SCOPE`].
type Scoped<'a> = (bool, Option<Uuid>, Vec<Uuid>, Option<&'a str>);

impl Engine {
    /// Takes a mark, in the caller's transaction, and answers it: a
    /// replica held at it ([`Engine::hold`]) has every change committed
    /// before it, and is owed every change after. A transaction still
    /// running when it is taken changed after it; so does what the caller's
    /// own transaction writes, before the mark or after it. Hold a replica
    /// at it within `Settings::prune_after`: the changes after a mark no
    /// replica is at are pruned as any other, and the mark with them — a
    /// hold at it is refused once it is older, or once a prune went past
    /// it, whenever that was.
    ///
    /// # Errors
    ///
    /// [`Error::Database`] when the database fails.
    pub async fn mark(&self, conn: &mut Conn) -> Result<Mark, Error> {
        let id: i64 = sqlx::query_scalar(MARK).fetch_one(&mut *conn).await?;
        Ok(Mark(id))
    }

    /// Holds `replica`, of `partition`, at `mark`, in the caller's
    /// transaction — any: no pass plans for a replica not live, so none
    /// waits for it; a prune under way is waited for, and no prune deletes
    /// a note until that transaction ends — at a mark taken within
    /// `Settings::prune_after` that no prune went past (see
    /// [`Engine::mark`]): it has the partition as of the mark, and is not live
    /// yet — written by a bulk load, say. It is sent nothing, and the
    /// notes of its partition written after the mark are kept for it, however
    /// long it waits, until the host makes it live, which provisions it
    /// by adoption from the mark — what did not change since sent as its
    /// key and its identity ([`Codec::identity`](crate::wire::Codec::identity)),
    /// the rest whole — or [`Engine::forget`] lets it go — or the host's relation no longer
    /// places it in that partition, or has no row of it, which forgets it.
    /// A replica held again takes the new mark.
    ///
    /// # Errors
    ///
    /// [`Error::Misuse`] for a replica no audience's relation names, a
    /// partition given to replicas that have none or none given to ones that
    /// do, a partition the host's relation does not place it in, a mark not
    /// taken (or one a prune let go of), taken longer ago than
    /// `Settings::prune_after` as the relay keeps it, taken in a cluster the
    /// database has left, or gone past by a prune — a note after it may be
    /// pruned; in a transaction not `READ COMMITTED`, also one a prune
    /// committed since its snapshot may have gone past — or a replica the engine sees live (one the host makes live
    /// before the relay looks is provisioned all the same);
    /// [`Error::Database`] when the database fails.
    pub async fn hold(
        &self,
        conn: &mut Conn,
        replica: Uuid,
        partition: Option<Uuid>,
        mark: Mark,
    ) -> Result<(), Error> {
        self.hold_at(conn, replica, partition, mark, false).await
    }

    /// [`Engine::hold`]; `retained`: the notes of `partition` after `mark`
    /// are kept whatever the prunes did — the mark of a bulk load open of
    /// that partition, held open by the caller's transaction, whose notes
    /// the prune keeps from when it began ([`crate::bulk`]) — so a prune
    /// that went past the mark, or the mark's age, refuses nothing.
    pub(crate) async fn hold_at(
        &self,
        conn: &mut Conn,
        replica: Uuid,
        partition: Option<Uuid>,
        mark: Mark,
        retained: bool,
    ) -> Result<(), Error> {
        // One transaction, nested in the caller's if any: the mark is locked
        // from when it is read until the replica is held at it.
        let mut tx = sqlx::Connection::begin(&mut *conn).await?;
        let conn: &mut Conn = &mut tx;
        let Some(a) = self.audience_of(conn, replica).await? else {
            return Err(Error::Misuse(format!(
                "{replica} is a replica of no audience: only one is held"
            )));
        };
        let planner = &self.audiences[a];
        if planner.replicas.partition.is_some() != partition.is_some() {
            return Err(Error::Misuse(format!(
                "{replica} is held {} a partition, and the replicas of `{}` have {}",
                if partition.is_some() { "in" } else { "in no" },
                planner.name,
                if planner.replicas.partition.is_some() {
                    "one"
                } else {
                    "none"
                },
            )));
        }
        if let (Some(column), Some(partition)) = (planner.replicas.partition, partition) {
            let placed: bool = sqlx::query_scalar(&format!(
                "SELECT EXISTS (SELECT 1 FROM {} WHERE id = $1 AND {} = $2)",
                planner.replicas.relation,
                crate::dialect::ident(column)
            ))
            .bind(replica)
            .bind(partition)
            .fetch_one(&mut *conn)
            .await?;
            if !placed {
                return Err(Error::Misuse(format!(
                    "{replica} is held in partition {partition}, and `{}` does not place it there",
                    planner.replicas.relation
                )));
            }
        }
        // The mark locked against a prune letting it go, and how far the
        // prunes went locked against one going further — until the replica
        // is held at it, and its notes are retained: a prune that went
        // first is waited for, and judged; one after keeps them.
        // The row first, in a statement of its own: the next one reads it,
        // and the prunes' transactions, from a snapshot after the lock.
        let judged = match sqlx::query("SELECT 1 FROM sync.pruned FOR SHARE")
            .execute(&mut *conn)
            .await
        {
            Ok(_) => {
                sqlx::query_as::<_, (bool, bool, bool)>(PAST)
                    .bind(mark.0)
                    .fetch_optional(&mut *conn)
                    .await
            }
            Err(e) => Err(e),
        };
        let judged = match judged {
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("40001") => {
                return Err(Error::Misuse(format!(
                    "mark {} was not held: a prune ran since this transaction's snapshot, and \
                     may have gone past it — hold from a READ COMMITTED transaction",
                    mark.0
                )));
            }
            judged => judged?,
        };
        match judged {
            None => {
                return Err(Error::Misuse(format!(
                    "mark {} was not taken, or was let go of",
                    mark.0
                )));
            }
            Some((true, _, _)) if !retained => {
                return Err(Error::Misuse(format!(
                    "mark {} was taken longer ago than `prune_after`: the changes after it may \
                     be pruned — take a new one",
                    mark.0
                )));
            }
            Some((_, true, _)) => {
                return Err(Error::Misuse(format!(
                    "mark {} was taken in a cluster the database has left: take a new one",
                    mark.0
                )));
            }
            Some((_, _, true)) if !retained => {
                return Err(Error::Misuse(format!(
                    "mark {} was gone past by a prune: a change after it may be pruned — take a \
                     new one",
                    mark.0
                )));
            }
            Some(_) => {}
        }
        let held: Option<bool> = sqlx::query_scalar(
            "INSERT INTO sync.replicas AS r \
               (replica_id, live, partition_id, audience, lifecycle, mark, lifecycle_at) \
             VALUES ($1, false, $2, $3, 'pending', $4, clock_timestamp()) \
             ON CONFLICT (replica_id) DO UPDATE SET partition_id = EXCLUDED.partition_id, \
               audience = EXCLUDED.audience, lifecycle = 'pending', mark = EXCLUDED.mark, \
               lifecycle_at = clock_timestamp() \
             WHERE NOT r.live AND r.lifecycle IN ('pending', 'forgotten') \
             RETURNING true",
        )
        .bind(replica)
        .bind(partition)
        .bind(planner.name)
        .bind(mark.0)
        .fetch_optional(&mut *conn)
        .await?;
        if held.is_none() {
            return Err(Error::Misuse(format!(
                "{replica} is live: only a replica not live yet, or forgotten, is held"
            )));
        }
        tx.commit().await?;
        Ok(())
    }

    /// Suspends every replica of `scope` the engine sends to, in the
    /// caller's transaction — `READ COMMITTED`, waiting for a pass under
    /// way to commit, and holding off the next until it ends — at a mark
    /// taken now: nothing more is planned
    /// for it — what was written for it before goes on its way — while what
    /// it uploads is filed as ever, and what it holds, and the notes of its
    /// partition after the mark or not yet planned by then, are kept for it,
    /// however long, until
    /// [`Engine::resume`] or [`Engine::forget`]. One suspended before it
    /// confirmed a snapshot keeps no notes: it is provisioned from scratch
    /// when it resumes. Answers the replicas suspended.
    ///
    /// # Errors
    ///
    /// [`Error::Misuse`] for a [`Scope::Partition`] when no audience's
    /// replicas have a partition, a [`Scope::Audience`] the engine has
    /// none of, or a transaction of the caller's that is not `READ
    /// COMMITTED`; [`Error::Database`] when the database fails.
    pub async fn suspend(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<Vec<Uuid>, Error> {
        let (all, partition, ids, audience) = self.scope(scope)?;
        let mut tx = changing(conn).await?;
        let conn: &mut Conn = &mut tx;
        let mark: i64 = sqlx::query_scalar(MARK).fetch_one(&mut *conn).await?;
        let suspended: Vec<Uuid> = sqlx::query_scalar(&format!(
            "UPDATE sync.replicas r SET lifecycle = 'suspended', lifecycle_at = clock_timestamp(), \
                    mark = CASE WHEN {} = 'running' THEN $5 END, adopting = NULL \
              WHERE r.live AND r.lifecycle = 'active' AND {IN_SCOPE} \
              RETURNING r.replica_id",
            lifecycle_sql("r")
        ))
        .bind(all)
        .bind(partition)
        .bind(&ids)
        .bind(audience)
        .bind(mark)
        .fetch_all(&mut *conn)
        .await?;
        tx.commit().await?;
        Ok(sorted(suspended))
    }

    /// Resumes every replica of `scope` that is suspended, or forgotten
    /// while the host still counts it live, in the caller's transaction (as
    /// [`Engine::suspend`] takes it): it is provisioned again, and sent to
    /// from then on — how sending to it went before (failures, the last
    /// error, when it is tried again, the heals' backoff) is forgotten, as
    /// [`Engine::forget`] forgets it. One suspended at a mark is provisioned
    /// by adoption from it: what it holds, as the engine records it, that
    /// did not change since goes as its key and its identity
    /// ([`Codec::identity`](crate::wire::Codec::identity)), the rest whole.
    /// Any other is provisioned from scratch — one suspended before it
    /// confirmed a snapshot, forgotten, last speaking a protocol that cannot
    /// read an adoption, or one a provisioning was noted for while it was
    /// suspended. Answers the replicas resumed. A replica the host no
    /// longer counts live is not resumed: it comes back when the host makes
    /// it live.
    ///
    /// # Errors
    ///
    /// As [`Engine::suspend`].
    pub async fn resume(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<Vec<Uuid>, Error> {
        let (all, partition, ids, audience) = self.scope(scope)?;
        let mut tx = changing(conn).await?;
        let conn: &mut Conn = &mut tx;
        // Adopted from its suspension's mark: what it lacks is what changed
        // after the mark, and what was not planned for it by then — both
        // kept for it — what it holds older than its newest note, and what
        // the engine does not record it holding.
        let adopts = format!("r.lifecycle = 'suspended' AND {}", adoptable("r"));
        let resumed: Vec<(Uuid, Option<Uuid>)> = sqlx::query_as(&format!(
            "UPDATE sync.replicas r SET lifecycle = 'active', lifecycle_at = clock_timestamp(), \
                    mark = CASE WHEN {adopts} THEN r.mark END, \
                    adopting = CASE WHEN {adopts} THEN 'held' END, \
                    {UNSENT} \
              WHERE r.live AND r.lifecycle IN ('suspended', 'forgotten') AND {IN_SCOPE} \
              RETURNING r.replica_id, r.partition_id"
        ))
        .bind(all)
        .bind(partition)
        .bind(&ids)
        .bind(audience)
        .fetch_all(&mut *conn)
        .await?;
        let (replicas, partitions): (Vec<Uuid>, Vec<Option<Uuid>>) = resumed.into_iter().unzip();
        sqlx::query(&resync_sql("SELECT * FROM unnest($1::uuid[], $2::uuid[])"))
            .bind(&replicas)
            .bind(&partitions)
            .execute(&mut *conn)
            .await?;
        tx.commit().await?;
        Ok(sorted(replicas))
    }

    /// Forgets every replica of `scope` that is pending, sent to or
    /// suspended, in the caller's transaction (as [`Engine::suspend`] takes
    /// it): what the engine records it holding, what waits in its outbox and
    /// every note kept for it are let
    /// go of, and it is sent nothing — what it uploads is filed as any
    /// replica's that holds nothing — until the host makes it live again,
    /// or, while the host still counts it live, [`Engine::resume`]: either
    /// provisions it from scratch. Answers the replicas forgotten.
    ///
    /// # Errors
    ///
    /// As [`Engine::suspend`].
    pub async fn forget(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<Vec<Uuid>, Error> {
        let (all, partition, ids, audience) = self.scope(scope)?;
        let mut tx = changing(conn).await?;
        let conn: &mut Conn = &mut tx;
        // The replicas' rows first, each waiting for a filing of it under
        // way — with how sending to them went: nothing is sent them now —
        // then what is kept of them, each in a statement — a snapshot — of
        // its own, after: what that filing recorded goes too.
        let forgotten: Vec<Uuid> = sqlx::query_scalar(&format!(
            "UPDATE sync.replicas r SET lifecycle = 'forgotten', mark = NULL, adopting = NULL, \
                    lifecycle_at = clock_timestamp(), \
                    partition_id = CASE WHEN r.live THEN r.partition_id END, \
                    {UNSENT} \
              WHERE r.lifecycle <> 'forgotten' AND {IN_SCOPE} \
              RETURNING r.replica_id"
        ))
        .bind(all)
        .bind(partition)
        .bind(&ids)
        .bind(audience)
        .fetch_all(&mut *conn)
        .await?;
        for table in ["held", "gone", "outbox", "chains"] {
            sqlx::query(&format!(
                "DELETE FROM sync.{table} WHERE replica_id = ANY($1)"
            ))
            .bind(&forgotten)
            .execute(&mut *conn)
            .await?;
        }
        tx.commit().await?;
        Ok(sorted(forgotten))
    }

    /// Every replica of `scope` held or suspended, and what the engine keeps
    /// for it: its mark, since when, the notes retained and what they take,
    /// and how much of that came in the last day — those that retain the
    /// most first. One read: it counts the notes retained for each.
    ///
    /// # Errors
    ///
    /// As [`Engine::progress`]; and [`Error::Misuse`] as
    /// [`Engine::suspend`] does.
    pub async fn retention(&self, conn: &mut Conn, scope: Scope<'_>) -> Result<Retention, Error> {
        let (all, partition, ids, audience) = self.scope(scope)?;
        let mut tx = crate::status::snapshot(conn).await?;
        let (now, alarm): (DateTime<Utc>, Option<i64>) =
            sqlx::query_as("SELECT now(), retention_alarm FROM sync.settings")
                .fetch_one(&mut *tx)
                .await?;
        #[allow(clippy::type_complexity)]
        let rows: Vec<(
            Uuid,
            String,
            Option<Uuid>,
            String,
            DateTime<Utc>,
            Option<i64>,
            Option<DateTime<Utc>>,
            i64,
            i64,
            i64,
            i64,
        )> = sqlx::query_as(&format!(
            "SELECT r.replica_id, coalesce(r.audience, ''), r.partition_id, r.lifecycle, \
                    r.lifecycle_at, m.id, m.taken_at, \
                    coalesce(k.notes, 0), coalesce(k.bytes, 0), \
                    coalesce(k.notes_last_day, 0), coalesce(k.bytes_last_day, 0) \
               FROM sync.replicas r LEFT JOIN sync.marks m ON m.id = r.mark \
               LEFT JOIN LATERAL ( \
                   SELECT count(*) AS notes, sum(pg_column_size(n.*))::int8 AS bytes, \
                          count(*) FILTER (WHERE n.noted_at > now() - interval '1 day') \
                            AS notes_last_day, \
                          sum(pg_column_size(n.*)) FILTER (WHERE n.noted_at > now() - interval '1 day')::int8 \
                            AS bytes_last_day \
                     FROM sync.notes n WHERE m.id IS NOT NULL AND {}) k ON true \
              WHERE r.lifecycle IN ('pending', 'suspended') AND {IN_SCOPE} \
              ORDER BY 9 DESC, r.replica_id",
            retains("n", "r", "m")
        ))
        .bind(all)
        .bind(partition)
        .bind(&ids)
        .bind(audience)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Retention {
            contract: CONTRACT,
            now,
            alarm_bytes: alarm,
            replicas: rows
                .into_iter()
                .filter_map(
                    |(
                        replica,
                        audience,
                        partition,
                        lifecycle,
                        since,
                        mark,
                        marked_at,
                        notes,
                        bytes,
                        notes_last_day,
                        bytes_last_day,
                    )| {
                        Some(Retained {
                            replica,
                            audience,
                            partition,
                            lifecycle: Lifecycle::of(&lifecycle)?,
                            since,
                            mark,
                            marked_at,
                            notes,
                            bytes,
                            notes_last_day,
                            bytes_last_day,
                            alarm: alarm.is_some_and(|a| bytes > a),
                        })
                    },
                )
                .collect(),
        })
    }

    /// The binds of [`IN_SCOPE`] for `scope`.
    fn scope<'a>(&self, scope: Scope<'a>) -> Result<Scoped<'a>, Error> {
        Ok(match scope {
            Scope::All => (true, None, Vec::new(), None),
            Scope::Partition(partition) => {
                if self
                    .audiences
                    .iter()
                    .all(|a| a.replicas.partition.is_none())
                {
                    return Err(Error::Misuse("the replicas have no partition".to_owned()));
                }
                (false, Some(partition), Vec::new(), None)
            }
            Scope::Replicas(ids) => (false, None, ids.to_vec(), None),
            Scope::Audience(name) => {
                if self.audience(name).is_none() {
                    return Err(Error::Misuse(format!("no audience is named `{name}`")));
                }
                (false, None, Vec::new(), Some(name))
            }
        })
    }
}

fn sorted(mut replicas: Vec<Uuid>) -> Vec<Uuid> {
    replicas.sort_unstable();
    replicas
}

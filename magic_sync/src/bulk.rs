//! Bulk loads by partition: a partition written wholesale — a seed, an
//! import — without a note per row.
//!
//! ```no_run
//! # async fn seed(engine: &magic_sync::plan::Engine, pool: sqlx::PgPool, tenant: uuid::Uuid,
//! #               instance: uuid::Uuid) -> Result<(), magic_sync::Error> {
//! use magic_sync::bulk;
//!
//! let mut tx = pool.begin().await?;
//! let load = bulk::begin(&mut tx, tenant, "seed from the old system").await?;
//! load.held_by(engine, &mut tx, instance).await?;
//! tx.commit().await?;
//!
//! // Each page, in a transaction of its own, any process:
//! let mut tx = pool.begin().await?;
//! load.enlist(&mut tx).await?;
//! // ... write the page's rows of `tenant` ...
//! tx.commit().await?;
//!
//! let mut tx = pool.begin().await?;
//! bulk::finish(&mut tx, load).await?;
//! tx.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! - [`begin`] takes a mark ([`Engine::mark`]) and opens a load of one
//!   partition. There is no time limit: a load is open until [`finish`]
//!   finishes it, and [`loads`] lists every one not settled yet.
//! - [`Load::held_by`] says a replica has what the load writes, besides
//!   what the engine sends it: one not live yet is held at the load's mark
//!   ([`Engine::hold`], `pending`), and the notes of its partition after the
//!   mark are kept for it.
//! - [`Load::enlist`] enlists the caller's transaction, `READ COMMITTED`
//!   (`sync.bulk`, set for it): of every table with the partition column —
//!   whatever its rule — the triggers note none of its inserts of a row in
//!   the load's partition, nor its updates of one there before and after
//!   that keep the row's key and what it points at, nor its inserts there
//!   into a group's tables; they record which tables the load wrote so
//!   (`sync.bulk_tables`). A delete, an update of a row's key or of what it
//!   points at, a row that crosses into or out of the partition, a row of a
//!   table without the partition column or whose columns another copies,
//!   what a routing view reads, a group table's update, and whatever a
//!   transaction not enlisted writes — another user's edit during the load
//!   — are noted as ever. A `sync.bulk` that names no open load, or another
//!   transaction, enlists in nothing: every write is noted, and PostgreSQL
//!   warns.
//! - [`finish`] closes it, once every transaction enlisted in it ended. The
//!   next pass of the relay settles it: every replica of the partition sent
//!   to is provisioned again — it has none of what the load wrote — and one
//!   of another partition is sent only the difference, of the tables the
//!   load wrote: the rows of the partition it holds, encoded again, where
//!   they differ from what it was sent; and, where a row of the load's may
//!   be given to it or taken from it — assigned, in a group, following a row
//!   it holds — what its rules give it compared with what it holds. One held
//!   stays held, to be provisioned when the host makes it live. While a load
//!   is open, the changes of its partition after its mark are kept past the
//!   prune, for a replica it is held by later.
//!
//! A replica held, or one running that holds the load by other means, is
//! provisioned from scratch for now, as [`Engine::resume`] does: once the
//! protocol carries a provisioning by adoption, what the load wrote goes to
//! it as identities alone, and what others changed since the mark whole.
//! Such a provisioning must not adopt, from a mark before a load of its
//! partition, a replica the load is not held by: what the load wrote has no
//! notes.

use crate::lifecycle::{Mark, MARK};
use crate::plan::{resync_sql, Engine};
use crate::status::CONTRACT;
use crate::{Conn, Error};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A bulk load of one partition, as [`begin`] opened it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Load(i64);

impl Load {
    /// The load numbered `id`, as [`Load::id`] answered it: for a process
    /// other than the one that began it.
    #[must_use]
    pub const fn from_id(id: i64) -> Self {
        Load(id)
    }

    /// Its number, for a host to keep and give back to [`Load::from_id`].
    #[must_use]
    pub const fn id(self) -> i64 {
        self.0
    }

    /// Says `replica`, of the load's partition, has what the load writes,
    /// besides what the engine sends it, in the caller's transaction, while
    /// the load is open. One not live — not yet, or no longer — is held at
    /// the load's mark ([`Engine::hold`]) however long ago the load began,
    /// and whatever a prune went past since: the notes of its partition
    /// after the mark are kept while the load is open. It is sent nothing,
    /// the notes of its partition after the mark kept for it, until the
    /// host makes it live,
    /// which provisions it — one held already, at a mark taken before the
    /// load's, keeps its mark. One sent to, or suspended, stays as it is: when
    /// the load is settled it is provisioned again with the rest — from
    /// scratch for now, by adoption once the protocol carries it.
    ///
    /// # Errors
    ///
    /// [`Error::Misuse`] for a load finished or never begun, a replica live
    /// in another partition, and whatever [`Engine::hold`] refuses;
    /// [`Error::Database`] when the database fails.
    pub async fn held_by(
        self,
        engine: &Engine,
        conn: &mut Conn,
        replica: Uuid,
    ) -> Result<(), Error> {
        let mut tx = sqlx::Connection::begin(&mut *conn).await?;
        let conn: &mut Conn = &mut tx;
        let (partition, mark) = self.open(conn).await?;
        let known: Option<(bool, String, Option<Uuid>, Option<i64>)> = sqlx::query_as(
            "SELECT live, lifecycle, partition_id, mark FROM sync.replicas WHERE replica_id = $1",
        )
        .bind(replica)
        .fetch_optional(&mut *conn)
        .await?;
        match known {
            Some((true, lifecycle, p, _)) if lifecycle == "active" || lifecycle == "suspended" => {
                if p != Some(partition) {
                    return Err(Error::Misuse(format!(
                        "{replica} is live in another partition than load {}'s ({partition})",
                        self.0
                    )));
                }
            }
            // Held at a mark taken before the load's, in its partition: it
            // keeps that one, and every change after it.
            Some((false, lifecycle, Some(p), Some(m)))
                if lifecycle == "pending" && p == partition && m <= mark => {}
            // At the load's mark: the load, open while this transaction
            // lasts, keeps every note of its partition after it from the
            // prune, however long ago it began.
            _ => {
                engine
                    .hold_at(conn, replica, Some(partition), Mark::from_id(mark), true)
                    .await?;
            }
        }
        sqlx::query(
            "INSERT INTO sync.bulk_holders (load_id, replica_id) VALUES ($1, $2) \
             ON CONFLICT DO NOTHING",
        )
        .bind(self.0)
        .bind(replica)
        .execute(&mut *conn)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Enlists the caller's transaction — `READ COMMITTED` — in the load,
    /// until it ends: the triggers of a table with the partition column note
    /// none of its inserts of a row in the load's partition, nor its updates
    /// of one there before and after that keep the row's key and what it
    /// points at, nor its inserts there into a group's tables. A delete, an
    /// update of a row's key or of what it points at, a row of a table
    /// without the partition column or whose columns another copies, and a
    /// row that crosses into or out of the partition are noted as ever.
    /// Holds the load open until the transaction ends: [`finish`] waits for
    /// it.
    ///
    /// # Errors
    ///
    /// [`Error::Misuse`] outside a transaction, in one that is not `READ
    /// COMMITTED`, or for a load finished or never begun;
    /// [`Error::Database`] when the database fails.
    pub async fn enlist(self, conn: &mut Conn) -> Result<(), Error> {
        type Manager = <crate::Db as sqlx::Database>::TransactionManager;
        if <Manager as sqlx::TransactionManager>::get_transaction_depth(conn) == 0 {
            return Err(Error::Misuse(format!(
                "load {} is enlisted in a transaction, and this connection is in none",
                self.0
            )));
        }
        let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
            .fetch_one(&mut *conn)
            .await?;
        if isolation != "read committed" {
            return Err(Error::Misuse(format!(
                "load {} is enlisted in a READ COMMITTED transaction, and this one is \
                 {isolation}: it could write after the load is finished, unnoted",
                self.0
            )));
        }
        self.open(conn).await?;
        sqlx::query(
            "SELECT set_config('sync.bulk', $1::text || '/' || pg_current_xact_id(), true)",
        )
        .bind(self.0)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    /// The load's partition and mark, once its lock is taken shared until
    /// the caller's transaction ends — as the triggers take it — which
    /// [`finish`] takes alone: a load open, and kept open until then.
    async fn open(self, conn: &mut Conn) -> Result<(Uuid, i64), Error> {
        sqlx::query(LOCK_SHARED)
            .bind(self.0)
            .execute(&mut *conn)
            .await?;
        sqlx::query_as(
            "SELECT partition_id, mark FROM sync.bulk_loads WHERE id = $1 AND finished_at IS NULL",
        )
        .bind(self.0)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(|| Error::Misuse(format!("load {} is finished, or was never begun", self.0)))
    }
}

/// A load's advisory lock ("SBLK", and its number), shared for its
/// transaction: what every transaction that writes in it unnoted holds — the
/// triggers take it too (`sync.bulk_partition`) — and a finish takes alone.
const LOCK_SHARED: &str =
    "SELECT pg_advisory_xact_lock_shared(1396853835, ($1::int8 % 2147483647)::int4)";

/// The same, alone, for a finish.
const LOCK_ALONE: &str = "SELECT pg_advisory_xact_lock(1396853835, ($1::int8 % 2147483647)::int4)";

/// Opens a bulk load of `partition`, in the caller's transaction, at a mark
/// taken now ([`Engine::mark`]): whoever holds it ([`Load::held_by`]) has
/// the partition as of the mark, and what the load writes after. `why` is
/// what an operator reads of it. While it is open, the changes of its
/// partition after the mark are kept past the prune — and until the
/// caller's transaction ends, no prune deletes a note: one under way is
/// waited for, and one after prunes nothing, as for [`Engine::hold`].
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn begin(conn: &mut Conn, partition: Uuid, why: &str) -> Result<Load, Error> {
    // How far the prunes went, locked shared until the caller's transaction
    // ends, as a hold locks it: a prune under way is waited for, before the
    // mark is taken, and one after prunes nothing until the load is seen —
    // the notes after its mark are kept from then on.
    sqlx::query("SELECT 1 FROM sync.pruned FOR SHARE")
        .execute(&mut *conn)
        .await?;
    let id: i64 = sqlx::query_scalar(&format!(
        "WITH mark AS ({MARK}) \
         INSERT INTO sync.bulk_loads (partition_id, mark, why) \
         SELECT $1, id, $2 FROM mark RETURNING id"
    ))
    .bind(partition)
    .bind(why)
    .fetch_one(&mut *conn)
    .await?;
    Ok(Load(id))
}

/// Finishes `load`, in the caller's transaction — after every transaction
/// enlisted in it ended, which it waits for: none is enlisted in it since.
/// The relay's next pass that sees it committed provisions again every
/// replica of its partition sent to, which has none of what the load wrote,
/// and notes for a replica of another what it may be owed of it.
/// A load finished already is left as it is: finishing it again is
/// harmless.
///
/// # Errors
///
/// [`Error::Misuse`] for a load never begun; [`Error::Database`] when the
/// database fails.
pub async fn finish(conn: &mut Conn, load: Load) -> Result<(), Error> {
    // One transaction, nested in the caller's if any: the lock is held from
    // before the load is finished until that commits, so no transaction is
    // enlisted in between.
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    sqlx::query(LOCK_ALONE)
        .bind(load.0)
        .execute(&mut *tx)
        .await?;
    let known: bool = sqlx::query_scalar(
        "WITH finished AS (UPDATE sync.bulk_loads \
                              SET finished_at = clock_timestamp(), finished_xact = pg_current_xact_id() \
                            WHERE id = $1 AND finished_at IS NULL) \
         SELECT EXISTS (SELECT 1 FROM sync.bulk_loads WHERE id = $1)",
    )
    .bind(load.0)
    .fetch_one(&mut *tx)
    .await?;
    if !known {
        return Err(Error::Misuse(format!("load {} was never begun", load.0)));
    }
    tx.commit().await?;
    Ok(())
}

/// What [`loads`] answers: every bulk load not settled yet.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Loads {
    /// The contract this answer serializes as: `CONTRACT`.
    pub contract: u32,
    /// The server's time when the answer was read.
    pub now: DateTime<Utc>,
    /// Each load open, or finished and not settled by the relay yet, the
    /// oldest first.
    pub loads: Vec<BulkLoad>,
}

/// One bulk load not settled yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct BulkLoad {
    /// Its number, as the load's `id` answers it.
    pub id: i64,
    /// The partition it writes.
    pub partition: Uuid,
    /// What the host said it is.
    pub why: String,
    /// The mark it began at.
    pub mark: i64,
    /// When it began.
    pub began_at: DateTime<Utc>,
    /// When it was finished: the relay's next pass settles it. `None`: open,
    /// for as long as the host leaves it so.
    #[cfg_attr(feature = "utoipa", schema(required))]
    pub finished_at: Option<DateTime<Utc>>,
    /// The replicas the host said have what it writes.
    pub held_by: Vec<Uuid>,
}

/// Every bulk load not settled yet — of `partition`, or of any — the oldest
/// first: an open one waits for its host to finish it, and the engine never
/// closes one by itself.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn loads(conn: &mut Conn, partition: Option<Uuid>) -> Result<Loads, Error> {
    let mut tx = crate::status::snapshot(conn).await?;
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut *tx)
        .await?;
    #[allow(clippy::type_complexity)]
    let rows: Vec<(
        i64,
        Uuid,
        String,
        i64,
        DateTime<Utc>,
        Option<DateTime<Utc>>,
        Vec<Uuid>,
    )> = sqlx::query_as(
        "SELECT b.id, b.partition_id, b.why, b.mark, b.began_at, b.finished_at, \
                coalesce(array_agg(h.replica_id ORDER BY h.replica_id) \
                           FILTER (WHERE h.replica_id IS NOT NULL), '{}') \
           FROM sync.bulk_loads b LEFT JOIN sync.bulk_holders h ON h.load_id = b.id \
          WHERE b.settled_at IS NULL AND ($1::uuid IS NULL OR b.partition_id = $1) \
          GROUP BY b.id ORDER BY b.id",
    )
    .bind(partition)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Loads {
        contract: CONTRACT,
        now,
        loads: rows
            .into_iter()
            .map(
                |(id, partition, why, mark, began_at, finished_at, held_by)| BulkLoad {
                    id,
                    partition,
                    why,
                    mark,
                    began_at,
                    finished_at,
                    held_by,
                },
            )
            .collect(),
    })
}

/// Settles every load finished and not settled yet, in the relay's pass —
/// its snapshot sees what each load wrote, as each finished only after every
/// transaction that wrote in it unnoted ended: every replica of its
/// partition sent to is provisioned again — one the load is held by too,
/// from scratch, until a provisioning by adoption from the load's mark takes
/// its place; one held or suspended is left as it is, and provisioned when
/// it is sent to. A replica of another partition sent to is sent only the
/// difference, of the tables the load wrote ([`Engine::reach`]): what its
/// rule gives it of a table that may give it a row of the load's is
/// compared with what it holds (`reruled`, for it alone), and the rows of
/// the load's partition it holds are encoded again and sent where they
/// differ from what it was sent (`refresh`, for it alone, `rows_of` the
/// partition) — the rules first, as for a deploy: each a note of its own,
/// planned beside the live ones, a refresh a batch at a time, resumable.
pub(crate) async fn settle(conn: &mut Conn, engine: &Engine) -> Result<(), Error> {
    let settled: Vec<(i64, Uuid)> = sqlx::query_as(
        "UPDATE sync.bulk_loads SET settled_at = now(), \
                settled_by = (SELECT nextval('sync.notes_id_seq')) \
          WHERE settled_at IS NULL AND finished_at IS NOT NULL RETURNING id, partition_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (load, partition) in settled {
        sqlx::query(&resync_sql(
            "SELECT r.replica_id, r.partition_id FROM sync.replicas r \
              WHERE r.live AND r.lifecycle = 'active' AND r.partition_id = $1",
        ))
        .bind(partition)
        .execute(&mut *conn)
        .await?;
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT relation FROM sync.bulk_tables WHERE load_id = $1 ORDER BY relation",
        )
        .bind(load)
        .fetch_all(&mut *conn)
        .await?;
        let reach = engine.reach(conn, partition, &tables).await?;
        for (kind, which) in [("reruled", true), ("refresh", false)] {
            let notes: Vec<_> = reach
                .iter()
                .filter(|r| if which { r.rerule } else { r.refresh })
                .collect();
            sqlx::query(
                "INSERT INTO sync.notes (kind, relation, audience, partition_id, replica_id, rows_of) \
                 SELECT $1, u.t, u.a, CASE WHEN $1 = 'reruled' THEN u.p END, u.r, \
                        CASE WHEN $1 = 'refresh' THEN $6::uuid END \
                   FROM unnest($2::text[], $3::text[], $4::uuid[], $5::uuid[]) AS u(t, a, r, p)",
            )
            .bind(kind)
            .bind(notes.iter().map(|r| r.table).collect::<Vec<_>>())
            .bind(notes.iter().map(|r| r.audience).collect::<Vec<_>>())
            .bind(notes.iter().map(|r| r.replica).collect::<Vec<_>>())
            .bind(notes.iter().map(|r| r.partition).collect::<Vec<_>>())
            .bind(partition)
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

/// Marks done, without planning them, the oldest `window` changes pending
/// of rows of `tables` — tables whose rows go to no replica but those of
/// their own partition, or one a row that goes points at
/// ([`Engine::partition_bound`]) — of a partition no replica is sent to in
/// (none provisioning or running, in any audience), that no replica holds,
/// has to take back, or has set aside: planning them would send nothing. A
/// replica of the partition that comes later is provisioned, or held at a
/// mark that keeps them (done is not pruned while one retains them). Never
/// a provisioning, nor a change of no partition. Answers how many. In the
/// relay's pass, before its batch is read.
pub(crate) async fn unplanned(conn: &mut Conn, window: i64, tables: &[&str]) -> Result<u64, Error> {
    // Stamped done by this pass (`done_by`): a replica of the partition
    // suspended before it retains what was not planned by then.
    let done = sqlx::query(&format!(
        "UPDATE sync.notes n SET {} \
          WHERE n.id IN (SELECT id FROM sync.notes WHERE done_at IS NULL AND parked_at IS NULL \
                            AND noted_at <= now() ORDER BY id LIMIT $1) \
            AND n.kind = 'row' AND n.partition_id IS NOT NULL \
            AND n.relation = ANY($2) AND n.row_key IS NOT NULL \
            AND NOT EXISTS (SELECT 1 FROM sync.replicas r WHERE r.partition_id = n.partition_id \
                               AND r.live AND r.lifecycle = 'active') \
            AND NOT EXISTS (SELECT 1 FROM sync.held h \
                             WHERE h.relation = n.relation AND h.row_key = n.row_key) \
            AND NOT EXISTS (SELECT 1 FROM sync.gone g \
                             WHERE g.relation = n.relation AND g.row_key = n.row_key) \
            AND NOT EXISTS (SELECT 1 FROM sync.quarantine q \
                             WHERE q.relation = n.relation AND q.row_key = n.row_key)",
        crate::lifecycle::DONE
    ))
    .bind(window)
    .bind(tables)
    .execute(&mut *conn)
    .await?;
    Ok(done.rows_affected())
}

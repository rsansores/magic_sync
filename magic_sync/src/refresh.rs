//! A table's rows encoded again after a deploy, and sent only where they
//! would arrive different: the `refresh` and `rebase` notes.
//!
//! A deploy that changes how a table's rows turn into bytes — a column
//! added or dropped, a codec or its version — notes a refresh of the table
//! for its audience, or a rebase when all it did was drop columns. The relay
//! takes one note of each audience a batch at a time ([`step`]), in the
//! transaction of its pass, beside the notes it plans: the next
//! `Settings::refresh_batch` keys of the table its replicas hold, past where
//! the note is, each encoded once as this build encodes it, and its
//! fingerprint compared with the one each replica holding it was sent
//! (`sync.held.sent_hash`, [`crate::baseline`]). A refresh sends a row
//! whose fingerprint differs — an ordinary row of the pass's messages, with
//! the rows the pass plans: the replica holds it already, and its parents
//! with it — and records it held as any send does, fingerprint and all; a
//! rebase sends nothing and takes the fingerprint instead: the replica keeps
//! the columns dropped until its own migration drops them, which changes
//! nothing it holds of what the server sends. A row whose fingerprint is
//! the same is neither sent nor touched, and nothing is swept: a refresh
//! sends what would arrive different, and only that. To a replica that maps
//! the table at another version than the one declared it sends nothing: it
//! marks what would arrive different (`sync.held.lagged`), which goes once
//! the replica says it is of the version declared
//! ([`crate::plan::Engine::caught_up`]).
//!
//! Where the note is moves on in the same transaction as the messages are
//! written, so a pass that does not commit is taken again whole, and one
//! that does is never taken again: a relay stopped between two batches goes
//! on where it was, with no row missed or sent twice. A row a change is
//! still to send — or a replica to be provisioned again, or a row its
//! replica refused — is left to that: the send that carries it takes its
//! fingerprint. A row that cannot be encoded now cannot go, and is planned
//! around as any such row is: taken back from whoever holds it, and set
//! aside until a fix lets it through.

use crate::plan::Planner;
use crate::wire::Codec;
use crate::{Conn, Error};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// Keys of a table a refresh goes past per pass, by default
/// (`Settings::refresh_batch`): what a live change waits for behind it, at
/// most — confirmed by measurement (the book's "Changing the schema without
/// resending").
pub(crate) const BATCH: i64 = 5_000;

/// A refresh or a rebase pending, as the relay takes it.
#[derive(Clone, Debug)]
pub(crate) struct Pending {
    pub(crate) id: i64,
    /// Nothing sent: the fingerprints taken again.
    pub(crate) rebase: bool,
    pub(crate) table: String,
    /// The last key gone past.
    pub(crate) after: Option<String>,
    pub(crate) partition: Option<Uuid>,
    pub(crate) replica: Option<Uuid>,
    /// Only the rows of the table in this partition: what a bulk load
    /// wrote unnoted, for a replica of another ([`crate::bulk`]). A row
    /// whose fingerprint was never taken is sent.
    pub(crate) rows_of: Option<Uuid>,
}

/// Whether a send of the held row aliased `h` to its replica is still to
/// go: a change of it not done yet, parked ones included, which goes to
/// every replica holding it; or the row set aside for its replica, which
/// a retry carries there — and only there.
const PLANNED: &str = "(EXISTS (SELECT 1 FROM sync.notes n \
                          WHERE n.kind = 'row' AND n.relation = h.relation \
                            AND n.row_key = h.row_key AND n.done_at IS NULL) \
                        OR EXISTS (SELECT 1 FROM sync.quarantine q \
                          WHERE q.replica_id = h.replica_id AND q.relation = h.relation \
                            AND q.row_key = h.row_key))";

/// A refresh or a rebase as the notes keep it: its id, kind, table, the
/// last key gone past, its partition, its replica and the partition of the
/// rows it is of.
type Noted = (
    i64,
    String,
    String,
    Option<String>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
);

/// The oldest refresh or rebase of `audience` pending, unless a rule of it
/// to compare again was noted before it and is not done — but for those of
/// `planned`, the notes the pass plans with it: the rows a rule now gives a
/// replica go before their refresh does.
pub(crate) async fn next(
    conn: &mut Conn,
    audience: &str,
    planned: &[i64],
) -> Result<Option<Pending>, Error> {
    let row: Option<Noted> = sqlx::query_as(
        "SELECT n.id, n.kind, n.relation, n.row_key, n.partition_id, n.replica_id, n.rows_of \
               FROM sync.notes n \
              WHERE n.audience = $1 AND n.kind IN ('refresh', 'rebase') AND n.done_at IS NULL \
                AND n.parked_at IS NULL AND n.relation IS NOT NULL AND n.noted_at <= now() \
                AND NOT EXISTS (SELECT 1 FROM sync.notes r \
                                 WHERE r.audience = $1 AND r.kind = 'reruled' \
                                   AND r.done_at IS NULL AND r.id < n.id \
                                   AND r.id <> ALL($2)) \
              ORDER BY n.id LIMIT 1",
    )
    .bind(audience)
    .bind(planned)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(
        |(id, kind, table, after, partition, replica, rows_of)| Pending {
            id,
            rebase: kind == "rebase",
            table,
            after,
            partition,
            replica,
            rows_of,
        },
    ))
}

/// A row a replica holds, as a batch compares it: its replica, its key,
/// the fingerprint of what was sent (none taken: `None`), whether it was
/// sent while the replica read the table otherwise, and whether the replica
/// maps the table at the version declared.
type Held = (Uuid, String, Option<i64>, Option<bool>, bool);

/// What one batch of a refresh or a rebase did.
#[derive(Debug, Default)]
pub(crate) struct Stepped {
    /// Keys of the table it went past.
    pub(crate) keys: usize,
    /// Rows, per replica, it sends: as a refresh, those whose fingerprint
    /// differs.
    pub(crate) sent: usize,
    /// Fingerprints it took again, as a rebase.
    pub(crate) rebased: u64,
    /// Rows that cannot be encoded now, per replica holding them, with why:
    /// the pass plans around them.
    pub(crate) blocked: BTreeMap<(Uuid, usize, String), String>,
    /// The note is done: it went past the table's last key.
    pub(crate) done: bool,
}

/// One batch of `note`, of the audience `planner` plans and `codecs`
/// write, in the pass's transaction — `REPEATABLE READ`, after the plan of
/// the pass's notes: the next `batch` keys held past where it is, encoded
/// again and compared. A refresh puts what it sends in the plan's
/// `sync_refreshed`, which the pass's messages carry; a rebase writes the
/// fingerprints. The note moves on, or is done, in the same transaction.
pub(crate) async fn step<P: Sync + 'static>(
    conn: &mut Conn,
    planner: &Planner,
    codecs: &[Codec<P>],
    note: &Pending,
    batch: i64,
    largest_row: usize,
) -> Result<Stepped, Error> {
    let mut stepped = Stepped::default();
    let Some(i) = planner.index(&note.table) else {
        // Its table no longer the audience's: nothing to do (and the relay
        // marks such notes done as it looks at the replicas).
        sqlx::query(&format!(
            "UPDATE sync.notes SET {} WHERE id = $1",
            crate::lifecycle::DONE
        ))
        .bind(note.id)
        .execute(&mut *conn)
        .await?;
        stepped.done = true;
        return Ok(stepped);
    };
    // The replicas of the audience the note is of: live, of its partition
    // or the one it names.
    let replicas = "JOIN sync.replicas r ON r.replica_id = h.replica_id AND r.live \
                      AND r.audience = $2 \
                      AND ($3::uuid IS NULL OR r.partition_id = $3) \
                      AND ($4::uuid IS NULL OR r.replica_id = $4)";
    // Of the rows of one partition, for a bulk load's: a table that has
    // lost the column since is taken whole.
    let rows_of = note
        .rows_of
        .and_then(|_| planner.in_partition(i, "h.row_key", "$7"))
        .unwrap_or_else(|| "true".to_owned());
    let keys: Vec<String> = sqlx::query_scalar(&format!(
        "SELECT DISTINCT h.row_key FROM sync.held h {replicas} \
          WHERE h.relation = $1 AND ($5::text IS NULL OR h.row_key > $5) \
            AND ($7::uuid IS NULL OR {rows_of}) \
          ORDER BY h.row_key LIMIT $6"
    ))
    .bind(&note.table)
    .bind(planner.name)
    .bind(note.partition)
    .bind(note.replica)
    .bind(note.after.as_deref())
    .bind(batch)
    .bind(note.rows_of)
    .fetch_all(&mut *conn)
    .await?;
    stepped.keys = keys.len();
    stepped.done = i64::try_from(keys.len()).unwrap_or(i64::MAX) < batch;
    // Of those, what each replica was sent, but where the row is left to
    // something else: a change of it still to go — which sends it, and
    // takes its fingerprint — its replica to be provisioned again, a row
    // the replica refused, or none fingerprinted. A row changed since its
    // version was sent and planned again no way is compared as any: what
    // it is sent now is the row as it is. For a bulk load's, a row none
    // fingerprinted is compared too, and sent: what it holds is not known.
    let stale = crate::plan::stale(crate::baseline::NEWEST);
    // Each with whether its replica maps the table at the version declared
    // — none said is the empty version. One of another would read the rows
    // otherwise: what would arrive different is not sent it but marked
    // lagged, and sent once it says it is of the version declared.
    let held: Vec<Held> = sqlx::query_as(&format!(
        "SELECT h.replica_id, h.row_key, h.sent_hash, coalesce(h.lagged, a.misread), \
                coalesce(a.version, '') = $6 \
           FROM sync.held h {replicas} \
           LEFT JOIN sync.accepted a ON a.replica_id = h.replica_id AND a.relation = h.relation \
          WHERE h.relation = $1 AND h.row_key = ANY($5) \
            AND (h.sent_hash IS NOT NULL OR $7::uuid IS NOT NULL) \
            AND NOT {refused} AND NOT ({stale} AND {PLANNED}) \
            AND NOT {provisioning}",
        refused = crate::plan::REFUSED,
        provisioning = crate::baseline::PROVISIONING,
    ))
    .bind(&note.table)
    .bind(planner.name)
    .bind(note.partition)
    .bind(note.replica)
    .bind(&keys)
    .bind(planner.plans[i].version)
    .bind(note.rows_of)
    .fetch_all(&mut *conn)
    .await?;
    let wanted: Vec<String> = held
        .iter()
        .map(|(_, key, _, _, _)| key.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let encoded = if wanted.is_empty() {
        crate::plan::Encoded::default()
    } else {
        planner
            .encode(conn, codecs, i, &wanted, largest_row)
            .await?
    };
    let json = planner.plans[i].encoding == "json";
    let hashes: BTreeMap<&str, i64> = encoded
        .rows
        .iter()
        .map(|(key, bytes)| (key.as_str(), crate::baseline::sent_hash(json, bytes)))
        .collect();
    let mut differ = (Vec::new(), Vec::new(), Vec::new());
    let mut lagging = (Vec::new(), Vec::new());
    for (replica, key, sent, lagged, current) in &held {
        let lagged = *lagged == Some(true);
        if let Some(now) = hashes.get(key.as_str()) {
            let now_sent = Some(*now) == *sent;
            if note.rebase {
                // Only columns dropped: the replica holds what it was sent
                // and more, whatever its version.
                if !now_sent {
                    differ.0.push(*replica);
                    differ.1.push(key.as_str());
                    differ.2.push(*now);
                }
            } else if !current {
                // Of another version: sent once it is of this one.
                if !now_sent && !lagged {
                    lagging.0.push(*replica);
                    lagging.1.push(key.as_str());
                }
            } else if !now_sent || lagged {
                // Or sent while the replica read the table otherwise: what
                // it made of it is not what was sent.
                differ.0.push(*replica);
                differ.1.push(key.as_str());
                differ.2.push(*now);
            }
        } else if encoded.absent.contains(key) {
            // Gone from the server: what goes of it is a delete, which its
            // own change sends.
        } else if let Some(why) = encoded.failed.get(key) {
            if *current {
                stepped
                    .blocked
                    .insert((*replica, i, key.clone()), why.clone());
            } else if !lagged {
                // Looked at again once the replica is of the version
                // declared: planned around then, as for any.
                lagging.0.push(*replica);
                lagging.1.push(key.as_str());
            }
        }
    }
    if !lagging.0.is_empty() {
        sqlx::query(
            "UPDATE sync.held h SET lagged = true \
               FROM unnest($1::uuid[], $2::text[]) AS u(r, k) \
              WHERE h.replica_id = u.r AND h.relation = $3 AND h.row_key = u.k",
        )
        .bind(&lagging.0)
        .bind(&lagging.1)
        .bind(&note.table)
        .execute(&mut *conn)
        .await?;
    }
    if note.rebase {
        stepped.rebased = sqlx::query(
            "UPDATE sync.held h SET sent_hash = u.h \
               FROM unnest($1::uuid[], $2::text[], $3::int8[]) AS u(r, k, h) \
              WHERE h.replica_id = u.r AND h.relation = $4 AND h.row_key = u.k",
        )
        .bind(&differ.0)
        .bind(&differ.1)
        .bind(&differ.2)
        .bind(&note.table)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    } else {
        stepped.sent = differ.0.len();
        planner.refreshed(conn, i, &differ.0, &differ.1).await?;
    }
    // Where it is, in the same transaction as what it sends: noted anew, as
    // a refresh that moves on is no older than its last batch.
    // Done by this pass (`done_by`): a replica suspended before it retains
    // the note, one suspended after it does not.
    sqlx::query(
        "UPDATE sync.notes SET row_key = coalesce($2, row_key), noted_at = now(), \
           done_at = CASE WHEN $3 THEN now() END, \
           done_by = CASE WHEN $3 THEN (SELECT nextval('sync.notes_id_seq')) END WHERE id = $1",
    )
    .bind(note.id)
    .bind(keys.last())
    .bind(stepped.done)
    .execute(&mut *conn)
    .await?;
    Ok(stepped)
}

/// Whether the engine may refresh or rebase rows on the strength of their
/// fingerprints: once every row its replicas hold has one, but those that
/// never will ([`crate::status::Baseline::done`]). Before that, a row with
/// none would be taken for one the replica holds otherwise.
pub(crate) async fn fingerprinted(conn: &mut Conn) -> Result<bool, Error> {
    Ok(crate::baseline::read(conn).await?.done)
}

#[cfg(test)]
#[path = "refresh_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "refresh_bench.rs"]
mod bench;

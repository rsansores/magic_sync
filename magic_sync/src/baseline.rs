//! What each replica was sent of each row, fingerprinted: `sync.held`'s
//! `sent_hash`, and the job that takes the fingerprints of the rows sent
//! before there were any.
//!
//! A row's fingerprint is a 64-bit hash of its **canonical form**, as the
//! relay wrote it for that replica: what a later build compares with the row
//! as it would send it now, to send only what would arrive different. The
//! canonical form is not always the bytes on the wire, so that a change of
//! encoding that changes no value — a column added, empty everywhere — changes
//! no fingerprint:
//!
//! - a table that travels as JSON ([`Codec::json`]): the object the wire
//!   carries, its members whose value is `null` left out and the rest in
//!   the order of their names, byte by byte, each written `"name":value` —
//!   the name as JSON writes a string, the value exactly as the wire wrote it
//!   — between `{` and `}`, separated by `,`, with no whitespace. The wire
//!   itself still carries the nulls;
//! - any other table — a protobuf message of the host's ([`Codec::new`]),
//!   which leaves out a field at its default and writes the rest in the
//!   order of their tags already — the bytes on the wire as they are.
//!
//! The hash is FNV-1a, 64 bits (offset basis `0xcbf29ce484222325`, prime
//! `0x100000001b3`) over the canonical form — the hash the digests and the
//! engine's other fingerprints use, the same on every platform and every
//! build — stored as the `BIGINT` with the same 64 bits.
//!
//! Every message the relay records sets the fingerprint of each row it
//! carries ([`sent_hash`]). The rows recorded before a build that did — a
//! database brought to schema 6 — have none, and the job here
//! ([`step`]) takes theirs: a batch at a time, in short transactions of
//! their own beside the passes, it encodes each such row again with the
//! codec this build declares — the one the replicas were sent with, since a
//! build that declares otherwise provisions them again on its first pass —
//! and records its fingerprint. It sends nothing, and changes nothing a
//! replica holds. It assumes what the digests do: that a replica holds the
//! version the server records it holding. So it leaves a row whose change
//! is still to go — the version held is not the row's any more — to the
//! send that carries it, which fingerprints it; and a row the replica
//! refused — it holds what the server does not know, and the engine sends
//! it again whatever it was sent — without one, and not missed. Both are
//! asked again as a fingerprint is written, so a row that changes while a
//! step reads it is left to the pass that plans the change too.
//!
//! [`Codec::json`]: crate::wire::Codec::json
//! [`Codec::new`]: crate::wire::Codec::new

use crate::plan::Engine;
use crate::wire::Codec;
use crate::{Conn, Error};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;

/// Held rows a step of the job fingerprints at most, in one transaction.
pub(crate) const BATCH: i64 = 5_000;

/// The fingerprint of `bytes`, a row as the wire carries it, of a table
/// that travels as JSON (`json`) or otherwise: FNV-1a over its canonical form
/// (see the module), as the `BIGINT` of the same bits.
pub(crate) fn sent_hash(json: bool, bytes: &[u8]) -> i64 {
    let hash = match json.then(|| canonical_json(bytes)).flatten() {
        Some(canonical) => fnv1a(&canonical),
        // Not an object: not what the JSON codec writes, so as it is.
        None => fnv1a(bytes),
    };
    i64::from_ne_bytes(hash.to_ne_bytes())
}

/// FNV-1a, 64 bits, over `bytes`.
fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// The canonical form of a row the JSON codec wrote: its members that are
/// not `null`, by name, each value as written. `None` for what is not a
/// JSON object.
fn canonical_json(bytes: &[u8]) -> Option<Vec<u8>> {
    let members: BTreeMap<String, &serde_json::value::RawValue> =
        serde_json::from_slice(bytes).ok()?;
    let mut out = Vec::with_capacity(bytes.len());
    out.push(b'{');
    for (name, value) in members.iter().filter(|(_, v)| v.get() != "null") {
        if out.len() > 1 {
            out.push(b',');
        }
        serde_json::to_writer(&mut out, name).ok()?;
        out.push(b':');
        out.extend_from_slice(value.get().as_bytes());
    }
    out.push(b'}');
    Some(out)
}

/// Where the sweep is, as `sync.baseline` keeps it: the last row it went
/// past, when it began and when it ended.
type Where = (
    Option<String>,
    Option<String>,
    Option<Uuid>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
);

/// What `sync.baseline` counts, and the time it is read at: `total`,
/// `hashed`, `passed`, `skipped`, `missing`, `began_at`, `ended_at`, `now()`.
type Kept = (
    i64,
    i64,
    i64,
    i64,
    Option<i64>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    DateTime<Utc>,
);

/// A held row without a fingerprint, as a step reads it: its relation,
/// key and replica, the replica's audience, whether it refused the row and
/// whether a change of the row is still to go.
type Held = (String, String, Uuid, Option<String>, bool, bool);

/// The newest change noted of the held row aliased `h`, done or not, as
/// the relay and the planner look it up: the version the replica holds is
/// older than the row when it is past `h.noted` — a change still to go, or
/// one planned that left the replica its version.
const NEWEST: &str = "(SELECT max(n.id) FROM sync.notes n \
                       WHERE n.kind = 'row' AND n.relation = h.relation \
                         AND n.row_key = h.row_key)";

/// What one step of the job did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stepped {
    /// Held rows without a fingerprint it went past.
    pub(crate) passed: usize,
    /// Of those, the ones it fingerprinted: the rest were refused, wait for
    /// the send of a change still to go, or could not be encoded again —
    /// gone from the server since, keyed as its table no longer is, or of a
    /// replica no audience of this build has — and wait for the next sweep.
    pub(crate) hashed: u64,
    /// It reached the end of the held rows: the sweep is over.
    pub(crate) ended: bool,
}

/// One step of the job, in the caller's transaction (`READ COMMITTED`, short):
/// the next `batch` held rows without a fingerprint past where the sweep is,
/// encoded again with `codecs` — each audience's, in the engine's order —
/// and fingerprinted. A row a send fingerprinted meanwhile keeps the send's:
/// only a fingerprint still missing is written. Where the sweep is moves on
/// in the same transaction, so a step that does not commit is taken again
/// whole, and one that does is never taken again. Nothing to do once the
/// sweep is over, until [`again`].
pub(crate) async fn step<P: Sync + 'static>(
    conn: &mut Conn,
    engine: &Engine,
    codecs: &[&[Codec<P>]],
    batch: i64,
) -> Result<Stepped, Error> {
    let (relation, row_key, replica, began, ended): Where = sqlx::query_as(
        "SELECT relation, row_key, replica_id, began_at, ended_at FROM sync.baseline FOR UPDATE",
    )
    .fetch_one(&mut *conn)
    .await?;
    if ended.is_some() {
        return Ok(Stepped::default());
    }
    if began.is_none() {
        sqlx::query("UPDATE sync.baseline SET began_at = now(), passed = 0, skipped = 0")
            .execute(&mut *conn)
            .await?;
    }
    // Past where the sweep is, in the order of the index of the rows
    // without a fingerprint (`held_unhashed`): each with whether its
    // replica refused it — what it holds the server does not know — and
    // whether a change of it is still to go — the version it holds is not
    // the row's any more.
    let select = format!(
        "SELECT h.relation, h.row_key, h.replica_id, r.audience, {} AS refused, {} AS stale \
           FROM sync.held h LEFT JOIN sync.replicas r ON r.replica_id = h.replica_id \
          WHERE h.sent_hash IS NULL {} \
          ORDER BY h.relation, h.row_key, h.replica_id LIMIT $1",
        crate::plan::REFUSED,
        crate::plan::stale(NEWEST),
        if relation.is_some() {
            "AND (h.relation, h.row_key, h.replica_id) > ($2, $3, $4)"
        } else {
            ""
        }
    );
    let rows: Vec<Held> = {
        let query = sqlx::query_as(&select).bind(batch);
        let query = match (&relation, &row_key, replica) {
            (Some(relation), Some(row_key), Some(replica)) => {
                query.bind(relation).bind(row_key).bind(replica)
            }
            _ => query,
        };
        query.fetch_all(&mut *conn).await?
    };
    // Each row's audience and table, as this build plans them: none for a
    // replica of no audience it declares, or a table that audience no
    // longer holds — those wait, as rows that do not encode do. None for a
    // row refused, which is left without one and not missed: the engine
    // sends it again, whatever it was sent; nor for a row whose change is
    // still to go, which waits for the send that carries it.
    let placed: Vec<Option<(usize, usize)>> = rows
        .iter()
        .map(|(relation, _, _, audience, refused, stale)| {
            if *refused || *stale {
                return None;
            }
            let a = engine
                .audiences
                .iter()
                .position(|p| Some(p.name) == audience.as_deref())?;
            Some((a, engine.audiences[a].index(relation)?))
        })
        .collect();
    // Each row encoded once per audience that holds it, however many of its
    // replicas do.
    let mut wanted: BTreeMap<(usize, usize), BTreeSet<String>> = BTreeMap::new();
    for ((_, key, ..), at) in rows.iter().zip(&placed) {
        if let Some(at) = at {
            wanted.entry(*at).or_default().insert(key.clone());
        }
    }
    let mut hashes: HashMap<(usize, usize, String), i64> = HashMap::new();
    for ((a, i), keys) in wanted {
        let (Some(planner), Some(codecs)) = (engine.audiences.get(a), codecs.get(a)) else {
            continue;
        };
        // A key that no longer parses as the table's key — its type changed
        // since it was sent — cannot be encoded again: it waits, as a row
        // that does not encode does, and holds back no other.
        let keys: Vec<String> = keys
            .into_iter()
            .filter(|k| crate::plan::parse_key(&planner.plans[i].key, k).is_ok())
            .collect();
        if keys.is_empty() {
            continue;
        }
        // A table that does not load — its query failing, its codec
        // missing — holds back no other either: its rows wait, the
        // transaction kept by the savepoint around it.
        let mut saved = sqlx::Connection::begin(&mut *conn).await?;
        let encoded = match planner
            .encode(&mut saved, codecs, i, &keys, usize::MAX)
            .await
        {
            Ok(encoded) => {
                saved.commit().await?;
                encoded
            }
            Err(e) => {
                saved.rollback().await?;
                tracing::warn!(
                    table = planner.plans[i].table,
                    "sync: rows sent could not be encoded again to fingerprint them, and wait: {e}"
                );
                continue;
            }
        };
        let json = planner.plans[i].encoding == "json";
        for (key, bytes) in encoded.rows {
            hashes.insert((a, i, key), sent_hash(json, &bytes));
        }
    }
    let mut update = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for ((relation, key, replica, ..), at) in rows.iter().zip(&placed) {
        let Some(hash) = at.and_then(|(a, i)| hashes.get(&(a, i, key.clone()))) else {
            continue;
        };
        update.0.push(*replica);
        update.1.push(relation.as_str());
        update.2.push(key.as_str());
        update.3.push(*hash);
    }
    // Asked again as it is written: a change committed since the rows were
    // read — whose row may be what was encoded — or a refusal, leaves it.
    let hashed = sqlx::query(&format!(
        "UPDATE sync.held h SET sent_hash = u.h \
           FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[]) AS u(r, t, k, h) \
          WHERE h.replica_id = u.r AND h.relation = u.t AND h.row_key = u.k \
            AND h.sent_hash IS NULL AND NOT {} AND NOT {}",
        crate::plan::REFUSED,
        crate::plan::stale(NEWEST),
    ))
    .bind(&update.0)
    .bind(&update.1)
    .bind(&update.2)
    .bind(&update.3)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    let passed = rows.len();
    let refused = rows.iter().filter(|r| r.4).count();
    let ended = i64::try_from(passed).unwrap_or(i64::MAX) < batch;
    // Where the sweep is: the last row it went past, or where it was.
    let last = rows.last();
    sqlx::query(&format!(
        "UPDATE sync.baseline SET relation = $1, row_key = $2, replica_id = $3, \
           hashed = hashed + $4, passed = passed + $5, skipped = skipped + $6, \
           ended_at = CASE WHEN $7 THEN now() END, \
           missing = CASE WHEN $7 THEN (SELECT count(*) FROM sync.held h \
                                         WHERE h.sent_hash IS NULL AND NOT {}) END",
        crate::plan::REFUSED
    ))
    .bind(last.map(|r| r.0.as_str()).or(relation.as_deref()))
    .bind(last.map(|r| r.1.as_str()).or(row_key.as_deref()))
    .bind(last.map(|r| r.2).or(replica))
    .bind(i64::try_from(hashed).unwrap_or(i64::MAX))
    // A refused row is not counted gone past, as it is not counted missing:
    // what is left of a sweep is what it began with less what it counted.
    .bind(i64::try_from(passed - refused).unwrap_or(i64::MAX))
    .bind(i64::try_from(passed - refused - update.0.len()).unwrap_or(i64::MAX))
    .bind(ended)
    .execute(&mut *conn)
    .await?;
    Ok(Stepped {
        passed,
        hashed,
        ended,
    })
}

/// Begins another sweep when the last one ended with rows it could not
/// fingerprint: a deploy may have fixed what kept them from encoding. What
/// the relay does when it starts and on its retry timer. Answers whether it
/// did.
pub(crate) async fn again(conn: &mut Conn) -> Result<bool, Error> {
    Ok(sqlx::query(
        "UPDATE sync.baseline SET relation = NULL, row_key = NULL, replica_id = NULL, \
           total = missing, passed = 0, skipped = 0, missing = NULL, began_at = NULL, \
           ended_at = NULL \
         WHERE ended_at IS NOT NULL AND missing > 0",
    )
    .execute(&mut *conn)
    .await?
    .rows_affected()
        > 0)
}

/// Where the job stands, as `sync.baseline` keeps it — engine-wide.
pub(crate) async fn read(conn: &mut Conn) -> Result<crate::status::Baseline, Error> {
    let (total, hashed, passed, skipped, missing, began_at, ended_at, now): Kept = sqlx::query_as(
        "SELECT total, hashed, passed, skipped, missing, began_at, ended_at, now() \
           FROM sync.baseline",
    )
    .fetch_one(&mut *conn)
    .await?;
    if ended_at.is_some() {
        // What the sweep left, as it is now: a row it waited on the send of
        // has its fingerprint once sent, before any sweep again.
        let mut missing = missing.unwrap_or_default();
        if missing > 0 {
            missing = sqlx::query_scalar(&format!(
                "SELECT count(*) FROM sync.held h WHERE h.sent_hash IS NULL AND NOT {}",
                crate::plan::REFUSED
            ))
            .fetch_one(&mut *conn)
            .await?;
        }
        return Ok(crate::status::Baseline {
            done: missing == 0,
            hashed,
            missing,
            finishes_at: None,
        });
    }
    // A sweep under way, or about to begin: what it has not gone past yet,
    // and what it could not fingerprint of what it has — at most: a send
    // fingerprints a row before the sweep reaches it.
    let left = (total - passed).max(0);
    let finishes_at = began_at.filter(|_| left > 0).and_then(|began| {
        let micros = (now - began).num_microseconds()?;
        if passed == 0 || micros <= 0 {
            return None;
        }
        // Rows per microsecond so far, for what is left.
        #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
        let more = (left as f64 * micros as f64 / passed as f64) as i64;
        Some(now + chrono::TimeDelta::microseconds(more))
    });
    Ok(crate::status::Baseline {
        done: left + skipped == 0,
        hashed,
        missing: left + skipped,
        finishes_at,
    })
}

#[cfg(test)]
#[path = "baseline_tests.rs"]
mod tests;

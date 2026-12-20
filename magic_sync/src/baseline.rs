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
//!   — between `{` and `}`, separated by `,`, with no whitespace: since
//!   0.9.0 what the wire carries too ([`crate::wire`]); before, the wire
//!   carried the nulls, and the fingerprint of what such a build sent is
//!   the same;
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
//! build that writes a table's rows otherwise refuses to start until every
//! fingerprint is taken ([`crate::refresh`]) — and records its fingerprint. It sends nothing, and changes nothing a
//! replica holds. It assumes what the digests do: that a replica holds the
//! version the server records it holding. So it leaves a row the replica
//! refused — it holds what the server does not know, and the engine sends
//! it again whatever it was sent — without one, and not missed; and a row
//! changed since it was sent — the version held is not the row's any more —
//! to the send that carries the change, which fingerprints it, while a plan
//! is still to send it. A row that will never have one is left without, and
//! why recorded beside it (`sync.held.unhashable`), so that the job is done
//! without it ([`crate::status::Unhashable`]): its replica of no audience
//! declared, its key unreadable, the row gone from the server, or changed
//! with no plan to send it again. Each is asked again as it is written, so
//! a row that changes while a step reads it is left to the pass that plans
//! the change.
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
/// `hashed`, `passed`, `skipped`, `missing`, `began_at`, `ended_at`, `now()`,
/// and the rows left without a fingerprint for good, by why.
type Kept = (
    i64,
    i64,
    i64,
    i64,
    Option<i64>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    DateTime<Utc>,
    i64,
    i64,
    i64,
    i64,
);

/// A held row without a fingerprint, as a step reads it: its relation,
/// key and replica, the replica's audience, whether it refused the row,
/// whether the row changed since it was sent, and whether a send of it is
/// still to go.
type Held = (String, String, Uuid, Option<String>, bool, bool, bool);

/// The newest change noted of the held row aliased `h`, done or not, as
/// the relay and the planner look it up: the version the replica holds is
/// older than the row when it is past `h.noted` — a change still to go, or
/// one planned that left the replica its version.
pub(crate) const NEWEST: &str = "(SELECT max(n.id) FROM sync.notes n \
                       WHERE n.kind = 'row' AND n.relation = h.relation \
                         AND n.row_key = h.row_key)";

/// Whether the held row aliased `h` is still to be planned again: a change
/// of it — or a retry of it — not done yet, parked ones included (they are
/// tried again when the relay starts and on its timer); its replica's
/// provisioning not done yet, which sends it or takes it back; or the row
/// set aside for its replica, which the retry carries. Only a plan sends a
/// row, and one of these is what makes a plan ask about a row its replica
/// holds older than it is: the planner sends a row changed since its
/// version to a replica that holds it only as it plans a change of it. A
/// row changed since it was sent and planned again none of these ways is
/// not sent again, until it changes again.
pub(crate) const PLANNED_AGAIN: &str = "(EXISTS (SELECT 1 FROM sync.notes n \
                                WHERE n.kind IN ('row', 'retry') AND n.relation = h.relation \
                                  AND n.row_key = h.row_key AND n.done_at IS NULL) \
                              OR EXISTS (SELECT 1 FROM sync.notes n \
                                WHERE n.kind = 'resync' AND n.replica_id = h.replica_id \
                                  AND n.done_at IS NULL) \
                              OR EXISTS (SELECT 1 FROM sync.quarantine q \
                                WHERE q.replica_id = h.replica_id AND q.relation = h.relation \
                                  AND q.row_key = h.row_key))";

/// Whether the replica of the held row aliased `h` is to be provisioned
/// again: every row its rules send it goes again, with its fingerprint,
/// and what it holds now may not be what this build would send. Its rows
/// wait for it.
pub(crate) const PROVISIONING: &str = "EXISTS (SELECT 1 FROM sync.notes n \
                              WHERE n.kind = 'resync' AND n.replica_id = h.replica_id \
                                AND n.done_at IS NULL)";

/// Why a held row is left without a fingerprint for good: as
/// `sync.held.unhashable` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Never {
    /// Its replica is of no audience this build declares, or that audience
    /// holds no such table: nothing it plans sends it.
    NoAudience,
    /// Its key no longer parses as its table's key.
    UnparsableKey,
    /// The row is gone from the server, and its replica did not refuse its
    /// delete: what goes of it is a delete, if anything.
    Gone,
    /// It changed since it was sent, and no plan is to send it again.
    Stale,
}

impl Never {
    const ALL: [Never; 4] = [
        Never::NoAudience,
        Never::UnparsableKey,
        Never::Gone,
        Never::Stale,
    ];

    fn name(self) -> &'static str {
        match self {
            Never::NoAudience => "no_audience",
            Never::UnparsableKey => "unparsable_key",
            Never::Gone => "gone",
            Never::Stale => "stale",
        }
    }
}

/// What a step does with a held row it went past.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Its replica refused it: neither fingerprinted nor missed.
    Refused,
    /// Not fingerprinted yet: the next sweep tries again, unless a send
    /// fingerprints it first.
    Waits,
    /// Never fingerprinted, and why.
    Never(Never),
    /// Fingerprinted as encoded now, by its audience and table.
    Hashed(usize, usize),
}

/// What one step of the job did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stepped {
    /// Held rows without a fingerprint it went past.
    pub(crate) passed: usize,
    /// Of those, the ones it fingerprinted: of the rest, some it left
    /// without one for good (see [`crate::status::Unhashable`]), and the
    /// others — refused, a send of them still to go, or not encoding — are
    /// not missed or wait for the next sweep.
    pub(crate) hashed: u64,
    /// It reached the end of the held rows: the sweep is over.
    pub(crate) ended: bool,
}

/// One step of the job, in the caller's transaction (`READ COMMITTED`, short):
/// the next `batch` held rows without a fingerprint past where the sweep is,
/// encoded again with `codecs` — each audience's, in the engine's order —
/// and fingerprinted; or, for a row that will never have one, why recorded
/// beside it. A row a send fingerprinted meanwhile keeps the send's:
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
        sqlx::query(
            "UPDATE sync.baseline SET began_at = now(), passed = 0, skipped = 0, \
               no_audience = 0, unparsable_key = 0, gone = 0, stale = 0",
        )
        .execute(&mut *conn)
        .await?;
    }
    // Past where the sweep is, in the order of the index of the rows
    // without a fingerprint (`held_unhashed`): each with whether its
    // replica refused it — what it holds the server does not know —
    // whether it changed since it was sent — the version it holds is not
    // the row's any more — and if so, whether a plan is to send it again;
    // or whether its replica is to be provisioned again, which sends it.
    let stale = crate::plan::stale(NEWEST);
    let select = format!(
        "SELECT h.relation, h.row_key, h.replica_id, r.audience, {} AS refused, \
                {stale} AS stale, {stale} AND {PLANNED_AGAIN} OR {PROVISIONING} AS awaited \
           FROM sync.held h LEFT JOIN sync.replicas r ON r.replica_id = h.replica_id \
          WHERE h.sent_hash IS NULL {} \
          ORDER BY h.relation, h.row_key, h.replica_id LIMIT $1",
        crate::plan::REFUSED,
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
    // Each row's fate as far as it is known before encoding: refused, left
    // to the send still to go, of no audience this build plans it for, its
    // key unreadable — or to encode, by its audience and table.
    let mut fates: Vec<Fate> = rows
        .iter()
        .map(|(relation, key, _, audience, refused, _, awaited)| {
            if *refused {
                return Fate::Refused;
            }
            let Some((a, i)) = engine
                .audiences
                .iter()
                .position(|p| Some(p.name) == audience.as_deref())
                .and_then(|a| Some((a, engine.audiences[a].index(relation)?)))
            else {
                return Fate::Never(Never::NoAudience);
            };
            // A key that parses but is not written as the engine writes
            // its key — a type changed since it was sent, `007` now a
            // number — is another row's on the server: unreadable as well.
            match crate::plan::parse_key(&engine.audiences[a].plans[i].key, key) {
                Ok(parsed) if crate::row::key_text(&parsed) == *key => {}
                _ => return Fate::Never(Never::UnparsableKey),
            }
            if *awaited {
                return Fate::Waits;
            }
            Fate::Hashed(a, i)
        })
        .collect();
    // Each row encoded once per audience that holds it, however many of its
    // replicas do — a row changed since it was sent too, to tell one gone
    // from the server.
    let mut wanted: BTreeMap<(usize, usize), BTreeSet<String>> = BTreeMap::new();
    for ((_, key, ..), fate) in rows.iter().zip(&fates) {
        if let Fate::Hashed(a, i) = fate {
            wanted.entry((*a, *i)).or_default().insert(key.clone());
        }
    }
    let mut hashes: HashMap<(usize, usize, String), i64> = HashMap::new();
    let mut absent: BTreeSet<(usize, usize, String)> = BTreeSet::new();
    for ((a, i), keys) in wanted {
        let (Some(planner), Some(codecs)) = (engine.audiences.get(a), codecs.get(a)) else {
            continue;
        };
        let keys: Vec<String> = keys.into_iter().collect();
        // A table that does not load — its query failing, its codec
        // missing — holds back no other: its rows wait, the transaction
        // kept by the savepoint around it.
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
        absent.extend(encoded.absent.into_iter().map(|key| (a, i, key)));
    }
    let mut update = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut never = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (row, fate) in rows.iter().zip(&mut fates) {
        let (relation, key, replica, _, _, stale, _) = row;
        if let Fate::Hashed(a, i) = *fate {
            let at = (a, i, key.clone());
            // A row changed since it was sent with no plan to send it again
            // never has one, whether it encodes now or not: it is told
            // apart only when it is gone.
            *fate = if absent.contains(&at) {
                Fate::Never(Never::Gone)
            } else if *stale {
                Fate::Never(Never::Stale)
            } else if !hashes.contains_key(&at) {
                Fate::Waits
            } else {
                update.0.push(*replica);
                update.1.push(relation.as_str());
                update.2.push(key.as_str());
                update.3.push(hashes[&at]);
                continue;
            };
        }
        if let Fate::Never(why) = fate {
            never.0.push(*replica);
            never.1.push(relation.as_str());
            never.2.push(key.as_str());
            never.3.push(why.name());
        }
    }
    // Asked again as it is written: a change committed since the rows were
    // read — whose row may be what was encoded — or a refusal, leaves it.
    let hashed = sqlx::query(&format!(
        "UPDATE sync.held h SET sent_hash = u.h \
           FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[]) AS u(r, t, k, h) \
          WHERE h.replica_id = u.r AND h.relation = u.t AND h.row_key = u.k \
            AND h.sent_hash IS NULL AND NOT {} AND NOT {stale} AND NOT {PROVISIONING}",
        crate::plan::REFUSED,
    ))
    .bind(&update.0)
    .bind(&update.1)
    .bind(&update.2)
    .bind(&update.3)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    // Why the rest will never have one, asked again too: a change committed
    // since that a plan is to send — the row back on the server — or a
    // refusal, leaves the row waiting.
    let left: Vec<String> = sqlx::query_scalar(&format!(
        "UPDATE sync.held h SET unhashable = u.w \
           FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[]) AS u(r, t, k, w) \
          WHERE h.replica_id = u.r AND h.relation = u.t AND h.row_key = u.k \
            AND h.sent_hash IS NULL AND NOT {} \
            AND (u.w IN ('no_audience', 'unparsable_key') OR NOT ({stale} AND {PLANNED_AGAIN})) \
          RETURNING h.unhashable",
        crate::plan::REFUSED,
    ))
    .bind(&never.0)
    .bind(&never.1)
    .bind(&never.2)
    .bind(&never.3)
    .fetch_all(&mut *conn)
    .await?;
    let count = |why: Never| {
        i64::try_from(left.iter().filter(|w| w.as_str() == why.name()).count()).unwrap_or(i64::MAX)
    };
    let passed = rows.len();
    let refused = fates.iter().filter(|f| **f == Fate::Refused).count();
    let ended = i64::try_from(passed).unwrap_or(i64::MAX) < batch;
    let counted = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
    let skipped = counted(passed - refused)
        .saturating_sub(i64::try_from(hashed).unwrap_or(i64::MAX))
        .saturating_sub(counted(left.len()));
    // Where the sweep is: the last row it went past, or where it was.
    let last = rows.last();
    sqlx::query(&format!(
        "UPDATE sync.baseline SET relation = $1, row_key = $2, replica_id = $3, \
           hashed = hashed + $4, passed = passed + $5, skipped = skipped + $6, \
           no_audience = no_audience + $8, unparsable_key = unparsable_key + $9, \
           gone = gone + $10, stale = stale + $11, \
           ended_at = CASE WHEN $7 THEN now() END, \
           missing = CASE WHEN $7 THEN (SELECT count(*) FROM sync.held h \
                                         WHERE h.sent_hash IS NULL AND NOT {} \
                                           AND h.unhashable IS NULL) END",
        crate::plan::REFUSED
    ))
    .bind(last.map(|r| r.0.as_str()).or(relation.as_deref()))
    .bind(last.map(|r| r.1.as_str()).or(row_key.as_deref()))
    .bind(last.map(|r| r.2).or(replica))
    .bind(i64::try_from(hashed).unwrap_or(i64::MAX))
    // A refused row is not counted gone past, as it is not counted missing:
    // what is left of a sweep is what it began with less what it counted.
    .bind(counted(passed - refused))
    .bind(skipped)
    .bind(ended)
    .bind(count(Never::NoAudience))
    .bind(count(Never::UnparsableKey))
    .bind(count(Never::Gone))
    .bind(count(Never::Stale))
    .execute(&mut *conn)
    .await?;
    Ok(Stepped {
        passed,
        hashed,
        ended,
    })
}

/// Begins another sweep when the last one ended and rows it could not
/// fingerprint yet are still without one: a deploy may have fixed what kept
/// them from encoding, or the send they waited for may have been planned
/// without them. The rows it left without one for good are looked at again
/// too, as they are gone over. What the relay does when it starts and on
/// its retry timer. Answers whether it did.
pub(crate) async fn again(conn: &mut Conn) -> Result<bool, Error> {
    let begun = sqlx::query(&format!(
        "UPDATE sync.baseline SET relation = NULL, row_key = NULL, replica_id = NULL, \
           total = (SELECT count(*) FROM sync.held h WHERE h.sent_hash IS NULL AND NOT {refused}), \
           passed = 0, skipped = 0, missing = NULL, began_at = NULL, ended_at = NULL, \
           no_audience = 0, unparsable_key = 0, gone = 0, stale = 0 \
         WHERE ended_at IS NOT NULL \
           AND EXISTS (SELECT 1 FROM sync.held h \
                        WHERE h.sent_hash IS NULL AND NOT {refused} AND h.unhashable IS NULL)",
        refused = crate::plan::REFUSED
    ))
    .execute(&mut *conn)
    .await?
    .rows_affected()
        > 0;
    if begun {
        sqlx::query(
            "UPDATE sync.held SET unhashable = NULL \
              WHERE sent_hash IS NULL AND unhashable IS NOT NULL",
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(begun)
}

/// Where the job stands, as `sync.baseline` keeps it — engine-wide.
pub(crate) async fn read(conn: &mut Conn) -> Result<crate::status::Baseline, Error> {
    let (
        total,
        hashed,
        passed,
        skipped,
        missing,
        began_at,
        ended_at,
        now,
        no_audience,
        unparsable_key,
        gone,
        stale,
    ): Kept = sqlx::query_as(
        "SELECT total, hashed, passed, skipped, missing, began_at, ended_at, now(), \
                no_audience, unparsable_key, gone, stale \
           FROM sync.baseline",
    )
    .fetch_one(&mut *conn)
    .await?;
    let mut never = crate::status::Unhashable {
        no_audience,
        unparsable_key,
        gone,
        stale,
    };
    if ended_at.is_some() {
        // What the sweep left, as it is now: a row it waited on the send of
        // has its fingerprint once sent, before any sweep again, and so may
        // one it left without one for good.
        let mut missing = missing.unwrap_or_default();
        if missing + never.total() > 0 {
            let counts: Vec<(Option<String>, i64)> = sqlx::query_as(&format!(
                "SELECT h.unhashable, count(*) FROM sync.held h \
                  WHERE h.sent_hash IS NULL AND NOT {} GROUP BY 1",
                crate::plan::REFUSED
            ))
            .fetch_all(&mut *conn)
            .await?;
            missing = 0;
            never = crate::status::Unhashable::default();
            for (why, count) in counts {
                match why.as_deref() {
                    None => missing += count,
                    Some(why) => match Never::ALL.into_iter().find(|n| n.name() == why) {
                        Some(Never::NoAudience) => never.no_audience += count,
                        Some(Never::UnparsableKey) => never.unparsable_key += count,
                        Some(Never::Gone) => never.gone += count,
                        Some(Never::Stale) => never.stale += count,
                        // Written by a later build: not this one's to judge.
                        None => missing += count,
                    },
                }
            }
        }
        return Ok(crate::status::Baseline {
            done: missing == 0,
            hashed,
            missing,
            never,
            finishes_at: None,
        });
    }
    // A sweep under way, or about to begin: what it has not gone past yet,
    // and what it could not fingerprint yet of what it has — at most: a send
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
        never,
        finishes_at,
    })
}

#[cfg(test)]
#[path = "baseline_tests.rs"]
mod tests;

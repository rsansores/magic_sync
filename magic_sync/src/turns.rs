//! Sending in turns: a server told to ([`Settings::turns`]) sends a few
//! replicas what they are owed at a time, and keeps no more than so many
//! bytes ahead of what each confirms.
//!
//! What a pass plans is written to the outboxes at once, for every replica,
//! and without turns every outbox is emptied into the transport at once too:
//! a table given to a hundred replicas fills whatever holds the messages
//! until they are taken. With them, an outbox larger than what goes without
//! a turn waits for one, first come first served. The turn covers what was
//! written by then, and is over once the replica confirms it. A replica that
//! leaves what it was sent unconfirmed for a while, or that a send fails to,
//! loses its turn to the next and waits for another: one that is away holds
//! up no other. One whose outbox a snapshot replaces while it waits, or in
//! its turn, keeps its place. What was sent it and it has not confirmed
//! counts against its bytes all the same, so it is sent nothing more until it
//! confirms some, or until it is provisioned again: for its silence
//! ([`crate::relay::heal`]), or because its outbox outgrew its bound. A
//! snapshot replaces what was sent before it, which counts no more.
//!
//! [`Settings::turns`]: crate::run::server::Settings::turns

use crate::{Conn, Error};
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;
use uuid::Uuid;

/// How a server sends in turns: [`Settings::turns`].
///
/// [`Settings::turns`]: crate::run::server::Settings::turns
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Turns {
    /// Replicas whose turn it is at once.
    pub replicas: NonZeroU32,
    /// Bytes of messages the transport took for one replica that the replica
    /// has not confirmed, at most: it is sent more as it confirms. No less
    /// than a message (`Settings::limits`), and less than an outbox may hold
    /// (`Settings::outbox_bytes`). The replicas whose turn it is have no more
    /// than this many each on their way, and one that lost its turn no more
    /// than it had: what the transport holds is bounded by it, times the
    /// replicas that do not confirm. One provisioned again — for its
    /// silence, or because its outbox outgrew its bound — is sent as many
    /// anew, whatever the transport still holds for it.
    pub unconfirmed_bytes: NonZeroU64,
    /// Bytes an outbox may hold and be sent without a turn, within
    /// `unconfirmed_bytes` all the same: a change of a few rows does not wait
    /// behind the replicas being sent a large table. 0, the default: whatever
    /// a replica is owed waits for its turn.
    pub small: u64,
    /// How long a replica may leave what it was sent unconfirmed, with
    /// nothing sent to it and nothing confirmed by it, before it loses its
    /// turn to the next that waits: a minute by default. Not zero, and longer
    /// than a replica takes to apply `unconfirmed_bytes`. A relay that starts
    /// gives each turn that long anew.
    pub lapse_after: Duration,
}

impl Turns {
    /// `replicas` at once, each sent no more than `unconfirmed_bytes` ahead
    /// of what it confirms.
    #[must_use]
    pub const fn new(replicas: NonZeroU32, unconfirmed_bytes: NonZeroU64) -> Self {
        Turns {
            replicas,
            unconfirmed_bytes,
            small: 0,
            lapse_after: Duration::from_secs(60),
        }
    }
}

/// Whether a message of `sync.sent` as `s` is one its replica —
/// `sync.replicas` as `r`, chained as `sync.chains` as `c`, in the epoch `e`
/// — may still have to confirm: past what it applied, and not from before
/// its last snapshot.
pub(crate) const AHEAD: &str = "(c.last_sequence IS NOT NULL \
     AND s.sequence >= coalesce(c.snapshot_sequence, 0) \
     AND NOT coalesce(r.applied_epoch = e.epoch AND s.sequence <= r.applied_sequence, false))";

/// A replica to send to now: up to which message, and how many bytes.
#[derive(Debug, sqlx::FromRow)]
pub(crate) struct Due {
    pub(crate) replica_id: Uuid,
    pub(crate) audience: String,
    /// The last message it may be sent.
    pub(crate) through: i64,
    /// Bytes it may be sent, and those it has not confirmed: `None`, as many
    /// as there are.
    pub(crate) room: Option<i64>,
    pub(crate) ahead: i64,
}

/// Every replica owed messages and waiting out no backoff, each sent all of
/// them: a server that does not send in turns, which keeps nothing of them.
pub(crate) async fn everyone(conn: &mut Conn) -> Result<Vec<Due>, Error> {
    sqlx::query("WITH turns AS (DELETE FROM sync.turns) DELETE FROM sync.sent")
        .execute(&mut *conn)
        .await?;
    Ok(sqlx::query_as(
        "SELECT DISTINCT o.replica_id, coalesce(r.audience, '') AS audience, \
                9223372036854775807 AS through, NULL::int8 AS room, 0::int8 AS ahead \
           FROM sync.outbox o LEFT JOIN sync.replicas r USING (replica_id) \
          WHERE r.retry_after IS NULL OR r.retry_after <= now() ORDER BY 1",
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// Gives every turn its time anew, as a relay starts: while none ran, no
/// replica may have been able to confirm anything.
pub(crate) async fn start(conn: &mut Conn) -> Result<(), Error> {
    sqlx::query("UPDATE sync.turns SET taken_at = now() WHERE taken_at IS NOT NULL")
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// What each replica is owed, and whether the next message of it may go now:
/// `owed(replica_id, bytes, since, next, ahead, fits, reachable)`, `$1` the
/// bytes a replica may leave unconfirmed, `since` when it began to wait: for
/// what it is owed now, or for what a snapshot replaced meanwhile. A message
/// larger than that — written before the limits were lowered — goes alone.
const OWED: &str = "owed AS (SELECT o.replica_id, o.bytes, \
            least(o.since, (SELECT waiting_since FROM sync.chains c WHERE c.replica_id = o.replica_id)) AS since, \
            n.sequence AS next, coalesce(a.bytes, 0) AS ahead, \
            coalesce(a.bytes, 0) = 0 OR a.bytes + n.size <= $1 AS fits, \
            coalesce(r.retry_after <= now(), true) AS reachable, coalesce(r.audience, '') AS audience \
       FROM (SELECT replica_id, sum(size)::int8 AS bytes, min(written_at) AS since \
               FROM sync.outbox GROUP BY 1) o \
      CROSS JOIN LATERAL (SELECT sequence, size FROM sync.outbox x \
                           WHERE x.replica_id = o.replica_id ORDER BY sequence LIMIT 1) n \
       LEFT JOIN sync.replicas r ON r.replica_id = o.replica_id \
       LEFT JOIN (SELECT replica_id, sum(size)::int8 AS bytes FROM sync.sent GROUP BY 1) a \
              ON a.replica_id = o.replica_id)";

/// The replicas whose turn it is, or that need none, that may be sent more
/// now: turns over and lapsed are let go of first, and given to those that
/// waited the longest. On the relay's connection, in a transaction of its
/// own.
pub(crate) async fn due(conn: &mut Conn, turns: &Turns) -> Result<Vec<Due>, Error> {
    let window = i64::try_from(turns.unconfirmed_bytes.get()).unwrap_or(i64::MAX);
    let small = i64::try_from(turns.small).unwrap_or(i64::MAX);
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    let conn: &mut Conn = &mut tx;
    sqlx::query(&format!(
        "DELETE FROM sync.sent s WHERE NOT EXISTS ( \
             SELECT 1 FROM sync.replicas r JOIN sync.chains c USING (replica_id) \
               CROSS JOIN sync.epoch e WHERE r.replica_id = s.replica_id AND {AHEAD})"
    ))
    .execute(&mut *conn)
    .await?;
    // Over: confirmed to its end — or a snapshot written since replaced what
    // it covered, and waits as anything else does.
    sqlx::query(
        "DELETE FROM sync.turns t WHERE NOT EXISTS ( \
             SELECT 1 FROM sync.replicas r JOIN sync.chains c USING (replica_id) \
               CROSS JOIN sync.epoch e \
              WHERE r.replica_id = t.replica_id AND c.last_sequence IS NOT NULL \
                AND t.through >= coalesce(c.snapshot_sequence, 0) \
                AND NOT coalesce(r.applied_epoch = e.epoch AND r.applied_sequence >= t.through, false))",
    )
    .execute(&mut *conn)
    .await?;
    // Lapsed: what `sync.sent` still has is unconfirmed. A replica with
    // nothing there waits on the relay, not the relay on it.
    sqlx::query(
        "UPDATE sync.turns t SET taken_at = NULL, lapsed_at = now() FROM sync.replicas r \
          WHERE r.replica_id = t.replica_id AND t.taken_at IS NOT NULL \
            AND (r.retry_after > now() \
                 OR (greatest(t.taken_at, r.applied_at, r.last_sent_at) \
                       < now() - make_interval(secs => $1) \
                     AND EXISTS (SELECT 1 FROM sync.sent s WHERE s.replica_id = t.replica_id)))",
    )
    .bind(turns.lapse_after.as_secs_f64())
    .execute(&mut *conn)
    .await?;
    sqlx::query(&format!(
        "WITH {OWED} \
         INSERT INTO sync.turns AS t (replica_id, through, taken_at) \
         SELECT o.replica_id, c.last_sequence, now() \
           FROM owed o JOIN sync.chains c USING (replica_id) LEFT JOIN sync.turns t USING (replica_id) \
          WHERE c.last_sequence IS NOT NULL AND o.reachable AND o.fits AND t.taken_at IS NULL \
            AND (t.replica_id IS NOT NULL OR o.bytes > $2) \
          ORDER BY coalesce(t.lapsed_at, o.since), o.replica_id \
          LIMIT greatest($3 - (SELECT count(*) FROM sync.turns WHERE taken_at IS NOT NULL), 0) \
         ON CONFLICT (replica_id) DO UPDATE SET through = EXCLUDED.through, \
           taken_at = EXCLUDED.taken_at, lapsed_at = NULL"
    ))
    .bind(window)
    .bind(small)
    .bind(i64::from(turns.replicas.get()))
    .execute(&mut *conn)
    .await?;
    let due = sqlx::query_as(&format!(
        "WITH {OWED} \
         SELECT o.replica_id, o.audience, coalesce(t.through, 9223372036854775807) AS through, \
                $1 - o.ahead AS room, o.ahead \
           FROM owed o LEFT JOIN sync.turns t USING (replica_id) \
          WHERE o.reachable AND o.fits \
            AND CASE WHEN t.replica_id IS NULL THEN o.bytes <= $2 \
                     ELSE t.taken_at IS NOT NULL AND o.next <= t.through END \
          ORDER BY 1"
    ))
    .bind(window)
    .bind(small)
    .fetch_all(&mut *conn)
    .await?;
    tx.commit().await?;
    Ok(due)
}

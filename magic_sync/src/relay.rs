//! One pass of the server's relay, in two steps a host runs in order:
//!
//! 1. [`Relay::record`] reads the pending notes, plans them, and — in the
//!    same `REPEATABLE READ` transaction, one snapshot of the database, that
//!    commits only while this process is the relay (on the host's lock) —
//!    records what each replica will hold, marks the notes done, and writes
//!    each replica's messages to its outbox (`sync.outbox`), numbered. It
//!    runs after [`Engine::observe`] has looked at the replicas.
//! 2. [`Relay::publish`] sends each replica its outbox, in order, with no
//!    transaction open: a message leaves the outbox once the transport took
//!    it.
//!
//! What a replica is recorded holding is decided before anything is sent,
//! and every message is written before it goes: a crash, or a lock lost,
//! after the record loses nothing — whoever runs the relay next sends the
//! outbox — and before it, nothing was sent. A message keeps its number
//! however often it goes, so the transport's id for it is stable.
//!
//! Every failure is one of two kinds ([`Error::is_transient`]). A transient
//! one — the database or the transport away — stops the pass, and the same
//! pass runs again. A permanent one is narrowed to what it is about and set
//! aside, so it holds back nothing else:
//!
//! - a note the planner fails on is found by halving the batch and parked;
//! - a row that does not encode, or that fits no message, is quarantined for
//!   the replicas that were to get it;
//! - a replica a send fails to — the transport cannot reach it, or refuses a
//!   message of it for good — keeps the rest of its outbox and waits out a
//!   backoff, while every other replica is sent to. Its messages wait for it
//!   in order; an outbox that outgrows its bound, or a message the transport
//!   refuses again and again, is dropped and the replica provisioned again,
//!   which is an alarm.
//!
//! Parked notes and quarantined rows are tried again on a timer and when the
//! relay starts ([`unpark`], [`retry_quarantine`]): a deploy that fixes the
//! cause lets them through, and no one repairs data by hand. A replica that
//! leaves its last messages unconfirmed while nothing new goes to it is
//! provisioned again ([`heal`]): the messages may never have reached it.

use crate::envelope::{self, Body, EndSnapshot, Limits, Packer};
use crate::plan::{pending, Delta, Engine, Note, Planner, Unsent, RECORD_CHUNK};
use crate::turns::{Due, Turns, AHEAD};
use crate::wire::Codec;
use crate::Conn;
use crate::Error;
use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;
use uuid::Uuid;

/// Where the server's messages go: the host's transport, which provides
/// what [the protocol requires of a transport][contract].
///
/// An error is transient when a retry may get it through (the network, the
/// broker away) and permanent when the transport will never take this message;
/// the engine already keeps every message within [`Limits`]. Either way the
/// message stays first in its replica's outbox, and the replica waits out a
/// backoff before it is tried again.
///
/// [contract]: https://rsansores.github.io/magic_sync/protocol.html#2-what-the-transport-must-provide
pub trait Transport: Send + Sync + 'static {
    /// Sends `message`, one message, encoded, to `replica`, of the audience
    /// named `audience` — or says why it could not. `Ok` means the transport
    /// took it, and will deliver it.
    ///
    /// `id` names the message, one of its own for every message the engine
    /// sends, and the same every time that message is sent again — after a
    /// failure, or by a relay that took over: what a transport that
    /// deduplicates deduplicates by. A message a database restored from an
    /// older copy numbers again is another message, with another id.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] (or any other) when the transport did not take
    /// the message, transient or not as above.
    fn send(
        &self,
        audience: &str,
        replica: Uuid,
        message: Vec<u8>,
        id: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}

/// Rows to send or take back a pass reads at a time.
const PAGE: usize = 20_000;

/// Bytes of rows a pass holds, as a server runs it: see [`Relay::buffered`].
pub(crate) const BUFFERED: usize = 64 << 20;

/// Bytes of messages one replica's sending reads from its outbox at a time.
const SENT_AT_ONCE: usize = 8 << 20;

/// How much a replica's outbox may hold before it is provisioned again
/// instead: then what it is owed is cheaper sent whole than in order.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Bound {
    pub(crate) messages: i64,
    pub(crate) bytes: i64,
}

/// Times in a row the transport may refuse a replica's next message for
/// good before the replica is provisioned again — an alarm, never a drop.
const REFUSALS: i32 = 3;

/// The relay's settings.
pub(crate) struct Relay<'a, P> {
    pub(crate) engine: &'a Engine,
    /// Each audience's codecs, beside its planner in the engine.
    pub(crate) codecs: Vec<&'a [Codec<P>]>,
    pub(crate) limits: Limits,
    /// Notes per pass.
    pub(crate) batch: i64,
    /// How long one send may take before its replica counts as unreachable.
    pub(crate) timeout: Duration,
    /// How long a replica a send failed to waits: the first, doubling with
    /// every failure in a row up to the second.
    pub(crate) backoff: crate::run::Backoff,
    /// How much a replica's outbox may hold.
    pub(crate) bound: Bound,
    /// Replicas sent to at once.
    pub(crate) concurrency: usize,
    /// Bytes of rows a pass may hold in the messages it fills, or reads in
    /// one chunk, before it ends them early, and writes the messages ready.
    pub(crate) buffered: usize,
    /// Keys of a table a refresh goes past per pass ([`crate::refresh`]).
    pub(crate) refresh_batch: i64,
    /// How it sends in turns ([`crate::turns`]): `None`, every replica at
    /// once.
    pub(crate) turns: Option<Turns>,
}

/// What recording a pass did.
#[derive(Debug, Default)]
pub(crate) struct Outcome {
    /// Notes done.
    pub(crate) done: usize,
    /// Notes done unplanned, owed to nobody ([`crate::bulk`]).
    pub(crate) unplanned: usize,
    /// Notes the planner set aside.
    pub(crate) parked: Vec<(i64, String)>,
    /// Rows quarantined for a replica.
    pub(crate) quarantined: usize,
    /// Messages written to the outboxes.
    pub(crate) written: usize,
    /// Rows they carry to hold, and to let go of.
    pub(crate) upserts: usize,
    pub(crate) deletes: usize,
    /// Replicas whose outbox outgrew its bound: provisioned again.
    pub(crate) collapsed: Vec<Uuid>,
    /// Keys a refresh or a rebase went past ([`crate::refresh`]), and one
    /// more for each that ended.
    pub(crate) refreshed: usize,
    /// Rows, per replica, a refresh sent.
    pub(crate) resent: usize,
}

/// What recording one audience's plan did.
#[derive(Debug, Default)]
struct Recorded {
    refreshed: usize,
    resent: usize,
    quarantined: usize,
    written: usize,
    upserts: usize,
    deletes: usize,
    collapsed: Vec<Uuid>,
    /// Provisionings pending for a replica the plan provisioned: done with it.
    covered: Vec<i64>,
}

/// What publishing did.
#[derive(Debug, Default)]
pub(crate) struct Published {
    /// Messages the transport took.
    pub(crate) sent: usize,
    /// Replicas a send failed to, with why.
    pub(crate) failing: Vec<(Uuid, String)>,
}

/// A message written for a replica, not numbered yet.
struct Ready {
    replica: Uuid,
    body: Body,
}

/// What one pass writes, a chunk at a time: each replica's message being
/// filled, and the messages filled and not yet numbered and written.
struct Writer {
    epoch: Uuid,
    /// What seals the epoch's messages.
    secret: Vec<u8>,
    packers: BTreeMap<Uuid, Packer>,
    /// The snapshot each replica provisioned is sent.
    snapshots: BTreeMap<Uuid, String>,
    ready: Vec<Ready>,
    /// Rows the ready messages carry, and their bytes.
    rows: usize,
    ready_bytes: usize,
    /// Bytes of rows in the messages being filled.
    buffered: usize,
    /// How many it may hold, and the ready messages carry before they are
    /// written.
    room: usize,
    /// What the last sweep of the messages being filled could not free —
    /// open spans — less what has gone since: the next sweep waits for
    /// `room` more than this, so spans that stay open cost one sweep per
    /// `room` bytes, not one per row.
    stuck: usize,
    /// Per replica, the last message written, its sequence and nonce: what
    /// the next one follows. A replica provisioned is absent until its
    /// snapshot's first message, which follows nothing.
    last: BTreeMap<Uuid, (i64, i64)>,
    /// Per replica provisioned, its snapshot's first message, and its last.
    began: BTreeMap<Uuid, i64>,
    /// Whether any row was set aside when the pass began: the rows it
    /// carries are looked for there only then.
    quarantined: bool,
    ended: BTreeMap<Uuid, i64>,
    /// The tables of the audience that travel as JSON: a row's fingerprint
    /// is of its canonical form ([`crate::baseline`]), not of its bytes.
    json: std::collections::BTreeSet<&'static str>,
    /// The replicas that map a table at another version than the one
    /// declared, with the table — what they are sent of it is marked lagged
    /// — or that said none of it yet: what they are sent is judged by the
    /// first they say (`None`). Any other is sent it as it reads it.
    lagging: BTreeMap<(Uuid, String), Option<bool>>,
    /// The fingerprint of each row kept by a replica provisioned by
    /// adoption, by replica, table and key, until the message that carries
    /// it is written: of the row as the server encodes it now, which is what
    /// the replica holds — it did not change since the mark.
    kept: std::collections::HashMap<(Uuid, String, String), i64>,
    written: usize,
    upserts: usize,
    deletes: usize,
}

impl<P: Sync + 'static> Relay<'_, P> {
    /// Plans the pending notes and records the plan, in `conn`'s
    /// transaction — `REPEATABLE READ`, on the relay's lock: what each
    /// replica holds once its messages arrive, the notes done or parked, the
    /// rows quarantined, and every replica's messages written to its outbox,
    /// numbered, in the order they go. Nothing is sent. What it writes,
    /// nothing but a pass writes under it, but a filing that refuses a row
    /// it resends: then it fails to serialize, which is transient.
    pub(crate) async fn record(&self, conn: &mut Conn) -> Result<Outcome, Error> {
        // The bulk loads finished provision their partitions again, and
        // what no replica is sent to in, nor holds, is done unplanned —
        // before the batch is read, which plans what they noted.
        crate::bulk::settle(conn, self.engine).await?;
        let unplanned = crate::bulk::unplanned(conn, self.batch, &self.engine.bound).await?;
        let unplanned = usize::try_from(unplanned).unwrap_or(usize::MAX);
        let notes = pending(conn, self.batch).await?;
        // Each audience's refresh, a batch of it, beside the notes: a live
        // change waits for one batch at most.
        let planned: Vec<i64> = notes.iter().map(|n| n.id).collect();
        let mut refreshes = Vec::new();
        for planner in &self.engine.audiences {
            refreshes.push(crate::refresh::next(conn, planner.name, &planned).await?);
        }
        if notes.is_empty() && refreshes.iter().all(Option::is_none) {
            return Ok(Outcome {
                unplanned,
                ..Outcome::default()
            });
        }
        // Shared: a filing that finds this database restored takes a new
        // epoch only once this pass is done with the old one, or makes it
        // fail to serialize.
        let (epoch, secret): (Uuid, Vec<u8>) =
            sqlx::query_as("SELECT epoch, secret FROM sync.epoch FOR SHARE")
                .fetch_one(&mut *conn)
                .await?;
        let mut outcome = Outcome {
            unplanned,
            ..Outcome::default()
        };
        let mut covered = Vec::new();
        let mut planned = notes.clone();
        // Each audience plans the batch in turn, against its own replicas,
        // whatever another made of it: a note one sets aside is set aside,
        // and planned again by all once it is tried again — an audience that
        // planned it finds nothing new.
        for ((planner, codecs), refresh) in self
            .engine
            .audiences
            .iter()
            .zip(&self.codecs)
            .zip(refreshes)
        {
            let ours: Vec<Note> = notes
                .iter()
                .filter(|n| self.engine.concerns(planner, &n.change))
                .cloned()
                .collect();
            // An audience that is sent no table has nothing to plan.
            if planner.order.is_empty() {
                continue;
            }
            let (parked, of) = self
                .record_audience(conn, planner, codecs, ours, refresh, (epoch, &secret))
                .await?;
            planned.retain(|n| !parked.iter().any(|(id, _)| *id == n.id));
            let fresh: Vec<(i64, String)> = parked
                .into_iter()
                .filter(|(id, _)| !outcome.parked.iter().any(|(p, _)| p == id))
                .collect();
            outcome.parked.extend(fresh);
            outcome.quarantined += of.quarantined;
            outcome.written += of.written;
            outcome.upserts += of.upserts;
            outcome.deletes += of.deletes;
            outcome.collapsed.extend(of.collapsed);
            outcome.refreshed += of.refreshed;
            outcome.resent += of.resent;
            covered.extend(of.covered);
        }
        let done: Vec<i64> = planned.iter().map(|n| n.id).chain(covered).collect();
        crate::plan::mark_done(conn, &done).await?;
        outcome.done = planned.len();
        let (ids, whys): (Vec<i64>, Vec<String>) = outcome
            .parked
            .iter()
            .map(|(id, why)| (*id, stored(why)))
            .unzip();
        sqlx::query(
            "UPDATE sync.notes n SET parked_at = now(), attempts = attempts + 1, last_error = p.why \
               FROM unnest($1::bigint[], $2::text[]) AS p(id, why) WHERE n.id = p.id",
        )
        .bind(&ids)
        .bind(&whys)
        .execute(&mut *conn)
        .await?;
        Ok(outcome)
    }

    /// Plans `notes` for one audience — `planner`'s, its tables written by
    /// `codecs` — and records the plan: what its replicas hold once their
    /// messages arrive, its rows quarantined, its messages written. Answers
    /// the notes it set aside, with why, and what it did.
    async fn record_audience(
        &self,
        conn: &mut Conn,
        planner: &Planner,
        codecs: &[Codec<P>],
        notes: Vec<Note>,
        refresh: Option<crate::refresh::Pending>,
        (epoch, secret): (Uuid, &[u8]),
    ) -> Result<(Vec<(i64, String)>, Recorded), Error> {
        let (mut delta, _, parked) = self.plan(conn, planner, notes).await?;
        let mut recorded = Recorded::default();
        // What a refresh sends besides, once the notes are planned: a row
        // the plan sends anyway, takes back or cannot send is the plan's.
        planner.unrefreshed(conn).await?;
        if let Some(refresh) = &refresh {
            // In a savepoint: a refresh that fails for good — its table's
            // rows do not load — is parked, as a note the planner fails on
            // is, and holds back nothing else; it is taken again after a
            // deploy, from where it was.
            sqlx::query("SAVEPOINT sync_refresh")
                .execute(&mut *conn)
                .await?;
            let stepped = crate::refresh::step(
                conn,
                planner,
                codecs,
                refresh,
                self.refresh_batch,
                self.limits.largest_row(),
            )
            .await;
            match stepped {
                Ok(stepped) => {
                    sqlx::query("RELEASE SAVEPOINT sync_refresh")
                        .execute(&mut *conn)
                        .await?;
                    // A refresh that ended did something too, though it went
                    // past no key: the next may be waiting.
                    recorded.refreshed = stepped.keys + usize::from(stepped.done);
                    recorded.resent = stepped.sent;
                    if !stepped.blocked.is_empty() {
                        delta = planner.replan(conn, delta, stepped.blocked).await?;
                    }
                }
                Err(e) if e.is_transient() => return Err(e),
                Err(e) => {
                    sqlx::query("ROLLBACK TO SAVEPOINT sync_refresh")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query(
                        "UPDATE sync.notes SET parked_at = now(), attempts = attempts + 1, \
                           last_error = $2 WHERE id = $1",
                    )
                    .bind(refresh.id)
                    .bind(stored(&e.to_string()))
                    .execute(&mut *conn)
                    .await?;
                    tracing::error!(
                        note = refresh.id,
                        table = refresh.table,
                        "sync: a refresh parked — it goes on where it was after a deploy: {e}"
                    );
                }
            }
        }
        // A message follows the last one its replica was sent in this epoch;
        // a replica sent none since it was last provisioned can only begin
        // with a snapshot.
        let touched = planner.touched(conn).await?;
        let chains: BTreeMap<Uuid, (i64, i64)> = sqlx::query_as::<_, (Uuid, i64, i64)>(
            "SELECT replica_id, last_sequence, last_nonce FROM sync.chains \
              WHERE replica_id = ANY($1) AND last_sequence IS NOT NULL",
        )
        .bind(touched.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|(replica, sequence, nonce)| (replica, (sequence, nonce)))
        .collect();
        let unchained: Vec<Uuid> = touched
            .into_iter()
            .filter(|r| !delta.snapshots.contains(r) && !chains.contains_key(r))
            .collect();
        if !unchained.is_empty() {
            delta = planner.provision(conn, delta, &unchained).await?;
        }
        // A provisioning stands for every other one pending for its replica.
        let snapshots: Vec<Uuid> = delta.snapshots.iter().copied().collect();
        recorded.covered = sqlx::query_scalar(
            "SELECT id FROM sync.notes WHERE kind = 'resync' AND done_at IS NULL \
               AND parked_at IS NULL AND replica_id = ANY($1)",
        )
        .bind(&snapshots)
        .fetch_all(&mut *conn)
        .await?;
        let written = loop {
            sqlx::query("SAVEPOINT sync_write")
                .execute(&mut *conn)
                .await?;
            let written = self
                .write(conn, planner, codecs, &delta, (epoch, secret), &chains)
                .await?;
            let end = match written {
                Ok(_) => "RELEASE SAVEPOINT sync_write",
                Err(_) => "ROLLBACK TO SAVEPOINT sync_write",
            };
            sqlx::query(end).execute(&mut *conn).await?;
            match written {
                Ok(written) => break written,
                Err(blocked) => delta = planner.replan(conn, delta, blocked).await?,
            }
        };
        (recorded.written, recorded.upserts, recorded.deletes) = written;
        let unsent = planner.unsent(&delta);
        recorded.quarantined = unsent.len();
        quarantine(conn, &unsent).await?;
        planner.settle(conn).await?;
        planner.tell_apart(conn).await?;
        let replicas: Vec<Uuid> = planner.touched(conn).await?.into_iter().collect();
        recorded.collapsed = self.bound(conn, &replicas).await?;
        Ok((parked, recorded))
    }

    /// Plans `notes` together. When that fails for good, the note it fails
    /// on is found by halving them, parked, and the rest planned together
    /// again: one plan, so no part of it undoes another. Answers the plan,
    /// the notes it is of, and the notes parked with why.
    async fn plan(
        &self,
        conn: &mut Conn,
        planner: &Planner,
        mut notes: Vec<Note>,
    ) -> Result<(Delta, Vec<Note>, Vec<(i64, String)>), Error> {
        let mut parked = Vec::new();
        loop {
            if notes.is_empty() {
                return Ok((planner.plan(conn, &notes).await?, notes, parked));
            }
            let why = match self.attempt(conn, planner, &notes).await {
                Ok(delta) => return Ok((delta, notes, parked)),
                Err(e) if e.is_transient() => return Err(e),
                Err(e) => e,
            };
            let (culprit, why) = self.culprit(conn, planner, &notes, why).await?;
            notes.retain(|n| n.id != culprit);
            parked.push((culprit, why));
        }
    }

    /// The note `notes` fail on with `why`, halving them: the half that fails
    /// alone holds it. Two halves that fail only together give up their last.
    async fn culprit(
        &self,
        conn: &mut Conn,
        planner: &Planner,
        notes: &[Note],
        mut why: Error,
    ) -> Result<(i64, String), Error> {
        let mut suspects = notes.to_vec();
        while suspects.len() > 1 {
            let right = suspects.split_off(suspects.len() / 2);
            match self.attempt(conn, planner, &suspects).await {
                Err(e) if e.is_transient() => return Err(e),
                Err(e) => {
                    why = e;
                    continue;
                }
                Ok(_) => {}
            }
            match self.attempt(conn, planner, &right).await {
                Err(e) if e.is_transient() => return Err(e),
                Err(e) => {
                    why = e;
                    suspects = right;
                }
                Ok(_) => suspects = right.into_iter().last().into_iter().collect(),
            }
        }
        Ok((suspects[0].id, why.to_string()))
    }

    /// One plan of `notes`, in a savepoint: a plan that fails is rolled
    /// back, so the next can run.
    async fn attempt(
        &self,
        conn: &mut Conn,
        planner: &Planner,
        notes: &[Note],
    ) -> Result<Delta, Error> {
        sqlx::query("SAVEPOINT sync_plan")
            .execute(&mut *conn)
            .await?;
        let planned = planner.plan(conn, notes).await;
        let end = if planned.is_ok() {
            "RELEASE SAVEPOINT sync_plan"
        } else {
            "ROLLBACK TO SAVEPOINT sync_plan"
        };
        sqlx::query(end).execute(&mut *conn).await?;
        planned
    }

    /// Writes what `delta` sends: each replica's rows, loaded a chunk at a
    /// time, made into messages — rows parents first, then
    /// deletes children first, then the end of a snapshot — numbered with a
    /// draw of their own from the sequence, rising in the order they go,
    /// and written to the replica's outbox with what they carry recorded as
    /// held. Answers how many messages, or the rows that cannot go: then
    /// nothing written counts, and the caller plans around them.
    async fn write(
        &self,
        conn: &mut Conn,
        planner: &Planner,
        codecs: &[Codec<P>],
        delta: &Delta,
        (epoch, secret): (Uuid, &[u8]),
        chains: &BTreeMap<Uuid, (i64, i64)>,
    ) -> Result<Result<(usize, usize, usize), BTreeMap<(Uuid, usize, String), String>>, Error> {
        let snapshots: Vec<Uuid> = delta.snapshots.iter().copied().collect();
        if !delta.adopting.is_empty() {
            // What a replica adopted from its suspension holds, read before
            // its snapshot lets go of it.
            let mut held = Vec::new();
            for (replica, recorded) in &delta.adopting {
                if *recorded {
                    held.push(*replica);
                }
            }
            planner.adopt_held(conn, &held).await?;
        }
        if !snapshots.is_empty() {
            // What a snapshot replaces: what it held, and what was on its way.
            for sql in [
                "DELETE FROM sync.held WHERE replica_id = ANY($1)",
                "DELETE FROM sync.gone WHERE replica_id = ANY($1)",
            ] {
                sqlx::query(sql)
                    .bind(&snapshots)
                    .execute(&mut *conn)
                    .await?;
            }
            drop_outbox(conn, &snapshots, i64::MAX, Dropped::Replaced).await?;
        }
        let mut dropping = planner.dropping(conn).await?;
        let ids: BTreeMap<Uuid, String> = snapshots
            .iter()
            .map(|replica| (*replica, Uuid::now_v7().to_string()))
            .collect();
        let mut writer = Writer {
            epoch,
            secret: secret.to_vec(),
            packers: planner
                .touched(conn)
                .await?
                .into_iter()
                .map(|replica| {
                    let snapshot = ids.get(&replica).map_or("", String::as_str);
                    let dropping = dropping.remove(&replica).unwrap_or_default();
                    (replica, Packer::new(snapshot, self.limits, dropping))
                })
                .collect(),
            snapshots: ids.clone(),
            room: self.buffered,
            stuck: 0,
            ready: Vec::new(),
            rows: 0,
            ready_bytes: 0,
            buffered: 0,
            last: chains
                .iter()
                .filter(|(r, _)| !delta.snapshots.contains(r))
                .map(|(r, chain)| (*r, *chain))
                .collect(),
            began: BTreeMap::new(),
            ended: BTreeMap::new(),
            quarantined: sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM sync.quarantine)")
                .fetch_one(&mut *conn)
                .await?,
            json: planner
                .plans
                .iter()
                .filter(|p| p.encoding == "json")
                .map(|p| p.table)
                .collect(),
            lagging: {
                let touched = planner.touched(conn).await?;
                lagging(conn, planner, &touched).await?
            },
            kept: std::collections::HashMap::new(),
            written: 0,
            upserts: 0,
            deletes: 0,
        };
        let mut blocked = BTreeMap::new();
        // Every row sent, by table and key: each key encoded once, a chunk
        // of keys at a time, however many replicas it goes to.
        planner.open_sent(conn).await?;
        loop {
            let page = planner.next(conn, "sync_sent", PAGE).await?;
            if page.is_empty() {
                break;
            }
            let mut rest = page.as_slice();
            while let Some((i, _, _)) = rest.first() {
                // The next keys of the table, as many as a chunk holds and
                // as the bytes a chunk may hold hold.
                let chunk_of = |limit: usize| {
                    let mut keys: Vec<String> = Vec::new();
                    let end = rest
                        .iter()
                        .position(|(t, key, _)| {
                            if t != i {
                                return true;
                            }
                            if keys.last() != Some(key) {
                                if keys.len() == limit {
                                    return true;
                                }
                                keys.push(key.clone());
                            }
                            false
                        })
                        .unwrap_or(rest.len());
                    (keys, end)
                };
                let (mut keys, mut end) = chunk_of(RECORD_CHUNK);
                let fit = planner.fitting(conn, *i, &keys, self.buffered).await?;
                if fit < keys.len() {
                    (keys, end) = chunk_of(fit);
                }
                let (chunk, after) = rest.split_at(end);
                rest = after;
                let encoded = planner
                    .encode(conn, codecs, *i, &keys, self.limits.largest_row())
                    .await?;
                // Of the rows a replica provisioned by adoption is sent, the
                // ones it may keep as it has them: of an identity, unchanged
                // since its mark, and — of one it is recorded holding — as
                // the engine sent it.
                let mut adopters = Vec::new();
                let mut adopted = Vec::new();
                for (_, key, replica) in chunk {
                    if delta.adopting.contains_key(replica) && encoded.identities.contains_key(key)
                    {
                        adopters.push(*replica);
                        adopted.push(key.clone());
                    }
                }
                let unchanged = if adopters.is_empty() {
                    std::collections::HashMap::new()
                } else {
                    planner.unchanged(conn, *i, &adopters, &adopted).await?
                };
                for (i, key, replica) in chunk {
                    if let Some(why) = encoded.failed.get(key) {
                        blocked.insert((*replica, *i, key.clone()), why.clone());
                    } else if blocked.is_empty() {
                        let table = planner.table(*i);
                        let row = &encoded.rows[key];
                        let kept = unchanged
                            .get(&(*replica, key.clone()))
                            .and_then(|recorded| {
                                let hash =
                                    crate::baseline::sent_hash(writer.json.contains(table), row);
                                recorded
                                    .is_none_or(|recorded| recorded == hash)
                                    .then_some(hash)
                            });
                        match kept {
                            Some(hash) => {
                                let identity = encoded.identities[key].clone();
                                writer.keep(*replica, table, identity, key, hash);
                            }
                            None => writer.push(*replica, table, Some(row.clone()), key),
                        }
                    }
                }
                if blocked.is_empty() {
                    writer.flush(conn, false).await?;
                }
            }
        }
        if !blocked.is_empty() {
            return Ok(Err(blocked));
        }
        planner.open_dropped(conn).await?;
        loop {
            let page = planner.next(conn, "sync_dropped", PAGE).await?;
            if page.is_empty() {
                break;
            }
            for (i, key, replica) in &page {
                writer.push(*replica, planner.table(*i), None, key);
            }
            writer.flush(conn, false).await?;
        }
        // What it records of each provisioned replica's settings: the
        // replica deletes what it no longer holds (4.2).
        for codec in codecs
            .iter()
            .filter(|c| c.table.mirror == crate::row::Mirror::Setting)
        {
            for replica in &snapshots {
                for line in codec.versions(conn, Some(*replica)).await? {
                    let key = line.split_once('\t').map_or(line.as_str(), |(key, _)| key);
                    writer.record(*replica, codec.table.name, key);
                }
            }
        }
        writer.end(&planner.snapshot_tables());
        writer.flush(conn, true).await?;
        let replicas: Vec<Uuid> = writer.last.keys().copied().collect();
        let (lasts, nonces): (Vec<i64>, Vec<i64>) = writer.last.values().copied().unzip();
        let of = |map: &BTreeMap<Uuid, i64>| -> Vec<Option<i64>> {
            replicas.iter().map(|r| map.get(r).copied()).collect()
        };
        sqlx::query(
            "INSERT INTO sync.chains AS c \
               (replica_id, last_sequence, last_nonce, snapshot_sequence, snapshot_end) \
             SELECT * FROM unnest($1::uuid[], $2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[]) \
             ON CONFLICT (replica_id) DO UPDATE SET last_sequence = EXCLUDED.last_sequence, \
               last_nonce = EXCLUDED.last_nonce, \
               snapshot_sequence = coalesce(EXCLUDED.snapshot_sequence, c.snapshot_sequence), \
               snapshot_end = coalesce(EXCLUDED.snapshot_end, c.snapshot_end)",
        )
        .bind(&replicas)
        .bind(&lasts)
        .bind(&nonces)
        .bind(of(&writer.began))
        .bind(of(&writer.ended))
        .execute(&mut *conn)
        .await?;
        // An adoption is once: the next provisioning of the replica is from
        // scratch, and its mark retains nothing more — what changed after it
        // went whole in this snapshot.
        sqlx::query(
            "UPDATE sync.replicas SET adopting = NULL, mark = NULL \
              WHERE replica_id = ANY($1) AND adopting IS NOT NULL",
        )
        .bind(&snapshots)
        .execute(&mut *conn)
        .await?;
        Ok(Ok((writer.written, writer.upserts, writer.deletes)))
    }

    /// Provisions again, with an alarm, each of `replicas` whose outbox
    /// outgrew its bound: the changes queued behind a snapshot, if it begins
    /// with one, which another would only replace. Answers them.
    async fn bound(&self, conn: &mut Conn, replicas: &[Uuid]) -> Result<Vec<Uuid>, Error> {
        let over: Vec<Over> = sqlx::query_as(&format!(
            "SELECT o.replica_id, coalesce(r.failures > 0, false) AS failing, \
                    CASE WHEN t.replica_id IS NOT NULL THEN t.taken_at IS NOT NULL END AS turn, \
                    EXISTS (SELECT 1 FROM sync.sent s WHERE s.replica_id = o.replica_id AND {AHEAD}) AS ahead \
               FROM (SELECT replica_id FROM sync.outbox \
                      WHERE replica_id = ANY($1) AND NOT snapshot GROUP BY 1 \
                     HAVING count(*) > $2 OR sum(size) > $3) o \
              CROSS JOIN sync.epoch e \
               LEFT JOIN sync.replicas r USING (replica_id) \
               LEFT JOIN sync.chains c USING (replica_id) \
               LEFT JOIN sync.turns t USING (replica_id)"
        ))
        .bind(replicas)
        .bind(self.bound.messages)
        .bind(self.bound.bytes)
        .fetch_all(&mut *conn)
        .await?;
        for over in &over {
            let during = match (self.turns, over.turn) {
                (None, _) => "it could not be reached",
                _ if over.failing => "it could not be reached",
                (_, Some(true)) => "it was being sent to, in its turn",
                (_, Some(false)) => "it left what it was sent unconfirmed",
                (_, None) if over.ahead => "it left what it was sent unconfirmed",
                (_, None) => "it waited its turn",
            };
            let why = format!("its outbox outgrew its bound while {during}: provisioned again");
            collapse(conn, over.replica_id, &why).await?;
        }
        Ok(over.into_iter().map(|over| over.replica_id).collect())
    }

    /// Sends every replica its outbox, in order, each message within the
    /// timeout, on `conn` — the relay's lock's — with no transaction open:
    /// each message leaves the outbox once the transport took it. Up to
    /// `concurrency` replicas are sent to at once, each its messages one
    /// after the other, so one slow replica holds back no other. A replica a
    /// send fails to keeps the rest, and waits out its backoff before it is
    /// sent to again; one that is waiting is not sent to. A server that
    /// sends in turns sends to those whose turn it is, and no further ahead
    /// of what each confirms than it may ([`crate::turns`]).
    pub(crate) async fn publish<T: Transport>(
        &self,
        conn: &mut Conn,
        transport: &T,
    ) -> Result<Published, Error> {
        let epoch: Uuid = sqlx::query_scalar("SELECT epoch FROM sync.epoch")
            .fetch_one(&mut *conn)
            .await?;
        let due = match &self.turns {
            Some(turns) => crate::turns::due(conn, turns).await?,
            None => crate::turns::everyone(conn).await?,
        };
        let conn = tokio::sync::Mutex::new(conn);
        let jobs = due.into_iter().map(|due| {
            let job: Job<'_, _> = Box::pin(self.publish_to(&conn, transport, due, epoch));
            job
        });
        let mut published = Published::default();
        for done in at_most(self.concurrency, jobs).await {
            let (sent, failing) = done?;
            published.sent += sent;
            published.failing.extend(failing);
        }
        Ok(published)
    }

    /// Sends a replica what is `due` of its outbox and records how that
    /// went: how many messages went, and why a send failed, if one did.
    async fn publish_to<T: Transport>(
        &self,
        conn: &tokio::sync::Mutex<&mut Conn>,
        transport: &T,
        due: Due,
        epoch: Uuid,
    ) -> Result<(usize, Option<(Uuid, String)>), Error> {
        let replica = due.replica_id;
        let (sent, failure) = self.send(conn, transport, &due, epoch).await?;
        let mut conn = conn.lock().await;
        let conn: &mut Conn = &mut conn;
        let Some(e) = failure else {
            sqlx::query(
                "INSERT INTO sync.replicas AS r (replica_id, last_sent_at) VALUES ($1, now()) \
                 ON CONFLICT (replica_id) DO UPDATE SET last_sent_at = now(), \
                   failures = 0, retry_after = NULL, last_error = NULL, refusals = 0",
            )
            .bind(replica)
            .execute(&mut *conn)
            .await?;
            return Ok((sent, None));
        };
        let permanent = !e.is_transient();
        let why = if permanent {
            format!("the transport refuses a message for good: {e}")
        } else {
            e.to_string()
        };
        sqlx::query(
            "INSERT INTO sync.replicas (replica_id) VALUES ($1) \
             ON CONFLICT (replica_id) DO NOTHING",
        )
        .bind(replica)
        .execute(&mut *conn)
        .await?;
        let refusals: Option<i32> = sqlx::query_scalar(
            "UPDATE sync.replicas SET \
               last_sent_at = CASE WHEN $2 THEN now() ELSE last_sent_at END, \
               failures = failures + 1, last_error = $3, \
               refusals = CASE WHEN $4 THEN refusals + 1 ELSE refusals END, \
               retry_after = now() + make_interval(secs => \
                 least($5 * power(2, least(failures, 32)), $6)) \
             WHERE replica_id = $1 AND lifecycle <> 'forgotten' RETURNING refusals",
        )
        .bind(replica)
        .bind(sent > 0)
        .bind(stored(&why))
        .bind(permanent)
        .bind(self.backoff.first.as_secs_f64())
        .bind(self.backoff.max.as_secs_f64())
        .fetch_optional(&mut *conn)
        .await?;
        // Forgotten while the send was under way: nothing is sent it any
        // more, and how that went is not kept (`Engine::forget`).
        let Some(refusals) = refusals else {
            return Ok((sent, None));
        };
        if refusals >= REFUSALS {
            let mut tx = sqlx::Connection::begin(&mut *conn).await?;
            sqlx::query("UPDATE sync.replicas SET refusals = 0 WHERE replica_id = $1")
                .bind(replica)
                .execute(&mut *tx)
                .await?;
            collapse(
                &mut tx,
                replica,
                &format!("the transport refused its next message for good {refusals} times: provisioned again — {why}"),
            )
            .await?;
            tx.commit().await?;
        }
        Ok((sent, Some((replica, why))))
    }

    /// Sends a replica what is `due` of its outbox in order until a send
    /// fails: how many went, and the failure. The connection is taken only
    /// to read and trim the outbox, never across a send.
    async fn send<T: Transport>(
        &self,
        conn: &tokio::sync::Mutex<&mut Conn>,
        transport: &T,
        due: &Due,
        epoch: Uuid,
    ) -> Result<(usize, Option<Error>), Error> {
        let replica = due.replica_id;
        let at_once = i64::try_from(SENT_AT_ONCE).unwrap_or(i64::MAX);
        let mut room = due.room;
        let mut sent = 0;
        let mut after = 0_i64;
        loop {
            // A page of messages, and of bytes: what replicas sent to side
            // by side hold at once stays bounded however large each is.
            let page: Vec<(i64, i64, Vec<u8>)> = sqlx::query_as(
                "SELECT sequence, nonce, message FROM ( \
                     SELECT o.sequence, o.nonce, o.head || coalesce(b.bytes, '') || o.tail AS message, \
                            sum(o.size) OVER (ORDER BY o.sequence) AS through \
                       FROM sync.outbox o LEFT JOIN sync.bodies b ON b.id = o.body \
                      WHERE o.replica_id = $1 AND o.sequence > $2 AND o.sequence <= $4 \
                      ORDER BY o.sequence LIMIT 64) AS page \
                  WHERE through - length(message) < $3 ORDER BY sequence",
            )
            .bind(replica)
            .bind(after)
            .bind(room.map_or(at_once, |room| room.clamp(1, at_once)))
            .bind(due.through)
            .fetch_all(&mut **conn.lock().await)
            .await?;
            if page.is_empty() {
                return Ok((sent, None));
            }
            let mut failure = None;
            let mut full = false;
            let start = after;
            for (sequence, nonce, message) in page {
                if let Some(room) = &mut room {
                    let size = i64::try_from(message.len()).unwrap_or(i64::MAX);
                    // One larger than all it may be ahead by goes alone.
                    if size > *room && (due.ahead > 0 || sent > 0) {
                        full = true;
                        break;
                    }
                    *room -= size;
                }
                let id = format!("{epoch}-{sequence}-{nonce}");
                let went = tokio::time::timeout(
                    self.timeout,
                    transport.send(&due.audience, replica, message, &id),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(Error::transport(
                        true,
                        format!("no answer within {:?}", self.timeout),
                    ))
                });
                if let Err(e) = went {
                    failure = Some(e);
                    break;
                }
                after = sequence;
                sent += 1;
            }
            if after > start {
                let dropped = Dropped::Taken {
                    counted: self.turns.is_some(),
                };
                drop_outbox(&mut **conn.lock().await, &[replica], after, dropped).await?;
            }
            if full || failure.is_some() {
                return Ok((sent, failure));
            }
        }
    }
}

/// A replica's publishing, boxed so many run side by side.
type Job<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Runs `jobs`, at most `limit` at once, and answers what each ended with.
async fn at_most<'a, T>(limit: usize, jobs: impl IntoIterator<Item = Job<'a, T>>) -> Vec<T> {
    let mut jobs = jobs.into_iter();
    let mut running: Vec<Job<'a, T>> = Vec::new();
    let mut out = Vec::new();
    loop {
        running.extend(jobs.by_ref().take(limit.max(1) - running.len()));
        if running.is_empty() {
            return out;
        }
        std::future::poll_fn(|cx| {
            let before = out.len();
            running.retain_mut(|job| match job.as_mut().poll(cx) {
                std::task::Poll::Ready(done) => {
                    out.push(done);
                    false
                }
                std::task::Poll::Pending => true,
            });
            if out.len() > before {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }
}

impl Writer {
    /// Adds `key` of `table` to `replica`'s messages: the row to hold as
    /// `bytes`, or `None` to let go of.
    fn push(&mut self, replica: Uuid, table: &str, bytes: Option<Vec<u8>>, key: &str) {
        let wire = envelope::Key {
            parts: key.split('|').map(str::to_owned).collect(),
        };
        self.buffered += bytes.as_ref().map_or(0, Vec::len);
        let packer = self
            .packers
            .get_mut(&replica)
            .expect("a packer per replica");
        for done in packer.push(table, bytes, wire) {
            self.ready(replica, Body::Down(done));
        }
        // Every replica's message being filled, ended early: what a pass
        // holds stays bounded however many replicas it fills at once, by a
        // message each — what a span holds goes on, as it fits one.
        self.stuck = self.stuck.min(self.buffered);
        if self.buffered > self.room + self.stuck {
            let replicas: Vec<Uuid> = self.packers.keys().copied().collect();
            for replica in replicas {
                if let Some(done) = self.packers.get_mut(&replica).and_then(Packer::relieve) {
                    self.ready(replica, Body::Down(done));
                }
            }
            self.stuck = self.buffered;
        }
    }

    /// Adds `key` of `table` to `replica`'s snapshot as a row it keeps as
    /// it has it, known by `identity`: `hash` is the fingerprint it is
    /// recorded holding with.
    fn keep(&mut self, replica: Uuid, table: &str, identity: Vec<u8>, key: &str, hash: i64) {
        let wire = envelope::Key {
            parts: key.split('|').map(str::to_owned).collect(),
        };
        self.kept
            .insert((replica, table.to_owned(), key.to_owned()), hash);
        let packer = self
            .packers
            .get_mut(&replica)
            .expect("a packer per replica");
        for done in packer.keep(table, identity, wire) {
            self.ready(replica, Body::Down(done));
        }
    }

    /// Adds `key` of the setting `table` to `replica`'s snapshot: a row the
    /// server records it holding.
    fn record(&mut self, replica: Uuid, table: &str, key: &str) {
        let wire = envelope::Key {
            parts: key.split('|').map(str::to_owned).collect(),
        };
        let packer = self
            .packers
            .get_mut(&replica)
            .expect("a packer per replica");
        for done in packer.record(table, wire) {
            self.ready(replica, Body::Down(done));
        }
    }

    fn ready(&mut self, replica: Uuid, body: Body) {
        if let Body::Down(down) = &body {
            self.rows += down
                .tables
                .iter()
                .map(|t| t.upserts.len() + t.deletes.len() + t.kept.len())
                .sum::<usize>();
            let carried: usize = down
                .tables
                .iter()
                .flat_map(|t| &t.upserts)
                .map(Vec::len)
                .sum();
            self.buffered = self.buffered.saturating_sub(carried);
            self.ready_bytes += carried;
        }
        self.ready.push(Ready { replica, body });
    }

    /// Ends every replica's messages: the one being filled, then the end of
    /// its snapshot, naming `tables`, when it is provisioned.
    fn end(&mut self, tables: &[&'static str]) {
        let replicas: Vec<Uuid> = self.packers.keys().copied().collect();
        for replica in replicas {
            let packer = self.packers.get_mut(&replica).expect("its packer");
            if let Some(done) = packer.finish() {
                self.ready(replica, Body::Down(done));
            }
            if let Some(snapshot_id) = self.snapshots.get(&replica).cloned() {
                self.ready(
                    replica,
                    Body::EndSnapshot(EndSnapshot {
                        snapshot_id,
                        tables: tables.iter().map(|t| (*t).to_owned()).collect(),
                        ..EndSnapshot::default()
                    }),
                );
            }
        }
    }

    /// Numbers the ready messages, rising in the order they were made, and
    /// writes each to its replica's outbox with the rows it carries recorded
    /// as held at that message — when they carry a chunk's worth of rows or
    /// of bytes, or `all`.
    async fn flush(&mut self, conn: &mut Conn, all: bool) -> Result<(), Error> {
        if self.ready.is_empty()
            || (!all && self.rows < RECORD_CHUNK && self.ready_bytes < self.room)
        {
            return Ok(());
        }
        let ready = std::mem::take(&mut self.ready);
        (self.rows, self.ready_bytes) = (0, 0);
        let count = i64::try_from(ready.len())
            .map_err(|_| Error::Misuse("more messages than a sequence holds".into()))?;
        let mut drawn: Vec<i64> =
            sqlx::query_scalar("SELECT nextval('sync.messages') FROM generate_series(1, $1)")
                .bind(count)
                .fetch_all(&mut *conn)
                .await?;
        drawn.sort_unstable();
        let mut outbox = Outboxed::default();
        let mut held = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut lagged = Vec::new();
        // The fingerprint of each row held, beside it: of what the message
        // carries — a row's bytes are the same in every message of a pass,
        // encoded once in its one snapshot — taken once however many
        // replicas it goes to.
        let mut hashes = Vec::new();
        let mut hashed: std::collections::HashMap<String, std::collections::HashMap<String, i64>> =
            std::collections::HashMap::new();
        let mut gone = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        // The rows kept these messages carry: their fingerprints are done with.
        let mut written = Vec::new();
        for (Ready { replica, mut body }, sequence) in ready.into_iter().zip(drawn) {
            let number = u64::try_from(sequence)
                .map_err(|_| Error::Misuse(format!("sync.messages drew {sequence}")))?;
            let (previous, previous_nonce) = self.last.get(&replica).map_or((0, 0), |(s, n)| {
                (
                    u64::try_from(*s).unwrap_or_default(),
                    u64::try_from(*n).unwrap_or_default(),
                )
            });
            let nonce = envelope::nonce();
            Place {
                sequence: number,
                epoch: self.epoch.to_string(),
                nonce,
                previous: (previous, previous_nonce),
                mac: envelope::seal(&self.secret, replica, self.epoch, number, nonce),
            }
            .stamp(&mut body);
            match &body {
                Body::Down(down) => {
                    for table in &down.tables {
                        let json = self.json.contains(table.table.as_str());
                        for (key, row) in table.keys.iter().zip(&table.upserts) {
                            let key = key.parts.join("|");
                            let known = hashed
                                .get(table.table.as_str())
                                .and_then(|t| t.get(&key))
                                .copied();
                            let hash = known.unwrap_or_else(|| {
                                let hash = crate::baseline::sent_hash(json, row);
                                hashed
                                    .entry(table.table.clone())
                                    .or_default()
                                    .insert(key.clone(), hash);
                                hash
                            });
                            lagged.push(
                                self.lagging
                                    .get(&(replica, table.table.clone()))
                                    .copied()
                                    .unwrap_or(Some(false)),
                            );
                            held.0.push(replica);
                            held.1.push(table.table.clone());
                            held.2.push(key);
                            held.3.push(sequence);
                            hashes.push(hash);
                        }
                        for kept in &table.kept {
                            let key = kept
                                .key
                                .as_ref()
                                .map(|k| k.parts.join("|"))
                                .unwrap_or_default();
                            let hash = self.kept[&(replica, table.table.clone(), key.clone())];
                            written.push((replica, table.table.clone(), key.clone()));
                            // Lagged as a row sent whole would be: the
                            // replica holds the bytes it is recorded with.
                            lagged.push(
                                self.lagging
                                    .get(&(replica, table.table.clone()))
                                    .copied()
                                    .unwrap_or(Some(false)),
                            );
                            held.0.push(replica);
                            held.1.push(table.table.clone());
                            held.2.push(key);
                            held.3.push(sequence);
                            hashes.push(hash);
                        }
                        for key in &table.deletes {
                            gone.0.push(replica);
                            gone.1.push(table.table.clone());
                            gone.2.push(key.parts.join("|"));
                            gone.3.push(sequence);
                        }
                    }
                    if !down.snapshot_id.is_empty() {
                        self.began.entry(replica).or_insert(sequence);
                    }
                }
                Body::EndSnapshot(_) => {
                    self.began.entry(replica).or_insert(sequence);
                    self.ended.insert(replica, sequence);
                }
                Body::Filed(_) => {}
            }
            let nonce = i64::try_from(nonce).expect("a nonce is below 2^63");
            self.last.insert(replica, (sequence, nonce));
            self.written += 1;
            outbox.push(replica, sequence, nonce, body);
        }
        for kept in &written {
            self.kept.remove(kept);
        }
        self.upserts += held.0.len() - written.len();
        self.deletes += gone.0.len();
        outbox.write(conn).await?;
        // Each version recorded with the newest note of its row the pass
        // sees, looked up once per row however many replicas it goes to,
        // and the fingerprint of what was sent. One taken back and sent
        // again before the replica confirmed it leaves no more.
        sqlx::query(
            "WITH u AS (SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[], \
                                             $5::bigint[], $6::bool[]) AS u(r, t, k, s, h, l)), \
                  back AS (DELETE FROM sync.gone g USING u \
                            WHERE g.replica_id = u.r AND g.relation = u.t AND g.row_key = u.k), \
                  n AS MATERIALIZED (SELECT t, k, (SELECT max(id) FROM sync.notes n \
                                       WHERE n.kind = 'row' AND n.relation = r.t AND n.row_key = r.k) AS noted \
                          FROM (SELECT DISTINCT t, k FROM u) AS r) \
             INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence, sent_hash, lagged) \
             SELECT u.r, u.t, u.k, coalesce(n.noted, 0), u.s, u.h, u.l FROM u JOIN n USING (t, k) \
             ON CONFLICT (replica_id, relation, row_key) DO UPDATE SET \
               sent_at = now(), noted = EXCLUDED.noted, sequence = EXCLUDED.sequence, \
               sent_hash = EXCLUDED.sent_hash, lagged = EXCLUDED.lagged",
        )
        .bind(&held.0)
        .bind(&held.1)
        .bind(&held.2)
        .bind(&held.3)
        .bind(&hashes)
        .bind(&lagged)
        .execute(&mut *conn)
        .await?;
        // A row set aside, carried again — or let go of again, after the
        // replica refused to — leaves once the message is applied.
        for carried in [&held, &gone].into_iter().filter(|_| self.quarantined) {
            sqlx::query(
                "UPDATE sync.quarantine q SET carried = u.s \
                   FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[]) AS u(r, t, k, s) \
                  WHERE q.replica_id = u.r AND q.relation = u.t AND q.row_key = u.k",
            )
            .bind(&carried.0)
            .bind(&carried.1)
            .bind(&carried.2)
            .bind(&carried.3)
            .execute(&mut *conn)
            .await?;
        }
        // Taken back as it was noted: refused, it is held again so.
        sqlx::query(
            "WITH u AS (SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[]) \
                            AS u(r, t, k, s)), \
                  d AS (DELETE FROM sync.held h USING u \
                         WHERE h.replica_id = u.r AND h.relation = u.t AND h.row_key = u.k \
                        RETURNING h.replica_id, h.relation, h.row_key, h.noted) \
             INSERT INTO sync.gone AS g (replica_id, relation, row_key, sequence, noted) \
             SELECT u.r, u.t, u.k, u.s, coalesce(d.noted, 0) FROM u \
               LEFT JOIN d ON d.replica_id = u.r AND d.relation = u.t AND d.row_key = u.k \
             ON CONFLICT (replica_id, relation, row_key) DO UPDATE SET \
               sequence = EXCLUDED.sequence, \
               noted = CASE WHEN EXCLUDED.noted = 0 THEN g.noted ELSE EXCLUDED.noted END",
        )
        .bind(&gone.0)
        .bind(&gone.1)
        .bind(&gone.2)
        .bind(&gone.3)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }
}

/// Of `replicas`, the ones that map a table of `planner`'s audience at
/// another version than the one declared (`Some(true)`), or said none of it
/// yet (`None`), with the table.
async fn lagging(
    conn: &mut Conn,
    planner: &Planner,
    replicas: &std::collections::BTreeSet<Uuid>,
) -> Result<BTreeMap<(Uuid, String), Option<bool>>, Error> {
    let replicas: Vec<Uuid> = replicas.iter().copied().collect();
    let (tables, versions): (Vec<&str>, Vec<&str>) =
        planner.plans.iter().map(|p| (p.table, p.version)).unzip();
    let rows: Vec<(Uuid, String, Option<bool>)> = sqlx::query_as(
        "SELECT r.id, t.name, l.lagged FROM unnest($1::uuid[]) AS r(id), \
                unnest($2::text[], $3::text[]) AS t(name, version), \
                LATERAL (SELECT (SELECT a.version <> t.version FROM sync.accepted a \
                                  WHERE a.replica_id = r.id AND a.relation = t.name) AS lagged) l \
          WHERE l.lagged IS DISTINCT FROM false",
    )
    .bind(&replicas)
    .bind(&tables)
    .bind(&versions)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(replica, table, lagged)| ((replica, table), lagged))
        .collect())
}

/// The messages one flush writes to the outboxes, each in its parts, every
/// body stored once however many of them carry it.
#[derive(Default)]
struct Outboxed {
    replicas: Vec<Uuid>,
    sequences: Vec<i64>,
    nonces: Vec<i64>,
    heads: Vec<Vec<u8>>,
    /// Each message's body, by its place in `bodies`.
    carries: Vec<Option<usize>>,
    tails: Vec<Vec<u8>>,
    snapshots: Vec<bool>,
    sizes: Vec<i64>,
    bodies: Vec<Vec<u8>>,
    /// The bodies by a hash of their bytes.
    found: std::collections::HashMap<u64, Vec<usize>>,
}

impl Outboxed {
    fn push(&mut self, replica: Uuid, sequence: i64, nonce: i64, body: Body) {
        use std::hash::{Hash as _, Hasher as _};
        self.snapshots.push(match &body {
            Body::Down(down) => !down.snapshot_id.is_empty(),
            _ => true,
        });
        let envelope::Parts { head, body, tail } = body.parts();
        self.sizes
            .push(i64::try_from(head.len() + body.len() + tail.len()).unwrap_or(i64::MAX));
        let carries = (!body.is_empty()).then(|| {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            body.hash(&mut hasher);
            let same = self.found.entry(hasher.finish()).or_default();
            if let Some(&at) = same.iter().find(|&&at| self.bodies[at] == body) {
                return at;
            }
            same.push(self.bodies.len());
            self.bodies.push(body);
            self.bodies.len() - 1
        });
        self.replicas.push(replica);
        self.sequences.push(sequence);
        self.nonces.push(nonce);
        self.heads.push(head);
        self.carries.push(carries);
        self.tails.push(tail);
    }

    /// Writes the bodies, then the messages that carry them.
    async fn write(self, conn: &mut Conn) -> Result<(), Error> {
        let count = i64::try_from(self.bodies.len())
            .map_err(|_| Error::Misuse("more bodies than a sequence holds".into()))?;
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT nextval(pg_get_serial_sequence('sync.bodies', 'id')) FROM generate_series(1, $1)",
        )
        .bind(count)
        .fetch_all(&mut *conn)
        .await?;
        sqlx::query(
            "INSERT INTO sync.bodies (id, bytes) SELECT * FROM unnest($1::int8[], $2::bytea[])",
        )
        .bind(&ids)
        .bind(&self.bodies)
        .execute(&mut *conn)
        .await?;
        let carries: Vec<Option<i64>> =
            self.carries.iter().map(|at| at.map(|at| ids[at])).collect();
        sqlx::query(
            "INSERT INTO sync.outbox (replica_id, sequence, nonce, head, body, tail, snapshot, size) \
             SELECT * FROM unnest($1::uuid[], $2::int8[], $3::int8[], $4::bytea[], $5::int8[], \
                                  $6::bytea[], $7::boolean[], $8::int8[])",
        )
        .bind(&self.replicas)
        .bind(&self.sequences)
        .bind(&self.nonces)
        .bind(&self.heads)
        .bind(&carries)
        .bind(&self.tails)
        .bind(&self.snapshots)
        .bind(&self.sizes)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }
}

/// A replica whose outbox outgrew its bound, and how sending to it stands.
#[derive(sqlx::FromRow)]
struct Over {
    replica_id: Uuid,
    failing: bool,
    /// Whether it is its turn, or it lost it: `None`, it had none.
    turn: Option<bool>,
    /// Whether it has not confirmed something it was sent.
    ahead: bool,
}

/// Why messages leave an outbox.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// A provisioning sends whole what they carried.
    Replaced,
    /// The transport took them — `counted` until their replica confirms
    /// them, by a relay that sends in turns.
    Taken { counted: bool },
}

/// Drops the messages of `replicas` up to `through` from their outboxes, and
/// every body no message left carries; records them sent when the transport
/// took them — in one statement, so a message it took is never left out of
/// when the replica was last sent to, nor of what it has to confirm. A
/// replica that waited for a turn with what is replaced, or whose turn it
/// was, keeps its place (`sync.chains.waiting_since`) until it is sent
/// something: the place of one in its turn is when that came, behind those
/// that waited by then.
pub(crate) async fn drop_outbox(
    conn: &mut Conn,
    replicas: &[Uuid],
    through: i64,
    why: Dropped,
) -> Result<(), Error> {
    // What a message it drops shares with one it keeps stays: the
    // statement sees the outbox as it was before it.
    sqlx::query(
        "WITH gone AS (DELETE FROM sync.outbox WHERE replica_id = ANY($1) AND sequence <= $2 \
                        RETURNING replica_id, sequence, size, body, written_at), \
              waits AS (UPDATE sync.chains c \
                           SET waiting_since = CASE WHEN NOT $3 THEN least(c.waiting_since, g.since) END \
                          FROM (SELECT o.replica_id, CASE WHEN t.replica_id IS NULL THEN min(o.written_at) \
                                                          ELSE coalesce(t.lapsed_at, t.taken_at) END AS since \
                                  FROM gone o LEFT JOIN sync.turns t USING (replica_id) \
                                 GROUP BY o.replica_id, t.replica_id) g \
                         WHERE c.replica_id = g.replica_id AND (NOT $3 OR c.waiting_since IS NOT NULL)), \
              ahead AS (INSERT INTO sync.sent (replica_id, sequence, size) \
                        SELECT replica_id, sequence, size FROM gone WHERE $4 ON CONFLICT DO NOTHING), \
              sent AS (INSERT INTO sync.replicas (replica_id, last_sent_at) \
                       SELECT r, now() FROM unnest($1::uuid[]) AS r WHERE $3 \
                       ON CONFLICT (replica_id) DO UPDATE SET last_sent_at = now()) \
         DELETE FROM sync.bodies b WHERE b.id IN (SELECT body FROM gone) \
            AND NOT EXISTS (SELECT 1 FROM sync.outbox o WHERE o.body = b.id \
                              AND NOT (o.replica_id = ANY($1) AND o.sequence <= $2))",
    )
    .bind(replicas)
    .bind(through)
    .bind(why != Dropped::Replaced)
    .bind(why == Dropped::Taken { counted: true })
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Drops every body no message in an outbox carries: what a statement that
/// dropped the last message carrying one could not see go — another
/// replica's, dropped at the same time — or a replica forgotten.
pub(crate) async fn sweep_bodies(conn: &mut Conn) -> Result<(), Error> {
    sqlx::query(
        "DELETE FROM sync.bodies b WHERE NOT EXISTS (SELECT 1 FROM sync.outbox o WHERE o.body = b.id)",
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Where a message stands in its replica's chain, and the seal on it.
struct Place {
    sequence: u64,
    epoch: String,
    nonce: u64,
    previous: (u64, u64),
    mac: Vec<u8>,
}

impl Place {
    /// Writes itself into `body`'s fields, a `Down` or an `EndSnapshot`.
    fn stamp(self, body: &mut Body) {
        let Place {
            sequence,
            epoch,
            nonce,
            previous: (previous, previous_nonce),
            mac,
        } = self;
        match body {
            Body::Down(m) => {
                (m.sequence, m.epoch, m.nonce, m.mac) = (sequence, epoch, nonce, mac);
                (m.previous, m.previous_nonce) = (previous, previous_nonce);
            }
            Body::EndSnapshot(m) => {
                (m.sequence, m.epoch, m.nonce, m.mac) = (sequence, epoch, nonce, mac);
                (m.previous, m.previous_nonce) = (previous, previous_nonce);
            }
            Body::Filed(_) => {}
        }
    }
}

/// Drops `replica`'s outbox and forgets what it holds, and provisions it
/// again from scratch — with an alarm, for `why`: what it was owed is sent
/// whole instead.
async fn collapse(conn: &mut Conn, replica: Uuid, why: &str) -> Result<(), Error> {
    tracing::error!(%replica, why, "sync ALARM: a replica's messages dropped — it is provisioned again");
    drop_outbox(conn, &[replica], i64::MAX, Dropped::Replaced).await?;
    for sql in [
        "DELETE FROM sync.held WHERE replica_id = $1",
        "DELETE FROM sync.gone WHERE replica_id = $1",
    ] {
        sqlx::query(sql).bind(replica).execute(&mut *conn).await?;
    }
    sqlx::query(
        "INSERT INTO sync.chains (replica_id, dropped, dropped_at) VALUES ($1, $2, now()) \
         ON CONFLICT (replica_id) DO UPDATE SET last_sequence = NULL, last_nonce = NULL, \
           snapshot_sequence = NULL, snapshot_end = NULL, dropped = EXCLUDED.dropped, \
           dropped_at = now()",
    )
    .bind(replica)
    .bind(stored(why))
    .execute(&mut *conn)
    .await?;
    resync(conn, replica).await?;
    Ok(())
}

/// Text as the database stores it: `text` takes no NUL, which a replica, a
/// transport or a host may put in a string the engine keeps; and no more
/// than 4 KiB of it, however long what a replica says.
pub(crate) fn stored(text: &str) -> String {
    const STORED: usize = 4 << 10;
    let mut end = text.len().min(STORED);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].replace('\0', "\u{FFFD}")
}

/// Notes `replica`'s provisioning from scratch, unless one is pending
/// already: it is sent everything it should hold, and lets go of the rest.
/// Answers whether it was noted now.
pub(crate) async fn resync(conn: &mut Conn, replica: Uuid) -> Result<bool, Error> {
    let noted = sqlx::query(&crate::plan::resync_sql(
        "SELECT $1::uuid, (SELECT partition_id FROM sync.replicas WHERE replica_id = $1)",
    ))
    .bind(replica)
    .execute(&mut *conn)
    .await?;
    Ok(noted.rows_affected() > 0)
}

/// Sets `unsent` aside: each row stays owed to its replica until a retry
/// gets it there. The replica keeps whatever version of it it had.
async fn quarantine(conn: &mut Conn, unsent: &[Unsent]) -> Result<(), Error> {
    let Some(first) = unsent.first() else {
        return Ok(());
    };
    tracing::error!(
        rows = unsent.len(),
        replica = %first.replica,
        table = first.table,
        key = first.key,
        reason = first.reason,
        "sync: rows quarantined for replicas, the first of them named — fix the cause and they go on the next retry"
    );
    let mut rows = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for row in unsent {
        rows.0.push(row.replica);
        rows.1.push(row.table);
        rows.2.push(row.key.as_str());
        rows.3.push(stored(&row.reason));
    }
    sqlx::query(
        "INSERT INTO sync.quarantine AS q (replica_id, relation, row_key, cause, reason) \
         SELECT r, t, k, 'server', w FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[]) AS u(r, t, k, w) \
         ON CONFLICT (replica_id, relation, row_key) DO UPDATE SET cause = EXCLUDED.cause, \
           reason = EXCLUDED.reason, last_at = now(), attempts = q.attempts + 1, carried = NULL",
    )
    .bind(&rows.0)
    .bind(&rows.1)
    .bind(&rows.2)
    .bind(&rows.3)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Sums up the counts kept of what each replica confirmed (`sync.tally`):
/// one row a table for all of it, and one for each message on its way. What
/// a pass or a filing adds meanwhile is summed up the next time. Answers how
/// many rows went.
pub(crate) async fn sum_up(conn: &mut Conn) -> Result<u64, Error> {
    let done = sqlx::query(
        "WITH t AS (SELECT t.id, t.replica_id, t.relation, \
                           CASE WHEN r.applied_epoch = e.epoch AND t.sequence <= r.applied_sequence \
                                THEN 0 ELSE t.sequence END AS bucket \
                      FROM sync.tally t CROSS JOIN sync.epoch e \
                      LEFT JOIN sync.replicas r USING (replica_id)), \
              many AS (SELECT replica_id, relation, bucket, array_agg(id) AS ids FROM t \
                        GROUP BY 1, 2, 3 HAVING count(*) > 1), \
              gone AS (DELETE FROM sync.tally t USING many m WHERE t.id = ANY(m.ids) \
                       RETURNING t.*, m.bucket) \
         INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone) \
         SELECT replica_id, relation, max(sequence), sum(held), sum(referenced), sum(gone) \
           FROM gone GROUP BY replica_id, relation, bucket \
         HAVING sum(held) <> 0 OR sum(referenced) <> 0 OR sum(gone) <> 0",
    )
    .execute(&mut *conn)
    .await?;
    Ok(done.rows_affected())
}

/// Lets the parked notes be planned again; answers how many. For when the
/// relay starts — after a deploy, which may have fixed what they failed on —
/// and on a timer.
pub(crate) async fn unpark(conn: &mut Conn) -> Result<u64, Error> {
    let done = sqlx::query("UPDATE sync.notes SET parked_at = NULL WHERE parked_at IS NOT NULL")
        .execute(&mut *conn)
        .await?;
    Ok(done.rows_affected())
}

/// Notes every quarantined row again, unless such a note is pending; answers
/// how many. A retry, no change: every replica holding a version of the row
/// holds it as it is, so it goes only where it is missing — where it was set
/// aside. When it gets there, it leaves the quarantine.
pub(crate) async fn retry_quarantine(conn: &mut Conn) -> Result<u64, Error> {
    let done = sqlx::query(
        "INSERT INTO sync.notes (kind, relation, row_key) \
         SELECT DISTINCT 'retry', q.relation, q.row_key FROM sync.quarantine q \
          WHERE NOT EXISTS (SELECT 1 FROM sync.notes n \
                             WHERE n.done_at IS NULL AND n.kind = 'retry' \
                               AND n.relation = q.relation AND n.row_key = q.row_key)",
    )
    .execute(&mut *conn)
    .await?;
    Ok(done.rows_affected())
}

/// Whether a replica of `sync.replicas` as `r`, chained as `sync.chains`
/// as `c`, has a message it has not said it applied: one written for it in
/// this epoch past the last it confirmed. Read from what each writer
/// records of its own — the relay its chain, a filing what was confirmed —
/// never from a flag the two would race to set. What the status shows and
/// what heals a silent replica ask this one question.
pub(crate) const UNCONFIRMED: &str = "(c.last_sequence IS NOT NULL \
     AND (r.applied_epoch IS DISTINCT FROM (SELECT epoch FROM sync.epoch) \
          OR coalesce(r.applied_sequence, 0) < c.last_sequence))";

/// Provisions again every live replica that has left a message unconfirmed
/// — the last written for it, or, of a relay that sends in turns, one that
/// holds up the rest — with nothing sent to it, and nothing confirmed by it,
/// for `after`, and no send to it failing or waiting: a transport that lost
/// the last messages it was sent leaves nothing else to bring them back,
/// since nothing newer goes to it while nothing changes. While it stays
/// silent, the next time waits twice as long as the last, up to 32 times
/// `after`, so a replica that is merely away is not sent everything over and
/// over; one that caught up since waits `after` again. One to be provisioned
/// by adoption is left be: its provisioning is pending, and sends whole what
/// it did not confirm. Answers how many.
pub(crate) async fn heal(conn: &mut Conn, engine: &Engine, after: Duration) -> Result<u64, Error> {
    let healed: i64 = sqlx::query_scalar(&format!(
        "WITH silent AS ( \
             SELECT r.replica_id AS id, s.partition FROM sync.replicas r \
               JOIN sync.chains c USING (replica_id) \
               JOIN {} ON s.id = r.replica_id CROSS JOIN sync.epoch e \
              WHERE {UNCONFIRMED} AND r.failures = 0 AND r.adopting IS NULL \
                AND (NOT EXISTS (SELECT 1 FROM sync.outbox o WHERE o.replica_id = r.replica_id) \
                     OR EXISTS (SELECT 1 FROM sync.sent s WHERE s.replica_id = r.replica_id AND {AHEAD})) \
                AND greatest(r.last_sent_at, r.applied_at) \
                    < now() - make_interval(secs => $1 * power(2, least(r.heals, 5)))), \
         noted AS ({} RETURNING replica_id), \
         counted AS (UPDATE sync.replicas r SET heals = r.heals + 1 FROM noted n \
                      WHERE r.replica_id = n.replica_id) \
         SELECT count(*) FROM noted",
        engine.replicas_sql(),
        crate::plan::resync_sql("SELECT id, partition FROM silent")
    ))
    .bind(after.as_secs_f64())
    .fetch_one(&mut *conn)
    .await?;
    Ok(u64::try_from(healed).unwrap_or_default())
}

#[cfg(test)]
#[path = "relay_tests.rs"]
mod tests;

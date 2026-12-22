//! A replica as PROTOCOL.md says one behaves, and a transport that keeps
//! each replica's messages in a queue of its own: the other half of the
//! system the relay's tests drive. Written from the protocol, not from the
//! engine's replica (the other build): where the two disagree, one of them
//! breaks the protocol, and the conformance suite says which.

#[cfg(any(feature = "postgres", feature = "testkit"))]
use crate::envelope::Rejected;
use crate::envelope::{Body, ToReplica, Up};
use prost::Message as _;
use std::collections::{BTreeMap, BTreeSet};
#[cfg(all(test, feature = "postgres"))]
use {
    crate::fixtures::Walk, crate::relay::Transport, crate::Error, std::collections::VecDeque,
    std::future::Future, std::sync::Mutex, uuid::Uuid,
};

/// A row, by its table and its key's text.
pub(crate) type Row = (String, String);

/// A row, with the bytes that carried it.
type Carried = (Row, Vec<u8>);

/// What a replica's data is: which rows it refuses to take, and which rows
/// each points at.
pub(crate) struct Rules {
    /// Whether the replica's database refuses this row of `table`.
    pub(crate) refuses: fn(&str, &[u8]) -> bool,
    /// Whether it refuses to let this row of `table` go, as it holds it.
    pub(crate) keeps: fn(&str, &[u8]) -> bool,
    /// The rows a row of `table` points at.
    pub(crate) parents: fn(&str, &[u8]) -> Vec<Row>,
    /// Whether rows of `table` can be retired (4.3).
    pub(crate) retires: fn(&str) -> bool,
    /// The key a row of `table` holds, read off the row: `None` takes the
    /// key beside it on trust.
    pub(crate) key: fn(&str, &[u8]) -> Option<String>,
    /// Whether the replica holds `table` from the server: rows of any other
    /// are rejected, and their deletes ignored (4.1).
    pub(crate) holds: fn(&str) -> bool,
    /// The value of a row of `table` no other row of it may hold.
    pub(crate) unique: fn(&str, &[u8]) -> Option<String>,
    /// Whether the database refuses, as it writes it, a row whose parents
    /// it does not hold: off, the model takes it, for a test to see that
    /// no server sends one.
    pub(crate) checked: bool,
}

impl Rules {
    /// A replica that takes everything, of rows that point at nothing.
    pub(crate) const ANY: Rules = Rules {
        refuses: |_, _| false,
        keeps: |_, _| false,
        parents: |_, _| Vec::new(),
        retires: |_| false,
        key: |_, _| None,
        holds: |_| true,
        unique: |_, _| None,
        checked: false,
    };
}

/// A row the replica could not take or let go of, until it does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rejection {
    pub(crate) reason: String,
    pub(crate) epoch: String,
    pub(crate) sequence: u64,
    pub(crate) reported: bool,
    /// A row of its own it deleted, not taken while the delete is on its
    /// way (4.1).
    pub(crate) held_back: bool,
}

/// The snapshot in progress: the message that began it, and what it named.
#[derive(Clone, Debug, Default)]
struct Snapshot {
    id: String,
    began: u64,
    named: BTreeSet<Row>,
}

/// What a row kept is found by in the system a replica adopts from: its
/// identity, or — named by its key alone — its key's text.
fn found_by(row: &Row, identity: &[u8]) -> (String, Vec<u8>) {
    let by = match identity.is_empty() {
        true => row.1.as_bytes().to_vec(),
        false => identity.to_vec(),
    };
    (row.0.clone(), by)
}

/// What a message did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Received {
    Applied,
    Ended,
    Filed,
    Already,
    Gap,
    Malformed,
    /// Of a later protocol: not acted on, nor acknowledged, until the
    /// replica is updated (4.0).
    Waits,
}

impl Received {
    /// What the corpora call it.
    #[cfg(test)]
    pub(crate) fn outcome(&self) -> &'static str {
        match self {
            Received::Applied => "applied",
            Received::Ended => "ended",
            Received::Filed => "filed",
            Received::Already => "already",
            Received::Gap => "gap",
            Received::Malformed => "malformed",
            Received::Waits => "waits",
        }
    }
}

/// One replica: what it holds, and what it has to tell the server.
#[derive(Clone, Debug, Default)]
pub(crate) struct Model {
    /// Every row it holds, as the bytes that carried it.
    pub(crate) rows: BTreeMap<Row, Vec<u8>>,
    /// The last message it applied, and from which epoch.
    pub(crate) applied: Option<(String, u64)>,
    /// That message's nonce and seal, given back with it.
    nonce: u64,
    mac: Vec<u8>,
    /// The last one the server heard of.
    acknowledged: Option<(String, u64)>,
    snapshot: Option<Snapshot>,
    /// The newest message it could not follow, while it waits for a
    /// snapshot to begin; 0 when it missed none.
    pub(crate) gap: u64,
    /// The gap the server was last told of.
    gap_told: u64,
    pub(crate) rejections: BTreeMap<Row, Rejection>,
    /// Rows a row of its own points at, in a table with nothing to retire
    /// them by: it cannot let them go.
    pub(crate) pinned: BTreeSet<Row>,
    /// Rows a row of its own points at by their unique value: a message
    /// that leaves no row holding that value refuses the row that changed
    /// it — the database's key, checked at commit, finds it — and is
    /// applied again with it refused.
    pub(crate) anchored: BTreeSet<Row>,
    /// Rows the message being applied again refuses before they are tried.
    refusing: BTreeSet<Row>,
    /// Rows a row of its own points at, in a table it retires by: let go
    /// of, they are retired — kept, and out of what it holds.
    pub(crate) retiring: BTreeSet<Row>,
    /// Rows it retired, as the bytes that carried them: sent again, they
    /// are live again; let go of again, they go, or are refused.
    pub(crate) retired: BTreeMap<Row, Vec<u8>>,
    /// Rows of its own it deleted, of a table keyed by it, whose deletes
    /// the server has not filed, each with the upload that last carried
    /// its delete: not taken again meanwhile, but reported held back (4.1),
    /// until the answer to that upload (4.4).
    pub(crate) deleted: BTreeMap<Row, Option<u64>>,
    /// What the last message it applied took, per table entry: the keys of
    /// the rows it holds from it.
    pub(crate) taken: Vec<(String, Vec<String>)>,
    /// A replica that applies through another system's services, adopting
    /// what that system has (Appendix B): a row kept that it does not hold
    /// it adopts, as its identity says, rather than rejects.
    pub(crate) adopting: bool,
    /// The rows it adopted and has not been sent since: what it holds of
    /// each is the identity it was named by.
    pub(crate) adopted: BTreeSet<Row>,
    /// What the other system lacks, of a replica adopting: each row by its
    /// table and what it is found by — its identity, or its key's text when
    /// it is named by its key alone. A row kept that it lacks is rejected,
    /// to be sent whole.
    pub(crate) lacks: BTreeSet<(String, Vec<u8>)>,
}

/// The largest number a server sends: 2^63 - 1.
const MOST: u64 = i64::MAX as u64;

/// Where a message stands in the server's chain.
struct Place {
    epoch: String,
    sequence: u64,
    nonce: u64,
    previous: u64,
    previous_nonce: u64,
    mac: Vec<u8>,
    snapshot_id: String,
}

impl Model {
    /// A replica that applies through another system's services, adopting
    /// what that system has (Appendix B), holding nothing yet.
    pub(crate) fn adopting() -> Self {
        Model {
            adopting: true,
            ..Model::default()
        }
    }

    /// `bytes` from the server, applied as section 4 says, in one step: the
    /// transport is acknowledged once this returns.
    pub(crate) fn receive(&mut self, bytes: &[u8], rules: &Rules) -> Received {
        let before = self.clone();
        let Ok(message) = ToReplica::decode(bytes) else {
            return Received::Malformed;
        };
        if message.protocol > crate::envelope::PROTOCOL {
            return Received::Waits;
        }
        if message.protocol == 0 {
            return Received::Malformed;
        }
        let Some(body) = message.body else {
            return Received::Malformed;
        };
        // More than a message carries, as a replica takes them by default.
        let most = crate::envelope::Limits::default().rows();
        let (rows, entries) = match &body {
            Body::Down(d) => (
                d.tables
                    .iter()
                    .map(|t| t.upserts.len() + t.deletes.len() + t.kept.len())
                    .sum(),
                d.tables.len(),
            ),
            Body::EndSnapshot(e) => (0, e.tables.len()),
            Body::Filed(f) => (0, f.uploads.len()),
        };
        if rows > most || entries > most {
            return Received::Malformed;
        }
        let (place, ends) = match &body {
            Body::Filed(f) => {
                self.deleted
                    .retain(|_, carried| !carried.is_some_and(|n| f.uploads.contains(&n)));
                self.collect(rules);
                return Received::Filed;
            }
            Body::Down(d) => {
                if d.tables.iter().any(|t| t.keys.len() != t.upserts.len()) {
                    return Received::Malformed;
                }
                let place = Place {
                    epoch: d.epoch.clone(),
                    sequence: d.sequence,
                    nonce: d.nonce,
                    previous: d.previous,
                    previous_nonce: d.previous_nonce,
                    mac: d.mac.clone(),
                    snapshot_id: d.snapshot_id.clone(),
                };
                (place, false)
            }
            Body::EndSnapshot(e) => {
                let place = Place {
                    epoch: e.epoch.clone(),
                    sequence: e.sequence,
                    nonce: e.nonce,
                    previous: e.previous,
                    previous_nonce: e.previous_nonce,
                    mac: e.mac.clone(),
                    snapshot_id: e.snapshot_id.clone(),
                };
                (place, true)
            }
        };
        // Numbers no server sends (4.1).
        let Ok(epoch) = uuid::Uuid::parse_str(&place.epoch).map(|e| e.to_string()) else {
            return Received::Malformed;
        };
        if !place.snapshot_id.is_empty() && uuid::Uuid::parse_str(&place.snapshot_id).is_err() {
            return Received::Malformed;
        }
        let sequence = place.sequence;
        if !(1..=MOST).contains(&sequence)
            || place.previous >= sequence
            || !(1..=MOST).contains(&place.nonce)
            || place.previous_nonce > MOST
            || (place.previous == 0) != (place.previous_nonce == 0)
            || (place.previous == 0 && place.snapshot_id.is_empty())
            || place.mac.len() != 16
        {
            return Received::Malformed;
        }
        if let Some((e, s)) = &self.applied {
            if *e == epoch && sequence <= *s {
                // The server may have lost what it was told: say it again.
                self.acknowledged = None;
                return Received::Already;
            }
        }
        if place.previous == 0 {
            self.snapshot = Some(Snapshot {
                id: place.snapshot_id.clone(),
                began: sequence,
                named: BTreeSet::new(),
            });
            (self.gap, self.gap_told) = (0, 0);
        } else {
            let follows = self.gap == 0
                && self.applied == Some((epoch.clone(), place.previous))
                && self.nonce == place.previous_nonce;
            if !follows {
                self.gap = self.gap.max(sequence);
                return Received::Gap;
            }
            let named = (!place.snapshot_id.is_empty() || ends).then_some(&place.snapshot_id);
            if named != self.snapshot.as_ref().map(|s| &s.id) {
                return Received::Malformed;
            }
        }
        self.applied = Some((epoch, sequence));
        (self.nonce, self.mac) = (place.nonce, place.mac);
        match body {
            Body::Filed(_) => Received::Filed,
            Body::Down(down) => {
                let naming = !down.snapshot_id.is_empty();
                self.taken.clear();
                // Per table held, the rows it is yet to take.
                let mut pending: Vec<(usize, Vec<Carried>)> = Vec::new();
                for table in down.tables {
                    let holds = (rules.holds)(&table.table);
                    if holds {
                        let gone: Vec<Row> = table
                            .deletes
                            .iter()
                            .map(|key| (table.table.clone(), key.parts.join("|")))
                            .collect();
                        // Refused earlier in the message, and let go of or
                        // sent again now.
                        let again: Vec<Row> = table
                            .keys
                            .iter()
                            .map(|key| (table.table.clone(), key.parts.join("|")))
                            .collect();
                        for (_, rows) in &mut pending {
                            rows.retain(|(row, _)| !gone.contains(row) && !again.contains(row));
                        }
                        self.let_go(gone, sequence, rules);
                    }
                    let mut rows = Vec::new();
                    // A key twice in a part: the last row beside it is the one.
                    let last: BTreeMap<String, usize> = table
                        .keys
                        .iter()
                        .enumerate()
                        .map(|(at, key)| (key.parts.join("|"), at))
                        .collect();
                    for (at, (bytes, key)) in table.upserts.iter().zip(&table.keys).enumerate() {
                        let row = (table.table.clone(), key.parts.join("|"));
                        if last[&row.1] != at {
                            continue;
                        }
                        if self.deleted.contains_key(&row) {
                            self.reject(row, "held back", sequence, true);
                            continue;
                        }
                        if naming {
                            if let Some(snapshot) = &mut self.snapshot {
                                snapshot.named.insert(row.clone());
                            }
                        }
                        let beside =
                            (rules.key)(&table.table, bytes).is_some_and(|own| own != row.1);
                        // Of a table it does not know, named or keyed longer
                        // than it keeps: logged, not kept (6).
                        if !holds && (row.0.len() > 512 || row.1.len() > 512) {
                            continue;
                        }
                        if !holds
                            || beside
                            || (rules.refuses)(&table.table, bytes)
                            || self.refusing.contains(&row)
                        {
                            self.reject(row, "refused", sequence, false);
                        } else {
                            rows.push((row, bytes.clone()));
                        }
                    }
                    // Kept as it holds them (4.2): named, and those it
                    // does not hold — or holds otherwise than the server
                    // sent them — adopted by their identity, or rejected
                    // for the server to send them whole.
                    for kept in table.kept.iter().filter(|_| holds) {
                        let key = kept.key.as_ref().map(|k| k.parts.join("|"));
                        let row = (table.table.clone(), key.unwrap_or_default());
                        if naming {
                            if let Some(snapshot) = &mut self.snapshot {
                                snapshot.named.insert(row.clone());
                            }
                        }
                        if self.rows.contains_key(&row) && !self.rejections.contains_key(&row) {
                            continue;
                        }
                        if self.deleted.contains_key(&row) {
                            self.reject(row, "held back", sequence, true);
                        } else if self.adopting
                            && !self.lacks.contains(&found_by(&row, &kept.identity))
                        {
                            self.rejections.remove(&row);
                            self.adopted.insert(row.clone());
                            self.rows.insert(row, kept.identity.clone());
                        } else {
                            self.reject(row, "not held", sequence, false);
                        }
                    }
                    if holds {
                        self.taken.push((table.table, Vec::new()));
                        let entry = self.taken.len() - 1;
                        while self.take(entry, &mut rows, rules) {}
                        pending.push((entry, rows));
                    }
                }
                // One refused for what the replica holds is tried again —
                // once the rest of its part is in, and once the whole
                // message is — while that takes one more.
                while pending.iter_mut().fold(false, |took, (entry, rows)| {
                    self.take(*entry, rows, rules) || took
                }) {}
                for (row, _) in pending.into_iter().flat_map(|(_, rows)| rows) {
                    self.reject(row, "refused", sequence, false);
                }
                let broken: BTreeSet<Row> = before
                    .anchored
                    .iter()
                    .filter_map(|row| {
                        let value = (rules.unique)(&row.0, before.rows.get(row)?)?;
                        let held = self.rows.iter().any(|(other, bytes)| {
                            other.0 == row.0
                                && (rules.unique)(&other.0, bytes) == Some(value.clone())
                        });
                        (!held).then(|| row.clone())
                    })
                    .collect();
                if !broken.is_empty() {
                    let refusing = before.refusing.union(&broken).cloned().collect();
                    *self = before;
                    self.refusing = refusing;
                    let received = self.receive(bytes, rules);
                    self.refusing.clear();
                    return received;
                }
                self.collect(rules);
                Received::Applied
            }
            Body::EndSnapshot(end) => {
                let snapshot = self.snapshot.take().expect("in progress, or malformed");
                for table in end.tables.iter().rev() {
                    let epoch = self.applied.as_ref().map(|(e, _)| e.clone());
                    self.rejections.retain(|(t, _), r| {
                        t != table
                            || (Some(&r.epoch) == epoch.as_ref() && r.sequence >= snapshot.began)
                    });
                    let stale: Vec<Row> = self
                        .rows
                        .keys()
                        .chain(self.retired.keys())
                        .filter(|row| row.0 == *table && !snapshot.named.contains(*row))
                        .cloned()
                        .collect();
                    self.let_go(stale, sequence, rules);
                }
                // No snapshot names a table it does not hold from the
                // server: one of a new epoch clears what one gone refused.
                let epoch = self.applied.as_ref().map(|(e, _)| e.clone());
                self.rejections
                    .retain(|(t, _), r| (rules.holds)(t) || Some(&r.epoch) == epoch.as_ref());
                self.collect(rules);
                Received::Ended
            }
        }
    }

    /// Takes what of `rows` fits, as the table entry `entry` of the last
    /// message, leaving the rest: answers whether it took any.
    fn take(&mut self, entry: usize, rows: &mut Vec<Carried>, rules: &Rules) -> bool {
        let mut took = false;
        for (row, bytes) in std::mem::take(rows) {
            if !self.fits(&row, &bytes, rules) {
                rows.push((row, bytes));
                continue;
            }
            took = true;
            self.rejections.remove(&row);
            self.taken[entry].1.push(row.1.clone());
            self.retired.remove(&row);
            self.adopted.remove(&row);
            self.rows.insert(row, bytes);
        }
        took
    }

    /// Whether the database takes `row` as it stands: no other live row
    /// holds its unique value — a retired one keeps it only for what points
    /// at it — and — where it checks them — it holds what the row
    /// points at, or the row points at itself.
    fn fits(&self, row: &Row, bytes: &[u8], rules: &Rules) -> bool {
        let present =
            |p: &Row| p == row || self.rows.contains_key(p) || self.retired.contains_key(p);
        if rules.checked && !(rules.parents)(&row.0, bytes).iter().all(present) {
            return false;
        }
        let Some(value) = (rules.unique)(&row.0, bytes) else {
            return true;
        };
        !self.rows.iter().any(|(other, b)| {
            other.0 == row.0 && other != row && (rules.unique)(&other.0, b).as_ref() == Some(&value)
        })
    }

    /// Lets go of `rows`, together (4.1): one that a row staying for the
    /// replica points at — a row of its own, or one it retired — is retired
    /// where its table can be, and otherwise kept, rejected; and so in turn
    /// is what a row retired so points at among them. The rest go, but one
    /// the database refuses — kept by a trigger, or pointed at by a row of
    /// the server's that stays — which is kept, rejected.
    fn let_go(&mut self, rows: Vec<Row>, sequence: u64, rules: &Rules) {
        for row in self.letting_go(rows, rules) {
            self.reject(row, "pointed at", sequence, false);
        }
    }

    /// Lets go of the rows it retired that nothing keeps any more, as it
    /// would let go of them on a delete (4.3) — after every message it
    /// applies — and says nothing of one it cannot.
    pub(crate) fn collect(&mut self, rules: &Rules) {
        let retired: Vec<Row> = self.retired.keys().cloned().collect();
        let rejected = self.rejections.clone();
        self.letting_go(retired, rules);
        self.rejections = rejected;
    }

    /// What [`Model::let_go`] does but reject: answers the rows it could
    /// not let go of.
    fn letting_go(&mut self, rows: Vec<Row>, rules: &Rules) -> Vec<Row> {
        let asked: BTreeSet<Row> = rows.into_iter().collect();
        let held: BTreeSet<Row> = asked
            .iter()
            .filter(|row| self.rows.contains_key(*row) || self.retired.contains_key(*row))
            .cloned()
            .collect();
        for row in asked.difference(&held) {
            self.rejections.remove(row);
        }
        // Rows kept for the replica: retired, or — where their table cannot
        // be — kept as they are.
        let mut retiring: BTreeSet<Row> = held
            .iter()
            .filter(|row| self.retiring.contains(*row))
            .cloned()
            .collect();
        let mut kept = BTreeSet::new();
        loop {
            let more: BTreeSet<Row> = self
                .retired
                .iter()
                .filter(|(row, _)| !asked.contains(*row) || retiring.contains(*row))
                .chain(self.rows.iter().filter(|(row, _)| retiring.contains(*row)))
                .flat_map(|(row, bytes)| (rules.parents)(&row.0, bytes))
                .filter(|parent| {
                    held.contains(parent) && !retiring.contains(parent) && !kept.contains(parent)
                })
                .collect();
            if more.is_empty() {
                break;
            }
            let (retire, keep): (Vec<Row>, Vec<Row>) =
                more.into_iter().partition(|row| (rules.retires)(&row.0));
            retiring.extend(retire);
            kept.extend(keep);
        }
        let mut going: BTreeSet<Row> = held
            .iter()
            .filter(|row| {
                let keeps = self
                    .rows
                    .get(*row)
                    .or_else(|| self.retired.get(*row))
                    .is_some_and(|bytes| (rules.keeps)(&row.0, bytes));
                !retiring.contains(*row)
                    && !kept.contains(*row)
                    && !self.pinned.contains(*row)
                    && !keeps
            })
            .cloned()
            .collect();
        // What stays — live, or retired — refuses to let go what it points
        // at.
        loop {
            let refused: BTreeSet<Row> = self
                .rows
                .iter()
                .chain(&self.retired)
                .filter(|(row, _)| !going.contains(*row) && !retiring.contains(*row))
                .flat_map(|(row, bytes)| (rules.parents)(&row.0, bytes))
                .filter(|parent| going.contains(parent))
                .collect();
            if refused.is_empty() {
                break;
            }
            going.retain(|row| !refused.contains(row));
        }
        let mut refused = Vec::new();
        for row in held {
            if retiring.contains(&row) {
                if let Some(bytes) = self.rows.remove(&row) {
                    self.retired.insert(row.clone(), bytes);
                }
                self.rejections.remove(&row);
            } else if going.contains(&row) {
                self.rows.remove(&row);
                self.retired.remove(&row);
                self.rejections.remove(&row);
            } else {
                refused.push(row);
            }
        }
        refused
    }

    fn reject(&mut self, row: Row, reason: &str, sequence: u64, held_back: bool) {
        let epoch = self
            .applied
            .as_ref()
            .map(|(e, _)| e.clone())
            .unwrap_or_default();
        self.rejections.insert(
            row,
            Rejection {
                reason: reason.to_owned(),
                epoch,
                sequence,
                reported: false,
                held_back,
            },
        );
    }

    /// What it has to tell the server on its first lane: its rejections not
    /// reported yet, and the last message it applied when the server has not
    /// heard of it — never before every rejection of it is reported, which
    /// one `Up` here always does — or always, while it has a gap to say.
    /// `None` when it has nothing to say.
    #[cfg(any(feature = "postgres", feature = "testkit"))]
    pub(crate) fn up(&self) -> Option<Up> {
        let rejected: Vec<Rejected> = self
            .rejections
            .iter()
            .filter(|(_, r)| !r.reported)
            .filter(|(_, r)| self.applied.as_ref().is_some_and(|(e, _)| *e == r.epoch))
            .map(|((table, key), r)| Rejected {
                table: table.clone(),
                key: Some(crate::envelope::Key {
                    parts: key.split('|').map(str::to_owned).collect(),
                }),
                reason: r.reason.clone(),
                epoch: r.epoch.clone(),
                sequence: r.sequence,
                held_back: r.held_back,
            })
            .collect();
        let mut up = Up {
            protocol: crate::envelope::PROTOCOL,
            rejected,
            gap: self.gap,
            ..Up::default()
        };
        if self.applied != self.acknowledged || self.gap > 0 {
            self.confirm(&mut up);
        }
        let news = self.applied != self.acknowledged || self.gap > self.gap_told;
        (!up.rejected.is_empty() || news).then_some(up)
    }

    /// The last message it applied, as it gives it back to the server.
    fn confirm(&self, up: &mut Up) {
        if let Some((epoch, sequence)) = &self.applied {
            (up.epoch, up.sequence) = (epoch.clone(), *sequence);
            (up.nonce, up.mac) = (self.nonce, self.mac.clone());
        }
    }

    /// What it holds of each of `tables`, with the last message it applied:
    /// the digests a replica reports now and then (PROTOCOL.md section 8),
    /// leaving out the rows it retired or rejected.
    pub(crate) fn digests(&self, tables: &[&str]) -> Up {
        let mut up = Up {
            protocol: crate::envelope::PROTOCOL,
            ..Up::default()
        };
        self.confirm(&mut up);
        for table in tables {
            let keys: Vec<String> = self
                .rows
                .keys()
                .filter(|row| row.0 == *table && !self.rejections.contains_key(*row))
                .map(|(_, key)| key.clone())
                .collect();
            up.digests.push(crate::envelope::Digest {
                table: (*table).to_owned(),
                count: keys.len() as u64,
                fingerprint: crate::envelope::fingerprint(keys),
            });
        }
        up
    }

    /// `up` was made: the deletes of rows of its own it carries go under
    /// its number, forgotten once the server answers it.
    #[cfg(test)]
    pub(crate) fn carried(&mut self, up: &Up) {
        let Some(number) = up.uploads.first() else {
            return;
        };
        for part in &up.tables {
            for key in &part.deletes {
                let row = (part.table.clone(), key.parts.join("|"));
                if let Some(carried) = self.deleted.get_mut(&row) {
                    *carried = Some(*number);
                }
            }
        }
    }

    /// The uplink took `up`.
    #[cfg(any(feature = "postgres", feature = "testkit"))]
    pub(crate) fn delivered(&mut self, up: &Up) {
        for rejected in &up.rejected {
            let key = rejected
                .key
                .as_ref()
                .map(|k| k.parts.join("|"))
                .unwrap_or_default();
            if let Some(r) = self.rejections.get_mut(&(rejected.table.clone(), key)) {
                // Unless refused again since.
                r.reported |= r.sequence == rejected.sequence;
            }
        }
        if up.sequence > 0 {
            self.acknowledged = Some((up.epoch.clone(), up.sequence));
        }
        self.gap_told = self.gap_told.max(up.gap);
    }

    /// Rows it holds that point at a row it neither holds nor refused.
    #[cfg(all(test, feature = "postgres"))]
    pub(crate) fn orphans(&self, rules: &Rules) -> Vec<(Row, Row)> {
        let mut out = Vec::new();
        for ((table, key), bytes) in &self.rows {
            for parent in (rules.parents)(table, bytes) {
                if !self.rows.contains_key(&parent) && !self.rejections.contains_key(&parent) {
                    out.push(((table.clone(), key.clone()), parent));
                }
            }
        }
        out
    }
}

/// What a replica's handler says of a wish (PROTOCOL.md 4.5).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Handled {
    Applied,
    Refused,
    Later,
}

/// A setting row as the model reads it out of the bytes that carry it: its
/// key, its desired value and its version.
#[cfg(test)]
pub(crate) type Read = fn(&str, &[u8]) -> Option<(String, i64, i64)>;

/// A setting row as the model writes it: its table, key, value and version,
/// in the table's encoding.
#[cfg(test)]
pub(crate) type Write = fn(&str, &str, i64, i64) -> Vec<u8>;

/// One wish handed to its handler: the wish's id and version.
#[cfg(test)]
pub(crate) type Handed = (String, u64);

/// A replica's own settings and its answers to the server's wishes, as
/// PROTOCOL.md 4.5 and 7 say a replica keeps them: the other half of a
/// [`Model`], which holds the wishes the server sent among its rows.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct Holder {
    /// Each setting row it holds: its value and its version.
    pub(crate) settings: BTreeMap<Row, (i64, i64)>,
    /// Its answer to each wish, by the wish's id: the version it answers,
    /// the outcome, why.
    pub(crate) answers: BTreeMap<String, (u64, String, String)>,
    /// What it wrote that the server has not filed — setting rows, and
    /// answers as `sync_wishes` rows — each with how many writes it has had.
    noted: BTreeMap<Row, u64>,
    /// The upload that last carried each note, and the writes it carried.
    sent: BTreeMap<Row, (u64, u64)>,
    /// The notes re-stated when a snapshot began, until filed: the server
    /// takes them whatever their version (7).
    restated: BTreeSet<Row>,
    /// Each wish as it was when last answered: the answer goes up as that
    /// row, even once the server let go of the wish (4.3).
    wishes: BTreeMap<String, crate::envelope::Wish>,
}

/// Upload numbers: a fresh one on every send, never repeated — not even by
/// a copy of a replica restored, which section 7's random numbers ensure.
#[cfg(test)]
static UPLOADS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[cfg(test)]
impl Holder {
    fn note(&mut self, row: Row) {
        *self.noted.entry(row).or_default() += 1;
    }

    /// The replica writes a setting row of its own: its value, its version
    /// one on.
    pub(crate) fn write(&mut self, row: &Row, value: i64) {
        let version = self.settings.get(row).map_or(1, |(_, v)| v + 1);
        self.settings.insert(row.clone(), (value, version));
        self.note(row.clone());
    }

    /// A snapshot began: every setting, and every answer to a wish it holds,
    /// is noted again (7).
    pub(crate) fn began(&mut self, model: &Model) {
        let mut rows: Vec<Row> = self.settings.keys().cloned().collect();
        for wish in held_wishes(model) {
            if self.answers.contains_key(&wish.id) {
                rows.push((crate::wish::TABLE.to_owned(), wish.id.clone()));
            }
        }
        for row in rows {
            // Noted afresh: an upload that carried it before files it no more.
            self.sent.remove(&row);
            self.restated.insert(row.clone());
            self.note(row);
        }
    }

    /// `down`, applied: in a snapshot, the rows of a setting the server
    /// records it holding — each it does not hold it notes, as its delete
    /// (4.2).
    pub(crate) fn recorded(&mut self, down: &crate::envelope::Down) {
        if down.snapshot_id.is_empty() {
            return;
        }
        for part in &down.tables {
            for key in &part.recorded {
                let row = (part.table.clone(), key.parts.join("|"));
                if !self.settings.contains_key(&row) {
                    self.note(row);
                }
            }
        }
    }

    /// Every wish it holds and has not answered, or answered `waiting`,
    /// carried out as 4.5 says, each `handle` decides how. Answers the ones
    /// it handed its handler.
    pub(crate) fn carry(
        &mut self,
        model: &Model,
        read: Read,
        mut handle: impl FnMut(&crate::envelope::Wish) -> Handled,
    ) -> Vec<Handed> {
        let mut carried = Vec::new();
        for wish in held_wishes(model) {
            let answered = self.answers.get(&wish.id).cloned();
            if answered.as_ref().is_some_and(|(version, outcome, _)| {
                *version == wish.version && outcome != "waiting"
            }) {
                continue;
            }
            let row = (
                wish.table.clone(),
                wish.key.clone().unwrap_or_default().parts.join("|"),
            );
            let held = self.settings.get(&row).map(|(_, v)| *v);
            let answer = match read(&wish.table, &wish.wanted) {
                None => ("waiting", "unread"),
                Some((key, _, _)) if key != row.1 => ("refused", "another row"),
                Some(_) if held.is_none() => ("waiting", "no such row"),
                Some((_, _, based)) if wish.if_unchanged && held != Some(based) => {
                    ("superseded", "changed here")
                }
                Some((_, value, _)) => {
                    carried.push((wish.id.clone(), wish.version));
                    match handle(&wish) {
                        Handled::Applied => {
                            let (held, version) =
                                self.settings.get_mut(&row).expect("a row it holds");
                            *held = value;
                            *version += 1;
                            self.note(row.clone());
                            ("applied", "")
                        }
                        Handled::Refused => ("refused", "no"),
                        Handled::Later => ("waiting", "away"),
                    }
                }
            };
            let new = (wish.version, answer.0.to_owned(), answer.1.to_owned());
            if answered.as_ref() != Some(&new) {
                self.answers.insert(wish.id.clone(), new);
                self.wishes.insert(wish.id.clone(), wish.clone());
                self.note((crate::wish::TABLE.to_owned(), wish.id));
            }
        }
        carried
    }

    /// What it has written and the server has not filed, as one upload
    /// under a fresh number, `encode` writing a setting row; `None` when
    /// nothing waits.
    pub(crate) fn up(&mut self, encode: Write) -> Option<Up> {
        if self.noted.is_empty() {
            return None;
        }
        let number = UPLOADS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut parts: BTreeMap<(String, bool), crate::envelope::Table> = BTreeMap::new();
        for (row, writes) in &self.noted {
            // A delete re-states nothing: it goes up in the ordinary part.
            let deleted = row.0 != crate::wish::TABLE && !self.settings.contains_key(row);
            let restated = !deleted && self.restated.contains(row);
            let part =
                parts
                    .entry((row.0.clone(), restated))
                    .or_insert_with(|| crate::envelope::Table {
                        table: row.0.clone(),
                        restated,
                        ..crate::envelope::Table::default()
                    });
            let key = crate::envelope::Key {
                parts: row.1.split('|').map(str::to_owned).collect(),
            };
            if row.0 == crate::wish::TABLE {
                let (answered, outcome, reason) = self.answers[&row.1].clone();
                let wish = crate::envelope::Wish {
                    answered,
                    outcome,
                    reason,
                    answered_at: "2026-10-12T10:00:00.000000Z".to_owned(),
                    ..self.wishes[&row.1].clone()
                };
                part.upserts.push(wish.encode_to_vec());
                part.keys.push(key);
            } else if let Some((value, version)) = self.settings.get(row) {
                part.upserts.push(encode(&row.0, &row.1, *value, *version));
                part.keys.push(key);
            } else {
                // A row of its own it deleted: its delete goes up (7).
                part.deletes.push(key);
            }
            self.sent.insert(row.clone(), (number, *writes));
        }
        Some(Up {
            protocol: crate::envelope::PROTOCOL,
            tables: parts.into_values().collect(),
            uploads: vec![number],
            ..Up::default()
        })
    }

    /// The replica deletes a setting row of its own.
    pub(crate) fn delete(&mut self, row: &Row) {
        if self.settings.remove(row).is_some() {
            self.note(row.clone());
        }
    }

    /// What it holds of its settings and of its answers, as section 8
    /// fingerprints them — each table left out while a write of it is not
    /// filed.
    pub(crate) fn digests(&self, model: &Model, tables: &[&str]) -> Vec<crate::envelope::Digest> {
        let unfiled = |table: &str| self.noted.keys().any(|(t, _)| t == table);
        let mut out = Vec::new();
        for table in tables.iter().copied().filter(|t| !unfiled(t)) {
            let lines: Vec<String> = if table == crate::wish::TABLE {
                held_wishes(model)
                    .into_iter()
                    .map(|wish| {
                        let (answered, outcome) = self
                            .answers
                            .get(&wish.id)
                            .map(|(a, o, _)| (a.to_string(), o.clone()))
                            .unwrap_or_default();
                        format!("{}\t{answered}\t{outcome}", wish.id)
                    })
                    .collect()
            } else {
                self.settings
                    .iter()
                    .filter(|((t, _), _)| t == table)
                    .map(|((_, key), (_, version))| format!("{key}\t{version}"))
                    .collect()
            };
            out.push(crate::envelope::Digest {
                table: table.to_owned(),
                count: lines.len() as u64,
                fingerprint: crate::envelope::fingerprint(lines),
            });
        }
        out
    }

    /// The server filed `uploads`: their notes are done, but for a row
    /// written again since (4.4).
    pub(crate) fn filed(&mut self, uploads: &[u64]) {
        let carried: Vec<Row> = self
            .sent
            .iter()
            .filter(|(_, (number, _))| uploads.contains(number))
            .map(|(row, _)| row.clone())
            .collect();
        for row in carried {
            // Written again since, it goes again, re-stated no more.
            self.restated.remove(&row);
            if self.noted.get(&row) == self.sent.get(&row).map(|(_, writes)| writes) {
                self.noted.remove(&row);
                self.sent.remove(&row);
            }
        }
    }

    /// Forgets its answers to wishes it no longer holds, once each is filed:
    /// an answer is a column of the wish's row, which a replica keeps,
    /// retired, only until its edit is filed (4.3).
    pub(crate) fn forget(&mut self, model: &Model) {
        let held: BTreeSet<String> = held_wishes(model).into_iter().map(|w| w.id).collect();
        let noted = &self.noted;
        let gone = |id: &String| {
            !held.contains(id) && !noted.contains_key(&(crate::wish::TABLE.to_owned(), id.clone()))
        };
        self.answers.retain(|id, _| !gone(id));
        self.wishes.retain(|id, _| !gone(id));
    }

    /// The rows it wrote that the server has not filed.
    pub(crate) fn noted(&self) -> BTreeSet<Row> {
        self.noted.keys().cloned().collect()
    }
}

/// The wishes a modelled replica holds, as the server sent them.
#[cfg(test)]
pub(crate) fn held_wishes(model: &Model) -> Vec<crate::envelope::Wish> {
    model
        .rows
        .iter()
        .filter(|((table, _), _)| table == crate::wish::TABLE)
        .map(|(_, bytes)| crate::envelope::Wish::decode(bytes.as_slice()).expect("a wish"))
        .collect()
}

/// How the transport misbehaves, out of 100 sends.
#[cfg(all(test, feature = "postgres"))]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Faults {
    /// Sends it does not take.
    pub(crate) fail: usize,
    /// Of those, one in so many it refuses for good.
    pub(crate) refuse_one_in: usize,
}

/// The messages waiting for one replica, in order: each one's id and bytes.
#[cfg(all(test, feature = "postgres"))]
type Queue = VecDeque<(String, Vec<u8>)>;

/// A transport that keeps each replica's messages in a queue of its own, in
/// the order it took them, and fails sends as `faults` says.
#[cfg(all(test, feature = "postgres"))]
pub(crate) struct Wire {
    pub(crate) queues: Mutex<BTreeMap<Uuid, Queue>>,
    pub(crate) faults: Mutex<Faults>,
    walk: Mutex<Walk>,
    /// Sends it did not take: transient, refused for good.
    pub(crate) failed: Mutex<(usize, usize)>,
}

#[cfg(all(test, feature = "postgres"))]
impl Wire {
    pub(crate) fn new(seed: u64) -> Self {
        Wire {
            queues: Mutex::new(BTreeMap::new()),
            faults: Mutex::new(Faults::default()),
            walk: Mutex::new(Walk(seed)),
            failed: Mutex::new((0, 0)),
        }
    }

    /// Whether nothing waits to be delivered.
    pub(crate) fn empty(&self) -> bool {
        self.queues.lock().unwrap().values().all(VecDeque::is_empty)
    }

    /// The next message for `replica`, left first in its queue until
    /// [`Wire::acknowledge`].
    pub(crate) fn next(&self, replica: Uuid) -> Option<Vec<u8>> {
        self.queues
            .lock()
            .unwrap()
            .get(&replica)
            .and_then(|q| q.front())
            .map(|(_, bytes)| bytes.clone())
    }

    /// `replica` acknowledged its next message: the transport lets it go.
    pub(crate) fn acknowledge(&self, replica: Uuid) {
        if let Some(q) = self.queues.lock().unwrap().get_mut(&replica) {
            q.pop_front();
        }
    }

    /// The ids of what waits for `replica`.
    pub(crate) fn ids(&self, replica: Uuid) -> Vec<String> {
        self.queues
            .lock()
            .unwrap()
            .get(&replica)
            .map(|q| q.iter().map(|(id, _)| id.clone()).collect())
            .unwrap_or_default()
    }
}

#[cfg(all(test, feature = "postgres"))]
impl Transport for Wire {
    fn send(
        &self,
        _audience: &str,
        replica: Uuid,
        message: Vec<u8>,
        id: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let faults = *self.faults.lock().unwrap();
        let mut walk = self.walk.lock().unwrap();
        let fails = faults.fail > 0 && walk.below(100) < faults.fail;
        let refused = fails && faults.refuse_one_in > 0 && walk.below(faults.refuse_one_in) == 0;
        drop(walk);
        let result = if fails {
            let mut failed = self.failed.lock().unwrap();
            if refused {
                failed.1 += 1;
            } else {
                failed.0 += 1;
            }
            Err(Error::transport(
                !refused,
                if refused {
                    "refused\0 for good"
                } else {
                    "the network"
                },
            ))
        } else {
            self.queues
                .lock()
                .unwrap()
                .entry(replica)
                .or_default()
                .push_back((id.to_owned(), message));
            Ok(())
        };
        async move { result }
    }
}

/// The model is written from PROTOCOL.md, and the corpora say what the
/// protocol makes of each message: the two agree, line by line.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::{golden, nonce_of, EPOCH, GOLDEN, MALFORMED};
    use crate::envelope::EndSnapshot;

    #[test]
    fn the_model_makes_of_every_corpus_line_what_it_says() {
        let provisioned = Body::EndSnapshot(EndSnapshot {
            snapshot_id: crate::conformance::EPOCH.to_owned(),
            sequence: 100,
            epoch: EPOCH.to_owned(),
            nonce: nonce_of(100),
            mac: crate::conformance::SEAL.to_vec(),
            ..EndSnapshot::default()
        })
        .encoded();
        let mut model = Model::default();
        assert_eq!(model.receive(&provisioned, &Rules::ANY), Received::Ended);
        let corpus = std::fs::read_to_string(MALFORMED).expect("the corpus");
        for (case, outcome, bytes) in golden(&corpus) {
            let got = model.receive(&bytes, &Rules::ANY);
            assert_eq!(got.outcome(), outcome, "{case}");
        }
        let mut model = Model::default();
        let sent = std::fs::read_to_string(GOLDEN).expect("the golden messages");
        for (step, outcome, bytes) in golden(&sent) {
            if outcome != "lost" {
                let got = model.receive(&bytes, &Rules::ANY);
                assert_eq!(got.outcome(), outcome, "{step}");
            }
        }
    }

    /// The golden adoption, in its three cases: a replica that holds what it
    /// keeps keeps it; one that lacks a row rejects it, not held; one that
    /// adopts what another system has (Appendix B), given the adoption
    /// alone, adopts each row by its identity and applies the one sent whole.
    #[test]
    fn the_model_keeps_adopts_or_rejects_what_the_golden_adoption_keeps() {
        use crate::conformance::{GOLDEN_KEPT, KEPT_ITEMS};
        use crate::fixtures::ItemRow;
        let text = std::fs::read_to_string(GOLDEN_KEPT).expect("the golden adoption");
        let messages = golden(&text);
        let expected: BTreeMap<String, serde_json::Value> = text
            .lines()
            .filter_map(|line| line.strip_prefix("holds "))
            .map(|line| {
                let (case, json) = line.split_once(' ').expect("a case and its json");
                (case.to_owned(), serde_json::from_str(json).expect("json"))
            })
            .collect();
        let follow = |model: &mut Model, steps: &[&str]| {
            for (step, outcome, bytes) in &messages {
                if steps.contains(&step.as_str()) {
                    assert_eq!(
                        model.receive(bytes, &Rules::ANY).outcome(),
                        outcome,
                        "{step}"
                    );
                }
            }
        };
        let name = |bytes: &[u8]| ItemRow::decode(bytes).map(|row| row.name);
        let rejected = |model: &Model| -> Vec<String> {
            model
                .rejections
                .iter()
                .map(|((table, key), r)| {
                    assert_eq!(r.reason, "not held");
                    format!("{table} {key}")
                })
                .collect()
        };
        for case in ["holds", "lacks"] {
            let mut model = Model::default();
            follow(&mut model, &["provision"]);
            if case == "lacks" {
                model
                    .rows
                    .remove(&("items".to_owned(), KEPT_ITEMS[2].to_owned()));
            }
            follow(&mut model, &["adopt"]);
            let mut items: Vec<String> = model
                .rows
                .values()
                .map(|bytes| name(bytes).expect("an item"))
                .collect();
            items.sort();
            assert_eq!(
                serde_json::json!({"items": items, "rejected": rejected(&model)}),
                expected[case],
                "{case}"
            );
        }
        let mut model = Model::adopting();
        follow(&mut model, &["adopt"]);
        let items: Vec<String> = model
            .rows
            .iter()
            .map(|((_, key), bytes)| match name(bytes) {
                Ok(name) if !bytes.is_empty() => format!("{key} {name}"),
                _ => format!("{key} kept"),
            })
            .collect();
        assert_eq!(
            serde_json::json!({"items": items, "rejected": rejected(&model)}),
            expected["adopting"]
        );
    }
}

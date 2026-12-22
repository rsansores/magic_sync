//! What a host's tests drive the engine with (feature `testkit`): the
//! protocol's messages, a replica that speaks the protocol in memory, the
//! uploads a replica sends and, on the server, a transport that keeps what
//! it is handed.
//!
//! The [`Replica`] here is written from
//! [the replica protocol](https://rsansores.github.io/magic_sync/protocol.html),
//! not from the engine's own replica (the other side's build): it holds
//! each row as the bytes that carried it, by table and key, and does what a
//! replica must do to be sent the next change. A server's test drives it
//! with the server's own build — what a replica in another language, or a
//! system the engine provisions by adoption, would hold — and reads what
//! it holds rather than what the server meant to send. The engine's own
//! tests hold it to the protocol's golden messages.
//!
//! A test reads and sets the engine's own state through it rather than its
//! tables, which are the engine's to change. On the server: the changes
//! noted (`notes`), the declarations an earlier build left (`declared`,
//! `declare_as`, `declared_as_digest`), the digests waiting (`digests`), a
//! replica's backlog (`says_backlog`), the wishes and their answers
//! (`wished`, `answer_wish`) and the tables a role is granted on
//! (`tables`). On a replica, `local`: what waits to go up, what the server
//! filed, writes made as the engine applies or forgets, the last sweep and
//! the schema's version.
//!
//! **For tests only.** What sets the engine's state writes it behind the
//! engine's back: on a live database it loses writes, hides them, or makes
//! the engine read a past it never had (`local` names how). Enable the
//! `testkit` feature under `[dev-dependencies]` only, never in a build that
//! ships.
//!
//! The [`messages`] are the protocol's own structs, not marked
//! non-exhaustive: a field the protocol adds breaks a struct literal that
//! names every field, in any release. Build them with
//! `..Default::default()`.
//!
//! ```
//! # #[cfg(feature = "postgres")]
//! # async fn shop(server: &magic_sync::run::server::Server<magic_sync::run::server::Anyone, magic_sync::testkit::Capture>, capture: &magic_sync::testkit::Capture) -> Result<(), magic_sync::Error> {
//! use magic_sync::testkit::{carried, Replica};
//!
//! let mut register = Replica::new(uuid::Uuid::now_v7());
//! // The server's passes, each message applied and confirmed, until it
//! // has nothing more to send the register.
//! let sent = register.sync(server, capture).await?;
//! assert!(carried(&sent).snapshot, "a register is provisioned first");
//! let products = register.held("products");
//! # let _ = products;
//! # Ok(())
//! # }
//! ```

use crate::envelope::{Digest, TableVersion, ToReplica, Up};
use crate::model::{self, Model, Rules};
use prost::Message as _;
use std::collections::BTreeMap;
use std::time::Duration;
use uuid::Uuid;

/// The messages of the replica protocol, as `proto/sync.proto` declares them
/// and the engine sends and reads them: what a test builds an upload of, or
/// reads a message the server sent with.
pub mod messages {
    pub use crate::envelope::sync::{
        to_replica, Backlog, Digest, Down, EndSnapshot, Filed, Kept, Key, Rejected, Table,
        TableBacklog, TableVersion, ToReplica, Up, Wish,
    };
}

/// What a replica made of a message from the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Received {
    /// Applied: rows to hold and rows to let go of.
    Applied,
    /// Applied, and a snapshot ended with it.
    Ended,
    /// An answer to its uploads: the notes they carried are done.
    Filed,
    /// One it applied already, said again.
    Already,
    /// One that does not follow the last it applied: it waits for a
    /// snapshot to begin, and says so.
    Gap,
    /// One no server sends: dropped.
    Malformed,
    /// Of a later protocol than this one: not acted on, nor acknowledged.
    Waits,
}

impl From<model::Received> for Received {
    fn from(received: model::Received) -> Self {
        match received {
            model::Received::Applied => Received::Applied,
            model::Received::Ended => Received::Ended,
            model::Received::Filed => Received::Filed,
            model::Received::Already => Received::Already,
            model::Received::Gap => Received::Gap,
            model::Received::Malformed => Received::Malformed,
            model::Received::Waits => Received::Waits,
        }
    }
}

/// A replica as the protocol says one behaves, in memory: what it holds, by
/// table and key, as the bytes of each row's message, and what it has to
/// tell the server. It takes every row it is sent: rows that point at
/// rows it does not hold, as rows its database refuses, are another
/// replica's concern.
#[derive(Clone, Debug)]
pub struct Replica {
    id: Uuid,
    model: Model,
    versions: Vec<TableVersion>,
}

impl Replica {
    /// The replica `id`, holding nothing: provisioned by adoption, it rejects
    /// every row kept that it does not hold, for the server to send whole.
    pub fn new(id: Uuid) -> Self {
        Replica {
            id,
            model: Model::default(),
            versions: Vec::new(),
        }
    }

    /// The replica `id` of a system that applies through its own services
    /// and holds what it holds before the engine provisions it (the
    /// protocol's Appendix B): provisioned by adoption, it adopts each row
    /// kept, as its identity says — unless told it [`lacks`](Self::lacks)
    /// it.
    pub fn adopting(id: Uuid) -> Self {
        Replica {
            id,
            model: Model::adopting(),
            versions: Vec::new(),
        }
    }

    /// Its id: the replica the server sends to.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// From now on, of a replica adopting, the system it adopts from lacks
    /// the row of `table` found by `identity` — the identity a snapshot by
    /// adoption names it by, or its key's text when it is named by its key
    /// alone: kept, it is rejected, for the server to send whole.
    pub fn lacks(&mut self, table: &str, identity: &[u8]) {
        self.model
            .lacks
            .insert((table.to_owned(), identity.to_vec()));
    }

    /// From now on it says `versions` — each table's and the version of its
    /// mapping it maps it at — with what it applied, as a build that maps
    /// each table so does. Without them it says none, as a build that
    /// predates versions.
    pub fn says_versions<T: Into<String>, V: Into<String>>(
        &mut self,
        versions: impl IntoIterator<Item = (T, V)>,
    ) {
        self.versions = versions
            .into_iter()
            .map(|(table, version)| TableVersion {
                table: table.into(),
                version: version.into(),
            })
            .collect();
    }

    /// `bytes`, one message from the server, applied as the protocol says, in
    /// one step: the transport may let it go once this returns.
    pub fn receive(&mut self, bytes: &[u8]) -> Received {
        self.model.receive(bytes, &Rules::ANY).into()
    }

    /// What it has to tell the server now — the rows it could not take and
    /// has not said, and the last message it applied when the server has not
    /// heard of it — with the versions it says; `None` when it has nothing
    /// to say. Once the transport takes it, [`delivered`](Self::delivered).
    pub fn up(&self) -> Option<Up> {
        self.model.up().map(|up| self.versioned(up))
    }

    /// The transport took `up`: what it said is said.
    pub fn delivered(&mut self, up: &Up) {
        self.model.delivered(up);
    }

    /// The last message it applied, as it confirms it, with the rows it could
    /// not take and has not said and the versions it says: what it says
    /// whether or not the server heard it — with digests or versions newly
    /// set, say.
    pub fn confirmation(&self) -> Up {
        let mut up = self.model.digests(&[]);
        up.rejected = self.model.up().map(|u| u.rejected).unwrap_or_default();
        self.versioned(up)
    }

    fn versioned(&self, mut up: Up) -> Up {
        up.versions.clone_from(&self.versions);
        up
    }

    /// What it holds of `table`, as a replica digests it: how many rows, and
    /// the fingerprint of their keys — the rows it adopted included, those
    /// it could not take left out.
    pub fn digest(&self, table: &str) -> Digest {
        self.model
            .digests(&[table])
            .digests
            .pop()
            .unwrap_or_default()
    }

    /// The rows of `table` it holds as the server sent them, by key — a
    /// key's parts joined by `|` — each as the bytes of its message. The rows
    /// it adopted and was not sent since are [`kept`](Self::kept).
    pub fn held(&self, table: &str) -> BTreeMap<String, Vec<u8>> {
        self.rows_of(table, false)
    }

    /// The rows of `table` it adopted and was not sent since, by key, each as
    /// the identity a snapshot by adoption named it by — empty for a row
    /// named by its key alone.
    pub fn kept(&self, table: &str) -> BTreeMap<String, Vec<u8>> {
        self.rows_of(table, true)
    }

    fn rows_of(&self, table: &str, adopted: bool) -> BTreeMap<String, Vec<u8>> {
        self.model
            .rows
            .iter()
            .filter(|(row, _)| row.0 == table && self.model.adopted.contains(*row) == adopted)
            .map(|((_, key), bytes)| (key.clone(), bytes.clone()))
            .collect()
    }

    /// The rows of `table` it holds as the server sent them, decoded as `M`,
    /// the table's message, by key.
    ///
    /// # Errors
    ///
    /// The first row that is not an `M`.
    pub fn rows<M: prost::Message + Default>(
        &self,
        table: &str,
    ) -> Result<BTreeMap<String, M>, prost::DecodeError> {
        self.held(table)
            .into_iter()
            .map(|(key, bytes)| Ok((key, M::decode(bytes.as_slice())?)))
            .collect()
    }

    /// Every table it holds a row of.
    pub fn tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self.model.rows.keys().map(|(t, _)| t.clone()).collect();
        tables.dedup();
        tables
    }
}

/// One upload as a replica sends it: rows it wrote, under a number of its
/// own, and what it holds back besides — built a part at a time, then
/// [`encoded`](Self::encoded) for the server's `receive`.
#[derive(Clone, Debug)]
pub struct Upload {
    up: Up,
}

impl Default for Upload {
    fn default() -> Self {
        Self::new()
    }
}

impl Upload {
    /// An upload of nothing yet, under a fresh number — drawn at random
    /// from 1 to 2^63 − 1, as a replica draws one — of this protocol.
    pub fn new() -> Self {
        use rand::Rng as _;
        Upload {
            up: Up {
                uploads: vec![rand::thread_rng().gen_range(1..=i64::MAX as u64)],
                protocol: crate::envelope::PROTOCOL,
                ..Up::default()
            },
        }
    }

    /// The rows of `table` it carries, after those already added: each its
    /// key and the bytes of its message, as the table's codec encodes it.
    pub fn rows(
        mut self,
        table: &str,
        rows: impl IntoIterator<Item = (crate::row::Key, Vec<u8>)>,
    ) -> Self {
        let (keys, upserts) = rows
            .into_iter()
            .map(|(key, bytes)| {
                let parts = key.iter().map(ToString::to_string).collect();
                (messages::Key { parts }, bytes)
            })
            .unzip();
        self.up.tables.push(messages::Table {
            table: table.to_owned(),
            upserts,
            keys,
            ..messages::Table::default()
        });
        self
    }

    /// It says the replica holds back `unsent` rows of `table` it wrote and
    /// has not sent, the oldest written `oldest` ago — or, `None`, not saying
    /// when — besides what it carries.
    pub fn holding(mut self, table: &str, unsent: u64, oldest: Option<Duration>) -> Self {
        let oldest_ms = oldest.map_or(0, |age| {
            u64::try_from(age.as_millis()).unwrap_or(u64::MAX).max(1)
        });
        self.up
            .backlog
            .get_or_insert_with(messages::Backlog::default)
            .tables
            .push(messages::TableBacklog {
                table: table.to_owned(),
                unsent,
                oldest_ms,
                ..messages::TableBacklog::default()
            });
        self
    }

    /// It says the replica holds nothing back besides what it carries: a
    /// replica that sends all it wrote.
    pub fn holding_nothing(mut self) -> Self {
        self.up.backlog = Some(messages::Backlog::default());
        self
    }

    /// The message.
    pub fn message(self) -> Up {
        self.up
    }

    /// The message, as the bytes a transport carries.
    pub fn encoded(self) -> Vec<u8> {
        self.up.encode_to_vec()
    }
}

/// What a run of the server's messages carried, each row as its table and
/// its key's text: the rows to hold and the rows to let go of, each sorted,
/// and whether any began or ended a snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Carried {
    /// The rows sent to hold.
    pub upserts: Vec<(String, String)>,
    /// The rows sent to let go of.
    pub deletes: Vec<(String, String)>,
    /// The rows a snapshot by adoption named, kept as the replica holds them.
    pub kept: Vec<(String, String)>,
    /// Whether a snapshot began or ended.
    pub snapshot: bool,
}

/// What `sent`, messages of the server, carried. A message that does not
/// decode carries nothing.
pub fn carried<'a>(sent: impl IntoIterator<Item = &'a Sent>) -> Carried {
    use messages::to_replica::Body;
    let mut carried = Carried::default();
    for message in sent {
        let Ok(message) = ToReplica::decode(message.message.as_slice()) else {
            continue;
        };
        match message.body {
            Some(Body::Down(down)) => {
                carried.snapshot |= !down.snapshot_id.is_empty();
                for table in down.tables {
                    let named = |key: &messages::Key| (table.table.clone(), key.parts.join("|"));
                    carried.upserts.extend(table.keys.iter().map(named));
                    carried.deletes.extend(table.deletes.iter().map(named));
                    carried.kept.extend(
                        table
                            .kept
                            .iter()
                            .map(|k| named(&k.key.clone().unwrap_or_default())),
                    );
                }
            }
            Some(Body::EndSnapshot(_)) => carried.snapshot = true,
            _ => {}
        }
    }
    carried.upserts.sort();
    carried.deletes.sort();
    carried.kept.sort();
    carried
}

/// One message the server handed its transport.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Sent {
    /// The audience it was sent as.
    pub audience: String,
    /// The replica it was sent to.
    pub replica: Uuid,
    /// The message's id: the same each time it is sent again.
    pub id: String,
    /// The message, encoded.
    pub message: Vec<u8>,
}

#[cfg(feature = "postgres")]
pub use server::{notes, Capture, Note};

#[cfg(feature = "postgres")]
mod state;
#[cfg(feature = "postgres")]
pub use state::{
    answer_wish, declare_as, declared, declared_as_digest, digests, says_backlog, tables, wished,
    Wished,
};

#[cfg(feature = "sqlite")]
pub mod local;

#[cfg(feature = "postgres")]
mod server {
    use super::{Replica, Sent};
    use crate::run::server::{Senders, Server, Transport};
    use crate::Error;
    use chrono::{DateTime, Utc};
    use std::sync::{Arc, Mutex, PoisonError};
    use uuid::Uuid;

    /// A change the server's engine noted, as a test reads it: what a write
    /// to a table that travels, or a replica to provision again, leaves for
    /// the relay to plan.
    #[derive(Clone, Debug, PartialEq, Eq)]
    #[non_exhaustive]
    pub struct Note {
        /// What changed, in the engine's word: `row` for a row of `table`,
        /// `resync` for a replica to provision again, and the others the
        /// engine notes (`members`, `assigned`, `retry`…).
        pub kind: String,
        /// The table of the row, for a note of one.
        pub table: Option<String>,
        /// The row's key as the engine writes it — a key of one part, that
        /// part — for a note of one.
        pub key: Option<String>,
        /// The replica it is about, for a note of one.
        pub replica: Option<Uuid>,
        /// The partition it is about, for a note of one.
        pub partition: Option<Uuid>,
        /// When it was noted, by the server's clock.
        pub noted_at: DateTime<Utc>,
        /// The relay planned it: it is done.
        pub done: bool,
        /// The relay set it aside until a fix.
        pub parked: bool,
    }

    /// Every note the engine keeps, in the order it wrote them: those not
    /// planned yet, and those done the prune has not removed yet.
    ///
    /// # Errors
    ///
    /// [`Error::Database`] when the database fails.
    pub async fn notes(conn: &mut crate::Conn) -> Result<Vec<Note>, Error> {
        type Read = (
            String,
            Option<String>,
            Option<String>,
            Option<Uuid>,
            Option<Uuid>,
            DateTime<Utc>,
            bool,
            bool,
        );
        let rows: Vec<Read> = sqlx::query_as(
            "SELECT kind::text, relation, row_key, replica_id, partition_id, noted_at, \
                    done_at IS NOT NULL, parked_at IS NOT NULL \
               FROM sync.notes ORDER BY id",
        )
        .fetch_all(&mut *conn)
        .await?;
        Ok(rows
            .into_iter()
            .map(
                |(kind, table, key, replica, partition, noted_at, done, parked)| Note {
                    kind,
                    table,
                    key,
                    replica,
                    partition,
                    noted_at,
                    done,
                    parked,
                },
            )
            .collect())
    }

    /// A transport that keeps every message it is handed, in order, until a
    /// test takes them. Clones share what they keep: one is the server's,
    /// another the test's.
    #[derive(Clone, Debug, Default)]
    pub struct Capture(Arc<Mutex<Vec<Sent>>>);

    impl Capture {
        /// The messages handed for `replica` since they were last taken, in
        /// order; the rest stay.
        pub fn take(&self, replica: Uuid) -> Vec<Sent> {
            let mut sent = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let (theirs, rest) = sent.drain(..).partition(|s| s.replica == replica);
            *sent = rest;
            theirs
        }

        /// Every message handed since they were last taken, in order.
        pub fn take_all(&self) -> Vec<Sent> {
            std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
        }
    }

    impl Transport for Capture {
        async fn send(
            &self,
            audience: &str,
            replica: Uuid,
            message: Vec<u8>,
            id: &str,
        ) -> Result<(), Error> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(Sent {
                    audience: audience.to_owned(),
                    replica,
                    id: id.to_owned(),
                    message,
                });
            Ok(())
        }
    }

    /// How many passes [`Replica::sync`] runs before it takes the server
    /// for one that never stops sending.
    const PASSES: usize = 10;

    impl Replica {
        /// Relays until `server` has nothing more to send it: a pass, each
        /// message for it `capture` kept applied in order, and what it then
        /// has to say received by the server, as a replica says it — again,
        /// until a pass sends it nothing. What it was sent, in order.
        ///
        /// # Errors
        ///
        /// What the server's pass or its filing of what the replica said
        /// failed with; [`Error::Misuse`] when the server still sends after
        /// ten passes, or another server holds the relay's lock.
        pub async fn sync<S: Senders>(
            &mut self,
            server: &Server<S, Capture>,
            capture: &Capture,
        ) -> Result<Vec<Sent>, Error> {
            let mut all = Vec::new();
            for _ in 0..PASSES {
                if server.pass_now().await?.is_none() {
                    return Err(Error::Misuse(
                        "another server holds the relay's lock: no pass ran".into(),
                    ));
                }
                let sent = capture.take(self.id);
                if sent.is_empty() {
                    return Ok(all);
                }
                for message in &sent {
                    self.receive(&message.message);
                }
                if let Some(up) = self.up() {
                    server
                        .receive(self.id, &prost::Message::encode_to_vec(&up))
                        .await?;
                    self.delivered(&up);
                }
                all.extend(sent);
            }
            Err(Error::Misuse(format!(
                "the server still sends to {} after {PASSES} passes",
                self.id
            )))
        }
    }
}

/// The kit's replica is the protocol's model behind a host's words: held
/// to the golden messages here, as the model is in its own tests.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::{golden, GOLDEN, GOLDEN_KEPT, KEPT_ITEMS};
    use crate::fixtures::ItemRow;

    /// The golden adoption's messages of `steps`, as a server sent them.
    fn adoption(steps: &[&str]) -> Vec<Sent> {
        let text = std::fs::read_to_string(GOLDEN_KEPT).expect("the golden adoption");
        golden(&text)
            .into_iter()
            .filter(|(step, _, _)| steps.contains(&step.as_str()))
            .enumerate()
            .map(|(i, (_, _, message))| Sent {
                audience: "test".to_owned(),
                replica: Uuid::nil(),
                id: i.to_string(),
                message,
            })
            .collect()
    }

    fn names(replica: &Replica) -> Vec<(String, String)> {
        replica
            .rows::<ItemRow>("items")
            .unwrap()
            .into_iter()
            .map(|(key, row)| (key, row.name))
            .collect()
    }

    #[test]
    fn a_replica_adopting_keeps_what_it_is_named_and_holds_what_it_is_sent() {
        let [a, b, c] = KEPT_ITEMS;
        let mut replica = Replica::adopting(Uuid::nil());
        for sent in adoption(&["adopt"]) {
            assert_ne!(replica.receive(&sent.message), Received::Malformed);
        }
        assert_eq!(names(&replica), [(b.to_owned(), "b2".to_owned())]);
        let kept: Vec<String> = replica.kept("items").into_keys().collect();
        assert_eq!(kept, [a, c], "adopted, as their identity names them");
        assert_eq!(replica.digest("items").count, 3, "every row it holds");
        assert!(replica.confirmation().rejected.is_empty());
    }

    #[test]
    fn a_replica_adopting_rejects_what_it_lacks_to_be_sent_whole() {
        let [a, b, c] = KEPT_ITEMS;
        let mut replica = Replica::adopting(Uuid::nil());
        replica.lacks("items", c.as_bytes());
        for sent in adoption(&["adopt"]) {
            replica.receive(&sent.message);
        }
        let kept: Vec<String> = replica.kept("items").into_keys().collect();
        assert_eq!(kept, [a]);
        assert_eq!(names(&replica), [(b.to_owned(), "b2".to_owned())]);
        let up = replica.up().expect("something to say");
        let rejected: Vec<(String, String, String)> = up
            .rejected
            .iter()
            .map(|r| {
                let key = r.key.clone().unwrap_or_default().parts.join("|");
                (r.table.clone(), key, r.reason.clone())
            })
            .collect();
        assert_eq!(
            rejected,
            [("items".to_owned(), c.to_owned(), "not held".to_owned())]
        );
        assert_eq!(replica.confirmation().rejected, up.rejected);
        replica.delivered(&up);
        assert!(replica.up().is_none(), "said, and nothing new since");
        assert!(replica.confirmation().rejected.is_empty());
        assert_eq!(
            replica.confirmation().sequence,
            up.sequence,
            "the last it applied, said again"
        );
    }

    #[test]
    fn a_replica_holding_nothing_rejects_what_it_is_named_and_does_not_hold() {
        let mut replica = Replica::new(Uuid::nil());
        for sent in adoption(&["adopt"]) {
            replica.receive(&sent.message);
        }
        assert!(replica.kept("items").is_empty());
        let rejected = replica.up().expect("its rejections").rejected;
        assert_eq!(rejected.len(), 2, "a and c: not held");
    }

    #[test]
    fn a_replica_says_the_versions_it_was_given_with_whatever_it_says() {
        let mut replica = Replica::new(Uuid::nil());
        for sent in adoption(&["provision"]) {
            replica.receive(&sent.message);
        }
        replica.says_versions([("items", "2")]);
        let said = |up: &Up| -> Vec<(String, String)> {
            up.versions
                .iter()
                .map(|v| (v.table.clone(), v.version.clone()))
                .collect()
        };
        let expected = [("items".to_owned(), "2".to_owned())];
        assert_eq!(said(&replica.up().unwrap()), expected);
        assert_eq!(said(&replica.confirmation()), expected);
        assert_eq!(replica.tables(), ["items"]);
        assert_eq!(names(&replica).len(), 3);
    }

    #[test]
    fn what_a_replica_makes_of_a_message_is_the_corpus_outcome() {
        let text = std::fs::read_to_string(GOLDEN).expect("the golden messages");
        let mut replica = Replica::new(Uuid::nil());
        for (step, outcome, bytes) in golden(&text) {
            if outcome == "lost" {
                continue;
            }
            let received = replica.receive(&bytes);
            let word = format!("{received:?}").to_lowercase();
            assert_eq!(word, outcome, "{step}");
        }
        assert_eq!(replica.receive(b"not a message"), Received::Malformed);
    }

    #[test]
    fn what_messages_carried_is_read_off_them() {
        let [a, b, c] = KEPT_ITEMS;
        let row = |key: &str| ("items".to_owned(), key.to_owned());
        let provision = carried(&adoption(&["provision"]));
        assert!(provision.snapshot);
        assert_eq!(provision.upserts, [row(a), row(b), row(c)]);
        assert!(provision.kept.is_empty() && provision.deletes.is_empty());
        let adopt = carried(&adoption(&["adopt"]));
        assert_eq!(adopt.upserts, [row(b)]);
        assert_eq!(adopt.kept, [row(a), row(c)]);
        let mut garbled = adoption(&["provision"]);
        garbled.iter_mut().for_each(|s| s.message = vec![0xff]);
        assert_eq!(carried(&garbled), Carried::default());
    }

    #[test]
    fn an_upload_says_what_it_holds_back_at_least_a_millisecond_old() {
        let up = Upload::new()
            .holding("readings", 3, Some(Duration::from_micros(10)))
            .holding("logs", 1, None)
            .message();
        let backlog = up.backlog.expect("a backlog");
        let said: Vec<(&str, u64, u64)> = backlog
            .tables
            .iter()
            .map(|t| (t.table.as_str(), t.unsent, t.oldest_ms))
            .collect();
        assert_eq!(said, [("readings", 3, 1), ("logs", 1, 0)]);
        assert!(up.tables.is_empty());
        let none = Upload::default().holding_nothing().message();
        assert_eq!(none.backlog, Some(messages::Backlog::default()));
        assert_ne!(
            Upload::new().message().uploads,
            none.uploads,
            "a fresh number each"
        );
        let encoded = Upload::new().holding_nothing().encoded();
        assert!(Up::decode(encoded.as_slice()).unwrap().backlog.is_some());
    }
}

//! The fingerprints of what was sent: of the canonical form, set by every
//! send, and taken for the rows sent before by a job that sends nothing,
//! goes on where it stopped and never overwrites a send's.

use super::*;
use crate::envelope::{Body, ToReplica};
use crate::fixtures::{from_wire, to_wire, Item, ItemRow};
use crate::plan::Replicas;
use crate::run::server::{Anyone, Server, Settings, Transport};
use prost::Message as _;
use std::sync::{Arc, Mutex};

const SCHEMA: &str = "
CREATE SCHEMA fixture;
CREATE TABLE fixture.t_replicas (id UUID PRIMARY KEY, partition_id UUID NOT NULL, live BOOLEAN NOT NULL);
CREATE TABLE fixture.items (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL, retired_at TIMESTAMPTZ);
CREATE VIEW items AS SELECT * FROM fixture.items WHERE retired_at IS NULL;
CREATE TABLE fixture.cards (id UUID PRIMARY KEY, partition_id UUID NOT NULL, title TEXT NOT NULL,
    memo TEXT, pages BIGINT);
";

const REPLICAS: Replicas = Replicas {
    relation: "fixture.t_replicas",
    table: "t_replicas",
    live: "live",
    partition: Some("partition_id"),
};

/// A table that travels as JSON, with columns that may be null.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Card {
    id: Uuid,
    partition_id: Uuid,
    title: String,
    memo: Option<String>,
    pages: Option<i64>,
}

/// The same table as a build that did not have `pages` yet wrote it.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardBefore {
    id: Uuid,
    partition_id: Uuid,
    title: String,
    memo: Option<String>,
}

fn codecs() -> Vec<Codec<()>> {
    vec![
        Codec::new::<Item, ItemRow>(to_wire, from_wire, None),
        Codec::json::<Card>(None),
    ]
}

/// Every message sent, with the replica it went to.
#[derive(Clone, Default)]
struct Wire(Arc<Mutex<Vec<(Uuid, Body)>>>);

impl Transport for Wire {
    async fn send(
        &self,
        _audience: &str,
        replica: Uuid,
        message: Vec<u8>,
        _id: &str,
    ) -> Result<(), Error> {
        let message = ToReplica::decode(message.as_slice()).expect("a message");
        self.0
            .lock()
            .unwrap()
            .push((replica, message.body.expect("a body")));
        Ok(())
    }
}

impl Wire {
    /// The bytes of the last version of each row each replica was sent.
    fn rows(&self) -> BTreeMap<(Uuid, String, String), Vec<u8>> {
        let mut out = BTreeMap::new();
        for (replica, body) in self.0.lock().unwrap().iter() {
            let Body::Down(down) = body else { continue };
            for table in &down.tables {
                for (key, bytes) in table.keys.iter().zip(&table.upserts) {
                    out.insert(
                        (*replica, table.table.clone(), key.parts.join("|")),
                        bytes.clone(),
                    );
                }
            }
        }
        out
    }

    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

struct World {
    pool: crate::DbPool,
    server: Server<Anyone, Wire>,
    wire: Wire,
    partition: Uuid,
}

impl World {
    async fn new(pool: crate::DbPool) -> Self {
        let mut conn = pool.acquire().await.unwrap();
        crate::plan::tests::install(&mut conn).await;
        sqlx::raw_sql(SCHEMA).execute(&mut *conn).await.unwrap();
        let partition = Uuid::now_v7();
        for _ in 0..3 {
            sqlx::query("INSERT INTO fixture.t_replicas VALUES ($1, $2, true)")
                .bind(Uuid::now_v7())
                .bind(partition)
                .execute(&mut *conn)
                .await
                .unwrap();
        }
        drop(conn);
        let wire = Wire::default();
        let server = Server::install(
            pool.clone(),
            vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
            wire.clone(),
            Anyone::new(pool.clone()),
            Settings::default(),
        )
        .await
        .unwrap();
        World {
            pool,
            server,
            wire,
            partition,
        }
    }

    /// Rows of both tables, some of them with nulls.
    async fn rows(&self) {
        for (n, (memo, pages)) in [
            (None, None),
            (Some("a memo"), None),
            (None, Some(12_i64)),
            (Some("both"), Some(3)),
        ]
        .into_iter()
        .enumerate()
        {
            sqlx::query("INSERT INTO fixture.cards VALUES ($1, $2, $3, $4, $5)")
                .bind(Uuid::now_v7())
                .bind(self.partition)
                .bind(format!("card {n}"))
                .bind(memo)
                .bind(pages)
                .execute(&self.pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, $3)")
                .bind(Uuid::now_v7())
                .bind(self.partition)
                .bind(format!("item {n}"))
                .execute(&self.pool)
                .await
                .unwrap();
        }
    }

    async fn settle(&self) {
        while self.server.pass_now().await.unwrap().unwrap_or_default() > 0 {}
    }

    /// Every row held, with its fingerprint.
    async fn held(&self) -> BTreeMap<(Uuid, String, String), Option<i64>> {
        sqlx::query_as::<_, (Uuid, String, String, Option<i64>)>(
            "SELECT replica_id, relation, row_key, sent_hash FROM sync.held",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap()
        .into_iter()
        .map(|(r, t, k, h)| ((r, t, k), h))
        .collect()
    }

    /// Why each held row the job left without a fingerprint for good is,
    /// in the order of the rows.
    async fn unhashable(&self) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT unhashable FROM sync.held WHERE unhashable IS NOT NULL \
              ORDER BY relation, row_key, replica_id",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }

    /// The held rows as a database brought to schema 6 has them: none
    /// fingerprinted, and the job about to begin.
    async fn as_upgraded(&self) {
        sqlx::raw_sql(
            "UPDATE sync.held SET sent_hash = NULL; \
             DELETE FROM sync.baseline; \
             INSERT INTO sync.baseline (total) SELECT count(*) FROM sync.held \
              WHERE NOT coalesce(refused >= sequence, false);",
        )
        .execute(&self.pool)
        .await
        .unwrap();
    }

    /// One step of the job, committed.
    async fn step(&self, batch: i64) -> Stepped {
        let codecs = codecs();
        let mut tx = self.pool.begin().await.unwrap();
        let stepped = step(&mut tx, self.server.engine(), &[codecs.as_slice()], batch)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        stepped
    }

    async fn baseline(&self) -> crate::status::Baseline {
        self.server
            .engine()
            .overview(
                &mut self.pool.acquire().await.unwrap(),
                crate::status::Scope::All,
                5,
            )
            .await
            .unwrap()
            .baseline
    }
}

/// The fingerprint of a JSON row is of its canonical form: the same row
/// with a column more that is null, or its members in another order, is the
/// same; a value that changes is not. Of any other table, of the bytes.
#[test]
fn a_json_rows_fingerprint_leaves_its_nulls_out() {
    let id = Uuid::now_v7();
    let partition = Uuid::now_v7();
    let before = encode(&CardBefore {
        id,
        partition_id: partition,
        title: "t".into(),
        memo: None,
    });
    let after = encode(&Card {
        id,
        partition_id: partition,
        title: "t".into(),
        memo: None,
        pages: None,
    });
    assert_eq!(before, after, "the wire leaves the null out too");
    assert_eq!(sent_hash(true, &before), sent_hash(true, &after));
    // As a build before 0.9.0 wrote it, the null spelled out.
    let spelled = format!(
        r#"{{"id":"{id}","memo":null,"pages":null,"partition_id":"{partition}","title":"t"}}"#
    );
    assert_eq!(sent_hash(true, spelled.as_bytes()), sent_hash(true, &after));
    let filled = encode(&Card {
        id,
        partition_id: partition,
        title: "t".into(),
        memo: None,
        pages: Some(0),
    });
    assert_ne!(sent_hash(true, &after), sent_hash(true, &filled));
    let other = encode(&Card {
        id,
        partition_id: partition,
        title: "u".into(),
        memo: None,
        pages: None,
    });
    assert_ne!(sent_hash(true, &after), sent_hash(true, &other));
    // Whatever the order the wire wrote them in, and a null nested in a
    // value is the value's.
    assert_eq!(
        sent_hash(true, br#"{"b":"2","a":[1,null],"c":null}"#),
        sent_hash(true, br#"{"a":[1,null],"b":"2"}"#)
    );
    assert_ne!(
        sent_hash(true, br#"{"a":[1,null]}"#),
        sent_hash(true, br#"{"a":[1]}"#)
    );
    // Not JSON's: the bytes as they are.
    assert_ne!(
        sent_hash(false, br#"{"a":"1","b":null}"#),
        sent_hash(false, br#"{"a":"1"}"#)
    );
}

/// The fingerprint is pinned: the same canonical form, the same number on
/// every platform and every build — FNV-1a 64 of `{"a":"1","b":2}` for
/// both rows below, of the three bytes for the protobuf one.
#[test]
fn the_fingerprint_is_the_same_on_every_build() {
    let fnv = |bytes: &[u8]| {
        i64::from_ne_bytes(
            bytes
                .iter()
                .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
                    (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
                })
                .to_ne_bytes(),
        )
    };
    assert_eq!(fnv(br#"{"a":"1","b":2}"#), 0x7ffb_78a5_c670_97c1);
    assert_eq!(
        sent_hash(true, br#"{"b":2,"z":null,"a":"1"}"#),
        0x7ffb_78a5_c670_97c1
    );
    assert_eq!(
        sent_hash(true, br#"{"a":"1","b":2}"#),
        0x7ffb_78a5_c670_97c1
    );
    assert_eq!(
        sent_hash(false, &[0x0a, 0x01, 0x61]),
        fnv(&[0x0a, 0x01, 0x61])
    );
    assert_eq!(
        fnv(b""),
        i64::from_ne_bytes(0xcbf2_9ce4_8422_2325_u64.to_ne_bytes())
    );
}

/// A row as the JSON codec writes it.
fn encode<R: crate::row::Row + serde::Serialize>(row: &R) -> Vec<u8> {
    let table = crate::row::Table::of::<R>();
    crate::wire::json_encode(R::TABLE, &table.columns, row).expect("a row")
}

/// Every row a pass sends is recorded with the fingerprint of what the
/// message carried it as — the same as the row encoded again would have.
#[sqlx::test(migrations = false)]
async fn a_send_records_the_fingerprint_of_what_it_carries(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    let sent = world.wire.rows();
    let held = world.held().await;
    assert_eq!(held.len(), 3 * 8, "every row on every replica");
    for (row, hash) in &held {
        let bytes = &sent[row];
        assert_eq!(*hash, Some(sent_hash(row.1 == "cards", bytes)), "{row:?}");
    }
    // A row changed is sent again, with its new fingerprint.
    sqlx::query("UPDATE fixture.cards SET memo = 'changed' WHERE title = 'card 0'")
        .execute(&world.pool)
        .await
        .unwrap();
    world.settle().await;
    let sent = world.wire.rows();
    let changed = world.held().await;
    let mut moved = 0;
    for (row, hash) in &changed {
        assert_eq!(*hash, Some(sent_hash(row.1 == "cards", &sent[row])));
        moved += usize::from(held[row] != *hash);
    }
    assert_eq!(moved, 3, "the changed row, on each replica");
    assert!(world.baseline().await.done, "nothing sent before to take");
}

/// After the job, every row held has its fingerprint, and it is the one a
/// send of the row as it is would record; the job sent nothing, and the
/// status shows it along the way.
#[sqlx::test(migrations = false)]
async fn the_job_fingerprints_every_row_held_and_sends_nothing(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    let sent_by_the_relay = world.held().await;
    world.as_upgraded().await;
    let messages = world.wire.count();
    let before = world.baseline().await;
    assert!(!before.done);
    assert_eq!((before.hashed, before.missing), (0, 24));
    assert_eq!(before.finishes_at, None, "not begun");
    let first = world.step(5).await;
    assert_eq!((first.passed, first.hashed, first.ended), (5, 5, false));
    let along = world.baseline().await;
    assert!(!along.done);
    assert_eq!((along.hashed, along.missing), (5, 19));
    assert!(along.finishes_at.is_some(), "an estimate once it has gone");
    while !world.step(5).await.ended {}
    let after = world.baseline().await;
    assert!(after.done);
    assert_eq!(
        (after.hashed, after.missing, after.finishes_at),
        (24, 0, None)
    );
    assert_eq!(world.held().await, sent_by_the_relay);
    assert_eq!(world.wire.count(), messages, "nothing sent");
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM sync.outbox")
        .fetch_one(&world.pool)
        .await
        .unwrap();
    assert_eq!(outbox, 0, "nothing written to send");
    assert_eq!(
        world.step(5).await,
        Stepped::default(),
        "nothing left to do"
    );
}

/// A step that does not commit — the relay stopped half-way — is taken
/// again whole, and one that did is never taken again: every row is
/// fingerprinted once, with no row left out.
#[sqlx::test(migrations = false)]
async fn a_job_cut_short_goes_on_where_it_stopped(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    let sent_by_the_relay = world.held().await;
    world.as_upgraded().await;
    assert_eq!(world.step(7).await.passed, 7);
    {
        let codecs = codecs();
        let mut tx = world.pool.begin().await.unwrap();
        let cut = step(&mut tx, world.server.engine(), &[codecs.as_slice()], 7)
            .await
            .unwrap();
        assert_eq!(cut.hashed, 7);
        tx.rollback().await.unwrap();
    }
    let missing = |held: &BTreeMap<_, Option<i64>>| held.values().filter(|h| h.is_none()).count();
    assert_eq!(
        missing(&world.held().await),
        17,
        "what did not commit is not kept"
    );
    let (mut passed, mut hashed) = (7, 7);
    loop {
        let stepped = world.step(7).await;
        passed += stepped.passed;
        hashed += stepped.hashed;
        if stepped.ended {
            break;
        }
    }
    assert_eq!((passed, hashed), (24, 24), "each row once");
    assert_eq!(world.held().await, sent_by_the_relay);
    let kept: (i64, i64, i64) = sqlx::query_as("SELECT hashed, passed, skipped FROM sync.baseline")
        .fetch_one(&world.pool)
        .await
        .unwrap();
    assert_eq!(
        kept,
        (24, 24, 0),
        "each row once, the one cut short included"
    );
}

/// A row sent while the job goes keeps the fingerprint of what was sent,
/// whether the job reaches it after or had read it before the send: the job
/// only writes a fingerprint still missing.
#[sqlx::test(migrations = false)]
async fn a_send_during_the_job_keeps_its_fingerprint(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    world.step(2).await;
    // Every card changes and is sent again while the job goes: before and
    // after where it is.
    sqlx::query("UPDATE fixture.cards SET title = title || ' (edited)', pages = 7")
        .execute(&world.pool)
        .await
        .unwrap();
    world.settle().await;
    // And a fingerprint written between the job's read and its write: the
    // job finds it there.
    sqlx::query(
        "UPDATE sync.held SET sent_hash = 42 \
          WHERE (relation, row_key, replica_id) = \
                (SELECT relation, row_key, replica_id FROM sync.held WHERE sent_hash IS NULL \
                  ORDER BY relation, row_key, replica_id DESC LIMIT 1)",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    while !world.step(2).await.ended {}
    let sent = world.wire.rows();
    let held = world.held().await;
    let mut kept = 0;
    for (row, hash) in &held {
        if *hash == Some(42) {
            kept += 1;
            continue;
        }
        assert_eq!(
            *hash,
            Some(sent_hash(row.1 == "cards", &sent[row])),
            "{row:?}"
        );
    }
    assert_eq!(kept, 1, "a fingerprint already there is never overwritten");
    let edited = sent
        .iter()
        .filter(|((_, table, _), bytes)| {
            table == "cards" && String::from_utf8_lossy(bytes).contains("(edited)")
        })
        .count();
    assert_eq!(
        edited, 12,
        "every card on every replica, sent again meanwhile"
    );
}

/// A row the job cannot encode again — its table not loading, until a
/// deploy fixes it — is left without a fingerprint and counted missing; the
/// sweep goes past it, and the next one, begun on the relay's retry, takes
/// it once it can.
#[sqlx::test(migrations = false)]
async fn a_row_that_cannot_be_encoded_again_waits_for_the_next_sweep(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    sqlx::query("ALTER TABLE fixture.cards RENAME COLUMN memo TO note")
        .execute(&world.pool)
        .await
        .unwrap();
    while !world.step(10).await.ended {}
    let after = world.baseline().await;
    assert!(!after.done);
    assert_eq!((after.hashed, after.missing), (12, 12));
    // Fixed: the next sweep takes them.
    sqlx::query("ALTER TABLE fixture.cards RENAME COLUMN note TO memo")
        .execute(&world.pool)
        .await
        .unwrap();
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(again(&mut conn).await.unwrap());
    assert!(!again(&mut conn).await.unwrap(), "once");
    let anew = world.baseline().await;
    assert_eq!((anew.done, anew.missing), (false, 12));
    while !world.step(10).await.ended {}
    let done = world.baseline().await;
    assert!(done.done);
    assert_eq!((done.hashed, done.missing), (24, 0));
    assert!(!again(&mut conn).await.unwrap(), "nothing to sweep again");
}

/// A held row whose key no longer parses as its table's key holds back no
/// other: the step fingerprints the rest of its batch, and the sweep goes
/// past it, leaving it without one for good — not missing.
#[sqlx::test(migrations = false)]
async fn a_key_that_no_longer_parses_holds_back_no_other_row(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    sqlx::query(
        "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence) \
         SELECT replica_id, relation, 'not|a|key', noted, sequence FROM sync.held \
          WHERE relation = 'items' LIMIT 1",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.baseline SET total = total + 1")
        .execute(&world.pool)
        .await
        .unwrap();
    let stepped = world.step(100).await;
    assert_eq!(
        (stepped.passed, stepped.hashed, stepped.ended),
        (25, 24, true)
    );
    let after = world.baseline().await;
    assert_eq!((after.done, after.hashed, after.missing), (true, 24, 0));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            unparsable_key: 1,
            ..Default::default()
        }
    );
    assert_eq!(world.unhashable().await, vec!["unparsable_key".to_owned()]);
}

/// Another sweep counts from nothing: what the last one went past and
/// skipped is not read as this one's, so its missing rows are the ones
/// the last one ended with — a row that lost its fingerprint behind the
/// sweep included.
#[sqlx::test(migrations = false)]
async fn another_sweep_counts_from_nothing(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    let item: Uuid = sqlx::query_scalar("SELECT id FROM fixture.items ORDER BY id LIMIT 1")
        .fetch_one(&world.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM fixture.items WHERE id = $1")
        .bind(item)
        .execute(&world.pool)
        .await
        .unwrap();
    assert!(!world.step(10).await.ended);
    // A row recorded without a fingerprint behind where the sweep is.
    sqlx::query(
        "UPDATE sync.held SET sent_hash = NULL \
          WHERE (relation, row_key, replica_id) = \
                (SELECT relation, row_key, replica_id FROM sync.held WHERE sent_hash IS NOT NULL \
                  ORDER BY relation, row_key, replica_id LIMIT 1)",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    while !world.step(10).await.ended {}
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing), (false, 4));
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(again(&mut conn).await.unwrap());
    let anew = world.baseline().await;
    assert_eq!(
        (anew.done, anew.missing, anew.finishes_at),
        (false, 4, None),
        "the sweep about to begin has the four rows ahead of it"
    );
    while !world.step(10).await.ended {}
    let done = world.baseline().await;
    assert_eq!((done.done, done.missing), (false, 3), "the deleted item's");
}

/// A table whose rows do not load — its query failing — holds back no
/// other: the step fingerprints the other table's rows, its own wait, and
/// the transaction goes on.
#[sqlx::test(migrations = false)]
async fn a_table_that_does_not_load_holds_back_no_other(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    sqlx::query("ALTER TABLE fixture.cards RENAME COLUMN memo TO note")
        .execute(&world.pool)
        .await
        .unwrap();
    let stepped = world.step(100).await;
    assert_eq!(
        (stepped.passed, stepped.hashed, stepped.ended),
        (24, 12, true)
    );
    let held = world.held().await;
    for ((_, table, _), hash) in &held {
        assert_eq!(hash.is_some(), table != "cards", "{table}");
    }
    let after = world.baseline().await;
    assert_eq!((after.done, after.hashed, after.missing), (false, 12, 12));
}

/// A row its replica refused is left without a fingerprint and not missed —
/// what it holds the server does not know, and the engine sends it again
/// whatever it was sent; a row whose change is still to go waits for the
/// send that carries it, which fingerprints what goes.
#[sqlx::test(migrations = false)]
async fn a_row_refused_or_still_to_go_is_not_fingerprinted_as_the_server_has_it(
    pool: crate::DbPool,
) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    let refused: (Uuid, String) = sqlx::query_as(
        "UPDATE sync.held SET refused = sequence \
          WHERE (relation, row_key, replica_id) = \
                (SELECT relation, row_key, replica_id FROM sync.held \
                  WHERE relation = 'cards' ORDER BY row_key, replica_id LIMIT 1) \
         RETURNING replica_id, row_key",
    )
    .fetch_one(&world.pool)
    .await
    .unwrap();
    // A change of an item, noted and not sent yet.
    let changed: Uuid = sqlx::query_scalar(
        "UPDATE fixture.items SET name = name || ' (changed)' \
          WHERE id = (SELECT id FROM fixture.items ORDER BY id LIMIT 1) RETURNING id",
    )
    .fetch_one(&world.pool)
    .await
    .unwrap();
    let stepped = world.step(100).await;
    assert_eq!(
        (stepped.passed, stepped.hashed, stepped.ended),
        (24, 20, true)
    );
    let held = world.held().await;
    for ((replica, table, key), hash) in &held {
        let left = (*replica, key.clone()) == refused || *key == changed.to_string();
        assert_eq!(hash.is_none(), left, "{table} {key}");
    }
    let after = world.baseline().await;
    assert_eq!(
        (after.done, after.missing),
        (false, 3),
        "the changed item on each replica, not the refused card"
    );
    // The change goes, fingerprinted by its send: done, before any sweep
    // again, which finds nothing more to take.
    world.settle().await;
    let sent_since = world.baseline().await;
    assert_eq!((sent_since.done, sent_since.missing), (true, 0));
    let sent = world.wire.rows();
    for replica in held.keys().map(|k| k.0).collect::<BTreeSet<_>>() {
        let row = (replica, "items".to_owned(), changed.to_string());
        assert_eq!(
            world.held().await[&row],
            Some(sent_hash(false, &sent[&row])),
            "{row:?}"
        );
    }
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(
        !again(&mut conn).await.unwrap(),
        "nothing left that may still have one"
    );
}

/// Another sweep that goes past rows their replicas refused before the rows
/// it is for is not done until it went past those: a refused row is counted
/// neither missing nor gone past.
#[sqlx::test(migrations = false)]
async fn a_sweep_past_refused_rows_is_not_done_before_the_rest(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    // Every card refused — first in the sweep's order — and the items not
    // loading, so the first sweep ends with them missing.
    sqlx::query("UPDATE sync.held SET refused = sequence WHERE relation = 'cards'")
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE fixture.items RENAME COLUMN name TO title")
        .execute(&world.pool)
        .await
        .unwrap();
    while !world.step(100).await.ended {}
    assert_eq!(world.baseline().await.missing, 12);
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(again(&mut conn).await.unwrap());
    assert_eq!(world.step(12).await.passed, 12, "the refused cards");
    let midway = world.baseline().await;
    assert_eq!(
        (midway.done, midway.missing),
        (false, 12),
        "the items still ahead"
    );
}

/// A row whose change was planned and done without reaching its replica —
/// it keeps an older version, and no plan is to send it again — is not
/// fingerprinted as the server has it, and never will be: it is counted
/// apart, and the job is done without it. A send of it, after it changes
/// again, fingerprints it.
#[sqlx::test(migrations = false)]
async fn a_row_changed_since_it_was_sent_and_not_sent_again_is_left_for_good(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    let changed: Uuid = sqlx::query_scalar(
        "UPDATE fixture.items SET name = name || ' (changed)' \
          WHERE id = (SELECT id FROM fixture.items ORDER BY id LIMIT 1) RETURNING id",
    )
    .fetch_one(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.notes SET done_at = now() WHERE done_at IS NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    while !world.step(100).await.ended {}
    for ((_, table, key), hash) in &world.held().await {
        assert_eq!(hash.is_none(), *key == changed.to_string(), "{table} {key}");
    }
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing, after.hashed), (true, 0, 21));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            stale: 3,
            ..Default::default()
        }
    );
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(!again(&mut conn).await.unwrap(), "nothing missing");
    // It changes again, and its send fingerprints it.
    sqlx::query("UPDATE fixture.items SET name = name || ' again' WHERE id = $1")
        .bind(changed)
        .execute(&world.pool)
        .await
        .unwrap();
    world.settle().await;
    let sent = world.baseline().await;
    assert_eq!((sent.done, sent.missing, sent.never.total()), (true, 0, 0));
    assert!(world.held().await.values().all(Option::is_some));
}

/// A row changed since it was sent waits — counted missing, not left for
/// good — while a plan is still to send it again: a change of it not done
/// yet, its replica's provisioning not done yet, or the row set aside for
/// its replica, which the retry carries.
#[sqlx::test(migrations = false)]
async fn a_row_changed_since_it_was_sent_waits_while_a_plan_is_to_send_it(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    let changed: Uuid = sqlx::query_scalar(
        "UPDATE fixture.items SET name = name || ' (changed)' \
          WHERE id = (SELECT id FROM fixture.items ORDER BY id LIMIT 1) RETURNING id",
    )
    .fetch_one(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.notes SET done_at = now() WHERE done_at IS NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    let replicas: Vec<Uuid> =
        sqlx::query_scalar("SELECT replica_id FROM sync.replicas ORDER BY replica_id")
            .fetch_all(&world.pool)
            .await
            .unwrap();
    // The first replica to be provisioned again; the row set aside for the
    // second; nothing for the third.
    sqlx::query("INSERT INTO sync.notes (kind, replica_id) VALUES ('resync', $1)")
        .bind(replicas[0])
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO sync.quarantine (replica_id, relation, row_key, cause, reason) \
         VALUES ($1, 'items', $2, 'server', 'a test')",
    )
    .bind(replicas[1])
    .bind(changed.to_string())
    .execute(&world.pool)
    .await
    .unwrap();
    while !world.step(100).await.ended {}
    let after = world.baseline().await;
    assert_eq!(
        (after.done, after.missing),
        (false, 9),
        "every row of the first replica, the changed one of the second"
    );
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            stale: 1,
            ..Default::default()
        },
        "the third replica's"
    );
    // A change of the row noted, not planned yet: every replica's waits,
    // the next sweep finds.
    sqlx::query("DELETE FROM sync.quarantine")
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE sync.notes SET done_at = now() WHERE kind = 'resync'")
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.items SET name = name || ' again' WHERE id = $1")
        .bind(changed)
        .execute(&world.pool)
        .await
        .unwrap();
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(again(&mut conn).await.unwrap());
    assert_eq!(
        world.unhashable().await,
        Vec::<String>::new(),
        "looked at again"
    );
    while !world.step(100).await.ended {}
    let anew = world.baseline().await;
    assert_eq!((anew.done, anew.missing, anew.never.total()), (false, 3, 0));
}

/// A row gone from the server — its delete planned without taking it from
/// its replica, which did not refuse it — is left without a fingerprint for
/// good: counted apart, not missing.
#[sqlx::test(migrations = false)]
async fn a_row_gone_from_the_server_is_left_for_good(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    sqlx::query(
        "DELETE FROM fixture.items WHERE id = (SELECT id FROM fixture.items ORDER BY id LIMIT 1)",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    // Its delete still to go: it waits.
    while !world.step(100).await.ended {}
    let waiting = world.baseline().await;
    assert_eq!(
        (waiting.done, waiting.missing, waiting.never.gone),
        (false, 3, 0)
    );
    sqlx::query("UPDATE sync.notes SET done_at = now() WHERE done_at IS NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(again(&mut conn).await.unwrap());
    while !world.step(100).await.ended {}
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing, after.hashed), (true, 0, 21));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            gone: 3,
            ..Default::default()
        }
    );
}

/// A row of a replica no audience of this build declares, or of a table
/// its audience does not hold, is left without a fingerprint for good:
/// nothing the engine plans sends it.
#[sqlx::test(migrations = false)]
async fn a_row_of_no_audience_is_left_for_good(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    sqlx::query(
        "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence) \
         SELECT DISTINCT ON (row_key) $1, 'items', row_key, noted, sequence FROM sync.held \
          WHERE relation = 'items' \
         UNION ALL \
         SELECT replica_id, 'undeclared', row_key, noted, sequence FROM sync.held \
          WHERE relation = 'cards'",
    )
    .bind(Uuid::now_v7())
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.baseline SET total = total + 16")
        .execute(&world.pool)
        .await
        .unwrap();
    while !world.step(10).await.ended {}
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing, after.hashed), (true, 0, 24));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            no_audience: 16,
            ..Default::default()
        }
    );
}

/// The job is done once the only rows without a fingerprint are those that
/// will never have one — each counted under its why — and those their
/// replicas refused; and not before, while one that may still have one is
/// ahead of the sweep.
#[sqlx::test(migrations = false)]
async fn the_job_is_done_while_only_rows_that_never_will_are_left(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    // One card refused; an item gone and another changed, their notes done
    // without a send; a key that no longer parses; a replica of no audience.
    sqlx::query(
        "UPDATE sync.held SET refused = sequence \
          WHERE (relation, row_key, replica_id) = \
                (SELECT relation, row_key, replica_id FROM sync.held \
                  WHERE relation = 'cards' ORDER BY row_key, replica_id LIMIT 1)",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query(
        "DELETE FROM fixture.items WHERE id = (SELECT id FROM fixture.items ORDER BY id LIMIT 1)",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE fixture.items SET name = name || ' (changed)' \
          WHERE id = (SELECT id FROM fixture.items ORDER BY id DESC LIMIT 1)",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.notes SET done_at = now() WHERE done_at IS NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence) \
         SELECT replica_id, relation, 'not|a|key', noted, sequence FROM sync.held \
          WHERE relation = 'items' LIMIT 1",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence) \
         SELECT $1, relation, row_key, noted, sequence FROM sync.held \
          WHERE relation = 'cards' LIMIT 1",
    )
    .bind(Uuid::now_v7())
    .execute(&world.pool)
    .await
    .unwrap();
    world.as_upgraded().await;
    // Half-way, not done: rows that may still have one are ahead.
    world.step(10).await;
    let midway = world.baseline().await;
    assert!(!midway.done);
    assert!(midway.missing > 0);
    while !world.step(10).await.ended {}
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing), (true, 0));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            no_audience: 1,
            unparsable_key: 1,
            gone: 3,
            stale: 3,
        }
    );
    assert_eq!(after.hashed, 26 - 1 - 8);
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(!again(&mut conn).await.unwrap(), "nothing to sweep again");
    assert_eq!(world.baseline().await, after, "and stays done");
}

/// A row changed since it was sent with nothing to send it again is left
/// for good whether it encodes now or not: its table not loading does not
/// keep it missing, nor the job from being done.
#[sqlx::test(migrations = false)]
async fn a_row_changed_and_not_sent_again_is_left_for_good_though_it_does_not_encode(
    pool: crate::DbPool,
) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    let changed: Uuid = sqlx::query_scalar(
        "UPDATE fixture.items SET name = name || ' (changed)' \
          WHERE id = (SELECT id FROM fixture.items ORDER BY id LIMIT 1) RETURNING id",
    )
    .fetch_one(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.notes SET done_at = now() WHERE done_at IS NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    // Only its rows without a fingerprint, and its table not loading.
    sqlx::raw_sql(&format!(
        "UPDATE sync.held SET sent_hash = NULL WHERE row_key = '{changed}'; \
         UPDATE sync.baseline SET total = 3; \
         ALTER TABLE fixture.items RENAME COLUMN name TO title;"
    ))
    .execute(&world.pool)
    .await
    .unwrap();
    while !world.step(100).await.ended {}
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing), (true, 0));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            stale: 3,
            ..Default::default()
        }
    );
}

/// A key that parses but is not written as the engine writes its table's
/// key — a type changed since it was sent — is another row's on the
/// server: it is counted unreadable, not gone.
#[sqlx::test(migrations = false)]
async fn a_key_not_written_as_the_engine_writes_it_is_unparsable(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    sqlx::query(
        "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence) \
         SELECT replica_id, relation, upper(row_key), noted, sequence FROM sync.held \
          WHERE relation = 'items' LIMIT 1",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.baseline SET total = total + 1")
        .execute(&world.pool)
        .await
        .unwrap();
    while !world.step(100).await.ended {}
    let after = world.baseline().await;
    assert_eq!((after.done, after.missing, after.hashed), (true, 0, 24));
    assert_eq!(
        after.never,
        crate::status::Unhashable {
            unparsable_key: 1,
            ..Default::default()
        }
    );
}

/// The rows of a replica to be provisioned again wait for it, changed or
/// not: what it holds may not be what this build sends — a build that
/// declares otherwise asks for it — and the provisioning sends every one
/// of them, with its fingerprint.
#[sqlx::test(migrations = false)]
async fn the_rows_of_a_replica_to_be_provisioned_again_wait_for_it(pool: crate::DbPool) {
    let world = World::new(pool).await;
    world.rows().await;
    world.settle().await;
    world.as_upgraded().await;
    let replica: Uuid =
        sqlx::query_scalar("SELECT replica_id FROM sync.replicas ORDER BY replica_id LIMIT 1")
            .fetch_one(&world.pool)
            .await
            .unwrap();
    sqlx::query("INSERT INTO sync.notes (kind, replica_id) VALUES ('resync', $1)")
        .bind(replica)
        .execute(&world.pool)
        .await
        .unwrap();
    while !world.step(100).await.ended {}
    for ((holder, table, key), hash) in &world.held().await {
        assert_eq!(hash.is_none(), *holder == replica, "{table} {key}");
    }
    let after = world.baseline().await;
    assert_eq!(
        (after.done, after.missing, after.never.total()),
        (false, 8, 0)
    );
    // Provisioned, every row of it fingerprinted by the send.
    world.settle().await;
    let done = world.baseline().await;
    assert_eq!((done.done, done.missing), (true, 0));
    assert!(world.held().await.values().all(Option::is_some));
}

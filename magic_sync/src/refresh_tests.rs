//! Schema changes, deploy by deploy, against replicas as the protocol says
//! they behave: each case says exactly how many rows travel, that every
//! replica ends holding what the server would send it now — row by row and
//! value by value — that nothing is swept, that an edit made while a refresh
//! runs arrives as it ended, and that a relay cut between two batches goes
//! on with nothing missed and nothing sent twice. (The cases of plan §4.7;
//! 15 to 17, the replicas' versions and the host's schema version, are with
//! that part; 19, replicas suspended or pending, with the lifecycle's.)

use crate::envelope::{Body, ToReplica};
use crate::model::{Model, Rules, Wire};
use crate::plan::{Allowed, Declared, Engine, Replicas};
use crate::relay::{Bound, Relay, BUFFERED};
use crate::row::Table;
use crate::wire::{Codec, MapError};
use prost::Message as _;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const SCHEMA: &str = "
CREATE SCHEMA fixture;
CREATE TABLE fixture.t_replicas (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, live BOOLEAN NOT NULL);
CREATE TABLE fixture.lists (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL,
    stamped TIMESTAMPTZ NOT NULL DEFAULT '2026-12-19 10:00:00.5+00');
CREATE TABLE fixture.cards (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, list_id UUID REFERENCES fixture.lists (id),
    title VARCHAR(50) NOT NULL, code TEXT NOT NULL, shown BOOLEAN NOT NULL DEFAULT true);
CREATE INDEX ON fixture.cards (list_id);
CREATE VIEW fixture.shown_cards AS SELECT * FROM fixture.cards WHERE shown;
CREATE TABLE fixture.tags (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL, weight INTEGER NOT NULL);
";

const REPLICAS: Replicas = Replicas::new("fixture.t_replicas", "t_replicas")
    .live("live")
    .partitioned_by("partition_id");

/// The replicas live by another condition: which replica is which may
/// change.
const RELIVED: Replicas = Replicas::new("fixture.t_replicas", "t_replicas")
    .live("live IS TRUE")
    .partitioned_by("partition_id");

#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "lists",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct List {
    id: Uuid,
    partition_id: Uuid,
    name: String,
    stamped: chrono::DateTime<chrono::Utc>,
}

/// The cards as the first deploy declares them.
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
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
}

/// A column added, null unless filled.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardNote {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
    note: Option<String>,
}

/// A column added with a default that is not null.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardFlag {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
    flag: bool,
}

/// `shown` dropped.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardUnshown {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
}

/// `code` a number.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardNumbered {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: i64,
    shown: bool,
}

/// Held only while shown: another rule.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast",
    active = "fixture.shown_cards"
)]
struct ShownCard {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
}

/// Read from a view that writes some titles otherwise.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast",
    from = "fixture.cards_read"
)]
struct ReadCard {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
}

/// Keyed by its partition too: another key.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast",
    key = "partition_id, id"
)]
struct RekeyedCard {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
}

/// A table that travels as a protobuf message, its weight a 32-bit
/// integer.
#[derive(sqlx::FromRow, Clone, Debug, crate::Row)]
#[row(
    table = "tags",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Tag {
    id: Uuid,
    partition_id: Uuid,
    name: String,
    weight: i32,
}

/// The weight a 64-bit integer: the message is the same.
#[derive(sqlx::FromRow, Clone, Debug, crate::Row)]
#[row(
    table = "tags",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct WideTag {
    id: Uuid,
    partition_id: Uuid,
    name: String,
    weight: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct TagRow {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(string, tag = "2")]
    partition_id: String,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(int64, tag = "4")]
    weight: i64,
}

fn tag_to_wire(t: Tag) -> Result<TagRow, MapError> {
    Ok(TagRow {
        id: t.id.to_string(),
        partition_id: t.partition_id.to_string(),
        name: t.name,
        weight: i64::from(t.weight),
    })
}

fn tag_from_wire(m: TagRow) -> Result<Tag, MapError> {
    Ok(Tag {
        id: m.id.parse()?,
        partition_id: m.partition_id.parse()?,
        name: m.name,
        weight: i32::try_from(m.weight)?,
    })
}

fn wide_to_wire(t: WideTag) -> Result<TagRow, MapError> {
    Ok(TagRow {
        id: t.id.to_string(),
        partition_id: t.partition_id.to_string(),
        name: t.name,
        weight: t.weight,
    })
}

/// The next version of the mapping: a heavy tag's name in capitals.
fn shouting_to_wire(t: WideTag) -> Result<TagRow, MapError> {
    let name = if t.weight >= 100 {
        t.name.to_uppercase()
    } else {
        t.name
    };
    Ok(TagRow {
        id: t.id.to_string(),
        partition_id: t.partition_id.to_string(),
        name,
        weight: t.weight,
    })
}

fn wide_from_wire(m: TagRow) -> Result<WideTag, MapError> {
    Ok(WideTag {
        id: m.id.parse()?,
        partition_id: m.partition_id.parse()?,
        name: m.name,
        weight: m.weight,
    })
}

fn lists() -> Codec<()> {
    Codec::json::<List>(None)
}

fn tags() -> Codec<()> {
    Codec::new::<Tag, TagRow>(tag_to_wire, tag_from_wire, None)
}

fn wide_tags() -> Codec<()> {
    Codec::new::<WideTag, TagRow>(wide_to_wire, wide_from_wire, None)
}

/// The first deploy: lists, cards and tags.
fn first() -> Vec<Codec<()>> {
    vec![lists(), Codec::json::<Card>(None), tags()]
}

/// What every replica was sent, counted as it applied it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Sent {
    /// Rows to hold, outside a snapshot.
    upserts: usize,
    /// Rows to let go of, outside a snapshot.
    deletes: usize,
    /// Snapshots ended: each sweeps what it named.
    sweeps: usize,
}

impl std::ops::Sub for Sent {
    type Output = Sent;
    fn sub(self, before: Sent) -> Sent {
        Sent {
            upserts: self.upserts - before.upserts,
            deletes: self.deletes - before.deletes,
            sweeps: self.sweeps - before.sweeps,
        }
    }
}

/// The server, its relay, and four replicas — two in each of two
/// partitions — as the protocol says they behave.
struct World {
    pool: crate::DbPool,
    engine: Engine,
    codecs: Vec<Codec<()>>,
    partitions: [Uuid; 2],
    replicas: BTreeMap<Uuid, Model>,
    wire: Wire,
    sent: Sent,
    /// Keys of a table a refresh goes past per pass.
    batch: i64,
    /// Whether the replicas keep a row the server lets go of.
    keeps: fn(&str, &[u8]) -> bool,
    /// Whether the replicas refuse a row the server sends.
    refuses: fn(&str, &[u8]) -> bool,
}

async fn world(pool: crate::DbPool) -> World {
    // No statement kept prepared across a deploy's DDL: a process of the
    // new build has connections of its own.
    let options = (*pool.connect_options())
        .clone()
        .statement_cache_capacity(0);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .expect("a pool");
    let mut conn = pool.acquire().await.expect("a connection");
    crate::plan::tests::install(&mut conn).await;
    sqlx::raw_sql(SCHEMA)
        .execute(&mut *conn)
        .await
        .expect("schema");
    let partitions = [Uuid::now_v7(), Uuid::now_v7()];
    let mut replicas = BTreeMap::new();
    for partition in partitions {
        for _ in 0..2 {
            let id = Uuid::now_v7();
            sqlx::query(
                "INSERT INTO fixture.t_replicas (id, partition_id, live) VALUES ($1, $2, true)",
            )
            .bind(id)
            .bind(partition)
            .execute(&mut *conn)
            .await
            .expect("a replica");
            replicas.insert(id, Model::default());
        }
    }
    drop(conn);
    let codecs = crate::wish::with_wishes(first()).expect("the codecs");
    let engine = deployed(&pool, &codecs, REPLICAS, Allowed::default())
        .await
        .expect("the first deploy");
    let mut world = World {
        pool,
        engine,
        codecs,
        partitions,
        replicas,
        wire: Wire::new(0x5EED),
        sent: Sent::default(),
        batch: 3,
        keeps: |_, _| false,
        refuses: |_, _| false,
    };
    // Every partition: lists, and cards on them, with codes.
    for (p, partition) in partitions.into_iter().enumerate() {
        let list = Uuid::now_v7();
        world
            .exec(&format!(
                "INSERT INTO fixture.lists (id, partition_id, name) \
                 VALUES ('{list}', '{partition}', 'list {p}'); \
                 INSERT INTO fixture.cards (id, partition_id, list_id, title, code) \
                 SELECT gen_random_uuid(), '{partition}', '{list}', 'card ' || n, \
                        CASE WHEN n <= 2 THEN '00' || n ELSE n::text END \
                   FROM generate_series(1, 10) AS n; \
                 INSERT INTO fixture.tags SELECT gen_random_uuid(), '{partition}', 'tag ' || n, n * 30 \
                   FROM generate_series(1, 4) AS n;"
            ))
            .await;
    }
    world.settle().await;
    world.check().await;
    world
}

/// The engine of `codecs`, installed as a deploy installs it, in one
/// transaction: refused as a deploy is.
async fn deployed(
    pool: &crate::DbPool,
    codecs: &[Codec<()>],
    replicas: Replicas,
    allowed: Allowed,
) -> Result<Engine, crate::Error> {
    let tables: Vec<&Table> = codecs.iter().map(|c| &c.table).collect();
    let mut tx = pool.begin().await.expect("a transaction");
    let engine = Engine::install(
        &mut tx,
        &[Declared {
            name: "test",
            replicas,
            tables,
            allowed,
        }],
    )
    .await?;
    tx.commit().await.expect("installed");
    Ok(engine)
}

impl World {
    fn relay(&self) -> Relay<'_, ()> {
        Relay {
            engine: &self.engine,
            codecs: vec![&self.codecs],
            limits: crate::envelope::Limits::default(),
            batch: 100,
            timeout: std::time::Duration::from_secs(5),
            backoff: crate::run::Backoff::new(
                std::time::Duration::from_secs(2),
                std::time::Duration::from_secs(900),
            ),
            bound: Bound {
                messages: 10_000,
                bytes: 1 << 30,
            },
            concurrency: 4,
            buffered: BUFFERED,
            refresh_batch: self.batch,
            turns: None,
        }
    }

    async fn exec(&self, sql: &str) {
        sqlx::raw_sql(sql)
            .execute(&self.pool)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql)
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// A deploy of `codecs`, its schema changed first by `ddl`.
    async fn deploy(&mut self, ddl: &str, codecs: Vec<Codec<()>>) {
        self.try_deploy(ddl, codecs, REPLICAS, Allowed::default())
            .await
            .expect("deployed");
    }

    async fn try_deploy(
        &mut self,
        ddl: &str,
        codecs: Vec<Codec<()>>,
        replicas: Replicas,
        allowed: Allowed,
    ) -> Result<(), crate::Error> {
        self.exec(ddl).await;
        let codecs = crate::wish::with_wishes(codecs).expect("the codecs");
        self.engine = deployed(&self.pool, &codecs, replicas, allowed).await?;
        self.codecs = codecs;
        Ok(())
    }

    /// One pass: looked at, recorded, sent, applied by every replica and
    /// what each has to say filed. Answers whether it did anything.
    async fn pass(&mut self) -> bool {
        let did = self.record(true).await;
        self.deliver().await;
        did
    }

    /// The first half of a pass, committed — or cut, the relay gone before
    /// it commits. Answers whether it did anything.
    async fn record(&mut self, commit: bool) -> bool {
        let relay = self.relay();
        let mut tx = self.pool.begin().await.expect("a transaction");
        relay.engine.observe(&mut tx).await.expect("observed");
        tx.commit().await.expect("commit");
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await
            .expect("a transaction");
        let outcome = relay.record(&mut tx).await.expect("recorded");
        assert!(outcome.parked.is_empty(), "parked: {:?}", outcome.parked);
        if commit {
            tx.commit().await.expect("commit");
        }
        let mut conn = self.pool.acquire().await.expect("a connection");
        relay
            .publish(&mut conn, &self.wire)
            .await
            .expect("published");
        outcome.done + outcome.refreshed + outcome.written > 0
    }

    /// Every message waiting, applied in order, counted; and what each
    /// replica has to tell the server filed.
    async fn deliver(&mut self) {
        let replicas: Vec<Uuid> = self.replicas.keys().copied().collect();
        for replica in replicas {
            while let Some(bytes) = self.wire.next(replica) {
                let message = ToReplica::decode(bytes.as_slice()).expect("a message");
                match message.body {
                    Some(Body::Down(down)) if down.snapshot_id.is_empty() => {
                        for table in &down.tables {
                            self.sent.upserts += table.upserts.len();
                            self.sent.deletes += table.deletes.len();
                        }
                    }
                    Some(Body::EndSnapshot(_)) => self.sent.sweeps += 1,
                    _ => {}
                }
                let model = self.replicas.get_mut(&replica).expect("modelled");
                model.receive(
                    &bytes,
                    &Rules {
                        keeps: self.keeps,
                        refuses: self.refuses,
                        ..Rules::ANY
                    },
                );
                self.wire.acknowledge(replica);
            }
            let Some(up) = self.replicas[&replica].up() else {
                continue;
            };
            crate::fixtures::file(&self.pool, &self.codecs, &up, replica, &()).await;
            self.replicas
                .get_mut(&replica)
                .expect("modelled")
                .delivered(&up);
        }
    }

    /// Passes until one does nothing; answers what they sent.
    async fn settle(&mut self) -> Sent {
        let before = self.sent;
        for _ in 0..200 {
            if !self.pass().await && self.wire.empty() {
                return self.sent - before;
            }
        }
        panic!("the system did not settle");
    }

    /// Every replica holds what the server would send it now, row by row
    /// and value by value — a column it holds that the server no longer
    /// sends is its own until its migration drops it, and a column it lacks
    /// is null — and the engine records it holding exactly that.
    async fn check(&self) {
        let mut conn = self.pool.acquire().await.expect("a connection");
        let planner = self.engine.only();
        for (replica, model) in &self.replicas {
            let expected = self.wanted(&mut conn, *replica).await;
            // What a replica keeps of a table it is no longer sent is its
            // own: the server lets go of it, and sends it nothing of it.
            let declared: BTreeSet<&str> =
                planner.order.iter().map(|&i| planner.table(i)).collect();
            let held: BTreeSet<(String, String)> = model
                .rows
                .keys()
                .filter(|(t, _)| declared.contains(t.as_str()))
                .cloned()
                .collect();
            let wanted: BTreeSet<(String, String)> = expected.keys().cloned().collect();
            assert!(
                held == wanted,
                "{replica} holds the rows it should: more {:?}, fewer {:?}",
                held.difference(&wanted).collect::<Vec<_>>(),
                wanted.difference(&held).collect::<Vec<_>>()
            );
            for (row, bytes) in &expected {
                let holds = &model.rows[row];
                if row.0 == "tags" {
                    assert_eq!(
                        TagRow::decode(holds.as_slice()).expect("a tag"),
                        TagRow::decode(bytes.as_slice()).expect("a tag"),
                        "{replica} {row:?}"
                    );
                    continue;
                }
                let now: serde_json::Map<String, Value> =
                    serde_json::from_slice(bytes).expect("an object");
                let mut kept: serde_json::Map<String, Value> =
                    serde_json::from_slice(holds).expect("an object");
                let columns: Vec<&str> = self
                    .codecs
                    .iter()
                    .find(|c| c.table.name == row.0)
                    .expect("its codec")
                    .table
                    .columns
                    .iter()
                    .map(|c| c.name)
                    .collect();
                kept.retain(|name, value| columns.contains(&name.as_str()) && !value.is_null());
                assert_eq!(kept, now, "{replica} holds {row:?} as the server sends it");
            }
            let recorded: BTreeSet<(String, String)> = sqlx::query_as(
                "SELECT relation, row_key FROM sync.held WHERE replica_id = $1 \
                   AND relation <> 'sync_wishes'",
            )
            .bind(replica)
            .fetch_all(&mut *conn)
            .await
            .expect("held")
            .into_iter()
            .collect();
            assert_eq!(recorded, held, "{replica} recorded holding what it holds");
            let unhashed: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM sync.held WHERE replica_id = $1 AND sent_hash IS NULL",
            )
            .bind(replica)
            .fetch_one(&mut *conn)
            .await
            .expect("fingerprints");
            assert_eq!(unhashed, 0, "every row held fingerprinted");
        }
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sync.notes WHERE done_at IS NULL \
               AND kind IN ('refresh', 'rebase', 'reruled')",
        )
        .fetch_one(&mut *conn)
        .await
        .expect("pending");
        assert_eq!(pending, 0, "every refresh done");
    }

    /// What every replica should hold now, by replica, table and key: the
    /// bytes the server would send it.
    async fn expected(&self) -> BTreeMap<(Uuid, String, String), Vec<u8>> {
        let mut conn = self.pool.acquire().await.expect("a connection");
        let mut out = BTreeMap::new();
        for replica in self.replicas.keys() {
            for ((table, key), bytes) in self.wanted(&mut conn, *replica).await {
                out.insert((*replica, table, key), bytes);
            }
        }
        out
    }

    /// What `replica` should hold, by table and key, as the server would
    /// send it: what the rules send it, then what those rows need — the
    /// comments that follow its cards, the boards its cards point at.
    async fn wanted(
        &self,
        conn: &mut crate::Conn,
        replica: Uuid,
    ) -> BTreeMap<(String, String), Vec<u8>> {
        let planner = self.engine.only();
        let mut out: BTreeMap<(String, String), Vec<u8>> = BTreeMap::new();
        let mut keys_of: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for &i in &planner.order {
            let keys: Vec<String> = planner
                .wanted(conn, i, None, Some(&[replica]))
                .await
                .expect("wanted")
                .into_iter()
                .map(|(_, k)| k)
                .collect();
            keys_of.insert(i, keys);
        }
        let cards: Vec<Uuid> = planner
            .index("cards")
            .map(|i| {
                keys_of[&i]
                    .iter()
                    // A card keyed by its partition too: its id is last.
                    .map(|k| k.rsplit('|').next().unwrap_or(k).parse().expect("a card"))
                    .collect()
            })
            .unwrap_or_default();
        for (table, sql) in [
            (
                "comments",
                "SELECT id::text FROM fixture.comments WHERE card_id = ANY($1)",
            ),
            (
                "boards",
                "SELECT DISTINCT board_id::text FROM fixture.cards \
                  WHERE id = ANY($1) AND board_id IS NOT NULL",
            ),
        ] {
            if let Some(i) = planner.index(table) {
                let keys: Vec<String> = sqlx::query_scalar(sql)
                    .bind(&cards)
                    .fetch_all(&mut *conn)
                    .await
                    .expect("what the cards need");
                keys_of.insert(i, keys);
            }
        }
        for (i, keys) in keys_of {
            if keys.is_empty() {
                continue;
            }
            let encoded = planner
                .encode(conn, &self.codecs, i, &keys, usize::MAX)
                .await
                .expect("encoded");
            assert!(encoded.failed.is_empty(), "{:?}", encoded.failed);
            for (key, bytes) in encoded.rows {
                out.insert((planner.table(i).to_owned(), key), bytes);
            }
        }
        out
    }

    /// How many cards every replica holds, all told.
    fn cards_held(&self) -> usize {
        self.replicas
            .values()
            .map(|m| m.rows.keys().filter(|(t, _)| t == "cards").count())
            .sum()
    }
}

/// Settles after a deploy, cut once mid-way — after a pass, one that
/// records and never commits — and with an edit made between two batches,
/// which arrives as it ended; answers what travelled, the edit's row
/// included (once per replica of its partition: 2). The card edited is the
/// tenth, whose code no deploy writes otherwise: its keys are random, and
/// one the deploy sends anyway would travel once, not twice.
async fn refreshed(world: &mut World) -> Sent {
    let before = world.sent;
    world.pass().await;
    let cut = world.sent;
    world.record(false).await;
    world.deliver().await;
    assert_eq!(
        world.sent - cut,
        Sent::default(),
        "a pass cut sends nothing"
    );
    let partition = world.partitions[0];
    world
        .exec(&format!(
            "UPDATE fixture.cards SET title = 'edited' \
              WHERE id = (SELECT id FROM fixture.cards WHERE partition_id = '{partition}' \
                           ORDER BY title IN ('card 10', 'edited') DESC, id LIMIT 1)"
        ))
        .await;
    world.settle().await;
    world.check().await;
    let edited: i64 = world
        .count(
            "SELECT count(*) FROM sync.held h JOIN fixture.cards c ON h.row_key = c.id::text \
                 WHERE c.title = 'edited'",
        )
        .await;
    assert_eq!(edited, 2, "the edit held where it goes");
    world.sent - before
}

/// 1. A column added, nullable and empty: nothing travels.
#[sqlx::test(migrations = false)]
async fn a_column_added_empty_sends_nothing(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.cards ADD COLUMN note TEXT",
            vec![lists(), Codec::json::<CardNote>(None), tags()],
        )
        .await;
    let sent = refreshed(&mut world).await;
    assert_eq!(
        sent,
        Sent {
            upserts: 2,
            ..Sent::default()
        },
        "the edit alone"
    );
}

/// 2. A column added, filled in k rows: those k, to each replica holding
/// them.
#[sqlx::test(migrations = false)]
async fn a_column_added_with_values_sends_those_rows(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let partition = world.partitions[1];
    world
        .deploy(
            &format!(
                "ALTER TABLE fixture.cards ADD COLUMN note TEXT; \
                 UPDATE fixture.cards SET note = 'n' WHERE partition_id = '{partition}' \
                   AND code IN ('3', '4', '5');"
            ),
            vec![lists(), Codec::json::<CardNote>(None), tags()],
        )
        .await;
    // The backfill noted its rows too: they go as the changes they are,
    // whichever comes first, once.
    let sent = refreshed(&mut world).await;
    assert_eq!(
        sent.upserts,
        3 * 2 + 2,
        "three rows, two replicas, and the edit"
    );
    assert_eq!(sent.sweeps, 0);
}

/// 2 (the backfill unnoted). A column added and filled where no trigger
/// sees it — a migration that disables them, say: the refresh finds the k
/// rows by their bytes.
#[sqlx::test(migrations = false)]
async fn a_column_filled_behind_the_engines_back_is_found_by_its_bytes(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let partition = world.partitions[1];
    world
        .deploy(
            &format!(
                "ALTER TABLE fixture.cards ADD COLUMN note TEXT; \
                 ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
                 UPDATE fixture.cards SET note = 'n' WHERE partition_id = '{partition}' \
                   AND code IN ('3', '4', '5'); \
                 ALTER TABLE fixture.cards ENABLE TRIGGER USER;"
            ),
            vec![lists(), Codec::json::<CardNote>(None), tags()],
        )
        .await;
    let sent = refreshed(&mut world).await;
    assert_eq!(
        sent,
        Sent {
            upserts: 3 * 2 + 2,
            ..Sent::default()
        }
    );
}

/// 3. A column added with a default that is not null: every row of the
/// table changes, and travels — which a nullable column, filled after,
/// avoids.
#[sqlx::test(migrations = false)]
async fn a_column_added_with_a_default_sends_every_row(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let held = world.cards_held();
    world
        .deploy(
            "ALTER TABLE fixture.cards ADD COLUMN flag BOOLEAN NOT NULL DEFAULT false",
            vec![lists(), Codec::json::<CardFlag>(None), tags()],
        )
        .await;
    let sent = refreshed(&mut world).await;
    // The edit's row went once with the refresh or after it, again with
    // its own change: at most twice per replica.
    assert!(
        (held..=held + 2).contains(&sent.upserts),
        "{sent:?} for {held}"
    );
    assert_eq!(sent.sweeps, 0, "no snapshot");
}

/// 4. A column dropped: nothing travels, and the fingerprints are taken
/// again — the replicas keep the column until their own migration.
#[sqlx::test(migrations = false)]
async fn a_column_dropped_sends_nothing_and_takes_the_fingerprints_again(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "DROP VIEW fixture.shown_cards; ALTER TABLE fixture.cards DROP COLUMN shown",
            vec![lists(), Codec::json::<CardUnshown>(None), tags()],
        )
        .await;
    let sent = refreshed(&mut world).await;
    let noted: Vec<String> =
        sqlx::query_scalar("SELECT kind FROM sync.notes WHERE kind IN ('refresh', 'rebase')")
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(noted, ["rebase"]);
    assert_eq!(
        sent,
        Sent {
            upserts: 2,
            ..Sent::default()
        },
        "the edit alone"
    );
    // Every fingerprint is of the row as it is sent now.
    let mut conn = world.pool.acquire().await.unwrap();
    let planner = world.engine.only();
    let i = planner.index("cards").unwrap();
    let held: Vec<(String, i64)> =
        sqlx::query_as("SELECT row_key, sent_hash FROM sync.held WHERE relation = 'cards'")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    let keys: Vec<String> = held.iter().map(|(k, _)| k.clone()).collect();
    let encoded = planner
        .encode(&mut conn, &world.codecs, i, &keys, usize::MAX)
        .await
        .unwrap();
    for (key, hash) in held {
        assert_eq!(
            crate::baseline::sent_hash(true, &encoded.rows[&key]),
            hash,
            "{key}"
        );
    }
}

/// 5. A mapping changed with its version not raised is not seen: nothing
/// travels, and the replicas keep what the earlier mapping wrote — the
/// host's test of a mapping's bytes is what catches it, which is why a host
/// keeps one. The version raised, the rows the mapping changes travel.
#[sqlx::test(migrations = false)]
async fn a_mapping_changed_without_its_version_is_not_seen(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![lists(), Codec::json::<Card>(None), wide_tags()],
        )
        .await;
    assert_eq!(world.settle().await, Sent::default(), "the same bytes");
    world
        .deploy(
            "",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None),
            ],
        )
        .await;
    assert_eq!(world.settle().await, Sent::default(), "not seen");
    world
        .deploy(
            "",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    // Every replica maps the table at the version declared.
    world.all_say("tags", "2").await;
    // Weights 120 in each partition: one tag each, two replicas each.
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 4,
            ..Sent::default()
        }
    );
    world.check().await;
}

/// 6. A type that changes nothing that travels — a longer `varchar`, a
/// 32-bit integer made 64 in a message that carries 64 — sends nothing.
#[sqlx::test(migrations = false)]
async fn a_type_that_writes_the_same_bytes_sends_nothing(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "DROP VIEW fixture.shown_cards; \
             ALTER TABLE fixture.cards ALTER COLUMN title TYPE VARCHAR(100); \
             CREATE VIEW fixture.shown_cards AS SELECT * FROM fixture.cards WHERE shown; \
             ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT;",
            vec![lists(), Codec::json::<Card>(None), wide_tags()],
        )
        .await;
    assert_eq!(world.settle().await, Sent::default());
    world.check().await;
}

/// 7. Text made a number: only the rows whose value is written otherwise
/// travel — `001` becomes `1`, and `3` stays `3`.
#[sqlx::test(migrations = false)]
async fn a_type_that_writes_some_values_otherwise_sends_those(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "DROP VIEW fixture.shown_cards; \
             ALTER TABLE fixture.cards ALTER COLUMN code TYPE BIGINT USING code::bigint; \
             CREATE VIEW fixture.shown_cards AS SELECT * FROM fixture.cards WHERE shown;",
            vec![lists(), Codec::json::<CardNumbered>(None), tags()],
        )
        .await;
    let sent = refreshed(&mut world).await;
    // Codes 001 and 002, in each partition, to each of its two replicas;
    // and the edit.
    assert_eq!(
        sent,
        Sent {
            upserts: 2 * 2 * 2 + 2,
            ..Sent::default()
        }
    );
}

/// 7 (a precision). A time's precision lowered: the rows whose value it
/// rounds travel — every list, stamped half a second past.
#[sqlx::test(migrations = false)]
async fn a_precision_changed_sends_the_rows_it_rounds(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.lists ALTER COLUMN stamped TYPE TIMESTAMPTZ(0)",
            first(),
        )
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 2 * 2,
            ..Sent::default()
        },
        "a list in each partition, to its two replicas"
    );
    world.check().await;
}

/// 8. The version of a mapping raised, the mapping changing k rows: those
/// k travel.
#[sqlx::test(migrations = false)]
async fn a_mapping_of_another_version_sends_the_rows_it_changes(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    // Every replica maps the table at the version declared.
    world.all_say("tags", "2").await;
    let sent = refreshed(&mut world).await;
    assert_eq!(
        sent,
        Sent {
            upserts: 4 + 2,
            ..Sent::default()
        }
    );
}

/// 9. Another rule: the rows it now sends travel, the rows it no longer
/// sends are taken back, and the rest stay where they are.
#[sqlx::test(migrations = false)]
async fn a_rule_changed_sends_the_difference(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let partition = world.partitions[0];
    world
        .deploy(
            &format!(
                "ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
                 UPDATE fixture.cards SET shown = false WHERE partition_id = '{partition}' \
                   AND code IN ('3', '4'); \
                 ALTER TABLE fixture.cards ENABLE TRIGGER USER;"
            ),
            vec![lists(), Codec::json::<ShownCard>(None), tags()],
        )
        .await;
    let sent = world.settle().await;
    assert_eq!(
        sent,
        Sent {
            deletes: 2 * 2,
            ..Sent::default()
        },
        "two cards taken back from two replicas, nothing else"
    );
    world.check().await;
    // And back: they travel again.
    world
        .deploy("", vec![lists(), Codec::json::<Card>(None), tags()])
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 2 * 2,
            ..Sent::default()
        }
    );
    world.check().await;
}

/// 10. Read from a view that writes some rows otherwise: those travel.
#[sqlx::test(migrations = false)]
async fn a_row_read_otherwise_sends_the_rows_it_changes(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "CREATE VIEW fixture.cards_read AS \
               SELECT id, partition_id, list_id, \
                      CASE WHEN code = '7' THEN upper(title) ELSE title END::varchar(50) AS title, \
                      code, shown \
                 FROM fixture.cards",
            vec![lists(), Codec::json::<ReadCard>(None), tags()],
        )
        .await;
    let sent = refreshed(&mut world).await;
    assert_eq!(
        sent,
        Sent {
            upserts: 2 * 2 + 2,
            ..Sent::default()
        }
    );
}

/// 11. A table new to the audience: that table, whole, and nothing swept.
#[sqlx::test(migrations = false)]
async fn a_table_added_sends_that_table_alone(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "CREATE TABLE fixture.labels ( \
                 id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL); \
             INSERT INTO fixture.labels SELECT gen_random_uuid(), p.partition_id, 'label ' || n \
               FROM (SELECT DISTINCT partition_id FROM fixture.lists) p, \
                    generate_series(1, 3) AS n;",
            vec![
                lists(),
                Codec::json::<Card>(None),
                tags(),
                Codec::json::<Label>(None),
            ],
        )
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 3 * 4,
            ..Sent::default()
        },
        "three labels to each of four replicas"
    );
    world.check().await;
}

/// A table new to the audience.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "labels",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Label {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

/// A table new to the audience with no rule of its own — rows that follow
/// a card, a board cards point at — is sent as what brings it needs it:
/// the followers of every card a replica holds, the boards its cards point
/// at.
#[sqlx::test(migrations = false)]
async fn a_table_added_with_no_rule_of_its_own_is_sent_as_needed(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "CREATE TABLE fixture.comments ( \
                 id UUID PRIMARY KEY, partition_id UUID NOT NULL, \
                 card_id UUID NOT NULL REFERENCES fixture.cards (id), body TEXT NOT NULL); \
             CREATE INDEX ON fixture.comments (card_id); \
             INSERT INTO fixture.comments SELECT gen_random_uuid(), partition_id, id, 'said' \
               FROM fixture.cards WHERE code IN ('3', '4');",
            vec![
                lists(),
                Codec::json::<Card>(None),
                tags(),
                Codec::json::<Comment>(None),
            ],
        )
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 2 * 2 * 2,
            ..Sent::default()
        },
        "two comments a partition, to each of its two replicas"
    );
    world.check().await;
    world
        .deploy(
            "CREATE TABLE fixture.boards ( \
                 id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL); \
             INSERT INTO fixture.boards SELECT gen_random_uuid(), partition_id, 'board' \
               FROM fixture.lists; \
             INSERT INTO fixture.boards SELECT gen_random_uuid(), partition_id, 'unused' \
               FROM fixture.lists; \
             ALTER TABLE fixture.cards ADD COLUMN board_id UUID REFERENCES fixture.boards (id); \
             CREATE INDEX ON fixture.cards (board_id); \
             ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
             UPDATE fixture.cards c SET board_id = b.id FROM fixture.boards b \
              WHERE b.partition_id = c.partition_id AND b.name = 'board' AND c.code IN ('5', '6'); \
             ALTER TABLE fixture.cards ENABLE TRIGGER USER;",
            vec![
                lists(),
                Codec::json::<Board>(None),
                Codec::json::<CardOnBoard>(None),
                tags(),
                Codec::json::<Comment>(None),
            ],
        )
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: (1 + 2) * 2 * 2,
            ..Sent::default()
        },
        "the board two cards a partition point at, and those cards, to each replica"
    );
    world.check().await;
}

/// Follows a card.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "comments",
    schema = "fixture",
    mirror = "catalog",
    sync = "follows(card_id)"
)]
struct Comment {
    id: Uuid,
    partition_id: Uuid,
    card_id: Uuid,
    body: String,
}

/// What cards point at: no rule of its own.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(table = "boards", schema = "fixture", mirror = "catalog")]
struct Board {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

/// A card on a board.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardOnBoard {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
    board_id: Option<Uuid>,
}

/// A key column whose type changed — a scale, a length — writes keys
/// otherwise: refused as another key is, unless allowed.
#[sqlx::test(migrations = false)]
async fn a_key_column_retyped_is_refused_as_another_key(pool: crate::DbPool) {
    let world = world(pool).await;
    let planner = world.engine.only();
    let before = planner.shapes();
    let mut after = before.clone();
    let tags = after.tables.get_mut("tags").expect("tags");
    let at = tags
        .columns
        .iter()
        .position(|c| c == "id")
        .expect("its key");
    tags.types[at] = "numeric(12,3)".to_owned();
    let refused = planner.changes(Some(&before), &after).unwrap_err();
    assert!(
        refused.to_string().contains("allow_full_table(\"tags\")"),
        "{refused}"
    );
    let mut allowed = planner.clone();
    allowed.allowed.tables.push("tags");
    assert!(allowed.changes(Some(&before), &after).unwrap().reprovision);
}

/// A row set aside for one replica, tried again there, holds back no
/// other replica's refresh of it: the retry goes only where the row was
/// set aside.
#[sqlx::test(migrations = false)]
async fn a_retry_for_one_replica_holds_back_no_others_refresh(pool: crate::DbPool) {
    let mut world = world(pool).await;
    // The whole table in one batch: the retry is still pending as the
    // refresh goes past the row.
    world.batch = 100;
    let partition = world.partitions[0];
    let holders: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM fixture.t_replicas WHERE partition_id = $1 ORDER BY id")
            .bind(partition)
            .fetch_all(&world.pool)
            .await
            .unwrap();
    let card: Uuid =
        sqlx::query_scalar("SELECT id FROM fixture.cards WHERE partition_id = $1 AND code = '5'")
            .bind(partition)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    // The card changed with no send to come for the second holder, and set
    // aside for the first — which holds it no more as the server records
    // it — where a retry carries it.
    world
        .exec(&format!(
            "ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
             UPDATE fixture.cards SET title = 'changed' WHERE id = '{card}'; \
             ALTER TABLE fixture.cards ENABLE TRIGGER USER; \
             INSERT INTO sync.notes (kind, relation, row_key, done_at) \
             VALUES ('row', 'cards', '{card}', now()); \
             DELETE FROM sync.held WHERE replica_id = '{first}' AND row_key = '{card}'; \
             INSERT INTO sync.quarantine (replica_id, relation, row_key, cause, reason) \
             VALUES ('{first}', 'cards', '{card}', 'server', 'set aside'); \
             INSERT INTO sync.notes (kind, relation, row_key) VALUES ('retry', 'cards', '{card}');",
            first = holders[0]
        ))
        .await;
    world
        .deploy(
            "ALTER TABLE fixture.cards ADD COLUMN note TEXT",
            vec![lists(), Codec::json::<CardNote>(None), tags()],
        )
        .await;
    world.settle().await;
    world.check().await;
}

/// A table the audience held once, let go of, and held again: its
/// replicas may still hold rows of it the server deleted meanwhile, which
/// only a snapshot sweeps — refused unless allowed, and then every replica
/// is provisioned again, and holds what the server has.
#[sqlx::test(migrations = false)]
async fn a_table_held_again_is_provisioned_as_allowed(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy("", vec![lists(), Codec::json::<Card>(None)])
        .await;
    world.settle().await;
    world
        .exec("DELETE FROM fixture.tags WHERE name = 'tag 1'")
        .await;
    let refused = world
        .try_deploy("", first(), REPLICAS, Allowed::default())
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("allow_full_table(\"tags\")"),
        "{refused}"
    );
    world
        .try_deploy(
            "",
            first(),
            REPLICAS,
            Allowed {
                tables: vec!["tags"],
                reprovision: false,
            },
        )
        .await
        .expect("allowed");
    assert_eq!(
        world.settle().await.sweeps,
        4,
        "every replica, from scratch"
    );
    world.check().await;
}

/// A refresh under way, and a deploy that only drops a column of the same
/// table: the refresh goes on as one — what it had not gone past is still
/// to be sent — rather than taking the fingerprints of rows never sent.
#[sqlx::test(migrations = false)]
async fn a_refresh_under_way_stays_one_whatever_the_next_deploy_drops(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world.batch = 2;
    world
        .deploy(
            "ALTER TABLE fixture.cards ADD COLUMN note TEXT; \
             ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
             UPDATE fixture.cards SET note = 'n'; \
             ALTER TABLE fixture.cards ENABLE TRIGGER USER;",
            vec![lists(), Codec::json::<CardNote>(None), tags()],
        )
        .await;
    world.pass().await;
    world.pass().await;
    let pending: i64 = world
        .count("SELECT count(*) FROM sync.notes WHERE kind = 'refresh' AND done_at IS NULL")
        .await;
    assert_eq!(pending, 1, "under way");
    world
        .deploy(
            "DROP VIEW fixture.shown_cards; ALTER TABLE fixture.cards DROP COLUMN shown",
            vec![lists(), Codec::json::<CardNoteUnshown>(None), tags()],
        )
        .await;
    world.settle().await;
    world.check().await;
}

/// `shown` dropped, a note added.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct CardNoteUnshown {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    note: Option<String>,
}

/// A row a replica holds in a version older than the row, and no plan to
/// send it again — its change planned long ago left the replica its
/// version — is compared as any: a refresh sends it as the row is now.
#[sqlx::test(migrations = false)]
async fn a_row_held_older_and_never_to_be_sent_again_is_refreshed(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let partition = world.partitions[0];
    let card: Uuid =
        sqlx::query_scalar("SELECT id FROM fixture.cards WHERE partition_id = $1 AND code = '5'")
            .bind(partition)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    // The row changed, and its change done without a send: the replicas
    // hold their version.
    world
        .exec(&format!(
            "ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
             UPDATE fixture.cards SET title = 'changed' WHERE id = '{card}'; \
             ALTER TABLE fixture.cards ENABLE TRIGGER USER; \
             INSERT INTO sync.notes (kind, relation, row_key, done_at) \
             VALUES ('row', 'cards', '{card}', now());"
        ))
        .await;
    world
        .deploy(
            "ALTER TABLE fixture.cards ADD COLUMN note TEXT",
            vec![lists(), Codec::json::<CardNote>(None), tags()],
        )
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 2,
            ..Sent::default()
        },
        "the row as it is, to its two replicas"
    );
    world.check().await;
}

/// 12. A table dropped from the audience: nothing travels, and what the
/// engine kept of it is let go of.
#[sqlx::test(migrations = false)]
async fn a_table_dropped_sends_nothing(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy("", vec![lists(), Codec::json::<Card>(None)])
        .await;
    assert_eq!(world.settle().await, Sent::default());
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.held WHERE relation = 'tags'")
            .await,
        0
    );
    for model in world.replicas.values_mut() {
        model.rows.retain(|(t, _), _| t != "tags");
    }
    world.check().await;
}

/// 13. Another key, or another partition, is refused unless the host
/// allows it, naming what to do — and nothing is kept of the refused
/// deploy.
#[sqlx::test(migrations = false)]
async fn a_key_or_a_partition_changed_is_refused(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let refused = world
        .try_deploy("", first(), RELIVED, Allowed::default())
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("allow_reprovision"),
        "{refused}"
    );
    let rekey = "ALTER TABLE fixture.cards DROP CONSTRAINT cards_pkey CASCADE; \
                 ALTER TABLE fixture.cards ADD PRIMARY KEY (partition_id, id);";
    let refused = world
        .try_deploy(
            rekey,
            vec![lists(), Codec::json::<RekeyedCard>(None), tags()],
            REPLICAS,
            Allowed::default(),
        )
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("allow_full_table(\"cards\")"),
        "{refused}"
    );
    assert_eq!(
        world.settle().await,
        Sent::default(),
        "the old build runs on"
    );
}

/// 14. With the host's say, another key provisions every replica of the
/// audience again (the protocol has no snapshot of one table that does not
/// begin the replica's chain anew).
#[sqlx::test(migrations = false)]
async fn a_key_changed_as_allowed_provisions_the_audience(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .try_deploy(
            "ALTER TABLE fixture.cards DROP CONSTRAINT cards_pkey CASCADE; \
             ALTER TABLE fixture.cards ADD PRIMARY KEY (partition_id, id);",
            vec![lists(), Codec::json::<RekeyedCard>(None), tags()],
            REPLICAS,
            Allowed {
                tables: vec!["cards"],
                reprovision: false,
            },
        )
        .await
        .expect("allowed");
    let sent = world.settle().await;
    assert_eq!(sent.sweeps, 4, "every replica, from scratch");
    world.check().await;
}

/// 18. Several changes in one deploy — a column added and filled in some
/// rows, a table dropped, a rule changed — send the sum of each alone.
#[sqlx::test(migrations = false)]
async fn several_changes_send_what_each_sends(pool: crate::DbPool) {
    let mut world = world(pool).await;
    let partition = world.partitions[0];
    world.batch = 2;
    world
        .deploy(
            &format!(
                "ALTER TABLE fixture.cards DISABLE TRIGGER USER; \
                 ALTER TABLE fixture.cards ADD COLUMN note TEXT; \
                 UPDATE fixture.cards SET note = 'n' WHERE code = '5'; \
                 UPDATE fixture.cards SET shown = false WHERE partition_id = '{partition}' \
                   AND code = '6'; \
                 ALTER TABLE fixture.cards ENABLE TRIGGER USER; \
                 CREATE OR REPLACE VIEW fixture.shown_cards AS \
                   SELECT id, partition_id, list_id, title, code, shown, note \
                     FROM fixture.cards WHERE shown;"
            ),
            vec![lists(), Codec::json::<ShownCardNote>(None)],
        )
        .await;
    let sent = refreshed(&mut world).await;
    // A note on card 5 in each partition, to its two replicas; card 6 of
    // the first taken back from its two; the tags let go of, unsent; and
    // the edit.
    assert_eq!(
        sent,
        Sent {
            upserts: 2 * 2 + 2,
            deletes: 2,
            sweeps: 0,
        }
    );
}

/// A column added, and held only while shown.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "cards",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast",
    active = "fixture.shown_cards"
)]
struct ShownCardNote {
    id: Uuid,
    partition_id: Uuid,
    list_id: Option<Uuid>,
    title: String,
    code: String,
    shown: bool,
    note: Option<String>,
}

/// 20. A deploy that changes how rows are written while the fingerprints
/// of what was sent are not all taken is refused: a row without one would
/// be taken for one the replica holds otherwise.
#[sqlx::test(migrations = false)]
async fn a_refresh_before_every_fingerprint_is_taken_is_refused(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .exec(
            "UPDATE sync.held SET sent_hash = NULL WHERE relation = 'cards'; \
             UPDATE sync.baseline SET relation = NULL, row_key = NULL, replica_id = NULL, \
               total = 1, passed = 0, began_at = NULL, ended_at = NULL;",
        )
        .await;
    let refused = world
        .try_deploy(
            "ALTER TABLE fixture.cards ADD COLUMN note TEXT",
            vec![lists(), Codec::json::<CardNote>(None), tags()],
            REPLICAS,
            Allowed::default(),
        )
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("fingerprints"), "{refused}");
    // A deploy that changes nothing written starts.
    world
        .try_deploy(
            "ALTER TABLE fixture.cards DROP COLUMN note",
            first(),
            REPLICAS,
            Allowed::default(),
        )
        .await
        .expect("nothing written otherwise");
}

/// A refresh that runs for many passes holds back no live change: one
/// made while it runs is sent by the next pass, not after the refresh.
#[sqlx::test(migrations = false)]
async fn a_live_change_waits_for_one_batch_at_most(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world.batch = 1;
    world
        .deploy(
            "ALTER TABLE fixture.cards ADD COLUMN flag BOOLEAN NOT NULL DEFAULT false",
            vec![lists(), Codec::json::<CardFlag>(None), tags()],
        )
        .await;
    world.pass().await;
    let name = Uuid::now_v7();
    let partition = world.partitions[1];
    world
        .exec(&format!(
            "INSERT INTO fixture.lists (id, partition_id, name) VALUES ('{name}', '{partition}', 'new')"
        ))
        .await;
    world.pass().await;
    let arrived = world
        .replicas
        .values()
        .filter(|m| m.rows.contains_key(&("lists".to_owned(), name.to_string())))
        .count();
    assert_eq!(arrived, 2, "the next pass carried it");
    let pending: i64 = world
        .count("SELECT count(*) FROM sync.notes WHERE kind = 'refresh' AND done_at IS NULL")
        .await;
    assert_eq!(pending, 1, "the refresh still under way");
    world.settle().await;
    world.check().await;
}

/// The engine sends nothing a deploy does not change, whatever it is: the
/// same declaration, deployed again, notes nothing.
#[sqlx::test(migrations = false)]
async fn the_same_declaration_deployed_again_notes_nothing(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world.deploy("", first()).await;
    assert_eq!(world.settle().await, Sent::default());
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.notes WHERE kind IN ('refresh', 'rebase', 'reruled')")
            .await,
        0
    );
}

/// Deploys and edits at random, a walk at a time: whatever they are, every
/// replica ends holding what the server would send it, and no more rows
/// travel than rows whose bytes, as the server would send them, changed —
/// upserts no more than the rows that arrive or arrive different, deletes
/// no more than the rows that go.
#[sqlx::test(migrations = false)]
async fn whatever_a_deploy_changes_only_what_changed_travels(pool: crate::DbPool) {
    let seed = std::env::var("MAGIC_SYNC_WALK_SEEDS")
        .ok()
        .and_then(|s| s.split(',').next().and_then(|s| s.trim().parse().ok()))
        .unwrap_or(8);
    println!("schema walk seed {seed}");
    let mut walk = crate::fixtures::Walk(seed);
    let mut world = world(pool).await;
    // The declaration as the walk goes: a note column, the rule, the
    // tags' mapping and its version.
    let (mut noted, mut shown_only, mut shouting) = (false, false, 0_u8);
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![lists(), Codec::json::<Card>(None), wide_tags()],
        )
        .await;
    world.settle().await;
    for step in 0..12 {
        world.batch = [1, 2, 5, 100][walk.below(4)] as i64;
        // What each replica holds before: what the rows sent now are
        // compared with.
        let before: BTreeMap<(Uuid, String, String), Vec<u8>> = world
            .replicas
            .iter()
            .flat_map(|(r, m)| {
                m.rows
                    .iter()
                    .map(|((t, k), b)| ((*r, t.clone(), k.clone()), b.clone()))
            })
            .collect();
        let mut ddl = String::new();
        match walk.below(4) {
            0 => {
                noted = !noted;
                ddl.push_str(if noted {
                    "ALTER TABLE fixture.cards ADD COLUMN note TEXT; \
                     UPDATE fixture.cards SET note = 'n' WHERE code IN ('4', '8');"
                } else {
                    "ALTER TABLE fixture.cards DROP COLUMN note CASCADE;"
                });
                ddl.push_str(
                    " CREATE OR REPLACE VIEW fixture.shown_cards AS \
                       SELECT * FROM fixture.cards WHERE shown;",
                );
            }
            1 => shown_only = !shown_only,
            2 => shouting = (shouting + 1) % 3,
            _ => {}
        }
        // Edits before the passes: each row changed once.
        for _ in 0..walk.below(4) {
            let n = 1 + walk.below(10);
            let edit = match walk.below(3) {
                0 => format!("UPDATE fixture.cards SET title = title || '!' WHERE code = '{n}'"),
                1 => format!("UPDATE fixture.cards SET shown = NOT shown WHERE code = '{n}'"),
                _ => format!(
                    "UPDATE fixture.tags SET weight = weight + 50 WHERE name = 'tag {}'",
                    1 + n % 4
                ),
            };
            ddl.push_str(&format!("; {edit}"));
        }
        let cards = match (noted, shown_only) {
            (false, false) => Codec::json::<Card>(None),
            (false, true) => Codec::json::<ShownCard>(None),
            (true, false) => Codec::json::<CardNote>(None),
            (true, true) => Codec::json::<ShownCardNote>(None),
        };
        let tags = match shouting {
            0 => wide_tags(),
            1 => Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None),
            _ => Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
        };
        world.deploy(&ddl, vec![lists(), cards, tags]).await;
        // The replicas map the tags at the version declared, as they are
        // updated with the server.
        world
            .all_say("tags", if shouting == 2 { "2" } else { "" })
            .await;
        let sent = world.settle().await;
        if !noted {
            // Each replica's own migration drops the column the server
            // dropped, whenever it runs: here, at once.
            for model in world.replicas.values_mut() {
                for ((table, _), bytes) in &mut model.rows {
                    if table == "cards" {
                        let mut row: serde_json::Map<String, Value> =
                            serde_json::from_slice(bytes).expect("an object");
                        row.remove("note");
                        *bytes = serde_json::to_vec(&row).expect("written");
                    }
                }
            }
        }
        // A mapping changed and its version not raised is not seen: what
        // the replicas hold of its rows is what the earlier one wrote.
        if shouting == 1 {
            continue;
        }
        world.check().await;
        let after = world.expected().await;
        // A row the replica holds is the same when what it holds of the
        // columns sent now is: what it keeps of a column dropped is its own.
        let columns = |table: &str| -> Vec<&'static str> {
            world
                .codecs
                .iter()
                .find(|c| c.table.name == table)
                .map(|c| c.table.columns.iter().map(|c| c.name).collect())
                .unwrap_or_default()
        };
        let same = |held: &[u8], now: &[u8], table: &str| {
            if table == "tags" {
                return TagRow::decode(held).ok() == TagRow::decode(now).ok();
            }
            let now: serde_json::Map<String, Value> =
                serde_json::from_slice(now).expect("an object");
            let mut held: serde_json::Map<String, Value> =
                serde_json::from_slice(held).expect("an object");
            let sent = columns(table);
            held.retain(|name, value| sent.contains(&name.as_str()) && !value.is_null());
            held == now
        };
        let arrived = after
            .iter()
            .filter(|(row, bytes)| before.get(*row).is_none_or(|b| !same(b, bytes, &row.1)))
            .count();
        let went = before
            .keys()
            .filter(|row| !after.contains_key(*row))
            .count();
        assert!(
            sent.upserts <= arrived && sent.deletes <= went && sent.sweeps == 0,
            "step {step} (seed {seed}): sent {sent:?}, {arrived} arrived or changed, {went} went"
        );
    }
}

impl World {
    /// `replica` says, with the last message it applied, the version of how
    /// it maps each table of `versions`.
    async fn says(&self, replica: Uuid, versions: &[(&str, &str)]) {
        let last: i64 =
            sqlx::query_scalar("SELECT last_sequence FROM sync.chains WHERE replica_id = $1")
                .bind(replica)
                .fetch_one(&self.pool)
                .await
                .expect("its chain");
        let mut up = crate::fixtures::confirmation(
            &self.pool,
            replica,
            u64::try_from(last).expect("a sequence"),
        )
        .await;
        up.versions = versions
            .iter()
            .map(|(table, version)| crate::envelope::TableVersion {
                table: (*table).to_owned(),
                version: (*version).to_owned(),
            })
            .collect();
        crate::fixtures::file(&self.pool, &self.codecs, &up, replica, &()).await;
    }

    /// Every replica says it maps `table` at `version`.
    async fn all_say(&self, table: &str, version: &str) {
        for replica in self.replicas.keys() {
            self.says(*replica, &[(table, version)]).await;
        }
    }

    /// The replicas of `partition`, in order.
    async fn of(&self, partition: Uuid) -> Vec<Uuid> {
        sqlx::query_scalar("SELECT id FROM fixture.t_replicas WHERE partition_id = $1 ORDER BY id")
            .bind(partition)
            .fetch_all(&self.pool)
            .await
            .expect("replicas")
    }

    /// The bytes the server sends now of `key` of `table`.
    async fn now(&self, table: &str, key: &str) -> Vec<u8> {
        let mut conn = self.pool.acquire().await.expect("a connection");
        let planner = self.engine.only();
        let i = planner.index(table).expect("declared");
        let mut encoded = planner
            .encode(&mut conn, &self.codecs, i, &[key.to_owned()], usize::MAX)
            .await
            .expect("encoded");
        encoded.rows.remove(key).expect("a row")
    }
}

/// 15. A replica of an earlier build — it maps a table at an earlier
/// version than the server declares — is sent nothing of the table's
/// refresh: it would read the rows otherwise. What it is sent meanwhile is
/// marked so. Once it says it maps the table at the version declared, it
/// alone is sent the rows whose bytes differ from what it was sent, and
/// what it was sent meanwhile.
#[sqlx::test(migrations = false)]
async fn a_replica_of_an_earlier_version_is_refreshed_once_it_is_of_the_one_declared(
    pool: crate::DbPool,
) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![lists(), Codec::json::<Card>(None), wide_tags()],
        )
        .await;
    world.settle().await;
    for replica in world.replicas.keys().copied().collect::<Vec<_>>() {
        world.says(replica, &[("tags", "")]).await;
    }
    world
        .deploy(
            "",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    assert_eq!(
        world.settle().await,
        Sent::default(),
        "no replica of version 2 yet"
    );
    let partition = world.partitions[0];
    world
        .exec(&format!(
            "UPDATE fixture.tags SET weight = weight + 50 \
              WHERE partition_id = '{partition}' AND name = 'tag 2'"
        ))
        .await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 2,
            ..Sent::default()
        },
        "a change goes as ever"
    );
    let lagged: i64 = world
        .count("SELECT count(*) FROM sync.held WHERE relation = 'tags' AND lagged")
        .await;
    assert_eq!(
        lagged,
        4 + 2,
        "marked: tag 4, heavy, on every replica of version '', and the change sent to them"
    );
    let [upgraded, behind] = world.of(partition).await[..] else {
        panic!("two replicas")
    };
    world.says(upgraded, &[("tags", "2")]).await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 2,
            ..Sent::default()
        },
        "to it alone: tag 4, heavy, and tag 2, sent while it was of ''"
    );
    let heavy: Vec<(String, String)> = sqlx::query_as(
        "SELECT id::text, name FROM fixture.tags WHERE partition_id = $1 AND weight >= 100",
    )
    .bind(partition)
    .fetch_all(&world.pool)
    .await
    .unwrap();
    for (key, name) in heavy {
        let now = world.now("tags", &key).await;
        let row = ("tags".to_owned(), key.clone());
        assert_eq!(
            world.replicas[&upgraded].rows[&row], now,
            "{name}: as sent now"
        );
        // The one behind holds the change it was sent, and the rest as it
        // was.
        assert_eq!(
            world.replicas[&behind].rows[&row] == now,
            name == "tag 2",
            "{name}"
        );
    }
    let lagged: i64 = world
        .count(&format!(
            "SELECT count(*) FROM sync.held WHERE relation = 'tags' AND lagged \
               AND replica_id = '{upgraded}'"
        ))
        .await;
    assert_eq!(lagged, 0, "nothing it holds sent while it lagged");
}

/// A replica provisioned while the server declares a version, that then
/// says it maps the table at that version — a new replica of the current
/// build — read its snapshot as it was written: nothing of it goes again.
/// One that says an earlier version read it otherwise: the rows it holds
/// of the table go again, to it alone, once it says the version declared.
#[sqlx::test(migrations = false)]
async fn a_new_replica_of_the_version_declared_is_not_sent_its_snapshot_again(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    world.all_say("tags", "2").await;
    world.settle().await;
    world.check().await;
    let partition = world.partitions[0];
    let (current, earlier) = (Uuid::now_v7(), Uuid::now_v7());
    for replica in [current, earlier] {
        world
            .exec(&format!(
                "INSERT INTO fixture.t_replicas (id, partition_id, live) \
                 VALUES ('{replica}', '{partition}', true)"
            ))
            .await;
        world.replicas.insert(replica, Model::default());
    }
    world.settle().await;
    world.check().await;
    let tags = |replica: Uuid| {
        world.replicas[&replica]
            .rows
            .keys()
            .filter(|(t, _)| t == "tags")
            .count()
    };
    assert_eq!(tags(current), 4, "its snapshot");
    world.says(current, &[("tags", "2")]).await;
    world.says(earlier, &[("tags", "")]).await;
    assert_eq!(
        world.settle().await,
        Sent::default(),
        "the one of version 2 read its snapshot as written; the other is not of it yet"
    );
    let refreshes: i64 = world
        .count(&format!(
            "SELECT count(*) FROM sync.notes WHERE kind = 'refresh' AND replica_id = '{current}'"
        ))
        .await;
    assert_eq!(refreshes, 0, "no refresh of it noted");
    let lagged: i64 = world
        .count(&format!(
            "SELECT count(*) FROM sync.held h JOIN sync.accepted a USING (replica_id, relation) \
              WHERE relation = 'tags' AND coalesce(h.lagged, a.misread) \
                AND replica_id = '{earlier}'"
        ))
        .await;
    assert_eq!(lagged, 4, "the earlier read its snapshot otherwise");
    world.says(earlier, &[("tags", "2")]).await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 4,
            ..Sent::default()
        },
        "the tags it read otherwise, to it alone"
    );
    world.check().await;
}

impl World {
    /// The tables each replica is shown lagging in, by replica: table, the
    /// version said, rows lagged.
    async fn lagging(&self) -> BTreeMap<Uuid, Vec<(String, String, Option<String>, i64)>> {
        let mut conn = self.pool.acquire().await.expect("a connection");
        let overview = self
            .engine
            .overview(&mut conn, crate::status::Scope::All, 100)
            .await
            .expect("an overview");
        overview
            .replicas
            .first
            .into_iter()
            .map(|r| {
                (
                    r.replica,
                    r.lagging
                        .into_iter()
                        .map(|t| (t.table, t.declared, t.said, t.lagged))
                        .collect(),
                )
            })
            .collect()
    }
}

/// A replica's status shows the tables it maps at another version than its
/// audience declares — one that never said a version is of the empty one —
/// with the rows to go again once it says the version declared; a replica
/// of the version declared, with nothing to go again, shows none.
#[sqlx::test(migrations = false)]
async fn a_replica_of_another_version_is_shown_lagging(pool: crate::DbPool) {
    let mut world = world(pool).await;
    assert!(
        world.lagging().await.values().all(Vec::is_empty),
        "no version declared, none said"
    );
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    assert_eq!(world.settle().await, Sent::default(), "none of version 2");
    let shown = world.lagging().await;
    assert_eq!(shown.len(), 4);
    for (replica, tables) in &shown {
        assert_eq!(
            tables,
            &[("tags".to_owned(), "2".to_owned(), None, 1)],
            "{replica} never said a version: its heavy tag to go again"
        );
    }
    let partition = world.partitions[0];
    let [upgraded, other] = world.of(partition).await[..] else {
        panic!("two replicas")
    };
    world.says(upgraded, &[("tags", "2")]).await;
    world.says(other, &[("tags", "1")]).await;
    assert_eq!(
        world.settle().await,
        Sent {
            upserts: 1,
            ..Sent::default()
        },
        "its heavy tag, to the one of version 2"
    );
    let shown = world.lagging().await;
    assert_eq!(shown[&upgraded], [], "of the version declared, caught up");
    assert_eq!(
        shown[&other],
        [("tags".to_owned(), "2".to_owned(), Some("1".to_owned()), 4)],
        "of another version, which read every tag it holds otherwise"
    );
}

/// The next version of the mapping, which cannot write a heavy tag.
fn fussy_to_wire(t: WideTag) -> Result<TagRow, MapError> {
    if t.weight >= 100 {
        return Err(MapError::new("too heavy"));
    }
    wide_to_wire(t)
}

/// A row a refresh cannot write now, held by a replica of another version,
/// is looked at again once the replica says the version declared — and set
/// aside for it then, as for any replica of it — rather than left as it
/// was sent.
#[sqlx::test(migrations = false)]
async fn a_row_that_cannot_be_written_is_looked_at_again_once_its_replica_catches_up(
    pool: crate::DbPool,
) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(fussy_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    world.settle().await;
    let set_aside = "SELECT count(*) FROM sync.quarantine WHERE relation = 'tags'";
    assert_eq!(world.count(set_aside).await, 0, "no replica of version 2");
    let partition = world.partitions[0];
    let [upgraded, _] = world.of(partition).await[..] else {
        panic!("two replicas")
    };
    world.says(upgraded, &[("tags", "2")]).await;
    world.settle().await;
    assert_eq!(
        world
            .count(&format!(
                "SELECT count(*) FROM sync.quarantine WHERE relation = 'tags' \
                   AND replica_id = '{upgraded}'"
            ))
            .await,
        1,
        "its heavy tag, set aside for it"
    );
}

/// Tags with a column more.
#[derive(sqlx::FromRow, Clone, Debug, crate::Row)]
#[row(
    table = "tags",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct ExtraTag {
    id: Uuid,
    partition_id: Uuid,
    name: String,
    weight: i32,
    extra: Option<String>,
}

/// A mapping that cannot write a tag of a thousand or more.
fn picky_to_wire(t: Tag) -> Result<TagRow, MapError> {
    if t.weight >= 1000 {
        return Err(MapError::new("too heavy"));
    }
    tag_to_wire(t)
}

fn picky_extra_to_wire(t: ExtraTag) -> Result<TagRow, MapError> {
    picky_to_wire(Tag {
        id: t.id,
        partition_id: t.partition_id,
        name: t.name,
        weight: t.weight,
    })
}

fn extra_from_wire(m: TagRow) -> Result<ExtraTag, MapError> {
    let t = tag_from_wire(m)?;
    Ok(ExtraTag {
        id: t.id,
        partition_id: t.partition_id,
        name: t.name,
        weight: t.weight,
        extra: None,
    })
}

/// The same for a rebase: a row it cannot write now, held by a replica of
/// another version, is looked at again once the replica catches up.
#[sqlx::test(migrations = false)]
async fn a_row_a_rebase_cannot_write_is_looked_at_again_once_its_replica_catches_up(
    pool: crate::DbPool,
) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ADD COLUMN extra TEXT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<ExtraTag, TagRow>(picky_extra_to_wire, extra_from_wire, None)
                    .version("2"),
            ],
        )
        .await;
    world.settle().await;
    let partition = world.partitions[0];
    // A tag made one it cannot write, behind the engine's back; then the
    // column dropped.
    world
        .deploy(
            &format!(
                "ALTER TABLE fixture.tags DISABLE TRIGGER USER; \
                 UPDATE fixture.tags SET weight = 5000 \
                  WHERE partition_id = '{partition}' AND name = 'tag 1'; \
                 ALTER TABLE fixture.tags ENABLE TRIGGER USER; \
                 ALTER TABLE fixture.tags DROP COLUMN extra;"
            ),
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<Tag, TagRow>(picky_to_wire, tag_from_wire, None).version("2"),
            ],
        )
        .await;
    world.settle().await;
    let rebases: i64 = world
        .count("SELECT count(*) FROM sync.notes WHERE kind = 'rebase'")
        .await;
    assert_eq!(rebases, 1, "a rebase");
    let [upgraded, _] = world.of(partition).await[..] else {
        panic!("two replicas")
    };
    world.says(upgraded, &[("tags", "2")]).await;
    world.settle().await;
    assert_eq!(
        world
            .count(&format!(
                "SELECT count(*) FROM sync.quarantine WHERE relation = 'tags' \
                   AND replica_id = '{upgraded}'"
            ))
            .await,
        1,
        "tag 1, set aside for it"
    );
}

/// The relay looking at what replicas said, while an upload of one of them
/// is filed — which writes what it holds, then what it says of its
/// versions — waits for it or is waited for, but does not deadlock with it:
/// the relay touches none of what a replica holds as it looks.
#[sqlx::test(migrations = false)]
async fn looking_at_versions_said_does_not_deadlock_with_a_filing(pool: crate::DbPool) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    world.settle().await;
    let replica = *world.replicas.keys().next().expect("a replica");
    // It first says a version it was sent neither at nor declared now.
    world.says(replica, &[("tags", "1")]).await;
    // A filing of it: what it holds first.
    let mut filing = world.pool.begin().await.expect("a transaction");
    sqlx::query("UPDATE sync.held SET sent_at = sent_at WHERE replica_id = $1")
        .bind(replica)
        .execute(&mut *filing)
        .await
        .expect("what it holds");
    let looked = AtomicBool::new(false);
    let relay = async {
        let mut tx = world.pool.begin().await.expect("a transaction");
        let done = world.engine.observe(&mut tx).await;
        if done.is_ok() {
            tx.commit().await.expect("commit");
        }
        looked.store(true, Ordering::SeqCst);
        done
    };
    let filed = async {
        // Once the relay looked, or waits for a lock.
        for _ in 0..500 {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                  WHERE datname = current_database() AND wait_event_type = 'Lock'",
            )
            .fetch_one(&world.pool)
            .await
            .expect("activity");
            if waiting > 0 || looked.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Then what it says of its versions.
        let said = sqlx::query(
            "INSERT INTO sync.accepted (replica_id, relation, version) VALUES ($1, 'tags', '2') \
             ON CONFLICT (replica_id, relation) DO UPDATE SET version = EXCLUDED.version, \
               pending = true WHERE sync.accepted.version <> EXCLUDED.version",
        )
        .bind(replica)
        .execute(&mut *filing)
        .await;
        if said.is_ok() {
            filing.commit().await.expect("commit");
        }
        said.map(|_| ())
    };
    let (looked, filed) = tokio::join!(relay, filed);
    assert!(looked.is_ok(), "the relay looked: {looked:?}");
    assert!(filed.is_ok(), "the upload was filed: {filed:?}");
}

/// A row a replica that read its snapshot otherwise refuses to let go of,
/// after it caught up, is held refused — not lagged: nothing of it is to go
/// again, and the replica is shown lagging in no table.
#[sqlx::test(migrations = false)]
async fn a_row_kept_after_catching_up_is_not_shown_lagging(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    world.settle().await;
    let partition = world.partitions[0];
    let [replica, _] = world.of(partition).await[..] else {
        panic!("two replicas")
    };
    // It read what it holds at a version it was sent at by no one.
    world.says(replica, &[("tags", "1")]).await;
    world.settle().await;
    world.says(replica, &[("tags", "2")]).await;
    world.settle().await;
    assert_eq!(world.lagging().await[&replica], [], "caught up");
    // It keeps a tag the server deletes.
    world.keeps = |table, _| table == "tags";
    world
        .exec(&format!(
            "DELETE FROM fixture.tags WHERE partition_id = '{partition}' AND name = 'tag 1'"
        ))
        .await;
    world.settle().await;
    let refused: i64 = world
        .count(&format!(
            "SELECT count(*) FROM sync.held WHERE replica_id = '{replica}' \
               AND relation = 'tags' AND refused IS NOT NULL"
        ))
        .await;
    assert_eq!(refused, 1, "held refused");
    assert_eq!(world.lagging().await[&replica], [], "nothing to go again");
}

/// A row a replica refused is not shown lagging, nor brings a catch-up:
/// what goes of it is the row as it is, once the replica takes it.
#[sqlx::test(migrations = false)]
async fn a_row_refused_is_not_shown_lagging(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    world.settle().await;
    let partition = world.partitions[0];
    let [replica, _] = world.of(partition).await[..] else {
        panic!("two replicas")
    };
    // It refuses a tag renamed, before it says any version.
    world.refuses =
        |table, bytes| table == "tags" && TagRow::decode(bytes).is_ok_and(|t| t.name == "refused");
    world
        .exec(&format!(
            "UPDATE fixture.tags SET name = 'refused' \
              WHERE partition_id = '{partition}' AND name = 'tag 1'"
        ))
        .await;
    world.settle().await;
    // It read what it holds at a version it was sent at by no one; then
    // it catches up.
    world.says(replica, &[("tags", "1")]).await;
    world.settle().await;
    world.says(replica, &[("tags", "2")]).await;
    world.settle().await;
    assert_eq!(
        world.lagging().await[&replica],
        [],
        "the refused row is no lagged one"
    );
}

/// The server's side of the world, as a host builds it: a build of the
/// host's `schema` version, with `codecs`.
async fn server(
    world: &World,
    codecs: Vec<Codec<()>>,
    schema: u64,
    allow_rollback: bool,
) -> crate::run::server::Server<crate::run::server::Anyone, Wire> {
    crate::run::server::Server::new(
        world.pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs)],
        Wire::new(1),
        crate::run::server::Anyone::new(world.pool.clone()),
        crate::run::server::Settings {
            schema_version: schema,
            allow_rollback,
            ..crate::run::server::Settings::default()
        },
    )
    .await
    .expect("a server")
}

/// 16 and 17. Two builds side by side, during a deploy: the one of the
/// earlier schema version does not run the relay once the later one ran
/// it — no refresh back and forth — unless its host allows going back, and
/// then it sends what its declaration makes arrive different, as any deploy.
#[sqlx::test(migrations = false)]
async fn a_build_of_an_earlier_schema_stands_by_unless_allowed_back(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![lists(), Codec::json::<Card>(None), wide_tags()],
        )
        .await;
    world.settle().await;
    let plain = || vec![lists(), Codec::json::<Card>(None), wide_tags()];
    let shouting = || {
        vec![
            lists(),
            Codec::json::<Card>(None),
            Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
        ]
    };
    let refreshes = "SELECT count(*) FROM sync.notes WHERE kind = 'refresh'";
    let before = world.count(refreshes).await;
    let later = server(&world, shouting(), 2, false).await;
    while later.pass_now().await.expect("a pass").unwrap_or_default() > 0 {}
    assert_eq!(
        world.count(refreshes).await,
        before + 1,
        "the later build's"
    );
    let earlier = server(&world, plain(), 1, false).await;
    for _ in 0..3 {
        assert_eq!(
            earlier.pass_now().await.expect("asked"),
            None,
            "the earlier build stands by"
        );
        assert_eq!(later.pass_now().await.expect("a pass"), Some(0));
    }
    assert_eq!(
        world.count(refreshes).await,
        before + 1,
        "no refresh back and forth"
    );
    let back = server(&world, plain(), 1, true).await;
    while back.pass_now().await.expect("a pass").unwrap_or_default() > 0 {}
    assert_eq!(
        world.count(refreshes).await,
        before + 2,
        "going back refreshes what it writes"
    );
    let ran: Option<i64> = sqlx::query_scalar("SELECT schema_version FROM sync.version")
        .fetch_one(&world.pool)
        .await
        .unwrap();
    assert_eq!(ran, Some(1));
    // What every replica was sent is what the build that went back writes:
    // the next refresh of its declaration would find nothing to send.
    let stale: i64 = world
        .count("SELECT count(*) FROM sync.notes WHERE kind = 'refresh' AND done_at IS NULL")
        .await;
    assert_eq!(stale, 0, "both refreshes done");
}

/// A version said in an upload a process of another build files — one that
/// declares another, during a deploy that runs two — is judged by the relay,
/// by what it declares: the replica caught up is refreshed all the same.
#[sqlx::test(migrations = false)]
async fn a_version_filed_by_another_build_is_judged_by_the_relay(pool: crate::DbPool) {
    let mut world = world(pool).await;
    world
        .deploy(
            "ALTER TABLE fixture.tags ALTER COLUMN weight TYPE BIGINT",
            vec![
                lists(),
                Codec::json::<Card>(None),
                Codec::new::<WideTag, TagRow>(shouting_to_wire, wide_from_wire, None).version("2"),
            ],
        )
        .await;
    world.settle().await;
    let replica = *world.replicas.keys().next().expect("a replica");
    // Filed by the earlier build, which declares no version.
    let earlier = crate::wish::with_wishes(vec![lists(), Codec::json::<Card>(None), wide_tags()])
        .expect("the codecs");
    let current = std::mem::replace(&mut world.codecs, earlier);
    world.says(replica, &[("tags", "2")]).await;
    world.codecs = current;
    world.pass().await;
    let refreshed: i64 = world
        .count(&format!(
            "SELECT count(*) FROM sync.notes WHERE kind = 'refresh' AND replica_id = '{replica}'"
        ))
        .await;
    assert_eq!(refreshed, 1, "the relay refreshes it");
}

/// A version a replica says that cannot be kept — a text the database
/// refuses — holds back nothing else its message says: what it applied is
/// recorded.
#[sqlx::test(migrations = false)]
async fn a_version_that_cannot_be_kept_holds_back_what_was_applied(pool: crate::DbPool) {
    let world = world(pool).await;
    let replica = *world.replicas.keys().next().expect("a replica");
    sqlx::query("UPDATE sync.replicas SET applied_sequence = NULL WHERE replica_id = $1")
        .bind(replica)
        .execute(&world.pool)
        .await
        .unwrap();
    world.says(replica, &[("tags", "\0")]).await;
    let applied: Option<i64> =
        sqlx::query_scalar("SELECT applied_sequence FROM sync.replicas WHERE replica_id = $1")
            .bind(replica)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    assert!(applied.is_some(), "what it applied is recorded");
}

/// The relay's look at the host's schema version is the engine's, as the
/// engine's role: a login that may not read where it is kept itself,
/// running as a role that may, runs the relay.
#[sqlx::test(migrations = false)]
async fn the_schema_version_is_read_as_the_engines_role(pool: crate::DbPool) {
    let world = world(pool).await;
    let suffix = Uuid::now_v7().simple();
    let (owner, login) = (
        format!("sync_owner_{suffix}"),
        format!("sync_login_{suffix}"),
    );
    world
        .exec(&format!(
            "CREATE ROLE {owner} NOLOGIN SUPERUSER; \
             CREATE ROLE {login} LOGIN NOINHERIT PASSWORD 'login'; \
             GRANT {owner} TO {login}; \
             GRANT USAGE ON SCHEMA sync TO {login}; \
             GRANT ALL ON ALL TABLES IN SCHEMA sync TO {login}; \
             GRANT ALL ON ALL SEQUENCES IN SCHEMA sync TO {login}; \
             REVOKE ALL ON sync.version FROM {login};"
        ))
        .await;
    let options = (*world.pool.connect_options())
        .clone()
        .username(&login)
        .password("login")
        .statement_cache_capacity(0);
    let as_login = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .expect("a pool of the login");
    let server = crate::run::server::Server::new(
        as_login.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, first())],
        Wire::new(1),
        crate::run::server::Anyone::new(as_login.clone()),
        crate::run::server::Settings {
            role: Some(owner.clone()),
            ..crate::run::server::Settings::default()
        },
    )
    .await
    .expect("a server");
    assert!(server.pass_now().await.expect("a pass").is_some());
    as_login.close().await;
    world
        .exec(&format!(
            "DROP OWNED BY {login}; DROP ROLE {login}; DROP ROLE {owner};"
        ))
        .await;
}

/// Versions said in an upload whose seal is not the server's are not
/// taken, as nothing else it says of itself is.
#[sqlx::test(migrations = false)]
async fn versions_said_under_a_seal_not_the_servers_are_not_taken(pool: crate::DbPool) {
    let world = world(pool).await;
    let replica = *world.replicas.keys().next().expect("a replica");
    let last: i64 =
        sqlx::query_scalar("SELECT last_sequence FROM sync.chains WHERE replica_id = $1")
            .bind(replica)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    let mut up =
        crate::fixtures::confirmation(&world.pool, replica, u64::try_from(last).unwrap()).await;
    up.mac = vec![0; 16];
    up.versions = vec![crate::envelope::TableVersion {
        table: "tags".to_owned(),
        version: "2".to_owned(),
    }];
    crate::fixtures::file(&world.pool, &world.codecs, &up, replica, &()).await;
    assert_eq!(
        world.count("SELECT count(*) FROM sync.accepted").await,
        0,
        "not taken"
    );
}

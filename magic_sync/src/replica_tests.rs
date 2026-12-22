//! The replica conformance suite: a replica as a host runs it, driven by the
//! bytes the server sends — snapshots whole, empty and superseded, messages
//! redelivered or numbered as no server numbers them, bodies it does not
//! know, deletes the database refuses, versions of every type in either
//! order, every key shape, tables written on both sides, records — each
//! checked by what the replica then holds, what it reports, and that nothing
//! a message carries is ever an error. Then what goes up: numbered so that no
//! answer forgets a write it did not carry, within the transport's bytes, on
//! lanes that do not wait for one another.

use super::*;
use crate::conformance::{
    codecs, golden_codecs, json, nonce_of, settled, Event, Price, Reading, Screen, Shelf, Task,
    Uplinked,
};
use crate::envelope::{
    Backlog, Down, EndSnapshot, Filed, Key as WireKey, Limits, Table, ToReplica, ENVELOPE_ROOM,
};
use crate::fixtures::ItemRow;
use crate::run::replica::{Replica, Settings};
use chrono::{TimeZone, Utc};
use sqlx::SqlitePool;
use std::collections::{BTreeMap, BTreeSet};

const TABLES: &str = "
CREATE TABLE items (id BLOB PRIMARY KEY NOT NULL, partition_id BLOB NOT NULL, name TEXT NOT NULL, retired_at TEXT);
CREATE TABLE shelves (aisle BLOB NOT NULL, slot INTEGER NOT NULL, label TEXT NOT NULL, revision INTEGER NOT NULL,
    PRIMARY KEY (aisle, slot));
CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL, cents INTEGER NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE tasks (id BLOB PRIMARY KEY NOT NULL, title TEXT NOT NULL, done INTEGER NOT NULL, updated_at TEXT NOT NULL,
    retired_at TEXT);
CREATE TABLE readings (replica_id BLOB NOT NULL, id BLOB NOT NULL, value INTEGER NOT NULL, at INTEGER NOT NULL,
    PRIMARY KEY (replica_id, id));
CREATE TABLE events (id BLOB PRIMARY KEY NOT NULL, what TEXT NOT NULL);
-- The replica's own rows, pointing at the server's: one key checked at once,
-- one at commit.
CREATE TABLE receipts (id INTEGER PRIMARY KEY, item_id BLOB NOT NULL REFERENCES items (id));
CREATE TABLE quotes (id INTEGER PRIMARY KEY,
    price_id BLOB NOT NULL REFERENCES prices (id) DEFERRABLE INITIALLY DEFERRED);
";

/// A setting of the replica's own: a screen, whose level the server may wish.
const SCREENS: &str = "
CREATE TABLE screens (replica_id BLOB NOT NULL, id BLOB NOT NULL, level INTEGER NOT NULL,
    revision INTEGER NOT NULL, PRIMARY KEY (replica_id, id));
";

const EPOCH: &str = "0192f6a0-0000-7000-8000-000000000001";
const OTHER_EPOCH: &str = "0192f6a0-0000-7000-8000-000000000002";

struct World {
    pool: SqlitePool,
    me: Uuid,
    uplink: Uplinked,
    replica: Replica<(), Uuid, Uplinked>,
}

async fn world(pool: SqlitePool) -> World {
    world_with(pool, Settings::default()).await
}

async fn world_with(pool: SqlitePool, settings: Settings) -> World {
    world_over(pool, TABLES, settings).await
}

async fn world_over(pool: SqlitePool, tables: &str, settings: Settings) -> World {
    world_of(pool, tables, settings, codecs()).await
}

async fn world_of(
    pool: SqlitePool,
    tables: &str,
    settings: Settings,
    codecs: Vec<Codec<()>>,
) -> World {
    world_as(Uuid::now_v7(), pool, tables, settings, codecs).await
}

/// [`world_of`], the replica `me`.
async fn world_as(
    me: Uuid,
    pool: SqlitePool,
    tables: &str,
    settings: Settings,
    codecs: Vec<Codec<()>>,
) -> World {
    let pool = settled(pool).await;
    sqlx::raw_sql(tables).execute(&pool).await.expect("tables");
    install(&mut pool.acquire().await.unwrap(), &codecs)
        .await
        .expect("installed");
    let uplink = Uplinked::default();
    let replica = Replica::new(pool.clone(), codecs, me, uplink.clone(), settings)
        .await
        .expect("a replica");
    let w = World {
        pool,
        me,
        uplink,
        replica,
    };
    let provisioned = w.receive(&ending(BASE, 0, "provisioned", &[])).await;
    assert!(
        matches!(provisioned, Received::SnapshotEnded),
        "{provisioned:?}"
    );
    w
}

/// A replica over a database with no file is a replica: it has no crash to
/// leave a message half applied through, so the journal it is always in is
/// not refused.
#[tokio::test]
async fn a_replica_over_an_in_memory_database_receives() {
    let options = "sqlite::memory:"
        .parse::<sqlx::sqlite::SqliteConnectOptions>()
        .unwrap()
        .pragma("recursive_triggers", "ON");
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    sqlx::raw_sql(TABLES).execute(&pool).await.unwrap();
    install(&mut pool.acquire().await.unwrap(), &codecs())
        .await
        .expect("installed");
    let replica = Replica::new(
        pool.clone(),
        codecs(),
        Uuid::now_v7(),
        Uplinked::default(),
        Settings::default(),
    )
    .await
    .expect("a replica over memory");
    assert!(format!("{replica:?}").starts_with("Replica { tables: ["));
    let received = replica.receive(&ending(BASE, 0, "provisioned", &[])).await;
    assert!(
        matches!(received, Ok(Received::SnapshotEnded)),
        "{received:?}"
    );
}

impl World {
    /// `bytes` received as a host receives them: nothing a message carries
    /// is an error.
    async fn receive(&self, bytes: &[u8]) -> Received {
        match self.replica.receive(bytes).await {
            Ok(received) => received,
            Err(e) => panic!("a message's data made an error, and would come again for ever: {e}"),
        }
    }

    async fn texts(&self, sql: &str) -> Vec<String> {
        sqlx::query_scalar(sql)
            .fetch_all(&self.pool)
            .await
            .expect(sql)
    }

    async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql)
            .fetch_one(&self.pool)
            .await
            .expect(sql)
    }

    async fn exec(&self, sql: &str) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(sql).execute(&self.pool).await.map(|_| ())
    }

    /// The item names held and not retired.
    async fn items(&self) -> Vec<String> {
        self.texts("SELECT name FROM items WHERE retired_at IS NULL ORDER BY name")
            .await
    }

    /// The rows refused, as `table key`.
    async fn rejected(&self) -> Vec<String> {
        self.texts("SELECT table_name || ' ' || row_key FROM sync_rejections ORDER BY 1")
            .await
    }

    /// One message up on `lane`, as the uplink took it.
    async fn up(&self, lane: usize, digests: bool) -> Option<Up> {
        self.replica.send_lane(lane, digests).await.expect("sent");
        let mut taken = self.uplink.taken();
        assert!(taken.len() <= 1);
        taken.pop().map(|(_, up)| up)
    }
}

fn key(parts: &[&str]) -> WireKey {
    WireKey {
        parts: parts.iter().map(|p| (*p).to_owned()).collect(),
    }
}

fn item(id: Uuid, name: &str) -> (WireKey, Vec<u8>) {
    let row = ItemRow {
        id: id.to_string(),
        partition_id: Uuid::nil().to_string(),
        name: name.to_owned(),
    };
    (key(&[&id.to_string()]), row.encode_to_vec())
}

fn upserts(table: &str, rows: Vec<(WireKey, Vec<u8>)>) -> Table {
    let (keys, upserts) = rows.into_iter().unzip();
    Table {
        table: table.to_owned(),
        upserts,
        deletes: Vec::new(),
        keys,
        restated: false,
        recorded: Vec::new(),
        kept: Vec::new(),
    }
}

fn deletes(table: &str, keys: Vec<WireKey>) -> Table {
    Table {
        table: table.to_owned(),
        deletes: keys,
        ..Table::default()
    }
}

/// Where the suite's replica stands when a test begins: provisioned, by the
/// end of a snapshot of nothing, numbered so. A test's message `n` is the
/// server's `BASE + n`.
const BASE: u64 = 100;

/// Message `n` of a test, following message `n - 1` (or the provisioning).
fn down(n: u64, snapshot: &str, tables: Vec<Table>) -> Vec<u8> {
    numbered(BASE + n, BASE + n - 1, snapshot, tables)
}

/// Message `n`, beginning the snapshot `snapshot`: it follows nothing.
fn begin(n: u64, snapshot: &str, tables: Vec<Table>) -> Vec<u8> {
    numbered(BASE + n, 0, snapshot, tables)
}

/// The snapshot a test calls `name`, as a server would name it: a uuid, the
/// same for the same name.
fn snapshot_named(name: &str) -> String {
    if name.is_empty() {
        return String::new();
    }
    let spelled = name.bytes().fold(7u128, |sum, byte| {
        sum.wrapping_mul(31).wrapping_add(u128::from(byte))
    });
    Uuid::from_u128(spelled).to_string()
}

fn numbered(sequence: u64, previous: u64, snapshot: &str, tables: Vec<Table>) -> Vec<u8> {
    Body::Down(Down {
        snapshot_id: snapshot_named(snapshot),
        tables,
        sequence,
        epoch: EPOCH.to_owned(),
        previous,
        nonce: nonce_of(sequence),
        previous_nonce: if previous == 0 { 0 } else { nonce_of(previous) },
        mac: vec![0x5e; 16],
    })
    .encoded()
}

/// Message `n`, ending the snapshot in progress, `snapshot`.
fn end(n: u64, snapshot: &str, tables: &[&str]) -> Vec<u8> {
    ending(BASE + n, BASE + n - 1, snapshot, tables)
}

fn ending(sequence: u64, previous: u64, snapshot: &str, tables: &[&str]) -> Vec<u8> {
    Body::EndSnapshot(EndSnapshot {
        snapshot_id: snapshot_named(snapshot),
        tables: tables.iter().map(|t| (*t).to_owned()).collect(),
        sequence,
        epoch: EPOCH.to_owned(),
        previous,
        nonce: nonce_of(sequence),
        previous_nonce: if previous == 0 { 0 } else { nonce_of(previous) },
        mac: vec![0x5e; 16],
    })
    .encoded()
}

/// Settings that take messages larger than a server of the default limits
/// sends.
fn roomy() -> Settings {
    Settings {
        inbound: Limits::new(1 << 20, 1 << 30).unwrap(),
        ..Settings::default()
    }
}

fn ids<const N: usize>() -> [Uuid; N] {
    std::array::from_fn(|_| Uuid::now_v7())
}

fn at(seconds: i64) -> chrono::DateTime<Utc> {
    Utc.timestamp_opt(1_800_000_000 + seconds, 0).unwrap()
}

// ---------------------------------------------------------------------------
// What the server really sends.

/// The replica the golden messages are for, as the golden file's header
/// says it is: the suite's, with a check of its own that refuses a shelf
/// labelled `refused`.
async fn golden_replica(pool: SqlitePool) -> World {
    let settings = Settings {
        wishes: crate::wish::Wishes::new().on::<Screen>(crate::wish::Direct),
        ..Settings::default()
    };
    let w = world_as(
        crate::conformance::REPLICA.parse().unwrap(),
        settled(pool).await,
        &format!("{TABLES}{SCREENS}"),
        settings,
        golden_codecs(),
    )
    .await;
    w.exec(
        "CREATE TRIGGER no_refused BEFORE UPDATE ON shelves WHEN NEW.label = 'refused' \
         BEGIN SELECT RAISE(ABORT, 'a label this replica refuses'); END",
    )
    .await
    .unwrap();
    w
}

/// What `w` holds, as the golden file's `holds` lines say it.
async fn golden_holds(w: &World) -> serde_json::Value {
    let all = |sql: &'static str| w.texts(sql);
    serde_json::json!({
        "items": all(
            "SELECT name || CASE WHEN retired_at IS NULL THEN '' ELSE ' retired' END \
             FROM items ORDER BY name",
        )
        .await,
        "shelves": all("SELECT label || ' ' || revision FROM shelves ORDER BY slot").await,
        "prices": all("SELECT CAST(cents AS TEXT) FROM prices").await,
        "tasks": all("SELECT title || ' ' || done FROM tasks").await,
        "rejected": w.rejected().await,
        "wishes": all(
            "SELECT relation || ' ' || row_key || ' ' || version FROM sync_wishes \
             WHERE retired_at IS NULL ORDER BY 1",
        )
        .await,
        "answers": all(
            "SELECT relation || ' ' || row_key || ' ' || answered || ' ' || outcome FROM sync_wishes \
             WHERE retired_at IS NULL AND answered IS NOT NULL ORDER BY 1",
        )
        .await,
        "noted": all(
            "SELECT relation || ' ' || row_key || CASE WHEN restated = 1 THEN ' restated' ELSE '' END \
             FROM sync_notes WHERE relation IN ('screens', 'sync_wishes') ORDER BY 1",
        )
        .await,
    })
}

/// The golden messages of `step`, delivered to `w` as the golden file says
/// — but `lost` ones — each made what its line says, and each but a gap
/// delivered again, changing nothing; then what the replica does of its own
/// after the step, as the file's header says.
async fn follow_golden(w: &World, messages: &[(String, String, Vec<u8>)], step: &str) {
    use crate::conformance::UPLOAD;
    for (_, expected, bytes) in messages.iter().filter(|(s, _, _)| s == step) {
        if expected == "lost" {
            continue;
        }
        if step == "filed" {
            // The replica's own upload, sent under the golden number.
            golden_writes(w).await;
            w.exec(&format!(
                "UPDATE sync_notes SET upload = {}, sent = writes, \
                   sent_at = '2000-01-01T00:00:00.000Z', due_at = 0;",
                i64::try_from(UPLOAD).unwrap()
            ))
            .await
            .unwrap();
        }
        let got = w.receive(bytes).await;
        assert_eq!(outcome(&got), expected, "{step}: {got:?}");
        if expected != "gap" {
            let again = w.receive(bytes).await;
            assert!(
                matches!(again, Received::AlreadyApplied | Received::Filed),
                "{step}, delivered again: {again:?}"
            );
        }
    }
    if step == "rows" {
        // The replica's own column, kept through the server's edits — and
        // filed, so the server's deletes let the row go; and a row of its
        // own pointing at the server's.
        w.exec("UPDATE tasks SET done = 1").await.unwrap();
        let up = w.up(0, false).await.expect("the edit");
        w.receive(
            &Body::Filed(Filed {
                uploads: up.uploads,
            })
            .encoded(),
        )
        .await;
        w.exec(
            "INSERT INTO receipts (id, item_id) \
             VALUES (1, x'0192f6a0000070008000000000000a02')",
        )
        .await
        .unwrap();
    }
}

/// What the replica of the golden messages writes of its own before its
/// upload: a reading, an event, a screen; and it answers the wish it holds,
/// at an instant of the corpus's.
async fn golden_writes(w: &World) {
    use crate::conformance::REPLICA;
    w.exec(&format!(
        "INSERT INTO readings (replica_id, id, value, at) \
         VALUES (x'{replica}', x'0192f6a0000070008000000000000e01', 7, 1); \
         INSERT INTO events (id, what) VALUES (x'0192f6a0000070008000000000000e02', 'opened'); \
         INSERT INTO screens (replica_id, id, level, revision) \
         VALUES (x'{replica}', x'0192f6a000007000800000000000f002', 40, 9);",
        replica = REPLICA.replace('-', "")
    ))
    .await
    .unwrap();
    w.offer().await;
    // Answered at an instant of the corpus's own, not now.
    w.exec("UPDATE sync_wishes SET answered_at = '2027-01-15T08:00:02.000Z'")
        .await
        .unwrap();
}

/// The steps of the golden messages, in order.
fn golden_steps(messages: &[(String, String, Vec<u8>)]) -> Vec<String> {
    let mut steps: Vec<String> = Vec::new();
    for (step, _, _) in messages {
        if steps.last() != Some(step) {
            steps.push(step.clone());
        }
    }
    steps
}

/// The server's own messages (`tests/golden`, captured from the postgres
/// side's relay) leave the replica holding, step by step, what the file
/// says — its encodings, its numbering, its snapshots whole, cut short and
/// superseded, a message lost on the way and the gap it leaves, a new
/// epoch, an answer to an upload, a version older than the one held, a
/// field it does not know — as a replica with a check of its own and a row
/// of its own pointing at the server's holds it: a row it refuses kept as
/// it was, one it points at retired. Every message delivered twice changes
/// nothing the second time.
#[sqlx::test(migrations = false)]
async fn the_servers_own_messages_leave_the_replica_holding_what_the_file_says(pool: SqlitePool) {
    use crate::conformance::{golden, holds, GOLDEN, NEXT_EPOCH};
    let w = golden_replica(pool).await;
    let text = std::fs::read_to_string(GOLDEN).expect("the golden messages");
    let messages = golden(&text);
    let expected: BTreeMap<String, serde_json::Value> = holds(&text).into_iter().collect();
    for step in golden_steps(&messages) {
        follow_golden(&w, &messages, &step).await;
        if step == "filed" {
            assert_eq!(w.count("SELECT count(*) FROM sync_notes").await, 0, "filed");
        }
        let held = golden_holds(&w).await;
        if std::env::var_os("MAGIC_SYNC_HOLDS").is_some() {
            println!("holds {step} {held}");
            continue;
        }
        let expected = expected.get(&step).expect("what it holds after the step");
        assert_eq!(&held, expected, "after {step}");
    }
    let applied: String = sqlx::query_scalar("SELECT epoch FROM sync_applied")
        .fetch_one(&w.pool)
        .await
        .unwrap();
    assert_eq!(applied, NEXT_EPOCH);
    assert!(w.rejected().await.is_empty(), "{:?}", w.rejected().await);
}

/// What the replica of the golden messages sends up, once it followed them
/// up to the upload's step, is the golden uploads the server's suite files:
/// rows of its own, keyed by it, and history, under a number of its own,
/// with what it refused and what it applied, sealed as the server sealed
/// it; then its digests; then the same with a seal the server never made.
/// `MAGIC_SYNC_BLESS=1` writes them anew.
#[sqlx::test(migrations = false)]
async fn the_golden_uploads_are_what_the_replica_sends(pool: SqlitePool) {
    use crate::conformance::{golden, hex, matches_golden, GOLDEN, GOLDEN_UP, UPLOAD};
    let w = golden_replica(pool).await;
    let text = std::fs::read_to_string(GOLDEN).expect("the golden messages");
    let messages = golden(&text);
    for step in golden_steps(&messages)
        .iter()
        .take_while(|step| *step != "filed")
    {
        follow_golden(&w, &messages, step).await;
    }
    golden_writes(&w).await;
    let mut upload = w.up(0, false).await.expect("the upload");
    assert_eq!(upload.uploads.len(), 1);
    assert!(
        !upload.rejected.is_empty() && upload.sequence > 0,
        "{upload:?}"
    );
    // Filed, so its digests say its setting and its answer too.
    w.receive(
        &Body::Filed(Filed {
            uploads: upload.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    upload.uploads = vec![UPLOAD];
    let digests = w.up(0, true).await.expect("the digests");
    for table in ["screens", "sync_wishes"] {
        assert!(
            digests
                .digests
                .iter()
                .any(|d| d.table == table && d.count == 1),
            "{table}: {:?}",
            digests.digests
        );
    }
    let mut forged = digests.clone();
    forged.mac = vec![0; forged.mac.len()];
    let header = "# What a replica sends up: `name outcomes hex` per message, `outcomes` what\n\
                  # the server makes of it — filed: its rows filed and answered; confirmed: what\n\
                  # it applied recorded; quarantined: what it refused set aside; agrees: its\n\
                  # digests compared, nothing provisioned; ignored: nothing it says of itself\n\
                  # taken. Generated by the replica's suite, from the golden messages up to\n\
                  # their `filed` step; filed by the server's (conformance::server) at that\n\
                  # step, whose answer is in it.\n";
    let lines = [
        ("upload", "filed,confirmed,quarantined", &upload),
        ("digests", "confirmed,agrees", &digests),
        ("forged", "ignored", &forged),
    ];
    let text: String = lines
        .iter()
        .map(|(name, outcomes, up)| format!("{name} {outcomes} {}\n", hex(&up.encode_to_vec())))
        .collect();
    matches_golden(GOLDEN_UP, &format!("{header}{text}"));
    assert_eq!(golden(&text).len(), 3);
}

/// The golden messages of two audiences, as `audience` of them receives
/// them: its replica, with its own tables, holds after each step what the
/// file says — a stock replica, whatever audience the server counts it in.
async fn follow_audience(pool: SqlitePool, audience: &str) {
    use crate::conformance::audiences::{self, GOLDEN, HOLDS_SQL};
    use crate::conformance::{golden, holds};
    let (me, tables, codecs) = match audience {
        "devices" => (
            audiences::DEVICE,
            audiences::DEVICE_TABLES,
            audiences::device_codecs(),
        ),
        _ => (
            audiences::ERP,
            audiences::ERP_TABLES,
            audiences::erp_codecs(),
        ),
    };
    let w = world_as(
        me.parse().unwrap(),
        pool,
        tables,
        Settings::default(),
        codecs,
    )
    .await;
    let text = std::fs::read_to_string(GOLDEN).expect("the golden messages");
    let prefix = format!("{audience}.");
    let messages: Vec<(String, String, Vec<u8>)> = golden(&text)
        .into_iter()
        .filter_map(|(step, outcome, bytes)| {
            step.strip_prefix(&prefix)
                .map(|step| (step.to_owned(), outcome, bytes))
        })
        .collect();
    let expected: Vec<(String, serde_json::Value)> = holds(&text)
        .into_iter()
        .filter_map(|(step, json)| step.strip_prefix(&prefix).map(|s| (s.to_owned(), json)))
        .collect();
    assert!(!messages.is_empty());
    for (step, json) in &expected {
        for (_, outcome, bytes) in messages.iter().filter(|(s, _, _)| s == step) {
            let got = w.receive(bytes).await;
            assert_eq!(self::outcome(&got), outcome, "{step}: {got:?}");
            assert!(
                matches!(w.receive(bytes).await, Received::AlreadyApplied),
                "{step}, delivered again"
            );
        }
        let mut held = serde_json::Map::new();
        for (_, table, sql) in HOLDS_SQL.iter().filter(|(a, _, _)| *a == audience) {
            held.insert((*table).to_owned(), w.texts(sql).await.into());
        }
        assert_eq!(
            &serde_json::Value::Object(held),
            json,
            "{audience} after {step}"
        );
    }
    assert!(w.rejected().await.is_empty(), "{:?}", w.rejected().await);
}

#[sqlx::test(migrations = false)]
async fn a_device_holds_what_the_golden_messages_of_two_audiences_say(pool: SqlitePool) {
    follow_audience(pool, "devices").await;
}

#[sqlx::test(migrations = false)]
async fn the_erp_holds_what_the_golden_messages_of_two_audiences_say(pool: SqlitePool) {
    follow_audience(pool, "erp").await;
}

/// The golden adoption, as a replica that applied the provisioning takes it
/// — having lost item c between the steps, when `lose` — holds what the file
/// says: every row kept stays as it is, and is not swept; one it does not
/// hold it rejects, not held, and holds nothing of. Every message delivered
/// twice changes nothing the second time.
async fn follow_kept(pool: SqlitePool, lose: bool) {
    use crate::conformance::{golden, holds, GOLDEN_KEPT};
    let w = golden_replica(pool).await;
    let text = std::fs::read_to_string(GOLDEN_KEPT).expect("the golden adoption");
    let messages = golden(&text);
    for step in ["provision", "adopt"] {
        if step == "adopt" && lose {
            // Lost as a restore from an older copy loses it: behind the
            // engine's back.
            for sql in [
                "DROP TRIGGER sync_refuse_items_delete",
                "DELETE FROM items WHERE name = 'c'",
            ] {
                w.exec(sql).await.unwrap();
            }
        }
        for (_, expected, bytes) in messages.iter().filter(|(s, _, _)| s == step) {
            let got = w.receive(bytes).await;
            assert_eq!(outcome(&got), expected, "{step}: {got:?}");
            assert!(
                matches!(w.receive(bytes).await, Received::AlreadyApplied),
                "{step}, delivered again"
            );
        }
    }
    let held = serde_json::json!({
        "items": w.texts("SELECT name FROM items WHERE retired_at IS NULL ORDER BY name").await,
        "rejected": w.rejected().await,
    });
    let case = if lose { "lacks" } else { "holds" };
    let expected = holds(&text)
        .into_iter()
        .find(|(c, _)| c == case)
        .expect("what it holds")
        .1;
    assert_eq!(held, expected, "{case}");
}

/// A replica that holds every row a snapshot by adoption keeps keeps them,
/// and takes the one sent whole.
#[sqlx::test(migrations = false)]
async fn a_replica_keeps_the_rows_an_adoption_keeps(pool: SqlitePool) {
    follow_kept(pool, false).await;
}

/// A replica that lacks a row a snapshot by adoption keeps rejects it, not
/// held, for the server to send whole.
#[sqlx::test(migrations = false)]
async fn a_replica_rejects_a_kept_row_it_does_not_hold(pool: SqlitePool) {
    follow_kept(pool, true).await;
}

/// What a replica made of a message, as the corpora name it.
fn outcome(received: &Received) -> &'static str {
    match received {
        Received::Applied(_) => "applied",
        Received::SnapshotEnded => "ended",
        Received::Filed => "filed",
        Received::AlreadyApplied => "already",
        Received::Gap => "gap",
        Received::Malformed(_) => "malformed",
    }
}

/// Every message no server sends — the corpus in `tests/golden` — is what
/// its line says to the replica: a malformed one acknowledged, nothing
/// applied, and the replica goes on from where it was.
#[sqlx::test(migrations = false)]
async fn every_message_of_the_malformed_corpus_is_what_its_line_says(pool: SqlitePool) {
    let pool = settled(pool).await;
    use crate::conformance::{golden, EPOCH as SERVER, MALFORMED};
    let w = world(pool).await;
    let provisioned = Body::EndSnapshot(EndSnapshot {
        snapshot_id: SERVER.to_owned(),
        sequence: 100,
        epoch: SERVER.to_owned(),
        nonce: nonce_of(100),
        mac: crate::conformance::SEAL.to_vec(),
        ..EndSnapshot::default()
    })
    .encoded();
    w.receive(&provisioned).await;
    let corpus = golden(&std::fs::read_to_string(MALFORMED).expect("the corpus"));
    assert!(corpus.len() >= 20);
    let mut last = 100;
    for (case, expected, bytes) in corpus {
        let got = w.receive(&bytes).await;
        assert_eq!(outcome(&got), expected, "{case}: {got:?}");
        let applied: (String, i64) = sqlx::query_as("SELECT epoch, sequence FROM sync_applied")
            .fetch_one(&w.pool)
            .await
            .unwrap();
        if expected == "malformed" {
            assert_eq!(
                applied,
                (SERVER.to_owned(), last),
                "{case}: nothing applied"
            );
        }
        last = applied.1;
    }
    let last = u64::try_from(last).unwrap();
    let next = Body::Down(Down {
        tables: vec![upserts("items", vec![item(Uuid::now_v7(), "after")])],
        sequence: last + 1,
        previous: last,
        epoch: SERVER.to_owned(),
        nonce: nonce_of(last + 1),
        previous_nonce: nonce_of(last),
        mac: crate::conformance::SEAL.to_vec(),
        ..Down::default()
    })
    .encoded();
    assert!(matches!(w.receive(&next).await, Received::Applied(_)));
}

// ---------------------------------------------------------------------------
// Snapshots.

#[sqlx::test(migrations = false)]
async fn a_snapshot_keeps_what_it_names_and_lets_go_of_the_rest(pool: SqlitePool) {
    let w = world(pool).await;
    let [old, a, b] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(old, "old")])]))
        .await;

    let s = Uuid::now_v7().to_string();
    w.receive(&begin(2, &s, vec![upserts("items", vec![item(a, "a")])]))
        .await;
    w.receive(&down(3, &s, vec![upserts("items", vec![item(b, "b")])]))
        .await;
    assert_eq!(
        w.items().await,
        ["a", "b", "old"],
        "nothing goes before the end"
    );
    let ended = w.receive(&end(4, &s, &["items"])).await;
    assert!(matches!(ended, Received::SnapshotEnded), "{ended:?}");
    assert_eq!(w.items().await, ["a", "b"]);
}

/// A snapshot of nothing is only its end: every row of its tables goes.
#[sqlx::test(migrations = false)]
async fn a_snapshot_that_names_no_row_lets_go_of_every_row(pool: SqlitePool) {
    let w = world(pool).await;
    let [a] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    w.receive(&ending(
        BASE + 2,
        0,
        &Uuid::now_v7().to_string(),
        &["items"],
    ))
    .await;
    assert!(w.items().await.is_empty());
}

/// A table a snapshot covers and names no row of is emptied, while the
/// tables it named rows of keep them.
#[sqlx::test(migrations = false)]
async fn a_table_a_snapshot_names_no_row_of_is_emptied(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, aisle] = ids();
    let shelf = Shelf {
        aisle,
        slot: 1,
        label: "top".into(),
        revision: 1,
    };
    let shelf_key = key(&[&aisle.to_string(), "1"]);
    w.receive(&down(
        1,
        "",
        vec![upserts("shelves", vec![(shelf_key, json(&shelf))])],
    ))
    .await;
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(2, &s, vec![upserts("items", vec![item(a, "a")])]))
        .await;
    w.receive(&end(3, &s, &["items", "shelves"])).await;
    assert_eq!(w.items().await, ["a"]);
    assert_eq!(w.count("SELECT count(*) FROM shelves").await, 0);
}

/// A message that follows nothing begins a snapshot, and supersedes the one
/// in progress, whatever their ids say; a message of the superseded one is
/// one no server sends after it, and the end of the newer sweeps what only
/// the older named.
#[sqlx::test(migrations = false)]
async fn a_snapshot_begun_supersedes_the_one_in_progress(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b] = ids();
    let newer_id = Uuid::now_v7().to_string();
    let older_id = Uuid::now_v7().to_string();
    // The later id begins first: an id's clock says nothing of the order.
    w.receive(&begin(
        1,
        &older_id,
        vec![upserts("items", vec![item(a, "a")])],
    ))
    .await;
    w.receive(&begin(
        2,
        &newer_id,
        vec![upserts("items", vec![item(b, "b")])],
    ))
    .await;
    let stale = w.receive(&end(3, &older_id, &["items"])).await;
    assert!(matches!(stale, Received::Malformed(_)), "{stale:?}");
    assert_eq!(
        w.items().await,
        ["a", "b"],
        "the superseded end sweeps nothing"
    );
    w.receive(&end(3, &newer_id, &["items"])).await;
    assert_eq!(w.items().await, ["b"]);
}

/// An end delivered again changes nothing, and a message of a snapshot
/// that ended is one no server sends.
#[sqlx::test(migrations = false)]
async fn an_end_delivered_again_changes_nothing(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b] = ids();
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(1, &s, vec![upserts("items", vec![item(a, "a")])]))
        .await;
    w.receive(&end(2, &s, &["items"])).await;
    let again = w.receive(&end(2, &s, &["items"])).await;
    assert!(matches!(again, Received::AlreadyApplied), "{again:?}");
    let late = w
        .receive(&down(3, &s, vec![upserts("items", vec![item(b, "b")])]))
        .await;
    assert!(matches!(late, Received::Malformed(_)), "{late:?}");
    assert_eq!(w.items().await, ["a"]);
}

/// A server installed again begins with a snapshot, which the replica
/// follows whatever came before; a message of that epoch that follows one
/// the replica never applied is a gap.
#[sqlx::test(migrations = false)]
async fn a_new_epoch_begins_with_a_snapshot(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b] = ids();
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(1, &s, vec![upserts("items", vec![item(a, "a")])]))
        .await;
    let other = |bytes: Vec<u8>| {
        let mut message = ToReplica::decode(bytes.as_slice()).unwrap();
        match &mut message.body {
            Some(Body::Down(m)) => m.epoch = OTHER_EPOCH.to_owned(),
            Some(Body::EndSnapshot(m)) => m.epoch = OTHER_EPOCH.to_owned(),
            _ => {}
        }
        message.encode_to_vec()
    };
    let followed = w
        .receive(&other(down(
            2,
            "",
            vec![upserts("items", vec![item(b, "b")])],
        )))
        .await;
    assert!(matches!(followed, Received::Gap), "{followed:?}");
    let t = Uuid::now_v7().to_string();
    w.receive(&other(ending(5, 0, &t, &["items"]))).await;
    assert!(w.items().await.is_empty(), "named nothing in this epoch");
    let applied: (String, i64) = sqlx::query_as("SELECT epoch, sequence FROM sync_applied")
        .fetch_one(&w.pool)
        .await
        .unwrap();
    assert_eq!(applied, (OTHER_EPOCH.to_owned(), 5));
}

/// What the replica refused of a table it holds from no server, under a
/// server that is gone, is forgotten once a server installed again has
/// provisioned it: nothing would ever report it, and no snapshot names the
/// table to clear it.
#[sqlx::test(migrations = false)]
async fn a_rejection_of_an_unnamed_table_under_a_gone_server_is_cleared(pool: SqlitePool) {
    let w = world(pool).await;
    let a = Uuid::now_v7();
    w.receive(&down(1, "", vec![upserts("mystery", vec![item(a, "x")])]))
        .await;
    assert_eq!(w.rejected().await, [format!("mystery {a}")]);
    let mut provision =
        ToReplica::decode(ending(5, 0, &Uuid::now_v7().to_string(), &["items"]).as_slice())
            .unwrap();
    let Some(Body::EndSnapshot(end)) = &mut provision.body else {
        panic!("an end");
    };
    end.epoch = OTHER_EPOCH.to_owned();
    let ended = w.receive(&provision.encode_to_vec()).await;
    assert!(matches!(ended, Received::SnapshotEnded), "{ended:?}");
    assert!(w.rejected().await.is_empty());
}

/// A message that follows one the replica never applied — lost on the way,
/// or a replica restored from an older copy — is a gap, and so is every
/// message after it until a snapshot begins, even one that follows the last
/// applied: nothing is applied meanwhile. The replica says the newest
/// message it could not follow, once, and again whenever that grows; then
/// it follows the snapshot.
#[sqlx::test(migrations = false)]
async fn a_replica_that_missed_a_message_applies_nothing_until_a_snapshot(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b, c] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    w.up(0, false).await;
    // Message 2 is lost.
    let after = w
        .receive(&down(3, "", vec![upserts("items", vec![item(b, "b")])]))
        .await;
    assert!(matches!(after, Received::Gap), "{after:?}");
    let next = w
        .receive(&down(4, "", vec![upserts("items", vec![item(c, "c")])]))
        .await;
    assert!(matches!(next, Received::Gap), "{next:?}");
    assert_eq!(w.items().await, ["a"]);
    let told = w.up(0, false).await.expect("the gap said");
    assert_eq!(told.gap, BASE + 4, "the newest it could not follow");
    assert_eq!(
        (told.epoch.as_str(), told.sequence, told.nonce),
        (EPOCH, BASE + 1, nonce_of(BASE + 1))
    );
    assert!(w.up(0, false).await.is_none(), "said once");
    // One that follows the last applied: still nothing until a snapshot.
    let chained = w
        .receive(&numbered(
            BASE + 5,
            BASE + 1,
            "",
            vec![upserts("items", vec![item(c, "c")])],
        ))
        .await;
    assert!(matches!(chained, Received::Gap), "{chained:?}");
    assert_eq!(w.items().await, ["a"]);
    let grown = w.up(0, false).await.expect("said again: it grew");
    assert_eq!(grown.gap, BASE + 5);
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(6, &s, vec![upserts("items", vec![item(c, "c")])]))
        .await;
    w.receive(&end(7, &s, &["items"])).await;
    assert_eq!(w.items().await, ["c"]);
    let up = w.up(0, false).await.expect("what it applied");
    assert_eq!(up.gap, 0);
    assert_eq!((up.sequence, up.nonce), (BASE + 7, nonce_of(BASE + 7)));
}

/// A message whose number is the last applied's, of the same epoch, and
/// whose nonce is another — a server restored from an older copy, numbering
/// again — is not taken: the replica says again what it applied, nonce and
/// all, so the server finds out. And what follows it does not follow the
/// last applied.
#[sqlx::test(migrations = false)]
async fn a_message_numbered_again_with_another_nonce_is_not_taken(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    w.up(0, false).await.expect("what it applied");
    let again = Body::Down(Down {
        tables: vec![upserts("items", vec![item(b, "restored")])],
        sequence: BASE + 1,
        epoch: EPOCH.to_owned(),
        previous: BASE,
        nonce: 7,
        previous_nonce: nonce_of(BASE),
        mac: crate::conformance::SEAL.to_vec(),
        ..Down::default()
    })
    .encoded();
    assert!(matches!(w.receive(&again).await, Received::AlreadyApplied));
    let told = w.up(0, false).await.expect("said again");
    assert_eq!((told.sequence, told.nonce), (BASE + 1, nonce_of(BASE + 1)));
    let following = Body::Down(Down {
        tables: vec![upserts("items", vec![item(b, "restored")])],
        sequence: BASE + 2,
        epoch: EPOCH.to_owned(),
        previous: BASE + 1,
        nonce: 8,
        previous_nonce: 7,
        mac: crate::conformance::SEAL.to_vec(),
        ..Down::default()
    })
    .encoded();
    assert!(matches!(w.receive(&following).await, Received::Gap));
    assert_eq!(w.items().await, ["a"]);
}

// ---------------------------------------------------------------------------
// Numbers, versions, bodies: what a replica does with every message.

#[sqlx::test(migrations = false)]
async fn a_message_at_or_below_the_last_applied_changes_nothing(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b, c] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "one")])]))
        .await;
    w.receive(&down(2, "", vec![upserts("items", vec![item(b, "two")])]))
        .await;
    let past = w
        .receive(&down(1, "", vec![upserts("items", vec![item(c, "again")])]))
        .await;
    assert!(matches!(past, Received::AlreadyApplied), "{past:?}");
    assert_eq!(w.items().await, ["one", "two"]);
}

/// Numbers no server sends — 0, past 2^63 - 1, a message that follows
/// itself or a later one, one that follows nothing and begins no snapshot —
/// and an epoch that is no uuid, or no protocol, make the message
/// malformed: acknowledged, and nothing applied.
#[sqlx::test(migrations = false)]
async fn a_message_numbered_as_no_server_numbers_one_is_malformed(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b, c] = ids();
    let max = u64::try_from(i64::MAX).unwrap();
    for (sequence, previous) in [
        (0, 0),
        (max + 1, BASE),
        (u64::MAX, BASE),
        (BASE + 1, BASE + 1),
        (BASE + 1, BASE + 2),
        (BASE + 1, 0),
    ] {
        let got = w
            .receive(&numbered(
                sequence,
                previous,
                "",
                vec![upserts("items", vec![item(a, "a")])],
            ))
            .await;
        assert!(
            matches!(got, Received::Malformed(_)),
            "{sequence} after {previous}: {got:?}"
        );
    }
    let no_epoch = Body::Down(Down {
        tables: vec![upserts("items", vec![item(b, "b")])],
        sequence: BASE + 1,
        previous: BASE,
        epoch: "e".into(),
        ..Down::default()
    })
    .encoded();
    assert!(matches!(w.receive(&no_epoch).await, Received::Malformed(_)));
    let mut no_protocol = ToReplica::decode(down(1, "", Vec::new()).as_slice()).unwrap();
    no_protocol.protocol = 0;
    assert!(matches!(
        w.receive(&no_protocol.encode_to_vec()).await,
        Received::Malformed(_)
    ));
    assert!(w.items().await.is_empty());
    // The largest number is one.
    w.receive(&numbered(
        max,
        BASE,
        "",
        vec![upserts("items", vec![item(c, "c")])],
    ))
    .await;
    assert_eq!(w.items().await, ["c"]);
}

/// What a message names is bounded before it is stored or logged: an epoch
/// or a snapshot that is no uuid is malformed whatever its length, and what
/// the replica says of it is short.
#[sqlx::test(migrations = false)]
async fn an_epoch_or_snapshot_no_server_would_name_is_malformed_and_short(pool: SqlitePool) {
    let w = world(pool).await;
    let huge = "x".repeat(1 << 20);
    let message = |epoch: &str, snapshot: &str, previous: u64| {
        Body::Down(Down {
            snapshot_id: snapshot.to_owned(),
            tables: vec![upserts("items", vec![item(Uuid::now_v7(), "a")])],
            sequence: BASE + 1,
            epoch: epoch.to_owned(),
            previous,
            nonce: nonce_of(BASE + 1),
            previous_nonce: if previous == 0 { 0 } else { nonce_of(previous) },
            mac: vec![0x5e; 16],
        })
        .encoded()
    };
    for (bytes, what) in [
        (message(&huge, "", BASE), "epoch"),
        (message(EPOCH, &huge, 0), "snapshot"),
        (message(EPOCH, "snapshot", 0), "snapshot"),
    ] {
        let Received::Malformed(why) = w.receive(&bytes).await else {
            panic!("{what}: taken");
        };
        assert!(why.len() < 600, "{what}: {} bytes", why.len());
    }
    assert!(w.items().await.is_empty());
    assert_eq!(
        w.count("SELECT count(*) FROM sync_applied WHERE snapshot_id IS NOT NULL")
            .await,
        0
    );
}

/// A body this build does not know is malformed in its own protocol, and
/// waits for an update in a later one; bytes that are no message at all are
/// malformed.
#[sqlx::test(migrations = false)]
async fn a_body_this_build_does_not_know_waits_only_in_a_later_protocol(pool: SqlitePool) {
    let w = world(pool).await;
    // A protocol, then field 9 (a body a later build might send).
    let unknown = |protocol: u32| vec![0x08, protocol as u8, 0x4a, 0x02, 0x08, 0x01];
    for ours in 1..=envelope::PROTOCOL {
        let ours = w.receive(&unknown(ours)).await;
        assert!(matches!(ours, Received::Malformed(_)), "{ours:?}");
    }
    let later = w.replica.receive(&unknown(envelope::PROTOCOL + 1)).await;
    assert!(
        matches!(later, Err(ref e @ Error::Protocol { theirs, .. })
                 if theirs == envelope::PROTOCOL + 1 && e.is_transient()),
        "{later:?}"
    );
    assert!(matches!(
        w.receive(&[0xff, 0xff, 0xff]).await,
        Received::Malformed(_)
    ));
}

/// Whatever bytes arrive — a real message cut short, a byte flipped —
/// receiving them is never an error, and leaves the replica able to go on.
#[sqlx::test(migrations = false)]
async fn no_bytes_make_receiving_an_error(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b, aisle] = ids();
    let shelf = Shelf {
        aisle,
        slot: 3,
        label: "x".into(),
        revision: 2,
    };
    let message = begin(
        7,
        &Uuid::now_v7().to_string(),
        vec![
            upserts("items", vec![item(a, "a")]),
            upserts(
                "shelves",
                vec![(key(&[&aisle.to_string(), "3"]), json(&shelf))],
            ),
            deletes("items", vec![key(&[&b.to_string()])]),
        ],
    );
    let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        usize::try_from(seed % below as u64).unwrap()
    };
    for round in 0..300 {
        let mut bytes = message.clone();
        match round % 3 {
            0 => bytes.truncate(next(bytes.len())),
            1 => {
                let at = next(bytes.len());
                bytes[at] ^= 1 << next(8);
            }
            _ => {
                let at = next(bytes.len());
                bytes[at] = u8::try_from(next(256)).unwrap();
            }
        }
        match w.replica.receive(&bytes).await {
            Ok(_) | Err(Error::Protocol { .. }) => {}
            Err(e) => panic!("round {round}: {e}"),
        }
    }
    // Whatever the rounds left it at, a snapshot that begins is followed.
    w.receive(&numbered(
        u64::MAX >> 1,
        0,
        "after",
        vec![upserts("items", vec![item(b, "after")])],
    ))
    .await;
    assert!(w.items().await.contains(&"after".to_owned()));
}

/// What the server sends is taken whatever its version, an older one
/// included — a server restored from a copy, or whose clock was set back,
/// sends what it has, and the chain already orders its messages — for an
/// integer version and for an instant.
#[sqlx::test(migrations = false)]
async fn the_servers_version_is_taken_older_or_newer_whatever_its_type(pool: SqlitePool) {
    let w = world(pool).await;
    let [aisle, price] = ids();
    let shelf = |revision: i64, label: &str| {
        let row = Shelf {
            aisle,
            slot: 1,
            label: label.into(),
            revision,
        };
        upserts(
            "shelves",
            vec![(key(&[&aisle.to_string(), "1"]), json(&row))],
        )
    };
    let price_at = |seconds: i64, cents: i64| {
        let row = Price {
            id: price,
            cents,
            updated_at: at(seconds),
        };
        upserts("prices", vec![(key(&[&price.to_string()]), json(&row))])
    };
    let mut sequence = 0;
    let mut send = |table: Table| {
        sequence += 1;
        down(sequence, "", vec![table])
    };
    let label = "SELECT label FROM shelves";
    let cents = "SELECT CAST(cents AS TEXT) FROM prices";

    // Versions as a host keeps them: milliseconds since the epoch.
    let ms = 1_800_000_000_000;
    w.receive(&send(shelf(ms + 5, "five"))).await;
    w.receive(&send(shelf(ms + 3, "three"))).await;
    assert_eq!(w.texts(label).await, ["three"], "older: taken");
    w.receive(&send(shelf(ms + 10, "ten"))).await;
    assert_eq!(w.texts(label).await, ["ten"], "newer: taken");
    w.receive(&send(shelf(ms + 10, "ten again"))).await;
    assert_eq!(w.texts(label).await, ["ten again"], "equal: taken");

    w.receive(&send(price_at(60, 600))).await;
    w.receive(&send(price_at(30, 300))).await;
    assert_eq!(w.texts(cents).await, ["300"]);
    w.receive(&send(price_at(61, 610))).await;
    assert_eq!(w.texts(cents).await, ["610"]);
}

/// Keys of every shape — two parts, an integer among them — are taken, let
/// go of and swept by what they are, and written in one form wherever they
/// are compared: a uuid that came uppercase or without hyphens included.
#[sqlx::test(migrations = false)]
async fn keys_of_every_shape_are_read_and_written_in_one_form(pool: SqlitePool) {
    let w = world(pool).await;
    let [aisle, a] = ids();
    let shelf = |slot: i64| {
        let row = Shelf {
            aisle,
            slot,
            label: format!("slot {slot}"),
            revision: 1,
        };
        (key(&[&aisle.to_string(), &slot.to_string()]), json(&row))
    };
    w.receive(&down(
        1,
        "",
        vec![upserts("shelves", vec![shelf(1), shelf(2), shelf(3)])],
    ))
    .await;
    let shouted = aisle.simple().to_string().to_uppercase();
    w.receive(&down(
        2,
        "",
        vec![deletes("shelves", vec![key(&[&shouted, "+2"])])],
    ))
    .await;
    assert_eq!(
        w.texts("SELECT label FROM shelves ORDER BY slot").await,
        ["slot 1", "slot 3"]
    );
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(3, &s, vec![upserts("shelves", vec![shelf(3)])]))
        .await;
    w.receive(&end(4, &s, &["shelves"])).await;
    assert_eq!(w.texts("SELECT label FROM shelves").await, ["slot 3"]);
    // A row that does not decode is reported by its key, in that one form.
    let broken = upserts("items", vec![(key(&[&a.simple().to_string()]), vec![0xff])]);
    w.receive(&down(5, "", vec![broken])).await;
    assert_eq!(w.rejected().await, [format!("items {a}")]);
    let up = w.up(0, true).await.expect("digests");
    let shelves = up.digests.iter().find(|d| d.table == "shelves").unwrap();
    assert_eq!(
        shelves.fingerprint,
        envelope::fingerprint([format!("{aisle}|3")])
    );
}

// ---------------------------------------------------------------------------
// Rows the replica cannot take, or let go of.

#[sqlx::test(migrations = false)]
async fn a_row_the_replica_cannot_take_is_reported_until_it_takes_it(pool: SqlitePool) {
    let w = world(pool).await;
    let [good, broken] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "items",
            vec![
                item(good, "good"),
                (key(&[&broken.to_string()]), vec![0xff, 0xff]),
            ],
        )],
    ))
    .await;
    assert_eq!(w.items().await, ["good"]);
    assert_eq!(w.rejected().await, [format!("items {broken}")]);
    let up = w.up(0, false).await.expect("the refusal");
    assert_eq!(up.rejected.len(), 1);
    assert_eq!(up.rejected[0].key, Some(key(&[&broken.to_string()])));
    assert_eq!(up.sequence, BASE + 1, "confirmed with its refusal");
    assert!(w.up(0, false).await.is_none(), "said once");
    assert!(
        w.rejected().await.is_empty(),
        "forgotten once told: the replica holds nothing of it to leave out"
    );

    w.receive(&down(
        2,
        "",
        vec![upserts(
            "items",
            vec![
                item(broken, "fixed"),
                (key(&[&good.to_string()]), vec![0xff, 0xff]),
            ],
        )],
    ))
    .await;
    assert_eq!(w.items().await, ["fixed", "good"]);
    w.up(0, false).await.expect("the refusal");
    assert_eq!(
        w.rejected().await,
        [format!("items {good}")],
        "kept once told: the replica holds an older copy, which its digests leave out"
    );
}

/// A snapshot names the rows it carried that the replica refused only
/// where the replica holds a copy the sweep must not take: what a server
/// sends the replica cannot take, however much, is not kept to be named.
#[sqlx::test(migrations = false)]
async fn a_snapshot_names_only_refused_rows_the_replica_holds(pool: SqlitePool) {
    let w = world_with(pool, roomy()).await;
    let [held] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(held, "held")])],
    ))
    .await;
    let mut rows: Vec<(WireKey, Vec<u8>)> = (0..500)
        .map(|_| (key(&[&Uuid::now_v7().to_string()]), vec![0xff, 0xff]))
        .collect();
    rows.push((key(&[&held.to_string()]), vec![0xff, 0xff]));
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(2, &s, vec![upserts("items", rows)])).await;
    assert_eq!(
        w.count("SELECT count(*) FROM sync_snapshot_keys").await,
        1,
        "the one it holds"
    );
    w.receive(&end(3, &s, &["items"])).await;
    assert_eq!(w.items().await, ["held"], "refused, so kept");
}

#[sqlx::test(migrations = false)]
async fn a_table_this_build_does_not_mirror_is_rejected_row_by_row(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts("newer", vec![item(a, "a"), item(b, "b")])],
    ))
    .await;
    assert_eq!(
        w.rejected().await,
        BTreeSet::from([format!("newer {a}"), format!("newer {b}")])
            .into_iter()
            .collect::<Vec<_>>()
    );
    let up = w.up(0, false).await.expect("the rejections");
    assert_eq!(up.rejected.len(), 2);
    assert_eq!(up.sequence, BASE + 1, "confirmed once reported");
    assert!(
        w.rejected().await.is_empty(),
        "no snapshot clears a table this build does not hold: forgotten once told"
    );
}

/// What a server says is kept within bounds, whatever it says: a reason is
/// cut, a table this build does not know named or keyed longer than any
/// table is not kept, and a rejection is told however long its reason was.
#[sqlx::test(migrations = false)]
async fn what_a_server_says_is_kept_within_bounds(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec(&format!(
        "CREATE TRIGGER wordy BEFORE INSERT ON items BEGIN SELECT RAISE(ABORT, '{}'); END",
        "é".repeat(5000)
    ))
    .await
    .unwrap();
    let [a, b] = ids();
    let long = "t".repeat(10_000);
    let mut keyed = upserts("unknown", vec![item(b, "b")]);
    keyed.keys[0].parts[0] = "k".repeat(10_000);
    w.receive(&down(
        1,
        "",
        vec![
            upserts("items", vec![item(a, "a")]),
            upserts(&long, vec![item(b, "b")]),
            keyed,
        ],
    ))
    .await;
    assert_eq!(w.rejected().await, [format!("items {a}")]);
    let longest = w
        .count("SELECT max(length(CAST(reason AS BLOB))) FROM sync_rejections")
        .await;
    assert!((500..=512).contains(&longest), "{longest}");
    let up = w.up(0, false).await.expect("the rejection");
    assert_eq!(
        (up.rejected.len(), up.sequence),
        (1, BASE + 1),
        "told, and the message confirmed"
    );
}

/// The longest field any event logged on this thread wrote, while it is
/// the default.
struct Longest(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl tracing::Subscriber for Longest {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Widest(usize);
        impl tracing::field::Visit for Widest {
            fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 = self.0.max(format!("{value:?}").len());
            }
        }
        let mut widest = Widest(0);
        event.record(&mut widest);
        self.0
            .fetch_max(widest.0, std::sync::atomic::Ordering::Relaxed);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// What a server sends is logged within bounds, however long: a key that
/// does not parse, a row that does not decode, a table a snapshot names
/// that the replica does not hold.
#[sqlx::test(migrations = false)]
async fn what_a_server_says_is_logged_within_bounds(pool: SqlitePool) {
    let w = world(pool).await;
    let longest = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _logging = tracing::subscriber::set_default(Longest(longest.clone()));
    let huge = "x".repeat(1 << 20);
    let mut unkeyed = upserts("items", vec![item(Uuid::now_v7(), "a")]);
    unkeyed.keys[0].parts[0] = huge.clone();
    let mut gone = deletes("items", vec![key(&[&huge])]);
    gone.table = "items".to_owned();
    let wordy = format!("{{\"id\": \"{huge}\"}}").into_bytes();
    let price = upserts("prices", vec![(key(&[&Uuid::now_v7().to_string()]), wordy)]);
    w.receive(&down(1, "", vec![unkeyed, gone, price])).await;
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(2, &s, Vec::new())).await;
    w.receive(&end(3, &s, &[&huge])).await;
    let longest = longest.load(std::sync::atomic::Ordering::Relaxed);
    assert!(longest > 0, "logged");
    assert!(longest < 1024, "a field of {longest} bytes");
}

/// A message carries what the replica takes at most — rows, tables, the
/// uploads it answers — or is malformed; and rows of tables it does not
/// take, however many parts name them, are rejected — and logged — once
/// per table.
#[sqlx::test(migrations = false)]
async fn a_message_carries_what_the_replica_takes_at_most(pool: SqlitePool) {
    let settings = Settings {
        inbound: Limits::new(3, 1 << 20).unwrap(),
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let ghost = |n: u8| upserts("ghosts", vec![(key(&[&n.to_string()]), vec![n])]);
    let parts = vec![ghost(1), ghost(2), ghost(3)];
    let foreign = foreign_rows(&codecs(), &parts);
    assert_eq!(
        foreign,
        [(
            "ghosts",
            vec!["1".to_owned(), "2".to_owned(), "3".to_owned()]
        )],
        "one table to reject and log, however many parts name it"
    );
    let received = w.receive(&down(1, "", parts)).await;
    assert!(matches!(received, Received::Applied(_)), "{received:?}");
    assert_eq!(w.rejected().await, ["ghosts 1", "ghosts 2", "ghosts 3"]);
    let four = down(2, "", vec![ghost(1), ghost(2), ghost(3), ghost(4)]);
    assert!(matches!(w.receive(&four).await, Received::Malformed(_)));
    let rows = (0..4).map(|n| item(Uuid::from_u128(n), "x")).collect();
    let four = down(2, "", vec![upserts("items", rows)]);
    assert!(matches!(w.receive(&four).await, Received::Malformed(_)));
    let filed = Body::Filed(Filed {
        uploads: vec![1, 2, 3, 4],
    });
    assert!(matches!(
        w.receive(&filed.encoded()).await,
        Received::Malformed(_)
    ));
}

/// Shapes no server sends cost nothing: rows with keys not one per row are
/// a malformed message, applied not at all; a snapshot's end that names a
/// table again and again sweeps it once.
#[sqlx::test(migrations = false)]
async fn shapes_no_server_sends_cost_nothing(pool: SqlitePool) {
    let w = world_with(pool, roomy()).await;
    let [a, b] = ids();
    let mut unkeyed = upserts("items", vec![item(a, "a"), item(b, "b")]);
    unkeyed.keys.pop();
    let received = w.receive(&down(1, "", vec![unkeyed])).await;
    assert!(matches!(received, Received::Malformed(_)), "{received:?}");
    assert!(w.items().await.is_empty());
    assert_eq!(
        w.count("SELECT sequence FROM sync_applied").await,
        i64::try_from(BASE).unwrap(),
        "not applied: the next one is a gap"
    );

    let s = Uuid::now_v7().to_string();
    w.receive(&begin(1, &s, vec![upserts("items", vec![item(a, "a")])]))
        .await;
    let tables = vec!["items"; 200_000];
    let started = std::time::Instant::now();
    assert!(matches!(
        w.receive(&end(2, &s, &tables)).await,
        Received::SnapshotEnded
    ));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(w.items().await, ["a"]);
}

/// A row a trigger refuses — as a bug in this build would — is the only one
/// left out, and so is a delete it refuses: the rest of the message is
/// taken.
#[sqlx::test(migrations = false)]
async fn what_a_trigger_refuses_is_the_only_thing_rejected(pool: SqlitePool) {
    let w = world(pool).await;
    let [good, poison, kept, gone] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "items",
            vec![item(kept, "kept"), item(gone, "gone")],
        )],
    ))
    .await;
    w.exec(
        "CREATE TRIGGER a_bug BEFORE INSERT ON items WHEN NEW.name = 'poison' \
         BEGIN SELECT RAISE(ABORT, 'this build cannot take it'); END; \
         CREATE TRIGGER another BEFORE DELETE ON items WHEN OLD.name = 'kept' \
         BEGIN SELECT RAISE(ABORT, 'this build cannot let it go'); END;",
    )
    .await
    .unwrap();
    w.receive(&down(
        2,
        "",
        vec![
            upserts("items", vec![item(good, "good"), item(poison, "poison")]),
            deletes(
                "items",
                vec![key(&[&kept.to_string()]), key(&[&gone.to_string()])],
            ),
        ],
    ))
    .await;
    assert_eq!(w.items().await, ["good", "kept"]);
    assert_eq!(
        w.rejected().await,
        [format!("items {kept}"), format!("items {poison}")]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    );
}

/// A row whose refusal rolls back the whole transaction — a trigger's
/// `RAISE(ROLLBACK)` — never fails the message for ever: the message is
/// applied again, row by row, without it, and it is rejected; so is a
/// delete, or a sweep, refused so.
#[sqlx::test(migrations = false)]
async fn a_row_that_rolls_back_the_whole_message_is_rejected_and_the_rest_taken(pool: SqlitePool) {
    let w = world(pool).await;
    let [good, poison, kept, gone, swept, stays] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "items",
            vec![item(kept, "kept"), item(gone, "gone"), item(swept, "swept")],
        )],
    ))
    .await;
    w.exec(
        "CREATE TRIGGER a_bug BEFORE INSERT ON items WHEN NEW.name = 'poison' \
         BEGIN SELECT RAISE(ROLLBACK, 'this build cannot take it'); END; \
         CREATE TRIGGER another BEFORE DELETE ON items WHEN OLD.name IN ('kept', 'swept') \
         BEGIN SELECT RAISE(ROLLBACK, 'this build cannot let it go'); END;",
    )
    .await
    .unwrap();
    let received = w
        .receive(&down(
            2,
            "",
            vec![
                upserts("items", vec![item(good, "good"), item(poison, "poison")]),
                deletes(
                    "items",
                    vec![key(&[&kept.to_string()]), key(&[&gone.to_string()])],
                ),
            ],
        ))
        .await;
    let Received::Applied(applied) = received else {
        panic!("{received:?}");
    };
    assert_eq!(applied[0].keys, [vec![crate::row::KeyPart::Uuid(good)]]);
    assert_eq!(w.items().await, ["good", "kept", "swept"]);
    let mut rejected = vec![format!("items {kept}"), format!("items {poison}")];
    rejected.sort();
    assert_eq!(w.rejected().await, rejected);
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(
        3,
        &s,
        vec![upserts("items", vec![item(stays, "stays")])],
    ))
    .await;
    assert!(matches!(
        w.receive(&end(4, &s, &["items"])).await,
        Received::SnapshotEnded
    ));
    assert_eq!(w.items().await, ["kept", "stays", "swept"]);
    let mut rejected = vec![format!("items {kept}"), format!("items {swept}")];
    rejected.sort();
    assert_eq!(w.rejected().await, rejected, "the sweep's, since it began");
    let reasons = w.texts("SELECT reason FROM sync_rejections").await;
    assert!(
        reasons
            .iter()
            .all(|r| r.ends_with("this build cannot let it go")),
        "{reasons:?}"
    );
    assert_eq!(
        w.count("SELECT sequence FROM sync_applied").await,
        i64::try_from(BASE + 4).unwrap()
    );
}

/// A failure of the replica's own storage — the disk full in the middle of
/// a message — fails the message, whole: nothing of it applied, nothing
/// rejected, and it is taken when it comes again.
#[sqlx::test(migrations = false)]
async fn a_disk_full_while_applying_leaves_the_message_to_come_again(pool: SqlitePool) {
    let w = world_with(pool, roomy()).await;
    let pages: i64 = w.count("PRAGMA page_count").await;
    let options = (*w.pool.connect_options())
        .clone()
        .pragma("max_page_count", (pages + 2).to_string());
    let full = SqlitePool::connect_with(options).await.unwrap();
    let cramped = Replica::new(full, codecs(), w.me, w.uplink.clone(), roomy())
        .await
        .unwrap();
    let rows: Vec<(WireKey, Vec<u8>)> = (0..2000)
        .map(|n| item(Uuid::now_v7(), &format!("{n:0>200}")))
        .collect();
    let message = down(1, "", vec![upserts("items", rows)]);
    match cramped.receive(&message).await {
        Err(e) => assert!(e.is_transient(), "{e}"),
        Ok(received) => panic!("applied on a full disk: {received:?}"),
    }
    assert_eq!(w.count("SELECT count(*) FROM items").await, 0);
    assert!(w.rejected().await.is_empty());
    assert_eq!(
        w.count("SELECT sequence FROM sync_applied").await,
        i64::try_from(BASE).unwrap()
    );
    w.receive(&message).await;
    assert_eq!(w.count("SELECT count(*) FROM items").await, 2000);
}

/// A message larger than one statement binds is written in as many as it
/// takes, never as rows a statement refused: rows, and deletes, past
/// SQLite's limit of variables.
#[sqlx::test(migrations = false)]
async fn a_message_past_a_statements_variables_is_taken_whole(pool: SqlitePool) {
    let w = world_with(pool, roomy()).await;
    let ids: Vec<Uuid> = (0..crate::dialect::MAX_BINDS + 10)
        .map(|_| Uuid::now_v7())
        .collect();
    let rows = ids.iter().map(|id| item(*id, "n")).collect();
    w.receive(&down(1, "", vec![upserts("items", rows)])).await;
    assert_eq!(
        w.count("SELECT count(*) FROM items").await,
        i64::try_from(ids.len()).unwrap()
    );
    // Keyed by two columns: half as many keys a statement.
    let aisle = Uuid::now_v7();
    let shelves: Vec<(WireKey, Vec<u8>)> = (0..crate::dialect::MAX_BINDS / 2 + 10)
        .map(|slot| {
            let shelf = Shelf {
                aisle,
                slot: i64::try_from(slot).unwrap(),
                label: String::new(),
                revision: 1,
            };
            (key(&[&aisle.to_string(), &slot.to_string()]), json(&shelf))
        })
        .collect();
    let slots: Vec<WireKey> = shelves.iter().map(|(k, _)| k.clone()).collect();
    w.receive(&down(2, "", vec![upserts("shelves", shelves)]))
        .await;
    let gone = ids.iter().map(|id| key(&[&id.to_string()])).collect();
    w.receive(&down(
        3,
        "",
        vec![deletes("items", gone), deletes("shelves", slots)],
    ))
    .await;
    assert_eq!(w.count("SELECT count(*) FROM items").await, 0);
    assert_eq!(w.count("SELECT count(*) FROM shelves").await, 0);
    assert!(w.rejected().await.is_empty());
}

/// A row a row of the replica's own points at is retired where the table
/// can retire it, and otherwise rejected — whether the key pointing at it is
/// checked at once or at commit, the message commits.
#[sqlx::test(migrations = false)]
async fn a_row_still_pointed_at_is_retired_or_rejected_never_a_failed_message(pool: SqlitePool) {
    let w = world(pool).await;
    let [item_id, price_id, free] = ids();
    let price = Price {
        id: price_id,
        cents: 100,
        updated_at: at(0),
    };
    w.receive(&down(
        1,
        "",
        vec![
            upserts("items", vec![item(item_id, "pointed"), item(free, "free")]),
            upserts(
                "prices",
                vec![(key(&[&price_id.to_string()]), json(&price))],
            ),
        ],
    ))
    .await;
    sqlx::query("INSERT INTO receipts (item_id) VALUES ($1)")
        .bind(item_id)
        .execute(&w.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO quotes (price_id) VALUES ($1)")
        .bind(price_id)
        .execute(&w.pool)
        .await
        .unwrap();
    w.receive(&down(
        2,
        "",
        vec![
            deletes("prices", vec![key(&[&price_id.to_string()])]),
            deletes(
                "items",
                vec![key(&[&item_id.to_string()]), key(&[&free.to_string()])],
            ),
        ],
    ))
    .await;
    assert!(w.items().await.is_empty());
    assert_eq!(
        w.texts("SELECT name FROM items WHERE retired_at IS NOT NULL")
            .await,
        ["pointed"],
        "retired, still there for the receipt"
    );
    assert_eq!(w.count("SELECT count(*) FROM prices").await, 1);
    assert_eq!(w.rejected().await, [format!("prices {price_id}")]);
    // Sent again, the retired row is live again.
    w.receive(&down(
        3,
        "",
        vec![upserts("items", vec![item(item_id, "back")])],
    ))
    .await;
    assert_eq!(w.items().await, ["back"]);
}

/// A mirrored table whose foreign key is deferred fails the commit of a
/// message that sends a row without its parent, and that message would come
/// again for ever: the row is refused, as one the database refuses at once,
/// and the rest of the message is applied — however many rows are in it.
#[sqlx::test(migrations = false)]
async fn a_row_whose_deferred_parent_is_missing_is_refused_not_the_message(pool: SqlitePool) {
    let tables = TABLES.replace(
        "CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL,",
        "CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL \
         REFERENCES items (id) DEFERRABLE INITIALLY DEFERRED,",
    );
    let w = world_over(pool, &tables, roomy()).await;
    let parent = Uuid::from_u128(1);
    let price = |id: Uuid| {
        let row = Price {
            id,
            cents: 1,
            updated_at: at(0),
        };
        (key(&[&id.to_string()]), json(&row))
    };
    let orphans: Vec<Uuid> = (10..510).map(Uuid::from_u128).collect();
    let mut rows = vec![price(parent)];
    rows.extend(orphans.iter().map(|id| price(*id)));
    w.receive(&down(
        1,
        "",
        vec![
            upserts("items", vec![item(parent, "parent")]),
            upserts("prices", rows),
        ],
    ))
    .await;
    assert_eq!(
        w.texts("SELECT lower(hex(id)) FROM prices").await.len(),
        1,
        "the price with a parent"
    );
    assert_eq!(w.count("SELECT count(*) FROM sync_rejections").await, 500);
    assert_eq!(w.items().await, ["parent"]);
    // Sent again with its parent, a refused row is taken and no more reported.
    w.receive(&down(
        2,
        "",
        vec![
            upserts("items", vec![item(orphans[0], "late")]),
            upserts("prices", vec![price(orphans[0])]),
        ],
    ))
    .await;
    assert_eq!(w.count("SELECT count(*) FROM prices").await, 2);
    assert_eq!(w.count("SELECT count(*) FROM sync_rejections").await, 499);
}

/// A row sent beside a key that is not its own is no row the server meant:
/// it is rejected under the key it came beside, and nothing is held under
/// either — even where its parent is missing and a deferred key would
/// refuse the commit, which the row's own key, not the wire's, would have
/// to be found by.
#[sqlx::test(migrations = false)]
async fn a_row_beside_another_key_is_rejected_under_that_key(pool: SqlitePool) {
    let tables = TABLES.replace(
        "CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL,",
        "CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL \
         REFERENCES items (id) DEFERRABLE INITIALLY DEFERRED,",
    );
    let w = world_over(pool, &tables, Settings::default()).await;
    let [parent, beside, orphan, fine, lost] = ids();
    let price = |id: Uuid| {
        json(&Price {
            id,
            cents: 1,
            updated_at: at(0),
        })
    };
    let (_, item_row) = item(orphan, "orphan");
    w.receive(&down(
        1,
        "",
        vec![
            upserts(
                "items",
                vec![
                    item(parent, "parent"),
                    item(fine, "fine"),
                    (key(&[&beside.to_string()]), item_row),
                ],
            ),
            upserts(
                "prices",
                vec![
                    (key(&[&parent.to_string()]), price(parent)),
                    (key(&[&beside.to_string()]), price(lost)),
                ],
            ),
        ],
    ))
    .await;
    assert_eq!(w.items().await, ["fine", "parent"]);
    assert_eq!(w.count("SELECT count(*) FROM prices").await, 1);
    let mut expected = vec![format!("items {beside}"), format!("prices {beside}")];
    expected.sort();
    assert_eq!(w.rejected().await, expected);
}

/// Items that point at one another, as a tree does: each at its parent, the
/// root at itself.
fn tree_tables() -> String {
    TABLES.replace(
        "partition_id BLOB NOT NULL,",
        "partition_id BLOB NOT NULL REFERENCES items (id),",
    )
}

/// An item of the tree, under `parent`.
fn node(id: Uuid, parent: Uuid, name: &str) -> (WireKey, Vec<u8>) {
    let row = ItemRow {
        id: id.to_string(),
        partition_id: parent.to_string(),
        name: name.to_owned(),
    };
    (key(&[&id.to_string()]), row.encode_to_vec())
}

/// Rows let go of together that point only at one another go together — a
/// tree whose root points at itself, in whatever order its keys come, and
/// however the database is made to take them one by one; but what a row of
/// the replica's own points at is retired, and so is what that one points
/// at in turn, which the retired row still needs.
#[sqlx::test(migrations = false)]
async fn rows_let_go_of_together_that_point_at_one_another_go_together(pool: SqlitePool) {
    let w = world_over(pool, &tree_tables(), Settings::default()).await;
    let [root, child, grand, other] = ids();
    let tree = |n: u64, names: [&str; 3]| {
        down(
            n,
            "",
            vec![upserts(
                "items",
                vec![
                    node(root, root, names[0]),
                    node(child, root, names[1]),
                    node(grand, child, names[2]),
                    node(other, other, "other"),
                ],
            )],
        )
    };
    let gone = |n: u64| {
        let keys = [root, child, grand]
            .iter()
            .map(|id| key(&[&id.to_string()]))
            .collect();
        down(n, "", vec![deletes("items", keys)])
    };
    w.receive(&tree(1, ["root", "child", "grand"])).await;
    w.receive(&gone(2)).await;
    assert_eq!(w.texts("SELECT name FROM items").await, ["other"]);
    assert!(w.rejected().await.is_empty());

    // Taken one by one, a parent before its children cannot go alone: it
    // goes once they have.
    w.exec(
        "CREATE TRIGGER one_by_one BEFORE DELETE ON items WHEN OLD.name = 'other' \
         BEGIN SELECT RAISE(ABORT, 'kept'); END",
    )
    .await
    .unwrap();
    w.receive(&tree(3, ["root", "child", "grand"])).await;
    let keys = [root, child, grand, other]
        .iter()
        .map(|id| key(&[&id.to_string()]))
        .collect();
    w.receive(&down(4, "", vec![deletes("items", keys)])).await;
    assert_eq!(w.texts("SELECT name FROM items").await, ["other"]);
    assert_eq!(w.rejected().await, [format!("items {other}")]);

    // A receipt of the replica's own keeps the leaf, and the leaf the rest.
    w.receive(&tree(5, ["root", "child", "grand"])).await;
    sqlx::query("INSERT INTO receipts (item_id) VALUES ($1)")
        .bind(grand)
        .execute(&w.pool)
        .await
        .unwrap();
    w.receive(&gone(6)).await;
    assert_eq!(w.items().await, ["other"]);
    assert_eq!(
        w.count("SELECT count(*) FROM items WHERE retired_at IS NOT NULL")
            .await,
        3
    );
    assert!(w.rejected().await.is_empty(), "taken again since");
    // A snapshot that names none of them sweeps them as one.
    sqlx::query("DELETE FROM receipts")
        .execute(&w.pool)
        .await
        .unwrap();
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(
        7,
        &s,
        vec![upserts("items", vec![node(other, other, "other")])],
    ))
    .await;
    w.receive(&end(8, &s, &["items"])).await;
    assert_eq!(w.texts("SELECT name FROM items").await, ["other"]);
}

/// A key the database checks only at commit, on a column other than the
/// key: a row of the replica's own, or of the server's, points at a shelf's
/// label, and a message changes or lets go of that shelf. The commit would
/// refuse the message on every delivery; instead the row that changed is
/// found, and rejected — it keeps what it held — and the rest is taken.
#[sqlx::test(migrations = false)]
async fn a_key_checked_at_commit_finds_the_row_that_broke_it(pool: SqlitePool) {
    let tables = TABLES.replace("label TEXT NOT NULL,", "label TEXT NOT NULL UNIQUE,")
        + "CREATE TABLE tags (id INTEGER PRIMARY KEY, \
             label TEXT REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED);";
    let w = world_over(pool, &tables, Settings::default()).await;
    let aisle = Uuid::now_v7();
    let shelf = |slot: i64, label: &str| {
        let row = Shelf {
            aisle,
            slot,
            label: label.to_owned(),
            revision: 1,
        };
        (key(&[&aisle.to_string(), &slot.to_string()]), json(&row))
    };
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "shelves",
            vec![shelf(1, "tagged"), shelf(2, "free"), shelf(3, "kept")],
        )],
    ))
    .await;
    w.exec("INSERT INTO tags (label) VALUES ('tagged'), ('kept')")
        .await
        .unwrap();
    let mut part = upserts("shelves", vec![shelf(1, "renamed"), shelf(2, "free too")]);
    part.deletes = vec![key(&[&aisle.to_string(), "3"])];
    w.receive(&down(
        2,
        "",
        vec![part, upserts("items", vec![item(Uuid::now_v7(), "taken")])],
    ))
    .await;
    assert_eq!(
        w.texts("SELECT label FROM shelves ORDER BY slot").await,
        ["tagged", "free too", "kept"]
    );
    assert_eq!(w.items().await, ["taken"]);
    assert_eq!(
        w.rejected().await,
        [format!("shelves {aisle}|1"), format!("shelves {aisle}|3")]
    );
}

/// A key checked at commit compares as the database compares it — by the
/// parent column's collation, and its affinity applied to what points at
/// it — and the row that broke it is found so, however the values are
/// spelled: one that points at a label in another case under `NOCASE`, or
/// at a text label by a number.
#[sqlx::test(migrations = false)]
async fn a_key_checked_at_commit_is_found_by_the_databases_own_comparison(pool: SqlitePool) {
    let tables = TABLES.replace(
        "label TEXT NOT NULL,",
        "label TEXT NOT NULL UNIQUE COLLATE NOCASE,",
    ) + "CREATE TABLE tags (id INTEGER PRIMARY KEY, \
           label TEXT REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED);
         CREATE TABLE counts (id INTEGER PRIMARY KEY, \
           label INTEGER REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED);";
    let w = world_over(pool, &tables, Settings::default()).await;
    let aisle = Uuid::now_v7();
    let shelf = |slot: i64, label: &str| {
        let row = Shelf {
            aisle,
            slot,
            label: label.to_owned(),
            revision: 1,
        };
        (key(&[&aisle.to_string(), &slot.to_string()]), json(&row))
    };
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "shelves",
            vec![shelf(1, "tagged"), shelf(2, "7"), shelf(3, "free")],
        )],
    ))
    .await;
    w.exec("INSERT INTO tags (label) VALUES ('TAGGED'); INSERT INTO counts (label) VALUES (7)")
        .await
        .unwrap();
    w.receive(&down(
        2,
        "",
        vec![upserts(
            "shelves",
            vec![shelf(1, "renamed"), shelf(2, "eight"), shelf(3, "free too")],
        )],
    ))
    .await;
    assert_eq!(
        w.texts("SELECT label FROM shelves ORDER BY slot").await,
        ["tagged", "7", "free too"]
    );
    assert_eq!(
        w.rejected().await,
        [format!("shelves {aisle}|1"), format!("shelves {aisle}|2")]
    );
}

/// A refusal at commit that no row explains — a key of a table without
/// rowids, which the database's check cannot point to — refuses every row
/// of the message: the replica takes none of it, reports each, and follows
/// it, rather than failing it for ever.
#[sqlx::test(migrations = false)]
async fn a_refusal_no_row_explains_refuses_the_whole_message(pool: SqlitePool) {
    let tables = TABLES.replace("label TEXT NOT NULL,", "label TEXT NOT NULL UNIQUE,")
        + "CREATE TABLE marks (label TEXT PRIMARY KEY \
             REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED) WITHOUT ROWID;";
    let w = world_over(pool, &tables, Settings::default()).await;
    let (aisle, id) = (Uuid::now_v7(), Uuid::now_v7());
    let shelf = |label: &str| {
        let row = Shelf {
            aisle,
            slot: 1,
            label: label.to_owned(),
            revision: 1,
        };
        (key(&[&aisle.to_string(), "1"]), json(&row))
    };
    w.receive(&down(1, "", vec![upserts("shelves", vec![shelf("x")])]))
        .await;
    w.exec("INSERT INTO marks (label) VALUES ('x')")
        .await
        .unwrap();
    let received = w
        .receive(&down(
            2,
            "",
            vec![
                upserts("shelves", vec![shelf("y")]),
                upserts("items", vec![item(id, "a")]),
            ],
        ))
        .await;
    assert!(matches!(received, Received::Applied(_)), "{received:?}");
    assert_eq!(w.texts("SELECT label FROM shelves").await, ["x"]);
    assert!(w.items().await.is_empty());
    assert_eq!(
        w.rejected().await,
        [format!("items {id}"), format!("shelves {aisle}|1")]
    );
    w.receive(&down(3, "", vec![upserts("items", vec![item(id, "a")])]))
        .await;
    assert_eq!(w.items().await, ["a"], "followed");
}

/// Whatever a server sends a replica whose database refuses rows in every
/// way it can — a trigger that aborts, one that rolls the whole transaction
/// back, one that fails with an error of its own, unique values, keys
/// checked at once and at commit, by collation and by affinity — and
/// whatever the host writes between messages, receiving never errs: the
/// replica's storage and a later protocol are the only errors there are.
#[sqlx::test(migrations = false)]
async fn nothing_a_message_carries_makes_receiving_an_error(pool: SqlitePool) {
    let tables = tree_tables().replace(
        "label TEXT NOT NULL,",
        "label TEXT NOT NULL UNIQUE COLLATE NOCASE,",
    ) + "CREATE UNIQUE INDEX items_name ON items (name) WHERE retired_at IS NULL;
         CREATE TABLE tags (id INTEGER PRIMARY KEY, \
           label TEXT REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED);
         CREATE TABLE counts (id INTEGER PRIMARY KEY, \
           label INTEGER REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED);
         CREATE TABLE marks (label TEXT PRIMARY KEY \
           REFERENCES shelves (label) DEFERRABLE INITIALLY DEFERRED) WITHOUT ROWID;
         CREATE TRIGGER shelf_doomed BEFORE UPDATE ON shelves WHEN NEW.label LIKE 'doom%'
         BEGIN SELECT RAISE(ROLLBACK, 'a doomed shelf'); END;
         CREATE TRIGGER shelf_json BEFORE INSERT ON shelves WHEN NEW.label LIKE 'j%'
         BEGIN SELECT json_extract(NEW.label, '$.x'); END;
         CREATE TRIGGER item_gone BEFORE DELETE ON items WHEN OLD.name LIKE 'gone%'
         BEGIN SELECT RAISE(ROLLBACK, 'an item doomed to stay'); END;
         CREATE TRIGGER item_kept BEFORE DELETE ON items WHEN OLD.name LIKE 'keep%'
         BEGIN SELECT RAISE(ABORT, 'an item kept'); END;";
    let w = world_over(pool, &tables, Settings::default()).await;
    let mut walk = crate::fixtures::Walk(0x5eed_0fe4);
    let aisle = Uuid::from_u128(77);
    let labels = [
        "tagged", "TAGGED", "Tagged", "7", "07", "7.0", "doom", "jx", "free",
    ];
    let names = ["fine", "fine", "keep", "gone", "dup"];
    let mut sequence = BASE;
    for step in 0..400 {
        let mut tables = Vec::new();
        for _ in 0..1 + walk.below(4) {
            let mut part = match walk.below(4) {
                0 => {
                    let rows = (0..walk.below(4))
                        .map(|_| {
                            let id = Uuid::from_u128(1 + walk.below(6) as u128);
                            let parent = Uuid::from_u128(1 + walk.below(6) as u128);
                            let name = format!("{}{}", names[walk.below(5)], walk.below(3));
                            node(id, parent, &name)
                        })
                        .collect();
                    upserts("items", rows)
                }
                1 => {
                    let rows = (0..walk.below(4))
                        .map(|_| {
                            let row = Shelf {
                                aisle,
                                slot: i64::try_from(walk.below(5)).unwrap(),
                                label: labels[walk.below(labels.len())].to_owned(),
                                revision: 1,
                            };
                            let slot = row.slot.to_string();
                            (key(&[&aisle.to_string(), &slot]), json(&row))
                        })
                        .collect();
                    upserts("shelves", rows)
                }
                2 => upserts("ghosts", vec![(key(&["?"]), vec![7])]),
                _ => {
                    let id = Uuid::from_u128(1 + walk.below(6) as u128);
                    deletes("items", vec![key(&[&id.to_string()])])
                }
            };
            if walk.below(3) == 0 {
                let slot = walk.below(5).to_string();
                part.deletes.push(key(&[&aisle.to_string(), &slot]));
                part.table = "shelves".to_owned();
                part.upserts.clear();
                part.keys.clear();
            }
            tables.push(part);
        }
        sequence += 2;
        let snapshot = format!("s{step}");
        let mut bytes = numbered(sequence - 1, 0, &snapshot, tables);
        if walk.below(10) == 0 {
            let at = walk.below(bytes.len());
            bytes[at] ^= 1 << walk.below(8);
        }
        let ended = ending(sequence, sequence - 1, &snapshot, &["items", "shelves"]);
        let messages = if walk.below(4) == 0 {
            vec![bytes, ended]
        } else {
            vec![bytes]
        };
        for bytes in messages {
            match w.replica.receive(&bytes).await {
                Ok(_) | Err(Error::Protocol { .. }) => {}
                Err(e) => panic!("step {step}: {e}"),
            }
        }
        // The host's own rows, pointing at what the server sent.
        let label = labels[walk.below(labels.len())];
        let host = match walk.below(6) {
            0 => format!("INSERT INTO tags (label) VALUES ('{label}')"),
            5 => format!("INSERT INTO marks (label) VALUES ('{label}')"),
            1 => format!("INSERT INTO counts (label) VALUES ({})", walk.below(10)),
            2 => format!(
                "INSERT INTO receipts (item_id) VALUES (x'{}')",
                Uuid::from_u128(1 + walk.below(6) as u128).simple()
            ),
            3 => "DELETE FROM tags WHERE id = (SELECT min(id) FROM tags); \
                  DELETE FROM counts WHERE id = (SELECT min(id) FROM counts)"
                .to_owned(),
            _ => "DELETE FROM receipts WHERE id = (SELECT min(id) FROM receipts)".to_owned(),
        };
        let _ = w.exec(&host).await;
    }
}

/// Within a table's part, its deletes come first: a unique value one row
/// gives up is another's in the same message, and so is one a row taken
/// later in the part gives up. Two rows that swap one cannot be taken one
/// at a time: both are rejected, and keep what they had.
#[sqlx::test(migrations = false)]
async fn a_unique_value_moves_between_rows_of_one_message(pool: SqlitePool) {
    let tables = TABLES.replace("label TEXT NOT NULL,", "label TEXT NOT NULL UNIQUE,");
    let w = world_over(pool, &tables, Settings::default()).await;
    let aisle = Uuid::now_v7();
    let shelf = |slot: i64, label: &str| {
        let row = Shelf {
            aisle,
            slot,
            label: label.to_owned(),
            revision: 1,
        };
        (key(&[&aisle.to_string(), &slot.to_string()]), json(&row))
    };
    let labels = || w.texts("SELECT label FROM shelves ORDER BY slot");
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "shelves",
            vec![shelf(1, "x"), shelf(2, "y"), shelf(3, "p"), shelf(4, "q")],
        )],
    ))
    .await;
    let mut part = upserts("shelves", vec![shelf(5, "x"), shelf(2, "z"), shelf(6, "y")]);
    part.deletes = vec![key(&[&aisle.to_string(), "1"])];
    w.receive(&down(2, "", vec![part])).await;
    assert_eq!(labels().await, ["z", "p", "q", "x", "y"]);
    assert!(w.rejected().await.is_empty());
    w.receive(&down(
        3,
        "",
        vec![upserts("shelves", vec![shelf(3, "q"), shelf(4, "p")])],
    ))
    .await;
    assert_eq!(labels().await, ["z", "p", "q", "x", "y"]);
    assert_eq!(
        w.rejected().await,
        [format!("shelves {aisle}|3"), format!("shelves {aisle}|4")]
    );
}

/// A row refused is tried again once the whole message is in, not only its
/// part: the value it takes may be given up by a delete of a later part —
/// the server lists deletes after every table's rows — or by a row of the
/// same table in a part after it.
#[sqlx::test(migrations = false)]
async fn a_unique_value_given_up_later_in_the_message_is_taken(pool: SqlitePool) {
    let tables = TABLES.replace("label TEXT NOT NULL,", "label TEXT NOT NULL UNIQUE,");
    let w = world_over(pool, &tables, Settings::default()).await;
    let aisle = Uuid::now_v7();
    let shelf = |slot: i64, label: &str| {
        let row = Shelf {
            aisle,
            slot,
            label: label.to_owned(),
            revision: 1,
        };
        (key(&[&aisle.to_string(), &slot.to_string()]), json(&row))
    };
    let labels = || w.texts("SELECT label FROM shelves ORDER BY slot");
    w.receive(&down(
        1,
        "",
        vec![upserts("shelves", vec![shelf(1, "x"), shelf(2, "y")])],
    ))
    .await;
    w.receive(&down(
        2,
        "",
        vec![
            upserts("shelves", vec![shelf(3, "x")]),
            upserts("items", vec![item(Uuid::now_v7(), "between")]),
            upserts("shelves", vec![shelf(4, "y"), shelf(2, "z")]),
            deletes("shelves", vec![key(&[&aisle.to_string(), "1"])]),
        ],
    ))
    .await;
    assert_eq!(labels().await, ["z", "x", "y"]);
    assert!(w.rejected().await.is_empty(), "{:?}", w.rejected().await);
}

/// Items whose names are unique among the live ones: a retired item keeps
/// its name only for what still points at it.
fn uniquely_named_items() -> String {
    format!("{TABLES}CREATE UNIQUE INDEX items_name ON items (name) WHERE retired_at IS NULL;")
}

/// A retired row sent again with a unique value a live row holds is refused
/// as any row is, keeping what it held — not a message applied again.
#[sqlx::test(migrations = false)]
async fn a_retired_row_sent_again_with_a_live_rows_value_is_refused(pool: SqlitePool) {
    let w = world_over(pool, &uniquely_named_items(), Settings::default()).await;
    let [first, second] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(first, "sku")])],
    ))
    .await;
    w.exec(&format!(
        "INSERT INTO receipts (item_id) VALUES (x'{}')",
        first.simple()
    ))
    .await
    .unwrap();
    let mut part = upserts("items", vec![item(second, "sku")]);
    part.deletes = vec![key(&[&first.to_string()])];
    w.receive(&down(2, "", vec![part])).await;
    let again = w.replica.again.load(std::sync::atomic::Ordering::Relaxed);
    w.receive(&down(
        3,
        "",
        vec![upserts("items", vec![item(first, "sku")])],
    ))
    .await;
    assert_eq!(
        w.replica.again.load(std::sync::atomic::Ordering::Relaxed),
        again,
        "applied again"
    );
    assert_eq!(w.rejected().await, [format!("items {first}")]);
    let retired = "SELECT count(*) FROM items WHERE retired_at IS NOT NULL";
    assert_eq!(w.count(retired).await, 1);
}

/// A key a later part of a message upserts again is that part's row: one
/// an earlier part sent of it, refused, is not tried again once the rest of
/// the message is in — it would take the older row over the newer.
#[sqlx::test(migrations = false)]
async fn a_refused_row_a_later_part_sends_again_is_not_tried_again(pool: SqlitePool) {
    let w = world_over(pool, &uniquely_named_items(), Settings::default()).await;
    let [held, sent] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(held, "a")])]))
        .await;
    w.receive(&down(
        2,
        "",
        vec![
            upserts("items", vec![item(sent, "a")]),
            upserts("prices", Vec::new()),
            upserts("items", vec![item(sent, "b")]),
            deletes("items", vec![key(&[&held.to_string()])]),
        ],
    ))
    .await;
    assert_eq!(w.items().await, ["b"]);
    assert!(w.rejected().await.is_empty(), "{:?}", w.rejected().await);
}

/// A row retired for what pointed at it is let go of once nothing does —
/// in the next message the replica applies, whatever it carries — and
/// while it stays, its unique values are no live row's: the server's next
/// row with them is taken.
#[sqlx::test(migrations = false)]
async fn a_retired_row_goes_once_nothing_points_at_it(pool: SqlitePool) {
    let w = world_over(pool, &uniquely_named_items(), Settings::default()).await;
    let [first, second] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(first, "sku")])],
    ))
    .await;
    w.exec(&format!(
        "INSERT INTO receipts (item_id) VALUES (x'{}')",
        first.simple()
    ))
    .await
    .unwrap();
    let mut part = upserts("items", vec![item(second, "sku")]);
    part.deletes = vec![key(&[&first.to_string()])];
    w.receive(&down(2, "", vec![part])).await;
    assert_eq!(w.items().await, ["sku"]);
    assert!(w.rejected().await.is_empty());
    let retired = "SELECT count(*) FROM items WHERE retired_at IS NOT NULL";
    assert_eq!(w.count(retired).await, 1, "kept for its receipt");

    w.exec("DELETE FROM receipts").await.unwrap();
    w.receive(&down(3, "", vec![upserts("prices", Vec::new())]))
        .await;
    assert_eq!(w.count(retired).await, 0, "nothing points at it any more");
    assert_eq!(w.items().await, ["sku"]);
    assert!(w.rejected().await.is_empty());
}

/// A retired row listed to be collected, row by row, and sent again by a
/// message applied meanwhile is live: the collection of that one row
/// leaves it.
#[sqlx::test(migrations = false)]
async fn a_row_sent_again_while_listed_for_collection_stays(pool: SqlitePool) {
    let w = world_over(pool, &uniquely_named_items(), Settings::default()).await;
    let [id] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(id, "sku")])]))
        .await;
    let x = id.simple();
    w.exec(&format!("INSERT INTO receipts (item_id) VALUES (x'{x}')"))
        .await
        .unwrap();
    w.receive(&down(
        2,
        "",
        vec![deletes("items", vec![key(&[&id.to_string()])])],
    ))
    .await;
    w.exec("DELETE FROM receipts").await.unwrap();
    let codecs = codecs();
    let items = codec_of(&codecs, "items").unwrap();
    let mut conn = w.pool.acquire().await.unwrap();
    let listed = collectable(&mut conn, items).await.unwrap();
    assert_eq!(listed.len(), 1);
    w.receive(&down(3, "", vec![upserts("items", vec![item(id, "sku")])]))
        .await;
    let gone = collected(&mut conn, &[items], Some(&listed[0]))
        .await
        .unwrap();
    assert_eq!(gone, 0);
    assert_eq!(w.items().await, ["sku"]);
}

/// A retired row a live row of the server's still points at stays — even
/// through a key checked at commit — and costs the messages after it
/// nothing: none is applied again for it.
#[sqlx::test(migrations = false)]
async fn a_retired_row_a_live_one_points_at_stays_and_costs_nothing(pool: SqlitePool) {
    let tables = TABLES.replace(
        "CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL,",
        "CREATE TABLE prices (id BLOB PRIMARY KEY NOT NULL \
         REFERENCES items (id) DEFERRABLE INITIALLY DEFERRED,",
    );
    let w = world_over(pool, &tables, Settings::default()).await;
    let [id] = ids();
    let price = Price {
        id,
        cents: 1,
        updated_at: at(1),
    };
    w.receive(&down(
        1,
        "",
        vec![
            upserts("items", vec![item(id, "a")]),
            upserts("prices", vec![(key(&[&id.to_string()]), json(&price))]),
        ],
    ))
    .await;
    let x = id.simple();
    w.exec(&format!(
        "INSERT INTO receipts (item_id) VALUES (x'{x}'); INSERT INTO quotes (price_id) VALUES (x'{x}')"
    ))
    .await
    .unwrap();
    w.receive(&down(
        2,
        "",
        vec![
            deletes("prices", vec![key(&[&id.to_string()])]),
            deletes("items", vec![key(&[&id.to_string()])]),
        ],
    ))
    .await;
    assert_eq!(w.rejected().await, [format!("prices {id}")]);
    w.exec("DELETE FROM receipts").await.unwrap();
    let again = w.replica.again.load(std::sync::atomic::Ordering::Relaxed);
    for n in 3..6 {
        w.receive(&down(n, "", vec![upserts("shelves", Vec::new())]))
            .await;
    }
    assert_eq!(
        w.replica.again.load(std::sync::atomic::Ordering::Relaxed),
        again,
        "applied again"
    );
    let retired = "SELECT count(*) FROM items WHERE retired_at IS NOT NULL";
    assert_eq!(w.count(retired).await, 1, "its price points at it");
    assert_eq!(w.rejected().await, [format!("prices {id}")]);
}

/// A unique index over a table with a retired column must leave the
/// retired rows out: one that does not would keep a retired row's value
/// from every row the server sends after it.
#[sqlx::test(migrations = false)]
async fn a_unique_index_over_retired_rows_is_refused(pool: SqlitePool) {
    let pool = settled(pool).await;
    let column = "DROP TABLE items; \
                  CREATE TABLE items (id BLOB PRIMARY KEY NOT NULL, partition_id BLOB NOT NULL, \
                    name TEXT NOT NULL UNIQUE, retired_at TEXT)";
    for (unique, refused) in [
        (column, true),
        ("CREATE UNIQUE INDEX items_name ON items (name)", true),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE name <> ''",
            true,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE retired_at IS NULL",
            false,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE \"retired_at\" IS NULL",
            false,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name)\n  WHERE Retired_At\tIS NULL",
            false,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE (retired_at IS NULL)",
            false,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE name <> '' AND retired_at IS NULL",
            false,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE retired_at IS NULL OR name = ''",
            true,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE retired_at IS NULL AND (name = '' OR 1)",
            false,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE retired_at IS NULL AND name <> '' OR name = 'x'",
            true,
        ),
        (
            "CREATE UNIQUE INDEX items_name ON items (name) WHERE (retired_at IS NULL AND name <> '' OR name = 'x')",
            true,
        ),
        (
            "CREATE UNIQUE INDEX shelves_label ON shelves (label)",
            false,
        ),
    ] {
        sqlx::raw_sql(&format!("{TABLES}{unique};"))
            .execute(&pool)
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let installed = install(&mut conn, &codecs()).await;
        match installed {
            Err(Error::Misuse(why)) if refused => {
                assert!(
                    why.contains("`items`") && why.contains("retired_at IS NULL"),
                    "{why}"
                );
            }
            Ok(()) if !refused => {}
            other => panic!("{unique}: {other:?}"),
        }
        drop(conn);
        let mut tables: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        tables.sort();
        for table in tables {
            sqlx::raw_sql(&format!("DROP TABLE \"{table}\""))
                .execute(&pool)
                .await
                .unwrap();
        }
    }
}

/// A row the replica's own rows point at through a key that would cascade
/// or set them null is kept, retired, like one a key would refuse to let
/// go: letting it go would change rows of the replica's that the server
/// never sent.
#[sqlx::test(migrations = false)]
async fn a_row_let_go_never_changes_the_replicas_own_rows_through_their_keys(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec(
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, item_id BLOB REFERENCES items (id) ON DELETE CASCADE);
         CREATE TABLE marks (id INTEGER PRIMARY KEY, item_id BLOB REFERENCES items (id) ON DELETE SET NULL);
         CREATE TABLE stamps (id INTEGER PRIMARY KEY,
             item_id BLOB DEFAULT x'00' REFERENCES items (id) ON DELETE SET DEFAULT);",
    )
    .await
    .unwrap();
    let [tagged, marked, stamped, free] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "items",
            vec![
                item(tagged, "tagged"),
                item(marked, "marked"),
                item(stamped, "stamped"),
                item(free, "free"),
            ],
        )],
    ))
    .await;
    for (table, id) in [("tags", tagged), ("marks", marked), ("stamps", stamped)] {
        sqlx::query(&format!("INSERT INTO {table} (item_id) VALUES ($1)"))
            .bind(id)
            .execute(&w.pool)
            .await
            .unwrap();
    }
    let gone = [tagged, marked, stamped, free].map(|id| key(&[&id.to_string()]));
    w.receive(&down(2, "", vec![deletes("items", gone.to_vec())]))
        .await;
    assert_eq!(
        w.texts("SELECT name FROM items WHERE retired_at IS NOT NULL ORDER BY name")
            .await,
        ["marked", "stamped", "tagged"]
    );
    assert_eq!(
        w.count("SELECT count(*) FROM items").await,
        3,
        "free is gone"
    );
    let pointing = w
        .count(
            "SELECT (SELECT count(*) FROM tags WHERE item_id IS NOT NULL) \
                  + (SELECT count(*) FROM marks WHERE item_id IS NOT NULL) \
                  + (SELECT count(*) FROM stamps WHERE item_id <> x'00')",
        )
        .await;
    assert_eq!(pointing, 3, "the replica's own rows as they were");
    assert!(w.rejected().await.is_empty());
}

/// A row an `INSERT OR REPLACE` deletes to make room — another row with the
/// same value of a unique column — goes up as gone: the replica's
/// connections fire triggers on what a conflict replaces.
#[sqlx::test(migrations = false)]
async fn a_row_a_replace_deletes_goes_up_as_gone(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec("CREATE UNIQUE INDEX one_reading_a_value ON readings (value)")
        .await
        .unwrap();
    let [first, second] = ids();
    for (id, at) in [(first, 1), (second, 2)] {
        sqlx::query(
            "INSERT OR REPLACE INTO readings (replica_id, id, value, at) VALUES ($1, $2, 7, $3)",
        )
        .bind(w.me)
        .bind(id)
        .bind(at)
        .execute(&w.pool)
        .await
        .unwrap();
    }
    let up = w.up(0, false).await.expect("the writes");
    let readings = up.tables.iter().filter(|t| t.table == "readings");
    let deleted: Vec<String> = readings
        .clone()
        .flat_map(|t| t.deletes.iter().map(|k| k.parts.join("|")))
        .collect();
    let written: Vec<String> = readings
        .flat_map(|t| t.keys.iter().map(|k| k.parts.join("|")))
        .collect();
    assert_eq!(deleted, [format!("{}|{first}", w.me)]);
    assert_eq!(written, [format!("{}|{second}", w.me)]);
}

/// Rejections from before a snapshot began are forgotten when it ends: it
/// sent again everything the replica should hold.
#[sqlx::test(migrations = false)]
async fn a_snapshot_forgets_the_rejections_from_before_it(pool: SqlitePool) {
    let w = world(pool).await;
    let [gone, still] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "items",
            vec![
                (key(&[&gone.to_string()]), vec![0xff]),
                (key(&[&still.to_string()]), vec![0xff]),
            ],
        )],
    ))
    .await;
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(
        2,
        &s,
        vec![upserts(
            "items",
            vec![(key(&[&still.to_string()]), vec![0xff])],
        )],
    ))
    .await;
    w.receive(&end(3, &s, &["items"])).await;
    assert_eq!(w.rejected().await, [format!("items {still}")]);
    // Let go of by the server, it is no longer one to report.
    w.receive(&down(
        4,
        "",
        vec![deletes("items", vec![key(&[&still.to_string()])])],
    ))
    .await;
    assert!(w.rejected().await.is_empty());
}

/// A snapshot names every row it carried, the ones the replica refused as
/// well: one it held keeps its old copy through the sweep, and its
/// rejection stands, reported with the message that refused it.
#[sqlx::test(migrations = false)]
async fn a_snapshot_keeps_a_row_it_carried_and_the_replica_refused(pool: SqlitePool) {
    let w = world(pool).await;
    let [a] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "old")])]))
        .await;
    let s = Uuid::now_v7().to_string();
    let broken = (key(&[&a.to_string()]), vec![0xff, 0xff]);
    w.receive(&begin(2, &s, vec![upserts("items", vec![broken])]))
        .await;
    w.receive(&end(3, &s, &["items"])).await;
    assert_eq!(w.items().await, ["old"], "not swept");
    assert_eq!(
        w.rejected().await,
        [format!("items {a}")],
        "the rejection stands"
    );
    let up = w.up(0, false).await.expect("the refusal");
    assert_eq!(up.rejected.len(), 1);
    assert_eq!(
        (up.rejected[0].epoch.as_str(), up.rejected[0].sequence),
        (EPOCH, BASE + 2),
        "named by the message that refused it"
    );
}

// ---------------------------------------------------------------------------
// Tables written on both sides, and records.

/// A row of a two-way table begins on the server; the replica edits only
/// its own columns, and only those edits go up — the engine's own writes
/// note nothing.
#[sqlx::test(migrations = false)]
async fn a_two_way_row_keeps_the_replicas_columns_and_sends_only_its_edits(pool: SqlitePool) {
    let w = world(pool).await;
    let [id, other] = ids();
    let task = |title: &str, seconds: i64| {
        let row = Task {
            id,
            title: title.into(),
            done: false,
            updated_at: at(seconds),
        };
        upserts("tasks", vec![(key(&[&id.to_string()]), json(&row))])
    };
    w.receive(&down(1, "", vec![task("write", 0)])).await;
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes").await,
        0,
        "no echo"
    );
    w.up(0, false).await;

    sqlx::query("UPDATE tasks SET done = 1 WHERE id = $1")
        .bind(id)
        .execute(&w.pool)
        .await
        .unwrap();
    w.receive(&down(2, "", vec![task("rewrite", 10)])).await;
    assert_eq!(
        w.texts("SELECT title || ' ' || done FROM tasks").await,
        ["rewrite 1"]
    );

    let insert = sqlx::query(
        "INSERT INTO tasks (id, title, done, updated_at) VALUES ($1, 'mine', 0, '2026-01-01')",
    )
    .bind(other)
    .execute(&w.pool)
    .await;
    assert!(insert.is_err(), "a row of it begins on the server");

    let up = w.up(0, false).await.expect("the edit");
    assert_eq!(up.tables.len(), 1);
    let sent: serde_json::Value = serde_json::from_slice(&up.tables[0].upserts[0]).unwrap();
    assert_eq!(
        (&sent["title"], &sent["done"]),
        (&serde_json::json!("rewrite"), &serde_json::json!(true))
    );
    assert_eq!(up.tables[0].keys, [key(&[&id.to_string()])]);

    // The server's columns are its own, and so is letting a row go: the
    // replica's database refuses either.
    for refused in ["UPDATE tasks SET title = 'mine'", "DELETE FROM tasks"] {
        assert!(w.exec(refused).await.is_err(), "{refused}");
    }

    // Let go of while its edit is on its way: kept retired until the edit
    // is filed, then let go of.
    w.receive(&down(
        3,
        "",
        vec![deletes("tasks", vec![key(&[&id.to_string()])])],
    ))
    .await;
    assert_eq!(
        w.count("SELECT count(*) FROM tasks WHERE retired_at IS NOT NULL")
            .await,
        1,
        "held retired for its edit"
    );
    assert!(
        w.rejected().await.is_empty(),
        "let go of, as far as the server is told"
    );
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    assert_eq!(
        w.count("SELECT count(*) FROM tasks").await,
        0,
        "filed: let go of"
    );
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes").await,
        0,
        "letting go of the server's row notes nothing"
    );
}

/// A row held retired for its edit, that the database refuses to let go
/// once they are filed, is rejected as refused by the message that let go
/// of it — the one the server reads the rejection against — not by the last
/// one applied since.
#[sqlx::test(migrations = false)]
async fn a_row_let_go_once_filed_is_refused_by_the_message_that_let_it_go(pool: SqlitePool) {
    let w = world(pool).await;
    let id = Uuid::now_v7();
    let row = Task {
        id,
        title: "kept".into(),
        done: false,
        updated_at: at(0),
    };
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "tasks",
            vec![(key(&[&id.to_string()]), json(&row))],
        )],
    ))
    .await;
    w.exec(
        "CREATE TRIGGER kept_task BEFORE DELETE ON tasks WHEN OLD.title = 'kept' \
         BEGIN SELECT RAISE(ABORT, 'a task kept'); END;
         UPDATE tasks SET done = 1",
    )
    .await
    .unwrap();
    let up = w.up(0, false).await.expect("the edit");
    w.receive(&down(
        2,
        "",
        vec![deletes("tasks", vec![key(&[&id.to_string()])])],
    ))
    .await;
    w.receive(&down(
        3,
        "",
        vec![upserts("items", vec![item(Uuid::now_v7(), "later")])],
    ))
    .await;
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    let refused: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT row_key, epoch, sequence FROM sync_rejections")
            .fetch_all(&w.pool)
            .await
            .unwrap();
    let delete = i64::try_from(BASE + 2).unwrap();
    assert_eq!(refused, [(id.to_string(), EPOCH.to_owned(), delete)]);
}

/// A table of the server's that a replica writes too, keyed by the replica
/// each row is of.
#[derive(
    sqlx::FromRow, Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, crate::Row,
)]
#[row(
    table = "carts",
    schema = "fixture",
    mirror = "both",
    sync = "broadcast",
    key = "replica_id, id",
    origin = "replica_id"
)]
struct Cart {
    replica_id: Uuid,
    id: Uuid,
    #[row(replica_owned)]
    note: String,
    at: i64,
}

/// Which replica this is, once the host learns it.
#[derive(Clone, Default)]
struct Later(std::sync::Arc<std::sync::OnceLock<Uuid>>);

impl crate::run::replica::Identity for Later {
    async fn id(&self, _conn: &mut Conn) -> Result<Option<Uuid>, Error> {
        Ok(self.0.get().copied())
    }
}

/// A replica that does not know which it is yet is set up by its host: its
/// database takes any write — a placeholder of the server's rows, renamed;
/// history, renamed and edited — and notes only the replica's own rows, by
/// the keys they have by then. Once it runs knowing which it is, the
/// provisioning sets the server's rows straight and every refusal holds.
#[sqlx::test(migrations = false)]
async fn a_replica_sets_itself_up_until_it_knows_which_it_is(pool: SqlitePool) {
    let pool = settled(pool).await;
    sqlx::raw_sql(&format!(
        "{TABLES}CREATE TABLE carts (replica_id BLOB NOT NULL, id BLOB NOT NULL, \
           note TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (replica_id, id));"
    ))
    .execute(&pool)
    .await
    .unwrap();
    install(&mut pool.acquire().await.unwrap(), &with_carts())
        .await
        .unwrap();
    let identity = Later::default();
    let replica = Replica::new(
        pool.clone(),
        with_carts(),
        identity.clone(),
        Uplinked::default(),
        Settings::default(),
    )
    .await
    .unwrap();
    let [placeholder, named] = ids();
    let [event, renamed] = ids();
    let write = |sql: String| sqlx::raw_sql(Box::leak(sql.into_boxed_str())).execute(&pool);
    for setting_up in [
        format!(
            "INSERT INTO items (id, partition_id, name) VALUES (x'{0}', x'{0}', 'mine')",
            placeholder.simple()
        ),
        format!(
            "UPDATE items SET id = x'{}' WHERE id = x'{}'",
            named.simple(),
            placeholder.simple()
        ),
        format!(
            "INSERT INTO carts (replica_id, id, note, at) VALUES (x'{0}', x'{0}', '', 1)",
            placeholder.simple()
        ),
        "UPDATE carts SET note = 'mine'".to_owned(),
        format!(
            "INSERT INTO events (id, what) VALUES (x'{}', 'switched on')",
            event.simple()
        ),
        format!(
            "UPDATE events SET id = x'{}', what = 'switched on, before it was set up'",
            renamed.simple()
        ),
    ] {
        write(setting_up.clone()).await.expect(&setting_up);
    }
    let noted: Vec<String> = sqlx::query_scalar("SELECT row_key FROM sync_notes")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(
        noted,
        [renamed.to_string()],
        "the replica's own, as renamed"
    );

    identity.0.set(named).unwrap();
    replica
        .receive(&ending(BASE, 0, "provisioned", &["items", "carts"]))
        .await
        .unwrap();
    for table in ["items", "carts"] {
        let left: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(left, 0, "what the server does not send of `{table}` goes");
    }
    write(format!(
        "INSERT INTO items (id, partition_id, name) VALUES (x'{0}', x'{0}', 'mine')",
        named.simple()
    ))
    .await
    .expect_err("the server's, once it knows which it is");
    write("UPDATE events SET what = 'edited'".to_owned())
        .await
        .expect_err("history, once it knows which it is");
}

/// A replica that knows which it is from the start is never set up: its
/// triggers refuse from the moment it is built, before it sends or applies
/// anything.
#[sqlx::test(migrations = false)]
async fn a_replica_that_knows_which_it_is_refuses_from_the_start(pool: SqlitePool) {
    let pool = settled(pool).await;
    sqlx::raw_sql(TABLES).execute(&pool).await.unwrap();
    install(&mut pool.acquire().await.unwrap(), &codecs())
        .await
        .unwrap();
    let me = Uuid::now_v7();
    Replica::new(
        pool.clone(),
        codecs(),
        me,
        Uplinked::default(),
        Settings::default(),
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO items (id, partition_id, name) VALUES ($1, $1, 'mine')")
        .bind(me)
        .execute(&pool)
        .await
        .expect_err("the server's");
}

/// A replica deletes, of a table written on both sides and keyed by its
/// replica, only its own rows: the server lets go of no other replica's
/// row for it, so the replica would hold less than the server records.
#[sqlx::test(migrations = false)]
async fn a_replica_deletes_only_its_own_rows_of_a_two_way_table(pool: SqlitePool) {
    let pool = settled(pool).await;
    sqlx::raw_sql(&format!(
        "{TABLES}CREATE TABLE carts (replica_id BLOB NOT NULL, id BLOB NOT NULL, \
           note TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (replica_id, id));"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let codecs = || {
        let mut codecs = codecs();
        codecs.push(Codec::json::<Cart>(None));
        codecs
    };
    install(&mut pool.acquire().await.unwrap(), &codecs())
        .await
        .unwrap();
    let (me, other) = (Uuid::now_v7(), Uuid::now_v7());
    let replica = Replica::new(
        pool.clone(),
        codecs(),
        me,
        Uplinked::default(),
        Settings::default(),
    )
    .await
    .unwrap();
    let cart = |replica_id: Uuid| {
        let row = Cart {
            replica_id,
            id: Uuid::now_v7(),
            note: String::new(),
            at: 1,
        };
        let key = key(&[&replica_id.to_string(), &row.id.to_string()]);
        (row.id, (key, json(&row)))
    };
    let (mine, my_cart) = cart(me);
    let (theirs, their_cart) = cart(other);
    replica
        .receive(&ending(BASE, 0, "provisioned", &[]))
        .await
        .unwrap();
    replica
        .receive(&down(
            1,
            "",
            vec![upserts("carts", vec![my_cart, their_cart])],
        ))
        .await
        .unwrap();
    let delete = |id: Uuid| {
        sqlx::query("DELETE FROM carts WHERE id = $1")
            .bind(id)
            .execute(&pool)
    };
    let refused = delete(theirs).await.expect_err("another replica's row");
    assert!(refused.to_string().contains("keyed by"), "{refused}");
    delete(mine).await.expect("its own row");
    let noted: Vec<String> = sqlx::query_scalar("SELECT row_key FROM sync_notes")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(noted, [format!("{me}|{mine}")]);
}

/// The suite's tables, and carts.
fn with_carts() -> Vec<Codec<()>> {
    let mut codecs = codecs();
    codecs.push(Codec::json::<Cart>(None));
    codecs
}

const CARTS: &str = "CREATE TABLE carts (replica_id BLOB NOT NULL, id BLOB NOT NULL, \
    note TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (replica_id, id));";

/// A cart of `replica_id`, as the server sends it at version `at`.
fn cart_of(replica_id: Uuid, id: Uuid, at: i64) -> (WireKey, Vec<u8>) {
    let row = Cart {
        replica_id,
        id,
        note: String::new(),
        at,
    };
    (key(&[&replica_id.to_string(), &id.to_string()]), json(&row))
}

/// A row of its own the replica deleted, its delete not filed yet, that a
/// snapshot by adoption keeps is held back, as the row sent whole would be:
/// no fault, no alarm — not rejected as one it does not hold.
#[sqlx::test(migrations = false)]
async fn a_kept_row_the_replica_deleted_is_held_back(pool: SqlitePool) {
    let w = world_of(
        pool,
        &format!("{TABLES}{CARTS}"),
        Settings::default(),
        with_carts(),
    )
    .await;
    let id = Uuid::now_v7();
    w.receive(&down(
        1,
        "",
        vec![upserts("carts", vec![cart_of(w.me, id, 1)])],
    ))
    .await;
    assert!(w.up(0, false).await.is_some(), "what was applied");
    w.exec(&format!("DELETE FROM carts WHERE id = x'{}'", id.simple()))
        .await
        .unwrap();
    let kept = Table {
        table: "carts".to_owned(),
        kept: vec![envelope::Kept {
            key: Some(key(&[&w.me.to_string(), &id.to_string()])),
            identity: Vec::new(),
        }],
        ..Table::default()
    };
    w.receive(&begin(2, "adopted", vec![kept])).await;
    w.receive(&end(3, "adopted", &["carts"])).await;
    let up = w.up(0, false).await.expect("the delete");
    assert!(
        matches!(up.rejected.as_slice(), [r] if r.held_back),
        "{:?}",
        up.rejected
    );
}

/// A row the replica deleted of its own, in a two-way table, is not taken
/// again from a message the server sent before it filed the delete — the
/// server lets go of it once it files it, so the replica would hold a row
/// nobody holds for it — and the replica says it held it back, so the
/// server does not count it held. Once the delete is filed, the row is the
/// server's to send again.
#[sqlx::test(migrations = false)]
async fn a_row_the_replica_deleted_is_not_taken_again_until_the_delete_is_filed(pool: SqlitePool) {
    let w = world_of(
        pool,
        &format!("{TABLES}{CARTS}"),
        Settings::default(),
        with_carts(),
    )
    .await;
    let id = Uuid::now_v7();
    w.receive(&down(
        1,
        "",
        vec![upserts("carts", vec![cart_of(w.me, id, 1)])],
    ))
    .await;
    assert!(w.up(0, false).await.is_some(), "what was applied");
    w.exec(&format!("DELETE FROM carts WHERE id = x'{}'", id.simple()))
        .await
        .unwrap();
    let late = w
        .receive(&down(
            2,
            "",
            vec![upserts("carts", vec![cart_of(w.me, id, 2)])],
        ))
        .await;
    assert!(
        matches!(&late, Received::Applied(a) if a.iter().all(|a| a.keys.is_empty())),
        "{late:?}"
    );
    assert_eq!(w.count("SELECT count(*) FROM carts").await, 0);
    assert_eq!(w.rejected().await, [format!("carts {}|{id}", w.me)]);
    let up = w.up(0, false).await.expect("the delete");
    assert_eq!(up.tables[0].deletes.len(), 1);
    assert!(
        matches!(up.rejected.as_slice(), [r] if r.held_back),
        "{:?}",
        up.rejected
    );
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    w.receive(&down(
        3,
        "",
        vec![upserts("carts", vec![cart_of(w.me, id, 3)])],
    ))
    .await;
    assert_eq!(w.count("SELECT count(*) FROM carts").await, 1);
    assert!(w.rejected().await.is_empty());
}

/// A table with writes of the replica's the server has not filed is left
/// out of its digests: what it holds of it is about to change on the
/// server, which the comparison would take for a replica gone astray.
#[sqlx::test(migrations = false)]
async fn digests_leave_out_a_table_with_writes_not_filed(pool: SqlitePool) {
    let w = world(pool).await;
    let id = Uuid::now_v7();
    let row = Task {
        id,
        title: "t".into(),
        done: false,
        updated_at: at(0),
    };
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "tasks",
            vec![(key(&[&id.to_string()]), json(&row))],
        )],
    ))
    .await;
    w.exec("UPDATE tasks SET done = 1").await.unwrap();
    let digested =
        |up: &Up| -> Vec<String> { up.digests.iter().map(|d| d.table.clone()).collect() };
    let up = w.up(0, true).await.unwrap();
    assert_eq!(digested(&up), ["items", "shelves", "prices"]);
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    let up = w.up(0, true).await.unwrap();
    assert_eq!(digested(&up), ["items", "shelves", "prices", "tasks"]);
}

/// Digests read before the host wrote a table go without that table's:
/// the outbox that sends them, in the transaction it reads the notes in,
/// leaves out every table with a note by then — the write may go in the
/// same message, and the server would compare what it is about to change.
#[sqlx::test(migrations = false)]
async fn digests_leave_out_a_table_written_since_they_were_read(pool: SqlitePool) {
    let w = world_of(
        pool,
        &format!("{TABLES}{CARTS}"),
        Settings::default(),
        with_carts(),
    )
    .await;
    let id = Uuid::now_v7();
    w.receive(&down(
        1,
        "",
        vec![upserts("carts", vec![cart_of(w.me, id, 1)])],
    ))
    .await;
    assert!(w.up(0, false).await.is_some());
    let mut conn = w.pool.acquire().await.unwrap();
    let read = held(&mut conn, &with_carts()).await.unwrap();
    drop(conn);
    w.exec(&format!("DELETE FROM carts WHERE id = x'{}'", id.simple()))
        .await
        .unwrap();
    let mut tx = w.pool.begin().await.unwrap();
    let lanes = Settings::default().lanes;
    let up = outbox(
        &mut tx,
        &with_carts(),
        &lanes,
        0,
        &Outbox::default(),
        Some(read),
        &Turn::default(),
    )
    .await
    .unwrap()
    .unwrap()
    .up;
    assert_eq!(up.tables[0].deletes.len(), 1);
    assert!(!up.digests.is_empty());
    assert!(
        up.digests.iter().all(|d| d.table != "carts"),
        "{:?}",
        up.digests
    );
}

/// The host deletes its rows while the replica sends its digests: whenever
/// the delete lands — before they are read, while, or after — no message
/// carries a table's digest beside a write of it.
#[sqlx::test(migrations = false)]
async fn a_delete_racing_the_digests_never_goes_beside_its_tables(pool: SqlitePool) {
    let w = world_of(
        pool,
        &format!("{TABLES}{CARTS}"),
        Settings::default(),
        with_carts(),
    )
    .await;
    for n in 1..=100 {
        let id = Uuid::now_v7();
        w.receive(&down(
            n,
            "",
            vec![upserts("carts", vec![cart_of(w.me, id, 1)])],
        ))
        .await;
        while w.up(0, false).await.is_some() {}
        let delete = format!("DELETE FROM carts WHERE id = x'{}'", id.simple());
        // Later each round, across the whole of the send.
        let late = async {
            tokio::time::sleep(std::time::Duration::from_micros(20 * (n % 25))).await;
            w.exec(&delete).await
        };
        let (sent, deleted) = tokio::join!(w.replica.send_lane(0, true), late);
        sent.unwrap();
        deleted.unwrap();
        for (_, up) in w.uplink.taken() {
            for table in &up.tables {
                assert!(
                    up.digests.iter().all(|d| d.table != table.table),
                    "round {n}: `{}` digested beside a write of it",
                    table.table
                );
            }
        }
        while let Some(up) = w.up(0, false).await {
            w.receive(
                &Body::Filed(Filed {
                    uploads: up.uploads,
                })
                .encoded(),
            )
            .await;
        }
    }
}

/// A record is the replica's: the server sends none of it and lets go of
/// none of it. History is written once; state is edited, and a changed key
/// goes up as the old one gone.
#[sqlx::test(migrations = false)]
async fn a_record_is_the_replicas_and_history_is_written_once(pool: SqlitePool) {
    let w = world(pool).await;
    let [event, reading, moved] = ids();
    let me = w.me;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'opened')")
        .bind(event)
        .execute(&w.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, 1, 1)")
        .bind(me)
        .bind(reading)
        .execute(&w.pool)
        .await
        .unwrap();
    let edit = sqlx::query("UPDATE events SET what = 'closed' WHERE id = $1")
        .bind(event)
        .execute(&w.pool)
        .await;
    assert!(edit.is_err(), "history is written once");

    let theirs = Reading {
        replica_id: me,
        id: reading,
        value: 99,
        at: 99,
    };
    let reading_key = key(&[&me.to_string(), &reading.to_string()]);
    let s = Uuid::now_v7().to_string();
    w.receive(&begin(
        1,
        &s,
        vec![
            upserts("readings", vec![(reading_key.clone(), json(&theirs))]),
            deletes("events", vec![key(&[&event.to_string()])]),
        ],
    ))
    .await;
    w.receive(&end(2, &s, &["readings", "events"])).await;
    assert_eq!(w.count("SELECT count(*) FROM events").await, 1);
    assert_eq!(
        w.texts("SELECT CAST(value AS TEXT) FROM readings").await,
        ["1"]
    );
    assert_eq!(w.rejected().await, [format!("readings {me}|{reading}")]);

    sqlx::query("UPDATE readings SET id = $2, value = 2, at = 2 WHERE id = $1")
        .bind(reading)
        .bind(moved)
        .execute(&w.pool)
        .await
        .unwrap();
    let up = w.up(0, false).await.expect("the writes");
    let tables: Vec<(&str, usize, usize)> = up
        .tables
        .iter()
        .map(|t| (t.table.as_str(), t.upserts.len(), t.deletes.len()))
        .collect();
    assert_eq!(
        tables,
        [("readings", 1, 0), ("events", 1, 0), ("readings", 0, 1)],
        "upserts parents first, then deletes children first"
    );
    let gone = up.tables.iter().find(|t| !t.deletes.is_empty()).unwrap();
    assert_eq!(gone.deletes, [reading_key]);
}

/// A key stored in a form the engine does not read back is refused when it
/// is written, rather than going up as a row that seems gone.
#[sqlx::test(migrations = false)]
async fn a_key_stored_in_a_form_the_engine_cannot_read_is_refused(pool: SqlitePool) {
    let w = world(pool).await;
    let as_text = sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7().to_string())
        .execute(&w.pool)
        .await;
    assert!(as_text.is_err());
    let as_blob = sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await;
    assert!(as_blob.is_ok());
    let theirs = w.exec("UPDATE items SET name = 'mine'").await;
    assert!(theirs.is_ok(), "no row, nothing refused");
    let [a] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    assert!(
        w.exec("UPDATE items SET name = 'mine'").await.is_err(),
        "the server's rows are the server's"
    );
}

// ---------------------------------------------------------------------------
// What goes up.

#[sqlx::test(migrations = false)]
async fn what_the_replica_wrote_is_pending_until_the_server_filed_it(pool: SqlitePool) {
    let w = world(pool).await;
    for _ in 0..2 {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
            .bind(Uuid::now_v7())
            .execute(&w.pool)
            .await
            .unwrap();
    }
    let pending = |progress: Vec<UpProgress>| {
        progress
            .into_iter()
            .map(|t| {
                (
                    t.table,
                    t.unsent,
                    t.unfiled,
                    t.set_aside,
                    t.oldest_at.is_some(),
                )
            })
            .collect::<Vec<_>>()
    };
    let mut conn = w.pool.acquire().await.unwrap();
    assert_eq!(
        pending(progress(&mut conn).await.unwrap()),
        [("events".to_owned(), 2, 0, 0, true)]
    );
    let up = w.up(0, false).await.expect("the rows");
    assert_eq!(up.tables[0].upserts.len(), 2);
    assert_eq!(
        pending(progress(&mut conn).await.unwrap()),
        [("events".to_owned(), 0, 2, 0, true)]
    );
    assert!(
        w.up(0, false)
            .await
            .and_then(|up| up.tables.first().cloned())
            .is_none(),
        "not sent again while the server may still answer"
    );
    let filed = w
        .receive(
            &Body::Filed(Filed {
                uploads: up.uploads.clone(),
            })
            .encoded(),
        )
        .await;
    assert!(matches!(filed, Received::Filed));
    assert!(progress(&mut conn).await.unwrap().is_empty());
}

/// Which rows are still on their way up, and since when the oldest that
/// waits for a link: one set aside waits for a build, and is on its way
/// all the same, but its age is left out.
#[sqlx::test(migrations = false)]
async fn a_replica_says_which_rows_are_unfiled_and_since_when_the_oldest_waits(pool: SqlitePool) {
    let w = world(pool).await;
    let mut conn = w.pool.acquire().await.unwrap();
    assert_eq!(oldest_waiting(&mut conn).await.unwrap(), None);
    let [first, second, never] = ids();
    for id in [first, second] {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
            .bind(id)
            .execute(&w.pool)
            .await
            .unwrap();
    }
    let key = |id: Uuid| vec![crate::row::KeyPart::Uuid(id)];
    let asked = [key(first), key(second), key(never)];
    let on_its_way = unfiled::<Event>(&mut conn, &asked).await.unwrap();
    assert_eq!(on_its_way, HashSet::from([key(first), key(second)]));
    sqlx::query(
        "UPDATE sync_notes SET noted_at = CASE row_key WHEN $1 THEN 1000 ELSE 2000 END, \
                set_aside = CASE row_key WHEN $1 THEN 'too large' END",
    )
    .bind(first.to_string())
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        oldest_waiting(&mut conn).await.unwrap(),
        chrono::DateTime::from_timestamp_millis(2000),
        "the set-aside row, older, left out"
    );
    let tables = progress(&mut conn).await.unwrap();
    assert_eq!(
        tables[0].oldest_at,
        chrono::DateTime::from_timestamp_millis(1000),
        "where the table's progress counts it"
    );
    assert_eq!(
        unfiled::<Event>(&mut conn, &asked).await.unwrap().len(),
        2,
        "set aside is on its way all the same"
    );
    let up = w.up(0, false).await.expect("the row not set aside");
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    assert_eq!(
        unfiled::<Event>(&mut conn, &asked).await.unwrap(),
        HashSet::from([key(first)])
    );
    assert_eq!(oldest_waiting(&mut conn).await.unwrap(), None);
}

/// Whatever the order uploads are sent, lost, sent again and answered in —
/// late answers, answers that overtake the transport's own, and answers
/// meant for another replica included — and however often a row is written
/// meanwhile, a row's note is forgotten only once the server filed an upload
/// that carried the row as its last write left it; and once the answers
/// come, every note is.
#[sqlx::test(migrations = false)]
async fn no_answer_forgets_a_write_it_did_not_carry(pool: SqlitePool) {
    let pool = settled(pool).await;
    let settings = Outbox {
        limits: Limits {
            rows: 3,
            bytes: 1 << 20,
        },
        resend_after: std::time::Duration::from_secs(3600),
        ..Outbox::default()
    };
    let lanes = Settings::default().lanes;
    let w = world(pool).await;
    for walk in 1..=5_u64 {
        w.exec("DELETE FROM sync_notes; DELETE FROM readings")
            .await
            .unwrap();
        forgets_nothing_unfiled(&w, &lanes, &settings, walk).await;
    }
}

/// The schedule that once lost a write: the first upload is lost, the
/// second carries only the newer write, both go again together, and the
/// second's late answer arrives — which forgets the row it carried, sent
/// again as it was, and not the other.
#[sqlx::test(migrations = false)]
async fn a_late_answer_forgets_only_what_its_upload_carried(pool: SqlitePool) {
    let w = world(pool).await;
    let lanes = Settings::default().lanes;
    let settings = Outbox::default();
    let write =
        || sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')").bind(Uuid::now_v7());
    let send = || async {
        let mut tx = w.pool.begin().await.unwrap();
        let outgoing = outbox(
            &mut tx,
            &codecs(),
            &lanes,
            0,
            &settings,
            None,
            &Turn::default(),
        )
        .await
        .unwrap()
        .unwrap();
        delivered(&mut tx, &outgoing, &Outbox::default(), None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        outgoing
    };
    write().execute(&w.pool).await.unwrap();
    let lost = send().await;
    write().execute(&w.pool).await.unwrap();
    let late = send().await;
    assert_eq!((lost.items(), late.items()), (1, 1));
    w.exec("UPDATE sync_notes SET sent_at = '2000-01-01T00:00:00.000Z', due_at = 0")
        .await
        .unwrap();
    assert_eq!(send().await.items(), 2, "both go again");
    w.receive(
        &Body::Filed(Filed {
            uploads: late.up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    let left: Vec<i64> = sqlx::query_scalar("SELECT upload FROM sync_notes")
        .fetch_all(&w.pool)
        .await
        .unwrap();
    assert_eq!(
        left.len(),
        1,
        "the answer to the second upload forgets the row it carried, as it was sent again"
    );
    let lost_since: i64 = sqlx::query_scalar("SELECT prior_upload FROM sync_notes")
        .fetch_one(&w.pool)
        .await
        .unwrap();
    assert_eq!(
        u64::try_from(lost_since).unwrap(),
        lost.up.uploads[0],
        "the lost one waits"
    );
}

/// A row written many times is one note, and goes up once, as its last
/// write left it; one written again while its upload is on its way is not
/// forgotten by that upload's answer, and goes again.
#[sqlx::test(migrations = false)]
async fn a_row_written_often_goes_up_once_as_it_is_last(pool: SqlitePool) {
    let w = world(pool).await;
    let id = Uuid::now_v7();
    let w = &w;
    let write = |value: i64| {
        let sql = format!(
            "INSERT INTO readings (replica_id, id, value, at) VALUES (x'{}', x'{}', {value}, {value}) \
             ON CONFLICT (replica_id, id) DO UPDATE SET value = excluded.value, at = excluded.at",
            w.me.simple(),
            id.simple()
        );
        async move { w.exec(&sql).await }
    };
    for value in 1..=5 {
        write(value).await.unwrap();
    }
    assert_eq!(w.count("SELECT count(*) FROM sync_notes").await, 1);
    let up = w.up(0, false).await.expect("the row");
    assert_eq!(up.tables[0].upserts.len(), 1);
    let sent: serde_json::Value = serde_json::from_slice(&up.tables[0].upserts[0]).unwrap();
    assert_eq!(sent["value"], "5", "as its last write left it");
    write(6).await.unwrap();
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes").await,
        1,
        "written since: the answer does not forget it"
    );
    let again = w.up(0, false).await.expect("the row, again");
    let sent: serde_json::Value = serde_json::from_slice(&again.tables[0].upserts[0]).unwrap();
    assert_eq!(sent["value"], "6");
    assert_ne!(again.uploads, up.uploads, "a fresh number");
}

/// The server's answer may reach the replica before the replica records
/// that the transport took the upload: it is not lost, and nothing goes
/// again. An answer of a number no upload of this replica carries — meant
/// for another, or for this one before it was restored — forgets nothing.
#[sqlx::test(migrations = false)]
async fn an_answer_that_overtakes_the_send_or_is_not_ours_is_read_right(pool: SqlitePool) {
    let w = world(pool).await;
    let lanes = Settings::default().lanes;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    let mut tx = w.pool.begin().await.unwrap();
    let outgoing = outbox(
        &mut tx,
        &codecs(),
        &lanes,
        0,
        &Outbox::default(),
        None,
        &Turn::default(),
    )
    .await
    .unwrap()
    .unwrap();
    tx.commit().await.unwrap();
    let number = outgoing.up.uploads[0];
    assert!(number > 0 && i64::try_from(number).is_ok());
    for stranger in [number ^ 1, number.wrapping_add(1), 1] {
        w.receive(
            &Body::Filed(Filed {
                uploads: vec![stranger],
            })
            .encoded(),
        )
        .await;
    }
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes").await,
        1,
        "none of ours"
    );
    w.receive(
        &Body::Filed(Filed {
            uploads: vec![number],
        })
        .encoded(),
    )
    .await;
    let mut tx = w.pool.begin().await.unwrap();
    delivered(&mut tx, &outgoing, &Outbox::default(), None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(w.count("SELECT count(*) FROM sync_notes").await, 0, "filed");
    assert!(
        w.up(0, false).await.is_none_or(|up| up.tables.is_empty()),
        "nothing goes again"
    );
}

/// The server's answer to the upload numbered `number`.
async fn answer(w: &World, number: u64) {
    w.receive(
        &Body::Filed(Filed {
            uploads: vec![number],
        })
        .encoded(),
    )
    .await;
}

/// One seeded walk of [`no_answer_forgets_a_write_it_did_not_carry`].
async fn forgets_nothing_unfiled(w: &World, lanes: &[Lane], settings: &Outbox, walk: u64) {
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15 ^ walk.wrapping_mul(0x2545_f491_4f6c_dd1d);
    let mut next = |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        usize::try_from(seed % below as u64).unwrap()
    };
    let rows: [Uuid; 4] = ids();
    let key = |id: &Uuid| format!("{}|{id}", w.me);
    // Per row, the writes made to it, and the latest write a filed upload
    // carried.
    let mut written: HashMap<String, u64> = HashMap::new();
    let mut filed: HashMap<String, u64> = HashMap::new();
    // The sends the server got, each with its number and, per row it
    // carried, the writes made to it by then.
    let mut received: Vec<(u64, Vec<(String, u64)>)> = Vec::new();
    for step in 0..300 {
        let last = step >= 250;
        match if last { 3 + next(3) } else { next(8) } {
            0 | 1 => {
                let id = rows[next(rows.len())];
                w.exec(&format!(
                    "INSERT INTO readings (replica_id, id, value, at) VALUES (x'{}', x'{}', 1, {step}) \
                     ON CONFLICT (replica_id, id) DO UPDATE SET value = value + 1, at = {step}",
                    w.me.simple(),
                    id.simple()
                ))
                .await
                .unwrap();
                *written.entry(key(&id)).or_default() += 1;
            }
            2 | 3 => {
                let mut tx = w.pool.begin().await.unwrap();
                let outgoing = outbox(
                    &mut tx,
                    &codecs(),
                    lanes,
                    0,
                    settings,
                    None,
                    &Turn::default(),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
                let Some(outgoing) = outgoing else { continue };
                let Some(&number) = outgoing.up.uploads.first() else {
                    continue;
                };
                let carried: Vec<(String, u64)> = outgoing
                    .up
                    .tables
                    .iter()
                    .flat_map(|t| t.keys.iter().chain(&t.deletes))
                    .map(|k| {
                        let k = k.parts.join("|");
                        let at = written.get(&k).copied().unwrap_or_default();
                        (k, at)
                    })
                    .collect();
                // Lost on the way, or taken by the server — whose answer
                // may come before the replica records the send.
                if last || next(2) == 0 {
                    if !last && next(3) == 0 {
                        for (k, at) in &carried {
                            let seen = filed.entry(k.clone()).or_default();
                            *seen = (*seen).max(*at);
                        }
                        answer(w, number).await;
                    } else {
                        received.push((number, carried));
                    }
                }
                let mut tx = w.pool.begin().await.unwrap();
                delivered(&mut tx, &outgoing, &Outbox::default(), None)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }
            4 => {
                // Time passes: whatever was sent and not answered goes again.
                w.exec("UPDATE sync_notes SET sent_at = '2000-01-01T00:00:00.000Z', due_at = 0 WHERE sent_at IS NOT NULL")
                    .await
                    .unwrap();
            }
            5 if !received.is_empty() => {
                // An answer, of any send the server got, in any order.
                let (number, carried) = received.remove(next(received.len()));
                for (k, at) in carried {
                    let seen = filed.entry(k).or_default();
                    *seen = (*seen).max(at);
                }
                answer(w, number).await;
            }
            6 => {
                // An answer meant for another replica.
                answer(w, u64::try_from(next(usize::MAX)).unwrap() | 1).await;
            }
            _ => {}
        }
        let noted: HashSet<String> = sqlx::query_scalar("SELECT row_key FROM sync_notes")
            .fetch_all(&w.pool)
            .await
            .unwrap()
            .into_iter()
            .collect();
        for (row, writes) in &written {
            if !noted.contains(row) {
                assert!(
                    filed.get(row).is_some_and(|at| at >= writes),
                    "walk {walk}, step {step}: {row} forgotten, and no filed upload carried its \
                     last write ({writes}; filed {:?})",
                    filed.get(row)
                );
            }
        }
    }
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes").await,
        0,
        "walk {walk}: once the answers come, every note goes"
    );
}

/// The upload's number as a message carries it: a packed field of one.
fn number_field(up: &Up) -> usize {
    up.uploads
        .first()
        .map_or(0, |n| framed(prost::encoding::encoded_len_varint(*n)))
}

/// What the next upload's first row would have added to `up`'s part of its
/// table.
fn joining(up: &Up, next: &Up) -> usize {
    let part = up.tables[0].encoded_len();
    let row = &next.tables[0];
    let added = framed(row.upserts[0].len()) + framed(row.keys[0].encoded_len());
    framed(part + added) - framed(part)
}

/// A message up fills the transport's bytes to the byte and never outgrows
/// them: each one that left a row for the next had no room for it, with
/// nine bytes kept for its number. A row no message can carry is set aside
/// — and counted — rather than offered for ever; one that fills a message
/// alone goes.
#[sqlx::test(migrations = false)]
async fn a_message_up_fills_the_transport_and_a_row_too_large_is_set_aside(pool: SqlitePool) {
    let limits = Limits::new(100, 5000).unwrap();
    let settings = Settings {
        outbox: Outbox {
            limits,
            ..Outbox::default()
        },
        lanes: vec![Lane::new("main", &[]), Lane::new("history", &["events"])],
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
    let mut sizes: Vec<usize> = (0..60)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            1 + usize::try_from(seed % 900).unwrap()
        })
        .collect();
    sizes.extend([4850, 5000]);
    for size in &sizes {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind("w".repeat(*size))
            .execute(&w.pool)
            .await
            .unwrap();
    }
    let mut ups = Vec::new();
    while let Some(up) = w.up(1, false).await {
        ups.push(up);
    }
    for (up, next) in ups.iter().zip(ups.iter().skip(1)) {
        let used = up.encoded_len();
        assert!(used <= limits.bytes(), "{used} bytes");
        let room = limits.bytes() + number_field(up) - used - framed(9);
        assert!(
            room < joining(up, next),
            "{room} bytes of room left, and the next row takes {}",
            joining(up, next)
        );
    }
    let rows: usize = ups.iter().map(|up| up.tables[0].upserts.len()).sum();
    assert_eq!(rows, sizes.len() - 1);
    let mut conn = w.pool.acquire().await.unwrap();
    let progress = progress(&mut conn).await.unwrap();
    assert_eq!(
        (progress[0].set_aside, progress[0].unfiled),
        (1, i64::try_from(rows).unwrap())
    );
}

/// On the main lane too a message fills the transport's bytes, short only
/// of what it keeps for its number, its confirmation and its backlog.
#[sqlx::test(migrations = false)]
async fn a_message_up_the_main_lane_fills_the_transport_too(pool: SqlitePool) {
    let limits = Limits::new(100, 5000).unwrap();
    let settings = Settings {
        outbox: Outbox {
            limits,
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    for n in 0..40 {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind("w".repeat(100 + n * 17))
            .execute(&w.pool)
            .await
            .unwrap();
    }
    let mut ups = Vec::new();
    while let Some(up) = w.up(0, false).await {
        if up.tables.is_empty() {
            break;
        }
        ups.push(up);
    }
    for (up, next) in ups.iter().zip(ups.iter().skip(1)) {
        let short = limits.bytes() - up.encoded_len();
        assert!(
            short < joining(up, next) + 64,
            "{short} bytes short, and the next row takes {}",
            joining(up, next)
        );
    }
}

/// Deletes fill a message up too, to the byte, and never outgrow it.
#[sqlx::test(migrations = false)]
async fn deletes_up_fill_the_transport_to_the_byte(pool: SqlitePool) {
    let limits = Limits::new(500, 5000).unwrap();
    let settings = Settings {
        outbox: Outbox {
            limits,
            ..Outbox::default()
        },
        lanes: vec![Lane::new("main", &[]), Lane::new("state", &["readings"])],
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    for n in 0..200 {
        sqlx::query("INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, 1, $3)")
            .bind(w.me)
            .bind(Uuid::now_v7())
            .bind(n)
            .execute(&w.pool)
            .await
            .unwrap();
    }
    w.exec("DELETE FROM sync_notes; DELETE FROM readings")
        .await
        .unwrap();
    let mut ups = Vec::new();
    while let Some(up) = w.up(1, false).await {
        ups.push(up);
    }
    let deleted: usize = ups.iter().map(|up| up.tables[0].deletes.len()).sum();
    assert_eq!(deleted, 200);
    for up in ups.iter().take(ups.len() - 1) {
        let used = up.encoded_len();
        assert!(used <= limits.bytes(), "{used} bytes");
        let room = limits.bytes() + number_field(up) - used - framed(9);
        let part = up.tables[0].encoded_len();
        let next = framed(up.tables[0].deletes[0].encoded_len());
        assert!(
            room < framed(part + next) - framed(part),
            "{room} bytes of room left"
        );
    }
}

/// The edges, to the byte, on a lane with nothing but rows: a row that
/// fills a message alone goes, one a byte larger is set aside; a second row
/// that fills what the first left goes with it, one a byte larger waits.
#[sqlx::test(migrations = false)]
async fn a_message_up_is_full_to_the_byte(pool: SqlitePool) {
    let limits = Limits::new(100, 5000).unwrap();
    let settings = Settings {
        outbox: Outbox {
            limits,
            ..Outbox::default()
        },
        lanes: vec![Lane::new("main", &[]), Lane::new("history", &["events"])],
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let id = Uuid::from_u128(7);
    let row = |n: usize| {
        json(&Event {
            id,
            what: "w".repeat(n),
        })
        .len()
    };
    let key = framed(wire_of(&vec![crate::row::KeyPart::Uuid(id)]).encoded_len());
    let part = |rows: &[usize]| framed(6) + rows.iter().map(|r| framed(*r) + key).sum::<usize>();
    let bare = Up {
        protocol: envelope::PROTOCOL,
        keepalive_ms: 60_000,
        ..Up::default()
    }
    .encoded_len();
    // What a message of these rows takes, as the outbox counts it.
    let message = |rows: &[usize]| bare + framed(9) + framed(part(rows));
    let fills = |taken: &[usize]| {
        (1..5000)
            .find(|n| message(&[taken, &[row(*n)]].concat()) == limits.bytes())
            .expect("a size that fills the message to the byte")
    };
    let alone = fills(&[]);
    let first = row(300);
    let second = fills(&[first]);
    let write = |n: usize| {
        let pool = w.pool.clone();
        async move {
            sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
                .bind(Uuid::now_v7())
                .bind("w".repeat(n))
                .execute(&pool)
                .await
                .unwrap();
        }
    };
    let carried = |up: Option<Up>| {
        up.map_or(Vec::new(), |up| {
            up.tables
                .iter()
                .flat_map(|t| t.upserts.iter().map(Vec::len))
                .collect::<Vec<_>>()
        })
    };
    for (sizes, expected) in [
        (vec![alone], vec![vec![row(alone)]]),
        (vec![alone + 1], vec![]),
        (vec![300, second], vec![vec![first, row(second)]]),
        (
            vec![300, second + 1],
            vec![vec![first], vec![row(second + 1)]],
        ),
    ] {
        for size in &sizes {
            write(*size).await;
        }
        let mut sent = Vec::new();
        loop {
            let rows = carried(w.up(1, false).await);
            if rows.is_empty() {
                break;
            }
            sent.push(rows);
        }
        assert_eq!(sent, expected, "{sizes:?}");
        w.exec("DELETE FROM sync_notes").await.unwrap();
    }
}

/// A message the uplink refuses for good does not come back for ever: its
/// rows are set aside, the rest of what the replica has to say goes, and
/// the rows are offered again when the replica runs again.
#[sqlx::test(migrations = false)]
async fn rows_the_uplink_refuses_for_good_are_set_aside_until_the_next_run(pool: SqlitePool) {
    let w = world(pool).await;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    events(&w, &["bad"]).await;
    *w.uplink.cannot_take.lock().unwrap() = Some(|up: &Up| {
        up.tables
            .iter()
            .flat_map(|t| &t.upserts)
            .any(|row| String::from_utf8_lossy(row).contains("\"what\":\"bad\""))
    });
    for _ in 0..8 {
        w.replica.send_lane(0, false).await.unwrap();
    }
    *w.uplink.cannot_take.lock().unwrap() = None;
    w.uplink.taken();
    let mut conn = w.pool.acquire().await.unwrap();
    let progress = progress(&mut conn).await.unwrap();
    assert_eq!((progress[0].set_aside, progress[0].unfiled), (1, 1));
    drop(conn);

    let again = Replica::new(
        w.pool.clone(),
        codecs(),
        w.me,
        w.uplink.clone(),
        Settings::default(),
    )
    .await
    .unwrap();
    again.send_lane(0, false).await.unwrap();
    let (_, up) = w.uplink.taken().pop().unwrap();
    assert_eq!(up.tables[0].upserts.len(), 1, "offered again");
}

/// A message the uplink refuses for good is asked again by halves until
/// what it refuses is alone: that row is set aside, and that rejection
/// taken as told — so it holds back no confirmation — and nothing beside
/// either is.
#[sqlx::test(migrations = false)]
async fn what_the_uplink_refuses_for_good_is_found_and_only_it_set_aside(pool: SqlitePool) {
    let w = world(pool).await;
    for what in ["a", "b", "bad", "c", "d", "e", "f"] {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind(what)
            .execute(&w.pool)
            .await
            .unwrap();
    }
    let [good] = ids();
    let odd = Uuid::from_u128(0xbad);
    let broken = |id: Uuid| (key(&[&id.to_string()]), vec![0xff]);
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![broken(good), broken(odd)])],
    ))
    .await;
    *w.uplink.cannot_take.lock().unwrap() = Some(|up: &Up| {
        let bad = String::from("\"what\":\"bad\"");
        up.tables
            .iter()
            .flat_map(|t| &t.upserts)
            .any(|row| String::from_utf8_lossy(row).contains(&bad))
            || up.rejected.iter().any(|r| {
                r.key
                    .as_ref()
                    .is_some_and(|k| k.parts == ["00000000-0000-0000-0000-000000000bad"])
            })
    });
    let mut taken = Vec::new();
    for _ in 0..30 {
        w.replica.send_lane(0, false).await.unwrap();
        taken.extend(w.uplink.taken());
    }
    let rows: usize = taken
        .iter()
        .flat_map(|(_, up)| &up.tables)
        .map(|t| t.upserts.len())
        .sum();
    assert_eq!(rows, 6, "every row but the one refused");
    let told: usize = taken.iter().map(|(_, up)| up.rejected.len()).sum();
    assert_eq!(told, 1, "one rejection told, the other refused alone");
    assert!(
        taken.iter().any(|(_, up)| up.sequence == BASE + 1),
        "confirmed once both are done with"
    );
    let mut conn = w.pool.acquire().await.unwrap();
    let progress = progress(&mut conn).await.unwrap();
    assert_eq!((progress[0].set_aside, progress[0].unfiled), (1, 6));
    assert_eq!(
        w.count("SELECT count(*) FROM sync_rejections WHERE reported_at IS NULL")
            .await,
        0
    );
}

async fn events(w: &World, names: &[&str]) {
    for what in names {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind(what)
            .execute(&w.pool)
            .await
            .unwrap();
    }
}

/// What the transport took before it failed for a while is no witness
/// against a row it refuses for good after: by then it may refuse
/// everything, and the row is not blamed.
#[sqlx::test(migrations = false)]
async fn a_witness_from_before_a_failure_blames_no_row_after_it(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    events(&w, &["one", "two"]).await;
    *w.uplink.cannot_take.lock().unwrap() =
        Some(|up: &Up| up.tables.iter().map(|t| t.upserts.len()).sum::<usize>() > 1);
    w.replica.send_lane(0, false).await.expect("halved");
    w.replica.send_lane(0, false).await.expect("one taken");
    assert_eq!(w.uplink.taken().len(), 1);
    *w.uplink.cannot_take.lock().unwrap() = None;
    *w.uplink.refusing.lock().unwrap() = Some(true);
    assert!(w.replica.send_lane(0, false).await.is_err());
    *w.uplink.refusing.lock().unwrap() = Some(false);
    for _ in 0..5 {
        let _ = w.replica.send_lane(0, false).await;
    }
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes WHERE set_aside IS NOT NULL")
            .await,
        0
    );
}

/// What the transport took while a refusal was narrowed down is no witness
/// once the search is over — nothing left of it to send, or a message with
/// no row refused for good since: a row it refuses after is not blamed.
async fn a_witness_from_a_search_that_ended_blames_no_row_after_it(
    pool: SqlitePool,
    ended_by_refusal: bool,
) {
    {
        let w = world(pool).await;
        w.exec("DELETE FROM sync_notes").await.unwrap();
        events(&w, &["one", "two"]).await;
        *w.uplink.cannot_take.lock().unwrap() =
            Some(|up: &Up| up.tables.iter().map(|t| t.upserts.len()).sum::<usize>() > 1);
        w.replica.send_lane(0, false).await.expect("halved");
        w.replica.send_lane(0, false).await.expect("one taken");
        assert_eq!(w.uplink.taken().len(), 1);
        // The rest of it went another way.
        w.exec("DELETE FROM sync_notes WHERE sent_at IS NULL")
            .await
            .unwrap();
        *w.uplink.cannot_take.lock().unwrap() = None;
        *w.uplink.refusing.lock().unwrap() = Some(false);
        if ended_by_refusal {
            w.receive(&down(1, "", vec![upserts("prices", Vec::new())]))
                .await;
        }
        let _ = w.replica.send_lane(0, false).await;
        events(&w, &["three"]).await;
        for _ in 0..4 {
            let _ = w.replica.send_lane(0, false).await;
        }
        assert_eq!(
            w.count("SELECT count(*) FROM sync_notes WHERE set_aside IS NOT NULL")
                .await,
            0,
            "ended by a refusal: {ended_by_refusal}"
        );
    }
}

#[sqlx::test(migrations = false)]
async fn a_witness_from_a_search_with_nothing_left_blames_no_row_after_it(pool: SqlitePool) {
    a_witness_from_a_search_that_ended_blames_no_row_after_it(pool, false).await;
}

#[sqlx::test(migrations = false)]
async fn a_witness_before_a_refusal_with_no_row_blames_no_row_after_it(pool: SqlitePool) {
    a_witness_from_a_search_that_ended_blames_no_row_after_it(pool, true).await;
}

/// A transport that refuses every message for good — a revoked credential, a
/// host that answers 403 — says nothing of any one row: nothing is set aside
/// on its word, whatever the number of rows, and it goes on being asked.
async fn nothing_is_blamed_when_everything_is_refused(pool: SqlitePool, names: &[&str]) {
    let w = world(pool).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    events(&w, names).await;
    *w.uplink.refusing.lock().unwrap() = Some(false);
    let mut alarms = 0;
    for _ in 0..20 {
        alarms += usize::from(w.replica.send_lane(0, false).await.is_err());
    }
    assert!(alarms > 0, "{names:?}: the lane backs off");
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes WHERE set_aside IS NOT NULL")
            .await,
        0,
        "{names:?}"
    );
    *w.uplink.refusing.lock().unwrap() = None;
    let mut sent = 0;
    for _ in 0..10 {
        let _ = w.replica.send_lane(0, false).await;
        sent += w
            .uplink
            .taken()
            .iter()
            .flat_map(|(_, up)| &up.tables)
            .map(|t| t.upserts.len())
            .sum::<usize>();
    }
    assert_eq!(
        sent,
        names.len(),
        "all of it goes once the transport takes it"
    );
}

#[sqlx::test(migrations = false)]
async fn an_uplink_that_refuses_everything_for_good_blames_no_lone_row(pool: SqlitePool) {
    nothing_is_blamed_when_everything_is_refused(pool, &["only"]).await;
}

#[sqlx::test(migrations = false)]
async fn an_uplink_that_refuses_everything_for_good_blames_none_of_many_rows(pool: SqlitePool) {
    nothing_is_blamed_when_everything_is_refused(pool, &["a", "b", "c", "d", "e"]).await;
}

/// The row at the head of the queue that the transport refuses is found
/// all the same: with nothing yet taken to prove the transport works, the
/// ones behind it are tried, and then it is the one set aside.
#[sqlx::test(migrations = false)]
async fn a_refused_row_at_the_head_of_the_queue_is_set_aside_once_the_others_go(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    events(&w, &["bad", "b", "c", "d", "e"]).await;
    *w.uplink.cannot_take.lock().unwrap() = Some(|up: &Up| {
        up.tables
            .iter()
            .flat_map(|t| &t.upserts)
            .any(|row| String::from_utf8_lossy(row).contains("\"what\":\"bad\""))
    });
    for _ in 0..12 {
        let _ = w.replica.send_lane(0, false).await;
    }
    let sent: usize = w
        .uplink
        .taken()
        .iter()
        .flat_map(|(_, up)| &up.tables)
        .map(|t| t.upserts.len())
        .sum();
    assert_eq!(sent, 4);
    assert_eq!(
        w.texts("SELECT set_aside FROM sync_notes WHERE set_aside IS NOT NULL")
            .await
            .len(),
        1
    );
}

/// A message with nothing of the replica's writes in it — the confirmation of
/// what it applied — that the transport refuses for good has no row to
/// blame: it is the alarm and the backoff, not a silent loop.
#[sqlx::test(migrations = false)]
async fn a_message_with_no_rows_the_uplink_refuses_for_good_blames_nothing(pool: SqlitePool) {
    let w = world(pool).await;
    let [id] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(id, "a")])]))
        .await;
    *w.uplink.refusing.lock().unwrap() = Some(false);
    for _ in 0..3 {
        assert!(w.replica.send_lane(0, false).await.is_err());
    }
    *w.uplink.refusing.lock().unwrap() = None;
    let up = w.up(0, false).await.expect("the confirmation still goes");
    assert_eq!(up.sequence, BASE + 1);
}

/// The digests are due again an hour after they went, not after a message
/// that carried them and was refused.
#[sqlx::test(migrations = false)]
async fn digests_in_a_message_the_uplink_refuses_are_not_counted_as_sent(pool: SqlitePool) {
    let w = world(pool).await;
    events(&w, &["a", "bad", "c"]).await;
    *w.uplink.cannot_take.lock().unwrap() = Some(|up: &Up| {
        up.tables
            .iter()
            .flat_map(|t| &t.upserts)
            .any(|row| String::from_utf8_lossy(row).contains("\"what\":\"bad\""))
    });
    let went = w.replica.send_lane(0, true).await.unwrap();
    assert!(went.message);
    assert!(!went.digests, "refused with the rows");
    let mut digests = false;
    for _ in 0..8 {
        digests |= w.replica.send_lane(0, true).await.unwrap().digests;
    }
    assert!(digests, "they go with the message that is taken");
}

/// A row this build cannot encode is set aside, with why, and counted: the
/// rest of its table goes.
#[sqlx::test(migrations = false)]
async fn a_row_that_does_not_encode_is_set_aside_and_the_rest_goes(pool: SqlitePool) {
    fn to_wire(event: Event) -> Result<ItemRow, crate::wire::MapError> {
        if event.what == "poison" {
            return Err(crate::wire::MapError::new(
                "a value this build cannot encode",
            ));
        }
        Ok(ItemRow {
            id: event.id.to_string(),
            partition_id: String::new(),
            name: event.what,
        })
    }
    fn from_wire(row: ItemRow) -> Result<Event, crate::wire::MapError> {
        Ok(Event {
            id: row.id.parse()?,
            what: row.name,
        })
    }
    let w = world(pool).await;
    let mut codecs = codecs();
    *codecs.last_mut().unwrap() = Codec::new::<Event, ItemRow>(to_wire, from_wire, None);
    let replica = Replica::new(
        w.pool.clone(),
        codecs,
        w.me,
        w.uplink.clone(),
        Settings::default(),
    )
    .await
    .unwrap();
    for what in ["fine", "poison", "also fine"] {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind(what)
            .execute(&w.pool)
            .await
            .unwrap();
    }
    replica.send_lane(0, false).await.unwrap();
    let (_, up) = w.uplink.taken().pop().unwrap();
    assert_eq!(up.tables[0].upserts.len(), 2);
    assert_eq!(up.backlog.unwrap().tables[0].set_aside, 1);
    assert_eq!(
        w.texts("SELECT set_aside FROM sync_notes WHERE set_aside IS NOT NULL")
            .await,
        ["`events` does not encode: a value this build cannot encode"]
    );
}

/// Digests go with the last message applied, which goes only once every
/// refusal of it is told: until then they wait, rather than go unanchored.
#[sqlx::test(migrations = false)]
async fn digests_wait_for_the_confirmation_they_are_read_against(pool: SqlitePool) {
    let settings = Settings {
        outbox: Outbox {
            limits: Limits::new(1, 512 * 1024).unwrap(),
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let [a, b] = ids();
    let broken = |id: Uuid| (key(&[&id.to_string()]), vec![0xff]);
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![broken(a), broken(b)])],
    ))
    .await;
    let first = w.up(0, true).await.unwrap();
    assert_eq!(
        (first.rejected.len(), first.sequence, first.digests.len()),
        (1, 0, 0)
    );
    let last = w.up(0, true).await.unwrap();
    assert_eq!((last.rejected.len(), last.sequence), (1, BASE + 1));
    assert!(!last.digests.is_empty());
}

/// Digests read before a message was applied are not sent with it: they
/// wait to be read again, against what the replica now holds.
#[sqlx::test(migrations = false)]
async fn digests_go_only_with_the_message_they_were_read_against(pool: SqlitePool) {
    let w = world(pool).await;
    let mut conn = w.pool.acquire().await.unwrap();
    let stale = held(&mut conn, &codecs()).await.unwrap();
    drop(conn);
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(Uuid::now_v7(), "a")])],
    ))
    .await;
    let lanes = Settings::default().lanes;
    let mut tx = w.pool.begin().await.unwrap();
    let up = outbox(
        &mut tx,
        &codecs(),
        &lanes,
        0,
        &Outbox::default(),
        Some(stale),
        &Turn::default(),
    )
    .await
    .unwrap()
    .unwrap()
    .up;
    tx.rollback().await.unwrap();
    assert!(up.digests.is_empty());
    assert_eq!(up.sequence, BASE + 1);
    let mut conn = w.pool.acquire().await.unwrap();
    let fresh = held(&mut conn, &codecs()).await.unwrap();
    let mut tx = w.pool.begin().await.unwrap();
    let small = Outbox {
        limits: Limits::new(10, 5000).unwrap(),
        ..Outbox::default()
    };
    let up = outbox(
        &mut tx,
        &codecs(),
        &lanes,
        0,
        &small,
        Some(fresh),
        &Turn::default(),
    )
    .await
    .unwrap()
    .unwrap()
    .up;
    assert_eq!(
        up.digests
            .iter()
            .find(|d| d.table == "items")
            .unwrap()
            .count,
        1
    );
}

/// Once the server heard what was applied, an upload of rows says it no
/// more: the last applied goes when it is news, or with digests or a gap.
#[sqlx::test(migrations = false)]
async fn the_last_applied_goes_only_when_it_is_news(pool: SqlitePool) {
    let w = world(pool).await;
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(Uuid::now_v7(), "a")])],
    ))
    .await;
    assert_eq!(w.up(0, false).await.unwrap().sequence, BASE + 1);
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    let up = w.up(0, false).await.unwrap();
    assert_eq!((up.tables.len(), up.sequence), (1, 0));
}

/// Each lane keeps its own pace: one the uplink fails on does not hold back
/// another.
#[sqlx::test(migrations = false)]
async fn a_lane_that_fails_holds_back_no_other(pool: SqlitePool) {
    let pool = settled(pool).await;
    let settings = Settings {
        lanes: vec![
            Lane {
                name: "main",
                tables: &[],
            },
            Lane {
                name: "fast",
                tables: &["readings"],
            },
        ],
        idle: std::time::Duration::from_millis(10),
        backoff: crate::run::Backoff::new(
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(20),
        ),
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    *w.uplink.refusing.lock().unwrap() = Some(true);
    w.uplink.refused_lanes.lock().unwrap().push("main");
    sqlx::query("INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, 1, 1)")
        .bind(w.me)
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    let [a] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let run = w.replica.run(async move {
        let _ = stopped.wait_for(|s| *s).await;
    });
    let watch = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let sent = w.uplink.sent.lock().unwrap().clone();
            if sent
                .iter()
                .any(|(_, lane, up)| *lane == "fast" && !up.tables.is_empty())
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the fast lane waited"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        stop.send(true).unwrap();
    };
    tokio::join!(run, watch);
}

/// What the replica tells the server it applied is of one epoch: a message
/// of a new one applied while the old one's confirmation was on its way is
/// confirmed in turn.
#[sqlx::test(migrations = false)]
async fn a_confirmation_is_of_its_epoch(pool: SqlitePool) {
    let w = world(pool).await;
    let [a, b] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    let lanes = Settings::default().lanes;
    let mut tx = w.pool.begin().await.unwrap();
    let outgoing = outbox(
        &mut tx,
        &codecs(),
        &lanes,
        0,
        &Outbox::default(),
        None,
        &Turn::default(),
    )
    .await
    .unwrap()
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(outgoing.up.sequence, BASE + 1);
    let s = Uuid::now_v7().to_string();
    let mut message =
        ToReplica::decode(begin(1, &s, vec![upserts("items", vec![item(b, "b")])]).as_slice())
            .unwrap();
    if let Some(Body::Down(down)) = &mut message.body {
        down.epoch = OTHER_EPOCH.to_owned();
    }
    w.receive(&message.encode_to_vec()).await;
    let mut tx = w.pool.begin().await.unwrap();
    delivered(&mut tx, &outgoing, &Outbox::default(), None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let up = w.up(0, false).await.expect("the new epoch's confirmation");
    assert_eq!((up.epoch.as_str(), up.sequence), (OTHER_EPOCH, BASE + 1));
}

/// A replica does not confirm a message while refusals of it are still to
/// report: the server would take the refused rows for applied.
#[sqlx::test(migrations = false)]
async fn a_replica_confirms_only_once_every_refusal_is_reported(pool: SqlitePool) {
    let pool = settled(pool).await;
    let settings = Settings {
        outbox: Outbox {
            limits: Limits::new(1, 512 * 1024).unwrap(),
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let [a, b] = ids();
    let broken = |id: Uuid| (key(&[&id.to_string()]), vec![0xff]);
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![broken(a), broken(b)])],
    ))
    .await;
    let first = w.up(0, false).await.unwrap();
    assert_eq!((first.rejected.len(), first.sequence), (1, 0));
    let last = w.up(0, false).await.unwrap();
    assert_eq!((last.rejected.len(), last.sequence), (1, BASE + 1));
}

/// Rejections are rows of a message as much as the replica's writes are:
/// together within the limit, rejections first.
#[sqlx::test(migrations = false)]
async fn rejections_and_writes_share_a_messages_rows(pool: SqlitePool) {
    let settings = Settings {
        outbox: Outbox {
            limits: Limits::new(2, 512 * 1024).unwrap(),
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let broken: Vec<(WireKey, Vec<u8>)> = ids::<3>()
        .iter()
        .map(|id| (key(&[&id.to_string()]), vec![0xff]))
        .collect();
    w.receive(&down(1, "", vec![upserts("items", broken)]))
        .await;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    let carried = |up: &Up| (up.rejected.len(), up.tables.len());
    assert_eq!(carried(&w.up(0, false).await.unwrap()), (2, 0));
    assert_eq!(carried(&w.up(0, false).await.unwrap()), (1, 1));
}

/// A rejection always fits a message up: when what the backlog would take
/// leaves it no room, the backlog waits for the next message, and the
/// confirmation goes.
#[sqlx::test(migrations = false)]
async fn a_rejection_displaces_a_backlog_too_large_to_go_beside_it(pool: SqlitePool) {
    let settings = Settings {
        outbox: Outbox {
            limits: Limits::new(10, ENVELOPE_ROOM + 1).unwrap(),
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    // Writes of tables a later build sent, set aside here and counted.
    for n in 0..50 {
        sqlx::query("INSERT INTO sync_notes (relation, row_key, set_aside) VALUES ($1, 'k', 'x')")
            .bind(format!("a_table_of_a_later_build_{n:03}"))
            .execute(&w.pool)
            .await
            .unwrap();
    }
    // A rejection as large as any: of a table named, and keyed, as long as
    // the replica keeps.
    let long = "x".repeat(500);
    w.receive(&down(
        1,
        "",
        vec![upserts(&long, vec![(key(&[&long]), vec![0xff])])],
    ))
    .await;
    let up = w.up(0, false).await.unwrap();
    assert!(up.encoded_len() <= ENVELOPE_ROOM + 1);
    assert_eq!((up.rejected.len(), up.sequence), (1, BASE + 1));
    assert!(up.backlog.is_none());
    let up = w.up(0, false).await.unwrap();
    assert_eq!(up.backlog.map(|b| b.tables.len()), Some(50));
}

/// The replica tells the server what it wrote and the server has not filed:
/// with the rows it sends, at once when that starts or empties, again to a
/// server installed again, and while it grows no more often than told.
#[sqlx::test(migrations = false)]
async fn the_backlog_is_said_when_it_changes(pool: SqlitePool) {
    let w = world(pool).await;
    let lanes = vec![
        Lane {
            name: "main",
            tables: &[],
        },
        Lane {
            name: "fast",
            tables: &["events"],
        },
    ];
    let mut settings = Outbox::default();
    let write =
        || sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')").bind(Uuid::now_v7());
    let said = |o: &Option<Outgoing>| {
        o.as_ref()
            .and_then(|o| o.up.backlog.clone())
            .map(|b: Backlog| {
                b.tables
                    .into_iter()
                    .map(|t| (t.table, t.unsent, t.unfiled))
                    .collect::<Vec<_>>()
            })
    };
    let turn = |lane: usize, settings: Outbox| {
        let pool = w.pool.clone();
        let lanes = lanes.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            let outgoing = outbox(
                &mut tx,
                &codecs(),
                &lanes,
                lane,
                &settings,
                None,
                &Turn::default(),
            )
            .await
            .unwrap();
            if let Some(o) = &outgoing {
                delivered(&mut tx, o, &Outbox::default(), None)
                    .await
                    .unwrap();
            }
            tx.commit().await.unwrap();
            outgoing
        }
    };

    write().execute(&w.pool).await.unwrap();
    let main = turn(0, settings.clone()).await;
    assert_eq!(
        said(&main),
        Some(vec![("events".into(), 1, 0)]),
        "it starts"
    );
    write().execute(&w.pool).await.unwrap();
    assert!(
        turn(0, settings.clone()).await.is_none(),
        "it grows, said a moment ago"
    );
    settings.keepalive_every = std::time::Duration::ZERO;
    let main = turn(0, settings.clone()).await;
    assert_eq!(said(&main), Some(vec![("events".into(), 2, 0)]), "when due");
    let again = turn(0, settings.clone()).await;
    assert!(again.is_some(), "unchanged, said again when due");

    let fast = turn(1, settings.clone()).await.expect("the rows");
    assert!(fast.up.backlog.is_none(), "the main lane says it");
    w.receive(
        &Body::Filed(Filed {
            uploads: fast.up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    settings.keepalive_every = std::time::Duration::from_secs(3600);
    let main = turn(0, settings.clone()).await;
    assert_eq!(said(&main), Some(vec![]), "it empties, said at once");
    assert!(turn(0, settings.clone()).await.is_none());
    let zero = Outbox {
        keepalive_every: std::time::Duration::ZERO,
        ..settings.clone()
    };
    let keepalive = turn(0, zero).await;
    assert_eq!(
        said(&keepalive),
        Some(vec![]),
        "empty, said: said again only as it says it is there"
    );

    write().execute(&w.pool).await.unwrap();
    turn(0, settings.clone()).await.expect("it starts again");
    let [a] = ids();
    w.receive(&down(1, "", vec![upserts("items", vec![item(a, "a")])]))
        .await;
    let s = Uuid::now_v7().to_string();
    let mut message = ToReplica::decode(begin(2, &s, vec![]).as_slice()).unwrap();
    if let Some(Body::Down(down)) = &mut message.body {
        down.epoch = OTHER_EPOCH.to_owned();
    }
    w.receive(&message.encode_to_vec()).await;
    let told = turn(0, settings.clone())
        .await
        .expect("a new server hears it");
    assert!(told.up.backlog.is_some());
}

/// The backlog an upload says is what is owed once it is filed: the rows it
/// carries are not, and an upload of everything says nothing is owed.
#[sqlx::test(migrations = false)]
async fn an_upload_of_everything_says_nothing_is_owed(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    events(&w, &["one", "two", "three"]).await;
    let up = w.up(0, false).await.expect("the rows");
    assert_eq!(up.tables[0].upserts.len(), 3);
    assert_eq!(up.backlog.expect("said").tables, vec![]);
    let mut conn = w.pool.acquire().await.unwrap();
    let unfiled: Vec<i64> = progress(&mut conn)
        .await
        .unwrap()
        .iter()
        .map(|t| t.unfiled)
        .collect();
    assert_eq!(unfiled, [3], "on their way until the server files them");
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads.clone(),
        })
        .encoded(),
    )
    .await;
    assert!(w.up(0, false).await.is_none(), "nothing changed to say");
}

/// A replica that has said everything stays quiet for its keepalive, then
/// says it is there on its first lane — its backlog in it, nothing else to
/// say — and every message it sends says how long it stays quiet. What goes
/// on another lane is heard as well, and puts the keepalive off.
#[sqlx::test(migrations = false)]
async fn a_quiet_replica_says_it_is_there_every_keepalive(pool: SqlitePool) {
    let settings = Settings {
        lanes: vec![Lane::new("main", &[]), Lane::new("fast", &["events"])],
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    for _ in 0..3 {
        w.up(0, false).await;
    }
    assert!(w.up(0, false).await.is_none(), "it spoke a moment ago");
    events(&w, &["x"]).await;
    let fast = w.up(1, false).await.expect("the row");
    assert_eq!(fast.keepalive_ms, 60_000);

    w.exec("UPDATE sync_spoken SET at = at - 60000")
        .await
        .unwrap();
    let main = w.up(0, false).await.expect("it says it is there");
    assert!(main.tables.is_empty() && main.rejected.is_empty() && main.sequence == 0);
    assert_eq!(main.keepalive_ms, 60_000);
    let backlog = main.backlog.expect("its backlog");
    assert_eq!(backlog.tables[0].unfiled, 1);
    assert!(w.up(0, false).await.is_none(), "and is quiet again");

    w.exec("UPDATE sync_spoken SET at = at - 60000")
        .await
        .unwrap();
    events(&w, &["y"]).await;
    w.up(1, false).await.expect("the row");
    assert!(w.up(0, false).await.is_none(), "heard on the other lane");
}

/// What the replica stored of the backlog it last told, it reads in a shape
/// of its own: one it cannot read — another build's — it never told, and
/// tells now, rather than fail every message up.
#[sqlx::test(migrations = false)]
async fn a_backlog_told_in_a_shape_it_cannot_read_is_told_again(pool: SqlitePool) {
    let w = world(pool).await;
    events(&w, &["x"]).await;
    w.up(0, false).await.expect("sent");
    w.exec("UPDATE sync_backlog SET backlog = '[{\"table\":\"events\",\"later\":true}]'")
        .await
        .unwrap();
    events(&w, &["y"]).await;
    let up = w.up(0, false).await.expect("sent");
    let told = up.backlog.expect("told");
    assert_eq!((told.tables[0].unsent, told.tables[0].unfiled), (0, 1));
}

/// A clock set back makes nothing wait for it to come round again: an upload
/// sent "in the future" goes again.
#[sqlx::test(migrations = false)]
async fn a_clock_set_back_holds_back_nothing(pool: SqlitePool) {
    let w = world(pool).await;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    w.up(0, false).await.expect("sent");
    w.exec(
        "UPDATE sync_notes SET sent_at = '2999-01-01T00:00:00.000Z', due_at = 32503680600000; \
            UPDATE sync_backlog SET reported_at = 32503680000000",
    )
    .await
    .unwrap();
    let up = w.up(0, false).await.expect("sent again");
    assert_eq!(up.tables[0].upserts.len(), 1);
    // A backlog told "in the future", unchanged and not empty: said again.
    w.exec("UPDATE sync_backlog SET reported_at = 32503680000000")
        .await
        .unwrap();
    let up = w.up(0, false).await.expect("the backlog again");
    assert!(up.tables.is_empty() && up.backlog.is_some(), "{up:?}");
}

/// A clock set back by less than any wait still holds nothing back past
/// the copy's own wait: one that is to wait longer than that from now goes.
#[sqlx::test(migrations = false)]
async fn a_clock_set_back_a_few_hours_holds_back_nothing(pool: SqlitePool) {
    let w = world(pool).await;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    w.up(0, false).await.expect("sent");
    // Sent with the clock five hours ahead: due ten minutes after that.
    w.exec(
        "UPDATE sync_notes SET \
           sent_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+5 hours'), \
           due_at = CAST((julianday('now', '+5 hours') - 2440587.5) * 86400000 AS INTEGER) + 600000",
    )
    .await
    .unwrap();
    let up = w.up(0, false).await.expect("sent again");
    assert_eq!(up.tables[0].upserts.len(), 1);
}

/// A message's copy the transport still holds has its notes that were due
/// wait another `resend_after`; one it carried that was not due yet keeps
/// its own, longer wait.
#[sqlx::test(migrations = false)]
async fn a_held_copy_keeps_each_notes_own_wait(pool: SqlitePool) {
    let w = world(pool).await;
    for _ in 0..2 {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
            .bind(Uuid::now_v7())
            .execute(&w.pool)
            .await
            .unwrap();
    }
    w.up(0, false).await.expect("sent");
    let later = "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) + 3600000";
    w.exec(&format!(
        "UPDATE sync_notes SET receipt = 7, resends = 4, due_at = {later} WHERE id = (SELECT min(id) FROM sync_notes); \
         UPDATE sync_notes SET receipt = 7, due_at = 0 WHERE id = (SELECT max(id) FROM sync_notes)"
    ))
    .await
    .unwrap();
    let before = w
        .count("SELECT due_at FROM sync_notes WHERE id = (SELECT min(id) FROM sync_notes)")
        .await;
    let mut tx = w.pool.begin().await.unwrap();
    let outgoing = outbox(
        &mut tx,
        &codecs(),
        &Settings::default().lanes,
        0,
        &Outbox::default(),
        None,
        &Turn {
            window: None,
            resend: Resend::Checked {
                gone: Vec::new(),
                held: vec![7],
            },
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(
        outgoing.is_none_or(|o| o.up.tables.is_empty()),
        "held: nothing goes"
    );
    let waits = w
        .count(
            "SELECT count(*) FROM sync_notes \
              WHERE id = (SELECT max(id) FROM sync_notes) \
                AND due_at > CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
        )
        .await;
    assert_eq!(waits, 1, "the due one waits again");
    assert_eq!(
        w.count("SELECT due_at FROM sync_notes WHERE id = (SELECT min(id) FROM sync_notes)")
            .await,
        before,
        "the one not due keeps its wait"
    );
}

/// A row the replica deleted goes up as its key only for a table keyed by
/// its replica. History it let go of is not the server's to delete: a row
/// the server filed goes, and leaves no note; one it has not filed is not
/// deleted at all.
#[sqlx::test(migrations = false)]
async fn only_a_table_keyed_by_its_replica_sends_its_deletes(pool: SqlitePool) {
    let w = world(pool).await;
    let [event, reading] = ids();
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(event)
        .execute(&w.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, 1, 1)")
        .bind(w.me)
        .bind(reading)
        .execute(&w.pool)
        .await
        .unwrap();
    let refused = w.exec("DELETE FROM events").await.unwrap_err();
    assert!(
        refused.to_string().contains("not filed yet is not deleted"),
        "{refused}"
    );
    w.exec("DELETE FROM readings").await.unwrap();
    let up = w.up(0, false).await.expect("the event and the delete");
    let sent: Vec<(&str, usize, usize)> = up
        .tables
        .iter()
        .map(|t| (t.table.as_str(), t.upserts.len(), t.deletes.len()))
        .collect();
    assert_eq!(sent, [("events", 1, 0), ("readings", 0, 1)]);
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    assert_eq!(w.count("SELECT count(*) FROM sync_notes").await, 0, "filed");
    w.exec("DELETE FROM events").await.expect("filed, it goes");
    assert_eq!(
        w.count("SELECT count(*) FROM sync_notes").await,
        0,
        "and leaves no note"
    );
    assert!(
        w.up(0, false).await.is_none_or(|up| up.tables.is_empty()),
        "nothing goes up for it"
    );
}

/// Whatever rows, rejections and digests there are, every message up fits
/// the transport's bytes — framing, the backlog and the confirmation
/// included — and every row goes, once.
#[sqlx::test(migrations = false)]
async fn every_message_up_fits_whatever_it_carries(pool: SqlitePool) {
    let pool = settled(pool).await;
    let limits = Limits {
        rows: 500,
        bytes: envelope::ENVELOPE_ROOM + 700,
    };
    let settings = Settings {
        outbox: Outbox {
            limits,
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    let mut seed: u64 = 0x5851_f42d_4c95_7f2d;
    let mut next = |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        usize::try_from(seed % below as u64).unwrap()
    };
    // Rejections whose reasons are long: they share the room with the rows.
    let broken: Vec<(WireKey, Vec<u8>)> = (0..40)
        .map(|_| (key(&[&Uuid::now_v7().to_string()]), vec![0xff]))
        .collect();
    w.receive(&down(1, "", vec![upserts("items", broken)]))
        .await;
    w.exec(&format!(
        "UPDATE sync_rejections SET reason = '{}'",
        "r".repeat(150)
    ))
    .await
    .unwrap();
    let mut written = 0;
    for _ in 0..60 {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind("w".repeat(1 + next(500)))
            .execute(&w.pool)
            .await
            .unwrap();
        written += 1;
    }
    let (mut rows, mut rejected) = (0, 0);
    for round in 0..200 {
        let Some(up) = w.up(0, round % 3 == 0).await else {
            break;
        };
        assert!(
            up.encoded_len() <= limits.bytes,
            "{} bytes, over {}",
            up.encoded_len(),
            limits.bytes
        );
        rows += up.tables.iter().map(|t| t.upserts.len()).sum::<usize>();
        rejected += up.rejected.len();
    }
    assert_eq!((rows, rejected), (written, 40));
}

/// The tables the suite runs on are their rows, column for column.
#[sqlx::test(migrations = false)]
async fn the_suites_tables_are_their_rows(pool: SqlitePool) {
    let pool = settled(pool).await;
    sqlx::raw_sql(TABLES).execute(&pool).await.unwrap();
    let codecs = codecs();
    let tables: Vec<&crate::row::Table> = codecs.iter().map(|c| &c.table).collect();
    let mut conn = pool.acquire().await.unwrap();
    crate::row::parity(&mut conn, &tables)
        .await
        .expect("every table its row");
}

/// A table that is not its row is refused, with every way it is not: a
/// column the row lacks, a field the table lacks, a nullability, a type, a
/// primary key.
#[sqlx::test(migrations = false)]
async fn a_table_that_is_not_its_row_is_refused_with_every_difference(pool: SqlitePool) {
    let pool = settled(pool).await;
    sqlx::raw_sql(
        "CREATE TABLE events (id BLOB NOT NULL, what BLOB, extra TEXT, PRIMARY KEY (id, extra))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let table = crate::row::Table::of::<Event>();
    let mut conn = pool.acquire().await.unwrap();
    let why = crate::row::parity(&mut conn, &[&table])
        .await
        .expect_err("refused")
        .to_string();
    for difference in [
        "`extra` is not a field of the row",
        "`what` is nullable in the table and no Option in the row",
        "`what` is BLOB in the table, which its field does not decode",
        "the primary key is [\"extra\", \"id\"], and the row's key [\"id\"]",
    ] {
        assert!(why.contains(difference), "{difference} — in: {why}");
    }
    sqlx::raw_sql("DROP TABLE events; CREATE TABLE events (id BLOB PRIMARY KEY NOT NULL)")
        .execute(&mut *conn)
        .await
        .unwrap();
    let why = crate::row::parity(&mut conn, &[&table])
        .await
        .expect_err("refused")
        .to_string();
    assert!(
        why.contains("the field `what` is no column of the table"),
        "{why}"
    );
}

/// Rows by key are every one the table holds, a retired row among them.
#[sqlx::test(migrations = false)]
async fn rows_by_key_include_the_retired(pool: SqlitePool) {
    let w = world(pool).await;
    let [kept, retired, aisle] = ids();
    let shelf = Shelf {
        aisle,
        slot: 4,
        label: "four".into(),
        revision: 1,
    };
    w.receive(&down(
        1,
        "",
        vec![
            upserts("items", vec![item(kept, "kept"), item(retired, "retired")]),
            upserts(
                "shelves",
                vec![(key(&[&aisle.to_string(), "4"]), json(&shelf))],
            ),
        ],
    ))
    .await;
    sqlx::query("INSERT INTO receipts (item_id) VALUES ($1)")
        .bind(retired)
        .execute(&w.pool)
        .await
        .unwrap();
    w.receive(&down(
        2,
        "",
        vec![deletes("items", vec![key(&[&retired.to_string()])])],
    ))
    .await;
    let mut conn = w.pool.acquire().await.unwrap();
    let both = [
        vec![crate::row::KeyPart::Uuid(kept)],
        vec![crate::row::KeyPart::Uuid(retired)],
    ];
    let items = crate::row::get_by_keys::<crate::fixtures::Item>(&mut conn, &both)
        .await
        .unwrap();
    let mut names: Vec<_> = items.iter().map(|i| i.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["kept", "retired"]);
    assert_eq!(
        w.texts("SELECT name FROM items WHERE retired_at IS NULL")
            .await,
        ["kept"]
    );
    let got = crate::row::get_by_keys::<Shelf>(
        &mut conn,
        &[vec![
            crate::row::KeyPart::Uuid(aisle),
            crate::row::KeyPart::Int(4),
        ]],
    )
    .await
    .unwrap();
    assert_eq!(got, [shelf]);
}

// ---------------------------------------------------------------------------
// The database the engine runs against.

async fn live_triggers(conn: &mut sqlx::SqliteConnection) -> Vec<(String, String)> {
    sqlx::query_as("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' ORDER BY name")
        .fetch_all(conn)
        .await
        .unwrap()
}

/// A host's migration prints the triggers again whenever a table changes, so
/// the script replaces what is there rather than failing on it.
#[sqlx::test(migrations = false)]
async fn the_triggers_script_runs_again_over_what_it_wrote(pool: SqlitePool) {
    let w = world(pool).await;
    let mut conn = w.pool.acquire().await.unwrap();
    let script = triggers(&codecs()).unwrap();
    let before = live_triggers(&mut conn).await;

    sqlx::raw_sql(&script)
        .execute(&mut *conn)
        .await
        .expect("a second run");
    sqlx::raw_sql(&script)
        .execute(&mut *conn)
        .await
        .expect("a third run");
    assert_eq!(live_triggers(&mut conn).await, before);

    sqlx::raw_sql("ALTER TABLE readings ADD COLUMN later TEXT")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::raw_sql(&script)
        .execute(&mut *conn)
        .await
        .expect("after a column is added");
    assert_eq!(live_triggers(&mut conn).await, before);
}

/// The engine's triggers — known by their name — are checked as they are:
/// one that differs, one missing, and one left from a table that no longer
/// travels are each refused; installing puts them right, in one
/// transaction.
#[sqlx::test(migrations = false)]
async fn only_the_engines_own_triggers_pass_the_check(pool: SqlitePool) {
    let w = world(pool).await;
    let mut conn = w.pool.acquire().await.unwrap();
    check(&mut conn, &codecs()).await.expect("as installed");
    let script = triggers(&codecs()).unwrap();
    assert!(script.contains("sync_note_readings_update"));

    let cases = [
        (
            "DROP TRIGGER sync_note_readings_update; CREATE TRIGGER sync_note_readings_update \
             AFTER UPDATE ON readings BEGIN INSERT INTO sync_notes (relation, row_key) VALUES ('readings', NEW.id); END",
            "the trigger `sync_note_readings_update` is not the one replica::triggers writes",
        ),
        (
            "DROP TRIGGER sync_note_events_delete",
            "the trigger `sync_note_events_delete` is missing",
        ),
        (
            "CREATE TRIGGER sync_refuse_gone_insert AFTER INSERT ON receipts BEGIN SELECT 1; END",
            "the trigger `sync_refuse_gone_insert` is not one of the engine's",
        ),
        (
            "CREATE TRIGGER sync_note_items_insert AFTER INSERT ON items BEGIN SELECT 1; END",
            "the trigger `sync_note_items_insert` is not one of the engine's",
        ),
    ];
    for (case, why) in cases {
        sqlx::raw_sql(case).execute(&mut *conn).await.unwrap();
        match check(&mut conn, &codecs()).await {
            Err(Error::Misuse(refused)) => assert!(refused.contains(why), "{case}: {refused}"),
            other => panic!("{case}: {other:?}"),
        }
        install(&mut conn, &codecs()).await.expect("put right");
    }

    // A host's own trigger may be named as it likes, and read what it likes
    // of the engine's: the check and install leave it.
    sqlx::raw_sql(
        "CREATE TRIGGER sync_audit AFTER INSERT ON receipts \
         WHEN NOT EXISTS (SELECT 1 FROM sync_applying) BEGIN SELECT 1; END",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    check(&mut conn, &codecs())
        .await
        .expect("a host's trigger is the host's");
    install(&mut conn, &codecs())
        .await
        .expect("installed again");
    let audit: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE name = 'sync_audit'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(audit, 1, "the host's own trigger stays");
}

/// A connection the engine cannot keep its word on is refused, naming the
/// setting: commits that are not durable, a journal that cannot roll back,
/// triggers that miss what a conflict replaces.
#[sqlx::test(migrations = false)]
async fn a_connection_the_engine_cannot_keep_its_word_on_is_refused(pool: SqlitePool) {
    let w = world(pool).await;
    for (set, why) in [
        ("PRAGMA synchronous = NORMAL", "`synchronous` below FULL"),
        (
            "PRAGMA journal_mode = MEMORY",
            "`journal_mode` OFF or MEMORY",
        ),
        ("PRAGMA journal_mode = OFF", "`journal_mode` OFF or MEMORY"),
        (
            "PRAGMA recursive_triggers = OFF",
            "`recursive_triggers` off",
        ),
    ] {
        let mut conn = w.pool.acquire().await.unwrap();
        sqlx::raw_sql(set).execute(&mut *conn).await.unwrap();
        match check(&mut conn, &codecs()).await {
            Err(Error::Misuse(refused)) => assert!(refused.contains(why), "{set}: {refused}"),
            other => panic!("{set}: {other:?}"),
        }
        conn.detach();
    }
}

/// Each released step of the engine's tables is as it was released, and
/// brings a database to its version: a step is never edited, a later
/// version is a step of its own.
#[sqlx::test(migrations = false)]
async fn every_step_of_the_engines_tables_is_as_released(pool: SqlitePool) {
    let pool = settled(pool).await;
    let released: [u64; crate::REPLICA_SCHEMA_VERSION as usize] = [
        0xe5dd_b8ea_c465_953a,
        0x3663_5d6b_eb53_4f77,
        0x67ab_c07e_2400_1fc0,
        0x7d32_fe37_f7b3_87aa,
        0x9667_d7f0_2dd1_8295,
        0xdd29_0c03_aadd_1433,
    ];
    let fnv = |text: &str| {
        text.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        })
    };
    let mut conn = pool.acquire().await.unwrap();
    for (version, pinned) in (1..=crate::REPLICA_SCHEMA_VERSION).zip(released) {
        let step = migration(version).expect("a released step");
        assert_eq!(
            fnv(&step),
            pinned,
            "step {version} was edited: {:#x}",
            fnv(&step)
        );
        sqlx::raw_sql(&step).execute(&mut *conn).await.unwrap();
        assert_eq!(schema_version(&mut conn).await.unwrap(), version);
    }
    assert_eq!(migration(0), None);
    assert_eq!(migration(crate::REPLICA_SCHEMA_VERSION + 1), None);
    sqlx::raw_sql(TABLES).execute(&mut *conn).await.unwrap();
    install(&mut conn, &codecs())
        .await
        .expect("nothing left to migrate");
}

/// A database of version 4 is brought up with its notes as they were: one
/// sent longer than `resend_after` ago goes again, one sent since waits, and
/// the first copy of a resend is remembered.
#[sqlx::test(migrations = false)]
async fn a_replica_of_version_4_resends_as_before(pool: SqlitePool) {
    let pool = settled(pool).await;
    let mut conn = pool.acquire().await.unwrap();
    for step in 1..=4 {
        let step = migration(step).expect("a released step");
        sqlx::raw_sql(&step).execute(&mut *conn).await.unwrap();
    }
    sqlx::raw_sql(TABLES).execute(&mut *conn).await.unwrap();
    let (old, recent) = (Uuid::now_v7(), Uuid::now_v7());
    for (id, upload, at) in [
        (old, 7, "'2000-01-01T00:00:00.000Z'"),
        (recent, 8, "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"),
    ] {
        sqlx::raw_sql(&format!(
            "INSERT INTO events (id, what) VALUES (x'{0}', 'x'); \
             INSERT INTO sync_notes (relation, row_key, upload, sent, sent_at) \
             VALUES ('events', '{id}', {upload}, 1, {at})",
            id.simple()
        ))
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    install(&mut conn, &codecs()).await.expect("upgraded");
    let lanes = Settings::default().lanes;
    let outgoing = outbox(
        &mut conn,
        &codecs(),
        &lanes,
        0,
        &Outbox::default(),
        None,
        &Turn::default(),
    )
    .await
    .unwrap()
    .expect("the old one");
    let sent: Vec<String> = outgoing.up.tables[0]
        .keys
        .iter()
        .map(|k| k.parts.join("|"))
        .collect();
    assert_eq!(sent, [old.to_string()], "the one sent long ago, alone");
    let prior: Option<i64> =
        sqlx::query_scalar("SELECT prior_upload FROM sync_notes WHERE row_key = $1")
            .bind(old.to_string())
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(prior, Some(7), "its first copy's answer still counts");
}

/// A database of version 2 is brought up keeping its notes, each stamped
/// as the step runs; a note made after is stamped as it is made, and a note
/// written again keeps the time it was first made.
#[sqlx::test(migrations = false)]
async fn a_replica_of_version_2_stamps_the_notes_it_has(pool: SqlitePool) {
    let pool = settled(pool).await;
    let mut conn = pool.acquire().await.unwrap();
    for step in 1..=2 {
        let step = migration(step).expect("a released step");
        sqlx::raw_sql(&step).execute(&mut *conn).await.unwrap();
    }
    sqlx::raw_sql(TABLES).execute(&mut *conn).await.unwrap();
    sqlx::raw_sql("INSERT INTO sync_notes (relation, row_key) VALUES ('events', 'before')")
        .execute(&mut *conn)
        .await
        .unwrap();
    install(&mut conn, &codecs()).await.expect("upgraded");
    assert_eq!(
        schema_version(&mut conn).await.unwrap(),
        crate::REPLICA_SCHEMA_VERSION
    );
    let noted = |key: &'static str| {
        sqlx::query_scalar::<_, Option<i64>>("SELECT noted_at FROM sync_notes WHERE row_key = $1")
            .bind(key)
    };
    let clock = chrono::Utc::now().timestamp_millis();
    let before = noted("before").fetch_one(&mut *conn).await.unwrap();
    assert!(
        before.is_some_and(|at| (clock - at).abs() < 60_000),
        "{before:?}"
    );
    sqlx::raw_sql(
        "INSERT INTO sync_notes (relation, row_key) VALUES ('events', 'after'); \
         UPDATE sync_notes SET noted_at = 1 WHERE row_key = 'before'; \
         INSERT INTO sync_notes (relation, row_key) VALUES ('events', 'before') \
             ON CONFLICT (relation, row_key) DO UPDATE SET writes = writes + 1",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let after = noted("after").fetch_one(&mut *conn).await.unwrap();
    assert!(
        after.is_some_and(|at| (clock - at).abs() < 60_000),
        "{after:?}"
    );
    assert_eq!(
        noted("before").fetch_one(&mut *conn).await.unwrap(),
        Some(1)
    );
}

/// The backlog says how long ago each table's oldest row was written, as an
/// age: of a row noted five minutes ago, five minutes; of one noted "in the
/// future", by a clock set back since, the least age there is.
#[sqlx::test(migrations = false)]
async fn the_backlog_says_how_long_its_oldest_row_has_waited(pool: SqlitePool) {
    let settings = Settings {
        lanes: vec![Lane::new("main", &[]), Lane::new("fast", &["events"])],
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    events(&w, &["waited"]).await;
    w.exec(
        "UPDATE sync_notes SET noted_at = \
             CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) - 300000",
    )
    .await
    .unwrap();
    let up = w.up(0, false).await.expect("the backlog");
    let age = up.backlog.expect("said").tables[0].oldest_ms;
    assert!((300_000..360_000).contains(&age), "{age}");

    w.exec("DELETE FROM sync_backlog; UPDATE sync_notes SET noted_at = 32503680000000")
        .await
        .unwrap();
    let up = w.up(0, false).await.expect("the backlog");
    assert_eq!(up.backlog.expect("said").tables[0].oldest_ms, 1);
}

/// A row written again after its upload was made goes up again, and has
/// waited since that upload, not since it was first written: a row written
/// over and over, upload after upload, is never taken for one that waits.
#[sqlx::test(migrations = false)]
async fn a_row_written_again_after_its_upload_waits_since_that_upload(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec("DELETE FROM sync_notes").await.unwrap();
    events(&w, &["first"]).await;
    let oldest = |w: &World| {
        let pool = w.pool.clone();
        async move {
            let mut conn = pool.acquire().await.unwrap();
            let progress = progress(&mut conn).await.unwrap();
            progress[0].oldest_at.expect("stamped")
        }
    };
    for round in 0..3 {
        // Noted ten minutes ago, as far as the note can tell.
        w.exec(
            "UPDATE sync_notes SET noted_at = \
                 CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) - 600000",
        )
        .await
        .unwrap();
        let up = w.up(0, false).await.expect("the row");
        assert_eq!(up.tables[0].upserts.len(), 1, "round {round}");
        // Written again, as a host's trigger notes it.
        w.exec("UPDATE sync_notes SET writes = writes + 1")
            .await
            .unwrap();
        w.receive(
            &Body::Filed(Filed {
                uploads: up.uploads.clone(),
            })
            .encoded(),
        )
        .await;
        let waited = chrono::Utc::now() - oldest(&w).await;
        assert!(
            waited < chrono::TimeDelta::seconds(60),
            "round {round}: waited {waited}"
        );
    }
}

/// A database whose engine tables are of another version is refused, with
/// what brings it to this build's: an install for one behind, never for one
/// a later build wrote.
#[sqlx::test(migrations = false)]
async fn a_database_of_another_version_is_refused_with_the_way_forward(pool: SqlitePool) {
    let pool = settled(pool).await;
    let mut conn = pool.acquire().await.unwrap();
    sqlx::raw_sql(TABLES).execute(&mut *conn).await.unwrap();
    let Err(Error::Misuse(why)) = check(&mut conn, &codecs()).await else {
        panic!("a database without the engine passed the check");
    };
    assert!(
        why.contains("replica::install") && why.contains("migration"),
        "{why}"
    );

    install(&mut conn, &codecs()).await.expect("installed");
    sqlx::raw_sql("UPDATE sync_version SET version = version + 1")
        .execute(&mut *conn)
        .await
        .unwrap();
    let Err(Error::Misuse(why)) = check(&mut conn, &codecs()).await else {
        panic!("a later build's database passed the check");
    };
    assert!(
        why.contains("later build") && !why.contains("install"),
        "{why}"
    );
}

/// An install that fails leaves nothing behind: the engine's tables and
/// triggers go in together, or not at all.
#[sqlx::test(migrations = false)]
async fn an_install_that_fails_leaves_nothing_half_done(pool: SqlitePool) {
    let pool = settled(pool).await;
    let mut conn = pool.acquire().await.unwrap();
    // `tasks` is missing: its triggers cannot be created.
    sqlx::raw_sql(&TABLES.replace("CREATE TABLE tasks", "CREATE TABLE not_tasks"))
        .execute(&mut *conn)
        .await
        .unwrap();
    match install(&mut conn, &codecs()).await {
        Err(Error::Database(e)) => assert!(e.to_string().contains("no such table"), "{e}"),
        other => panic!("{other:?}"),
    }
    let left: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE name LIKE 'sync%'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(left, 0);
}

/// Lanes a replica cannot send up with are refused before it runs.
#[test]
fn lanes_that_would_strand_a_write_are_refused() {
    let lane = |name, tables| Lane { name, tables };
    let refused: [&[Lane]; 5] = [
        &[],
        &[lane("a", &[]), lane("b", &[])],
        &[lane("a", &["events"]), lane("b", &["events"])],
        &[lane("main", &[]), lane("a", &["items"])],
        &[lane("a", &["events"])],
    ];
    for lanes in refused {
        assert!(check_settings(&codecs(), lanes).is_err(), "{lanes:?}");
    }
    let fine = [lane("main", &[]), lane("fast", &["readings"])];
    check_settings(&codecs(), &fine).unwrap();
    let every_table_named = [lane("a", &["tasks", "readings"]), lane("b", &["events"])];
    check_settings(&codecs(), &every_table_named).unwrap();
}

/// A table that travels as JSON keeps a 64-bit integer exact for a replica
/// that reads numbers as doubles, and names columns as the table does.
#[test]
fn a_json_row_carries_its_columns_by_name_and_big_integers_as_text() {
    let shelf = Shelf {
        aisle: Uuid::nil(),
        slot: i64::MAX,
        label: "x".into(),
        revision: (1 << 53) + 1,
    };
    let row: serde_json::Value = serde_json::from_slice(&json(&shelf)).unwrap();
    assert_eq!(row["slot"], serde_json::json!(i64::MAX.to_string()));
    assert_eq!(row["revision"], serde_json::json!("9007199254740993"));
    let event: serde_json::Value = serde_json::from_slice(&json(&Event {
        id: Uuid::nil(),
        what: "w".into(),
    }))
    .unwrap();
    assert_eq!(event, serde_json::json!({"id": Uuid::nil(), "what": "w"}));
}

/// A host spawns what a replica runs, so its futures are `Send` — which one
/// statement holding a borrow across an await quietly stops them being.
#[sqlx::test(migrations = false)]
async fn what_a_host_spawns_can_be_spawned(pool: SqlitePool) {
    let pool = settled(pool).await;
    fn spawnable<T: Send>(_: T) {}
    let w = world(pool).await;
    spawnable(w.replica.receive(&[]));
    spawnable(w.replica.send_lane(0, true));
    spawnable(w.replica.run(std::future::pending()));
    spawnable(Replica::new(
        w.pool.clone(),
        codecs(),
        w.me,
        w.uplink.clone(),
        Settings::default(),
    ));
    let mut conn = w.pool.acquire().await.unwrap();
    spawnable(receive(
        &mut conn,
        &codecs(),
        &[],
        &Limits::default(),
        &Care::default(),
    ));
    let settings = Outbox::default();
    spawnable(outbox(
        &mut conn,
        &codecs(),
        &Settings::default().lanes,
        0,
        &settings,
        None,
        &Turn::default(),
    ));
    spawnable(install(&mut conn, &codecs()));
}

/// A mapping's failure says why, as text and as debug output.
#[test]
fn a_mapping_that_fails_says_why() {
    let failed = crate::wire::MapError::new("no such colour");
    assert_eq!(failed.to_string(), "no such colour");
    assert_eq!(format!("{failed:?}"), "MapError(\"no such colour\")");
}

/// A send the server has not answered goes again once `resend_after` has
/// passed, to the millisecond: not before, however short it is.
#[sqlx::test(migrations = false)]
async fn an_unanswered_send_goes_again_after_its_wait_and_not_before(pool: SqlitePool) {
    let settings = Settings {
        outbox: Outbox {
            resend_after: std::time::Duration::from_millis(400),
            ..Outbox::default()
        },
        ..Settings::default()
    };
    let w = world_with(pool, settings).await;
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'once')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    let rows = |up: Option<Up>| up.map_or(0, |up| up.tables.len());
    assert_eq!(rows(w.up(0, false).await), 1);
    assert_eq!(rows(w.up(0, false).await), 0, "not yet");
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(rows(w.up(0, false).await), 1, "unanswered, again");
}

/// Of two-way rows let go of with their edits on the way, the one the
/// database will not retire is rejected and kept as it is, and only the
/// other waits, retired, to be let go of once filed.
#[sqlx::test(migrations = false)]
async fn a_two_way_row_that_cannot_be_held_for_its_edit_is_rejected_alone(pool: SqlitePool) {
    let w = world(pool).await;
    let [stuck, held] = ids();
    let task = |id: Uuid, title: &str| {
        let row = Task {
            id,
            title: title.into(),
            done: false,
            updated_at: at(0),
        };
        (key(&[&id.to_string()]), json(&row))
    };
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "tasks",
            vec![task(stuck, "stuck"), task(held, "held")],
        )],
    ))
    .await;
    w.exec(
        "CREATE TRIGGER unretired BEFORE UPDATE OF retired_at ON tasks WHEN OLD.title = 'stuck' \
         BEGIN SELECT RAISE(ABORT, 'not this one'); END;
         UPDATE tasks SET done = 1;",
    )
    .await
    .unwrap();
    let up = w.up(0, false).await.expect("the edits");
    w.receive(&down(
        2,
        "",
        vec![deletes(
            "tasks",
            vec![key(&[&stuck.to_string()]), key(&[&held.to_string()])],
        )],
    ))
    .await;
    assert_eq!(w.rejected().await, [format!("tasks {stuck}")]);
    assert_eq!(
        w.texts("SELECT row_key FROM sync_leaving").await,
        [held.to_string()]
    );
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    assert_eq!(
        w.texts("SELECT title FROM tasks").await,
        ["stuck"],
        "the held one let go of once filed"
    );
}

/// A row whose refusal rolls the whole message back is found by applying it
/// again, so a message of many costs one rerun for each: five hundred of five
/// hundred and five are all refused, and the message applied, in seconds.
#[sqlx::test(migrations = false)]
async fn five_hundred_rows_that_each_roll_the_message_back_are_all_refused(pool: SqlitePool) {
    let w = world_with(pool, roomy()).await;
    w.exec(
        "CREATE TRIGGER doomed BEFORE INSERT ON items WHEN NEW.name = 'doom' \
         BEGIN SELECT RAISE(ROLLBACK, 'doomed'); END",
    )
    .await
    .unwrap();
    let rows: Vec<_> = (0..505u128)
        .map(|n| {
            item(
                Uuid::from_u128(n + 1),
                if n % 101 < 100 { "doom" } else { "fine" },
            )
        })
        .collect();
    let started = std::time::Instant::now();
    w.receive(&down(1, "", vec![upserts("items", rows)])).await;
    assert_eq!(w.items().await.len(), 5);
    assert_eq!(w.rejected().await.len(), 500);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(60),
        "{:?}",
        started.elapsed()
    );
}

/// A row held retired for its edits, that the database then refuses to let
/// go of once they are filed, is not stuck without a word: it is rejected,
/// for the server to hear of and the operator to see.
#[sqlx::test(migrations = false)]
async fn a_row_the_database_will_not_let_go_of_once_filed_is_rejected(pool: SqlitePool) {
    let w = world(pool).await;
    let [id] = ids();
    let row = Task {
        id,
        title: "held".into(),
        done: false,
        updated_at: at(0),
    };
    w.receive(&down(
        1,
        "",
        vec![upserts(
            "tasks",
            vec![(key(&[&id.to_string()]), json(&row))],
        )],
    ))
    .await;
    w.exec(
        "UPDATE tasks SET done = 1;
         CREATE TRIGGER stays BEFORE DELETE ON tasks BEGIN SELECT RAISE(ABORT, 'it stays'); END;",
    )
    .await
    .unwrap();
    let up = w.up(0, false).await.expect("the edit");
    w.receive(&down(
        2,
        "",
        vec![deletes("tasks", vec![key(&[&id.to_string()])])],
    ))
    .await;
    assert!(w.rejected().await.is_empty(), "held retired for its edit");
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    assert_eq!(w.rejected().await, [format!("tasks {id}")]);
    let up = w.up(0, false).await.expect("the rejection goes up");
    assert_eq!(up.rejected.len(), 1);
    assert_eq!(up.rejected[0].sequence, BASE + 2);
}

/// A full disk while a message is applied row by row — after a refusal
/// rolled it back — still fails the message, whole, rather than rejecting
/// the row it happened on.
#[sqlx::test(migrations = false)]
async fn a_disk_full_while_applying_row_by_row_fails_the_message(pool: SqlitePool) {
    let w = world_with(pool, roomy()).await;
    w.exec(
        "CREATE TRIGGER doomed BEFORE INSERT ON items WHEN NEW.name = 'doom' \
         BEGIN SELECT RAISE(ROLLBACK, 'doomed'); END",
    )
    .await
    .unwrap();
    let pages: i64 = w.count("PRAGMA page_count").await;
    let options = (*w.pool.connect_options())
        .clone()
        .pragma("max_page_count", (pages + 2).to_string());
    let full = SqlitePool::connect_with(options).await.unwrap();
    let cramped = Replica::new(full, codecs(), w.me, w.uplink.clone(), roomy())
        .await
        .unwrap();
    let mut rows: Vec<(WireKey, Vec<u8>)> = (0..2000)
        .map(|n| item(Uuid::now_v7(), &format!("{n:0>200}")))
        .collect();
    rows.insert(0, item(Uuid::now_v7(), "doom"));
    match cramped
        .receive(&down(1, "", vec![upserts("items", rows)]))
        .await
    {
        Err(e) => assert!(e.is_transient(), "{e}"),
        Ok(received) => panic!("applied on a full disk: {received:?}"),
    }
    assert_eq!(w.count("SELECT count(*) FROM items").await, 0);
    assert!(w.rejected().await.is_empty());
}

/// A table this build does not know is kept to report up to the cap, to
/// the byte, and not past it.
#[sqlx::test(migrations = false)]
async fn an_unknown_tables_name_and_key_are_kept_to_the_byte(pool: SqlitePool) {
    let w = world(pool).await;
    let at_cap = "t".repeat(TEXT_CAP);
    let past = "t".repeat(TEXT_CAP + 1);
    let keyed = |table: &str, key_text: String| Table {
        table: table.to_owned(),
        upserts: vec![vec![1]],
        keys: vec![key(&[&key_text])],
        ..Table::default()
    };
    w.receive(&down(
        1,
        "",
        vec![
            keyed(&at_cap, "k".into()),
            keyed(&past, "k".into()),
            keyed("u", "k".repeat(TEXT_CAP)),
            keyed("v", "k".repeat(TEXT_CAP + 1)),
        ],
    ))
    .await;
    assert_eq!(
        w.texts("SELECT table_name FROM sync_rejections ORDER BY 1")
            .await,
        [at_cap, "u".to_owned()]
    );
}

/// What the database fails with that is not its storage — a host's trigger
/// that reads a table there is not — refuses the rows it touched, not the
/// message: they are reported, and taken when the server sends them again
/// once a fix is deployed.
#[sqlx::test(migrations = false)]
async fn a_failure_that_is_not_the_storages_refuses_the_rows(pool: SqlitePool) {
    let w = world(pool).await;
    w.exec(
        "CREATE TRIGGER broken BEFORE INSERT ON items \
         BEGIN SELECT count(*) FROM no_such_table; END",
    )
    .await
    .unwrap();
    let id = Uuid::now_v7();
    w.receive(&down(1, "", vec![upserts("items", vec![item(id, "a")])]))
        .await;
    assert_eq!(w.rejected().await, [format!("items {id}")]);
    w.exec("DROP TRIGGER broken").await.unwrap();
    w.receive(&down(2, "", vec![upserts("items", vec![item(id, "a")])]))
        .await;
    assert_eq!(w.items().await, ["a"]);
    assert!(w.rejected().await.is_empty());
}

/// A table takes a replica's deletes only when keyed by it — alone or with
/// other columns — and history does not.
#[test]
fn a_table_takes_deletes_only_when_keyed_by_its_replica() {
    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, crate::Row,
    )]
    #[row(
        table = "beacons",
        mirror = "record",
        key = "replica_id",
        origin = "replica_id"
    )]
    struct Beacon {
        replica_id: Uuid,
        #[row(version)]
        seen: i64,
    }
    assert!(Codec::<()>::json::<Beacon>(None).takes_deletes());
    assert!(Codec::<()>::json::<Reading>(None).takes_deletes());
    assert!(!Codec::<()>::json::<Event>(None).takes_deletes());
}

#[path = "replica_evict_tests.rs"]
mod evict_tests;

#[cfg(test)]
#[path = "replica_walk_tests.rs"]
mod walk;

/// A replica left at its defaults never builds an upload a server left at
/// its own drops as beyond its limits: both take the one default.
#[test]
fn a_replicas_default_limits_are_the_servers() {
    assert_eq!(Outbox::default().limits, Limits::default());
}

#[path = "replica_wish_tests.rs"]
mod wishes;

#[path = "replica_status_tests.rs"]
mod status_of;

/// What the replica applied, what it refused and the version of each
/// table's mapping go on its main lane together only while they fit the
/// transport: the versions, said with the next message — the last applied
/// with them, again — wait rather than make one larger than it takes.
#[sqlx::test(migrations = false)]
async fn the_versions_go_only_where_they_fit(pool: SqlitePool) {
    let bytes = ENVELOPE_ROOM + 1;
    let mut said = (0, 0);
    for refused in 40..80 {
        let settings = Settings {
            outbox: Outbox {
                limits: Limits::new(500, bytes).unwrap(),
                ..Outbox::default()
            },
            ..Settings::default()
        };
        // A database of its own for each.
        let file = std::env::temp_dir().join(format!("magic_sync_versions_{}.db", Uuid::now_v7()));
        let pool = SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&file)
                .create_if_missing(true),
        )
        .await
        .expect("a database");
        // Versions of a long label, which the room kept for what was
        // applied does not cover.
        const LONG: &str = "a version whose label is longer than the room a message keeps \
                            for the last message applied, so that a message full of what the \
                            replica refused has no room left for it";
        let codecs = codecs().into_iter().map(|c| c.version(LONG)).collect();
        let w = world_of(pool, TABLES, settings, codecs).await;
        let broken: Vec<(WireKey, Vec<u8>)> = (0..refused)
            .map(|_| (key(&[&Uuid::now_v7().to_string()]), vec![0xff]))
            .collect();
        w.receive(&down(1, "", vec![upserts("items", broken)]))
            .await;
        while let Some(up) = w.up(0, false).await {
            assert!(
                up.encoded_len() <= bytes,
                "{} bytes in a message of {bytes}: {} refused, {} versions",
                up.encoded_len(),
                up.rejected.len(),
                up.versions.len()
            );
            if up.sequence > 0 {
                if up.versions.is_empty() {
                    said.0 += 1;
                    // Left to the next, which says the last applied again
                    // with them.
                    let next = loop {
                        let next = w.up(0, false).await.expect("the versions, still to say");
                        if next.sequence > 0 {
                            break next;
                        }
                    };
                    assert_eq!(next.sequence, up.sequence);
                    assert!(!next.versions.is_empty(), "said with the next");
                } else {
                    said.1 += 1;
                }
                break;
            }
        }
        drop(w);
        let _ = std::fs::remove_file(&file);
    }
    assert!(said.0 > 0 && said.1 > 0, "with and without room: {said:?}");
    drop(pool);
}

/// A replica started again — of a build that maps a table otherwise —
/// says its last applied again with its first message, and with it how it
/// maps each table, though nothing new came: the server learns of the
/// build at once, not with the next message it sends.
#[sqlx::test(migrations = false)]
async fn a_replica_started_again_says_its_versions_at_once(pool: SqlitePool) {
    let w = world(pool).await;
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(Uuid::now_v7(), "one")])],
    ))
    .await;
    let first = w.up(0, false).await.expect("what it applied");
    assert!(first.sequence > 0);
    assert!(w.up(0, false).await.is_none(), "nothing new to say");
    let codecs: Vec<Codec<()>> = codecs().into_iter().map(|c| c.version("2")).collect();
    let again = Replica::new(
        w.pool.clone(),
        codecs,
        w.me,
        w.uplink.clone(),
        Settings::default(),
    )
    .await
    .expect("started again");
    again.send_lane(0, false).await.expect("sent");
    let up = w
        .uplink
        .taken()
        .pop()
        .map(|(_, up)| up)
        .expect("said at once");
    assert_eq!(up.sequence, first.sequence, "its last applied, again");
    assert!(
        !up.versions.is_empty() && up.versions.iter().all(|v| v.version == "2"),
        "{:?}",
        up.versions
    );
}

/// Versions that do not fit even a message carrying nothing but the last
/// applied never will: the last applied is told without them, once, rather
/// than said again and again.
#[sqlx::test(migrations = false)]
async fn versions_that_never_fit_do_not_hold_back_the_last_applied(pool: SqlitePool) {
    // A label long enough that a message of the last applied and the
    // versions is larger than the least limit a transport may have.
    let long: &'static str = Box::leak("v".repeat(ENVELOPE_ROOM).into_boxed_str());
    let codecs = || -> Vec<Codec<()>> { codecs().into_iter().map(|c| c.version(long)).collect() };
    // The size of a message of the last applied and the versions.
    let w = world_of(pool, TABLES, Settings::default(), codecs()).await;
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(Uuid::now_v7(), "one")])],
    ))
    .await;
    let whole = w.up(0, false).await.expect("what it applied").encoded_len();
    drop(w);
    for bytes in whole.saturating_sub(40)..whole + 40 {
        let settings = Settings {
            outbox: Outbox {
                limits: Limits::new(500, bytes.max(ENVELOPE_ROOM + 1)).unwrap(),
                ..Outbox::default()
            },
            ..Settings::default()
        };
        let file = std::env::temp_dir().join(format!("magic_sync_versions_{}.db", Uuid::now_v7()));
        let pool = SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&file)
                .create_if_missing(true),
        )
        .await
        .expect("a database");
        let w = world_of(pool, TABLES, settings, codecs()).await;
        w.receive(&down(
            1,
            "",
            vec![upserts("items", vec![item(Uuid::now_v7(), "one")])],
        ))
        .await;
        let mut said = 0;
        while let Some(up) = w.up(0, false).await {
            if up.sequence > 0 {
                said += 1;
            }
            assert!(
                said <= 2,
                "a limit of {bytes}: the last applied said again and again"
            );
        }
        drop(w);
        let _ = std::fs::remove_file(&file);
    }
}

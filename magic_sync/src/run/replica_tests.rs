//! A replica as a host runs it: a message received is committed and the
//! server hears of it without a line of loop in the test; what the uplink
//! refuses for a while goes again.

use super::*;
use crate::conformance::{codecs, settled, Uplinked};
use crate::envelope::{self, Body, Down, Key as WireKey, Table};
use crate::fixtures::ItemRow;
use prost::Message as _;
use tokio::time::Instant;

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
";

async fn pool(pool: SqlitePool) -> SqlitePool {
    let pool = settled(pool).await;
    sqlx::raw_sql(TABLES).execute(&pool).await.unwrap();
    replica::install(&mut pool.acquire().await.unwrap(), &codecs())
        .await
        .unwrap();
    pool
}

/// Message `sequence` of the snapshot `s`, following `previous` — or, after
/// none, beginning it.
fn rows(sequence: u64, previous: u64, name: &str) -> Vec<u8> {
    let id = Uuid::now_v7();
    Body::Down(Down {
        tables: vec![Table {
            table: "items".to_owned(),
            upserts: vec![ItemRow {
                id: id.to_string(),
                partition_id: Uuid::nil().to_string(),
                name: name.to_owned(),
            }
            .encode_to_vec()],
            keys: vec![WireKey {
                parts: vec![id.to_string()],
            }],
            ..Table::default()
        }],
        sequence,
        previous,
        snapshot_id: Uuid::from_u128(5).to_string(),
        epoch: Uuid::nil().to_string(),
        nonce: crate::conformance::nonce_of(sequence),
        previous_nonce: if previous == 0 {
            0
        } else {
            crate::conformance::nonce_of(previous)
        },
        mac: crate::conformance::SEAL.to_vec(),
    })
    .encoded()
}

fn settings() -> Settings {
    Settings {
        idle: Duration::from_millis(10),
        backoff: crate::run::Backoff::new(Duration::from_millis(10), Duration::from_millis(20)),
        ..Settings::default()
    }
}

/// Runs `replica` until `done` holds, or fails after five seconds.
async fn until<I: Identity, U: Uplink>(replica: &Replica<(), I, U>, done: impl Fn() -> bool) {
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let run = replica.run(async move {
        let _ = stopped.wait_for(|stop| *stop).await;
    });
    let check = async {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline, "not done within five seconds");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.send(true).unwrap();
    };
    tokio::join!(run, check);
}

fn acknowledged(uplink: &Uplinked) -> Vec<u64> {
    uplink
        .sent
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, up)| up.sequence > 0)
        .map(|(_, _, up)| up.sequence)
        .collect()
}

#[sqlx::test(migrations = false)]
async fn what_the_replica_applied_reaches_the_server_even_through_an_outage(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let me = Uuid::now_v7();
    let uplink = Uplinked::default();
    let replica = Replica::new(pool.clone(), codecs(), me, uplink.clone(), settings())
        .await
        .unwrap();

    let received = replica.receive(&rows(4, 0, "four")).await.unwrap();
    assert!(matches!(received, Received::Applied(_)));
    let names: Vec<String> = sqlx::query_scalar("SELECT name FROM items")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(names, ["four"], "committed before it returns");

    *uplink.refusing.lock().unwrap() = Some(true);
    replica.receive(&rows(5, 4, "five")).await.unwrap();
    let outage = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        *uplink.refusing.lock().unwrap() = None;
    };
    let (_, ()) = tokio::join!(outage, until(&replica, || acknowledged(&uplink) == [5]));
    assert!(uplink
        .sent
        .lock()
        .unwrap()
        .iter()
        .all(|(r, lane, up)| *r == me && *lane == "main" && up.protocol == envelope::PROTOCOL));
}

/// A replica that does not know which one it is yet sends nothing up.
#[sqlx::test(migrations = false)]
async fn nothing_goes_up_until_the_replica_knows_who_it_is(pool_: SqlitePool) {
    struct Nobody;
    impl Identity for Nobody {
        async fn id(&self, _conn: &mut Conn) -> Result<Option<Uuid>, Error> {
            Ok(None)
        }
    }
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let replica = Replica::new(pool, codecs(), Nobody, uplink.clone(), settings())
        .await
        .unwrap();
    replica.receive(&rows(1, 0, "one")).await.unwrap();
    assert!(!replica.send_lane(0, true).await.unwrap().message);
    assert!(uplink.sent.lock().unwrap().is_empty());
}

/// A replica refuses to start over a database it cannot run against.
#[sqlx::test(migrations = false)]
async fn a_replica_does_not_start_over_a_database_it_cannot_run_against(pool: SqlitePool) {
    sqlx::raw_sql(TABLES).execute(&pool).await.unwrap();
    let refused = Replica::new(pool, codecs(), Uuid::nil(), Uplinked::default(), settings()).await;
    match refused {
        Err(Error::Misuse(why)) => assert!(why.contains("tables are version 0"), "{why}"),
        Err(e) => panic!("refused for another reason: {e}"),
        Ok(_) => panic!("started"),
    }
}

/// Settings a replica cannot run with are refused when it is built: a wait
/// of nothing, which would spin or say the same thing without end; a
/// keepalive the server would take for none, or one the replica would sleep
/// past; and two lanes of one name.
#[sqlx::test(migrations = false)]
async fn a_replica_refuses_settings_it_cannot_run_with(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let mut cases: Vec<(&str, Settings)> = Vec::new();
    for (what, set) in [
        (
            "idle",
            (|s: &mut Settings| s.idle = Duration::ZERO) as fn(&mut Settings),
        ),
        ("digests_first", |s| s.digests_first = Duration::ZERO),
        ("digests_every", |s| s.digests_every = Duration::ZERO),
        ("outbox.resend_after", |s| {
            s.outbox.resend_after = Duration::ZERO
        }),
        ("outbox.keepalive_every", |s| {
            s.outbox.keepalive_every = Duration::ZERO
        }),
        ("over a day", |s| {
            s.outbox.keepalive_every = Duration::from_secs(24 * 60 * 60 + 1)
        }),
        ("`idle` is not under", |s| s.idle = s.outbox.keepalive_every),
    ] {
        let mut settings = settings();
        set(&mut settings);
        cases.push((what, settings));
    }
    let mut twice = settings();
    twice.lanes = vec![
        replica::Lane::new("main", &[]),
        replica::Lane::new("main", &["events"]),
    ];
    cases.push(("main", twice));
    for (what, settings) in cases {
        let refused = Replica::new(
            pool.clone(),
            codecs(),
            Uuid::nil(),
            Uplinked::default(),
            settings,
        )
        .await;
        match refused {
            Err(Error::Misuse(why)) => assert!(why.contains(what), "{what}: {why}"),
            Err(e) => panic!("{what}: refused for another reason: {e}"),
            Ok(_) => panic!("{what}: not refused"),
        }
    }
}

/// A lane whose uplink hangs holds back no other lane, and only for the
/// send timeout: then it goes again, and its message goes once the uplink
/// takes it.
#[sqlx::test(migrations = false)]
async fn a_lane_whose_uplink_hangs_holds_back_nothing_for_long(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let settings = Settings {
        lanes: vec![
            replica::Lane::new("main", &[]),
            replica::Lane::new("fast", &["readings"]),
        ],
        send_timeout: Duration::from_millis(50),
        ..settings()
    };
    let me = Uuid::now_v7();
    let replica = Replica::new(pool.clone(), codecs(), me, uplink.clone(), settings)
        .await
        .unwrap();
    uplink.hanging.lock().unwrap().push("main");
    replica.receive(&rows(1, 0, "one")).await.unwrap();
    sqlx::query("INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, 1, 1)")
        .bind(me)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await
        .unwrap();
    let went = |lane: &str| {
        uplink
            .sent
            .lock()
            .unwrap()
            .iter()
            .any(|(_, l, _)| *l == lane)
    };
    let unhang = async {
        until_true(|| went("fast")).await;
        assert!(!went("main"));
        uplink.hanging.lock().unwrap().clear();
    };
    let (_, ()) = tokio::join!(unhang, until(&replica, || went("main")));
    assert_eq!(acknowledged(&uplink), [1]);
}

/// A nudge wakes an idle lane at once, rather than at its next turn.
#[sqlx::test(migrations = false)]
async fn a_nudge_sends_what_was_written_at_once(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let settings = Settings {
        idle: Duration::from_secs(30),
        ..settings()
    };
    let me = Uuid::now_v7();
    let replica = Replica::new(pool.clone(), codecs(), me, uplink.clone(), settings)
        .await
        .unwrap();
    let write = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'now')")
            .bind(Uuid::now_v7())
            .execute(&pool)
            .await
            .unwrap();
        replica.nudge();
    };
    let carried = || {
        uplink
            .sent
            .lock()
            .unwrap()
            .iter()
            .any(|(_, _, up)| !up.tables.is_empty())
    };
    let (_, ()) = tokio::join!(write, until(&replica, carried));
}

/// A lane that fails waits out its backoff, doubling up to its longest —
/// and a nudge does not cut the wait short.
#[sqlx::test(migrations = false)]
async fn a_failing_lane_backs_off_whatever_nudges_it(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let settings = Settings {
        backoff: crate::run::Backoff::new(Duration::from_millis(50), Duration::from_millis(100)),
        ..settings()
    };
    let replica = Replica::new(pool, codecs(), Uuid::now_v7(), uplink.clone(), settings)
        .await
        .unwrap();
    replica.receive(&rows(1, 0, "one")).await.unwrap();
    *uplink.refusing.lock().unwrap() = Some(true);
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let run = replica.run(async move {
        let _ = stopped.wait_for(|stop| *stop).await;
    });
    let nudge = async {
        for _ in 0..60 {
            replica.nudge();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.send(true).unwrap();
    };
    tokio::join!(run, nudge);
    // Sends at 0, 50, 150, 250, 350, 450, 550 ms, give or take.
    let attempts = uplink.attempts.load(std::sync::atomic::Ordering::Relaxed);
    assert!((5..=9).contains(&attempts), "{attempts} sends in 600 ms");
}

/// A second run of a replica that runs already returns at once: two would
/// send the same rows under two numbers. One that ended frees the next.
#[sqlx::test(migrations = false)]
async fn a_replica_runs_once_at_a_time(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let replica = Replica::new(pool, codecs(), Uuid::now_v7(), uplink.clone(), settings())
        .await
        .unwrap();
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let first = replica.run(async move {
        let _ = stopped.wait_for(|stop| *stop).await;
    });
    let second = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        tokio::time::timeout(Duration::from_secs(1), replica.run(std::future::pending()))
            .await
            .expect("the second run returns at once");
        stop.send(true).unwrap();
    };
    tokio::join!(first, second);
    replica.receive(&rows(1, 0, "one")).await.unwrap();
    until(&replica, || !uplink.sent.lock().unwrap().is_empty()).await;
}

/// Waits until `done` holds, or fails after five seconds.
async fn until_true(done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "not done within five seconds");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Digests wait for the replica to settle — `digests_first` — and then go
/// every `digests_every`.
#[sqlx::test(migrations = false)]
async fn digests_go_once_the_replica_settled(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let settings = Settings {
        digests_first: Duration::from_millis(300),
        digests_every: Duration::from_secs(3600),
        ..settings()
    };
    let replica = Replica::new(pool, codecs(), Uuid::now_v7(), uplink.clone(), settings)
        .await
        .unwrap();
    replica.receive(&rows(1, 0, "one")).await.unwrap();
    let digested = || {
        uplink
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, up)| !up.digests.is_empty())
            .count()
    };
    let started = Instant::now();
    until(&replica, || started.elapsed() > Duration::from_millis(700)).await;
    assert_eq!(digested(), 1, "once settled, and not again within the hour");
    let first = uplink.sent.lock().unwrap()[0].2.clone();
    assert_eq!(
        (first.sequence, first.digests.len()),
        (1, 0),
        "confirmed at once, without them"
    );
}

/// What a replica wrote of a table that the build it was rolled back to
/// does not send up stays, set aside and counted, and goes up once a build
/// that sends it runs again: a downgrade loses no write.
#[sqlx::test(migrations = false)]
async fn writes_a_downgrade_does_not_send_go_up_after_the_upgrade(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let event = Uuid::now_v7();
    let older = || -> Vec<Codec<()>> {
        codecs()
            .into_iter()
            .filter(|c| c.table.name != "events")
            .collect()
    };
    let (me, uplink) = (Uuid::now_v7(), Uplinked::default());
    for (build, goes) in [(older(), false), (codecs(), true)] {
        replica::install(&mut pool.acquire().await.unwrap(), &build)
            .await
            .unwrap();
        if !goes {
            // Written while the earlier build runs: its note trigger stays.
            sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'kept')")
                .bind(event)
                .execute(&pool)
                .await
                .unwrap();
        }
        let replica = Replica::new(pool.clone(), build, me, uplink.clone(), settings())
            .await
            .unwrap();
        replica.send_lane(0, false).await.unwrap();
        let (_, up) = uplink.taken().pop().expect("a message");
        let sent: Vec<&str> = up.tables.iter().map(|t| t.table.as_str()).collect();
        let progress = replica::progress(&mut pool.acquire().await.unwrap())
            .await
            .unwrap();
        if goes {
            assert_eq!(sent, ["events"]);
            assert_eq!(up.tables[0].keys[0].parts, [event.to_string()]);
        } else {
            assert!(sent.is_empty());
            assert_eq!(
                (progress[0].table.as_str(), progress[0].set_aside),
                ("events", 1),
                "set aside, and counted"
            );
        }
    }
}

/// When digests are due is the database's, not the process's: a replica
/// that restarts more often than `digests_first` still sends them, once
/// they are due since it first started.
#[sqlx::test(migrations = false)]
async fn digests_are_due_across_restarts(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let settings = || Settings {
        digests_first: Duration::from_millis(400),
        digests_every: Duration::from_secs(3600),
        ..settings()
    };
    let digested = || {
        uplink
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, up)| !up.digests.is_empty())
            .count()
    };
    let me = Uuid::now_v7();
    for run in 0..3 {
        let replica = Replica::new(pool.clone(), codecs(), me, uplink.clone(), settings())
            .await
            .unwrap();
        if run == 0 {
            replica.receive(&rows(1, 0, "one")).await.unwrap();
        }
        let started = Instant::now();
        until(&replica, || started.elapsed() > Duration::from_millis(250)).await;
    }
    assert_eq!(
        digested(),
        1,
        "due once since it first started, then not for an hour"
    );
}

/// A row the uplink fails to take for a while is not set aside: it goes
/// again once the uplink is back.
#[sqlx::test(migrations = false)]
async fn a_row_the_uplink_fails_for_a_while_goes_again(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let replica = Replica::new(
        pool.clone(),
        codecs(),
        Uuid::now_v7(),
        uplink.clone(),
        settings(),
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await
        .unwrap();
    *uplink.refusing.lock().unwrap() = Some(true);
    assert!(replica.send_lane(0, false).await.is_err());
    let aside: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync_notes WHERE set_aside IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(aside, 0);
    *uplink.refusing.lock().unwrap() = None;
    assert!(replica.send_lane(0, false).await.unwrap().message);
    assert_eq!(uplink.sent.lock().unwrap()[0].2.tables.len(), 1);
}

/// A transport that stores and forwards, as a unit's local queue does: it
/// takes every message while the server is out of reach, numbers it, keeps
/// it until it is passed on, and says which numbers it still holds.
#[derive(Clone, Default)]
struct Queue(std::sync::Arc<std::sync::Mutex<Queued>>);

#[derive(Default)]
struct Queued {
    /// The last number given.
    numbered: u64,
    /// What it holds, oldest first: number, lane, message.
    held: Vec<(u64, &'static str, envelope::Up)>,
    /// How often it was asked what it holds.
    asked: usize,
    /// Never answers what it holds while set.
    mute: bool,
}

impl Uplink for Queue {
    async fn send(
        &self,
        _replica: Uuid,
        lane: &'static str,
        message: Vec<u8>,
    ) -> Result<Option<u64>, Error> {
        let up = envelope::Up::decode(message.as_slice()).expect("an upload");
        let mut queue = self.0.lock().unwrap();
        queue.numbered += 1;
        let number = queue.numbered;
        queue.held.push((number, lane, up));
        Ok(Some(number))
    }

    async fn holds(&self, lane: &'static str, receipts: Vec<u64>) -> Option<Vec<u64>> {
        if self.0.lock().unwrap().mute {
            std::future::pending::<()>().await;
        }
        let mut queue = self.0.lock().unwrap();
        queue.asked += 1;
        let held: Vec<u64> = receipts
            .into_iter()
            .filter(|r| queue.held.iter().any(|(n, l, _)| n == r && *l == lane))
            .collect();
        Some(held)
    }
}

impl Queue {
    /// Every row it holds, as `table key`, once per copy.
    fn copies(&self) -> Vec<String> {
        let mut copies: Vec<String> = self
            .0
            .lock()
            .unwrap()
            .held
            .iter()
            .flat_map(|(_, _, up)| {
                up.tables.iter().flat_map(|t| {
                    t.keys
                        .iter()
                        .map(move |k| format!("{} {}", t.table, k.parts.join("|")))
                })
            })
            .collect();
        copies.sort();
        copies
    }

    /// Passes on everything it holds, as a link come back does.
    fn pass_on(&self) -> Vec<envelope::Up> {
        self.0
            .lock()
            .unwrap()
            .held
            .drain(..)
            .map(|(_, _, up)| up)
            .collect()
    }

    /// Loses everything it holds — a queue purged, a disk replaced —
    /// numbering anew from `from` when it says so.
    fn lose(&self, from: Option<u64>) {
        let mut queue = self.0.lock().unwrap();
        queue.held.clear();
        if let Some(from) = from {
            queue.numbered = from;
        }
    }

    fn asked(&self) -> usize {
        self.0.lock().unwrap().asked
    }
}

/// A replica, `me`, whose uplink stores and forwards, resending after
/// `resend`.
async fn queued(
    pool_: SqlitePool,
    resend: Duration,
    me: Uuid,
) -> (SqlitePool, Replica<(), Uuid, Queue>, Queue) {
    let pool = pool(pool_).await;
    let queue = Queue::default();
    let mut settings = settings();
    settings.outbox.resend_after = resend;
    settings.outbox.resend_at_most = resend * 4;
    let replica = Replica::new(pool.clone(), codecs(), me, queue.clone(), settings)
        .await
        .unwrap();
    (pool, replica, queue)
}

/// Writes `n` rows of history, each its own: their keys, as `events key`.
async fn write_events(pool: &SqlitePool, n: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for _ in 0..n {
        let id = Uuid::now_v7();
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, 'x')")
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        keys.push(format!("events {id}"));
    }
    keys
}

/// Turns of the lane, `resend` apart, for `periods` of it: what a long
/// time offline looks like to the replica.
async fn turns(replica: &Replica<(), Uuid, Queue>, resend: Duration, periods: u32) {
    for _ in 0..periods {
        replica.send_lane(0, false).await.unwrap();
        tokio::time::sleep(resend + Duration::from_millis(5)).await;
    }
}

/// The server's answer to every upload `ups` carries, as it files them.
async fn file(replica: &Replica<(), Uuid, Queue>, ups: &[envelope::Up]) {
    for up in ups.iter().filter(|up| !up.uploads.is_empty()) {
        let answer = Body::Filed(envelope::Filed {
            uploads: up.uploads.clone(),
        })
        .encoded();
        assert!(matches!(
            replica.receive(&answer).await.unwrap(),
            Received::Filed
        ));
    }
}

async fn notes(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM sync_notes")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Offline for many of its `resend_after`, a replica whose transport stores
/// and forwards leaves one copy of each row in it, not one per wait — rows
/// written while offline included — however often it asks; and once the
/// link is back, every row reaches the server, the answers forget every
/// note, and nothing goes again.
#[sqlx::test(migrations = false)]
async fn offline_for_long_a_replica_leaves_one_copy_of_each_row(pool_: SqlitePool) {
    let resend = Duration::from_millis(20);
    let (pool, replica, queue) = queued(pool_, resend, Uuid::now_v7()).await;
    let mut written = write_events(&pool, 30).await;
    turns(&replica, resend, 10).await;
    written.extend(write_events(&pool, 5).await);
    turns(&replica, resend, 30).await;
    written.sort();
    assert_eq!(queue.copies(), written, "one copy of each row");
    assert!(queue.asked() > 0, "the transport was asked what it holds");

    let passed = queue.pass_on();
    let reached: std::collections::BTreeSet<String> = passed
        .iter()
        .flat_map(|up| {
            up.tables.iter().flat_map(|t| {
                t.keys
                    .iter()
                    .map(move |k| format!("{} {}", t.table, k.parts.join("|")))
            })
        })
        .collect();
    assert_eq!(
        reached.into_iter().collect::<Vec<_>>(),
        written,
        "every row reaches the server"
    );
    file(&replica, &passed).await;
    assert_eq!(notes(&pool).await, 0, "every note forgotten");
    turns(&replica, resend, 3).await;
    assert!(queue.copies().is_empty(), "nothing goes again");
}

/// A copy the transport lost — its queue purged — goes again once due, and
/// only once; so does one whose number the transport, numbering anew, gave
/// a later message, once that message is passed on.
#[sqlx::test(migrations = false)]
async fn a_copy_the_transport_lost_goes_again(pool_: SqlitePool) {
    let resend = Duration::from_millis(50);
    let (pool, replica, queue) = queued(pool_, resend, Uuid::now_v7()).await;
    let mut written = write_events(&pool, 3).await;
    written.sort();
    turns(&replica, resend, 3).await;
    assert_eq!(queue.copies(), written);

    queue.lose(None);
    turns(&replica, resend, 6).await;
    assert_eq!(queue.copies(), written, "sent again, once");

    // Lost again, and the numbers start over: the next message takes the
    // number the lost copy had (the second given), and holds the lost rows
    // back while it is held.
    queue.lose(Some(1));
    // The lost copies are not due for a while yet, waiting out their
    // third resend's wait.
    let later_on = "UPDATE sync_notes SET resends = 2, \
                    due_at = CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) + 150";
    sqlx::query(later_on).execute(&pool).await.unwrap();
    let later = write_events(&pool, 1).await;
    replica.send_lane(0, false).await.unwrap();
    assert_eq!(queue.copies(), later);
    sqlx::query("UPDATE sync_notes SET due_at = 0")
        .execute(&pool)
        .await
        .unwrap();
    turns(&replica, resend, 4).await;
    assert_eq!(queue.copies(), later, "held back by the number given again");
    let passed = queue.pass_on();
    file(&replica, &passed).await;
    turns(&replica, resend, 6).await;
    assert_eq!(queue.copies(), written, "gone with it: sent again, once");
    let passed = queue.pass_on();
    file(&replica, &passed).await;
    assert_eq!(notes(&pool).await, 0);
}

/// A transport that cannot tell what it holds has a row the server does not
/// answer go again less and less often: twice as long each time, up to
/// `resend_at_most`.
#[sqlx::test(migrations = false)]
async fn a_row_the_server_does_not_answer_waits_longer_each_time(pool_: SqlitePool) {
    let pool = pool(pool_).await;
    let uplink = Uplinked::default();
    let mut settings = settings();
    settings.outbox.resend_after = Duration::from_secs(60);
    settings.outbox.resend_at_most = Duration::from_secs(300);
    let replica = Replica::new(
        pool.clone(),
        codecs(),
        Uuid::now_v7(),
        uplink.clone(),
        settings,
    )
    .await
    .unwrap();
    write_events(&pool, 1).await;
    let wait = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT due_at - CAST((julianday(sent_at) - 2440587.5) * 86400000 AS INTEGER) \
               FROM sync_notes",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let rows = || {
        uplink
            .taken()
            .iter()
            .map(|(_, up)| up.tables.len())
            .sum::<usize>()
    };
    let mut waits = Vec::new();
    for _ in 0..5 {
        replica.send_lane(0, false).await.unwrap();
        assert_eq!(rows(), 1, "due: it goes");
        replica.send_lane(0, false).await.unwrap();
        assert_eq!(rows(), 0, "not due yet");
        waits.push(wait().await / 1000);
        sqlx::query("UPDATE sync_notes SET due_at = 0")
            .execute(&pool)
            .await
            .unwrap();
    }
    assert_eq!(waits, [60, 120, 240, 300, 300]);
}

/// A row written again while the transport holds its last copy waits for
/// that copy to be passed on — one copy of it on the way, however often it
/// is written — and then goes once, as its last write left it.
#[sqlx::test(migrations = false)]
async fn a_row_written_while_its_copy_is_held_waits_for_that_copy(pool_: SqlitePool) {
    let resend = Duration::from_millis(20);
    let me = Uuid::now_v7();
    let (pool, replica, queue) = queued(pool_, resend, me).await;
    let id = Uuid::now_v7();
    let write = |value: i64| {
        sqlx::query(
            "INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, $3, $3) \
             ON CONFLICT (replica_id, id) DO UPDATE SET value = excluded.value, at = excluded.at",
        )
        .bind(me)
        .bind(id)
        .bind(value)
    };
    let row = vec![format!("readings {me}|{id}")];
    write(1).execute(&pool).await.unwrap();
    replica.send_lane(0, false).await.unwrap();
    for value in 2..=6 {
        write(value).execute(&pool).await.unwrap();
        turns(&replica, resend, 2).await;
    }
    assert_eq!(queue.copies(), row, "one copy on the way");
    let passed = queue.pass_on();
    file(&replica, &passed).await;
    assert_eq!(notes(&pool).await, 1, "written since: not forgotten");
    turns(&replica, resend, 2).await;
    assert_eq!(queue.copies(), row, "goes once the copy is passed on");
    let passed = queue.pass_on();
    let value = passed
        .iter()
        .flat_map(|up| &up.tables)
        .flat_map(|t| &t.upserts)
        .map(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).unwrap()["value"].clone())
        .collect::<Vec<_>>();
    assert_eq!(value, [serde_json::json!("6")], "as its last write left it");
    file(&replica, &passed).await;
    assert_eq!(notes(&pool).await, 0);
}

/// A transport that does not say in time what it holds has every copy it
/// named wait for the next turn's question, not go again behind itself —
/// for a few turns: one that never answers is taken for one that cannot
/// tell, and once it answers again, it is asked again.
#[sqlx::test(migrations = false)]
async fn a_transport_slow_to_say_what_it_holds_gets_no_second_copy(pool_: SqlitePool) {
    let resend = Duration::from_millis(20);
    let pool = pool(pool_).await;
    let queue = Queue::default();
    let mut settings = settings();
    settings.outbox.resend_after = resend;
    settings.outbox.resend_at_most = resend * 4;
    settings.send_timeout = Duration::from_millis(10);
    let replica = Replica::new(
        pool.clone(),
        codecs(),
        Uuid::now_v7(),
        queue.clone(),
        settings,
    )
    .await
    .unwrap();
    let mut written = write_events(&pool, 3).await;
    written.sort();
    replica.send_lane(0, false).await.unwrap();
    queue.0.lock().unwrap().mute = true;
    turns(&replica, resend, 2).await;
    assert_eq!(queue.copies(), written, "no second copy");
    // Never answering in time, it is taken for one that cannot tell: no row
    // waits on it for good.
    turns(&replica, resend, 2).await;
    assert!(
        queue.copies().len() > written.len(),
        "what is due goes again"
    );
    queue.0.lock().unwrap().mute = false;
    queue.pass_on();
    queue.lose(None);
    turns(&replica, resend, 3).await;
    assert_eq!(
        queue.copies(),
        written,
        "asked again: lost, sent again once"
    );
}

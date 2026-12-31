//! The server as a host runs it: written rows reach the replicas without a
//! line of loop in the test, uploads are filed and answered, one process at a
//! time runs the relay, and a restart lets through what was set aside.

use super::*;
use crate::envelope::{self, Body, Table as WireTable, ToReplica};
use crate::fixtures::records::{reading_from_wire, reading_to_wire, Reading, ReadingRow};
use crate::fixtures::{from_wire, to_wire, Item, ItemRow, BUGGY};
use crate::plan::Replicas;
use crate::row::Table;
use crate::wire::MapError;
use chrono::{DateTime, Utc};
use prost::Message as _;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

const SCHEMA: &str = "
CREATE SCHEMA fixture;
CREATE TABLE fixture.t_replicas (id UUID PRIMARY KEY, partition_id UUID NOT NULL, live BOOLEAN NOT NULL);
CREATE TABLE fixture.items (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL, retired_at TIMESTAMPTZ);
CREATE VIEW items AS SELECT * FROM fixture.items WHERE retired_at IS NULL;
CREATE TABLE fixture.readings (id UUID PRIMARY KEY, replica_id UUID NOT NULL, value TEXT NOT NULL);
CREATE TABLE fixture.logs (replica_id UUID NOT NULL, id UUID NOT NULL, value TEXT NOT NULL,
    PRIMARY KEY (replica_id, id));
CREATE TABLE fixture.log_refs (replica_id UUID NOT NULL, log_id UUID NOT NULL,
    FOREIGN KEY (replica_id, log_id) REFERENCES fixture.logs (replica_id, id));
";

const REPLICAS: Replicas = Replicas {
    relation: "fixture.t_replicas",
    table: "t_replicas",
    live: "live",
    partition: Some("partition_id"),
};

/// What every replica was sent, in order: each message once, by its id, as a
/// transport that deduplicates delivers it — a relay stopped between a send
/// and the trim of its outbox sends that message again.
#[derive(Clone, Default)]
struct Wire(Arc<Mutex<Vec<(Uuid, Body)>>>, Arc<Mutex<BTreeSet<String>>>);

impl Transport for Wire {
    async fn send(
        &self,
        _audience: &str,
        replica: Uuid,
        message: Vec<u8>,
        id: &str,
    ) -> Result<(), Error> {
        let message = ToReplica::decode(message.as_slice()).expect("a message");
        if self.1.lock().unwrap().insert(id.to_owned()) {
            self.0
                .lock()
                .unwrap()
                .push((replica, message.body.expect("a body")));
        }
        Ok(())
    }
}

impl Wire {
    /// The item names `replica` was sent, as often as it was sent each.
    fn items(&self, replica: Uuid) -> Vec<String> {
        let mut names = Vec::new();
        for (to, body) in self.0.lock().unwrap().iter() {
            let Body::Down(down) = body else { continue };
            if *to != replica {
                continue;
            }
            for table in &down.tables {
                for bytes in &table.upserts {
                    names.push(ItemRow::decode(bytes.as_slice()).expect("an item").name);
                }
            }
        }
        names
    }

    fn filed(&self, replica: Uuid) -> Vec<u64> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(to, _)| *to == replica)
            .filter_map(|(_, body)| match body {
                Body::Filed(filed) => Some(filed.uploads.clone()),
                _ => None,
            })
            .flatten()
            .collect()
    }
}

/// A record each replica keeps by its own key, and deletes: the server
/// lets go of it with it, unless a row of the server's still points at it.
#[derive(sqlx::FromRow, Clone, Debug, crate::Row)]
#[row(
    table = "logs",
    schema = "fixture",
    mirror = "record",
    key = "replica_id, id",
    origin = "replica_id"
)]
struct Log {
    replica_id: Uuid,
    id: Uuid,
    value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct LogRow {
    #[prost(string, tag = "1")]
    replica_id: String,
    #[prost(string, tag = "2")]
    id: String,
    #[prost(string, tag = "3")]
    value: String,
}

fn log_to_wire(log: Log) -> Result<LogRow, MapError> {
    Ok(LogRow {
        replica_id: log.replica_id.to_string(),
        id: log.id.to_string(),
        value: log.value,
    })
}

fn log_from_wire(row: LogRow) -> Result<Log, MapError> {
    Ok(Log {
        replica_id: row.replica_id.parse()?,
        id: row.id.parse()?,
        value: row.value,
    })
}

fn codecs() -> Vec<Codec<()>> {
    vec![
        Codec::new::<Item, ItemRow>(to_wire, from_wire, None),
        Codec::new::<Reading, ReadingRow>(reading_to_wire, reading_from_wire, None),
        Codec::new::<Log, LogRow>(log_to_wire, log_from_wire, None),
    ]
}

fn settings() -> Settings {
    Settings {
        idle: Duration::from_millis(10),
        standby: Duration::from_millis(10),
        ..Settings::default()
    }
}

/// The schema, a partition and two live replicas in it.
async fn world(pool: &PgPool) -> (Uuid, [Uuid; 2]) {
    let mut conn = pool.acquire().await.unwrap();
    crate::plan::tests::install(&mut conn).await;
    sqlx::raw_sql(SCHEMA).execute(&mut *conn).await.unwrap();
    let partition = Uuid::now_v7();
    let replicas = [Uuid::now_v7(), Uuid::now_v7()];
    for replica in replicas {
        sqlx::query("INSERT INTO fixture.t_replicas VALUES ($1, $2, true)")
            .bind(replica)
            .bind(partition)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let codecs = codecs();
    let tables: Vec<&Table> = codecs.iter().map(|c| &c.table).collect();
    let mut tx = conn.begin().await.unwrap();
    Engine::install_one(&mut tx, &tables, REPLICAS)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    (partition, replicas)
}

async fn item(pool: &PgPool, partition: Uuid, name: &str) {
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, $3)")
        .bind(Uuid::now_v7())
        .bind(partition)
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
}

/// Runs `servers` side by side until `done` holds, or fails after five
/// seconds.
async fn until<S: Senders, T: Transport + Send + 'static, F: Future<Output = bool>>(
    servers: &[&Server<S, T>],
    done: impl Fn() -> F,
) {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let stopping = || {
        let mut stopped = stopped.clone();
        async move {
            let _ = stopped.wait_for(|stop| *stop).await;
        }
    };
    let runs = async {
        match servers {
            [one] => one.run(stopping()).await,
            [one, two] => {
                tokio::join!(one.run(stopping()), two.run(stopping()));
            }
            _ => unreachable!("one or two servers"),
        }
    };
    let check = async {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done().await {
            assert!(Instant::now() < deadline, "not done within five seconds");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.send(true).unwrap();
    };
    tokio::join!(runs, check);
}

/// What a host holds can be printed in a log or an `assert`, and the print
/// names the tables, not the database.
#[sqlx::test(migrations = false)]
async fn the_server_and_what_it_hands_out_print(pool: PgPool) {
    world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server");
    assert!(format!("{server:?}")
        .starts_with("Server { engine: Engine { audiences: [Audience { name: \"test\", tables: ["));
    assert!(format!("{:?}", server.engine()).contains("items"));
    assert_eq!(format!("{:?}", Anyone::new(pool)), "Anyone { .. }");
    assert_eq!(
        format!("{:?}", codecs()[0]).split(',').next().unwrap(),
        "Codec { table: \"items\""
    );
}

/// A transport that also says which audience each message went to.
#[derive(Clone, Default)]
struct Named {
    wire: Wire,
    sent: Arc<Mutex<BTreeSet<(String, Uuid)>>>,
}

impl Transport for Named {
    async fn send(
        &self,
        audience: &str,
        replica: Uuid,
        message: Vec<u8>,
        id: &str,
    ) -> Result<(), Error> {
        self.sent
            .lock()
            .unwrap()
            .insert((audience.to_owned(), replica));
        self.wire.send(audience, replica, message, id).await
    }
}

/// One server serves two kinds of replica from one stream of changes: each
/// is sent what its audience holds, under its audience's name; a replica
/// both relations name is the first audience's; and what one uploads is
/// filed by its own audience's tables.
#[sqlx::test(migrations = false)]
async fn each_audience_is_sent_what_it_holds(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    let ledger = Uuid::now_v7();
    sqlx::raw_sql(
        "CREATE TABLE fixture.ledgers (id UUID PRIMARY KEY, partition_id UUID NOT NULL, \
                                       live BOOLEAN NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    for replica in [ledger, a] {
        sqlx::query("INSERT INTO fixture.ledgers VALUES ($1, $2, true)")
            .bind(replica)
            .bind(partition)
            .execute(&pool)
            .await
            .unwrap();
    }
    let ledgers = Replicas::new("fixture.ledgers", "ledgers")
        .live("live")
        .partitioned_by("partition_id");
    let named = Named::default();
    let server = Server::new(
        pool.clone(),
        vec![
            crate::plan::Audience::new("registers", REPLICAS, codecs()),
            crate::plan::Audience::new(
                "ledgers",
                ledgers,
                vec![Codec::new::<Item, ItemRow>(to_wire, from_wire, None)],
            ),
        ],
        named.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server");

    item(&pool, partition, "one").await;
    until(&[&server], || async {
        [a, b, ledger]
            .iter()
            .all(|r| named.wire.items(*r) == ["one"])
    })
    .await;
    let sent = named.sent.lock().unwrap().clone();
    assert_eq!(
        sent,
        BTreeSet::from([
            ("ledgers".to_owned(), ledger),
            ("registers".to_owned(), a),
            ("registers".to_owned(), b),
        ])
    );
    let audiences: Vec<(Uuid, String)> =
        sqlx::query_as("SELECT replica_id, audience FROM sync.replicas WHERE live ORDER BY 1")
            .fetch_all(&pool)
            .await
            .unwrap();
    let mut expected = vec![
        (a, "registers".to_owned()),
        (b, "registers".to_owned()),
        (ledger, "ledgers".to_owned()),
    ];
    expected.sort();
    assert_eq!(audiences, expected);

    let readings = |replica: Uuid| {
        let id = Uuid::now_v7().to_string();
        Up {
            tables: vec![WireTable {
                table: "readings".to_owned(),
                upserts: vec![ReadingRow {
                    id: id.clone(),
                    replica_id: replica.to_string(),
                    value: "seven".to_owned(),
                }
                .encode_to_vec()],
                keys: vec![envelope::Key { parts: vec![id] }],
                ..WireTable::default()
            }],
            uploads: vec![1],
            protocol: envelope::PROTOCOL,
            ..Up::default()
        }
    };
    server
        .receive(ledger, &readings(ledger).encode_to_vec())
        .await
        .unwrap();
    server
        .receive(a, &readings(a).encode_to_vec())
        .await
        .unwrap();
    let (stored, kept): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM fixture.readings), (SELECT count(*) FROM sync.inbox)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (stored, kept),
        (1, 1),
        "a register's reading filed; a ledger holds no readings, and its is kept"
    );
}

#[sqlx::test(migrations = false)]
async fn what_is_written_reaches_the_replicas_and_what_comes_up_is_filed_and_answered(
    pool: PgPool,
) {
    let (partition, [a, b]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server");

    item(&pool, partition, "one").await;
    until(&[&server], || async {
        wire.items(a) == ["one"] && wire.items(b) == ["one"]
    })
    .await;

    let upload = Up {
        tables: vec![WireTable {
            table: "readings".to_owned(),
            upserts: vec![ReadingRow {
                id: Uuid::now_v7().to_string(),
                replica_id: a.to_string(),
                value: "seven".to_owned(),
            }
            .encode_to_vec()],
            ..WireTable::default()
        }],
        uploads: vec![3],
        protocol: envelope::PROTOCOL,
        ..Up::default()
    };
    let filed = server.receive(a, &upload.encode_to_vec()).await.unwrap();
    assert_eq!(filed.len(), 1);
    assert_eq!(wire.filed(a), vec![3], "answered once filed");
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM fixture.readings")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, 1);

    let later = Up {
        protocol: envelope::PROTOCOL + 1,
        ..upload
    };
    let refused = server.receive(a, &later.encode_to_vec()).await;
    assert!(
        matches!(refused, Err(Error::Protocol { .. })),
        "a later protocol comes again once this build speaks it"
    );
}

/// Every upload filed from a replica is when it was last heard, whatever it
/// carries, with how long it says it stays quiet — none when it says none,
/// or more than a day; and each table it uploaded rows of was filed then.
#[sqlx::test(migrations = false)]
async fn every_upload_is_when_its_replica_was_last_heard(pool: PgPool) {
    let (_, [a, _]) = world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server");
    type Heard = (
        Option<DateTime<Utc>>,
        Option<i64>,
        Option<sqlx::types::Json<BTreeMap<String, DateTime<Utc>>>>,
    );
    let heard = || {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, Heard>(
                "SELECT last_heard_at, (extract(epoch FROM keepalive) * 1000)::int8, filed \
                   FROM sync.replicas WHERE replica_id = $1",
            )
            .bind(a)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let mut up = Up::decode(upload(3, "readings", vec![reading(a, "one")]).as_slice()).unwrap();
    up.keepalive_ms = 60_000;
    server.receive(a, &up.encode_to_vec()).await.unwrap();
    let (first, keepalive, filed) = heard().await;
    let filed = filed.expect("a table filed").0;
    assert_eq!(keepalive, Some(60_000));
    assert_eq!(filed.keys().collect::<Vec<_>>(), ["readings"]);
    assert_eq!(Some(filed["readings"]), first);

    for (keepalive_ms, kept) in [(0, None), (u64::MAX, None), (90_000, Some(90_000))] {
        let quiet = Up {
            protocol: envelope::PROTOCOL,
            keepalive_ms,
            ..Up::default()
        };
        server.receive(a, &quiet.encode_to_vec()).await.unwrap();
        let (last, keepalive, again) = heard().await;
        assert!(last > first, "heard again");
        assert_eq!(keepalive, kept, "{keepalive_ms}");
        assert_eq!(again.expect("still").0, filed, "nothing filed");
    }
}

/// Two processes run the server; one of them runs the relay, so nothing is
/// planned or sent twice.
#[sqlx::test(migrations = false)]
async fn one_process_at_a_time_runs_the_relay(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    let wire = Wire::default();
    let mut servers = Vec::new();
    for _ in 0..2 {
        servers.push(
            Server::new(
                pool.clone(),
                vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
                wire.clone(),
                Anyone::new(pool.clone()),
                settings(),
            )
            .await
            .unwrap(),
        );
    }
    for n in 0..20 {
        item(&pool, partition, &format!("item {n}")).await;
    }
    until(&[&servers[0], &servers[1]], || async {
        wire.items(a).len() >= 20 && wire.items(b).len() >= 20
    })
    .await;
    assert_eq!(wire.items(a).len(), 20, "each sent once");
    assert_eq!(wire.items(b).len(), 20, "each sent once");
}

/// The relay that runs takes the fingerprints of the rows sent before the
/// engine kept them, beside its passes, and sends nothing for it: a
/// database brought to schema 6 has every row fingerprinted once the job
/// went over them, each as a send of it records it.
#[sqlx::test(migrations = false)]
async fn the_relay_fingerprints_what_was_sent_before(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    for n in 0..30 {
        item(&pool, partition, &format!("item {n}")).await;
    }
    server.pass_now().await.unwrap();
    let held = || async {
        sqlx::query_as::<_, (Uuid, String, Option<i64>)>(
            "SELECT replica_id, row_key, sent_hash FROM sync.held ORDER BY 1, 2",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let sent = held().await;
    assert_eq!(sent.len(), 60);
    assert!(
        sent.iter().all(|(_, _, h)| h.is_some()),
        "every send fingerprints"
    );
    sqlx::raw_sql(
        "UPDATE sync.held SET sent_hash = NULL; DELETE FROM sync.baseline; \
         INSERT INTO sync.baseline (total) SELECT count(*) FROM sync.held;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let messages = wire.0.lock().unwrap().len();
    until(&[&server], || async {
        sqlx::query_scalar::<_, bool>("SELECT ended_at IS NOT NULL FROM sync.baseline")
            .fetch_one(&pool)
            .await
            .unwrap()
    })
    .await;
    assert_eq!(held().await, sent, "as the sends fingerprinted them");
    assert_eq!(wire.0.lock().unwrap().len(), messages, "nothing sent");
    assert_eq!(wire.items(a).len() + wire.items(b).len(), 60);
}

/// What the retry does to the fingerprints goes on in a transaction of its
/// own: should it fail, what was set aside is tried again all the same.
#[sqlx::test(migrations = false)]
async fn a_retry_tries_again_what_was_set_aside_though_the_fingerprints_fail(pool: PgPool) {
    let (partition, [a, _]) = world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    item(&pool, partition, "an item").await;
    server.pass_now().await.unwrap();
    let id: Uuid = sqlx::query_scalar("SELECT id FROM fixture.items")
        .fetch_one(&pool)
        .await
        .unwrap();
    // A sweep over, a row left to try again, and another sweep failing to
    // begin.
    sqlx::raw_sql(
        "UPDATE sync.held SET sent_hash = NULL; \
         UPDATE sync.baseline SET ended_at = now(), missing = 2; \
         ALTER TABLE sync.baseline ADD CONSTRAINT failing CHECK (ended_at IS NOT NULL) NOT VALID;",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO sync.quarantine (replica_id, relation, row_key, cause, reason) \
         VALUES ($1, 'items', $2, 'server', 'a test')",
    )
    .bind(a)
    .bind(id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    server.retry(&mut lock).await.expect("the retry");
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM sync.notes WHERE kind = 'retry' AND done_at IS NULL"
        )
        .await,
        1,
        "the row set aside tried again"
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM sync.baseline WHERE ended_at IS NOT NULL"
        )
        .await,
        1,
        "no sweep begun"
    );
}

/// A row the build cannot encode waits in quarantine; the next process to run
/// the relay — after a deploy — sends it, with nobody touching the data.
#[sqlx::test(migrations = false)]
async fn what_was_set_aside_goes_once_a_fixed_build_runs_the_relay(pool: PgPool) {
    let (partition, [a, _]) = world(&pool).await;
    let wire = Wire::default();
    let server = || {
        Server::new(
            pool.clone(),
            vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
            wire.clone(),
            Anyone::new(pool.clone()),
            settings(),
        )
    };
    item(&pool, partition, "fine").await;
    item(&pool, partition, "poison").await;
    let quarantined = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM sync.quarantine")
            .fetch_one(&pool)
            .await
            .unwrap()
    };

    let before = server().await.unwrap();
    until(&[&before], || async {
        quarantined().await == 2 && wire.items(a) == ["fine"]
    })
    .await;
    assert_eq!(wire.items(a), ["fine"]);
    drop(before);

    BUGGY.set(false);
    let fixed = server().await.unwrap();
    // Recorded and sent, to both replicas.
    let count = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    until(&[&fixed], || async {
        count("SELECT count(*) FROM sync.held").await == 4
            && count("SELECT count(*) FROM sync.outbox").await == 0
    })
    .await;
    BUGGY.set(true);
    assert_eq!(wire.items(a), ["fine", "poison"]);
    // Out of the quarantine once each replica says it took it.
    let sent: Vec<(Uuid, i64)> =
        sqlx::query_as("SELECT replica_id, last_sequence FROM sync.chains")
            .fetch_all(&pool)
            .await
            .unwrap();
    for (replica, last) in sent {
        let ack = crate::fixtures::confirmation(&pool, replica, last as u64).await;
        fixed.receive(replica, &ack.encode_to_vec()).await.unwrap();
    }
    assert_eq!(quarantined().await, 0);
}

/// A deploy that stops mirroring a table with rows set aside lets go of
/// them before it tries again what was set aside: its first pass leaves
/// nothing of the table pending or parked, and the status reads.
#[sqlx::test(migrations = false)]
async fn a_table_no_longer_mirrored_leaves_nothing_set_aside_behind(pool: PgPool) {
    let (partition, _) = world(&pool).await;
    let wire = Wire::default();
    let server = |codecs| {
        Server::new(
            pool.clone(),
            vec![crate::plan::Audience::new("test", REPLICAS, codecs)],
            wire.clone(),
            Anyone::new(pool.clone()),
            settings(),
        )
    };
    item(&pool, partition, "poison").await;
    let count = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    let before = server(codecs()).await.unwrap();
    until(&[&before], || async {
        count("SELECT count(*) FROM sync.quarantine").await == 2
    })
    .await;
    drop(before);

    sqlx::raw_sql("DROP TABLE fixture.items CASCADE")
        .execute(&pool)
        .await
        .unwrap();
    let mut codecs = codecs();
    codecs.remove(0);
    let after = server(codecs).await.unwrap();
    until(&[&after], || async {
        count("SELECT count(*) FROM sync.quarantine").await == 0
            && count("SELECT count(*) FROM sync.notes WHERE done_at IS NULL AND relation = 'items'")
                .await
                == 0
    })
    .await;
    let mut conn = pool.acquire().await.unwrap();
    let overview = after
        .engine
        .overview(&mut conn, crate::status::Scope::All, 10)
        .await
        .unwrap();
    assert_eq!(overview.health.parked.total, 0);
}

/// A relay whose lock's connection is gone cannot record what it sent: the
/// record runs on that connection, so it dies with the lock, and the notes
/// wait for whoever runs the relay next.
#[sqlx::test(migrations = false)]
async fn a_relay_that_lost_its_lock_records_nothing(pool: PgPool) {
    let (partition, _) = world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    item(&pool, partition, "one").await;
    let mut lock = Lock::take(&pool, LOCK_KEY)
        .await
        .unwrap()
        .expect("the lock");
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_locks \
          WHERE locktype = 'advisory' \
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .execute(&pool)
    .await
    .unwrap();

    assert!(server.pass(&mut lock).await.is_err());
    let count = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(count("SELECT count(*) FROM sync.held").await, 0);
    assert!(count("SELECT count(*) FROM sync.notes WHERE done_at IS NULL").await > 0);
    assert_eq!(
        server.pass_now().await.unwrap(),
        Some(7),
        "the next relay plans the three notes, provisioning the two replicas it sees for the \
         first time, and sends each its snapshot's two messages"
    );
}

/// A database with none of the engine gets its schema and every mirrored
/// table's triggers; rows written before then reach every replica, by a
/// provisioning.
#[sqlx::test(migrations = false)]
async fn install_sets_up_a_database_that_has_none_of_the_engine(pool: PgPool) {
    sqlx::raw_sql("DROP SCHEMA IF EXISTS sync CASCADE")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA fixture;
         CREATE TABLE fixture.t_replicas (id UUID PRIMARY KEY, partition_id UUID NOT NULL, live BOOLEAN NOT NULL);
         CREATE TABLE fixture.items (
             id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL, retired_at TIMESTAMPTZ);
         CREATE VIEW items AS SELECT * FROM fixture.items WHERE retired_at IS NULL;
         CREATE TABLE fixture.readings (id UUID PRIMARY KEY, replica_id UUID NOT NULL, value TEXT NOT NULL);
         CREATE TABLE fixture.logs (replica_id UUID NOT NULL, id UUID NOT NULL, value TEXT NOT NULL,
             PRIMARY KEY (replica_id, id));",
    )
    .execute(&pool)
    .await
    .unwrap();
    let partition = Uuid::now_v7();
    let replica = Uuid::now_v7();
    sqlx::query("INSERT INTO fixture.t_replicas VALUES ($1, $2, true)")
        .bind(replica)
        .bind(partition)
        .execute(&pool)
        .await
        .unwrap();
    item(&pool, partition, "before").await;
    let refused = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await;
    assert!(refused.is_err(), "no schema: refused");

    let wire = Wire::default();
    let server = Server::install(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("installed");
    Server::install(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("idempotent");
    item(&pool, partition, "after").await;

    until(&[&server], || async {
        let mut names = wire.items(replica);
        names.sort();
        names.dedup();
        names == ["after", "before"]
    })
    .await;
}

/// Files as [`Anyone`] does, except for the replicas told to fail: the
/// host's own bug, which no number of resends cures.
#[derive(Clone)]
struct Broken {
    pool: PgPool,
    failing: Arc<Mutex<std::collections::BTreeSet<Uuid>>>,
}

impl Senders for Broken {
    type Known = ();

    async fn known(&self, _audience: &str, replica: Uuid) -> Result<Option<()>, Error> {
        if self.failing.lock().unwrap().contains(&replica) {
            return Err(Error::host(false, format!("{replica}: a bug in the host")));
        }
        Ok(Some(()))
    }

    async fn filing(&self, _known: &()) -> Result<Transaction<'static, Postgres>, Error> {
        Ok(self.pool.begin().await?)
    }
}

fn reading(replica: Uuid, value: &str) -> Vec<u8> {
    ReadingRow {
        id: Uuid::now_v7().to_string(),
        replica_id: replica.to_string(),
        value: value.to_owned(),
    }
    .encode_to_vec()
}

/// An upload of `rows` of `table`, readings each, with their keys.
fn upload(number: u64, table: &str, rows: Vec<Vec<u8>>) -> Vec<u8> {
    let keys = rows
        .iter()
        .map(|row| envelope::Key {
            parts: vec![ReadingRow::decode(row.as_slice()).expect("a reading").id],
        })
        .collect();
    envelope::Up {
        tables: vec![WireTable {
            table: table.to_owned(),
            upserts: rows,
            keys,
            ..WireTable::default()
        }],
        uploads: vec![number],
        protocol: envelope::PROTOCOL,
        ..envelope::Up::default()
    }
    .encode_to_vec()
}

/// What the relay does with the inbox once it is due: every page of it
/// filed again. A failure set aside is no error.
async fn refile<S: Senders, T: Transport>(server: &Server<S, T>, lock: &mut Lock) -> usize {
    let mut walk = server.retry(lock).await.unwrap();
    let mut pages = 0;
    while let Some(next) = server.refile_page(walk).await.unwrap() {
        walk = next;
        pages += 1;
    }
    pages
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

/// An upload whose filing fails for a reason no resend cures is kept whole,
/// answered so the replica stops sending it, and filed after a fix; an
/// upload that fails again holds back no other. What it says of its sender
/// is filed all the same: what it applied is recorded. Filed after the fix,
/// its tables say they were filed then, and the replica is not heard again.
#[sqlx::test(migrations = false)]
async fn an_upload_the_server_cannot_file_at_all_is_kept_whole_and_answered(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    item(&pool, partition, "sent").await;
    let wire = Wire::default();
    let senders = Broken {
        pool: pool.clone(),
        failing: Arc::new(Mutex::new([a, b].into())),
    };
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        senders.clone(),
        settings(),
    )
    .await
    .unwrap();
    while server.pass_now().await.unwrap().unwrap_or_default() > 0 {}

    let applied = |replica: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<i64>>(
                "SELECT applied_sequence FROM sync.replicas WHERE replica_id = $1",
            )
            .bind(replica)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    for (replica, number) in [(a, 7), (b, 8)] {
        let last: i64 =
            sqlx::query_scalar("SELECT last_sequence FROM sync.chains WHERE replica_id = $1")
                .bind(replica)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut up = envelope::Up::decode(
            upload(number, "readings", vec![reading(replica, "kept")]).as_slice(),
        )
        .unwrap();
        let said = crate::fixtures::confirmation(&pool, replica, last as u64).await;
        (up.epoch, up.sequence, up.nonce, up.mac) =
            (said.epoch, said.sequence, said.nonce, said.mac);
        let filed = server
            .receive(replica, &up.encode_to_vec())
            .await
            .expect("no reason to send it again");
        assert!(filed.is_empty());
        assert_eq!(wire.filed(replica), [number], "answered");
        assert_eq!(
            applied(replica).await,
            Some(last),
            "what it applied, recorded"
        );
    }
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM sync.inbox WHERE relation = 'readings'"
        )
        .await,
        2
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM sync.replicas WHERE last_heard_at IS NOT NULL AND filed IS NULL"
        )
        .await,
        2,
        "heard, and nothing of theirs filed"
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        0
    );

    // b's sender is fixed, a's is not: a fails again, and b is filed.
    sqlx::query("UPDATE sync.replicas SET last_heard_at = now() - interval '1 hour'")
        .execute(&pool)
        .await
        .unwrap();
    senders.failing.lock().unwrap().remove(&b);
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    refile(&server, &mut lock).await;
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        1
    );
    let heard: Vec<(Uuid, bool, Option<serde_json::Value>)> = sqlx::query_as(
        "SELECT replica_id, last_heard_at < now() - interval '59 minutes', filed -> 'readings' \
           FROM sync.replicas ORDER BY replica_id = $1 DESC",
    )
    .bind(b)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        heard
            .iter()
            .map(|(r, old, f)| (*r, *old, f.is_some()))
            .collect::<Vec<_>>(),
        [(b, true, true), (a, true, false)],
        "b's readings filed now, and neither heard again"
    );
    let left: (Uuid, i32) = sqlx::query_as("SELECT replica_id, attempts FROM sync.inbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, (a, 2));

    senders.failing.lock().unwrap().clear();
    refile(&server, &mut lock).await;
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        2
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 0);
}

/// A delete the server's database refuses — a row of its own still points at
/// the replica's — is kept for a fix, and the rest of the upload is filed.
#[sqlx::test(migrations = false)]
async fn a_delete_the_server_refuses_is_kept_and_the_rest_filed(pool: PgPool) {
    let (_, [a, _]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    let (pointed, free) = (Uuid::now_v7(), Uuid::now_v7());
    for id in [pointed, free] {
        sqlx::query("INSERT INTO fixture.logs VALUES ($1, $2, 'x')")
            .bind(a)
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO fixture.log_refs VALUES ($1, $2)")
        .bind(a)
        .bind(pointed)
        .execute(&pool)
        .await
        .unwrap();
    let key = |id: Uuid| envelope::Key {
        parts: vec![a.to_string(), id.to_string()],
    };
    let up = envelope::Up {
        tables: vec![
            WireTable {
                table: "logs".to_owned(),
                deletes: vec![key(pointed), key(free)],
                ..WireTable::default()
            },
            WireTable {
                table: "readings".to_owned(),
                upserts: vec![reading(a, "fine")],
                ..WireTable::default()
            },
        ],
        uploads: vec![3],
        protocol: envelope::PROTOCOL,
        ..envelope::Up::default()
    };

    server.receive(a, &up.encode_to_vec()).await.unwrap();

    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        1
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM fixture.logs").await, 1);
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM sync.inbox WHERE relation = 'logs'"
        )
        .await,
        1
    );
    assert_eq!(wire.filed(a), [3]);
}

/// An upload of `rows` of `replica`'s logs, and of its deletes of others.
fn logs(number: u64, replica: Uuid, rows: &[(Uuid, &str)], deletes: &[Uuid]) -> Vec<u8> {
    let key = |id: &Uuid| envelope::Key {
        parts: vec![replica.to_string(), id.to_string()],
    };
    envelope::Up {
        tables: vec![WireTable {
            table: "logs".to_owned(),
            upserts: rows
                .iter()
                .map(|(id, value)| {
                    LogRow {
                        replica_id: replica.to_string(),
                        id: id.to_string(),
                        value: (*value).to_owned(),
                    }
                    .encode_to_vec()
                })
                .collect(),
            keys: rows.iter().map(|(id, _)| key(id)).collect(),
            deletes: deletes.iter().map(key).collect(),
            ..WireTable::default()
        }],
        uploads: vec![number],
        protocol: envelope::PROTOCOL,
        ..envelope::Up::default()
    }
    .encode_to_vec()
}

/// The uploads a receipt names.
fn receipted(taken: &FiledFromFormer) -> Vec<u64> {
    let receipt = taken.receipt.as_deref().expect("a receipt");
    match ToReplica::decode(receipt).expect("a message").body {
        Some(Body::Filed(filed)) => filed.uploads,
        other => panic!("no receipt: {other:?}"),
    }
}

/// A device that is a replica no more hands in its records: filed under the
/// replica, once however often and from whichever device they come; its
/// deletes left out; and its receipt handed to the host, the transport asked
/// nothing.
#[sqlx::test(migrations = false)]
async fn a_former_holders_records_are_filed_and_its_receipt_handed_to_the_host(pool: PgPool) {
    let (_, [a, _]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    let (both, old, new) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    server
        .receive(a, &logs(7, a, &[(both, "one"), (new, "two")], &[]))
        .await
        .unwrap();
    assert_eq!(wire.filed(a), [7]);

    let late = logs(7, a, &[(both, "one"), (old, "three")], &[new]);
    let taken = server.receive_from_former(a, &late).await.unwrap();
    assert_eq!(receipted(&taken), [7]);
    let written: Vec<(&str, Vec<String>, usize)> = taken
        .filed
        .iter()
        .map(|f| {
            let written = f.written.iter().map(crate::row::key_text).collect();
            (f.table.as_str(), written, f.gone.len())
        })
        .collect();
    assert_eq!(written, [("logs", vec![format!("{a}|{old}")], 0)]);
    let again = server.receive_from_former(a, &late).await.unwrap();
    assert_eq!(receipted(&again), [7], "sent again, receipted again");

    let kept: Vec<(Uuid, Uuid, String)> =
        sqlx::query_as("SELECT replica_id, id, value FROM fixture.logs ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        kept,
        [
            (a, both, "one".to_owned()),
            (a, old, "three".to_owned()),
            (a, new, "two".to_owned()),
        ]
    );
    assert_eq!(wire.filed(a), [7], "the holder's receipt, and no other");
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 0);
}

/// The warnings logged while it is the default, each as its fields.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 += &format!("{field}={value:?} ");
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// What a former holder may not say is left out with a log of each table: the
/// rows of one that is no record's, and every delete.
#[test]
fn what_is_not_a_former_holders_to_say_is_left_out_and_logged() {
    let a = Uuid::now_v7();
    let mut up =
        envelope::Up::decode(logs(1, a, &[(Uuid::now_v7(), "one")], &[Uuid::now_v7()]).as_slice())
            .unwrap();
    up.tables.push(WireTable {
        table: "items".to_owned(),
        upserts: vec![Vec::new(), Vec::new()],
        ..WireTable::default()
    });
    let warnings = Warnings::default();
    let left =
        tracing::subscriber::with_default(warnings.clone(), || filing::records(&codecs(), a, up));
    let left: Vec<(&str, usize, usize)> = left
        .tables
        .iter()
        .map(|t| (t.table.as_str(), t.upserts.len(), t.deletes.len()))
        .collect();
    assert_eq!(left, [("logs", 1, 0)]);
    let logged = warnings.0.lock().unwrap();
    assert_eq!(logged.len(), 2, "{logged:?}");
    for (line, said) in logged.iter().zip([
        ["table=\"logs\"", "rows=0", "deletes=1"],
        ["table=\"items\"", "rows=2", "deletes=0"],
    ]) {
        assert!(said.iter().all(|s| line.contains(s)), "{line}");
    }
}

/// How a replica says one of its parts is now: a record with a version, so a
/// row that is not older replaces the one the server has.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "states",
    schema = "fixture",
    mirror = "record",
    key = "replica_id, id",
    origin = "replica_id"
)]
struct State {
    replica_id: Uuid,
    id: Uuid,
    value: String,
    #[row(version)]
    seen: i64,
}

/// An upload of `rows` of `states`: each its id, its value and its version.
fn states(number: u64, replica: Uuid, rows: &[(Uuid, &str, i64)]) -> envelope::Up {
    envelope::Up {
        tables: vec![WireTable {
            table: "states".to_owned(),
            upserts: rows
                .iter()
                .map(|(id, value, seen)| {
                    serde_json::json!({
                        "replica_id": replica, "id": id, "value": value, "seen": seen.to_string(),
                    })
                    .to_string()
                    .into_bytes()
                })
                .collect(),
            keys: rows
                .iter()
                .map(|(id, ..)| envelope::Key {
                    parts: vec![replica.to_string(), id.to_string()],
                })
                .collect(),
            ..WireTable::default()
        }],
        uploads: vec![number],
        protocol: envelope::PROTOCOL,
        ..envelope::Up::default()
    }
}

/// A record that says how the replica is now is its present holder's to say:
/// a former holder's row, though its version is newer, is left out and
/// receipted, and what the present one said stays, whether it comes in an
/// upload or was already in the inbox.
#[sqlx::test(migrations = false)]
async fn a_holder_only_record_is_filed_from_the_present_holder_alone(pool: PgPool) {
    let (_, [a, _]) = world(&pool).await;
    sqlx::raw_sql(
        "CREATE TABLE fixture.states (replica_id UUID NOT NULL, id UUID NOT NULL, \
                                      value TEXT NOT NULL, seen BIGINT NOT NULL, \
                                      PRIMARY KEY (replica_id, id))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut codecs = codecs();
    codecs.push(Codec::json::<State>(None).holder_only());
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs)],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    let (now, gone) = (Uuid::now_v7(), Uuid::now_v7());
    server
        .receive(
            a,
            &states(1, a, &[(now, "the present one's", 1)]).encode_to_vec(),
        )
        .await
        .unwrap();

    let mut late = states(9, a, &[(now, "the former's", 2), (gone, "the former's", 2)]);
    late.tables.extend(
        envelope::Up::decode(upload(9, "readings", vec![reading(a, "history")]).as_slice())
            .unwrap()
            .tables,
    );
    let taken = server
        .receive_from_former(a, &late.encode_to_vec())
        .await
        .unwrap();
    assert_eq!(receipted(&taken), [9], "what is left out is receipted too");
    let filed: Vec<&str> = taken.filed.iter().map(|f| f.table.as_str()).collect();
    assert_eq!(filed, ["readings"], "a record of what happened is filed");

    // Kept while no build mirrored the table, and mirrored since as the
    // holder's alone.
    let unknown = upload(10, "elsewhere", vec![reading(a, "kept")]);
    server.receive_from_former(a, &unknown).await.unwrap();
    late.tables.truncate(1);
    let renamed = sqlx::query("UPDATE sync.inbox SET relation = 'states', upload = $1")
        .bind(late.encode_to_vec())
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(renamed.rows_affected(), 1);
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    refile(&server, &mut lock).await;
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 0);

    let kept: Vec<(Uuid, String)> = sqlx::query_as("SELECT id, value FROM fixture.states")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(kept, [(now, "the present one's".to_owned())]);
}

/// `holder_only` says nothing of a table a former holder's rows are never
/// taken of: the server refuses to start with it.
#[sqlx::test(migrations = false)]
async fn holder_only_of_a_table_that_is_no_record_is_refused(pool: PgPool) {
    world(&pool).await;
    let mut codecs = codecs();
    codecs[0] = Codec::new::<Item, ItemRow>(to_wire, from_wire, None).holder_only();
    let refused = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs)],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .map(|_| ());
    assert!(
        matches!(&refused, Err(Error::Misuse(why)) if why.contains("`items`: `holder_only`")),
        "{refused:?}"
    );
}

/// What of a former holder's records cannot be filed waits in the inbox
/// beside the holder's, neither in place of the other nor counted against it,
/// and is filed after a fix without a word on when the replica was last
/// filed from.
#[sqlx::test(migrations = false)]
async fn a_former_holders_unfiled_records_are_kept_apart_from_the_holders(pool: PgPool) {
    let (_, [a, _]) = world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        Settings {
            inbox: NonZeroU32::new(1).unwrap(),
            ..settings()
        },
    )
    .await
    .unwrap();
    let row = reading(a, "poison");
    let kept = || {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, bool>("SELECT former FROM sync.inbox ORDER BY former")
                .fetch_all(&pool)
                .await
                .unwrap()
        }
    };
    let taken = server
        .receive_from_former(a, &upload(1, "readings", vec![row.clone()]))
        .await
        .unwrap();
    assert_eq!(receipted(&taken), [1], "kept, so receipted");
    assert_eq!(kept().await, [true]);
    server
        .receive(a, &upload(1, "readings", vec![row.clone()]))
        .await
        .expect("the former holder's part fills none of the replica's");
    assert_eq!(kept().await, [false, true], "the row once from each");
    let full = server
        .receive_from_former(a, &upload(2, "readings", vec![reading(a, "poison")]))
        .await;
    assert!(matches!(&full, Err(e) if e.is_transient()), "{full:?}");

    sqlx::query("DELETE FROM sync.inbox WHERE NOT former")
        .execute(&pool)
        .await
        .unwrap();
    BUGGY.set(false);
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    refile(&server, &mut lock).await;
    BUGGY.set(true);
    assert_eq!(kept().await, [false; 0]);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        1
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM sync.replicas WHERE filed IS NOT NULL"
        )
        .await,
        0
    );
}

/// A former holder's row of a table this build does not mirror is kept; once
/// a build mirrors the table, and not as a record, the row is let go of.
#[sqlx::test(migrations = false)]
async fn a_former_holders_row_of_a_table_mirrored_later_is_filed_only_as_a_record(pool: PgPool) {
    let (partition, [a, _]) = world(&pool).await;
    let row = ItemRow {
        id: Uuid::now_v7().to_string(),
        partition_id: partition.to_string(),
        name: "not its to say".to_owned(),
    };
    let mut up = envelope::Up::decode(
        upload(
            1,
            "elsewhere",
            vec![reading(a, "kept"), reading(a, "kept too")],
        )
        .as_slice(),
    )
    .unwrap();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    let taken = server
        .receive_from_former(a, &up.encode_to_vec())
        .await
        .unwrap();
    assert_eq!(receipted(&taken), [1]);
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 2);

    // As if the two had been kept under names a later build mirrors: one a
    // record's, one a catalog's.
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM sync.inbox ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    let item_key = envelope::Key {
        parts: vec![row.id.clone()],
    };
    let table = up.tables.pop().unwrap();
    for (id, name, key, bytes) in [
        (
            ids[0],
            "readings",
            table.keys[0].clone(),
            table.upserts[0].clone(),
        ),
        (ids[1], "items", item_key, row.encode_to_vec()),
    ] {
        let part = envelope::Up {
            tables: vec![WireTable {
                table: name.to_owned(),
                upserts: vec![bytes],
                keys: vec![key],
                ..WireTable::default()
            }],
            protocol: envelope::PROTOCOL,
            ..envelope::Up::default()
        };
        sqlx::query("UPDATE sync.inbox SET relation = $2, upload = $3 WHERE id = $1")
            .bind(id)
            .bind(name)
            .bind(part.encode_to_vec())
            .execute(&pool)
            .await
            .unwrap();
    }
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    refile(&server, &mut lock).await;
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 0);
    assert_eq!(
        (
            count(&pool, "SELECT count(*) FROM fixture.readings").await,
            count(&pool, "SELECT count(*) FROM fixture.items").await
        ),
        (1, 0)
    );
}

/// An upload from a former holder meets the refusals the replica's own does:
/// dropped without a receipt beyond the limits, from no replica or in no
/// protocol; sent again when it speaks a later one; kept whole and
/// receipted when filing it fails for good.
#[sqlx::test(migrations = false)]
async fn a_former_holders_upload_is_refused_as_the_replicas_own_is(pool: PgPool) {
    let (_, [a, b]) = world(&pool).await;
    let senders = Broken {
        pool: pool.clone(),
        failing: Arc::new(Mutex::new([b].into())),
    };
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        senders.clone(),
        Settings {
            limits: Limits::new(2, 8192).unwrap(),
            ..settings()
        },
    )
    .await
    .unwrap();
    let spoken = |protocol: u32| {
        let mut up =
            envelope::Up::decode(upload(4, "readings", vec![reading(a, "x")]).as_slice()).unwrap();
        up.protocol = protocol;
        up.encode_to_vec()
    };
    let stranger = Uuid::now_v7();
    for (sender, bytes) in [
        (
            a,
            upload(1, "readings", vec![reading(a, &"x".repeat(9000))]),
        ),
        (
            a,
            upload(2, "readings", (0..3).map(|_| reading(a, "x")).collect()),
        ),
        (a, vec![0xff]),
        (a, spoken(0)),
        (
            stranger,
            upload(3, "readings", vec![reading(stranger, "x")]),
        ),
    ] {
        let taken = server.receive_from_former(sender, &bytes).await.unwrap();
        assert!(
            taken.receipt.is_none() && taken.filed.is_empty(),
            "{taken:?}"
        );
    }
    let later = server
        .receive_from_former(a, &spoken(envelope::PROTOCOL + 1))
        .await;
    assert!(matches!(later, Err(Error::Protocol { .. })), "{later:?}");
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 0);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        0
    );

    let taken = server
        .receive_from_former(b, &upload(5, "readings", vec![reading(b, "kept")]))
        .await
        .unwrap();
    assert_eq!(receipted(&taken), [5]);
    assert!(taken.filed.is_empty());
    senders.failing.lock().unwrap().clear();
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    refile(&server, &mut lock).await;
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        1
    );
}

/// A replica that leaves what it was sent unconfirmed while nothing new goes
/// to it is provisioned again by the running server: the transport may have
/// lost it.
#[sqlx::test(migrations = false)]
async fn the_running_server_provisions_again_a_replica_silent_on_what_it_was_sent(pool: PgPool) {
    let (partition, [a, _]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        Settings {
            watch_every: Duration::from_millis(20),
            unconfirmed_after: Duration::from_millis(100),
            ..settings()
        },
    )
    .await
    .unwrap();
    item(&pool, partition, "lost on the way").await;
    until(&[&server], || async {
        wire.0
            .lock()
            .unwrap()
            .iter()
            .any(|(to, body)| *to == a && matches!(body, Body::EndSnapshot(_)))
    })
    .await;
}

/// Whatever a replica sends up — bytes that are no message, keys that are
/// none, sequences no message has, tables nobody mirrors, text with NUL in
/// it, from replicas it holds rows for or one it never heard of, with the
/// relay running in between — the server answers `Ok` or an error worth a
/// resend, answers an upload that names no protocol with nothing, and what
/// it keeps for the replica stays bounded by what it sent it: quarantined
/// rows are rows of a table it sends, no note but one provisioning per
/// replica, an inbox no larger than the rows and deletes that came, nothing
/// kept whole, and no acknowledgement past the last message sent.
#[sqlx::test(migrations = false)]
async fn whatever_a_replica_sends_up_the_server_never_stops_on_it(pool: PgPool) {
    use crate::envelope::{Backlog, Digest, Key, Rejected, TableBacklog, Up};
    let (partition, [a, b]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    for n in 0..4 {
        item(&pool, partition, &format!("item {n}")).await;
    }
    item(&pool, partition, "poison").await;
    while server.pass_now().await.unwrap().unwrap_or_default() > 0 {}
    let items: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM fixture.items")
        .fetch_all(&pool)
        .await
        .unwrap();
    let epoch: Uuid = sqlx::query_scalar("SELECT epoch FROM sync.epoch")
        .fetch_one(&pool)
        .await
        .unwrap();
    let last: i64 = sqlx::query_scalar("SELECT max(last_sequence) FROM sync.chains")
        .fetch_one(&pool)
        .await
        .unwrap();

    let mut walk = crate::fixtures::Walk(0x0BAD_5EED);
    let pick =
        |walk: &mut crate::fixtures::Walk, from: &[String]| from[walk.below(from.len())].clone();
    let mut parts: Vec<String> = items.iter().map(Uuid::to_string).collect();
    parts.extend(items.iter().map(|i| i.to_string().to_uppercase()));
    parts.extend(items.iter().map(|i| i.simple().to_string()));
    parts.extend(
        [
            a,
            b,
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
        ]
        .iter()
        .map(Uuid::to_string)
        .chain(
            [
                "",
                "not-a-key",
                "a\0b",
                "1",
                "-1",
                "99999999999999999999",
                "x|y",
            ]
            .map(str::to_owned),
        ),
    );
    // Text past what a btree entry takes, that does not compress: what a
    // sender may say is bounded only by the message.
    let long = |walk: &mut crate::fixtures::Walk, len: usize| -> String {
        (0..len / 16)
            .map(|_| format!("{:016x}", walk.next()))
            .collect()
    };
    parts.extend([
        long(&mut walk, 3200),
        format!("{}{}", items[0], long(&mut walk, 3200)),
    ]);
    let mut tables: Vec<String> = ["items", "readings", "logs", "nope", "", "it\0ems"]
        .map(str::to_owned)
        .to_vec();
    tables.extend([long(&mut walk, 3200), long(&mut walk, 6400)]);
    let epochs = [
        epoch.to_string(),
        epoch.to_string().to_uppercase(),
        Uuid::now_v7().to_string(),
        "junk\0".to_owned(),
        String::new(),
    ];
    let sequences = [
        0,
        1,
        last as u64,
        last as u64 + 1,
        i64::MAX as u64,
        i64::MAX as u64 + 1,
        u64::MAX,
    ];
    let mut came = 0i64;
    let stranger = Uuid::now_v7();
    for step in 0..300 {
        let sender = [a, b, stranger][walk.below(3)];
        if step % 20 == 19 {
            server.pass_now().await.unwrap();
        }
        let answers = wire.0.lock().unwrap().len();
        let bytes = if step % 10 == 0 {
            (0..walk.below(64)).map(|_| walk.below(256) as u8).collect()
        } else {
            let key = |walk: &mut crate::fixtures::Walk| Key {
                parts: (0..[1, 1, 0, 2][walk.below(4)])
                    .map(|_| pick(walk, &parts))
                    .collect(),
            };
            let row = |walk: &mut crate::fixtures::Walk| -> Vec<u8> {
                match walk.below(5) {
                    0 => reading(sender, "fine"),
                    1 => reading(sender, "poison"),
                    2 => reading(sender, "nul\0"),
                    3 => ItemRow {
                        id: Uuid::now_v7().to_string(),
                        partition_id: partition.to_string(),
                        name: "from below".into(),
                    }
                    .encode_to_vec(),
                    _ => (0..walk.below(16)).map(|_| walk.below(256) as u8).collect(),
                }
            };
            let up = Up {
                tables: (0..walk.below(3))
                    .map(|_| WireTable {
                        table: pick(&mut walk, &tables),
                        upserts: (0..walk.below(3)).map(|_| row(&mut walk)).collect(),
                        deletes: (0..walk.below(3)).map(|_| key(&mut walk)).collect(),
                        keys: (0..walk.below(3)).map(|_| key(&mut walk)).collect(),
                        restated: walk.below(2) == 0,
                        recorded: Vec::new(),
                        kept: Vec::new(),
                    })
                    .collect(),
                rejected: (0..walk.below(3))
                    .map(|_| Rejected {
                        held_back: false,
                        table: pick(&mut walk, &tables),
                        key: (walk.below(4) > 0).then(|| key(&mut walk)),
                        reason: "refused\0".into(),
                        epoch: epochs[walk.below(epochs.len())].clone(),
                        sequence: sequences[walk.below(sequences.len())],
                    })
                    .collect(),
                digests: (0..walk.below(3))
                    .map(|_| Digest {
                        table: pick(&mut walk, &tables),
                        count: [0, 1, u64::MAX][walk.below(3)],
                        fingerprint: walk.next(),
                    })
                    .collect(),
                epoch: epochs[walk.below(epochs.len())].clone(),
                sequence: sequences[walk.below(sequences.len())],
                uploads: (0..walk.below(3)).map(|_| walk.next()).collect(),
                protocol: [0, 1, 1, 1, 2, u32::MAX][walk.below(6)],
                backlog: (walk.below(3) == 0).then(|| Backlog {
                    tables: vec![TableBacklog {
                        table: pick(&mut walk, &tables),
                        unsent: [0, 5, u64::MAX][walk.below(3)],
                        unfiled: 1,
                        set_aside: 0,
                        oldest_ms: [0, 1, u64::MAX][walk.below(3)],
                    }],
                }),
                nonce: [0, 1, walk.next(), u64::MAX][walk.below(4)],
                mac: (0..walk.below(20)).map(|_| walk.below(256) as u8).collect(),
                gap: [0, 0, 1, walk.next(), u64::MAX][walk.below(5)],
                keepalive_ms: [0, 60_000, u64::MAX][walk.below(3)],
                versions: (0..walk.below(3))
                    .map(|_| crate::envelope::TableVersion {
                        table: pick(&mut walk, &tables),
                        version: ["", "2", "\0"][walk.below(3)].into(),
                    })
                    .collect(),
            };
            came += up
                .tables
                .iter()
                .map(|t| (t.upserts.len() + t.deletes.len()) as i64)
                .sum::<i64>();
            up.encode_to_vec()
        };

        match server.receive(sender, &bytes).await {
            Ok(_) => {}
            Err(e) => assert!(
                matches!(e, Error::Protocol { .. }),
                "step {step}: an error that is no reason to resend: {e}"
            ),
        }
        if Up::decode(bytes.as_slice()).is_ok_and(|up| up.protocol == 0) {
            assert_eq!(
                wire.0.lock().unwrap().len(),
                answers,
                "step {step}: an upload that names no protocol is answered"
            );
        }

        let quarantined: Vec<(Uuid, String, String)> =
            sqlx::query_as("SELECT replica_id, relation, row_key FROM sync.quarantine")
                .fetch_all(&pool)
                .await
                .unwrap();
        for (replica, table, key) in quarantined {
            assert!(
                [a, b, stranger].contains(&replica)
                    && table == "items"
                    && Uuid::parse_str(&key).is_ok_and(|k| k.to_string() == key),
                "step {step}: quarantined what is no row it is sent: {replica} {table} {key:?}"
            );
        }
        assert_eq!(
            count(
                &pool,
                // A replica that says it maps a table at the version
                // declared, having said another, is refreshed.
                "SELECT count(*) FROM sync.notes WHERE done_at IS NULL \
                   AND kind NOT IN ('resync', 'refresh')"
            )
            .await,
            0,
            "step {step}"
        );
        assert!(
            count(&pool, "SELECT coalesce(max(n), 0) FROM (SELECT count(*) AS n FROM sync.notes WHERE done_at IS NULL AND kind = 'refresh' GROUP BY replica_id, relation) c").await <= 1,
            "step {step}: one refresh per replica and table at most"
        );
        assert!(
            count(&pool, "SELECT coalesce(max(n), 0) FROM (SELECT count(*) AS n FROM sync.notes WHERE done_at IS NULL AND kind = 'resync' GROUP BY replica_id) c").await <= 1,
            "step {step}: one provisioning per replica at most"
        );
        assert_eq!(
            count(
                &pool,
                "SELECT count(*) FROM sync.inbox WHERE reason LIKE 'filing its upload failed%'"
            )
            .await,
            0,
            "step {step}: an upload kept whole: filing failed on what it should set aside"
        );
        assert!(
            count(&pool, "SELECT count(*) FROM sync.inbox").await <= came,
            "step {step}: the inbox holds more than came"
        );
        assert_eq!(
            count(
                &pool,
                "SELECT count(*) FROM sync.inbox WHERE relation IN ('items', 'readings', 'logs') \
                   AND row_key !~ '^[0-9a-f-]{36}(\\|[0-9a-f-]{36})?$'"
            )
            .await,
            0,
            "step {step}: kept a key that is not its mirrored table's"
        );
        assert_eq!(
            count(
                &pool,
                "SELECT count(*) FROM sync.replicas r LEFT JOIN sync.chains c USING (replica_id) \
                  WHERE r.applied_sequence > c.last_sequence \
                     OR (r.applied_sequence IS NOT NULL AND c.last_sequence IS NULL)"
            )
            .await,
            0,
            "step {step}: acknowledged past what was sent"
        );
    }
}

/// A host spawns what the server runs, and answers from handlers whose
/// futures must be `Send`: every future a host gets from the server is.
#[sqlx::test(migrations = false)]
async fn what_a_host_spawns_can_be_spawned(pool: PgPool) {
    fn spawnable<T: Send>(_: T) {}
    world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server");
    spawnable(server.run(std::future::pending()));
    spawnable(server.receive(Uuid::nil(), &[]));
    spawnable(server.pass_now());
    spawnable(server.begin());
    spawnable(Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    ));
    spawnable(Server::install(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    ));
    let mut conn = pool.acquire().await.unwrap();
    spawnable(crate::plan::note_resync(&mut conn, Uuid::nil(), None));

    spawnable(Engine::triggers(
        &mut conn,
        &[crate::plan::Audience::new("test", REPLICAS, codecs())],
    ));
    spawnable(crate::row::upsert::<Item>(&mut conn, Vec::new()));
    spawnable(crate::row::get_by_keys::<Item>(&mut conn, &[]));
    let engine = server.engine();
    let scope = crate::status::Scope::All;
    spawnable(engine.overview(&mut conn, scope, 1));
    spawnable(engine.listing(&mut conn, scope, None, crate::status::Page::new(0, 1)));
    spawnable(engine.health(&mut conn, scope, 1));
    spawnable(engine.progress(&mut conn, scope));
    spawnable(engine.row_progress(&mut conn, scope, "items", ""));
    spawnable(engine.wishes(&mut conn, scope, None, crate::status::Page::new(0, 1)));
    use crate::conformance::Screen;
    let screen = Screen {
        replica_id: Uuid::nil(),
        id: Uuid::nil(),
        level: 0,
        revision: 0,
    };
    let key = crate::row::Row::key(&screen);
    spawnable(server.desire(&mut conn, screen, None));
    spawnable(server.withdraw::<Screen>(&mut conn, &key));
    spawnable(server.wishes::<Screen>(&mut conn, &[key]));
}

/// Settings a server cannot run with are refused when it is built: a wait
/// of nothing, which would spin, or give up on what it waits for at once;
/// a comparison longer than the database can bound a statement by.
#[sqlx::test(migrations = false)]
async fn a_server_refuses_settings_it_cannot_run_with(pool: PgPool) {
    world(&pool).await;
    /// A setting made zero, or too long.
    type Zeroed = (&'static str, fn(&mut Settings));
    fn turns(bytes: u64) -> Option<Turns> {
        Some(Turns::new(
            NonZeroU32::MIN,
            std::num::NonZeroU64::new(bytes).unwrap(),
        ))
    }
    let cases: [Zeroed; 15] = [
        ("turns.lapse_after", |s| {
            s.turns = turns(1 << 24).map(|turns| Turns {
                lapse_after: Duration::ZERO,
                ..turns
            });
        }),
        ("turns.unconfirmed_bytes", |s| {
            s.turns = turns(s.limits.bytes() as u64 - 1);
        }),
        ("turns.unconfirmed_bytes", |s| {
            s.turns = turns(s.outbox_bytes.get());
        }),
        ("idle", |s| s.idle = Duration::ZERO),
        ("send_timeout", |s| s.send_timeout = Duration::ZERO),
        ("unconfirmed_after", |s| {
            s.unconfirmed_after = Duration::ZERO
        }),
        ("standby", |s| s.standby = Duration::ZERO),
        ("retry_every", |s| s.retry_every = Duration::ZERO),
        ("prune_after", |s| s.prune_after = Duration::ZERO),
        ("watch_every", |s| s.watch_every = Duration::ZERO),
        ("stuck_after", |s| s.stuck_after = Duration::ZERO),
        ("behind_after", |s| s.behind_after = Duration::ZERO),
        ("compare_timeout", |s| s.compare_timeout = Duration::ZERO),
        ("compare_timeout", |s| s.compare_timeout = Duration::MAX),
        ("compare_timeout", |s| {
            s.compare_timeout = Duration::from_millis(u64::from(i32::MAX.unsigned_abs()) + 1);
        }),
    ];
    for (what, set) in cases {
        let mut wrong = settings();
        set(&mut wrong);
        let refused = Server::new(
            pool.clone(),
            vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
            Wire::default(),
            Anyone::new(pool.clone()),
            wrong,
        )
        .await;
        match refused {
            Err(Error::Misuse(why)) => assert!(why.contains(what), "{what}: {why}"),
            Err(e) => panic!("{what}: refused for another reason: {e}"),
            Ok(_) => panic!("{what}: not refused"),
        }
    }
}

/// The relay keeps what a status judges by where every process reads it,
/// with when it started listening, once it takes its lock; a server only
/// built — a process that reads a status, or files what replicas send —
/// writes none of it, whatever it was built with.
#[sqlx::test(migrations = false)]
async fn the_relay_keeps_what_a_status_judges_by(pool: PgPool) {
    world(&pool).await;
    let mut set = settings();
    set.behind_after = Duration::from_secs(7 * 60);
    set.silent_after_keepalives = std::num::NonZeroU32::new(5).unwrap();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        set,
    )
    .await
    .unwrap();
    let kept = || async {
        sqlx::query_as::<_, (String, i32, bool)>(
            "SELECT behind_after::text, silent_after_keepalives, \
                    started_at > now() - interval '1 minute' FROM sync.settings",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let unset: (String, i32, Option<bool>) = sqlx::query_as(
        "SELECT behind_after::text, silent_after_keepalives, started_at IS NOT NULL FROM sync.settings",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        unset,
        ("00:02:00".to_owned(), 3, Some(false)),
        "a server only built writes nothing"
    );
    until(&[&server], || async {
        sqlx::query_scalar::<_, bool>("SELECT started_at IS NOT NULL FROM sync.settings")
            .fetch_one(&pool)
            .await
            .unwrap()
    })
    .await;
    assert_eq!(kept().await, ("00:07:00".to_owned(), 5, true));
}

/// An upload beyond the server's limits — more bytes, or more rows and
/// rejections together than a message carries — or from a sender that is no replica
/// is dropped unanswered: nothing of it filed, nothing recorded of its
/// sender. One within them is filed.
#[sqlx::test(migrations = false)]
async fn an_upload_beyond_the_limits_or_from_no_replica_is_dropped_unanswered(pool: PgPool) {
    let (_, [a, _]) = world(&pool).await;
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        Anyone::new(pool.clone()),
        Settings {
            limits: Limits::new(2, 8192).unwrap(),
            ..settings()
        },
    )
    .await
    .unwrap();
    let rejected = |n: usize| envelope::Up {
        rejected: (0..n)
            .map(|_| envelope::Rejected {
                table: "items".to_owned(),
                ..envelope::Rejected::default()
            })
            .collect(),
        uploads: vec![9],
        protocol: envelope::PROTOCOL,
        ..envelope::Up::default()
    };
    let stranger = Uuid::now_v7();
    for (sender, bytes) in [
        (
            a,
            upload(1, "readings", vec![reading(a, &"x".repeat(9000))]),
        ),
        (
            a,
            upload(
                2,
                "readings",
                (0..3).map(|_| reading(a, "one of three")).collect(),
            ),
        ),
        (a, rejected(3).encode_to_vec()),
        (a, {
            let mut up = envelope::Up::decode(
                upload(3, "readings", vec![reading(a, "one, and two rejections")]).as_slice(),
            )
            .unwrap();
            up.rejected = rejected(2).rejected;
            up.encode_to_vec()
        }),
        (
            stranger,
            upload(4, "readings", vec![reading(stranger, "a stranger's")]),
        ),
    ] {
        assert!(server.receive(sender, &bytes).await.unwrap().is_empty());
    }
    assert!(wire.filed(a).is_empty() && wire.filed(stranger).is_empty());
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        0
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM sync.inbox").await, 0);
    let recorded: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync.replicas WHERE replica_id = $1")
            .bind(stranger)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        recorded, 0,
        "nothing recorded of a sender that is no replica"
    );

    server
        .receive(
            a,
            &upload(5, "readings", (0..2).map(|_| reading(a, "two")).collect()),
        )
        .await
        .unwrap();
    assert_eq!(wire.filed(a), [5]);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        2
    );
}

/// A transport that never answers the server's answer to an upload: the
/// upload comes again, rather than holding its handler for ever.
#[sqlx::test(migrations = false)]
async fn an_answer_the_transport_never_takes_has_the_upload_come_again(pool: PgPool) {
    struct Silent;
    impl Transport for Silent {
        async fn send(&self, _audience: &str, _: Uuid, _: Vec<u8>, _: &str) -> Result<(), Error> {
            std::future::pending().await
        }
    }
    let (_, [a, _]) = world(&pool).await;
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Silent,
        Anyone::new(pool.clone()),
        Settings {
            send_timeout: Duration::from_millis(50),
            ..settings()
        },
    )
    .await
    .unwrap();
    let answered = server
        .receive(a, &upload(1, "readings", vec![reading(a, "kept")]))
        .await;
    assert!(
        matches!(&answered, Err(e) if e.is_transient()),
        "{answered:?}"
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM fixture.readings").await,
        1
    );
}

/// A relation of replicas that names one twice — a view joining it to two
/// rows — holds no pass back: the replica is one, provisioned once.
#[sqlx::test(migrations = false)]
async fn a_replica_named_twice_by_its_relation_is_one(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    sqlx::raw_sql(
        "CREATE VIEW fixture.twice AS SELECT * FROM fixture.t_replicas \
         UNION ALL SELECT * FROM fixture.t_replicas",
    )
    .execute(&pool)
    .await
    .unwrap();
    let wire = Wire::default();
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new(
            "test",
            Replicas::new("fixture.twice", "t_replicas")
                .live("live")
                .partitioned_by("partition_id"),
            codecs(),
        )],
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .unwrap();
    item(&pool, partition, "one").await;
    while server.pass_now().await.unwrap().unwrap_or_default() > 0 {}
    assert_eq!(wire.items(a), ["one"]);
    assert_eq!(wire.items(b), ["one"]);
}

/// Senders the host knows as the test says: the rest are no one it knows.
#[derive(Clone)]
struct Known {
    pool: PgPool,
    known: Arc<Mutex<std::collections::BTreeSet<Uuid>>>,
}

impl Senders for Known {
    type Known = ();

    async fn known(&self, _audience: &str, replica: Uuid) -> Result<Option<()>, Error> {
        Ok(self.known.lock().unwrap().contains(&replica).then_some(()))
    }

    async fn filing(&self, _known: &()) -> Result<Transaction<'static, Postgres>, Error> {
        Ok(self.pool.begin().await?)
    }
}

/// A replica whose uploads the server cannot file keeps at most so many of
/// them in the inbox: past that its uploads come again, waiting on it. The
/// inbox is filed again a page at a time, beside the passes; what a sender
/// the host no longer knows uploaded waits, and is dropped once it waited
/// `prune_after`.
#[sqlx::test(migrations = false)]
async fn the_inbox_is_bounded_per_replica_filed_a_page_at_a_time_and_pruned_of_strangers(
    pool: PgPool,
) {
    let (_, [a, b]) = world(&pool).await;
    let wire = Wire::default();
    let senders = Known {
        pool: pool.clone(),
        known: Arc::new(Mutex::new([a, b].into())),
    };
    let server = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        wire.clone(),
        senders.clone(),
        Settings {
            inbox: NonZeroU32::new(2).unwrap(),
            batch: NonZeroU32::new(1).unwrap(),
            ..settings()
        },
    )
    .await
    .unwrap();
    for number in 1..=2 {
        server
            .receive(a, &upload(number, "readings", vec![reading(a, "poison")]))
            .await
            .unwrap();
    }
    server
        .receive(b, &upload(9, "readings", vec![reading(b, "poison")]))
        .await
        .unwrap();
    let full = server
        .receive(a, &upload(3, "readings", vec![reading(a, "poison")]))
        .await;
    assert!(matches!(&full, Err(e) if e.is_transient()), "{full:?}");
    assert_eq!(wire.filed(a), [1, 2], "the third is not answered");
    let kept = |replica: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM sync.inbox WHERE replica_id = $1")
                .bind(replica)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        (kept(a).await, kept(b).await),
        (2, 1),
        "a's part is full, b's is not"
    );

    BUGGY.set(false);
    senders.known.lock().unwrap().remove(&b);
    let mut lock = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    assert_eq!(refile(&server, &mut lock).await, 3, "one upload a page");
    assert_eq!(
        (kept(a).await, kept(b).await),
        (0, 1),
        "a's filed, and b's waits for the host to know b again"
    );
    sqlx::query("UPDATE sync.inbox SET first_at = now() - interval '31 days'")
        .execute(&pool)
        .await
        .unwrap();
    refile(&server, &mut lock).await;
    assert_eq!(kept(b).await, 0, "waited too long: dropped");
    BUGGY.set(true);
}

/// A server left at its defaults takes every upload a replica left at its
/// own builds: both take the one default.
#[test]
fn a_servers_default_limits_are_the_replicas() {
    assert_eq!(Settings::default().limits, Limits::default());
}

/// Through a pooler in transaction mode a relay's transaction can run on a
/// server process that does not hold its lock: it is refused, rather than
/// recording beside the process that does.
#[sqlx::test(migrations = false)]
async fn a_transaction_on_a_connection_without_the_lock_is_refused(pool: PgPool) {
    world(&pool).await;
    let held = Lock::take(&pool, LOCK_KEY).await.unwrap().unwrap();
    let mut elsewhere = Lock {
        conn: pool.acquire().await.unwrap().detach(),
    };
    let refused = elsewhere
        .fenced("BEGIN", None)
        .await
        .err()
        .map(|e| e.to_string());
    assert!(
        refused
            .as_deref()
            .is_some_and(|why| why.contains("session pooling")),
        "{refused:?}"
    );
    assert!(!elsewhere.still_held().await, "nor counts as held");
    held.release(LOCK_KEY).await;
}

/// The watch warns of a replica as it falls silent, not on every pass for as
/// long as it stays so — whichever replicas it named, and however many fell
/// silent at once: it names some, and says how many more.
#[test]
fn the_watch_warns_of_a_replica_as_it_falls_silent() {
    use crate::status::Silent;
    let ids: Vec<Uuid> = (0..9).map(|_| Uuid::now_v7()).collect();
    let [a, b, c] = [ids[0], ids[1], ids[2]];
    let at = Utc::now();
    let silent = |named: &[Uuid]| -> Vec<Silent> {
        named
            .iter()
            .map(|&replica| Silent {
                replica,
                last_heard_at: at,
            })
            .collect()
    };
    let fell = |silenced: &mut Silenced, silent: &[Silent]| {
        let (fell, more) = silenced.since(silent);
        (fell.iter().map(|s| s.replica).collect::<Vec<_>>(), more)
    };
    let mut silenced = Silenced::default();
    assert_eq!(fell(&mut silenced, &silent(&[a])), (vec![a], 0));
    assert_eq!(
        fell(&mut silenced, &silent(&[a])),
        (vec![], 0),
        "still silent"
    );
    assert_eq!(fell(&mut silenced, &silent(&[a, b])), (vec![b], 0));
    let (named, more) = fell(&mut silenced, &silent(&ids));
    assert_eq!(
        (named, more),
        (ids[2..7].to_vec(), 2),
        "seven fell silent at once: five named, two more"
    );
    assert_eq!(
        fell(&mut silenced, &silent(&ids)),
        (vec![], 0),
        "the two not named are not taken for newly silent the next time"
    );
    assert_eq!(fell(&mut silenced, &silent(&[])), (vec![], 0));
    assert_eq!(
        fell(&mut silenced, &silent(&[a, c])),
        (vec![a, c], 0),
        "silent again"
    );
}

/// What the host files with the items filed: nothing, here.
fn nothing<'c>(
    _: &'c mut Conn,
    _: &'c [Item],
    _: &'c (),
) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'c>> {
    Box::pin(async { Ok(()) })
}

/// What the host files with the readings filed: nothing, here.
fn none_read<'c>(
    _: &'c mut Conn,
    _: &'c [Reading],
    _: &'c (),
) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'c>> {
    Box::pin(async { Ok(()) })
}

/// A codec given what files rows of another table, what files rows of a
/// table replicas never write, or two, is the host's mistake: the server
/// refuses to be built with it, naming it, rather than filing a table
/// without what the host files with it.
#[test]
fn the_server_refuses_a_codec_given_a_filing_it_cannot_run() {
    let readings =
        || Codec::<()>::new::<Reading, ReadingRow>(reading_to_wire, reading_from_wire, None);
    let items = || Codec::<()>::new::<Item, ItemRow>(to_wire, from_wire, None);
    for (codec, what) in [
        (readings().filed(nothing), "takes rows of another type"),
        (items().filed(nothing), "replicas never write"),
        (
            readings().filed(none_read).filed(none_read),
            "the table's second",
        ),
    ] {
        let audience = Audience::new("registers", REPLICAS, vec![codec]);
        match with_wishes(vec![audience]) {
            Err(Error::Misuse(why)) => {
                assert!(why.contains(what), "{what}: {why}");
                assert!(why.contains("`filed` of"), "{why}");
            }
            other => panic!("{what}: {other:?}"),
        }
    }
    assert!(with_wishes(vec![Audience::new(
        "registers",
        REPLICAS,
        vec![readings().filed(none_read)]
    )])
    .is_ok());
}

/// A server built on the engine another read from the same schema relays as
/// that one does, with nothing read from the catalog again.
#[sqlx::test(migrations = false)]
async fn a_server_on_another_ones_engine_relays_as_it_does(pool: PgPool) {
    let (partition, [a, _]) = world(&pool).await;
    let audiences = || vec![crate::plan::Audience::new("test", REPLICAS, codecs())];
    let first = Server::new(
        pool.clone(),
        audiences(),
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the first server");
    let wire = Wire::default();
    let second = Server::with_engine(
        pool.clone(),
        first.engine().clone(),
        audiences(),
        wire.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .expect("a server on the first one's engine");
    drop(first);
    item(&pool, partition, "shared").await;
    until(&[&second], || async { wire.items(a) == ["shared"] }).await;
    assert_eq!(wire.items(a), ["shared"]);
}

/// An engine is taken only over the declarations it was built from.
#[sqlx::test(migrations = false)]
async fn an_engine_refuses_other_audiences(pool: PgPool) {
    world(&pool).await;
    let first = Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the first server");
    let other = Server::with_engine(
        pool.clone(),
        first.engine().clone(),
        vec![crate::plan::Audience::new("other", REPLICAS, codecs())],
        Wire::default(),
        Anyone::new(pool.clone()),
        settings(),
    );
    assert!(
        matches!(other, Err(Error::Misuse(ref m)) if m.contains("other audiences")),
        "{other:?}"
    );
}

#[cfg(feature = "testkit")]
#[path = "testkit_tests.rs"]
mod testkit_tests;

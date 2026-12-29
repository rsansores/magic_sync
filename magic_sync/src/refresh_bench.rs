//! The size of a refresh's batch, measured (`Settings::refresh_batch`): for
//! each size, on a wide table and a narrow one, a refresh where every row
//! held changed and one where none did, with live edits made all along.
//! Ignored by default; the command in CONTRIBUTING.md runs it and prints a
//! line per size: how long a pass that carries a batch takes, how long a
//! live edit waits to be recorded (p50, p95, most), how long the pass's
//! transaction holds its locks, the relay's peak memory, the largest
//! message against the transport's limit, and rows per second over the
//! whole refresh. The book's "Changing the schema without resending" keeps
//! the results, and the size chosen: the largest whose p95 wait is a second
//! or less.

use crate::plan::{Allowed, Declared, Engine, Replicas};
use crate::relay::{Bound, Relay, Transport, BUFFERED};
use crate::row::Table;
use crate::wire::Codec;
use crate::Error;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

const REPLICAS: Replicas = Replicas::new("bench.replicas", "replicas")
    .live("live")
    .partitioned_by("partition_id");

/// Rows of each table, and replicas holding each.
const ROWS: usize = 60_000;
const HOLDERS: usize = 2;

/// A wide row: a customer with its address and its tax data, as the widest
/// table an ERP holds.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "customers",
    schema = "bench",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Customer {
    id: Uuid,
    partition_id: Uuid,
    code: String,
    name: String,
    legal_name: String,
    tax_id: String,
    tax_regime: String,
    tax_use: String,
    email: String,
    phone: String,
    street: String,
    exterior: String,
    interior: Option<String>,
    neighborhood: String,
    city: String,
    county: String,
    state: String,
    country: String,
    postal_code: String,
    contact: String,
    contact_phone: String,
    credit_limit: i64,
    credit_days: i32,
    price_list: String,
    seller: String,
    route: String,
    notes: Option<String>,
    revision: i64,
}

/// A narrow row, as a control.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "units",
    schema = "bench",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Unit {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

/// What live edits change, beside the refresh.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "pings",
    schema = "bench",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Ping {
    id: Uuid,
    partition_id: Uuid,
    n: i64,
}

const SCHEMA: &str = "
CREATE SCHEMA bench;
CREATE TABLE bench.replicas (id UUID PRIMARY KEY, partition_id UUID NOT NULL, live BOOLEAN NOT NULL);
CREATE TABLE bench.customers (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, code TEXT NOT NULL, name TEXT NOT NULL,
    legal_name TEXT NOT NULL, tax_id TEXT NOT NULL, tax_regime TEXT NOT NULL, tax_use TEXT NOT NULL,
    email TEXT NOT NULL, phone TEXT NOT NULL, street TEXT NOT NULL, exterior TEXT NOT NULL,
    interior TEXT, neighborhood TEXT NOT NULL, city TEXT NOT NULL, county TEXT NOT NULL,
    state TEXT NOT NULL, country TEXT NOT NULL, postal_code TEXT NOT NULL, contact TEXT NOT NULL,
    contact_phone TEXT NOT NULL, credit_limit BIGINT NOT NULL, credit_days INTEGER NOT NULL,
    price_list TEXT NOT NULL, seller TEXT NOT NULL, route TEXT NOT NULL, notes TEXT,
    revision BIGINT NOT NULL);
CREATE TABLE bench.units (id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL);
CREATE TABLE bench.pings (id UUID PRIMARY KEY, partition_id UUID NOT NULL, n BIGINT NOT NULL);
";

/// A transport that keeps nothing but the size of what it is given.
#[derive(Default)]
struct Sink {
    largest: AtomicUsize,
    messages: AtomicUsize,
}

impl Transport for Sink {
    fn send(
        &self,
        _audience: &str,
        _replica: Uuid,
        message: Vec<u8>,
        _id: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        self.largest.fetch_max(message.len(), Ordering::Relaxed);
        self.messages.fetch_add(1, Ordering::Relaxed);
        async { Ok(()) }
    }
}

fn codecs() -> Vec<Codec<()>> {
    crate::wish::with_wishes(vec![
        Codec::json::<Customer>(None),
        Codec::json::<Unit>(None),
        Codec::json::<Ping>(None),
    ])
    .expect("the codecs")
}

/// The relay's peak resident memory since it was last cleared, in bytes,
/// clearing it: Linux's `VmHWM`.
fn peak_memory() -> usize {
    let peak = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<usize>().ok())
        })
        .unwrap_or(0)
        * 1024;
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    peak
}

fn quantile(sorted: &[Duration], q: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    let at = ((sorted.len() - 1) as f64 * q).round() as usize;
    sorted[at]
}

/// What one refresh measured.
struct Measured {
    passes: usize,
    pass: Vec<Duration>,
    waits: Vec<Duration>,
    locked: Duration,
    memory: usize,
    largest: usize,
    rows: usize,
    sent: usize,
    took: Duration,
}

/// One refresh of `table` at `batch` keys a pass, every row held changed
/// (`all`) or none, with an edit of a ping every few milliseconds beside it.
async fn refresh(
    pool: &crate::DbPool,
    engine: &Engine,
    codecs: &[Codec<()>],
    table: &str,
    batch: i64,
    all: bool,
) -> Measured {
    // The fingerprints as the rows are sent now — or all of them other.
    sqlx::raw_sql(&format!(
        "UPDATE sync.held SET sent_hash = {} WHERE relation = '{table}'",
        if all { "0" } else { "sent_hash" }
    ))
    .execute(pool)
    .await
    .expect("fingerprints");
    sqlx::query(
        "INSERT INTO sync.notes (kind, relation, audience) VALUES ('refresh', $1, 'bench')",
    )
    .bind(table)
    .execute(pool)
    .await
    .expect("a refresh");
    let relay = Relay {
        engine,
        codecs: vec![codecs],
        limits: crate::envelope::Limits::default(),
        batch: 500,
        timeout: Duration::from_secs(30),
        backoff: crate::run::Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
        bound: Bound {
            messages: i64::MAX,
            bytes: i64::MAX,
        },
        concurrency: 8,
        buffered: BUFFERED,
        refresh_batch: batch,
        turns: None,
    };
    let sink = Sink::default();
    // Live edits, every few milliseconds, each with when it was made.
    let edits: Arc<Mutex<Vec<(i64, Instant)>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let editor = {
        let (pool, edits, stop) = (pool.clone(), edits.clone(), stop.clone());
        tokio::spawn(async move {
            let mut n = 0_i64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let made = Instant::now();
                let mut conn = pool.acquire().await.expect("a connection");
                sqlx::query("UPDATE bench.pings SET n = $1")
                    .bind(n)
                    .execute(&mut *conn)
                    .await
                    .expect("an edit");
                let note: i64 = sqlx::query_scalar("SELECT currval('sync.notes_id_seq')")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("its note");
                drop(conn);
                edits.lock().unwrap().push((note, made));
                tokio::time::sleep(Duration::from_millis(7)).await;
            }
        })
    };
    let mut waits = Vec::new();
    let mut measured = Measured {
        passes: 0,
        pass: Vec::new(),
        waits: Vec::new(),
        locked: Duration::ZERO,
        memory: 0,
        largest: 0,
        rows: 0,
        sent: 0,
        took: Duration::ZERO,
    };
    peak_memory();
    let began = Instant::now();
    loop {
        let started = Instant::now();
        let mut tx = pool.begin().await.expect("a transaction");
        engine.observe(&mut tx).await.expect("observed");
        tx.commit().await.expect("commit");
        let locked = Instant::now();
        let mut tx = pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await
            .expect("a transaction");
        let outcome = relay.record(&mut tx).await.expect("recorded");
        tx.commit().await.expect("commit");
        measured.locked = measured.locked.max(locked.elapsed());
        let mut conn = pool.acquire().await.expect("a connection");
        relay.publish(&mut conn, &sink).await.expect("published");
        let ended = Instant::now();
        measured.pass.push(ended - started);
        measured.passes += 1;
        measured.rows += outcome.refreshed;
        measured.sent += outcome.resent;
        // The edits this pass recorded, waited for since they were made.
        let done: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM sync.notes WHERE relation = 'pings' AND done_at IS NOT NULL",
        )
        .fetch_all(pool)
        .await
        .expect("done");
        let done: std::collections::BTreeSet<i64> = done.into_iter().collect();
        edits.lock().unwrap().retain(|(note, made)| {
            let waiting = !done.contains(note);
            if !waiting {
                waits.push(ended - *made);
            }
            waiting
        });
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sync.notes WHERE kind = 'refresh' AND done_at IS NULL",
        )
        .fetch_one(pool)
        .await
        .expect("pending");
        if pending == 0 {
            break;
        }
    }
    measured.took = began.elapsed();
    stop.store(true, Ordering::Relaxed);
    editor.await.expect("the editor");
    measured.memory = peak_memory();
    measured.largest = sink.largest.load(Ordering::Relaxed);
    waits.sort_unstable();
    measured.waits = waits;
    measured
}

/// Run with the command in CONTRIBUTING.md (`bench_`).
#[sqlx::test(migrations = false)]
#[ignore = "a benchmark: run it on purpose"]
async fn bench_refresh_batch(pool: crate::DbPool) {
    let mut conn = pool.acquire().await.expect("a connection");
    crate::plan::tests::install(&mut conn).await;
    sqlx::raw_sql(SCHEMA)
        .execute(&mut *conn)
        .await
        .expect("schema");
    let partition = Uuid::now_v7();
    sqlx::raw_sql(&format!(
        "INSERT INTO bench.replicas SELECT uuidv7(), '{partition}', true FROM generate_series(1, {HOLDERS}); \
         INSERT INTO bench.customers SELECT uuidv7(), '{partition}', 'C' || n, 'Customer ' || n, \
                'Customer number ' || n || ' S.A. de C.V.', 'XAXX0101' || lpad(n::text, 6, '0'), \
                '601', 'G03', 'customer' || n || '@example.com', '+52 55 5555 ' || n, \
                'Avenida de los Insurgentes Sur', (n % 900)::text, NULL, 'Colonia del Valle', \
                'Ciudad de México', 'Benito Juárez', 'CDMX', 'MX', lpad((n % 99999)::text, 5, '0'), \
                'Contact ' || n, '+52 55 4444 ' || n, 100000 + n, 30, 'general', 'seller ' || (n % 40), \
                'route ' || (n % 120), NULL, 1 \
           FROM generate_series(1, {ROWS}) AS n; \
         INSERT INTO bench.units SELECT uuidv7(), '{partition}', 'unit ' || n \
           FROM generate_series(1, {ROWS}) AS n; \
         INSERT INTO bench.pings VALUES (uuidv7(), '{partition}', 0); \
         ANALYZE;"
    ))
    .execute(&mut *conn)
    .await
    .expect("rows");
    let codecs = codecs();
    let tables: Vec<&Table> = codecs.iter().map(|c| &c.table).collect();
    let mut tx = pool.begin().await.expect("a transaction");
    let engine = Engine::install(
        &mut tx,
        &[Declared {
            name: "bench",
            replicas: REPLICAS,
            tables,
            allowed: Allowed::default(),
        }],
    )
    .await
    .expect("the engine");
    tx.commit().await.expect("installed");
    // Every replica provisioned, and every row held fingerprinted, as a
    // relay leaves them.
    let relay = Relay {
        engine: &engine,
        codecs: vec![&codecs],
        limits: crate::envelope::Limits::default(),
        batch: 500,
        timeout: Duration::from_secs(30),
        backoff: crate::run::Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
        bound: Bound {
            messages: i64::MAX,
            bytes: i64::MAX,
        },
        concurrency: 8,
        buffered: BUFFERED,
        refresh_batch: 5_000,
        turns: None,
    };
    loop {
        let mut tx = pool.begin().await.expect("a transaction");
        engine.observe(&mut tx).await.expect("observed");
        tx.commit().await.expect("commit");
        let mut tx = pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await
            .expect("a transaction");
        let outcome = relay.record(&mut tx).await.expect("recorded");
        tx.commit().await.expect("commit");
        relay
            .publish(&mut conn, &Sink::default())
            .await
            .expect("published");
        if outcome.done == 0 {
            break;
        }
    }
    for table in ["sync.held", "sync.notes"] {
        sqlx::raw_sql(&format!("VACUUM ANALYZE {table}"))
            .execute(&mut *conn)
            .await
            .expect("vacuumed");
    }
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM sync.held")
        .fetch_one(&mut *conn)
        .await
        .expect("held");
    assert!(
        held >= i64::try_from(2 * ROWS * HOLDERS).unwrap(),
        "{held} held"
    );
    let limit = crate::envelope::Limits::default().bytes();
    println!(
        "refresh batch: {ROWS} rows a table, {HOLDERS} replicas holding each; a message may hold {limit} bytes"
    );
    for table in ["customers", "units"] {
        for all in [true, false] {
            for batch in [1_000, 2_000, 5_000, 10_000, 20_000] {
                let m = refresh(&pool, &engine, &codecs, table, batch, all).await;
                #[allow(clippy::cast_precision_loss)]
                let rate = m.rows as f64 / m.took.as_secs_f64();
                let mut pass = m.pass.clone();
                pass.sort_unstable();
                println!(
                    "{table:9} {:4} batch {batch:6}: {} passes, pass p50 {:?} max {:?}; \
                     live edit wait p50 {:?} p95 {:?} max {:?} ({} edits); locks held {:?}; \
                     peak memory {} MiB; largest message {} bytes ({}); {} rows sent; {rate:.0} keys/s",
                    if all { "all" } else { "none" },
                    m.passes,
                    quantile(&pass, 0.5),
                    pass.last().copied().unwrap_or_default(),
                    quantile(&m.waits, 0.5),
                    quantile(&m.waits, 0.95),
                    m.waits.last().copied().unwrap_or_default(),
                    m.waits.len(),
                    m.locked,
                    m.memory >> 20,
                    m.largest,
                    if m.largest <= limit { "within the limit" } else { "OVER THE LIMIT" },
                    m.sent,
                );
                assert!(m.largest <= limit, "a message past the transport's limit");
            }
        }
    }
}

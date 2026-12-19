//! Digests compared apart from the filing that brings them: the filing keeps
//! them, reading nothing of what the replica holds, and the comparison reads
//! it in a snapshot of its own, bounded in time, as the server's record
//! stood when they came.

use super::*;
use crate::envelope::{fingerprint, Digest, Up};
use std::time::Duration;

const RESYNCS: &str = "SELECT count(*) FROM sync.notes WHERE kind = 'resync' AND done_at IS NULL";

/// The digest of `keys` of `table`, as a replica reports it.
fn digest(table: &str, keys: &[String]) -> Digest {
    Digest {
        table: table.to_owned(),
        count: keys.len() as u64,
        fingerprint: fingerprint(keys.to_vec()),
    }
}

impl World {
    /// What `replica` says having applied every message sent it, with
    /// `digests`.
    async fn saying(&self, replica: Uuid, digests: Vec<Digest>) -> Up {
        let last = self.last_sent(replica).await;
        Up {
            digests,
            ..crate::testkit::confirmation(&self.pool, replica, last).await
        }
    }

    /// `count` more rows of `table` recorded held by `replica`, keyed as
    /// `key` (SQL text over `n`, from 1), carried by the last message sent
    /// it; the keys, every one held but those it refused, each `refused`th.
    async fn holding(
        &self,
        replica: Uuid,
        table: &str,
        key: &str,
        count: i64,
        refused: i64,
    ) -> Vec<String> {
        let last = i64::try_from(self.last_sent(replica).await).unwrap();
        let keys = sqlx::query_scalar(&format!(
            "WITH k AS (SELECT n, {key} AS row_key FROM generate_series(1, $3::int8) AS n), \
                  held AS (INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence, refused) \
                           SELECT $1, $2, row_key, 0, $4, CASE WHEN n % $5 = 0 THEN $4 END FROM k \
                           RETURNING row_key, refused) \
             SELECT row_key FROM held WHERE refused IS NULL"
        ))
        .bind(replica)
        .bind(table)
        .bind(count)
        .bind(last)
        .bind(refused)
        .fetch_all(&self.pool)
        .await
        .expect("held");
        // As a database that holds them keeps its statistics.
        sqlx::raw_sql("ANALYZE sync.held")
            .execute(&self.pool)
            .await
            .expect("analyzed");
        keys
    }

    /// Tuples of `sync.held` read by filing `up` from `replica`, in the
    /// filing's own transaction.
    async fn held_read_filing(&self, replica: Uuid, up: &Up) -> i64 {
        let mut tx = self.pool.begin().await.unwrap();
        crate::filing::file(&mut tx, &self.codecs, up, replica, &(), i64::MAX)
            .await
            .expect("filed");
        let read: i64 = sqlx::query_scalar(
            "SELECT (coalesce(seq_tup_read, 0) + coalesce(idx_tup_fetch, 0))::int8 \
               FROM pg_stat_xact_user_tables WHERE schemaname = 'sync' AND relname = 'held'",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        read
    }

    /// The digests waiting to be compared.
    async fn waiting(&self) -> i64 {
        self.count("SELECT count(*) FROM sync.digests").await
    }
}

/// Filing an upload that carries digests reads no more of what its replica
/// holds than filing one that does not, however much it holds: the
/// digests are kept, and compared apart. (`bench_filing_digests_of_a_large_replica`
/// times it with a million rows.)
#[sqlx::test(migrations = false)]
async fn filing_digests_reads_nothing_of_what_a_replica_holds(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let keys = world
        .holding(a, "items", "gen_random_uuid()::text", 50_000, i64::MAX)
        .await;
    let plain = world.saying(a, Vec::new()).await;
    let without = world.held_read_filing(a, &plain).await;
    let with_digests = world.saying(a, vec![digest("items", &keys)]).await;
    let with = world.held_read_filing(a, &with_digests).await;
    assert_eq!(with, without, "the digests read nothing of what it holds");
    assert!(with < 100, "{with} rows of what it holds read");
    assert_eq!(world.waiting().await, 1, "kept to be compared");
    assert_eq!(world.count(RESYNCS).await, 0);

    assert_eq!(
        crate::testkit::compare(&world.pool, &world.codecs, a).await,
        Some(Vec::new()),
        "and compared apart: it holds what is recorded"
    );
    assert_eq!(world.waiting().await, 0);
}

/// The comparison reads what a replica holds in batches and fingerprints it
/// as the replica does — the keys in byte order, whatever the database's
/// collation, past every batch, leaving out the rows it refused — so the
/// same keys agree, and one fewer does not.
#[sqlx::test(migrations = false)]
async fn a_comparison_in_batches_fingerprints_as_the_replica_does(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    // Upper and lower case, accents and digits: byte order is not a
    // collation's.
    let mut keys = world
        .holding(
            a,
            "items",
            "(ARRAY['a', 'B', 'é', 'Z', 'ñ', '_', '1'])[1 + n % 7] || n::text",
            25_000,
            97,
        )
        .await;
    keys.extend(
        world
            .follower(a)
            .rows
            .keys()
            .filter(|row| row.0 == "items")
            .map(|(_, key)| key.clone()),
    );
    assert!(keys.len() > 2 * 10_000, "more than one batch");
    let compare = |digests: Vec<Digest>| {
        let world = &world;
        async move {
            sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
                .execute(&world.pool)
                .await
                .unwrap();
            let up = world.saying(a, digests).await;
            crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
            crate::testkit::compare(&world.pool, &world.codecs, a).await
        }
    };
    assert_eq!(
        compare(vec![digest("items", &keys)]).await,
        Some(Vec::new()),
        "the same keys agree"
    );
    assert_eq!(world.count(RESYNCS).await, 0);
    let fewer = &keys[1..];
    let same_count = Digest {
        count: keys.len() as u64,
        ..digest("items", fewer)
    };
    assert_eq!(
        compare(vec![same_count]).await,
        Some(vec!["items".to_owned()]),
        "another fingerprint differs"
    );
}

/// Digests are compared as the server's record stood when they came: once
/// the server sent the replica more — before they are claimed or after —
/// or filed a later upload from it, which may have let go of rows it held
/// then, they are not, however they differ.
#[sqlx::test(migrations = false)]
async fn digests_the_server_or_the_replica_moved_on_from_are_not_compared(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    let differing = || vec![digest("items", &["not held".to_owned()])];
    let again = || async {
        sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
            .execute(&world.pool)
            .await
            .unwrap();
    };

    // Sent more before the comparison claims them.
    let up = world.saying(a, differing()).await;
    crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    world.item("one").await;
    world.pass(&wire).await;
    assert_eq!(
        crate::testkit::compare(&world.pool, &world.codecs, a).await,
        None,
        "claimed: nothing to compare"
    );
    assert_eq!(world.waiting().await, 0, "and left");
    assert_eq!(world.count(RESYNCS).await, 0);

    // Sent more once claimed, before it reads.
    world.acknowledge(a, world.last_sent(a).await).await;
    again().await;
    let up = world.saying(a, differing()).await;
    crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();
    world.item("two").await;
    world.pass(&wire).await;
    let differ = crate::filing::compare(
        &world.pool,
        None,
        &world.codecs,
        &claimed,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(differ.is_empty(), "not compared: {differ:?}");
    assert_eq!(world.count(RESYNCS).await, 0);

    // A later upload filed first.
    world.acknowledge(a, world.last_sent(a).await).await;
    again().await;
    let up = world.saying(a, differing()).await;
    crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let later = world.saying(a, Vec::new()).await;
    crate::testkit::file_apart(&world.pool, &world.codecs, &later, a, &()).await;
    assert_eq!(
        crate::testkit::compare(&world.pool, &world.codecs, a).await,
        None
    );
    assert_eq!(world.count(RESYNCS).await, 0);

    // As they stand, they differ.
    again().await;
    let up = world.saying(a, differing()).await;
    crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    assert_eq!(
        crate::testkit::compare(&world.pool, &world.codecs, a).await,
        Some(vec!["items".to_owned()])
    );
    assert_eq!(world.count(RESYNCS).await, 1, "provisioned again");
}

/// A replica whose digests differ is provisioned again by the comparison —
/// not by the filing — and digests that differ again within a day of it are
/// a bug another provisioning would not cure: logged, not acted on.
#[sqlx::test(migrations = false)]
async fn digests_that_differ_provision_again_once_a_day_when_compared(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    let compared = || async {
        sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
            .execute(&world.pool)
            .await
            .unwrap();
        let up = world
            .saying(a, vec![digest("items", &["not held".to_owned()])])
            .await;
        crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
        let filed = world.count(RESYNCS).await;
        let differ = crate::testkit::compare(&world.pool, &world.codecs, a).await;
        assert_eq!(differ, Some(vec!["items".to_owned()]));
        (filed, world.count(RESYNCS).await)
    };
    assert_eq!(compared().await, (0, 1), "provisioned by the comparison");
    world.pass(&wire).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    assert_eq!(compared().await, (0, 0), "not again within the day");
    sqlx::query("UPDATE sync.replicas SET drifted_at = now() - interval '25 hours'")
        .execute(&world.pool)
        .await
        .unwrap();
    assert_eq!(compared().await, (0, 1), "again the next day");
}

/// A comparison that takes longer than it may is cut short by the database
/// — nothing of it left running — while the replica's next upload files as
/// if nothing waited; and it is not tried again before the next digests are
/// due, whatever comes meanwhile.
#[sqlx::test(migrations = false)]
async fn a_comparison_out_of_time_leaves_nothing_running_and_holds_back_no_upload(
    pool: crate::DbPool,
) {
    let world = super::wishes::world(pool).await;
    let [a, _] = world.replicas;
    let mut model = world.follower(a);
    world.catch_up(a, &mut model).await;
    let mut up = model.digests(&[]);
    up.digests = vec![digest("screens", &[])];
    crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();

    // What the comparison reads of the setting, held from it.
    let mut locker = world.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE fixture.screens IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *locker)
        .await
        .unwrap();
    let timeout = Duration::from_millis(800);
    let comparing = async {
        let compared =
            crate::filing::compare(&world.pool, None, &world.codecs, &claimed, timeout).await;
        (compared, std::time::Instant::now())
    };
    let filing = async {
        for _ in 0..2000 {
            let waiting = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'";
            if world.count(waiting).await > 0 {
                crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
                return std::time::Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the comparison never waited");
    };
    let ((compared, gave_up), filed) = tokio::join!(comparing, filing);
    let e = compared.expect_err("out of time");
    assert!(
        matches!(&e, Error::Database(sqlx::Error::Database(db)) if db.code().as_deref() == Some("57014")),
        "{e}"
    );
    assert!(
        filed < gave_up,
        "the upload filed while the comparison waited"
    );
    let running: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
          WHERE datname = current_database() AND pid <> pg_backend_pid() \
            AND backend_type = 'client backend' \
            AND (state = 'active' OR wait_event_type = 'Lock')",
    )
    .fetch_one(&mut *locker)
    .await
    .unwrap();
    assert_eq!(running, 0, "nothing of the comparison left running");
    locker.rollback().await.unwrap();

    assert_eq!(
        world.waiting().await,
        0,
        "the digests that came meanwhile are not due"
    );
    assert_eq!(
        crate::testkit::compare(&world.pool, &world.codecs, a).await,
        None,
        "not tried again"
    );
    sqlx::query("UPDATE sync.replicas SET compared_at = now() - interval '11 minutes'")
        .execute(&world.pool)
        .await
        .unwrap();
    crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    assert_eq!(
        crate::testkit::compare(&world.pool, &world.codecs, a).await,
        Some(Vec::new()),
        "the next digests due are compared"
    );
}

/// Filing an upload with the digests of a replica that holds a million rows
/// takes as long as filing one without them, as a host times its uploads:
/// the comparison, apart, takes what it takes.
#[sqlx::test(migrations = false)]
#[ignore = "a benchmark: run it with --ignored --nocapture"]
async fn bench_filing_digests_of_a_large_replica(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let keys = world
        .holding(a, "items", "gen_random_uuid()::text", 1_000_000, i64::MAX)
        .await;
    sqlx::raw_sql("VACUUM ANALYZE sync.held")
        .execute(&world.pool)
        .await
        .unwrap();
    let timed = |up: Up| {
        let world = &world;
        async move {
            let began = std::time::Instant::now();
            crate::testkit::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
            began.elapsed()
        }
    };
    let plain = timed(world.saying(a, Vec::new()).await).await;
    let with = timed(world.saying(a, vec![digest("items", &keys)]).await).await;
    let began = std::time::Instant::now();
    let differ = crate::testkit::compare(&world.pool, &world.codecs, a).await;
    let compared = began.elapsed();
    println!(
        "a million rows held: filed without digests in {plain:?}, with them in {with:?}; \
         compared apart in {compared:?} ({differ:?})"
    );
    assert_eq!(differ, Some(Vec::new()));
}

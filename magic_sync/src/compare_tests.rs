//! Digests compared apart from the filing that brings them: the filing keeps
//! them, reading nothing of what the replica holds, and the comparison reads
//! it in a snapshot of its own, bounded in time, as the server's record
//! stood when they came.

use super::*;
use crate::envelope::{fingerprint, Digest, Up};
use std::time::Duration;

const RESYNCS: &str = "SELECT count(*) FROM sync.notes WHERE kind = 'resync' AND done_at IS NULL";

/// Digests dropped out of date, over every replica.
const DROPPED: &str = "SELECT sum(digests_dropped)::int8 FROM sync.replicas";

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
            ..crate::fixtures::confirmation(&self.pool, replica, last).await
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
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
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
            crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
            crate::fixtures::compare(&world.pool, &world.codecs, a).await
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
/// or filed a later upload from it that refused a row it held, they are
/// not, however they differ; a later upload that changes nothing of it, as
/// a replica that uploads often sends many, leaves them be.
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
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    world.item("one").await;
    world.pass(&wire).await;
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "claimed: nothing to compare"
    );
    assert_eq!(world.waiting().await, 0, "and left");
    assert_eq!(world.count(RESYNCS).await, 0);
    assert_eq!(world.count(DROPPED).await, 1, "dropped out of date");

    // Sent more once claimed, before it reads.
    world.acknowledge(a, world.last_sent(a).await).await;
    again().await;
    let up = world.saying(a, differing()).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();
    let two = world.item("two").await;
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
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.replicas WHERE compared_at IS NOT NULL")
            .await,
        0,
        "nor counted compared: its next digests are taken"
    );
    assert_eq!(world.count(DROPPED).await, 2, "dropped as they were read");

    // A later upload that refused a row it held, filed first.
    world.acknowledge(a, world.last_sent(a).await).await;
    again().await;
    let up = world.saying(a, differing()).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut later = world.saying(a, Vec::new()).await;
    later.rejected = vec![crate::envelope::Rejected {
        held_back: false,
        table: "items".to_owned(),
        key: Some(crate::envelope::Key {
            parts: vec![two.to_string()],
        }),
        reason: "refused".to_owned(),
        epoch: world.epoch().await.to_string(),
        sequence: world.last_sent(a).await,
    }];
    crate::fixtures::file_apart(&world.pool, &world.codecs, &later, a, &()).await;
    assert_eq!(world.count(REFUSED).await, 1, "refused");
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None
    );
    assert_eq!(world.count(RESYNCS).await, 0);
    assert_eq!(world.count(DROPPED).await, 3);

    // Later uploads that change nothing of it, filed first: compared as
    // they stand, and they differ.
    again().await;
    let up = world.saying(a, differing()).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    for _ in 0..3 {
        let later = world.saying(a, Vec::new()).await;
        crate::fixtures::file_apart(&world.pool, &world.codecs, &later, a, &()).await;
    }
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(vec!["items".to_owned()])
    );
    assert_eq!(world.count(RESYNCS).await, 1, "provisioned again");
    assert_eq!(world.count(DROPPED).await, 3, "compared: none dropped");
}

/// An upload filed again — its answer lost on the way — refuses again
/// what it refused, which changes nothing digests are compared with:
/// digests kept since are compared all the same.
#[sqlx::test(migrations = false)]
async fn a_refusal_filed_again_leaves_digests_be(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let one = world.item("one").await;
    world.pass(&Fake::default()).await;
    let mut refusing = world.saying(a, Vec::new()).await;
    refusing.rejected = vec![crate::envelope::Rejected {
        held_back: false,
        table: "items".to_owned(),
        key: Some(crate::envelope::Key {
            parts: vec![one.to_string()],
        }),
        reason: "refused".to_owned(),
        epoch: world.epoch().await.to_string(),
        sequence: world.last_sent(a).await,
    }];
    crate::fixtures::file_apart(&world.pool, &world.codecs, &refusing, a, &()).await;
    assert_eq!(world.count(REFUSED).await, 1, "refused");
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &refusing, a, &()).await;
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(vec!["items".to_owned()]),
        "compared"
    );
    assert_eq!(world.count(DROPPED).await, 0);
}

/// A sweep the replica refuses — the end of a snapshot that did not name a
/// row it holds — records the row held again, refused: a row no comparison
/// counted before, nor counts now. Digests kept before the refusal is
/// filed are compared all the same.
#[sqlx::test(migrations = false)]
async fn a_refused_sweep_leaves_digests_be(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let one = world.item("one").await;
    world.pass(&Fake::default()).await;
    let up = world.saying(a, Vec::new()).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    world
        .exec(
            "DELETE FROM fixture.items WHERE id = $1 AND partition_id = $2 AND $3 <> ''",
            one,
            "x",
        )
        .await;
    sqlx::query("INSERT INTO sync.notes (kind, replica_id) VALUES ('resync', $1)")
        .bind(a)
        .execute(&world.pool)
        .await
        .unwrap();
    world.pass(&Fake::default()).await;
    let end: i64 = sqlx::query_scalar("SELECT snapshot_end FROM sync.chains WHERE replica_id = $1")
        .bind(a)
        .fetch_one(&world.pool)
        .await
        .unwrap();
    assert_eq!(world.held(a).await, 0, "swept, as the server sees it");
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut refusing = world.saying(a, Vec::new()).await;
    refusing.rejected = vec![crate::envelope::Rejected {
        held_back: false,
        table: "items".to_owned(),
        key: Some(crate::envelope::Key {
            parts: vec![one.to_string()],
        }),
        reason: "refused".to_owned(),
        epoch: world.epoch().await.to_string(),
        sequence: u64::try_from(end).unwrap(),
    }];
    crate::fixtures::file_apart(&world.pool, &world.codecs, &refusing, a, &()).await;
    assert_eq!(world.count(REFUSED).await, 1, "held again, refused");
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(vec!["items".to_owned()]),
        "compared"
    );
    assert_eq!(world.count(DROPPED).await, 0);
}

/// Refused rows of the replica's, as `sync.held` records them.
const REFUSED: &str = "SELECT count(*) FROM sync.held WHERE refused IS NOT NULL";

/// A later upload that lets go of a row the replica held changes what its
/// digests are compared with: those it sent before are not compared,
/// however they differ.
#[sqlx::test(migrations = false)]
async fn digests_a_later_delete_moved_on_from_are_not_compared(pool: crate::DbPool) {
    let world = super::world_of(pool, true).await;
    let [a, _] = world.replicas;
    let id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO fixture.pads (replica_id, id, partition_id, title, seen) \
         VALUES ($1, $2, $3, 'mine', 0)",
    )
    .bind(a)
    .bind(id)
    .bind(world.partition)
    .execute(&world.pool)
    .await
    .unwrap();
    world.pass(&Fake::default()).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    let held = "SELECT count(*) FROM sync.held WHERE relation = 'pads'";
    assert_eq!(world.count(held).await, 2, "held by both");
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut delete = world.saying(a, Vec::new()).await;
    delete.tables = vec![crate::envelope::Table {
        table: "pads".to_owned(),
        deletes: vec![crate::envelope::Key {
            parts: vec![a.to_string(), id.to_string()],
        }],
        ..crate::envelope::Table::default()
    }];
    crate::fixtures::file_apart(&world.pool, &world.codecs, &delete, a, &()).await;
    assert_eq!(
        world.count(held).await,
        1,
        "let go of by the one that deleted it"
    );
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "not compared"
    );
    assert_eq!(world.count(RESYNCS).await, 0);
}

/// A later upload that writes a row of a setting of the replica's own
/// changes what its digests are compared with — the setting's rows
/// themselves: those it sent before are not compared, however they differ.
#[sqlx::test(migrations = false)]
async fn digests_a_later_setting_moved_on_from_are_not_compared(pool: crate::DbPool) {
    let world = super::wishes::world(pool).await;
    let [a, _] = world.replicas;
    let mut model = world.follower(a);
    world.catch_up(a, &mut model).await;
    let mut up = model.digests(&[]);
    up.digests = vec![digest("screens", &["not held".to_owned()])];
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut holder = crate::model::Holder::default();
    holder.write(
        &("screens".to_owned(), format!("{a}|{}", Uuid::from_u128(1))),
        40,
    );
    let written = holder.up(super::wishes::write_setting).expect("its write");
    crate::fixtures::file_apart(&world.pool, &world.codecs, &written, a, &()).await;
    assert_eq!(
        world.count("SELECT count(*) FROM fixture.screens").await,
        1,
        "filed"
    );
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "not compared"
    );
    assert_eq!(world.count(RESYNCS).await, 0);
}

/// A later upload that answers a wish changes what the digests of the
/// wishes are compared with — their answers: those the replica sent before
/// are not compared, however they differ.
#[sqlx::test(migrations = false)]
async fn digests_a_later_answer_moved_on_from_are_not_compared(pool: crate::DbPool) {
    let world = super::wishes::world(pool).await;
    let [a, _] = world.replicas;
    let mut model = world.follower(a);
    world.desire(super::wishes::screen(a, 70), None).await;
    world.catch_up(a, &mut model).await;
    let wish = super::wishes::held_wishes(&model).remove(0);
    let mut up = model.digests(&[]);
    up.digests = vec![digest(crate::wish::TABLE, &["not held".to_owned()])];
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let answer = super::wishes::answer(&wish, "waiting", "away");
    crate::fixtures::file_apart(&world.pool, &world.codecs, &answer, a, &()).await;
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.sync_wishes WHERE outcome = 'waiting'")
            .await,
        1,
        "answered"
    );
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "not compared"
    );
    assert_eq!(world.count(RESYNCS).await, 0);
}

/// A wish the replica holds, withdrawn — or wished again — on the server
/// and not sent yet, is answered otherwise than the replica says: its
/// answers are not compared until the change has gone.
#[sqlx::test(migrations = false)]
async fn answers_are_not_compared_while_a_wish_changes(pool: crate::DbPool) {
    let world = super::wishes::world(pool).await;
    let [a, _] = world.replicas;
    let mut model = world.follower(a);
    world.desire(super::wishes::screen(a, 70), None).await;
    world.catch_up(a, &mut model).await;
    assert_eq!(super::wishes::held_wishes(&model).len(), 1);
    let compared = |mut up: Up| {
        let world = &world;
        async move {
            sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
                .execute(&world.pool)
                .await
                .unwrap();
            up.digests = vec![digest(crate::wish::TABLE, &["not held".to_owned()])];
            crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
            crate::fixtures::compare(&world.pool, &world.codecs, a).await
        }
    };
    let key = crate::row::Row::key(&super::wishes::screen(a, 0));
    let mut tx = world.pool.begin().await.unwrap();
    assert!(
        crate::wish::withdraw::<crate::conformance::Screen, ()>(&mut tx, &world.codecs, &key)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    assert_eq!(
        compared(model.digests(&[])).await,
        Some(Vec::new()),
        "withdrawn: not compared"
    );
    assert_eq!(world.count(RESYNCS).await, 0);
    // A change the planner set aside is not on its way.
    sqlx::query("UPDATE sync.notes SET parked_at = now() WHERE done_at IS NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    assert_eq!(
        compared(model.digests(&[])).await,
        Some(vec![crate::wish::TABLE.to_owned()]),
        "parked: compared"
    );
    sqlx::raw_sql(
        "UPDATE sync.notes SET parked_at = NULL; UPDATE sync.replicas SET drifted_at = NULL",
    )
    .execute(&world.pool)
    .await
    .unwrap();

    world.desire(super::wishes::screen(a, 80), None).await;
    world.catch_up(a, &mut model).await;
    assert_eq!(
        compared(model.digests(&[])).await,
        Some(vec![crate::wish::TABLE.to_owned()]),
        "gone: compared"
    );
}

/// Acting on digests that differ waits for the replica no longer than the
/// comparison may take.
#[sqlx::test(migrations = false)]
async fn acting_on_digests_that_differ_waits_no_longer_than_a_comparison_may(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();
    // A filing of the replica that does not end.
    let mut filing = world.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM sync.replicas WHERE replica_id = $1 FOR UPDATE")
        .bind(a)
        .execute(&mut *filing)
        .await
        .unwrap();
    let compared = tokio::time::timeout(
        Duration::from_secs(10),
        crate::filing::compare(
            &world.pool,
            None,
            &world.codecs,
            &claimed,
            Duration::from_millis(500),
        ),
    )
    .await
    .expect("given up in time");
    let e = compared.expect_err("out of time");
    assert!(
        matches!(&e, Error::Database(sqlx::Error::Database(db)) if db.code().as_deref() == Some("57014")),
        "{e}"
    );
    filing.rollback().await.unwrap();
    assert_eq!(world.count(RESYNCS).await, 0);
}

/// Digests kept as this build does not read them — by another build — leave
/// when claimed, and hold back no other replica's.
#[sqlx::test(migrations = false)]
async fn digests_this_build_does_not_read_hold_back_no_others(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let up = world.saying(b, Vec::new()).await;
    let up = Up {
        digests: vec![digest("items", &[])],
        ..up
    };
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, b, &()).await;
    sqlx::query(
        "INSERT INTO sync.digests (replica_id, applied, digests, received_at, held_changes) \
         SELECT $1, (SELECT last_sequence FROM sync.chains WHERE replica_id = $1), \
                '{\"not\": \"digests\"}', now() - interval '1 hour', held_changes \
           FROM sync.replicas WHERE replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, None)
        .await
        .expect("claimed")
        .expect("the other's");
    tx.commit().await.unwrap();
    assert_eq!(claimed.replica, b);
    assert_eq!(world.waiting().await, 0, "both left");
}

/// Digests that differ, once compared, provision the replica again only as
/// the server's record stands then: an upload that refused a row it held,
/// filed between the comparison's read and its provisioning, and they are
/// not acted on.
#[sqlx::test(migrations = false)]
async fn digests_that_differ_are_not_acted_on_once_moved_on_from(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let one = world.item("one").await;
    world.pass(&Fake::default()).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();
    let mut refusing = world.saying(a, Vec::new()).await;
    refusing.rejected = vec![crate::envelope::Rejected {
        held_back: false,
        table: "items".to_owned(),
        key: Some(crate::envelope::Key {
            parts: vec![one.to_string()],
        }),
        reason: "refused".to_owned(),
        epoch: world.epoch().await.to_string(),
        sequence: world.last_sent(a).await,
    }];

    // A filing of the replica under way: it holds the replica's row.
    let mut filing = world.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM sync.replicas WHERE replica_id = $1 FOR UPDATE")
        .bind(a)
        .execute(&mut *filing)
        .await
        .unwrap();
    let comparing = crate::filing::compare(
        &world.pool,
        None,
        &world.codecs,
        &claimed,
        Duration::from_secs(60),
    );
    let filed = async {
        // Read, the comparison waits to provision on the replica's row.
        for _ in 0..2000 {
            let waiting = "SELECT count(*) FROM pg_stat_activity \
                            WHERE datname = current_database() AND wait_event_type = 'Lock'";
            if world.count(waiting).await > 0 {
                crate::filing::file(&mut filing, &world.codecs, &refusing, a, &(), i64::MAX)
                    .await
                    .expect("filed");
                return filing.commit().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the comparison never waited");
    };
    let (differ, ()) = tokio::join!(comparing, filed);
    assert_eq!(differ.unwrap(), Vec::<String>::new(), "not acted on");
    assert_eq!(world.count(REFUSED).await, 1, "refused");
    assert_eq!(world.count(RESYNCS).await, 0, "not provisioned again");
    assert_eq!(world.count(DROPPED).await, 1, "dropped out of date");
}

/// Digests that differ are not acted on once a pass that was recording more
/// for the replica as the comparison read them commits: the provisioning
/// waits for it, and finds them out of date.
#[sqlx::test(migrations = false)]
async fn digests_that_differ_are_not_acted_on_once_a_pass_sent_more(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.item("one").await;
    world.pass(&Fake::default()).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();

    // A pass recording more for the replica, not committed yet.
    world.item("two").await;
    let relay = world.relay();
    let mut pass = world.pool.begin_with(super::SNAPSHOT).await.unwrap();
    relay.record(&mut pass).await.unwrap();
    let comparing = crate::filing::compare(
        &world.pool,
        None,
        &world.codecs,
        &claimed,
        Duration::from_secs(60),
    );
    let committed = async {
        for _ in 0..2000 {
            let waiting = "SELECT count(*) FROM pg_stat_activity \
                            WHERE datname = current_database() AND wait_event_type = 'Lock'";
            if world.count(waiting).await > 0 {
                return pass.commit().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the comparison never waited");
    };
    let (differ, ()) = tokio::join!(comparing, committed);
    assert_eq!(differ.unwrap(), Vec::<String>::new(), "not acted on");
    assert_eq!(world.count(RESYNCS).await, 0, "not provisioned again");
    assert_eq!(world.count(DROPPED).await, 1, "dropped out of date");
}

/// Digests that keep coming keep their place among those waiting: the
/// latest replace them, and are compared as soon as the first would have.
#[sqlx::test(migrations = false)]
async fn digests_replaced_keep_their_place_among_those_waiting(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    for replica in [a, b, a] {
        let up = world.saying(replica, vec![digest("items", &[])]).await;
        crate::fixtures::file_apart(&world.pool, &world.codecs, &up, replica, &()).await;
    }
    assert_eq!(world.waiting().await, 2);
    assert_eq!(world.count(DROPPED).await, 0, "replaced, not dropped");
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, None)
        .await
        .expect("claimed")
        .expect("one");
    tx.commit().await.unwrap();
    assert_eq!(claimed.replica, a, "the first that came");
}

/// Digests the server cannot keep — its role not granted the table, say —
/// hold back nothing else the upload says: what the replica applied is
/// filed all the same, and its digests are left out.
#[sqlx::test(migrations = false)]
async fn digests_that_cannot_be_kept_hold_back_nothing_else_an_upload_says(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.item("one").await;
    world.pass(&Fake::default()).await;
    sqlx::raw_sql(
        "CREATE FUNCTION fixture.not_granted() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION USING ERRCODE = '42501', \
           MESSAGE = 'permission denied for table digests'; END $$; \
         CREATE TRIGGER not_granted BEFORE INSERT OR UPDATE ON sync.digests \
           FOR EACH ROW EXECUTE FUNCTION fixture.not_granted();",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    let last = world.last_sent(a).await;
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let applied: Option<i64> =
        sqlx::query_scalar("SELECT applied_sequence FROM sync.replicas WHERE replica_id = $1")
            .bind(a)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    assert_eq!(
        applied,
        Some(i64::try_from(last).unwrap()),
        "applied, filed"
    );
    assert_eq!(world.waiting().await, 0, "the digests left out");
}

/// A failed comparison stays in the replica's status until a comparison
/// reads what it holds to the end: digests not due yet, or dropped out of
/// date — before they are claimed, or as they are read — leave it shown,
/// and are counted dropped there, when they last were.
#[sqlx::test(migrations = false)]
async fn a_comparison_failure_stays_shown_until_one_is_compared(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.item("one").await;
    world.pass(&wire).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    let mut tx = world.pool.begin().await.unwrap();
    crate::filing::compare_failed(&mut tx, a, "the statement timed out")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    let shown = || async {
        let overview = world.overview(crate::status::Scope::All).await;
        let replica = overview
            .replicas
            .first
            .into_iter()
            .find(|r| r.replica == a)
            .expect("the replica");
        (
            replica.compare_failure,
            replica.digests_dropped,
            replica.digests_dropped_at.is_some(),
        )
    };
    let failed = Some("the statement timed out".to_owned());
    assert_eq!(shown().await, (failed.clone(), 0, false));
    let held = || async {
        let keys: Vec<String> = sqlx::query_scalar(
            "SELECT row_key FROM sync.held WHERE replica_id = $1 AND relation = 'items'",
        )
        .bind(a)
        .fetch_all(&world.pool)
        .await
        .unwrap();
        vec![digest("items", &keys)]
    };

    // Sent more before they are claimed.
    let up = world.saying(a, held().await).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    world.item("two").await;
    world.pass(&wire).await;
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None
    );
    assert_eq!(shown().await, (failed.clone(), 1, true), "dropped");

    // Sent more once claimed, as they are read.
    world.acknowledge(a, world.last_sent(a).await).await;
    let up = world.saying(a, held().await).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();
    world.item("three").await;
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
    assert_eq!(shown().await, (failed.clone(), 2, true), "dropped");

    // Not due: compared a moment ago.
    world.acknowledge(a, world.last_sent(a).await).await;
    sqlx::query("UPDATE sync.replicas SET compared_at = now()")
        .execute(&world.pool)
        .await
        .unwrap();
    let up = world.saying(a, held().await).await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "not claimed yet"
    );
    assert_eq!(shown().await, (failed.clone(), 2, true), "nor dropped");

    // Compared once due, and the same.
    sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(Vec::new())
    );
    assert_eq!(shown().await, (None, 2, true), "compared since");
    assert_eq!(world.count(RESYNCS).await, 0);
}

/// A comparison that reads nothing — every table of its digests passed
/// over, here one this build no longer sends — leaves a failure before it
/// shown: nothing was compared.
#[sqlx::test(migrations = false)]
async fn a_comparison_that_reads_nothing_leaves_a_failure_shown(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.item("one").await;
    world.pass(&Fake::default()).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    let mut tx = world.pool.begin().await.unwrap();
    crate::filing::compare_failed(&mut tx, a, "the statement timed out")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE sync.replicas SET compared_at = NULL")
        .execute(&world.pool)
        .await
        .unwrap();
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let claimed = crate::filing::claim(&mut tx, Some(a))
        .await
        .unwrap()
        .expect("claimed");
    tx.commit().await.unwrap();
    let none: &[Codec<()>] = &[];
    let differ = crate::filing::compare(&world.pool, None, none, &claimed, Duration::from_secs(60))
        .await
        .unwrap();
    assert!(differ.is_empty());
    let failure: Option<String> =
        sqlx::query_scalar("SELECT compare_failure FROM sync.replicas WHERE replica_id = $1")
            .bind(a)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    assert_eq!(
        failure.as_deref(),
        Some("the statement timed out"),
        "still shown"
    );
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
        crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
        let filed = world.count(RESYNCS).await;
        let differ = crate::fixtures::compare(&world.pool, &world.codecs, a).await;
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

/// A backend as `pg_stat_activity` shows it: pid, state, wait event type
/// and wait event, backend type, query, transaction and query start — and
/// whether it reads the locked table or waits on a lock.
type Backend = (
    i32,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
);

/// A comparison that takes longer than it may is cut short by the database
/// — nothing of it left running — while the replica's next upload files as
/// if nothing waited; and it is not tried again before the next digests are
/// due: those that came meanwhile wait, and are compared once due.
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
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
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
    // Long enough for the wait to be seen however busy the database is.
    let timeout = Duration::from_secs(3);
    let comparing = async {
        let compared =
            crate::filing::compare(&world.pool, None, &world.codecs, &claimed, timeout).await;
        (compared, std::time::Instant::now())
    };
    let filing = async {
        for _ in 0..2000 {
            let waiting = "SELECT count(*) FROM pg_stat_activity \
                            WHERE datname = current_database() AND wait_event_type = 'Lock'";
            if world.count(waiting).await > 0 {
                crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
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
    // What runs in the test's database, but the lock's holder and this look:
    // the comparison's connection rolls its transaction back as the pool
    // takes it again — once `compare` returned, not before — and is active
    // for that moment. That is waited for, briefly; a backend still reading
    // the locked table, or waiting on its lock, is the comparison left
    // running.
    let holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *locker)
        .await
        .unwrap();
    let running = || async {
        let running: Vec<Backend> = sqlx::query_as(
            "SELECT pid, state, wait_event_type, wait_event, backend_type, \
                    left(query, 200), xact_start::text, query_start::text, \
                    wait_event_type IS NOT DISTINCT FROM 'Lock' \
                      OR (state = 'active' AND query LIKE '%screens%') \
               FROM pg_stat_activity \
              WHERE datname = current_database() \
                AND pid NOT IN (pg_backend_pid(), $1) \
                AND backend_type = 'client backend' \
                AND (state = 'active' OR wait_event_type = 'Lock')",
        )
        .bind(holder)
        .fetch_all(&world.pool)
        .await
        .unwrap();
        running
    };
    let mut left = running().await;
    for _ in 0..200 {
        assert!(
            !left.iter().any(|b| b.8),
            "the comparison still runs: {left:#?}"
        );
        if left.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        left = running().await;
    }
    assert!(
        left.is_empty(),
        "nothing of the comparison left running: {left:#?}"
    );
    locker.rollback().await.unwrap();

    assert_eq!(
        world.waiting().await,
        1,
        "the digests that came meanwhile are kept"
    );
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "not tried again before they are due"
    );
    assert_eq!(world.waiting().await, 1, "they wait");
    sqlx::query("UPDATE sync.replicas SET compared_at = now() - interval '11 minutes'")
        .execute(&world.pool)
        .await
        .unwrap();
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(Vec::new()),
        "compared once due, nothing filed since"
    );
    assert_eq!(world.waiting().await, 0);
}

/// Digests that come within ten minutes (`COMPARED`) of a replica's last
/// comparison are kept, not claimed before they are due — by the relay,
/// which claims any replica's, nor for this one — and compared once they
/// are: not lost until the next.
#[sqlx::test(migrations = false)]
async fn digests_not_due_wait_until_they_are(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    world.item("one").await;
    world.pass(&Fake::default()).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    world.acknowledge(b, world.last_sent(b).await).await;
    sqlx::query("UPDATE sync.replicas SET compared_at = now() - interval '5 minutes'")
        .execute(&world.pool)
        .await
        .unwrap();
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    assert_eq!(world.waiting().await, 1, "kept");
    let claimed = || async {
        let mut tx = world.pool.begin().await.unwrap();
        let claimed = crate::filing::claim(&mut tx, None).await.unwrap();
        tx.commit().await.unwrap();
        claimed.map(|claimed| claimed.replica)
    };
    assert_eq!(claimed().await, None, "not due: not claimed");
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None,
        "nor for it"
    );
    assert_eq!(world.waiting().await, 1, "still waiting");

    // Another replica's due digests are claimed past them.
    sqlx::query("UPDATE sync.replicas SET compared_at = NULL WHERE replica_id = $1")
        .bind(b)
        .execute(&world.pool)
        .await
        .unwrap();
    let up = world.saying(b, Vec::new()).await;
    let up = Up {
        digests: vec![digest("items", &[])],
        ..up
    };
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, b, &()).await;
    assert_eq!(claimed().await, Some(b), "the one due");
    assert_eq!(world.waiting().await, 1, "a's still waiting");

    sqlx::query("UPDATE sync.replicas SET compared_at = now() - interval '11 minutes'")
        .execute(&world.pool)
        .await
        .unwrap();
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(vec!["items".to_owned()]),
        "compared once due"
    );
    assert_eq!(world.count(RESYNCS).await, 1);
    assert_eq!(world.count(DROPPED).await, 0, "none dropped");
}

/// Digests that name no table the server compares — of a later build's, say
/// — are nothing to compare: the digests waiting stay, and are compared.
#[sqlx::test(migrations = false)]
async fn digests_of_no_table_compared_leave_those_waiting_be(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.item("one").await;
    world.pass(&Fake::default()).await;
    world.acknowledge(a, world.last_sent(a).await).await;
    let up = world
        .saying(a, vec![digest("items", &["not held".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    let up = world
        .saying(a, vec![digest("of a later build", &["one".to_owned()])])
        .await;
    crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        Some(vec!["items".to_owned()]),
        "the digests waiting, compared"
    );
    assert_eq!(world.count(RESYNCS).await, 1);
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
            crate::fixtures::file_apart(&world.pool, &world.codecs, &up, a, &()).await;
            began.elapsed()
        }
    };
    let plain = timed(world.saying(a, Vec::new()).await).await;
    let with = timed(world.saying(a, vec![digest("items", &keys)]).await).await;
    let began = std::time::Instant::now();
    let differ = crate::fixtures::compare(&world.pool, &world.codecs, a).await;
    let compared = began.elapsed();
    println!(
        "a million rows held: filed without digests in {plain:?}, with them in {with:?}; \
         compared apart in {compared:?} ({differ:?})"
    );
    assert_eq!(differ, Some(Vec::new()));
}

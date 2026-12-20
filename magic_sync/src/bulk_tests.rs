//! Bulk loads by partition: what a load writes is not noted row by row,
//! the replicas of its partition that do not hold it are provisioned again
//! when it is finished, and the changes of a partition no replica is sent
//! to in are done without planning.

use super::*;
use crate::bulk::{self, Load};
use crate::envelope::ToReplica;

/// A table without the partition column: each row goes to the replica it
/// names.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "labels",
    schema = "fixture",
    mirror = "catalog",
    sync = "assigned(replica_id)"
)]
struct Label {
    id: Uuid,
    replica_id: Uuid,
    name: String,
}

const LABELS: &str =
    "CREATE TABLE fixture.labels (id UUID PRIMARY KEY, replica_id UUID NOT NULL, name TEXT NOT NULL);";

/// The world, with `labels` beside the items.
async fn labelled(pool: crate::DbPool) -> World {
    let (replicas, partition) = founded(&pool, LABELS).await;
    let codecs = vec![
        Codec::new::<Item, ItemRow>(to_wire, from_wire, None),
        Codec::json::<Label>(None),
    ];
    provisioned(pool, codecs, replicas, partition).await
}

/// What one replica was sent in a round: whether a snapshot began, and the
/// messages.
#[derive(Debug, Default)]
struct Round {
    snapshot: bool,
    messages: usize,
    /// Rows sent, by table, each time one was.
    upserts: BTreeMap<String, usize>,
    /// Rows taken back, by table.
    deletes: BTreeMap<String, usize>,
    /// Rows kept as the replica has them, by table (an adoption's).
    kept: BTreeMap<String, usize>,
}

impl World {
    /// A replica of `partition`, live or not.
    async fn replica_in(&self, partition: Uuid, live: bool) -> Uuid {
        let replica = Uuid::now_v7();
        sqlx::query("INSERT INTO fixture.t_replicas VALUES ($1, $2, $3)")
            .bind(replica)
            .bind(partition)
            .bind(live)
            .execute(&self.pool)
            .await
            .expect("a replica");
        replica
    }

    /// Items of `partition`, by `names`, in a transaction enlisted in `load`
    /// — or in none.
    pub(super) async fn write_items(
        &self,
        load: Option<Load>,
        partition: Uuid,
        names: &[&str],
    ) -> Vec<Uuid> {
        let mut tx = self.pool.begin().await.unwrap();
        if let Some(load) = load {
            load.enlist(&mut tx).await.expect("enlisted");
        }
        let mut ids = Vec::new();
        for name in names {
            let id = Uuid::now_v7();
            sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, $3)")
                .bind(id)
                .bind(partition)
                .bind(name)
                .execute(&mut *tx)
                .await
                .expect("an item");
            ids.push(id);
        }
        tx.commit().await.unwrap();
        ids
    }

    /// The names of the items of `partition` on the server.
    async fn items_in(&self, partition: Uuid) -> BTreeSet<String> {
        sqlx::query_scalar("SELECT name FROM fixture.items WHERE partition_id = $1")
            .bind(partition)
            .fetch_all(&self.pool)
            .await
            .unwrap()
            .into_iter()
            .collect()
    }

    pub(super) async fn begin_load(&self, partition: Uuid, held_by: &[Uuid]) -> Load {
        let mut tx = self.pool.begin().await.unwrap();
        let load = bulk::begin(&mut tx, partition, "a seed")
            .await
            .expect("begun");
        for replica in held_by {
            load.held_by(&self.engine, &mut tx, *replica)
                .await
                .expect("held by");
        }
        tx.commit().await.unwrap();
        load
    }

    pub(super) async fn finish_load(&self, load: Load) {
        let mut tx = self.pool.begin().await.unwrap();
        bulk::finish(&mut tx, load).await.expect("finished");
        tx.commit().await.unwrap();
    }

    /// Notes of any kind, done or not.
    async fn notes(&self) -> i64 {
        self.count("SELECT count(*) FROM sync.notes").await
    }

    /// The number of the newest note: a pass draws one too (`done_by`), so
    /// the numbers are not a count.
    async fn last_note(&self) -> i64 {
        self.count("SELECT coalesce(max(id), 0) FROM sync.notes")
            .await
    }

    /// A pass, and each of `models` takes what it was sent and says so.
    async fn round(
        &self,
        wire: &Wire,
        models: &mut BTreeMap<Uuid, Model>,
    ) -> BTreeMap<Uuid, Round> {
        self.pass(wire).await;
        let mut rounds = BTreeMap::new();
        for (replica, model) in models.iter_mut() {
            let mut round = Round::default();
            while let Some(bytes) = wire.next(*replica) {
                if let Some(Body::Down(down)) =
                    ToReplica::decode(bytes.as_slice()).expect("a message").body
                {
                    round.snapshot |= !down.snapshot_id.is_empty();
                    for table in &down.tables {
                        *round.upserts.entry(table.table.clone()).or_default() +=
                            table.upserts.len();
                        *round.deletes.entry(table.table.clone()).or_default() +=
                            table.deletes.len();
                        *round.kept.entry(table.table.clone()).or_default() += table.kept.len();
                    }
                }
                model.receive(&bytes, &Rules::ANY);
                wire.acknowledge(*replica);
                round.messages += 1;
            }
            if round.messages > 0 {
                self.acknowledge(*replica, self.last_sent(*replica).await)
                    .await;
            }
            rounds.insert(*replica, round);
        }
        rounds
    }
}

/// The ticket's load: in partition P, R1 declared to hold it and not live
/// yet, R2 running in P without it, R3 running in Q. What the load writes is
/// not noted row by row; R2 gets a snapshot with all of it once the load is
/// finished, R3 nothing, R1 stays held and gets everything once it is live
/// — by adoption from the load's mark, whole here: its items declare no
/// identity.
#[sqlx::test(migrations = false)]
async fn a_load_is_not_noted_and_provisions_who_lacks_it_once_finished(pool: crate::DbPool) {
    let world = world(pool).await;
    let [r2, _] = world.replicas;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let r1 = world.replica_in(p, false).await;
    let wire = Wire::new(0);
    let mut models: BTreeMap<Uuid, Model> =
        BTreeMap::from([(r2, world.follower(r2)), (r3, Model::default())]);
    world.write_items(None, q, &["q before"]).await;
    world.round(&wire, &mut models).await;

    let load = world.begin_load(p, &[r1]).await;
    assert_eq!(world.lifecycle(r1).await, Lifecycle::Pending);
    let before = world.notes().await;
    let names: Vec<String> = (0..40).map(|i| format!("seeded {i}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    for page in names.chunks(10) {
        world.write_items(Some(load), p, page).await;
    }
    assert_eq!(world.notes().await, before, "no note per row loaded");

    let rounds = world.round(&wire, &mut models).await;
    assert_eq!(rounds[&r2].messages, 0, "nothing noted, nothing sent yet");
    assert!(!items_of(&models[&r2]).contains("seeded 0"));

    world.finish_load(load).await;
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&r2].snapshot, "R2 is provisioned again");
    assert_eq!(items_of(&models[&r2]), world.items_in(p).await);
    assert_eq!(
        rounds[&r3].messages, 0,
        "R3, of another partition, gets nothing"
    );
    assert_eq!(items_of(&models[&r3]), names_of(&["q before"]));
    assert_eq!(
        world.lifecycle(r1).await,
        Lifecycle::Pending,
        "R1 stays held"
    );
    assert!(wire.next(r1).is_none(), "and is sent nothing");
    assert_eq!(world.lifecycle(r2).await, Lifecycle::Running);

    // Made live, R1 is provisioned — from scratch until adoption exists.
    world.live(r1, true).await;
    models.insert(r1, Model::default());
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&r1].snapshot);
    assert_eq!(items_of(&models[&r1]), world.items_in(p).await);
    assert_eq!(world.lifecycle(r1).await, Lifecycle::Running);
    let more = world.round(&wire, &mut models).await;
    assert!(
        more.values().all(|r| r.messages == 0),
        "settled once: {more:?}"
    );
}

/// What others change during the load is noted as ever, and so is what a
/// transaction in flight when the load began commits after: both are after
/// the load's mark, kept for R1 while it is held — where a provisioning by
/// adoption finds what to send it whole — and R1, made live, ends with
/// every change.
#[sqlx::test(migrations = false)]
async fn edits_during_a_load_and_in_flight_at_its_mark_reach_who_holds_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let wire = Wire::new(0);
    let r1 = world.replica_in(p, false).await;
    let old = world.write_items(None, p, &["old"]).await[0];
    world.round(&wire, &mut BTreeMap::new()).await;

    let mut in_flight = world.pool.begin().await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'in flight' WHERE id = $1")
        .bind(old)
        .execute(&mut *in_flight)
        .await
        .unwrap();
    let load = world.begin_load(p, &[r1]).await;
    in_flight.commit().await.unwrap();

    let loaded = world
        .write_items(Some(load), p, &["loaded", "edited"])
        .await;
    world
        .exec(
            "UPDATE fixture.items SET name = $3 WHERE id = $1 AND partition_id = $2",
            loaded[1],
            "edited by a user",
        )
        .await;
    world.write_items(None, p, &["a user's"]).await;
    world.finish_load(load).await;
    world.round(&wire, &mut BTreeMap::new()).await;
    world.prune_all().await;

    let mark: i64 = world
        .count(&format!(
            "SELECT mark FROM sync.replicas WHERE replica_id = '{r1}'"
        ))
        .await;
    let after: BTreeSet<String> = sqlx::query_scalar(&format!(
        "SELECT i.name FROM sync.notes n JOIN sync.marks m ON m.id = $1 \
           JOIN fixture.items i ON i.id::text = n.row_key \
          WHERE n.relation = 'items' AND {}",
        crate::lifecycle::after("n", "m")
    ))
    .bind(mark)
    .fetch_all(&world.pool)
    .await
    .unwrap()
    .into_iter()
    .collect();
    assert_eq!(
        after,
        names_of(&["in flight", "edited by a user", "a user's"]),
        "what others changed is after the mark, and what the load wrote has no note"
    );
    assert_eq!(world.retained(r1).await.expect("R1 retains").notes, 3);

    world.live(r1, true).await;
    let mut models = BTreeMap::from([(r1, Model::default())]);
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&r1]), world.items_in(p).await);
    assert!(items_of(&models[&r1]).contains("in flight"));
}

/// A replica of the partition made live while the load goes on, and not
/// declared to hold it, is provisioned when it arrives — with what the load
/// committed by then — and again once the load is finished: it ends with
/// everything.
#[sqlx::test(migrations = false)]
async fn a_replica_made_live_during_a_load_ends_with_everything(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let wire = Wire::new(0);
    let load = world.begin_load(p, &[]).await;
    world.write_items(Some(load), p, &["first page"]).await;
    let c = world.replica_in(p, true).await;
    let mut models = BTreeMap::from([(c, Model::default())]);
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&c].snapshot);
    assert_eq!(items_of(&models[&c]), names_of(&["first page"]));

    world.write_items(Some(load), p, &["second page"]).await;
    let rounds = world.round(&wire, &mut models).await;
    assert_eq!(rounds[&c].messages, 0);

    world.finish_load(load).await;
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&c].snapshot, "provisioned again");
    assert_eq!(
        items_of(&models[&c]),
        names_of(&["first page", "second page"])
    );
}

/// In a transaction enlisted in a load, a row of another partition, one
/// that leaves the load's partition or comes into it, and a row of a table
/// without the partition column are noted as ever: only a row in the
/// load's partition before and after is not.
#[sqlx::test(migrations = false)]
async fn what_crosses_the_partition_or_has_none_is_noted(pool: crate::DbPool) {
    let world = labelled(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r3, Model::default())]);
    let (leaving, coming) = (Uuid::now_v7(), Uuid::now_v7());
    let mut tx = world.pool.begin().await.unwrap();
    for (id, partition, name) in [(leaving, p, "leaving"), (coming, q, "coming")] {
        sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, $3)")
            .bind(id)
            .bind(partition)
            .bind(name)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    world.round(&wire, &mut models).await;

    let load = world.begin_load(p, &[]).await;
    let before = world.notes().await;
    let last = world.last_note().await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    for (sql, partition) in [
        (
            "INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, 'in P')",
            p,
        ),
        (
            "INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, 'in Q')",
            q,
        ),
    ] {
        sqlx::query(sql).bind(partition).execute(&mut *tx).await.unwrap();
    }
    sqlx::query("INSERT INTO fixture.labels VALUES (gen_random_uuid(), $1, 'a label')")
        .bind(r3)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.items SET partition_id = $2 WHERE id = $1")
        .bind(leaving)
        .bind(q)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.items SET partition_id = $2 WHERE id = $1")
        .bind(coming)
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let noted: Vec<(String, Option<Uuid>)> =
        sqlx::query_as("SELECT relation, partition_id FROM sync.notes WHERE id > $1 ORDER BY id")
            .bind(last)
            .fetch_all(&world.pool)
            .await
            .unwrap();
    let noted_after: i64 = world.notes().await - before;
    assert_eq!(
        noted_after, 6,
        "Q's row, the label, each row crossing on both sides — and not P's: {noted:?}"
    );
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&r3]), names_of(&["in Q", "leaving"]));
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.held WHERE relation = 'labels'")
            .await,
        1,
        "the label reached its replica"
    );
    assert_eq!(
        world
            .count(&format!(
                "SELECT count(*) FROM sync.held WHERE relation = 'labels' AND replica_id = '{r3}'"
            ))
            .await,
        1
    );
}

/// A `sync.bulk` no enlisting wrote — a load unknown, one finished, one of
/// another transaction, or set for the session — suppresses nothing, and
/// PostgreSQL warns, once a transaction.
#[sqlx::test(migrations = false)]
async fn a_forged_enlistment_notes_everything(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let load = world.begin_load(p, &[]).await;
    let mut other = world.pool.begin().await.unwrap();
    load.enlist(&mut other).await.unwrap();
    let elsewhere: String = sqlx::query_scalar("SELECT current_setting('sync.bulk')")
        .fetch_one(&mut *other)
        .await
        .unwrap();
    other.commit().await.unwrap();
    let finished = world.begin_load(p, &[]).await;
    world.finish_load(finished).await;
    // Each as a transaction would set it: `{xact}` is its own id.
    for forged in [
        "999999/{xact}".to_owned(),
        "not a load".to_owned(),
        elsewhere,
        format!("{}/{{xact}}", finished.id()),
    ] {
        let before = world.notes().await;
        let mut tx = world.pool.begin().await.unwrap();
        let xact: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let forged = forged.replace("{xact}", &xact);
        sqlx::query("SELECT set_config('sync.bulk', $1, true)")
            .bind(&forged)
            .execute(&mut *tx)
            .await
            .unwrap();
        for name in ["one", "two"] {
            sqlx::query(
                "INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, $2)",
            )
            .bind(p)
            .bind(name)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        let warned: Option<String> =
            sqlx::query_scalar("SELECT current_setting('sync.bulk_refused', true)")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(world.notes().await, before + 2, "{forged}: every row noted");
        assert_eq!(warned.as_deref(), Some(forged.as_str()), "{forged}: warned");
    }

    // Set for the session, it enlists no later transaction.
    let mut conn = world.pool.acquire().await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    let mine: String = sqlx::query_scalar("SELECT current_setting('sync.bulk')")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    sqlx::query(&format!("SET sync.bulk = '{mine}'"))
        .execute(&mut *conn)
        .await
        .unwrap();
    let before = world.notes().await;
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, 'later')")
        .bind(p)
        .execute(&mut *conn)
        .await
        .unwrap();
    assert_eq!(world.notes().await, before + 1);

    // Finished in the transaction itself, what it writes after is noted.
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    bulk::finish(&mut tx, load).await.unwrap();
    let before = world.notes().await;
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, 'after')")
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(world.notes().await, before + 1);
}

/// A load is enlisted in, and held by, only while it is open, and only in a
/// transaction; finished once, finishing it again is harmless.
#[sqlx::test(migrations = false)]
async fn a_load_is_used_only_while_it_is_open(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let load = world.begin_load(p, &[]).await;
    let mut conn = world.pool.acquire().await.unwrap();
    assert!(matches!(
        load.enlist(&mut conn).await,
        Err(Error::Misuse(_))
    ));
    let other = world.replica_in(Uuid::now_v7(), true).await;
    world.round(&Wire::new(0), &mut BTreeMap::new()).await;
    let mut tx = world.pool.begin().await.unwrap();
    let refused = load.held_by(&world.engine, &mut tx, other).await;
    assert!(matches!(refused, Err(Error::Misuse(_))), "{refused:?}");
    drop(tx);
    world.finish_load(load).await;
    world.finish_load(load).await;
    let mut tx = world.pool.begin().await.unwrap();
    assert!(matches!(load.enlist(&mut tx).await, Err(Error::Misuse(_))));
    drop(tx);
    let mut tx = world.pool.begin().await.unwrap();
    let r = world.replica_in(p, false).await;
    assert!(matches!(
        load.held_by(&world.engine, &mut tx, r).await,
        Err(Error::Misuse(_))
    ));
    drop(tx);
    let mut tx = world.pool.begin().await.unwrap();
    assert!(matches!(
        bulk::finish(&mut tx, Load::from_id(load.id() + 100)).await,
        Err(Error::Misuse(_))
    ));
}

/// A load is finished once every transaction enlisted in it ended: the
/// finish waits for one under way, so the pass that settles the load sees
/// what it wrote.
#[sqlx::test(migrations = false)]
async fn a_load_is_finished_after_what_is_enlisted_in_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let p = world.partition;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(a, world.follower(a))]);
    let load = world.begin_load(p, &[]).await;
    let mut page = world.pool.begin().await.unwrap();
    load.enlist(&mut page).await.unwrap();
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, 'late page')")
        .bind(p)
        .execute(&mut *page)
        .await
        .unwrap();
    let pool = world.pool.clone();
    let finishing = tokio::spawn(async move {
        let mut tx = pool.begin().await.unwrap();
        bulk::finish(&mut tx, load).await.unwrap();
        tx.commit().await.unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!finishing.is_finished(), "the finish waits for the page");
    world.round(&wire, &mut models).await;
    page.commit().await.unwrap();
    finishing.await.unwrap();
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&a]), names_of(&["late page"]));
}

/// A replica running that the host says holds the load, by other means, is
/// left as it is during the load and provisioned again — from scratch until
/// adoption exists — when it is settled; one suspended, held or not, is
/// left suspended, and provisioned when it resumes.
#[sqlx::test(migrations = false)]
async fn a_running_replica_that_holds_the_load_is_provisioned_when_it_settles(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let p = world.partition;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(a, world.follower(a))]);
    world.suspend(Scope::Replicas(&[b])).await;
    let load = world.begin_load(p, &[a, b]).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Running);
    world.write_items(Some(load), p, &["loaded"]).await;
    world.finish_load(load).await;
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&a].snapshot);
    assert_eq!(items_of(&models[&a]), names_of(&["loaded"]));
    assert_eq!(world.lifecycle(b).await, Lifecycle::Suspended);
    assert!(wire.next(b).is_none());
    world.resume(Scope::Replicas(&[b])).await;
    let mut models = BTreeMap::from([(b, world.follower(b))]);
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&b]), names_of(&["loaded"]));
}

/// The changes of a partition no replica is sent to in, of rows no replica
/// holds, are done without planning — but not a change of no partition, nor
/// one of a row a replica holds; kept for a replica waiting in the
/// partition; and a replica of the partition that comes later is
/// provisioned with everything.
#[sqlx::test(migrations = false)]
async fn changes_of_a_partition_no_replica_is_sent_to_in_are_done_unplanned(pool: crate::DbPool) {
    let world = labelled(pool).await;
    let z = Uuid::now_v7();
    let wire = Wire::new(0);
    let s = world.replica_in(z, true).await;
    let mut models = BTreeMap::from([(s, Model::default())]);
    let held = world.write_items(None, z, &["held"]).await[0];
    world.round(&wire, &mut models).await;
    world.suspend(Scope::Replicas(&[s])).await;

    world.write_items(None, z, &["one", "two"]).await;
    sqlx::query("UPDATE fixture.items SET name = 'held, renamed' WHERE id = $1")
        .bind(held)
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fixture.labels VALUES (gen_random_uuid(), $1, 'a label')")
        .bind(world.replicas[0])
        .execute(&world.pool)
        .await
        .unwrap();
    let outcome = world.pass(&wire).await;
    assert_eq!(
        outcome.done, 2,
        "the renamed row, held by s, and the label, of no partition, planned; the rest not"
    );
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.notes WHERE done_at IS NULL")
            .await,
        0
    );
    world.prune_all().await;
    assert_eq!(
        world.retained(s).await.expect("s retains").notes,
        4,
        "kept for s, done or not: its partition's, and the label's, of none"
    );

    let d = world.replica_in(z, true).await;
    models.insert(d, Model::default());
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&d].snapshot);
    assert_eq!(items_of(&models[&d]), world.items_in(z).await);
    world.resume(Scope::Replicas(&[s])).await;
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&s]), world.items_in(z).await);
}

/// Every load not settled is listed, with who holds it, until the relay
/// settles it — as the dashboard reads it.
#[sqlx::test(migrations = false)]
async fn the_status_lists_the_loads_not_settled(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let r1 = world.replica_in(p, false).await;
    let open = world.begin_load(p, &[r1]).await;
    let finished = world.begin_load(p, &[]).await;
    world.finish_load(finished).await;
    world.begin_load(Uuid::now_v7(), &[]).await;
    let mut conn = world.pool.acquire().await.unwrap();
    let loads = bulk::loads(&mut conn, Some(p)).await.unwrap();
    let listed: Vec<(i64, Vec<Uuid>, bool)> = loads
        .loads
        .iter()
        .map(|l| (l.id, l.held_by.clone(), l.finished_at.is_some()))
        .collect();
    assert_eq!(
        listed,
        [(open.id(), vec![r1], false), (finished.id(), vec![], true)]
    );
    assert_eq!(bulk::loads(&mut conn, None).await.unwrap().loads.len(), 3);

    let json = serde_json::to_string_pretty(
        &super::super::status::Stable::default().of(serde_json::to_value(&loads).unwrap()),
    )
    .unwrap();
    crate::status::tests::matches_contract(
        "fixtures/loads.ts",
        &format!(
            "// Generated by magic_sync's `the_status_lists_the_loads_not_settled`: \
             UPDATE_CONTRACT=1 rewrites it.\n\
             import type {{ Loads }} from '../types.js'\n\n\
             export default {json} satisfies Loads\n"
        ),
    );

    world.round(&Wire::new(0), &mut BTreeMap::new()).await;
    let loads = bulk::loads(&mut conn, Some(p)).await.unwrap();
    assert_eq!(loads.loads.len(), 1, "the finished one settled");
}

/// A load's mark is kept while the load is not settled, past the prune;
/// a load settled longer ago than the prune keeps is let go of, and its
/// mark with it.
#[sqlx::test(migrations = false)]
async fn a_loads_mark_is_kept_until_it_is_settled_and_pruned(pool: crate::DbPool) {
    let world = world(pool).await;
    let load = world.begin_load(world.partition, &[]).await;
    world.prune_all().await;
    assert_eq!(world.count("SELECT count(*) FROM sync.marks").await, 1);
    world.finish_load(load).await;
    world.round(&Wire::new(0), &mut BTreeMap::new()).await;
    world.prune_all().await;
    assert_eq!(world.count("SELECT count(*) FROM sync.bulk_loads").await, 0);
    assert_eq!(world.count("SELECT count(*) FROM sync.marks").await, 0);
}

fn names_of(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

/// A row assigned to a replica, partitioned: the replica named may be of
/// another partition.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "tags",
    schema = "fixture",
    mirror = "catalog",
    sync = "assigned(replica_id)"
)]
struct Tag {
    id: Uuid,
    partition_id: Uuid,
    replica_id: Uuid,
    name: String,
}

/// A row of its partition that points at an item, of whatever partition:
/// the item goes with it.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "picks",
    schema = "fixture",
    mirror = "catalog",
    sync = "broadcast"
)]
struct Pick {
    id: Uuid,
    partition_id: Uuid,
    item_id: Uuid,
}

const CROSSING: &str = "
CREATE TABLE fixture.tags (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, replica_id UUID NOT NULL, name TEXT NOT NULL);
CREATE TABLE fixture.picks (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL,
    item_id UUID NOT NULL REFERENCES fixture.items (id));
";

/// The world, with rows that reach replicas of other partitions.
async fn crossing(pool: crate::DbPool) -> World {
    let (replicas, partition) = founded(&pool, CROSSING).await;
    let codecs = vec![
        Codec::new::<Item, ItemRow>(to_wire, from_wire, None),
        Codec::json::<Tag>(None),
        Codec::json::<Pick>(None),
    ];
    provisioned(pool, codecs, replicas, partition).await
}

/// What a load writes that reaches a replica of another partition is not
/// noted either: once the load is settled, that replica is sent it — a row
/// assigned to it, and the new version of one it holds because a row of its
/// own points at it — and nothing more; it is not provisioned again.
#[sqlx::test(migrations = false)]
async fn what_a_load_writes_for_another_partition_reaches_it(pool: crate::DbPool) {
    let world = crossing(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r3, Model::default())]);
    let pointed = world.write_items(None, p, &["pointed at"]).await[0];
    sqlx::query("INSERT INTO fixture.picks VALUES (gen_random_uuid(), $1, $2)")
        .bind(q)
        .bind(pointed)
        .execute(&world.pool)
        .await
        .unwrap();
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&r3]), names_of(&["pointed at"]));

    let load = world.begin_load(p, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'renamed by the load' WHERE id = $1")
        .bind(pointed)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fixture.tags VALUES (gen_random_uuid(), $1, $2, 'for r3')")
        .bind(p)
        .bind(r3)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    world.round(&wire, &mut models).await;
    assert_eq!(
        world
            .count(&format!(
                "SELECT count(*) FROM sync.held WHERE relation = 'tags' AND replica_id = '{r3}'"
            ))
            .await,
        0,
        "the row assigned to r3, not noted"
    );
    world.finish_load(load).await;
    let mut sent = Round::default();
    for _ in 0..3 {
        let round = world.round(&wire, &mut models).await.remove(&r3).unwrap();
        sent.snapshot |= round.snapshot;
        for (t, n) in round.upserts {
            *sent.upserts.entry(t).or_default() += n;
        }
    }
    assert!(!sent.snapshot, "r3 is not provisioned again");
    assert_eq!(
        counted(&sent.upserts),
        BTreeMap::from([("items", 1), ("tags", 1)]),
        "the row assigned to it, and the one it holds, renamed"
    );
    assert_eq!(items_of(&models[&r3]), names_of(&["renamed by the load"]));
}

/// A group table's row a load inserts in its partition is not noted — the
/// load records the table — but one it updates is, as ever; and what a
/// routing view reads is noted whatever the load: a note a statement and a
/// partition, not a row.
#[sqlx::test(migrations = false)]
async fn a_loads_group_inserts_are_left_out_and_routing_changes_noted(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    sqlx::raw_sql(
        "CREATE TABLE fixture.members (id UUID PRIMARY KEY, partition_id UUID NOT NULL, list INT); \
         CREATE TRIGGER sync_note_group AFTER INSERT OR UPDATE OR DELETE ON fixture.members \
           FOR EACH ROW EXECUTE FUNCTION sync.note_partitioned_group('members', 'id', 'members', 'partition_id'); \
         CREATE TRIGGER sync_reroute_insert AFTER INSERT ON fixture.members \
           REFERENCING NEW TABLE AS sync_new \
           FOR EACH STATEMENT EXECUTE FUNCTION sync.note_reroute('\"fixture\".\"members\"', 'partition_id');",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    let load = world.begin_load(p, &[]).await;
    let last = world.last_note().await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    let member = Uuid::now_v7();
    sqlx::query("INSERT INTO fixture.members VALUES ($1, $2, 1)")
        .bind(member)
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    let kinds: Vec<String> =
        sqlx::query_scalar("SELECT kind FROM sync.notes WHERE id > $1 ORDER BY kind")
            .bind(last)
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    assert_eq!(kinds, ["rerouted"]);
    sqlx::query("UPDATE fixture.members SET list = 2 WHERE id = $1")
        .bind(member)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let kinds: Vec<String> =
        sqlx::query_scalar("SELECT kind FROM sync.notes WHERE id > $1 ORDER BY kind")
            .bind(last)
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(
        kinds,
        ["members", "members", "rerouted"],
        "the update, each version, as ever"
    );
    let written: Vec<String> = sqlx::query_scalar("SELECT relation FROM sync.bulk_tables")
        .fetch_all(&world.pool)
        .await
        .unwrap();
    assert_eq!(written, ["members"]);
}

/// While a load is open, the changes of its partition after its mark are
/// kept past the prune: a replica held by it later is held at that mark,
/// and keeps them.
#[sqlx::test(migrations = false)]
async fn an_open_load_keeps_what_changed_after_its_mark(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let wire = Wire::new(0);
    let load = world.begin_load(p, &[]).await;
    world.write_items(None, p, &["a user's"]).await;
    world.round(&wire, &mut BTreeMap::new()).await;
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 1, "kept for the load");
    let r1 = world.replica_in(p, false).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.held_by(&world.engine, &mut tx, r1).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(world.retained(r1).await.expect("r1 retains").notes, 1);
    world.finish_load(load).await;
    world.round(&wire, &mut BTreeMap::new()).await;
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 1, "kept for r1");
}

/// A replica held already at a mark before the load's keeps its mark, and
/// what changed after it.
#[sqlx::test(migrations = false)]
async fn a_replica_held_before_a_load_keeps_its_mark(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let r1 = world.replica_in(p, false).await;
    let earlier = world.mark().await;
    world.hold(r1, earlier).await;
    world.write_items(None, p, &["between"]).await;
    let load = world.begin_load(p, &[r1]).await;
    let kept = world.retained(r1).await.expect("r1 retains");
    assert_eq!((kept.mark, kept.notes), (Some(earlier.id()), 1));
    assert_eq!(
        world.count("SELECT count(*) FROM sync.bulk_holders").await,
        1
    );
    world.finish_load(load).await;
}

/// A transaction that sets `sync.bulk` by hand, as enlisting would, makes a
/// finish wait for it all the same: what it writes unnoted is in the pass
/// that settles the load. And a load is enlisted in by a `READ COMMITTED`
/// transaction only.
#[sqlx::test(migrations = false)]
async fn a_load_set_by_hand_holds_its_finish_too(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let p = world.partition;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(a, world.follower(a))]);
    let load = world.begin_load(p, &[]).await;
    let mut page = world.pool.begin().await.unwrap();
    sqlx::query("SELECT set_config('sync.bulk', $1::text || '/' || pg_current_xact_id(), true)")
        .bind(load.id())
        .execute(&mut *page)
        .await
        .unwrap();
    let before = world.notes().await;
    sqlx::query(
        "INSERT INTO fixture.items (id, partition_id, name) VALUES (gen_random_uuid(), $1, 'by hand')",
    )
    .bind(p)
    .execute(&mut *page)
    .await
    .unwrap();
    let pool = world.pool.clone();
    let finishing = tokio::spawn(async move {
        let mut tx = pool.begin().await.unwrap();
        bulk::finish(&mut tx, load).await.unwrap();
        tx.commit().await.unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!finishing.is_finished(), "the finish waits for it");
    page.commit().await.unwrap();
    finishing.await.unwrap();
    assert_eq!(world.notes().await, before, "unnoted");
    world.round(&wire, &mut models).await;
    assert_eq!(items_of(&models[&a]), names_of(&["by hand"]));

    let other = world.begin_load(p, &[]).await;
    let mut tx = world
        .pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    assert!(matches!(other.enlist(&mut tx).await, Err(Error::Misuse(_))));
}

/// An update in the load's partition that changes a row's key is noted, as
/// ever: the row is gone from its old key, which a replica of another
/// partition may hold.
#[sqlx::test(migrations = false)]
async fn a_key_changed_by_a_load_is_noted(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let id = world.write_items(None, p, &["keyed"]).await[0];
    let load = world.begin_load(p, &[]).await;
    let last = world.last_note().await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'renamed' WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.items SET id = gen_random_uuid() WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let keys: Vec<String> = sqlx::query_scalar("SELECT row_key FROM sync.notes WHERE id > $1")
        .bind(last)
        .fetch_all(&world.pool)
        .await
        .unwrap();
    assert_eq!(
        keys.len(),
        2,
        "the old key and the new, not the rename: {keys:?}"
    );
    assert_eq!(keys[0], id.to_string());
}

/// A pass that only marks changes done unplanned did work: the relay goes
/// on to the next pass at once.
#[sqlx::test(migrations = false)]
async fn changes_done_unplanned_count_as_work(pool: crate::DbPool) {
    let world = world(pool).await;
    world
        .write_items(None, Uuid::now_v7(), &["nobody's", "nobody's either"])
        .await;
    let outcome = world.pass(&Wire::new(0)).await;
    assert_eq!((outcome.done, outcome.unplanned), (0, 2));
}

/// What a load left out reaches a replica of another partition that holds
/// a row of it, whatever the engine that settles the load says of which
/// tables are bound to their partition — a deploy while it was open may
/// have changed that: the tables the load wrote are recorded as it writes
/// them.
#[sqlx::test(migrations = false)]
async fn a_load_settled_by_another_build_reaches_holders_elsewhere(pool: crate::DbPool) {
    let mut world = crossing(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r3, Model::default())]);
    let pointed = world.write_items(None, p, &["pointed at"]).await[0];
    sqlx::query("INSERT INTO fixture.picks VALUES (gen_random_uuid(), $1, $2)")
        .bind(q)
        .bind(pointed)
        .execute(&world.pool)
        .await
        .unwrap();
    world.round(&wire, &mut models).await;
    let load = world.begin_load(p, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'renamed by the load' WHERE id = $1")
        .bind(pointed)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    world.finish_load(load).await;
    // The build that settles it binds no table to its partition.
    world.engine.bound.clear();
    let mut snapshot = false;
    for _ in 0..3 {
        snapshot |= world.round(&wire, &mut models).await[&r3].snapshot;
    }
    assert!(!snapshot);
    assert_eq!(items_of(&models[&r3]), names_of(&["renamed by the load"]));
}

/// Finished outside a transaction, a load is finished in one of its own:
/// the lock that holds off every enlisting is held while it is finished.
#[sqlx::test(migrations = false)]
async fn a_load_finished_outside_a_transaction_is_finished_under_its_lock(pool: crate::DbPool) {
    let world = world(pool).await;
    // Refuses a finish not under the load's lock, taken alone.
    sqlx::raw_sql(
        "CREATE FUNCTION fixture.locked() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF NOT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' \
                            AND pid = pg_backend_pid() AND mode = 'ExclusiveLock' AND granted \
                            AND classid = 1396853835 AND objid = NEW.id AND objsubid = 2) THEN \
             RAISE EXCEPTION 'finished without its lock'; \
           END IF; \
           RETURN NEW; \
         END $$; \
         CREATE TRIGGER locked BEFORE UPDATE ON sync.bulk_loads \
           FOR EACH ROW WHEN (NEW.finished_at IS NOT NULL AND OLD.finished_at IS NULL) \
           EXECUTE FUNCTION fixture.locked();",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    let load = world.begin_load(world.partition, &[]).await;
    let mut conn = world.pool.acquire().await.unwrap();
    bulk::finish(&mut conn, load).await.expect("finished");
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.bulk_loads WHERE finished_at IS NOT NULL")
            .await,
        1
    );
}

/// A load settled is kept past the prune while a replica of its partition
/// waits at a mark taken before it: what it wrote has no notes, and that
/// replica, provisioned by adoption from its mark, needs to know — until
/// the pass that adopts it.
#[sqlx::test(migrations = false)]
async fn a_load_is_kept_while_a_replica_waits_at_a_mark_before_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    world.suspend(Scope::Replicas(&[a])).await;
    let load = world.begin_load(world.partition, &[]).await;
    world
        .write_items(Some(load), world.partition, &["loaded"])
        .await;
    world.finish_load(load).await;
    world.round(&wire, &mut BTreeMap::new()).await;
    world.prune_all().await;
    assert_eq!(world.count("SELECT count(*) FROM sync.bulk_loads").await, 1);
    world.resume(Scope::Replicas(&[a])).await;
    world.prune_all().await;
    assert_eq!(
        world.count("SELECT count(*) FROM sync.bulk_loads").await,
        1,
        "the adoption is still to come"
    );
    world.round(&wire, &mut BTreeMap::new()).await;
    world.prune_all().await;
    assert_eq!(world.count("SELECT count(*) FROM sync.bulk_loads").await, 0);
}

/// Held only as what points at it: no rule of its own.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(table = "regions", schema = "fixture", mirror = "catalog")]
struct Region {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

/// Assigned to a replica, of whatever partition, in a region.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "duties",
    schema = "fixture",
    mirror = "catalog",
    sync = "assigned(replica_id)"
)]
struct Duty {
    id: Uuid,
    partition_id: Uuid,
    replica_id: Uuid,
    region_id: Uuid,
    name: String,
}

/// Goes wherever its duty goes.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "steps",
    schema = "fixture",
    mirror = "catalog",
    sync = "follows(duty_id)"
)]
struct Step {
    id: Uuid,
    partition_id: Uuid,
    duty_id: Uuid,
    name: String,
}

/// Routed by a view of rules: to a replica of its own partition.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(table = "memos", schema = "fixture", mirror = "catalog")]
#[row(sync = "routed(view = fixture.memo_replicas, row = memo_id, replica = replica_id)")]
struct Memo {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

const SEEDED: &str = "
CREATE TABLE fixture.regions (id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL);
CREATE TABLE fixture.duties (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL, replica_id UUID NOT NULL,
    region_id UUID NOT NULL REFERENCES fixture.regions (id), name TEXT NOT NULL);
CREATE TABLE fixture.steps (
    id UUID PRIMARY KEY, partition_id UUID NOT NULL,
    duty_id UUID NOT NULL REFERENCES fixture.duties (id), name TEXT NOT NULL);
CREATE TABLE fixture.memos (id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL);
CREATE TABLE fixture.memo_rules (
    memo_id UUID NOT NULL REFERENCES fixture.memos (id), replica_id UUID NOT NULL,
    partition_id UUID NOT NULL, PRIMARY KEY (memo_id, replica_id));
CREATE VIEW fixture.memo_replicas AS SELECT memo_id, replica_id, partition_id FROM fixture.memo_rules;
CREATE TABLE fixture.lists (id UUID PRIMARY KEY, partition_id UUID NOT NULL);
CREATE TABLE fixture.crews (id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL);
CREATE TABLE fixture.crew_members (
    list_id UUID NOT NULL REFERENCES fixture.lists (id),
    crew_id UUID NOT NULL REFERENCES fixture.crews (id),
    partition_id UUID NOT NULL, PRIMARY KEY (list_id, crew_id));
CREATE TABLE fixture.replica_lists (
    list_id UUID NOT NULL REFERENCES fixture.lists (id),
    replica_id UUID NOT NULL REFERENCES fixture.t_replicas (id),
    partition_id UUID NOT NULL, PRIMARY KEY (list_id, replica_id));
";

/// In the groups given to a replica, of whatever partition.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(table = "crews", schema = "fixture", mirror = "catalog")]
#[row(sync = "grouped(members = crew_members, assigned = replica_lists)")]
struct Crew {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

/// The world of a seed: regions, duties assigned to replicas of any
/// partition, the steps that follow them, and memos a view routes.
async fn seeded(pool: crate::DbPool) -> World {
    let (replicas, partition) = founded(&pool, SEEDED).await;
    let codecs = vec![
        Codec::new::<Item, ItemRow>(to_wire, from_wire, None),
        Codec::json::<Region>(None),
        Codec::json::<Duty>(None),
        Codec::json::<Step>(None),
        Codec::json::<Memo>(None),
        Codec::json::<Crew>(None),
    ];
    provisioned(pool, codecs, replicas, partition).await
}

/// A JSON row as text, its members in the order of their names.
fn canonical(row: &serde_json::Value) -> String {
    let members: BTreeMap<&String, String> = row
        .as_object()
        .expect("a row")
        .iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    format!("{members:?}")
}

/// The rows a modelled replica holds of `table`, as JSON.
fn json_rows(model: &Model, table: &str) -> BTreeSet<String> {
    model
        .rows
        .iter()
        .filter(|((t, _), _)| t == table)
        .map(|(_, bytes)| canonical(&serde_json::from_slice(bytes).expect("a JSON row")))
        .collect()
}

impl World {
    /// Every statement of `sql`.
    async fn exec_all(&self, sql: &str) {
        sqlx::raw_sql(sql).execute(&self.pool).await.expect(sql);
    }

    /// The rows of `sql`, each as JSON.
    async fn json_of(&self, sql: &str, replica: Uuid) -> BTreeSet<String> {
        sqlx::query_scalar::<_, serde_json::Value>(sql)
            .bind(replica)
            .fetch_all(&self.pool)
            .await
            .expect(sql)
            .iter()
            .map(canonical)
            .collect()
    }

    /// What `replica` should hold of the seed's tables, row by row and
    /// value by value: its duties, the regions they are in, their steps.
    async fn owed(&self, replica: Uuid) -> [BTreeSet<String>; 3] {
        [
            self.json_of(
                "SELECT to_jsonb(d) FROM fixture.duties d WHERE d.replica_id = $1",
                replica,
            )
            .await,
            self.json_of(
                "SELECT DISTINCT to_jsonb(g) FROM fixture.regions g \
                   JOIN fixture.duties d ON d.region_id = g.id WHERE d.replica_id = $1",
                replica,
            )
            .await,
            self.json_of(
                "SELECT to_jsonb(s) FROM fixture.steps s \
                   JOIN fixture.duties d ON d.id = s.duty_id WHERE d.replica_id = $1",
                replica,
            )
            .await,
        ]
    }

    async fn region(&self, conn: &mut Conn, partition: Uuid, name: &str) -> Uuid {
        let id = Uuid::now_v7();
        sqlx::query("INSERT INTO fixture.regions VALUES ($1, $2, $3)")
            .bind(id)
            .bind(partition)
            .bind(name)
            .execute(&mut *conn)
            .await
            .expect("a region");
        id
    }

    async fn duty(
        &self,
        conn: &mut Conn,
        partition: Uuid,
        replica: Uuid,
        region: Uuid,
        name: &str,
    ) -> Uuid {
        let id = Uuid::now_v7();
        sqlx::query("INSERT INTO fixture.duties VALUES ($1, $2, $3, $4, $5)")
            .bind(id)
            .bind(partition)
            .bind(replica)
            .bind(region)
            .bind(name)
            .execute(&mut *conn)
            .await
            .expect("a duty");
        id
    }

    async fn step(&self, conn: &mut Conn, partition: Uuid, duty: Uuid, name: &str) {
        sqlx::query("INSERT INTO fixture.steps VALUES (gen_random_uuid(), $1, $2, $3)")
            .bind(partition)
            .bind(duty)
            .bind(name)
            .execute(&mut *conn)
            .await
            .expect("a step");
    }
}

/// Rounds until nothing is sent, each counted together.
async fn settle_rounds(
    world: &World,
    wire: &Wire,
    models: &mut BTreeMap<Uuid, Model>,
) -> BTreeMap<Uuid, Round> {
    let mut total: BTreeMap<Uuid, Round> = BTreeMap::new();
    for _ in 0..20 {
        let rounds = world.round(wire, models).await;
        let quiet = rounds.values().all(|r| r.messages == 0)
            && world
                .count("SELECT count(*) FROM sync.notes WHERE done_at IS NULL")
                .await
                == 0;
        for (replica, round) in rounds {
            let sum = total.entry(replica).or_default();
            sum.snapshot |= round.snapshot;
            sum.messages += round.messages;
            for (t, n) in round.upserts {
                *sum.upserts.entry(t).or_default() += n;
            }
            for (t, n) in round.deletes {
                *sum.deletes.entry(t).or_default() += n;
            }
            for (t, n) in round.kept {
                *sum.kept.entry(t).or_default() += n;
            }
        }
        if quiet {
            return total;
        }
    }
    panic!("still sending after 20 rounds");
}

/// Counts by table, the empty ones left out.
fn counted(counts: &BTreeMap<String, usize>) -> BTreeMap<&str, usize> {
    counts
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(t, n)| (t.as_str(), *n))
        .collect()
}

/// A load into P that writes rows of every kind of rule with the partition
/// column — held as what points at them, assigned, following another,
/// routed — notes none of them; once it is finished, the replica of P that
/// does not hold it is provisioned again, and one of another partition that
/// the rules reach is sent exactly what it lacks, what changed of what it
/// holds and what it no longer should hold — with the edits others made
/// meanwhile, and the one in flight when the load began — and ends holding
/// what the server says, value by value; nothing else of it travels.
#[sqlx::test(migrations = false)]
async fn a_load_sends_another_partition_only_the_difference(pool: crate::DbPool) {
    let world = seeded(pool).await;
    let [r2, _] = world.replicas;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r2, world.follower(r2)), (r3, Model::default())]);

    // Before the load, noted: what r3 is assigned in P, and in Q.
    let mut conn = world.pool.acquire().await.unwrap();
    let g0 = world.region(&mut conn, p, "g0").await;
    let g1 = world.region(&mut conn, p, "g1").await;
    let d0 = world.duty(&mut conn, p, r3, g0, "d0").await;
    let d1 = world.duty(&mut conn, p, r3, g1, "d1").await;
    let d2 = world.duty(&mut conn, p, r3, g1, "d2").await;
    let gq = world.region(&mut conn, q, "gq").await;
    world.duty(&mut conn, q, r3, gq, "dq").await;
    settle_rounds(&world, &wire, &mut models).await;
    assert_eq!(json_rows(&models[&r3], "duties").len(), 4);

    // In flight when the load begins, committed after.
    let mut in_flight = world.pool.begin().await.unwrap();
    sqlx::query("UPDATE fixture.regions SET name = 'g1, in flight' WHERE id = $1")
        .bind(g1)
        .execute(&mut *in_flight)
        .await
        .unwrap();
    let load = world.begin_load(p, &[]).await;
    in_flight.commit().await.unwrap();
    let last = world.last_note().await;

    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    let g2 = world.region(&mut tx, p, "g2").await;
    let d3 = world.duty(&mut tx, p, r3, g2, "d3").await;
    world.duty(&mut tx, p, r3, g2, "d4").await;
    world.duty(&mut tx, p, r2, g2, "d5").await;
    world.step(&mut tx, p, d0, "s0").await;
    world.step(&mut tx, p, d3, "s1").await;
    for (sql, id) in [
        (
            "UPDATE fixture.duties SET name = 'd0, renamed' WHERE id = $1",
            d0,
        ),
        (
            "UPDATE fixture.regions SET name = 'g0, renamed' WHERE id = $1",
            g0,
        ),
    ] {
        sqlx::query(sql).bind(id).execute(&mut *tx).await.unwrap();
    }
    // Given to another replica, of P: taken back from r3.
    sqlx::query("UPDATE fixture.duties SET replica_id = $2 WHERE id = $1")
        .bind(d2)
        .bind(r2)
        .execute(&mut *tx)
        .await
        .unwrap();
    let memo = Uuid::now_v7();
    sqlx::query("INSERT INTO fixture.memos VALUES ($1, $2, 'm0')")
        .bind(memo)
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fixture.memo_rules VALUES ($1, $2, $3)")
        .bind(memo)
        .bind(r2)
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let kinds: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT kind, relation FROM sync.notes WHERE id > $1 AND kind = 'row' ORDER BY id",
    )
    .bind(last)
    .fetch_all(&world.pool)
    .await
    .unwrap();
    assert_eq!(kinds, [], "no row noted of what the load wrote");

    // A user's edit during the load, of a row r3 holds and of one the load
    // wrote: noted, and each sent once.
    for (sql, id) in [
        (
            "UPDATE fixture.duties SET name = 'd1, by a user' WHERE id = $1",
            d1,
        ),
        (
            "UPDATE fixture.duties SET name = 'd3, by a user' WHERE id = $1",
            d3,
        ),
    ] {
        sqlx::query(sql)
            .bind(id)
            .execute(&world.pool)
            .await
            .unwrap();
    }
    let during = settle_rounds(&world, &wire, &mut models).await;
    assert_eq!(
        counted(&during[&r3].upserts),
        BTreeMap::from([("duties", 2), ("regions", 2), ("steps", 1)]),
        "d1, g1 and d3, noted — d3 with its region and its step, which it lacks"
    );

    world.finish_load(load).await;
    let settled = settle_rounds(&world, &wire, &mut models).await;
    assert!(settled[&r2].snapshot, "r2, of P, is provisioned again");
    assert!(!settled[&r3].snapshot, "r3 is sent the difference only");
    assert_eq!(
        counted(&settled[&r3].upserts),
        BTreeMap::from([("duties", 2), ("regions", 1), ("steps", 1)]),
        "d0 renamed, d4 new, g0 renamed, s0 new: nothing r3 had already"
    );
    assert_eq!(
        counted(&settled[&r3].deletes),
        BTreeMap::from([("duties", 1)]),
        "d2, given to r2"
    );
    let [duties, regions, steps] = world.owed(r3).await;
    assert_eq!(json_rows(&models[&r3], "duties"), duties);
    assert_eq!(json_rows(&models[&r3], "regions"), regions);
    assert_eq!(json_rows(&models[&r3], "steps"), steps);
    assert_eq!(json_rows(&models[&r3], "memos").len(), 0);
    let [duties, regions, steps] = world.owed(r2).await;
    assert_eq!(json_rows(&models[&r2], "duties"), duties);
    assert_eq!(json_rows(&models[&r2], "regions"), regions);
    assert_eq!(json_rows(&models[&r2], "steps"), steps);
    assert_eq!(json_rows(&models[&r2], "memos").len(), 1);
    let more = settle_rounds(&world, &wire, &mut models).await;
    assert!(more.values().all(|r| r.messages == 0), "settled once");
}

/// The difference a finished load owes a replica of another partition is
/// planned a note and a batch at a time, beside the rest: a relay cut in
/// the middle — its pass rolled back, or stopped between two — goes on
/// where it was, and every row goes once.
#[sqlx::test(migrations = false)]
async fn a_load_cut_while_it_settles_goes_on_where_it_was(pool: crate::DbPool) {
    let world = seeded(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r3, Model::default())]);
    let mut conn = world.pool.acquire().await.unwrap();
    let g0 = world.region(&mut conn, p, "g0").await;
    let mut held = Vec::new();
    for n in 0..6 {
        held.push(world.duty(&mut conn, p, r3, g0, &format!("held {n}")).await);
    }
    settle_rounds(&world, &wire, &mut models).await;

    let load = world.begin_load(p, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    for id in held.iter().step_by(2) {
        sqlx::query("UPDATE fixture.duties SET name = name || ', renamed' WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    for n in 0..3 {
        world.duty(&mut tx, p, r3, g0, &format!("loaded {n}")).await;
    }
    tx.commit().await.unwrap();
    world.finish_load(load).await;

    let mut relay = world.relay();
    relay.refresh_batch = 2;
    relay.batch = 1;
    // Cut: a pass that plans the settled load, and does not commit.
    {
        let mut conn = world.pool.acquire().await.unwrap();
        let mut tx = conn.begin_with(SNAPSHOT).await.unwrap();
        relay.record(&mut tx).await.expect("recorded");
        drop(tx);
    }
    let mut sent: BTreeMap<String, usize> = BTreeMap::new();
    let mut passes = 0;
    let mut cut_again = false;
    loop {
        passes += 1;
        assert!(passes < 40, "still going");
        let half_done = world
            .count(
                "SELECT count(*) FROM sync.notes WHERE kind = 'refresh' \
                   AND done_at IS NULL AND row_key IS NOT NULL",
            )
            .await;
        if !cut_again && half_done > 0 {
            // Cut again, between two batches of a refresh.
            cut_again = true;
            let mut conn = world.pool.acquire().await.unwrap();
            let mut tx = conn.begin_with(SNAPSHOT).await.unwrap();
            relay.record(&mut tx).await.expect("recorded");
            drop(tx);
        }
        world.pass_relay(&relay, &wire).await;
        let mut messages = 0;
        while let Some(bytes) = wire.next(r3) {
            if let Some(Body::Down(down)) =
                ToReplica::decode(bytes.as_slice()).expect("a message").body
            {
                assert!(down.snapshot_id.is_empty(), "no snapshot");
                for table in &down.tables {
                    for row in &table.upserts {
                        let row: serde_json::Value = serde_json::from_slice(row).unwrap();
                        *sent
                            .entry(row["name"].as_str().unwrap().to_owned())
                            .or_default() += 1;
                    }
                }
            }
            models.get_mut(&r3).unwrap().receive(&bytes, &Rules::ANY);
            wire.acknowledge(r3);
            messages += 1;
        }
        if messages > 0 {
            world.acknowledge(r3, world.last_sent(r3).await).await;
        }
        let pending = world
            .count("SELECT count(*) FROM sync.notes WHERE done_at IS NULL")
            .await;
        if pending == 0 && messages == 0 {
            break;
        }
    }
    assert!(cut_again, "cut between two batches of a refresh");
    let expected: BTreeMap<String, usize> = [
        "held 0, renamed",
        "held 2, renamed",
        "held 4, renamed",
        "loaded 0",
        "loaded 1",
        "loaded 2",
    ]
    .into_iter()
    .map(|n| (n.to_owned(), 1))
    .collect();
    assert_eq!(sent, expected, "each once, and nothing else");
    let [duties, regions, _] = world.owed(r3).await;
    assert_eq!(json_rows(&models[&r3], "duties"), duties);
    assert_eq!(json_rows(&models[&r3], "regions"), regions);
}

/// A group's members a load inserts in its partition, and a group it gives
/// a replica of another partition there, are not noted; once the load is
/// settled, that replica is sent the rows of its groups it lacks, and only
/// those.
#[sqlx::test(migrations = false)]
async fn a_loads_groups_reach_a_replica_of_another_partition(pool: crate::DbPool) {
    let world = seeded(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r3, Model::default())]);
    let given = Uuid::now_v7();
    let later = Uuid::now_v7();
    let old = Uuid::now_v7();
    world
        .exec_all(&format!(
            "INSERT INTO fixture.lists VALUES ('{given}', '{q}'), ('{later}', '{p}'); \
             INSERT INTO fixture.crews VALUES ('{old}', '{p}', 'old'); \
             INSERT INTO fixture.crew_members VALUES ('{given}', '{old}', '{p}'); \
             INSERT INTO fixture.replica_lists VALUES ('{given}', '{r3}', '{q}');"
        ))
        .await;
    settle_rounds(&world, &wire, &mut models).await;
    assert_eq!(json_rows(&models[&r3], "crews").len(), 1);

    let load = world.begin_load(p, &[]).await;
    let before = world.notes().await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    let crews: Vec<Uuid> = (0..3).map(|_| Uuid::now_v7()).collect();
    for (n, crew) in crews.iter().enumerate() {
        sqlx::query("INSERT INTO fixture.crews VALUES ($1, $2, $3)")
            .bind(crew)
            .bind(p)
            .bind(format!("crew {n}"))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    for (list, crew) in [(given, crews[0]), (given, crews[1]), (later, crews[2])] {
        sqlx::query("INSERT INTO fixture.crew_members VALUES ($1, $2, $3)")
            .bind(list)
            .bind(crew)
            .bind(p)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO fixture.replica_lists VALUES ($1, $2, $3)")
        .bind(later)
        .bind(r3)
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(world.notes().await, before, "nothing noted");
    world.finish_load(load).await;
    let settled = settle_rounds(&world, &wire, &mut models).await;
    assert!(!settled[&r3].snapshot);
    assert_eq!(
        counted(&settled[&r3].upserts),
        BTreeMap::from([("crews", 3)]),
        "the three crews of its groups, and not the one it holds"
    );
    let owed = world
        .json_of(
            "SELECT DISTINCT to_jsonb(c) FROM fixture.crews c \
               JOIN fixture.crew_members m ON m.crew_id = c.id \
               JOIN fixture.replica_lists l ON l.list_id = m.list_id WHERE l.replica_id = $1",
            r3,
        )
        .await;
    assert_eq!(json_rows(&models[&r3], "crews"), owed);
}

/// Of a partition no replica is sent to in, the changes of rows no replica
/// holds of a table held only as what points at it, or routed — a view
/// pairs a row with replicas of its own partition — are done unplanned;
/// those of a row assigned, or that follows one, are planned: a replica of
/// another partition may be owed them, and is sent them.
#[sqlx::test(migrations = false)]
async fn what_may_go_to_another_partition_is_planned_where_nobody_runs(pool: crate::DbPool) {
    let world = seeded(pool).await;
    let z = Uuid::now_v7();
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r3, Model::default())]);
    settle_rounds(&world, &wire, &mut models).await;
    let mut conn = world.pool.acquire().await.unwrap();
    let region = world.region(&mut conn, z, "nobody's").await;
    world
        .exec_all(&format!(
            "INSERT INTO fixture.memos VALUES (gen_random_uuid(), '{z}', 'nobody''s')"
        ))
        .await;
    let outcome = world.pass(&wire).await;
    assert_eq!((outcome.done, outcome.unplanned), (0, 2));
    let duty = world.duty(&mut conn, z, r3, region, "for r3").await;
    world.step(&mut conn, z, duty, "its step").await;
    let outcome = world.pass(&wire).await;
    assert_eq!((outcome.done, outcome.unplanned), (2, 0));
    settle_rounds(&world, &wire, &mut models).await;
    let [duties, regions, steps] = world.owed(r3).await;
    assert_eq!(json_rows(&models[&r3], "duties"), duties);
    assert_eq!(json_rows(&models[&r3], "regions"), regions);
    assert_eq!(json_rows(&models[&r3], "steps"), steps);
    assert_eq!(steps.len(), 1);
}

/// A load has no time limit: a replica is held by it however long ago it
/// began — longer than `prune_after` — and whatever a prune went past since
/// — a change of another partition — as the notes of its partition after
/// its mark are kept for as long as it is open.
#[sqlx::test(migrations = false)]
async fn a_load_open_longer_than_the_prune_keeps_is_held_by_all_the_same(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    sqlx::query("UPDATE sync.settings SET prune_after = interval '1 hour'")
        .execute(&world.pool)
        .await
        .unwrap();
    let load = world.begin_load(p, &[]).await;
    sqlx::query("UPDATE sync.marks SET taken_at = now() - interval '2 hours'")
        .execute(&world.pool)
        .await
        .unwrap();
    world
        .write_items(None, Uuid::now_v7(), &["elsewhere"])
        .await;
    world.round(&Wire::new(0), &mut BTreeMap::new()).await;
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0, "the prune went past the mark");
    let r1 = world.replica_in(p, false).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.held_by(&world.engine, &mut tx, r1)
        .await
        .expect("held by the load");
    tx.commit().await.unwrap();
    assert_eq!(world.lifecycle(r1).await, Lifecycle::Pending);
}

/// A change done unplanned, after the only replica of its partition was
/// suspended, is retained for it whatever the clock did since: it is
/// stamped with the pass that did it, which drew past the suspension's mark.
#[sqlx::test(migrations = false)]
async fn a_change_done_unplanned_is_retained_for_a_replica_suspended_before(pool: crate::DbPool) {
    let world = world(pool).await;
    let z = Uuid::now_v7();
    let wire = Wire::new(0);
    let s = world.replica_in(z, true).await;
    let mut models = BTreeMap::from([(s, Model::default())]);
    world.round(&wire, &mut models).await;
    world.write_items(None, z, &["before"]).await;
    world.suspend(Scope::Replicas(&[s])).await;
    // As if the clock was set back an hour once the mark was taken.
    sqlx::query(
        "UPDATE sync.marks m SET taken_at = taken_at + interval '1 hour' \
           FROM sync.replicas r WHERE r.mark = m.id AND r.replica_id = $1",
    )
    .bind(s)
    .execute(&world.pool)
    .await
    .unwrap();
    let outcome = world.pass(&wire).await;
    assert_eq!((outcome.done, outcome.unplanned), (0, 1));
    world.prune_all().await;
    assert_eq!(world.retained(s).await.expect("suspended").notes, 1);
}

/// Pages of one load in transactions of their own, side by side, writing
/// the same tables in any order, wait for none of the others: what each
/// records of the tables it wrote takes no lock another holds.
#[sqlx::test(migrations = false)]
async fn pages_of_a_load_side_by_side_wait_for_none_of_the_others(pool: crate::DbPool) {
    let world = seeded(pool).await;
    let p = world.partition;
    let load = world.begin_load(p, &[]).await;
    let mut first = world.pool.begin().await.unwrap();
    load.enlist(&mut first).await.unwrap();
    world.region(&mut first, p, "first page").await;
    let mut second = world.pool.begin().await.unwrap();
    load.enlist(&mut second).await.unwrap();
    let written = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        world.region(&mut second, p, "second page").await;
    })
    .await;
    assert!(written.is_ok(), "the second page waited for the first");
    second.commit().await.unwrap();
    first.commit().await.unwrap();
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT relation FROM sync.bulk_tables WHERE load_id = $1")
            .bind(load.id())
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(tables, ["regions"]);
}

/// A transaction enlisted in one load, then in another, records the tables
/// it wrote for each.
#[sqlx::test(migrations = false)]
async fn a_transaction_enlisted_in_two_loads_records_the_tables_of_each(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let one = world.begin_load(p, &[]).await;
    let two = world.begin_load(q, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    for (load, partition) in [(one, p), (two, q)] {
        load.enlist(&mut tx).await.unwrap();
        sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, 'x')")
            .bind(Uuid::now_v7())
            .bind(partition)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let recorded: Vec<(i64, String)> =
        sqlx::query_as("SELECT DISTINCT load_id, relation FROM sync.bulk_tables ORDER BY load_id")
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(
        recorded,
        [
            (one.id(), "items".to_owned()),
            (two.id(), "items".to_owned())
        ]
    );
}

/// Only a table with the partition column is written by a load unnoted: one
/// without keeps the trigger it had, `note_row`, in a partitioned audience
/// too.
#[sqlx::test(migrations = false)]
async fn a_table_without_the_partition_column_keeps_its_trigger(pool: crate::DbPool) {
    let world = labelled(pool).await;
    let functions: Vec<(String, String)> = sqlx::query_as(
        "SELECT c.relname::text, p.proname::text FROM pg_trigger t \
           JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_proc p ON p.oid = t.tgfoid \
          WHERE t.tgname = 'sync_note_row' AND c.relname IN ('items', 'labels') \
          ORDER BY 1",
    )
    .fetch_all(&world.pool)
    .await
    .unwrap();
    assert_eq!(
        functions,
        [
            ("items".to_owned(), "note_partitioned_row".to_owned()),
            ("labels".to_owned(), "note_row".to_owned()),
        ]
    );
}

/// A prune while the transaction that begins a load has not committed — it
/// cannot see the load yet — prunes nothing: a change in flight at the
/// load's mark, committed and done meanwhile, is kept for a replica the
/// load is held by later.
#[sqlx::test(migrations = false)]
async fn a_prune_while_a_load_begins_keeps_what_was_in_flight_at_its_mark(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    let wire = Wire::new(0);
    world.round(&wire, &mut BTreeMap::new()).await;
    let mut in_flight = world.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, 'in flight')")
        .bind(Uuid::now_v7())
        .bind(p)
        .execute(&mut *in_flight)
        .await
        .unwrap();
    let mut beginning = world.pool.begin().await.unwrap();
    let load = bulk::begin(&mut beginning, p, "a seed").await.unwrap();
    in_flight.commit().await.unwrap();
    world.round(&wire, &mut BTreeMap::new()).await;
    world.age_done().await;
    let pruned = tokio::time::timeout(std::time::Duration::from_secs(5), world.prune_hour())
        .await
        .expect("the prune waits for no load");
    assert_eq!(pruned, 0, "nothing pruned while a load begins");
    beginning.commit().await.unwrap();
    world.prune_hour().await;
    let r1 = world.replica_in(p, false).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.held_by(&world.engine, &mut tx, r1).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(world.retained(r1).await.expect("held").notes, 1);
}

/// The seed's world, its regions, duties and steps known by their keys
/// when a replica is provisioned by adoption.
async fn seeded_adopting(pool: crate::DbPool) -> World {
    let (replicas, partition) = founded(&pool, SEEDED).await;
    let codecs = vec![
        Codec::new::<Item, ItemRow>(to_wire, from_wire, None),
        Codec::json::<Region>(None).identity(|_: &Region| crate::wire::Identity::Key),
        Codec::json::<Duty>(None).identity(|_: &Duty| crate::wire::Identity::Key),
        Codec::json::<Step>(None).identity(|_: &Step| crate::wire::Identity::Key),
        Codec::json::<Memo>(None),
        Codec::json::<Crew>(None).identity(|_: &Crew| crate::wire::Identity::Key),
    ];
    provisioned(pool, codecs, replicas, partition).await
}

/// A replica of another partition held at a mark before a load it is not
/// held by lacks what the load wrote that reaches it — a duty assigned to
/// it, pointing at a region it never had, written unnoted — and what the
/// load rewrote of what it has: made live, it is adopted, and those go
/// whole, so it ends holding what the server says, with no row kept that
/// it lacks.
#[sqlx::test(migrations = false)]
async fn a_replica_held_elsewhere_before_a_load_is_sent_what_the_load_wrote_whole(
    pool: crate::DbPool,
) {
    let world = seeded_adopting(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, false).await;
    let wire = Wire::new(0);
    let mut conn = world.pool.acquire().await.unwrap();
    let g0 = world.region(&mut conn, p, "g0").await;
    let g1 = world.region(&mut conn, p, "g1").await;
    let d0 = world.duty(&mut conn, p, r3, g0, "d0").await;
    let mut models = BTreeMap::new();
    settle_rounds(&world, &wire, &mut models).await;
    let mark = world.mark().await;
    world
        .engine
        .hold(&mut conn, r3, Some(q), mark)
        .await
        .expect("held");
    // What it has as of the mark, from elsewhere.
    let owed = world.owed(r3).await;
    let mut model = Model::default();
    for (table, id) in [("duties", d0), ("regions", g0)] {
        let json: serde_json::Value = sqlx::query_scalar(&format!(
            "SELECT to_jsonb(t) FROM fixture.{table} t WHERE t.id = $1"
        ))
        .bind(id)
        .fetch_one(&world.pool)
        .await
        .unwrap();
        model.rows.insert(
            (table.to_owned(), id.to_string()),
            serde_json::to_vec(&json).unwrap(),
        );
    }
    assert_eq!(json_rows(&model, "duties"), owed[0]);

    let load = world.begin_load(p, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    world.duty(&mut tx, p, r3, g1, "d1").await;
    sqlx::query("UPDATE fixture.duties SET name = 'd0, loaded' WHERE id = $1")
        .bind(d0)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    world.finish_load(load).await;
    settle_rounds(&world, &wire, &mut models).await;

    world.live(r3, true).await;
    models.insert(r3, model);
    let adopted = settle_rounds(&world, &wire, &mut models).await;
    assert!(adopted[&r3].snapshot);
    assert_eq!(
        counted(&adopted[&r3].kept),
        BTreeMap::new(),
        "every duty of P whole, and every region — a duty the load wrote \
         brings regions in reach unnoted: {adopted:?}"
    );
    assert!(
        models[&r3].rejections.is_empty(),
        "{:?}",
        models[&r3].rejections
    );
    let [duties, regions, _] = world.owed(r3).await;
    assert_eq!(json_rows(&models[&r3], "duties"), duties);
    assert_eq!(json_rows(&models[&r3], "regions"), regions);
}

/// A replica of another partition suspended before a load it is not held
/// by, holding a row of the load's partition the engine has no fingerprint
/// of — as one sent before fingerprints were taken — is sent that row whole
/// when it resumes, once the load rewrote it unnoted: the fingerprint
/// cannot tell, and nothing else would.
#[sqlx::test(migrations = false)]
async fn a_replica_suspended_elsewhere_before_a_load_is_sent_what_the_load_rewrote(
    pool: crate::DbPool,
) {
    let world = seeded_adopting(pool).await;
    let [r2, _] = world.replicas;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, true).await;
    let wire = Wire::new(0);
    let mut models = BTreeMap::from([(r2, world.follower(r2)), (r3, Model::default())]);
    let mut conn = world.pool.acquire().await.unwrap();
    let g0 = world.region(&mut conn, p, "g0").await;
    let d0 = world.duty(&mut conn, p, r3, g0, "d0").await;
    world.duty(&mut conn, p, r3, g0, "d1").await;
    settle_rounds(&world, &wire, &mut models).await;
    world.suspend(Scope::Replicas(&[r3])).await;
    sqlx::query("UPDATE sync.held SET sent_hash = NULL WHERE replica_id = $1")
        .bind(r3)
        .execute(&world.pool)
        .await
        .unwrap();

    let load = world.begin_load(p, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    for (sql, id) in [
        (
            "UPDATE fixture.duties SET name = 'd0, loaded' WHERE id = $1",
            d0,
        ),
        (
            "UPDATE fixture.regions SET name = 'g0, loaded' WHERE id = $1",
            g0,
        ),
    ] {
        sqlx::query(sql).bind(id).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    world.finish_load(load).await;
    settle_rounds(&world, &wire, &mut models).await;

    world.resume(Scope::Replicas(&[r3])).await;
    let resumed = settle_rounds(&world, &wire, &mut models).await;
    assert!(resumed[&r3].snapshot);
    assert!(
        models[&r3].rejections.is_empty(),
        "{:?}",
        models[&r3].rejections
    );
    let [duties, regions, _] = world.owed(r3).await;
    assert_eq!(json_rows(&models[&r3], "duties"), duties, "d0 as loaded");
    assert_eq!(json_rows(&models[&r3], "regions"), regions, "g0 as loaded");
}

/// A replica of another partition held at a mark before a load that puts
/// a row it never had — of another partition, written by nobody — in a
/// group given to it: the load notes no member, so its grouped table goes
/// whole to it once it is live, and no row is kept that it lacks.
#[sqlx::test(migrations = false)]
async fn a_load_that_groups_a_row_for_a_replica_held_elsewhere_sends_the_table_whole(
    pool: crate::DbPool,
) {
    let world = seeded_adopting(pool).await;
    let p = world.partition;
    let q = Uuid::now_v7();
    let r3 = world.replica_in(q, false).await;
    let wire = Wire::new(0);
    let (given, crew) = (Uuid::now_v7(), Uuid::now_v7());
    world
        .exec_all(&format!(
            "INSERT INTO fixture.lists VALUES ('{given}', '{q}'); \
             INSERT INTO fixture.crews VALUES ('{crew}', '{q}', 'of Q'); \
             INSERT INTO fixture.replica_lists VALUES ('{given}', '{r3}', '{q}');"
        ))
        .await;
    let mut models = BTreeMap::new();
    settle_rounds(&world, &wire, &mut models).await;
    let mut conn = world.pool.acquire().await.unwrap();
    let mark = world.mark().await;
    world
        .engine
        .hold(&mut conn, r3, Some(q), mark)
        .await
        .expect("held");

    let load = world.begin_load(p, &[]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    sqlx::query("INSERT INTO fixture.crew_members VALUES ($1, $2, $3)")
        .bind(given)
        .bind(crew)
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    world.finish_load(load).await;
    settle_rounds(&world, &wire, &mut models).await;

    world.live(r3, true).await;
    models.insert(r3, Model::default());
    let adopted = settle_rounds(&world, &wire, &mut models).await;
    assert_eq!(
        (
            counted(&adopted[&r3].upserts).get("crews").copied(),
            counted(&adopted[&r3].kept).get("crews").copied()
        ),
        (Some(1), None),
        "{adopted:?}"
    );
    assert!(
        models[&r3].rejections.is_empty(),
        "{:?}",
        models[&r3].rejections
    );
}

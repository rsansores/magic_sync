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
    async fn write_items(&self, load: Option<Load>, partition: Uuid, names: &[&str]) -> Vec<Uuid> {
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

    async fn begin_load(&self, partition: Uuid, held_by: &[Uuid]) -> Load {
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

    async fn finish_load(&self, load: Load) {
        let mut tx = self.pool.begin().await.unwrap();
        bulk::finish(&mut tx, load).await.expect("finished");
        tx.commit().await.unwrap();
    }

    /// Notes of any kind, done or not.
    async fn notes(&self) -> i64 {
        self.count("SELECT count(*) FROM sync.notes").await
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
/// — from scratch for now, by adoption once the protocol carries it.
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
            .bind(before)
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

/// What a load writes that may reach a replica of another partition is not
/// left out: a row a replica of another partition is assigned is noted, and
/// one of the load's partition that a replica of another holds — a row of
/// its own points at it — reaches it once the load is settled, as that
/// replica is provisioned again.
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
        1,
        "the row assigned to r3, noted"
    );
    world.finish_load(load).await;
    let rounds = world.round(&wire, &mut models).await;
    assert!(
        rounds[&r3].snapshot,
        "r3 holds a row of the load's partition"
    );
    assert_eq!(items_of(&models[&r3]), names_of(&["renamed by the load"]));
}

/// A group's members, and what a routing view reads, are noted whatever
/// the load: a group may be given to a replica of another partition.
#[sqlx::test(migrations = false)]
async fn a_loads_group_and_routing_changes_are_noted(pool: crate::DbPool) {
    let world = world(pool).await;
    let p = world.partition;
    sqlx::raw_sql(
        "CREATE TABLE fixture.members (id UUID PRIMARY KEY, partition_id UUID NOT NULL); \
         CREATE TRIGGER sync_note_group AFTER INSERT OR UPDATE OR DELETE ON fixture.members \
           FOR EACH ROW EXECUTE FUNCTION sync.note_group('members', 'id', 'members', 'partition_id'); \
         CREATE TRIGGER sync_reroute_insert AFTER INSERT ON fixture.members \
           REFERENCING NEW TABLE AS sync_new \
           FOR EACH STATEMENT EXECUTE FUNCTION sync.note_reroute('\"fixture\".\"members\"', 'partition_id');",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    let load = world.begin_load(p, &[]).await;
    let before = world.notes().await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    sqlx::query("INSERT INTO fixture.members VALUES (gen_random_uuid(), $1)")
        .bind(p)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let kinds: Vec<String> =
        sqlx::query_scalar("SELECT kind FROM sync.notes WHERE id > $1 ORDER BY kind")
            .bind(before)
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(kinds, ["members", "rerouted"]);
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
    let before = world.notes().await;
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
        .bind(before)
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
/// tables are bound to their partition: a deploy while it was open may
/// have changed that.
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
    let rounds = world.round(&wire, &mut models).await;
    assert!(rounds[&r3].snapshot);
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
/// replica, provisioned from its mark, would need to know.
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
    assert_eq!(world.count("SELECT count(*) FROM sync.bulk_loads").await, 0);
}

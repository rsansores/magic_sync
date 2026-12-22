//! The life of a replica: held at a mark, suspended, resumed, forgotten —
//! what each is sent, what each uploads, and the notes kept for it.

use super::*;
use crate::lifecycle::{Lifecycle, Mark, Retained};
use crate::plan::note_resync;
use std::time::Duration;

impl World {
    /// `replica`'s lifecycle, as the engine's tables say.
    async fn lifecycle(&self, replica: Uuid) -> Lifecycle {
        let word: String = sqlx::query_scalar(&format!(
            "SELECT {} FROM sync.replicas r WHERE r.replica_id = $1",
            crate::lifecycle::lifecycle_sql("r")
        ))
        .bind(replica)
        .fetch_one(&self.pool)
        .await
        .expect("a replica the engine knows");
        Lifecycle::of(&word).expect("a lifecycle")
    }

    /// A replica of the world's partition, not live.
    async fn newcomer(&self) -> Uuid {
        let replica = Uuid::now_v7();
        sqlx::query("INSERT INTO fixture.t_replicas VALUES ($1, $2, false)")
            .bind(replica)
            .bind(self.partition)
            .execute(&self.pool)
            .await
            .expect("a replica");
        replica
    }

    /// The host counts `replica` live, or not.
    async fn live(&self, replica: Uuid, live: bool) {
        sqlx::query("UPDATE fixture.t_replicas SET live = $2 WHERE id = $1")
            .bind(replica)
            .bind(live)
            .execute(&self.pool)
            .await
            .expect("live");
    }

    async fn mark(&self) -> Mark {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine.mark(&mut conn).await.expect("a mark")
    }

    async fn hold(&self, replica: Uuid, mark: Mark) {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine
            .hold(&mut conn, replica, Some(self.partition), mark)
            .await
            .expect("held");
    }

    async fn suspend(&self, scope: Scope<'_>) -> Vec<Uuid> {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine
            .suspend(&mut conn, scope)
            .await
            .expect("suspended")
    }

    async fn resume(&self, scope: Scope<'_>) -> Vec<Uuid> {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine.resume(&mut conn, scope).await.expect("resumed")
    }

    async fn forget(&self, scope: Scope<'_>) -> Vec<Uuid> {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine
            .forget(&mut conn, scope)
            .await
            .expect("forgotten")
    }

    /// Every note done, pruned as soon as it may be.
    async fn prune_all(&self) {
        let mut conn = self.pool.acquire().await.unwrap();
        crate::plan::prune(&mut conn, Duration::ZERO, 1_000)
            .await
            .expect("pruned");
    }

    /// Every note done, done two hours ago.
    async fn age_done(&self) {
        sqlx::query(
            "UPDATE sync.notes SET done_at = now() - interval '2 hours' WHERE done_at IS NOT NULL",
        )
        .execute(&self.pool)
        .await
        .expect("aged");
    }

    /// Prunes the notes done more than an hour ago, and answers how many.
    async fn prune_hour(&self) -> u64 {
        let mut conn = self.pool.acquire().await.unwrap();
        crate::plan::prune(&mut conn, Duration::from_secs(3600), 1_000)
            .await
            .expect("pruned")
    }

    /// Holds `replica` at `mark`, answering the refusal.
    async fn try_hold(&self, replica: Uuid, mark: Mark) -> Result<(), Error> {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine
            .hold(&mut conn, replica, Some(self.partition), mark)
            .await
    }

    /// Notes of rows of `items`, done or not.
    async fn item_notes(&self) -> i64 {
        self.count("SELECT count(*) FROM sync.notes WHERE kind = 'row' AND relation = 'items'")
            .await
    }

    /// What the engine keeps for `replica`, held or suspended.
    async fn retained(&self, replica: Uuid) -> Option<Retained> {
        let mut conn = self.pool.acquire().await.unwrap();
        self.engine
            .retention(&mut conn, Scope::All)
            .await
            .expect("the retention")
            .replicas
            .into_iter()
            .find(|r| r.replica == replica)
    }

    /// Passes, and every replica says it applied what it was sent.
    async fn settle_all(&self, wire: &Fake) {
        self.pass(wire).await;
        let replicas: Vec<Uuid> = sqlx::query_scalar(
            "SELECT replica_id FROM sync.chains WHERE last_sequence IS NOT NULL",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap();
        for replica in replicas {
            self.acknowledge(replica, self.last_sent(replica).await)
                .await;
        }
    }
}

/// A replica becomes live: it is provisioned, and runs once it confirms the
/// snapshot — provisioning again when something provisions it again.
#[sqlx::test(migrations = false)]
async fn a_replica_made_live_provisions_then_runs(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Running);
    let wire = Fake::default();
    world.item("one").await;
    let c = world.newcomer().await;
    world.live(c, true).await;
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Provisioning);
    assert!(wire.delivered()[&c].contains("one"), "its snapshot");
    world.acknowledge(c, world.last_sent(c).await).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Running);

    // Provisioned again on demand: until it confirms, it provisions.
    let mut conn = world.pool.acquire().await.unwrap();
    note_resync(&mut conn, c, Some(world.partition))
        .await
        .unwrap();
    assert_eq!(world.lifecycle(c).await, Lifecycle::Provisioning);
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Provisioning);
    world.acknowledge(c, world.last_sent(c).await).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Running);
}

/// A suspended replica is sent nothing — what changes waits, kept for it
/// past any prune — and what it holds stays recorded; resumed, it is
/// provisioned again with every change, and the notes kept for it go.
#[sqlx::test(migrations = false)]
async fn a_suspended_replica_is_sent_nothing_and_resumes_with_every_change(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    let one = world.item("one").await;
    world.settle_all(&wire).await;
    wire.delivered();
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0, "nothing kept for anyone");

    assert_eq!(world.suspend(Scope::Replicas(&[a])).await, [a]);
    assert_eq!(world.lifecycle(a).await, Lifecycle::Suspended);
    assert_eq!(world.held(a).await, 1, "what it holds stays recorded");
    world.item("two").await;
    world
        .exec(
            "UPDATE fixture.items SET name = $3 WHERE id = $1 AND partition_id = $2",
            one,
            "one, renamed",
        )
        .await;
    world.settle_all(&wire).await;
    let delivered = wire.delivered();
    assert!(
        !delivered.contains_key(&a),
        "a is sent nothing: {delivered:?}"
    );
    assert_eq!(
        delivered[&b],
        BTreeSet::from(["two".to_owned(), "one, renamed".to_owned()])
    );
    assert_eq!(world.held(a).await, 1);

    world.prune_all().await;
    assert_eq!(world.item_notes().await, 2, "both changes kept for a");
    let kept = world.retained(a).await.expect("a retains");
    assert_eq!(kept.lifecycle, Lifecycle::Suspended);
    assert_eq!((kept.notes, kept.notes_last_day), (2, 2));
    assert!(
        kept.bytes > 0 && kept.bytes == kept.bytes_last_day,
        "{kept:?}"
    );
    assert!(kept.mark.is_some() && kept.marked_at.is_some());

    assert_eq!(world.resume(Scope::Replicas(&[a])).await, [a]);
    assert_eq!(world.lifecycle(a).await, Lifecycle::Provisioning);
    assert_eq!(world.retained(a).await, None, "it retains nothing");
    world.pass(&wire).await;
    assert_eq!(
        wire.delivered()[&a],
        BTreeSet::from(["two".to_owned(), "one, renamed".to_owned()]),
        "a snapshot of every change"
    );
    world.acknowledge(a, world.last_sent(a).await).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Running);
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0, "nothing kept once it runs");
}

/// What a suspended replica uploads is filed as ever: only the way down
/// stops.
#[sqlx::test(migrations = false)]
async fn a_suspended_replica_keeps_filing_what_it_uploads(pool: crate::DbPool) {
    let world = world_of(pool, true).await;
    let [a, _] = world.replicas;
    let id = world.tally("count").await;
    world.settle_all(&Fake::default()).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.file(a, &edit(world.partition, id, "count", 3)).await;
    assert_eq!(world.tallied(id).await, Some(("count".to_owned(), 3)));
    assert_eq!(world.count("SELECT count(*) FROM sync.inbox").await, 0);
    assert_eq!(world.lifecycle(a).await, Lifecycle::Suspended);
}

/// A replica held at a mark — not live yet — is sent nothing, and the
/// changes of its partition after the mark are kept for it, those before
/// pruned; made live, it is provisioned, and they go.
#[sqlx::test(migrations = false)]
async fn a_replica_held_at_a_mark_keeps_what_changed_after_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    let c = world.newcomer().await;
    world.item("before").await;
    world.settle_all(&wire).await;
    let mark = world.mark().await;
    world.item("after").await;
    world.hold(c, mark).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Pending);
    world.settle_all(&wire).await;
    assert!(!wire.delivered().contains_key(&c), "sent nothing");
    world.prune_all().await;
    assert_eq!(
        world.item_notes().await,
        1,
        "only the change after the mark"
    );
    let kept = world.retained(c).await.expect("c retains");
    assert_eq!(
        (kept.lifecycle, kept.mark, kept.notes, kept.partition),
        (
            Lifecycle::Pending,
            Some(mark.id()),
            1,
            Some(world.partition)
        )
    );

    world.live(c, true).await;
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Provisioning);
    assert_eq!(
        wire.delivered()[&c],
        BTreeSet::from(["before".to_owned(), "after".to_owned()])
    );
    world.acknowledge(c, world.last_sent(c).await).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Running);
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0);
}

/// A change written by a transaction still running when the mark is taken
/// changed after it — numbered before it, committed after — however the
/// clock or the numbers read; one committed before did not.
#[sqlx::test(migrations = false)]
async fn an_edit_in_flight_at_a_mark_changed_after_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    let c = world.newcomer().await;
    let one = world.item("one").await;
    let two = world.item("two").await;
    world.settle_all(&wire).await;
    let mut in_flight = world.pool.begin().await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'in flight' WHERE id = $1")
        .bind(one)
        .execute(&mut *in_flight)
        .await
        .unwrap();
    world
        .exec(
            "UPDATE fixture.items SET name = $3 WHERE id = $1 AND partition_id = $2",
            two,
            "committed before",
        )
        .await;
    let mark = world.mark().await;
    in_flight.commit().await.unwrap();
    world.hold(c, mark).await;
    world.settle_all(&wire).await;
    world.prune_all().await;
    let kept: Vec<(String, bool)> = sqlx::query_as(
        "SELECT n.row_key, n.id <= m.noted FROM sync.notes n, sync.marks m \
          WHERE m.id = $1 AND n.relation = 'items' ORDER BY n.id",
    )
    .bind(mark.id())
    .fetch_all(&world.pool)
    .await
    .unwrap();
    assert_eq!(
        kept,
        [(one.to_string(), true)],
        "the edit in flight, numbered before the mark, kept; the one committed before pruned"
    );
    assert_eq!(world.retained(c).await.expect("c retains").notes, 1);
}

/// What the transaction that takes a mark writes changed after the mark,
/// before it or after.
#[sqlx::test(migrations = false)]
async fn what_the_marking_transaction_writes_changed_after_its_mark(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    let c = world.newcomer().await;
    let one = world.item("one").await;
    world.settle_all(&wire).await;
    let mut tx = world.pool.begin().await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'mine' WHERE id = $1")
        .bind(one)
        .execute(&mut *tx)
        .await
        .unwrap();
    let mark = world.engine.mark(&mut tx).await.unwrap();
    world
        .engine
        .hold(&mut tx, c, Some(world.partition), mark)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    world.settle_all(&wire).await;
    world.prune_all().await;
    assert_eq!(world.retained(c).await.expect("c retains").notes, 1);
}

/// A database moved to a cluster whose transaction ids are behind the ones
/// a mark saw: the notes written since are numbered past the mark, and so
/// changed after it, whatever their transaction ids say. A replica held at
/// it before the move retains them; a hold at it after the move is refused,
/// as a prune here judges no note by that cluster's transactions.
#[sqlx::test(migrations = false)]
async fn a_note_numbered_past_a_mark_changed_after_it_whatever_its_transaction(
    pool: crate::DbPool,
) {
    let world = world(pool).await;
    let wire = Fake::default();
    let c = world.newcomer().await;
    world.item("before").await;
    world.settle_all(&wire).await;
    // As a mark taken on a cluster far ahead reads on this one: every
    // transaction here is one its snapshot sees committed.
    let mark: i64 = sqlx::query_scalar(
        "INSERT INTO sync.marks (snapshot, noted) \
         SELECT '1000000000000:1000000000000:', last_value FROM sync.notes_id_seq RETURNING id",
    )
    .fetch_one(&world.pool)
    .await
    .unwrap();
    world.hold(c, world.mark().await).await;
    sqlx::query("UPDATE sync.replicas SET mark = $2 WHERE replica_id = $1")
        .bind(c)
        .bind(mark)
        .execute(&world.pool)
        .await
        .unwrap();
    let held = world
        .try_hold(world.newcomer().await, Mark::from_id(mark))
        .await;
    assert!(matches!(held, Err(Error::Misuse(_))), "{held:?}");
    world.item("after").await;
    world.settle_all(&wire).await;
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 1, "the note after the mark kept");
    assert_eq!(world.retained(c).await.expect("c retains").notes, 1);
}

/// A replica forgotten — running, suspended or held — holds nothing on
/// record, is sent nothing and has nothing kept for it; one the host still
/// counts live comes back, from scratch, when resumed.
#[sqlx::test(migrations = false)]
async fn a_forgotten_replica_holds_nothing_and_retains_nothing(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    let c = world.newcomer().await;
    world.item("one").await;
    world.settle_all(&wire).await;
    world.hold(c, world.mark().await).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.item("two").await;
    world.settle_all(&wire).await;
    wire.delivered();
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 1, "kept for a and c");

    assert_eq!(
        world.forget(Scope::Partition(world.partition)).await,
        {
            let mut all = vec![a, b, c];
            all.sort_unstable();
            all
        },
        "every replica of the partition, whatever it was"
    );
    for replica in [a, b, c] {
        assert_eq!(world.lifecycle(replica).await, Lifecycle::Forgotten);
        assert_eq!(world.held(replica).await, 0);
        assert_eq!(world.outbox(replica).await, 0);
    }
    assert!(world.forget(Scope::All).await.is_empty(), "forgotten once");
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0, "nothing kept");
    world.item("three").await;
    world.settle_all(&wire).await;
    assert!(wire.delivered().is_empty(), "nothing sent");
    for replica in [a, b] {
        assert_eq!(
            world.lifecycle(replica).await,
            Lifecycle::Forgotten,
            "the host's live replicas stay forgotten"
        );
    }

    // The host still counts a and b live: resumed, they are provisioned.
    // c it does not: it is not resumed, and comes back when made live.
    assert_eq!(world.resume(Scope::All).await, {
        let mut both = vec![a, b];
        both.sort_unstable();
        both
    });
    world.pass(&wire).await;
    let delivered = wire.delivered();
    for replica in [a, b] {
        assert_eq!(world.lifecycle(replica).await, Lifecycle::Provisioning);
        assert_eq!(delivered[&replica].len(), 3, "{delivered:?}");
    }
    assert_eq!(world.lifecycle(c).await, Lifecycle::Forgotten);
    world.live(c, true).await;
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Provisioning);
    assert_eq!(wire.delivered()[&c].len(), 3);
}

/// A replica the host lets go of is forgotten, suspended or not; made live
/// again, it is provisioned. A forgotten one may be held.
#[sqlx::test(migrations = false)]
async fn a_replica_the_host_lets_go_of_is_forgotten(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    world.item("one").await;
    world.settle_all(&wire).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.item("two").await;
    world.live(a, false).await;
    world.live(b, false).await;
    world.settle_all(&wire).await;
    for replica in [a, b] {
        assert_eq!(world.lifecycle(replica).await, Lifecycle::Forgotten);
        assert_eq!(world.held(replica).await, 0);
    }
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0, "nothing kept for a");

    world.hold(a, world.mark().await).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Pending);
    world.live(b, true).await;
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(b).await, Lifecycle::Provisioning);
    assert_eq!(wire.delivered()[&b].len(), 2);
}

/// Nothing becomes forgotten, or lets go of what it retains, by itself:
/// however long a replica waits held or suspended, and however often the
/// notes are pruned.
#[sqlx::test(migrations = false)]
async fn no_replica_is_forgotten_by_itself(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    let c = world.newcomer().await;
    world.settle_all(&wire).await;
    world.hold(c, world.mark().await).await;
    let mut both = vec![a, b];
    both.sort_unstable();
    assert_eq!(world.suspend(Scope::Audience("test")).await, both);
    world.item("one").await;
    sqlx::raw_sql(
        "UPDATE sync.replicas SET lifecycle_at = now() - interval '10 years'; \
         UPDATE sync.marks SET taken_at = now() - interval '10 years'; \
         UPDATE sync.notes SET noted_at = now() - interval '10 years'",
    )
    .execute(&world.pool)
    .await
    .unwrap();
    for _ in 0..3 {
        world.settle_all(&wire).await;
        world.prune_all().await;
    }
    for (replica, lifecycle) in [
        (a, Lifecycle::Suspended),
        (b, Lifecycle::Suspended),
        (c, Lifecycle::Pending),
    ] {
        assert_eq!(world.lifecycle(replica).await, lifecycle);
        let kept = world.retained(replica).await.expect("retains");
        assert_eq!((kept.notes, kept.notes_last_day), (1, 0));
    }
    assert_eq!(world.held(a).await, 0, "it held nothing yet");
    assert!(wire.delivered().is_empty());
}

/// A replica suspended before it confirmed a snapshot keeps no notes: it
/// would be provisioned from scratch anyway.
#[sqlx::test(migrations = false)]
async fn a_replica_suspended_while_provisioning_retains_nothing(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    let mut conn = world.pool.acquire().await.unwrap();
    note_resync(&mut conn, a, Some(world.partition))
        .await
        .unwrap();
    assert_eq!(world.suspend(Scope::Replicas(&[a])).await, [a]);
    world.item("one").await;
    world.settle_all(&wire).await;
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 0);
    let kept = world.retained(a).await.expect("listed, suspended");
    assert_eq!((kept.mark, kept.notes), (None, 0));
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    assert_eq!(wire.delivered()[&a].len(), 1);
}

/// A replica is held only when it is one, in a partition as its audience's
/// replicas are, at a mark taken, and not live.
#[sqlx::test(migrations = false)]
async fn a_hold_is_refused_for_what_cannot_be_held(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let c = world.newcomer().await;
    let mark = world.mark().await;
    let mut conn = world.pool.acquire().await.unwrap();
    let refused = |held: Result<(), Error>| match held {
        Err(Error::Misuse(why)) => why,
        other => panic!("refused, not {other:?}"),
    };
    let why = refused(
        world
            .engine
            .hold(&mut conn, a, Some(world.partition), mark)
            .await,
    );
    assert!(why.contains("is live"), "{why}");
    let why = refused(world.engine.hold(&mut conn, c, None, mark).await);
    assert!(why.contains("partition"), "{why}");
    let why = refused(
        world
            .engine
            .hold(&mut conn, Uuid::now_v7(), Some(world.partition), mark)
            .await,
    );
    assert!(why.contains("no audience"), "{why}");
    let why = refused(
        world
            .engine
            .hold(
                &mut conn,
                c,
                Some(world.partition),
                Mark::from_id(mark.id() + 1),
            )
            .await,
    );
    assert!(why.contains("not taken"), "{why}");
    let why = format!(
        "{:?}",
        world
            .engine
            .suspend(&mut conn, Scope::Audience("none"))
            .await
    );
    assert!(why.contains("no audience"), "{why}");
}

/// The status shows each replica's lifecycle beside its state, and what
/// each held or suspended retains, with the host's alarm.
#[sqlx::test(migrations = false)]
async fn the_status_shows_each_replicas_lifecycle_and_what_it_retains(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    let c = world.newcomer().await;
    world.settle_all(&wire).await;
    world.hold(c, world.mark().await).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.item("one").await;
    world.settle_all(&wire).await;

    let overview = world.overview(Scope::All).await;
    let of = |replica: Uuid| {
        overview
            .replicas
            .first
            .iter()
            .find(|r| r.replica == replica)
            .cloned()
            .expect("listed")
    };
    assert_eq!(
        (of(a).lifecycle, of(a).marked_at.is_some()),
        (Lifecycle::Suspended, true)
    );
    assert_eq!(
        (of(b).lifecycle, of(b).marked_at),
        (Lifecycle::Running, None)
    );
    assert_eq!(overview.replicas.total, 2, "c is not live: not listed");

    let mut conn = world.pool.acquire().await.unwrap();
    crate::status::Judging {
        behind_after: chrono::TimeDelta::minutes(2),
        silent_after: 3,
        started_at: None,
        retention_alarm: Some(1),
        prune_after: None,
    }
    .keep(&mut conn)
    .await
    .unwrap();
    let retention = world
        .engine
        .retention(&mut conn, Scope::Partition(world.partition))
        .await
        .unwrap();
    assert_eq!(retention.alarm_bytes, Some(1));
    let mut listed: Vec<(Uuid, Lifecycle, i64, bool)> = retention
        .replicas
        .iter()
        .map(|r| (r.replica, r.lifecycle, r.notes, r.alarm))
        .collect();
    listed.sort_unstable();
    let mut expected = vec![
        (a, Lifecycle::Suspended, 1, true),
        (c, Lifecycle::Pending, 1, true),
    ];
    expected.sort_unstable();
    assert_eq!(listed, expected);
    let only = world
        .engine
        .retention(&mut conn, Scope::Replicas(&[c]))
        .await
        .unwrap();
    assert_eq!(only.replicas.len(), 1);

    let json = serde_json::to_string_pretty(
        &super::status::Stable::default().of(serde_json::to_value(&retention).unwrap()),
    )
    .unwrap();
    crate::status::tests::matches_contract(
        "fixtures/retention.ts",
        &format!(
            "// Generated by magic_sync's `the_status_shows_each_replicas_lifecycle_and_what_it_retains`: \
             UPDATE_CONTRACT=1 rewrites it.\n\
             import type {{ Retention }} from '../types.js'\n\n\
             export default {json} satisfies Retention\n"
        ),
    );
}

/// A replica the engine records before it sees it live — it uploaded, say —
/// is forgotten, not sent to, and may be held.
#[sqlx::test(migrations = false)]
async fn a_replica_recorded_before_it_is_live_may_be_held(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    world
        .file(
            c,
            &envelope::Up {
                protocol: envelope::PROTOCOL,
                keepalive_ms: 60_000,
                ..envelope::Up::default()
            },
        )
        .await;
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.replicas WHERE NOT live")
            .await,
        1
    );
    assert_eq!(world.lifecycle(c).await, Lifecycle::Forgotten);
    world.hold(c, world.mark().await).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Pending);
}

/// A replica forgotten while a pass is under way — its snapshot taken
/// before — is not written to by that pass after it was let go of: the
/// change waits for the pass, and lets go of what it wrote too.
#[sqlx::test(migrations = false)]
async fn a_replica_forgotten_during_a_pass_holds_nothing_after_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.item("one").await;
    world.settle_all(&wire).await;
    wire.delivered();
    world.item("two").await;
    let relay = world.relay();
    let mut tx = world.pool.begin().await.unwrap();
    relay.engine.observe(&mut tx).await.unwrap();
    tx.commit().await.unwrap();
    let mut conn = world.pool.acquire().await.unwrap();
    crate::lifecycle::passing(&mut conn).await.unwrap();
    let mut pass = conn.begin_with(SNAPSHOT).await.unwrap();
    sqlx::query("SELECT 1").execute(&mut *pass).await.unwrap();
    let forgetting = {
        let engine = world.engine.clone();
        let pool = world.pool.clone();
        tokio::spawn(async move {
            let mut conn = pool.acquire().await.unwrap();
            engine
                .forget(&mut conn, Scope::Replicas(&[a]))
                .await
                .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!forgetting.is_finished(), "the change waits for the pass");
    relay.record(&mut pass).await.unwrap();
    pass.commit().await.unwrap();
    crate::lifecycle::passed(&mut conn).await.unwrap();
    assert_eq!(forgetting.await.unwrap(), [a]);
    assert_eq!(world.held(a).await, 0);
    assert_eq!(world.outbox(a).await, 0);
    assert_eq!(
        world
            .count(&format!(
                "SELECT count(*) FROM sync.chains WHERE replica_id = '{a}'"
            ))
            .await,
        0
    );
    world.settle_all(&wire).await;
    assert!(!wire.delivered().contains_key(&a), "nothing sent it");
}

/// On a server that never drew a note, a mark's number is 0: the first note
/// is past it, whatever cluster it is written on.
#[sqlx::test(migrations = false)]
async fn a_mark_before_any_note_is_before_the_first(pool: crate::DbPool) {
    let mut conn = pool.acquire().await.unwrap();
    crate::plan::tests::install(&mut conn).await;
    let mark: i64 = sqlx::query_scalar(crate::lifecycle::MARK)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    // Moved to a cluster far behind the one that took it.
    sqlx::query("UPDATE sync.marks SET snapshot = '1000000000000:1000000000000:'")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO sync.notes (kind, relation, row_key) VALUES ('row', 'items', '1')")
        .execute(&mut *conn)
        .await
        .unwrap();
    let after: bool = sqlx::query_scalar(&format!(
        "SELECT {} FROM sync.notes n, sync.marks m WHERE m.id = $1",
        crate::lifecycle::after("n", "m")
    ))
    .bind(mark)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert!(after);
}

/// A retry of a row set aside for a replica is no change: a replica held or
/// suspended keeps none, however often the row is tried again.
#[sqlx::test(migrations = false)]
async fn retries_of_what_was_set_aside_are_not_kept(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    let c = world.newcomer().await;
    world.settle_all(&wire).await;
    world.hold(c, world.mark().await).await;
    world.suspend(Scope::Replicas(&[a])).await;
    sqlx::query(
        "INSERT INTO sync.quarantine (replica_id, relation, row_key, cause, reason) \
         VALUES ($1, 'items', $2, 'server', 'a bug')",
    )
    .bind(a)
    .bind(Uuid::now_v7().to_string())
    .execute(&world.pool)
    .await
    .unwrap();
    for _ in 0..3 {
        let mut conn = world.pool.acquire().await.unwrap();
        crate::relay::retry_quarantine(&mut conn).await.unwrap();
        world.settle_all(&wire).await;
    }
    world.prune_all().await;
    for replica in [a, c] {
        assert_eq!(world.retained(replica).await.expect("retains").notes, 0);
    }
}

/// Holding a replica — not live, so no pass plans for it — holds off no
/// pass, however long the transaction that holds it lasts.
#[sqlx::test(migrations = false)]
async fn a_hold_holds_off_no_pass(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    let c = world.newcomer().await;
    let mark = world.mark().await;
    let mut tx = world.pool.begin().await.unwrap();
    world
        .engine
        .hold(&mut tx, c, Some(world.partition), mark)
        .await
        .unwrap();
    world.item("one").await;
    tokio::time::timeout(Duration::from_secs(5), world.settle_all(&wire))
        .await
        .expect("the pass does not wait for the hold");
    tx.commit().await.unwrap();
    assert_eq!(world.lifecycle(c).await, Lifecycle::Pending);
}

/// A replica is held only in the partition the host's relation places it
/// in.
#[sqlx::test(migrations = false)]
async fn a_hold_in_another_partition_is_refused(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    let mark = world.mark().await;
    let mut conn = world.pool.acquire().await.unwrap();
    match world
        .engine
        .hold(&mut conn, c, Some(Uuid::now_v7()), mark)
        .await
    {
        Err(Error::Misuse(why)) => assert!(why.contains("does not place it"), "{why}"),
        other => panic!("refused, not {other:?}"),
    }
}

/// A mark, and a change of lifecycle, are dated when they happen, not when
/// the transaction that makes them began.
#[sqlx::test(migrations = false)]
async fn a_mark_is_dated_when_it_is_taken(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let mut tx = world.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_sleep(0.2)")
        .execute(&mut *tx)
        .await
        .unwrap();
    let mark = world.engine.mark(&mut tx).await.unwrap();
    world
        .engine
        .suspend(&mut tx, Scope::Replicas(&[a]))
        .await
        .unwrap();
    let (marked, since): (bool, bool) = sqlx::query_as(
        "SELECT (SELECT taken_at > now() FROM sync.marks WHERE id = $1), \
                (SELECT lifecycle_at > now() FROM sync.replicas WHERE replica_id = $2)",
    )
    .bind(mark.id())
    .bind(a)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!((marked, since), (true, true));
}

/// A replica moved to another partition is provisioned there: in its
/// lifecycle, since then.
#[sqlx::test(migrations = false)]
async fn a_replica_moved_provisions_since_it_moved(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    sqlx::query("UPDATE sync.replicas SET lifecycle_at = now() - interval '1 day'")
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.t_replicas SET partition_id = $2 WHERE id = $1")
        .bind(a)
        .bind(Uuid::now_v7())
        .execute(&world.pool)
        .await
        .unwrap();
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Provisioning);
    let fresh: bool = sqlx::query_scalar(
        "SELECT lifecycle_at > now() - interval '1 minute' FROM sync.replicas WHERE replica_id = $1",
    )
    .bind(a)
    .fetch_one(&world.pool)
    .await
    .unwrap();
    assert!(fresh, "since it moved");
}

/// Digests a replica forgotten — the host still counting it live — sends
/// are of what the server no longer records it holding: not compared, and it
/// is not provisioned again for them.
#[sqlx::test(migrations = false)]
async fn digests_of_a_forgotten_replica_are_not_compared(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.item("one").await;
    world.settle_all(&wire).await;
    let last = world.last_sent(a).await;
    let up = envelope::Up {
        digests: vec![envelope::Digest {
            table: "items".to_owned(),
            count: 1,
            fingerprint: envelope::fingerprint(vec!["not what it holds".to_owned()]),
        }],
        ..crate::fixtures::confirmation(&world.pool, a, last).await
    };
    world.forget(Scope::Replicas(&[a])).await;
    world.file(a, &up).await;
    assert_eq!(
        crate::fixtures::compare(&world.pool, &world.codecs, a).await,
        None
    );
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.notes WHERE kind = 'resync' AND done_at IS NULL")
            .await,
        0
    );
}

/// A replica sent nothing by an operator's word — suspended, or forgotten
/// while the host counts it live — is never called synced: what it lacks
/// waits for it to resume.
#[sqlx::test(migrations = false)]
async fn a_replica_sent_nothing_is_never_synced(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.forget(Scope::Replicas(&[b])).await;
    world.item("one").await;
    world.settle_all(&wire).await;
    let overview = world.overview(Scope::All).await;
    for replica in [a, b] {
        let state = overview
            .replicas
            .first
            .iter()
            .find(|r| r.replica == replica)
            .expect("listed")
            .state;
        assert_eq!(state, ReplicaState::CatchingUp);
    }
    assert_eq!(overview.states.synced, 0);
}

/// A replica forgotten while a filing of it is under way lets go of what
/// that filing recorded too.
#[sqlx::test(migrations = false)]
async fn a_replica_forgotten_during_a_filing_holds_nothing_after_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.settle_all(&Fake::default()).await;
    // As a filing of it takes its row, and records a row held.
    let mut filing = world.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM sync.replicas WHERE replica_id = $1 FOR UPDATE")
        .bind(a)
        .execute(&mut *filing)
        .await
        .unwrap();
    let forgetting = {
        let engine = world.engine.clone();
        let pool = world.pool.clone();
        tokio::spawn(async move {
            let mut conn = pool.acquire().await.unwrap();
            engine
                .forget(&mut conn, Scope::Replicas(&[a]))
                .await
                .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    sqlx::query(
        "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence, refused) \
         VALUES ($1, 'items', 'refused', 0, 1, 1)",
    )
    .bind(a)
    .execute(&mut *filing)
    .await
    .unwrap();
    filing.commit().await.unwrap();
    assert_eq!(forgetting.await.unwrap(), [a]);
    assert_eq!(world.held(a).await, 0);
}

/// A replica held for an audience no longer declared is forgotten, as a
/// live one of it is.
#[sqlx::test(migrations = false)]
async fn a_replica_held_for_an_audience_no_longer_declared_is_forgotten(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    world.hold(c, world.mark().await).await;
    sqlx::query("UPDATE sync.replicas SET audience = 'kiosks' WHERE replica_id = $1")
        .bind(c)
        .execute(&world.pool)
        .await
        .unwrap();
    world.pass(&Fake::default()).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Forgotten);
    assert_eq!(world.retained(c).await, None);
}

/// A replica held whose row the host's relation no longer has is
/// forgotten, as one no longer live is.
#[sqlx::test(migrations = false)]
async fn a_replica_held_and_gone_from_the_relation_is_forgotten(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    world.hold(c, world.mark().await).await;
    sqlx::query("DELETE FROM fixture.t_replicas WHERE id = $1")
        .bind(c)
        .execute(&world.pool)
        .await
        .unwrap();
    world.pass(&Fake::default()).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Forgotten);
    assert_eq!(world.retained(c).await, None);
}

/// A replica with a provisioning noted for later — it asked too soon — is
/// provisioning, as a filing of its uploads judges it: suspended, it keeps
/// no mark, and resumes from scratch.
#[sqlx::test(migrations = false)]
async fn a_replica_with_a_provisioning_noted_for_later_is_provisioning(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.settle_all(&Fake::default()).await;
    sqlx::query(
        "INSERT INTO sync.notes (kind, replica_id, noted_at) \
         VALUES ('resync', $1, now() + interval '1 hour')",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    assert_eq!(world.lifecycle(a).await, Lifecycle::Provisioning);
    world.suspend(Scope::Replicas(&[a])).await;
    assert_eq!(world.retained(a).await.expect("suspended").mark, None);
}

/// A change noted before a replica was suspended, and not sent it by then,
/// is kept for it as one after the mark is: it is sent it nothing more.
#[sqlx::test(migrations = false)]
async fn what_was_not_sent_a_replica_when_suspended_is_kept_for_it(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, b] = world.replicas;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    world.item("before").await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.settle_all(&wire).await;
    let delivered = wire.delivered();
    assert!(delivered[&b].contains("before") && !delivered.contains_key(&a));
    world.prune_all().await;
    assert_eq!(world.item_notes().await, 1);
    assert_eq!(world.retained(a).await.expect("retains").notes, 1);
}

/// A pass whose hold of the lock was not let go of — its letting go
/// failed — takes it once more, not twice: the next pass's lets it go, and
/// no change of lifecycle waits for ever.
#[sqlx::test(migrations = false)]
async fn a_hold_a_pass_left_behind_is_let_go_by_the_next(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let mut conn = world.pool.acquire().await.unwrap();
    crate::lifecycle::passing(&mut conn).await.unwrap();
    // Its letting go failed; the next pass on the same session.
    crate::lifecycle::passing(&mut conn).await.unwrap();
    crate::lifecycle::passed(&mut conn).await.unwrap();
    let forgotten =
        tokio::time::timeout(Duration::from_secs(5), world.forget(Scope::Replicas(&[a])))
            .await
            .expect("no hold is left");
    assert_eq!(forgotten, [a]);
}

/// A replica held in a partition the host's relation then places it out
/// of is forgotten: its mark says what it had of the partition it was held
/// in, and nothing of that one is kept for it any more.
#[sqlx::test(migrations = false)]
async fn a_replica_held_and_moved_to_another_partition_is_forgotten(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    world.hold(c, world.mark().await).await;
    sqlx::query("UPDATE fixture.t_replicas SET partition_id = $2 WHERE id = $1")
        .bind(c)
        .bind(Uuid::now_v7())
        .execute(&world.pool)
        .await
        .unwrap();
    world.pass(&Fake::default()).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Forgotten);
    assert_eq!(world.retained(c).await, None);
}

/// A suspended replica the host moves to another partition is provisioned
/// in it, as any replica moved is, and keeps nothing of the one it left.
#[sqlx::test(migrations = false)]
async fn a_suspended_replica_moved_to_another_partition_is_provisioned(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.item("one").await;
    world.settle_all(&wire).await;
    wire.delivered();
    world.suspend(Scope::Replicas(&[a])).await;
    assert!(world.retained(a).await.is_some());
    let elsewhere = Uuid::now_v7();
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, 'there')")
        .bind(Uuid::now_v7())
        .bind(elsewhere)
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.t_replicas SET partition_id = $2 WHERE id = $1")
        .bind(a)
        .bind(elsewhere)
        .execute(&world.pool)
        .await
        .unwrap();
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Provisioning);
    assert_eq!(world.retained(a).await, None);
    assert_eq!(
        wire.delivered()[&a],
        BTreeSet::from(["there".to_owned()]),
        "the snapshot of its new partition"
    );
}

/// A hold waiting on a prune that lets its mark go finds the mark not
/// taken: a misuse, not a broken foreign key.
#[sqlx::test(migrations = false)]
async fn a_hold_of_a_mark_a_prune_lets_go_of_finds_it_not_taken(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    let mark = world.mark().await;
    let mut prune = world.pool.begin().await.unwrap();
    crate::plan::prune(&mut prune, Duration::ZERO, 1_000)
        .await
        .unwrap();
    let holding = {
        let engine = world.engine.clone();
        let pool = world.pool.clone();
        let partition = world.partition;
        tokio::spawn(async move {
            let mut conn = pool.acquire().await.unwrap();
            engine.hold(&mut conn, c, Some(partition), mark).await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    prune.commit().await.unwrap();
    let held = holding.await.unwrap();
    assert!(matches!(held, Err(crate::Error::Misuse(_))), "{held:?}");
}

/// A prune lets go of no mark a hold is taking, nor of one held since its
/// snapshot: it neither waits for the hold nor fails, and what it pruned
/// stays pruned.
#[sqlx::test(migrations = false)]
async fn a_prune_lets_go_of_no_mark_a_hold_is_taking(pool: crate::DbPool) {
    let world = world(pool).await;
    let [c, d] = [world.newcomer().await, world.newcomer().await];
    let mark = world.mark().await;

    // Held in a transaction under way.
    let mut holding = world.pool.begin().await.unwrap();
    world
        .engine
        .hold(&mut holding, c, Some(world.partition), mark)
        .await
        .unwrap();
    let mut conn = world.pool.acquire().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        crate::plan::prune(&mut conn, Duration::ZERO, 1_000),
    )
    .await
    .expect("the prune waits for no hold")
    .expect("pruned");
    holding.commit().await.unwrap();
    assert_eq!(world.retained(c).await.expect("held").mark, Some(mark.id()));

    // A prune from a snapshot older than its locks is refused: it would
    // not see a hold committed before it locked how far the prunes went.
    let other = world.mark().await;
    let mut prune = world
        .pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    sqlx::query("SELECT 1").execute(&mut *prune).await.unwrap();
    world.hold(d, other).await;
    let refused = crate::plan::prune(&mut prune, Duration::ZERO, 1_000).await;
    assert!(matches!(refused, Err(Error::Misuse(_))), "{refused:?}");
    prune.rollback().await.unwrap();
    assert_eq!(
        world.retained(d).await.expect("held").mark,
        Some(other.id())
    );
}

/// A replica held in one partition that the host makes live in another
/// before the relay looks is provisioned there, as any replica made live:
/// it is not forgotten in the same breath.
#[sqlx::test(migrations = false)]
async fn a_replica_held_and_made_live_in_another_partition_is_provisioned(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    world.hold(c, world.mark().await).await;
    let elsewhere = Uuid::now_v7();
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, 'there')")
        .bind(Uuid::now_v7())
        .bind(elsewhere)
        .execute(&world.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.t_replicas SET partition_id = $2, live = true WHERE id = $1")
        .bind(c)
        .bind(elsewhere)
        .execute(&world.pool)
        .await
        .unwrap();
    let wire = Fake::default();
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Provisioning);
    assert_eq!(world.retained(c).await, None);
    assert_eq!(
        wire.delivered()[&c],
        BTreeSet::from(["there".to_owned()]),
        "the snapshot of the partition it is live in"
    );
}

/// A replica forgotten while sends to it failed — the host still counting
/// it live — is not reported failing ever after: nothing is sent it, and
/// how sending to it went is forgotten with the rest.
#[sqlx::test(migrations = false)]
async fn a_replica_forgotten_while_failing_is_not_failing(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.settle_all(&Fake::default()).await;
    sqlx::query(
        "UPDATE sync.replicas SET failures = 3, last_error = 'unreachable', \
                retry_after = now() + interval '1 hour' WHERE replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    world.forget(Scope::Replicas(&[a])).await;
    let overview = world.overview(Scope::All).await;
    let listed = overview
        .replicas
        .first
        .iter()
        .find(|r| r.replica == a)
        .expect("listed");
    assert_eq!(listed.state, ReplicaState::CatchingUp);
    assert_eq!(overview.states.unreachable, 0);
    assert_eq!(
        world
            .count(
                "SELECT count(*) FROM sync.replicas WHERE failures > 0 OR retry_after IS NOT NULL"
            )
            .await,
        0
    );
}

/// A transport whose send to a replica is cut short by that replica being
/// forgotten, and then fails, as a network would.
struct ForgottenMidSend {
    pool: crate::DbPool,
    engine: Engine,
    replica: Uuid,
}

impl Transport for ForgottenMidSend {
    fn send(
        &self,
        _audience: &str,
        replica: Uuid,
        _message: Vec<u8>,
        _id: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let pool = self.pool.clone();
        let engine = self.engine.clone();
        let forgotten = self.replica;
        async move {
            if replica == forgotten {
                let mut conn = pool.acquire().await.unwrap();
                engine
                    .forget(&mut conn, Scope::Replicas(&[forgotten]))
                    .await
                    .unwrap();
            }
            Err(Error::transport(true, format!("{replica} unreachable")))
        }
    }
}

/// A send under way when its replica is forgotten, failing after, does
/// not report the replica failing: nothing is sent it any more.
#[sqlx::test(migrations = false)]
async fn a_send_failing_after_its_replica_is_forgotten_is_not_kept(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.item("one").await;
    let relay = world.relay();
    world.record(&relay).await;
    let wire = ForgottenMidSend {
        pool: world.pool.clone(),
        engine: world.engine.clone(),
        replica: a,
    };
    let published = world.publish(&relay, &wire).await;
    assert!(
        published.failing.iter().all(|(r, _)| *r != a),
        "{:?}",
        published.failing
    );
    assert_eq!(world.lifecycle(a).await, Lifecycle::Forgotten);
    assert_eq!(
        world
            .count(&format!(
                "SELECT count(*) FROM sync.replicas WHERE replica_id = '{a}' \
                  AND (failures > 0 OR retry_after IS NOT NULL OR last_error IS NOT NULL)"
            ))
            .await,
        0
    );
}

/// A hold outside any transaction keeps its mark locked until the replica
/// is held at it: a prune in between lets go of no mark it holds at.
#[sqlx::test(migrations = false)]
async fn a_hold_outside_a_transaction_keeps_its_mark_from_a_prune(pool: crate::DbPool) {
    let world = world(pool).await;
    let c = world.newcomer().await;
    sqlx::query("INSERT INTO sync.replicas (replica_id) VALUES ($1)")
        .bind(c)
        .execute(&world.pool)
        .await
        .unwrap();
    let mark = world.mark().await;
    // The replica's row locked: the hold waits at it, past its reading of
    // the mark.
    let mut row = world.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM sync.replicas WHERE replica_id = $1 FOR UPDATE")
        .bind(c)
        .execute(&mut *row)
        .await
        .unwrap();
    let holding = {
        let engine = world.engine.clone();
        let pool = world.pool.clone();
        let partition = world.partition;
        tokio::spawn(async move {
            let mut conn = pool.acquire().await.unwrap();
            engine.hold(&mut conn, c, Some(partition), mark).await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !holding.is_finished(),
        "the hold waits at the replica's row"
    );
    world.prune_all().await;
    row.commit().await.unwrap();
    holding.await.unwrap().expect("held");
    assert_eq!(world.retained(c).await.expect("held").mark, Some(mark.id()));
}

/// A hold at a mark a prune went past — a change after it pruned, the mark
/// itself still taken — is refused: the replica would lack that change.
#[sqlx::test(migrations = false)]
async fn a_hold_at_a_mark_a_prune_went_past_is_refused(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    let c = world.newcomer().await;
    let mark = world.mark().await;
    world.item("after").await;
    world.settle_all(&wire).await;
    world.age_done().await;
    assert!(world.prune_hour().await > 0);
    assert_eq!(
        world.item_notes().await,
        0,
        "the change after the mark is pruned"
    );
    let held = world.try_hold(c, mark).await;
    assert!(matches!(held, Err(Error::Misuse(_))), "{held:?}");
    assert_eq!(world.retained(c).await, None);
}

/// A change by a transaction under way when the mark was taken — numbered
/// before it — is after it: a prune that went past it refuses the hold.
#[sqlx::test(migrations = false)]
async fn a_hold_at_a_mark_whose_change_in_flight_was_pruned_is_refused(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    let c = world.newcomer().await;
    let mut open = world.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO fixture.items (id, partition_id, name) VALUES ($1, $2, 'in flight')")
        .bind(Uuid::now_v7())
        .bind(world.partition)
        .execute(&mut *open)
        .await
        .unwrap();
    let mark = world.mark().await;
    open.commit().await.unwrap();
    world.settle_all(&wire).await;
    world.age_done().await;
    assert!(world.prune_hour().await > 0);
    let held = world.try_hold(c, mark).await;
    assert!(matches!(held, Err(Error::Misuse(_))), "{held:?}");
}

/// A hold within `prune_after` of a mark no prune went past holds — a
/// prune since that deleted nothing, or only what was before the mark,
/// went past nothing — and what changed after the mark is retained.
#[sqlx::test(migrations = false)]
async fn a_hold_at_an_intact_mark_within_prune_after_holds(pool: crate::DbPool) {
    let world = world(pool).await;
    sqlx::query("UPDATE sync.settings SET prune_after = interval '1 hour'")
        .execute(&world.pool)
        .await
        .unwrap();
    let wire = Fake::default();
    world.item("before").await;
    world.settle_all(&wire).await;
    world.age_done().await;
    assert!(world.prune_hour().await > 0, "what was before");
    let c = world.newcomer().await;
    let mark = world.mark().await;
    world.item("after").await;
    world.settle_all(&wire).await;
    assert_eq!(world.prune_hour().await, 0, "the change after is young");
    world.try_hold(c, mark).await.expect("held");
    world.age_done().await;
    world.prune_hour().await;
    assert_eq!(world.item_notes().await, 1, "the change after is retained");
    assert_eq!(world.retained(c).await.expect("held").notes, 1);
}

/// A mark taken longer ago than `prune_after`, as the relay keeps it, is
/// refused, whatever the prunes did.
#[sqlx::test(migrations = false)]
async fn a_hold_at_a_mark_older_than_prune_after_is_refused(pool: crate::DbPool) {
    let world = world(pool).await;
    sqlx::query("UPDATE sync.settings SET prune_after = interval '1 hour'")
        .execute(&world.pool)
        .await
        .unwrap();
    let c = world.newcomer().await;
    let mark = world.mark().await;
    sqlx::query("UPDATE sync.marks SET taken_at = now() - interval '2 hours' WHERE id = $1")
        .bind(mark.id())
        .execute(&world.pool)
        .await
        .unwrap();
    let held = world.try_hold(c, mark).await;
    assert!(matches!(held, Err(Error::Misuse(_))), "{held:?}");
    let young = world.mark().await;
    world
        .try_hold(c, young)
        .await
        .expect("a mark within prune_after");
}

/// A prune under way past a mark holds off a hold at it until it commits,
/// and the hold is refused; a hold under way holds off the prune of what
/// it will retain — the prune waits for neither, and prunes nothing.
#[sqlx::test(migrations = false)]
async fn a_hold_and_a_prune_racing_on_a_mark_never_lose_a_change(pool: crate::DbPool) {
    let world = world(pool).await;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    let [c, d] = [world.newcomer().await, world.newcomer().await];

    // The prune first.
    let mark = world.mark().await;
    world.item("one").await;
    world.settle_all(&wire).await;
    world.age_done().await;
    let mut prune = world.pool.begin().await.unwrap();
    let pruned = crate::plan::prune(&mut prune, Duration::from_secs(3600), 1_000)
        .await
        .unwrap();
    assert!(pruned > 0);
    let holding = {
        let engine = world.engine.clone();
        let pool = world.pool.clone();
        let partition = world.partition;
        tokio::spawn(async move {
            let mut conn = pool.acquire().await.unwrap();
            engine.hold(&mut conn, c, Some(partition), mark).await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!holding.is_finished(), "the hold waits for the prune");
    prune.commit().await.unwrap();
    let held = holding.await.unwrap();
    assert!(matches!(held, Err(Error::Misuse(_))), "{held:?}");

    // The hold first.
    let mark = world.mark().await;
    world.item("two").await;
    world.settle_all(&wire).await;
    world.age_done().await;
    let mut holding = world.pool.begin().await.unwrap();
    world
        .engine
        .hold(&mut holding, d, Some(world.partition), mark)
        .await
        .unwrap();
    let pruned = tokio::time::timeout(Duration::from_secs(5), world.prune_hour())
        .await
        .expect("the prune waits for no hold");
    assert_eq!(pruned, 0, "nothing pruned under a hold");
    holding.commit().await.unwrap();
    world.prune_hour().await;
    assert_eq!(world.item_notes().await, 1, "the change after the mark");
    assert_eq!(world.retained(d).await.expect("held").notes, 1);
}

/// A replica resumed is not reported failing for a send that failed
/// before it was suspended: how sending to it went is forgotten, and it
/// waits no backoff of its own.
#[sqlx::test(migrations = false)]
async fn a_replica_resumed_is_not_failing_from_before(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    world.settle_all(&Fake::default()).await;
    sqlx::query(
        "UPDATE sync.replicas SET failures = 3, last_error = 'unreachable', refusals = 2, \
                heals = 4, retry_after = now() + interval '1 hour' WHERE replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    world.suspend(Scope::Replicas(&[a])).await;
    assert_eq!(world.resume(Scope::Replicas(&[a])).await, [a]);
    let overview = world.overview(Scope::All).await;
    assert_eq!(overview.states.unreachable, 0);
    assert_eq!(
        world
            .count(
                "SELECT count(*) FROM sync.replicas WHERE failures > 0 OR retry_after IS NOT NULL \
                    OR last_error IS NOT NULL OR refusals > 0 OR heals > 0"
            )
            .await,
        0
    );
}

/// A replica the host lets go of while sends to it failed is not failing,
/// nor waiting out their backoff, when the host makes it live again: how
/// sending to it went is forgotten with the rest, as `forget` forgets it.
#[sqlx::test(migrations = false)]
async fn a_replica_the_host_lets_go_of_forgets_how_sending_to_it_went(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    sqlx::query(
        "UPDATE sync.replicas SET failures = 3, last_error = 'unreachable', refusals = 2, \
                heals = 4, retry_after = now() + interval '1 hour' WHERE replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    world.live(a, false).await;
    world.pass(&wire).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Forgotten);
    assert_eq!(
        world
            .count(
                "SELECT count(*) FROM sync.replicas WHERE failures > 0 OR retry_after IS NOT NULL \
                    OR last_error IS NOT NULL OR refusals > 0 OR heals > 0"
            )
            .await,
        0
    );
    world.item("back").await;
    world.live(a, true).await;
    world.pass(&wire).await;
    assert!(wire.delivered()[&a].contains("back"), "provisioned at once");
}

/// What was planned after a replica was suspended is retained for it
/// even when the clock is set back after the suspension: a note is never
/// stamped done before the suspension it was planned after.
#[sqlx::test(migrations = false)]
async fn a_suspended_replica_retains_what_was_planned_after_whatever_the_clock(
    pool: crate::DbPool,
) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.settle_all(&wire).await;
    world.item("unplanned").await;
    world.suspend(Scope::Replicas(&[a])).await;
    // As if the clock was set back an hour once the mark was taken.
    sqlx::query(
        "UPDATE sync.marks m SET taken_at = taken_at + interval '1 hour' \
           FROM sync.replicas r WHERE r.mark = m.id AND r.replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    world.settle_all(&wire).await;
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.notes WHERE kind = 'row' AND done_at IS NULL")
            .await,
        0,
        "planned for the others"
    );
    assert_eq!(world.retained(a).await.expect("suspended").notes, 1);
}

/// What was noted before a replica was suspended and planned only after —
/// a refresh, which a pass steps through and ends, and a rule to compare
/// again — is retained for it whatever the clock did after the
/// suspension: every note done is stamped with the pass that did it, which
/// drew past the mark's `noted`.
#[sqlx::test(migrations = false)]
async fn what_was_planned_after_a_suspension_is_retained_whatever_the_clock(pool: crate::DbPool) {
    let world = world(pool).await;
    let [a, _] = world.replicas;
    let wire = Fake::default();
    world.item("held").await;
    world.settle_all(&wire).await;
    let audience: String =
        sqlx::query_scalar("SELECT audience FROM sync.replicas WHERE replica_id = $1")
            .bind(a)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    sqlx::query(
        "INSERT INTO sync.notes (kind, relation, audience, partition_id) \
         VALUES ('refresh', 'items', $1, NULL), ('reruled', 'items', $1, $2)",
    )
    .bind(&audience)
    .bind(world.partition)
    .execute(&world.pool)
    .await
    .unwrap();
    world.suspend(Scope::Replicas(&[a])).await;
    // As if the clock was set back an hour once the mark was taken.
    sqlx::query(
        "UPDATE sync.marks m SET taken_at = taken_at + interval '1 hour' \
           FROM sync.replicas r WHERE r.mark = m.id AND r.replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    world.settle_all(&wire).await;
    assert_eq!(
        world
            .count("SELECT count(*) FROM sync.notes WHERE done_at IS NULL")
            .await,
        0,
        "planned for the others"
    );
    world.age_done().await;
    world.prune_all().await;
    assert_eq!(world.retained(a).await.expect("suspended").notes, 2);
}

#[path = "bulk_tests.rs"]
mod bulk;

#[path = "adoption_tests.rs"]
mod adoption;

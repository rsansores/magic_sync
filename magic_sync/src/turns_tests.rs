//! Sending in turns: a few replicas at once, a bounded number of bytes ahead
//! of what each confirms, whatever one of them does; and what the counts
//! say of each meanwhile.

use super::*;
use crate::status::{Delivery, TableCounts};
use crate::turns::Turns;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

/// Bytes a replica may be ahead by here: a few messages of one item.
const AHEAD: u64 = 1_500;

/// Four replicas, each as the protocol says it behaves, on a transport that
/// keeps what each has not taken yet.
struct Fleet {
    world: World,
    wire: Wire,
    replicas: Vec<Uuid>,
    models: BTreeMap<Uuid, Model>,
    turns: Option<Turns>,
    /// Messages an outbox may hold.
    messages: i64,
}

fn turns(replicas: u32) -> Turns {
    Turns {
        lapse_after: Duration::from_secs(3_600),
        ..Turns::new(
            NonZeroU32::new(replicas).unwrap(),
            NonZeroU64::new(AHEAD).unwrap(),
        )
    }
}

impl Fleet {
    /// The fleet, all of it provisioned and settled.
    async fn new(pool: crate::DbPool, turns: Turns) -> Self {
        let world = world(pool).await;
        let mut fleet = Fleet {
            wire: Wire::new(0),
            models: world.provisioned.clone(),
            replicas: world.replicas.to_vec(),
            world,
            turns: None,
            messages: i64::MAX,
        };
        for _ in 0..2 {
            fleet.join(Uuid::now_v7()).await;
        }
        fleet.pass().await;
        for replica in fleet.replicas.clone() {
            fleet.take(replica, usize::MAX).await;
        }
        fleet.turns = Some(turns);
        fleet
    }

    /// One more replica, to be provisioned.
    async fn join(&mut self, id: Uuid) {
        sqlx::query("INSERT INTO fixture.t_replicas VALUES ($1, $2, true)")
            .bind(id)
            .bind(self.world.partition)
            .execute(&self.world.pool)
            .await
            .unwrap();
        self.replicas.push(id);
        self.models.insert(id, Model::default());
    }

    async fn pass(&self) -> usize {
        let mut relay = self.world.relay();
        relay.limits.rows = 1;
        relay.turns = self.turns;
        relay.bound.messages = self.messages;
        self.world.pass_relay(&relay, &self.wire).await.sent
    }

    /// Takes `n` of the messages that wait for `replica`, and says so to the
    /// server; answers how many there were.
    async fn take(&mut self, replica: Uuid, n: usize) -> usize {
        let model = self.models.get_mut(&replica).unwrap();
        let mut taken = 0;
        while taken < n {
            let Some(bytes) = self.wire.next(replica) else {
                break;
            };
            model.receive(&bytes, &Rules::ANY);
            self.wire.acknowledge(replica);
            taken += 1;
        }
        if let Some(up) = model.up() {
            crate::fixtures::file(&self.world.pool, &self.world.codecs, &up, replica, &()).await;
            self.models.get_mut(&replica).unwrap().delivered(&up);
        }
        taken
    }

    /// Bytes the transport holds for `replica`.
    fn ahead(&self, replica: Uuid) -> u64 {
        let queues = self.wire.queues.lock().unwrap();
        queues
            .get(&replica)
            .map_or(0, |q| q.iter().map(|(_, bytes)| bytes.len() as u64).sum())
    }

    async fn items(&self, n: usize) {
        for i in 0..n {
            self.world.item(&format!("{i:0200}")).await;
        }
    }

    fn holds(&self, replica: Uuid) -> usize {
        self.models[&replica].rows.len()
    }

    async fn counts(&self) -> Vec<TableCounts> {
        let mut conn = self.world.pool.acquire().await.unwrap();
        let counts = self
            .world
            .engine
            .counts(&mut conn, Scope::All, "items")
            .await
            .unwrap();
        assert_eq!(counts.replicas.len(), self.replicas.len());
        self.replicas
            .iter()
            .map(|r| {
                let of = counts.replicas.iter().find(|c| c.replica == *r);
                of.unwrap().clone()
            })
            .collect()
    }

    /// The replicas whose outbox outgrew its bound, and while what.
    async fn dropped(&self) -> Vec<(Uuid, String)> {
        sqlx::query_as(
            "SELECT replica_id, substring(dropped FROM 'bound while (.*): provisioned again') \
               FROM sync.chains WHERE dropped IS NOT NULL ORDER BY replica_id",
        )
        .fetch_all(&self.world.pool)
        .await
        .unwrap()
    }

    async fn deliveries(&self) -> Vec<Delivery> {
        self.counts().await.iter().map(|c| c.delivery).collect()
    }
}

/// Thirty items for four replicas, two at a time, one of which never
/// confirms: no more than two are sent to at once, none is ever more than
/// its bytes ahead, and the others are all served through the turn left.
#[sqlx::test(migrations = false)]
async fn no_more_than_the_limit_are_sent_to_nor_ahead_of_what_they_confirm(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(2)).await;
    fleet.items(30).await;
    let mut away = None;
    let mut most = 0;
    for _ in 0..200 {
        fleet.pass().await;
        let sending: Vec<Uuid> = fleet
            .replicas
            .iter()
            .copied()
            .filter(|r| fleet.ahead(*r) > 0)
            .collect();
        assert!(sending.len() <= 2, "{} are sent to at once", sending.len());
        most = most.max(sending.len());
        let away = *away.get_or_insert(sending[0]);
        for replica in fleet.replicas.clone() {
            assert!(
                fleet.ahead(replica) <= AHEAD,
                "{replica} is {} ahead",
                fleet.ahead(replica)
            );
            if replica != away {
                fleet.take(replica, 2).await;
            }
        }
        let served = fleet.replicas.iter().filter(|r| fleet.holds(**r) == 30);
        if served.count() == 3 {
            break;
        }
    }
    let away = away.unwrap();
    assert_eq!(most, 2, "both turns were given");
    for &replica in &fleet.replicas {
        let holds = if replica == away { 0 } else { 30 };
        assert_eq!(fleet.holds(replica), holds, "{replica}");
    }
    assert!(fleet.ahead(away) > 0);

    // Back, it is sent the rest.
    for _ in 0..30 {
        fleet.pass().await;
        fleet.take(away, usize::MAX).await;
    }
    assert_eq!(fleet.holds(away), 30);
    assert_eq!(fleet.deliveries().await, [Delivery::Settled; 4]);
}

/// A replica that waits its turn is told apart from the one being sent its
/// rows, and from one that lost its turn; the counts of each add up to what
/// it should hold all along.
#[sqlx::test(migrations = false)]
async fn one_that_waits_its_turn_is_told_apart_from_one_being_sent(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(1)).await;
    fleet.items(12).await;
    let planned = fleet.counts().await;
    assert!(
        planned.iter().all(|c| c.pending == 12 && c.should == 0),
        "nothing is planned yet: {planned:?}"
    );

    fleet.pass().await;
    let counts = fleet.counts().await;
    let first = counts
        .iter()
        .position(|c| c.delivery == Delivery::Sending)
        .expect("one is sent to");
    for (n, c) in counts.iter().enumerate() {
        assert_eq!((c.should, c.holds, c.pending), (12, 0, 0), "{c:?}");
        assert_eq!(c.sending + c.queued, 12, "{c:?}");
        assert_eq!(c.sending > 0, n == first, "{c:?}");
        assert_eq!(c.delivery == Delivery::Waiting, n != first, "{c:?}");
    }

    let first = fleet.replicas[first];
    fleet.take(first, 1).await;
    let c = &fleet.counts().await[fleet.replicas.iter().position(|r| *r == first).unwrap()];
    assert_eq!((c.holds, c.should, c.delivery), (1, 12, Delivery::Sending));

    // It confirms nothing more: its turn goes to another.
    fleet.turns = Some(Turns {
        lapse_after: Duration::from_millis(1),
        ..turns(1)
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    fleet.pass().await;
    let of = |delivery| {
        let fleet = &fleet;
        async move {
            let all = fleet.deliveries().await;
            all.iter().filter(|d| **d == delivery).count()
        }
    };
    assert_eq!(of(Delivery::Stalled).await, 1);
    assert_eq!(of(Delivery::Sending).await, 1);
    assert_eq!(of(Delivery::Waiting).await, 2);
    for _ in 0..80 {
        fleet.pass().await;
        for replica in fleet.replicas.clone() {
            fleet.take(replica, usize::MAX).await;
        }
    }
    for c in fleet.counts().await {
        assert_eq!((c.holds, c.should), (12, 12), "{c:?}");
        assert_eq!(c.delivery, Delivery::Settled);
    }
}

/// A replica that confirmed all it was sent keeps its turn however late the
/// relay's next pass comes; and one that did not is given its time anew by a
/// relay that starts.
#[sqlx::test(migrations = false)]
async fn a_turn_does_not_lapse_for_the_time_the_relay_took(pool: crate::DbPool) {
    let short = Turns {
        lapse_after: Duration::from_millis(200),
        ..turns(1)
    };
    let mut fleet = Fleet::new(pool, short).await;
    fleet.items(12).await;
    fleet.pass().await;
    let sending = fleet.deliveries().await;
    let first = sending.iter().position(|d| *d == Delivery::Sending);
    let first = fleet.replicas[first.expect("one is sent to")];
    assert!(fleet.take(first, usize::MAX).await > 0);
    let held = fleet.holds(first);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(fleet.pass().await > 0);
    assert!(fleet.ahead(first) > 0, "it is sent the next of its turn");
    assert_eq!(fleet.deliveries().await, sending);

    // Nothing confirmed for as long, and no relay to confirm it to.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let mut conn = fleet.world.pool.acquire().await.unwrap();
    crate::turns::start(&mut conn).await.unwrap();
    fleet.pass().await;
    assert_eq!(fleet.deliveries().await, sending);
    fleet.take(first, usize::MAX).await;
    assert!(fleet.holds(first) > held);
}

/// A replica whose outbox outgrows its bound while it waits is provisioned
/// again saying so, and keeps its place before those that came after it.
#[sqlx::test(migrations = false)]
async fn one_that_waited_too_long_is_provisioned_again_in_its_place(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(1)).await;
    fleet.messages = 20;
    fleet.items(12).await;
    fleet.pass().await;
    fleet.items(10).await;
    fleet.pass().await;
    let dropped = fleet.dropped().await;
    assert_eq!(dropped.len(), 3);
    assert!(dropped.iter().all(|(_, why)| why == "it waited its turn"));
    let failing = "SELECT count(*) FROM sync.replicas WHERE failures > 0";
    assert_eq!(fleet.world.count(failing).await, 0);

    // Sent its snapshot in the same pass, it would go first by its id.
    let late = Uuid::from_u128(1);
    fleet.join(late).await;
    let mut order = Vec::new();
    for _ in 0..200 {
        fleet.pass().await;
        for replica in fleet.replicas.clone() {
            if fleet.take(replica, usize::MAX).await > 0 && !order.contains(&replica) {
                order.push(replica);
            }
        }
    }
    assert_eq!(order.len(), 5);
    assert_eq!(order.last(), Some(&late), "{order:?}");
    for c in fleet.counts().await {
        assert_eq!((c.holds, c.delivery), (22, Delivery::Settled), "{c:?}");
    }
    let kept = "SELECT count(*) FROM sync.chains WHERE waiting_since IS NOT NULL";
    assert_eq!(fleet.world.count(kept).await, 0);
}

/// A replica that takes what it is sent and never confirms it is dropped,
/// once its outbox outgrows its bound, for its silence and not for waiting.
#[sqlx::test(migrations = false)]
async fn one_that_stopped_confirming_is_dropped_saying_so(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(4)).await;
    fleet.items(12).await;
    fleet.pass().await;
    fleet.turns = Some(Turns {
        lapse_after: Duration::from_millis(1),
        ..turns(4)
    });
    let silent = fleet.replicas[0];
    for _ in 0..30 {
        for replica in fleet.replicas.clone().into_iter().skip(1) {
            fleet.take(replica, usize::MAX).await;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        fleet.pass().await;
    }
    assert_eq!(fleet.deliveries().await[0], Delivery::Stalled);

    fleet.messages = 20;
    fleet.items(15).await;
    fleet.pass().await;
    assert_eq!(
        fleet.dropped().await,
        [(silent, "it left what it was sent unconfirmed".to_owned())]
    );
}

/// A replica dropped in its turn, for changes that come faster than it is
/// sent them, is dropped saying so, and goes behind those that waited when
/// its turn came, before those that came after.
#[sqlx::test(migrations = false)]
async fn one_dropped_in_its_turn_keeps_a_place(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(1)).await;
    fleet.items(12).await;
    fleet.pass().await;
    let sending = fleet.deliveries().await;
    let first = sending.iter().position(|d| *d == Delivery::Sending);
    let first = fleet.replicas[first.expect("one is sent to")];
    assert!(fleet.take(first, usize::MAX).await > 0);

    let mut conn = fleet.world.pool.acquire().await.unwrap();
    let came: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT taken_at FROM sync.turns WHERE replica_id = $1")
            .bind(first)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    fleet.messages = 20;
    fleet.items(15).await;
    fleet.pass().await;
    let dropped: BTreeMap<_, _> = fleet.dropped().await.into_iter().collect();
    assert_eq!(dropped.len(), 4);
    for (replica, why) in &dropped {
        let expected = if *replica == first {
            "it was being sent to, in its turn"
        } else {
            "it waited its turn"
        };
        assert_eq!(why, expected);
    }
    let waiting: Vec<(Uuid, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
        "SELECT replica_id, waiting_since FROM sync.chains \
          WHERE waiting_since IS NOT NULL ORDER BY waiting_since",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(waiting.last(), Some(&(first, came)), "{waiting:?}");
}

/// A replica sending fails to is not one that waits its turn, on a relay
/// that sends in turns and on one that does not.
#[sqlx::test(migrations = false)]
async fn one_that_cannot_be_reached_is_told_apart_from_one_that_waits(pool: crate::DbPool) {
    let world = world(pool).await;
    let [away, _] = world.replicas;
    let wire = Fake::default();
    wire.failing.lock().unwrap().insert(away, true);
    let delivery = async || {
        let mut conn = world.pool.acquire().await.unwrap();
        let scope = [away];
        let scope = Scope::Replicas(&scope);
        let counts = world.engine.counts(&mut conn, scope, "items").await;
        counts.unwrap().replicas[0].delivery
    };
    world.item("one").await;
    world.pass_relay(&world.relay(), &wire).await;
    assert_eq!(delivery().await, Delivery::Stalled);
    let small = Relay {
        turns: Some(Turns {
            small: AHEAD,
            ..turns(1)
        }),
        ..world.relay()
    };
    world.item("two").await;
    world.pass_relay(&small, &wire).await;
    assert_eq!(delivery().await, Delivery::Stalled);
}

/// A change of a few rows goes to every replica at once, while another's
/// turn lasts.
#[sqlx::test(migrations = false)]
async fn a_small_outbox_waits_for_no_turn(pool: crate::DbPool) {
    let small = Turns {
        small: AHEAD / 2,
        ..turns(1)
    };
    let mut fleet = Fleet::new(pool, small).await;
    fleet.items(1).await;
    fleet.pass().await;
    assert_eq!(fleet.deliveries().await, [Delivery::Sending; 4]);
    for replica in fleet.replicas.clone() {
        assert_eq!(fleet.take(replica, usize::MAX).await, 1);
    }
    fleet.items(12).await;
    fleet.pass().await;
    let sent = fleet.replicas.iter().filter(|r| fleet.ahead(**r) > 0);
    assert_eq!(sent.count(), 1, "a large one does wait");
}

/// What the transport lost of what it took holds up the rest, and is healed
/// as a replica's silence is: provisioned again, it is sent everything.
#[sqlx::test(migrations = false)]
async fn a_replica_stuck_behind_what_was_lost_is_provisioned_again(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(4)).await;
    fleet.items(12).await;
    fleet.pass().await;
    let lost = fleet.replicas[0];
    while fleet.wire.next(lost).is_some() {
        fleet.wire.acknowledge(lost);
    }
    assert_eq!(fleet.pass().await, 0, "it is as far ahead as it may be");
    assert!(fleet.world.outbox(lost).await > 0);
    let mut conn = fleet.world.pool.acquire().await.unwrap();
    for replica in fleet.replicas.clone().into_iter().skip(1) {
        while fleet.pass().await + fleet.take(replica, usize::MAX).await > 0 {}
    }
    let healed = heal(&mut conn, &fleet.world.engine, Duration::ZERO).await;
    assert_eq!(healed.unwrap(), 1, "it alone");
    for _ in 0..30 {
        fleet.pass().await;
        fleet.take(lost, usize::MAX).await;
    }
    assert_eq!(fleet.holds(lost), 12);
    assert_eq!(fleet.deliveries().await, [Delivery::Settled; 4]);
}

/// A relay that stops sending in turns sends what waited at once, and keeps
/// nothing of them.
#[sqlx::test(migrations = false)]
async fn a_relay_without_turns_sends_all_that_waited(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(1)).await;
    fleet.items(12).await;
    fleet.pass().await;
    fleet.turns = None;
    fleet.pass().await;
    for replica in fleet.replicas.clone() {
        assert_eq!(fleet.world.outbox(replica).await, 0);
        fleet.take(replica, usize::MAX).await;
        assert_eq!(fleet.holds(replica), 12);
    }
    let kept = "SELECT (SELECT count(*) FROM sync.sent) + (SELECT count(*) FROM sync.turns)";
    assert_eq!(fleet.world.count(kept).await, 0);
}

/// A row taken back is on its way out until the replica confirms it let go
/// of it — sent or not — and one sent again meanwhile no longer is.
#[sqlx::test(migrations = false)]
async fn a_removal_is_pending_until_the_replica_confirms_it(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(4)).await;
    let replica = fleet.replicas[0];
    let id = fleet.world.item("leaves").await;
    fleet.items(1).await;
    fleet.pass().await;
    fleet.take(replica, usize::MAX).await;
    let stands = async |fleet: &Fleet| {
        let c = fleet.counts().await[0].clone();
        let mut conn = fleet.world.pool.acquire().await.unwrap();
        let scope = [replica];
        let engine = &fleet.world.engine;
        let progress = engine
            .progress(&mut conn, Scope::Replicas(&scope))
            .await
            .unwrap();
        let tables = &progress.replicas[0].tables;
        let p = tables.iter().find(|t| t.table == "items").unwrap();
        assert_eq!((p.should, p.to_remove), (c.should, c.to_remove));
        let row = engine
            .row_progress(&mut conn, Scope::Replicas(&scope), "items", &id.to_string())
            .await
            .unwrap();
        (
            (c.should, c.holds, c.to_remove),
            c.delivery,
            row.places.first().map(|p| p.state),
        )
    };
    let retire = "UPDATE fixture.items SET retired_at = CASE $3 WHEN '' THEN NULL ELSE now() END \
                   WHERE id = $1 AND partition_id = $2";
    let holds = ((2, 2, 0), Delivery::Settled, Some(RowState::Holds));
    let leaving = ((1, 1, 1), Delivery::Sending, Some(RowState::Leaving));
    assert_eq!(stands(&fleet).await, holds);

    fleet.world.exec(retire, id, "gone").await;
    fleet.pass().await;
    assert!(fleet.ahead(replica) > 0, "sent, and not taken yet");
    assert_eq!(stands(&fleet).await, leaving);

    // Sent again before it confirmed: it holds it, once it takes both.
    fleet.world.exec(retire, id, "").await;
    fleet.pass().await;
    let on_its_way = ((2, 1, 0), Delivery::Sending, Some(RowState::OnItsWay));
    assert_eq!(stands(&fleet).await, on_its_way);
    // The turn covered the first: the second goes once it confirms it.
    fleet.take(replica, usize::MAX).await;
    fleet.pass().await;
    fleet.take(replica, usize::MAX).await;
    assert_eq!(stands(&fleet).await, holds);

    fleet.world.exec(retire, id, "gone").await;
    fleet.pass().await;
    assert_eq!(stands(&fleet).await, leaving);
    fleet.take(replica, usize::MAX).await;
    assert_eq!(stands(&fleet).await, ((1, 1, 0), Delivery::Settled, None));
}

/// Summing up what is counted changes no count, whatever is confirmed and
/// whatever is not, and leaves a row a table of all that is.
#[sqlx::test(migrations = false)]
async fn summing_up_changes_no_count(pool: crate::DbPool) {
    let mut fleet = Fleet::new(pool, turns(4)).await;
    fleet.items(9).await;
    for (n, replica) in fleet.replicas.clone().into_iter().enumerate() {
        fleet.pass().await;
        fleet.take(replica, n).await;
    }
    let before = fleet.counts().await;
    let mut conn = fleet.world.pool.acquire().await.unwrap();
    assert!(sum_up(&mut conn).await.unwrap() > 0);
    assert_eq!(fleet.counts().await, before);
    for _ in 0..20 {
        fleet.pass().await;
        for replica in fleet.replicas.clone() {
            fleet.take(replica, usize::MAX).await;
        }
    }
    sum_up(&mut conn).await.unwrap();
    let rows = "SELECT count(*) FROM sync.tally";
    assert_eq!(fleet.world.count(rows).await, 4);
    assert_eq!(sum_up(&mut conn).await.unwrap(), 0, "nothing to sum up");
    for c in fleet.counts().await {
        assert_eq!((c.holds, c.should), (9, 9), "{c:?}");
    }
}

/// What counts are read of: a table the engine mirrors.
#[sqlx::test(migrations = false)]
async fn counts_of_a_table_not_mirrored_are_refused(pool: crate::DbPool) {
    let world = world(pool).await;
    let mut conn = world.pool.acquire().await.unwrap();
    let refused = world.engine.counts(&mut conn, Scope::All, "nothing").await;
    assert!(matches!(refused, Err(Error::Misuse(_))));
}

//! Provisioning by adoption: a replica that has its partition as of a mark
//! — held at it before it was live, or suspended at it — is sent what did
//! not change since as keys, and the rest whole.

use super::*;
use crate::model::{Model, Rules, Wire};
use crate::wire::Identity;

/// An item is known by its key alone.
fn by_key(_: &Item) -> Identity {
    Identity::Key
}

/// The world, its items kept by their keys when a replica is adopted.
async fn adopting_world(pool: crate::DbPool) -> World {
    let (replicas, partition) = founded(&pool, "").await;
    let codecs = vec![Codec::new::<Item, ItemRow>(to_wire, from_wire, None).identity(by_key)];
    provisioned(pool, codecs, replicas, partition).await
}

/// What a replica was sent, as it took it.
#[derive(Debug, Default)]
struct Took {
    /// The names of the items sent whole.
    whole: BTreeSet<String>,
    /// The keys of the rows sent whole.
    whole_keys: BTreeSet<String>,
    /// The keys of the items kept as it has them.
    kept: BTreeSet<String>,
    /// Snapshots it ended.
    ended: usize,
    /// The protocols of the messages that carried kept rows.
    protocols: BTreeSet<u32>,
}

impl World {
    /// Every message `replica` was sent, taken by `model`; answers what
    /// they carried.
    fn took(&self, wire: &Wire, replica: Uuid, model: &mut Model) -> Took {
        let mut took = Took::default();
        while let Some(bytes) = wire.next(replica) {
            let message = envelope::ToReplica::decode(bytes.as_slice()).expect("a message");
            match message.body.as_ref().expect("a body") {
                Body::Down(down) => {
                    for table in &down.tables {
                        for (row, key) in table.upserts.iter().zip(&table.keys) {
                            took.whole_keys.insert(key.parts.join("|"));
                            if let Ok(item) = ItemRow::decode(row.as_slice()) {
                                took.whole.insert(item.name);
                            }
                        }
                        for kept in &table.kept {
                            took.kept
                                .insert(kept.key.as_ref().expect("its key").parts.join("|"));
                            took.protocols.insert(message.protocol);
                        }
                    }
                }
                Body::EndSnapshot(_) => took.ended += 1,
                Body::Filed(_) => {}
            }
            model.receive(&bytes, &Rules::ANY);
            wire.acknowledge(replica);
        }
        took
    }

    /// Every other replica takes what it was sent, and says so.
    async fn drain_others(&self, wire: &Wire, but: Uuid) {
        for replica in self.replicas.into_iter().filter(|r| *r != but) {
            while wire.next(replica).is_some() {
                wire.acknowledge(replica);
            }
            self.acknowledge(replica, self.last_sent(replica).await)
                .await;
        }
    }

    /// Rows the engine records `replica` holding, with a fingerprint.
    async fn fingerprinted(&self, replica: Uuid) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM sync.held WHERE replica_id = $1 AND sent_hash IS NOT NULL \
               AND NOT coalesce(refused >= sequence, false)",
        )
        .bind(replica)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    /// `replica`, provisioned with what there is, holding it, and the rest
    /// sent everything.
    async fn provisioned_with(&self, wire: &Wire, replica: Uuid) -> Model {
        let mut model = self.follower(replica);
        self.pass(wire).await;
        self.took(wire, replica, &mut model);
        self.say(replica, &mut model).await;
        self.drain_others(wire, replica).await;
        model
    }
}

/// A replica suspended and resumed while nothing changed is sent every row
/// it should hold as its key alone — a message of the protocol that reads
/// them — and the end of the snapshot sweeps nothing it holds. The engine
/// records it holding each, fingerprinted as sent.
#[sqlx::test(migrations = false)]
async fn an_adoption_with_no_changes_sweeps_nothing_and_sends_only_identities(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    let one = world.item("one").await;
    let two = world.item("two").await;
    let mut model = world.provisioned_with(&wire, a).await;
    assert_eq!(model.rows.len(), 2);

    world.suspend(Scope::Replicas(&[a])).await;
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        (took.whole.len(), took.ended),
        (0, 1),
        "nothing sent whole: {took:?}"
    );
    assert_eq!(
        took.kept,
        BTreeSet::from([one.to_string(), two.to_string()])
    );
    assert_eq!(took.protocols, BTreeSet::from([envelope::KEPT]));
    assert_eq!(model.rows.len(), 2, "nothing swept");
    assert!(model.rejections.is_empty(), "{:?}", model.rejections);
    world.say(a, &mut model).await;
    assert_eq!(world.lifecycle(a).await, Lifecycle::Running);
    assert_eq!(world.fingerprinted(a).await, 2);
    let adopting: Option<String> =
        sqlx::query_scalar("SELECT adopting FROM sync.replicas WHERE replica_id = $1")
            .bind(a)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    assert_eq!(adopting, None, "an adoption is once");
}

/// What changed after the suspension's mark — in a transaction in flight
/// when it was taken, or after — goes whole and is applied; what did not,
/// as its key. A prune between the resume and the pass lets go of nothing
/// the adoption needs.
#[sqlx::test(migrations = false)]
async fn what_changed_since_a_suspension_goes_whole_and_is_applied(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    let one = world.item("one").await;
    let two = world.item("two").await;
    let three = world.item("three").await;
    let mut model = world.provisioned_with(&wire, a).await;

    let mut in_flight = world.pool.begin().await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'one in flight' WHERE id = $1")
        .bind(one)
        .execute(&mut *in_flight)
        .await
        .unwrap();
    world.suspend(Scope::Replicas(&[a])).await;
    in_flight.commit().await.unwrap();
    world.rename(two, "two after").await;
    world.pass(&wire).await;
    world.drain_others(&wire, a).await;
    world.resume(Scope::Replicas(&[a])).await;
    world.prune_all().await;
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        took.whole,
        BTreeSet::from(["one in flight".to_owned(), "two after".to_owned()])
    );
    assert_eq!(took.kept, BTreeSet::from([three.to_string()]));
    assert!(model.rejections.is_empty(), "{:?}", model.rejections);
    let names: BTreeSet<String> = model
        .rows
        .values()
        .map(|bytes| ItemRow::decode(bytes.as_slice()).unwrap().name)
        .collect();
    assert_eq!(
        names,
        BTreeSet::from([
            "one in flight".to_owned(),
            "two after".to_owned(),
            "three".to_owned()
        ])
    );
}

/// A replica held at a mark, made live, is adopted from it: what changed
/// after the mark — an edit in flight when it was taken among them — whole,
/// the rest as keys, applied over what it had.
#[sqlx::test(migrations = false)]
async fn a_replica_held_at_a_mark_is_adopted_from_it_once_live(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    let one = world.item("one").await;
    let two = world.item("two").await;
    let three = world.item("three").await;
    let mut in_flight = world.pool.begin().await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'one in flight' WHERE id = $1")
        .bind(one)
        .execute(&mut *in_flight)
        .await
        .unwrap();
    let mark = world.mark().await;
    in_flight.commit().await.unwrap();
    world.rename(two, "two after").await;
    world.hold(c, mark).await;
    // What it has, as of the mark, from elsewhere: a bulk load, say.
    let mut model = Model::default();
    for id in [one, two, three] {
        model.rows.insert(
            ("items".to_owned(), id.to_string()),
            b"as of the mark".to_vec(),
        );
    }
    world.live(c, true).await;
    world.pass(&wire).await;
    let took = world.took(&wire, c, &mut model);
    assert_eq!(
        took.whole,
        BTreeSet::from(["one in flight".to_owned(), "two after".to_owned()])
    );
    assert_eq!(took.kept, BTreeSet::from([three.to_string()]));
    assert_eq!(took.ended, 1);
    assert_eq!(model.rows.len(), 3);
    assert!(model.rejections.is_empty(), "{:?}", model.rejections);
    world.say(c, &mut model).await;
    assert_eq!(world.lifecycle(c).await, Lifecycle::Running);
    assert_eq!(world.fingerprinted(c).await, 3);
    assert_eq!(world.retained(c).await, None, "it retains nothing more");
}

/// A row kept that the replica does not hold is rejected, not held: the
/// server sets it aside, and its retry sends it whole. Then the replica
/// holds what the engine records, and its digests agree.
#[sqlx::test(migrations = false)]
async fn a_kept_row_the_replica_does_not_hold_is_rejected_and_arrives_whole_on_the_retry(
    pool: crate::DbPool,
) {
    let world = adopting_world(pool).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    let one = world.item("one").await;
    let lost = world.item("lost").await;
    let mark = world.mark().await;
    world.hold(c, mark).await;
    let mut model = Model::default();
    model
        .rows
        .insert(("items".to_owned(), one.to_string()), Vec::new());
    world.live(c, true).await;
    world.pass(&wire).await;
    let took = world.took(&wire, c, &mut model);
    assert_eq!(
        took.kept,
        BTreeSet::from([one.to_string(), lost.to_string()])
    );
    let row = ("items".to_owned(), lost.to_string());
    assert_eq!(model.rejections[&row].reason, "not held");
    world.say(c, &mut model).await;
    let set_aside: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sync.quarantine WHERE replica_id = $1 AND row_key = $2",
    )
    .bind(c)
    .bind(lost.to_string())
    .fetch_one(&world.pool)
    .await
    .unwrap();
    assert_eq!(set_aside, 1, "set aside for it");

    retry_quarantine(&mut world.pool.acquire().await.unwrap())
        .await
        .unwrap();
    world.pass(&wire).await;
    let took = world.took(&wire, c, &mut model);
    assert_eq!(took.whole, BTreeSet::from(["lost".to_owned()]));
    assert!(model.rejections.is_empty(), "{:?}", model.rejections);
    world.say(c, &mut model).await;
    assert_eq!(world.fingerprinted(c).await, 2);

    let digests = model.digests(&["items"]);
    crate::fixtures::file_apart(&world.pool, &world.codecs, &digests, c, &()).await;
    let differed = crate::fixtures::compare(&world.pool, &world.codecs, c).await;
    assert_eq!(differed, Some(Vec::new()), "its digests agree");
}

/// The digests of a replica adopted agree with what the engine records,
/// with nothing provisioned again.
#[sqlx::test(migrations = false)]
async fn digests_agree_after_an_adoption(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    let two = world.item("one").await;
    world.item("two").await;
    let mut model = world.provisioned_with(&wire, a).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.rename(two, "renamed").await;
    world.item("three").await;
    world.pass(&wire).await;
    world.drain_others(&wire, a).await;
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    world.took(&wire, a, &mut model);
    world.say(a, &mut model).await;
    let digests = model.digests(&["items"]);
    crate::fixtures::file_apart(&world.pool, &world.codecs, &digests, a, &()).await;
    let differed = crate::fixtures::compare(&world.pool, &world.codecs, a).await;
    assert_eq!(differed, Some(Vec::new()), "its digests agree");
    let resyncs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sync.notes WHERE kind = 'resync' AND replica_id = $1 \
           AND done_at IS NULL",
    )
    .bind(a)
    .fetch_one(&world.pool)
    .await
    .unwrap();
    assert_eq!(resyncs, 0);
}

/// A provisioning noted for a replica while it is suspended — what its
/// digests, a gap or an operator asked for — is no change of what it may
/// hold, and the pass that meets it sends nothing; but it is not lost: the
/// replica resumes from scratch.
#[sqlx::test(migrations = false)]
async fn a_provisioning_noted_while_suspended_resumes_from_scratch(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    world.item("one").await;
    world.item("two").await;
    let mut model = world.provisioned_with(&wire, a).await;
    world.suspend(Scope::Replicas(&[a])).await;
    let mut conn = world.pool.acquire().await.unwrap();
    note_resync(&mut conn, a, Some(world.partition))
        .await
        .unwrap();
    drop(conn);
    world.pass(&wire).await;
    assert_eq!(world.took(&wire, a, &mut model).ended, 0, "sent nothing");
    world.prune_all().await;
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        (took.whole.len(), took.kept.len(), took.ended),
        (2, 0, 1),
        "from scratch: {took:?}"
    );
}

/// A replica whose last upload spoke a protocol that cannot read kept rows
/// is provisioned from scratch, never sent a message it would wait on —
/// what it speaks is told by its first lane, in order, where it says what it
/// applied: an upload of a later protocol on another lane, or held back by
/// the transport, may be of a build it rolled back from since.
#[sqlx::test(migrations = false)]
async fn a_replica_of_an_earlier_protocol_resumes_from_scratch(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    world.item("one").await;
    let mut model = world.provisioned_with(&wire, a).await;
    let mut earlier = crate::fixtures::confirmation(&world.pool, a, world.last_sent(a).await).await;
    earlier.protocol = 1;
    crate::fixtures::file(&world.pool, &world.codecs, &earlier, a, &()).await;
    // The same said again in a later protocol — held back by the
    // transport, of the build it rolled back from — raises nothing.
    let mut held_back = earlier.clone();
    held_back.protocol = envelope::PROTOCOL;
    crate::fixtures::file(&world.pool, &world.codecs, &held_back, a, &()).await;
    let elsewhere = envelope::Up {
        protocol: envelope::PROTOCOL,
        ..envelope::Up::default()
    };
    crate::fixtures::file(&world.pool, &world.codecs, &elsewhere, a, &()).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        (took.whole.len(), took.kept.len()),
        (1, 0),
        "from scratch: {took:?}"
    );
}

/// Whether a note was planned for a suspended replica before its mark is
/// told by the passes, never by the clock: a note planned after the
/// suspension is kept for it — and sent whole on its resume — though its
/// clock says before; one planned before is let go of, though its clock
/// says after.
#[sqlx::test(migrations = false)]
async fn what_was_planned_before_a_suspension_is_told_by_the_passes_not_the_clock(
    pool: crate::DbPool,
) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    let early = world.item("early").await;
    let mut model = world.provisioned_with(&wire, a).await;
    world.item("late").await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    world.drain_others(&wire, a).await;
    // The clock set back and forth: the late note dated before the mark,
    // the early one after it.
    for sql in [
        "UPDATE sync.marks SET taken_at = now() - interval '1 hour'",
        "UPDATE sync.notes SET done_at = now() - interval '2 hours' WHERE kind = 'row'",
    ] {
        sqlx::query(sql).execute(&world.pool).await.unwrap();
    }
    sqlx::query(
        "UPDATE sync.notes SET done_at = now() - interval '30 minutes' \
          WHERE kind = 'row' AND row_key = $1",
    )
    .bind(early.to_string())
    .execute(&world.pool)
    .await
    .unwrap();
    world.prune_all().await;
    let left: Vec<String> =
        sqlx::query_scalar("SELECT row_key FROM sync.notes WHERE kind = 'row' ORDER BY id")
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(left.len(), 1, "only the late one kept: {left:?}");
    assert_ne!(left[0], early.to_string());
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(took.whole, BTreeSet::from(["late".to_owned()]));
    assert_eq!(took.kept, BTreeSet::from([early.to_string()]));
}

/// The model of a replica that applies through another system's services,
/// adopting what that system has (Appendix B), takes each row kept it does
/// not hold by its identity, and applies every row sent whole — while a
/// stock replica rejects the kept rows it lacks.
#[sqlx::test(migrations = false)]
async fn a_replica_adopting_takes_rows_kept_by_their_identity(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    let one = world.item("one").await;
    let mark = world.mark().await;
    let two = world.item("two").await;
    world.hold(c, mark).await;
    world.live(c, true).await;
    world.pass(&wire).await;
    let mut adopting = Model::adopting();
    let took = world.took(&wire, c, &mut adopting);
    assert_eq!(took.kept, BTreeSet::from([one.to_string()]));
    assert_eq!(took.whole, BTreeSet::from(["two".to_owned()]));
    assert!(adopting.rejections.is_empty());
    assert_eq!(
        adopting.rows.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            ("items".to_owned(), one.to_string()),
            ("items".to_owned(), two.to_string())
        ])
    );
}

/// A provisioning asked for after an adoption was decided — by an
/// operator, digests that disagree, a declaration changed — and before the
/// pass that carries it out is from scratch: the adoption does not absorb
/// it.
#[sqlx::test(migrations = false)]
async fn a_provisioning_asked_for_after_a_resume_is_from_scratch(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    world.item("one").await;
    world.item("two").await;
    let mut model = world.provisioned_with(&wire, a).await;
    world.suspend(Scope::Replicas(&[a])).await;
    world.resume(Scope::Replicas(&[a])).await;
    let mut conn = world.pool.acquire().await.unwrap();
    note_resync(&mut conn, a, Some(world.partition))
        .await
        .unwrap();
    drop(conn);
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        (took.whole.len(), took.kept.len(), took.ended),
        (2, 0, 1),
        "from scratch: {took:?}"
    );
    let adopting: Option<String> =
        sqlx::query_scalar("SELECT adopting FROM sync.replicas WHERE replica_id = $1")
            .bind(a)
            .fetch_one(&world.pool)
            .await
            .unwrap();
    assert_eq!(adopting, None);
}

/// A customer of a group: it reaches the replicas the group is given to.
#[derive(sqlx::FromRow, Clone, Debug, serde::Serialize, serde::Deserialize, crate::Row)]
#[row(
    table = "g_customers",
    schema = "fixture",
    mirror = "catalog",
    sync = "grouped(members = g_list_members, assigned = g_replica_lists)"
)]
struct Grouped {
    id: Uuid,
    partition_id: Uuid,
    name: String,
}

fn grouped_by_key(_: &Grouped) -> Identity {
    Identity::Key
}

const GROUPS: &str = "
CREATE TABLE fixture.g_customers (id UUID PRIMARY KEY, partition_id UUID NOT NULL, name TEXT NOT NULL);
CREATE TABLE fixture.g_lists (id UUID PRIMARY KEY, partition_id UUID NOT NULL);
CREATE TABLE fixture.g_list_members (
    list_id UUID NOT NULL REFERENCES fixture.g_lists (id) ON DELETE CASCADE,
    customer_id UUID NOT NULL REFERENCES fixture.g_customers (id),
    partition_id UUID NOT NULL, PRIMARY KEY (list_id, customer_id));
CREATE TABLE fixture.g_replica_lists (
    list_id UUID NOT NULL REFERENCES fixture.g_lists (id) ON DELETE CASCADE,
    replica_id UUID NOT NULL REFERENCES fixture.t_replicas (id),
    partition_id UUID NOT NULL, PRIMARY KEY (list_id, replica_id));
";

/// A replica held at a mark had the rows of a grouped table its groups held
/// then: once a group's members, or the groups given to it, changed after
/// the mark, a row that came into its reach without a change of its own is
/// one it never had — the table goes whole, and a replica that adopts what
/// another system has adopts none of it on trust.
#[sqlx::test(migrations = false)]
async fn a_table_whose_reach_changed_after_the_mark_goes_whole(pool: crate::DbPool) {
    let (replicas, partition) = founded(&pool, GROUPS).await;
    let codecs = vec![Codec::json::<Grouped>(None).identity(grouped_by_key)];
    let world = provisioned(pool, codecs, replicas, partition).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    let (list, member, joins) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    for sql in [
        "INSERT INTO fixture.g_lists VALUES ($1, $4)",
        "INSERT INTO fixture.g_customers VALUES ($2, $4, 'member'), ($3, $4, 'joins')",
        "INSERT INTO fixture.g_list_members VALUES ($1, $2, $4)",
        "INSERT INTO fixture.g_replica_lists VALUES ($1, $5, $4)",
    ] {
        sqlx::query(sql)
            .bind(list)
            .bind(member)
            .bind(joins)
            .bind(world.partition)
            .bind(c)
            .execute(&world.pool)
            .await
            .unwrap();
    }
    let mark = world.mark().await;
    sqlx::query("INSERT INTO fixture.g_list_members VALUES ($1, $2, $3)")
        .bind(list)
        .bind(joins)
        .bind(world.partition)
        .execute(&world.pool)
        .await
        .unwrap();
    world.hold(c, mark).await;
    world.live(c, true).await;
    world.pass(&wire).await;
    let mut adopting = Model::adopting();
    let took = world.took(&wire, c, &mut adopting);
    assert_eq!(
        (took.kept.len(), took.whole_keys.clone()),
        (0, BTreeSet::from([member.to_string(), joins.to_string()])),
        "{took:?}"
    );
}

/// An identity larger than any message may carry is not sent: the row goes
/// whole, as one that fits a message.
#[sqlx::test(migrations = false)]
async fn an_identity_no_message_could_carry_goes_whole(pool: crate::DbPool) {
    fn huge(_: &Item) -> Identity {
        Identity::Columns(vec![b'x'; 2 << 20])
    }
    let (replicas, partition) = founded(&pool, "").await;
    let codecs = vec![Codec::new::<Item, ItemRow>(to_wire, from_wire, None).identity(huge)];
    let world = provisioned(pool, codecs, replicas, partition).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    world.item("one").await;
    let mark = world.mark().await;
    world.hold(c, mark).await;
    world.live(c, true).await;
    world.pass(&wire).await;
    let took = world.took(&wire, c, &mut Model::adopting());
    assert_eq!(
        (took.whole, took.kept.len()),
        (BTreeSet::from(["one".to_owned()]), 0)
    );
}

/// A replica resumed while it had left messages unconfirmed is not healed
/// out of its adoption: the heal finds its provisioning pending, as it
/// finds any, and the adoption sends whole what it did not confirm.
#[sqlx::test(migrations = false)]
async fn a_replica_to_be_adopted_is_not_healed_from_scratch(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    let one = world.item("one").await;
    let mut model = world.provisioned_with(&wire, a).await;
    // Sent, taken by the transport, never confirmed.
    world.item("unconfirmed").await;
    world.pass(&wire).await;
    world.drain_others(&wire, a).await;
    while wire.next(a).is_some() {
        wire.acknowledge(a);
    }
    world.suspend(Scope::Replicas(&[a])).await;
    world.resume(Scope::Replicas(&[a])).await;
    sqlx::query(
        "UPDATE sync.replicas SET last_sent_at = now() - interval '1 day', \
                applied_at = now() - interval '1 day' WHERE replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    let mut conn = world.pool.acquire().await.unwrap();
    crate::relay::heal(&mut conn, &world.engine, Duration::from_secs(1))
        .await
        .unwrap();
    drop(conn);
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        (took.whole, took.kept),
        (
            BTreeSet::from(["unconfirmed".to_owned()]),
            BTreeSet::from([one.to_string()])
        )
    );
}

/// A replica held at a mark that says, before it applied anything, that it
/// speaks a protocol that cannot read kept rows is provisioned from scratch
/// once live: it is never sent a message it would wait on.
#[sqlx::test(migrations = false)]
async fn a_held_replica_of_an_earlier_protocol_is_provisioned_from_scratch(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    world.item("one").await;
    let mark = world.mark().await;
    world.hold(c, mark).await;
    let earlier = envelope::Up {
        protocol: 1,
        ..envelope::Up::default()
    };
    crate::fixtures::file(&world.pool, &world.codecs, &earlier, c, &()).await;
    world.live(c, true).await;
    world.pass(&wire).await;
    let took = world.took(&wire, c, &mut Model::default());
    assert_eq!(
        (took.whole.len(), took.kept.len()),
        (1, 0),
        "from scratch: {took:?}"
    );
}

/// A replica held at a mark before a bulk load of its partition it is not
/// held by lacks what the load wrote unnoted: made live, it is adopted, and
/// every row of the partition of a table the load wrote goes whole — none
/// kept that it lacks, or has as it was. One the load is held by keeps
/// them: it has them.
#[sqlx::test(migrations = false)]
async fn a_replica_held_before_a_load_it_lacks_is_sent_what_the_load_wrote_whole(
    pool: crate::DbPool,
) {
    let world = adopting_world(pool).await;
    let wire = Wire::new(0);
    let [lacks, has] = [world.newcomer().await, world.newcomer().await];
    let one = world.item("one").await;
    let mark = world.mark().await;
    world.hold(lacks, mark).await;
    let load = world.begin_load(world.partition, &[has]).await;
    let mut tx = world.pool.begin().await.unwrap();
    load.enlist(&mut tx).await.unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'one, loaded' WHERE id = $1")
        .bind(one)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let loaded = world
        .write_items(Some(load), world.partition, &["loaded"])
        .await[0];
    world.finish_load(load).await;
    world.pass(&wire).await;
    world.drain_others(&wire, Uuid::nil()).await;

    for replica in [lacks, has] {
        world.live(replica, true).await;
    }
    world.pass(&wire).await;
    // As of the mark, and with what the load wrote.
    let mut models = [Model::default(), Model::default()];
    models[0].rows.insert(
        ("items".to_owned(), one.to_string()),
        b"as of the mark".to_vec(),
    );
    for id in [one, loaded] {
        models[1]
            .rows
            .insert(("items".to_owned(), id.to_string()), b"as loaded".to_vec());
    }
    let took = world.took(&wire, lacks, &mut models[0]);
    assert_eq!(
        (took.whole.clone(), took.kept.len()),
        (
            BTreeSet::from(["one, loaded".to_owned(), "loaded".to_owned()]),
            0
        ),
        "{took:?}"
    );
    assert!(
        models[0].rejections.is_empty(),
        "{:?}",
        models[0].rejections
    );
    let took = world.took(&wire, has, &mut models[1]);
    assert_eq!(
        (took.whole.len(), took.kept.clone()),
        (0, BTreeSet::from([one.to_string(), loaded.to_string()])),
        "{took:?}"
    );
}

/// Rows sent to a replica that reads their table under another mapping
/// than the one declared are lagged — to go again once it reads the one
/// declared. Adopted, such a row goes whole, not kept; and every row the
/// adoption records, kept or whole, is recorded lagged as one sent whole
/// to that replica is.
#[sqlx::test(migrations = false)]
async fn an_adoption_keeps_no_row_lagged_and_records_each_as_lagged_as_sent(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let [a, _] = world.replicas;
    let wire = Wire::new(0);
    let lagged = world.item("lagged").await;
    let renamed = world.item("renamed").await;
    let kept = world.item("kept").await;
    let mut model = world.provisioned_with(&wire, a).await;
    sqlx::query(
        "INSERT INTO sync.accepted (replica_id, relation, version) VALUES ($1, 'items', 'old')",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sync.held SET lagged = (row_key = $2) WHERE replica_id = $1")
        .bind(a)
        .bind(lagged.to_string())
        .execute(&world.pool)
        .await
        .unwrap();
    world.suspend(Scope::Replicas(&[a])).await;
    world.rename(renamed, "renamed after").await;
    world.pass(&wire).await;
    world.drain_others(&wire, a).await;
    world.resume(Scope::Replicas(&[a])).await;
    world.pass(&wire).await;
    let took = world.took(&wire, a, &mut model);
    assert_eq!(
        took.whole,
        BTreeSet::from(["lagged".to_owned(), "renamed after".to_owned()])
    );
    assert_eq!(took.kept, BTreeSet::from([kept.to_string()]));
    let marks: Vec<Option<bool>> =
        sqlx::query_scalar("SELECT lagged FROM sync.held WHERE replica_id = $1")
            .bind(a)
            .fetch_all(&world.pool)
            .await
            .unwrap();
    assert_eq!(marks, [Some(true); 3], "as any row sent it");
}

/// A table written otherwise after the mark a replica is held at — a
/// refresh noted — goes whole to it: what it has was encoded before.
#[sqlx::test(migrations = false)]
async fn a_table_refreshed_after_the_mark_goes_whole(pool: crate::DbPool) {
    let world = adopting_world(pool).await;
    let wire = Wire::new(0);
    let c = world.newcomer().await;
    let one = world.item("one").await;
    let mark = world.mark().await;
    world.hold(c, mark).await;
    let [a, _] = world.replicas;
    sqlx::query(
        "INSERT INTO sync.notes (kind, relation, audience) \
         SELECT 'refresh', 'items', audience FROM sync.replicas WHERE replica_id = $1",
    )
    .bind(a)
    .execute(&world.pool)
    .await
    .unwrap();
    let mut model = Model::default();
    model.rows.insert(
        ("items".to_owned(), one.to_string()),
        b"as of the mark".to_vec(),
    );
    world.live(c, true).await;
    world.pass(&wire).await;
    let took = world.took(&wire, c, &mut model);
    assert_eq!(
        (took.whole.clone(), took.kept.len()),
        (BTreeSet::from(["one".to_owned()]), 0),
        "{took:?}"
    );
}

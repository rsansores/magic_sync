//! The test kit against a server: its replica is provisioned and follows
//! every change as the protocol says one does, its uploads are filed and
//! answered, and what it says it holds back is what the server shows.

use super::*;
use crate::fixtures::records::ReadingRow;
use crate::row::KeyPart;
use crate::status::{Page, Scope};
use crate::testkit::{carried, notes, Capture, Replica, Upload};

async fn server(pool: &PgPool, capture: &Capture) -> Server<Anyone, Capture> {
    Server::new(
        pool.clone(),
        vec![crate::plan::Audience::new("test", REPLICAS, codecs())],
        capture.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server")
}

/// The names of the items `replica` holds.
fn names(replica: &Replica) -> Vec<String> {
    let mut names: Vec<String> = replica
        .rows::<ItemRow>("items")
        .unwrap()
        .into_values()
        .map(|row| row.name)
        .collect();
    names.sort();
    names
}

#[sqlx::test(migrations = false)]
async fn a_replica_of_the_test_kit_is_provisioned_and_follows_each_change(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    item(&pool, partition, "one").await;
    item(&pool, partition, "two").await;
    let capture = Capture::default();
    let server = server(&pool, &capture).await;
    let mut replica = Replica::new(a);

    let sent = replica.sync(&server, &capture).await.unwrap();
    assert!(carried(&sent).snapshot, "provisioned by a snapshot");
    assert!(sent.iter().all(|s| s.audience == "test" && s.replica == a));
    assert_eq!(names(&replica), ["one", "two"]);
    assert!(replica.kept("items").is_empty(), "nothing adopted");
    assert_eq!(replica.tables(), ["items"]);
    assert!(
        !capture.take(b).is_empty(),
        "the other replica's messages stay for it"
    );

    let one: Uuid = sqlx::query_scalar("SELECT id FROM fixture.items WHERE name = 'one'")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE fixture.items SET name = 'uno' WHERE id = $1")
        .bind(one)
        .execute(&pool)
        .await
        .unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let noted: Vec<_> = notes(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.kind == "row" && !n.done)
        .map(|n| (n.table, n.key, n.parked))
        .collect();
    assert_eq!(
        noted,
        [(Some("items".to_owned()), Some(one.to_string()), false)],
        "the change, noted and not planned yet"
    );
    let sent = replica.sync(&server, &capture).await.unwrap();
    assert!(
        notes(&mut conn).await.unwrap().iter().all(|n| n.done),
        "every note planned"
    );
    let change = carried(&sent);
    assert!(!change.snapshot, "a change, not a snapshot");
    assert_eq!(change.upserts, [("items".to_owned(), one.to_string())]);
    assert_eq!(names(&replica), ["two", "uno"]);

    sqlx::query("DELETE FROM fixture.items WHERE id = $1")
        .bind(one)
        .execute(&pool)
        .await
        .unwrap();
    let sent = replica.sync(&server, &capture).await.unwrap();
    assert_eq!(
        carried(&sent).deletes,
        [("items".to_owned(), one.to_string())]
    );
    assert_eq!(names(&replica), ["two"]);

    assert!(
        replica.sync(&server, &capture).await.unwrap().is_empty(),
        "nothing more to send"
    );
    let mut conn = pool.acquire().await.unwrap();
    let progress = server
        .engine()
        .progress(&mut conn, Scope::Replicas(&[a]))
        .await
        .unwrap();
    let held = &progress.replicas[0];
    assert_eq!(held.replica, a);
    assert!(
        held.tables.iter().all(|t| t.should == t.up_to_date()),
        "the server records it holding what it should: {held:?}"
    );
    let digest = replica.digest("items");
    assert_eq!(digest.count, 1);
    let mut up = replica.confirmation();
    up.digests = vec![digest];
    server
        .receive(a, &prost::Message::encode_to_vec(&up))
        .await
        .unwrap();
    server.compare_now().await.unwrap();
    assert!(
        replica.sync(&server, &capture).await.unwrap().is_empty(),
        "its digest is what the server records: it is not provisioned again"
    );

    // Another, whose digest is off: provisioned again.
    let mut other = Replica::new(b);
    other.sync(&server, &capture).await.unwrap();
    let mut wrong = other.digest("items");
    wrong.count += 1;
    let mut up = other.confirmation();
    up.digests = vec![wrong];
    server
        .receive(b, &prost::Message::encode_to_vec(&up))
        .await
        .unwrap();
    server.compare_now().await.unwrap();
    let sent = other.sync(&server, &capture).await.unwrap();
    assert!(carried(&sent).snapshot, "a digest off: provisioned again");
    assert_eq!(names(&other), ["two"]);
}

#[sqlx::test(migrations = false)]
async fn an_upload_of_the_test_kit_is_filed_and_what_it_holds_back_shown(pool: PgPool) {
    let (_, [a, b]) = world(&pool).await;
    let capture = Capture::default();
    let server = server(&pool, &capture).await;
    Replica::new(a).sync(&server, &capture).await.unwrap();
    let id = Uuid::now_v7();
    let row = ReadingRow {
        id: id.to_string(),
        replica_id: a.to_string(),
        value: "seven".to_owned(),
    };
    let upload = Upload::new()
        .rows(
            "readings",
            [(vec![KeyPart::Uuid(id)], prost::Message::encode_to_vec(&row))],
        )
        .holding("readings", 3, Some(Duration::from_secs(3600)));
    let up = upload.clone().message();
    assert_eq!(up.uploads.len(), 1);
    assert!((1..=i64::MAX as u64).contains(&up.uploads[0]));
    assert_eq!(up.protocol, crate::envelope::PROTOCOL);

    let filed = server.receive(a, &upload.encoded()).await.unwrap();
    assert_eq!(filed.len(), 1);
    assert_eq!(filed[0].table, "readings");
    assert_eq!(filed[0].written, [vec![KeyPart::Uuid(id)]]);
    let value: String = sqlx::query_scalar("SELECT value FROM fixture.readings WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(value, "seven");
    let answers: Vec<u64> = capture
        .take(a)
        .iter()
        .filter_map(|s| {
            match crate::envelope::ToReplica::decode(s.message.as_slice())
                .ok()?
                .body?
            {
                Body::Filed(filed) => Some(filed.uploads),
                _ => None,
            }
        })
        .flatten()
        .collect();
    assert_eq!(answers, up.uploads, "the upload answered");

    let mut conn = pool.acquire().await.unwrap();
    let only = [a];
    let replicas = server
        .engine()
        .listing(&mut conn, Scope::Replicas(&only), None, Page::new(0, 1))
        .await
        .unwrap()
        .replicas;
    let backlog = replicas.first[0]
        .backlog
        .as_ref()
        .expect("what it holds back");
    assert_eq!(backlog.tables.len(), 1);
    assert_eq!(backlog.tables[0].progress.table, "readings");
    assert_eq!(backlog.tables[0].progress.unsent, 3);
    assert!(backlog.tables[0].progress.oldest_at.is_some());
    assert!(backlog.tables[0].waits, "an hour old");
    let alone = crate::status::backlog_of(&mut conn, a).await.unwrap();
    assert_eq!(
        serde_json::to_value(&alone).unwrap(),
        serde_json::to_value(Some(backlog)).unwrap(),
        "read alone, as the listing reads it"
    );
    assert!(crate::status::backlog_of(&mut conn, b)
        .await
        .unwrap()
        .is_none());
    assert!(crate::status::backlog_of(&mut conn, Uuid::now_v7())
        .await
        .unwrap()
        .is_none());

    server
        .receive(a, &Upload::new().holding_nothing().encoded())
        .await
        .unwrap();
    let replicas = server
        .engine()
        .listing(&mut conn, Scope::Replicas(&only), None, Page::new(0, 1))
        .await
        .unwrap()
        .replicas;
    let backlog = replicas.first[0].backlog.as_ref().unwrap();
    assert!(backlog.tables.is_empty(), "it holds nothing back");
}

#[sqlx::test(migrations = false)]
async fn the_capture_keeps_every_message_until_it_is_taken(pool: PgPool) {
    let (partition, [a, b]) = world(&pool).await;
    item(&pool, partition, "one").await;
    let capture = Capture::default();
    let server = server(&pool, &capture).await;
    server.pass_now().await.unwrap();
    let all = capture.take_all();
    let to: BTreeSet<Uuid> = all.iter().map(|s| s.replica).collect();
    assert_eq!(to, BTreeSet::from([a, b]));
    let ids: BTreeSet<&str> = all.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids.len(), all.len(), "each message its own id");
    assert!(capture.take_all().is_empty() && capture.take(a).is_empty());
}

#[sqlx::test(migrations = false)]
async fn a_replica_of_the_test_kit_says_the_versions_its_audience_declares(pool: PgPool) {
    let (partition, [a, _]) = world(&pool).await;
    item(&pool, partition, "one").await;
    let capture = Capture::default();
    let audience = crate::plan::Audience::new(
        "test",
        REPLICAS,
        codecs()
            .into_iter()
            .map(|codec| {
                if codec.table() == "items" {
                    codec.version("2")
                } else {
                    codec
                }
            })
            .collect(),
    );
    let declared: Vec<(&'static str, &'static str)> = audience
        .codecs()
        .iter()
        .map(|codec| (codec.table(), codec.declared_version()))
        .collect();
    assert!(declared.contains(&("items", "2")));
    assert!(declared.iter().all(|&(t, v)| t == "items" || v.is_empty()));
    let server = Server::new(
        pool.clone(),
        vec![audience],
        capture.clone(),
        Anyone::new(pool.clone()),
        settings(),
    )
    .await
    .expect("the server");
    let mut replica = Replica::new(a);
    replica.sync(&server, &capture).await.unwrap();
    let only = [a];
    let lagging = |server: &Server<Anyone, Capture>| {
        let pool = pool.clone();
        let engine = server.engine().clone();
        async move {
            let mut conn = pool.acquire().await.unwrap();
            engine
                .listing(&mut conn, Scope::Replicas(&only), None, Page::new(0, 1))
                .await
                .unwrap()
                .replicas
                .first[0]
                .lagging
                .iter()
                .map(|l| (l.table.clone(), l.declared.clone(), l.said.clone()))
                .collect::<Vec<_>>()
        }
    };
    replica.says_versions([("items", "1")]);
    server
        .receive(a, &prost::Message::encode_to_vec(&replica.confirmation()))
        .await
        .unwrap();
    assert_eq!(
        lagging(&server).await,
        [("items".to_owned(), "2".to_owned(), Some("1".to_owned()))]
    );

    replica.says_versions(declared);
    server
        .receive(a, &prost::Message::encode_to_vec(&replica.confirmation()))
        .await
        .unwrap();
    assert!(
        lagging(&server).await.is_empty(),
        "it maps what is declared"
    );
}

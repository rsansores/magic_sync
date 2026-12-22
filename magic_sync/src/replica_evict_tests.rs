//! A replica forgetting rows of its own history: only as a policy the host
//! declared allows — rows the server filed a while ago, or any row of a
//! table that may lose some, oldest first — each counted, none sent as a
//! delete, none left a note of, and nothing a host deletes of its own
//! history that the server has not filed.

use super::*;
use crate::replica::{Evict, Evictions, Lost, OnLost, Pressure, Room};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A fix of a position, which may point at an item; a mark of a fix; both
/// history. Pins are the host's own, pointing at fixes.
const FIXES: &str = "
CREATE TABLE fixes (id BLOB PRIMARY KEY NOT NULL, item_id BLOB REFERENCES items (id),
    taken_at TEXT NOT NULL);
CREATE TABLE marks (id BLOB PRIMARY KEY NOT NULL, fix_id BLOB NOT NULL REFERENCES fixes (id));
CREATE INDEX marks_fix ON marks (fix_id);
CREATE TABLE pins (id INTEGER PRIMARY KEY, fix_id BLOB NOT NULL REFERENCES fixes (id));
CREATE TABLE ticks (id INTEGER PRIMARY KEY NOT NULL, n INTEGER NOT NULL);
CREATE TABLE losses (id INTEGER PRIMARY KEY, relation TEXT NOT NULL, rows INTEGER NOT NULL,
    from_at TEXT NOT NULL, to_at TEXT NOT NULL);
";

#[derive(
    sqlx::FromRow, Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, crate::Row,
)]
#[row(table = "fixes", schema = "fixture", mirror = "record")]
struct Fix {
    id: Uuid,
    item_id: Option<Uuid>,
    taken_at: chrono::DateTime<Utc>,
}

#[derive(
    sqlx::FromRow, Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, crate::Row,
)]
#[row(table = "marks", schema = "fixture", mirror = "record")]
struct Mark {
    id: Uuid,
    fix_id: Uuid,
}

#[derive(
    sqlx::FromRow, Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, crate::Row,
)]
#[row(table = "ticks", schema = "fixture", mirror = "record")]
struct Tick {
    id: i64,
    n: i64,
}

fn fix_codecs() -> Vec<Codec<()>> {
    let mut codecs = codecs();
    codecs.push(Codec::json::<Fix>(None));
    codecs.push(Codec::json::<Mark>(None));
    codecs.push(Codec::json::<Tick>(None));
    codecs
}

/// A replica holding fixes, swept by `evict`.
async fn evicting(pool: SqlitePool, evict: Evictions) -> World {
    let settings = Settings {
        evict,
        ..Settings::default()
    };
    world_of(pool, &format!("{TABLES}{FIXES}"), settings, fix_codecs()).await
}

impl World {
    async fn fix(&self, id: Uuid, taken_at: chrono::DateTime<Utc>) {
        sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, $2)")
            .bind(id)
            .bind(taken_at)
            .execute(&self.pool)
            .await
            .unwrap();
    }

    async fn fixes(&self, n: usize) -> Vec<Uuid> {
        let mut ids = Vec::new();
        for _ in 0..n {
            let id = Uuid::now_v7();
            self.fix(id, Utc::now()).await;
            ids.push(id);
        }
        ids
    }

    async fn mark(&self, fix: Uuid) -> Uuid {
        let id = Uuid::now_v7();
        sqlx::query("INSERT INTO marks (id, fix_id) VALUES ($1, $2)")
            .bind(id)
            .bind(fix)
            .execute(&self.pool)
            .await
            .unwrap();
        id
    }

    /// Everything noted goes up, and the server files it.
    async fn file_all(&self) {
        while let Some(up) = self.up(0, false).await {
            if up.uploads.is_empty() {
                break;
            }
            self.receive(
                &Body::Filed(Filed {
                    uploads: up.uploads,
                })
                .encoded(),
            )
            .await;
        }
        assert_eq!(self.count("SELECT count(*) FROM sync_notes").await, 0);
    }

    async fn ids_of(&self, sql: &str) -> BTreeSet<Uuid> {
        sqlx::query_scalar(sql)
            .fetch_all(&self.pool)
            .await
            .expect(sql)
            .into_iter()
            .collect()
    }

    async fn noted_fixes(&self) -> BTreeSet<Uuid> {
        self.ids_of(
            "SELECT id FROM fixes t WHERE EXISTS (SELECT 1 FROM sync_notes n \
              WHERE n.relation = 'fixes' AND n.row_key = lower(substr(hex(t.id), 1, 8) || '-' || \
                substr(hex(t.id), 9, 4) || '-' || substr(hex(t.id), 13, 4) || '-' || \
                substr(hex(t.id), 17, 4) || '-' || substr(hex(t.id), 21)))",
        )
        .await
    }

    /// Notes of a row the table no longer holds.
    async fn orphan_notes(&self) -> i64 {
        self.count(
            "SELECT count(*) FROM sync_notes n WHERE n.relation IN ('fixes', 'marks', 'events') \
               AND NOT EXISTS (SELECT 1 FROM fixes t WHERE n.relation = 'fixes' AND n.row_key = \
                    lower(substr(hex(t.id), 1, 8) || '-' || substr(hex(t.id), 9, 4) || '-' || \
                    substr(hex(t.id), 13, 4) || '-' || substr(hex(t.id), 17, 4) || '-' || \
                    substr(hex(t.id), 21))) \
               AND NOT EXISTS (SELECT 1 FROM marks t WHERE n.relation = 'marks' AND n.row_key = \
                    lower(substr(hex(t.id), 1, 8) || '-' || substr(hex(t.id), 9, 4) || '-' || \
                    substr(hex(t.id), 13, 4) || '-' || substr(hex(t.id), 17, 4) || '-' || \
                    substr(hex(t.id), 21))) \
               AND NOT EXISTS (SELECT 1 FROM events t WHERE n.relation = 'events' AND n.row_key = \
                    lower(substr(hex(t.id), 1, 8) || '-' || substr(hex(t.id), 9, 4) || '-' || \
                    substr(hex(t.id), 13, 4) || '-' || substr(hex(t.id), 17, 4) || '-' || \
                    substr(hex(t.id), 21)))",
        )
        .await
    }

    async fn evicted_of(&self, table: &str) -> (i64, i64, i64, i64) {
        sqlx::query_as(
            "SELECT filed, unfiled, unreported, over FROM sync_evicted WHERE relation = $1",
        )
        .bind(table)
        .fetch_optional(&self.pool)
        .await
        .unwrap()
        .unwrap_or_default()
    }
}

fn filed_only() -> Room {
    Room::Filed {
        min_filed_age: Duration::ZERO,
    }
}

/// The host's record of what was lost: written in the engine's transaction,
/// or refused while `failing`.
#[derive(Clone, Default)]
struct Ledger {
    told: Arc<Mutex<Vec<Lost>>>,
    failing: Arc<std::sync::atomic::AtomicBool>,
}

impl OnLost for Ledger {
    async fn lost(&self, conn: &mut Conn, lost: Lost) -> Result<(), Error> {
        sqlx::query("INSERT INTO losses (relation, rows, from_at, to_at) VALUES ($1, $2, $3, $4)")
            .bind(&lost.table)
            .bind(i64::try_from(lost.rows).unwrap())
            .bind(lost.from)
            .bind(lost.to)
            .execute(&mut *conn)
            .await?;
        if self.failing.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(Error::Misuse("the host's ledger is closed".into()));
        }
        self.told.lock().unwrap().push(lost);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The triggers.

/// History is deleted only as the server filed it, or as the engine
/// forgets it — and never leaves a note behind. Setting a replica up, the
/// host deletes freely, and the note goes with the row.
#[sqlx::test(migrations = false)]
async fn history_the_server_has_not_filed_is_not_deleted(pool: SqlitePool) {
    let pool = settled(pool).await;
    sqlx::raw_sql(&format!("{TABLES}{FIXES}"))
        .execute(&pool)
        .await
        .unwrap();
    install(&mut pool.acquire().await.unwrap(), &fix_codecs())
        .await
        .unwrap();
    // Not identified yet: the host sets it up.
    let [early] = ids();
    sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, '2026-01-01T00:00:00Z')")
        .bind(early)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql("DELETE FROM fixes")
        .execute(&pool)
        .await
        .unwrap();
    let notes = "SELECT count(*) FROM sync_notes";
    let count = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(count(notes).await, 0, "set up, deleted with its note");
    // Identified, it refuses.
    sqlx::query("INSERT INTO sync_replica (id, replica) VALUES (1, $1)")
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, '2026-01-01T00:00:00Z')")
        .bind(early)
        .execute(&pool)
        .await
        .unwrap();
    let refused = sqlx::raw_sql("DELETE FROM fixes")
        .execute(&pool)
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("`fixes` is history"),
        "{refused}"
    );
    // An `INSERT OR REPLACE` over it is a delete too.
    let replaced = sqlx::query(
        "INSERT OR REPLACE INTO fixes (id, taken_at) VALUES ($1, '2026-02-01T00:00:00Z')",
    )
    .bind(early)
    .execute(&pool)
    .await;
    assert!(replaced.is_err(), "{replaced:?}");
    assert_eq!(count(notes).await, 1);
    // But for the engine, forgetting it in a transaction of its own.
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO sync_evicting (id) VALUES (1); DELETE FROM fixes; DELETE FROM sync_evicting",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(notes).await, 0, "forgotten with its note");
    assert_eq!(count("SELECT count(*) FROM sync_evicting").await, 0);
    // A table keyed by its replica sends its deletes, as before.
    let me: Uuid = sqlx::query_scalar("SELECT replica FROM sync_replica")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO readings (replica_id, id, value, at) VALUES ($1, $2, 1, 1)")
        .bind(me)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql("DELETE FROM readings")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(count(notes).await, 1, "the delete, noted to go up");
}

/// A replica of an earlier build left notes of history rows its host
/// deleted: they are forgotten once, as an upload would, but a note whose
/// key cannot be read or of a table this build does not know stays — and
/// the row of a note that stays is still there to go.
#[sqlx::test(migrations = false)]
async fn notes_left_of_history_deleted_before_are_forgotten_once(pool: SqlitePool) {
    let w = evicting(pool, Evictions::new()).await;
    let [kept] = ids();
    w.fix(kept, Utc::now()).await;
    let gone = Uuid::now_v7();
    sqlx::raw_sql(&format!(
        "INSERT INTO sync_notes (relation, row_key) VALUES ('fixes', '{gone}'), \
           ('fixes', 'not a key'), ('later', '{gone}'); \
         DELETE FROM sync_orphans_cleared;"
    ))
    .execute(&w.pool)
    .await
    .unwrap();
    let again = Replica::new(
        w.pool.clone(),
        fix_codecs(),
        w.me,
        Uplinked::default(),
        Settings::default(),
    )
    .await
    .unwrap();
    drop(again);
    assert_eq!(
        w.texts("SELECT relation || ' ' || row_key FROM sync_notes ORDER BY id")
            .await,
        [
            format!("fixes {kept}"),
            "fixes not a key".to_owned(),
            format!("later {gone}")
        ]
    );
    assert_eq!(
        w.count("SELECT count(*) FROM sync_orphans_cleared").await,
        1
    );
    // Once: a note written by hand since stays for the upload to judge.
    sqlx::raw_sql(&format!(
        "INSERT INTO sync_notes (relation, row_key) VALUES ('fixes', '{}')",
        Uuid::now_v7()
    ))
    .execute(&w.pool)
    .await
    .unwrap();
    drop(
        Replica::new(
            w.pool.clone(),
            fix_codecs(),
            w.me,
            Uplinked::default(),
            Settings::default(),
        )
        .await
        .unwrap(),
    );
    assert_eq!(w.count("SELECT count(*) FROM sync_notes").await, 4);
}

// ---------------------------------------------------------------------------
// What a replica refuses to forget.

/// Every policy a replica cannot keep is refused as it is built, naming its
/// table: the server's tables, a setting, a record keyed by its replica, a
/// table with no rowid, no bound, an age column the table lacks, a `keep`
/// that does not run, a table it does not hold.
#[sqlx::test(migrations = false)]
async fn a_policy_a_replica_cannot_keep_is_refused(pool: SqlitePool) {
    let w = evicting(pool, Evictions::new()).await;
    let any = || Evict::new(Room::Any).max_rows(10);
    let cases: Vec<(Evictions, &str)> = vec![
        (Evictions::new().table::<Price>(any()), "not a record"),
        (Evictions::new().table::<Task>(any()), "not a record"),
        (Evictions::new().table::<Screen>(any()), "does not hold"),
        (
            Evictions::new().table::<Reading>(any()),
            "keyed by its replica",
        ),
        (
            Evictions::new().table::<Fix>(Evict::new(Room::Any)),
            "no bound",
        ),
        (
            Evictions::new().table::<Fix>(any().max_age("seen_at", Duration::from_secs(1))),
            "no column `seen_at`",
        ),
        (
            Evictions::new().table::<Fix>(any().keep("t.nothing = 1")),
            "does not run",
        ),
    ];
    for (evict, why) in cases {
        let settings = Settings {
            evict,
            ..Settings::default()
        };
        let built = Replica::new(
            w.pool.clone(),
            fix_codecs(),
            w.me,
            Uplinked::default(),
            settings,
        )
        .await;
        match built {
            Err(Error::Misuse(refused)) => assert!(refused.contains(why), "{why}: {refused}"),
            other => panic!("{why}: {other:?}"),
        }
    }
    let settings = Settings {
        evict: Evictions::new().table::<Fix>(any()),
        evict_every: Duration::ZERO,
        ..Settings::default()
    };
    assert!(matches!(
        Replica::new(w.pool.clone(), fix_codecs(), w.me, Uplinked::default(), settings).await,
        Err(Error::Misuse(refused)) if refused.contains("evict_every")
    ));
}

/// A table kept without a rowid has no order of insertion to go by.
#[sqlx::test(migrations = false)]
async fn a_table_without_rowid_is_not_evicted(pool: SqlitePool) {
    let tables = format!("{TABLES}{FIXES}").replace(
        "taken_at TEXT NOT NULL);",
        "taken_at TEXT NOT NULL) WITHOUT ROWID;",
    );
    let w = world_of(pool, &tables, Settings::default(), fix_codecs()).await;
    let settings = Settings {
        evict: Evictions::new().table::<Fix>(Evict::new(Room::Any).max_rows(1)),
        ..Settings::default()
    };
    assert!(matches!(
        Replica::new(w.pool.clone(), fix_codecs(), w.me, Uplinked::default(), settings).await,
        Err(Error::Misuse(refused)) if refused.contains("without rowid")
    ));
}

// ---------------------------------------------------------------------------
// The sweep.

/// Under `Filed`, a row the server has not filed never goes, whatever the
/// cap, the ages and the pressure — at random, rows written, sent, filed
/// and swept — and rows it filed go oldest first, down to the cap.
#[sqlx::test(migrations = false)]
async fn a_row_the_server_has_not_filed_never_goes_under_filed(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(
            Evict::new(filed_only())
                .max_rows(5)
                .max_age("taken_at", Duration::from_secs(60)),
        ),
    )
    .await;
    let mut walk = crate::fixtures::Walk(0x5eed);
    let mut written: Vec<Uuid> = Vec::new();
    for step in 0..60 {
        match walk.below(5) {
            0 | 1 => {
                let id = Uuid::now_v7();
                // Now and then a row aged past its policy, by the clock.
                let at = if walk.below(2) == 0 {
                    Utc::now() - chrono::Duration::hours(1)
                } else {
                    Utc::now()
                };
                w.fix(id, at).await;
                written.push(id);
            }
            2 => {
                if let Some(up) = w.up(0, false).await {
                    if walk.below(3) > 0 && !up.uploads.is_empty() {
                        w.receive(
                            &Body::Filed(Filed {
                                uploads: up.uploads,
                            })
                            .encoded(),
                        )
                        .await;
                    }
                }
            }
            3 => w.replica.set_pressure(if walk.below(2) == 0 {
                Pressure::Critical
            } else {
                Pressure::Normal
            }),
            _ => {
                let noted = w.noted_fixes().await;
                let held = w.ids_of("SELECT id FROM fixes").await;
                let swept = w.replica.evict().await.unwrap();
                let after = w.ids_of("SELECT id FROM fixes").await;
                assert!(noted.is_subset(&after), "step {step}: a noted row went");
                let went: BTreeSet<Uuid> = held.difference(&after).copied().collect();
                let filed: u64 = swept.iter().map(|s| s.filed).sum();
                let lost: u64 = swept.iter().map(|s| s.unfiled).sum();
                assert_eq!((filed, lost), (went.len() as u64, 0), "step {step}");
                assert_eq!(w.orphan_notes().await, 0, "step {step}");
                // Over its cap only with nothing but rows the server has
                // not filed left, and says by how much.
                if after.len() > 5 {
                    assert_eq!(after, w.noted_fixes().await, "step {step}");
                }
                let over = i64::try_from(after.len().saturating_sub(5)).unwrap();
                assert_eq!(w.evicted_of("fixes").await.3, over, "step {step}");
            }
        }
    }
    let lost = w.evicted_of("fixes").await.1;
    assert_eq!(lost, 0, "nothing lost");
}

/// Rows filed go first, oldest first; then, under `Any`, the oldest the
/// server has not filed, each counted once as lost — and the cap is met
/// exactly. Nothing goes up for them: no delete, no row.
#[sqlx::test(migrations = false)]
async fn any_meets_its_cap_filed_rows_first_and_counts_each_loss(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(Evict::new(Room::Any).max_rows(4)),
    )
    .await;
    let filed = w.fixes(3).await;
    w.file_all().await;
    let unfiled = w.fixes(5).await;
    let swept = w.replica.evict().await.unwrap();
    assert_eq!(
        swept,
        vec![Swept {
            table: "fixes".to_owned(),
            filed: 3,
            unfiled: 1,
            over: 0,
        }]
    );
    assert_eq!(
        w.ids_of("SELECT id FROM fixes").await,
        unfiled[1..].iter().copied().collect(),
        "the filed ones, then the oldest unfiled"
    );
    assert!(filed.iter().all(|id| !unfiled.contains(id)));
    assert_eq!(w.evicted_of("fixes").await, (3, 1, 1, 0));
    assert_eq!(w.orphan_notes().await, 0);
    let progress = progress(&mut w.pool.acquire().await.unwrap())
        .await
        .unwrap();
    assert_eq!(progress.len(), 1);
    assert_eq!(progress[0].unsent, 4, "exactly the rows still waiting");
    // Nothing of the rows forgotten goes up.
    let up = w.up(0, false).await.expect("the rows left");
    let fixes: Vec<&Table> = up.tables.iter().filter(|t| t.table == "fixes").collect();
    assert_eq!(fixes.len(), 1);
    assert_eq!(fixes[0].upserts.len(), 4);
    assert!(fixes[0].deletes.is_empty());
    // Swept again, nothing goes.
    let again = w.replica.evict().await.unwrap();
    assert_eq!(again[0].filed + again[0].unfiled, 0);
}

/// `AnyWhenCritical` keeps every row the server has not filed while
/// storage is fine, and lets the oldest go once the host says it is
/// critical.
#[sqlx::test(migrations = false)]
async fn any_when_critical_loses_rows_only_under_pressure(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(
            Evict::new(Room::AnyWhenCritical {
                min_filed_age: Duration::ZERO,
            })
            .max_rows(2),
        ),
    )
    .await;
    let rows = w.fixes(5).await;
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].filed, swept[0].unfiled, swept[0].over), (0, 0, 3));
    assert_eq!(
        w.evicted_of("fixes").await.3,
        3,
        "over its cap, and says so"
    );
    let status = status(&mut w.pool.acquire().await.unwrap()).await.unwrap();
    assert_eq!(status.evicted[0].over, 3);
    w.replica.set_pressure(Pressure::Critical);
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].filed, swept[0].unfiled, swept[0].over), (0, 3, 0));
    assert_eq!(
        w.ids_of("SELECT id FROM fixes").await,
        rows[3..].iter().copied().collect()
    );
}

/// Age lets only rows the server filed go — under `Any` too — and a time
/// that does not parse is never old. sqlx's own encoding of a time is one
/// SQLite reads.
#[sqlx::test(migrations = false)]
async fn age_lets_only_filed_rows_go(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(
            Evict::new(Room::Any).max_age("taken_at", Duration::from_secs(24 * 60 * 60)),
        ),
    )
    .await;
    let old = Utc::now() - chrono::Duration::days(3);
    let [old_filed, new_filed, old_unfiled] = ids();
    w.fix(old_filed, old).await;
    w.fix(new_filed, Utc::now()).await;
    w.file_all().await;
    w.fix(old_unfiled, old).await;
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].filed, swept[0].unfiled), (1, 0));
    assert_eq!(
        w.ids_of("SELECT id FROM fixes").await,
        [new_filed, old_unfiled].into_iter().collect()
    );
    let encoded: String = sqlx::query_scalar("SELECT taken_at FROM fixes WHERE id = $1")
        .bind(new_filed)
        .fetch_one(&w.pool)
        .await
        .unwrap();
    assert!(encoded.ends_with("+00:00"), "sqlx's own: {encoded}");
}

/// A time that does not parse is never old, nor is one that is no text.
#[sqlx::test(migrations = false)]
async fn a_time_that_does_not_parse_is_never_old(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new()
            .table::<Event>(Evict::new(Room::Any).max_age("what", Duration::from_secs(60))),
    )
    .await;
    for what in [
        "2020-01-01T00:00:00Z",
        "last tuesday",
        "2020-01-01 00:00:00.123456789+00:00",
    ] {
        sqlx::query("INSERT INTO events (id, what) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind(what)
            .execute(&w.pool)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO events (id, what) VALUES ($1, 1)")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    w.file_all().await;
    w.replica.evict().await.unwrap();
    assert_eq!(
        w.texts("SELECT CAST(what AS TEXT) FROM events ORDER BY rowid")
            .await,
        ["last tuesday", "1"]
    );
}

/// A row filed waits `min_filed_age` after the server filed it — or, filed
/// before the engine first ran with the policy, after that.
#[sqlx::test(migrations = false)]
async fn a_filed_row_waits_its_min_filed_age(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(
            Evict::new(Room::Filed {
                min_filed_age: Duration::from_secs(3600),
            })
            .max_rows(0),
        ),
    )
    .await;
    let rows = w.fixes(3).await;
    w.file_all().await;
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].filed, swept[0].over), (0, 3), "filed just now");
    // The first filed two hours ago; the rest an hour ago less a minute.
    let hour = 3_600_000;
    sqlx::raw_sql(&format!(
        "UPDATE sync_filed SET at = at - {} WHERE row_key = '{}'; \
         UPDATE sync_filed SET at = at - {} WHERE row_key <> '{}';",
        2 * hour,
        rows[0],
        hour - 60_000,
        rows[0]
    ))
    .execute(&w.pool)
    .await
    .unwrap();
    let swept = w.replica.evict().await.unwrap();
    assert_eq!(swept[0].filed, 0, "watched for less than an hour");
    w.exec(&format!(
        "UPDATE sync_watched SET since = since - {}",
        2 * hour
    ))
    .await
    .unwrap();
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].filed, swept[0].over), (1, 2));
    assert_eq!(
        w.ids_of("SELECT id FROM fixes").await,
        rows[1..].iter().copied().collect()
    );
    // A row with no record of its filing was filed before the engine
    // watched: once watched long enough, it goes.
    w.exec("DELETE FROM sync_filed").await.unwrap();
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].filed, swept[0].over), (2, 0));
}

/// A row with a record pointing at it goes with it, when the record would
/// go too — filed, and nothing pointing at it; a record the server has not
/// filed keeps its row, and so does a row of the host's own pointing at it.
#[sqlx::test(migrations = false)]
async fn a_row_goes_with_the_records_pointing_at_it(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new()
            .table::<Fix>(Evict::new(filed_only()).max_rows(0))
            .table::<Mark>(Evict::new(filed_only()).max_rows(1000)),
    )
    .await;
    let [lone, marked, pinned, held] = ids();
    for id in [lone, marked, pinned, held] {
        w.fix(id, Utc::now()).await;
    }
    let mark = w.mark(marked).await;
    w.mark(pinned).await;
    sqlx::query("INSERT INTO pins (fix_id) VALUES ($1)")
        .bind(pinned)
        .execute(&w.pool)
        .await
        .unwrap();
    w.file_all().await;
    let unfiled_mark = w.mark(held).await;
    let swept = w.replica.evict().await.unwrap();
    let of = |table: &str| swept.iter().find(|s| s.table == table).cloned();
    assert_eq!(of("fixes").map(|s| (s.filed, s.over)), Some((2, 2)));
    assert_eq!(of("marks").map(|s| (s.filed, s.unfiled)), Some((1, 0)));
    assert_eq!(
        w.ids_of("SELECT id FROM fixes").await,
        [pinned, held].into_iter().collect()
    );
    let marks = w.ids_of("SELECT id FROM marks").await;
    assert!(!marks.contains(&mark) && marks.contains(&unfiled_mark));
    assert_eq!(w.orphan_notes().await, 0);
}

/// Under `Any`, a record pointing at a row the server has not filed goes
/// with it when its own policy loses rows too, each counted lost in its own
/// table.
#[sqlx::test(migrations = false)]
async fn records_going_with_a_row_are_counted_in_their_table(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new()
            .table::<Fix>(Evict::new(Room::Any).max_rows(1))
            .table::<Mark>(Evict::new(Room::Any).max_rows(1000)),
    )
    .await;
    let rows = w.fixes(2).await;
    w.mark(rows[0]).await;
    w.mark(rows[0]).await;
    w.replica.evict().await.unwrap();
    assert_eq!(w.evicted_of("fixes").await, (0, 1, 1, 0));
    assert_eq!(w.evicted_of("marks").await, (0, 2, 2, 0));
    assert_eq!(w.count("SELECT count(*) FROM marks").await, 0);
    assert_eq!(w.orphan_notes().await, 0);
}

/// A record pointing at a row goes only as its own policy lets it: with
/// none, or one that keeps what the server has not filed — or filed less
/// long ago than it waits — the row stays.
#[sqlx::test(migrations = false)]
async fn a_record_pointing_at_a_row_goes_only_as_its_own_policy_says(pool: SqlitePool) {
    for (marks, filed_goes) in [
        (Evictions::new(), false),
        (
            Evictions::new().table::<Mark>(Evict::new(filed_only()).max_rows(1000)),
            true,
        ),
        (
            Evictions::new().table::<Mark>(
                Evict::new(Room::Filed {
                    min_filed_age: Duration::from_secs(3600),
                })
                .max_rows(1000),
            ),
            false,
        ),
    ] {
        let path = std::env::temp_dir().join(format!("magic_sync_kid_{}.db", Uuid::now_v7()));
        let pool = SqlitePool::connect_with(
            (*pool.connect_options())
                .clone()
                .filename(&path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
        let mut evict = marks.table::<Fix>(Evict::new(Room::Any).max_rows(0));
        evict = evict.table::<Event>(Evict::new(Room::Any).max_rows(1000));
        let w = evicting(pool, evict).await;
        let [fix] = ids();
        w.fix(fix, Utc::now()).await;
        w.mark(fix).await;
        // Filed just now: within the hour the third waits.
        w.file_all().await;
        let unfiled = w.fixes(1).await;
        w.mark(unfiled[0]).await;
        w.replica.evict().await.unwrap();
        assert!(
            w.ids_of("SELECT id FROM fixes").await.contains(&unfiled[0]),
            "the unfiled mark keeps its fix"
        );
        assert_eq!(
            w.ids_of("SELECT id FROM fixes").await.contains(&fix),
            !filed_goes,
            "the filed fix goes with its mark only as the mark's policy lets it"
        );
        assert_eq!(
            w.count("SELECT count(*) FROM marks").await,
            if filed_goes { 1 } else { 2 }
        );
        assert_eq!(w.orphan_notes().await, 0);
        w.pool.close().await;
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}

/// A table keyed by its rowid keeps its newest row: forgotten, its key
/// would be the next row's, one the server filed already.
#[sqlx::test(migrations = false)]
async fn a_table_keyed_by_its_rowid_keeps_its_newest_row(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Tick>(Evict::new(Room::Any).max_rows(0)),
    )
    .await;
    w.exec("INSERT INTO ticks (n) VALUES (1), (2), (3)")
        .await
        .unwrap();
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].unfiled, swept[0].over), (2, 1));
    assert_eq!(w.count("SELECT max(id) FROM ticks").await, 3);
}

/// A replica at version 5 of the engine's tables, with notes of history
/// its host deleted, is brought to 6 by `install` and forgets those notes
/// as it is built: the note of a row it still holds stays.
#[sqlx::test(migrations = false)]
async fn a_replica_of_version_5_is_brought_up_and_its_orphans_forgotten(pool: SqlitePool) {
    let pool = settled(pool).await;
    let mut conn = pool.acquire().await.unwrap();
    for step in 1..=5 {
        sqlx::raw_sql(&migration(step).unwrap())
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    sqlx::raw_sql(&format!("{TABLES}{FIXES}"))
        .execute(&mut *conn)
        .await
        .unwrap();
    let [kept, gone] = ids();
    sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, '2026-01-01T00:00:00Z')")
        .bind(kept)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::raw_sql(&format!(
        "INSERT INTO sync_notes (relation, row_key) VALUES ('fixes', '{kept}'), ('fixes', '{gone}')"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    install(&mut conn, &fix_codecs()).await.unwrap();
    assert_eq!(schema_version(&mut conn).await.unwrap(), 6);
    drop(conn);
    drop(
        Replica::new(
            pool.clone(),
            fix_codecs(),
            Uuid::now_v7(),
            Uplinked::default(),
            Settings::default(),
        )
        .await
        .unwrap(),
    );
    let notes: Vec<String> = sqlx::query_scalar("SELECT row_key FROM sync_notes")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(notes, [kept.to_string()]);
    let refused = sqlx::raw_sql("DELETE FROM fixes").execute(&pool).await;
    assert!(refused.is_err(), "unfiled, it is not deleted");
}

/// A row of the server's a forgotten row was the last to keep, retired, is
/// let go of once it goes.
#[sqlx::test(migrations = false)]
async fn what_only_forgotten_rows_kept_is_let_go_of(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(Evict::new(filed_only()).max_rows(0)),
    )
    .await;
    let [item_id, fix] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(item_id, "kept")])],
    ))
    .await;
    sqlx::query("INSERT INTO fixes (id, item_id, taken_at) VALUES ($1, $2, $3)")
        .bind(fix)
        .bind(item_id)
        .bind(Utc::now())
        .execute(&w.pool)
        .await
        .unwrap();
    w.file_all().await;
    w.receive(&down(
        2,
        "",
        vec![deletes("items", vec![key(&[&item_id.to_string()])])],
    ))
    .await;
    assert_eq!(
        w.count("SELECT count(*) FROM items WHERE retired_at IS NOT NULL")
            .await,
        1,
        "retired, for the fix"
    );
    w.replica.evict().await.unwrap();
    assert_eq!(w.count("SELECT count(*) FROM items").await, 0, "let go of");
}

/// A row `keep` holds for stays, and one it cannot say of (NULL) too.
#[sqlx::test(migrations = false)]
async fn keep_keeps_what_it_does_not_hold_false_for(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(
            Evict::new(Room::Any)
                .max_rows(0)
                .keep("t.item_id IS NOT NULL OR (t.taken_at = 'never' AND NULL)"),
        ),
    )
    .await;
    let [item_id, kept] = ids();
    w.receive(&down(
        1,
        "",
        vec![upserts("items", vec![item(item_id, "kept")])],
    ))
    .await;
    sqlx::query("INSERT INTO fixes (id, item_id, taken_at) VALUES ($1, $2, $3)")
        .bind(kept)
        .bind(item_id)
        .bind(Utc::now())
        .execute(&w.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, 'never')")
        .bind(Uuid::now_v7())
        .execute(&w.pool)
        .await
        .unwrap();
    w.fixes(2).await;
    let swept = w.replica.evict().await.unwrap();
    assert_eq!((swept[0].unfiled, swept[0].over), (2, 2));
}

// ---------------------------------------------------------------------------
// Beside what goes up and what comes down.

/// A row forgotten while its upload is on its way: the server files it all
/// the same, and its answer forgets nothing else — a later write of
/// another row stays noted. Under `Filed`, the row stays until the answer.
#[sqlx::test(migrations = false)]
async fn a_row_forgotten_on_its_way_up_is_answered_for_nothing(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(Evict::new(Room::Any).max_rows(0)),
    )
    .await;
    let [first] = ids();
    w.fix(first, Utc::now()).await;
    let up = w.up(0, false).await.expect("the fix");
    assert_eq!(
        w.replica.evict().await.unwrap()[0].unfiled,
        1,
        "taken, unfiled"
    );
    let [second] = ids();
    w.fix(second, Utc::now()).await;
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    assert_eq!(w.noted_fixes().await, [second].into_iter().collect());
    let next = w.up(0, false).await.expect("the second");
    let keys: Vec<String> = next
        .tables
        .iter()
        .flat_map(|t| t.keys.iter().map(|k| k.parts.join("|")))
        .collect();
    assert_eq!(keys, [second.to_string()], "the first never goes again");
    assert!(next.tables.iter().all(|t| t.deletes.is_empty()));
}

/// Under `Filed`, a row on its way up stays until the server's answer.
#[sqlx::test(migrations = false)]
async fn a_row_on_its_way_up_stays_until_filed(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(Evict::new(filed_only()).max_rows(0)),
    )
    .await;
    w.fixes(2).await;
    let up = w.up(0, false).await.expect("the fixes");
    assert_eq!(w.replica.evict().await.unwrap()[0].filed, 0);
    w.receive(
        &Body::Filed(Filed {
            uploads: up.uploads,
        })
        .encoded(),
    )
    .await;
    assert_eq!(w.replica.evict().await.unwrap()[0].filed, 2);
    // The answer again, late: nothing.
    assert!(matches!(
        w.receive(&Body::Filed(Filed { uploads: vec![1] }).encoded())
            .await,
        Received::Filed
    ));
}

/// A sweep beside a message being applied, and beside another sweep: each
/// waits its turn, and both end as one would.
#[sqlx::test(migrations = false)]
async fn a_sweep_beside_a_message_and_another_sweep(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(Evict::new(Room::Any).max_rows(10)),
    )
    .await;
    w.fixes(25).await;
    let items: Vec<(WireKey, Vec<u8>)> = (0..50)
        .map(|n| item(Uuid::now_v7(), &format!("item {n}")))
        .collect();
    let message = down(1, "", vec![upserts("items", items)]);
    let (a, b, received) = tokio::join!(
        w.replica.evict(),
        w.replica.evict(),
        w.replica.receive(&message)
    );
    let lost: u64 = a
        .unwrap()
        .iter()
        .chain(&b.unwrap())
        .map(|s| s.unfiled)
        .sum();
    assert_eq!(lost, 15);
    assert!(matches!(received, Ok(Received::Applied(_))));
    assert_eq!(w.count("SELECT count(*) FROM fixes").await, 10);
    assert_eq!(w.count("SELECT count(*) FROM items").await, 50);
}

/// Each table's loss is offered to the host in a transaction of the
/// engine's, once: what it records commits with the mark, and a refusal
/// rolls both back, to be offered again after the next sweep with what was
/// lost since.
#[sqlx::test(migrations = false)]
async fn every_loss_is_offered_until_the_host_takes_it(pool: SqlitePool) {
    let ledger = Ledger::default();
    let w = evicting(
        pool,
        Evictions::new()
            .table::<Fix>(
                Evict::new(Room::Any)
                    .max_rows(1)
                    .max_age("taken_at", Duration::from_secs(3600)),
            )
            .on_lost(ledger.clone()),
    )
    .await;
    let first = Utc::now() - chrono::Duration::minutes(30);
    let rows = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    for (n, id) in rows.iter().enumerate() {
        w.fix(
            *id,
            first + chrono::Duration::minutes(i64::try_from(n).unwrap()),
        )
        .await;
    }
    ledger
        .failing
        .store(true, std::sync::atomic::Ordering::Relaxed);
    w.replica.evict().await.unwrap();
    assert_eq!(
        w.count("SELECT count(*) FROM losses").await,
        0,
        "rolled back"
    );
    assert_eq!(w.evicted_of("fixes").await, (0, 2, 2, 0));
    ledger
        .failing
        .store(false, std::sync::atomic::Ordering::Relaxed);
    w.fixes(1).await;
    w.replica.evict().await.unwrap();
    let told = ledger.told.lock().unwrap().clone();
    assert_eq!(told.len(), 1);
    assert_eq!((told[0].table.as_str(), told[0].rows), ("fixes", 3));
    // By the age column, the oldest and newest lost.
    assert_eq!(told[0].from.timestamp(), first.timestamp());
    assert!(told[0].to > told[0].from);
    assert_eq!(w.count("SELECT count(*) FROM losses").await, 1);
    assert_eq!(w.evicted_of("fixes").await, (0, 3, 0, 0));
    w.replica.evict().await.unwrap();
    assert_eq!(ledger.told.lock().unwrap().len(), 1, "once");
    let status = status(&mut w.pool.acquire().await.unwrap()).await.unwrap();
    assert_eq!(
        (status.evicted[0].unfiled, status.evicted[0].unreported),
        (3, 0)
    );
}

/// The replica sweeps as it starts running, when the host asks, and when
/// the host says storage changed.
#[sqlx::test(migrations = false)]
async fn a_running_replica_sweeps_when_it_starts_and_when_asked(pool: SqlitePool) {
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(
            Evict::new(Room::AnyWhenCritical {
                min_filed_age: Duration::ZERO,
            })
            .max_rows(1),
        ),
    )
    .await;
    w.fixes(3).await;
    w.file_all().await;
    let replica = Arc::new(w.replica);
    let running = replica.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(async move {
        running
            .run(async {
                let _ = stopped.await;
            })
            .await;
    });
    let until = |n: i64| {
        let pool = w.pool.clone();
        async move {
            for _ in 0..200 {
                let left: i64 = sqlx::query_scalar("SELECT count(*) FROM fixes")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                if left == n {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("never down to {n}");
        }
    };
    until(1).await;
    for _ in 0..3 {
        sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, $2)")
            .bind(Uuid::now_v7())
            .bind(Utc::now())
            .execute(&w.pool)
            .await
            .unwrap();
    }
    replica.set_pressure(Pressure::Critical);
    until(1).await;
    replica.set_pressure(Pressure::Normal);
    stop.send(()).unwrap();
    run.await.unwrap();
}

/// How long a sweep of a large table holds a writer back: 500 000 rows the
/// server has not filed, half of them filed then — a writer inserting a
/// row every few milliseconds beside it, in a database on a file, as a
/// replica keeps it. Measured, not asserted: on a host's own hardware, with
/// `cargo test … bench_ -- --ignored --nocapture`.
#[sqlx::test(migrations = false)]
#[ignore = "a measurement: run it on the hardware it is for"]
async fn bench_a_sweep_holds_a_writer_back_one_chunk_at_most(pool: SqlitePool) {
    let path = std::env::temp_dir().join(format!("magic_sync_bench_{}.db", std::process::id()));
    let options = (*pool.connect_options())
        .clone()
        .filename(&path)
        .create_if_missing(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        .synchronous(sqlx::sqlite::SqliteSynchronous::Full);
    let file = SqlitePool::connect_with(options).await.unwrap();
    let rows = 500_000;
    let w = evicting(
        file,
        Evictions::new().table::<Fix>(Evict::new(Room::Any).max_rows(rows / 2)),
    )
    .await;
    let started = std::time::Instant::now();
    w.exec(&format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) \
         INSERT INTO fixes (id, taken_at) SELECT randomblob(16), '2026-12-01 10:00:00+00:00' FROM n"
    ))
    .await
    .unwrap();
    // The first half filed, as the server's answers leave it.
    w.exec(&format!(
        "DELETE FROM sync_notes WHERE id <= (SELECT min(id) FROM sync_notes) + {} - 1",
        rows / 4
    ))
    .await
    .unwrap();
    eprintln!("{rows} rows written in {:?}", started.elapsed());
    let writing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let writer = {
        let (pool, writing) = (w.pool.clone(), writing.clone());
        tokio::spawn(async move {
            let mut waits = Vec::new();
            while writing.load(std::sync::atomic::Ordering::Relaxed) {
                let at = std::time::Instant::now();
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
                sqlx::query("INSERT INTO fixes (id, taken_at) VALUES ($1, $2)")
                    .bind(Uuid::now_v7())
                    .bind(Utc::now())
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                waits.push(at.elapsed());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            waits
        })
    };
    crate::replica::evict::HELD.lock().unwrap().clear();
    let started = std::time::Instant::now();
    let swept = w.replica.evict().await.unwrap();
    let mut held = crate::replica::evict::HELD.lock().unwrap().clone();
    held.sort();
    eprintln!(
        "the write lock held a chunk: median {:?}, worst {:?}",
        held[held.len() / 2],
        held.last().unwrap()
    );
    let took = started.elapsed();
    writing.store(false, std::sync::atomic::Ordering::Relaxed);
    let mut waits = writer.await.unwrap();
    waits.sort();
    let gone = swept[0].filed + swept[0].unfiled;
    let chunks = held.len() as u64;
    let at = |q: f64| waits[((waits.len() - 1) as f64 * q) as usize];
    eprintln!(
        "swept {gone} rows ({} filed, {} lost) in {took:?}: {chunks} chunks, {:?} a chunk; \
         a writer's {} inserts beside it: median {:?}, p99 {:?}, worst {:?}",
        swept[0].filed,
        swept[0].unfiled,
        took / u32::try_from(chunks).unwrap().max(1),
        waits.len(),
        at(0.5),
        at(0.99),
        waits.last().unwrap()
    );
    drop(w);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

/// The test kit sets a replica's own state as the engine would have left it,
/// and reads it back: what waits to go up and since when, a row set aside,
/// what the server filed, writes applied or forgotten as the engine makes
/// them, the last sweep, and the schema a build left.
#[cfg(feature = "testkit")]
#[sqlx::test(migrations = false)]
async fn the_test_kit_sets_and_reads_what_a_replica_keeps(pool: SqlitePool) {
    use crate::testkit::local;
    let w = evicting(
        pool,
        Evictions::new().table::<Fix>(Evict::new(Room::Any).max_rows(100)),
    )
    .await;
    let mut conn = w.pool.acquire().await.unwrap();
    let key = |id: Uuid| vec![crate::row::KeyPart::Uuid(id)];
    assert!(local::waiting(&mut conn).await.unwrap().is_empty());

    // Written, it waits; said to wait since a day ago, it is the oldest.
    let [old, new] = [Uuid::now_v7(), Uuid::now_v7()];
    w.fix(old, Utc::now()).await;
    w.fix(new, Utc::now()).await;
    let day_ago = chrono::DateTime::from_timestamp_millis(
        (Utc::now() - chrono::TimeDelta::days(1)).timestamp_millis(),
    )
    .unwrap();
    local::waits(&mut conn, "fixes", &key(old), Some(day_ago))
        .await
        .unwrap();
    let waiting = local::waiting(&mut conn).await.unwrap();
    assert_eq!(
        waiting.iter().map(|n| n.key.clone()).collect::<Vec<_>>(),
        [old.to_string(), new.to_string()],
        "the longest waiting first"
    );
    assert_eq!(waiting[0].noted_at, Some(day_ago));
    assert!(waiting
        .iter()
        .all(|n| n.table == "fixes" && !n.sent && n.set_aside.is_none()));
    assert_eq!(oldest_waiting(&mut conn).await.unwrap(), Some(day_ago));
    // Said again with no time, it keeps the one it had.
    local::waits(&mut conn, "fixes", &key(old), None)
        .await
        .unwrap();
    assert_eq!(oldest_waiting(&mut conn).await.unwrap(), Some(day_ago));

    // Set aside, the oldest no longer counts as waiting for a link.
    assert!(local::set_aside(&mut conn, "fixes", &key(old), "too large")
        .await
        .unwrap());
    assert!(
        !local::set_aside(&mut conn, "fixes", &key(Uuid::now_v7()), "x")
            .await
            .unwrap()
    );
    assert_eq!(
        local::waiting(&mut conn).await.unwrap()[0]
            .set_aside
            .as_deref(),
        Some("too large")
    );
    assert!(oldest_waiting(&mut conn).await.unwrap() > Some(day_ago));

    // Filed, they wait no more; filed again, nothing was waiting.
    assert_eq!(
        local::filed(&mut conn, "fixes", &[key(old), key(new)])
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        local::filed(&mut conn, "fixes", &[key(old)]).await.unwrap(),
        0
    );
    assert!(local::waiting(&mut conn).await.unwrap().is_empty());
    // A row the server filed waits again once said to.
    local::waits(&mut conn, "fixes", &key(new), None)
        .await
        .unwrap();
    assert_eq!(
        unfiled::<Fix>(&mut conn, &[key(new)]).await.unwrap().len(),
        1
    );
    local::filed(&mut conn, "fixes", &[key(new)]).await.unwrap();

    // The server's table is written only as the engine applies what it sent.
    let insert = "INSERT INTO items (id, partition_id, name) VALUES ($1, $1, 'sent')";
    let applied = Uuid::now_v7();
    let refused = sqlx::query(insert).bind(applied).execute(&mut *conn).await;
    assert!(refused.is_err(), "the server's table is not written");
    local::applying(&mut conn, async |conn: &mut crate::Conn| {
        sqlx::query(insert).bind(applied).execute(conn).await
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        local::waiting(&mut conn).await.unwrap().is_empty(),
        "nothing to go up"
    );
    let again = sqlx::query(insert)
        .bind(Uuid::now_v7())
        .execute(&mut *conn)
        .await;
    assert!(again.is_err(), "refused again once applied");

    // History the server has not filed is deleted only as the engine forgets.
    let unsent = Uuid::now_v7();
    w.fix(unsent, Utc::now()).await;
    let refused = sqlx::query("DELETE FROM fixes WHERE id = $1")
        .bind(unsent)
        .execute(&mut *conn)
        .await;
    assert!(refused.is_err(), "history is not deleted");
    local::forgetting(&mut conn, async |conn: &mut crate::Conn| {
        sqlx::query("DELETE FROM fixes WHERE id = $1")
            .bind(unsent)
            .execute(conn)
            .await
    })
    .await
    .unwrap()
    .unwrap();
    let kept = Uuid::now_v7();
    w.fix(kept, Utc::now()).await;
    let refused = sqlx::query("DELETE FROM fixes WHERE id = $1")
        .bind(kept)
        .execute(&mut *conn)
        .await;
    assert!(refused.is_err(), "refused again once forgotten");

    // The last sweep, as long ago as a test needs.
    assert_eq!(
        local::swept_at(&mut conn, day_ago).await.unwrap(),
        0,
        "never swept"
    );
    w.replica.evict().await.unwrap();
    assert_eq!(local::swept_at(&mut conn, day_ago).await.unwrap(), 1);
    let status = crate::replica::status(&mut conn).await.unwrap();
    assert_eq!(status.replica, Some(w.me));
    let swept: Vec<_> = status.evicted.iter().map(|e| e.swept_at).collect();
    assert_eq!(swept, [Some(day_ago)]);

    // The schema a later build left, and back.
    let version = local::schema_version(&mut conn).await.unwrap();
    assert_eq!(version, Some(crate::REPLICA_SCHEMA_VERSION));
    local::claim_schema_version(&mut conn, crate::REPLICA_SCHEMA_VERSION + 1)
        .await
        .unwrap();
    let refused = crate::replica::check(&mut conn, &fix_codecs()).await;
    assert!(refused.is_err(), "a later build's database is refused");
    local::claim_schema_version(&mut conn, crate::REPLICA_SCHEMA_VERSION)
        .await
        .unwrap();
    crate::replica::check(&mut conn, &fix_codecs())
        .await
        .unwrap();
}

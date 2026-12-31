//! The server's side.

pub mod audiences;
pub mod filed;
pub mod partitioned;

use crate::rows::RegisterSetting;
use magic_sync::bulk;
use magic_sync::envelope::Limits;
use magic_sync::plan::{Audience, Engine};
use magic_sync::run::server::{Senders, Server, Settings, Transport, Turns, Wished};
use magic_sync::status::{Delivery, ReplicaState, RowState, Scope, WishState};
use magic_sync::wire::{Codec, Identity};
use magic_sync::Error;
use magic_sync::Row;
use shop_rows::{codecs, Product, REGISTERS};
use sqlx::{PgPool, Postgres, Transaction};
use std::fmt::Display;
use std::num::{NonZeroU32, NonZeroU64};
use uuid::Uuid;

// ANCHOR: triggers
pub async fn print_triggers(pool: &PgPool) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    println!("{}", Engine::triggers(&mut conn, &audiences()).await?);
    println!("{}", Engine::indexes(&mut conn, &audiences()).await?);
    Ok(())
}

/// The one kind of replica the shop serves: its registers.
fn audiences() -> [Audience<()>; 1] {
    [Audience::new("registers", REGISTERS, codecs())]
}
// ANCHOR_END: triggers

// ANCHOR: transport_errors
/// The network: a retry may get the message through.
pub fn unreachable(e: impl Display) -> Error {
    Error::transport(true, e.to_string())
}

/// This message, never: the transport will not take it.
pub fn refused(e: impl Display) -> Error {
    Error::transport(false, e.to_string())
}
// ANCHOR_END: transport_errors

// ANCHOR: settings
pub fn settings() -> Result<Settings, Error> {
    let mut settings = Settings::default();
    settings.limits = Limits::new(200, 256 * 1024)?; // rows and bytes your transport takes
    settings.role = Some("sync_engine".to_owned());
    Ok(settings)
}
// ANCHOR_END: settings

// ANCHOR: turns
pub fn in_turns(settings: &mut Settings) {
    let at_once = NonZeroU32::new(5).expect("not zero");
    let ahead = NonZeroU64::new(16 << 20).expect("not zero"); // 16 MiB each
    let mut turns = Turns::new(at_once, ahead);
    turns.small = 256 << 10; // a few changed rows wait for no turn
    settings.turns = Some(turns);
}
// ANCHOR_END: turns

// ANCHOR: former
/// An upload from a till that was `register` until another took its place.
/// Answers what to hand back to that till, and to no other.
pub async fn from_a_replaced_till(
    server: &Server<impl Senders, impl Transport>,
    register: Uuid,
    bytes: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    let taken = server.receive_from_former(register, bytes).await?;
    Ok(taken.receipt)
}
// ANCHOR_END: former

// ANCHOR: senders
/// What the server knows of a register that sends something up: its company.
pub struct Company(pub Uuid);

pub struct Companies(pub PgPool);

impl Senders for Companies {
    type Known = Company; // the `P` of `Codec<P>`

    async fn known(&self, _audience: &str, register: Uuid) -> Result<Option<Company>, Error> {
        let company = sqlx::query_scalar("SELECT company_id FROM shop.registers WHERE id = $1")
            .bind(register)
            .fetch_optional(&self.0)
            .await?;
        Ok(company.map(Company))
    }

    async fn filing(&self, company: &Company) -> Result<Transaction<'static, Postgres>, Error> {
        let mut tx = self.0.begin().await?;
        // What the row policies read: who is writing.
        sqlx::query("SELECT set_config('shop.company', $1, true)")
            .bind(company.0.to_string())
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }
}
// ANCHOR_END: senders

// ANCHOR: resync
/// An operator's "send it everything again".
pub async fn send_everything_again(pool: &PgPool, register: Uuid) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    magic_sync::plan::note_resync(&mut tx, register, None).await?;
    tx.commit().await?;
    Ok(())
}
// ANCHOR_END: resync

// ANCHOR: identity
/// A register keeps a product under its key: resumed, it is sent the key
/// alone of each product that did not change while it was suspended.
fn by_key(_: &Product) -> Identity {
    Identity::Key
}

pub fn products() -> Codec<()> {
    Codec::json::<Product>(None).identity(by_key)
}
// ANCHOR_END: identity

// ANCHOR: lifecycle
/// An operator's "stop sending to this register", and back.
pub async fn pause(engine: &Engine, pool: &PgPool, register: Uuid) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    engine
        .suspend(&mut tx, Scope::Replicas(&[register]))
        .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn carry_on(engine: &Engine, pool: &PgPool, register: Uuid) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    engine.resume(&mut tx, Scope::Replicas(&[register])).await?;
    tx.commit().await?;
    Ok(())
}

/// What every register waiting keeps on the server.
pub async fn waiting(engine: &Engine, pool: &PgPool) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    for r in engine.retention(&mut conn, Scope::All).await?.replicas {
        println!(
            "{} {} since {}: {} changes kept ({} bytes, {} today){}",
            r.replica,
            r.lifecycle.as_str(),
            r.since,
            r.notes,
            r.bytes,
            r.notes_last_day,
            if r.alarm {
                " — resume it or forget it"
            } else {
                ""
            }
        );
    }
    Ok(())
}
// ANCHOR_END: lifecycle

// ANCHOR: bulk
/// A company's catalog imported from the old system, a page per
/// transaction, without a note per row — `register` already has it, and is
/// not live yet.
pub async fn import(
    engine: &Engine,
    pool: &PgPool,
    company: Uuid,
    register: Uuid,
    pages: &[Vec<(Uuid, String)>],
) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    let load = bulk::begin(&mut tx, company, "import from the old system").await?;
    load.held_by(engine, &mut tx, register).await?;
    tx.commit().await?;
    for page in pages {
        let mut tx = pool.begin().await?;
        load.enlist(&mut tx).await?;
        for (id, name) in page {
            sqlx::query("INSERT INTO fleet.products (id, company_id, name) VALUES ($1, $2, $3)")
                .bind(id)
                .bind(company)
                .bind(name)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
    }
    let mut tx = pool.begin().await?;
    bulk::finish(&mut tx, load).await?;
    tx.commit().await?;
    Ok(())
}

/// What an operator sees of the loads not settled yet.
pub async fn loads(pool: &PgPool) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    for load in bulk::loads(&mut conn, None).await?.loads {
        println!(
            "load {} of {} ({}) since {}: {}",
            load.id,
            load.partition,
            load.why,
            load.began_at,
            if load.finished_at.is_some() {
                "finished, settling"
            } else {
                "open"
            }
        );
    }
    Ok(())
}
// ANCHOR_END: bulk

// ANCHOR: overview
pub async fn overview(engine: &Engine, pool: &PgPool, customer: Uuid) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    let overview = engine
        .overview(&mut conn, Scope::Partition(customer), 20)
        .await?;
    // Whether nothing waits for a fix.
    println!("healthy: {}", overview.health.healthy);
    // How many replicas are in each state.
    println!(
        "{} synced, {} catching up",
        overview.states.synced, overview.states.catching_up
    );
    // The 20 that need attention most, worst first.
    for r in &overview.replicas.first {
        let why = match r.state {
            ReplicaState::Synced => "holds what it should; all it wrote is filed".to_owned(),
            ReplicaState::CatchingUp => format!("{} changes on their way", r.pending),
            ReplicaState::Unreachable => format!("{} sends failed: {:?}", r.failures, r.last_error),
            ReplicaState::Silent => format!("said nothing since {:?}", r.last_heard_at),
            ReplicaState::AwaitingFix => format!("{} rows set aside", r.quarantined),
            _ => "a state of a later version".to_owned(),
        };
        println!("{}: {why}", r.replica);
    }
    // Which tables are not where they should be yet, and what they wait on.
    for t in overview.tables.iter().filter(|t| !t.synced) {
        println!(
            "{}: {} pending, {} in flight, {} set aside, {} not filed",
            t.table, t.pending, t.in_flight, t.quarantined, t.unfiled
        );
    }
    Ok(())
}
// ANCHOR_END: overview

// ANCHOR: progress
pub async fn progress(engine: &Engine, pool: &PgPool, register: Uuid) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    let progress = engine
        .progress(&mut conn, Scope::Replicas(&[register]))
        .await?;
    for register in progress.replicas {
        for t in register.tables {
            println!(
                "{}: {} of {} ({} on their way, {} set aside)",
                t.table,
                t.holds - t.outdated,
                t.should,
                t.in_flight,
                t.quarantined
            );
        }
    }
    Ok(())
}
// ANCHOR_END: progress

// ANCHOR: counts
pub async fn prices_everywhere(engine: &Engine, pool: &PgPool) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    let counts = engine.counts(&mut conn, Scope::All, "prices").await?;
    for register in counts.replicas {
        let how = match register.delivery {
            Delivery::Settled => "up to date",
            Delivery::Waiting => "waiting its turn",
            Delivery::Sending => "being sent",
            Delivery::Stalled => "not reached, or not confirming",
            _ => "in a state of a later version",
        };
        println!(
            "{}: {} of {} prices, {} to remove — {how}",
            register.replica, register.holds, register.should, register.to_remove
        );
    }
    Ok(())
}
// ANCHOR_END: counts

// ANCHOR: row
pub async fn who_holds(engine: &Engine, pool: &PgPool, product: &Product) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    let row = engine
        .row_progress(&mut conn, Scope::All, "products", &product.key_text())
        .await?;
    for place in row.places {
        let state = match place.state {
            RowState::Holds => "holds it",
            RowState::Outdated => "holds an older version",
            RowState::OnItsWay => "has it on its way",
            RowState::Missing => "lacks it",
            RowState::Leaving => "is letting it go",
            RowState::Quarantined => "has it set aside",
            _ => "is in a state of a later version",
        };
        println!("{} {state}", place.replica);
    }
    Ok(())
}
// ANCHOR_END: row

// ANCHOR: desire
/// An operator sets a register's setting from the page that showed it: the
/// row as the page read it, with the value they typed. The register carries
/// the wish out only while the setting is still what the operator saw.
pub async fn set_from_the_page<S: Senders, T: Transport>(
    server: &Server<S, T>,
    seen: RegisterSetting,
    value: String,
    operator: &str,
) -> Result<Wished, Error> {
    let mut tx = server.begin().await?;
    let wished = server
        .desire(&mut tx, RegisterSetting { value, ..seen }, Some(operator))
        .await?;
    // … the host's own audit row, in the same transaction …
    tx.commit().await?;
    Ok(wished)
}
// ANCHOR_END: desire

// ANCHOR: wishes
pub async fn where_the_wishes_stand<S: Senders, T: Transport>(
    server: &Server<S, T>,
    pool: &PgPool,
    settings: &[RegisterSetting],
) -> Result<(), Error> {
    let mut conn = pool.acquire().await?;
    let keys: Vec<_> = settings.iter().map(Row::key).collect();
    for wish in server.wishes::<RegisterSetting>(&mut conn, &keys).await? {
        let state = match wish.state {
            WishState::Pending => "on its way",
            WishState::Waiting => "waiting for the register",
            WishState::Applied => "applied",
            WishState::Refused => "refused",
            WishState::Superseded => "superseded: the register changed it first",
            _ => "in a state of a later version",
        };
        println!(
            "{} → {}: {state} {:?}",
            wish.wanted.name, wish.wanted.value, wish.reason
        );
    }
    Ok(())
}
// ANCHOR_END: wishes

#[cfg(test)]
mod tests {
    use super::*;

    /// The triggers the book shows a host's migrations writing for the shop
    /// (`book/src/guide/shop-triggers.sql`) are the ones the engine prints
    /// for the shop's codecs. `MAGIC_SYNC_BLESS=1` writes them anew.
    #[sqlx::test(migrations = false)]
    async fn the_book_shows_the_triggers_the_engine_prints_for_the_shop(pool: PgPool) {
        let mut conn = pool.acquire().await.expect("a connection");
        for version in 1..=magic_sync::SERVER_SCHEMA_VERSION {
            let step = magic_sync::plan::migration(version).expect("a step");
            sqlx::raw_sql(&step)
                .execute(&mut *conn)
                .await
                .expect("the engine's step");
        }
        let root = env!("CARGO_MANIFEST_DIR");
        let shop = std::fs::read_to_string(format!("{root}/../../examples/shop/server/schema.sql"))
            .expect("the shop's schema");
        sqlx::raw_sql(&shop)
            .execute(&mut *conn)
            .await
            .expect("the shop's tables");
        let printed = Engine::triggers(&mut conn, &audiences())
            .await
            .expect("the triggers");
        let path = format!("{root}/../src/guide/shop-triggers.sql");
        if std::env::var_os("MAGIC_SYNC_BLESS").is_some() {
            std::fs::write(&path, format!("{printed}\n")).expect("write the book's triggers");
        }
        let shown = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            shown == format!("{printed}\n"),
            "book/src/guide/shop-triggers.sql is not what the engine prints for the shop: \
             run this test with MAGIC_SYNC_BLESS=1 and commit the result"
        );
    }
}

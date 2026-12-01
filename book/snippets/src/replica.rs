//! A replica's side.

use crate::rows::{Position, RegisterSetting};
use magic_sync::replica::{Evict, Evictions, Lane, Lost, OnLost, Room};
use magic_sync::run::replica::{CarryOut, Outcome, Settings, Wish, Wishes};
use magic_sync::{Conn, Error};
use shop_rows::{codecs, Receipt};
use std::time::Duration;

// ANCHOR: triggers
pub fn print_triggers() -> Result<(), magic_sync::Error> {
    println!("{}", magic_sync::replica::triggers(&codecs())?);
    Ok(())
}
// ANCHOR_END: triggers

// ANCHOR: lanes
pub fn settings() -> Settings {
    let mut settings = Settings::default();
    settings.lanes = vec![
        Lane::new("main", &[]), // everything else, and what the engine says
        Lane::new("telemetry", &["positions"]),
    ];
    settings
}
// ANCHOR_END: lanes

// ANCHOR: evict
/// Positions may be lost, the oldest first, past half a million, and go a
/// week after they were taken once the head office has them; a receipt
/// goes only once 90 days old, and filed 90 days ago.
pub fn evictions(mut settings: Settings) -> Settings {
    let days = |n: u64| Duration::from_secs(n * 24 * 60 * 60);
    settings.evict = Evictions::new()
        .table::<Position>(
            Evict::new(Room::Any)
                .max_rows(500_000)
                .max_age("taken_at", days(7)),
        )
        .table::<Receipt>(
            Evict::new(Room::Filed {
                min_filed_age: days(90),
            })
            .max_age("created_at", days(90)),
        )
        .on_lost(Dropped);
    settings
}

/// What the register lost of what it wrote, in a log of its own: written in
/// the engine's transaction, so each loss is logged once.
pub struct Dropped;

impl OnLost for Dropped {
    async fn lost(&self, conn: &mut Conn, lost: Lost) -> Result<(), Error> {
        sqlx::query(
            "INSERT INTO dropped (table_name, rows, from_at, to_at) VALUES ($1, $2, $3, $4)",
        )
        .bind(lost.table)
        .bind(i64::try_from(lost.rows).unwrap_or(i64::MAX))
        .bind(lost.from)
        .bind(lost.to)
        .execute(conn)
        .await?;
        Ok(())
    }
}
// ANCHOR_END: evict

// ANCHOR: carry_out
/// The screen's brightness is a value the hardware has to take: a wish of
/// it is carried out there, and the engine records what the setting then is.
pub struct Screen;

impl CarryOut<RegisterSetting> for Screen {
    async fn carry_out(&self, wish: Wish<RegisterSetting>) -> Outcome {
        if wish.wanted.name != "brightness" {
            // Every other setting lives only in the database.
            return Outcome::Applied;
        }
        let Ok(level) = wish.wanted.value.parse::<u8>() else {
            return Outcome::Refused(format!("`{}` is no brightness", wish.wanted.value));
        };
        match set_backlight(level) {
            Ok(()) => Outcome::Applied,
            Err(why) => Outcome::Later(why),
        }
    }
}

pub fn wishes(mut settings: Settings) -> Settings {
    settings.wishes = Wishes::new().on::<RegisterSetting>(Screen);
    settings
}
// ANCHOR_END: carry_out

fn set_backlight(_level: u8) -> Result<(), String> {
    Ok(())
}

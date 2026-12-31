//! What a replica sends up, filed on the server: its rows by their codecs'
//! rules, under the replica the message came from; what it could not take;
//! the last message it applied; what it holds; what it wrote that is not
//! filed yet.
//!
//! Everything in an upload is input from the wire and read as such. A key is
//! parsed through its table's codec and stored as the codec writes it, a
//! sequence is checked against what the server sent, and whatever breaks the
//! protocol is malformed: logged and left out, never stored. What the server
//! cannot file for a reason a fix can change — a table it does not mirror, a
//! row that does not decode, a row or a delete its database refuses — is kept
//! in `sync.inbox` as it came, and filed again after a deploy.

use crate::envelope::{self, Up};
use crate::plan::REFUSED;
use crate::relay::{resync, stored};
use crate::replica::{codec_of, keys_of, UpProgress};
use crate::row::{key_text, Key};
use crate::wire::Codec;
use crate::Conn;
use crate::Error;
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// One table of an upload, as the server filed it: what
/// [`Server::receive`](crate::run::server::Server::receive) answers, for the host to act
/// on what its replicas wrote.
#[derive(Debug)]
#[non_exhaustive]
pub struct Filed {
    /// The table.
    pub table: String,
    /// The keys of the rows the upload wrote.
    pub written: Vec<Key>,
    /// The keys of the rows the replica deleted, and the server with it.
    pub gone: Vec<Key>,
}

/// What the server filed of an upload from a former holder of a replica's id:
/// what [`Server::receive_from_former`](crate::run::server::Server::receive_from_former)
/// answers.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct FiledFromFormer {
    /// What was filed, per table.
    pub filed: Vec<Filed>,
    /// The message that tells the sender its upload is filed, encoded, for
    /// the host to hand to that device and no other; `None` when there is
    /// nothing to answer: an upload that was dropped, or that carries no
    /// number.
    pub receipt: Option<Vec<u8>>,
}

/// Which device sent an upload under a replica's id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum By {
    /// The one that is the replica.
    Holder,
    /// One that was, and still has records to hand in.
    Former,
}

/// A part of an upload the server could not file — one row, or one delete,
/// of one table — as an upload of its own, to be filed again, by the row's
/// key.
struct Unfiled {
    table: String,
    key: String,
    up: Up,
    reason: String,
}

impl Unfiled {
    fn of(table: &envelope::Table, key: String, part: envelope::Table, reason: &str) -> Self {
        Unfiled {
            table: table.table.clone(),
            key,
            up: Up {
                tables: vec![part],
                protocol: envelope::PROTOCOL,
                ..Up::default()
            },
            reason: reason.to_owned(),
        }
    }

    /// Row `at` of `table`, `codec`'s when the server mirrors it; `None`
    /// when the replica gave no key with it, or one that is not the table's,
    /// which breaks the protocol.
    fn row<P: Sync + 'static>(
        codec: Option<&Codec<P>>,
        table: &envelope::Table,
        at: usize,
        reason: &str,
    ) -> Option<Self> {
        let (Some(row), Some(key)) = (table.upserts.get(at), table.keys.get(at)) else {
            tracing::error!(
                table = stored(&table.table),
                "upload: a row without its key — malformed, left out"
            );
            return None;
        };
        let part = envelope::Table {
            table: table.table.clone(),
            upserts: vec![row.clone()],
            keys: vec![key.clone()],
            deletes: Vec::new(),
            restated: table.restated,
            recorded: Vec::new(),
            kept: Vec::new(),
        };
        Some(Self::of(table, Self::key(codec, key)?, part, reason))
    }

    /// `key` as [`kept_key`] keeps it; `None`, logged, for one that is not
    /// its mirrored table's.
    fn key<P: Sync + 'static>(codec: Option<&Codec<P>>, key: &envelope::Key) -> Option<String> {
        let kept = kept_key(codec, key);
        if kept.is_none() {
            tracing::error!(
                table = codec.map(|c| c.table.name),
                "upload: a key that is not its table's — malformed, left out"
            );
        }
        kept
    }

    /// A delete of `table`, as [`Unfiled::row`] keeps a row.
    fn delete<P: Sync + 'static>(
        codec: Option<&Codec<P>>,
        table: &envelope::Table,
        key: envelope::Key,
        reason: &str,
    ) -> Option<Self> {
        let text = Self::key(codec, &key)?;
        let part = envelope::Table {
            table: table.table.clone(),
            deletes: vec![key],
            ..envelope::Table::default()
        };
        Some(Self::of(table, text, part, reason))
    }

    /// Every row and delete of `upload`, each a part of its own.
    fn all<P: Sync + 'static>(codecs: &[Codec<P>], upload: &Up, reason: &str) -> Vec<Self> {
        let mut parts = Vec::new();
        for table in &upload.tables {
            let codec = codec_of(codecs, &table.table);
            parts.extend(
                (0..table.upserts.len()).filter_map(|at| Self::row(codec, table, at, reason)),
            );
            parts.extend(
                table
                    .deletes
                    .iter()
                    .filter_map(|key| Self::delete(codec, table, key.clone(), reason)),
            );
        }
        parts
    }
}

/// A row's key as the inbox keeps it: as its table's codec writes it, or as
/// it came, for a table this server does not mirror. A key that is not its
/// mirrored table's is no row of it: malformed, `None`.
fn kept_key<P: Sync + 'static>(codec: Option<&Codec<P>>, key: &envelope::Key) -> Option<String> {
    let Some(codec) = codec else {
        return Some(stored(&key.parts.join("|")));
    };
    codec.key(&key.parts).ok().map(|key| key_text(&key))
}

/// Where the sender stands with the server, read once, its row locked for
/// the filing: two filings of one replica run one after the other. What it
/// was sent is what the relay committed; a pass in flight has sent nothing.
struct Standing {
    epoch: Uuid,
    /// What seals the epoch's messages.
    secret: Vec<u8>,
    /// The last number the server drew for any message: a replica that
    /// applied one past it saw a server this database no longer remembers.
    drawn: i64,
    /// The last message written for it, sequence and nonce; `None` while
    /// none was since it was last provisioned.
    last: Option<(i64, i64)>,
    /// The last message it said it applied in this epoch, sequence and
    /// nonce.
    applied: Option<(i64, i64)>,
    /// The first message of the last snapshot written for it.
    snapshot: Option<i64>,
    /// And the one that ended it.
    snapshot_end: Option<i64>,
}

/// The server filing what `sender` uploaded, in the caller's transaction:
/// each table by its codec's rules, under `sender` and what the server knows
/// of it (`known`), whatever the rows say. What it cannot file — a table this
/// server does not mirror, a row that does not decode, a row or a delete the
/// database refuses for its data — is kept as it came in the server's inbox,
/// a part per row, to be filed again once a fix is deployed, and so is every
/// row of an upload whose filing fails as a whole — while the sender's part
/// of the inbox holds fewer than `inbox` parts, and less than 64 MiB: past
/// that the upload fails as transient and comes again, waiting on the
/// replica rather than here. A row's upload supersedes what the inbox kept
/// of it. What the upload says of the
/// replica — what it refused, applied, missed, holds and has not sent — is
/// filed apart from its rows, so neither holds back the other. An error is
/// the storage's, a full inbox, or an upload of a later protocol than this
/// build speaks.
pub(crate) async fn file<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    upload: &Up,
    sender: Uuid,
    known: &P,
    inbox: i64,
) -> Result<Vec<Filed>, Error> {
    if upload.protocol > envelope::PROTOCOL {
        return Err(Error::Protocol {
            theirs: upload.protocol,
            ours: envelope::PROTOCOL,
        });
    }
    let standing = standing(conn, sender).await?;
    let confirmed = confirmation(sender, &standing, upload);
    let applied = match confirmed {
        Confirmed::Applied(sequence, _) => Some(sequence),
        Confirmed::Nothing => standing.applied.map(|(sequence, _)| sequence),
        _ => None,
    };
    let filed = file_or_keep(
        conn,
        codecs,
        upload,
        (sender, By::Holder),
        known,
        inbox,
        applied,
    )
    .await?;
    said_apart(conn, codecs, sender, &standing, confirmed, upload).await?;
    heard(
        conn,
        sender,
        upload,
        forward(&standing, confirmed),
        &tables_of(&filed),
    )
    .await?;
    Ok(filed)
}

/// The server filing `records`, what [`records`] left of an upload from a
/// device that was `sender` and is not any more, in the caller's
/// transaction: its rows filed or kept as [`file`] files and keeps them, and
/// nothing recorded of the replica, which is another device now.
pub(crate) async fn file_from_former<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    records: &Up,
    sender: Uuid,
    known: &P,
    inbox: i64,
) -> Result<Vec<Filed>, Error> {
    one_at_a_time(conn, sender).await?;
    file_or_keep(
        conn,
        codecs,
        records,
        (sender, By::Former),
        known,
        inbox,
        None,
    )
    .await
}

/// What of `upload` the server takes from a former holder of `sender`: the
/// rows of the tables a replica only sends up, and those of a table it does
/// not mirror yet, kept until it does. The rows of a setting, of a table both
/// sides write or of a record that is [`Codec::holder_only`], and every
/// delete, are the present holder's to say: left out, with a log. So is all it
/// says of the replica.
pub(crate) fn records<P: Sync + 'static>(codecs: &[Codec<P>], sender: Uuid, upload: Up) -> Up {
    let tables = upload
        .tables
        .into_iter()
        .filter_map(|mut table| {
            let recorded = codec_of(codecs, &table.table).is_none_or(Codec::takes_former);
            let rows = if recorded { 0 } else { table.upserts.len() };
            let deletes = table.deletes.len();
            if rows + deletes > 0 {
                tracing::warn!(
                    %sender,
                    table = stored(&table.table),
                    rows,
                    deletes,
                    "sync: a former holder of a replica sent what only the replica says — left out"
                );
            }
            table.deletes.clear();
            (recorded && !table.upserts.is_empty()).then_some(table)
        })
        .collect();
    Up {
        tables,
        uploads: upload.uploads,
        protocol: upload.protocol,
        ..Up::default()
    }
}

/// The rows of `upload` filed, or every one of them kept in the inbox when
/// filing them fails as a whole.
async fn file_or_keep<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    upload: &Up,
    sender: (Uuid, By),
    known: &P,
    inbox: i64,
    applied: Option<i64>,
) -> Result<Vec<Filed>, Error> {
    crate::row::savepoint(conn).await?;
    let filed = file_rows(conn, codecs, upload, sender, known, inbox, applied).await;
    match crate::row::released(conn, filed).await? {
        Ok(filed) => Ok(filed),
        Err(e) => {
            keep_whole(conn, codecs, sender, upload, &e.to_string(), inbox).await?;
            Ok(Vec::new())
        }
    }
}

/// The tables `filed` wrote or removed rows of.
fn tables_of(filed: &[Filed]) -> Vec<&str> {
    filed
        .iter()
        .filter(|f| !f.written.is_empty() || !f.gone.is_empty())
        .map(|f| f.table.as_str())
        .collect()
}

/// What [`file`] or [`file_from_former`] does with an upload from `sender`
/// whose filing failed as a whole, in a transaction of its own, for `reason`:
/// its rows kept in the inbox, and what the replica's holder says of itself
/// filed.
pub(crate) async fn file_failed<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    upload: &Up,
    (sender, by): (Uuid, By),
    reason: &str,
    inbox: i64,
) -> Result<(), Error> {
    if by == By::Former {
        one_at_a_time(conn, sender).await?;
        return keep_whole(conn, codecs, (sender, by), upload, reason, inbox).await;
    }
    let standing = standing(conn, sender).await?;
    keep_whole(conn, codecs, (sender, by), upload, reason, inbox).await?;
    let confirmed = confirmation(sender, &standing, upload);
    said_apart(conn, codecs, sender, &standing, confirmed, upload).await?;
    heard(conn, sender, upload, forward(&standing, confirmed), &[]).await
}

/// Whether an upload says it applied a message past the last it said:
/// one the transport held back, or a lane's that repeats what it applied,
/// may be of a build since rolled back.
fn forward(standing: &Standing, confirmed: Confirmed) -> bool {
    matches!(confirmed, Confirmed::Applied(sequence, _)
        if standing.applied.is_none_or(|(applied, _)| sequence > applied))
}

/// The longest a replica may say it stays quiet: past a day, it says
/// nothing a dashboard waits on, and is taken as saying nothing.
const KEEPALIVE: u64 = 24 * 60 * 60 * 1000;

/// The server heard from `sender`: `upload` came, on whatever lane, saying
/// how long it stays quiet at most, and in which protocol — one that cannot
/// read a provisioning by adoption is provisioned from scratch: the first it
/// says, an earlier one than recorded whatever the upload, and a later one
/// only on its first lane, in order, where it says what it applied — an
/// upload of another lane, or held back by the transport, may be of a build
/// since rolled back: `forward`, it says it applied a message past the last
/// it said ([`forward`]). Rows of `tables` were filed from it.
async fn heard(
    conn: &mut Conn,
    sender: Uuid,
    upload: &Up,
    forward: bool,
    tables: &[&str],
) -> Result<(), Error> {
    let keepalive = Some(upload.keepalive_ms)
        .filter(|ms| (1..=KEEPALIVE).contains(ms))
        .and_then(|ms| i64::try_from(ms).ok());
    sqlx::query(&format!(
        "UPDATE sync.replicas SET last_heard_at = now(), \
                keepalive = $2::int8 * interval '1 millisecond', \
                protocol = CASE WHEN $5 OR protocol IS NULL OR $4 < protocol THEN $4 \
                                ELSE protocol END, {} \
          WHERE replica_id = $1",
        filed_now("$3")
    ))
    .bind(sender)
    .bind(keepalive)
    .bind(tables)
    .bind(i32::try_from(upload.protocol).unwrap_or(i32::MAX))
    .bind(forward)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The assignment that says a row of each table of the `tables` parameter
/// was last filed from the replica now.
fn filed_now(tables: &str) -> String {
    format!(
        "filed = CASE WHEN cardinality({tables}::text[]) = 0 THEN filed \
                      ELSE coalesce(filed, '{{}}') \
                           || (SELECT jsonb_object_agg(t, now()) FROM unnest({tables}::text[]) AS t) \
                 END"
    )
}

/// Rows of `tables` were filed from `sender` again, out of the inbox: when
/// each was last filed moves, and when the replica was last heard does not —
/// filing what it sent long ago is not hearing from it.
async fn refiled(conn: &mut Conn, sender: Uuid, tables: &[&str]) -> Result<(), Error> {
    if tables.is_empty() {
        return Ok(());
    }
    sqlx::query(&format!(
        "UPDATE sync.replicas SET {} WHERE replica_id = $1",
        filed_now("$2")
    ))
    .bind(sender)
    .bind(tables)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// What `upload` says of `sender`, filed apart from its rows: a failure of
/// it is logged, and holds back nothing else.
async fn said_apart<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    sender: Uuid,
    standing: &Standing,
    confirmed: Confirmed,
    upload: &Up,
) -> Result<(), Error> {
    crate::row::savepoint(conn).await?;
    let said = said(conn, codecs, sender, standing, confirmed, upload).await;
    if let Err(e) = crate::row::released(conn, said).await? {
        tracing::error!(%sender, "sync: what a replica said of itself could not be filed — left out: {e}");
    }
    Ok(())
}

/// The rows of `upload` filed, sent by `sender` having applied the
/// message `applied`; what of them could not be is kept in the inbox. A
/// row's upload supersedes whatever of it the inbox kept: filed, that
/// leaves; kept, it takes its place.
async fn file_rows<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    upload: &Up,
    (sender, by): (Uuid, By),
    known: &P,
    inbox: i64,
    applied: Option<i64>,
) -> Result<Vec<Filed>, Error> {
    let mut room = room(conn, (sender, by), inbox).await?;
    if let Keeping::New { parts, bytes, .. } = &mut room {
        if *parts > 0 {
            let (gone, freed) = supersede(conn, codecs, (sender, by), upload).await?;
            (*parts, *bytes) = (*parts - gone, *bytes - freed);
        }
    }
    let (filed, unfiled) = file_tables(conn, codecs, upload, sender, known, applied).await?;
    keep(conn, sender, &unfiled, &mut room).await?;
    Ok(filed)
}

/// Drops what the inbox kept of the rows `upload` from `sender` carries:
/// older versions of them, or of their deletes. What the replica's holder sent
/// and what a former one did are kept apart: neither says which of the two is
/// the newer, so neither drops the other's. Every former holder of an id is
/// one sender here: nothing tells them apart. Answers how many parts it
/// dropped, and their bytes.
async fn supersede<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    (sender, by): (Uuid, By),
    upload: &Up,
) -> Result<(i64, i64), Error> {
    let mut rows = (Vec::new(), Vec::new());
    for table in &upload.tables {
        let codec = codec_of(codecs, &table.table);
        for key in table.keys.iter().chain(&table.deletes) {
            if let Some(key) = kept_key(codec, key) {
                rows.0.push(stored(&table.table));
                rows.1.push(key);
            }
        }
    }
    Ok(sqlx::query_as(
        "WITH gone AS (DELETE FROM sync.inbox i USING unnest($2::text[], $3::text[]) AS u(t, k) \
                        WHERE i.replica_id = $1 AND i.former = $4 AND sync.digest(i.relation) = sync.digest(u.t) \
                          AND sync.digest(i.row_key) = sync.digest(u.k) AND i.relation = u.t AND i.row_key = u.k \
                        RETURNING length(i.upload) AS bytes) \
         SELECT count(*), coalesce(sum(bytes), 0)::int8 FROM gone",
    )
    .bind(sender)
    .bind(&rows.0)
    .bind(&rows.1)
    .bind(by == By::Former)
    .fetch_one(&mut *conn)
    .await?)
}

async fn file_tables<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    upload: &Up,
    sender: Uuid,
    known: &P,
    applied: Option<i64>,
) -> Result<(Vec<Filed>, Vec<Unfiled>), Error> {
    let mut filed = Vec::new();
    let mut unfiled = Vec::new();
    for table in &upload.tables {
        let Some(codec) = codec_of(codecs, &table.table) else {
            let why = "a table this server does not mirror";
            unfiled.extend(
                (0..table.upserts.len()).filter_map(|at| Unfiled::row::<P>(None, table, at, why)),
            );
            unfiled.extend(
                table
                    .deletes
                    .iter()
                    .filter_map(|key| Unfiled::delete::<P>(None, table, key.clone(), why)),
            );
            continue;
        };
        let mut written = Vec::new();
        if !table.upserts.is_empty() {
            match codec
                .apply_up(conn, table.upserts.clone(), sender, known, table.restated)
                .await
            {
                Ok(taken) => {
                    written = taken.held;
                    unfiled.extend(
                        taken
                            .rejected
                            .iter()
                            .filter_map(|r| Unfiled::row(Some(codec), table, r.at, &r.reason)),
                    );
                }
                Err(e) if e.is_transient() => return Err(e),
                Err(e) => {
                    let why = e.to_string();
                    unfiled.extend(
                        (0..table.upserts.len())
                            .filter_map(|at| Unfiled::row(Some(codec), table, at, &why)),
                    );
                }
            }
        }
        let gone = if table.deletes.is_empty() {
            Vec::new()
        } else if !codec.takes_deletes() {
            tracing::error!(
                %sender,
                table = table.table,
                "upload: deletes of a table not keyed by its replica — malformed, left out"
            );
            Vec::new()
        } else {
            let (gone, refused) = delete(
                conn,
                codec,
                &keys_of(codec, &table.deletes),
                sender,
                applied,
            )
            .await?;
            unfiled.extend(refused.into_iter().filter_map(|(key, why)| {
                let key = envelope::Key {
                    parts: key.iter().map(ToString::to_string).collect(),
                };
                Unfiled::delete(Some(codec), table, key, &why)
            }));
            gone
        };
        // What the comparison reads of a setting is its rows themselves, and
        // of the wishes their answers.
        if (setting(codec) || codec.table.name == crate::wish::TABLE)
            && (!written.is_empty() || !gone.is_empty())
        {
            held_changed(conn, sender).await?;
        }
        filed.push(Filed {
            table: table.table.clone(),
            written,
            gone,
        });
    }
    Ok((filed, unfiled))
}

/// What `upload` says of its sender: whether the server sent the message
/// it says it applied — or this database was restored from a copy that
/// never did, which ends the filing of what it says — then what it refused,
/// before what it applied, which counts as held what it did not refuse; what
/// it applied, or that it was itself restored; what it missed, what it
/// holds, and what it has not sent.
async fn said<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    sender: Uuid,
    standing: &Standing,
    confirmed: Confirmed,
    upload: &Up,
) -> Result<(), Error> {
    if let Confirmed::Unknown(sequence) = confirmed {
        return restored(conn, sender, standing.epoch, sequence).await;
    }
    rejected(conn, codecs, sender, standing, &upload.rejected).await?;
    match confirmed {
        Confirmed::Applied(sequence, nonce) => {
            acknowledge(conn, sender, standing, sequence, nonce).await?;
        }
        Confirmed::Behind(sequence) => {
            let why = format!("it says it applied {sequence}, less than it said before — restored from an older copy");
            provision_again(conn, sender, standing, &why).await?;
        }
        Confirmed::Elsewhere => {
            let why = "it follows an epoch this database never had — the database was restored \
                       from a copy older than it";
            provision_again(conn, sender, standing, why).await?;
        }
        _ => {}
    }
    gap(conn, sender, standing, upload.gap).await?;
    if let Confirmed::Applied(sequence, _) = confirmed {
        // Apart: digests that cannot be kept — the role not granted their
        // table, say — hold back nothing else the upload says.
        crate::row::savepoint(conn).await?;
        let kept = keep_digests(conn, codecs, sender, standing, upload, sequence).await;
        if let Err(e) = crate::row::released(conn, kept).await? {
            tracing::error!(%sender, "sync: a replica's digests could not be kept — not compared: {e}");
        }
    }
    if let Some(told) = &upload.backlog {
        backlog(conn, sender, told).await?;
    }
    // Said with what it applied: only what the server sealed is taken.
    if matches!(confirmed, Confirmed::Applied(..)) && !upload.versions.is_empty() {
        // Apart, as the digests: versions that cannot be kept hold back
        // nothing else the upload says.
        crate::row::savepoint(conn).await?;
        let kept = versions(conn, codecs, sender, &upload.versions).await;
        if let Err(e) = crate::row::released(conn, kept).await? {
            tracing::error!(%sender, "sync: a replica's versions could not be kept — left out: {e}");
        }
    }
    Ok(())
}

/// What a replica says of the version of each table's mapping — of the
/// tables `codecs` send down — kept, each one said the first time or
/// changed marked for the relay to look at
/// ([`crate::plan::Engine::caught_up`]): the relay, of whatever build files
/// this, judges by what it declares. The first one said is kept beside the
/// version declared as the relay last ran ([`crate::plan::Shapes`]): what
/// the replica was sent before it said any was sent at that one. A table it
/// does not say is as it was.
async fn versions<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    sender: Uuid,
    said: &[envelope::TableVersion],
) -> Result<(), Error> {
    let (tables, versions): (Vec<&str>, Vec<&str>) = said
        .iter()
        .filter(|v| {
            codecs
                .iter()
                .any(|c| c.table.mirror.sent_down() && c.table.name == v.table)
        })
        .map(|v| (v.table.as_str(), v.version.as_str()))
        .unzip();
    sqlx::query(
        "INSERT INTO sync.accepted (replica_id, relation, version, pending, first_version, \
                                    first_declared) \
         SELECT DISTINCT ON (t) $1, t, v, true, v, \
                coalesce((SELECT d.tables -> 'tables' -> t ->> 'version' \
                                 FROM sync.replicas r JOIN sync.audiences d ON d.name = r.audience \
                                WHERE r.replica_id = $1), '') \
           FROM unnest($2::text[], $3::text[]) AS s(t, v) \
          ORDER BY t \
         ON CONFLICT (replica_id, relation) DO UPDATE SET version = EXCLUDED.version, \
           said_at = now(), pending = true \
          WHERE sync.accepted.version <> EXCLUDED.version",
    )
    .bind(sender)
    .bind(&tables)
    .bind(&versions)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// What the server makes of the last message a replica says it applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Confirmed {
    /// It says nothing of one, or of one of another epoch, or one that does
    /// not parse, or whose seal is not the server's: nothing to act on.
    Nothing,
    /// A message the server sent it, by sequence and nonce.
    Applied(i64, i64),
    /// One older than the last it said it applied: the replica was
    /// restored from an older copy.
    Behind(i64),
    /// One of another epoch, from a replica the server last heard apply one
    /// of its own: a replica goes only forward, so it follows an epoch this
    /// database never had — restored from a copy older than it. Unsealed by
    /// any secret the server keeps, so it provisions that replica alone.
    Elsewhere,
    /// One the server sealed and has no record of sending it: past the last
    /// it sent it, or past every number it drew, or the sequence of one it
    /// sent with another nonce. This database is older than what the
    /// replica applied.
    Unknown(i64),
}

/// The last message `sender` says it applied, judged against what the
/// server sent it (PROTOCOL.md 5.2). A seal that is not the server's is a
/// replica that lies, or a bug: it is left out, and never resets anything.
fn confirmation(sender: Uuid, standing: &Standing, upload: &Up) -> Confirmed {
    if upload.sequence == 0 {
        return Confirmed::Nothing;
    }
    let Ok(epoch) = Uuid::parse_str(&upload.epoch) else {
        tracing::error!(%sender, epoch = stored(&upload.epoch), "upload: an epoch that is no UUID — malformed, left out");
        return Confirmed::Nothing;
    };
    if epoch != standing.epoch {
        return if standing.applied.is_some() {
            Confirmed::Elsewhere
        } else {
            Confirmed::Nothing
        };
    }
    let (Ok(sequence), Ok(nonce)) = (i64::try_from(upload.sequence), i64::try_from(upload.nonce))
    else {
        tracing::error!(%sender, sequence = upload.sequence, "upload: a sequence or nonce no message has — malformed, left out");
        return Confirmed::Nothing;
    };
    let place = (upload.sequence, upload.nonce);
    if !envelope::sealed(&standing.secret, sender, epoch, place, &upload.mac) {
        tracing::error!(%sender, sequence, "upload: it says it applied a message this server did not seal — left out");
        return Confirmed::Nothing;
    }
    let other = |known: Option<(i64, i64)>| known.is_some_and(|(s, n)| s == sequence && n != nonce);
    let past = standing
        .last
        .map_or(sequence > standing.drawn, |(last, _)| sequence > last);
    if past || other(standing.last) || other(standing.applied) {
        return Confirmed::Unknown(sequence);
    }
    if standing
        .applied
        .is_some_and(|(applied, _)| sequence < applied)
    {
        return Confirmed::Behind(sequence);
    }
    Confirmed::Applied(sequence, nonce)
}

/// What the server records of a sender.
#[derive(Default, sqlx::FromRow)]
struct Recorded {
    last: Option<i64>,
    last_nonce: Option<i64>,
    applied: Option<i64>,
    applied_nonce: Option<i64>,
    snapshot: Option<i64>,
    snapshot_end: Option<i64>,
}

/// Takes `sender`'s row of the replicas for the caller's transaction, so its
/// filings — of uploads, or of the inbox — run one after the other. A sender
/// the relay never saw has a row all the same.
async fn one_at_a_time(conn: &mut Conn, sender: Uuid) -> Result<(), Error> {
    sqlx::query(
        "INSERT INTO sync.replicas (replica_id) VALUES ($1) \
         ON CONFLICT (replica_id) DO UPDATE SET replica_id = EXCLUDED.replica_id",
    )
    .bind(sender)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn standing(conn: &mut Conn, sender: Uuid) -> Result<Standing, Error> {
    let (epoch, secret): (Uuid, Vec<u8>) = sqlx::query_as("SELECT epoch, secret FROM sync.epoch")
        .fetch_one(&mut *conn)
        .await?;
    let drawn: i64 = sqlx::query_scalar(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM sync.messages",
    )
    .fetch_one(&mut *conn)
    .await?;
    one_at_a_time(conn, sender).await?;
    let recorded: Recorded = sqlx::query_as(
        "SELECT c.last_sequence AS last, c.last_nonce, \
                CASE WHEN r.applied_epoch = $2 THEN r.applied_sequence END AS applied, \
                CASE WHEN r.applied_epoch = $2 THEN r.applied_nonce END AS applied_nonce, \
                c.snapshot_sequence AS snapshot, c.snapshot_end \
           FROM sync.replicas r LEFT JOIN sync.chains c USING (replica_id) \
          WHERE r.replica_id = $1 FOR UPDATE OF r",
    )
    .bind(sender)
    .bind(epoch)
    .fetch_optional(&mut *conn)
    .await?
    .unwrap_or_default();
    let pair = |s: Option<i64>, n: Option<i64>| s.map(|s| (s, n.unwrap_or_default()));
    Ok(Standing {
        epoch,
        secret,
        drawn,
        last: pair(recorded.last, recorded.last_nonce),
        applied: pair(recorded.applied, recorded.applied_nonce),
        snapshot: recorded.snapshot,
        snapshot_end: recorded.snapshot_end,
    })
}

/// The server letting go of `keys`, rows `sender` deleted — of its own rows
/// only — each it refuses for its data (a row of the server's that still
/// points at it) answered apart with why, so one refused delete holds back
/// nothing else. Let go of or not, `sender` holds them no more, and has
/// none on its way back: what it says it holds next leaves them out, and a
/// row the server kept is sent it again — but for a row a message it had
/// not applied, `applied`, carries since. That one it may take again, so it
/// stays held, and the server's own delete of it reaches the replica after
/// it. Not knowing what `sender` had applied —
/// a part the inbox kept, filed again — every row stays held: a delete of a
/// row a replica does not hold changes nothing there.
async fn delete<P: Sync + 'static>(
    conn: &mut Conn,
    codec: &Codec<P>,
    keys: &[Key],
    sender: Uuid,
    applied: Option<i64>,
) -> Result<(Vec<Key>, Vec<(Key, String)>), Error> {
    if keys.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let (gone, refused) = match delete_guarded(conn, codec, keys, sender).await? {
        Ok(gone) => (gone, Vec::new()),
        Err(_) => {
            let mut gone = Vec::new();
            let mut refused = Vec::new();
            for key in keys {
                match delete_guarded(conn, codec, std::slice::from_ref(key), sender).await? {
                    Ok(one) => gone.extend(one),
                    Err(e) => refused.push((key.clone(), e.to_string())),
                }
            }
            (gone, refused)
        }
    };
    let kept: Vec<String> = refused.iter().map(|(key, _)| key_text(key)).collect();
    let let_go: Vec<String> = gone.iter().map(key_text).chain(kept.clone()).collect();
    let held = sqlx::query(
        "DELETE FROM sync.held \
          WHERE replica_id = $1 AND relation = $2 AND row_key = ANY($3) AND sequence <= $4",
    )
    .bind(sender)
    .bind(codec.table.name)
    .bind(&let_go)
    .bind(applied)
    .execute(&mut *conn)
    .await?;
    if held.rows_affected() > 0 {
        held_changed(conn, sender).await?;
    }
    sqlx::query(
        "DELETE FROM sync.gone WHERE replica_id = $1 AND relation = $2 AND row_key = ANY($3)",
    )
    .bind(sender)
    .bind(codec.table.name)
    .bind(&let_go)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO sync.notes (kind, relation, row_key) \
         SELECT 'retry', $1, k FROM unnest($2::text[]) AS k \
          WHERE NOT EXISTS (SELECT 1 FROM sync.notes n \
                             WHERE n.done_at IS NULL AND n.kind = 'retry' \
                               AND n.relation = $1 AND n.row_key = k)",
    )
    .bind(codec.table.name)
    .bind(&kept)
    .execute(&mut *conn)
    .await?;
    Ok((gone, refused))
}

/// One delete in a savepoint: a refusal comes back as the inner error with
/// the transaction still usable; a transient failure is the outer one.
async fn delete_guarded<P: Sync + 'static>(
    conn: &mut Conn,
    codec: &Codec<P>,
    keys: &[Key],
    sender: Uuid,
) -> Result<Result<Vec<Key>, Error>, Error> {
    sqlx::query("SAVEPOINT sync_filing")
        .execute(&mut *conn)
        .await?;
    let result = codec.delete_up(conn, keys, sender).await;
    if result.is_err() {
        sqlx::query("ROLLBACK TO SAVEPOINT sync_filing")
            .execute(&mut *conn)
            .await?;
    }
    sqlx::query("RELEASE SAVEPOINT sync_filing")
        .execute(&mut *conn)
        .await?;
    match result {
        Err(e) if e.is_transient() => Err(e),
        other => Ok(other),
    }
}

/// Rows `replica` reported it could not take, or let go of: each refused —
/// still held, for what takes rows back, and not for what it holds — and
/// quarantined, so a retry after a fix sends it, or its delete, again. A
/// row it held back — one of its own it deleted, whose delete the server
/// had not filed when the row reached it — is set aside the same way, as
/// nothing a fix cures: the retry sends it again should the server keep
/// it, and no alarm is raised. Only
/// a refusal of the last message that carried the row: one of an older
/// message (a newer version went since), or of another epoch, names
/// nothing; one of a delete re-records the row it could not let go of. A
/// rejection of anything else — a table the server does not send, no key
/// or one that is not the table's, a message never sent it — is malformed.
async fn rejected<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    replica: Uuid,
    standing: &Standing,
    rejected: &[envelope::Rejected],
) -> Result<(), Error> {
    let mut refused = false;
    for row in rejected {
        let Some(codec) = codec_of(codecs, &row.table).filter(|c| c.sent_down()) else {
            tracing::error!(%replica, table = stored(&row.table), "upload: a rejection of a table this server does not send — malformed, left out");
            continue;
        };
        let Some(key) = row
            .key
            .as_ref()
            .and_then(|key| keys_of(codec, std::slice::from_ref(key)).pop())
        else {
            tracing::error!(%replica, table = row.table, "upload: a rejection without a key of its table — malformed, left out");
            continue;
        };
        let key = key_text(&key);
        if Uuid::parse_str(&row.epoch).ok() != Some(standing.epoch) {
            tracing::debug!(%replica, table = row.table, key, "upload: a rejection of another epoch's message — left out");
            continue;
        }
        let Some(sequence) = i64::try_from(row.sequence)
            .ok()
            .filter(|s| *s > 0 && standing.last.is_some_and(|(last, _)| *s <= last))
        else {
            tracing::error!(%replica, table = row.table, key, sequence = row.sequence, "upload: a rejection of a message never sent it — malformed, left out");
            continue;
        };
        if standing.snapshot.is_some_and(|began| sequence < began) {
            tracing::debug!(%replica, table = row.table, key, "upload: a rejection from before its last provisioning — left out");
            continue;
        }
        let Some(changed) =
            refuse(conn, replica, standing, codec.table.name, &key, sequence).await?
        else {
            tracing::debug!(%replica, table = row.table, key, "upload: a rejection of a version that no longer matters — left out");
            continue;
        };
        refused |= changed;
        let (cause, said) = if row.held_back {
            ("held_back", "held back")
        } else {
            ("replica", "rejected")
        };
        let reason = stored(&format!("{said} by the replica: {}", row.reason));
        sqlx::query(
            "INSERT INTO sync.quarantine AS q (replica_id, relation, row_key, cause, reason) \
             VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (replica_id, relation, row_key) DO UPDATE SET cause = EXCLUDED.cause, \
               reason = EXCLUDED.reason, last_at = now(), attempts = q.attempts + 1, carried = NULL",
        )
        .bind(replica)
        .bind(codec.table.name)
        .bind(&key)
        .bind(cause)
        .bind(&reason)
        .execute(&mut *conn)
        .await?;
        if row.held_back {
            tracing::debug!(%replica, table = row.table, key, "upload: a row of the replica's own it deleted, held back until the delete is filed — sent again on the next retry");
        } else {
            tracing::error!(
                %replica,
                table = row.table,
                key,
                reason,
                "sync: a replica could not take a row, or let it go — quarantined until a fix lets it through"
            );
        }
    }
    if refused {
        held_changed(conn, replica).await?;
    }
    Ok(())
}

/// Records `key` of `table` refused by `replica`'s message `sequence`, as
/// that message left the row: held — unless a later message carried it
/// since — or taken back by it, which the replica could not carry out, or
/// swept by the end of its snapshot, which it could not either — a row it
/// was to let go of noted as it was then. Answers whether it was — and
/// whether that changed what a comparison reads ([`held_keys`]: the rows
/// held, but those refused), which only a row held and counted, now
/// refused, does: not a refusal recorded before, filed again, nor a row
/// recorded held again, refused, that the comparison never counted; `None`
/// for any other row the message did not concern.
async fn refuse(
    conn: &mut Conn,
    replica: Uuid,
    standing: &Standing,
    table: &str,
    key: &str,
    sequence: i64,
) -> Result<Option<bool>, Error> {
    let held: Option<(i64, bool)> = sqlx::query_as(&format!(
        "SELECT sequence, {REFUSED} FROM sync.held h \
          WHERE replica_id = $1 AND relation = $2 AND row_key = $3 FOR UPDATE"
    ))
    .bind(replica)
    .bind(table)
    .bind(key)
    .fetch_optional(&mut *conn)
    .await?;
    match held {
        Some((carried, _)) if carried != sequence => Ok(None),
        // Refused from now on, if it was not: counted no more.
        Some((_, refused)) => {
            sqlx::query(
                "UPDATE sync.held SET refused = $4 \
                  WHERE replica_id = $1 AND relation = $2 AND row_key = $3 \
                    AND refused IS DISTINCT FROM $4",
            )
            .bind(replica)
            .bind(table)
            .bind(key)
            .bind(sequence)
            .execute(&mut *conn)
            .await?;
            Ok(Some(!refused))
        }
        // It keeps the row it was to let go of, as it was noted then.
        None => {
            let noted: Option<i64> = sqlx::query_scalar(
                "DELETE FROM sync.gone \
                  WHERE replica_id = $1 AND relation = $2 AND row_key = $3 AND sequence = $4 \
                 RETURNING noted",
            )
            .bind(replica)
            .bind(table)
            .bind(key)
            .bind(sequence)
            .fetch_optional(&mut *conn)
            .await?;
            if noted.is_none() && standing.snapshot_end != Some(sequence) {
                return Ok(None);
            }
            // Held again, refused: a row the comparison did not count, and
            // counts no more than before — nor goes again for a version.
            let held = sqlx::query(
                "INSERT INTO sync.held (replica_id, relation, row_key, noted, sequence, refused, \
                                        lagged) \
                 VALUES ($1, $2, $3, $5, $4, $4, false) \
                 ON CONFLICT (replica_id, relation, row_key) DO NOTHING",
            )
            .bind(replica)
            .bind(table)
            .bind(key)
            .bind(sequence)
            .bind(noted.unwrap_or_default())
            .execute(&mut *conn)
            .await?;
            if held.rows_affected() > 0 {
                return Ok(Some(false));
            }
            // A pass sent it the row again meanwhile, and recorded it held:
            // refused all the same, which may change what a comparison reads.
            sqlx::query(
                "UPDATE sync.held SET refused = $4 \
                  WHERE replica_id = $1 AND relation = $2 AND row_key = $3",
            )
            .bind(replica)
            .bind(table)
            .bind(key)
            .bind(sequence)
            .execute(&mut *conn)
            .await?;
            Ok(Some(true))
        }
    }
}

/// Records that `replica` applied every message up to `sequence` — nonce
/// `nonce` — of the server's epoch, as [`confirmation`] found it sent: the
/// rows those messages carried are held from now on. Caught up, it has
/// stayed silent no more.
async fn acknowledge(
    conn: &mut Conn,
    replica: Uuid,
    standing: &Standing,
    sequence: i64,
    nonce: i64,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE sync.replicas SET applied_epoch = $2, applied_sequence = $3, applied_nonce = $4, \
           applied_at = now(), \
           heals = CASE WHEN $3 >= (SELECT last_sequence FROM sync.chains WHERE replica_id = $1) \
                        THEN 0 ELSE heals END \
         WHERE replica_id = $1 AND (applied_epoch IS DISTINCT FROM $2 \
                                    OR applied_sequence IS NULL OR applied_sequence < $3)",
    )
    .bind(replica)
    .bind(standing.epoch)
    .bind(sequence)
    .bind(nonce)
    .execute(&mut *conn)
    .await?;
    for sql in [
        "DELETE FROM sync.gone WHERE replica_id = $1 AND sequence <= $2",
        "DELETE FROM sync.sent WHERE replica_id = $1 AND sequence <= $2",
    ] {
        sqlx::query(sql)
            .bind(replica)
            .bind(sequence)
            .execute(&mut *conn)
            .await?;
    }
    // A row it refused is taken once it applied a later message carrying it.
    sqlx::query(
        "UPDATE sync.held SET refused = NULL \
          WHERE replica_id = $1 AND refused IS NOT NULL AND sequence > refused AND sequence <= $2",
    )
    .bind(replica)
    .bind(sequence)
    .execute(&mut *conn)
    .await?;
    // A row set aside for it leaves the quarantine once it applied the
    // message that carried it again — not when it is sent: it may refuse it
    // again, and an older version it applied says nothing of this one.
    sqlx::query(
        "DELETE FROM sync.quarantine q USING sync.replicas r \
          WHERE q.replica_id = $1 AND r.replica_id = q.replica_id AND r.applied_epoch = $2 \
            AND q.carried <= r.applied_sequence",
    )
    .bind(replica)
    .bind(standing.epoch)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// This database is older than what `replica` applied — restored from a
/// copy — so what it records of every replica is too: it takes a new epoch,
/// and a new secret to seal it, unless a filing at once took it already;
/// drops every outbox, and provisions every replica again. Messages of the
/// old epoch still on their way are a server's a replica no longer follows.
async fn restored(conn: &mut Conn, replica: Uuid, epoch: Uuid, sequence: i64) -> Result<(), Error> {
    let rotated = sqlx::query(
        "UPDATE sync.epoch SET epoch = gen_random_uuid(), \
           secret = uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()) \
         WHERE epoch = $1",
    )
    .bind(epoch)
    .execute(&mut *conn)
    .await?;
    if rotated.rows_affected() == 0 {
        return Ok(());
    }
    tracing::error!(
        %replica,
        sequence,
        "sync ALARM: a replica applied a message this database has no record of sending it — \
         it was restored from an older copy; a new epoch begins and every replica is provisioned \
         again"
    );
    for sql in [
        "DELETE FROM sync.outbox",
        "DELETE FROM sync.bodies",
        "DELETE FROM sync.gone",
        "UPDATE sync.chains SET last_sequence = NULL, last_nonce = NULL, snapshot_sequence = NULL, \
           snapshot_end = NULL",
    ] {
        sqlx::query(sql).execute(&mut *conn).await?;
    }
    // Every replica the engine knows of: one not live is sent nothing.
    let known: Vec<Uuid> = sqlx::query_scalar("SELECT replica_id FROM sync.replicas")
        .fetch_all(&mut *conn)
        .await?;
    for replica in known {
        resync(conn, replica).await?;
    }
    Ok(())
}

/// `replica` holds less than the server records — `why` — and is
/// provisioned again, unless a snapshot written for it since the last it
/// said it applied is on its way, which replaces whatever it holds.
async fn provision_again(
    conn: &mut Conn,
    replica: Uuid,
    standing: &Standing,
    why: &str,
) -> Result<(), Error> {
    let applied = standing.applied.map_or(0, |(s, _)| s);
    if standing.snapshot.is_some_and(|began| began > applied) {
        tracing::debug!(%replica, why, "sync: a replica that holds less has its snapshot on the way");
        return Ok(());
    }
    asked(conn, replica, why).await
}

/// `replica` says it missed a message — `gap`, the newest it could not
/// follow, 0 for none: it applies nothing more until a snapshot begins, so
/// it is provisioned again, unless one that began after that message is on
/// its way. A message past every one sent it is none it could have missed.
async fn gap(conn: &mut Conn, replica: Uuid, standing: &Standing, gap: u64) -> Result<(), Error> {
    if gap == 0 {
        return Ok(());
    }
    let missed = i64::try_from(gap).unwrap_or(i64::MAX);
    if standing
        .last
        .map_or(missed > standing.drawn, |(last, _)| missed > last)
    {
        tracing::error!(%replica, gap, "upload: a gap past every message sent it — malformed, left out");
        return Ok(());
    }
    if standing.snapshot.is_some_and(|began| began > missed) {
        tracing::debug!(%replica, "sync: a replica that missed a message has its snapshot on the way");
        return Ok(());
    }
    asked(conn, replica, &format!("it missed message {missed}")).await
}

/// How long a replica waits between the provisionings it asks for itself:
/// the first, doubling with every one it asks for while it keeps asking, up
/// to 32 times the first.
const ASKED: std::time::Duration = std::time::Duration::from_secs(60);

/// Provisions `replica` again, `why` as it says it — it missed a message,
/// or holds less than recorded — but not sooner than it may ask: what it
/// says of itself is not sealed, and a replica that says it on every upload
/// must not have the server send it everything on every round trip. One
/// that asks too soon is provisioned once it may, its provisioning noted
/// for then.
async fn asked(conn: &mut Conn, replica: Uuid, why: &str) -> Result<(), Error> {
    let due: Option<Option<DateTime<Utc>>> = sqlx::query_scalar(
        "SELECT CASE WHEN asked_at > now() - make_interval(secs => $2 * power(2, least(asks - 1, 5))) \
                     THEN asked_at + make_interval(secs => $2 * power(2, least(asks - 1, 5))) END \
           FROM sync.replicas WHERE replica_id = $1",
    )
    .bind(replica)
    .bind(ASKED.as_secs_f64())
    .fetch_optional(&mut *conn)
    .await?;
    let noted = match due.flatten() {
        None => resync(conn, replica).await?,
        Some(at) => {
            // Asked for then: what it asks after waits from then.
            let deferred = sqlx::query(
                "WITH noted AS ( \
                     INSERT INTO sync.notes (kind, replica_id, partition_id, noted_at) \
                     SELECT 'resync', $1, partition_id, $2 FROM sync.replicas WHERE replica_id = $1 \
                        AND (NOT EXISTS (SELECT 1 FROM sync.notes p WHERE p.kind = 'resync' \
                                            AND p.replica_id = $1 AND p.done_at IS NULL) \
                             OR adopting IS NOT NULL) \
                     RETURNING replica_id) \
                 UPDATE sync.replicas r SET asked_at = $2, asks = r.asks + 1 \
                   FROM noted n WHERE r.replica_id = n.replica_id",
            )
            .bind(replica)
            .bind(at)
            .execute(&mut *conn)
            .await?;
            if deferred.rows_affected() > 0 {
                tracing::warn!(%replica, why, %at, "sync: a replica asks to be provisioned again too soon after the last time — it is, then");
            }
            return Ok(());
        }
    };
    if !noted {
        return Ok(());
    }
    tracing::warn!(%replica, why, "sync: a replica holds less than recorded — it is provisioned again");
    // Quiet long enough, it starts over.
    sqlx::query(
        "UPDATE sync.replicas SET asked_at = now(), \
           asks = CASE WHEN asked_at < now() - make_interval(secs => $2 * 64) THEN 1 \
                       ELSE asks + 1 END \
         WHERE replica_id = $1",
    )
    .bind(replica)
    .bind(ASKED.as_secs_f64())
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// What a replica says it holds of one table, as the server keeps it until
/// it is compared: a digest's fields.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct HeldThere {
    table: String,
    count: u64,
    fingerprint: u64,
}

impl From<&envelope::Digest> for HeldThere {
    fn from(digest: &envelope::Digest) -> Self {
        HeldThere {
            table: digest.table.clone(),
            count: digest.count,
            fingerprint: digest.fingerprint,
        }
    }
}

/// Keeps what `replica` says it holds — `upload`'s digests, read having
/// applied the message `applied` — for the relay to compare with what the
/// server records ([`compare`]): the filing reads nothing of what it holds,
/// which for a large replica takes longer than a filing may. Only digests
/// due: once the replica has applied every message recorded for it —
/// `applied`, the last it confirmed, is the last the server sent it; with a
/// message on its way they would differ for nothing, and the next digests
/// are compared instead. A table this server does not send, nor holds the
/// settings of — of a later build's, or one it no longer sends — is the
/// replica's own to hold, and not kept; digests of one table twice are
/// malformed, and none is; digests of no table it compares are nothing to
/// compare, and leave those waiting be. The latest digests of a replica
/// replace any not compared yet, in their place: digests that keep coming
/// wait no longer for it. Kept however lately the replica was compared, or
/// while it is: [`claim`] takes them once due.
async fn keep_digests<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    replica: Uuid,
    standing: &Standing,
    upload: &Up,
    applied: i64,
) -> Result<(), Error> {
    if upload.digests.is_empty() {
        return Ok(());
    }
    let mut tables = std::collections::BTreeSet::new();
    for digest in &upload.digests {
        if !tables.insert(digest.table.as_str()) {
            tracing::error!(%replica, table = stored(&digest.table), "upload: digests of one table twice — malformed, not compared");
            return Ok(());
        }
    }
    if standing.last.map(|(last, _)| last) != Some(applied) {
        tracing::debug!(%replica, "sync: digests taken with messages still on their way — not compared");
        return Ok(());
    }
    let digests: Vec<HeldThere> = upload
        .digests
        .iter()
        .filter(|d| codec_of(codecs, &d.table).is_some_and(|c| c.sent_down() || setting(c)))
        .map(HeldThere::from)
        .collect();
    // None of a table it compares: nothing to compare, and digests waiting
    // stay — an empty list would compare nothing in their place.
    if digests.is_empty() {
        tracing::debug!(%replica, "sync: digests of no table the server compares — not kept");
        return Ok(());
    }
    // Kept with what the server records of the replica as this upload
    // left it — every change of the upload's own before them: compared only
    // while no later upload changed it (see `claim`).
    sqlx::query(
        "INSERT INTO sync.digests (replica_id, applied, digests, received_at, held_changes) \
         SELECT $1, $2, $3, now(), held_changes FROM sync.replicas WHERE replica_id = $1 \
         ON CONFLICT (replica_id) DO UPDATE SET applied = EXCLUDED.applied, \
           digests = EXCLUDED.digests, held_changes = EXCLUDED.held_changes",
    )
    .bind(replica)
    .bind(applied)
    .bind(sqlx::types::Json(&digests))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Whether `codec`'s table is a setting: the server compares the rows it
/// holds of a replica, not what it sent it.
fn setting<P: Sync + 'static>(codec: &Codec<P>) -> bool {
    codec.table.mirror == crate::row::Mirror::Setting
}

/// What the server compares `replica`'s digests with changed by what it
/// uploaded — a row it held let go of, a row it refused, a row of a setting
/// of its own or an answer to a wish written or deleted — rather than by a
/// message sent it: digests
/// it read before are compared no more. Any other upload, however often it
/// comes, leaves them be.
///
/// `sync.replicas.held_changes` is kept by hand, here, with no trigger
/// behind it: whatever a filing changes of what [`differing`] reads of a
/// replica calls this in the same transaction, or digests read before it
/// would be compared with what they never saw, and the replica provisioned
/// again for nothing. Those places are:
/// - [`file_tables`]: a row of a setting of the replica's own, or of the
///   wishes (whose answers are compared), written or deleted;
/// - [`delete`]: a row `sync.held` records the replica holding let go of —
///   deleted by it, or a delete of it refused;
/// - [`rejected`]: a row the replica held, counted, that it refused, which a
///   comparison leaves out — not one refused already, filed again, nor one
///   it was to let go of, held again refused, which no comparison counted.
///
/// A place added that changes `sync.held`, the rows of a setting, or the
/// wishes, on behalf of an upload, is added here.
async fn held_changed(conn: &mut Conn, replica: Uuid) -> Result<(), Error> {
    sqlx::query("UPDATE sync.replicas SET held_changes = held_changes + 1 WHERE replica_id = $1")
        .bind(replica)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Digests of `replica` kept to be compared and dropped out of date — the
/// server sent it more, or an upload of it changed what they are compared
/// with ([`held_changed`]), before they were claimed, while they were read,
/// or before a difference they showed was acted on: counted, for a status
/// to show; a replica whose count keeps rising is never compared. Digests
/// replaced by later ones, or not kept at all, are not dropped.
async fn dropped(conn: &mut Conn, replica: Uuid) -> Result<(), Error> {
    sqlx::query(
        "UPDATE sync.replicas SET digests_dropped = digests_dropped + 1,                 digests_dropped_at = now()           WHERE replica_id = $1",
    )
    .bind(replica)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Digests [`keep_digests`] kept, claimed to be compared.
#[derive(Debug)]
pub(crate) struct Claimed {
    /// The replica that sent them.
    pub(crate) replica: Uuid,
    applied: i64,
    digests: Vec<HeldThere>,
    held_changes: i64,
    /// When the replica was compared before this claim counted it compared.
    compared_before: Option<DateTime<Utc>>,
    /// Whether a comparison of it failed since the last that ran.
    failed: bool,
}

/// Digests waiting to be compared, and whether they still say what the
/// replica holds as the server records it now (see [`claim`]).
#[derive(sqlx::FromRow)]
struct Waiting {
    replica_id: Uuid,
    applied: i64,
    digests: sqlx::types::JsonValue,
    held_changes: i64,
    compared_at: Option<DateTime<Utc>>,
    failed: bool,
}

/// Claims, in the caller's transaction — one of its own, committed before
/// they are compared — the digests that waited longest to be compared, of
/// `only` when given, of a replica due: not compared within [`COMPARED`],
/// however often it sends them — a comparison reads what it holds whole.
/// Digests of a replica not due — compared a moment ago, or being compared
/// now — are not claimed: they wait, in their place, until it is, and the
/// latest it sends meanwhile replace them ([`keep_digests`]). Claimed, they
/// leave the queue, and the replica counts as compared now, so that a
/// comparison that fails is not tried again before [`COMPARED`] — what the
/// digests it sends next bring is, once due; one that finds them out of
/// date gives that back ([`compare`]). Digests the replica or the server
/// moved on from — a later upload from it let go of rows it held then,
/// refused one, wrote a setting or answered a wish ([`held_changed`]), or
/// the server sent it more — leave unclaimed, counted dropped
/// ([`dropped`]), and the next are compared instead; any other upload
/// leaves them be, however often it comes. A replica being filed is passed
/// over, and its digests claimed once its filing is done; `None` when no
/// digests due wait.
pub(crate) async fn claim(conn: &mut Conn, only: Option<Uuid>) -> Result<Option<Claimed>, Error> {
    loop {
        let waiting: Option<Waiting> = sqlx::query_as(
            "SELECT d.replica_id, d.applied, d.digests, d.held_changes, r.compared_at, \
                    r.compare_failed_at IS NOT NULL AS failed \
               FROM sync.digests d JOIN sync.replicas r ON r.replica_id = d.replica_id \
              WHERE ($1::uuid IS NULL OR d.replica_id = $1) \
                AND (r.compared_at IS NULL \
                     OR r.compared_at <= now() - make_interval(secs => $2)) \
              ORDER BY d.received_at LIMIT 1 \
                FOR UPDATE OF d, r SKIP LOCKED",
        )
        .bind(only)
        .bind(COMPARED.as_secs_f64())
        .fetch_optional(&mut *conn)
        .await?;
        let Some(Waiting {
            replica_id: replica,
            applied,
            digests,
            held_changes,
            compared_at,
            failed,
        }) = waiting
        else {
            return Ok(None);
        };
        sqlx::query("DELETE FROM sync.digests WHERE replica_id = $1")
            .bind(replica)
            .execute(&mut *conn)
            .await?;
        // Kept by a build that kept them otherwise: they leave all the same,
        // and hold back no other replica's.
        let digests = match serde_json::from_value(digests) {
            Ok(digests) => digests,
            Err(e) => {
                tracing::error!(%replica, "sync: digests kept as this build does not read them — not compared: {e}");
                continue;
            }
        };
        let claimed = Claimed {
            replica,
            applied,
            digests,
            held_changes,
            compared_before: compared_at,
            failed,
        };
        if !current(conn, &claimed).await? {
            tracing::debug!(%replica, "sync: digests the replica or the server moved on from — not compared");
            dropped(conn, replica).await?;
            continue;
        }
        sqlx::query("UPDATE sync.replicas SET compared_at = now() WHERE replica_id = $1")
            .bind(replica)
            .execute(&mut *conn)
            .await?;
        return Ok(Some(claimed));
    }
}

/// Compares what a replica says it holds — `claimed` — with what the server
/// records it holds, and provisions it again from scratch where they
/// differ: the backstop for whatever else went wrong. The digests are read
/// in a snapshot of their own, and acted on, in no longer than `timeout` —
/// each statement bounded by what is left of it, so none outlives it — and
/// compared only as the server's record stood when they came: a pass that
/// sent the replica more since, or a later upload from it that changed what
/// they are compared with ([`held_changed`]), and they are dropped — nor is
/// the replica provisioned again for them. Dropped before they are read to
/// the end, the replica counts as compared when it last was; dropped once
/// read, only what they showed is ([`drifted`]): it was compared. Rows it refused are left out, as it leaves them out. Digests that
/// differ again within a day of the last provisioning they caused are a bug
/// another one would not cure: logged, not acted on. Transactions of
/// `pool`'s, as `role` when given; answers the tables that differed.
pub(crate) async fn compare<P: Sync + 'static>(
    pool: &sqlx::PgPool,
    role: Option<&str>,
    codecs: &[Codec<P>],
    claimed: &Claimed,
    timeout: std::time::Duration,
) -> Result<Vec<String>, Error> {
    use crate::run::server::begin;
    let deadline = Deadline::after(timeout)?;
    let mut tx = begin(
        pool,
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
        role,
    )
    .await?;
    let compared = differing(&mut tx, codecs, claimed, &deadline).await?;
    tx.commit().await?;
    let Some(Compared { differ, read }) = compared else {
        // Nothing compared: the replica counts as compared when it did,
        // and its next digests are taken; these were dropped out of date,
        // and a failure before stays.
        let mut tx = begin(pool, "BEGIN", role).await?;
        deadline.bound(&mut tx).await?;
        sqlx::query("UPDATE sync.replicas SET compared_at = $2 WHERE replica_id = $1")
            .bind(claimed.replica)
            .bind(claimed.compared_before)
            .execute(&mut *tx)
            .await?;
        dropped(&mut tx, claimed.replica).await?;
        tx.commit().await?;
        return Ok(Vec::new());
    };
    // Nothing to act on, nor a failure to clear: none before, or no table
    // read — every one passed over — which compares nothing.
    if differ.is_empty() && !(claimed.failed && read) {
        return Ok(differ);
    }
    let mut tx = begin(pool, "BEGIN", role).await?;
    let differ = drifted(&mut tx, claimed, differ, &deadline).await?;
    tx.commit().await?;
    Ok(differ)
}

/// Keys read from `sync.held` at once, by the key: so many make a short
/// statement.
const HELD_BATCH: i64 = 10_000;

/// When a comparison must be done by: every statement it makes is bounded
/// by what is left, so the database cancels the one that would outlive it.
struct Deadline(std::time::Instant);

impl Deadline {
    /// `timeout` from now.
    fn after(timeout: std::time::Duration) -> Result<Self, Error> {
        std::time::Instant::now()
            .checked_add(timeout)
            .map(Deadline)
            .ok_or_else(|| Error::Misuse(format!("a comparison may take {timeout:?}: too long")))
    }

    /// The statements that follow in the caller's transaction — until the
    /// next bound — may run until the deadline, and a millisecond at least.
    async fn bound(&self, conn: &mut Conn) -> Result<(), Error> {
        let left = self
            .0
            .saturating_duration_since(std::time::Instant::now())
            .as_millis()
            .max(1);
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(left.to_string())
            .execute(&mut *conn)
            .await?;
        Ok(())
    }
}

/// Whether `claimed` still say what the replica holds as the server records
/// it, in the caller's transaction: the server sent it nothing since, and no
/// upload of it changed what they are compared with ([`held_changed`]).
async fn current(conn: &mut Conn, claimed: &Claimed) -> Result<bool, Error> {
    let (last, changes): (Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT (SELECT last_sequence FROM sync.chains WHERE replica_id = $1), \
                (SELECT held_changes FROM sync.replicas WHERE replica_id = $1)",
    )
    .bind(claimed.replica)
    .fetch_one(&mut *conn)
    .await?;
    Ok(last == Some(claimed.applied) && changes == Some(claimed.held_changes))
}

/// What a comparison of digests found.
struct Compared {
    /// The tables they say otherwise than the server records.
    differ: Vec<String>,
    /// Whether it read any table: every one passed over — a setting or the
    /// answers with uploads of them not filed, a wish changing, a table this
    /// build no longer sends — compares nothing, and clears no failure.
    read: bool,
}

/// The tables `claimed` says otherwise than the server records, read in
/// the caller's snapshot by `deadline`; `None` when the replica or the server
/// moved on since they came, and they are not compared.
async fn differing<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    claimed: &Claimed,
    deadline: &Deadline,
) -> Result<Option<Compared>, Error> {
    let replica = claimed.replica;
    deadline.bound(conn).await?;
    if !current(conn, claimed).await? {
        tracing::debug!(%replica, "sync: digests the replica or the server moved on from — not compared");
        return Ok(None);
    }
    // What the server keeps of the replica's uploads, unfiled until a fix:
    // a setting or the answers it has not filed all of are not compared,
    // as the replica leaves out a table of which it wrote what is not filed.
    deadline.bound(conn).await?;
    let kept: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT relation FROM sync.inbox WHERE replica_id = $1")
            .bind(replica)
            .fetch_all(&mut *conn)
            .await?;
    let mut differ = Vec::new();
    let mut read = false;
    for digest in &claimed.digests {
        // A table this build no longer sends, nor holds as a setting.
        let Some(codec) = codec_of(codecs, &digest.table).filter(|c| c.sent_down() || setting(c))
        else {
            continue;
        };
        // A setting is compared as the server holds the replica's rows of
        // it, and the wishes as their answers too: either may differ after
        // a restore no message down revealed.
        let wishes = codec.table.name == crate::wish::TABLE;
        if (setting(codec) || wishes) && kept.contains(&digest.table) {
            continue;
        }
        // A wish the replica holds, wished again or withdrawn since: its
        // answer is read as the server holds it now, and the change has not
        // gone yet — the next digests are compared instead. One parked is
        // not on its way, and compared.
        if wishes {
            deadline.bound(conn).await?;
            let changing: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM sync.held h JOIN sync.notes n \
                                  ON n.relation = h.relation AND n.row_key = h.row_key \
                                 WHERE h.replica_id = $1 AND h.relation = $2 \
                                   AND n.kind IN ('row', 'retry') AND n.done_at IS NULL \
                                   AND n.parked_at IS NULL)",
            )
            .bind(replica)
            .bind(codec.table.name)
            .fetch_one(&mut *conn)
            .await?;
            if changing {
                tracing::debug!(%replica, "sync: a wish the replica holds changed, and the change has not gone — its answers not compared");
                continue;
            }
        }
        read = true;
        let keys = if setting(codec) {
            deadline.bound(conn).await?;
            codec.versions(conn, Some(replica)).await?
        } else {
            let mut keys = held_keys(conn, replica, codec.table.name, deadline).await?;
            if wishes {
                let batch = usize::try_from(HELD_BATCH).unwrap_or(usize::MAX);
                let mut answered = Vec::with_capacity(keys.len());
                while !keys.is_empty() {
                    let rest = keys.split_off(keys.len().min(batch));
                    deadline.bound(conn).await?;
                    answered.extend(crate::wish::answers(conn, keys).await?);
                    keys = rest;
                }
                answered
            } else {
                keys
            }
        };
        let count = keys.len() as u64;
        if count != digest.count || fingerprint(keys).await? != digest.fingerprint {
            tracing::error!(
                %replica,
                table = digest.table,
                held_here = count,
                held_there = digest.count,
                "sync: a replica holds other than what the server records"
            );
            differ.push(digest.table.clone());
        }
    }
    Ok(Some(Compared { differ, read }))
}

/// The fingerprint of `keys`, taken on a thread of its own: sorting a
/// million keys holds back nothing the caller's task runs beside it.
async fn fingerprint(keys: Vec<String>) -> Result<u64, Error> {
    tokio::task::spawn_blocking(move || envelope::fingerprint(keys))
        .await
        .map_err(|e| match e.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(e) => Error::Misuse(format!("the fingerprint was not taken: {e}")),
        })
}

/// The keys of the rows of `table` the server records `replica` holding,
/// but those it refused: read [`HELD_BATCH`] at a time in the order of the
/// key, each read bounded by `deadline`, and answered in no order.
async fn held_keys(
    conn: &mut Conn,
    replica: Uuid,
    table: &str,
    deadline: &Deadline,
) -> Result<Vec<String>, Error> {
    let mut keys = Vec::new();
    let mut after: Option<String> = None;
    loop {
        deadline.bound(conn).await?;
        // Past the last key read, the first time past none: a bound of its
        // own each time, so every read walks the primary key from there.
        let past = if after.is_some() {
            "AND row_key > $4"
        } else {
            ""
        };
        let sql = format!(
            "SELECT row_key FROM sync.held h \
              WHERE replica_id = $1 AND relation = $2 {past} AND NOT {REFUSED} \
              ORDER BY row_key LIMIT $3"
        );
        let mut read = sqlx::query_scalar(&sql)
            .bind(replica)
            .bind(table)
            .bind(HELD_BATCH);
        if let Some(after) = &after {
            read = read.bind(after);
        }
        let batch: Vec<String> = read.fetch_all(&mut *conn).await?;
        let whole = i64::try_from(batch.len()).unwrap_or(i64::MAX) >= HELD_BATCH;
        after = batch.last().cloned();
        keys.extend(batch);
        if !whole {
            return Ok(keys);
        }
    }
}

/// What a comparison of `claimed` found: the tables in `differ` differ,
/// and the replica is provisioned again — unless the server sent it more,
/// or an upload of it changed what they were compared with, since the
/// comparison read them ([`current`]: what it found is out of date, and the
/// next digests say: they are dropped), or within a day of the last time
/// they differed, a bug no provisioning cures, which is logged instead.
/// Read to the end, the comparison completed — even when what it found is
/// then dropped — and a failure before is behind it. Answers the tables
/// that differ still.
async fn drifted(
    conn: &mut Conn,
    claimed: &Claimed,
    differ: Vec<String>,
    deadline: &Deadline,
) -> Result<Vec<String>, Error> {
    let replica = claimed.replica;
    // The replica's row written — when there is a failure to clear, or
    // anything to act on — so that no filing of it moves on meanwhile; then
    // its chain held as it stands, so that no pass sends it more: in the
    // order a filing and a pass take them. Waiting no longer than the
    // comparison may take.
    deadline.bound(conn).await?;
    let drifted_at: Option<DateTime<Utc>> = sqlx::query_scalar(
        "UPDATE sync.replicas SET compare_failed_at = NULL, compare_failure = NULL \
          WHERE replica_id = $1 AND ($2 OR compare_failed_at IS NOT NULL) RETURNING drifted_at",
    )
    .bind(replica)
    .bind(!differ.is_empty())
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    if differ.is_empty() {
        return Ok(differ);
    }
    deadline.bound(conn).await?;
    sqlx::query("SELECT 1 FROM sync.chains WHERE replica_id = $1 FOR SHARE")
        .bind(replica)
        .execute(&mut *conn)
        .await?;
    if !current(conn, claimed).await? {
        tracing::debug!(%replica, "sync: digests that differed, the replica or the server moved on from since — not acted on");
        dropped(conn, replica).await?;
        return Ok(Vec::new());
    }
    if drifted_at.is_some_and(|at| Utc::now() - at < chrono::Duration::days(1)) {
        tracing::error!(%replica, "sync ALARM: a replica differs again after being provisioned again — a bug no provisioning cures; deploy a fix");
        return Ok(differ);
    }
    deadline.bound(conn).await?;
    resync(conn, replica).await?;
    sqlx::query("UPDATE sync.replicas SET drifted_at = now() WHERE replica_id = $1")
        .bind(replica)
        .execute(&mut *conn)
        .await?;
    Ok(differ)
}

/// Comparing `replica`'s digests failed, for `why`: recorded beside it, for
/// a status to show, until a comparison reads what it holds to the end
/// ([`drifted`]): digests not due yet, or dropped out of date before they
/// are read, leave it shown, and another failure takes its place.
pub(crate) async fn compare_failed(conn: &mut Conn, replica: Uuid, why: &str) -> Result<(), Error> {
    sqlx::query(
        "UPDATE sync.replicas SET compare_failed_at = now(), compare_failure = $2 \
          WHERE replica_id = $1",
    )
    .bind(replica)
    .bind(stored(why))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// How long after comparing a replica's digests the server compares them
/// again, however often it sends them: a comparison reads what it holds
/// whole.
const COMPARED: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// Tables a backlog may name: more than any server mirrors.
const BACKLOG_TABLES: usize = 1024;

/// A table of a replica's backlog as the server stores it: what it said,
/// its oldest row as the age it said — read against when it said it, by the
/// server's clock alone.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Said {
    table: String,
    unsent: i64,
    unfiled: i64,
    #[serde(default)]
    set_aside: i64,
    #[serde(default)]
    oldest_ms: Option<i64>,
}

impl Said {
    /// The table as a status reads it, said at `at`.
    pub(crate) fn progress(self, at: DateTime<Utc>) -> UpProgress {
        UpProgress {
            table: self.table,
            unsent: self.unsent,
            unfiled: self.unfiled,
            set_aside: self.set_aside,
            oldest_at: self
                .oldest_ms
                .and_then(|ms| at.checked_sub_signed(chrono::TimeDelta::try_milliseconds(ms)?)),
        }
    }
}

/// What `replica` says it wrote and the server has not filed.
pub(crate) async fn backlog(
    conn: &mut Conn,
    replica: Uuid,
    told: &envelope::Backlog,
) -> Result<(), Error> {
    let tables: Option<Vec<Said>> = told
        .tables
        .iter()
        .map(|t| {
            Some(Said {
                table: stored(&t.table),
                unsent: i64::try_from(t.unsent).ok()?,
                unfiled: i64::try_from(t.unfiled).ok()?,
                set_aside: i64::try_from(t.set_aside).ok()?,
                oldest_ms: match t.oldest_ms {
                    0 => None,
                    ms => Some(i64::try_from(ms).ok()?),
                },
            })
        })
        .collect();
    let Some(tables) = tables.filter(|t| t.len() <= BACKLOG_TABLES) else {
        tracing::error!(%replica, "upload: a backlog counting more rows than a table has, or more tables than a server mirrors — malformed, left out");
        return Ok(());
    };
    sqlx::query(
        "INSERT INTO sync.replicas AS r (replica_id, backlog, backlog_at) VALUES ($1, $2, now()) \
         ON CONFLICT (replica_id) DO UPDATE SET backlog = EXCLUDED.backlog, backlog_at = now()",
    )
    .bind(replica)
    .bind(sqlx::types::Json(tables))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Bytes of a replica's uploads the server keeps, unable to file them,
/// besides the parts its settings count: a few parts as large as an upload
/// may be are as much as a replica may make it hold.
const INBOX_BYTES: i64 = 64 << 20;

/// A part of an upload waiting in the inbox.
#[derive(Debug, sqlx::FromRow)]
pub(crate) struct Kept {
    pub(crate) id: i64,
    pub(crate) replica_id: Uuid,
    upload: Vec<u8>,
    first_at: DateTime<Utc>,
    attempts: i32,
    /// A former holder of the replica's id sent it.
    former: bool,
}

/// What is kept in the inbox: a part new to it, while the replica's part of
/// it holds fewer than `bound` parts — it holds `parts`, of `bytes` — or one
/// kept before that failed again, which keeps its age.
enum Keeping<'k> {
    New {
        by: By,
        bound: i64,
        parts: i64,
        bytes: i64,
    },
    Again(&'k Kept),
}

/// Room for what an upload from `replica` cannot file: what its part of the
/// inbox holds, counted once — a former holder's apart, so what of it cannot
/// be filed holds back nothing of the replica's.
async fn room(
    conn: &mut Conn,
    (replica, by): (Uuid, By),
    bound: i64,
) -> Result<Keeping<'static>, Error> {
    let (parts, bytes): (i64, i64) = sqlx::query_as(
        "SELECT count(*), coalesce(sum(length(upload)), 0)::int8 FROM sync.inbox \
          WHERE replica_id = $1 AND former = $2",
    )
    .bind(replica)
    .bind(by == By::Former)
    .fetch_one(&mut *conn)
    .await?;
    Ok(Keeping::New {
        by,
        bound,
        parts,
        bytes,
    })
}

/// Keeps what of an upload from `replica` could not be filed: each part in
/// place of whatever the inbox kept of its row.
async fn keep(
    conn: &mut Conn,
    replica: Uuid,
    unfiled: &[Unfiled],
    keeping: &mut Keeping<'_>,
) -> Result<(), Error> {
    use prost::Message as _;
    let former = match keeping {
        Keeping::New { by, .. } => *by == By::Former,
        Keeping::Again(kept) => kept.former,
    };
    for part in unfiled {
        tracing::error!(
            %replica,
            former,
            table = stored(&part.table),
            reason = part.reason,
            "sync: what a replica uploaded the server could not file — kept until a fix files it"
        );
        let upload = part.up.encode_to_vec();
        let since = match keeping {
            Keeping::Again(kept) => Some(&**kept),
            Keeping::New {
                bound,
                parts,
                bytes,
                ..
            } => {
                if *parts >= *bound || *bytes >= INBOX_BYTES {
                    tracing::error!(%replica, former, parts, bytes, "sync ALARM: a replica's inbox is full — its uploads wait on it until a fix files what is kept");
                    return Err(Error::host(
                        true,
                        format!(
                            "the server keeps {parts} parts of this replica's uploads it could \
                             not file, {bytes} bytes, as many as it may: the upload comes again \
                             once a fix files them"
                        ),
                    ));
                }
                *parts += 1;
                *bytes += i64::try_from(upload.len()).unwrap_or(i64::MAX);
                None
            }
        };
        sqlx::query(
            "INSERT INTO sync.inbox AS i \
               (replica_id, relation, row_key, upload, reason, first_at, attempts, former) \
             VALUES ($1, $2, $3, $4, $5, coalesce($6, now()), $7, $8) \
             ON CONFLICT (replica_id, sync.digest(relation), sync.digest(row_key), former) \
             DO UPDATE SET upload = EXCLUDED.upload, \
               reason = EXCLUDED.reason, first_at = EXCLUDED.first_at, last_at = now(), \
               attempts = EXCLUDED.attempts",
        )
        .bind(replica)
        .bind(stored(&part.table))
        .bind(&part.key)
        .bind(&upload)
        .bind(stored(&part.reason))
        .bind(since.map(|k| k.first_at))
        .bind(since.map_or(1, |k| k.attempts + 1))
        .bind(former)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Keeps every row and delete of an upload from `replica`, each as a part
/// of its own, when filing it failed as a whole for a reason a retry cannot
/// change — while its part of the inbox holds fewer than `inbox`. What it
/// says of the replica is of its moment, and not kept: it is filed apart.
pub(crate) async fn keep_whole<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    (replica, by): (Uuid, By),
    upload: &Up,
    reason: &str,
    inbox: i64,
) -> Result<(), Error> {
    let reason = format!("filing its upload failed as a whole: {reason}");
    let mut room = room(conn, (replica, by), inbox).await?;
    keep(
        conn,
        replica,
        &Unfiled::all(codecs, upload, &reason),
        &mut room,
    )
    .await
}

/// The parts of uploads waiting in the inbox with an id past `after` and up
/// to `through`, oldest first, `limit` of them.
pub(crate) async fn inbox(
    conn: &mut Conn,
    after: i64,
    through: i64,
    limit: i64,
) -> Result<Vec<Kept>, Error> {
    Ok(sqlx::query_as(
        "SELECT id, replica_id, upload, first_at, attempts, former FROM sync.inbox \
          WHERE id > $1 AND id <= $2 ORDER BY id LIMIT $3",
    )
    .bind(after)
    .bind(through)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?)
}

/// The newest id in the inbox: a walk over it stops there, so what it keeps
/// again on the way is left for the next one.
pub(crate) async fn newest(conn: &mut Conn) -> Result<i64, Error> {
    let newest: Option<i64> = sqlx::query_scalar("SELECT max(id) FROM sync.inbox")
        .fetch_one(&mut *conn)
        .await?;
    Ok(newest.unwrap_or_default())
}

/// Files `kept` again, in the caller's transaction, under its replica and
/// what the server knows of it now; answers whether nothing of it waits any
/// more: filed, replaced since, or not a former holder's to say. It
/// leaves the inbox, and what still cannot be filed is kept again with its
/// age. Only the rows it carried are filed: what it said of its moment —
/// what it refused, applied, missed, held, had not sent — is out of date by
/// now, and was filed when it came. One filing of a replica runs at a time,
/// its uploads and its inbox alike, and what files is the part as the inbox
/// holds it then: an upload of its row since replaced it, or dropped it,
/// and `kept` as it was read is never filed over it.
pub(crate) async fn refile<P: Sync + 'static>(
    conn: &mut Conn,
    codecs: &[Codec<P>],
    kept: &Kept,
    known: &P,
) -> Result<bool, Error> {
    use prost::Message as _;
    one_at_a_time(conn, kept.replica_id).await?;
    let Some(kept): Option<Kept> = sqlx::query_as(
        "DELETE FROM sync.inbox WHERE id = $1 \
         RETURNING id, replica_id, upload, first_at, attempts, former",
    )
    .bind(kept.id)
    .fetch_optional(&mut *conn)
    .await?
    else {
        return Ok(true);
    };
    let up = Up::decode(kept.upload.as_slice()).map_err(|e| Error::Malformed {
        table: "sync.inbox".to_owned(),
        reason: e.to_string(),
    })?;
    if up.protocol > envelope::PROTOCOL {
        return Err(Error::Protocol {
            theirs: up.protocol,
            ours: envelope::PROTOCOL,
        });
    }
    // A table mirrored since a former holder sent a row of it may be no
    // record, or one only the present holder may say: that row is not the
    // former holder's.
    let up = if kept.former {
        records(codecs, kept.replica_id, up)
    } else {
        up
    };
    let (filed, unfiled) = file_tables(conn, codecs, &up, kept.replica_id, known, None).await?;
    if !kept.former {
        refiled(conn, kept.replica_id, &tables_of(&filed)).await?;
    }
    keep(conn, kept.replica_id, &unfiled, &mut Keeping::Again(&kept)).await?;
    Ok(unfiled.is_empty())
}

/// Drops `kept` once it waited longer than `after` to be filed: its sender
/// is known no more. Answers whether it was.
pub(crate) async fn forget(
    conn: &mut Conn,
    kept: &Kept,
    after: std::time::Duration,
) -> Result<bool, Error> {
    let gone = sqlx::query(
        "DELETE FROM sync.inbox WHERE id = $1 AND first_at < now() - make_interval(secs => $2)",
    )
    .bind(kept.id)
    .bind(after.as_secs_f64())
    .execute(&mut *conn)
    .await?;
    Ok(gone.rows_affected() > 0)
}

/// `kept` failed to file again, as a whole, with why.
pub(crate) async fn failed_again(conn: &mut Conn, kept: &Kept, why: &str) -> Result<(), Error> {
    sqlx::query(
        "UPDATE sync.inbox SET reason = $2, last_at = now(), attempts = attempts + 1 WHERE id = $1",
    )
    .bind(kept.id)
    .bind(stored(why))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

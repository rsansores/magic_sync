//! A mirrored table on the wire: its rows encoded as the table's own
//! message, and applied on the other side by the rules its row declares.
//!
//! A [`Codec`] erases the row type, so the engine holds every table in one
//! list — the host's, in the order the tables are sent, parents first — and
//! dispatches on the table name. Nothing here names a table or a column.

#[cfg(feature = "postgres")]
use crate::row::Mirror;
use crate::row::{self, Key, KeyPart, Row, Table};
use crate::{Conn, Error};
use std::future::Future;
use std::pin::Pin;
use uuid::Uuid;

type Fut<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

/// Files a row a replica sent under that replica, whatever the row said: it
/// is handed the row, the replica's id, and what the server knows of it
/// (`P`, the host's: the server's `Senders` says what it is).
pub type Place<R, P> = fn(&mut R, Uuid, &P);

/// What the host files with the rows a replica uploaded, in the transaction
/// that files them: it is handed the connection, the rows the engine just
/// wrote, and what the server knows of their sender. Which rows, and what
/// becomes of a failure: [`Codec::filed`].
#[cfg(feature = "postgres")]
pub type FiledWith<R, P> =
    for<'c> fn(
        &'c mut Conn,
        &'c [R],
        &'c P,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'c>>;

/// One mirrored table: how its rows turn into bytes and back, and how each
/// side writes the other's, without its row type. `P` is what the server
/// knows of a replica that uploads, handed to the table's [`Place`].
///
/// The host lists its codecs once, parents before children, and hands the
/// list to the runner of its side ([`run`](crate::run)): the same list on
/// both sides.
///
/// ```
/// use magic_sync::wire::{Codec, MapError};
/// use uuid::Uuid;
///
/// #[derive(sqlx::FromRow, Clone, serde::Serialize, serde::Deserialize, magic_sync::Row)]
/// #[row(table = "receipts", schema = "shop", mirror = "record")]
/// pub struct Receipt {
///     pub id: Uuid,
///     pub register_id: Uuid,
///     pub total_cents: i64,
/// }
///
/// /// A receipt is filed under the register that sent it, whatever it says.
/// fn place(receipt: &mut Receipt, register: Uuid, _: &()) {
///     receipt.register_id = register;
/// }
///
/// /// The same table as a protobuf message of the host's own.
/// #[derive(Clone, PartialEq, prost::Message)]
/// pub struct ReceiptRow {
///     #[prost(string, tag = "1")]
///     pub id: String,
///     #[prost(string, tag = "2")]
///     pub register_id: String,
///     #[prost(int64, tag = "3")]
///     pub total_cents: i64,
/// }
///
/// fn to_wire(r: Receipt) -> Result<ReceiptRow, MapError> {
///     Ok(ReceiptRow {
///         id: r.id.to_string(),
///         register_id: r.register_id.to_string(),
///         total_cents: r.total_cents,
///     })
/// }
///
/// fn from_wire(r: ReceiptRow) -> Result<Receipt, MapError> {
///     Ok(Receipt {
///         id: r.id.parse()?,
///         register_id: r.register_id.parse()?,
///         total_cents: r.total_cents,
///     })
/// }
///
/// let as_json: Codec<()> = Codec::json::<Receipt>(Some(place));
/// let as_protobuf: Codec<()> = Codec::new::<Receipt, ReceiptRow>(to_wire, from_wire, Some(place));
/// ```
pub struct Codec<P> {
    pub(crate) table: Table,
    /// The row type it encodes and decodes.
    #[cfg(feature = "sqlite")]
    pub(crate) row: std::any::TypeId,
    ops: Box<dyn Ops<P>>,
    /// A builder called as it cannot be honoured, said when the server is
    /// built ([`Codec::check`]): a builder answers the codec, not an error.
    #[cfg(feature = "postgres")]
    misuse: Option<String>,
    /// Whether only the replica's present holder may say its rows
    /// ([`Codec::holder_only`]).
    #[cfg(feature = "postgres")]
    holder_only: bool,
}

impl<P> std::fmt::Debug for Codec<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Codec")
            .field("table", &self.table.name)
            .finish_non_exhaustive()
    }
}

/// What the codec's table is, as its row declares it: for a host that
/// checks its own schema against what the engine reads — that every table a
/// `from` view joins in is one whose writes the engine notes, say.
impl<P> Codec<P> {
    /// The table's name ([`Row::TABLE`]).
    #[must_use]
    pub fn table(&self) -> &'static str {
        self.table.name
    }

    /// The table's PostgreSQL schema ([`Row::SCHEMA`]).
    #[must_use]
    pub fn schema(&self) -> &'static str {
        self.table.schema
    }

    /// The version of the host's mapping it declares ([`Codec::version`]):
    /// empty when none is. A replica of the build that declares it says it
    /// of the table.
    #[must_use]
    pub fn declared_version(&self) -> &'static str {
        self.table.version
    }

    /// The view its rows are read from on the server when not the table:
    /// the row's `from`.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn reads_from(&self) -> Option<&'static str> {
        self.table.from
    }

    /// The columns whose parents' columns the row copies through its view:
    /// the row's `depends`. A change of one of those parents is a change of
    /// every row pointing at it.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn depends(&self) -> &'static [&'static str] {
        self.table.depends
    }
}

/// Why a row could not be mapped to its message, or a message back to its
/// row: what a [`Codec::new`] mapper fails with. Any error converts into it
/// with `?`.
pub struct MapError(String);

impl MapError {
    /// A mapping that failed for `reason`.
    #[must_use]
    pub fn new(reason: impl std::fmt::Display) -> Self {
        MapError(reason.to_string())
    }
}

impl<E: std::error::Error> From<E> for MapError {
    fn from(e: E) -> Self {
        MapError(e.to_string())
    }
}

impl std::fmt::Display for MapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::fmt::Debug for MapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("MapError").field(&self.0).finish()
    }
}

/// What a replica that has a row already — as of the point a provisioning
/// by adoption starts from — knows it by, so it is sent the row's key and
/// this rather than the row: what [`Codec::identity`] answers of each row.
/// A row that did not change since that point goes so; one that did goes
/// whole, whatever this says.
#[cfg(feature = "postgres")]
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Identity {
    /// Its key alone: the replica holds it under the same key.
    Key,
    /// Its key, and these bytes — the host's own encoding of what the
    /// replica knows it by: a code, an email — opaque to the engine, for a
    /// replica that keeps rows under names of its own (an ERP applying
    /// through its own services) to find the one it has. Empty is the key
    /// alone.
    Columns(Vec<u8>),
    /// None it can be known by: it goes whole.
    Whole,
}

impl<P: Sync + 'static> Codec<P> {
    /// A table that travels as `M`, a protobuf message of the host's: `to`
    /// and `from` map a row to its message and back, and `place` stamps a
    /// row a replica uploads. A row of a table keyed by its replica
    /// (`origin`) must name its sender there once placed: one that names
    /// another is malformed, and left out. A mapping that fails is the row's: a row that
    /// does not encode is set aside, one that does not decode refused.
    pub fn new<R, M>(
        to: fn(R) -> Result<M, MapError>,
        from: fn(M) -> Result<R, MapError>,
        place: Option<Place<R, P>>,
    ) -> Self
    where
        R: Row + Clone + Send + Sync,
        M: prost::Message + Default + 'static,
    {
        Self::typed(
            std::any::type_name::<M>(),
            std::sync::Arc::new(move |row: R| {
                to(row)
                    .map(|m| m.encode_to_vec())
                    .map_err(|e| Error::Misuse(format!("`{}` does not encode: {e}", R::TABLE)))
            }),
            Box::new(move |bytes: &[u8]| {
                let message = M::decode(bytes).map_err(|e| malformed(R::TABLE, e))?;
                from(message).map_err(|e| malformed(R::TABLE, e))
            }),
            place,
        )
    }

    /// A table that travels as JSON, with no message of its own to declare:
    /// a row is an object of its columns, keyed by their names, each value as
    /// the field's serde writes it — but an `i64` field as its decimal text,
    /// which a JSON number would round past 2^53 for a replica that reads
    /// numbers as doubles. A field serde names otherwise than itself does not
    /// encode. That holds for `#[serde(rename)]` and `rename_all` on the
    /// row, and for a part flattened in with `#[sqlx(flatten)]` unless the
    /// field also says `#[serde(flatten)]`, so that serde writes the part's
    /// fields beside the row's: otherwise every row of the table fails to
    /// encode ([`Error::Misuse`]), the first time one travels.
    ///
    /// `place` stamps a row a replica uploads; one of a table keyed by its
    /// replica must name its sender, as with [`Codec::new`].
    pub fn json<R>(place: Option<Place<R, P>>) -> Self
    where
        R: Row + Clone + Send + Sync + serde::Serialize + serde::de::DeserializeOwned,
    {
        let columns = Table::of::<R>().columns;
        let columns_back = columns.clone();
        Self::typed(
            "json",
            std::sync::Arc::new(move |row: R| json_encode(R::TABLE, &columns, &row)),
            Box::new(move |bytes: &[u8]| json_decode(R::TABLE, &columns_back, bytes)),
            place,
        )
    }

    /// A codec of the engine's own, whose `ops` are its own.
    #[cfg(feature = "postgres")]
    pub(crate) fn custom(table: Table, ops: Box<dyn Ops<P>>) -> Self {
        Self {
            table,
            ops,
            misuse: None,
            holder_only: false,
        }
    }

    /// The same table, its rows mapped as `version` of the host's mapping:
    /// a label the host raises whenever a build maps a row otherwise — the
    /// bytes a row turns into change — though the message or the columns
    /// stay the same. The server declares it with the table, beside its
    /// columns and its rule
    /// ([the codecs](https://rsansores.github.io/magic_sync/guide/codecs.html#the-version-of-a-mapping-codecversion)).
    /// None declared is the empty version, which every build before
    /// versions declared. The same list of codecs on both sides declares
    /// the same version.
    ///
    /// A host keeps the bytes of a fixed set of rows per table in a file
    /// beside its tests, and a test that fails when they change: what tells
    /// it to raise the version.
    ///
    /// ```
    /// use magic_sync::wire::Codec;
    /// use uuid::Uuid;
    ///
    /// #[derive(sqlx::FromRow, Clone, serde::Serialize, serde::Deserialize, magic_sync::Row)]
    /// #[row(table = "products", schema = "shop", mirror = "catalog")]
    /// pub struct Product {
    ///     pub id: Uuid,
    ///     pub name: String,
    /// }
    ///
    /// let codec: Codec<()> = Codec::json::<Product>(None).version("2");
    /// ```
    #[must_use]
    pub fn version(mut self, version: &'static str) -> Self {
        self.table.version = version;
        self
    }

    /// The same table, and `filed` run with the rows each upload writes, in
    /// the transaction that files them, once the engine wrote them:
    ///
    /// - a record: the rows the upload added. One already filed — the same
    ///   upload delivered again — is not handed again.
    /// - a record with a version, or a setting: every row the upload wrote,
    ///   a version newer than the server's or equal to it — an upload
    ///   delivered again hands its rows again — and, when the replica
    ///   restates its settings, every row it restates, whatever its version.
    /// - a table both sides write: the rows the replica's columns were
    ///   written to, read back, the server's columns as the server holds them.
    ///
    /// Except for a table both sides write, a row is handed as the replica sent
    /// it and `place` left it, not read back: what the table makes of it
    /// itself — a `created` column it keeps, a generated column, a trigger, a
    /// value its type rounds — is the table's, not the row's. Of a key one
    /// part of an upload carries twice, the row written; a row the database refused,
    /// never. Deletes are not handed: [`Filed::gone`] is the keys a replica
    /// deleted. So `filed` writes what it derives from a row by the row's key
    /// — an upsert, not a running sum — for every table but a record without
    /// a version that neither side deletes.
    ///
    /// `filed` runs inside the filing, table by table in the order the upload
    /// lists them, each table's rows before its deletes: it sees what the
    /// upload filed before it, nothing after — but a row filed again from
    /// the inbox is filed after whatever came since. It may run more than once on
    /// the same rows — again one by one after a refusal, again on the next
    /// delivery after a transient failure — and only what it writes through
    /// the connection it is handed is kept once: a message it sends, or a
    /// count it keeps in memory, is not.
    ///
    /// What it writes is filed with the rows or not at all. When it fails —
    /// or leaves the transaction aborted, having caught a statement's error,
    /// which is a refusal whatever the error was — the engine files that
    /// part's rows of the upload one by one, each
    /// with its own `filed`, and a row whose `filed` fails waits in the
    /// inbox, as a row the database refused does, until a build that files
    /// it. A constraint it defers to the commit is judged after every table:
    /// the upload is kept whole in the inbox and filed again a row at a time. A failure [`Error::is_transient`] calls the machine's — a lock
    /// or a statement timeout among them — fails the whole upload, which is
    /// filed again: a `filed` that is slow holds up its replica's uploads.
    ///
    /// `filed` is the codec's, not the table's: a table two audiences
    /// mirror runs it for the uploads of the audience whose codec has it.
    ///
    /// The server refuses to start ([`Error::Misuse`]) when `filed` is of
    /// another row type than the codec's, of a table replicas never write, or
    /// a codec is given two.
    ///
    /// [`Filed::gone`]: crate::run::server::Filed::gone
    ///
    /// ```
    /// use magic_sync::wire::Codec;
    /// use magic_sync::{Conn, Error};
    /// use std::{future::Future, pin::Pin};
    /// use uuid::Uuid;
    ///
    /// #[derive(sqlx::FromRow, Clone, serde::Serialize, serde::Deserialize, magic_sync::Row)]
    /// #[row(table = "receipts", schema = "shop", mirror = "record")]
    /// pub struct Receipt {
    ///     pub id: Uuid,
    ///     pub total_cents: i64,
    /// }
    ///
    /// /// Each receipt filed is entered in the ledger, in the same transaction.
    /// fn ledger<'c>(
    ///     conn: &'c mut Conn,
    ///     receipts: &'c [Receipt],
    ///     _: &'c (),
    /// ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'c>> {
    ///     Box::pin(async move {
    ///         for r in receipts {
    ///             sqlx::query("INSERT INTO shop.ledger (receipt_id, cents) VALUES ($1, $2) \
    ///                          ON CONFLICT (receipt_id) DO NOTHING")
    ///                 .bind(r.id)
    ///                 .bind(r.total_cents)
    ///                 .execute(&mut *conn)
    ///                 .await?;
    ///         }
    ///         Ok(())
    ///     })
    /// }
    ///
    /// let codec: Codec<()> = Codec::json::<Receipt>(None).filed(ledger);
    /// ```
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn filed<R: Row + 'static>(mut self, filed: FiledWith<R, P>) -> Self {
        if let Err(why) = self.ops.file_with(&filed) {
            self.misuse.get_or_insert_with(|| {
                format!(
                    "`{}`: `filed` of `{}` {why}",
                    self.table.name,
                    std::any::type_name::<R>()
                )
            });
        }
        self
    }

    /// The same table, and `identity` read off each of its rows a
    /// provisioning by adoption sends: a replica that has its partition as
    /// of a mark — held at it before it was live, or suspended at it — is
    /// sent a row that did not change since as its key and its [`Identity`],
    /// and keeps the row it has. A row whose identity is
    /// [`Identity::Whole`], and every row of a table whose codec has no
    /// `identity`, goes whole: that is the default, and always safe.
    ///
    /// The identity is what the replica keeps the row by when it does not
    /// keep it under its key — what an ERP calls a customer, say — so a
    /// replica adopting rows a migration put there finds each (PROTOCOL.md,
    /// Appendix B). A replica that keeps rows under their keys needs
    /// [`Identity::Key`] alone.
    ///
    /// The server refuses to start ([`Error::Misuse`]) when `identity` is of
    /// another row type than the codec's, a codec is given two, or the
    /// table is not sent down.
    ///
    /// ```
    /// use magic_sync::wire::{Codec, Identity};
    /// use uuid::Uuid;
    ///
    /// #[derive(sqlx::FromRow, Clone, serde::Serialize, serde::Deserialize, magic_sync::Row)]
    /// #[row(table = "customers", schema = "shop", mirror = "catalog")]
    /// pub struct Customer {
    ///     pub id: Uuid,
    ///     pub code: String,
    /// }
    ///
    /// /// The ERP knows a customer by its code.
    /// fn by_code(c: &Customer) -> Identity {
    ///     Identity::Columns(c.code.clone().into_bytes())
    /// }
    ///
    /// let codec: Codec<()> = Codec::json::<Customer>(None).identity(by_code);
    /// ```
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn identity<R: Row + 'static>(mut self, identity: fn(&R) -> Identity) -> Self {
        if let Err(why) = self.ops.identify_with(&identity) {
            self.misuse.get_or_insert_with(|| {
                format!(
                    "`{}`: `identity` of `{}` {why}",
                    self.table.name,
                    std::any::type_name::<R>()
                )
            });
        }
        self
    }

    /// The same table, its rows taken from the replica's present holder
    /// alone: for a record that says how the replica *is* — the modules it
    /// has now, its last report of its own health — and not what happened.
    /// A device that was replaced still has the rows that described it. Filed
    /// late, one whose version is not older would replace what the present
    /// device says, and one the present device never sent would be added.
    /// [`Server::receive_from_former`] leaves them out, with a log, as it
    /// does the rows of a setting; [`Server::receive`] files them as it
    /// files any record. The mark is this codec's: a table two audiences
    /// mirror is marked in both.
    ///
    /// Such a record changes, so it has a version: without one it is history,
    /// and the first row filed under a key stays. The version has to move
    /// forward from one device to the next, as a time does: under a counter
    /// that starts again with the device, the new one's rows are the older.
    ///
    /// Let no record of what happened point at such a table through a foreign
    /// key. A row the former device alone had is left out, and what points at
    /// it cannot be filed: it waits in the inbox.
    ///
    /// The mark acts on what [`Server::receive_from_former`] is handed. What
    /// the device sent through [`Server::receive`] while it was the holder
    /// stays: the rows filed, which the next device sends no delete for, and
    /// those waiting in the inbox, filed when they can be. Clear the replica's
    /// rows of such a table as another device takes its place.
    ///
    /// The server refuses to start ([`Error::Misuse`]) when the table is
    /// not a record (`mirror = "record"`): of any other, a former holder's
    /// rows are left out already.
    ///
    /// [`Server::receive`]: crate::run::server::Server::receive
    /// [`Server::receive_from_former`]: crate::run::server::Server::receive_from_former
    ///
    /// ```
    /// use chrono::{DateTime, Utc};
    /// use magic_sync::wire::Codec;
    /// use uuid::Uuid;
    ///
    /// /// The printer a register has now.
    /// #[derive(sqlx::FromRow, Clone, serde::Serialize, serde::Deserialize, magic_sync::Row)]
    /// #[row(
    ///     table = "printers",
    ///     schema = "shop",
    ///     mirror = "record",
    ///     key = "register_id",
    ///     origin = "register_id"
    /// )]
    /// pub struct Printer {
    ///     pub register_id: Uuid,
    ///     pub model: String,
    ///     #[row(version)]
    ///     pub reported_at: DateTime<Utc>,
    /// }
    ///
    /// let codec: Codec<()> = Codec::json::<Printer>(None).holder_only();
    /// ```
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn holder_only(mut self) -> Self {
        if self.table.mirror != crate::row::Mirror::Record {
            self.misuse.get_or_insert_with(|| {
                format!(
                    "`{}`: `holder_only` of a table that is not a record: \
                     a former holder's rows of it are never taken",
                    self.table.name
                )
            });
        }
        self.holder_only = true;
        self
    }

    /// Whether a row of this table is a former holder's to say.
    #[cfg(feature = "postgres")]
    pub(crate) fn takes_former(&self) -> bool {
        self.table.mirror == crate::row::Mirror::Record && !self.holder_only
    }

    /// Refuses a codec a builder was called on as it cannot be honoured.
    #[cfg(feature = "postgres")]
    pub(crate) fn check(&self) -> Result<(), Error> {
        match &self.misuse {
            Some(why) => Err(Error::Misuse(why.clone())),
            None => Ok(()),
        }
    }

    /// What builds a row of this table, as a wish of it wants it, to send:
    /// `None` but for a setting.
    #[cfg(feature = "postgres")]
    pub(crate) fn builder(&self) -> Option<std::sync::Arc<dyn Build>> {
        self.ops.builder()
    }

    /// Every row — of the replica `of`, when given — as the `key \t version`
    /// lines a digest of a setting fingerprints.
    pub(crate) fn versions<'a>(
        &'a self,
        conn: &'a mut Conn,
        of: Option<Uuid>,
    ) -> Fut<'a, Vec<String>> {
        self.ops.versions(conn, of)
    }

    /// Its table, and what it does with rows.
    #[cfg(feature = "postgres")]
    pub(crate) fn into_parts(self) -> (Table, Box<dyn Ops<P>>) {
        (self.table, self.ops)
    }

    /// The codec of `R`, encoded and decoded so.
    fn typed<R>(
        encoding: &'static str,
        encode: Encode<R>,
        decode: Decode<R>,
        place: Option<Place<R, P>>,
    ) -> Self
    where
        R: Row + Clone + Send + Sync,
    {
        // A replica files nothing: placing a row is the server's.
        #[cfg(feature = "sqlite")]
        let place = {
            let _ = place;
            std::marker::PhantomData
        };
        // What a row carries is the server's to compare across deploys.
        #[cfg(feature = "sqlite")]
        let _ = encoding;
        let table = Table {
            #[cfg(feature = "postgres")]
            encoding,
            ..Table::of::<R>()
        };
        Self {
            #[cfg(feature = "sqlite")]
            row: std::any::TypeId::of::<R>(),
            ops: Box::new(Typed {
                owned: table.replica_owned(),
                #[cfg(feature = "postgres")]
                filed: None,
                #[cfg(feature = "postgres")]
                identity: None,
                #[cfg(feature = "postgres")]
                origin: table
                    .origin
                    .and_then(|origin| table.key.iter().position(|k| *k == origin)),
                encode,
                decode,
                place,
            }),
            table,
            #[cfg(feature = "postgres")]
            misuse: None,
            #[cfg(feature = "postgres")]
            holder_only: false,
        }
    }

    /// A key of this table from its parts' text, as its key columns type them.
    pub(crate) fn key(&self, parts: &[String]) -> Result<Key, Error> {
        if parts.len() != self.table.key.len() {
            return Err(Error::Malformed {
                table: self.table.name.to_owned(),
                reason: format!(
                    "a key of {} parts, and the table is keyed by {:?}",
                    parts.len(),
                    self.table.key
                ),
            });
        }
        self.table
            .key
            .iter()
            .zip(parts)
            .map(|(name, part)| {
                let column = self
                    .table
                    .columns
                    .iter()
                    .find(|c| c.name == *name)
                    .expect("a key column is a column");
                KeyPart::parse(column.key, part).ok_or_else(|| Error::Malformed {
                    table: self.table.name.to_owned(),
                    reason: format!("`{part}` is not a value of the key column `{name}`"),
                })
            })
            .collect()
    }

    /// `bytes`, decoded as this table's row, its type erased.
    #[cfg(feature = "sqlite")]
    pub(crate) fn decode_any(&self, bytes: &[u8]) -> Result<Box<dyn std::any::Any + Send>, Error> {
        self.ops.decode_any(bytes)
    }

    /// The rows of `keys`, retired or not, encoded; a key with no row is
    /// left out, which is how its absence is seen. A row that does not encode
    /// is answered apart, so one row cannot keep its table from travelling.
    pub(crate) fn load<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Encoded> {
        self.ops.load(conn, keys)
    }

    /// A replica writing what the server sent, each row beside the key it
    /// came with (`None` when that key does not parse): every column the
    /// replica does not own, whatever the version — and a row it had retired
    /// is offered again. A record is refused. Answers the rows it could not
    /// take — that do not decode, that came beside a key not their own, or
    /// that the database refuses for their data — by their place in `rows`,
    /// with why: the rest it now holds, under the keys they came beside.
    #[cfg(feature = "sqlite")]
    pub(crate) fn apply_down<'a>(
        &'a self,
        conn: &'a mut Conn,
        rows: Vec<(Vec<u8>, Option<Key>)>,
    ) -> Fut<'a, Vec<Refused>> {
        self.ops.apply_down(conn, rows)
    }

    /// The server writing what a replica sent: a record first-delivery-wins
    /// (or newest-wins when it carries a version), a setting newest-wins — or
    /// whatever its version, when `restated` — a two-way table only the
    /// columns the replica owns, of a row the server has and records `sender`
    /// holding; a catalog is refused. `sender` is the replica
    /// the message came from; `known` is the server's knowledge of it. Answers
    /// the keys written, and the rows it could not take — that do not
    /// decode, or that the database refuses for their data — by their place in
    /// `rows`, with why.
    #[cfg(feature = "postgres")]
    pub(crate) fn apply_up<'a>(
        &'a self,
        conn: &'a mut Conn,
        rows: Vec<Vec<u8>>,
        sender: Uuid,
        known: &'a P,
        restated: bool,
    ) -> Fut<'a, Taken> {
        self.ops.apply_up(conn, rows, sender, known, restated)
    }

    /// A replica letting rows go together: deleted, or retired where a row
    /// that stays for the replica still points at them — of its own, or one
    /// of `server`'s tables (each with its retired column) it retired — or
    /// refused one by one ([`row::retire_by_keys`]); the rows of `held`
    /// retired, none deleted.
    #[cfg(feature = "sqlite")]
    pub(crate) fn retire<'a>(
        &'a self,
        conn: &'a mut Conn,
        keys: &'a [Key],
        held: &'a [Key],
        server: &'a [(&'a str, Option<&'a str>)],
    ) -> Fut<'a, row::Retired> {
        self.ops.retire(conn, keys, held, server)
    }

    /// A replica letting go of the retired rows of `keys` nothing that
    /// stays points at ([`row::collect_by_keys`]): answers how many went.
    #[cfg(feature = "sqlite")]
    pub(crate) fn collect<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, u64> {
        self.ops.collect(conn, keys)
    }

    /// The keys of `keys` this replica holds, retired or not.
    #[cfg(feature = "sqlite")]
    pub(crate) fn present<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        self.ops.present(conn, keys)
    }

    /// The keys of `keys` this replica holds live: not retired.
    #[cfg(feature = "sqlite")]
    pub(crate) fn live<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        self.ops.live(conn, keys)
    }

    /// What every foreign key into this table points at, recorded in
    /// temporary tables named from `name` on ([`row::pointing`]).
    #[cfg(feature = "sqlite")]
    pub(crate) fn pointing<'a>(
        &'a self,
        conn: &'a mut Conn,
        name: usize,
    ) -> Fut<'a, Vec<row::Pointing>> {
        self.ops.pointing(conn, name)
    }

    /// The keys of the rows `pointing` recorded that rows still point at
    /// through a key the database finds broken ([`row::broken`]).
    #[cfg(feature = "sqlite")]
    pub(crate) fn broken<'a>(
        &'a self,
        conn: &'a mut Conn,
        pointing: &'a [row::Pointing],
    ) -> Fut<'a, Vec<Key>> {
        self.ops.broken(conn, pointing)
    }

    /// The keys of `keys` whose row the database finds pointing at a row it
    /// does not hold ([`row::orphaned`]).
    #[cfg(feature = "sqlite")]
    pub(crate) fn orphaned<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        self.ops.orphaned(conn, keys)
    }

    /// The keys of `keys` whose row points at one this replica does not hold
    /// ([`row::unparented`]).
    #[cfg(feature = "sqlite")]
    pub(crate) fn unparented<'a>(
        &'a self,
        conn: &'a mut Conn,
        keys: &'a [Key],
    ) -> Fut<'a, Vec<Key>> {
        self.ops.unparented(conn, keys)
    }

    /// Every key this side holds.
    #[cfg(feature = "sqlite")]
    pub(crate) fn keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>> {
        self.ops.keys(conn)
    }

    /// Every key this side holds that is not retired.
    #[cfg(feature = "sqlite")]
    pub(crate) fn live_keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>> {
        self.ops.live_keys(conn)
    }

    /// Every key this side holds retired.
    #[cfg(feature = "sqlite")]
    pub(crate) fn retired_keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>> {
        self.ops.retired_keys(conn)
    }

    /// Whether the server sends this table's rows down.
    pub(crate) fn sent_down(&self) -> bool {
        self.table.mirror.sent_down()
    }

    /// Whether a replica's writes to this table go up.
    #[cfg(feature = "sqlite")]
    pub(crate) fn goes_up(&self) -> bool {
        self.table.mirror.goes_up()
    }

    /// Where the replica sits in this table's key: only a table keyed by it
    /// takes a replica's deletes, each replica's rows its own.
    fn origin_part(&self) -> Option<usize> {
        let origin = self.table.origin?;
        self.table.key.iter().position(|k| *k == origin)
    }

    /// Whether a replica's deletes reach the server: history a replica lets
    /// go of before it went up is simply not sent.
    pub(crate) fn takes_deletes(&self) -> bool {
        self.origin_part().is_some()
    }

    /// The server letting go of rows a replica deleted — of `sender`'s rows
    /// only, whatever the keys name. Answers the keys it let go of.
    #[cfg(feature = "postgres")]
    pub(crate) async fn delete_up(
        &self,
        conn: &mut Conn,
        keys: &[Key],
        sender: Uuid,
    ) -> Result<Vec<Key>, Error> {
        if !self.table.mirror.goes_up() {
            return Err(Error::Misuse(format!(
                "`{}` is the server's: a replica deletes none of it",
                self.table.name
            )));
        }
        let Some(part) = self.origin_part() else {
            return Err(Error::Misuse(format!(
                "`{}` is not keyed by its replica: a replica deletes nothing from it",
                self.table.name
            )));
        };
        let own: Vec<Key> = keys
            .iter()
            .filter(|key| key.get(part) == Some(&KeyPart::Uuid(sender)))
            .cloned()
            .collect();
        self.ops.delete(conn, &own).await?;
        Ok(own)
    }
}

/// Builds the row a wish of a setting wants, to send it: the row as the
/// server holds it — or as the wish was written, when it holds none — with
/// the wish's desired columns and version laid over it, encoded as the
/// table's codec encodes it now.
#[cfg(feature = "postgres")]
pub(crate) trait Build: Send + Sync {
    /// The row of `key` (as its text) as `whole` — the row the host wished,
    /// as [`row::as_json`] wrote it — wants it, encoded.
    fn wanted<'a>(
        &'a self,
        conn: &'a mut Conn,
        key: &'a str,
        whole: &'a serde_json::Value,
    ) -> Fut<'a, Vec<u8>>;
}

#[cfg(feature = "postgres")]
struct Builder<R> {
    encode: Encode<R>,
}

#[cfg(feature = "postgres")]
impl<R: Row + Clone + Send + Sync> Build for Builder<R> {
    fn wanted<'a>(
        &'a self,
        conn: &'a mut Conn,
        key: &'a str,
        whole: &'a serde_json::Value,
    ) -> Fut<'a, Vec<u8>> {
        Box::pin(async move { (self.encode)(row::wanted::<R>(conn, key, whole).await?) })
    }
}

/// Things by their place in a message's rows.
type Placed<T> = Vec<(usize, T)>;

/// What [`Codec::apply_up`] did with a message's rows.
#[cfg(feature = "postgres")]
#[derive(Debug, Default)]
pub(crate) struct Taken {
    /// The keys of the rows this side now holds.
    pub(crate) held: Vec<Key>,
    /// The rows it could not take.
    pub(crate) rejected: Vec<Refused>,
}

/// A row of a message a side could not take.
#[derive(Debug)]
pub(crate) struct Refused {
    /// Its place in the message's rows.
    pub(crate) at: usize,
    /// Why.
    pub(crate) reason: String,
}

/// Rows as [`Codec::load`] read them: encoded, and the ones that did not
/// encode, with why.
#[derive(Debug, Default)]
pub(crate) struct Encoded {
    pub(crate) rows: Vec<(Key, Vec<u8>)>,
    pub(crate) failed: Vec<(Key, Error)>,
    /// What each row encoded is known by ([`Codec::identity`]), by its key:
    /// none of a codec without one.
    #[cfg(feature = "postgres")]
    pub(crate) identities: std::collections::HashMap<Key, Identity>,
}

pub(crate) trait Ops<P>: Send + Sync {
    fn load<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Encoded>;
    #[cfg(feature = "sqlite")]
    fn decode_any(&self, bytes: &[u8]) -> Result<Box<dyn std::any::Any + Send>, Error>;
    #[cfg(feature = "sqlite")]
    fn apply_down<'a>(
        &'a self,
        conn: &'a mut Conn,
        rows: Vec<(Vec<u8>, Option<Key>)>,
    ) -> Fut<'a, Vec<Refused>>;
    #[cfg(feature = "postgres")]
    fn apply_up<'a>(
        &'a self,
        conn: &'a mut Conn,
        rows: Vec<Vec<u8>>,
        sender: Uuid,
        known: &'a P,
        restated: bool,
    ) -> Fut<'a, Taken>;
    /// What builds a row of the table as a wish of it wants it: `None` but
    /// for a setting.
    #[cfg(feature = "postgres")]
    fn builder(&self) -> Option<std::sync::Arc<dyn Build>>;
    /// Takes `filed`, a [`FiledWith`] of the table's row type: why not, when
    /// it is not one, the table goes no further than its replicas, or has one
    /// already.
    #[cfg(feature = "postgres")]
    fn file_with(&mut self, _filed: &dyn std::any::Any) -> Result<(), &'static str> {
        Err("is given to a table of the engine's")
    }
    /// Takes `identity`, an identity of the table's row type
    /// ([`Codec::identity`]): why not, when it is not one, the table is not
    /// sent down, or has one already.
    #[cfg(feature = "postgres")]
    fn identify_with(&mut self, _identity: &dyn std::any::Any) -> Result<(), &'static str> {
        Err("is given to a table of the engine's")
    }
    /// Every row — of the replica `of`, when given — as `key \t version`
    /// lines.
    fn versions<'a>(&'a self, conn: &'a mut Conn, of: Option<Uuid>) -> Fut<'a, Vec<String>>;
    #[cfg(feature = "sqlite")]
    fn retire<'a>(
        &'a self,
        conn: &'a mut Conn,
        keys: &'a [Key],
        held: &'a [Key],
        server: &'a [(&'a str, Option<&'a str>)],
    ) -> Fut<'a, row::Retired>;
    #[cfg(feature = "sqlite")]
    fn collect<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, u64>;
    #[cfg(feature = "postgres")]
    fn delete<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, u64>;
    #[cfg(feature = "sqlite")]
    fn unparented<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn present<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn live<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn pointing<'a>(&'a self, conn: &'a mut Conn, name: usize) -> Fut<'a, Vec<row::Pointing>>;
    #[cfg(feature = "sqlite")]
    fn broken<'a>(&'a self, conn: &'a mut Conn, pointing: &'a [row::Pointing])
        -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn orphaned<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn live_keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>>;
    #[cfg(feature = "sqlite")]
    fn retired_keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>>;
}

/// How a side writes rows of the other's.
#[derive(Clone, Copy)]
enum How {
    /// A replica taking the server's: every column but its own, newest wins.
    #[cfg(feature = "sqlite")]
    AllButOwned,
    /// The server taking a two-way table's: only the columns the replica
    /// owns, of a row the replica named is recorded holding.
    #[cfg(feature = "postgres")]
    OnlyOwned(Uuid),
    /// The server taking state a replica reports: newest wins.
    #[cfg(feature = "postgres")]
    Newest,
    /// The server taking a setting the replica re-states: what it says it
    /// holds wins, whatever its version — a replica restored from an older
    /// copy holds an older version, and that is what the setting is.
    #[cfg(feature = "postgres")]
    Latest,
    /// The server taking history a replica records: first delivery wins.
    #[cfg(feature = "postgres")]
    First,
}

type Encode<R> = std::sync::Arc<dyn Fn(R) -> Result<Vec<u8>, Error> + Send + Sync>;
type Decode<R> = Box<dyn Fn(&[u8]) -> Result<R, Error> + Send + Sync>;

struct Typed<R, P> {
    /// The columns the replicas own.
    owned: Vec<&'static str>,
    /// Where the replica that wrote a row sits in its key, for a table keyed
    /// by it.
    #[cfg(feature = "postgres")]
    origin: Option<usize>,
    encode: Encode<R>,
    decode: Decode<R>,
    /// Stamps a row a replica uploads: the server's alone.
    #[cfg(feature = "postgres")]
    place: Option<Place<R, P>>,
    #[cfg(feature = "sqlite")]
    place: std::marker::PhantomData<fn(&P)>,
    /// What the host files with the rows written: the server's alone.
    #[cfg(feature = "postgres")]
    filed: Option<FiledWith<R, P>>,
    /// What a replica knows each row by: the server's alone.
    #[cfg(feature = "postgres")]
    identity: Option<fn(&R) -> Identity>,
}

fn malformed(table: &str, e: impl std::fmt::Display) -> Error {
    Error::Malformed {
        table: table.to_owned(),
        reason: format!("a row that does not decode: {e}"),
    }
}

/// A row as [`Codec::json`] writes it: its columns by name, in the order of
/// their names, a 64-bit integer as text, and a column whose value is null
/// left out — its canonical form ([`crate::baseline`]), so that a column
/// added, empty everywhere, changes no row's bytes. [`json_decode`] reads a
/// column that is not there as null.
pub(crate) fn json_encode<R: serde::Serialize>(
    table: &str,
    columns: &[row::Column],
    row: &R,
) -> Result<Vec<u8>, Error> {
    use serde_json::Value;
    let misuse = |why: String| Error::Misuse(format!("`{table}` as JSON: {why}"));
    let Value::Object(mut fields) = serde_json::to_value(row).map_err(|e| misuse(e.to_string()))?
    else {
        return Err(misuse("serde does not write the row as an object".into()));
    };
    // By name, whatever the order of the columns — and whatever order a
    // map of serde_json's keeps, which a build that enables its
    // `preserve_order` makes the order they are inserted in.
    let mut out: std::collections::BTreeMap<&str, Value> = std::collections::BTreeMap::new();
    for column in columns {
        let value = fields.remove(column.field).ok_or_else(|| {
            misuse(format!(
                "serde does not write the field `{}` by its name",
                column.field
            ))
        })?;
        let value = match (column.int64, value) {
            (true, Value::Number(n)) => Value::String(n.to_string()),
            (_, Value::Null) => continue,
            (_, value) => by_name(value),
        };
        out.insert(column.name, value);
    }
    serde_json::to_vec(&out).map_err(|e| misuse(e.to_string()))
}

/// `value` with every object in it, however deep, in the order of its
/// members' names: what a map of serde_json's keeps already, unless a build
/// enables its `preserve_order` — then a map keeps the order its members
/// were inserted in, which a `HashMap` field's serde draws anew in every
/// process. The same row is then still the same bytes.
fn by_name(value: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Object(members) => {
            let mut members: Vec<(String, Value)> = members.into_iter().collect();
            members.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(
                members
                    .into_iter()
                    .map(|(name, value)| (name, by_name(value)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.into_iter().map(by_name).collect()),
        other => other,
    }
}

/// A row [`json_encode`] wrote, read back: a column that is not there is
/// null, as one whose value is `null`.
pub(crate) fn json_decode<R: serde::de::DeserializeOwned>(
    table: &str,
    columns: &[row::Column],
    bytes: &[u8],
) -> Result<R, Error> {
    use serde_json::Value;
    let Value::Object(mut fields) =
        serde_json::from_slice(bytes).map_err(|e| malformed(table, e))?
    else {
        return Err(malformed(table, "not a JSON object"));
    };
    let mut out = serde_json::Map::new();
    for column in columns {
        let value = fields.remove(column.name).unwrap_or(Value::Null);
        let value = match (column.int64, value) {
            (true, Value::String(text)) => Value::Number(
                text.parse::<i64>()
                    .map_err(|_| {
                        malformed(table, format!("`{}` is not a 64-bit integer", column.name))
                    })?
                    .into(),
            ),
            (_, value) => value,
        };
        out.insert(column.field.to_owned(), value);
    }
    serde_json::from_value(Value::Object(out)).map_err(|e| malformed(table, e))
}

impl<R, P> Typed<R, P>
where
    R: Row + Clone + Send + Sync,
{
    /// Every row that decodes, by its place in `rows`; one that does not is
    /// answered apart, so it cannot take the rest of its table down with it.
    fn decode(&self, rows: Vec<Vec<u8>>) -> (Placed<R>, Vec<Refused>) {
        let mut decoded = Vec::new();
        let mut failed = Vec::new();
        for (at, bytes) in rows.into_iter().enumerate() {
            let row = (self.decode)(bytes.as_slice());
            match row {
                Ok(row) => decoded.push((at, row)),
                Err(e) => {
                    failed.push(Refused {
                        at,
                        reason: e.to_string(),
                    });
                }
            }
        }
        (decoded, failed)
    }

    async fn write(&self, conn: &mut Conn, rows: Vec<R>, how: How) -> Result<Vec<Key>, Error> {
        match how {
            #[cfg(feature = "sqlite")]
            // A retired row sent again is live again in the same write: one
            // whose unique values a live row holds is refused with it.
            How::AllButOwned => {
                let keys = row::overwrite_except(conn, rows, &self.owned).await?;
                row::unretire_by_keys::<R>(conn, &keys).await?;
                Ok(keys)
            }
            #[cfg(feature = "postgres")]
            How::OnlyOwned(sender) => row::update_held(conn, rows, &self.owned, sender).await,
            #[cfg(feature = "postgres")]
            How::Newest => row::upsert(conn, rows).await,
            #[cfg(feature = "postgres")]
            How::Latest => row::overwrite(conn, rows).await,
            #[cfg(feature = "postgres")]
            How::First => row::insert_ignore(conn, rows).await,
        }
    }

    /// Writes `rows`, and when the database refuses them for their data (a
    /// duplicate, a dangling reference), or the host's `filed` fails or leaves
    /// the transaction aborted, writes them one by one, leaving out each
    /// refused — a message must not be refused forever for one row;
    /// the caller says what becomes of it. Answers the keys written, and the places of the rows
    /// refused with why.
    async fn guarded(
        &self,
        conn: &mut Conn,
        rows: Placed<R>,
        how: How,
        known: Option<&P>,
    ) -> Result<(Vec<Key>, Vec<Refused>), Error> {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let all: Vec<R> = rows.iter().map(|(_, row)| row.clone()).collect();
        let all = match self.attempt(conn, all, how, known).await? {
            Ok(written) => return Ok((written, Vec::new())),
            Err(e) => e,
        };
        tracing::warn!(
            table = R::TABLE,
            "rows refused together, written one by one: {all}"
        );
        let mut written = Vec::new();
        let mut refused = Vec::new();
        for (at, one) in rows {
            match self.attempt(conn, vec![one], how, known).await? {
                Ok(keys) => written.extend(keys),
                Err(e) => refused.push(Refused {
                    at,
                    reason: e.to_string(),
                }),
            }
        }
        Ok((written, refused))
    }

    /// One write in a savepoint ([`row::released`]), with what the host files
    /// with the rows it wrote: a refusal of either comes back as the inner
    /// error, for the rows to be tried one by one.
    async fn attempt(
        &self,
        conn: &mut Conn,
        rows: Vec<R>,
        how: How,
        known: Option<&P>,
    ) -> Result<Result<Vec<Key>, Error>, Error> {
        row::savepoint(conn).await?;
        let result = self.filing(conn, rows, how, known).await;
        row::released(conn, result).await
    }

    /// Writes `rows`, then hands the host's [`FiledWith`] the ones written,
    /// when there is one and the rows came from a replica (`known`): as
    /// written, but read back for a table both sides write, whose server's
    /// columns the replica's rows do not hold.
    async fn filing(
        &self,
        conn: &mut Conn,
        rows: Vec<R>,
        how: How,
        known: Option<&P>,
    ) -> Result<Vec<Key>, Error> {
        #[cfg(feature = "postgres")]
        if let (Some(filed), Some(known)) = (self.filed, known) {
            let keys = self.write(conn, rows.clone(), how).await?;
            let written: Vec<R> = if let How::OnlyOwned(_) = how {
                row::get_by_keys::<R>(conn, &keys).await?
            } else {
                let written: std::collections::HashSet<&Key> = keys.iter().collect();
                rows.into_iter()
                    .filter(|row| written.contains(&row.key()))
                    .collect()
            };
            if !written.is_empty() {
                filed(conn, &written, known).await?;
            }
            return Ok(keys);
        }
        let _ = known;
        self.write(conn, rows, how).await
    }
}

/// What becomes of the edits of a two-way table's rows `sender` uploaded
/// that the server did not write, of rows it does not record `sender`
/// holding. While a provisioning of `sender` is pending, or written and not
/// confirmed, the server records nothing of what it held: each waits in the
/// inbox, answered by its place in the upload, until it does. Otherwise the
/// row is one `sender` no longer holds — the server deleted it, or it left
/// `sender`'s scope, and either wins — and the edit is left out; or one the
/// server never sent it, which breaks the protocol, and is left out too.
#[cfg(feature = "postgres")]
async fn unheld<R: Row>(
    conn: &mut Conn,
    unwritten: Vec<(usize, Key)>,
    sender: Uuid,
) -> Result<Vec<Refused>, Error> {
    if unwritten.is_empty() {
        return Ok(Vec::new());
    }
    let (provisioning, sent): (bool, Vec<String>) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM sync.notes WHERE kind = 'resync' AND replica_id = $1 \
                          AND done_at IS NULL) \
             OR EXISTS (SELECT 1 FROM sync.chains c CROSS JOIN sync.epoch e \
                          LEFT JOIN sync.replicas r USING (replica_id) \
                         WHERE c.replica_id = $1 AND c.snapshot_end IS NOT NULL \
                           AND (r.applied_epoch IS DISTINCT FROM e.epoch \
                                OR coalesce(r.applied_sequence, 0) < c.snapshot_end)), \
                ARRAY(SELECT row_key FROM sync.held \
                       WHERE replica_id = $1 AND relation = $2 AND row_key = ANY($3) \
                      UNION SELECT row_key FROM sync.gone \
                       WHERE replica_id = $1 AND relation = $2 AND row_key = ANY($3))",
    )
    .bind(sender)
    .bind(R::TABLE)
    .bind(
        unwritten
            .iter()
            .map(|(_, key)| row::key_text(key))
            .collect::<Vec<_>>(),
    )
    .fetch_one(&mut *conn)
    .await?;
    if provisioning {
        return Ok(unwritten
            .into_iter()
            .map(|(at, _)| Refused {
                at,
                reason: "an edit of a row the server does not record the replica holding, \
                         while it provisions it again"
                    .to_owned(),
            })
            .collect());
    }
    for (_, key) in unwritten {
        let text = row::key_text(&key);
        if sent.contains(&text) {
            tracing::debug!(%sender, table = R::TABLE, key = text, "upload: an edit of a two-way row the replica no longer holds — left out");
        } else {
            tracing::error!(%sender, table = R::TABLE, key = text, "upload: an edit of a two-way row never sent it — malformed, left out");
        }
    }
    Ok(Vec::new())
}

impl<R, P: Sync + 'static> Ops<P> for Typed<R, P>
where
    R: Row + Clone + Send + Sync,
{
    #[cfg(feature = "postgres")]
    fn file_with(&mut self, filed: &dyn std::any::Any) -> Result<(), &'static str> {
        let Some(filed) = filed.downcast_ref::<FiledWith<R, P>>() else {
            return Err("takes rows of another type than the table's");
        };
        if !R::MIRROR.goes_up() {
            return Err("is of a table replicas never write: nothing of it is filed");
        }
        if self.filed.replace(*filed).is_some() {
            return Err("is the table's second: a table files one");
        }
        Ok(())
    }

    #[cfg(feature = "postgres")]
    fn identify_with(&mut self, identity: &dyn std::any::Any) -> Result<(), &'static str> {
        let Some(identity) = identity.downcast_ref::<fn(&R) -> Identity>() else {
            return Err("takes rows of another type than the table's");
        };
        if !R::MIRROR.sent_down() {
            return Err("is of a table the server never sends: no replica keeps a row of it");
        }
        if self.identity.replace(*identity).is_some() {
            return Err("is the table's second: a table has one");
        }
        Ok(())
    }

    fn load<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Encoded> {
        Box::pin(async move {
            let mut encoded = Encoded::default();
            for row in row::get_by_keys::<R>(conn, keys).await? {
                let key = row.key();
                #[cfg(feature = "postgres")]
                if let Some(identity) = self.identity {
                    encoded.identities.insert(key.clone(), identity(&row));
                }
                match (self.encode)(row) {
                    Ok(bytes) => encoded.rows.push((key, bytes)),
                    Err(e) => encoded.failed.push((key, e)),
                }
            }
            Ok(encoded)
        })
    }

    #[cfg(feature = "sqlite")]
    fn decode_any(&self, bytes: &[u8]) -> Result<Box<dyn std::any::Any + Send>, Error> {
        Ok(Box::new((self.decode)(bytes)?))
    }

    #[cfg(feature = "sqlite")]
    fn apply_down<'a>(
        &'a self,
        conn: &'a mut Conn,
        rows: Vec<(Vec<u8>, Option<Key>)>,
    ) -> Fut<'a, Vec<Refused>> {
        Box::pin(async move {
            if !R::MIRROR.sent_down() {
                return Err(Error::Misuse(format!(
                    "`{}` is not sent down: a replica takes none of it",
                    R::TABLE
                )));
            }
            let (bytes, beside): (Vec<Vec<u8>>, Vec<Option<Key>>) = rows.into_iter().unzip();
            let (decoded, mut refused) = self.decode(bytes);
            let mut pending = Vec::new();
            for (at, row) in decoded {
                if beside[at].as_ref() == Some(&row.key()) {
                    pending.push((at, row));
                } else {
                    refused.push(Refused {
                        at,
                        reason: "a row beside a key that is not its own".to_owned(),
                    });
                }
            }
            let (_, again) = self.guarded(conn, pending, How::AllButOwned, None).await?;
            refused.extend(again);
            Ok(refused)
        })
    }

    #[cfg(feature = "postgres")]
    fn apply_up<'a>(
        &'a self,
        conn: &'a mut Conn,
        rows: Vec<Vec<u8>>,
        sender: Uuid,
        known: &'a P,
        restated: bool,
    ) -> Fut<'a, Taken> {
        Box::pin(async move {
            let how = match R::MIRROR {
                Mirror::Both => How::OnlyOwned(sender),
                Mirror::Setting if restated => How::Latest,
                Mirror::Record | Mirror::Setting if R::VERSION.is_some() => How::Newest,
                Mirror::Record => How::First,
                _ => {
                    return Err(Error::Misuse(format!(
                        "`{}` is the server's: a replica writes none of it",
                        R::TABLE
                    )))
                }
            };
            let (mut rows, mut rejected) = self.decode(rows);
            if let Some(place) = self.place {
                for (_, row) in &mut rows {
                    place(row, sender, known);
                }
            }
            // A row keyed by its replica is the sender's, whatever `place`
            // did: one that names another is no row this sender may write.
            if let Some(part) = self.origin {
                rows.retain(|(_, row)| {
                    let own = row.key().get(part) == Some(&KeyPart::Uuid(sender));
                    if !own {
                        tracing::error!(
                            %sender,
                            table = R::TABLE,
                            "upload: a row of another replica — malformed, left out"
                        );
                    }
                    own
                });
            }
            // Of a key the upload carries twice, the last row is the one
            // offered, and the one written.
            let mut seen = std::collections::HashSet::new();
            let mut rows: Vec<(usize, R)> = rows
                .into_iter()
                .rev()
                .filter(|(_, row)| seen.insert(row.key()))
                .collect();
            rows.reverse();
            let offered: Vec<(usize, Key)> =
                rows.iter().map(|(at, row)| (*at, row.key())).collect();
            let (written, refused) = self.guarded(conn, rows, how, Some(known)).await?;
            rejected.extend(refused);
            if let How::OnlyOwned(_) = how {
                let unwritten: Vec<(usize, Key)> = offered
                    .into_iter()
                    .filter(|(at, key)| {
                        !written.contains(key) && !rejected.iter().any(|r| r.at == *at)
                    })
                    .collect();
                rejected.extend(unheld::<R>(conn, unwritten, sender).await?);
            }
            Ok(Taken {
                held: written,
                rejected,
            })
        })
    }

    #[cfg(feature = "sqlite")]
    fn retire<'a>(
        &'a self,
        conn: &'a mut Conn,
        keys: &'a [Key],
        held: &'a [Key],
        server: &'a [(&'a str, Option<&'a str>)],
    ) -> Fut<'a, row::Retired> {
        Box::pin(row::retire_by_keys::<R>(conn, keys, held, server))
    }

    #[cfg(feature = "sqlite")]
    fn collect<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, u64> {
        Box::pin(row::collect_by_keys::<R>(conn, keys))
    }

    #[cfg(feature = "postgres")]
    fn delete<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, u64> {
        Box::pin(row::delete_by_keys::<R>(conn, keys))
    }

    fn versions<'a>(&'a self, conn: &'a mut Conn, of: Option<Uuid>) -> Fut<'a, Vec<String>> {
        Box::pin(row::versions::<R>(conn, of))
    }

    #[cfg(feature = "postgres")]
    fn builder(&self) -> Option<std::sync::Arc<dyn Build>> {
        (R::MIRROR == Mirror::Setting).then(|| {
            std::sync::Arc::new(Builder {
                encode: std::sync::Arc::clone(&self.encode),
            }) as std::sync::Arc<dyn Build>
        })
    }

    #[cfg(feature = "sqlite")]
    fn keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>> {
        Box::pin(row::keys::<R>(conn))
    }

    #[cfg(feature = "sqlite")]
    fn live_keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>> {
        Box::pin(row::live_keys::<R>(conn))
    }

    #[cfg(feature = "sqlite")]
    fn retired_keys<'a>(&'a self, conn: &'a mut Conn) -> Fut<'a, Vec<Key>> {
        Box::pin(row::retired_keys::<R>(conn))
    }

    #[cfg(feature = "sqlite")]
    fn unparented<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        Box::pin(row::unparented::<R>(conn, keys))
    }

    #[cfg(feature = "sqlite")]
    fn present<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        Box::pin(row::key_select::<R>(conn, keys))
    }

    #[cfg(feature = "sqlite")]
    fn live<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        Box::pin(row::live_select::<R>(conn, keys))
    }

    #[cfg(feature = "sqlite")]
    fn pointing<'a>(&'a self, conn: &'a mut Conn, name: usize) -> Fut<'a, Vec<row::Pointing>> {
        Box::pin(row::pointing::<R>(conn, name))
    }

    #[cfg(feature = "sqlite")]
    fn broken<'a>(
        &'a self,
        conn: &'a mut Conn,
        pointing: &'a [row::Pointing],
    ) -> Fut<'a, Vec<Key>> {
        Box::pin(row::broken::<R>(conn, pointing))
    }

    #[cfg(feature = "sqlite")]
    fn orphaned<'a>(&'a self, conn: &'a mut Conn, keys: &'a [Key]) -> Fut<'a, Vec<Key>> {
        Box::pin(row::orphaned::<R>(conn, keys))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, crate::Columns, serde::Serialize, serde::Deserialize,
    )]
    struct Label {
        label: String,
    }

    /// A part flattened in for sqlx, and for serde too.
    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, crate::Row, serde::Serialize, serde::Deserialize,
    )]
    #[row(table = "flat", mirror = "catalog")]
    struct Flat {
        id: Uuid,
        #[sqlx(flatten)]
        #[serde(flatten)]
        part: Label,
    }

    /// A part flattened in for sqlx only: serde nests it.
    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, crate::Row, serde::Serialize, serde::Deserialize,
    )]
    #[row(table = "nested", mirror = "catalog")]
    struct Nested {
        id: Uuid,
        #[sqlx(flatten)]
        part: Label,
    }

    /// A field serde writes under another name.
    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, crate::Row, serde::Serialize, serde::Deserialize,
    )]
    #[row(table = "renamed", mirror = "catalog")]
    struct Renamed {
        id: Uuid,
        #[serde(rename = "name")]
        title: String,
    }

    fn encoded<R: Row + serde::Serialize>(row: &R) -> Result<Vec<u8>, Error> {
        json_encode(R::TABLE, &Table::of::<R>().columns, row)
    }

    /// A row with a column that may be null, declared out of the order of
    /// its names.
    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, crate::Row, serde::Serialize, serde::Deserialize,
    )]
    #[row(table = "notes", mirror = "catalog")]
    struct Noted {
        id: Uuid,
        title: String,
        body: Option<String>,
        count: i64,
    }

    /// A null column is left out of the row's bytes and read back as null:
    /// the bytes are the row's canonical form, the same whether the column
    /// is there or not — a column added, empty everywhere, changes nothing
    /// that travels.
    #[test]
    fn a_null_column_does_not_travel_and_reads_back_as_null() {
        let row = Noted {
            id: Uuid::nil(),
            title: "t".into(),
            body: None,
            count: 1 << 60,
        };
        let bytes = encoded(&row).unwrap();
        assert_eq!(
            String::from_utf8(bytes.clone()).unwrap(),
            format!(
                r#"{{"count":"{}","id":"{}","title":"t"}}"#,
                1_i64 << 60,
                Uuid::nil()
            ),
            "by name, the null left out, a 64-bit integer as text"
        );
        let columns = Table::of::<Noted>().columns;
        assert_eq!(
            json_decode::<Noted>("notes", &columns, &bytes).unwrap(),
            row
        );
        let spelled = format!(
            r#"{{"id":"{}","title":"t","body":null,"count":"{}"}}"#,
            Uuid::nil(),
            1_i64 << 60
        );
        assert_eq!(
            json_decode::<Noted>("notes", &columns, spelled.as_bytes()).unwrap(),
            row,
            "a null spelled out reads as one left out"
        );
        // The canonical form is the bytes, whatever order a map of
        // serde_json's keeps in this build (`preserve_order`).
        let members: std::collections::BTreeMap<String, &serde_json::value::RawValue> =
            serde_json::from_slice(&bytes).unwrap();
        let canonical = format!(
            "{{{}}}",
            members
                .iter()
                .map(|(name, value)| format!(
                    "{}:{}",
                    serde_json::to_string(name).unwrap(),
                    value.get()
                ))
                .collect::<Vec<_>>()
                .join(",")
        );
        assert_eq!(String::from_utf8(bytes.clone()).unwrap(), canonical);
        #[cfg(feature = "postgres")]
        {
            assert_eq!(
                crate::baseline::sent_hash(true, &bytes),
                crate::baseline::sent_hash(false, &bytes),
                "the bytes are the canonical form"
            );
            assert_eq!(
                crate::baseline::sent_hash(true, spelled.as_bytes()),
                crate::baseline::sent_hash(true, &bytes),
                "and fingerprint as the row with the null did"
            );
        }
        let full = Noted {
            body: Some("b".into()),
            ..row
        };
        assert!(String::from_utf8(encoded(&full).unwrap())
            .unwrap()
            .contains(r#""body":"b""#));
    }

    /// A column that is a map of its own.
    #[derive(
        sqlx::FromRow, Clone, Debug, PartialEq, crate::Row, serde::Serialize, serde::Deserialize,
    )]
    #[row(table = "tagged", mirror = "catalog")]
    struct Tagged {
        id: Uuid,
        tags: sqlx::types::Json<
            std::collections::HashMap<String, Vec<std::collections::HashMap<String, i64>>>,
        >,
    }

    /// An object nested in a column is written by name too, however deep:
    /// the same row is the same bytes in every process, whatever order its
    /// maps are drawn in.
    #[test]
    fn an_object_in_a_column_is_written_by_name() {
        let inner: std::collections::HashMap<String, i64> =
            (0..16).map(|n| (format!("k{n:02}"), n)).collect();
        let row = Tagged {
            id: Uuid::nil(),
            tags: sqlx::types::Json(
                (0..16)
                    .map(|n| (format!("x{n:02}"), vec![inner.clone()]))
                    .collect(),
            ),
        };
        let text = String::from_utf8(encoded(&row).unwrap()).unwrap();
        let names = |prefix: char| -> Vec<usize> {
            text.match_indices(&format!("\"{prefix}"))
                .map(|(at, _)| at)
                .collect()
        };
        let order = |prefix: char| -> Vec<String> {
            names(prefix)
                .into_iter()
                .map(|at| text[at + 1..at + 4].to_owned())
                .collect()
        };
        let tags = order('x');
        let mut sorted = tags.clone();
        sorted.sort();
        assert_eq!(tags.len(), 16, "{text}");
        assert_eq!(tags, sorted, "{text}");
        let keys = order('k');
        for chunk in keys.chunks(16) {
            let mut sorted = chunk.to_vec();
            sorted.sort();
            assert_eq!(chunk, sorted.as_slice(), "{text}");
        }
        let columns = Table::of::<Tagged>().columns;
        assert_eq!(
            json_decode::<Tagged>("tagged", &columns, text.as_bytes()).unwrap(),
            row
        );
    }

    #[test]
    fn a_part_flattened_for_serde_too_travels_as_json() {
        let row = Flat {
            id: Uuid::nil(),
            part: Label { label: "x".into() },
        };
        let bytes = encoded(&row).unwrap();
        let columns = Table::of::<Flat>().columns;
        assert_eq!(json_decode::<Flat>("flat", &columns, &bytes).unwrap(), row);
    }

    #[test]
    fn a_field_serde_writes_otherwise_than_its_name_does_not_encode() {
        let renamed = Renamed {
            id: Uuid::nil(),
            title: "x".into(),
        };
        let nested = Nested {
            id: Uuid::nil(),
            part: Label { label: "x".into() },
        };
        for error in [
            encoded(&renamed).unwrap_err(),
            encoded(&nested).unwrap_err(),
        ] {
            assert!(
                matches!(&error, Error::Misuse(why) if why.contains("by its name")),
                "{error}"
            );
        }
    }
}

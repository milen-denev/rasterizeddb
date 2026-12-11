//! Structs as tables.
//!
//! ```no_run
//! use rasterizeddb_client::prelude::*;
//!
//! #[derive(Model, Debug, Clone)]
//! #[rdb(table = "accounts")]
//! struct Account {
//!     #[rdb(primary_key, serial)]
//!     id: i64,
//!     #[rdb(unique)]
//!     email: String,
//!     #[rdb(index)]
//!     name: Option<String>,
//!     balance: Numeric,
//!     created_at: Timestamp,
//! }
//!
//! # async fn demo(client: &Client) -> rasterizeddb_client::Result<()> {
//! client.create_table::<Account>().await?;
//!
//! let stored = client
//!     .insert(&Account {
//!         id: 0, // serial: the server assigns it, and the stored row comes back
//!         email: "ada@example.com".into(),
//!         name: Some("Ada".into()),
//!         balance: Numeric::new("10.50")?,
//!         created_at: Timestamp::now(),
//!     })
//!     .await?;
//!
//! let rich: Vec<Account> = Account::query()
//!     .filter(Account::balance.gt(Numeric::new("5")?))
//!     .filter(Account::name.is_not_null())
//!     .order_by(Account::created_at.desc())
//!     .limit(10)
//!     .all(client)
//!     .await?;
//!
//! let found = client.find::<Account>(stored.id).await?;
//! client.delete(&stored).await?;
//! # let _ = (rich, found); Ok(()) }
//! ```
//!
//! Projections and aggregates ([`Select::select`], [`Agg`]) read chosen
//! columns, `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` into tuples or
//! [`FromRow`] structs, with `GROUP BY` and `HAVING`.
//!
//! # What the derive writes
//!
//! `#[derive(Model)]` implements [`Model`] and [`FromRow`],
//! and gives the struct one associated constant per column, named as the
//! field (`Account::email`), for the query builder. Field attributes:
//!
//! | attribute | meaning |
//! |---|---|
//! | `primary_key` | part of the primary key (several fields make a composite one) |
//! | `serial` | assigned by the server's sequence: left out of inserts, read back |
//! | `unique` | a `UNIQUE` constraint |
//! | `index`, `index = "hash"` | a secondary index (`btree`, `hash`, `gin`) |
//! | `column = "name"` | the column's name, when it is not the field's |
//! | `sql_type = "VARCHAR(64)"` | the column's type, when the field's default is not wanted |
//! | `default = "now()"` | a `DEFAULT` expression, for the DDL |
//! | `json` | any `Serialize + Deserialize` type, stored as `jsonb` (feature `serde_json`) |
//! | `text` | read as `col::text` and parsed (for a type of your own) |
//! | `skip` | not a column: filled with `Default::default()` on reads |
//! | `version` | an integer for optimistic locking ([`ColumnRole::Version`]) |
//! | `created_at`, `updated_at` | set to the server's `now()` ([`ColumnRole`]) |
//! | `soft_delete` | `delete` marks the row; queries leave it out ([`ColumnRole::SoftDelete`]) |
//! | `references = "users(id)"` | a foreign key ([`ForeignKey`]) |
//! | `has_many(…)`, `belongs_to(…)`, … | a relation field ([`Relation`], [guide](crate::guide::relations)) |
//!
//! Struct attribute: `#[rdb(table = "name")]`, otherwise the struct's name in
//! snake case.
//!
//! # On any executor
//!
//! Every call takes an [`Executor`]: a
//! [`Client`](crate::Client), a reference to one, or a transaction. The
//! same ORM code runs on its own, each statement committing by itself, or
//! inside a transaction, unchanged. [`ModelExt`] is implemented for every
//! executor (`client.insert(&row)`, `tx.insert(&row)`), and the query
//! builder's terminal calls take one (`.all(&client)`, `.all(&tx)`).
//!
//! Outside a transaction each call is one statement and commits on its own.
//! [`ModelExt::insert_many`] is one multi-row statement per chunk: atomic
//! within a chunk, not across chunks.
//!
//! The [`Migrator`] stays on a [`Client`](crate::Client): its lock row must
//! be visible to other processes while it migrates, which a lock taken
//! inside an uncommitted transaction is not.

mod bulk;
mod cache;
mod keyset;
mod migrate;
mod projection;
mod query;
mod relations;
mod search;
pub(crate) mod shard_meta;
mod upsert;

pub use bulk::UPDATE_MANY_MAX_BYTES;
pub use cache::{CACHE_PREFIX, Cached};
pub use keyset::{Cursor, Page, RowStream};
pub use migrate::{
    AutoMigrate, BoxFuture, MigrationPlan, MigrationReport, Migrator, StepState, StepStatus,
    SyncPolicy,
};
pub use projection::{Agg, Aggregate, Columns, Ordered, Projected, Projection, count_rows};
pub use query::{Column, Expr, Order, Select, Update};
pub use search::{Search, SearchHit, SearchMode};
pub use relations::{
    ModelRelations, RELATION_CHUNK, Relation, RelationKind, RelationSlot, Synced, Through, With,
};
pub use shard_meta::{ShardFamily, ShardKey, ShardKeyType, Sharding};
pub use upsert::{InsertMany, Upsert, UpsertNothing};

use std::future::Future;

use crate::admin::IndexMethod;
use crate::executor::Executor;
use crate::params::{push_ident, push_param};
use crate::row::FromRow;
use crate::to_sql::ToSql;
use crate::{Error, Result};

/// One column of a [`Model`], as the derive describes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnDef {
    /// The column's name.
    pub name: &'static str,
    /// The DDL type: `BIGINT`, `TEXT`, `NUMERIC`, `JSONB`, `BIGINT[]`, …
    pub sql_type: &'static str,
    /// Whether it may hold NULL (the field is an `Option`).
    pub nullable: bool,
    /// Whether it is (part of) the primary key.
    pub primary_key: bool,
    /// Assigned by the server: never written by an insert.
    pub serial: bool,
    /// Whether a unique key covers it.
    pub unique: bool,
    /// The secondary index on it, if any.
    pub index: Option<IndexMethod>,
    /// A `DEFAULT` expression for the DDL.
    pub default: Option<&'static str>,
    /// Read as `col::text`: a type the native protocol sends in a form this
    /// client cannot decode (`jsonb`, arrays, `NUMERIC(p, s)`).
    pub read_as_text: bool,
    /// Names this column had before (`#[rdb(renamed_from = "…")]`): a
    /// migrator that finds one of them, and not this name, renames it.
    pub renamed_from: &'static [&'static str],
    /// What the ORM writes into it itself, if anything.
    pub role: ColumnRole,
    /// The foreign key the DDL declares on it (`#[rdb(references =
    /// "users(id)")]`).
    pub references: Option<ForeignKey>,
}

/// A column's foreign key: `REFERENCES table (column) [ON DELETE …] [ON
/// UPDATE …]`, written by `CREATE TABLE` and by a migrator's `ADD COLUMN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForeignKey {
    /// The referenced table.
    pub table: &'static str,
    /// The referenced column: its primary key or a unique column.
    pub column: &'static str,
    /// `CASCADE`, `RESTRICT`, `SET NULL`, `SET DEFAULT` or `NO ACTION`.
    pub on_delete: Option<&'static str>,
    /// As `on_delete`, on an update of the referenced key.
    pub on_update: Option<&'static str>,
}

/// A column the ORM maintains itself, from its field attribute.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ColumnRole {
    /// An ordinary column: written as the field holds it.
    #[default]
    Plain,
    /// `#[rdb(version)]`, an integer for optimistic locking: an insert
    /// writes 1, every update writes `version + 1` and only matches the row
    /// at the version the struct holds, and a delete matches only that
    /// version too. A write that finds the row at another version is
    /// [`Error::Conflict`].
    Version,
    /// `#[rdb(created_at)]`: `now()` on insert (the server's clock), never
    /// written again.
    CreatedAt,
    /// `#[rdb(updated_at)]`: `now()` on insert and on every update.
    UpdatedAt,
    /// `#[rdb(soft_delete)]`, a nullable timestamp: `delete` sets it to
    /// `now()` instead of removing the row, and queries leave out rows
    /// where it is set (see [`Select::with_deleted`]).
    SoftDelete,
}

/// A struct stored as a table's rows. Derive it: `#[derive(Model)]`.
pub trait Model: FromRow + Sized {
    /// The table's name.
    const TABLE: &'static str;
    /// In select-list order: column `i` of every row this trait reads is
    /// `COLUMNS[i]`.
    const COLUMNS: &'static [ColumnDef];
    /// Names the table had before (`#[rdb(renamed_from = "…")]` on the
    /// struct), for a migrator to rename.
    const RENAMED_FROM: &'static [&'static str] = &[];
    /// The table's hash partitioning (`#[rdb(partition_by = "…")]` on the
    /// struct), if it is partitioned.
    const PARTITION: Option<Partitioning> = None;
    /// How the table compresses each row's variable-width values as one
    /// frame (`#[rdb(row_compression = "zstd(9)")]` on the struct), as the
    /// server names it in `pg_class.reloptions`: `zstd` or `zstd(n)`. `None`
    /// for none, the server's default.
    const ROW_COMPRESSION: Option<&'static str> = None;
    /// The columns that store their values compressed
    /// (`#[rdb(compression = "zstd(19)")]` on a field), each with its method
    /// as the server names it in `pg_attribute.attcompression`: `zstd` or
    /// `zstd(n)`. A column not listed stores its values as they are, the
    /// server's default.
    const COLUMN_COMPRESSION: &'static [(&'static str, &'static str)] = &[];
    /// Where the rows live in a sharded deployment (`#[rdb(shard_by =
    /// "…")]`, `#[rdb(shard = "global")]`; by default the leading
    /// `partition_by` column, else global). Plain data: hashing happens only
    /// in a `shard::Router` (feature `sharding`).
    const SHARD: Sharding = Sharding::Global;
    /// The model is a ledger table (`#[rdb(ledger = "7 years")]`): created
    /// with `CREATE LEDGER TABLE`, and never updated, upserted, restored or
    /// dropped through this client, which refuses those before sending.
    /// Plain data; the server's guard is what holds (docs/ledger-and-vault-plan.md).
    const LEDGER: Option<LedgerSpec> = None;

    /// This row's shard key value: `None` for a model that is not sharded.
    /// Never hashed here.
    fn shard_key(&self) -> Option<ShardKey<'_>> {
        None
    }

    /// Writes this value's column `i` as a literal into `out`.
    fn write_value(&self, column: usize, out: &mut String) -> Result<()>;

    /// Appends column `i`'s text form (see [`crate::kv::text_form`]) to
    /// `out`, for the key/value cache: `false`, writing nothing, for a NULL.
    fn write_text(&self, column: usize, out: &mut Vec<u8>) -> Result<bool>;

    /// Runs the model's [`ModelHooks`] before a write: what the derive
    /// writes for `#[rdb(hooks)]`. The default does nothing.
    #[doc(hidden)]
    fn __rdb_before(&self, write: Write) -> Result<()> {
        let _ = write;
        Ok(())
    }

    /// Runs [`ModelHooks::after_load`] on a row the ORM read: what the
    /// derive writes for `#[rdb(hooks)]`. The default does nothing.
    #[doc(hidden)]
    fn __rdb_after_load(&mut self) {}
}

/// Checks and reactions a model opts into with `#[rdb(hooks)]` on the
/// struct, then implements: every method has a default that does nothing.
///
/// They run on this side, synchronously, on the row given:
///
/// | hook | runs | failing |
/// |---|---|---|
/// | [`validate`](Self::validate) | before `insert`, `insert_many` (each row), `upsert`, `update`, `update_many`, `restore` | [`Error::Invalid`], nothing sent |
/// | [`before_insert`](Self::before_insert) | after `validate`, before `insert`, `insert_many`, `upsert` | its error, nothing sent |
/// | [`before_update`](Self::before_update) | after `validate`, before `update`, `update_many`, `upsert`, `restore` | its error, nothing sent |
/// | [`before_delete`](Self::before_delete) | before `delete`, `force_delete` | its error, nothing sent |
/// | [`after_load`](Self::after_load) | on every row the ORM reads into the model: queries, `find`, relations, pages, streams, the rows writes return, the cache | |
///
/// An upsert may insert or update, so it runs both `before_*` hooks. The
/// bulk `query().update()` and `query().delete()` take no rows, so they run
/// none.
///
/// ```no_run
/// use rasterizeddb_client::prelude::*;
/// use rasterizeddb_client::orm::ModelHooks;
///
/// #[derive(Model, Debug, Clone)]
/// #[rdb(hooks)]
/// struct User {
///     #[rdb(primary_key, serial)]
///     id: i64,
///     email: String,
///     #[rdb(skip)]
///     domain: String,
/// }
///
/// impl ModelHooks for User {
///     fn validate(&self) -> std::result::Result<(), String> {
///         if self.email.contains('@') { Ok(()) } else { Err(format!("{:?} is not an email", self.email)) }
///     }
///     fn after_load(&mut self) {
///         self.domain = self.email.split('@').nth(1).unwrap_or("").to_string();
///     }
/// }
/// ```
pub trait ModelHooks {
    /// Whether the row may be written; the text says what is wrong.
    fn validate(&self) -> std::result::Result<(), String> {
        Ok(())
    }

    /// Before an insert (or an upsert).
    fn before_insert(&self) -> Result<()> {
        Ok(())
    }

    /// Before an update (or an upsert, or a restore).
    fn before_update(&self) -> Result<()> {
        Ok(())
    }

    /// Before a delete.
    fn before_delete(&self) -> Result<()> {
        Ok(())
    }

    /// On a row just read.
    fn after_load(&mut self) {}
}

/// Which write a row's hooks run before.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Write {
    Insert,
    Update,
    Upsert,
    Delete,
}

/// Inside a router's single-shard transaction (`Router::begin_for`,
/// `transaction_for`), refuses a row that does not live on the
/// transaction's shard, before anything is sent: a wrong key is
/// [`Error::CrossShard`], never a misrouted row. A no-op everywhere else.
pub(crate) fn shard_guard<E: Executor + ?Sized, M: Model>(db: &E, row: &M) -> Result<()> {
    #[cfg(feature = "sharding")]
    if let Some(scope) = db.__shard_scope() {
        return scope.check(row);
    }
    let _ = (db, row);
    Ok(())
}

/// What the derive's `__rdb_before` calls for a model with `#[rdb(hooks)]`.
#[doc(hidden)]
pub fn run_hooks<M: Model + ModelHooks>(m: &M, write: Write) -> Result<()> {
    if write != Write::Delete {
        m.validate()
            .map_err(|problem| Error::Invalid(format!("{}: {problem}", M::TABLE)))?;
    }
    match write {
        Write::Insert => m.before_insert(),
        Write::Update => m.before_update(),
        Write::Upsert => {
            m.before_insert()?;
            m.before_update()
        }
        Write::Delete => m.before_delete(),
    }
}

/// Every row of `rows` as a model, with [`ModelHooks::after_load`] run.
pub(crate) fn decode_models<M: Model>(rows: &crate::Rows) -> Result<Vec<M>> {
    let mut out: Vec<M> = rows.decode_all()?;
    for m in &mut out {
        m.__rdb_after_load();
    }
    Ok(out)
}

/// The first row of `rows` as a model, with [`ModelHooks::after_load`] run.
pub(crate) fn decode_model<M: Model>(rows: &crate::Rows) -> Result<Option<M>> {
    let mut out: Option<M> = rows.decode_first()?;
    if let Some(m) = &mut out {
        m.__rdb_after_load();
    }
    Ok(out)
}

/// The Rust side of a column type: what DDL names it and how it is read.
/// Implemented for the types the derive maps by itself; give a field of any
/// other type `#[rdb(sql_type = "…")]`.
pub trait SqlType {
    /// The column type a `CREATE TABLE` gives this Rust type.
    const SQL_TYPE: &'static str;
    /// Whether the type holds NULL (`Option<T>`).
    const NULLABLE: bool = false;
    /// See [`ColumnDef::read_as_text`].
    const READ_AS_TEXT: bool = false;
}

impl<T: SqlType> SqlType for Option<T> {
    const SQL_TYPE: &'static str = T::SQL_TYPE;
    const NULLABLE: bool = true;
    const READ_AS_TEXT: bool = T::READ_AS_TEXT;
}

impl<T: SqlType + ?Sized> SqlType for Box<T> {
    const SQL_TYPE: &'static str = T::SQL_TYPE;
    const NULLABLE: bool = T::NULLABLE;
    const READ_AS_TEXT: bool = T::READ_AS_TEXT;
}

macro_rules! sql_type {
    ($($t:ty => $name:literal $(as_text $text:literal)?),* $(,)?) => {$(
        impl SqlType for $t {
            const SQL_TYPE: &'static str = $name;
            $(const READ_AS_TEXT: bool = $text;)?
        }
    )*};
}

sql_type!(
    bool => "BOOLEAN",
    i8 => "SMALLINT",
    i16 => "SMALLINT",
    i32 => "INTEGER",
    i64 => "BIGINT",
    u16 => "INTEGER",
    u32 => "BIGINT",
    u64 => "UBIGINT",
    i128 => "HUGEINT",
    f32 => "REAL",
    f64 => "DOUBLE PRECISION",
    String => "TEXT",
    Vec<u8> => "BYTEA",
    crate::Uuid => "UUID",
    crate::Timestamp => "TIMESTAMPTZ",
    std::time::SystemTime => "TIMESTAMPTZ",
    crate::Date => "DATE",
    crate::Time => "TIME",
    crate::Interval => "INTERVAL",
    crate::Numeric => "NUMERIC" as_text true,
    crate::Json => "JSONB" as_text true,
    crate::Vector => "VECTOR",
    Vec<bool> => "BOOLEAN[]" as_text true,
    Vec<i16> => "SMALLINT[]" as_text true,
    Vec<i32> => "INTEGER[]" as_text true,
    Vec<i64> => "BIGINT[]" as_text true,
    Vec<f32> => "REAL[]" as_text true,
    Vec<f64> => "DOUBLE PRECISION[]" as_text true,
    Vec<String> => "TEXT[]" as_text true,
    Vec<crate::Uuid> => "UUID[]" as_text true,
    Vec<crate::Timestamp> => "TIMESTAMPTZ[]" as_text true,
    Vec<crate::Date> => "DATE[]" as_text true,
    Vec<crate::Numeric> => "NUMERIC[]" as_text true,
    Vec<Option<i32>> => "INTEGER[]" as_text true,
    Vec<Option<i64>> => "BIGINT[]" as_text true,
    Vec<Option<String>> => "TEXT[]" as_text true,
);

#[cfg(feature = "uuid")]
sql_type!(uuid::Uuid => "UUID");

#[cfg(feature = "chrono")]
sql_type!(
    chrono::DateTime<chrono::Utc> => "TIMESTAMPTZ",
    chrono::NaiveDateTime => "TIMESTAMP",
    chrono::NaiveDate => "DATE",
    chrono::NaiveTime => "TIME",
);

#[cfg(feature = "serde_json")]
sql_type!(serde_json::Value => "JSONB" as_text true);

// ----------------------------------------------------------------- statements

fn ident(name: &str) -> Result<String> {
    let mut out = String::new();
    push_ident(&mut out, name)?;
    Ok(out)
}

/// The model's select list, in [`Model::COLUMNS`] order, with the casts that
/// make every column readable.
pub fn select_list<M: Model>() -> Result<String> {
    let mut out = String::new();
    for (i, column) in M::COLUMNS.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        push_ident(&mut out, column.name)?;
        if column.read_as_text {
            out.push_str("::text");
        }
    }
    Ok(out)
}

fn primary_key<M: Model>() -> Result<Vec<usize>> {
    let key: Vec<usize> = M::COLUMNS
        .iter()
        .enumerate()
        .filter(|(_, c)| c.primary_key)
        .map(|(i, _)| i)
        .collect();
    if key.is_empty() {
        return Err(Error::Unsupported(format!(
            "{} has no #[rdb(primary_key)] field, so a row of it cannot be found again",
            M::TABLE
        )));
    }
    Ok(key)
}

/// The `#[rdb(version)]` column, if the model has one.
pub(crate) fn version_column<M: Model>() -> Option<usize> {
    role_column::<M>(ColumnRole::Version)
}

/// The column with `role`, if the model has one.
pub(crate) fn role_column<M: Model>(role: ColumnRole) -> Option<usize> {
    M::COLUMNS.iter().position(|c| c.role == role)
}

/// The `#[rdb(soft_delete)]` column's name, if the model has one.
pub(crate) fn soft_delete_column<M: Model>() -> Option<&'static str> {
    role_column::<M>(ColumnRole::SoftDelete).map(|i| M::COLUMNS[i].name)
}

/// ` AND version = <the struct's version>`, when the model has one.
fn push_version_check<M: Model>(
    m: &M,
    lead: &str,
    qualifier: Option<&str>,
    out: &mut String,
) -> Result<()> {
    if let Some(v) = version_column::<M>() {
        out.push_str(lead);
        if let Some(table) = qualifier {
            out.push_str(table);
            out.push('.');
        }
        push_ident(out, M::COLUMNS[v].name)?;
        out.push_str(" = ");
        m.write_value(v, out)?;
    }
    Ok(())
}

/// Column `i`'s value as an `INSERT` writes it: the field, or what the ORM
/// maintains itself (`1` for a version, `now()` for a timestamp).
fn push_insert_value<M: Model>(m: &M, i: usize, out: &mut String) -> Result<()> {
    match M::COLUMNS[i].role {
        ColumnRole::Version => {
            out.push('1');
            Ok(())
        }
        ColumnRole::CreatedAt | ColumnRole::UpdatedAt => {
            out.push_str("now()");
            Ok(())
        }
        _ => m.write_value(i, out),
    }
}

/// The assignments every ORM update of a row adds: `version = version + 1`
/// and `updated_at = now()`, for the model's columns with those roles.
pub(crate) fn maintained_sets<M: Model>(qualifier: Option<&str>) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for column in M::COLUMNS {
        let name = ident(column.name)?;
        match column.role {
            ColumnRole::Version => out.push(match qualifier {
                Some(t) => format!("{name} = {t}.{name} + 1"),
                None => format!("{name} = {name} + 1"),
            }),
            ColumnRole::UpdatedAt => out.push(format!("{name} = now()")),
            _ => {}
        }
    }
    Ok(out)
}

/// `a = 1 AND b = 'x'` over the primary key, from `m`'s values.
fn key_predicate<M: Model>(m: &M, out: &mut String) -> Result<()> {
    for (n, i) in primary_key::<M>()?.into_iter().enumerate() {
        if n > 0 {
            out.push_str(" AND ");
        }
        push_ident(out, M::COLUMNS[i].name)?;
        out.push_str(" = ");
        m.write_value(i, out)?;
    }
    Ok(())
}

/// `INSERT INTO t (…) VALUES (…), … RETURNING …`, leaving out serial columns.
pub fn insert_sql<M: Model>(rows: &[&M]) -> Result<String> {
    if rows.is_empty() {
        return Err(Error::Param("an insert needs at least one row".to_string()));
    }
    let (head, tail) = insert_frame::<M>()?;
    let mut sql = head;
    for (r, row) in rows.iter().enumerate() {
        if r > 0 {
            sql.push_str(", ");
        }
        push_values_tuple(&mut sql, *row)?;
    }
    sql.push_str(&tail);
    Ok(sql)
}

/// What goes before the first `VALUES` tuple and after the last.
fn insert_frame<M: Model>() -> Result<(String, String)> {
    let mut head = format!("INSERT INTO {} (", ident(M::TABLE)?);
    let mut first = true;
    for column in M::COLUMNS.iter().filter(|c| !c.serial) {
        if !first {
            head.push_str(", ");
        }
        first = false;
        push_ident(&mut head, column.name)?;
    }
    head.push_str(") VALUES ");
    Ok((head, format!(" RETURNING {}", select_list::<M>()?)))
}

/// `(v1, v2, …)` for the row's non-serial columns.
fn push_values_tuple<M: Model>(out: &mut String, row: &M) -> Result<()> {
    out.push('(');
    let mut first = true;
    for (i, column) in M::COLUMNS.iter().enumerate() {
        if column.serial {
            continue;
        }
        if !first {
            out.push_str(", ");
        }
        first = false;
        push_insert_value(row, i, out)?;
    }
    out.push(')');
    Ok(())
}

/// `INSERT … ON CONFLICT (<primary key>) DO UPDATE SET <every other column> =
/// EXCLUDED.<column> RETURNING …`. Every column is written, serial ones too:
/// an upsert names its row. With a `#[rdb(version)]` column the insert
/// writes version 1 and the update `version + 1`, `WHERE` the stored
/// version is the struct's: no row back then means a conflict.
pub fn upsert_sql<M: Model>(m: &M) -> Result<String> {
    upsert::upsert_statement(&[m], None, &upsert::Action::UpdateDefault, true)
}

/// `UPDATE t SET <every non-key column> WHERE <key> RETURNING …`; with a
/// `#[rdb(version)]` column, `version = version + 1 … AND version = <the
/// struct's>`.
pub fn update_sql<M: Model>(m: &M) -> Result<String> {
    // A versioned ledger table takes updates (each a new, chained version).
    if !M::LEDGER.is_some_and(|l| l.versioned) {
        refuse_on_ledger::<M>("UPDATE")?;
    }
    let mut sets = Vec::new();
    for (i, column) in M::COLUMNS.iter().enumerate() {
        if column.primary_key || column.serial {
            continue;
        }
        match column.role {
            // Maintained below, or never written by an update (a creation
            // time; a deletion, which delete and restore write).
            ColumnRole::Version
            | ColumnRole::UpdatedAt
            | ColumnRole::CreatedAt
            | ColumnRole::SoftDelete => {}
            _ => {
                let mut set = ident(column.name)?;
                set.push_str(" = ");
                m.write_value(i, &mut set)?;
                sets.push(set);
            }
        }
    }
    let plain = sets.len();
    sets.extend(maintained_sets::<M>(None)?);
    let mut sql = format!("UPDATE {} SET {}", ident(M::TABLE)?, sets.join(", "));
    if plain == 0 {
        return Err(Error::Unsupported(format!(
            "{} has no column outside its primary key to update",
            M::TABLE
        )));
    }
    sql.push_str(" WHERE ");
    key_predicate(m, &mut sql)?;
    push_version_check(m, " AND ", None, &mut sql)?;
    sql.push_str(" RETURNING ");
    sql.push_str(&select_list::<M>()?);
    Ok(sql)
}

/// What [`ModelExt::delete`] sends: `DELETE FROM t WHERE <primary key>`,
/// and `AND version = <the struct's>` with a `#[rdb(version)]` column. With
/// a `#[rdb(soft_delete)]` column, `UPDATE t SET deleted_at = now()` (and
/// the version and update time) of the row while it is not deleted.
pub fn delete_sql<M: Model>(m: &M) -> Result<String> {
    match soft_delete_column::<M>() {
        Some(column) => {
            let column = ident(column)?;
            let mut sets = vec![format!("{column} = now()")];
            sets.extend(maintained_sets::<M>(None)?);
            let mut sql = format!("UPDATE {} SET {} WHERE ", ident(M::TABLE)?, sets.join(", "));
            key_predicate(m, &mut sql)?;
            push_version_check(m, " AND ", None, &mut sql)?;
            sql.push_str(&format!(" AND {column} IS NULL"));
            Ok(sql)
        }
        None => force_delete_sql(m),
    }
}

/// `DELETE FROM t WHERE <primary key> [AND version = …]`: what
/// [`ModelExt::force_delete`] sends, removing the row whatever its
/// soft-delete column says.
pub fn force_delete_sql<M: Model>(m: &M) -> Result<String> {
    let mut sql = format!("DELETE FROM {} WHERE ", ident(M::TABLE)?);
    key_predicate(m, &mut sql)?;
    push_version_check(m, " AND ", None, &mut sql)?;
    Ok(sql)
}

/// `UPDATE t SET deleted_at = NULL … WHERE <key> [AND version = …]
/// RETURNING …`: what [`ModelExt::restore`] sends.
pub fn restore_sql<M: Model>(m: &M) -> Result<String> {
    refuse_on_ledger::<M>("restore")?;
    let column = soft_delete_column::<M>().ok_or_else(|| {
        Error::Unsupported(format!(
            "{} has no #[rdb(soft_delete)] column: there is nothing to restore",
            M::TABLE
        ))
    })?;
    let mut sets = vec![format!("{} = NULL", ident(column)?)];
    sets.extend(maintained_sets::<M>(None)?);
    let mut sql = format!("UPDATE {} SET {} WHERE ", ident(M::TABLE)?, sets.join(", "));
    key_predicate(m, &mut sql)?;
    push_version_check(m, " AND ", None, &mut sql)?;
    sql.push_str(" RETURNING ");
    sql.push_str(&select_list::<M>()?);
    Ok(sql)
}

/// What a versioned write that matched no row needs to say why: the row's
/// key as SQL, the version the struct holds, and the statement that reads
/// the version stored. `None` for a model without a version column.
pub(crate) struct VersionProbe {
    table: &'static str,
    key: String,
    expected: String,
    sql: String,
}

impl VersionProbe {
    pub(crate) fn of<M: Model>(m: &M) -> Result<Option<VersionProbe>> {
        Self::probe(m, false)
    }

    /// For a soft delete: only a row not yet deleted can conflict; one
    /// already deleted is "not there", as for a hard delete.
    pub(crate) fn of_live<M: Model>(m: &M) -> Result<Option<VersionProbe>> {
        Self::probe(m, true)
    }

    fn probe<M: Model>(m: &M, live: bool) -> Result<Option<VersionProbe>> {
        let Some(v) = version_column::<M>() else {
            return Ok(None);
        };
        let mut key = String::new();
        key_predicate(m, &mut key)?;
        let mut expected = String::new();
        m.write_value(v, &mut expected)?;
        let mut sql = format!(
            "SELECT {} FROM {} WHERE {key}",
            ident(M::COLUMNS[v].name)?,
            ident(M::TABLE)?
        );
        if live && let Some(column) = soft_delete_column::<M>() {
            sql.push_str(&format!(" AND {} IS NULL", ident(column)?));
        }
        Ok(Some(VersionProbe {
            table: M::TABLE,
            key,
            expected,
            sql,
        }))
    }

    /// After a write matched nothing: [`Error::Conflict`] when the row is
    /// there at another version, `None` when there is no such row.
    pub(crate) async fn classify<E: Executor + ?Sized>(self, db: &E) -> Result<Option<Error>> {
        let rows = db.run(&self.sql).await?;
        let Some(row) = rows.get(0) else {
            return Ok(None);
        };
        let stored: Option<i64> = row.get(0)?;
        Ok(Some(Error::Conflict(format!(
            "{} row {} was changed since it was read: the write expected version {}, the \
             table holds version {}; read the row again and retry",
            self.table,
            self.key,
            self.expected,
            stored.map_or("NULL".to_string(), |v| v.to_string())
        ))))
    }
}

fn find_sql<M: Model>(key: &[&dyn ToSql]) -> Result<String> {
    let columns = primary_key::<M>()?;
    if columns.len() != key.len() {
        return Err(Error::Param(format!(
            "{}'s primary key has {} column(s), {} value(s) were given",
            M::TABLE,
            columns.len(),
            key.len()
        )));
    }
    let mut sql = format!(
        "SELECT {} FROM {} WHERE ",
        select_list::<M>()?,
        ident(M::TABLE)?
    );
    for (n, (&i, value)) in columns.iter().zip(key).enumerate() {
        if n > 0 {
            sql.push_str(" AND ");
        }
        push_ident(&mut sql, M::COLUMNS[i].name)?;
        sql.push_str(" = ");
        push_param(&mut sql, &value.to_param())?;
    }
    if let Some(column) = soft_delete_column::<M>() {
        sql.push_str(&format!(" AND {} IS NULL", ident(column)?));
    }
    Ok(sql)
}

/// The statements that create the model's table, its unique keys and its
/// indexes, each safe to run again (`IF NOT EXISTS`).
pub fn create_table_sql<M: Model>() -> Result<Vec<String>> {
    TableSchema::of::<M>().create_sql_with(&Storage::of::<M>())
}

/// A ledger table's policy as a model declares it (`#[rdb(ledger = …,
/// ledger_drop_idle = …, ledger_anchor = …)]`): the clauses its
/// `CREATE LEDGER TABLE` is written with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerSpec {
    /// `NO DELETE UNTIL <retention> AFTER INSERT`, e.g. `"7 years"`.
    pub retention: &'static str,
    /// `NO DROP UNTIL <drop_idle> IDLE`.
    pub drop_idle: Option<&'static str>,
    /// `ANCHOR TO '<sink>', …`.
    pub anchors: &'static [&'static str],
    /// `VERSIONED`: rows may be updated; the server keeps every version.
    pub versioned: bool,
}

impl LedgerSpec {
    /// The clauses after the column list.
    pub fn clauses(&self) -> Result<String> {
        let unit = |v: &str| -> Result<()> {
            let ok = v.split_whitespace().count() == 2
                && v.split_whitespace().next().is_some_and(|n| n.bytes().all(|b| b.is_ascii_digit()))
                && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b' ');
            if ok { Ok(()) } else { Err(Error::Unsupported(format!("{v:?} is not a duration like \"7 years\""))) }
        };
        unit(self.retention)?;
        let mut c = format!("{}NO DELETE UNTIL {} AFTER INSERT", if self.versioned { "VERSIONED " } else { "" }, self.retention);
        if let Some(d) = self.drop_idle {
            unit(d)?;
            c.push_str(&format!(" NO DROP UNTIL {d} IDLE"));
        }
        if !self.anchors.is_empty() {
            let quoted: Vec<String> = self.anchors.iter().map(|a| format!("'{}'", a.replace('\'', "''"))).collect();
            c.push_str(&format!(" ANCHOR TO {}", quoted.join(", ")));
        }
        Ok(c)
    }
}

/// Refuses `what` on a ledger model before anything is sent.
pub(crate) fn refuse_on_ledger<M: Model>(what: &str) -> Result<()> {
    if M::LEDGER.is_some() {
        return Err(Error::Unsupported(format!(
            "{} is a ledger table: {what} is not allowed on it; it is append-only",
            M::TABLE
        )));
    }
    Ok(())
}

/// A model's table as data: what a [`Migrator`] keeps for each model it
/// syncs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableSchema {
    /// The table's name.
    pub table: &'static str,
    /// Names the table had before.
    pub renamed_from: &'static [&'static str],
    /// The columns, in select-list order.
    pub columns: &'static [ColumnDef],
    /// The table's hash partitioning, if any.
    pub partition: Option<Partitioning>,
}

/// How a model's table stores its values: [`Model::ROW_COMPRESSION`] and
/// [`Model::COLUMN_COMPRESSION`]. Kept beside a [`TableSchema`] rather than
/// in it, whose fields are public and constructible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Storage {
    pub(crate) row: Option<&'static str>,
    pub(crate) columns: &'static [(&'static str, &'static str)],
    pub(crate) ledger: Option<LedgerSpec>,
}

impl Storage {
    pub(crate) fn of<M: Model>() -> Self {
        Storage {
            row: M::ROW_COMPRESSION,
            columns: M::COLUMN_COMPRESSION,
            ledger: M::LEDGER,
        }
    }

    /// The method column `name` stores its values with, if any.
    pub(crate) fn column(&self, name: &str) -> Option<&'static str> {
        self.columns.iter().find(|(c, _)| *c == name).map(|(_, m)| *m)
    }
}

/// A table hash-partitioned on its partition key: `PARTITION BY HASH (a,
/// b) [PARTITIONS n]`, from `#[rdb(partition_by = "a, b", partitions = n)]`
/// on the struct.
///
/// The server routes each row to a partition by a hash of its key (one to
/// three `NOT NULL` columns, which every primary and unique key must
/// include); a statement fixing the key, or its leading column, touches one
/// partition. `partitions` is how many are declared at creation (the
/// server's default is 64); splits, merges and isolated keys change it
/// later, so it is not compared afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partitioning {
    /// The partition key's columns, in order.
    pub columns: &'static [&'static str],
    /// The partitions declared at creation; `None` for the server's
    /// default.
    pub partitions: Option<u32>,
}

impl Partitioning {
    /// `PARTITION BY HASH (…) [PARTITIONS n]`, as `CREATE TABLE` and
    /// `ALTER TABLE` write it.
    pub fn clause(&self) -> Result<String> {
        if self.columns.is_empty() || self.columns.len() > 3 {
            return Err(Error::Unsupported(
                "a hash partition key has one to three columns".to_string(),
            ));
        }
        let key = self
            .columns
            .iter()
            .map(|c| ident(c))
            .collect::<Result<Vec<_>>>()?;
        let mut sql = format!("PARTITION BY HASH ({})", key.join(", "));
        if let Some(n) = self.partitions {
            sql.push_str(&format!(" PARTITIONS {n}"));
        }
        Ok(sql)
    }
}

impl TableSchema {
    /// The schema of model `M`.
    pub fn of<M: Model>() -> Self {
        TableSchema {
            table: M::TABLE,
            renamed_from: M::RENAMED_FROM,
            columns: M::COLUMNS,
            partition: M::PARTITION,
        }
    }

    /// `name TYPE [NOT NULL] [DEFAULT …]`, as `CREATE TABLE` and
    /// `ADD COLUMN` write a column.
    pub(crate) fn column_ddl(column: &ColumnDef, compression: Option<&str>) -> Result<String> {
        let mut line = ident(column.name)?;
        line.push(' ');
        line.push_str(if column.serial {
            match column.sql_type {
                "BIGINT" => "BIGSERIAL",
                "INTEGER" => "SERIAL",
                "SMALLINT" => "SMALLSERIAL",
                other => {
                    return Err(Error::Unsupported(format!(
                        "column {}: a serial column is an integer, not {other}",
                        column.name
                    )));
                }
            }
        } else {
            column.sql_type
        });
        // Where PostgreSQL's grammar puts it: after the type, before the
        // constraints.
        if let Some(method) = compression {
            line.push_str(" COMPRESSION ");
            line.push_str(method);
        }
        if !column.nullable && !column.serial {
            line.push_str(" NOT NULL");
        }
        if let Some(default) = column.default {
            line.push_str(" DEFAULT ");
            line.push_str(default);
        }
        if let Some(key) = column.references {
            line.push_str(&format!(
                " REFERENCES {} ({})",
                ident(key.table)?,
                ident(key.column)?
            ));
            for (verb, action) in [("DELETE", key.on_delete), ("UPDATE", key.on_update)] {
                if let Some(action) = action {
                    line.push_str(&format!(" ON {verb} {action}"));
                }
            }
        }
        Ok(line)
    }

    /// `CREATE TABLE IF NOT EXISTS` (`… PARTITION BY HASH (…)` for a
    /// partitioned model), then the unique keys and indexes.
    ///
    /// A `TableSchema` does not carry the model's compression: for that,
    /// [`create_table_sql`] or a [`Migrator`](migrate::Migrator).
    pub fn create_sql(&self) -> Result<Vec<String>> {
        self.create_sql_with(&Storage::default())
    }

    /// [`create_sql`](Self::create_sql), with the model's compression.
    pub(crate) fn create_sql_with(&self, storage: &Storage) -> Result<Vec<String>> {
        let mut lines = Vec::new();
        for column in self.columns {
            lines.push(Self::column_ddl(column, storage.column(column.name))?);
        }
        let key: Vec<String> = self
            .columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| ident(c.name))
            .collect::<Result<_>>()?;
        if !key.is_empty() {
            lines.push(format!("PRIMARY KEY ({})", key.join(", ")));
        }
        let mut create = format!(
            "CREATE {}TABLE IF NOT EXISTS {} ({})",
            if storage.ledger.is_some() { "LEDGER " } else { "" },
            ident(self.table)?,
            lines.join(", ")
        );
        if let Some(ledger) = &storage.ledger {
            if self.partition.is_some() || storage.row.is_some() {
                return Err(Error::Unsupported(format!(
                    "{} is a ledger table: partitioning and row compression are not supported on one yet",
                    self.table
                )));
            }
            create.push(' ');
            create.push_str(&ledger.clauses()?);
        }
        if let Some(partition) = &self.partition {
            for column in partition.columns {
                if !self.columns.iter().any(|c| c.name == *column) {
                    return Err(Error::Unsupported(format!(
                        "{} is partitioned by {column}, which is not one of its columns",
                        self.table
                    )));
                }
            }
            create.push(' ');
            create.push_str(&partition.clause()?);
        }
        // Where PostgreSQL puts storage options: after the partitioning.
        if let Some(method) = storage.row {
            create.push_str(&format!(" WITH (row_compression = '{method}')"));
        }
        let mut statements = vec![create];
        statements.extend(self.keys_sql()?);
        Ok(statements)
    }

    /// The unique keys and indexes, each a statement that does nothing when
    /// what it makes is already there. Named as PostgreSQL names them
    /// (`<table>_<column>_key`, `<table>_<column>_idx`), so running them again
    /// finds the same names.
    pub fn keys_sql(&self) -> Result<Vec<String>> {
        let mut statements = Vec::new();
        for column in self.columns {
            if column.unique && !column.primary_key {
                let index = crate::admin::Index::on(self.table, &[column.name])
                    .unique()
                    .if_not_exists();
                statements.push(index.to_sql()?);
            }
            if let Some(method) = column.index {
                let index = crate::admin::Index::on(self.table, &[column.name])
                    .using(method)
                    .if_not_exists();
                statements.push(index.to_sql()?);
            }
        }
        Ok(statements)
    }
}

/// Rows per statement in [`ModelExt::insert_many`], at most.
pub const INSERT_CHUNK_ROWS: usize = 500;
/// Bytes of statement text per [`ModelExt::insert_many`] statement, about:
/// well under the 8 MiB answer limit, which the `RETURNING` rows come back
/// under.
pub const INSERT_CHUNK_BYTES: usize = 1 << 20;

/// The ORM's calls on any [`Executor`]: `client.insert(&row)` and the rest,
/// on a [`Client`](crate::Client) or inside a transaction.
///
/// Implemented for every [`Executor`]; bring it into scope (the prelude
/// does) and call it on one. Every future is `Send`, and none borrows the
/// row it was given past the call: the statement is written before the
/// future is returned.
pub trait ModelExt: Executor {
    /// Creates the model's table and indexes, if absent.
    fn create_table<M: Model>(&self) -> impl Future<Output = Result<()>> + Send {
        let statements = create_table_sql::<M>();
        async move {
            for statement in statements? {
                self.run(&statement).await?;
            }
            Ok(())
        }
    }

    /// `DROP TABLE IF EXISTS`.
    fn drop_table<M: Model>(&self) -> impl Future<Output = Result<()>> + Send {
        let sql = refuse_on_ledger::<M>("DROP TABLE through the ORM")
            .and_then(|()| ident(M::TABLE).map(|t| format!("DROP TABLE IF EXISTS {t}")));
        async move { self.run(&sql?).await.map(drop) }
    }

    /// Inserts one row and returns it as stored: serial columns and defaults
    /// filled in.
    fn insert<M: Model>(&self, row: &M) -> impl Future<Output = Result<M>> + Send {
        let sql = shard_guard(self, row)
            .and_then(|()| row.__rdb_before(Write::Insert))
            .and_then(|()| insert_sql(&[row]));
        async move {
            let rows = self.run(&sql?).await?;
            decode_model(&rows)?.ok_or(Error::RowCount {
                expected: "exactly 1",
                got: 0,
            })
        }
    }

    /// Inserts many rows, up to [`INSERT_CHUNK_ROWS`] rows and about
    /// [`INSERT_CHUNK_BYTES`] of text to a statement, and returns them as
    /// stored. A statement is atomic; the whole is not, unless it runs in a
    /// transaction.
    ///
    /// Await it as it is, or say what a clash does first:
    /// `.on_conflict((Account::email,)).do_nothing()`, `.do_update(…)`
    /// (see [`InsertMany`]).
    fn insert_many<'a, M: Model>(&'a self, rows: &'a [M]) -> InsertMany<'a, Self, M>
    where
        Self: Sized,
    {
        InsertMany::new(self, rows)
    }

    /// Inserts the row, or updates the one with its primary key. The row as
    /// stored. Every column is written as given, a serial key included: an
    /// upsert names its row, so set the key (a new row with `id: 0` is
    /// stored with id 0, not a sequence value; use [`insert`](Self::insert)
    /// for that).
    ///
    /// With a `#[rdb(version)]` column, a new row is stored at version 1 and
    /// an existing one is updated only at the version the struct holds;
    /// at another, [`Error::Conflict`].
    ///
    /// Await it as it is, or narrow it first: `.on_conflict(Account::email)`,
    /// `.do_update((Account::name,))`, `.do_update_all_except(…)`,
    /// `.do_nothing()` (see [`Upsert`]).
    fn upsert<'a, M: Model>(&'a self, row: &'a M) -> Upsert<'a, Self, M>
    where
        Self: Sized,
    {
        Upsert::new(self, row)
    }

    /// Updates the row with this primary key to these values, returning it as
    /// stored; [`Error::RowCount`] when there is no such row.
    ///
    /// With a `#[rdb(version)]` column the update writes `version + 1` and
    /// matches only the row at the version the struct holds. When it matches
    /// nothing, one more statement reads the stored version to say why:
    /// [`Error::Conflict`] when the row is there at another version,
    /// [`Error::RowCount`] when it is gone.
    fn update<M: Model>(&self, row: &M) -> impl Future<Output = Result<M>> + Send {
        let sql = shard_guard(self, row)
            .and_then(|()| row.__rdb_before(Write::Update))
            .and_then(|()| update_sql(row));
        let probe = VersionProbe::of(row);
        async move {
            let rows = self.run(&sql?).await?;
            if rows.is_empty()
                && let Some(probe) = probe?
                && let Some(conflict) = probe.classify(self).await?
            {
                return Err(conflict);
            }
            match rows.len() {
                1 => Ok(decode_model(&rows)?.expect("one row")),
                got => Err(Error::RowCount {
                    expected: "exactly 1",
                    got,
                }),
            }
        }
    }

    /// Updates every row given, by primary key, in **one** statement, so the
    /// whole change commits or none of it does, and returns the rows as
    /// stored, in the order given.
    ///
    /// `UPDATE t SET a = CASE id WHEN 1 THEN … WHEN 2 THEN … END, … WHERE id
    /// IN (1, 2) AND (SELECT COUNT(*) FROM t WHERE <each row's key, at its
    /// version>) = 2`: when any row is missing (or soft-deleted), or, with a
    /// `#[rdb(version)]` column, at another version than the struct's, the
    /// guard is false for every row and nothing is updated:
    /// [`Error::Conflict`], naming the rows (one more statement reads them
    /// to say which). Versions move and `#[rdb(updated_at)]` is set, as on
    /// [`update`](Self::update); every row is validated first.
    ///
    /// A change past [`UPDATE_MANY_MAX_BYTES`] of SQL is refused with
    /// [`Error::Unsupported`], never split: several statements could
    /// half-apply. Update fewer rows per call, or run several calls inside
    /// a transaction to make them one change.
    fn update_many<M: Model>(&self, rows: &[M]) -> impl Future<Output = Result<Vec<M>>> + Send {
        let plan = (!rows.is_empty()).then(|| {
            rows.iter().try_for_each(|r| shard_guard(self, r))?;
            let refs: Vec<&M> = rows.iter().collect();
            bulk::update_many_sql(&refs)
        });
        async move {
            match plan {
                None => Ok(Vec::new()),
                Some(plan) => plan?.run(self).await,
            }
        }
    }

    /// Deletes the row with this primary key. Whether there was one.
    ///
    /// With a `#[rdb(soft_delete)]` column it sets that column to `now()`
    /// instead (and moves the version and update time): the row stays,
    /// and queries leave it out. `false` when it was already deleted.
    /// [`force_delete`](Self::force_delete) removes it.
    ///
    /// With a `#[rdb(version)]` column the delete matches only the row at
    /// the version the struct holds, so a row changed since it was read is
    /// not deleted: [`Error::Conflict`]. A row already gone is `Ok(false)`,
    /// as without a version (one more statement tells the two apart).
    fn delete<M: Model>(&self, row: &M) -> impl Future<Output = Result<bool>> + Send {
        let sql = shard_guard(self, row)
            .and_then(|()| row.__rdb_before(Write::Delete))
            .and_then(|()| delete_sql(row));
        let probe = VersionProbe::of_live(row);
        async move { delete_checked(self, sql, probe).await }
    }

    /// Removes the row with this primary key: a `DELETE`, even for a model
    /// with a `#[rdb(soft_delete)]` column (where [`delete`](Self::delete)
    /// only marks it). Checks the version as `delete` does.
    fn force_delete<M: Model>(&self, row: &M) -> impl Future<Output = Result<bool>> + Send {
        let sql = shard_guard(self, row)
            .and_then(|()| row.__rdb_before(Write::Delete))
            .and_then(|()| force_delete_sql(row));
        let probe = VersionProbe::of(row);
        async move { delete_checked(self, sql, probe).await }
    }

    /// Clears a soft-deleted row's deletion time, and returns it as stored;
    /// [`Error::RowCount`] when there is no such row, [`Error::Conflict`]
    /// when its version moved. [`Error::Unsupported`] for a model without a
    /// `#[rdb(soft_delete)]` column.
    fn restore<M: Model>(&self, row: &M) -> impl Future<Output = Result<M>> + Send {
        let sql = shard_guard(self, row)
            .and_then(|()| row.__rdb_before(Write::Update))
            .and_then(|()| restore_sql(row));
        let probe = VersionProbe::of(row);
        async move {
            let rows = self.run(&sql?).await?;
            if rows.is_empty()
                && let Some(probe) = probe?
                && let Some(conflict) = probe.classify(self).await?
            {
                return Err(conflict);
            }
            match rows.len() {
                1 => Ok(decode_model(&rows)?.expect("one row")),
                got => Err(Error::RowCount {
                    expected: "exactly 1",
                    got,
                }),
            }
        }
    }

    /// The row whose (single-column) primary key is `key`.
    fn find<M: Model>(&self, key: impl ToSql) -> impl Future<Output = Result<Option<M>>> + Send {
        let sql = find_sql::<M>(&[&key]);
        async move { fetch_at_most_one(self, sql?).await }
    }

    /// The row whose composite primary key is `key`, in key column order.
    fn find_by_key<M: Model>(
        &self,
        key: &[&dyn ToSql],
    ) -> impl Future<Output = Result<Option<M>>> + Send {
        let sql = find_sql::<M>(key);
        async move { fetch_at_most_one(self, sql?).await }
    }

    /// Every row of the table.
    fn all<M: Model>(&self) -> impl Future<Output = Result<Vec<M>>> + Send {
        let sql = Select::<M>::new().to_sql();
        async move { decode_models(&self.run(&sql?).await?) }
    }
}

impl<E: Executor> ModelExt for E {}

async fn delete_checked<E: Executor + ?Sized>(
    db: &E,
    sql: Result<String>,
    probe: Result<Option<VersionProbe>>,
) -> Result<bool> {
    let rows = db.run(&sql?).await?;
    let deleted = rows.rows_affected().unwrap_or(rows.len() as u64) > 0;
    if !deleted
        && let Some(probe) = probe?
        && let Some(conflict) = probe.classify(db).await?
    {
        return Err(conflict);
    }
    Ok(deleted)
}

async fn fetch_at_most_one<E: Executor + ?Sized, M: Model>(
    db: &E,
    sql: String,
) -> Result<Option<M>> {
    let rows = db.run(&sql).await?;
    match rows.len() {
        0 | 1 => decode_model(&rows),
        got => Err(Error::RowCount {
            expected: "at most 1",
            got,
        }),
    }
}

/// The statements [`ModelExt::insert_many`] sends: up to
/// [`INSERT_CHUNK_ROWS`] rows and about [`INSERT_CHUNK_BYTES`] each.
fn insert_chunks<M: Model>(rows: &[M]) -> Result<Vec<String>> {
    let (head, tail) = insert_frame::<M>()?;
    let mut out = Vec::new();
    let mut sql = head.clone();
    let mut in_chunk = 0usize;
    let mut tuple = String::new();
    for row in rows {
        tuple.clear();
        push_values_tuple(&mut tuple, row)?;
        // A full chunk goes before this row joins it; a row past the byte
        // bound on its own still goes, alone.
        if in_chunk > 0
            && (in_chunk == INSERT_CHUNK_ROWS || sql.len() + 2 + tuple.len() > INSERT_CHUNK_BYTES)
        {
            sql.push_str(&tail);
            out.push(std::mem::replace(&mut sql, head.clone()));
            in_chunk = 0;
        }
        if in_chunk > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&tuple);
        in_chunk += 1;
    }
    if in_chunk > 0 {
        sql.push_str(&tail);
        out.push(sql);
    }
    Ok(out)
}

/// What every [`Model`] gets: [`query`](ModelQuery::query) for the builder.
pub trait ModelQuery: Model {
    /// A `SELECT` of this model's rows, to narrow with
    /// [`filter`](Select::filter) and run with [`all`](Select::all).
    fn query() -> Select<Self> {
        Select::new()
    }

    /// This model's rows read through the server's key/value cache, each
    /// kept for `ttl`: `User::cached(&client, ttl).find(7)`. See [`Cached`].
    fn cached(client: &crate::Client, ttl: std::time::Duration) -> Cached<'_, Self> {
        client.cached(ttl)
    }
}

impl<M: Model> ModelQuery for M {}

#[cfg(all(test, feature = "derive"))]
mod tests;

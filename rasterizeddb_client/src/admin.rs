//! The server's administrative statements as typed calls.
//!
//! Each method writes the statement the server's own grammar reads, with every
//! value quoted or checked so that it cannot change the statement, and reads
//! the answer into a struct. Most of these need a superuser login (the
//! server's rule): over a unix socket under `--rdb-socket-auth trust` every
//! connection is one.
//!
//! ```no_run
//! # async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
//! use rasterizeddb_client::admin::{Addressing, Placement, Store};
//!
//! client
//!     .admin()
//!     .add_store(
//!         &Store::s3("telemetry", "https://s3.example.com", "my-bucket")
//!             .region("eu-central-1")
//!             .prefix("pop-1/telemetry")
//!             .addressing(Addressing::Virtual)
//!             .credentials("AKIA…", "secret")
//!             .if_not_exists(),
//!     )
//!     .await?;
//! client.admin().place_table("events", &Placement::kv("telemetry")).await?;
//! # Ok(()) }
//! ```

use std::fmt;

use crate::client::Client;
use crate::params::{push_ident, push_text, quote_text};
use crate::row::Row;
use crate::value::Value;
use crate::{Error, Result};

/// The administrative calls of one [`Client`]; see [`Client::admin`].
pub struct Admin<'c> {
    client: &'c Client,
}

// ------------------------------------------------------------------- helpers

/// A name the storage and replication surfaces read as one bare word: they
/// split on whitespace and know no quoting.
fn bare_word<'n>(name: &'n str, what: &str) -> Result<&'n str> {
    let ok = !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if ok {
        Ok(name)
    } else {
        Err(Error::Param(format!(
            "{what} {name:?} must be letters, digits, '_' and '-', starting with a letter or '_'"
        )))
    }
}

/// A table name for a statement that also takes a quoted identifier.
fn ident(name: &str) -> Result<String> {
    let mut out = String::new();
    push_ident(&mut out, name)?;
    Ok(out)
}

/// A value in a store's `WITH (…)` or `SET` list. The surface strips one layer
/// of `'…'` or `"…"` and knows no escape, so a value is wrapped in whichever
/// quote it does not contain. Never echoes the value: it may be a secret.
fn option_value(key: &str, value: &str) -> Result<String> {
    if value.contains(['\n', '\r', '\t', '\0']) {
        return Err(Error::Param(format!(
            "the value of {key} holds a control character, which the store grammar cannot carry"
        )));
    }
    if !value.contains('\'') {
        Ok(format!("'{value}'"))
    } else if !value.contains('"') {
        Ok(format!("\"{value}\""))
    } else {
        Err(Error::Param(format!(
            "the value of {key} holds both ' and \", which the store grammar cannot quote"
        )))
    }
}

fn text_lines(rows: crate::Rows) -> Result<Vec<String>> {
    rows.iter().map(|r| r.get::<String>(0)).collect()
}

fn ack_count(rows: &crate::Rows) -> u64 {
    rows.rows_affected().unwrap_or(0)
}

/// A row's column `i`, as `T`, for the fixed-shape `SHOW` answers.
macro_rules! col {
    ($row:expr, $i:expr) => {
        $row.get($i)?
    };
}

// -------------------------------------------------------------------- stores

/// How an S3 store addresses its bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Addressing {
    /// `https://bucket.endpoint/key` (the server's default).
    Virtual,
    /// `https://endpoint/bucket/key`, as MinIO and most self-hosted stores
    /// want.
    Path,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreKind {
    Directory,
    S3,
}

/// A key/value store definition, for [`Admin::add_store`].
///
/// Credentials go to the server's secrets file (mode 0600), never to its
/// store catalogue, and are redacted from the server log; `Debug` here
/// redacts them too. Without credentials the store signs with the server's
/// `AWS_*` environment.
#[derive(Clone)]
pub struct Store {
    name: String,
    kind: StoreKind,
    options: Vec<(&'static str, String)>,
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    session_token: Option<String>,
    if_not_exists: bool,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("options", &self.options)
            .field(
                "credentials",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field("if_not_exists", &self.if_not_exists)
            .finish()
    }
}

impl Store {
    fn new(name: &str, kind: StoreKind) -> Self {
        Store {
            name: name.to_string(),
            kind,
            options: Vec::new(),
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            if_not_exists: false,
        }
    }

    /// An S3-compatible object store: its endpoint URL and bucket.
    pub fn s3(name: &str, endpoint: &str, bucket: &str) -> Self {
        Store::new(name, StoreKind::S3)
            .option("ENDPOINT", endpoint)
            .option("BUCKET", bucket)
    }

    /// A directory on the server's disks.
    pub fn directory(name: &str, path: &str) -> Self {
        Store::new(name, StoreKind::Directory).option("PATH", path)
    }

    fn option(mut self, key: &'static str, value: impl Into<String>) -> Self {
        self.options.retain(|(k, _)| *k != key);
        self.options.push((key, value.into()));
        self
    }

    /// The S3 region (the server's default is `us-east-1`).
    pub fn region(self, region: &str) -> Self {
        self.option("REGION", region)
    }

    /// The key prefix the store's objects or files sit under (default `rdb`).
    pub fn prefix(self, prefix: &str) -> Self {
        self.option("PREFIX", prefix)
    }

    /// `ADDRESSING`: how the bucket is addressed (the server's default is virtual-hosted).
    pub fn addressing(self, addressing: Addressing) -> Self {
        self.option(
            "ADDRESSING",
            match addressing {
                Addressing::Virtual => "virtual",
                Addressing::Path => "path",
            },
        )
    }

    /// The store's own access key, instead of the server's environment.
    pub fn credentials(mut self, access_key_id: &str, secret_access_key: &str) -> Self {
        self.access_key_id = Some(access_key_id.to_string());
        self.secret_access_key = Some(secret_access_key.to_string());
        self
    }

    /// A session token, with [`credentials`](Self::credentials).
    pub fn session_token(mut self, token: &str) -> Self {
        self.session_token = Some(token.to_string());
        self
    }

    /// Bytes per chunk object. Must be a multiple of the page size.
    pub fn chunk_size(self, bytes: u64) -> Self {
        self.option("CHUNK_SIZE", bytes.to_string())
    }

    /// Bytes per page within a chunk.
    pub fn page_size(self, bytes: u64) -> Self {
        self.option("PAGE_SIZE", bytes.to_string())
    }

    /// Bytes of the store's read cache.
    pub fn cache_bytes(self, bytes: u64) -> Self {
        self.option("CACHE_BYTES", bytes.to_string())
    }

    /// Bytes a write may hold in memory before it spills.
    pub fn spill_bytes(self, bytes: u64) -> Self {
        self.option("SPILL_BYTES", bytes.to_string())
    }

    /// `COMPACT_CHUNK_BYTES`: the chunk size compaction rewrites to.
    pub fn compact_chunk_bytes(self, bytes: u64) -> Self {
        self.option("COMPACT_CHUNK_BYTES", bytes.to_string())
    }

    /// `CHUNK_FETCH_PAGES`: pages fetched together when a chunk is read.
    pub fn chunk_fetch_pages(self, pages: u64) -> Self {
        self.option("CHUNK_FETCH_PAGES", pages.to_string())
    }

    /// `READAHEAD_CHUNKS`: chunks read ahead of a sequential scan.
    pub fn readahead_chunks(self, chunks: u64) -> Self {
        self.option("READAHEAD_CHUNKS", chunks.to_string())
    }

    /// `MAX_DELTAS`: delta objects a chunk may gather before it is compacted.
    pub fn max_deltas(self, deltas: u64) -> Self {
        self.option("MAX_DELTAS", deltas.to_string())
    }

    /// `FLUSH_INTERVAL_MS`: how often buffered writes are flushed to the store.
    pub fn flush_interval_ms(self, ms: u64) -> Self {
        self.option("FLUSH_INTERVAL_MS", ms.to_string())
    }

    /// Succeed when a store of this name already exists with the same
    /// definition (an error names the fields when it differs). Credentials
    /// given are applied either way, which is how keys are rotated by a
    /// deployment that re-adds its stores on every start.
    pub fn if_not_exists(mut self) -> Self {
        self.if_not_exists = true;
        self
    }

    /// The statement, as it will be sent. It holds the credentials in the
    /// clear: do not log it.
    pub fn to_sql(&self) -> Result<String> {
        let name = bare_word(&self.name, "a store name")?;
        if self.access_key_id.is_some() != self.secret_access_key.is_some()
            || (self.session_token.is_some() && self.access_key_id.is_none())
        {
            return Err(Error::Param(
                "a store's access key id and secret go together, and a session token needs both"
                    .to_string(),
            ));
        }
        if self.kind == StoreKind::Directory && self.access_key_id.is_some() {
            return Err(Error::Param(
                "a directory store takes no credentials".to_string(),
            ));
        }
        let mut sql = String::from("STORAGE ADD STORE ");
        if self.if_not_exists {
            sql.push_str("IF NOT EXISTS ");
        }
        sql.push_str(name);
        sql.push_str(match self.kind {
            StoreKind::Directory => " dir",
            StoreKind::S3 => " s3",
        });
        let secrets = [
            ("ACCESS_KEY_ID", &self.access_key_id),
            ("SECRET_ACCESS_KEY", &self.secret_access_key),
            ("SESSION_TOKEN", &self.session_token),
        ];
        let mut entries = Vec::new();
        for (key, value) in &self.options {
            entries.push(format!("{key} = {}", option_value(key, value)?));
        }
        for (key, value) in secrets {
            if let Some(value) = value {
                if value.is_empty() {
                    return Err(Error::Param(format!("{key} is empty")));
                }
                entries.push(format!("{key} = {}", option_value(key, value)?));
            }
        }
        if !entries.is_empty() {
            sql.push_str(" WITH (");
            sql.push_str(&entries.join(", "));
            sql.push(')');
        }
        Ok(sql)
    }
}

/// One row of `SHOW STORAGE STORES`.
#[derive(Debug, Clone, PartialEq)]
pub struct StoreInfo {
    /// The store's name, as tables are placed on it (`kv:<name>`).
    pub name: String,
    /// `dir`, `s3`, or the name of a kind this server build cannot open.
    pub kind: String,
    /// An S3 store's endpoint; a directory store's path.
    pub endpoint: String,
    /// An S3 store's region; empty for a directory store.
    pub region: String,
    /// An S3 store's bucket; empty for a directory store.
    pub bucket: String,
    /// The key prefix (S3) or subdirectory (directory store) its data sits under.
    pub prefix: String,
    /// `path` or `virtual` (S3 only).
    pub addressing: String,
    /// Its tunables, as the server prints them.
    pub settings: String,
    /// `store` when it has its own credentials, `environment` otherwise.
    pub credentials: String,
    /// Tables placed on it.
    pub tables: i64,
    /// Whether the server has it open (a table on it has been used).
    pub opened: bool,
    /// Whether this server build can open a store of its kind.
    pub supported: bool,
}

impl StoreInfo {
    fn read(row: &Row<'_>) -> Result<Self> {
        let text = |i| row.get::<Option<String>>(i).map(Option::unwrap_or_default);
        Ok(StoreInfo {
            name: text(0)?,
            kind: text(1)?,
            endpoint: text(2)?,
            region: text(3)?,
            bucket: text(4)?,
            prefix: text(5)?,
            addressing: text(6)?,
            settings: text(7)?,
            credentials: text(8)?,
            tables: col!(row, 9),
            opened: col!(row, 10),
            supported: col!(row, 11),
        })
    }
}

/// Where a table's rows live, for [`Admin::place_table`] and
/// [`Admin::move_table`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// In memory only: gone at restart.
    Memory,
    /// On a key/value store added with [`Admin::add_store`].
    Kv(String),
    /// In a directory on the server.
    Directory(String),
}

impl Placement {
    /// On the key/value store `store`.
    pub fn kv(store: &str) -> Self {
        Placement::Kv(store.to_string())
    }

    /// In the directory `path` on the server.
    pub fn directory(path: &str) -> Self {
        Placement::Directory(path.to_string())
    }

    fn spec(&self) -> Result<String> {
        match self {
            Placement::Memory => Ok("'memory:'".to_string()),
            Placement::Kv(store) => {
                quote_text(&format!("kv:{}", bare_word(store, "a store name")?))
            }
            Placement::Directory(path) => {
                if path.starts_with("kv:") || path.starts_with("memory") {
                    return Err(Error::Param(format!(
                        "{path:?} would be read as a store or memory spec, not a directory"
                    )));
                }
                quote_text(path)
            }
        }
    }
}

// ------------------------------------------------------------------ indexes

/// How an index is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IndexMethod {
    /// A B-tree: equality and ranges (`=`, `<`, `BETWEEN`, `ORDER BY`).
    #[default]
    BTree,
    /// A hash index: equality only, smaller and faster for it.
    Hash,
    /// Over a `jsonb` column, with the `jsonb_ops` operator class.
    Gin,
    /// Over a `jsonb` column, with `jsonb_path_ops`.
    GinPathOps,
}

/// A search index, for [`Index::search`]: one that serves a kind of search
/// no B-tree can, and names an operator class after every column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SearchIndex {
    /// A trigram index over a text column (`USING gin (col gin_trgm_ops)`):
    /// serves `LIKE` / `ILIKE '%text%'`.
    Trigram,
    /// An approximate nearest-neighbour graph over a `vector` column
    /// (`USING hnsw (col vector_…_ops)`), built for one distance: it serves
    /// `ORDER BY col <op> $1 LIMIT k` for that distance's operator only.
    /// See `docs/vector-search.md`.
    Hnsw(VectorOps),
    /// `USING ivfflat`: accepted for pgvector compatibility, and builds the
    /// same graph as [`SearchIndex::Hnsw`].
    IvfFlat(VectorOps),
}

impl SearchIndex {
    /// The access method and the operator class each column is read with.
    fn method_and_opclass(self) -> (&'static str, &'static str) {
        match self {
            SearchIndex::Trigram => ("gin", "gin_trgm_ops"),
            SearchIndex::Hnsw(ops) => ("hnsw", ops.opclass()),
            SearchIndex::IvfFlat(ops) => ("ivfflat", ops.opclass()),
        }
    }
}

/// The distance a vector index is built for: its operator class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorOps {
    /// Euclidean distance, `<->` (`vector_l2_ops`, pgvector's default).
    #[default]
    L2,
    /// Cosine distance, `<=>` (`vector_cosine_ops`).
    Cosine,
    /// Negative inner product, `<#>` (`vector_ip_ops`).
    InnerProduct,
    /// Taxicab distance, `<+>` (`vector_l1_ops`).
    L1,
}

impl VectorOps {
    /// The operator class's name.
    pub fn opclass(self) -> &'static str {
        match self {
            VectorOps::L2 => "vector_l2_ops",
            VectorOps::Cosine => "vector_cosine_ops",
            VectorOps::InnerProduct => "vector_ip_ops",
            VectorOps::L1 => "vector_l1_ops",
        }
    }

    /// The distance operator the index serves.
    pub fn operator(self) -> &'static str {
        match self {
            VectorOps::L2 => "<->",
            VectorOps::Cosine => "<=>",
            VectorOps::InnerProduct => "<#>",
            VectorOps::L1 => "<+>",
        }
    }
}

/// An index definition, for [`Admin::create_index`].
#[derive(Debug, Clone)]
pub struct Index {
    table: String,
    columns: Vec<String>,
    name: Option<String>,
    method: IndexMethod,
    search: Option<SearchIndex>,
    unique: bool,
    if_not_exists: bool,
}

impl Index {
    /// An index on `table` over `columns`, in order.
    pub fn on(table: &str, columns: &[&str]) -> Self {
        Index {
            table: table.to_string(),
            columns: columns.iter().map(|c| c.to_string()).collect(),
            name: None,
            method: IndexMethod::BTree,
            search: None,
            unique: false,
            if_not_exists: false,
        }
    }

    /// The index's name (otherwise `<table>_<columns>_idx`, or `_key` when unique).
    pub fn name(mut self, name: &str) -> Self {
        self.name = Some(name.to_string());
        self
    }

    /// How the index is built (B-tree when not set).
    pub fn using(mut self, method: IndexMethod) -> Self {
        self.method = method;
        self.search = None;
        self
    }

    /// Build a search index instead: trigram, or a vector graph. Replaces
    /// any [`Index::using`]; the last of the two called wins.
    pub fn search(mut self, kind: SearchIndex) -> Self {
        self.search = Some(kind);
        self
    }

    /// A unique index. Created as a `UNIQUE` constraint, which is what the
    /// server enforces (it reads `CREATE UNIQUE INDEX` only over pgwire).
    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    /// Succeed without doing anything when an index of this name exists.
    pub fn if_not_exists(mut self) -> Self {
        self.if_not_exists = true;
        self
    }

    /// The index's name: as given, or `<table>_<columns>_idx` (`_key` for a
    /// unique one), as PostgreSQL names them.
    pub fn index_name(&self) -> String {
        self.name.clone().unwrap_or_else(|| {
            let suffix = if self.unique { "key" } else { "idx" };
            format!("{}_{}_{suffix}", self.table, self.columns.join("_"))
        })
    }

    /// The statement [`Admin::create_index`] sends.
    pub fn to_sql(&self) -> Result<String> {
        if self.columns.is_empty() {
            return Err(Error::Param(
                "an index needs at least one column".to_string(),
            ));
        }
        // An operator class names how each column is read: given after
        // every column for the methods that need one, after the last for
        // `jsonb_path_ops` as before.
        let per_column = self.search.map(|k| k.method_and_opclass().1);
        let columns = self
            .columns
            .iter()
            .map(|c| ident(c).map(|c| match per_column {
                Some(opclass) => format!("{c} {opclass}"),
                None => c,
            }))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let name = ident(&self.index_name())?;
        let table = ident(&self.table)?;
        let exists = if self.if_not_exists {
            "IF NOT EXISTS "
        } else {
            ""
        };
        if self.unique {
            if self.method != IndexMethod::BTree || self.search.is_some() {
                return Err(Error::Unsupported(
                    "a unique index is a UNIQUE constraint, which has no method".to_string(),
                ));
            }
            return Ok(format!(
                "ALTER TABLE {table} ADD CONSTRAINT {exists}{name} UNIQUE ({columns})"
            ));
        }
        let (method, opclass) = match (self.search, self.method) {
            (Some(kind), _) => (kind.method_and_opclass().0, ""),
            (None, IndexMethod::BTree) => ("btree", ""),
            (None, IndexMethod::Hash) => ("hash", ""),
            (None, IndexMethod::Gin) => ("gin", ""),
            (None, IndexMethod::GinPathOps) => ("gin", " jsonb_path_ops"),
        };
        Ok(format!(
            "CREATE INDEX {exists}{name} ON {table} USING {method} ({columns}{opclass})"
        ))
    }
}

// ----------------------------------------------------------- introspection

/// One row of `SHOW TABLES`.
#[derive(Debug, Clone, PartialEq)]
pub struct TableInfo {
    /// The table's name.
    pub name: String,
    /// `file`, `memory`, `kv`, …
    pub storage: String,
    /// Row slots in use, live rows and those vacuum has yet to reclaim.
    pub row_slots: i64,
    /// Columns, dropped ones included.
    pub columns: i64,
    /// Bytes of row data.
    pub data_bytes: i64,
    /// Bytes of row pointers.
    pub pointer_bytes: i64,
    /// Bytes of index data.
    pub index_bytes: i64,
    /// All of the table's bytes.
    pub total_bytes: i64,
    /// Bytes vacuum could give back.
    pub reclaimable_bytes: i64,
    /// Whether the filter index has caught up with the table.
    pub filters_ready: bool,
    /// Whether the table is read-only.
    pub immutable: bool,
    /// The primary key's columns, comma-separated; empty for none.
    pub primary_key: String,
}

/// One row of `DESCRIBE <table>`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnInfo {
    /// The column's position, from 1.
    pub position: i64,
    /// The column's name.
    pub name: String,
    /// As the engine names it: `BIGINT`, `TEXT`, `NUMERIC(10,2)`, …
    pub data_type: String,
    /// Its stored width in bytes (0 for a variable-width type).
    pub size: i64,
    /// Its offset within a row, for a fixed-width column.
    pub offset: i64,
    /// Whether it may hold NULL.
    pub nullable: bool,
    /// Whether a unique constraint covers it alone.
    pub unique: bool,
    /// Whether it is (part of) the primary key.
    pub primary_key: bool,
    /// Its `DEFAULT` expression, if it has one.
    pub default: Option<String>,
    /// Whether the filter index covers it.
    pub indexed: bool,
    /// Whether per-zone minimum and maximum are kept for it.
    pub zone_bounds: bool,
    /// For a shredded JSON column, the table holding its keys.
    pub json_table: Option<String>,
    /// Whether it was dropped (a dropped column keeps its slot until a rewrite).
    pub dropped: bool,
}

/// One row of `SHOW CONFIG`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigEntry {
    /// The setting's section (`wal`, `filter`, `vacuum`, …).
    pub section: String,
    /// The setting's name within its section.
    pub key: String,
    /// Its current value, if it has one to show.
    pub value: Option<String>,
    /// Whether `SET CONFIG` changes it without a restart.
    pub hot_reload: bool,
    /// How to change it: a `SET CONFIG` statement or a flag.
    pub set_with: String,
    /// What it does.
    pub help: String,
    /// A value set for the next start, if one is waiting.
    pub pending: Option<String>,
    /// The values it takes, when they are a list.
    pub options: Option<String>,
    /// Where its value came from (a flag, the config file, `SET CONFIG`).
    pub source: Option<String>,
}

/// A `metric, value, detail` row: the `STATS` and `STATUS` forms.
#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    /// What is measured.
    pub metric: String,
    /// Its value, as text.
    pub value: Option<String>,
    /// What the value means, or where it came from.
    pub detail: Option<String>,
}

/// One row of `SHOW PARTITIONS <table>`.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionInfo {
    /// The partition's id.
    pub pid: i64,
    /// The hash range's bounds, in hex.
    pub lo: String,
    /// The hash range's upper bound, in hex.
    pub hi: String,
    /// Where it is stored, when not in the table's own directory.
    pub location: Option<String>,
    /// Its state (`open`, `closed`, `moving`, …).
    pub state: String,
    /// Row slots in use.
    pub row_slots: i64,
    /// Its bytes on disk.
    pub total_bytes: i64,
}

/// One row of `SHOW BACKUPS`.
#[derive(Debug, Clone, PartialEq)]
pub struct BackupInfo {
    /// `snapshot` or `wal`.
    pub kind: String,
    /// The backup's id, as `RESTORE … FROM SNAPSHOT` takes it.
    pub id: String,
    /// When it was taken.
    pub created_at: String,
    /// The first log position it covers.
    pub start_lsn: i64,
    /// The last log position it covers.
    pub end_lsn: i64,
    /// Its size before compression.
    pub uncompressed_bytes: i64,
    /// Its size as stored.
    pub compressed_bytes: i64,
    /// Anything else the server reports about it.
    pub detail: Option<String>,
}

/// One row of `SHOW STORAGE LOCATIONS`.
#[derive(Debug, Clone, PartialEq)]
pub struct LocationInfo {
    /// The directory.
    pub location: String,
    /// `primary` or `backup`.
    pub role: String,
    /// Its share of new tables under a weighted policy.
    pub weight: i64,
    /// Whether new tables may be placed in it.
    pub enabled: bool,
    /// Whether it is the database's own directory.
    pub is_database_directory: bool,
    /// Tables stored in it.
    pub tables: i64,
    /// Free bytes on its filesystem.
    pub available_bytes: i64,
    /// Total bytes of its filesystem.
    pub total_bytes: i64,
}

/// A row whose columns this client names but does not type, for answers
/// whose shape is less settled (`SHOW REPLICATION PEER STATUS`).
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    /// The columns' names, in order.
    pub columns: &'static [&'static str],
    /// The values, in the order of [`columns`](Self::columns).
    pub values: Vec<Value>,
}

impl Record {
    /// The value of the column named `column`.
    pub fn get(&self, column: &str) -> Option<&Value> {
        let i = self.columns.iter().position(|c| *c == column)?;
        self.values.get(i)
    }
}

/// Where [`Admin::restore`] recovers to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreTarget {
    /// The newest state the backups hold.
    Latest,
    /// One snapshot, by the id `SHOW BACKUPS` lists.
    Snapshot(String),
    /// A log position.
    Lsn(u64),
    /// A point in time, RFC 3339 (`2026-11-16T12:00:00Z`).
    Time(String),
}

/// What a restore did.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoreReport {
    /// The snapshot restored from.
    pub snapshot_id: String,
    /// The directory the database was restored into.
    pub target_dir: String,
    /// The log position recovery reached.
    pub recovered_to_lsn: String,
    /// Files restored from the snapshot.
    pub files_restored: i64,
    /// Bytes restored from the snapshot.
    pub bytes_restored: i64,
    /// Log segments replayed on top of it.
    pub segments_replayed: i64,
    /// Log records applied.
    pub records_applied: i64,
    /// Log records past the target, not applied.
    pub records_discarded: i64,
}

/// What [`Admin::verify_table`], [`Admin::verify_database`] and
/// [`Admin::verify_backup`] found in one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    /// The table.
    pub table: String,
    /// The visible rows read back and decoded.
    pub rows_decoded: u64,
    /// Its columns.
    pub columns: u64,
    /// The indexes' and the filter's verdict.
    pub indexes: String,
    /// The row checksums' verdict: `n matched, n unchecked, n mismatched`,
    /// or `not kept` for a table created without `--data-checksums`.
    pub checksums: String,
    /// `ok`, or what was wrong.
    pub result: String,
    /// The snapshot a [`Admin::verify_backup`] restored.
    pub snapshot_id: Option<String>,
}

impl VerifyReport {
    /// Whether the table passed.
    pub fn is_ok(&self) -> bool {
        self.result == "ok"
    }
}

/// One line of a logical slot's changes ([`Admin::slot_changes`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotChange {
    /// The transaction's position, as `X/X`.
    pub lsn: String,
    /// The transaction's id.
    pub xid: String,
    /// `BEGIN n`, a row change in `test_decoding`'s text, or `COMMIT n`.
    pub data: String,
}

/// A role definition, for [`Admin::create_role`].
#[derive(Clone)]
pub struct Role {
    name: String,
    password: Option<String>,
    login: bool,
    superuser: bool,
    create_db: bool,
    create_role: bool,
    bypass_rls: bool,
    connection_limit: Option<i64>,
    valid_until: Option<String>,
}

impl fmt::Debug for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Role")
            .field("name", &self.name)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("login", &self.login)
            .field("superuser", &self.superuser)
            .field("create_db", &self.create_db)
            .field("create_role", &self.create_role)
            .field("bypass_rls", &self.bypass_rls)
            .field("connection_limit", &self.connection_limit)
            .field("valid_until", &self.valid_until)
            .finish()
    }
}

impl Role {
    /// A role that can log in (PostgreSQL's `CREATE USER`).
    pub fn user(name: &str) -> Self {
        Role { login: true, ..Role::group(name) }
    }

    /// A role that cannot log in until given LOGIN.
    pub fn group(name: &str) -> Self {
        Role {
            name: name.to_string(),
            password: None,
            login: false,
            superuser: false,
            create_db: false,
            create_role: false,
            bypass_rls: false,
            connection_limit: None,
            valid_until: None,
        }
    }

    /// May create databases (`CREATEDB`).
    pub fn create_db(mut self) -> Self {
        self.create_db = true;
        self
    }

    /// May create, alter and drop roles that are not superusers
    /// (`CREATEROLE`).
    pub fn create_role(mut self) -> Self {
        self.create_role = true;
        self
    }

    /// Is held to no row-level security policy (`BYPASSRLS`; a superuser's
    /// to give).
    pub fn bypass_rls(mut self) -> Self {
        self.bypass_rls = true;
        self
    }

    /// At most `limit` sessions at once (`CONNECTION LIMIT`; `-1` none).
    pub fn connection_limit(mut self, limit: i64) -> Self {
        self.connection_limit = Some(limit);
        self
    }

    /// Its password stops working after `timestamp` (`VALID UNTIL`, e.g.
    /// `2027-01-01 00:00:00+00`, or `infinity`).
    pub fn valid_until(mut self, timestamp: &str) -> Self {
        self.valid_until = Some(timestamp.to_string());
        self
    }

    /// The attribute clauses after the name, as `CREATE ROLE` takes them.
    fn options(&self) -> Result<String> {
        let mut sql = String::new();
        sql.push_str(if self.login { " LOGIN" } else { " NOLOGIN" });
        sql.push_str(if self.superuser { " SUPERUSER" } else { " NOSUPERUSER" });
        if self.create_db {
            sql.push_str(" CREATEDB");
        }
        if self.create_role {
            sql.push_str(" CREATEROLE");
        }
        if self.bypass_rls {
            sql.push_str(" BYPASSRLS");
        }
        if let Some(limit) = self.connection_limit {
            sql.push_str(&format!(" CONNECTION LIMIT {limit}"));
        }
        if let Some(until) = &self.valid_until {
            sql.push_str(" VALID UNTIL ");
            push_text(&mut sql, until)?;
        }
        if let Some(password) = &self.password {
            sql.push_str(" PASSWORD ");
            push_text(&mut sql, password)?;
        }
        Ok(sql)
    }
}

/// What a [`Grant`] is on.
#[derive(Debug, Clone)]
enum GrantTarget {
    Tables(Vec<String>),
    AllTables,
    Sequences(Vec<String>),
    Functions(Vec<String>),
}

/// A `GRANT` or `REVOKE` of privileges on objects, for [`Admin::grant`]
/// and [`Admin::revoke`]:
/// `Grant::privileges(&["SELECT", "INSERT"]).on_table("orders").to("app")`.
#[derive(Debug, Clone)]
pub struct Grant {
    privileges: Vec<String>,
    target: Option<GrantTarget>,
    grantees: Vec<String>,
    grant_option: bool,
    cascade: bool,
}

impl Grant {
    /// These privileges (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`,
    /// `REFERENCES`, `TRIGGER`, `USAGE`, `EXECUTE`, or `ALL`).
    pub fn privileges(privileges: &[&str]) -> Self {
        Grant {
            privileges: privileges.iter().map(|p| p.to_ascii_uppercase()).collect(),
            target: None,
            grantees: Vec::new(),
            grant_option: false,
            cascade: false,
        }
    }

    /// `privilege` on these columns only: `SELECT (a, b)`.
    pub fn columns(privilege: &str, columns: &[&str]) -> Result<Self> {
        let mut list = String::new();
        for (i, c) in columns.iter().enumerate() {
            if i > 0 {
                list.push_str(", ");
            }
            push_ident(&mut list, c)?;
        }
        Ok(Grant::privileges(&[&format!("{} ({list})", privilege.to_ascii_uppercase())]))
    }

    /// On one table or view.
    pub fn on_table(self, table: &str) -> Self {
        self.on_tables(&[table])
    }

    /// On these tables or views.
    pub fn on_tables(mut self, tables: &[&str]) -> Self {
        self.target = Some(GrantTarget::Tables(tables.iter().map(|t| t.to_string()).collect()));
        self
    }

    /// Every table and view there is now (`ALL TABLES IN SCHEMA public`).
    pub fn on_all_tables(mut self) -> Self {
        self.target = Some(GrantTarget::AllTables);
        self
    }

    /// On these sequences (USAGE, SELECT, UPDATE).
    pub fn on_sequences(mut self, sequences: &[&str]) -> Self {
        self.target = Some(GrantTarget::Sequences(sequences.iter().map(|t| t.to_string()).collect()));
        self
    }

    /// On these functions (EXECUTE).
    pub fn on_functions(mut self, functions: &[&str]) -> Self {
        self.target = Some(GrantTarget::Functions(functions.iter().map(|t| t.to_string()).collect()));
        self
    }

    /// Who receives it, or loses it; `public` for every role.
    pub fn to(mut self, grantee: &str) -> Self {
        self.grantees.push(grantee.to_string());
        self
    }

    /// The grantees may pass it on (`WITH GRANT OPTION`).
    pub fn with_grant_option(mut self) -> Self {
        self.grant_option = true;
        self
    }

    /// A revoke also takes back what the grantees passed on (`CASCADE`).
    pub fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }

    /// The statement: `GRANT` (`grant`) or `REVOKE`.
    pub fn to_sql(&self, grant: bool) -> Result<String> {
        let target = self.target.as_ref().ok_or_else(|| Error::Param("a grant needs an object: on_table, on_sequences, …".into()))?;
        if self.privileges.is_empty() || self.grantees.is_empty() {
            return Err(Error::Param("a grant needs privileges and at least one grantee".into()));
        }
        let names = |kind: &str, list: &[String]| -> Result<String> {
            let mut out = format!("{kind} ");
            for (i, n) in list.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                push_ident(&mut out, n)?;
            }
            Ok(out)
        };
        let on = match target {
            GrantTarget::Tables(t) => names("TABLE", t)?,
            GrantTarget::AllTables => "ALL TABLES IN SCHEMA public".to_string(),
            GrantTarget::Sequences(t) => names("SEQUENCE", t)?,
            GrantTarget::Functions(t) => names("FUNCTION", t)?,
        };
        let mut grantees = String::new();
        for (i, g) in self.grantees.iter().enumerate() {
            if i > 0 {
                grantees.push_str(", ");
            }
            if g.eq_ignore_ascii_case("public") {
                grantees.push_str("PUBLIC");
            } else {
                grantees.push_str(role_name(g)?);
            }
        }
        let privileges = self.privileges.join(", ");
        Ok(if grant {
            format!("GRANT {privileges} ON {on} TO {grantees}{}", if self.grant_option { " WITH GRANT OPTION" } else { "" })
        } else {
            format!("REVOKE {privileges} ON {on} FROM {grantees}{}", if self.cascade { " CASCADE" } else { "" })
        })
    }
}

/// A role, as [`Admin::roles`] lists it (`pg_roles`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleInfo {
    /// Its name.
    pub name: String,
    /// SUPERUSER.
    pub superuser: bool,
    /// LOGIN.
    pub login: bool,
    /// CREATEDB.
    pub create_db: bool,
    /// CREATEROLE.
    pub create_role: bool,
    /// BYPASSRLS.
    pub bypass_rls: bool,
    /// `-1`: no limit.
    pub connection_limit: i64,
    /// When its password stops working, if ever.
    pub valid_until: Option<String>,
    /// `ALTER ROLE … SET` values, `name=value`.
    pub config: Vec<String>,
}

/// One privilege on one table, as [`Admin::table_grants`] lists it
/// (`information_schema.table_privileges`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantInfo {
    /// Who granted it.
    pub grantor: String,
    /// Who holds it; `PUBLIC` for every role.
    pub grantee: String,
    /// The table or view.
    pub table: String,
    /// `SELECT`, `INSERT`, …
    pub privilege: String,
    /// Held with the grant option.
    pub grantable: bool,
}

impl Role {
    /// Its password, turned into a SCRAM-SHA-256 verifier by the server.
    pub fn password(mut self, password: &str) -> Self {
        self.password = Some(password.to_string());
        self
    }

    /// Make it a superuser.
    pub fn superuser(mut self) -> Self {
        self.superuser = true;
        self
    }
}

/// A role name the role grammar reads: one whitespace-free token, quotes
/// stripped, no escapes.
fn role_name(name: &str) -> Result<&str> {
    if name.is_empty()
        || name
            .chars()
            .any(|c| c.is_whitespace() || c == '"' || c == '\'' || c == '\0')
    {
        return Err(Error::Param(format!(
            "role name {name:?} must not be empty or hold whitespace or quotes"
        )));
    }
    Ok(name)
}

// --------------------------------------------------------------------- calls

impl<'c> Admin<'c> {
    pub(crate) fn new(client: &'c Client) -> Self {
        Admin { client }
    }

    // ------------------------------------------------------------- stores

    /// Adds a key/value store. Returns the server's report, one line per row
    /// (what was added, how it signs, how to place a table on it).
    pub async fn add_store(&self, store: &Store) -> Result<Vec<String>> {
        text_lines(self.client.run(&store.to_sql()?).await?)
    }

    /// Changes a store's settings: `ALTER STORE <name> SET k = v, …`. The
    /// server refuses an address change while tables sit on the store, and
    /// applies credentials at its next start.
    pub async fn alter_store(&self, name: &str, settings: &[(&str, &str)]) -> Result<Vec<String>> {
        let name = bare_word(name, "a store name")?;
        if settings.is_empty() {
            return Err(Error::Param(
                "ALTER STORE needs at least one setting".to_string(),
            ));
        }
        let mut list = Vec::new();
        for (key, value) in settings {
            let key = bare_word(key, "a store setting")?;
            // The SET list is split on every comma and found by its last
            // " SET ", neither quote-aware.
            if value.contains(',') || value.to_ascii_uppercase().contains(" SET ") {
                return Err(Error::Param(format!(
                    "the value of {key} holds a ',' or ' SET ', which ALTER STORE cannot carry"
                )));
            }
            list.push(format!("{key} = {}", option_value(key, value)?));
        }
        text_lines(
            self.client
                .run(&format!(
                    "STORAGE ALTER STORE {name} SET {}",
                    list.join(", ")
                ))
                .await?,
        )
    }

    /// Replaces a store's credentials.
    pub async fn rotate_store_credentials(
        &self,
        name: &str,
        access_key_id: &str,
        secret_access_key: &str,
    ) -> Result<Vec<String>> {
        self.alter_store(
            name,
            &[
                ("ACCESS_KEY_ID", access_key_id),
                ("SECRET_ACCESS_KEY", secret_access_key),
            ],
        )
        .await
    }

    /// Drops a store. Refused while tables sit on it; its objects are not
    /// deleted.
    pub async fn drop_store(&self, name: &str) -> Result<Vec<String>> {
        let name = bare_word(name, "a store name")?;
        text_lines(
            self.client
                .run(&format!("STORAGE DROP STORE {name}"))
                .await?,
        )
    }

    /// Drops a store if there is one (the grammar has no `IF EXISTS`, so this
    /// looks first). Whether one was dropped.
    pub async fn drop_store_if_exists(&self, name: &str) -> Result<bool> {
        if self.store(name).await?.is_none() {
            return Ok(false);
        }
        self.drop_store(name).await?;
        Ok(true)
    }

    /// Every key/value store: `SHOW STORAGE STORES`.
    pub async fn stores(&self) -> Result<Vec<StoreInfo>> {
        let rows = self.client.run("SHOW STORAGE STORES").await?;
        rows.iter().map(|r| StoreInfo::read(&r)).collect()
    }

    /// The store named `name`, if there is one.
    pub async fn store(&self, name: &str) -> Result<Option<StoreInfo>> {
        Ok(self.stores().await?.into_iter().find(|s| s.name == name))
    }

    /// Where a table not yet created will be placed: `STORAGE PLACE TABLE`.
    pub async fn place_table(&self, table: &str, placement: &Placement) -> Result<Vec<String>> {
        let table = bare_word(table, "a table name")?;
        text_lines(
            self.client
                .run(&format!(
                    "STORAGE PLACE TABLE {table} AT {}",
                    placement.spec()?
                ))
                .await?,
        )
    }

    /// Moves a table's rows to another backend: `STORAGE MOVE TABLE`. The
    /// report says which file-backed features the table gains or loses.
    pub async fn move_table(&self, table: &str, placement: &Placement) -> Result<Vec<String>> {
        let table = bare_word(table, "a table name")?;
        text_lines(
            self.client
                .run(&format!(
                    "STORAGE MOVE TABLE {table} TO {}",
                    placement.spec()?
                ))
                .await?,
        )
    }

    /// The directories tables are stored in: `SHOW STORAGE LOCATIONS`.
    pub async fn storage_locations(&self) -> Result<Vec<LocationInfo>> {
        let rows = self.client.run("SHOW STORAGE LOCATIONS").await?;
        rows.iter()
            .map(|r| {
                Ok(LocationInfo {
                    location: col!(r, 0),
                    role: col!(r, 1),
                    weight: col!(r, 2),
                    enabled: col!(r, 3),
                    is_database_directory: col!(r, 4),
                    tables: col!(r, 5),
                    available_bytes: col!(r, 6),
                    total_bytes: col!(r, 7),
                })
            })
            .collect()
    }

    /// Storage figures: `SHOW STORAGE STATS`.
    pub async fn storage_stats(&self) -> Result<Vec<Metric>> {
        self.metrics("SHOW STORAGE STATS").await
    }

    // ------------------------------------------------------------ indexes

    /// Creates an index (a unique one as a `UNIQUE` constraint).
    pub async fn create_index(&self, index: &Index) -> Result<()> {
        self.client.run(&index.to_sql()?).await.map(drop)
    }

    /// Drops an index by name (`IF EXISTS` when `if_exists`).
    pub async fn drop_index(&self, name: &str, if_exists: bool) -> Result<()> {
        let exists = if if_exists { "IF EXISTS " } else { "" };
        self.client
            .run(&format!("DROP INDEX {exists}{}", ident(name)?))
            .await
            .map(drop)
    }

    /// Seals a table's indexes to disk now, so a restart loads them instead
    /// of rebuilding: `SELECT rdb_index_checkpoint('t')`. The server's report
    /// (`"<clean> of <file sets> clean"`, then any that were not).
    pub async fn index_checkpoint(&self, table: &str) -> Result<String> {
        let rows = self
            .client
            .run(&format!(
                "SELECT rdb_index_checkpoint({})",
                quote_text(table)?
            ))
            .await?;
        rows.get(0)
            .ok_or_else(|| Error::Protocol("rdb_index_checkpoint answered no row".to_string()))?
            .get(0)
    }

    // --------------------------------------------------------- partitions

    /// Converts a plain table to hash partitioning on `columns` (one to
    /// three), with `partitions` partitions (the server's default is 64).
    pub async fn partition_by_hash(
        &self,
        table: &str,
        columns: &[&str],
        partitions: Option<u32>,
    ) -> Result<()> {
        if columns.is_empty() || columns.len() > 3 {
            return Err(Error::Param(
                "a hash partition key has one to three columns".to_string(),
            ));
        }
        let key = columns
            .iter()
            .map(|c| ident(c))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let mut sql = format!("ALTER TABLE {} PARTITION BY HASH ({key})", ident(table)?);
        if let Some(n) = partitions {
            sql.push_str(&format!(" PARTITIONS {n}"));
        }
        self.client.run(&sql).await.map(drop)
    }

    /// A partitioned table's partitions: `SHOW PARTITIONS`.
    pub async fn partitions(&self, table: &str) -> Result<Vec<PartitionInfo>> {
        let rows = self
            .client
            .run(&format!("SHOW PARTITIONS {}", ident(table)?))
            .await?;
        rows.iter()
            .map(|r| {
                Ok(PartitionInfo {
                    pid: col!(r, 0),
                    lo: col!(r, 1),
                    hi: col!(r, 2),
                    location: col!(r, 3),
                    state: col!(r, 4),
                    row_slots: col!(r, 5),
                    total_bytes: col!(r, 6),
                })
            })
            .collect()
    }

    // -------------------------------------------------------- maintenance

    /// Vacuums one table, or every table. `full` rewrites to give space back
    /// to the disk. The bytes reclaimed.
    pub async fn vacuum(&self, table: Option<&str>, full: bool) -> Result<u64> {
        let mut sql = String::from("VACUUM");
        if full {
            sql.push_str(" FULL");
        }
        if let Some(table) = table {
            sql.push(' ');
            sql.push_str(&ident(table)?);
        }
        Ok(ack_count(&self.client.run(&sql).await?))
    }

    /// Every table, with its size and state: `SHOW TABLES`.
    pub async fn tables(&self) -> Result<Vec<TableInfo>> {
        let rows = self.client.run("SHOW TABLES").await?;
        rows.iter()
            .map(|r| {
                Ok(TableInfo {
                    name: col!(r, 0),
                    storage: col!(r, 1),
                    row_slots: col!(r, 2),
                    columns: col!(r, 3),
                    data_bytes: col!(r, 4),
                    pointer_bytes: col!(r, 5),
                    index_bytes: col!(r, 6),
                    total_bytes: col!(r, 7),
                    reclaimable_bytes: col!(r, 8),
                    filters_ready: col!(r, 9),
                    immutable: col!(r, 10),
                    primary_key: r.get::<Option<String>>(11)?.unwrap_or_default(),
                })
            })
            .collect()
    }

    /// A table's columns as the engine describes them, including dropped ones
    /// (see [`ColumnInfo::dropped`]).
    pub async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>> {
        let rows = self
            .client
            .run(&format!("DESCRIBE {}", ident(table)?))
            .await?;
        let blank = |v: Option<String>| v.filter(|s| !s.is_empty());
        rows.iter()
            .map(|r| {
                Ok(ColumnInfo {
                    position: col!(r, 0),
                    name: col!(r, 1),
                    data_type: col!(r, 2),
                    size: col!(r, 3),
                    offset: col!(r, 4),
                    nullable: col!(r, 5),
                    unique: col!(r, 6),
                    primary_key: col!(r, 7),
                    default: blank(col!(r, 8)),
                    indexed: col!(r, 9),
                    zone_bounds: col!(r, 10),
                    json_table: blank(col!(r, 11)),
                    dropped: col!(r, 12),
                })
            })
            .collect()
    }

    /// Every setting: `SHOW CONFIG`.
    pub async fn config(&self) -> Result<Vec<ConfigEntry>> {
        let rows = self.client.run("SHOW CONFIG").await?;
        let blank = |v: Option<String>| v.filter(|s| !s.is_empty());
        rows.iter()
            .map(|r| {
                Ok(ConfigEntry {
                    section: col!(r, 0),
                    key: col!(r, 1),
                    value: blank(col!(r, 2)),
                    hot_reload: col!(r, 3),
                    set_with: r.get::<Option<String>>(4)?.unwrap_or_default(),
                    help: r.get::<Option<String>>(5)?.unwrap_or_default(),
                    pending: blank(col!(r, 6)),
                    options: blank(col!(r, 7)),
                    source: blank(col!(r, 8)),
                })
            })
            .collect()
    }

    /// `SET CONFIG section.key = value`. A setting that is not hot-reloadable
    /// is saved for the next start. The server's answer.
    pub async fn set_config(&self, key: &str, value: &str) -> Result<String> {
        let (section, name) = key
            .split_once('.')
            .ok_or_else(|| Error::Param(format!("{key:?} is not section.key")))?;
        bare_word(section, "a config section")?;
        bare_word(name, "a config key")?;
        // The value is read unquoted, to the end of the statement.
        if value.is_empty()
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-+/".contains(&b))
        {
            return Err(Error::Param(format!(
                "config value {value:?} must be letters, digits and . _ : - + /"
            )));
        }
        let rows = self
            .client
            .run(&format!("SET CONFIG {key} = {value}"))
            .await?;
        Ok(text_lines(rows)?.join("\n"))
    }

    /// Database-wide figures: `SHOW STATS`.
    pub async fn database_stats(&self) -> Result<Vec<Metric>> {
        self.metrics("SHOW STATS").await
    }

    /// One table's figures: `SHOW TABLE STATS`.
    pub async fn table_stats(&self, table: &str) -> Result<Vec<Metric>> {
        self.metrics(&format!("SHOW TABLE STATS {}", ident(table)?))
            .await
    }

    async fn metrics(&self, sql: &str) -> Result<Vec<Metric>> {
        let rows = self.client.run(sql).await?;
        rows.iter()
            .map(|r| {
                Ok(Metric {
                    metric: col!(r, 0),
                    value: r.get::<Option<Value>>(1)?.map(|v| v.to_string()),
                    detail: col!(r, 2),
                })
            })
            .collect()
    }

    // -------------------------------------------------------------- roles

    /// `CREATE ROLE`. The password is turned into a SCRAM verifier by the
    /// server and never stored as written.
    pub async fn create_role(&self, role: &Role) -> Result<()> {
        let sql = format!("CREATE ROLE {}{}", role_name(&role.name)?, role.options()?);
        self.client.run(&sql).await.map(drop)
    }

    /// `ALTER ROLE` to every attribute `role` describes (its name picks
    /// the role).
    pub async fn alter_role(&self, role: &Role) -> Result<()> {
        let sql = format!("ALTER ROLE {}{}", role_name(&role.name)?, role.options()?);
        self.client.run(&sql).await.map(drop)
    }

    /// `ALTER ROLE from RENAME TO to`. An md5 password is cleared by it, as
    /// in PostgreSQL; a SCRAM one is kept.
    pub async fn rename_role(&self, from: &str, to: &str) -> Result<()> {
        let sql = format!("ALTER ROLE {} RENAME TO {}", role_name(from)?, role_name(to)?);
        self.client.run(&sql).await.map(drop)
    }

    /// `ALTER ROLE name SET setting = value`, or `RESET setting` for
    /// `None`: a value a session of the role starts with (statement_timeout,
    /// lock_timeout, rdb.shape_change).
    pub async fn set_role_setting(&self, name: &str, setting: &str, value: Option<&str>) -> Result<()> {
        let setting = bare_word(setting.trim_start_matches("rdb.").trim(), "setting")
            .map(|_| setting)?;
        let mut sql = format!("ALTER ROLE {} ", role_name(name)?);
        match value {
            Some(v) => {
                sql.push_str(&format!("SET {setting} = "));
                push_text(&mut sql, v)?;
            }
            None => sql.push_str(&format!("RESET {setting}")),
        }
        self.client.run(&sql).await.map(drop)
    }

    /// `GRANT role TO member` (`WITH ADMIN OPTION` when `admin`).
    pub async fn grant_role(&self, role: &str, member: &str, admin: bool) -> Result<()> {
        let sql = format!(
            "GRANT {} TO {}{}",
            role_name(role)?,
            role_name(member)?,
            if admin { " WITH ADMIN OPTION" } else { "" }
        );
        self.client.run(&sql).await.map(drop)
    }

    /// `REVOKE role FROM member`.
    pub async fn revoke_role(&self, role: &str, member: &str) -> Result<()> {
        let sql = format!("REVOKE {} FROM {}", role_name(role)?, role_name(member)?);
        self.client.run(&sql).await.map(drop)
    }

    /// Runs `grant` as a `GRANT`.
    pub async fn grant(&self, grant: &Grant) -> Result<()> {
        self.client.run(&grant.to_sql(true)?).await.map(drop)
    }

    /// Runs `grant` as a `REVOKE`.
    pub async fn revoke(&self, grant: &Grant) -> Result<()> {
        self.client.run(&grant.to_sql(false)?).await.map(drop)
    }

    /// `REASSIGN OWNED BY from TO to`: what `from` owns becomes `to`'s.
    pub async fn reassign_owned(&self, from: &str, to: &str) -> Result<()> {
        let sql = format!("REASSIGN OWNED BY {} TO {}", role_name(from)?, role_name(to)?);
        self.client.run(&sql).await.map(drop)
    }

    /// The roles of the database (`pg_roles`).
    pub async fn roles(&self) -> Result<Vec<RoleInfo>> {
        let rows = self
            .client
            .run(
                "SELECT rolname, rolsuper, rolcanlogin, rolcreatedb, rolcreaterole, rolbypassrls, rolconnlimit, \
                 rolvaliduntil::text, array_to_string(rolconfig, ',') FROM pg_catalog.pg_roles ORDER BY rolname",
            )
            .await?;
        rows.iter()
            .map(|r| {
                let config: Option<String> = col!(r, 8);
                Ok(RoleInfo {
                    name: col!(r, 0),
                    superuser: col!(r, 1),
                    login: col!(r, 2),
                    create_db: col!(r, 3),
                    create_role: col!(r, 4),
                    bypass_rls: col!(r, 5),
                    connection_limit: r.get_i64(6)?,
                    valid_until: col!(r, 7),
                    config: config.map(|c| c.split(',').filter(|s| !s.is_empty()).map(str::to_string).collect()).unwrap_or_default(),
                })
            })
            .collect()
    }

    /// Every privilege held on `table`, its owner's included
    /// (`information_schema.table_privileges`).
    pub async fn table_grants(&self, table: &str) -> Result<Vec<GrantInfo>> {
        let mut sql = String::from(
            "SELECT grantor, grantee, table_name, privilege_type, is_grantable FROM information_schema.table_privileges \
             WHERE table_name = ",
        );
        push_text(&mut sql, table)?;
        sql.push_str(" ORDER BY grantee, privilege_type");
        let rows = self.client.run(&sql).await?;
        rows.iter()
            .map(|r| {
                let grantable: String = col!(r, 4);
                Ok(GrantInfo {
                    grantor: col!(r, 0),
                    grantee: col!(r, 1),
                    table: col!(r, 2),
                    privilege: col!(r, 3),
                    grantable: grantable == "YES",
                })
            })
            .collect()
    }

    /// Sets a role's password, or removes it (`None`).
    pub async fn set_role_password(&self, name: &str, password: Option<&str>) -> Result<()> {
        let mut sql = format!("ALTER ROLE {} PASSWORD ", role_name(name)?);
        match password {
            Some(p) => push_text(&mut sql, p)?,
            None => sql.push_str("NULL"),
        }
        self.client.run(&sql).await.map(drop)
    }

    /// Drops a role (`IF EXISTS` when `if_exists`).
    pub async fn drop_role(&self, name: &str, if_exists: bool) -> Result<()> {
        let exists = if if_exists { "IF EXISTS " } else { "" };
        self.client
            .run(&format!("DROP ROLE {exists}{}", role_name(name)?))
            .await
            .map(drop)
    }

    // ------------------------------------------------------------ backups

    /// Takes a snapshot to the configured backup destination. The compressed
    /// bytes written.
    pub async fn backup_database(&self) -> Result<u64> {
        Ok(ack_count(&self.client.run("BACKUP DATABASE").await?))
    }

    /// Ships the write-ahead log written since the last shipment.
    pub async fn backup_wal(&self) -> Result<u64> {
        Ok(ack_count(&self.client.run("BACKUP WAL").await?))
    }

    /// Removes backups past the retention policy. The objects removed.
    pub async fn backup_prune(&self) -> Result<u64> {
        Ok(ack_count(&self.client.run("BACKUP PRUNE").await?))
    }

    /// Every backup at the destination: `SHOW BACKUPS`.
    pub async fn backups(&self) -> Result<Vec<BackupInfo>> {
        let rows = self.client.run("SHOW BACKUPS").await?;
        rows.iter()
            .map(|r| {
                Ok(BackupInfo {
                    kind: col!(r, 0),
                    id: col!(r, 1),
                    created_at: col!(r, 2),
                    start_lsn: col!(r, 3),
                    end_lsn: col!(r, 4),
                    uncompressed_bytes: col!(r, 5),
                    compressed_bytes: col!(r, 6),
                    detail: col!(r, 7),
                })
            })
            .collect()
    }

    /// The backup subsystem's state: `SHOW BACKUP STATUS`.
    pub async fn backup_status(&self) -> Result<Vec<Metric>> {
        self.metrics("SHOW BACKUP STATUS").await
    }

    /// Restores the backups into a new directory, `to_dir`, which a server
    /// can then be started on. The running database is not touched.
    pub async fn restore(&self, target: &RestoreTarget, to_dir: &str) -> Result<RestoreReport> {
        let from = match target {
            RestoreTarget::Latest => "LATEST".to_string(),
            RestoreTarget::Snapshot(id) => format!("FROM SNAPSHOT {}", quote_text(id)?),
            RestoreTarget::Lsn(lsn) => format!("AT LSN {lsn}"),
            RestoreTarget::Time(t) => format!("AT TIME {}", quote_text(t)?),
        };
        let rows = self
            .client
            .run(&format!(
                "RESTORE DATABASE {from} TO {}",
                quote_text(to_dir)?
            ))
            .await?;
        let r = rows
            .get(0)
            .ok_or_else(|| Error::Protocol("RESTORE answered no row".to_string()))?;
        Ok(RestoreReport {
            snapshot_id: col!(r, 0),
            target_dir: col!(r, 1),
            recovered_to_lsn: col!(r, 2),
            files_restored: col!(r, 3),
            bytes_restored: col!(r, 4),
            segments_replayed: col!(r, 5),
            records_applied: col!(r, 6),
            records_discarded: col!(r, 7),
        })
    }

    // -------------------------------------------------------- verification

    /// `SELECT rdb_verify_table('table')` (superuser): every visible row read
    /// back and decoded, every index and the filter checked against the
    /// rows, and each row's CRC where the table keeps them
    /// (`--data-checksums`). A missing index entry is rebuilt in place and
    /// reported. See `docs/mission-critical.md`.
    pub async fn verify_table(&self, table: &str) -> Result<VerifyReport> {
        let mut sql = String::from("SELECT rdb_verify_table(");
        push_text(&mut sql, table)?;
        sql.push(')');
        let mut reports = self.verify_reports(&sql, false).await?;
        reports
            .pop()
            .ok_or_else(|| Error::Protocol("rdb_verify_table answered no row".to_string()))
    }

    /// `SELECT rdb_verify_database()` (superuser): [`Admin::verify_table`]
    /// over every table, a report each. Check [`VerifyReport::is_ok`] on
    /// every one: the call succeeds when a table fails.
    pub async fn verify_database(&self) -> Result<Vec<VerifyReport>> {
        self.verify_reports("SELECT rdb_verify_database()", false).await
    }

    /// `VERIFY BACKUP` (superuser, backups configured): restores `target`
    /// into a scratch directory (`scratch_dir`, or one beside the data
    /// directory), verifies every table of the copy as
    /// [`Admin::verify_database`] does, and removes it. **Fails** if the
    /// restore or any table did; on success, a report per table, each
    /// carrying the snapshot's id. Downloads a whole snapshot and needs its
    /// size free on disk.
    pub async fn verify_backup(
        &self,
        target: &RestoreTarget,
        scratch_dir: Option<&str>,
    ) -> Result<Vec<VerifyReport>> {
        let mut sql = String::from("VERIFY BACKUP");
        match target {
            RestoreTarget::Latest => {}
            RestoreTarget::Snapshot(id) => sql.push_str(&format!(" FROM SNAPSHOT {}", quote_text(id)?)),
            RestoreTarget::Lsn(lsn) => sql.push_str(&format!(" AT LSN {lsn}")),
            RestoreTarget::Time(t) => sql.push_str(&format!(" AT TIME {}", quote_text(t)?)),
        }
        if let Some(dir) = scratch_dir {
            sql.push_str(&format!(" TO {}", quote_text(dir)?));
        }
        self.verify_reports(&sql, true).await
    }

    async fn verify_reports(&self, sql: &str, snapshot: bool) -> Result<Vec<VerifyReport>> {
        let rows = self.simple_rows(sql).await?;
        rows.into_iter()
            .map(|r| {
                let cell = |i: usize| r.get(i).cloned().flatten();
                Ok(VerifyReport {
                    table: cell(0).unwrap_or_default(),
                    rows_decoded: cell(1).and_then(|v| v.parse().ok()).unwrap_or(0),
                    columns: cell(2).and_then(|v| v.parse().ok()).unwrap_or(0),
                    indexes: cell(3).unwrap_or_default(),
                    checksums: cell(4).unwrap_or_default(),
                    result: cell(5).unwrap_or_default(),
                    snapshot_id: if snapshot { cell(6) } else { None },
                })
            })
            .collect()
    }

    /// The rows of the one result of `sql`, sent as a simple query: as text,
    /// on the PostgreSQL path, which answers the statements this section
    /// sends (the verification functions and the logical slot functions).
    async fn simple_rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let answer = self.client.simple_query(sql).await?;
        Ok(answer
            .results
            .into_iter()
            .find_map(|r| match r {
                crate::simple::SimpleResult::Rows { rows, .. } => Some(rows),
                crate::simple::SimpleResult::Command { .. } => None,
            })
            .unwrap_or_default())
    }

    // --------------------------------------------- logical replication (CDC)

    /// `CREATE PUBLICATION name FOR TABLE …`, or `FOR ALL TABLES` when
    /// `tables` is empty (superuser; feature `logical_replication`). A
    /// publication is stored; it names what a slot's consumer is sent. See
    /// `docs/logical-replication.md`.
    pub async fn create_publication(&self, name: &str, tables: &[&str]) -> Result<()> {
        let mut sql = format!("CREATE PUBLICATION {} ", ident(name)?);
        if tables.is_empty() {
            sql.push_str("FOR ALL TABLES");
        } else {
            sql.push_str("FOR TABLE ");
            let list = tables.iter().map(|t| ident(t)).collect::<Result<Vec<_>>>()?;
            sql.push_str(&list.join(", "));
        }
        self.client.simple_query(&sql).await.map(drop)
    }

    /// `DROP PUBLICATION [IF EXISTS] name`.
    pub async fn drop_publication(&self, name: &str, if_exists: bool) -> Result<()> {
        let sql = format!(
            "DROP PUBLICATION {}{}",
            if if_exists { "IF EXISTS " } else { "" },
            ident(name)?
        );
        self.client.simple_query(&sql).await.map(drop)
    }

    /// The database's publications (`pg_publication`), by name.
    pub async fn publications(&self) -> Result<Vec<String>> {
        let rows = self.simple_rows("SELECT pubname FROM pg_publication ORDER BY pubname").await?;
        Ok(rows.into_iter().filter_map(|r| r.into_iter().next().flatten()).collect())
    }

    /// `pg_create_logical_replication_slot(name, 'test_decoding')`: a slot
    /// that queues every committed change of this database from now on,
    /// for [`Admin::slot_changes`]. The position it starts at.
    ///
    /// The slot is durable (server 1.2.2 and later): it survives a restart
    /// and a crash at its confirmed position, and a consumer that falls more
    /// than `--replication-slot-memory-mb` behind reads from its spool on
    /// disk. On a 1.2.1 server a slot lives in memory: it is gone after a
    /// restart, and one that falls that far behind is invalidated (`55000`).
    /// Updates in place are off in a database that has a slot. Drop a slot
    /// nobody reads.
    pub async fn create_logical_slot(&self, name: &str) -> Result<String> {
        let mut sql = String::from("SELECT * FROM pg_create_logical_replication_slot(");
        push_text(&mut sql, bare_word(name, "slot name")?)?;
        sql.push_str(", 'test_decoding')");
        let rows = self.simple_rows(&sql).await?;
        Ok(rows.into_iter().next().and_then(|r| r.into_iter().nth(1).flatten()).unwrap_or_default())
    }

    /// `pg_drop_replication_slot(name)`.
    pub async fn drop_logical_slot(&self, name: &str) -> Result<()> {
        let mut sql = String::from("SELECT pg_drop_replication_slot(");
        push_text(&mut sql, bare_word(name, "slot name")?)?;
        sql.push(')');
        self.client.simple_query(&sql).await.map(drop)
    }

    /// The changes a slot holds, in commit order, as `test_decoding` text:
    /// `BEGIN n`, then `table public.t: INSERT: id[bigint]:1 …` per row,
    /// then `COMMIT n`. With `consume`, they are taken from the slot
    /// (`pg_logical_slot_get_changes`), otherwise only read
    /// (`pg_logical_slot_peek_changes`). `max_changes` stops after the
    /// transaction that reaches it.
    pub async fn slot_changes(
        &self,
        slot: &str,
        consume: bool,
        max_changes: Option<u64>,
    ) -> Result<Vec<SlotChange>> {
        let function = if consume { "pg_logical_slot_get_changes" } else { "pg_logical_slot_peek_changes" };
        let mut sql = format!("SELECT * FROM {function}(");
        push_text(&mut sql, bare_word(slot, "slot name")?)?;
        match max_changes {
            Some(n) => sql.push_str(&format!(", NULL, {n})")),
            None => sql.push_str(", NULL, NULL)"),
        }
        let rows = self.simple_rows(&sql).await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let mut r = r.into_iter();
                SlotChange {
                    lsn: r.next().flatten().unwrap_or_default(),
                    xid: r.next().flatten().unwrap_or_default(),
                    data: r.next().flatten().unwrap_or_default(),
                }
            })
            .collect())
    }

    // -------------------------------------------------------- replication

    /// Replication figures: `SHOW REPLICATION STATS`.
    pub async fn replication_stats(&self) -> Result<Vec<Metric>> {
        self.metrics("SHOW REPLICATION STATS").await
    }

    /// One record per peer: `peer`, `address`, `remote_node`, `connected`,
    /// `paused`, `acked_seq`, `lag`, `queued`, `records_sent`,
    /// `batches_sent`, `dropped`, `codec`, `last_ratio`, `last_error`,
    /// `state`.
    pub async fn replication_peers(&self) -> Result<Vec<Record>> {
        const COLUMNS: &[&str] = &[
            "peer",
            "address",
            "remote_node",
            "connected",
            "paused",
            "acked_seq",
            "lag",
            "queued",
            "records_sent",
            "batches_sent",
            "dropped",
            "codec",
            "last_ratio",
            "last_error",
            "state",
        ];
        let rows = self.client.run("SHOW REPLICATION PEER STATUS").await?;
        rows.iter()
            .map(|r| {
                Ok(Record {
                    columns: COLUMNS,
                    values: r.values()?,
                })
            })
            .collect()
    }

    /// Any `REPLICATION …` statement, for the verbs not typed here. The
    /// server's report lines.
    pub async fn replication(&self, statement: &str) -> Result<Vec<String>> {
        let sql = format!("REPLICATION {statement}");
        text_lines(self.client.run(&sql).await?)
    }

    // ----------------------------------------------------------------- kv

    /// The key/value cache (`KV …`), binary-safe: the same as
    /// [`Client::kv`].
    pub fn kv(&self) -> crate::kv::Kv<'c> {
        crate::kv::Kv::new(self.client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_s3_store_statement() {
        let store = Store::s3("telemetry", "https://s3.example.com", "bucket")
            .region("eu-central-1")
            .prefix("pop-1/it's")
            .addressing(Addressing::Virtual)
            .credentials("AKIA", "se,cr=et)")
            .if_not_exists();
        assert_eq!(
            store.to_sql().unwrap(),
            "STORAGE ADD STORE IF NOT EXISTS telemetry s3 WITH (ENDPOINT = 'https://s3.example.com', \
             BUCKET = 'bucket', REGION = 'eu-central-1', PREFIX = \"pop-1/it's\", \
             ADDRESSING = 'virtual', ACCESS_KEY_ID = 'AKIA', SECRET_ACCESS_KEY = 'se,cr=et)')"
        );
        assert!(
            !format!("{store:?}").contains("se,cr"),
            "Debug redacts the secret"
        );
    }

    #[test]
    fn store_values_that_cannot_be_written_are_refused_without_echo() {
        let both = Store::s3("s", "e", "b").credentials("k", "a'b\"c");
        let e = both.to_sql().unwrap_err().to_string();
        assert!(!e.contains("a'b"), "{e}");
        assert!(
            Store::s3("s", "e", "b")
                .credentials("k", "x\ny")
                .to_sql()
                .is_err()
        );
        assert!(Store::s3("bad name", "e", "b").to_sql().is_err());
        assert!(Store::s3("s;drop", "e", "b").to_sql().is_err());
        assert!(
            Store::directory("d", "/x")
                .credentials("k", "s")
                .to_sql()
                .is_err()
        );
        assert!(
            Store::s3("s", "e", "b")
                .session_token("t")
                .to_sql()
                .is_err()
        );
        assert_eq!(
            Store::directory("local", "/var/kv")
                .prefix("p")
                .to_sql()
                .unwrap(),
            "STORAGE ADD STORE local dir WITH (PATH = '/var/kv', PREFIX = 'p')"
        );
    }

    #[test]
    fn placements() {
        assert_eq!(Placement::Memory.spec().unwrap(), "'memory:'");
        assert_eq!(Placement::kv("telemetry").spec().unwrap(), "'kv:telemetry'");
        assert_eq!(
            Placement::directory("/data/o'k").spec().unwrap(),
            "'/data/o''k'"
        );
        assert!(Placement::kv("x y").spec().is_err());
        assert!(Placement::directory("kv:x").spec().is_err());
    }

    #[test]
    fn indexes() {
        assert_eq!(
            Index::on("users", &["email"])
                .unique()
                .if_not_exists()
                .to_sql()
                .unwrap(),
            "ALTER TABLE users ADD CONSTRAINT IF NOT EXISTS users_email_key UNIQUE (email)"
        );
        assert_eq!(
            Index::on("users", &["name", "order"])
                .using(IndexMethod::Hash)
                .to_sql()
                .unwrap(),
            "CREATE INDEX users_name_order_idx ON users USING hash (name, \"order\")"
        );
        assert_eq!(
            Index::on("docs", &["body"])
                .name("docs_body")
                .using(IndexMethod::GinPathOps)
                .to_sql()
                .unwrap(),
            "CREATE INDEX docs_body ON docs USING gin (body jsonb_path_ops)"
        );
        assert!(Index::on("t", &[]).to_sql().is_err());
        assert!(
            Index::on("t", &["a"])
                .unique()
                .using(IndexMethod::Hash)
                .to_sql()
                .is_err()
        );
    }

    #[test]
    fn trigram_and_vector_indexes_name_their_operator_class() {
        assert_eq!(
            Index::on("users", &["name"]).search(SearchIndex::Trigram).to_sql().unwrap(),
            "CREATE INDEX users_name_idx ON users USING gin (name gin_trgm_ops)"
        );
        assert_eq!(
            Index::on("items", &["embedding"]).search(SearchIndex::Hnsw(VectorOps::default())).to_sql().unwrap(),
            "CREATE INDEX items_embedding_idx ON items USING hnsw (embedding vector_l2_ops)"
        );
        assert_eq!(
            Index::on("items", &["embedding"])
                .name("by_cosine")
                .search(SearchIndex::Hnsw(VectorOps::Cosine))
                .if_not_exists()
                .to_sql()
                .unwrap(),
            "CREATE INDEX IF NOT EXISTS by_cosine ON items USING hnsw (embedding vector_cosine_ops)"
        );
        assert_eq!(
            Index::on("items", &["e"]).search(SearchIndex::IvfFlat(VectorOps::InnerProduct)).to_sql().unwrap(),
            "CREATE INDEX items_e_idx ON items USING ivfflat (e vector_ip_ops)"
        );
        assert_eq!(VectorOps::L1.opclass(), "vector_l1_ops");
        assert_eq!(VectorOps::L1.operator(), "<+>");
        assert!(Index::on("items", &["e"]).unique().search(SearchIndex::Hnsw(VectorOps::L2)).to_sql().is_err());
    }

    #[test]
    fn role_names_are_one_token() {
        assert!(role_name("app").is_ok());
        assert!(role_name("a b").is_err());
        assert!(role_name("a\"b").is_err());
        assert!(role_name("").is_err());
        assert!(!format!("{:?}", Role::user("u").password("hunter2")).contains("hunter2"));
    }
}

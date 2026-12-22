//! What the console holds about a server, independent of which server it is.
//!
//! Every screen renders one of these. The dialect layer's whole job is to fill
//! them in from either `SHOW …` (RasterizedDB) or `pg_catalog` (PostgreSQL), so
//! nothing below this line has to know which it is talking to.

use std::collections::{BTreeMap, VecDeque};

/// Which SQL a connection is served.
///
/// Not a guess: both speak the PostgreSQL wire protocol, so the transport
/// cannot tell them apart, and a RasterizedDB server answers a `pg_catalog`
/// query with "relation does not exist" rather than with something wrong. The
/// user names it when they save the connection, and [`Flavor::detect`] offers a
/// default by asking the server one question.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Flavor {
    Rasterized,
    Postgres,
}

impl Flavor {
    pub const ALL: [Flavor; 2] = [Flavor::Rasterized, Flavor::Postgres];

    pub fn label(&self) -> &'static str {
        match self {
            Flavor::Rasterized => "RasterizedDB",
            Flavor::Postgres => "PostgreSQL",
        }
    }
}

impl std::fmt::Display for Flavor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// How to reach a server, as saved on disk.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Connection {
    pub name: String,
    pub flavor: Flavor,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    /// Kept only when the user asks for it, and then where
    /// [`Connection::password_store`] says. A console that silently persists
    /// passwords is a credential store nobody audited.
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub save_password: bool,
    /// Where a saved password goes. `None` is a profile saved before there
    /// was a choice; see [`Connection::password_store`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_store: Option<PasswordStore>,
    pub tls: TlsMode,
    /// Which protocol carries the statements. A profile saved before there
    /// was a choice has none written, and was the PostgreSQL wire protocol on
    /// a pgwire port, so that is what it reads as.
    #[serde(default = "Transport::saved_before_the_choice")]
    pub transport: Transport,
    /// How a native connection logs in. The wire protocol asks the server and
    /// answers with the password, so it needs no choice.
    #[serde(default)]
    pub login: NativeLogin,
    /// Whether the server's certificate must be signed by `ca_file` (or, with
    /// none, by a public authority), and name the host. Off by default: a
    /// server makes itself a self-signed certificate, which nothing verifies.
    #[serde(default)]
    pub verify_server: bool,
    /// A PEM file of the certificate authority that signed the server's
    /// certificate; empty for the public roots.
    #[serde(default)]
    pub ca_file: String,
}

impl Default for Connection {
    fn default() -> Self {
        Self {
            name: "local".to_string(),
            flavor: Flavor::Rasterized,
            host: "127.0.0.1".to_string(),
            port: NATIVE_PORT,
            database: "postgres".to_string(),
            user: "rasterized".to_string(),
            password: String::new(),
            save_password: false,
            password_store: Some(PasswordStore::Keyring),
            tls: TlsMode::Prefer,
            transport: Transport::Native,
            login: NativeLogin::Password,
            verify_server: false,
            ca_file: String::new(),
        }
    }
}

impl Connection {
    /// Where this profile's saved password is kept. A profile saved before
    /// there was a choice kept it in the file, and keeps doing so until the
    /// user moves it: reading it from the keyring instead would find nothing
    /// and connect without it. One with no password in the file has nothing
    /// to lose and takes the keyring.
    pub fn password_store(&self) -> PasswordStore {
        match self.password_store {
            Some(store) => store,
            None if !self.password.is_empty() => PasswordStore::File,
            None => PasswordStore::Keyring,
        }
    }

    /// Whether this profile's password is kept in the OS keyring.
    pub fn password_in_keyring(&self) -> bool {
        self.save_password && self.password_store() == PasswordStore::Keyring
    }

    /// The transport this profile actually uses: the native protocol is
    /// RasterizedDB's own, so a PostgreSQL profile always speaks the wire
    /// protocol whatever was picked.
    pub fn effective_transport(&self) -> Transport {
        match self.flavor {
            Flavor::Postgres => Transport::Wire,
            Flavor::Rasterized => self.transport,
        }
    }
}

/// Where a saved password is kept.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize,
)]
pub enum PasswordStore {
    /// The operating system's credential store: Keychain on macOS, Credential
    /// Manager on Windows, the Secret Service (GNOME Keyring, KWallet)
    /// elsewhere. The profile file holds no password.
    #[default]
    Keyring,
    /// The profile file itself, readable by its owner only: for a machine
    /// with no credential store, such as a desktop without a Secret Service.
    File,
}

impl PasswordStore {
    pub const ALL: [PasswordStore; 2] = [PasswordStore::Keyring, PasswordStore::File];

    pub fn label(&self) -> &'static str {
        match self {
            PasswordStore::Keyring => "OS keyring",
            PasswordStore::File => "profile file (plain text)",
        }
    }
}

impl std::fmt::Display for PasswordStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// The server's native-protocol port (`--rdb-port`'s default).
pub const NATIVE_PORT: u16 = 61170;
/// The PostgreSQL wire protocol's port (`--pg-port`'s default).
pub const WIRE_PORT: u16 = 5432;

/// Which protocol a connection speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Transport {
    /// RasterizedDB's own protocol (rastcp), through `rasterizeddb_client`:
    /// TLS over TCP, or a unix socket file (`--rdb-socket`). Each connection
    /// opens the profile's database; switching database reconnects.
    Native,
    /// The PostgreSQL wire protocol, through `tokio-postgres`: what
    /// PostgreSQL itself, and RasterizedDB's pgwire listener, speak.
    Wire,
}

impl Transport {
    pub const ALL: [Transport; 2] = [Transport::Native, Transport::Wire];

    fn saved_before_the_choice() -> Self {
        Transport::Wire
    }

    pub fn label(&self) -> &'static str {
        match self {
            Transport::Native => "native",
            Transport::Wire => "PostgreSQL wire",
        }
    }

    /// The port a server listens on for this protocol by default.
    pub fn default_port(&self) -> u16 {
        match self {
            Transport::Native => NATIVE_PORT,
            Transport::Wire => WIRE_PORT,
        }
    }
}

impl std::fmt::Display for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// How a native connection authenticates. Explicit rather than inferred from
/// whether a password was typed: a password login to a server that asks for
/// none is refused (the server never proves it holds the password's
/// verifier), and a trust login to one that does ask connects and then fails
/// its first statement, so neither guess fails in an obvious place.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize,
)]
pub enum NativeLogin {
    /// SCRAM-SHA-256 with the user and password.
    #[default]
    Password,
    /// The operating-system user, on a unix socket under `--rdb-socket-auth peer`.
    Peer,
    /// No exchange, for a listener under `trust`.
    Trust,
}

impl NativeLogin {
    pub const ALL: [NativeLogin; 3] =
        [NativeLogin::Password, NativeLogin::Peer, NativeLogin::Trust];

    pub fn label(&self) -> &'static str {
        match self {
            NativeLogin::Password => "password",
            NativeLogin::Peer => "peer",
            NativeLogin::Trust => "trust",
        }
    }
}

impl std::fmt::Display for NativeLogin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// What to do about transport encryption.
///
/// `Prefer` is the default rather than `Require` because RasterizedDB generates
/// a self-signed certificate when none is configured, and `Require` with
/// verification would refuse the server the user just started. See
/// [`crate::conn`] for what verification actually happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TlsMode {
    Disable,
    Prefer,
    Require,
}

impl TlsMode {
    pub const ALL: [TlsMode; 3] = [TlsMode::Disable, TlsMode::Prefer, TlsMode::Require];

    pub fn label(&self) -> &'static str {
        match self {
            TlsMode::Disable => "disable",
            TlsMode::Prefer => "prefer",
            TlsMode::Require => "require",
        }
    }
}

impl std::fmt::Display for TlsMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// A result set, exactly as the wire delivered it.
///
/// Values are `Option<String>` because every column arrives as text over the
/// simple query protocol and `None` is a genuine SQL `NULL` — which a console
/// must not render as an empty string, since a `TEXT` column can hold one.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Grid {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    /// What the server tagged the statement with, e.g. `SELECT 12`.
    pub tag: String,
    /// How many rows the statement returned, when that is more than `rows`
    /// holds: the editor's row limit kept only the first ones.
    pub total: Option<u64>,
}

impl Grid {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.eq_ignore_ascii_case(name))
    }

    pub fn value(&self, row: usize, column: &str) -> Option<&str> {
        let index = self.column_index(column)?;
        self.rows.get(row)?.get(index)?.as_deref()
    }

    pub fn number(&self, row: usize, column: &str) -> Option<u64> {
        self.value(row, column)?.trim().parse().ok()
    }

    /// A column of milliseconds, or `None` when the server left it blank.
    ///
    /// Separate from [`Grid::number`] rather than folded into it: a duration
    /// that read as an integer would round every sub-millisecond statement to
    /// zero, and most statements are sub-millisecond.
    pub fn real(&self, row: usize, column: &str) -> Option<f64> {
        self.value(row, column)?.trim().parse().ok()
    }

    pub fn flag(&self, row: usize, column: &str) -> Option<bool> {
        Some(matches!(
            self.value(row, column)?.trim(),
            "t" | "true" | "TRUE" | "on" | "1" | "yes"
        ))
    }
}

/// One `(metric, value, detail)` line of a stats result.
#[derive(Debug, Clone, PartialEq)]
pub struct Stat {
    pub metric: String,
    pub value: String,
    pub detail: String,
}

/// A table, as the sidebar and the table list show it.
#[derive(Debug, Clone, PartialEq)]
pub struct TableInfo {
    pub name: String,
    /// What is holding the table, in the server's own vocabulary — `file`,
    /// `memory`, `s3`, `mirrored`, `kv-directory`, `kv-memory` from
    /// RasterizedDB, and `file` / `file-unlogged` / `temporary` from
    /// PostgreSQL. Empty from a server too old to say.
    pub storage: String,
    pub row_slots: u64,
    pub columns: u64,
    pub data_bytes: u64,
    pub index_bytes: u64,
    pub total_bytes: u64,
    pub reclaimable_bytes: u64,
    pub primary_key: String,
    pub immutable: bool,
    /// Whether the engine's own index has caught up. Always true against
    /// PostgreSQL, which has no equivalent state to be behind in.
    pub indexed: bool,
}

impl TableInfo {
    pub fn durable(&self) -> bool {
        storage_is_durable(&self.storage)
    }
}

/// Whether a table's contents outlive the process serving them.
///
/// Strict on purpose. PostgreSQL's `UNLOGGED` and temporary tables are files on
/// a disk, and both are *emptied* after a crash — so for the question this
/// answers, "would this table still be here", they belong with the in-memory
/// backends and not with the durable ones.
///
/// Anything unrecognised counts as durable, including the empty string a server
/// too old to have the column returns. The alternative would mark every table
/// on such a server as ephemeral, which is a warning about nothing — and this
/// is used to colour a badge, where a false alarm costs more than a missing one.
pub fn storage_is_durable(kind: &str) -> bool {
    !matches!(kind, "memory" | "kv-memory" | "temporary" | "file-unlogged")
}

/// A role the server knows: who can log in, who can do everything, what
/// else it may do, and the roles it is a member of.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoleInfo {
    pub name: String,
    pub can_login: bool,
    pub superuser: bool,
    pub create_db: bool,
    pub create_role: bool,
    pub bypass_rls: bool,
    /// `-1`: no limit.
    pub conn_limit: i64,
    pub valid_until: Option<String>,
    pub member_of: Vec<String>,
}

/// What each role may reach beyond its attributes, for the ROLES tab:
/// table grants, default privileges and row-level security policies.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoleAccess {
    /// Grants on tables (vaults and ledger tables among them), one entry per
    /// (grantee, table). An owner's implicit privileges are in `owned`.
    pub grants: Vec<TableGrant>,
    /// `(owner, table)`: the tables each role owns.
    pub owned: Vec<(String, String)>,
    pub defaults: Vec<DefaultPrivilege>,
    pub policies: Vec<PolicyInfo>,
    /// Tables with row-level security enabled.
    pub rls_tables: Vec<String>,
    /// Which parts the server answered: a server without policies still
    /// shows its grants.
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableGrant {
    pub grantee: String,
    pub table: String,
    pub privileges: Vec<String>,
    /// The privileges held WITH GRANT OPTION.
    pub grantable: Vec<String>,
}

/// One `ALTER DEFAULT PRIVILEGES` entry: what `grantee` gets on objects of
/// `kind` that `owner` creates from now on.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DefaultPrivilege {
    pub owner: String,
    /// `TABLES`, `SEQUENCES`, `FUNCTIONS`, `TYPES` or `SCHEMAS`.
    pub kind: String,
    pub grantee: String,
    pub privileges: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PolicyInfo {
    pub name: String,
    pub table: String,
    /// `ALL`, `SELECT`, `INSERT`, `UPDATE` or `DELETE`.
    pub command: String,
    pub permissive: bool,
    /// The roles it applies to; `public` for every role.
    pub roles: Vec<String>,
    pub using: String,
    pub check: String,
}

/// A column of a table.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnInfo {
    pub position: u64,
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub unique: bool,
    pub primary_key: bool,
    pub default: String,
    pub indexed: bool,
    /// The shadow table a JSON column's documents live in. Empty for everything
    /// else, and only ever set by RasterizedDB.
    pub json_table: String,
}

impl ColumnInfo {
    /// Whether values of this column are right-aligned and monospaced in the
    /// grid, which is what makes a column of figures comparable down the page.
    pub fn is_numeric(&self) -> bool {
        let t = self.data_type.to_ascii_uppercase();
        [
            "INT", "SERIAL", "NUMERIC", "DECIMAL", "REAL", "DOUBLE", "FLOAT", "MONEY",
        ]
        .iter()
        .any(|k| t.contains(k))
    }
}

/// The column the data browser orders and addresses rows by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowKey {
    pub column: String,
    pub source: KeySource,
}

/// Why a column was chosen as the row key.
///
/// The distinction is not pedantry. A declared primary key is the table saying
/// "this identifies a row". A `UNIQUE NOT NULL` column *also* identifies a row —
/// the constraint is enforced, so an `UPDATE` matching on it touches at most one
/// — but the table never said it was the key, so the console says which it
/// found rather than claiming the table has a primary key it does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySource {
    PrimaryKey,
    /// A `UNIQUE NOT NULL` column. Addresses exactly one row, which is all the
    /// browser needs — and it is what makes tables created before the engine
    /// recorded primary keys editable at all.
    UniqueColumn,
}

impl RowKey {
    /// Picks the key for a table, from what the server said about it.
    ///
    /// Three sources in order of authority: the table's declared primary key,
    /// a column flagged as the primary key, then any `UNIQUE NOT NULL` column.
    /// A composite key is deliberately not used — the browser addresses rows
    /// with one predicate, and half of a two-column key identifies a set.
    ///
    /// A column's `primary_key` / `unique` flag says it is *in* such a key,
    /// not that it is one: PostgreSQL's catalogue flags every member of a
    /// composite key. So a flag is trusted only when it is the only one of
    /// its kind, or when `indexes` holds a unique index over that column alone.
    /// Before this, `PRIMARY KEY (order_id, line_no)` addressed rows by
    /// `order_id`, and editing one line updated every line of the order.
    pub fn choose(declared: &str, columns: &[ColumnInfo], indexes: &[IndexInfo]) -> Option<RowKey> {
        let declared = declared.trim();
        let composite_declared = declared.contains(',');
        if !declared.is_empty() && !composite_declared {
            return Some(RowKey {
                column: declared.to_string(),
                source: KeySource::PrimaryKey,
            });
        }

        let alone_in_index = |name: &str| {
            indexes.iter().any(|index| {
                // A partial index is unique only over the rows it covers.
                index.unique && !index.definition.to_ascii_uppercase().contains(" WHERE ") && {
                    let parts: Vec<&str> = index.columns.split(',').collect();
                    parts.len() == 1
                        && parts[0].trim().trim_matches('"').eq_ignore_ascii_case(name)
                }
            })
        };

        let primaries: Vec<&ColumnInfo> = columns.iter().filter(|c| c.primary_key).collect();
        if !composite_declared && primaries.len() == 1 {
            return Some(RowKey {
                column: primaries[0].name.clone(),
                source: KeySource::PrimaryKey,
            });
        }

        // A nullable unique column is not a key: SQL lets it hold any number of
        // NULLs, so `WHERE c IS NULL` can match many rows. A composite unique
        // key flags two or more columns, so a lone flag is one column's own;
        // otherwise an index over that column alone has to say so.
        let uniques: Vec<&ColumnInfo> = columns.iter().filter(|c| c.unique).collect();
        uniques
            .iter()
            .copied()
            .filter(|c| !c.nullable)
            .find(|c| uniques.len() == 1 || alone_in_index(&c.name))
            .map(|column| RowKey {
                column: column.name.clone(),
                source: KeySource::UniqueColumn,
            })
    }

    /// How the browser describes what it is addressing rows by.
    pub fn describe(&self) -> String {
        match self.source {
            KeySource::PrimaryKey => format!("ordered and addressed by {} (primary key)", self.column),
            KeySource::UniqueColumn => format!(
                "ordered and addressed by {} — a UNIQUE NOT NULL column, since this table \
                 declares no primary key",
                self.column
            ),
        }
    }
}

/// One index of a table, as the table pane lists it.
///
/// Read from the `CREATE INDEX` statement each server prints for it, which is
/// the one description both engines give in the same shape — see
/// [`crate::dialect::parse_index_def`].
#[derive(Debug, Clone, PartialEq)]
pub struct IndexInfo {
    pub name: String,
    /// `btree`, `hash`, `gin`, … — the server's word, lower-cased.
    pub method: String,
    /// What is inside the index's parentheses, as written: column names, or an
    /// expression such as `((doc->>'status'))`.
    pub columns: String,
    pub unique: bool,
    /// What owns the index, which decides how — and whether — it can go.
    pub owner: IndexOwner,
    /// The whole statement the server printed, for the cases the fields above
    /// flatten: a `WHERE`, an `INCLUDE`, an operator class.
    pub definition: String,
}

impl IndexInfo {
    /// The kind of index, in the words the dialog offers them by.
    ///
    /// A B-tree over `->>` is a *path* index: it is how a document field is
    /// indexed, and listing it as a B-tree over an expression hides the one
    /// fact anyone reading the list wants.
    pub fn kind(&self) -> &str {
        if self.columns.contains("->>") {
            "path"
        } else if self.columns.trim_start().starts_with('(') {
            "expression"
        } else {
            &self.method
        }
    }
}

/// Who an index belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOwner {
    /// Declared with `CREATE INDEX`; `DROP INDEX` removes it.
    Declared,
    /// Brought by a `UNIQUE` constraint, and removed with it.
    Unique,
    /// The primary key's, removed with `ALTER TABLE … DROP CONSTRAINT`.
    Primary,
}

/// One partition of a hash-partitioned table, from `SHOW PARTITIONS`.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionInfo {
    pub pid: u64,
    /// The `[lo, hi)` slice of the 64-bit hash space, in the hex the server
    /// writes. Text because `hi` of the last partition is 2^64, which no
    /// integer column holds.
    pub lo: String,
    pub hi: String,
    pub location: String,
    /// `unmaterialized` until a row first lands in it; then it has files.
    pub state: String,
    pub row_slots: u64,
    pub total_bytes: u64,
}

impl PartitionInfo {
    /// The share of the hash space this partition covers, as a fraction.
    ///
    /// Equal by construction at `CREATE` time, and the column that will show
    /// it once partitions can be split; `None` when the bounds do not parse.
    pub fn share(&self) -> Option<f64> {
        let parse = |s: &str| u128::from_str_radix(s.trim().trim_start_matches("0x"), 16).ok();
        let (lo, hi) = (parse(&self.lo)?, parse(&self.hi)?);
        (hi > lo).then(|| (hi - lo) as f64 / (1u128 << 64) as f64)
    }

    pub fn materialized(&self) -> bool {
        self.state != "unmaterialized"
    }
}

/// One edge of the schema map.
#[derive(Debug, Clone, PartialEq)]
pub struct Relationship {
    /// `fk` for a declared foreign key, `json` for a column mapped onto a
    /// shadow table.
    pub kind: String,
    pub from_table: String,
    pub from_column: String,
    pub to_table: String,
    pub to_column: String,
    pub constraint: String,
    pub on_delete: String,
    /// `DEFERRABLE` or `DEFERRABLE INITIALLY DEFERRED` for a foreign key
    /// checked at COMMIT; empty for one checked at once, and from a server
    /// that does not say.
    pub deferral: String,
}

/// One row of `SHOW DECLARED PARTITIONS` (RasterizedDB): a `PARTITION BY
/// RANGE | LIST` parent (`partition` empty) or one of its partitions.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct DeclaredPartition {
    pub parent: String,
    pub partition: String,
    /// `range` or `list`.
    pub strategy: String,
    /// The key columns, `y, m`.
    pub key_columns: String,
    /// `FOR VALUES …` or `DEFAULT`, as written; empty on a parent's row.
    pub bound: String,
}

/// The schema, as a graph to draw.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SchemaGraph {
    pub tables: Vec<TableNode>,
    pub edges: Vec<Relationship>,
}

/// A table on the schema canvas, with the position the layout gave it.
#[derive(Debug, Clone, PartialEq)]
pub struct TableNode {
    pub name: String,
    pub columns: Vec<ColumnInfo>,
    pub rows: u64,
    /// Canvas coordinates. Mutable: the user drags these.
    pub x: f32,
    pub y: f32,
}

impl TableNode {
    /// Height the node draws at, which the layout needs before anything is
    /// drawn so that two nodes do not overlap.
    pub fn height(&self) -> f32 {
        Self::HEADER + self.visible_columns() as f32 * Self::ROW + 6.0
    }

    pub const WIDTH: f32 = 208.0;
    pub const HEADER: f32 = 26.0;
    pub const ROW: f32 = 16.0;
    /// A wide table would draw a column list taller than the canvas, so it is
    /// truncated with a count of what was left out.
    pub const MAX_COLUMNS: usize = 14;

    pub fn visible_columns(&self) -> usize {
        self.columns.len().min(Self::MAX_COLUMNS) + usize::from(self.columns.len() > Self::MAX_COLUMNS)
    }
}

/// One runtime knob, as the configuration screen shows it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConfigEntry {
    pub section: String,
    pub key: String,
    pub value: String,
    /// Whether a running server can change it.
    pub hot: bool,
    /// Whether a change to a setting that is *not* hot can be saved for the
    /// next start. PostgreSQL can for every `postmaster` setting, through
    /// `ALTER SYSTEM`; RasterizedDB can from the build whose `SHOW CONFIG`
    /// reports `pending`. Without it the screen shows the flag to restart
    /// with instead of an edit that would be refused.
    pub restart_settable: bool,
    pub set_with: String,
    pub help: String,
    /// The values it takes, `|`-separated, `:N` marking a number — see
    /// [`ConfigEntry::choices`]. Empty for a free number or text.
    pub options: String,
    /// The value saved for the next start, when there is one. PostgreSQL does
    /// not say what it is, only that there is one: see `pending_restart`.
    pub pending: String,
    /// A change is saved and waits for a restart.
    pub pending_restart: bool,
    /// Where the running value came from, in the server's words: `default`,
    /// `command line`, `saved`; PostgreSQL's `configuration file` and the rest.
    pub source: String,
}

impl ConfigEntry {
    pub fn qualified(&self) -> String {
        format!("{}.{}", self.section, self.key)
    }

    /// Whether the screen offers an edit at all.
    pub fn editable(&self) -> bool {
        self.built() && (self.hot || self.restart_settable)
    }

    /// `js.enabled` reads `not built` where the server was built without it,
    /// and takes neither of the values it lists.
    pub fn built(&self) -> bool {
        self.value.trim() != "not built"
    }

    /// What the screen calls it. PostgreSQL's sections are headings, not part
    /// of the name `SET` takes.
    pub fn shown_name(&self, flavor: Flavor) -> String {
        match flavor {
            Flavor::Rasterized => self.qualified(),
            Flavor::Postgres => self.key.clone(),
        }
    }

    /// A restart-only setting the server was started with a flag for. Both
    /// servers let the command line win over a saved value — RasterizedDB's
    /// `rasterizeddb.conf` and PostgreSQL's `postgresql.auto.conf` alike — so
    /// a save is kept but a restart does not apply it: the flag has to go
    /// from whatever starts the server, a systemd unit as a rule, first.
    pub fn held_by_flag(&self) -> bool {
        !self.hot && self.source.trim().eq_ignore_ascii_case("command line")
    }

    /// The flag that sets it, from `set_with` (`--batch-size N (restart)`
    /// gives `--batch-size`), when that names one.
    pub fn flag(&self) -> Option<&str> {
        self.set_with.split_whitespace().next().filter(|w| w.starts_with("--"))
    }

    /// `1024 to 122880`, for a number the server bounds.
    pub fn range(&self) -> Option<&str> {
        let number = |text: &str| text.trim().parse::<f64>().is_ok();
        let (low, high) = self.options.split_once(" to ")?;
        (number(low) && number(high)).then_some(self.options.trim())
    }

    /// The values this setting takes, when it takes a fixed set.
    ///
    /// The server's `options` when it reports them. Until every server does,
    /// two fallbacks keep the common cases a dropdown rather than a text box:
    /// a few RasterizedDB keys whose grammar the help text spells out, and any
    /// setting whose current value is a boolean, offered in the spelling it
    /// already uses — `on|off` for `synchronous_commit`, `true|false` for
    /// `filter.enabled` — so the current value is one of the choices.
    pub fn choices(&self) -> Vec<ConfigChoice> {
        let options = if !self.options.trim().is_empty() {
            self.options.clone()
        } else if let Some(known) = known_options(&self.qualified()) {
            known.to_string()
        } else {
            match self.value.trim().to_ascii_lowercase().as_str() {
                "true" | "false" => "true|false".to_string(),
                "on" | "off" => "on|off".to_string(),
                _ => return Vec::new(),
            }
        };
        if self.range().is_some() {
            return Vec::new();
        }
        // An empty entry is a value, not a gap: PostgreSQL's
        // `ssl_max_protocol_version` takes `''`, meaning no maximum, and lists
        // it among its `enumvals`. Only repeats are dropped.
        let mut seen = std::collections::HashSet::new();
        // Some of RasterizedDB's settings list theirs as `on, off`.
        let between = if options.contains('|') { '|' } else { ',' };
        options
            .split(between)
            .map(str::trim)
            .filter(|o| seen.insert(o.to_string()))
            .map(|o| match o.strip_suffix('N') {
                Some(stem) if stem.ends_with(':') => ConfigChoice { stem: stem.to_string(), numeric: true },
                _ => ConfigChoice { stem: o.to_string(), numeric: false },
            })
            .collect()
    }
}

/// The RasterizedDB keys with a fixed grammar, for a server that does not
/// report `options` itself. Removable once every server in use does.
fn known_options(key: &str) -> Option<&'static str> {
    Some(match key {
        "replication.compression" => "none|zstd:N|auto:zstd:N",
        "replication.mode" => "async|sync|all|quorum:N",
        "replication.conflict" => "abort|skip|last-writer-wins",
        "index_snapshot.index_storage" => "rebuild|snapshot",
        "vacuum.enabled" => "on|off",
        _ => return None,
    })
}

/// One value a setting takes. `numeric` ones are a stem and a number:
/// `quorum:` and `2` are `quorum:2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigChoice {
    pub stem: String,
    pub numeric: bool,
}

impl ConfigChoice {
    /// The value this choice and `number` make.
    pub fn value(&self, number: &str) -> String {
        if self.numeric {
            format!("{}{}", self.stem, number.trim())
        } else {
            self.stem.clone()
        }
    }

    /// Whether `value` is this choice, and with which number. A numeric
    /// choice also takes its stem bare — `zstd` is `zstd:` with no level,
    /// which the server reads as its default level.
    pub fn matches(&self, value: &str) -> Option<String> {
        let value = value.trim();
        if !self.numeric {
            return value.eq_ignore_ascii_case(&self.stem).then(String::new);
        }
        if value.eq_ignore_ascii_case(self.stem.trim_end_matches(':')) {
            return Some(String::new());
        }
        let head = value.get(..self.stem.len())?;
        let number = &value[self.stem.len()..];
        (head.eq_ignore_ascii_case(&self.stem) && number.chars().all(|c| c.is_ascii_digit()))
            .then(|| number.to_string())
    }
}

impl std::fmt::Display for ConfigChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.numeric {
            write!(f, "{}…", self.stem.trim_end_matches(':'))
        } else if self.stem.is_empty() {
            f.write_str("(none)")
        } else {
            f.write_str(&self.stem)
        }
    }
}

/// Which choice `value` is, and its number, or `None` for a value that is
/// none of them — RasterizedDB's `vacuum.enabled` reads `per table` until
/// one is picked, and that is shown rather than forced onto a choice.
pub fn choice_of(choices: &[ConfigChoice], value: &str) -> Option<(usize, String)> {
    choices
        .iter()
        .enumerate()
        .find_map(|(at, c)| c.matches(value).map(|n| (at, n)))
}

/// A database on the server.
#[derive(Debug, Clone, PartialEq)]
pub struct DatabaseInfo {
    pub name: String,
    pub location: String,
    pub tables: u64,
    pub sessions: u64,
    pub is_current: bool,
}

/// Everything one statement produced.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Rows(Grid),
    /// A statement that reported a count rather than rows.
    Affected { tag: String, rows: u64 },
}

/// Groups stats by their prefix, so the overview can lay them out in sections
/// rather than as one long list.
///
/// The prefix is everything before the first `_`, which is how the metric names
/// on both sides are already organised — `filter_enabled`, `vacuum_runs`,
/// `wal_checkpoint_bytes`. A metric with no `_` goes under `general`.
pub fn group_stats(stats: &[Stat]) -> BTreeMap<String, Vec<Stat>> {
    let mut out: BTreeMap<String, Vec<Stat>> = BTreeMap::new();
    for stat in stats {
        let section = match stat.metric.split_once('_') {
            Some((head, _)) if KNOWN_SECTIONS.contains(&head) => head.to_string(),
            _ => "general".to_string(),
        };
        out.entry(section).or_default().push(stat.clone());
    }
    out
}

/// Prefixes that name a section rather than being the first word of a metric.
/// Without this list `data_bytes` and `total_bytes` would each invent a section
/// of one.
const KNOWN_SECTIONS: &[&str] = &[
    "filter",
    "query",
    "replication",
    "transaction",
    "vacuum",
    "wal",
    "cache",
    "autovacuum",
    "checkpoint",
    "connection",
    "index",
    "server",
];

/// A byte count, in the largest unit that keeps it under four digits.
pub fn bytes(n: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} B", n)
    } else if value < 10.0 {
        format!("{:.2} {}", value, UNITS[unit])
    } else {
        format!("{:.1} {}", value, UNITS[unit])
    }
}

/// A count, with thin separators every three digits.
pub fn count(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            out.push('\u{202F}');
        }
        out.push(ch);
    }
    out
}

/// Whether a metric's value is a byte count, decided from its name.
///
/// The alternative is a units column on the wire, which would have to be filled
/// in by both dialects for every metric; the suffix convention is already
/// there and is what both sides already follow.
///
/// `_size` is deliberately **not** a match. It looks like the same convention
/// and is not: `batch_size` is a number of rows, and matching it rendered
/// `10000` as `9.77 KiB` — a plausible figure in the wrong unit, which is worse
/// than an unformatted one because nothing about it looks wrong.
pub fn is_byte_metric(metric: &str) -> bool {
    metric.ends_with("_bytes")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn location(path: &str, role: &str, enabled: bool, free: u64, total: u64) -> StorageLocation {
        StorageLocation {
            path: path.into(),
            role: role.into(),
            weight: 1,
            enabled,
            is_root: path == "/root",
            tables: 0,
            available_bytes: free,
            total_bytes: total,
        }
    }

    fn storage_snapshot(locations: Vec<StorageLocation>, floor: u64) -> StorageSnapshot {
        StorageSnapshot {
            stats: vec![Stat {
                metric: "min_free_bytes".into(),
                value: floor.to_string(),
                detail: String::new(),
            }],
            supported: true,
            locations,
            stores: Vec::new(),
            placements: Vec::new(),
            restricted: false,
        }
    }

    /// A draining location and a backup are both doing what they were told.
    /// Colouring either as a fault is how people learn to ignore the colour
    /// that means something.
    #[test]
    fn only_a_location_out_of_room_reads_as_a_fault() {
        let floor = 1000;
        assert_eq!(
            location("/a", "primary", true, 5000, 10_000).health(floor),
            LocationHealth::Healthy
        );
        assert_eq!(
            location("/a", "primary", true, 10, 10_000).health(floor),
            LocationHealth::Full
        );
        assert_eq!(
            location("/a", "primary", false, 5000, 10_000).health(floor),
            LocationHealth::Draining
        );
        assert_eq!(
            location("/b", "backup", true, 5000, 10_000).health(floor),
            LocationHealth::Backup
        );
        // A disabled location is draining whatever else is true of it: that is
        // the thing an operator is doing to it.
        assert_eq!(
            location("/b", "backup", false, 5000, 10_000).health(floor),
            LocationHealth::Draining
        );
    }

    /// A server that cannot report free space sends zero, and zero free out of
    /// zero total is not a full disk — it is no answer. Reading it as "full"
    /// would put a warning banner on every PostgreSQL connection.
    #[test]
    fn unknown_free_space_is_not_a_full_disk() {
        let unknown = location("/a", "primary", true, 0, 0);
        assert!(!unknown.space_known());
        assert_eq!(unknown.health(1000), LocationHealth::Healthy);
        assert_eq!(unknown.used_fraction(), None);
        assert!(storage_snapshot(vec![unknown], 1000).tight().is_empty());

        let real = location("/a", "primary", true, 2500, 10_000);
        assert!(real.space_known());
        assert_eq!(real.used_fraction(), Some(0.75));
    }

    #[test]
    fn only_enabled_primaries_count_as_short_of_room() {
        let snapshot = storage_snapshot(
            vec![
                location("/root", "primary", true, 10, 10_000),
                location("/drained", "primary", false, 10, 10_000),
                location("/backup", "backup", true, 10, 10_000),
                location("/fine", "primary", true, 9_000, 10_000),
            ],
            1000,
        );
        let tight: Vec<&str> = snapshot.tight().iter().map(|l| l.path.as_str()).collect();
        assert_eq!(
            tight,
            vec!["/root"],
            "a drained location takes no new tables and a backup holds no table's only copy"
        );
        assert!(snapshot.is_pooled());
    }

    /// A database with no backup location is not a database whose tables are
    /// unprotected — it is one that was never asked for a backup. Reporting
    /// every table as "not mirrored" there would be a permanent false alarm.
    #[test]
    fn tables_are_only_unmirrored_when_there_is_a_backup_to_miss() {
        let placements = vec![
            TablePlacement { table: "a".into(), location: "/root".into(), mirrored: false },
            TablePlacement { table: "b".into(), location: "/root".into(), mirrored: true },
        ];

        let mut without = storage_snapshot(vec![location("/root", "primary", true, 1, 2)], 0);
        without.placements = placements.clone();
        assert!(without.unmirrored().is_empty());

        let mut with = storage_snapshot(
            vec![
                location("/root", "primary", true, 1, 2),
                location("/backup", "backup", true, 1, 2),
            ],
            0,
        );
        with.placements = placements;
        let missing: Vec<&str> = with.unmirrored().iter().map(|p| p.table.as_str()).collect();
        assert_eq!(missing, vec!["a"]);
    }

    fn column(name: &str, primary: bool, unique: bool, nullable: bool) -> ColumnInfo {
        ColumnInfo {
            position: 1,
            name: name.into(),
            data_type: "TEXT".into(),
            nullable,
            unique,
            primary_key: primary,
            default: String::new(),
            indexed: false,
            json_table: String::new(),
        }
    }

    /// A declared primary key wins, and says so.
    #[test]
    fn the_declared_key_is_preferred() {
        let key = RowKey::choose("id", &[column("id", true, true, false)], &[]).unwrap();
        assert_eq!(key.column, "id");
        assert_eq!(key.source, KeySource::PrimaryKey);
    }

    /// The case that made a whole database read-only: a table created before
    /// the engine recorded primary keys reports none, but its `UNIQUE NOT NULL`
    /// column still addresses exactly one row.
    #[test]
    fn a_unique_not_null_column_is_a_usable_key() {
        let columns = [
            column("name", false, false, true),
            column("email", false, true, false),
        ];
        let key = RowKey::choose("", &columns, &[]).unwrap();
        assert_eq!(key.column, "email");
        assert_eq!(key.source, KeySource::UniqueColumn);
        assert!(
            key.describe().contains("declares no primary key"),
            "the browser must not claim this is the primary key"
        );
    }

    /// A nullable unique column is not a key: SQL lets it hold any number of
    /// NULLs, so matching on one can hit many rows.
    #[test]
    fn a_nullable_unique_column_is_not_a_key() {
        assert!(RowKey::choose("", &[column("email", false, true, true)], &[]).is_none());
    }

    /// Half of a two-column key identifies a set, not a row.
    #[test]
    fn a_composite_key_is_not_used() {
        assert!(RowKey::choose("tenant_id, id", &[], &[]).is_none());
    }

    /// PostgreSQL flags every member of a composite key: neither half is a
    /// key, however the flags read.
    #[test]
    fn a_member_of_a_composite_key_is_not_a_key() {
        let pk = [column("order_id", true, true, false), column("line_no", true, true, false)];
        assert!(RowKey::choose("", &pk, &[]).is_none());
        assert!(RowKey::choose("order_id, line_no", &pk, &[]).is_none());
        let unique = [column("a", false, true, false), column("b", false, true, false)];
        assert!(RowKey::choose("", &unique, &[]).is_none());
        // A unique index over `b` alone proves `b` is one.
        let index = IndexInfo {
            name: "t_b_key".into(),
            method: "btree".into(),
            columns: "\"b\"".into(),
            unique: true,
            owner: IndexOwner::Unique,
            definition: String::new(),
        };
        let key = RowKey::choose("", &unique, std::slice::from_ref(&index)).unwrap();
        assert_eq!(key.column, "b");
        // Beside a composite primary key, a unique column needs its index:
        // it could itself be half of a key shared with a key column.
        let mixed = [pk[0].clone(), pk[1].clone(), column("sku", false, true, false)];
        assert!(RowKey::choose("order_id, line_no", &mixed, &[]).is_none());
        let sku = IndexInfo { columns: "sku".into(), ..index.clone() };
        assert_eq!(
            RowKey::choose("order_id, line_no", &mixed, std::slice::from_ref(&sku)).unwrap().column,
            "sku"
        );
    }

    #[test]
    fn a_table_with_nothing_unique_has_no_key() {
        assert!(RowKey::choose("", &[column("a", false, false, true)], &[]).is_none());
    }

    fn snapshot(status: Vec<(&str, &str)>, supported: bool, catalogue: Result<Vec<BackupEntry>, String>) -> BackupSnapshot {
        BackupSnapshot {
            status: status
                .into_iter()
                .map(|(metric, value)| Stat {
                    metric: metric.into(),
                    value: value.into(),
                    detail: String::new(),
                })
                .collect(),
            status_supported: supported,
            catalogue,
            marks: None,
        }
    }

    /// What only the detail says of a snapshot, in the server's words.
    #[test]
    fn a_snapshot_says_what_it_rests_on_and_whether_it_is_sealed() {
        let of = |detail: &str| BackupEntry { detail: detail.into(), ..entry() };
        let full = of("12 files, zstd level 3, s3://bucket/p/snapshots/snap-1.rdba.zst");
        assert_eq!((full.reuses(), full.sealed_under()), (0, None));
        let both = of(
            "incremental, with objects of 3 earlier snapshot(s); 12 files, zstd level 3, \
             s3://bucket/p/snapshots/snap-1.rdba.zst.k0123456789abcdef; 1 key/value table(s) copied at \
             2026-12-22T10:00:00Z, restored as of then",
        );
        assert_eq!((both.reuses(), both.sealed_under()), (3, Some("0123456789abcdef")));
        assert_eq!(of("1 segments, s3://bucket.k0123/p/wal/0001.wseg.zst").sealed_under(), None);
        assert!(!snapshot(vec![("configured", "true")], true, Ok(Vec::new())).reports_sealing());
        assert!(snapshot(vec![("encryption", "off")], true, Ok(Vec::new())).reports_sealing());
    }

    #[test]
    fn a_quota_is_full_close_or_neither() {
        let quota = |used, limit, state: &str| DatabaseQuota { used, limit, state: state.into(), ..Default::default() };
        let full = quota(100, Some(100), "full");
        assert!(full.is_full() && !full.is_close());
        let close = quota(90, Some(100), "ok");
        assert!(!close.is_full() && close.is_close());
        assert!(!quota(89, Some(100), "ok").is_close());
        let free = quota(1 << 40, None, "unlimited");
        assert!(!free.is_full() && !free.is_close() && free.share().is_none());
        assert_eq!(quota(0, Some(0), "full").share(), Some(1.0));
    }

    #[test]
    fn a_members_state_is_what_the_answering_node_knows() {
        let member = |own, matched| ShardMember { own, matched, last_index: 10, ..Default::default() };
        assert_eq!(member(true, Some(10)).state(), "this node");
        assert_eq!(member(false, Some(10)).state(), "in step");
        assert_eq!(member(false, Some(9)).state(), "1 entry behind");
        assert_eq!(member(false, Some(4)).state(), "6 entries behind");
        // A member that has more than this node is not behind it.
        assert_eq!(member(false, Some(12)).behind(), Some(0));
        assert_eq!(member(false, None).behind(), None);

        let led = |role: &str| ShardsSnapshot {
            members: vec![ShardMember { role: role.into(), ..Default::default() }],
            ..Default::default()
        };
        assert!(led("voter").is_leaderless());
        assert!(!led("leader").is_leaderless());
        assert!(!led("learner").is_leaderless(), "a node that joins");
        assert!(!ShardsSnapshot::default().is_leaderless(), "no group is not a group without a leader");
    }

    /// The page reads itself again while a split runs, and stops: a clone
    /// keeps the record of its split for good.
    #[test]
    fn a_split_that_is_over_does_not_keep_the_page_reading() {
        let split = |state: &str| ShardsSnapshot {
            split: vec![ShardSplit { state: state.into(), ..Default::default() }],
            ..Default::default()
        };
        assert!(split("copying").is_moving());
        assert!(split("split").is_moving());
        assert!(!split("detached").is_moving());
        assert!(!ShardsSnapshot::default().is_moving());
    }

    fn entry() -> BackupEntry {
        BackupEntry {
            kind: "snapshot".into(),
            id: "snap-1".into(),
            created_at: "2026-08-21T00:00:00Z".into(),
            start_lsn: 1,
            end_lsn: 2,
            uncompressed_bytes: 100,
            compressed_bytes: 10,
            detail: String::new(),
        }
    }

    /// The bug this state machine exists for. A server built before
    /// `SHOW BACKUP STATUS` answers it as a runtime parameter — one empty
    /// column — which parses to a `Stat` with no metric. Reading `configured`
    /// out of that gave "false", and the page told an operator with a working
    /// destination and a full catalogue that they had none.
    #[test]
    fn a_server_that_cannot_answer_is_not_a_server_without_backups() {
        let state = snapshot(vec![], false, Ok(vec![entry()])).state();
        assert_eq!(state, BackupState::ConfiguredWithoutStatus);

        // Even with nothing stored yet: the catalogue answered, so a
        // destination exists.
        let state = snapshot(vec![], false, Ok(vec![])).state();
        assert_eq!(state, BackupState::ConfiguredWithoutStatus);
    }

    /// The engine's refusal names itself, and that is what distinguishes an
    /// unconfigured server from one that merely could not be read.
    #[test]
    fn the_refusal_is_what_says_nothing_is_configured() {
        let state = snapshot(
            vec![],
            false,
            Err("no backup destination is configured. Start the server with --s3-bucket".into()),
        )
        .state();
        assert_eq!(state, BackupState::NotConfigured);
    }

    /// A permission or connection failure is not a statement about backups.
    #[test]
    fn an_unrelated_failure_is_reported_as_itself() {
        let state = snapshot(vec![], false, Err("permission denied for pg_stat_archiver".into()))
            .state();
        assert_eq!(
            state,
            BackupState::Unreadable("permission denied for pg_stat_archiver".into())
        );
    }

    #[test]
    fn a_reporting_server_is_taken_at_its_word() {
        assert_eq!(
            snapshot(vec![("feature_compiled", "true"), ("configured", "true")], true, Ok(vec![]))
                .state(),
            BackupState::Configured
        );
        assert_eq!(
            snapshot(vec![("feature_compiled", "true"), ("configured", "false")], true, Ok(vec![]))
                .state(),
            BackupState::NotConfigured
        );
        assert_eq!(
            snapshot(vec![("feature_compiled", "false"), ("configured", "false")], true, Ok(vec![]))
                .state(),
            BackupState::NotCompiled
        );
    }

    /// A "supported" result that names no `configured` is not a status result,
    /// and must fall back rather than read as a no.
    #[test]
    fn a_status_without_the_answer_falls_back_to_the_catalogue() {
        let state = snapshot(vec![("something_else", "1")], true, Ok(vec![entry()])).state();
        assert_eq!(state, BackupState::ConfiguredWithoutStatus);
    }

    /// Sub-millisecond work is real on a local database; rounding it away
    /// throws out the only interesting thing about it.
    #[test]
    fn a_duration_keeps_its_precision() {
        use std::time::Duration;
        assert_eq!(duration(Duration::from_micros(430)), "430 µs");
        assert_eq!(duration(Duration::from_micros(4300)), "4.30 ms");
        assert_eq!(duration(Duration::from_millis(43)), "43.0 ms");
        assert_eq!(duration(Duration::from_millis(4300)), "4.30 s");
        assert_eq!(duration(Duration::from_secs(75)), "1m 15s");
    }

    #[test]
    fn an_outcome_says_what_happened() {
        assert_eq!(
            RunOutcome::Ok { statements: 1, rows: 12, affected: 0 }.summary(),
            "12 rows"
        );
        assert_eq!(
            RunOutcome::Ok { statements: 1, rows: 1, affected: 0 }.summary(),
            "1 row"
        );
        assert_eq!(
            RunOutcome::Ok { statements: 1, rows: 0, affected: 3 }.summary(),
            "3 affected"
        );
        assert_eq!(RunOutcome::Ok { statements: 1, rows: 0, affected: 0 }.summary(), "ok");
        assert_eq!(
            RunOutcome::Ok { statements: 3, rows: 4, affected: 0 }.summary(),
            "4 rows · 3 statements"
        );
        assert!(RunOutcome::Failed("boom".into()).failed());
    }

    /// The badge answers "would this table still be here", so anything that a
    /// crash empties belongs with the in-memory backends however it is stored.
    #[test]
    fn durability_is_about_surviving_a_crash_not_about_being_a_file() {
        for durable in ["file", "mirrored", "s3", "kv-directory"] {
            assert!(storage_is_durable(durable), "{durable} should read as durable");
        }
        for ephemeral in ["memory", "kv-memory", "temporary", "file-unlogged"] {
            assert!(!storage_is_durable(ephemeral), "{ephemeral} outlives nothing");
        }
        // A server that does not report the column, and one that reports
        // something this console has never heard of, both get the benefit of
        // the doubt: the badge is a warning, and a false one costs more than a
        // missing one.
        assert!(storage_is_durable(""));
        assert!(storage_is_durable("something-new"));
    }

    #[test]
    fn bytes_scale_to_a_readable_unit() {
        assert_eq!(bytes(0), "0 B");
        assert_eq!(bytes(512), "512 B");
        assert_eq!(bytes(2048), "2.00 KiB");
        assert_eq!(bytes(1024 * 1024 * 15), "15.0 MiB");
    }

    /// `batch_size` is a row count. Formatting it as bytes produced a
    /// believable figure in the wrong unit.
    #[test]
    fn only_a_bytes_suffix_means_bytes() {
        assert!(is_byte_metric("total_bytes"));
        assert!(is_byte_metric("wal_checkpoint_bytes"));
        assert!(!is_byte_metric("batch_size"));
        assert!(!is_byte_metric("page_size"));
    }

    #[test]
    fn counts_are_grouped_in_threes() {
        assert_eq!(count(7), "7");
        assert_eq!(count(1234), "1\u{202F}234");
        assert_eq!(count(1234567), "1\u{202F}234\u{202F}567");
    }

    /// A `NULL` and an empty string are different values, and a console that
    /// renders them the same makes a column of one look like a column of the
    /// other.
    #[test]
    fn a_null_is_not_an_empty_string() {
        let grid = Grid {
            total: None,
            columns: vec!["a".into()],
            rows: vec![vec![None], vec![Some(String::new())]],
            tag: String::new(),
        };
        assert_eq!(grid.value(0, "a"), None);
        assert_eq!(grid.value(1, "a"), Some(""));
    }

    #[test]
    fn stats_group_by_their_prefix() {
        let stats = vec![
            Stat { metric: "name".into(), value: "db".into(), detail: String::new() },
            Stat { metric: "filter_enabled".into(), value: "true".into(), detail: String::new() },
            Stat { metric: "total_bytes".into(), value: "10".into(), detail: String::new() },
        ];
        let grouped = group_stats(&stats);
        assert_eq!(grouped["general"].len(), 2, "total_bytes must not invent a section");
        assert_eq!(grouped["filter"].len(), 1);
    }
}

// ---------------------------------------------------------------------------
// Backups
// ---------------------------------------------------------------------------

/// One object in the backup catalogue: a full snapshot, or a bundle of
/// write-ahead log segments.
#[derive(Debug, Clone, PartialEq)]
pub struct BackupEntry {
    /// `snapshot` or `wal`.
    pub kind: String,
    pub id: String,
    pub created_at: String,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub detail: String,
}

impl BackupEntry {
    pub fn is_snapshot(&self) -> bool {
        self.kind.eq_ignore_ascii_case("snapshot")
    }

    /// What the compression achieved, as a ratio of original to stored.
    pub fn ratio(&self) -> f64 {
        if self.compressed_bytes == 0 {
            return 0.0;
        }
        self.uncompressed_bytes as f64 / self.compressed_bytes as f64
    }

    /// How many earlier snapshots hold objects this one names instead of
    /// storing them again; 0 for one that stands alone. The server says it
    /// in `detail`, which has no column of its own.
    pub fn reuses(&self) -> u64 {
        let Some((_, rest)) = self.detail.split_once("incremental, with objects of ") else { return 0 };
        rest.split(' ').next().and_then(|n| n.parse().ok()).unwrap_or(0)
    }

    /// The data key the object is sealed under, or `None` for one stored as
    /// it is: a sealed object's name ends in `.k` and the key's id.
    pub fn sealed_under(&self) -> Option<&str> {
        let (_, location) = self.detail.split_once("s3://")?;
        let key = location.split(';').next()?.trim_end();
        let (_, id) = key.rsplit_once(".k")?;
        (id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit())).then_some(id)
    }
}

/// A named point in the archive that a restore stops at exactly
/// (`SHOW CLUSTER MARKS`, RasterizedDB 1.2.10).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BackupMark {
    pub name: String,
    pub taken_at: String,
    /// The log is archived up to it; until then it is on the server only.
    pub archived: bool,
    /// A snapshot in the catalogue can be restored to it.
    pub restorable: bool,
    /// The shard whose part this is, and the map it served; `None` outside a
    /// cluster.
    pub shard: Option<u64>,
    pub map_epoch: Option<u64>,
    pub map_digest: Option<String>,
    /// Transactions that were prepared and undecided at the mark.
    pub prepared: u64,
    /// Each database's commit sequence, as the server writes it.
    pub points: String,
}

/// One row of `SHOW DATABASE QUOTA` (RasterizedDB 1.2.10): the session's own
/// database, then, for an administrator, every other one with a limit.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DatabaseQuota {
    pub database: String,
    pub used: u64,
    pub limit: Option<u64>,
    /// `ok`, `full` or `unlimited`.
    pub state: String,
    /// Statements refused for it since the server started.
    pub refused: u64,
}

impl DatabaseQuota {
    /// Its writes are refused.
    pub fn is_full(&self) -> bool {
        self.state.eq_ignore_ascii_case("full")
    }

    /// Used of the limit, 1.0 at the limit.
    pub fn share(&self) -> Option<f64> {
        self.limit.map(|limit| if limit == 0 { 1.0 } else { self.used as f64 / limit as f64 })
    }

    /// At 90% or more, and not there yet.
    pub fn is_close(&self) -> bool {
        !self.is_full() && self.share().is_some_and(|share| share >= 0.9)
    }
}

// ---------------------------------------------------------------------------
// Statement history
// ---------------------------------------------------------------------------

/// One statement this session sent, and what came back.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryEntry {
    pub sql: String,
    /// Round-trip time: sent to answered. Includes the network, which is why
    /// it is never presented as "the server took this long".
    pub elapsed: std::time::Duration,
    /// When it ran, for the relative age in the list. An `Instant` rather than
    /// a wall clock: the list only ever says "4m ago", which needs no timezone
    /// and cannot be wrong because the machine's clock moved.
    pub at: std::time::Instant,
    pub outcome: RunOutcome,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RunOutcome {
    Ok {
        statements: usize,
        /// Rows returned across every result set.
        rows: usize,
        /// Rows reported affected across every statement that reported a count.
        affected: u64,
    },
    Failed(String),
}

impl RunOutcome {
    pub fn failed(&self) -> bool {
        matches!(self, RunOutcome::Failed(_))
    }

    /// What the history list shows beside the statement.
    pub fn summary(&self) -> String {
        match self {
            RunOutcome::Failed(_) => "failed".to_string(),
            RunOutcome::Ok { rows, affected, statements } => {
                let mut parts = Vec::new();
                if *rows > 0 {
                    parts.push(format!("{} row{}", count(*rows as u64), plural(*rows as u64)));
                }
                if *affected > 0 {
                    parts.push(format!("{} affected", count(*affected)));
                }
                if parts.is_empty() {
                    parts.push("ok".to_string());
                }
                if *statements > 1 {
                    parts.push(format!("{} statements", statements));
                }
                parts.join(" · ")
            }
        }
    }
}

fn plural(n: u64) -> &'static str {
    if n == 1 { "" } else { "s" }
}

/// A duration, in whatever unit makes it readable.
///
/// Sub-millisecond work is real on a local database, and rounding it to `0 ms`
/// throws away the only interesting thing about it.
pub fn duration(elapsed: std::time::Duration) -> String {
    let micros = elapsed.as_micros();
    if micros < 1_000 {
        format!("{} µs", micros)
    } else if micros < 10_000 {
        format!("{:.2} ms", micros as f64 / 1000.0)
    } else if micros < 1_000_000 {
        format!("{:.1} ms", micros as f64 / 1000.0)
    } else if elapsed.as_secs() < 60 {
        format!("{:.2} s", elapsed.as_secs_f64())
    } else {
        format!("{}m {:02}s", elapsed.as_secs() / 60, elapsed.as_secs() % 60)
    }
}

/// How long ago something happened, coarsely.
pub fn age(since: std::time::Instant) -> String {
    let seconds = since.elapsed().as_secs();
    if seconds < 5 {
        "just now".to_string()
    } else if seconds < 60 {
        format!("{}s ago", seconds)
    } else if seconds < 3600 {
        format!("{}m ago", seconds / 60)
    } else {
        format!("{}h ago", seconds / 3600)
    }
}

// ---------------------------------------------------------------------------
// Replication
// ---------------------------------------------------------------------------

/// One peer, as the replication page shows it.
#[derive(Debug, Clone, PartialEq)]
pub struct PeerStatus {
    pub name: String,
    pub address: String,
    pub remote_node: u64,
    pub connected: bool,
    pub paused: bool,
    pub acked_seq: u64,
    /// Transactions this peer has not confirmed. The number an operator
    /// actually watches.
    pub lag: u64,
    pub queued: u64,
    pub records_sent: u64,
    pub batches_sent: u64,
    /// Records that could not be queued. Not lost — the sender backfills from
    /// the log — but a peer that is dropping is a peer that is behind.
    pub dropped: u64,
    pub codec: String,
    pub last_ratio: String,
    pub last_error: String,
}

impl PeerStatus {
    /// How this peer should read at a glance.
    pub fn health(&self) -> PeerHealth {
        if self.paused {
            PeerHealth::Paused
        } else if !self.connected {
            PeerHealth::Down
        } else if self.lag > 0 || self.dropped > 0 {
            PeerHealth::Behind
        } else {
            PeerHealth::Healthy
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerHealth {
    Healthy,
    /// Connected, but not caught up.
    Behind,
    /// Deliberately stopped. Not a fault, and must not be coloured as one.
    Paused,
    Down,
}

impl PeerHealth {
    pub fn label(&self) -> &'static str {
        match self {
            PeerHealth::Healthy => "IN SYNC",
            PeerHealth::Behind => "BEHIND",
            PeerHealth::Paused => "PAUSED",
            PeerHealth::Down => "DOWN",
        }
    }
}

/// One shard of the cluster map, as `SHOW SHARDS` answers it.
#[derive(Debug, Clone, PartialEq)]
pub struct ShardInfo {
    pub id: u64,
    /// The shard this connection reached.
    pub this: bool,
    pub address: String,
    pub standbys: Vec<String>,
    /// How many block ranges it owns, and how many blocks in all.
    pub ranges: u64,
    pub blocks: u64,
}

/// One table's rows on the shard the connection reached, summed over its
/// partitions (`SHOW SHARD LOAD`).
#[derive(Debug, Clone, PartialEq)]
pub struct TableLoad {
    pub table: String,
    pub partitions: u64,
    pub row_slots: u64,
    pub bytes: u64,
}

/// One member of a shard's Raft group (`SHOW SHARD MEMBERS`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ShardMember {
    pub id: u64,
    /// `leader`, `voter`, `witness` or `learner`.
    pub role: String,
    /// The node that answered.
    pub own: bool,
    pub address: Option<String>,
    /// How far its log matches the leader's. Only the leader knows the
    /// others'; any node knows its own.
    pub matched: Option<u64>,
    pub last_index: u64,
}

impl ShardMember {
    /// Entries of the answering node's log this member does not have yet.
    pub fn behind(&self) -> Option<u64> {
        self.matched.map(|matched| self.last_index.saturating_sub(matched))
    }

    /// Its state in words.
    pub fn state(&self) -> String {
        match self.behind() {
            None => "not known here: the leader knows".to_string(),
            Some(0) if self.own => "this node".to_string(),
            Some(0) => "in step".to_string(),
            Some(1) => "1 entry behind".to_string(),
            Some(n) => format!("{} entries behind", count(n)),
        }
    }
}

/// One side of a clone split (`SHOW SHARD SPLIT`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ShardSplit {
    /// `source` or `clone`.
    pub side: String,
    /// `copying`, `split` or `detached`.
    pub state: String,
    /// The new shard's id.
    pub shard: u64,
    pub lo: String,
    pub hi: String,
    pub id: String,
}

impl ShardSplit {
    /// Still going on. `detached` stays in a clone's record for good.
    pub fn running(&self) -> bool {
        self.state != "detached"
    }
}

/// A shard's commit clock (`SHOW SHARD CLOCK`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ShardClock {
    pub stamping: String,
    pub clock_ms: Option<u64>,
    pub prepared: u64,
    pub open_snapshots: u64,
}

/// Everything the shards page reads.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ShardsSnapshot {
    /// Whether the server understood `SHOW SHARDS` (an older build answers
    /// it as a runtime parameter, a PostgreSQL server refuses it).
    pub supported: bool,
    /// The server refused it to this login (42501): a cloud database's, or
    /// any login in strict tenant mode, which reaches its own database only.
    pub restricted: bool,

    pub shards: Vec<ShardInfo>,
    pub map_epoch: Option<u64>,
    pub cluster_id: String,
    pub map_digest: String,
    /// `SHOW GATEWAY`'s rows when the connection is to a gateway, else
    /// empty.
    pub gateway: Vec<(String, String)>,
    pub load: Vec<TableLoad>,
    /// Two-phase parts prepared on the shard the connection reached, by
    /// global id.
    pub prepared: Vec<String>,
    /// A gateway's `SHOW REBALANCE STATUS` rows, `(name, value)`, the
    /// tool's output as `log` rows; empty when not through a gateway.
    pub rebalance: Vec<(String, String)>,
    /// Why the rebalance controls are not offered: the gateway refused the
    /// status (this role is not in its rebalance_roles, an older gateway).
    pub rebalance_refused: Option<String>,
    /// The reached shard's Raft group; empty without one, and from a server
    /// before 1.2.10.
    pub members: Vec<ShardMember>,
    /// The clone split the reached shard is a side of.
    pub split: Vec<ShardSplit>,
    pub clock: Option<ShardClock>,
}

/// One row of a gateway's `SHOW REBALANCE PLAN`: a `load` row per shard
/// (its share of the load before and after, in percent), a `move` of blocks
/// `[lo, hi)` from `shard` to `to_shard`, a `split` to make first, or one
/// `balanced` row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RebalanceStep {
    pub kind: String,
    pub shard: String,
    pub to_shard: String,
    pub lo: String,
    pub hi: String,
    pub bytes: String,
    pub before: String,
    pub after: String,
}

impl ShardsSnapshot {
    /// Every block a map can hand out: the hash space is 2^64 points in
    /// blocks of 2^16.
    pub const BLOCKS: u64 = 1 << 48;

    pub fn through_gateway(&self) -> bool {
        !self.gateway.is_empty()
    }

    pub fn gateway_value(&self, name: &str) -> Option<&str> {
        self.gateway.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    /// Whether every block of the hash space has an owner.
    pub fn covered_blocks(&self) -> u64 {
        self.shards.iter().map(|s| s.blocks).sum()
    }

    /// The rebalance's state as the gateway reports it: `idle`, `running`,
    /// `done` or `failed`; `None` when not reported.
    pub fn rebalance_state(&self) -> Option<&str> {
        self.rebalance.iter().find(|(k, _)| k == "state").map(|(_, v)| v.as_str())
    }

    pub fn rebalance_running(&self) -> bool {
        self.rebalance_state() == Some("running")
    }

    /// Whether the page is to be read again while it is looked at.
    pub fn is_moving(&self) -> bool {
        self.rebalance_running() || self.split.iter().any(ShardSplit::running)
    }

    /// The group's voters are known, and nobody leads them. A node that is
    /// only joining knows of itself alone, which is not that.
    pub fn is_leaderless(&self) -> bool {
        self.members.iter().any(|m| m.role == "voter") && !self.members.iter().any(|m| m.role == "leader")
    }
}

/// Everything the replication page reads, in one round trip.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ReplicationSnapshot {
    pub stats: Vec<Stat>,
    /// Whether the server understood `SHOW REPLICATION STATS`. Same trap as the
    /// backup page: an older build answers an unknown `SHOW x` as a runtime
    /// parameter rather than refusing it, so silence has to be distinguished
    /// from a "no".
    pub supported: bool,
    pub peers: Vec<PeerStatus>,
    /// The server refused it to this login (42501): a cloud database's, or
    /// any login in strict tenant mode, which reaches its own database only.
    pub restricted: bool,
    /// Logical replication (CDC) slots, from `pg_replication_slots`.
    pub slots: Vec<ReplicationSlot>,
    /// What those slots' consumers can subscribe to, from `pg_publication`.
    pub publications: Vec<Publication>,
}

/// A named set of tables a logical replication consumer subscribes to.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Publication {
    pub name: String,
    /// `FOR ALL TABLES`: `tables` stays empty, because the set is not a list.
    pub all_tables: bool,
    pub tables: Vec<String>,
}

/// A logical replication slot: a change-data-capture consumer's place in the
/// stream (Debezium, a `pgoutput` subscriber).
///
/// On RasterizedDB a slot that is not `TEMPORARY` is durable: it survives a
/// restart, and while one exists every commit is spooled to disk for it, so
/// an abandoned durable slot grows a spool nobody reads.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ReplicationSlot {
    pub name: String,
    pub plugin: String,
    pub database: String,
    pub temporary: bool,
    pub active: bool,
    pub restart_lsn: String,
    pub confirmed_flush_lsn: String,
}

impl ReplicationSnapshot {
    pub fn metric(&self, name: &str) -> Option<&str> {
        self.stats
            .iter()
            .find(|s| s.metric == name)
            .map(|s| s.value.trim())
    }

    pub fn flag(&self, name: &str) -> Option<bool> {
        Some(matches!(self.metric(name)?, "true" | "t" | "on" | "1" | "yes"))
    }

    pub fn number(&self, name: &str) -> Option<u64> {
        self.metric(name)?.parse().ok()
    }

    /// Whether replication is switched on. `None` when the server would not
    /// say — which is not the same as off.
    pub fn active(&self) -> Option<bool> {
        self.flag("active")
    }
}

// ---------------------------------------------------------------------------
// Storage placement
// ---------------------------------------------------------------------------

/// One directory the database may write into.
#[derive(Debug, Clone, PartialEq)]
pub struct StorageLocation {
    pub path: String,
    /// `primary` (holds tables) or `backup` (receives a mirrored copy).
    pub role: String,
    pub weight: u64,
    pub enabled: bool,
    /// The database's own directory, which cannot be removed from the pool.
    pub is_root: bool,
    pub tables: u64,
    /// Zero when the server could not determine it, which the page has to show
    /// as unknown rather than as "full" — the column is a number and has
    /// nowhere else to put a "don't know".
    pub available_bytes: u64,
    pub total_bytes: u64,
}

impl StorageLocation {
    pub fn is_backup(&self) -> bool {
        self.role.eq_ignore_ascii_case("backup")
    }

    /// Whether free space is actually known. See `available_bytes`.
    pub fn space_known(&self) -> bool {
        self.total_bytes > 0
    }

    pub fn used_fraction(&self) -> Option<f32> {
        if !self.space_known() {
            return None;
        }
        let used = self.total_bytes.saturating_sub(self.available_bytes);
        Some(used as f32 / self.total_bytes as f32)
    }

    /// How this location should read at a glance.
    pub fn health(&self, min_free_bytes: u64) -> LocationHealth {
        if !self.enabled {
            LocationHealth::Draining
        } else if self.space_known() && self.available_bytes < min_free_bytes {
            LocationHealth::Full
        } else if self.is_backup() {
            LocationHealth::Backup
        } else {
            LocationHealth::Healthy
        }
    }
}

/// The four states a location can be in, separated so that only the one which
/// needs attention gets a warning colour.
///
/// A disabled location is being drained on purpose and a backup is doing its
/// job; colouring either of them red is how people learn to ignore red.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocationHealth {
    Healthy,
    /// Below the free-space floor: it will not be chosen for new tables, and
    /// the tables already on it have nowhere to grow.
    Full,
    /// Deliberately taking no new tables.
    Draining,
    Backup,
}

impl LocationHealth {
    pub fn label(&self) -> &'static str {
        match self {
            LocationHealth::Healthy => "OK",
            LocationHealth::Full => "LOW SPACE",
            LocationHealth::Draining => "DRAINING",
            LocationHealth::Backup => "BACKUP",
        }
    }
}

/// Which directory one table's files are in.
#[derive(Debug, Clone, PartialEq)]
pub struct TablePlacement {
    pub table: String,
    pub location: String,
    /// Whether this table's writes are actually reaching a backup copy — asked
    /// of the table, not of the pool. A backup location added while the server
    /// was running does not apply to tables already open, and a column that
    /// reported the pool's intent would say a table was protected when it is
    /// not.
    pub mirrored: bool,
}

/// One key/value store, as `SHOW STORAGE STORES` reports it.
#[derive(Debug, Clone, PartialEq)]
pub struct KvStore {
    pub name: String,
    /// `s3`, `dir`, or whatever a store this build cannot open calls itself.
    pub kind: String,
    /// The endpoint for S3, the directory for a local store.
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub addressing: String,
    pub settings: String,
    /// `store` or `environment` — where the credentials come from, never what
    /// they are.
    pub credentials: String,
    pub tables: u64,
    /// Whether the server has contacted it yet. A store nothing has opened has
    /// not proved its endpoint or credentials.
    pub opened: bool,
    /// Whether this server build can open it at all.
    pub supported: bool,
}

impl KvStore {
    /// Where the bytes are, in one line: `s3://bucket/prefix @ endpoint` or
    /// the directory.
    pub fn address(&self) -> String {
        let prefix = self.prefix.trim_matches('/');
        match self.kind.as_str() {
            "s3" => {
                let mut out = format!("s3://{}", self.bucket);
                if !prefix.is_empty() {
                    out.push('/');
                    out.push_str(prefix);
                }
                if !self.endpoint.is_empty() {
                    out.push_str(" @ ");
                    out.push_str(&self.endpoint);
                }
                out
            }
            _ if prefix.is_empty() => self.endpoint.clone(),
            _ => format!("{} ({})", self.endpoint, prefix),
        }
    }

    /// The placement spec a table on this store carries.
    pub fn spec(&self) -> String {
        format!("kv:{}", self.name)
    }
}

/// Everything the storage page reads, in one round trip.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StorageSnapshot {
    pub stats: Vec<Stat>,
    /// Whether the server understood `SHOW STORAGE STATS`.
    ///
    /// The same trap the backup and replication pages have: a server built
    /// without the feature — or from before it existed — does not refuse an
    /// unknown `SHOW x`. The wire layer answers it as a runtime parameter, with
    /// one empty column named after the statement. That parses into a snapshot
    /// full of nothing that looks exactly like a database with no extra
    /// directories, which is a different and much more common thing.
    pub supported: bool,
    pub locations: Vec<StorageLocation>,
    /// Key/value stores (`SHOW STORAGE STORES`): S3 buckets and local KV
    /// directories that hold tables outside the pool. Empty against
    /// PostgreSQL and against a server built without `kv_storage`.
    pub stores: Vec<KvStore>,
    pub placements: Vec<TablePlacement>,
    /// The server refused it to this login (42501): a cloud database's, or
    /// any login in strict tenant mode, which reaches its own database only.
    pub restricted: bool,
}

impl StorageSnapshot {
    pub fn metric(&self, name: &str) -> Option<&str> {
        self.stats.iter().find(|s| s.metric == name).map(|s| s.value.trim())
    }

    pub fn number(&self, name: &str) -> Option<u64> {
        self.metric(name)?.parse().ok()
    }

    pub fn policy(&self) -> &str {
        self.metric("policy").unwrap_or("primary")
    }

    pub fn min_free_bytes(&self) -> u64 {
        self.number("min_free_bytes").unwrap_or(0)
    }

    /// Whether this database writes anywhere but its own directory. A pool of
    /// one is what every database has always had, and the page says so rather
    /// than rendering an empty-looking control panel.
    pub fn is_pooled(&self) -> bool {
        self.locations.len() > 1
    }

    pub fn primaries(&self) -> impl Iterator<Item = &StorageLocation> {
        self.locations.iter().filter(|l| !l.is_backup())
    }

    pub fn backups(&self) -> impl Iterator<Item = &StorageLocation> {
        self.locations.iter().filter(|l| l.is_backup())
    }

    /// Enabled primaries below the free-space floor. The one figure worth
    /// putting a banner on.
    pub fn tight(&self) -> Vec<&StorageLocation> {
        let floor = self.min_free_bytes();
        self.primaries()
            .filter(|l| l.enabled && l.space_known() && l.available_bytes < floor)
            .collect()
    }

    /// Tables whose writes are not reaching a backup, when the pool has one.
    ///
    /// Empty when there is no backup at all — that is not an anomaly, it is a
    /// database that was never asked for one.
    pub fn unmirrored(&self) -> Vec<&TablePlacement> {
        if self.backups().next().is_none() {
            return Vec::new();
        }
        self.placements.iter().filter(|p| !p.mirrored).collect()
    }

    /// Tables on key/value stores rather than in a directory.
    pub fn tables_on_stores(&self) -> u64 {
        self.stores.iter().map(|store| store.tables).sum()
    }

    /// How a placement's location reads on the page: a directory as itself,
    /// `kv:<store>` as the store and where it points, `memory:` in words.
    pub fn describe_location(&self, location: &str) -> String {
        if let Some(name) = location.strip_prefix("kv:") {
            return match self.stores.iter().find(|store| store.name == name) {
                Some(store) => format!("{} store '{}' · {}", store.kind, name, store.address()),
                None => format!("key/value store '{name}'"),
            };
        }
        if location.eq_ignore_ascii_case("memory:") || location.eq_ignore_ascii_case("memory") {
            return "in memory".to_string();
        }
        location.to_string()
    }

    /// Where a table created now would go, as the server worked it out.
    pub fn next_placement(&self) -> Option<&str> {
        self.metric("next_placement").filter(|value| !value.is_empty())
    }
}

/// One statement the server has answered, as the activity page lists it.
///
/// `rows` and `rows_scanned` are optional because PostgreSQL cannot answer
/// them for a running statement: `pg_stat_activity` says what a backend is
/// executing, not what it has read. A figure nobody can produce renders as a
/// dash rather than as a zero, which would read as "it scanned nothing".
#[derive(Debug, Clone, PartialEq)]
pub struct StatementRecord {
    pub started_at: String,
    pub duration_ms: f64,
    pub rows: Option<u64>,
    pub rows_scanned: Option<u64>,
    /// Relations this statement had to build before it could answer — one per
    /// CTE and per derived table — and the time that took. `None` from
    /// PostgreSQL, which has no equivalent because it does not build them.
    pub materialised: Option<u64>,
    pub materialised_ms: Option<f64>,
    /// `ok` or `error` on RasterizedDB; the backend's state on PostgreSQL.
    pub status: String,
    pub database: String,
    pub username: String,
    pub statement: String,
    pub error: String,
    /// The console sent it, for one of its own pages.
    pub own: bool,
}

impl StatementRecord {
    pub fn failed(&self) -> bool {
        !self.error.is_empty() || self.status.eq_ignore_ascii_case("error")
    }

    pub fn heavy(&self) -> bool {
        scan_is_heavy(self.rows, self.rows_scanned)
    }
}

/// Every execution of one statement shape, folded together.
///
/// `rows_scanned`, `errors` and `last_seen` are `None` against PostgreSQL,
/// whose `pg_stat_statements` has no counterpart for any of them.
#[derive(Debug, Clone, PartialEq)]
pub struct StatementShape {
    pub queryid: String,
    pub calls: u64,
    pub total_ms: f64,
    pub mean_ms: f64,
    pub min_ms: f64,
    pub max_ms: f64,
    pub stddev_ms: f64,
    pub rows: Option<u64>,
    pub rows_scanned: Option<u64>,
    /// Totals across every execution of this shape. See [`StatementRecord`].
    pub materialised: Option<u64>,
    pub materialised_ms: Option<f64>,
    pub errors: Option<u64>,
    /// The last failure's SQLSTATE and message; `None` from a server that
    /// does not keep them, blank for a shape that never failed.
    pub last_sqlstate: Option<String>,
    pub last_error: Option<String>,
    pub last_seen: String,
    pub statement: String,
    /// As in [`StatementRecord`].
    pub own: bool,
}

impl StatementShape {
    pub fn heavy(&self) -> bool {
        scan_is_heavy(self.rows, self.rows_scanned)
    }
}

/// Rows a scan has to read before it is worth pointing at.
///
/// The engine scans any table below `filter.min_table_rows` — 10,000 by
/// default — without consulting its index at all, on the measured argument that
/// the mask costs more than the read it would save. Flagging those would flag
/// every statement against a small table, which is every statement on a small
/// database.
pub const SCAN_HEAVY_ROWS: u64 = 10_000;

/// How many rows a statement may read per row returned before the ratio is the
/// interesting thing about it.
pub const SCAN_HEAVY_RATIO: u64 = 100;

/// Whether a statement read far more than it had to.
///
/// This is the reading the `rows_scanned` column exists for: a hundred rows
/// read for each one returned, over a table large enough for the index to have
/// been consulted, is a predicate nothing indexes. A statement that returned
/// nothing is judged as though it had returned one row — a full scan that found
/// no match is the same missing index, and dividing by zero would otherwise
/// hide the worst case.
pub fn scan_is_heavy(rows: Option<u64>, scanned: Option<u64>) -> bool {
    let (Some(rows), Some(scanned)) = (rows, scanned) else { return false };
    scanned >= SCAN_HEAVY_ROWS && scanned / rows.max(1) >= SCAN_HEAVY_RATIO
}

/// Everything the activity page reads, gathered in one round trip.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivitySnapshot {
    pub recent: Vec<StatementRecord>,
    /// Whether the server answered the recent-statement question at all.
    ///
    /// The same trap as the backup, replication and storage pages: a server
    /// built without `query_stats` — or from before it existed — does not
    /// refuse `SHOW QUERIES`. The wire layer answers an unknown `SHOW x` as a
    /// runtime parameter, with one empty column named after it, which parses
    /// into an empty list that looks exactly like a server that has run
    /// nothing.
    pub recent_supported: bool,
    pub shapes: Vec<StatementShape>,
    /// Whether the aggregate answered. On PostgreSQL this is false until
    /// somebody runs `CREATE EXTENSION pg_stat_statements`.
    pub shapes_supported: bool,
}

impl ActivitySnapshot {
    /// The part of it that is looked at: all of it, or without what this
    /// console sent for its own pages.
    pub fn shown(&self, own: bool) -> (Vec<&StatementRecord>, Vec<&StatementShape>) {
        (
            self.recent.iter().filter(|r| own || !r.own).collect(),
            self.shapes.iter().filter(|s| own || !s.own).collect(),
        )
    }

    pub fn failures(recent: &[&StatementRecord]) -> usize {
        recent.iter().filter(|r| r.failed()).count()
    }

    /// The slowest statement known, which is the one an operator opened this
    /// page to find. The recent list holds only the last few; the longest run
    /// of each shape is remembered for longer.
    pub fn slowest<'a>(recent: &[&'a StatementRecord], shapes: &[&'a StatementShape]) -> Option<(f64, &'a str)> {
        recent
            .iter()
            .map(|r| (r.duration_ms, r.statement.as_str()))
            .chain(shapes.iter().map(|s| (s.max_ms, s.statement.as_str())))
            .max_by(|a, b| a.0.total_cmp(&b.0))
    }

    /// Rows read and rows returned across everything the ring holds.
    ///
    /// `None` when the server cannot answer either, rather than a ratio of
    /// zeroes.
    pub fn scan_totals(recent: &[&StatementRecord]) -> Option<(u64, u64)> {
        let mut any = false;
        let mut scanned = 0u64;
        let mut returned = 0u64;
        for record in recent {
            if let (Some(r), Some(s)) = (record.rows, record.rows_scanned) {
                any = true;
                returned += r;
                scanned += s;
            }
        }
        any.then_some((scanned, returned))
    }
}

/// Everything the backup page needs, gathered in one round trip.
///
/// One message rather than two because the page's first decision — which of
/// four screens to show — depends on *both* answers, and a view that renders
/// between them flickers through a wrong one.
#[derive(Debug, Clone, PartialEq)]
pub struct BackupSnapshot {
    pub status: Vec<Stat>,
    /// Whether the server understood `SHOW BACKUP STATUS` at all.
    ///
    /// A server built before the statement existed does not report an error:
    /// the wire layer treats an unrecognised `SHOW x` as a request for a
    /// runtime parameter and answers with one empty column named after it. That
    /// parses into a `Stat` with no metric, and reading `configured` out of it
    /// yields "false" — so the page confidently said "no backup destination is
    /// configured" about a server that had one. Absence of the answer is not
    /// the answer.
    pub status_supported: bool,
    /// The catalogue, or why it could not be read. An error here is
    /// informative rather than fatal: "no backup destination is configured" is
    /// exactly what an unconfigured server says, and is the fallback signal
    /// when the status statement is not available.
    pub catalogue: Result<Vec<BackupEntry>, String>,
    /// The named points of the archive; `None` from a server without them.
    pub marks: Option<Vec<BackupMark>>,
}

impl BackupSnapshot {
    /// Whether the server says if objects are sealed before upload (1.2.10).
    /// Without it, an object that is not proves nothing worth a column.
    pub fn reports_sealing(&self) -> bool {
        self.metric("encryption").is_some()
    }

    pub fn mark(&self, name: &str) -> Option<&BackupMark> {
        self.marks.as_ref()?.iter().find(|m| m.name == name)
    }

    fn metric(&self, name: &str) -> Option<&str> {
        self.status
            .iter()
            .find(|s| s.metric == name)
            .map(|s| s.value.trim())
    }

    fn flag(&self, name: &str) -> Option<bool> {
        Some(matches!(self.metric(name)?, "true" | "t" | "on" | "1" | "yes"))
    }

    /// Which of the four screens the backup page should show.
    pub fn state(&self) -> BackupState {
        if self.status_supported {
            if !self.flag("feature_compiled").unwrap_or(true) {
                return BackupState::NotCompiled;
            }
            return match self.flag("configured") {
                Some(true) => BackupState::Configured,
                // A status result that answered but named no `configured` is
                // not a status result. Treated as unknown rather than as a no.
                Some(false) => BackupState::NotConfigured,
                None => self.infer_from_catalogue(),
            };
        }
        self.infer_from_catalogue()
    }

    /// What the catalogue implies when the status statement is unavailable.
    ///
    /// A catalogue that lists objects proves a destination exists, whatever
    /// else the server will or will not say. The engine's refusal names itself,
    /// which is what distinguishes "nothing configured" from "configured and
    /// empty" — and from a third thing, a permission or network failure, which
    /// must not be reported as either.
    fn infer_from_catalogue(&self) -> BackupState {
        match &self.catalogue {
            Ok(_) => BackupState::ConfiguredWithoutStatus,
            Err(e) if e.contains("no backup destination is configured") => {
                BackupState::NotConfigured
            }
            Err(e) => BackupState::Unreadable(e.clone()),
        }
    }
}

/// Which of the four backup screens applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackupState {
    /// The binary has no backup code in it.
    NotCompiled,
    /// It can back up and has not been told where to.
    NotConfigured,
    /// Fully reporting.
    Configured,
    /// Backups exist, but this server predates `SHOW BACKUP STATUS`, so the
    /// health panel has nothing to read. The catalogue and the actions still
    /// work; only the warnings are missing.
    ConfiguredWithoutStatus,
    /// Neither question could be answered — a permission error, a broken
    /// connection, something that is not a state of the backup system.
    Unreadable(String),
}

/// Where a restore should stop.
///
/// The variants are not interchangeable ways of saying the same thing:
/// `Latest` replays everything archived, and each of the other three
/// **deliberately leaves out** every commit after the point it names. The
/// console says so before running one, because "restore" reads to most people
/// as "get my data back" rather than "get my data back as of then".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreTarget {
    Latest,
    Snapshot(String),
    Lsn(u64),
    /// An RFC 3339 instant, as typed. Parsed by the server, which owns the
    /// grammar and the error message for it.
    Time(String),
    /// A backup mark, by name.
    Mark(String),
}

impl RestoreTarget {
    /// Whether this target discards commits that were successfully archived.
    pub fn discards_later_commits(&self) -> bool {
        !matches!(self, RestoreTarget::Latest)
    }

    pub fn label(&self) -> String {
        match self {
            RestoreTarget::Latest => "everything archived".to_string(),
            RestoreTarget::Snapshot(_) => "one snapshot, no log replay past it".to_string(),
            RestoreTarget::Lsn(_) => "through a commit sequence".to_string(),
            RestoreTarget::Time(_) => "through a point in time".to_string(),
            RestoreTarget::Mark(name) => format!("the backup mark \"{}\"", name.trim()),
        }
    }
}

/// Which recovery target a form is offering, without its value — for the
/// selector, which has to name the choices before one is filled in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreKind {
    Latest,
    Snapshot,
    Lsn,
    Time,
    Mark,
}

impl RestoreKind {
    /// What a restore can be asked for; a mark, where the server has them.
    pub fn offered(marks: bool) -> Vec<RestoreKind> {
        let mut kinds = vec![RestoreKind::Latest, RestoreKind::Snapshot, RestoreKind::Lsn, RestoreKind::Time];
        if marks {
            kinds.push(RestoreKind::Mark);
        }
        kinds
    }

    pub fn label(&self) -> &'static str {
        match self {
            RestoreKind::Latest => "Latest",
            RestoreKind::Snapshot => "Snapshot",
            RestoreKind::Lsn => "At commit (LSN)",
            RestoreKind::Time => "At time",
            RestoreKind::Mark => "At a mark",
        }
    }
}

impl std::fmt::Display for RestoreKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// What a finished restore reported.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoreReport {
    pub snapshot_id: String,
    pub target_dir: String,
    pub recovered_to_lsn: String,
    pub files_restored: u64,
    pub bytes_restored: u64,
    pub segments_replayed: u64,
    pub records_applied: u64,
    /// Records the restore deliberately did not apply, because they were past
    /// the recovery target. **This is the count of commits the restored copy
    /// does not have**, and the reason a restore report is shown at all rather
    /// than a "done".
    pub records_discarded: u64,
}

/// A start-up profile (`--profile NAME`, RasterizedDB), from `SHOW PROFILES`:
/// a named set of flags for one way of running the server.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StartupProfile {
    pub name: String,
    pub title: String,
    /// The server was started with it.
    pub active: bool,
    pub summary: String,
    /// What it costs.
    pub tradeoff: String,
    /// `(flag, value, required, why)`. A required setting refuses a flag that
    /// contradicts it; the rest fill only what nothing else gave.
    pub settings: Vec<(String, String, bool, String)>,
}

/// One table's verdict from `rdb_verify_table`, `rdb_verify_database` or
/// `VERIFY BACKUP` (RasterizedDB), which all answer the same columns.
#[derive(Debug, Clone, PartialEq)]
pub struct VerifyRow {
    pub table: String,
    pub rows_decoded: String,
    pub columns: String,
    /// The index check's verdict, in the server's words.
    pub indexes: String,
    /// The row checksums' verdict; "not kept" for a table made without
    /// `--data-checksums`.
    pub checksums: String,
    /// `ok`, or `FAILED: …` with the reasons.
    pub result: String,
}

impl VerifyRow {
    pub fn ok(&self) -> bool {
        self.result.trim().eq_ignore_ascii_case("ok")
    }
}

/// What the last `VERIFY BACKUP` said.
#[derive(Debug, Clone, PartialEq)]
pub struct VerifyBackupReport {
    pub statement: String,
    /// The snapshot that was restored and checked.
    pub snapshot_id: String,
    /// One row per table; empty when the statement failed.
    pub tables: Vec<VerifyRow>,
    /// Why the statement failed, when it did. A failure is the finding: the
    /// server refuses the whole statement when any table fails.
    pub failure: Option<String>,
}

// ---------------------------------------------------------------------------
// Live metrics
// ---------------------------------------------------------------------------

/// Milliseconds with the unit that suits them, for a figure that stands
/// alone.
pub fn timed(ms: f64) -> String {
    if !ms.is_finite() {
        "—".to_string()
    } else if ms >= 1_000.0 {
        format!("{:.1} s", ms / 1_000.0)
    } else if ms >= 100.0 {
        format!("{ms:.0} ms")
    } else if ms >= 1.0 {
        format!("{ms:.2} ms")
    } else {
        format!("{ms:.3} ms")
    }
}

/// How a series' numbers should be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesKind {
    /// A level that goes up and down. Plotted as it arrives.
    Bytes,
    Count,
    /// A counter that only goes up. Plotted as its **per-second change**,
    /// because the counter itself is a straight line with no information in it
    /// — what anyone wants from `xact_commit` is commits per second.
    Rate,
    /// Already a percentage.
    Percent,
    /// A time.
    Millis,
}

impl SeriesKind {
    pub fn format(&self, value: f64) -> String {
        match self {
            SeriesKind::Bytes => bytes(value.max(0.0) as u64),
            SeriesKind::Count => count(value.max(0.0) as u64),
            SeriesKind::Rate => {
                if value >= 100.0 {
                    format!("{}/s", count(value as u64))
                } else if value >= 10.0 {
                    format!("{:.1}/s", value)
                } else {
                    format!("{:.2}/s", value)
                }
            }
            SeriesKind::Percent => format!("{:.1}%", value),
            SeriesKind::Millis => timed(value),
        }
    }
}

/// What a sample adds to the server's statistics.
pub const STATEMENTS: &str = "studio_statements";
pub const STATEMENT_MS: &str = "studio_statement_ms";
pub const STATEMENT_MEAN_MS: &str = "studio_statement_mean_ms";
pub const STATEMENT_ERRORS: &str = "studio_statement_errors";
pub const SESSIONS_WORKING: &str = "studio_sessions_working";
pub const TRANSACTIONS_OPEN: &str = "studio_transactions_open";

/// The statement counters of a sample, out of every shape's totals.
pub fn statement_counters(shapes: &[&StatementShape]) -> Vec<Stat> {
    let stat = |metric: &str, value: f64| Stat {
        metric: metric.to_string(),
        value: value.to_string(),
        detail: String::new(),
    };
    vec![
        stat(STATEMENTS, shapes.iter().map(|s| s.calls as f64).sum()),
        stat(STATEMENT_MS, shapes.iter().map(|s| s.total_ms).sum()),
        stat(STATEMENT_ERRORS, shapes.iter().map(|s| s.errors.unwrap_or(0) as f64).sum()),
    ]
}

/// One chart on the dashboard.
///
/// `metric` is the name the stats result uses. A series whose metric the server
/// does not report simply does not appear — which is how one catalogue serves
/// both dialects without either having to know about the other's counters.
pub struct SeriesSpec {
    pub label: &'static str,
    pub metric: &'static str,
    pub kind: SeriesKind,
    pub help: &'static str,
}

/// Every series the dashboard knows how to draw, in the order it draws them.
///
/// Deliberately a fixed list rather than "chart every numeric metric": most
/// metrics are constants — `batch_size`, `wal_checkpoint_bytes` — and a wall of
/// flat lines is worse than six moving ones. Each entry here is something that
/// actually changes while a database is being used.
pub const SERIES: &[SeriesSpec] = &[
    // Whether the server is busy, and whether it is failing: from SHOW QUERY
    // STATS and the session list, read with each sample.
    SeriesSpec {
        label: "STATEMENTS",
        metric: STATEMENTS,
        kind: SeriesKind::Rate,
        help: "answered per second, without this console's own",
    },
    SeriesSpec {
        label: "MEAN TIME",
        metric: STATEMENT_MEAN_MS,
        kind: SeriesKind::Millis,
        help: "of a statement, over the last sample",
    },
    SeriesSpec {
        label: "ERRORS",
        metric: STATEMENT_ERRORS,
        kind: SeriesKind::Rate,
        help: "statements refused per second",
    },
    SeriesSpec {
        label: "WORKING SESSIONS",
        metric: SESSIONS_WORKING,
        kind: SeriesKind::Count,
        help: "running a statement now",
    },
    SeriesSpec {
        label: "OPEN TRANSACTIONS",
        metric: TRANSACTIONS_OPEN,
        kind: SeriesKind::Count,
        help: "sessions inside a transaction",
    },
    SeriesSpec {
        label: "TOTAL SIZE",
        metric: "total_bytes",
        kind: SeriesKind::Bytes,
        help: "everything this database occupies",
    },
    SeriesSpec {
        label: "ROW SLOTS",
        metric: "row_slots",
        kind: SeriesKind::Count,
        help: "an upper bound on live rows",
    },
    SeriesSpec {
        label: "RECLAIMABLE",
        metric: "reclaimable_bytes",
        kind: SeriesKind::Bytes,
        help: "dead space a VACUUM would return",
    },
    SeriesSpec {
        label: "DATA",
        metric: "data_bytes",
        kind: SeriesKind::Bytes,
        help: "row data, without indexes",
    },
    SeriesSpec {
        label: "INDEX",
        metric: "index_bytes",
        kind: SeriesKind::Bytes,
        help: "what the indexes cost",
    },
    // RasterizedDB: the transaction id is a counter, so its slope is the
    // transaction rate.
    SeriesSpec {
        label: "TRANSACTIONS",
        metric: "next_transaction_id",
        kind: SeriesKind::Rate,
        help: "transactions started per second",
    },
    SeriesSpec {
        label: "CACHE HITS",
        metric: "query_cache_hits",
        kind: SeriesKind::Rate,
        help: "queries served from a known offset, per second",
    },
    SeriesSpec {
        label: "CACHE MISSES",
        metric: "query_cache_misses",
        kind: SeriesKind::Rate,
        help: "queries that had to scan, per second",
    },
    // PostgreSQL.
    SeriesSpec {
        label: "COMMITS",
        metric: "query_commits",
        kind: SeriesKind::Rate,
        help: "transactions committed per second",
    },
    SeriesSpec {
        label: "ROLLBACKS",
        metric: "query_rollbacks",
        kind: SeriesKind::Rate,
        help: "transactions rolled back per second",
    },
    SeriesSpec {
        label: "TUPLES RETURNED",
        metric: "query_tuples_returned",
        kind: SeriesKind::Rate,
        help: "rows handed to clients per second",
    },
    SeriesSpec {
        label: "BUFFER HIT RATIO",
        metric: "cache_hit_ratio",
        kind: SeriesKind::Percent,
        help: "block reads served from shared buffers",
    },
    SeriesSpec {
        label: "BACKENDS",
        metric: "connection_backends",
        kind: SeriesKind::Count,
        help: "sessions attached to this database",
    },
];

/// How many samples a series keeps.
///
/// At the two-second default that is twenty minutes of history, which is long
/// enough to see a vacuum run or a load test start and short enough that the
/// whole thing is a few kilobytes.
pub const HISTORY: usize = 600;

/// The samples taken so far, and what is needed to turn a counter into a rate.
#[derive(Debug, Default)]
pub struct Metrics {
    /// Plotted values, oldest first, one entry per metric name.
    pub series: BTreeMap<String, VecDeque<f64>>,
    /// The last raw counter reading, for the next rate.
    previous: BTreeMap<String, f64>,
    /// Samples taken, which is what tells the charts whether a rate series is
    /// simply waiting for its second reading rather than reporting zero.
    pub samples: u64,
}

impl Metrics {
    /// Folds one reading of the whole stats result into the history.
    ///
    /// `interval` is how long since the previous sample, in seconds; a rate is
    /// meaningless without it, and using the *configured* interval rather than
    /// the measured one would report a spike every time a slow query delayed a
    /// tick.
    pub fn sample(&mut self, stats: &[Stat], interval: f64) {
        let counter = |name: &str| stats.iter().find(|s| s.metric == name)?.value.trim().parse::<f64>().ok();
        let spent = counter(STATEMENT_MS).map(|now| (now, self.previous.insert(STATEMENT_MS.to_string(), now)));
        let calls = counter(STATEMENTS).map(|now| (now, self.previous.get(STATEMENTS).copied()));
        // A second in which nothing ran has no mean time.
        if let (Some((ms, Some(ms_before))), Some((calls, Some(calls_before)))) = (spent, calls)
            && calls > calls_before
            && ms >= ms_before
        {
            let points = self.series.entry(STATEMENT_MEAN_MS.to_string()).or_default();
            points.push_back((ms - ms_before) / (calls - calls_before));
            while points.len() > HISTORY {
                points.pop_front();
            }
        }
        for spec in SERIES {
            let Some(stat) = stats.iter().find(|s| s.metric == spec.metric) else {
                continue;
            };
            let Ok(raw) = stat.value.trim().parse::<f64>() else {
                continue;
            };

            let value = match spec.kind {
                SeriesKind::Rate => {
                    let previous = self.previous.insert(spec.metric.to_string(), raw);
                    match previous {
                        // The first reading of a counter establishes the
                        // baseline and plots nothing: there is no earlier
                        // reading to subtract, and plotting the counter itself
                        // would put one enormous point at the head of the
                        // series and flatten everything after it.
                        None => continue,
                        // A counter that went backwards means the server
                        // restarted or the statistics were reset. Zero is the
                        // truthful reading for that interval; a negative rate
                        // is not a thing.
                        Some(before) if raw < before => 0.0,
                        Some(before) if interval > 0.0 => (raw - before) / interval,
                        Some(_) => 0.0,
                    }
                }
                _ => raw,
            };

            let points = self.series.entry(spec.metric.to_string()).or_default();
            points.push_back(value);
            while points.len() > HISTORY {
                points.pop_front();
            }
        }
        self.samples += 1;
    }

    pub fn points(&self, metric: &str) -> Option<&VecDeque<f64>> {
        self.series.get(metric).filter(|points| !points.is_empty())
    }

    pub fn clear(&mut self) {
        self.series.clear();
        self.previous.clear();
        self.samples = 0;
    }
}

// ---------------------------------------------------------------------------
// Branches
// ---------------------------------------------------------------------------

/// One row of `SHOW BRANCHES`.
#[derive(Debug, Clone, PartialEq)]
pub struct BranchInfo {
    pub name: String,
    pub parent: String,
    /// Whether the parent still exists under its name: a branch outlives it.
    pub parent_exists: bool,
    /// `now`, or the past point it was restored to.
    pub point: String,
    pub parent_lsn: u64,
    /// `reflink`, `copy`, `mixed`, `restore` or `promote`.
    pub method: String,
    pub created_at: String,
    /// Empty when it has never been merged.
    pub merged_at: String,
    pub size: u64,
    /// 0 when it keeps no merge base, and so cannot be merged.
    pub base: u64,
    pub sessions: u64,
    /// Branches between it and its tree's root: 1 for a branch of an
    /// ordinary database. 0 from a server that predates the column.
    pub depth: u64,
    /// Its ancestry, root first: `prod/dev/feature`.
    pub path: String,
    /// Branches made from it.
    pub children: u64,
    /// Branches it was re-parented through when they were dropped.
    pub via: String,
}

impl BranchInfo {
    pub fn mergeable(&self) -> bool {
        self.base > 0 && self.parent_exists
    }
}

/// One row of `SHOW BRANCH DIFF` (and of a `MERGE BRANCH`'s answer).
#[derive(Debug, Clone, PartialEq)]
pub struct BranchDiffRow {
    pub table: String,
    /// `schema` or `data`.
    pub change: String,
    pub inserts: u64,
    pub updates: u64,
    pub deletes: u64,
    pub conflicts: u64,
    pub detail: String,
}

/// Everything the branches page reads.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct BranchesSnapshot {
    /// Whether the server understood `SHOW BRANCHES` at all.
    pub supported: bool,
    pub branches: Vec<BranchInfo>,
}

/// Where a new branch is taken from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BranchPointKind {
    #[default]
    Now,
    Timestamp,
    Lsn,
    Snapshot,
}

impl BranchPointKind {
    pub const ALL: [BranchPointKind; 4] = [
        BranchPointKind::Now,
        BranchPointKind::Timestamp,
        BranchPointKind::Lsn,
        BranchPointKind::Snapshot,
    ];

    pub fn label(self) -> &'static str {
        match self {
            BranchPointKind::Now => "NOW",
            BranchPointKind::Timestamp => "TIMESTAMP",
            BranchPointKind::Lsn => "LSN",
            BranchPointKind::Snapshot => "SNAPSHOT",
        }
    }
}

/// What a merge does with a row both sides changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MergePolicy {
    #[default]
    Fail,
    BranchWins,
    ParentWins,
}

impl MergePolicy {
    pub const ALL: [MergePolicy; 3] = [MergePolicy::Fail, MergePolicy::BranchWins, MergePolicy::ParentWins];

    pub fn label(self) -> &'static str {
        match self {
            MergePolicy::Fail => "FAIL",
            MergePolicy::BranchWins => "BRANCH WINS",
            MergePolicy::ParentWins => "PARENT WINS",
        }
    }
}

/// The new-branch form.
#[derive(Debug, Clone, PartialEq)]
pub struct BranchForm {
    pub name: String,
    /// Empty: the database this console is connected to.
    pub source: String,
    pub point: BranchPointKind,
    /// The timestamp, LSN or snapshot id the point needs.
    pub value: String,
    pub keep_base: bool,
}

impl Default for BranchForm {
    fn default() -> Self {
        Self {
            name: String::new(),
            source: String::new(),
            point: BranchPointKind::Now,
            value: String::new(),
            keep_base: true,
        }
    }
}

// ---------------------------------------------------------------------------
// Broker
// ---------------------------------------------------------------------------

/// One row of `BROKER SHOW TOPICS` (queues are topics too, `queue` set).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerTopic {
    pub name: String,
    pub partitions: u64,
    pub durability: String,
    pub queue: bool,
    pub messages: u64,
    pub bytes: u64,
    /// 0: kept until a size retention or forever.
    pub retention_ms: u64,
}

/// One row of `BROKER SHOW QUEUES`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerQueue {
    pub name: String,
    pub messages: u64,
    pub ready: u64,
    pub unacked: u64,
    pub consumers: u64,
}

/// One row of `BROKER SHOW SUBSCRIPTIONS`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerSubscription {
    pub topic: String,
    pub name: String,
    pub mode: String,
    pub members: u64,
    pub backlog: u64,
    pub inflight: u64,
    pub delivered: u64,
    pub acked: u64,
    pub dead: u64,
}

/// One row of `BROKER SHOW EXCHANGES`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerExchange {
    pub name: String,
    pub kind: String,
    pub durable: bool,
    pub bindings: u64,
}

/// One row of `BROKER SHOW BINDINGS`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerBinding {
    pub exchange: String,
    pub topic: String,
    pub key: String,
}

/// Everything the broker page reads.
#[derive(Debug, Clone, Default)]
pub struct BrokerSnapshot {
    /// Whether the server answered `BROKER SHOW TOPICS` at all: a server
    /// without the broker (or a PostgreSQL one) refuses it.
    pub supported: bool,
    /// Why it was refused, shown on the page.
    pub refusal: String,
    pub topics: Vec<BrokerTopic>,
    pub queues: Vec<BrokerQueue>,
    pub subscriptions: Vec<BrokerSubscription>,
    pub exchanges: Vec<BrokerExchange>,
    pub bindings: Vec<BrokerBinding>,
    /// `BROKER SHOW GRANTS`; empty on a server without broker permissions.
    pub grants: Vec<BrokerGrant>,
    /// Whether `SELECT … FROM broker_read(…)` answers, which came in 1.2.10
    /// with publishing at a transaction's commit. `None` until there is a
    /// topic to ask about.
    pub selects: Option<bool>,
}

/// What the create form makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BrokerCreateKind {
    #[default]
    Topic,
    Queue,
    Exchange,
    Subscription,
    Binding,
}

impl BrokerCreateKind {
    pub const ALL: [BrokerCreateKind; 5] = [
        BrokerCreateKind::Topic,
        BrokerCreateKind::Queue,
        BrokerCreateKind::Exchange,
        BrokerCreateKind::Subscription,
        BrokerCreateKind::Binding,
    ];

    pub fn label(self) -> &'static str {
        match self {
            BrokerCreateKind::Topic => "TOPIC",
            BrokerCreateKind::Queue => "QUEUE",
            BrokerCreateKind::Exchange => "EXCHANGE",
            BrokerCreateKind::Subscription => "SUBSCRIPTION",
            BrokerCreateKind::Binding => "BINDING",
        }
    }
}

/// The create form. Empty fields are left out of the statement, so the
/// server's defaults apply.
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerForm {
    pub kind: BrokerCreateKind,
    /// The topic, queue, exchange or subscription name; a binding's exchange.
    pub name: String,
    /// A topic's partition count.
    pub partitions: String,
    /// `sync`, `async` or `memory` (topic, queue).
    pub durability: String,
    /// A topic's retention (`7d`, `12h`) or a queue's message TTL.
    pub retention: String,
    /// A topic's retention by size (`10GB`).
    pub retention_bytes: String,
    /// Queue, subscription: redeliveries before the dead letter.
    pub max_deliveries: String,
    /// Queue, subscription: where a message goes after `max_deliveries`.
    pub dead_letter: String,
    /// Queue, subscription: how long a delivery waits for its ack (`30s`).
    pub ack_timeout: String,
    /// An exchange's type: direct, fanout, topic or headers.
    pub exchange_type: String,
    /// A subscription's topic; a binding's topic or queue.
    pub target: String,
    /// A subscription's mode: ordered or shared.
    pub mode: String,
    /// A subscription's start: EARLIEST, LATEST or an offset.
    pub from: String,
    /// A binding's key.
    pub key: String,
}

impl Default for BrokerForm {
    fn default() -> Self {
        Self {
            kind: BrokerCreateKind::Topic,
            name: String::new(),
            partitions: String::new(),
            durability: String::new(),
            retention: String::new(),
            retention_bytes: String::new(),
            max_deliveries: String::new(),
            dead_letter: String::new(),
            ack_timeout: String::new(),
            exchange_type: "direct".to_string(),
            target: String::new(),
            mode: "shared".to_string(),
            from: String::new(),
            key: String::new(),
        }
    }
}

/// The publish form: to a topic or queue, or through an exchange with a
/// routing key.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerPublishForm {
    /// A topic or queue; with `routing_key` set, an exchange.
    pub target: String,
    pub via_exchange: bool,
    pub routing_key: String,
    pub value: String,
    /// The record's key (topics: picks the partition).
    pub key: String,
    pub header_name: String,
    pub header_value: String,
}

/// What the message panel shows: a topic's records, a queue's popped
/// messages, or a topic's partitions.
#[derive(Debug, Clone)]
pub struct BrokerBrowse {
    pub title: String,
    pub statement: String,
    /// `None` while it loads.
    pub result: Option<Result<Grid, String>>,
}

/// The read controls of the message panel.
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerReadForm {
    /// Empty: every partition.
    pub partition: String,
    /// EARLIEST, LATEST, or an offset.
    pub from: String,
    pub limit: String,
}

impl Default for BrokerReadForm {
    fn default() -> Self {
        Self { partition: String::new(), from: "EARLIEST".to_string(), limit: "100".to_string() }
    }
}

/// One row of `BROKER SHOW GRANTS`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerGrant {
    /// `topic`, `queue` or `exchange`.
    pub object_type: String,
    pub object: String,
    pub owner: String,
    /// A role, or `PUBLIC`.
    pub grantee: String,
    /// `OWNER` for the owner's own row, else PRODUCE, CONSUME, PUBLISH or BIND.
    pub privilege: String,
    pub grantor: String,
    pub grantable: bool,
}

/// What a grant, a revoke or an owner change is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BrokerObjectKind {
    #[default]
    Topic,
    Queue,
    Exchange,
}

impl BrokerObjectKind {
    pub const ALL: [BrokerObjectKind; 3] = [BrokerObjectKind::Topic, BrokerObjectKind::Queue, BrokerObjectKind::Exchange];

    pub fn label(self) -> &'static str {
        match self {
            BrokerObjectKind::Topic => "TOPIC",
            BrokerObjectKind::Queue => "QUEUE",
            BrokerObjectKind::Exchange => "EXCHANGE",
        }
    }

    /// The two privileges it takes: PRODUCE/CONSUME, or PUBLISH/BIND.
    pub fn privileges(self) -> [&'static str; 2] {
        match self {
            BrokerObjectKind::Exchange => ["PUBLISH", "BIND"],
            _ => ["PRODUCE", "CONSUME"],
        }
    }
}

/// The permissions form: a grant or revoke of up to two privileges to one
/// role, and an owner change.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct BrokerPermForm {
    pub kind: BrokerObjectKind,
    /// Empty: every one of the kind (`ON ALL TOPICS`).
    pub object: String,
    /// A role, or PUBLIC.
    pub grantee: String,
    /// The kind's first and second privilege (`privileges()`).
    pub first: bool,
    pub second: bool,
    /// The new owner for ALTER … OWNER TO.
    pub owner: String,
}

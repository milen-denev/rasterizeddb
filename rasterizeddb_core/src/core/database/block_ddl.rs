//! DDL that rolls back with its block (2026-11-09, phase 1).
//!
//! PostgreSQL's DDL is transactional, and every migration runner leans on it:
//! a migration is one `BEGIN … COMMIT`, so one that fails part-way leaves the
//! schema as it found it. Here a block's `CREATE TABLE` or `ALTER TABLE` was
//! applied at once and stayed through a `ROLLBACK`, and the retry then failed
//! on "already exists" over half a migration (`ddl_in_transactions`).
//!
//! Now, before such a statement runs in a block, the tables it changes are
//! copied aside (every file, the rewrite machinery's own copy,
//! `rewrite::copy_files_between`) under a reserved name, and an **intent**
//! naming the block's transaction is written beside the catalogue. A table
//! the statement creates gets an intent of its own and no copy. Then:
//!
//! - **COMMIT** (once durable): intents removed, copies discarded.
//! - **ROLLBACK**, an error that ends the block, a dropped connection: in
//!   reverse order, each copy put back over its table (the instance retired
//!   and reopened, `Database::reload_with`) and each created table dropped.
//! - **ROLLBACK TO SAVEPOINT**: the same, for the steps registered since the
//!   savepoint was set (`Savepoint::ddl_steps` in pgwire). A step that cannot
//!   be undone stays registered and leaves the block failed, so it cannot
//!   commit over the change.
//! - **A crash** with intents left: at the next open, before any table opens,
//!   the intents of a transaction that did not commit are undone the same
//!   way, and those of one that did are discarded.
//!
//! The block keeps the ACCESS EXCLUSIVE such a statement took until it ends,
//! as PostgreSQL does, rather than handing it back at the statement's end
//! (`executor::BlockDdl`): a change that may yet be undone must not be read
//! or written over by anyone else.
//!
//! Covered: `CREATE TABLE` (also `AS` a query, and `PARTITION BY`), `ALTER
//! TABLE` (and the table an `ALTER … REFERENCES` names), and `CREATE [UNIQUE]
//! INDEX` / `DROP INDEX` (2026-11-12), on plain tables on any backend and on
//! partitioned ones. What is held aside is what the statement can change
//! ([`FileSet`]): every file for an ALTER of a plain table, which may
//! rewrite its rows; the schema files for an index, which only declares; and
//! for a partitioned table always its shell's schema files, `__pt_<uid>_
//! schema*`, since its DDL changes nothing else (`partitioned_ddl.rs`). A
//! key/value store's objects are copied through a seed that refuses an
//! unreachable store rather than copy its empty stand-in. A table that does
//! not outlive the process is copied in memory and has no crash intent.
//!
//! `DROP TABLE` is not copied: it is **deferred** (2026-11-11,
//! `Undo::DropAtCommit`, `pgwire::deferred_drops`), whatever kind of table it
//! names. It is checked and takes its ACCESS EXCLUSIVE when issued, and runs
//! as the block's last statement once its commit is durable (2026-11-12;
//! before the commit, a failure to make the commit durable left the table
//! dropped by a block that rolled back). Its intent names the table by its
//! incarnation, so the next open finishes a committed drop a crash cut
//! short, and only of that table.
//!
//! `ALTER TABLE … RENAME TO` (2026-11-12) holds aside the schema files its
//! fixups rewrite (the table's own, and those of every table whose foreign
//! key names it) and is undone by renaming back (`Undo::Renamed`). A `CREATE
//! TABLE` of a name the block dropped sets the dropped table aside under a
//! hidden name ([`ASIDE_PREFIX`], [`set_aside`]) instead of running the drop,
//! which then drops the hidden name at the commit; a ROLLBACK renames it
//! back with its rows. After a crash, a transaction that renamed a table and
//! did not commit is undone whole once the database is open
//! ([`Recovered::Undo`]): the files it held aside sit under names only the
//! rename back restores.
//!
//! An ALTER that rewrites a partitioned table's rows into a new uid
//! (2026-11-12, `Undo::Swapped`) keeps the old uid's files until the block
//! ends: a ROLLBACK moves the catalogue row back and reopens the old table,
//! a COMMIT deletes the old uid. After a crash, an uncommitted move is put
//! back at the open before the startup reaper runs, since the reaper deletes
//! whichever uid the catalogue does not name. A conversion to a partitioned
//! table and a reshape are refused in a block (25001, pgwire): both are this
//! engine's own and move every row. Role statements are the block's
//! writes to the role catalogue (`auth::execute_role_statement_in`), and
//! `CREATE`/`DROP DATABASE` are refused in a block (25001), as in
//! PostgreSQL.

use std::io;
use std::path::{Path, PathBuf};

use log::{error, info, warn};

use super::rewrite::FileSet;
use super::{Database, RENAMED_SUFFIXES, copy_files_between, discard_files_in};
use crate::core::mvcc::TxId;
use crate::core::mvcc::transaction::ForgetPause;
use crate::core::row::schema::TableSchema;
use crate::core::storage_providers::traits::StorageIO;

/// Whether `name`, held among the tables that are not open, is no table but
/// the files a later start puts back over one: a block's copy, a rewrite's
/// backup, the files a partitioned table had. Nobody may drop them.
pub(crate) fn is_kept_aside(name: &str) -> bool {
    [COPY_PREFIX, super::rewrite::BACKUP_PREFIX, super::PARTITION_FILE_PREFIX].iter().any(|prefix| name.starts_with(prefix))
}

const INTENT_PREFIX: &str = "__txddl_";
const INTENT_EXTENSION: &str = "intent";
/// Copies of a block's tables are named `__txb_<tx>_<seq>_<table>`.
pub(crate) const COPY_PREFIX: &str = "__txb_";

/// One undo step of a block's DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Undo {
    /// Put `copy`'s files back over `table`'s: those of `set` under the stem
    /// `stem`, which is the table's name for a plain table and its shell's
    /// `__pt_<uid>` for a partitioned one (whose DDL changes only the shell's
    /// schema files, `partitioned_ddl.rs`).
    Restore { table: String, copy: String, set: FileSet, stem: String },
    /// Drop `table`: the block created it.
    Drop { table: String },
    /// A `DROP TABLE` the block ran, deferred to its commit (`sql`, the
    /// single-table drop): nothing to undo, the table was never touched. It
    /// runs once the commit is durable; its intent, naming the table by its
    /// `incarnation` (0 for one that has none), lets the next open finish a
    /// committed drop a crash cut short, and only of that table, never one
    /// created under the name since.
    DropAtCommit { table: String, sql: String, incarnation: u128 },
    /// The block renamed `from` to `to`: an `ALTER TABLE … RENAME TO`, or a
    /// dropped table set aside under a hidden name so a `CREATE TABLE` of its
    /// name could run ([`set_aside`]). Undone by renaming it back; the
    /// schema files the rename's fixups rewrote are held aside by the steps
    /// registered before it, which run after it in an undo.
    Renamed { from: String, to: String },
    /// The block rewrote partitioned table `table`'s rows into a new uid
    /// (phase 6 P8, `rewrite_partitioned`): its catalogue row moved from
    /// `old_uid` to `new_uid`, and the old uid's files kept. Undone by
    /// moving the row back, reopening the old table and deleting the new
    /// uid's files; at the commit, the old uid's files are deleted instead
    /// (2026-11-12; deleted at once before, so a ROLLBACK left the rewrite).
    Swapped { table: String, old_uid: u64, new_uid: u64 },
}

/// What a [`Undo::Swapped`] step holds in memory until its block ends: the
/// old table's instance, whose map log the commit closes, and a pause on
/// forgetting. The old uid's partitions are not registered while the block
/// runs, so nothing settles the stamps in them; a forget passing an aborted
/// transaction they hold would make its rows read as committed once a
/// ROLLBACK reopens them.
pub(crate) struct SwapHold {
    pub(crate) old: rclite::Arc<crate::core::partition::table::PartitionedTable>,
    pub(crate) _pause: crate::core::mvcc::transaction::ForgetPause,
}

impl std::fmt::Debug for SwapHold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SwapHold({:016x})", self.old.uid())
    }
}

/// The renames of blocks whose undo is running, by the database and the
/// block, as [`renames`] has them: their steps are out of the block by then.
static UNDOING: parking_lot::Mutex<Vec<(u64, TxId, String, String)>> = parking_lot::Mutex::new(Vec::new());

/// Keeps a block's renames in [`UNDOING`] until its undo is over.
struct Undoing(u64, TxId);

impl Drop for Undoing {
    fn drop(&mut self) {
        UNDOING.lock().retain(|(database, root, ..)| (*database, *root) != (self.0, self.1));
    }
}

/// What `steps` renamed: the name before, and the one it ended with.
fn renames(steps: &[Step]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for step in steps {
        let Undo::Renamed { from, to } = &step.undo else { continue };
        out.iter_mut().filter(|(_, last)| last == from).for_each(|(_, last)| last.clone_from(to));
        out.push((from.clone(), to.clone()));
    }
    out
}

/// The hidden name a dropped table is set aside under when the block
/// creates a table of its name: `__txd_<tx>_<seq>`, which the catalogue views
/// do not list (a `__` name is the engine's own).
pub(crate) const ASIDE_PREFIX: &str = "__txd_";

tokio::task_local! {
    /// The temporary tables of the session whose `DROP INDEX` runs.
    static OWN_TEMPORARIES: Vec<String>;
}

/// Runs a session's `DROP INDEX`, whose temporary tables are `own`: an index
/// it names is one of theirs before another table's
/// ([`Database::index_table`]).
pub(crate) async fn with_own_temporaries<F: std::future::Future>(own: Vec<String>, run: F) -> F::Output {
    OWN_TEMPORARIES.scope(own, run).await
}

/// Which table's index a `DROP INDEX` drops ([`Database::index_drop`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum IndexDrop {
    /// No temporary table's. With the text the other members run, when that
    /// is not the statement as written.
    Written(Option<String>),
    /// Temporary table `table`'s; `sent` names the table before the index.
    OfTemporary { table: String, sent: String },
    /// A member's statement of a temporary table that has no such index here.
    NotHere,
}

/// Whether `table` is a session's temporary table, or a statement's.
pub(crate) fn is_temporary(table: &str) -> bool {
    table.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
}

/// Whether `schema` has an index `name` that a `DROP INDEX` takes.
fn declares_index(schema: &TableSchema, name: &str) -> bool {
    schema.secondary_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(name))
        || schema.path_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(name))
        || schema.unique_keys.iter().any(|k| !k.is_deleted && k.is_index() && k.name.eq_ignore_ascii_case(name))
}

/// A deferred drop taken out of its block to run ([`Database::block_drops_take`]).
pub(crate) struct TakenDrop {
    pub(crate) table: String,
    pub(crate) sql: String,
    /// The drop is this node's alone, as the statement that asked for it.
    pub(crate) local: bool,
    intent: Option<PathBuf>,
}

impl TakenDrop {
    /// The drop ran: its intent goes. Kept when it cannot be removed, which
    /// the next open reads as a committed drop of a table no longer there.
    pub(crate) fn done(self) {
        if let Some(path) = &self.intent
            && let Err(e) = super::rewrite::remove_intent(path)
        {
            warn!("Could not remove a finished drop's intent {}: {}", path.display(), e);
        }
    }
}

/// A registered step and its intent file (none in memory). `seq` numbers it
/// within its block, for its intent's and its copy's names: one past the
/// highest still registered, never the list's length, since steps leave
/// from the middle (a deferred drop run, a moved table's copies) and a
/// length would hand a live step's number, and intent file, to the next.
#[derive(Debug, Clone)]
pub(crate) struct Step {
    undo: Undo,
    intent: Option<PathBuf>,
    seq: u32,
    /// A [`Undo::Swapped`] step's hold, while its block runs (none after a
    /// crash, when the old table opens from the catalogue).
    hold: Option<std::sync::Arc<SwapHold>>,
    /// While a copy of the table's rows is held aside ([`Undo::Restore`]),
    /// nothing is forgotten: no sweep looks at the copy, and an aborted
    /// transaction's stamps in it would read as a committed one's once a
    /// ROLLBACK puts it back.
    _pause: Option<std::sync::Arc<ForgetPause>>,
    /// Registered by a statement that is this node's alone
    /// (`Replication::local_only`): a deferred drop then runs as one too,
    /// its table being on no peer.
    local: bool,
    /// The mark a column-only table's layout had before a statement under
    /// this step changed it (`columnar::store::note_relaid`), under the key
    /// `relaid_key` gives: put back when the step is undone.
    #[cfg(feature = "columnar")]
    relaid: Option<(String, Option<TxId>)>,
    /// The statement dropped a column, or gave one a type that does not keep
    /// its values ([`Database::block_loses_values`]), or a default followed a
    /// renamed sequence.
    loses: bool,
}

/// Whether a column of `field`'s type keeps every value it holds when it
/// becomes `written`, the `TYPE` clause after its keyword: what the new type
/// cannot hold is an error there, not a shorter value.
fn keeps_values(field: &crate::core::row::schema::SchemaField, written: &str) -> bool {
    use crate::core::db_type::DbType;
    let integer = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 | DbType::U128
        )
    };
    let words: Vec<&str> = written.split_whitespace().collect();
    if words.iter().any(|w| w.eq_ignore_ascii_case("USING")) {
        return false;
    }
    let Ok((to, _)) = crate::core::rql::lexer_alter::parse_column_type(&words) else { return false };
    match &to {
        // `character(n)` alone cuts trailing spaces.
        DbType::STRING => ["TEXT", "VARCHAR", "CHARACTER VARYING"]
            .iter()
            .any(|t| written.trim_start().get(..t.len()).is_some_and(|w| w.eq_ignore_ascii_case(t))),
        to if integer(to) => integer(&field.db_type),
        DbType::DECIMAL => match crate::core::rql::type_modifier::parse_numeric_modifier(written) {
            Some(Ok((_, scale))) => {
                integer(&field.db_type)
                    || (field.db_type == DbType::DECIMAL && field.scale.is_some_and(|held| u32::from(scale) >= held))
            }
            Some(Err(_)) => false,
            None => {
                integer(&field.db_type)
                    || (field.db_type == DbType::DECIMAL
                        && field.scale.unwrap_or_default() <= crate::core::value_codec::DECIMAL_SCALE)
            }
        },
        _ => false,
    }
}

pub(super) fn intent_path(root: &str, tx: TxId, seq: u32) -> PathBuf {
    Path::new(root).join(format!("{INTENT_PREFIX}{tx:020}_{seq:06}.{INTENT_EXTENSION}"))
}

/// `tx`, then the step, then a checksum; anything else does not parse. A
/// whole plain table's restore keeps the three-field form the first
/// version wrote, so either binary reads the other's intents.
pub(super) fn encode(tx: TxId, undo: &Undo) -> String {
    let body = match undo {
        Undo::Restore { table, copy, set: FileSet::Whole, stem } if stem == table => {
            format!("{tx}\nrestore\t{table}\t{copy}")
        }
        Undo::Restore { table, copy, set, stem } => format!("{tx}\nrestore\t{table}\t{copy}\t{}\t{stem}", set.tag()),
        Undo::Drop { table } => format!("{tx}\ndrop\t{table}"),
        Undo::DropAtCommit { table, incarnation, .. } => format!("{tx}\ndropcommit\t{table}\t{incarnation:032x}"),
        Undo::Renamed { from, to } => format!("{tx}\nrenamed\t{from}\t{to}"),
        Undo::Swapped { table, old_uid, new_uid } => format!("{tx}\nswapped\t{table}\t{old_uid:016x}\t{new_uid:016x}"),
    };
    format!("{body}\n{:016x}\n", crate::core::wal::file_id_for_name(&body))
}

fn decode(text: &str) -> Option<(TxId, Undo)> {
    let text = text.strip_suffix('\n')?;
    let (body, sum) = text.rsplit_once('\n')?;
    if sum != format!("{:016x}", crate::core::wal::file_id_for_name(body)) {
        return None;
    }
    let (tx, step) = body.split_once('\n')?;
    let tx: TxId = tx.parse().ok()?;
    let parts: Vec<&str> = step.split('\t').collect();
    let undo = match parts.as_slice() {
        ["restore", table, copy] if copy.starts_with(COPY_PREFIX) && !table.is_empty() => Undo::Restore {
            table: table.to_string(),
            copy: copy.to_string(),
            set: FileSet::Whole,
            stem: table.to_string(),
        },
        ["restore", table, copy, set, stem] if copy.starts_with(COPY_PREFIX) && !table.is_empty() && !stem.is_empty() => {
            Undo::Restore {
                table: table.to_string(),
                copy: copy.to_string(),
                set: FileSet::from_tag(set)?,
                stem: stem.to_string(),
            }
        }
        ["drop", table] if !table.is_empty() => Undo::Drop { table: table.to_string() },
        ["dropcommit", table, incarnation] if !table.is_empty() && incarnation.len() == 32 => Undo::DropAtCommit {
            table: table.to_string(),
            sql: format!("DROP TABLE {}", crate::core::rql::ctas::quote_ident(table)),
            incarnation: u128::from_str_radix(incarnation, 16).ok()?,
        },
        ["renamed", from, to] if !from.is_empty() && !to.is_empty() => {
            Undo::Renamed { from: from.to_string(), to: to.to_string() }
        }
        ["swapped", table, old_uid, new_uid] if !table.is_empty() && old_uid.len() == 16 && new_uid.len() == 16 => {
            Undo::Swapped {
                table: table.to_string(),
                old_uid: u64::from_str_radix(old_uid, 16).ok()?,
                new_uid: u64::from_str_radix(new_uid, 16).ok()?,
            }
        }
        _ => return None,
    };
    Some((tx, undo))
}

/// `ALTER TABLE [IF EXISTS] [ONLY] from RENAME TO to`, as `(from, to)` with
/// each name unquoted; `None` for any other statement (a column's or a
/// constraint's rename included).
pub(crate) fn rename_target(sql: &str) -> Option<(String, String)> {
    if !crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "ALTER") {
        return None;
    }
    let words: Vec<&str> = sql.trim().trim_end_matches(';').split_whitespace().collect();
    let upper = |i: usize| words.get(i).map(|w| w.to_ascii_uppercase()).unwrap_or_default();
    if upper(0) != "ALTER" || upper(1) != "TABLE" {
        return None;
    }
    let mut i = 2;
    if upper(i) == "IF" && upper(i + 1) == "EXISTS" {
        i += 2;
    }
    if upper(i) == "ONLY" {
        i += 1;
    }
    if upper(i + 1) != "RENAME" || upper(i + 2) != "TO" || words.len() != i + 4 {
        return None;
    }
    let unquote = |raw: &str| -> Option<String> {
        let name = crate::core::sql_scan::bare_name(raw);
        (!name.is_empty()).then_some(name)
    };
    Some((unquote(words[i])?, unquote(words[i + 3])?))
}

/// `sql` with nothing left between its quotes: of its texts, or with `names`
/// of its quoted names too. What is said there is no word of the statement.
fn emptied_quotes(sql: &str, names: bool) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).map(|end| end.min(bytes.len())) else {
            i += 1;
            continue;
        };
        let text = bytes[i] != b'"';
        if text || names {
            out.push_str(&sql[copied..i]);
            out.push_str(if text { "''" } else { "\"\"" });
            copied = end;
        }
        i = end.max(i + 1);
    }
    out.push_str(&sql[copied..]);
    out
}

/// The table a `CREATE TABLE`, `CREATE LEDGER TABLE` or `CREATE VAULT` makes.
fn created_table(sql: &str) -> Option<String> {
    created_or_kept(sql).map(|(name, _)| name)
}

/// [`created_table`], and whether it is made only `IF NOT EXISTS`.
fn created_or_kept(sql: &str) -> Option<(String, bool)> {
    let emptied = emptied_quotes(sql, false);
    let words: Vec<&str> = emptied.split_whitespace().collect();
    let is = |i: usize, word: &str| words.get(i).is_some_and(|w| w.eq_ignore_ascii_case(word));
    let mut i = match (is(0, "CREATE"), is(1, "LEDGER"), is(1, "TABLE") || is(1, "VAULT")) {
        (true, true, _) if is(2, "TABLE") => 3,
        (true, _, true) => 2,
        _ => return None,
    };
    let kept = is(i, "IF") && is(i + 1, "NOT") && is(i + 2, "EXISTS");
    if kept {
        i += 3;
    }
    let raw = words.get(i)?.trim_end_matches([';', '(']).split('(').next()?;
    let name = crate::core::sql_scan::bare_name(raw);
    (!name.is_empty()).then_some((name, kept))
}

/// The tables a block DDL statement changes, as `(existing, created)`, or
/// `None` for a statement phase 1 does not make transactional. Each existing
/// table comes with the files the statement can change: all of them for an
/// `ALTER` that may rewrite rows, the schema files for one that only
/// declares (an index). A partitioned table's are always its schema files
/// ([`Database::block_ddl_prepare`]).
pub(crate) fn targets(database: &Database, sql: &str) -> Option<(Vec<(String, FileSet)>, Vec<String>)> {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned, word_text};
    let emptied = emptied_quotes(sql, false);
    let words: Vec<&str> = emptied.split_whitespace().collect();
    let upper = |i: usize| words.get(i).map(|w| w.to_ascii_uppercase()).unwrap_or_default();
    let name_at = |i: usize| -> Option<String> {
        let raw = words.get(i)?.trim_end_matches([';', '(']);
        let raw = raw.split('(').next()?;
        // Names arrive folded at the wire's entry; a quoted one keeps its
        // case, its doubled quotes one, its dots its own.
        let name = crate::core::sql_scan::bare_name(raw);
        (!name.is_empty()).then_some(name)
    };
    match (upper(0).as_str(), upper(1).as_str()) {
        // `CREATE LEDGER TABLE` and `CREATE VAULT` (`rql::ledger_ddl`) make a
        // table as `CREATE TABLE` does, and are undone the same way. Left
        // out, they stayed through the ROLLBACK of a script whose role and
        // grant statements went with it (`drop_table_for_rollback` passes
        // their drop-idle lock: the block made the table).
        ("CREATE", "LEDGER") | ("CREATE", "VAULT") | ("CREATE", "TABLE") => {
            let name = created_table(sql)?;
            if database.relation(&name).is_some() {
                // IF NOT EXISTS over a table that is there changes nothing.
                return Some((Vec::new(), Vec::new()));
            }
            // Created AS a query or partitioned, it is still undone by
            // dropping it: `drop_table_for_rollback` takes either, and a
            // CREATE TABLE AS whose rows failed is one the statement made
            // (`block_ddl_unmade`).
            Some((Vec::new(), vec![name]))
        }
        // `CREATE [UNIQUE] INDEX … ON [ONLY] t …`: the table's declarations
        // change. A unique index is a constraint here (the statement runs as
        // `ALTER TABLE … ADD CONSTRAINT`), so it is held as an ALTER is.
        ("CREATE", "INDEX") | ("CREATE", "UNIQUE") => {
            let unique = upper(1) == "UNIQUE";
            if unique && upper(2) != "INDEX" {
                return None;
            }
            // `USING partition` is a conversion, which moves every row.
            // (Asked of what runs it: a line break before `USING` hid it from a
            // look at the text, and the peer it came to again did not know it.)
            if crate::core::partition::reshape::parse_partition_index(sql).is_some() {
                return None;
            }
            // The table its owner was asked about: a comment or a quoted name
            // may hold an ON of its own.
            let name = crate::pgwire::privilege_statements::indexed_table(&tokens_spanned(sql).0)?;
            if database.relation(&name).is_none() {
                // The statement refuses it (42P01) and changes nothing.
                return Some((Vec::new(), Vec::new()));
            }
            let set = if unique { FileSet::Whole } else { FileSet::Schema };
            Some((vec![(name, set)], Vec::new()))
        }
        // `DROP INDEX [CONCURRENTLY] [IF EXISTS] i [, …] [CASCADE|RESTRICT]`:
        // index names are database-wide, so each table is found by the
        // declaration that names it.
        ("DROP", "INDEX") => {
            let mut existing: Vec<(String, FileSet)> = Vec::new();
            for index in crate::pgwire::privilege_statements::dropped_indexes(&tokens_spanned(sql).0)? {
                if let Some(table) = database.index_owner(&index) {
                    if !existing.iter().any(|(t, _)| *t == table) {
                        existing.push((table, FileSet::Schema));
                    }
                }
            }
            Some((existing, Vec::new()))
        }
        ("ALTER", "TABLE") => {
            let mut i = 2;
            if upper(i) == "IF" && upper(i + 1) == "EXISTS" {
                i += 2;
            }
            if upper(i) == "ONLY" {
                i += 1;
            }
            let name = name_at(i)?;
            // A default is a schema file's alone, in a block too. The rows are
            // not copied for one: a sequence's rename changes those of every
            // table that reads it.
            use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
            let defaults_only = parse_alter_table_actions(sql)
                .is_ok_and(|all| !all.is_empty() && all.iter().all(|a| matches!(a.action, AlterAction::SetDefault { .. })));
            // `RENAME TO` changes the name the undo would restore under.
            let up = emptied_quotes(&emptied, true).to_ascii_uppercase();
            // A column-only table may become a row table, and its row groups
            // go.
            let leaves = up.contains("ACCESS")
                && database.schema_view(&name).is_some_and(|v| v.schema().special.is_column_only())
                && crate::core::rql::lexer_alter::parse_alter_table_actions(sql)
                    .is_ok_and(|actions| actions.iter().any(|a| a.action.leaves_column_only()));
            // An owner is kept among the privileges, as rows of the block: no
            // file of the table changes. With its rows, every `ALTER TABLE …
            // OWNER TO` of a `DO` block, and of a partitioned table, which is
            // a block of its own, wrote the whole table again.
            let owner_only = {
                let mut rest = up.trim_end().trim_end_matches(';').split_whitespace().skip(i + 1);
                let words = (rest.next(), rest.next(), rest.next(), rest.next());
                matches!(words, (Some("OWNER"), Some("TO"), Some(owner), None) if !owner.contains(','))
            };
            let set = match (leaves, defaults_only || owner_only) {
                (true, _) => FileSet::All,
                (_, true) => FileSet::Schema,
                _ => FileSet::Whole,
            };
            let mut existing = vec![(name, set)];
            // A conversion, or a change of the partitions: rows move. (Not a
            // column called `partition`.)
            let mut after = up.split_whitespace().skip(i + 1);
            let moves = match (after.next(), after.next()) {
                (Some("PARTITION"), Some("BY")) => true,
                (Some("ATTACH" | "DETACH" | "SPLIT" | "MERGE"), Some("PARTITION")) => true,
                _ => false,
            };
            if up.contains(" RENAME TO ") || moves {
                return None;
            }
            // Taken, and nothing done: no copy is made for it.
            if up.contains(" SET TABLESPACE") {
                if parse_alter_table_actions(sql).is_ok_and(|all| all.iter().all(|a| matches!(a.action, AlterAction::NoOp { .. }))) {
                    return Some((Vec::new(), Vec::new()));
                }
            }
            // A foreign key's referenced table holds its side of the key. By
            // tokens, as the right to it is asked
            // (`privilege_statements::references_refusal`): a string may hold
            // the word, and what follows it there names no table.
            let (toks, _) = tokens_spanned(sql);
            for at in (0..toks.len()).filter(|at| is_kw(&toks[*at], "REFERENCES")) {
                let mut i = at + 1;
                while toks.get(i + 1) == Some(&Tok::Punct('.')) {
                    i += 2;
                }
                let Some(Tok::Word { text, quoted }) = toks.get(i) else { continue };
                let parent = word_text(text, *quoted).replace(' ', crate::core::sql_scan::SPACE_IN_NAME);
                if !existing.iter().any(|(t, _)| *t == parent) {
                    existing.push((parent, FileSet::Whole));
                }
            }
            Some((existing, Vec::new()))
        }
        _ => None,
    }
}

/// Whether every change of the `ALTER TABLE` `sql` is one of the schema files
/// alone. In doubt, no. `rows`: no table it names is column-only, whose
/// layout may be marked with more of them.
///
/// Indexes and keys are made of the rows when the table is opened: what is
/// declared of them is in the schema files too. (A primary key also takes a
/// column's place for NULL, and an exclusion of an expression adds a column.)
fn declares_alone(sql: &str, rows: bool) -> bool {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
    let declares = |action: &AlterAction| match action {
        AlterAction::SetDefault { .. } | AlterAction::RenameColumn { .. } | AlterAction::NoOp { .. } => true,
        AlterAction::ConstraintClause { drop: true, .. }
        | AlterAction::ValidateConstraint { .. }
        | AlterAction::RenameConstraint { .. }
        | AlterAction::RenameIndex { .. }
        | AlterAction::ReplicaIdentity { .. }
        | AlterAction::SetRowCompression { .. } => rows,
        AlterAction::ConstraintClause { drop: false, description } => {
            rows && !crate::core::sql_scan::contains_ignore_ascii_case(description, b"PRIMARY")
                && !crate::core::rql::exclusion::writes_rows(description)
        }
        _ => false,
    };
    crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "ALTER")
        && parse_alter_table_actions(sql).is_ok_and(|plans| !plans.is_empty() && plans.iter().all(|p| declares(&p.action)))
}

/// Whether `sql`, all that a peer's transaction does, is whole by itself and
/// is found done by its name when it comes again: one column added or
/// dropped, or a unique index with a name. A copy of the rows, which may be
/// most of the disk, is not taken for one of these.
pub(crate) fn found_done_by_name(database: &Database, sql: &str) -> bool {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions_tagged};
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let sql = plain.as_deref().unwrap_or(sql);
    let words: Vec<String> = sql.split_whitespace().take(8).map(str::to_ascii_uppercase).collect();
    let is = |i: usize, word: &str| words.get(i).is_some_and(|w| w == word);
    if is(0, "CREATE") && is(1, "UNIQUE") && is(2, "INDEX") {
        let mut i = 3;
        if is(i, "CONCURRENTLY") {
            i += 1;
        }
        if is(i, "IF") {
            i += 3;
        }
        return !is(i, "ON");
    }
    // These become several changes, and the first stayed when a later failed.
    let becomes_several = ["search_text", "COLLATE"].iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(sql, w.as_bytes()));
    if !is(0, "ALTER") || becomes_several {
        return false;
    }
    let Ok(changes) = parse_alter_table_actions_tagged(sql) else { return false };
    // (A constraint written on the column goes with it when it fails.)
    let mut own = changes.iter().filter(|(_, inline)| !inline);
    let (Some((change, _)), None) = (own.next(), own.next()) else { return false };
    let Some(view) = database.schema_view(&change.table_name) else { return false };
    // (What is computed from a dropped column goes with it, one by one.)
    !view.schema().special.is_column_only()
        && match &change.action {
            AlterAction::AddColumn { json: false, generated: None, .. } => true,
            AlterAction::DropColumn { cascade: false, .. } => view.schema().generated.iter().all(|g| g.is_deleted),
            _ => false,
        }
}

/// The table that `sql` converts to a partitioned one, when that is what it
/// is already, by the same key: the conversion was made before. (How many
/// partitions is each node's own.)
pub(crate) fn stands_converted(database: &Database, sql: &str) -> Option<String> {
    use crate::core::partition::reshape::{parse_partition_by, parse_partition_index};
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let sql = plain.as_deref().unwrap_or(sql);
    let asked = parse_partition_by(sql).or_else(|| parse_partition_index(sql))?.ok()?;
    let key = database.partitioned_table(&asked.table)?.key_columns().ok()?;
    let same = key.len() == asked.key.len() && key.iter().zip(&asked.key).all(|(a, b)| a.eq_ignore_ascii_case(b));
    same.then_some(asked.table)
}

/// Whether `sql`, a schema change made before the conversion of `table` in
/// its transaction, is one of that table: the conversion put it beyond any
/// undo ([`Database::block_ddl_table_moved`]). So is the drop of an index
/// that is not here, which no longer says whose it was.
pub(crate) fn stays_with_conversion(database: &Database, sql: &str, table: &str) -> bool {
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let folded = crate::core::sql_scan::fold_core_statement(plain.as_deref().unwrap_or(sql));
    let sql = folded.as_ref();
    targets(database, sql).is_some_and(|(existing, _)| match existing.as_slice() {
        [] => crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "DROP"),
        some => some.iter().any(|(changed, _)| changed.eq_ignore_ascii_case(table)),
    })
}

/// Of `sql`, for which [`Database::block_ddl_prepare`] kept nothing: whether
/// that is because the table it changes is not here (or is renamed to its own
/// name), not because it is made at once. It is refused then, and makes
/// nothing.
pub(crate) fn has_nothing_to_change(database: &Database, sql: &str) -> bool {
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let folded = crate::core::sql_scan::fold_core_statement(plain.as_deref().unwrap_or(sql));
    let sql = folded.as_ref();
    rename_target(sql).is_some()
        || targets(database, sql)
            .is_some_and(|(existing, _)| existing.first().is_some_and(|(table, _)| database.relation(table).is_none()))
}

impl Database {
    /// Whether `table` is one a block can hold aside and put back: a plain
    /// table on any backend (a key/value store's objects are copied through
    /// its seed, which refuses rather than copy an unreachable store's
    /// in-memory stand-in), or a partitioned one, whose DDL changes only its
    /// shell's schema files. A table that does not outlive the process is
    /// copied too (in memory): only its crash intent is skipped.
    pub(crate) fn block_restorable(&self, table: &str) -> bool {
        self.relation(table).is_some()
    }

    /// The table that declares index `name` (names are database-wide): a
    /// `CREATE INDEX` over columns or a path, or a unique key `CREATE UNIQUE
    /// INDEX` made, partial or not (`UniqueKey::is_index`).
    pub(crate) fn index_owner(&self, name: &str) -> Option<String> {
        self.index_table(name, |schema| declares_index(schema, name))
    }

    /// The table whose index `name` a statement means, of those `has` finds
    /// it on. For a session's `DROP INDEX` ([`with_own_temporaries`]): its own
    /// temporary table's when one has an index of the name, whatever its
    /// kind, and never another session's temporary table's. For any other
    /// statement, a member's of a group among them: a temporary table's only
    /// when no other table has one. A table the statement's block has dropped
    /// has none for the rest of it ([`Database::dropped_by_this_block`]).
    pub(crate) fn index_table(&self, name: &str, has: impl Fn(&TableSchema) -> bool) -> Option<String> {
        let gone = self.dropped_by_this_block();
        let own = OWN_TEMPORARIES.try_with(Clone::clone).ok();
        let mine = own.as_ref().and_then(|own| self.own_index_table(name, |table| own.iter().any(|o| o == table)));
        let temporaries = own.is_none() && {
            let mut held = false;
            self.each_schema(|table, schema| {
                held |= !is_temporary(table) && !gone.iter().any(|g| g == table) && declares_index(schema, name);
            });
            !held
        };
        let mut found: Option<String> = None;
        self.each_schema(|table, schema| {
            let asked = match &mine {
                Some(mine) => table == mine,
                None => temporaries || !is_temporary(table),
            };
            if found.is_none() && asked && !gone.iter().any(|g| g == table) && has(schema) {
                found = Some(table.to_string());
            }
        });
        found
    }

    /// What `sql`, a `DROP INDEX`, drops, and what the other members of a
    /// group are told of it. An index's name alone does not say that it is a
    /// temporary table's: a member without that table took it for its own
    /// table's index of the name. So the table is written before the name,
    /// where every release reads a schema and passes over it. A Raft group is
    /// not sent such a statement at all (`shard::capture`).
    pub(crate) fn index_drop(&self, sql: &str) -> IndexDrop {
        use crate::core::rql::path_index;
        let Some((name, if_exists)) = path_index::parse_drop(sql) else {
            return IndexDrop::Written(None);
        };
        let named = path_index::drop_qualifier(sql).filter(|table| is_temporary(table));
        let text = |table: Option<&str>| {
            use crate::core::value_codec::double_quoted;
            format!(
                "DROP INDEX {}{}{}{}",
                if if_exists { "IF EXISTS " } else { "" },
                table.map_or_else(String::new, |table| format!("{}.", double_quoted(table))),
                double_quoted(&name),
                if path_index::drop_cascades(sql) { " CASCADE" } else { "" }
            )
        };
        let own = OWN_TEMPORARIES.try_with(Clone::clone).ok();
        let table = match (&own, &named) {
            (Some(own), _) => self.own_index_table(&name, |table| own.iter().any(|o| o == table)),
            (None, Some(named)) => match self.own_index_table(&name, |table| table == named) {
                None => return IndexDrop::NotHere,
                found => found,
            },
            (None, None) => self.index_owner(&name).filter(|table| is_temporary(table)),
        };
        match table {
            Some(table) => IndexDrop::OfTemporary { sent: text(Some(&table)), table },
            // (A client's: what it wrote before the name means nothing here.)
            None => IndexDrop::Written(named.map(|_| text(None))),
        }
    }

    /// The temporary table with an index `name` that is `own`.
    pub(crate) fn own_index_table(&self, name: &str, own: impl Fn(&str) -> bool) -> Option<String> {
        let gone = self.dropped_by_this_block();
        let mut mine: Option<String> = None;
        self.each_schema(|table, schema| {
            if is_temporary(table)
                && own(table)
                && !gone.iter().any(|g| g == table)
                && declares_index(schema, name)
                && mine.as_deref().is_none_or(|held| table < held)
            {
                mine = Some(table.to_string());
            }
        });
        mine
    }

    /// Drops a table a block created and then rolled back: the block (or, at
    /// open, nothing else) holds it, so `drop_table`'s lock is there.
    pub(super) async fn drop_table_for_rollback(&self, table: &str) -> io::Result<()> {
        // Never made: a statement that failed past its prepare by a way
        // `block_ddl_unmade` did not see (a panic that closed the session).
        if !(self.has_table(table) || self.is_partitioned(table)) {
            return Ok(());
        }
        // Without the ledger's drop admission: a ledger table or vault the
        // block created holds nothing committed, and its `NO DROP UNTIL …
        // IDLE` (counted from now while it has no row) refused the undo,
        // which left the table behind a ROLLBACK.
        let _changed = super::SchemaChanged::unless_internal(&self.schema_generation, table);
        self.drop_table_to_depth(table, 0, false).await?;
        // Its encrypted columns' entries, which the CREATE recorded when it
        // ran: left, a later table of the name would be taken to have them.
        crate::core::column_crypto::forget_table(self, table);
        Ok(())
    }

    /// Whether a block's `sql` rolls back with it (what
    /// [`Database::block_ddl_prepare`] would take on), for the warning about
    /// the DDL that does not.
    pub(crate) fn block_ddl_covers(&self, sql: &str) -> bool {
        let plain = crate::core::sql_scan::plain_schema_change(sql);
        let sql = plain.as_deref().unwrap_or(sql);
        // Folded, as `block_ddl_prepare` reads it.
        let folded = crate::core::sql_scan::fold_core_statement(sql);
        let sql = folded.as_ref();
        // A DROP TABLE is deferred to the commit (`pgwire::deferred_drops`),
        // whatever kind of table it names.
        let mut words = sql.split_whitespace();
        if words.next().is_some_and(|w| w.eq_ignore_ascii_case("DROP")) && words.next().is_some_and(|w| w.eq_ignore_ascii_case("TABLE")) {
            use crate::core::rql::lexer_alter::{expand_multi_drop, parse_drop_table};
            let trimmed = sql.trim().trim_end_matches(';').trim_end();
            let each = expand_multi_drop(trimmed).unwrap_or_else(|| vec![trimmed.to_string()]);
            return each.iter().all(|one| parse_drop_table(one).is_ok());
        }
        if rename_target(sql).is_some() {
            return true;
        }
        targets(self, sql).is_some_and(|(existing, _)| existing.iter().all(|(t, _)| self.block_restorable(t)))
    }

    /// Before a DDL statement of block `root` runs: copies the tables it
    /// changes aside and records an intent for each step. `Ok(false)` when
    /// the statement is not one phase 1 makes transactional (it then runs as
    /// before); `Ok(true)` when it is, and the block must keep its lock.
    pub(crate) async fn block_ddl_prepare(&self, root: TxId, sql: &str) -> Result<bool, String> {
        self.ddl_prepare(root, sql, false).await
    }

    /// [`Self::block_ddl_prepare`] for a statement that is all its block has:
    /// of one that writes nothing but the schema ([`declares_alone`]) no row
    /// file is copied.
    pub(crate) async fn block_ddl_prepare_alone(&self, root: TxId, sql: &str) -> Result<bool, String> {
        self.ddl_prepare(root, sql, true).await
    }

    async fn ddl_prepare(&self, root: TxId, sql: &str, alone: bool) -> Result<bool, String> {
        let plain = crate::core::sql_scan::plain_schema_change(sql);
        let sql = plain.as_deref().unwrap_or(sql);
        // Folded as PostgreSQL folds a name (bare is lower case): an
        // unfolded `ALTER TABLE public.REALM_CLIENT …` (Liquibase writes
        // upper case, over pgjdbc's extended protocol) named no table here,
        // so the statement ran outside the block's undo, and a ROLLBACK left
        // its dropped constraints dropped (Keycloak, #67).
        let folded = crate::core::sql_scan::fold_core_statement(sql);
        let sql = folded.as_ref();
        // Aborted by another, as it runs or later (a certified entry that
        // needs its rows), the block keeps its tables until its changes are
        // undone ([`KeptLocks`]). An aborted owner's locks are otherwise
        // anyone's to release, and a write let in before the undo was in
        // files about to be replaced. Before the first lock.
        self.transactions.owner_outlives(root);
        if let Some((from, to)) = rename_target(sql) {
            return self.block_rename_prepare(root, &from, &to).await;
        }
        // The name a `CREATE` takes, before it is asked whether a table has it:
        // while the statement waited for it, another block's `CREATE` or
        // `DROP` of it ended, and this one's undo then dropped the other's
        // table, or left its own. (Over a table that is there, `CREATE TABLE
        // AS` waits for no one.)
        let created = created_or_kept(sql);
        // `IF NOT EXISTS` over a table that is there waits for its readers no
        // more than PostgreSQL's does, and keeps nothing.
        if let Some((name, true)) = &created
            && self.table_stands(name)
        {
            self.note_found_there(root, name);
            return Ok(true);
        }
        if let Some((name, kept)) = created
            && (self.relation(&name).is_none() || crate::core::rql::ctas::parse(sql).is_none())
        {
            let exclusive = crate::core::mvcc::table_locks::TableMode::AccessExclusive;
            let held = self.exclusive_held(&name);
            Box::pin(self.lock_names(&[(name.clone(), exclusive)], crate::core::mvcc::owner::current())).await?;
            if kept && !held && (self.has_table(&name) || self.is_partitioned(&name)) {
                self.release_exclusive(&name);
                self.note_found_there(root, &name);
                return Ok(true);
            }
        }
        let Some((mut existing, created)) = targets(self, sql) else {
            return Ok(false);
        };
        if alone && declares_alone(sql, !existing.iter().any(|(t, _)| self.schema_view(t).is_some_and(|v| v.schema().special.is_column_only()))) {
            existing.iter_mut().for_each(|(_, set)| *set = FileSet::Schema);
        }
        if existing.is_empty() && created.is_empty() {
            return Ok(true);
        }
        if existing.iter().any(|(t, _)| !self.block_restorable(t)) {
            return Ok(false);
        }
        // The statement's own lock, taken first and kept to the block's end:
        // nobody else may write a table while it is copied, nor read the
        // change before the block commits. The statement then finds it held.
        for (table, _) in &existing {
            self.relation_for(
                table,
                crate::core::mvcc::owner::current(),
                crate::core::mvcc::table_locks::TableMode::AccessExclusive,
            )
            .await?;
        }
        // Its outcome must reach the disk at COMMIT even when it wrote no
        // row: recovery reads an intent's transaction as uncommitted, and
        // undoes its DDL, unless the commit is recorded.
        self.transactions.mark_wrote(root);
        let loses = self.alter_loses_values(root, sql);
        for (at, (table, set)) in existing.iter().enumerate() {
            self.hold_aside(root, table, *set).await?;
            // The first is the altered table; the others, tables its keys name.
            if at == 0
                && loses
                && let Some(mut steps) = self.block_ddl.get_mut(&root)
                && let Some(step) = steps.last_mut()
            {
                step.loses = true;
            }
        }
        for table in created {
            // (One in memory is not there after a crash.)
            let lasting = !table.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX);
            self.register(root, Undo::Drop { table }, lasting)?;
        }
        Ok(true)
    }

    /// Whether all that the open block `root` did to the schema of `table` is
    /// to make it.
    pub(crate) fn block_only_created(&self, root: TxId, table: &str) -> bool {
        let Some(steps) = self.block_ddl.get(&root) else { return false };
        let mut created = false;
        for step in steps.iter() {
            match &step.undo {
                Undo::Drop { table: t } if t.eq_ignore_ascii_case(table) => created = true,
                Undo::Restore { table: t, .. } | Undo::Swapped { table: t, .. } if t.eq_ignore_ascii_case(table) => return false,
                Undo::Renamed { from, to } if from.eq_ignore_ascii_case(table) || to.eq_ignore_ascii_case(table) => return false,
                _ => {}
            }
        }
        created
    }

    /// Keeps that block `root` was to make `name` and found it there: no undo
    /// is registered, and no lock is kept on it.
    fn note_found_there(&self, root: TxId, name: &str) {
        let mut found = self.found_there.lock();
        // (A statement that failed before it looked left its own.)
        found.retain(|(tx, _)| *tx != root && self.transactions.outcome(*tx) == crate::core::mvcc::TxOutcome::InProgress);
        found.push((root, name.to_string()));
    }

    /// A `CREATE … IF NOT EXISTS` of the running block is to make `name`,
    /// whose ACCESS EXCLUSIVE it holds. Where another session dropped the
    /// table after [`Self::block_ddl_prepare`] found it, its undo is registered
    /// now: the table stayed through the block's ROLLBACK.
    pub(crate) fn undo_a_late_create(&self, name: &str) -> Result<(), String> {
        let Some(root) = crate::core::mvcc::owner::current().map(|o| o.owner.id()) else { return Ok(()) };
        {
            let mut found = self.found_there.lock();
            let Some(at) = found.iter().position(|(tx, n)| *tx == root && n.eq_ignore_ascii_case(name)) else { return Ok(()) };
            found.swap_remove(at);
        }
        self.transactions.mark_wrote(root);
        self.register(root, Undo::Drop { table: name.to_string() }, true)
    }

    /// Whether `sql`, an `ALTER TABLE` of block `root` about to run, drops a
    /// column or gives one a type that does not keep its values. Not for a
    /// table the block itself made.
    fn alter_loses_values(&self, root: TxId, sql: &str) -> bool {
        use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
        // `ALTER  TABLE` is run as `ALTER TABLE` is.
        let spaced = crate::core::rql::lexer_s1::opening_keywords_spaced(sql.trim_start());
        // Not an ALTER TABLE, or one the statement itself refuses.
        let Ok(actions) = parse_alter_table_actions(spaced.as_deref().unwrap_or(sql)) else { return false };
        let Some(table) = actions.first().map(|a| a.table_name.clone()) else { return false };
        if self.made_by_block(root, &table) {
            return false;
        }
        let Some(view) = self.schema_view(&table) else { return true };
        let field = |name: &str| view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name));
        actions.iter().any(|a| match &a.action {
            // `IF EXISTS` of a column that is not there drops nothing.
            AlterAction::DropColumn { name, if_exists, .. } => !*if_exists || field(name).is_some(),
            AlterAction::AlterColumn { name, detail } => match detail.trim_start().split_at_checked(4) {
                Some((word, written)) if word.eq_ignore_ascii_case("TYPE") => !field(name).is_some_and(|f| keeps_values(f, written)),
                _ => false,
            },
            _ => false,
        })
    }

    /// Whether block `root` created `table`, whatever it was called then.
    fn made_by_block(&self, root: TxId, table: &str) -> bool {
        let Some(steps) = self.block_ddl.get(&root) else { return false };
        let mut name = table.to_string();
        for step in steps.iter().rev() {
            match &step.undo {
                Undo::Renamed { from, to } if *to == name => name = from.clone(),
                Undo::Drop { table } if *table == name => return true,
                _ => {}
            }
        }
        false
    }

    /// The change of a default that block `root` has just made follows the
    /// rename of a sequence: the default would keep the new name after a
    /// ROLLBACK PREPARED, which gives the sequence its old one, and the column
    /// would count from 1. Such a block is not prepared either.
    pub(crate) fn block_moved_default(&self, root: TxId) {
        if let Some(mut steps) = self.block_ddl.get_mut(&root)
            && let Some(step) = steps.last_mut()
        {
            step.loses = true;
        }
    }

    /// Whether the DDL of block `root` that stands dropped a column or
    /// changed a type so that values are lost, or moved a default
    /// ([`Database::block_moved_default`]). A block's ROLLBACK puts them
    /// back from the copies it holds aside; a prepared transaction has none
    /// (`Database::block_ddl_commit` runs at its PREPARE).
    #[cfg_attr(not(feature = "sharding_2pc"), allow(dead_code))]
    pub(crate) fn block_loses_values(&self, root: TxId) -> bool {
        self.block_ddl.get(&root).is_some_and(|steps| steps.iter().any(|s| s.loses))
    }

    /// Before block `root` renames `from` to `to` (2026-11-12): its schema
    /// files and those of each table whose foreign key names it held aside
    /// (the rename's fixups rewrite them: the `SERIAL` defaults that follow
    /// it, every key naming it), then the rename registered, so an undo
    /// renames it back first and then puts those files back. Both names are
    /// locked ACCESS EXCLUSIVE to the block's end. Applied at once before,
    /// a rolled-back rename stayed.
    async fn block_rename_prepare(&self, root: TxId, from: &str, to: &str) -> Result<bool, String> {
        use crate::core::mvcc::table_locks::TableMode;
        if self.relation(from).is_none() || from == to {
            // The statement refuses it, or changes nothing.
            return Ok(false);
        }
        if self.block_drops_pending(root).iter().any(|p| p.eq_ignore_ascii_case(from)) {
            return Err(format!("relation \"{from}\" does not exist"));
        }
        let owner = crate::core::mvcc::owner::current();
        self.lock_names(&[(from.to_string(), TableMode::AccessExclusive), (to.to_string(), TableMode::AccessExclusive)], owner)
            .await?;
        let children = self.key_children(from);
        for child in &children {
            self.relation_for(child, owner, TableMode::AccessExclusive).await?;
        }
        self.transactions.mark_wrote(root);
        self.hold_aside(root, from, FileSet::Schema).await?;
        for child in &children {
            self.hold_aside(root, child, FileSet::Schema).await?;
        }
        let lasting = self.survives_a_crash(from);
        self.register(root, Undo::Renamed { from: from.to_string(), to: to.to_string() }, lasting)?;
        Ok(true)
    }

    /// The other tables whose foreign keys name `table`, sorted.
    fn key_children(&self, table: &str) -> Vec<String> {
        let mut children: Vec<String> = self
            .referencing_keys(table)
            .into_iter()
            .filter(|(child, fk)| !fk.is_deleted && !child.eq_ignore_ascii_case(table))
            .map(|(child, _)| child)
            .collect();
        children.sort();
        children.dedup();
        children
    }

    /// The next step number of block `root` ([`Step::seq`]).
    fn next_seq(&self, root: TxId) -> u32 {
        self.block_ddl.get(&root).and_then(|s| s.iter().map(|s| s.seq).max()).map_or(0, |m| m + 1)
    }

    /// Registers `undo` as block `root`'s next step, its intent written
    /// first when what it undoes outlives a crash (`lasting`).
    fn register(&self, root: TxId, undo: Undo, lasting: bool) -> Result<(), String> {
        self.register_holding(root, undo, lasting, None, None).map(drop)
    }

    /// [`Self::register`], with what the step holds in memory; returns its
    /// number.
    fn register_holding(
        &self,
        root: TxId,
        undo: Undo,
        lasting: bool,
        hold: Option<std::sync::Arc<SwapHold>>,
        pause: Option<ForgetPause>,
    ) -> Result<u32, String> {
        let seq = self.next_seq(root);
        let intent = match self.location.as_deref().filter(|_| lasting) {
            Some(root_dir) => {
                let path = intent_path(root_dir, root, seq);
                super::rewrite::write_intent(&path, &encode(root, &undo))
                    .map_err(|e| format!("could not record the block's rollback: {e}"))?;
                Some(path)
            }
            None => None,
        };
        self.block_ddl.entry(root).or_default().push(Step {
            undo,
            intent,
            seq,
            hold,
            _pause: pause.map(std::sync::Arc::new),
            local: crate::replication::Replication::is_local_only(),
            #[cfg(feature = "columnar")]
            relaid: None,
            loses: false,
        });
        Ok(seq)
    }

    /// The block whose DDL holds partitioned table `table`'s schema files
    /// aside under `stem`, if any: the one running a statement on it, since
    /// every block ALTER registers that step before it runs
    /// ([`Database::block_ddl_prepare`]) and keeps its ACCESS EXCLUSIVE.
    pub(crate) fn block_holding(&self, table: &str, stem: &str) -> Option<TxId> {
        self.block_ddl
            .iter()
            .find(|entry| {
                entry
                    .value()
                    .iter()
                    .any(|s| matches!(&s.undo, Undo::Restore { table: t, stem: st, .. } if t == table && st == stem))
            })
            .map(|entry| *entry.key())
    }

    /// Whether a block holds every file of plain table `table` aside, its
    /// rows as well as its schema: what a statement does to both is then
    /// undone together. (Its ACCESS EXCLUSIVE makes that block the caller's.)
    pub(crate) fn block_holds_rows(&self, table: &str) -> bool {
        self.block_ddl.iter().any(|entry| {
            entry.value().iter().any(|s| {
                matches!(&s.undo, Undo::Restore { table: t, set: FileSet::Whole | FileSet::All, .. } if t.eq_ignore_ascii_case(table))
            })
        })
    }

    /// [`Self::block_holds_rows`], also of a partitioned table: the files its
    /// rows are in stay as they are to the block's end, and a rewrite makes
    /// new ones (`Database::rewrite_partitioned`).
    pub(crate) fn block_keeps_rows(&self, table: &str) -> bool {
        let name = self.resolve_key(table);
        let name = name.as_deref().unwrap_or(table);
        if self.is_partitioned(name) {
            return self.block_holding(name, &self.schema_files_stem(name)).is_some();
        }
        self.block_holds_rows(name)
    }

    /// Whether a block holds a copy of column-only `table`'s row groups as
    /// well ([`FileSet::All`]), as they were when it last was one.
    #[cfg(feature = "columnar")]
    pub(crate) fn block_holds_groups(&self, table: &str) -> bool {
        self.block_ddl.iter().any(|entry| {
            let last = entry.value().iter().rev().find_map(|s| match &s.undo {
                Undo::Restore { table: t, set, .. } if t.eq_ignore_ascii_case(table) => Some(*set),
                _ => None,
            });
            last == Some(FileSet::All)
        })
    }

    /// Marks the layout of column-only `table`, whose files a block holds
    /// aside ([`Self::block_holds_rows`]), as changed by `tx`. The mark it
    /// had is kept with the block's newest copy of the table and comes back
    /// with it: a rolled-back `ALTER` must not hide one that committed before.
    #[cfg(feature = "columnar")]
    pub(crate) fn block_relaid(&self, table: &str, key: &str, tx: TxId) {
        let previous = crate::core::columnar::store::note_relaid(key, tx);
        for mut entry in self.block_ddl.iter_mut() {
            let held = entry.value_mut().iter_mut().rev().find(|s| {
                matches!(&s.undo, Undo::Restore { table: t, set: FileSet::Whole | FileSet::All, .. } if t.eq_ignore_ascii_case(table))
            });
            if let Some(step) = held {
                // (The first under this copy is what it goes back to.)
                step.relaid.get_or_insert_with(|| (key.to_string(), previous));
                return;
            }
        }
    }

    /// Before block `root`'s rewrite of partitioned table `table` moves its
    /// catalogue row from `old_uid` to `new_uid` (`rewrite_partitioned`):
    /// the step that moves it back, its intent written first, so a crash
    /// past the move finds it. `hold` keeps the old instance and a forget
    /// pause to the block's end ([`SwapHold`]). Returns the step's number,
    /// for [`Self::block_swap_cancel`].
    pub(crate) fn block_swap_register(
        &self,
        root: TxId,
        table: &str,
        old_uid: u64,
        new_uid: u64,
        hold: SwapHold,
    ) -> Result<u32, String> {
        let lasting = self.survives_a_crash(table);
        self.register_holding(
            root,
            Undo::Swapped { table: table.to_string(), old_uid, new_uid },
            lasting,
            Some(std::sync::Arc::new(hold)),
            None,
        )
    }

    /// The row did not move after all: block `root`'s step `seq` and its
    /// intent go.
    pub(crate) fn block_swap_cancel(&self, root: TxId, seq: u32) {
        let Some(mut steps) = self.block_ddl.get_mut(&root) else { return };
        if let Some(at) = steps.iter().position(|s| s.seq == seq) {
            let step = steps.remove(at);
            if let Some(path) = &step.intent {
                let _ = super::rewrite::remove_intent(path);
            }
        }
    }

    /// Holds `table`'s files of `set` aside for block `root`, and registers
    /// the step that puts them back. A partitioned table's DDL writes only
    /// its shell's schema files, `__pt_<uid>_schema*` (partitioned_ddl.rs):
    /// those are what is held, under that stem.
    async fn hold_aside(&self, root: TxId, table: &str, set: FileSet) -> Result<(), String> {
        let (set, stem) = match self.is_partitioned(table) {
            true => (FileSet::Schema, self.schema_files_stem(table)),
            false => (set, table.to_string()),
        };
        // Row groups are moved in their file without the table's lock.
        #[cfg(feature = "columnar")]
        let _still = match (set, self.relation(table)) {
            (FileSet::All, Some(super::relation::Relation::Plain(t))) => Some(crate::core::columnar::store::leave::still(&*t).await),
            _ => None,
        };
        // So are a column-only table's row files compacted, after a move of
        // their rows: a file cut while it is copied here ends the process (a
        // page past the cut is a SIGBUS). `still` holds the same gate.
        #[cfg(feature = "columnar")]
        let _uncut = match (set, self.relation(table)) {
            (FileSet::Whole, Some(super::relation::Relation::Plain(t))) if t.schema.special.is_column_only() => {
                Some(t.compaction_gate.clone().write_owned().await)
            }
            _ => None,
        };
        // Before the first byte is copied (see [`Step`]'s `_pause`).
        let pause = (set != FileSet::Schema).then(|| self.transactions.forget_pause());
        let seq = self.next_seq(root);
        let copy = format!("{COPY_PREFIX}{root}_{seq}_{stem}");
        // The copy's placement first, as the rewrite's backup (`rewrite.rs`):
        // its files go where the table's are, and a crash midway leaves the
        // name pointing at them.
        super::pool_rename(&self.storage, &stem, &copy);
        let copied = async {
            // A key/value store that cannot be opened gives an empty
            // in-memory stand-in: copying from it would keep nothing aside
            // and report success.
            let stem_seed =
                super::seed_or_unavailable(&self.db_io_pointers, &self.storage, &self.kv, &self.seeds, &stem).await?;
            let copy_seed =
                super::seed_or_unavailable(&self.db_io_pointers, &self.storage, &self.kv, &self.seeds, &copy).await?;
            copy_files_between(&stem_seed, &copy_seed, &stem, &copy, &set.suffixes()).await
        }
        .await;
        if let Err(e) = copied {
            let copy_seed = self.seed_of(&copy).await;
            if discard_files_in(&copy_seed, &self.storage, self.location.as_deref(), &copy, RENAMED_SUFFIXES).await {
                super::pool_forget(&self.storage, &copy);
            }
            return Err(format!("could not keep \"{table}\" aside for the block's rollback: {e}"));
        }
        // No intent for a table a crash does not leave behind: there is
        // nothing to put back after one.
        let lasting = self.survives_a_crash(table);
        let undo = Undo::Restore { table: table.to_string(), copy, set, stem };
        self.register_holding(root, undo, lasting, None, pause).map(drop)
    }

    /// A block's `DROP TABLE`, deferred to its commit: each table locked
    /// ACCESS EXCLUSIVE to the block's end, as PostgreSQL's drop holds it,
    /// and registered with the single-table drop that runs at commit
    /// ([`Database::block_drops_take`]). A `ROLLBACK` (to a savepoint before
    /// it too) then leaves the table as it was; dropped at once, a rolled-back
    /// drop destroyed the table and its rows.
    ///
    /// `tx`: the block, or the savepoint the statement runs under. A Raft
    /// group's entry of the block has the drop from here.
    pub(crate) async fn block_drop_defer(&self, root: TxId, tx: TxId, drops: Vec<(String, String)>) -> Result<(), String> {
        // All of them at once, in the order every statement takes them: a
        // partitioned parent is dropped after its partitions and locked
        // before them.
        let exclusive = crate::core::mvcc::table_locks::TableMode::AccessExclusive;
        let set: Vec<_> = drops.iter().map(|(table, _)| (table.clone(), exclusive)).collect();
        self.lock_names(&set, crate::core::mvcc::owner::current()).await?;
        for (table, _) in &drops {
            let relation = self
                .relation_for(
                    table,
                    crate::core::mvcc::owner::current(),
                    crate::core::mvcc::table_locks::TableMode::AccessExclusive,
                )
                .await?;
            // A ledger table that its policy keeps: the drop at the commit
            // fails and leaves it here, and the other members of a Raft group,
            // which have the drop in the block's entry, would halt at it.
            #[cfg(feature = "sharding_raft")]
            if crate::core::shard::capture::active()
                && let Some(relation) = &relation
            {
                crate::core::ledger_hooks::admit(relation.schema(), crate::core::ledger_hooks::WriteKind::Drop)?;
            }
            #[cfg(not(feature = "sharding_raft"))]
            let _ = relation;
            // The block's own row locks on it would outlive the table, keyed
            // by a name the next table could take: refused now, as the drop
            // itself refuses it (55006), not at the commit.
            if self.row_locks.txn_holds_rows_on(table, root) {
                return Err(format!(
                    "cannot DROP TABLE on \"{table}\" because it is being used by active queries in this session: the \
                     transaction holds row locks on the table, which this would orphan; end the transaction first"
                ));
            }
        }
        // The commit that runs the drop must be recorded durably, or the
        // next open reads the intent's transaction as uncommitted.
        self.transactions.mark_wrote(root);
        for (table, sql) in drops {
            let incarnation = self.incarnation_of(&table);
            let lasting = self.survives_a_crash(&table);
            // Not a JSON column's shadow table: the statement on its parent
            // drops it on every member. An ALTER that puts the documents back
            // into the rows is recorded after this, and would find them gone.
            #[cfg(feature = "sharding_raft")]
            if crate::core::shard::capture::active() && !crate::core::rql::json_map::is_shadow_table(&table) {
                crate::core::shard::capture::record_deferred_drop(self.id, tx, &sql);
            }
            #[cfg(not(feature = "sharding_raft"))]
            let _ = tx;
            self.register(root, Undo::DropAtCommit { table, sql, incarnation }, lasting)?;
        }
        Ok(())
    }

    /// The incarnation `table`'s schema records (`schema::mint_incarnation`),
    /// which a rename keeps and a table created under the name does not
    /// share; 0 when it records none.
    pub(crate) fn incarnation_of(&self, table: &str) -> u128 {
        self.schema_view(table).map_or(0, |v| v.schema().incarnation)
    }

    /// Whether an open block other than `root` has run DDL its `ROLLBACK`
    /// would take back.
    pub(crate) fn other_block_ddl_open(&self, root: Option<TxId>) -> bool {
        self.block_ddl.iter().any(|steps| Some(*steps.key()) != root && !steps.value().is_empty())
    }

    /// The renames of every block that has not ended, or whose undo is
    /// running: the table has its name before for everybody else.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn renames_in_blocks(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for steps in self.block_ddl.iter() {
            out.extend(renames(steps.value()));
        }
        // After the blocks: a step is here before it is out of its block.
        let undoing = UNDOING.lock();
        out.extend(undoing.iter().filter(|(database, ..)| *database == self.id).map(|(_, _, from, to)| (from.clone(), to.clone())));
        out
    }

    /// Notes the renames among block `root`'s steps past `keep`, which are to
    /// be undone, before they are taken out of it.
    fn undoing(&self, root: TxId, keep: usize) -> Option<Undoing> {
        let renamed = self.block_ddl.get(&root).map(|steps| renames(steps.get(keep..).unwrap_or_default()))?;
        if renamed.is_empty() {
            return None;
        }
        UNDOING.lock().extend(renamed.into_iter().map(|(from, to)| (self.id, root, from, to)));
        Some(Undoing(self.id, root))
    }

    /// The tables block `root` has a deferred drop pending for.
    pub(crate) fn block_drops_pending(&self, root: TxId) -> Vec<String> {
        self.block_ddl.get(&root).map_or_else(Vec::new, |steps| {
            steps
                .iter()
                .filter_map(|s| match &s.undo {
                    Undo::DropAtCommit { table, .. } => Some(table.clone()),
                    _ => None,
                })
                .collect()
        })
    }

    /// The tables whose changes in block `root` keep it from being prepared
    /// (`PREPARE TRANSACTION`): those its rollback would have to undo, and
    /// those a drop still waits for. The undo runs in the session's block,
    /// and a start runs it for every transaction that has not committed, a
    /// prepared one too; and a `COMMIT PREPARED` runs no drops. Not the
    /// session's temporary tables, which end with the session whatever
    /// becomes of the transaction, nor a table created and gone again.
    #[cfg(feature = "sharding_2pc")]
    pub(crate) fn block_ddl_unprepared(&self, root: TxId) -> Vec<String> {
        let mut tables: Vec<String> = Vec::new();
        for step in self.block_ddl.get(&root).iter().flat_map(|steps| steps.iter()) {
            let table = match &step.undo {
                Undo::Restore { table, .. } | Undo::Swapped { table, .. } | Undo::DropAtCommit { table, .. } => table,
                Undo::Renamed { to, .. } => to,
                Undo::Drop { table } if self.has_table(table) || self.is_partitioned(table) => table,
                Undo::Drop { .. } => continue,
            };
            if !crate::core::mvcc::row_locks::is_temporary(table) && !tables.contains(table) {
                tables.push(table.clone());
            }
        }
        tables
    }

    /// [`Database::block_drops_pending`] of the block the running statement is
    /// in; none outside one. By the names the tables are kept by.
    pub(crate) fn dropped_by_this_block(&self) -> Vec<String> {
        if self.block_ddl.is_empty() {
            return Vec::new();
        }
        let Some(owner) = crate::core::mvcc::owner::current() else { return Vec::new() };
        let pending = self.block_drops_pending(self.transactions.top_level(owner.owner.id()));
        pending.into_iter().map(|table| self.resolve_key(&table).unwrap_or(table)).collect()
    }

    /// Block `root`'s deferred drops, taken out to run (`None`: every one;
    /// `Some(table)`: that table's, which a `CREATE TABLE` of its name in the
    /// block sets aside first, [`set_aside`]), oldest first. The caller owns
    /// each one's intent from here: removed once the drop ran, kept when it
    /// failed, so the next open finishes it.
    pub(crate) fn block_drops_take(&self, root: TxId, only: Option<&str>) -> Vec<TakenDrop> {
        let Some(mut steps) = self.block_ddl.get_mut(&root) else { return Vec::new() };
        let mut taken = Vec::new();
        steps.retain(|s| match &s.undo {
            Undo::DropAtCommit { table, sql, .. } if only.is_none_or(|o| o.eq_ignore_ascii_case(table)) => {
                taken.push(TakenDrop { table: table.clone(), sql: sql.clone(), local: s.local, intent: s.intent.clone() });
                false
            }
            _ => true,
        });
        taken
    }

    /// `table`'s files moved to another stem outside a block's undo (a
    /// partitioned table rewritten into a new uid by no block, or a plain
    /// one converted into a partitioned one, which pgwire refuses in a
    /// block), deleting the files they were under: every
    /// block's held copy of it under the old stem can no longer be put back
    /// (put back, it would land as files no table owns, and the change would
    /// stay). Those steps are forgotten, their copies discarded, and the
    /// client warned, as for any DDL that does not roll back; reporting a
    /// ROLLBACK that left the change in place would be the silent version.
    pub(crate) async fn block_ddl_table_moved(&self, table: &str) {
        let stem = self.schema_files_stem(table);
        let mut stale: Vec<Step> = Vec::new();
        for mut entry in self.block_ddl.iter_mut() {
            let steps = entry.value_mut();
            let mut i = 0;
            while i < steps.len() {
                let moved = matches!(&steps[i].undo, Undo::Restore { table: t, stem: s, .. } if t == table && *s != stem);
                if moved {
                    stale.push(steps.remove(i));
                } else {
                    i += 1;
                }
            }
        }
        if stale.is_empty() {
            return;
        }
        for step in stale {
            if let Some(path) = &step.intent {
                let _ = super::rewrite::remove_intent(path);
            }
            if let Undo::Restore { copy, .. } = &step.undo {
                let seed = self.seed_of(copy).await;
                if discard_files_in(&seed, &self.storage, self.location.as_deref(), copy, RENAMED_SUFFIXES).await {
                    super::pool_forget(&self.storage, copy);
                }
            }
        }
        crate::core::notice::push(
            "WARNING",
            "01000",
            format!(
                "table \"{table}\" was rewritten into new files: this transaction's changes to it are applied at once and \
                 will not be undone if the transaction rolls back"
            ),
        );
    }

    /// Block `root` committed durably: its intents go, then its copies.
    pub(crate) async fn block_ddl_commit(&self, root: TxId) {
        self.views.temporary.ended(root, true);
        #[cfg(feature = "db_branching")]
        if let Some(dir) = &self.location {
            crate::core::database::catalog::branch::block_ended(dir, u64::from(root), true);
        }
        let _kept = KeptLocks(self, root);
        let Some((_, steps)) = self.block_ddl.remove(&root) else { return };
        // The intents first, each directory synced once after all of them:
        // a migration's few hundred statements synced it a few hundred
        // times. An intent a crash brings back belongs to a transaction that
        // committed, which the next open reads as such and discards.
        let mut kept = Vec::with_capacity(steps.len());
        let mut dirs: Vec<std::path::PathBuf> = Vec::new();
        for step in steps {
            if let Some(path) = &step.intent {
                if let Err(e) = super::rewrite::remove_intent_unsynced(path) {
                    // Left for the next open, which reads the outcome as
                    // committed and discards.
                    warn!("Could not remove a committed block's DDL intent {}: {}", path.display(), e);
                    continue;
                }
                if let Some(parent) = path.parent()
                    && !dirs.iter().any(|d| d == parent)
                {
                    dirs.push(parent.to_path_buf());
                }
            }
            kept.push(step);
        }
        for dir in &dirs {
            if let Err(e) = crate::core::wal::sync_parent_dir(&dir.join("intent")) {
                warn!("Could not sync {} after removing a committed block's DDL intents: {}", dir.display(), e);
            }
        }
        // The copies, every directory they were in synced once after.
        let mut copy_dirs: Vec<String> = Vec::new();
        let mut last_copy = String::new();
        let mut forgotten: Vec<String> = Vec::new();
        for step in kept {
            match &step.undo {
                Undo::Restore { copy, .. } => {
                    let seed = self.seed_of(copy).await;
                    if super::discard_files_unsynced(
                        &seed,
                        &self.storage,
                        self.location.as_deref(),
                        copy,
                        RENAMED_SUFFIXES,
                        &mut copy_dirs,
                    )
                    .await
                    {
                        forgotten.push(copy.clone());
                    }
                    last_copy.clone_from(copy);
                }
                // The rewrite is the table's for good: the old uid's files
                // go, as the rewrite outside a block deletes them at once.
                Undo::Swapped { table, old_uid, .. } => {
                    Box::pin(self.release_swapped_uid(table, *old_uid, step.hold.as_ref().map(|h| &*h.old))).await;
                }
                _ => {}
            }
        }
        super::sync_discarded_dirs(&last_copy, &copy_dirs);
        super::pool_forget_all(&self.storage, &forgotten);
    }

    /// Block `root` is aborting: its DDL undone, newest first, under the
    /// locks it still holds. A step that fails keeps its intent, so the next
    /// open finishes it.
    pub(crate) async fn block_ddl_abort(&self, root: TxId) {
        self.views.temporary.ended(root, false);
        #[cfg(feature = "db_branching")]
        if let Some(dir) = &self.location {
            crate::core::database::catalog::branch::block_ended(dir, u64::from(root), false);
        }
        let _undoing = self.undoing(root, 0);
        let _kept = KeptLocks(self, root);
        let Some((_, steps)) = self.block_ddl.remove(&root) else { return };
        // Boxed, here and in `block_ddl_rollback_to`: undoing a step reopens
        // tables, and that future (12 KB) held inline was part of every
        // caller's, the session loop's and each statement's among them,
        // which copy theirs whole whenever a layer wraps it. A block with no
        // DDL, nearly every block, never reaches it.
        // What the next open is to put back is swept by nobody until then.
        for step in &Box::pin(self.undo_steps(root, steps)).await {
            match &step.undo {
                Undo::Restore { copy, set, .. } if *set != FileSet::Schema => self.left_unopened(copy),
                Undo::Swapped { old_uid, .. } => self.left_unopened(&format!("__pt_{old_uid:016x}")),
                _ => {}
            }
        }
    }

    /// How many DDL steps block `root` has registered: what a savepoint set
    /// now rolls back to.
    pub(crate) fn block_ddl_len(&self, root: TxId) -> usize {
        self.block_ddl.get(&root).map_or(0, |s| s.len())
    }

    /// The statement that registered block `root`'s steps past `mark`
    /// failed with `sqlstate`: forgets each table it was to create and did
    /// not, so neither the block's rollback, a `ROLLBACK TO`, nor the next
    /// open drops a table the block never made. Run before either undo.
    ///
    /// Not made: there is no such table (a read-only refusal, a bad column
    /// type), or there is and the CREATE found it there (`42P07`): another
    /// session created it between [`Database::block_ddl_prepare`] and the
    /// statement's own lock, and its table must outlive this block. One the
    /// statement made before failing (a `CREATE TABLE AS` whose rows did not
    /// go in) exists with another code and is still dropped.
    pub(crate) fn block_ddl_unmade(&self, root: TxId, mark: usize, sqlstate: &str) {
        let Some(mut steps) = self.block_ddl.get_mut(&root) else { return };
        if steps.len() <= mark {
            return;
        }
        let tail = steps.split_off(mark);
        for step in tail {
            let unmade = match &step.undo {
                Undo::Drop { table } => {
                    sqlstate == "42P07" || !(self.has_table(table) || self.is_partitioned(table))
                }
                // The rename did not happen: the old name is still a table.
                Undo::Renamed { from, to } => self.relation(from).is_some() && self.relation(to).is_none(),
                // The rewrite never reached its commit point.
                Undo::Swapped { table, new_uid, .. } => {
                    self.partitioned_table(table).is_none_or(|t| t.uid() != *new_uid)
                }
                Undo::Restore { .. } | Undo::DropAtCommit { .. } => false,
            };
            if unmade {
                if let Some(path) = &step.intent {
                    let _ = super::rewrite::remove_intent(path);
                }
            } else {
                steps.push(step);
            }
        }
    }

    /// `ROLLBACK TO` a savepoint set when block `root` had `keep` steps: the
    /// steps after it undone, newest first. `Err` when one could not be:
    /// those steps stay registered (and their intents on disk), so the
    /// block's ROLLBACK, or the next open, tries them again; the caller must
    /// not let the block commit over them.
    pub(crate) async fn block_ddl_rollback_to(&self, root: TxId, keep: usize) -> Result<(), String> {
        let _undoing = self.undoing(root, keep);
        let undone = match self.block_ddl.get_mut(&root) {
            Some(mut steps) if steps.len() > keep => steps.split_off(keep),
            _ => return Ok(()),
        };
        let failed = Box::pin(self.undo_steps(root, undone)).await;
        if failed.is_empty() {
            return Ok(());
        }
        let tables: Vec<String> = failed
            .iter()
            .map(|s| match &s.undo {
                Undo::Restore { table, .. }
                | Undo::Drop { table }
                | Undo::DropAtCommit { table, .. }
                | Undo::Swapped { table, .. } => table.clone(),
                Undo::Renamed { from, .. } => from.clone(),
            })
            .collect();
        self.block_ddl.entry(root).or_default().extend(failed);
        Err(format!(
            "could not roll back the DDL on {} since the savepoint; the transaction must be rolled back",
            tables.join(", ")
        ))
    }

    /// Undoes `steps`, newest first; returns those that failed, oldest first.
    async fn undo_steps(&self, root: TxId, steps: Vec<Step>) -> Vec<Step> {
        let _unbroken = crate::core::cancel::unbroken();
        // A table's files held aside more than once in the block, with no
        // other step touching it between: undone in reverse, the earliest
        // copy is what the table ends as, and each later one was restored
        // (a reload, its indexes rebuilt) only to be replaced. An n8n
        // migration block held some tables aside 40 times, and its undo at
        // open took four minutes. A later copy is discarded instead.
        fn names(undo: &Undo) -> Vec<&str> {
            match undo {
                Undo::Restore { table, stem, .. } => vec![table.as_str(), stem.as_str()],
                Undo::Drop { table } | Undo::DropAtCommit { table, .. } | Undo::Swapped { table, .. } => vec![table.as_str()],
                Undo::Renamed { from, to } => vec![from.as_str(), to.as_str()],
            }
        }
        let mut superseded = vec![false; steps.len()];
        for i in 0..steps.len() {
            let Undo::Restore { table, set, stem, .. } = &steps[i].undo else { continue };
            for j in (0..i).rev() {
                let earlier = &steps[j].undo;
                if let Undo::Restore { table: t, set: s, stem: st, .. } = earlier
                    && t == table
                    && st == stem
                    && s.tag() == set.tag()
                {
                    superseded[i] = true;
                    break;
                }
                if names(earlier).iter().any(|n| *n == table.as_str() || *n == stem.as_str()) {
                    break;
                }
            }
        }
        let mut failed = Vec::new();
        for (index, step) in steps.into_iter().enumerate().rev() {
            if superseded[index] {
                #[cfg(feature = "columnar")]
                if let Some((key, previous)) = &step.relaid {
                    crate::core::columnar::store::restore_relaid(key, *previous);
                }
                if let Undo::Restore { copy, .. } = &step.undo {
                    let seed = self.seed_of(copy).await;
                    if discard_files_in(&seed, &self.storage, self.location.as_deref(), copy, RENAMED_SUFFIXES).await {
                        super::pool_forget(&self.storage, copy);
                    }
                }
                if let Some(path) = &step.intent {
                    let _ = super::rewrite::remove_intent(path);
                }
                continue;
            }
            let done = match &step.undo {
                Undo::Restore { table, copy, set, stem } => {
                    let (stem_c, copy_c, set_c) = (stem.clone(), copy.clone(), *set);
                    // The instance is retired by the reload (a partitioned
                    // one's every partition with its shell), so nothing
                    // writes the files while they are put back.
                    let restored = self
                        .reload_with(table, |_old| async move {
                            self.put_back(&stem_c, &copy_c, set_c).await.map_err(|e| e.to_string())
                        })
                        .await;
                    match restored {
                        Ok(()) => {
                            let seed = self.seed_of(copy).await;
                            if discard_files_in(&seed, &self.storage, self.location.as_deref(), copy, RENAMED_SUFFIXES).await {
                                super::pool_forget(&self.storage, copy);
                            }
                            true
                        }
                        Err(e) => {
                            error!("Could not roll back the block's DDL on \"{table}\": {e}; the next open finishes it");
                            false
                        }
                    }
                }
                // The table was never touched: nothing to undo.
                Undo::DropAtCommit { .. } => true,
                Undo::Swapped { table, old_uid, new_uid } => {
                    let old = step.hold.as_ref().map(|h| &*h.old);
                    match Box::pin(self.swap_back_partitioned(table, *old_uid, *new_uid, old)).await {
                        Ok(()) => true,
                        Err(e) => {
                            error!("Could not put \"{table}\" back as it was before its rewrite, for a block that rolled back: {e}");
                            false
                        }
                    }
                }
                Undo::Renamed { from, to } => match self.rename_back(root, from, to).await {
                    Ok(()) => true,
                    Err(e) => {
                        error!("Could not rename \"{to}\" back to \"{from}\" for a block that rolled back: {e}");
                        false
                    }
                },
                Undo::Drop { table } => match self.drop_table_for_rollback(table).await {
                    Ok(()) => true,
                    Err(e) => {
                        error!("Could not drop \"{table}\", created by a block that rolled back: {e}");
                        false
                    }
                },
            };
            if done {
                #[cfg(feature = "columnar")]
                if let Some((key, previous)) = &step.relaid {
                    crate::core::columnar::store::restore_relaid(key, *previous);
                }
                if let Some(path) = &step.intent {
                    let _ = super::rewrite::remove_intent(path);
                }
            } else {
                failed.push(step);
            }
        }
        failed.reverse();
        failed
    }

    /// Block `root`'s pending drop of `from` now drops `to`, in place (its
    /// position, its number, its intent file): the table it drops was
    /// renamed. `to`'s drop takes `CASCADE`: the drop was checked when it
    /// was issued, and a set-aside table's keys from others went then.
    fn retarget_pending_drop(&self, root: TxId, from: &str, to: &str) -> Result<(), String> {
        let Some(mut steps) = self.block_ddl.get_mut(&root) else { return Ok(()) };
        for step in steps.iter_mut() {
            let Undo::DropAtCommit { table, incarnation, .. } = &step.undo else { continue };
            if table != from {
                continue;
            }
            let undo = Undo::DropAtCommit {
                table: to.to_string(),
                sql: format!("DROP TABLE {} CASCADE", crate::core::rql::ctas::quote_ident(to)),
                incarnation: *incarnation,
            };
            if let Some(path) = &step.intent {
                super::rewrite::write_intent(path, &encode(root, &undo))
                    .map_err(|e| format!("could not record the block's pending drop of \"{to}\": {e}"))?;
            }
            step.undo = undo;
        }
        Ok(())
    }

    /// Undoes a block's rename of `from` to `to`: `to` renamed back, and the
    /// `SERIAL` counters of its sequences carried back to `from`'s names, as
    /// the rename carried them (`sequence::rename` keeps the larger, so a
    /// value handed out stays handed out: PostgreSQL's sequences do not roll
    /// back either). The floors of both names go, so the table's next insert
    /// raises the counter to its rows. Done already (a crash between the
    /// steps, or a rename that never happened) when `to` is gone and `from`
    /// is there.
    async fn rename_back(&self, root: TxId, from: &str, to: &str) -> io::Result<()> {
        if self.relation(to).is_none() {
            // Neither name is a table: nothing a rename could bring back,
            // now or at any later open (a table the block created and the
            // block's other undo steps dropped, or one dropped outside a
            // block since). Kept, the step was retried and failed at every
            // open, from a block of days before. Settled, and said.
            if self.relation(from).is_none() {
                log::warn!(
                    "A block's rename of \"{from}\" to \"{to}\" had nothing left to undo: neither is a table any more"
                );
            }
            return Ok(());
        }
        // A sequence another table's default names is shared, and stays.
        let owned = |name: &str| -> Vec<String> {
            let mut elsewhere = std::collections::HashSet::new();
            self.each_schema(|table, schema| {
                if table != from && table != to {
                    elsewhere.extend(crate::core::rql::sequence::named_by(&schema.defaults));
                }
            });
            self.schema_view(name)
                .map(|v| {
                    let schema = v.schema();
                    crate::core::rql::sequence::owned_by(name, &schema.fields, &schema.defaults, &elsewhere)
                })
                .unwrap_or_default()
        };
        let sequences = owned(to);
        self.rename_table(to, from).await?;
        // Its encrypted columns' entries follow it back (`set_aside` moved
        // them to the hidden name).
        crate::core::column_crypto::rename_table(self, to, from);
        // A drop the block still has pending of the renamed table follows
        // it back (a ROLLBACK TO undid a set-aside, `set_aside`).
        if let Err(e) = self.retarget_pending_drop(root, to, from) {
            error!("{e}");
        }
        carry_counters(self.id, &sequences, to, from);
        crate::core::rql::sequence::forget_table_floors(self.id, from);
        crate::core::rql::sequence::forget_table_floors(self.id, to);
        Ok(())
    }

    /// `copy`'s files of `set` over `stem`'s, as a failed rewrite's backup
    /// goes back (`rewrite::restore_from_backup`): both seeds real, or not
    /// at all.
    async fn put_back(&self, stem: &str, copy: &str, set: FileSet) -> io::Result<()> {
        let restore = super::rewrite::restore_from_backup(
            &self.db_io_pointers,
            &self.storage,
            &self.kv,
            &self.seeds,
            self.location.as_deref(),
            stem,
            copy,
            set,
        );
        match set {
            // The schema files go back over a live file set's names through
            // the database's seed, as a metadata change's backup does
            // (`reload_atomic_with`, `Ungated::SchemaRewrite`).
            FileSet::Schema => {
                crate::core::index_store::gated_io::ungated(
                    crate::core::index_store::gated_io::Ungated::SchemaRewrite,
                    restore,
                )
                .await
            }
            FileSet::Whole | FileSet::All => restore.await,
        }
    }
}

/// Block `root` has no schema change left to undo once this is dropped: its
/// table locks are an ordinary transaction's again (`Database::ddl_prepare`).
struct KeptLocks<'a>(&'a Database, TxId);

impl Drop for KeptLocks<'_> {
    fn drop(&mut self) {
        if self.0.transactions.outlives(self.1) {
            self.0.transactions.owner_released(self.1);
        }
    }
}

/// Moves each counter among `sequences` that is spelled `<from>_<column>_seq`
/// to `<to>_<column>_seq`, keeping the larger where both count.
fn carry_counters(database: u64, sequences: &[String], from: &str, to: &str) {
    // As the sequences are spelled, whatever the table's name holds.
    let prefix = format!("{}_", crate::core::sql_scan::stored_identifier(&from.to_ascii_lowercase()));
    for name in sequences {
        let Some(column) = name.strip_prefix(&prefix).and_then(|rest| rest.strip_suffix("_seq")) else { continue };
        crate::core::rql::sequence::rename(database, name, &crate::core::rql::sequence::sequence_name(to, column));
    }
}

/// A `CREATE TABLE` of a name block `root` has a drop pending for
/// (2026-11-12): the dropped table is set aside under a hidden name
/// ([`ASIDE_PREFIX`]) rather than dropped, so the name is free and a
/// ROLLBACK can still bring the table back. Run before, the drop could not
/// be undone, and a rolled-back block lost the table and its rows.
///
/// In order: its schema files, and those of every table whose foreign key
/// names it, held aside; those keys dropped, as the drop's `CASCADE` would
/// have dropped them (the drop was checked when issued: `CASCADE`, or no
/// other table's key names it); the rename; its own self-references
/// pointed at the hidden name; the `SERIAL` counters of its name forgotten,
/// so the new table starts its own; and its pending drop moved to the
/// hidden name, to run at the commit. An undo, newest first, renames it
/// back and puts those files back ([`Database::rename_back`]).
pub(crate) async fn set_aside(database: &rclite::Arc<Database>, root: TxId, name: &str) -> Result<(), String> {
    use crate::core::mvcc::table_locks::TableMode;
    // (As in `Database::ddl_prepare`.)
    database.transactions.owner_outlives(root);
    let Some(table) = database
        .block_drops_pending(root)
        .into_iter()
        .find(|p| p.eq_ignore_ascii_case(name))
    else {
        return Ok(());
    };
    let aside = format!("{ASIDE_PREFIX}{root}_{}", database.next_seq(root));
    let owner = crate::core::mvcc::owner::current();
    database.lock_names(&[(aside.clone(), TableMode::AccessExclusive)], owner).await?;
    let children = database.key_children(&table);
    for child in &children {
        database.relation_for(child, owner, TableMode::AccessExclusive).await?;
    }
    database.hold_aside(root, &table, FileSet::Schema).await?;
    for child in &children {
        database.hold_aside(root, child, FileSet::Schema).await?;
    }
    crate::core::rql::executor::drop_keys_naming(database, &table).await?;
    let lasting = database.survives_a_crash(&table);
    let renamed = Undo::Renamed { from: table.clone(), to: aside.clone() };
    database.register(root, renamed, lasting)?;
    database
        .rename_table(&table, &aside)
        .await
        .map_err(|e| format!("could not set \"{table}\" aside for the table created under its name: {e}"))?;
    // Its encrypted columns' entries go with it: left under the name, the
    // new table would have been taken to have them, and a rollback's drop
    // of the new table forgot them, the old table's keys with them.
    crate::core::column_crypto::rename_table(database, &table, &aside);
    // Its pending drop follows it, in place: where the DROP was, so a
    // ROLLBACK TO a savepoint set between the DROP and this CREATE undoes
    // the rename (which points the drop back, `rename_back`) and keeps the
    // drop, as PostgreSQL keeps it.
    database.retarget_pending_drop(root, &table, &aside)?;
    // Its own keys follow it; no other table's names it any more.
    let changed = crate::core::rql::column_declarations::retarget_parent(database, &table, &aside).await?;
    for other in changed {
        database.reload_table(&other).await.map_err(|e| e.to_string())?;
    }
    let mut elsewhere = std::collections::HashSet::new();
    database.each_schema(|t, schema| {
        if t != aside {
            elsewhere.extend(crate::core::rql::sequence::named_by(&schema.defaults));
        }
    });
    if let Some(view) = database.schema_view(&aside) {
        let schema = view.schema();
        let owned = crate::core::rql::sequence::owned_by(&table, &schema.fields, &schema.defaults, &elsewhere);
        // Kept under the hidden name: the new table's start from 1, a
        // rollback carries these back, and the hidden table's drop at the
        // commit forgets them, as a drop forgets what it owns.
        carry_counters(database.id, &owned, &table, &aside);
    }
    crate::core::rql::sequence::forget_table_floors(database.id, &table);
    Ok(())
}

/// What [`recover_files`] leaves for the open database
/// ([`Database::finish_block_ddl_recovery`]), newest first.
pub(super) enum Recovered {
    /// A table a block that did not commit created: dropped.
    Drop(PathBuf, String),
    /// A drop a committed block deferred to its commit, which a crash may
    /// have cut short: finished if the table is still the one dropped.
    DropCommitted(PathBuf, String, u128),
    /// Every step of a block that did not commit and renamed a table:
    /// undone, newest first, as its ROLLBACK would have. Its held schema
    /// files are under the name the rename back restores, so they cannot go
    /// back before the database is open.
    Undo(TxId, Vec<Step>),
}

/// At open, before any table opens: the intents a crash left. Those of a
/// transaction whose commit is recorded are discarded; a copy of one that did
/// not is put back over its table. A table such a transaction created, a
/// committed deferred drop, and every step of a transaction that renamed a
/// table, are left for once the database is open ([`Recovered`]).
///
/// A partitioned rewrite's catalogue move ([`Undo::Swapped`]) is settled
/// here for every transaction, renaming or not, and before the startup
/// reaper, which deletes the uid the catalogue does not name: one that did
/// not commit has its row moved back to the old uid (by uid alone; the
/// block may have renamed the table since), and `tables` follows, so the
/// old table opens and the reaper takes the new uid; one that did leaves
/// the old uid to the reaper. A move back that fails names the old uid and
/// the new in `spared` (old, new): the reaper keeps the old, the intent stays
/// for the next start to try again, and the table, still at the new uid,
/// opens refused, since a write to it would be lost when that try succeeds.
#[allow(clippy::too_many_arguments)]
pub(super) async fn recover_files(
    io_pointers: &rclite::Arc<crate::core::storage_providers::backend::DbStorageProvider>,
    io_rows: &rclite::Arc<crate::core::storage_providers::backend::DbStorageProvider>,
    io_schema: &rclite::Arc<crate::core::storage_providers::backend::DbStorageProvider>,
    pool: &super::StoragePool,
    kv: &super::KvStores,
    seeds: &super::SeedCache,
    tables: &mut [(String, u64)],
    spared: &mut Vec<(u64, u64)>,
    outcome: impl Fn(TxId) -> std::io::Result<bool>,
) -> Vec<Recovered> {
    let mut later = Vec::new();
    let Some(root) = io_pointers.get_location() else { return later };
    let Ok(entries) = std::fs::read_dir(&root) else { return later };
    let mut paths: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(INTENT_PREFIX))
                && p.extension().is_some_and(|x| x == INTENT_EXTENSION)
        })
        .collect();
    // Newest first: by name, the transaction and then the step.
    paths.sort();
    paths.reverse();
    let mut intents: Vec<(PathBuf, TxId, Undo)> = Vec::new();
    for path in paths {
        match std::fs::read_to_string(&path).ok().and_then(|t| decode(&t)) {
            Some((tx, undo)) => intents.push((path, tx, undo)),
            None => warn!("Malformed block DDL intent {}; leaving it in place", path.display()),
        }
    }
    // How each ended, asked once. Not readable, its intents stay as they are
    // for the next start, as one whose move back fails does: undone or
    // discarded on a guess, a table would lose what it holds.
    let mut ended: std::collections::HashMap<TxId, bool> = std::collections::HashMap::new();
    intents.retain(|(path, tx, undo)| {
        if ended.contains_key(tx) {
            return true;
        }
        match outcome(*tx) {
            Ok(committed) => {
                ended.insert(*tx, committed);
                true
            }
            Err(e) => {
                error!("How transaction {tx} ended could not be read ({e}); leaving its DDL intent {} in place", path.display());
                if let Undo::Swapped { old_uid, new_uid, .. } = undo {
                    spared.push((*old_uid, *new_uid));
                }
                false
            }
        }
    });
    let committed = |tx: TxId| ended.get(&tx).copied().unwrap_or(false);
    // The transactions undone whole once open: uncommitted, and renamed.
    let renaming: std::collections::HashSet<TxId> = intents
        .iter()
        .filter(|(_, tx, undo)| matches!(undo, Undo::Renamed { .. }) && !committed(*tx))
        .map(|(_, tx, _)| *tx)
        .collect();
    let mut groups: std::collections::HashMap<TxId, Vec<Step>> = std::collections::HashMap::new();
    // Each such transaction's place in `later`: where its newest intent is.
    let mut placed: Vec<(usize, TxId)> = Vec::new();
    for (path, tx, undo) in intents {
        if let Undo::Swapped { table, old_uid, new_uid } = &undo {
            let done = if committed(tx) {
                true
            } else {
                #[cfg(test)]
                let moved = if swap_back_hooks::fails(std::path::Path::new(&root)) {
                    Err(std::io::Error::other("injected by a test"))
                } else {
                    super::swap_catalogue_uid_in(io_pointers, io_rows, io_schema, None, *new_uid, *old_uid).await
                };
                #[cfg(not(test))]
                let moved = super::swap_catalogue_uid_in(io_pointers, io_rows, io_schema, None, *new_uid, *old_uid).await;
                match moved {
                    Ok(moved) => {
                        if let Some(name) = moved {
                            info!("Putting \"{name}\" back as it was before its rewrite: transaction {tx} did not commit before a crash");
                        }
                        for (_, uid) in tables.iter_mut() {
                            if *uid == *new_uid {
                                *uid = *old_uid;
                            }
                        }
                        true
                    }
                    Err(e) => {
                        // The old uid's files are what the next try needs:
                        // the reaper must not take them for unnamed.
                        error!("Could not put \"{table}\" back as it was before its rewrite after a crash: {e}");
                        spared.push((*old_uid, *new_uid));
                        false
                    }
                }
            };
            if done {
                let _ = super::rewrite::remove_intent(&path);
            }
            continue;
        }
        if renaming.contains(&tx) {
            let group = groups.entry(tx).or_default();
            if group.is_empty() {
                placed.push((later.len(), tx));
                later.push(Recovered::Undo(tx, Vec::new()));
            }
            // Newest first here; reversed below, as `undo_steps` takes them.
            group.push(Step {
                undo,
                intent: Some(path),
                seq: 0,
                hold: None,
                _pause: None,
                local: false,
                #[cfg(feature = "columnar")]
                relaid: None,
                loses: false,
            });
            continue;
        }
        let done = match (&undo, committed(tx)) {
            (Undo::Restore { copy, .. }, true) => {
                let seed = super::seed_in(io_pointers, pool, kv, seeds, copy).await;
                discard_files_in(&seed, pool, Some(&root), copy, RENAMED_SUFFIXES).await
            }
            (Undo::Drop { .. }, true) | (Undo::Renamed { .. }, _) | (Undo::Swapped { .. }, _) => true,
            // The block never got to its commit: the table was not touched.
            (Undo::DropAtCommit { .. }, false) => true,
            (Undo::DropAtCommit { table, incarnation, .. }, true) => {
                later.push(Recovered::DropCommitted(path.clone(), table.clone(), *incarnation));
                continue;
            }
            (Undo::Restore { table, copy, set, stem }, false) => {
                info!("Restoring \"{table}\": DDL of transaction {tx} did not commit before a crash");
                match super::rewrite::restore_from_backup(io_pointers, pool, kv, seeds, Some(&root), stem, copy, *set).await {
                    Ok(()) => {
                        let copy_seed = super::seed_in(io_pointers, pool, kv, seeds, copy).await;
                        discard_files_in(&copy_seed, pool, Some(&root), copy, RENAMED_SUFFIXES).await || true
                    }
                    Err(e) => {
                        error!("Could not restore \"{table}\" after a crash: {e}");
                        false
                    }
                }
            }
            (Undo::Drop { table }, false) => {
                later.push(Recovered::Drop(path.clone(), table.clone()));
                continue;
            }
        };
        if done {
            let _ = super::rewrite::remove_intent(&path);
        }
    }
    for (at, tx) in placed {
        let mut group = groups.remove(&tx).unwrap_or_default();
        group.reverse();
        later[at] = Recovered::Undo(tx, group);
    }
    later
}

/// The copies of tables' rows that intents still in `root` are to put back
/// at a later start: those whose restore failed, or of whose transaction it
/// is not known (`outcome`) that it committed.
pub(super) fn copies_waiting(root: &str, outcome: impl Fn(TxId) -> std::io::Result<bool>) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(root) else { return Vec::new() };
    let paths = entries.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| {
        p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(INTENT_PREFIX))
            && p.extension().is_some_and(|x| x == INTENT_EXTENSION)
    });
    paths
        .filter_map(|p| match std::fs::read_to_string(&p).ok().and_then(|text| decode(&text))? {
            (tx, Undo::Restore { copy, set, .. }) if set != FileSet::Schema && !matches!(outcome(tx), Ok(true)) => Some(copy),
            _ => None,
        })
        .collect()
}

impl Database {
    /// The second half of [`recover_files`], once the database is open, in
    /// the order it gave.
    pub(super) async fn finish_block_ddl_recovery(&self, later: Vec<Recovered>) {
        for item in later {
            match item {
                Recovered::Drop(path, table) => {
                    info!("Dropping \"{table}\": created by a transaction that did not commit before a crash");
                    if self.relation(&table).is_some() {
                        if let Err(e) = self.drop_table_for_rollback(&table).await {
                            error!("Could not drop \"{table}\" after a crash: {e}");
                            continue;
                        }
                    }
                    let _ = super::rewrite::remove_intent(&path);
                }
                Recovered::DropCommitted(path, table, incarnation) => {
                    match self.finish_committed_drop(&table, incarnation).await {
                        Ok(()) => {
                            let _ = super::rewrite::remove_intent(&path);
                        }
                        Err(e) => error!("Could not finish the committed drop of \"{table}\" after a crash: {e}"),
                    }
                }
                Recovered::Undo(tx, steps) => {
                    info!("Undoing the DDL of transaction {tx}, which renamed a table and did not commit before a crash");
                    for failed in self.undo_steps(tx, steps).await {
                        error!("A step of it could not be undone and stays for the next open: {:?}", failed.undo);
                    }
                }
            }
        }
    }

    /// A drop a block committed and a crash cut short: finished when the
    /// table is still the one the block dropped (its incarnation; 0 records
    /// none and goes by the name), with the keys other tables' rows hold on
    /// it, as its `CASCADE` dropped them (one without was checked to have
    /// none). A table created under the name since is left alone.
    async fn finish_committed_drop(&self, table: &str, incarnation: u128) -> io::Result<()> {
        if self.relation(table).is_none() {
            if !self.is_unopened(table) {
                return Ok(());
            }
            // Its files cannot say whether it is the one: the intent stays
            // for the start that opens it. Taken away here, the table the
            // block dropped was back with its disk.
            if incarnation != 0 {
                return Err(io::Error::other(format!(
                    "it is not open; the start that opens it drops it, or DROP TABLE {} FORCE does now",
                    crate::core::rql::ctas::quote_ident(table)
                )));
            }
            return self.drop_unopened(table, false).await.map(drop);
        }
        if incarnation != 0 && self.incarnation_of(table) != incarnation {
            info!("Not dropping \"{table}\": the table under that name is not the one a committed block dropped");
            return Ok(());
        }
        info!("Dropping \"{table}\": a committed block dropped it and a crash came before the drop ran");
        for child in self.key_children(table) {
            let parent = table.to_string();
            self.reload_with(&child, |old| async move {
                crate::core::rql::foreign_key::remove_referencing(old.io_schema.clone(), &parent)
                    .await
                    .map(drop)
                    .map_err(|e| e.to_string())
            })
            .await
            .map_err(|failure| io::Error::other(format!("the keys of \"{child}\" naming it: {failure}")))?;
        }
        self.drop_table_for_rollback(table).await
    }
}

/// Test-only: makes the recovery's move back of a partitioned rewrite
/// ([`Undo::Swapped`]) fail for the database at a directory, until disarmed.
#[cfg(test)]
pub(crate) mod swap_back_hooks {
    use std::path::{Path, PathBuf};

    static ARMED: parking_lot::Mutex<Vec<PathBuf>> = parking_lot::Mutex::new(Vec::new());

    pub(crate) fn fail_recovery_swap_back(dir: &Path) {
        ARMED.lock().push(dir.to_path_buf());
    }

    pub(crate) fn disarm(dir: &Path) {
        ARMED.lock().retain(|d| d != dir);
    }

    pub(super) fn fails(location: &Path) -> bool {
        ARMED.lock().iter().any(|d| location.starts_with(d) || d.starts_with(location))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when an exclusion of an expression, which adds a stored column,
    /// is taken for a change of the schema files alone.
    #[test]
    fn an_exclusion_of_an_expression_writes_rows() {
        assert!(declares_alone("ALTER TABLE t ADD EXCLUDE (a WITH =)", true));
        assert!(!declares_alone("ALTER TABLE t ADD EXCLUDE (lower(a) WITH =)", true));
        assert!(!declares_alone("ALTER TABLE t ADD CONSTRAINT c EXCLUDE (a WITH =, (b + 1) WITH =)", true));
    }

    /// Breaks when a copy a later start may put back is not told of, or one
    /// it will not is.
    #[test]
    fn the_copies_a_later_start_puts_back_are_told() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        // (Transaction 9 cannot be read; 7 committed.)
        for (tx, set) in [(5, FileSet::Whole), (6, FileSet::Schema), (7, FileSet::Whole), (8, FileSet::All), (9, FileSet::Whole)] {
            let undo = Undo::Restore { table: "t".into(), copy: format!("{COPY_PREFIX}{tx}_0_t"), set, stem: "t".into() };
            super::super::rewrite::write_intent(&intent_path(&root, tx, 0), &encode(tx, &undo)).unwrap();
        }
        super::super::rewrite::write_intent(&intent_path(&root, 5, 1), &encode(5, &Undo::Drop { table: "u".into() })).unwrap();
        let outcome = |tx: TxId| if tx == 9 { Err(std::io::Error::other("unreadable")) } else { Ok(tx == 7) };
        let mut copies = copies_waiting(&root, outcome);
        copies.sort();
        assert_eq!(copies, ["__txb_5_0_t", "__txb_8_0_t", "__txb_9_0_t"]);
    }

    /// Breaks when a text or a quoted name that reads as words of the
    /// statement leaves it without an undo.
    #[tokio::test]
    async fn a_text_has_no_words_of_the_statement() {
        let db = crate::replication::test_support::in_memory_database().await;
        for sql in [
            "ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'a PARTITION b'",
            "ALTER TABLE t ADD COLUMN c TEXT DEFAULT ' it''s RENAME TO  SET TABLESPACE'",
            "ALTER TABLE t ADD COLUMN \"a PARTITION b\" INT",
            "ALTER TABLE t ADD COLUMN c TEXT DEFAULT $x$ PARTITION REFERENCES other $x$",
        ] {
            let (existing, created) = targets(&db, sql).unwrap_or_else(|| panic!("{sql}"));
            assert_eq!(existing.into_iter().map(|(t, _)| t).collect::<Vec<_>>(), ["t"], "{sql}");
            assert!(created.is_empty());
        }
        for sql in [
            "ALTER TABLE t RENAME TO u",
            "ALTER TABLE t MERGE PARTITION a",
            "ALTER TABLE t PARTITION BY HASH (id)",
            "ALTER TABLE ONLY t ATTACH PARTITION a DEFAULT",
            "ALTER TABLE \"t\" DETACH PARTITION a",
            "ALTER TABLE t\n  PARTITION BY HASH (id)",
            "ALTER TABLE t\tPARTITION  BY\nHASH(id)",
            "CREATE INDEX i ON t USING partition (id)",
            "CREATE INDEX i ON t\nUSING partition (id)",
            "CREATE INDEX ON t USING\t partition(id)",
        ] {
            assert!(targets(&db, sql).is_none(), "{sql}");
        }
        // A column of the name, and what is done beside a tablespace: each was
        // made at once, and stayed when its block was rolled back.
        for sql in [
            "ALTER TABLE t ADD COLUMN partition INT",
            "ALTER TABLE t ADD PRIMARY KEY ( partition )",
            "ALTER TABLE t ADD COLUMN c INT, SET TABLESPACE pg_default",
        ] {
            assert_eq!(targets(&db, sql).map(|(existing, _)| existing.len()), Some(1), "{sql}");
        }
        assert!(targets(&db, "ALTER TABLE t SET TABLESPACE pg_default").is_some_and(|(e, c)| e.is_empty() && c.is_empty()));
        assert_eq!(emptied_quotes("é 'a' \"b\" $1 $$c$$ d", false), "é '' \"b\" $1 '' d");
    }

    #[test]
    fn an_intent_round_trips_and_a_torn_one_does_not_parse() {
        for undo in [
            Undo::Restore { table: "t".into(), copy: format!("{COPY_PREFIX}7_0_t"), set: FileSet::Whole, stem: "t".into() },
            Undo::Restore { table: "t".into(), copy: format!("{COPY_PREFIX}7_1_t"), set: FileSet::Schema, stem: "t".into() },
            Undo::Restore {
                table: "p".into(),
                copy: format!("{COPY_PREFIX}7_2___pt_9"),
                set: FileSet::Schema,
                stem: "__pt_9".into(),
            },
            Undo::Restore { table: "t".into(), copy: format!("{COPY_PREFIX}7_4_t"), set: FileSet::All, stem: "t".into() },
            Undo::Drop { table: "new_t".into() },
            Undo::DropAtCommit {
                table: "gone".into(),
                sql: format!("DROP TABLE {}", crate::core::rql::ctas::quote_ident("gone")),
                incarnation: 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210,
            },
            Undo::Renamed { from: "t".into(), to: format!("{ASIDE_PREFIX}7_3") },
        ] {
            let text = encode(7, &undo);
            assert_eq!(decode(&text), Some((7, undo.clone())));
            for cut in 0..text.len() {
                assert_eq!(decode(&text[..cut]), None, "a cut at {cut} parsed");
            }
        }
        assert_eq!(
            decode(&encode(
                7,
                &Undo::Restore { table: "t".into(), copy: "elsewhere".into(), set: FileSet::Whole, stem: "t".into() }
            )),
            None
        );
    }

    /// An intent the first version wrote (three fields) reads as a whole
    /// plain table's restore, so a crash across the upgrade still undoes it.
    #[test]
    fn a_first_version_intent_reads_as_a_whole_restore() {
        let body = format!("7\nrestore\tt\t{COPY_PREFIX}7_0_t");
        let text = format!("{body}\n{:016x}\n", crate::core::wal::file_id_for_name(&body));
        assert_eq!(
            decode(&text),
            Some((
                7,
                Undo::Restore { table: "t".into(), copy: format!("{COPY_PREFIX}7_0_t"), set: FileSet::Whole, stem: "t".into() }
            ))
        );
        assert_eq!(text, encode(7, &Undo::Restore {
            table: "t".into(),
            copy: format!("{COPY_PREFIX}7_0_t"),
            set: FileSet::Whole,
            stem: "t".into()
        }));
    }
}

//! Table-level `UNIQUE` constraints, including composite ones.
//!
//! # Why this exists alongside `SchemaField::is_unique`
//!
//! A single-column `UNIQUE` written inline on a column definition is recorded
//! on the field itself, and [`Table::check_unique`] enforces it. That flag has
//! nowhere to put a constraint spanning *several* columns: `UNIQUE (a, b)`
//! forbids repeating the pair while allowing either column to repeat on its
//! own, so setting the flag on both would reject rows the constraint permits —
//! a stricter database than the one that was asked for.
//!
//! So table-level constraints live in a sidecar of their own, the same shape as
//! the foreign-key sidecar next to it: a fixed-stride array of named records
//! with a tombstone byte, written once and re-read when the table is loaded.
//! That also gives `ALTER TABLE … ADD CONSTRAINT … UNIQUE (…)` somewhere to put
//! a constraint added after the table was created, which a schema field —
//! written at column-creation time — does not.
//!
//! # What a constraint means when a column is NULL
//!
//! PostgreSQL's default is `NULLS DISTINCT`: two rows whose key contains a
//! `NULL` never conflict, however many times the same combination appears, so
//! a nullable column under a unique constraint behaves the way an application
//! expects.
//!
//! Under `NULLS NOT DISTINCT` ([`UniqueKey::nulls_equal`]) a `NULL` equals a
//! `NULL` and nothing else. The key is then its columns and the NULL flags of
//! those that have one (`Table::key_tuple`), compared like any other.
//!
//! # Partial keys
//!
//! `CREATE UNIQUE INDEX … ON t (cols) WHERE pred` is a key with a predicate:
//! the columns must be unique among the rows that satisfy `pred`, and a row
//! outside it constrains nothing. A soft delete (`SET deleted_at = now()`
//! under `WHERE deleted_at IS NULL`) is the common case, and it frees the key.
//!
//! The predicate is evaluated as a `WHERE` is: a row is inside only when the
//! predicate is *true*, so a NULL comparison leaves the row out. It is lowered
//! against the whole schema, companions included, so that `deleted_at IS
//! NULL` reads the column's NULL flag. Lowered against the visible columns
//! alone, the rewriter takes every column to be NOT NULL and folds that test
//! to false, which would have made the index cover nothing.
//!
//! A partial key takes two records in the sidecar: the key itself, flagged
//! partial, and the predicate's text right behind it. Both flags are non-zero
//! in the byte older builds read as the tombstone, so a build that predates
//! partial keys skips them rather than enforcing the key over every row.
//!
//! Only the uniqueness is partial. The index the key brings (see
//! [`crate::core::index::for_schema`]) holds every row, so the planner may use
//! it for any query, as it would any other index: it can never miss a row a
//! query asks for.
//!
//! # A unique index is not a constraint
//!
//! `CREATE UNIQUE INDEX` is kept as a key too, and PostgreSQL tells the two
//! apart: an index has no `pg_constraint` row, `DROP INDEX` drops it, and
//! `ALTER TABLE … DROP CONSTRAINT` does not know it (42704). A key records
//! which it was ([`UniqueKey::from_index`]) in the last byte of its name slot,
//! which a name never reaches (at most 128 bytes, then a NUL that a reader
//! never needs). A build that predates the mark ignores the byte and reads the
//! key as a constraint, which is what every key written before the mark is.

use std::io;

use rclite::Arc;

use crate::core::rql::foreign_key::{Deferral, parse_deferral};
use crate::core::storage_providers::traits::StorageIO;

/// Columns one constraint may span.
///
/// A fixed stride is what lets the sidecar be read as an array, so the width
/// has to be decided up front. Eight is past anything a real composite key
/// uses, and the unused slots cost a kilobyte per constraint on disk and
/// nothing at all at runtime.
pub const MAX_COLUMNS: usize = 8;

/// Bytes one persisted constraint occupies: the constraint name, then eight
/// column-name slots, then the column count and the tombstone.
pub const UNIQUE_KEY_SIZE: u64 = 129 + 129 * MAX_COLUMNS as u64 + 2;

/// Longest predicate a partial key can store: the column slots of one record.
pub const MAX_PREDICATE_LEN: usize = 129 * MAX_COLUMNS;

/// The flag byte of a record. Older builds read any non-zero value as a
/// tombstone, which is what keeps them from mistaking a partial key for a
/// full one.
const FLAG_LIVE: u8 = 0;
const FLAG_DELETED: u8 = 1;
const FLAG_PARTIAL: u8 = 2;
const FLAG_PREDICATE: u8 = 3;

/// Where a key's record says what it is: the last byte of the name slot,
/// which [`write_name`] never fills. One byte, one of the three values
/// below; a build that predates it reads the name up to its NUL and nothing
/// here.
const ORIGIN_AT: usize = 128;
/// A constraint (`UNIQUE`, or a primary key from before [`ORIGIN_PRIMARY`]):
/// what every record written before the byte was used holds there.
const ORIGIN_CONSTRAINT: u8 = 0;
/// Made by `CREATE UNIQUE INDEX` ([`UniqueKey::from_index`]).
const ORIGIN_INDEX: u8 = 1;
/// The table's primary key ([`UniqueKey::primary`]).
const ORIGIN_PRIMARY: u8 = 2;
/// Beside the first two: `NULLS NOT DISTINCT` ([`UniqueKey::nulls_equal`]).
/// A build that does not know it takes the key for a plain one, so the
/// directory is marked before the first such record is written
/// (`incompat::UNIQUE_NULLS_V1`).
const ORIGIN_NULLS_EQUAL: u8 = 0x10;
/// An exclusion constraint ([`UniqueKey::exclusion`]): its method is in the
/// two bits of [`super::exclusion::Method::bits`], and the operator of each
/// column in the last byte of the column's slot, which a name never reaches
/// either. A build that does not know it would hold its columns unique, so
/// the directory is marked first (`incompat::EXCLUSION_V1`).
const ORIGIN_EXCLUSION: u8 = 0x20;

/// Where a key says when it is checked ([`UniqueKey::deferral`]): the last
/// byte of its first column's slot, which a build that predates it does not
/// read: it checks the key at once.
const DEFERRAL_AT: usize = 129 + 128;
const DEFERRABLE: u8 = 0x40;
const INITIALLY_DEFERRED: u8 = 0x80;

/// The words [`crate::core::rql::lexer_alter::unique_index_as_constraint`]
/// writes after a key's column list to say the key is an index: `ALTER TABLE
/// t ADD CONSTRAINT i UNIQUE (a) AS INDEX`. Not PostgreSQL syntax, like the
/// `WHERE` a partial key carries; it travels with the statement's text, so a
/// replica keeps the mark too.
pub const AS_INDEX: &str = "AS INDEX";

/// One table-level `UNIQUE` constraint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueKey {
    pub name: String,
    /// The columns the constraint spans, in the order written. One column is
    /// an ordinary unique constraint; several make a composite one.
    pub columns: Vec<String>,
    pub is_deleted: bool,
    /// The `WHERE` of a partial unique index, as written. `None` for an
    /// ordinary constraint, which covers every row.
    pub predicate: Option<String>,
    /// The predicate compiled against the table's columns, made on first use.
    pub compiled: CompiledPredicate,
    /// Made by `CREATE UNIQUE INDEX` rather than declared as a constraint:
    /// `DROP INDEX` drops it, `DROP CONSTRAINT` does not know it, and the
    /// catalogues list an index with no constraint. A key stored before the
    /// mark existed reads `false`, a constraint, as it always did.
    pub from_index: bool,
    /// The table's primary key, whatever it is called.
    ///
    /// A primary key used to be told from a UNIQUE by its name,
    /// `<table>_pkey`, alone, so it could not be renamed and a composite one
    /// could not be given a name of its own. Kept in the record's origin
    /// byte ([`ORIGIN_PRIMARY`]), which a build that predates it does not
    /// read: it sees the name, the columns and a live UNIQUE, and enforces
    /// the key. A record written before the mark has none, and is still
    /// known by its name ([`primary_key_of`]). Never set with
    /// [`Self::from_index`]: a key is one or the other.
    pub primary: bool,
    /// `NULLS NOT DISTINCT`: two rows with a NULL in the same columns, and
    /// the same values in the others, conflict. Never of a primary key.
    pub nulls_equal: bool,
    /// An `EXCLUDE` constraint: how its columns are compared. `None` for a
    /// key, whose columns are unique together.
    pub exclusion: Option<super::exclusion::Exclusion>,
    /// `DEFERRABLE` / `INITIALLY DEFERRED`: the key is checked as the
    /// statement ends, or at COMMIT (`deferred_constraints`).
    pub deferral: Deferral,
}

/// A partial key's predicate, compiled once per loaded schema.
///
/// A clone starts empty rather than sharing the compiled form: the condition
/// names columns by `write_order`, and a clone may be carried into a table
/// whose columns are numbered differently (an `ALTER` rewrite does exactly
/// that). Compiling again there costs one parse; sharing would read the wrong
/// columns.
///
/// The flag records that a predicate which does not compile has been reported.
/// The check runs on every write, and a warning per row buried the one line
/// that mattered.
#[derive(Default)]
pub struct CompiledPredicate(
    std::sync::OnceLock<Result<crate::core::rql::expr::Cond, String>>,
    std::sync::atomic::AtomicBool,
);

impl CompiledPredicate {
    /// True the first time it is asked, and false from then on.
    fn first_report(&self) -> bool {
        !self.1.swap(true, std::sync::atomic::Ordering::Relaxed)
    }
}

impl Clone for CompiledPredicate {
    fn clone(&self) -> Self {
        CompiledPredicate::default()
    }
}

impl PartialEq for CompiledPredicate {
    fn eq(&self, _: &Self) -> bool {
        // A cache: two keys with the same predicate text are the same key.
        true
    }
}

impl Eq for CompiledPredicate {}

impl std::fmt::Debug for CompiledPredicate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CompiledPredicate")
    }
}

/// Compiles a partial key's predicate against a table's columns.
///
/// Lowered by the same rewriter a `WHERE` goes through, against the whole
/// schema, so a nullable column is guarded by its companion and `IS NULL`
/// reads the flag; see the module notes for what goes wrong otherwise. What
/// the rewriter does not read (a function call, a cast, a `CASE`) is read as
/// a `CHECK` of it is, its columns and their flags from the row. What neither
/// reads is an error, which `CREATE UNIQUE INDEX` reports rather than storing
/// a key it could not enforce.
pub fn compile_predicate(
    text: &str,
    fields: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
) -> Result<crate::core::rql::expr::Cond, String> {
    let live: Vec<crate::core::row::schema::SchemaField> =
        fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    let live_sv: smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]> =
        live.iter().cloned().collect();
    let lowered = crate::core::tokenizer::predicate_rewrite::rewrite_where(text, &live_sv);
    let refused = match lowered {
        Ok(lowered) => match crate::core::rql::expr::parse_cond(&lowered, &live) {
            Ok(cond) => return Ok(cond),
            Err(e) => format!("the predicate '{}' is not supported in a unique index: {}", text, e),
        },
        Err(e) => e,
    };
    predicate_as_written(text, &live_sv).ok_or(refused)
}

/// The predicate read as the condition it is written as (`compile_check`'s
/// last reader), where every part of it is evaluated as in a query.
fn predicate_as_written(
    text: &str,
    live: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
) -> Option<crate::core::rql::expr::Cond> {
    use crate::core::rql::{check, executor, expr};
    // An older table's `character(n)` is compared with its blanks, and some
    // patterns are not matched as PostgreSQL does: a CHECK of either is kept
    // unenforced, which a key may not be.
    // Nor one that asks the clock or the session: it says another thing of
    // the same row later.
    if crate::core::sql_scan::contains_ignore_ascii_case(text, b"bpchar")
        || super::table_defaults::holds_a_query(text)
        || super::generated::is_volatile(text)
    {
        return None;
    }
    let normal = check::normalize_over(text, live);
    if executor::unsupported_check_pattern(&normal).is_some() {
        return None;
    }
    let visible = crate::core::rql::nullable::visible_fields(live);
    expr::parse_cond(&normal, &visible)
        .or_else(|_| expr::parse_cond(&check::bare_regex_calls(&normal), &visible))
        .ok()
        // A call or a CASE that gives a boolean. (A column alone was read
        // above, if it is one.)
        .or_else(|| normal.contains('(').then(|| expr::parse_cond(&format!("({normal}) = TRUE"), &visible).ok()).flatten())
}

impl UniqueKey {
    /// An ordinary constraint over `columns`.
    pub fn new(name: String, columns: Vec<String>) -> Self {
        UniqueKey {
            name,
            columns,
            is_deleted: false,
            predicate: None,
            compiled: CompiledPredicate::default(),
            from_index: false,
            primary: false,
            nulls_equal: false,
            exclusion: None,
            deferral: Deferral::NotDeferrable,
        }
    }

    /// Whether its columns name one row at most of the whole table (NULLs
    /// aside), which is what a plan, a foreign key or an `ON CONFLICT
    /// (columns)` takes a key for: not a partial key, nor an exclusion
    /// constraint.
    pub fn is_whole(&self) -> bool {
        self.predicate.is_none() && self.exclusion.is_none()
    }

    /// Whether `DROP INDEX` drops this key: one `CREATE UNIQUE INDEX` made. A
    /// partial key always counts, as one written before the mark existed
    /// still is: only `CREATE UNIQUE INDEX` ever made one.
    pub fn is_index(&self) -> bool {
        self.from_index || (self.predicate.is_some() && self.exclusion.is_none())
    }

    /// The predicate, compiled against `fields`; `Ok(None)` for a key that
    /// covers every row. The fields must be the ones of the schema this key
    /// belongs to: the compiled form is kept for the life of the key.
    pub fn condition(
        &self,
        fields: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
    ) -> Result<Option<&crate::core::rql::expr::Cond>, String> {
        crate::core::stack_limit::check()?;
        let Some(text) = self.predicate.as_deref() else {
            return Ok(None);
        };
        let compiled = match self.compiled.0.get() {
            Some(compiled) => compiled,
            None => {
                let compiled = compile_predicate(text, fields);
                // One whose reading ended with its statement says nothing of
                // the predicate, and is not kept.
                if compiled.is_err()
                    && let Some(ended) = crate::core::cancel::ended_reading()
                {
                    return Err(ended.to_string());
                }
                self.compiled.0.get_or_init(|| compiled)
            }
        };
        match compiled {
            Ok(cond) => Ok(Some(cond)),
            Err(e) => Err(e.clone()),
        }
    }

    /// Whether `row` is one the key constrains: always for an ordinary key,
    /// and for a partial one when its predicate is true of the row. `row`
    /// must carry every column the predicate reads, companions included,
    /// keyed by `write_order`; a column it lacks reads as NULL.
    pub fn covers(
        &self,
        row: &crate::core::row::row::Row,
        fields: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
    ) -> Result<bool, String> {
        match self.condition(fields)? {
            None => Ok(true),
            Some(cond) => crate::core::rql::expr::eval_cond(cond, row, fields),
        }
    }

    /// The columns, by `write_order`, whose value can move a row into or out
    /// of the predicate: the ones it reads, and each one's other half of a
    /// value and its NULL flag. A statement assigning `deleted_at = NULL` may
    /// carry either half, and the lowered predicate reads only the flag, so
    /// both are listed or an undelete could slip past the check unseen.
    pub fn predicate_columns(
        &self,
        fields: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
    ) -> Result<smallvec::SmallVec<[u64; 8]>, String> {
        let mut out = smallvec::SmallVec::new();
        let Some(cond) = self.condition(fields)? else {
            return Ok(out);
        };
        for field in crate::core::rql::expr::cond_columns(cond) {
            let owner = field
                .name
                .get(crate::core::rql::nullable::NULL_FLAG_PREFIX.len()..)
                .filter(|_| crate::core::rql::nullable::is_flag(&field.name));
            let column = owner.unwrap_or(&field.name);
            for f in fields.iter().filter(|f| !f.is_deleted) {
                if f.name.eq_ignore_ascii_case(column)
                    || crate::core::rql::nullable::is_flag_name_of(&f.name, column)
                {
                    out.push(f.write_order);
                }
            }
        }
        Ok(out)
    }

    /// The predicate as `pg_indexes` prints it: in parentheses, unless it is a
    /// bare column.
    pub fn predicate_display(&self) -> Option<String> {
        // A call of a JavaScript function as the client wrote it.
        let text = super::stored_calls::as_written(self.predicate.as_deref()?.trim());
        Some(crate::core::sql_scan::in_own_parentheses(&text))
    }
}

/// What a uniqueness check needs to know about `key` for one write.
///
/// - `Ok(None)`: the key cannot be violated by this row, because the row is
///   outside its predicate, or because the predicate no longer compiles (a
///   column it reads was dropped, which in PostgreSQL drops the index).
/// - `Ok(Some((None, _)))`: an ordinary key.
/// - `Ok(Some((Some(condition), columns)))`: a partial key the row falls
///   under, with the condition each existing candidate must also satisfy to
///   conflict, and the columns whose assignment brings a row under it.
/// - `Err`: the predicate could not be evaluated for this row. Refused rather
///   than guessed at either way: guessing "outside" stores a duplicate, and
///   guessing "inside" refuses a row PostgreSQL accepts.
#[allow(clippy::type_complexity)]
pub fn partial_check<'k>(
    key: &'k UniqueKey,
    fields: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
    row_write: &crate::core::row::row::RowWrite,
) -> Result<Option<(Option<&'k crate::core::rql::expr::Cond>, smallvec::SmallVec<[u64; 8]>)>, String> {
    let condition = match key.condition(fields) {
        Ok(None) => return Ok(Some((None, smallvec::SmallVec::new()))),
        Ok(Some(condition)) => condition,
        Err(e) => {
            if let Some(ended) = crate::core::cancel::ended_reading() {
                return Err(ended.to_string());
            }
            if key.compiled.first_report() {
                log::warn!(
                    "unique index {} has a predicate that no longer compiles ({}); not enforced",
                    key.describe(),
                    e
                );
            }
            return Ok(None);
        }
    };
    let row = written_row(&row_write.columns_writing_data);
    match crate::core::rql::expr::eval_cond(condition, &row, fields) {
        Ok(true) => Ok(Some((Some(condition), key.predicate_columns(fields)?))),
        Ok(false) => Ok(None),
        Err(e) => Err(format!(
            "could not evaluate the predicate of unique index {} for this row: {}",
            key.describe(),
            e
        )),
    }
}

/// The partial keys that `DROP COLUMN column` takes with it: those whose
/// predicate reads the column. PostgreSQL drops such an index along with the
/// column.
///
/// Left in place, the key went unenforced while `pg_indexes` still listed it,
/// and a column of the same name added later brought it back over values its
/// rows were never checked against. An `ADD COLUMN` rewrite then failed on
/// the first duplicate after the table had been dropped.
///
/// A key reads the column when the compiled predicate names it or its NULL
/// flag, or when the predicate stops compiling without it, which also
/// catches a reference the lowered condition does not keep. A predicate that
/// already fails to compile is left alone: it is not enforced now, and this
/// drop does not change what it reads.
pub fn dropped_with_column(
    keys: &[UniqueKey],
    fields: &smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]>,
    column: &str,
) -> Vec<String> {
    let _whole = crate::core::cancel::unbroken();
    let dropped: smallvec::SmallVec<[u64; 2]> = fields
        .iter()
        .filter(|f| {
            !f.is_deleted
                && (f.name.eq_ignore_ascii_case(column)
                    || crate::core::rql::nullable::is_flag_name_of(&f.name, column))
        })
        .map(|f| f.write_order)
        .collect();
    let mut without = fields.clone();
    for f in without.iter_mut() {
        if dropped.contains(&f.write_order) {
            f.is_deleted = true;
        }
    }
    keys.iter()
        .filter(|k| !k.is_deleted)
        .filter(|k| {
            // An exclusion constraint goes with any column of it.
            // (Over a collation's companion, with the column that has it.)
            let of_it = |c: &String| c.eq_ignore_ascii_case(column) || super::collation::base_of_key(c).eq_ignore_ascii_case(column);
            if k.exclusion.is_some() && k.columns.iter().any(of_it) {
                return true;
            }
            let Some(text) = k.predicate.as_deref() else {
                return false;
            };
            let Ok(cond) = compile_predicate(text, fields) else {
                return false;
            };
            crate::core::rql::expr::cond_columns(&cond)
                .iter()
                .any(|f| dropped.contains(&f.write_order))
                || compile_predicate(text, &without).is_err()
        })
        .map(|k| k.name.clone())
        .collect()
}

/// The row a write is about to store, in the shape [`UniqueKey::covers`]
/// reads: one cell per payload, keyed by `write_order`.
pub fn written_row(payloads: &[crate::core::row::row::ColumnWritePayload]) -> crate::core::row::row::Row {
    let mut row = crate::core::row::row::Row::default();
    for payload in payloads {
        row.columns.push(crate::core::row::row::Column {
            schema_id: crate::core::row::row::schema_id_of(payload.write_order as u64),
            data: payload.data.clone(),
            column_type: payload.column_type.clone(),
        });
    }
    row
}

/// `text` without parentheses that enclose all of it.
pub(crate) fn strip_outer_parens(text: &str) -> &str {
    let mut text = text.trim();
    while text.starts_with('(') && text.ends_with(')') {
        // Only when the first parenthesis closes at the very end: `(a) OR
        // (b)` starts and ends with one but is not a group.
        let mut depth = 0i32;
        let mut quote: Option<char> = None;
        let mut closes_at = None;
        for (i, c) in text.char_indices() {
            match quote {
                Some(q) if c == q => quote = None,
                Some(_) => {}
                None => match c {
                    '\'' | '"' => quote = Some(c),
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            closes_at = Some(i);
                            break;
                        }
                    }
                    _ => {}
                },
            }
        }
        if closes_at != Some(text.len() - 1) {
            break;
        }
        text = text[1..text.len() - 1].trim();
    }
    text
}

/// A name as UTF-8, cut at a character boundary within 128 bytes, as
/// `020dd0e` stores table and column names. It used to keep only ASCII
/// letters, digits and `_`: `"my key"` was stored as `mykey` and `名` as an
/// empty name, so a DROP CONSTRAINT by the name a client used matched
/// nothing, and two such names collided. Records written that way still
/// read back as written ([`read_name`] always decoded UTF-8), so the format
/// is unchanged, and an older binary reads the new names too.
fn write_name(out: &mut [u8], at: usize, name: &str) {
    let bytes = name.as_bytes();
    let mut len = bytes.len().min(128);
    while !name.is_char_boundary(len) {
        len -= 1;
    }
    out[at..at + len].copy_from_slice(&bytes[..len]);
}

fn read_name(raw: &[u8], at: usize) -> Result<String, String> {
    let end = raw[at..at + 129]
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(128);
    std::str::from_utf8(&raw[at..at + end])
        .map(str::to_string)
        .map_err(|e| format!("invalid UTF-8 in unique key record: {}", e))
}

impl UniqueKey {
    /// The name PostgreSQL would give an unnamed constraint: the table, its
    /// columns, and `key`.
    pub fn default_name(table: &str, columns: &[String]) -> String {
        name_with_label(&key_stem(table, columns), "_key")
    }
}

/// `columns` and those the clause of a key, `UNIQUE (…) INCLUDE (…)`, includes:
/// all of them are in the name of one written without.
pub(crate) fn with_included(columns: &[String], clause: &str) -> Vec<String> {
    let mut all = columns.to_vec();
    if let Some(at) = crate::core::rql::join::find_keyword(clause, "INCLUDE", 0)
        && let Some(open) = clause[at..].find('(').map(|open| at + open)
        && let Some(close) = list_close(&clause[open..])
    {
        all.extend(split_items(&clause[open + 1..open + close]).into_iter().filter_map(|c| key_column(c).ok()).filter(|c| !c.is_empty()));
    }
    all
}

/// `<table>_<col>_<col>…`, what an unnamed UNIQUE's `_key` follows.
pub fn key_stem(table: &str, columns: &[String]) -> String {
    let mut name = table.to_string();
    for column in columns {
        name.push('_');
        name.push_str(column);
    }
    name
}

impl UniqueKey {
    pub fn into_vec(&self) -> Vec<u8> {
        let mut out = vec![0u8; UNIQUE_KEY_SIZE as usize];
        write_name(&mut out, 0, &self.name);
        // A primary key is no index's key: the one byte says one thing.
        out[ORIGIN_AT] = if self.primary {
            ORIGIN_PRIMARY
        } else if self.from_index {
            ORIGIN_INDEX
        } else {
            ORIGIN_CONSTRAINT
        };
        if self.nulls_equal {
            out[ORIGIN_AT] |= ORIGIN_NULLS_EQUAL;
        }
        if let Some(exclusion) = &self.exclusion {
            out[ORIGIN_AT] = ORIGIN_EXCLUSION | exclusion.method.bits();
            for (i, operator) in exclusion.operators.iter().take(MAX_COLUMNS).enumerate() {
                out[129 + i * 129 + ORIGIN_AT] = operator.byte();
            }
        }
        for (i, column) in self.columns.iter().take(MAX_COLUMNS).enumerate() {
            write_name(&mut out, 129 + i * 129, column);
        }
        if self.deferral.deferrable() {
            out[DEFERRAL_AT] |= DEFERRABLE;
        }
        if self.deferral.initially_deferred() {
            out[DEFERRAL_AT] |= INITIALLY_DEFERRED;
        }
        let count_at = 129 + 129 * MAX_COLUMNS;
        out[count_at] = self.columns.len().min(MAX_COLUMNS) as u8;
        out[count_at + 1] = if self.is_deleted {
            FLAG_DELETED
        } else if self.predicate.is_some() {
            FLAG_PARTIAL
        } else {
            FLAG_LIVE
        };
        out
    }

    /// The record holding a partial key's predicate, which follows the key's
    /// own record. `None` for an ordinary key.
    pub(crate) fn predicate_record(&self) -> Option<Vec<u8>> {
        let text = self.predicate.as_deref()?;
        let mut out = vec![0u8; UNIQUE_KEY_SIZE as usize];
        write_name(&mut out, 0, &self.name);
        // Raw text in the column slots: `write_name` would strip every
        // character a predicate needs.
        let bytes = text.as_bytes();
        let len = bytes.len().min(MAX_PREDICATE_LEN);
        out[129..129 + len].copy_from_slice(&bytes[..len]);
        out[129 + 129 * MAX_COLUMNS + 1] = FLAG_PREDICATE;
        Some(out)
    }

    pub fn from_vec(raw: &[u8]) -> Result<Self, String> {
        match decode(raw)? {
            Record::Key(key) => Ok(key),
            Record::Predicate { name, .. } => {
                Err(format!("record for {} holds a predicate, not a key", name))
            }
        }
    }

    /// How the constraint reads in an error message.
    pub fn describe(&self) -> String {
        format!("{} ({})", self.name, self.columns.join(", "))
    }
}

/// Name of the sidecar holding a table's unique constraints.
fn sidecar_name<S: StorageIO>(schema_io: &Arc<S>) -> String {
    format!("{}_{}", schema_io.get_name().replace(".db", ""), "UK.db")
}

/// One record of the sidecar.
enum Record {
    /// A key. A partial one has `predicate: Some("")` until the record behind
    /// it supplies the text.
    Key(UniqueKey),
    /// The predicate of the partial key in the record before it.
    Predicate { name: String, text: String },
}

fn decode(raw: &[u8]) -> Result<Record, String> {
    if raw.len() != UNIQUE_KEY_SIZE as usize {
        return Err(format!(
            "invalid unique key record: expected {} bytes, got {}",
            UNIQUE_KEY_SIZE,
            raw.len()
        ));
    }
    let count_at = 129 + 129 * MAX_COLUMNS;
    let flag = raw[count_at + 1];
    let name = read_name(raw, 0)?;
    if flag == FLAG_PREDICATE {
        let region = &raw[129..129 + MAX_PREDICATE_LEN];
        let end = region.iter().position(|&b| b == 0).unwrap_or(region.len());
        let text = std::str::from_utf8(&region[..end])
            .map_err(|e| format!("invalid UTF-8 in the predicate of {}: {}", name, e))?
            .to_string();
        return Ok(Record::Predicate { name, text });
    }
    let count = (raw[count_at] as usize).min(MAX_COLUMNS);
    let mut columns = Vec::with_capacity(count);
    for i in 0..count {
        columns.push(read_name(raw, 129 + i * 129)?);
    }
    let exclusion = match raw[ORIGIN_AT] & ORIGIN_EXCLUSION != 0 {
        false => None,
        true => {
            let operators: Option<Vec<_>> =
                (0..count).map(|i| super::exclusion::Operator::from_byte(raw[129 + i * 129 + ORIGIN_AT] & !(DEFERRABLE | INITIALLY_DEFERRED))).collect();
            let method = super::exclusion::Method::from_bits(raw[ORIGIN_AT]);
            let (Some(method), Some(operators)) = (method, operators) else {
                return Err(format!("exclusion constraint {name} compares its columns in a way this build does not know"));
            };
            Some(super::exclusion::Exclusion { method, operators })
        }
    };
    Ok(Record::Key(UniqueKey {
        name,
        columns,
        // Any other value is a tombstone, as older builds read every
        // non-zero one.
        is_deleted: flag != FLAG_LIVE && flag != FLAG_PARTIAL,
        predicate: (flag == FLAG_PARTIAL).then(String::new),
        compiled: CompiledPredicate::default(),
        from_index: raw[ORIGIN_AT] & !ORIGIN_NULLS_EQUAL == ORIGIN_INDEX,
        primary: raw[ORIGIN_AT] == ORIGIN_PRIMARY,
        nulls_equal: raw[ORIGIN_AT] & ORIGIN_NULLS_EQUAL != 0,
        exclusion,
        deferral: match raw[DEFERRAL_AT] {
            flags if flags & DEFERRABLE == 0 => Deferral::NotDeferrable,
            flags if flags & INITIALLY_DEFERRED == 0 => Deferral::DeferrableImmediate,
            _ => Deferral::DeferrableDeferred,
        },
    }))
}

/// The text of `raw` when it is the predicate record of the partial key
/// `name`, paired as [`load`] pairs them: the record right after the key,
/// under its name, holding a non-empty predicate. A caller editing records in
/// place reads a partial key's predicate through this, since the key's own
/// record carries only the flag.
pub(crate) fn paired_predicate(raw: &[u8], name: &str) -> Option<String> {
    match decode(raw) {
        Ok(Record::Predicate { name: owner, text })
            if owner.eq_ignore_ascii_case(name) && !text.trim().is_empty() =>
        {
            Some(text)
        }
        _ => None,
    }
}

/// Reads a table's unique constraints.
pub async fn load<S: StorageIO>(schema_io: Arc<S>) -> std::io::Result<Vec<UniqueKey>> {
    let io = crate::core::torn_tail::open_sidecar(&*schema_io, sidecar_name(&schema_io)).await?;
    let len = io.get_len().await;

    let mut out: Vec<UniqueKey> = Vec::new();
    if len < UNIQUE_KEY_SIZE {
        return Ok(out);
    }

    let count = len / UNIQUE_KEY_SIZE;
    let mut buffer = vec![0u8; UNIQUE_KEY_SIZE as usize];
    // A partial key read just before, waiting for its predicate.
    let mut awaiting: Option<UniqueKey> = None;
    for i in 0..count {
        let mut position = i * UNIQUE_KEY_SIZE;
        if !crate::core::torn_tail::read_record(&io, &mut position, &mut buffer).await? {
            break;
        }
        // A predicate belongs to the record right before it and to no other,
        // so one left behind by a dropped key cannot attach itself to a later
        // key of the same name.
        let pending = awaiting.take();
        // A record of zeros is an append a power cut kept the length of and
        // dropped (`torn_tail::is_unwritten`), never a declaration: a partial
        // key whose predicate record it stands in for has none.
        if crate::core::torn_tail::is_unwritten(&buffer) {
            if let Some(orphan) = pending {
                unpaired(&orphan);
            }
            continue;
        }
        match decode(&buffer) {
            Ok(Record::Predicate { name, text }) => match pending {
                Some(mut key) if key.name.eq_ignore_ascii_case(&name) && !text.trim().is_empty() => {
                    key.predicate = Some(text);
                    out.push(key);
                }
                Some(orphan) => unpaired(&orphan),
                None => {}
            },
            Ok(Record::Key(key)) => {
                if let Some(orphan) = pending {
                    unpaired(&orphan);
                }
                // A tombstoned record is kept on disk so the file keeps its
                // stride.
                if key.is_deleted {
                    continue;
                }
                if key.predicate.is_some() {
                    awaiting = Some(key);
                } else {
                    out.push(key);
                }
            }
            Err(e) => {
                if let Some(orphan) = pending {
                    unpaired(&orphan);
                }
                log::error!("Skipping unreadable unique key record: {}", e)
            }
        }
    }
    if let Some(orphan) = awaiting {
        unpaired(&orphan);
    }

    Ok(out)
}

/// A partial key whose predicate record is missing. Enforcing it over every
/// row would refuse rows the index allows, which is as wrong as a weaker
/// constraint, so it is left out and said loudly.
fn unpaired(key: &UniqueKey) {
    log::error!(
        "unique index {} is partial but its predicate could not be read; it is not being enforced",
        key.describe()
    );
}

/// Appends a unique constraint.
///
/// A partial key and its predicate go in one write, so the key cannot reach
/// the file without the predicate that limits it.
pub async fn append<S: StorageIO>(schema_io: Arc<S>, key: &UniqueKey) -> io::Result<()> {
    let mut writes = crate::core::torn_tail::SidecarWrites::default();
    stage(&*schema_io, &mut writes, key)?;
    writes.commit(&*schema_io).await
}

/// Adds `key`'s record to `writes`, the statement's sidecar records, which
/// commit as one transaction (`torn_tail::SidecarWrites`): one log sync for
/// all of them, and after a cut all of them or none.
pub fn stage<S: StorageIO>(
    schema_io: &S,
    writes: &mut crate::core::torn_tail::SidecarWrites,
    key: &UniqueKey,
) -> io::Result<()> {
    if key.predicate.as_ref().is_some_and(|p| p.len() > MAX_PREDICATE_LEN) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "the predicate of a unique index may be at most {} bytes",
                MAX_PREDICATE_LEN
            ),
        ));
    }

    let mut bytes = key.into_vec();
    if let Some(predicate) = key.predicate_record() {
        bytes.extend_from_slice(&predicate);
    }
    writes.add(crate::core::torn_tail::sidecar_name(schema_io, "UK.db"), &bytes);
    Ok(())
}

/// Marks a unique constraint deleted, by constraint name.
///
/// Returns whether one was found. The record keeps its slot so the file stays a
/// fixed-stride array. A partial key's predicate record stays too; with the key
/// tombstoned, `load` no longer pairs it with anything.
pub async fn remove<S: StorageIO>(schema_io: Arc<S>, name: &str) -> io::Result<bool> {
    remove_matching(schema_io, name, |_| true).await
}

/// [`remove`], of a key `which` accepts only: `DROP CONSTRAINT` leaves a key
/// `CREATE UNIQUE INDEX` made, and `DROP INDEX` a constraint, though the two
/// share a sidecar.
pub async fn remove_matching<S: StorageIO>(
    schema_io: Arc<S>,
    name: &str,
    which: impl Fn(&UniqueKey) -> bool,
) -> io::Result<bool> {
    let io = schema_io.try_create_new(sidecar_name(&schema_io)).await?;
    let len = io.get_len().await;
    if len < UNIQUE_KEY_SIZE {
        return Ok(false);
    }

    let count = len / UNIQUE_KEY_SIZE;
    let mut buffer = vec![0u8; UNIQUE_KEY_SIZE as usize];
    for i in 0..count {
        let position = i * UNIQUE_KEY_SIZE;
        let mut cursor = position;
        if io
            .read_data_into_buffer(&mut cursor, &mut buffer)
            .await
            .is_err()
        {
            break;
        }
        let Ok(mut key) = UniqueKey::from_vec(&buffer) else {
            continue;
        };
        if key.is_deleted || !key.name.eq_ignore_ascii_case(name) || !which(&key) {
            continue;
        }
        key.is_deleted = true;
        // Through the log, not `write_data_seek`: the record went in as a
        // logged append, and the replay at every open put an unlogged
        // overwrite back — the dropped constraint was enforced again.
        io.write_data(position, &key.into_vec()).await;
        return Ok(true);
    }

    Ok(false)
}

tokio::task_local! {
    /// The index, dropped just before, whose place the constraint made now
    /// takes (`ADD UNIQUE USING INDEX`): a row that breaks two keys is told of
    /// the older one.
    pub(crate) static IN_PLACE_OF: String;
}

/// Writes `key` in the place of the last record of `name`, one that is
/// `dropped` or one that stands. `false`, and nothing is written, where there
/// is none, or where either has a predicate, which is a record beside it.
pub async fn replace<S: StorageIO>(schema_io: Arc<S>, name: &str, dropped: bool, key: &UniqueKey) -> io::Result<bool> {
    if key.predicate.is_some() {
        return Ok(false);
    }
    let io = schema_io.try_create_new(sidecar_name(&schema_io)).await?;
    let count = io.get_len().await / UNIQUE_KEY_SIZE;
    let mut buffer = vec![0u8; UNIQUE_KEY_SIZE as usize];
    for i in (0..count).rev() {
        let position = i * UNIQUE_KEY_SIZE;
        let mut cursor = position;
        if io.read_data_into_buffer(&mut cursor, &mut buffer).await.is_err() {
            return Ok(false);
        }
        let Ok(old) = UniqueKey::from_vec(&buffer) else { continue };
        if old.is_deleted != dropped || !old.name.eq_ignore_ascii_case(name) {
            continue;
        }
        if old.predicate.is_some() {
            return Ok(false);
        }
        // (Through the log, as in [`remove_matching`].)
        io.write_data(position, &key.into_vec()).await;
        return Ok(true);
    }
    Ok(false)
}

/// An `ADD CONSTRAINT` description with its `IF NOT EXISTS` taken out, and
/// whether there was one: in front (`IF NOT EXISTS CONSTRAINT c …`, `IF NOT
/// EXISTS UNIQUE (…)`) or after `CONSTRAINT` (`CONSTRAINT IF NOT EXISTS c …`,
/// what `CREATE UNIQUE INDEX IF NOT EXISTS` is rewritten into). The one place
/// both the ALTER arm and the partitioned refusal read it: left in after
/// `CONSTRAINT`, [`parse_clause`] took `IF` for the constraint's name, found
/// no `UNIQUE` after it, and the statement succeeded enforcing nothing.
pub fn strip_if_not_exists(description: &str) -> (String, bool) {
    const IF_NOT_EXISTS: [&str; 3] = ["IF", "NOT", "EXISTS"];
    if let Some(end) = starts_with_words(description, &IF_NOT_EXISTS) {
        return (description[end..].trim_start().to_string(), true);
    }
    if let Some(after_constraint) = starts_with_words(description, &["CONSTRAINT"]) {
        if let Some(end) = starts_with_words(&description[after_constraint..], &IF_NOT_EXISTS) {
            let rest = description[after_constraint + end..].trim_start();
            return (format!("CONSTRAINT {rest}"), true);
        }
    }
    (description.to_string(), false)
}

/// The byte length of `text`'s prefix that is `words`, each a whole ASCII
/// keyword matched without case, separated by whitespace; `None` when it is
/// not. Compares bytes and never slices `text`, so a name starting with a
/// multi-byte character (`価格_chk`, `aé`) is simply not a keyword: an end
/// index inside a character would panic.
fn starts_with_words(text: &str, words: &[&str]) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut at = 0;
    for word in words {
        while bytes.get(at).is_some_and(|b| b.is_ascii_whitespace()) {
            at += 1;
        }
        let end = at + word.len();
        if !bytes.get(at..end).is_some_and(|b| b.eq_ignore_ascii_case(word.as_bytes())) {
            return None;
        }
        if bytes.get(end).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_' || !b.is_ascii()) {
            return None;
        }
        at = end;
    }
    Some(at)
}

/// The column of a table's `[CONSTRAINT name] NOT NULL column`, PostgreSQL
/// 18's constraint of its own, which is the column's `NOT NULL` here; `None`
/// for any other clause.
pub fn not_null_clause(clause: &str) -> Result<Option<String>, String> {
    let (_, rest) = split_constraint_name(clause)?;
    let Some(after) = starts_with_words(rest, &["NOT", "NULL"]) else { return Ok(None) };
    let Some((column, end)) = crate::core::sql_scan::leading_identifier(&rest[after..]) else {
        return Err("syntax error at end of input".to_string());
    };
    let tail = rest[after + end..].trim();
    match tail.to_ascii_uppercase().split_whitespace().collect::<Vec<_>>().as_slice() {
        [] | ["NO", "INHERIT"] => Ok(Some(column)),
        ["NOT", "VALID"] => Err("0A000: a NOT NULL constraint marked NOT VALID is not supported".to_string()),
        _ => Err(format!("syntax error at or near \"{}\"", tail.split_whitespace().next().unwrap_or_default())),
    }
}

/// A leading `CONSTRAINT <name>` split off `clause`: the name, unquoted
/// (a quoted name keeps its spaces and non-ASCII characters, and `""` is a
/// quote), and the text after it. `None` for the name when the clause does
/// not start with `CONSTRAINT`; `Err` when it does and names nothing.
/// What `parse_clause` and the ALTER arm's fall-through read the name by,
/// so a scan of "what kind of constraint is this" never reads the name.
pub fn split_constraint_name(clause: &str) -> Result<(Option<String>, &str), String> {
    let trimmed = clause.trim_start();
    let Some(after) = starts_with_words(trimmed, &["CONSTRAINT"]) else {
        return Ok((None, trimmed));
    };
    let body = trimmed[after..].trim_start();
    if let Some(quoted) = body.strip_prefix('"') {
        let mut name = String::new();
        let mut chars = quoted.char_indices();
        while let Some((i, c)) = chars.next() {
            if c != '"' {
                name.push(c);
                continue;
            }
            if quoted[i + 1..].starts_with('"') {
                name.push('"');
                chars.next();
                continue;
            }
            if name.is_empty() {
                return Err("CONSTRAINT is missing its name".to_string());
            }
            return Ok((Some(stored_name(&name)), quoted[i + 1..].trim_start()));
        }
        return Err("CONSTRAINT's quoted name is not closed".to_string());
    }
    let end = body.find(char::is_whitespace).unwrap_or(body.len());
    let name = &body[..end];
    if name.is_empty() {
        return Err("CONSTRAINT is missing its name".to_string());
    }
    Ok((Some(stored_name(name)), body[end..].trim_start()))
}

/// Whether an ADD's clause is a `[CONSTRAINT <name>] PRIMARY KEY`, read after
/// the name (`"primary key"` as a quoted name is a name).
pub fn is_primary_key_clause(description: &str) -> bool {
    split_constraint_name(description).is_ok_and(|(_, rest)| starts_with_words(rest, &["PRIMARY", "KEY"]).is_some())
}

/// The bytes a constraint name keeps in its sidecar slot: at most 128, cut at
/// a character boundary. Every name is put in this form once, where it is
/// read, so what a duplicate check, a DROP's lookup and the stored record
/// compare is the same string: a 131-byte name was stored cut and looked for
/// whole, so it could be created and never dropped, and two names sharing
/// their first 128 bytes were both accepted and stored alike.
pub fn stored_name(name: &str) -> String {
    let mut len = name.len().min(MAX_NAME_BYTES);
    while !name.is_char_boundary(len) {
        len -= 1;
    }
    name[..len].to_string()
}

/// A constraint name's slot in the UNIQUE and CHECK sidecars, less its NUL.
pub const MAX_NAME_BYTES: usize = 128;

/// `stem` and `label` as one name within the stored limit, the stem cut (at
/// a character boundary) so the label survives whole, as PostgreSQL's
/// `makeObjectName` cuts its parts and keeps the label. Cut after joining,
/// a long stem took the label with it.
pub fn name_with_label(stem: &str, label: &str) -> String {
    let room = MAX_NAME_BYTES.saturating_sub(label.len());
    let stem = crate::core::sql_scan::joined_name(stem.to_string());
    let mut kept = stored_name_within(&stem, room);
    // A stand-in cut in two is none (`sql_scan::stored_identifier`).
    if kept.len() < stem.len()
        && let Some(at) = kept.rfind("_0x")
        && at + 6 > kept.len()
    {
        kept.truncate(at);
    }
    format!("{kept}{}", stored_name_within(label, MAX_NAME_BYTES))
}

fn stored_name_within(name: &str, limit: usize) -> String {
    let mut len = name.len().min(limit);
    while !name.is_char_boundary(len) {
        len -= 1;
    }
    name[..len].to_string()
}

/// A table's primary key: what it is called, its columns in key order, and
/// whether it is the column's own (`id INT PRIMARY KEY`: the header's
/// column and its UNIQUE flag, with no record and so no name but the
/// table's).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrimaryKey {
    pub name: String,
    pub columns: Vec<String>,
    pub inline: bool,
}

/// The primary key of `schema`, the one answer every reader asks for: the
/// catalogues, the indexes, a duplicate's message, the foreign-key and
/// partitioning rules, `DROP` and `RENAME CONSTRAINT`.
///
/// - the key record marked primary ([`UniqueKey::primary`]), under whatever
///   name it has;
/// - else the header's column: declared with the column, `<table>_pkey`;
///   declared at table level before the mark existed, the record over that
///   column (the one called `<table>_pkey` first);
/// - else, with no header column, the record called `<table>_pkey`: a
///   composite key from before the mark.
pub fn primary_key_of(schema: &crate::core::row::schema::TableSchema) -> Option<PrimaryKey> {
    primary_key_of_named(schema, &schema.name)
}

/// [`primary_key_of`] for a schema known as `table`.
pub fn primary_key_of_named(schema: &crate::core::row::schema::TableSchema, table: &str) -> Option<PrimaryKey> {
    // A key `CREATE UNIQUE INDEX` made is an index, never the primary key,
    // whatever it is called and whichever column it is over.
    let whole = || schema.unique_keys.iter().filter(|k| !k.is_deleted && !k.is_index() && k.exclusion.is_none());
    if let Some(key) = whole().find(|k| k.primary) {
        return Some(PrimaryKey { name: key.name.clone(), columns: key.columns.clone(), inline: false });
    }
    let pkey = pkey_name(table);
    let Some(column) = schema.primary_key.clone() else {
        return whole()
            .find(|k| k.name.eq_ignore_ascii_case(&pkey))
            .map(|k| PrimaryKey { name: k.name.clone(), columns: k.columns.clone(), inline: false });
    };
    let inline = schema.fields.iter().any(|f| !f.is_deleted && f.is_unique && f.name.eq_ignore_ascii_case(&column));
    if inline {
        return Some(PrimaryKey { name: pkey, columns: vec![column], inline: true });
    }
    let on_column = |k: &&UniqueKey| k.columns.len() == 1 && k.columns[0].eq_ignore_ascii_case(&column);
    let name = whole()
        .filter(on_column)
        .find(|k| k.name.eq_ignore_ascii_case(&pkey))
        .or_else(|| whole().find(on_column))
        .map_or(pkey, |k| k.name.clone());
    Some(PrimaryKey { name, columns: vec![column], inline: false })
}

/// The name of `table`'s primary key when it was not given one:
/// `<table>_pkey`, the table's name cut so the label survives. The one
/// spelling every site builds and compares it by: with a table name over 123
/// bytes, a comparison against the uncut `format!("{table}_pkey")` missed
/// the key the parser had named.
pub fn pkey_name(table: &str) -> String {
    name_with_label(table, "_pkey")
}

/// The name of the UNIQUE a column declared inline carries:
/// `<table>_<column>_key`, cut as [`name_with_label`] cuts it.
pub fn implicit_key_name(table: &str, column: &str) -> String {
    UniqueKey::default_name(table, std::slice::from_ref(&column.to_string()))
}

/// Two of `columns` (declared `UNIQUE` inline on `table`) whose implicit
/// constraint names are one name, cut where long: `DROP CONSTRAINT` could
/// not tell their constraints apart. `None` when every name is its own.
pub fn implicit_name_collision<'a>(table: &str, columns: &'a [String]) -> Option<(&'a str, &'a str, String)> {
    for (i, a) in columns.iter().enumerate() {
        let name = implicit_key_name(table, a);
        if let Some(b) = columns[i + 1..].iter().find(|b| implicit_key_name(table, b).eq_ignore_ascii_case(&name)) {
            return Some((a, b, name));
        }
    }
    None
}

/// How many numbered names [`choose_name`] tries before it gives up.
pub const NAME_ATTEMPTS: usize = 10_000;

/// The first of `<stem><label>`, `<stem><label>1`, `<stem><label>2`, … that
/// `taken` does not hold, each within the stored limit with its number
/// whole, as PostgreSQL's `ChooseConstraintName` numbers a label. Bounded:
/// an error after [`NAME_ATTEMPTS`], never a spin. Numbering a name cut
/// whole made every candidate the same taken name, and the loop that
/// tried them, under ACCESS EXCLUSIVE, never ended.
pub fn choose_name(stem: &str, label: &str, taken: impl Fn(&str) -> bool) -> Result<String, String> {
    for pass in 0..NAME_ATTEMPTS {
        let label = if pass == 0 { label.to_string() } else { format!("{label}{pass}") };
        let name = name_with_label(stem, &label);
        if !taken(&name) {
            return Ok(name);
        }
    }
    Err(format!(
        "could not choose a name for a constraint on \"{stem}\": {NAME_ATTEMPTS} names ending \"{label}\" are taken"
    ))
}

/// The name `DROP CONSTRAINT [IF EXISTS] <name> [CASCADE | RESTRICT]`
/// drops, read as [`split_constraint_name`] reads an added one (bare or
/// quoted, spaces, `""` and non-ASCII), and whether `IF EXISTS` was given.
pub fn dropped_constraint(description: &str) -> Result<(String, bool), String> {
    let after = starts_with_words(description, &["CONSTRAINT"]).ok_or("DROP CONSTRAINT names no constraint")?;
    let (rest, if_exists) = match starts_with_words(&description[after..], &["IF", "EXISTS"]) {
        Some(end) => (&description[after + end..], true),
        None => (&description[after..], false),
    };
    match split_constraint_name(&format!("CONSTRAINT {}", rest.trim_start()))? {
        (Some(name), _) => Ok((name, if_exists)),
        (None, _) => Err("DROP CONSTRAINT names no constraint".to_string()),
    }
}

/// Whether `DROP CONSTRAINT [IF EXISTS] <name> [CASCADE | RESTRICT]` says
/// `CASCADE`: the word after the name, so a constraint called "cascade" is
/// a name and nothing more.
pub fn dropped_constraint_cascades(description: &str) -> bool {
    let Some(after) = starts_with_words(description, &["CONSTRAINT"]) else {
        return false;
    };
    let rest = match starts_with_words(&description[after..], &["IF", "EXISTS"]) {
        Some(end) => &description[after + end..],
        None => &description[after..],
    };
    match split_constraint_name(&format!("CONSTRAINT {}", rest.trim_start())) {
        Ok((Some(_), behaviour)) => behaviour.trim().trim_end_matches(';').trim_end().eq_ignore_ascii_case("CASCADE"),
        _ => false,
    }
}

/// Parses a table-level `UNIQUE (…)` or `PRIMARY KEY (…)` clause, with or
/// without a leading `CONSTRAINT <name>`.
///
/// Returns `Ok(None)` when the clause is not one of those, so a caller can walk
/// a `CREATE TABLE` body and let anything else fall through. An error means the
/// clause *was* a unique constraint and could not be honoured — which a
/// migration needs to hear, because the alternative is an application trusting
/// a constraint that is not there.
///
/// An `EXCLUDE` of columns is read too. One of expressions needs their hidden
/// columns made first, which `CREATE TABLE` and `ALTER TABLE` do themselves
/// ([`super::exclusion::parse`]).
pub fn parse_clause(clause: &str, table: &str) -> Result<Option<UniqueKey>, String> {
    if let Some(read) = super::exclusion::parse(clause, table)? {
        return match read.expressions.first() {
            None => Ok(Some(read.key)),
            Some((_, text)) => Err(format!("an exclusion constraint over the expression {text} is not supported here")),
        };
    }
    let trimmed = clause.trim();

    // `CONSTRAINT name UNIQUE (…)` names the constraint first; a quoted name
    // may hold spaces, `""` and non-ASCII characters.
    let (name, rest) = split_constraint_name(trimmed)?;
    let rest = rest.trim();

    let rest_upper = rest.to_ascii_uppercase();
    // `PRIMARY KEY` is `UNIQUE NOT NULL`; the uniqueness half is what is
    // enforced here.
    if !rest_upper.starts_with("UNIQUE") && !rest_upper.starts_with("PRIMARY KEY") {
        return Ok(None);
    }

    let open = rest
        .find('(')
        .ok_or_else(|| "a table-level UNIQUE constraint must list its columns".to_string())?;
    let close = list_close(&rest[open..])
        .map(|i| open + i)
        .ok_or_else(|| "UNIQUE column list is not closed".to_string())?;
    // `UNIQUE NULLS NOT DISTINCT (…)`: two NULLs collide.
    let unique = rest_upper.starts_with("UNIQUE");
    let keyword = if unique { "UNIQUE".len() } else { "PRIMARY KEY".len() };
    let before = nulls_clause(&rest[keyword..open]);

    let columns: Vec<String> = split_items(&rest[open + 1..close])
        .into_iter()
        .map(key_column)
        .filter(|c| !matches!(c, Ok(c) if c.is_empty()))
        .collect::<Result<_, _>>()?;

    if columns.is_empty() {
        return Err("UNIQUE names no columns".to_string());
    }
    if columns.len() > MAX_COLUMNS {
        return Err(format!(
            "a UNIQUE constraint may span at most {} columns, found {}",
            MAX_COLUMNS,
            columns.len()
        ));
    }

    // `UNIQUE (…) WHERE pred` is the form `CREATE UNIQUE INDEX … WHERE pred`
    // is rewritten into: a partial key.
    let tail = rest[close + 1..].trim();
    // `… (cols) AS INDEX`, right after the columns: what `CREATE UNIQUE
    // INDEX` is rewritten into. Taken off before the `WHERE` is looked for,
    // which must start what is left: left on, the predicate was not read and
    // a partial index held over every row.
    let (tail, from_index) = match strip_as_index(tail) {
        Some(after) => (after, true),
        None => (tail, false),
    };
    let where_at = crate::core::rql::join::find_keyword(tail, "WHERE", 0);
    // Written after the columns by an index, before them by a constraint;
    // a primary key takes neither.
    let after = nulls_clause(&tail[..where_at.unwrap_or(tail.len())]);
    if (before.is_some() && !unique) || (after.is_some() && !from_index) {
        return Err("syntax error at or near \"NULLS\"".to_string());
    }
    let predicate = match where_at {
        // (Behind the index's `NULLS [NOT] DISTINCT`, if it has one.)
        Some(at) if at == 0 || after.is_some() => {
            let text = tail[at + "WHERE".len()..].trim();
            if text.is_empty() {
                return Err("a partial unique index needs a predicate after WHERE".to_string());
            }
            if text.len() > MAX_PREDICATE_LEN {
                return Err(format!(
                    "the predicate of a unique index may be at most {} bytes",
                    MAX_PREDICATE_LEN
                ));
            }
            Some(text.to_string())
        }
        _ => None,
    };
    let deferral = parse_deferral(&tail[..where_at.unwrap_or(tail.len())])?;
    if from_index && deferral.deferrable() {
        return Err("syntax error at or near \"DEFERRABLE\"".to_string());
    }

    // An unnamed PRIMARY KEY is `<table>_pkey` in PostgreSQL, whatever its
    // columns; a composite one was named like a UNIQUE (`t_a_b_key`), so
    // pg_indexes, a duplicate's error and `ON CONFLICT ON CONSTRAINT t_pkey`
    // all named a constraint PostgreSQL would not have.
    let name = name.unwrap_or_else(|| {
        if rest_upper.starts_with("PRIMARY KEY") {
            pkey_name(table)
        } else {
            name_with_label(&key_stem(table, &with_included(&columns, rest)), "_key")
        }
    });
    Ok(Some(UniqueKey {
        primary: predicate.is_none() && !from_index && rest_upper.starts_with("PRIMARY KEY"),
        predicate,
        from_index,
        nulls_equal: before.or(after) == Some(NullsAre::Equal),
        deferral,
        ..UniqueKey::new(name, columns)
    }))
}

/// What follows [`AS_INDEX`] when `text` starts with it (as words, in any
/// case), trimmed.
fn strip_as_index(text: &str) -> Option<&str> {
    let after_as = text.get(..2).filter(|w| w.eq_ignore_ascii_case("AS")).map(|_| &text[2..])?;
    if !after_as.starts_with(char::is_whitespace) {
        return None;
    }
    let after_as = after_as.trim_start();
    let rest = after_as.get(..5).filter(|w| w.eq_ignore_ascii_case("INDEX")).map(|_| &after_as[5..])?;
    if !(rest.is_empty() || rest.starts_with(char::is_whitespace)) {
        return None;
    }
    Some(rest.trim_start())
}

/// Whether `raw`, a table's whole unique-key sidecar, holds a live exclusion
/// constraint: what a restored directory is fenced for
/// (`incompat::EXCLUSION_V1`). Read from the bytes alone.
pub fn sidecar_holds_an_exclusion(raw: &[u8]) -> bool {
    raw.chunks_exact(UNIQUE_KEY_SIZE as usize)
        .filter(|record| !crate::core::torn_tail::is_unwritten(record))
        .any(|record| matches!(decode(record), Ok(Record::Key(key)) if key.exclusion.is_some() && !key.is_deleted))
}

/// [`sidecar_holds_an_exclusion`], of a key whose NULLs are equal.
pub fn sidecar_holds_equal_nulls(raw: &[u8]) -> bool {
    raw.chunks_exact(UNIQUE_KEY_SIZE as usize)
        .filter(|record| !crate::core::torn_tail::is_unwritten(record))
        .any(|record| matches!(decode(record), Ok(Record::Key(key)) if key.nulls_equal && !key.is_deleted))
}

/// What a key says of its NULLs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NullsAre {
    Distinct,
    Equal,
}

/// `NULLS [NOT] DISTINCT` among the words around a key's column list. Anything
/// else there (`INCLUDE (…)`, `WITH (…)`) changes no answer.
pub(crate) fn nulls_clause(words: &str) -> Option<NullsAre> {
    let upper: Vec<String> = words.split_whitespace().map(|w| w.to_ascii_uppercase()).collect();
    let says = |words: &[&str]| upper.windows(words.len()).any(|w| w.iter().map(String::as_str).eq(words.iter().copied()));
    if says(&["NULLS", "NOT", "DISTINCT"]) {
        Some(NullsAre::Equal)
    } else if says(&["NULLS", "DISTINCT"]) {
        Some(NullsAre::Distinct)
    } else {
        None
    }
}

/// When the `UNIQUE` or `PRIMARY KEY` among `words`, what is written on a
/// column behind its type, is checked. The words say it of the constraint
/// before them, and only of one that can be put off.
pub(crate) fn inline_deferral(words: &[&str]) -> Result<Deferral, String> {
    #[derive(PartialEq)]
    enum After {
        Key,
        Reference,
        Other,
    }
    let upper: Vec<String> = words.iter().map(|w| w.to_ascii_uppercase()).collect();
    let word = |i: usize| upper.get(i).map_or("", String::as_str);
    let mut after = After::Other;
    let mut said: Vec<&str> = Vec::new();
    let mut i = 0;
    while i < upper.len() {
        let taken = match word(i) {
            "NOT" if word(i + 1) == "DEFERRABLE" => 2,
            "DEFERRABLE" => 1,
            "INITIALLY" if matches!(word(i + 1), "DEFERRED" | "IMMEDIATE") => 2,
            _ => 0,
        };
        if taken > 0 {
            match after {
                After::Key => said.extend(upper[i..i + taken].iter().map(String::as_str)),
                After::Reference => {}
                After::Other => return Err(format!("42601: misplaced {} clause", upper[i..i + taken].join(" "))),
            }
            i += taken;
            continue;
        }
        match word(i) {
            "CONSTRAINT" => i += 1,
            "UNIQUE" | "PRIMARY" => after = After::Key,
            "REFERENCES" => after = After::Reference,
            // (Not that of `ON DELETE SET NULL`, nor of `NULLS NOT DISTINCT`.)
            "NULL" if i == 0 || word(i - 1) != "SET" => after = After::Other,
            "COLLATE" | "GENERATED" => after = After::Other,
            _ => {}
        }
        i += 1;
    }
    parse_deferral(&said.join(" "))
}

/// When the key called `name` is checked.
pub(crate) fn deferral_of(schema: &crate::core::row::schema::TableSchema, name: &str) -> Deferral {
    schema.unique_keys.iter().find(|k| !k.is_deleted && k.name.eq_ignore_ascii_case(name)).map(|k| k.deferral).unwrap_or_default()
}

/// Whether the one column `column` is a deferrable key's and no other's: two
/// rows may have a value of it until the key is checked, so nothing that
/// takes a value for one row may go by it.
pub(crate) fn may_repeat(schema: &crate::core::row::schema::TableSchema, column: &str) -> bool {
    let over = |k: &&UniqueKey| {
        !k.is_deleted && k.is_whole() && matches!(k.columns.as_slice(), [only] if only.eq_ignore_ascii_case(column))
    };
    let mut keys = schema.unique_keys.iter().filter(over).peekable();
    keys.peek().is_some()
        && keys.all(|k| k.deferral.deferrable())
        && !schema.fields.iter().any(|f| f.is_unique && !f.is_deleted && f.name.eq_ignore_ascii_case(column))
}

/// Whether the live key called `name` is `NULLS NOT DISTINCT`.
pub(crate) fn nulls_equal_in(schema: &crate::core::row::schema::TableSchema, name: &str) -> bool {
    schema.unique_keys.iter().any(|k| k.nulls_equal && !k.is_deleted && k.name.eq_ignore_ascii_case(name))
}

/// Whether a NULL in `columns`, the target of an `ON CONFLICT`, meets the
/// NULL of a row there: a live key over exactly them is `NULLS NOT DISTINCT`.
pub(crate) fn nulls_meet(schema: &crate::core::row::schema::TableSchema, columns: &[String]) -> bool {
    schema.unique_keys.iter().any(|k| {
        k.nulls_equal && !k.is_deleted && crate::core::rql::conflict_arbiter::same_columns(&k.columns, columns)
    })
}

/// The offset of the `)` closing the `(` that `text` starts with, outside
/// quotes. The first `)` is not it: `pg_dump` writes an expression index as
/// `(lower(email))`.
pub(crate) fn list_close(text: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    for (i, c) in text.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                '\'' | '"' => quote = Some(c),
                '(' => depth += 1,
                ')' => {
                    depth = depth.checked_sub(1)?;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
    }
    None
}

/// `text` split at its top-level commas, outside quotes and parentheses.
pub(crate) fn split_items(text: &str) -> Vec<&str> {
    let mut items = Vec::new();
    let (mut depth, mut start) = (0usize, 0usize);
    let mut quote: Option<char> = None;
    for (i, c) in text.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                '\'' | '"' => quote = Some(c),
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                ',' if depth == 0 => {
                    items.push(&text[start..i]);
                    start = i + 1;
                }
                _ => {}
            },
        }
    }
    items.push(&text[start..]);
    items
}

/// The column one item of a key's column list names.
///
/// `pg_dump` writes index items with what PostgreSQL's B-tree needs for
/// ordering — `email DESC`, `email text_pattern_ops`, `NULLS LAST` — none of
/// which changes which values are equal, so they are dropped. An expression
/// (`lower(email)`) is refused: it used to reach the schema as a column named
/// `lower(email`, and the statement failed as an unknown column, as though
/// the index were mistyped rather than unsupported.
pub(crate) fn key_column(item: &str) -> Result<String, String> {
    let item = item.trim();
    if item.is_empty() {
        return Ok(String::new());
    }
    let (column, rest) = if let Some(quoted) = item.strip_prefix('"') {
        let end = quoted
            .find('"')
            .ok_or_else(|| format!("unterminated identifier in UNIQUE column list: {}", item))?;
        (&quoted[..end], &quoted[end + 1..])
    } else {
        let end = item
            .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
            .unwrap_or(item.len());
        (&item[..end], &item[end..])
    };
    let modifiers_only = rest.is_empty()
        || (rest.starts_with(char::is_whitespace)
            && rest.split_whitespace().all(|word| {
                let upper = word.to_ascii_uppercase();
                matches!(upper.as_str(), "ASC" | "DESC" | "NULLS" | "FIRST" | "LAST")
                    || upper.ends_with("_OPS")
            }));
    if column.is_empty() || !modifiers_only {
        return Err(format!(
            "a unique index on an expression is not supported: {}",
            item
        ));
    }
    Ok(column.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `CASCADE` is the word after the name, whatever the name is.
    #[test]
    fn drop_constraint_reads_cascade_after_the_name() {
        for given in [
            "CONSTRAINT t1_pkey CASCADE",
            "CONSTRAINT IF EXISTS t1_pkey cascade",
            "CONSTRAINT \"My Key\" CASCADE;",
            "CONSTRAINT \"cascade\" CASCADE",
            "CONSTRAINT cascade CASCADE",
        ] {
            assert!(dropped_constraint_cascades(given), "{given}");
        }
        for given in [
            "CONSTRAINT t1_pkey",
            "CONSTRAINT t1_pkey RESTRICT",
            "CONSTRAINT IF EXISTS t1_pkey",
            "CONSTRAINT \"cascade\"",
            "CONSTRAINT cascade",
            "CONSTRAINT \"a CASCADE\"",
            "CONSTRAINT",
            "",
        ] {
            assert!(!dropped_constraint_cascades(given), "{given}");
        }
        // The name is read the same with or without the word.
        assert_eq!(dropped_constraint("CONSTRAINT IF EXISTS t1_pkey CASCADE").unwrap(), ("t1_pkey".to_string(), true));
    }

    #[test]
    fn a_record_round_trips() {
        let key = UniqueKey::new("users_email_key".to_string(), vec!["email".to_string()]);
        assert_eq!(UniqueKey::from_vec(&key.into_vec()).unwrap(), key);
    }

    #[test]
    fn a_composite_record_round_trips() {
        let key = UniqueKey::new(
            "memberships_org_id_user_id_key".to_string(),
            vec![
                "org_id".to_string(),
                "user_id".to_string(),
                "role".to_string(),
            ],
        );
        assert_eq!(UniqueKey::from_vec(&key.into_vec()).unwrap(), key);
    }

    /// The mark `CREATE UNIQUE INDEX` leaves, in the byte after a name's
    /// longest form: it round-trips, a key without it reads as a constraint
    /// (every key written before it), and a reader that predates it reads
    /// the same name and columns, a 128-byte name included.
    #[test]
    fn the_index_mark_round_trips_and_older_readers_ignore_it() {
        let long = "n".repeat(128);
        for name in ["ix", long.as_str()] {
            let index = UniqueKey { from_index: true, ..UniqueKey::new(name.to_string(), vec!["a".into(), "b".into()]) };
            let bytes = index.into_vec();
            assert_eq!(bytes[ORIGIN_AT], ORIGIN_INDEX);
            let back = UniqueKey::from_vec(&bytes).unwrap();
            assert!(back.from_index && back.is_index(), "{name}");
            assert_eq!((back.name.as_str(), back.columns.as_slice()), (name, index.columns.as_slice()));
            // Without the mark: the bytes a build before it wrote.
            let constraint = UniqueKey { from_index: false, ..index.clone() };
            let old = constraint.into_vec();
            assert_eq!(old[ORIGIN_AT], 0);
            assert!(!UniqueKey::from_vec(&old).unwrap().from_index && !UniqueKey::from_vec(&old).unwrap().is_index());
            // Only that byte differs, and it is past every name's end, so an
            // older reader (the name up to its NUL, or 128 bytes) is unmoved.
            let differ: Vec<usize> = (0..bytes.len()).filter(|&i| bytes[i] != old[i]).collect();
            assert_eq!(differ, vec![ORIGIN_AT]);
            assert_eq!(read_name(&bytes, 0).unwrap(), name);
            // A tombstone keeps it; a partial key is an index either way.
            let dropped = UniqueKey::from_vec(&UniqueKey { is_deleted: true, ..index.clone() }.into_vec()).unwrap();
            assert!(dropped.is_deleted && dropped.from_index);
        }
        assert!(UniqueKey { predicate: Some("a > 0".into()), ..UniqueKey::new("p".into(), vec!["a".into()]) }.is_index());
        // The clause the rewrite writes, and only that.
        assert!(parsed("CONSTRAINT ix UNIQUE (a, b) AS INDEX").from_index);
        assert!(parsed("CONSTRAINT ix UNIQUE (a) as index WHERE b IS NULL").from_index);
        assert_eq!(parsed("CONSTRAINT ix UNIQUE (a) AS INDEX WHERE b IS NULL").predicate.as_deref(), Some("b IS NULL"));
        assert!(!parsed("CONSTRAINT c UNIQUE (a, b)").from_index);
        assert!(!parsed("UNIQUE (a) WHERE note = 'AS INDEX'").from_index);
        assert!(!parsed("UNIQUE (a) WHERE note IS NULL").from_index);
        let nulls = parsed("CONSTRAINT ix UNIQUE (a) AS INDEX NULLS NOT DISTINCT WHERE b > 0");
        assert!(nulls.from_index && nulls.nulls_equal && nulls.predicate.as_deref() == Some("b > 0"));
        assert!(!parsed("CONSTRAINT ix UNIQUE (a) AS INDEXES").from_index);
    }

    #[test]
    fn a_tombstone_survives_the_round_trip() {
        let key = UniqueKey {
            is_deleted: true,
            ..UniqueKey::new("gone".to_string(), vec!["a".to_string()])
        };
        assert!(UniqueKey::from_vec(&key.into_vec()).unwrap().is_deleted);
    }

    #[test]
    fn a_deferrable_key_round_trips() {
        for deferral in [Deferral::NotDeferrable, Deferral::DeferrableImmediate, Deferral::DeferrableDeferred] {
            let key = UniqueKey { deferral, ..UniqueKey::new("k".to_string(), vec!["a".to_string(), "b".to_string()]) };
            let read = UniqueKey::from_vec(&key.into_vec()).unwrap();
            assert!(read.deferral == deferral);
            assert_eq!(read.columns, key.columns);
        }
    }

    #[test]
    fn a_column_says_when_its_key_is_checked() {
        let said = |text: &str| inline_deferral(&text.split_whitespace().collect::<Vec<_>>());
        assert!(matches!(said("UNIQUE"), Ok(Deferral::NotDeferrable)));
        assert!(matches!(said("PRIMARY KEY DEFERRABLE"), Ok(Deferral::DeferrableImmediate)));
        assert!(matches!(said("NOT NULL UNIQUE INITIALLY DEFERRED"), Ok(Deferral::DeferrableDeferred)));
        // The reference's, not the key's.
        assert!(matches!(said("UNIQUE REFERENCES p (id) DEFERRABLE"), Ok(Deferral::NotDeferrable)));
        assert!(said("NOT NULL DEFERRABLE").unwrap_err().starts_with("42601"));
    }

    /// A partial key's two records, and what a build that predates them makes
    /// of each: a tombstone, so it never enforces the key over every row.
    #[test]
    fn a_partial_key_round_trips_and_older_builds_skip_it() {
        let key = UniqueKey {
            predicate: Some("deleted_at IS NULL AND status <> 'x'".to_string()),
            ..UniqueKey::new("users_email_live".to_string(), vec!["email".to_string()])
        };
        let main = key.into_vec();
        let predicate = key.predicate_record().expect("a partial key has one");
        match decode(&main).unwrap() {
            Record::Key(k) => {
                assert_eq!(k.columns, key.columns);
                assert!(!k.is_deleted);
                assert_eq!(k.predicate.as_deref(), Some(""));
            }
            Record::Predicate { .. } => panic!("the key record read as a predicate"),
        }
        match decode(&predicate).unwrap() {
            Record::Predicate { name, text } => {
                assert_eq!(name, "users_email_live");
                assert_eq!(text, "deleted_at IS NULL AND status <> 'x'");
            }
            Record::Key(_) => panic!("the predicate record read as a key"),
        }
        // The flag byte an older build tests with `!= 0`.
        let flag_at = 129 + 129 * MAX_COLUMNS + 1;
        assert_ne!(main[flag_at], 0);
        assert_ne!(predicate[flag_at], 0);
        // Dropped, it is an ordinary tombstone.
        let dropped = UniqueKey {
            is_deleted: true,
            ..key.clone()
        };
        assert_eq!(dropped.into_vec()[flag_at], FLAG_DELETED);
        assert!(UniqueKey::new("k".into(), vec!["a".into()]).predicate_record().is_none());
    }

    #[test]
    fn a_partial_clause_keeps_its_predicate() {
        let key = parsed("CONSTRAINT live UNIQUE (email) WHERE (deleted_at IS NULL)");
        assert_eq!(key.columns, vec!["email".to_string()]);
        assert_eq!(key.predicate.as_deref(), Some("(deleted_at IS NULL)"));
        assert_eq!(key.predicate_display().as_deref(), Some("(deleted_at IS NULL)"));
        let key = parsed("UNIQUE (tenant_id, slug) WHERE active");
        assert_eq!(key.predicate_display().as_deref(), Some("active"));
        assert_eq!(parsed("UNIQUE (a)").predicate, None);
        assert!(parse_clause("UNIQUE (a) WHERE", "t").is_err());
        // `(a) OR (b)` is not one group.
        let key = parsed("UNIQUE (a) WHERE (b IS NULL) OR (c > 1)");
        assert_eq!(key.predicate_display().as_deref(), Some("((b IS NULL) OR (c > 1))"));
    }

    /// The predicate is judged as a `WHERE` is: a row is covered only when it
    /// is true, so a NULL leaves the row out, and `IS NULL` reads the
    /// companion rather than being folded to false.
    #[test]
    fn a_predicate_is_judged_like_a_where() {
        use crate::core::db_type::DbType;
        use crate::core::row::row::{Column, Row, schema_id_of};
        use crate::core::row::schema::SchemaField;

        let fields: smallvec::SmallVec<[SchemaField; 20]> = smallvec::smallvec![
            SchemaField::new("email".into(), DbType::STRING, 0, 0, 0, false),
            SchemaField::new("deleted_at".into(), DbType::DATETIME, 8, 0, 1, false),
            SchemaField::new("__null_deleted_at".into(), DbType::U8, 1, 0, 2, false),
            SchemaField::new("archived".into(), DbType::BOOL, 1, 0, 3, false),
            SchemaField::new("__null_archived".into(), DbType::U8, 1, 0, 4, false),
            SchemaField::new("status".into(), DbType::STRING, 0, 0, 5, false),
        ];
        let row = |deleted_null: bool, archived: Option<bool>, status: &str| {
            let cell = |wo: u64, bytes: &[u8], t: DbType| {
                let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
                mb.into_slice_mut().copy_from_slice(bytes);
                Column {
                    schema_id: schema_id_of(wo),
                    data: mb,
                    column_type: t,
                }
            };
            Row {
                position: 0,
                columns: vec![
                    cell(1, &0i64.to_le_bytes(), DbType::DATETIME),
                    cell(2, &[u8::from(deleted_null)], DbType::U8),
                    cell(3, &[u8::from(archived == Some(true))], DbType::BOOL),
                    cell(4, &[u8::from(archived.is_none())], DbType::U8),
                    cell(5, status.as_bytes(), DbType::STRING),
                ]
                .into(),
                length: 0,
            }
        };
        let key = |predicate: &str| UniqueKey {
            predicate: Some(predicate.to_string()),
            ..UniqueKey::new("k".into(), vec!["email".into()])
        };

        let live = key("deleted_at IS NULL");
        assert!(live.covers(&row(true, Some(false), "a"), &fields).unwrap());
        assert!(!live.covers(&row(false, Some(false), "a"), &fields).unwrap());

        // `NOT archived` holds for false only; a NULL is not true.
        let unarchived = key("NOT archived");
        assert!(unarchived.covers(&row(true, Some(false), "a"), &fields).unwrap());
        assert!(!unarchived.covers(&row(true, Some(true), "a"), &fields).unwrap());
        assert!(!unarchived.covers(&row(true, None, "a"), &fields).unwrap());

        let status = key("status IN ('active', 'trialing') AND deleted_at IS NULL");
        assert!(status.covers(&row(true, None, "trialing"), &fields).unwrap());
        assert!(!status.covers(&row(true, None, "canceled"), &fields).unwrap());
        assert!(!status.covers(&row(false, None, "active"), &fields).unwrap());

        // An ordinary key covers every row.
        let full = UniqueKey::new("k".into(), vec!["email".into()]);
        assert!(full.covers(&row(false, None, ""), &fields).unwrap());

        // What the rewriter does not read is evaluated as written.
        let lower = key("lower(status) = 'a'");
        assert!(lower.covers(&row(true, None, "A"), &fields).unwrap());
        assert!(!lower.covers(&row(true, None, "b"), &fields).unwrap());
        let like = key("status LIKE 'a%'");
        assert!(like.covers(&row(true, None, "ab"), &fields).unwrap());
        assert!(!like.covers(&row(true, None, "ba"), &fields).unwrap());
        let absent = key("coalesce(archived, true)");
        assert!(absent.covers(&row(true, None, "a"), &fields).unwrap());
        assert!(!absent.covers(&row(true, Some(false), "a"), &fields).unwrap());

        // What the evaluator cannot read is refused, never guessed at.
        assert!(key("no_such(status) = 'a'").condition(&fields).is_err());
        assert!(key("length(gone) = 1").condition(&fields).is_err());
        assert!(key("status > (SELECT 'a')").condition(&fields).is_err());
    }

    fn soft_delete_fields() -> smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]> {
        use crate::core::db_type::DbType;
        use crate::core::row::schema::SchemaField;
        smallvec::smallvec![
            SchemaField::new("email".into(), DbType::STRING, 0, 0, 0, false),
            SchemaField::new("deleted_at".into(), DbType::DATETIME, 8, 0, 1, false),
            SchemaField::new("__null_deleted_at".into(), DbType::U8, 1, 0, 2, false),
            SchemaField::new("active".into(), DbType::BOOL, 1, 0, 3, false),
            SchemaField::new("__null_active".into(), DbType::U8, 1, 0, 4, false),
            SchemaField::new("note".into(), DbType::STRING, 0, 0, 5, false),
        ]
    }

    /// `DROP COLUMN` takes the partial keys whose predicate reads the column,
    /// through the column or its NULL flag, and leaves every other key.
    #[test]
    fn a_dropped_column_takes_the_predicates_that_read_it() {
        let fields = soft_delete_fields();
        let key = |name: &str, predicate: Option<&str>| UniqueKey {
            predicate: predicate.map(str::to_string),
            ..UniqueKey::new(name.into(), vec!["email".into()])
        };
        let keys = vec![
            key("live", Some("deleted_at IS NULL")),
            key("live_active", Some("active AND deleted_at IS NULL")),
            key("active_only", Some("active")),
            key("full", None),
            // Already unenforced: the drop does not change what it reads.
            key("broken", Some("gone IS NULL")),
        ];
        assert_eq!(dropped_with_column(&keys, &fields, "deleted_at"), vec!["live", "live_active"]);
        assert_eq!(dropped_with_column(&keys, &fields, "ACTIVE"), vec!["live_active", "active_only"]);
        assert!(dropped_with_column(&keys, &fields, "note").is_empty());
        assert!(dropped_with_column(&keys, &fields, "email").is_empty());
    }

    /// A predicate that no longer compiles is reported once, not on every
    /// write the key is checked for.
    #[test]
    fn an_uncompilable_predicate_is_reported_once() {
        let fields = soft_delete_fields();
        let key = UniqueKey {
            predicate: Some("gone IS NULL".to_string()),
            ..UniqueKey::new("k".into(), vec!["email".into()])
        };
        let write = crate::core::row::row::RowWrite {
            columns_writing_data: smallvec::SmallVec::new(),
        };
        for _ in 0..3 {
            assert!(partial_check(&key, &fields, &write).unwrap().is_none());
        }
        assert!(!key.compiled.first_report(), "the failure was already reported");
    }

    fn parsed(clause: &str) -> UniqueKey {
        parse_clause(clause, "t").unwrap().unwrap()
    }

    #[test]
    fn a_single_column_constraint_parses() {
        let key = parsed("UNIQUE (email)");
        assert_eq!(key.columns, vec!["email".to_string()]);
        assert_eq!(key.name, "t_email_key");
    }

    #[test]
    fn a_composite_constraint_keeps_every_column_in_order() {
        let key = parsed("UNIQUE (org_id, user_id)");
        assert_eq!(
            key.columns,
            vec!["org_id".to_string(), "user_id".to_string()]
        );
        assert_eq!(key.name, "t_org_id_user_id_key");
    }

    #[test]
    fn a_named_constraint_keeps_its_name() {
        let key = parsed("CONSTRAINT uq_membership UNIQUE (org_id, user_id)");
        assert_eq!(key.name, "uq_membership");
        assert_eq!(
            key.columns,
            vec!["org_id".to_string(), "user_id".to_string()]
        );
    }

    /// `PRIMARY KEY` is `UNIQUE NOT NULL`; the uniqueness half lands here.
    #[test]
    fn a_primary_key_is_a_unique_constraint() {
        assert_eq!(parsed("PRIMARY KEY (id)").columns, vec!["id".to_string()]);
        assert_eq!(
            parsed("CONSTRAINT pk PRIMARY KEY (a, b)").columns,
            vec!["a".to_string(), "b".to_string()]
        );
    }

    #[test]
    fn quoted_identifiers_are_unwrapped() {
        assert_eq!(
            parsed(r#"UNIQUE ("orgId", "userId")"#).columns,
            vec!["orgId".to_string(), "userId".to_string()]
        );
    }

    #[test]
    fn an_unnamed_primary_key_is_named_like_postgresql_names_it() {
        assert_eq!(parsed("PRIMARY KEY (a, b)").name, "t_pkey");
        assert_eq!(parsed("UNIQUE (a, b)").name, "t_a_b_key");
        assert_eq!(parsed("CONSTRAINT mine PRIMARY KEY (a, b)").name, "mine");
    }

    /// What `pg_dump` writes around a column is dropped; an expression is
    /// refused as unsupported, not misreported as a missing column.
    #[test]
    fn index_item_modifiers_are_dropped_and_expressions_refused() {
        assert_eq!(
            parsed("UNIQUE (email DESC NULLS LAST, \"orgId\" text_pattern_ops)").columns,
            vec!["email".to_string(), "orgId".to_string()]
        );
        for expression in ["UNIQUE (lower(email))", "UNIQUE ((a + b))", "UNIQUE (a, lower(b))", "UNIQUE (a COLLATE \"C\")"] {
            let error = parse_clause(expression, "t").unwrap_err();
            assert!(error.contains("not supported"), "{}: {}", expression, error);
        }
        // The predicate after an expression list is not mistaken for part of it.
        assert!(parse_clause("UNIQUE (lower(email)) WHERE (deleted_at IS NULL)", "t").is_err());
    }

    /// Anything that is not a unique constraint falls through, so a caller can
    /// walk a whole `CREATE TABLE` body with this.
    #[test]
    fn another_kind_of_clause_falls_through() {
        assert_eq!(parse_clause("id INTEGER", "t").unwrap(), None);
        assert_eq!(
            parse_clause("FOREIGN KEY (a) REFERENCES u (b)", "t").unwrap(),
            None
        );
        assert_eq!(parse_clause("CHECK (a > 0)", "t").unwrap(), None);
        assert_eq!(
            parse_clause("CONSTRAINT c CHECK (a > 0)", "t").unwrap(),
            None
        );
    }

    /// A constraint that cannot be honoured is an error, never a silent skip.
    #[test]
    fn an_unusable_constraint_is_reported() {
        assert!(
            parse_clause("UNIQUE", "t")
                .unwrap_err()
                .contains("list its columns")
        );
        assert!(
            parse_clause("UNIQUE (", "t")
                .unwrap_err()
                .contains("not closed")
        );
        assert!(
            parse_clause("UNIQUE ()", "t")
                .unwrap_err()
                .contains("no columns")
        );
        let wide = (0..MAX_COLUMNS + 1)
            .map(|i| format!("c{}", i))
            .collect::<Vec<_>>()
            .join(", ");
        assert!(
            parse_clause(&format!("UNIQUE ({})", wide), "t")
                .unwrap_err()
                .contains("at most")
        );
    }

    /// What a key says of its NULLs is read, kept in its record beside what
    /// made it, and taken where PostgreSQL's grammar has it alone.
    #[test]
    fn nulls_not_distinct_is_read_and_kept() {
        for (clause, equal) in [
            ("UNIQUE NULLS NOT DISTINCT (a, b)", true),
            ("CONSTRAINT u UNIQUE nulls not distinct (a)", true),
            ("CONSTRAINT u UNIQUE (a) AS INDEX NULLS NOT DISTINCT", true),
            ("CONSTRAINT u UNIQUE (a) AS INDEX NULLS NOT DISTINCT WHERE b IS NULL", true),
            ("CONSTRAINT u UNIQUE (a) AS INDEX NULLS DISTINCT", false),
            ("UNIQUE NULLS DISTINCT (a, b)", false),
            ("UNIQUE (a, b)", false),
            ("CONSTRAINT u UNIQUE (a) AS INDEX WHERE note = 'NULLS NOT DISTINCT'", false),
        ] {
            let key = parsed(clause);
            assert_eq!(key.nulls_equal, equal, "{clause}");
            let kept = UniqueKey::from_vec(&key.into_vec()).unwrap();
            assert_eq!((kept.nulls_equal, kept.from_index, kept.primary), (equal, clause.contains("INDEX"), false), "{clause}");
        }
        assert!(!UniqueKey::from_vec(&parsed("PRIMARY KEY (a)").into_vec()).unwrap().nulls_equal);
        for clause in ["UNIQUE (a, b) NULLS NOT DISTINCT", "PRIMARY KEY NULLS NOT DISTINCT (a)", "UNIQUE (a) NULLS DISTINCT"] {
            assert!(parse_clause(clause, "t").unwrap_err().contains("syntax error"), "{clause}");
        }
    }
}

#[cfg(test)]
mod strip_if_not_exists_tests {
    use super::*;

    #[test]
    fn if_not_exists_is_taken_out_wherever_the_rewrite_puts_it() {
        for (given, want, tolerant) in [
            ("CONSTRAINT IF NOT EXISTS u UNIQUE (c)", "CONSTRAINT u UNIQUE (c)", true),
            ("constraint if  not exists \"u\" UNIQUE (a, b) WHERE c", "CONSTRAINT \"u\" UNIQUE (a, b) WHERE c", true),
            ("IF NOT EXISTS CONSTRAINT u UNIQUE (c)", "CONSTRAINT u UNIQUE (c)", true),
            ("IF NOT EXISTS UNIQUE (c)", "UNIQUE (c)", true),
            ("CONSTRAINT u UNIQUE (c)", "CONSTRAINT u UNIQUE (c)", false),
            ("CONSTRAINT if_x UNIQUE (c)", "CONSTRAINT if_x UNIQUE (c)", false),
            ("CONSTRAINT ifnot UNIQUE (c)", "CONSTRAINT ifnot UNIQUE (c)", false),
        ] {
            assert_eq!(strip_if_not_exists(given), (want.to_string(), tolerant), "{given}");
        }
        // A name beginning with a multi-byte character is a name, never a
        // keyword, and never a panic.
        for given in [
            "CONSTRAINT 価格_chk CHECK (a > 0)",
            "CONSTRAINT aé_chk CHECK (a > 0)",
            "CONSTRAINT \"名\" UNIQUE (c)",
            "CONSTRAINT éif UNIQUE (c)",
            "価格 UNIQUE (c)",
            "CONSTRAINTé x UNIQUE (c)",
            "IF NOT EXISTSé",
            "IFé NOT EXISTS CONSTRAINT x UNIQUE (c)",
        ] {
            assert_eq!(strip_if_not_exists(given), (given.to_string(), false), "{given}");
        }
        assert_eq!(
            strip_if_not_exists("CONSTRAINT IF NOT EXISTS 価格 UNIQUE (c)"),
            ("CONSTRAINT 価格 UNIQUE (c)".to_string(), true)
        );
        let (stripped, _) = strip_if_not_exists("CONSTRAINT IF NOT EXISTS u UNIQUE (c)");
        let key = parse_clause(&stripped, "t").unwrap().expect("a unique key");
        assert_eq!((key.name.as_str(), key.columns.as_slice()), ("u", &["c".to_string()][..]));
    }
}

#[cfg(test)]
mod constraint_name_tests {
    use super::*;

    #[test]
    fn a_constraint_name_is_read_quoted_or_bare_and_never_sliced() {
        for (given, name, rest) in [
            ("CONSTRAINT u UNIQUE (c)", "u", "UNIQUE (c)"),
            ("CONSTRAINT \"my key\" UNIQUE (d)", "my key", "UNIQUE (d)"),
            ("CONSTRAINT \"a \"\"q\"\" b\" UNIQUE (d)", "a \"q\" b", "UNIQUE (d)"),
            ("CONSTRAINT \"名 前\" UNIQUE (c)", "名 前", "UNIQUE (c)"),
            ("CONSTRAINT 価格_uq UNIQUE (c)", "価格_uq", "UNIQUE (c)"),
            ("constraint \"unique\" EXCLUDE USING gist (c WITH =)", "unique", "EXCLUDE USING gist (c WITH =)"),
        ] {
            assert_eq!(split_constraint_name(given).unwrap(), (Some(name.to_string()), rest), "{given}");
        }
        assert_eq!(split_constraint_name("UNIQUE (c)").unwrap(), (None, "UNIQUE (c)"));
        assert!(split_constraint_name("CONSTRAINT \"open UNIQUE (c)").is_err());
        let key = parse_clause("CONSTRAINT \"my key\" UNIQUE (d)", "t").unwrap().expect("a unique key");
        assert_eq!((key.name.as_str(), key.columns.as_slice()), ("my key", &["d".to_string()][..]));
        let key = parse_clause("CONSTRAINT \"名\" UNIQUE (c)", "t").unwrap().expect("a unique key");
        assert_eq!(key.name, "名");
        let key = parse_clause("CONSTRAINT \"unique\" EXCLUDE USING gist (c WITH =)", "t").unwrap().expect("an exclusion");
        assert!(key.exclusion.is_some() && key.name == "unique");
    }
}

#[cfg(test)]
mod stored_name_tests {
    use super::*;

    #[test]
    fn a_numbered_name_keeps_its_label_and_number() {
        let stem = "é".repeat(70); // 140 bytes
        let name = name_with_label(&stem, "_key12");
        assert!(name.len() <= 128 && name.ends_with("_key12"), "{name}");
        assert!(name.starts_with("éé"));
        let mut taken: Vec<String> = Vec::new();
        for n in 0..12 {
            let chosen = choose_name(&stem, "_key", |c| taken.iter().any(|t| t == c)).unwrap();
            assert!(chosen.len() <= 128 && !taken.contains(&chosen), "{n}: {chosen}");
            taken.push(chosen);
        }
        assert_eq!(taken[11], name_with_label(&stem, "_key11"));
        // Bounded: every name taken is an error.
        assert!(choose_name(&stem, "_key", |_| true).is_err());
        // A long table's derived names keep their labels.
        let table = "t".repeat(125);
        assert!(parse_clause("PRIMARY KEY (a, b)", &table).unwrap().unwrap().name.ends_with("_pkey"));
        assert!(parse_clause("UNIQUE (a)", &table).unwrap().unwrap().name.ends_with("_key"));
    }

    #[test]
    fn a_name_is_cut_to_its_stored_bytes_where_it_is_read() {
        let long = "n".repeat(131);
        let cut = "n".repeat(128);
        let read = |clause: &str| split_constraint_name(clause).unwrap().0.unwrap();
        assert_eq!(read(&format!("CONSTRAINT {long} UNIQUE (a)")), cut);
        assert_eq!(dropped_constraint(&format!("CONSTRAINT {long}")).unwrap().0, cut);
        // A multi-byte name, cut at a character boundary.
        let wide = "é".repeat(65);
        assert_eq!(read(&format!("CONSTRAINT \"{wide}\" UNIQUE (a)")), "é".repeat(64));
        assert_eq!(dropped_constraint(&format!("CONSTRAINT IF EXISTS \"{wide}\"")).unwrap(), ("é".repeat(64), true));
        // The record holds what was read: the same string comes back.
        let key = parse_clause(&format!("CONSTRAINT {long} UNIQUE (a)"), "t").unwrap().unwrap();
        assert_eq!(UniqueKey::from_vec(&key.into_vec()).unwrap().name, cut);
        // A derived name too.
        let col = "c".repeat(130);
        let derived = parse_clause(&format!("UNIQUE ({col})"), "t").unwrap().unwrap();
        assert_eq!(derived.name.len(), 128);
        assert!(is_primary_key_clause("CONSTRAINT k PRIMARY KEY (a)") && is_primary_key_clause(" primary key (a)"));
        assert!(!is_primary_key_clause("CONSTRAINT \"primary key\" UNIQUE (a)") && !is_primary_key_clause("UNIQUE (a)"));
    }

    #[test]
    fn names_are_stored_as_utf8_and_dropped_by_the_name_given() {
        for name in ["my key", "名", "价格 x", "a\"b", "plain_name"] {
            let key = UniqueKey {
                name: name.to_string(),
                columns: vec!["名前".to_string(), "c".to_string()],
                is_deleted: false,
                predicate: None,
                compiled: Default::default(),
                from_index: false,
                primary: false,
                nulls_equal: false,
                exclusion: None,
                deferral: Default::default(),
            };
            let back = UniqueKey::from_vec(&key.into_vec()).unwrap();
            assert_eq!((back.name.as_str(), back.columns.as_slice()), (name, key.columns.as_slice()), "{name}");
        }
        // An exclusion constraint's method and operators are kept beside it.
        let clause = "CONSTRAINT x EXCLUDE USING gist (a WITH =, b WITH <>, r WITH &&, s WITH -|-)";
        let key = parse_clause(clause, "t").unwrap().unwrap();
        let back = UniqueKey::from_vec(&key.into_vec()).unwrap();
        assert_eq!((&back.exclusion, &back.columns), (&key.exclusion, &key.columns));
        assert_eq!(crate::core::rql::exclusion::definition(&back, |c| c.to_string()).unwrap(), clause["CONSTRAINT x ".len()..]);
        assert!(sidecar_holds_an_exclusion(&key.into_vec()) && !sidecar_holds_an_exclusion(&UniqueKey::new("k".into(), vec!["a".into()]).into_vec()));
        assert!(!back.is_whole() && !back.is_index());
        assert_eq!(back.deferral, Deferral::NotDeferrable);
        // The first operator shares its byte with the key's deferral.
        for deferral in [Deferral::DeferrableImmediate, Deferral::DeferrableDeferred] {
            let back = UniqueKey::from_vec(&UniqueKey { deferral, ..key.clone() }.into_vec()).unwrap();
            assert_eq!((back.deferral, &back.exclusion), (deferral, &key.exclusion));
        }
        // Cut within 128 bytes at a character boundary, never inside one.
        let long = "名".repeat(50);
        let key = UniqueKey { name: long.clone(), columns: vec!["c".into()], is_deleted: false, predicate: None, compiled: Default::default(), from_index: false, primary: false, nulls_equal: false, exclusion: None, deferral: Default::default() };
        let back = UniqueKey::from_vec(&key.into_vec()).unwrap();
        assert!(long.starts_with(&back.name) && back.name.len() <= 128 && back.name.len() % 3 == 0);
        for (given, name, if_exists) in [
            ("CONSTRAINT \"my key\"", "my key", false),
            ("CONSTRAINT IF EXISTS \"名\" CASCADE", "名", true),
            ("CONSTRAINT 価格_uq", "価格_uq", false),
            ("constraint if exists plain RESTRICT", "plain", true),
            ("CONSTRAINT \"if\"", "if", false),
        ] {
            assert_eq!(dropped_constraint(given).unwrap(), (name.to_string(), if_exists), "{given}");
        }
    }
}

#[cfg(test)]
mod primary_key_tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::row::schema::{SchemaField, TableSchema};

    fn schema(header: Option<&str>, unique_columns: &[&str], keys: Vec<UniqueKey>) -> TableSchema {
        let mut schema = TableSchema::new("t".to_string(), false);
        for (at, name) in ["id", "a", "b"].into_iter().enumerate() {
            let mut field = SchemaField::new(name.to_string(), DbType::I32, 4, 0, at as u64, unique_columns.contains(&name));
            field.is_unique = unique_columns.contains(&name);
            schema.fields.push(field);
        }
        schema.primary_key = header.map(str::to_string);
        schema.unique_keys = keys;
        schema
    }

    fn key(name: &str, columns: &[&str], primary: bool) -> UniqueKey {
        UniqueKey { primary, ..UniqueKey::new(name.to_string(), columns.iter().map(|c| c.to_string()).collect()) }
    }

    /// The mark is the byte after the name. A record written before it is
    /// read unmarked, and one written with it reads to an older build as the
    /// same name, columns and live key.
    #[test]
    fn the_mark_is_kept_beside_the_name_and_costs_an_older_reader_nothing() {
        let marked = key("orders_primary", &["id"], true);
        let raw = marked.into_vec();
        assert_eq!(raw[ORIGIN_AT], ORIGIN_PRIMARY);
        assert_eq!(UniqueKey::from_vec(&raw).unwrap(), marked);
        // The byte says one of three things, each read back as written: a
        // constraint, a key `CREATE UNIQUE INDEX` made, the primary key.
        let constraint = key("u", &["a"], false);
        let index = UniqueKey { from_index: true, ..key("ix", &["a"], false) };
        for (record, byte) in [(&constraint, ORIGIN_CONSTRAINT), (&index, ORIGIN_INDEX), (&marked, ORIGIN_PRIMARY)] {
            let raw = record.into_vec();
            assert_eq!(raw[ORIGIN_AT], byte, "{}", record.name);
            let back = UniqueKey::from_vec(&raw).unwrap();
            assert_eq!((back.primary, back.from_index), (record.primary, record.from_index), "{}", record.name);
        }
        // A primary key is no index's key, and an index's is no primary key:
        // the two marks shared a byte and a value once, and an index read
        // as the table's primary key.
        let read = UniqueKey::from_vec(&marked.into_vec()).unwrap();
        assert!(read.primary && !read.from_index && !read.is_index());
        let read = UniqueKey::from_vec(&index.into_vec()).unwrap();
        assert!(read.from_index && !read.primary);
        // Both asked for, the primary key wins the byte.
        let both = UniqueKey { from_index: true, ..marked.clone() };
        assert_eq!(both.into_vec()[ORIGIN_AT], ORIGIN_PRIMARY);
        // What an older build reads: the name up to its NUL, the flag byte.
        assert_eq!(read_name(&raw, 0).unwrap(), "orders_primary");
        assert_eq!(raw[129 + 129 * MAX_COLUMNS + 1], FLAG_LIVE);
        // A name that fills its slot stops short of the mark.
        let long = key(&"k".repeat(MAX_NAME_BYTES), &["id"], true);
        let read = UniqueKey::from_vec(&long.into_vec()).unwrap();
        assert!(read.primary && read.name.len() == MAX_NAME_BYTES);
        // A record from before the mark, and a dropped or partial one.
        let old = key("t_pkey", &["a", "b"], false);
        assert!(!UniqueKey::from_vec(&old.into_vec()).unwrap().primary);
        // A record rewritten from what was read keeps its mark: a tombstone
        // (`remove`), a column's rename (`column_declarations`).
        let dropped = UniqueKey::from_vec(&UniqueKey { is_deleted: true, ..key("x", &["id"], true) }.into_vec()).unwrap();
        assert!(dropped.is_deleted && dropped.primary);
        let renamed = UniqueKey { columns: vec!["ident".to_string()], ..UniqueKey::from_vec(&raw).unwrap() };
        assert_eq!(renamed.into_vec()[ORIGIN_AT], ORIGIN_PRIMARY);
        // Only PRIMARY KEY is one.
        assert!(!parse_clause("CONSTRAINT ix UNIQUE (a) AS INDEX", "t").unwrap().unwrap().primary);
        assert!(parse_clause("CONSTRAINT k1 PRIMARY KEY (a, b)", "t").unwrap().unwrap().primary);
        assert!(parse_clause("PRIMARY KEY (id)", "t").unwrap().unwrap().primary);
        assert!(!parse_clause("CONSTRAINT k1 UNIQUE (a, b)", "t").unwrap().unwrap().primary);
    }

    /// One rule for every reader: the marked record under any name, then
    /// what told a primary key before the mark.
    #[test]
    fn the_primary_key_is_the_marked_record_or_what_named_it_before() {
        let pk = |schema: &TableSchema| primary_key_of(schema).map(|k| (k.name, k.columns.join(","), k.inline));
        let found = |name: &str, columns: &str, inline: bool| Some((name.to_string(), columns.to_string(), inline));
        // Declared with its column: the header and the column's flag.
        assert_eq!(pk(&schema(Some("id"), &["id"], vec![])), found("t_pkey", "id", true));
        // Marked, whatever it is called, with a header column or without.
        assert_eq!(pk(&schema(Some("id"), &[], vec![key("orders_primary", &["id"], true)])), found("orders_primary", "id", false));
        assert_eq!(pk(&schema(None, &[], vec![key("u", &["a"], false), key("k", &["a", "b"], true)])), found("k", "a,b", false));
        // From before the mark: the record over the header's column (the
        // one called `<table>_pkey` first), and the composite one by name.
        assert_eq!(
            pk(&schema(Some("id"), &[], vec![key("other", &["id"], false), key("t_pkey", &["id"], false)])),
            found("t_pkey", "id", false)
        );
        assert_eq!(pk(&schema(Some("id"), &[], vec![key("custom", &["id"], false)])), found("custom", "id", false));
        assert_eq!(pk(&schema(None, &[], vec![key("T_PKEY", &["a", "b"], false)])), found("T_PKEY", "a,b", false));
        // A UNIQUE is none, nor a dropped or partial key that is marked.
        assert_eq!(pk(&schema(None, &["a"], vec![key("t_a_b_key", &["a", "b"], false)])), None);
        let dropped = UniqueKey { is_deleted: true, ..key("k", &["a", "b"], true) };
        assert_eq!(pk(&schema(None, &[], vec![dropped])), None);
        // Nor a unique index over the header's column or called `<table>_pkey`.
        let index = |name: &str, columns: &[&str]| UniqueKey { from_index: true, ..key(name, columns, false) };
        assert_eq!(
            pk(&schema(Some("id"), &[], vec![index("ix", &["id"]), key("custom", &["id"], false)])),
            found("custom", "id", false)
        );
        assert_eq!(pk(&schema(None, &[], vec![index("t_pkey", &["a", "b"])])), None);
        // Known as another table (a schema read under a new name).
        assert_eq!(
            primary_key_of_named(&schema(None, &[], vec![key("u_pkey", &["a", "b"], false)]), "u").map(|k| k.name),
            Some("u_pkey".to_string())
        );
    }
}

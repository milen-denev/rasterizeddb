//! Enumerated types, `CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')`.
//!
//! # Storage
//!
//! A type is a row of the per-database system table [`TYPE_TABLE`]: its name
//! and its labels in their order. The row is written with SQL in the
//! statement's transaction, as a view's is (`views`), so `ROLLBACK` undoes
//! it and a migration may create a type and a table using it in one block.
//!
//! # Columns
//!
//! A column of an enum type is a `text` column holding the label, with a
//! `CHECK` that it is one: `CONSTRAINT "__enum_mood__m" CHECK (m IN ('sad',
//! 'ok', 'happy'))`. The constraint's name says which type it stands for,
//! so the columns of a type are found from the tables' own constraints,
//! whatever was renamed since; `ALTER TYPE … ADD VALUE` replaces each of
//! them. The `__` prefix keeps it out of what a client lists, as PostgreSQL
//! lists no constraint for an enum.
//!
//! # Reading
//!
//! Before anything else reads a statement, [`rewrite`] turns each use of a
//! type into its stored form: `::mood` and `CAST(… AS mood)` are `text` (a
//! literal that is no label refused 22P02, as PostgreSQL refuses it) and a
//! column declared `mood` is `text` with its constraint.
//!
//! Before that, `enum_order` writes every comparison, `ORDER BY`, `max` and
//! `min` of an enum value by its label's place in the type, as PostgreSQL
//! orders them, not by its text.
//!
//! Not done (documented in docs/postgres-compatibility.md): a row sent to
//! the client types the column `text`.

use std::sync::atomic::{AtomicBool, Ordering};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::enum_order;
use crate::core::sql_scan::{is_identifier_byte, matching_close, skip_comment, skip_quoted, split_top_level};

/// The system table types are kept in.
pub const TYPE_TABLE: &str = "__rdb_types";

const TYPE_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_types (name TEXT PRIMARY KEY, labels TEXT NOT NULL)";

/// The prefix of the constraint that keeps an enum column to its labels.
pub const CONSTRAINT_PREFIX: &str = "__enum_";

pub type Refusal = (&'static str, String);

pub(crate) fn refusal(code: &'static str, message: impl Into<String>) -> Refusal {
    (code, message.into())
}

/// An enum type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumType {
    pub name: String,
    pub labels: Vec<String>,
}

impl EnumType {
    /// The oid it is listed under: stable for a name, in a range no
    /// built-in type or relation uses. Its array type's is the next one.
    pub fn oid(&self) -> i64 {
        oid_of(&self.name)
    }

    pub(crate) fn label_list(&self) -> String {
        self.labels.iter().map(|l| crate::auth::quote(l)).collect::<Vec<_>>().join(", ")
    }
}

/// Where the types a client makes are numbered from; the array of one is next
/// to it. A table's row has a type by the table's name.
pub(crate) const FIRST_OID: i64 = 900_000_000;

pub fn oid_of(name: &str) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    FIRST_OID + ((h % 50_000_000) as i64) * 2
}

/// The names of the types a database has had: a superset of those any
/// snapshot sees, so a statement naming none costs a few substring checks.
#[derive(Default)]
pub struct TypeRegistry {
    names: dashmap::DashMap<String, ()>,
    pub(crate) loaded: AtomicBool,
}

impl TypeRegistry {
    pub(crate) fn note(&self, name: &str) {
        self.names.insert(name.to_string(), ());
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// Whether the database has had a type of this name.
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.names.contains_key(name)
    }

    pub(crate) fn mentioned_in(&self, sql: &str) -> Vec<String> {
        self.names
            .iter()
            .filter(|e| crate::core::sql_scan::contains_ignore_ascii_case(sql, e.key().as_bytes()))
            .map(|e| e.key().clone())
            .collect()
    }
}

/// A type statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeStatement {
    Create { name: String, labels: Vec<String> },
    Drop { names: Vec<String>, if_exists: bool, cascade: bool },
    AddValue { name: String, label: String, if_not_exists: bool, place: Option<(bool, String)> },
    Rename { name: String, to: String },
    RenameValue { name: String, from: String, to: String },
    /// `OWNER TO role`: a type has no owner here, so nothing changes.
    Owner { name: String },
}

/// Words of `sql` as a type statement reads them: identifiers folded
/// (`"Mood"` kept as written), string literals with their quotes.
fn words(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() || b == b';' {
            i += 1;
        } else if b == b'\'' || b == b'"' {
            let end = skip_quoted(bytes, i).unwrap_or(bytes.len());
            out.push(sql[i..end].to_string());
            i = end;
        } else if matches!(b, b'(' | b')' | b',' | b'.') {
            out.push((b as char).to_string());
            i += 1;
        } else {
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() && !matches!(bytes[i], b'(' | b')' | b',' | b';' | b'\'' | b'"' | b'.') {
                i += 1;
            }
            out.push(sql[start..i].to_string());
        }
    }
    out
}

/// An identifier as PostgreSQL folds it.
pub fn fold(word: &str) -> String {
    match word.strip_prefix('"').and_then(|w| w.strip_suffix('"')) {
        Some(q) => q.replace("\"\"", "\""),
        None => word.to_ascii_lowercase(),
    }
}

/// A string literal's text, `None` for anything else.
fn literal(word: &str) -> Option<String> {
    word.strip_prefix('\'').and_then(|w| w.strip_suffix('\'')).map(|w| w.replace("''", "'"))
}

fn kw(word: Option<&String>, k: &str) -> bool {
    word.is_some_and(|w| w.eq_ignore_ascii_case(k))
}

/// A type name at `w[*at..]`, `schema.name` or `name`, folded; `public` and
/// `pg_catalog` are the one schema here.
fn type_name(w: &[String], at: &mut usize) -> Option<String> {
    let first = w.get(*at)?;
    if first == "(" || first == ")" || first == "," || literal(first).is_some() {
        return None;
    }
    *at += 1;
    if w.get(*at).is_some_and(|d| d == ".") {
        let name = w.get(*at + 1)?;
        *at += 2;
        return Some(fold(name));
    }
    Some(fold(first))
}

/// `CREATE TYPE … AS ENUM`, `DROP TYPE`, `ALTER TYPE` parsed; `None` for any
/// other statement, an error for a type statement that is not an enum's.
pub fn parse_type_statement(sql: &str) -> Option<Result<TypeStatement, Refusal>> {
    let head = sql.trim_start();
    let starts = |k: &str| head.len() > k.len() && head.as_bytes()[..k.len()].eq_ignore_ascii_case(k.as_bytes());
    if !(starts("CREATE ") || starts("DROP ") || starts("ALTER ")) {
        return None;
    }
    let w = words(sql);
    if !kw(w.get(1), "TYPE") {
        return None;
    }
    Some(parse_words(&w))
}

fn parse_words(w: &[String]) -> Result<TypeStatement, Refusal> {
    let syntax = |what: &str| refusal("42601", format!("syntax error at or near \"{what}\""));
    let mut at = 2;
    if kw(w.first(), "CREATE") {
        let name = type_name(w, &mut at).ok_or_else(|| syntax("TYPE"))?;
        if name.is_empty() {
            return Err(syntax("\"\""));
        }
        if !kw(w.get(at), "AS") {
            return Err(refusal("0A000", "CREATE TYPE is supported for enums only (CREATE TYPE name AS ENUM (…))"));
        }
        if !kw(w.get(at + 1), "ENUM") {
            return Err(refusal(
                "0A000",
                format!("CREATE TYPE … AS {} is not supported; enums are (AS ENUM (…))", w.get(at + 1).map(String::as_str).unwrap_or("")),
            ));
        }
        at += 2;
        if w.get(at).map(String::as_str) != Some("(") {
            return Err(syntax(w.get(at).map(String::as_str).unwrap_or("")));
        }
        at += 1;
        let mut labels = Vec::new();
        while w.get(at).map(String::as_str) != Some(")") {
            let word = w.get(at).ok_or_else(|| syntax("end of input"))?;
            let label = literal(word).ok_or_else(|| syntax(word))?;
            if label.len() > 63 {
                return Err(refusal("22023", format!("invalid enum label \"{label}\"")));
            }
            if labels.contains(&label) {
                return Err(refusal("42710", format!("enum label \"{label}\" used more than once")));
            }
            labels.push(label);
            at += 1;
            match w.get(at).map(String::as_str) {
                Some(",") => at += 1,
                Some(")") => {}
                other => return Err(syntax(other.unwrap_or("end of input"))),
            }
        }
        if at + 1 != w.len() {
            return Err(syntax(&w[at + 1]));
        }
        return Ok(TypeStatement::Create { name, labels });
    }
    if kw(w.first(), "DROP") {
        let if_exists = kw(w.get(at), "IF") && kw(w.get(at + 1), "EXISTS");
        if if_exists {
            at += 2;
        }
        let mut names = Vec::new();
        loop {
            names.push(type_name(w, &mut at).ok_or_else(|| syntax(w.get(at).map(String::as_str).unwrap_or("end of input")))?);
            if w.get(at).map(String::as_str) == Some(",") {
                at += 1;
            } else {
                break;
            }
        }
        let cascade = kw(w.get(at), "CASCADE");
        if cascade || kw(w.get(at), "RESTRICT") {
            at += 1;
        }
        if at != w.len() {
            return Err(syntax(&w[at]));
        }
        return Ok(TypeStatement::Drop { names, if_exists, cascade });
    }
    // ALTER TYPE
    let name = type_name(w, &mut at).ok_or_else(|| syntax("TYPE"))?;
    if kw(w.get(at), "ADD") && kw(w.get(at + 1), "VALUE") {
        at += 2;
        let if_not_exists = kw(w.get(at), "IF") && kw(w.get(at + 1), "NOT") && kw(w.get(at + 2), "EXISTS");
        if if_not_exists {
            at += 3;
        }
        let label = w.get(at).and_then(|l| literal(l)).ok_or_else(|| syntax(w.get(at).map(String::as_str).unwrap_or("end of input")))?;
        at += 1;
        let place = if kw(w.get(at), "BEFORE") || kw(w.get(at), "AFTER") {
            let before = kw(w.get(at), "BEFORE");
            let other = w.get(at + 1).and_then(|l| literal(l)).ok_or_else(|| syntax(w.get(at + 1).map(String::as_str).unwrap_or("end of input")))?;
            at += 2;
            Some((before, other))
        } else {
            None
        };
        if at != w.len() {
            return Err(syntax(&w[at]));
        }
        if label.len() > 63 {
            return Err(refusal("22023", format!("invalid enum label \"{label}\"")));
        }
        return Ok(TypeStatement::AddValue { name, label, if_not_exists, place });
    }
    if kw(w.get(at), "RENAME") && kw(w.get(at + 1), "TO") && w.len() == at + 3 {
        let to = fold(&w[at + 2]);
        if to.is_empty() {
            return Err(syntax("\"\""));
        }
        return Ok(TypeStatement::Rename { name, to });
    }
    if kw(w.get(at), "RENAME") && kw(w.get(at + 1), "VALUE") && kw(w.get(at + 3), "TO") && w.len() == at + 5 {
        let from = literal(&w[at + 2]).ok_or_else(|| syntax(&w[at + 2]))?;
        let to = literal(&w[at + 4]).ok_or_else(|| syntax(&w[at + 4]))?;
        return Ok(TypeStatement::RenameValue { name, from, to });
    }
    // What `pg_dump` writes after each type.
    if kw(w.get(at), "OWNER") && kw(w.get(at + 1), "TO") && w.len() == at + 3 {
        return Ok(TypeStatement::Owner { name });
    }
    Err(refusal("0A000", "ALTER TYPE supports ADD VALUE, RENAME TO, RENAME VALUE and OWNER TO"))
}

/// Where a new label goes among `labels`.
pub fn place_label(labels: &[String], label: &str, place: &Option<(bool, String)>) -> Result<Vec<String>, Refusal> {
    let mut out = labels.to_vec();
    let at = match place {
        None => out.len(),
        Some((before, other)) => {
            let p = out
                .iter()
                .position(|l| l == other)
                .ok_or_else(|| refusal("22023", format!("\"{other}\" is not an existing enum label")))?;
            if *before { p } else { p + 1 }
        }
    };
    out.insert(at, label.to_string());
    Ok(out)
}

// ---------------------------------------------------------------------------
// Storage

/// `made`, what came of the `CREATE` of a catalogue's `table`: two sessions
/// whose statements are the first to need it both make it, and the one that
/// waited for the other has it as well.
pub(crate) fn there_now<T>(database: &Database, table: &str, made: Result<T, String>) -> Result<(), String> {
    match made {
        Err(e) if !database.has_table(table) => Err(e),
        _ => Ok(()),
    }
}

pub(crate) fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    Box::pin(async move {
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database);
                tokio::spawn(crate::core::statement_clock::as_the_session(work))
                    .await
                    .map_err(|e| format!("the type catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

/// A type's name as PostgreSQL's messages show it: quoted unless it is a
/// plain lowercase identifier.
pub fn display_name(name: &str) -> String {
    let plain = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

/// A type's name as an error and `pg_typeof` tell it: as the client wrote it,
/// quoted where it has to be, a keyword too. ([`display_name`] is for a text
/// that is read again.)
pub(crate) fn told_name(name: &str) -> String {
    crate::core::rql::catalog_views::pg_ident(name)
}

/// A violated enum constraint's error as PostgreSQL reports a value that is
/// no label: 22P02, naming the type. The value is not in the engine's
/// message, so it is not in this one ([`EnumCheck`] names it).
pub fn violation(message: &str) -> Option<String> {
    let name = broken_check(message, CONSTRAINT_PREFIX)?;
    let (ty, _) = name.rsplit_once("__")?;
    Some(format!("invalid input value for enum {}", told_name(ty)))
}

/// The name, after `prefix`, of the check constraint that `message` says a
/// row breaks: one written, or one stored that a change of the table is not
/// made over.
pub(crate) fn broken_check<'m>(message: &'m str, prefix: &str) -> Option<&'m str> {
    let head = format!("check constraint \"{prefix}");
    let at = message.find(&head)?;
    let rest = &message[at + head.len()..];
    let (name, after) = rest.split_at(rest.find('"')?);
    (message[..at].ends_with("violates ") || after.contains("is violated by some row")).then_some(name)
}

/// The labels an enum constraint's expression lists, each once.
pub(crate) fn constraint_labels(expression: &str) -> Vec<String> {
    let bytes = expression.as_bytes();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) else {
            i += 1;
            continue;
        };
        if bytes[i] == b'\''
            && let Some(label) = literal(&expression[i..end])
            && !out.contains(&label)
        {
            out.push(label);
        }
        i = end.max(i + 1);
    }
    out
}

/// The labels of the enum type of `column`, each as the literal a statement
/// writes; `None` for a column of another type. For what runs a statement
/// from an earlier one's parse, which skips [`rewrite`].
pub(crate) fn label_literals(schema: &crate::core::row::schema::TableSchema, column: &str) -> Option<Vec<String>> {
    schema.checks.iter().filter(|c| !c.is_deleted && !c.expression.contains("cardinality(")).find_map(|c| {
        let (_, own) = constraint_parts(&c.name, &c.expression)?;
        own.eq_ignore_ascii_case(column).then(|| constraint_labels(&c.expression).iter().map(|l| crate::auth::quote(l)).collect())
    })
}

/// The string literal `text` begins with, in parentheses or not, where nothing
/// but a word (a column's next constraint) follows it.
fn literal_first(text: &str) -> Option<String> {
    let mut rest = text.trim_start();
    let mut depth = 0usize;
    while let Some(inner) = rest.strip_prefix('(') {
        (rest, depth) = (inner.trim_start(), depth + 1);
    }
    if !rest.starts_with('\'') {
        return None;
    }
    let end = skip_quoted(rest.as_bytes(), 0)?;
    let value = literal(rest.get(..end)?)?;
    let mut after = rest[end..].trim_start();
    for _ in 0..depth {
        after = after.strip_prefix(')')?.trim_start();
    }
    (after.is_empty() || after.as_bytes()[0].is_ascii_alphabetic()).then_some(value)
}

/// Why `expression` is no default of `column`: a string that is no label of
/// the column's enum type.
pub(crate) fn refused_default(schema: &crate::core::row::schema::TableSchema, column: &str, expression: &str) -> Option<String> {
    let value = literal_first(expression)?;
    schema.checks.iter().filter(|c| !c.is_deleted && !c.expression.contains("cardinality(")).find_map(|c| {
        let (ty, own) = constraint_parts(&c.name, &c.expression)?;
        (own.eq_ignore_ascii_case(column) && !constraint_labels(&c.expression).contains(&value))
            .then(|| format!("invalid input value for enum {}: \"{value}\"", told_name(&ty)))
    })
}

/// Whether one of `literals` stands where `labels` says a label has to, and
/// is none.
pub(crate) fn breaks_a_label(labels: &[(usize, Vec<String>)], literals: &[impl AsRef<str>]) -> bool {
    labels.iter().any(|(at, known)| {
        literals.get(*at).is_some_and(|l| l.as_ref().starts_with('\'') && !known.iter().any(|k| k == l.as_ref()))
    })
}

/// The parameters an `UPDATE` or `DELETE` of one table compares with, or
/// assigns to, its enum columns (`column = $n`), with those types' labels.
pub(crate) fn labelled_params(database: &Database, sql: &str) -> Vec<(usize, Vec<String>)> {
    use crate::core::rql::lock_set::{tokens_spanned, word_text, Tok};
    let (toks, spans) = tokens_spanned(sql);
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(if *quoted { word_text(text, true) } else { text.to_ascii_lowercase() }),
        _ => None,
    };
    let mut at = match word(0).as_deref() {
        Some("update") => 1,
        Some("delete") => 2,
        _ => return Vec::new(),
    };
    while toks.get(at + 1) == Some(&Tok::Punct('.')) {
        at += 2;
    }
    let Some(view) = word(at).and_then(|table| database.schema_view(&table)) else { return Vec::new() };
    let mut out = Vec::new();
    for i in at..toks.len().saturating_sub(2) {
        if toks[i + 1] == Tok::Punct('=')
            && let Some(column) = word(i)
            && let Some(param) = sql[spans[i + 2].clone()].strip_prefix('$').and_then(|n| n.parse::<usize>().ok())
            && let Some(at) = param.checked_sub(1)
            && let Some(labels) = label_literals(view.schema(), &column)
        {
            out.push((at, labels));
        }
    }
    out
}

/// The enum constraint of a column, to say which value of a row broke it.
pub(crate) struct EnumCheck {
    ty: String,
    write_order: u64,
    /// The column that marks a NULL, whose own bytes are an empty text.
    flag: Option<u64>,
    /// The column is an array, which a row to be written calls text.
    array: bool,
    labels: Vec<String>,
}

impl EnumCheck {
    /// `None` for a check that is no enum's.
    pub(crate) fn of(name: &str, expression: &str, fields: &[crate::core::row::schema::SchemaField]) -> Option<Self> {
        let (ty, column) = constraint_parts(name, expression)?;
        let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column))?;
        let flag = crate::core::rql::nullable::flag_field(&column, fields).map(|f| f.write_order);
        let array = field.db_type == crate::core::db_type::DbType::ARRAY;
        Some(EnumCheck { ty, write_order: field.write_order, flag, array, labels: constraint_labels(expression) })
    }

    /// PostgreSQL's 22P02 for the value of `row` that is no label.
    pub(crate) fn refused(&self, row: &crate::core::row::row::Row) -> Option<String> {
        use crate::core::db_type::DbType;
        let cell = |write_order: u64| {
            let id = crate::core::row::row::schema_id_of(write_order);
            row.columns.iter().find(|c| c.schema_id == id)
        };
        let column = cell(self.write_order).filter(|c| c.column_type != DbType::NULL)?;
        let bytes = column.data.into_slice();
        // Another check broke, and the enum's value is a NULL.
        if self.flag.is_some_and(|at| match cell(at) {
            Some(flag) => crate::core::rql::nullable::flag_is_set(flag.data.into_slice()),
            None => bytes.is_empty(),
        }) {
            return None;
        }
        let unknown = |value: &[u8]| {
            let value = String::from_utf8_lossy(value);
            (!self.labels.iter().any(|l| *l == value)).then(|| value.into_owned())
        };
        let value = if self.array || column.column_type == DbType::ARRAY {
            crate::core::value_codec::decode_array_dims(bytes)?.2.into_iter().flatten().find_map(unknown)?
        } else {
            unknown(bytes)?
        };
        Some(format!("invalid input value for enum {}: \"{value}\"", told_name(&self.ty)))
    }
}

/// The registry, read from the table once per process: a read that failed is
/// made again by the next statement, which must not go on with no types.
pub async fn ensure_loaded(database: &Arc<Database>) {
    ensure_loaded_in(database, None).await
}

/// [`ensure_loaded`] for a statement of `tx`, read as that sees the catalogue:
/// a statement of its own would wait for ever for a catalogue `tx` has just
/// made. A name that is rolled back is looked up and not found.
pub(crate) async fn ensure_loaded_in(database: &Arc<Database>, tx: Option<TxId>) {
    if database.types.loaded.load(Ordering::Acquire) {
        return;
    }
    if database.has_table(TYPE_TABLE) {
        let Ok(all) = load(database, None, tx).await else { return };
        for t in all {
            database.types.note(&t.name);
        }
    }
    database.types.loaded.store(true, Ordering::Release);
}

/// Adds the names `tx` sees, some of which another node's changes wrote
/// (`applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    for t in load(database, None, tx).await? {
        database.types.note(&t.name);
    }
    Ok(())
}

/// The types `tx` sees whose names are in `names`, or all of them.
pub async fn load(database: &Arc<Database>, names: Option<&[String]>, tx: Option<TxId>) -> Result<Vec<EnumType>, String> {
    if !database.has_table(TYPE_TABLE) {
        return Ok(Vec::new());
    }
    let filter = match names {
        Some([]) => return Ok(Vec::new()),
        Some(names) => format!(" WHERE name IN ({})", names.iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ")),
        None => String::new(),
    };
    let response = run(database, &format!("SELECT name, labels FROM {TYPE_TABLE}{filter}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let text = |i: usize| -> String {
                row.columns
                    .get(i)
                    .filter(|c| c.column_type != crate::core::db_type::DbType::NULL)
                    .map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                    .unwrap_or_default()
            };
            let labels = text(1);
            EnumType {
                name: text(0),
                labels: if labels.is_empty() { Vec::new() } else { labels.split('\n').map(str::to_string).collect() },
            }
        })
        .collect())
}

/// Writes `def`, a new row or the one under `previous` replaced.
pub async fn store(database: &Arc<Database>, def: &EnumType, previous: Option<&str>, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if def.labels.iter().any(|l| l.contains('\n')) {
        return Err("an enum label may not hold a line break here".to_string());
    }
    if !database.has_table(TYPE_TABLE) {
        there_now(database, TYPE_TABLE, run(database, TYPE_TABLE_DDL, None).await)?;
    }
    let labels = def.labels.join("\n");
    let sql = match previous {
        Some(old) => format!(
            "UPDATE {TYPE_TABLE} SET name = {}, labels = {} WHERE name = {}",
            quote(&def.name),
            quote(&labels),
            quote(old)
        ),
        None => format!("INSERT INTO {TYPE_TABLE} (name, labels) VALUES ({}, {})", quote(&def.name), quote(&labels)),
    };
    run(database, &sql, tx).await?;
    database.types.note(&def.name);
    Ok(())
}

pub async fn remove(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    run(database, &format!("DELETE FROM {TYPE_TABLE} WHERE name = {}", crate::auth::quote(name)), tx)
        .await
        .map(|_| ())
}

/// Runs `sql` (DDL on a user table) in `tx`.
pub async fn run_ddl(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<(), String> {
    run(database, sql, tx).await.map(|_| ())
}

/// Every enum column: (table, column, type), from the tables' constraints.
pub fn enum_columns(database: &Database) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    for table in database.table_names() {
        let Some(view) = database.schema_view(&table) else { continue };
        for check in &view.schema().checks {
            if check.is_deleted {
                continue;
            }
            if let Some((ty, column)) = constraint_parts(&check.name, &check.expression) {
                out.push((table.clone(), column, ty));
            }
        }
    }
    out
}

/// The type and column an enum constraint stands for: its name is
/// `__enum_<type>__<column>` and its expression `<column> IN (…)`.
pub(crate) fn constraint_parts(name: &str, expression: &str) -> Option<(String, String)> {
    let rest = name.strip_prefix(CONSTRAINT_PREFIX)?;
    let (ty, column) = split_column(rest, &constraint_column(expression)?)?;
    Some((ty.to_string(), column.to_string()))
}

/// `<type>__<column>` in its two parts, the column as it is written there:
/// a rename leaves a mixed-case one without quotes in the expression.
fn split_column<'n>(rest: &'n str, column: &str) -> Option<(&'n str, &'n str)> {
    let at = rest.len().checked_sub(column.len())?;
    let ty = rest.get(..at)?.strip_suffix("__")?;
    let own = rest.get(at..)?;
    own.eq_ignore_ascii_case(column).then_some((ty, own))
}

/// The name of a check that stands for a column's type, from the one it was
/// stored under; any other name as it is. Through 1.2.9 a partition put its
/// own name before it, and a renamed column's enum check kept the old name.
pub(crate) fn type_check_name(name: String, expression: &str) -> String {
    const DOMAIN: &str = crate::core::rql::domains::CONSTRAINT_PREFIX;
    if !name.contains(CONSTRAINT_PREFIX) && !name.contains(DOMAIN) {
        return name;
    }
    let starts = |n: &str| n.starts_with(CONSTRAINT_PREFIX) || n.starts_with(DOMAIN);
    let own = if starts(&name) {
        name.as_str()
    } else {
        let at = name.match_indices('_').map(|(i, _)| i + 1).find(|&i| starts(&name[i..]));
        let Some(at) = at else { return name };
        &name[at..]
    };
    if let Some(rest) = own.strip_prefix(DOMAIN) {
        return if rest.contains("__") { own.to_string() } else { name };
    }
    let rest = &own[CONSTRAINT_PREFIX.len()..];
    let Some(column) = constraint_column(expression) else { return name };
    if split_column(rest, &column).is_some() {
        return own.to_string();
    }
    match rest.rsplit_once("__") {
        Some((ty, _)) => format!("{CONSTRAINT_PREFIX}{ty}__{column}"),
        None => name,
    }
}

/// The name of the type check `name` of the column `from`, once that column
/// is called `to`; `None` for a check that is not that column's type.
pub(crate) fn renamed_type_check(
    name: &str,
    expression: &str,
    fields: &[crate::core::row::schema::SchemaField],
    from: &str,
    to: &str,
) -> Option<String> {
    if let Some((ty, column)) = constraint_parts(name, expression) {
        return column.eq_ignore_ascii_case(from).then(|| format!("{CONSTRAINT_PREFIX}{ty}__{to}"));
    }
    let prefix = crate::core::rql::domains::CONSTRAINT_PREFIX;
    let (domain, column) = crate::core::rql::domains::constraint_parts(name, expression, fields)?;
    let check = name.get(prefix.len() + domain.len() + 2 + column.len()..)?;
    column.eq_ignore_ascii_case(from).then(|| format!("{prefix}{domain}__{to}{check}"))
}

/// The column an enum constraint's expression reads.
fn constraint_column(expression: &str) -> Option<String> {
    let expr = expression.trim();
    let expr = expr.strip_prefix('(').and_then(|e| e.strip_suffix(')')).map(str::trim).unwrap_or(expr);
    Some(match expr.strip_prefix("cardinality(") {
        Some(mut inner) => {
            while let Some(rest) = inner.strip_prefix("array_remove(") {
                inner = rest;
            }
            let end = if inner.starts_with('"') {
                crate::core::sql_scan::quoted_end(inner.as_bytes(), 0, b'"')
            } else {
                inner.bytes().take_while(|b| is_identifier_byte(*b)).count()
            };
            fold(&inner[..end])
        }
        None => {
            let in_at = crate::core::rql::join::find_keyword(expr, "IN", 0)?;
            fold(expr[..in_at].trim())
        }
    })
}

/// The constraint that keeps `column` of an enum (or an array of one) to
/// its labels.
pub fn column_constraint(def: &EnumType, column: &str, array: bool) -> String {
    let name = format!("{CONSTRAINT_PREFIX}{}__{}", def.name, column);
    let col = crate::core::rql::views::quote_ident(column);
    // An array's elements: what is left once NULLs and every label are
    // removed is nothing (`<@` reads JSON containment in a CHECK here).
    let check = if array {
        let removed = def
            .labels
            .iter()
            .fold(format!("array_remove({col}, NULL)"), |inner, l| format!("array_remove({inner}, {})", crate::auth::quote(l)));
        format!("cardinality({removed}) = 0")
    } else {
        format!("{col} IN ({})", def.label_list())
    };
    format!("CONSTRAINT {} CHECK ({check})", crate::core::rql::views::quote_ident(&name))
}

// ---------------------------------------------------------------------------
// Rewriting statements

/// `sql` with each use of an enum type the statement names turned into its
/// stored form; `None` when it names none. `tx` is the statement's, so a
/// type created earlier in the block is seen.
pub async fn rewrite(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    // The comments of dropped objects, before this statement can make one of
    // the same name; and the functions that read comments, on every path a
    // statement takes (`rql::comments`).
    crate::core::rql::comments::sweep(database, sql, tx).await;
    // And the declared indexes of dropped tables.
    if crate::core::rql::declared_indexes::may_sweep(database, sql, tx) {
        crate::core::rql::declared_indexes::sweep(database, sql, tx).await;
    }
    let told = with_told_calls(database, sql, tx).await?;
    let sql = told.as_deref().unwrap_or(sql);
    // The names a `regclass` cast could not place (`rql::reg_casts`).
    let named = crate::core::rql::reg_casts::resolve(database, sql, tx).await?;
    let sql = named.as_deref().unwrap_or(sql);
    let with_comments = crate::core::rql::comments::rewrite(database, sql, tx).await;
    let sql = with_comments.as_deref().unwrap_or(sql);
    // The types a statement's text alone says of what it computes, while its
    // casts still name them (`rql::output_types`).
    let with_outputs = match defines_view(sql) {
        true => None,
        false => crate::core::rql::output_types::rewrite(database, sql, tx).await?,
    };
    let sql = with_outputs.as_deref().unwrap_or(sql);
    // Domains first (`domains`): a domain over an enum is then the enum.
    let with_domains = crate::core::rql::domains::rewrite(database, sql, tx).await?;
    let sql_now = with_domains.as_deref().unwrap_or(sql);
    Ok(rewrite_enums(database, sql_now, tx).await?.or(with_domains).or(with_outputs).or(with_comments).or(named).or(told))
}

/// `sql` with its calls of functions told by the types they are given
/// (`overloads`) as calls of the one meant, while a cast in it still names the
/// enum type it is to: below it is a cast to text. `None` when it has none.
async fn with_told_calls(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    use crate::core::rql::functions::{may_complete_calls, named_calls};
    if !may_complete_calls(database, sql) || defines_view(sql) || crate::core::rql::stored_calls::is_declaration(sql) {
        return Ok(None);
    }
    ensure_loaded(database).await;
    if database.types.mentioned_in(sql).is_empty() {
        return Ok(None);
    }
    let told = Box::pin(named_calls(database, sql, tx)).await?;
    if told.is_some() {
        crate::core::rql::prepared::note_rewritten();
    }
    Ok(told)
}

/// `sql` once the bodies of functions have been put in it, which [`rewrite`]
/// has not read: the enum types and domains in those, in their stored form.
/// What it wrote before is left as it is.
pub(crate) async fn of_bodies(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    ensure_loaded(database).await;
    crate::core::rql::domains::ensure_loaded(database).await;
    if database.types.is_empty() && database.domains.is_empty() || crate::core::rql::stored_calls::is_declaration(sql) {
        return Ok(None);
    }
    let with_domains = crate::core::rql::domains::rewrite(database, sql, tx).await?;
    let text = with_domains.as_deref().unwrap_or(sql);
    let relations = Box::pin(relations_of(database, text, tx)).await?;
    let mut wanted = database.types.mentioned_in(text);
    wanted.extend(relations.types());
    wanted.sort();
    wanted.dedup();
    if wanted.is_empty() {
        return Ok(with_domains);
    }
    let defs = load(database, Some(&wanted), tx).await.map_err(|e| refusal("XX000", e))?;
    let found = relations.resolved(&defs);
    Ok(rewrite_with(text, &defs, &|name: &str| found.get(name).cloned())?.or(with_domains))
}

async fn rewrite_enums(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    ensure_loaded(database).await;
    if database.types.names.is_empty() {
        return Ok(None);
    }
    let mentioned = database.types.mentioned_in(sql);
    // A view keeps its query with the types as written, which its definition
    // shows and its columns have: they are read when it is ([`run_view`]).
    if defines_view(sql) {
        if !mentioned.is_empty() {
            let defs = load(database, Some(&mentioned), tx).await.map_err(|e| refusal("XX000", e))?;
            casts(sql, &defs, &mut Vec::new())?;
        }
        return Ok(None);
    }
    let creates = crate::core::rql::ctas::with_enum_columns(sql, || Some((1, vec![(0, String::new())]))).is_some();
    let relations = if creates || may_order(sql) || may_compare(sql) { Box::pin(relations_of(database, sql, tx)).await? } else { Relations::default() };
    let mut wanted = mentioned;
    wanted.extend(relations.types());
    wanted.sort();
    wanted.dedup();
    if wanted.is_empty() {
        return Ok(None);
    }
    let defs = load(database, Some(&wanted), tx).await.map_err(|e| refusal("XX000", e))?;
    if defs.is_empty() {
        return Ok(None);
    }
    let found = relations.resolved(&defs);
    let table = |name: &str| found.get(name).cloned();
    // What a `CREATE TABLE … AS` reads is typed before its casts are gone.
    let typed = creates.then(|| crate::core::rql::ctas::with_enum_columns(sql, || enum_outputs(sql, &defs, &table))).flatten();
    let sql = typed.as_deref().unwrap_or(sql);
    Ok(rewrite_with(sql, &defs, &table)?.or(typed))
}

/// How many columns the query in `sql` has, and the place and the type of
/// those that are of an enum, or an array of it.
fn enum_outputs(sql: &str, defs: &[EnumType], table: &dyn Fn(&str) -> Option<enum_order::Columns>) -> Option<(usize, Vec<(usize, String)>)> {
    let columns = enum_order::columns_of(sql, defs, table)?;
    let named = columns.iter().enumerate().filter_map(|(at, (_, ty))| Some((at, defs.get((*ty)? & !enum_order::ARRAY)?.name.clone()))).collect();
    Some((columns.len(), named))
}

/// A view's stored query as the engine runs it: its enum values in their
/// stored form and ordered by their labels ([`enum_order`]), what [`rewrite`]
/// does for the statement naming the view. The labels are read now, not when
/// the view was made.
pub(crate) async fn run_view(database: &Arc<Database>, query: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let told = with_told_calls(database, query, tx).await?;
    let query = told.as_deref().unwrap_or(query);
    let with_outputs = crate::core::rql::output_types::rewrite(database, query, tx).await?;
    let query = with_outputs.as_deref().unwrap_or(query);
    Ok(rewrite_enums(database, query, tx).await?.or(with_outputs).or(told))
}

/// Whether `sql` makes a view of any kind.
pub(super) fn defines_view(sql: &str) -> bool {
    let mut words = crate::core::sql_scan::after_leading_comments(sql).split_ascii_whitespace();
    if !words.next().is_some_and(|w| w.eq_ignore_ascii_case("CREATE")) {
        return false;
    }
    let before = ["OR", "REPLACE", "TEMP", "TEMPORARY", "MATERIALIZED", "RECURSIVE"];
    words.find(|w| !before.iter().any(|b| w.eq_ignore_ascii_case(b))).is_some_and(|w| w.eq_ignore_ascii_case("VIEW"))
}

/// The views whose query names the enum type `name`.
pub(crate) async fn views_using(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Vec<crate::core::rql::views::ViewDef>, String> {
    let def = [EnumType { name: name.to_string(), labels: Vec::new() }];
    let views = crate::core::rql::views::load_every(database, tx).await?;
    Ok(views.into_iter().filter(|v| !cast_sites(&v.definition, &def).is_empty()).collect())
}

/// `query` after its enum type `from` became `to`, one label renamed by
/// `label`; `None` when it does not name the type.
pub(crate) fn follow_type(query: &str, from: &str, to: &str, label: Option<&(String, String)>) -> Option<String> {
    let def = [EnumType { name: from.to_string(), labels: Vec::new() }];
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for site in cast_sites(query, &def) {
        if let (Some((start, end, value)), Some((old, new))) = (&site.label, label)
            && value == old
        {
            edits.push((*start, *end, crate::auth::quote(new)));
        }
        if from != to {
            let array = if site.array { "[]" } else { "" };
            edits.push((site.start, site.end, format!("{}{array}", crate::core::rql::views::quote_ident(to))));
        }
    }
    (!edits.is_empty()).then(|| with_edits(query, edits))
}

/// `query` with each of its enum types' names under the schema they are in,
/// as a dump writes them.
pub(crate) fn qualify_types(query: &str, defs: &[EnumType]) -> String {
    let edits = cast_sites(query, defs)
        .into_iter()
        .map(|site| {
            let array = if site.array { "[]" } else { "" };
            (site.start, site.end, format!("public.{}{array}", crate::core::rql::catalog_views::pg_ident(&site.def.name)))
        })
        .collect();
    with_edits(query, edits)
}

/// [`enum_order::rewrite`], and a grouped query sorted by a key it does not
/// put out as the derived table such an order needs: the pass that makes one
/// has read the statement before the labels' positions were in it.
fn ordered(sql: &str, defs: &[EnumType], table: &dyn Fn(&str) -> Option<enum_order::Columns>) -> Result<Option<String>, Refusal> {
    let ordered = enum_order::rewrite(sql, defs, table)?;
    Ok(ordered.map(|text| crate::core::rql::distinct_on::rewrite_grouped_order(&text).unwrap_or(text)))
}

/// Whether `sql` has a word or an operator that orders values.
fn may_order(sql: &str) -> bool {
    let has = |word: &str| crate::core::sql_scan::contains_ignore_ascii_case(sql, word.as_bytes());
    sql.contains(['<', '>'])
        || ["order", "between", "max", "min", "greatest", "least", "array_sort"].into_iter().any(has)
        || (has("distinct") && has("_agg"))
}

/// Whether `sql` may compare a column with a string, which an enum's has to
/// be a label of.
fn may_compare(sql: &str) -> bool {
    // (`=` and `IN` compare in a select list too.)
    sql.contains('\'')
        && (sql.contains('=')
            || ["where", "join", "case", "coalesce", "nullif", "having", "filter", "update", "distinct", " in (", " in("]
                .iter()
                .any(|word| crate::core::sql_scan::contains_ignore_ascii_case(sql, word.as_bytes())))
}

/// The tables and views a statement may name, with their columns.
#[derive(Default)]
pub(super) struct Relations {
    /// Each table's columns, with the enum type of those that have one and
    /// whether the column is an array of it.
    pub(super) tables: Vec<(String, Vec<(String, Option<(String, bool)>)>)>,
    pub(super) views: Vec<crate::core::rql::views::ViewDef>,
    /// The session's temporary tables among them, each as `tables` has it
    /// (`enum_order::temporary`), and the name it is kept under.
    pub(super) temporary: Vec<(String, String)>,
}

impl Relations {
    /// The name the table `name` is kept under.
    pub(super) fn kept<'a>(&'a self, name: &'a str) -> &'a str {
        self.temporary.iter().find(|(own, _)| own == name).map_or(name, |(_, real)| real.as_str())
    }

    fn types(&self) -> Vec<String> {
        self.tables.iter().flat_map(|(_, columns)| columns.iter().filter_map(|(_, ty)| ty.as_ref().map(|(t, _)| t.clone()))).collect()
    }

    /// The columns by relation, each type an index into `defs`. A view's
    /// come from its query, once those of the views it reads are known.
    pub(super) fn resolved(self, defs: &[EnumType]) -> std::collections::HashMap<String, enum_order::Columns> {
        let mut out: std::collections::HashMap<String, enum_order::Columns> = self
            .tables
            .into_iter()
            .map(|(table, columns)| {
                let typed = |ty: Option<(String, bool)>| {
                    let (name, array) = ty?;
                    let at = defs.iter().position(|d| d.name == name)?;
                    Some(if array { at | enum_order::ARRAY } else { at })
                };
                (table, columns.into_iter().map(|(c, ty)| (c, typed(ty))).collect())
            })
            .collect();
        let mut left = self.views;
        while !left.is_empty() {
            let names: Vec<String> = left.iter().map(|v| v.name.to_ascii_lowercase()).collect();
            let (ready, waiting): (Vec<_>, Vec<_>) =
                left.into_iter().partition(|v| !v.deps.iter().any(|d| names.contains(d) && *d != v.name.to_ascii_lowercase()));
            if ready.is_empty() {
                break;
            }
            for view in ready {
                // Its names are the database's, not the session's.
                let mut read = enum_order::columns_of(&view.definition, defs, &|name| if name.starts_with('\0') { None } else { out.get(name).cloned() });
                // A `*` over a table lists the engine's own columns as well
                // (a nullable column's flag), which the view does not have.
                if let Some(read) = &mut read {
                    read.retain(|(name, _)| !crate::core::rql::nullable::is_hidden(name));
                }
                let columns = match read {
                    Some(read) if read.len() == view.columns.len() => view.columns.iter().cloned().zip(read.into_iter().map(|(_, ty)| ty)).collect(),
                    // The `*` gives a column the table got after the view was made.
                    Some(read) => {
                        let of = |column: &String| {
                            let mut named = read.iter().filter(|(name, _)| name == column);
                            named.next().filter(|_| named.next().is_none()).and_then(|(_, ty)| *ty)
                        };
                        view.columns.iter().map(|c| (c.clone(), of(c))).collect()
                    }
                    None => view.columns.iter().map(|c| (c.clone(), None)).collect(),
                };
                out.insert(view.name.clone(), columns);
            }
            left = waiting;
        }
        out
    }
}

tokio::task_local! {
    /// The session's temporary tables, as it writes them and by their own
    /// names, while its statement is rewritten ([`with_temporaries`]).
    static TEMPORARIES: Vec<(String, String)>;
}

/// Runs `work`, the [`rewrite`] of a session's statement, with its temporary
/// tables known: the statement names one as the session does, and what has
/// that name in the database is another table or none, so a temporary
/// table's enum columns went by their text.
pub(crate) async fn with_temporaries<T>(temporaries: Vec<(String, String)>, work: impl std::future::Future<Output = T>) -> T {
    TEMPORARIES.scope(temporaries, work).await
}

/// The temporary tables of the session whose statement is rewritten, each with
/// its real name; none once the statement has the real names in it.
pub(super) fn temporaries() -> Vec<(String, String)> {
    TEMPORARIES.try_with(Clone::clone).unwrap_or_default()
}

pub(super) async fn relations_of(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Relations, Refusal> {
    let mut names: Vec<String> = crate::core::rql::lock_set::relation_references(sql).into_iter().map(|r| r.name).collect();
    // The references read by clause leave out what a MERGE writes.
    names.extend(crate::core::rql::merge::targets(sql));
    names.sort();
    names.dedup();
    // The temporary tables `sql` names, beside the relations of those names:
    // `public.t` and what a view reads are not the session's. Which is meant
    // is read where the name stands (`enum_order`).
    let mut temporaries = TEMPORARIES
        .try_with(Clone::clone)
        .ok()
        .or_else(|| crate::core::rql::own_temporaries::all().map(|own| own.to_vec()))
        .unwrap_or_default();
    temporaries.retain(|(name, _)| names.contains(name));
    let mut out = Relations::default();
    if crate::core::rql::views::may_name_a_view(database, sql).await {
        // The views named, then the views and tables those read.
        let mut from = 0;
        loop {
            let views: Vec<String> = names[from..].iter().filter(|n| database.names_a_view(n.as_str())).cloned().collect();
            from = names.len();
            if views.is_empty() {
                break;
            }
            let found = crate::core::rql::views::views_among(database, &views, tx).await.map_err(|e| refusal("XX000", e))?;
            for view in found {
                for dep in &view.deps {
                    if !names.contains(dep) {
                        names.push(dep.clone());
                    }
                }
                out.views.push(view);
            }
        }
    }
    // A materialized view is a table too: its columns' types are its query's,
    // as the table declares none.
    names.retain(|name| !out.views.iter().any(|v| v.name == *name));
    // Each relation by the name it is asked for by, and its own.
    out.temporary = temporaries.into_iter().map(|(name, real)| (enum_order::temporary(&name), real)).collect();
    let relations: Vec<(String, String)> = names.into_iter().map(|name| (name.clone(), name)).chain(out.temporary.iter().cloned()).collect();
    for (name, real) in relations {
        let Some(view) = database.schema_view(&real) else { continue };
        let schema = view.schema();
        let enums: Vec<(String, (String, bool))> = schema
            .checks
            .iter()
            .filter(|check| !check.is_deleted)
            .filter_map(|check| {
                let (ty, column) = constraint_parts(&check.name, &check.expression)?;
                Some((column, (ty, check.expression.contains("cardinality("))))
            })
            .collect();
        let columns = schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted)
            .map(|f| {
                let column = f.name.to_string();
                let ty = enums.iter().find(|(c, _)| *c == column).map(|(_, ty)| ty.clone());
                (column, ty)
            })
            .collect();
        out.tables.push((name, columns));
    }
    Ok(out)
}

/// [`rewrite`] over the types `defs`; `table` gives a table's or a view's
/// columns.
pub(crate) fn rewrite_with(
    sql: &str,
    defs: &[EnumType],
    table: &dyn Fn(&str) -> Option<enum_order::Columns>,
) -> Result<Option<String>, Refusal> {
    // First, while the casts still say which type they are to.
    let ordered = if may_order(sql) || may_compare(sql) { ordered(sql, defs, table)? } else { None };
    let sql = ordered.as_deref().unwrap_or(sql);
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let head = sql.trim_start();
    let is = |k: &str| head.len() > k.len() && head.as_bytes()[..k.len()].eq_ignore_ascii_case(k.as_bytes()) && !is_identifier_byte(head.as_bytes()[k.len()]);
    if is("CREATE") || is("ALTER") {
        column_types(sql, defs, &mut edits)?;
    }
    enum_functions(sql, defs, &mut edits)?;
    casts(sql, defs, &mut edits)?;
    if edits.is_empty() {
        return Ok(ordered);
    }
    Ok(Some(with_edits(sql, edits)))
}

/// `sql` with each range replaced; one that starts inside another is left out.
fn with_edits(sql: &str, mut edits: Vec<(usize, usize, String)>) -> String {
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0;
    for (start, end, text) in edits {
        if start < copied {
            continue;
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..]);
    out
}

/// Whether `name` is a type of the engine's own, which it means wherever it
/// is written without a schema, as PostgreSQL finds `pg_catalog` first: a
/// domain or an enum of that name is `public.name`. Not those PostgreSQL has
/// and the engine does not cast to (`money`, `name`, `regrole`,
/// `regnamespace`), or takes for a column alone (`citext`): a database may
/// have made one to have it.
pub(crate) fn is_engines_type(name: &str) -> bool {
    const TYPES: &[&str] = &[
        "bigint", "bigserial", "bit", "bool", "boolean", "box", "bpchar", "bytea", "char", "character", "cidr", "circle", "date",
        "daterange", "decimal", "double", "float", "float4", "float8", "halfvec", "inet", "int", "int2", "int4", "int4range", "int8",
        "int8range", "integer", "interval", "json", "jsonb", "line", "lseg", "macaddr", "macaddr8", "numeric",
        "numrange", "oid", "path", "point", "polygon", "real", "regclass", "regconfig", "regproc", "regprocedure",
        "regtype", "serial", "serial2", "serial4", "serial8", "smallint", "smallserial", "sparsevec", "text", "time",
        "timestamp", "timestamptz", "timetz", "tsquery", "tsrange", "tstzrange", "tsvector", "uuid", "varbit", "varchar", "vector",
    ];
    TYPES.binary_search(&name).is_ok()
}

/// A type name written at `sql[at..]` (`mood`, `"Mood"`, `public.mood`,
/// optionally `[]`): the type, whether an array, and where the name ends.
fn type_at<'d>(sql: &str, at: usize, defs: &'d [EnumType]) -> Option<(&'d EnumType, bool, usize)> {
    let bytes = sql.as_bytes();
    let read = |i: usize| -> Option<(String, usize)> {
        if bytes.get(i) == Some(&b'"') {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            Some((fold(&sql[i..end]), end))
        } else {
            let n = bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            (n > 0 && !bytes[i].is_ascii_digit()).then(|| (sql[i..i + n].to_ascii_lowercase(), i + n))
        }
    };
    let (mut name, mut end) = read(at)?;
    let in_public = bytes.get(end) == Some(&b'.') && name == "public";
    if in_public || bytes.get(end) == Some(&b'.') && name == "pg_catalog" {
        let (n, e) = read(end + 1)?;
        name = n;
        end = e;
    }
    if !in_public && is_engines_type(&name) {
        return None;
    }
    if bytes.get(end).is_some_and(|b| is_identifier_byte(*b) || *b == b'.') {
        return None;
    }
    let def = defs.iter().find(|d| d.name == name)?;
    let rest = &sql[end..];
    let trimmed = rest.trim_start();
    if trimmed.starts_with("[]") {
        let close = end + (rest.len() - trimmed.len()) + 2;
        return Some((def, true, close));
    }
    Some((def, false, end))
}

/// `enum_first(NULL::mood)`, `enum_last(…)`, `enum_range(…)` and
/// `enum_range(a, b)`, answered from the labels: their argument only says
/// which type (PostgreSQL ignores its value, except `enum_range(a, b)`'s
/// bounds, NULL meaning the first or last). They were refused ("function
/// 'enum_range' is not supported yet"). Written before [`casts`], whose
/// edits inside the call are then dropped as overlapping.
fn enum_functions(sql: &str, defs: &[EnumType], edits: &mut Vec<(usize, usize, String)>) -> Result<(), Refusal> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"enum_") {
        return Ok(());
    }
    let bytes = sql.as_bytes();
    // `NULL::mood` or `'ok'::mood`: the type, and the label (None for NULL).
    let argument = |arg: &str| -> Result<Option<(&EnumType, Option<String>)>, Refusal> {
        let arg = arg.trim();
        let Some(colons) = arg.rfind("::") else { return Ok(None) };
        let value = arg[..colons].trim();
        let ty_text = arg[colons + 2..].trim_start();
        let ty_at = arg.len() - ty_text.len();
        let Some((def, false, end)) = type_at(arg, ty_at, defs) else { return Ok(None) };
        if !arg[end..].trim().is_empty() {
            return Ok(None);
        }
        if value.eq_ignore_ascii_case("NULL") {
            return Ok(Some((def, None)));
        }
        let Some(label) = literal(value) else { return Ok(None) };
        if !def.labels.contains(&label) {
            return Err(refusal("22P02", format!("invalid input value for enum {}: \"{label}\"", told_name(&def.name))));
        }
        Ok(Some((def, Some(label))))
    };
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.');
        let name = ["enum_range", "enum_first", "enum_last"]
            .into_iter()
            .find(|f| boundary && bytes.len() > i + f.len() && bytes[i..i + f.len()].eq_ignore_ascii_case(f.as_bytes()));
        let Some(name) = name else {
            i += 1;
            continue;
        };
        let open = i + name.len() + (sql[i + name.len()..].len() - sql[i + name.len()..].trim_start().len());
        if bytes.get(open) != Some(&b'(') {
            i += name.len();
            continue;
        }
        let Some(close) = matching_close(sql, open) else { break };
        let args = split_top_level(&sql[open + 1..close], b',');
        let quoted = |labels: &[String]| labels.iter().map(|l| crate::auth::quote(l)).collect::<Vec<_>>().join(", ");
        let value = match (name, args.as_slice()) {
            ("enum_first" | "enum_last", [a]) => match argument(a)? {
                Some((def, _)) => {
                    let label = if name == "enum_first" { def.labels.first() } else { def.labels.last() };
                    label.map(|l| crate::auth::quote(l)).unwrap_or_else(|| "NULL".to_string())
                }
                None => {
                    i = close + 1;
                    continue;
                }
            },
            ("enum_range", [a]) => match argument(a)? {
                Some((def, _)) => format!("ARRAY[{}]::text[]", quoted(&def.labels)),
                None => {
                    i = close + 1;
                    continue;
                }
            },
            ("enum_range", [a, b]) => match (argument(a)?, argument(b)?) {
                (Some((def, low)), Some((other, high))) if def.name == other.name => {
                    let from = low.as_ref().and_then(|l| def.labels.iter().position(|x| x == l)).unwrap_or(0);
                    let to = high.as_ref().and_then(|l| def.labels.iter().position(|x| x == l)).map_or(def.labels.len(), |p| p + 1);
                    if from >= to {
                        "'{}'::text[]".to_string()
                    } else {
                        format!("ARRAY[{}]::text[]", quoted(&def.labels[from..to]))
                    }
                }
                _ => {
                    i = close + 1;
                    continue;
                }
            },
            _ => {
                i = close + 1;
                continue;
            }
        };
        let alias = if crate::core::sql_scan::whole_select_item(sql, i, close + 1) { format!(" AS {name}") } else { String::new() };
        edits.push((i, close + 1, format!("{value}{alias}")));
        i = close + 1;
    }
    Ok(())
}

/// `x::mood`, `CAST(x AS mood)`: the cast to `text` (`text[]` for an
/// array). A string literal cast so must be a label (22P02).
fn casts(sql: &str, defs: &[EnumType], edits: &mut Vec<(usize, usize, String)>) -> Result<(), Refusal> {
    for site in cast_sites(sql, defs) {
        if let Some((_, _, value)) = &site.label
            && !site.def.labels.contains(value)
        {
            return Err(refusal("22P02", format!("invalid input value for enum {}: \"{value}\"", told_name(&site.def.name))));
        }
        edits.push((site.start, site.end, if site.array { "text[]" } else { "text" }.to_string()));
    }
    Ok(())
}

/// A cast to an enum type.
struct CastSite<'d> {
    def: &'d EnumType,
    array: bool,
    /// Where the type's name is, with its `[]`.
    start: usize,
    end: usize,
    /// The string literal it casts to one value: where it is, and its text.
    label: Option<(usize, usize, String)>,
}

/// The string literal alone in the parentheses `operand` ends with, `('ok')`
/// or `(('ok'))`: where it is, and its text. Not a call's argument.
fn literal_in_parentheses(operand: &str) -> Option<(usize, usize, String)> {
    let mut inner = operand;
    let mut depth = 0usize;
    while let Some(rest) = inner.strip_suffix(')') {
        (inner, depth) = (rest.trim_end(), depth + 1);
    }
    if depth == 0 || !inner.ends_with('\'') {
        return None;
    }
    let open = inner[..inner.len() - 1].rfind('\'')?;
    let value = literal(&inner[open..])?;
    let mut before = &inner[..open];
    for _ in 0..depth {
        before = before.trim_end().strip_suffix('(')?;
    }
    let before = before.trim_end();
    let word = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(before, |p| &before[p + 1..]);
    let opens = ["SELECT", "DISTINCT", "ALL", "WHERE", "AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "BY", "RETURNING", "BETWEEN", "HAVING", "ON"];
    (!before.ends_with(['"', '\'']) && (word.is_empty() || opens.iter().any(|o| word.eq_ignore_ascii_case(o)))).then_some((open, inner.len(), value))
}

/// Every `x::mood` and `CAST(x AS mood)` of `sql`, in order.
fn cast_sites<'d>(sql: &str, defs: &'d [EnumType]) -> Vec<CastSite<'d>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut cast_parens: Vec<bool> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => {
                let before = sql[..i].trim_end();
                let word_start = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
                cast_parens.push(before[word_start..].eq_ignore_ascii_case("CAST"));
                i += 1;
                continue;
            }
            b')' => {
                cast_parens.pop();
                i += 1;
                continue;
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                let mut at = i + 2;
                while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                    at += 1;
                }
                if let Some((def, array, end)) = type_at(sql, at, defs) {
                    let operand = sql[..i].trim_end();
                    let mut label = if array { None } else { literal_in_parentheses(operand) };
                    if !array && operand.ends_with('\'') {
                        let open = operand[..operand.len() - 1].rfind('\'').unwrap_or(0);
                        label = literal(&operand[open..])
                            .filter(|_| !operand[..open].ends_with('\''))
                            .map(|value| (open, operand.len(), value));
                    }
                    out.push(CastSite { def, array, start: at, end, label });
                    i = end;
                    continue;
                }
                i += 2;
                continue;
            }
            _ => {}
        }
        if cast_parens.last() == Some(&true) && is_identifier_byte(bytes[i]) && (i == 0 || !is_identifier_byte(bytes[i - 1])) {
            let n = bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            if sql[i..i + n].eq_ignore_ascii_case("AS") {
                let mut at = i + n;
                while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                    at += 1;
                }
                if let Some((def, array, end)) = type_at(sql, at, defs)
                    && sql[end..].trim_start().starts_with(')')
                {
                    // `CAST('ok' AS mood)`: the literal alone in it.
                    let operand = sql[..i].trim_end();
                    let mut label = if array { None } else { literal_in_parentheses(operand) };
                    if !array && operand.ends_with('\'') {
                        let open = operand[..operand.len() - 1].rfind('\'').unwrap_or(0);
                        label = literal(&operand[open..])
                            .filter(|_| operand[..open].trim_end().ends_with('('))
                            .map(|value| (open, operand.len(), value));
                    }
                    out.push(CastSite { def, array, start: at, end, label });
                    i = end;
                    continue;
                }
            }
            i += n;
            continue;
        }
        i += 1;
    }
    out
}

/// A column declared with an enum type in `CREATE TABLE … (…)` or `ALTER
/// TABLE … ADD [COLUMN]`: `text` with the constraint keeping it to the
/// labels. `ALTER COLUMN … TYPE mood` is written before this
/// (`type_changes`), but for a statement of no session (0A000).
/// Where each column definition of a `CREATE TABLE` (or each `ADD [COLUMN]`
/// of an `ALTER TABLE`) starts and ends, and each `ALTER COLUMN … TYPE`'s
/// type; `None` for any other statement. Shared with `domains`.
pub(crate) struct ColumnDefinitions {
    pub definitions: Vec<(usize, usize)>,
    pub type_changes: Vec<usize>,
}

pub(crate) fn column_definitions(sql: &str) -> Option<ColumnDefinitions> {
    use crate::core::rql::join::find_keyword;
    let head_at = sql.len() - sql.trim_start().len();
    let after_first = sql.get(head_at + 6..)?;
    let word = after_first.trim_start();
    let is_table = word.len() > 5 && word.as_bytes()[..5].eq_ignore_ascii_case(b"TABLE") && !is_identifier_byte(word.as_bytes()[5]);
    let temp_table = ["TEMP", "TEMPORARY", "UNLOGGED"].iter().any(|k| {
        word.len() > k.len() && word.as_bytes()[..k.len()].eq_ignore_ascii_case(k.as_bytes()) && !is_identifier_byte(word.as_bytes()[k.len()])
    });
    if !(is_table || temp_table) {
        return None;
    }
    let create = sql.trim_start().as_bytes()[..6].eq_ignore_ascii_case(b"CREATE");
    let mut out = ColumnDefinitions { definitions: Vec::new(), type_changes: Vec::new() };
    if create {
        let open = sql.find('(')?;
        if find_keyword(&sql[..open], "AS", 0).is_some() {
            return None;
        }
        let close = matching_close(sql, open)?;
        let list = &sql[open + 1..close];
        for item in split_top_level(list, b',') {
            let at = open + 1 + (item.as_ptr() as usize - list.as_ptr() as usize);
            out.definitions.push((at, at + item.len()));
        }
    } else {
        // ALTER TABLE t ADD [COLUMN] [IF NOT EXISTS] c mood, ALTER COLUMN c TYPE mood
        let mut from = 0;
        while let Some(p) = find_keyword(sql, "TYPE", from) {
            let mut at = p + 4;
            while at < sql.len() && sql.as_bytes()[at].is_ascii_whitespace() {
                at += 1;
            }
            out.type_changes.push(at);
            from = p + 4;
        }
        let mut from = 0;
        while let Some(p) = find_keyword(sql, "ADD", from) {
            let mut rest = &sql[p + 3..];
            for k in ["COLUMN", "IF NOT EXISTS"] {
                let t = rest.trim_start();
                if t.len() > k.len() && t.as_bytes()[..k.len()].eq_ignore_ascii_case(k.as_bytes()) && !is_identifier_byte(t.as_bytes()[k.len()]) {
                    rest = &t[k.len()..];
                }
            }
            let at = sql.len() - rest.len();
            let end = [find_keyword(sql, "ADD", at), sql[at..].find(',').map(|c| at + c)]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or(sql.trim_end().trim_end_matches(';').len());
            out.definitions.push((at, end));
            from = p + 3;
        }
    }
    Some(out)
}

/// A column definition's name (folded) and where its type starts; `None`
/// for a table constraint (`CONSTRAINT`, `PRIMARY KEY`, …).
pub(crate) fn column_name_and_type(sql: &str, start: usize, end: usize) -> Option<(String, usize)> {
    let item = &sql[start..end];
    let lead = item.len() - item.trim_start().len();
    let name_at = start + lead;
    let bytes = sql.as_bytes();
    let name_end = if bytes.get(name_at) == Some(&b'"') {
        crate::core::sql_scan::quoted_end(bytes, name_at, b'"')
    } else {
        name_at + bytes[name_at..end].iter().take_while(|b| is_identifier_byte(**b)).count()
    };
    if name_end == name_at {
        return None;
    }
    let column = fold(&sql[name_at..name_end]);
    if ["constraint", "primary", "unique", "check", "foreign", "exclude"].contains(&column.as_str()) {
        return None;
    }
    let mut type_start = name_end;
    while type_start < end && bytes[type_start].is_ascii_whitespace() {
        type_start += 1;
    }
    Some((column, type_start))
}

fn column_types(sql: &str, defs: &[EnumType], edits: &mut Vec<(usize, usize, String)>) -> Result<(), Refusal> {
    let Some(found) = column_definitions(sql) else { return Ok(()) };
    for at in &found.type_changes {
        if let Some((def, _, _)) = type_at(sql, *at, defs) {
            return Err(refusal(
                "0A000",
                format!("a statement of no session cannot change a column's type to the enum {}", def.name),
            ));
        }
    }
    let definitions = found.definitions;
    for (start, end) in definitions {
        let Some((column, type_start)) = column_name_and_type(sql, start, end) else { continue };
        if let Some((def, array, type_end)) = type_at(sql, type_start, defs) {
            // Its default is judged now, as PostgreSQL does.
            if !array
                && let Some(rest) = sql.get(type_end..end)
                && let Some(at) = crate::core::rql::join::find_keyword(rest, "DEFAULT", 0)
                && let Some(value) = literal_first(&rest[at + 7..])
                && !def.labels.contains(&value)
            {
                return Err(refusal("22P02", format!("invalid input value for enum {}: \"{value}\"", told_name(&def.name))));
            }
            edits.push((
                type_start,
                type_end,
                format!("{} {}", if array { "text[]" } else { "text" }, column_constraint(def, &column, array)),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// [`super::rewrite_with`] over tables known by their enum columns.
    fn rewrite_with(sql: &str, defs: &[EnumType], columns: &[(String, String, String)]) -> Result<Option<String>, Refusal> {
        super::rewrite_with(sql, defs, &|table| {
            let of: enum_order::Columns = columns
                .iter()
                .filter(|(t, _, _)| t == table)
                .map(|(_, c, ty)| (c.clone(), defs.iter().position(|d| d.name == *ty)))
                .collect();
            (!of.is_empty()).then_some(of)
        })
    }

    fn mood() -> Vec<EnumType> {
        vec![EnumType { name: "mood".into(), labels: vec!["sad".into(), "ok".into(), "happy".into()] }]
    }

    #[test]
    fn type_statements_parse() {
        assert_eq!(
            parse_type_statement("CREATE TYPE \"Mood\" AS ENUM ('sad', 'o''k');"),
            Some(Ok(TypeStatement::Create { name: "Mood".into(), labels: vec!["sad".into(), "o'k".into()] }))
        );
        assert_eq!(
            parse_type_statement("CREATE TYPE public.mood AS ENUM ()"),
            Some(Ok(TypeStatement::Create { name: "mood".into(), labels: vec![] }))
        );
        assert_eq!(parse_type_statement("CREATE TYPE p AS (x int)").unwrap().unwrap_err().0, "0A000");
        assert_eq!(parse_type_statement("CREATE TYPE m AS ENUM ('a', 'a')").unwrap().unwrap_err().0, "42710");
        assert_eq!(
            parse_type_statement("DROP TYPE IF EXISTS mood, \"X\" CASCADE"),
            Some(Ok(TypeStatement::Drop { names: vec!["mood".into(), "X".into()], if_exists: true, cascade: true }))
        );
        assert_eq!(
            parse_type_statement("ALTER TYPE mood ADD VALUE IF NOT EXISTS 'meh' BEFORE 'ok'"),
            Some(Ok(TypeStatement::AddValue { name: "mood".into(), label: "meh".into(), if_not_exists: true, place: Some((true, "ok".into())) }))
        );
        assert_eq!(
            parse_type_statement("ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'"),
            Some(Ok(TypeStatement::RenameValue { name: "mood".into(), from: "ok".into(), to: "fine".into() }))
        );
        assert_eq!(parse_type_statement("CREATE TABLE t (a int)"), None);
        assert_eq!(parse_type_statement("ALTER TABLE t ADD COLUMN type int"), None);
    }

    #[test]
    fn a_label_is_placed() {
        let labels: Vec<String> = vec!["a".into(), "c".into()];
        assert_eq!(place_label(&labels, "b", &Some((true, "c".into()))).unwrap(), ["a", "b", "c"]);
        assert_eq!(place_label(&labels, "b", &Some((false, "a".into()))).unwrap(), ["a", "b", "c"]);
        assert_eq!(place_label(&labels, "d", &None).unwrap(), ["a", "c", "d"]);
        assert_eq!(place_label(&labels, "d", &Some((true, "x".into()))).unwrap_err().0, "22023");
    }

    #[test]
    fn uses_of_a_type_become_its_stored_form() {
        let d = mood();
        let r = |sql: &str| rewrite_with(sql, &d, &[]).unwrap();
        assert_eq!(
            r("CREATE TABLE t (id int, m mood NOT NULL DEFAULT 'ok'::mood, ms mood[])").as_deref(),
            Some(
                "CREATE TABLE t (id int, m text CONSTRAINT \"__enum_mood__m\" CHECK (\"m\" IN ('sad', 'ok', 'happy')) NOT NULL DEFAULT 'ok'::text, \
                 ms text[] CONSTRAINT \"__enum_mood__ms\" CHECK (cardinality(array_remove(array_remove(array_remove(array_remove(\"ms\", NULL), 'sad'), 'ok'), 'happy')) = 0))"
            )
        );
        assert_eq!(
            r("ALTER TABLE t ADD COLUMN \"M\" public.mood").as_deref(),
            Some("ALTER TABLE t ADD COLUMN \"M\" text CONSTRAINT \"__enum_mood__M\" CHECK (\"M\" IN ('sad', 'ok', 'happy'))")
        );
        assert_eq!(
            r("SELECT * FROM t WHERE m = $1::mood OR m = CAST('sad' AS mood)").as_deref(),
            Some("SELECT * FROM t WHERE m = $1::text OR m = CAST('sad' AS text)")
        );
        assert_eq!(rewrite_with("SELECT 'meh'::mood", &d, &[]).unwrap_err().0, "22P02");
        assert_eq!(rewrite_with("ALTER TABLE t ALTER COLUMN m TYPE mood", &d, &[]).unwrap_err().0, "0A000");
        // Not a use of the type: an alias, a column, a quoted text.
        assert_eq!(r("SELECT x AS mood, mood FROM t WHERE note = '::mood'"), None);
        assert_eq!(r("SELECT (SELECT 1 AS mood)"), None);
    }

    #[test]
    fn a_view_keeps_its_types_and_follows_their_names() {
        for sql in ["CREATE VIEW v AS SELECT 1", "create or replace view v as select 1", "CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT 1"] {
            assert!(defines_view(sql), "{sql}");
        }
        for sql in ["CREATE TABLE view (id int)", "SELECT 'CREATE VIEW'", "CREATE", "DROP VIEW v", "CREATE INDEX view ON t (a)"] {
            assert!(!defines_view(sql), "{sql}");
        }
        let query = "SELECT id FROM t WHERE m = 'ok'::mood OR m = ANY(ARRAY['sad']::mood[]) OR note = 'ok'::text";
        assert_eq!(
            qualify_types(query, &mood()),
            "SELECT id FROM t WHERE m = 'ok'::public.mood OR m = ANY(ARRAY['sad']::public.mood[]) OR note = 'ok'::text"
        );
        assert_eq!(
            follow_type(query, "mood", "state", None).as_deref(),
            Some("SELECT id FROM t WHERE m = 'ok'::\"state\" OR m = ANY(ARRAY['sad']::\"state\"[]) OR note = 'ok'::text")
        );
        let label = ("ok".to_string(), "fine".to_string());
        assert_eq!(
            follow_type(query, "mood", "mood", Some(&label)).as_deref(),
            Some("SELECT id FROM t WHERE m = 'fine'::mood OR m = ANY(ARRAY['sad']::mood[]) OR note = 'ok'::text")
        );
        assert_eq!(follow_type("SELECT 1 AS mood", "mood", "state", None), None);
    }

    #[test]
    fn enum_functions_answer_from_the_labels() {
        let d = mood();
        let r = |sql: &str| rewrite_with(sql, &d, &[]).unwrap();
        assert_eq!(
            r("SELECT enum_first(NULL::mood), enum_last(null::mood), enum_range(NULL::mood)").as_deref(),
            Some("SELECT 'sad' AS enum_first, 'happy' AS enum_last, ARRAY['sad', 'ok', 'happy']::text[] AS enum_range")
        );
        assert_eq!(
            r("SELECT enum_range('ok'::mood, NULL::mood), enum_range(NULL::mood, 'ok'::mood), enum_range('happy'::mood, 'sad'::mood)").as_deref(),
            Some("SELECT ARRAY['ok', 'happy']::text[] AS enum_range, ARRAY['sad', 'ok']::text[] AS enum_range, '{}'::text[] AS enum_range")
        );
        assert_eq!(rewrite_with("SELECT enum_first('glad'::mood)", &d, &[]).unwrap_err().0, "22P02");
        assert_eq!(r("SELECT enum_first(x)"), None);
    }

    #[test]
    fn a_literal_in_parentheses_is_judged_as_one() {
        let d = mood();
        for refused in ["SELECT ('glad')::mood", "SELECT CAST(('glad') AS mood)", "SELECT 1, (( 'glad' ))::mood"] {
            assert_eq!(rewrite_with(refused, &d, &[]).unwrap_err().0, "22P02", "{refused}");
        }
        assert_eq!(rewrite_with("CREATE TABLE t (m mood NOT NULL DEFAULT 'glad', n int)", &d, &[]).unwrap_err().0, "22P02");
        assert_eq!(rewrite_with("CREATE TABLE t (m mood DEFAULT ('glad') NOT NULL)", &d, &[]).unwrap_err().0, "22P02");
        assert!(rewrite_with("CREATE TABLE t (m mood DEFAULT 'ok' NOT NULL, n text DEFAULT 'glad')", &d, &[]).is_ok());
        assert_eq!(rewrite_with("SELECT ('ok')::mood", &d, &[]).unwrap().as_deref(), Some("SELECT ('ok')::text"));
        assert_eq!(rewrite_with("SELECT lower('OK')::mood", &d, &[]).unwrap().as_deref(), Some("SELECT lower('OK')::text"));
        assert_eq!(rewrite_with("SELECT CAST(lower ('OK') AS mood)", &d, &[]).unwrap().as_deref(), Some("SELECT CAST(lower ('OK') AS text)"));
    }

    #[test]
    fn enum_comparisons_and_extremes_follow_the_labels() {
        let d = mood();
        let cols = vec![("t".to_string(), "m".to_string(), "mood".to_string()), ("t".to_string(), "n".to_string(), "mood".to_string())];
        let r = |sql: &str| rewrite_with(sql, &d, &cols).unwrap();
        let p = |c: &str| format!("array_position(ARRAY['sad', 'ok', 'happy']::text[], {c})");
        assert_eq!(r("SELECT id FROM t WHERE m > 'sad'"), Some(format!("SELECT id FROM t WHERE {} > 1", p("m"))));
        assert_eq!(r("SELECT id FROM t WHERE 'ok' >= t.m"), Some(format!("SELECT id FROM t WHERE 2 >= {}", p("t.m"))));
        assert_eq!(r("SELECT id FROM t WHERE m<n"), Some(format!("SELECT id FROM t WHERE {}<{}", p("m"), p("n"))));
        assert_eq!(
            r("SELECT max(m), min(m) AS lo, count(*) FROM t"),
            Some(format!(
                "SELECT (ARRAY['sad', 'ok', 'happy']::text[])[max({})] AS max, (ARRAY['sad', 'ok', 'happy']::text[])[min({})] AS lo, count(*) FROM t",
                p("m"),
                p("m")
            ))
        );
        assert_eq!(
            r("SELECT coalesce(max(m), 'ok') FROM t"),
            Some(format!("SELECT coalesce((ARRAY['sad', 'ok', 'happy']::text[])[max({})], 'ok') FROM t", p("m")))
        );
        // Equality, a parameter, a text column, another table: text as before.
        assert_eq!(r("SELECT id FROM t WHERE m = 'sad' AND m <> 'ok'"), None);
        assert_eq!(r("SELECT id FROM t WHERE m > $1"), Some(format!("SELECT id FROM t WHERE {} > {}", p("m"), p("$1"))));
        assert_eq!(r("SELECT id FROM t WHERE $2 <= m"), Some(format!("SELECT id FROM t WHERE {} <= {}", p("$2"), p("m"))));
        assert_eq!(
            r("SELECT id FROM t WHERE m NOT BETWEEN 'sad' AND 'ok' AND id > 1"),
            Some(format!("SELECT id FROM t WHERE {} NOT BETWEEN 1 AND 2 AND id > 1", p("m")))
        );
        assert_eq!(r("SELECT id FROM t WHERE m > $1::text"), None);
        // `EXECUTE`'s bound argument.
        assert_eq!(r("SELECT id FROM t WHERE m >= ('ok')"), Some(format!("SELECT id FROM t WHERE {} >= 2", p("m"))));
        assert_eq!(r("SELECT id FROM t WHERE ('ok') < m"), Some(format!("SELECT id FROM t WHERE 2 < {}", p("m"))));
        assert_eq!(r("SELECT id FROM t WHERE m > (x)"), None);
        assert_eq!(r("SELECT id FROM t WHERE m > note"), None);
        assert_eq!(r("SELECT id FROM u WHERE m > 'sad'"), None);
        // A qualified reference that is another table's column.
        assert_eq!(r("SELECT * FROM t, u WHERE u.m > 'x'"), None);
        assert_eq!(r("SELECT * FROM t AS a WHERE a.m > 'sad'"), Some(format!("SELECT * FROM t AS a WHERE {} > 1", p("a.m"))));
        let err = rewrite_with("SELECT id FROM t WHERE m < 'glad'", &d, &cols).unwrap_err();
        assert_eq!(err, ("22P02", "invalid input value for enum mood: \"glad\"".to_string()));
    }

    #[test]
    fn an_enum_column_sorts_by_its_labels() {
        let d = mood();
        let cols = vec![("t".to_string(), "m".to_string(), "mood".to_string())];
        let r = |sql: &str| rewrite_with(sql, &d, &cols).unwrap();
        assert_eq!(
            r("SELECT id FROM t ORDER BY m DESC, id LIMIT 3").as_deref(),
            Some("SELECT id FROM t ORDER BY array_position(ARRAY['sad', 'ok', 'happy']::text[], m) DESC, id LIMIT 3")
        );
        assert_eq!(
            r("SELECT id FROM t x ORDER BY x.m").as_deref(),
            Some("SELECT id FROM t x ORDER BY array_position(ARRAY['sad', 'ok', 'happy']::text[], x.m)")
        );
        assert_eq!(r("SELECT id FROM u ORDER BY m"), None);
        assert_eq!(r("SELECT upper(m) AS m FROM t ORDER BY m"), None);
        // An enum output: the query sorted as a derived table.
        let a = "ARRAY['sad', 'ok', 'happy']::text[]";
        assert_eq!(
            r("SELECT DISTINCT m FROM t ORDER BY m").unwrap(),
            format!("SELECT * FROM (SELECT DISTINCT m FROM t ) AS __rdb_o ORDER BY array_position({a}, __rdb_o.\"m\")")
        );
        assert_eq!(
            r("SELECT m AS z, count(*) FROM t GROUP BY m ORDER BY 1 DESC, count LIMIT 2;").unwrap(),
            format!("SELECT * FROM (SELECT m AS z, count(*) FROM t GROUP BY m ) AS __rdb_o ORDER BY array_position({a}, __rdb_o.\"z\") DESC, __rdb_o.\"count\" LIMIT 2;")
        );
        // An item that is no output: nothing wrapped, the column sorted in place.
        assert_eq!(r("SELECT m AS z FROM t ORDER BY z, id").unwrap(), format!("SELECT m AS z FROM t ORDER BY array_position({a}, m), id"));
        assert_eq!(r("SELECT m FROM t ORDER BY 1, id").unwrap(), format!("SELECT m FROM t ORDER BY array_position({a}, m), id"));
        assert_eq!(r("SELECT id FROM t ORDER BY lower(m)"), None);
    }

    #[test]
    fn an_enum_constraint_names_its_type_and_column() {
        assert_eq!(
            constraint_parts("__enum_mood__m", "m IN ('sad', 'ok')"),
            Some(("mood".to_string(), "m".to_string()))
        );
        assert_eq!(
            constraint_parts("__enum_My__Type__\"Col\"", "\"Col\" IN ('a')"),
            None
        );
        assert_eq!(
            constraint_parts("__enum_My__Type__Col", "(\"Col\" IN ('a'))"),
            Some(("My__Type".to_string(), "Col".to_string()))
        );
        assert_eq!(constraint_parts("t_m_check", "m IN ('a')"), None);
        assert_eq!(
            constraint_parts("__enum_mood__ms", "cardinality(array_remove(array_remove(\"ms\", NULL), 'a')) = 0"),
            Some(("mood".to_string(), "ms".to_string()))
        );
        assert_eq!(
            violation("new row for relation \"t\" violates check constraint \"__enum_Status__st\"").as_deref(),
            Some("invalid input value for enum \"Status\"")
        );
        for (stored, told) in [("my_0x20_mood", "\"my mood\""), ("user", "\"user\""), ("a_0x22_b", "\"a\"\"b\"")] {
            let broken = format!("new row for relation \"t\" violates check constraint \"__enum_{stored}__st\"");
            assert_eq!(violation(&broken), Some(format!("invalid input value for enum {told}")));
        }
        assert_eq!(violation("violates check constraint \"t_check\""), None);
        assert_eq!(
            violation("check constraint \"__enum_mood__m\" of relation \"t\" is violated by some row").as_deref(),
            Some("invalid input value for enum mood")
        );
        assert_eq!(violation("check constraint \"__enum_mood__m\" of relation \"t\" does not exist"), None);
        let def = EnumType { name: "e".into(), labels: vec!["a".into(), "o'k".into()] };
        for array in [false, true] {
            let declared = column_constraint(&def, "m", array);
            assert_eq!(constraint_labels(&declared[declared.find("CHECK").unwrap()..]), def.labels);
        }
    }

    #[test]
    fn an_enum_named_like_an_engines_type_is_the_one_in_public() {
        let int4 = [EnumType { name: "int4".into(), labels: vec!["a".into()] }];
        for sql in ["SELECT '7'::int4", "SELECT '7'::pg_catalog.int4", "CREATE TABLE t (a int4)"] {
            assert_eq!(rewrite_with(sql, &int4, &[]).unwrap(), None, "{sql}");
        }
        assert_eq!(rewrite_with("SELECT '7'::public.int4", &int4, &[]).unwrap_err().0, "22P02");
        let source = include_str!("user_types.rs");
        let list = source.split("const TYPES: &[&str] = &[").nth(1).and_then(|t| t.split("];").next()).unwrap();
        let names: Vec<&str> = list.split('"').skip(1).step_by(2).collect();
        assert!(names.is_sorted(), "searched by halves");
        assert!(names.iter().all(|n| is_engines_type(n)));
    }
}

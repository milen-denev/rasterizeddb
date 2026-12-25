//! Exclusion constraints: `EXCLUDE USING gist (room WITH =, during WITH &&)`.
//!
//! No two rows may hold keys that every operator of the constraint finds true
//! of. A `UNIQUE` is the case where every operator is `=`, and an exclusion is
//! kept as a key of the same sidecar (`unique_key::UniqueKey::exclusion`), so
//! what guards a key guards it too: the stripes a writer holds from its check
//! to its write, the wait for a row another transaction has not finished,
//! the check of an `UPDATE`'s own rows, `COPY`, the upserts, a reload and a
//! backup.
//!
//! The columns compared with `=` find the rows a new one is compared with:
//! they are what the stripe is taken by and what the index is over. The other
//! operators are asked of each row found (`Table::check_unique`). With no `=`
//! at all, every row is compared and the writers of the table take turns.
//!
//! What it is not: a key. It identifies no row, so no plan, foreign key or
//! `ON CONFLICT (columns)` may take it for one
//! ([`UniqueKey::is_whole`](super::unique_key::UniqueKey::is_whole)).
//!
//! An expression is kept in a hidden column, as a unique index's is
//! ([`super::expression_key`]).

use crate::core::db_type::DbType;
use crate::core::rql::foreign_key::Deferral;
use crate::core::rql::unique_key::{self, UniqueKey};

/// The access method written: how PostgreSQL would look the rows up, kept
/// for the catalogues. The check is the same under each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    BTree,
    Hash,
    Gist,
}

impl Method {
    pub fn name(self) -> &'static str {
        match self {
            Method::BTree => "btree",
            Method::Hash => "hash",
            Method::Gist => "gist",
        }
    }

    /// The two bits of a record's origin byte that say it.
    pub(super) fn bits(self) -> u8 {
        match self {
            Method::BTree => 0x00,
            Method::Hash => 0x04,
            Method::Gist => 0x08,
        }
    }

    pub(super) fn from_bits(byte: u8) -> Option<Method> {
        match byte & 0x0c {
            0x00 => Some(Method::BTree),
            0x04 => Some(Method::Hash),
            0x08 => Some(Method::Gist),
            _ => None,
        }
    }
}

/// An operator two keys are compared with; each is its own commutator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operator {
    Equal,
    NotEqual,
    /// `&&` of two ranges.
    Overlaps,
    /// `-|-` of two ranges.
    Adjacent,
}

impl Operator {
    pub fn text(self) -> &'static str {
        match self {
            Operator::Equal => "=",
            Operator::NotEqual => "<>",
            Operator::Overlaps => "&&",
            Operator::Adjacent => "-|-",
        }
    }

    pub(super) fn byte(self) -> u8 {
        match self {
            Operator::Equal => 0,
            Operator::NotEqual => 1,
            Operator::Overlaps => 2,
            Operator::Adjacent => 3,
        }
    }

    pub(super) fn from_byte(byte: u8) -> Option<Operator> {
        Some(match byte {
            0 => Operator::Equal,
            1 => Operator::NotEqual,
            2 => Operator::Overlaps,
            3 => Operator::Adjacent,
            _ => return None,
        })
    }

    /// Whether the operator is true of two values that are not NULL. `Err`
    /// for a value that does not read as its type: a guess either way would
    /// refuse a row that may stand or store one that may not.
    pub fn holds(self, db_type: &DbType, a: &[u8], b: &[u8]) -> Result<bool, String> {
        let unread = || {
            format!("malformed value of type {} under an exclusion constraint", crate::core::value_codec::pg_input_type_name(db_type))
        };
        match self {
            Operator::Equal => Ok(crate::core::row::table::same_unique_value(db_type, a, b)),
            Operator::NotEqual => Ok(!crate::core::row::table::same_unique_value(db_type, a, b)),
            Operator::Overlaps => crate::core::range_ops::overlap(db_type, a, b).ok_or_else(unread),
            Operator::Adjacent => crate::core::range_ops::position("-|-", db_type, a, b).ok_or_else(unread),
        }
    }
}

/// What makes a key of the sidecar an exclusion constraint: how its columns,
/// in their order, are compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exclusion {
    pub method: Method,
    pub operators: Vec<Operator>,
}

impl Exclusion {
    /// The columns of `key` compared with `=`.
    pub fn equal_columns<'k>(&'k self, columns: &'k [String]) -> impl Iterator<Item = &'k String> {
        columns.iter().zip(&self.operators).filter(|(_, op)| **op == Operator::Equal).map(|(c, _)| c)
    }
}

/// A clause read: the key, and the expressions its hidden columns hold.
#[derive(Debug)]
pub struct Parsed {
    pub key: UniqueKey,
    /// Whether the statement named it.
    pub named: bool,
    /// Per expression of the list, its hidden column and its text.
    pub expressions: Vec<(String, String)>,
    /// `<table>_<columns>`, what a derived name begins with.
    pub stem: String,
    /// The columns of `INCLUDE (…)`: nothing but part of the derived name.
    pub included: Vec<String>,
}

/// Whether `clause`, a table constraint with or without its name, is an
/// `EXCLUDE`. Reads the word behind the name, never the name.
pub fn is_clause(clause: &str) -> bool {
    unique_key::split_constraint_name(clause).is_ok_and(|(_, rest)| crate::core::sql_scan::starts_with_keyword(rest, "EXCLUDE"))
}

/// What PostgreSQL says to `ON CONFLICT ON CONSTRAINT <exclusion> DO UPDATE`:
/// there may be several rows to update.
pub const NO_UPDATE: &str = "ON CONFLICT DO UPDATE not supported with exclusion constraints";

/// What a column of documents taken apart is compared as: not at all.
pub(crate) static DOCUMENT: DbType = DbType::JSONTEXT;

/// What follows a derived name's columns.
pub const LABEL: &str = "_excl";

/// Reads `[CONSTRAINT name] EXCLUDE [USING method] (element WITH operator,
/// …) [INCLUDE (…)] [WITH (…)] [WHERE (predicate)] [DEFERRABLE …]`; `None`
/// for any other clause.
pub fn parse(clause: &str, table: &str) -> Result<Option<Parsed>, String> {
    if !is_clause(clause) {
        return Ok(None);
    }
    let (name, rest) = unique_key::split_constraint_name(clause.trim())?;
    let rest = &rest["EXCLUDE".len()..];
    let open = rest.find('(').ok_or("syntax error at end of input")?;
    let method = method(&rest[..open])?;
    let close = open + unique_key::list_close(&rest[open..]).ok_or("syntax error at end of input")?;
    let items = unique_key::split_items(&rest[open + 1..close]);
    if items.len() > unique_key::MAX_COLUMNS {
        return Err(format!(
            "an exclusion constraint may span at most {} columns, found {}",
            unique_key::MAX_COLUMNS,
            items.len()
        ));
    }
    if method == Method::Hash && items.len() > 1 {
        return Err("access method \"hash\" does not support multicolumn indexes".to_string());
    }

    let mut columns: Vec<String> = Vec::with_capacity(items.len());
    let mut operators = Vec::with_capacity(items.len());
    let mut expressions: Vec<(String, String)> = Vec::new();
    let mut stem = table.to_string();
    for item in items {
        let (element, operator) = element(item, method)?;
        stem.push('_');
        // (A key over a companion is named by the column it stands for.)
        stem.push_str(&super::collation::base_of_key(&super::expression_key::label(element)));
        let column = if super::expression_key::is_expression(element) {
            let text = super::expression_key::expression_of(element);
            let column = super::expression_key::column_name(text);
            if !expressions.iter().any(|(c, _)| *c == column) {
                expressions.push((column.clone(), text.to_string()));
            }
            column
        } else {
            unique_key::key_column(element)?
        };
        if column.is_empty() {
            return Err(near(item.trim()));
        }
        columns.push(column);
        operators.push(operator);
    }

    let (predicate, included, deferral) = trailer(&rest[close + 1..])?;
    if method == Method::Hash && !included.is_empty() {
        return Err("access method \"hash\" does not support included columns".to_string());
    }
    for column in &included {
        stem.push('_');
        stem.push_str(column);
    }
    let named = name.is_some();
    Ok(Some(Parsed {
        key: UniqueKey {
            predicate,
            exclusion: Some(Exclusion { method, operators }),
            deferral,
            ..UniqueKey::new(name.unwrap_or_else(|| unique_key::name_with_label(&stem, LABEL)), columns)
        },
        named,
        expressions,
        stem,
        included,
    }))
}

/// PostgreSQL's words for the first of `included` that `has` does not know.
pub(crate) fn included_missing(included: &[String], has: impl Fn(&str) -> bool) -> Option<String> {
    included.iter().find(|c| !has(c)).map(|c| format!("column \"{c}\" named in key does not exist"))
}

fn near(word: &str) -> String {
    format!("syntax error at or near \"{word}\"")
}

/// The method between `EXCLUDE` and its list.
fn method(between: &str) -> Result<Method, String> {
    let words: Vec<&str> = between.split_whitespace().collect();
    let written = match words.as_slice() {
        [] => return Ok(Method::BTree),
        [using, name] if using.eq_ignore_ascii_case("USING") => *name,
        [using] if using.eq_ignore_ascii_case("USING") => return Err(near("(")),
        [other, ..] => return Err(near(other)),
    };
    let name = crate::core::sql_scan::bare_name(written);
    match name.to_ascii_lowercase().as_str() {
        "btree" => Ok(Method::BTree),
        "hash" => Ok(Method::Hash),
        "gist" => Ok(Method::Gist),
        "spgist" => Err("an exclusion constraint over the access method \"spgist\" is not supported; USING gist takes the same operators".to_string()),
        other @ ("gin" | "brin") => Err(format!("access method \"{other}\" does not support exclusion constraints")),
        _ => Err(format!("access method \"{name}\" does not exist")),
    }
}

/// One element of the list: what is compared, and with which operator.
fn element(item: &str, method: Method) -> Result<(&str, Operator), String> {
    let at = super::join::find_keyword(item, "WITH", 0)
        .ok_or_else(|| near(if item.trim().is_empty() { ")" } else { item.trim() }))?;
    let (element, written) = (item[..at].trim(), item[at + "WITH".len()..].trim());
    if element.is_empty() {
        return Err(near("WITH"));
    }
    // `OPERATOR(pg_catalog.&&)`, as `pg_dump` writes one off the search path.
    let bare = match written.get(..8).filter(|w| w.eq_ignore_ascii_case("OPERATOR")) {
        Some(_) => {
            let inner = written[8..].trim().strip_prefix('(').and_then(|w| w.strip_suffix(')')).ok_or_else(|| near(written))?.trim();
            inner.strip_prefix("pg_catalog.").unwrap_or(inner)
        }
        None => written,
    };
    let operator = match bare {
        "=" => Operator::Equal,
        "<>" | "!=" => Operator::NotEqual,
        "&&" => Operator::Overlaps,
        "-|-" => Operator::Adjacent,
        "" => return Err(near(")")),
        "<" | ">" | "<=" | ">=" | "<<" | ">>" | "&<" | "&>" | "@>" | "<@" => {
            return Err(format!(
                "operator {bare} is not commutative (DETAIL: Only commutative operators can be used in exclusion constraints.)"
            ));
        }
        other => return Err(format!("the operator {other} in an exclusion constraint is not supported: =, <>, && and -|- are")),
    };
    if operator != Operator::Equal && method != Method::Gist {
        return Err(format!(
            "operator {bare} is not a member of an operator family of the access method \"{}\": write USING gist (DETAIL: The \
             exclusion operator must be related to the index operator class for the constraint.)",
            method.name()
        ));
    }
    Ok((element, operator))
}

/// What follows the list: its predicate, the columns of `INCLUDE (…)`, and
/// when it is checked. Those columns, storage options and a tablespace change
/// no answer.
fn trailer(tail: &str) -> Result<(Option<String>, Vec<String>, Deferral), String> {
    let mut rest = tail.trim();
    let group = |text: &str| -> Result<usize, String> {
        let open = text.find('(').ok_or("syntax error at end of input")?;
        Ok(open + unique_key::list_close(&text[open..]).ok_or("syntax error at end of input")? + 1)
    };
    let mut predicate = None;
    let mut included = Vec::new();
    let mut deferral = Deferral::NotDeferrable;
    while !rest.is_empty() {
        let starts = |word: &str| crate::core::sql_scan::starts_with_keyword(rest, word);
        if starts("INCLUDE") {
            let open = rest.find('(').ok_or("syntax error at end of input")?;
            let end = group(rest)?;
            for item in unique_key::split_items(&rest[open + 1..end - 1]) {
                let column = unique_key::key_column(item).map_err(|_| near("("))?;
                if column.is_empty() {
                    return Err(near(")"));
                }
                included.push(column);
            }
            rest = rest[end..].trim_start();
        } else if starts("WITH") {
            rest = rest[group(rest)?..].trim_start();
        } else if starts("USING") {
            // `USING INDEX TABLESPACE name`
            let words: Vec<&str> = rest.split_whitespace().take(4).collect();
            let [_, index, tablespace, space] = words.as_slice() else {
                return Err("syntax error at end of input".to_string());
            };
            if !index.eq_ignore_ascii_case("INDEX") || !tablespace.eq_ignore_ascii_case("TABLESPACE") {
                return Err(near(index));
            }
            let end = space.as_ptr() as usize - rest.as_ptr() as usize + space.len();
            rest = rest[end..].trim_start();
        } else if starts("WHERE") && predicate.is_none() {
            let body = rest["WHERE".len()..].trim_start();
            if !body.starts_with('(') {
                return Err(near(body.split_whitespace().next().unwrap_or("WHERE")));
            }
            let end = group(body)?;
            let text = body[1..end - 1].trim();
            if text.is_empty() {
                return Err(near(")"));
            }
            if text.len() > unique_key::MAX_PREDICATE_LEN {
                return Err(format!(
                    "the predicate of an exclusion constraint may be at most {} bytes",
                    unique_key::MAX_PREDICATE_LEN
                ));
            }
            predicate = Some(text.to_string());
            rest = body[end..].trim_start();
        } else {
            deferral = attributes(rest)?;
            break;
        }
    }
    Ok((predicate, included, deferral))
}

/// `[NOT] DEFERRABLE [INITIALLY IMMEDIATE | DEFERRED]`.
fn attributes(text: &str) -> Result<Deferral, String> {
    let words: Vec<String> = text.split_whitespace().map(|w| w.to_ascii_uppercase()).collect();
    let mut words = words.iter().map(String::as_str).peekable();
    while let Some(word) = words.next() {
        match (word, words.peek().copied()) {
            ("DEFERRABLE", _) => {}
            ("NOT", Some("DEFERRABLE")) | ("INITIALLY", Some("IMMEDIATE" | "DEFERRED")) => {
                words.next();
            }
            ("NOT", Some(mark @ ("VALID" | "ENFORCED"))) => return Err(format!("EXCLUDE constraints cannot be marked NOT {mark}")),
            ("NO", Some("INHERIT")) => return Err("EXCLUDE constraints cannot be marked NO INHERIT".to_string()),
            ("ENFORCED", _) => return Err("EXCLUDE constraints cannot be marked ENFORCED".to_string()),
            _ => return Err(near(word)),
        }
    }
    super::foreign_key::parse_deferral(text)
}

/// Why a column of `db_type` cannot be compared with `operator`: `None`
/// when it can.
pub fn type_refusal(method: Method, db_type: &DbType, operator: Operator) -> Option<String> {
    let name = || crate::core::value_codec::pg_input_type_name(db_type);
    match operator {
        Operator::Overlaps | Operator::Adjacent => {
            if crate::core::pg_types::range_element(db_type).is_some() {
                return None;
            }
            // Types whose `&&` PostgreSQL has, and this engine no check for.
            let kept_apart = matches!(
                db_type,
                DbType::ARRAY | DbType::INET | DbType::CIDR | DbType::BOX | DbType::CIRCLE | DbType::POLYGON
            );
            if kept_apart {
                return Some(format!(
                    "the operator {} of type {} is not supported in an exclusion constraint: it takes range types",
                    operator.text(),
                    name()
                ));
            }
            Some(format!("operator does not exist: {0} {1} {0}", name(), operator.text()))
        }
        // Compared by value, as a UNIQUE compares it; a type with no `=` has none.
        // (The `=` of a circle or a box compares areas.)
        Operator::Equal | Operator::NotEqual => match db_type {
            DbType::JSONTEXT | DbType::POINT => {
                Some(format!("data type {} has no default operator class for access method \"{}\"", name(), method.name()))
            }
            DbType::BOX | DbType::CIRCLE | DbType::LINE | DbType::LSEG | DbType::PATH | DbType::POLYGON | DbType::RECORD => {
                Some(format!("the operator {} of type {} is not supported in an exclusion constraint", operator.text(), name()))
            }
            _ => None,
        },
    }
}

/// Whether every column of `key` is among `fields`, of a type its operator
/// takes; else PostgreSQL's words, or a refusal.
pub fn check_columns<'f>(
    key: &UniqueKey,
    field: impl Fn(&str) -> Option<&'f DbType>,
) -> Result<(), String> {
    let Some(exclusion) = &key.exclusion else { return Ok(()) };
    for (column, operator) in key.columns.iter().zip(&exclusion.operators) {
        let Some(db_type) = field(column) else {
            return Err(format!("column \"{column}\" named in key does not exist"));
        };
        if let Some(reason) = type_refusal(exclusion.method, db_type, *operator) {
            return Err(reason);
        }
    }
    Ok(())
}

/// The clause of `key` as `pg_get_constraintdef` prints it; `shown` is what a
/// client reads a column of the key as.
pub fn definition(key: &UniqueKey, shown: impl Fn(&str) -> String) -> Option<String> {
    let exclusion = key.exclusion.as_ref()?;
    let list: Vec<String> =
        key.columns.iter().zip(&exclusion.operators).map(|(c, op)| format!("{} WITH {}", shown(c), op.text())).collect();
    let predicate = key.predicate_display().map(|p| format!(" WHERE ({p})")).unwrap_or_default();
    Some(format!("EXCLUDE USING {} ({}){predicate}{}", exclusion.method.name(), list.join(", "), key.deferral.sql()))
}

/// What two tables' exclusion constraints are the same by, whatever each is
/// called: `None` for any other key.
pub(crate) fn rule(key: &UniqueKey) -> Option<String> {
    definition(key, |c| c.to_ascii_lowercase())
}

/// The index that stands for `key` in the catalogues, as PostgreSQL prints
/// the one it makes.
pub fn index_definition(key: &UniqueKey, table: &str, shown: impl Fn(&str) -> String) -> Option<String> {
    let method = key.exclusion.as_ref()?.method.name();
    let list: Vec<String> = key.columns.iter().map(|c| shown(c)).collect();
    let predicate = key.predicate_display().map(|p| format!(" WHERE {p}")).unwrap_or_default();
    let ident = super::catalog_views::pg_ident;
    Some(format!("CREATE INDEX {} ON public.{} USING {method} ({}){predicate}", ident(&key.name), ident(table), list.join(", ")))
}

/// A key's columns as [`definition`] and an index's definition show them: an
/// expression that is no call in parentheses of its own.
pub fn shown_column(column: &str, generated: &[super::generated::GeneratedColumn]) -> String {
    if super::expression_key::is_column(column) {
        let text = super::expression_key::shown(column, generated);
        return if super::expression_key::is_call(&text) { text } else { format!("({text})") };
    }
    let base = super::collation::companion_of(column).map_or(column, |(base, _)| base);
    super::collation::ident(base)
}

/// [`shown_column`] as a definition has it: PostgreSQL puts an expression that
/// is no call in parentheses once more there.
pub fn defined_column(column: &str, generated: &[super::generated::GeneratedColumn]) -> String {
    let shown = shown_column(column, generated);
    if super::expression_key::is_column(column) && shown.starts_with('(') { format!("({shown})") } else { shown }
}

/// Whether `clause` is an `EXCLUDE` that needs a hidden column made: rows are
/// written again for it. In doubt, yes.
pub(crate) fn writes_rows(clause: &str) -> bool {
    let (clause, _) = unique_key::strip_if_not_exists(clause);
    is_clause(&clause) && parse(&clause, "").map_or(true, |read| read.is_some_and(|r| !r.expressions.is_empty()))
}

/// The live exclusion constraint of `schema` called `name`.
pub fn named<'s>(schema: &'s crate::core::row::schema::TableSchema, name: &str) -> Option<&'s UniqueKey> {
    schema.unique_keys.iter().find(|k| !k.is_deleted && k.exclusion.is_some() && k.name.eq_ignore_ascii_case(name))
}

/// What `CREATE TABLE` still has to know of its exclusion constraints once
/// its columns are read: the type of each hidden column, whether every
/// operator takes its column's type, and that each predicate can be judged.
pub(crate) fn settle(
    database: &crate::core::database::Database,
    ct: &mut crate::core::rql::lexer_ct::CreateTable,
) -> Result<(), String> {
    use crate::core::rql::{executor, expression_key};
    if ct.unique_keys.iter().all(|k| k.exclusion.is_none()) {
        return Ok(());
    }
    let fields: Vec<crate::core::row::schema::SchemaField> =
        executor::declared_fields(ct).into_iter().filter(|f| !expression_key::is_column(&f.name)).collect();
    for generated in ct.generated.iter().filter(|g| expression_key::is_column(&g.column)) {
        let written = generated.written.as_deref().unwrap_or(&generated.expression);
        let parsed = expression_key::read(database, written, &fields).map_err(for_exclusion)?;
        let (db_type, _) = kept_type(&parsed)?;
        for column in ct.columns.iter_mut().filter(|c| c.name.eq_ignore_ascii_case(&generated.column)) {
            column.data_type = db_type.clone();
        }
    }
    let live: smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]> = fields.iter().cloned().collect();
    for at in 0..ct.unique_keys.len() {
        if ct.unique_keys[at].exclusion.is_none() {
            continue;
        }
        let name = ct.unique_keys[at].name.clone();
        if ct.unique_keys.iter().enumerate().any(|(i, k)| i != at && k.name.eq_ignore_ascii_case(&name)) {
            return Err(format!("relation \"{name}\" already exists"));
        }
        let documents = |c: &str| ct.json_columns.iter().any(|j| !j.is_deleted && j.column.eq_ignore_ascii_case(c));
        let columns = &ct.columns;
        check_columns(&ct.unique_keys[at], |c| {
            columns.iter().find(|have| have.name.eq_ignore_ascii_case(c)).map(|have| {
                // (One taken apart holds a reference to its document.)
                if documents(c) { &DOCUMENT } else { &have.data_type }
            })
        })?;
        if let Some(text) = ct.unique_keys[at].predicate.take() {
            let text = predicate_here(text, &fields)?;
            unique_key::compile_predicate(&text, &live).map_err(for_exclusion)?;
            ct.unique_keys[at].predicate = Some(text);
        }
    }
    Ok(())
}

/// `predicate` as it is kept: `'today'` as the day it is, and a time with
/// this session's offset.
pub(crate) fn predicate_here(predicate: String, fields: &[crate::core::row::schema::SchemaField]) -> Result<String, String> {
    use crate::core::rql::{executor, generated};
    let frozen = executor::freeze_words_over(predicate, None, fields, unique_key::MAX_PREDICATE_LEN);
    if generated::is_volatile(&frozen) || generated::moves_a_sequence(&frozen) {
        return Err("functions in index predicate must be marked IMMUTABLE".to_string());
    }
    let kept = executor::check_in_this_zone(&frozen, &executor::field_kinds(fields));
    if kept.len() > unique_key::MAX_PREDICATE_LEN {
        return Err(format!(
            "the predicate of an exclusion constraint may be at most {} bytes",
            unique_key::MAX_PREDICATE_LEN
        ));
    }
    Ok(kept)
}

/// A refusal worded for a unique index, of an exclusion constraint.
pub(crate) fn for_exclusion(message: String) -> String {
    message.replace("a unique index", "an exclusion constraint")
}

/// The type of the hidden column that keeps `expression`, and how it is
/// declared.
fn kept_type(expression: &super::expr::Expr) -> Result<(DbType, String), String> {
    let db_type = super::expr::static_type(expression);
    if crate::core::pg_types::range_element(&db_type).is_some() {
        let name = crate::core::value_codec::pg_input_type_name(&db_type).to_string();
        return Ok((db_type, name));
    }
    let name = super::expression_key::column_type(expression).map_err(for_exclusion)?;
    let words: Vec<&str> = name.split_whitespace().collect();
    let (db_type, _) = super::lexer_alter::parse_column_type(&words)?;
    Ok((db_type, name.to_string()))
}

/// The steps `ALTER TABLE table ADD <clause>` takes for an exclusion
/// constraint over expressions: the statements that add the hidden columns
/// `schema` has not, and the clause over those. `None` for a clause that is
/// nothing of the kind.
pub(crate) fn expanded(
    database: &crate::core::database::Database,
    schema: &crate::core::row::schema::TableSchema,
    table: &str,
    clause: &str,
    taken: impl Fn(&str) -> bool,
) -> Result<Option<(Vec<String>, String)>, String> {
    let (clause, tolerant) = unique_key::strip_if_not_exists(clause);
    let Some(mut read) = parse(&clause, table)? else { return Ok(None) };
    if read.expressions.is_empty() || (tolerant && read.named && taken(&read.key.name)) {
        return Ok(None);
    }
    let fields: Vec<crate::core::row::schema::SchemaField> = schema.fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    if let Some(e) = included_missing(&read.included, |c| fields.iter().any(|f| f.name.eq_ignore_ascii_case(c))) {
        return Err(e);
    }
    if !read.named {
        read.key.name = unique_key::choose_name(&read.stem, LABEL, taken)?;
    }
    let mut adds = Vec::new();
    for (column, expression) in &read.expressions {
        if fields.iter().any(|f| f.name.eq_ignore_ascii_case(column)) {
            continue;
        }
        let parsed = super::expression_key::read(database, expression, &fields).map_err(for_exclusion)?;
        adds.push(format!(
            "ALTER TABLE {} ADD COLUMN {column} {} GENERATED ALWAYS AS ({expression}) STORED",
            super::ctas::quote_ident(&schema.name),
            kept_type(&parsed)?.1
        ));
    }
    let clause = definition(&read.key, |c| super::collation::ident(c)).unwrap_or(clause);
    let tolerance = if tolerant { "IF NOT EXISTS " } else { "" };
    Ok(Some((adds, format!("{tolerance}CONSTRAINT {} {clause}", super::collation::ident(&read.key.name)))))
}

/// Two rows of a table that conflict under an exclusion constraint that is to
/// be: their places in `rows`, each the values of the key's columns, none of
/// them NULL. `fields` are the columns'.
pub(crate) fn conflicting_pair(
    exclusion: &Exclusion,
    fields: &[crate::core::row::schema::SchemaField],
    rows: &[Vec<Vec<u8>>],
) -> Result<Option<(usize, usize)>, String> {
    let equal: Vec<usize> = (0..fields.len()).filter(|i| exclusion.operators[*i] == Operator::Equal).collect();
    let others: Vec<usize> = (0..fields.len()).filter(|i| exclusion.operators[*i] != Operator::Equal).collect();
    let mut groups: ahash::HashMap<Vec<u8>, Vec<usize>> = Default::default();
    for (at, row) in rows.iter().enumerate() {
        let key = crate::core::row::table::OwnKeys::key(equal.iter().map(|i| (&fields[*i], row[*i].as_slice())));
        let group = groups.entry(key).or_default();
        if others.is_empty() && let Some(first) = group.first() {
            return Ok(Some((at, *first)));
        }
        group.push(at);
    }
    if others.is_empty() {
        return Ok(None);
    }
    for group in groups.values().filter(|g| g.len() > 1) {
        crate::core::cancel::turn(group.len())?;
        // One `&&`: in the order of the ranges, not each with each.
        if let [only] = others.as_slice()
            && exclusion.operators[*only] == Operator::Overlaps
        {
            let ranges: Vec<&[u8]> = group.iter().map(|at| rows[*at][*only].as_slice()).collect();
            if let Some((a, b)) = crate::core::range_ops::first_overlap(&fields[*only].db_type, &ranges)? {
                return Ok(Some((group[a], group[b])));
            }
            continue;
        }
        for (n, a) in group.iter().enumerate() {
            crate::core::cancel::turn(n)?;
            for b in &group[..n] {
                let mut all = true;
                for i in &others {
                    if !exclusion.operators[*i].holds(&fields[*i].db_type, &rows[*b][*i], &rows[*a][*i])? {
                        all = false;
                        break;
                    }
                }
                if all {
                    return Ok(Some((*a, *b)));
                }
            }
        }
    }
    Ok(None)
}

/// The keys of the rows written again so far, under one exclusion constraint.
#[derive(Default)]
pub(crate) struct Met(ahash::HashMap<Vec<u8>, Vec<Vec<Vec<u8>>>>);

impl Met {
    /// Adds `row`, the values of the key's columns, none of them NULL; the key
    /// it conflicts with, if one came before it.
    pub(crate) fn add(
        &mut self,
        exclusion: &Exclusion,
        fields: &[crate::core::row::schema::SchemaField],
        row: Vec<Vec<u8>>,
    ) -> Result<Option<Vec<Vec<u8>>>, String> {
        let equal = (0..fields.len()).filter(|i| exclusion.operators[*i] == Operator::Equal);
        let group = self
            .0
            .entry(crate::core::row::table::OwnKeys::key(equal.map(|i| (&fields[i], row[i].as_slice()))))
            .or_default();
        for (n, before) in group.iter().enumerate() {
            crate::core::cancel::turn(n)?;
            let mut all = true;
            for (i, operator) in exclusion.operators.iter().enumerate().filter(|(_, op)| **op != Operator::Equal) {
                if !operator.holds(&fields[i].db_type, &before[i], &row[i])? {
                    all = false;
                    break;
                }
            }
            if all {
                return Ok(Some(before.clone()));
            }
        }
        group.push(row);
        Ok(None)
    }
}

/// PostgreSQL's words for two rows that keep a constraint from being added.
pub(crate) fn broken_by(
    key: &UniqueKey,
    table: &str,
    fields: &[crate::core::row::schema::SchemaField],
    generated: &[super::generated::GeneratedColumn],
    a: &[Vec<u8>],
    b: &[Vec<u8>],
) -> String {
    let mut message = format!("could not create exclusion constraint \"{}\"", key.name);
    if !fields.iter().any(|f| super::collation::is_companion(&f.name)) {
        let shown = |row: &[Vec<u8>]| -> String {
            let values = fields.iter().zip(row).map(|(f, v)| {
                super::failing_row::text_of(f, v).unwrap_or_else(|| format!("{v:02x?}"))
            });
            values.collect::<Vec<_>>().join(", ")
        };
        let columns = fields.iter().map(|f| shown_column(&f.name, generated)).collect::<Vec<_>>().join(", ");
        message.push_str(&format!(": key ({columns})=({}) conflicts with key ({columns})=({})", shown(a), shown(b)));
    }
    super::failing_row::note_table(&message, table);
    message
}

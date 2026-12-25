//! `CREATE COLLATION` and `DROP COLLATION`: a client's own names for the
//! collations the engine has ([`super::collation`]).
//!
//! A collation is a row of `__rdb_collations`: its name, its provider, its
//! locale and how it tells text apart. A statement that names one is written
//! with the engine's own name before anything else reads it ([`rewrite`]).
//! Which columns were given one by name is kept beside them ([`note`]):
//! it is not dropped from under them, and `pg_dump` writes it.
//!
//! What text a deterministic collation calls equal is what the engine calls
//! equal; its order is the engine's too, as for every locale. A
//! nondeterministic one is taken when it ignores case (`ks-level2`), or case
//! and accents (`ks-level1`), and refused when it would ask for more.

use std::sync::atomic::Ordering;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::collation::Strength;
use crate::core::rql::user_types::{refusal, run, Refusal};
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_comment, skip_quoted, split_top_level};

pub const COLLATION_TABLE: &str = "__rdb_collations";
const COLLATION_TABLE_DDL: &str =
    "CREATE TABLE __rdb_collations (name TEXT PRIMARY KEY, provider TEXT NOT NULL, locale TEXT NOT NULL, strength TEXT NOT NULL)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Collation {
    pub name: String,
    /// `c` or `i`, as `pg_collation.collprovider` has it.
    pub provider: &'static str,
    pub locale: String,
    pub strength: Strength,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollationStatement {
    Create { collation: Collation, if_not_exists: bool },
    /// `CREATE COLLATION name FROM other`.
    Copy { name: String, from: String, if_not_exists: bool },
    Drop { names: Vec<String>, if_exists: bool, cascade: bool },
    Alter { name: String, change: Change },
}

/// What an `ALTER COLLATION` changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Rename(String),
    Owner(String),
    /// `SET SCHEMA public`: where it is already.
    Nothing,
    /// `REFRESH VERSION`: the engine's order has one version.
    Refresh,
}

/// The names that stay the engine's whatever a client makes.
fn built_in(name: &str) -> bool {
    use crate::core::rql::collation as c;
    matches!(name, "C" | "c" | "POSIX" | "posix" | "default" | "ucs_basic" | "pg_c_utf8" | "unicode")
        || [c::CI_NAME, c::CIA_NAME, c::GUID_NAME, c::BINARY_NAME, c::CASE_SENSITIVE_NAME].contains(&name)
}

fn unknown(name: &str) -> Refusal {
    refusal("42704", format!("collation \"{name}\" for encoding \"UTF8\" does not exist"))
}

/// The collation the engine or a locale gives `name`.
fn known(name: &str) -> Option<Collation> {
    let strength = crate::core::rql::collation::resolve(name).ok()?;
    let provider = if name.ends_with("-x-icu") || !strength.is_binary() { "i" } else { "c" };
    Some(Collation { name: name.to_string(), provider, locale: name.to_string(), strength })
}

fn syntax(text: &str) -> Refusal {
    match text.split_whitespace().next() {
        Some(word) => refusal("42601", format!("syntax error at or near \"{word}\"")),
        None => refusal("42601", "syntax error at end of input"),
    }
}

/// `text` past the keyword `word`, when it begins with it.
pub(super) fn past<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let t = text.trim_start();
    let head = t.get(..word.len())?;
    let ends = t.as_bytes().get(word.len()).is_none_or(|b| !is_identifier_byte(*b));
    (ends && head.eq_ignore_ascii_case(word)).then(|| &t[word.len()..])
}

fn name(text: &str) -> Result<(String, &str), Refusal> {
    crate::core::rql::domains::name_at(text).ok_or_else(|| syntax(text))
}

/// `CREATE`, `DROP` and `ALTER COLLATION`; `None` for any other statement.
pub fn parse(sql: &str) -> Option<Result<CollationStatement, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if let Some(rest) = past(text, "CREATE").and_then(|t| past(t, "COLLATION")) {
        return Some(parse_create(rest));
    }
    if let Some(rest) = past(text, "ALTER").and_then(|t| past(t, "COLLATION")) {
        return Some(parse_alter(rest));
    }
    let rest = past(text, "DROP").and_then(|t| past(t, "COLLATION"))?;
    Some(parse_drop(rest))
}

fn parse_alter(rest: &str) -> Result<CollationStatement, Refusal> {
    let (own, rest) = name(rest)?;
    let to = |text: &str| {
        let (to, end) = name(text)?;
        if end.trim().is_empty() { Ok(to) } else { Err(syntax(end)) }
    };
    let change = if let Some(text) = past(rest, "RENAME").and_then(|t| past(t, "TO")) {
        Change::Rename(to(text)?)
    } else if let Some(text) = past(rest, "OWNER").and_then(|t| past(t, "TO")) {
        Change::Owner(to(text)?)
    } else if let Some(text) = past(rest, "SET").and_then(|t| past(t, "SCHEMA")) {
        let schema = to(text)?;
        if schema != "public" {
            return Err(refusal("3F000", format!("schema \"{schema}\" does not exist")));
        }
        Change::Nothing
    } else {
        match past(rest, "REFRESH").and_then(|t| past(t, "VERSION")) {
            Some(end) if end.trim().is_empty() => Change::Refresh,
            Some(end) => return Err(syntax(end)),
            None => return Err(syntax(rest)),
        }
    };
    Ok(CollationStatement::Alter { name: own, change })
}

fn parse_drop(rest: &str) -> Result<CollationStatement, Refusal> {
    let after = past(rest, "IF").and_then(|t| past(t, "EXISTS"));
    let (mut text, mut names) = (after.unwrap_or(rest), Vec::new());
    loop {
        let (one, rest) = name(text)?;
        names.push(one);
        let rest = rest.trim_start();
        match rest.strip_prefix(',') {
            Some(more) => text = more,
            None => {
                let cascade = past(rest, "CASCADE");
                let end = cascade.or_else(|| past(rest, "RESTRICT")).unwrap_or(rest).trim();
                if !end.is_empty() {
                    return Err(syntax(end));
                }
                return Ok(CollationStatement::Drop { names, if_exists: after.is_some(), cascade: cascade.is_some() });
            }
        }
    }
}

fn parse_create(rest: &str) -> Result<CollationStatement, Refusal> {
    let after = past(rest, "IF").and_then(|t| past(t, "NOT")).and_then(|t| past(t, "EXISTS"));
    let if_not_exists = after.is_some();
    let (own, rest) = name(after.unwrap_or(rest))?;
    if let Some(from) = past(rest, "FROM") {
        let (from, end) = name(from)?;
        if !end.trim().is_empty() {
            return Err(syntax(end));
        }
        return Ok(CollationStatement::Copy { name: own, from, if_not_exists });
    }
    let list = rest.trim().strip_prefix('(').and_then(|t| t.strip_suffix(')')).ok_or_else(|| syntax(rest))?;
    let (mut provider, mut locale, mut collate, mut ctype) = (None, None, None, None);
    let (mut deterministic, mut rules, mut version) = (None, None, None);
    for option in split_top_level(list, b',') {
        let (key, value) = name(option)?;
        let value = value.trim_start().strip_prefix('=').ok_or_else(|| syntax(value))?.trim();
        let value = match value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
            Some(quoted) => quoted.replace("''", "'"),
            None => crate::core::rql::user_types::fold(value),
        };
        let slot = match key.as_str() {
            "provider" => &mut provider,
            "locale" => &mut locale,
            "lc_collate" => &mut collate,
            "lc_ctype" => &mut ctype,
            "deterministic" => &mut deterministic,
            "rules" => &mut rules,
            "version" => &mut version,
            _ => return Err(refusal("42601", format!("collation attribute \"{key}\" not recognized"))),
        };
        if slot.replace(value).is_some() {
            return Err(refusal("42601", "conflicting or redundant options"));
        }
    }
    if locale.is_some() && (collate.is_some() || ctype.is_some()) {
        return Err(refusal("42601", "conflicting or redundant options"));
    }
    let deterministic = match deterministic.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("true" | "on" | "1") => true,
        Some("false" | "off" | "0") => false,
        Some(_) => return Err(refusal("42601", "deterministic requires a Boolean value")),
    };
    let provider = match provider.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("libc") => "c",
        Some("icu") => "i",
        // The bytes' order, which is the engine's.
        Some("builtin") => "b",
        Some(other) => return Err(refusal("42P17", format!("unrecognized collation provider: {other}"))),
    };
    let missing = |what: &str| refusal("42P17", format!("parameter \"{what}\" must be specified"));
    let locale = match (locale, provider) {
        (Some(locale), _) => locale,
        (None, "c") => {
            let collate = collate.ok_or_else(|| missing("lc_collate"))?;
            ctype.ok_or_else(|| missing("lc_ctype"))?;
            collate
        }
        (None, _) => return Err(missing("locale")),
    };
    if rules.is_some() {
        return Err(refusal("0A000", "collation rules are not supported"));
    }
    let strength = if deterministic {
        Strength::Binary
    } else if provider != "i" {
        return Err(refusal("0A000", "nondeterministic collations not supported with this provider"));
    } else {
        ignored_by(&locale)?
    };
    Ok(CollationStatement::Create { collation: Collation { name: own, provider, locale, strength }, if_not_exists })
}

/// What the ICU locale of a nondeterministic collation ignores: the key `ks`
/// of a language tag, or `colStrength` of ICU's older form.
fn ignored_by(locale: &str) -> Result<Strength, Refusal> {
    let lower = locale.to_ascii_lowercase();
    let settings: Vec<(&str, &str)> = match lower.split_once("-u-") {
        Some((_, tag)) => {
            let parts: Vec<&str> = tag.split('-').collect();
            // A key is two letters, a value three or more; one with no value
            // is on.
            let keys = parts.iter().enumerate().filter(|(_, p)| p.len() == 2);
            keys.map(|(i, key)| (*key, parts.get(i + 1).filter(|v| v.len() > 2).copied().unwrap_or("true"))).collect()
        }
        None => match lower.split_once('@') {
            Some((_, list)) => list.split(';').filter_map(|s| s.split_once('=')).map(|(k, v)| (if k == "colstrength" { "ks" } else { k }, v)).collect(),
            None => Vec::new(),
        },
    };
    let unsupported = || {
        refusal(
            "0A000",
            format!("nondeterministic collation \"{locale}\" is not supported: only one that ignores case (ks-level2), or case and accents (ks-level1), is"),
        )
    };
    match settings.as_slice() {
        [("ks", "level2" | "secondary")] => Ok(Strength::CaseInsensitive),
        [("ks", "level1" | "primary")] => Ok(Strength::CaseAccentInsensitive),
        _ => Err(unsupported()),
    }
}

impl Collation {
    /// The locale a dump writes: one copied from a name of the engine's own,
    /// or of SQL Server's, is restored by what it ignores.
    pub(crate) fn dumped_locale(&self) -> &str {
        match self.strength {
            Strength::CaseInsensitive if ignored_by(&self.locale).is_err() => "und-u-ks-level2",
            Strength::CaseAccentInsensitive if ignored_by(&self.locale).is_err() => "und-u-ks-level1",
            _ => &self.locale,
        }
    }
}

pub async fn ensure_loaded(database: &Arc<Database>) {
    if database.collations.loaded.load(Ordering::Acquire) {
        return;
    }
    if database.has_table(COLLATION_TABLE)
        && let Ok(all) = load(database, None, None).await
    {
        for c in all {
            database.collations.note(&c.name);
        }
    }
    database.collations.loaded.store(true, Ordering::Release);
}

/// Adds the names `tx` sees, some of which another node's changes wrote
/// (`applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    for c in load(database, None, tx).await? {
        database.collations.note(&c.name);
    }
    Ok(())
}

/// The collations `tx` sees whose names are in `names`, or all of them.
pub async fn load(database: &Arc<Database>, names: Option<&[String]>, tx: Option<TxId>) -> Result<Vec<Collation>, String> {
    if !database.has_table(COLLATION_TABLE) {
        return Ok(Vec::new());
    }
    let filter = match names {
        Some([]) => return Ok(Vec::new()),
        Some(names) => format!(" WHERE name IN ({})", names.iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ")),
        None => String::new(),
    };
    let response = run(database, &format!("SELECT name, provider, locale, strength FROM {COLLATION_TABLE}{filter}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let text = |i: usize| row.columns.get(i).map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).unwrap_or_default();
        out.push(Collation {
            name: text(0),
            provider: match text(1).as_str() {
                "i" => "i",
                "b" => "b",
                _ => "c",
            },
            locale: text(2),
            strength: crate::core::rql::collation::resolve(&text(3)).unwrap_or(Strength::Binary),
        });
    }
    Ok(out)
}

/// The collation `CREATE COLLATION … FROM name` copies.
pub async fn named(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Collation, Refusal> {
    let own = load(database, Some(&[name.to_string()]), tx).await.map_err(|e| ("XX000", e))?.pop();
    own.or_else(|| known(name)).ok_or_else(|| unknown(name))
}

/// Whether `name` is one of the engine's or one that `tx` sees.
pub async fn exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<bool, Refusal> {
    if built_in(name) {
        return Ok(true);
    }
    Ok(!load(database, Some(&[name.to_string()]), tx).await.map_err(|e| ("XX000", e))?.is_empty())
}

pub async fn store(database: &Arc<Database>, collation: &Collation, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(COLLATION_TABLE) {
        crate::core::rql::user_types::there_now(database, COLLATION_TABLE, run(database, COLLATION_TABLE_DDL, None).await)?;
    }
    let sql = format!(
        "INSERT INTO {COLLATION_TABLE} (name, provider, locale, strength) VALUES ({}, {}, {}, {})",
        quote(&collation.name),
        quote(collation.provider),
        quote(&collation.locale),
        quote(collation.strength.name())
    );
    run(database, &sql, tx).await?;
    database.collations.note(&collation.name);
    Ok(())
}

pub async fn remove(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    run(database, &format!("DELETE FROM {COLLATION_TABLE} WHERE name = {}", crate::auth::quote(name)), tx).await.map(|_| ())
}

/// The names after the `COLLATE`s of `sql` that a client may have made, each
/// with where it is written.
fn uses(database: &Database, sql: &str) -> Vec<(std::ops::Range<usize>, String)> {
    let bytes = sql.as_bytes();
    let (mut out, mut i) = (Vec::new(), 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        if !sql[start..i].eq_ignore_ascii_case("COLLATE") {
            continue;
        }
        let at = i + (sql[i..].len() - sql[i..].trim_start().len());
        if let Some((name, rest)) = crate::core::rql::domains::name_at(&sql[at..]) {
            i = sql.len() - rest.len();
            if !built_in(&name) && database.collations.contains(&name) {
                out.push((at..i, name));
            }
        }
    }
    out
}

fn written(sql: &str, uses: &[(std::ops::Range<usize>, String)], as_name: &dyn Fn(&str) -> Option<&'static str>) -> String {
    let (mut out, mut from) = (String::with_capacity(sql.len() + 16), 0usize);
    for (at, name) in uses {
        let Some(own) = as_name(name) else { continue };
        out.push_str(&sql[from..at.start]);
        out.push('"');
        out.push_str(own);
        out.push('"');
        from = at.end;
    }
    out.push_str(&sql[from..]);
    out
}

/// The engine's name of what `strength` compares by.
fn engine_name(strength: Strength) -> &'static str {
    if strength.is_binary() { "C" } else { strength.name() }
}

/// The cheap first test of [`rewrite`].
pub(crate) fn may_use_one(database: &Database, sql: &str) -> bool {
    !(database.collations.loaded.load(Ordering::Acquire) && database.collations.is_empty()) && contains_ignore_ascii_case(sql, b"collate")
}

/// `sql` with a client's collations by the engine's names for them; `None`
/// when it names none. A name `tx` does not see is left, and refused by what
/// reads it.
pub async fn rewrite(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    if !may_use_one(database, sql) {
        return Ok(None);
    }
    ensure_loaded(database).await;
    let uses = uses(database, sql);
    if uses.is_empty() {
        return Ok(None);
    }
    let mut names: Vec<String> = uses.iter().map(|(_, name)| name.clone()).collect();
    names.sort_unstable();
    names.dedup();
    let seen = load(database, Some(&names), tx).await.map_err(|e| ("XX000", e))?;
    // A short name of a client's own is read as a locale's by nothing.
    if let Some(gone) = names.iter().find(|n| !seen.iter().any(|c| c.name == **n) && (n.len() <= 3 || known(n).is_none())) {
        return Err(unknown(gone));
    }
    Ok(Some(written(sql, &uses, &|name| seen.iter().find(|c| c.name == name).map(|c| engine_name(c.strength)))))
}

/// What a `CREATE TABLE` or an `ALTER TABLE` says of the collations of its
/// table's columns.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Given {
    table: String,
    /// Each column it makes or gives a collation, and the client's own one it
    /// names, or PostgreSQL's `"C"`.
    columns: Vec<(String, Option<String>)>,
    /// The tables a `LIKE` takes columns from.
    like: Vec<String>,
}

/// The cheap first test of [`given`]: every statement passes it.
pub(crate) fn may_give(database: &Database, sql: &str) -> bool {
    // (A `LIKE` takes what the other table's columns were given.)
    let none = database.collations.loaded.load(Ordering::Acquire) && database.collations.is_empty();
    if none && !contains_ignore_ascii_case(sql, b"collate") && !contains_ignore_ascii_case(sql, b"like") {
        return false;
    }
    let text = crate::core::sql_scan::after_leading_comments(sql);
    let rest = past(text, "CREATE").or_else(|| past(text, "ALTER"));
    rest.and_then(|t| past(past(t, "UNLOGGED").unwrap_or(t), "TABLE")).is_some()
}

/// What `sql`, as the client wrote it, gives its table's columns; `None`
/// when it says nothing of a collation. Read before the statement runs: an
/// `IF NOT EXISTS` changes nothing that is there.
pub(crate) async fn given(database: &Arc<Database>, sql: &str) -> Option<Given> {
    ensure_loaded(database).await;
    let has_column = |table: &str, column: &str| {
        database.schema_view(table).is_some_and(|v| v.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))
    };
    // `"C"` is how a text is ordered without it: kept to be shown.
    let own = |name: &str| matches!(name, "C" | "POSIX") || !built_in(name) && database.collations.contains(name);
    let given = given_by(sql, &|table| database.schema_view(table).is_some(), &has_column, &own)?;
    (!given.columns.is_empty() || !given.like.is_empty()).then_some(given)
}

fn given_by(
    sql: &str,
    has_table: &dyn Fn(&str) -> bool,
    has_column: &dyn Fn(&str, &str) -> bool,
    own: &dyn Fn(&str) -> bool,
) -> Option<Given> {
    let text = crate::core::sql_scan::after_leading_comments(sql).trim_end().trim_end_matches(';');
    let there = |t| past(t, "IF").and_then(|t| past(t, "NOT")).and_then(|t| past(t, "EXISTS"));
    let mut given = Given::default();
    if let Some(rest) = past(text, "CREATE") {
        let rest = past(past(rest, "UNLOGGED").unwrap_or(rest), "TABLE")?;
        let unless = there(rest);
        let (table, rest) = name(unless.unwrap_or(rest)).ok()?;
        if unless.is_some() && has_table(&table) {
            return None;
        }
        let list = rest.trim_start();
        if !list.starts_with('(') {
            return None;
        }
        let close = crate::core::sql_scan::matching_close(list, 0)?;
        for item in split_top_level(&list[1..close], b',') {
            if let Some((from, _)) = past(item, "LIKE").and_then(|t| name(t).ok()) {
                given.like.push(from);
            } else if let Some(collation) = given_name(item, own)
                && let Ok((column, _)) = name(item)
            {
                given.columns.push((column, Some(collation)));
            }
        }
        given.table = table;
        return Some(given);
    }
    let rest = past(past(text, "ALTER")?, "TABLE")?;
    let rest = past(rest, "IF").and_then(|t| past(t, "EXISTS")).unwrap_or(rest);
    let (table, rest) = name(past(rest, "ONLY").unwrap_or(rest)).ok()?;
    let rest = rest.trim_start();
    for action in split_top_level(rest.strip_prefix('*').unwrap_or(rest), b',') {
        let column = if let Some(rest) = past(action, "ADD") {
            let rest = past(rest, "COLUMN").unwrap_or(rest);
            let unless = there(rest);
            let Ok((column, _)) = name(unless.unwrap_or(rest)) else { continue };
            if unless.is_some() && has_column(&table, &column) {
                continue;
            }
            column
        } else {
            let Some(rest) = past(action, "ALTER") else { continue };
            let Ok((column, rest)) = name(past(rest, "COLUMN").unwrap_or(rest)) else { continue };
            // (A new type alone leaves the column the order it has.)
            if past(past(rest, "SET").and_then(|t| past(t, "DATA")).unwrap_or(rest), "TYPE").is_none() || given_name(action, own).is_none() {
                continue;
            }
            column
        };
        given.columns.push((column, given_name(action, own)));
    }
    given.table = table;
    Some(given)
}

/// The client's own collation `item`, a column's definition or its new type,
/// names after `COLLATE`: outside brackets, where a constraint's is, and
/// before a `USING`, whose expression has its own.
fn given_name(item: &str, own: &dyn Fn(&str) -> bool) -> Option<String> {
    let bytes = item.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b if is_identifier_byte(b) => {
                let start = i;
                while i < bytes.len() && is_identifier_byte(bytes[i]) {
                    i += 1;
                }
                let word = &item[start..i];
                if depth == 0 && word.eq_ignore_ascii_case("USING") {
                    return None;
                }
                if depth == 0 && word.eq_ignore_ascii_case("COLLATE") {
                    return name(&item[i..]).ok().map(|(name, _)| name).filter(|name| own(name));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Keeps what a statement that has run gave its table's columns.
pub(crate) async fn note(database: &Arc<Database>, given: &Given, tx: Option<TxId>) -> Result<(), String> {
    use crate::core::rql::comments;
    if !given.like.is_empty() {
        let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
        for (table, column, collation) in comments::collated(database, tx).await? {
            if given.like.iter().any(|from| same(from, &table)) {
                comments::note_collation(database, &given.table, &column, Some(&collation), tx).await?;
            }
        }
    }
    for (column, collation) in &given.columns {
        comments::note_collation(database, &given.table, column, collation.as_deref(), tx).await?;
    }
    Ok(())
}

/// Gives the collation `from` the name `to`, where its columns have it too.
pub async fn rename(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    for found in load(database, Some(&[from.to_string()]), tx).await? {
        remove(database, from, tx).await?;
        store(database, &Collation { name: to.to_string(), ..found }, tx).await?;
    }
    crate::core::rql::comments::rename_collation(database, from, to, tx).await
}

/// `sql` as it is described: a collation changes no column's type.
pub(crate) async fn described(database: &Arc<Database>, sql: &str) -> Option<String> {
    if !may_use_one(database, sql) {
        return None;
    }
    ensure_loaded(database).await;
    let uses = uses(database, sql);
    (!uses.is_empty()).then(|| written(sql, &uses, &|_| Some("C")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_columns_a_statement_gives_a_collation() {
        let of = |sql: &str| {
            let given = given_by(sql, &|t| t == "old", &|_, c| c == "there", &|n| matches!(n, "cc" | "Any"))?;
            let columns: Vec<String> = given.columns.iter().map(|(c, n)| format!("{c}={}", n.as_deref().unwrap_or("-"))).collect();
            Some(format!("{} {} {}", given.table, columns.join(","), given.like.join(",")))
        };
        let create = "CREATE TABLE public.t (id int, s text COLLATE cc NOT NULL, u varchar(3) COLLATE public.\"Any\", \
                      v text COLLATE \"C\", CHECK (id::text COLLATE cc = '1'), LIKE old INCLUDING ALL)";
        assert_eq!(of(create).unwrap(), "t s=cc,u=Any old");
        assert_eq!(of("CREATE TABLE IF NOT EXISTS old (s text COLLATE cc)"), None);
        assert_eq!(of("CREATE TABLE t AS SELECT s COLLATE cc FROM u"), None);
        assert_eq!(
            of("ALTER TABLE ONLY t ADD COLUMN IF NOT EXISTS there text COLLATE cc, ADD n text COLLATE cc, ALTER m SET DATA TYPE text USING \
                m COLLATE cc, ALTER k SET NOT NULL, ALTER COLUMN j TYPE text COLLATE cc, ADD COLUMN o int")
            .unwrap(),
            "t n=cc,j=cc,o=- "
        );
    }

    #[test]
    fn what_a_locale_ignores() {
        let of = |locale: &str| ignored_by(locale).ok();
        assert_eq!(of("und-u-ks-level2"), Some(Strength::CaseInsensitive));
        assert_eq!(of("de-DE-u-ks-level1"), Some(Strength::CaseAccentInsensitive));
        assert_eq!(of("@colStrength=secondary"), Some(Strength::CaseInsensitive));
        for refused in ["und", "und-u-ks-level2-kn-true", "und-u-ks-level1-kc-true", "und-u-kn", "und-u-ks-level3"] {
            assert_eq!(of(refused), None, "{refused}");
        }
    }
}

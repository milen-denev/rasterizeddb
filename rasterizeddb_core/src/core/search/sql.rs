//! `search_text` in statements: the type in DDL, and `search(...)`,
//! `search_score()`, `search_highlight(...)` and `search_snippet(...)` in
//! queries, each rewritten before anything parses the statement.
//!
//! # The type
//!
//! ```sql
//! title search_text
//! body  search_text('english', semantic)
//! notes search_text('simple', semantic, embed => 'immediate')
//! ```
//!
//! [`rewrite_ddl`] writes the type as one of `search::TYPE_WORDS`, each read
//! as `text`. `CREATE TABLE` then gives each such column its companions
//! ([`apply_to_create`]) and, once the table is made, its indexes
//! ([`index_statements`]). `ALTER TABLE` does the same in statements of its
//! own ([`alter_statements`]):
//!
//! ```sql
//! ALTER TABLE t ADD COLUMN c search_text;
//! ALTER TABLE t ALTER COLUMN c SET SEARCH ('english', semantic);
//! ALTER TABLE t ALTER COLUMN c TYPE search_text;
//! ALTER TABLE t ALTER COLUMN c DROP SEARCH;
//! ```
//!
//! # The query
//!
//! ```sql
//! WHERE search(title, body, 'dark knigth')
//! WHERE search(title, body, 'dark knigth', mode => 'keyword', match => 'any',
//!              typos => false, prefix => false, ratio => 0.7)
//! ```
//!
//! [`rewrite_query`] writes the call as
//! `__rdb_search_match('<options>', 'dark knigth', title, __st_title, body,
//! __st_body, __sv_body) = TRUE` (`search::eval`), and the other three
//! functions over the same options and text. The text is passed on as it
//! was written: a statement that differs only in what was typed into the
//! box is the same statement to everything that keeps one.

use super::query::{ColumnOptions, Mode, Options};
use super::{Decl, Embed, Kind};
use crate::core::database::Database;
use crate::core::index::decl::Method;
use crate::core::rql::collation::ident;
use crate::core::rql::lock_set::{self, Tok};
use crate::core::sql_scan::contains_ignore_ascii_case;
use crate::core::text_search::Config;

pub const DEFAULT_START: &str = "<mark>";
pub const DEFAULT_STOP: &str = "</mark>";
/// Words of a snippet when the call does not say.
pub const DEFAULT_SNIPPET_WORDS: usize = 30;
/// Rows the semantic side proposes when the statement has no `LIMIT`, and
/// the bounds of what a `LIMIT` asks.
pub const DEFAULT_NEIGHBOURS: usize = 100;
pub const MAX_NEIGHBOURS: usize = 1000;

fn unquoted_literal(text: &str) -> Option<String> {
    let text = text.trim();
    (text.len() >= 2 && text.starts_with('\'') && text.ends_with('\''))
        .then(|| crate::core::value_codec::unquote_sql(text).into_owned())
}

/// The arguments of the call whose `(` is `toks[open]`: each one's token
/// range, split at the commas of its own depth. The index past its `)`.
fn arguments(toks: &[Tok<'_>], open: usize) -> Option<(Vec<std::ops::Range<usize>>, usize)> {
    let past = lock_set::past_parens(toks, open);
    let close = past.checked_sub(1)?;
    if toks.get(close) != Some(&Tok::Punct(')')) || close <= open {
        return None;
    }
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut start = open + 1;
    for i in open + 1..close {
        match toks[i] {
            Tok::Punct('(') | Tok::Punct('[') => depth += 1,
            Tok::Punct(')') | Tok::Punct(']') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 => {
                out.push(start..i);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < close {
        out.push(start..close);
    } else if !out.is_empty() {
        return None;
    }
    // `f(, x)`: no argument to read the text of.
    if out.iter().any(|arg| arg.is_empty()) {
        return None;
    }
    Some((out, past))
}

/// `name => value`: the name and the value's token range.
fn named<'a>(toks: &[Tok<'a>], arg: &std::ops::Range<usize>) -> Option<(&'a str, std::ops::Range<usize>)> {
    let Tok::Word { text, quoted: false } = toks.get(arg.start)? else { return None };
    (toks.get(arg.start + 1) == Some(&Tok::Punct('=')) && toks.get(arg.start + 2) == Some(&Tok::Punct('>')) && arg.end > arg.start + 3)
        .then(|| (*text, arg.start + 3..arg.end))
}

fn text_between<'a>(sql: &'a str, spans: &[std::ops::Range<usize>], range: &std::ops::Range<usize>) -> &'a str {
    &sql[spans[range.start].start..spans[range.end - 1].end]
}

// ---------------------------------------------------------------------------
// The type
// ---------------------------------------------------------------------------

/// The declaration `search_text[(…)]` makes of a column: `args` is what is
/// between its parentheses.
fn parse_type(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], args: &[std::ops::Range<usize>]) -> Result<Decl, String> {
    let mut decl = Decl { column: String::new(), simple: false, semantic: None };
    let mut embed: Option<Embed> = None;
    for arg in args {
        let written = text_between(sql, spans, arg);
        if let Some((name, value)) = named(toks, arg) {
            let value = text_between(sql, spans, &value);
            let value = unquoted_literal(value).unwrap_or_else(|| value.to_string()).to_ascii_lowercase();
            match (name.to_ascii_lowercase().as_str(), value.as_str()) {
                ("embed", "immediate") => embed = Some(Embed::Now),
                ("embed", "background") => embed = Some(Embed::Later),
                ("embed", _) => return Err("search_text: embed is 'background' or 'immediate'".to_string()),
                ("semantic", "true" | "on") => decl.semantic = decl.semantic.or(Some(Embed::Later)),
                ("semantic", "false" | "off") => decl.semantic = None,
                ("language", "english") => decl.simple = false,
                ("language", "simple") => decl.simple = true,
                (other, _) => return Err(format!("search_text: unknown option \"{other}\"")),
            }
            continue;
        }
        if let Some(language) = unquoted_literal(written) {
            match language.to_ascii_lowercase().as_str() {
                "english" => decl.simple = false,
                "simple" => decl.simple = true,
                other => {
                    return Err(format!(
                        "search_text: the language is 'english' or 'simple' (any other language is searched as 'simple'), not '{other}'"
                    ));
                }
            }
            continue;
        }
        if written.eq_ignore_ascii_case("semantic") {
            decl.semantic = decl.semantic.or(Some(Embed::Later));
            continue;
        }
        return Err(format!("search_text: \"{written}\" is not an option; write search_text('english', semantic)"));
    }
    if let Some(embed) = embed {
        if decl.semantic.is_none() {
            return Err("search_text: embed is an option of a semantic column".to_string());
        }
        decl.semantic = Some(embed);
    }
    if decl.semantic.is_some() && !cfg!(feature = "semantic") {
        return Err("search_text: semantic search is not compiled into this build".to_string());
    }
    Ok(decl)
}

/// `sql` with each `search_text[(…)]` of a `CREATE TABLE` or `ALTER TABLE`
/// written as its type word, and `SET SEARCH [(…)]` as `TYPE <type word>`.
/// `None` for a statement with neither.
pub fn rewrite_ddl(sql: &str) -> Option<Result<String, String>> {
    if !contains_ignore_ascii_case(sql, b"search") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    if !((kw(0, "CREATE") || kw(0, "ALTER")) && toks.iter().take(5).any(|t| lock_set::is_kw(t, "TABLE"))) {
        return None;
    }
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        // `SET SEARCH [(…)]`, and the type itself.
        let set_search = kw(i, "SET") && kw(i + 1, "SEARCH");
        let type_word = matches!(toks.get(i), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case("search_text"))
            && !punct(i + 1, '.')
            && !(i > 0 && punct(i - 1, '.'));
        if !set_search && !type_word {
            i += 1;
            continue;
        }
        let last = if set_search { i + 1 } else { i };
        let (args, end) = if punct(last + 1, '(') {
            match arguments(&toks, last + 1) {
                Some((args, past)) => (args, past),
                None => return Some(Err("search_text: unbalanced parentheses".to_string())),
            }
        } else {
            (Vec::new(), last + 1)
        };
        let decl = match parse_type(sql, &toks, &spans, &args) {
            Ok(decl) => decl,
            Err(e) => return Some(Err(e)),
        };
        let replacement = if set_search { format!("TYPE {}", decl.type_word()) } else { decl.type_word().to_string() };
        edits.push((spans[i].start..spans[end - 1].end, replacement));
        i = end;
    }
    if edits.is_empty() {
        return None;
    }
    if !super::enabled() {
        return Some(Err("search_text is not compiled into this build".to_string()));
    }
    let mut out = sql.to_string();
    for (range, replacement) in edits.into_iter().rev() {
        out.replace_range(range, &replacement);
    }
    Some(Ok(out))
}

/// Whether `sql` may name one of the type words [`rewrite_ddl`] writes.
pub fn may_declare(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, b"rdb_search_")
}

/// The columns a `CREATE TABLE` (as [`rewrite_ddl`] left it) declares with
/// a type word.
fn declared_in_create(sql: &str) -> Vec<Decl> {
    let (toks, _) = lock_set::tokens_spanned(sql);
    let mut out = Vec::new();
    let mut depth = 0usize;
    for i in 0..toks.len() {
        match toks[i] {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            Tok::Word { text, quoted: false } if depth == 1 && i > 0 => {
                let Tok::Word { text: column, quoted } = toks[i - 1] else { continue };
                if let Some(decl) = Decl::of_type_word(&lock_set::word_text(column, quoted), text) {
                    out.push(decl);
                }
            }
            _ => {}
        }
    }
    out
}

/// Gives each column of `ct` declared `search_text` its companions: the
/// lexemes and, for a semantic column, the vector, each a hidden generated
/// column. The declarations, for [`index_statements`].
pub fn apply_to_create(sql: &str, ct: &mut crate::core::rql::lexer_ct::CreateTable) -> Result<Vec<Decl>, String> {
    use crate::core::db_type::DbType;
    use crate::core::rql::{generated::GeneratedColumn, lexer_ct::CreateColumnData, nullable};
    if !may_declare(sql) {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for mut decl in declared_in_create(sql) {
        let Some(column) = ct.columns.iter().find(|c| c.name.eq_ignore_ascii_case(&decl.column)) else { continue };
        let name = column.name.clone();
        decl.column = name.clone();
        if column.data_type != DbType::STRING || ct.json_columns.iter().any(|j| j.column.eq_ignore_ascii_case(&name)) {
            return Err(format!("column \"{name}\" cannot be search_text"));
        }
        if ct.generated.iter().any(|g| g.column.eq_ignore_ascii_case(&name)) {
            return Err(format!("a generated column (\"{name}\") cannot be search_text"));
        }
        if decl.semantic.is_some() && ct.primary_key.is_none() && !ct.unique_keys.iter().any(|k| k.primary) {
            return Err(format!("a semantic search_text column (\"{name}\") needs a table with a primary key"));
        }
        let nullable_base = ct.columns.iter().any(|c| c.name == nullable::flag_column_name(&name));
        let add = |ct: &mut crate::core::rql::lexer_ct::CreateTable, kind: Kind, data_type: DbType, nullable_column: bool| -> Result<(), String> {
            let companion = match kind {
                Kind::Terms { simple } => super::terms_name(&name, simple),
                Kind::Vector(embed) => super::vector_name(&name, embed),
            };
            if nullable::flag_column_name(&companion).len() > 128 {
                return Err(format!("column name \"{name}\" is too long for search_text"));
            }
            if ct.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&companion)) {
                return Err(format!("column \"{companion}\" is reserved for search_text"));
            }
            ct.columns.push(CreateColumnData { name: companion.clone(), data_type });
            if nullable_column {
                ct.columns.push(CreateColumnData { name: nullable::flag_column_name(&companion), data_type: nullable::FLAG_TYPE });
            }
            ct.generated.push(GeneratedColumn {
                column: companion,
                expression: super::companion_expression(&name, kind),
                written: None,
                is_deleted: false,
            });
            Ok(())
        };
        add(ct, Kind::Terms { simple: decl.simple }, DbType::BYTEA, nullable_base)?;
        if let Some(embed) = decl.semantic {
            // NULL until it is embedded, whatever the text's own nullability.
            add(ct, Kind::Vector(embed), DbType::VECTOR, true)?;
        }
        out.push(decl);
    }
    Ok(out)
}

/// The statements that index `decls` of `table`.
pub fn index_statements(table: &str, decls: &[Decl]) -> Vec<String> {
    let mut out = Vec::new();
    for decl in decls {
        out.push(format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} USING gin (to_tsvector('{}', {}))",
            ident(&super::index_name(table, &decl.column)),
            ident(table),
            super::doc::configuration(decl.simple),
            ident(&decl.column),
        ));
        if let Some(vector) = decl.vector_column() {
            out.push(format!(
                "CREATE INDEX IF NOT EXISTS {} ON {} USING hnsw ({} vector_cosine_ops)",
                ident(&super::vector_index_name(table, &decl.column)),
                ident(table),
                ident(&vector),
            ));
        }
    }
    out
}

/// What [`alter_statements`] asks of the table it alters.
#[derive(Debug, Clone, Default)]
pub struct TableFacts {
    /// Each visible column, and whether it is text.
    pub columns: Vec<(String, bool)>,
    /// Its `search_text` columns.
    pub decls: Vec<Decl>,
    pub primary_key: bool,
}

impl TableFacts {
    pub fn of(schema: &crate::core::row::schema::TableSchema) -> TableFacts {
        TableFacts {
            columns: schema
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                .map(|f| (f.name.clone(), f.db_type == crate::core::db_type::DbType::STRING))
                .collect(),
            decls: super::declared(&schema.fields, &schema.generated),
            primary_key: crate::core::rql::unique_key::primary_key_of_named(schema, &schema.name).is_some(),
        }
    }
}

/// What an `ALTER TABLE` of this module's is, as the statements that do it;
/// `None` for any other `ALTER TABLE`.
///
/// - `ADD [COLUMN] [IF NOT EXISTS] c <type word> …`: the column as `text`,
///   its companions (filled for the rows already there), its indexes;
/// - `ALTER [COLUMN] c TYPE <type word>` (which is also what `SET SEARCH`
///   was written as): the companions and indexes for a `text` column that
///   is there, replacing what an earlier declaration made;
/// - `ALTER [COLUMN] c DROP SEARCH`: the column left as `text`;
/// - `DROP [COLUMN] c` of a `search_text` column: what was made for it,
///   then the column.
///
/// Renaming such a column is refused: its companions are named for it.
///
/// `facts` answers what the table is now ([`TableFacts`]).
pub fn alter_statements(sql: &str, facts: &dyn Fn(&str) -> Option<TableFacts>) -> Option<Result<Vec<String>, String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    let (toks, spans) = lock_set::tokens_spanned(trimmed);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(0, "ALTER") || !kw(1, "TABLE") {
        return None;
    }
    let mut at = 2;
    if kw(at, "IF") && kw(at + 1, "EXISTS") {
        at += 2;
    }
    if kw(at, "ONLY") {
        at += 1;
    }
    let (table_name, _, next) = lock_set::relation_span_at(&toks, at)?;
    let table_text = &trimmed[spans[at].start..spans[next - 1].end];
    let table = crate::core::sql_scan::bare_name(&table_name);
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(lock_set::word_text(text, *quoted)),
        _ => None,
    };
    let type_at = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted: false }) => Decl::of_type_word("", text),
        _ => None,
    };
    let several = || {
        Some(Err("a search_text change is an ALTER TABLE of its own: write it apart from the statement's other actions".to_string()))
    };
    let top_level_comma = {
        let mut depth = 0usize;
        toks.iter().any(|t| match t {
            Tok::Punct('(') => {
                depth += 1;
                false
            }
            Tok::Punct(')') => {
                depth = depth.saturating_sub(1);
                false
            }
            Tok::Punct(',') => depth == 0,
            _ => false,
        })
    };
    let facts = facts(&table);
    // (its name as declared, its declaration, whether it is text)
    let declared = |column: &str| -> Option<(String, Option<Decl>, bool)> {
        let facts = facts.as_ref()?;
        let (name, is_text) = facts.columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(column))?;
        Some((name.clone(), facts.decls.iter().find(|d| d.column.eq_ignore_ascii_case(name)).cloned(), *is_text))
    };
    let primary_key = facts.as_ref().is_some_and(|f| f.primary_key);
    let mut i = next;
    // The statements that give `column` (text, already there) what `decl`
    // declares.
    let make = |decl: &Decl| -> Vec<String> {
        let mut out = Vec::new();
        let terms = Kind::Terms { simple: decl.simple };
        out.push(format!(
            "ALTER TABLE {table_text} ADD COLUMN {} bytea GENERATED ALWAYS AS ({}) STORED",
            ident(&decl.terms_column()),
            super::companion_expression(&decl.column, terms)
        ));
        if let Some(embed) = decl.semantic {
            // Later, whichever the column asks: the rows already there are
            // the embedding task's, not this statement's.
            out.push(format!(
                "ALTER TABLE {table_text} ADD COLUMN {} vector GENERATED ALWAYS AS ({}) STORED",
                ident(&super::vector_name(&decl.column, embed)),
                super::companion_expression(&decl.column, Kind::Vector(embed))
            ));
        }
        out.extend(index_statements(&table, std::slice::from_ref(decl)));
        out
    };
    // The statements that take away what `decl` made.
    let unmake = |decl: &Decl| -> Vec<String> {
        let mut out = vec![format!("DROP INDEX IF EXISTS {}", ident(&super::index_name(&table, &decl.column)))];
        if let Some(vector) = decl.vector_column() {
            out.push(format!("DROP INDEX IF EXISTS {}", ident(&super::vector_index_name(&table, &decl.column))));
            out.push(format!("ALTER TABLE {table_text} DROP COLUMN IF EXISTS {}", ident(&vector)));
        }
        out.push(format!("ALTER TABLE {table_text} DROP COLUMN IF EXISTS {}", ident(&decl.terms_column())));
        out
    };

    if kw(i, "DROP") && !kw(i + 1, "CONSTRAINT") {
        let mut j = i + 1;
        if kw(j, "COLUMN") {
            j += 1;
        }
        if kw(j, "IF") && kw(j + 1, "EXISTS") {
            j += 2;
        }
        let column = word(j)?;
        let (_, Some(decl), _) = declared(&column)? else { return None };
        if top_level_comma {
            return several();
        }
        let mut out = unmake(&decl);
        out.push(trimmed.to_string());
        return Some(Ok(out));
    }
    if kw(i, "RENAME") {
        let mut j = i + 1;
        if kw(j, "COLUMN") {
            j += 1;
        }
        let column = word(j)?;
        if !kw(j + 1, "TO") {
            return None;
        }
        let (_, Some(_), _) = declared(&column)? else { return None };
        return Some(Err(format!(
            "renaming a search_text column is not supported: ALTER COLUMN \"{column}\" DROP SEARCH, rename it, then SET SEARCH"
        )));
    }
    if kw(i, "ADD") {
        i += 1;
        if kw(i, "COLUMN") {
            i += 1;
        }
        let if_not_exists = kw(i, "IF") && kw(i + 1, "NOT") && kw(i + 2, "EXISTS");
        if if_not_exists {
            i += 3;
        }
        let column = word(i)?;
        let mut decl = type_at(i + 1)?;
        if top_level_comma {
            return several();
        }
        decl.column = column.clone();
        if (i + 2..toks.len()).any(|j| kw(j, "GENERATED") || kw(j, "PRIMARY") || kw(j, "REFERENCES") || kw(j, "COLLATE")) {
            return Some(Err("ALTER TABLE ADD COLUMN of a search_text column with a GENERATED, PRIMARY KEY, REFERENCES or COLLATE clause is not supported".to_string()));
        }
        if declared(&column).is_some() {
            return Some(if if_not_exists { Ok(Vec::new()) } else { Err(format!("column \"{column}\" of relation \"{table}\" already exists")) });
        }
        if decl.semantic.is_some() && !primary_key {
            return Some(Err(format!("a semantic search_text column (\"{column}\") needs a table with a primary key")));
        }
        let mut plain = trimmed.to_string();
        plain.replace_range(spans[i + 1].clone(), "text");
        let mut out = vec![plain];
        out.extend(make(&decl));
        return Some(Ok(out));
    }
    if kw(i, "ALTER") {
        i += 1;
        if kw(i, "COLUMN") {
            i += 1;
        }
        let column = word(i)?;
        let drop = kw(i + 1, "DROP") && kw(i + 2, "SEARCH");
        let set = (kw(i + 1, "TYPE") || (kw(i + 1, "SET") && kw(i + 2, "DATA") && kw(i + 3, "TYPE")))
            .then(|| type_at(if kw(i + 1, "TYPE") { i + 2 } else { i + 4 }))
            .flatten();
        if !drop && set.is_none() {
            return None;
        }
        if top_level_comma {
            return several();
        }
        let Some((name, now, is_text)) = declared(&column) else {
            return Some(Err(format!("column \"{column}\" of relation \"{table}\" does not exist")));
        };
        if drop {
            return Some(Ok(now.map(|decl| unmake(&decl)).unwrap_or_default()));
        }
        let mut decl = set.expect("set");
        decl.column = name.clone();
        if !is_text {
            return Some(Err(format!("column \"{name}\" cannot be search_text: it is not a text column")));
        }
        if now.as_ref() == Some(&decl) {
            // As declared: only what may be missing is made.
            return Some(Ok(index_statements(&table, std::slice::from_ref(&decl))));
        }
        if decl.semantic.is_some() && !primary_key {
            return Some(Err(format!("a semantic search_text column (\"{name}\") needs a table with a primary key")));
        }
        let mut out = now.map(|old| unmake(&old)).unwrap_or_default();
        out.extend(make(&decl));
        return Some(Ok(out));
    }
    None
}

/// A `CREATE INDEX` that names a `search_text` column's own index, as the
/// `ALTER TABLE` that declares the column; `None` for any other statement,
/// `Some(None)` when the column is declared so already and nothing is left
/// to do.
///
/// A dump of a table lists these indexes with its others, and its columns as
/// `text`: restored, the indexes are what say which columns were
/// `search_text`, and how. The full-text one comes first by name, so the
/// configuration is known by the time the vector one adds `semantic`.
pub fn restore_statement(sql: &str, facts: &dyn Fn(&str) -> Option<TableFacts>) -> Option<Option<String>> {
    let statement = crate::core::index::ddl::parse_create(sql)?.ok()?;
    let name = statement.name.as_deref()?;
    let starts = |prefix: &str| name.len() > prefix.len() && name.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes());
    let vector = starts(super::VECTOR_INDEX_PREFIX);
    if !vector && !starts(super::INDEX_PREFIX) {
        return None;
    }
    let [key] = statement.columns.as_slice() else { return None };
    let table = crate::core::sql_scan::bare_name(&statement.table);
    let facts = facts(&table)?;
    let (column, embed) = if vector {
        match super::companion_of(key) {
            Some((base, Kind::Vector(embed))) => (base, Some(embed)),
            _ => return None,
        }
    } else {
        (key.as_str(), None)
    };
    let (column, is_text) = facts.columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(column))?;
    if !is_text {
        return None;
    }
    let now = facts.decls.iter().find(|d| d.column.eq_ignore_ascii_case(column));
    let wanted = match (now, embed) {
        // Declared, and this index is one of what it has.
        (Some(_), None) => return Some(None),
        (Some(decl), Some(_)) if decl.semantic.is_some() => return Some(None),
        (Some(decl), Some(embed)) => Decl { semantic: Some(embed), ..decl.clone() },
        (None, embed) => Decl {
            column: column.clone(),
            simple: !vector && sql.to_ascii_lowercase().contains("'simple'"),
            semantic: embed,
        },
    };
    Some(Some(format!(
        "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
        ident(&table),
        ident(column),
        wanted.type_word()
    )))
}

// ---------------------------------------------------------------------------
// The query
// ---------------------------------------------------------------------------

/// One `search(...)` call, read.
struct Call {
    /// Each column as written (`p.title`), with its declaration.
    columns: Vec<(String, Decl)>,
    options: Options,
    /// The text argument, as written.
    text: String,
}

impl Call {
    /// The arguments every function of the call takes first.
    fn head(&self) -> String {
        format!("{}, {}", crate::core::value_codec::quote_sql(&self.options.encode()), self.text)
    }

    /// `<options>, <text>, column, lexemes[, vector], …`.
    fn row_arguments(&self) -> String {
        let mut out = self.head();
        for ((written, decl), options) in self.columns.iter().zip(&self.options.columns) {
            let qualifier = written.rfind('.').map_or("", |at| &written[..=at]);
            out.push_str(&format!(", {written}, {qualifier}{}", ident(&decl.terms_column())));
            if options.semantic {
                out.push_str(&format!(", {qualifier}{}", ident(&decl.vector_column().expect("semantic"))));
            }
        }
        out
    }

    fn place(&self, column: &str) -> Option<usize> {
        let bare = |c: &str| c.rsplit('.').next().unwrap_or(c).trim_matches('"').to_string();
        self.columns.iter().position(|(written, _)| written.eq_ignore_ascii_case(column)).or_else(|| {
            self.columns.iter().position(|(written, _)| bare(written).eq_ignore_ascii_case(&bare(column)))
        })
    }
}

/// A call that raises `message` when it is evaluated: what the rewrite
/// answers a call it cannot read with.
fn raising(function: &str, message: &str) -> String {
    // As many arguments as the function is called with, so the call is
    // found and it is the message that is raised.
    let blanks = match function {
        super::HIGHLIGHT_FUNCTION => 5,
        super::SNIPPET_FUNCTION => 6,
        _ => 3,
    };
    format!("{function}({}{})", crate::core::value_codec::quote_sql(&format!("!{message}")), ", ''".repeat(blanks))
}

/// The declaration of the search column `column` among the relations the
/// statement names, and the ids of its lexicons.
fn resolve(database: &Database, relations: &[String], column: &str) -> Option<(Decl, Vec<u64>)> {
    for relation in relations {
        let Some(view) = database.schema_view(relation) else { continue };
        let found = {
            let schema = view.schema();
            super::declaration(column, &schema.fields, &schema.generated).map(|decl| {
                let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&decl.column)).map(|f| f.write_order as u32);
                let index = schema.secondary_indexes.iter().find(|d| {
                    !d.is_deleted
                        && d.method == (Method::GinTsvector { config: Config::basic(decl.simple) })
                        && super::is_search_index(&d.name)
                        && field.is_some_and(|f| d.columns.as_slice() == [f])
                });
                (decl, index.map(|d| d.name.clone()))
            })
        };
        if let Some((decl, index)) = found {
            let lexicons = index.map(|name| view.search_lexicons(&name)).unwrap_or_default();
            return Some((decl, lexicons));
        }
    }
    None
}

/// The rows a `LIMIT` of the statement's own asks for, with its `OFFSET`.
fn wanted_rows(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Option<usize> {
    let number = |i: usize| sql.get(spans.get(i)?.clone())?.trim().parse::<usize>().ok();
    let limit = (0..toks.len()).rev().find(|&i| lock_set::is_kw(&toks[i], "LIMIT") && lock_set::depth_at(toks, i) == 0)?;
    let mut wanted = number(limit + 1)?;
    if toks.get(limit + 2).is_some_and(|t| lock_set::is_kw(t, "OFFSET")) {
        wanted = wanted.saturating_add(number(limit + 3)?);
    }
    Some(wanted)
}

/// Whether the search that is the tokens `call` is the only condition of a
/// statement over one table: its whole `WHERE`, with nothing beside the table
/// in the `FROM` list (a derived table, `VALUES` and a function are named by no
/// relation), no `HAVING` and no other query combined with it.
fn is_only_condition(toks: &[Tok<'_>], call: &std::ops::Range<usize>) -> bool {
    use lock_set::find_at_depth;
    let one_of = |i: usize, words: &[&str]| words.iter().any(|w| lock_set::is_kw(&toks[i], w));
    if find_at_depth(toks, 0..toks.len(), |i| one_of(i, &["UNION", "INTERSECT", "EXCEPT", "HAVING"])).is_some() {
        return false;
    }
    let Some(condition) = find_at_depth(toks, 0..call.start, |i| one_of(i, &["WHERE"])) else { return false };
    let from = find_at_depth(toks, 0..condition, |i| one_of(i, &["FROM"]) && !(i > 0 && one_of(i - 1, &["DISTINCT"])));
    if let Some(from) = from {
        // (An `UPDATE` with a `FROM` list reads its target beside it.)
        let beside = |i: usize| toks[i] == Tok::Punct(',') || one_of(i, &["JOIN", "USING"]);
        if toks.get(from + 1) == Some(&Tok::Punct('('))
            || find_at_depth(toks, from + 1..condition, beside).is_some()
            || find_at_depth(toks, 0..from, |i| one_of(i, &["UPDATE"])).is_some()
        {
            return false;
        }
    }
    const ENDS: [&str; 8] = ["GROUP", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "RETURNING"];
    let end = find_at_depth(toks, condition + 1..toks.len(), |i| toks[i] == Tok::Punct(';') || one_of(i, &ENDS)).unwrap_or(toks.len());
    let mut range = condition + 1..end;
    while range.len() > 1 && toks[range.start] == Tok::Punct('(') && lock_set::past_parens(toks, range.start) == range.end {
        range = range.start + 1..range.end - 1;
    }
    range == *call
}

fn read_call(
    database: &Database,
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    relations: &[String],
    labels: &[(String, String)],
    alone: bool,
    args: &[std::ops::Range<usize>],
) -> Result<Call, String> {
    let mut positional: Vec<&std::ops::Range<usize>> = Vec::new();
    let mut mode: Option<Mode> = None;
    let (mut all, mut typos, mut prefix, mut ratio) = (true, true, true, 0.5f32);
    let flag = |name: &str, value: &str| match value {
        "true" | "on" | "1" => Ok(true),
        "false" | "off" | "0" => Ok(false),
        _ => Err(format!("search: {name} is true or false")),
    };
    for arg in args {
        let Some((name, value)) = named(toks, arg) else {
            positional.push(arg);
            continue;
        };
        let value = text_between(sql, spans, &value);
        let value = unquoted_literal(value).unwrap_or_else(|| value.to_string()).to_ascii_lowercase();
        match name.to_ascii_lowercase().as_str() {
            "mode" => {
                mode = Some(match value.as_str() {
                    "keyword" => Mode::Keyword,
                    "semantic" => Mode::Semantic,
                    "hybrid" => Mode::Hybrid,
                    _ => return Err("search: mode is 'keyword', 'semantic' or 'hybrid'".to_string()),
                })
            }
            "match" => {
                all = match value.as_str() {
                    "all" => true,
                    "any" => false,
                    _ => return Err("search: match is 'all' or 'any'".to_string()),
                }
            }
            "typos" => typos = flag("typos", &value)?,
            "prefix" => prefix = flag("prefix", &value)?,
            "ratio" => {
                ratio = value.parse().ok().filter(|r: &f32| (0.0..=1.0).contains(r)).ok_or("search: ratio is a number from 0 to 1")?;
            }
            other => return Err(format!("search: unknown option \"{other}\"")),
        }
    }
    if positional.len() < 2 {
        return Err("search takes one or more search_text columns and then the text to find".to_string());
    }
    let text = text_between(sql, spans, positional[positional.len() - 1]).to_string();
    let mut columns: Vec<(String, Decl)> = Vec::new();
    let mut lexicons: Vec<Vec<u64>> = Vec::new();
    for arg in &positional[..positional.len() - 1] {
        let written = text_between(sql, spans, arg);
        let shaped = toks[(*arg).clone()].iter().enumerate().all(|(i, t)| if i % 2 == 0 { matches!(t, Tok::Word { .. }) } else { *t == Tok::Punct('.') })
            && arg.len() % 2 == 1;
        if !shaped {
            return Err(format!("search: \"{written}\" is not a column; the columns come first, then the text to find"));
        }
        let Some(Tok::Word { text: name, quoted }) = toks.get(arg.end - 1) else { unreachable!() };
        let name = lock_set::word_text(name, *quoted);
        // `d.body` is of the relation that goes by `d`, whichever of the
        // others has a column of the name. One this statement does not name
        // so (a derived table's label) is looked for among them all.
        let labelled: Vec<String> = match arg.len().checked_sub(3).map(|_| &toks[arg.end - 3]) {
            Some(Tok::Word { text, quoted }) => {
                let label = lock_set::column_key(text, *quoted);
                labels.iter().filter(|(l, _)| l.eq_ignore_ascii_case(&label)).map(|(_, relation)| relation.clone()).collect()
            }
            _ => Vec::new(),
        };
        let Some((decl, ids)) = resolve(database, &labelled, &name).or_else(|| resolve(database, relations, &name)) else {
            return Err(format!("search: column \"{name}\" is not a search_text column"));
        };
        columns.push((written.to_string(), decl));
        lexicons.push(ids);
    }
    let any_semantic = columns.iter().any(|(_, d)| d.semantic.is_some());
    let mode = match mode {
        Some(Mode::Semantic) if !any_semantic => {
            return Err("search: mode 'semantic' needs a column declared semantic".to_string());
        }
        Some(Mode::Hybrid) | None if !any_semantic => Mode::Keyword,
        Some(mode) => mode,
        None => Mode::Hybrid,
    };
    // Beside anything else that chooses among the rows it finds (a join, an
    // outer `WHERE`), whether the read of the table is told of it or not,
    // every row near enough is asked for: the nearest hundred could all be
    // ones that are dropped.
    let neighbours = if alone {
        wanted_rows(sql, toks, spans).map_or(DEFAULT_NEIGHBOURS, |n| n.saturating_mul(4).clamp(DEFAULT_NEIGHBOURS, MAX_NEIGHBOURS))
    } else {
        0
    };
    let options = Options {
        mode,
        all,
        typos,
        prefix,
        ratio,
        neighbours,
        measured: true,
        columns: columns
            .iter()
            .zip(lexicons)
            .map(|((_, decl), lexicons)| ColumnOptions {
                simple: decl.simple,
                // A vector is read only by a mode that compares meanings.
                semantic: decl.semantic.is_some() && mode != Mode::Keyword,
                unread: decl.semantic.is_some() && mode == Mode::Keyword,
                lexicons,
            })
            .collect(),
    };
    Ok(Call { columns, options, text })
}

const FUNCTIONS: [&str; 4] = ["search", "search_score", "search_highlight", "search_snippet"];

/// `sql` with its search calls written as the functions `search::eval`
/// answers; `None` for a statement with none.
pub fn rewrite_query(database: &Database, sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"search") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    // (function, the token of its name, its arguments, the token past it)
    let mut calls: Vec<(usize, usize, Vec<std::ops::Range<usize>>, usize)> = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let function = match toks[i] {
            Tok::Word { text, quoted: false } if punct(i + 1, '(') && !(i > 0 && punct(i - 1, '.')) => {
                FUNCTIONS.iter().position(|f| text.eq_ignore_ascii_case(f))
            }
            _ => None,
        };
        let Some(function) = function else {
            i += 1;
            continue;
        };
        let Some((args, past)) = arguments(&toks, i + 1) else {
            i += 1;
            continue;
        };
        calls.push((function, i, args, past));
        i = past;
    }
    if calls.is_empty() {
        return None;
    }
    if !super::enabled() {
        return None;
    }
    let refs = lock_set::relation_references(sql);
    let mut relations: Vec<String> = refs.iter().map(|r| crate::core::sql_scan::bare_name(&r.name)).collect();
    // Each relation by the name its columns go by.
    let labels: Vec<(String, String)> = refs
        .iter()
        .zip(&relations)
        .map(|(r, name)| (lock_set::label_of(&toks, spans.partition_point(|s| s.start < r.span.end), name), name.clone()))
        .collect();
    let several = relations.len() > 1;
    let alone = |at: usize, past: usize| !several && is_only_condition(&toks, &(at..past));
    relations.dedup();
    // A statement that names no table with a search column is not this
    // module's: `search` is then whatever else defines it.
    let searchable = relations.iter().any(|r| {
        database.schema_view(r).is_some_and(|view| {
            let schema = view.schema();
            schema.generated.iter().any(|g| !g.is_deleted && super::is_own_companion(&g.column, &g.expression))
        })
    });
    if !searchable {
        return None;
    }
    let searches: Vec<&(usize, usize, Vec<std::ops::Range<usize>>, usize)> = calls.iter().filter(|c| c.0 == 0).collect();
    // The call the argument-less functions speak of: the statement's one.
    let the_call: Result<Call, String> = match searches.as_slice() {
        [one] => read_call(database, sql, &toks, &spans, &relations, &labels, alone(one.1, one.3), &one.2),
        [] => Err("there is no search(...) in the statement for this function to speak of".to_string()),
        _ => Err("a statement with more than one search(...) cannot use search_score(), search_highlight() or search_snippet()".to_string()),
    };
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for (function, at, args, past) in &calls {
        let range = spans[*at].start..spans[*past - 1].end;
        let written = |arg: &std::ops::Range<usize>| text_between(sql, &spans, arg).to_string();
        let replacement = match function {
            0 => {
                let call = if searches.len() == 1 { the_call.as_ref().map(|c| c.row_arguments()).map_err(Clone::clone) } else {
                    read_call(database, sql, &toks, &spans, &relations, &labels, alone(*at, *past), args).map(|c| c.row_arguments())
                };
                match call {
                    Ok(arguments) => format!("({}({arguments}) = TRUE)", super::MATCH_FUNCTION),
                    Err(message) => format!("({} = TRUE)", raising(super::MATCH_FUNCTION, &message)),
                }
            }
            1 => match (&the_call, args.is_empty()) {
                (Ok(call), true) => format!("{}({})", super::SCORE_FUNCTION, call.row_arguments()),
                (Ok(_), false) => raising(super::SCORE_FUNCTION, "search_score() takes no argument: it is the score of the statement's search(...)"),
                (Err(message), _) => raising(super::SCORE_FUNCTION, &format!("search_score: {message}")),
            },
            2 | 3 => {
                let (name, own, internal) = if *function == 2 {
                    ("search_highlight", 1, super::HIGHLIGHT_FUNCTION)
                } else {
                    ("search_snippet", 2, super::SNIPPET_FUNCTION)
                };
                let quote = crate::core::value_codec::quote_sql;
                let shape_ok = !args.is_empty() && (args.len() == 1 || (own == 2 && args.len() == 2) || args.len() == own + 2);
                match &the_call {
                    Err(message) => raising(internal, &format!("{name}: {message}")),
                    Ok(_) if !shape_ok => raising(
                        internal,
                        &if own == 1 {
                            "search_highlight takes a column, or a column and the texts to put before and after a found word".to_string()
                        } else {
                            "search_snippet takes a column, optionally the number of words, and optionally the texts to put before and after a found word".to_string()
                        },
                    ),
                    Ok(call) => match call.place(&written(&args[0])) {
                        None => raising(internal, &format!("{name}: {} is not a column of the statement's search(...)", written(&args[0]))),
                        Some(place) => {
                            let (start, stop) = if args.len() == own + 2 {
                                (written(&args[own]), written(&args[own + 1]))
                            } else {
                                (quote(DEFAULT_START), quote(DEFAULT_STOP))
                            };
                            let words = if own == 2 {
                                format!("{}, ", if args.len() >= 2 { written(&args[1]) } else { DEFAULT_SNIPPET_WORDS.to_string() })
                            } else {
                                String::new()
                            };
                            format!("{internal}({}, '{place}', {}, {words}{start}, {stop})", call.head(), written(&args[0]))
                        }
                    },
                }
            }
            _ => unreachable!(),
        };
        edits.push((range, replacement));
    }
    let mut out = sql.to_string();
    for (range, replacement) in edits.into_iter().rev() {
        out.replace_range(range, &replacement);
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// A rewritten search among a statement's conditions
// ---------------------------------------------------------------------------

/// The conditions `range` of a statement's tokens joins with `AND` outside
/// their own parentheses, each without the parentheses around it. A range
/// that is an `OR` is one condition.
fn conjuncts(toks: &[Tok<'_>], range: std::ops::Range<usize>, out: &mut Vec<std::ops::Range<usize>>) {
    crate::core::stack_limit::must();
    let mut range = range;
    while range.len() > 1 && toks[range.start] == Tok::Punct('(') && lock_set::past_parens(toks, range.start) == range.end {
        range = range.start + 1..range.end - 1;
    }
    if range.is_empty() {
        return;
    }
    let (mut depth, mut cases, mut betweens) = (0usize, 0usize, 0usize);
    let mut splits: Vec<usize> = Vec::new();
    for i in range.clone() {
        match &toks[i] {
            Tok::Punct('(') | Tok::Punct('[') => depth += 1,
            Tok::Punct(')') | Tok::Punct(']') => depth = depth.saturating_sub(1),
            t if depth == 0 => {
                if lock_set::is_kw(t, "CASE") {
                    cases += 1;
                } else if lock_set::is_kw(t, "END") {
                    cases = cases.saturating_sub(1);
                } else if cases > 0 {
                    continue;
                } else if lock_set::is_kw(t, "OR") {
                    out.push(range);
                    return;
                } else if lock_set::is_kw(t, "BETWEEN") {
                    betweens += 1;
                } else if lock_set::is_kw(t, "AND") {
                    // `x BETWEEN a AND b`: the `AND` is the `BETWEEN`'s.
                    if betweens > 0 {
                        betweens -= 1;
                    } else {
                        splits.push(i);
                    }
                }
            }
            _ => {}
        }
    }
    if splits.is_empty() {
        out.push(range);
        return;
    }
    let mut start = range.start;
    for at in splits.into_iter().chain([range.end]) {
        conjuncts(toks, start..at, out);
        start = at + 1;
    }
}

/// Whether `condition` is one `search(...)` call as [`rewrite_query`]
/// writes it: `__rdb_search_match(…) = TRUE`. The call's name is its first
/// token.
fn is_search(toks: &[Tok<'_>], condition: &std::ops::Range<usize>) -> bool {
    let at = condition.start;
    if !lock_set::is_kw(&toks[at], super::MATCH_FUNCTION) || toks.get(at + 1) != Some(&Tok::Punct('(')) {
        return false;
    }
    let past = lock_set::past_parens(toks, at + 1);
    past + 2 == condition.end && toks[past] == Tok::Punct('=') && lock_set::is_kw(&toks[past + 1], "TRUE")
}

/// `where_clause` with each search lifted for the expression evaluator
/// (`predicate_rewrite::LIFTED_OPEN`), which the executor holds compared
/// with `1`, as [`rewrite_query`] writes it: `__rdb_search_match(…) = TRUE`.
/// Another lifted operand becomes a `NULL`, a value like any other here.
fn searches_written_back(where_clause: &str) -> std::borrow::Cow<'_, str> {
    use crate::core::tokenizer::predicate_rewrite::{LIFTED_OPEN, read_lifted};
    let bytes = where_clause.as_bytes();
    if !bytes.contains(&LIFTED_OPEN) {
        return std::borrow::Cow::Borrowed(where_clause);
    }
    let mut out = String::with_capacity(where_clause.len());
    let (mut copied, mut at) = (0, 0);
    while at < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, at) {
            at = end.max(at + 1);
            continue;
        }
        let Some((text, end)) = read_lifted(where_clause, at) else {
            at += 1;
            continue;
        };
        out.push_str(&where_clause[copied..at]);
        (copied, at) = (end, end);
        let (toks, _) = lock_set::tokens_spanned(&text);
        let call = toks.len() > 2
            && lock_set::is_kw(&toks[0], super::MATCH_FUNCTION)
            && toks[1] == Tok::Punct('(')
            && lock_set::past_parens(&toks, 1) == toks.len();
        if !call {
            out.push_str("NULL");
            continue;
        }
        out.push_str(&text);
        let one = where_clause[end..].trim_start().strip_prefix('=').and_then(|rest| rest.trim_start().strip_prefix('1'));
        if let Some(rest) = one.filter(|rest| !rest.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))) {
            out.push_str(" = TRUE");
            copied = where_clause.len() - rest.len();
            at = copied;
        }
    }
    out.push_str(&where_clause[copied.min(where_clause.len())..]);
    std::borrow::Cow::Owned(out)
}

/// Whether a `WHERE` clause, as it is written or as the executor holds it,
/// keeps only rows one search finds, the search being one of the conditions
/// it joins with `AND`: `Some(true)` when it is the only one, `Some(false)`
/// with others beside it. The guard the rewriter puts beside a search of one
/// nullable column drops no row the search finds, and is no condition.
pub fn search_condition(where_clause: &str) -> Option<bool> {
    let clause = searches_written_back(where_clause);
    let (toks, spans) = lock_set::tokens_spanned(&clause);
    let mut conditions = Vec::new();
    conjuncts(&toks, 0..toks.len(), &mut conditions);
    let mut searches = conditions.iter().filter(|c| is_search(&toks, c));
    let search = searches.next()?;
    let guarded = match searches.next() {
        None => only_column(&clause, &toks, &spans, search.start),
        Some(_) => None,
    };
    let guard = |c: &std::ops::Range<usize>| match (&toks[c.clone()], &guarded) {
        ([Tok::Word { text, quoted }, Tok::Punct('='), Tok::Other], Some(column)) => {
            &clause[spans[c.end - 1].clone()] == "0"
                && crate::core::rql::nullable::is_flag_name_of(&lock_set::word_text(text, *quoted), column)
        }
        _ => false,
    };
    Some(conditions.iter().filter(|&c| !guard(c)).count() == 1)
}

/// The column the search whose name is the token `at` reads, when it is one.
fn only_column(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], at: usize) -> Option<String> {
    let (args, _) = arguments(toks, at + 1)?;
    let options = Options::decode(&unquoted_literal(text_between(sql, spans, args.first()?))?)?;
    if options.columns.len() != 1 {
        return None;
    }
    match toks[args.get(2)?.clone()].last()? {
        Tok::Word { text, quoted } => Some(lock_set::word_text(text, *quoted)),
        _ => None,
    }
}

/// What [`held_conditions`] says of a query's `WHERE`.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct HeldConditions {
    /// The searches it makes every row meet, over the table's own columns
    /// under its own name: the condition a read of the table may be held to
    /// ahead of the rest. `None` when it has none.
    pub search: Option<String>,
    /// Whether every other condition is a comparison of the table's plain
    /// columns with constants ([`plain_condition`]).
    pub plain: bool,
}

/// The conditions `range` (tokens of `sql`, a query's `WHERE`) for a table
/// held to row-level security: `label` is the name its columns go by in the
/// query, `alone` whether the query reads nothing beside it, `schema` the
/// table's.
///
/// A search is taken only when it is, argument by argument, what
/// [`rewrite_query`] writes for this table: the options and the text
/// literals, each column a `search_text` one followed by its own companions.
/// Such a call reads the row and says yes or no; it raises nothing that
/// depends on it, so it may be asked of a row before the policy has been.
pub(crate) fn held_conditions(
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    range: std::ops::Range<usize>,
    label: &str,
    alone: bool,
    schema: &crate::core::row::schema::TableSchema,
) -> HeldConditions {
    let decls = super::declared(&schema.fields, &schema.generated);
    let mut conditions = Vec::new();
    conjuncts(toks, range, &mut conditions);
    let mut searches: Vec<String> = Vec::new();
    let mut plain = true;
    for condition in &conditions {
        if is_search(toks, condition)
            && let Some(call) = own_search(sql, toks, spans, condition.start, label, alone, &decls, &schema.name)
        {
            searches.push(call);
        } else {
            plain = plain && plain_condition(sql, toks, spans, condition.clone(), label, &schema.fields);
        }
    }
    HeldConditions { search: (!searches.is_empty()).then(|| searches.join(" AND ")), plain }
}

/// The search whose name is the token `at`, over the table `table` whose
/// search columns are `decls`, written under the table's own name and with
/// no bound on the rows its meaning side proposes: other conditions choose
/// among them. Its options are as [`unmeasured`] writes them. `None` when it
/// is anything but what [`rewrite_query`] writes.
#[allow(clippy::too_many_arguments)]
fn own_search(
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    at: usize,
    label: &str,
    alone: bool,
    decls: &[Decl],
    table: &str,
) -> Option<String> {
    let (args, _) = arguments(toks, at + 1)?;
    let written = |arg: &std::ops::Range<usize>| text_between(sql, spans, arg);
    let literal = |arg: &std::ops::Range<usize>| if arg.len() == 1 { unquoted_literal(written(arg)) } else { None };
    let mut options = Options::decode(&literal(args.first()?)?)?;
    let text = args.get(1)?;
    if literal(text).is_none() && !(text.len() == 1 && lock_set::is_kw(&toks[text.start], "NULL")) {
        return None;
    }
    // `column` or `label.column`, by its name.
    let column = |arg: &std::ops::Range<usize>| own_column(toks, arg.clone(), label, alone);
    let mut out = String::new();
    let mut at = 2;
    for of in &options.columns {
        let name = column(args.get(at)?)?;
        let decl = decls.iter().find(|d| d.column.eq_ignore_ascii_case(&name))?;
        let mut companions = vec![decl.terms_column()];
        if of.semantic {
            companions.push(decl.vector_column()?);
        }
        out.push_str(&format!(", {}.{}", ident(table), ident(&decl.column)));
        for (i, companion) in companions.iter().enumerate() {
            if !column(args.get(at + 1 + i)?)?.eq_ignore_ascii_case(companion) {
                return None;
            }
            out.push_str(&format!(", {}.{}", ident(table), ident(companion)));
        }
        at += 1 + companions.len();
    }
    if at != args.len() || options.columns.is_empty() {
        return None;
    }
    options.neighbours = 0;
    options.measured = false;
    Some(format!(
        "({}({}, {}{out}) = TRUE)",
        super::MATCH_FUNCTION,
        crate::core::value_codec::quote_sql(&options.encode()),
        written(text)
    ))
}

/// The name of the column the tokens `range` are, bare or under `label`. A
/// bare one only when the query reads one table: beside another the name
/// may be the other's.
fn own_column(toks: &[Tok<'_>], range: std::ops::Range<usize>, label: &str, alone: bool) -> Option<String> {
    match &toks[range] {
        [Tok::Word { text, quoted }] if alone => Some(lock_set::word_text(text, *quoted)),
        [Tok::Word { text: q, quoted: q_quoted }, Tok::Punct('.'), Tok::Word { text, quoted }]
            if lock_set::column_key(q, *q_quoted) == label =>
        {
            Some(lock_set::word_text(text, *quoted))
        }
        _ => None,
    }
}

/// Whether the condition `range` is made of comparisons of plain columns of
/// one table (`fields`, under `label`) with constants, under `AND`, `OR` and
/// `NOT`: `=`, `<>`, `<` and the like, `IS [NOT] NULL|TRUE|FALSE`,
/// `[NOT] IN (constants)` and `[NOT] BETWEEN`.
///
/// What such a condition says of a row reaches nobody but by keeping or
/// leaving out the row: it calls nothing, and no value a row can hold makes
/// it raise. So it may be asked of a row a policy hides, beside the policy.
/// Anything else (a call, a cast, arithmetic, a pattern, a subquery, a
/// parameter) is not of this shape, and is asked only of the rows the
/// policy has let through.
fn plain_condition(
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    range: std::ops::Range<usize>,
    label: &str,
    fields: &[crate::core::row::schema::SchemaField],
) -> bool {
    struct Reader<'a> {
        sql: &'a str,
        toks: &'a [Tok<'a>],
        spans: &'a [std::ops::Range<usize>],
        end: usize,
        label: &'a str,
        fields: &'a [crate::core::row::schema::SchemaField],
    }
    impl Reader<'_> {
        fn kw(&self, at: usize, word: &str) -> bool {
            at < self.end && lock_set::is_kw(&self.toks[at], word)
        }
        fn punct(&self, at: usize, c: char) -> bool {
            at < self.end && self.toks[at] == Tok::Punct(c)
        }
        // Each reads from `at` and answers the token past what it read.
        fn or(&self, at: usize) -> Option<usize> {
            let mut at = self.and(at)?;
            while self.kw(at, "OR") {
                at = self.and(at + 1)?;
            }
            Some(at)
        }
        fn and(&self, at: usize) -> Option<usize> {
            let mut at = self.one(at)?;
            while self.kw(at, "AND") {
                at = self.one(at + 1)?;
            }
            Some(at)
        }
        fn one(&self, at: usize) -> Option<usize> {
            crate::core::stack_limit::must();
            if self.kw(at, "NOT") {
                return self.one(at + 1);
            }
            if self.punct(at, '(') {
                let past = self.or(at + 1)?;
                return self.punct(past, ')').then_some(past + 1);
            }
            if let Some(past) = self.constant(at) {
                return self.column(self.operator(past)?);
            }
            let at = self.column(at)?;
            if self.kw(at, "IS") {
                let at = if self.kw(at + 1, "NOT") { at + 2 } else { at + 1 };
                return ["NULL", "TRUE", "FALSE"].iter().any(|w| self.kw(at, w)).then_some(at + 1);
            }
            let at = if self.kw(at, "NOT") && (self.kw(at + 1, "IN") || self.kw(at + 1, "BETWEEN")) { at + 1 } else { at };
            if self.kw(at, "IN") {
                if !self.punct(at + 1, '(') {
                    return None;
                }
                let mut at = self.constant(at + 2)?;
                while self.punct(at, ',') {
                    at = self.constant(at + 1)?;
                }
                return self.punct(at, ')').then_some(at + 1);
            }
            if self.kw(at, "BETWEEN") {
                let at = self.constant(at + 1)?;
                return if self.kw(at, "AND") { self.constant(at + 1) } else { None };
            }
            self.constant(self.operator(at)?)
        }
        fn operator(&self, at: usize) -> Option<usize> {
            let mut past = at;
            let mut op = String::new();
            // As written: `< >` is no operator, and `<-` is another one's
            // beginning (or a minus: then the condition is not read).
            while past < self.end
                && past < at + 3
                && let Tok::Punct(c @ ('=' | '<' | '>' | '!' | '~' | '@' | '#' | '%' | '^' | '&' | '|' | '?' | '*' | '/' | '+' | ':')) = self.toks[past]
                && (past == at || self.spans[past].start == self.spans[past - 1].end)
            {
                op.push(c);
                past += 1;
            }
            ["=", "<", ">", "<=", ">=", "<>", "!="].contains(&op.as_str()).then_some(past)
        }
        fn constant(&self, at: usize) -> Option<usize> {
            let at = if self.punct(at, '-') { at + 1 } else { at };
            if at >= self.end {
                return None;
            }
            match &self.toks[at] {
                Tok::Other => {
                    let text = self.sql.get(self.spans[at].clone())?;
                    let quoted = text.len() >= 2 && text.starts_with('\'') && text.ends_with('\'');
                    let number = text.starts_with(|c: char| c.is_ascii_digit()) && text.bytes().all(|b| b.is_ascii_digit() || b == b'.');
                    (quoted || number).then_some(at + 1)
                }
                t => ["TRUE", "FALSE", "NULL"].iter().any(|w| lock_set::is_kw(t, w)).then_some(at + 1),
            }
        }
        fn column(&self, at: usize) -> Option<usize> {
            use crate::core::db_type::DbType;
            let past = if self.punct(at + 1, '.') { at + 3 } else { at + 1 };
            if past > self.end || self.punct(past, '.') || self.punct(past, '(') {
                return None;
            }
            let name = own_column(self.toks, at..past, self.label, true)?;
            let field = self.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&name))?;
            let scalar = matches!(
                field.db_type,
                DbType::I8
                    | DbType::I16
                    | DbType::I32
                    | DbType::I64
                    | DbType::I128
                    | DbType::U8
                    | DbType::U16
                    | DbType::U32
                    | DbType::U64
                    | DbType::U128
                    | DbType::F32
                    | DbType::F64
                    | DbType::DECIMAL
                    | DbType::BOOL
                    | DbType::UUID
                    | DbType::STRING
                    | DbType::DATE
                    | DbType::TIME
                    | DbType::DATETIME
            );
            (scalar && !crate::core::rql::nullable::is_hidden(&field.name)).then_some(past)
        }
    }
    let end = range.end;
    Reader { sql, toks, spans, end, label, fields }.or(range.start) == Some(end)
}

/// The companions of `search_text` columns a statement names, as written,
/// in its text `before` a derived table and `after` it.
pub(crate) fn named_companions(before: &str, after: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for part in [before, after] {
        if !contains_ignore_ascii_case(part, b"__st") && !contains_ignore_ascii_case(part, b"__sv") {
            continue;
        }
        for t in lock_set::tokens_spanned(part).0 {
            if let Tok::Word { text, quoted } = t {
                let name = lock_set::word_text(text, quoted);
                if super::is_companion(&name) && !out.contains(&name) {
                    out.push(name);
                }
            }
        }
    }
    out
}

/// `body` (one of a statement's derived tables) with those of `companions`
/// its rows can carry added to its select list, for the search the statement
/// makes over them: a derived table's rows are its visible columns, and a
/// search reads each column's lexemes and vector beside it. `None` when it
/// can carry none: it is not the rows of one relation that has them, or
/// does not give the column under its own name.
pub(crate) fn carrying(body: &str, companions: &[String], database: &Database) -> Option<String> {
    let (list_end, additions) = carried(body, companions, database)?;
    let list = format!("{}, {} ", body[..list_end].trim_end(), additions.join(", "));
    Some(format!("{list}{}", &body[list_end..]))
}

/// Where the select list of `body` ends, and what [`carrying`] adds there.
fn carried(body: &str, companions: &[String], database: &Database) -> Option<(usize, Vec<String>)> {
    crate::core::stack_limit::must();
    let (toks, spans) = lock_set::tokens_spanned(body);
    if companions.is_empty() || !lock_set::is_kw(toks.first()?, "SELECT") {
        return None;
    }
    let whole = 0..toks.len();
    // One relation's own rows: nothing that joins, groups or combines them.
    const OTHER: [&str; 10] = ["JOIN", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT", "DISTINCT", "INTO", "WINDOW", "TABLESAMPLE"];
    if lock_set::find_at_depth(&toks, whole.clone(), |i| {
        // `x IS DISTINCT FROM y` is a condition.
        OTHER.iter().any(|w| lock_set::is_kw(&toks[i], w)) && !(i > 0 && (lock_set::is_kw(&toks[i - 1], "IS") || lock_set::is_kw(&toks[i - 1], "NOT")))
    })
    .is_some()
    {
        return None;
    }
    let from = lock_set::find_at_depth(&toks, whole.clone(), |i| lock_set::is_kw(&toks[i], "FROM") && !lock_set::is_kw(&toks[i - 1], "DISTINCT"))?;
    // The relation: a name, or a query of its own.
    let inner: Option<&str>;
    let relation: Option<String>;
    let next = if toks.get(from + 1) == Some(&Tok::Punct('(')) {
        let past = lock_set::past_parens(&toks, from + 1);
        inner = Some(body.get(spans.get(from + 1)?.end..spans.get(past.checked_sub(1)?)?.start)?);
        relation = None;
        past
    } else {
        let (_, _, next) = lock_set::relation_span_at(&toks, from + 1)?;
        inner = None;
        // Its last word, folded as the statement's other names are.
        relation = match toks.get(next - 1) {
            Some(Tok::Word { text, quoted }) => Some(lock_set::column_key(text, *quoted)),
            _ => return None,
        };
        next
    };
    let label = match &relation {
        Some(name) => lock_set::label_of(&toks, next, name),
        None => lock_set::label_of(&toks, next, ""),
    };
    // Past the alias, the query's end or the word of a clause.
    let aliased = {
        let named = |t: Option<&Tok<'_>>| matches!(t, Some(Tok::Word { text, quoted }) if lock_set::column_key(text, *quoted) == label);
        if toks.get(next).is_some_and(|t| lock_set::is_kw(t, "AS")) {
            next + 2
        } else if named(toks.get(next)) {
            next + 1
        } else {
            next
        }
    };
    const CLAUSES: [&str; 6] = ["WHERE", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
    if label.is_empty() || toks.get(aliased).is_some_and(|t| !CLAUSES.iter().any(|w| lock_set::is_kw(t, w))) {
        return None;
    }
    // The items of the select list.
    let mut items: Vec<std::ops::Range<usize>> = Vec::new();
    let (mut depth, mut start) = (0usize, 1usize);
    for i in 1..from {
        match toks[i] {
            Tok::Punct('(') | Tok::Punct('[') => depth += 1,
            Tok::Punct(')') | Tok::Punct(']') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 => {
                items.push(start..i);
                start = i + 1;
            }
            _ => {}
        }
    }
    items.push(start..from);
    let under = |t: &Tok<'_>| matches!(t, Tok::Word { text, quoted } if lock_set::column_key(text, *quoted) == label);
    let starred = items.iter().any(|item| match &toks[item.clone()] {
        [Tok::Punct('*')] => true,
        [q, Tok::Punct('.'), Tok::Punct('*')] => under(q),
        _ => false,
    });
    // The name an item gives a column under: its own, or what `AS` says.
    let gives = |item: &std::ops::Range<usize>, name: &str| {
        let is = |t: &Tok<'_>| matches!(t, Tok::Word { text, quoted } if lock_set::word_text(text, *quoted).eq_ignore_ascii_case(name));
        match &toks[item.clone()] {
            [t] => is(t),
            [q, Tok::Punct('.'), t] => under(q) && is(t),
            _ => false,
        }
    };
    let labelled = |name: &str| {
        items.iter().any(|item| {
            item.len() > 1
                && matches!(&toks[item.end - 1], Tok::Word { text, quoted } if lock_set::word_text(text, *quoted).eq_ignore_ascii_case(name))
        })
    };
    let mut additions = Vec::new();
    for companion in companions {
        let Some((base, kind)) = super::companion_of(companion) else { continue };
        if labelled(companion) || !(starred || items.iter().any(|item| gives(item, base))) {
            continue;
        }
        let held = match (&relation, inner) {
            (Some(relation), _) => database.schema_view(relation).and_then(|view| {
                view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(companion)).map(|f| f.name.clone())
            }),
            // A query that names it already, or can carry it.
            (None, Some(inner)) => (selects_as(inner, companion) || carried(inner, std::slice::from_ref(companion), database).is_some())
                .then(|| companion.clone()),
            _ => None,
        };
        let Some(name) = held else { continue };
        additions.push(companion_item(Some(&label), &name, kind));
    }
    (!additions.is_empty()).then(|| (spans[from].start, additions))
}

/// Whether the select list of `query` names an item `name` with `AS`.
fn selects_as(query: &str, name: &str) -> bool {
    let (toks, _) = lock_set::tokens_spanned(query);
    lock_set::find_at_depth(&toks, 1..toks.len(), |i| {
        lock_set::is_kw(&toks[i], "FROM")
            || (lock_set::is_kw(&toks[i - 1], "AS")
                && matches!(&toks[i], Tok::Word { text, quoted } if lock_set::word_text(text, *quoted).eq_ignore_ascii_case(name)))
    })
    .is_some_and(|i| !lock_set::is_kw(&toks[i], "FROM"))
}

/// The companion `name` as an item of a select list. A hidden column is not
/// one by its name, so it is read as a value and named as it was.
pub(crate) fn companion_item(label: Option<&str>, name: &str, kind: Kind) -> String {
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let of = label.map(|l| format!("{}.", quoted(l))).unwrap_or_default();
    let sql_type = match kind {
        Kind::Terms { .. } => "bytea",
        Kind::Vector(_) => "vector",
    };
    format!("CAST({of}{} AS {sql_type}) AS {}", quoted(name), quoted(name))
}

/// The functions a rewritten statement calls, each with its options first.
const CALLS: [&str; 4] = [super::MATCH_FUNCTION, super::SCORE_FUNCTION, super::HIGHLIGHT_FUNCTION, super::SNIPPET_FUNCTION];

/// Whether the token `at` is the options of one of [`CALLS`].
fn is_options(toks: &[Tok<'_>], at: usize) -> bool {
    at >= 2 && toks[at] == Tok::Other && toks[at - 1] == Tok::Punct('(') && CALLS.iter().any(|f| lock_set::is_kw(&toks[at - 2], f))
}

/// The options of every search call of `sql` (tokens `toks`) written so that
/// the scores leave the figures of the whole table out
/// (`Options::measured`): where each stands, and what is to stand there.
pub(crate) fn unmeasured(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Vec<(std::ops::Range<usize>, String)> {
    let mut out = Vec::new();
    for at in (0..toks.len()).filter(|&at| is_options(toks, at)) {
        let Some(mut options) = unquoted_literal(&sql[spans[at].clone()]).and_then(|o| Options::decode(&o)) else { continue };
        if options.measured {
            options.measured = false;
            out.push((spans[at].clone(), crate::core::value_codec::quote_sql(&options.encode())));
        }
    }
    out
}

/// `sql`, a rewritten statement that searches the partitioned table
/// `parent`, with each search's lexicons those of `partitions`: the parent
/// holds no row, so its own have no word, and a search asked with them
/// corrected no typing error and completed no word. A column whose lexicons
/// are not the parent's own is another table's, joined to it, and keeps them.
pub(crate) fn with_lexicons_of(database: &Database, sql: &str, parent: &str, partitions: &[&str]) -> Option<String> {
    if !sql.contains(super::MATCH_FUNCTION) && !sql.contains(super::SCORE_FUNCTION) {
        return None;
    }
    let decls = {
        let view = database.schema_view(parent)?;
        let schema = view.schema();
        super::declared(&schema.fields, &schema.generated)
    };
    if decls.is_empty() {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    // Each options literal of a search of the parent, as it was and as it is.
    let mut renamed: Vec<(String, String)> = Vec::new();
    for at in 0..toks.len() {
        if !(lock_set::is_kw(&toks[at], super::MATCH_FUNCTION) || lock_set::is_kw(&toks[at], super::SCORE_FUNCTION)) || toks.get(at + 1) != Some(&Tok::Punct('(')) {
            continue;
        }
        let Some((args, _)) = arguments(&toks, at + 1) else { continue };
        let Some(first) = args.first() else { continue };
        let was = text_between(sql, &spans, first);
        if renamed.iter().any(|(w, _)| w == was) {
            continue;
        }
        let Some(mut options) = unquoted_literal(was).and_then(|o| Options::decode(&o)) else { continue };
        let mut i = 2;
        for column in &mut options.columns {
            let name = args.get(i).and_then(|arg| match &toks[arg.end - 1] {
                Tok::Word { text, quoted } => Some(lock_set::word_text(text, *quoted)),
                _ => None,
            });
            if let Some(decl) = name.and_then(|name| decls.iter().find(|d| d.column.eq_ignore_ascii_case(&name)))
                && (column.lexicons.is_empty() || resolve(database, &[parent.to_string()], &decl.column).is_some_and(|(_, own)| own == column.lexicons))
            {
                column.lexicons = partitions
                    .iter()
                    .filter_map(|p| resolve(database, &[p.to_string()], &decl.column))
                    .flat_map(|(_, ids)| ids)
                    .collect();
            }
            i += if column.semantic { 3 } else { 2 };
        }
        let is = crate::core::value_codec::quote_sql(&options.encode());
        if is != was {
            renamed.push((was.to_string(), is));
        }
    }
    if renamed.is_empty() {
        return None;
    }
    // By token, so a text the statement searches for is never taken for one.
    let mut out = sql.to_string();
    for at in (0..toks.len()).rev() {
        if is_options(&toks, at)
            && let Some((_, is)) = renamed.iter().find(|(was, _)| *was == sql[spans[at].clone()])
        {
            out.replace_range(spans[at].clone(), is);
        }
    }
    Some(out)
}

/// A line of a plan with each search call as it is written: the engine's
/// `__rdb_search_match('<options>', '<text>', title, __st_title, …) = TRUE`
/// as `search(title, …, '<text>')` with the options that are not the
/// defaults, and `__rdb_search_score(…)` as `search_score()`.
pub fn display(text: &str) -> String {
    const MATCH: &str = "__rdb_search_match(";
    const SCORE: &str = "__rdb_search_score(";
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let (at, name) = match (rest.find(MATCH), rest.find(SCORE)) {
            (Some(m), Some(s)) if m < s => (m, MATCH),
            (Some(m), None) => (m, MATCH),
            (_, Some(s)) => (s, SCORE),
            (None, None) => break,
        };
        let Some(args) = call_arguments(&rest[at + name.len()..]) else { break };
        out.push_str(&rest[..at]);
        let mut after = &rest[at + name.len() + args.1..];
        if name == SCORE {
            out.push_str("search_score()");
        } else {
            out.push_str(&written_search(&args.0));
            after = after.strip_prefix(" = TRUE").unwrap_or(after);
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

/// The arguments of a call whose text starts after its `(`, split at the
/// commas outside quotes and brackets, and how far its `)` is.
fn call_arguments(text: &str) -> Option<(Vec<&str>, usize)> {
    let bytes = text.as_bytes();
    let (mut depth, mut quote, mut start) = (0usize, None::<u8>, 0usize);
    let mut args = Vec::new();
    for (at, &b) in bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(b),
                b'(' | b'[' => depth += 1,
                b')' if depth == 0 => {
                    args.push(text[start..at].trim());
                    return Some((args, at + 1));
                }
                b')' | b']' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    args.push(text[start..at].trim());
                    start = at + 1;
                }
                _ => {}
            },
        }
    }
    None
}

fn written_search(args: &[&str]) -> String {
    let hidden = |name: &str| {
        let last = name.rsplit('.').next().unwrap_or(name).trim_matches('"');
        ["__st_", "__sts_", "__sv_", "__svi_"].iter().any(|p| last.starts_with(p))
    };
    let mut parts: Vec<String> = args.iter().skip(2).filter(|a| !hidden(a)).map(|a| a.to_string()).collect();
    parts.push(args.get(1).copied().unwrap_or("''").to_string());
    if let Some(options) = args.first().and_then(|o| unquoted_literal(o)).and_then(|o| Options::decode(&o)) {
        let unread = options.columns.iter().any(|c| c.unread);
        match options.mode {
            Mode::Keyword if unread => parts.push("mode => 'keyword'".to_string()),
            Mode::Semantic => parts.push("mode => 'semantic'".to_string()),
            _ => {}
        }
        if !options.all {
            parts.push("match => 'any'".to_string());
        }
        if !options.typos {
            parts.push("typos => false".to_string());
        }
        if !options.prefix {
            parts.push("prefix => false".to_string());
        }
        if options.mode == Mode::Hybrid && (options.ratio - 0.5).abs() > f32::EPSILON {
            parts.push(format!("ratio => {}", options.ratio));
        }
    }
    format!("search({})", parts.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_shows_the_search_as_written() {
        assert_eq!(
            display("((__rdb_search_match('k|1|1|1|0.5|100|e:-:11', 'dark, kni(gth', title, __st_title, p.body, p.__st_body) = TRUE) AND kind = 2)"),
            "((search(title, p.body, 'dark, kni(gth')) AND kind = 2)"
        );
        assert_eq!(display("__rdb_search_score('k|1|1|1|0.5|100|e:-:11', 'x', body, __st_body) DESC, id"), "search_score() DESC, id");
        assert_eq!(
            display("__rdb_search_match('k|0|0|1|0.5|100|e:v:11', 'x', body, __st_body) = TRUE"),
            "search(body, 'x', mode => 'keyword', match => 'any', typos => false)"
        );
        assert_eq!(display("id = 5"), "id = 5");
        assert_eq!(display("__rdb_search_match('k|1"), "__rdb_search_match('k|1");
    }

    #[test]
    fn the_type_is_written_as_its_word() {
        let ddl = |sql: &str| rewrite_ddl(sql).expect("a search_text statement");
        assert_eq!(
            ddl("CREATE TABLE p (id bigint PRIMARY KEY, title search_text, body search_text('english', semantic))").unwrap(),
            "CREATE TABLE p (id bigint PRIMARY KEY, title rdb_search_e, body rdb_search_eb)"
        );
        assert_eq!(
            ddl("CREATE TABLE p (id int primary key, n search_text('simple', semantic, embed => 'immediate') NOT NULL)").unwrap(),
            "CREATE TABLE p (id int primary key, n rdb_search_si NOT NULL)"
        );
        assert_eq!(ddl("ALTER TABLE p ALTER COLUMN t SET SEARCH ('simple')").unwrap(), "ALTER TABLE p ALTER COLUMN t TYPE rdb_search_s");
        assert_eq!(ddl("ALTER TABLE p ALTER COLUMN t SET SEARCH").unwrap(), "ALTER TABLE p ALTER COLUMN t TYPE rdb_search_e");
        assert!(ddl("CREATE TABLE p (t search_text('klingon'))").is_err());
        assert!(ddl("CREATE TABLE p (t search_text(embed => 'immediate'))").is_err());
        // Not the type: a column of that name in a query, a quoted name.
        assert!(rewrite_ddl("SELECT search_text FROM t").is_none());
        assert!(rewrite_ddl("CREATE TABLE p (\"search_text\" int)").is_none());
    }

    #[test]
    fn a_create_names_its_search_columns() {
        let decls = declared_in_create("CREATE TABLE p (id bigint PRIMARY KEY, \"Title\" rdb_search_e, body rdb_search_eb NOT NULL, n int)");
        assert_eq!(
            decls,
            vec![
                Decl { column: "Title".to_string(), simple: false, semantic: None },
                Decl { column: "body".to_string(), simple: false, semantic: Some(Embed::Later) },
            ]
        );
    }

    #[test]
    fn index_statements_name_the_column() {
        let decl = Decl { column: "body".to_string(), simple: true, semantic: Some(Embed::Later) };
        assert_eq!(
            index_statements("p", &[decl]),
            vec![
                "CREATE INDEX IF NOT EXISTS rdb_search_p_body ON p USING gin (to_tsvector('simple', body))".to_string(),
                "CREATE INDEX IF NOT EXISTS rdb_searchv_p_body ON p USING hnsw (__sv_body vector_cosine_ops)".to_string(),
            ]
        );
    }

    #[test]
    fn alter_makes_and_unmakes() {
        let none = |_: &str| None;
        let out = alter_statements("ALTER TABLE p ADD COLUMN notes rdb_search_e NOT NULL DEFAULT ''", &none).unwrap().unwrap();
        assert_eq!(out[0], "ALTER TABLE p ADD COLUMN notes text NOT NULL DEFAULT ''");
        assert_eq!(out[1], "ALTER TABLE p ADD COLUMN __st_notes bytea GENERATED ALWAYS AS (__rdb_search_terms(notes)) STORED");
        assert!(out[2].starts_with("CREATE INDEX IF NOT EXISTS rdb_search_p_notes"));
        let text = |_: &str| Some(TableFacts { columns: vec![("t".to_string(), true)], decls: Vec::new(), primary_key: true });
        let out = alter_statements("ALTER TABLE p ALTER COLUMN t TYPE rdb_search_s", &text).unwrap().unwrap();
        assert_eq!(out[0], "ALTER TABLE p ADD COLUMN __sts_t bytea GENERATED ALWAYS AS (__rdb_search_terms_simple(t)) STORED");
        let had = |_: &str| {
            Some(TableFacts {
                columns: vec![("t".to_string(), true)],
                decls: vec![Decl { column: "t".to_string(), simple: true, semantic: None }],
                primary_key: true,
            })
        };
        let out = alter_statements("ALTER TABLE p ALTER COLUMN t DROP SEARCH", &had).unwrap().unwrap();
        assert_eq!(out, vec!["DROP INDEX IF EXISTS rdb_search_p_t".to_string(), "ALTER TABLE p DROP COLUMN IF EXISTS __sts_t".to_string()]);
        assert!(alter_statements("ALTER TABLE p ADD COLUMN n int", &none).is_none());
    }

    const CALL: &str = "(__rdb_search_match('k|1|1|1|0.5|100|s:-:7', 'a OR b', body, __sts_body) = TRUE)";

    /// The search is a condition every row meets only where nothing but
    /// `AND` is between it and the clause.
    #[test]
    fn a_search_is_seen_among_the_conditions() {
        let with = |clause: &str| search_condition(&clause.replace("@s", CALL));
        assert_eq!(with("@s"), Some(true));
        assert_eq!(with("((@s))"), Some(true));
        assert_eq!(with("@s AND x = 1"), Some(false));
        assert_eq!(with("(x = 1 or y = 2) AND (z = 3 AND @s)"), Some(false));
        assert_eq!(with("x BETWEEN 1 AND 2 AND @s"), Some(false));
        assert_eq!(with("CASE WHEN x = 1 AND y = 2 THEN true END AND @s"), Some(false));
        assert_eq!(with("@s or x = 1"), None);
        assert_eq!(with("x = 1 AND (@s or y = 2)"), None);
        assert_eq!(with("NOT @s"), None);
        assert_eq!(with("NOT (x = 1 AND @s)"), None);
        assert_eq!(with("CASE WHEN @s THEN x = 1 ELSE true END"), None);
        assert_eq!(with("x = 1"), None);
        assert_eq!(search_condition(""), None);
    }

    /// The executor's clause holds the search lifted for the evaluator, and
    /// asks the same of it.
    #[test]
    fn a_search_is_seen_in_the_executors_clause() {
        use crate::core::tokenizer::predicate_rewrite::{LIFTED_OPEN, rewrite_scan_where};
        let schema: smallvec::SmallVec<[crate::core::row::schema::SchemaField; 20]> = table().fields.into_iter().collect();
        let held = |clause: &str| {
            let out = rewrite_scan_where(&clause.replace("@s", CALL), &schema).unwrap();
            assert_eq!(out.as_bytes().contains(&LIFTED_OPEN), clause.contains("@s"), "{out:?}");
            search_condition(&out)
        };
        assert_eq!(held("@s"), Some(true));
        assert_eq!(held("@s AND tenant_id = 1"), Some(false));
        assert_eq!(held("tenant_id = 2 AND @s"), Some(false));
        assert_eq!(held("@s AND tenant_id % 61 = 5"), Some(false));
        assert_eq!(held("(@s OR tenant_id = 1)"), None);
        assert_eq!(held("NOT @s"), None);
        assert_eq!(held("tenant_id = 1"), None);
        // The guard of the one column it reads is no condition; another's is.
        let with = |clause: &str| search_condition(&clause.replace("@s", CALL));
        assert_eq!(with("(__null_body = 0 AND @s)"), Some(true));
        assert_eq!(with("(__null_body = 0 AND @s) AND tenant_id = 0"), Some(false));
        assert_eq!(with("__null_tags = 0 AND @s"), Some(false));
        assert_eq!(with("__null_body = 1 AND @s"), Some(false));
    }

    fn table() -> crate::core::row::schema::TableSchema {
        use crate::core::db_type::DbType;
        use crate::core::row::schema::{SchemaField, TableSchema};
        let mut schema = TableSchema::new("docs".to_string(), false);
        for (i, (name, ty)) in [
            ("id", DbType::STRING),
            ("tenant_id", DbType::I32),
            ("body", DbType::STRING),
            ("tags", DbType::ARRAY),
            ("__sts_body", DbType::BYTEA),
            ("__svi_body", DbType::VECTOR),
        ]
        .into_iter()
        .enumerate()
        {
            let size = ty.get_size();
            schema.fields.push(SchemaField::new(name.to_string(), ty, size, 0, i as u64, false));
        }
        for (column, kind) in [("__sts_body", Kind::Terms { simple: true }), ("__svi_body", Kind::Vector(Embed::Now))] {
            schema.generated.push(crate::core::rql::generated::GeneratedColumn {
                column: column.to_string(),
                expression: super::super::companion_expression("body", kind),
                written: None,
                is_deleted: false,
            });
        }
        schema
    }

    fn held(clause: &str, label: &str, alone: bool) -> HeldConditions {
        let (toks, spans) = lock_set::tokens_spanned(clause);
        held_conditions(clause, &toks, &spans, 0..toks.len(), label, alone, &table())
    }

    /// Only the call the rewrite writes, over this table's own columns, is
    /// asked of a row ahead of its policy.
    #[test]
    fn a_search_is_held_only_as_it_is_written() {
        let own = held(CALL, "docs", true);
        assert_eq!(
            own.search.as_deref(),
            Some("(__rdb_search_match('K|1|1|1|0.5|0|s:-:7', 'a OR b', docs.body, docs.__sts_body) = TRUE)")
        );
        assert!(own.plain);
        assert!(held(CALL, "docs", false).search.is_none(), "a bare name beside another relation");
        let d = "__rdb_search_match('s|1|1|1|0.5|100|s:s:7', 'x', d.body, d.__sts_body, d.__svi_body) = TRUE";
        assert!(held(d, "d", false).search.is_some());
        assert!(held(d, "docs", false).search.is_none(), "another relation's");
        for other in [
            // An option string that is none, a text that is computed, a
            // column in a companion's place, one argument more, the parts
            // of another call.
            "__rdb_search_match('!no', 'x', body, __sts_body) = TRUE",
            "__rdb_search_match('k|1|1|1|0.5|100|s:-:7', f(id), body, __sts_body) = TRUE",
            "__rdb_search_match('k|1|1|1|0.5|100|s:-:7', $1, body, __sts_body) = TRUE",
            "__rdb_search_match('k|1|1|1|0.5|100|s:-:7', 'x', id, __sts_body) = TRUE",
            "__rdb_search_match('k|1|1|1|0.5|100|s:-:7', 'x', body, id) = TRUE",
            "__rdb_search_match('k|1|1|1|0.5|100|s:-:7', 'x', body, __sts_body, 1/tenant_id) = TRUE",
            "__rdb_search_match('s|1|1|1|0.5|100|s:s:7', 'x', body, __sts_body, tags) = TRUE",
            "__rdb_search_match('k|1|1|1|0.5|100|s:-:7', 'x', body, __sts_body) = f(id)",
        ] {
            let found = held(other, "docs", true);
            assert!(found.search.is_none() && !found.plain, "{other}");
        }
    }

    #[test]
    fn every_call_of_a_statement_is_unmeasured() {
        let sql = "SELECT __rdb_search_score('k|1|1|1|0.5|100|s:-:7', 'k|1', body, __sts_body), 'k|1|1|1|0.5|100|s:-:7' FROM docs WHERE \
                   __rdb_search_match('k|1|1|1|0.5|100|s:-:7', 'k|1', body, __sts_body) = TRUE";
        let (toks, spans) = lock_set::tokens_spanned(sql);
        let edits = unmeasured(sql, &toks, &spans);
        assert_eq!(edits.len(), 2);
        assert!(edits.iter().all(|(span, is)| sql[span.clone()] == *"'k|1|1|1|0.5|100|s:-:7'" && is == "'K|1|1|1|0.5|100|s:-:7'"), "{edits:?}");
    }

    #[test]
    fn plain_conditions_call_nothing() {
        let plain = |clause: &str| held(&format!("{CALL} AND {clause}"), "docs", true).plain;
        for clause in [
            "tenant_id = 2",
            "docs.tenant_id <> -2",
            "2 <= tenant_id",
            "(id = 'a' OR NOT id = 'b')",
            "id IN ('a', 'b') AND tenant_id NOT IN (1, 2)",
            "tenant_id BETWEEN 1 AND 3 AND id IS NOT NULL",
            "\"tenant_id\" = 1.5",
        ] {
            assert!(plain(clause), "{clause}");
        }
        for clause in [
            "1/(tenant_id-1) > 0",
            "leak(id)",
            "leak(id) = 1",
            "id::int = 1",
            "id = 'a'::text",
            "id LIKE 'a%'",
            "id ~ 'a'",
            "tenant_id = $1",
            "tenant_id = (SELECT 1)",
            "tenant_id IN (SELECT 1)",
            "tenant_id = id",
            "tags = '{a}'",
            "body @@ 'x'",
            "other.tenant_id = 1",
            "nosuch = 1",
            "__sts_body IS NULL",
            "tenant_id = 1 + 1",
            "tenant_id",
            "(tenant_id = 1 OR leak(id))",
            "id = E'a'",
        ] {
            assert!(!plain(clause), "{clause}");
        }
    }

    /// Mutation: the `FROM` list, the set operations or the rest of the
    /// `WHERE` not looked at.
    #[test]
    fn a_search_is_alone_only_over_one_table() {
        let alone = |sql: &str| {
            let (toks, _) = lock_set::tokens_spanned(sql);
            let at = toks.iter().position(|t| lock_set::is_kw(t, "search")).unwrap();
            is_only_condition(&toks, &(at..lock_set::past_parens(&toks, at + 1)))
        };
        for sql in [
            "SELECT id, a IS DISTINCT FROM b, c FROM t WHERE search(body, 'x')",
            "SELECT count(*) FROM t AS d WHERE ((search(d.body, 'x', mode => 'semantic')));",
            "SELECT id FROM t WHERE search(body, 'x') ORDER BY search_score() DESC, id LIMIT 5 OFFSET 2",
            "SELECT g, count(*) FROM t WHERE (search(body, 'x')) GROUP BY g",
            "SELECT id FROM t WHERE search(body, 'x') FOR UPDATE",
            "UPDATE t SET a = 1, b = 2 WHERE search(body, 'x') RETURNING id",
            "DELETE FROM t WHERE search(body, 'x')",
        ] {
            assert!(alone(sql), "{sql}");
        }
        for sql in [
            "SELECT id FROM t JOIN (SELECT 2 AS n) x ON x.n = t.n WHERE search(body, 'x')",
            "SELECT id FROM (SELECT 2 AS n) x JOIN t ON x.n = t.n AND search(body, 'x')",
            "SELECT id FROM t NATURAL JOIN (VALUES (2)) x(n) WHERE search(body, 'x')",
            "SELECT id FROM t, generate_series(2, 2) g WHERE search(body, 'x')",
            "SELECT id FROM (SELECT * FROM t) q WHERE search(body, 'x')",
            "SELECT id FROM t WHERE search(body, 'x') AND n = 2",
            "SELECT id FROM t WHERE n = 2 OR search(body, 'x')",
            "SELECT id FROM t WHERE NOT search(body, 'x')",
            "SELECT id FROM t WHERE search(body, 'x') INTERSECT SELECT 2",
            "SELECT n FROM t WHERE search(body, 'x') GROUP BY n HAVING n = 2",
            "SELECT q.id FROM (SELECT * FROM t WHERE search(body, 'x')) q WHERE q.n = 2",
            "WITH q AS (SELECT * FROM t WHERE search(body, 'x')) SELECT id FROM q WHERE n = 2",
            "SELECT 2 WHERE 2 IN (SELECT n FROM t WHERE search(body, 'x'))",
            "UPDATE t SET a = 1 FROM (SELECT 2 AS n) x WHERE search(body, 'x')",
            "DELETE FROM t USING (SELECT 2 AS n) x WHERE search(body, 'x')",
            "SELECT search(body, 'x') FROM t",
        ] {
            assert!(!alone(sql), "{sql}");
        }
    }

    #[test]
    fn a_derived_table_names_what_it_gives() {
        assert!(selects_as("SELECT id, CAST(a AS bytea) AS \"__sts_body\" FROM t", "__sts_body"));
        assert!(!selects_as("SELECT id FROM (SELECT 1 AS __sts_body) AS __sts_body", "__sts_body"));
        assert_eq!(
            companion_item(Some("d"), "__svi_body", Kind::Vector(Embed::Now)),
            "CAST(\"d\".\"__svi_body\" AS vector) AS \"__svi_body\""
        );
        assert_eq!(named_companions("SELECT f(__sts_a, 'x __sts_b'), \"__svi_c\" FROM t", " WHERE __sts_a = 1"), vec!["__sts_a".to_string(), "__svi_c".to_string()]);
    }
}

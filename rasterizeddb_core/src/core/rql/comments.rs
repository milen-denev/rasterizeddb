//! `COMMENT ON TABLE | VIEW | COLUMN … IS '…'`: stored, and read back by
//! `obj_description`, `col_description` and `pg_description`. They were
//! accepted and thrown away ("comments are not stored"), so a migration's
//! comment read back as NULL (n8n, Doctrine's table and column comments).
//!
//! The comments are rows of [`COMMENT_TABLE`], one per object, a NULL
//! comment deleting its row as PostgreSQL's does. A comment whose table or
//! column is gone is not read.
//!
//! The two functions are rewritten before the statement runs, as a `CASE`
//! over the stored comments' oids (`(oid, attnum)` for a column): there are
//! few, and the evaluator that answers a call has no database to read.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;

pub const COMMENT_TABLE: &str = "__rdb_comment";

const COMMENT_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_comment (\
     id TEXT NOT NULL, \
     tbl TEXT NOT NULL, \
     col TEXT, \
     body TEXT NOT NULL)";

/// One `COMMENT ON`, parsed: the object and the comment (`None` for `IS NULL`).
#[derive(Debug, Clone, PartialEq)]
pub struct Comment {
    pub table: String,
    pub column: Option<String>,
    pub body: Option<String>,
}

/// A stored comment.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub table: String,
    pub column: Option<String>,
    pub body: String,
}

/// `COMMENT ON TABLE | VIEW | MATERIALIZED VIEW | FOREIGN TABLE | COLUMN`;
/// `None` for any other statement, including a comment on another kind of
/// object (still accepted and not stored).
pub fn parse(sql: &str) -> Option<Result<Comment, String>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let mut words = Words { text, at: 0 };
    if !words.keyword("COMMENT") || !words.keyword("ON") {
        return None;
    }
    let column = if words.keyword("COLUMN") {
        true
    } else if words.keyword("TABLE") || words.keyword("VIEW") {
        false
    } else if (words.keyword("MATERIALIZED") || words.keyword("FOREIGN")) && (words.keyword("VIEW") || words.keyword("TABLE")) {
        false
    } else {
        return None;
    };
    let mut parts = vec![];
    loop {
        match words.identifier() {
            Some(name) => parts.push(name),
            None => return Some(Err("syntax error: COMMENT ON names no object".to_string())),
        }
        if !words.symbol('.') {
            break;
        }
    }
    if !words.keyword("IS") {
        return Some(Err("syntax error: COMMENT ON … needs IS".to_string()));
    }
    let body = if words.keyword("NULL") {
        None
    } else {
        match words.string() {
            Some(s) => Some(s),
            None => return Some(Err("syntax error: COMMENT ON … IS needs a string or NULL".to_string())),
        }
    };
    if !words.rest().is_empty() {
        return Some(Err(format!("syntax error at or near \"{}\"", words.rest())));
    }
    // `schema.table`, `schema.table.column`: the schema is the one namespace.
    let (table, column) = if column {
        if parts.len() < 2 {
            return Some(Err("column name must be qualified".to_string()));
        }
        let column = parts.pop();
        (parts.pop().unwrap_or_default(), column)
    } else {
        (parts.pop().unwrap_or_default(), None)
    };
    Some(Ok(Comment { table, column, body }))
}

struct Words<'a> {
    text: &'a str,
    at: usize,
}

impl Words<'_> {
    fn skip(&mut self) {
        while self.text[self.at..].starts_with(|c: char| c.is_whitespace()) {
            self.at += self.text[self.at..].chars().next().map_or(1, char::len_utf8);
        }
    }

    fn rest(&mut self) -> &str {
        self.skip();
        &self.text[self.at..]
    }

    fn keyword(&mut self, word: &str) -> bool {
        self.skip();
        let rest = &self.text[self.at..];
        let hit = rest.get(..word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
            && !rest[word.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
        if hit {
            self.at += word.len();
        }
        hit
    }

    fn symbol(&mut self, c: char) -> bool {
        self.skip();
        if self.text[self.at..].starts_with(c) {
            self.at += c.len_utf8();
            true
        } else {
            false
        }
    }

    /// A bare name (folded to lower case, as PostgreSQL folds it) or a
    /// double-quoted one.
    fn identifier(&mut self) -> Option<String> {
        self.skip();
        let rest = &self.text[self.at..];
        if let Some(inner) = rest.strip_prefix('"') {
            let mut name = String::new();
            let mut chars = inner.char_indices();
            while let Some((i, c)) = chars.next() {
                if c == '"' {
                    if inner[i + 1..].starts_with('"') {
                        name.push('"');
                        chars.next();
                        continue;
                    }
                    self.at += 1 + i + 1;
                    return Some(name);
                }
                name.push(c);
            }
            return None;
        }
        let end = rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$')).unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        self.at += end;
        Some(rest[..end].to_lowercase())
    }

    /// `'…'` (doubled quotes), `E'…'` with backslash escapes, or `$$…$$`.
    fn string(&mut self) -> Option<String> {
        self.skip();
        let rest = &self.text[self.at..];
        if let Some(body) = rest.strip_prefix("$$") {
            let end = body.find("$$")?;
            self.at += 2 + end + 2;
            return Some(body[..end].to_string());
        }
        let (escaped, quoted) = match rest.strip_prefix(['E', 'e']) {
            Some(q) if q.starts_with('\'') => (true, q),
            _ => (false, rest),
        };
        let inner = quoted.strip_prefix('\'')?;
        let mut out = String::new();
        let mut chars = inner.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            match c {
                '\'' if inner[i + 1..].starts_with('\'') => {
                    out.push('\'');
                    chars.next();
                }
                '\'' => {
                    self.at += (rest.len() - quoted.len()) + 1 + i + 1;
                    return Some(out);
                }
                '\\' if escaped => match chars.next().map(|(_, c)| c) {
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('r') => out.push('\r'),
                    Some(other) => out.push(other),
                    None => return None,
                },
                c => out.push(c),
            }
        }
        None
    }
}

async fn run(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<u8>, String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let purpose = recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {sql}"))?;
    let response = match tx {
        Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database.clone(), tx)).await,
        None => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone())).await,
    };
    if response.first() == Some(&3) {
        return Err(String::from_utf8_lossy(&response[1..]).to_string());
    }
    Ok(response)
}

/// The stored name of a table or view `name` spells, and its columns (none
/// for a view, whose columns are not checked).
pub(crate) fn relation(database: &Arc<Database>, name: &str) -> Option<(String, Option<Vec<String>>)> {
    let stored = database
        .table_names()
        .into_iter()
        .find(|t| t == name)
        .or_else(|| database.table_names().into_iter().find(|t| t.eq_ignore_ascii_case(name)));
    if let Some(table) = stored {
        let columns = database.schema_view(&table).map(|v| {
            v.schema()
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                .map(|f| f.name.clone())
                .collect()
        });
        return Some((table, columns));
    }
    database.views.contains(name).then(|| (name.to_string(), None))
}

/// Stores `comment` (or deletes it, for `IS NULL`). `Err` carries a SQLSTATE
/// and a message: 42P01 for a relation that is not there, 42703 for a column.
pub async fn store(database: &Arc<Database>, comment: &Comment, tx: Option<TxId>) -> Result<(), (&'static str, String)> {
    use crate::auth::quote;
    let Some((table, columns)) = relation(database, &comment.table) else {
        return Err(("42P01", format!("relation \"{}\" does not exist", comment.table)));
    };
    let column = match (&comment.column, &columns) {
        (None, _) => None,
        (Some(c), Some(columns)) => match columns.iter().find(|n| *n == c).or_else(|| columns.iter().find(|n| n.eq_ignore_ascii_case(c))) {
            Some(stored) => Some(stored.clone()),
            None => return Err(("42703", format!("column \"{}\" of relation \"{}\" does not exist", c, table))),
        },
        (Some(c), None) => Some(c.clone()),
    };
    let internal = |e: String| ("XX000", e);
    if !database.has_table(COMMENT_TABLE) {
        run(database, COMMENT_TABLE_DDL, None).await.map_err(internal)?;
    }
    let id = format!("{}\u{1}{}", table, column.as_deref().unwrap_or(""));
    run(database, &format!("DELETE FROM {COMMENT_TABLE} WHERE id = {}", quote(&id)), tx).await.map_err(internal)?;
    if let Some(body) = &comment.body {
        let sql = format!(
            "INSERT INTO {COMMENT_TABLE} (id, tbl, col, body) VALUES ({}, {}, {}, {})",
            quote(&id),
            quote(&table),
            column.as_deref().map_or("NULL".to_string(), quote),
            quote(body)
        );
        run(database, &sql, tx).await.map_err(internal)?;
    }
    Ok(())
}

/// The comments `tx` sees, of objects that still exist.
pub async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Vec<Stored> {
    if !database.has_table(COMMENT_TABLE) {
        return Vec::new();
    }
    let Ok(response) = run(database, &format!("SELECT tbl, col, body FROM {COMMENT_TABLE}"), tx).await else {
        return Vec::new();
    };
    if response.first() != Some(&2) {
        return Vec::new();
    }
    let Ok(rows) = crate::core::row::row::vec_into_rows(&response[1..]) else {
        return Vec::new();
    };
    rows.into_iter()
        .filter_map(|row| {
            let text = |i: usize| {
                row.columns.get(i).and_then(|c| {
                    (c.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                })
            };
            let stored = Stored { table: text(0)?, column: text(1), body: text(2)? };
            let (_, columns) = relation(database, &stored.table)?;
            if let (Some(c), Some(columns)) = (&stored.column, &columns) {
                if !columns.iter().any(|n| n == c) {
                    return None;
                }
            }
            Some(stored)
        })
        .collect()
}

/// A column's `attnum`, as `pg_attribute` numbers it.
fn attnum(database: &Arc<Database>, table: &str, column: &str) -> Option<i64> {
    let view = database.schema_view(table)?;
    let mut fields: Vec<_> = view
        .schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| (f.write_order, f.name.clone()))
        .collect();
    fields.sort_by_key(|f| f.0);
    fields.iter().position(|(_, n)| n == column).map(|i| i as i64 + 1)
}

/// `pg_description`'s rows: (objoid, classoid, objsubid, description).
pub fn description_rows(database: &Arc<Database>, comments: &[Stored]) -> Vec<(i64, i64, i32, String)> {
    comments
        .iter()
        .filter_map(|c| {
            let sub = match &c.column {
                Some(column) => attnum(database, &c.table, column)? as i32,
                None => 0,
            };
            Some((crate::core::rql::catalog_model::oid_of(&c.table), 1259, sub, c.body.clone()))
        })
        .collect()
}

/// `sql` with each `obj_description(…)` and `col_description(…)` call read
/// from `comments`; `None` when it calls neither.
pub fn rewrite_calls(sql: &str, database: &Arc<Database>, comments: &[Stored]) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("obj_description") && !lower.contains("col_description") {
        return None;
    }
    let rows = description_rows(database, comments);
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0usize;
    let mut i = 0usize;
    let mut changed = false;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                i += 1;
            }
            b'o' | b'O' | b'c' | b'C' => {
                let name = ["obj_description", "col_description"]
                    .into_iter()
                    .find(|n| lower[i..].starts_with(n));
                let after_word = i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'.'));
                let (Some(name), false) = (name, after_word) else {
                    i += 1;
                    continue;
                };
                let open = i + name.len() + sql[i + name.len()..].len() - sql[i + name.len()..].trim_start().len();
                if bytes.get(open) != Some(&b'(') {
                    i += name.len();
                    continue;
                }
                let Some(close) = crate::core::rql::window_join::matching_paren(sql, open) else {
                    return None;
                };
                let args = crate::core::rql::join::split_top_level_commas(&sql[open + 1..close]);
                let Some(object) = args.first().map(|a| a.trim().to_string()) else {
                    return None;
                };
                let case = if name == "col_description" {
                    let Some(sub) = args.get(1).map(|a| a.trim().to_string()) else {
                        return None;
                    };
                    let arms: Vec<String> = rows
                        .iter()
                        .filter(|r| r.2 != 0)
                        .map(|r| format!("WHEN ({object}) = {} AND ({sub}) = {} THEN {}", r.0, r.2, crate::auth::quote(&r.3)))
                        .collect();
                    arms
                } else {
                    // `obj_description(oid[, catalog])`: a relation's comment,
                    // under `pg_class` (the only catalogue stored here).
                    let other_catalog = args.get(1).is_some_and(|c| !c.trim().eq_ignore_ascii_case("'pg_class'"));
                    if other_catalog {
                        Vec::new()
                    } else {
                        rows.iter()
                            .filter(|r| r.2 == 0)
                            .map(|r| format!("WHEN ({object}) = {} THEN {}", r.0, crate::auth::quote(&r.3)))
                            .collect()
                    }
                };
                out.push_str(&sql[copied..i]);
                if case.is_empty() {
                    out.push_str("CAST(NULL AS text)");
                } else {
                    out.push_str(&format!("(CASE {} ELSE CAST(NULL AS text) END)", case.join(" ")));
                }
                copied = close + 1;
                i = close + 1;
                changed = true;
            }
            _ => i += 1,
        }
    }
    if !changed {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comment_statements_are_read() {
        let c = |sql: &str| parse(sql).unwrap().unwrap();
        assert_eq!(c("COMMENT ON TABLE public.\"Users\" IS 'the users'"), Comment { table: "Users".into(), column: None, body: Some("the users".into()) });
        assert_eq!(c("comment on column Users.Name is 'it''s'"), Comment { table: "users".into(), column: Some("name".into()), body: Some("it's".into()) });
        assert_eq!(c("COMMENT ON COLUMN public.t.c IS NULL;"), Comment { table: "t".into(), column: Some("c".into()), body: None });
        assert_eq!(c("COMMENT ON VIEW v IS E'a\\nb'"), Comment { table: "v".into(), column: None, body: Some("a\nb".into()) });
        assert!(parse("COMMENT ON INDEX i IS 'x'").is_none());
        assert!(parse("SELECT 1").is_none());
        assert!(parse("COMMENT ON TABLE t IS 'x' extra").unwrap().is_err());
    }
}

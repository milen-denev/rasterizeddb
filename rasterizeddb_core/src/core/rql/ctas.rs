//! `CREATE TABLE [IF NOT EXISTS] name [(column, …)] [USING method] [WITH (…)]
//! [TABLESPACE t] AS query [WITH [NO] DATA]`.
//!
//! The query runs once, inside the statement's transaction, through the same
//! materialisation a CTE body takes (`cte::create_table_as`): its rows are
//! copied out and the table is created typed by the query's description and
//! filled with them, by statements of its own. Those are what replication
//! records, so a replica stores the values this node computed rather than
//! running the query again (`now()`, a sequence, a row a peer has not yet
//! received).
//!
//! As in PostgreSQL, constraints are not copied, NOT NULL included: the new
//! table has the query's columns and types only.

/// A parsed `CREATE TABLE … AS`. Names are as written: the table's goes into
/// the generated `CREATE TABLE` and `INSERT` verbatim, so it resolves exactly
/// as it would in a plain `CREATE TABLE`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CreateTableAs {
    pub name: String,
    pub if_not_exists: bool,
    /// The column names the statement lists, unquoted; may be fewer than the
    /// query's columns, which keep their own names past the list's end.
    pub columns: Vec<String>,
    /// The enum type or domain of each of the query's columns, and whether
    /// an array of it, as `output_types` writes them behind the names.
    pub types: Vec<Option<(String, bool)>>,
    /// What stands between the names and `AS`, as written: how the table is
    /// kept. It goes behind the columns of the `CREATE TABLE` made.
    pub storage: String,
    /// Where `storage` is, or would be.
    pub storage_at: usize,
    pub query: String,
    /// Where `query` is in the statement, for a rewrite around it.
    pub query_span: std::ops::Range<usize>,
    pub with_data: bool,
}

tokio::task_local! {
    /// What the statement's own text says of its query's columns, taken as the
    /// client wrote it (`x::name` is a text to every later reader), and before
    /// a CTE or a derived table of it becomes a relation, which has an engine's
    /// types and not the text's. Empty where it says nothing.
    pub(crate) static TOLD: Vec<Option<(i32, i32)>>;
}

/// The query of the `CREATE TABLE … AS` in `sql`, with the `WITH` clause an
/// earlier pass moved to the front of the statement.
pub(crate) fn whole_query(sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"create") {
        return None;
    }
    if let Some(made) = parse(sql) {
        return Some(made.query);
    }
    let (_, rest) = crate::core::rql::cte::split_with(sql).ok()??;
    let with = sql.trim_end().strip_suffix(rest.trim_end())?;
    Some(format!("{with}{}", parse(&rest)?.query))
}

/// The query of the `CREATE [TEMP] TABLE … AS` in `sql` as a client writes it,
/// and whether the table is a session's own.
pub(crate) fn written_query(sql: &str) -> Option<(String, bool)> {
    let text = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let s = text.as_bytes();
    let mut at = skip_ws(s, keyword(s, 0, "CREATE")?);
    let mut temporary = false;
    while let Some(end) = ["GLOBAL", "LOCAL", "TEMP", "TEMPORARY", "UNLOGGED"].iter().find_map(|word| keyword(s, at, word)) {
        temporary |= s[at].eq_ignore_ascii_case(&b't');
        at = skip_ws(s, end);
    }
    keyword(s, at, "TABLE")?;
    Some((parse(&format!("CREATE {}", &text[at..]))?.query, temporary))
}

/// What two readings say of a query's columns, the first before the second;
/// the first alone where they do not count the same.
pub(crate) fn told_first(first: Vec<Option<(i32, i32)>>, second: Vec<Option<(i32, i32)>>) -> Vec<Option<(i32, i32)>> {
    if first.is_empty() {
        return second;
    }
    let mut second = if second.len() == first.len() { second } else { Vec::new() }.into_iter();
    first.into_iter().map(|told| told.or(second.next().flatten())).collect()
}

/// Between a column's name and its type, in the list `output_types` writes.
pub(crate) const TYPE_MARK: char = '\u{1}';

fn skip_ws(s: &[u8], mut at: usize) -> usize {
    while at < s.len() && s[at].is_ascii_whitespace() {
        at += 1;
    }
    at
}

/// `word` at `at`, case-insensitively and ending at a word boundary: the
/// position after it.
fn keyword(s: &[u8], at: usize, word: &str) -> Option<usize> {
    let end = at + word.len();
    if end > s.len() || !s[at..end].eq_ignore_ascii_case(word.as_bytes()) {
        return None;
    }
    match s.get(end) {
        Some(b) if b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$' => None,
        _ => Some(end),
    }
}

/// Past the storage clauses at `at`: `USING method`, `WITH (…)`, `WITHOUT
/// OIDS`, `TABLESPACE name`. `None` for one that is not whole.
fn past_storage(sql: &str, mut at: usize) -> Option<usize> {
    let s = sql.as_bytes();
    loop {
        if let Some(end) = keyword(s, at, "USING").or_else(|| keyword(s, at, "TABLESPACE")) {
            at = skip_ws(s, identifier(sql, skip_ws(s, end))?.0);
        } else if let Some(end) = keyword(s, at, "WITHOUT") {
            at = skip_ws(s, keyword(s, skip_ws(s, end), "OIDS")?);
        } else if let Some(end) = keyword(s, at, "WITH") {
            let open = skip_ws(s, end);
            if s.get(open) != Some(&b'(') {
                return None;
            }
            at = skip_ws(s, crate::core::sql_scan::matching_close(sql, open)? + 1);
        } else {
            return Some(at);
        }
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// One identifier, bare or double-quoted: its end and its text unquoted.
fn identifier(sql: &str, at: usize) -> Option<(usize, String)> {
    let s = sql.as_bytes();
    if s.get(at) == Some(&b'"') {
        let mut out = String::new();
        let mut i = at + 1;
        let mut run = i;
        loop {
            let q = run + sql[run..].find('"')?;
            out.push_str(&sql[i..q]);
            if s.get(q + 1) == Some(&b'"') {
                out.push('"');
                i = q + 2;
                run = i;
                continue;
            }
            if out.is_empty() {
                return None;
            }
            return Some((q + 1, out));
        }
    }
    let start = at;
    let mut i = at;
    while i < s.len() && is_ident_byte(s[i]) {
        i += 1;
    }
    if i == start || s[start].is_ascii_digit() {
        return None;
    }
    Some((i, sql[start..i].to_string()))
}

/// A possibly qualified name (`t`, `public.t`, `"Odd"."T"`): its end.
fn qualified_name(sql: &str, at: usize) -> Option<usize> {
    let (mut end, _) = identifier(sql, at)?;
    while sql.as_bytes().get(end) == Some(&b'.') {
        end = identifier(sql, end + 1)?.0;
    }
    Some(end)
}

/// The parsed statement, or `None` for anything that is not a `CREATE TABLE
/// … AS` (a plain `CREATE TABLE` with column definitions among them).
pub(crate) fn parse(sql: &str) -> Option<CreateTableAs> {
    let s = sql.as_bytes();
    let mut at = skip_ws(s, 0);
    at = skip_ws(s, keyword(s, at, "CREATE")?);
    at = skip_ws(s, keyword(s, at, "TABLE")?);
    let mut if_not_exists = false;
    if let Some(after_if) = keyword(s, at, "IF") {
        let not = skip_ws(s, after_if);
        if let Some(after_not) = keyword(s, not, "NOT") {
            let exists = skip_ws(s, after_not);
            if let Some(after_exists) = keyword(s, exists, "EXISTS") {
                if_not_exists = true;
                at = skip_ws(s, after_exists);
            }
        }
    }
    let name_end = qualified_name(sql, at)?;
    let name = sql[at..name_end].to_string();
    at = skip_ws(s, name_end);
    let mut columns = Vec::new();
    let mut types = Vec::new();
    if s.get(at) == Some(&b'(') {
        at = skip_ws(s, at + 1);
        loop {
            // Only bare names: a definition (`a INT`) makes this a plain
            // CREATE TABLE, which is not this statement.
            let (end, column) = identifier(sql, at)?;
            match column.split_once(TYPE_MARK) {
                Some((name, ty)) => {
                    // The names given are the first columns'.
                    if !name.is_empty() {
                        columns.push(name.to_string());
                    }
                    let (ty, array) = ty.strip_suffix("[]").map_or((ty, false), |element| (element, true));
                    types.push((!ty.is_empty()).then(|| (ty.to_string(), array)));
                }
                None => columns.push(column),
            }
            at = skip_ws(s, end);
            match s.get(at) {
                Some(b',') => at = skip_ws(s, at + 1),
                Some(b')') => {
                    at = skip_ws(s, at + 1);
                    break;
                }
                _ => return None,
            }
        }
    }
    let storage_at = sql[..at].trim_end().len();
    at = past_storage(sql, at)?;
    let storage = sql[storage_at..at].trim().to_string();
    let after_as = keyword(s, at, "AS")?;
    let after_as = after_as + (sql[after_as..].len() - sql[after_as..].trim_start().len());
    let mut query = sql[after_as..].trim();
    while let Some(stripped) = query.strip_suffix(';') {
        query = stripped.trim_end();
    }
    let mut with_data = true;
    for (tail, data) in [(&["WITH", "NO", "DATA"][..], false), (&["WITH", "DATA"][..], true)] {
        if let Some(rest) = strip_trailing_words(query, tail) {
            query = rest;
            with_data = data;
            break;
        }
    }
    if query.is_empty() {
        return None;
    }
    let query_span = after_as..after_as + query.len();
    Some(CreateTableAs { name, if_not_exists, columns, types, storage, storage_at, query: query.to_string(), query_span, with_data })
}

/// `text` without the trailing whitespace-separated `words`, matched
/// case-insensitively, or `None` when it does not end with them. A quoted or
/// commented `WITH DATA` ends in a quote or newline, never the bare word.
fn strip_trailing_words<'a>(text: &'a str, words: &[&str]) -> Option<&'a str> {
    let mut rest = text;
    for word in words.iter().rev() {
        let trimmed = rest.trim_end();
        let start = trimmed.len().checked_sub(word.len())?;
        if !trimmed.is_char_boundary(start) || !trimmed[start..].eq_ignore_ascii_case(word) {
            return None;
        }
        let before = &trimmed[..start];
        if !before.ends_with(|c: char| c.is_ascii_whitespace()) {
            return None;
        }
        rest = before;
    }
    Some(rest.trim_end())
}

/// `TABLE name` as `SELECT * FROM name`, or `None` for any other query.
pub(crate) fn table_as_select(query: &str) -> Option<String> {
    let s = query.as_bytes();
    let at = skip_ws(s, keyword(s, skip_ws(s, 0), "TABLE")?);
    let end = qualified_name(query, at)?;
    query[end..].trim().is_empty().then(|| format!("SELECT * FROM {}", &query[at..end]))
}

/// `name` as an identifier in generated SQL: bare when it is one, quoted
/// otherwise (`?column?`, a space, a quote).
pub(crate) fn quote_ident(name: &str) -> String {
    let bare = name
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if bare {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// `SELECT (SELECT a FROM t), …` with each item that is a whole subquery
/// given its column's name, as PostgreSQL names it. `None` when there is none.
pub(crate) fn subquery_items_named(query: &str) -> Option<String> {
    use crate::core::sql_scan::{matching_close, split_top_level, starts_with_keyword};
    let select = query.len() - query.trim_start().len() + "SELECT".len();
    if !query.get(..select)?.trim_start().eq_ignore_ascii_case("SELECT") || !query[select..].contains('(') {
        return None;
    }
    let end = crate::core::rql::join::find_keyword(query, "FROM", select).unwrap_or(query.len());
    let list = crate::core::rql::cte::without_set_quantifier(&query[select..end]);
    let mut out = String::new();
    let mut copied = 0usize;
    for item in split_top_level(list, b',') {
        let whole = item.starts_with('(')
            && matching_close(item, 0) == Some(item.len() - 1)
            && starts_with_keyword(item[1..].trim_start(), "SELECT");
        if !whole {
            continue;
        }
        let name = crate::core::rql::join::pg_column_name(item);
        if name == "?column?" {
            continue;
        }
        // The item is a part of `query`.
        let past = item.as_ptr() as usize - query.as_ptr() as usize + item.len();
        out.push_str(&query[copied..past]);
        out.push_str(" AS ");
        out.push_str(&format!("\"{}\"", name.replace('"', "\"\"")));
        copied = past;
    }
    if out.is_empty() {
        return None;
    }
    out.push_str(&query[copied..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(sql: &str) -> Option<CreateTableAs> {
        parse(sql)
    }

    #[test]
    fn a_client_s_text_is_read_for_its_query() {
        let of = |sql: &str| written_query(sql);
        assert_eq!(of("-- a note\nCREATE TABLE t AS SELECT 'w'::name n"), Some(("SELECT 'w'::name n".to_string(), false)));
        assert_eq!(of("create local temp table t as select 1"), Some(("select 1".to_string(), true)));
        assert_eq!(of("CREATE TABLE t (id int)"), None);
        assert_eq!(of("CREATE VIEW v AS SELECT 1"), None);
        let (name, text) = (Some((19, -1)), Some((25, -1)));
        assert_eq!(told_first(vec![name, None], vec![text, text]), [name, text]);
        assert_eq!(told_first(vec![name, None], vec![text]), [name, None]);
        assert_eq!(told_first(Vec::new(), vec![text]), [text]);
    }

    #[test]
    fn recognises_every_form_and_nothing_else() {
        let c = p("CREATE TABLE t AS SELECT 1").unwrap();
        assert_eq!((c.name.as_str(), c.if_not_exists, c.query.as_str(), c.with_data), ("t", false, "SELECT 1", true));
        assert!(c.columns.is_empty());
        let c = p("create table if not exists public.t (a, \"B\") as select x, y from s with no data;").unwrap();
        assert_eq!(c.name, "public.t");
        assert!(c.if_not_exists);
        assert_eq!(c.columns, vec!["a".to_string(), "B".to_string()]);
        assert_eq!(c.query, "select x, y from s");
        assert_eq!(&"create table if not exists public.t (a, \"B\") as select x, y from s with no data;"[c.query_span.clone()], c.query);
        assert!(!c.with_data);
        let c = p("CREATE TABLE t (\"a\u{1}\", \"\u{1}mood[]\", \"\u{1}\") AS SELECT 1, m, 2 FROM s").unwrap();
        assert_eq!((c.columns, c.types), (vec!["a".to_string()], vec![None, Some(("mood".to_string(), true)), None]));
        let c = p("CREATE TABLE \"Odd\"\"Name\" AS WITH w AS (SELECT 1) SELECT * FROM w WITH DATA").unwrap();
        assert_eq!(c.name, "\"Odd\"\"Name\"");
        assert_eq!(c.query, "WITH w AS (SELECT 1) SELECT * FROM w");
        assert!(c.with_data);
        let sql = "CREATE TABLE t (z) USING \"columnar\" WITH (a = ')', b) TABLESPACE x AS (SELECT 1) WITH NO DATA";
        let c = p(sql).unwrap();
        assert_eq!((c.storage.as_str(), c.query.as_str(), c.with_data), ("USING \"columnar\" WITH (a = ')', b) TABLESPACE x", "(SELECT 1)", false));
        assert_eq!(&sql[..c.storage_at], "CREATE TABLE t (z)");
        let c = p("CREATE TABLE t WITHOUT OIDS AS SELECT 1").unwrap();
        assert_eq!((c.name.as_str(), c.storage.as_str()), ("t", "WITHOUT OIDS"));
        assert!(p("CREATE TABLE t WITH (a = 1) (a INT)").is_none());
        assert!(p("CREATE TABLE t (a INT) USING heap").is_none());
        // A literal or alias that merely contains the words is the query's.
        let c = p("CREATE TABLE t AS SELECT 'WITH NO DATA'").unwrap();
        assert_eq!(c.query, "SELECT 'WITH NO DATA'");
        assert!(c.with_data);
        assert!(p("CREATE TABLE t (a INT, b TEXT)").is_none());
        assert!(p("CREATE TABLE t (a INT) AS SELECT 1").is_none());
        assert!(p("CREATE TABLE asx (a INT)").is_none());
        assert!(p("CREATE TABLE t AS").is_none());
        assert!(p("CREATE INDEX i ON t (a)").is_none());
        assert!(p("CREATE TABLE t PARTITION BY HASH (a) AS SELECT 1").is_none());
    }

    #[test]
    fn a_table_query_is_a_select_of_everything() {
        assert_eq!(table_as_select("TABLE src").as_deref(), Some("SELECT * FROM src"));
        assert_eq!(table_as_select(" table public.\"S\" ").as_deref(), Some("SELECT * FROM public.\"S\""));
        assert!(table_as_select("TABLE src WHERE x").is_none());
        assert!(table_as_select("SELECT * FROM src").is_none());
        assert!(table_as_select("tables").is_none());
    }

    #[test]
    fn a_subquery_item_is_named_after_its_column() {
        let n = |q: &str| subquery_items_named(q);
        assert_eq!(n("SELECT (SELECT a FROM bp)").as_deref(), Some("SELECT (SELECT a FROM bp) AS \"a\""));
        assert_eq!(
            n("SELECT k, (SELECT max(d) FROM bp), (SELECT a FROM bp) FROM t WHERE k = 1").as_deref(),
            Some("SELECT k, (SELECT max(d) FROM bp) AS \"max\", (SELECT a FROM bp) AS \"a\" FROM t WHERE k = 1")
        );
        for kept in ["SELECT (SELECT a FROM bp) AS z", "SELECT (SELECT 1)", "SELECT (SELECT a FROM bp) + 1", "SELECT (a) FROM bp", "SELECT a FROM bp"] {
            assert_eq!(n(kept), None, "{kept}");
        }
    }

    #[test]
    fn quotes_what_is_not_a_bare_identifier() {
        assert_eq!(quote_ident("id"), "id");
        assert_eq!(quote_ident("?column?"), "\"?column?\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_ident("1a"), "\"1a\"");
    }
}

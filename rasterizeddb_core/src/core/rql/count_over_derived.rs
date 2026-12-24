//! `SELECT count(*) FROM (SELECT … FROM … WHERE … ORDER BY …) AS sub`, as
//! the count of the inner FROM and WHERE.
//!
//! Paginators send this shape to learn the page count (SeaORM's
//! `paginate().num_items()`, Laravel's and Rails' counts over a query that
//! carries its ORDER BY). Run as written, the derived table was materialised
//! whole — every column of every matching row, then sorted — only to be
//! counted: 9,738 rows of ~16 KB text/jsonb, 160 MB and 1.3–1.5 s for one
//! domain, where the plain `count(*) … WHERE domain_id = $1` takes 1.7 ms. On
//! a production shard the materialisation took the server down.
//!
//! The rewrite holds only where the inner query's rows are exactly its FROM
//! and WHERE's rows: no DISTINCT, GROUP BY, HAVING, LIMIT/OFFSET/FETCH, set
//! operation, locking clause or WINDOW, and a select list of column
//! references and constants only — no call, so no aggregate, set-returning,
//! window or volatile function, and no subquery. ORDER BY changes no count.

use crate::core::rql::lock_set::{self, Tok};
use crate::core::sql_scan::{is_identifier_byte, skip_comment, skip_quoted};

/// The words at parenthesis depth 0 of `sql`, upper-cased, with their byte
/// offsets; `None` when a comment or an unbalanced parenthesis makes the
/// text one this reader does not trust.
fn top_level_words(sql: &str) -> Option<Vec<(usize, String)>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if skip_comment(bytes, i).is_some() {
            return None;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth = depth.checked_sub(1)?,
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && is_identifier_byte(bytes[i]) {
                    i += 1;
                }
                if depth == 0 && (start == 0 || !is_identifier_byte(bytes[start - 1]) && bytes[start - 1] != b'$') {
                    out.push((start, sql[start..i].to_ascii_uppercase()));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    (depth == 0).then_some(out)
}

/// Whether a select list is column references and constants only: nothing
/// that calls (a parenthesis) or reads a subquery.
fn plain_select_list(list: &str) -> bool {
    let bytes = list.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            return false;
        }
        i += 1;
    }
    !list.trim().is_empty()
}

/// The outer `SELECT count(*) [AS name] FROM`: the text before its FROM, or
/// `None` when the prefix is anything else.
fn count_prefix(prefix: &str) -> Option<&str> {
    let spaced = prefix.replace('(', " ( ").replace(')', " ) ");
    let words: Vec<String> = spaced.split_whitespace().map(str::to_ascii_lowercase).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let rest = match words.as_slice() {
        ["select", "count", "(", "*" | "1", ")", rest @ ..] => rest,
        _ => return None,
    };
    let plain_name = |w: &str| !w.is_empty() && w.bytes().all(|b| is_identifier_byte(b) || b == b'"');
    match rest {
        ["from"] => {}
        ["as", name, "from"] if plain_name(name) => {}
        _ => return None,
    }
    let from = prefix.len() - prefix.trim_end().len();
    let trimmed = &prefix[..prefix.len() - from];
    // The trailing FROM, cut off.
    Some(&trimmed[..trimmed.len() - 4])
}

/// The column list a derived table's alias may have, `rest` being what
/// follows the alias (`x(a, b)`): how many names it holds, 0 for none, and
/// what stands behind it. A count reads no column, so it can pass the list,
/// which the statement could not be run with over a `*`: that is left as
/// written (`sql_scan::derived_column_lists`).
pub(crate) fn past_column_list(rest: &str) -> (usize, &str) {
    let rest = rest.trim_start();
    if !rest.starts_with('(') {
        return (0, rest);
    }
    let Some(close) = crate::core::sql_scan::matching_close(rest, 0) else { return (0, rest) };
    let names = crate::core::sql_scan::split_top_level(&rest[1..close], b',');
    if names.is_empty() || !names.iter().all(|name| crate::core::rql::table_column_lists::plain_name(name.trim())) {
        return (0, rest);
    }
    (names.len(), rest[close + 1..].trim_start())
}

/// Whether what follows the alias is a column list at most.
fn nothing_follows(rest: &str) -> bool {
    matches!(past_column_list(rest).1.trim_end(), "" | ";")
}

/// Whether `inner` is `SELECT * FROM t …` over a relation known to have
/// `names` columns or more.
fn has_columns(inner: &str, names: usize, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> bool {
    let (toks, _) = lock_set::tokens_spanned(inner);
    toks.get(1) == Some(&Tok::Punct('*'))
        && toks.get(2).is_some_and(|t| lock_set::is_kw(t, "FROM"))
        && from_item(&toks, 3, columns_of).and_then(|((_, columns), _)| columns).is_some_and(|columns| columns.len() >= names)
}

/// Whether `sql` is `SELECT count(*) [AS name] FROM (…) alias` and nothing
/// more, the derived table being the text at `start..end`: what its rows
/// hold is not read, only how many there are.
pub(crate) fn counts_all_of(sql: &str, start: usize, end: usize) -> bool {
    nothing_follows(&sql[end..]) && count_prefix(&sql[..start]).is_some()
}

/// The statement as a count of the derived table's FROM and WHERE, when it
/// is that shape and the rewrite keeps its answer; `None` otherwise.
pub fn rewrite(sql: &str) -> Option<String> {
    let (start, end, inner, _alias) = crate::core::rql::cte::next_derived_table(sql)?;
    if !nothing_follows(&sql[end..]) {
        return None;
    }
    let head = count_prefix(&sql[..start])?;

    let words = top_level_words(&inner)?;
    if words.first().map(|(_, w)| w.as_str()) != Some("SELECT") {
        return None;
    }
    const REFUSED: &[&str] = &[
        "DISTINCT", "GROUP", "HAVING", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "FOR", "WINDOW", "INTO",
        "WITH", "TOP",
    ];
    if words.iter().skip(1).any(|(_, w)| REFUSED.contains(&w.as_str())) {
        return None;
    }
    let from_at = words.iter().find(|(_, w)| w == "FROM").map(|(at, _)| *at)?;
    if !plain_select_list(&inner[words[0].0 + "SELECT".len()..from_at]) {
        return None;
    }
    // ORDER BY is the last clause left: the count stops before it.
    let order_at = words
        .windows(2)
        .find(|pair| pair[0].1 == "ORDER" && pair[1].1 == "BY")
        .map(|pair| pair[0].0)
        .unwrap_or(inner.len());
    if order_at < from_at {
        return None;
    }
    // The inner FROM is itself a derived table or VALUES list (a session
    // relation such as pg_stat_activity is one): the passes after this one
    // expect it inside a SELECT, and as a bare `FROM (VALUES …)` it was
    // read as a table named "(values". It is materialised either way.
    if inner[from_at + "FROM".len()..].trim_start().starts_with('(') {
        return None;
    }
    Some(format!("{}{}", head, inner[from_at..order_at].trim_end()))
}

/// [`rewrite`], but not where the inner select list names a column its FROM
/// does not have: the list is dropped unread by the rewrite, and the
/// statement counted rows where PostgreSQL reports 42703. Left as written,
/// the derived table is run and reports it: `Err` is then the column, as
/// PostgreSQL's message names it. `columns_of` gives a relation's columns,
/// `None` for one it does not know. Nor where the alias names columns the
/// FROM is not known to have: the derived table is run, and its rows tell.
pub(crate) fn rewrite_known(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Result<String, String>> {
    let counted = rewrite(sql)?;
    let (_, end, inner, _) = crate::core::rql::cte::next_derived_table(sql)?;
    let (names, _) = past_column_list(&sql[end..]);
    if names > 0 && !has_columns(&inner, names, columns_of) {
        return None;
    }
    Some(match unknown_column(&inner, columns_of) {
        Some(column) => Err(column),
        None => Ok(counted),
    })
}

/// The error of a derived table that names `unknown` ([`rewrite_known`]),
/// in PostgreSQL's words where `error` is that a name was not found; any
/// other failure of it (a timeout, a bad value) is kept.
pub(crate) fn unknown_column_error(error: String, unknown: Option<&str>) -> String {
    let of_a_name = [" not found in ", "is neither a column nor a value", "unknown identifier", "unknown column"];
    match unknown {
        Some(column) if of_a_name.iter().any(|w| error.contains(w)) => format!("column {column} does not exist"),
        _ => error,
    }
}

/// A FROM item's name in the statement and its columns, where they are known.
type FromItem = (String, Option<Vec<String>>);

/// The FROM item at `toks[at]` and the index past it; `None` for one this
/// does not read (a parenthesised join or a derived table).
fn from_item(toks: &[Tok<'_>], at: usize, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<(FromItem, usize)> {
    let (name, _, mut next) = lock_set::relation_span_at(toks, at)?;
    let function = toks.get(next) == Some(&Tok::Punct('('));
    let mut columns = if function {
        next = lock_set::past_parens(toks, next);
        if toks.get(next).is_some_and(|t| lock_set::is_kw(t, "WITH")) {
            return None;
        }
        None
    } else {
        columns_of(&name)
    };
    let past = lock_set::skip_alias(toks, next);
    let mut alias = name.clone();
    if past != next {
        let at = next + usize::from(lock_set::is_kw(&toks[next], "AS"));
        if let Some(Tok::Word { text, quoted }) = toks.get(at) {
            alias = lock_set::word_text(text, *quoted);
            // `AS v(a, b)`: new names for the first columns, or a
            // function's.
            if toks.get(at + 1) == Some(&Tok::Punct('(')) {
                let named: Vec<String> = (at + 2..past)
                    .filter(|&i| matches!(toks[i - 1], Tok::Punct('(' | ',')))
                    .filter_map(|i| match &toks[i] {
                        Tok::Word { text, quoted } => Some(lock_set::word_text(text, *quoted)),
                        _ => None,
                    })
                    .collect();
                // Only these two are known to give no column past the list
                // but their own name's.
                if function && ["unnest", "generate_series"].iter().any(|f| name.eq_ignore_ascii_case(f)) {
                    columns = Some(vec![name]);
                    if let Some(columns) = columns.as_mut() {
                        columns.extend(named);
                    }
                } else if let Some(columns) = columns.as_mut() {
                    for (column, name) in columns.iter_mut().zip(named) {
                        *column = name;
                    }
                }
            }
        }
    }
    Some(((alias, columns), past))
}

/// Words that begin a select item and are no column.
const NOT_A_COLUMN: &[&str] = &[
    "NULL", "TRUE", "FALSE", "CASE", "NOT", "ARRAY", "INTERVAL", "ROW", "CAST", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_USER", "CURRENT_ROLE", "CURRENT_CATALOG", "CURRENT_SCHEMA", "SESSION_USER", "USER", "LOCALTIME", "LOCALTIMESTAMP", "ALL",
];

/// Columns every table has beside its own.
const SYSTEM_COLUMNS: &[&str] = &["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid", "oid"];

/// The first column the select list of `inner` names that its FROM items do
/// not have. Unsure is `None`: a name of a relation this does not know, or
/// one of an outer statement's.
fn unknown_column(inner: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let (toks, _) = lock_set::tokens_spanned(inner);
    let from = toks.iter().position(|t| lock_set::is_kw(t, "FROM"))?;
    let mut items: Vec<FromItem> = Vec::new();
    let mut i = from + 1;
    let mut due = true;
    while i < toks.len() {
        if due {
            due = false;
            let (item, next) = from_item(&toks, i, columns_of)?;
            items.push(item);
            i = next.max(i + 1);
            continue;
        }
        let t = &toks[i];
        if *t == Tok::Punct('(') {
            i = lock_set::past_parens(&toks, i);
            continue;
        }
        if lock_set::is_kw(t, "WHERE") || lock_set::is_kw(t, "ORDER") {
            break;
        }
        due = *t == Tok::Punct(',') || lock_set::is_kw(t, "JOIN");
        i += 1;
    }
    let has = |columns: &[String], name: &str| {
        name.starts_with("__")
            || SYSTEM_COLUMNS.iter().any(|c| name.eq_ignore_ascii_case(c))
            || columns.iter().any(|c| c.eq_ignore_ascii_case(name))
    };
    let list = &toks[1..from];
    (0..list.len()).find_map(|i| {
        let Tok::Word { text, quoted } = &list[i] else { return None };
        let name = lock_set::word_text(text, *quoted);
        let before = i.checked_sub(1).map(|p| &list[p]);
        let dot = |at: usize| list.get(at) == Some(&Tok::Punct('.'));
        if dot(i + 1) {
            // `item.column`, and not a part of a longer name or of a type's.
            let Some(Tok::Word { text, quoted }) = list.get(i + 2) else { return None };
            if dot(i + 3) || before.is_some_and(|t| matches!(t, Tok::Punct('.' | ':'))) {
                return None;
            }
            let column = lock_set::word_text(text, *quoted);
            let unknown = items
                .iter()
                .find(|(alias, _)| alias.eq_ignore_ascii_case(&name))
                .and_then(|(_, columns)| columns.as_ref())
                .is_some_and(|columns| !has(columns, &column));
            return unknown.then(|| format!("{name}.{column}"));
        }
        // A bare name that begins an item; `date '2024-01-01'` is a constant.
        let begins = before.is_none_or(|t| *t == Tok::Punct(','));
        let unknown = begins
            && list.get(i + 1) != Some(&Tok::Other)
            && (*quoted || !NOT_A_COLUMN.iter().any(|w| text.eq_ignore_ascii_case(w)))
            && !items.iter().any(|(alias, _)| alias.eq_ignore_ascii_case(&name))
            && items.iter().all(|(_, columns)| columns.as_ref().is_some_and(|columns| !has(columns, &name)));
        unknown.then(|| format!("\"{name}\""))
    })
}

/// The select list of a statement [`counts_all_of`] answers for, reading the
/// count from the column `count` of `relation`.
pub(crate) fn read_count_from(sql: &str, start: usize, relation: &str) -> Option<String> {
    let head = count_prefix(&sql[..start])?;
    let name = head[head.rfind(')')? + 1..].trim();
    Some(format!("SELECT \"count\" {} FROM {relation}", if name.is_empty() { "AS \"count\"" } else { name }))
}

#[cfg(test)]
mod tests {
    use super::{counts_all_of, rewrite, rewrite_known, unknown_column_error};

    #[test]
    fn a_list_naming_a_column_that_is_not_there_is_left_to_report_it() {
        let columns_of = |name: &str| match name {
            "q1" => Some(vec!["id".to_string(), "n".to_string()]),
            "q2" => Some(vec!["id".to_string(), "m".to_string()]),
            _ => None,
        };
        let known = |sql: &str| rewrite_known(sql, &columns_of).is_some_and(|counted| counted.is_ok());
        assert_eq!(
            rewrite_known("SELECT count(*) FROM (SELECT v.nosuch FROM unnest(array[1]) AS v(id)) x", &columns_of),
            Some(Err("v.nosuch".to_string()))
        );
        let failed = || "subquery failed: column 'nosuch' not found in relation 'v'".to_string();
        assert_eq!(unknown_column_error(failed(), Some("v.nosuch")), "column v.nosuch does not exist");
        assert_eq!(unknown_column_error(failed(), None), failed());
        assert_eq!(unknown_column_error("canceling statement".into(), Some("v.nosuch")), "canceling statement");
        for sql in [
            "SELECT count(*) FROM (SELECT v.nosuch FROM q1 JOIN unnest(array[1,2]) AS v(id) ON v.id = q1.id) x",
            "SELECT count(*) FROM (SELECT nosuch FROM q1) x",
            "SELECT count(*) FROM (SELECT id, a.nosuch FROM q1 a WHERE n > 1) x",
            "SELECT count(*) FROM (SELECT a.id, m FROM q1 a, q1 b) x",
            "SELECT count(*) FROM (SELECT a.id FROM q1 AS a(k)) x",
        ] {
            assert!(!known(sql), "{sql}");
        }
        for sql in [
            "SELECT count(*) FROM (SELECT v.id FROM q1 JOIN unnest(array[1,2]) AS v(id) ON v.id = q1.id) x",
            "SELECT count(*) FROM (SELECT * FROM q1) x",
            "SELECT count(*) FROM (SELECT a.*, b.m, n FROM q1 a LEFT JOIN q2 AS b ON a.id = b.id ORDER BY n) x",
            "SELECT count(*) FROM (SELECT NULL, 1, 'x' AS y, date '2024-01-01', \"id\", n::text AS t, ctid FROM q1) x",
            "SELECT count(*) FROM (SELECT anything, u.other FROM unknown u) x",
            "SELECT count(*) FROM (SELECT a.k, a.n, q1 FROM q1 AS a(k), q1) x",
        ] {
            assert!(known(sql), "{sql}");
        }
    }

    #[test]
    fn a_paginators_count_reads_the_inner_from_and_where() {
        assert_eq!(
            rewrite("SELECT COUNT(*) FROM (SELECT * FROM r WHERE domain_id = $1 ORDER BY created_at DESC) AS sub").as_deref(),
            Some("SELECT COUNT(*) FROM r WHERE domain_id = $1")
        );
        // SeaORM's spelling: a named count, quoted names, a column list.
        assert_eq!(
            rewrite(
                r#"SELECT COUNT(*) AS num_items FROM (SELECT "r"."id", "r"."body" FROM "r" WHERE "r"."d" = 'a(b' ORDER BY "r"."id" ASC) AS "sub_query""#
            )
            .as_deref(),
            Some(r#"SELECT COUNT(*) AS num_items FROM "r" WHERE "r"."d" = 'a(b'"#)
        );
        assert_eq!(rewrite("select count(1) from (select a, 1 from t join u on t.x = u.x) s;").as_deref(), Some("select count(1) from t join u on t.x = u.x"));
    }

    /// Breaks when a list after the alias stops the count: over a `*` the
    /// statement then runs with the list and is a syntax error.
    #[test]
    fn a_column_list_after_the_alias_is_passed() {
        let columns_of = |name: &str| (name == "t").then(|| vec!["id".to_string(), "p".to_string()]);
        for alias in ["x(a)", "x (a)", "AS x(a, b);", "AS \"x\"(\"a b\")", "\"my x\" ( a )"] {
            let sql = format!("SELECT count(*) FROM (SELECT * FROM t WHERE id > 1) {alias}");
            assert_eq!(rewrite_known(&sql, &columns_of), Some(Ok("SELECT count(*) FROM t WHERE id > 1".to_string())), "{sql}");
        }
        // Left to its rows: more names than columns, or columns not known.
        for (inner, alias) in [("t", "x(a, b, c)"), ("u", "x(a)"), ("generate_series(1, 3)", "x(a)")] {
            let sql = format!("SELECT count(*) FROM (SELECT * FROM {inner}) {alias}");
            assert_eq!(rewrite_known(&sql, &columns_of), None, "{sql}");
            let (start, end, ..) = crate::core::rql::cte::next_derived_table(&sql).expect("a derived table");
            assert!(counts_all_of(&sql, start, end), "{sql}");
        }
        for rest in ["x(a) WHERE a > 1", "x(a), t", "x(a b)", "x()", "x(1)"] {
            assert_eq!(rewrite(&format!("SELECT count(*) FROM (SELECT * FROM t) {rest}")), None, "{rest}");
        }
    }

    #[test]
    fn a_count_whose_rows_the_inner_query_shapes_is_left() {
        for sql in [
            "SELECT count(*) FROM (SELECT * FROM t ORDER BY a LIMIT 10) s",
            "SELECT count(*) FROM (SELECT * FROM t OFFSET 5) s",
            "SELECT count(*) FROM (SELECT DISTINCT a FROM t) s",
            "SELECT count(*) FROM (SELECT a FROM t GROUP BY a) s",
            "SELECT count(*) FROM (SELECT max(a) FROM t) s",
            "SELECT count(*) FROM (SELECT generate_series(1, a) FROM t) s",
            "SELECT count(*) FROM (SELECT nextval('q') FROM t) s",
            "SELECT count(*) FROM (SELECT row_number() OVER () FROM t) s",
            "SELECT count(*) FROM (SELECT a FROM t UNION SELECT a FROM u) s",
            "SELECT count(*) FROM (SELECT a FROM t FOR UPDATE) s",
            "SELECT count(*) FROM (SELECT (SELECT 1) FROM t) s",
            "SELECT count(*) FROM (SELECT 1) s",
            "SELECT count(a) FROM (SELECT a FROM t) s",
            "SELECT count(*), 1 FROM (SELECT a FROM t) s",
            "SELECT count(*) FROM (SELECT a FROM t) s WHERE s.a > 1",
            "SELECT count(*) FROM (SELECT a FROM t) s JOIN u ON true",
            "SELECT count(*) FROM (SELECT a FROM t -- x\n) s",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }

    #[test]
    fn words_in_strings_and_nested_parentheses_are_not_clauses() {
        assert_eq!(
            rewrite("SELECT count(*) FROM (SELECT a FROM t WHERE b = 'LIMIT 1' AND c IN (SELECT c FROM u LIMIT 3) ORDER BY a) s").as_deref(),
            Some("SELECT count(*) FROM t WHERE b = 'LIMIT 1' AND c IN (SELECT c FROM u LIMIT 3)")
        );
    }

    #[test]
    fn a_derived_table_inside_is_left_whole() {
        // `count(*)` over pg_stat_activity was "relation '(VALUES' does not exist".
        assert_eq!(rewrite("SELECT count(*) FROM (SELECT * FROM (VALUES (1),(2)) AS v(x)) s"), None);
        assert_eq!(rewrite("SELECT count(*) FROM (SELECT x FROM ( SELECT 1 AS x ) q) s"), None);
    }
}

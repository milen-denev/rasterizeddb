//! The branches of a set operation, taken one at a time.
//!
//! The passes that make a query one the engine runs (a window over a join, a
//! `LATERAL` item, a derived table) read one `SELECT`: they look for its
//! `FROM`, its `WHERE`, its `ORDER BY`. Over the whole of `a UNION b` they
//! took the next branch's clause for this one's, or did not look into a
//! branch in parentheses. Here each branch goes through them as the query it
//! is, and the text is put together again.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::executor::{branches_of_unknown_type, set_op_branch_spans};
use crate::core::rql::join::{find_keyword, find_phrase};
use crate::core::sql_scan::{is_identifier_byte, matching_paren_at, skip_quoted, starts_with_keyword};

const OPERATORS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];

/// Whether a set operator's word is in `sql`, in a text or a bracket too:
/// one look over its bytes, asked of every statement.
pub(crate) fn may_be_one(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 1usize;
    while i + 5 < bytes.len() {
        let word: &[u8] = match (bytes[i] | 0x20, bytes[i + 1] | 0x20) {
            (b'u', b'n') => b"union",
            (b'i', b'n') => b"intersect",
            (b'e', b'x') => b"except",
            _ => {
                i += 1;
                continue;
            }
        };
        let end = i + word.len();
        if end < bytes.len()
            && bytes[i..end].eq_ignore_ascii_case(word)
            && !is_identifier_byte(bytes[i - 1])
            && !is_identifier_byte(bytes[end])
        {
            return true;
        }
        i += 1;
    }
    false
}

/// Where the set operation is in `sql`: all of a query, and in an `INSERT`
/// the query it stores. `None` when there is none at the top level.
fn range(sql: &str) -> Option<(usize, usize)> {
    if !may_be_one(sql) {
        return None;
    }
    let first = OPERATORS.iter().filter_map(|kw| find_keyword(sql, kw, 0)).min()?;
    let lead = sql.len() - sql.trim_start().len();
    let head = &sql[lead..];
    if head.starts_with('(') || starts_with_keyword(head, "SELECT") || starts_with_keyword(head, "VALUES") {
        return Some((lead, sql.len()));
    }
    if !starts_with_keyword(head, "INSERT") {
        return None;
    }
    let before = &sql[..first];
    let start = match ["SELECT", "VALUES"].iter().filter_map(|kw| find_keyword(before, kw, 0)).min() {
        Some(at) => at,
        // `INSERT INTO t (a) (SELECT …) UNION …`: its last bracket.
        None => last_bracket(before)?,
    };
    let end = [find_keyword(sql, "RETURNING", first), find_phrase(sql, &["ON", "CONFLICT"], first)]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(sql.len());
    Some((start, end))
}

/// Where the last bracket of `text` opens, when `text` ends with it.
fn last_bracket(text: &str) -> Option<usize> {
    let text = text.trim_end();
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let close = matching_paren_at(bytes, i)?;
            if close + 1 == bytes.len() {
                return Some(i);
            }
            i = close;
        }
        i += 1;
    }
    None
}

/// `query` with the text of each branch at `spans` replaced by the one in
/// `texts`, in brackets where it has clauses that the whole would take.
fn spliced(query: &str, spans: &[(usize, usize)], texts: &[Option<String>]) -> String {
    let mut out = String::with_capacity(query.len() + texts.iter().flatten().map(String::len).sum::<usize>());
    let mut copied = 0usize;
    for (&(start, end), text) in spans.iter().zip(texts) {
        let Some(text) = text else { continue };
        out.push_str(&query[copied..start]);
        let bracketed = query[..start].trim_end().ends_with('(') && query[end..].trim_start().starts_with(')');
        let own_clauses = || {
            OPERATORS.iter().chain(&["ORDER", "LIMIT", "OFFSET", "FETCH"]).any(|kw| find_keyword(text, kw, 0).is_some())
        };
        if !bracketed && own_clauses() {
            out.push('(');
            out.push_str(text);
            out.push(')');
        } else {
            out.push_str(text);
        }
        copied = end;
    }
    out.push_str(&query[copied..]);
    out
}

/// `rewrite` of each branch of the set operation `sql` is, or holds as an
/// `INSERT`'s query; of `sql` whole when it is none, or when no branch
/// changes.
pub(crate) fn each(sql: &str, rewrite: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    let Some((start, end)) = range(sql) else { return rewrite(sql) };
    let query = &sql[start..end];
    let spans = set_op_branch_spans(query);
    let texts: Vec<Option<String>> = spans.iter().map(|&(a, b)| each(&query[a..b], rewrite)).collect();
    if texts.iter().all(Option::is_none) {
        return rewrite(sql);
    }
    Some(format!("{}{}{}", &sql[..start], spliced(query, &spans, &texts), &sql[end..]))
}

/// `rewrite` of each branch of the set operation that `sql` ends with, after
/// a `WITH`, an `INSERT INTO …` or a `CREATE … AS` too. `None` when there is
/// none.
pub(crate) fn by_branch(
    sql: &str,
    rewrite: &dyn Fn(&str) -> Result<Option<String>, String>,
) -> Option<Result<Option<String>, String>> {
    if !may_be_one(sql) {
        return None;
    }
    let (start, end) = match range(sql) {
        Some(range) => range,
        None => {
            let first = OPERATORS.iter().filter_map(|kw| find_keyword(sql, kw, 0)).min()?;
            let before = &sql[..first];
            let start = find_keyword(before, "SELECT", 0).or_else(|| last_bracket(before))?;
            (start, sql.len())
        }
    };
    let query = &sql[start..end];
    let spans = set_op_branch_spans(query);
    if spans.len() < 2 {
        return None;
    }
    let mut texts = Vec::with_capacity(spans.len());
    for &(a, b) in &spans {
        match rewrite(&query[a..b]) {
            Ok(text) => texts.push(text.map(|t| t.trim_end().to_string())),
            Err(e) => return Some(Err(e)),
        }
    }
    if texts.iter().all(Option::is_none) {
        return Some(Ok(None));
    }
    Some(Ok(Some(format!("{}{}{}", &sql[..start], spliced(query, &spans, &texts), &sql[end..]))))
}

/// A `VALUES` list that is a branch, as the `SELECT` it means: the engine's
/// readers of a branch's types and rows know a `SELECT` alone. More than one
/// row is a derived table of them, as a group of branches in brackets is
/// written (`sql_scan::plain_branch_parentheses`). In a query in parentheses
/// (`FROM (VALUES (1) UNION VALUES (2)) v`) one that has an `ORDER BY` or a
/// `LIMIT` too, which only a `SELECT` is read with.
pub(crate) fn values_as_selects(sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"values") {
        return None;
    }
    let mut text = bare_values(sql).or_else(|| branches_as_selects(sql));
    // They nest: each round writes the outermost.
    while let Some(next) = inner_values_as_selects(text.as_deref().unwrap_or(sql)) {
        text = Some(next);
    }
    text
}

/// A statement that is a `VALUES` list in parentheses, without them.
fn bare_values(sql: &str) -> Option<String> {
    let whole = sql.trim().trim_end_matches(';').trim_end();
    let bare = crate::core::sql_scan::without_outer_parentheses(whole);
    (bare.len() < whole.len() && starts_with_keyword(bare, "VALUES")).then(|| bare.to_string())
}

/// `FROM ((VALUES …)) v` with one pair of parentheses less: the readers of a
/// query in parentheses know a list by the `VALUES` after the first. A
/// function's own pair (`f((VALUES (1)))`) is left.
fn without_a_pair(text: &super::whole_rows::Text<'_>) -> Vec<(usize, usize, String)> {
    const BEFORE: &[&str] = &[
        "FROM", "JOIN", "IN", "ANY", "SOME", "ALL", "EXISTS", "LATERAL", "AS", "MATERIALIZED", "SELECT", "DISTINCT", "WHERE", "AND", "OR",
        "NOT", "ON", "WHEN", "THEN", "ELSE", "HAVING", "BY", "RETURNING",
    ];
    let mut edits = Vec::new();
    for i in 1..text.t.len() {
        if !text.is(i + 1, "VALUES") || !text.paren(i) || !text.paren(i - 1) {
            continue;
        }
        let close = text.t[i].mate;
        let Some(last) = text.t.get(close).filter(|_| text.t[i - 1].mate == close + 1) else { continue };
        // (After a comma the first pair may be a row's: `VALUES (1), ((VALUES (2)))`.)
        if i == 1 || text.paren(i - 2) || text.is_any(i - 2, BEFORE) {
            edits.push((text.t[i].start, text.t[i].end, String::new()));
            edits.push((last.start, last.end, String::new()));
        }
    }
    edits
}

fn inner_values_as_selects(sql: &str) -> Option<String> {
    use super::whole_rows::Text;
    // Nearly every list ends here, before it is taken apart.
    let opens = |at: usize| ["VALUES", "WITH"].iter().any(|word| starts_with_keyword(sql[at + 1..].trim_start(), word));
    let mut brackets = memchr::memchr_iter(b'(', sql.as_bytes());
    if !(may_be_one(sql) && brackets.clone().next().is_some() || brackets.any(opens)) {
        return None;
    }
    let text = Text::new(sql)?;
    let mut edits = without_a_pair(&text);
    if !edits.is_empty() {
        return Some(super::whole_rows::with_edits(sql, edits));
    }
    for i in 1..text.t.len() {
        if !text.is(i, "VALUES") || !text.paren(i + 1) {
            continue;
        }
        let up = text.t[i].up;
        let Some(open) = text.t.get(up).filter(|_| text.paren(up)) else { continue };
        let close = open.mate;
        let branch = text.is_any(i - 1, &OPERATORS)
            || (i > 1 && text.is_any(i - 1, &["ALL", "DISTINCT"]) && text.is_any(i - 2, &OPERATORS));
        // (`(WITH q AS (…) VALUES …)`.)
        let after_with = || text.text(i - 1) == ")" && text.main(up + 1, close).is_some_and(|(_, main)| main == i);
        if !branch && i != up + 1 && !after_with() {
            continue;
        }
        let next = text.find(i + 1, close, &["UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH"]);
        if next.is_none() && !branch {
            continue;
        }
        if let Some(select) = values_as_select(text.span(i, next.unwrap_or(close)), edits.len()) {
            edits.push((text.t[i].start, text.t[next.unwrap_or(close) - 1].end, select));
        }
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
}

/// [`values_as_selects`] of the set operation that `sql` is or stores.
fn branches_as_selects(sql: &str) -> Option<String> {
    let (start, end) = range(sql)?;
    let query = &sql[start..end];
    let spans = set_op_branch_spans(query);
    let texts: Vec<Option<String>> =
        spans.iter().enumerate().map(|(n, &(a, b))| values_as_select(&query[a..b], n)).collect();
    if texts.iter().all(Option::is_none) {
        return None;
    }
    Some(format!("{}{}{}", &sql[..start], spliced(query, &spans, &texts), &sql[end..]))
}

/// The first branch of a set operation in parentheses, where it has a pair of
/// its own (`FROM ((SELECT … LIMIT 1) UNION ALL …) x`, `IN ((SELECT …) EXCEPT
/// …)`), as the derived table it means. The readers of a query in parentheses
/// know one by the `SELECT` or `WITH` after the first.
pub(crate) fn opening_branches(sql: &str) -> Option<String> {
    if !may_be_one(sql) || !sql.contains('(') {
        return None;
    }
    let text = super::whole_rows::Text::new(sql)?;
    let mut edits = Vec::new();
    for i in 0..text.t.len() {
        if !(text.paren(i) && text.paren(i + 1)) {
            continue;
        }
        let close = text.t[i + 1].mate;
        if close + 1 < text.t[i].mate && text.is_any(close + 1, &OPERATORS) {
            edits.push((text.t[i + 1].start, text.t[i + 1].end, "SELECT * FROM (".to_string()));
            edits.push((text.t[close].start, text.t[close].end, ") AS __rdb_first".to_string()));
        }
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
}

/// Each query of a `FROM` list that has no name (`FROM (SELECT …) WHERE …`,
/// as PostgreSQL has taken since 16) under the name PostgreSQL gives it.
pub(crate) fn unnamed_queries(sql: &str) -> Option<String> {
    use super::whole_rows::{CLAUSES, NO_ALIAS, Text};
    use crate::core::sql_scan::contains_ignore_ascii_case;
    // Nearly every statement ends here, before it is taken apart.
    let opens = |at: usize| {
        let inside = sql[at + 1..].trim_start();
        inside.starts_with("--") || inside.starts_with("/*") || ["SELECT", "VALUES", "WITH"].iter().any(|word| starts_with_keyword(inside, word))
    };
    if !memchr::memchr_iter(b'(', sql.as_bytes()).any(opens)
        || !contains_ignore_ascii_case(sql, b"from") && !contains_ignore_ascii_case(sql, b"using")
    {
        return None;
    }
    let text = Text::new(sql)?;
    let mut edits = Vec::new();
    let mut number = 0;
    for i in 1..text.t.len() {
        if !text.paren(i) || !text.is_any(i + 1, &["SELECT", "VALUES", "WITH"]) {
            continue;
        }
        let close = text.t[i].mate;
        let next = close + 1;
        // (`AS` is before a name, and `WITH` is no word after a query here.)
        let unnamed = matches!(text.text(next), "" | ")" | "," | ";")
            || !text.is(next, "AS") && (text.is_any(next, NO_ALIAS) || text.is_any(next, CLAUSES) || text.is(next, "WHEN"));
        let before = if text.is(i - 1, "LATERAL") { i.saturating_sub(2) } else { i - 1 };
        if !unnamed || !(text.text(before) == "," && crate::core::rql::subquery::after_comma_in_from_list(sql, text.t[before].end) || lists_tables(&text, before)) {
            continue;
        }
        let name = loop {
            let name = if number == 0 { "unnamed_subquery".to_string() } else { format!("unnamed_subquery_{number}") };
            number += 1;
            if !contains_ignore_ascii_case(sql, name.as_bytes()) {
                break name;
            }
        };
        edits.push((text.t[close].end, text.t[close].end, format!(" AS {name}")));
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
}

/// Whether the word at `at` opens a table of a query: a `JOIN`, a `USING` or
/// the `FROM` of a clause, not that of `extract(year FROM …)` or `IS DISTINCT
/// FROM`.
fn lists_tables(text: &super::whole_rows::Text, at: usize) -> bool {
    if text.is_any(at, &["JOIN", "USING"]) {
        return true;
    }
    if !text.is(at, "FROM") || at == 0 {
        return false;
    }
    if text.is(at - 1, "DISTINCT") && at > 1 && text.is_any(at - 2, &["IS", "NOT"]) {
        return false;
    }
    let up = text.t[at].up;
    text.t.get(up).is_none() || text.is_any(up + 1, &["SELECT", "WITH", "UPDATE", "DELETE", "INSERT"])
}

fn values_as_select(branch: &str, number: usize) -> Option<String> {
    if !starts_with_keyword(branch, "VALUES") {
        return None;
    }
    let select = crate::core::rql::cte::values_as_select(branch)?;
    Some(if find_keyword(&select, "UNION", 0).is_some() {
        format!("SELECT * FROM ({select}) __values{number}")
    } else {
        select
    })
}

/// The rows of `branch`, which `temp` holds under `labels`, read from it. Its
/// `NULL`s and quoted constants stay as written: they take the type the other
/// branches give the column, where a relation's column has one of its own.
fn read_from(branch: &str, temp: &str, alias: &str, labels: &[String]) -> String {
    use crate::core::rql::cte::{select_list_of, without_set_quantifier};
    let items = select_list_of(branch)
        .map(|list| crate::core::rql::lexer_ct::split_definitions(without_set_quantifier(list)))
        .unwrap_or_default();
    let values: Vec<Option<&str>> = items
        .iter()
        .map(|item| {
            let value = crate::core::rql::lexer_query::split_alias(item.trim()).0;
            let value = crate::core::sql_scan::without_outer_parentheses(value);
            let quoted = value.starts_with('\'') && skip_quoted(value.as_bytes(), 0) == Some(value.len());
            (quoted || value.eq_ignore_ascii_case("NULL")).then_some(value)
        })
        .collect();
    if values.len() != labels.len() || values.iter().all(Option::is_none) {
        return format!("SELECT * FROM {temp} {alias}");
    }
    let shown: Vec<String> = values
        .iter()
        .zip(labels)
        .map(|(value, label)| {
            let name = crate::core::rql::views::quote_ident(label);
            match value {
                Some(value) => format!("{value} AS {name}"),
                None => format!("{alias}.{name}"),
            }
        })
        .collect();
    format!("SELECT {} FROM {temp} {alias}", shown.join(", "))
}

/// Each branch of the set operation `sql` is, or holds, with its derived
/// tables, `LATERAL` items and computed windows made into relations, named in
/// `temps`; and then each whose column is of a type its text does not tell,
/// where another branch has a number or a timestamp, as a relation of its
/// rows. The columns of the whole are described and converted by those types:
/// unknown, a `bigint` went out under an `int4` description as NULL.
/// `None` when nothing changes.
pub(crate) async fn materialize(
    sql: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<String>, String> {
    use crate::core::rql::cte;

    let Some((start, end)) = range(sql) else { return Ok(None) };
    let mut query = sql[start..end].to_string();
    let spans = set_op_branch_spans(&query);
    let mut changed = false;
    let mut texts: Vec<Option<String>> = Vec::with_capacity(spans.len());
    for (n, &(a, b)) in spans.iter().enumerate() {
        let values = values_as_select(&query[a..b], n);
        let made = Box::pin(cte::materialize_derived(values.as_deref().unwrap_or(&query[a..b]), database, tx)).await?;
        let text = match made {
            Some(made) => {
                temps.extend(made.temps);
                Some(made.rewritten)
            }
            None => values,
        };
        changed |= text.is_some();
        texts.push(text);
    }
    if changed {
        query = spliced(&query, &spans, &texts);
    }
    // From the last one, so the places of those before it stay.
    for (n, (a, b)) in branches_of_unknown_type(&query, database, true).into_iter().rev() {
        let alias = format!("__ub{n}");
        match Box::pin(cte::materialize_query(&query[a..b], &alias, sql, database, tx)).await {
            Ok(temp) => {
                let labels = cte::relation_labels(&temp, database).unwrap_or_default();
                let read = read_from(&query[a..b], &temp, &alias, &labels);
                query = format!("{}{read}{}", &query[..a], &query[b..]);
                temps.push(temp);
                changed = true;
            }
            // The statement says what is wrong with it when it runs.
            Err(e) => log::debug!("a branch of a set operation was left as it is: {e}"),
        }
    }
    Ok(changed.then(|| format!("{}{}{}", &sql[..start], query, &sql[end..])))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_first_branch_in_parentheses_is_a_derived_table() {
        for (from, to) in [
            (
                "SELECT 1 FROM ((SELECT id FROM a LIMIT 1) UNION ALL (SELECT 2)) x",
                "SELECT 1 FROM (SELECT * FROM (SELECT id FROM a LIMIT 1) AS __rdb_first UNION ALL (SELECT 2)) x",
            ),
            (
                "SELECT 1 WHERE 1 IN (((SELECT 1) UNION SELECT 9) EXCEPT SELECT 2)",
                "SELECT 1 WHERE 1 IN (SELECT * FROM (SELECT * FROM (SELECT 1) AS __rdb_first UNION SELECT 9) AS __rdb_first EXCEPT SELECT 2)",
            ),
        ] {
            assert_eq!(opening_branches(from).as_deref(), Some(to), "{from}");
        }
        for sql in [
            "(SELECT 1 LIMIT 1) UNION SELECT 2",
            "SELECT ((SELECT 1)) UNION SELECT 2",
            "SELECT 1 FROM (SELECT 1 UNION (SELECT 2)) x",
            "SELECT ((1) + 2), '((SELECT 1) UNION SELECT 2)' UNION SELECT 1, ''",
        ] {
            assert_eq!(opening_branches(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_query_of_a_from_list_without_a_name_is_given_one() {
        for (sql, named) in [
            ("SELECT * FROM (SELECT 1)", "SELECT * FROM (SELECT 1) AS unnamed_subquery"),
            (
                "SELECT * FROM (SELECT 1 a) WHERE a IN (SELECT b FROM (VALUES (1), (2)) v(b))",
                "SELECT * FROM (SELECT 1 a) AS unnamed_subquery WHERE a IN (SELECT b FROM (VALUES (1), (2)) v(b))",
            ),
            (
                "SELECT 1 FROM t, (SELECT 1), LATERAL (SELECT t.a) JOIN (VALUES (1)) ON true",
                "SELECT 1 FROM t, (SELECT 1) AS unnamed_subquery, LATERAL (SELECT t.a) AS unnamed_subquery_1 JOIN (VALUES (1)) AS unnamed_subquery_2 ON true",
            ),
            (
                "SELECT x FROM (SELECT x FROM (SELECT 1 x) LIMIT 1) UNION SELECT 2",
                "SELECT x FROM (SELECT x FROM (SELECT 1 x) AS unnamed_subquery_1 LIMIT 1) AS unnamed_subquery UNION SELECT 2",
            ),
        ] {
            assert_eq!(unnamed_queries(sql).as_deref(), Some(named), "{sql}");
        }
        for sql in [
            "SELECT * FROM (SELECT 1) x, (SELECT 2) AS y",
            "SELECT extract(year FROM (SELECT now())), a IS DISTINCT FROM (SELECT 1) FROM t",
            "SELECT 1, (SELECT 2), 3 FROM t WHERE a IN (SELECT 1)",
            "SELECT trim((SELECT 'x') FROM (SELECT 'xa'))",
            "INSERT INTO t (SELECT 1)",
        ] {
            assert_eq!(unnamed_queries(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_set_operators_word_is_seen() {
        for yes in ["SELECT 1 UNION SELECT 2", "(SELECT 1) except (SELECT 2)", "SELECT 1 Intersect SELECT 1"] {
            assert!(may_be_one(yes), "{yes}");
        }
        for no in ["SELECT unions FROM t", "SELECT a FROM t WHERE x_union = 1", "UNION", "SELECT exception FROM t"] {
            assert!(!may_be_one(no), "{no}");
        }
    }

    #[test]
    fn each_branch_is_rewritten_alone() {
        let mark = |text: &str| (!text.contains("keep")).then(|| format!("{} LIMIT 1", text.trim()));
        assert_eq!(
            each("SELECT a FROM t UNION ALL SELECT keep FROM u ORDER BY 1", &mark).as_deref(),
            Some("(SELECT a FROM t LIMIT 1) UNION ALL SELECT keep FROM u ORDER BY 1")
        );
        assert_eq!(
            each("INSERT INTO x (a) (SELECT a FROM t) UNION SELECT b FROM u ON CONFLICT DO NOTHING", &mark).as_deref(),
            Some("INSERT INTO x (a) (SELECT a FROM t LIMIT 1) UNION (SELECT b FROM u LIMIT 1) ON CONFLICT DO NOTHING")
        );
        assert_eq!(each("SELECT keep FROM t UNION SELECT keep FROM u", &mark), None);
        assert_eq!(each("SELECT a", &mark).as_deref(), Some("SELECT a LIMIT 1"));
    }

    #[test]
    fn constants_of_a_branch_keep_no_type() {
        let labels = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        assert_eq!(
            read_from("SELECT f(a) x, NULL, ('b, c') AS d FROM t", "tmp", "__ub1", &labels(&["x", "?column?", "d"])),
            "SELECT __ub1.\"x\", NULL AS \"?column?\", 'b, c' AS \"d\" FROM tmp __ub1"
        );
        assert_eq!(read_from("SELECT f(a) FROM t", "tmp", "u", &labels(&["f"])), "SELECT * FROM tmp u");
        assert_eq!(read_from("SELECT t.*, NULL FROM t", "tmp", "u", &labels(&["a", "b", "c"])), "SELECT * FROM tmp u");
    }

    #[test]
    fn values_are_selects() {
        assert_eq!(
            values_as_selects("SELECT b FROM t UNION VALUES (6) ORDER BY 1").as_deref(),
            Some("SELECT b FROM t UNION SELECT 6 AS column1 ORDER BY 1")
        );
        assert_eq!(
            values_as_selects("VALUES (1, 'a'), (2, 'b') UNION ALL SELECT a, b FROM t").as_deref(),
            Some("SELECT * FROM (SELECT 1 AS column1, 'a' AS column2 UNION ALL SELECT 2, 'b') __values0 UNION ALL SELECT a, b FROM t")
        );
        for (sql, selects) in [
            (
                "SELECT * FROM (VALUES (1, 2) UNION ALL VALUES (2, 2.5)) s(i, b)",
                "SELECT * FROM (SELECT 1 AS column1, 2 AS column2 UNION ALL SELECT 2 AS column1, 2.5 AS column2) s(i, b)",
            ),
            (
                "SELECT * FROM (VALUES (1), (2) ORDER BY 1 DESC LIMIT 1) s",
                "SELECT * FROM (SELECT * FROM (SELECT 1 AS column1 UNION ALL SELECT 2) __values0 ORDER BY 1 DESC LIMIT 1) s",
            ),
            (
                "SELECT 1 WHERE 1 IN (WITH q AS (SELECT 1) VALUES (1) UNION SELECT 2)",
                "SELECT 1 WHERE 1 IN (WITH q AS (SELECT 1) SELECT 1 AS column1 UNION SELECT 2)",
            ),
            (
                "SELECT ARRAY(VALUES ((VALUES (1) LIMIT 1)) LIMIT 1)",
                "SELECT ARRAY(SELECT (SELECT 1 AS column1 LIMIT 1) AS column1 LIMIT 1)",
            ),
            ("((VALUES (1), (2)));", "VALUES (1), (2)"),
            ("SELECT * FROM (((VALUES (1), (2)))) v", "SELECT * FROM (VALUES (1), (2)) v"),
            ("WITH w AS ((VALUES (1))) SELECT 1 WHERE 1 IN ((VALUES (2)))", "WITH w AS (VALUES (1)) SELECT 1 WHERE 1 IN (VALUES (2))"),
        ] {
            assert_eq!(values_as_selects(sql).as_deref(), Some(selects), "{sql}");
        }
        for same in ["SELECT f((VALUES (1)))", "VALUES (1), ((VALUES (2)))", "SELECT * FROM (VALUES (1), (2)) v ORDER BY 1", "SELECT 1 WHERE 1 IN (VALUES (1), (2))", "INSERT INTO t VALUES (1)", "SELECT 'VALUES (1)' UNION SELECT 'b'", "INSERT INTO t VALUES (' union ')"] {
            assert_eq!(values_as_selects(same), None, "{same}");
        }
    }
}

//! A join condition whose operand is an expression, answered by the
//! column-to-column hash join the planner already has.
//!
//! The planner joins on equalities between two columns. An operand that is an
//! expression over one relation (`b.id::text`, `a.n + 1`, `lower(b.v)`) is
//! computed by a derived table standing in for that relation, so
//!
//! ```sql
//! SELECT * FROM t a JOIN u b ON a.g = b.id::text
//! ```
//!
//! is answered as
//!
//! ```sql
//! SELECT a."id", a."g", b."id", b."v" FROM t a
//!   JOIN (SELECT "id", "v", b.id::text AS __j0 FROM u b) b ON a.g = b.__j0
//! ```
//!
//! The derived table has the relation's rows and columns plus the computed
//! one, under the relation's own label, so every other reference reads as it
//! did. A `*` or `b.*` is expanded so the computed column is not shown. It was
//! refused ("column 'id::text' not found in relation 'b'").
//!
//! Left alone, keeping what it did before: an `OR`, an operand reading two
//! relations, a relation whose columns are not known here (a CTE, a derived
//! table), a comma-separated `FROM`, and a statement other than `SELECT`.

use crate::core::rql::join::{find_keyword, parse_from_clause, split_conjuncts};
use crate::core::rql::window_join::{is_bare_reference, matching_paren, replace_references};

const CLAUSE_ENDS: &[&str] = &[
    "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT",
];

const JOIN_WORDS: &[&str] = &["LEFT", "RIGHT", "FULL", "INNER", "CROSS", "OUTER", "NATURAL"];

/// The rewritten statement, or `None` when `sql` has no join operand to
/// compute or cannot be rewritten faithfully.
pub(crate) fn rewrite_statement(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    rewrite(sql, columns_of, false)
}

/// [`rewrite_statement`] of a client's whole statement: a derived table has
/// the columns of its relation that the statement names, and all of them only
/// where it reads whole rows ([`named_of`]). What the statement reads is
/// asked of its role by this text: with every column listed, a role granted
/// some of them was refused for one it never named.
pub(crate) fn rewrite_client_statement(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    rewrite(sql, columns_of, true)
}

fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>, named_only: bool) -> Option<String> {
    if !sql.to_ascii_uppercase().contains("JOIN") {
        return None;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if crate::core::rql::cte::has_with_clause(trimmed) {
        return None;
    }
    rewrite_select(trimmed, columns_of, named_only)
}

/// Those of `columns`, the relation's that `sql` calls `label`, that `sql`
/// may read: every one that a word of it spells, whatever that word stands
/// for. All of them where it has a `*` (`count(*)` aside) or may read a whole
/// row (`row_to_json(b)`): where the label stands without a `.` behind it
/// anywhere but where it is given.
fn named_of(sql: &str, label: &str, columns: &[String]) -> Vec<String> {
    use crate::core::rql::lock_set::{Tok, named_words, tokens_spanned, word_text};
    use crate::core::rql::nullable::TICK_DIGIT_PREFIX;
    let (toks, _) = tokens_spanned(sql);
    let labels = toks
        .iter()
        .enumerate()
        .filter(|(i, t)| {
            matches!(t, Tok::Word { text, quoted } if word_text(text, *quoted).eq_ignore_ascii_case(label))
                && toks.get(i + 1) != Some(&Tok::Punct('.'))
        })
        .count();
    if labels != 1 || crate::pgwire::privilege_statements::star_outside_count(sql) {
        return columns.to_vec();
    }
    let plain = |name: &str| name.replace(crate::core::sql_scan::SPACE_IN_NAME, " ");
    let words: Vec<String> = named_words(sql).into_iter().filter(|w| !w.alias).map(|w| plain(&w.name)).collect();
    let named = |column: &str| words.iter().any(|w| w.eq_ignore_ascii_case(&plain(column)));
    columns
        .iter()
        .filter(|c| {
            named(c)
                // A time column's 100 ns digit goes with it.
                || crate::core::rql::nullable::is_tick_digit(c) && named(&c[TICK_DIGIT_PREFIX.len()..])
                || c.as_str() == crate::core::rql::row_version::COLUMN && named("xmin")
        })
        .cloned()
        .collect()
}

fn starts_with_word(text: &str, word: &str) -> bool {
    let t = text.trim_start();
    t.get(..word.len()).is_some_and(|h| h.eq_ignore_ascii_case(word))
        && !t[word.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
}

fn rewrite_select(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>, named_only: bool) -> Option<String> {
    crate::core::stack_limit::must();
    if !starts_with_word(sql, "SELECT") {
        return None;
    }
    let lead = sql.len() - sql.trim_start().len();
    let list_at = lead + "SELECT".len();
    let from_at = find_keyword(sql, "FROM", list_at)?;
    let source_at = from_at + "FROM".len();
    let source_end = CLAUSE_ENDS
        .iter()
        .filter_map(|w| find_keyword(sql, w, source_at))
        .min()
        .unwrap_or(sql.len());
    let source = &sql[source_at..source_end];

    // A `FROM` that is one derived table (a window over a join, rewritten
    // first): its own `SELECT` is where the join is.
    if find_keyword(source, "JOIN", 0).is_none() {
        let t = source.trim_start();
        if !t.starts_with('(') {
            return None;
        }
        let open = source.len() - t.len();
        let close = matching_paren(source, open)?;
        let inner = rewrite_select(&source[open + 1..close], columns_of, named_only)?;
        return Some(format!(
            "{}{}{}{}",
            &sql[..source_at],
            &source[..open + 1],
            inner,
            &sql[source_at + close..]
        ));
    }
    // `FROM a, b, c LEFT JOIN x ON x.k = <expression over a>` (a correlated
    // subquery's `LATERAL` item over a comma join, TPC-H Q17 and Q21): the
    // commas as the cross joins they are, which the planner keys from the
    // WHERE as it keys a comma join. Left as it was, the operand was never
    // computed and the join tested every pair (past its memory budget).
    // Only when something is computed: otherwise the text stays as written.
    let pieces = crate::core::rql::lexer_ct::split_definitions(source);
    if pieces.len() > 1 {
        // `a, b RIGHT JOIN c` pads `c`'s unmatched rows once for every row
        // of `a`; `(a CROSS JOIN b) RIGHT JOIN c` once.
        if pieces.iter().any(|p| p.trim().is_empty())
            || ["RIGHT", "FULL"].iter().any(|w| find_keyword(source, w, 0).is_some())
        {
            return None;
        }
        let crossed = pieces.iter().map(|p| p.trim()).collect::<Vec<_>>().join(" CROSS JOIN ");
        let respelled = format!("{} {} {}", &sql[..source_at], crossed, &sql[source_end..]);
        return rewrite_select(&respelled, columns_of, named_only);
    }

    // The relations, in order, and where each one's text and `ON` are.
    let relations = parse_from_clause(source.trim()).ok()?;
    let segments = segments(source)?;
    if segments.len() != relations.len() {
        return None;
    }
    let known: Vec<(String, Option<Vec<String>>)> =
        relations.iter().map(|r| (r.label.clone(), columns_of(&r.table))).collect();
    let all_known: Vec<(String, Vec<String>)> =
        known.iter().filter_map(|(l, c)| c.clone().map(|c| (l.clone(), c))).collect();

    // Each relation's computed operands, and each ON condition rewritten.
    let mut computed: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    let mut conditions: Vec<Option<String>> = vec![None; relations.len()];
    let mut next = 0usize;
    for (i, segment) in segments.iter().enumerate() {
        let Some((_, on)) = segment.on else { continue };
        let condition = &source[on.0..on.1];
        if find_keyword(condition, "OR", 0).is_some() {
            continue;
        }
        let mut terms = Vec::new();
        let mut changed = false;
        for term in split_conjuncts(condition) {
            let term = term.trim();
            let Some(eq) = top_level_equals(term) else {
                terms.push(term.to_string());
                continue;
            };
            let sides = [term[..eq].trim(), term[eq + 1..].trim()];
            // `x = ANY (b.arr)` is a quantified comparison, not an equality
            // with an operand to compute: as `b.__j0 = ANY (b.arr)` its
            // derived table failed ("function 'ANY' is not supported yet").
            if sides.iter().any(|side| ["ANY", "SOME", "ALL"].iter().any(|q| starts_with_word(side, q))) {
                terms.push(term.to_string());
                continue;
            }
            let owners = sides.map(|side| owner(side, &all_known));
            let mut rewritten = [sides[0].to_string(), sides[1].to_string()];
            for k in 0..2 {
                let (Some(rel), Some(other)) = (owners[k], owners[1 - k]) else { continue };
                if rel == other || is_bare_reference(sides[k]) || known[rel].1.is_none() {
                    continue;
                }
                // Not a name a relation already has: one materialised from an
                // earlier rewrite carries its `__j0` (`lateral`, two items
                // keyed on one outer relation).
                let taken = |n: &str| all_known.iter().any(|(_, cols)| cols.iter().any(|c| c.eq_ignore_ascii_case(n)));
                let name = loop {
                    let candidate = format!("__j{next}");
                    next += 1;
                    if !taken(&candidate) {
                        break candidate;
                    }
                };
                computed[rel].push(format!("{} AS {name}", sides[k]));
                rewritten[k] = format!("{}.{name}", relations[rel].label);
                changed = true;
            }
            terms.push(format!("{} = {}", rewritten[0], rewritten[1]));
        }
        if changed {
            conditions[i] = Some(terms.join(" AND "));
        }
    }
    if computed.iter().all(|c| c.is_empty()) {
        return None;
    }

    // The source, each relation with computed operands as a derived table.
    let mut out_source = String::with_capacity(source.len() + 64);
    let mut copied = 0usize;
    for (i, segment) in segments.iter().enumerate() {
        if !computed[i].is_empty() {
            let mut columns = known[i].1.clone()?;
            if named_only {
                columns = named_of(sql, &relations[i].label, &columns);
            }
            // A hidden column the copy carries (a time column's 100 ns
            // digit, `cte::carried_hidden_columns`) is not a select item by
            // its name: read as a value, and named as it was. (Not a row's
            // version: `cte::whole_rows_with_hidden`.)
            let mut items: Vec<String> = columns
                .iter()
                .filter(|c| *c != crate::core::rql::row_version::COLUMN)
                .map(|c| {
                    if crate::core::rql::nullable::is_hidden(c) {
                        format!("CAST({}.{} AS smallint) AS {}", relations[i].label, quote(c), quote(c))
                    } else {
                        quote(c)
                    }
                })
                .collect();
            items.extend(computed[i].iter().cloned());
            let span = &source[segment.relation.0..segment.relation.1];
            out_source.push_str(&source[copied..segment.relation.0]);
            out_source.push_str(&span[..span.len() - span.trim_start().len()]);
            out_source.push_str(&format!("(SELECT {} FROM {}) {}", items.join(", "), span.trim(), relations[i].label));
            out_source.push_str(&span[span.trim_end().len()..]);
            copied = segment.relation.1;
        }
        if let (Some(condition), Some((_, on))) = (&conditions[i], segment.on) {
            let span = &source[on.0..on.1];
            out_source.push_str(&source[copied..on.0]);
            out_source.push_str(&span[..span.len() - span.trim_start().len()]);
            out_source.push_str(condition);
            out_source.push_str(&span[span.trim_end().len()..]);
            copied = on.1;
        }
    }
    out_source.push_str(&source[copied..]);

    // `*` and `x.*` without the computed columns.
    let list = &sql[list_at..from_at];
    let items = crate::core::rql::lexer_ct::split_definitions(list);
    let mut out_items = Vec::with_capacity(items.len());
    for raw in &items {
        let raw = raw.trim();
        let qualifier = if raw == "*" {
            Some(None)
        } else {
            raw.strip_suffix(".*").map(|q| Some(q.trim().trim_matches('"')))
        };
        let Some(qualifier) = qualifier else {
            out_items.push(raw.to_string());
            continue;
        };
        let mut expanded = Vec::new();
        for (i, (label, columns)) in known.iter().enumerate() {
            if qualifier.is_some_and(|q| !q.eq_ignore_ascii_case(label)) {
                continue;
            }
            if computed[i].is_empty() && qualifier.is_some() {
                expanded.push(raw.to_string());
                continue;
            }
            // Not the hidden columns the copy carries beside them (a time
            // column's 100 ns digit): a star never shows those.
            for c in columns.as_ref()?.iter().filter(|c| !crate::core::rql::nullable::is_hidden(c)) {
                expanded.push(format!("{label}.{}", quote(c)));
            }
        }
        if expanded.is_empty() {
            return None;
        }
        out_items.push(expanded.join(", "));
    }
    Some(format!(
        "{} {} FROM {}{}{}",
        &sql[..list_at],
        out_items.join(", "),
        out_source.trim(),
        if source_end < sql.len() { " " } else { "" },
        sql[source_end..].trim_start()
    ))
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The one relation `side` reads, by index into `known`'s labels; `None` for
/// none, two or more, or a reference it cannot place.
fn owner(side: &str, known: &[(String, Vec<String>)]) -> Option<usize> {
    let mut refs = Vec::new();
    replace_references(side, known, &mut refs)?;
    let mut owner: Option<usize> = None;
    for r in &refs {
        let label = r.rsplit_once('.').map(|(l, _)| l)?;
        let at = known.iter().position(|(l, _)| l.eq_ignore_ascii_case(label))?;
        if owner.is_some_and(|o| o != at) {
            return None;
        }
        owner = Some(at);
    }
    owner
}

/// The position of a top-level `=` that is the equality operator itself.
fn top_level_equals(term: &str) -> Option<usize> {
    let bytes = term.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut found = None;
    for (i, &c) in bytes.iter().enumerate() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b'=' if depth == 0 => {
                    let before = i.checked_sub(1).map(|p| bytes[p]);
                    let after = bytes.get(i + 1).copied();
                    if matches!(before, Some(b'<' | b'>' | b'!' | b'=')) || matches!(after, Some(b'=' | b'>')) {
                        return None;
                    }
                    // One in a `CASE … END` compares nothing of the term's.
                    if found.is_some() || crate::core::rql::join::in_a_case(term, i) {
                        return None;
                    }
                    found = Some(i);
                }
                b'<' | b'>' if depth == 0 && bytes.get(i + 1) != Some(&b'=') => return None,
                _ => {}
            },
        }
    }
    found
}

/// Where one relation of a `FROM` is: its own text, and its `ON` condition
/// (the keyword's position and the condition's span).
struct Segment {
    relation: (usize, usize),
    on: Option<(usize, (usize, usize))>,
}

/// The relations of a join source, in order. `None` for a shape this does
/// not read (`USING`, `NATURAL`).
fn segments(source: &str) -> Option<Vec<Segment>> {
    // Each JOIN keyword and where its phrase (`LEFT OUTER JOIN`) begins.
    let mut joins: Vec<(usize, usize)> = Vec::new();
    let mut from = 0;
    while let Some(at) = find_keyword(source, "JOIN", from) {
        let mut start = at;
        loop {
            let head = source[..start].trim_end();
            let word_at = head
                .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .map_or(0, |p| p + head[p..].chars().next().map_or(1, char::len_utf8));
            let word = &head[word_at..];
            if JOIN_WORDS.iter().any(|w| word.eq_ignore_ascii_case(w)) {
                if word.eq_ignore_ascii_case("NATURAL") {
                    return None;
                }
                start = word_at;
            } else {
                break;
            }
        }
        joins.push((start, at + "JOIN".len()));
        from = at + "JOIN".len();
    }
    let mut out = Vec::with_capacity(joins.len() + 1);
    out.push(Segment { relation: (0, joins.first()?.0), on: None });
    for (k, &(_, body_at)) in joins.iter().enumerate() {
        let end = joins.get(k + 1).map_or(source.len(), |j| j.0);
        let body = &source[body_at..end];
        if find_keyword(body, "USING", 0).is_some() {
            return None;
        }
        match find_keyword(body, "ON", 0) {
            Some(on) => out.push(Segment {
                relation: (body_at, body_at + on),
                on: Some((body_at + on, (body_at + on + "ON".len(), end))),
            }),
            None => out.push(Segment { relation: (body_at, end), on: None }),
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(table: &str) -> Option<Vec<String>> {
        match table {
            "t" => Some(vec!["id".into(), "g".into(), "n".into()]),
            "u" => Some(vec!["id".into(), "v".into()]),
            "w" => Some(vec!["k".into()]),
            _ => None,
        }
    }

    #[test]
    fn an_expression_operand_is_a_derived_table_column() {
        assert_eq!(
            rewrite_statement("SELECT a.id, b.id FROM t a JOIN u b ON a.g = b.id::text ORDER BY 1, 2", &columns).unwrap(),
            "SELECT a.id, b.id FROM t a JOIN (SELECT \"id\", \"v\", b.id::text AS __j0 FROM u b) b ON a.g = b.__j0 ORDER BY 1, 2"
        );
        // The left relation, an outer join, and a second key with a filter.
        assert_eq!(
            rewrite_statement(
                "SELECT * FROM t a LEFT JOIN u b ON a.n + 1 = b.id AND a.g = lower(b.v) AND b.v <> 'z' WHERE a.id > 1",
                &columns
            )
            .unwrap(),
            "SELECT a.\"id\", a.\"g\", a.\"n\", b.\"id\", b.\"v\" FROM (SELECT \"id\", \"g\", \"n\", a.n + 1 AS __j0 FROM t a) a \
             LEFT JOIN (SELECT \"id\", \"v\", lower(b.v) AS __j1 FROM u b) b ON a.__j0 = b.id AND a.g = b.__j1 AND b.v <> 'z' WHERE a.id > 1"
        );
        // `b.*` loses the computed column; `a.*` is left as written.
        assert_eq!(
            rewrite_statement("SELECT a.*, b.* FROM t a JOIN u b ON a.id = CAST(b.v AS int)", &columns).unwrap(),
            "SELECT a.*, b.\"id\", b.\"v\" FROM t a JOIN (SELECT \"id\", \"v\", CAST(b.v AS int) AS __j0 FROM u b) b ON a.id = b.__j0"
        );
        // A third relation after the rewritten one keeps its condition.
        assert_eq!(
            rewrite_statement("SELECT a.id FROM t a JOIN u b ON a.g = b.id::text JOIN w ON w.k = a.id", &columns).unwrap(),
            "SELECT a.id FROM t a JOIN (SELECT \"id\", \"v\", b.id::text AS __j0 FROM u b) b ON a.g = b.__j0 JOIN w ON w.k = a.id"
        );
    }

    /// A comma join before the computed operand: the commas as the cross
    /// joins they are (a correlated subquery's key over TPC-H Q21's
    /// `supplier, lineitem l1, …`). Not before a RIGHT or FULL join, and not
    /// with nothing to compute.
    #[test]
    fn a_comma_join_is_read_as_cross_joins() {
        assert_eq!(
            rewrite_statement("SELECT a.id FROM w, t a, u b LEFT JOIN t c ON c.g = coalesce(a.id::text, 'n') WHERE w.k = a.id", &columns)
                .unwrap(),
            "SELECT a.id FROM (SELECT \"id\", \"g\", \"n\", coalesce(a.id::text, 'n') AS __j0 FROM t a) a CROSS JOIN u b \
             LEFT JOIN t c ON c.g = a.__j0 WHERE w.k = a.id"
                .replace("FROM (SELECT", "FROM w CROSS JOIN (SELECT")
        );
        for sql in [
            "SELECT a.id FROM w, t a, u b WHERE w.k = a.id",
            "SELECT a.id FROM w, t a RIGHT JOIN u b ON b.v = a.id::text",
        ] {
            assert_eq!(rewrite_statement(sql, &columns), None, "{sql}");
        }
    }

    /// A client's statement: the columns it names, and every one where it
    /// reads whole rows.
    #[test]
    fn a_clients_derived_table_has_the_columns_it_names() {
        let derived = |sql: &str| {
            let text = rewrite_client_statement(sql, &columns).unwrap_or_else(|| panic!("{sql}"));
            let from = text.find("(SELECT ").unwrap() + "(SELECT ".len();
            text[from..from + text[from..].find(" AS __j0").unwrap()].to_string()
        };
        for (sql, expected) in [
            ("SELECT x.id FROM t x JOIN w ON w.k = x.n + 1 ORDER BY 1", "\"id\", \"n\", x.n + 1"),
            ("SELECT count(*) FROM t x JOIN w ON w.k = x.n + 1", "\"n\", x.n + 1"),
            ("SELECT x.id AS g FROM t x JOIN w ON w.k = x.n + 1", "\"id\", \"n\", x.n + 1"),
            ("SELECT id FROM t JOIN w ON w.k = t.n + 1 WHERE \"g\" = 'a'", "\"id\", \"g\", \"n\", t.n + 1"),
            ("SELECT 1 FROM t x JOIN w ON w.k = x.n + 1 WHERE EXISTS (SELECT 1 FROM u WHERE v = G)", "\"g\", \"n\", x.n + 1"),
        ] {
            assert_eq!(derived(sql), expected, "{sql}");
        }
        for sql in [
            "SELECT * FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT x.* FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT count(x.*) FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT row_to_json(x) FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT 1 FROM t x JOIN w ON w.k = x.n + 1 WHERE x IS NOT NULL",
        ] {
            assert_eq!(derived(sql), "\"id\", \"g\", \"n\", x.n + 1", "{sql}");
        }
        // What it hides goes with the column it belongs to.
        let hidden = |_: &str| Some(vec!["k".to_string(), "at".into(), "o".into(), "__t7_at".into(), "__row_version".into()]);
        let text = rewrite_client_statement("SELECT x.at FROM q x JOIN r y ON y.k = x.k + 1", &hidden).unwrap();
        assert!(text.contains("__t7_at") && !text.contains("__row_version") && !text.contains("\"o\""), "{text}");
    }

    #[test]
    fn what_it_cannot_rewrite_faithfully_is_left_alone() {
        for sql in [
            "SELECT a.id FROM t a JOIN u b ON a.id = b.id",
            "SELECT a.id FROM t a JOIN u b ON a.id = b.id::int OR a.g = b.v",
            "SELECT a.id FROM t a JOIN u b ON a.n + b.id = 3",
            "SELECT a.id FROM t a JOIN x b ON a.g = b.id::text",
            "SELECT a.id FROM t a JOIN u b USING (id)",
            "SELECT a.id FROM t a JOIN u b ON a.id < b.id + 1",
            "SELECT a.id FROM t a JOIN u b ON b.id::text = '3' AND a.id = b.id",
            "WITH c AS (SELECT 1) SELECT a.id FROM t a JOIN u b ON a.g = b.id::text",
            "UPDATE t SET n = 1 FROM u b WHERE t.g = b.id::text",
        ] {
            assert!(rewrite_statement(sql, &columns).is_none(), "{sql}");
        }
    }
}

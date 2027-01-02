//! A window function over a join, answered by the single-table windows the
//! scan already has, over a derived table.
//!
//! PostgreSQL evaluates `FROM` (the join) and `WHERE` before any window, so
//!
//! ```sql
//! SELECT a.id, rank() OVER (PARTITION BY a.g ORDER BY b.w) FROM a JOIN b ON … WHERE … ORDER BY 2
//! ```
//!
//! is answered as
//!
//! ```sql
//! SELECT __w0 AS "id", rank() OVER (PARTITION BY __w1 ORDER BY __w2) AS "rank"
//!   FROM (SELECT a.id AS __w0, a.g AS __w1, b.w AS __w2 FROM a JOIN b ON … WHERE …) __w
//!  ORDER BY 2
//! ```
//!
//! Every column the select list and the `ORDER BY` read is exposed by the
//! inner query once; the outer one computes the windows and keeps the output
//! names PostgreSQL gives the items. It was refused ("could not be read as an
//! expression over this join").
//!
//! Left alone, and so keeping the refusal it had: a `*`, a `GROUP BY` or
//! `HAVING` (windows over groups), a set operation, a row lock, a relation
//! whose columns are not known here (a CTE or a derived table, not yet
//! materialised), or a bare column name two relations share.

use crate::core::rql::join::{find_keyword, find_phrase};

/// Words that are never a column here, whatever a table names its columns:
/// the window clause's own vocabulary and the operators a select item uses.
const KEYWORDS: &[&str] = &[
    "AND", "AS", "ASC", "BETWEEN", "BY", "CASE", "CAST", "CURRENT", "DESC", "DISTINCT", "ELSE", "END", "EXCLUDE",
    "FALSE", "FILTER", "FIRST", "FOLLOWING", "FROM", "GROUPS", "IN", "INTERVAL", "IS", "LAST", "LIKE", "ILIKE", "NOT",
    "NULL", "NULLS", "OR", "ORDER", "OTHERS", "OVER", "PARTITION", "PRECEDING", "RANGE", "ROW", "ROWS", "THEN", "TIES",
    "TRUE", "UNBOUNDED", "USING", "WHEN", "WHERE",
];

/// The rewritten statement, or `None` when `sql` is not a window over a join
/// or cannot be rewritten faithfully. `columns_of` names a relation's
/// columns, `None` for one it does not know.
pub(crate) fn rewrite_statement(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    if next_over(sql, 0).is_none() {
        return None;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if crate::core::rql::cte::has_with_clause(trimmed) {
        // A CTE's columns are not known before it is materialised.
        return None;
    }
    // Of a set operation its first branch: each later one is read as a
    // statement of its own and is rewritten there.
    let operator = ["UNION", "INTERSECT", "EXCEPT"].iter().filter_map(|w| find_keyword(trimmed, w, 0)).min();
    if let Some(at) = operator {
        let branch = rewrite_select(trimmed[..at].trim_end(), columns_of)?;
        return Some(format!("{branch} {}", &trimmed[at..]));
    }
    rewrite_select(trimmed, columns_of)
}

fn strip_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let t = text.trim_start();
    let head = t.get(..word.len())?;
    if !head.eq_ignore_ascii_case(word) {
        return None;
    }
    let rest = &t[word.len()..];
    (rest.is_empty() || rest.starts_with(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))).then(|| rest.trim_start())
}

fn rewrite_select(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let after_select = strip_word(sql, "SELECT")?;
    let (distinct, after_distinct) = match strip_word(after_select, "DISTINCT") {
        Some(rest) if strip_word(rest, "ON").is_some() => return None,
        Some(rest) => (true, rest),
        None => (false, after_select),
    };
    let list_at = sql.len() - after_distinct.len();
    let from_at = find_keyword(sql, "FROM", list_at)?;
    let list = &sql[list_at..from_at];
    for word in ["UNION", "INTERSECT", "EXCEPT", "FOR", "GROUP", "HAVING", "WINDOW"] {
        if find_keyword(sql, word, from_at).is_some() {
            return None;
        }
    }
    let order_at = find_phrase(sql, &["ORDER", "BY"], from_at);
    let tail_at = ["LIMIT", "OFFSET", "FETCH"]
        .iter()
        .filter_map(|w| find_keyword(sql, w, order_at.unwrap_or(from_at)))
        .min()
        .unwrap_or(sql.len());
    let body_end = order_at.unwrap_or(tail_at).min(tail_at);
    let body = sql[from_at + "FROM".len()..body_end].trim();
    let order_text = order_at.filter(|&at| at < tail_at).map(|at| {
        let after = &sql[at + "ORDER".len()..];
        let by = after.len() - after.trim_start().len() + "BY".len();
        &sql[at + "ORDER".len() + by..tail_at]
    });
    let tail = sql[tail_at..].trim();
    if next_over(list, 0).is_none() && order_text.is_none_or(|o| next_over(o, 0).is_none()) {
        return None;
    }

    // A window's `PARTITION BY` or `ORDER BY` term that is an expression
    // (`PARTITION BY n % 2`, `ORDER BY lower(g)`) is computed by the inner
    // query as a column of its own: the scan's windows read columns only.
    // The names go on after those the statement has: it may read a derived
    // table an earlier pass wrote, whose columns are `__w0`, `__w1`, … too,
    // and a term named `__w0` as one of them took that column's values.
    let base = first_free(sql);
    let mut refs: Vec<String> = vec![String::new(); base];
    let list = lifted_terms(list, &mut refs, &next_over)?;
    let list = list.as_str();
    let order_text = match order_text {
        Some(text) => Some(lifted_terms(text, &mut refs, &next_over)?),
        None => None,
    };
    let order_text = order_text.as_deref();
    let computed = refs.len() > base;

    // The source: a join, or one table whose windows need such a column;
    // every relation a table with known columns.
    let source_end = find_keyword(body, "WHERE", 0).unwrap_or(body.len());
    let source = &body[..source_end];
    if !computed
        && find_keyword(source, "JOIN", 0).is_none()
        && !crate::core::rql::lexer_ct::split_definitions(source).len().gt(&1)
    {
        return None;
    }
    let relations = crate::core::rql::join::parse_from_clause(source.trim()).ok()?;
    let mut known: Vec<(String, Vec<String>)> = Vec::with_capacity(relations.len());
    for r in &relations {
        known.push((r.label.clone(), columns_of(&r.table)?));
    }

    let items = crate::core::rql::lexer_ct::split_definitions(list);
    let mut outer_items = Vec::with_capacity(items.len());
    let mut output_names: Vec<String> = Vec::with_capacity(items.len());
    for raw in &items {
        let raw = raw.trim();
        // `*` and `x.*`: each column of the relations they name, in order,
        // under its own name, as PostgreSQL expands them.
        let star = if raw == "*" {
            Some(None)
        } else {
            raw.strip_suffix(".*").map(|q| Some(q.trim().trim_matches('"')))
        };
        if let Some(qualifier) = star {
            let mut any = false;
            for (label, columns) in &known {
                if qualifier.is_some_and(|q| !q.eq_ignore_ascii_case(label)) {
                    continue;
                }
                any = true;
                for column in columns {
                    let at = slot(&mut refs, format!("{label}.{column}"));
                    output_names.push(column.clone());
                    outer_items.push(format!("__w{at} AS {}", quote(column)));
                }
            }
            if !any {
                return None;
            }
            continue;
        }
        let (expr, alias) = split_alias(raw);
        let rewritten = replace_references(expr, &known, &mut refs)?;
        let name = match alias {
            Some(alias) => {
                output_names.push(alias.trim_matches('"').to_string());
                alias.to_string()
            }
            None => {
                // A window or filtered aggregate is named after its function
                // (`rank`, `sum`), as PostgreSQL's FigureColname does.
                let name = super::distinct_on::figure_name(expr);
                output_names.push(name.clone());
                quote(&name)
            }
        };
        outer_items.push(format!("{rewritten} AS {name}"));
    }
    // A sort term that is an output name alone names the output column, as
    // in PostgreSQL, even where an input column has that name too.
    let order = match order_text {
        Some(text) => {
            let mut terms = Vec::new();
            for term in crate::core::rql::lexer_ct::split_definitions(text) {
                let term = term.trim();
                let head_end = term.find(char::is_whitespace).unwrap_or(term.len());
                let (head, modifiers) = term.split_at(head_end);
                let only_modifiers = modifiers.split_whitespace().all(|w| {
                    ["ASC", "DESC", "NULLS", "FIRST", "LAST"].iter().any(|m| w.eq_ignore_ascii_case(m))
                });
                let names_output = output_names.iter().any(|n| n.eq_ignore_ascii_case(head.trim_matches('"')));
                terms.push(if names_output && only_modifiers {
                    term.to_string()
                } else {
                    replace_references(term, &known, &mut refs)?
                });
            }
            Some(terms.join(", "))
        }
        None => None,
    };
    if refs.len() == base {
        return None;
    }
    let inner: Vec<String> = refs.iter().enumerate().skip(base).map(|(i, r)| format!("{r} AS __w{i}")).collect();
    let mut out = format!(
        "SELECT {}{} FROM (SELECT {} FROM {}) __w",
        if distinct { "DISTINCT " } else { "" },
        outer_items.join(", "),
        inner.join(", "),
        body
    );
    if let Some(order) = order {
        out.push_str(" ORDER BY ");
        out.push_str(order.trim());
    }
    if !tail.is_empty() {
        out.push(' ');
        out.push_str(tail);
    }
    Some(out)
}

/// The first `N` whose `__wN`, and every later one, `sql` does not hold.
fn first_free(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut free = 0;
    for at in memchr::memmem::find_iter(bytes, b"__w") {
        let digits = bytes[at + 3..].iter().take_while(|b| b.is_ascii_digit()).count();
        // A longer number is no name of these passes.
        if (1..=4).contains(&digits)
            && let Ok(n) = sql[at + 3..at + 3 + digits].parse::<usize>()
        {
            free = free.max(n + 1);
        }
    }
    free
}

/// The index of `reference` in `refs`, added when it is new. The case of a
/// text or a quoted name in it counts.
pub(super) fn slot(refs: &mut Vec<String>, reference: String) -> usize {
    let exact = reference.contains(['\'', '"']);
    refs.iter().position(|r| *r == reference || !exact && r.eq_ignore_ascii_case(&reference)).unwrap_or_else(|| {
        refs.push(reference);
        refs.len() - 1
    })
}

/// `text` with each `PARTITION BY` and `ORDER BY` term of every `OVER (…)`
/// that is not a bare column replaced by `__wN`, its expression added to
/// `refs` for the inner query to compute. `None` for a named window.
pub(super) fn window_terms(text: &str, refs: &mut Vec<String>) -> Option<String> {
    lifted_terms(text, refs, &|text, from| find_keyword(text, "OVER", from))
}

/// The next `OVER` of a window from `from` on: one inside another function's
/// parentheses too (`round(sum(v + 1) OVER (), 1)`), not one of a subquery,
/// whose windows are over rows of its own. An `OVER` inside parentheses that
/// does not follow a call and open a specification is a name.
fn next_over(text: &str, from: usize) -> Option<usize> {
    use crate::core::sql_scan::{skip_quoted, starts_with_keyword};
    let bytes = text.as_bytes();
    // Most statements hold no window: `memchr` says so. Not for a long text,
    // whose literals the walk below steps over whole (as `find_keyword`).
    if bytes.len() < 4096 {
        let rest = bytes.get(from..)?;
        if !memchr::memchr2_iter(b'O', b'o', rest).any(|p| rest.len() - p >= 4 && rest[p..p + 4].eq_ignore_ascii_case(b"OVER")) {
            return None;
        }
    }
    crate::core::cancel::text_read(text.len().saturating_sub(from));
    let mut depth = 0usize;
    let mut i = from;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => {
                let inside = text[i + 1..].trim_start();
                if ["SELECT", "WITH", "VALUES"].iter().any(|k| starts_with_keyword(inside, k)) {
                    i = matching_paren(text, i)? + 1;
                    continue;
                }
                depth += 1;
            }
            b')' => depth = depth.saturating_sub(1),
            c if c.is_ascii_alphabetic() || c == b'_' || c >= 0x80 => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$') || bytes[i] >= 0x80) {
                    i += 1;
                }
                let is_over = bytes[start..i].eq_ignore_ascii_case(b"OVER") && !(start > 0 && bytes[start - 1] == b'.');
                if is_over && (depth == 0 || text[..start].trim_end().ends_with(')') && text[i..].trim_start().starts_with('(')) {
                    return Some(start);
                }
                continue;
            }
            // A number, and what is written against it (`1e5`).
            c if c.is_ascii_digit() => {
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// The `(` the `)` at `close` closes, looked for from `from` on, outside
/// quotes.
fn opening_paren(text: &str, from: usize, close: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut open = Vec::new();
    let mut i = from;
    while i <= close {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(i),
            b')' if i == close => return open.pop(),
            b')' => {
                open.pop();
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// [`window_terms`] of the windows `next` finds.
fn lifted_terms(text: &str, refs: &mut Vec<String>, next: &dyn Fn(&str, usize) -> Option<usize>) -> Option<String> {
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut from = 0;
    while let Some(at) = next(text, from) {
        let after = at + "OVER".len();
        let open = after + (text[after..].len() - text[after..].trim_start().len());
        if text.as_bytes().get(open) != Some(&b'(') {
            return None;
        }
        let close = matching_paren(text, open)?;
        // The window function's own argument, when it is an expression
        // (`SUM(CASE WHEN c.status = 'running' THEN 1 ELSE 0 END) OVER
        // (PARTITION BY c.job)`, n8n's scheduler): computed by the inner
        // query as a column too, as a term of the specification is. The
        // scan's windows read a column; it was "Column 'CASE WHEN …' not
        // found".
        let call_close = text[..at].trim_end().len().checked_sub(1).filter(|&c| text.as_bytes()[c] == b')');
        let call_open = call_close.and_then(|c| opening_paren(text, copied, c));
        // `… FILTER (WHERE …) OVER`: that parenthesis is the filter's, not
        // the call's, which ends before it.
        let filter_word = call_open.and_then(|o| {
            let before = text[..o].trim_end();
            // By `get`: the six bytes before may cut a multibyte character.
            let word = before.len().checked_sub(6)?;
            before.get(word..).is_some_and(|w| w.eq_ignore_ascii_case("FILTER")).then_some(word)
        });
        let filter = match (filter_word, call_open, call_close) {
            (Some(_), Some(o), Some(c)) => strip_word(&text[o + 1..c], "WHERE").map(str::trim),
            _ => None,
        };
        let (call_open, call_close) = match filter_word {
            Some(word) => {
                let close = text[..word].trim_end().len().checked_sub(1).filter(|&c| c > copied && text.as_bytes()[c] == b')');
                (close.and_then(|c| opening_paren(text, copied, c)), close)
            }
            None => (call_open, call_close),
        };
        let unread_filter = filter_word.is_some() && filter.is_none();
        let lifted = match (call_open, call_close) {
            (Some(o), Some(c)) if o < c && !unread_filter => {
                let argument = text[o + 1..c].trim();
                // `ntile(3)`: the bucket count is read as a number where
                // the function is planned, and as a column it was "the
                // argument of NTILE() must be a constant number, not
                // '__w0'" (CI run on 5f2ccd66, pg17_differential_findings).
                let name = text[..o].trim_end();
                let name = name.rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_')).next().unwrap_or("");
                let count = name.eq_ignore_ascii_case("ntile") && is_bare_reference(argument);
                // Of `lag(k << 2, 2)` the first argument alone: the offset
                // is read as a number where the function is planned, as
                // `ntile`'s count is, and the default as a constant.
                let parts = crate::core::sql_scan::split_top_level(argument, b',');
                let takes_more = ["lag", "lead", "nth_value", "string_agg", "json_agg"].iter().any(|f| name.eq_ignore_ascii_case(f));
                let several = parts.len() > 1;
                let argument = if several && takes_more { parts[0] } else { argument };
                let plain = argument.is_empty()
                    || argument == "*"
                    || count
                    || is_column_reference(argument)
                    || argument.get(..9).is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT "))
                    // Refused where the function is planned.
                    || find_keyword(text[o + 1..c].trim(), "ORDER", 0).is_some()
                    || several && !takes_more;
                let start = text[o + 1..c].len() - text[o + 1..c].trim_start().len() + o + 1;
                let end = if several { start + argument.len() } else { c };
                // Of a row the filter leaves out the argument is not
                // computed: `sum(1 / v) FILTER (WHERE v <> 0)`.
                (!plain).then(|| match filter {
                    Some(condition) => (o, end, format!("CASE WHEN {condition} THEN {argument} END")),
                    None => (o, end, argument.to_string()),
                })
            }
            _ => None,
        };
        match lifted {
            Some((o, c, argument)) => {
                let at_slot = slot(refs, argument);
                out.push_str(&text[copied..o + 1]);
                out.push_str(&format!("__w{at_slot}"));
                out.push_str(&text[c..open + 1]);
            }
            None => out.push_str(&text[copied..open + 1]),
        }
        out.push_str(&window_spec(&text[open + 1..close], refs)?);
        copied = close;
        from = close;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

/// One window specification, its expression terms replaced.
fn window_spec(spec: &str, refs: &mut Vec<String>) -> Option<String> {
    let partition = find_phrase(spec, &["PARTITION", "BY"], 0);
    let order = find_phrase(spec, &["ORDER", "BY"], 0);
    if let (Some(p), Some(o)) = (partition, order) {
        if o < p {
            return None;
        }
    }
    let frame = ["ROWS", "RANGE", "GROUPS"]
        .iter()
        .filter_map(|w| find_keyword(spec, w, order.or(partition).unwrap_or(0)))
        .min();
    let mut out = spec[..partition.or(order).or(frame).unwrap_or(spec.len())].to_string();
    if let Some(p) = partition {
        let end = order.or(frame).unwrap_or(spec.len());
        out.push_str("PARTITION BY ");
        out.push_str(&window_list(&spec[after_words(spec, p, 2)..end], false, refs)?);
        out.push(' ');
    }
    if let Some(o) = order {
        let end = frame.unwrap_or(spec.len());
        out.push_str("ORDER BY ");
        out.push_str(&window_list(&spec[after_words(spec, o, 2)..end], true, refs)?);
        out.push(' ');
    }
    if let Some(f) = frame {
        out.push_str(&spec[f..]);
    }
    Some(out.trim_end().to_string())
}

/// A comma-separated list of window terms; `sort` for `ORDER BY`, whose
/// terms may end in `ASC`, `DESC` and `NULLS FIRST|LAST`.
fn window_list(list: &str, sort: bool, refs: &mut Vec<String>) -> Option<String> {
    let mut terms = Vec::new();
    for term in crate::core::rql::lexer_ct::split_definitions(list) {
        let term = term.trim();
        if term.is_empty() {
            return None;
        }
        let mut expr_end = term.len();
        if sort {
            loop {
                let head = term[..expr_end].trim_end();
                let Some(space) = head.rfind(char::is_whitespace) else { break };
                let word = &head[space + 1..];
                if ["ASC", "DESC", "NULLS", "FIRST", "LAST"].iter().any(|m| word.eq_ignore_ascii_case(m)) {
                    expr_end = space;
                } else {
                    break;
                }
            }
        }
        let expr = term[..expr_end].trim();
        if is_column_reference(expr) {
            terms.push(term.to_string());
        } else {
            let at = slot(refs, expr.to_string());
            terms.push(format!("__w{at}{}", &term[expr_end..]));
        }
    }
    Some(terms.join(", "))
}

/// A column, qualified or not: what a window reads as is. A number is not
/// one here: in a window a number is a constant (`MAX(5) OVER (…)`,
/// `PARTITION BY 1` is one partition), not an output position, and the scan's
/// windows looked it up as a column ("Column '5' not found in schema"), so
/// the inner query computes it like any other expression. `1.5` is a number
/// too.
fn is_column_reference(expr: &str) -> bool {
    is_bare_reference(expr) && !expr.starts_with(|c: char| c.is_ascii_digit())
}

/// A column, qualified or not, or a number: what a window reads as is.
pub(crate) fn is_bare_reference(expr: &str) -> bool {
    if !expr.is_empty() && expr.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    let mut at = 0;
    for part in 0..2 {
        let Some((_, end)) = read_identifier(expr, at) else { return false };
        if end == expr.len() {
            return true;
        }
        if part == 1 || expr.as_bytes()[end] != b'.' {
            return false;
        }
        at = end + 1;
    }
    false
}

/// The position after `n` words starting at `at`.
fn after_words(text: &str, at: usize, n: usize) -> usize {
    let bytes = text.as_bytes();
    let mut i = at;
    for _ in 0..n {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
    }
    i
}

/// The `)` closing the `(` at `open`, outside quotes.
pub(crate) fn matching_paren(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, &c) in bytes.iter().enumerate().skip(open) {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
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

/// `expr AS name` or `expr name` as `(expr, Some(name))`.
fn split_alias(item: &str) -> (&str, Option<&str>) {
    if let Some(at) = last_top_level_keyword(item, "AS") {
        let name = item[at + 2..].trim();
        if is_identifier(name) {
            return (item[..at].trim(), Some(name));
        }
    }
    // Without its `AS` (`a.id n`, `CASE … END c`) it was read as part of the
    // expression.
    if let (expr, Some(_)) = super::lexer_query::split_alias(item) {
        let end = expr.as_ptr() as usize - item.as_ptr() as usize + expr.len();
        let name = item[end..].trim();
        if is_identifier(name) {
            return (expr.trim(), Some(name));
        }
    }
    (item, None)
}

fn last_top_level_keyword(text: &str, word: &str) -> Option<usize> {
    let mut found = None;
    let mut from = 0;
    while let Some(at) = find_keyword(text, word, from) {
        found = Some(at);
        from = at + word.len();
    }
    found
}

fn is_identifier(text: &str) -> bool {
    (text.starts_with('"') && text.ends_with('"') && text.len() > 2)
        || (text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$'))
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `text` with every column reference replaced by the inner query's name for
/// it (`__wN`), adding new ones to `refs` as `label.column`. `None` for a
/// bare name two relations share (PostgreSQL's 42702, left to the native
/// path), or an unknown qualifier. Of two that differ by case (`a` and `"A"`)
/// the one spelled so is meant.
pub(crate) fn replace_references(text: &str, known: &[(String, Vec<String>)], refs: &mut Vec<String>) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 16);
    let mut i = 0usize;
    let mut copied = 0usize;
    let mut after_as = false;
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
                continue;
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                // A cast's type name is not a column.
                i += 2;
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'[' | b']')) {
                    i += 1;
                }
                continue;
            }
            b'"' | b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                if i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'$')) {
                    i += 1;
                    continue;
                }
                let start = i;
                let (first, end) = read_identifier(text, i)?;
                let (second, end) = if bytes.get(end) == Some(&b'.') {
                    match read_identifier(text, end + 1) {
                        Some((name, e)) => (Some(name), e),
                        None => (None, end),
                    }
                } else {
                    (None, end)
                };
                i = end;
                let next = text[end..].trim_start();
                if next.starts_with('(') && second.is_none() {
                    // A function call.
                    after_as = false;
                    continue;
                }
                let word_is_as = second.is_none() && first.eq_ignore_ascii_case("AS");
                if after_as {
                    after_as = word_is_as;
                    continue;
                }
                after_as = word_is_as;
                let reference = match &second {
                    Some(column) => {
                        let (label, columns) = known.iter().find(|(l, _)| l.eq_ignore_ascii_case(&first))?;
                        let column = columns.iter().find(|c| c.eq_ignore_ascii_case(column))?;
                        format!("{label}.{column}")
                    }
                    None => {
                        if text.as_bytes()[start] != b'"' && KEYWORDS.iter().any(|k| first.eq_ignore_ascii_case(k)) {
                            continue;
                        }
                        let owners: Vec<(&String, &String)> = known
                            .iter()
                            .filter_map(|(l, cols)| cols.iter().find(|c| c.eq_ignore_ascii_case(&first)).map(|c| (l, c)))
                            .collect();
                        match owners.as_slice() {
                            [] => continue,
                            [(label, column)] => format!("{label}.{column}"),
                            _ => {
                                let spelled = if bytes[start] == b'"' { first.clone() } else { first.to_ascii_lowercase() };
                                let mut exact = owners.iter().filter(|(_, column)| **column == spelled);
                                match (exact.next(), exact.next()) {
                                    (Some((label, column)), None) => format!("{label}.{column}"),
                                    _ => return None,
                                }
                            }
                        }
                    }
                };
                let at = refs.iter().position(|r| r.eq_ignore_ascii_case(&reference)).unwrap_or_else(|| {
                    refs.push(reference);
                    refs.len() - 1
                });
                out.push_str(&text[copied..start]);
                out.push_str(&format!("__w{at}"));
                copied = end;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

/// One identifier at `at`, bare or double-quoted: its name and its end.
fn read_identifier(text: &str, at: usize) -> Option<(String, usize)> {
    let bytes = text.as_bytes();
    if bytes.get(at) == Some(&b'"') {
        let close = at + 1 + text[at + 1..].find('"')?;
        return Some((text[at + 1..close].to_string(), close + 1));
    }
    let mut end = at;
    while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'$')) {
        end += 1;
    }
    (end > at).then(|| (text[at..end].to_string(), end))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(table: &str) -> Option<Vec<String>> {
        match table {
            "a" => Some(vec!["id".into(), "g".into(), "first".into()]),
            "b" => Some(vec!["id".into(), "w".into()]),
            _ => None,
        }
    }

    #[test]
    fn a_window_over_a_join_reads_a_derived_table() {
        let got = rewrite_statement(
            "SELECT a.id, b.w, row_number() OVER (PARTITION BY a.id ORDER BY b.w) AS rn FROM a JOIN b ON a.id = b.id ORDER BY a.id, b.w",
            &columns,
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT __w0 AS \"id\", __w1 AS \"w\", row_number() OVER (PARTITION BY __w0 ORDER BY __w1) AS rn \
             FROM (SELECT a.id AS __w0, b.w AS __w1 FROM a JOIN b ON a.id = b.id) __w ORDER BY __w0, __w1"
        );
        // A bare column one relation has; keywords and casts left alone.
        let got = rewrite_statement(
            "SELECT g, sum(w) OVER (PARTITION BY g ORDER BY w ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)::int AS s \
             FROM a, b WHERE a.id = b.id LIMIT 3",
            &columns,
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT __w0 AS \"g\", sum(__w1) OVER (PARTITION BY __w0 ORDER BY __w1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)::int AS s \
             FROM (SELECT a.g AS __w0, b.w AS __w1 FROM a, b WHERE a.id = b.id) __w LIMIT 3"
        );
        // Two columns that differ by case, each by its own spelling.
        let by_case = |table: &str| Some(if table == "a" { vec!["k".to_string()] } else { vec!["K".to_string()] });
        assert_eq!(
            rewrite_statement("SELECT k, rank() OVER (ORDER BY k, \"K\") FROM a, b", &by_case).as_deref(),
            Some("SELECT __w0 AS \"k\", rank() OVER (ORDER BY __w0, __w1) AS \"rank\" FROM (SELECT a.k AS __w0, b.K AS __w1 FROM a, b) __w")
        );
        // `NULLS FIRST` is not the column `first`.
        let got = rewrite_statement(
            "SELECT a.first, rank() OVER (ORDER BY b.w DESC NULLS FIRST) FROM a JOIN b ON a.id = b.id",
            &columns,
        )
        .unwrap();
        assert!(got.contains("ORDER BY __w1 DESC NULLS FIRST"), "{got}");
        assert!(got.contains("AS \"rank\""), "{got}");
        // An output name sorts by the output column, not the input `g`.
        let got = rewrite_statement(
            "SELECT b.w AS g, rank() OVER (ORDER BY a.g) FROM a JOIN b ON a.id = b.id ORDER BY g DESC",
            &columns,
        )
        .unwrap();
        assert!(got.ends_with("ORDER BY g DESC"), "{got}");
    }

    /// Breaks when an alias without `AS` is read as part of its expression.
    #[test]
    fn an_alias_without_as_names_the_output() {
        let got = rewrite_statement(
            "SELECT a.id n, a.id + b.id \"S\", CASE WHEN a.id > 3 THEN 1 ELSE 2 END c, a.id IS NULL, rank() OVER (ORDER BY b.w) r FROM a JOIN b ON a.id = b.id ORDER BY n",
            &columns,
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT __w0 AS n, __w0 + __w1 AS \"S\", CASE WHEN __w0 > 3 THEN 1 ELSE 2 END AS c, __w0 IS NULL AS \"?column?\", \
             rank() OVER (ORDER BY __w2) AS r \
             FROM (SELECT a.id AS __w0, b.id AS __w1, b.w AS __w2 FROM a JOIN b ON a.id = b.id) __w ORDER BY n"
        );
    }

    #[test]
    fn an_expression_window_term_is_computed_by_the_inner_query() {
        let got = rewrite_statement(
            "SELECT id, row_number() OVER (PARTITION BY id % 2 ORDER BY lower(g) DESC NULLS LAST, id) FROM a ORDER BY id",
            &columns,
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT __w2 AS \"id\", row_number() OVER (PARTITION BY __w0 ORDER BY __w1 DESC NULLS LAST, __w2) AS \"row_number\" \
             FROM (SELECT id % 2 AS __w0, lower(g) AS __w1, a.id AS __w2 FROM a) __w ORDER BY id"
        );
        // A frame stays; a bare column or a number is read as it is.
        let got = rewrite_statement(
            "SELECT sum(id) OVER (PARTITION BY g ORDER BY id * -1 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM a",
            &columns,
        )
        .unwrap();
        assert!(got.contains("OVER (PARTITION BY __w2 ORDER BY __w0 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"), "{got}");
        assert!(got.contains("id * -1 AS __w0"), "{got}");
        // `*` is each column, under its own name.
        let got = rewrite_statement("SELECT *, rank() OVER (ORDER BY b.w) FROM a JOIN b ON a.id = b.id", &columns).unwrap();
        assert!(
            got.starts_with("SELECT __w0 AS \"id\", __w1 AS \"g\", __w2 AS \"first\", __w3 AS \"id\", __w4 AS \"w\", rank()"),
            "{got}"
        );
        // Columns only, one table: nothing to do.
        assert!(rewrite_statement("SELECT rank() OVER (PARTITION BY g ORDER BY id DESC) FROM a", &columns).is_none());
        // A number is a constant in a window, not a column: computed too.
        let got = rewrite_statement("SELECT x.id, MAX(5) OVER (PARTITION BY x.g) AS m FROM a AS x", &columns).unwrap();
        assert!(got.contains("MAX(__w0) OVER (PARTITION BY __w2)"), "{got}");
        assert!(got.contains("5 AS __w0"), "{got}");
        // But not the bucket count of `ntile`, which is read where it stands.
        let got = rewrite_statement("SELECT id, ntile(3) OVER (PARTITION BY 1 ORDER BY id) FROM a", &columns).unwrap();
        assert!(got.contains("ntile(3) OVER (PARTITION BY __w0"), "{got}");
        let got = rewrite_statement("SELECT id, rank() OVER (PARTITION BY 1 ORDER BY id) FROM a", &columns).unwrap();
        assert!(got.contains("PARTITION BY __w0 ORDER BY"), "{got}");
        assert!(got.contains("1 AS __w0"), "{got}");
    }

    #[test]
    fn a_window_inside_another_call_is_read_too() {
        let got = rewrite_statement("SELECT round(sum(id + 1) OVER (ORDER BY g), 1) FROM a", &columns).unwrap();
        assert_eq!(
            got,
            "SELECT round(sum(__w0) OVER (ORDER BY __w1), 1) AS \"round\" \
             FROM (SELECT id + 1 AS __w0, a.g AS __w1 FROM a) __w"
        );
        // Its filter keeps the argument from the rows it leaves out.
        let got = rewrite_statement("SELECT sum(1 / id) FILTER (WHERE id <> 0) OVER () FROM a", &columns).unwrap();
        assert_eq!(
            got,
            "SELECT sum(__w0) FILTER (WHERE __w1 <> 0) OVER () AS \"sum\" \
             FROM (SELECT CASE WHEN id <> 0 THEN 1 / id END AS __w0, a.id AS __w1 FROM a) __w"
        );
        // A parenthesis in a string is text.
        let got = rewrite_statement("SELECT string_agg(lower(g), ')(') OVER (ORDER BY id) FROM a", &columns).unwrap();
        assert!(got.starts_with("SELECT string_agg(__w0, ')(') OVER (ORDER BY __w1)"), "{got}");
        // Columns only, a subquery's own window, a name: nothing to do.
        for sql in [
            "SELECT abs(sum(id) OVER (ORDER BY id)) FROM a",
            "SELECT id, (SELECT max(x + 1) OVER () FROM b) FROM a",
            "SELECT abs(over) FROM a",
        ] {
            assert!(rewrite_statement(sql, &columns).is_none(), "{sql}");
        }
    }

    #[test]
    fn the_first_of_several_arguments_is_computed_alone() {
        let got = rewrite_statement("SELECT lead(id << 2, 2) OVER (PARTITION BY g ORDER BY id) FROM a", &columns).unwrap();
        assert_eq!(
            got,
            "SELECT lead(__w0, 2) OVER (PARTITION BY __w1 ORDER BY __w2) AS \"lead\" \
             FROM (SELECT id << 2 AS __w0, a.g AS __w1, a.id AS __w2 FROM a) __w"
        );
        let got = rewrite_statement("SELECT lag( concat(g, ','), 1, 'x') OVER (ORDER BY id) FROM a", &columns).unwrap();
        assert!(got.starts_with("SELECT lag(__w0, 1, 'x') OVER (ORDER BY __w1)"), "{got}");
        // A column stays, and nothing is left to do.
        assert!(rewrite_statement("SELECT lag(id, 2, 0) OVER (ORDER BY id) FROM a", &columns).is_none());
    }

    #[test]
    fn names_go_on_after_those_of_the_source() {
        let known = |table: &str| (table == "q").then(|| vec!["__w0".to_string(), "__w1".to_string(), "__w2".to_string()]);
        let got = rewrite_statement(
            "SELECT __w1 AS \"id\", rank() OVER (PARTITION BY __w0 ORDER BY abs(__w2)) AS \"rank\" FROM q",
            &known,
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT __w4 AS \"id\", rank() OVER (PARTITION BY __w5 ORDER BY __w3) AS \"rank\" \
             FROM (SELECT abs(__w2) AS __w3, q.__w1 AS __w4, q.__w0 AS __w5 FROM q) __w"
        );
    }

    #[test]
    fn what_it_cannot_rewrite_faithfully_is_left_alone() {
        for sql in [
            "SELECT id, rank() OVER (ORDER BY w) FROM a JOIN b ON a.id = b.id",
            "SELECT a.id FROM a JOIN b ON a.id = b.id",
            "SELECT rank() OVER (ORDER BY id) FROM a",
            "SELECT a.id, rank() OVER (ORDER BY b.w) FROM a JOIN c ON a.id = c.id",
            "SELECT a.g, count(*) OVER () FROM a JOIN b ON a.id = b.id GROUP BY a.g",
            "WITH x AS (SELECT 1) SELECT rank() OVER (ORDER BY b.w) FROM a JOIN b ON a.id = b.id",
        ] {
            assert!(rewrite_statement(sql, &columns).is_none(), "{sql}");
        }
    }
}

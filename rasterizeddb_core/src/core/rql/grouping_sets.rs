//! `GROUP BY ROLLUP (…)`, `CUBE (…)` and `GROUPING SETS (…)`, as the
//! `UNION ALL` of one grouped query per grouping set they mean.
//!
//! `GROUP BY ROLLUP (a, b)` groups by `(a, b)`, by `(a)` and by nothing, and
//! the rows of each come out together; a key a set does not group by reads
//! NULL in that set's rows, and `GROUPING(a, …)` is the bitmask of the keys
//! that are not grouped. Each was "GROUP BY column 'rollup (k)' not found".
//!
//! Each branch is the statement grouped by its set: a key it does not group
//! by is written `max(CASE WHEN FALSE THEN key END)`, NULL of the key's own
//! type (so the branches' columns agree) and an aggregate (so it may stand
//! in a grouped select list); `GROUPING(…)` is the branch's constant. The
//! `WHERE` and `HAVING` stay with every branch; `ORDER BY`, `LIMIT` and
//! `OFFSET` apply to the whole, as PostgreSQL applies them.
//!
//! A window function, a `DISTINCT` or a sort by an expression reads the rows
//! of every set together, so such a query is first made one over a derived
//! table of its groups (`grouped_select`), as a window over an ordinary
//! `GROUP BY` is.

use crate::core::rql::join::find_keyword;

/// `(sqlstate, message)`.
pub(crate) type Refusal = (&'static str, String);

/// At most this many sets: `CUBE` over ten keys is 1,024 branches.
const MAX_SETS: usize = 256;

fn normalize(expr: &str) -> String {
    expr.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

/// The text inside the parentheses opening at `open`, and the index past
/// the closing one.
fn parenthesised(text: &str, open: usize) -> Option<(&str, usize)> {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut i = open;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    crate::core::cancel::text_read(i - open);
                    return Some((&text[open + 1..i], i + 1));
                }
            }
            _ => {}
        }
        i += 1;
    }
    crate::core::cancel::text_read(bytes.len().saturating_sub(open));
    None
}

fn too_many() -> Refusal {
    ("54000", format!("more than {MAX_SETS} grouping sets"))
}

/// A set's items: `(a, b)` as `[a, b]`, `()` as none, `a` as `[a]`.
fn set_items(text: &str) -> Vec<String> {
    let t = text.trim();
    let inner = if t.starts_with('(') && parenthesised(t, 0).is_some_and(|(_, end)| end == t.len())
    {
        &t[1..t.len() - 1]
    } else {
        t
    };
    crate::core::sql_scan::split_top_level(inner, b',')
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Ends the statement when `sets` sets of the items of `element` are more
/// than a statement's text may become (`most`).
fn room_for(element: &str, groups: &[Vec<String>], sets: usize, most: usize) {
    let items: usize = groups.iter().map(Vec::len).sum();
    let set = element.len() + items * std::mem::size_of::<String>();
    crate::core::stack_limit::must_fit_text(most, set.saturating_mul(sets) / 2);
}

/// The grouping sets one element of a `GROUP BY` list stands for.
fn element_sets(element: &str, most: usize) -> Result<Vec<Vec<String>>, Refusal> {
    crate::core::stack_limit::must();
    let e = element.trim();
    let upper = e.to_ascii_uppercase();
    let call = |word: &str| -> Option<&str> {
        let rest = upper.strip_prefix(word)?;
        let skipped = rest.len() - rest.trim_start().len();
        let open = word.len() + skipped;
        (e.as_bytes().get(open) == Some(&b'('))
            .then(|| parenthesised(e, open))
            .flatten()
            .filter(|(_, end)| *end == e.len())
            .map(|(inner, _)| inner)
    };
    if let Some(inner) = call("ROLLUP") {
        let items: Vec<String> = crate::core::sql_scan::split_top_level(inner, b',')
            .into_iter()
            .map(|s| s.trim().to_string())
            .collect();
        if items.len() >= MAX_SETS {
            return Err(too_many());
        }
        // `ROLLUP (a, (b, c))`: each item may itself be a composite.
        let groups: Vec<Vec<String>> = items.iter().map(|i| set_items(i)).collect();
        room_for(element, &groups, groups.len() + 1, most);
        return Ok((0..=groups.len())
            .rev()
            .map(|n| {
                crate::core::cancel::text_read(element.len());
                groups[..n].concat()
            })
            .collect());
    }
    if let Some(inner) = call("CUBE") {
        let groups: Vec<Vec<String>> = crate::core::sql_scan::split_top_level(inner, b',')
            .into_iter()
            .map(|s| set_items(s.trim()))
            .collect();
        if groups.len() > 8 {
            return Err(("54000", "CUBE is limited to 8 elements here".to_string()));
        }
        let n = groups.len();
        room_for(element, &groups, 1 << n, most);
        // Largest sets first, as PostgreSQL orders them.
        let mut masks: Vec<u32> = (0..(1u32 << n)).collect();
        masks.sort_by_key(|m| std::cmp::Reverse(m.count_ones()));
        return Ok(masks
            .into_iter()
            .map(|m| {
                (0..n)
                    .filter(|i| m & (1 << (n - 1 - i)) != 0)
                    .flat_map(|i| groups[i].clone())
                    .collect()
            })
            .collect());
    }
    if upper.starts_with("GROUPING") && upper["GROUPING".len()..].trim_start().starts_with("SETS") {
        let at = e
            .find('(')
            .ok_or(("42601", "GROUPING SETS needs a list".to_string()))?;
        let (inner, _) =
            parenthesised(e, at).ok_or(("42601", "GROUPING SETS is not closed".to_string()))?;
        let mut out = Vec::new();
        for item in crate::core::sql_scan::split_top_level(inner, b',') {
            let item = item.trim();
            let u = item.to_ascii_uppercase();
            if u.starts_with("ROLLUP") || u.starts_with("CUBE") || u.starts_with("GROUPING") {
                out.extend(element_sets(item, most)?);
            } else {
                out.push(set_items(item));
            }
            if out.len() > MAX_SETS {
                return Err(too_many());
            }
        }
        return Ok(out);
    }
    Ok(vec![vec![e.to_string()]])
}

/// Whether two grouping expressions are the same key: the same text, or one
/// column written with its relation and without it.
fn same_key(a: &str, b: &str) -> bool {
    let (a, b) = (normalize(a), normalize(b));
    if a == b {
        return true;
    }
    let bare = |t: &str| crate::core::rql::window_join::is_bare_reference(t);
    let split = |t: &str| t.rsplit_once('.').map(|(q, c)| (q.to_string(), c.to_string()));
    bare(&a)
        && bare(&b)
        && match (split(&a), split(&b)) {
            (Some((_, c)), None) => c == b,
            (None, Some((_, c))) => c == a,
            _ => false,
        }
}

/// `text` with every key of `absent` read outside an aggregate's arguments
/// as a NULL of the key's type.
fn nulls_for(text: &str, absent: &[&str]) -> String {
    if absent.is_empty() {
        return text.to_string();
    }
    let bytes = text.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || b >= 0x80;
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        // A subquery's names are its own.
        if bytes[i] == b'('
            && ["SELECT", "WITH", "VALUES"]
                .iter()
                .any(|k| crate::core::sql_scan::starts_with_keyword(text[i + 1..].trim_start(), k))
        {
            i = crate::core::rql::expr::matching_paren(text, i).map_or(bytes.len(), |c| c + 1);
            continue;
        }
        let starts = i == 0 || !(word(bytes[i - 1]) || bytes[i - 1] == b'.');
        if !starts {
            i += 1;
            continue;
        }
        crate::core::cancel::text_read(absent.len() * 16);
        // A key that is an expression, as written.
        let whole = absent.iter().find(|k| {
            !crate::core::rql::window_join::is_bare_reference(k)
                && text.get(i..i + k.len()).is_some_and(|t| t.eq_ignore_ascii_case(k))
                && !bytes.get(i + k.len()).is_some_and(|b| word(*b))
        });
        if let Some(key) = whole {
            out.push_str(&text[copied..i]);
            out.push_str(&format!("max(CASE WHEN FALSE THEN {key} END)"));
            i += key.len();
            copied = i;
            continue;
        }
        let quoted = bytes[i] == b'"';
        if !quoted && !(word(bytes[i]) && !bytes[i].is_ascii_digit()) {
            i += 1;
            continue;
        }
        let part_end = |at: usize| match bytes.get(at) {
            Some(b'"') => crate::core::sql_scan::skip_quoted(bytes, at).unwrap_or(bytes.len()),
            _ => at + bytes[at..].iter().take_while(|b| word(**b)).count(),
        };
        let mut end = part_end(i);
        if bytes.get(end) == Some(&b'.') && bytes.get(end + 1).is_some() {
            end = part_end(end + 1);
        }
        let name = &text[i..end];
        let next = end + (text[end..].len() - text[end..].trim_start().len());
        if !quoted && bytes.get(next) == Some(&b'(') {
            // An aggregate reads the rows, whatever they are grouped by.
            let folds = super::distinct_on::AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a));
            i = if folds { crate::core::rql::expr::matching_paren(text, next).map_or(bytes.len(), |c| c + 1) } else { next + 1 };
            continue;
        }
        if let Some(key) = absent.iter().find(|k| crate::core::rql::window_join::is_bare_reference(k) && same_key(k, name)) {
            out.push_str(&text[copied..i]);
            out.push_str(&format!("max(CASE WHEN FALSE THEN {key} END)"));
            copied = end;
        }
        i = end.max(i + 1);
    }
    out.push_str(&text[copied..]);
    out
}

/// The statement with each query in it that has grouping sets, itself or one
/// nested at any depth (a derived table, a `WITH`, an arm of a `UNION`, the
/// query of an `INSERT` or a `CREATE TABLE AS`), as the `UNION ALL` of its
/// sets' queries; `None` when there is none.
pub(crate) fn rewrite_statement(sql: &str) -> Option<Result<String, Refusal>> {
    rewrite_within(sql, crate::core::stack_limit::most_text(sql.len()))
}

/// [`rewrite_statement`]. `most`: how long the client's whole statement may
/// become, one for every level: each writes the levels inside it once per set.
fn rewrite_within(sql: &str, most: usize) -> Option<Result<String, Refusal>> {
    if !concerns(sql) {
        return None;
    }
    // The queries inside parentheses first: what each becomes stays inside.
    let mut text = sql.to_string();
    let mut changed = false;
    let mut i = 0usize;
    while i < text.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(text.as_bytes(), i) {
            i = end.max(i + 1);
            continue;
        }
        if text.as_bytes()[i] != b'(' {
            i += 1;
            continue;
        }
        let Some((inner, end)) = parenthesised(&text, i) else { break };
        let query = inner.trim_start();
        if !["SELECT", "WITH"].iter().any(|k| crate::core::sql_scan::starts_with_keyword(query, k)) {
            i += 1;
            continue;
        }
        match rewrite_within(inner, most) {
            Some(Ok(rewritten)) => {
                crate::core::cancel::text_read(text.len());
                crate::core::stack_limit::must_fit_text(most, text.len() + rewritten.len());
                text.replace_range(i + 1..end - 1, &rewritten);
                changed = true;
                i += rewritten.len() + 2;
            }
            Some(Err(refusal)) => return Some(Err(refusal)),
            None => i = end,
        }
    }
    // Then the query that stands outside any: after `WITH …`, `INSERT INTO
    // …` or `CREATE TABLE … AS`, or the whole statement.
    let start = find_keyword(&text, "SELECT", 0);
    match start.map(|at| (at, rewrite_arms(&text[at..], most))) {
        Some((at, Some(Ok(rewritten)))) => {
            text.truncate(at);
            text.push_str(&rewritten);
            Some(Ok(text))
        }
        Some((_, Some(Err(refusal)))) => Some(Err(refusal)),
        _ => changed.then_some(Ok(text)),
    }
}

/// Whether `sql` may have grouping sets or a window over groups.
fn concerns(sql: &str) -> bool {
    let has = |w: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, w);
    has(b"rollup") || has(b"cube") || has(b"grouping") || has(b"over") && find_window(sql)
}

/// Whether `OVER (` stands anywhere in `sql`, quoted text aside.
fn find_window(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if matches!(bytes[i], b'o' | b'O')
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            && crate::core::sql_scan::starts_with_keyword(&sql[i..], "OVER")
            && sql[i + 4..].trim_start().starts_with('(')
        {
            return true;
        }
        i += 1;
    }
    false
}

/// [`rewrite_query`] over each arm of a set operation, an arm that becomes
/// several queries standing as one.
fn rewrite_arms(sql: &str, most: usize) -> Option<Result<String, Refusal>> {
    crate::core::stack_limit::must();
    let t = sql.trim().trim_end_matches(';').trim_end();
    let next = |from: usize| {
        ["UNION", "INTERSECT", "EXCEPT"].iter().filter_map(|k| find_keyword(t, k, from).map(|at| (at, k.len()))).min()
    };
    if next(0).is_none() {
        return rewrite_query(t, most);
    }
    let mut out = String::new();
    let mut changed = false;
    let mut from = 0usize;
    loop {
        let operator = next(from);
        let arm = &t[from..operator.map_or(t.len(), |(at, _)| at)];
        // `ORDER BY` and `LIMIT` after the last arm are the whole's.
        let cut = match operator {
            Some(_) => arm.len(),
            None => ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().filter_map(|k| find_keyword(arm, k, 0)).min().unwrap_or(arm.len()),
        };
        match rewrite_query(&arm[..cut], most) {
            Some(Ok(rewritten)) => {
                crate::core::stack_limit::must_fit_text(most, out.len() + rewritten.len());
                changed = true;
                out.push_str(&format!("SELECT * FROM ({rewritten}) __grouping_sets "));
            }
            Some(Err(refusal)) => return Some(Err(refusal)),
            None => out.push_str(&arm[..cut]),
        }
        out.push_str(&arm[cut..]);
        let Some((at, len)) = operator else { break };
        let mut after = at + len;
        let quantifier = t[after..].trim_start();
        for word in ["ALL", "DISTINCT"] {
            if crate::core::sql_scan::starts_with_keyword(quantifier, word) {
                after = t.len() - quantifier.len() + word.len();
            }
        }
        out.push_str(&t[at..after]);
        let arm_at = after + (t[after..].len() - t[after..].trim_start().len());
        out.push(' ');
        from = arm_at;
    }
    changed.then_some(Ok(out))
}

/// One query as the `UNION ALL` of its grouping sets' queries; `None` when
/// its `GROUP BY` has none of them.
fn rewrite_query(sql: &str, most: usize) -> Option<Result<String, Refusal>> {
    crate::core::stack_limit::must();
    if !concerns(sql) {
        return None;
    }
    let t = sql.trim().trim_end_matches(';').trim_end();
    if let Some(over_groups) = super::grouped_select::rewrite(t) {
        // Its grouping sets are in the derived table now.
        return Some(rewrite_within(&over_groups, most).unwrap_or(Ok(over_groups)));
    }
    if !t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
        || find_keyword(t, "UNION", 0).is_some()
    {
        return None;
    }
    let group = find_keyword(t, "GROUP BY", 0)?;
    let after_group = &t[group + "GROUP BY".len()..];
    let group_end = [
        "HAVING", "ORDER", "LIMIT", "OFFSET", "WINDOW", "FETCH", "FOR",
    ]
    .iter()
    .filter_map(|k| find_keyword(after_group, k, 0))
    .min()
    .unwrap_or(after_group.len());
    let spec = after_group[..group_end].trim();
    // The select list, for a key that is an output name or position.
    let from = match find_keyword(t, "FROM", 0) {
        Some(f) if f < group => f,
        _ => return None,
    };
    let list = &t[6..from];
    let items: Vec<&str> = crate::core::sql_scan::split_top_level(list, b',');
    let aliased: Vec<(&str, Option<String>)> =
        items.iter().map(|i| crate::core::rql::lexer_query::split_alias(i.trim())).collect();
    let named: Vec<(Option<&str>, &str)> = aliased.iter().map(|(e, a)| (a.as_deref(), *e)).collect();
    let spec = super::grouped_select::resolve_keys(spec, &named);
    let elements: Vec<&str> = crate::core::sql_scan::split_top_level(&spec, b',');
    let special = |e: &str| {
        let u = e.trim().to_ascii_uppercase();
        (u.starts_with("ROLLUP") || u.starts_with("CUBE")) && u.contains('(')
            || u.starts_with("GROUPING") && u.contains("SETS")
    };
    if !elements.iter().any(|e| special(e)) {
        return None;
    }
    // The cross product of every element's sets.
    let mut sets: Vec<Vec<String>> = vec![Vec::new()];
    for element in &elements {
        let options = match element_sets(element, most) {
            Ok(o) => o,
            Err(e) => return Some(Err(e)),
        };
        // Before they are made: two elements of 256 sets are 65,536.
        if sets.len().saturating_mul(options.len()) > MAX_SETS {
            return Some(Err(too_many()));
        }
        let mut next = Vec::with_capacity(sets.len() * options.len());
        for base in &sets {
            for option in &options {
                let mut set = base.clone();
                for item in option {
                    crate::core::cancel::text_read(set.len() * 16);
                    if !set.iter().any(|s| same_key(s, item)) {
                        set.push(item.clone());
                    }
                }
                next.push(set);
            }
        }
        sets = next;
    }
    // Every key any set names.
    let mut keys: Vec<String> = Vec::new();
    for set in &sets {
        for item in set {
            crate::core::cancel::text_read(keys.len() * 16);
            if !keys.iter().any(|k| same_key(k, item)) {
                keys.push(item.clone());
            }
        }
    }
    let rest = &after_group[group_end..];
    let having_end = ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW"]
        .iter()
        .filter_map(|k| find_keyword(rest, k, 0))
        .min()
        .unwrap_or(rest.len());
    let having = rest[..having_end].trim();
    let tail = rest[having_end..].trim();
    let body = t[from..group].trim();
    let mut branches = Vec::with_capacity(sets.len());
    let mut written = 0usize;
    for set in &sets {
        let grouped = |e: &str| {
            crate::core::cancel::text_read(set.len() * 16);
            set.iter().any(|s| same_key(s, e))
        };
        // The keys this set does not group by: NULL wherever an expression
        // reads one (`coalesce(g, 'all')`).
        let absent: Vec<&str> = keys.iter().map(String::as_str).filter(|k| !grouped(k)).collect();
        let rewrite = |text: &str| -> String {
            let mut out = text.to_string();
            // `GROUPING(a, b)`: bit set for each key this set does not group.
            while let Some(at) = find_keyword(&out, "GROUPING", 0) {
                let open = out[at + 8..].find('(').map(|p| at + 8 + p);
                let Some((inner, end)) = open.and_then(|o| parenthesised(&out, o)) else {
                    break;
                };
                let args: Vec<String> = crate::core::sql_scan::split_top_level(inner, b',')
                    .into_iter()
                    .map(|a| a.trim().to_string())
                    .collect();
                let mut bits = 0u32;
                for a in &args {
                    bits = (bits << 1) | u32::from(!grouped(a));
                }
                out = format!("{}{}{}", &out[..at], bits, &out[end..]);
            }
            nulls_for(&out, &absent)
        };
        let selected: Vec<String> = items
            .iter()
            .map(|item| {
                let (expr, alias) = crate::core::rql::lexer_query::split_alias(item.trim());
                crate::core::cancel::text_read(keys.len() * 16);
                let is_key = keys.iter().any(|k| same_key(k, expr));
                if is_key && !grouped(expr) {
                    let name = alias
                        .clone()
                        .unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr));
                    format!(
                        "max(CASE WHEN FALSE THEN {} END) AS {}",
                        expr.trim(),
                        crate::core::rql::views::quote_ident(&name)
                    )
                } else {
                    // Named as the item is named: what is written in its
                    // place may be named otherwise.
                    let written = rewrite(expr.trim());
                    if written == expr.trim() {
                        return item.trim().to_string();
                    }
                    let name = alias.clone().unwrap_or_else(|| super::distinct_on::figure_name(expr));
                    format!("{written} AS {}", crate::core::rql::views::quote_ident(&name))
                }
            })
            .collect();
        let having = if having.is_empty() { String::new() } else { format!(" {}", rewrite(having)) };
        let list = selected.join(", ");
        // Every branch holds the whole FROM and WHERE.
        let keyed: usize = set.iter().map(|k| k.len() + 2).sum();
        written = written.saturating_add(list.len() + body.len() + keyed + having.len());
        crate::core::stack_limit::must_fit_text(most, written);
        crate::core::cancel::text_read(body.len());
        branches.push(if !set.is_empty() {
            format!("SELECT {list} {body} GROUP BY {}{having}", set.join(", "))
        } else if super::distinct_on::calls_an_aggregate(&list) {
            format!("SELECT {list} {body}{having}")
        } else {
            // The empty set is one group, and nothing in the list says so:
            // `SELECT GROUPING(g) … GROUP BY ROLLUP (g)` was a row for
            // each row of the table.
            format!("SELECT {list} FROM (SELECT count(*) AS __n {body}{having}) __total")
        });
    }
    let mut out = branches.join(" UNION ALL ");
    if !tail.is_empty() {
        out.push(' ');
        out.push_str(tail);
    }
    Some(Ok(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rw(sql: &str) -> String {
        rewrite_statement(sql).unwrap().unwrap()
    }

    #[test]
    fn a_nested_query_is_rewritten_where_it_stands() {
        assert_eq!(
            rw("SELECT count(*) FROM (SELECT a, sum(v) FROM t GROUP BY ROLLUP(a)) q"),
            "SELECT count(*) FROM (SELECT a, sum(v) FROM t GROUP BY a UNION ALL SELECT max(CASE WHEN FALSE THEN a END) AS \"a\", sum(v) FROM t) q"
        );
        assert!(rw("WITH q AS (SELECT a FROM t GROUP BY CUBE(a)) SELECT * FROM q").starts_with("WITH q AS (SELECT a FROM t GROUP BY a UNION ALL "));
        assert!(rw("INSERT INTO u SELECT a FROM t GROUP BY ROLLUP(a)").starts_with("INSERT INTO u SELECT a FROM t GROUP BY a UNION ALL "));
        assert_eq!(
            rw("SELECT a FROM t GROUP BY ROLLUP(a) UNION SELECT 5 ORDER BY 1"),
            "SELECT * FROM (SELECT a FROM t GROUP BY a UNION ALL SELECT max(CASE WHEN FALSE THEN a END) AS \"a\" FROM t) __grouping_sets UNION SELECT 5 ORDER BY 1"
        );
        assert!(rewrite_statement("SELECT rollup FROM (SELECT cube FROM t) q UNION SELECT 1").is_none());
    }

    #[test]
    fn more_sets_than_are_answered_are_refused_before_they_are_made() {
        let keys = |n: usize| vec!["a"; n].join(",");
        for spec in [
            format!("ROLLUP({})", keys(5_000)),
            format!("ROLLUP({})", keys(256)),
            format!("GROUPING SETS (ROLLUP({}), ROLLUP({}))", keys(200), keys(200)),
            format!("ROLLUP({}), ROLLUP({})", keys(200), keys(200)),
        ] {
            let refusal = rewrite_statement(&format!("SELECT a FROM t GROUP BY {spec}")).unwrap().unwrap_err();
            assert_eq!(refusal, too_many(), "{}", &spec[..20]);
        }
        assert_eq!(element_sets(&format!("ROLLUP({})", keys(255)), usize::MAX).unwrap().len(), MAX_SETS);
    }

    /// Each level writes the one inside it once per set: one bound for all.
    #[test]
    fn levels_of_sets_share_one_bound() {
        let inner = "SELECT a, b, c FROM t GROUP BY CUBE(a, b, c)";
        let nested = format!("SELECT a FROM ({inner}) q GROUP BY CUBE(a, b, c)");
        assert!(rewrite_within(inner, 4_000).unwrap().is_ok());
        assert!(rewrite_within(&nested, 1 << 20).unwrap().is_ok());
        let ended = std::panic::catch_unwind(|| rewrite_within(&nested, 4_000)).unwrap_err();
        assert!(crate::core::stack_limit::said(&*ended).is_some_and(|m| m.starts_with("54000")));
    }

    #[test]
    fn rollup_is_its_prefixes() {
        assert_eq!(
            rw("SELECT k, count(*) FROM sa GROUP BY ROLLUP (k) ORDER BY k"),
            "SELECT k, count(*) FROM sa GROUP BY k UNION ALL \
             SELECT max(CASE WHEN FALSE THEN k END) AS \"k\", count(*) FROM sa ORDER BY k"
        );
        let two = rw("SELECT a, b, sum(n) FROM t GROUP BY ROLLUP (a, b)");
        assert_eq!(two.matches("UNION ALL").count(), 2);
        assert!(two.contains("GROUP BY a, b UNION ALL"), "{two}");
    }

    #[test]
    fn cube_and_sets_and_grouping() {
        let c = rw("SELECT a, b, GROUPING(a, b) FROM t GROUP BY CUBE (a, b)");
        assert_eq!(c.matches("UNION ALL").count(), 3);
        // The set grouping by `b` alone marks `a` not grouped: bitmask 2.
        assert!(
            c.contains("max(CASE WHEN FALSE THEN a END) AS \"a\", b, 2 AS \"grouping\" FROM t GROUP BY b"),
            "{c}"
        );
        let g = rw("SELECT k, v, count(*) FROM sa GROUP BY GROUPING SETS ((k), (v), ())");
        assert_eq!(g.matches("UNION ALL").count(), 2);
        assert!(g.ends_with("count(*) FROM sa"), "{g}");
        // A plain key crossed with a rollup.
        let m = rw(
            "SELECT a, b, count(*) FROM t WHERE n > 0 GROUP BY a, ROLLUP (b) HAVING count(*) > 1",
        );
        assert_eq!(
            m,
            "SELECT a, b, count(*) FROM t WHERE n > 0 GROUP BY a, b HAVING count(*) > 1 UNION ALL \
                       SELECT a, max(CASE WHEN FALSE THEN b END) AS \"b\", count(*) FROM t WHERE n > 0 GROUP BY a HAVING count(*) > 1"
        );
        assert!(rewrite_statement("SELECT k FROM t GROUP BY k").is_none());
    }
}

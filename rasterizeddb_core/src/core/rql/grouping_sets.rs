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
//! `WHERE` and `HAVING` stay with every branch, but for a set whose `HAVING`
//! its `GROUPING(…)` alone answers with false: it has no branch. `ORDER BY`,
//! `LIMIT` and `OFFSET` apply to the whole, as PostgreSQL applies them.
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

/// Whether two grouping expressions are the same key: the same text, however
/// it is spaced and bracketed, or one column written with its relation and
/// without it.
pub(super) fn same_key(a: &str, b: &str) -> bool {
    let clean = |t: &str| {
        let t = super::distinct_on::norm(t);
        // `"k"` is `k`; a name that needs its quotes for its case is not.
        if t.contains('"') && crate::core::rql::window_join::is_bare_reference(&t) { t.replace('"', "") } else { t }
    };
    let (a, b) = (clean(a), clean(b));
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

/// What a key that a set does not group by is written as.
const NO_KEY: (&str, &str) = ("CASE WHEN FALSE THEN ", " END");

/// The key of `argument` when that is what [`NO_KEY`] writes: always NULL,
/// so `max` may have it as a boolean or a document, which it does not take
/// otherwise (`AggFunc::check_argument_as_written`).
pub(crate) fn absent_key(argument: &str) -> Option<&str> {
    let argument = argument.trim();
    argument.get(..NO_KEY.0.len()).filter(|head| head.eq_ignore_ascii_case(NO_KEY.0))?;
    let rest = &argument[NO_KEY.0.len()..];
    let cut = rest.len().checked_sub(NO_KEY.1.len())?;
    rest.get(cut..).filter(|end| end.eq_ignore_ascii_case(NO_KEY.1))?;
    Some(&rest[..cut])
}

/// Where a `GROUPING (` stands in `text`, at any depth: `coalesce(GROUPING(k),
/// 0)`, `GROUPING(a)+GROUPING(b)`.
fn find_grouping(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'.') || b >= 0x80;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if matches!(bytes[i], b'g' | b'G')
            && (i == 0 || !word(bytes[i - 1]))
            && crate::core::sql_scan::starts_with_keyword(&text[i..], "GROUPING")
            && text[i + "GROUPING".len()..].trim_start().starts_with('(')
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// The value of a `HAVING` term that reads no group, as `GROUPING(k) = 1` is
/// once written `0 = 1`: `Some(None)` for UNKNOWN, `None` for a term that is
/// no such constant.
fn constant_term(term: &str) -> Option<Option<bool>> {
    const WORDS: &[&str] = &[
        "AND", "OR", "NOT", "IN", "IS", "NULL", "TRUE", "FALSE", "UNKNOWN", "BETWEEN", "DISTINCT", "FROM", "CASE", "WHEN",
        "THEN", "ELSE", "END", "COALESCE", "INT", "INTEGER", "INT4", "BIGINT", "TEXT",
    ];
    let bytes = term.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i)?.max(i + 1);
            continue;
        }
        if bytes[i] == b'"' || bytes[i] == b'$' || bytes[i] >= 0x80 {
            return None;
        }
        let end = i + bytes[i..].iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_').count();
        if end > i && !bytes[i].is_ascii_digit() && !WORDS.iter().any(|w| term[i..end].eq_ignore_ascii_case(w)) {
            return None;
        }
        i = end.max(i + 1);
    }
    let condition = crate::core::rql::expr::parse_cond(term, &[]).ok()?;
    crate::core::rql::expr::eval_cond_3vl(&condition, &crate::core::row::row::Row::default(), &[]).ok()
}

/// A set's `HAVING`, its `GROUPING(…)` written as numbers, without the terms
/// those numbers alone make true; `None` when one of them is not true, and
/// the set has no rows.
fn without_constants(having: &str) -> Option<String> {
    let Some(condition) = having.get(.."HAVING".len()).map(|_| having["HAVING".len()..].trim()) else {
        return Some(having.to_string());
    };
    let terms = crate::core::rql::lateral::conjuncts(condition);
    let mut kept: Vec<String> = Vec::with_capacity(terms.len());
    for term in terms {
        match constant_term(&term) {
            Some(Some(true)) => {}
            Some(_) => return None,
            None => kept.push(term),
        }
    }
    Some(if kept.is_empty() { String::new() } else { format!("HAVING {}", crate::core::rql::join::all_of(&kept)) })
}

/// `expr` without the parentheses around it.
fn unwrapped(expr: &str) -> &str {
    let mut t = expr.trim();
    while t.starts_with('(') && crate::core::rql::expr::matching_paren(t, 0) == Some(t.len() - 1) {
        t = t[1..t.len() - 1].trim();
    }
    t
}

/// Where `key` ends in `text` when it is written at `at`, however the two
/// are spaced: `k+1` is the key `k + 1`.
fn written_at(text: &str, at: usize, key: &str) -> Option<usize> {
    let (t, k) = (text.as_bytes(), key.as_bytes());
    let word = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || *b >= 0x80;
    if t.get(at)?.is_ascii_whitespace() {
        return None;
    }
    let (mut i, mut j) = (at, 0usize);
    let mut quote: Option<u8> = None;
    while j < k.len() {
        if quote.is_none() {
            let (a, b) = (i, j);
            while t.get(i).is_some_and(u8::is_ascii_whitespace) {
                i += 1;
            }
            while k.get(j).is_some_and(u8::is_ascii_whitespace) {
                j += 1;
            }
            // `a b` is not `ab`.
            if (i > a) != (j > b) && a > at && word(&t[a - 1]) && t.get(i).is_some_and(word) {
                return None;
            }
        }
        let (c, d) = (*t.get(i)?, *k.get(j)?);
        if c != d && (quote.is_some() || !c.eq_ignore_ascii_case(&d)) {
            return None;
        }
        match quote {
            Some(q) if q == c => quote = None,
            None if c == b'\'' || c == b'"' => quote = Some(c),
            _ => {}
        }
        i += 1;
        j += 1;
    }
    // Nor is `k + 1` in `k + 1.5`.
    (!t.get(i).is_some_and(|b| word(b) || *b == b'.')).then_some(i)
}

/// How tightly the operator `run` binds: a cast, a power, `*`, `+`, any
/// other, a comparison. A sign is 8, a call or a name 10 (`loosest`).
fn binding(run: &str) -> u8 {
    // `= -1`, `*-1`: the sign is the operand's.
    let run = if run.contains(['~', '!', '@', '#', '%', '^', '&', '|', '?']) { run } else { run.trim_end_matches(['-', '+']) };
    match run {
        ":" | "::" | "[" => 9,
        "^" => 7,
        "*" | "/" | "%" => 6,
        // Nothing but signs.
        "" => 5,
        "<" | ">" | "=" | "<=" | ">=" | "<>" | "!=" => 2,
        _ => 4,
    }
}

/// The loosest operator of `key` outside parentheses; 10 when it has none.
fn loosest(key: &str) -> u8 {
    const WORDS: &[&str] = &["AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE", "BETWEEN", "SIMILAR"];
    let bytes = key.as_bytes();
    let operator = |b: &u8| b"+-*/<>=~!@#%^&|?".contains(b);
    let (mut least, mut i, mut cases, mut operand) = (10u8, 0usize, 0usize, false);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            (i, operand) = (end.max(i + 1), true);
        } else if bytes[i] == b'(' {
            (i, operand) = (crate::core::rql::expr::matching_paren(key, i).map_or(bytes.len(), |c| c + 1), true);
        } else if operator(&bytes[i]) {
            let end = i + bytes[i..].iter().take_while(|b| operator(*b)).count();
            // One before any operand is a sign.
            if cases == 0 {
                least = least.min(if operand { binding(&key[i..end]) } else { 8 });
            }
            (i, operand) = (end, false);
        } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let end = i + bytes[i..].iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_').count();
            let word = &key[i..end];
            if word.eq_ignore_ascii_case("CASE") {
                cases += 1;
            } else if word.eq_ignore_ascii_case("END") {
                cases = cases.saturating_sub(1);
            } else if cases == 0 && WORDS.iter().any(|w| word.eq_ignore_ascii_case(w)) {
                least = 1;
            }
            (i, operand) = (end, true);
        } else {
            operand |= !bytes[i].is_ascii_whitespace();
            i += 1;
        }
    }
    least
}

/// Whether what stands at `from..to` of `text`, a key whose loosest operator
/// binds as `least`, is an operand by itself: `k + 1` is none of `2 * k + 1`.
fn stands_alone(text: &str, from: usize, to: usize, least: u8) -> bool {
    let operator = |c: char| "+-*/<>=~!@#%^&|?".contains(c);
    let before = text[..from].trim_end();
    let run = &before[before.trim_end_matches(operator).len()..];
    if !run.is_empty() && binding(run) >= least {
        return false;
    }
    let after = text[to..].trim_start();
    let run = match after.as_bytes().first() {
        Some(b':' | b'[') => &after[..1],
        _ => &after[..after.len() - after.trim_start_matches(operator).len()],
    };
    run.is_empty() || binding(run) <= least
}

/// `text` with every key of `absent` read outside an aggregate's arguments
/// as a NULL of the key's type. A key of `grouped` that is an expression is
/// the set's own, whatever it reads: of `CUBE (k, k + 1)`, `k + 1` is no NULL
/// in the rows of the set `(k + 1)`. It is written as the key is, which is
/// how the engine knows it.
fn nulls_for(text: &str, absent: &[&str], grouped: &[String]) -> String {
    // The keys that are expressions, each with its loosest operator.
    fn expressions<'k>(keys: impl Iterator<Item = &'k str>) -> Vec<(&'k str, u8)> {
        keys.map(unwrapped)
            .filter(|k| !k.is_empty() && !crate::core::rql::window_join::is_bare_reference(k))
            .map(|k| (k, loosest(k)))
            .collect()
    }
    let absent_expressions = expressions(absent.iter().copied());
    let own_expressions = expressions(grouped.iter().map(String::as_str));
    if absent.is_empty() && own_expressions.is_empty() {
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
        crate::core::cancel::text_read((absent.len() + own_expressions.len()) * 16);
        // A key that is an expression, as written; the longest that stands
        // here.
        let longest = |keys: &[(&str, u8)]| {
            keys.iter()
                .enumerate()
                .filter_map(|(n, (k, least))| written_at(text, i, k).filter(|end| stands_alone(text, i, *end, *least)).map(|end| (end, n)))
                .max_by_key(|(end, _)| *end)
        };
        let (whole, own) = (longest(&absent_expressions[..]), longest(&own_expressions[..]));
        if let Some((end, n)) = own.filter(|(end, _)| whole.is_none_or(|(other, _)| other < *end)) {
            out.push_str(&text[copied..i]);
            out.push_str(own_expressions[n].0);
            (i, copied) = (end, end);
            continue;
        }
        if let Some((end, n)) = whole {
            out.push_str(&text[copied..i]);
            out.push_str(&format!("max({}{}{})", NO_KEY.0, absent_expressions[n].0, NO_KEY.1));
            (i, copied) = (end, end);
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
            out.push_str(&format!("max({}{key}{})", NO_KEY.0, NO_KEY.1));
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
    // With an arm in parentheses before it, from the first: this one is an
    // arm too.
    let start = find_keyword(&text, "SELECT", 0).map(|at| {
        let after_an_arm = ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| find_keyword(&text[..at], k, 0).is_some());
        if after_an_arm { 0 } else { at }
    });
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

/// `t` with an item that repeats another written as an expression of its
/// own, where the grouping sets name both: `SELECT n AS a, n AS b … ROLLUP
/// (1, 2)` has two keys, and `b` is NULL in the rows of the set `(1)`.
fn keys_told_apart(t: &str) -> Option<String> {
    let has = |w: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(t, w);
    if !(has(b"rollup") || has(b"cube") || has(b"grouping")) || !crate::core::sql_scan::starts_with_keyword(t, "SELECT") {
        return None;
    }
    let from = find_keyword(t, "FROM", 0)?;
    let group = find_keyword(t, "GROUP BY", from)?;
    let items = crate::core::sql_scan::split_top_level(&t["SELECT".len()..from], b',');
    let read: Vec<(&str, Option<String>)> =
        items.iter().map(|i| crate::core::rql::lexer_query::split_alias(i.trim())).collect();
    let first: Vec<usize> =
        (0..read.len()).map(|at| (0..at).find(|&b| same_key(read[b].0, read[at].0)).unwrap_or(at)).collect();
    if first.iter().enumerate().all(|(at, first)| at == *first) {
        return None;
    }
    // Which items the keys name by position or by name.
    let marks: Vec<String> = (0..read.len()).map(|at| format!("(__k{at})")).collect();
    let marked: Vec<(Option<&str>, &str)> = read.iter().zip(&marks).map(|((_, a), m)| (a.as_deref(), m.as_str())).collect();
    let spec = super::grouped_select::resolve_keys(&t[group + "GROUP BY".len()..], &marked);
    let named = |at: usize| spec.contains(&marks[at]);
    let written = |at: usize| spec.split([',', '(', ')']).any(|key| same_key(key, read[at].0));
    let mut changed = false;
    let list: Vec<String> = (0..read.len())
        .map(|at| {
            let (expr, alias) = &read[at];
            if first[at] == at || !named(at) || !(named(first[at]) || written(first[at])) {
                return items[at].trim().to_string();
            }
            changed = true;
            // One more copy than the item before it that repeats it.
            let copies = first[..=at].iter().filter(|f| **f == first[at]).count();
            let name = alias.clone().unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr));
            format!("coalesce({}) AS {}", vec![expr.trim(); copies].join(", "), crate::core::rql::views::quote_ident(&name))
        })
        .collect();
    changed.then(|| format!("SELECT {} {}", list.join(", "), &t[from..]))
}

/// One query as the `UNION ALL` of its grouping sets' queries; `None` when
/// its `GROUP BY` has none of them.
fn rewrite_query(sql: &str, most: usize) -> Option<Result<String, Refusal>> {
    crate::core::stack_limit::must();
    if !concerns(sql) {
        return None;
    }
    let t = sql.trim().trim_end_matches(';').trim_end();
    let apart = keys_told_apart(t);
    let t = apart.as_deref().unwrap_or(t);
    if let Some(refusal) = super::grouped_select::aggregate_of_a_window(t) {
        return Some(Err(refusal));
    }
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
    // `GROUP BY DISTINCT …`: each set once.
    let once = super::distinct_on::strip_word(spec, "DISTINCT");
    let spec = once.unwrap_or(spec);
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
    if once.is_some() {
        let mut kept: Vec<Vec<String>> = Vec::with_capacity(sets.len());
        let within = |a: &[String], b: &[String]| a.iter().all(|k| b.iter().any(|other| same_key(k, other)));
        for set in sets {
            crate::core::cancel::text_read(kept.len() * 64);
            if !kept.iter().any(|other| within(other, &set) && within(&set, other)) {
                kept.push(set);
            }
        }
        sets = kept;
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
    let tests_sets = !having.is_empty() && find_grouping(having).is_some();
    let mut branches = Vec::with_capacity(sets.len());
    // One of the sets `HAVING` leaves out, for a query it leaves none of.
    let mut without_rows: Option<String> = None;
    let mut written = 0usize;
    for set in &sets {
        let grouped = |e: &str| {
            crate::core::cancel::text_read(set.len() * 16);
            set.iter().any(|s| same_key(s, e))
        };
        // The keys this set does not group by: NULL wherever an expression
        // reads one (`coalesce(g, 'all')`).
        let absent: Vec<&str> = keys.iter().map(String::as_str).filter(|k| !grouped(k)).collect();
        let rewrite = |text: &str, cast: &str| -> String {
            let mut out = text.to_string();
            // `GROUPING(a, b)`: bit set for each key this set does not group.
            while let Some(at) = find_grouping(&out) {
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
                out = format!("{}{}{}{}", &out[..at], bits, cast, &out[end..]);
            }
            nulls_for(&out, &absent, set)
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
                        "max({}{}{}) AS {}",
                        NO_KEY.0,
                        expr.trim(),
                        NO_KEY.1,
                        crate::core::rql::views::quote_ident(&name)
                    )
                } else {
                    // Named as the item is named: what is written in its
                    // place may be named otherwise.
                    // An `integer`, as PostgreSQL's `GROUPING` is.
                    let written = rewrite(expr.trim(), "::int4");
                    if written == expr.trim() {
                        return item.trim().to_string();
                    }
                    let name = alias.clone().unwrap_or_else(|| super::distinct_on::figure_name(expr));
                    format!("{written} AS {}", crate::core::rql::views::quote_ident(&name))
                }
            })
            .collect();
        let having = if having.is_empty() { String::new() } else { rewrite(having, "") };
        let having = if tests_sets { without_constants(&having) } else { Some(having) };
        let left_out = having.is_none();
        if left_out && without_rows.is_some() {
            continue;
        }
        let having = match having {
            Some(having) if having.is_empty() => having,
            Some(having) => format!(" {having}"),
            None => " HAVING count(*) < 0".to_string(),
        };
        let list = selected.join(", ");
        // Every branch holds the whole FROM and WHERE.
        let keyed: usize = set.iter().map(|k| k.len() + 2).sum();
        written = written.saturating_add(list.len() + body.len() + keyed + having.len());
        crate::core::stack_limit::must_fit_text(most, written);
        crate::core::cancel::text_read(body.len());
        // (Before the rows are counted: a `*` is of what is read, not of that.)
        let star = |item: &&str| item.trim() == "*" || item.trim().ends_with(".*");
        if set.is_empty() && selected.iter().map(String::as_str).any(|item| star(&item)) {
            // (Refused as `SELECT *, count(*)` is: 42803.)
            branches.push(format!("SELECT {list}, count(*) {body}{having}"));
            continue;
        }
        let branch = if !set.is_empty() {
            format!("SELECT {list} {body} GROUP BY {}{having}", set.join(", "))
        } else if super::empty_group::own_aggregate(&list) {
            format!("SELECT {list} {body}{having}")
        } else {
            // The empty set is one group, and nothing in the list says so:
            // `SELECT GROUPING(g) … GROUP BY ROLLUP (g)` was a row for
            // each row of the table.
            format!("SELECT {list} FROM (SELECT count(*) AS __n {body}{having}) __total")
        };
        if left_out {
            without_rows = Some(branch);
        } else {
            branches.push(branch);
        }
    }
    if branches.is_empty() {
        branches.extend(without_rows);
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
    fn an_arm_after_one_in_parentheses_stands_as_one() {
        assert_eq!(
            rw("(SELECT a FROM t LIMIT 1) EXCEPT SELECT a FROM t GROUP BY ROLLUP (a)"),
            "(SELECT a FROM t LIMIT 1) EXCEPT SELECT * FROM (SELECT a FROM t GROUP BY a UNION ALL SELECT max(CASE WHEN FALSE THEN a END) AS \"a\" FROM t) __grouping_sets "
        );
    }

    #[test]
    fn an_item_repeated_is_a_key_of_its_own() {
        let two = rw("SELECT n AS a, n AS b FROM t GROUP BY ROLLUP (1, 2)");
        assert!(two.starts_with("SELECT n AS a, coalesce(n, n) AS \"b\" FROM t GROUP BY n, coalesce(n, n) UNION ALL SELECT n AS a, max(CASE"), "{two}");
        assert_eq!(keys_told_apart("SELECT n AS a, n AS b FROM t GROUP BY ROLLUP (1)"), None);
        assert_eq!(keys_told_apart("SELECT n, m FROM t GROUP BY ROLLUP (1, 2)"), None);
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
            c.contains("max(CASE WHEN FALSE THEN a END) AS \"a\", b, 2::int4 AS \"grouping\" FROM t GROUP BY b"),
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
        // Wherever it stands in an expression.
        let deep = rw("SELECT GROUPING(a)+GROUPING(b), coalesce(GROUPING(a), 0) FROM t GROUP BY GROUPING SETS ((a), (b))");
        assert!(deep.starts_with("SELECT 0::int4+1::int4 AS"), "{deep}");
        assert!(deep.contains("coalesce(1::int4, 0) AS"), "{deep}");
    }

    #[test]
    fn a_key_the_set_groups_by_is_kept_whatever_it_reads() {
        assert_eq!(
            rw("SELECT k, k + 1, count(*) FROM t GROUP BY GROUPING SETS ((k), (k + 1)) HAVING k + 1 > 0"),
            "SELECT k, max(CASE WHEN FALSE THEN k + 1 END) AS \"?column?\", count(*) FROM t GROUP BY k \
             HAVING max(CASE WHEN FALSE THEN k + 1 END) > 0 UNION ALL \
             SELECT max(CASE WHEN FALSE THEN k END) AS \"k\", k + 1, count(*) FROM t GROUP BY k + 1 HAVING k + 1 > 0"
        );
        // Inside an expression, and beside the column by itself.
        assert_eq!(
            nulls_for("upper(t) || t || upper(tt)", &["t"], &["upper(t)".to_string()]),
            "upper(t) || max(CASE WHEN FALSE THEN t END) || upper(tt)"
        );
        // The longer key wins, whichever of them the set has.
        assert_eq!(nulls_for("k + 1", &["k + 1"], &["k".to_string()]), "max(CASE WHEN FALSE THEN k + 1 END)");
        assert_eq!(nulls_for("(k + 1) * 2", &["k + 1"], &["(k + 1) * 2".to_string()]), "(k + 1) * 2");
        // However it is spaced and bracketed.
        assert_eq!(nulls_for("k+1", &["k"], &["(k + 1)".to_string()]), "k + 1");
        assert_eq!(nulls_for("abs( K ) + 1", &["k"], &["abs(k)".to_string()]), "abs(k) + 1");
        assert_eq!(nulls_for("t || 'A'", &["t"], &["t||'a'".to_string()]), "max(CASE WHEN FALSE THEN t END) || 'A'");
        assert_eq!(nulls_for("k + 1.5", &["k + 1"], &["k".to_string()]), "k + 1.5");
        // Only where it is an operand by itself.
        let null = "max(CASE WHEN FALSE THEN k END)";
        assert_eq!(nulls_for("2 * k + 1", &["k"], &["k + 1".to_string()]), format!("2 * {null} + 1"));
        assert_eq!(nulls_for("k + 1 * 2", &["k"], &["k + 1".to_string()]), format!("{null} + 1 * 2"));
        assert_eq!(nulls_for("k + 1::text", &["k"], &["k + 1".to_string()]), format!("{null} + 1::text"));
        assert_eq!(nulls_for("2 * k + 1", &["k + 1"], &["k".to_string()]), "2 * k + 1");
        assert_eq!(nulls_for("k + 1 + 2 > 0", &["k"], &["k + 1".to_string()]), "k + 1 + 2 > 0");
        assert_eq!(nulls_for("1 + k * -2", &["k"], &["k * -2".to_string()]), "1 + k * -2");
        assert_eq!(nulls_for("abs(k)::text", &["k"], &["abs(k)".to_string()]), "abs(k)::text");
    }

    #[test]
    fn a_having_of_grouping_alone_picks_the_sets() {
        assert_eq!(
            rw("SELECT k FROM t GROUP BY ROLLUP(k) HAVING GROUPING(k)=1"),
            "SELECT max(CASE WHEN FALSE THEN k END) AS \"k\" FROM t"
        );
        assert_eq!(rw("SELECT k FROM t GROUP BY ROLLUP(k) HAVING GROUPING(k) = 0 AND count(*) > 1"), "SELECT k FROM t GROUP BY k HAVING count(*) > 1");
        assert_eq!(
            rw("SELECT k FROM t GROUP BY ROLLUP(k) HAVING GROUPING(k) = 1 OR count(*) > 1"),
            "SELECT k FROM t GROUP BY k HAVING 0 = 1 OR count(*) > 1 UNION ALL \
             SELECT max(CASE WHEN FALSE THEN k END) AS \"k\" FROM t HAVING 1 = 1 OR count(*) > 1"
        );
        // None left: one that has no rows says what the columns are.
        assert_eq!(rw("SELECT k FROM t GROUP BY ROLLUP(k) HAVING GROUPING(k) > 1"), "SELECT k FROM t GROUP BY k HAVING count(*) < 0");
        for (term, value) in [
            ("0+1 = 1", Some(Some(true))),
            ("NOT 1 = 1", Some(Some(false))),
            ("3 IN (1,3)", Some(Some(true))),
            ("1 = NULL", Some(None)),
            ("count(*) > 1", None),
            ("k = 1", None),
            ("\"k\" = 1", None),
        ] {
            assert_eq!(constant_term(term), value, "{term}");
        }
    }

    #[test]
    fn an_absent_keys_text_is_told() {
        assert_eq!(absent_key("CASE WHEN FALSE THEN bo END"), Some("bo"));
        assert_eq!(absent_key("case when false then a.j end"), Some("a.j"));
        assert_eq!(absent_key("CASE WHEN bo THEN 1 END"), None);
        assert_eq!(absent_key("bo"), None);
    }
}

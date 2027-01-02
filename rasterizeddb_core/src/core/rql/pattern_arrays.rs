//! `x ~ ANY (array)` and the arrays `ANY` and `ALL` are written over.
//!
//! The readers of a condition know `x = ANY (…)` over a literal or an
//! `ARRAY[…]`, and one pattern on the right of a match. PostgreSQL prints a
//! view's `x IN ('a', 'b')` with the array in parentheses of its own
//! (`x = ANY ((ARRAY['a'::varchar, 'b'::varchar])::text[])`), and takes a
//! match by its operator (`~`, `~*`, `~~`, `~~*` and their `!` forms) over an
//! array as it takes any other operator.
//!
//! - The array's own parentheses are taken off; a cast inside them is written
//!   on each element, and the one outside stays the array's.
//! - A match over an array whose elements are written out is the `OR` (`ANY`)
//!   or `AND` (`ALL`) of one match an element, as
//!   `sql_scan::like_quantified_arrays` writes constant patterns.
//! - One over any other array (a column, a call, a subquery's rows) is
//!   `__rdb_matches(x, array, '~~ ANY')`, which reads the array of each row.
//!   Compared with TRUE, so that the item is still named `?column?`.
//! - `x ~~ 'a%'` is `x LIKE 'a%'`.

use super::whole_rows::{Kind, Text};
use crate::core::sql_scan::{contains_ignore_ascii_case, operand_start, quantified_patterns, starts_with_keyword};

/// The statement with the arrays above spelled out; `None` when it has none.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    let quantified = [&b"ANY"[..], b"ALL", b"SOME"].iter().any(|w| contains_ignore_ascii_case(sql, w))
        && (sql.contains('~')
            || contains_ignore_ascii_case(sql, b"LIKE")
            || (contains_ignore_ascii_case(sql, b"ARRAY[") && sql.contains(']')));
    if !quantified && !sql.contains("~~") {
        return None;
    }
    // A CHECK is stored as it is written, and has a reader of its own.
    let head = sql.trim_start();
    if ["CREATE", "ALTER"].iter().any(|w| starts_with_keyword(head, w)) && contains_ignore_ascii_case(sql, b"CHECK") {
        return None;
    }
    // What a table, an index or a policy keeps is read by others than a query.
    let calls = !starts_with_keyword(head, "ALTER")
        && (!starts_with_keyword(head, "CREATE")
            || ["VIEW", "TABLE"].iter().any(|w| contains_ignore_ascii_case(sql, w.as_bytes()))
                && !["GENERATED", "INDEX", "POLICY", "TRIGGER", "RULE", "FUNCTION", "PROCEDURE"]
                    .iter()
                    .any(|w| contains_ignore_ascii_case(sql, w.as_bytes())));
    let most = crate::core::stack_limit::most_text(sql.len());
    let mut out: Option<String> = None;
    let mut from = 0;
    // From the front, each read anew: one may stand in another's operand.
    loop {
        let current = out.as_deref().unwrap_or(sql);
        let Some(Change { start, end, text, read }) = next(current, from, most, calls) else { break };
        crate::core::cancel::text_read(current.len());
        let mut whole = String::with_capacity(current.len() + text.len());
        whole.push_str(&current[..start]);
        whole.push_str(&text);
        whole.push_str(&current[end..]);
        crate::core::stack_limit::must_fit_text(most, whole.len());
        from = start + read;
        out = Some(whole);
    }
    out
}

/// `start..end` of the statement written as `text`, whose first `read` bytes
/// hold nothing more to change.
struct Change {
    start: usize,
    end: usize,
    text: String,
    read: usize,
}

fn change(start: usize, end: usize, text: String) -> Option<Change> {
    Some(Change { start, end, read: text.len(), text })
}

/// The first change after `from`.
fn next(sql: &str, from: usize, most: usize, calls: bool) -> Option<Change> {
    let t = Text::new(sql)?;
    for i in 1..t.t.len() {
        if t.t[i].start < from {
            continue;
        }
        if t.is_any(i, &["ANY", "ALL", "SOME"]) && t.paren(i + 1) {
            let close = t.t[i + 1].mate;
            if let Some(hit) = matched(&t, i, close, most, calls) {
                return Some(hit);
            }
            // (`WHERE x > ALL ((SELECT …))` has no array.)
            if compared(&t, i)
                && let Some(array) = without_parentheses(&t, i + 2, close)
            {
                return change(t.t[i + 2].start, t.t[close - 1].end, array);
            }
            continue;
        }
        if t.text(i) == "~"
            && let Some((first, word)) = operator_ending(&t, i)
            && let Some(like) = like_of(word)
            && one_value(&t, i + 1)
        {
            return change(t.t[first].start, t.t[i].end, format!(" {like} "));
        }
        // `~~*`, whose last sign is a token of another kind.
        if t.kind(i) == Some(Kind::Star)
            && t.text(i - 1) == "~"
            && let Some((first, word)) = operator_ending(&t, i)
            && let Some(like) = like_of(word)
            && one_value(&t, i + 1)
        {
            return change(t.t[first].start, t.t[i].end, format!(" {like} "));
        }
    }
    None
}

/// The match operator whose last sign is token `last`: its first token and
/// its spelling. `None` where the sign is another operator's, or goes on.
fn operator_ending<'a>(t: &Text<'a>, last: usize) -> Option<(usize, &'a str)> {
    let sign = |i: usize| matches!(t.kind(i), Some(Kind::Other | Kind::Star)) && !t.text(i).bytes().any(|b| b.is_ascii_alphanumeric() || matches!(b, b'\'' | b'"' | b'$' | b':'));
    if !sign(last) || (sign(last + 1) && t.t[last + 1].start == t.t[last].end) {
        return None;
    }
    let mut first = last;
    while first > 0 && sign(first - 1) && t.t[first - 1].end == t.t[first].start {
        first -= 1;
    }
    let word = t.span(first, last + 1);
    (first > 0 && ["~", "~*", "!~", "!~*", "~~", "~~*", "!~~", "!~~*"].contains(&word)).then_some((first, word))
}

fn like_of(operator: &str) -> Option<&'static str> {
    Some(match operator {
        "~~" => "LIKE",
        "~~*" => "ILIKE",
        "!~~" => "NOT LIKE",
        "!~~*" => "NOT ILIKE",
        _ => return None,
    })
}

/// Whether the value at token `i` is one of its own, up to what cannot join
/// it: `LIKE` takes `'a' || '%'` for its pattern, and `~~` the `'a'`.
fn one_value(t: &Text<'_>, i: usize) -> bool {
    let mut i = match t.kind(i) {
        Some(Kind::Open) if t.paren(i) => t.t[i].mate + 1,
        Some(Kind::Other) if t.text(i).starts_with('\'') => i + 1,
        Some(Kind::Word | Kind::Quoted) if !t.is_any(i, &["ANY", "ALL", "SOME", "CASE", "ARRAY", "CAST"]) => {
            let mut i = i + 1;
            while t.kind(i) == Some(Kind::Dot) {
                i += 2;
            }
            if t.paren(i) { t.t[i].mate + 1 } else { i }
        }
        _ => return false,
    };
    while t.text(i) == ":" && t.text(i + 1) == ":" {
        i += 3;
        if t.paren(i) {
            i = t.t[i].mate + 1;
        }
    }
    match t.kind(i) {
        None | Some(Kind::Close | Kind::Comma | Kind::Word | Kind::Quoted) => true,
        Some(Kind::Other) => matches!(t.text(i), "=" | "<" | ">" | ";"),
        _ => false,
    }
}

/// Whether a comparison stands before the quantifier at token `i`.
fn compared(t: &Text<'_>, i: usize) -> bool {
    t.kind(i - 1) == Some(Kind::Other) && matches!(t.text(i - 1), "=" | "<" | ">" | "~")
        || t.kind(i - 1) == Some(Kind::Star)
        || t.is_any(i - 1, &["LIKE", "ILIKE"])
}

/// A match over the array `i + 2 .. close`.
fn matched(t: &Text<'_>, i: usize, close: usize, most: usize, calls: bool) -> Option<Change> {
    let (first, operator) = if t.is_any(i - 1, &["LIKE", "ILIKE"]) {
        let like = if t.is(i - 1, "ILIKE") { "ILIKE" } else { "LIKE" };
        let negated = i > 1 && t.is(i - 2, "NOT");
        (if negated { i - 2 } else { i - 1 }, format!("{}{like}", if negated { "NOT " } else { "" }))
    } else {
        let (first, word) = operator_ending(t, i - 1)?;
        (first, like_of(word).unwrap_or(word).to_string())
    };
    let start = operand_start(t.sql, t.t[first].start)?;
    let operand = t.sql[start..t.t[first].start].trim();
    if operand.is_empty() {
        return None;
    }
    let every = t.is(i, "ALL");
    let end = t.t[close].end;
    // Written once an element: its calls have to answer the same each time.
    let again = super::correlated::same_answer(operand) && !contains_ignore_ascii_case(operand, b"SELECT");
    let Some(elements) = again.then(|| elements_of(t, i + 2, close)).flatten() else {
        let array = if calls { array_read(t, i + 2, close)? } else { return None };
        let opening = format!("(__rdb_matches({operand}, ");
        let quantifier = if every { "ALL" } else { "ANY" };
        // The array may be a query with matches of its own.
        let read = opening.len();
        let text = format!("{opening}{array}, '{operator} {quantifier}') = true)");
        crate::core::stack_limit::must_fit_text(most, t.sql.len().saturating_add(text.len()));
        return Some(Change { start, end, text, read });
    };
    let text = match elements {
        None => format!("({operand} {operator} NULL::text)"),
        Some(list) if list.is_empty() => (if every { "(1 = 1)" } else { "(1 = 0)" }).to_string(),
        Some(list) => {
            let grown = list.iter().map(|e| e.len() + operand.len() + operator.len() + 8).fold(t.sql.len(), usize::saturating_add);
            crate::core::stack_limit::must_fit_text(most, grown);
            let parts: Vec<String> = list.iter().map(|e| format!("{operand} {operator} {e}")).collect();
            format!("({})", parts.join(if every { " AND " } else { " OR " }))
        }
    };
    change(start, end, text)
}

/// The array `lo..hi` as one value: a query's rows as an array of them.
/// `None` for a parameter that has no value yet.
fn array_read(t: &Text<'_>, lo: usize, hi: usize) -> Option<String> {
    let (mut from, mut to) = (lo, hi);
    while t.paren(from) && t.t[from].mate + 1 == to {
        (from, to) = (from + 1, to - 1);
    }
    if from >= to {
        return None;
    }
    if t.is_any(from, &["SELECT", "WITH"]) {
        return Some(format!("ARRAY({})", t.span(from, to)));
    }
    if t.is(from, "VALUES") {
        // (By name: no array is made of `*`. A row of more values than one is
        // refused there.)
        let row = from + 1;
        let one = t.paren(row) && crate::core::sql_scan::split_top_level(t.span(row + 1, t.t[row].mate), b',').len() == 1;
        let column = if one { "column1" } else { "*" };
        return Some(format!("ARRAY(SELECT {column} FROM ({}) AS __rdb_v)", t.span(from, to)));
    }
    let text = t.span(from, to);
    if text.starts_with('$') {
        return None;
    }
    // An untyped constant is an array of texts.
    let constant = text.starts_with('\'') && crate::core::sql_scan::quoted_end(text.as_bytes(), 0, b'\'') == text.len();
    Some(if constant { format!("{text}::text[]") } else { text.to_string() })
}

/// The elements of the array `lo..hi`, each as SQL: `Some(None)` for a NULL
/// array, `None` where they are not written out.
#[allow(clippy::option_option)]
fn elements_of(t: &Text<'_>, lo: usize, hi: usize) -> Option<Option<Vec<String>>> {
    let owned = without_parentheses(t, lo, hi);
    let text = owned.as_deref().unwrap_or_else(|| t.span(lo, hi));
    if let Some(constant) = quantified_patterns(text) {
        return Some(constant.map(|list| {
            list.iter()
                .map(|e| match e {
                    Some(e) => format!("'{}'", e.replace('\'', "''")),
                    None => "NULL::text".to_string(),
                })
                .collect()
        }));
    }
    let t = Text::new(text)?;
    let (list, cast) = array_of(&t, 0, t.t.len())?;
    // A cast to anything but text is no pattern's.
    let named: String = cast.chars().filter(|c| !c.is_whitespace()).collect::<String>().to_ascii_lowercase();
    if !matches!(named.as_str(), "" | "::text[]" | "::varchar[]" | "::charactervarying[]") {
        return None;
    }
    Some(Some(list.into_iter().map(|e| if e.eq_ignore_ascii_case("NULL") { "NULL::text".to_string() } else { format!("({e})") }).collect()))
}

/// The elements of `ARRAY[…]` at `lo..hi`, and the casts after it as written.
/// `None` for anything else, and for an array of arrays.
fn array_of(t: &Text<'_>, lo: usize, hi: usize) -> Option<(Vec<String>, String)> {
    if !t.is(lo, "ARRAY") || t.text(lo + 1) != "[" {
        return None;
    }
    let close = t.t[lo + 1].mate;
    if close >= hi {
        return None;
    }
    let mut list = Vec::new();
    if close > lo + 2 {
        for (a, b) in t.split(lo + 2, close) {
            if a >= b || t.text(a) == "[" || t.is(a, "ARRAY") {
                return None;
            }
            list.push(t.span(a, b).to_string());
        }
    }
    let cast = t.span(close + 1, hi).trim();
    (cast.is_empty() || (cast.starts_with("::") && cast.ends_with(']'))).then(|| (list, cast.to_string()))
}

/// The array `lo..hi` without the parentheses of its own, or `None` where it
/// has none or is no `ARRAY[…]` and no column.
fn without_parentheses(t: &Text<'_>, lo: usize, hi: usize) -> Option<String> {
    crate::core::stack_limit::must();
    if !t.paren(lo) || t.t[lo].mate >= hi {
        return None;
    }
    let mate = t.t[lo].mate;
    let outer = t.span(mate + 1, hi).trim();
    if !(outer.is_empty() || (outer.starts_with("::") && outer.ends_with(']'))) {
        return None;
    }
    let inside = without_parentheses(t, lo + 1, mate).unwrap_or_else(|| t.span(lo + 1, mate).to_string());
    let inner = Text::new(&inside)?;
    if let Some((list, cast)) = array_of(&inner, 0, inner.t.len()) {
        if outer.is_empty() || cast.is_empty() {
            return Some(format!("{inside}{outer}"));
        }
        // Two casts in a row: the first one, of each element.
        let element = cast.strip_suffix("[]")?;
        if element.contains('[') || element[2..].contains("::") {
            return None;
        }
        let list: Vec<String> = list.iter().map(|e| format!("({e}){element}")).collect();
        return Some(format!("ARRAY[{}]{outer}", list.join(", ")));
    }
    // `((x.list))`
    let column = inner.t.len() <= 3 && (0..inner.t.len()).all(|i| if i == 1 { inner.kind(i) == Some(Kind::Dot) } else { matches!(inner.kind(i), Some(Kind::Word | Kind::Quoted)) });
    (column && inner.t.len() != 2 && outer.is_empty()).then_some(inside)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_match_over_an_array_is_one_an_element() {
        for (from, to) in [
            ("SELECT 1 FROM t WHERE s ~ ANY ('{^a,z$}')", "SELECT 1 FROM t WHERE (s ~ '^a' OR s ~ 'z$')"),
            ("SELECT 1 FROM t WHERE s !~* ALL (ARRAY['^a', NULL])", "SELECT 1 FROM t WHERE (s !~* '^a' AND s !~* NULL::text)"),
            ("SELECT 1 FROM t WHERE s !~~ ALL ('{a%}'::text[]) AND b", "SELECT 1 FROM t WHERE (s NOT LIKE 'a%') AND b"),
            ("SELECT 1 FROM t WHERE s ~~* SOME ('{a%}')", "SELECT 1 FROM t WHERE (s ILIKE 'a%')"),
            ("SELECT s LIKE ANY (ARRAY['a' || '%', x.b]) FROM t", "SELECT (s LIKE ('a' || '%') OR s LIKE (x.b)) FROM t"),
            ("SELECT 1 FROM t WHERE s NOT LIKE ALL ((ARRAY[lower(x)])::text[])", "SELECT 1 FROM t WHERE (s NOT LIKE (lower(x)))"),
            ("SELECT 1 FROM t WHERE s ~ ANY ('{}')", "SELECT 1 FROM t WHERE (1 = 0)"),
            ("SELECT 1 FROM t WHERE s ~ ALL ('{}')", "SELECT 1 FROM t WHERE (1 = 1)"),
            ("SELECT 1 FROM t WHERE ((s)::text ~~ 'a%'::text)", "SELECT 1 FROM t WHERE ((s)::text  LIKE  'a%'::text)"),
            ("SELECT 1 FROM t WHERE s !~~* 'a' AND b", "SELECT 1 FROM t WHERE s  NOT ILIKE  'a' AND b"),
        ] {
            assert_eq!(rewrite(from).as_deref(), Some(to), "{from}");
        }
    }

    #[test]
    fn a_match_over_the_array_of_a_row_is_a_call() {
        for (from, to) in [
            ("SELECT s LIKE ANY (t.list) FROM t", "SELECT (__rdb_matches(s, t.list, 'LIKE ANY') = true) FROM t"),
            ("SELECT 1 FROM t WHERE NOT s !~* ALL ((list))", "SELECT 1 FROM t WHERE NOT (__rdb_matches(s, list, '!~* ALL') = true)"),
            (
                "SELECT 1 FROM t WHERE s NOT LIKE SOME (SELECT p FROM u WHERE p ~ ANY (q))",
                "SELECT 1 FROM t WHERE (__rdb_matches(s, ARRAY(SELECT p FROM u WHERE (__rdb_matches(p, q, '~ ANY') = true)), 'NOT LIKE ANY') = true)",
            ),
            (
                "SELECT 1 FROM t WHERE s ~~ ANY (VALUES ('a'), ('b'))",
                "SELECT 1 FROM t WHERE (__rdb_matches(s, ARRAY(SELECT column1 FROM (VALUES ('a'), ('b')) AS __rdb_v), 'LIKE ANY') = true)",
            ),
            (
                "SELECT 1 FROM t WHERE random()::text ~ ANY ('{1,2}')",
                "SELECT 1 FROM t WHERE (__rdb_matches(random()::text, '{1,2}'::text[], '~ ANY') = true)",
            ),
            (
                "SELECT 1 FROM t WHERE s ~ ANY ((SELECT l FROM u)::text[])",
                "SELECT 1 FROM t WHERE (__rdb_matches(s, (SELECT l FROM u)::text[], '~ ANY') = true)",
            ),
        ] {
            assert_eq!(rewrite(from).as_deref(), Some(to), "{from}");
        }
    }

    #[test]
    fn an_array_s_own_parentheses_are_taken_off() {
        for (from, to) in [
            ("SELECT 1 FROM t WHERE a = ANY ((ARRAY[1, 9])::int[])", "SELECT 1 FROM t WHERE a = ANY (ARRAY[1, 9]::int[])"),
            ("SELECT 1 FROM t WHERE a <> ALL (((ARRAY[a, 9])))", "SELECT 1 FROM t WHERE a <> ALL (ARRAY[a, 9])"),
            (
                "SELECT 1 FROM t WHERE a = ANY ((ARRAY[1.6, 9]::int[])::bigint[])",
                "SELECT 1 FROM t WHERE a = ANY (ARRAY[(1.6)::int, (9)::int]::bigint[])",
            ),
            ("SELECT 1 FROM t WHERE a = ANY ((t.list)) AND 'ARRAY[]' = 'x'", "SELECT 1 FROM t WHERE a = ANY (t.list) AND 'ARRAY[]' = 'x'"),
        ] {
            assert_eq!(rewrite(from).as_deref(), Some(to), "{from}");
        }
    }

    #[test]
    fn what_is_another_is_left() {
        for sql in [
            "SELECT 1 FROM t WHERE s ~ ANY ($1)",
            "CREATE INDEX i ON t (a) WHERE s ~ ANY (list)",
            "SELECT 1 FROM t WHERE a = ANY ((SELECT ARRAY[1]))",
            "SELECT 1 FROM t WHERE a = ANY (ARRAY[1, 2])",
            "SELECT 'x ~ ANY (''{a}'')', 'a ~~ b' FROM t",
            "SELECT 1 FROM t WHERE s ~~ 'a' || '%'",
            "CREATE TABLE t (s text CHECK (s ~~ 'a%'))",
            "SELECT 1 FROM t WHERE s ~ 'a' UNION ALL (SELECT 2)",
            "SELECT array_agg(ARRAY[1]) FILTER (WHERE all (true)) FROM t",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }
}

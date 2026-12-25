//! A `WHERE` clause's comparisons under a nondeterministic collation.
//!
//! A comparison with a case-insensitive column as an operand reads the
//! column's key companion (`core::rql::collation`) instead, and its other
//! side is folded the same way: a string literal in place, so the clause
//! stays the column-against-literal shape every index and filter answers,
//! anything else through the key function. `name = 'Bob'` becomes
//! `__ci_name = 'bob'`; `name IN ('A', $1)` becomes `__ci_name IN ('a',
//! __rdb_ci_key($1))`; `name LIKE 'B%'` becomes `__ci_name LIKE 'b%'`.
//!
//! Comparisons answered by the bytes otherwise would be different answers,
//! so what this cannot carry over is refused: a regular expression or
//! `SIMILAR TO` over such a column (PostgreSQL refuses them too:
//! "nondeterministic collations are not supported for regular
//! expressions"), `IN (SELECT …)`, and two columns of different collations
//! compared (42P22).
//!
//! Text made from such a column (a concatenation, `COALESCE`, `upper`,
//! `trim`, `substring`, …: `TEXT_CALLS`) is text under the column's
//! collation, compared on keys through the key function. Any other
//! expression over one (`length(name) = 3`) is compared as it is.

use std::cell::Cell;

use smallvec::SmallVec;

use super::predicate_rewrite::{Tok, lex, resolve_column};
use crate::core::rql::collation::{self, Strength};
use crate::core::row::schema::SchemaField;

/// The clause with each comparison over a nondeterministic column on its
/// key; unchanged when the table has none.
pub(crate) fn rewrite(clause: &str, schema: &SmallVec<[SchemaField; 20]>) -> Result<String, String> {
    if !collation::any_order(schema) {
        return Ok(clause.to_string());
    }
    rewrite_with(clause, schema)
}

/// [`rewrite`] over the columns `columns` resolves: one table's, or the
/// relations of a join ([`Relations`]).
pub(crate) fn rewrite_with(clause: &str, columns: &dyn Columns) -> Result<String, String> {
    if clause.trim().is_empty() {
        return Ok(clause.to_string());
    }
    // Term by term, and a term this changes nothing in is kept as it was
    // written. The lexer is the scan's: it drops a cast's parentheses and
    // respaces what it reads, which is the same condition to the scan and
    // not to the evaluator's lift after this pass. Rendered back whole, a
    // clause this had nothing to say about came out changed: `(floor(extract
    // (month FROM (f(d.placed, d.__t7_placed))::timestamp)))::int = 4` on a
    // table with a case-insensitive column answered "column d.__t7_placed
    // does not exist".
    let mut out = String::with_capacity(clause.len() + 16);
    for (k, piece) in and_terms(clause).into_iter().enumerate() {
        if k > 0 {
            out.push_str(" AND ");
        }
        // `||` and the bitwise operators (`#`, `&`, `|`, `~`) are not the
        // lexer's tokens (an operand holding one is the evaluator's, lifted
        // after this pass), and the clause was refused here with
        // "unexpected character '|'": every string concatenation in the
        // WHERE of a table with such a column, which for the SQL Server
        // front end is every table. Carried through as words and written
        // back.
        // An explicit deterministic collation (`a = 'X' COLLATE "C"`, the
        // SQL Server front end's `COLLATE Latin1_General_CS_AS` / `_BIN2`)
        // outranks the column's: compared by its bytes, as PostgreSQL and
        // SQL Server compare it. It was dropped, and the comparison stayed
        // case-insensitive (`DELETE … WHERE a = 'X' COLLATE …_CS_AS`
        // deleted `'x'` too).
        if let Some(bare) = without_binary_collations(piece, columns)? {
            out.push_str(&bare);
            continue;
        }
        // A term that reads no such column is as it was: the lexer below has
        // no word for an `ARRAY[…]`.
        if !names_ci(piece, columns) {
            out.push_str(constants_alone(piece).as_deref().unwrap_or(piece));
            continue;
        }
        if is_the_evaluators(piece) {
            out.push_str(piece);
            continue;
        }
        let whole = piece;
        let quantified = quantified_comparisons(piece, columns);
        let piece = quantified.as_deref().unwrap_or(piece);
        let bracketed = cast_conditions(piece);
        let read = bracketed.as_deref().unwrap_or(piece);
        let masked = mask_operators(read);
        let touched = Cell::new(false);
        let toks = match lex(masked.as_deref().unwrap_or(read)) {
            // `array[name] = array['BOB']`: the lexer has no word for it, and
            // the evaluator compares the elements by their keys.
            Err(_) if builds_an_array(whole) => {
                out.push_str(&as_the_evaluators(whole.trim()));
                continue;
            }
            read => read,
        };
        let rendered = toks.and_then(|toks| condition(&toks, columns, &touched));
        let rendered = match rendered {
            Ok(rendered) => rendered.join(" "),
            // One operand by its bytes decides for all of a comparison, which
            // the evaluator follows where this has no form for it
            // (`rql::collated`): a pattern, an array of several.
            Err(e) if !e.contains(ONE_BOUND) && by_the_bytes_within(whole) => {
                out.push_str(&as_the_evaluators(whole.trim()));
                continue;
            }
            Err(e) => return Err(e),
        };
        if !touched.get() {
            out.push_str(piece);
        } else if masked.is_some() {
            out.push_str(&unmask_operators(&rendered));
        } else {
            out.push_str(&rendered);
        }
    }
    Ok(out)
}

/// `piece`, which reads no such column, with each `'x' COLLATE "C"`
/// (`(CASE WHEN TRUE THEN 'x' END)`) as the literal, which an index is
/// searched by; `None` when it has none.
fn constants_alone(piece: &str) -> Option<String> {
    const WRITTEN: &str = "(CASE WHEN TRUE THEN '";
    if !piece.contains(WRITTEN) || crate::core::sql_scan::contains_ignore_ascii_case(piece, b"select") {
        return None;
    }
    let bytes = piece.as_bytes();
    let mut out = String::new();
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        // (Not the parentheses of a call or an `IN`.)
        let alone = bytes[i..].starts_with(WRITTEN.as_bytes())
            && !piece[..i].trim_end().bytes().last().is_some_and(crate::core::sql_scan::is_identifier_byte);
        let literal = i + WRITTEN.len() - 1;
        if alone
            && let Some(end) = crate::core::sql_scan::skip_quoted(bytes, literal)
            && let Some(rest) = piece.get(end..).and_then(|r| r.trim_start().strip_prefix("END)"))
        {
            out.push_str(&piece[copied..i]);
            out.push_str(&piece[literal..end]);
            copied = piece.len() - rest.len();
            i = copied;
            continue;
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&piece[copied..]);
    Some(out)
}

/// What a `BETWEEN` with one bound by the bytes is refused with: its two
/// comparisons differ, and the evaluator makes them alike.
const ONE_BOUND: &str = "BETWEEN with COLLATE \"C\" on one of its bounds";

/// The condition `piece` as a `CASE`, which the evaluator reads whole.
fn as_the_evaluators(piece: &str) -> String {
    format!("CASE WHEN ({piece}) THEN TRUE WHEN NOT ({piece}) THEN FALSE END = TRUE")
}

/// Whether `piece` has an `ARRAY[…]` in it and no subquery, which is none of
/// the evaluator's forms.
fn builds_an_array(piece: &str) -> bool {
    let bytes = piece.as_bytes();
    let (mut builds, mut i) = (false, 0usize);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        let end = name_end(bytes, i);
        if end == i {
            i += 1;
            continue;
        }
        let word = &piece[i..end];
        if word.eq_ignore_ascii_case("SELECT") {
            return false;
        }
        builds |= word.eq_ignore_ascii_case("ARRAY") && piece[end..].trim_start().starts_with('[');
        i = end;
    }
    builds
}

/// Whether `piece` was written by [`as_the_evaluators`]: a clause may be
/// rewritten twice.
fn is_the_evaluators(piece: &str) -> bool {
    let piece = piece.trim();
    let open = "CASE WHEN ".len();
    piece.starts_with("CASE WHEN (")
        && matching_close(piece.as_bytes(), open).is_some_and(|close| piece == as_the_evaluators(&piece[open + 1..close]))
}

/// Whether `piece` has a `(CASE WHEN TRUE THEN x END)` in it, `x COLLATE
/// "C"`, and is not a comparison of two values, which [`comparison`] writes
/// itself. A subquery is none of the evaluator's forms.
fn by_the_bytes_within(piece: &str) -> bool {
    let words = |text: &str, wanted: &[&str]| {
        let mut words = text.split_ascii_whitespace();
        wanted.iter().all(|w| words.next().is_some_and(|x| x.eq_ignore_ascii_case(w)))
    };
    let bytes = piece.as_bytes();
    let (mut marked, mut i) = (false, 0usize);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        let end = name_end(bytes, i);
        if end == i {
            i += 1;
            continue;
        }
        if piece[i..end].eq_ignore_ascii_case("SELECT") {
            return false;
        }
        marked |= piece[i..end].eq_ignore_ascii_case("CASE") && words(&piece[i..], &["CASE", "WHEN", "TRUE", "THEN"]);
        i = end;
    }
    if !marked {
        return false;
    }
    let one = |side: &[Tok]| side.len() == 1 || is_by_the_bytes(side);
    !lex(piece).is_ok_and(|toks| {
        operator(&toks).is_some_and(|(start, end, op)| {
            !matches!(op.as_str(), "~" | "in" | "between" | "like" | "ilike" | "similar") && one(&toks[..start]) && one(&toks[end..])
        })
    })
}

/// Where the name that begins at `at` ends, its qualifier and quotes with it.
fn name_end(bytes: &[u8], at: usize) -> usize {
    let mut end = at;
    while end < bytes.len() {
        if bytes[end] == b'"' {
            end = crate::core::sql_scan::quoted_end(bytes, end, b'"').max(end + 1);
        } else if bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'.' | b'$') || bytes[end] >= 0x80 {
            end += 1;
        } else {
            break;
        }
    }
    end.min(bytes.len())
}

/// Whether a name in `piece` may be a column with a nondeterministic
/// collation, a name with blanks around its point included.
fn names_ci(piece: &str, columns: &dyn Columns) -> bool {
    let bytes = piece.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        let end = name_end(bytes, i);
        if end == i {
            i += 1;
            continue;
        }
        let word = &piece[i..end];
        if word.starts_with('.') || word.ends_with('.') || columns.ci(word).is_some() {
            return true;
        }
        i = end;
    }
    false
}

/// `piece` with each `column op ANY (array)` (`SOME`, `ALL`) over a column
/// with a nondeterministic collation written so that the rest of this pass
/// reads it; `None` when it has none. A list written out is an `IN`, or a
/// comparison for each element. Any other array is the evaluator's
/// (`rql::collated`): the comparison becomes a `CASE`, which it reads whole.
fn quantified_comparisons(piece: &str, columns: &dyn Columns) -> Option<String> {
    if !["any", "some", "all"].iter().any(|k| crate::core::sql_scan::contains_ignore_ascii_case(piece, k.as_bytes())) {
        return None;
    }
    let bytes = piece.as_bytes();
    let mut out = String::new();
    // The last name read, and the word before it, `None` after anything else
    // than a parenthesis.
    let mut name: Option<(usize, usize)> = None;
    let mut before = true;
    let (mut copied, mut i, mut cases) = (0usize, 0usize, 0usize);
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            (name, before) = (None, false);
            continue;
        }
        let end = name_end(bytes, i);
        if end > i {
            let word = &piece[i..end];
            if word.eq_ignore_ascii_case("CASE") {
                cases += 1;
            } else if word.eq_ignore_ascii_case("END") {
                cases = cases.saturating_sub(1);
            }
            let joins = ["AND", "OR", "NOT", "WHERE", "ON"].iter().any(|k| word.eq_ignore_ascii_case(k));
            // What a `CASE` compares is the evaluator's as it is.
            name = (before && !joins && cases == 0).then_some((i, end));
            before = joins;
            i = end;
            continue;
        }
        let op = ["<>", "!=", "<=", ">=", "=", "<", ">"].into_iter().find(|op| piece[i..].starts_with(op));
        if let (Some(op), Some((from, to))) = (op, name)
            && let Some((written, close)) = quantified(&piece[from..to], op, piece, i + op.len(), columns)
        {
            out.push_str(&piece[copied..from]);
            out.push_str(&written);
            copied = close + 1;
            i = close + 1;
            (name, before) = (None, false);
            continue;
        }
        name = None;
        before = bytes[i] == b'(';
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&piece[copied..]);
    Some(out)
}

/// `column op ANY (…)`, whose quantifier begins past the blanks at `at` of
/// `piece`, as [`quantified_comparisons`] writes it, and where its closing
/// parenthesis is.
fn quantified(column: &str, op: &str, piece: &str, at: usize, columns: &dyn Columns) -> Option<(String, usize)> {
    let (_, strength) = columns.ci(column)?;
    if strength.orders_only() {
        return None;
    }
    let bytes = piece.as_bytes();
    let at = at + piece[at..].len() - piece[at..].trim_start().len();
    let word_end = name_end(bytes, at);
    let word = &piece[at..word_end];
    let all = word.eq_ignore_ascii_case("ALL");
    if !(all || word.eq_ignore_ascii_case("ANY") || word.eq_ignore_ascii_case("SOME")) {
        return None;
    }
    let open = word_end + piece[word_end..].len() - piece[word_end..].trim_start().len();
    if bytes.get(open) != Some(&b'(') {
        return None;
    }
    let close = matching_close(bytes, open)?;
    let inner = piece[open + 1..close].trim();
    let starts = |w: &str| {
        let end = name_end(inner.as_bytes(), 0);
        inner[..end].eq_ignore_ascii_case(w)
    };
    if inner.is_empty() || inner.starts_with('(') || starts("SELECT") || starts("WITH") || starts("VALUES") {
        return None;
    }
    let written = match listed(inner) {
        // Of no elements: decided whatever the column holds, NULL too.
        Some(items) if items.is_empty() => if all { "1 = 1" } else { "1 = 0" }.to_string(),
        Some(items) if (op == "=" && !all) || (matches!(op, "<>" | "!=") && all) => {
            format!("{column} {}IN ({})", if all { "NOT " } else { "" }, items.join(", "))
        }
        Some(items) => {
            let each: Vec<String> = items.iter().map(|item| format!("{column} {op} {item}")).collect();
            format!("({})", each.join(if all { " AND " } else { " OR " }))
        }
        None => {
            let whole = format!("{column} {op} {word} ({inner})");
            format!("CASE WHEN ({whole}) THEN TRUE WHEN NOT ({whole}) THEN FALSE END = TRUE")
        }
    };
    Some((written, close))
}

/// The elements of an array written out, `ARRAY['a', $1]` or `'{a,b}'`, a
/// cast to an array of text after it included. `None` for any other array.
fn listed(inner: &str) -> Option<Vec<String>> {
    let texts = |rest: &str| {
        let rest = rest.trim();
        rest.is_empty()
            || rest.strip_prefix("::").and_then(|t| t.trim().strip_suffix("[]")).is_some_and(|t| {
                ["text", "varchar", "character varying"].iter().any(|name| t.trim().eq_ignore_ascii_case(name))
            })
    };
    let items = if inner.starts_with('\'') {
        let end = crate::core::sql_scan::skip_quoted(inner.as_bytes(), 0)?;
        if !texts(inner.get(end..)?) {
            return None;
        }
        super::predicate_rewrite::pg_array_elements(&inner[..end])?
    } else {
        let end = name_end(inner.as_bytes(), 0);
        let list = inner[end..].trim_start();
        let last = list.rfind(']')?;
        // (`[]` of a cast is not the list's end.)
        let last = if list[..last].ends_with('[') { list[..last].rfind(']')? } else { last };
        if !inner[..end].eq_ignore_ascii_case("ARRAY") || !list.starts_with('[') || !texts(&list[last + 1..]) {
            return None;
        }
        let body = &list[1..last];
        let items: Vec<String> = crate::core::sql_scan::split_top_level(body, b',').into_iter().map(str::to_string).collect();
        // An array of arrays, or a slice among them.
        if items.iter().any(|item| item.contains('[') && !item.starts_with('\'')) {
            return None;
        }
        items
    };
    Some(items)
}

/// `piece` with each condition a cast is made of, `(a = 'x')::int`, as the
/// `CASE` it means; `None` when it has none. The lexer drops a cast's
/// parentheses, and the comparison inside was read as one with `'x'::int`.
fn cast_conditions(piece: &str) -> Option<String> {
    use crate::core::rql::expr::{is_predicate, joins_conditions};
    if !piece.contains(')') || !piece.contains("::") {
        return None;
    }
    let bytes = piece.as_bytes();
    let mut out = String::new();
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        // Not a call's parentheses.
        let groups = bytes[i] == b'('
            && !piece[..i].trim_end().as_bytes().last().is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'"'));
        if groups
            && let Some(close) = matching_close(bytes, i)
            && piece[close + 1..].trim_start().starts_with("::")
        {
            let inner = piece[i + 1..close].trim();
            if is_predicate(inner) || joins_conditions(inner) {
                out.push_str(&piece[copied..i]);
                out.push_str(&format!("CASE WHEN {inner} THEN TRUE WHEN NOT ({inner}) THEN FALSE END"));
                copied = close + 1;
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&piece[copied..]);
    Some(out)
}

/// `term` with each `COLLATE "C"` (or `POSIX`, `ucs_basic`) taken out, when
/// it has one: such a term compares the bytes it reads. `None` when it has
/// none. A term that also holds an `OR` is refused: its other branches may
/// still need a column's key, which this does not tell apart.
fn without_binary_collations(term: &str, columns: &dyn Columns) -> Result<Option<String>, String> {
    let bytes = term.as_bytes();
    let word = |at: usize, w: &str| {
        term.get(at..at + w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w))
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_'))
            && bytes.get(at + w.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
    };
    let mut spans = Vec::new();
    let mut has_or = false;
    let mut dictionary = false;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        if word(i, "OR") {
            has_or = true;
        }
        if word(i, "COLLATE") {
            let rest = &term[i + "COLLATE".len()..];
            let lead = rest.len() - rest.trim_start().len();
            let name_start = i + "COLLATE".len() + lead;
            let tail = &term[name_start..];
            let (name, len) = if let Some(q) = tail.strip_prefix('"') {
                match q.find('"') {
                    Some(e) => (&q[..e], e + 2),
                    None => break,
                }
            } else {
                let e = tail.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(tail.len());
                (&tail[..e], e)
            };
            if name.eq_ignore_ascii_case(crate::core::rql::collation::CASE_SENSITIVE_NAME) {
                dictionary = true;
            }
            if ["C", "POSIX", "ucs_basic", crate::core::rql::collation::BINARY_NAME, crate::core::rql::collation::CASE_SENSITIVE_NAME]
                .iter()
                .any(|b| name.eq_ignore_ascii_case(b))
            {
                spans.push((i, name_start + len));
            }
            i = name_start + len;
            continue;
        }
        i += 1;
    }
    if spans.is_empty() {
        return Ok(None);
    }
    if dictionary {
        // Equality is the bytes'; an order is the dictionary's, which this
        // does not have (byte order put 'A' before 'a' and 'B' before 'a').
        let upper = term.to_ascii_uppercase();
        let ordered = upper.contains(" BETWEEN ")
            || term.bytes().enumerate().any(|(k, b)| {
                (b == b'<' && term.as_bytes().get(k + 1) != Some(&b'>')) || (b == b'>' && k > 0 && term.as_bytes()[k - 1] != b'<')
            });
        if ordered {
            return Err(
                "a range comparison under a case-sensitive dictionary collation (…_CS_AS, …_as_cs) is not supported yet; \
                 only = and <> are, or a binary collation (_BIN2, utf8mb4_bin) for the byte order"
                    .to_string(),
            );
        }
    }
    if has_or {
        return Err(
            "an explicit COLLATE \"C\" in a condition with OR over a case-insensitive column is not supported yet; \
             write the OR's branches as separate conditions"
                .to_string(),
        );
    }
    let mut bare = String::with_capacity(term.len());
    let mut copied = 0;
    for (a, b) in spans {
        bare.push_str(&term[copied..a]);
        copied = b;
    }
    bare.push_str(&term[copied..]);
    // Each such column as `(CASE WHEN TRUE THEN c END)`: its value, NULL
    // kept, in a form no pass reads as the column (a bare one is moved onto
    // its key again when the clause is rewritten a second time) nor as text
    // under its collation ([`TEXT_CALLS`]): compared by its bytes.
    let b = bare.as_bytes();
    let mut out = String::with_capacity(bare.len() + 32);
    let mut i = 0usize;
    let mut copied = 0usize;
    while i < b.len() {
        if b[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(b, i).unwrap_or(b.len()).max(i + 1);
            continue;
        }
        let starts = (b[i].is_ascii_alphabetic() || b[i] == b'_' || b[i] == b'"')
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_' || b[i - 1] == b'.'));
        if !starts {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < b.len() {
            if b[j] == b'"' {
                j = crate::core::sql_scan::quoted_end(b, j, b'"');
            } else if b[j].is_ascii_alphanumeric() || b[j] == b'_' || b[j] == b'.' {
                j += 1;
            } else {
                break;
            }
        }
        let word = &bare[i..j];
        if !bare[j..].trim_start().starts_with('(') && columns.ci(word).is_some() {
            out.push_str(&bare[copied..i]);
            out.push_str(&format!("(CASE WHEN TRUE THEN {word} END)"));
            copied = j;
        }
        i = j.max(i + 1);
    }
    out.push_str(&bare[copied..]);
    Ok(Some(out))
}

/// `clause` at its top-level `AND`s: not one inside parentheses, a quoted
/// run or a `CASE`, nor a `BETWEEN`'s own. Joined by ` AND ` they are the
/// clause again; an `OR` stays inside its piece.
fn and_terms(clause: &str) -> Vec<&str> {
    let bytes = clause.as_bytes();
    let word_at = |at: usize, word: &str| -> bool {
        clause.get(at..at + word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_' || bytes[at - 1] == b'.'))
            && bytes.get(at + word.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
    };
    let mut out = Vec::new();
    let (mut depth, mut cases, mut between) = (0i32, 0i32, false);
    let (mut start, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            b if depth == 0 && b.is_ascii_alphabetic() => {
                if word_at(i, "CASE") {
                    cases += 1;
                } else if cases > 0 && word_at(i, "END") {
                    cases -= 1;
                } else if cases == 0 && word_at(i, "BETWEEN") {
                    between = true;
                } else if cases == 0 && word_at(i, "AND") {
                    if between {
                        between = false;
                    } else {
                        out.push(clause[start..i].trim());
                        start = i + "AND".len();
                    }
                }
                // Past the word, so its letters are not read as another.
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                continue;
            }
            _ => {}
        }
        // (A whole character: never into the middle of one.)
        i += clause[i..].chars().next().map_or(1, char::len_utf8);
    }
    out.push(clause[start..].trim());
    out
}

/// What an operator run is carried through the lexer as: this, its bytes
/// in hex, and `__` ([`mask_operators`]).
const MASK: &str = "__rdb_op_";

/// `||`, masked.
const CONCAT: &str = "__rdb_op_7c7c__";

/// `clause` with each run of `|`, `#` and `&`, and each `~` that negates,
/// outside a quoted run, as a word ([`MASK`]); `None` when it holds none. Not the operators the
/// lexer reads itself (`?|`, `&&`, `#>`, `@>` and the rest of
/// `PG_OPERATORS`).
fn mask_operators(clause: &str) -> Option<String> {
    let bytes = clause.as_bytes();
    let masked = |b: u8| matches!(b, b'|' | b'#' | b'&');
    // A `~` that negates (`~flags`, after an operator, a parenthesis or a
    // keyword), not one that matches (`a ~ 'x'`, after an operand): that
    // one is a regular expression's, lowered before this pass or refused
    // by the lexer as it was.
    let negates = |at: usize| -> bool {
        let before = clause[..at].trim_end();
        match before.as_bytes().last() {
            None => true,
            Some(b')' | b'\'' | b'"' | b'!') => false,
            Some(b) if b.is_ascii_alphanumeric() || *b == b'_' || *b >= 0x80 => {
                let start = before.char_indices().rev().find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |(p, c)| p + c.len_utf8());
                ["AND", "OR", "NOT", "THEN", "ELSE", "WHEN", "WHERE", "CASE", "IN", "BETWEEN", "LIKE"]
                    .iter()
                    .any(|w| before[start..].eq_ignore_ascii_case(w))
            }
            Some(_) => true,
        }
    };
    let mut out = String::new();
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if let Some(own) = super::predicate_rewrite::PG_OPERATORS.iter().find(|op| clause[i..].starts_with(**op)) {
            i += own.len();
            continue;
        }
        if clause[i..].starts_with("#>") {
            i += 2;
            continue;
        }
        let end = if bytes[i] == b'~' && negates(i) {
            i + 1
        } else if masked(bytes[i]) {
            i + bytes[i..].iter().take_while(|b| masked(**b)).count()
        } else {
            // (A whole character: never into the middle of one.)
            i += clause[i..].chars().next().map_or(1, char::len_utf8);
            continue;
        };
        out.push_str(&clause[copied..i]);
        out.push(' ');
        out.push_str(MASK);
        for b in &bytes[i..end] {
            out.push_str(&format!("{b:02x}"));
        }
        out.push_str("__ ");
        i = end;
        copied = end;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&clause[copied..]);
    Some(out)
}

/// [`mask_operators`]' words written back as the operators they are.
fn unmask_operators(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(MASK) {
        let body = &rest[at + MASK.len()..];
        let hex = body.bytes().take_while(u8::is_ascii_hexdigit).count();
        let operator: Option<String> = (hex > 0 && hex % 2 == 0 && body[hex..].starts_with("__"))
            .then(|| (0..hex).step_by(2).filter_map(|k| u8::from_str_radix(&body[k..k + 2], 16).ok()).map(char::from).collect());
        match operator {
            Some(operator) => {
                out.push_str(&rest[..at]);
                out.push_str(&operator);
                rest = &body[hex + 2..];
            }
            None => {
                out.push_str(&rest[..at + MASK.len()]);
                rest = body;
            }
        }
    }
    out.push_str(rest);
    out
}

/// Calls whose value is their text argument's, under its collation.
const TEXT_CALLS: &[&str] = &[
    "coalesce", "nullif", "trim", "ltrim", "rtrim", "btrim", "upper", "lower", "substring", "substr", "left", "right",
    "replace",
];

/// The collation an operand's text is under, when it is text made from a
/// nondeterministic column: a concatenation at depth 0, or one of
/// [`TEXT_CALLS`], reading such a column (parentheses around it aside).
/// `None` for anything else, a bare column included (it reads its key).
/// `Err` when the columns it reads are of two collations (42P22).
fn text_expression_strength(toks: &[Tok], schema: &dyn Columns) -> Result<Option<Strength>, String> {
    let mut toks = toks;
    while matches!(toks.first(), Some(Tok::LPar)) && closing(toks, 0) == Some(toks.len() - 1) {
        toks = &toks[1..toks.len() - 1];
    }
    let mut depth = 0i32;
    let concatenates = toks.iter().any(|t| {
        match t {
            Tok::LPar => depth += 1,
            Tok::RPar => depth -= 1,
            _ => {}
        }
        depth == 0 && t.is_keyword(CONCAT)
    });
    let call = matches!(toks, [Tok::Word(name), Tok::LPar, ..] if TEXT_CALLS.iter().any(|c| name.eq_ignore_ascii_case(c)))
        && closing(toks, 1) == Some(toks.len() - 1);
    if !concatenates && !call {
        return Ok(None);
    }
    let mut found: Option<Strength> = None;
    for (i, t) in toks.iter().enumerate() {
        let Tok::Word(w) = t else { continue };
        if matches!(toks.get(i + 1), Some(Tok::LPar)) {
            continue;
        }
        let Some((_, strength)) = schema.ci(w) else { continue };
        if strength.orders_only() {
            continue;
        }
        if found.is_some_and(|f| f != strength) {
            return Err("could not determine which collation to use for string comparison".to_string());
        }
        found = Some(strength);
    }
    Ok(found)
}

/// Each window's `PARTITION BY` and `ORDER BY` (`… OVER (…)` in a select
/// list) over a column with a nondeterministic collation, on its key: a
/// partition key becomes the companion, a sort key the companion and then
/// the column (as `ORDER BY` sorts one, `collation::plan_single`). `None`
/// when nothing changed.
pub(crate) fn rewrite_windows(select_list: &str, columns: &dyn Columns) -> Option<String> {
    let bytes = select_list.as_bytes();
    let mut out = String::with_capacity(select_list.len() + 16);
    let mut changed = false;
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let word_start = i == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[i - 1]);
        if word_start && bytes[i..].len() >= 4 && bytes[i..i + 4].eq_ignore_ascii_case(b"OVER") {
            let mut j = i + 4;
            if j < bytes.len() && crate::core::sql_scan::is_identifier_byte(bytes[j]) {
                i += 1;
                continue;
            }
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if bytes.get(j) == Some(&b'(') {
                let Some(close) = matching_close(bytes, j) else { return None };
                if let Some(body) = window_body(&select_list[j + 1..close], columns) {
                    out.push_str(&select_list[copied..j + 1]);
                    out.push_str(&body);
                    copied = close;
                    changed = true;
                }
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    if !changed {
        return None;
    }
    out.push_str(&select_list[copied..]);
    Some(out)
}

fn matching_close(bytes: &[u8], open: usize) -> Option<usize> {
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
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// One window's body, rewritten; `None` when it reads no such column.
fn window_body(body: &str, columns: &dyn Columns) -> Option<String> {
    let upper = body.to_ascii_uppercase();
    let find = |kw: &str| crate::core::rql::join::find_keyword(&upper, kw, 0);
    let partition = find("PARTITION");
    let order = find("ORDER");
    let frame = ["ROWS", "RANGE", "GROUPS"].iter().filter_map(|k| find(k)).min();
    let mut cuts: Vec<usize> = [partition, order, frame].into_iter().flatten().collect();
    cuts.push(body.len());
    cuts.sort();
    let mut out = String::new();
    let mut changed = false;
    let head = cuts[0];
    out.push_str(&body[..head]);
    for w in cuts.windows(2) {
        let (start, end) = (w[0], w[1]);
        let piece = &body[start..end];
        let is_partition = Some(start) == partition;
        let is_order = Some(start) == order;
        if !(is_partition || is_order) {
            out.push_str(piece);
            continue;
        }
        // `PARTITION BY` / `ORDER BY`, then the list.
        let by = crate::core::rql::join::find_keyword(&piece.to_ascii_uppercase(), "BY", 0).map(|b| b + 2);
        let Some(by) = by else {
            out.push_str(piece);
            continue;
        };
        out.push_str(&piece[..by]);
        out.push(' ');
        let mut items = Vec::new();
        for item in crate::core::sql_scan::split_top_level(&piece[by..], b',') {
            let item = item.trim();
            // The key and what follows it (`DESC NULLS LAST`).
            let key_end = item.find(char::is_whitespace).unwrap_or(item.len());
            let (key, rest) = item.split_at(key_end);
            match columns.ci(key) {
                // A `uuid` in SQL Server's order partitions by its value.
                Some((_, strength)) if strength.orders_only() && is_partition => items.push(item.to_string()),
                Some((companion, _)) => {
                    changed = true;
                    if is_partition {
                        items.push(companion);
                    } else {
                        // The key alone: values that compare equal are the
                        // window's peers (`RANK() OVER (ORDER BY v)` ranks
                        // 'a' and 'A' alike) and the next term decides
                        // between them, as SQL Server, MySQL and PostgreSQL
                        // order them. The value after the key ranked them
                        // apart and the next term never decided.
                        items.push(format!("{companion}{rest}"));
                    }
                }
                None => items.push(item.to_string()),
            }
        }
        out.push_str(&items.join(", "));
        out.push(' ');
    }
    changed.then_some(out)
}

/// Where a comparison's column operands come from.
pub(crate) trait Columns {
    /// A column operand as written (`name`, `t.name`): the companion it
    /// reads instead, and the collation; `None` when it is no column with a
    /// nondeterministic one.
    fn ci(&self, raw: &str) -> Option<(String, Strength)>;

    /// Whether the columns `a` and `b` are of one relation.
    fn of_one_relation(&self, a: &str, b: &str) -> bool;
}

impl Columns for SmallVec<[SchemaField; 20]> {
    fn ci(&self, raw: &str) -> Option<(String, Strength)> {
        let name = resolve_column(raw, self)?;
        let (companion, strength) = collation::companion(&name, self)?;
        // Keep a qualifier as written: `t.name` reads `t.__ci_name`.
        let qualifier = match raw.rfind('.') {
            Some(at) if !raw.trim_matches('"').eq_ignore_ascii_case(&name) => &raw[..=at],
            _ => "",
        };
        Some((format!("{qualifier}{}", collation::ident(&companion.name)), strength))
    }

    fn of_one_relation(&self, a: &str, b: &str) -> bool {
        resolve_column(a, self).is_some() && resolve_column(b, self).is_some()
    }
}

/// The relations of a join, each by the label its columns are qualified
/// with. A bare column is the one relation's that has it.
pub(crate) struct Relations<'a>(pub Vec<(&'a str, &'a [SchemaField])>);

impl Columns for Relations<'_> {
    fn ci(&self, raw: &str) -> Option<(String, Strength)> {
        let (qualifier, column) = match raw.rsplit_once('.') {
            Some((q, c)) => (Some(q.trim_matches('"')), c.trim_matches('"')),
            None => (None, raw.trim_matches('"')),
        };
        let mut found = self.0.iter().filter(|(label, fields)| {
            qualifier.is_none_or(|q| q.eq_ignore_ascii_case(label))
                && fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))
        });
        let (label, fields) = found.next()?;
        if qualifier.is_none() && found.next().is_some() {
            return None;
        }
        let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
        let (companion, strength) = collation::companion(&field.name, fields)?;
        Some((format!("{}.{}", collation::ident(label), collation::ident(&companion.name)), strength))
    }

    fn of_one_relation(&self, a: &str, b: &str) -> bool {
        let of = |raw: &str| {
            let (qualifier, column) = match raw.rsplit_once('.') {
                Some((q, c)) => (Some(q.trim_matches('"')), c.trim_matches('"')),
                None => (None, raw.trim_matches('"')),
            };
            self.0.iter().position(|(label, fields)| {
                qualifier.is_none_or(|q| q.eq_ignore_ascii_case(label))
                    && fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))
            })
        };
        of(a).is_some_and(|at| of(b) == Some(at))
    }
}

/// A column operand: the companion it reads instead, and the collation.
fn ci_column(toks: &[Tok], schema: &dyn Columns) -> Option<(String, Strength)> {
    let [Tok::Word(raw)] = toks else { return None };
    schema.ci(raw)
}

/// How a token changes the depth: a parenthesis, or a `CASE … END`, whose
/// conditions are the evaluator's (`rql::collated`).
fn nests(t: &Tok) -> i32 {
    match t {
        Tok::LPar => 1,
        Tok::RPar => -1,
        t if t.is_keyword("case") => 1,
        t if t.is_keyword("end") => -1,
        _ => 0,
    }
}

fn depth_split<'a>(toks: &'a [Tok], at_word: &dyn Fn(&Tok, &[Tok], usize) -> bool) -> Vec<(usize, usize)> {
    // (start, end) of each piece between separators at depth 0.
    let mut pieces = Vec::new();
    let (mut depth, mut start) = (0i32, 0usize);
    for (i, t) in toks.iter().enumerate() {
        match t {
            t if nests(t) != 0 => depth += nests(t),
            _ if depth == 0 && at_word(t, toks, i) => {
                pieces.push((start, i));
                start = i + 1;
            }
            _ => {}
        }
    }
    pieces.push((start, toks.len()));
    pieces
}

/// A boolean condition: its `AND`/`OR` terms, each rewritten.
fn condition(toks: &[Tok], schema: &dyn Columns, touched: &Cell<bool>) -> Result<Vec<String>, String> {
    crate::core::stack_limit::check()?;
    // The `AND` of a `BETWEEN … AND …` is not a connective.
    let mut between_open = vec![false; toks.len()];
    {
        let mut depth = 0i32;
        let mut pending = false;
        for (i, t) in toks.iter().enumerate() {
            match t {
                t if nests(t) != 0 => depth += nests(t),
                _ if depth == 0 && t.is_keyword("between") => pending = true,
                _ if depth == 0 && pending && t.is_keyword("and") => {
                    between_open[i] = true;
                    pending = false;
                }
                _ => {}
            }
        }
    }
    let is_connective = |t: &Tok, _: &[Tok], i: usize| (t.is_keyword("and") && !between_open[i]) || t.is_keyword("or");
    let pieces = depth_split(toks, &is_connective);
    let mut out = Vec::new();
    for (k, (start, end)) in pieces.iter().enumerate() {
        if k > 0 {
            out.push(toks[start - 1].render());
        }
        out.extend(term(&toks[*start..*end], schema, touched)?);
    }
    Ok(out)
}

/// One term: `NOT`s, a parenthesised condition, or a comparison.
fn term(toks: &[Tok], schema: &dyn Columns, touched: &Cell<bool>) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut i = 0;
    while toks.get(i).is_some_and(|t| t.is_keyword("not")) {
        out.push("NOT".to_string());
        i += 1;
    }
    let rest = &toks[i..];
    if matches!(rest.first(), Some(Tok::LPar)) && closing(rest, 0) == Some(rest.len() - 1) {
        let inner = &rest[1..rest.len() - 1];
        // A group of conditions, or one parenthesised operand compared as a
        // whole (`(a) = 'x'`), which a comparison inside it says.
        out.push("(".to_string());
        out.extend(condition(inner, schema, touched)?);
        out.push(")".to_string());
        return Ok(out);
    }
    out.extend(comparison(rest, schema, touched)?);
    Ok(out)
}

fn closing(toks: &[Tok], open: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (i, t) in toks.iter().enumerate().skip(open) {
        match t {
            Tok::LPar => depth += 1,
            Tok::RPar => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

fn render(toks: &[Tok]) -> Vec<String> {
    toks.iter().map(Tok::render).collect()
}

/// Whether `toks` read a nondeterministic column anywhere, as a word.
fn reads_ci(toks: &[Tok], schema: &dyn Columns) -> bool {
    toks.iter().enumerate().any(|(i, t)| match t {
        Tok::Word(w) => {
            !matches!(toks.get(i + 1), Some(Tok::LPar))
                && schema.ci(w).is_some()
        }
        _ => false,
    })
}

/// The comparison operator at depth 0: its token span.
fn operator(toks: &[Tok]) -> Option<(usize, usize, String)> {
    let mut depth = 0i32;
    for (i, t) in toks.iter().enumerate() {
        match t {
            t if nests(t) != 0 => depth += nests(t),
            _ if depth != 0 => {}
            Tok::Sym(s) if matches!(s.as_str(), "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") => {
                return Some((i, i + 1, s.clone()));
            }
            Tok::Sym(s) if matches!(s.as_str(), "~" | "~*" | "!~" | "!~*") => return Some((i, i + 1, "~".into())),
            Tok::Word(w) => {
                let w = w.to_ascii_lowercase();
                let not = toks.get(i + 1).map(|n| n.render().to_ascii_lowercase());
                match w.as_str() {
                    "like" | "ilike" | "in" | "between" => return Some((i, i + 1, w)),
                    "not" if matches!(not.as_deref(), Some("like" | "ilike" | "in" | "between")) => {
                        return Some((i, i + 2, not.unwrap()));
                    }
                    "similar" => return Some((i, i + 2, "similar".into())),
                    "is" => {
                        // IS [NOT] DISTINCT FROM
                        let mut j = i + 1;
                        if toks.get(j).is_some_and(|t| t.is_keyword("not")) {
                            j += 1;
                        }
                        if toks.get(j).is_some_and(|t| t.is_keyword("distinct"))
                            && toks.get(j + 1).is_some_and(|t| t.is_keyword("from"))
                        {
                            return Some((i, j + 2, "distinct".into()));
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    None
}

/// The key of a value written on the other side of a comparison: a string
/// literal folded in place, `NULL` left alone, anything else through the key
/// function.
fn folded(toks: &[Tok], strength: Strength) -> Vec<String> {
    if let [Tok::Str(s)] = toks
        && s.len() >= 2
        && s.starts_with('\'')
        && s.ends_with('\'')
    {
        let text = s[1..s.len() - 1].replace("''", "'");
        return vec![format!("'{}'", collation::key(&text, strength).replace('\'', "''"))];
    }
    if let [Tok::Word(w)] = toks
        && w.eq_ignore_ascii_case("null")
    {
        return vec!["NULL".to_string()];
    }
    let mut out = vec![format!("{}(", strength.function().expect("nondeterministic"))];
    out.extend(render(toks));
    out.push(")".to_string());
    out
}

/// `toks` without the parentheses around the whole of it.
fn unwrapped(mut toks: &[Tok]) -> &[Tok] {
    while matches!(toks.first(), Some(Tok::LPar)) && closing(toks, 0) == Some(toks.len() - 1) {
        toks = &toks[1..toks.len() - 1];
    }
    toks
}

/// Whether `toks` is one `CASE … END`.
fn is_case(toks: &[Tok]) -> bool {
    let toks = unwrapped(toks);
    if !toks.first().is_some_and(|t| t.is_keyword("case")) {
        return false;
    }
    let mut depth = 0i32;
    toks.iter().position(|t| {
        depth += nests(t);
        depth == 0
    }) == Some(toks.len() - 1)
}

/// Whether a value that the `CASE … END` in `toks` gives reads a
/// nondeterministic column. One read in its conditions alone gives the
/// answer no collation: `CASE WHEN a = 'x' THEN 1 ELSE 0 END = 1`.
fn case_gives_ci(toks: &[Tok], schema: &dyn Columns) -> bool {
    let toks = unwrapped(toks);
    if toks.len() < 2 {
        return false;
    }
    let inner = &toks[1..toks.len() - 1];
    let part = |t: &Tok| ["when", "then", "else"].iter().any(|k| t.is_keyword(k));
    depth_split(inner, &|t, _, _| part(t))
        .into_iter()
        .any(|(a, b)| a > 0 && !inner[a - 1].is_keyword("when") && reads_ci(&inner[a..b], schema))
}

/// `CASE WHEN TRUE THEN x END`: `x` by its bytes, as an explicit `COLLATE
/// "C"` is written.
fn is_by_the_bytes(toks: &[Tok]) -> bool {
    let toks = unwrapped(toks);
    is_case(toks)
        && toks.len() > 5
        && toks[1].is_keyword("when")
        && toks[2].is_keyword("true")
        && toks[3].is_keyword("then")
        && depth_split(&toks[4..toks.len() - 1], &|t, _, _| t.is_keyword("else") || t.is_keyword("when")).len() == 1
}

/// Whether `toks` is text under an explicit `COLLATE "C"`: such a `CASE`, or
/// text made from one (`c COLLATE "C" || 'x'`), which PostgreSQL gives the
/// same collation.
fn explicitly_bytes(toks: &[Tok]) -> Result<bool, String> {
    crate::core::stack_limit::check()?;
    let mut toks = unwrapped(toks);
    if let Some((Tok::Sym(cast), before)) = toks.split_last()
        && cast.starts_with("::")
    {
        toks = unwrapped(before);
    }
    if !toks.iter().any(|t| t.is_keyword("case")) {
        return Ok(false);
    }
    if is_by_the_bytes(toks) {
        return Ok(true);
    }
    let mut inner = toks;
    let mut pieces = depth_split(toks, &|t, _, _| t.is_keyword(CONCAT));
    if pieces.len() == 1 {
        let call = matches!(toks, [Tok::Word(name), Tok::LPar, ..] if TEXT_CALLS.iter().any(|c| name.eq_ignore_ascii_case(c)))
            && closing(toks, 1) == Some(toks.len() - 1);
        if !call {
            return Ok(false);
        }
        inner = &toks[2..toks.len() - 1];
        pieces = depth_split(inner, &|t, _, _| matches!(t, Tok::Comma));
    }
    for (start, end) in pieces {
        if explicitly_bytes(&inner[start..end])? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The same of what a column is compared with: an `IN` list with one such
/// item is all compared so. `Err` for a `BETWEEN` with one such bound, whose
/// two comparisons differ.
fn compared_with_bytes(right: &[Tok], op: &str) -> Result<bool, String> {
    if !right.iter().any(|t| t.is_keyword("case")) {
        return Ok(false);
    }
    match op {
        "in" => {
            let Some(close) = matches!(right.first(), Some(Tok::LPar)).then(|| closing(right, 0)).flatten() else {
                return explicitly_bytes(right);
            };
            for (start, end) in depth_split(&right[1..close], &|t, _, _| matches!(t, Tok::Comma)) {
                if explicitly_bytes(&right[1..close][start..end])? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        "between" => {
            let start = usize::from(right.first().is_some_and(|t| t.is_keyword("symmetric")));
            let body = &right[start..];
            let mut said = Vec::new();
            for (from, to) in depth_split(body, &|t, _, _| t.is_keyword("and")) {
                said.push(explicitly_bytes(&body[from..to])?);
            }
            match (said.contains(&true), said.contains(&false)) {
                (true, true) => Err("BETWEEN with COLLATE \"C\" on one of its bounds, over a column with a \
                                     case-insensitive collation, is not supported yet"
                    .to_string()),
                (all, _) => Ok(all),
            }
        }
        // (The pattern alone: its `ESCAPE` is no part of the text.)
        "like" | "ilike" | "similar" => {
            let pattern = depth_split(right, &|t, _, _| t.is_keyword("escape")).first().map_or(right.len(), |p| p.1);
            explicitly_bytes(&right[..pattern])
        }
        _ => explicitly_bytes(right),
    }
}

/// A side that is `'x' COLLATE "C"` as the literal alone (with its `ESCAPE`),
/// for a comparison whose other side says it is by the bytes.
fn literal_alone(side: &[Tok]) -> Option<Vec<String>> {
    let end = side.iter().position(|t| t.is_keyword("escape")).unwrap_or(side.len());
    if !is_by_the_bytes(&side[..end]) {
        return None;
    }
    let [_, _, _, _, Tok::Str(text), _] = unwrapped(&side[..end]) else { return None };
    let mut out = vec![text.clone()];
    out.extend(render(&side[end..]));
    Some(out)
}

/// Whether `toks` ends in a cast to a text type, `a::text`, which the lexer
/// gives as one symbol.
fn casts_to_text(toks: &[Tok]) -> bool {
    let Some(Tok::Sym(cast)) = unwrapped(toks).last() else { return false };
    cast.strip_prefix("::")
        .is_some_and(|name| ["text", "varchar", "char", "bpchar"].iter().any(|t| name.eq_ignore_ascii_case(t)))
}

/// The comparison `toks` as a `CASE`, which the evaluator reads whole.
fn evaluated(toks: &[Tok]) -> Vec<String> {
    let written = render(toks);
    let mut out = vec!["CASE WHEN (".to_string()];
    out.extend(written.iter().cloned());
    out.push(") THEN TRUE WHEN NOT (".to_string());
    out.extend(written);
    out.push(") THEN FALSE END = TRUE".to_string());
    out
}

/// One comparison, on keys when an operand is a nondeterministic column.
fn comparison(toks: &[Tok], schema: &dyn Columns, touched: &Cell<bool>) -> Result<Vec<String>, String> {
    // A regular expression over such a column, as `lower_regex_operators`
    // spelled it.
    for (i, t) in toks.iter().enumerate() {
        if (t.is_keyword("regexp_like") || t.is_keyword(crate::core::rql::check::REGEXP_OPERATOR))
            && matches!(toks.get(i + 1), Some(Tok::LPar))
            && let Some(close) = closing(toks, i + 1)
            && reads_ci(&toks[i + 2..close], schema)
        {
            return Err(regex_refused());
        }
    }
    let Some((op_start, op_end, op)) = operator(toks) else {
        return Ok(render(toks));
    };
    let (left, right) = (&toks[..op_start], &toks[op_end..]);
    let (l, r) = (ci_column(left, schema), ci_column(right, schema));
    // An explicit `COLLATE "C"` on either side outranks a column's own.
    let by_the_bytes = explicitly_bytes(left)? || compared_with_bytes(right, &op)?;
    if l.is_none() && r.is_none() {
        if (op == "~" || op == "similar") && (reads_ci(left, schema) || reads_ci(right, schema)) {
            return Err(regex_refused());
        }
        if by_the_bytes {
            let (a, b) = (literal_alone(left), literal_alone(right));
            if a.is_none() && b.is_none() {
                return Ok(render(toks));
            }
            touched.set(true);
            // Text made from such a column says so itself now.
            let side = |literal: Option<Vec<String>>, side: &[Tok]| -> Result<Vec<String>, String> {
                Ok(match literal {
                    Some(literal) => literal,
                    None if reads_ci(side, schema) && !explicitly_bytes(side)? => {
                        vec![format!("(CASE WHEN TRUE THEN {} END)", render(side).join(" "))]
                    }
                    None => render(side),
                })
            };
            let mut out = side(a, left)?;
            out.extend(render(&toks[op_start..op_end]));
            out.extend(side(b, right)?);
            return Ok(out);
        }
        // Text made from such a column is text under the column's
        // collation (`name || '!' = 'BOB!'` and `COALESCE(name, '') LIKE
        // '%OB'` hold for 'Bob', as SQL Server and PostgreSQL both have
        // it): compared on keys, both sides.
        let strength = match text_expression_strength(left, schema)? {
            Some(strength) => Some(strength),
            None => text_expression_strength(right, schema)?,
        };
        if let Some(strength) = strength {
            touched.set(true);
            // `coalesce(name, '') = code`: a call beside a bare column of its
            // row is the evaluator's, as below.
            let beside = |side: &[Tok], other: &[Tok]| {
                let [Tok::Word(own)] = unwrapped(side) else { return false };
                other.iter().any(|t| matches!(t, Tok::Word(w) if schema.of_one_relation(own, w)))
            };
            if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") && (beside(left, right) || beside(right, left)) {
                return Ok(evaluated(toks));
            }
            let mut out = folded(left, strength);
            out.extend(render(&toks[op_start..op_end]));
            out.extend(other_side(right, &op, strength)?);
            return Ok(out);
        }
        // Text under the column's collation in a form this does not follow,
        // a `CASE` or a cast to text: the whole comparison is the
        // evaluator's, which does (`rql::collated`).
        // (Not a `CASE` of truth values, `… END = TRUE`: it has no collation.)
        let truth = matches!(right, [t] if t.is_keyword("true") || t.is_keyword("false"));
        let followed = |side: &[Tok]| {
            let gives = (is_case(side) && case_gives_ci(side, schema)) || (casts_to_text(side) && reads_ci(side, schema));
            !truth && gives && !is_by_the_bytes(side)
        };
        if followed(left) || followed(right) {
            touched.set(true);
            return Ok(evaluated(toks));
        }
        return Ok(render(toks));
    }
    // An explicit `COLLATE "C"` on the other side: the column's bytes, in a
    // form no pass moves onto its key.
    if by_the_bytes {
        let bytes = |side: &[Tok], ci: bool| {
            if ci {
                vec![format!("(CASE WHEN TRUE THEN {} END)", render(side).join(" "))]
            } else {
                literal_alone(side).unwrap_or_else(|| render(side))
            }
        };
        touched.set(true);
        let mut out = bytes(left, l.is_some());
        out.extend(render(&toks[op_start..op_end]));
        out.extend(bytes(right, r.is_some()));
        return Ok(out);
    }
    // A `uuid` in SQL Server's order changes only what orders it: its
    // equality, IN, DISTINCT FROM stay on the column (and its index).
    let orders_only = l.as_ref().or(r.as_ref()).is_some_and(|(_, s)| s.orders_only());
    if orders_only {
        if !matches!(op.as_str(), "<" | "<=" | ">" | ">=" | "between") {
            return Ok(render(toks));
        }
    } else if op == "~" || (op == "similar" && !(l.is_some() && literal_pattern(right))) {
        // `col SIMILAR TO 'p'` with a literal pattern is matched as LIKE is:
        // the column's key against the pattern folded the same way, which
        // matches without case (or accents) as the collation does (T-SQL's
        // bracket LIKE, `SIMILAR TO` here). Any other form is refused.
        return Err(regex_refused());
    }
    // Compared with a column of its own row that has no key (`name = code`,
    // `name IN (code, 'x')`): no scan reads that, and the evaluator does.
    if !orders_only && l.is_some() != r.is_some() {
        let (column, other) = if l.is_some() { (left, right) } else { (right, left) };
        let selects = matches!(other, [Tok::LPar, first, ..] if first.is_keyword("select") || first.is_keyword("with"));
        let beside = |t: &Tok| {
            matches!((unwrapped(column), t), ([Tok::Word(own)], Tok::Word(w)) if schema.of_one_relation(own, w))
        };
        let listed = matches!(op.as_str(), "in" | "between");
        if !selects && (listed || unwrapped(other).len() == 1) && other.iter().any(beside) {
            touched.set(true);
            return Ok(evaluated(toks));
        }
    }
    touched.set(true);
    let mut out = Vec::new();
    match (l, r) {
        (Some((a, sa)), Some((b, sb))) => {
            if sa != sb {
                return Err("could not determine which collation to use for string comparison".to_string());
            }
            out.push(a);
            out.extend(render(&toks[op_start..op_end]));
            out.push(b);
        }
        (Some((column, strength)), None) => {
            out.push(column);
            out.extend(render(&toks[op_start..op_end]));
            out.extend(other_side(right, &op, strength)?);
        }
        (None, Some((column, strength))) => {
            out.extend(folded(left, strength));
            out.extend(render(&toks[op_start..op_end]));
            out.push(column);
        }
        (None, None) => unreachable!(),
    }
    Ok(out)
}

/// The right side of `column <op> …`, folded: an `IN` list item by item, a
/// `BETWEEN`'s two bounds, anything else whole.
fn other_side(right: &[Tok], op: &str, strength: Strength) -> Result<Vec<String>, String> {
    match op {
        "in" => {
            let close = match right.first() {
                Some(Tok::LPar) => closing(right, 0).ok_or("unbalanced IN list")?,
                _ => return Ok(folded(right, strength)),
            };
            let inner = &right[1..close];
            if inner.first().is_some_and(|t| t.is_keyword("with")) {
                return Err("IN (WITH …) over a column with a case-insensitive collation is not supported yet".to_string());
            }
            // `IN (SELECT [DISTINCT] x FROM …)`: the subquery's value through
            // the key function, compared with the column's key.
            if inner.first().is_some_and(|t| t.is_keyword("select")) {
                let mut start = 1;
                if inner.get(1).is_some_and(|t| t.is_keyword("distinct") || t.is_keyword("all")) {
                    start = 2;
                }
                let from = depth_split(inner, &|t, _, _| t.is_keyword("from"))
                    .first()
                    .map(|&(_, e)| e)
                    .filter(|&e| e < inner.len())
                    .ok_or("IN (SELECT …) over a column with a case-insensitive collation needs a FROM")?;
                let item = &inner[start..from];
                if depth_split(item, &|t, _, _| matches!(t, Tok::Comma)).len() != 1
                    || depth_split(&inner[from..], &|t, _, _| {
                        t.is_keyword("union") || t.is_keyword("intersect") || t.is_keyword("except")
                    })
                    .len()
                        != 1
                {
                    return Err("IN (SELECT …) over a column with a case-insensitive collation takes one plain SELECT".to_string());
                }
                // `x AS a`: the expression alone.
                let item = match item.iter().rposition(|t| t.is_keyword("as")) {
                    Some(at) if at > 0 => &item[..at],
                    _ => item,
                };
                // Its column is by its bytes, and this one by its key:
                // neither was given for the comparison, and neither wins.
                if explicitly_bytes(item)? {
                    return Err("could not determine which collation to use for string hashing".to_string());
                }
                let mut out = vec!["(".to_string()];
                out.extend(render(&inner[..start]));
                out.extend(folded(item, strength));
                out.extend(render(&inner[from..]));
                out.push(")".to_string());
                out.extend(render(&right[close + 1..]));
                return Ok(out);
            }
            // `IN ()`, a subquery that found nothing: left empty, for the
            // fold that answers it (false, NOT IN true). Its one empty item
            // went through the key function, `__rdb_ci_ai_key()`, which
            // nothing after reads ("unknown column or unsupported keyword").
            if inner.is_empty() {
                let mut out = vec!["(".to_string(), ")".to_string()];
                out.extend(render(&right[close + 1..]));
                return Ok(out);
            }
            let mut out = vec!["(".to_string()];
            for (k, (s, e)) in depth_split(inner, &|t, _, _| matches!(t, Tok::Comma)).into_iter().enumerate() {
                if k > 0 {
                    out.push(",".to_string());
                }
                out.extend(folded(&inner[s..e], strength));
            }
            out.push(")".to_string());
            out.extend(render(&right[close + 1..]));
            Ok(out)
        }
        "between" => {
            // [SYMMETRIC] lo AND hi
            let mut start = 0;
            let mut out = Vec::new();
            if right.first().is_some_and(|t| t.is_keyword("symmetric")) {
                out.push("SYMMETRIC".to_string());
                start = 1;
            }
            let body = &right[start..];
            let pieces = depth_split(body, &|t, _, _| t.is_keyword("and"));
            let [(ls, le), (hs, he)] = pieces.as_slice() else {
                return Err("BETWEEN needs AND".to_string());
            };
            out.extend(folded(&body[*ls..*le], strength));
            out.push("AND".to_string());
            out.extend(folded(&body[*hs..*he], strength));
            Ok(out)
        }
        // `LIKE 'p' ESCAPE '\'`: the pattern folded, the escape kept.
        "like" | "ilike" => {
            let escape = right.iter().position(|t| t.is_keyword("escape"));
            let (pattern, rest) = match escape {
                Some(at) => (&right[..at], &right[at..]),
                None => (right, &right[right.len()..]),
            };
            let mut out = folded(pattern, strength);
            out.extend(render(rest));
            Ok(out)
        }
        _ => Ok(folded(right, strength)),
    }
}

/// Whether `toks` is one string literal (a pattern, possibly `ESCAPE`d).
fn literal_pattern(toks: &[Tok]) -> bool {
    let head = toks.iter().position(|t| t.is_keyword("escape")).map_or(toks, |at| &toks[..at]);
    matches!(head, [Tok::Str(_)]) || matches!(head, [t] if t.render().starts_with('\''))
}

fn regex_refused() -> String {
    "nondeterministic collations are not supported for regular expressions".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;

    fn schema() -> SmallVec<[SchemaField; 20]> {
        let mut s = SmallVec::new();
        for (i, (name, ty)) in [
            ("id", DbType::I32),
            ("name", DbType::STRING),
            ("code", DbType::STRING),
            ("__ci_name", DbType::STRING),
            ("tag", DbType::STRING),
            ("__cia_tag", DbType::STRING),
            ("g", DbType::UUID),
            ("__gs_g", DbType::STRING),
        ]
        .into_iter()
        .enumerate()
        {
            s.push(SchemaField::new(name.into(), ty, 8, 0, i as u64, false));
        }
        s
    }

    fn r(clause: &str) -> String {
        rewrite(clause, &schema()).unwrap()
    }

    #[test]
    fn comparisons_read_the_key() {
        assert_eq!(r("name = 'Bob'"), "__ci_name = 'bob'");
        assert_eq!(r("'Bob' <> t.name"), "'bob' <> t.__ci_name");
        assert_eq!(r("id = 1 AND name IN ('A', $1)"), "id = 1 AND __ci_name IN ( 'a' , __rdb_ci_key( $1 ) )");
        assert_eq!(r("name NOT LIKE 'B%' OR code = 'X'"), "__ci_name NOT LIKE 'b%' OR code = 'X'");
        assert_eq!(r("name BETWEEN 'A' AND 'M' AND id > 2"), "__ci_name BETWEEN 'a' AND 'm' AND id > 2");
        assert_eq!(r("NOT (name = 'Ann' OR tag = 'Été')"), "NOT ( __ci_name = 'ann' OR __cia_tag = 'ete' )");
        assert_eq!(r("name = upper(code)"), "__ci_name = __rdb_ci_key( upper ( code ) )");
        assert_eq!(r("name IS NOT DISTINCT FROM 'X'"), "__ci_name IS NOT DISTINCT FROM 'x'");
        assert_eq!(r("name IS NULL"), "name IS NULL");
        // With a column of its own row that has no key.
        for piece in ["coalesce ( name , 'x' ) = code", "name = code", "t.code LIKE t.name", "name IN ( code , 'x' )"] {
            let whole = format!("CASE WHEN ( {piece} ) THEN TRUE WHEN NOT ( {piece} ) THEN FALSE END = TRUE");
            assert_eq!(r(piece), whole);
            assert_eq!(r(&whole), whole);
        }
        // What a CASE compares is the evaluator's, and one of the column's
        // text is compared there whole.
        assert_eq!(r("CASE WHEN name = 'Q' AND code = 'x' THEN 1 ELSE 0 END = 1"), "CASE WHEN name = 'Q' AND code = 'x' THEN 1 ELSE 0 END = 1");
        assert_eq!(r("(name = 'Q')::int = 1"), "(name = 'Q')::int = 1");
        assert_eq!(
            r("CASE WHEN id > 0 THEN name END = 'Q'"),
            "CASE WHEN ( CASE WHEN id > 0 THEN name END = 'Q' ) THEN TRUE WHEN NOT ( CASE WHEN id > 0 THEN name END = 'Q' ) THEN FALSE END = TRUE"
        );
        assert_eq!(
            r("name::text = 'Q'"),
            "CASE WHEN ( name ::text = 'Q' ) THEN TRUE WHEN NOT ( name ::text = 'Q' ) THEN FALSE END = TRUE"
        );
        // An array: a list written out is compared item by item, any other
        // is the evaluator's.
        assert_eq!(r("name = ANY(ARRAY['Q', $1])"), "__ci_name IN ( 'q' , __rdb_ci_key( $1 ) )");
        assert_eq!(r("NOT (id = 1 OR name <> ALL ('{Q,\"a b\"}'::text[]))"), "NOT ( id = 1 OR __ci_name NOT IN ( 'q' , 'a b' ) )");
        assert_eq!(r("name < SOME (ARRAY['Q', 'R']::text[])"), "( __ci_name < 'q' OR __ci_name < 'r' )");
        assert_eq!(r("name = ANY ('{}')"), "1 = 0");
        assert_eq!(
            r("name = ANY(string_to_array(code, ','))"),
            "CASE WHEN (name = ANY (string_to_array(code, ','))) THEN TRUE WHEN NOT (name = ANY (string_to_array(code, ','))) THEN FALSE END = TRUE"
        );
        assert_eq!(r("name = 'Q' AND code = ANY(ARRAY['Q'])"), "__ci_name = 'q' AND code = ANY(ARRAY['Q'])");
        // An explicit byte collation outranks the column's.
        assert_eq!(r("name = (CASE WHEN TRUE THEN 'Q' END)"), "(CASE WHEN TRUE THEN name END) = 'Q'");
        assert_eq!(
            r("name NOT LIKE (CASE WHEN TRUE THEN 'Q!%' END) ESCAPE '!'"),
            "(CASE WHEN TRUE THEN name END) NOT LIKE 'Q!%' ESCAPE '!'"
        );
        assert_eq!(r("lower(name) = (CASE WHEN TRUE THEN 'Q' END)"), "(CASE WHEN TRUE THEN lower ( name ) END) = 'Q'");
        assert_eq!(r("code = (CASE WHEN TRUE THEN 'Q'  END) AND id = 1"), "code = 'Q' AND id = 1");
        assert_eq!(r("code = lower(CASE WHEN TRUE THEN 'Q' END)"), "code = lower(CASE WHEN TRUE THEN 'Q' END)");
        assert_eq!(r("(CASE WHEN TRUE THEN name END) || 'a' = 'Qa'"), "(CASE WHEN TRUE THEN name END) || 'a' = 'Qa'");
        assert_eq!(
            r("name IN ('x', (CASE WHEN TRUE THEN 'Q' END))"),
            "(CASE WHEN TRUE THEN name END) IN ( 'x' , ( CASE WHEN TRUE THEN 'Q' END ) )"
        );
        assert!(rewrite("name BETWEEN (CASE WHEN TRUE THEN 'a' END) AND 'b'", &schema()).is_err());
        // What this has no form for is the evaluator's, once.
        for piece in ["name ~ (CASE WHEN TRUE THEN 'Q' END)", "(name ~ (CASE WHEN TRUE THEN 'Q' END) OR id = 3)"] {
            let whole = format!("CASE WHEN ({piece}) THEN TRUE WHEN NOT ({piece}) THEN FALSE END = TRUE");
            assert_eq!(r(piece), whole);
            assert_eq!(r(&whole), whole);
        }
        // Text made from the column is compared under its collation.
        assert_eq!(r("upper(name) = 'BOB'"), "__rdb_ci_key( upper ( name ) ) = 'bob'");
        assert_eq!(r("COALESCE(name, '') NOT LIKE '%OB'"), "__rdb_ci_key( COALESCE ( name , '' ) ) NOT LIKE '%ob'");
        assert_eq!(r("name || '!' = 'BOB!'"), "__rdb_ci_key( name || '!' ) = 'bob!'");
        assert_eq!(r("'x' || code = tag || 'Y'"), "__rdb_ci_ai_key( 'x' || code ) = __rdb_ci_ai_key( tag || 'Y' )");
        // Not text made from it, or not from it: as written.
        assert_eq!(r("length(name) = 3"), "length(name) = 3");
        assert_eq!(r("code || 'x' = 'ax'"), "code || 'x' = 'ax'");
        assert!(rewrite("name || tag = 'x'", &schema()).is_err());
    }

    /// A term this has nothing to say about is kept as it was written, byte
    /// for byte: the lexer drops a cast's parentheses and does not read
    /// `||`, `#`, `&`, `|` or a negating `~`, and its rendering of a term it
    /// only passed through was a different text to the passes after it.
    #[test]
    fn a_term_it_does_not_change_is_kept_as_written() {
        for clause in [
            "(floor(extract(month FROM ((f(d.placed, coalesce(d.__t7_placed, 0)))::timestamp)))::int) # 4 = 0",
            "code = 'a' || 'b' AND (id & 3) = 1",
            "CASE WHEN code IS NOT NULL AND id > 1 THEN ((id # 3) = 0) ELSE CAST(0 AS boolean) END = 1",
            "id BETWEEN 1 AND 5 AND ~id = -2 AND (id | 2) = 3",
        ] {
            assert_eq!(r(clause), clause);
        }
        // Beside a term it does change.
        assert_eq!(
            r("name = 'Bob' AND (floor(x))::int # 4 = 0 AND id BETWEEN 1 AND 2"),
            "__ci_name = 'bob' AND (floor(x))::int # 4 = 0 AND id BETWEEN 1 AND 2"
        );
        assert_eq!(r("name = 'A' || code AND id # 1 = 0"), "__ci_name = __rdb_ci_key( 'A' || code ) AND id # 1 = 0");
        assert_eq!(r("(id # 1) = 0 OR name = 'Bob'"), "( id # 1 ) = 0 OR __ci_name = 'bob'");
    }

    #[test]
    fn an_array_made_of_the_column_is_the_evaluators() {
        for term in ["array[name] = array['BOB']", "NOT (array[name] && array['b'])", "array[name] @> array['b'] OR name = 'x'"] {
            let written = as_the_evaluators(term);
            assert_eq!(r(term), written);
            // Rewritten twice, it stays.
            assert_eq!(r(&written), written);
        }
        assert_eq!(r("name = 'array[x]'"), "__ci_name = 'array[x]'");
        // One that does not name such a column is left as written.
        assert_eq!(r("array[id] = array[1] AND name = 'Bob'"), "array[id] = array[1] AND __ci_name = 'bob'");
    }

    /// A `uuid` in SQL Server's order is keyed only where it is ordered:
    /// its equality stays on the column (and its index).
    #[test]
    fn a_guid_order_keys_only_ordering_comparisons() {
        let k = |t: &str| collation::key(t, Strength::GuidOrder);
        let a = "01000000-0000-0000-0000-000000000000";
        assert_eq!(r(&format!("g = '{a}'")), format!("g = '{a}'"));
        assert_eq!(r(&format!("g IN ('{a}', $1)")), format!("g IN ('{a}', $1)"));
        assert_eq!(r("g <> $1"), "g <> $1");
        assert_eq!(r(&format!("g > '{a}'")), format!("__gs_g > '{}'", k(a)));
        assert_eq!(r("t.g <= $2"), "t.__gs_g <= __rdb_guid_key( $2 )");
        assert_eq!(r(&format!("g BETWEEN '{a}' AND $1")), format!("__gs_g BETWEEN '{}' AND __rdb_guid_key( $1 )", k(a)));
        assert_eq!(r("g IS NULL"), "g IS NULL");
    }

    #[test]
    fn what_cannot_be_carried_over_is_refused() {
        let s = schema();
        // `name ~ 'b'` arrives as the `regexp_like` comparison
        // `check::lower_regex_operators` makes of it.
        assert!(rewrite("regexp_like(name, 'b') = TRUE", &s).unwrap_err().contains("regular expressions"));
        assert!(rewrite("(__rdb_regexp(name, 'b') = TRUE)", &s).unwrap_err().contains("regular expressions"));
        assert!(rewrite("name IN (SELECT a, b FROM t)", &s).unwrap_err().contains("IN (SELECT"));
        assert_eq!(
            rewrite("name NOT IN (SELECT DISTINCT u.n AS x FROM t u WHERE u.k = 1)", &s).unwrap(),
            "__ci_name NOT IN ( SELECT DISTINCT __rdb_ci_key( u.n ) FROM t u WHERE u.k = 1 )"
        );
        assert!(rewrite("name = tag", &s).unwrap_err().contains("could not determine which collation"));
        let hashed = rewrite("name IN (SELECT (CASE WHEN TRUE THEN u.n END) AS n FROM t u)", &s).unwrap_err();
        assert_eq!(hashed, "could not determine which collation to use for string hashing");
    }
}


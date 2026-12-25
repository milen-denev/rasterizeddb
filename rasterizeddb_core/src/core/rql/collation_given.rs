//! Comparisons under a nondeterministic collation that no column beside them
//! says.
//!
//! A comparison with such a column reads the column's key
//! (`tokenizer::collate_rewrite`, `rql::collated`). These have none to read:
//! a collation the statement gives (`t COLLATE rdb_ci = 'a'`), the outer
//! column of a correlated subquery, whose value is put in as text
//! (`rql::lateral`), and the column a subquery gives (`t IN (SELECT n …)`).
//! Both sides are written through the collation's key function.

use std::ops::Range;

use super::collation::{self, Strength};
use super::join::find_keyword;
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;
use crate::core::sql_scan::{
    contains_ignore_ascii_case, is_identifier_byte, matching_close, operand_end, operand_start, put_in, skip_quoted,
    split_top_level, starts_with_keyword,
};

const COMPARES: [&str; 7] = ["<>", "!=", "<=", ">=", "=", "<", ">"];

/// Calls whose text is under the collation of the text they are given.
const TEXT_CALLS: &[&str] = &[
    "coalesce", "trim", "ltrim", "rtrim", "btrim", "upper", "lower", "initcap", "substring", "substr", "left", "right", "replace",
    "concat", "reverse", "lpad", "rpad", "repeat", "min", "max", "split_part", "__rdb_ci_spell", "__rdb_ci_greatest", "__rdb_ci_least",
];

/// Calls that look for one text in another, which stand in their first two
/// arguments.
const SEARCHES: &[&str] = &["strpos", "replace", "split_part", "string_to_array"];

const QUANTIFIERS: [&str; 3] = ["ANY", "SOME", "ALL"];

/// Calls that give an array back, with those of its elements that are one
/// value taken out or written as another.
const OF_ELEMENTS: &[&str] = &["array_remove", "array_replace"];

/// What writes an array's elements that are a value as the value is
/// (`collated::searched_array`).
const SPELLED_ARRAY: &str = "__rdb_ci_spell_array";

/// The key function of an array's elements (`collated::on_keys_of_array`).
const KEYS_OF_ARRAY: &str = "__rdb_ci_keys";

/// Aggregates whose answer hangs on the collation of what they are given.
const AGGREGATES: &[&str] = &["min", "max", "count", "array_agg", "string_agg", "json_agg", "jsonb_agg"];

const SET_OPERATIONS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];

/// Clauses, by the word that starts each.
const CLAUSES: &[&str] =
    &["SELECT", "FROM", "WHERE", "GROUP", "ORDER", "PARTITION", "HAVING", "ON", "SET", "RETURNING", "VALUES", "LIMIT", "OFFSET"];

/// Words a parenthesis after which is no call's.
const NO_CALLS: &[&str] = &[
    "AND", "OR", "NOT", "WHERE", "ON", "WHEN", "THEN", "ELSE", "HAVING", "SELECT", "BY", "LIKE", "ILIKE", "BETWEEN", "RETURNING",
    "SET", "DISTINCT", "FROM", "CASE", "AS",
];

/// The comparisons one text is looked through for, at most.
const MOST: usize = 1024;

fn is_one_of(word: &str, words: &[&str]) -> bool {
    words.iter().any(|w| w.eq_ignore_ascii_case(word))
}

/// The word that ends before `at`, blanks aside, and where it starts.
fn word_before(sql: &str, at: usize) -> (usize, &str) {
    let head = sql[..at].trim_end();
    let start = head.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
    (start, &head[start..])
}

/// Past `word`, when it is what stands at `at`.
fn past(sql: &str, at: usize, word: &str) -> Option<usize> {
    let rest = sql[at..].trim_start();
    starts_with_keyword(rest, word).then(|| sql.len() - rest.len() + word.len())
}

/// The parenthesis `at` stands in.
fn enclosing(sql: &str, at: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut open = Vec::new();
    let mut i = 0usize;
    while i < at {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(i),
            b')' => {
                open.pop();
            }
            _ => {}
        }
        i += 1;
    }
    crate::core::cancel::text_read(at);
    open.pop()
}

/// The clause `at` stands in, and whether in a `CASE` of it.
fn clause_at(sql: &str, at: usize) -> (&'static str, bool) {
    let bytes = sql.as_bytes();
    let mut levels: Vec<(&'static str, usize)> = vec![("", 0)];
    let mut i = 0usize;
    while i < at {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let last = levels.len() - 1;
        match bytes[i] {
            b'(' => levels.push(levels[last]),
            b')' if last > 0 => {
                levels.pop();
            }
            b if is_identifier_byte(b) => {
                let start = i;
                while i < at && is_identifier_byte(bytes[i]) {
                    i += 1;
                }
                let word = &sql[start..i];
                if start > 0 && bytes[start - 1] == b'.' {
                    continue;
                }
                // (`DISTINCT ON (…)` is of the list.)
                if word.eq_ignore_ascii_case("ON") && word_before(sql, start).1.eq_ignore_ascii_case("DISTINCT") {
                    continue;
                }
                if let Some(clause) = CLAUSES.iter().copied().find(|c| c.eq_ignore_ascii_case(word)) {
                    levels[last] = (clause, 0);
                } else if word.eq_ignore_ascii_case("CASE") {
                    levels[last].1 += 1;
                } else if word.eq_ignore_ascii_case("END") {
                    levels[last].1 = levels[last].1.saturating_sub(1);
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    let (clause, cases) = levels[levels.len() - 1];
    (clause, cases > 0)
}

/// Whether `name` is a type of text, its length aside.
fn is_text_type(name: &str) -> bool {
    let name = name.trim();
    if name.ends_with(']') {
        return false;
    }
    let bare = name.split('(').next().unwrap_or(name).trim();
    is_one_of(bare, &["text", "varchar", "bpchar", "char", "character", "character varying"])
}

/// Past the `END` of the `CASE` that starts at `from`.
fn case_end(sql: &str, from: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let (mut nested, mut i) = (0usize, from);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            i = matching_close(sql, i)? + 1;
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        if word.eq_ignore_ascii_case("CASE") {
            nested += 1;
        } else if word.eq_ignore_ascii_case("END") {
            nested = nested.checked_sub(1)?;
            if nested == 0 {
                return Some(i);
            }
        }
    }
    None
}

/// Where the `CASE` begins that `at` stands in, no parenthesis between them.
fn case_around(sql: &str, at: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut open = Vec::new();
    let mut i = enclosing(sql, at).map_or(0, |paren| paren + 1);
    while i < at {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            i = matching_close(sql, i)? + 1;
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < at && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        if word.eq_ignore_ascii_case("CASE") {
            open.push(start);
        } else if word.eq_ignore_ascii_case("END") {
            open.pop();
        }
    }
    open.pop()
}

/// Where the `ARRAY[…]` begins that `at` stands in, no parenthesis between
/// them.
fn array_around(sql: &str, at: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut open = Vec::new();
    let mut i = enclosing(sql, at).map_or(0, |paren| paren + 1);
    while i < at {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => {
                i = matching_close(sql, i)? + 1;
                continue;
            }
            b'[' => open.push(i),
            b']' => {
                open.pop();
            }
            _ => {}
        }
        i += 1;
    }
    // (The outermost of an array of arrays.)
    let (start, word) = word_before(sql, *open.first()?);
    word.eq_ignore_ascii_case("ARRAY").then_some(start)
}

/// Where the operand that ends at `end` begins, a `CASE` and an array written
/// out too.
fn side_start(sql: &str, end: usize) -> Option<usize> {
    let mut end = end;
    loop {
        let text = sql[..end].trim_end();
        if text.ends_with("[]") {
            end = text.rfind("::")?;
            continue;
        }
        let array = if text.ends_with(']') { array_around(sql, text.len() - 1) } else { None };
        let (at, word) = word_before(sql, end);
        let start = match array {
            Some(start) => start,
            None if word.eq_ignore_ascii_case("END") => case_around(sql, at)?,
            None => return operand_start(sql, end),
        };
        // What it is joined to.
        match sql[..start].trim_end().strip_suffix("||") {
            Some(before) => end = before.len(),
            None => return Some(start),
        }
    }
}

/// Whether the parenthesis at `open` holds the keys of a `DISTINCT ON (…)`.
fn is_distinct_key(sql: &str, open: usize) -> bool {
    let (at, word) = word_before(sql, open);
    word.eq_ignore_ascii_case("ON") && word_before(sql, at).1.eq_ignore_ascii_case("DISTINCT")
}

/// The text around the one at `span` that has its collation: in parentheses
/// of its own, joined to more, given to a function of text. `None` where a
/// cast makes something else of it.
fn whole(sql: &str, span: Range<usize>) -> Option<Range<usize>> {
    whole_within(sql, span, &[])
}

/// [`whole`], no further out than the arguments of the calls `stop`.
fn whole_within(sql: &str, span: Range<usize>, stop: &[&str]) -> Option<Range<usize>> {
    let (mut start, mut end) = (span.start, span.end);
    for _ in 0..MOST {
        let after = sql[end..].trim_start();
        let at = sql.len() - after.len();
        if after.starts_with("::") {
            let to = operand_end(sql, start).filter(|to| *to > end)?;
            let name = sql[at + 2..to].rsplit("::").next().unwrap_or("");
            if !is_text_type(name) {
                return None;
            }
            end = past(sql, to, "VARYING").unwrap_or(to);
            continue;
        }
        if after.starts_with("||") {
            end = operand_end(sql, at + 2)?;
            continue;
        }
        let before = sql[..start].trim_end();
        if before.ends_with("||") {
            start = operand_start(sql, before.len() - 2)?;
            continue;
        }
        // What a `CASE` gives.
        if is_one_of(word_before(sql, start).1, &["THEN", "ELSE"])
            && ["WHEN", "ELSE", "END"].iter().any(|w| starts_with_keyword(after, w))
            && let Some(case) = case_around(sql, start)
        {
            // (`x COLLATE "C"`, as `collate_rewrite` writes it.)
            let truth = past(sql, case + "CASE".len(), "WHEN").and_then(|at| past(sql, at, "TRUE"));
            if truth.is_some_and(|at| past(sql, at, "THEN").is_some()) && starts_with_keyword(after, "END") {
                return None;
            }
            (start, end) = (case, case_end(sql, case)?);
            continue;
        }
        let Some(open) = enclosing(sql, start) else { break };
        let Some(close) = matching_close(sql, open) else { break };
        let (named, name) = word_before(sql, open);
        let begins = before.len() == open + 1;
        if begins && at == close && !is_distinct_key(sql, open) && (name.is_empty() || is_one_of(name, NO_CALLS)) {
            (start, end) = (open, close + 1);
            continue;
        }
        if name.eq_ignore_ascii_case("CAST") && begins {
            let Some(as_type) = past(sql, end, "AS") else { break };
            if !is_text_type(&sql[as_type..close]) {
                return None;
            }
            (start, end) = (named, close + 1);
            continue;
        }
        // One whole argument (`substring(x FROM 2)`, `trim(both from x)`).
        let from = is_one_of(name, &["substring", "trim"]);
        let argument = (begins || before.ends_with(',') || from && word_before(sql, start).1.eq_ignore_ascii_case("FROM"))
            && (at == close || after.starts_with(',') || from && (past(sql, end, "FROM").is_some() || past(sql, end, "FOR").is_some()));
        if argument && is_one_of(name, TEXT_CALLS) && !is_one_of(name, stop) {
            (start, end) = (named, close + 1);
            continue;
        }
        break;
    }
    Some(start..end)
}

/// Where the text that starts at `from` ends, with what is joined to it.
/// `None` for an array's or a subquery's elements (`ANY (…)`), and under a
/// collation of its own.
fn other_end(sql: &str, from: usize) -> Option<usize> {
    if QUANTIFIERS.iter().any(|w| past(sql, from, w).is_some()) {
        return None;
    }
    let mut end = match past(sql, from, "CASE") {
        Some(at) => case_end(sql, at - "CASE".len())?,
        None => operand_end(sql, from)?,
    };
    while let Some(rest) = sql[end..].trim_start().strip_prefix("||") {
        end = operand_end(sql, sql.len() - rest.len())?;
    }
    past(sql, end, "COLLATE").is_none().then_some(end)
}

/// Whether `text` reads a column, as far as its words say.
fn reads_a_name(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        if bytes[i] == b'.' || bytes[i] == b'"' {
            return true;
        }
        i += 1;
    }
    is_name(text)
}

/// `sql` with `written` at `span`. A condition of two keys is the evaluator's:
/// in a clause of conditions it stands in a `CASE`, which that reads whole,
/// but for an equality two relations are joined by (`rql::join_on`).
fn replaced(sql: &str, span: Range<usize>, written: &str, joins: bool) -> String {
    format!("{}{}{}", &sql[..span.start], as_a_condition(sql, span.start, written, joins), &sql[span.end..])
}

/// `written`, to stand at `at`, as [`replaced`] writes it.
fn as_a_condition(sql: &str, at: usize, written: &str, joins: bool) -> String {
    let (clause, in_a_case) = clause_at(sql, at);
    let wrapped = match clause {
        "ON" => !joins,
        "WHERE" | "HAVING" => true,
        _ => false,
    };
    match wrapped && !in_a_case {
        true => format!("CASE WHEN ({written}) THEN TRUE WHEN NOT ({written}) THEN FALSE END = TRUE"),
        false => written.to_string(),
    }
}

/// How `x COLLATE "C"` is written where a statement reads a case-insensitive
/// column (`pgwire::byte_collations`).
const BYTES: &str = "(CASE WHEN TRUE THEN ";

/// Whether `text` is all one `x COLLATE "C"`.
fn is_by_its_bytes(text: &str) -> bool {
    let text = text.trim();
    text.starts_with(BYTES) && matching_close(text, 0) == Some(text.len() - 1)
}

/// Whether the one column `query` gives is such a value.
fn gives_bytes(query: &str) -> bool {
    let query = query.trim_start();
    if !starts_with_keyword(query, "SELECT") {
        return false;
    }
    let item = super::cte::without_set_quantifier(&query["SELECT".len()..]).trim_start();
    if !item.starts_with(BYTES) {
        return false;
    }
    let Some(close) = matching_close(item, 0) else { return false };
    let rest = item[close + 1..].trim_start();
    rest.is_empty() || starts_with_keyword(rest, "AS") || starts_with_keyword(rest, "FROM")
}

/// PostgreSQL's 42P22: a column's own collation against that of a subquery's
/// column, neither of which was given for the comparison.
fn neither_wins(by: &str) -> String {
    format!("could not determine which collation to use for string {by}")
}

/// `sql` with the column list of [`keyed_subquery`] as the names of the
/// query under it: that pass over the statement is done by now.
fn columns_named(sql: String, database: &Database) -> String {
    super::table_column_lists::rewrite_in(database, &sql).unwrap_or(sql)
}

/// `inner`, a subquery, with each of its columns that has a collation in
/// `strengths` as its key.
fn keyed_subquery(inner: &str, strengths: &[Option<Strength>]) -> String {
    if let Some(keyed) = keyed_in_place(inner, strengths) {
        return keyed;
    }
    let names: Vec<String> = (1..=strengths.len()).map(|n| format!("__v{n}")).collect();
    let items: Vec<String> = names
        .iter()
        .zip(strengths)
        .map(|(name, strength)| match strength.and_then(Strength::function) {
            Some(function) => format!("{function}(__k.{name})"),
            None => format!("__k.{name}"),
        })
        .collect();
    let inner = inner.trim();
    // (The names take the place of its own, by which these may read them.)
    let named = ["GROUP", "ORDER"].iter().any(|clause| find_keyword(inner, clause, 0).is_some());
    let inner = if named { format!("SELECT * FROM ({inner}) AS __j") } else { inner.to_string() };
    format!("SELECT {} FROM ({inner}) AS __k({})", items.join(", "), names.join(", "))
}

/// [`keyed_subquery`] of a query whose rows are those its `WHERE` keeps, by
/// its own list: a correlated one reads the outer row where it did.
fn keyed_in_place(inner: &str, strengths: &[Option<Strength>]) -> Option<String> {
    const OTHERS: [&str; 10] = ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"];
    let inner = inner.trim();
    let list_at = past(inner, 0, "SELECT")?;
    let from = find_keyword(inner, "FROM", list_at)?;
    if ["DISTINCT", "ALL"].iter().any(|w| past(inner, list_at, w).is_some()) || OTHERS.iter().any(|w| find_keyword(inner, w, from).is_some()) {
        return None;
    }
    let items = split_top_level(&inner[list_at..from], b',');
    if items.len() != strengths.len() {
        return None;
    }
    let mut keyed = Vec::with_capacity(items.len());
    for (item, strength) in items.iter().zip(strengths) {
        keyed.push(match strength.and_then(Strength::function) {
            Some(function) if is_name(item) && !item.contains('*') => format!("{function}({})", item.trim()),
            Some(_) => return None,
            None if item.contains('*') => return None,
            None => item.trim().to_string(),
        });
    }
    Some(format!("SELECT {} {}", keyed.join(", "), &inner[from..]))
}

/// The keys of the elements of `array`, which is no subquery.
pub(crate) fn keys_of_array(array: &str, strength: Strength) -> String {
    let accents = if strength == Strength::CaseAccentInsensitive { "accents" } else { "" };
    format!("{KEYS_OF_ARRAY}({}, '{accents}')", typed_array(array))
}

/// `array`, with its type where it is a constant alone, which says none.
fn typed_array(array: &str) -> String {
    let array = array.trim();
    let untyped = array.starts_with('\'') && skip_quoted(array.as_bytes(), 0) == Some(array.len())
        || array.eq_ignore_ascii_case("null")
        || array.strip_prefix('$').is_some_and(|n| n.bytes().all(|b| b.is_ascii_digit()));
    format!("{array}{}", if untyped { "::text[]" } else { "" })
}

/// `part`, a piece of `sql`, without the `COLLATE` of the text at `span`.
fn without_given(sql: &str, span: &Range<usize>, part: &str) -> String {
    let from = part.as_ptr() as usize - sql.as_ptr() as usize;
    match super::collated::nondeterministic(&sql[span.clone()], span.len()) {
        Some((at, to, _)) if from <= span.start && span.end <= from + part.len() => {
            let (at, to) = (span.start + at - from, span.start + to - from);
            format!("{}{}", part[..at].trim_end(), &part[to..])
        }
        _ => part.to_string(),
    }
}

/// `ANY (…)`, `SOME (…)` or `ALL (…)` at `from`, of keys: its text, where it
/// ends, and whether it holds a subquery.
fn quantified(sql: &str, from: usize, strength: Strength) -> Option<(String, usize, bool)> {
    if strength.orders_only() {
        return None;
    }
    let (word, at) = QUANTIFIERS.iter().find_map(|w| past(sql, from, w).map(|at| (*w, at)))?;
    let open = sql.len() - sql[at..].trim_start().len();
    if sql.as_bytes().get(open) != Some(&b'(') {
        return None;
    }
    let close = matching_close(sql, open)?;
    let mut inner = sql[open + 1..close].trim();
    while inner.starts_with('(') && matching_close(inner, 0) == Some(inner.len() - 1) {
        inner = inner[1..inner.len() - 1].trim();
    }
    let selects = ["SELECT", "WITH", "VALUES"].iter().any(|w| starts_with_keyword(inner, w));
    let of = match selects {
        true => keyed_subquery(inner, &[Some(strength)]),
        false => keys_of_array(inner, strength),
    };
    Some((format!("{word} ({of})"), close + 1, selects))
}

/// The cells of `(a, b)` or `ROW(a, b)`; `None` for anything else.
fn cells(text: &str) -> Option<Vec<&str>> {
    let text = text.trim();
    let row = match text.get(..3) {
        Some(word) if word.eq_ignore_ascii_case("ROW") => text[3..].trim_start(),
        _ => text,
    };
    if !row.starts_with('(') || matching_close(row, 0) != Some(row.len() - 1) {
        return None;
    }
    let cells = split_top_level(&row[1..row.len() - 1], b',');
    (cells.len() > 1 && !starts_with_keyword(cells[0], "SELECT") && !starts_with_keyword(cells[0], "WITH")).then_some(cells)
}

/// `left op right` of two rows, as the comparisons of their cells it means.
fn cell_by_cell(left: &[&str], op: &str, right: &[&str]) -> Option<String> {
    if left.len() != right.len() {
        return None;
    }
    let pairs = || left.iter().zip(right);
    let equal = || format!("({})", pairs().map(|(a, b)| format!("{a} = {b}")).collect::<Vec<_>>().join(" AND "));
    match op {
        "=" => return Some(equal()),
        "<>" | "!=" => return Some(format!("(NOT {})", equal())),
        _ => {}
    }
    // The first pair that differs decides.
    let strict = op.trim_end_matches('=');
    let mut written = String::new();
    for (k, (a, b)) in pairs().enumerate().rev() {
        written = match k + 1 == left.len() {
            true => format!("{a} {op} {b}"),
            false => format!("({a} {strict} {b} OR ({a} = {b} AND {written}))"),
        };
    }
    Some(format!("({written})"))
}

/// `sql` with what the text at `span` stands in written so that [`on_keys`]
/// reads it, the text itself as it was: a comparison of rows as those of
/// their cells, `BETWEEN SYMMETRIC` as the two ranges it means, `GREATEST`,
/// `LEAST` and a search of one text for another under `strength`. `None` when
/// there is nothing of it.
fn spelled_out(sql: &str, span: Range<usize>, strength: Strength, own: &dyn Fn(&str) -> bool) -> Option<String> {
    let accents = if strength == Strength::CaseAccentInsensitive { "accents" } else { "" };
    let put = |from: usize, to: usize, text: &str| Some(format!("{}{text}{}", &sql[..from], &sql[to..]));
    if let Some(open) = enclosing(sql, span.start)
        && let Some(close) = matching_close(sql, open)
    {
        let (at, name) = word_before(sql, open);
        let inside = &sql[open + 1..close];
        if is_one_of(name, &["GREATEST", "LEAST"]) {
            let label = if is_an_item(sql, at, close + 1) { format!(" AS {}", name.to_ascii_lowercase()) } else { String::new() };
            let call = format!("__rdb_ci_{}({inside}, '{accents}'){label}", name.to_ascii_lowercase());
            return put(at, close + 1, &call);
        }
        let searched = |text: &str, wanted: &str, rest: &str, call: &str| {
            let label = if is_an_item(sql, at, close + 1) { format!(" AS {}", name.to_ascii_lowercase()) } else { String::new() };
            format!("{call}(__rdb_ci_spell({text}, {wanted}, '{accents}'), {wanted}{rest}){label}")
        };
        if name.eq_ignore_ascii_case("POSITION") {
            let from = find_keyword(inside, "IN", 0)?;
            let (text, wanted) = (without_given(sql, &span, inside[from + 2..].trim()), without_given(sql, &span, inside[..from].trim()));
            return put(at, close + 1, &searched(&text, &wanted, "", "strpos"));
        }
        if is_one_of(name, SEARCHES) {
            let args = split_top_level(inside, b',');
            // (Those of what is put in its place are not looked for again.)
            let first_two = args.iter().take(2).map(|a| a.as_ptr() as usize + a.len()).max().unwrap_or(0) - sql.as_ptr() as usize;
            if args.len() > 1 && span.start < first_two && !args[0].starts_with("__rdb_ci_spell(") {
                let rest: String = args[2..].iter().map(|a| format!(", {a}")).collect();
                let (text, wanted) = (without_given(sql, &span, args[0]), without_given(sql, &span, args[1]));
                return put(at, close + 1, &searched(&text, &wanted, &rest, name));
            }
        }
        if is_one_of(name, OF_ELEMENTS) {
            let args: Vec<String> = split_top_level(inside, b',').iter().map(|a| without_given(sql, &span, a.trim())).collect();
            if args.len() > 1 && !args[0].starts_with(SPELLED_ARRAY) {
                let label = if is_an_item(sql, at, close + 1) { format!(" AS {}", name.to_ascii_lowercase()) } else { String::new() };
                let spelled = format!("{SPELLED_ARRAY}({}, {}, '{accents}')", typed_array(&args[0]), args[1]);
                return put(at, close + 1, &format!("{name}({spelled}, {}){label}", args[1..].join(", ")));
            }
        }
    }
    let Range { start, end } = whole(sql, span)?;
    // A range with its ends in either order.
    let symmetric = |from: usize| -> Option<(usize, usize, usize, usize)> {
        let low = other_end(sql, from)?;
        let high = past(sql, low, "AND")?;
        Some((from, low, high, other_end(sql, high)?))
    };
    let not_after = past(sql, end, "NOT");
    let after = past(sql, not_after.unwrap_or(end), "BETWEEN").and_then(|at| past(sql, at, "SYMMETRIC"));
    let (before_at, before) = word_before(sql, start);
    let as_a_bound = || {
        let symmetric_at = |at: usize| {
            let (word_at, word) = word_before(sql, at);
            (word.eq_ignore_ascii_case("SYMMETRIC") && word_before(sql, word_at).1.eq_ignore_ascii_case("BETWEEN")).then_some(at)
        };
        match before.eq_ignore_ascii_case("AND") {
            true => side_start(sql, before_at).and_then(symmetric_at),
            false => symmetric_at(start),
        }
    };
    let range = match after {
        Some(from) => Some((start, end, not_after.is_some(), symmetric(from)?)),
        None => match as_a_bound() {
            Some(from) => {
                let between = word_before(sql, word_before(sql, from).0).0;
                let (not_at, not) = word_before(sql, between);
                let negated = not.eq_ignore_ascii_case("NOT");
                let to = if negated { not_at } else { between };
                Some((side_start(sql, to)?, to, negated, symmetric(from)?))
            }
            None => None,
        },
    };
    if let Some((from, to, negated, (low, low_end, high, high_end))) = range {
        let (value, low, high) = (sql[from..to].trim(), sql[low..low_end].trim(), sql[high..high_end].trim());
        if own(value) {
            return None;
        }
        let not = if negated { "NOT " } else { "" };
        let written = format!(
            "({not}(({value} >= {low} AND {value} <= {high}) OR ({value} >= {high} AND {value} <= {low})))"
        );
        return put(from, high_end, &written);
    }
    rows_spelled_out(sql, start, strength)
}

/// [`spelled_out`] of the row a cell of which starts at `at`.
fn rows_spelled_out(sql: &str, at: usize, strength: Strength) -> Option<String> {
    let open = enclosing(sql, at)?;
    let (named, name) = word_before(sql, open);
    let is_row = name.eq_ignore_ascii_case("ROW");
    if !(is_row || name.is_empty() || is_one_of(name, NO_CALLS)) {
        return None;
    }
    let start = if is_row { named } else { open };
    let end = matching_close(sql, open)? + 1;
    let row = cells(&sql[start..end])?;
    let put = |from: usize, to: usize, text: &str| Some(format!("{}{text}{}", &sql[..from], &sql[to..]));
    let row_at = |from: usize| -> Option<(Vec<&str>, usize)> {
        let to = operand_end(sql, from)?;
        Some((cells(&sql[from..to])?, to))
    };
    let after = sql[end..].trim_start();
    if let Some(op) = COMPARES.iter().find(|op| after.starts_with(**op)) {
        let (other, to) = row_at(sql.len() - after.len() + op.len())?;
        return put(start, to, &cell_by_cell(&row, op, &other)?);
    }
    let not = past(sql, end, "NOT");
    if let Some(from) = past(sql, not.unwrap_or(end), "IN") {
        let list = sql.len() - sql[from..].trim_start().len();
        if sql.as_bytes().get(list) != Some(&b'(') {
            return None;
        }
        let close = matching_close(sql, list)?;
        let inner = sql[list + 1..close].trim();
        if starts_with_keyword(inner, "SELECT") || starts_with_keyword(inner, "WITH") {
            let here = row.iter().position(|cell| cell.as_ptr() as usize + cell.len() > sql.as_ptr() as usize + at)?;
            let strengths: Vec<Option<Strength>> = (0..row.len()).map(|k| (k == here).then_some(strength)).collect();
            let keyed = keyed_row(&row, &strengths)?;
            let word = if not.is_some() { "NOT IN" } else { "IN" };
            return put(start, close + 1, &format!("({keyed}) {word} ({})", keyed_subquery(inner, &strengths)));
        }
        return put(start, close + 1, &any_of_rows(&row, inner, not.is_some())?);
    }
    let before = sql[..start].trim_end();
    if let Some(op) = COMPARES.iter().find(|op| before.ends_with(**op)) {
        let to = before.len() - op.len();
        let from = side_start(sql, to)?;
        return put(from, end, &cell_by_cell(&cells(&sql[from..to])?, op, &row)?);
    }
    // One of the rows of a list.
    let list = enclosing(sql, start)?;
    let (in_at, word) = word_before(sql, list);
    if !word.eq_ignore_ascii_case("IN") {
        return None;
    }
    let close = matching_close(sql, list)?;
    let (not_at, not) = word_before(sql, in_at);
    let negated = not.eq_ignore_ascii_case("NOT");
    let to = if negated { not_at } else { in_at };
    let from = side_start(sql, to)?;
    put(from, close + 1, &any_of_rows(&cells(&sql[from..to])?, &sql[list + 1..close], negated)?)
}

/// `row [NOT] IN (list)`, each row of the list compared cell by cell.
fn any_of_rows(row: &[&str], list: &str, negated: bool) -> Option<String> {
    let each: Option<Vec<String>> = split_top_level(list, b',').into_iter().map(|other| cell_by_cell(row, "=", &cells(other)?)).collect();
    Some(format!("({}({}))", if negated { "NOT " } else { "" }, each?.join(" OR ")))
}

/// The cells of a row, those with a collation in `strengths` as their keys, in
/// a form the scan's reader leaves to the evaluator.
fn keyed_row(row: &[&str], strengths: &[Option<Strength>]) -> Option<String> {
    let cells: Option<Vec<String>> = row
        .iter()
        .zip(strengths)
        .map(|(cell, strength)| match strength {
            Some(strength) => Some(format!("CASE WHEN TRUE THEN {}({cell}) END", strength.function()?)),
            None => Some(cell.to_string()),
        })
        .collect();
    Some(cells?.join(", "))
}

/// Whether what stands at `from..to` is a whole item of the select list of the
/// statement itself, which goes by the call's name.
fn is_an_item(sql: &str, from: usize, to: usize) -> bool {
    clause_at(sql, from).0 == "SELECT"
        && enclosing(sql, from).is_none()
        && (sql[..from].trim_end().ends_with(',') || word_before(sql, from).1.eq_ignore_ascii_case("SELECT"))
        && (sql[to..].trim_start().starts_with(',') || past(sql, to, "FROM").is_some())
}

/// `sql` with the comparison that the text at `span`, which is under
/// `strength`, stands in made of keys. `None` when it stands in none, and
/// where `own` says that the other side is compared on its key as it is.
pub(crate) fn on_keys(sql: &str, span: Range<usize>, strength: Strength, own: &dyn Fn(&str) -> bool) -> Option<String> {
    let function = strength.function()?;
    let key = |text: &str| match text.trim() {
        text if text.eq_ignore_ascii_case("null") => "NULL".to_string(),
        text => format!("{function}({text})"),
    };
    let Range { start, end } = whole(sql, span)?;
    let value = key(&sql[start..end]);
    let after = sql[end..].trim_start();
    if let Some(op) = COMPARES.iter().find(|op| after.starts_with(**op)) {
        let from = sql.len() - after.len() + op.len();
        if let Some((of, to, selects)) = quantified(sql, from, strength) {
            let written = format!("{value} {op} {of}");
            // (No `CASE`, which would hold the subquery twice.)
            return Some(match selects {
                true => format!("{}{written}{}", &sql[..start], &sql[to..]),
                false => replaced(sql, start..to, &written, false),
            });
        }
        let to = other_end(sql, from)?;
        let other = &sql[from..to];
        if own(other) {
            return None;
        }
        return Some(replaced(sql, start..to, &format!("{value} {op} {}", key(other)), *op == "=" && reads_a_name(other)));
    }
    if let Some(is) = past(sql, end, "IS") {
        let not = past(sql, is, "NOT");
        let from = past(sql, past(sql, not.unwrap_or(is), "DISTINCT")?, "FROM")?;
        let to = other_end(sql, from)?;
        let written = format!("{value} {} {}", &sql[is - 2..from], key(&sql[from..to]));
        return Some(replaced(sql, start..to, &written, false));
    }
    let not = past(sql, end, "NOT");
    let from = not.unwrap_or(end);
    let negation = if not.is_some() { "NOT " } else { "" };
    for word in ["LIKE", "ILIKE"] {
        if let Some(from) = past(sql, from, word) {
            if let Some((of, to, false)) = quantified(sql, from, strength) {
                return Some(replaced(sql, start..to, &format!("{value} {negation}{word} {of}"), false));
            }
            let to = other_end(sql, from)?;
            let written = format!("{value} {negation}{word} {}", key(&sql[from..to]));
            // (Its `ESCAPE` is of the condition.)
            let escape = past(sql, to, "ESCAPE").and_then(|at| operand_end(sql, at)).unwrap_or(to);
            return Some(replaced(sql, start..escape, &format!("{written}{}", &sql[to..escape]), false));
        }
    }
    if let Some(from) = past(sql, from, "IN") {
        let open = sql.len() - sql[from..].trim_start().len();
        if sql.as_bytes().get(open) != Some(&b'(') {
            return None;
        }
        let close = matching_close(sql, open)?;
        let list = sql[open + 1..close].trim();
        if starts_with_keyword(list, "SELECT") || starts_with_keyword(list, "WITH") {
            // (No `CASE`, which would hold the subquery twice.)
            let written = format!("{value} {negation}IN ({})", keyed_subquery(list, &[Some(strength)]));
            return Some(format!("{}{written}{}", &sql[..start], &sql[close + 1..]));
        }
        let items: Vec<String> = split_top_level(list, b',').into_iter().map(key).collect();
        if items.is_empty() {
            return None;
        }
        return Some(replaced(sql, start..close + 1, &format!("{value} {negation}IN ({})", items.join(", ")), false));
    }
    if let Some(from) = past(sql, from, "BETWEEN") {
        let symmetric = past(sql, from, "SYMMETRIC");
        let from = symmetric.unwrap_or(from);
        let low = other_end(sql, from)?;
        let high = past(sql, low, "AND")?;
        let to = other_end(sql, high)?;
        let word = if symmetric.is_some() { "BETWEEN SYMMETRIC" } else { "BETWEEN" };
        let written = format!("{value} {negation}{word} {} AND {}", key(&sql[from..low]), key(&sql[high..to]));
        return Some(replaced(sql, start..to, &written, false));
    }
    // The other side is before it.
    let before = sql[..start].trim_end();
    if let Some(op) = COMPARES.iter().find(|op| before.ends_with(**op)) {
        let to = before.len() - op.len();
        // (`->>` and `=>` end in one too.)
        if before[..to].ends_with(|c: char| "<>=!~@#&|?*/%^+-".contains(c)) {
            return None;
        }
        let from = side_start(sql, to)?;
        let other = &sql[from..to];
        // (`SET a = …` compares nothing.)
        if *op == "=" && is_assigned(sql, from) || own(other) {
            return None;
        }
        return Some(replaced(sql, from..end, &format!("{} {op} {value}", key(other)), *op == "=" && reads_a_name(other)));
    }
    let (at, word) = word_before(sql, start);
    if word.eq_ignore_ascii_case("CASE") {
        return simple_case(sql, start..end, value, &key);
    }
    if word.eq_ignore_ascii_case("WHEN") && past(sql, end, "THEN").is_some() {
        let operand = case_around(sql, start)? + "CASE".len();
        let to = operand + find_keyword(&sql[operand..], "WHEN", 0)?;
        let tested = sql[operand..to].trim();
        // (A `CASE` of conditions compares nothing by itself.)
        if tested.is_empty() || own(tested) {
            return None;
        }
        return simple_case(sql, operand..to, format!(" {} ", key(tested)), &key);
    }
    if word.eq_ignore_ascii_case("FROM")
        && let (distinct, true) = (word_before(sql, at), word_before(sql, at).1.eq_ignore_ascii_case("DISTINCT"))
    {
        let (mut is, mut word) = word_before(sql, distinct.0);
        if word.eq_ignore_ascii_case("NOT") {
            (is, word) = word_before(sql, is);
        }
        if !word.eq_ignore_ascii_case("IS") {
            return None;
        }
        let from = side_start(sql, is)?;
        let other = &sql[from..is];
        if own(other) {
            return None;
        }
        return Some(replaced(sql, from..end, &format!("{} {} {value}", key(other), sql[is..start].trim()), false));
    }
    if is_one_of(word, &["LIKE", "ILIKE"]) {
        let (not_at, not) = word_before(sql, at);
        let negated = not.eq_ignore_ascii_case("NOT");
        let to = if negated { not_at } else { at };
        let from = side_start(sql, to)?;
        let negation = if negated { "NOT " } else { "" };
        let written = format!("{} {negation}{} {value}", key(&sql[from..to]), word.to_ascii_uppercase());
        return Some(replaced(sql, from..end, &written, false));
    }
    if let Some(written) = as_a_bound(sql, start, own, &key) {
        return Some(written);
    }
    if !strength.orders_only()
        && let Some(array) = array_around(sql, start)
    {
        return of_an_array(sql, array, strength, own, &key);
    }
    // An item of a list.
    let open = enclosing(sql, start)?;
    let (at, word) = word_before(sql, open);
    if is_one_of(word, &["ARRAY_POSITION", "ARRAY_POSITIONS"]) {
        let close = matching_close(sql, open)?;
        let args = split_top_level(&sql[open + 1..close], b',');
        let [array, wanted, rest @ ..] = args.as_slice() else { return None };
        let rest: String = rest.iter().map(|a| format!(", {a}")).collect();
        let call = format!("{word}({}, {}{rest})", keys_of_array(array, strength), key(wanted));
        return Some(format!("{}{call}{}", &sql[..at], &sql[close + 1..]));
    }
    if word.eq_ignore_ascii_case("NULLIF") {
        let close = matching_close(sql, open)?;
        let [left, right] = split_top_level(&sql[open + 1..close], b',')[..] else { return None };
        if own(left) || own(right) {
            return None;
        }
        let named = if is_an_item(sql, at, close + 1) { " AS nullif" } else { "" };
        let written = format!("(CASE WHEN {} = {} THEN NULL ELSE {left} END){named}", key(left), key(right));
        return Some(format!("{}{written}{}", &sql[..at], &sql[close + 1..]));
    }
    if !word.eq_ignore_ascii_case("IN") || clause_at(sql, start).1 != clause_at(sql, open).1 {
        return None;
    }
    let close = matching_close(sql, open)?;
    let list = &sql[open + 1..close];
    if starts_with_keyword(list.trim_start(), "SELECT") || starts_with_keyword(list.trim_start(), "WITH") {
        return None;
    }
    let (not_at, not) = word_before(sql, at);
    let negated = not.eq_ignore_ascii_case("NOT");
    let to = if negated { not_at } else { at };
    let from = side_start(sql, to)?;
    if own(&sql[from..to]) {
        return None;
    }
    let items: Vec<String> = split_top_level(list, b',').into_iter().map(key).collect();
    let written = format!("{} {}IN ({})", key(&sql[from..to]), if negated { "NOT " } else { "" }, items.join(", "));
    Some(replaced(sql, from..close + 1, &written, false))
}

/// The comparison of the array written out at `at`, one of whose elements is
/// under `strength`: with a value (`x = ANY (ARRAY[…])`) or another array.
fn of_an_array(
    sql: &str,
    at: usize,
    strength: Strength,
    own: &dyn Fn(&str) -> bool,
    key: &dyn Fn(&str) -> String,
) -> Option<String> {
    const OPERATORS: [&str; 6] = ["@>", "<@", "&&", "<>", "!=", "="];
    let end = operand_end(sql, at)?;
    let array = keys_of_array(&sql[at..end], strength);
    if let Some(open) = enclosing(sql, at)
        && sql[..at].trim_end().len() == open + 1
        && matching_close(sql, open) == Some(sql.len() - sql[end..].trim_start().len())
        && let (word_at, word) = word_before(sql, open)
        && is_one_of(word, &QUANTIFIERS)
    {
        let to = matching_close(sql, open)? + 1;
        let before = sql[..word_at].trim_end();
        let op_at = match COMPARES.iter().find(|op| before.ends_with(**op)) {
            Some(op) => before.len() - op.len(),
            None => {
                let (like_at, like) = word_before(sql, word_at);
                if !is_one_of(like, &["LIKE", "ILIKE"]) {
                    return None;
                }
                let (not_at, not) = word_before(sql, like_at);
                if not.eq_ignore_ascii_case("NOT") { not_at } else { like_at }
            }
        };
        let from = side_start(sql, op_at)?;
        if own(&sql[from..op_at]) {
            return None;
        }
        let written = format!("{} {} {word} ({array})", key(&sql[from..op_at]), sql[op_at..word_at].trim());
        return Some(replaced(sql, from..to, &written, false));
    }
    let after = sql[end..].trim_start();
    if let Some(op) = OPERATORS.iter().find(|op| after.starts_with(**op)) {
        let from = sql.len() - after.len() + op.len();
        let to = other_end(sql, from)?;
        return Some(replaced(sql, at..to, &format!("{array} {op} {}", keys_of_array(&sql[from..to], strength)), false));
    }
    let before = sql[..at].trim_end();
    let op = OPERATORS.iter().find(|op| before.ends_with(**op))?;
    let from = side_start(sql, before.len() - op.len())?;
    if is_assigned(sql, from) {
        return None;
    }
    let other = keys_of_array(&sql[from..before.len() - op.len()], strength);
    Some(replaced(sql, from..end, &format!("{other} {op} {array}"), false))
}

/// Whether the name that starts at `at` is one a `SET` assigns to.
fn is_assigned(sql: &str, at: usize) -> bool {
    clause_at(sql, at).0 == "SET" && (sql[..at].trim_end().ends_with(',') || word_before(sql, at).1.eq_ignore_ascii_case("SET"))
}

/// `x [NOT] BETWEEN low AND high`, one of whose bounds starts at `start`, as
/// the two comparisons it means: the one with that bound is made of keys, and
/// the other keeps the collation of its own two sides, as in PostgreSQL.
fn as_a_bound(sql: &str, start: usize, own: &dyn Fn(&str) -> bool, key: &dyn Fn(&str) -> String) -> Option<String> {
    let begins = |word: &str| word.eq_ignore_ascii_case("BETWEEN");
    let (at, word) = word_before(sql, start);
    let low_at = match begins(word) {
        true => start,
        false if word.eq_ignore_ascii_case("AND") => side_start(sql, at).filter(|low| begins(word_before(sql, *low).1))?,
        false => return None,
    };
    let low_end = other_end(sql, low_at)?;
    let high_at = past(sql, low_end, "AND")?;
    let to = other_end(sql, high_at)?;
    let (between, _) = word_before(sql, low_at);
    let (not_at, not) = word_before(sql, between);
    let negated = not.eq_ignore_ascii_case("NOT");
    let end = if negated { not_at } else { between };
    let from = side_start(sql, end)?;
    let value = sql[from..end].trim();
    if own(value) {
        return None;
    }
    let (low, high) = (sql[low_at..low_end].trim(), sql[high_at..to].trim());
    let keyed = |op: &str, bound: &str| as_a_condition(sql, from, &format!("{} {op} {}", key(value), key(bound)), false);
    let (above, below) = match low_at == start {
        true => (keyed(">=", low), format!("{value} <= {high}")),
        false => (format!("{value} >= {low}"), keyed("<=", high)),
    };
    Some(format!("{}{}({above} AND {below}){}", &sql[..from], if negated { "NOT " } else { "" }, &sql[to..]))
}

/// `CASE x WHEN y THEN …`, whose operand is at `span`, with it and each `y`
/// as a key.
fn simple_case(sql: &str, span: Range<usize>, value: String, key: &dyn Fn(&str) -> String) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut edits = vec![(span.clone(), value)];
    let (mut nested, mut when) = (0usize, None);
    let mut i = span.end;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            i = matching_close(sql, i)? + 1;
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        if word.eq_ignore_ascii_case("CASE") {
            nested += 1;
        } else if word.eq_ignore_ascii_case("END") {
            if nested == 0 {
                return Some(put_in(sql, edits));
            }
            nested -= 1;
        } else if nested == 0 && word.eq_ignore_ascii_case("WHEN") {
            when = Some(i);
        } else if nested == 0
            && word.eq_ignore_ascii_case("THEN")
            && let Some(from) = when.take()
        {
            edits.push((from..start, format!(" {} ", key(&sql[from..start]))));
        }
    }
    None
}

/// Whether `text` is one name, qualified or not, and no constant.
fn is_name(text: &str) -> bool {
    let text = text.trim();
    !text.is_empty()
        && !text.as_bytes()[0].is_ascii_digit()
        && text.bytes().all(|b| is_identifier_byte(b) || matches!(b, b'.' | b'"'))
        && !is_one_of(text, &["null", "true", "false", "current_user", "session_user", "user"])
}

/// What the column `text` of one of `items` (alias and relation) compares by:
/// `None` when it is no column of theirs, `Some(None)` for one compared by
/// its bytes.
fn column_strength(text: &str, items: &[(String, String)], database: &Database) -> Option<Option<Strength>> {
    if !is_name(text) {
        return None;
    }
    let text = text.trim();
    let column = crate::core::sql_scan::bare_name(text);
    let qualifier = text
        .strip_suffix(crate::core::sql_scan::last_name_segment(text))
        .and_then(|q| q.strip_suffix('.'))
        .map(crate::core::sql_scan::bare_name);
    items
        .iter()
        .filter(|(alias, _)| qualifier.as_deref().is_none_or(|q| q.eq_ignore_ascii_case(alias.trim_matches('"'))))
        .find_map(|(_, relation)| {
            let view = database.schema_view(relation.trim().trim_matches('"'))?;
            let fields = &view.schema().fields;
            fields
                .iter()
                .any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column))
                .then(|| Some(collation::of(&column, fields)).filter(|s| !s.is_binary()))
        })
}

/// The relations a statement reads by itself, each by its alias.
fn items_of(sql: &str) -> Vec<(String, String)> {
    let head = sql.trim_start();
    if !starts_with_keyword(head, "UPDATE") {
        return super::lateral::items_before(sql, super::lateral::clause_end_of_from(sql));
    }
    let mut words = head["UPDATE".len()..].split_whitespace().filter(|w| !is_one_of(w, &["ONLY", "AS"]));
    let Some(table) = words.next() else { return Vec::new() };
    let alias = words.next().filter(|w| !w.eq_ignore_ascii_case("SET")).unwrap_or(table);
    vec![(crate::core::sql_scan::bare_name(alias), crate::core::sql_scan::bare_name(table))]
}

/// [`items_of`] a statement and of each query in it.
fn every_item_of(sql: &str) -> Vec<(String, String)> {
    let bytes = sql.as_bytes();
    let mut items = items_of(sql);
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'('
            && starts_with_keyword(sql[i + 1..].trim_start(), "SELECT")
            && let Some(close) = matching_close(sql, i)
        {
            items.extend(items_of(sql[i + 1..close].trim()));
        }
        i += 1;
    }
    items
}

/// `body`, the item of a correlated subquery, with each comparison of the
/// outer `alias.column`, which is under `strength`, made of keys: its value
/// is put in as text, which says no collation. One with a column of the
/// body's own that is under the same is left to that, and to its index.
/// `None` when there is none.
pub(crate) fn outer_column_on_keys(
    body: &str,
    alias: &str,
    column: &str,
    strength: Strength,
    outer: &[String],
    database: &Database,
) -> Option<String> {
    let items: Vec<(String, String)> =
        every_item_of(body).into_iter().filter(|(own, _)| !outer.iter().any(|a| a.eq_ignore_ascii_case(own))).collect();
    // (A column whose collation is not told, a derived table's, is compared by
    // its key too: that of a key is the key.)
    let own = |other: &str| matches!(column_strength(other, &items, database), Some(Some(_)));
    let of = |_: &str, _: usize, qualifier: &str, name: &str| {
        (qualifier.eq_ignore_ascii_case(alias) && name.eq_ignore_ascii_case(column.trim_matches('"'))).then_some(strength)
    };
    compared_on_keys(body, &of, &own, database)
}

/// `text` with each comparison of a column that `of` (the text, where the
/// column stands in it, its qualifier and its name) gives a collation made of
/// keys, but for one with a value that `own` says is compared by its column's.
/// `None` when there is none.
fn compared_on_keys(
    text: &str,
    of: &dyn Fn(&str, usize, &str, &str) -> Option<Strength>,
    own: &dyn Fn(&str) -> bool,
    database: &Database,
) -> Option<String> {
    let mut text = text.to_string();
    let mut changed = false;
    let mut from = 0usize;
    for _ in 0..MOST {
        let Some((span, qualifier, name)) = next_reference(&text, from) else { break };
        from = span.end;
        let Some(strength) = of(&text, span.start, &qualifier, &name) else { continue };
        let Some(function) = strength.function() else { continue };
        if in_a_call(&text, span.start, function) || in_a_call(&text, span.start, KEYS_OF_ARRAY) {
            continue;
        }
        let spelled = if strength.orders_only() { None } else { spelled_out(&text, span.clone(), strength, own) };
        let next = spelled.or_else(|| on_keys(&text, span, strength, own));
        if let Some(next) = next {
            text = next;
            changed = true;
            from = 0;
        }
    }
    changed.then(|| columns_named(text, database))
}

/// Whether the column at `at` belongs to a relation of a subquery it stands
/// in: one that has its qualifier for a name, or a column of a bare name.
fn is_of_a_subquery(sql: &str, at: usize, qualifier: &str, name: &str, database: &Database) -> bool {
    let mut at = at;
    while let Some(open) = enclosing(sql, at) {
        at = open;
        if !starts_with_keyword(sql[open + 1..].trim_start(), "SELECT") {
            continue;
        }
        let Some(close) = matching_close(sql, open) else { continue };
        let items = items_of(sql[open + 1..close].trim());
        let is_its = match qualifier.is_empty() {
            true => column_strength(name, &items, database).is_some(),
            false => items.iter().any(|(alias, _)| alias.trim_matches('"').eq_ignore_ascii_case(qualifier)),
        };
        if is_its {
            return true;
        }
    }
    false
}

/// A `WITH` item: its name, its query, and the names its columns are given.
pub(crate) type Item = (String, String, Vec<String>);

/// Relations a statement gives a name, with their columns; `None` for one
/// whose columns are not known.
type Known = Vec<(String, Option<Vec<SchemaField>>)>;

/// The columns of `with`, items that read the ones before them.
fn known(with: &[Item], before: &[(String, Option<Vec<SchemaField>>)], database: &Database) -> Known {
    let mut known = before.to_vec();
    for (name, query, names) in with {
        let columns = output_columns(query, &known, database);
        let fields = (!columns.is_empty()).then(|| fields_of(columns, names));
        known.push((name.trim_matches('"').to_string(), fields));
    }
    known
}

/// `columns` as fields, by `names` where it gives them some, each beside the
/// mark of its collation (`collated::mark`).
fn fields_of(columns: Vec<(String, Option<Strength>)>, names: &[String]) -> Vec<SchemaField> {
    let mut fields = Vec::with_capacity(columns.len());
    let mut marks = Vec::new();
    for (at, (name, strength)) in columns.into_iter().enumerate() {
        let name = names.get(at).cloned().unwrap_or(name).trim_matches('"').to_string();
        marks.extend(strength.and_then(|strength| super::collated::mark(&name, strength)));
        fields.push(SchemaField::new(name, DbType::STRING, DbType::STRING.get_size(), 0, at as u64, false));
    }
    fields.extend(marks);
    fields
}

/// The columns of `relation`: one of `known`, a table, or a query in
/// parentheses. Of what is no table their names and collations alone hold.
fn relation_fields(relation: &str, known: &[(String, Option<Vec<SchemaField>>)], database: &Database) -> Option<Vec<SchemaField>> {
    let relation = relation.trim();
    if let Some(query) = relation.strip_prefix('(').and_then(|r| r.strip_suffix(')')) {
        let columns = output_columns(query, known, database);
        return (!columns.is_empty()).then(|| fields_of(columns, &[]));
    }
    let name = relation.trim_matches('"');
    match known.iter().rev().find(|(item, _)| item.eq_ignore_ascii_case(name)) {
        Some((_, fields)) => fields.clone(),
        None => Some(database.schema_view(name)?.schema().fields.to_vec()),
    }
}

/// The columns of the relations `query` reads by itself, by alias; those
/// whose columns are not known are left out.
pub(crate) fn fields_read(query: &str, database: &Database) -> Vec<(String, Vec<SchemaField>)> {
    items_of(query)
        .into_iter()
        .filter_map(|(alias, relation)| Some((alias.trim_matches('"').to_string(), relation_fields(&relation, &[], database)?)))
        .collect()
}

/// `sql` with each comparison of an element of an `array_agg` of a text under
/// a nondeterministic collation, `(array_agg(n))[1] = 'b'`, made of keys: the
/// array itself says no collation.
pub(crate) fn elements_compared(sql: &str, database: &Database) -> Option<String> {
    const CALL: &str = "array_agg";
    if !contains_ignore_ascii_case(sql, CALL.as_bytes()) || !sql.contains('[') {
        return None;
    }
    let mut text = sql.to_string();
    let mut changed = false;
    let mut from = 0usize;
    for _ in 0..MOST {
        let bytes = text.as_bytes();
        while from < bytes.len() && !(starts_with_keyword(&text[from..], CALL) && (from == 0 || !is_identifier_byte(bytes[from - 1]))) {
            from = match skip_quoted(bytes, from) {
                Some(end) => end.max(from + 1),
                None => from + 1,
            };
            while !text.is_char_boundary(from) {
                from += 1;
            }
        }
        if from >= text.len() {
            break;
        }
        let at = from;
        from += CALL.len();
        if let Some((span, strength)) = collated_element(&text, at, database)
            && strength.function().is_some_and(|function| !in_a_call(&text, span.start, function))
            && let Some(next) = on_keys(&text, span, strength, &|_| false)
        {
            // (Read again from where it moved to, inside its key.)
            text = next;
            changed = true;
        }
    }
    changed.then_some(text)
}

/// Where the element of the `array_agg` at `at` is written, and its collation.
fn collated_element(sql: &str, at: usize, database: &Database) -> Option<(Range<usize>, Strength)> {
    let open = sql[at..].find('(').map(|n| at + n)?;
    let close = matching_close(sql, open)?;
    let around = sql[..at].trim_end().strip_suffix('(')?.len();
    let past_call = super::lexer_query::trailing_filter(sql, close + 1).map_or(close + 1, |(_, past)| past);
    let rest = sql[past_call..].trim_start().strip_prefix(')')?.trim_start();
    let index = rest.strip_prefix('[')?;
    let end = sql.len() - index.len() + index.find([']', '['])?;
    if sql.as_bytes()[end] != b']' {
        return None;
    }
    let inner = sql[open + 1..close].trim();
    let leading = super::lexer_query::leading_word;
    let inner = leading(inner, "DISTINCT").or_else(|| leading(inner, "ALL")).unwrap_or(inner);
    let (argument, _, _) = super::aggregate::split_call_arguments(inner).ok()?;
    let mut query = sql;
    let mut before = around;
    while let Some(open) = enclosing(sql, before) {
        let within = &sql[open + 1..matching_close(sql, open)?];
        if ["SELECT", "WITH"].iter().any(|w| starts_with_keyword(within.trim_start(), w)) {
            query = within;
            break;
        }
        before = open;
    }
    let read = fields_read(query, database);
    let relations: Vec<(&str, &[SchemaField])> = read.iter().map(|(alias, fields)| (alias.as_str(), fields.as_slice())).collect();
    Some((around..end + 1, super::join::strength_over(argument, &relations)?))
}

/// The columns `query` gives, each with its nondeterministic collation; empty
/// when none has one, or they are not known.
fn output_columns(query: &str, known: &[(String, Option<Vec<SchemaField>>)], database: &Database) -> Vec<(String, Option<Strength>)> {
    let query = query.trim();
    let reads_one = super::collated::may_compare_in(query, &[])
        || super::row_version::relations_named(query).iter().any(|name| {
            match known.iter().rev().find(|(item, _)| item.eq_ignore_ascii_case(name)) {
                Some((_, fields)) => fields.as_ref().is_some_and(|fields| collation::any(fields)),
                None => database.schema_view(name).is_some_and(|v| collation::any(&v.schema().fields)),
            }
        });
    if !reads_one {
        return Vec::new();
    }
    if starts_with_keyword(query, "WITH") {
        let Ok(Some((defs, rest))) = super::cte::split_with(query) else { return Vec::new() };
        let items: Vec<Item> = defs.into_iter().map(|d| (d.name, d.body, d.columns.unwrap_or_default())).collect();
        return output_columns(&rest, &self::known(&items, known, database), database);
    }
    let fields = |relation: &str| relation_fields(relation, known, database);
    let columns = match super::join::split_union(query) {
        Some(Ok(parts)) => collation::set_op_columns(&parts.branches, &fields),
        Some(Err(_)) => return Vec::new(),
        None => collation::set_op_columns(&[query.to_string()], &fields),
    };
    let columns = columns.unwrap_or_default();
    if columns.iter().any(|(_, strength)| strength.is_some()) { columns } else { Vec::new() }
}

/// The columns whose values a write puts in as text of a row (`UPDATE …
/// FROM`, `DELETE … USING`, `MERGE`), which says no collation.
pub(crate) struct PutIn<'a> {
    /// By alias: each column's name, and its nondeterministic collation.
    values: Vec<(String, Vec<(String, Option<Strength>)>)>,
    /// The tables read by their columns beside them, each by its alias.
    tables: Vec<(String, String)>,
    database: &'a Database,
}

impl<'a> PutIn<'a> {
    /// `values` are relations by alias, each a table, one of the items `with`
    /// or a query in parentheses, with the names its columns are given
    /// (`AS s (a, b)`). `None` when no column of theirs has a
    /// nondeterministic collation.
    pub fn of(
        values: &[(String, String, Vec<String>)],
        tables: Vec<(String, String)>,
        with: &[Item],
        database: &'a Database,
    ) -> Option<Self> {
        let known = known(with, &[], database);
        let columns = |relation: &str| -> Vec<(String, Option<Strength>)> {
            let fields = relation_fields(relation, &known, database).filter(|fields| collation::any(fields)).unwrap_or_default();
            fields
                .iter()
                .filter(|f| !f.is_deleted && !super::nullable::is_hidden(&f.name))
                .map(|f| (f.name.clone(), Some(collation::of(&f.name, &fields)).filter(|s| !s.is_binary())))
                .collect()
        };
        let values: Vec<(String, Vec<(String, Option<Strength>)>)> = values
            .iter()
            .map(|(alias, relation, names)| {
                let mut columns = columns(relation);
                for (column, name) in columns.iter_mut().zip(names) {
                    column.0 = name.clone();
                }
                (alias.clone(), columns)
            })
            .collect();
        let any = values.iter().any(|(_, columns)| columns.iter().any(|(_, strength)| strength.is_some()));
        any.then_some(PutIn { values, tables, database })
    }

    /// Whether `alias` is one of the relations' whose values are put in.
    fn has(&self, alias: &str) -> bool {
        self.values.iter().any(|(own, _)| own.trim_matches('"').eq_ignore_ascii_case(alias.trim_matches('"')))
    }

    /// `text`, a value the write computes, or with `condition` a condition of
    /// it, with what it compares with those values made of keys.
    pub fn on_keys(&self, text: &str, condition: bool) -> Option<String> {
        const CLAUSE: &str = "WHERE ";
        let of = |text: &str, at: usize, qualifier: &str, name: &str| {
            // A name alone is a table's first.
            if qualifier.is_empty() && column_strength(name, &self.tables, self.database).is_some() {
                return None;
            }
            let strength = self
                .values
                .iter()
                .filter(|(alias, _)| qualifier.is_empty() || alias.eq_ignore_ascii_case(qualifier))
                .find_map(|(_, columns)| columns.iter().find(|(column, _)| column.eq_ignore_ascii_case(name)))
                .and_then(|(_, strength)| *strength)?;
            (!is_of_a_subquery(text, at, qualifier, name, self.database)).then_some(strength)
        };
        // (One of a subquery's own tables is left to its column's index.)
        let own_items: Vec<(String, String)> = match contains_ignore_ascii_case(text, b"select") {
            true => every_item_of(text).into_iter().filter(|(alias, _)| !self.has(alias)).collect(),
            false => Vec::new(),
        };
        let own = |other: &str| {
            matches!(column_strength(other, &self.tables, self.database), Some(Some(_)))
                || !own_items.is_empty() && other.contains('.') && matches!(column_strength(other, &own_items, self.database), Some(Some(_)))
        };
        if !condition {
            return compared_on_keys(text, &of, &own, self.database);
        }
        compared_on_keys(&format!("{CLAUSE}{text}"), &of, &own, self.database).and_then(|t| t.strip_prefix(CLAUSE).map(str::to_string))
    }
}

/// Whether `at` stands in the arguments of `function`.
fn in_a_call(sql: &str, at: usize, function: &str) -> bool {
    let mut at = at;
    while let Some(open) = enclosing(sql, at) {
        if word_before(sql, open).1.eq_ignore_ascii_case(function) {
            return true;
        }
        at = open;
    }
    false
}

/// The next column from `from`: where it stands, its qualifier, empty for a
/// name alone, and its name.
fn next_reference(sql: &str, from: usize) -> Option<(Range<usize>, String, String)> {
    let bytes = sql.as_bytes();
    let part = |at: usize| match bytes.get(at) {
        Some(b'"') => crate::core::sql_scan::quoted_end(bytes, at, b'"'),
        _ => at + bytes[at.min(bytes.len())..].iter().take_while(|b| is_identifier_byte(**b)).count(),
    };
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'"'
            && let Some(end) = skip_quoted(bytes, i)
        {
            i = end.max(i + 1);
            continue;
        }
        if !(bytes[i] == b'"' || is_identifier_byte(bytes[i])) || i > 0 && bytes[i - 1] == b'.' {
            i += 1;
            continue;
        }
        let start = i;
        let mut parts = Vec::new();
        loop {
            let end = part(i);
            if end == i {
                break;
            }
            parts.push(crate::core::sql_scan::bare_name(&sql[i..end]));
            i = end;
            if bytes.get(i) != Some(&b'.') {
                break;
            }
            i += 1;
        }
        i = i.max(start + 1);
        // (`a.*`, and a call.)
        if start < from || matches!(bytes.get(i), Some(b'(' | b'*')) {
            continue;
        }
        let Some(name) = parts.pop() else { continue };
        return Some((start..i, parts.pop().unwrap_or_default(), name));
    }
    None
}

/// The nondeterministic collation of each column `query` gives; empty when
/// none has one.
pub(crate) fn output_strengths(query: &str, database: &Database) -> Vec<Option<Strength>> {
    output_columns(query, &[], database).into_iter().map(|(_, strength)| strength).collect()
}

/// The nondeterministic collation of the column `name` that `query` gives.
pub(crate) fn output_strength(query: &str, name: &str, database: &Database) -> Option<Strength> {
    output_columns(query, &[], database).into_iter().find(|(own, _)| own.eq_ignore_ascii_case(name)).and_then(|(_, strength)| strength)
}

/// `x [NOT] IN (SELECT n …)`, whose `n` has a nondeterministic collation and
/// whose `x` has none of its own, made of keys. `None` for any other.
pub(crate) fn in_on_keys(sql: &str, found: &super::subquery::InSubquery, database: &Database) -> Result<Option<String>, String> {
    let strengths = output_strengths(&found.inner_sql, database);
    let bytes = gives_bytes(&found.inner_sql);
    if strengths.is_empty() && !bytes {
        return Ok(None);
    }
    let items = items_of(sql);
    let has_its_own = |text: &str| matches!(column_strength(text, &items, database), Some(Some(_)));
    if let Some((open, _)) = super::subquery::row_in_operand(sql, found) {
        let Some(close) = matching_close(sql, open) else { return Ok(None) };
        let cells = split_top_level(&sql[open + 1..close], b',');
        if !cells.iter().zip(&strengths).any(|(cell, strength)| strength.is_some() && !has_its_own(cell)) {
            return Ok(None);
        }
        // (Those the row's own columns have too: it is compared as a whole.)
        let mut both = strengths.clone();
        both.resize(cells.len(), None);
        for (cell, strength) in cells.iter().zip(both.iter_mut()) {
            match (column_strength(cell, &items, database).flatten(), *strength) {
                (Some(own), Some(other)) if own != other => return Err(super::collated::undecided()),
                (own, other) => *strength = own.or(other),
            }
        }
        let Some(keyed) = keyed_row(&cells, &both) else { return Ok(None) };
        let inner = keyed_subquery(&found.inner_sql, &both);
        return Ok(Some(format!("{}{keyed}{}({inner}){}", &sql[..open + 1], &sql[close..found.start], &sql[found.end..])));
    }
    let to = match found.negated_start {
        Some(not) => not,
        None => {
            let (at, word) = word_before(sql, found.start);
            if !word.eq_ignore_ascii_case("IN") {
                return Ok(None);
            }
            at
        }
    };
    let Some(from) = operand_start(sql, to) else { return Ok(None) };
    let operand = sql[from..to].trim_end();
    if bytes && has_its_own(operand) {
        return Err(neither_wins("hashing"));
    }
    let [Some(strength)] = strengths.as_slice() else { return Ok(None) };
    // (An explicit `COLLATE "C"` outranks the subquery's column.)
    let own = has_its_own(operand) || is_by_its_bytes(operand);
    let Some(function) = strength.function().filter(|_| !own) else { return Ok(None) };
    let word = if found.negated_start.is_some() { "NOT IN" } else { "IN" };
    let inner = keyed_subquery(&found.inner_sql, &strengths);
    let written = format!("{}{function}({operand}) {word} ({inner}){}", &sql[..from], &sql[found.end..]);
    Ok(Some(columns_named(written, database)))
}

/// The same of `x op ANY (SELECT n …)`.
pub(crate) fn quantified_on_keys(
    sql: &str,
    found: &crate::core::sql_scan::QuantifiedSubquery,
    database: &Database,
) -> Result<Option<String>, String> {
    let has_its_own = || matches!(column_strength(&found.operand, &items_of(sql), database), Some(Some(_)));
    if gives_bytes(&found.inner_sql) && has_its_own() {
        return Err(neither_wins(if found.op == "=" && !found.all { "hashing" } else { "comparison" }));
    }
    let strengths = output_strengths(&found.inner_sql, database);
    let [Some(strength)] = strengths.as_slice() else { return Ok(None) };
    let Some(function) = strength.function() else { return Ok(None) };
    if !COMPARES.contains(&found.op) || is_by_its_bytes(&found.operand) || has_its_own() {
        return Ok(None);
    }
    // (In a form the scan's reader leaves to the evaluator.)
    let written = format!(
        "{}(CASE WHEN TRUE THEN {function}({}) END) {} {} ({}){}",
        &sql[..found.start],
        found.operand.trim(),
        found.op,
        if found.all { "ALL" } else { "ANY" },
        keyed_subquery(&found.inner_sql, &strengths),
        &sql[found.end..]
    );
    Ok(Some(columns_named(written, database)))
}

/// `EXISTS` over several columns, run once and compared as tuples: each outer
/// column compared with one of a nondeterministic collation, and has none
/// itself, by its key, as that one is.
pub(crate) fn exists_on_keys(sql: &str, spec: &mut super::subquery::MultiCorrelatedExists, database: &Database) {
    let strengths = output_strengths(&spec.inner_sql, database);
    let items = items_of(sql);
    let keyed: Vec<Option<Strength>> = spec
        .outer_refs
        .iter()
        .zip(&strengths)
        .map(|(outer, strength)| strength.filter(|_| !matches!(column_strength(outer, &items, database), Some(Some(_)))))
        .collect();
    if keyed.len() != spec.outer_refs.len() || keyed.iter().all(Option::is_none) {
        return;
    }
    for (outer, strength) in spec.outer_refs.iter_mut().zip(&keyed) {
        if let Some(function) = strength.and_then(Strength::function) {
            // (In a form the scan's reader leaves to the evaluator.)
            *outer = format!("(CASE WHEN TRUE THEN {function}({outer}) END)");
        }
    }
    spec.inner_sql = columns_named(keyed_subquery(&spec.inner_sql, &keyed), database);
}

/// `sql` with the comparison of the value at `span`, which `query` gave, made
/// of keys when its column has a nondeterministic collation.
pub(crate) fn value_on_keys(sql: &str, span: Range<usize>, query: &str, database: &Database) -> Option<String> {
    let strengths = output_strengths(query, database);
    let [Some(strength)] = strengths.as_slice() else { return None };
    let items = items_of(sql);
    let own = |other: &str| is_by_its_bytes(other) || matches!(column_strength(other, &items, database), Some(Some(_)));
    on_keys(sql, span, *strength, &own).map(|text| columns_named(text, database))
}

/// `a.n = b.t` as the `ON` of a join, where `n` has a nondeterministic
/// collation and `t` has none, as an equality of keys; and where one side is
/// by its bytes (`b.t COLLATE "C"`), the other's bytes too. `strength_of`
/// tells a side's collation, `None` for none.
pub(crate) fn joined_sides(sides: [&str; 2], strength_of: &dyn Fn(&str) -> Option<Strength>) -> Option<[String; 2]> {
    let strengths = sides.map(strength_of);
    let by_bytes = sides.map(|side| side.starts_with(BYTES));
    if by_bytes.contains(&true) {
        if strengths == [None, None] {
            return None;
        }
        return Some([0, 1].map(|k| match strengths[k] {
            Some(_) => format!("{BYTES}{} END)", sides[k]),
            None => sides[k].to_string(),
        }));
    }
    let ((Some(strength), None) | (None, Some(strength))) = (strengths[0], strengths[1]) else { return None };
    let function = strength.function()?;
    Some(sides.map(|side| format!("{function}({side})")))
}

/// `sql` with each `COLLATE` of a nondeterministic collation that a condition,
/// an `ORDER BY` or a `GROUP BY` has written through the keys. `Err` where one
/// stands in anything else; `None` when there is none.
pub(crate) fn given(sql: &str) -> Result<Option<String>, String> {
    written_through(sql, false)
}

/// [`given`] of a query another one reads (a view's, a `CREATE TABLE AS`'s):
/// its columns keep the collation.
pub(crate) fn given_in_a_query(query: &str) -> Result<Option<String>, String> {
    written_through(query, true)
}

fn written_through(sql: &str, is_read: bool) -> Result<Option<String>, String> {
    let head = sql.trim_start();
    if !contains_ignore_ascii_case(sql, b"collate")
        // (The SQL Server and MySQL front ends write their own.)
        || crate::core::statement_clock::front_end()
        || !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| starts_with_keyword(head, w))
    {
        return Ok(None);
    }
    let mut text = sql.to_string();
    let mut changed = false;
    while let Some((at, name_end, strength)) = super::collated::nondeterministic(&text, text.len()) {
        let refused = || format!("COLLATE {} in this place is not supported yet", strength.name());
        let from = operand_start(&text, at).ok_or_else(refused)?;
        let to = text[..at].trim_end().len();
        let bare = format!("{}{}", &text[..to], &text[name_end..]);
        let within = |call: &str| in_a_call(&bare, from, call);
        text = if strength.function().is_some_and(within) || within(KEYS_OF_ARRAY) {
            bare
        } else if let Some(next) = aggregated(&bare, from..to, strength, is_read) {
            next.ok_or_else(refused)?
        } else if let Some(next) = spelled_out(&text, from..name_end, strength, &|_| false) {
            // (With the `COLLATE` where it was.)
            next
        } else if let Some(next) = on_keys(&bare, from..to, strength, &|_| false) {
            next
        } else if let Some(next) = column_given(&bare, from..to, strength, is_read) {
            next
        } else if let Some(next) = listed(&text, &bare, from..to, at..name_end, strength) {
            next
        } else if ["__rdb_ci_spell", SPELLED_ARRAY, "__rdb_ci_greatest", "__rdb_ci_least"].into_iter().any(within) {
            bare
        } else {
            return Err(refused());
        };
        changed = true;
    }
    Ok(changed.then_some(text))
}

/// `sql` with the value at `span`, an aggregate's argument, under `strength`
/// (`collated::given_text`), and what the aggregate gives where that is a text
/// of it (`max`). `None` for no aggregate's, `Some(None)` where it cannot be.
fn aggregated(sql: &str, span: Range<usize>, strength: Strength, is_read: bool) -> Option<Option<String>> {
    let span = whole_within(sql, span, &["min", "max"])?;
    let open = enclosing(sql, span.start)?;
    let (named, name) = word_before(sql, open);
    if !is_one_of(name, AGGREGATES) {
        return None;
    }
    let before = sql[open + 1..span.start].trim();
    if !(before.is_empty() || before.eq_ignore_ascii_case("DISTINCT") || before.ends_with(',') && find_keyword(before, "ORDER", 0).is_none()) {
        return None;
    }
    let close = matching_close(sql, open)?;
    let mut after = close + 1;
    if let Some(filter) = past(sql, after, "FILTER") {
        after = matching_close(sql, sql.len() - sql[filter..].trim_start().len())? + 1;
    }
    // A window's: the call goes on to the end of its window.
    let mut end = close + 1;
    if let Some(over) = past(sql, after, "OVER") {
        let at = sql.len() - sql[over..].trim_start().len();
        end = match sql.as_bytes().get(at) {
            Some(b'(') => matching_close(sql, at)? + 1,
            Some(b'"') => crate::core::sql_scan::quoted_end(sql.as_bytes(), at, b'"'),
            _ => at + sql[at..].bytes().take_while(|b| is_identifier_byte(*b)).count(),
        };
    }
    let value = super::collated::given_text(&sql[span.clone()], strength)?;
    let marked = format!("{}{value}{}", &sql[..span.start], &sql[span.end..]);
    if !is_one_of(name, &["min", "max"]) {
        return Some(Some(marked));
    }
    let call = named..end + marked.len() - sql.len();
    if let Some(next) = on_keys(&marked, call.clone(), strength, &|_| false) {
        return Some(Some(next));
    }
    if matches!(clause_at(&marked, call.start).0, "ORDER" | "GROUP" | "PARTITION") {
        return Some(listed(&marked, &marked, call.clone(), call.end..call.end, strength));
    }
    let is_an_item = clause_at(&marked, call.start) == ("SELECT", false);
    // (The `DISTINCT` of the outermost groups by no aggregate.)
    let is_grouped = !is_read && enclosing(&marked, call.start).is_none() && find_keyword(&marked, "DISTINCT", 0).is_some();
    if is_an_item && !is_grouped && let Some(next) = column_given(&marked, call.clone(), strength, is_read) {
        return Some(Some(next));
    }
    // (Of the statement's own list, which nothing reads.)
    let shown = is_an_item && !is_read && enclosing(&marked, call.start).is_none();
    let compared = ["DISTINCT", "UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(&marked, w, 0).is_some());
    Some((shown && !compared).then_some(marked))
}

/// `sql` with the value at `span`, a whole column of a query that another
/// reads (a derived table, a `WITH` item, a subquery, a branch of a set
/// operation, with `is_read` the outermost too), under `strength`.
fn column_given(sql: &str, span: Range<usize>, strength: Strength, is_read: bool) -> Option<String> {
    let span = whole(sql, span)?;
    let (from, to) = match enclosing(sql, span.start) {
        Some(open) => (open + 1, matching_close(sql, open)?),
        None => (0, sql.len()),
    };
    let query = &sql[from..to];
    if !["SELECT", "WITH"].iter().any(|w| starts_with_keyword(query.trim_start(), w)) || clause_at(sql, span.start) != ("SELECT", false) {
        return None;
    }
    let has = |words: &[&str]| words.iter().any(|w| find_keyword(query, w, 0).is_some());
    let combined = has(&SET_OPERATIONS);
    // (A `DISTINCT` compares what it gives, the outermost too.)
    let distinct = has(&["DISTINCT"]);
    if from == 0 && !is_read && !combined && !distinct || has(&["GROUP"]) {
        return None;
    }
    let grouped = distinct && !combined && !is_distinct_on(query);
    let (before, after) = (sql[from..span.start].trim_end(), sql[span.end..to].trim_start());
    let named = starts_with_keyword(after, "AS");
    let ends = after.is_empty()
        || after.starts_with([',', ';'])
        || named
        || ["FROM", "WHERE", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"].iter().any(|w| starts_with_keyword(after, w));
    let first = is_one_of(word_before(sql, span.start).1, &["SELECT", "DISTINCT"]) || distinct_keys_end(query) == Some(before.len());
    if !ends || !(before.ends_with(',') || first) {
        return None;
    }
    let value = &sql[span.clone()];
    let label = super::join::pg_column_name(value);
    // (A join sorts by the bytes of what it gives: a column is sorted by its
    // key instead.)
    let mut rest = sql[span.end..].to_string();
    if !combined && !grouped {
        let sorted = sorted_by(query, span.start - from, if named { after["AS".len()..].trim_start() } else { &label })?;
        for term in sorted.iter().rev() {
            let word = term.split_whitespace().next().unwrap_or("").trim_end_matches(';').len();
            let next = term[word..].trim_start();
            let alone = next.is_empty()
                || next.starts_with(';')
                || ["ASC", "DESC", "NULLS", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|w| starts_with_keyword(next, w));
            if distinct || !alone || !is_name(value) {
                return None;
            }
            let at = (term.as_ptr() as usize - sql.as_ptr() as usize).checked_sub(span.end)?;
            rest.replace_range(at..at + word, &format!("{}({value})", strength.function()?));
        }
    }
    let given = super::collated::given_text(value, strength)?;
    let name = if named { String::new() } else { format!(" AS {}", collation::ident(&label)) };
    Some(format!("{}{given}{name}{rest}", &sql[..span.start]))
}

/// Whether `query` is a `SELECT DISTINCT ON (…)`.
fn is_distinct_on(query: &str) -> bool {
    find_keyword(query, "DISTINCT", 0).is_some_and(|at| past(query, at + "DISTINCT".len(), "ON").is_some())
}

/// Where the parentheses after the `DISTINCT ON` of `query` end.
fn distinct_keys_end(query: &str) -> Option<usize> {
    let on = past(query, find_keyword(query, "DISTINCT", 0)? + "DISTINCT".len(), "ON")?;
    let open = on + query[on..].find('(').filter(|at| query[on..on + at].trim().is_empty())?;
    Some(matching_close(query, open)? + 1)
}

/// The place in the list of the query `sql`, a `SELECT DISTINCT`, of the item
/// that is `value` under `strength`, as it was or as [`column_given`] writes
/// it: what such a query is sorted by is one of its items.
fn distinct_item(sql: &str, value: &str, strength: Strength) -> Option<usize> {
    let list_at = past(sql, find_keyword(sql, "SELECT", 0)? + "SELECT".len(), "DISTINCT")?;
    if is_distinct_on(sql) {
        return None;
    }
    let from = find_keyword(sql, "FROM", list_at)?;
    let same = |text: &str| text.split_whitespace().collect::<String>().to_ascii_lowercase();
    let given = same(&super::collated::given_text(value, strength)?);
    let plain = same(value);
    split_top_level(&sql[list_at..from], b',').iter().position(|item| {
        let item = item.trim();
        let (expr, _) = super::join::split_expr_alias(item);
        // (Its alias, if any, after the collation's name.)
        let as_written = super::collated::nondeterministic(item, item.len()).is_some_and(|(at, end, own)| {
            let rest = item[end..].trim();
            own == strength && (rest.is_empty() || is_name(rest) || starts_with_keyword(rest, "AS")) && same(&item[..at]) == plain
        });
        as_written || same(expr) == given
    }).map(|at| at + 1)
}

/// The terms of the `ORDER BY` of `query` that may sort by the item of its
/// list at `at`, by its number or by the name that `named` starts with. `None`
/// where the list is not found.
fn sorted_by<'q>(query: &'q str, at: usize, named: &str) -> Option<Vec<&'q str>> {
    let Some(by) = find_keyword(query, "ORDER", 0).and_then(|o| past(query, o + "ORDER".len(), "BY")) else { return Some(Vec::new()) };
    let list = find_keyword(query, "SELECT", 0).map(|s| s + "SELECT".len()).filter(|s| *s <= at)?;
    // (With a first byte of the item: a blank one is not counted.)
    let number = split_top_level(&format!("{}x", &query[list..at]), b',').len();
    let name = match named.strip_prefix('"') {
        Some(rest) => rest.split('"').next().unwrap_or(rest),
        None => &named[..named.bytes().take_while(|b| is_identifier_byte(*b)).count()],
    };
    let of_the_item = |term: &&str| {
        let word = term.split_whitespace().next().unwrap_or("").trim_end_matches(';');
        // (`t COLLATE x` is an expression, of the column that is read.)
        if past(term, word.len(), "COLLATE").is_some() {
            return false;
        }
        word.trim_matches('"').eq_ignore_ascii_case(name) || word.parse::<usize>().is_ok_and(|n| n == number)
    };
    Some(split_top_level(&query[by..], b',').into_iter().filter(of_the_item).collect())
}

/// `bare`, which is `sql` without the `COLLATE` at `named` over the value at
/// `span`, where that value is a whole item of a list: a sort or group key is
/// its key, and an item shown of the group is the group's least value, as a
/// plain column's is (`collation::group_by_keys`).
fn listed(sql: &str, bare: &str, span: Range<usize>, named: Range<usize>, strength: Strength) -> Option<String> {
    let span = whole(bare, span)?;
    if is_only_stored(bare, &span) {
        return Some(bare.to_string());
    }
    let value = &bare[span.clone()];
    let after = bare[span.end..].trim_start();
    let (before, word) = (bare[..span.start].trim_end(), word_before(bare, span.start).1);
    let ends = after.is_empty()
        || after.starts_with([',', ')', ';'])
        || ["ASC", "DESC", "NULLS", "LIMIT", "OFFSET", "FETCH", "HAVING", "ORDER", "ROWS", "RANGE", "UNION", "FROM", "AS"]
            .iter()
            .any(|w| starts_with_keyword(after, w));
    let is_a_key = enclosing(bare, span.start).is_some_and(|open| is_distinct_key(bare, open));
    if !ends || !(before.ends_with(',') || is_one_of(word, &["BY", "SELECT"]) || is_a_key && before.ends_with('(')) {
        return None;
    }
    let (clause, in_a_case) = clause_at(bare, span.start);
    if in_a_case {
        return None;
    }
    if clause == "ORDER"
        && enclosing(bare, span.start).is_none()
        && let Some(place) = distinct_item(sql, value, strength)
    {
        return Some(format!("{}{place}{}", &bare[..span.start], &bare[span.end..]));
    }
    if matches!(clause, "ORDER" | "GROUP" | "PARTITION") || is_a_key {
        return Some(format!("{}{}({value}){}", &bare[..span.start], strength.function()?, &bare[span.end..]));
    }
    if clause != "SELECT" || enclosing(bare, span.start).is_some() || !starts_with_keyword(bare.trim_start(), "SELECT") {
        return None;
    }
    let named_so = starts_with_keyword(after, "AS");
    let label = super::join::pg_column_name(value);
    let grouped = find_keyword(sql, "GROUP", named.end).is_some_and(|at| {
        let list = &sql[at..["HAVING", "ORDER", "LIMIT"].iter().filter_map(|w| find_keyword(sql, w, at)).min().unwrap_or(sql.len())];
        let same = |text: &str| text.split_whitespace().collect::<String>().to_ascii_lowercase();
        let list = list["GROUP".len()..].trim_start();
        let Some(by) = past(list, 0, "BY") else { return false };
        let wanted = same(&sql[span.start.min(sql.len())..named.end]);
        split_top_level(&list[by..], b',').into_iter().any(|item| same(item) == wanted)
    });
    if !grouped {
        return None;
    }
    let shown = match named_so {
        true => format!("min({value})"),
        false => format!("min({value}) AS {}", collation::ident(&label)),
    };
    Some(format!("{}{shown}{}", &bare[..span.start], &bare[span.end..]))
}

/// Whether the value at `span` is a whole one that nothing compares: what a
/// `SET` assigns, an item of a row an `INSERT` writes, or one of the list of a
/// query that has no `DISTINCT`, group, order or set operation. Its collation
/// changes nothing there.
fn is_only_stored(sql: &str, span: &Range<usize>) -> bool {
    let (before, after) = (sql[..span.start].trim_end(), sql[span.end..].trim_start());
    let (clause, in_a_case) = clause_at(sql, span.start);
    let ends = |words: &[&str]| after.is_empty() || after.starts_with([',', ';']) || words.iter().any(|w| starts_with_keyword(after, w));
    if in_a_case {
        return false;
    }
    let around = enclosing(sql, span.start);
    let inserts = starts_with_keyword(sql.trim_start(), "INSERT");
    let writes = inserts || starts_with_keyword(sql.trim_start(), "MERGE");
    let is_a_row = |at: usize| sql[..at].trim_end().ends_with(',') || word_before(sql, at).1.eq_ignore_ascii_case("VALUES");
    match (clause, around) {
        ("SET", None) => {
            ends(&["WHERE", "FROM", "RETURNING", "WHEN"])
                && before.strip_suffix('=').is_some_and(|name| operand_start(name, name.len()).is_some_and(|at| is_assigned(sql, at)))
        }
        ("VALUES", Some(row)) => {
            writes
                && after.starts_with([',', ')'])
                && (before.ends_with(',') || before.len() == row + 1)
                && enclosing(sql, row).is_none()
                && is_a_row(row)
        }
        // (Of a row of one value, the row.)
        ("VALUES", None) => writes && sql[span.start..].starts_with('(') && is_a_row(span.start) && ends(&["ON", "RETURNING", "WHEN"]),
        ("SELECT", None) => {
            (inserts || ["SELECT", "WITH"].iter().any(|w| starts_with_keyword(sql.trim_start(), w)))
                && ends(&["FROM", "AS", "WHERE", "LIMIT"])
                && (before.ends_with(',') || word_before(sql, span.start).1.eq_ignore_ascii_case("SELECT"))
                && !["DISTINCT", "GROUP", "ORDER", "UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(sql, w, 0).is_some())
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_given_collation_compares_by_keys() {
        let wrapped = |w: &str| format!("CASE WHEN ({w}) THEN TRUE WHEN NOT ({w}) THEN FALSE END = TRUE");
        for (sql, expected) in [
            ("SELECT id FROM p WHERE t COLLATE rdb_ci = 'a' ORDER BY id", format!(
                "SELECT id FROM p WHERE {} ORDER BY id",
                wrapped("__rdb_ci_key(t) = __rdb_ci_key('a')")
            )),
            ("SELECT id FROM p WHERE id = 1 OR t NOT LIKE 'A%' COLLATE rdb_ci_ai", format!(
                "SELECT id FROM p WHERE id = 1 OR {}",
                wrapped("__rdb_ci_ai_key(t) NOT LIKE __rdb_ci_ai_key('A%')")
            )),
            ("SELECT id FROM p WHERE upper(t COLLATE rdb_ci) || 'x' IN ('ax', NULL)", format!(
                "SELECT id FROM p WHERE {}",
                wrapped("__rdb_ci_key(upper(t) || 'x') IN (__rdb_ci_key('ax'), NULL)")
            )),
            ("SELECT id FROM p WHERE t COLLATE rdb_ci BETWEEN 'a' AND 'b' AND id > 1", format!(
                "SELECT id FROM p WHERE {} AND id > 1",
                wrapped("__rdb_ci_key(t) BETWEEN __rdb_ci_key('a') AND __rdb_ci_key('b')")
            )),
            ("SELECT id FROM p ORDER BY t COLLATE rdb_ci DESC, id", "SELECT id FROM p ORDER BY __rdb_ci_key(t) DESC, id".into()),
            (
                "SELECT t COLLATE rdb_ci, count(*) FROM p GROUP BY t COLLATE rdb_ci",
                "SELECT min(t) AS t, count(*) FROM p GROUP BY __rdb_ci_key(t)".into(),
            ),
            (
                "SELECT a.id FROM p a JOIN p b ON a.t = b.t COLLATE rdb_ci",
                "SELECT a.id FROM p a JOIN p b ON __rdb_ci_key(a.t) = __rdb_ci_key(b.t)".into(),
            ),
            ("INSERT INTO p VALUES (1, 'a' COLLATE rdb_ci), (2, ('b') COLLATE rdb_ci)", "INSERT INTO p VALUES (1, 'a'), (2, ('b'))".into()),
            ("INSERT INTO p (t) VALUES ('a' COLLATE rdb_ci), ('b' COLLATE rdb_ci)", "INSERT INTO p (t) VALUES ('a'), ('b')".into()),
            ("UPDATE p SET id = 1, t = 'z' COLLATE rdb_ci WHERE id = 4", "UPDATE p SET id = 1, t = 'z' WHERE id = 4".into()),
            ("SELECT id, t COLLATE rdb_ci FROM p WHERE id = 1", "SELECT id, t FROM p WHERE id = 1".into()),
            (
                "SELECT count(*) FILTER (WHERE id = 1), CASE t COLLATE rdb_ci WHEN 'A' THEN 1 WHEN 'b' THEN 2 END FROM p",
                "SELECT count(*) FILTER (WHERE id = 1), CASE __rdb_ci_key(t) WHEN __rdb_ci_key('A') THEN 1 WHEN __rdb_ci_key('b') THEN 2 END FROM p"
                    .into(),
            ),
        ] {
            assert_eq!(given(sql), Ok(Some(expected)), "{sql}");
        }
        for sql in ["SELECT id FROM p WHERE t COLLATE \"C\" = 'a'", "SELECT 'x COLLATE rdb_ci'", "CREATE TABLE x (t TEXT COLLATE rdb_ci)"] {
            assert_eq!(given(sql), Ok(None), "{sql}");
        }
    }

    #[test]
    fn a_text_keeps_the_collation_it_is_given() {
        for (sql, expected) in [
            ("SELECT max(t COLLATE rdb_ci) FROM p", "SELECT max(__rdb_ci_text(t)) FROM p"),
            ("SELECT DISTINCT t COLLATE rdb_ci FROM p", "SELECT DISTINCT __rdb_ci_text(t) AS t FROM p"),
            (
                "SELECT DISTINCT t COLLATE rdb_ci AS v, id FROM p ORDER BY t COLLATE rdb_ci DESC, id",
                "SELECT DISTINCT __rdb_ci_text(t) AS v, id FROM p ORDER BY 1 DESC, id",
            ),
            (
                "SELECT DISTINCT ON (t COLLATE rdb_ci) id FROM p ORDER BY t COLLATE rdb_ci, id",
                "SELECT DISTINCT ON (__rdb_ci_key(t)) id FROM p ORDER BY __rdb_ci_key(t), id",
            ),
            (
                "SELECT DISTINCT ON (t COLLATE rdb_ci) t COLLATE rdb_ci, id FROM p ORDER BY t COLLATE rdb_ci, id",
                "SELECT DISTINCT ON (__rdb_ci_key(t)) __rdb_ci_text(t) AS t, id FROM p ORDER BY __rdb_ci_key(t), id",
            ),
            (
                "SELECT DISTINCT ON (id) id, t COLLATE rdb_ci FROM p ORDER BY id, t COLLATE rdb_ci",
                "SELECT DISTINCT ON (id) id, __rdb_ci_text(t) AS t FROM p ORDER BY id, __rdb_ci_key(t)",
            ),
            ("SELECT max(t COLLATE rdb_ci) OVER () FROM p", "SELECT max(__rdb_ci_text(t)) OVER () FROM p"),
            (
                "SELECT max(t COLLATE rdb_ci) OVER (ORDER BY id) = 'A' FROM p",
                "SELECT __rdb_ci_key(max(__rdb_ci_text(t)) OVER (ORDER BY id)) = __rdb_ci_key('A') FROM p",
            ),
            (
                "SELECT array_remove(a, 'x' COLLATE rdb_ci) FROM p",
                "SELECT array_remove(__rdb_ci_spell_array(a, 'x', ''), 'x') AS array_remove FROM p",
            ),
            ("SELECT count(DISTINCT t COLLATE rdb_ci_ai) FROM p", "SELECT count(DISTINCT __rdb_ci_ai_text(t)) FROM p"),
            (
                "SELECT string_agg(t, ',' ORDER BY t COLLATE rdb_ci) FROM p",
                "SELECT string_agg(t, ',' ORDER BY __rdb_ci_key(t)) FROM p",
            ),
            (
                "SELECT id FROM (SELECT id, t COLLATE rdb_ci AS v FROM p) q WHERE v = 'a'",
                "SELECT id FROM (SELECT id, __rdb_ci_text(t) AS v FROM p) q WHERE v = 'a'",
            ),
            (
                "WITH q AS (SELECT t COLLATE rdb_ci FROM p) SELECT t FROM q",
                "WITH q AS (SELECT __rdb_ci_text(t) AS t FROM p) SELECT t FROM q",
            ),
            (
                "SELECT t COLLATE rdb_ci FROM p UNION SELECT t FROM p",
                "SELECT __rdb_ci_text(t) AS t FROM p UNION SELECT t FROM p",
            ),
        ] {
            assert_eq!(given(sql).as_ref().map(|t| t.as_deref()), Ok(Some(expected)), "{sql}");
        }
        assert_eq!(
            given_in_a_query("SELECT id, t COLLATE rdb_ci AS v FROM p ORDER BY id"),
            Ok(Some("SELECT id, __rdb_ci_text(t) AS v FROM p ORDER BY id".to_string()))
        );
        for (by, key) in [("2", "__rdb_ci_key(t)"), ("id, v DESC LIMIT 1", "id, __rdb_ci_key(t) DESC LIMIT 1"), ("1, 2;", "1, __rdb_ci_key(t);")] {
            assert_eq!(
                given_in_a_query(&format!("SELECT id, t COLLATE rdb_ci AS v FROM p ORDER BY {by}")),
                Ok(Some(format!("SELECT id, __rdb_ci_text(t) AS v FROM p ORDER BY {key}")))
            );
        }
        assert!(given_in_a_query("SELECT id, lower(t COLLATE rdb_ci) AS v FROM p ORDER BY 2").is_err());
        assert_eq!(
            given("SELECT id FROM p GROUP BY id HAVING max(t COLLATE rdb_ci) = 'a'"),
            Ok(Some(
                "SELECT id FROM p GROUP BY id HAVING CASE WHEN (__rdb_ci_key(max(__rdb_ci_text(t))) = __rdb_ci_key('a')) THEN TRUE \
                 WHEN NOT (__rdb_ci_key(max(__rdb_ci_text(t))) = __rdb_ci_key('a')) THEN FALSE END = TRUE"
                    .to_string()
            ))
        );
    }

    #[test]
    fn a_values_comparison_is_found_around_it() {
        let ci = Strength::CaseInsensitive;
        let on = |sql: &str| {
            let at = sql.find("o.n").unwrap();
            on_keys(sql, at..at + 3, ci, &|other| other.trim() == "b.n")
        };
        for (sql, expected) in [
            ("SELECT 1 FROM b WHERE b.n = o.n", None),
            ("SELECT o.n FROM b", None),
            ("SELECT 1 FROM b WHERE length(o.n) = 3", None),
            ("SELECT 1 FROM b WHERE o.n::int = 3", None),
            ("SELECT o.n = 'X' FROM b", Some("SELECT __rdb_ci_key(o.n) = __rdb_ci_key('X') FROM b")),
            ("SELECT 'X' <> (o.n) FROM b", Some("SELECT __rdb_ci_key('X') <> __rdb_ci_key((o.n)) FROM b")),
            (
                "SELECT o.n IN (SELECT b.t FROM b) FROM c",
                Some("SELECT __rdb_ci_key(o.n) IN (SELECT __rdb_ci_key(b.t) FROM b) FROM c"),
            ),
            (
                "SELECT o.n IN (SELECT DISTINCT b.t FROM b) FROM c",
                Some("SELECT __rdb_ci_key(o.n) IN (SELECT __rdb_ci_key(__k.__v1) FROM (SELECT DISTINCT b.t FROM b) AS __k(__v1)) FROM c"),
            ),
            ("SELECT b.t IN ('q', o.n) FROM b", Some("SELECT __rdb_ci_key(b.t) IN (__rdb_ci_key('q'), __rdb_ci_key(o.n)) FROM b")),
            (
                "SELECT b.t BETWEEN o.n AND 'z' FROM b",
                Some("SELECT (__rdb_ci_key(b.t) >= __rdb_ci_key(o.n) AND b.t <= 'z') FROM b"),
            ),
            (
                "SELECT b.t NOT BETWEEN 'a' AND o.n FROM b",
                Some("SELECT NOT (b.t >= 'a' AND __rdb_ci_key(b.t) <= __rdb_ci_key(o.n)) FROM b"),
            ),
            (
                "SELECT nullif(o.n, 'X') FROM b",
                Some("SELECT (CASE WHEN __rdb_ci_key(o.n) = __rdb_ci_key('X') THEN NULL ELSE o.n END) AS nullif FROM b"),
            ),
            (
                "SELECT id FROM b WHERE cardinality(array_replace(b.a, o.n, 'z')) = 1",
                None,
            ),
            ("SELECT b.t LIKE o.n || '%' FROM b", Some("SELECT __rdb_ci_key(b.t) LIKE __rdb_ci_key(o.n || '%') FROM b")),
            (
                "SELECT o.n IS NOT DISTINCT FROM 'X' FROM b",
                Some("SELECT __rdb_ci_key(o.n) IS NOT DISTINCT FROM __rdb_ci_key('X') FROM b"),
            ),
        ] {
            assert_eq!(on(sql).as_deref(), expected, "{sql}");
        }
    }

    #[test]
    fn a_sorted_subquery_keeps_its_own_names() {
        let keyed = |query: &str| keyed_subquery(query, &[Some(Strength::CaseInsensitive)]);
        assert_eq!(keyed("SELECT n AS m FROM q"), "SELECT __rdb_ci_key(__k.__v1) FROM (SELECT n AS m FROM q) AS __k(__v1)");
        assert_eq!(
            keyed("SELECT n AS m FROM q ORDER BY m LIMIT 1"),
            "SELECT __rdb_ci_key(__k.__v1) FROM (SELECT * FROM (SELECT n AS m FROM q ORDER BY m LIMIT 1) AS __j) AS __k(__v1)"
        );
    }

    #[test]
    fn a_subquery_of_bytes_is_told() {
        let bytes = "(CASE WHEN TRUE THEN n  END)";
        assert!(is_by_its_bytes(bytes));
        assert!(!is_by_its_bytes(&format!("{bytes} || 'x'")) && !is_by_its_bytes("n"));
        for query in [format!("SELECT {bytes} AS n FROM q"), format!("SELECT DISTINCT {bytes} FROM q"), format!("select {bytes}")] {
            assert!(gives_bytes(&query), "{query}");
        }
        for query in [format!("SELECT {bytes} || 'x' FROM q"), format!("SELECT n FROM q WHERE {bytes} = 'x'"), "SELECT n FROM q".into()] {
            assert!(!gives_bytes(&query), "{query}");
        }
    }

    #[test]
    fn a_join_compares_its_sides_alike() {
        let strength = |side: &str| (side == "a.n" || side == "b.n").then_some(Strength::CaseInsensitive);
        assert_eq!(joined_sides(["a.n", "b.n"], &strength), None);
        assert_eq!(joined_sides(["a.t", "b.t"], &strength), None);
        assert_eq!(joined_sides(["a.n", "b.t"], &strength), Some(["__rdb_ci_key(a.n)".to_string(), "__rdb_ci_key(b.t)".to_string()]));
        assert_eq!(
            joined_sides(["a.n", "(CASE WHEN TRUE THEN b.n END)"], &strength),
            Some(["(CASE WHEN TRUE THEN a.n END)".to_string(), "(CASE WHEN TRUE THEN b.n END)".to_string()])
        );
    }
}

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
use crate::core::sql_scan::{
    contains_ignore_ascii_case, is_identifier_byte, matching_close, operand_end, operand_start, put_in, skip_quoted,
    split_top_level, starts_with_keyword,
};

const COMPARES: [&str; 7] = ["<>", "!=", "<=", ">=", "=", "<", ">"];

/// Calls whose text is under the collation of the text they are given.
const TEXT_CALLS: &[&str] = &[
    "coalesce", "trim", "ltrim", "rtrim", "btrim", "upper", "lower", "initcap", "substring", "substr", "left", "right", "replace",
    "concat", "reverse", "lpad", "rpad", "repeat", "min", "max",
];

/// Clauses, by the word that starts each.
const CLAUSES: &[&str] =
    &["SELECT", "FROM", "WHERE", "GROUP", "ORDER", "PARTITION", "HAVING", "ON", "SET", "RETURNING", "VALUES", "LIMIT", "OFFSET"];

/// Words a parenthesis after which is no call's.
const NO_CALLS: &[&str] = &[
    "AND", "OR", "NOT", "WHERE", "ON", "WHEN", "THEN", "ELSE", "HAVING", "SELECT", "BY", "LIKE", "ILIKE", "BETWEEN", "RETURNING",
    "SET", "DISTINCT", "FROM", "CASE", "AS",
];

/// The comparisons one text is looked through for, at most.
const MOST: usize = 256;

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

/// The text around the one at `span` that has its collation: in parentheses
/// of its own, joined to more, given to a function of text. `None` where a
/// cast makes something else of it.
fn whole(sql: &str, span: Range<usize>) -> Option<Range<usize>> {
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
        let Some(open) = enclosing(sql, start) else { break };
        let Some(close) = matching_close(sql, open) else { break };
        let (named, name) = word_before(sql, open);
        let begins = before.len() == open + 1;
        if begins && at == close && (name.is_empty() || is_one_of(name, NO_CALLS)) {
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
        if argument && is_one_of(name, TEXT_CALLS) {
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
    if ["ANY", "SOME", "ALL"].iter().any(|w| past(sql, from, w).is_some()) {
        return None;
    }
    let mut end = operand_end(sql, from)?;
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
        let from = operand_start(sql, to)?;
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
    if is_one_of(word, &["LIKE", "ILIKE"]) {
        let (not_at, not) = word_before(sql, at);
        let negated = not.eq_ignore_ascii_case("NOT");
        let to = if negated { not_at } else { at };
        let from = operand_start(sql, to)?;
        let negation = if negated { "NOT " } else { "" };
        let written = format!("{} {negation}{} {value}", key(&sql[from..to]), word.to_ascii_uppercase());
        return Some(replaced(sql, from..end, &written, false));
    }
    if let Some(written) = as_a_bound(sql, start, own, &key) {
        return Some(written);
    }
    // An item of a list.
    let open = enclosing(sql, start)?;
    let (at, word) = word_before(sql, open);
    if word.eq_ignore_ascii_case("NULLIF") {
        let close = matching_close(sql, open)?;
        let [left, right] = split_top_level(&sql[open + 1..close], b',')[..] else { return None };
        if own(left) || own(right) {
            return None;
        }
        // (A whole item goes by the call's name.)
        let item = clause_at(sql, at).0 == "SELECT"
            && enclosing(sql, at).is_none()
            && (sql[..at].trim_end().ends_with(',') || word_before(sql, at).1.eq_ignore_ascii_case("SELECT"))
            && (sql[close + 1..].trim_start().starts_with(',') || past(sql, close + 1, "FROM").is_some());
        let named = if item { " AS nullif" } else { "" };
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
    let from = operand_start(sql, to)?;
    if own(&sql[from..to]) {
        return None;
    }
    let items: Vec<String> = split_top_level(list, b',').into_iter().map(key).collect();
    let written = format!("{} {}IN ({})", key(&sql[from..to]), if negated { "NOT " } else { "" }, items.join(", "));
    Some(replaced(sql, from..close + 1, &written, false))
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
        false if word.eq_ignore_ascii_case("AND") => operand_start(sql, at).filter(|low| begins(word_before(sql, *low).1))?,
        false => return None,
    };
    let low_end = other_end(sql, low_at)?;
    let high_at = past(sql, low_end, "AND")?;
    let to = other_end(sql, high_at)?;
    let (between, _) = word_before(sql, low_at);
    let (not_at, not) = word_before(sql, between);
    let negated = not.eq_ignore_ascii_case("NOT");
    let end = if negated { not_at } else { between };
    let from = operand_start(sql, end)?;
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
    let function = strength.function()?;
    let items = items_of(body);
    let own = |other: &str| match column_strength(other, &items, database) {
        Some(strength) => strength.is_some(),
        // A nested query's column, whose collation is not told here.
        None => {
            let of_outer = outer.iter().any(|a| {
                other.trim().get(..a.len()).is_some_and(|q| q.eq_ignore_ascii_case(a)) && other.trim()[a.len()..].starts_with('.')
            });
            is_name(other) && !of_outer
        }
    };
    let mut text = body.to_string();
    let mut changed = false;
    let mut from = 0usize;
    for _ in 0..MOST {
        let Some(span) = next_reference(&text, from, alias, column) else { break };
        from = span.end;
        if in_a_call(&text, span.start, function) {
            continue;
        }
        if let Some(next) = on_keys(&text, span, strength, &own) {
            text = next;
            changed = true;
            from = 0;
        }
    }
    changed.then(|| columns_named(text, database))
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

/// The next `alias.column` from `from`, outside quotes.
fn next_reference(sql: &str, from: usize, alias: &str, column: &str) -> Option<Range<usize>> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = skip_quoted(bytes, i)?.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && (is_identifier_byte(bytes[i]) || bytes[i] == b'.') {
            i += 1;
        }
        if start >= from
            && (start == 0 || bytes[start - 1] != b'"')
            && let Some((a, c)) = sql[start..i].split_once('.')
            && a.eq_ignore_ascii_case(alias)
            && c.eq_ignore_ascii_case(column)
        {
            return Some(start..i);
        }
    }
    None
}

/// The nondeterministic collation of each column `query` gives; empty when
/// none has one.
pub(crate) fn output_strengths(query: &str, database: &Database) -> Vec<Option<Strength>> {
    let fields = |name: &str| database.schema_view(name).map(|v| v.schema().fields.to_vec());
    let reads_one = super::row_version::relations_named(query)
        .iter()
        .any(|name| database.schema_view(name).is_some_and(|v| collation::any(&v.schema().fields)));
    if !reads_one || ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(query, w, 0).is_some()) {
        return Vec::new();
    }
    let strengths = collation::set_op_collations(&[query.to_string()], &fields).unwrap_or_default();
    if strengths.iter().any(Option::is_some) { strengths } else { Vec::new() }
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
        if cells.iter().zip(&strengths).any(|(cell, strength)| strength.is_some() && !has_its_own(cell)) {
            return Err("a row compared by IN with a subquery's column of a case-insensitive collation is not supported yet \
                        where the row's own column has another; write it as EXISTS"
                .to_string());
        }
        return Ok(None);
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
        text = match on_keys(&bare, from..to, strength, &|_| false) {
            Some(next) => next,
            None => listed(&text, &bare, from..to, at..name_end, strength).ok_or_else(refused)?,
        };
        changed = true;
    }
    Ok(changed.then_some(text))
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
    if !ends || !(before.ends_with(',') || is_one_of(word, &["BY", "SELECT"])) {
        return None;
    }
    let (clause, in_a_case) = clause_at(bare, span.start);
    if in_a_case {
        return None;
    }
    if matches!(clause, "ORDER" | "GROUP" | "PARTITION") {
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
            (inserts || starts_with_keyword(sql.trim_start(), "SELECT"))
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
        for sql in ["SELECT DISTINCT t COLLATE rdb_ci FROM p", "SELECT strpos(t COLLATE rdb_ci, 'A') FROM p"] {
            assert!(given(sql).is_err(), "{sql}");
        }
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
                Some("SELECT __rdb_ci_key(o.n) IN (SELECT __rdb_ci_key(__k.__v1) FROM (SELECT b.t FROM b) AS __k(__v1)) FROM c"),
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

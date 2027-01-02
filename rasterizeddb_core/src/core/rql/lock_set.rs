//! A statement's known table set, read off its text before it runs
//! (slice B3b, `docs/persistent-indexes.md` §7 Acquisition).
//!
//! A statement takes every table lock it can know of at once, in name order
//! ([`crate::core::database::Database::tables_for`]), before any of its parts
//! reads a schema or a row: then nothing it plans against can change under
//! it, and two statements whose sets overlap cannot deadlock on the order
//! they ask in. What this cannot see (a table named only inside a rewrite,
//! an FK child a cascade reaches, an index's table) is found late by
//! `table_for` at the point of use and waited for with graph edges.
//!
//! # What it reads
//!
//! The relations a statement names, at every depth (CTE bodies, derived
//! tables, subqueries), with the mode each needs:
//! - `FROM` and `JOIN` lists, `DELETE … USING` lists: ACCESS SHARE;
//! - `INSERT INTO t`, `UPDATE t`, `DELETE FROM t` (a data-modifying CTE's
//!   included): ROW EXCLUSIVE; a locking clause (`FOR UPDATE`, `FOR SHARE`,
//!   …) makes every relation the statement reads ROW EXCLUSIVE, as §7's
//!   modes table says;
//! - the target of `ALTER TABLE`, `DROP TABLE` (each name), `CREATE INDEX …
//!   ON t`: ACCESS EXCLUSIVE.
//!
//! # How it scans
//!
//! Tokens, never substrings (memory: scanners must track nesting): string
//! literals (`'…'`, `E'…'`, `$tag$…$tag$`), quoted identifiers and comments
//! are skipped or read whole, so a keyword inside a literal is no keyword.
//! `FROM` inside a function call's parentheses (`EXTRACT(year FROM ts)`,
//! `SUBSTRING(s FROM 2)`, `TRIM(BOTH FROM s)`) and in `IS DISTINCT FROM` is
//! not a relation list, but a paren that opens with `SELECT`, `WITH` or
//! `VALUES` is a subquery whatever word precedes it (`ARRAY(SELECT …)`), and
//! so is what a query begins in after other arguments. A
//! `FROM`/`USING` list is followed per paren depth, so a comma after a
//! subquery, a function, a parenthesised join or a join's `ON` still names
//! the next relation. A name that is not a table (a CTE's, an alias that
//! looks like one) costs nothing: the set is filtered by what is
//! registered. A table it misses is still locked, late.

use crate::core::mvcc::table_locks::TableMode;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Tok<'a> {
    /// An identifier or keyword, borrowed from the statement; `quoted` for
    /// `"…"`, whose text is what is between the quotes (a doubled quote
    /// still doubled: see [`word_text`]).
    Word { text: &'a str, quoted: bool },
    Punct(char),
    /// A literal or number: something that is neither.
    Other,
}

fn tokens(sql: &str) -> Vec<Tok<'_>> {
    tokens_spanned(sql).0
}

/// [`tokens`], with each token's byte range in `sql` beside it.
pub(crate) fn tokens_spanned(sql: &str) -> (Vec<Tok<'_>>, Vec<std::ops::Range<usize>>) {
    crate::core::cancel::text_read(sql.len());
    let b = sql.as_bytes();
    let mut out = Vec::with_capacity(sql.len() / 4 + 4);
    let mut spans: Vec<std::ops::Range<usize>> = Vec::with_capacity(sql.len() / 4 + 4);
    let mut i = 0;
    // Where the token being read began: each pass of the loop pushes at most
    // one, so its range is recorded at the start of the next pass.
    let mut token_start = 0;
    while i < b.len() {
        if spans.len() < out.len() {
            spans.push(token_start..i);
        }
        token_start = i;
        let c = b[i];
        match c {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => i += 1,
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i = crate::core::sql_scan::line_comment_end(b, i);
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut depth = 1;
                i += 2;
                while i < b.len() && depth > 0 {
                    if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            b'\'' => {
                i = skip_quoted(b, i, b'\'', false);
                out.push(Tok::Other);
            }
            b'"' => {
                let start = i + 1;
                let mut j = start;
                while j < b.len() {
                    if b[j] == b'"' {
                        if b.get(j + 1) == Some(&b'"') {
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    j += 1;
                }
                let end = j.min(b.len());
                i = (j + 1).min(b.len());
                out.push(Tok::Word {
                    text: &sql[start..end],
                    quoted: true,
                });
            }
            b'$' => {
                // `$1` is a parameter; `$tag$ … $tag$` a dollar-quoted string.
                let mut j = i + 1;
                // A parameter ends with its digits: what is written on to it
                // (`$1from t`) is a word of its own.
                if b.get(j).is_some_and(u8::is_ascii_digit) {
                    while b.get(j).is_some_and(u8::is_ascii_digit) {
                        j += 1;
                    }
                    i = j;
                    out.push(Tok::Other);
                    continue;
                }
                while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_' || b[j] >= 0x80) {
                    j += 1;
                }
                if j < b.len() && b[j] == b'$' {
                    let tag = &sql[i..=j];
                    match sql[j + 1..].find(tag) {
                        Some(at) => i = j + 1 + at + tag.len(),
                        None => i = b.len(),
                    }
                } else {
                    i = j;
                }
                out.push(Tok::Other);
            }
            b'0'..=b'9' => {
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'.' || b[i] == b'_') {
                    i += 1;
                }
                out.push(Tok::Other);
            }
            c if c.is_ascii_alphabetic() || c == b'_' || c >= 0x80 => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'$' || b[i] >= 0x80) {
                    i += 1;
                }
                // `E'…'` (and `e'…'`): a string with backslash escapes.
                if i == start + 1 && (c == b'E' || c == b'e') && b.get(i) == Some(&b'\'') {
                    i = skip_quoted(b, i, b'\'', true);
                    out.push(Tok::Other);
                    continue;
                }
                out.push(Tok::Word {
                    text: &sql[start..i],
                    quoted: false,
                });
            }
            _ => {
                out.push(Tok::Punct(c as char));
                i += utf8_len(c);
            }
        }
    }
    if spans.len() < out.len() {
        spans.push(token_start..i.min(b.len()));
    }
    (out, spans)
}

/// A word's name: a quoted identifier with its doubled quotes undone.
pub(crate) fn word_text(text: &str, quoted: bool) -> String {
    if quoted && text.contains("\"\"") {
        text.replace("\"\"", "\"")
    } else {
        text.to_string()
    }
}

fn utf8_len(first: u8) -> usize {
    match first {
        0x00..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        _ => 4,
    }
}

/// The index just past the literal that opens at `i`.
fn skip_quoted(b: &[u8], i: usize, quote: u8, backslash: bool) -> usize {
    let mut j = i + 1;
    while j < b.len() {
        if backslash && b[j] == b'\\' {
            j += 2;
            continue;
        }
        if b[j] == quote {
            if b.get(j + 1) == Some(&quote) {
                j += 2;
                continue;
            }
            return j + 1;
        }
        j += 1;
    }
    b.len()
}

pub(crate) fn is_kw(t: &Tok<'_>, kw: &str) -> bool {
    matches!(t, Tok::Word { text, quoted: false } if text.eq_ignore_ascii_case(kw))
}

/// Words after which `(` opens a subquery or a list, not a function call.
const NOT_A_CALL: &[&str] = &[
    "IN", "EXISTS", "ANY", "ALL", "SOME", "AS", "FROM", "JOIN", "LATERAL", "SELECT", "WHERE", "AND", "OR", "NOT",
    "ON", "USING", "SET", "THEN", "ELSE", "WHEN", "RETURNING", "WITH", "UNION", "INTERSECT", "EXCEPT", "HAVING",
    "BY", "VALUES", "INTO", "MATERIALIZED", "ONLY", "CASE", "IS", "LIKE", "ILIKE", "BETWEEN", "OVER", "DISTINCT",
];

/// Words that end a relation list or cannot be a relation's alias.
const RESERVED: &[&str] = &[
    "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "ON", "USING", "JOIN", "INNER", "LEFT",
    "RIGHT", "FULL", "CROSS", "NATURAL", "OUTER", "UNION", "INTERSECT", "EXCEPT", "RETURNING", "SET", "FOR",
    "FETCH", "VALUES", "SELECT", "AS", "LATERAL", "ONLY", "WITH", "AND", "OR", "NOT", "TABLESAMPLE", "DEFAULT",
    "DO", "CONFLICT", "FROM",
];

/// Words of [`RESERVED`] PostgreSQL takes as a relation's alias without an
/// `AS` (`FROM t set, u`).
const PLAIN_ALIAS: &[&str] = &["SET", "VALUES", "CONFLICT"];

/// Words that begin what comes after a relation and its alias, and so begin
/// no expression and name nothing where one is due.
const NEXT_CLAUSE: &[&str] = &[
    "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT",
    "RETURNING", "ON", "USING", "JOIN", "INNER", "CROSS", "NATURAL", "FROM", "AS",
];

/// The clauses a select list without a `FROM` goes on with.
const AFTER_LABELS: &[&str] =
    &["WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];

pub(super) fn is_any(toks: &[Tok<'_>], i: usize, words: &[&str]) -> bool {
    toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)))
}

/// Whether the token before `i` is a `.`: the word at `i` is then a part of a
/// name (`t.from`), whatever word it is.
fn after_dot(toks: &[Tok<'_>], i: usize) -> bool {
    i > 0 && toks[i - 1] == Tok::Punct('.')
}

/// Whether nothing goes on at `i`: the end, or what closes or separates.
fn ends_item(toks: &[Tok<'_>], i: usize) -> bool {
    matches!(toks.get(i), None | Some(Tok::Punct(',' | ')' | ';')))
}

/// Whether what a relation and its alias are followed by stands at `i`.
fn follows_relation(toks: &[Tok<'_>], i: usize) -> bool {
    ends_item(toks, i)
        || is_any(toks, i, NEXT_CLAUSE)
        || (is_any(toks, i, &["LEFT", "RIGHT", "FULL"]) && is_any(toks, i + 1, &["JOIN", "OUTER"]))
}

/// Whether the reserved word at `i` begins its clause there, going by what is
/// after it. One that does not (`FROM a order, b`, `FROM a where JOIN b`) is
/// read as a name, by the parsers after this scan too.
pub(super) fn begins_clause(toks: &[Tok<'_>], i: usize) -> bool {
    let next = |words: &[&str]| is_any(toks, i + 1, words);
    let Some(t @ Tok::Word { text, quoted: false }) = toks.get(i) else { return false };
    match text.to_ascii_uppercase().as_str() {
        "GROUP" | "ORDER" => next(&["BY"]),
        "WINDOW" => is_any(toks, i + 2, &["AS"]),
        "UNION" | "INTERSECT" | "EXCEPT" => {
            next(&["ALL", "DISTINCT", "SELECT", "VALUES", "TABLE", "WITH"]) || toks.get(i + 1) == Some(&Tok::Punct('('))
        }
        "FOR" => next(&["UPDATE", "SHARE", "NO", "KEY"]),
        "DO" => next(&["UPDATE", "NOTHING"]),
        "LEFT" | "RIGHT" | "FULL" => next(&["JOIN", "OUTER"]),
        "INNER" | "CROSS" => next(&["JOIN"]),
        "SET" => !follows_relation(toks, i + 1) || toks.get(i + 2) == Some(&Tok::Punct('=')),
        _ => reserved(t) && !follows_relation(toks, i + 1),
    }
}

/// The word that is the alias of the relation written up to `next`.
pub(super) fn alias_at(toks: &[Tok<'_>], next: usize) -> Option<usize> {
    let given = toks.get(next).is_some_and(|t| is_kw(t, "AS"));
    let at = if given { next + 1 } else { next };
    let t @ Tok::Word { quoted, .. } = toks.get(at)? else { return None };
    if is_kw(t, "FROM") && from_opens(toks, at) {
        return None;
    }
    if given && !joins_nothing(toks, at) {
        return None;
    }
    let alias = *quoted
        || !reserved(t)
        // After `AS` any word is one; a query is what `CREATE TABLE t AS`
        // goes on with.
        || (given && !is_any(toks, at, &["SELECT", "WITH", "VALUES", "TABLE"]))
        // (`UPDATE t SET offset = 1`: the word is the clause.)
        || ((given || is_any(toks, at, PLAIN_ALIAS)) && follows_relation(toks, at + 1) && toks.get(at + 2) != Some(&Tok::Punct('=')));
    alias.then_some(at)
}

/// Whether the word at `i`, after a relation's `AS`, is not the `JOIN` or the
/// `USING` that brings the next relation: the join parser splits at those
/// words, so one is an alias only where no relation comes after it.
fn joins_nothing(toks: &[Tok<'_>], i: usize) -> bool {
    if is_any(toks, i, &["JOIN"]) {
        return ends_item(toks, i + 1) || is_any(toks, i + 1, &["JOIN"]);
    }
    if is_any(toks, i, &["USING"]) {
        return follows_relation(toks, i + 1) && (ends_item(toks, i + 1) || begins_clause(toks, i + 1));
    }
    true
}

/// Whether the `FROM` at `i` is that of `IS [NOT] DISTINCT FROM`.
fn compares(toks: &[Tok<'_>], i: usize) -> bool {
    let kw = |back: usize, w: &str| i >= back && is_kw(&toks[i - back], w);
    let is = if kw(2, "NOT") { 3 } else { 2 };
    // (`1 AS is`, `t.is`: a name.)
    kw(1, "DISTINCT") && kw(is, "IS") && !kw(is + 1, "AS") && !after_dot(toks, i - is)
}

/// Whether the `FROM` at `i` opens a relation list, and is not a label
/// (`SELECT 1 AS from, a`), a name (`FROM from`) or a part of `IS [NOT]
/// DISTINCT FROM`.
fn from_opens(toks: &[Tok<'_>], i: usize) -> bool {
    if after_dot(toks, i) || compares(toks, i) {
        return false;
    }
    // Of several in a row each is the name or the label the one after it
    // makes of it: the last says which.
    let mut last = i;
    while last - i < 16 && is_any(toks, last + 1, &["FROM"]) {
        last += 1;
    }
    let opens = match toks.get(last + 1) {
        Some(Tok::Punct('(')) => true,
        Some(t @ Tok::Word { quoted, .. }) => {
            *quoted
                || !reserved(t)
                || !(last > 0 && is_kw(&toks[last - 1], "AS"))
                || !is_any(toks, last + 1, AFTER_LABELS)
                || !begins_clause(toks, last + 1)
        }
        _ => false,
    };
    opens == ((last - i) % 2 == 0)
}

pub(crate) fn reserved(t: &Tok<'_>) -> bool {
    RESERVED.iter().any(|kw| is_kw(t, kw))
}

/// A relation name at `toks[i]`, schema qualifier dropped (`public.t` is
/// `t`; the engine has one schema), and the index past it.
fn relation_at(toks: &[Tok<'_>], i: usize) -> Option<(String, usize)> {
    relation_span_at(toks, i).map(|(name, _, next)| (name, next))
}

/// [`relation_at`], with the index of the name's first token (past `ONLY`
/// and `LATERAL`).
pub(crate) fn relation_span_at(toks: &[Tok<'_>], mut i: usize) -> Option<(String, usize, usize)> {
    while toks.get(i).is_some_and(|t| is_kw(t, "ONLY") || is_kw(t, "LATERAL")) {
        i += 1;
    }
    let start = i;
    let Some(Tok::Word { text, quoted }) = toks.get(i) else {
        return None;
    };
    if !quoted && reserved(&toks[i]) {
        return None;
    }
    let (mut name, mut name_quoted) = (*text, *quoted);
    let mut j = i + 1;
    while toks.get(j) == Some(&Tok::Punct('.')) {
        match toks.get(j + 1) {
            Some(Tok::Word { text, quoted }) => {
                (name, name_quoted) = (*text, *quoted);
                j += 2;
            }
            _ => break,
        }
    }
    Some((word_text(name, name_quoted), start, j))
}

/// Whether `sql` is a `CREATE TABLE [IF NOT EXISTS] pg_temp.t …`: a temporary
/// table, as PostgreSQL makes it.
pub(crate) fn made_in_pg_temp(sql: &str) -> bool {
    pg_temp_create(sql).is_some()
}

/// Where the `TABLE` ends in a [`made_in_pg_temp`] statement, and where its
/// `pg_temp.` is.
pub(crate) fn pg_temp_create(sql: &str) -> Option<(usize, std::ops::Range<usize>)> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"pg_temp") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    if !(kw(0, "CREATE") && kw(1, "TABLE")) {
        return None;
    }
    let at = if kw(2, "IF") && kw(3, "NOT") && kw(4, "EXISTS") { 5 } else { 2 };
    (kw(at, "pg_temp") && toks.get(at + 1) == Some(&Tok::Punct('.')) && matches!(toks.get(at + 2), Some(Tok::Word { .. })))
        .then(|| (spans[1].end, spans[at].start..spans[at + 2].start))
}

/// Past an optional alias (`AS a`, `a`, `a (c1, c2)`) after a relation.
pub(crate) fn skip_alias(toks: &[Tok<'_>], i: usize) -> usize {
    match alias_at(toks, i) {
        Some(at) if toks.get(at + 1) == Some(&Tok::Punct('(')) => past_parens(toks, at + 1),
        Some(at) => at + 1,
        None if toks.get(i).is_some_and(|t| is_kw(t, "AS")) => i + 1,
        None => i,
    }
}

/// [`relation_span_at`] where nothing but a name may stand: a reserved word
/// there is one (`FROM order`), folded, and the last of the answer says so.
pub(crate) fn name_at(toks: &[Tok<'_>], mut i: usize) -> Option<(String, usize, usize, bool)> {
    let word = |i: usize| matches!(toks.get(i), Some(t @ Tok::Word { quoted, .. }) if *quoted || !reserved(t));
    while is_any(toks, i, &["ONLY", "LATERAL"]) && (word(i + 1) || is_any(toks, i + 1, &["ONLY", "LATERAL"])) {
        i += 1;
    }
    if is_any(toks, i, &["ONLY", "LATERAL"]) && toks.get(i + 1) == Some(&Tok::Punct('(')) {
        return None;
    }
    let Tok::Word { text, quoted } = toks.get(i)? else { return None };
    if *quoted || !reserved(&toks[i]) {
        return relation_span_at(toks, i).map(|(name, start, next)| (name, start, next, false));
    }
    // `order`, or the last part of `order.t`.
    let (mut name, mut next) = (text.to_ascii_lowercase(), i + 1);
    while let (Some(Tok::Punct('.')), Some(Tok::Word { text, quoted })) = (toks.get(next), toks.get(next + 1)) {
        (name, next) = (word_text(text, *quoted), next + 2);
    }
    Some((name, i, next, true))
}

pub(crate) fn past_parens(toks: &[Tok<'_>], open: usize) -> usize {
    let mut depth = 0usize;
    let mut i = open;
    while i < toks.len() {
        match toks[i] {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => {
                depth -= 1;
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    toks.len()
}

/// Whether `sql` holds a second `SELECT` (a subquery or derived table), by a
/// cheap word count that may say yes to a literal: the cost of a yes is one
/// early [`statement_lock_set`] scan, never a missed lock.
pub fn names_a_subquery(sql: &str) -> bool {
    let b = sql.as_bytes();
    let mut seen = 0;
    let mut i = 0;
    while i + 6 <= b.len() {
        // The first byte rules out nearly every position cheaply.
        if b[i] | 0x20 != b's' {
            i += 1;
            continue;
        }
        if b[i..i + 6].eq_ignore_ascii_case(b"select")
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
            && b.get(i + 6).is_none_or(|c| !(c.is_ascii_alphanumeric() || *c == b'_'))
        {
            seen += 1;
            if seen == 2 {
                return true;
            }
            i += 6;
        } else {
            i += 1;
        }
    }
    false
}

/// Whether `sql` is a single-table write whose whole known set is its
/// target: an `INSERT … VALUES`, an `UPDATE t SET … WHERE …` or a `DELETE
/// FROM t WHERE …` naming no other relation (no `SELECT`, `JOIN`, `USING`,
/// `WITH`, and no `FROM` beyond a `DELETE`'s own). Its arm takes the target
/// itself, so the statement-level scan is skipped: the one place a set of
/// one would cost a second pass over the text. Conservative: any of those
/// words anywhere, a literal's included, says no.
pub fn is_single_target_write(sql: &str) -> bool {
    let b = sql.trim_start().as_bytes();
    let starts = |kw: &[u8]| b.len() > kw.len() && b[..kw.len()].eq_ignore_ascii_case(kw);
    let (insert, update, delete) = (starts(b"INSERT"), starts(b"UPDATE"), starts(b"DELETE"));
    if !insert && !update && !delete {
        return false;
    }
    let mut froms = 0;
    let mut i = 0;
    while i < b.len() {
        let c = b[i] | 0x20;
        let word_start = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_');
        if word_start && matches!(c, b's' | b'j' | b'u' | b'w' | b'f') {
            let end = b[i..].iter().position(|x| !(x.is_ascii_alphanumeric() || *x == b'_')).map_or(b.len(), |n| i + n);
            let word = &b[i..end];
            if word.eq_ignore_ascii_case(b"select")
                || word.eq_ignore_ascii_case(b"join")
                || word.eq_ignore_ascii_case(b"using")
                || word.eq_ignore_ascii_case(b"with")
            {
                return false;
            }
            if word.eq_ignore_ascii_case(b"from") {
                froms += 1;
            }
            i = end.max(i + 1);
            continue;
        }
        i += 1;
    }
    froms == usize::from(delete)
}

/// What a statement's text says of its reads and writes, for
/// `mvcc::ssi`'s hint: only ever narrower than its lock modes when the text
/// proves it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SsiShape {
    /// It can write: anything but a query.
    pub writes: bool,
    /// Its one target: a plain `INSERT … VALUES`'s table, or the single
    /// relation of a `SELECT`, `UPDATE` or `DELETE` that names no other.
    pub target: Option<String>,
    /// A plain `INSERT … VALUES` (no `SELECT`, no `ON CONFLICT`): it reads
    /// nothing of its target.
    pub insert_only: bool,
    /// A top-level conjunct `column = literal` of the single relation's
    /// `WHERE`: the column (lowercased unless quoted), the literal's text,
    /// and whether a minus precedes it. An `UPDATE` has one only when its
    /// `SET` does not name the column.
    pub point: Option<(String, String, bool)>,
}

/// [`SsiShape`] of `sql`; `None` for a statement whose accesses are taken
/// from its lock modes alone (a DDL, a data-modifying `WITH`, anything not
/// recognised).
pub fn ssi_shape(sql: &str) -> Option<SsiShape> {
    let (toks, spans) = tokens_spanned(sql);
    let has = |kw: &str| toks.iter().any(|t| is_kw(t, kw));
    let count = |kw: &str| toks.iter().filter(|t| is_kw(t, kw)).count();
    let first = toks.first()?;
    if is_kw(first, "WITH") || *first == Tok::Punct('(') {
        // A query unless a body writes; `FOR UPDATE` says no as well, which
        // costs precision only.
        if ["INSERT", "UPDATE", "DELETE", "MERGE", "INTO"].iter().any(|kw| has(kw)) {
            return None;
        }
        return Some(SsiShape::default());
    }
    if is_kw(first, "TABLE") || is_kw(first, "VALUES") {
        return Some(SsiShape::default());
    }
    if is_kw(first, "SELECT") {
        if has("INTO") {
            return None;
        }
        let mut shape = SsiShape::default();
        let single = count("SELECT") == 1
            && count("FROM") == 1
            && !["UNION", "INTERSECT", "EXCEPT", "JOIN", "WITH", "LATERAL", "TABLESAMPLE"].iter().any(|kw| has(kw));
        if single
            && let Some(from) = toks.iter().position(|t| is_kw(t, "FROM"))
            && depth_at(&toks, from) == 0
            && let Some((name, next)) = relation_at(&toks, from + 1)
        {
            let after = skip_alias(&toks, next);
            if toks.get(after).is_none_or(|t| reserved(t) && !is_kw(t, "JOIN") && begins_clause(&toks, after))
            {
                shape.point = point_conjunct(sql, &toks, &spans, after);
                shape.target = Some(name);
            }
        }
        return Some(shape);
    }
    if ["SELECT", "WITH"].iter().any(|kw| has(kw)) {
        return None;
    }
    if is_kw(first, "INSERT") {
        if !toks.get(1).is_some_and(|t| is_kw(t, "INTO")) || has("CONFLICT") || !has("VALUES") {
            return None;
        }
        let (name, _) = relation_at(&toks, 2)?;
        return Some(SsiShape { writes: true, target: Some(name), insert_only: true, point: None });
    }
    if is_kw(first, "UPDATE") {
        if has("FROM") || toks.get(1).is_some_and(|t| is_kw(t, "ONLY")) {
            return None;
        }
        let (name, next) = relation_at(&toks, 1)?;
        let set = skip_alias(&toks, next);
        if !toks.get(set).is_some_and(|t| is_kw(t, "SET")) {
            return None;
        }
        let mut shape = SsiShape { writes: true, target: Some(name), insert_only: false, point: None };
        let Some(where_at) = (set..toks.len()).find(|i| is_kw(&toks[*i], "WHERE") && depth_at(&toks, *i) == 0) else {
            return Some(shape);
        };
        if let Some((column, literal, negative)) = point_conjunct(sql, &toks, &spans, where_at) {
            // A `SET` that names the column could move a row to another
            // key: then the statement writes more than the key says.
            let assigned = toks[set..where_at].iter().any(|t| match t {
                Tok::Word { text, quoted } => column_key(text, *quoted) == column,
                _ => false,
            });
            if !assigned {
                shape.point = Some((column, literal, negative));
            }
        }
        return Some(shape);
    }
    if is_kw(first, "DELETE") {
        if !toks.get(1).is_some_and(|t| is_kw(t, "FROM")) || has("USING") || toks.get(2).is_some_and(|t| is_kw(t, "ONLY")) {
            return None;
        }
        let (name, next) = relation_at(&toks, 2)?;
        let after = skip_alias(&toks, next);
        let mut shape = SsiShape { writes: true, target: Some(name), insert_only: false, point: None };
        if toks.get(after).is_some_and(|t| is_kw(t, "WHERE")) {
            shape.point = point_conjunct(sql, &toks, &spans, after);
        }
        return Some(shape);
    }
    None
}

/// A column's name as [`SsiShape::point`] spells it.
pub(crate) fn column_key(text: &str, quoted: bool) -> String {
    if quoted { word_text(text, true) } else { text.to_ascii_lowercase() }
}

/// How many parentheses are open at `toks[at]`.
pub(crate) fn depth_at(toks: &[Tok<'_>], at: usize) -> usize {
    let mut depth = 0usize;
    for t in &toks[..at] {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    depth
}

/// One top-level conjunct `[alias.]column <op> literal` of a `WHERE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyConjunct {
    /// Lowercased unless quoted.
    pub column: String,
    /// `=`, `<`, `<=`, `>` or `>=`.
    pub op: &'static str,
    /// The literal's text as written (quotes included).
    pub literal: String,
    /// A minus precedes the literal.
    pub negative: bool,
    /// What the literal is written inside: nothing, or a constant call or
    /// cast over it, which only a reader that knows the function may use.
    pub wrapper: Wrapper,
}

/// What a [`KeyConjunct`]'s literal is written inside.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Wrapper {
    /// The literal alone: `column = 5`.
    #[default]
    None,
    /// `to_timestamp(<literal>)`: seconds since the epoch, as an instant.
    ToTimestamp,
    /// `<literal>::type`, `CAST(<literal> AS type)` or `type <literal>`: the
    /// type's one word, lowercased.
    Cast(String),
}

/// The first top-level conjunct `[alias.]column = literal` of the `WHERE`
/// at `toks[where_at]`; see [`key_conjuncts`].
fn point_conjunct(
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    where_at: usize,
) -> Option<(String, String, bool)> {
    key_conjuncts(sql, toks, spans, where_at)
        .into_iter()
        .find(|c| c.op == "=" && c.wrapper == Wrapper::None)
        .map(|c| (c.column, c.literal, c.negative))
}

/// Every top-level conjunct `[alias.]column <op> literal` of the `WHERE`
/// at `toks[where_at]`, if `toks[where_at]` is `WHERE` and its condition
/// has no top-level `OR` (or `CASE`, whose `AND`s join no conjuncts);
/// none otherwise. `column BETWEEN a AND b` is two. A conjunct must stand whole between `WHERE`/`AND` and
/// `AND`/the clause's end, so `NOT a = 1`, `a = 1 IS TRUE` and
/// `a = 1::text` are none. Every row the statement can match satisfies
/// each conjunct returned.
pub(crate) fn key_conjuncts(
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    where_at: usize,
) -> Vec<KeyConjunct> {
    const ENDS_WHERE: &[&str] =
        &["GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "RETURNING", "FOR", "FETCH", "UNION", "INTERSECT", "EXCEPT"];
    let mut found = Vec::new();
    if !toks.get(where_at).is_some_and(|t| is_kw(t, "WHERE")) {
        return found;
    }
    // The condition's extent, at the statement's own depth.
    let mut end = toks.len();
    let mut depth = 0usize;
    for (i, t) in toks.iter().enumerate().skip(where_at + 1) {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            Tok::Punct(';') if depth == 0 => {
                end = i;
                break;
            }
            t if depth == 0 && ENDS_WHERE.iter().any(|kw| is_kw(t, kw)) => {
                end = i;
                break;
            }
            _ => {}
        }
    }
    let condition = &toks[where_at + 1..end];
    let mut depth = 0usize;
    let mut starts: Vec<usize> = vec![0];
    let mut between = false;
    for (i, t) in condition.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            t if depth == 0 && (is_kw(t, "OR") || is_kw(t, "CASE")) => return Vec::new(),
            t if depth == 0 && is_kw(t, "BETWEEN") => between = true,
            // A `BETWEEN`'s own `AND` joins its two ends.
            t if depth == 0 && is_kw(t, "AND") && between => between = false,
            t if depth == 0 && is_kw(t, "AND") => starts.push(i + 1),
            _ => {}
        }
    }
    starts.push(condition.len() + 1);
    for pair in starts.windows(2) {
        let conjunct = &condition[pair[0]..(pair[1] - 1).min(condition.len())];
        let base = where_at + 1 + pair[0];
        // `column`, or `alias . column`.
        let (column, rest) = match conjunct {
            [Tok::Word { .. }, Tok::Punct('.'), Tok::Word { text, quoted }, rest @ ..] => ((*text, *quoted), rest),
            [Tok::Word { text, quoted }, rest @ ..] => ((*text, *quoted), rest),
            _ => continue,
        };
        let mut push = |op: &'static str, rest: &[Tok<'_>], at: usize| {
            let Some((negative, offset, wrapper)) = compared_literal(rest) else { return };
            let Some(literal) = spans.get(at + offset).and_then(|span| sql.get(span.clone())) else { return };
            found.push(KeyConjunct {
                column: column_key(column.0, column.1),
                op,
                literal: literal.trim().to_string(),
                negative,
                wrapper,
            });
        };
        // Where `rest` starts among `toks`.
        let at = base + conjunct.len() - rest.len();
        if rest.first().is_some_and(|t| is_kw(t, "BETWEEN")) {
            // `BETWEEN SYMMETRIC a AND b` takes its ends in either order, so
            // neither is a bound; `ASYMMETRIC` is the default, written out.
            // `SYMMETRIC 9` read as a cast of `9` to a type of that name and
            // bounded the key from below by the higher end.
            if rest.get(1).is_some_and(|t| is_kw(t, "SYMMETRIC")) {
                continue;
            }
            let low = if rest.get(1).is_some_and(|t| is_kw(t, "ASYMMETRIC")) { 2 } else { 1 };
            if let Some(and) = rest.iter().position(|t| is_kw(t, "AND"))
                && low <= and
            {
                push(">=", &rest[low..and], at + low);
                push("<=", &rest[and + 1..], at + and + 1);
            }
            continue;
        }
        let (op, operand): (&'static str, &[Tok<'_>]) = match rest {
            [Tok::Punct('<'), Tok::Punct('='), rest @ ..] => ("<=", rest),
            [Tok::Punct('>'), Tok::Punct('='), rest @ ..] => (">=", rest),
            [Tok::Punct('='), rest @ ..] => ("=", rest),
            [Tok::Punct('<'), rest @ ..] => ("<", rest),
            [Tok::Punct('>'), rest @ ..] => (">", rest),
            _ => continue,
        };
        push(op, operand, at + rest.len() - operand.len());
    }
    found
}

/// A comparison's right side when it is one literal and what it is written
/// inside: whether it is negated, its token's place, and the [`Wrapper`].
fn compared_literal(side: &[Tok<'_>]) -> Option<(bool, usize, Wrapper)> {
    Some(match side {
        [Tok::Other] => (false, 0, Wrapper::None),
        [Tok::Punct('-'), Tok::Other] => (true, 1, Wrapper::None),
        [Tok::Word { text, quoted: false }, Tok::Punct('('), Tok::Other, Tok::Punct(')')]
            if text.eq_ignore_ascii_case("to_timestamp") =>
        {
            (false, 2, Wrapper::ToTimestamp)
        }
        // `DATE '2026-03-10'`.
        [Tok::Word { text, quoted: false }, Tok::Other] => (false, 1, Wrapper::Cast(text.to_ascii_lowercase())),
        [Tok::Other, Tok::Punct(':'), Tok::Punct(':'), Tok::Word { text, quoted: false }] => {
            (false, 0, Wrapper::Cast(text.to_ascii_lowercase()))
        }
        [Tok::Word { text: cast, quoted: false }, Tok::Punct('('), Tok::Other, Tok::Word { text: as_kw, quoted: false }, Tok::Word { text, quoted: false }, Tok::Punct(')')]
            if cast.eq_ignore_ascii_case("CAST") && as_kw.eq_ignore_ascii_case("AS") =>
        {
            (false, 2, Wrapper::Cast(text.to_ascii_lowercase()))
        }
        _ => return None,
    })
}

/// A statement that names one relation and nothing else that could hold
/// rows: a `SELECT` with one `FROM` item and no join, set operation or
/// subquery, a plain `UPDATE … SET … [WHERE …]`, or a plain `DELETE FROM …
/// [WHERE …]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleRelation {
    pub name: String,
    /// The `WHERE`'s top-level `column <op> literal` conjuncts.
    pub conjuncts: Vec<KeyConjunct>,
    /// An `UPDATE`'s words between `SET` and `WHERE` (lowercased unless
    /// quoted): every column it could assign, and more.
    pub set_words: Vec<String>,
    /// The bytes of its name in the statement (a qualified name whole).
    pub name_span: std::ops::Range<usize>,
    /// The alias it is given, as written.
    pub alias: Option<String>,
    /// The bytes of the `WHERE`'s condition, when there is one.
    pub condition: Option<std::ops::Range<usize>>,
}

/// The bytes of the condition of the `WHERE` at `toks[where_at]`: up to the
/// clause that ends it at the statement's own depth.
fn condition_span(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], where_at: usize, sql_len: usize) -> Option<std::ops::Range<usize>> {
    const ENDS_WHERE: &[&str] =
        &["GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "RETURNING", "FOR", "FETCH", "UNION", "INTERSECT", "EXCEPT"];
    if !toks.get(where_at).is_some_and(|t| is_kw(t, "WHERE")) {
        return None;
    }
    let mut depth = 0usize;
    let mut end = sql_len;
    for (i, t) in toks.iter().enumerate().skip(where_at + 1) {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            Tok::Punct(';') if depth == 0 => {
                end = spans[i].start;
                break;
            }
            t if depth == 0 && ENDS_WHERE.iter().any(|kw| is_kw(t, kw)) => {
                end = spans[i].start;
                break;
            }
            _ => {}
        }
    }
    Some(spans.get(where_at)?.end..end)
}

/// The alias between `toks[next]` (just past a relation's name) and
/// `toks[after]` (just past its alias), as written.
fn alias_between(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], next: usize, after: usize) -> Option<String> {
    if after <= next {
        return None;
    }
    let at = if toks.get(next).is_some_and(|t| is_kw(t, "AS")) { next + 1 } else { next };
    if at >= after {
        return None;
    }
    sql.get(spans.get(at)?.clone()).map(str::to_string)
}

/// Where the name of the relation at `toks[i]` begins, in bytes.
fn name_start(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], i: usize) -> usize {
    relation_span_at(toks, i).and_then(|(_, start, _)| spans.get(start)).map_or(0, |span| span.start)
}

/// [`SingleRelation`] of `sql`, or `None` when it is no such statement.
pub fn single_relation(sql: &str) -> Option<SingleRelation> {
    let (toks, spans) = tokens_spanned(sql);
    let has = |kw: &str| toks.iter().any(|t| is_kw(t, kw));
    let count = |kw: &str| toks.iter().filter(|t| is_kw(t, kw)).count();
    let first = toks.first()?;
    if is_kw(first, "SELECT") {
        if count("SELECT") != 1
            || ["UNION", "INTERSECT", "EXCEPT", "JOIN", "WITH", "LATERAL", "TABLESAMPLE", "INTO"].iter().any(|kw| has(kw))
        {
            return None;
        }
        // The `FROM` of the relation list: at the statement's own depth and
        // not `IS DISTINCT FROM`'s. One inside a call's parentheses
        // (`extract(epoch FROM ts)`, `substring(s FROM 2)`) reads no
        // relation: counted, it made a time-bucketed read of a partitioned
        // table no single-relation statement, read through every partition.
        let mut lists = (0..toks.len()).filter(|i| {
            is_kw(&toks[*i], "FROM") && depth_at(&toks, *i) == 0 && from_opens(&toks, *i)
        });
        let from = lists.next()?;
        if lists.next().is_some() {
            return None;
        }
        let (name, next) = relation_at(&toks, from + 1)?;
        let after = skip_alias(&toks, next);
        if toks.get(after) == Some(&Tok::Punct(',')) || toks.get(after) == Some(&Tok::Punct('(')) {
            return None;
        }
        // A reserved word that begins no clause: more relations may follow.
        if toks.get(after).is_some_and(reserved) && !begins_clause(&toks, after) {
            return None;
        }
        return Some(SingleRelation {
            name,
            conjuncts: key_conjuncts(sql, &toks, &spans, after),
            set_words: Vec::new(),
            name_span: name_start(&toks, &spans, from + 1)..spans[next - 1].end,
            alias: alias_between(sql, &toks, &spans, next, after),
            condition: condition_span(&toks, &spans, after, sql.len()),
        });
    }
    if ["SELECT", "WITH"].iter().any(|kw| has(kw)) {
        return None;
    }
    if is_kw(first, "UPDATE") {
        if has("FROM") {
            return None;
        }
        let (name, next) = relation_at(&toks, 1)?;
        let set = skip_alias(&toks, next);
        if !toks.get(set).is_some_and(|t| is_kw(t, "SET")) {
            return None;
        }
        let where_at = (set..toks.len()).find(|i| is_kw(&toks[*i], "WHERE") && depth_at(&toks, *i) == 0);
        let set_end = where_at
            .or_else(|| (set..toks.len()).find(|i| is_kw(&toks[*i], "RETURNING") && depth_at(&toks, *i) == 0))
            .unwrap_or(toks.len());
        let set_words = toks[set + 1..set_end]
            .iter()
            .filter_map(|t| match t {
                Tok::Word { text, quoted } => Some(column_key(text, *quoted)),
                _ => None,
            })
            .collect();
        let conjuncts = where_at.map(|at| key_conjuncts(sql, &toks, &spans, at)).unwrap_or_default();
        return Some(SingleRelation {
            name,
            conjuncts,
            set_words,
            name_span: name_start(&toks, &spans, 1)..spans[next - 1].end,
            alias: alias_between(sql, &toks, &spans, next, set),
            condition: where_at.and_then(|at| condition_span(&toks, &spans, at, sql.len())),
        });
    }
    if is_kw(first, "DELETE") {
        if !toks.get(1).is_some_and(|t| is_kw(t, "FROM")) || has("USING") {
            return None;
        }
        let (name, next) = relation_at(&toks, 2)?;
        let after = skip_alias(&toks, next);
        return Some(SingleRelation {
            name,
            conjuncts: key_conjuncts(sql, &toks, &spans, after),
            set_words: Vec::new(),
            name_span: name_start(&toks, &spans, 2)..spans[next - 1].end,
            alias: alias_between(sql, &toks, &spans, next, after),
            condition: condition_span(&toks, &spans, after, sql.len()),
        });
    }
    None
}

/// Whether the word at `i` ends the `FROM`/`USING` list open at its depth:
/// after it a comma there is no longer a list separator (`ORDER BY a, b`,
/// `UPDATE SET a = 1, b = 2`, `RETURNING a, b`). `writes`: the statement at
/// this depth is a write, which alone has the last of these. Nothing else
/// ends one: a comma after `WHERE` or `LIMIT` is no SQL, and those inside
/// `[ ]` are at a depth of their own. A `WINDOW` clause is written into its
/// calls and dropped before a statement is checked (`sql_scan::named_windows`);
/// one still in the text is no clause to the parsers, which read on in the
/// list at its commas, and so does this.
fn ends_list(toks: &[Tok<'_>], i: usize, writes: bool) -> bool {
    if is_any(toks, i, &["GROUP", "ORDER", "UNION", "INTERSECT", "EXCEPT", "FOR"]) {
        return begins_clause(toks, i);
    }
    writes
        && ((is_any(toks, i, &["DO", "RETURNING"]) && begins_clause(toks, i))
            || (is_any(toks, i, &["SET"]) && i > 0 && is_kw(&toks[i - 1], "UPDATE")))
}

/// Words after which `(` is a subquery's, whatever precedes it:
/// `ARRAY(SELECT …)` and `LIMIT (SELECT …)` read relations as much as
/// `IN (SELECT …)` does.
pub(super) fn opens_a_query(t: Option<&Tok<'_>>) -> bool {
    t.is_some_and(|t| is_kw(t, "SELECT") || is_kw(t, "WITH") || is_kw(t, "VALUES") || is_kw(t, "TABLE"))
}

/// Whether the word at `i`, among the arguments of a call and not the first,
/// begins a query there without parentheses of its own (`f(1, SELECT …)`,
/// `f((SELECT 1) UNION SELECT …)`): the parsers may read one as such.
fn begins_an_argument_query(toks: &[Tok<'_>], i: usize) -> bool {
    // Reserved: no column's name, wherever it stands.
    if is_any(toks, i, &["SELECT"]) {
        return !ends_item(toks, i + 1);
    }
    let due = matches!(i.checked_sub(1).map(|p| &toks[p]), Some(Tok::Punct(',' | '[' | ')')))
        || i > 0 && is_any(toks, i - 1, &["UNION", "INTERSECT", "EXCEPT", "ALL", "DISTINCT"]);
    // (`FROM f(1) values, t`: the word is an alias there.)
    due && ((is_any(toks, i, &["VALUES", "TABLE"]) && !follows_relation(toks, i + 1))
        || begins_with_items(toks, i)
        || (is_any(toks, i, &["DELETE"]) && is_any(toks, i + 1, &["FROM"])))
}

/// Whether a `WITH` stands at `i` whose items follow it (`WITH a AS (…)`),
/// and is not a word of what is before it: `f(1) WITH ORDINALITY u`, `time(3)
/// WITH TIME ZONE`, `FETCH FIRST 1 ROW WITH TIES`.
fn begins_with_items(toks: &[Tok<'_>], i: usize) -> bool {
    if !is_any(toks, i, &["WITH"]) || !matches!(toks.get(i + 1), Some(Tok::Word { .. })) {
        return false;
    }
    if is_any(toks, i + 1, &["RECURSIVE"]) && matches!(toks.get(i + 2), Some(Tok::Word { .. })) && !is_any(toks, i + 2, &["AS"]) {
        return true;
    }
    let mut at = i + 2;
    if toks.get(at) == Some(&Tok::Punct('(')) {
        at = past_parens(toks, at);
    }
    if !is_any(toks, at, &["AS"]) {
        return false;
    }
    at += 1;
    while is_any(toks, at, &["NOT", "MATERIALIZED"]) {
        at += 1;
    }
    toks.get(at) == Some(&Tok::Punct('('))
}

/// Whether the parenthesis at `i`, written after a word, holds the query of an
/// `INSERT` (`INSERT INTO t (SELECT …)`, `INSERT INTO s.t AS a (SELECT …)`,
/// `… OVERRIDING USER VALUE (SELECT …)`), or its columns: the word is no call.
fn holds_inserted(toks: &[Tok<'_>], i: usize) -> bool {
    if i >= 3 && is_any(toks, i - 1, &["VALUE"]) && is_any(toks, i - 2, &["SYSTEM", "USER"]) && is_any(toks, i - 3, &["OVERRIDING"]) {
        return true;
    }
    // Back over the target's name and its alias, no further.
    for at in (i.saturating_sub(16)..i).rev() {
        match &toks[at] {
            Tok::Word { quoted: false, .. } if is_any(toks, at, &["INTO"]) && !after_dot(toks, at) => {
                return at > 0 && at + 1 < i && is_any(toks, at - 1, &["INSERT"]);
            }
            Tok::Word { quoted: false, .. } if is_any(toks, at, &["SELECT", "VALUES", "FROM", "WITH", "RETURNING"]) => return false,
            Tok::Word { .. } | Tok::Punct('.') => {}
            _ => return false,
        }
    }
    false
}

/// One level of parentheses or brackets in [`statement_lock_set`]'s scan (the
/// statement's top level is the first).
struct Depth {
    /// A function call's arguments: `FROM` here is `EXTRACT(year FROM ts)`'s,
    /// until a query begins among them.
    call: bool,
    /// The parentheses are written after a name, as a call's are, or the
    /// brackets are among a call's arguments.
    arguments: bool,
    /// The `FROM`/`USING` list open at this depth and its mode: a comma here
    /// names the next relation in it, until a word that [`ends_list`] or the
    /// depth's `)`. Kept across a parenthesised item, a join and its `ON`,
    /// so `FROM (SELECT …) s, t` and `FROM a JOIN b ON …, c` find `t` and `c`.
    list: Option<TableMode>,
    /// In a select list or a `RETURNING` list, whose items have labels: a
    /// word after `AS` is one, and `JOIN` and `USING` name nothing.
    labels: bool,
    /// An `INSERT`, `UPDATE`, `DELETE` or `MERGE` is written at this depth.
    writes: bool,
    /// Inside `[ ]`, an array's elements or a subscript: a comma here
    /// separates values.
    bracket: bool,
}

impl Depth {
    fn opened(call: bool) -> Depth {
        Depth { call, arguments: false, list: None, labels: false, writes: false, bracket: false }
    }
}

/// The relations `sql` names and the mode each needs, as written (a name
/// may appear more than once; `tables_for` merges). See the module comment.
pub fn statement_lock_set(sql: &str) -> Vec<(String, TableMode)> {
    let (toks, spans) = tokens_spanned(sql);
    if let Some(ddl) = ddl_targets(&toks) {
        return ddl;
    }
    scan(sql, &toks, &spans).into_iter().filter(|f| !f.function).map(|f| (f.name, f.mode)).collect()
}

/// A relation the scan found: its name, mode, and the tokens it spans (the
/// first of its name, and the one just past it).
struct Found {
    name: String,
    mode: TableMode,
    start: usize,
    next: usize,
    /// A function in a `FROM` list (`FROM f(x)`): `next` is past its `)`.
    function: bool,
    /// A read whose mode a locking clause somewhere in the statement raised.
    locking: bool,
}

/// A relation a statement reads or writes, where it is written: the byte
/// range of its (possibly qualified) name, and whether an alias follows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationRef {
    pub name: String,
    pub mode: TableMode,
    pub span: std::ops::Range<usize>,
    pub aliased: bool,
    /// A read, for all its ROW EXCLUSIVE mode: a locking clause somewhere in
    /// the statement raised it ([`locks_relation`] says whether its own rows
    /// are the ones locked).
    pub locking: bool,
}

impl RelationRef {
    /// Whether the statement writes this relation (`INSERT INTO`, `UPDATE`,
    /// `DELETE FROM`).
    pub fn is_written(&self) -> bool {
        self.mode != TableMode::AccessShare && !self.locking
    }
}

/// Every relation `sql` names where a relation is read or written (`FROM`,
/// `JOIN` and `USING` lists, the target of `INSERT INTO`, `UPDATE` and
/// `DELETE FROM`), at every depth, with where each is written. Empty for a
/// DDL statement [`statement_lock_set`] reads as one (`ALTER`, `DROP`,
/// `CREATE TABLE`, `CREATE INDEX`); a `CREATE TABLE … AS`'s query is read.
/// The same scan as the lock set, so the two cannot disagree on what a
/// statement names.
pub fn relation_references(sql: &str) -> Vec<RelationRef> {
    let (toks, spans) = tokens_spanned(sql);
    if ddl_targets(&toks).is_some() {
        return Vec::new();
    }
    scan(sql, &toks, &spans)
        .into_iter()
        .filter(|f| !f.function)
        .filter_map(|f| {
            let first = spans.get(f.start)?;
            let last = spans.get(f.next.checked_sub(1)?)?;
            let aliased = skip_alias(&toks, f.next) != f.next;
            Some(RelationRef { name: f.name, mode: f.mode, span: first.start..last.end, aliased, locking: f.locking })
        })
        .collect()
}

/// [`relation_references`] without the `ONLY` before a relation, which is told
/// too for a table that may have the name: for who asks what is not there.
pub(crate) fn relations_meant(sql: &str) -> Vec<RelationRef> {
    let mut all = relation_references(sql);
    all.retain(|r| r.name != "only" || !sql[r.span.clone()].eq_ignore_ascii_case("ONLY"));
    all
}

/// The tables the `MERGE`s of `sql` write, which [`relation_references`] does
/// not tell.
pub(crate) fn merge_targets(sql: &str) -> Vec<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"MERGE") {
        return Vec::new();
    }
    let (toks, spans) = tokens_spanned(sql);
    (0..toks.len())
        .filter(|&i| is_kw(&toks[i], "MERGE") && toks.get(i + 1).is_some_and(|t| is_kw(t, "INTO")))
        .filter_map(|i| match name_written(sql, &toks, &spans, name_begins(&toks, i + 2)) {
            Written::Whole(name, _) => Some(name),
            _ => relation_span_at(&toks, i + 2).map(|(name, _, _)| name),
        })
        .collect()
}

/// Every function a `FROM` or `JOIN` list calls as a row source (`FROM
/// f(1) AS x`, `JOIN g(a) ON …`), where it is written: the span runs from
/// its name to its `)`. Empty for DDL, as [`relation_references`] is.
pub fn function_references(sql: &str) -> Vec<RelationRef> {
    let (toks, spans) = tokens_spanned(sql);
    if ddl_targets(&toks).is_some() {
        return Vec::new();
    }
    scan(sql, &toks, &spans)
        .into_iter()
        .filter(|f| f.function)
        .filter_map(|f| {
            let first = spans.get(f.start)?;
            let last = spans.get(f.next.checked_sub(1)?)?;
            let aliased = skip_alias(&toks, f.next) != f.next;
            Some(RelationRef { name: f.name, mode: f.mode, span: first.start..last.end, aliased, locking: f.locking })
        })
        .collect()
}

/// The tokens of the query or write `toks[at]` stands in: what the innermost
/// parentheses around it that open one hold, or the whole statement.
pub(crate) fn query_around(toks: &[Tok<'_>], at: usize) -> std::ops::Range<usize> {
    let mut open: Vec<usize> = Vec::new();
    for (i, t) in toks.iter().enumerate().take(at) {
        match t {
            Tok::Punct('(') => open.push(i),
            Tok::Punct(')') => {
                open.pop();
            }
            _ => {}
        }
    }
    for &i in open.iter().rev() {
        let writes = |t: &Tok<'_>| ["INSERT", "UPDATE", "DELETE"].iter().any(|kw| is_kw(t, kw));
        if opens_a_query(toks.get(i + 1)) || toks.get(i + 1).is_some_and(writes) {
            let past = past_parens(toks, i);
            let end = if toks.get(past - 1) == Some(&Tok::Punct(')')) { past - 1 } else { past };
            return i + 1..end;
        }
    }
    0..toks.len()
}

/// The first token of `range` outside its own parentheses that `wanted`
/// takes.
pub(crate) fn find_at_depth(
    toks: &[Tok<'_>],
    range: std::ops::Range<usize>,
    wanted: impl Fn(usize) -> bool,
) -> Option<usize> {
    crate::core::cancel::text_read(range.len());
    let mut depth = 0usize;
    for i in range {
        match toks.get(i)? {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ if depth == 0 && wanted(i) => return Some(i),
            _ => {}
        }
    }
    None
}

/// Where the assignments of an INSERT's `ON CONFLICT … DO UPDATE SET` begin
/// in `sql`: `None` without the clause, `Some(None)` where no `SET` follows
/// its `DO UPDATE`.
pub(crate) fn do_update_set(sql: &str) -> Option<Option<usize>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"CONFLICT") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let at = find_at_depth(&toks, 0..toks.len(), |i| kw(i, "DO") && kw(i + 1, "UPDATE"))?;
    Some(if kw(at + 2, "SET") { spans.get(at + 2).map(|span| span.end) } else { None })
}

/// Whether a locking clause of the query `query` locks the rows of its
/// relation `label`: one with no `OF` list, or one that names it.
pub(crate) fn locks_relation(toks: &[Tok<'_>], query: &std::ops::Range<usize>, label: &str) -> bool {
    let mut from = query.start;
    let clause = |i: usize| {
        is_kw(&toks[i], "FOR")
            && toks.get(i + 1).is_some_and(|n| ["UPDATE", "SHARE", "NO", "KEY"].iter().any(|kw| is_kw(n, kw)))
    };
    while let Some(at) = find_at_depth(toks, from..query.end, clause) {
        let mut i = at + 1;
        while i < query.end && ["NO", "KEY", "UPDATE", "SHARE"].iter().any(|kw| is_kw(&toks[i], kw)) {
            i += 1;
        }
        if i >= query.end || !is_kw(&toks[i], "OF") {
            return true;
        }
        while i + 1 < query.end {
            i += 1;
            match &toks[i] {
                t if ["NOWAIT", "SKIP", "FOR"].iter().any(|kw| is_kw(t, kw)) => break,
                Tok::Word { text, quoted } if column_key(text, *quoted) == label => return true,
                _ => {}
            }
        }
        from = i.max(at + 1);
    }
    false
}

/// The name a relation's columns go by: its alias, or `name` itself.
/// `next` is the token just past its name.
pub(crate) fn label_of(toks: &[Tok<'_>], next: usize, name: &str) -> String {
    match alias_at(toks, next).and_then(|at| toks.get(at)) {
        Some(Tok::Word { text, quoted }) => column_key(text, *quoted),
        _ => name.to_string(),
    }
}

/// The relations whose rows a locking clause of `sql` locks, each with the
/// name its columns go by.
pub(crate) fn locked_relations(sql: &str) -> Vec<(String, String)> {
    let (toks, spans) = tokens_spanned(sql);
    if ddl_targets(&toks).is_some() {
        return Vec::new();
    }
    scan(sql, &toks, &spans)
        .into_iter()
        .filter(|f| f.locking && !f.function)
        .filter_map(|f| {
            let label = label_of(&toks, f.next, &f.name);
            locks_relation(&toks, &query_around(&toks, f.start), &label).then_some((f.name, label))
        })
        .collect()
}

/// Where the relations of `sql` stand whose rows a locking clause may lock
/// (the start of each [`RelationRef::span`]): those of its own query it
/// names, and those of a derived table in the `FROM` list of a query that
/// locks. What a condition, a select list or a `WITH` reads is not locked.
pub(crate) fn locked_starts(sql: &str) -> Vec<usize> {
    const PAST_FROM: [&str; 12] =
        ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];
    const BEFORE_A_VALUE: [&str; 13] =
        ["IN", "EXISTS", "ANY", "SOME", "MATERIALIZED", "ON", "WHERE", "AND", "OR", "NOT", "WHEN", "THEN", "ELSE"];
    let (toks, spans) = tokens_spanned(sql);
    if ddl_targets(&toks).is_some() {
        return Vec::new();
    }
    let clause = |i: usize| {
        is_kw(&toks[i], "FOR") && toks.get(i + 1).is_some_and(|n| ["UPDATE", "SHARE", "NO", "KEY"].iter().any(|kw| is_kw(n, kw)))
    };
    // Whether the query in the parentheses at `open` is a value, a condition's
    // or a `WITH` item, by what stands before it: no derived table. After the
    // `AS` of a `CREATE TABLE` its own clauses may follow it.
    let is_no_table = |open: usize| {
        let goes_on = || {
            toks.get(past_parens(&toks, open)).is_some_and(|t| ["FOR", "ORDER", "LIMIT", "OFFSET", "FETCH"].iter().any(|kw| is_kw(t, kw)))
        };
        toks[..open].last().is_some_and(|t| match t {
            Tok::Punct(c) => !matches!(c, ',' | ')'),
            t if is_kw(t, "AS") => !goes_on(),
            t => BEFORE_A_VALUE.iter().any(|kw| is_kw(t, kw)),
        })
    };
    let locks = |f: &Found| {
        let mut query = query_around(&toks, f.start);
        if locks_relation(&toks, &query, &label_of(&toks, f.next, &f.name)) {
            return true;
        }
        while let Some(mut open) = query.start.checked_sub(1) {
            // Parentheses around its own: `((SELECT …) FOR UPDATE)` locks what
            // the inner ones hold.
            while open > 0 && toks[open - 1] == Tok::Punct('(') {
                let rest = past_parens(&toks, open)..past_parens(&toks, open - 1).saturating_sub(1);
                if find_at_depth(&toks, rest, clause).is_some() {
                    return true;
                }
                open -= 1;
            }
            if is_no_table(open) {
                return false;
            }
            query = query_around(&toks, open);
            // (Without a list to look in, or with several, it is taken for one
            // that is read there.)
            let several = find_at_depth(&toks, query.clone(), |i| ["UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| is_kw(&toks[i], kw)));
            if several.is_none()
                && let Some(from) = find_at_depth(&toks, query.clone(), |i| is_kw(&toks[i], "FROM"))
            {
                let end = find_at_depth(&toks, from + 1..query.end, |i| PAST_FROM.iter().any(|kw| is_kw(&toks[i], kw)));
                // What a condition or a select list reads no clause further
                // out locks either.
                if !(from..end.unwrap_or(query.end)).contains(&f.start) {
                    return false;
                }
            }
            if find_at_depth(&toks, query.clone(), clause).is_some() {
                return true;
            }
        }
        false
    };
    scan(sql, &toks, &spans).iter().filter(|&f| f.locking && !f.function && locks(f)).filter_map(|f| spans.get(f.start).map(|s| s.start)).collect()
}

/// One item of a `WITH` clause: its name, the token that writes it, and the
/// tokens a reference to it can stand in.
#[derive(Debug)]
pub(crate) struct CteItem {
    pub name: String,
    pub name_at: usize,
    pub scopes: Vec<std::ops::Range<usize>>,
}

/// Every `WITH` item of a statement, at every depth, with PostgreSQL's
/// scope for each: the later items' bodies and the query the clause belongs
/// to, and every body, its own among them, under `RECURSIVE`.
pub(crate) fn cte_items(toks: &[Tok<'_>]) -> Vec<CteItem> {
    let mut out = Vec::new();
    for with in 0..toks.len() {
        if !is_kw(&toks[with], "WITH") {
            continue;
        }
        let mut at = with + 1;
        let recursive = toks.get(at).is_some_and(|t| is_kw(t, "RECURSIVE"));
        if recursive {
            at += 1;
        }
        // Each item's name and body.
        let mut items: Vec<(String, usize, std::ops::Range<usize>)> = Vec::new();
        while let Some(Tok::Word { text, quoted }) = toks.get(at) {
            let mut i = at + 1;
            if toks.get(i) == Some(&Tok::Punct('(')) {
                i = past_parens(toks, i);
            }
            if !toks.get(i).is_some_and(|t| is_kw(t, "AS")) {
                break;
            }
            i += 1;
            while toks.get(i).is_some_and(|t| is_kw(t, "NOT") || is_kw(t, "MATERIALIZED")) {
                i += 1;
            }
            if toks.get(i) != Some(&Tok::Punct('(')) {
                break;
            }
            let past = past_parens(toks, i);
            items.push((column_key(text, *quoted), at, i + 1..past));
            at = past;
            if toks.get(at) != Some(&Tok::Punct(',')) {
                break;
            }
            at += 1;
        }
        if items.is_empty() {
            continue;
        }
        // The query it belongs to: to the end of the parentheses around it.
        let mut depth = 0usize;
        let mut end = toks.len();
        for (i, t) in toks.iter().enumerate().skip(at) {
            match t {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') if depth == 0 => {
                    end = i;
                    break;
                }
                Tok::Punct(')') => depth -= 1,
                _ => {}
            }
        }
        for (n, (name, name_at, _)) in items.iter().enumerate() {
            let bodies = items.iter().enumerate().filter(|(m, _)| recursive || *m > n).map(|(_, (_, _, body))| body.clone());
            let scopes = bodies.chain(std::iter::once(at..end)).collect();
            out.push(CteItem { name: name.clone(), name_at: *name_at, scopes });
        }
    }
    out
}

/// The item of `items` that `name` written at token `at` reads: the
/// innermost one in scope there.
pub(crate) fn cte_at(items: &[CteItem], name: &str, at: usize) -> Option<usize> {
    items
        .iter()
        .enumerate()
        .filter(|(_, c)| c.name == name && c.scopes.iter().any(|s| s.contains(&at)))
        .max_by_key(|(_, c)| c.name_at)
        .map(|(i, _)| i)
}

/// `sql` without the locking clauses that lock nothing: those, naming no
/// relation, of a query that reads `WITH` items alone. PostgreSQL passes over
/// such an item, whose rows are no table's. `None` when there is none.
pub(crate) fn without_idle_locks(sql: &str) -> Option<String> {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    if !contains_ignore_ascii_case(sql, b"WITH") || !contains_ignore_ascii_case(sql, b"FOR") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let items = cte_items(&toks);
    if items.is_empty() {
        return None;
    }
    let is = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)));
    let found = scan(sql, &toks, &spans);
    let mut out = sql.to_string();
    for at in (0..toks.len()).rev().filter(|&at| is(at, &["FOR"]) && is(at + 1, &["UPDATE", "SHARE", "NO", "KEY"])) {
        let mut end = at + 1;
        while is(end, &["UPDATE", "SHARE", "NO", "KEY", "NOWAIT", "SKIP", "LOCKED"]) {
            end += 1;
        }
        let query = query_around(&toks, at);
        let own = |words: &[&str]| find_at_depth(&toks, query.start..at, |i| is(i, words));
        let (Some(select), Some(from)) = (own(&["SELECT"]), own(&["FROM"])) else { continue };
        // One whose rows are not the item's is refused, as over a table.
        if is(select + 1, &["DISTINCT"])
            || own(&["GROUP", "HAVING", "OVER"]).is_some()
            || select < from && crate::core::sql_scan::contains_aggregate_call(&sql[spans[select].start..spans[from].start])
        {
            continue;
        }
        if is(end, &["OF"]) || own(&["UNION", "INTERSECT", "EXCEPT"]).is_some() || is(from - 1, &["DISTINCT"]) {
            continue;
        }
        let list = from + 1..own(&["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]).unwrap_or(at);
        let mut read = found.iter().filter(|f| list.contains(&f.start)).peekable();
        let of_items = read.peek().is_some() && read.all(|f| !f.function && f.next == f.start + 1 && cte_at(&items, &f.name, f.start).is_some());
        // (What stands in parentheses there may be a derived table.)
        if of_items && !toks[list].contains(&Tok::Punct('(')) {
            out.replace_range(spans[at].start..spans[end - 1].end, "");
        }
    }
    (out.len() != sql.len()).then_some(out)
}

/// What keeps `sql` from being one whole piece of text, in PostgreSQL's
/// words: a parenthesis or bracket that closes nothing or stays open, a
/// string, quoted name or comment left open. Text put inside other text must
/// be whole, or it ends the parentheses around it and says something else
/// after them. Refused too is what [`tokens_spanned`] and the parsers after
/// it read apart, whose relations would be held to nothing: a space that is
/// not ASCII (part of a name to the one, trimmed off by the others) and a
/// `$` or a string written on to a number.
/// `spliced` also refuses a `;` and a line comment that runs to the end.
pub(crate) fn unclosed(sql: &str, spliced: bool) -> Option<String> {
    let b = sql.as_bytes();
    // Past the closing quote; `None` when there is none.
    let close = |i: usize, q: u8, escapes: bool| -> Option<usize> {
        let mut j = i + 1;
        while j < b.len() {
            if escapes && b[j] == b'\\' {
                j += 2;
            } else if b[j] != q {
                j += 1;
            } else if b.get(j + 1) == Some(&q) {
                j += 2;
            } else {
                return Some(j + 1);
            }
        }
        None
    };
    let near = |i: usize| sql.get(i..).unwrap_or("").chars().take(40).collect::<String>();
    // The closing characters still owed, the innermost last.
    let mut owed: Vec<u8> = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'\'' => match close(i, b'\'', crate::core::sql_scan::is_escape_string_quote(b, i)) {
                Some(end) => i = end,
                None => return Some(format!("unterminated quoted string at or near \"{}\"", near(i))),
            },
            b'"' => match close(i, b'"', false) {
                Some(end) => i = end,
                None => return Some(format!("unterminated quoted identifier at or near \"{}\"", near(i))),
            },
            b'-' if b.get(i + 1) == Some(&b'-') => match memchr::memchr2(b'\n', b'\r', &b[i..]) {
                Some(n) => i += n,
                None if spliced => return Some("syntax error at end of input: a comment is left open".to_string()),
                None => i = b.len(),
            },
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut open = 1usize;
                let from = i;
                i += 2;
                while open > 0 {
                    match b.get(i..i + 2) {
                        Some(b"/*") => {
                            open += 1;
                            i += 2;
                        }
                        Some(b"*/") => {
                            open -= 1;
                            i += 2;
                        }
                        Some(_) => i += 1,
                        None => return Some(format!("unterminated /* comment at or near \"{}\"", near(from))),
                    }
                }
            }
            b'$' => {
                let mut j = i + 1;
                while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_' || b[j] >= 0x80) {
                    j += 1;
                }
                let parameter = b[i + 1..j].first().is_some_and(u8::is_ascii_digit);
                if parameter && b.get(j) == Some(&b'$') {
                    return Some(format!("trailing junk after parameter at or near \"{}\"", near(i)));
                }
                if b.get(j) != Some(&b'$') {
                    // Only the `$`: what follows it is read as a word.
                    i += 1;
                    continue;
                }
                match memchr::memmem::find(&b[j + 1..], &b[i..=j]) {
                    Some(at) => i = j + 1 + at + (j + 1 - i),
                    None => return Some(format!("unterminated dollar-quoted string at or near \"{}\"", near(i))),
                }
            }
            b'(' => {
                owed.push(b')');
                i += 1;
            }
            b'[' => {
                owed.push(b']');
                i += 1;
            }
            c @ (b')' | b']') => {
                if owed.pop() != Some(c) {
                    return Some(format!("syntax error at or near \"{}\"", c as char));
                }
                i += 1;
            }
            b';' if spliced => return Some("syntax error at or near \";\"".to_string()),
            c if c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80 => {
                // A whole word or number, as `tokens_spanned` cuts them.
                let number = c.is_ascii_digit();
                let from = i;
                while let Some(ch) = sql.get(i..).and_then(|rest| rest.chars().next()) {
                    if !ch.is_ascii() && ch.is_whitespace() {
                        return Some(format!("syntax error at or near \"{}\"", near(from)));
                    }
                    let more = ch.is_ascii_alphanumeric()
                        || ch == '_'
                        || if number { ch == '.' } else { ch == '$' || !ch.is_ascii() };
                    if !more {
                        break;
                    }
                    i += ch.len_utf8();
                }
                if number && matches!(b.get(i), Some(b'$' | b'\'')) {
                    return Some(format!("trailing junk after numeric literal at or near \"{}\"", near(from)));
                }
            }
            _ => i += 1,
        }
    }
    (!owed.is_empty()).then(|| "syntax error at end of input".to_string())
}

/// An identifier a statement writes, outside its literals and comments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedWord {
    /// As written: a quoted identifier's text between its quotes (doubled
    /// quotes undone), an unquoted one as it stands.
    pub name: String,
    /// A `.` follows it: the qualifier of a column (`t.c`) or of a name.
    pub qualifier: bool,
    /// `AS` comes before it: an alias the statement gives something.
    pub alias: bool,
}

/// Every identifier `sql` writes, wherever it stands: a relation in any
/// clause (`FROM`, `INTO`, `COPY`, `TRUNCATE`, `LOCK`, `GRANT … ON`, DDL),
/// a column, a function or an alias. The same tokens as the lock set, so a
/// name inside a string literal, a dollar-quoted body or a comment is none.
/// What the catalogue guard reads (`privileges::catalog_refusal`): a scan
/// by clause would miss every clause it was not taught.
pub fn named_words(sql: &str) -> Vec<NamedWord> {
    let toks = tokens(sql);
    let mut out = Vec::new();
    for (i, tok) in toks.iter().enumerate() {
        let Tok::Word { text, quoted } = tok else { continue };
        let qualifier = matches!(toks.get(i + 1), Some(Tok::Punct('.')));
        let alias = i > 0
            && matches!(toks.get(i - 1), Some(Tok::Word { text: w, quoted: false }) if w.eq_ignore_ascii_case("AS"));
        out.push(NamedWord { name: word_text(text, *quoted), qualifier, alias });
    }
    out
}

/// Whether the `USING` at `at` is that of `CREATE TABLE t USING heap AS …`.
fn names_a_method(toks: &[Tok<'_>], at: usize) -> bool {
    let Some(table) = toks[..at].iter().rposition(|t| is_kw(t, "TABLE")).filter(|&table| table > 0) else { return false };
    ["CREATE", "TEMP", "TEMPORARY", "UNLOGGED"].iter().any(|kw| is_kw(&toks[table - 1], kw))
        && !toks[table..at].iter().any(|t| is_kw(t, "AS"))
}

/// Whether one of `wanted` is written in `sql` where a relation stands, and
/// not as a `WITH` item's name: after `FROM`, `JOIN`, `INTO`, `UPDATE`,
/// `TABLE` or `USING`, or behind a comma of such a list. Told by the words
/// before it alone, apart from [`relation_references`], to be held against
/// what that one read.
pub(crate) fn stands_as_a_relation(sql: &str, wanted: &[String]) -> bool {
    const ENDS: &[&str] = &[
        "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "SET", "SELECT", "RETURNING", "UNION",
        "INTERSECT", "EXCEPT",
    ];
    // One that begins no clause there is a name or an alias, after which a
    // list goes on (`FROM f(1) WITH ORDINALITY u, t`, `FROM a set, t`).
    let ends_at = |toks: &[Tok<'_>], i: usize| {
        (is_any(toks, i, ENDS) && begins_clause(toks, i))
            || begins_with_items(toks, i)
            || (is_any(toks, i, &["VALUES"])
                && toks.get(i + 1) == Some(&Tok::Punct('('))
                && (i == 0
                    || matches!(toks[i - 1], Tok::Punct('(' | ','))
                    || is_any(toks, i - 1, &["UNION", "INTERSECT", "EXCEPT", "ALL", "DISTINCT"])))
    };
    let toks = tokens(sql);
    let items = cte_items(&toks);
    // Of each open parenthesis or bracket: whether it holds a call's
    // arguments, and whether a comma in it is a relation list's.
    let mut depths: Vec<(bool, bool)> = vec![(false, false)];
    // A relation may stand here.
    let mut next = false;
    let mut i = 0;
    while i < toks.len() {
        // (A query among the arguments of a call is one all the same.)
        if let Some(depth) = depths.last_mut().filter(|d| d.0)
            && begins_an_argument_query(&toks, i)
        {
            depth.0 = false;
        }
        let (call, list) = depths.last().copied().unwrap_or_default();
        match &toks[i] {
            Tok::Punct('(') => {
                let call = !next
                    && !opens_a_query(toks.get(i + 1))
                    && i > 0
                    && matches!(&toks[i - 1], Tok::Word { .. })
                    && !NOT_A_CALL.iter().any(|kw| is_kw(&toks[i - 1], kw));
                // `FROM (a JOIN b ON …)`: `next` still holds inside it.
                depths.push((call, next));
            }
            // An array's elements, or a subscript.
            Tok::Punct('[') => {
                depths.push((call, false));
                next = false;
            }
            Tok::Punct(')' | ']') => {
                depths.pop();
                next = false;
            }
            Tok::Punct(',') => next = list,
            Tok::Word { text, quoted } => {
                let ends = ends_at(&toks, i);
                if next && !ends && !is_any(&toks, i, &["ONLY", "LATERAL"]) {
                    let (mut at, mut name) = (i, word_text(text, *quoted));
                    while let (Some(Tok::Punct('.')), Some(Tok::Word { text, quoted })) = (toks.get(at + 1), toks.get(at + 2)) {
                        at += 2;
                        name = word_text(text, *quoted);
                    }
                    if wanted.iter().any(|w| w.eq_ignore_ascii_case(&name))
                        && (at != i || cte_at(&items, &column_key(text, *quoted), i).is_none())
                    {
                        return true;
                    }
                    next = false;
                    i = at;
                } else if !next || ends {
                    let before = |words: &[&str]| i > 0 && is_any(&toks, i - 1, words);
                    let opens = !call
                        && !after_dot(&toks, i)
                        && (is_any(&toks, i, &["INTO", "JOIN", "TABLE"])
                            || (is_any(&toks, i, &["FROM"]) && !before(&["DISTINCT"]))
                            || (is_any(&toks, i, &["USING"]) && toks.get(i + 1) != Some(&Tok::Punct('(')))
                            || (is_any(&toks, i, &["UPDATE"]) && !before(&["FOR", "KEY", "DO"])));
                    let opens_list = opens && is_any(&toks, i, &["FROM", "USING"]);
                    next = opens;
                    if let Some(depth) = depths.last_mut()
                        && (ends || opens_list)
                    {
                        depth.1 = opens_list;
                    }
                }
            }
            _ => next = false,
        }
        i += 1;
    }
    false
}

/// What [`scan_noting`] notes beside the relations it finds.
#[derive(Default)]
struct Notes {
    /// Where a `FROM` stands that is a label, an alias or a name.
    labels: Vec<usize>,
    /// Where a relation's name is due, and the mode it is taken in.
    due: Vec<(usize, TableMode)>,
    /// A locking clause raised the mode of the reads.
    locking: bool,
}

/// The relations a statement that is not DDL names, by the names the parsers
/// read; see [`statement_lock_set`].
fn scan(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Vec<Found> {
    let mut notes = Notes::default();
    let mut found = scan_noting(toks, &mut notes);
    let mut added = false;
    for &(at, mode) in &notes.due {
        let start = name_begins(toks, at);
        let Written::Whole(name, next) = name_written(sql, toks, spans, start) else { continue };
        if constant_argument(sql, toks, spans, start, true) {
            continue;
        }
        if let Some(known) = found.iter_mut().find(|f| f.start == start && !f.function) {
            (known.name, known.next) = (name, next);
            continue;
        }
        let locking = notes.locking && mode == TableMode::AccessShare;
        let mode = if locking { TableMode::RowExclusive } else { mode };
        found.push(Found { name, mode, start, next, function: false, locking });
        added = true;
    }
    if added {
        found.sort_by_key(|f| f.start);
    }
    found
}

/// Whether a constant stands at `at` behind a comma among the arguments of a
/// call or the elements of an array: the next of those, and no relation of
/// the query before it (`f(1, SELECT v FROM t, 2)`). `certain`: where the
/// parentheses begin with that query it is not told from a relation of it
/// (`ARRAY(SELECT v FROM t, 2024)`), and is taken for one.
fn constant_argument(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], at: usize, certain: bool) -> bool {
    let value = if toks.get(at) == Some(&Tok::Punct('-')) { at + 1 } else { at };
    if toks.get(value) != Some(&Tok::Other) || at == 0 || toks[at - 1] != Tok::Punct(',') {
        return false;
    }
    if !matches!(toks.get(value + 1), Some(Tok::Punct(',' | ')' | ']'))) {
        return false;
    }
    // (`1st` is a name to the parsers.)
    let text = &sql[spans[value].clone()];
    if text.starts_with(|c: char| c.is_ascii_digit()) && text.replace('_', "").parse::<f64>().is_err() {
        return false;
    }
    let mut depth = 0usize;
    for i in (0..at).rev() {
        match toks[i] {
            Tok::Punct(')' | ']') => depth += 1,
            Tok::Punct('(' | '[') if depth > 0 => depth -= 1,
            Tok::Punct('[') => return true,
            Tok::Punct('(') => {
                let called = match i.checked_sub(1).map(|p| &toks[p]) {
                    Some(name @ Tok::Word { quoted, .. }) => *quoted || !NOT_A_CALL.iter().any(|kw| is_kw(name, kw)),
                    _ => false,
                };
                return called && !holds_inserted(toks, i) && (!certain || argument_before_a_query(toks, i, at));
            }
            _ => {}
        }
    }
    false
}

/// Whether a comma ends an argument in the parentheses opened at `open`
/// before any query begins among them, up to `end`.
fn argument_before_a_query(toks: &[Tok<'_>], open: usize, end: usize) -> bool {
    let mut depth = 0usize;
    for i in open + 1..end {
        match &toks[i] {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 => return true,
            t if depth == 0 && opens_a_query(Some(t)) && !after_dot(toks, i) => return false,
            _ => {}
        }
    }
    false
}

/// The first token of the name due at `at`, past `ONLY` and `LATERAL`.
fn name_begins(toks: &[Tok<'_>], mut at: usize) -> usize {
    while is_any(toks, at, &["ONLY", "LATERAL"]) && matches!(toks.get(at + 1), Some(Tok::Other | Tok::Punct('(' | '-'))) {
        at += 1;
    }
    name_at(toks, at).map_or(at, |(_, start, _, _)| start)
}

/// How a relation's name is written.
enum Written {
    /// As names are, each part a word: what the tokens say of it holds.
    Plain,
    /// With a digit first, or a `-`, `#` or `@` in it (`1st`, `a-b.t`), which
    /// the parsers read whole, up to the blank, comma or parenthesis after
    /// it: the name they read, and the token past it.
    Whole(String, usize),
    /// As no name is.
    Odd,
}

/// How the name whose first token is `start` is written.
fn name_written(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], start: usize) -> Written {
    // (A `[` is SQL Server's quoting: `sql_scan::tsql_bracket_name`.)
    if ends_item(toks, start) || matches!(toks[start], Tok::Punct('(' | '[')) {
        return Written::Plain;
    }
    let part = |c: u8| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$' | b'#' | b'@' | b'-') || c >= 0x80;
    let (b, begin) = (sql.as_bytes(), spans[start].start);
    let mut at = begin;
    // Each part, a quoted one or one of the bytes above, and a dot between
    // two.
    let (last, quoted) = loop {
        let from = at;
        let quoted = b.get(at) == Some(&b'"');
        if quoted {
            at = crate::core::sql_scan::quoted_end(b, at, b'"').max(at + 1).min(b.len());
        } else {
            while b.get(at).is_some_and(|c| part(*c)) && !b[at..].starts_with(b"--") {
                at += 1;
            }
        }
        if at == from || b[from] == b'$' {
            return Written::Odd;
        }
        if b.get(at) == Some(&b'.') {
            at += 1;
            continue;
        }
        break (from, quoted);
    };
    let ends = match b.get(at) {
        None | Some(b',' | b'(' | b')' | b';' | b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c) => true,
        // `"t"WHERE …`: the quote ends the name.
        Some(c) if b[at - 1] == b'"' => c.is_ascii_alphabetic() || *c == b'_',
        _ => b[at..].starts_with(b"--") || b[at..].starts_with(b"/*"),
    };
    let next = start + spans[start..].iter().take_while(|span| span.start < at).count();
    // (A blank before a dot: one parser reads what is before it, one what is
    // after it.)
    if !ends || toks.get(next) == Some(&Tok::Punct('.')) {
        return Written::Odd;
    }
    let words = toks[start..next].iter().enumerate().all(|(i, t)| match t {
        Tok::Word { .. } => i % 2 == 0,
        t => i % 2 == 1 && *t == Tok::Punct('.'),
    });
    if words {
        return Written::Plain;
    }
    // (A quoted one left open is without a last quote.)
    let name = if quoted { word_text(sql.get(last + 1..at - 1).unwrap_or(""), true) } else { sql[last..at].to_string() };
    Written::Whole(name, next)
}

/// The words a statement with relations in it begins with.
const QUERIES: &[&str] =
    &["SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "MERGE", "VALUES", "TABLE", "EXPLAIN", "DECLARE", "PREPARE", "CREATE"];

/// An item of a relation list written as a call (`FROM f(1)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Called {
    pub name: String,
    /// The name a routine called so is kept by.
    pub routine: String,
    /// The call as written, without its arguments (`public.f()`).
    pub head: String,
    /// The call as written, from the last part of its name to its `)`.
    pub text: String,
    /// An unquoted name with no qualifier, or that of the engine's own
    /// functions: what the readers of those take.
    pub plain: bool,
}

/// What the relation lists of a query or a write call. An error, PostgreSQL's
/// words, for one that names a relation as no name is written (`.t`, `a..t`,
/// `'a'.t`, `a . t`): the parsers would read a part of such a text as the
/// name, and not each of them the same part. Nothing of any other statement.
pub(crate) fn called_in_lists(sql: &str) -> Result<Vec<Called>, String> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};
    let sql = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if !sql.starts_with('(') && !QUERIES.iter().chain(&["COPY"]).any(|verb| starts_with_keyword(sql, verb)) {
        return Ok(Vec::new());
    }
    // The rows of a long INSERT name nothing.
    let long_insert = sql.len() > 4096 && starts_with_keyword(sql, "INSERT");
    let sql = match sql.find('(') {
        Some(open) if long_insert && is_single_target_write(sql) && !contains_ignore_ascii_case(sql, b"table") => &sql[..open],
        _ => sql,
    };
    let (toks, spans) = tokens_spanned(sql);
    let of_a_query = match toks.first() {
        Some(t) if is_kw(t, "COPY") => toks.get(1) == Some(&Tok::Punct('(')),
        Some(t) if is_kw(t, "CREATE") => is_create_table_as(&toks),
        _ => true,
    };
    if !of_a_query {
        return Ok(Vec::new());
    }
    let mut notes = Notes::default();
    let found = scan_noting(&toks, &mut notes);
    let odd = notes
        .due
        .iter()
        .map(|&(at, _)| name_begins(&toks, at))
        .find(|&start| matches!(name_written(sql, &toks, &spans, start), Written::Odd) && !constant_argument(sql, &toks, &spans, start, false));
    if let Some(start) = odd {
        let near: String = sql[spans[start].start..].chars().take_while(|c| !c.is_whitespace()).take(40).collect();
        return Err(format!("syntax error at or near \"{near}\""));
    }
    Ok(found.into_iter().filter(|f| f.function).map(|f| called(sql, &toks, &spans, f)).collect())
}

/// `f`, which is written as a call.
fn called(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], f: Found) -> Called {
    let mut last = f.start;
    while toks.get(last + 1) == Some(&Tok::Punct('.')) && matches!(toks.get(last + 2), Some(Tok::Word { .. })) {
        last += 2;
    }
    let quoted = matches!(toks[last], Tok::Word { quoted: true, .. });
    let plain = !quoted && (last == f.start || (last == f.start + 2 && is_kw(&toks[f.start], "PG_CATALOG")));
    let name_text = &sql[spans[f.start].start..spans[last].end];
    let open = spans.get(last + 1).map_or(spans[last].end, |span| span.start);
    let blank = sql[spans[last].end..open].bytes().all(|c| c.is_ascii_whitespace());
    let end = f.next.checked_sub(1).and_then(|i| spans.get(i)).map_or(sql.len(), |span| span.end);
    Called {
        // (With a comment before its parenthesis it is no call to the rest.)
        head: if blank { format!("{name_text}()") } else { name_text.to_string() },
        text: sql.get(spans[last].start..end).unwrap_or_default().to_string(),
        plain,
        routine: if quoted { f.name.clone() } else { f.name.to_ascii_lowercase() },
        name: f.name,
    }
}

/// [`scan`] by the tokens alone, noting in `notes` what else is needed of it.
fn scan_noting(toks: &[Tok<'_>], notes: &mut Notes) -> Vec<Found> {
    let mut out: Vec<Found> = Vec::new();
    // The top level, and a level per open paren above it (allocated only
    // once a statement has one, as most single-table statements do not).
    let mut top = Depth::opened(false);
    let mut depths: Vec<Depth> = Vec::new();
    macro_rules! depth {
        () => {
            depths.last_mut().unwrap_or(&mut top)
        };
    }
    // The `(` a relation list stopped at: an item of that list (a subquery,
    // a function, a parenthesised join), not an expression's paren.
    let mut item_paren: Option<usize> = None;
    // A `MERGE INTO` was read: its `USING` may open with a parenthesis.
    let mut merges = false;
    let mut i = 0;
    while i < toks.len() {
        let t = &toks[i];
        let prev = i.checked_sub(1).map(|p| &toks[p]);
        match t {
            Tok::Punct('(') => {
                let arguments = match prev {
                    Some(prev @ Tok::Word { quoted, .. }) => *quoted || !NOT_A_CALL.iter().any(|kw| is_kw(prev, kw)),
                    _ => false,
                };
                let query = opens_a_query(toks.get(i + 1)) || toks.get(i + 1) == Some(&Tok::Punct('('));
                let arguments = arguments && !(query && holds_inserted(toks, i));
                let call = arguments
                    && !opens_a_query(toks.get(i + 1))
                    && !is_any(toks, i + 1, &["INSERT", "UPDATE", "DELETE", "MERGE"])
                    && matches!(prev, Some(Tok::Word { quoted: false, .. }));
                let outer = depth!().list;
                depths.push(Depth { arguments, ..Depth::opened(call) });
                i += 1;
                // (After a name, quoted too, they are its arguments or its
                // columns, not a list.)
                if item_paren.take() == Some(i - 1) && !arguments {
                    let mode = outer.unwrap_or(TableMode::AccessShare);
                    // `FROM (a JOIN b ON …)`: a parenthesised join is a
                    // relation list of its own; `((…))` nests one.
                    if toks.get(i) == Some(&Tok::Punct('(')) {
                        depth!().list = Some(mode);
                        item_paren = Some(i);
                    } else if !opens_a_query(toks.get(i)) {
                        depth!().list = Some(mode);
                        i = list_from(toks, i, mode, &mut out, &mut item_paren, &mut notes.due);
                    }
                }
                continue;
            }
            Tok::Punct(')') => {
                // (With any bracket left open in it.)
                while depths.pop().is_some_and(|d| d.bracket) {}
                i += 1;
                continue;
            }
            Tok::Punct('[') => {
                let (labels, arguments) = (depth!().labels, depth!().arguments);
                depths.push(Depth { labels, arguments, bracket: true, ..Depth::opened(false) });
                i += 1;
                continue;
            }
            Tok::Punct(']') => {
                if let Some(inner) = depths.pop_if(|d| d.bracket)
                    && inner.list.is_some()
                {
                    // A list opened in it goes on past it, among the
                    // arguments of a call too.
                    let depth = depth!();
                    (depth.call, depth.list) = (false, inner.list);
                }
                i += 1;
                continue;
            }
            Tok::Punct(',') => {
                let depth = depth!();
                if depth.arguments && begins_an_argument_query(toks, i + 1) {
                    i += 1;
                    continue;
                }
                if let (false, Some(mode)) = (depth.call, depth.list) {
                    i = list_from(toks, i + 1, mode, &mut out, &mut item_paren, &mut notes.due);
                    continue;
                }
                i += 1;
                continue;
            }
            Tok::Word { quoted: false, .. } if !after_dot(toks, i) => {}
            _ => {
                i += 1;
                continue;
            }
        }
        // From the first word of a query on, a call's parentheses hold one,
        // which the next begins anew.
        let in_argument = depth!().arguments && begins_an_argument_query(toks, i);
        if in_argument {
            let depth = depth!();
            (depth.call, depth.labels) = (false, false);
            // (Of the other words, each may be a name or an alias in a list,
            // which then goes on: a name too many costs nothing, and one too
            // few is held to nothing.)
            if is_any(toks, i, &["SELECT", "WITH"]) {
                depth.list = None;
            }
        }
        let in_call = depth!().call;
        if depth!().list.is_some() && ends_list(toks, i, depth!().writes) {
            depth!().list = None;
        }
        // The word after `AS` in a select list is a label, and in a relation
        // list an alias, whatever word it is. (A `FROM` says itself which it
        // is.)
        if is_kw(t, "AS") && !in_call && matches!(toks.get(i + 1), Some(Tok::Word { .. })) && !is_any(toks, i + 1, &["FROM"]) {
            let depth = depth!();
            if depth.labels || (depth.list.is_some() && joins_nothing(toks, i + 1)) {
                i += 2;
                continue;
            }
        }
        if is_any(toks, i, &["UNION", "INTERSECT", "EXCEPT"]) && begins_clause(toks, i) {
            let depth = depth!();
            depth.labels = false;
            // `ARRAY((SELECT …) UNION SELECT …)`: a query's branches, not
            // the arguments of a call.
            depth.call = false;
        }
        if is_kw(t, "SELECT") && !in_call && depth!().list.is_none() {
            depth!().labels = true;
        }
        if is_kw(t, "RETURNING") && depth!().writes && depth!().list.is_none() {
            depth!().labels = true;
        }
        if is_any(toks, i, &["INSERT", "UPDATE", "DELETE", "MERGE"]) && !depth!().labels && depth!().list.is_none() {
            depth!().writes = true;
            merges |= is_kw(t, "MERGE");
        }
        if is_kw(t, "FROM") && !in_call {
            // One before what is no word opens a list all the same: the
            // parsers read a name there (`FROM 1st`).
            let of_a_query = !depths.is_empty() || toks[0] == Tok::Punct('(') || is_any(toks, 0, QUERIES);
            let opens = from_opens(toks, i)
                || (of_a_query
                    && matches!(toks.get(i + 1), Some(Tok::Other | Tok::Punct(_)))
                    && !ends_item(toks, i + 1)
                    && !after_dot(toks, i)
                    && !compares(toks, i));
            if opens {
                // (`SELECT v delete FROM t`: a label, and a read.)
                let mode = if prev.is_some_and(|p| is_kw(p, "DELETE")) && !depth!().labels && depth!().list.is_none() {
                    TableMode::RowExclusive
                } else {
                    TableMode::AccessShare
                };
                depth!().labels = false;
                depth!().list = Some(mode);
                i = list_from(toks, i + 1, mode, &mut out, &mut item_paren, &mut notes.due);
                continue;
            }
            if (depth!().labels || depth!().list.is_some() || depth!().bracket) && !prev.is_some_and(|p| is_kw(p, "DISTINCT")) {
                notes.labels.push(i);
            }
        }
        // `DELETE FROM t USING …`: the one USING that follows the write
        // target's own list (still open, ROW EXCLUSIVE), so its first item
        // may be a subquery; a join's `USING (id)` names columns.
        let takes_any = merges || depth!().list == Some(TableMode::RowExclusive);
        let using = match toks.get(i + 1) {
            Some(Tok::Punct('(')) => takes_any,
            // A name; a reserved word only where a list is due for certain.
            Some(t @ Tok::Word { quoted, .. }) => *quoted || !reserved(t) || takes_any || is_kw(t, "ONLY"),
            Some(Tok::Other | Tok::Punct(_)) => takes_any && !ends_item(toks, i + 1),
            _ => false,
        };
        if is_kw(t, "USING") && !in_call && using && !depth!().labels && !names_a_method(toks, i) {
            merges = false;
            depth!().list = Some(TableMode::AccessShare);
            i = list_from(toks, i + 1, TableMode::AccessShare, &mut out, &mut item_paren, &mut notes.due);
            continue;
        }
        if is_kw(t, "JOIN") && !in_call && !depth!().labels {
            // `JOIN (…)`, `JOIN LATERAL (…)`: an item, as in a list.
            let mut at = i + 1;
            while is_any(toks, at, &["LATERAL", "ONLY"]) && toks.get(at + 1) == Some(&Tok::Punct('(')) {
                at += 1;
            }
            if toks.get(at) == Some(&Tok::Punct('(')) {
                item_paren = Some(at);
                i = at;
                continue;
            }
            notes.due.push((i + 1, TableMode::AccessShare));
            if let Some((name, start, next, reserved)) = name_at(toks, i + 1) {
                if toks.get(next) == Some(&Tok::Punct('(')) && !reserved {
                    // `JOIN f(x)`: a function, not a relation.
                    out.push(Found { name, mode: TableMode::AccessShare, start, next: past_parens(toks, next), function: true, locking: false });
                    item_paren = Some(next);
                    i = next;
                    continue;
                }
                found(toks, i + 1, (name, start, next), TableMode::AccessShare, &mut out);
                // A reserved word may yet be the clause it is the name of.
                i = if reserved { start } else { skip_alias(toks, next) };
                continue;
            }
        }
        if is_kw(t, "INTO") && prev.is_some_and(|p| is_kw(p, "INSERT")) {
            notes.due.push((i + 1, TableMode::RowExclusive));
            if let Some((name, start, next, reserved)) = name_at(toks, i + 1) {
                found(toks, i + 1, (name, start, next), TableMode::RowExclusive, &mut out);
                i = if reserved { start } else { next };
                continue;
            }
        }
        if is_kw(t, "UPDATE")
            && !prev.is_some_and(|p| is_kw(p, "FOR") || is_kw(p, "KEY") || is_kw(p, "DO") || is_kw(p, "ON"))
        {
            // `UPDATE order SET …`, where the statement begins: elsewhere
            // (`THEN UPDATE SET`) a reserved word is no name.
            let begins = !depth!().labels && prev.is_none_or(|p| {
                matches!(p, Tok::Punct('(' | ')')) || ["EXPLAIN", "ANALYZE", "VERBOSE", "AS"].iter().any(|kw| is_kw(p, kw))
            });
            if begins {
                notes.due.push((i + 1, TableMode::RowExclusive));
            }
            let named = name_at(toks, i + 1).filter(|(_, start, next, reserved)| {
                !reserved || (begins && (!is_kw(&toks[*start], "SET") || is_any(toks, *next, &["SET", "AS"])))
            });
            if let Some((name, start, next, reserved)) = named {
                found(toks, i + 1, (name, start, next), TableMode::RowExclusive, &mut out);
                i = if reserved { start } else { next };
                continue;
            }
        }
        // `TABLE t`, the query that reads all of `t`.
        if is_kw(t, "TABLE") && !in_call && !depth!().labels && (in_argument || table_is_a_query(toks, i)) {
            // In a list still open the parsers may read either: a query, or
            // a relation of that name and its alias.
            if in_argument && depth!().list.is_some() && prev == Some(&Tok::Punct(',')) {
                out.push(Found { name: "table".to_string(), mode: TableMode::AccessShare, start: i, next: i + 1, function: false, locking: false });
            }
            notes.due.push((i + 1, TableMode::AccessShare));
            if let Some((name, start, next, reserved)) = name_at(toks, i + 1) {
                if toks.get(next) == Some(&Tok::Punct('(')) && !reserved {
                    // `TABLE f(x)`, read as `SELECT * FROM f(x)` is.
                    out.push(Found { name, mode: TableMode::AccessShare, start, next: past_parens(toks, next), function: true, locking: false });
                    i = next;
                    continue;
                }
                found(toks, i + 1, (name, start, next), TableMode::AccessShare, &mut out);
                i = if reserved { start } else { next };
                continue;
            }
        }
        if is_kw(t, "FOR") && is_any(toks, i + 1, &["UPDATE", "SHARE", "NO", "KEY"]) {
            notes.locking = true;
        }
        i += 1;
    }
    if notes.locking {
        for found in out.iter_mut() {
            if found.mode == TableMode::AccessShare {
                found.mode = TableMode::RowExclusive;
                found.locking = true;
            }
        }
    }
    out
}

/// Whether the `TABLE` at `i` begins a query (`TABLE t`), and is not the word
/// for what a statement acts on (`CREATE TABLE`, `LOCK TABLE`).
fn table_is_a_query(toks: &[Tok<'_>], i: usize) -> bool {
    const BEFORE: &[&str] = &[
        "AS", "UNION", "INTERSECT", "EXCEPT", "ALL", "DISTINCT", "EXPLAIN", "VERBOSE", "FOR", "QUERY",
    ];
    match i.checked_sub(1).map(|p| &toks[p]) {
        None | Some(Tok::Punct('(' | ')')) => true,
        // `EXPLAIN ANALYZE TABLE t`; `ANALYZE TABLE t` is MySQL's ANALYZE.
        Some(p) if is_kw(p, "ANALYZE") => i > 1,
        Some(p) if BEFORE.iter().any(|kw| is_kw(p, kw)) => true,
        // `INSERT INTO t TABLE u`.
        Some(_) => is_any(toks, 0, &["INSERT", "WITH", "EXPLAIN"]) && !is_any(toks, i - 1, &["INTO"]),
    }
}

/// Adds the relation written at `at`, whose name [`name_at`] read.
fn found(toks: &[Tok<'_>], at: usize, (name, start, next): (String, usize, usize), mode: TableMode, out: &mut Vec<Found>) {
    out.push(Found { name, mode, start, next, function: false, locking: false });
    // `FROM ONLY t` where a table is named `only`: it is what the parsers
    // read.
    if at < start && is_any(toks, at, &["ONLY"]) {
        out.push(Found { name: "only".to_string(), mode, start: at, next: at + 1, function: false, locking: false });
    }
}

/// `sql` with each `FROM` that is a label, an alias or a name in quotes
/// (`SELECT 1 AS "from", a FROM t`), for the parsers that look for the word;
/// `None` when it has none.
pub(crate) fn quoted_from_labels(sql: &str) -> Option<String> {
    // Told by the text around each: all but a few statements stop here.
    let b = sql.as_bytes();
    let part_of_name = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
    let odd = memchr::memchr2_iter(b'f', b'F', b).any(|at| {
        let from = |at: usize| {
            b.get(at..at + 4).is_some_and(|w| w.eq_ignore_ascii_case(b"from"))
                && (at == 0 || !part_of_name(b[at - 1]))
                && b.get(at + 4).is_none_or(|c| !part_of_name(*c))
        };
        if !from(at) {
            return false;
        }
        let after = at + 4 + b[at + 4..].iter().take_while(|c| c.is_ascii_whitespace()).count();
        let before = b[..at].trim_ascii_end();
        from(after)
            || matches!(b.get(after), Some(b',' | b'/' | b'-'))
            || before.len() >= 2 && before[before.len() - 2..].eq_ignore_ascii_case(b"as")
    });
    if !odd {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    if ddl_targets(&toks).is_some() {
        return None;
    }
    let mut notes = Notes::default();
    scan_noting(&toks, &mut notes);
    let mut labels = notes.labels;
    // One that ends its list without an `AS` or a `FROM` before it is a
    // statement cut short, not a label.
    labels.retain(|&at| match toks.get(at + 1) {
        None | Some(Tok::Punct(')' | ';')) => at > 0 && is_any(&toks, at - 1, &["AS", "FROM"]),
        Some(Tok::Punct(',')) => true,
        _ => is_any(&toks, at + 1, &["FROM"]) || is_any(&toks, at + 1, AFTER_LABELS),
    });
    if labels.is_empty() {
        return None;
    }
    let mut out = sql.to_string();
    for &at in labels.iter().rev() {
        out.replace_range(spans[at].clone(), "\"from\"");
    }
    Some(out)
}

/// [`relation_list`] from `i`, noting the `(` it stopped at as an item of
/// the list (see `item_paren` in [`statement_lock_set`]).
fn list_from(
    toks: &[Tok<'_>],
    i: usize,
    mode: TableMode,
    out: &mut Vec<Found>,
    item_paren: &mut Option<usize>,
    due: &mut Vec<(usize, TableMode)>,
) -> usize {
    let end = relation_list(toks, i, mode, out, due);
    // (Those after `u AS`, of a window list left in the text, hold no list.)
    if toks.get(end) == Some(&Tok::Punct('(')) && !(end > i && is_any(toks, end - 1, &["AS"])) {
        *item_paren = Some(end);
    }
    end
}

/// A `FROM`/`USING` list starting at `i`: relations separated by commas,
/// each with an optional alias. A parenthesised item (a subquery, a
/// function's arguments, a parenthesised join) is left for the main scan,
/// which sees the paren next and resumes the list at the comma after it.
/// Returns where the list stops. `due` takes where each item's name stands.
fn relation_list(
    toks: &[Tok<'_>],
    mut i: usize,
    mode: TableMode,
    out: &mut Vec<Found>,
    due: &mut Vec<(usize, TableMode)>,
) -> usize {
    loop {
        while is_any(toks, i, &["LATERAL", "ONLY"]) && toks.get(i + 1) == Some(&Tok::Punct('(')) {
            i += 1;
        }
        if toks.get(i) == Some(&Tok::Punct('(')) {
            return i;
        }
        due.push((i, mode));
        let Some((name, start, next, reserved)) = name_at(toks, i) else {
            return i;
        };
        if reserved {
            // The main scan goes on at the word, which may yet be the clause
            // it is the name of.
            found(toks, i, (name, start, next), mode, out);
            return start;
        }
        // `FROM f(x)`: a set-returning function, not a relation.
        if toks.get(next) == Some(&Tok::Punct('(')) {
            out.push(Found { name, mode, start, next: past_parens(toks, next), function: true, locking: false });
            return next;
        }
        found(toks, i, (name, start, next), mode, out);
        i = skip_alias(toks, next);
        if toks.get(i) == Some(&Tok::Punct(',')) {
            // `f(SELECT v FROM t, TABLE u)`: the main scan, which goes on at
            // the comma, knows whether a call's next argument may begin there.
            if is_any(toks, i + 1, &["TABLE"])
                && matches!(toks.get(i + 2), Some(Tok::Word { .. } | Tok::Other))
                && !follows_relation(toks, i + 2)
            {
                return i;
            }
            i += 1;
            continue;
        }
        return i;
    }
}

/// The tables an `ALTER TABLE`, `DROP TABLE`, `CREATE INDEX` or `TRUNCATE`
/// changes; none for any other statement.
#[cfg(feature = "sharding")]
pub(crate) fn changed_tables(sql: &str) -> Vec<String> {
    if let Some(truncate) = super::truncate::parse(sql) {
        return truncate.map(|t| t.tables).unwrap_or_default();
    }
    let (toks, _) = tokens_spanned(sql);
    ddl_targets(&toks).unwrap_or_default().into_iter().map(|(name, _)| name).collect()
}

/// The ACCESS EXCLUSIVE targets of a DDL statement, or `None` if `toks` is
/// not one of the DDL forms this reads.
fn ddl_targets(toks: &[Tok<'_>]) -> Option<Vec<(String, TableMode)>> {
    let ae = TableMode::AccessExclusive;
    let first = toks.first()?;
    let skip_if_exists = |mut i: usize| {
        if toks.get(i).is_some_and(|t| is_kw(t, "IF")) && toks.get(i + 1).is_some_and(|t| is_kw(t, "EXISTS")) {
            i += 2;
        }
        i
    };
    if is_kw(first, "ALTER") && toks.get(1).is_some_and(|t| is_kw(t, "TABLE")) {
        let i = skip_if_exists(2);
        return Some(name_at(toks, i).map(|(n, ..)| vec![(n, ae)]).unwrap_or_default());
    }
    if is_kw(first, "DROP") && toks.get(1).is_some_and(|t| is_kw(t, "TABLE")) {
        let mut i = skip_if_exists(2);
        let mut names = Vec::new();
        while let Some((name, _, next, _)) = name_at(toks, i) {
            names.push((name, ae));
            if toks.get(next) == Some(&Tok::Punct(',')) {
                i = next + 1;
            } else {
                break;
            }
        }
        return Some(names);
    }
    if is_kw(first, "CREATE") {
        let mut i = 1;
        if toks.get(i).is_some_and(|t| is_kw(t, "UNIQUE")) {
            i += 1;
        }
        if toks.get(i).is_some_and(|t| is_kw(t, "INDEX")) {
            // `… ON [ONLY] t`: the first top-level ON.
            let on = toks.iter().position(|t| is_kw(t, "ON"))?;
            return Some(name_at(toks, on + 1).map(|(n, ..)| vec![(n, ae)]).unwrap_or_default());
        }
        // `CREATE TABLE n AS SELECT … FROM t` reads t: the main scan finds
        // it (ACCESS SHARE). B4's CREATE arm locks n itself.
        if is_create_table_as(toks) {
            return None;
        }
        // CREATE TABLE and the rest name no existing table to lock here (the
        // CREATE arm locks its name and its FK parents, finding L11).
        return Some(Vec::new());
    }
    None
}

/// `CREATE … TABLE … AS <query>`: an `AS` outside every parenthesis (a
/// generated column's `AS (…)` is inside the column list) followed by a
/// query.
fn is_create_table_as(toks: &[Tok<'_>]) -> bool {
    create_table_as(toks).is_some()
}

/// Where the query of a `CREATE … TABLE … AS <query>` begins.
fn create_table_as(toks: &[Tok<'_>]) -> Option<usize> {
    let mut depth = 0usize;
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ if depth == 0 && is_kw(t, "AS") => {
                let query = is_any(toks, i + 1, &["SELECT", "WITH", "VALUES", "TABLE"]) || toks.get(i + 1) == Some(&Tok::Punct('('));
                return query.then_some(i + 1);
            }
            _ => {}
        }
    }
    None
}

/// Whether `sql` declares or changes what holds expressions of its own: a
/// `CREATE` or an `ALTER` of a table, an index or a domain.
pub(crate) fn is_declaration(sql: &str) -> bool {
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    ["CREATE", "ALTER"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(head, verb))
        && declared_kind(&tokens(head)).is_some()
}

/// The token that says what a declaration declares; `None` for what is none.
fn declared_kind(toks: &[Tok<'_>]) -> Option<usize> {
    const HOLDS: &[&str] = &["TABLE", "INDEX", "DOMAIN"];
    const OTHERS: &[&str] = &[
        "VIEW", "FUNCTION", "PROCEDURE", "ROUTINE", "AGGREGATE", "TRIGGER", "POLICY", "RULE", "TYPE", "SEQUENCE", "PUBLICATION",
        "SUBSCRIPTION", "ROLE", "USER", "GROUP", "DATABASE", "SCHEMA", "EXTENSION",
    ];
    if !is_any(toks, 0, &["CREATE", "ALTER"]) {
        return None;
    }
    let kind = (1..toks.len().min(8)).find(|&i| is_any(toks, i, HOLDS) || is_any(toks, i, OTHERS))?;
    is_any(toks, kind, HOLDS).then_some(kind)
}

/// The queries a declaration ([`is_declaration`]) holds in its expressions,
/// as [`ddl_queries`] reads them of any DDL.
pub(crate) fn declared_queries(sql: &str) -> (Vec<String>, bool) {
    ddl_queries(sql)
}

/// Whether the DDL `sql` is a table's or an index's, a `TRUNCATE` among them:
/// what is done to a partitioned or a settling table by statements of its own.
/// (Not a view's, a routine's or a policy's, whose queries run later.)
pub(crate) fn is_table_ddl(sql: &str) -> bool {
    const BEFORE: &[&str] = &["TEMP", "TEMPORARY", "GLOBAL", "LOCAL", "UNLOGGED", "UNIQUE", "ANALYTICS", "SETTLING"];
    let sql = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if crate::core::sql_scan::starts_with_keyword(sql, "TRUNCATE") {
        return true;
    }
    if !["CREATE", "ALTER", "DROP"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(sql, verb)) {
        return false;
    }
    let toks = tokens_spanned(sql).0;
    (1..toks.len()).find(|&i| !is_any(&toks, i, BEFORE)).is_some_and(|i| is_any(&toks, i, &["TABLE", "INDEX"]))
}

/// The queries the DDL `sql`, or a `TRUNCATE`, holds in parentheses, each as
/// it stands between them, or the one query of a `CREATE TABLE … AS`, for
/// which the second of the answer is true. None for a statement that is no
/// DDL.
pub(crate) fn ddl_queries(sql: &str) -> (Vec<String>, bool) {
    let sql = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if !["CREATE", "ALTER", "DROP", "TRUNCATE"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(sql, verb)) {
        return (Vec::new(), false);
    }
    let (toks, spans) = tokens_spanned(sql);
    // (Of a table alone: what follows a domain's `AS` is its type.)
    let of_a_table = is_any(&toks, 0, &["CREATE"]) && declared_kind(&toks).is_some_and(|kind| is_any(&toks, kind, &["TABLE"]));
    if of_a_table && let Some(at) = create_table_as(&toks) {
        return (vec![sql[spans[at].start..].to_string()], true);
    }
    (queries_between(sql, &toks, &spans), false)
}

/// Whether a query's first branch stands in parentheses at `i`, the rest of
/// the query after them (`(SELECT …) UNION SELECT …`, `(SELECT …) LIMIT 1`).
fn opens_a_branch(toks: &[Tok<'_>], i: usize) -> bool {
    let inner = toks[i..].iter().take_while(|t| **t == Tok::Punct('(')).count();
    inner > 0
        && opens_a_query(toks.get(i + inner))
        && is_any(toks, past_parens(toks, i), &["UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"])
}

/// The outermost queries `text` holds in parentheses, each as it stands
/// between them.
pub(crate) fn queries_in(text: &str) -> Vec<String> {
    let (toks, spans) = tokens_spanned(text);
    queries_between(text, &toks, &spans)
}

/// Where in `sql` the queries are that [`queries_in`] reads.
pub(crate) fn query_spans(sql: &str) -> Vec<std::ops::Range<usize>> {
    let (toks, spans) = tokens_spanned(sql);
    spans_between(sql, &toks, &spans)
}

fn queries_between(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Vec<String> {
    spans_between(sql, toks, spans).into_iter().map(|query| sql[query].to_string()).collect()
}

fn spans_between(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Vec<std::ops::Range<usize>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        // (`values` is a column's name as well, until a row follows it.)
        let a_column = is_any(toks, i + 1, &["VALUES"]) && toks.get(i + 2) != Some(&Tok::Punct('('));
        let queries = toks[i] == Tok::Punct('(') && ((opens_a_query(toks.get(i + 1)) && !a_column) || opens_a_branch(toks, i + 1));
        if !queries {
            i += 1;
            continue;
        }
        let past = past_parens(toks, i);
        let end = if toks[past - 1] == Tok::Punct(')') { spans[past - 1].start } else { sql.len() };
        out.push(spans[i + 1].start..end);
        i = past;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_locking_clause_over_with_items_alone_locks_nothing() {
        for (sql, left) in [
            ("with q as (select 1 as id) select * from q for update", Some("with q as (select 1 as id) select * from q ")),
            ("with q as (select id from a for share) select * from q x order by id for update skip locked", Some("with q as (select id from a for share) select * from q x order by id ")),
            ("with q as (select 1 as id) select * from q, a for update", None),
            ("with q as (select 1 as id) select * from q join (select id from a) d on true for update", None),
            ("with q as (select 1 as id) select * from s.q for update", None),
            ("with q as (select id from q) select id from a for update", None),
            ("with q as (select 1 as id) select count(*) from q for update", None),
            ("with q as (select 1 as id) select distinct id from q for update", None),
            ("with q as (select 1 as id) select id from q group by id for update", None),
        ] {
            assert_eq!(without_idle_locks(sql).as_deref(), left, "{sql}");
        }
    }

    /// Each as PostgreSQL 18 asks UPDATE for it (a `WITH` item's name is told
    /// too, which is no table's), in the order they are written.
    #[test]
    fn whose_rows_a_locking_clause_locks() {
        for (sql, locked) in [
            ("select a.id from a, b for update of a", &["a"][..]),
            ("select a.id from a, b for update", &["a", "b"]),
            ("select x.id from a x join b y on x.id = y.id for no key update of y", &["b"]),
            ("select id from a where id in (select id from b) for update", &["a"]),
            ("select id, (select max(v) from b) from a for update", &["a"]),
            ("select * from (select id from a for update) q, b where b.id = q.id", &["a"]),
            ("select q.id from (select id from b) q for update", &["b"]),
            ("select q.id from (select id from a where id in (select id from b)) q for update", &["a"]),
            ("select q.id from (select id, (select max(v) from b) from a) q for update", &["a"]),
            ("select q.id from (select a.id from a join c on a.id in (select id from b)) q for update", &["a", "c"]),
            ("select q.id from (select a.id from (a join (select id from b) d on true)) q for update", &["a", "b"]),
            ("select q.id from (select id from (select id from b) d) q for update", &["b"]),
            ("select q.id from (with d as (select id from b) select a.id from a, d) q for update", &["a", "d"]),
            ("select id from a where id in (select id from (select id from b for update) q)", &["b"]),
            ("insert into c (select id from a) for update", &["a"]),
            ("(select id from a) for update", &["a"]),
            ("with q as ((select id from a) for update) select * from q", &["a"]),
            ("select id from b where id in ((select id from a) for update)", &["a"]),
            ("select id from b where id in (((select id from a))) for update", &["b"]),
            ("select * from (((select id from a)) order by id for update) q", &["a"]),
            ("select id from ((select id from b) q cross join a) for update", &["b", "a"]),
            ("create table c as (select id from a) for update", &["a"]),
            ("with q as materialized (select id from b) select a.id from a, q for update", &["a", "q"]),
            ("with q as (select id from b) select a.id from a, q for update of a", &["a"]),
            ("insert into c select a.id from a, b for update of a", &["a"]),
            ("select id from a where exists (select 1 from b) for update of a for share of a", &["a"]),
            ("select id from a", &[]),
        ] {
            let starts = locked_starts(sql);
            let names: Vec<String> = relation_references(sql).into_iter().filter(|r| starts.contains(&r.span.start)).map(|r| r.name).collect();
            assert_eq!(names, locked, "{sql}");
        }
    }

    #[test]
    fn a_name_where_a_relation_stands_is_told_from_any_other() {
        let wanted = ["t".to_string()];
        for sql in [
            "SELECT 1 FROM t",
            "SELECT 1 FROM a, t",
            "SELECT 1 FROM a x JOIN public.t y ON true",
            "SELECT 1 FROM (a CROSS JOIN t)",
            "SELECT 1 FROM (SELECT 1 FROM f(1), t) d",
            "SELECT (SELECT 1 FROM ONLY t)",
            "SELECT 1 FROM a WHERE EXISTS (TABLE t)",
            "INSERT INTO a SELECT 1 FROM \"t\"",
            "UPDATE t SET a = 1",
            "DELETE FROM a USING t",
            "MERGE INTO a USING t ON true WHEN MATCHED THEN DELETE",
            "WITH t AS (SELECT 1 FROM t) SELECT 1 FROM t",
            "SELECT f(1, SELECT 1 FROM t)",
            "SELECT f(1, TABLE t)",
            "SELECT f(ARRAY[SELECT 1 FROM t])",
            "SELECT 1 FROM a WINDOW w$ AS (ORDER BY b), t AS (ORDER BY b)",
            "SELECT array(SELECT 1 FROM unnest(a) WITH ORDINALITY u(v, i), t)",
            "SELECT array(SELECT 1 FROM unnest(a) WITH ORDINALITY AS u(v, i), t)",
            "SELECT 1 FROM f(1) WITH ORDINALITY, t",
            "SELECT 1 FROM f(1) values, t",
            "SELECT 1 FROM f(1) values (a), t",
            "SELECT 1 FROM a set, t",
            "SELECT 1 FROM a order, t",
            "SELECT 1 FROM values, t",
            "SELECT 1 FROM a JOIN b ON a.c::timestamp(3) WITH TIME ZONE = b.c, t",
        ] {
            assert!(stands_as_a_relation(sql, &wanted), "{sql}");
        }
        for sql in [
            "SELECT t FROM a",
            "SELECT 1 AS t FROM a AS t",
            "SELECT extract(year FROM t), trim(both FROM t) FROM a",
            "SELECT 1 FROM a WHERE b IS DISTINCT FROM t",
            "SELECT 1 FROM a JOIN b USING (c, t)",
            "SELECT 1 FROM a JOIN b ON a.c = ARRAY[b.c, t]",
            "SELECT 1 FROM a, b WHERE f(a, t) GROUP BY a, t ORDER BY b, t",
            "SELECT 1 FROM f(t) FOR UPDATE",
            "INSERT INTO a (b, t) VALUES (1, 2) ON CONFLICT (t) DO UPDATE SET t = 1",
            "UPDATE a SET b = 1, t = 2",
            "WITH t AS (SELECT 1 FROM a) SELECT 1 FROM t",
            "SELECT 't' FROM a -- t",
        ] {
            assert!(!stands_as_a_relation(sql, &wanted), "{sql}");
        }
    }

    #[test]
    fn row_locks_ctes_and_whole_text_are_read() {
        // A write's locking subquery is a read; its own query's rows are locked.
        let refs = relation_references("UPDATE jobs SET a = 1 WHERE id = (SELECT id FROM jobs j ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)");
        assert_eq!(refs.iter().map(|r| r.is_written()).collect::<Vec<_>>(), [true, false]);
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(locked_relations("SELECT 1 FROM d x JOIN t ON t.i = x.i FOR UPDATE OF x"), [pair("d", "x")]);
        assert_eq!(locked_relations("SELECT 1 FROM (SELECT * FROM d FOR UPDATE) s, t"), [pair("d", "d")]);
        assert_eq!(locked_relations("SELECT 1 FROM d WHERE i IN (SELECT i FROM t) FOR SHARE"), [pair("d", "d")]);
        // `d` in its own body is the table, after it the item.
        let (toks, _) = tokens_spanned("WITH d AS (SELECT * FROM d) SELECT * FROM d");
        let items = cte_items(&toks);
        let named: Vec<usize> = (0..toks.len()).filter(|i| is_kw(&toks[*i], "d")).collect();
        assert_eq!(cte_at(&items, "d", named[1]), None);
        assert_eq!(cte_at(&items, "d", named[2]), Some(0));
        for whole in ["a = (1)", "a = ')'", "a = 'it''s'", "a = $x$ ) $x$", "a = $1", "\")\" = 1", "a /* ( */ = 1"] {
            assert_eq!(unclosed(whole, true), None, "{whole}");
        }
        for open in ["a) OR (b", "(a", "a = 'x", "a = 'x''", "a /* b", "a -- b", "a = $x$ b", "\"a = 1", "a; b", "a = E'\\'"] {
            assert!(unclosed(open, true).is_some(), "{open}");
        }
        assert_eq!(unclosed("DELETE FROM t -- all", false), None);
        for whole in ["a[1] = ANY (ARRAY[1, 2])", "caf\u{e9} = 1.5e3", "a = '\u{a0}'", "\"a\u{a0}\" = 1", "a$b = $1::int", "a = $\u{e9}$ ) $\u{e9}$"] {
            assert_eq!(unclosed(whole, true), None, "{whole}");
        }
        for odd in ["d\u{a0}", "\u{2003}d", "1\u{a0}", "$1\u{a0}", "a = 1$$ ( $$", "a = $1$$ ( $$", "a = 1.E'\\' ( '", "a[1", "(a[1)]", "a]"] {
            assert!(unclosed(odd, false).is_some(), "{odd}");
        }
    }

    #[test]
    fn a_query_among_the_arguments_of_a_call_is_read() {
        for sql in [
            "SELECT f(1, SELECT v FROM t LIMIT 1)",
            "SELECT f(1, SELECT v FROM t, 2)",
            "SELECT f(1, SELECT v FROM t, 'a', -1, 1.5e3, $1, 2)",
            "SELECT f(ARRAY[SELECT v FROM t, 2])",
            "SELECT f(1, 2, WITH x AS (SELECT 1) SELECT v FROM t)",
            "SELECT f(1, TABLE t)",
            "SELECT \"f\"(1, TABLE t)",
            "SELECT f(1, SELECT 1, TABLE t)",
            "SELECT f(1, (SELECT 'a') UNION ALL SELECT v FROM t OFFSET 1)",
            "SELECT f((SELECT 'a') UNION ALL SELECT v FROM t)",
            "SELECT f((SELECT 'a') UNION TABLE t)",
            "SELECT f(1, /* , */ select v FROM t)",
            "SELECT f(ARRAY[SELECT v FROM t])",
            "SELECT g(f(1, SELECT v FROM t))",
            "SELECT * FROM f(1, SELECT v FROM t) x",
            "SELECT * FROM \"f\"(1, SELECT v FROM t) x",
            "SELECT * FROM f((SELECT v FROM t)) x",
            "SELECT f(ARRAY[1, TABLE t])",
            "SELECT f(1, WITH RECURSIVE x AS (SELECT 1) SELECT v FROM t)",
            "SELECT f(1, WITH x (a) AS MATERIALIZED (SELECT 1) SELECT v FROM t)",
            "SELECT array(SELECT 1 FROM unnest(a) WITH ORDINALITY u(v, i), t)",
            "SELECT array(SELECT 1 FROM unnest(a) WITH ORDINALITY AS u(v, i), t)",
            "SELECT array(SELECT 1 FROM unnest(a) WITH ORDINALITY, t)",
            "SELECT array(SELECT 1 FROM f(1) values, t)",
            "SELECT array(SELECT 1 FROM f(1) values (a), t)",
            "SELECT array(SELECT 1 FROM f(1) table, t)",
        ] {
            assert_eq!(set(sql), s(&[("t", AS)]), "{sql}");
        }
        assert_eq!(
            set("SELECT array(SELECT 1 FROM a JOIN b ON a.c::timestamp(3) WITH TIME ZONE = b.c, t)"),
            s(&[("a", AS), ("b", AS), ("t", AS)])
        );
        assert_eq!(set("SELECT array(SELECT 1 FROM a, values, t)"), s(&[("a", AS), ("t", AS), ("values", AS)]));
        // The parentheses after what an INSERT writes hold its query, whose
        // list goes on to a table named by a number.
        for sql in [
            "INSERT INTO m (SELECT v FROM t, 2024)",
            "INSERT INTO public.m (SELECT v FROM t, 2024)",
            "INSERT INTO m AS a (SELECT v FROM t, 2024)",
            "INSERT INTO m (v) (SELECT v FROM t, 2024)",
            "INSERT INTO m (v) OVERRIDING USER VALUE (SELECT v FROM t, 2024)",
            "INSERT INTO m OVERRIDING SYSTEM VALUE (SELECT v FROM t, 2024)",
            "INSERT INTO m ((SELECT 1) UNION SELECT v FROM t, 2024)",
            "INSERT INTO m (SELECT v FROM unnest(a) WITH ORDINALITY u(x, i), t, 2024)",
        ] {
            assert_eq!(set(sql), s(&[("2024", AS), ("m", RX), ("t", AS)]), "{sql}");
        }
        for sql in ["SELECT array(SELECT v FROM t, 2024)", "SELECT 1 LIMIT (SELECT v FROM t, 2024)", "COPY (SELECT v FROM t, 2024) TO STDOUT"] {
            assert_eq!(set(sql), s(&[("2024", AS), ("t", AS)]), "{sql}");
        }
        assert_eq!(set("INSERT INTO m SELECT f(1, SELECT v FROM t, 2024)"), s(&[("m", RX), ("t", AS)]));
        // A name to the parsers, and what stands in the query's own list.
        assert_eq!(set("SELECT f(1, SELECT v FROM t, 1st)"), s(&[("1st", AS), ("t", AS)]));
        assert_eq!(set("SELECT f((SELECT v FROM t, 2))"), s(&[("2", AS), ("t", AS)]));
        assert!(called_in_lists("SELECT f(1, SELECT v FROM t, 'a', $1)").is_ok());
        assert!(called_in_lists("SELECT f(1, SELECT v FROM t, 'a'.u)").is_err());
        // No query: `FROM` is the call's own word there.
        for sql in [
            "SELECT f(1, substring(a FROM b)), trim(both FROM c) FROM t",
            "SELECT f(1, a IS DISTINCT FROM b, t.table, \"select\") FROM t",
            "SELECT overlay(a PLACING b FROM c FOR 2), count(DISTINCT a) FROM t",
        ] {
            assert_eq!(set(sql), s(&[("t", AS)]), "{sql}");
        }
        assert_eq!(set("SELECT f(1, SELECT v FROM u) FROM t"), s(&[("t", AS), ("u", AS)]));
        // The next argument, or a table named `table` and its alias: both.
        for sql in [
            "SELECT f(SELECT v FROM u, TABLE t)",
            "SELECT f(SELECT v FROM u x, TABLE t)",
            "SELECT array(SELECT 1 FROM u, f(1) g, table t)",
        ] {
            assert_eq!(set(sql), s(&[("t", AS), ("table", AS), ("u", AS)]), "{sql}");
        }
        assert_eq!(set("SELECT 1 FROM u, table a, t"), s(&[("table", AS), ("t", AS), ("u", AS)]));
    }

    #[test]
    fn a_reference_carries_where_it_is_written() {
        let sql = "SELECT * FROM public.v x JOIN \"W\" ON true WHERE a IN (SELECT 1 FROM v) AND EXTRACT(year FROM ts) > 0";
        let refs = relation_references(sql);
        let spans: Vec<(&str, &str, bool)> = refs.iter().map(|r| (r.name.as_str(), &sql[r.span.clone()], r.aliased)).collect();
        assert_eq!(spans, [("v", "public.v", true), ("W", "\"W\"", false), ("v", "v", false)]);
        let writes = relation_references("INSERT INTO t (a) SELECT a FROM s");
        assert_eq!(writes.iter().map(|r| (r.name.as_str(), r.mode)).collect::<Vec<_>>(), [("t", RX), ("s", AS)]);
        assert!(relation_references("DROP TABLE t").is_empty());
        assert_eq!(relation_references("CREATE TABLE n AS SELECT * FROM t").len(), 1);
    }
    use TableMode::{AccessExclusive as AE, AccessShare as AS, RowExclusive as RX};

    fn set(sql: &str) -> Vec<(String, TableMode)> {
        let mut v = statement_lock_set(sql);
        v.sort_by(|a, b| a.0.cmp(&b.0).then((a.1 as u8).cmp(&(b.1 as u8))));
        v.dedup();
        v
    }

    fn s(entries: &[(&str, TableMode)]) -> Vec<(String, TableMode)> {
        let mut v: Vec<(String, TableMode)> = entries.iter().map(|(n, m)| (n.to_string(), *m)).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0).then((a.1 as u8).cmp(&(b.1 as u8))));
        v
    }

    #[test]
    fn reads_and_writes_get_their_modes() {
        assert_eq!(set("SELECT a FROM t WHERE id = 1"), s(&[("t", AS)]));
        assert_eq!(set("select * from t1, t2 x, public.t3 AS y where 1=1"), s(&[("t1", AS), ("t2", AS), ("t3", AS)]));
        assert_eq!(
            set("SELECT * FROM a JOIN b ON a.id = b.id LEFT OUTER JOIN c USING (id)"),
            s(&[("a", AS), ("b", AS), ("c", AS)])
        );
        assert_eq!(set("INSERT INTO t (a, b) VALUES (1, 2)"), s(&[("t", RX)]));
        assert_eq!(set("INSERT INTO t SELECT * FROM u"), s(&[("t", RX), ("u", AS)]));
        assert_eq!(set("UPDATE t SET a = 1 WHERE id = 2"), s(&[("t", RX)]));
        assert_eq!(set("UPDATE t AS j SET a = s.b FROM s WHERE j.id = s.id"), s(&[("s", AS), ("t", RX)]));
        assert_eq!(set("DELETE FROM t WHERE id = 1"), s(&[("t", RX)]));
        assert_eq!(set("DELETE FROM t USING u, v WHERE t.id = u.id"), s(&[("t", RX), ("u", AS), ("v", AS)]));
        assert_eq!(set("SELECT id FROM t WHERE id = 1 FOR UPDATE"), s(&[("t", RX)]));
        assert_eq!(set("SELECT id FROM t FOR NO KEY UPDATE SKIP LOCKED"), s(&[("t", RX)]));
        assert_eq!(
            set("INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET v = 2"),
            s(&[("t", RX)]),
            "DO UPDATE is not a second target"
        );
    }

    #[test]
    fn nested_relations_are_found_at_every_depth() {
        assert_eq!(
            set("WITH x AS (SELECT * FROM a), y AS (INSERT INTO b VALUES (1) RETURNING *) SELECT * FROM x JOIN c ON true"),
            s(&[("a", AS), ("b", RX), ("c", AS), ("x", AS)])
        );
        assert_eq!(
            set("SELECT * FROM (SELECT id FROM inner_t) d WHERE id IN (SELECT id FROM other WHERE EXISTS (SELECT 1 FROM third))"),
            s(&[("inner_t", AS), ("other", AS), ("third", AS)])
        );
        assert_eq!(
            set("UPDATE t SET v = (SELECT max(v) FROM u) WHERE id = 1"),
            s(&[("t", RX), ("u", AS)])
        );
    }

    #[test]
    fn literals_comments_and_calls_name_no_relation() {
        assert_eq!(set("SELECT 'FROM x' FROM t -- FROM y\n /* FROM z */"), s(&[("t", AS)]));
        assert_eq!(set("SELECT E'it\\'s FROM q' FROM t"), s(&[("t", AS)]));
        assert_eq!(set("SELECT $$ FROM q $$, $1 FROM t"), s(&[("t", AS)]));
        assert_eq!(set("SELECT EXTRACT(year FROM ts), SUBSTRING(s FROM 2) FROM t"), s(&[("t", AS)]));
        assert_eq!(set("SELECT trim(BOTH FROM s) FROM t WHERE a IS DISTINCT FROM b"), s(&[("t", AS)]));
        assert_eq!(set("SELECT * FROM \"Mixed Case\" m"), s(&[("Mixed Case", AS)]));
        assert_eq!(set("SELECT * FROM generate_series(1, 3) g"), s(&[]));
        assert_eq!(set("SELECT 1"), s(&[]));
    }

    /// Labels, aliases and names that are key words elsewhere, and key words
    /// where they are none.
    #[test]
    fn words_of_the_language_as_names_and_labels() {
        for sql in [
            "SELECT 1 AS from, v FROM t",
            "SELECT 1 from, v FROM t",
            "SELECT 1::int4 from, v FROM t",
            "SELECT v AS from FROM t",
            "SELECT v FROM FROM t",
            "SELECT from, v FROM t",
            "SELECT 1 AS using, v FROM t",
            "SELECT 1 using, v FROM t",
            "SELECT 1 AS join, v FROM t",
            "SELECT 1 AS into, v FROM t",
            "SELECT 1 AS where, 2 AS for, 3 AS select, 4 AS union, v FROM t",
            "SELECT 1 AS distinct FROM t",
            "SELECT 1 AS is distinct FROM t",
            "SELECT v distinct FROM t",
            "SELECT 1 AS update, v FROM t",
            "SELECT (1) update FROM t",
            "SELECT 1 AS table, v FROM t",
            "SELECT v delete FROM t",
            "SELECT v AS FROM t",
            "SELECT v AS FROM ONLY t",
            "SELECT t.from, t.using, t.join, v FROM t",
            "SELECT 1 IS DISTINCT FROM 2, 1 IS NOT DISTINCT FROM v FROM t",
            "SELECT /* a /* b */ FROM u */ v FROM t -- FROM w",
            "SELECT 'x'FROM t",
            "SELECT $1FROM t",
            "SELECT(v)FROM\"t\"",
            "SELECT overlay(v PLACING 'x' FROM 1 FOR 2), trim(both FROM v), position('a' IN v) FROM t",
            "TABLE t",
            "(TABLE t)",
            "SELECT * FROM (TABLE t) q",
            "SELECT 1 UNION ALL TABLE t",
            "SELECT ARRAY(TABLE t)",
            "EXPLAIN ANALYZE TABLE t",
            "CREATE TABLE n AS TABLE t",
            "CREATE TABLE n USING heap AS SELECT a, b FROM t",
            "SELECT * FROM ONLY (t)",
            "SELECT * FROM (t)",
            "SELECT a FROM t ORDER BY a USING <, b",
            "WITH t AS (SELECT 1 AS from) SELECT 1 AS from, v FROM t",
        ] {
            let names: Vec<(String, TableMode)> = set(sql).into_iter().filter(|(n, _)| n != "only").collect();
            assert_eq!(names, s(&[("t", AS)]), "{sql}");
        }
        for sql in [
            "SELECT * FROM t from, u",
            "SELECT * FROM t AS from, u",
            "SELECT * FROM t AS where, u",
            "SELECT * FROM t where, u",
            "SELECT * FROM t order, u",
            "SELECT * FROM t set, u",
            "SELECT * FROM t set x, u",
            "SELECT * FROM t values, u",
            "SELECT * FROM t do nothing, u",
            "SELECT * FROM t returning x, u",
            "SELECT * FROM t select x, u",
            "SELECT * FROM t into x, u",
            "SELECT * FROM t window w AS (ORDER BY 1), u",
            "SELECT * FROM t AS join JOIN u ON true",
            "SELECT * FROM t limit JOIN u ON true",
            "SELECT * FROM (SELECT * FROM t) AS where, u",
            "SELECT * FROM (SELECT * FROM t) union, u",
            "SELECT * FROM t CROSS JOIN generate_series(1, 2) AS group, u",
            "SELECT v AS from FROM t UNION ALL SELECT v FROM u",
            "SELECT 1 AS from, v FROM t WHERE v IN (SELECT v AS using FROM u)",
            "SELECT * FROM t JOIN (u) ON true",
            "SELECT * FROM t AS JOIN u ON true",
            "SELECT * FROM t AS JOIN (u) ON true",
            "SELECT * FROM t AS JOIN (SELECT * FROM u) s ON true",
            "SELECT * FROM (SELECT 1 FROM t) AS JOIN u ON true",
            "SELECT * FROM generate_series(1, 1) AS JOIN u ON true, t",
            "SELECT * FROM t AS using, u",
            "SELECT * FROM t AS using JOIN u USING (id)",
            "SELECT * FROM t JOIN u AS using USING (id)",
        ] {
            assert_eq!(set(sql), s(&[("t", AS), ("u", AS)]), "{sql}");
        }
        for word in ["order", "default", "set", "do", "values", "only", "where", "from", "conflict", "limit"] {
            assert_eq!(set(&format!("SELECT * FROM {word}")), s(&[(word, AS)]), "{word}");
            assert_eq!(set(&format!("SELECT * FROM t, {}", word.to_uppercase())), s(&[("t", AS), (word, AS)]), "{word}");
        }
        assert_eq!(set("SELECT * FROM from, t"), s(&[("from", AS), ("t", AS)]));
        assert_eq!(set("SELECT * FROM order ORDER BY a, b"), s(&[("order", AS)]));
        assert_eq!(set("UPDATE order SET a = 1, b = 2"), s(&[("order", RX)]));
        assert_eq!(set("DELETE FROM order"), s(&[("order", RX)]));
        assert_eq!(set("INSERT INTO order VALUES (1)"), s(&[("order", RX)]));
        assert_eq!(set("DELETE FROM t AS USING u s WHERE true"), s(&[("t", RX), ("u", AS)]));
        assert_eq!(set("DELETE FROM t AS USING (SELECT * FROM u) s WHERE true"), s(&[("t", RX), ("u", AS)]));
        assert_eq!(set("DROP TABLE order"), s(&[("order", AE)]));
        assert_eq!(set("UPDATE t SET offset = 1, b = 2"), s(&[("t", RX)]));
        assert_eq!(set("DELETE FROM t RETURNING 1 AS using, v"), s(&[("t", RX)]));
        assert_eq!(set("MERGE INTO t USING (u) s ON true WHEN MATCHED THEN UPDATE SET a = 1, b = 2"), s(&[("u", AS)]));
        assert!(single_relation("SELECT * FROM t where, u").is_none());
        assert!(single_relation("SELECT * FROM t WHERE a = 1").is_some());
        let refs = relation_references("SELECT * FROM t set, u AS where WHERE true");
        assert!(refs.iter().all(|r| r.aliased), "{refs:?}");
    }

    /// A name with a digit first, or a character in it that a name has only
    /// in quotes, is the one the parsers read.
    #[test]
    fn a_name_is_read_whole() {
        let misnamed = |sql: &str| called_in_lists(sql).err();
        let found = |sql: &str| relation_references(sql).into_iter().map(|r| (r.name, sql[r.span].to_string())).collect::<Vec<_>>();
        for (written, name) in [
            ("1st", "1st"),
            ("db.1st", "1st"),
            ("day-t", "day-t"),
            ("a-b.t", "t"),
            ("a-b.\"t u\"", "t u"),
            ("t#1", "t#1"),
            ("public.t", "t"),
            ("a.b.c.d.t", "t"),
            ("\"a\".\"t\"", "t"),
        ] {
            let read = (name.to_string(), written.to_string());
            for sql in [
                "SELECT * FROM {}",
                "SELECT * FROM {} WHERE a IN (1, 2)",
                "SELECT * FROM (SELECT * FROM {}) q",
                "SELECT ARRAY((SELECT 1) UNION SELECT a FROM {})",
                "DELETE FROM {} WHERE a = 1",
                "UPDATE {} SET a = 1, b = 2",
                "INSERT INTO {} (a, b) VALUES (1, 2)",
                "TABLE {}",
            ] {
                let sql = sql.replace("{}", written);
                assert_eq!(found(&sql), [read.clone()], "{sql}");
                assert_eq!(misnamed(&sql), None, "{sql}");
            }
            let u = ("u".to_string(), "u".to_string());
            for sql in ["SELECT * FROM {} x, u", "SELECT * FROM {} JOIN u ON true", "DELETE FROM {} USING u WHERE true"] {
                let sql = sql.replace("{}", written);
                assert_eq!(found(&sql), [read.clone(), u.clone()], "{sql}");
            }
            for sql in ["SELECT * FROM u, {} x", "SELECT * FROM u JOIN {} x ON true", "INSERT INTO u SELECT * FROM {}"] {
                let sql = sql.replace("{}", written);
                assert_eq!(found(&sql), [u.clone(), read.clone()], "{sql}");
            }
        }
        assert!(relation_references("SELECT * FROM 1st FOR UPDATE").iter().all(|r| r.locking));
    }

    #[test]
    fn what_is_no_name_is_no_relation() {
        let misnamed = |sql: &str| called_in_lists(sql).err();
        for odd in [".t", "a..t", "a.t.", "'a'.t", "a'b'.t", "a[1].t", "a.*.t", "$x$a$x$.t", "a+b.t", "a . t", "a .t", "U&\"a\".t", "\"a\"'b'.t", "t::u"] {
            for sql in [
                "SELECT * FROM {}",
                "(SELECT * FROM {})",
                "SELECT * FROM u, {}",
                "SELECT * FROM u JOIN {} ON true",
                "SELECT 1 UNION ALL SELECT a FROM {}",
                "SELECT * FROM u WHERE a IN (SELECT a FROM {})",
                "WITH x AS (SELECT * FROM {}) SELECT * FROM x",
                "TABLE {}",
                "INSERT INTO {} VALUES (1)",
                "INSERT INTO u SELECT * FROM {}",
                "UPDATE {} SET a = 1",
                "UPDATE u SET a = 1 FROM {} WHERE true",
                "DELETE FROM {}",
                "DELETE FROM u USING {} WHERE true",
                "CREATE TABLE n AS SELECT * FROM {}",
                "CREATE VIEW n AS SELECT * FROM {}",
                "COPY (SELECT * FROM {}) TO STDOUT",
                "EXPLAIN SELECT * FROM {}",
            ] {
                let sql = sql.replace("{}", odd);
                assert!(misnamed(&sql).is_some_and(|e| e.starts_with("syntax error at or near")), "{sql}");
            }
        }
        for sql in [
            "SELECT 'x' FROM t",
            "SELECT t.a.b, -1.5 FROM t WHERE a -b.c < 1 AND a::text IS DISTINCT FROM 'x' AND ARRAY[1, -2] = b",
            "SELECT extract(year FROM '2020-01-01'::date), substring(\"a\" FROM 2), trim(both FROM 'x') FROM t",
            "SELECT * FROM \"t\"WHERE\"t\".\"a\"=1",
            "SELECT * FROM\"a\".\"t\"x JOIN\"u\"ON true",
            "SELECT * FROM t/* a */,u-- b",
            "SELECT * FROM \"f\"('x', $1), \"a\".\"f\"('x') AS \"g\"(a, b)",
            "SELECT * FROM generate_series(1, 3)g, unnest(ARRAY[1, 2]) WITH ORDINALITY AS x(a, b), LATERAL (SELECT 1) y",
            "SELECT * FROM ONLY t, ONLY (u), LATERAL f(t.a) AS g(a int, b text)",
            "SELECT * FROM pg_catalog.pg_class c JOIN information_schema.tables ON c.relname = table_name",
            "SELECT a FROM t GROUP BY a, 1 ORDER BY 1, 2 LIMIT 5 OFFSET 1",
            "SELECT * FROM t ORDER BY a USING <, b",
            "INSERT INTO t(a) VALUES ('.x'), (-1) ON CONFLICT (a) DO UPDATE SET a = 1, b = 'x' RETURNING a, 'y'",
            "INSERT INTO t SELECT a FROM u ON CONFLICT (a) DO UPDATE SET a = 1, b = 'x' RETURNING a, 'y'",
            "UPDATE t SET a = 1, b = 'x' FROM u WHERE t.a = u.a RETURNING a, 1.5",
            "DELETE FROM t WHERE a = -1 RETURNING a, 'x'",
            "MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN UPDATE SET a = 1, b = 'x' WHEN NOT MATCHED THEN INSERT (a, b) VALUES (1, 'x')",
            "WITH x AS (INSERT INTO t VALUES (1) RETURNING a, 'x') SELECT * FROM x",
            "SELECT * FROM [a].t",
            "COPY t FROM '/a.b'",
            "COPY t (a, b) FROM STDIN WITH (FORMAT csv, DELIMITER ',')",
            "DROP TABLE .t",
            "RESTORE t FROM 'x'",
            "SELECT 1 AS from, v FROM t",
            "SELECT 1",
            "",
        ] {
            assert_eq!(misnamed(sql), None, "{sql}");
        }
        let rows = vec!["(1, 'a . b')"; 1000].join(", ");
        assert_eq!(misnamed(&format!("INSERT INTO t (a, b) VALUES {rows}")), None);
        assert!(misnamed(&format!("INSERT INTO .t (a, b) VALUES {rows}")).is_some());
    }

    #[test]
    fn what_a_relation_list_calls() {
        let calls = |sql: &str| {
            let calls = called_in_lists(sql).unwrap();
            calls.into_iter().map(|c| (c.name, c.routine, c.head, c.text, c.plain)).collect::<Vec<_>>()
        };
        let one = |name: &str, routine: &str, head: &str, text: &str, plain: bool| {
            vec![(name.to_string(), routine.to_string(), head.to_string(), text.to_string(), plain)]
        };
        for (sql, called) in [
            ("SELECT * FROM F(1) x", one("F", "f", "F()", "F(1)", true)),
            ("SELECT * FROM t, \"F\" (1) x", one("F", "F", "\"F\"()", "\"F\" (1)", false)),
            ("SELECT * FROM t JOIN public.f() ON true", one("f", "f", "public.f()", "f()", false)),
            ("SELECT * FROM a.f()", one("f", "f", "a.f()", "f()", false)),
            ("SELECT * FROM pg_catalog.f()", one("f", "f", "pg_catalog.f()", "f()", true)),
            ("SELECT * FROM f/* a */()", one("f", "f", "f", "f/* a */()", true)),
            ("SELECT * FROM t WHERE a IN (SELECT a FROM f(t.a))", one("f", "f", "f()", "f(t.a)", true)),
            ("DELETE FROM t USING f() WHERE true", one("f", "f", "f()", "f()", true)),
            ("TABLE f(1)", one("f", "f", "f()", "f(1)", true)),
            ("INSERT INTO t (a) SELECT g(a) FROM t x (a) WHERE a IN (1)", Vec::new()),
            ("DROP TABLE f()", Vec::new()),
        ] {
            assert_eq!(calls(sql), called, "{sql}");
        }
    }

    #[test]
    fn a_from_that_is_a_label_is_written_in_quotes() {
        for (sql, quoted) in [
            ("SELECT 1 AS from, v FROM t", Some("SELECT 1 AS \"from\", v FROM t")),
            ("SELECT v AS FROM FROM t", Some("SELECT v AS \"from\" FROM t")),
            ("SELECT v from, 1 FROM t", Some("SELECT v \"from\", 1 FROM t")),
            ("SELECT * FROM (SELECT v AS from) q", Some("SELECT * FROM (SELECT v AS \"from\") q")),
            ("SELECT * FROM from", Some("SELECT * FROM \"from\"")),
            ("SELECT q.from, v FROM t", None),
            ("SELECT v AS from t", None),
            ("SELECT extract(year FROM d), v IS DISTINCT FROM 1 FROM t", None),
            ("COPY t FROM '/a,b'", None),
            ("COPY t FROM STDIN", None),
            ("SELECT v FROM", None),
            ("SELECT ' AS from, ' FROM t", None),
            ("REVOKE ALL ON t FROM a, b", None),
        ] {
            assert_eq!(quoted_from_labels(sql).as_deref(), quoted, "{sql}");
        }
    }

    #[test]
    fn a_single_target_write_is_recognised_conservatively() {
        for yes in [
            "INSERT INTO t (a, b) VALUES (1, 2)",
            "insert into t values (1, 'x') returning *",
            "UPDATE t SET a = 1 WHERE id = 2",
            "DELETE FROM t WHERE id = 1",
        ] {
            assert!(is_single_target_write(yes), "{yes}");
        }
        for no in [
            "INSERT INTO t SELECT * FROM u",
            "UPDATE t SET a = s.b FROM s WHERE t.id = s.id",
            "UPDATE t SET a = (SELECT max(a) FROM u)",
            "DELETE FROM t USING u WHERE t.id = u.id",
            "DELETE FROM t WHERE id IN (SELECT id FROM u)",
            "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
            "SELECT * FROM t",
            "INSERT INTO t (a) VALUES ('select')",
        ] {
            assert!(!is_single_target_write(no), "{no}");
        }
    }

    /// Each statement's whole set, as a table: the shapes the first scanner
    /// lost a relation in (a list resumed after a parenthesised item or a
    /// join, a subquery in any call's parens, a parenthesised join), the
    /// shapes it already read, and commas that are not a list's.
    #[test]
    fn every_relation_is_found_past_parens_joins_and_calls() {
        let cases: &[(&str, &[(&str, TableMode)])] = &[
            // A list resumed after a parenthesised item.
            ("SELECT * FROM (SELECT 1) a, t3", &[("t3", AS)]),
            ("SELECT * FROM generate_series(1,3) g, t3", &[("t3", AS)]),
            ("SELECT * FROM t1, LATERAL (SELECT 1) x, t3", &[("t1", AS), ("t3", AS)]),
            ("SELECT jsonb_agg(x) FROM (VALUES (1)) v(x), t", &[("t", AS)]),
            ("SELECT * FROM t, unnest(t.arr) AS x(v), u", &[("t", AS), ("u", AS)]),
            ("SELECT row_to_json(r) FROM (SELECT * FROM u) r", &[("u", AS)]),
            ("UPDATE t SET v = 1 FROM (SELECT 1) s, u", &[("t", RX), ("u", AS)]),
            ("DELETE FROM t USING (SELECT 1) s, u WHERE true", &[("t", RX), ("u", AS)]),
            // A list resumed after a join.
            ("SELECT * FROM t1 x JOIN t2 y USING (id), t3", &[("t1", AS), ("t2", AS), ("t3", AS)]),
            ("SELECT * FROM t1 CROSS JOIN t2, t3", &[("t1", AS), ("t2", AS), ("t3", AS)]),
            ("SELECT * FROM t1 JOIN t2 ON (t1.a = t2.a), t3", &[("t1", AS), ("t2", AS), ("t3", AS)]),
            ("SELECT * FROM t1 LEFT JOIN LATERAL f(t1.x) g ON true, t3", &[("t1", AS), ("t3", AS)]),
            ("SELECT * FROM t1 JOIN (SELECT * FROM u) s ON true, t3", &[("t1", AS), ("t3", AS), ("u", AS)]),
            ("DELETE FROM t USING u JOIN w USING (id), v", &[("t", RX), ("u", AS), ("v", AS), ("w", AS)]),
            // A subquery in a call's parens, whatever the call.
            ("SELECT ARRAY(SELECT x FROM u) FROM t", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t WHERE v = ANY(ARRAY(SELECT v FROM u))", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t LIMIT (SELECT n FROM u)", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t OFFSET (SELECT 1 FROM u)", &[("t", AS), ("u", AS)]),
            // A parenthesised join.
            ("SELECT * FROM (a JOIN b ON a.id = b.id)", &[("a", AS), ("b", AS)]),
            (
                "SELECT * FROM ((a JOIN b ON true) JOIN c ON true), d",
                &[("a", AS), ("b", AS), ("c", AS), ("d", AS)],
            ),
            // Read right before, and still.
            ("SELECT * FROM t WHERE x = 1 UNION ALL SELECT * FROM u", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t WHERE (a, b) IN (SELECT a, b FROM u)", &[("t", AS), ("u", AS)]),
            ("SELECT coalesce((SELECT max(v) FROM u), 0) FROM t", &[("t", AS), ("u", AS)]),
            ("SELECT GREATEST((SELECT 1 FROM u), 2) FROM t", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t WHERE x > ALL (SELECT v FROM u)", &[("t", AS), ("u", AS)]),
            ("SELECT (SELECT v FROM u WHERE u.id = t.id) AS s FROM t", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t WHERE v IN (1, 2) AND NOT EXISTS(SELECT 1 FROM u)", &[("t", AS), ("u", AS)]),
            ("SELECT count(*) FILTER (WHERE v IN (SELECT v FROM u)) FROM t", &[("t", AS), ("u", AS)]),
            ("SELECT CAST((SELECT v FROM u) AS int) FROM t", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t ORDER BY (SELECT 1 FROM u)", &[("t", AS), ("u", AS)]),
            (
                "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.x = SOME (SELECT y FROM w))",
                &[("t", AS), ("u", AS), ("w", AS)],
            ),
            ("INSERT INTO t SELECT * FROM u ON CONFLICT DO NOTHING", &[("t", RX), ("u", AS)]),
            ("SELECT * FROM t FOR UPDATE OF t", &[("t", RX)]),
            ("SELECT * FROM t1 AS x(a,b), t2", &[("t1", AS), ("t2", AS)]),
            ("SELECT * FROM t WHERE s = 'it''s FROM q'", &[("t", AS)]),
            ("SELECT * FROM \"a\"\"b\"", &[("a\"b", AS)]),
            ("SELECT * FROM t WINDOW w AS (PARTITION BY a)", &[("t", AS)]),
            ("SELECT EXTRACT(year FROM ts), SUBSTRING(s FROM 2 FOR 3) FROM t", &[("t", AS)]),
            // Commas that are not a list's: no entry for what follows them.
            ("SELECT * FROM t WHERE tags = ARRAY[a, u] AND b IN (SELECT w[1, 2] FROM v)", &[("t", AS), ("v", AS)]),
            ("SELECT * FROM t WHERE ARRAY[ARRAY[a, u], f(b, u)] = x[1], v", &[("t", AS), ("v", AS)]),
            ("SELECT * FROM t JOIN v ON t.tags = ARRAY[v.id, u] JOIN w ON true", &[("t", AS), ("v", AS), ("w", AS)]),
            ("SELECT * FROM t WHERE a = ANY (ARRAY[(SELECT max(b) FROM v), u])", &[("t", AS), ("v", AS)]),
            ("DELETE FROM t WHERE tags = ARRAY[a, u] RETURNING a, b", &[("t", RX)]),
            ("UPDATE t SET tags = ARRAY[a, u], b = 1 FROM v WHERE t.tags = ARRAY[a, u]", &[("t", RX), ("v", AS)]),
            // A window list left in the text is read on as the list's items.
            ("SELECT * FROM t WINDOW w AS (ORDER BY a), u AS (ORDER BY b)", &[("t", AS), ("u", AS)]),
            ("SELECT v, (SELECT count(*) OVER () FROM t) FROM t WINDOW w$ AS (ORDER BY 1), u AS (ORDER BY 1)", &[("t", AS), ("u", AS)]),
            ("SELECT n FROM (SELECT count(*) OVER () AS n FROM t) q WINDOW w$ AS (n), u AS (n)", &[("t", AS), ("u", AS)]),
            ("SELECT * FROM t1 JOIN t2 USING (id, t3)", &[("t1", AS), ("t2", AS)]),
            ("SELECT a, b FROM t ORDER BY a, b", &[("t", AS)]),
            ("SELECT a FROM t GROUP BY a, b HAVING count(*) > 1", &[("t", AS)]),
            (
                "INSERT INTO t (a, b) SELECT x, y FROM u ON CONFLICT (a) DO UPDATE SET b = 1, c = 2",
                &[("t", RX), ("u", AS)],
            ),
            ("UPDATE t SET a = 1, b = 2 FROM s, u WHERE t.id = s.id", &[("s", AS), ("t", RX), ("u", AS)]),
            ("DELETE FROM t WHERE id = 1 RETURNING a, b", &[("t", RX)]),
            ("SELECT * FROM t1, t2 x WHERE a IN (1, 2) UNION SELECT a, b FROM u", &[("t1", AS), ("t2", AS), ("u", AS)]),
        ];
        let mut wrong = Vec::new();
        for (sql, want) in cases {
            let (got, want) = (set(sql), s(want));
            if got != want {
                wrong.push(format!("{sql}\n    got  {got:?}\n    want {want:?}"));
            }
        }
        assert!(wrong.is_empty(), "{} of {} sets wrong:\n{}", wrong.len(), cases.len(), wrong.join("\n"));
    }

    #[test]
    fn ddl_targets_take_access_exclusive() {
        assert_eq!(set("ALTER TABLE t ADD COLUMN c INT"), s(&[("t", AE)]));
        assert_eq!(set("ALTER TABLE IF EXISTS t DROP COLUMN c"), s(&[("t", AE)]));
        assert_eq!(set("DROP TABLE a, b CASCADE"), s(&[("a", AE), ("b", AE)]));
        assert_eq!(set("DROP TABLE IF EXISTS a"), s(&[("a", AE)]));
        assert_eq!(set("CREATE INDEX ix ON t (a)"), s(&[("t", AE)]));
        assert_eq!(set("CREATE UNIQUE INDEX IF NOT EXISTS ix ON ONLY t ((doc->>'k'))"), s(&[("t", AE)]));
        assert_eq!(set("CREATE TABLE n (id INT REFERENCES p (id))"), s(&[]));
        assert_eq!(set("CREATE TABLE n (id INT, g INT GENERATED ALWAYS AS (id * 2) STORED)"), s(&[]));
    }

    #[test]
    fn what_is_a_tables_ddl() {
        for sql in [
            "CREATE TABLE n (id int)",
            "/* a */ create unlogged table\"n\" (id int)",
            "CREATE TEMP TABLE n (id int)",
            "CREATE SETTLING TABLE n (id int) SETTLE WHEN (id > 1)",
            "ALTER TABLE n ADD COLUMN a int",
            "CREATE UNIQUE INDEX i ON n (id)",
            "DROP TABLE n",
            "TRUNCATE n",
        ] {
            assert!(is_table_ddl(sql), "{sql}");
        }
        for sql in [
            "CREATE POLICY p ON n USING (id IN (SELECT id FROM t))",
            "CREATE OR REPLACE VIEW v AS SELECT * FROM (SELECT id FROM t) x",
            "CREATE PUBLICATION p FOR TABLE n",
            "CREATE \"table\"",
            "ALTER VIEW v RENAME TO w",
            "SELECT 1",
            "CREATE",
        ] {
            assert!(!is_table_ddl(sql), "{sql}");
        }
    }

    #[test]
    fn the_queries_a_schema_change_holds() {
        let queries = |sql: &str| ddl_queries(sql);
        let of = |list: &[&str], source: bool| (list.iter().map(|q| q.to_string()).collect::<Vec<_>>(), source);
        for sql in [
            "CREATE TABLE n (id int, a text DEFAULT (SELECT max(v) FROM t WHERE (id) = 1), b int CHECK (b IN (TABLE u)))",
            "/* a */ CREATE TEMP TABLE IF NOT EXISTS n (a text DEFAULT (SELECT max(v) FROM t WHERE (id) = 1), CHECK (b IN (TABLE u)))",
            "ALTER TABLE n ADD COLUMN a text DEFAULT (SELECT max(v) FROM t WHERE (id) = 1) CHECK (a <> (TABLE u))",
            "CREATE DOMAIN d AS text DEFAULT (SELECT max(v) FROM t WHERE (id) = 1) CHECK (VALUE IN (TABLE u))",
            "ALTER DOMAIN d ADD CHECK (VALUE IN (SELECT max(v) FROM t WHERE (id) = 1) OR VALUE IN (TABLE u))",
            "CREATE UNIQUE INDEX i ON n ((a || (SELECT max(v) FROM t WHERE (id) = 1))) WHERE a <> (TABLE u)",
            "CREATE DOMAIN d AS (SELECT max(v) FROM t WHERE (id) = 1) CHECK (VALUE IN (TABLE u))",
            "CREATE VAULT s (SELECT max(v) FROM t WHERE (id) = 1) (TABLE u)",
            "DROP TABLE n (SELECT max(v) FROM t WHERE (id) = 1), (TABLE u)",
            "TRUNCATE n (SELECT max(v) FROM t WHERE (id) = 1), (TABLE u)",
        ] {
            assert_eq!(queries(sql), of(&["SELECT max(v) FROM t WHERE (id) = 1", "TABLE u"], false), "{sql}");
        }
        // One whose first branch has parentheses of its own is one query.
        let branches = "(SELECT 'a') UNION ALL SELECT v FROM t";
        for sql in [
            "CREATE TABLE n (id int, a text DEFAULT ({}))",
            "CREATE TABLE n (id int, a text[] DEFAULT ARRAY({}))",
            "CREATE TABLE n (id int, a text DEFAULT coalesce((({})), 'x'))",
            "ALTER TABLE n ADD COLUMN a text CHECK (a IN ({}))",
            "CREATE INDEX i ON n ((a || ({})))",
        ] {
            assert_eq!(queries(&sql.replace("{}", branches)), of(&[branches], false), "{sql}");
        }
        assert_eq!(queries("CREATE TABLE n (a int DEFAULT ((SELECT 1) + (SELECT 2)))"), of(&["SELECT 1", "SELECT 2"], false));
        assert_eq!(set("SELECT ARRAY((SELECT 'a') UNION ALL SELECT v FROM t)"), s(&[("t", AS)]));
        assert_eq!(queries("CREATE TABLE n AS SELECT f(a) FROM t"), of(&["SELECT f(a) FROM t"], true));
        for sql in [
            "CREATE TABLE n (id int DEFAULT (1), a text DEFAULT ' (SELECT 1)')",
            "CREATE FUNCTION f() RETURNS TABLE (a int) LANGUAGE sql AS 'SELECT 1'",
            "SELECT (SELECT 1)",
            "DROP TABLE n",
        ] {
            assert_eq!(queries(sql), of(&[], false), "{sql}");
        }
        assert!(is_declaration("ALTER TABLE t ALTER COLUMN a SET DEFAULT f()"));
        assert!(!is_declaration("CREATE TRIGGER table_t BEFORE INSERT ON t EXECUTE FUNCTION f()"));
        for sql in ["CREATE VAULT s (id int)", "/* a */ DROP TABLE n", "TRUNCATE n", "SELECT 1"] {
            assert!(!is_declaration(sql), "{sql}");
        }
    }

    /// `CREATE TABLE … AS SELECT` reads its source: ACCESS SHARE on it
    /// (B4; it used to be an empty set, so the source was never locked).
    ///
    /// Mutation: `is_create_table_as` answers false (the source drops out).
    #[test]
    fn create_table_as_locks_its_source() {
        assert_eq!(set("CREATE TABLE n AS SELECT * FROM t"), s(&[("t", AS)]));
        assert_eq!(set("CREATE TABLE n (a, b) AS SELECT a, b FROM t JOIN u ON t.id = u.id"), s(&[("t", AS), ("u", AS)]));
        assert_eq!(set("CREATE TEMP TABLE n AS (SELECT * FROM t WHERE x > 1)"), s(&[("t", AS)]));
        assert_eq!(set("CREATE TABLE n USING heap AS SELECT a, b FROM t"), s(&[("t", AS)]));
        assert_eq!(set("CREATE TABLE n (z) USING u WITH (c = 1) AS SELECT a, b FROM t"), s(&[("t", AS)]));
    }
}

#[cfg(test)]
mod cost {
    /// What one scan costs, for B3b's perf gate: run with `--release
    /// --ignored lock_set_cost --nocapture`.
    #[test]
    #[ignore]
    fn lock_set_cost() {
        for sql in [
            "INSERT INTO ins (id, v) VALUES (239, 8647)",
            "UPDATE acc SET balance = 70 WHERE id = 10",
            "SELECT d.balance FROM (SELECT balance FROM acc WHERE id = 5) d",
        ] {
            let n = 1_000_000;
            let started = std::time::Instant::now();
            let mut total = 0;
            for _ in 0..n {
                total += std::hint::black_box(super::statement_lock_set(std::hint::black_box(sql))).len();
            }
            let per = started.elapsed().as_nanos() as f64 / n as f64;
            let started = std::time::Instant::now();
            let mut hits = 0;
            for _ in 0..n {
                hits += std::hint::black_box(super::names_a_subquery(std::hint::black_box(sql))) as usize;
            }
            let per_probe = started.elapsed().as_nanos() as f64 / n as f64;
            println!("{per:7.1} ns scan, {per_probe:6.1} ns subquery probe  {sql}  ({total} {hits})");
        }
    }
}

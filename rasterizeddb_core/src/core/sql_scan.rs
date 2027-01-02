//! One quote-aware scanner for SQL text, and the normalisation that lets every
//! other scanner in the engine get away with knowing only standard strings.
//!
//! PostgreSQL has four ways to write a quoted run:
//!
//! * `'…'` — a standard string; `''` stands for one quote and a backslash is
//!   an ordinary character (`standard_conforming_strings` is on);
//! * `E'…'` — an escape string; a backslash escapes the character after it,
//!   so `\'` does *not* end the literal;
//! * `$tag$…$tag$` — a dollar-quoted string, inside which nothing is special;
//! * `"…"` — a quoted identifier; `""` stands for one quote.
//!
//! The engine has dozens of text scanners — clause splitters, keyword finders,
//! the tuple splitter, the comment stripper, the statement splitter, the
//! redaction and statistics normalisers — and nearly all of them know only the
//! first and the last. An escape string with an escaped quote inside therefore
//! ended early for all of them: `WHERE c LIKE E'it\'s%' ORDER BY id` read as a
//! literal `'it\'`, then the bare word `s%`, then a quote that swallowed the
//! `ORDER BY` — and the error named a column called `ORDER`.
//!
//! Teaching each scanner separately would leave the next one written to get it
//! wrong again. Instead [`normalize_string_literals`] rewrites escape strings
//! and dollar-quoted strings into the standard form they mean, once, where
//! statement text enters the engine. After that the only quoting any scanner
//! can meet is the one they all already handle. [`skip_quoted`] is the
//! scanner for code that sees text *before* that point, or that wants to be
//! right on its own. Comments get their one form there as well
//! ([`settled_comments`]).

use std::borrow::Cow;
use std::collections::HashMap;

/// A byte that continues an identifier. A quote or `$` right after one belongs
/// to (or follows) a name rather than opening something: `ELSE'x'` is the
/// keyword `ELSE` then a standard string, not an escape string.
#[inline]
pub fn is_identifier_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// `ix.indkey::text` and the catalogue's other vector columns cast to text,
/// as `array_to_string(ix.indkey, ' ')`: PostgreSQL's `int2vector` and
/// `oidvector` print their numbers apart by a space (`3 1`), and a catalogue
/// query splits them there (`string_to_array(ix.indkey::text, ' ')`). They
/// are arrays here, whose text is `{3,1}`. `None` when there is none.
pub fn vector_columns_as_text(sql: &str) -> Option<String> {
    const VECTORS: [&str; 6] = ["indkey", "indclass", "indoption", "indcollation", "proargtypes", "partattrs"];
    if !sql.contains("::") || !VECTORS.iter().any(|v| contains_ignore_ascii_case(sql, v.as_bytes())) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) || (i > 0 && is_identifier_byte(bytes[i - 1])) {
            i += 1;
            continue;
        }
        // A name, with the qualifier before it if it has one.
        let start = i;
        let mut end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let mut column = &sql[start..end];
        if bytes.get(end) == Some(&b'.') {
            let next = end + 1 + bytes[end + 1..].iter().take_while(|b| is_identifier_byte(**b)).count();
            column = &sql[end + 1..next];
            end = next;
        }
        i = end;
        if !VECTORS.iter().any(|v| column.eq_ignore_ascii_case(v)) {
            continue;
        }
        let Some(cast) = sql[end..].trim_start().strip_prefix("::") else {
            continue;
        };
        let cast = cast.trim_start();
        if !starts_with_keyword(cast, "text") {
            continue;
        }
        let cast_end = sql.len() - cast.len() + 4;
        out.push_str(&sql[copied..start]);
        out.push_str(&format!("array_to_string({}, ' ')", &sql[start..end]));
        copied = cast_end;
        i = cast_end;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Whether `text` begins with the keyword `keyword`, whatever its case, as a
/// whole word: `SELECT 1` and `select(1)` do, `selected_branches` does not.
///
/// What a scanner asks of the text after a `(` to tell a subquery from an
/// expression. Asked as a bare prefix (`starts_with("SELECT")`), a column
/// whose name begins with the keyword (`selected`, `selection`, `with_x`,
/// `values_n`) made `count(selected)` a subquery named "selected".
#[inline]
pub fn starts_with_keyword(text: &str, keyword: &str) -> bool {
    let (text, keyword) = (text.as_bytes(), keyword.as_bytes());
    text.len() >= keyword.len()
        && text[..keyword.len()].eq_ignore_ascii_case(keyword)
        && !text.get(keyword.len()).is_some_and(|b| is_identifier_byte(*b))
}

/// True when the `'` at `quote` opens an escape string: `E'…'` / `e'…'`, with
/// the `E` a word of its own rather than the end of an identifier.
#[inline]
pub fn is_escape_string_quote(bytes: &[u8], quote: usize) -> bool {
    quote >= 1
        && matches!(bytes[quote - 1], b'E' | b'e')
        && (quote < 2 || !(is_identifier_byte(bytes[quote - 2]) || bytes[quote - 2] == b'$'))
}

/// Index just past the string literal opening at `start` (or the end of the
/// text when it is unterminated). In an escape string a backslash escapes
/// whatever byte follows it.
pub fn string_literal_end(bytes: &[u8], start: usize, escapes: bool) -> usize {
    let mut i = start + 1;
    loop {
        let found = if escapes {
            memchr::memchr2(b'\'', b'\\', &bytes[i..])
        } else {
            memchr::memchr(b'\'', &bytes[i..])
        };
        let Some(p) = found else {
            return bytes.len();
        };
        i += p;
        if bytes[i] == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        // A quote: doubled, it is an escaped quote and the literal goes on.
        if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
            continue;
        }
        return i + 1;
    }
}

/// The catalogue spellings drivers and `psql` write, as this engine reads
/// them, outside quotes:
///
/// - a `pg_catalog.` qualifier dropped (`pg_catalog.format_type(…)`,
///   `::pg_catalog.text`): every built-in lives there, and a name resolves
///   to it unqualified;
/// - `OPERATOR(pg_catalog.~)` as the operator `~` it names;
/// - `COLLATE` dropped for the collations byte order already is (`"C"`,
///   `"POSIX"`, `"default"`, `pg_catalog.default`, `ucs_basic`); any other
///   is left, and refused as before;
/// - `pg_table_is_visible(…)`, `pg_type_is_visible(…)` and their like
///   ([`VISIBLE`]) as TRUE: everything here is in `public`, which is on every
///   search path;
/// - `::"char"` as `::text`, `::oid` as `::bigint` and `::name` as
///   `::varchar(63)`, the types those columns have here, the longest name one
///   holds; `CAST(x AS oid)` the same.
///
/// Borrowed when the text holds none of them.
fn catalog_qualifiers(sql: &str) -> Cow<'_, str> {
    let has = |needle: &[u8]| contains_ignore_ascii_case(sql, needle);
    if !(has(b"pg_catalog.") || has(b"operator(") || has(b"collate") || has(b"_is_visible") || has(b"\"char\"")
        || (sql.contains("::") && (has(b"::oid") || has(b"::name") || has(b"::xid") || has(b"::cid")))
        || (has(b"cast") && [b" as oid".as_slice(), b" as name", b" as xid", b" as cid"].into_iter().any(has)))
    {
        return Cow::Borrowed(sql);
    }
    let bytes = sql.as_bytes();
    let at = |i: usize, word: &str| bytes.len() - i >= word.len() && bytes[i..i + word.len()].eq_ignore_ascii_case(word.as_bytes());
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    // Whether the name at `i` starts a word: after a non-identifier byte, or
    // where a dropped qualifier ended.
    let mut word_start = true;
    // Whether each bracket open here is a `CAST(`'s, the innermost last.
    let mut brackets: Vec<bool> = Vec::new();
    while i < bytes.len() {
        let boundary = word_start || (i > 0 && !ident(bytes[i - 1]) && bytes[i - 1] != b'.');
        // The type that ends a `CAST(x AS type)`.
        if boundary
            && brackets.last() == Some(&true)
            && let Some(ty) = catalogue_type(sql, i)
            && ends_a_cast(&sql[i + ty.name.len()..])
            && after_as(&out)
        {
            // (Before the ` AS`.)
            let operand = out.trim_end();
            let here = ty.over(operand[..operand.len() - 2].trim_end());
            out.push_str(here);
            i += ty.name.len();
            word_start = false;
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            out.push_str(&sql[i..end]);
            i = end.max(i + 1);
            word_start = false;
            continue;
        }
        if boundary && at(i, "pg_catalog.") && bytes.get(i + 11).is_some_and(|&b| ident(b) || b == b'"') {
            i += 11;
            word_start = true;
            continue;
        }
        if boundary && at(i, "operator") {
            let open = i + 8 + sql[i + 8..].len() - sql[i + 8..].trim_start().len();
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = sql[open..].find(')').map(|c| open + c)
            {
                let op = sql[open + 1..close].trim();
                let op = op.strip_prefix("pg_catalog.").or_else(|| op.strip_prefix("PG_CATALOG.")).unwrap_or(op);
                out.push(' ');
                out.push_str(op.trim());
                out.push(' ');
                i = close + 1;
                word_start = true;
                continue;
            }
        }
        if boundary && at(i, "collate") && bytes.get(i + 7).is_some_and(|&b| b.is_ascii_whitespace()) {
            let rest = &sql[i + 7..];
            let name_at = i + 7 + rest.len() - rest.trim_start().len();
            let name_end = if bytes.get(name_at) == Some(&b'"') {
                quoted_end(bytes, name_at, b'"')
            } else {
                let mut e = name_at;
                while e < bytes.len() && (ident(bytes[e]) || bytes[e] == b'.') {
                    e += 1;
                }
                e
            };
            let name = sql[name_at..name_end].trim_matches('"').to_ascii_lowercase();
            if matches!(name.as_str(), "c" | "posix" | "default" | "pg_catalog.default" | "ucs_basic") {
                i = name_end;
                word_start = true;
                continue;
            }
        }
        if boundary {
            let visible = if at(i, "pg_") { VISIBLE.iter().find(|w| at(i, w)).copied() } else { None };
            if let Some(word) = visible {
                let open = i + word.len() + sql[i + word.len()..].len() - sql[i + word.len()..].trim_start().len();
                if bytes.get(open) == Some(&b'(')
                    && let Some(close) = matching_paren_at(bytes, open)
                {
                    out.push_str("TRUE");
                    i = close + 1;
                    word_start = false;
                    continue;
                }
            }
        }
        if at(i, "::") {
            let rest = &sql[i + 2..];
            let mut ty_at = i + 2 + rest.len() - rest.trim_start().len();
            // `::pg_catalog.oid`, as psql's `\gdesc` writes it.
            if at(ty_at, "pg_catalog.") && catalogue_type(sql, ty_at + 11).is_some() {
                ty_at += 11;
            }
            if let Some(ty) = catalogue_type(sql, ty_at) {
                if matches!(ty.name, "oid" | "xid" | "cid") {
                    without_sign(&mut out);
                }
                let here = ty.over(out.trim_end());
                out.push_str("::");
                out.push_str(here);
                i = ty_at + ty.name.len();
                word_start = false;
                continue;
            }
        }
        match bytes[i] {
            b'(' => {
                let word = out.trim_end();
                let start = word.len().wrapping_sub(4);
                brackets.push(
                    word.as_bytes().get(start..).is_some_and(|w| w.eq_ignore_ascii_case(b"cast"))
                        && !word.as_bytes()[..start].last().copied().is_some_and(is_identifier_byte),
                );
            }
            b')' => {
                brackets.pop();
            }
            _ => {}
        }
        let ch = sql[i..].chars().next().expect("in bounds");
        word_start = !(ident(bytes[i]) || bytes[i] == b'.');
        out.push(ch);
        i += ch.len_utf8();
    }
    Cow::Owned(out)
}

/// A type of the catalogues' columns, and the one that stands for it here.
#[derive(Clone, Copy)]
struct CatalogueType {
    name: &'static str,
    here: &'static str,
}

impl CatalogueType {
    /// What stands for it as the type `operand` is cast to: a `"char"` has
    /// one byte, which only a constant of no more is known to be.
    fn over(self, operand: &str) -> &'static str {
        let bytes = operand.as_bytes();
        let one = match bytes {
            [.., b'\'', b'\'', _, b'\''] => false,
            [.., b'\'', b, b'\''] => b.is_ascii() && *b != b'\'',
            _ => operand.ends_with("''") && !operand.ends_with("'''"),
        };
        if self.name.starts_with('"') && !one { "varchar(1)" } else { self.here }
    }
}

/// `out`, which ends in a constant that is cast to `oid`, with one below zero
/// as the number PostgreSQL makes of it: `(-1)::oid` and `'-1'::oid` are
/// 4294967295.
fn without_sign(out: &mut String) {
    let text = out.trim_end();
    let (open, inner) = match text.strip_suffix(')') {
        Some(inner) => ('(', inner),
        None => match text.strip_suffix('\'') {
            Some(inner) => ('\'', inner),
            None => return,
        },
    };
    let digits = inner.len() - inner.bytes().rev().take_while(u8::is_ascii_digit).count();
    let Some(before) = inner[..digits].strip_suffix('-').and_then(|before| before.strip_suffix(open)) else { return };
    // Not a call's argument, nor the end of a longer string.
    if before.ends_with(|c: char| c == '\'' || c == '"' || c.is_alphanumeric() || c == '_') {
        return;
    }
    // A name with a space after it calls a function too: `abs (-1)::oid`.
    const BEFORE: [&str; 19] = [
        "select", "distinct", "all", "and", "or", "not", "in", "between", "when", "then", "else", "case", "by", "where", "on", "having",
        "from", "returning", "limit",
    ];
    let word = before.trim_end().rsplit(|c: char| !(c.is_alphanumeric() || c == '_' || c == '"')).next().unwrap_or_default();
    if open == '(' && !word.is_empty() && !word.starts_with(|c: char| c.is_ascii_digit()) && !BEFORE.iter().any(|w| word.eq_ignore_ascii_case(w)) {
        return;
    }
    if let Ok(below) = inner[digits - 1..].parse::<i32>() {
        let at = before.len();
        out.truncate(at);
        out.push_str(&format!("({})", below as u32));
    }
}

/// The one of them named at `at`.
fn catalogue_type(sql: &str, at: usize) -> Option<CatalogueType> {
    const TYPES: [CatalogueType; 6] = [
        CatalogueType { name: "\"char\"", here: "text" },
        CatalogueType { name: "oid", here: "bigint" },
        CatalogueType { name: "xid", here: "bigint" },
        CatalogueType { name: "cid", here: "bigint" },
        CatalogueType { name: "xid8", here: "bigint" },
        CatalogueType { name: "name", here: "varchar(63)" },
    ];
    let rest = sql.as_bytes().get(at..)?;
    let goes_on = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    TYPES.into_iter().find(|ty| {
        let n = ty.name.len();
        rest.get(..n).is_some_and(|w| w.eq_ignore_ascii_case(ty.name.as_bytes()))
            && (ty.name.starts_with('"') || !rest.get(n).copied().is_some_and(goes_on))
    })
}

/// Whether `rest`, the text after a type's name, is the bracket that closes a
/// `CAST(`, or that after the marks of an array of it: `oid[]`, `oid[3][]`.
fn ends_a_cast(rest: &str) -> bool {
    let mut rest = rest.trim_start();
    while let Some(inner) = rest.strip_prefix('[') {
        let inner = inner.trim_start_matches(|c: char| c.is_ascii_digit() || c.is_ascii_whitespace());
        let Some(after) = inner.strip_prefix(']') else { return false };
        rest = after.trim_start();
    }
    rest.starts_with(')')
}

/// Whether `out`, the text before a name, ends in `AS` and a space.
fn after_as(out: &str) -> bool {
    let words = out.trim_end();
    let before = words.len().wrapping_sub(2);
    words.len() < out.len()
        && words.as_bytes().get(before..).is_some_and(|w| w.eq_ignore_ascii_case(b"as"))
        && !words.as_bytes()[..before].last().copied().is_some_and(is_identifier_byte)
}

/// The first pass over every statement's text: [`catalog_qualifiers`], then
/// the spellings management tools write which no later reader takes. Each
/// pass looks for one cheap mark first and leaves a statement without it
/// untouched.
pub fn catalog_syntax(sql: &str) -> Cow<'_, str> {
    let mut text = catalog_qualifiers(sql);
    for pass in [
        call_names_unquoted as fn(&str) -> Option<String>,
        spaced_select_lists,
        reg_type_casts,
        nested_with_queries,
        crate::core::rql::cte::settle_client_with,
        schema_qualified_columns,
        scalar_functions_as_relations,
        whole_row_json,
        catalogue_shapes,
    ] {
        if let Some(rewritten) = pass(&text) {
            text = Cow::Owned(rewritten);
        }
    }
    text
}

/// Two spellings of psql's: `pg_available_extensions() ae` (`\dx`), a
/// relation here as it is without the parentheses, and `p.proargtypes[0]`
/// (`\df f int`), an `oidvector`, whose text is kept here.
fn catalogue_shapes(sql: &str) -> Option<String> {
    let extensions = contains_ignore_ascii_case(sql, b"pg_available_extensions");
    if !extensions && !contains_ignore_ascii_case(sql, b"proargtypes") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let mut start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        if word.eq_ignore_ascii_case("pg_available_extensions") {
            let Some(rest) = sql[i..].trim_start().strip_prefix('(').and_then(|r| r.trim_start().strip_prefix(')')) else { continue };
            let after = rest.trim_start();
            let next: String = after.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
            const NO_ALIAS: [&str; 14] = [
                "WHERE", "ORDER", "GROUP", "HAVING", "LIMIT", "OFFSET", "UNION", "EXCEPT", "INTERSECT", "JOIN", "LEFT", "ON", "INNER", "CROSS",
            ];
            let aliased = after.starts_with('"') || !next.is_empty() && !NO_ALIAS.iter().any(|w| next.eq_ignore_ascii_case(w));
            let alias = if aliased { "" } else { " pg_available_extensions" };
            let end = sql.len() - rest.len();
            edits.push((start..end, format!("(SELECT name, default_version, comment FROM pg_available_extensions){alias}")));
            i = end;
        } else if word.eq_ignore_ascii_case("proargtypes") {
            let Some(rest) = sql[i..].strip_prefix('[') else { continue };
            let Some((at, rest)) = rest.split_once(']') else { continue };
            let Ok(at) = at.trim().parse::<u16>() else { continue };
            if start > 0 && bytes[start - 1] == b'.' {
                start = sql[..start - 1].bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
            }
            let end = sql.len() - rest.len();
            let name = &sql[start..i];
            edits.push((start..end, format!("CAST(nullif(split_part({name}, ' ', {}), '') AS bigint)", u32::from(at) + 1)));
            i = end;
        }
    }
    (!edits.is_empty()).then(|| put_in(sql, edits))
}

/// `text` with each of `edits`, parts of it that are apart, in any order, as
/// the text beside it. In one pass: put in one at a time, each moves all that
/// follows it, which a text of a hundred thousand calls takes minutes for.
pub(crate) fn put_in(text: &str, mut edits: Vec<(std::ops::Range<usize>, String)>) -> String {
    crate::core::cancel::text_read(text.len());
    edits.sort_by_key(|(span, _)| span.start);
    let written = edits.iter().map(|(_, value)| value.len()).sum::<usize>();
    let mut out = String::with_capacity(text.len() + written);
    let mut copied = 0usize;
    for (span, value) in &edits {
        if span.start < copied {
            continue;
        }
        out.push_str(&text[copied..span.start]);
        out.push_str(value);
        copied = span.end;
    }
    out.push_str(&text[copied..]);
    out
}

/// `sql` with each `(start, end, text)` put in; the edits may come in any
/// order. `None` when two of them overlap.
fn with_edits(sql: &str, mut edits: Vec<(usize, usize, String)>) -> Option<String> {
    // (A few letters may stand for every column of a derived table.)
    let written = edits.iter().map(|e| e.2.len()).fold(sql.len(), usize::saturating_add);
    crate::core::stack_limit::must_fit_text(crate::core::stack_limit::most_text(sql.len()), written);
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0usize;
    for (start, end, text) in edits {
        if start < copied || end < start {
            return None;
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `"substring"(name, 3)`, `pg_catalog."count"(*)`: a function's name in
/// quotes, as DBeaver's constraint reader writes every call, without them.
/// A quoted lower-case name is the same name bare, and the functions are
/// looked up by the bare one ("function '"substring"' is not supported
/// yet"; with no FROM the call was taken for a column).
///
/// Only a name directly before `(` that is a call: not a relation with a
/// column list (`INSERT INTO "left"(a)`, `REFERENCES "t"(id)`, `AS "x"(a)`),
/// and not a reserved word, which is a name only in quotes.
fn call_names_unquoted(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    // Words a relation's (or another object's) name follows.
    const NAMES_AN_OBJECT: &[&str] = &[
        "INTO", "TABLE", "EXISTS", "REFERENCES", "COPY", "ONLY", "AS", "WITH", "RECURSIVE", "UPDATE", "TRUNCATE",
        "ANALYZE", "ANALYSE", "VACUUM", "INDEX", "ADD", "COLUMN", "CONSTRAINT", "KEY", "TYPE", "VIEW",
    ];
    let ddl = starts_with_keyword(sql.trim_start(), "CREATE");
    let names_a_function = |name: &str, before: &str| {
        name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && name != "char"
            && !RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(name))
            && !NAMES_AN_OBJECT.iter().any(|w| before.eq_ignore_ascii_case(w))
            && !(ddl && before.eq_ignore_ascii_case("ON"))
            // (The routine of `pg_temp` it makes is told by the whole of its name.)
            && !(ddl
                && name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX)
                && ["FUNCTION", "PROCEDURE"].iter().any(|w| before.eq_ignore_ascii_case(w)))
    };
    // Looked for from each quote before a `(`, so that the `INSERT INTO "t"
    // ("a")` an ORM writes for every row is not read word by word.
    let candidate = memchr::memchr_iter(b'"', bytes).any(|close| {
        if bytes[close + 1..].iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'(') {
            return false;
        }
        let Some(open) = memchr::memrchr(b'"', &bytes[..close]) else { return false };
        // Back over the name's qualifiers to the word before it.
        let mut at = open;
        while at > 0 && bytes[at - 1] == b'.' {
            let part = at - 1;
            at = if part > 0 && bytes[part - 1] == b'"' {
                memchr::memrchr(b'"', &bytes[..part - 1]).unwrap_or(0)
            } else {
                bytes[..part].iter().rposition(|b| !is_identifier_byte(*b)).map_or(0, |p| p + 1)
            };
        }
        let head = sql[..at].trim_end();
        let word = head.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
        names_a_function(&sql[open + 1..close], &head[word..])
    });
    if !candidate {
        return None;
    }
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    // The word before the name being read, a qualified name counted as one.
    let mut before = "";
    let mut last = "";
    // Where `"pg_catalog".` stands, once read: the bare form is dropped before
    // this pass, and the quoted one goes with the call it qualifies.
    let mut catalog: Option<(usize, usize)> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let quoted = bytes[i] == b'"';
        if !quoted {
            if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                last = "";
                i = end.max(i + 1);
                continue;
            }
            if !is_identifier_byte(bytes[i]) {
                if !bytes[i].is_ascii_whitespace() && bytes[i] != b'.' {
                    last = "";
                }
                i += 1;
                continue;
            }
        }
        let start = i;
        let end = if quoted {
            quoted_end(bytes, i, b'"').max(i + 1).min(bytes.len())
        } else {
            let mut j = i;
            while j < bytes.len() && is_identifier_byte(bytes[j]) {
                j += 1;
            }
            j
        };
        if start == 0 || bytes[start - 1] != b'.' {
            before = std::mem::take(&mut last);
        }
        if quoted {
            last = "";
            let name = sql.get(start + 1..end.saturating_sub(1)).unwrap_or("");
            let called = bytes[end..].iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'(');
            if called && names_a_function(name, before) {
                let from = catalog.filter(|(_, dot)| dot + 1 == start).map_or(start, |(from, _)| from);
                edits.push((from, end, name.to_string()));
            }
            let qualifies = name == "pg_catalog" && bytes.get(end) == Some(&b'.') && (start == 0 || bytes[start - 1] != b'.');
            catalog = qualifies.then_some((start, end));
        } else {
            last = &sql[start..end];
        }
        i = end;
    }
    if edits.is_empty() { None } else { with_edits(sql, edits) }
}

/// `SELECT(count(id) > 0) FROM t` and `SELECT*FROM t` with the space every
/// reader of a select list looks for: written inside a subquery (Metabase,
/// Django), it was "Not a SELECT query".
fn spaced_select_lists(sql: &str) -> Option<String> {
    if !(contains_ignore_ascii_case(sql, b"select(") || contains_ignore_ascii_case(sql, b"select*")) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let word = (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.'))
            && bytes.len() - i > 6
            && bytes[i..i + 6].eq_ignore_ascii_case(b"SELECT")
            && matches!(bytes[i + 6], b'(' | b'*');
        if word {
            edits.push((i + 6, i + 6, " ".to_string()));
            i += 6;
            continue;
        }
        i += 1;
    }
    if edits.is_empty() { None } else { with_edits(sql, edits) }
}

/// The string functions a relation's or a type's name is built with.
const BUILDS_A_NAME: &[&str] = &["format", "quote_ident", "concat", "concat_ws", "lower", "upper"];

/// The text of `expr` where it is made of constants alone and calls nothing
/// but the string functions names are built with; `None` for anything else.
fn constant_name_text(expr: &str) -> Option<String> {
    let (toks, _) = crate::core::rql::lock_set::tokens_spanned(expr);
    for tok in &toks {
        if let crate::core::rql::lock_set::Tok::Word { text, quoted } = tok
            && (*quoted || !BUILDS_A_NAME.iter().any(|f| f.eq_ignore_ascii_case(text)))
        {
            return None;
        }
    }
    let parsed = crate::core::rql::expr::parse(expr, &[]).ok()?;
    let value = crate::core::rql::expr::eval(&parsed, &crate::core::row::row::Row::default(), &[]).ok()?;
    (!value.is_null()).then(|| crate::core::rql::expr::as_text(&value))
}

/// `CAST(format('%I.%I', 'public', 'customers') AS regclass)`: a computed
/// operand cast to `regclass` or `regtype`. A constant one becomes the
/// literal it computes (`'public.customers'::regclass`), which the catalogue
/// rewrite reads as the name or the oid the place asks for; any other the
/// `(…)::regclass` [`computed_reg_casts`] reads. A column's is `c::regclass`,
/// and `CAST(CAST(c AS regclass) AS text)` (SQLAlchemy's reads of a table's
/// columns) `c::regclass::text`. A literal's and a number's alone are left as
/// written: they are read already.
fn reg_type_casts(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"regclass") && !contains_ignore_ascii_case(sql, b"regtype") {
        return None;
    }
    if !contains_ignore_ascii_case(sql, b"cast") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let word = (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.'))
            && bytes.len() - i > 4
            && bytes[i..i + 4].eq_ignore_ascii_case(b"CAST")
            && !is_identifier_byte(bytes[i + 4]);
        if !word {
            i += 1;
            continue;
        }
        let open = i + 4 + (sql[i + 4..].len() - sql[i + 4..].trim_start().len());
        if bytes.get(open) != Some(&b'(') {
            i += 4;
            continue;
        }
        let Some(close) = matching_close(sql, open) else { return None };
        let inner = &sql[open + 1..close];
        let text = inner.trim_start();
        // (`'"' || n || '"'` and `'t'::text` only begin with one.)
        let literal = text.starts_with(|c: char| c == '$' || c.is_ascii_digit())
            || (text.starts_with('\'')
                && skip_quoted(text.as_bytes(), 0)
                    .is_some_and(|end| text.get(end..).is_some_and(|rest| starts_with_keyword(rest.trim_start(), "AS"))));
        match if literal { None } else { reg_type_cast(inner) } {
            Some(text) => {
                edits.push((i, close + 1, text));
                i = close + 1;
            }
            None => i = open + 1,
        }
    }
    if edits.is_empty() { None } else { with_edits(sql, edits) }
}

/// One `CAST(inner)` of [`reg_type_casts`] in the `::` spelling: to
/// `regclass` or `regtype`, or such a value on to its oid or its text.
/// `None` when it is another cast.
fn reg_type_cast(inner: &str) -> Option<String> {
    let at = crate::core::rql::join::find_keyword(inner, "AS", 0)?;
    let operand = inner[..at].trim();
    let target = inner[at + 2..].trim().trim_matches('"').to_ascii_lowercase();
    let Some(target) = ["regclass", "regtype"].into_iter().find(|t| *t == target) else {
        let target = match target.as_str() {
            // As `::oid` is written (`catalog_qualifiers`).
            "oid" | "bigint" => "bigint",
            "text" | "varchar" => "text",
            _ => return None,
        };
        let value = if starts_with_keyword(operand, "CAST") && operand.ends_with(')') {
            let open = operand.find('(')?;
            if !operand[4..open].trim().is_empty() || matching_close(operand, open)? + 1 != operand.len() {
                return None;
            }
            reg_type_cast(&operand[open + 1..operand.len() - 1])?
        } else {
            operand.to_string()
        };
        let lower = value.to_ascii_lowercase();
        return (lower.ends_with("::regclass") || lower.ends_with("::regtype")).then(|| format!("{value}::{target}"));
    };
    let nested = reg_type_casts(operand);
    let operand = nested.as_deref().unwrap_or(operand);
    let builds = operand.contains("||")
        || (operand.ends_with(')')
            && BUILDS_A_NAME
                .iter()
                .any(|f| starts_with_keyword(operand, f) && operand[f.len()..].trim_start().starts_with('(')));
    if builds {
        return Some(match constant_name_text(operand) {
            Some(name) => format!("'{}'::{target}", name.replace('\'', "''")),
            None => format!("({operand})::{target}"),
        });
    }
    // A name, a literal or one call as it is; an expression in parentheses.
    let bytes = operand.as_bytes();
    let name_end = operand.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.' || c == '"')).unwrap_or(operand.len());
    let simple = name_end == operand.len()
        || (bytes[0] == b'\'' && skip_quoted(bytes, 0) == Some(operand.len()))
        || (name_end > 0 && bytes[name_end] == b'(' && matching_close(operand, name_end)? + 1 == operand.len());
    Some(if simple { format!("{operand}::{target}") } else { format!("({operand})::{target}") })
}

/// The functions that say whether an object is found without its schema.
const VISIBLE: &[&str] = &[
    "pg_table_is_visible",
    "pg_function_is_visible",
    "pg_type_is_visible",
    "pg_collation_is_visible",
    "pg_operator_is_visible",
    "pg_opclass_is_visible",
    "pg_opfamily_is_visible",
    "pg_conversion_is_visible",
    "pg_statistics_obj_is_visible",
    "pg_ts_config_is_visible",
    "pg_ts_dict_is_visible",
    "pg_ts_parser_is_visible",
    "pg_ts_template_is_visible",
];

/// A `WITH` query standing where a value or a condition's subquery does,
/// `(WITH c AS (SELECT 1 AS a) SELECT a FROM c)`, `EXISTS (WITH …)`,
/// `x IN (WITH …)`, `ARRAY(WITH RECURSIVE …)`, as the query it introduces
/// over derived tables: `(SELECT a FROM (SELECT 1 AS a) c)`. The readers of
/// such a subquery look for its `SELECT`, its columns and the outer columns
/// it reads, and saw those of the `WITH`'s first body ("must select exactly
/// one column", "EXISTS must contain a SELECT"). An outer column a body
/// reads stays where the correlated passes find it.
///
/// A definition that recurses, renames its columns or reads an earlier one
/// keeps its `WITH` inside the derived table, where one is read already. A
/// `WITH` in a `FROM` list, a branch of a set operation, a view's or a CTE's
/// body is left as written, and so is one that writes, and one whose body
/// draws random values and is read twice, which must see the same rows.
fn nested_with_queries(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let opens_a_with = |open: usize| {
        let inner = &bytes[open + 1..];
        let at = inner.iter().position(|b| !b.is_ascii_whitespace()).unwrap_or(inner.len());
        inner.len() - at > 4 && inner[at..at + 4].eq_ignore_ascii_case(b"WITH") && !is_identifier_byte(inner[at + 4])
    };
    if !memchr::memchr_iter(b'(', bytes).any(opens_a_with) {
        return None;
    }
    let head = sql.trim_start();
    let first = head.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    let read = head.starts_with('(')
        || ["SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE", "EXPLAIN"]
            .iter()
            .any(|w| first.eq_ignore_ascii_case(w))
        || (first.eq_ignore_ascii_case("CREATE")
            && head[first.len()..]
                .split_whitespace()
                .next()
                .is_some_and(|w| ["TABLE", "TEMP", "TEMPORARY", "UNLOGGED"].iter().any(|k| w.eq_ignore_ascii_case(k))));
    if !read {
        return None;
    }
    let mut text: Option<String> = None;
    // Outermost first; what one leaves inside is found by the next pass.
    for _ in 0..32 {
        let Some(next) = first_nested_with(text.as_deref().unwrap_or(sql)) else { break };
        text = Some(next);
    }
    text
}

/// [`nested_with_queries`] for the first such subquery.
fn first_nested_with(sql: &str) -> Option<String> {
    use crate::core::rql::lock_set::{is_kw, tokens_spanned, Tok};
    let (toks, spans) = tokens_spanned(sql);
    let set_word = |t: &Tok<'_>| ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| is_kw(t, w));
    for i in 1..toks.len() {
        if toks[i] != Tok::Punct('(') || !toks.get(i + 1).is_some_and(|t| is_kw(t, "WITH")) {
            continue;
        }
        let open = spans[i].start;
        let earlier = i.checked_sub(2).map(|k| &toks[k]);
        let value_place = match &toks[i - 1] {
            Tok::Punct(',') => !crate::core::rql::subquery::after_comma_in_from_list(sql, open),
            Tok::Punct(c) => !matches!(*c, ')' | ']' | '.' | ';'),
            t if is_kw(t, "FROM") => earlier.is_some_and(|e| is_kw(e, "DISTINCT")),
            t if is_kw(t, "ALL") || is_kw(t, "DISTINCT") => !earlier.is_some_and(set_word),
            t => [
                "SELECT", "WHERE", "AND", "OR", "NOT", "EXISTS", "IN", "ANY", "SOME", "ARRAY", "THEN", "ELSE", "WHEN",
                "CASE", "ON", "HAVING", "BETWEEN", "LIKE", "ILIKE", "BY", "LIMIT", "OFFSET", "RETURNING", "SET",
                // Not a value, but run a row of the items before it at a time
                // as one is.
                "LATERAL",
            ]
            .iter()
            .any(|w| is_kw(t, w)),
        };
        if !value_place {
            continue;
        }
        let Some(close) = matching_close(sql, open) else { continue };
        if let Some(query) = with_over_derived_tables(sql[open + 1..close].trim()) {
            return Some(format!("{}({}){}", &sql[..open], query, &sql[close + 1..]));
        }
    }
    None
}

/// Whether `r`, a relation `text` reads, is the `WITH` item `name`, which is
/// that name exactly (`cte::split_with`). `text` may not be folded yet: a bare
/// `Q` is the item `q`, and `"Q"` is not.
fn reads_item(text: &str, r: &crate::core::rql::lock_set::RelationRef, name: &str) -> bool {
    let written = &text[r.span.clone()];
    if written.starts_with('"') {
        // One name whole: `"public"."q"` is a table's.
        return r.name == name && quoted_end(written.as_bytes(), 0, b'"') == written.len();
    }
    !written.contains('.') && r.name.to_ascii_lowercase() == name
}

/// `WITH a AS (…), b AS (…) SELECT …` as its SELECT with each definition it
/// reads in the FROM list's place. `None` for one this leaves as written.
pub(crate) fn with_over_derived_tables(query: &str) -> Option<String> {
    use crate::core::rql::lock_set::relation_references;
    let (defs, rest) = crate::core::rql::cte::split_with(query).ok()??;
    let reads = |text: &str| {
        let t = text.trim_start();
        t.starts_with('(') || ["SELECT", "WITH", "VALUES"].iter().any(|w| starts_with_keyword(t, w))
    };
    if !reads(&rest) || starts_with_keyword(rest.trim_start(), "WITH") || !defs.iter().all(|d| reads(&d.body)) {
        return None;
    }
    // A `WITH` further in that gives one of the names again hides it there:
    // which one a reference means is not told apart here.
    let named_again = |text: &str| {
        crate::core::rql::views::cte_names(text).iter().any(|n| defs.iter().any(|d| d.name.eq_ignore_ascii_case(n)))
    };
    let twice = defs.iter().enumerate().any(|(i, d)| defs[..i].iter().any(|e| e.name == d.name));
    if twice || named_again(&rest) || defs.iter().any(|d| named_again(&d.body)) {
        return None;
    }
    let name_of = |d: &crate::core::rql::cte::CteDef| {
        let plain = d.name.bytes().all(is_identifier_byte) && !d.name.bytes().any(|b| b.is_ascii_uppercase());
        if plain { d.name.clone() } else { crate::core::rql::views::quote_ident(&d.name) }
    };
    let refers = |text: &str, d: &crate::core::rql::cte::CteDef| -> usize {
        relation_references(text)
            .iter()
            .filter(|r| reads_item(text, r, &d.name))
            .count()
    };
    const DRAWN: &[&[u8]] = &[b"random(", b"gen_random", b"uuid_generate", b"uuidv", b"clock_timestamp", b"nextval", b"rdb_signal_backend"];
    let mut drawn: Vec<bool> = Vec::with_capacity(defs.len());
    for (i, d) in defs.iter().enumerate() {
        // Its own, or by a definition it reads.
        let draws = DRAWN.iter().any(|f| contains_ignore_ascii_case(&d.body, f))
            || defs[..i].iter().zip(&drawn).any(|(e, drawn)| *drawn && refers(&d.body, e) > 0);
        drawn.push(draws);
        if draws {
            let uses = refers(&rest, d) + defs[i + 1..].iter().map(|l| refers(&l.body, d)).sum::<usize>();
            if uses > 1 {
                return None;
            }
        }
    }
    // Each definition in a relation's place, an earlier one's among them. One
    // that reads an earlier one is a WITH there, which runs each once; where
    // the query reads a row around it, the earlier one stands in its own FROM
    // list's place, since nothing gives a WITH there that row.
    let around = crate::core::rql::cte::reads_around(query);
    let mut in_place: Vec<String> = Vec::with_capacity(defs.len());
    // What the references hold together, before it is put into one text.
    let most = crate::core::stack_limit::most_text(query.len());
    let written = std::cell::Cell::new(0usize);
    let with_earlier = |body: &str, earlier: &[String]| -> Option<String> {
        let mut edits = Vec::new();
        for r in relation_references(body) {
            let Some(k) = defs[..earlier.len()].iter().position(|e| reads_item(body, &r, &e.name)) else { continue };
            let alias = if r.aliased { String::new() } else { format!(" {}", name_of(&defs[k])) };
            written.set(written.get() + earlier[k].len());
            crate::core::stack_limit::must_fit_text(most, written.get());
            edits.push((r.span.start, r.span.end, format!("{}{alias}", earlier[k])));
        }
        with_edits(body, edits)
    };
    let derived = |k: usize, earlier: &[String]| -> String {
        let d = &defs[k];
        let own = d.recursive && refers(&d.body, d) > 0;
        let plain = around || !defs[..k].iter().any(|e| refers(&d.body, e) > 0);
        if d.columns.is_none() && !own && plain {
            if let Some(body) = with_earlier(&d.body, earlier) {
                return format!("({body})");
            }
        }
        let items: Vec<String> = defs[..=k]
            .iter()
            .map(|e| format!("{} AS ({})", e.head(), e.body))
            .collect();
        let recursive = if d.recursive { "RECURSIVE " } else { "" };
        format!("(WITH {recursive}{} SELECT * FROM {})", items.join(", "), name_of(d))
    };
    for k in 0..defs.len() {
        let text = derived(k, &in_place);
        // Each reference holds a copy of what it reads.
        if text.len() > 1 << 20 {
            return None;
        }
        in_place.push(text);
    }
    let mut edits = Vec::new();
    for r in relation_references(&rest) {
        let Some(k) = defs.iter().position(|d| reads_item(&rest, &r, &d.name)) else { continue };
        let alias = if r.aliased { String::new() } else { format!(" {}", name_of(&defs[k])) };
        written.set(written.get() + in_place[k].len());
        crate::core::stack_limit::must_fit_text(most, written.get());
        edits.push((r.span.start, r.span.end, format!("{}{alias}", in_place[k])));
    }
    with_edits(rest.trim_end().trim_end_matches(';'), edits)
}

/// `"public"."customers"."state"`, as Metabase writes every column, as
/// `"customers"."state"`: the readers of a column take a relation's label
/// and a name, and read the first two parts as one label ("unknown relation
/// 'public"."customers'").
///
/// Only a column: a name in a relation's place (`db.public.t`) and a call
/// are left. The schema has to be `public` or one the statement writes that
/// relation with, so a reference to another schema's table stays the error
/// it is; two schemas' tables of one name are left as written.
fn schema_qualified_columns(sql: &str) -> Option<String> {
    use crate::core::rql::lock_set::{relation_references, tokens_spanned, word_text, Tok};
    let bytes = sql.as_bytes();
    // Two dots with one name between them, before any tokenizing.
    let mut previous: Option<usize> = None;
    let candidate = memchr::memchr_iter(b'.', bytes).any(|at| {
        previous.replace(at).is_some_and(|p| {
            at > p + 1
                && !bytes[p + 1].is_ascii_digit()
                && bytes[p + 1..at].iter().all(|b| is_identifier_byte(*b) || *b == b'"')
        })
    });
    if !candidate || !three_part_name(bytes) {
        return None;
    }
    let first = sql.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    if !(sql.trim_start().starts_with('(')
        || ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "EXPLAIN"].iter().any(|w| first.eq_ignore_ascii_case(w)))
    {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let name = |at: usize| -> Option<String> {
        match toks.get(at)? {
            Tok::Word { text, quoted: true } => Some(word_text(text, true)),
            Tok::Word { text, .. } => Some(text.to_ascii_lowercase()),
            _ => None,
        }
    };
    let dot = |at: usize| toks.get(at) == Some(&Tok::Punct('.'));
    let relations: Vec<(std::ops::Range<usize>, Option<(String, String)>)> = relation_references(sql)
        .into_iter()
        .map(|r| {
            let start = spans.iter().position(|s| s.start == r.span.start);
            let written = start.and_then(|at| {
                (dot(at + 1) && spans.get(at + 2).is_some_and(|s| s.end == r.span.end)).then(|| Some((name(at)?, name(at + 2)?)))?
            });
            (r.span, written)
        })
        .collect();
    let mut edits = Vec::new();
    let mut i = 0usize;
    while i < toks.len() {
        let starts = !(i > 0 && dot(i - 1)) && dot(i + 1) && dot(i + 3);
        let (Some(schema), Some(table), true) = (name(i), name(i + 2), starts) else {
            i += 1;
            continue;
        };
        let column = matches!(toks.get(i + 4), Some(Tok::Word { .. } | Tok::Punct('*')));
        let more = dot(i + 5) || toks.get(i + 5) == Some(&Tok::Punct('('));
        let at = spans[i].start;
        let relation = relations.iter().any(|(span, _)| span.contains(&at));
        // The schemas the statement writes a relation of this name with.
        let schemas: Vec<&String> =
            relations.iter().filter_map(|(_, w)| w.as_ref()).filter(|w| w.1 == table).map(|w| &w.0).collect();
        let known = schema == "public" || !schemas.is_empty();
        if column && !more && !relation && known && schemas.iter().all(|s| **s == schema) {
            edits.push((at, spans[i + 2].start, String::new()));
        }
        i += 5;
    }
    if edits.is_empty() { None } else { with_edits(sql, edits) }
}

/// Whether a name of three parts stands in `bytes` outside its strings: a
/// value such as `'www.example.com'` in an INSERT is none.
fn three_part_name(bytes: &[u8]) -> bool {
    // The dot a name has followed without a break since.
    let mut dot: Option<usize> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i = quoted_end(bytes, i, b'"').max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            dot = None;
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'.' {
            if dot.is_some_and(|p| i > p + 1) {
                return true;
            }
            dot = bytes.get(i + 1).is_some_and(|b| !b.is_ascii_digit()).then_some(i);
        } else if !is_identifier_byte(bytes[i]) {
            dot = None;
        }
        i += 1;
    }
    false
}

/// `FROM string_to_array('a,b', ',') s`: a function of one value read as a
/// relation, as the one row of one column it is there: `(SELECT
/// string_to_array('a,b', ',') AS s) s`. The set-returning ones are
/// `table_functions`', a `CREATE FUNCTION`'s own its body's, and the
/// session's values `session_values`'; none of those is touched. One whose
/// arguments read a column of an item before it (`FROM t, lower(t.a) x`) is
/// the `LATERAL` subquery it means. `CAST(1 AS int)`, `EXTRACT(…)` and
/// `current_date`, which have no parentheses or words between them, are such
/// functions too.
fn scalar_functions_as_relations(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    // A name right after FROM or JOIN and right before a parenthesis.
    let called = |open: usize| {
        let head = sql[..open].trim_end();
        let name_at = head.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
        let before = head[..name_at].trim_end().as_bytes();
        name_at < head.len()
            && before.len() >= 4
            && [&b"FROM"[..], b"JOIN", b"LATERAL"]
                .iter()
                .any(|w| before.len() >= w.len() && before[before.len() - w.len()..].eq_ignore_ascii_case(w))
    };
    // Or right after a comma, past the first FROM.
    let listed = |from: usize| {
        let after_comma = |open: usize| {
            let head = sql[..open].trim_end();
            let name_at = head.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
            name_at < head.len() && head[..name_at].trim_end().ends_with(',')
        };
        memchr::memchr_iter(b'(', &bytes[from..]).any(|at| after_comma(from + at))
    };
    let values = contains_ignore_ascii_case(sql, b"current_")
        || contains_ignore_ascii_case(sql, b"localtime")
        || contains_ignore_ascii_case(sql, b"session_user");
    if !values
        && !memchr::memchr_iter(b'(', bytes).any(called)
        && !memchr::memchr2_iter(b'f', b'F', bytes)
            .find(|&at| bytes.get(at..at + 4).is_some_and(|w| w.eq_ignore_ascii_case(b"FROM")))
            .is_some_and(listed)
    {
        return None;
    }
    const NOT_HERE: &[&str] = &["now", "version"];
    const SPELLED: &[&str] = &["cast", "extract", "gen_random_uuid", "uuidv4", "uuidv7"];
    const VALUES: &[&str] = &[
        "current_date", "current_time", "current_timestamp", "current_user", "current_role", "current_catalog", "current_schema",
        "session_user", "localtime", "localtimestamp",
    ];
    // Drawn from once, as the one row is.
    const OF_A_SEQUENCE: &[&str] = &["nextval", "currval", "setval", "lastval"];
    let mut edits = Vec::new();
    let mut found = crate::core::rql::lock_set::function_references(sql);
    if values {
        // (Quoted, it is a relation's name.)
        found.extend(crate::core::rql::lock_set::relation_references(sql).into_iter().filter(|r| {
            !r.is_written() && VALUES.iter().any(|v| sql[r.span.clone()].eq_ignore_ascii_case(v))
        }));
    }
    // Those of `ROWS FROM (…)` are read there as the calls they are
    // (`table_functions`).
    let together = rows_from_items(sql);
    found.retain(|f| !together.contains(&f.span.start));
    for f in found {
        let call = &sql[f.span.clone()];
        let lower = f.name.to_ascii_lowercase();
        if !call.get(..f.name.len()).is_some_and(|w| w.eq_ignore_ascii_case(&f.name))
            || (NOT_HERE.contains(&lower.as_str()) && !(lower == "now" && f.aliased))
            || lower.starts_with("__")
            || crate::core::rql::table_functions::next_item(&format!("SELECT 1 FROM {call}")).is_some()
        {
            continue;
        }
        let constant = |text: &str| crate::core::rql::expr::parse(text, &[]).is_ok();
        let mut lateral = "";
        if OF_A_SEQUENCE.contains(&lower.as_str()) {
            let arguments = call[f.name.len()..].trim().trim_start_matches('(').trim_end_matches(')').trim();
            if !arguments.is_empty() && !split_top_level(arguments, b',').into_iter().all(constant) {
                continue;
            }
        } else if !crate::core::rql::expr::is_function(&lower) && !SPELLED.contains(&lower.as_str()) && !VALUES.contains(&lower.as_str()) {
            continue;
        } else if !constant(call) {
            // (`LATERAL lower(t.a) x` says it already.)
            let before = sql[..f.span.start].trim_end();
            let last = before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("");
            if (before.ends_with(',') || last.eq_ignore_ascii_case("JOIN")) && names_a_column(call) {
                lateral = "LATERAL ";
            }
        }
        let tail = &sql[f.span.end..];
        let mut after = tail.trim_start();
        let mut aliased = f.aliased;
        let ordinality = starts_with_keyword(after, "WITH") && starts_with_keyword(after[4..].trim_start(), "ORDINALITY");
        if ordinality {
            after = after[4..].trim_start()["ORDINALITY".len()..].trim_start();
            aliased = crate::core::rql::lock_set::function_references(&format!("SELECT 1 FROM f() {after}")).first().is_some_and(|f| f.aliased);
        } else if starts_with_keyword(after, "WITH") {
            continue;
        }
        let quoted = |name: &str| if name.starts_with('"') { name.to_string() } else { name.to_ascii_lowercase() };
        let mut numbered = if ordinality { ", 1::bigint AS ordinality".to_string() } else { String::new() };
        if !aliased {
            let (end, space) = if ordinality { (sql.len() - after.len(), " ") } else { (f.span.end, "") };
            // `CAST(1 AS int)` is called `int4`, `TRIM(x)` `btrim`.
            let own = crate::core::rql::distinct_on::figure_name(call);
            let name = if own == lower && !VALUES.contains(&lower.as_str()) { own } else { crate::core::rql::views::quote_ident(&own) };
            edits.push((f.span.start, end, format!("{lateral}(SELECT {call} AS {name}{numbered}) {name}{space}")));
            continue;
        }
        // `[AS] alias [(column)]`.
        let named = if starts_with_keyword(after, "AS") { after[2..].trim_start() } else { after };
        let len = if named.starts_with('"') {
            quoted_end(named.as_bytes(), 0, b'"').min(named.len())
        } else {
            named.bytes().position(|b| !is_identifier_byte(b)).unwrap_or(named.len())
        };
        let alias = quoted(&named[..len]);
        if alias.is_empty() {
            continue;
        }
        let list = named[len..].trim_start();
        let alias_end = sql.len() - named.len() + len;
        let (column, end) = if list.starts_with('(') {
            let Some(close) = matching_close(list, 0) else { continue };
            let mut column = list[1..close].trim();
            if ordinality && let Some((value, number)) = column.split_once(',') {
                if number.contains([',', '"']) {
                    continue;
                }
                numbered = format!(", 1::bigint AS {}", number.trim());
                column = value.trim();
            }
            if column.is_empty() || column.contains([',', ' ']) {
                continue;
            }
            (quoted(column), sql.len() - list.len() + close + 1)
        } else {
            (alias.clone(), alias_end)
        };
        edits.push((f.span.start, end, format!("{lateral}(SELECT {call} AS {column}{numbered}) {alias}")));
    }
    if edits.is_empty() { None } else { with_edits(sql, edits) }
}

/// Where each item of the `ROWS FROM (a(…), b(…))`s of `sql` begins.
fn rows_from_items(sql: &str) -> Vec<usize> {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
    if !contains_ignore_ascii_case(sql, b"rows") {
        return Vec::new();
    }
    let (toks, spans) = tokens_spanned(sql);
    let mut starts = Vec::new();
    for i in 0..toks.len() {
        if !is_kw(&toks[i], "ROWS")
            || !toks.get(i + 1).is_some_and(|t| is_kw(t, "FROM"))
            || toks.get(i + 2) != Some(&Tok::Punct('('))
        {
            continue;
        }
        let mut depth = 0usize;
        for at in i + 2..toks.len() {
            match toks[at] {
                Tok::Punct('(' | '[') => depth += 1,
                Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
                _ => {}
            }
            if depth == 0 {
                break;
            }
            if depth == 1 && matches!(toks[at], Tok::Punct('(' | ',')) {
                starts.extend(spans.get(at + 1).map(|span| span.start));
            }
        }
    }
    starts
}

/// Whether `text` has a word that may be a column: one that is no call, no
/// type and none of the language's own.
fn names_a_column(text: &str) -> bool {
    use crate::core::rql::lock_set::{tokens_spanned, Tok};
    let (toks, _) = tokens_spanned(text);
    (0..toks.len()).any(|i| {
        let after = |what: char| toks.get(i + 1) == Some(&Tok::Punct(what));
        let follows = |what: char| i > 0 && toks[i - 1] == Tok::Punct(what);
        match &toks[i] {
            Tok::Word { quoted: true, .. } => !after('('),
            Tok::Word { text, .. } => {
                !after('(')
                    && !follows(':')
                    && !(i > 0 && matches!(&toks[i - 1], Tok::Word { text, quoted: false } if text.eq_ignore_ascii_case("AS")))
                    && !["AS", "FROM", "NULL", "TRUE", "FALSE", "AND", "OR", "NOT", "IS", "IN"].iter().any(|w| text.eq_ignore_ascii_case(w))
            }
            _ => false,
        }
    })
}

/// `SELECT row_to_json(t) FROM (SELECT a, b FROM …) t`: the row of a derived
/// table, as its columns by name (`__rdb_record_json('a', t.a, 'b', t.b)`,
/// what `row_to_json(row(…))` is written as too).
///
/// Only where the derived table is all its query reads: beside an outer join
/// a missing row is NULL and not an object of NULLs. And only where its list
/// names every column: `*` and a table's own row stay refused, since the
/// columns a role may read are not known here.
fn whole_row_json(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    const CALL: &str = "row_to_json";
    if !contains_ignore_ascii_case(sql, CALL.as_bytes()) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut opens: Vec<usize> = Vec::new();
    let mut edits = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => opens.push(i),
            b')' => {
                opens.pop();
            }
            _ => {}
        }
        let word = is_identifier_byte(bytes[i]) && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.'));
        if !word || !starts_with_keyword(&sql[i..], CALL) {
            i += 1;
            continue;
        }
        let start = i;
        i += CALL.len();
        let open = i + sql[i..].len() - sql[i..].trim_start().len();
        if bytes.get(open) != Some(&b'(') {
            continue;
        }
        let Some(close) = matching_close(sql, open) else { return None };
        let row = sql[open + 1..close].trim();
        if row.is_empty() || row.as_bytes()[0].is_ascii_digit() || !row.bytes().all(is_identifier_byte) {
            continue;
        }
        // The query the call stands in.
        let (from, to) = opens
            .iter()
            .rev()
            .find(|&&o| starts_with_keyword(sql[o + 1..].trim_start(), "SELECT"))
            .map_or(Some((0, sql.len())), |&o| matching_close(sql, o).map(|c| (o + 1, c)))?;
        let query = &sql[from..to];
        // Read again for each call.
        crate::core::cancel::text_read(query.len());
        // Each branch of a set operation has a FROM of its own, and the first
        // is not the one a later branch's call reads.
        if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| find_keyword(query, k, 0).is_some()) {
            continue;
        }
        let Some(list_at) = find_keyword(query, "FROM", 0).map(|f| f + 4) else { continue };
        let list_end = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
            .iter()
            .filter_map(|k| find_keyword(query, k, list_at))
            .min()
            .unwrap_or(query.len());
        let list = query[list_at..list_end].trim().trim_end_matches(';').trim_end();
        if !list.starts_with('(') {
            continue;
        }
        let Some(end) = matching_close(list, 0) else { continue };
        let alias = list[end + 1..].trim();
        let alias = if starts_with_keyword(alias, "AS") { alias[2..].trim_start() } else { alias };
        if !alias.eq_ignore_ascii_case(row) {
            continue;
        }
        // One row of the outer query's values, which `rql::whole_rows` writes
        // without the derived table.
        if find_keyword(&list[1..end], "FROM", 0).is_none() {
            continue;
        }
        let Some(columns) = crate::core::rql::join_using::derived_columns(&list[1..end]) else { continue };
        // A column by the row's name is that column, not the row.
        // (A column without a name, or two of one: `rql::whole_rows`.)
        let unnamed = |c: &str| matches!(c, "?column?" | "true" | "false" | "null") || c.as_bytes().first().is_none_or(u8::is_ascii_digit);
        if columns.iter().enumerate().any(|(n, c)| unnamed(c) || c.eq_ignore_ascii_case(row) || columns[..n].contains(c)) {
            continue;
        }
        let fields: Vec<String> = columns
            .iter()
            .map(|c| {
                let bare = c.bytes().all(|b| is_identifier_byte(b) && !b.is_ascii_uppercase()) && !c.as_bytes()[0].is_ascii_digit();
                let name = if bare { c.clone() } else { crate::core::rql::views::quote_ident(c) };
                format!("'{}', {row}.{name}", shown_spaces(c).replace('\'', "''"))
            })
            .collect();
        // A whole select item keeps the function's name.
        let before = sql[from..start].trim_end();
        let after = sql[close + 1..to].trim_start();
        let in_list = start < from + list_at && opens.last().map_or(from == 0, |&o| o + 1 == from);
        // With its name after the cast (`rql::whole_rows`).
        if from == 0 && in_list && after.starts_with("::") {
            continue;
        }
        let last_word = &before[before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1)..];
        let item = in_list
            && (before.ends_with(',') || last_word.eq_ignore_ascii_case("SELECT"))
            && (after.starts_with(',') || starts_with_keyword(after, "FROM"));
        let label = if item { " AS row_to_json" } else { "" };
        edits.push((start, close + 1, format!("__rdb_record_json({}){label}", fields.join(", "))));
        i = close + 1;
    }
    if edits.is_empty() { None } else { with_edits(sql, edits) }
}

/// The index of the parenthesis closing the one at `open`, past quotes.
pub(crate) fn matching_paren_at(bytes: &[u8], open: usize) -> Option<usize> {
    let mut depth = 0i32;
    let mut i = open;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    crate::core::cancel::text_read(i - open);
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    crate::core::cancel::text_read(bytes.len().saturating_sub(open));
    None
}

/// `[NOT] EXISTS (SELECT … [WHERE c])` whose `SELECT` reads no relation, as
/// the truth value it is: `TRUE` (`FALSE`) with no `WHERE`, else `((c) IS
/// TRUE)` (`IS NOT TRUE`), `c` reading the outer row as it did. A `SELECT`
/// with no `FROM` yields one row when its condition is true and none
/// otherwise (NULL is not true). Every `EXISTS` path wanted a relation
/// ("the SELECT inside EXISTS has no FROM clause", 42601), so `WHERE NOT
/// EXISTS (SELECT 1 WHERE $1 = 2)` failed whatever `$1` was.
///
/// One over an `INTERSECT` or an `EXCEPT` is over the derived table of its
/// rows. Of the rest only that shape is rewritten, an allowlist: a select list calling no
/// function (an aggregate yields a row whatever the condition, a
/// set-returning function any number) and holding no subquery, and no
/// clause but `WHERE` (`LIMIT 0`, `HAVING` and a set operation change the
/// count). Anything else is left as written, to be refused as before.
pub fn from_less_exists(sql: &str) -> Option<String> {
    crate::core::stack_limit::must();
    if !contains_ignore_ascii_case(sql, b"EXISTS") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end;
            continue;
        }
        let word = i + 6 <= bytes.len()
            && bytes[i..i + 6].eq_ignore_ascii_case(b"EXISTS")
            && (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && bytes.get(i + 6).is_none_or(|b| !is_identifier_byte(*b));
        if !word {
            i += 1;
            continue;
        }
        let mut open = i + 6;
        while open < bytes.len() && bytes[open].is_ascii_whitespace() {
            open += 1;
        }
        let Some(close) = (bytes.get(open) == Some(&b'(')).then(|| matching_close(sql, open)).flatten() else {
            i += 6;
            continue;
        };
        let Some(condition) = from_less_condition(&sql[open + 1..close]) else {
            // What `INTERSECT` and `EXCEPT` leave, no branch says alone: the
            // rows of the whole, as a derived table's. Correlated, only the
            // first branch was asked.
            let inner = sql[open + 1..close].trim();
            let whole = (starts_with_keyword(inner, "SELECT") || inner.starts_with('('))
                && ["INTERSECT", "EXCEPT"].iter().any(|k| crate::core::rql::join::find_keyword(inner, k, 0).is_some());
            if whole {
                let inner = from_less_exists(inner).map_or(Cow::Borrowed(inner), Cow::Owned);
                out.push_str(&sql[copied..open]);
                out.push_str(&format!("({})", rows_of_a_set(&inner)));
                copied = close + 1;
                i = close + 1;
                continue;
            }
            i += 6;
            continue;
        };
        // A `NOT` before it is the negation of this test, absorbed.
        let head = sql[copied..i].trim_end_matches(|c: char| c.is_ascii_whitespace());
        let negated = head.len() >= 3
            && head.as_bytes()[head.len() - 3..].eq_ignore_ascii_case(b"NOT")
            && (head.len() == 3 || !is_identifier_byte(head.as_bytes()[head.len() - 4]));
        let start = if negated { copied + head.len() - 3 } else { i };
        out.push_str(&sql[copied..start]);
        match condition {
            None => out.push_str(if negated { "FALSE" } else { "TRUE" }),
            Some(condition) => {
                // An `EXISTS` inside the condition, rewritten as well.
                let condition = from_less_exists(condition).map_or(Cow::Borrowed(condition), Cow::Owned);
                out.push_str("((");
                out.push_str(&condition);
                out.push_str(if negated { ") IS NOT TRUE)" } else { ") IS TRUE)" });
            }
        }
        copied = close + 1;
        i = close + 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// For [`from_less_exists`]: a row for each of the set operation `inner`. Two
/// columns of one name (`SELECT 1, 1 EXCEPT …`), which no derived table may
/// have, are given names of their own.
fn rows_of_a_set(inner: &str) -> String {
    use crate::core::rql::join::find_keyword;
    let plain = format!("SELECT 1 FROM ({inner}) AS __set");
    // (An `ORDER BY` reads the names it has.)
    if !starts_with_keyword(inner, "SELECT") || find_keyword(inner, "ORDER", 0).is_some() {
        return plain;
    }
    let list_at = "SELECT".len();
    let list_end = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|kw| find_keyword(inner, kw, list_at))
        .min()
        .unwrap_or(inner.len());
    let list = &inner[list_at..list_end];
    let width = split_top_level(list, b',').len();
    if width < 2 {
        return plain;
    }
    if let Some(items) = crate::core::rql::outer_columns::select_items(list) {
        let names: std::collections::HashSet<&str> = items.iter().map(|(name, _)| name.as_str()).collect();
        if names.len() == items.len() {
            return plain;
        }
    }
    let names: Vec<String> = (1..=width).map(|n| format!("__c{n}")).collect();
    derived_column_lists(&format!("{plain}({})", names.join(", "))).unwrap_or(plain)
}

/// For [`from_less_exists`]: `Some(None)` when `inner` is a `SELECT` with
/// neither `FROM` nor `WHERE` (one row), `Some(Some(c))` when its only clause
/// is `WHERE c`, `None` for anything else.
fn from_less_condition(inner: &str) -> Option<Option<&str>> {
    use crate::core::rql::join::find_keyword;
    let inner = inner.trim();
    if !starts_with_keyword(inner, "SELECT") {
        return None;
    }
    const CLAUSES: [&str; 13] = [
        "FROM", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "WINDOW",
        "INTO", "FOR",
    ];
    if CLAUSES.iter().any(|k| find_keyword(inner, k, 0).is_some()) {
        return None;
    }
    let where_at = find_keyword(inner, "WHERE", 0);
    let items = inner["SELECT".len()..where_at.unwrap_or(inner.len())].trim();
    // `SELECT *` with no table is PostgreSQL's error; a call or a subquery
    // may yield other than one row. Aggregates alone (`SELECT count(*) WHERE
    // false`) yield one row whatever the condition.
    const AGGREGATES: [&str; 16] = [
        "count", "sum", "avg", "min", "max", "bool_and", "bool_or", "every", "string_agg", "array_agg", "json_agg",
        "jsonb_agg", "bit_and", "bit_or", "bit_xor", "any_value",
    ];
    let b = items.as_bytes();
    let mut calls = 0usize;
    let mut aggregates = 0usize;
    for p in (0..b.len()).filter(|p| b[*p] == b'(') {
        let before = items[..p].trim_end();
        if !before.as_bytes().last().is_some_and(|c| is_identifier_byte(*c) || *c == b'"') {
            continue;
        }
        calls += 1;
        let name_at = before.bytes().rposition(|c| !is_identifier_byte(c)).map_or(0, |at| at + 1);
        if AGGREGATES.iter().any(|a| before.as_bytes()[name_at..].eq_ignore_ascii_case(a.as_bytes())) {
            aggregates += 1;
        }
    }
    if items.is_empty() || items == "*" || contains_ignore_ascii_case(items, b"SELECT") {
        return None;
    }
    if calls > 0 {
        return (calls == aggregates).then_some(None);
    }
    match where_at {
        None => Some(None),
        Some(at) => {
            let condition = inner[at + "WHERE".len()..].trim();
            (!condition.is_empty()).then_some(Some(condition))
        }
    }
}

/// `ARRAY(SELECT x FROM … [ORDER BY o])`, the array constructor over a
/// subquery, as `COALESCE((SELECT array_agg(x ORDER BY o) FROM …), '{}'::text[])`:
/// the same elements in the same order, and the empty array (not NULL) for
/// no rows. A subquery with its own `LIMIT`, `OFFSET`, `DISTINCT`, grouping
/// or set operation is aggregated over as a derived table instead. As a
/// scalar subquery it is correlated where it reads the outer row, which the
/// correlated pass then joins. It was "a subquery used as a value returned 2
/// rows".
///
/// The column of a `*` is not known here: it is given a name by a column list
/// ([`ARRAY_OF_ALL`]), which is written out where tables are known
/// (`rql::table_column_lists`).
pub fn array_subqueries(sql: &str) -> Cow<'_, str> {
    if !contains_ignore_ascii_case(sql, b"array") {
        return Cow::Borrowed(sql);
    }
    let mut text = sql.to_string();
    let mut changed = false;
    // Innermost first is not needed: each pass rewrites the first one and
    // the result is scanned again, an inner one included.
    for _ in 0..32 {
        let Some(next) = rewrite_first_array_subquery(&text) else { break };
        text = next;
        changed = true;
    }
    if changed { Cow::Owned(text) } else { Cow::Borrowed(sql) }
}

/// The derived table an `ARRAY(…)` subquery is aggregated from.
pub(crate) const ARRAY_ALIAS: &str = "__arr";
/// What follows one whose select list is a `*`.
pub(crate) const ARRAY_OF_ALL: &str = "AS __arr(__arr_v)";

/// Whether an `ARRAY(SELECT …)` left by [`array_subqueries`] selects other
/// than one column.
pub(crate) fn array_of_columns(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, b"array")
        && first_array_subquery(sql).is_some_and(|(at, close)| {
            let inner = sql[at + "ARRAY".len()..close].trim_start().trim_start_matches('(').trim();
            array_aggregate(inner).is_none()
        })
}

fn rewrite_first_array_subquery(sql: &str) -> Option<String> {
    let (at, close) = first_array_subquery(sql)?;
    let inner = sql[at + "ARRAY".len()..close].trim_start().trim_start_matches('(').trim();
    let replacement = array_aggregate(inner)?;
    Some(format!("{}{}{}", &sql[..at], replacement, &sql[close + 1..]))
}

/// The first `ARRAY(SELECT …)`: where its word is, and where it closes.
fn first_array_subquery(sql: &str) -> Option<(usize, usize)> {
    let bytes = sql.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let word_start = i == 0 || !(ident(bytes[i - 1]) || bytes[i - 1] == b'.');
        if word_start && bytes.len() - i >= 5 && bytes[i..i + 5].eq_ignore_ascii_case(b"ARRAY") && !bytes.get(i + 5).is_some_and(|&b| ident(b)) {
            let after = &sql[i + 5..];
            let open = i + 5 + (after.len() - after.trim_start().len());
            if bytes.get(open) == Some(&b'(') && let Some(close) = matching_paren_at(bytes, open) {
                let inner = sql[open + 1..close].trim();
                if ["SELECT", "VALUES", "TABLE"].iter().any(|w| starts_with_keyword(inner, w)) {
                    return Some((i, close));
                }
            }
        }
        i += 1;
    }
    None
}

/// A select list's `DISTINCT` or `DISTINCT ON (…)`, with a space after it, and
/// what is selected.
fn distinct_apart(list: &str) -> (String, &str) {
    if !starts_with_keyword(list, "DISTINCT") {
        return (String::new(), list);
    }
    let mut rest = list["DISTINCT".len()..].trim_start();
    if starts_with_keyword(rest, "ON") {
        let open = rest.len() - rest["ON".len()..].trim_start().len();
        if let Some(close) = matching_close(rest, open).filter(|_| rest[open..].starts_with('(')) {
            rest = rest[close + 1..].trim_start();
        }
    }
    (list[..list.len() - rest.len()].trim_end().to_string() + " ", rest)
}

/// `(a, b) = (VALUES (1, 2))`, `v > (VALUES (3))`: a `VALUES` that is an
/// operand, as the `SELECT` it means; one row where a condition, an item of
/// a select list or an argument stands (`WHERE (VALUES (true))`), as that row;
/// and the rows a test reads (`x IN (VALUES (1), (2))`, `EXISTS (VALUES (1))`)
/// as those of a query. `None` where there is none.
pub(crate) fn values_operands(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"values") {
        return None;
    }
    // After these an expression stands. (Not after `FROM` and a set
    // operator, whose `VALUES` is a list of rows.)
    const CONDITION: &[&str] = &["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "WHEN", "THEN", "ELSE", "SELECT"];
    // What stands before a parenthesis and is no function's name.
    const NO_CALL: &[&str] = &[
        "IN", "EXISTS", "ANY", "SOME", "ALL", "AS", "FROM", "JOIN", "LATERAL", "USING", "VALUES", "INTO", "WITH", "BY", "UNION",
        "INTERSECT", "EXCEPT", "SETS", "CHECK", "DISTINCT", "OVER", "FILTER", "MATERIALIZED", "LIMIT", "OFFSET",
    ];
    const ENDS_A_LIST: &[&str] = &["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "INTO"];
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut before = 0u8;
    // The word before, where nothing but blanks follows it, and what stands
    // before that; and for each parenthesis open, whether a select list is
    // read in it, and whether it holds a call's arguments.
    let mut word: &str = "";
    let mut before_word = 0u8;
    let mut listing = vec![false];
    let mut calls = vec![false];
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            before = 0;
            word = "";
            continue;
        }
        if is_identifier_byte(bytes[i]) {
            let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            before_word = before;
            word = if before == b'.' { "" } else { &sql[i..end] };
            if let Some(list) = listing.last_mut() {
                *list = word.eq_ignore_ascii_case("SELECT") || *list && !ENDS_A_LIST.iter().any(|w| word.eq_ignore_ascii_case(w));
            }
            before = bytes[end - 1];
            i = end;
            continue;
        }
        let is = |words: &[&str]| words.iter().any(|w| word.eq_ignore_ascii_case(w));
        // Asked where a `VALUES` is opened alone: an `INSERT` of many rows
        // comes by here with each byte of them.
        if bytes[i] == b'(' && starts_with_keyword(sql[i + 1..].trim_start(), "VALUES") {
            let compared = b"=<>+-*/|%".contains(&before);
            let in_list = listing.last() == Some(&true) && (before == b',' || is(&["SELECT"]));
            let argument = calls.last() == Some(&true) && (before == b',' || before == b'(');
            let counted = is(&["LIMIT", "OFFSET"]);
            let exists = is(&["EXISTS"]);
            let tested = is(&["IN"]) || is(&["ANY", "SOME", "ALL"]) && b"=<>".contains(&before_word);
            let operand = compared || in_list || argument || counted || exists || tested || is(CONDITION);
            let close = if operand { matching_close(sql, i) } else { None };
            if let Some(close) = close {
                let rows = sql[i + 1..close].trim()["VALUES".len()..].trim();
                if let Some(end) = matching_close(rows, 0).filter(|_| rows.starts_with('(')) {
                    let row = rows[1..end].trim();
                    let width = split_top_level(row, b',').len();
                    let alone = rows[end + 1..].trim().is_empty();
                    let mut query = if exists {
                        format!("(SELECT 1 FROM (VALUES {rows}) AS __values)")
                    } else if !alone || tested {
                        let names: Vec<String> = (1..=width).map(|n| format!("column{n}")).collect();
                        format!("(SELECT {} FROM (VALUES {rows}) AS __values)", names.join(", "))
                    } else if compared || counted || in_list && width != 1 {
                        format!("(SELECT {row})")
                    } else {
                        format!("({row})")
                    };
                    // An item with no name of its own has the row's.
                    let after = sql[close + 1..].trim_start();
                    let ends = after.is_empty() || after.starts_with([',', ')', ';']) || ENDS_A_LIST.iter().any(|w| starts_with_keyword(after, w));
                    if in_list && width == 1 && ends {
                        query.push_str(" AS column1");
                    }
                    edits.push((i..close + 1, query));
                    i = close + 1;
                    before = b')';
                    word = "";
                    continue;
                }
            }
        }
        match bytes[i] {
            b'(' => {
                listing.push(false);
                calls.push(!word.is_empty() && !is(NO_CALL) && !is(CONDITION));
            }
            b')' if listing.len() > 1 => {
                listing.pop();
                calls.pop();
            }
            _ => {}
        }
        if !bytes[i].is_ascii_whitespace() {
            before = bytes[i];
            word = "";
        }
        i += 1;
    }
    (!edits.is_empty()).then(|| put_in(sql, edits))
}

/// What the one item of an `ARRAY(…)` subquery is called where it has no name
/// that matters.
const ARRAY_ITEM: &str = "__arr_v";

/// The name the one item `expr` of `query` goes by in the derived table it is
/// aggregated from: its own where the `ORDER BY` may sort by that, which it
/// does by an alias, and in a set operation by the column.
fn array_item_name(query: &str, expr: &str, alias: Option<String>, is_set_operation: bool) -> String {
    use crate::core::rql::join::find_keyword;
    let Some(order) = find_keyword(query, "ORDER", 0) else { return ARRAY_ITEM.to_string() };
    let plain = |name: &str| !name.is_empty() && !name.as_bytes()[0].is_ascii_digit() && name.bytes().all(is_identifier_byte);
    let column = || is_set_operation.then(|| last_name_segment(expr).to_string()).filter(|_| expr.split('.').all(plain));
    let sorts_by = |name: &str| {
        split_top_level(&query[order + "ORDER".len()..], b',').iter().enumerate().any(|(n, key)| {
            let key = key.trim();
            let key = if n == 0 && starts_with_keyword(key, "BY") { key["BY".len()..].trim_start() } else { key };
            starts_with_keyword(key, name)
        })
    };
    alias.or_else(column).filter(|name| plain(name) && sorts_by(name)).unwrap_or_else(|| ARRAY_ITEM.to_string())
}

/// The aggregate an `ARRAY(…)` subquery is.
fn array_aggregate(query: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let whole = |query: &str| {
        Some(format!("COALESCE((SELECT array_agg(__arr_v) FROM ({query}) {ARRAY_OF_ALL}), '{{}}'::text[])"))
    };
    if starts_with_keyword(query, "VALUES") {
        return whole(&format!("SELECT * FROM ({query}) AS __values"));
    }
    if starts_with_keyword(query, "TABLE") {
        return whole(&format!("SELECT * FROM {}", query["TABLE".len()..].trim()));
    }
    // Where the first branch of a set operation ends, if there is one.
    let set_at = ["UNION", "INTERSECT", "EXCEPT"].iter().filter_map(|k| find_keyword(query, k, 0)).min();
    let from = match find_keyword(query, "FROM", 0).filter(|f| set_at.is_none_or(|s| *f < s)) {
        Some(from) => from,
        None => {
            // A first select list with no FROM — `ARRAY(SELECT 2 UNION ALL
            // SELECT 1 ORDER BY 1)`, `ARRAY(SELECT 1)` — read as the
            // aggregate over the whole query, its one item named. It was
            // taken for a scalar subquery ("returned 2 rows, but must
            // return at most one").
            let end = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH"]
                .iter()
                .filter_map(|k| find_keyword(query, k, 0))
                .chain(set_at)
                .min()
                .unwrap_or(query.len());
            let (distinct, list) = distinct_apart(query[6..end].trim());
            let items = split_top_level(list, b',');
            if items.len() != 1 {
                return None;
            }
            let (expr, alias) = crate::core::rql::lexer_query::split_alias(items[0].trim());
            let name = array_item_name(query, expr.trim(), alias, set_at.is_some());
            let aliased = format!("SELECT {distinct}{} AS {name} {}", expr.trim(), &query[end..]);
            return Some(format!("COALESCE((SELECT array_agg({name}) FROM ({aliased}) __arr), '{{}}'::text[])"));
        }
    };
    let (distinct, list) = distinct_apart(query[6..from].trim());
    let items = split_top_level(list, b',');
    if items.len() != 1 {
        return None;
    }
    if items[0].trim() == "*" || items[0].trim().ends_with(".*") {
        return whole(query);
    }
    let (expr, alias) = crate::core::rql::lexer_query::split_alias(items[0].trim());
    let name = array_item_name(query, expr.trim(), alias, set_at.is_some());
    // (One sorted by the item's own name is, too: an aggregate knows no such
    // name.)
    let complex = name != ARRAY_ITEM || ["LIMIT", "OFFSET", "FETCH", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT", "DISTINCT", "WINDOW"]
        .iter()
        .any(|k| find_keyword(query, k, 0).is_some());
    if complex {
        let aliased = format!("SELECT {distinct}{} AS {name} {}", expr.trim(), &query[from..]);
        return Some(format!("COALESCE((SELECT array_agg({name}) FROM ({aliased}) __arr), '{{}}'::text[])"));
    }
    let body = &query[from..];
    let (rest, order) = match find_keyword(body, "ORDER BY", 0) {
        Some(o) => (&body[..o], Some(body[o + "ORDER BY".len()..].trim())),
        None => (body, None),
    };
    let aggregate = match order {
        Some(o) => {
            // `ORDER BY 1` names the one select item. Inside the aggregate a
            // bare 1 is a constant and sorts nothing, so the order was lost.
            let keys: Vec<String> = split_top_level(o, b',')
                .iter()
                .map(|key| {
                    let key = key.trim();
                    let digits = key.bytes().take_while(u8::is_ascii_digit).count();
                    if &key[..digits] == "1" && !key[digits..].starts_with(|c: char| c == '.' || is_identifier_byte(c as u8)) {
                        format!("({}){}", expr.trim(), &key[digits..])
                    } else {
                        key.to_string()
                    }
                })
                .collect();
            format!("array_agg({} ORDER BY {})", expr.trim(), keys.join(", "))
        }
        None => format!("array_agg({})", expr.trim()),
    };
    Some(format!("COALESCE((SELECT {aggregate} {}), '{{}}'::text[])", rest.trim()))
}

/// Whether `item` calls an aggregate (`max(…)`, `count(*)`, …) outside
/// quotes: the item of a select list that makes it one aggregate row.
pub(crate) fn contains_aggregate_call(item: &str) -> bool {
    const AGGREGATES: &[&str] = &[
        "count", "sum", "avg", "min", "max", "array_agg", "string_agg", "bool_and", "bool_or", "every",
        "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "stddev", "stddev_pop", "stddev_samp",
        "variance", "var_pop", "var_samp", "bit_and", "bit_or", "bit_xor", "any_value", "xmlagg",
    ];
    let bytes = item.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if (i == 0 || !is_identifier_byte(bytes[i - 1])) && is_identifier_byte(bytes[i]) {
            let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            let word = &item[i..end];
            if item[end..].trim_start().starts_with('(') && AGGREGATES.iter().any(|a| word.eq_ignore_ascii_case(a)) {
                return true;
            }
            i = end;
            continue;
        }
        i += 1;
    }
    false
}

/// An `UPDATE`'s row assignments as one assignment per column:
/// `SET (a, b) = (x, y)` (or `= ROW(x, y)`) is `SET a = x, b = y`, and
/// `SET (a, b) = (SELECT p, q FROM …)` is `SET a = (SELECT p FROM …), b =
/// (SELECT q FROM …)`. Each subquery is read under the statement's one
/// snapshot, so the columns come from the same row; more than one row is the
/// error a scalar subquery's is, as PostgreSQL's is. One that may answer
/// otherwise a second time, or give another row (`row_query_runs_once`), is
/// written whole for every column, each naming its own of the one row
/// ([`row_value_at`]), and those who run it run it once.
///
/// `Ok(None)` when the statement has none; 42601's message when a side has
/// a different number of items than the other, as PostgreSQL refuses it.
pub fn row_assignments(sql: &str) -> Result<Option<String>, String> {
    use crate::core::rql::join::find_keyword;
    let head = sql.trim_start();
    if !(head.len() > 7 && head.as_bytes()[..6].eq_ignore_ascii_case(b"UPDATE") && head.as_bytes()[6].is_ascii_whitespace()) {
        return Ok(None);
    }
    let Some(set) = find_keyword(sql, "SET", 0) else { return Ok(None) };
    let list_start = set + 3;
    let list_end = ["FROM", "WHERE", "RETURNING"]
        .iter()
        .filter_map(|k| find_keyword(sql, k, list_start))
        .min()
        .unwrap_or(sql.len());
    let list = &sql[list_start..list_end];
    if !list.trim_start().starts_with('(') && !list.contains(", (") && !list.contains(",(") {
        return Ok(None);
    }
    let mut changed = false;
    // How many were written whole.
    let mut whole_queries = 0usize;
    let mut out_items: Vec<String> = Vec::new();
    // The subqueries written so far, one per column; more than this ends it.
    let most = crate::core::stack_limit::most_text(sql.len());
    let mut written = sql.len();
    for item in split_top_level(list, b',') {
        if !item.starts_with('(') {
            out_items.push(item.to_string());
            continue;
        }
        let Some(close) = matching_close(item, 0) else { return Ok(None) };
        let columns = split_top_level(&item[1..close], b',');
        let rest = item[close + 1..].trim_start();
        let Some(rhs) = rest.strip_prefix('=') else { return Ok(None) };
        let mut rhs = rhs.trim();
        let row = rhs.len() > 3 && rhs.as_bytes()[..3].eq_ignore_ascii_case(b"ROW") && rhs[3..].trim_start().starts_with('(');
        if row {
            rhs = rhs[3..].trim_start();
        }
        // A value that is no row at all, `(a, b) = 1` (also `(a, b) = (1)`
        // once its parentheses were folded away): PostgreSQL's 42601.
        if !rhs.starts_with('(') {
            return Err("source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression".to_string());
        }
        if matching_close(rhs, 0) != Some(rhs.len() - 1) {
            return Ok(None);
        }
        let inner = rhs[1..rhs.len() - 1].trim();
        let is_query = inner.len() > 6 && inner.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") && !is_identifier_byte(inner.as_bytes()[6]);
        if is_query {
            // (What follows the list without a FROM too: `SELECT 1, 2 WHERE
            // false` gave the first column its 1.)
            let after = || {
                let words = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"];
                words.iter().filter_map(|k| find_keyword(inner, k, 0)).min()
            };
            let from = find_keyword(inner, "FROM", 0).or_else(after).unwrap_or(inner.len());
            let items = split_top_level(&inner[6..from], b',');
            if items.len() != columns.len() {
                return Err("number of columns does not match number of values".to_string());
            }
            let tail = &inner[from..];
            // A list mixing aggregates with plain values is one aggregate row
            // (`SELECT max(n), 'z' FROM t`): split, the plain item was read
            // once per row of t ("returned 2 rows") or not at all when t had
            // none. Read through a derived table instead, which keeps the
            // row whole.
            let aggregate = |item: &str| contains_aggregate_call(item);
            let mixed = items.iter().any(|i| aggregate(i))
                && items.iter().any(|i| !aggregate(i))
                && find_keyword(tail, "GROUP", 0).is_none();
            let once = row_query_runs_once(inner, tail);
            if mixed || once {
                let by_place;
                let tail = if once {
                    by_place = order_by_places(&items, tail);
                    by_place.as_str()
                } else {
                    tail
                };
                // Two that read alike are still run apart.
                whole_queries += 1;
                let group = if whole_queries == 1 { String::new() } else { whole_queries.to_string() };
                let named: Vec<String> = items
                    .iter()
                    .enumerate()
                    .map(|(n, item)| {
                        let (said, item) = distinct_and_item(item);
                        let value = crate::core::rql::lexer_query::split_alias(item).0.trim();
                        // (Not `__rdb_…`: the role guard would take the
                        // name for a catalogue's.)
                        format!("{said}{value} AS __row_value{}", n + 1)
                    })
                    .collect();
                let named = named.join(", ");
                let each = named.len() + tail.len();
                written = written.saturating_add(columns.len().saturating_mul(each + 80));
                crate::core::stack_limit::must_fit_text(most, written);
                for (n, column) in columns.iter().enumerate() {
                    crate::core::cancel::text_read(each);
                    out_items.push(format!(
                        "{column} = (SELECT __row_value{} FROM (SELECT {named} {tail}) AS __row_values{group})",
                        n + 1
                    ));
                }
                changed = true;
                continue;
            }
            written = written.saturating_add(columns.len().saturating_mul(tail.len() + 16));
            crate::core::stack_limit::must_fit_text(most, written);
            for (column, value) in columns.iter().zip(items) {
                crate::core::cancel::text_read(tail.len());
                out_items.push(format!("{column} = (SELECT {value} {tail})"));
            }
        } else {
            let values = split_top_level(inner, b',');
            // `(1)` is one parenthesised value, not a row: PostgreSQL's 42601.
            if values.len() == 1 && !row {
                return Err("source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression".to_string());
            }
            if values.len() != columns.len() {
                return Err("number of columns does not match number of values".to_string());
            }
            for (column, value) in columns.iter().zip(values) {
                out_items.push(format!("{column} = {value}"));
            }
        }
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(format!("{} {} {}", sql[..list_start].trim_end(), out_items.join(", "), sql[list_end..].trim_start())))
}

/// [`row_assignments`] of a statement and of each definition of its `WITH`.
pub fn row_assignments_in(sql: &str) -> Result<Option<String>, String> {
    use crate::core::rql::cte::{has_with_clause, split_with};
    if !has_with_clause(sql) {
        return row_assignments(sql);
    }
    if !contains_ignore_ascii_case(sql, b"update") {
        return Ok(None);
    }
    // (One that cannot be read is refused by who runs it.)
    let Ok(Some((defs, rest))) = split_with(sql) else { return Ok(None) };
    let (mut out, mut at, mut changed) = (String::with_capacity(sql.len()), 0usize, false);
    for (nth, part) in defs.iter().map(|def| def.body.as_str()).chain(std::iter::once(rest.as_str())).enumerate() {
        // (Another may be read otherwise than it is written.)
        if !starts_with_keyword(part.trim_start(), "UPDATE") {
            continue;
        }
        let Some(found) = sql[at..].find(part) else { return Ok(None) };
        out.push_str(&sql[at..at + found]);
        at += found + part.len();
        // (Two parts whose queries read alike run each its own.)
        let made = row_assignments(part)?.map(|text| match nth {
            0 => text,
            _ => text.replace(" AS __row_values", &format!(" AS __row_values_p{nth}_")),
        });
        changed |= made.is_some();
        out.push_str(made.as_deref().unwrap_or(part));
    }
    out.push_str(&sql[at..]);
    Ok(changed.then_some(out))
}

/// Whether a row query (`inner`, its text from the `FROM` on `tail`) has to
/// be run once for all the columns it sets: it may answer otherwise a second
/// time, or which of its rows it gives is not fixed by its text, or one item
/// of it is not a query of its own.
fn row_query_runs_once(inner: &str, tail: &str) -> bool {
    use crate::core::rql::join::find_keyword;
    let words = ["LIMIT", "OFFSET", "FETCH", "ORDER", "UNION", "INTERSECT", "EXCEPT"];
    let reads = starts_with_keyword(tail.trim_start(), "FROM");
    starts_with_keyword(inner[6..].trim_start(), "DISTINCT")
        || words.iter().any(|w| (reads || *w != "LIMIT") && find_keyword(tail, w, 0).is_some())
        || may_answer_anew(inner)
}

/// Whether `text` calls a function that may answer otherwise when it is
/// called again, or act twice: a volatile one of PostgreSQL's, or one that is
/// not known here, which may be a user's.
pub(crate) fn may_answer_anew(text: &str) -> bool {
    use crate::core::rql::{correlated, expr, generated, replicated_values};
    const CLAUSES: &[&str] = &[
        "over", "filter", "within", "group", "by", "having", "then", "else", "when", "case", "between", "like", "ilike", "some",
        "array", "row", "using", "join", "lateral", "distinct", "union", "intersect", "except", "limit", "offset", "with", "extract",
        "numeric", "decimal", "varchar", "char", "bpchar", "bit", "interval", "time", "timestamp", "timestamptz", "partition",
        // Functions that give rows, the same for the same arguments.
        "generate_series", "generate_subscripts", "unnest", "json_each", "jsonb_each", "json_each_text", "jsonb_each_text",
        "json_array_elements", "jsonb_array_elements", "json_array_elements_text", "jsonb_array_elements_text",
        "json_object_keys", "jsonb_object_keys", "regexp_split_to_table", "string_to_table",
    ];
    // (A quoted name that is called is none of ours.)
    text.contains("\"(")
        || replicated_values::calls_volatile(text)
        || generated::moves_a_sequence(text)
        || !correlated::same_answer(text) && {
            let words = generated::words_of(text);
            // (`AS u(x)` names a relation's columns.)
            let alias = |at: usize| at > 0 && words[at - 1].0.eq_ignore_ascii_case("as");
            words.iter().enumerate().filter(|(at, (_, called))| *called && !alias(*at)).any(|(_, (word, _))| {
                !correlated::same_answer(&format!("{word}()"))
                    && !expr::is_function(word)
                    && !contains_aggregate_call(&format!("{word}()"))
                    && !CLAUSES.iter().any(|c| c.eq_ignore_ascii_case(word))
            })
        }
}

/// A select item's `DISTINCT`, `DISTINCT ON (…)` or `ALL`, which the first
/// may begin with, with the blanks after it, and the item. (`DISTINCT p` read as an
/// item alone is a column named `DISTINCT` with an alias.)
fn distinct_and_item(item: &str) -> (&str, &str) {
    let item = item.trim();
    if starts_with_keyword(item, "ALL") {
        return ("", item[3..].trim_start());
    }
    if !starts_with_keyword(item, "DISTINCT") {
        return ("", item);
    }
    let mut end = "DISTINCT".len();
    let on = item[end..].trim_start();
    if starts_with_keyword(on, "ON")
        && let Some(open) = item[item.len() - on.len()..].find('(').map(|at| item.len() - on.len() + at)
        && let Some(close) = matching_close(item, open)
    {
        end = close + 1;
    }
    let rest = item[end..].trim_start();
    (&item[..item.len() - rest.len()], rest)
}

/// `tail` with each term of its `ORDER BY` that is the name of one of `items`
/// as that item's place: the items lose their names in a derived table.
fn order_by_places(items: &[&str], tail: &str) -> String {
    use crate::core::rql::join::find_keyword;
    let Some(order) = find_keyword(tail, "ORDER", 0) else { return tail.to_string() };
    let Some(by) = find_keyword(tail, "BY", order).map(|at| at + 2) else { return tail.to_string() };
    let end = ["LIMIT", "OFFSET", "FETCH"].iter().filter_map(|w| find_keyword(tail, w, by)).min().unwrap_or(tail.len());
    let plain = |name: &str| match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_ascii_lowercase(),
    };
    // (The rows of a UNION are sorted by the names of its columns alone.)
    let set = ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(tail, w, 0).is_some());
    let names: Vec<Option<String>> = items
        .iter()
        .map(|item| match crate::core::rql::lexer_query::split_alias(distinct_and_item(item).1) {
            (_, Some(name)) => Some(plain(name.trim())),
            (value, None) => set.then(|| crate::core::rql::join::pg_column_name(value)),
        })
        .collect();
    let terms: Vec<String> = split_top_level(&tail[by..end], b',')
        .iter()
        .map(|term| {
            let term = term.trim();
            let bytes = term.as_bytes();
            let name_end = match bytes.first() {
                Some(b'"') => quoted_end(bytes, 0, b'"'),
                _ => bytes.iter().position(|b| !is_identifier_byte(*b)).unwrap_or(bytes.len()),
            };
            let rest = term[name_end..].trim_start();
            let alone = rest.is_empty() || ["ASC", "DESC", "NULLS"].iter().any(|w| starts_with_keyword(rest, w));
            let name = plain(&term[..name_end]);
            match names.iter().position(|n| n.as_ref() == Some(&name)) {
                Some(at) if alone => format!("{} {rest}", at + 1).trim_end().to_string(),
                _ => term.to_string(),
            }
        })
        .collect();
    format!("{} {} {}", &tail[..by], terms.join(", "), &tail[end..])
}

/// One column's part of a row query written whole ([`row_assignments`]).
pub(crate) struct RowValue {
    /// Where it is, parentheses and all.
    pub(crate) start: usize,
    pub(crate) end: usize,
    /// Which of the row's columns, the first being 1.
    pub(crate) column: usize,
    /// The query of the whole row, alike for each of its columns.
    pub(crate) row: String,
}

/// The first part of a row query written whole that begins at `from` or
/// later.
pub(crate) fn next_row_value(sql: &str, from: usize) -> Option<RowValue> {
    if !sql.contains(" AS __row_values") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut i = from;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'('
            && let Some(end) = matching_close(sql, i)
            && let Some((column, row)) = row_value_at(&sql[i + 1..end])
        {
            return Some(RowValue { start: i, end: end + 1, column, row });
        }
        i += 1;
    }
    None
}

/// For each of `at`, places in `sql` in their order, the earlier one that is
/// the same place of the same row's query, written for another column.
pub(crate) fn same_in_row_values(sql: &str, at: &[usize]) -> Vec<Option<usize>> {
    let mut copies = Vec::new();
    let mut from = 0;
    while let Some(copy) = next_row_value(sql, from) {
        from = copy.end;
        copies.push(copy);
    }
    // (From the end: the columns' numbers may differ in length.)
    let place = |at: usize| copies.iter().find(|c| (c.start..c.end).contains(&at)).map(|c| (c.end - at, c.row.as_str()));
    let places: Vec<_> = at.iter().map(|at| place(*at)).collect();
    places.iter().enumerate().map(|(n, own)| own.and_then(|own| places[..n].iter().position(|p| *p == Some(own)))).collect()
}

/// The column and the row's query of `inner`, `SELECT __row_value2 FROM
/// (SELECT p AS __row_value1, q AS __row_value2 …) AS __row_values`; `None`
/// for another query.
pub(crate) fn row_value_at(inner: &str) -> Option<(usize, String)> {
    let inner = inner.trim();
    let list = inner.get(..6).filter(|w| w.eq_ignore_ascii_case("SELECT")).map(|_| inner[6..].trim_start())?;
    let digits = list.strip_prefix("__row_value")?;
    let end = digits.bytes().position(|b| !b.is_ascii_digit())?;
    let column: usize = digits[..end].parse().ok()?;
    let rest = digits[end..].trim_start();
    if !starts_with_keyword(rest, "FROM") || !rest[4..].trim_start().starts_with('(') {
        return None;
    }
    let mut names = Vec::new();
    while [' ', ',', ')'].iter().any(|after| rest.contains(&format!(" AS __row_value{}{after}", names.len() + 1))) {
        names.push(format!("__row_value{}", names.len() + 1));
    }
    (1..=names.len()).contains(&column).then(|| (column, format!("SELECT {} {rest}", names.join(", "))))
}

/// A `WINDOW` clause's named windows written into each `OVER` that names
/// one, and the clause dropped: `OVER w … WINDOW w AS (ORDER BY x)` is
/// `OVER (ORDER BY x)`, and `OVER (w ROWS …)` extends it as `OVER (ORDER BY
/// x ROWS …)`. A window may name an earlier one (`WINDOW a AS (PARTITION BY
/// p), b AS (a ORDER BY x)`). Each query in brackets (a derived table, a CTE,
/// a subquery) has a clause of its own, which names nothing outside it.
///
/// `Ok(None)` when there is none; 42704's message for an `OVER` naming a
/// window the clause does not define, and a 42P20 (which it leads with) for
/// one defined twice or extended with what it has.
pub fn named_windows(sql: &str) -> Result<Option<String>, String> {
    if !contains_ignore_ascii_case(sql, b"over") {
        return Ok(None);
    }
    if !contains_ignore_ascii_case(sql, b"window") {
        return outer_named_windows(sql, usize::MAX);
    }
    // Of the statement whole: each query written out is part of the one
    // around it, which writes it out again.
    let most = crate::core::stack_limit::most_text(sql.len());
    let inner = bracketed_named_windows(sql, 0, most)?;
    Ok(outer_named_windows(inner.as_deref().unwrap_or(sql), most)?.or(inner))
}

/// [`named_windows`] of each query in brackets, the innermost first. One
/// nested deeper than anyone writes is left as it is.
fn bracketed_named_windows(sql: &str, depth: usize, most: usize) -> Result<Option<String>, String> {
    if depth > 64 {
        return Ok(None);
    }
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] != b'(' {
            i += 1;
            continue;
        }
        let word = sql[i + 1..].trim_start();
        let is_query = ["SELECT", "WITH"].iter().any(|k| {
            word.len() > k.len()
                && word.as_bytes()[..k.len()].eq_ignore_ascii_case(k.as_bytes())
                && !is_identifier_byte(word.as_bytes()[k.len()])
        });
        let close = if is_query { matching_close(sql, i) } else { None };
        let Some(close) = close else {
            i += 1;
            continue;
        };
        let query = &sql[i + 1..close];
        if contains_ignore_ascii_case(query, b"over") && contains_ignore_ascii_case(query, b"window") {
            crate::core::cancel::text_read(query.len());
            let inner = bracketed_named_windows(query, depth + 1, most)?;
            let whole = outer_named_windows(inner.as_deref().unwrap_or(query), most)?.or(inner);
            if let Some(text) = whole {
                crate::core::stack_limit::must_fit_text(most, out.len() + text.len() + (i - copied));
                out.push_str(&sql[copied..=i]);
                out.push_str(&text);
                copied = close;
            }
        }
        i = close + 1;
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// [`named_windows`] of the outermost SELECT only, in at most `most` bytes.
fn outer_named_windows(sql: &str, most: usize) -> Result<Option<String>, String> {
    use crate::core::rql::join::find_keyword;
    // Each branch of a set operation has a clause of its own.
    if let Some(answer) = crate::core::rql::set_branches::by_branch(sql, &|branch| outer_named_windows(branch, most)) {
        return answer;
    }
    // With no clause, an `OVER name` still names a window that does not
    // exist (42704, as PostgreSQL).
    let (at, clause_end) = match find_keyword(sql, "WINDOW", 0) {
        Some(at) => (
            at,
            ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"]
                .iter()
                .filter_map(|k| find_keyword(sql, k, at + "WINDOW".len()))
                .min()
                .unwrap_or(sql.len()),
        ),
        None => (sql.len(), sql.len()),
    };
    let clause_start = (at + "WINDOW".len()).min(clause_end);
    let most = most.min(crate::core::stack_limit::most_text(sql.len()));
    let mut held = 0usize;
    let mut windows: HashMap<String, String> = HashMap::new();
    for definition in split_top_level(&sql[clause_start..clause_end], b',') {
        let name_len = definition.bytes().take_while(|b| is_identifier_byte(*b)).count();
        let name = definition[..name_len].to_ascii_lowercase();
        let rest = definition[name_len..].trim_start();
        let Some(rest) = rest.get(..2).filter(|w| w.eq_ignore_ascii_case("AS")).map(|_| rest[2..].trim_start()) else {
            return Ok(None);
        };
        if name.is_empty() || !rest.starts_with('(') || matching_close(rest, 0) != Some(rest.len() - 1) {
            return Ok(None);
        }
        let own = rest[1..rest.len() - 1].trim();
        // (After a call: a column may be named `over`.)
        if find_keyword(own, "OVER", 0).is_some_and(|over| own[..over].trim_end().ends_with(')')) {
            return Err("42P20: window functions are not allowed in window definitions".to_string());
        }
        let spec = expand_window_spec(own, &windows, most.saturating_sub(held))?;
        held += spec.len();
        if windows.contains_key(&name) {
            return Err(format!("42P20: window \"{name}\" is already defined"));
        }
        windows.insert(name, spec);
    }
    let body = if at == sql.len() {
        sql.to_string()
    } else {
        format!("{} {}", sql[..at].trim_end(), sql[clause_end..].trim_start())
    };
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len() + 64);
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        // `OVER` after a call's `)`: a column may be named `over`. Read as
        // bytes: `i` steps through every byte, and slicing the text there
        // panicked inside a multi-byte character.
        let after_call = || bytes[..i].iter().rposition(|b| !b.is_ascii_whitespace()).is_some_and(|p| bytes[p] == b')');
        let at_word = i == 0 || !is_identifier_byte(bytes[i - 1]);
        if at_word && bytes.len() - i > 4 && bytes[i..i + 4].eq_ignore_ascii_case(b"OVER") && !is_identifier_byte(bytes[i + 4]) && after_call() {
            let after = &body[i + 4..];
            let gap = after.len() - after.trim_start().len();
            let start = i + 4 + gap;
            if bytes.get(start) == Some(&b'(') {
                let Some(close) = matching_close(&body, start) else { return Ok(None) };
                let spec = body[start + 1..close].trim();
                let expanded = expand_window_spec(spec, &windows, most.saturating_sub(out.len()))?;
                if expanded != spec {
                    out.push_str(&body[copied..start]);
                    out.push_str(&format!("({expanded})"));
                    copied = close + 1;
                }
                i = close + 1;
                continue;
            }
            let name_len = body[start..].bytes().take_while(|b| is_identifier_byte(*b)).count();
            if name_len > 0 {
                let name = body[start..start + name_len].to_ascii_lowercase();
                let Some(spec) = windows.get(&name) else {
                    return Err(format!("window \"{name}\" does not exist"));
                };
                crate::core::cancel::text_read(spec.len());
                crate::core::stack_limit::must_fit_text(most, out.len() + spec.len() + (start - copied));
                out.push_str(&body[copied..start]);
                out.push_str(&format!("({spec})"));
                copied = start + name_len;
                i = copied;
                continue;
            }
        }
        i += 1;
    }
    if at == sql.len() {
        // No clause and no name used: nothing to write.
        return Ok(None);
    }
    out.push_str(&body[copied..]);
    Ok(Some(out))
}

/// A window specification with the window it opens with, when it names one
/// of `windows`, written out in front of the rest. `room`: what the text may
/// still grow by.
fn expand_window_spec(spec: &str, windows: &HashMap<String, String>, room: usize) -> Result<String, String> {
    let name_len = spec.bytes().take_while(|b| is_identifier_byte(*b)).count();
    if name_len == 0 {
        return Ok(spec.to_string());
    }
    let first = spec[..name_len].to_ascii_lowercase();
    if ["partition", "order", "rows", "range", "groups"].contains(&first.as_str()) {
        return Ok(spec.to_string());
    }
    match windows.get(&first) {
        Some(base) => {
            crate::core::cancel::text_read(base.len());
            crate::core::stack_limit::must_fit_text(room, base.len() + spec.len());
            let more = spec[name_len..].trim();
            let has = |text: &str, word: &str| crate::core::rql::join::find_keyword(text, word, 0).is_some();
            if has(more, "PARTITION") {
                return Err(format!("42P20: cannot override PARTITION BY clause of window \"{first}\""));
            }
            if has(more, "ORDER") && has(base, "ORDER") {
                return Err(format!("42P20: cannot override ORDER BY clause of window \"{first}\""));
            }
            if ["ROWS", "RANGE", "GROUPS"].iter().any(|w| has(base, w)) && ["PRECEDING", "FOLLOWING", "CURRENT"].iter().any(|w| has(base, w)) {
                let hint = if more.is_empty() { " (HINT: Omit the parentheses in this OVER clause.)" } else { "" };
                return Err(format!("42P20: cannot copy window \"{first}\" because it has a frame clause{hint}"));
            }
            Ok(format!("{base} {more}").trim().to_string())
        }
        None => Err(format!("window \"{first}\" does not exist")),
    }
}

/// `'x' = ANY('{x,y}'::text[])`, `5 <> ALL('{1,2}'::int[])`: a constant
/// compared with an array's elements, as the comparisons it means, `('x' =
/// 'x' OR 'x' = 'y')`. Only a column was read before the operator ("unknown
/// column or unsupported keyword 'ANY'"). A NULL element is compared like any
/// other, which leaves the answer unknown where no other decides it.
///
/// The constant and the elements are of the array's type: whole and decimal
/// numbers, text, or `uuid`. `None` when there is none, or it is of another
/// type, whose equal values may be written differently.
fn constant_of_an_array(sql: &str) -> Option<String> {
    if !["any", "all", "some"].iter().any(|w| contains_ignore_ascii_case(sql, w.as_bytes())) || !sql.contains("'{") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    // Where the last quoted literal began and ended.
    let mut quoted = (0usize, 0usize);
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            let end = end.max(i + 1);
            if bytes[i] == b'\'' && (i == 0 || !is_identifier_byte(bytes[i - 1])) {
                quoted = (i, end);
            }
            i = end;
            continue;
        }
        if i > 0 && is_identifier_byte(bytes[i - 1]) {
            i += 1;
            continue;
        }
        let word = [&b"ANY"[..], b"ALL", b"SOME"].into_iter().find(|w| {
            bytes.get(i..i + w.len()).is_some_and(|b| b.eq_ignore_ascii_case(w))
                && bytes.get(i + w.len()).is_some_and(|b| !is_identifier_byte(*b))
        });
        if let Some(word) = word
            && let Some((start, end, text)) = constant_over_elements(sql, i, word == b"ALL", i + word.len(), quoted)
            && start >= copied
        {
            out.push_str(&sql[copied..start]);
            out.push_str(&text);
            copied = end;
            i = end;
            continue;
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// [`constant_of_an_array`] for the quantifier at `at`: the range of the
/// whole comparison and what it is written as.
fn constant_over_elements(sql: &str, at: usize, all: bool, after: usize, quoted: (usize, usize)) -> Option<(usize, usize, String)> {
    let before = sql[..at].trim_end();
    let (left, op) = if all {
        (before.strip_suffix("<>").or_else(|| before.strip_suffix("!="))?, "<>")
    } else {
        (before.strip_suffix('=').filter(|l| !l.ends_with(['<', '>', '!', '=', '~', '@', '|', '&', '*', '+', '-', '/', '%', '#', '^', '?']))?, "=")
    };
    let left = left.trim_end();
    // The array: a quoted literal, with its cast.
    let open = after + (sql[after..].len() - sql[after..].trim_start().len());
    if sql.as_bytes().get(open) != Some(&b'(') {
        return None;
    }
    let close = matching_close(sql, open)?;
    let inner = sql[open + 1..close].trim();
    if !inner.starts_with('\'') {
        return None;
    }
    let literal_end = skip_quoted(inner.as_bytes(), 0)?;
    let cast = inner[literal_end..].trim();
    let base = |name: &str| {
        let name = name.trim().to_ascii_lowercase();
        name.strip_prefix("pg_catalog.").map(str::to_string).unwrap_or(name)
    };
    let of = match cast {
        "" => None,
        cast => Some(base(cast.strip_prefix("::")?.strip_suffix("[]")?)),
    };
    // The constant: a quoted literal, with a cast or not, or a number.
    let (start, constant, own) = if left.len() == quoted.1 && quoted.1 > quoted.0 {
        (quoted.0, &sql[quoted.0..quoted.1], None)
    } else if quoted.1 > quoted.0
        && let Some(name) = left.get(quoted.1..).and_then(|rest| rest.trim_start().strip_prefix("::"))
        && !name.is_empty()
        && name.bytes().all(|b| is_identifier_byte(b) || b == b'.')
    {
        (quoted.0, &sql[quoted.0..quoted.1], Some(base(name)))
    } else {
        let digits = left.bytes().rev().take_while(|b| b.is_ascii_digit() || *b == b'.').count();
        let mut start = left.len() - digits;
        if digits > 0 && start > 0 && left.as_bytes()[start - 1] == b'-' {
            start -= 1;
        }
        (start, &left[start..], None)
    };
    // Whole: what stands before it does not take it as its own operand.
    let lead = sql[..start].trim_end();
    let word = lead.len() - lead.bytes().rev().take_while(|b| is_identifier_byte(*b)).count();
    let begins = lead.ends_with(['(', ','])
        || ["WHERE", "AND", "OR", "NOT", "ON", "HAVING", "WHEN", "SELECT", "THEN", "ELSE"].iter().any(|w| lead[word..].eq_ignore_ascii_case(w));
    if constant.is_empty() || !begins {
        return None;
    }
    let text_type = |t: &str| ["text", "varchar", "character varying", "name"].contains(&t);
    let number_type = |t: &str| {
        ["int2", "int4", "int8", "smallint", "integer", "int", "bigint", "numeric", "decimal"].contains(&t)
    };
    // `'05'` and `5` alike, as the bare number.
    let number = |value: &str| -> Option<String> {
        let value = value.trim_matches('\'').trim();
        let digits = value.strip_prefix('-').unwrap_or(value);
        let (whole, part) = digits.split_once('.').unwrap_or((digits, "0"));
        let of_digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
        (of_digits(whole) && of_digits(part)).then(|| value.to_string())
    };
    let uuid = |value: &str| -> Option<String> {
        let value = value.trim_matches('\'').to_ascii_lowercase();
        let dashes = [8usize, 13, 18, 23];
        (value.len() == 36 && value.bytes().enumerate().all(|(k, b)| if dashes.contains(&k) { b == b'-' } else { b.is_ascii_hexdigit() }))
            .then(|| format!("'{value}'"))
    };
    let same = |value: &str| -> Option<String> { Some(value.to_string()) };
    let is_quoted = constant.starts_with('\'');
    let read: &dyn Fn(&str) -> Option<String> = match of.as_deref() {
        Some(t) if number_type(t) && own.as_deref().is_none_or(number_type) => &number,
        None if !is_quoted => &number,
        Some(t) if text_type(t) && is_quoted && own.as_deref().is_none_or(text_type) => &same,
        None if own.as_deref().is_none_or(text_type) => &same,
        Some("uuid") if is_quoted && own.as_deref().is_none_or(|t| t == "uuid") => &uuid,
        _ => return None,
    };
    let literal = &inner[..literal_end];
    // An array of arrays: its elements are the innermost ones.
    if literal[1..].trim_start().get(1..).is_some_and(|rest| rest.trim_start().starts_with('{')) {
        return None;
    }
    let elements = crate::core::tokenizer::predicate_rewrite::pg_array_elements(literal)?;
    let constant = read(constant)?;
    let terms = elements
        .iter()
        .map(|e| if e == "NULL" { Some(format!("{constant} {op} NULL")) } else { read(e).map(|e| format!("{constant} {op} {e}")) })
        .collect::<Option<Vec<String>>>()?;
    let text = match terms.is_empty() {
        true if all => "1 = 1".to_string(),
        true => "1 = 0".to_string(),
        false => terms.join(if all { " AND " } else { " OR " }),
    };
    Some((start, close + 1, format!("({text})")))
}

/// `text` with a space for each comment.
fn uncommented(text: &str) -> Cow<'_, str> {
    if !text.contains("--") && !text.contains("/*") {
        return Cow::Borrowed(text);
    }
    let bytes = text.as_bytes();
    let (mut out, mut copied, mut i) = (String::with_capacity(text.len()), 0, 0);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
        } else if let Some(end) = skip_comment(bytes, i) {
            out.push_str(&text[copied..i]);
            out.push(' ');
            i = end.max(i + 1).min(bytes.len());
            copied = i;
        } else {
            i += 1;
        }
    }
    out.push_str(&text[copied.min(text.len())..]);
    Cow::Owned(out)
}

/// The list of `ARRAY[…]` or, within one, of `[…]`.
fn array_list(element: &str) -> Option<&str> {
    let element = element.trim();
    let rest = match starts_with_keyword(element, "ARRAY") {
        true => element[5..].trim_start(),
        false => element,
    };
    (rest.starts_with('[') && matching_close(rest, 0) == Some(rest.len() - 1)).then(|| &rest[1..rest.len() - 1])
}

fn holds_arrays(list: &str) -> bool {
    split_top_level(list, b',').iter().any(|e| e.starts_with('[') || starts_with_keyword(e, "ARRAY"))
}

/// The values of an array of arrays, `list` being what its brackets hold:
/// `ANY` and `ALL` compare with each, whatever the dimensions. `None` for an
/// array of values, and for arrays of different lengths, which are none.
fn nested_elements(list: &str) -> Option<Vec<&str>> {
    let mut level = split_top_level(list, b',');
    if !level.iter().any(|e| array_list(e).is_some()) {
        return None;
    }
    // (PostgreSQL has six dimensions at most.)
    for _ in 0..6 {
        let inner: Vec<&str> = level.iter().map_while(|e| array_list(e)).collect();
        if inner.is_empty() {
            return Some(level);
        }
        if inner.len() != level.len() {
            return None;
        }
        let split: Vec<Vec<&str>> = inner.iter().map(|list| split_top_level(list, b',')).collect();
        if split.iter().any(|s| s.len() != split[0].len()) || inner.iter().any(|list| list.trim().is_empty()) {
            return None;
        }
        level = split.into_iter().flatten().collect();
    }
    None
}

/// The argument of a quantifier, `value` cast to `ty[]`, where the comparison
/// would not read its elements as the cast does; `None` where the cast may go.
/// `value` is a string literal or an `ARRAY[…]`. The cast of an `ARRAY[…]` is
/// one of each element, as PostgreSQL takes it: dropped, `'sad' < ANY
/// (ARRAY[e::text]::mood[])` compared texts and `1 = ANY (ARRAY[0.6]::int[])`
/// was false. `untyped` says that the left side is a bare string literal,
/// which takes its type from the array.
fn quantified_with_cast(value: &str, ty: &str, untyped: bool) -> Option<String> {
    let base = |name: &str| {
        let name = name.trim().to_ascii_lowercase();
        name.strip_prefix("pg_catalog.").map(str::to_string).unwrap_or(name)
    };
    let of = base(ty);
    let (name, modifier) = match of.split_once('(') {
        Some((name, modifier)) => (name.trim_end(), Some(modifier)),
        None => (of.as_str(), None),
    };
    let text_type = |t: &str| ["text", "varchar", "character varying", "name", "\"char\""].contains(&t);
    let real_type = |t: &str| ["numeric", "decimal", "real", "float4", "float8", "float", "double precision"].contains(&t);
    let whole_type = |t: &str| ["int2", "int4", "int8", "smallint", "integer", "int", "bigint", "oid"].contains(&t);
    if value.starts_with('\'') {
        return (untyped && !text_type(name)).then(|| format!("CAST({value} AS {ty}[])"));
    }
    let plain = uncommented(value);
    let list = plain.get(plain.find('[')? + 1..plain.len() - 1)?;
    if list.trim().is_empty() {
        return None;
    }
    let elements = match nested_elements(list) {
        Some(all) => all,
        None if holds_arrays(list) => return None,
        None => split_top_level(list, b','),
    };
    // Whether the comparison may read `e` otherwise than as a `ty`.
    let needs = |e: &str| -> bool {
        let quote = usize::from(e.starts_with(['E', 'e']));
        if e.as_bytes().get(quote) != Some(&b'\'') {
            let (constant, own) = e.split_once("::").map_or((e, None), |(constant, own)| (constant.trim_end(), Some(own)));
            let digits = constant.strip_prefix('-').unwrap_or(constant);
            let number = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.');
            let other = ["NULL", "TRUE", "FALSE"].iter().any(|w| constant.eq_ignore_ascii_case(w))
                || constant.strip_prefix('$').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
            let whole = !digits.contains('.');
            return match own {
                Some(own) => !(number || other) || base(own) != of,
                None if number => !(real_type(name) && (modifier.is_none() || whole) || whole_type(name) && whole),
                None => !other,
            };
        }
        let Some(end) = skip_quoted(e.as_bytes(), quote) else { return true };
        match e[end..].trim() {
            "" if untyped && !text_type(name) => true,
            // Held to its length, unless it is no longer than that.
            "" => modifier.is_some_and(|m| {
                let most = m.trim_end().strip_suffix(')').and_then(|n| n.trim().parse::<usize>().ok());
                !(text_type(name) && most.is_some_and(|n| end - quote - 2 <= n))
            }),
            cast => match cast.strip_prefix("::").map(base) {
                Some(own) => !(own == of || modifier.is_none() && text_type(&own) && text_type(name)),
                None => true,
            },
        }
    };
    // (Left in its comments, a cast of nothing would be dropped with them.)
    if !holds_arrays(list) && !elements.iter().any(|e| needs(e.trim())) {
        return None;
    }
    let elements: Vec<String> = elements
        .iter()
        .map(|e| e.trim())
        .map(|e| if needs(e) { format!("({e})::{ty}") } else { e.to_string() })
        .collect();
    Some(format!("ARRAY[{}]", elements.join(", ")))
}

/// `ANY`/`ALL`/`SOME` over a string literal or an `ARRAY[…]` with an array
/// cast (`'{1,2}'::int[]`, `ARRAY[1,2]::bigint[]`), without the cast, or with
/// it on the elements that need it ([`quantified_with_cast`]). `None` when
/// there is none.
pub(crate) fn quantified_array_casts(sql: &str) -> Option<String> {
    if !(contains_ignore_ascii_case(sql, b"any") || contains_ignore_ascii_case(sql, b"all") || contains_ignore_ascii_case(sql, b"some"))
        // A cast, or an ARRAY of others.
        || !(sql.contains("[]") || contains_ignore_ascii_case(sql, b"[array") || contains_ignore_ascii_case(sql, b"[ array"))
    {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let at_word = i == 0 || !is_identifier_byte(bytes[i - 1]);
        // Compared as bytes. Slicing the text at `i + n` panicked when that
        // fell inside a multi-byte character: this runs at every byte, so
        // `name = 'Δ…'` cut the `Δ` at the `=` (an ORM UPDATE of a row with
        // Greek text and `'[]'`, and "all" anywhere in the statement).
        let word_len = [3usize, 4]
            .into_iter()
            .find(|&n| {
                bytes.len() - i > n
                    && [&b"ANY"[..], b"ALL", b"SOME"].iter().any(|w| bytes[i..i + n].eq_ignore_ascii_case(w))
                    && !is_identifier_byte(bytes[i + n])
            });
        if let (true, Some(n)) = (at_word, word_len) {
            let after = &sql[i + n..];
            let open = i + n + (after.len() - after.trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
            {
                let inner = &sql[open + 1..close];
                // The value ends where its cast starts: after the literal's
                // closing quote, or the `ARRAY[…]`'s bracket.
                let value_end = if inner.trim_start().starts_with('\'') {
                    let start = open + 1 + (inner.len() - inner.trim_start().len());
                    Some(skip_quoted(bytes, start).unwrap_or(start))
                } else {
                    let t = inner.trim_start();
                    let start = open + 1 + (inner.len() - t.len());
                    (t.len() > 5 && t.as_bytes()[..5].eq_ignore_ascii_case(b"ARRAY") && t[5..].trim_start().starts_with('['))
                        .then(|| {
                            let bracket = start + 5 + (t[5..].len() - t[5..].trim_start().len());
                            matching_close(sql, bracket).map(|c| c + 1)
                        })
                        .flatten()
                };
                // A NULL array (`ANY((SELECT conkey …)::int2[])` with no row)
                // compares to NULL, as one NULL element does.
                let null_at = open + 1 + (inner.len() - inner.trim_start().len());
                let is_null = inner.trim_start().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("NULL::"));
                let value_end = if is_null { Some(null_at + 4) } else { value_end };
                if let Some(value_end) = value_end {
                    let cast = sql[value_end..close].trim();
                    let is_array_cast = cast.starts_with("::")
                        && cast.ends_with("[]")
                        && cast[2..cast.len() - 2]
                            .bytes()
                            .all(|b| is_identifier_byte(b) || b == b' ' || b == b'(' || b == b')' || b == b',' || b == b'"' || b == b'.');
                    if is_array_cast {
                        if is_null {
                            out.push_str(&sql[copied..null_at]);
                            out.push_str("'{NULL}'");
                        } else {
                            let left = sql[..i].trim_end();
                            let operand = left.trim_end_matches(['<', '>', '=', '!']);
                            let untyped = operand.len() < left.len() && operand.trim_end().ends_with('\'');
                            let ty = cast[2..cast.len() - 2].trim();
                            let value = &sql[null_at..value_end];
                            let with_cast = quantified_with_cast(value, ty, untyped);
                            // `x = ANY (ARRAY[y]::int[])` is `x = y::int`, for
                            // which an index is read.
                            let one = with_cast.as_deref().and_then(array_list).filter(|list| {
                                split_top_level(list, b',').len() == 1 && !contains_ignore_ascii_case(list, b"select")
                            });
                            let rest = sql[close + 1..].trim_start();
                            let ends = rest.is_empty()
                                || rest.starts_with([')', ',', ';'])
                                || ["AND", "OR", "FROM", "WHERE", "THEN", "GROUP", "ORDER", "HAVING", "LIMIT", "RETURNING"]
                                    .iter()
                                    .any(|word| starts_with_keyword(rest, word));
                            if let Some(one) = one
                                && ends
                                && left.ends_with('=')
                                && !["<=", ">=", "!="].iter().any(|op| left.ends_with(op))
                                && !bytes[i..i + n].eq_ignore_ascii_case(b"ALL")
                            {
                                crate::core::stack_limit::must();
                                out.push_str(&sql[copied..i]);
                                out.push_str(quantified_array_casts(one).as_deref().unwrap_or(one));
                                copied = close + 1;
                                i = close + 1;
                                continue;
                            }
                            let value = with_cast.as_deref().unwrap_or(value);
                            out.push_str(&sql[copied..null_at]);
                            // A subquery among the elements has arrays of its
                            // own; read below, they were cut out of text that
                            // was already copied (a panic).
                            if value.starts_with('\'') {
                                out.push_str(value);
                            } else {
                                crate::core::stack_limit::must();
                                out.push_str(quantified_array_casts(value).as_deref().unwrap_or(value));
                            }
                        }
                        copied = close;
                        i = close;
                        continue;
                    }
                    let value = &sql[null_at..value_end];
                    if cast.is_empty()
                        && !is_null
                        && !value.starts_with('\'')
                        && let Some(elements) = array_list(&uncommented(value)).and_then(nested_elements)
                    {
                        crate::core::stack_limit::must();
                        let flat = format!("ARRAY[{}]", elements.iter().map(|e| e.trim()).collect::<Vec<_>>().join(", "));
                        out.push_str(&sql[copied..null_at]);
                        out.push_str(quantified_array_casts(&flat).as_deref().unwrap_or(&flat));
                        copied = close;
                        i = close;
                        continue;
                    }
                }
                i = open + 1;
                continue;
            }
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `CREATE UNLOGGED TABLE` and `SELECT … INTO t` (see `statement_shorthands`).
fn unlogged_and_select_into(sql: &str) -> Option<String> {
    let head = sql.trim_start();
    let words: Vec<&str> = head.splitn(4, char::is_whitespace).collect();
    if words.len() >= 3 && words[0].eq_ignore_ascii_case("CREATE") && words[1].eq_ignore_ascii_case("UNLOGGED") && words[2].eq_ignore_ascii_case("TABLE") {
        let at = head.find(words[1])?;
        return Some(format!("{}{}", &head[..at], head[at + words[1].len()..].trim_start()));
    }
    select_into(sql)
}

/// `[WITH …] SELECT … INTO [TEMP] [UNLOGGED] [TABLE] t …` as the statement it
/// is, `CREATE [TEMP] TABLE t AS [WITH …] SELECT … …`; `None` for any other.
///
/// Read where a statement arrives (`Database::stored_names_in`), not only
/// where it is run (`statement_shorthands`): what makes a table is asked for
/// the right to, has its maker recorded as the owner and is undone with its
/// block, and by its first word this one was a read. PL/pgSQL's own `INTO`,
/// which names variables, is read before its statements come here.
pub(crate) fn select_into(sql: &str) -> Option<String> {
    use crate::core::rql::lock_set::{self, Tok, is_kw};
    let text = after_leading_comments(sql);
    if !(starts_with_keyword(text, "SELECT") || starts_with_keyword(text, "WITH")) || !contains_ignore_ascii_case(text, b"into") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(text);
    // The first INTO of the statement's own query: an INSERT's or a MERGE's
    // stands before its SELECT, a subquery's is in parentheses.
    let (mut depth, mut selected, mut into) = (0usize, None, None);
    for (i, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            Tok::Punct(';') if depth == 0 => break,
            t if depth == 0 && selected.is_none() => {
                if is_kw(t, "SELECT") {
                    selected = Some(i);
                } else if is_kw(t, "INTO") {
                    return None;
                }
            }
            t if depth == 0 && is_kw(t, "INTO") && !is_kw(&toks[i - 1], "AS") && toks[i - 1] != Tok::Punct('.') => {
                into = Some(i);
                break;
            }
            _ => {}
        }
    }
    let (into, selected) = (into?, selected?);
    if into == selected + 1 {
        return None;
    }
    const ENDS: [&str; 13] =
        ["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "OFFSET", "FETCH", "FOR"];
    let ended = |i: usize| toks.get(i).is_none_or(|t| *t == Tok::Punct(';') || ENDS.iter().any(|k| is_kw(t, k)));
    let mut at = into + 1;
    let mut temp = false;
    // `INTO temp FROM t` names a table `temp`.
    while !ended(at + 1) && toks.get(at + 1) != Some(&Tok::Punct('.')) {
        match &toks[at] {
            t if is_kw(t, "TEMP") || is_kw(t, "TEMPORARY") => temp = true,
            t if ["LOCAL", "GLOBAL", "UNLOGGED", "TABLE"].iter().any(|k| is_kw(t, k)) => {}
            _ => break,
        }
        at += 1;
    }
    let (_, start, next) = lock_set::relation_span_at(&toks, at)?;
    if start != at || !ended(next) {
        return None;
    }
    // A line comment before the INTO keeps the newline that ends it.
    let read = &text[..spans[into].start];
    let read = if text[spans[into - 1].end..spans[into].start].contains("--") { read } else { read.trim_end() };
    let rest = text[spans[next - 1].end..].trim();
    Some(format!(
        "{}CREATE {}TABLE {} AS {read}{}{rest}",
        &sql[..sql.len() - text.len()],
        if temp { "TEMP " } else { "" },
        &text[spans[start].start..spans[next - 1].end],
        if rest.is_empty() || read.ends_with('\n') { "" } else { " " },
    ))
}

/// `ROW(a, b)` as `(a, b)` (see `statement_shorthands`). A one-item `ROW(x)`
/// is kept: without its keyword it would be the parenthesised value.
fn row_constructors(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"row") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut i = 0;
    while i + 3 < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let at_word = i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.');
        if at_word && bytes[i..i + 3].eq_ignore_ascii_case(b"ROW") && !is_identifier_byte(bytes[i + 3]) {
            let after = &sql[i + 3..];
            let open = i + 3 + (after.len() - after.trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
                && split_top_level(&sql[open + 1..close], b',').len() >= 2
            {
                out.push_str(&sql[copied..i]);
                copied = open;
                i = open + 1;
                continue;
            }
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// PostgreSQL's shorthands, as the statements they stand for:
///
/// - `x = ANY('{1,2}'::int[])` is `x = ANY('{1,2}')`, and `ANY(ARRAY[…]::int[])`
///   is `ANY(ARRAY[…])`: the elements are read as the left side's type
///   either way (`quantified_array_casts`). The cast was refused in a
///   `WHERE`, which is where every driver's `= ANY($1)` with an array
///   parameter arrives;
/// - `INSERT INTO t DEFAULT VALUES` is `INSERT INTO t VALUES (DEFAULT)`,
///   every column its default either way;
/// - `CREATE UNLOGGED TABLE` is `CREATE TABLE`: a table here is always
///   written ahead, which an unlogged one is allowed to be;
/// - `SELECT … INTO [TEMP] [TABLE] t FROM …` is `CREATE [TEMP] TABLE t AS
///   SELECT … FROM …`, behind a `WITH` too;
/// - `ROW(a, b)` is `(a, b)`, the row constructor with its keyword;
/// - `a [NOT] SIMILAR TO p [ESCAPE e]` is `a [!]~ similar_to_escape(p [,
///   e])`, as PostgreSQL itself reads it (`check::lower_similar_to`);
/// - `TABLE t …` is `SELECT * FROM t …`;
/// - a CTE's `AS MATERIALIZED (…)` / `AS NOT MATERIALIZED (…)` is `AS (…)`:
///   a planner hint, and every CTE here is materialised once whichever is
///   asked for, which is what each spelling's answer is.
///
/// Each was a syntax error. Borrowed when there is none.
/// A derived table's column list, `FROM (SELECT a, b FROM t) AS s(x, y)`,
/// as the names its first select list gives: `(SELECT a AS x, b AS y FROM
/// t) AS s`. The list was not read: `s.x` was a "missing FROM-clause entry",
/// and without `AS` the statement a syntax error. Fewer names than columns
/// rename the first ones, as PostgreSQL does; more, or a `*` among those
/// renamed, are left as written (`VALUES` lists are read elsewhere).
pub fn derived_column_lists(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    if !contains_ignore_ascii_case(sql, b"select") || memchr::memchr(b'(', sql.as_bytes()).is_none() {
        return None;
    }
    const NOT_ALIASES: &[&str] = &[
        "AND", "OR", "NOT", "IN", "IS", "AS", "ON", "USING", "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "CROSS",
        "NATURAL", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW",
        "FETCH", "FOR", "LATERAL", "THEN", "ELSE", "WHEN", "END", "SELECT", "VALUES", "RETURNING", "SET",
    ];
    let bytes = sql.as_bytes();
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] != b'(' {
            i += 1;
            continue;
        }
        let open = i;
        i += 1;
        let inner = sql[open + 1..].trim_start();
        if !(inner.len() > 6 && inner.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") && !is_identifier_byte(inner.as_bytes()[6])) {
            continue;
        }
        // In a FROM list: after FROM, JOIN, LATERAL or a comma.
        let before = sql[..open].trim_end();
        let word_start = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
        let word = &before[word_start..];
        if !(before.ends_with(',') || ["FROM", "JOIN", "LATERAL"].iter().any(|k| word.eq_ignore_ascii_case(k))) {
            continue;
        }
        let Some(close) = matching_close(sql, open) else { return None };
        // `[AS] alias (names)`.
        let mut rest = &sql[close + 1..];
        let mut at = close + 1;
        let skip_ws = |rest: &mut &str, at: &mut usize| {
            let t = rest.trim_start();
            *at += rest.len() - t.len();
            *rest = t;
        };
        skip_ws(&mut rest, &mut at);
        let clause_at = at;
        if rest.len() > 2 && rest.as_bytes()[..2].eq_ignore_ascii_case(b"AS") && !is_identifier_byte(rest.as_bytes()[2]) {
            rest = &rest[2..];
            at += 2;
            skip_ws(&mut rest, &mut at);
        }
        let alias_len = if rest.starts_with('"') {
            quoted_end(rest.as_bytes(), 0, b'"')
        } else {
            rest.bytes().take_while(|b| is_identifier_byte(*b)).count()
        };
        if alias_len == 0 || rest.as_bytes()[0].is_ascii_digit() {
            continue;
        }
        let alias = &rest[..alias_len];
        if NOT_ALIASES.iter().any(|k| alias.eq_ignore_ascii_case(k)) {
            continue;
        }
        let alias_end = at + alias_len;
        let mut list = &sql[alias_end..];
        let mut list_at = alias_end;
        skip_ws(&mut list, &mut list_at);
        if !list.starts_with('(') {
            continue;
        }
        let Some(list_close) = matching_close(sql, list_at) else { continue };
        let names: Vec<&str> = split_top_level(&sql[list_at + 1..list_close], b',').into_iter().map(str::trim).collect();
        let plain = |n: &&str| {
            (n.starts_with('"') && n.ends_with('"') && n.len() >= 2)
                || (!n.is_empty() && n.bytes().all(is_identifier_byte) && !n.as_bytes()[0].is_ascii_digit())
        };
        if names.is_empty() || !names.iter().all(plain) {
            continue;
        }
        // The first select list of the derived table.
        let body_at = open + 1 + (sql[open + 1..].len() - inner.len());
        let body = &sql[body_at..close];
        let list_start = 6;
        let list_end = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]
            .iter()
            .filter_map(|k| find_keyword(body, k, list_start))
            .min()
            .unwrap_or(body.len());
        let select_list = &body[list_start..list_end];
        let mut items_text = select_list.trim_start();
        let mut lead = select_list.len() - items_text.len();
        for kw in ["DISTINCT", "ALL"] {
            if items_text.len() > kw.len() && items_text.as_bytes()[..kw.len()].eq_ignore_ascii_case(kw.as_bytes()) && !is_identifier_byte(items_text.as_bytes()[kw.len()]) {
                let after = items_text[kw.len()..].trim_start();
                let after = if kw == "DISTINCT" && after.len() > 2 && after.as_bytes()[..2].eq_ignore_ascii_case(b"ON") && after[2..].trim_start().starts_with('(') {
                    let on_open = after.len() - after[2..].trim_start().len();
                    let Some(on_close) = matching_close(after, on_open) else { break };
                    after[on_close + 1..].trim_start()
                } else {
                    after
                };
                lead += items_text.len() - after.len();
                items_text = after;
            }
        }
        let items = split_top_level(items_text, b',');
        if names.len() > items.len() {
            continue;
        }
        let mut renamed: Vec<String> = Vec::with_capacity(items.len());
        let mut ok = true;
        for (n, item) in items.iter().enumerate() {
            let item = item.trim();
            let Some(name) = names.get(n) else {
                renamed.push(item.to_string());
                continue;
            };
            if item == "*" || item.ends_with(".*") {
                ok = false;
                break;
            }
            let mut last_as = None;
            let mut from = 0;
            while let Some(p) = find_keyword(item, "AS", from) {
                last_as = Some(p);
                from = p + 2;
            }
            let expr = match last_as {
                Some(p) => item[..p].trim_end(),
                None => bare_alias_cut(item),
            };
            renamed.push(format!("{expr} AS {name}"));
        }
        if !ok {
            continue;
        }
        // `ORDER BY` and `GROUP BY` name the query's own columns, not those of
        // the list: read from it, where they name one of either.
        let clauses = ["GROUP", "ORDER"].iter().filter_map(|k| find_keyword(body, k, list_start)).min().map_or("", |at| &body[at..]);
        if let Some(read) = named_from(body, list_start + lead, list_end, &items, &names, [&select_list[..lead], clauses]) {
            // (With the lists of the derived tables in it.)
            edits.push((body_at, close, derived_column_lists(&read).unwrap_or(read)));
            edits.push((clause_at, list_close + 1, format!("AS {alias}")));
            i = close;
            continue;
        }
        let items_at = body_at + list_start + lead;
        let gap = if list_end < body.len() { " " } else { "" };
        edits.push((items_at, body_at + list_end, format!("{}{gap}", renamed.join(", "))));
        edits.push((clause_at, list_close + 1, format!("AS {alias}")));
    }
    if edits.is_empty() {
        return None;
    }
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 16);
    let mut copied = 0;
    for (start, end, text) in edits {
        if start < copied {
            return None;
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// The query `body`, whose list `items` ends at `list_end`, read by a select
/// that gives its first columns the `names`; `None` unless one of `clauses`
/// names a column that is called otherwise after than before.
fn named_from(body: &str, list_at: usize, list_end: usize, items: &[&str], names: &[&str], clauses: [&str; 2]) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, tokens_spanned};
    if clauses.iter().all(|c| c.trim().is_empty()) {
        return None;
    }
    // Each name as it stands between quotes.
    let quoted = |name: &str| if name.starts_with('"') { name.to_string() } else { format!("\"{}\"", name.to_ascii_lowercase()) };
    let label = |item: &str| {
        let label = crate::core::rql::cte::item_label(item)?;
        let item = item.trim_end();
        let own = format!("\"{label}\"");
        Some(if item.ends_with(&own) { own } else { quoted(&label) })
    };
    let labels: Vec<Option<String>> = items.iter().map(|item| label(item)).collect();
    let names: Vec<String> = names.iter().map(|name| quoted(name)).collect();
    let changed: Vec<&String> =
        labels.iter().zip(&names).filter(|(label, name)| label.as_ref() != Some(*name)).flat_map(|(label, name)| label.iter().chain([name])).collect();
    let named = |text: &str| {
        let (toks, spans) = tokens_spanned(text);
        (0..toks.len()).any(|i| {
            matches!(toks[i], Tok::Word { .. })
                && !(i > 0 && toks[i - 1] == Tok::Punct('.'))
                && changed.contains(&&quoted(&text[spans[i].clone()]))
        })
    };
    if !clauses.iter().any(|c| named(c)) {
        return None;
    }
    let (mut own, mut read) = (Vec::with_capacity(items.len()), Vec::with_capacity(items.len()));
    for (n, item) in items.iter().enumerate() {
        let item = item.trim();
        // (Of two of one name neither can be read.)
        if item == "*" || item.ends_with(".*") || labels[n].is_some() && labels[..n].contains(&labels[n]) {
            return None;
        }
        let label = labels[n].clone().unwrap_or_else(|| format!("__u{n}"));
        own.push(if labels[n].is_some() { item.to_string() } else { format!("{item} AS {label}") });
        read.push(match names.get(n) {
            Some(name) => format!("__r.{label} AS {name}"),
            None => format!("__r.{label}"),
        });
    }
    let gap = if list_end < body.len() { " " } else { "" };
    Some(format!("SELECT {} FROM ({}{}{gap}{}) AS __r", read.join(", "), &body[..list_at], own.join(", "), &body[list_end..]))
}

/// A select item without its alias when it ends in one written without
/// `AS` (`count(*) n`, `t.a x`); the item itself otherwise.
fn bare_alias_cut(item: &str) -> &str {
    const ENDS_AN_EXPRESSION: &[&str] = &["END", "NULL", "TRUE", "FALSE", "UNKNOWN", "DESC", "ASC", "FIRST", "LAST", "ZONE"];
    let trimmed = item.trim_end();
    let word_start = trimmed.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
    let word = &trimmed[word_start..];
    if word_start == 0 || word.is_empty() || word.as_bytes()[0].is_ascii_digit() || ENDS_AN_EXPRESSION.iter().any(|k| word.eq_ignore_ascii_case(k)) {
        return trimmed;
    }
    let before = &trimmed[..word_start];
    // Only a space separates an alias from what it names.
    if !before.ends_with(char::is_whitespace) {
        return trimmed;
    }
    let head = before.trim_end();
    match head.bytes().last() {
        Some(b) if is_identifier_byte(b) || matches!(b, b')' | b'\'' | b'"' | b']') => {
            // `a IS x`, `x COLLATE y`: a keyword before the word makes it no alias.
            let prev_start = head.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
            let prev = &head[prev_start..];
            if ["IS", "NOT", "COLLATE", "AT", "AND", "OR", "LIKE", "ILIKE", "IN", "BETWEEN", "SIMILAR", "ESCAPE", "THEN", "ELSE", "WHEN", "CASE", "DISTINCT", "INTERVAL"]
                .iter()
                .any(|k| prev.eq_ignore_ascii_case(k))
            {
                return trimmed;
            }
            head
        }
        _ => trimmed,
    }
}

/// `id=ANY(ARRAY[1, 2])` with a space between the operator and the
/// quantifier, as its readers take it: written together, `ANY` was a function
/// that does not exist (`0A000`), or a part of a column's name.
fn quantifiers_apart(sql: &str) -> Option<String> {
    if !["any", "all", "some"].iter().any(|w| contains_ignore_ascii_case(sql, w.as_bytes())) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let (mut i, mut copied) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        if i > 0
            && b"=<>~*!@&|#".contains(&bytes[i - 1])
            && [&b"ANY"[..], b"ALL", b"SOME"].iter().any(|w| bytes[i..end].eq_ignore_ascii_case(w))
            && bytes[end..].trim_ascii_start().first() == Some(&b'(')
        {
            let o = out.get_or_insert_with(|| String::with_capacity(sql.len() + 8));
            o.push_str(&sql[copied..i]);
            o.push(' ');
            copied = i;
        }
        i = end;
    }
    let mut out = out?;
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `x LIKE y IS NULL`, `EXISTS (…) IS TRUE`, `a = 1 IS NOT FALSE` with the
/// operand of the test in parentheses, `(x LIKE y) IS NULL`, the form the
/// readers know. PostgreSQL binds a comparison, `LIKE`, `IN` and `BETWEEN`
/// tighter than `IS`, and `IS` tighter than `NOT`: read from the word before
/// it, `y IS NULL` was the pattern, or the statement was refused. A `NOT`
/// before a tested group is written over the test, `NOT ((a = 1) IS NULL)`.
/// `x ISNULL` and `x NOTNULL` are written `x IS NULL` and `x IS NOT NULL`:
/// few readers know the short words. `None` when there is none.
pub fn tested_conditions_grouped(sql: &str) -> Option<String> {
    /// What one parenthesis, or one `CASE`, holds.
    #[derive(Default)]
    struct Level {
        /// Where the operand being read began.
        start: Option<usize>,
        /// It holds an operator that binds tighter than `IS`.
        compares: bool,
        /// A `BETWEEN` whose `AND` is still to come.
        between: bool,
        /// The word before it is a `NOT`.
        negated: bool,
        /// Within an `UPDATE`'s `SET`, and before an assignment's `=`.
        set: bool,
        assigns: bool,
        /// The next group is a `DISTINCT ON`'s.
        distinct_on: bool,
        case: bool,
    }
    impl Level {
        fn next_operand(&mut self) {
            (self.start, self.compares, self.between, self.negated) = (None, false, false, false);
        }
    }
    const TESTS: [&str; 4] = ["NULL", "TRUE", "FALSE", "UNKNOWN"];
    const STARTS: &[&str] = &[
        "SELECT", "FROM", "WHERE", "ON", "USING", "HAVING", "BY", "OR", "RETURNING", "LIMIT", "OFFSET", "VALUES", "DEFAULT",
        "CHECK", "AS", "RETURN", "IF", "WITH", "UNION", "EXCEPT", "INTERSECT", "JOIN", "WHEN", "THEN", "ELSE",
    ];
    let bytes = sql.as_bytes();
    let tests = memchr::memchr2_iter(b'i', b'I', bytes).any(|at| {
        (at == 0 || !is_identifier_byte(bytes[at - 1]))
            && matches!(bytes.get(at + 1), Some(b's' | b'S'))
            && (bytes.get(at + 2).is_none_or(|b| !is_identifier_byte(*b))
                || bytes.get(at + 2..at + 6).is_some_and(|w| w.eq_ignore_ascii_case(b"null")))
    });
    if !tests && !contains_ignore_ascii_case(sql, b"notnull") {
        return None;
    }
    crate::core::cancel::text_read(sql.len());
    // The word at or after `i`, past blanks and comments.
    let word_after = |mut i: usize| -> (usize, usize) {
        while i < bytes.len() {
            if let Some(end) = skip_comment(bytes, i) {
                i = end.max(i + 1);
            } else if bytes[i].is_ascii_whitespace() {
                i += 1;
            } else {
                break;
            }
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        (start, i)
    };
    let is = |(from, to): (usize, usize), word: &str| bytes[from..to].eq_ignore_ascii_case(word.as_bytes());

    let mut levels: Vec<Level> = vec![Level::default()];
    // What goes in at a place, and how much of the text there it replaces.
    let mut put: Vec<(usize, &str, usize)> = Vec::new();
    // Where the last token ended.
    let mut last = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let from = i;
        let level = levels.last_mut()?;
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            level.start.get_or_insert(from);
            last = i;
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => {
                level.start.get_or_insert(from);
                levels.push(Level::default());
                i += 1;
            }
            b')' | b']' => {
                i += 1;
                while levels.len() > 1 && levels.pop().is_some_and(|l| l.case) {}
                let level = levels.last_mut()?;
                if std::mem::take(&mut level.distinct_on) {
                    level.next_operand();
                }
            }
            b',' | b';' => {
                i += 1;
                level.next_operand();
                level.assigns = level.set && bytes[from] == b',';
                level.set &= bytes[from] == b',';
            }
            b'+' | b'-' | b'*' | b'/' | b'<' | b'>' | b'=' | b'~' | b'!' | b'@' | b'#' | b'%' | b'^' | b'&' | b'|' | b'?' | b':' => {
                while i < bytes.len() && b"+-*/<>=~!@#%^&|?:".contains(&bytes[i]) && (i == from || skip_comment(bytes, i).is_none()) {
                    i += 1;
                }
                let mut symbol = &sql[from..i];
                // `a =-1`: a sign is a token of its own after these.
                if !symbol.contains(['~', '!', '@', '#', '%', '^', '&', '|', '?']) {
                    while symbol.len() > 1 && symbol.ends_with(['+', '-']) && !symbol.starts_with(['+', '-']) {
                        symbol = &symbol[..symbol.len() - 1];
                    }
                }
                if symbol == "=" && std::mem::take(&mut level.assigns) || matches!(symbol, "=>" | ":=") {
                    level.next_operand();
                } else {
                    // Only between two values: a `~` may stand before one,
                    // and a word taken for the start of a clause may have
                    // been a column.
                    level.compares |= level.start.is_some()
                        && matches!(
                            symbol,
                            "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" | "~" | "~*" | "!~" | "!~*" | "~~" | "!~~" | "~~*" | "!~~*"
                                | "@>" | "<@" | "&&" | "?" | "?|" | "?&"
                        );
                    if !symbol.starts_with(['=', '<', '>']) {
                        level.start.get_or_insert(from);
                    }
                }
            }
            b if is_identifier_byte(b) => {
                while i < bytes.len() && is_identifier_byte(bytes[i]) {
                    i += 1;
                }
                let word = (from, i);
                // `t.is`, `x AS is`: names, as is one a quote is glued to.
                let name = from > 0 && bytes[from - 1] == b'.' || bytes.get(i) == Some(&b'.');
                if name || b.is_ascii_digit() {
                    level.start.get_or_insert(from);
                } else if is(word, "CASE") {
                    level.start.get_or_insert(from);
                    levels.push(Level { case: true, ..Level::default() });
                } else if is(word, "END") && level.case {
                    levels.pop();
                } else if is(word, "AND") {
                    if !std::mem::take(&mut level.between) {
                        level.next_operand();
                    }
                } else if is(word, "NOT") {
                    let next = word_after(i);
                    if !["LIKE", "ILIKE", "IN", "BETWEEN", "SIMILAR"].iter().any(|k| is(next, k)) {
                        level.next_operand();
                        level.negated = true;
                    }
                } else if is(word, "SET") {
                    level.next_operand();
                    (level.set, level.assigns) = (true, true);
                } else if is(word, "DISTINCT") {
                    level.next_operand();
                    let next = word_after(i);
                    if is(next, "ON") {
                        level.distinct_on = true;
                        i = next.1;
                    }
                } else if is(word, "WITH") && level.start.is_some() && is(word_after(i), "TIME") {
                    // `x::timestamp with time zone`.
                } else if STARTS.iter().any(|k| is(word, k)) {
                    level.next_operand();
                    level.set &= !["SELECT", "FROM", "WHERE", "RETURNING", "WHEN", "ON"].iter().any(|k| is(word, k));
                } else if is(word, "EXISTS") {
                    level.start.get_or_insert(from);
                    level.compares = true;
                } else if is(word, "LIKE") || is(word, "ILIKE") || is(word, "IN") || is(word, "SIMILAR") {
                    level.compares |= level.start.is_some();
                } else if is(word, "BETWEEN") {
                    level.compares |= level.start.is_some();
                    level.between = true;
                } else if is(word, "ALL") && level.start.is_none() {
                    // `SELECT ALL a`, `UNION ALL`.
                } else if is(word, "IS")
                    || (is(word, "ISNULL") || is(word, "NOTNULL")) && bytes.get(word_after(i).0) != Some(&b'(')
                {
                    let test = if is(word, "IS") {
                        let mut next = word_after(i);
                        if is(next, "NOT") {
                            next = word_after(next.1);
                        }
                        if TESTS.iter().any(|t| is(next, t)) {
                            Some(next.1)
                        } else {
                            // `IS [NOT] DISTINCT FROM`, whose words begin nothing.
                            if is(next, "DISTINCT") {
                                next = word_after(next.1);
                            }
                            i = next.1.max(i);
                            None
                        }
                    } else {
                        Some(i)
                    };
                    if let (Some(end), Some(start)) = (test, level.start) {
                        let group = level.negated && bytes[start] == b'(' && matching_close(sql, start).is_some_and(|close| close + 1 == last);
                        if level.compares {
                            put.push((start, "(", 0));
                            put.push((last, ")", 0));
                        }
                        if !is(word, "IS") {
                            let glued = if last == from { " " } else { "" };
                            put.push((from, glued, 0));
                            put.push((from, if is(word, "ISNULL") { "IS NULL" } else { "IS NOT NULL" }, i - from));
                        }
                        if level.negated && (level.compares || group) {
                            put.push((start, "(", 0));
                            put.push((end, ")", 0));
                            level.negated = false;
                        }
                        level.compares = false;
                        i = end;
                    }
                } else {
                    // Here too a function called `isnull(…)`.
                    level.start.get_or_insert(from);
                }
            }
            _ => {
                i += 1;
                level.start.get_or_insert(from);
            }
        }
        last = i;
    }
    if put.is_empty() {
        return None;
    }
    put.sort_by_key(|(at, ..)| *at);
    let mut out = String::with_capacity(sql.len() + 5 * put.len());
    let mut copied = 0usize;
    for (at, text, replaced) in put {
        out.push_str(&sql[copied..at]);
        out.push_str(text);
        copied = at + replaced;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

pub fn statement_shorthands(sql: &str) -> Cow<'_, str> {
    let mut text = Cow::Borrowed(sql);
    if let Some(t) = quantifiers_apart(&text) {
        text = Cow::Owned(t);
    }
    if let Some(t) = tested_conditions_grouped(&text) {
        text = Cow::Owned(t);
    }
    // Before the casts go: the constant is read as the array's type.
    if let Some(t) = constant_of_an_array(&text) {
        text = Cow::Owned(t);
    }
    if let Some(t) = quantified_array_casts(&text) {
        text = Cow::Owned(t);
    }
    if let Some(t) = unlogged_and_select_into(&text) {
        text = Cow::Owned(t);
    }
    if let Some(t) = row_constructors(&text) {
        text = Cow::Owned(t);
    }
    if let Some(t) = derived_column_lists(&text) {
        text = Cow::Owned(t);
    }
    if let Some(t) = text_operators(&text) {
        text = Cow::Owned(t);
    }
    // Only in a select list: a `WHERE`'s, `ON`'s or `HAVING`'s `SIMILAR TO`
    // is the predicate matcher's, which pads a `char(n)` value and refuses
    // a pattern too deep (2201B) or too costly (54001) as PostgreSQL does;
    // lowered, those went to the regular-expression reader and answered
    // differently.
    if contains_ignore_ascii_case(&text, b"similar") {
        let lowered = crate::core::rql::check::lower_similar_to_where(&text, &in_select_list);
        if lowered != *text {
            text = Cow::Owned(lowered);
        }
    }
    if contains_ignore_ascii_case(&text, b"default")
        && let Some(at) = crate::core::rql::join::find_phrase(&text, &["DEFAULT", "VALUES"], 0)
        && text.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("INSERT"))
    {
        let after = &text[at + "DEFAULT".len()..];
        let values_end = at + "DEFAULT".len() + (after.len() - after.trim_start().len()) + "VALUES".len();
        text = Cow::Owned(format!("{}VALUES (DEFAULT){}", &text[..at], &text[values_end..]));
    }
    let trimmed = text.trim_start();
    if trimmed.len() > 6
        && trimmed.as_bytes()[..5].eq_ignore_ascii_case(b"TABLE")
        && trimmed.as_bytes()[5].is_ascii_whitespace()
    {
        let rest = trimmed[6..].trim_start();
        text = Cow::Owned(format!("SELECT * FROM {rest}"));
    }
    if contains_ignore_ascii_case(&text, b"table")
        && let Some(t) = table_queries(&text)
    {
        text = Cow::Owned(t);
    }
    if contains_ignore_ascii_case(&text, b"materialized") {
        let bytes = text.as_bytes();
        let mut out = String::with_capacity(text.len());
        let mut copied = 0;
        let mut i = 0;
        while i < bytes.len() {
            if let Some(end) = skip_quoted(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
            let at_word = i == 0 || !is_identifier_byte(bytes[i - 1]);
            if at_word && bytes.len() - i >= 2 && bytes[i..i + 2].eq_ignore_ascii_case(b"AS") && bytes.get(i + 2).is_some_and(|b| b.is_ascii_whitespace()) {
                let mut j = i + 2;
                let skip_ws = |mut k: usize| {
                    while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    k
                };
                j = skip_ws(j);
                let word = |k: usize, w: &[u8]| {
                    bytes.len() - k >= w.len()
                        && bytes[k..k + w.len()].eq_ignore_ascii_case(w)
                        && bytes.get(k + w.len()).is_none_or(|b| !is_identifier_byte(*b))
                };
                if word(j, b"NOT") {
                    j = skip_ws(j + 3);
                }
                if word(j, b"MATERIALIZED") {
                    let k = skip_ws(j + "MATERIALIZED".len());
                    if bytes.get(k) == Some(&b'(') {
                        out.push_str(&text[copied..i]);
                        out.push_str("AS ");
                        copied = k;
                        i = k;
                        continue;
                    }
                }
            }
            i += 1;
        }
        if copied > 0 {
            out.push_str(&text[copied..]);
            text = Cow::Owned(out);
        }
    }
    text
}

/// `TABLE t` where a query stands inside a statement (`CREATE TABLE … AS
/// TABLE t`, `INSERT INTO a TABLE t`, `(TABLE t)`, `UNION TABLE t`) as the
/// `SELECT * FROM t` it is; `None` when there is none. What reads a
/// statement's relations knows only `FROM`, so `t` was held to neither its
/// privileges nor its row-level security.
fn table_queries(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut depth = 0usize;
    // The word or the parenthesis before, and the statement's first word.
    // `AS` is one only where a `CREATE` or `PREPARE` takes its query after
    // it: elsewhere the word that follows is a label (`SELECT 1 AS table`).
    let mut before: &str = "";
    let mut first: Option<&str> = None;
    let mut query_after_as = true;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            before = "";
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            match bytes[i] {
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                _ => {}
            }
            if !bytes[i].is_ascii_whitespace() {
                before = match bytes[i] {
                    b'(' => "(",
                    b')' => ")",
                    _ => "",
                };
            }
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &sql[start..i];
        let named = sql[i..].trim_start();
        let leads = |words: &[&str]| first.is_some_and(|f| words.iter().any(|w| f.eq_ignore_ascii_case(w)));
        if word.eq_ignore_ascii_case("TABLE")
            && named.len() < sql.len() - i
            && named.bytes().next().is_some_and(|b| b == b'"' || is_identifier_byte(b))
            && !starts_with_keyword(named, "FROM")
            && (["(", "AS", "UNION", "INTERSECT", "EXCEPT", "ALL", "DISTINCT"].iter().any(|w| before.eq_ignore_ascii_case(w))
                || (depth == 0 && before != "label" && leads(&["INSERT", "WITH"]))
                || (depth == 0 && before == ")" && leads(&["CREATE"])))
        {
            out.push_str(&sql[copied..start]);
            out.push_str("SELECT * FROM");
            copied = i;
        }
        before = word;
        if word.eq_ignore_ascii_case("AS") {
            if !(depth == 0 && query_after_as && leads(&["CREATE", "PREPARE"])) {
                before = "label";
            }
            query_after_as = query_after_as && depth > 0;
        }
        first.get_or_insert(word);
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `sql` with every tab, line break, vertical tab and form feed outside
/// quotes made a space: whitespace to PostgreSQL, and one kind of it to the
/// parsers downstream, many of which test for a keyword followed by a space
/// (`CASE ` read `CASE` ending its line as a column named `CASE WHEN …`).
/// A string, a quoted identifier and a dollar-quoted body keep theirs, so a
/// routine's PL/pgSQL keeps its lines. Comments are expected gone already
/// (a line comment's end is its line break). Borrowed when nothing changes.
pub fn flatten_whitespace(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let odd = |b: u8| matches!(b, b'\n' | b'\r' | b'\t' | 0x0b | 0x0c);
    if !bytes.iter().any(|&b| odd(b)) {
        return Cow::Borrowed(sql);
    }
    let mut out = bytes.to_vec();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            i = quoted_end(bytes, i, b).max(i + 1);
            continue;
        }
        // A `$` after an identifier's character continues the identifier,
        // as PostgreSQL's lexer reads it; elsewhere it may open a body.
        if b == b'$' && !(i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')) {
            if let Some(end) = dollar_quote_end(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
        }
        if odd(b) {
            out[i] = b' ';
        }
        i += 1;
    }
    // Only ASCII bytes were replaced, by ASCII.
    Cow::Owned(String::from_utf8(out).expect("whitespace replaced by a space"))
}

/// Index just past the `quote`-delimited run opening at `start`, where a
/// doubled quote stands for itself (or the end of the text, unterminated).
pub fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut i = start + 1;
    while let Some(p) = memchr::memchr(quote, &bytes[i..]) {
        i += p;
        if bytes.get(i + 1) == Some(&quote) {
            i += 2;
            continue;
        }
        return i + 1;
    }
    bytes.len()
}

/// If a dollar quote opens at `start`, the length of its tag (`$$` is 2,
/// `$tag$` is 5). `None` when this `$` opens nothing — a `$1` placeholder
/// among them, since a tag cannot begin with a digit.
pub fn dollar_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
    let mut j = start + 1;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] >= 0x80) {
        if j == start + 1 && bytes[j].is_ascii_digit() {
            return None;
        }
        j += 1;
    }
    (j < bytes.len() && bytes[j] == b'$').then(|| j + 1 - start)
}

/// If a dollar-quoted string opens at `start`, the index just past its closing
/// tag — the end of the text when it is unterminated. `None` when this `$` is
/// not a dollar quote.
pub fn dollar_quote_end(bytes: &[u8], start: usize) -> Option<usize> {
    let tag_len = dollar_tag_len(bytes, start)?;
    let tag = &bytes[start..start + tag_len];
    let body = start + tag_len;
    Some(
        memchr::memmem::find(&bytes[body..], tag)
            .map_or(bytes.len(), |p| body + p + tag_len),
    )
}

/// Index just past the (possibly nested) block comment opening at `start`:
/// the end of the text for one that is never closed.
pub fn block_comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1usize;
    let mut i = start + 2;
    while i < bytes.len() && depth > 0 {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i.min(bytes.len())
}

/// If a quoted run — string, escape string, dollar-quoted string or quoted
/// identifier — opens at `i`, the index just past it. Nothing inside one is
/// syntax.
#[inline]
pub fn skip_quoted(bytes: &[u8], i: usize) -> Option<usize> {
    match bytes[i] {
        b'\'' => Some(string_literal_end(bytes, i, is_escape_string_quote(bytes, i))),
        b'"' => Some(quoted_end(bytes, i, b'"')),
        b'$' if i == 0 || !is_identifier_byte(bytes[i - 1]) => dollar_quote_end(bytes, i),
        _ => None,
    }
}

/// The first name in `sql` quoted SQL Server's way, `[name]`, where
/// PostgreSQL's grammar has no `[` (after `FROM`, `JOIN`, `INTO`, `UPDATE`
/// or `TABLE`, or as `].[`), as written with its brackets; `None` when there
/// is none. Strings, quoted identifiers and comments are skipped.
///
/// Such a statement sent over PostgreSQL's protocol or the native one (rdb
/// Studio's) was read as names with brackets in them: `FROM
/// [dbo].[DenevCloud.ERP.FeatureValues]` failed with "relation
/// 'featurevalues]' does not exist". It is refused where it enters, saying
/// what to write instead.
pub fn tsql_bracket_name(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    memchr::memchr(b'[', bytes)?;
    const BEFORE: [&[u8]; 5] = [b"FROM", b"JOIN", b"INTO", b"UPDATE", b"TABLE"];
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] != b'[' {
            i += 1;
            continue;
        }
        let dotted = i >= 2 && bytes[i - 1] == b'.' && bytes[i - 2] == b']';
        let mut j = i;
        while j > 0 && bytes[j - 1].is_ascii_whitespace() {
            j -= 1;
        }
        let spaced = j < i;
        let mut k = j;
        while k > 0 && is_identifier_byte(bytes[k - 1]) {
            k -= 1;
        }
        let keyword = spaced && (k == 0 || !is_identifier_byte(bytes[k - 1])) && BEFORE.iter().any(|w| bytes[k..j].eq_ignore_ascii_case(w));
        if dotted || keyword {
            let close = memchr::memchr(b']', &bytes[i..]).map_or(bytes.len(), |p| i + p + 1);
            return sql.get(i..close);
        }
        i += 1;
    }
    None
}

/// The first quoted identifier in `sql` holding a doubled quote (`"a""b"`,
/// the name `a"b`), as written; `None` when there is none. Strings, escape
/// strings, dollar quotes and comments are skipped.
///
/// The engine's identifier readers each strip a name's quotes their own way,
/// and none reads `""` as a quote: `CREATE TABLE "t"" x ""y" (…)` created a
/// table named `t`, and such a column failed with an unrelated error. Until
/// they share one reader, a statement naming such an identifier is refused
/// where it enters, before anything is created under a different name.
pub fn identifier_with_doubled_quote(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'"' {
            let end = quoted_end(bytes, i, b'"');
            // Between the opening quote and the closing one.
            let inner = &bytes[i + 1..end.saturating_sub(1).max(i + 1)];
            if memchr::memmem::find(inner, b"\"\"").is_some() {
                return Some(&sql[i..end]);
            }
            i = end;
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        i += 1;
    }
    None
}

/// The identifier `text` starts with (after whitespace), and the offset just
/// past it: a double-quoted one read whole, its spaces and case kept and
/// `""` read as `"`; a bare one up to the next whitespace, quotes trimmed, as
/// the readers that split on whitespace always took it. `None` for an empty
/// or unterminated name.
///
/// The one reader the statement parsers share for a name that may hold a
/// space: split on whitespace, `"c d" TEXT` was the column `c` of a type
/// `d" TEXT`, refused as "column type 'D"' is not supported yet".
pub fn leading_identifier(text: &str) -> Option<(String, usize)> {
    let bytes = text.as_bytes();
    let start = bytes.iter().position(|b| !b.is_ascii_whitespace())?;
    if bytes[start] == b'"' {
        let mut name = Vec::new();
        let mut i = start + 1;
        loop {
            match bytes.get(i)? {
                b'"' if bytes.get(i + 1) == Some(&b'"') => {
                    name.push(b'"');
                    i += 2;
                }
                b'"' => {
                    i += 1;
                    break;
                }
                b => {
                    name.push(*b);
                    i += 1;
                }
            }
        }
        let name = String::from_utf8(name).ok()?;
        return (!name.is_empty()).then_some((name, i));
    }
    let end = bytes[start..].iter().position(|b| b.is_ascii_whitespace()).map_or(bytes.len(), |n| start + n);
    let name = text[start..end].trim_matches('"').to_string();
    (!name.is_empty()).then_some((name, end))
}

/// Every qualified column reference in `text`: the byte span of its
/// qualifier including the final dot (`public.t.` in `public.t.id`, `t.` in
/// `t.*`), and the qualifier's names unquoted (`["public", "t"]`).
///
/// Quotes, comments and numbers are skipped, and so is a parenthesised
/// subquery, which has its own FROM. A schema-qualified call
/// (`pg_catalog.now()`) and what follows `::` are not column references.
fn qualified_references(text: &str) -> Vec<(usize, usize, Vec<String>)> {
    let bytes = text.as_bytes();
    // No dot, no qualifier: every statement's texts are asked, most of
    // them hold none, and the scan below is the per-statement cost.
    if memchr::memchr(b'.', bytes).is_none() {
        return Vec::new();
    }
    let ident_start = |b: u8| b.is_ascii_alphabetic() || b == b'_' || b == b'"' || b >= 0x80;
    let ident_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
    // One name at `i`: (where it starts, the offset past it), read without
    // a copy; only a qualifier's names are made into strings.
    let read = |i: usize| -> Option<(usize, usize)> {
        if bytes.get(i) == Some(&b'"') {
            let end = quoted_end(bytes, i, b'"');
            text.get(i + 1..end.saturating_sub(1))?;
            return Some((i, end));
        }
        let mut j = i;
        while j < bytes.len() && ident_byte(bytes[j]) {
            j += 1;
        }
        (j > i).then_some((i, j))
    };
    // A name as a qualifier carries it: kept quoted, since a quoted name is
    // matched by its exact case.
    let name_of = |(start, end): (usize, usize)| -> String {
        if bytes[start] == b'"' {
            let inner = &text[start + 1..end.saturating_sub(1)];
            format!("\"{}\"", inner.replace("\"\"", "\""))
        } else {
            text[start..end].to_string()
        }
    };
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let b = bytes[i];
        if b == b'\'' || b == b'$' && dollar_tag_len(bytes, i).is_some() {
            i = skip_quoted(bytes, i).unwrap_or(i + 1).max(i + 1);
            continue;
        }
        if b == b'(' {
            // A subquery's names are its own.
            let inner = text[i + 1..].trim_start();
            if ["SELECT", "WITH", "VALUES"].iter().any(|keyword| starts_with_keyword(inner, keyword)) {
                i = matching_close(text, i).map_or(bytes.len(), |c| c + 1);
                continue;
            }
            i += 1;
            continue;
        }
        if b.is_ascii_digit() {
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'.' || bytes[i] == b'_') {
                i += 1;
            }
            continue;
        }
        if b == b':' && bytes.get(i + 1) == Some(&b':') {
            // A cast's type name, which may be schema-qualified.
            i += 2;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            while i < bytes.len() && (ident_byte(bytes[i]) || matches!(bytes[i], b'.' | b'"')) {
                i += 1;
            }
            continue;
        }
        if ident_start(b) && (i == 0 || !ident_byte(bytes[i - 1])) {
            // The whole dotted chain: each name's span.
            let mut names: smallvec::SmallVec<[(usize, usize); 4]> = smallvec::SmallVec::new();
            let mut j = i;
            let mut star = false;
            while let Some((start, end)) = read(j) {
                names.push((start, end));
                if bytes.get(end) == Some(&b'.') {
                    if bytes.get(end + 1) == Some(&b'*') {
                        star = true;
                        j = end + 2;
                        break;
                    }
                    if bytes.get(end + 1).is_some_and(|c| ident_start(*c)) {
                        j = end + 1;
                        continue;
                    }
                }
                j = end;
                break;
            }
            if names.is_empty() {
                i += 1;
                continue;
            }
            // `q.name(` is a schema-qualified function, not a column.
            let call = text[j..].trim_start().starts_with('(');
            let qualifiers = if star { names.len() } else { names.len() - 1 };
            if qualifiers > 0 && !call {
                let span_end = names[qualifiers - 1].1 + 1;
                out.push((i, span_end, names[..qualifiers].iter().map(|n| name_of(*n)).collect()));
            }
            i = j.max(i + 1);
            continue;
        }
        i += 1;
    }
    out
}

/// Whether the qualifier `names` is one of `allowed`, each a dotted path
/// (`t`, `public.t`), compared name by name without regard to ASCII case.
fn qualifier_is(names: &[String], allowed: &str) -> bool {
    let parts: Vec<&str> = allowed.split('.').collect();
    parts.len() == names.len()
        && parts.iter().zip(names).all(|(a, n)| {
            // A quoted name is its exact spelling (`"T"` is not `t`), a bare
            // one folds (`T` is `t`), as PostgreSQL reads them. An allowed
            // name written quoted is held to that; one written bare may be a
            // catalogue name some caller unquoted, so it matches either way.
            let a: &str = a;
            let quoted_n = n.strip_prefix('"').and_then(|n| n.strip_suffix('"'));
            match a.strip_prefix('"').and_then(|a| a.strip_suffix('"')) {
                Some(a) => match quoted_n {
                    Some(quoted) => quoted == a,
                    None => n.to_ascii_lowercase() == a,
                },
                None => match quoted_n {
                    Some(quoted) => quoted == a,
                    None => a.eq_ignore_ascii_case(n),
                },
            }
        })
}

/// A qualifier's names as a message shows them, unquoted.
fn written(names: &[String]) -> String {
    names.iter().map(|n| n.trim_matches('"')).collect::<Vec<_>>().join(".")
}

/// The first qualifier in `text` (`q` in `q.col`, `public.t` in
/// `public.t.col`) that is none of `allowed`, as written; `None` when every
/// one names a relation the statement has.
///
/// A single-table statement's readers take the last segment of `q.col` and
/// drop the qualifier, so a qualifier naming no relation was ignored:
/// `DELETE FROM t WHERE nosuch.id = 1` deleted t's row 1, and `WHERE
/// nosuch.v > 0 OR id = 2` read t's `v`. PostgreSQL refuses both ("missing
/// FROM-clause entry", 42P01). `allowed` is what [`relation_qualifiers`]
/// gives, plus what a statement adds (`EXCLUDED`).
pub fn unknown_qualifier(text: &str, allowed: &[&str]) -> Option<String> {
    qualified_references(text)
        .into_iter()
        .find(|(_, _, names)| !allowed.iter().any(|a| qualifier_is(names, a)))
        .map(|(_, _, names)| written(&names))
}

/// [`unknown_qualifier`], [`respell_qualifier`] and [`strip_qualifiers`] in
/// one scan, for a text an `ON CONFLICT DO UPDATE` rewrites every row:
/// `Err` with the first qualifier none of `allowed` names (as written);
/// otherwise the text with `respell_from`'s qualifier written `respell_to.`
/// and each of `strip`'s removed.
pub fn resolve_qualifiers(
    text: &str,
    allowed: &[&str],
    respell_from: &str,
    respell_to: &str,
    strip: &[&str],
) -> Result<String, String> {
    let refs = qualified_references(text);
    let mut out = String::with_capacity(text.len());
    let mut from = 0;
    for (start, end, names) in refs {
        if !allowed.iter().any(|a| qualifier_is(&names, a)) {
            return Err(written(&names));
        }
        if qualifier_is(&names, respell_from) {
            out.push_str(&text[from..start]);
            out.push_str(respell_to);
            out.push('.');
            from = end;
        } else if strip.iter().any(|s| qualifier_is(&names, s)) {
            out.push_str(&text[from..start]);
            from = end;
        }
    }
    out.push_str(&text[from..]);
    Ok(out)
}

/// Whether `text` is exactly `q.*` for a `q` in `allowed` (`t.*`,
/// `public.t.*`, `"x".*`).
pub fn is_qualified_star(text: &str, allowed: &[&str]) -> bool {
    let text = text.trim();
    let Some(head) = text.strip_suffix(".*") else { return false };
    let refs = qualified_references(text);
    refs.len() == 1
        && refs[0].0 == 0
        && refs[0].1 == head.len() + 1
        && allowed.iter().any(|a| qualifier_is(&refs[0].2, a))
}

/// `text` with each qualifier that is one of `strip` removed: `t0.v` as `v`,
/// `"public"."t"."id"` as `"id"`.
pub fn strip_qualifiers(text: &str, strip: &[&str]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut from = 0;
    for (start, end, names) in qualified_references(text) {
        if strip.iter().any(|s| qualifier_is(&names, s)) {
            out.push_str(&text[from..start]);
            from = end;
        }
    }
    out.push_str(&text[from..]);
    out
}

/// `text` with each qualifier that is `from` written as `to.`: `"excluded"."v"`
/// as `EXCLUDED."v"`, so one spelling is left for a reader that looks for it.
pub fn respell_qualifier(text: &str, from: &str, to: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut from_at = 0;
    for (start, end, names) in qualified_references(text) {
        if qualifier_is(&names, from) {
            out.push_str(&text[from_at..start]);
            out.push_str(to);
            out.push('.');
            from_at = end;
        }
    }
    out.push_str(&text[from_at..]);
    out
}

/// A relation or column name as written (`t`, `"T"`, `public."a.b"`), as the
/// name it stands for: the last segment outside double quotes, unquoted,
/// its doubled quotes one. Dots inside quotes are the name's own: SQL
/// Server's `[DenevCloud.ERP.Colors]` is one table.
pub fn bare_name(raw: &str) -> String {
    let last = last_name_segment(raw.trim()).trim();
    match last.strip_prefix('"').and_then(|l| l.strip_suffix('"')) {
        Some(inner) => inner.replace("\"\"", "\""),
        None => last.to_string(),
    }
}

/// The last segment of a possibly schema-qualified name as written
/// (`public.t` → `t`, `"public"."T"` → `"T"`, `"a.b"` → `"a.b"`): dots inside
/// double quotes do not split it. Quotes are kept for the caller to trim.
///
/// The catalogue has one namespace and every reader resolves a qualified
/// relation by its last segment, so a name that is stored must be stored the
/// same way: `CREATE TABLE "public"."q1"` once stored `public"."q1`, which no
/// reader, and not even `DROP TABLE`, could name again.
pub fn last_name_segment(raw: &str) -> &str {
    let bytes = raw.as_bytes();
    let mut i = 0;
    let mut start = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => i = quoted_end(bytes, i, b'"'),
            b'.' => {
                start = i + 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    let last = &raw[start..];
    if last.is_empty() {
        raw
    } else {
        last
    }
}

/// The qualifiers a single relation is known by: its alias alone when it has
/// one (PostgreSQL hides the name behind it), else its name and its name in
/// the default schema (`t`, `public.t`), and the schema-qualified name as
/// written when that is another schema.
pub fn relation_qualifiers(relation: &str, alias: Option<&str>) -> Vec<String> {
    if let Some(alias) = alias {
        // A quoted alias keeps its quotes: [`qualifier_is`] then holds it to
        // its exact spelling, as PostgreSQL does (`AS "X"` is not `x`).
        return vec![alias.to_string()];
    }
    let parts: Vec<String> = relation.split('.').map(|p| p.trim_matches('"').to_string()).collect();
    let name = parts.last().cloned().unwrap_or_default();
    let mut out = vec![name.clone(), format!("public.{name}")];
    if parts.len() > 1 {
        out.push(parts.join("."));
    }
    out
}

/// The refusal for a qualifier [`unknown_qualifier`] found, in PostgreSQL's
/// words (42P01).
pub fn missing_from_entry(qualifier: &str) -> String {
    format!("missing FROM-clause entry for table \"{qualifier}\"")
}

/// Whether `needle` occurs anywhere in `text`, ignoring ASCII case, quotes
/// and comments included: a scanner's cheap precondition, so one that can
/// only match where these bytes are can skip a statement that has none.
/// An empty `needle` is in no text: it is asked for the names of objects, and
/// one kept without a name is named by no statement.
pub fn contains_ignore_ascii_case(text: &str, needle: &[u8]) -> bool {
    let b = text.as_bytes();
    if needle.is_empty() || b.len() < needle.len() {
        return false;
    }
    // Searched for by its least common byte, not its first: a statement's
    // values are mostly text and numbers, where `i` or `p` occur every few
    // bytes and a search led by them checked a candidate at each.
    // Read from a table: a statement asks this dozens of times.
    let mut at = 0;
    for j in 1..needle.len() {
        if COMMONNESS[needle[j] as usize] < COMMONNESS[needle[at] as usize] {
            at = j;
        }
    }
    let rare = needle[at];
    // A hit at `k` (counted from `at`) puts the needle at `k`: the window
    // leaves room for the bytes on either side of `rare`.
    let window = &b[at..b.len() - (needle.len() - 1 - at)];
    let fits = |k: usize| b[k..k + needle.len()].eq_ignore_ascii_case(needle);
    if rare.is_ascii_alphabetic() {
        memchr::memchr2_iter(rare.to_ascii_uppercase(), rare.to_ascii_lowercase(), window).any(fits)
    } else {
        memchr::memchr_iter(rare, window).any(fits)
    }
}

static COMMONNESS: [u8; 256] = {
    let mut table = [0; 256];
    let mut b = 0;
    while b < 256 {
        table[b] = commonness(b as u8);
        b += 1;
    }
    table
};

/// How often a byte occurs in SQL text and the values in it, roughly: the
/// rarest byte of a needle is the one searched for.
const fn commonness(b: u8) -> u8 {
    match b.to_ascii_lowercase() {
        b' ' => 255,
        b'e' => 200,
        b't' => 190,
        b'a' => 185,
        b'o' => 180,
        b'i' => 178,
        b'n' => 175,
        b's' => 170,
        b'r' => 165,
        b'0'..=b'9' => 160,
        b'h' => 150,
        b'l' => 140,
        b'd' => 135,
        b'c' => 130,
        b'u' => 125,
        b',' | b'\'' => 120,
        b'm' => 115,
        b'f' => 110,
        b'p' => 108,
        b'g' => 100,
        b'w' | b'y' => 95,
        b'b' => 90,
        b'.' | b'(' | b')' => 80,
        b'v' => 70,
        b'k' => 60,
        b'_' => 40,
        b'x' => 30,
        b'j' => 25,
        b'q' => 20,
        b'z' => 15,
        _ => 50,
    }
}

/// How often `needle` (not empty) is in `text`, ASCII case ignored, as
/// [`contains_ignore_ascii_case`] looks for it.
pub fn count_ignore_ascii_case(text: &str, needle: &[u8]) -> usize {
    let b = text.as_bytes();
    memchr::memchr2_iter(needle[0].to_ascii_uppercase(), needle[0].to_ascii_lowercase(), b)
        .filter(|&i| b.len() - i >= needle.len() && b[i..i + needle.len()].eq_ignore_ascii_case(needle))
        .count()
}

/// `sql` from its first word on: leading whitespace and `--` / `/* */`
/// comments skipped. What a check that reads a statement's first words
/// must look at: a script's statement often begins with a note.
///
/// Comments end where [`skip_comment`] ends them, as in every reader: one
/// left open is refused where statements enter ([`settled_comments`]), so
/// `/* /* */ DROP TABLE t` has no first word and does not run.
pub fn after_leading_comments(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut i = 0;
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            return "";
        }
        match skip_comment(bytes, i) {
            Some(end) => i = end,
            None => return &sql[i..],
        }
    }
}

/// A `CREATE`, `ALTER` or `DROP` without its comments and with one space
/// between its first keywords; `None` for any other statement and for one
/// that is written so.
///
/// What a schema change is and which tables it names is asked of its words in
/// many places (a block's undo and its deferred drops, a group's log): one
/// behind a comment, or `DROP  TABLE t`, was no schema change to them, and
/// stayed when its block was rolled back.
pub(crate) fn plain_schema_change(sql: &str) -> Option<String> {
    const FIRST: &[&str] = &[
        "CREATE", "ALTER", "DROP", "OR", "REPLACE", "GLOBAL", "LOCAL", "TEMP", "TEMPORARY", "UNLOGGED", "UNIQUE", "TABLE", "INDEX",
        "CONCURRENTLY", "IF", "NOT", "EXISTS", "ONLY",
    ];
    let head = after_leading_comments(sql);
    if !FIRST[..3].iter().any(|verb| starts_with_keyword(head, verb)) {
        return None;
    }
    let bytes = head.as_bytes();
    let mut out = String::new();
    let (mut i, mut kept) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        // (A line comment's newline stays.)
        let Some(end) = skip_comment(bytes, i) else {
            i += 1;
            continue;
        };
        out.push_str(&head[kept..i]);
        if !out.ends_with(|c: char| c.is_ascii_whitespace()) {
            out.push(' ');
        }
        i = end;
        while bytes.get(i) == Some(&b' ') {
            i += 1;
        }
        kept = i;
    }
    let bare = if kept == 0 {
        head
    } else {
        out.push_str(&head[kept..]);
        out.trim_end()
    };
    let bytes = bare.as_bytes();
    let mut first = String::new();
    let mut at = 0;
    loop {
        let word = bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let gap = bytes[at + word..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        if gap == 0 || !FIRST.iter().any(|w| bare[at..at + word].eq_ignore_ascii_case(w)) {
            break;
        }
        first.push_str(&bare[at..at + word]);
        first.push(' ');
        at += word + gap;
    }
    let spaced = first != bare[..at];
    // (Nor a comment before its first word.)
    if !spaced && kept == 0 && head.len() == sql.trim_start().len() {
        return None;
    }
    first.push_str(&bare[at..]);
    Some(first)
}

/// The index of the line end, `\n` or `\r`, of the `--` comment at `i`.
#[inline]
pub fn line_comment_end(bytes: &[u8], i: usize) -> usize {
    memchr::memchr2(b'\n', b'\r', &bytes[i..]).map_or(bytes.len(), |p| i + p)
}

/// If a comment opens at `i`, the index just past it (a line comment ends
/// before its newline).
#[inline]
pub fn skip_comment(bytes: &[u8], i: usize) -> Option<usize> {
    match (bytes[i], bytes.get(i + 1)) {
        (b'-', Some(b'-')) => Some(line_comment_end(bytes, i)),
        (b'/', Some(b'*')) => Some(block_comment_end(bytes, i)),
        _ => None,
    }
}

/// The typed literals [`typed_literals_as_casts`] rewrites: the words of the
/// type, longest spelling first, and the cast it becomes.
const TYPED_LITERAL_TYPES: &[(&[&str], &str)] = &[
    (&["TIMESTAMP", "WITH", "TIME", "ZONE"], "timestamptz"),
    (&["TIMESTAMP", "WITHOUT", "TIME", "ZONE"], "timestamp"),
    (&["TIME", "WITHOUT", "TIME", "ZONE"], "time"),
    (&["TIME", "WITH", "TIME", "ZONE"], "timetz"),
    (&["BIT", "VARYING"], "varbit"),
    (&["DOUBLE", "PRECISION"], "float8"),
    (&["TIMESTAMPTZ"], "timestamptz"),
    (&["TIMESTAMP"], "timestamp"),
    (&["TIME"], "time"),
    (&["DATE"], "date"),
    (&["INTERVAL"], "interval"),
    (&["NUMERIC"], "numeric"),
    (&["DECIMAL"], "numeric"),
    (&["INTEGER"], "integer"),
    (&["INT"], "integer"),
    (&["INT4"], "integer"),
    (&["INT2"], "smallint"),
    (&["SMALLINT"], "smallint"),
    (&["INT8"], "bigint"),
    (&["BIGINT"], "bigint"),
    (&["BOOLEAN"], "boolean"),
    (&["BOOL"], "boolean"),
    (&["REAL"], "real"),
    (&["FLOAT4"], "real"),
    (&["FLOAT8"], "float8"),
    (&["TEXT"], "text"),
    (&["VARCHAR"], "varchar"),
    (&["UUID"], "uuid"),
    (&["JSON"], "json"),
    (&["JSONB"], "jsonb"),
    // The network, geometric, range and binary types: `inet '10.0.0.5'`,
    // `point '(1,2)'`, `int4range '[1,5)'` were read as a column of that
    // name ("column \"inet '10.0.0.5'\" does not exist").
    (&["TIMETZ"], "timetz"),
    (&["INET"], "inet"),
    (&["CIDR"], "cidr"),
    (&["MACADDR8"], "macaddr8"),
    (&["MACADDR"], "macaddr"),
    (&["POINT"], "point"),
    (&["LINE"], "line"),
    (&["LSEG"], "lseg"),
    (&["BOX"], "box"),
    (&["PATH"], "path"),
    (&["POLYGON"], "polygon"),
    (&["CIRCLE"], "circle"),
    (&["INT4RANGE"], "int4range"),
    (&["INT8RANGE"], "int8range"),
    (&["NUMRANGE"], "numrange"),
    (&["DATERANGE"], "daterange"),
    (&["TSRANGE"], "tsrange"),
    (&["TSTZRANGE"], "tstzrange"),
    (&["BYTEA"], "bytea"),
    (&["VARBIT"], "varbit"),
    // `bit '1010'` keeps every bit, where `'1010'::bit` is one.
    (&["BIT"], "\"bit\""),
    (&["CHARACTER", "VARYING"], "varchar"),
    (&["CHARACTER"], "bpchar"),
    (&["CHAR"], "bpchar"),
    (&["BPCHAR"], "bpchar"),
];

/// SQL's typed literal — `DATE '2024-01-02'`, `NUMERIC '1.50'`, `TIMESTAMP
/// WITH TIME ZONE '…'` — rewritten as the cast it means (`'2024-01-02'::date`),
/// which every reader of a value already handles; `None` when there is none.
///
/// Read as written, the prefix form reached a text column as its own source
/// characters (`DATE '2024-01-02'` stored as `DATE '2024-01-02'`, silently),
/// was refused by a NUMERIC or BOOLEAN column, and failed to plan against a
/// DATE column in a `WHERE`. Strings, quoted identifiers, dollar quotes and
/// comments are skipped; a type word is one only at a word boundary and
/// directly before a standard string, so `AT TIME ZONE 'UTC'` and a column
/// named `date` are left alone. `INTERVAL '3' MONTH` becomes
/// `'3 month'::interval`; a field qualifier on anything but a whole number
/// is left as written. A length or a precision goes with the type:
/// `bit(3) '1010'` is `'1010'::bit(3)`.
pub fn typed_literals_as_casts(sql: &str) -> Option<String> {
    if !sql.contains('\'') {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b':' | b'"'));
        if !(boundary && bytes[i].is_ascii_alphabetic()) {
            i += 1;
            continue;
        }
        let word_end = |from: usize| bytes[from..].iter().position(|b| !is_identifier_byte(*b)).map_or(bytes.len(), |p| from + p);
        // Every type's words are followed by white space and then a quote or
        // the type's next word, and each begins with one of the listed first
        // words. A word that is followed by neither, or is none of those
        // (nearly every word of a statement), is no typed literal, and is
        // passed without trying each type's words on it: this ran on every
        // word of every statement holding a string, sixty types a word.
        let first_end = word_end(i);
        let after = bytes[first_end..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        let next = bytes.get(first_end + after);
        let may_follow = after > 0 && next.is_some_and(|b| *b == b'\'' || b.is_ascii_alphabetic())
            || next == Some(&b'(') && bytes.get(first_end + after + 1).is_some_and(u8::is_ascii_digit);
        if !may_follow || !TYPED_LITERAL_TYPES.iter().any(|(words, _)| words[0].eq_ignore_ascii_case(&sql[i..first_end])) {
            i = first_end;
            continue;
        }
        let found = TYPED_LITERAL_TYPES.iter().find_map(|(words, cast)| {
            let mut at = i;
            for (n, word) in words.iter().enumerate() {
                if n > 0 {
                    let gap = bytes[at..].iter().take_while(|b| b.is_ascii_whitespace()).count();
                    if gap == 0 {
                        return None;
                    }
                    at += gap;
                }
                let end = word_end(at);
                if !sql[at..end].eq_ignore_ascii_case(word) {
                    return None;
                }
                at = end;
            }
            let mut gap = bytes[at..].iter().take_while(|b| b.is_ascii_whitespace()).count();
            // `(3)` or `(5, 2)`. MySQL's `CHAR(65) 'a'` is a call and an
            // alias, and its literals take no length.
            let mut modifier = "";
            if bytes.get(at + gap) == Some(&b'(') && !crate::core::statement_clock::front_end() {
                let open = at + gap;
                let close = open + 1 + bytes[open + 1..].iter().take_while(|b| b.is_ascii_digit() || matches!(b, b',' | b' ')).count();
                if bytes.get(close) != Some(&b')') {
                    return None;
                }
                modifier = &sql[open..=close];
                at = close + 1;
                gap = bytes[at..].iter().take_while(|b| b.is_ascii_whitespace()).count();
            }
            let quote = at + gap;
            // A standard string directly after the type, not an escape string
            // (`E'…'` begins with a letter, so it never matches here).
            if gap == 0 && modifier.is_empty() || bytes.get(quote) != Some(&b'\'') {
                return None;
            }
            let close = string_literal_end(bytes, quote, false);
            if close > bytes.len() || bytes[close - 1] != b'\'' || close == quote + 1 {
                return None;
            }
            if *cast == "interval" && modifier.is_empty() {
                let skipped = sql[close..].len() - sql[close..].trim_start().len();
                let after = &sql[close + skipped..];
                let next = &after[..after.bytes().position(|b| !is_identifier_byte(b)).unwrap_or(after.len())];
                if let Some(field) = ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"].iter().find(|f| next.eq_ignore_ascii_case(f)) {
                    // `INTERVAL '3' MONTH`: a whole number with one field is
                    // that many of the field, which the cast form can say
                    // (`'3 month'::interval`). Unread, the field word was
                    // left behind: in a WHERE the statement was refused, and
                    // in a select list it became the column's alias and the
                    // number was read as seconds, so `d - INTERVAL '90' DAY`
                    // answered `d`. A body with its own units, or a range
                    // (`'1 2' DAY TO HOUR`), is the interval it says.
                    let body = &sql[quote + 1..close - 1];
                    let digits = body.strip_prefix(['-', '+']).unwrap_or(body);
                    let whole = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
                    let rest = after[next.len()..].trim_start();
                    let range = rest.get(..2).is_some_and(|w| w.eq_ignore_ascii_case("TO"))
                        && rest.as_bytes().get(2).is_none_or(|b| !is_identifier_byte(*b));
                    if !whole || range {
                        // MySQL's `INTERVAL '1.5' DAY` is read by its own
                        // rules.
                        if crate::core::statement_clock::front_end() {
                            return None;
                        }
                        let (said, used) = crate::core::rql::type_names::interval_of_fields(body, after)?;
                        return Some((quote, close + skipped + used, *cast, modifier, Some(format!("'{said}'"))));
                    }
                    let end = close + skipped + next.len();
                    return Some((quote, end, *cast, modifier, Some(format!("'{body} {}'", field.to_ascii_lowercase()))));
                }
            }
            Some((quote, close, *cast, modifier, None))
        });
        // `AS OF TIMESTAMP '…'` names a point (`CREATE BRANCH … AS OF
        // TIMESTAMP`, a temporal `FOR SYSTEM_TIME AS OF`), not a value: its
        // reader takes the prefix form, and a cast there is a syntax error.
        // So does `AT TIME '…'` (`RESTORE DATABASE`, `VERIFY BACKUP`).
        let found = found.filter(|_| !before_a_point(&sql[..i]));
        match found {
            Some((quote, close, cast, modifier, written)) => {
                let o = out.get_or_insert_with(|| String::with_capacity(sql.len() + 16));
                o.push_str(&sql[copied..i]);
                o.push_str(written.as_deref().unwrap_or(&sql[quote..close]));
                o.push_str("::");
                // `bit(3)`, whose name needs its quotes only alone.
                o.push_str(if modifier.is_empty() { cast } else { cast.trim_matches('"') });
                o.push_str(modifier);
                copied = close;
                i = close;
            }
            None => i = word_end(i),
        }
    }
    out.map(|mut o| {
        o.push_str(&sql[copied..]);
        o
    })
}

/// PostgreSQL 16's `date_add(t, i)` and `date_subtract(t, i)` as the
/// arithmetic they are, `(t)::timestamptz + (i)` and `… - (i)`: the first
/// argument is a `timestamptz` there, so an untyped `'1997-07-01'` is read as
/// one. go-tpc's TPC-H defines its Q15 view with `date_add`, which was
/// refused as an unknown function. The three-argument form, with a time
/// zone, is left to fail as before. `date(x)`, PostgreSQL's function form
/// of a cast (TPC-H's `o_orderdate >= date('1993-10-01')`), becomes
/// `((x)::date)` here too. `None` when there is none.
pub fn date_add_as_arithmetic(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"date") {
        return None;
    }
    let mut current: Option<String> = None;
    // An argument may itself be a call; each pass rewrites the outermost.
    for _ in 0..8 {
        let text = current.as_deref().unwrap_or(sql);
        match date_add_once(text) {
            Some(next) => current = Some(next),
            None => break,
        }
    }
    current
}

fn date_add_once(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'"'));
        let word_end = bytes[i..].iter().position(|b| !is_identifier_byte(*b)).map_or(bytes.len(), |p| i + p);
        if !boundary || word_end == i {
            i += 1;
            continue;
        }
        let word = &sql[i..word_end];
        let op = if word.eq_ignore_ascii_case("date_add") {
            '+'
        } else if word.eq_ignore_ascii_case("date_subtract") {
            '-'
        } else if word.eq_ignore_ascii_case("date") && !sql[..i].trim_end().ends_with("::") {
            'd'
        } else {
            i = word_end;
            continue;
        };
        let open = word_end + bytes[word_end..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        if bytes.get(open) != Some(&b'(') {
            i = word_end;
            continue;
        }
        let close = crate::core::rql::expr::matching_paren(sql, open)?;
        let inner = &sql[open + 1..close];
        // The top-level commas of the argument list.
        let (ib, mut depth, mut commas, mut k) = (inner.as_bytes(), 0i32, Vec::new(), 0usize);
        while k < ib.len() {
            if let Some(end) = skip_quoted(ib, k) {
                k = end.max(k + 1);
                continue;
            }
            match ib[k] {
                b'(' | b'[' => depth += 1,
                b')' | b']' => depth -= 1,
                b',' if depth == 0 => commas.push(k),
                _ => {}
            }
            k += 1;
        }
        if op == 'd' {
            let arg = inner.trim();
            if !commas.is_empty() || arg.is_empty() {
                i = word_end;
                continue;
            }
            return Some(format!("{}(({arg})::date){}", &sql[..i], &sql[close + 1..]));
        }
        if commas.len() != 1 {
            i = word_end;
            continue;
        }
        let (when, by) = (inner[..commas[0]].trim(), inner[commas[0] + 1..].trim());
        if when.is_empty() || by.is_empty() {
            i = word_end;
            continue;
        }
        return Some(format!("{}(({when})::timestamptz {op} ({by})){}", &sql[..i], &sql[close + 1..]));
    }
    None
}

/// Whether `before` ends with the words `AS OF` or with `AT` (any case, any
/// spacing). No expression ends in a bare `AT`: `AT TIME ZONE` has the word
/// `ZONE` before its string, and is no typed literal.
fn before_a_point(before: &str) -> bool {
    let mut words = before.split_ascii_whitespace().rev();
    match words.next() {
        Some(word) if word.eq_ignore_ascii_case("AT") => true,
        Some(word) if word.eq_ignore_ascii_case("OF") => words.next().is_some_and(|w| w.eq_ignore_ascii_case("AS")),
        _ => false,
    }
}

/// `x = ANY (SELECT …)` and `x = SOME (SELECT …)` as `x IN (SELECT …)`,
/// and `x <> ALL (SELECT …)` as `x NOT IN (SELECT …)`: the standard defines
/// them as the same predicates, NULLs included, so the rewrite holds in
/// every context. Read as they were, the subquery reached the scalar
/// substitution and failed as "a subquery used as a value returned 2 rows".
///
/// Any other operator with a quantified subquery (`> ANY`, `= ALL`, `<> ANY`)
/// is refused as not supported: answering it through `min` or `max` holds
/// in a WHERE but not under `NOT` when the subquery yields a NULL. `ANY`
/// over an array (`= ANY (ARRAY[…])`, `= ANY ('{…}')`) is left alone.
/// `Ok(None)` when there is nothing to rewrite.
pub fn quantified_subqueries(sql: &str) -> Result<Option<String>, String> {
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'"'));
        if !(boundary && bytes[i].is_ascii_alphabetic()) {
            i += 1;
            continue;
        }
        let word_end = bytes[i..].iter().position(|b| !is_identifier_byte(*b)).map_or(bytes.len(), |p| i + p);
        let word = &sql[i..word_end];
        let quantifier = ["ANY", "SOME", "ALL"].into_iter().find(|q| word.eq_ignore_ascii_case(q));
        let Some(quantifier) = quantifier else {
            i = word_end;
            continue;
        };
        // `(` then `SELECT` or `WITH`: a subquery, not an array.
        let open = word_end + bytes[word_end..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        let subquery = bytes.get(open) == Some(&b'(') && {
            let inner = sql[open + 1..].trim_start();
            let head = &inner[..inner.bytes().position(|b| !is_identifier_byte(b)).unwrap_or(inner.len())];
            head.eq_ignore_ascii_case("SELECT") || head.eq_ignore_ascii_case("WITH")
        };
        if !subquery {
            i = word_end;
            continue;
        }
        // The comparison operator just before the quantifier.
        let before = sql[..i].trim_end();
        let op = ["<>", "!=", "<=", ">=", "=", "<", ">"].into_iter().find(|op| before.ends_with(op));
        let Some(op) = op else {
            i = word_end;
            continue;
        };
        let op_at = before.len() - op.len();
        let replacement = match (op, quantifier.eq_ignore_ascii_case("ALL")) {
            ("=", false) => "IN",
            ("<>" | "!=", true) => "NOT IN",
            // Answered with the subquery's values in hand, by the executor
            // (`find_quantified_subquery`).
            _ => {
                i = word_end;
                continue;
            }
        };
        let o = out.get_or_insert_with(|| String::with_capacity(sql.len() + 8));
        o.push_str(&sql[copied..op_at]);
        // `x=ANY(` has no space before the operator to keep.
        if op_at > 0 && !bytes[op_at - 1].is_ascii_whitespace() {
            o.push(' ');
        }
        o.push_str(replacement);
        o.push(' ');
        copied = open;
        i = open;
    }
    Ok(out.map(|mut o| {
        o.push_str(&sql[copied..]);
        o
    }))
}

/// A comparison with a quantified subquery, `x > ANY (SELECT …)`: where its
/// operand begins, the operator, whether it is `ALL`, where the subquery's
/// parenthesis closes (exclusive end), and the subquery.
#[derive(Debug, Clone, PartialEq)]
pub struct QuantifiedSubquery {
    pub start: usize,
    pub operand: String,
    pub op: &'static str,
    pub all: bool,
    pub end: usize,
    pub inner_sql: String,
}

/// The first `x op ANY|SOME|ALL (SELECT …)` of `sql` outside quotes, or
/// `None`. `Err` when its operand cannot be told apart from what precedes it.
pub fn find_quantified_subquery(sql: &str) -> Option<Result<QuantifiedSubquery, String>> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'"'));
        if !(boundary && bytes[i].is_ascii_alphabetic()) {
            i += 1;
            continue;
        }
        let word_end = bytes[i..].iter().position(|b| !is_identifier_byte(*b)).map_or(bytes.len(), |p| i + p);
        let word = &sql[i..word_end];
        let Some(quantifier) = ["ANY", "SOME", "ALL"].into_iter().find(|q| word.eq_ignore_ascii_case(q)) else {
            i = word_end;
            continue;
        };
        let open = word_end + bytes[word_end..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        let subquery = bytes.get(open) == Some(&b'(') && {
            let inner = sql[open + 1..].trim_start();
            let head = &inner[..inner.bytes().position(|b| !is_identifier_byte(b)).unwrap_or(inner.len())];
            head.eq_ignore_ascii_case("SELECT") || head.eq_ignore_ascii_case("WITH")
        };
        let before = sql[..i].trim_end();
        let op = ["<>", "!=", "<=", ">=", "=", "<", ">"].into_iter().find(|op| before.ends_with(op));
        let (true, Some(op)) = (subquery, op) else {
            i = word_end;
            continue;
        };
        let Some(close) = matching_close(sql, open) else {
            return Some(Err("a quantified subquery is missing its closing parenthesis".to_string()));
        };
        let op_at = before.len() - op.len();
        let Some(start) = operand_start(sql, op_at) else {
            return Some(Err(format!(
                "the left operand of {op} {} (subquery) could not be read; parenthesise it",
                quantifier.to_ascii_uppercase()
            )));
        };
        return Some(Ok(QuantifiedSubquery {
            start,
            operand: sql[start..op_at].trim().to_string(),
            op: if op == "!=" { "<>" } else { op },
            all: quantifier.eq_ignore_ascii_case("ALL"),
            end: close + 1,
            inner_sql: sql[open + 1..close].trim().to_string(),
        }));
    }
    None
}

/// Whether `sql[at..]` stands in a select list: the nearest clause keyword
/// before it, at its own query level, is `SELECT` (not `FROM`, `WHERE`,
/// `ON`, `HAVING`, …). Parentheses that are no subquery (a call, a CASE's
/// group) are looked through; a subquery's own opening ends the search.
pub(crate) fn in_select_list(sql: &str, at: usize) -> bool {
    const ENDS: &[&str] = &[
        "FROM", "WHERE", "ON", "HAVING", "GROUP", "ORDER", "LIMIT", "OFFSET", "SET", "VALUES", "RETURNING", "USING",
        "JOIN", "CHECK", "WINDOW", "FETCH", "INTO",
    ];
    let bytes = sql.as_bytes();
    // Which bytes are inside a quoted run or a comment.
    let mut quoted = vec![false; bytes.len()];
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            let end = end.max(i + 1).min(bytes.len());
            quoted[i..end].iter_mut().for_each(|q| *q = true);
            i = end;
            continue;
        }
        i += 1;
    }
    let mut depth = 0i32;
    let mut k = at.min(bytes.len());
    while k > 0 {
        k -= 1;
        if quoted[k] {
            continue;
        }
        match bytes[k] {
            b')' => depth += 1,
            b'(' => {
                if depth > 0 {
                    depth -= 1;
                } else {
                    // An enclosing parenthesis: a subquery's ends the level.
                    let inner = sql[k + 1..].trim_start();
                    let head: String = inner.bytes().take_while(|b| is_identifier_byte(*b)).map(|b| b as char).collect();
                    if head.eq_ignore_ascii_case("SELECT") || head.eq_ignore_ascii_case("WITH") {
                        return false;
                    }
                }
            }
            b if depth == 0 && is_identifier_byte(b) && (k == 0 || !is_identifier_byte(bytes[k - 1])) => {
                let end = k + bytes[k..].iter().take_while(|b| is_identifier_byte(**b)).count();
                let word = &sql[k..end];
                if word.eq_ignore_ascii_case("SELECT") {
                    return true;
                }
                if ENDS.iter().any(|e| word.eq_ignore_ascii_case(e)) {
                    return false;
                }
            }
            _ => {}
        }
    }
    false
}

/// PostgreSQL's `text ^@ prefix` and `(s1, e1) OVERLAPS (s2, e2)`, written
/// with what the engine reads: `starts_with(text, prefix)` and the `CASE`
/// PostgreSQL's `overlaps_timestamp` computes. Both were refused ("column
/// "'a' ^@ 'b'" does not exist"). `None` when `sql` has neither.
///
/// `OVERLAPS` follows PostgreSQL: each pair is ordered first, a pair's end
/// may be an interval (`(start, INTERVAL '1 day')`, read off the text),
/// periods sharing their start overlap, and a missing end gives NULL where
/// the answer depends on it.
pub fn text_operators(sql: &str) -> Option<String> {
    if !sql.contains("^@") && !contains_ignore_ascii_case(sql, b"overlaps") {
        return None;
    }
    let mut text = sql.to_string();
    let mut changed = false;
    let most = crate::core::stack_limit::most_text(sql.len());
    // Each round rewrites the first one found; bounded for a statement that
    // keeps one we cannot read.
    for _ in 0..64 {
        crate::core::cancel::text_read(text.len());
        let Some((start, end, replacement)) = next_text_operator(&text, most) else { break };
        crate::core::stack_limit::must_fit_text(most, text.len() + replacement.len());
        text.replace_range(start..end, &replacement);
        changed = true;
    }
    changed.then_some(text)
}

/// The first of them. `most`: how long the text may become.
fn next_text_operator(sql: &str, most: usize) -> Option<(usize, usize, String)> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'^' && bytes.get(i + 1) == Some(&b'@') {
            if let Some(start) = operand_start(sql, i)
                && let Some(end) = operand_end(sql, i + 2)
            {
                let left = sql[start..i].trim();
                let right = sql[i + 2..end].trim();
                // PostgreSQL names an operator's column `?column?`.
                let name = if whole_select_item(sql, start, end) { " AS \"?column?\"" } else { "" };
                return Some((start, end, format!("starts_with({left}, {right}){name}")));
            }
            i += 2;
            continue;
        }
        let boundary = i == 0 || !is_identifier_byte(bytes[i - 1]);
        if boundary
            && bytes.len() >= i + 8
            && bytes[i..i + 8].eq_ignore_ascii_case(b"OVERLAPS")
            && bytes.get(i + 8).is_none_or(|b| !is_identifier_byte(*b))
            && let Some(rewritten) = overlaps_at(sql, i, most)
        {
            return Some(rewritten);
        }
        i += 1;
    }
    None
}

/// A query without the parentheses around a branch that group nothing:
/// `(SELECT …) EXCEPT (SELECT …) ORDER BY 1` as `SELECT … EXCEPT SELECT …
/// ORDER BY 1`, and `(SELECT …)` alone as the SELECT. Borrowed when there is
/// nothing to remove.
///
/// The planners downstream read a branch as written from its `SELECT`, and a
/// parenthesised one took a narrower path: a correlated subquery or an
/// `EXISTS` in it was refused, where the same branch without parentheses ran.
/// A branch keeps its parentheses when they do group: it has an `ORDER BY`,
/// `LIMIT`, `OFFSET`, `FETCH` or `FOR` of its own. One that is itself a set
/// operation, whose order of evaluation they decide, is written as the
/// derived table it means (`(a UNION b) INTERSECT c` read its group as a
/// relation with no name).
///
/// What stands after the parentheses around the whole query belongs to that
/// query, as in PostgreSQL: `(SELECT … LIMIT 5) ORDER BY id` sorts first and
/// then takes five. So does what follows a `WITH` clause.
pub fn plain_branch_parentheses(sql: &str) -> std::borrow::Cow<'_, str> {
    crate::core::stack_limit::must();
    use crate::core::rql::join::find_keyword;
    use std::borrow::Cow;
    const OPERATORS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];
    const OWN_TAIL: [&str; 5] = ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
    let head = sql.trim_start();
    if let Some(at) = parentheses_after_with(sql) {
        let main = sql[at..].trim_end().trim_end_matches(';');
        return match plain_branch_parentheses(main) {
            Cow::Owned(plain) if starts_with_keyword(&plain, "SELECT") || starts_with_keyword(&plain, "VALUES") => {
                Cow::Owned(format!("{}{plain}", &sql[..at]))
            }
            _ if starts_with_keyword(without_outer_parentheses(main), "VALUES") => {
                Cow::Owned(format!("{}{}", &sql[..at], without_outer_parentheses(main)))
            }
            _ => Cow::Borrowed(sql),
        };
    }
    let opens = head.starts_with('(');
    // A point read has no parenthesis at all; anything else is a query
    // with a parenthesis and, unless it opens with one, a set operation.
    if !opens
        && !(starts_with_keyword(head, "SELECT")
            && memchr::memchr(b'(', sql.as_bytes()).is_some()
            && OPERATORS.iter().any(|kw| contains_ignore_ascii_case(sql, kw.as_bytes())))
    {
        return Cow::Borrowed(sql);
    }
    let text = sql.trim().trim_end_matches(';').trim_end();
    let operator = |text: &str, from: usize| {
        OPERATORS.iter().filter_map(|kw| find_keyword(text, kw, from).map(|p| (p, kw.len()))).min_by_key(|(p, _)| *p)
    };
    // The branches: what lies between the top-level operators.
    let mut pieces: Vec<(usize, usize)> = Vec::new();
    let mut at = 0usize;
    loop {
        let Some((p, len)) = operator(text, at) else {
            pieces.push((at, text.len()));
            break;
        };
        pieces.push((at, p));
        let mut end = p + len;
        let rest = &text[end..];
        for word in ["ALL", "DISTINCT"] {
            if starts_with_keyword(rest.trim_start(), word) {
                end += (rest.len() - rest.trim_start().len()) + word.len();
                break;
            }
        }
        at = end;
    }
    let alone = pieces.len() == 1;
    let mut out = String::with_capacity(text.len() + 32);
    let mut copied = 0usize;
    for (number, (start, end)) in pieces.into_iter().enumerate() {
        let lead = text[start..end].len() - text[start..end].trim_start().len();
        let open = start + lead;
        if text.as_bytes().get(open) != Some(&b'(') {
            continue;
        }
        let Some(close) = matching_close(text, open).filter(|close| *close < end) else {
            continue;
        };
        // What follows a branch's parenthesis is the whole's `ORDER BY` or
        // `LIMIT` (after the last branch) or nothing.
        let after = text[close + 1..end].trim();
        let locks = is_locking_clause(after);
        if !after.is_empty() && !locks && !OWN_TAIL[..4].iter().any(|kw| starts_with_keyword(after, kw)) {
            continue;
        }
        // Parentheses in parentheses group what the inner ones do, and the
        // group may be branches in parentheses of their own.
        let mut inner = text[open + 1..close].trim();
        while inner.starts_with('(') && matching_close(inner, 0) == Some(inner.len() - 1) {
            inner = inner[1..inner.len() - 1].trim();
        }
        let within = plain_branch_parentheses(inner);
        let table = (alone && starts_with_keyword(&within, "TABLE")).then(|| format!("SELECT * FROM{}", &within["TABLE".len()..]));
        let inner = table.as_deref().unwrap_or(within.as_ref());
        let values = alone && !after.is_empty() && starts_with_keyword(inner, "VALUES");
        if !(starts_with_keyword(inner, "SELECT") || alone && starts_with_keyword(inner, "WITH") || values) {
            continue;
        }
        let set_operation = operator(inner, 0).is_some();
        let own_tail = OWN_TAIL.iter().any(|kw| find_keyword(inner, kw, 0).is_some());
        let replacement = if alone && (after.is_empty() || !own_tail) {
            // The whole query: the same without them.
            inner.to_string()
        } else if alone {
            let Ok(joined) = with_outer_clauses(inner, after) else { continue };
            out.push_str(&text[..open]);
            out.push_str(&joined);
            return Cow::Owned(out);
        } else if own_tail {
            continue;
        } else if set_operation {
            // Named outside the catalogue's `__rdb_` namespace: the role
            // guard reads every identifier of the statement it is given,
            // this one included, and refused the client's query as a read
            // of "a system catalog".
            format!("SELECT * FROM ({inner}) __set_branch{number}")
        } else {
            inner.to_string()
        };
        out.push_str(&text[copied..open]);
        out.push_str(&replacement);
        copied = close + 1;
    }
    if copied == 0 {
        return Cow::Borrowed(sql);
    }
    out.push_str(&text[copied..]);
    Cow::Owned(out)
}

/// Where the query after a leading `WITH` clause begins, when it stands in
/// parentheses: `WITH q AS (…) (SELECT …) ORDER BY 1`.
fn parentheses_after_with(sql: &str) -> Option<usize> {
    let lead = sql.len() - sql.trim_start().len();
    if !starts_with_keyword(&sql[lead..], "WITH") {
        return None;
    }
    // Asked of every `WITH`: a parenthesis that opens where one has closed is
    // looked for first.
    let bytes = sql.as_bytes();
    let next = |at: usize| bytes[at..].iter().find(|b| !b.is_ascii_whitespace());
    if !memchr::memchr_iter(b')', bytes).any(|at| next(at + 1) == Some(&b'(')) {
        return None;
    }
    let (_, main) = crate::core::rql::cte::split_with(sql).ok()??;
    (main.starts_with('(') && sql.ends_with(main.as_str())).then(|| sql.len() - main.len())
}

/// The clauses that end a query: `ORDER BY`, how many rows, from which, and
/// the locks, each with what PostgreSQL calls it where there are two.
#[derive(Default)]
struct EndClauses<'a> {
    order: Option<&'a str>,
    limit: Option<&'a str>,
    offset: Option<&'a str>,
    locks: Vec<&'a str>,
}

/// `text`, a query, as what stands before its [`EndClauses`], and those.
/// The error names the clause there are two of.
fn end_clauses(text: &str) -> Result<(&str, EndClauses<'_>), &'static str> {
    use crate::core::rql::join::find_keyword;
    let mut starts: Vec<usize> = ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .flat_map(|kw| {
            let mut from = 0;
            std::iter::from_fn(move || {
                loop {
                    let at = find_keyword(text, kw, from)?;
                    from = at + kw.len();
                    if *kw != "FOR" || is_locking_clause(&text[at..]) {
                        return Some(at);
                    }
                }
            })
        })
        .collect();
    starts.sort_unstable();
    let mut found = EndClauses::default();
    for (n, &at) in starts.iter().enumerate() {
        let clause = text[at..starts.get(n + 1).copied().unwrap_or(text.len())].trim();
        let (slot, name) = match clause.as_bytes()[..2].to_ascii_uppercase().as_slice() {
            b"OR" => (&mut found.order, "ORDER BY"),
            b"OF" => (&mut found.offset, "OFFSET"),
            b"FO" => {
                found.locks.push(clause);
                continue;
            }
            _ => (&mut found.limit, "LIMIT"),
        };
        if slot.replace(clause).is_some() {
            return Err(name);
        }
    }
    Ok((text[..starts.first().copied().unwrap_or(text.len())].trim_end(), found))
}

/// The query `inner` with the clauses `after` its parentheses, which are its
/// own. The error names the clause both have, which PostgreSQL refuses.
fn with_outer_clauses(inner: &str, after: &str) -> Result<String, &'static str> {
    let (body, own) = end_clauses(inner)?;
    let (rest, outer) = end_clauses(after)?;
    if !rest.is_empty() {
        return Err("SELECT");
    }
    let mut out = body.to_string();
    let mut clauses = [(own.order, outer.order, "ORDER BY"), (own.limit, outer.limit, "LIMIT"), (own.offset, outer.offset, "OFFSET")];
    if let Some(&(_, _, name)) = clauses.iter().find(|(own, outer, _)| own.is_some() && outer.is_some()) {
        return Err(name);
    }
    // (`FETCH` is written behind an `OFFSET`.)
    if own.limit.or(outer.limit).is_some_and(|clause| starts_with_keyword(clause, "FETCH")) {
        clauses.swap(1, 2);
    }
    for clause in clauses.iter().filter_map(|(own, outer, _)| own.or(*outer)) {
        out.push(' ');
        out.push_str(clause);
    }
    for clause in own.locks.into_iter().chain(outer.locks) {
        out.push(' ');
        out.push_str(clause);
    }
    Ok(out)
}

/// PostgreSQL's refusal of a query in parentheses with a clause of its own
/// that also stands after them, or with a `WITH` inside and outside.
pub(crate) fn repeated_clause(sql: &str) -> Option<String> {
    // Of a query further in, `FROM ((SELECT … LIMIT 1) LIMIT 1) q`.
    let bytes = sql.as_bytes();
    if memchr::memchr_iter(b'(', bytes).any(|at| bytes[at + 1..].trim_ascii_start().first() == Some(&b'(')) {
        let mut i = 0usize;
        while i < bytes.len() {
            if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = end.max(i + 1);
                continue;
            }
            if bytes[i] == b'('
                && let lead = i + 1 + (bytes.len() - i - 1 - bytes[i + 1..].trim_ascii_start().len())
                && bytes.get(lead) == Some(&b'(')
                && let Some(close) = matching_close(sql, lead)
                && OUTER_CLAUSES.iter().any(|kw| starts_with_keyword(sql[close + 1..].trim_start(), kw))
                && let Some(end) = matching_close(sql, i)
                && let Some(message) = repeated_in(sql[lead..end].trim_end())
            {
                return Some(message);
            }
            i += 1;
        }
    }
    repeated_in(sql)
}

fn repeated_in(sql: &str) -> Option<String> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let at = match text.starts_with('(') {
        true => 0,
        false => parentheses_after_with(text)?,
    };
    if let Some(message) = repeated_with(text) {
        return Some(message);
    }
    let query = &text[at..];
    let close = matching_close(query, 0)?;
    let inner = plain_branch_parentheses(query[1..close].trim());
    if !["SELECT", "WITH", "VALUES"].iter().any(|kw| starts_with_keyword(&inner, kw)) {
        return None;
    }
    match with_outer_clauses(&inner, query[close + 1..].trim()) {
        Err(name) if name != "SELECT" => Some(format!("multiple {name} clauses not allowed")),
        _ => None,
    }
}

/// PostgreSQL's refusal of a `WITH` whose query, in parentheses, has one of its
/// own, of the statement or of a query in it. Asked before the clauses are
/// made one (`cte::settle_client_with`).
pub(crate) fn repeated_with(sql: &str) -> Option<String> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if !contains_ignore_ascii_case(text, b"with") {
        return None;
    }
    let repeats = |query: &str| {
        let Some(at) = parentheses_after_with(query) else { return false };
        let main = &query[at..];
        let Some(close) = matching_close(main, 0) else { return false };
        // (A branch of a set operation has its own.)
        let after = main[close + 1..].trim_start();
        starts_with_keyword(without_outer_parentheses(&main[..=close]), "WITH")
            && !["UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| starts_with_keyword(after, kw))
    };
    let bytes = text.as_bytes();
    // `INSERT INTO t WITH q AS (…) (WITH …)`.
    let source = crate::core::rql::lexer_ir::insert_select_source(text).map(|(_, source)| source);
    let mut found = repeats(source.unwrap_or(text));
    let mut i = 0usize;
    while !found && i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        found = bytes[i] == b'('
            && starts_with_keyword(text[i + 1..].trim_start(), "WITH")
            && matching_close(text, i).is_some_and(|close| repeats(text[i + 1..close].trim()));
        i += 1;
    }
    found.then(|| "multiple WITH clauses not allowed".to_string())
}

/// One locking clause: its strength (from `KEY SHARE` to `UPDATE`), the names
/// after its `OF`, and what it does about a row that is locked (from waiting
/// over `SKIP LOCKED` to `NOWAIT`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LockingClause {
    strength: usize,
    of: Option<Vec<String>>,
    wait: usize,
}

const LOCK_STRENGTHS: [&str; 4] = ["KEY SHARE", "SHARE", "NO KEY UPDATE", "UPDATE"];
const LOCK_WAITS: [&str; 3] = ["", " SKIP LOCKED", " NOWAIT"];

impl LockingClause {
    /// The clause `text` begins with, and where it ends.
    pub(crate) fn read(text: &str) -> Option<(LockingClause, usize)> {
        let skip = |at: usize| at + (text[at..].len() - text[at..].trim_start().len());
        let words = |mut at: usize, words: &str| -> Option<usize> {
            for word in words.split_whitespace() {
                at = skip(at);
                if !starts_with_keyword(&text[at..], word) {
                    return None;
                }
                at += word.len();
            }
            Some(at)
        };
        let after = words(0, "FOR")?;
        let (strength, mut end) = LOCK_STRENGTHS.iter().enumerate().find_map(|(n, s)| Some((n, words(after, *s)?)))?;
        let mut of = None;
        if let Some(mut at) = words(end, "OF") {
            let mut names = Vec::new();
            loop {
                let start = skip(at);
                let bytes = text.as_bytes();
                at = if bytes.get(start) == Some(&b'"') {
                    skip_quoted(bytes, start)?
                } else {
                    start + bytes[start..].iter().take_while(|b| is_identifier_byte(**b)).count()
                };
                if at == start {
                    return None;
                }
                let name = &text[start..at];
                names.push(if name.starts_with('"') { bare_name(name) } else { name.to_ascii_lowercase() });
                end = at;
                if bytes.get(skip(at)) != Some(&b',') {
                    break;
                }
                at = skip(at) + 1;
            }
            of = Some(names);
        }
        let wait = [2, 1].into_iter().find_map(|n| Some((n, words(end, LOCK_WAITS[n])?)));
        let (wait, end) = wait.unwrap_or((0, end));
        Some((LockingClause { strength, of, wait }, end))
    }

    /// The clauses `text` begins with, one after another, and where they end.
    pub(crate) fn read_all(text: &str) -> (Vec<LockingClause>, usize) {
        let (mut found, mut end) = (Vec::new(), 0);
        while let Some((clause, len)) = LockingClause::read(text[end..].trim_start()) {
            end = text.len() - text[end..].trim_start().len() + len;
            found.push(clause);
        }
        (found, end)
    }

    /// What `clauses` ask of the relation that goes by `label`, as a clause
    /// without its name; `None` where none names it. The strongest lock wins,
    /// and `NOWAIT` over `SKIP LOCKED` over waiting.
    pub(crate) fn of_relation(clauses: &[LockingClause], label: &str) -> Option<String> {
        let own = clauses.iter().filter(|c| c.of.as_ref().is_none_or(|names| names.iter().any(|n| n == label)));
        let (strength, wait) = own.fold(None, |most, c| {
            let (s, w) = most.unwrap_or((0, 0));
            Some((c.strength.max(s), c.wait.max(w)))
        })?;
        Some(format!("FOR {}{}", LOCK_STRENGTHS[strength], LOCK_WAITS[wait]))
    }

    /// [`of_relation`](Self::of_relation), as the lock it is.
    pub(crate) fn lock_of(clauses: &[LockingClause], label: &str) -> Option<crate::core::rql::row_lock::RowLock> {
        let clause = Self::of_relation(clauses, label)?;
        crate::core::rql::row_lock::split_locking_clause(&format!("SELECT 1 FROM t {clause}")).ok()?.1
    }

    /// A relation it is asked of, or nothing where it is of all.
    pub(crate) fn a_name(&self) -> &str {
        self.of.as_ref().and_then(|names| names.first()).map_or("", String::as_str)
    }

    /// Whether one of `clauses` passes over the rows others hold.
    pub(crate) fn skips(clauses: &[LockingClause]) -> bool {
        clauses.iter().any(|c| c.wait == 1)
    }

    /// Whether `other` asks nothing that this one does not.
    fn covers(&self, other: &LockingClause) -> bool {
        let names = match (&self.of, &other.of) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(own), Some(names)) => names.iter().all(|n| own.contains(n)),
        };
        names && self.strength >= other.strength && self.wait >= other.wait
    }

    /// The names after `OF`, in the clauses that have one; `None` where one
    /// locks every relation.
    pub(crate) fn names(clauses: &[LockingClause]) -> Option<Vec<String>> {
        let mut all = Vec::new();
        for clause in clauses {
            for name in clause.of.as_ref()? {
                if !all.contains(name) {
                    all.push(name.clone());
                }
            }
        }
        Some(all)
    }
}

/// `FROM LATERAL (…)` as `FROM (…)`: the first item of a query's list has no
/// item before it to read, and what it reads of the levels around the query
/// it reads without the word too. Not in the `FROM` of an `UPDATE`.
pub(crate) fn first_laterals(sql: &str) -> Option<String> {
    use crate::core::rql::lock_set::{find_at_depth, is_kw, query_around, tokens_spanned};
    if !contains_ignore_ascii_case(sql, b"lateral") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let mut out: Option<String> = None;
    let mut copied = 0;
    for i in 1..toks.len() {
        if !is_kw(&toks[i], "LATERAL") || !is_kw(&toks[i - 1], "FROM") {
            continue;
        }
        let (Some(from), Some(word)) = (spans.get(i - 1), spans.get(i)) else { continue };
        if find_at_depth(&toks, query_around(&toks, i).start..i, |t| is_kw(&toks[t], "SELECT")).is_none() {
            continue;
        }
        let text = out.get_or_insert_with(|| String::with_capacity(sql.len()));
        text.push_str(&sql[copied..from.end]);
        copied = word.end;
        // (`FROM LATERAL(…)`.)
        if !sql[copied..].starts_with(char::is_whitespace) {
            text.push(' ');
        }
    }
    let mut out = out?;
    out.push_str(&sql[copied..]);
    Some(out)
}

/// `sql` with locking clauses that follow one another as the one they mean:
/// `FOR SHARE FOR UPDATE` is `FOR UPDATE`. Those of different relations are
/// left as they are. `None` when there is nothing to change.
pub(crate) fn one_locking_clause(sql: &str) -> Option<String> {
    if count_ignore_ascii_case(sql, b"for") < 2 || !(contains_ignore_ascii_case(sql, b"update") || contains_ignore_ascii_case(sql, b"share")) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let starts = matches!(bytes[i], b'f' | b'F') && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.'));
        if !starts || !is_locking_clause(&sql[i..]) {
            i += 1;
            continue;
        }
        let (clauses, len) = LockingClause::read_all(&sql[i..]);
        if clauses.len() > 1 {
            let mut one = clauses[0].clone();
            let same = clauses.iter().all(|c| c.of == one.of);
            if same {
                one.strength = clauses.iter().map(|c| c.strength).max().unwrap_or(one.strength);
                one.wait = clauses.iter().map(|c| c.wait).max().unwrap_or(one.wait);
            }
            let whole = if same { Some(&one) } else { clauses.iter().find(|c| clauses.iter().all(|o| c.covers(o))) };
            if let Some(clause) = whole {
                let of = clause.of.as_ref().map_or(String::new(), |names| {
                    let plain = |n: &str| n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
                    let names: Vec<String> =
                        names.iter().map(|n| if plain(n) { n.clone() } else { format!("\"{}\"", n.replace('"', "\"\"")) }).collect();
                    format!(" OF {}", names.join(", "))
                });
                edits.push((i..i + len, format!("FOR {}{of}{}", LOCK_STRENGTHS[clause.strength], LOCK_WAITS[clause.wait])));
            }
        }
        i += len.max("FOR".len());
    }
    (!edits.is_empty()).then(|| put_in(sql, edits))
}

/// Whether `text` begins with a locking clause: `FOR UPDATE`, `FOR NO KEY
/// UPDATE`, `FOR SHARE` or `FOR KEY SHARE`, not the `FOR 2` of a `substring`.
fn is_locking_clause(text: &str) -> bool {
    starts_with_keyword(text, "FOR") && {
        let next = text["FOR".len()..].trim_start();
        ["UPDATE", "SHARE", "NO", "KEY"].iter().any(|kw| starts_with_keyword(next, kw))
    }
}

/// Whether a locking clause is written anywhere in `sql`, or what reads as
/// one in a literal.
pub(crate) fn names_a_locking_clause(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    memchr::memchr2_iter(b'F', b'f', bytes).any(|at| {
        bytes.get(at..at + 3).is_some_and(|w| w.eq_ignore_ascii_case(b"FOR"))
            && (at == 0 || !is_identifier_byte(bytes[at - 1]))
            && is_locking_clause(&sql[at..])
    })
}

/// `sql` with each locking clause that stands outside the parentheses of the
/// query it locks written in that query: `((SELECT …) FOR UPDATE)` and
/// `(SELECT … LIMIT 1) FOR UPDATE`, which are one query to PostgreSQL. What
/// takes the locks, and what holds the rows to policies, looks for the clause
/// in the query that reads the table. So is a clause in parentheses that
/// something follows, `(SELECT … FOR UPDATE) ORDER BY 1`, and a query in them
/// after its `WITH`. `None` when there is none.
pub fn locks_inside(sql: &str) -> Option<String> {
    let words = |words: &[&str]| words.iter().any(|w| contains_ignore_ascii_case(sql, w.as_bytes()));
    if !sql.contains('(') || !words(&["FOR"]) || !words(&["UPDATE", "SHARE"]) {
        return None;
    }
    // `group`, what a pair of parentheses holds or the whole statement, when
    // it is a query in parentheses and there is a locking clause.
    let inside = |group: &str| -> Option<String> {
        let bytes = group.as_bytes();
        let locks = memchr::memchr2_iter(b'F', b'f', bytes)
            .any(|at| (at == 0 || !is_identifier_byte(bytes[at - 1])) && is_locking_clause(&group[at..]));
        if !locks || !(group.trim_start().starts_with('(') || parentheses_after_with(group).is_some()) {
            return None;
        }
        match plain_branch_parentheses(group) {
            Cow::Owned(plain) if ["SELECT", "WITH"].iter().any(|kw| starts_with_keyword(plain.trim_start(), kw)) => Some(plain),
            _ => None,
        }
    };
    let mut out = inside(sql);
    let mut i = 0usize;
    loop {
        let text = out.as_deref().unwrap_or(sql);
        let bytes = text.as_bytes();
        if i >= bytes.len() {
            return out;
        }
        if bytes[i] != b'(' {
            i = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)).map_or(i + 1, |end| end.max(i + 1));
            continue;
        }
        let first = text[i + 1..].trim_start();
        if (first.starts_with('(') || starts_with_keyword(first, "WITH"))
            && let Some(close) = matching_close(text, i)
            && let Some(plain) = inside(&text[i + 1..close])
        {
            out = Some(format!("{}{plain}{}", &text[..=i], &text[close..]));
        }
        i += 1;
    }
}

/// `text` without the parentheses around the whole of it, however many:
/// `((SELECT 1))` is `SELECT 1`, and `SELECT 9, round(2.5, 1)` is itself.
/// Trimming every leading `(` and trailing `)` took the last call's own
/// parenthesis with them ("trailing text after 'round(2.567, 1)'").
pub fn without_outer_parentheses(text: &str) -> &str {
    let mut text = text.trim();
    while text.starts_with('(') && matching_close(text, 0) == Some(text.len() - 1) {
        text = text[1..text.len() - 1].trim();
    }
    text
}

/// `text`, a condition or a key, as PostgreSQL prints one that stands alone:
/// a name and a call bare, all else in one pair of parentheses, however many
/// it was written in. A pair added to those there grew by one at each dump.
pub fn in_own_parentheses(text: &str) -> String {
    let inner = without_outer_parentheses(text);
    let bytes = inner.as_bytes();
    let mut at = 0usize;
    while at < bytes.len() {
        at = match bytes[at] {
            b'"' => skip_quoted(bytes, at).unwrap_or(bytes.len()).max(at + 1),
            b if is_identifier_byte(b) || b == b'.' => at + 1,
            _ => break,
        };
    }
    let call = at > 0
        && bytes.get(at) == Some(&b'(')
        && matching_close(inner, at) == Some(inner.len() - 1)
        && !["NOT", "ROW", "IN"].iter().any(|word| inner[..at].eq_ignore_ascii_case(word));
    if !inner.is_empty() && at >= inner.len() || call { inner.to_string() } else { format!("({inner})") }
}

/// Whether the parenthesis at `open` holds the arguments of a call: a name is
/// before it, and no word of the language that a query follows.
fn is_a_calls(sql: &str, open: usize) -> bool {
    const WORDS: &[&str] = &[
        "ALL", "AND", "ANY", "ARRAY", "AS", "BETWEEN", "BY", "CASE", "DISTINCT", "ELSE", "EXCEPT", "EXISTS", "FROM", "HAVING", "ILIKE",
        "IN", "INTERSECT", "IS", "JOIN", "LATERAL", "LIKE", "LIMIT", "MATERIALIZED", "NOT", "OFFSET", "ON", "OR", "RETURNING", "SELECT",
        "SOME", "SYMMETRIC", "THEN", "UNION", "USING", "VALUES", "WHEN", "WHERE",
    ];
    let before = sql[..open].trim_end();
    if before.ends_with('"') {
        return true;
    }
    let start = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |at| at + 1);
    // (`INSERT INTO s.t ((SELECT …))`.)
    let named = before.bytes().rposition(|b| !is_identifier_byte(b) && b != b'.').map_or(0, |at| at + 1);
    let head = before[..named].trim_end();
    let target = head.len() >= 4 && head.as_bytes()[head.len() - 4..].eq_ignore_ascii_case(b"INTO");
    start < before.len() && !target && !WORDS.iter().any(|word| before[start..].eq_ignore_ascii_case(word))
}

/// The words that begin a clause after the parentheses around a query.
const OUTER_CLAUSES: [&str; 5] = ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];

/// [`plain_branch_parentheses`] for every query written inside parentheses,
/// at any depth: `x IN ((SELECT 1) UNION (SELECT 2))`, `EXISTS ((SELECT …)
/// EXCEPT (SELECT …))`, `((SELECT 1) UNION (SELECT 1))` as a value, a
/// derived table, a CTE's body. Borrowed when nothing changes.
///
/// A subquery's readers take its text from the `SELECT` after the
/// parenthesis: one that opened with another parenthesis was "column
/// \"SELECT\" does not exist" or "EXISTS must contain a SELECT".
pub fn nested_branch_parentheses(sql: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    // Only a set operation has branches to write in parentheses. Any query
    // may have a clause after its own: `IN ((SELECT … LIMIT 3) ORDER BY 1)`.
    let branches = ["UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| contains_ignore_ascii_case(sql, kw.as_bytes()));
    let goes_on = |text: &str, open: usize| {
        // (So many parentheses and no more: each of a long run is asked.)
        let first = text[open + 1..].trim_start();
        let query = &first[first.bytes().take(64).take_while(|b| *b == b'(' || b.is_ascii_whitespace()).count()..];
        first.starts_with('(')
            && ["SELECT", "WITH", "TABLE"].iter().any(|kw| starts_with_keyword(query, kw))
            && matching_close(first, 0).is_some_and(|close| OUTER_CLAUSES.iter().any(|kw| starts_with_keyword(first[close + 1..].trim_start(), kw)))
    };
    let followed = |at: usize| OUTER_CLAUSES.iter().any(|kw| starts_with_keyword(sql[at + 1..].trim_start(), kw));
    if !branches
        && !(memchr::memchr_iter(b')', sql.as_bytes()).any(followed) && memchr::memchr_iter(b'(', sql.as_bytes()).any(|open| goes_on(sql, open)))
    {
        return Cow::Borrowed(sql);
    }
    let mut out: Option<String> = None;
    let mut i = 0usize;
    loop {
        let text = out.as_deref().unwrap_or(sql);
        let bytes = text.as_bytes();
        if i >= bytes.len() {
            break;
        }
        if bytes[i] != b'(' {
            i = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)).map_or(i + 1, |end| end.max(i + 1));
            continue;
        }
        // A group that opens with a parenthesis or with a query; anything
        // else is stepped into without looking for where it closes.
        let first = text[i + 1..].trim_start();
        if !(first.starts_with('(') || starts_with_keyword(first, "SELECT")) || !branches && !goes_on(text, i) {
            i += 1;
            continue;
        }
        let Some(close) = matching_close(text, i) else {
            i += 1;
            continue;
        };
        // `sum((SELECT … UNION …))`: a pair is the call's, the other the
        // subquery's.
        let inside = text[i + 1..close].trim();
        if inside.starts_with('(') && matching_close(inside, 0) == Some(inside.len() - 1) && is_a_calls(text, i) {
            i += 1;
            continue;
        }
        if let Cow::Owned(plain) = plain_branch_parentheses(&text[i + 1..close]) {
            if starts_with_keyword(plain.trim_start(), "SELECT") {
                crate::core::cancel::text_read(text.len());
                out = Some(format!("{}{}{}", &text[..=i], plain, &text[close..]));
            }
        }
        // On into the group, as it now reads.
        i += 1;
    }
    out.map_or(Cow::Borrowed(sql), Cow::Owned)
}

/// `INSERT INTO t [(columns)] (SELECT …)` and `CREATE TABLE t AS (SELECT …)`
/// with the query that supplies their rows read as the top level reads one
/// ([`plain_branch_parentheses`]), after a `WITH` of its own or the
/// statement's too. Borrowed when the query is not in parentheses.
///
/// A parenthesised query there was read as a value: "a subquery used as a
/// value must select exactly one column", or with one column and one row, a
/// table of that one value.
pub fn source_query_parentheses(sql: &str) -> std::borrow::Cow<'_, str> {
    use crate::core::rql::join::find_keyword;
    use std::borrow::Cow;
    let lead = sql.len() - sql.trim_start().len();
    let head = &sql[lead..];
    if starts_with_keyword(head, "WITH") {
        if !contains_ignore_ascii_case(head, b"insert") {
            return Cow::Borrowed(sql);
        }
        let Ok(Some((_, main))) = crate::core::rql::cte::split_with(sql) else { return Cow::Borrowed(sql) };
        if !starts_with_keyword(&main, "INSERT") || !sql.ends_with(main.as_str()) {
            return Cow::Borrowed(sql);
        }
        return match source_query_parentheses(&main) {
            Cow::Owned(plain) => Cow::Owned(format!("{}{plain}", &sql[..sql.len() - main.len()])),
            _ => Cow::Borrowed(sql),
        };
    }
    let bytes = sql.as_bytes();
    let skip_ws = |mut at: usize| {
        while bytes.get(at).is_some_and(|b| b.is_ascii_whitespace()) {
            at += 1;
        }
        at
    };
    let with = |at: usize| starts_with_keyword(&sql[at..], "WITH");
    // Where the query starts and where it ends.
    let (start, end) = if starts_with_keyword(head, "INSERT") {
        let mut at = skip_ws(lead + 6);
        if !starts_with_keyword(&sql[at..], "INTO") {
            return Cow::Borrowed(sql);
        }
        at = skip_ws(at + 4);
        // The table's name, quoted or not, to a space or a parenthesis.
        while let Some(&b) = bytes.get(at) {
            if b == b'"' {
                match skip_quoted(bytes, at) {
                    Some(end) => at = end,
                    None => return Cow::Borrowed(sql),
                }
            } else if b.is_ascii_whitespace() || b == b'(' {
                break;
            } else {
                at += 1;
            }
        }
        at = skip_ws(at);
        if starts_with_keyword(&sql[at..], "AS") {
            return Cow::Borrowed(sql);
        }
        if bytes.get(at) != Some(&b'(') && !with(at) {
            return Cow::Borrowed(sql);
        }
        // A column list holds names; a query opens with its keyword or with
        // a parenthesis of its own. (`values` may be a column's name.)
        let is_query = |text: &str| {
            text.starts_with('(')
                || starts_with_keyword(text, "SELECT")
                || starts_with_keyword(text, "WITH")
                || starts_with_keyword(text, "VALUES") && text[6..].trim_start().starts_with('(')
        };
        let close = match with(at) {
            true => at,
            false => match matching_close(sql, at) {
                Some(close) => close,
                None => return Cow::Borrowed(sql),
            },
        };
        if !with(at) && !is_query(sql[at + 1..close].trim_start()) {
            at = skip_ws(close + 1);
            if starts_with_keyword(&sql[at..], "OVERRIDING") {
                let Some(value) = find_keyword(sql, "VALUE", at) else {
                    return Cow::Borrowed(sql);
                };
                at = skip_ws(value + 5);
            }
            if !with(at) {
                if bytes.get(at) != Some(&b'(') {
                    return Cow::Borrowed(sql);
                }
                let Some(close) = matching_close(sql, at) else {
                    return Cow::Borrowed(sql);
                };
                if !is_query(sql[at + 1..close].trim_start()) {
                    return Cow::Borrowed(sql);
                }
            }
        }
        // `ON CONFLICT` and `RETURNING` are the statement's, after its query.
        let end = ["ON", "RETURNING"].iter().filter_map(|kw| find_keyword(sql, kw, at)).min().unwrap_or(sql.len());
        (at, end)
    } else if starts_with_keyword(head, "CREATE") {
        let Some(parsed) = crate::core::rql::ctas::parse(sql) else {
            return Cow::Borrowed(sql);
        };
        let query = sql[parsed.query_span.clone()].trim_start();
        if !query.starts_with('(') && !starts_with_keyword(query, "WITH") {
            return Cow::Borrowed(sql);
        }
        (parsed.query_span.start, parsed.query_span.end)
    } else {
        return Cow::Borrowed(sql);
    };
    let query = sql[start..end].trim_end().trim_end_matches(';');
    let plain = match plain_branch_parentheses(query) {
        Cow::Owned(plain) if !plain.trim_start().starts_with('(') => match plain_branch_parentheses(&plain) {
            // `(WITH q AS (…) (SELECT …))`.
            Cow::Owned(within) if !within.trim_start().starts_with('(') => within,
            _ => plain,
        },
        _ if query.trim_start().starts_with('(') && starts_with_keyword(without_outer_parentheses(query), "VALUES") => {
            without_outer_parentheses(query).to_string()
        }
        _ => return Cow::Borrowed(sql),
    };
    Cow::Owned(format!("{}{} {}", &sql[..start], plain, sql[start + query.len()..].trim_start()).trim_end().to_string())
}

/// Whether `sql[start..end]` is a whole item of a select list: at depth
/// zero after the nearest `SELECT`, between it or a comma and a comma,
/// `FROM` or the end.
pub(crate) fn whole_select_item(sql: &str, start: usize, end: usize) -> bool {
    let before = sql[..start].trim_end();
    let after = sql[end..].trim_start();
    let after_ok = after.is_empty()
        || after.starts_with([',', ';'])
        || (after.len() >= 4 && after.as_bytes()[..4].eq_ignore_ascii_case(b"FROM") && after.as_bytes().get(4).is_none_or(|b| !is_identifier_byte(*b)));
    if !after_ok || !(before.ends_with(',') || before.to_ascii_uppercase().ends_with("SELECT")) {
        return false;
    }
    crate::core::cancel::text_read(start);
    let upper = before.to_ascii_uppercase();
    let Some(select) = upper.rfind("SELECT") else { return false };
    let between = &before[select + 6..];
    let mut depth = 0i32;
    let b = between.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if let Some(e) = skip_quoted(b, i) {
            i = e.max(i + 1);
            continue;
        }
        match b[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    if depth != 0 {
        return false;
    }
    let words = between.to_ascii_uppercase();
    !["FROM", "WHERE", " BY", "HAVING", "WHEN", "THEN", " ON "].iter().any(|k| words.contains(k))
}

/// `(a, b) OVERLAPS (c, d)` around the keyword at `at`.
fn overlaps_at(sql: &str, at: usize, most: usize) -> Option<(usize, usize, String)> {
    let before = sql[..at].trim_end();
    if !before.ends_with(')') {
        return None;
    }
    let start = operand_start(sql, before.len())?;
    if sql.as_bytes()[start] != b'(' || matching_close(sql, start)? + 1 != before.len() {
        return None;
    }
    let after = at + 8;
    let open = after + (sql[after..].len() - sql[after..].trim_start().len());
    if sql.as_bytes().get(open) != Some(&b'(') {
        return None;
    }
    let close = matching_close(sql, open)?;
    // Each operand is written up to 44 times below.
    crate::core::stack_limit::must_fit_text(most, (close - start).saturating_mul(44).saturating_add(sql.len()));
    let pair = |inner: &str| -> Option<(String, String)> {
        let parts = split_top_level(inner, b',');
        let [a, b] = parts.as_slice() else { return None };
        let (a, b) = (format!("({a})"), b.to_string());
        let interval = {
            let t = b.trim_start();
            (t.len() > 8 && t.as_bytes()[..8].eq_ignore_ascii_case(b"INTERVAL") && !is_identifier_byte(t.as_bytes()[8]))
                || contains_ignore_ascii_case(&b, b"::interval")
        };
        let b = if interval { format!("({a} + ({b}))") } else { format!("({b})") };
        // Ordered as PostgreSQL orders a pair: the earlier first; a missing
        // start takes the end's place and leaves the end missing.
        let s = format!("(CASE WHEN {a} > {b} THEN {b} ELSE coalesce({a}, {b}) END)");
        let e = format!("(CASE WHEN {a} > {b} THEN {a} WHEN {a} <= {b} THEN {b} END)");
        Some((s, e))
    };
    let (s1, e1) = pair(&sql[start + 1..before.len() - 1])?;
    let (s2, e2) = pair(&sql[open + 1..close])?;
    let unknown = format!("{e1} IS NULL OR {e2} IS NULL");
    let text = format!(
        "(CASE WHEN {s1} > {s2} THEN (CASE WHEN {s1} < {e2} THEN true WHEN {unknown} THEN NULL ELSE false END) \
         WHEN {s1} < {s2} THEN (CASE WHEN {s2} < {e1} THEN true WHEN {unknown} THEN NULL ELSE false END) \
         WHEN {s1} = {s2} THEN (CASE WHEN {unknown} THEN NULL ELSE true END) END)"
    );
    let name = if whole_select_item(sql, start, close + 1) { " AS overlaps" } else { "" };
    Some((start, close + 1, format!("{text}{name}")))
}

/// Where the operand starting at `from` ends: a constant, a typed literal
/// (`DATE '…'`), a column, a call or a group, with its casts and
/// subscripts. `None` when none starts there.
pub(crate) fn operand_end(sql: &str, from: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let skip_ws = |mut i: usize| {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        i
    };
    let mut i = skip_ws(from);
    if bytes.get(i) == Some(&b'-') {
        i = skip_ws(i + 1);
    }
    let c = *bytes.get(i)?;
    i = match c {
        b'(' => matching_close(sql, i)? + 1,
        b'\'' => quoted_end(bytes, i, b'\''),
        b'0'..=b'9' | b'.' => i + bytes[i..].iter().take_while(|b| b.is_ascii_digit() || **b == b'.').count(),
        b'$' => i + 1 + bytes[i + 1..].iter().take_while(|b| b.is_ascii_digit()).count(),
        c if c == b'"' || is_identifier_byte(c) => {
            // A dotted name, then a call's arguments or a typed literal.
            let mut k = i;
            loop {
                k = if bytes.get(k) == Some(&b'"') {
                    quoted_end(bytes, k, b'"')
                } else {
                    k + bytes[k..].iter().take_while(|b| is_identifier_byte(**b)).count()
                };
                if bytes.get(k) == Some(&b'.') {
                    k += 1;
                    continue;
                }
                break;
            }
            let next = skip_ws(k);
            match bytes.get(next) {
                Some(b'(') if next == k => matching_close(sql, next)? + 1,
                Some(b'\'') if bytes[i..k].iter().all(|b| b.is_ascii_alphabetic()) => quoted_end(bytes, next, b'\''),
                _ => k,
            }
        }
        _ => return None,
    };
    // `::type`, `::type(n)`, `[i]`.
    loop {
        let next = skip_ws(i);
        if bytes.get(next) == Some(&b':') && bytes.get(next + 1) == Some(&b':') {
            let mut k = skip_ws(next + 2);
            k += bytes[k..].iter().take_while(|b| is_identifier_byte(**b) || **b == b'.').count();
            if bytes.get(k) == Some(&b'(') {
                k = matching_close(sql, k)? + 1;
            }
            while bytes.get(k) == Some(&b'[') && bytes.get(k + 1) == Some(&b']') {
                k += 2;
            }
            i = k;
        } else if bytes.get(next) == Some(&b'[') && next == i {
            i = matching_close(sql, next)? + 1;
        } else {
            return Some(i);
        }
    }
}

/// `FROM t [[AS] x] TABLESAMPLE BERNOULLI (p)` (or `SYSTEM`) as the derived
/// table `(SELECT * FROM t WHERE random() * 100 < (p)) AS x`: each row kept
/// with chance `p` percent. It was refused ("TABLESAMPLE is not supported").
/// `SYSTEM` samples pages in PostgreSQL and rows here; either is a sample of
/// that size. PostgreSQL's errors: an unknown method (42704), a literal
/// percentage outside 0..=100 (2202H). `REPEATABLE (seed)` is refused
/// (0A000): a per-row `random()` cannot draw the same sample twice.
pub fn tablesample(sql: &str) -> Result<Option<String>, (&'static str, String)> {
    if !contains_ignore_ascii_case(sql, b"tablesample") {
        return Ok(None);
    }
    let mut text = sql.to_string();
    let mut changed = false;
    for _ in 0..32 {
        let Some(at) = crate::core::rql::join::find_keyword(&text, "TABLESAMPLE", 0) else { break };
        let (start, end, replacement) = tablesample_at(&text, at)?;
        text.replace_range(start..end, &replacement);
        changed = true;
    }
    Ok(changed.then_some(text))
}

fn tablesample_at(sql: &str, at: usize) -> Result<(usize, usize, String), (&'static str, String)> {
    let syntax = || ("42601", "syntax error at or near \"TABLESAMPLE\"".to_string());
    let bytes = sql.as_bytes();
    // The words before the keyword: `t`, `t x`, `t AS x`.
    let word_before = |end: usize| -> Option<(usize, usize)> {
        let e = sql[..end].trim_end().len();
        let s = sql[..e].bytes().rposition(|b| !(is_identifier_byte(b) || b == b'.' || b == b'"')).map_or(0, |p| p + 1);
        (s < e).then_some((s, e))
    };
    let (w1s, w1e) = word_before(at).ok_or_else(syntax)?;
    let is_kw = |s: usize, e: usize, k: &str| sql[s..e].eq_ignore_ascii_case(k);
    let opens_list = |s: usize| {
        let before = sql[..s].trim_end();
        before.ends_with(',')
            || ["FROM", "JOIN"].iter().any(|k| {
                let Some(w) = before.len().checked_sub(k.len()) else { return false };
                // Bytes: `w` can fall inside a character before the keyword.
                before.as_bytes()[w..].eq_ignore_ascii_case(k.as_bytes()) && (w == 0 || !is_identifier_byte(before.as_bytes()[w - 1]))
            })
    };
    let (relation, alias, start) = if opens_list(w1s) {
        (&sql[w1s..w1e], None, w1s)
    } else {
        let (w2s, w2e) = word_before(w1s).ok_or_else(syntax)?;
        if is_kw(w2s, w2e, "AS") {
            let (rs, re) = word_before(w2s).ok_or_else(syntax)?;
            (&sql[rs..re], Some(&sql[w1s..w1e]), rs)
        } else {
            (&sql[w2s..w2e], Some(&sql[w1s..w1e]), w2s)
        }
    };
    // `METHOD (args) [REPEATABLE (seed)]`.
    let mut i = at + "TABLESAMPLE".len();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    let method_end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
    let method = &sql[i..method_end];
    if !(method.eq_ignore_ascii_case("BERNOULLI") || method.eq_ignore_ascii_case("SYSTEM")) {
        return Err(("42704", format!("tablesample method {} does not exist", method.to_ascii_lowercase())));
    }
    let open = method_end + (sql[method_end..].len() - sql[method_end..].trim_start().len());
    if bytes.get(open) != Some(&b'(') {
        return Err(syntax());
    }
    let close = matching_close(sql, open).ok_or_else(syntax)?;
    let arg = sql[open + 1..close].trim();
    if arg.is_empty() || split_top_level(arg, b',').len() != 1 {
        return Err(("42883", format!("tablesample method {} requires 1 argument, not {}", method.to_ascii_lowercase(), split_top_level(arg, b',').len())));
    }
    if let Ok(p) = arg.parse::<f64>()
        && !(0.0..=100.0).contains(&p)
    {
        return Err(("2202H", "sample percentage must be between 0 and 100".to_string()));
    }
    let after = sql[close + 1..].trim_start();
    if after.len() >= 10 && after.as_bytes()[..10].eq_ignore_ascii_case(b"REPEATABLE") {
        return Err((
            "0A000",
            "TABLESAMPLE … REPEATABLE is not supported: the sample is drawn anew on every run".to_string(),
        ));
    }
    let name = alias.map(str::to_string).unwrap_or_else(|| relation.rsplit('.').next().unwrap_or(relation).to_string());
    Ok((start, close + 1, format!("(SELECT * FROM {relation} WHERE random() * 100 < ({arg})) AS {name}")))
}

/// Where the operand ending at `end` begins: a column, a constant, a call,
/// a parenthesised expression, a cast, and arithmetic over them, back to the
/// keyword, comma, comparison or unmatched `(` before it. `None` when there
/// is no operand.
pub(crate) fn operand_start(sql: &str, end: usize) -> Option<usize> {
    const STOP_WORDS: &[&str] = &[
        "AND", "OR", "NOT", "WHERE", "ON", "WHEN", "THEN", "ELSE", "HAVING", "SELECT", "CASE", "IS", "IN", "LIKE",
        "ILIKE", "BETWEEN", "RETURNING", "SET", "BY", "AS", "DISTINCT", "END", "ALL", "ANY", "SOME",
    ];
    let bytes = sql.as_bytes();
    let mut i = end;
    let mut start = None;
    loop {
        while i > 0 && bytes[i - 1].is_ascii_whitespace() {
            i -= 1;
        }
        if i == 0 {
            break;
        }
        match bytes[i - 1] {
            b')' => {
                // Back to the matching `(`, outside quotes.
                let mut depth = 0usize;
                let mut k = i;
                let mut quote: Option<u8> = None;
                loop {
                    if k == 0 {
                        crate::core::cancel::text_read(end);
                        return None;
                    }
                    k -= 1;
                    let c = bytes[k];
                    match quote {
                        Some(q) if c == q => quote = None,
                        Some(_) => {}
                        None => match c {
                            b'\'' | b'"' => quote = Some(c),
                            b')' => depth += 1,
                            b'(' => {
                                depth -= 1;
                                if depth == 0 {
                                    break;
                                }
                            }
                            _ => {}
                        },
                    }
                }
                // The keys of a `DISTINCT ON (…)` are no part of the item after it.
                if ends_in_distinct_on(&bytes[..k]) {
                    break;
                }
                i = k;
                start = Some(i);
            }
            q @ (b'\'' | b'"') => {
                let open = sql[..i - 1].rfind(q as char)?;
                i = open;
                start = Some(i);
            }
            b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'|' | b':' | b'.' | b'[' | b']' => {
                i -= 1;
            }
            c if is_identifier_byte(c) => {
                let mut k = i;
                while k > 0 && is_identifier_byte(bytes[k - 1]) {
                    k -= 1;
                }
                let word = &sql[k..i];
                if STOP_WORDS.iter().any(|w| word.eq_ignore_ascii_case(w)) {
                    break;
                }
                i = k;
                start = Some(i);
            }
            _ => break,
        }
    }
    crate::core::cancel::text_read(end - i);
    start
}

/// Whether `head` ends in the words `DISTINCT ON`.
fn ends_in_distinct_on(head: &[u8]) -> bool {
    let before = |head: &[u8], word: &[u8]| -> Option<usize> {
        let at = head.trim_ascii_end().len().checked_sub(word.len())?;
        let whole = at == 0 || !is_identifier_byte(head[at - 1]);
        (whole && head[at..at + word.len()].eq_ignore_ascii_case(word)).then_some(at)
    };
    before(head, b"ON").is_some_and(|at| before(&head[..at], b"DISTINCT").is_some())
}

/// Splits `list` on `delimiter` where it stands at nesting depth zero —
/// outside every quoted run, comment, `(…)` and `[…]` — returning each piece
/// trimmed and borrowed from `list`. A trailing empty piece is dropped
/// (`1, ` is one piece) while an empty one between delimiters is kept.
///
/// This is the shape every list splitter needs and most got wrong: a
/// splitter that tracks only quotes cuts `f(1, 2)`, `ARRAY[1,2]` and
/// `numeric(10,2)` into pieces, and when the piece count happens to match
/// what was expected the pieces are used as values.
pub fn split_top_level(list: &str, delimiter: u8) -> Vec<&str> {
    crate::core::cancel::text_read(list.len());
    let bytes = list.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end;
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            c if c == delimiter && depth == 0 => {
                out.push(list[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    let last = list[start..].trim();
    if !last.is_empty() {
        out.push(last);
    }
    out
}

/// `percentile_cont(f) WITHIN GROUP (ORDER BY x [DESC])`, and
/// `percentile_disc`, as the ordered aggregate call the aggregate path reads:
/// `percentile_cont(x, f ORDER BY x [DESC])`, the fraction where
/// `string_agg`'s delimiter goes (`aggregate::AggFunc::PercentileCont`).
/// Refused before as an unsupported function.
pub fn within_group(sql: &str) -> Cow<'_, str> {
    if !contains_ignore_ascii_case(sql, b"WITHIN") {
        return Cow::Borrowed(sql);
    }
    let mut text = sql.to_string();
    let mut from = 0usize;
    let mut changed = false;
    while let Some((start, end, replacement)) = next_within_group(&text, from) {
        crate::core::cancel::text_read(text.len());
        from = start + replacement.len();
        text.replace_range(start..end, &replacement);
        changed = true;
    }
    if changed { Cow::Owned(text) } else { Cow::Borrowed(sql) }
}

fn next_within_group(sql: &str, from: usize) -> Option<(usize, usize, String)> {
    let bytes = sql.as_bytes();
    let skip_ws = |mut i: usize| {
        while bytes.get(i).is_some_and(|b| b.is_ascii_whitespace()) {
            i += 1;
        }
        i
    };
    let word_at = |i: usize, w: &str| {
        sql.get(i..i + w.len()).is_some_and(|t| t.eq_ignore_ascii_case(w))
            && (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && bytes.get(i + w.len()).is_none_or(|b| !is_identifier_byte(*b))
    };
    let mut i = from;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            i = quoted_end(bytes, i, b).max(i + 1);
            continue;
        }
        let name = ["percentile_cont", "percentile_disc", "mode"].into_iter().find(|n| word_at(i, n));
        let Some(name) = name else {
            i += 1;
            continue;
        };
        let open = skip_ws(i + name.len());
        if bytes.get(open) != Some(&b'(') {
            i += name.len();
            continue;
        }
        let close = matching_close(sql, open)?;
        let within = skip_ws(close + 1);
        if !word_at(within, "WITHIN") {
            i = close + 1;
            continue;
        }
        let group = skip_ws(within + "WITHIN".len());
        if !word_at(group, "GROUP") {
            i = close + 1;
            continue;
        }
        let order_open = skip_ws(group + "GROUP".len());
        if bytes.get(order_open) != Some(&b'(') {
            i = close + 1;
            continue;
        }
        let order_close = matching_close(sql, order_open)?;
        let order = sql[order_open + 1..order_close].trim();
        let Some(keys) = order.get(..5).filter(|w| w.eq_ignore_ascii_case("ORDER")).map(|_| order[5..].trim_start()) else {
            i = close + 1;
            continue;
        };
        let Some(keys) = keys.get(..2).filter(|w| w.eq_ignore_ascii_case("BY")).map(|_| keys[2..].trim()) else {
            i = close + 1;
            continue;
        };
        // One sort key, as PostgreSQL requires of these; its expression is
        // the aggregate's argument, without ASC/DESC/NULLS.
        if split_top_level(keys, b',').len() != 1 {
            i = close + 1;
            continue;
        }
        let mut argument = keys;
        loop {
            let upper = argument.to_ascii_uppercase();
            let cut = ["NULLS FIRST", "NULLS LAST", "DESC", "ASC"]
                .into_iter()
                .find(|w| upper.ends_with(w) && upper[..upper.len() - w.len()].ends_with(char::is_whitespace));
            match cut {
                Some(w) => argument = argument[..argument.len() - w.len()].trim_end(),
                None => break,
            }
        }
        let fraction = sql[open + 1..close].trim();
        // `mode()` takes no direct argument.
        let replacement = if fraction.is_empty() {
            format!("{}({argument} ORDER BY {keys})", &sql[i..i + name.len()])
        } else {
            format!("{}({argument}, {fraction} ORDER BY {keys})", &sql[i..i + name.len()])
        };
        return Some((i, order_close + 1, replacement));
    }
    None
}

/// `x [NOT] LIKE|ILIKE ANY|SOME|ALL (array)` as the `OR` (`ANY`) or `AND`
/// (`ALL`) of one comparison per element, as PostgreSQL means it:
/// `title ILIKE ANY ('{"%a%","%b%"}')` is `(title ILIKE '%a%' OR title ILIKE
/// '%b%')`. Read only `x = ANY(…)` was supported: a pattern match over an
/// array failed ("unexpected LPar after the end of the expression",
/// "function 'ANY' is not supported yet"), and pms's chat router binds its
/// patterns as a `text[]`, which arrives here inlined as an array literal.
///
/// The array is an array literal (`'{…}'`, optionally cast to an array
/// type), `ARRAY[…]` of string constants, or `NULL`. Empty, `ANY` is false
/// and `ALL` true; `NULL` makes the comparison `NULL`, as a `NULL` element
/// makes its own. Anything else (a column, a subquery) is left as written.
pub fn like_quantified_arrays(sql: &str) -> Cow<'_, str> {
    if !(contains_ignore_ascii_case(sql, b"LIKE")
        && (contains_ignore_ascii_case(sql, b"ANY")
            || contains_ignore_ascii_case(sql, b"ALL")
            || contains_ignore_ascii_case(sql, b"SOME")))
    {
        return Cow::Borrowed(sql);
    }
    let mut text = sql.to_string();
    let mut from = 0usize;
    let mut changed = false;
    // One rewrite at a time, re-scanning after it: each changes the text
    // after the operand it found.
    let most = crate::core::stack_limit::most_text(sql.len());
    while let Some((start, end, replacement)) = next_like_quantified(&text, from, most) {
        crate::core::cancel::text_read(text.len());
        from = start + replacement.len();
        text.replace_range(start..end, &replacement);
        changed = true;
    }
    if changed { Cow::Owned(text) } else { Cow::Borrowed(sql) }
}

/// The first `… LIKE ANY (…)` at or after `from` that can be spelled out:
/// its span and its replacement. `most`: how long the text may become.
fn next_like_quantified(sql: &str, from: usize, most: usize) -> Option<(usize, usize, String)> {
    let bytes = sql.as_bytes();
    let word_at = |i: usize, w: &str| {
        sql.get(i..i + w.len()).is_some_and(|t| t.eq_ignore_ascii_case(w))
            && (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && bytes.get(i + w.len()).is_none_or(|b| !is_identifier_byte(*b))
    };
    let skip_ws = |mut i: usize| {
        while bytes.get(i).is_some_and(|b| b.is_ascii_whitespace()) {
            i += 1;
        }
        i
    };
    let mut i = from;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            i = quoted_end(bytes, i, b).max(i + 1);
            continue;
        }
        if b == b'$' && !(i > 0 && is_identifier_byte(bytes[i - 1])) {
            if let Some(end) = dollar_quote_end(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
        }
        let op = if word_at(i, "ILIKE") { Some("ILIKE") } else if word_at(i, "LIKE") { Some("LIKE") } else { None };
        let Some(op) = op else {
            i += 1;
            continue;
        };
        let after_op = skip_ws(i + op.len());
        let quantifier = ["ANY", "SOME", "ALL"].into_iter().find(|q| word_at(after_op, q));
        let Some(quantifier) = quantifier else {
            i += op.len();
            continue;
        };
        let open = skip_ws(after_op + quantifier.len());
        if bytes.get(open) != Some(&b'(') {
            i += op.len();
            continue;
        }
        let Some(close) = matching_close(sql, open) else { return None };
        // `NOT` before the operator belongs to each comparison.
        let mut operator_start = i;
        let mut negated = false;
        let mut k = i;
        while k > 0 && bytes[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        if k >= 3 && word_at(k - 3, "NOT") {
            negated = true;
            operator_start = k - 3;
        }
        let Some(operand_from) = operand_start(sql, operator_start) else {
            i += op.len();
            continue;
        };
        let operand = sql[operand_from..operator_start].trim();
        let Some(elements) = quantified_patterns(&sql[open + 1..close]) else {
            i = close + 1;
            continue;
        };
        let comparison = format!("{operand} {}{op}", if negated { "NOT " } else { "" });
        let joiner = if quantifier == "ALL" { " AND " } else { " OR " };
        let replacement = match elements {
            None => format!("({comparison} NULL)"),
            Some(list) if list.is_empty() => {
                (if quantifier == "ALL" { "(1 = 1)" } else { "(1 = 0)" }).to_string()
            }
            Some(list) => {
                // The operand is written once for each pattern.
                let grown = list.len().saturating_mul(comparison.len() + 16).saturating_add(sql.len());
                crate::core::stack_limit::must_fit_text(most, grown);
                let parts: Vec<String> = list
                    .iter()
                    .map(|e| match e {
                        Some(p) => format!("{comparison} '{}'", p.replace('\'', "''")),
                        None => format!("{comparison} NULL"),
                    })
                    .collect();
                format!("({})", parts.join(joiner))
            }
        };
        return Some((operand_from, close + 1, replacement));
    }
    None
}

/// The patterns an array argument holds: `Some(None)` for `NULL` (the whole
/// array), `Some(Some(list))` with `None` for a `NULL` element, `None` when
/// the argument is not a constant array this can read.
#[allow(clippy::option_option)]
pub(crate) fn quantified_patterns(arg: &str) -> Option<Option<Vec<Option<String>>>> {
    let mut a = arg.trim();
    if a.eq_ignore_ascii_case("NULL") {
        return Some(None);
    }
    // `ARRAY['%a%', '%b%']`, its elements string constants or NULL.
    if a.len() > 5 && a[..5].eq_ignore_ascii_case("ARRAY") && a[5..].trim_start().starts_with('[') {
        let open = a.len() - a[5..].trim_start().len();
        let close = matching_close(a, open)?;
        if !a[close + 1..].trim().is_empty() && !a[close + 1..].trim_start().starts_with("::") {
            return None;
        }
        let mut out = Vec::new();
        for element in split_top_level(&a[open + 1..close], b',') {
            if element.eq_ignore_ascii_case("NULL") {
                out.push(None);
                continue;
            }
            let e = element.split("::").next().unwrap_or(element).trim();
            if e.len() >= 2 && e.starts_with('\'') && quoted_end(e.as_bytes(), 0, b'\'') == e.len() {
                out.push(Some(e[1..e.len() - 1].replace("''", "'")));
            } else {
                return None;
            }
        }
        return Some(Some(out));
    }
    // `CAST('{…}' AS text[])`.
    if a.len() > 4 && a[..4].eq_ignore_ascii_case("CAST") && a[4..].trim_start().starts_with('(') {
        let open = a.len() - a[4..].trim_start().len();
        if matching_close(a, open) == Some(a.len() - 1) {
            let inner = &a[open + 1..a.len() - 1];
            let cut = inner.to_ascii_uppercase().rfind(" AS ")?;
            a = inner[..cut].trim();
        }
    }
    // `'{…}'`, optionally `::text[]`.
    if !a.starts_with('\'') {
        return None;
    }
    let end = quoted_end(a.as_bytes(), 0, b'\'');
    let rest = a[end..].trim();
    if !(rest.is_empty() || rest.starts_with("::")) {
        return None;
    }
    let literal = a[1..end - 1].replace("''", "'");
    array_literal_elements(&literal).map(Some)
}

/// The elements of a one-dimensional array literal (`{a,"b c",NULL}`):
/// quoted elements with their backslash escapes undone, unquoted ones
/// trimmed, and an unquoted `NULL` as `None`.
fn array_literal_elements(literal: &str) -> Option<Vec<Option<String>>> {
    let inner = literal.trim().strip_prefix('{')?.strip_suffix('}')?;
    let mut out = Vec::new();
    if crate::core::value_codec::trim_array_space(inner).is_empty() {
        return Some(out);
    }
    let mut chars = inner.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_ascii_whitespace() || *c == '\x0b') {
            chars.next();
        }
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut value = String::new();
            loop {
                match chars.next()? {
                    '\\' => value.push(chars.next()?),
                    '"' => break,
                    c => value.push(c),
                }
            }
            out.push(Some(value));
            while chars.peek().is_some_and(|c| c.is_ascii_whitespace() || *c == '\x0b') {
                chars.next();
            }
        } else {
            let mut value = String::new();
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                if c == '{' || c == '"' {
                    return None; // nested or malformed: not this reader's
                }
                value.push(c);
                chars.next();
            }
            let value = crate::core::value_codec::trim_array_space(&value).to_string();
            out.push(if value.eq_ignore_ascii_case("NULL") { None } else { Some(value) });
        }
        match chars.next() {
            Some(',') => continue,
            None => break,
            Some(_) => return None,
        }
    }
    Some(out)
}

/// `doc #>> ARRAY['a', '0']` and `doc #> ARRAY[…]` as the path literal
/// `doc #>> '{a,0}'`, which every path reader here takes. A path written as an
/// `ARRAY[…]` constructor failed in each of them: "unexpected character '['"
/// in a `WHERE`, "Column '… #>> ARRAY[…]' not found" in a select list, and
/// "function '' is not supported" once a driver's parameters were in it.
///
/// Only a constructor whose every element is a constant is rewritten: a
/// string or an integer, optionally cast (`'a'::text`, `CAST('a' AS text)`,
/// as SQL `EXECUTE` and parameter inlining write them). A path element that
/// is a column or an expression, or `NULL`, is left as written. Not a `->`
/// chain: in a path, `'0'` indexes into an array, where `-> '0'` would not.
pub fn json_path_arrays(sql: &str) -> Cow<'_, str> {
    if !sql.contains('#') || !contains_ignore_ascii_case(sql, b"ARRAY") {
        return Cow::Borrowed(sql);
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            i = quoted_end(bytes, i, b).max(i + 1);
            continue;
        }
        if b == b'$' && !(i > 0 && is_identifier_byte(bytes[i - 1])) {
            if let Some(end) = dollar_quote_end(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
        }
        if b == b'#' && bytes.get(i + 1) == Some(&b'>') {
            let operator_end = if bytes.get(i + 2) == Some(&b'>') { i + 3 } else { i + 2 };
            let mut at = operator_end;
            while bytes.get(at).is_some_and(|c| c.is_ascii_whitespace()) {
                at += 1;
            }
            let keyword = at + 5;
            if sql.get(at..keyword).is_some_and(|w| w.eq_ignore_ascii_case("ARRAY")) {
                let mut open = keyword;
                while bytes.get(open).is_some_and(|c| c.is_ascii_whitespace()) {
                    open += 1;
                }
                if bytes.get(open) == Some(&b'[')
                    && let Some(close) = matching_close(sql, open)
                {
                    if let Some(path) = constant_path(&sql[open + 1..close]) {
                        out.push_str(&sql[copied..operator_end]);
                        out.push(' ');
                        out.push_str(&path);
                        copied = close + 1;
                        i = close + 1;
                        continue;
                    }
                    // Elements that are not constants (a column, an
                    // expression): the function the operator stands for,
                    // `jsonb_extract_path[_text](doc, k1, …)`, which every
                    // clause reads as a call. A WHERE refused the `[`.
                    if let Some(operand_from) = operand_start(sql, i).filter(|&f| f >= copied) {
                        let function = if operator_end == i + 3 { "jsonb_extract_path_text" } else { "jsonb_extract_path" };
                        out.push_str(&sql[copied..operand_from]);
                        out.push_str(&format!(
                            "{function}({}, {})",
                            sql[operand_from..i].trim(),
                            sql[open + 1..close].trim()
                        ));
                        copied = close + 1;
                        i = close + 1;
                        continue;
                    }
                }
            }
            i = operator_end;
            continue;
        }
        i += 1;
    }
    if copied == 0 {
        return Cow::Borrowed(sql);
    }
    out.push_str(&sql[copied..]);
    Cow::Owned(out)
}

/// The path literal (`'{a,"b c",0}'`) for an `ARRAY[…]`'s elements, or `None`
/// when one is not a constant.
fn constant_path(elements: &str) -> Option<String> {
    let mut keys = Vec::new();
    for element in split_top_level(elements, b',') {
        keys.push(constant_key(element)?);
    }
    if keys.is_empty() {
        return None;
    }
    let quoted: Vec<String> = keys
        .iter()
        .map(|k| {
            let plain = !k.is_empty()
                && !k.eq_ignore_ascii_case("NULL")
                && !k.bytes().any(|c| c.is_ascii_whitespace() || matches!(c, b',' | b'{' | b'}' | b'"' | b'\\'));
            if plain { k.clone() } else { format!("\"{}\"", k.replace('\\', "\\\\").replace('"', "\\\"")) }
        })
        .collect();
    Some(format!("'{{{}}}'", quoted.join(",").replace('\'', "''")))
}

/// One path element's value: a string or integer constant, without the
/// casts a driver or SQL `EXECUTE` wraps it in.
fn constant_key(element: &str) -> Option<String> {
    let mut e = element.trim();
    loop {
        // `( … )` around the whole element.
        if e.starts_with('(') && matching_close(e, 0) == Some(e.len() - 1) {
            e = e[1..e.len() - 1].trim();
            continue;
        }
        // `CAST(x AS type)`.
        if e.len() > 5 && e[..4].eq_ignore_ascii_case("CAST") && e[4..].trim_start().starts_with('(') {
            let open = e.len() - e[4..].trim_start().len();
            if matching_close(e, open) == Some(e.len() - 1) {
                let inner = &e[open + 1..e.len() - 1];
                let upper = inner.to_ascii_uppercase();
                let mut cut = None;
                let ib = inner.as_bytes();
                let mut k = 0usize;
                while k < ib.len() {
                    if ib[k] == b'\'' || ib[k] == b'"' {
                        k = quoted_end(ib, k, ib[k]).max(k + 1);
                        continue;
                    }
                    // Bytes: `k` walks every byte (a `str` slice inside a
                    // multi-byte character panics).
                    if upper.as_bytes()[k..].starts_with(b" AS ") {
                        cut = Some(k);
                    }
                    k += 1;
                }
                e = inner[..cut?].trim();
                continue;
            }
        }
        // `x::type`, the last cast outside quotes.
        let eb = e.as_bytes();
        let mut k = 0usize;
        let mut cast = None;
        while k + 1 < eb.len() {
            if eb[k] == b'\'' || eb[k] == b'"' {
                k = quoted_end(eb, k, eb[k]).max(k + 1);
                continue;
            }
            if eb[k] == b':' && eb[k + 1] == b':' {
                cast = Some(k);
                k += 2;
                continue;
            }
            k += 1;
        }
        if let Some(at) = cast {
            let ty = e[at + 2..].trim();
            if ty.is_empty() || !ty.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b' ' | b'(' | b')')) {
                return None;
            }
            e = e[..at].trim();
            continue;
        }
        break;
    }
    if e.len() >= 2 && e.starts_with('\'') && quoted_end(e.as_bytes(), 0, b'\'') == e.len() {
        return Some(e[1..e.len() - 1].replace("''", "'"));
    }
    let digits = e.strip_prefix('-').or_else(|| e.strip_prefix('+')).unwrap_or(e);
    if !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit()) {
        return Some(e.trim_start_matches('+').to_string());
    }
    None
}

/// Index of the bracket closing the one at `open` (`(` or `[`), skipping
/// quoted runs and comments; `None` when it never closes.
pub fn matching_close(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut i = open;
    while i < bytes.len() {
        // Only these bytes can open a quoted run or a comment or change the
        // depth; every other one is stepped over without the two probes,
        // which ran at each byte of every statement's several scans.
        if !matches!(bytes[i], b'(' | b'[' | b')' | b']' | b'\'' | b'"' | b'$' | b'-' | b'/') {
            i += 1;
            continue;
        }
        if i > open {
            if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = end;
                continue;
            }
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    crate::core::cancel::text_read(i - open);
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    crate::core::cancel::text_read(bytes.len().saturating_sub(open));
    None
}

/// [`fold_unquoted_identifiers`] for a statement whose names are the
/// engine's own (a query, DML, table and index DDL, VACUUM, LOCK, TRUNCATE);
/// borrowed and untouched for any other, whose words are its own (a KV key,
/// a setting, a backup's or a database's name).
///
/// Applied where a client's statement enters, the wire layer's execute and
/// describe, before the rewrites that read the text first (CTEs, derived
/// tables, joins), so they see the names the parsers do. Never to the SQL
/// the engine writes itself: that splices in names as stored (a JSON
/// shadow's `Date` beside `date`, a CTE column from a quoted `"ID"`, a table
/// imported from PostgreSQL), and folding one would name another column.
pub fn fold_core_statement(sql: &str) -> Cow<'_, str> {
    let mut words = sql.trim_start().split(|c: char| c.is_ascii_whitespace() || c == '(').filter(|w| !w.is_empty());
    let first = words.next().unwrap_or("");
    let is = |w: &str, k: &str| w.eq_ignore_ascii_case(k);
    let core = sql.trim_start().starts_with('(')
        || ["SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "VALUES", "VACUUM", "LOCK", "TRUNCATE"]
            .iter()
            .any(|k| is(first, k))
        || match (first, words.next().unwrap_or(""), words.next().unwrap_or("")) {
            (c, t, _) if is(c, "CREATE") && (is(t, "TABLE") || is(t, "INDEX")) => true,
            (c, u, i) if is(c, "CREATE") && is(u, "UNIQUE") && is(i, "INDEX") => true,
            (a, t, _) if is(a, "ALTER") && is(t, "TABLE") => true,
            (d, t, _) if is(d, "DROP") && (is(t, "TABLE") || is(t, "INDEX")) => true,
            _ => false,
        };
    if core { fold_unquoted_identifiers(sql) } else { Cow::Borrowed(sql) }
}

/// A scalar subquery in a LEFT or INNER join's ON condition (`LEFT JOIN
/// user_auth ON user_auth.id = (SELECT id FROM user_auth WHERE user_id = u.id
/// ORDER BY created DESC LIMIT 1)`, Grafana's user search; TypeORM's column
/// introspection) as a `LEFT JOIN LATERAL (SELECT (subquery) AS __v) AS
/// __latN ON TRUE` placed just before that join, the condition reading
/// `__latN.__v`. The lateral row is there for every row before it, its value
/// NULL where the subquery finds nothing, so the join keeps its meaning. It
/// was refused ("a correlated scalar subquery … is not supported"). Only a
/// subquery compared with something (`= (SELECT …)`, `< (SELECT …)`): an
/// `IN (SELECT …)` or `EXISTS (SELECT …)` is left as written. `None` when
/// nothing changed.
pub(crate) fn scalar_subqueries_in_join_conditions(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    // `( SELECT` too, as TypeORM spaces it.
    if !contains_ignore_ascii_case(sql, b"join") || !contains_ignore_ascii_case(sql, b"select") || !sql.contains('(') {
        return None;
    }
    const ENDS: [&str; 12] = ["JOIN", "WHERE", "GROUP", "ORDER", "LIMIT", "HAVING", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "OFFSET", "FOR"];
    let mut text = sql.to_string();
    let mut counter = 0usize;
    let mut search = 0usize;
    let mut changed = false;
    while let Some(join_at) = find_keyword(&text, "JOIN", search) {
        search = join_at + 4;
        // The join's own words before JOIN: refused for RIGHT, FULL, CROSS.
        let before = text[..join_at].trim_end();
        let mut start = before.len();
        let mut kind_ok = true;
        loop {
            let head = text[..start].trim_end();
            // By characters: a name before JOIN may hold non-ASCII letters, and a
            // byte offset inside one panicked (`utf8_wide_live`).
            let word_start = head.char_indices().rev().find(|(_, c)| !c.is_ascii_alphabetic()).map_or(0, |(p, c)| p + c.len_utf8());
            let word = &head[word_start..];
            match word.to_ascii_uppercase().as_str() {
                "LEFT" | "INNER" | "OUTER" => start = word_start,
                "RIGHT" | "FULL" | "CROSS" | "NATURAL" => {
                    kind_ok = false;
                    break;
                }
                _ => break,
            }
        }
        if !kind_ok {
            continue;
        }
        let Some(on_at) = find_keyword(&text, "ON", join_at + 4) else { continue };
        let end = ENDS.iter().filter_map(|k| find_keyword(&text, k, on_at + 2)).min().unwrap_or(text.len());
        let mut cond = text[on_at + 2..end].to_string();
        let mut laterals: Vec<String> = Vec::new();
        let mut i = 0usize;
        while i < cond.len() {
            let bytes = cond.as_bytes();
            if let Some(q) = skip_quoted(bytes, i) {
                i = q.max(i + 1);
                continue;
            }
            if bytes[i] == b'(' && cond[i + 1..].trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
                // `=`, `<`, `>` (MySQL's `<=>` among them) and `IS [NOT]
                // DISTINCT FROM`, the null-safe comparison.
                let head = cond[..i].trim_end();
                let compared = head.ends_with(|c: char| matches!(c, '=' | '<' | '>'))
                    || head.len() >= 13 && head[head.len() - 13..].eq_ignore_ascii_case("DISTINCT FROM");
                let Some(close) = matching_close(&cond, i) else { break };
                // Only a correlated one: an uncorrelated subquery is answered
                // once and substituted, typed as its column (as a lateral
                // column over no row it was text, and Doctrine's `d.classid =
                // (SELECT oid FROM pg_class …)` was "bigint = text").
                if compared && reads_outer_labels(&cond[i + 1..close]) {
                    counter += 1;
                    let name = format!("__lat{counter}");
                    laterals.push(format!("LEFT JOIN LATERAL (SELECT {} AS __v) AS {name} ON TRUE ", &cond[i..=close]));
                    crate::core::cancel::text_read(cond.len());
                    cond = format!("{}{name}.__v{}", &cond[..i], &cond[close + 1..]);
                    i += name.len() + 4;
                    continue;
                }
                i = close + 1;
                continue;
            }
            i += 1;
        }
        if laterals.is_empty() {
            continue;
        }
        changed = true;
        let inserted: String = format!(" {}", laterals.concat());
        text = format!("{}{}{} ON{}{}", &text[..start], inserted, &text[start..on_at], cond, &text[end..]);
        search = start + inserted.len() + (on_at - start) + 2;
    }
    changed.then_some(text)
}

/// Whether a subquery's text qualifies a column by a name it does not
/// define itself (in its FROM or a JOIN, as a table or an alias): a
/// reference to an outer relation.
fn reads_outer_labels(sub: &str) -> bool {
    let bytes = sub.as_bytes();
    let mut defined: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut qualifiers: Vec<String> = Vec::new();
    let mut words: Vec<(String, bool)> = Vec::new(); // (word, followed by '.')
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(q) = skip_quoted(bytes, i) {
            if bytes[i] == b'"' {
                let name = sub[i + 1..q.saturating_sub(1).max(i + 1)].to_string();
                words.push((name.to_ascii_lowercase(), bytes.get(q) == Some(&b'.')));
            }
            i = q.max(i + 1);
            continue;
        }
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$') {
                i += 1;
            }
            words.push((sub[start..i].to_ascii_lowercase(), bytes.get(i) == Some(&b'.')));
            continue;
        }
        i += 1;
    }
    const NOT_ALIAS: &[&str] = &["where", "join", "left", "right", "inner", "full", "cross", "on", "group", "order", "limit", "having", "union", "as", "lateral"];
    for k in 0..words.len() {
        let (w, dotted) = &words[k];
        if *dotted {
            qualifiers.push(w.clone());
        }
        if (w == "from" || w == "join") && k + 1 < words.len() {
            // `FROM s.t a`: the schema is skipped, the table and alias kept.
            let mut j = k + 1;
            while j < words.len() && words[j].1 && j + 1 < words.len() {
                j += 1;
            }
            defined.insert(words[j].0.clone());
            let mut a = j + 1;
            if words.get(a).is_some_and(|(w, _)| w == "as") {
                a += 1;
            }
            if let Some((alias, _)) = words.get(a) {
                if !NOT_ALIAS.contains(&alias.as_str()) {
                    defined.insert(alias.clone());
                }
            }
        }
    }
    // A schema qualifier (`pg_catalog.pg_class`) is not a relation.
    qualifiers.iter().any(|q| !defined.contains(q) && q != "pg_catalog" && q != "public" && q != "information_schema")
}

/// `(information_schema._pg_expandarray(a)).n` and `.x` in a select list,
/// one row per element of `a` with its position `n` and value `x` (pgjdbc's
/// getIndexInfo, over `pg_index.indkey`): the SELECT gains `CROSS JOIN
/// LATERAL generate_series(1, array_length(a, 1)) AS __eaN(n)` at the end of
/// its FROM list, `.n` reads `__eaN.n` and `.x` reads `(a)[__eaN.n]`. It was
/// "neither a column nor a value", and the query failed. `None` when the
/// statement has no such call, or one this cannot place.
pub(crate) fn expand_array_calls(sql: &str) -> Option<String> {
    let respelled = unnest_items(sql);
    let sql = respelled.as_deref().unwrap_or(sql);
    if !contains_ignore_ascii_case(sql, b"_pg_expandarray") {
        return None;
    }
    let composite = expand_array_composites(sql);
    let mut text = composite.unwrap_or_else(|| sql.to_string());
    let mut counter = 0usize;
    // `(…).n` ends with its own array where another one is longer.
    let several = several_expanded(&text);
    // A position is read here with no FROM too: no function gives it.
    let positions = contains_ignore_ascii_case(&text, b")).n");
    for _ in 0..16 {
        let lower = text.to_ascii_lowercase();
        let Some(name_at) = lower.find("_pg_expandarray") else { break };
        // `(information_schema._pg_expandarray(a)).n`: the opening paren of
        // the whole, before the optional schema.
        let head = lower[..name_at].trim_end_matches("information_schema.").trim_end();
        if !head.ends_with('(') {
            return None;
        }
        let outer_open = head.len() - 1;
        let call_open = name_at + "_pg_expandarray".len();
        if text.as_bytes().get(call_open) != Some(&b'(') {
            return None;
        }
        let call_close = matching_close(&text, call_open)?;
        let outer_close = matching_close(&text, outer_open)?;
        if text[call_close + 1..outer_close].trim() != "" {
            return None;
        }
        let rest = &text[outer_close + 1..];
        let field = if rest.starts_with(".n") || rest.starts_with(".N") {
            "n"
        } else if rest.starts_with(".x") || rest.starts_with(".X") {
            "x"
        } else {
            return None;
        };
        let array = text[call_open + 1..call_close].trim().to_string();
        // The SELECT the call is in: the FROM at its depth after it, and
        // where that FROM list ends.
        let bytes = text.as_bytes();
        // (`((…).n - 1)`: the parentheses of an expression do not end it.)
        let mut depth = expression_parens(&text, outer_open);
        let mut i = outer_close + 3;
        let mut from_at = None;
        let mut list_end = text.len();
        while i < bytes.len() {
            if let Some(q) = skip_quoted(bytes, i) {
                i = q.max(i + 1);
                continue;
            }
            match bytes[i] {
                b'(' => depth += 1,
                b')' => {
                    if depth == 0 {
                        list_end = i;
                        break;
                    }
                    depth -= 1;
                }
                _ if depth == 0 && (i == 0 || !is_identifier_byte(bytes[i - 1])) => {
                    let word_end = i + text[i..].find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(text.len() - i);
                    let word = &text[i..word_end];
                    if from_at.is_none() && word.eq_ignore_ascii_case("FROM") {
                        from_at = Some(word_end);
                    } else if ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FOR"]
                        .iter()
                        .any(|k| word.eq_ignore_ascii_case(k))
                        // (`unnest(a) AS order`, a label.)
                        && !(from_at.is_none() && lower[..i].trim_end().ends_with(" as"))
                    {
                        list_end = i;
                        break;
                    }
                    if word_end > i {
                        i = word_end;
                        continue;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        // `SELECT unnest(ARRAY[1, 2]) AS a, unnest(ARRAY[3]) AS b`: over one
        // row. One alone is read as a FROM item (`table_functions`).
        let Some(from_at) = from_at else {
            if !several && !positions {
                return None;
            }
            let end = text[..list_end].trim_end().trim_end_matches(';').len();
            text.insert_str(end, " FROM (SELECT 1 AS __one) AS __eo ");
            continue;
        };
        // One series for all the arrays of a SELECT, whose elements stand
        // side by side, NULL past the end of the shorter ones.
        let known = expansion_in(&text, from_at, list_end);
        let alias = known.as_ref().map(|(alias, _)| alias.clone()).unwrap_or_else(|| {
            counter += 1;
            format!("__ea{counter}")
        });
        // The position column is `__ean`, a name no table has: as `n`, an
        // `n` of the statement's own tables was ambiguous (`SELECT n,
        // unnest(a) FROM t`). A bare `.n` item keeps its name `n`.
        let after = text[outer_close + 3..].trim_start();
        let next = after.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '"')).next().unwrap_or("");
        // An operator after it: part of an expression.
        let named = next.eq_ignore_ascii_case("AS")
            || (!next.is_empty() && !next.eq_ignore_ascii_case("FROM"))
            || after.starts_with(['+', '-', '*', '/', '%', '<', '>', '=', ':', ')']);
        let replacement = match (field, named) {
            ("n", _) if several => format!(
                "(CASE WHEN {alias}.__ean <= array_length({array}, 1) THEN {alias}.__ean END){}",
                if named { "" } else { " AS n" }
            ),
            ("n", true) => format!("{alias}.__ean"),
            ("n", false) => format!("{alias}.__ean AS n"),
            // Counted through every dimension, wherever each starts.
            _ => format!("({array})[{alias}.__ean + {}]", crate::core::rql::pg_functions::COUNTED),
        };
        let length = if field == "n" { format!("array_length({array}, 1)") } else { format!("cardinality({array})") };
        let (from_list, join) = match known {
            // The same array again (`.x` beside `.n`): its series as it is.
            Some((_, bound)) if text[bound.clone()].contains(&length) => (text[outer_close + 3..list_end].to_string(), " ".to_string()),
            Some((_, bound)) => (
                format!(
                    "{}greatest({}, {length}){}",
                    &text[outer_close + 3..bound.start],
                    &text[bound.clone()],
                    &text[bound.end..list_end]
                ),
                " ".to_string(),
            ),
            None => (
                text[outer_close + 3..list_end].to_string(),
                format!(" CROSS JOIN LATERAL generate_series(1, {length}) AS {alias}(__ean) "),
            ),
        };
        text = format!("{}{}{}{}{}", &text[..outer_open], replacement, from_list.trim_end(), join, &text[list_end..]);
    }
    Some(text)
}

/// How many parentheses open around `at` inside the `SELECT` it is in: those
/// of an expression, not the one a subquery stands in.
fn expression_parens(sql: &str, at: usize) -> i32 {
    let bytes = sql.as_bytes();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < at {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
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
    let is_query = |open: usize| {
        let inner = sql[open + 1..].trim_start();
        starts_with_keyword(inner, "SELECT") || starts_with_keyword(inner, "WITH")
    };
    open.iter().rev().take_while(|open| !is_query(**open)).count() as i32
}

/// Whether `sql` expands two different arrays.
fn several_expanded(sql: &str) -> bool {
    const CALL: &str = "_pg_expandarray(";
    let lower = sql.to_ascii_lowercase();
    let mut arrays = lower.match_indices(CALL).filter_map(|(at, _)| {
        let open = at + CALL.len() - 1;
        Some(sql[open + 1..matching_close(sql, open)?].trim())
    });
    let first = arrays.next();
    arrays.any(|array| Some(array) != first)
}

/// The series [`expand_array_calls`] has put in the FROM list `from..end`,
/// not in one of a subquery there: its alias, and where its last value is.
fn expansion_in(sql: &str, from: usize, end: usize) -> Option<(String, std::ops::Range<usize>)> {
    const JOIN: &str = " CROSS JOIN LATERAL generate_series(1, ";
    sql[from..end].match_indices(JOIN).find_map(|(at, _)| {
        let start = from + at + JOIN.len();
        let close = matching_close(sql, from + at + " CROSS JOIN LATERAL generate_series".len())?;
        let alias = sql.get(close + 1..end)?.strip_prefix(" AS __ea")?;
        let digits = alias.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || !alias[digits..].starts_with("(__ean)") {
            return None;
        }
        // Outside every parenthesis of the list.
        let bytes = sql.as_bytes();
        let (mut i, mut depth) = (from, 0i32);
        while i < from + at {
            if let Some(q) = skip_quoted(bytes, i) {
                i = q.max(i + 1);
                continue;
            }
            match bytes[i] {
                b'(' => depth += 1,
                b')' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        (depth == 0).then(|| (format!("__ea{}", &alias[..digits]), start..close))
    })
}

/// `information_schema._pg_expandarray(a) AS k`, the whole record as a
/// select item, read outside as `(q.k).x` and `(q.k).n` (pgjdbc 42.7's
/// getPrimaryKeys: `… AS KEYS … WHERE result.A_ATTNUM = (result.KEYS).x`,
/// which Debezium asks for every table): the item becomes its two fields,
/// `(…).x AS k__x, (…).n AS k__n`, for [`expand_array_calls`] to expand, and
/// each `(q.k).x` reads `q.k__x`. `None` when there is no such item.
fn expand_array_composites(sql: &str) -> Option<String> {
    let mut text = sql.to_string();
    let mut changed = false;
    let mut names: Vec<String> = Vec::new();
    let mut from = 0;
    for _ in 0..8 {
        let lower = text.to_ascii_lowercase();
        let Some(rel) = lower[from..].find("_pg_expandarray") else { break };
        let name_at = from + rel;
        let call_open = name_at + "_pg_expandarray".len();
        from = call_open;
        if text.as_bytes().get(call_open) != Some(&b'(') {
            continue;
        }
        let start = if lower[..name_at].ends_with("information_schema.") { name_at - "information_schema.".len() } else { name_at };
        // Already a field read: `(…_pg_expandarray(a)).n`.
        if lower[..start].trim_end().ends_with('(') {
            continue;
        }
        let Some(call_close) = matching_close(&text, call_open) else { break };
        let after = &text[call_close + 1..];
        let trimmed = after.trim_start();
        let Some(rest) = trimmed.strip_prefix("AS ").or_else(|| trimmed.strip_prefix("as ")).or_else(|| trimmed.strip_prefix("As ")) else {
            continue;
        };
        let rest = rest.trim_start();
        let alias_len = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(rest.len());
        if alias_len == 0 {
            continue;
        }
        let alias = &rest[..alias_len];
        let alias_end = call_close + 1 + (after.len() - rest.len()) + alias_len;
        let call = &text[start..=call_close];
        let replaced = format!("({call}).x AS {alias}__x, ({call}).n AS {alias}__n");
        names.push(alias.to_ascii_lowercase());
        from = start + replaced.len();
        text = format!("{}{}{}", &text[..start], replaced, &text[alias_end..]);
        changed = true;
    }
    if !changed {
        return None;
    }
    // `(q.k).x`, `(k).n`: the field columns.
    for name in &names {
        for field in ["x", "n"] {
            loop {
                crate::core::cancel::text_read(text.len());
                let lower = text.to_ascii_lowercase();
                let Some(at) = find_field_read(&lower, name, field) else { break };
                let (open, close) = at;
                let inner = text[open + 1..close].trim().to_string();
                text = format!("{}{}__{}{}", &text[..open], inner, field, &text[close + 3..]);
            }
        }
    }
    Some(text)
}

/// Where `(…k).f` is in `lower`: its parentheses, for a `k` that is a whole
/// name, alone or qualified.
fn find_field_read(lower: &str, name: &str, field: &str) -> Option<(usize, usize)> {
    let needle = format!("{name}).{field}");
    let mut from = 0;
    while let Some(rel) = lower[from..].find(&needle) {
        let at = from + rel;
        from = at + 1;
        let close = at + name.len();
        let after_field = close + 2 + field.len();
        if lower.as_bytes().get(after_field).is_some_and(|b| is_identifier_byte(*b)) {
            continue;
        }
        if at > 0 && is_identifier_byte(lower.as_bytes()[at - 1]) {
            continue;
        }
        let before = &lower[..at];
        let open = before.rfind('(')?;
        let qualifier = &before[open + 1..];
        if !qualifier.trim().is_empty() && !qualifier.trim().ends_with('.') {
            continue;
        }
        if !qualifier.trim().trim_end_matches('.').bytes().all(is_identifier_byte) {
            continue;
        }
        return Some((open, close));
    }
    None
}

/// A cast to `regclass` or `regtype` of a computed operand — a parenthesised
/// expression or a call (`('"' || schema || '"."' || name || '"')::regclass`,
/// TypeORM's loadTables) — as `rdb_regclass(…)` / `rdb_regtype(…)`: the
/// relation's oid, the type's printed name. A literal's and a column's cast
/// are the catalogue rewrite's (`catalog_views::rewrite_reg_casts`). It was
/// "cast to 'regclass' is not supported yet". `None` when there is none.
pub(crate) fn computed_reg_casts(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"::reg") && !contains_ignore_ascii_case(sql, b"::\"reg") {
        return None;
    }
    // `('t')::regclass`, as a function's argument is written, is no computed one.
    let plain = crate::core::rql::reg_casts::plain_constants(sql);
    let mut changed = plain.is_some();
    let mut text = plain.unwrap_or_else(|| sql.to_string());
    for _ in 0..16 {
        let lower = text.to_ascii_lowercase();
        let bytes = text.as_bytes();
        // The first `)::regclass` / `)::"regtype"` outside quotes.
        let mut found = None;
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if let Some(q) = skip_quoted(bytes, i) {
                    i = q.max(i + 1);
                    continue;
                }
            }
            if bytes[i] == b')' && lower[i + 1..].starts_with("::") {
                let rest = &lower[i + 3..];
                let target = ["regclass", "\"regclass\"", "regtype", "\"regtype\""].into_iter().find(|t| {
                    rest.starts_with(t) && !rest[t.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
                });
                if let Some(t) = target {
                    found = Some((i, t));
                    break;
                }
            }
            i += 1;
        }
        let Some((close, target)) = found else { break };
        // Back to the matching `(`, and a function name before it.
        let mut depth = 0i32;
        let mut open = None;
        for k in (0..=close).rev() {
            match bytes[k] {
                b')' => depth += 1,
                b'(' => {
                    depth -= 1;
                    if depth == 0 {
                        open = Some(k);
                        break;
                    }
                }
                _ => {}
            }
        }
        let open = open?;
        let mut start = open;
        while start > 0 && (bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_' || bytes[start - 1] == b'.') {
            start -= 1;
        }
        let function = if target.contains("regclass") { "rdb_regclass" } else { "rdb_regtype" };
        let operand = &text[start..=close];
        // A regtype of a number (an oid: `(t - 2)::regtype`) is the
        // catalogue rewrite's (`reg_casts`), shown by name and sorted by oid;
        // only a type name built as text (`'"' || s || …`) comes here.
        if function == "rdb_regtype" && !operand.contains('\'') && !operand.contains("||") {
            // Past this cast, to the next one: marked so the scan moves on.
            let marked = format!("{}{}\u{1}{}", &text[..close + 1], "", &text[close + 1..]);
            text = marked;
            continue;
        }
        let end = close + 3 + target.len();
        // Where the row shows it, or a text is made of it, it is the name.
        // (The keys of a grouped query are written as its items are.)
        let rest = text[end..].trim_start();
        let as_text = rest
            .strip_prefix("::")
            .map(str::trim_start)
            .and_then(|ty| ["text", "varchar", "name"].into_iter().find(|w| starts_with_keyword(ty, w)).map(|w| text.len() - ty.len() + w.len()));
        let shown = (as_text.is_some()
            || rest.starts_with("||")
            || text[..start].trim_end().ends_with("||")
            || crate::core::rql::reg_casts::put_out(&text, start, end))
            && !contains_ignore_ascii_case(&text, b"group by");
        let replacement = match function {
            "rdb_regclass" if shown => format!("__regclass_name(rdb_regclass({operand}, true))"),
            _ => format!("{function}({operand})"),
        };
        // It keeps the name PostgreSQL gives the item.
        let item_end = as_text.unwrap_or(end);
        let label = match whole_select_item(&text, start, item_end) {
            true => format!(" AS {}", crate::core::rql::views::quote_ident(&crate::core::rql::distinct_on::figure_name(&text[start..item_end]))),
            false => String::new(),
        };
        text = format!("{}{}{}{label}{}", &text[..start], replacement, &text[end..item_end], &text[item_end..]);
        changed = true;
    }
    let text = text.replace('\u{1}', "");
    changed.then_some(text)
}

/// `COLLATE rdb_binary` (the SQL Server and MySQL front ends' explicit
/// by-the-bytes collation, `collation::BINARY_NAME`) taken out where it is
/// no comparison's: a select list, `GROUP BY` and `ORDER BY`, as those
/// collations always were there. A condition keeps it for `collate_rewrite`.
/// `None` when nothing changed.
pub(crate) fn binary_collations_outside_conditions(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let marker = crate::core::rql::collation::BINARY_NAME;
    if !contains_ignore_ascii_case(sql, marker.as_bytes()) {
        return None;
    }
    // The spans where it goes: the select list, and from GROUP BY / ORDER BY
    // to the end of their clause (the statement's top level only).
    let mut spans: Vec<(usize, usize)> = Vec::new();
    if let Some(select) = find_keyword(sql, "SELECT", 0) {
        let from = find_keyword(sql, "FROM", select).unwrap_or(sql.len());
        spans.push((select, from));
    }
    for clause in ["GROUP BY", "ORDER BY"] {
        if let Some(at) = find_keyword(sql, clause, 0) {
            let end = ["HAVING", "ORDER BY", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"]
                .iter()
                .filter_map(|k| find_keyword(sql, k, at + clause.len()))
                .min()
                .unwrap_or(sql.len());
            spans.push((at, end));
        }
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let word = sql.get(i..i + 7).is_some_and(|w| w.eq_ignore_ascii_case("COLLATE"))
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'));
        if word {
            let rest = &sql[i + 7..];
            let lead = rest.len() - rest.trim_start().len();
            let name_at = i + 7 + lead;
            let end = name_at + marker.len();
            if sql.get(name_at..end).is_some_and(|n| n.eq_ignore_ascii_case(marker))
                && !bytes.get(end).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                && spans.iter().any(|&(a, b)| i >= a && i < b)
            {
                out.push_str(&sql[copied..i]);
                copied = end;
                i = end;
                continue;
            }
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// A row-locking clause (`FOR [NO KEY] UPDATE | SHARE [OF …] [SKIP LOCKED |
/// NOWAIT]`) inside a subquery, taken out: n8n's scheduler guards a job with
/// `EXISTS (SELECT 1 FROM scheduled_job guard WHERE … FOR NO KEY UPDATE OF
/// guard SKIP LOCKED)`, which the engine answers as an aggregate ("FOR NO
/// KEY UPDATE is not allowed with aggregate functions"). The statement's
/// own locking clause is kept; the job's change is still seen through its
/// `xmin` (`row_version`) and the UPDATE the statement makes of it. `None`
/// when there is none.
pub(crate) fn subquery_lock_clauses(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b" FOR ") {
        return None;
    }
    let bytes = sql.as_bytes();
    let word_at = |at: usize, w: &str| {
        sql.get(at..at + w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w))
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_'))
            && !bytes.get(at + w.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    let skip_ws = |mut at: usize| {
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        at
    };
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0usize;
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {}
        }
        if depth > 0 && word_at(i, "FOR") {
            let mut j = skip_ws(i + 3);
            if word_at(j, "NO") {
                j = skip_ws(j + 2);
                if !word_at(j, "KEY") {
                    i += 1;
                    continue;
                }
                j = skip_ws(j + 3);
            } else if word_at(j, "KEY") {
                j = skip_ws(j + 3);
            }
            if !(word_at(j, "UPDATE") || word_at(j, "SHARE")) {
                i += 1;
                continue;
            }
            j += 6.min(bytes.len() - j);
            // `OF a, b`, `SKIP LOCKED`, `NOWAIT`: to the closing parenthesis.
            let mut k = j;
            let mut d = 0i32;
            while k < bytes.len() {
                match bytes[k] {
                    b'(' => d += 1,
                    b')' if d == 0 => break,
                    b')' => d -= 1,
                    _ => {}
                }
                k += 1;
            }
            let tail = sql[j..k].trim().to_ascii_uppercase();
            let plain = tail.is_empty()
                || tail.split(|c: char| c.is_whitespace() || c == ',').filter(|w| !w.is_empty()).all(|w| {
                    matches!(w, "OF" | "SKIP" | "LOCKED" | "NOWAIT") || w.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"' || c == '.')
                });
            if plain {
                out.push_str(&sql[copied..i]);
                copied = k;
                i = k;
                continue;
            }
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// What an `INSERT`'s `RETURNING` reads for `xmax` (`upsert_xmax`): zero, for
/// a row the insert wrote. `apply_conflict_update` makes it the
/// transaction's id for a row an `ON CONFLICT … DO UPDATE` updated.
pub(crate) const INSERTED_XMAX: &str = "CAST('0' AS bigint)";

/// `xmax` in an `INSERT`'s `RETURNING` (`RETURNING (xmax = 0) AS inserted`,
/// the upsert idiom n8n, Hasura and Prisma use to tell an inserted row from
/// an updated one) as [`INSERTED_XMAX`]; the engine keeps no system column of
/// that name ("RETURNING column '(xmax = 0) AS inserted' not found"). In a
/// data-modifying CTE too. `None` when there is none.
pub(crate) fn upsert_xmax(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"xmax") || !contains_ignore_ascii_case(sql, b"RETURNING") {
        return None;
    }
    let bytes = sql.as_bytes();
    // Each whole word `kw` outside quotes, at any depth (a CTE's body is
    // inside parentheses, where `find_keyword` does not look).
    let words = |kw: &str| -> Vec<usize> {
        let mut found = Vec::new();
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\'' || bytes[i] == b'"' {
                i = skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
                continue;
            }
            let boundary = |c: Option<&u8>| !c.is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_');
            if sql.get(i..i + kw.len()).is_some_and(|w| w.eq_ignore_ascii_case(kw))
                && (i == 0 || boundary(bytes.get(i - 1)))
                && boundary(bytes.get(i + kw.len()))
            {
                found.push(i);
                i += kw.len();
                continue;
            }
            i += 1;
        }
        found
    };
    // `DO UPDATE` (the conflict's action) and `FOR UPDATE` start no statement.
    let starts = |kw: &str| -> Vec<usize> {
        let mut found = words(kw);
        found.retain(|&p| {
            let before = sql[..p].trim_end().as_bytes();
            let ends = |w: &[u8]| before.len() >= w.len() && before[before.len() - w.len()..].eq_ignore_ascii_case(w);
            !(ends(b"DO") || ends(b"FOR"))
        });
        found
    };
    let (inserts, updates, deletes) = (starts("INSERT"), starts("UPDATE"), starts("DELETE"));
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0usize;
    for ret in words("RETURNING") {
        let from = ret + "RETURNING".len();
        // The statement it ends: the nearest INSERT / UPDATE / DELETE before
        // it.
        let last = |at: &[usize]| at.partition_point(|&p| p < ret).checked_sub(1).map(|k| at[k]);
        let insert = last(&inserts);
        let other = last(&updates).max(last(&deletes));
        if insert.is_none() || other.is_some_and(|o| o > insert.unwrap()) {
            continue;
        }
        // To the end of the RETURNING list: the parenthesis closing its CTE,
        // or the statement's end.
        let mut depth = 0i32;
        let mut end = bytes.len();
        let mut i = from;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' => {
                    i = skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
                    continue;
                }
                b'(' => depth += 1,
                b')' => {
                    if depth == 0 {
                        end = i;
                        break;
                    }
                    depth -= 1;
                }
                b';' if depth == 0 => {
                    end = i;
                    break;
                }
                _ => {}
            }
            i += 1;
        }
        crate::core::cancel::text_read(end - from);
        // Not again over what the RETURNING before this one wrote.
        let mut i = from.max(copied);
        while i < end {
            if bytes[i] == b'\'' {
                i = skip_quoted(bytes, i).unwrap_or(end).max(i + 1);
                continue;
            }
            let quoted = bytes[i..end].starts_with(b"\"xmax\"");
            let word = sql.get(i..i + 4).is_some_and(|w| w.eq_ignore_ascii_case("xmax"))
                && !bytes.get(i + 4).is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_' || c == b'"');
            let starts = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'"');
            if starts && (quoted || word) {
                // A qualifier before it (`t.xmax`) goes with it.
                let mut s = i;
                if s > 0 && bytes[s - 1] == b'.' {
                    let mut q = s - 1;
                    if q > 0 && bytes[q - 1] == b'"' {
                        q -= 1;
                        while q > 0 && bytes[q - 1] != b'"' {
                            q -= 1;
                        }
                        q = q.saturating_sub(1);
                    } else {
                        while q > 0 && (bytes[q - 1].is_ascii_alphanumeric() || bytes[q - 1] == b'_') {
                            q -= 1;
                        }
                    }
                    s = q.max(copied);
                }
                out.push_str(&sql[copied..s]);
                out.push_str(INSERTED_XMAX);
                i += if quoted { 6 } else { 4 };
                copied = i;
                continue;
            }
            i += 1;
        }
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

#[cfg(test)]
mod upsert_xmax_tests {
    use super::{upsert_xmax as x, INSERTED_XMAX as Z};

    #[test]
    fn an_inserts_returning_reads_xmax_as_zero() {
        assert_eq!(
            x("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET n = 1 RETURNING id, (xmax = 0) AS inserted").as_deref(),
            Some(format!("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET n = 1 RETURNING id, ({Z} = 0) AS inserted").as_str())
        );
        assert_eq!(
            x(r#"WITH b AS (DELETE FROM s RETURNING *), u AS (INSERT INTO t SELECT * FROM b ON CONFLICT (id) DO UPDATE SET n = 1 RETURNING "id", ("xmax" = 0) AS inserted) SELECT * FROM u"#).as_deref(),
            Some(format!(r#"WITH b AS (DELETE FROM s RETURNING *), u AS (INSERT INTO t SELECT * FROM b ON CONFLICT (id) DO UPDATE SET n = 1 RETURNING "id", ({Z} = 0) AS inserted) SELECT * FROM u"#).as_str())
        );
        assert_eq!(x("UPDATE t SET n = 1 RETURNING xmax"), None);
        assert_eq!(x("SELECT xmax_total FROM t"), None);
        assert_eq!(x("INSERT INTO t VALUES ('xmax') RETURNING id"), None);
        assert_eq!(
            x("WITH a AS (INSERT INTO t VALUES (1) RETURNING xmax), b AS (UPDATE t SET n = 1 RETURNING xmax) INSERT INTO t VALUES (2) ON CONFLICT (id) do update SET n = 1 RETURNING xmax"),
            Some(format!("WITH a AS (INSERT INTO t VALUES (1) RETURNING {Z}), b AS (UPDATE t SET n = 1 RETURNING xmax) INSERT INTO t VALUES (2) ON CONFLICT (id) do update SET n = 1 RETURNING {Z}"))
        );
        // No statement, but a client may send it.
        assert_eq!(x("insert returning insert returning é, xmax"), Some(format!("insert returning insert returning é, {Z}")));
    }
}

/// Whether `sql` is an `ALTER TABLE` with more than one action (a comma at
/// its top level): one statement that must apply all of them or none.
pub(crate) fn is_multi_action_alter(sql: &str) -> bool {
    let plain = plain_schema_change(sql);
    let t = plain.as_deref().unwrap_or(sql).trim_start();
    t.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ALTER"))
        && t[5..].trim_start().get(..5).is_some_and(|w| w.eq_ignore_ascii_case("TABLE"))
        && crate::core::rql::join::split_top_level_commas(t).len() > 1
}

/// `UPDATE t SET … FROM a m [INNER] JOIN b u ON c WHERE w` (and DELETE's
/// `USING`) as `… FROM a m, b u WHERE (c) AND (w)`: for inner joins the
/// same rows, in the comma form the engine's UPDATE … FROM reads. It was
/// "missing FROM-clause entry for table u" (n8n migration 276). Any other
/// join kind, a derived table or a LATERAL is left as written. `None` when
/// nothing changed.
pub(crate) fn write_from_inner_joins(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let t = sql.trim_start();
    let (is_update, is_delete) = (
        t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("UPDATE")),
        t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("DELETE")),
    );
    if !(is_update || is_delete) || find_keyword(sql, "JOIN", 0).is_none() {
        return None;
    }
    let from_at = if is_update { find_keyword(sql, "FROM", 0)? } else { find_keyword(sql, "USING", 0)? };
    let list_start = from_at + if is_update { 4 } else { 5 };
    let list_end = ["WHERE", "RETURNING"].iter().filter_map(|k| find_keyword(sql, k, list_start)).min().unwrap_or(sql.len());
    let list = &sql[list_start..list_end];
    if ["LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "LATERAL", "USING", "OUTER"].iter().any(|k| find_keyword(list, k, 0).is_some())
        || list.contains('(') && find_keyword(list, "SELECT", 0).is_some()
    {
        return None;
    }
    // Split at each JOIN: the first item, then `item ON condition` pieces.
    let mut items: Vec<String> = Vec::new();
    let mut conditions: Vec<String> = Vec::new();
    let mut rest = list;
    let first_join = find_keyword(rest, "JOIN", 0)?;
    let head = rest[..first_join].trim();
    let head = head.strip_suffix("INNER").or_else(|| head.strip_suffix("inner")).unwrap_or(head).trim();
    items.push(head.to_string());
    rest = &rest[first_join + 4..];
    loop {
        let next = find_keyword(rest, "JOIN", 0);
        let piece = &rest[..next.unwrap_or(rest.len())];
        let piece = piece.trim();
        let piece = piece.strip_suffix("INNER").or_else(|| piece.strip_suffix("inner")).unwrap_or(piece).trim();
        let on = find_keyword(piece, "ON", 0)?;
        items.push(piece[..on].trim().to_string());
        conditions.push(format!("({})", piece[on + 2..].trim()));
        match next {
            Some(n) => rest = &rest[n + 4..],
            None => break,
        }
    }
    let tail = &sql[list_end..];
    let where_at = find_keyword(tail, "WHERE", 0);
    let joined = conditions.join(" AND ");
    let new_tail = match where_at {
        Some(w) => {
            let after = &tail[w + 5..];
            let end = find_keyword(after, "RETURNING", 0).unwrap_or(after.len());
            format!("{}WHERE {joined} AND ({}){}{}", &tail[..w], after[..end].trim(), if end < after.len() { " " } else { "" }, &after[end..])
        }
        None => format!(" WHERE {joined} {}", tail.trim_start()),
    };
    Some(format!("{} {} {}", &sql[..list_start], items.join(", "), new_tail.trim_start()).trim_end().to_string())
}

/// An ORDER BY term naming a select item that is a constant — by its alias
/// or its position (`'keycloak' AS TABLE_CATALOG … ORDER BY TABLE_CATALOG,
/// TABLE_SCHEM`, mssql-jdbc's getSchemas) — sorts nothing, and is dropped.
/// It was "ORDER BY 'table_catalog' cannot be sorted here". The outermost
/// SELECT only, without UNION. `None` when nothing changed.
pub(crate) fn constant_order_terms(sql: &str) -> Option<String> {
    use crate::core::rql::join::{find_keyword, split_top_level_commas};
    let t = sql.trim_start();
    if !t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| find_keyword(sql, k, 0).is_some()) {
        return None;
    }
    let order_at = find_keyword(sql, "ORDER", 0)?;
    let by_at = find_keyword(sql, "BY", order_at)?;
    let terms_start = by_at + 2;
    let terms_end = ["LIMIT", "OFFSET", "FETCH", "FOR"].iter().filter_map(|k| find_keyword(sql, k, terms_start)).min().unwrap_or(sql.len());
    let list_start = sql.len() - t.len() + 6;
    let list_end = find_keyword(sql, "FROM", list_start).unwrap_or(order_at);
    let items = split_top_level_commas(&sql[list_start..list_end]);
    let constant = |e: &str| {
        let e = e.trim();
        let string = e.starts_with('\'') && e.ends_with('\'') && e.len() >= 2 && !e[1..e.len() - 1].replace("''", "").contains('\'');
        let number = !e.is_empty() && e.chars().all(|c| c.is_ascii_digit() || c == '.' || c == '-');
        string || number || e.eq_ignore_ascii_case("NULL")
    };
    // Each item's alias and whether its expression is a constant.
    let described: Vec<(Option<String>, bool)> = items
        .iter()
        .map(|item| {
            let item = item.trim();
            match find_keyword(item, "AS", 0) {
                Some(at) => (Some(item[at + 2..].trim().trim_matches('"').to_ascii_lowercase()), constant(&item[..at])),
                None => (None, constant(item)),
            }
        })
        .collect();
    if !described.iter().any(|(_, c)| *c) {
        return None;
    }
    let mut aliases: HashMap<&str, bool> = HashMap::new();
    for (alias, constant) in &described {
        if let Some(alias) = alias {
            // The first of a name counts.
            aliases.entry(alias.as_str()).or_insert(*constant);
        }
    }
    let terms = split_top_level_commas(&sql[terms_start..terms_end]);
    let mut kept = Vec::new();
    let mut dropped = false;
    for term in &terms {
        let key = term.split_whitespace().next().unwrap_or("").trim_matches('"').to_ascii_lowercase();
        let by_position = key.parse::<usize>().ok().and_then(|n| n.checked_sub(1)).and_then(|k| described.get(k)).map(|(_, c)| *c);
        if by_position.or_else(|| aliases.get(key.as_str()).copied()).unwrap_or(false) {
            dropped = true;
            continue;
        }
        // A position past a dropped one still names the same item.
        kept.push(term.trim().to_string());
    }
    if !dropped {
        return None;
    }
    let tail = &sql[terms_end..];
    Some(if kept.is_empty() {
        format!("{}{}", sql[..order_at].trim_end(), if tail.is_empty() { String::new() } else { format!(" {}", tail.trim_start()) })
    } else {
        format!("{}{} {}", &sql[..terms_start], format!(" {}", kept.join(", ")), tail.trim_start()).trim_end().to_string()
    })
}

/// A select item's alias written without `AS` after an expression that ends
/// in `)`, `]`, a number or a string (`v + 1 n`, `v > 0 applied`, `count(*)
/// total`), as `… AS n`: PostgreSQL's bare label. Read as part of the
/// expression it was "Column 'v + 1 n' not found". Only the outermost
/// SELECT's list, and never a reserved word (`… END`, `… IS NULL`). `None`
/// when nothing changed.
pub(crate) fn bare_select_aliases(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let t = sql.trim_start();
    if !t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let lead = sql.len() - t.len();
    let list_start = lead + 6;
    let list_end = find_keyword(sql, "FROM", list_start).unwrap_or_else(|| {
        ["WHERE", "GROUP", "ORDER", "LIMIT", "UNION", "INTO"]
            .iter()
            .filter_map(|k| find_keyword(sql, k, list_start))
            .min()
            .unwrap_or(sql.len())
    });
    let list = &sql[list_start..list_end];
    const RESERVED: &[&str] = &[
        "END", "NULL", "TRUE", "FALSE", "ASC", "DESC", "AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE", "BETWEEN",
        "THEN", "ELSE", "WHEN", "AS", "FROM", "DISTINCT", "ALL", "UNKNOWN", "COLLATE", "ESCAPE", "OVER", "FILTER",
        "WITHIN", "ZONE", "DAY", "HOUR", "MINUTE", "SECOND", "MONTH", "YEAR", "INTO", "ROWS", "ONLY", "SIMILAR",
        "ISNULL", "NOTNULL", "SYMMETRIC", "PRECEDING", "FOLLOWING", "ROW", "CURRENT", "UNBOUNDED",
    ];
    let mut changed = false;
    let mut out_items = Vec::new();
    for (k, item) in crate::core::rql::join::split_top_level_commas(list).into_iter().enumerate() {
        let trimmed = item.trim_end();
        // `DISTINCT ON (a, b) a`: the first item's `DISTINCT ON (…)` is the
        // clause's, not an expression with an alias.
        if k == 0 && trimmed.trim_start().get(..8).is_some_and(|w| w.eq_ignore_ascii_case("DISTINCT")) {
            out_items.push(item.to_string());
            continue;
        }
        // The last word, by characters: an identifier may hold non-ASCII
        // letters (`naïve`), and a byte offset inside one panicked.
        let word_start = trimmed
            .char_indices()
            .rev()
            .find(|(_, c)| !(c.is_alphanumeric() || *c == '_'))
            .map_or(0, |(p, c)| p + c.len_utf8());
        let word = &trimmed[word_start..];
        let before = trimmed[..word_start].trim_end();
        let plain = !word.is_empty()
            && word.starts_with(|c: char| c.is_alphabetic() || c == '_')
            && !RESERVED.iter().any(|r| word.eq_ignore_ascii_case(r));
        let gap = word_start > 0 && trimmed[..word_start].ends_with(|c: char| c.is_whitespace());
        let ends_expression = before.ends_with([')', ']', '\'']) || before.ends_with(|c: char| c.is_ascii_digit());
        // `1e5`, `x::int4`: a number's own letters, and not after `::`.
        let number_tail = before.ends_with(|c: char| c.is_ascii_digit()) && before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '.' || c == '_')).next().is_some_and(|w| w.chars().any(|c| c.is_ascii_alphabetic()));
        // `x::float8 d`: a type of one word ends the cast.
        let typed = || !["VARYING", "PRECISION"].iter().any(|w| word.eq_ignore_ascii_case(w)) && crate::core::rql::type_names::ends_in_a_cast(before);
        // `1 + at n`: a column of that name after an operator, which the
        // reader of the item takes for the word of `AT TIME ZONE`.
        let at_column = || {
            let name = before.bytes().rposition(|b| !(is_identifier_byte(b) || matches!(b, b'.' | b'"'))).map_or(0, |p| p + 1);
            before[name..].rsplit('.').next().is_some_and(|part| part.eq_ignore_ascii_case("at"))
                && before[..name].trim_end().ends_with(['+', '-', '*', '/', '%', '|', '=', '<', '>'])
        };
        if plain && gap && !before.is_empty() && (ends_expression && !number_tail || typed() || at_column()) {
            changed = true;
            out_items.push(format!("{} AS {}", before, word));
        } else {
            out_items.push(item.to_string());
        }
    }
    if !changed {
        return None;
    }
    Some(format!("{} {} {}", &sql[..list_start], out_items.iter().map(|i| i.trim()).collect::<Vec<_>>().join(", "), &sql[list_end..]).trim_end().to_string())
}

/// `unnest(a)` as a select-list item (a set-returning call there: one row
/// per element), as `(information_schema._pg_expandarray(a)).x`, which
/// [`expand_array_calls`] answers. In a FROM list it is a table function,
/// left alone. It was "function 'unnest' is not supported yet" (TypeORM's
/// reads of catalogue arrays). `generate_subscripts(a, 1)` there is the
/// position, counted from 0 for `pg_index`'s vectors (SQLAlchemy's reads of
/// an index's columns). `None` when there is none.
fn unnest_items(sql: &str) -> Option<String> {
    const SUBSCRIPTS: &str = "generate_subscripts";
    if !contains_ignore_ascii_case(sql, b"unnest") && !contains_ignore_ascii_case(sql, SUBSCRIPTS.as_bytes()) {
        return None;
    }
    let bytes = sql.as_bytes();
    let lower = sql.to_ascii_lowercase();
    // A whole item, the first of a `SELECT DISTINCT` too.
    let whole = |start: usize, end: usize| {
        let word = "distinct".len();
        let before = lower[..start].trim_end().as_bytes();
        let distinct = before.ends_with(b"distinct") && before.len() > word && !is_identifier_byte(before[before.len() - word - 1]);
        whole_select_item(sql, if distinct { before.len() - word } else { start }, end)
    };
    // For each depth, the last of SELECT / FROM seen at it.
    let mut last: Vec<Option<bool>> = vec![None];
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0usize;
    let mut i = 0usize;
    let mut changed = false;
    while i < bytes.len() {
        if let Some(q) = skip_quoted(bytes, i) {
            i = q.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => {
                last.push(None);
                i += 1;
                continue;
            }
            b')' => {
                if last.len() > 1 {
                    last.pop();
                }
                i += 1;
                continue;
            }
            _ => {}
        }
        if bytes[i].is_ascii_alphabetic() && (i == 0 || !is_identifier_byte(bytes[i - 1]) && bytes[i - 1] != b'.') {
            let end = i + lower[i..].find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(lower.len() - i);
            let word = &lower[i..end];
            match word {
                "select" => *last.last_mut().expect("depth") = Some(true),
                "from" => *last.last_mut().expect("depth") = Some(false),
                // `UNNEST ("con1"."conkey")`, as TypeORM spaces it, too.
                "unnest" if last.last().copied().flatten() == Some(true)
                    && bytes.get(end + sql[end..].len() - sql[end..].trim_start().len()) == Some(&b'(') =>
                {
                    let open = end + sql[end..].len() - sql[end..].trim_start().len();
                    let close = matching_close(sql, open)?;
                    out.push_str(&sql[copied..i]);
                    out.push_str(&format!("(information_schema._pg_expandarray({})).x", &sql[open + 1..close]));
                    // Its casts keep the name (`unnest(a)::text`).
                    let item = casts_after(bytes, close + 1);
                    out.push_str(&sql[close + 1..item]);
                    if whole(i, item) {
                        out.push_str(" AS unnest");
                    }
                    copied = item;
                    changed = true;
                    i = item;
                    continue;
                }
                SUBSCRIPTS if last.last().copied().flatten() == Some(true) && bytes.get(end) == Some(&b'(') => {
                    let close = matching_close(sql, end)?;
                    let args = split_top_level(&sql[end + 1..close], b',');
                    // The dimension: these arrays have one.
                    if let [array, dimension] = args.as_slice()
                        && dimension.trim() == "1"
                    {
                        let array = array.trim();
                        let column = array.rsplit('.').next().unwrap_or(array).trim_matches('"');
                        let vector = ["indkey", "indclass", "indoption", "indcollation"].iter().any(|v| column.eq_ignore_ascii_case(v));
                        out.push_str(&sql[copied..i]);
                        let n = format!("(information_schema._pg_expandarray({array})).n");
                        out.push_str(&if vector {
                            format!("({n} - 1)")
                        } else if contains_ignore_ascii_case(sql, b"unnest") {
                            // (More elements than subscripts of the first
                            // dimension, where it is not the only one.)
                            format!("(CASE WHEN {n} <= array_length({array}, 1) THEN {n} + coalesce(array_lower({array}, 1), 1) - 1 END)")
                        } else {
                            format!("({n} + coalesce(array_lower({array}, 1), 1) - 1)")
                        });
                        if whole(i, close + 1) {
                            out.push_str(" AS generate_subscripts");
                        }
                        copied = close + 1;
                        changed = true;
                    }
                    i = close + 1;
                    continue;
                }
                _ => {}
            }
            i = end;
            continue;
        }
        i += 1;
    }
    if !changed {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Where the casts written after a value that ends at `at` end, each to a
/// type of one word: `::text`, `::numeric(10,2)::int[]`.
fn casts_after(bytes: &[u8], at: usize) -> usize {
    let mut end = at;
    while bytes[end..].starts_with(b"::") {
        let name = end + 2 + bytes[end + 2..].iter().take_while(|b| is_identifier_byte(**b)).count();
        if name == end + 2 {
            break;
        }
        end = name;
        for (open, close) in [(b'(', b')'), (b'[', b']')] {
            let closed = |from: usize| bytes[from..].iter().position(|b| *b == close).map(|n| from + n + 1);
            if bytes.get(end) == Some(&open)
                && let Some(after) = closed(end)
            {
                end = after;
            }
        }
    }
    end
}

/// Whether `word` stands in `sql` as a whole name, outside strings and
/// comments, qualified or not.
fn names_word(sql: &str, word: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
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
        if bytes[start..i].eq_ignore_ascii_case(word.as_bytes()) {
            return true;
        }
    }
    false
}

/// `pg_index.indkey` and the other vectors selected as they are, printed as
/// PostgreSQL prints an `int2vector`: the numbers separated by spaces
/// (`3 12`), not an array (`{3,12}`). Doctrine splits the text on spaces to
/// find an index's columns; read as `{3,12}` every multi-column index
/// looked new, and `occ db:add-missing-indices` re-created them all. Only
/// an item of the outermost select list that is the column alone (it keeps
/// its name); anywhere else it stays an array, subscripted or under `ANY`.
pub(crate) fn vector_outputs(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    if !contains_ignore_ascii_case(sql, b"pg_index") {
        return None;
    }
    // `pg_index` itself, as a word, with its schema or without (SQLAlchemy
    // writes `pg_catalog.pg_index`): the engine's own reruns read its copy,
    // `__cat_pg_index_…`, and must see the array.
    if !names_word(sql, "pg_index") {
        return None;
    }
    const VECTORS: [&str; 4] = ["indkey", "indclass", "indoption", "indcollation"];
    let t = sql.trim_start();
    if !t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let list_start = sql.len() - t.len() + 6;
    let list_end = find_keyword(sql, "FROM", list_start)?;
    let mut changed = false;
    let items: Vec<String> = crate::core::rql::join::split_top_level_commas(&sql[list_start..list_end])
        .into_iter()
        .map(|item| {
            let trimmed = item.trim();
            let (expr, alias) = match find_keyword(trimmed, "AS", 0) {
                Some(at) => (trimmed[..at].trim(), Some(trimmed[at + 2..].trim())),
                None => (trimmed, None),
            };
            let column = expr.rsplit('.').next().unwrap_or(expr).trim_matches('"');
            let plain = expr.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '"');
            if plain && VECTORS.iter().any(|v| column.eq_ignore_ascii_case(v)) {
                changed = true;
                format!("array_to_string({expr}, ' ') AS {}", alias.unwrap_or(column))
            } else {
                trimmed.to_string()
            }
        })
        .collect();
    if !changed {
        return None;
    }
    Some(format!("{} {} {}", &sql[..list_start], items.join(", "), &sql[list_end..]))
}

/// `pg_index`'s `int2vector` and `oidvector` columns (`indkey`, `indclass`,
/// `indoption`, `indcollation`) subscripted from 0, as PostgreSQL's are:
/// `indkey[0]` is the first key column. Stored as arrays, which count from
/// 1, `indkey[0]` was NULL and Doctrine found no primary key column, with no
/// error. `indkey[i]` is read as `indkey[(i) + 1]`; a slice is left alone.
/// `None` when the statement has none.
pub(crate) fn vector_subscripts(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"pg_index") {
        return None;
    }
    const VECTORS: [&str; 4] = ["indkey", "indclass", "indoption", "indcollation"];
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut copied = 0usize;
    let mut i = 0usize;
    let mut changed = false;
    while i < bytes.len() {
        if let Some(q) = skip_quoted(bytes, i) {
            i = q.max(i + 1);
            continue;
        }
        if bytes[i].is_ascii_alphabetic() && (i == 0 || !is_identifier_byte(bytes[i - 1])) {
            let start = i;
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &sql[start..i];
            if VECTORS.iter().any(|v| word.eq_ignore_ascii_case(v)) && bytes.get(i) == Some(&b'[') {
                let open = i;
                let Some(close) = sql[open..].find(']').map(|p| open + p) else { return None };
                let index = &sql[open + 1..close];
                if !index.contains(':') && !index.contains('[') {
                    out.push_str(&sql[copied..open]);
                    out.push_str(&format!("[({}) + 1]", index.trim()));
                    copied = close + 1;
                    changed = true;
                }
                i = close + 1;
            }
            continue;
        }
        i += 1;
    }
    if !changed {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Two spellings read as the forms the engine knows, outside quoted text:
/// `DISTINCT(` as `DISTINCT (` — TypeORM writes `COUNT(DISTINCT("t"."id"))`,
/// where `DISTINCT` is the keyword and `("t"."id")` its operand; read as one
/// name or a call, it was "Column 'distinct(id)' not found" or "function
/// DISTINCT" — and `pg_stat_all_tables` as `pg_stat_user_tables`, which
/// holds the same rows here (there are no system tables to add). `None`
/// when neither occurs.
pub(crate) fn keyword_spellings(sql: &str) -> Option<String> {
    let has_distinct = contains_ignore_ascii_case(sql, b"distinct(");
    let has_stat = contains_ignore_ascii_case(sql, b"pg_stat_all_tables");
    if !has_distinct && !has_stat {
        return None;
    }
    let bytes = sql.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::with_capacity(sql.len() + 4);
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !word(bytes[i - 1]);
        if boundary && bytes.len() - i >= 9 && bytes[i..i + 9].eq_ignore_ascii_case(b"distinct(") {
            out.push_str(&sql[copied..i + 8]);
            out.push(' ');
            copied = i + 8;
            i += 8;
            continue;
        }
        if boundary
            && bytes.len() - i >= 18
            && bytes[i..i + 18].eq_ignore_ascii_case(b"pg_stat_all_tables")
            && bytes.get(i + 18).is_none_or(|&b| !word(b))
        {
            out.push_str(&sql[copied..i]);
            out.push_str("pg_stat_user_tables");
            copied = i + 18;
            i += 18;
            continue;
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}
/// What a space inside a quoted identifier is stored as. A name holding one,
/// `"Report Id"`, is kept under this spelling (`Report_0x20_Id`), which every
/// reader of a statement takes whole where it would have cut the name at the
/// space, and is shown with its space again ([`shown_spaces`]). Punctuation
/// is stored the same way ([`stored_identifiers`]).
pub(crate) const SPACE_IN_NAME: &str = "_0x20_";

/// `sql` with the spaces of its quoted identifiers as [`SPACE_IN_NAME`];
/// `None` when no quoted identifier holds one. Strings, dollar-quoted text
/// and comments are left as written.
pub(crate) fn spaced_identifiers(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    if !bytes.contains(&b'"') {
        return None;
    }
    // A setting's value is no name (`SET default_transaction_isolation =
    // "repeatable read"`): SET, RESET and SHOW are left as written.
    let first = sql.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    if ["SET", "RESET", "SHOW"].iter().any(|w| first.eq_ignore_ascii_case(w)) {
        return None;
    }
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            let end = quoted_end(bytes, i, b'"').max(i + 1).min(bytes.len());
            // Nor is a collation's (`COLLATE "en US"`): it is looked up as written.
            // By bytes: the text before may end in a letter outside ASCII,
            // and a string slice inside one panics.
            let before = sql[..i].trim_end().as_bytes();
            let collation = before.len() >= 7
                && before[before.len() - 7..].eq_ignore_ascii_case(b"COLLATE")
                && !before[..before.len() - 7].last().is_some_and(|b| is_identifier_byte(*b));
            if !collation && bytes[i..end].contains(&b' ') {
                let text = out.get_or_insert_with(|| String::with_capacity(sql.len() + 16));
                text.push_str(&sql[copied..i]);
                text.push_str(&sql[i..end].replace(' ', SPACE_IN_NAME));
                copied = end;
            }
            i = end;
            continue;
        }
        match skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            Some(end) => i = end.max(i + 1),
            None => i += 1,
        }
    }
    let mut text = out?;
    text.push_str(&sql[copied..]);
    Some(text)
}

/// Whether `b` is written as a stand-in inside a stored name: a space, and
/// every ASCII punctuation but `_`.
fn stood_in_for(b: u8) -> bool {
    b == b' ' || (b.is_ascii_punctuation() && b != b'_')
}

/// `name`, the text of a quoted identifier (its `""` one `"`), as the engine
/// stores it: each space, each punctuation and a digit it starts with as
/// `_0x..._`, the byte in hexadecimal ([`SPACE_IN_NAME`] is the space's).
/// The readers of a statement cut a name at such a byte: `"a-b" = 1` was a
/// column `a` ("unknown identifier '__null_a'"), and `"a""b"` was refused.
/// Borrowed when nothing in it is stood in for.
///
/// The name the engine gives an item with none, `?column?`, is left alone:
/// it is compared as that where it is read.
pub(crate) fn stored_identifier(name: &str) -> std::borrow::Cow<'_, str> {
    let bytes = name.as_bytes();
    let plain = !bytes.first().is_some_and(u8::is_ascii_digit) && !bytes.iter().any(|b| stood_in_for(*b));
    if plain || name.starts_with("?column?") {
        return std::borrow::Cow::Borrowed(name);
    }
    let mut out = String::with_capacity(name.len() + 24);
    for (i, c) in name.char_indices() {
        match u8::try_from(c) {
            Ok(b) if stood_in_for(b) || (i == 0 && b.is_ascii_digit()) => {
                out.push_str("_0x");
                out.push(char::from(b"0123456789abcdef"[usize::from(b >> 4)]));
                out.push(char::from(b"0123456789abcdef"[usize::from(b & 15)]));
                out.push('_');
            }
            _ => out.push(c),
        }
    }
    std::borrow::Cow::Owned(out)
}

/// The byte the stand-in at `bytes[i..]` is for, `None` when none starts
/// there. A stand-in is six bytes. A digit's stands only at the start of a
/// name: `t_0x31_` is a name of its own, never another spelling of `t1`.
fn stand_in_at(bytes: &[u8], i: usize) -> Option<u8> {
    let b = bytes.get(i..i + 6)?;
    if &b[..3] != b"_0x" || b[5] != b'_' {
        return None;
    }
    let digit = |d: u8| char::from(d).to_digit(16);
    let value = u8::try_from(digit(b[3])? * 16 + digit(b[4])?).ok()?;
    let starts = i == 0 || !is_identifier_byte(bytes[i - 1]);
    (stood_in_for(value) || (starts && value.is_ascii_digit())).then_some(value)
}

/// [`stored_identifier`] for every quoted name of `sql`, a bare name holding
/// a `$` included (`a$b` and `"a$b"` are one name). `None` when nothing
/// changes, as for nearly every statement.
///
/// `kept` answers whether a name, its spaces stood in for, is one the
/// database already holds as written: up to 1.2.9 only spaces were stood in
/// for, and what those releases stored is found under the name they gave it
/// (`Database::keeps_name`).
///
/// Left as written: a statement about none of the database's relations
/// (`SET`, `LISTEN`, `CREATE ROLE`, …), and in the others the name of a
/// role, a database, an extension, a collation, a cursor or a prepared
/// statement, which nothing cuts and which other statements look up as they
/// were written.
///
/// The other way round, a name given with its stand-ins (a front end's, or a
/// client's) that the database holds as written becomes that one: rights and
/// policies are found by the one name.
pub(crate) fn stored_identifiers(sql: &str, kept: &dyn Fn(&str) -> bool) -> Option<String> {
    stored_identifiers_of(sql, true, kept)
}

/// [`stored_identifiers`], of one statement or (`statement` false) of a
/// routine's body, which holds several and begins with a word of its own.
pub(crate) fn stored_identifiers_of(sql: &str, statement: bool, kept: &dyn Fn(&str) -> bool) -> Option<String> {
    let bytes = sql.as_bytes();
    let dollar_name = |i: usize| i > 0 && is_identifier_byte(bytes[i - 1]);
    let stands_in = memchr::memmem::find(bytes, b"_0x").is_some();
    if !stands_in && memchr::memchr(b'"', bytes).is_none() && !memchr::memchr_iter(b'$', bytes).any(dollar_name) {
        return None;
    }
    // The spelling the database holds a name given with stand-ins under.
    let held = |name: &str| -> Option<String> {
        let once = if name.contains("_0x") { once_stored(name).into_owned() } else { return None };
        (once != name && kept(&once)).then(|| format!("\"{}\"", once.replace('"', "\"\"")))
    };
    // Of the statement `i` is in: a body's are read one after the other.
    let mut of = StatementHead::of(sql);
    const OF_RELATIONS: &[&str] = &[
        "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH", "VALUES", "TABLE", "CREATE", "ALTER", "DROP", "TRUNCATE",
        "COPY", "LOCK", "COMMENT", "EXPLAIN", "ANALYZE", "VACUUM", "REINDEX", "CLUSTER", "REFRESH", "GRANT", "REVOKE",
        "DECLARE", "PREPARE", "EXECUTE", "CALL", "SUMMARIZE", "REPLACE",
    ];
    if statement && (!OF_RELATIONS.contains(&of.first.as_str()) || of.names_no_relation) {
        return None;
    }
    let is_any = |word: &str, of: &[&str]| of.iter().any(|w| word.eq_ignore_ascii_case(w));
    // What the engine keeps in no table. Nearly all of these are names a
    // table, a column or a type may have too (`FROM server "s-1"`), so what
    // stands before the word says which it is.
    const OBJECTS: &[&str] = &[
        "ROLE", "USER", "DATABASE", "EXTENSION", "PUBLICATION", "SUBSCRIPTION", "COLLATION", "LANGUAGE", "SERVER", "TABLESPACE",
        "TOPIC", "QUEUE", "EXCHANGE",
    ];
    // Whether the name at `i` is left as written. `words` are the three bare
    // words before it, `clause` that it stands in no parentheses and in no
    // query, `was` the answer for the name before it.
    let left_as_written = |of: &StatementHead, i: usize, words: (&str, &str, &str), clause: bool, was: bool| -> bool {
        // `"a"."b"`, and in a list of names `"a", "b"`. A bare name's part
        // before a dot was passed over, so what stands before it counts.
        let StatementHead { first, shapes, grants, .. } = of;
        let mut back = bytes[..i].iter().rev().filter(|b| !b.is_ascii_whitespace());
        let continues = match back.next() {
            Some(b'.') => back.next() == Some(&b'"'),
            Some(b',') => first == "DROP" || *grants,
            _ => false,
        };
        if continues {
            return was;
        }
        let (earlier, before, last) = words;
        let object = is_any(last, OBJECTS)
            && (is_any(before, &["ON", "CREATE", "ALTER", "DROP", "FOREIGN", "PROCEDURAL", "TRUSTED"])
                || (is_any(last, &["ROLE", "USER"]) && is_any(before, &["FOR"]))
                || (is_any(last, &["ROLE"]) && is_any(before, &["SET", "LOCAL", "SESSION"]))
                // `LANGUAGE x`, `TABLESPACE x`; not `ADD COLUMN server "t-1"`.
                || (clause
                    && (*shapes || matches!(first.as_str(), "COMMENT" | "REINDEX"))
                    && !is_any(before, &["ADD", "COLUMN", "ATTRIBUTE"])));
        object
            || is_any(last, &["COLLATE", "AUTHORIZATION"])
            // A cursor or a prepared statement. In a body the word before is
            // PL/pgSQL's: `DECLARE` stands before a variable, and `EXECUTE`
            // and `CURRENT OF` name one.
            || (statement
                && clause
                && (is_any(last, &["DECLARE", "PREPARE"]) && last.eq_ignore_ascii_case(first)
                    || is_any(last, &["EXECUTE"]) && matches!(first.as_str(), "EXECUTE" | "EXPLAIN" | "CREATE")))
            || (statement && is_any(last, &["OF"]) && is_any(before, &["CURRENT"]))
            || (!statement && is_any(last, &["LISTEN", "UNLISTEN", "NOTIFY"]) && ["", "BEGIN", "THEN", "ELSE", "LOOP"].iter().any(|w| before.eq_ignore_ascii_case(w)))
            // Not `RENAME COLUMN owner TO "a-b"`.
            || (is_any(last, &["TO"]) && is_any(before, &["OWNER"]) && !is_any(earlier, &["RENAME", "COLUMN", "ATTRIBUTE", "CONSTRAINT"]))
            || (is_any(last, &["BY"]) && is_any(before, &["OWNED"]) && first == "DROP")
    };
    // `GRANT "r" TO "s"`: with no ON, every name is a role's.
    let of_a_role =
        |of: &StatementHead, i: usize, seen_on: bool| of.grants && !seen_on && of.first != "ALTER" && grants_a_role(&sql[i..]);
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    // The last three bare words, less those that only stand before a name.
    let mut words = ("", "", "");
    let mut depth = 0usize;
    // Whether a query or a write has begun (`CREATE VIEW v AS SELECT …`).
    let mut queried = false;
    // Whether the name read last was left as written: its next part, and in
    // a list of names the next one, are of its kind.
    let mut as_written = false;
    // Every name from here on is a role's (`GRANT … TO "a", CURRENT_USER`),
    // or of a statement about no relation.
    let mut roles = of.names_no_relation;
    let mut seen_on = false;
    // Whether a statement of the body may begin with the next word.
    let mut begins = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            let end = quoted_end(bytes, i, b'"').min(bytes.len());
            let closed = end >= i + 2 && bytes[end - 1] == b'"';
            as_written = left_as_written(&of, i, words, depth == 0 && !queried, as_written);
            begins = false;
            if closed && !as_written && !roles && !of_a_role(&of, i, seen_on) {
                let name = sql[i + 1..end - 1].replace("\"\"", "\"");
                let stored = stored_identifier(&name);
                // (A column's type beside its name, `mood[]`, is the engine's
                // writing: `CREATE TEMP TABLE … AS` is read a second time.)
                let typed = name.contains(crate::core::rql::ctas::TYPE_MARK);
                if !typed
                    && let std::borrow::Cow::Owned(stored) = &stored
                    && stored.replace(SPACE_IN_NAME, " ") != name
                    && !kept(&name.replace(' ', SPACE_IN_NAME))
                {
                    let text = out.get_or_insert_with(|| String::with_capacity(sql.len() + 32));
                    text.push_str(&sql[copied..i + 1]);
                    text.push_str(stored);
                    text.push('"');
                    copied = end;
                } else if !typed && let Some(held) = held(&name) {
                    let text = out.get_or_insert_with(|| String::with_capacity(sql.len() + 32));
                    text.push_str(&sql[copied..i]);
                    text.push_str(&held);
                    copied = end;
                }
            }
            words = ("", "", "");
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            // `E'…'`, `N'…'`: the word before a string is no name.
            i = end.max(i + 1);
            continue;
        }
        if is_identifier_byte(b) && !b.is_ascii_digit() {
            let mut end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            let dollar = bytes.get(end) == Some(&b'$') && bytes.get(end + 1).is_some_and(|b| is_identifier_byte(*b));
            if std::mem::take(&mut begins)
                && !dollar
                && is_any(&sql[i..end], &["GRANT", "REVOKE", "CREATE", "ALTER", "DROP", "COMMENT", "REINDEX"])
            {
                of = StatementHead::of(&sql[i..]);
                roles = of.names_no_relation;
                (seen_on, queried) = (false, false);
            }
            // In a list of names any one says what the next is.
            if dollar || of.first == "DROP" || of.grants {
                as_written = left_as_written(&of, i, words, depth == 0 && !queried, as_written);
            }
            if dollar {
                let whole = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b) || **b == b'$').count();
                let name = &sql[i..whole];
                // `LIMIT$1` is a word and a parameter to every reader here.
                let parameter = sql[end + 1..whole].bytes().all(|b| b.is_ascii_digit())
                    && ["LIMIT", "OFFSET", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "BETWEEN", "SELECT", "THEN", "ELSE", "WHEN", "VALUES", "IS", "FROM", "BY"]
                        .iter()
                        .any(|w| sql[i..end].eq_ignore_ascii_case(w));
                if !parameter && !name.ends_with('$') && !name.contains("$$") {
                    let folded = name.to_lowercase();
                    // A cursor, a role, a prepared statement: as in quotes.
                    if !as_written && !roles && !of_a_role(&of, i, seen_on) && !kept(&folded) {
                        let text = out.get_or_insert_with(|| String::with_capacity(sql.len() + 32));
                        text.push_str(&sql[copied..i]);
                        text.push_str(&name.replace('$', "_0x24_"));
                        copied = whole;
                    }
                    end = whole;
                }
            }
            let word = &sql[i..end];
            if stands_in
                && copied <= i
                && let Some(held) = held(&word.to_lowercase())
            {
                let text = out.get_or_insert_with(|| String::with_capacity(sql.len() + 32));
                text.push_str(&sql[copied..i]);
                text.push_str(&held);
                copied = end;
            }
            if word.eq_ignore_ascii_case("ON") {
                seen_on = true;
            }
            let to = word.eq_ignore_ascii_case("TO");
            if of.grants && seen_on && (to || word.eq_ignore_ascii_case("FROM"))
                || of.on_policy && to && !words.2.eq_ignore_ascii_case("RENAME")
            {
                roles = true;
            } else if roles && of.on_policy && (word.eq_ignore_ascii_case("USING") || word.eq_ignore_ascii_case("WITH")) {
                roles = false;
            }
            if depth == 0 && is_any(word, &["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"]) {
                queried = true;
            }
            begins = !statement && is_any(word, &["BEGIN", "THEN", "ELSE", "LOOP"]);
            let passed_over = is_any(word, &["IF", "NOT", "EXISTS", "ONLY", "CONCURRENTLY"]);
            if !passed_over && bytes.get(end) != Some(&b'.') {
                words = (words.1, words.2, word);
            }
            i = end;
            continue;
        }
        if !b.is_ascii_whitespace() && b != b'.' {
            words = ("", "", "");
            match b {
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b';' if !statement => {
                    of = StatementHead::default();
                    (roles, seen_on, as_written) = (false, false, false);
                }
                _ => {}
            }
            begins = b == b';' && !statement;
        }
        // A number whole: `1e5` holds no name.
        i += bytes[i..].iter().take_while(|b| b.is_ascii_digit()).count().max(1);
        if b.is_ascii_digit() {
            i += bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        }
    }
    let mut text = out?;
    text.push_str(&sql[copied..]);
    Some(text)
}

/// What a statement begins with, for whose names [`stored_identifiers_of`]
/// tells the relations' from the rest.
#[derive(Default)]
struct StatementHead {
    first: String,
    /// `CREATE`, `ALTER` or `DROP`.
    shapes: bool,
    grants: bool,
    on_policy: bool,
    /// `CREATE ROLE …` and the like.
    names_no_relation: bool,
}

impl StatementHead {
    fn of(sql: &str) -> Self {
        let mut heads = after_leading_comments(sql)
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .filter(|w| !w.is_empty())
            .map(str::to_ascii_uppercase);
        let first = heads.next().unwrap_or_default();
        let second = heads.next().unwrap_or_default();
        const NOT_OF_RELATIONS: &[&str] = &[
            "ROLE", "USER", "GROUP", "DATABASE", "EXTENSION", "SUBSCRIPTION", "LANGUAGE", "SERVER", "COLLATION", "TABLESPACE",
            "SYSTEM", "BRANCH", "TOPIC", "EXCHANGE", "QUEUE", "TEXT",
        ];
        let shapes = matches!(first.as_str(), "CREATE" | "ALTER" | "DROP");
        Self {
            shapes,
            grants: matches!(first.as_str(), "GRANT" | "REVOKE") || (first == "ALTER" && second == "DEFAULT"),
            on_policy: shapes && second == "POLICY",
            names_no_relation: shapes && NOT_OF_RELATIONS.contains(&second.as_str()),
            first,
        }
    }
}

/// `text` with the capitals that `rql::case_marks` wrote stand-ins for.
pub(crate) fn shown_capitals(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains("_0x4") && !text.contains("_0x5") {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = text.to_string();
    for letter in 'A'..='Z' {
        let written = capital_stand_in(letter);
        if out.contains(&written) {
            out = out.replace(&written, letter.encode_utf8(&mut [0; 4]));
        }
    }
    std::borrow::Cow::Owned(out)
}

/// The characters an alias is not kept with (`rql::alias_marks`).
pub(crate) const MARKS: [char; 6] = ['.', '\'', ',', '(', ')', ';'];

/// What `mark` is written as in an alias.
fn stand_in(mark: char) -> String {
    format!("_0x{:02x}_", mark as u32)
}

/// What a capital is written as in a name that another of its query differs
/// from by case alone (`rql::case_marks`).
pub(crate) fn capital_stand_in(letter: char) -> String {
    stand_in(letter)
}

/// Whether a name holds one of [`MARKS`].
pub(crate) fn is_marked(name: &str) -> bool {
    name.contains(MARKS)
}

/// `name` with its [`MARKS`] stood in for.
pub(crate) fn marked_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 8);
    for c in name.chars() {
        if MARKS.contains(&c) { out.push_str(&stand_in(c)) } else { out.push(c) }
    }
    out
}

/// Whether the rest of a `GRANT` or `REVOKE` names no object: it grants a
/// role, not a privilege.
fn grants_a_role(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    // To the statement's end: a body goes on after it.
    while i < bytes.len() && bytes[i] != b';' {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if is_identifier_byte(bytes[i]) {
            let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            if bytes[i..end].eq_ignore_ascii_case(b"ON") {
                return false;
            }
            i = end;
            continue;
        }
        i += 1;
    }
    true
}

/// A name, or a text holding names, as the client wrote them: each stand-in
/// ([`stored_identifier`]) the byte it is for. For a text that is SQL see
/// [`shown_sql`].
pub(crate) fn shown_spaces(text: &str) -> std::borrow::Cow<'_, str> {
    shown_with(text, false, true)
}

/// `name` as 1.2.9 and older stored it: only its spaces stood in for.
pub(crate) fn once_stored(name: &str) -> std::borrow::Cow<'_, str> {
    // (A capital's stand-in is `rql::case_marks`', and no stored name's.)
    match shown_with(name, false, false) {
        std::borrow::Cow::Owned(shown) => std::borrow::Cow::Owned(shown.replace(' ', SPACE_IN_NAME)),
        plain => plain,
    }
}

/// Whether two stored names are one name, an older release's spelling of it
/// among them ([`once_stored`]).
pub(crate) fn same_stored_name(a: &str, b: &str) -> bool {
    a == b || (a.contains("_0x") || b.contains("_0x")) && stored_identifier(a) == stored_identifier(b)
}

/// A name the engine makes of stored ones (`<table>_<column>_idx`), as the
/// client would write it and it would be stored: the digit a column starts
/// with is no first byte any more (`t_9ab_idx`, not `t__0x39_ab_idx`).
pub(crate) fn joined_name(name: String) -> String {
    let bytes = name.as_bytes();
    let inside = |i: usize| {
        let b = bytes.get(i..i + 6)?;
        let digit = b[4].is_ascii_digit() && &b[..4] == b"_0x3" && b[5] == b'_' && i > 0;
        digit.then(|| char::from(b[4]))
    };
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while let Some(at) = memchr::memmem::find(&bytes[i..], b"_0x3") {
        let at = i + at;
        match inside(at) {
            Some(digit) => {
                let text = out.get_or_insert_with(|| String::with_capacity(name.len()));
                text.push_str(&name[copied..at]);
                text.push(digit);
                copied = at + 6;
                i = copied;
            }
            None => i = at + 4,
        }
    }
    match out {
        Some(mut text) => {
            text.push_str(&name[copied..]);
            text
        }
        None => name,
    }
}

/// [`shown_spaces`] of an SQL text, to be read again as SQL: a quote that
/// comes back inside a quoted name or a string is written twice there, and a
/// name with a stand-in that stands without quotes is given them. A text
/// that is one name reads as with [`shown_spaces`], one that 1.2.9 stored
/// with only its spaces stood in for (`Price_0x20_(EUR)`) too: no name holds
/// a space, and hardly a text of SQL has none. A string is the user's own
/// text and stays as it is, but for one that names a relation
/// (`nextval('a_0x20_b_seq')`). A call kept with the types of its function is
/// shown as it was written (`overloads::uncoded`).
pub(crate) fn shown_sql(text: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    match crate::core::rql::overloads::uncoded(text) {
        Cow::Borrowed(text) => shown_with(text, true, true),
        Cow::Owned(text) => Cow::Owned(shown_with(&text, true, true).into_owned()),
    }
}

/// The capital the stand-in at `bytes[i..]` is for ([`capital_stand_in`]).
fn capital_at(bytes: &[u8], i: usize) -> Option<u8> {
    let b = bytes.get(i..i + 6)?;
    let digit = |d: u8| char::from(d).to_digit(16);
    let value = u8::try_from(digit(b[3])? * 16 + digit(b[4])?).ok()?;
    (&b[..3] == b"_0x" && b[5] == b'_' && value.is_ascii_uppercase()).then_some(value)
}

/// Whether the string that opens at `at` of `text` names a relation: the
/// argument of a sequence's function, or cast to `regclass`.
fn names_a_relation(text: &str, at: usize) -> bool {
    let before = text[..at].trim_end();
    if before.ends_with('(') {
        let call = before.trim_end_matches(|c: char| c == '(' || c.is_whitespace());
        let word = call.len() - call.bytes().rev().take_while(|b| is_identifier_byte(*b)).count();
        if ["nextval", "currval", "setval"].iter().any(|f| call[word..].eq_ignore_ascii_case(f)) {
            return true;
        }
    }
    let end = quoted_end(text.as_bytes(), at, b'\'');
    let after = text.get(end..).unwrap_or("").trim_start();
    after.strip_prefix("::").is_some_and(|ty| starts_with_keyword(ty.trim_start(), "regclass"))
}

fn shown_with(text: &str, sql: bool, capitals: bool) -> std::borrow::Cow<'_, str> {
    let stand_in_at = |bytes: &[u8], i: usize| stand_in_at(bytes, i).or_else(|| if capitals { capital_at(bytes, i) } else { None });
    let Some(from) = memchr::memmem::find(text.as_bytes(), b"_0x") else {
        return std::borrow::Cow::Borrowed(text);
    };
    let bytes = text.as_bytes();
    if !(from..bytes.len()).any(|i| bytes[i] == b'_' && stand_in_at(bytes, i).is_some()) {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let bare = |b: &u8| is_identifier_byte(*b);
    let sql = sql && !bytes.iter().all(bare);
    let one_name = !bytes.contains(&b' ');
    // The quotes open where the text stands: a string's, a name's.
    let (mut string, mut name) = (false, false);
    // Whether that string names a relation.
    let mut of_relation = false;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if sql && !string && !name && bare(&bytes[i]) {
            let end = i + bytes[i..].iter().take_while(|b| bare(b)).count();
            if let std::borrow::Cow::Owned(shown) = shown_with(&text[i..end], false, capitals) {
                out.push_str(&text[copied..i]);
                if one_name && shown.replace(' ', SPACE_IN_NAME) == text[i..end] {
                    out.push_str(&shown);
                } else {
                    out.push('"');
                    out.push_str(&shown.replace('"', "\"\""));
                    out.push('"');
                }
                copied = end;
            }
            i = end;
            continue;
        }
        match bytes[i] {
            // A quote written twice in it ends no string.
            b'\'' if string && !name && bytes.get(i + 1) == Some(&b'\'') => i += 1,
            b'\'' if !name => {
                string = !string;
                of_relation = sql && string && names_a_relation(text, i);
            }
            b'"' if !string => name = !name,
            b'_' if sql && string && !of_relation => {}
            b'_' => {
                if let Some(b) = stand_in_at(bytes, i) {
                    out.push_str(&text[copied..i]);
                    if sql && ((b == b'"' && name) || (b == b'\'' && string)) {
                        out.push(char::from(b));
                    }
                    out.push(char::from(b));
                    i += 6;
                    copied = i;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }
    out.push_str(&text[copied..]);
    std::borrow::Cow::Owned(out)
}

/// Two things an array bound as a parameter is written with, spelled the way
/// the `WHERE` readers take them. `None` when the statement has neither.
///
/// * `'{…}'::text[]::inet[]`: a literal cast through one array type to
///   another is the literal cast to the last (`'{…}'::inet[]`). The chain was
///   "a `::` cast in a WHERE clause is not supported yet".
/// * `x <<= ANY('{a,b}'::inet[])`, and the same under `>>=`, `<<`, `>>`,
///   `<`, `<=`, `>`, `>=`: the `OR` of one comparison per element, as
///   PostgreSQL means it (`= ANY` and `LIKE ANY` are read elsewhere). An
///   empty array is false. It was "unknown identifier 'ANY'". Only over a
///   column name on the left and an array literal on the right; anything
///   else is left as written.
pub(crate) fn quantified_array_operators(sql: &str) -> Option<String> {
    if !(sql.contains("[]") || contains_ignore_ascii_case(sql, b"ARRAY")) {
        return None;
    }
    let mut text = sql.to_string();
    let mut changed = false;
    // `x = ANY(((SELECT '{…}'::bytea[]))::bytea[])` is `x = ANY('{…}'::bytea[])`:
    // a subselect that only hands on one array is that array. Clients write
    // it so that the planner does not look at the values (Stalwart reads,
    // locks and deletes its keys this way).
    let mut i = 0usize;
    while i < text.len() {
        let bytes = text.as_bytes();
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let word = [&b"ANY"[..], b"SOME", b"ALL"].into_iter().find(|w| {
            bytes.len() - i >= w.len()
                && bytes[i..i + w.len()].eq_ignore_ascii_case(w)
                && (i == 0 || !is_identifier_byte(bytes[i - 1]))
        });
        let Some(word) = word else {
            i += 1;
            continue;
        };
        i += word.len();
        let open = i + bytes[i..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        if bytes.get(open) != Some(&b'(') {
            continue;
        }
        let Some(close) = matching_paren_at(bytes, open) else { break };
        if let Some(array) = handed_on_array(&text[open + 1..close]) {
            crate::core::cancel::text_read(text.len());
            text.replace_range(open + 1..close, &array);
            changed = true;
            i = open + 1 + array.len();
        }
    }
    // `x = ANY(ARRAY(SELECT …))` is `x = ANY(SELECT …)`: the array a query's
    // rows make, compared element by element, is the query compared row by
    // row. It was "function 'ANY' is not supported yet".
    let mut i = 0usize;
    while i < text.len() {
        let bytes = text.as_bytes();
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let quantifier = [&b"ANY"[..], b"SOME", b"ALL"].into_iter().find(|w| {
            bytes.len() - i >= w.len()
                && bytes[i..i + w.len()].eq_ignore_ascii_case(w)
                && (i == 0 || !is_identifier_byte(bytes[i - 1]))
        });
        let Some(word) = quantifier else {
            i += 1;
            continue;
        };
        let mut open = i + word.len();
        while bytes.get(open) == Some(&b' ') {
            open += 1;
        }
        let mut array = open + 1;
        while bytes.get(array) == Some(&b' ') {
            array += 1;
        }
        let is_array = bytes.get(open) == Some(&b'(')
            && bytes.len() - array >= 5
            && bytes[array..array + 5].eq_ignore_ascii_case(b"ARRAY");
        let mut inner = array + 5;
        while bytes.get(inner) == Some(&b' ') {
            inner += 1;
        }
        let spelled = is_array
            && bytes.get(inner) == Some(&b'(')
            && starts_with_keyword(text[inner + 1..].trim_start(), "SELECT");
        let closes = if spelled { matching_paren_at(bytes, inner).zip(matching_paren_at(bytes, open)) } else { None };
        match closes {
            // The array's parentheses are the argument's whole.
            Some((inner_close, outer_close)) if text[inner_close + 1..outer_close].trim().is_empty() => {
                crate::core::cancel::text_read(text.len());
                text.replace_range(inner_close + 1..outer_close + 1, "");
                text.replace_range(open + 1..inner + 1, "");
                changed = true;
                i = open + 1;
            }
            _ => i += word.len(),
        }
    }
    // The chain of array casts after a literal.
    let mut i = 0usize;
    while i < text.len() {
        let bytes = text.as_bytes();
        if bytes[i] == b'\'' {
            let end = string_literal_end(bytes, i, is_escape_string_quote(bytes, i)).max(i + 1);
            let mut casts: Vec<(usize, usize)> = Vec::new();
            let mut at = end;
            while let Some(past) = array_cast_end(&text, at) {
                casts.push((at, past));
                at = past;
            }
            // Only through text: each element is then read as written by the
            // last cast. Through any other type the elements are converted on
            // the way (`'{1.5,2.5}'::numeric[]::int[]` is {2,3}), and the
            // literal read as the last type alone was 22P02 on "1.5".
            let through_text = casts[..casts.len().saturating_sub(1)].iter().all(|&(from, to)| {
                let ty: String = text[from..to].chars().filter(|c| !c.is_whitespace()).collect::<String>().to_ascii_lowercase();
                let ty = ty.trim_start_matches("::");
                matches!(ty, "text[]" | "varchar[]" | "charactervarying[]" | "name[]")
                    || ty.starts_with("varchar(") && ty.ends_with("[]")
                    || ty.starts_with("charactervarying(") && ty.ends_with("[]")
            });
            if casts.len() > 1 && through_text {
                let last = casts[casts.len() - 1];
                let kept = text[last.0..last.1].to_string();
                crate::core::cancel::text_read(text.len());
                text.replace_range(end..last.1, &kept);
                changed = true;
                i = end + kept.len();
            } else {
                i = at.max(end);
            }
            continue;
        }
        match skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            Some(end) => i = end.max(i + 1),
            None => i += 1,
        }
    }
    // `x op ANY('{…}'[::type[]])`.
    const OPERATORS: &[&str] = &["<<=", ">>=", "<<", ">>", "<=", ">=", "<", ">"];
    let mut from = 0usize;
    loop {
        let bytes = text.as_bytes();
        let mut found: Option<(usize, usize, String)> = None;
        let mut i = from;
        while i < bytes.len() {
            if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = end.max(i + 1);
                continue;
            }
            let word = (bytes.len() - i >= 3 && bytes[i..i + 3].eq_ignore_ascii_case(b"ANY"))
                || (bytes.len() - i >= 4 && bytes[i..i + 4].eq_ignore_ascii_case(b"SOME"));
            if !word || (i > 0 && is_identifier_byte(bytes[i - 1])) {
                i += 1;
                continue;
            }
            let word_len = if bytes[i..].len() >= 4 && bytes[i..i + 4].eq_ignore_ascii_case(b"SOME") { 4 } else { 3 };
            if let Some(hit) = quantified_at(&text, i, i + word_len, OPERATORS) {
                found = Some(hit);
                break;
            }
            i += word_len;
        }
        let Some((start, end, replacement)) = found else { break };
        crate::core::cancel::text_read(text.len());
        from = start + replacement.len();
        text.replace_range(start..end, &replacement);
        changed = true;
    }
    changed.then_some(text)
}

/// The array an argument of `ANY` hands on unchanged: a literal or a `$n`
/// inside parentheses and `SELECT`s of nothing else, with its array casts in
/// order (one given twice over is written once). `None` when there is
/// neither to take off, or when the argument holds anything more.
fn handed_on_array(argument: &str) -> Option<String> {
    let mut rest = argument.trim();
    let mut selects = 0usize;
    let mut grouped = false;
    // The casts read from the outside in.
    let mut casts: Vec<String> = Vec::new();
    loop {
        let bytes = rest.as_bytes();
        if starts_with_keyword(rest, "SELECT") {
            selects += 1;
            rest = rest[6..].trim_start();
            continue;
        }
        let end = match bytes.first()? {
            b'(' => matching_paren_at(bytes, 0)? + 1,
            b'\'' => string_literal_end(bytes, 0, false),
            b'$' => 1 + bytes[1..].iter().take_while(|b| b.is_ascii_digit()).count(),
            _ => return None,
        };
        let mut here = Vec::new();
        let mut at = end;
        while let Some(past) = array_cast_end(rest, at) {
            here.push(rest[at..past].chars().filter(|c| !c.is_whitespace()).collect::<String>());
            at = past;
        }
        if !rest[at..].trim().is_empty() {
            return None;
        }
        casts.extend(here.into_iter().rev());
        if bytes[0] == b'(' {
            rest = rest[1..end - 1].trim();
            grouped = true;
            continue;
        }
        if selects == 0 && !grouped || end < 2 {
            return None;
        }
        casts.reverse();
        casts.dedup_by(|a, b| a.eq_ignore_ascii_case(b));
        return Some(format!("{}{}", &rest[..end], casts.concat()));
    }
}

/// `::name[]` at `at` (blanks allowed around the `::`): the index just past it.
fn array_cast_end(text: &str, at: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = at;
    while bytes.get(i).is_some_and(|b| *b == b' ') {
        i += 1;
    }
    if bytes.get(i..i + 2) != Some(b"::") {
        return None;
    }
    i += 2;
    while bytes.get(i).is_some_and(|b| *b == b' ') {
        i += 1;
    }
    let name = i;
    while bytes.get(i).is_some_and(|b| is_identifier_byte(*b)) {
        i += 1;
    }
    (i > name && bytes.get(i..i + 2) == Some(b"[]")).then_some(i + 2)
}

/// `x op ANY ('{…}'[::type[]])` whose quantifier word spans
/// `word..after_word`: the whole comparison's span and its spelled-out form.
fn quantified_at(text: &str, word: usize, after_word: usize, operators: &[&str]) -> Option<(usize, usize, String)> {
    let bytes = text.as_bytes();
    // The array: `( 'literal' [::type[]] )`.
    let mut i = after_word;
    while bytes.get(i).is_some_and(|b| *b == b' ') {
        i += 1;
    }
    if bytes.get(i) != Some(&b'(') {
        return None;
    }
    i += 1;
    while bytes.get(i).is_some_and(|b| *b == b' ') {
        i += 1;
    }
    if bytes.get(i) != Some(&b'\'') {
        return None;
    }
    let literal_end = string_literal_end(bytes, i, false);
    let literal = &text[i..literal_end];
    let (element_cast, mut j) = match array_cast_end(text, literal_end) {
        Some(past) => {
            let cast = text[literal_end..past].trim();
            (format!("::{}", cast.trim_start_matches(':').trim().trim_end_matches("[]")), past)
        }
        None => (String::new(), literal_end),
    };
    while bytes.get(j).is_some_and(|b| *b == b' ') {
        j += 1;
    }
    if bytes.get(j) != Some(&b')') {
        return None;
    }
    let end = j + 1;
    // The operator, then the column before it.
    let before = text[..word].trim_end();
    let operator = operators.iter().find(|op| before.ends_with(*op))?;
    let operand_end = before.len() - operator.len();
    // `a <= ANY` is not `a < = ANY`; and `=`-ended operators that are longer
    // (`!=`, `<>`) are another reader's.
    if before[..operand_end].ends_with(['<', '>', '=', '!']) {
        return None;
    }
    let operand_text = before[..operand_end].trim_end();
    let name_start = |text: &str| {
        text.rfind(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '.' | '"')))
            .map_or(0, |p| p + text[p..].chars().next().map_or(1, char::len_utf8))
    };
    let mut start = name_start(operand_text);
    // `a::int`: the column with its casts. Of `'sad'::mood` the type alone
    // was taken for a column.
    while let Some(head) = operand_text[..start].trim_end().strip_suffix("::") {
        let head = head.trim_end();
        start = name_start(head);
        if start == head.len() {
            return None;
        }
    }
    let operand = &operand_text[start..];
    // (Half a quoted name with a space in it, as `"a b"`, is no column.)
    if operand.is_empty() || operand.as_bytes()[0].is_ascii_digit() || operand.matches('"').count() % 2 == 1 {
        return None;
    }
    // The end of a longer operand (`a + b`, `s COLLATE "C"`) is not compared
    // alone.
    let leads = operand_text[..start].trim_end();
    let word = &leads[name_start(leads)..];
    if leads.ends_with(['+', '-', '*', '/', '%', '^', '|', '&', '#', '~', '!', '@', '?', '<', '>', ':', ')', ']', '\''])
        || ["COLLATE", "ZONE", "TIME", "DOUBLE", "CHARACTER", "BIT"].iter().any(|w| word.eq_ignore_ascii_case(w))
    {
        return None;
    }
    let elements = crate::core::tokenizer::predicate_rewrite::pg_array_elements(literal)?;
    if elements.is_empty() {
        return Some((start, end, "(1 = 0)".to_string()));
    }
    let terms: Vec<String> = elements.iter().map(|e| format!("{operand} {operator} {e}{element_cast}")).collect();
    Some((start, end, format!("({})", terms.join(" OR "))))
}

/// `timezone(zone, value)` as the `((value) AT TIME ZONE zone)` it is in
/// PostgreSQL, outside quoted text and comments: the function was "function
/// 'timezone' is not supported yet", and ORMs write it as a column default
/// (`DEFAULT timezone('UTC', now())`), so a table could not be made. Calls
/// inside a call's arguments are read too. Only a call with two arguments,
/// and not a relation named `timezone` followed by its column list
/// (`INSERT INTO timezone (a, b)`, `CREATE TABLE timezone (…)`). `None` when
/// there is none.
pub(crate) fn timezone_calls(sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"timezone") {
        return None;
    }
    // After these a name is a relation's (or an index's), never a call.
    const RELATION_WORDS: &[&str] =
        &["INTO", "TABLE", "FROM", "JOIN", "UPDATE", "ON", "REFERENCES", "EXISTS", "ONLY", "COPY", "INDEX"];
    enum Piece {
        Written(&'static str),
        /// Of `sql`, still to be read.
        Text(usize, usize),
    }
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::new();
    let mut changed = false;
    // What is left, the next piece last. A call is put back as its parts,
    // for its arguments may hold another, and so may the text after it.
    let mut left = vec![Piece::Text(0, sql.len())];
    'pieces: while let Some(piece) = left.pop() {
        let (from, to) = match piece {
            Piece::Written(text) => {
                out.push_str(text);
                continue;
            }
            Piece::Text(from, to) => (from, to),
        };
        let bytes = &sql.as_bytes()[..to];
        let mut i = from;
        while i < to {
            if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = end.max(i + 1);
                continue;
            }
            let named = bytes.len() - i >= 8
                && bytes[i..i + 8].eq_ignore_ascii_case(b"timezone")
                && (i == 0 || !(word(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'"')));
            if !named {
                i += 1;
                continue;
            }
            let mut open = i + 8;
            while open < bytes.len() && bytes[open].is_ascii_whitespace() {
                open += 1;
            }
            let before = sql[..i].trim_end();
            let previous = before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("");
            let call = bytes.get(open) == Some(&b'(') && !RELATION_WORDS.iter().any(|w| previous.eq_ignore_ascii_case(w));
            let Some(close) = call.then(|| matching_paren_at(bytes, open)).flatten() else {
                i += 8;
                continue;
            };
            let arguments = split_top_level(&sql[open + 1..close], b',');
            if arguments.len() != 2 || arguments.iter().any(|a| a.trim().is_empty()) {
                i += 8;
                continue;
            }
            let part = |argument: &str| {
                let argument = argument.trim();
                let at = argument.as_ptr() as usize - sql.as_ptr() as usize;
                Piece::Text(at, at + argument.len())
            };
            let (zone, value) = (part(arguments[0]), part(arguments[1]));
            out.push_str(&sql[from..i]);
            out.push_str("((");
            left.extend([Piece::Text(close + 1, to), Piece::Written(")"), zone, Piece::Written(") AT TIME ZONE "), value]);
            changed = true;
            continue 'pieces;
        }
        out.push_str(&sql[from..to]);
    }
    changed.then_some(out)
}

/// `SELECT <constants> FROM t [WHERE w] HAVING h` (or that SELECT under an
/// `INSERT … SELECT`), with no GROUP BY: the filtered table is one group,
/// so the row is produced once when `h` holds over it and not at all
/// otherwise. As `SELECT <constants> FROM (SELECT (h) AS __keep FROM t
/// [WHERE w]) AS __having WHERE __keep`, one aggregate row the engine reads.
/// Nextcloud's insert-if-not-exists (`… HAVING count(*) = 0`) on every
/// migration row stopped its install ("HAVING requires an aggregate in the
/// SELECT list"). Only a select list of constants: a column there would need
/// the group's value. `None` for anything else.
pub(crate) fn having_without_group(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    if !contains_ignore_ascii_case(sql, b"having") {
        return None;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    let select_at = if trimmed.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        0
    } else if trimmed.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("INSERT")) {
        find_keyword(trimmed, "SELECT", 0)?
    } else {
        return None;
    };
    let query = &trimmed[select_at..];
    let from = find_keyword(query, "FROM", 0)?;
    let having = find_keyword(query, "HAVING", from)?;
    if find_keyword(query, "GROUP", from).is_some() {
        return None;
    }
    let tail_at = ["ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "FOR", "RETURNING", "ON"]
        .iter()
        .filter_map(|k| find_keyword(query, k, having))
        .min()
        .unwrap_or(query.len());
    let list = query[6..from].trim();
    let constant = |item: &str| {
        let item = item.trim();
        let value = match find_keyword(item, "AS", 0) {
            Some(at) => item[..at].trim(),
            None => item,
        };
        let v = value.as_bytes();
        (v.first() == Some(&b'\'') && v.last() == Some(&b'\'') && v.len() >= 2)
            || value.parse::<f64>().is_ok()
            || ["NULL", "TRUE", "FALSE"].iter().any(|k| value.eq_ignore_ascii_case(k))
            || (value.starts_with('$') && value[1..].bytes().all(|b| b.is_ascii_digit()) && value.len() > 1)
    };
    if list.is_empty() || !split_top_level(list, b',').iter().all(|i| constant(i)) {
        return None;
    }
    let source = query[from + 4..having].trim();
    let condition = query[having + 6..tail_at].trim();
    if condition.is_empty() || source.is_empty() {
        return None;
    }
    Some(format!(
        "{}SELECT {} FROM (SELECT ({}) AS __keep, count(*) AS __rows FROM {}) AS __having WHERE __keep{}{}",
        &trimmed[..select_at],
        list,
        condition,
        source,
        if tail_at < query.len() { " " } else { "" },
        query[tail_at..].trim()
    ))
}

/// PostgreSQL's reserved keywords (and the operator words among its
/// type-or-function ones): words that can never be an unquoted identifier,
/// so [`fold_unquoted_identifiers`] leaves them as written. Folding them
/// would change no name; leaving them keeps the declarations stored as text
/// (a CHECK, a partial index's predicate, a generated column) reading as
/// written, `deleted_at IS NULL` rather than `deleted_at is null`.
pub(crate) const RESERVED_WORDS: &[&str] = &[
    "ALL", "ANALYSE", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "BETWEEN", "BOTH", "CASE",
    "CAST", "CHECK", "COLLATE", "COLUMN", "CONSTRAINT", "CREATE", "CROSS", "CURRENT_CATALOG", "CURRENT_DATE",
    "CURRENT_ROLE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "DEFAULT", "DEFERRABLE", "DESC",
    "DISTINCT", "DO", "ELSE", "END", "EXCEPT", "EXISTS", "FALSE", "FETCH", "FOR", "FOREIGN", "FROM", "FULL",
    "GRANT", "GROUP", "HAVING", "ILIKE", "IN", "INITIALLY", "INNER", "INTERSECT", "INTO", "IS", "ISNULL", "JOIN",
    "LATERAL", "LEADING", "LIKE", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP", "NATURAL", "NOT", "NOTNULL", "NULL",
    "OFFSET", "ON", "ONLY", "OR", "ORDER", "OUTER", "OVERLAPS", "PLACING", "PRIMARY", "REFERENCES", "RETURNING",
    "SELECT", "SESSION_USER", "SIMILAR", "SOME", "SYMMETRIC", "SYSTEM_USER", "TABLE", "THEN", "TO", "TRAILING",
    "TRUE", "UNION", "UNIQUE", "USER", "USING", "VARIADIC", "WHEN", "WHERE", "WINDOW", "WITH",
];

/// `sql` with every unquoted identifier folded to lowercase, as PostgreSQL's
/// lexer folds it: `CREATE TABLE Acct (Name text)` declares `acct` and
/// `name`, and `SELECT ID AS Ident` is labelled `ident`. Quoted identifiers
/// (`"Name"`), strings of every kind (`'Name'`, `E'…'`, `$$…$$`), comments,
/// a word written directly against a string (the prefix of `X'FF'`, `E'…'`,
/// `U&'…'`) and the [`RESERVED_WORDS`] keep their case. Only ASCII letters
/// change, so every byte keeps its offset and no two tokens can run
/// together. Borrowed when there is nothing to fold.
pub fn fold_unquoted_identifiers(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let mut out: Option<Vec<u8>> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            // A word: an identifier or a keyword. PostgreSQL lets one hold
            // non-ASCII letters, and folds only the ASCII ones.
            b if b.is_ascii_alphabetic() || b == b'_' || b >= 0x80 => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$' || bytes[i] >= 0x80)
                {
                    i += 1;
                }
                let word = &bytes[start..i];
                // A string prefix (`X'…'`, `E'…'`, `U&'…'`) is part of the
                // literal, not a name.
                let prefix = bytes.get(i) == Some(&b'\'')
                    || (bytes.get(i) == Some(&b'&') && matches!(bytes.get(i + 1), Some(b'\'' | b'"')));
                if !prefix
                    && word.iter().any(u8::is_ascii_uppercase)
                    && !RESERVED_WORDS.iter().any(|r| r.as_bytes().eq_ignore_ascii_case(word))
                {
                    let buf = out.get_or_insert_with(|| bytes.to_vec());
                    buf[start..i].make_ascii_lowercase();
                }
            }
            // A number: its letters (`1E5`, `0x1F`) are never an identifier.
            b if b.is_ascii_digit() => {
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.') {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    match out {
        // Only ASCII letters changed, so the bytes are still UTF-8.
        Some(buf) => Cow::Owned(String::from_utf8(buf).expect("ASCII case folding keeps UTF-8")),
        None => Cow::Borrowed(sql),
    }
}

/// `sql` with its comments in the one form every reader here agrees on: a
/// `--` comment ended by a `\r` alone is ended by a `\n`, and the `/*` and
/// `*/` nested in a block comment are blanks. The text keeps its length, so
/// positions in it stay right. `Err` for a block comment left open, which
/// was read to the end of the text: `DELETE FROM t /* WHERE id = 1`.
pub fn settled_comments(sql: &str) -> Result<Cow<'_, str>, String> {
    let bytes = sql.as_bytes();
    // (`lexer_s1::strip_sql_comments` on why a short text is walked.)
    let (block, line) = match bytes.len() <= 4096 {
        true => (bytes.windows(2).any(|w| w == b"/*"), bytes.windows(2).any(|w| w == b"--")),
        false => (memchr::memmem::find(bytes, b"/*").is_some(), memchr::memmem::find(bytes, b"--").is_some()),
    };
    if !block && !(line && memchr::memchr(b'\r', bytes).is_some()) {
        return Ok(Cow::Borrowed(sql));
    }
    let mut out: Option<Vec<u8>> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        match (bytes[i], bytes.get(i + 1)) {
            (b'\'' | b'"' | b'$', _) => i = skip_quoted(bytes, i).unwrap_or(i + 1).max(i + 1),
            (b'-', Some(b'-')) => {
                i = line_comment_end(bytes, i);
                if bytes.get(i) == Some(&b'\r') && bytes.get(i + 1) != Some(&b'\n') {
                    out.get_or_insert_with(|| bytes.to_vec())[i] = b'\n';
                }
            }
            (b'/', Some(b'*')) => {
                let from = i;
                let mut depth = 1usize;
                i += 2;
                while depth > 0 {
                    let nested = match bytes.get(i..i + 2) {
                        Some(b"/*") => {
                            depth += 1;
                            true
                        }
                        Some(b"*/") => {
                            depth -= 1;
                            depth > 0
                        }
                        Some(_) => {
                            i += 1;
                            continue;
                        }
                        None => {
                            let near: String = sql[from..].chars().take(40).collect();
                            return Err(format!("{OPEN_COMMENT} at or near \"{near}\""));
                        }
                    };
                    if nested {
                        out.get_or_insert_with(|| bytes.to_vec())[i..i + 2].fill(b' ');
                    }
                    i += 2;
                }
            }
            _ => i += 1,
        }
    }
    Ok(match out {
        // Only ASCII bytes were replaced, by ASCII ones.
        Some(text) => Cow::Owned(String::from_utf8(text).map_err(|e| e.to_string())?),
        None => Cow::Borrowed(sql),
    })
}

/// The 42601 of a comma with nothing on one of its sides, `WHERE id = 1,` or
/// `IN (3,,1)`, and of a second `WHERE` after the first: the readers of lists
/// leave out what is empty, and a `DELETE` was run without the words.
///
/// Only for a text as a client wrote it. `KV` statements, which take keys as
/// they are, are passed over, and a clause's word is a column's name in a list of names
/// (`CREATE TABLE mails (id int, from text)`).
pub fn out_of_place(sql: &str) -> Option<(&'static str, String)> {
    let bytes = sql.as_bytes();
    if !may_be_out_of_place(bytes) {
        return None;
    }
    #[derive(PartialEq, Clone, Copy)]
    enum Before {
        /// Nothing, or a parenthesis that opens.
        Open,
        Comma,
        Where,
        /// A `.` or `AS`: the next word is a name, whatever it is.
        Naming,
        Other,
    }
    let near = |word: &str| Some(("42601", format!("syntax error at or near \"{word}\"")));
    crate::core::cancel::text_read(sql.len());
    let mut before = Before::Open;
    // Whether each parenthesis that is open holds a query or a change of rows,
    // the statement itself first.
    let mut queries = vec![false];
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            before = Before::Other;
            continue;
        }
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if is_identifier_byte(c) {
            let start = i;
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &sql[start..i];
            let is = |w: &str| word.eq_ignore_ascii_case(w);
            let outermost = queries.len() == 1;
            if outermost && before == Before::Open && is("KV") {
                while i < bytes.len() && bytes[i] != b';' {
                    i = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)).unwrap_or(i + 1).max(i + 1);
                }
                continue;
            }
            // (`CREATE VIEW v AS SELECT …` too.)
            if (is("SELECT") || (before == Before::Open && (is("UPDATE") || is("DELETE"))))
                && let Some(query) = queries.last_mut()
            {
                *query = true;
            }
            let query = queries.last().copied().unwrap_or(false);
            before = match before {
                Before::Naming => Before::Other,
                Before::Where if is("WHERE") => return near(word),
                Before::Comma if ends_a_list(bytes, start, i, query, outermost) => return near(word),
                _ if is("WHERE") => Before::Where,
                _ if is("AS") => Before::Naming,
                _ => Before::Other,
            };
            continue;
        }
        before = match c {
            b'(' | b'[' => {
                queries.push(false);
                Before::Open
            }
            b')' | b']' | b';' if before == Before::Comma => return near(&sql[i..i + 1]),
            b')' | b']' => {
                queries.pop();
                Before::Other
            }
            b';' => {
                queries.clear();
                queries.push(false);
                Before::Open
            }
            b',' if before != Before::Other && before != Before::Naming => return near(","),
            b',' => Before::Comma,
            b'.' => Before::Naming,
            _ => Before::Other,
        };
        i += 1;
    }
    (before == Before::Comma).then(|| ("42601", "syntax error at end of input".to_string()))
}

/// Whether the word at `start..end`, which follows a comma, begins the clause
/// after the list, and is no name in it: in a `query`, or for all but `FROM`
/// outside every parenthesis.
fn ends_a_list(bytes: &[u8], start: usize, end: usize, query: bool, outermost: bool) -> bool {
    let next = bytes[end..].trim_ascii_start();
    if matches!(next.first(), None | Some(b',' | b')' | b'=' | b'.' | b';')) {
        return false;
    }
    let word = &bytes[start..end];
    let is = |w: &[u8]| word.eq_ignore_ascii_case(w);
    let then = |w: &[u8]| next.len() > w.len() && next[..w.len()].eq_ignore_ascii_case(w) && !is_identifier_byte(next[w.len()]);
    match word.len() {
        // (A column of the name, in a list that has it: `SELECT id, from FROM`.)
        4 => is(b"FROM") && query && !then(b"FROM") && !then(b"AS") && next[0] != b':',
        5 | 9 if !query && !outermost => false,
        5 if is(b"GROUP") || is(b"ORDER") => then(b"BY"),
        5 | 9 => (is(b"WHERE") || is(b"RETURNING")) && !then(b"FROM") && !then(b"AS"),
        _ => false,
    }
}

/// Whether [`out_of_place`] has to read the text: by the bytes beside its
/// commas, which is all that a long `INSERT` is asked.
fn may_be_out_of_place(bytes: &[u8]) -> bool {
    let next = |at: usize| bytes[at..].iter().position(|b| !b.is_ascii_whitespace()).map(|n| at + n);
    let mut commas = memchr::memchr_iter(b',', bytes);
    let beside = commas.any(|at| {
        let after = match next(at + 1) {
            None => true,
            Some(n) => match bytes[n] {
                b',' | b')' | b']' | b';' => true,
                b'-' | b'/' => matches!(bytes.get(n + 1), Some(b'-' | b'*')),
                b'f' | b'F' | b'w' | b'W' | b'g' | b'G' | b'o' | b'O' | b'r' | b'R' => {
                    let end = bytes[n..].iter().position(|b| !is_identifier_byte(*b)).map_or(bytes.len(), |e| n + e);
                    ends_a_list(bytes, n, end, true, true)
                }
                _ => false,
            },
        };
        let before = bytes[..at].iter().rposition(|b| !b.is_ascii_whitespace()).map(|n| bytes[n]);
        after || matches!(before, None | Some(b'(' | b'[' | b';' | b'/'))
    });
    // `WHERE WHERE`, `WHERE ,`.
    beside
        || memchr::memchr2_iter(b'w', b'W', bytes).any(|at| {
            let where_at = |at: usize| {
                bytes.len() >= at + 5 && bytes[at..at + 5].eq_ignore_ascii_case(b"WHERE") && bytes.get(at + 5).is_none_or(|b| !is_identifier_byte(*b))
            };
            where_at(at) && next(at + 5).is_some_and(|n| bytes[n] == b',' || bytes[n] == b'/' || bytes[n] == b'-' || where_at(n))
        })
}

const OPEN_COMMENT: &str = "unterminated /* comment";

/// What [`normalize_string_literals`] refuses a statement's text with, with
/// its SQLSTATE.
pub fn text_refusal(message: String) -> (&'static str, String) {
    (if message.starts_with(OPEN_COMMENT) { "42601" } else { "22025" }, message)
}

/// Whether `sql` has a backslash that `standard_conforming_strings = off`
/// would read as an escape and this engine does not: one in a string without
/// an `E`, the strings inside a dollar-quoted body too. `true` as well for
/// bodies nested deeper than any that is written by hand.
pub fn backslash_in_plain_string(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    if memchr::memchr(b'\\', bytes).is_none() {
        return false;
    }
    // Text still to be read, and the bodies it is inside of.
    let mut left = vec![(0..bytes.len(), 0usize)];
    while let Some((range, depth)) = left.pop() {
        let text = &bytes[range.clone()];
        let mut i = 0usize;
        while i < text.len() {
            if let Some(end) = skip_comment(text, i) {
                i = end.max(i + 1);
                continue;
            }
            let Some(end) = skip_quoted(text, i) else {
                i += 1;
                continue;
            };
            let end = end.clamp(i + 1, text.len());
            match text[i] {
                b'\'' if !is_escape_string_quote(text, i) && memchr::memchr(b'\\', &text[i..end]).is_some() => return true,
                b'$' if memchr::memchr(b'\\', &text[i..end]).is_some() => {
                    if depth == 8 {
                        return true;
                    }
                    let tag = dollar_tag_len(text, i).unwrap_or(1);
                    let body = i + tag..end.saturating_sub(tag).max(i + tag);
                    left.push((range.start + body.start..range.start + body.end, depth + 1));
                }
                _ => {}
            }
            i = end;
        }
    }
    false
}

/// Rewrites every escape string (`E'…'`) and dollar-quoted string
/// (`$tag$…$tag$`) into the standard string it means, leaving everything else
/// — standard strings, quoted identifiers, comments, `$1` placeholders — byte
/// for byte as it was.
///
/// Borrowed when there is nothing to rewrite, which is nearly every statement.
/// An escape that does not decode — a byte sequence that is not UTF-8, a NUL,
/// a `\u` that names no character — is an error, as it is in PostgreSQL, and
/// so is a comment left open ([`settled_comments`]); see [`text_refusal`].
pub fn normalize_string_literals(sql: &str) -> Result<Cow<'_, str>, String> {
    match settled_comments(sql)? {
        Cow::Borrowed(sql) => literals_normalized(sql),
        Cow::Owned(settled) => literals_normalized(&settled).map(|text| Cow::Owned(text.into_owned())),
    }
}

fn literals_normalized(sql: &str) -> Result<Cow<'_, str>, String> {
    let bytes = sql.as_bytes();
    let text: Cow<'_, str> = if !needs_normalizing(bytes) {
        zone_free_timestamp_literals(sql)
    } else {
        escapes_resolved(sql).map(|out| match zone_free_timestamp_literals(&out) {
            Cow::Borrowed(_) => Cow::Owned(out),
            Cow::Owned(rewritten) => Cow::Owned(rewritten),
        })?
    };
    Ok(match glued_quoted_names_spaced(&text) {
        Some(spaced) => Cow::Owned(spaced),
        None => text,
    })
}

/// A word glued to a quoted name, `WHERE"tablename"=$1` (Grafana's index
/// check), or a quoted name glued to a word, `"a"AND`: two tokens to
/// PostgreSQL's lexer, one run of text to every scanner here that looks for
/// ` WHERE `, which made it a syntax error. A space between them changes
/// nothing PostgreSQL reads. `U&"…"` is left alone (the `&` is no word), and
/// nothing inside a string, quoted name or comment is touched. `None` when
/// there is nothing to space.
fn glued_quoted_names_spaced(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    if memchr::memchr(b'"', bytes).is_none() {
        return None;
    }
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            let end = end.max(i + 1);
            if bytes[i] == b'"' {
                let glued_before = i > 0 && word(bytes[i - 1]);
                let glued_after = end < bytes.len() && word(bytes[end]) && bytes[end - 1] == b'"';
                if glued_before || glued_after {
                    let o = out.get_or_insert_with(|| String::with_capacity(sql.len() + 8));
                    o.push_str(&sql[copied..i]);
                    if glued_before {
                        o.push(' ');
                    }
                    o.push_str(&sql[i..end]);
                    if glued_after {
                        o.push(' ');
                    }
                    copied = end;
                }
            }
            i = end;
            continue;
        }
        i += 1;
    }
    let mut o = out?;
    o.push_str(&sql[copied..]);
    Some(o)
}

/// [`normalize_string_literals`]'s escape and dollar-quote rewrite.
fn escapes_resolved(sql: &str) -> Result<String, String> {
    let bytes = sql.as_bytes();

    let mut out = String::with_capacity(sql.len() + 8);
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        // Jump to the next byte that can open anything.
        match memchr::memchr3(b'\'', b'$', b'"', &bytes[i..]) {
            Some(p) => {
                // A comment can hide a quote; find whether one opens first.
                let next = i + p;
                if let Some(c) = first_comment_start(bytes, i, next) {
                    i = skip_comment(bytes, c).expect("a comment opens here");
                    continue;
                }
                i = next;
            }
            None => break,
        }
        match bytes[i] {
            b'\'' if is_escape_string_quote(bytes, i) => {
                let Some(end) = terminated_escape_literal_end(bytes, i) else {
                    // Unterminated: left for the parser to report.
                    i = bytes.len();
                    continue;
                };
                let body = &bytes[i + 1..end - 1];
                let decoded = decode_escape_body(body)?;
                // Drop the `E` already copied with the run before the quote.
                out.push_str(&sql[copied..i - 1]);
                push_standard_literal(&mut out, &decoded);
                i = end;
                copied = end;
            }
            b'\'' => i = string_literal_end(bytes, i, false),
            b'"' => i = quoted_end(bytes, i, b'"'),
            b'$' => {
                let opens = i == 0 || !is_identifier_byte(bytes[i - 1]);
                match opens.then(|| dollar_tag_len(bytes, i)).flatten() {
                    Some(tag_len) => {
                        let tag = &bytes[i..i + tag_len];
                        let body_start = i + tag_len;
                        match memchr::memmem::find(&bytes[body_start..], tag) {
                            Some(p) => {
                                let body = &sql[body_start..body_start + p];
                                out.push_str(&sql[copied..i]);
                                push_standard_literal(&mut out, body);
                                i = body_start + p + tag_len;
                                copied = i;
                            }
                            // Unterminated: left as written.
                            None => i = bytes.len(),
                        }
                    }
                    None => i += 1,
                }
            }
            _ => i += 1,
        }
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}

/// Every string literal the statement types as `timestamp` or `timestamptz`
/// (`'…'::timestamptz`, `TIMESTAMP '…'`, `CAST('…' AS timestamp with time
/// zone)`, a precision allowed) whose text carries a zone, rewritten with no
/// zone left to read two ways and the same meaning: the wall-clock time for
/// `timestamp`, which discards the zone, and the UTC time with `+00` for
/// `timestamptz`, which converts by it (the session time zone is UTC).
///
/// The two types read the same text differently, and the cast or type name
/// that says which does not reach every reader of the literal: the write path
/// drops a cast on a literal, the predicate rewrite drops one before the
/// tokenizer sees it, the typed-literal prefix is stripped before a value is
/// encoded, and the evaluator's casts name one storage type for both. So a
/// row written with `'… 10:00+02'::timestamptz` into a `timestamp` column was
/// stored as 10:00 (PostgreSQL: 08:00) and a predicate spelled the same way
/// looked for something else. With no zone left, every reader agrees.
///
/// Borrowed when the statement has no such literal: the cheap test is that
/// it never mentions `timestamp`.
pub fn zone_free_timestamp_literals(sql: &str) -> Cow<'_, str> {
    typed_timestamp_literals(sql, &zone_free)
}

/// `sql` with each `'now'` it types as a `timestamp` or `timestamptz` written
/// as the running statement's time, for a text that is kept or run again
/// elsewhere: a view's query, a write sent to another node.
pub(crate) fn typed_now_as_instants(sql: &str) -> Cow<'_, str> {
    if crate::core::statement_clock::front_end() {
        return Cow::Borrowed(sql);
    }
    typed_timestamp_literals(sql, &|body, with_zone| {
        crate::core::date_input::is_now(body).then(|| {
            let us = crate::core::statement_clock::transaction_us();
            if with_zone {
                crate::core::value_codec::show_timestamptz_us(us)
            } else {
                crate::core::value_codec::format_timestamp_us(crate::core::session_zone::current().to_local(us))
            }
        })
    })
}

/// `sql` with the text of each literal typed `timestamp` or `timestamptz`
/// replaced by what `read` makes of it, told whether the type has a zone;
/// `None` leaves the literal as written.
fn typed_timestamp_literals<'a>(sql: &'a str, read: &dyn Fn(&str, bool) -> Option<String>) -> Cow<'a, str> {
    let bytes = sql.as_bytes();
    if !contains_ignore_ascii_case(sql, b"timestamp") {
        return Cow::Borrowed(sql);
    }
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let Some(p) = memchr::memchr3(b'\'', b'"', b'$', &bytes[i..]).map(|p| i + p) else {
            break;
        };
        if let Some(c) = first_comment_start(bytes, i, p) {
            i = skip_comment(bytes, c).expect("a comment opens here");
            continue;
        }
        i = p;
        if bytes[i] != b'\'' || is_escape_string_quote(bytes, i) {
            i = skip_quoted(bytes, i).unwrap_or(i + 1);
            continue;
        }
        let end = string_literal_end(bytes, i, false);
        if end > bytes.len() || end < i + 2 || bytes[end - 1] != b'\'' {
            break;
        }
        let body = &sql[i + 1..end - 1];
        let zoned = (!body.contains('\''))
            .then(|| timestamp_type_of_literal(sql, i, end))
            .flatten()
            .and_then(|with_zone| read(body, with_zone));
        if let Some(text) = zoned {
            let o = out.get_or_insert_with(|| String::with_capacity(sql.len()));
            o.push_str(&sql[copied..i + 1]);
            o.push_str(&text);
            copied = end - 1;
        }
        i = end;
    }
    match out {
        None => Cow::Borrowed(sql),
        Some(mut o) => {
            o.push_str(&sql[copied..]);
            Cow::Owned(o)
        }
    }
}

/// The number inside `text` when `text` is only a number in parentheses,
/// `(0098)` or `((1e1))`: the constant as written, without them.
pub fn parenthesised_number(text: &str) -> Option<&str> {
    let mut inner = text.trim();
    let mut stripped = false;
    while let Some(rest) = inner.strip_prefix('(').and_then(|r| r.strip_suffix(')')) {
        inner = rest.trim();
        stripped = true;
    }
    (stripped && !inner.contains(['(', ')']) && crate::pg_params::is_numeric_literal(inner)).then_some(inner)
}

/// Whether `text` holds a string literal that reads as a timestamp with a
/// zone in it (`'… 09:00+05'`): one that `timestamp` and `timestamptz` read as
/// two different values.
pub fn has_zoned_timestamp_literal(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while let Some(p) = memchr::memchr(b'\'', &bytes[i..]).map(|p| i + p) {
        let end = string_literal_end(bytes, p, is_escape_string_quote(bytes, p));
        if end >= p + 2 {
            let body = &text[p + 1..end - 1];
            if zone_free(body, true).is_some() {
                return true;
            }
        }
        i = end.max(p + 1);
        if i >= bytes.len() {
            break;
        }
    }
    false
}

/// `sql` with each bare literal that is read as a `timestamptz` given the
/// offset it has in the current zone: one cast to it, and one compared with a
/// column `is_instant` says is one (`w >= '…'`, `'…' < w`, `BETWEEN`, `IN`,
/// `IS DISTINCT FROM`). PostgreSQL reads such a constant when a default, a
/// check or a view is declared, so it means one instant whichever session
/// uses it; kept as text it was read again in each session's zone.
pub(crate) fn literals_as_instants<'a>(sql: &'a str, is_instant: &dyn Fn(&str) -> bool) -> Cow<'a, str> {
    literals_as_instants_at(sql, &|name, _| is_instant(name))
}

/// [`literals_as_instants`], where what a column's name means depends on
/// where in `sql` the literal compared with it stands.
pub(crate) fn literals_as_instants_at<'a>(sql: &'a str, is_instant: &dyn Fn(&str, usize) -> bool) -> Cow<'a, str> {
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let Some(p) = memchr::memchr3(b'\'', b'"', b'$', &bytes[i..]).map(|p| i + p) else {
            break;
        };
        if let Some(c) = first_comment_start(bytes, i, p) {
            i = skip_comment(bytes, c).expect("a comment opens here");
            continue;
        }
        i = p;
        if bytes[i] != b'\'' || is_escape_string_quote(bytes, i) {
            i = skip_quoted(bytes, i).unwrap_or(i + 1);
            continue;
        }
        let end = string_literal_end(bytes, i, false);
        if end > bytes.len() || end < i + 2 || bytes[end - 1] != b'\'' {
            break;
        }
        let instant = || match timestamp_type_of_literal(sql, i, end) {
            Some(with_zone) => with_zone,
            None if sql[end..].trim_start().starts_with("::") => false,
            None => column_compared(sql, i, end).is_some_and(|name| is_instant(name, i)),
        };
        if let Some(text) = bare_timestamp_as_instant(&sql[i + 1..end - 1]).filter(|_| instant()) {
            let o = out.get_or_insert_with(|| String::with_capacity(sql.len() + 8));
            o.push_str(&sql[copied..i + 1]);
            o.push_str(&text);
            copied = end - 1;
        }
        i = end;
    }
    match out {
        None => Cow::Borrowed(sql),
        Some(mut o) => {
            o.push_str(&sql[copied..]);
            Cow::Owned(o)
        }
    }
}

/// `body`, a timestamp written with no zone, as the instant it names in the
/// current zone; `None` for one with a zone and for any other text.
pub(crate) fn bare_timestamp_as_instant(body: &str) -> Option<String> {
    let trimmed = body.trim();
    let dated = trimmed.len() >= 8 && trimmed.starts_with(|c: char| c.is_ascii_digit()) && trimmed.contains('-');
    let time = trimmed.find([' ', 'T']).map_or("", |at| &trimmed[at..]);
    let bare = if dated {
        !trimmed.contains(['+', 'Z', 'z']) && !time.contains('-')
    } else {
        // `Jan 2 2024 10:00`, `20240102 10:00`, `1/2/2024`.
        crate::core::date_input::is_wall_clock(trimmed)
    };
    if !bare {
        return None;
    }
    crate::core::value_codec::parse_timestamp_us(trimmed).map(crate::core::value_codec::show_timestamptz_us)
}

/// The name of the column the literal at `start..end` is compared with, as
/// the last part of what is written (`t.w` is `w`); `None` when what stands
/// beside it is not a plain column.
fn column_compared(sql: &str, start: usize, end: usize) -> Option<&str> {
    fn without_word<'t>(text: &'t str, word: &str) -> Option<&'t str> {
        let text = text.trim_end();
        let at = text.len().checked_sub(word.len())?;
        let whole = text.is_char_boundary(at)
            && text[at..].eq_ignore_ascii_case(word)
            && (at == 0 || !is_identifier_byte(text.as_bytes()[at - 1]));
        whole.then(|| &text[..at])
    }
    fn without_not(text: &str) -> &str {
        without_word(text, "NOT").unwrap_or(text)
    }
    fn operator_end(b: u8) -> bool {
        matches!(b, b'<' | b'>' | b'=' | b'!')
    }
    fn name_ending(text: &str) -> Option<&str> {
        let mut text = text.trim_end();
        while let Some(inner) = text.strip_suffix(')') {
            let open = inner.rfind('(')?;
            // `f(w)` is not the column.
            if inner[..open].trim_end().bytes().last().is_some_and(|b| is_identifier_byte(b) || b == b'"') {
                return None;
            }
            text = inner[open + 1..].trim_end();
        }
        let bytes = text.as_bytes();
        let (name, mut at) = if let Some(inner) = text.strip_suffix('"') {
            let open = inner.rfind('"')?;
            (&inner[open + 1..], open)
        } else {
            let at = bytes.iter().rposition(|b| !is_identifier_byte(*b)).map_or(0, |p| p + 1);
            (&text[at..], at)
        };
        while at > 0 && bytes[at - 1] == b'.' {
            at -= 1;
            at = match text[..at].strip_suffix('"') {
                Some(inner) => inner.rfind('"')?,
                None => bytes[..at].iter().rposition(|b| !is_identifier_byte(*b)).map_or(0, |p| p + 1),
            };
        }
        let part_of_more = text[..at].trim_end().bytes().last().is_some_and(|b| matches!(b, b'+' | b'-' | b'*' | b'/' | b'|' | b':' | b'%'));
        (!name.is_empty() && !part_of_more).then_some(name)
    }
    let before = sql[..start].trim_end();
    let mut operand = None;
    if before.bytes().last().is_some_and(operator_end) {
        operand = Some(before.trim_end_matches(['<', '>', '=', '!']));
    } else if let Some(rest) = without_word(before, "BETWEEN")
        .or_else(|| without_word(before, "SYMMETRIC").and_then(|b| without_word(b, "BETWEEN")))
    {
        operand = Some(without_not(rest));
    } else if let Some(rest) = without_word(before, "FROM").and_then(|b| without_word(b, "DISTINCT")) {
        operand = without_word(without_not(rest), "IS");
    } else if let Some(rest) = without_word(before, "AND") {
        // The upper bound: the lower one is a literal just before it.
        let low = rest.trim_end();
        if let Some(open) = low.strip_suffix('\'').and_then(|l| l.rfind('\'')) {
            let head = &low[..open];
            operand = without_word(head, "BETWEEN")
                .or_else(|| without_word(head, "SYMMETRIC").and_then(|b| without_word(b, "BETWEEN")))
                .map(without_not);
        }
    } else if before.ends_with(['(', ',', '[']) {
        // A list: back over its other literals to what opens it.
        let mut list = before;
        while let Some(rest) = list.strip_suffix(',') {
            list = rest.trim_end();
            list = match list.strip_suffix('\'').and_then(|l| l.rfind('\'')) {
                Some(open) => list[..open].trim_end(),
                None => return None,
            };
        }
        operand = if let Some(rest) = list.strip_suffix('(') {
            without_word(rest, "IN").map(without_not)
        } else if let Some(rest) = list.strip_suffix('[') {
            without_word(rest, "ARRAY")
                .and_then(|r| r.trim_end().strip_suffix('('))
                .and_then(|r| without_word(r, "ANY").or_else(|| without_word(r, "ALL")))
                .map(|r| r.trim_end().trim_end_matches(['<', '>', '=', '!']))
        } else {
            None
        };
    }
    if let Some(name) = operand.and_then(name_ending) {
        return Some(name);
    }
    // `'…' <= w`.
    let after = sql[end..].trim_start();
    let right = after.trim_start_matches(['<', '>', '=', '!']);
    if right.len() == after.len() {
        return None;
    }
    let right = right.trim_start();
    let mut stop = 0usize;
    let bytes = right.as_bytes();
    while stop < bytes.len() && (is_identifier_byte(bytes[stop]) || matches!(bytes[stop], b'.' | b'"')) {
        stop += 1;
    }
    let more = right[stop..].trim_start();
    if more.starts_with(['(', '+', '-', '*', '/', '|', ':', '%']) {
        return None;
    }
    name_ending(&right[..stop])
}

/// `body` with its zone resolved away, or `None` when it has none to resolve
/// (or is not a timestamp, or would not read back as the same instant).
fn zone_free(body: &str, with_zone: bool) -> Option<String> {
    use crate::core::value_codec::{format_timestamp_us, parse_timestamp_local_us, parse_timestamp_us, show_timestamptz_us};
    // Read when the statement runs, as `now()` is: here, before the
    // statement has its clock, it would be another time.
    if crate::core::date_input::is_now(body) {
        return None;
    }
    let (utc, wall) = (parse_timestamp_us(body)?, parse_timestamp_local_us(body)?);
    if utc == wall {
        return None;
    }
    let us = if with_zone { utc } else { wall };
    // A `timestamptz` keeps an explicit offset, which every reader takes as
    // the same instant and which is how PostgreSQL shows it as text: written
    // into a text column, `'… 10:00+02'::timestamptz` is `… 08:00:00+00`.
    let (text, back) = if with_zone {
        let text = show_timestamptz_us(us);
        let back = parse_timestamp_us(&text);
        (text, back)
    } else {
        let text = format_timestamp_us(us);
        let back = parse_timestamp_local_us(&text);
        (text, back)
    };
    (text != body && back == Some(us)).then_some(text)
}

/// Whether the literal at `start..end` is typed `timestamptz` (`Some(true)`)
/// or `timestamp` (`Some(false)`) by a cast after it, a type name before it,
/// or `CAST(… AS …)` around it; `None` when it is not typed either way.
fn timestamp_type_of_literal(sql: &str, start: usize, end: usize) -> Option<bool> {
    let after = sql[end..].trim_start();
    // `('…')::timestamp`, `(('…'))::timestamp`: a literal alone in
    // parentheses (not a call's argument, `f('…')::timestamp`), cast as one.
    let (mut inner_after, mut inner_before) = (after, sql[..start].trim_end());
    while let (Some(rest), Some(open)) = (inner_after.strip_prefix(')'), inner_before.strip_suffix('(')) {
        let open = open.trim_end();
        if open.as_bytes().last().is_some_and(|b| is_identifier_byte(*b)) {
            break;
        }
        (inner_after, inner_before) = (rest.trim_start(), open);
        if let Some(cast) = inner_after.strip_prefix("::") {
            return timestamp_type_at(cast.trim_start()).map(|(tz, _)| tz);
        }
    }
    if let Some(cast) = after.strip_prefix("::") {
        return timestamp_type_at(cast.trim_start()).map(|(tz, _)| tz);
    }
    let before = sql[..start].trim_end();
    if let Some(open) = before.strip_suffix('(') {
        let head = open.trim_end();
        let cast_word = head.len() >= 4 && head.as_bytes()[head.len() - 4..].eq_ignore_ascii_case(b"CAST");
        let word_start = head.len().saturating_sub(4);
        let bounded = word_start == 0 || !is_identifier_byte(head.as_bytes()[word_start - 1]);
        if cast_word && bounded {
            let rest = after;
            let as_word = rest.get(..2).is_some_and(|w| w.eq_ignore_ascii_case("AS"))
                && rest.as_bytes().get(2).is_some_and(|b| !is_identifier_byte(*b));
            if as_word {
                return timestamp_type_at(rest[2..].trim_start()).map(|(tz, _)| tz);
            }
        }
        return None;
    }
    timestamp_type_before(before)
}

/// A timestamp type name at the start of `text`: whether it carries a zone,
/// and its length. `timestamptz`, `timestamp`, either with a `(p)`, and
/// `timestamp[(p)] with[out] time zone`.
fn timestamp_type_at(text: &str) -> Option<(bool, usize)> {
    let word = |t: &str, w: &str| {
        t.get(..w.len()).is_some_and(|h| h.eq_ignore_ascii_case(w))
            && t.as_bytes().get(w.len()).is_none_or(|b| !is_identifier_byte(*b))
    };
    let precision = |t: &str| -> usize {
        let rest = t.trim_start();
        let lead = t.len() - rest.len();
        match rest.strip_prefix('(') {
            Some(inner) => match inner.find(')') {
                Some(close) if inner[..close].trim().bytes().all(|b| b.is_ascii_digit()) => lead + 1 + close + 1,
                _ => 0,
            },
            None => 0,
        }
    };
    if word(text, "timestamptz") {
        let n = "timestamptz".len();
        return Some((true, n + precision(&text[n..])));
    }
    if !word(text, "timestamp") {
        return None;
    }
    let mut n = "timestamp".len();
    n += precision(&text[n..]);
    let rest = &text[n..];
    let words: Vec<&str> = rest.split_whitespace().take(3).collect();
    let zone = |kind: &str| {
        words.len() == 3
            && words[0].eq_ignore_ascii_case(kind)
            && words[1].eq_ignore_ascii_case("time")
            && words[2].len() >= 4
            && words[2].as_bytes()[..4].eq_ignore_ascii_case(b"zone")
            && words[2].as_bytes().get(4).is_none_or(|b| !is_identifier_byte(*b))
    };
    if zone("with") {
        return Some((true, n));
    }
    Some((false, n))
}

/// A timestamp type name ending `before` (whitespace-trimmed), the type of a
/// typed literal `TIMESTAMP '…'`: whether it carries a zone.
fn timestamp_type_before(before: &str) -> Option<bool> {
    // The last few words, read backwards: identifier runs, with a `(p)`
    // precision folded into the word before it.
    let b = before.as_bytes();
    let mut words: Vec<String> = Vec::new();
    let mut k = b.len();
    let mut first_at = k;
    while words.len() < 4 && k > 0 {
        while k > 0 && b[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        let mut stop = k;
        if k > 0 && b[k - 1] == b')' {
            let mut j = k - 1;
            while j > 0 && (b[j - 1].is_ascii_digit() || b[j - 1] == b' ') {
                j -= 1;
            }
            if j == 0 || b[j - 1] != b'(' {
                break;
            }
            stop = j - 1;
            while stop > 0 && b[stop - 1].is_ascii_whitespace() {
                stop -= 1;
            }
        }
        let mut j = stop;
        while j > 0 && is_identifier_byte(b[j - 1]) {
            j -= 1;
        }
        if j == stop {
            break;
        }
        words.push(before[j..stop].to_ascii_lowercase());
        first_at = j;
        k = j;
    }
    words.reverse();
    // The type must be a word of its own: not a qualified name (`t.timestamp`),
    // a quoted identifier, or the tail of a cast (`x::timestamp '…'`).
    let lead = |at: usize| at == 0 || !matches!(b[at - 1], b'.' | b'"' | b':');
    let ty = |w: &str| match w {
        "timestamptz" => Some(true),
        "timestamp" => Some(false),
        _ => None,
    };
    let n = words.len();
    if n >= 4 && words[n - 2] == "time" && words[n - 1] == "zone" && ty(&words[n - 4]) == Some(false) {
        // `first_at` is where the earliest word read starts; with four words
        // read that is the type's.
        if n == 4 && !lead(first_at) {
            return None;
        }
        return match words[n - 3].as_str() {
            "with" => Some(true),
            "without" => Some(false),
            _ => None,
        };
    }
    let last = words.last()?;
    // The last word's start: the text before it must let it stand alone.
    let last_start = {
        let trimmed = before.trim_end();
        let tb = trimmed.as_bytes();
        let mut j = tb.len();
        if j > 0 && tb[j - 1] == b')' {
            while j > 0 && tb[j - 1] != b'(' {
                j -= 1;
            }
            j = j.saturating_sub(1);
            while j > 0 && tb[j - 1].is_ascii_whitespace() {
                j -= 1;
            }
        }
        while j > 0 && is_identifier_byte(tb[j - 1]) {
            j -= 1;
        }
        j
    };
    if !lead(last_start) {
        return None;
    }
    ty(last)
}

/// [`string_literal_end`] for an escape string, `None` when it never closes.
fn terminated_escape_literal_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    loop {
        i += memchr::memchr2(b'\'', b'\\', &bytes[i..])?;
        if bytes[i] == b'\\' {
            i += 2;
            if i > bytes.len() {
                return None;
            }
            continue;
        }
        if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
            continue;
        }
        return Some(i + 1);
    }
}

/// Cheap pre-check: is there any `E'` or `$tag$` at all? A false positive only
/// costs the full pass.
fn needs_normalizing(bytes: &[u8]) -> bool {
    for p in memchr::memchr2_iter(b'\'', b'$', bytes) {
        match bytes[p] {
            b'\'' if is_escape_string_quote(bytes, p) => return true,
            b'$' if (p == 0 || !is_identifier_byte(bytes[p - 1]))
                && dollar_tag_len(bytes, p).is_some() =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

/// The first `--` or `/*` in `bytes[from..to]`, if any.
fn first_comment_start(bytes: &[u8], from: usize, to: usize) -> Option<usize> {
    let window = &bytes[from..to];
    let mut at = 0usize;
    while let Some(p) = memchr::memchr2(b'-', b'/', &window[at..]) {
        let k = from + at + p;
        if skip_comment(bytes, k).is_some() {
            return Some(k);
        }
        at += p + 1;
    }
    None
}

/// `'` + `body` with every quote doubled + `'`.
fn push_standard_literal(out: &mut String, body: &str) {
    out.reserve(body.len() + 2);
    out.push('\'');
    let mut start = 0usize;
    for at in memchr::memchr_iter(b'\'', body.as_bytes()) {
        out.push_str(&body[start..=at]);
        out.push('\'');
        start = at + 1;
    }
    out.push_str(&body[start..]);
    out.push('\'');
}

/// Decodes the body of an escape string the way PostgreSQL does: `\b \f \n \r
/// \t`, octal `\o`–`\ooo`, hex `\xh`–`\xhh`, `\uXXXX` and `\UXXXXXXXX`
/// (surrogate pairs combined), `''` as one quote, and any other escaped
/// character as itself.
fn decode_escape_body(body: &[u8]) -> Result<String, String> {
    let mut out: Vec<u8> = Vec::with_capacity(body.len());
    let mut i = 0usize;
    let hex = |b: u8| (b as char).to_digit(16);
    while i < body.len() {
        let b = body[i];
        if b == b'\'' {
            // Only a doubled quote can sit inside the body.
            out.push(b'\'');
            i += 2;
            continue;
        }
        if b != b'\\' {
            out.push(b);
            i += 1;
            continue;
        }
        let Some(&e) = body.get(i + 1) else {
            out.push(b'\\');
            break;
        };
        i += 2;
        match e {
            b'b' => out.push(0x08),
            b'f' => out.push(0x0c),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'0'..=b'7' => {
                let mut v = u32::from(e - b'0');
                let mut n = 1;
                while n < 3 && i < body.len() && (b'0'..=b'7').contains(&body[i]) {
                    v = v * 8 + u32::from(body[i] - b'0');
                    i += 1;
                    n += 1;
                }
                out.push((v & 0xff) as u8);
            }
            b'x' if body.get(i).and_then(|b| hex(*b)).is_some() => {
                let mut v = hex(body[i]).unwrap();
                i += 1;
                if let Some(d) = body.get(i).and_then(|b| hex(*b)) {
                    v = v * 16 + d;
                    i += 1;
                }
                out.push(v as u8);
            }
            b'u' | b'U' => {
                let width = if e == b'u' { 4 } else { 8 };
                let mut code = read_hex(body, i, width)
                    .ok_or_else(|| "invalid Unicode escape: \\u needs 4 hex digits, \\U 8".to_string())?;
                i += width;
                if (0xD800..0xDC00).contains(&code) {
                    // A high surrogate must be followed by `\uDC00`–`\uDFFF`.
                    let low = (body.get(i) == Some(&b'\\') && body.get(i + 1) == Some(&b'u'))
                        .then(|| read_hex(body, i + 2, 4))
                        .flatten()
                        .filter(|l| (0xDC00..0xE000).contains(l))
                        .ok_or_else(|| "invalid Unicode surrogate pair".to_string())?;
                    i += 6;
                    code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                }
                let c = char::from_u32(code)
                    .ok_or_else(|| format!("invalid Unicode escape value {:#x}", code))?;
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
            other => out.push(other),
        }
    }
    if out.contains(&0) {
        return Err("invalid byte sequence for encoding \"UTF8\": 0x00".to_string());
    }
    String::from_utf8(out).map_err(|e| {
        format!(
            "invalid byte sequence for encoding \"UTF8\" in an escape string at byte {}",
            e.utf8_error().valid_up_to()
        )
    })
}

fn read_hex(body: &[u8], at: usize, width: usize) -> Option<u32> {
    let digits = body.get(at..at + width)?;
    let mut v = 0u32;
    for d in digits {
        v = v * 16 + (*d as char).to_digit(16)?;
    }
    Some(v)
}

#[cfg(test)]
mod tests {
    /// Found wherever it is, whichever of its bytes leads the search, and
    /// never read past either end of the text.
    /// A check reads the first words where the parser reads them: comments
    /// nest, and one left open has none after it.
    #[test]
    fn leading_comments_end_as_the_parser_ends_them() {
        for (sql, rest) in [
            ("/* /* */ DROP TABLE t", ""),
            ("/* /* */ DROP */ TABLE t", "TABLE t"),
            ("-- note\rSELECT 2", "SELECT 2"),
            ("/* a /* b */ c */ DROP TABLE t", "DROP TABLE t"),
            ("-- note\n  /* a */SELECT 1", "SELECT 1"),
            ("/**/x", "x"),
            ("/*/ */x", "x"),
            ("/* open", ""),
            ("-- open", ""),
            ("-1", "-1"),
            ("/", "/"),
            ("", ""),
        ] {
            assert_eq!(super::after_leading_comments(sql), rest, "{sql}");
        }
    }

    #[test]
    fn comments_enter_in_one_form() {
        use super::{normalize_string_literals, settled_comments};
        for (sql, settled) in [
            ("DELETE FROM t -- it is\rWHERE id = 1", "DELETE FROM t -- it is\nWHERE id = 1"),
            ("DELETE FROM t -- it is\r\nWHERE id = 1", "DELETE FROM t -- it is\r\nWHERE id = 1"),
            ("SELECT /* a /* b */ c */ 1", "SELECT /* a    b    c */ 1"),
            ("SELECT /*/**/*/ 1", "SELECT /*    */ 1"),
            ("SELECT '/* ' /* é */, \"--\r\", $a$ /* $a$, E'\\'/*', 5 /2", "SELECT '/* ' /* é */, \"--\r\", $a$ /* $a$, E'\\'/*', 5 /2"),
            ("SELECT 1 -- /* ", "SELECT 1 -- /* "),
        ] {
            assert_eq!(settled_comments(sql).as_deref(), Ok(settled), "{sql:?}");
        }
        assert!(settled_comments("SELECT 1 /*/").is_err());
        assert!(settled_comments("DELETE FROM t WHERE id = 1 /* OR '*/").is_ok());
        for open in ["DELETE FROM t /* WHERE id = 1", "/* /* */ DROP TABLE t", "SELECT 1 /*"] {
            let refused = normalize_string_literals(open).map(|t| t.into_owned());
            let (code, message) = super::text_refusal(refused.unwrap_err());
            assert_eq!(code, "42601", "{open}");
            assert!(message.starts_with("unterminated /* comment at or near \"/*"), "{message}");
        }
        let long = format!("INSERT INTO t VALUES {}(1, 'x') /* open", "(1, '2026-01-01/*'), ".repeat(400));
        assert!(settled_comments(&long).is_err());
        assert_eq!(super::text_refusal(normalize_string_literals("SELECT E'\\0'").unwrap_err()).0, "22025");
    }

    #[test]
    fn a_comma_between_nothing_is_out_of_place() {
        for (sql, word) in [
            ("DELETE FROM t WHERE id = 1,", ""),
            ("DELETE FROM t WHERE id = 1, ;", ";"),
            ("DELETE FROM t WHERE id = 1, RETURNING id", "RETURNING"),
            ("WITH q AS (UPDATE t SET v = 9, WHERE id = 1 RETURNING id) SELECT 1", "WHERE"),
            ("DELETE FROM t WHERE , id = 1", ","),
            ("DELETE FROM t WHERE WHERE id = 1", "WHERE"),
            ("DELETE FROM t where\n/* n */ where id = 1", "where"),
            ("DELETE FROM t WHERE id IN (3,,1)", ","),
            ("DELETE FROM t WHERE id IN (3, /* n */ , 1)", ","),
            ("DELETE FROM t WHERE id IN (3, -- n\n)", ")"),
            ("DELETE FROM t WHERE id IN (1,)", ")"),
            ("DELETE FROM t WHERE id IN ( ,1)", ","),
            ("DELETE FROM t WHERE id = ANY(ARRAY[1,])", "]"),
            ("UPDATE t SET v = 9, WHERE id = 1", "WHERE"),
            ("SELECT id, FROM t", "FROM"),
            ("CREATE VIEW v AS SELECT id, FROM t", "FROM"),
            ("SELECT id,, v FROM t", ","),
            ("SELECT id FROM t, ORDER BY id", "ORDER"),
            ("SELECT 1; SELECT 2,", ""),
            ("KV SET a 1,,2; DELETE FROM t WHERE id IN (1,)", ")"),
            ("INSERT INTO t VALUES (7,)", ")"),
        ] {
            let said = match word {
                "" => "syntax error at end of input".to_string(),
                word => format!("syntax error at or near \"{word}\""),
            };
            assert_eq!(super::out_of_place(sql), Some(("42601", said)), "{sql}");
        }
        for sql in [
            "",
            "SELECT 1",
            "SELECT 'a,,b', '(,)', \"c,)\", $$ x,, $$, $1 FROM t WHERE a IN (1, 2) -- x,,",
            "SELECT * FROM t WHERE id IN ()",
            "SELECT a -- first\n , b /* second */ , c FROM t",
            "SELECT a /* ,, */ FROM t WHERE -1 < a",
            "SELECT 1, -1, /* n */ 2",
            "CREATE TABLE mails (id int, from text, where text)",
            "INSERT INTO mails (id, from, to) VALUES (1, 'a', 'b')",
            "SELECT id, from FROM mails",
            "SELECT m.where, 1 AS where, from_day, order_by, group_id, orders.id FROM m, orders, wheres WHERE wheres.a = 1",
            "SELECT count(*), ROW(), f() FROM t GROUP BY GROUPING SETS ((a), ())",
            "KV SET a,,b 1",
            "SELECT 1; /* n */ KV SET a 'x;',,b; SELECT 2",
            "SELECT 'a'; SELECT a[1:2], '{1,,}' FROM t",
        ] {
            assert_eq!(super::out_of_place(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_backslash_that_would_be_an_escape_is_found() {
        use super::backslash_in_plain_string as found;
        for sql in ["DELETE FROM t WHERE s = 'a\\' OR true; --'", "SELECT 'a', 'b\\n'", "DO $$ BEGIN PERFORM 'a\\'; END $$", "SELECT $a$ $b$ '\\' $b$ $a$"] {
            assert!(found(sql), "{sql}");
        }
        for sql in ["SELECT 'a'", "SELECT E'a\\n', e'\\''", "SELECT 1 -- 'a\\'\n", "SELECT 1 /* 'a\\' */", "DO $$ BEGIN PERFORM E'a\\n'; END $$", "SELECT \"a\\b\""] {
            assert!(!found(sql), "{sql}");
        }
    }

    #[test]
    fn a_schema_change_is_read_without_its_comments() {
        for (sql, plain) in [
            ("/* n */ ALTER TABLE t ADD a int", "ALTER TABLE t ADD a int"),
            ("DROP/* n */TABLE t", "DROP TABLE t"),
            ("DROP /* n */ TABLE t", "DROP TABLE t"),
            ("drop\n  table t", "drop table t"),
            ("DROP TABLE -- n\n IF  EXISTS t -- n", "DROP TABLE IF EXISTS t"),
            ("ALTER TABLE t -- n\n ADD a text DEFAULT '-- /* n'", "ALTER TABLE t \n ADD a text DEFAULT '-- /* n'"),
            ("CREATE TABLE é /* n */ (a int)", "CREATE TABLE é (a int)"),
            ("ALTER TABLE t /* open", "ALTER TABLE t"),
        ] {
            assert_eq!(super::plain_schema_change(sql).as_deref(), Some(plain), "{sql}");
        }
        for sql in ["DROP TABLE t", "CREATE VIEW v AS\n SELECT  1", "/* n */ SELECT 1", "DROPS  TABLE", "DROP", "", "COMMENT  ON TABLE t IS '/* n */'"] {
            assert_eq!(super::plain_schema_change(sql), None, "{sql}");
        }
    }

    #[test]
    fn contains_ignore_ascii_case_finds_the_needle_anywhere() {
        for (text, needle, found) in [
            ("indkey", "INDKEY", true),
            ("x.indkey::text", "indkey", true),
            ("pg_index", "indkey", false),
            ("indke", "indkey", false),
            ("ndkey", "indkey", false),
            ("USING INDEX", "using index", true),
            ("using  index", "using index", false),
            ("a::b", "::", true),
            ("z", "z", true),
            ("", "z", false),
            ("partattrs", "partattrs", true),
            ("xxpartattr", "partattrs", false),
            ("é_indkeyé", "INDKEY", true),
            ("x", "", false),
            ("", "", false),
        ] {
            assert_eq!(contains_ignore_ascii_case(text, needle.as_bytes()), found, "{needle} in {text}");
        }
    }

    #[test]
    fn a_subquery_reading_an_outer_relation_is_correlated() {
        use super::reads_outer_labels;
        assert!(reads_outer_labels(r#" SELECT "cls"."oid" FROM "pg_catalog"."pg_class" AS "cls" WHERE "cls"."relname" = "columns"."table_name" "#));
        assert!(reads_outer_labels("SELECT id FROM ua3 WHERE ua3.user_id = u.id ORDER BY ua3.created DESC LIMIT 1"));
        assert!(!reads_outer_labels("SELECT oid FROM pg_class WHERE relname = 'pg_class'"));
        assert!(!reads_outer_labels("SELECT c.oid FROM pg_catalog.pg_class c WHERE c.relname = 'x'"));
    }

    #[test]
    fn an_update_from_an_inner_join_is_the_comma_form() {
        use super::write_from_inner_joins;
        assert_eq!(
            write_from_inner_joins(r#"UPDATE "t" SET "o" = u."id" FROM "a" m JOIN "u" u ON m."r" = 'x:' || u."id" WHERE m."id" = "t"."id" AND "t"."s" = 'user'"#).as_deref(),
            Some(r#"UPDATE "t" SET "o" = u."id" FROM "a" m, "u" u WHERE (m."r" = 'x:' || u."id") AND (m."id" = "t"."id" AND "t"."s" = 'user')"#)
        );
        assert_eq!(write_from_inner_joins("UPDATE t SET x = 1 FROM a LEFT JOIN b ON a.i = b.i WHERE t.i = a.i"), None);
        assert_eq!(write_from_inner_joins("UPDATE t SET x = 1 FROM a WHERE t.i = a.i"), None);
    }

    #[test]
    fn a_constant_order_term_is_dropped() {
        use super::constant_order_terms;
        assert_eq!(
            constant_order_terms("SELECT s.name AS TABLE_SCHEM, 'kc' AS TABLE_CATALOG FROM s ORDER BY TABLE_CATALOG, TABLE_SCHEM").as_deref(),
            Some("SELECT s.name AS TABLE_SCHEM, 'kc' AS TABLE_CATALOG FROM s ORDER BY TABLE_SCHEM")
        );
        assert_eq!(constant_order_terms("SELECT 'after' AS step, v FROM t ORDER BY 1, 2").as_deref(), Some("SELECT 'after' AS step, v FROM t ORDER BY 2"));
        assert_eq!(constant_order_terms("SELECT 'x' AS c FROM t ORDER BY c LIMIT 3").as_deref(), Some("SELECT 'x' AS c FROM t LIMIT 3"));
        assert_eq!(constant_order_terms("SELECT a, b FROM t ORDER BY 1"), None);
    }

    #[test]
    fn a_computed_reg_cast() {
        use super::computed_reg_casts;
        assert_eq!(
            computed_reg_casts(r#"SELECT ('"' || s || '"."' || n || '"')::"regtype" AS t, x::regclass FROM v"#).as_deref(),
            Some(r#"SELECT rdb_regtype(('"' || s || '"."' || n || '"')) AS t, x::regclass FROM v"#)
        );
        assert_eq!(computed_reg_casts("SELECT ('a' || n)::regclass FROM v").as_deref(), Some("SELECT __regclass_name(rdb_regclass(('a' || n), true)) AS \"regclass\" FROM v"));
        assert_eq!(computed_reg_casts("SELECT 1 WHERE c.oid = quote_ident(n)::regclass").as_deref(), Some("SELECT 1 WHERE c.oid = rdb_regclass(quote_ident(n))"));
        assert_eq!(computed_reg_casts("SELECT 'x'::regclass, ')::regclass'"), None);
        assert_eq!(computed_reg_casts("SELECT 1 FROM c WHERE oid = (c.n)::regclass").as_deref(), Some("SELECT 1 FROM c WHERE oid = rdb_regclass((c.n))"));
        // (A column may hold the name or the oid: which, is told as it runs.)
        for (argument, read) in
            [("(('t'))", "'t'::regclass"), ("(1259)", "1259::regclass"), ("(c.oid)", "__regclass_name(rdb_regclass((c.oid), true))")]
        {
            let read = format!("SELECT 'n:' || {read} FROM c");
            assert_eq!(computed_reg_casts(&format!("SELECT 'n:' || {argument}::regclass FROM c")), Some(read));
        }
    }

    #[test]
    fn a_bare_alias_after_an_expression() {
        use super::bare_select_aliases;
        assert_eq!(bare_select_aliases("select id, v > 0 applied from la order by id").as_deref(), Some("select id, v > 0 AS applied from la order by id"));
        assert_eq!(bare_select_aliases("select 1 > 0 x").as_deref(), Some("select 1 > 0 AS x"));
        assert_eq!(bare_select_aliases("select 1 + at local, -t.at n from t").as_deref(), Some("select 1 + at AS local, -t.at AS n from t"));
        assert_eq!(bare_select_aliases("select at local, 1 + v n from t"), None);
        assert_eq!(bare_select_aliases("select w::float8 d, a::text b FROM t").as_deref(), Some("select w::float8 AS d, a::text AS b FROM t"));
        assert_eq!(bare_select_aliases("SELECT count(*) total, max(x) FROM t").as_deref(), Some("SELECT count(*) AS total, max(x) FROM t"));
        for kept in [
            "SELECT id, naïve FROM tëst2",
            "SELECT DISTINCT ON (id, v) id FROM ue",
            "SELECT DISTINCT ON (a) a, b FROM t",
            "SELECT EXTRACT(YEAR FROM now()) > 2000",
            "SELECT a b FROM t",
            "SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t",
            "SELECT a IS NULL FROM t",
            "SELECT x AT TIME ZONE 'UTC' FROM t",
            "SELECT 1e5 FROM t",
            "SELECT count(*) OVER w FROM t",
            "SELECT interval '1' day FROM t",
            "SELECT w::double precision, a::text COLLATE \"C\", a::timestamp AT TIME ZONE 'UTC' FROM t",
        ] {
            assert_eq!(bare_select_aliases(kept), None, "{kept}");
        }
    }


    /// `WHERE"tablename"=$1` is `WHERE "tablename"=$1`; quoted text and
    /// `U&"…"` are left as they are.
    #[test]
    fn a_word_glued_to_a_quoted_name_is_two_tokens() {
        let n = |s: &str| normalize_string_literals(s).unwrap().into_owned();
        assert_eq!(
            n("SELECT 1 FROM \"pg_indexes\" WHERE\"tablename\"=$1 AND \"indexname\"=$2"),
            "SELECT 1 FROM \"pg_indexes\" WHERE \"tablename\"=$1 AND \"indexname\"=$2"
        );
        assert_eq!(n("SELECT\"a\"FROM q"), "SELECT \"a\" FROM q");
        assert_eq!(n("SELECT 'x\"y' FROM \"q\""), "SELECT 'x\"y' FROM \"q\"");
        assert_eq!(n("SELECT U&\"d\\0061t\" FROM q"), "SELECT U&\"d\\0061t\" FROM q");
        assert_eq!(n("SELECT 1 -- WHERE\"x\"\nFROM q"), "SELECT 1 -- WHERE\"x\"\nFROM q");
    }

    #[test]
    fn starts_with_operator_is_the_function() {
        assert_eq!(
            text_operators("SELECT 'alphabet' ^@ 'alph', name ^@ 'a' FROM t WHERE t.name::text ^@ lower('A')").as_deref(),
            Some("SELECT starts_with('alphabet', 'alph') AS \"?column?\", starts_with(name, 'a') AS \"?column?\" FROM t WHERE starts_with(t.name::text, lower('A'))")
        );
        assert_eq!(text_operators("SELECT '^@', \"a^@b\" FROM t"), None);
    }

    #[test]
    fn a_catalog_qualified_oid_cast_is_bigint() {
        assert_eq!(
            catalog_syntax("SELECT n FROM (VALUES ('id', '23'::pg_catalog.oid, -1)) s(n, tp, tpm)"),
            "SELECT n FROM (VALUES ('id', '23'::bigint, -1)) s(n, tp, tpm)"
        );
        assert_eq!(catalog_syntax("SELECT x::pg_catalog.oidvector"), "SELECT x::oidvector");
    }

    #[test]
    fn tablesample_is_a_sampled_derived_table() {
        assert_eq!(
            tablesample("SELECT count(*) FROM t TABLESAMPLE BERNOULLI (10)").unwrap().as_deref(),
            Some("SELECT count(*) FROM (SELECT * FROM t WHERE random() * 100 < (10)) AS t")
        );
        assert_eq!(
            tablesample("SELECT x.id FROM public.t AS x TABLESAMPLE system(50) JOIN u y TABLESAMPLE SYSTEM (5) ON x.id = y.id").unwrap().as_deref(),
            Some(
                "SELECT x.id FROM (SELECT * FROM public.t WHERE random() * 100 < (50)) AS x JOIN (SELECT * FROM u WHERE random() * 100 < (5)) AS y ON x.id = y.id"
            )
        );
        assert_eq!(tablesample("SELECT 'TABLESAMPLE' FROM t").unwrap(), None);
        assert_eq!(tablesample("SELECT * FROM t TABLESAMPLE foo (1)").unwrap_err().0, "42704");
        assert_eq!(tablesample("SELECT * FROM t TABLESAMPLE BERNOULLI (101)").unwrap_err().0, "2202H");
        assert_eq!(tablesample("SELECT * FROM t TABLESAMPLE BERNOULLI (1) REPEATABLE (7)").unwrap_err().0, "0A000");
    }

    #[test]
    fn similar_to_is_lowered_only_in_a_select_list() {
        let s = |sql: &str| statement_shorthands(sql).into_owned();
        assert_eq!(s("SELECT 'abc' SIMILAR TO 'a%'"), "SELECT 'abc'  ~ similar_to_escape('a%') ");
        assert_eq!(
            s("SELECT coalesce(v SIMILAR TO 'x', false) FROM t WHERE k SIMILAR TO 'a  '"),
            "SELECT coalesce(v  ~ similar_to_escape('x') , false) FROM t WHERE k SIMILAR TO 'a  '"
        );
        assert_eq!(s("SELECT 1 FROM t JOIN u ON u.a SIMILAR TO t.b"), "SELECT 1 FROM t JOIN u ON u.a SIMILAR TO t.b");
        assert_eq!(
            s("SELECT (SELECT 1 FROM u WHERE u.a SIMILAR TO 'q') FROM t"),
            "SELECT (SELECT 1 FROM u WHERE u.a SIMILAR TO 'q') FROM t"
        );
        assert!(in_select_list("SELECT CASE WHEN a SIMILAR TO 'x' THEN 1 END FROM t", 21));
    }

    #[test]
    fn overlaps_is_postgresql_s_case() {
        let out = text_operators("SELECT (DATE '2001-02-16', DATE '2001-12-21') OVERLAPS (DATE '2001-10-30', DATE '2002-10-30') AS o").unwrap();
        assert!(out.starts_with("SELECT (CASE WHEN (CASE WHEN (DATE '2001-02-16') > (DATE '2001-12-21')"), "{out}");
        assert!(out.ends_with(" END) AS o"), "{out}");
        assert!(!out.contains("OVERLAPS"), "{out}");
        let interval = text_operators("SELECT 1 WHERE (s, INTERVAL '1 day') OVERLAPS (x, y)").unwrap();
        assert!(interval.contains("((s) + (INTERVAL '1 day'))"), "{interval}");
        assert_eq!(text_operators("SELECT overlaps FROM t"), None);
    }

    #[test]
    fn the_last_name_segment_ignores_dots_inside_quotes() {
        use super::last_name_segment as l;
        assert_eq!(l("t"), "t");
        assert_eq!(l("public.t"), "t");
        assert_eq!(l("\"public\".\"Q1\""), "\"Q1\"");
        assert_eq!(l("app.\"a.b\""), "\"a.b\"");
        assert_eq!(l("\"a.b\""), "\"a.b\"");
        assert_eq!(l("\"x\"\".y\".z"), "z");
        assert_eq!(l("db.public.t"), "t");
        assert_eq!(l("t."), "t.");
    }

    #[test]
    fn a_quantified_subquery_is_an_in_list() {
        use super::quantified_subqueries as q;
        assert_eq!(q("SELECT id FROM a WHERE id = ANY (SELECT id FROM b)").unwrap().as_deref(),
                   Some("SELECT id FROM a WHERE id IN (SELECT id FROM b)"));
        assert_eq!(q("SELECT 1 FROM a WHERE x=some(select y from b) AND z <> ALL (WITH w AS (SELECT 1) SELECT * FROM w)").unwrap().as_deref(),
                   Some("SELECT 1 FROM a WHERE x IN (select y from b) AND z NOT IN (WITH w AS (SELECT 1) SELECT * FROM w)"));
        assert!(q("SELECT id FROM a WHERE id = ANY (ARRAY[1, 2])").unwrap().is_none());
        assert!(q("SELECT id FROM a WHERE id = ANY ('{1,2}')").unwrap().is_none());
        assert!(q("SELECT 'x = ANY (SELECT 1)' FROM a").unwrap().is_none());
        assert!(q("SELECT company FROM a").unwrap().is_none());
        // Any other operator is answered by the executor, with the values.
        for left in ["id > ANY (SELECT 1)", "id = ALL (SELECT 1)", "id <> ANY (SELECT 1)", "id <= SOME (SELECT 1)"] {
            assert!(q(&format!("SELECT 1 FROM a WHERE {left}")).unwrap().is_none(), "{left}");
        }
    }

    #[test]
    fn a_quantified_comparison_is_found_with_its_operand() {
        use super::find_quantified_subquery as f;
        let sql = "SELECT id FROM a WHERE x = 1 AND n + 1 >= ALL (SELECT m FROM b WHERE (m) > 0) ORDER BY id";
        let q = f(sql).unwrap().unwrap();
        assert_eq!((q.operand.as_str(), q.op, q.all), ("n + 1", ">=", true));
        assert_eq!(&sql[q.start..q.end], "n + 1 >= ALL (SELECT m FROM b WHERE (m) > 0)");
        assert_eq!(q.inner_sql, "SELECT m FROM b WHERE (m) > 0");
        for (sql, operand, op) in [
            ("SELECT id, lower(a.g)::text<SOME(SELECT g FROM b) FROM a", "lower(a.g)::text", "<"),
            ("SELECT 1 FROM a WHERE NOT \"N\" != ANY (SELECT 1)", "\"N\"", "<>"),
            ("SELECT 1 FROM a WHERE (n) > ANY (SELECT 1)", "(n)", ">"),
            ("UPDATE a SET g = 'x' WHERE n > ALL (SELECT 1)", "n", ">"),
            ("SELECT 1 FROM a WHERE 'it''s' < ANY (SELECT g FROM b)", "'it''s'", "<"),
        ] {
            let q = f(sql).unwrap().unwrap();
            assert_eq!((q.operand.as_str(), q.op), (operand, op), "{sql}");
        }
        for none in ["SELECT 1 FROM a WHERE n = ANY (ARRAY[1])", "SELECT 'n > ANY (SELECT 1)' FROM a", "SELECT 1 UNION ALL (SELECT 2)"] {
            assert!(f(none).is_none(), "{none}");
        }
    }


    /// A capital's stand-in is shown as the capital, and is no older
    /// release's spelling of a stored name.
    #[test]
    fn a_capitals_stand_in_is_shown() {
        assert_eq!(shown_spaces("n_0x41__0x2e_b"), "nA.b");
        assert_eq!(shown_sql("SELECT _0x41_, \"b_0x42_\" FROM t"), "SELECT \"A\", \"bB\" FROM t");
        assert_eq!(shown_sql("f(n_0x41_)"), "f(\"nA\")");
        assert_eq!(once_stored("n_0x41_b"), "n_0x41_b");
    }

    #[test]
    fn typed_literals_after_as_of_are_points() {
        let s = "CREATE BRANCH \"b\" FROM \"a\" AS OF TIMESTAMP '2026-11-28T14:06:31Z' WITHOUT BASE";
        assert_eq!(typed_literals_as_casts(s), None, "a branch's point stays as written");
        assert_eq!(typed_literals_as_casts("create branch b as  of\ttimestamp '2026-11-28T14:06:31Z'"), None);
        // So is the time a restore stops at.
        for s in ["RESTORE DATABASE FROM S3 TO '/x' AT TIME '2026-08-20T10:00:00Z'", "VERIFY BACKUP at  time '2026-08-20 10:00:00'"] {
            assert_eq!(typed_literals_as_casts(s), None, "{s}");
        }
        // Elsewhere in the same statement a typed literal is still a cast.
        assert_eq!(
            typed_literals_as_casts("SELECT DATE '2024-01-02' AS of_day").as_deref(),
            Some("SELECT '2024-01-02'::date AS of_day")
        );
    }

    /// Rewritten as a cast, the point of a restore was refused ("AT needs a
    /// value").
    #[test]
    fn typed_literals_after_at_are_points() {
        for s in [
            "RESTORE DATABASE TO '/tmp/x' AT TIME '2026-08-20 10:00:00'",
            "/* a */ RESTORE DATABASE shop TO '/tmp/x' at\n timestamp '2026-08-20T10:00:00Z' WITH (a)",
            "VERIFY BACKUP AT TIME '2026-08-20T10:00:00Z'",
            "SELECT t AT TIME ZONE 'UTC' FROM a",
        ] {
            assert_eq!(typed_literals_as_casts(s), None, "{s}");
        }
        assert_eq!(typed_literals_as_casts("SELECT at, TIME '10:00'").as_deref(), Some("SELECT at, '10:00'::time"));
    }

    #[test]
    fn date_add_is_arithmetic() {
        use super::date_add_as_arithmetic as d;
        assert_eq!(
            d("SELECT 1 WHERE o >= date('1993-10-01') AND o < DATE ( x ) + interval '3 month'").as_deref(),
            Some("SELECT 1 WHERE o >= (('1993-10-01')::date) AND o < ((x)::date) + interval '3 month'")
        );
        assert_eq!(
            d("SELECT date_add('1997-07-01', interval '3 month')").as_deref(),
            Some("SELECT (('1997-07-01')::timestamptz + (interval '3 month'))")
        );
        assert_eq!(
            d("SELECT DATE_SUBTRACT(ts, f(a, b)) FROM t WHERE date_add(date_add(ts, i), j) < now()").as_deref(),
            Some("SELECT ((ts)::timestamptz - (f(a, b))) FROM t WHERE ((((ts)::timestamptz + (i)))::timestamptz + (j)) < now()")
        );
        for sql in [
            "SELECT date_add FROM t",
            "SELECT 'date_add(a, b)'",
            "SELECT my_date_add(a, b)",
            "SELECT date_add(ts, i, 'Europe/Sofia')",
            "SELECT t.date_add(a, b)",
            "SELECT date, date FROM t",
            "SELECT date() FROM t",
        ] {
            assert_eq!(d(sql), None, "{sql}");
        }
    }

    #[test]
    fn typed_literals_become_casts() {
        use super::typed_literals_as_casts as t;
        assert_eq!(
            t("INSERT INTO x VALUES (DATE '2024-01-02', numeric '1.50', TIMESTAMP WITH TIME ZONE '2024-01-02 03:04:05+02')").as_deref(),
            Some("INSERT INTO x VALUES ('2024-01-02'::date, '1.50'::numeric, '2024-01-02 03:04:05+02'::timestamptz)")
        );
        assert_eq!(
            t("SELECT 1 WHERE d = DATE  'it''s' AND f = DOUBLE PRECISION '1.5'").as_deref(),
            Some("SELECT 1 WHERE d = 'it''s'::date AND f = '1.5'::float8")
        );
        // A whole number with one interval field is that many of the field
        // (TPC-H's `date '1998-12-01' - interval '90' day`).
        assert_eq!(
            t("SELECT d - INTERVAL '90' DAY AS x FROM t WHERE d < date '1995-01-01' + interval '3'  month").as_deref(),
            Some("SELECT d - '90 day'::interval AS x FROM t WHERE d < '1995-01-01'::date + '3 month'::interval")
        );
        assert_eq!(t("SELECT interval '-1' year").as_deref(), Some("SELECT '-1 year'::interval"));
        // A range, a fraction and units of its own, cut to the fields named.
        assert_eq!(
            t("SELECT INTERVAL '1-2' YEAR TO MONTH, INTERVAL '1 2:03:04.567' DAY TO SECOND(1) s, INTERVAL '1.5' DAY").as_deref(),
            Some("SELECT '1 year 2 mons'::interval, '1 day 02:03:04.6'::interval s, '1 day'::interval")
        );
        assert_eq!(
            t("SELECT bit '101', bit(3) '1010', bit varying (2)'11', numeric(5, 2) '1.234', char 'a' FROM t").as_deref(),
            Some("SELECT '101'::\"bit\", '1010'::bit(3), '11'::varbit(2), '1.234'::numeric(5, 2), 'a'::bpchar FROM t")
        );
        // Left alone: no typed literal, a type word in a string, a column
        // named like a type, AT TIME ZONE, an interval that is none, an
        // escape string, a cast already, a comment, a quoted identifier.
        for sql in [
            "SELECT a FROM t",
            "SELECT 'DATE ''x''' FROM t",
            "SELECT date, text FROM t WHERE date > '2024-01-01'",
            "SELECT count(1) 'x', char(k) 'y', numeric(5, 2), 'z'",
            "SELECT ts AT TIME ZONE 'UTC' FROM t",
            "SET TIME ZONE 'UTC'",
            "SELECT INTERVAL 'x' DAY",
            "SELECT INTERVAL '1-13' YEAR TO MONTH",
            "SELECT DATE E'2024-01-02'",
            "SELECT '1'::int, x::date",
            "SELECT 1 -- DATE '2024'\n",
            "SELECT \"date\" FROM t WHERE x = 'y'",
            "SELECT t.date FROM t WHERE x = 'y'",
        ] {
            assert_eq!(t(sql), None, "{sql}");
        }
    }
    /// A constant a declaration reads as a `timestamptz` gets its offset, by
    /// its cast or by the column it is compared with; no other does.
    #[test]
    fn a_bare_constant_beside_a_timestamptz_gets_its_offset() {
        let z = |sql: &str| super::literals_as_instants(sql, &|c| c.eq_ignore_ascii_case("w")).into_owned();
        let (bare, said) = ("'2026-07-01 10:00'", "'2026-07-01 10:00:00+00'");
        for form in [
            "w >= #", "(w) = #", "t.w <> #", "\"t\".\"w\" < #", "# < w", "w IS DISTINCT FROM #", "w IS NOT DISTINCT FROM #",
            "w BETWEEN # AND #", "w NOT BETWEEN # AND #", "w IN (#, #)", "w NOT IN (#)", "w = ANY (ARRAY[#, #])",
            "#::timestamptz > now()", "TIMESTAMPTZ #", "p > now() AND w = #",
        ] {
            assert_eq!(z(&form.replace('#', bare)), form.replace('#', said), "{form}");
        }
        for form in [
            "p >= #", "w::text = #", "p BETWEEN # AND #", "x IN (#)", "#::timestamp = w", "#::text = x", "f(w) = #", "# = x",
            "w - p = #",
        ] {
            let written = form.replace('#', bare);
            assert_eq!(z(&written), written);
        }
        for kept in ["w = '2026-07-01 10:00+02'", "w = '2026-07-01 10:00Z'", "w = 'now'", "w = '1700000000000000'"] {
            assert_eq!(z(kept), kept);
        }
    }

    /// Every spelling of a wall clock is given the session's offset, not the
    /// ISO one alone: one left bare was read as UTC's later.
    #[test]
    fn a_bare_constant_in_another_spelling_gets_its_offset() {
        let zone = crate::core::session_zone::parse("Europe/Sofia").unwrap().0;
        let clock = crate::core::statement_clock::StatementClock { zone, ..Default::default() };
        crate::core::statement_clock::on_thread(Some(clock), || {
            for text in [
                "2024-01-02 10:00", "Jan 2 2024 10:00", "20240102 10:00", "20240102T10:00", "1/2/2024 10:00", "2024/1/2 10:00",
                "Jan 2 2024 10:00 AM",
            ] {
                assert_eq!(super::bare_timestamp_as_instant(text).as_deref(), Some("2024-01-02 10:00:00+02"), "{text}");
            }
            assert_eq!(super::bare_timestamp_as_instant("20240102").as_deref(), Some("2024-01-02 00:00:00+02"));
            for text in [
                "Jan 2 2024 10:00 EST", "20240102 10:00+02", "2024/1/2 10:00-05", "20240102 10:00Z", "1700000000000000",
                "", "now", "today", "tomorrow 10:00", "10:00 today", "epoch", "infinity", "-infinity", "some text", "UTC",
            ] {
                assert_eq!(super::bare_timestamp_as_instant(text), None, "{text}");
            }
            assert_eq!(
                super::literals_as_instants("w > 'Jan 2 2024 10:00'", &|c| c == "w"),
                "w > '2024-01-02 10:00:00+02'"
            );
        });
    }

    /// Each spelling PostgreSQL types a literal with, rewritten to the value
    /// that type reads; everything else left byte for byte.
    #[test]
    fn a_typed_timestamp_literal_loses_its_zone_and_keeps_its_meaning() {
        use super::zone_free_timestamp_literals as z;
        let t = "'2024-01-01 10:00:00+02'";
        for (sql, want) in [
            (format!("SELECT {t}::timestamptz"), "SELECT '2024-01-01 08:00:00+00'::timestamptz"),
            (format!("SELECT {t} :: TIMESTAMPTZ(3)"), "SELECT '2024-01-01 08:00:00+00' :: TIMESTAMPTZ(3)"),
            (format!("SELECT {t}::timestamp"), "SELECT '2024-01-01 10:00:00'::timestamp"),
            (format!("SELECT {t}::timestamp with time zone"), "SELECT '2024-01-01 08:00:00+00'::timestamp with time zone"),
            (format!("SELECT {t}::timestamp(0) without time zone"), "SELECT '2024-01-01 10:00:00'::timestamp(0) without time zone"),
            (format!("VALUES (TIMESTAMPTZ {t})"), "VALUES (TIMESTAMPTZ '2024-01-01 08:00:00+00')"),
            (format!("VALUES (timestamp {t})"), "VALUES (timestamp '2024-01-01 10:00:00')"),
            (format!("VALUES(TIMESTAMP(3) {t})"), "VALUES(TIMESTAMP(3) '2024-01-01 10:00:00')"),
            (format!("VALUES (TIMESTAMP WITH TIME ZONE {t})"), "VALUES (TIMESTAMP WITH TIME ZONE '2024-01-01 08:00:00+00')"),
            (format!("VALUES (CAST({t} AS timestamptz))"), "VALUES (CAST('2024-01-01 08:00:00+00' AS timestamptz))"),
            (format!("VALUES (cast ( {t} as timestamp))"), "VALUES (cast ( '2024-01-01 10:00:00' as timestamp))"),
            (format!("VALUES (({t})::timestamp)"), "VALUES (('2024-01-01 10:00:00')::timestamp)"),
            (format!("VALUES (( {t} ) :: timestamptz)"), "VALUES (( '2024-01-01 08:00:00+00' ) :: timestamptz)"),
        ] {
            assert_eq!(z(&sql), want, "{sql}");
        }
        // Not typed, not a timestamp, no zone, or not a literal at all.
        for sql in [
            format!("SELECT * FROM t WHERE timestamp_col = {t}"),
            format!("SELECT {t}::text FROM timestamps"),
            format!("SELECT x AT TIME ZONE {t}"),
            "SELECT 'now'::timestamptz".to_string(),
            "SELECT '2024-01-01 10:00:00'::timestamptz".to_string(),
            "SELECT '2024-01-01 10:00:00Z'::timestamp".to_string(),
            format!("SELECT \"{t}\"::timestamptz"),
            format!("SELECT t.timestamp {t}"),
            format!("SELECT f({t})::timestamp"),
            format!("SELECT 1 -- {t}::timestamptz\n"),
            format!("SELECT E{t}::text, $$x$$::timestamp"),
        ] {
            assert_eq!(z(&sql), sql.as_str(), "{sql}");
        }
        // `now` is the statement's to read, in every zone.
        let zone = crate::core::session_zone::parse("Europe/Sofia").unwrap().0;
        let clock = crate::core::statement_clock::StatementClock { transaction_us: 1_700_000_000_123_456, zone, ..Default::default() };
        crate::core::statement_clock::on_thread(Some(clock), || {
            let sql = "SELECT ' NOW '::timestamptz, timestamp 'now', 'now'::text, 'now()'::timestamp";
            assert_eq!(z(sql), sql);
            assert_eq!(
                super::typed_now_as_instants(sql),
                "SELECT '2023-11-15 00:13:20.123456+02'::timestamptz, timestamp '2023-11-15 00:13:20.123456', 'now'::text, 'now()'::timestamp"
            );
        });
        // Through the entry point every statement takes.
        assert_eq!(
            super::normalize_string_literals(&format!("SELECT E'a', {t}::timestamptz")).unwrap(),
            "SELECT 'a', '2024-01-01 08:00:00+00'::timestamptz"
        );
        assert!(super::has_zoned_timestamp_literal("a > '2024-01-01 09:00:00+05'"));
        assert!(!super::has_zoned_timestamp_literal("a > '2024-01-01 09:00:00'"));
    }

    #[test]
    fn tsql_bracket_names_are_found_where_postgresql_has_no_bracket() {
        use super::tsql_bracket_name as found;
        assert_eq!(found("SELECT DISTINCT [f].[StringValue] FROM [dbo].[DenevCloud.ERP.FeatureValues] AS [f]"), Some("[StringValue]"));
        assert_eq!(found("select * from [DenevCloud.ERP.Products]"), Some("[DenevCloud.ERP.Products]"));
        assert_eq!(found("SELECT 1 FROM t JOIN\n  [x] ON true"), Some("[x]"));
        for fine in [
            "SELECT a[1], b[2:3] FROM t",
            "SELECT ARRAY[1,2]",
            "SELECT '{}'::int[] FROM t",
            "SELECT 'FROM [x]' FROM t",
            "SELECT \"FROM [x]\" FROM t",
            "SELECT 1 -- FROM [x]\n",
            "SELECT x FROM t WHERE v <-> '[1,2]' < 3",
            "SELECT 1",
        ] {
            assert_eq!(found(fine), None, "{fine}");
        }
    }

    #[test]
    fn a_doubled_quote_in_an_identifier_is_found_and_nowhere_else() {
        use super::identifier_with_doubled_quote as found;
        assert_eq!(found(r#"CREATE TABLE "t"" x ""y" (id INT)"#), Some(r#""t"" x ""y""#));
        assert_eq!(found(r#"SELECT "a""b" FROM t"#), Some(r#""a""b""#));
        assert_eq!(found(r#"SELECT "a""" FROM t"#), Some(r#""a""""#));
        assert_eq!(found(r#"SELECT "a" FROM "b""#), None);
        assert_eq!(found(r#"SELECT "" FROM t"#), None);
        assert_eq!(found(r#"SELECT 'x""y', $$""$$ FROM t -- "a""b""#), None);
        assert_eq!(found(r#"SELECT 1 /* "a""b" */"#), None);
    }

    use super::*;

    /// `percentile_cont(f) WITHIN GROUP (ORDER BY x)` as the ordered call.
    #[test]
    fn within_group_is_the_ordered_call() {
        let r = |s: &str| within_group(s).into_owned();
        assert_eq!(
            r("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.v DESC NULLS LAST) AS m FROM t"),
            "SELECT percentile_cont(t.v, 0.5 ORDER BY t.v DESC NULLS LAST) AS m FROM t"
        );
        assert_eq!(
            r("SELECT g, PERCENTILE_DISC(0.9) within group (order by v) FROM t GROUP BY g"),
            "SELECT g, PERCENTILE_DISC(v, 0.9 ORDER BY v) FROM t GROUP BY g"
        );
        assert_eq!(r("SELECT mode() WITHIN GROUP (ORDER BY k) FROM t"), "SELECT mode(k ORDER BY k) FROM t");
        for sql in [
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY a, b) FROM t",
            "SELECT string_agg(s, ',') WITHIN GROUP (ORDER BY s) FROM t",
            "SELECT 'percentile_cont(0.5) WITHIN GROUP (ORDER BY v)' FROM t",
        ] {
            assert_eq!(r(sql), sql, "{sql}");
        }
    }

    /// `x LIKE ANY (array)` spelled out as one match per pattern, `ALL` as
    /// their AND, the empty and NULL arrays as PostgreSQL answers them.
    #[test]
    fn a_like_over_an_array_is_one_match_per_pattern() {
        let r = |s: &str| like_quantified_arrays(s).into_owned();
        assert_eq!(
            r(r#"SELECT 1 FROM t WHERE title ILIKE ANY('{"%a%","b c",NULL}') AND x = 1"#),
            "SELECT 1 FROM t WHERE (title ILIKE '%a%' OR title ILIKE 'b c' OR title ILIKE NULL) AND x = 1"
        );
        assert_eq!(
            r(r#"SELECT 1 FROM t WHERE "t"."d"::text NOT LIKE ALL (ARRAY['x%', 'it''s'])"#),
            r#"SELECT 1 FROM t WHERE ("t"."d"::text NOT LIKE 'x%' AND "t"."d"::text NOT LIKE 'it''s')"#
        );
        assert_eq!(r("SELECT 1 FROM t WHERE a LIKE SOME (CAST('{p}' AS text[]))"), "SELECT 1 FROM t WHERE (a LIKE 'p')");
        assert_eq!(r("SELECT 1 FROM t WHERE a ILIKE ANY('{}'::text[])"), "SELECT 1 FROM t WHERE (1 = 0)");
        assert_eq!(r("SELECT 1 FROM t WHERE a ILIKE ALL('{}')"), "SELECT 1 FROM t WHERE (1 = 1)");
        assert_eq!(r("SELECT 1 FROM t WHERE a ILIKE ANY(NULL)"), "SELECT 1 FROM t WHERE (a ILIKE NULL)");
        // A quoted element's backslash escape: `{"q\"x"}` holds `q"x`.
        assert_eq!(r(r#"SELECT 1 FROM t WHERE a ILIKE ANY('{"q\"x"}')"#), r#"SELECT 1 FROM t WHERE (a ILIKE 'q"x')"#);
        // Not an array this can read, or not a pattern match: unchanged.
        for sql in [
            "SELECT 1 FROM t WHERE a ILIKE ANY(SELECT p FROM q)",
            "SELECT 1 FROM t WHERE a ILIKE ANY(b.patterns)",
            "SELECT 1 FROM t WHERE a = ANY('{1,2}')",
            "SELECT 'x LIKE ANY(''{a}'')' FROM t",
            "SELECT 1 FROM t WHERE a LIKE '%any%'",
        ] {
            assert_eq!(r(sql), sql, "{sql}");
        }
    }

    /// `#>> ARRAY[…]` and `#> ARRAY[…]` of constants read as path literals;
    /// anything that is not a constant path stays as written.
    #[test]
    fn a_json_path_array_of_constants_is_a_path_literal() {
        let r = |s: &str| json_path_arrays(s).into_owned();
        assert_eq!(r("SELECT data #>> ARRAY['0','related_row_id'] FROM t"), "SELECT data #>> '{0,related_row_id}' FROM t");
        assert_eq!(r("SELECT d #> array[ 'a' , 1 ] FROM t"), "SELECT d #> '{a,1}' FROM t");
        assert_eq!(
            r("SELECT 1 FROM t WHERE d#>>ARRAY[CAST('0' AS text), 'k'::text] IN ('x') AND d #>> ARRAY[('b')::varchar] = 'y'"),
            "SELECT 1 FROM t WHERE d#>> '{0,k}' IN ('x') AND d #>> '{b}' = 'y'"
        );
        // Keys that need quoting inside the array literal, and a quote.
        assert_eq!(r(r#"SELECT d #>> ARRAY['a b', 'c,d', 'it''s', '', 'x"y'] FROM t"#), r#"SELECT d #>> '{"a b","c,d",it''s,"","x\"y"}' FROM t"#);
        // Not constants, or not this operator: unchanged.
        // Elements that are not constants: the function the operator stands for.
        assert_eq!(r("SELECT d #>> ARRAY[k, 'a'] FROM t"), "SELECT jsonb_extract_path_text(d, k, 'a') FROM t");
        assert_eq!(r("SELECT 1 FROM t WHERE t.d #> ARRAY[(id-1)::text] = x"), "SELECT 1 FROM t WHERE jsonb_extract_path(t.d, (id-1)::text) = x");
        assert_eq!(r("SELECT d #>> ARRAY[NULL, 'a'] FROM t"), "SELECT jsonb_extract_path_text(d, NULL, 'a') FROM t");
        assert_eq!(r("SELECT d #>> ARRAY[$1, 'a'] FROM t"), "SELECT jsonb_extract_path_text(d, $1, 'a') FROM t");
        for sql in [
            "SELECT d #>> '{a,b}' FROM t",
            "SELECT ARRAY['a'] FROM t",
            "SELECT '#>> ARRAY[''a'']' FROM t",
            "SELECT d #- ARRAY['a'] FROM t",
        ] {
            assert_eq!(r(sql), sql, "{sql}");
        }
    }

    #[test]
    fn unquoted_words_fold_and_quoted_text_keeps_its_case() {
        let fold = |s: &str| fold_unquoted_identifiers(s).into_owned();
        assert_eq!(
            fold("SELECT ID AS Ident, \"Quoted\", 'Str''S' FROM Acct WHERE x = 1E5 AND Y IS NULL"),
            "SELECT id AS ident, \"Quoted\", 'Str''S' FROM acct WHERE x = 1E5 AND y IS NULL"
        );
        // A string's prefix belongs to the literal; an escape string's `\'`
        // and a dollar quote's body are inside it; comments are left alone.
        assert_eq!(fold("SELECT X'FF', B'01', U&'A', U&\"B\" FROM T"), "SELECT X'FF', B'01', U&'A', U&\"B\" FROM t");
        assert_eq!(
            fold("SELECT E'It\\'S', $Tg$ Body $Tg$, Col -- Don't Fold\n FROM T /* X */"),
            "SELECT E'It\\'S', $Tg$ Body $Tg$, col -- Don't Fold\n FROM t /* X */"
        );
        // Non-ASCII letters stay; the ASCII ones around them fold.
        assert_eq!(fold("SELECT naïveName FROM Ü"), "SELECT naïvename FROM Ü");
        assert_eq!(fold("UPDATE t SET A = $1, \"B\"\"C\" = 'x'"), "update t set a = $1, \"B\"\"C\" = 'x'");
        // Nothing to fold: borrowed.
        assert!(matches!(fold_unquoted_identifiers("SELECT a FROM \"T\" WHERE b = 'X'"), Cow::Borrowed(_)));
        // Offsets are kept.
        let text = "INSERT INTO Tbl (A) VALUES ('Q')";
        assert_eq!(fold(text), "insert INTO tbl (a) values ('Q')");
        assert_eq!(fold(text).len(), text.len());
    }

    #[test]
    fn a_relation_star_is_read_as_its_columns() {
        let allowed = ["t", "public.t"];
        assert!(is_qualified_star("t.*", &allowed));
        assert!(is_qualified_star("public.t.*", &allowed));
        assert!(is_qualified_star("T.*", &allowed));
        assert!(!is_qualified_star("u.*", &allowed));
        assert!(!is_qualified_star("t.*, id", &allowed));
        assert!(!is_qualified_star("\"T\".*", &allowed));
    }

    #[test]
    fn a_quoted_alias_is_its_exact_spelling() {
        let quoted = relation_qualifiers("t", Some("\"X\""));
        let quoted: Vec<&str> = quoted.iter().map(String::as_str).collect();
        assert_eq!(unknown_qualifier("\"X\".v + 1", &quoted), None);
        assert_eq!(unknown_qualifier("x.v + 1", &quoted).as_deref(), Some("x"));
        assert_eq!(unknown_qualifier("X.v + 1", &quoted).as_deref(), Some("X"));
        let lower = relation_qualifiers("t", Some("\"x\""));
        let lower: Vec<&str> = lower.iter().map(String::as_str).collect();
        assert_eq!(unknown_qualifier("X.v + x.v + \"x\".v", &lower), None);
        let bare = relation_qualifiers("t", Some("x"));
        let bare: Vec<&str> = bare.iter().map(String::as_str).collect();
        assert_eq!(unknown_qualifier("X.v + x.v", &bare), None);
    }

    fn norm(sql: &str) -> String {
        normalize_string_literals(sql).unwrap().into_owned()
    }

    #[test]
    fn catalog_spellings_are_read_as_this_engine_reads_them() {
        use super::catalog_syntax;
        assert_eq!(
            catalog_syntax("SELECT pg_catalog.format_type(a.atttypid, a.atttypmod) FROM pg_catalog.pg_attribute a"),
            "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a"
        );
        assert_eq!(
            catalog_syntax("WHERE c.relname OPERATOR(pg_catalog.~) '^(t)$' COLLATE pg_catalog.default AND pg_catalog.pg_table_is_visible(c.oid)"),
            "WHERE c.relname  ~  '^(t)$'  AND TRUE"
        );
        assert_eq!(catalog_syntax("SELECT x COLLATE \"C\", y COLLATE \"de_DE\""), "SELECT x , y COLLATE \"de_DE\"");
        // psql 18's `\dx`, and `\df f int`.
        assert_eq!(
            catalog_syntax("SELECT ae.name FROM pg_catalog.pg_available_extensions() ae(name, default_version, comment)"),
            "SELECT ae.name FROM (SELECT name, default_version, comment FROM pg_available_extensions) ae(name, default_version, comment)"
        );
        assert_eq!(
            catalog_syntax("SELECT 1 FROM pg_proc p LEFT JOIN pg_type t0 ON t0.oid = p.proargtypes[0]"),
            "SELECT 1 FROM pg_proc p LEFT JOIN pg_type t0 ON t0.oid = CAST(nullif(split_part(p.proargtypes, ' ', 1), '') AS bigint)"
        );
        for (text, shown) in [
            ("((a > 5))", "(a > 5)"),
            ("(a > 5) AND (b < 3)", "((a > 5) AND (b < 3))"),
            ("(flag)", "flag"),
            ("t.\"Odd (one\"", "t.\"Odd (one\""),
            ("(is_ok(a, ')'))", "is_ok(a, ')')"),
            ("is_ok(a) OR is_ok(b)", "(is_ok(a) OR is_ok(b))"),
            ("not (a)", "(not (a))"),
        ] {
            assert_eq!(in_own_parentheses(text), shown);
            assert_eq!(in_own_parentheses(shown), shown);
        }
        assert_eq!(catalog_syntax("SELECT 'r'::\"char\", c.oid::oid, t.oidx"), "SELECT 'r'::text, c.oid::bigint, t.oidx");
        assert_eq!(catalog_syntax("SELECT 'a'::name, b::pg_catalog.name, c::names"), "SELECT 'a'::varchar(63), b::varchar(63), c::names");
        assert_eq!(
            catalog_syntax("SELECT CAST(CAST(a AS oid) AS pg_catalog.name ), cast (b AS \"char\"), CAST((c) AS\noid)"),
            "SELECT CAST(CAST(a AS bigint) AS varchar(63) ), cast (b AS varchar(1)), CAST((c) AS\nbigint)"
        );
        assert_eq!(
            catalog_syntax("SELECT 'ab'::\"char\", CAST('b' AS \"char\"), 'a''b'::\"char\", ''::\"char\""),
            "SELECT 'ab'::varchar(1), CAST('b' AS text), 'a''b'::varchar(1), ''::text"
        );
        // A name is no type.
        for sql in ["SELECT CAST(a AS text) AS name, (SELECT b AS oid)", "SELECT CAST((SELECT a AS name) AS int)", "SELECT broadcast(a AS name)"] {
            assert_eq!(catalog_syntax(sql), sql);
        }
        // Inside a string or a quoted identifier: untouched.
        assert_eq!(catalog_syntax("SELECT 'pg_catalog.x', \"pg_catalog.y\""), "SELECT 'pg_catalog.x', \"pg_catalog.y\"");
        // A column named like the qualifier's tail is not a qualifier.
        assert_eq!(catalog_syntax("SELECT my_pg_catalog.x FROM t"), "SELECT my_pg_catalog.x FROM t");
        assert!(matches!(catalog_syntax("SELECT 1"), Cow::Borrowed(_)));
    }

    #[test]
    fn a_values_operand_is_a_query() {
        let s = |sql: &str| super::values_operands(sql);
        assert_eq!(
            s("UPDATE t SET (a, b) = (VALUES (id, 7)), c = ( values (f(1, 2)) ) WHERE v > (VALUES (1), (2))").as_deref(),
            Some(
                "UPDATE t SET (a, b) = (SELECT id, 7), c = (SELECT f(1, 2)) \
                 WHERE v > (SELECT column1 FROM (VALUES (1), (2)) AS __values)"
            )
        );
        for kept in [
            "INSERT INTO t (VALUES (1))",
            "SELECT 1 FROM (VALUES (1)) v WHERE x IN (1)",
            "SELECT '= (VALUES (1))'",
            "SELECT 1 UNION ALL (VALUES (1))",
            "WITH q(a) AS (VALUES (1)) SELECT 1 FROM q JOIN (VALUES (2)) w(b) ON true",
        ] {
            assert_eq!(s(kept), None, "{kept}");
        }
        for (sql, plain) in [
            ("SELECT a FROM t WHERE (VALUES (true))", "SELECT a FROM t WHERE (true)"),
            ("SELECT a FROM t WHERE a = 1 AND NOT (VALUES (b > 2))", "SELECT a FROM t WHERE a = 1 AND NOT (b > 2)"),
            ("SELECT 1, (VALUES (a)) FROM t", "SELECT 1, (a) AS column1 FROM t"),
            ("SELECT (VALUES (a)) AS x, f(1, 2) FROM t", "SELECT (a) AS x, f(1, 2) FROM t"),
            ("SELECT coalesce((VALUES (1)), 2)", "SELECT coalesce((1), 2)"),
            ("SELECT f(2, (VALUES (1), (2)))", "SELECT f(2, (SELECT column1 FROM (VALUES (1), (2)) AS __values))"),
            ("SELECT a FROM t LIMIT (VALUES (2)) OFFSET (VALUES (1))", "SELECT a FROM t LIMIT (SELECT 2) OFFSET (SELECT 1)"),
            ("SELECT EXISTS (VALUES (1))", "SELECT EXISTS (SELECT 1 FROM (VALUES (1)) AS __values)"),
            ("SELECT 1 WHERE a IN (VALUES (1))", "SELECT 1 WHERE a IN (SELECT column1 FROM (VALUES (1)) AS __values)"),
            ("SELECT 1 WHERE a <> ALL (VALUES (1), (2))", "SELECT 1 WHERE a <> ALL (SELECT column1 FROM (VALUES (1), (2)) AS __values)"),
        ] {
            assert_eq!(s(sql).as_deref(), Some(plain));
        }
    }

    #[test]
    fn array_subqueries_become_aggregates() {
        use super::array_subqueries;
        assert_eq!(
            array_subqueries("SELECT id, ARRAY(SELECT w FROM sb WHERE sb.id <= sa.id ORDER BY w) FROM sa"),
            "SELECT id, COALESCE((SELECT array_agg(w ORDER BY w) FROM sb WHERE sb.id <= sa.id), '{}'::text[]) FROM sa"
        );
        assert_eq!(
            array_subqueries("SELECT ARRAY(SELECT w FROM sb LIMIT 2)"),
            "SELECT COALESCE((SELECT array_agg(__arr_v) FROM (SELECT w AS __arr_v FROM sb LIMIT 2) __arr), '{}'::text[])"
        );
        assert_eq!(
            array_subqueries("SELECT ARRAY(SELECT DISTINCT ON (k) w FROM sb ORDER BY k)"),
            "SELECT COALESCE((SELECT array_agg(__arr_v) FROM (SELECT DISTINCT ON (k) w AS __arr_v FROM sb ORDER BY k) __arr), '{}'::text[])"
        );
        assert_eq!(
            array_subqueries("SELECT ARRAY(SELECT o.* FROM sb o ORDER BY 1), ARRAY(TABLE sb)"),
            "SELECT COALESCE((SELECT array_agg(__arr_v) FROM (SELECT o.* FROM sb o ORDER BY 1) AS __arr(__arr_v)), '{}'::text[]), \
             COALESCE((SELECT array_agg(__arr_v) FROM (SELECT * FROM sb) AS __arr(__arr_v)), '{}'::text[])"
        );
        // Sorted by the item's own name.
        assert_eq!(
            array_subqueries("SELECT ARRAY(SELECT w + 1 AS q FROM sb ORDER BY q DESC)"),
            "SELECT COALESCE((SELECT array_agg(q) FROM (SELECT w + 1 AS q FROM sb ORDER BY q DESC) __arr), '{}'::text[])"
        );
        assert_eq!(
            array_subqueries("SELECT ARRAY(SELECT w FROM sb UNION SELECT 5 ORDER BY w)"),
            "SELECT COALESCE((SELECT array_agg(w) FROM (SELECT w AS w FROM sb UNION SELECT 5 ORDER BY w) __arr), '{}'::text[])"
        );
        // Of two columns there is no array.
        for two in ["SELECT ARRAY(SELECT a, b FROM sb)", "SELECT ARRAY(SELECT DISTINCT a, b FROM sb)", "SELECT ARRAY(SELECT 1, 2)"] {
            assert_eq!(array_subqueries(two), two);
            assert!(super::array_of_columns(two), "{two}");
        }
        assert!(!super::array_of_columns("SELECT ARRAY[1, 2]"));
        // The constructor over elements, and a column named like it: untouched.
        assert_eq!(array_subqueries("SELECT ARRAY[1, 2], my_array(x), 'ARRAY(SELECT 1)'"), "SELECT ARRAY[1, 2], my_array(x), 'ARRAY(SELECT 1)'");
    }

    #[test]
    fn line_breaks_outside_quotes_become_spaces() {
        use super::flatten_whitespace;
        assert_eq!(flatten_whitespace("SELECT CASE\nWHEN a\tTHEN 1 END\r\nFROM t"), "SELECT CASE WHEN a THEN 1 END  FROM t");
        // Kept inside a string, a quoted identifier and a dollar-quoted body.
        assert_eq!(flatten_whitespace("SELECT 'a\nb', \"x\ny\"\nFROM t"), "SELECT 'a\nb', \"x\ny\" FROM t");
        assert_eq!(
            flatten_whitespace("CREATE FUNCTION f() AS $$\nBEGIN\n  RETURN 1;\nEND $$\nLANGUAGE plpgsql"),
            "CREATE FUNCTION f() AS $$\nBEGIN\n  RETURN 1;\nEND $$ LANGUAGE plpgsql"
        );
        // A `$` inside an identifier opens nothing; a placeholder neither.
        assert_eq!(flatten_whitespace("SELECT a$b$\nFROM t WHERE x = $1\n"), "SELECT a$b$ FROM t WHERE x = $1 ");
        assert!(matches!(flatten_whitespace("SELECT 1"), Cow::Borrowed(_)));
    }

    #[test]
    fn escape_strings_become_standard_strings() {
        assert_eq!(norm(r"SELECT E'it\'s%'"), "SELECT 'it''s%'");
        assert_eq!(norm(r"x = e'a\\b'"), r"x = 'a\b'");
        assert_eq!(norm(r"E'\n\t\x41\101é\U0001F642'"), "'\n\tAAé🙂'");
        assert_eq!(norm(r"E'a''b'"), "'a''b'");
        assert_eq!(norm(r"E'🙂'"), "'🙂'");
        assert_eq!(norm(r"E'\q'"), "'q'");
        // Unterminated (the last quote is escaped): left as written.
        assert_eq!(norm(r"x = E'abc\'"), r"x = E'abc\'");
        // Not an escape-string prefix: the E ends a word.
        assert_eq!(norm(r"CASE WHEN x THEN 1 ELSE'\' END"), r"CASE WHEN x THEN 1 ELSE'\' END");
        // Inside a standard string, a comment or an identifier: untouched.
        assert_eq!(norm(r"'E''x' -- E'\'' "), r"'E''x' -- E'\'' ");
        assert_eq!(norm(r#"/* E'\' */ "E'" "#), r#"/* E'\' */ "E'" "#);
    }

    #[test]
    fn dollar_quotes_become_standard_strings() {
        assert_eq!(norm("SELECT $$a, 'b$$"), "SELECT 'a, ''b'");
        assert_eq!(norm("x = $t$ $$ $1 $t$, $1"), "x = ' $$ $1 ', $1");
        // Placeholders and identifiers with `$` are left alone.
        assert_eq!(norm("WHERE a$b$ = $1 AND c = $2"), "WHERE a$b$ = $1 AND c = $2");
        // Unterminated: as written.
        assert_eq!(norm("SELECT $$abc"), "SELECT $$abc");
    }

    #[test]
    fn bad_escapes_are_errors() {
        assert!(normalize_string_literals(r"E'\0'").is_err());
        assert!(normalize_string_literals(r"E'\xff'").is_err());
        assert!(normalize_string_literals(r"E'\u12'").is_err());
        assert!(normalize_string_literals(r"E'\uD83D'").is_err());
    }

    #[test]
    fn nothing_to_do_borrows() {
        assert!(matches!(
            normalize_string_literals("SELECT 'x' FROM t WHERE a = $1"),
            Ok(Cow::Borrowed(_))
        ));
    }

    #[test]
    fn top_level_split_tracks_nesting() {
        assert_eq!(
            split_top_level(r"1, f(2, 3), ARRAY[4,5], '6,7'::text, E'8\',9', $$1,0$$, ", b','),
            vec!["1", "f(2, 3)", "ARRAY[4,5]", "'6,7'::text", r"E'8\',9'", "$$1,0$$"]
        );
        assert_eq!(split_top_level("a,,b", b','), vec!["a", "", "b"]);
        assert_eq!(matching_close("(a, (b), ')', E'\\')') x", 0), Some(20));
    }
}

#[cfg(test)]
mod derived_column_list_tests {
    use super::derived_column_lists;

    #[test]
    fn a_derived_table_s_column_list_names_its_select_list() {
        let cases = [
            (
                "SELECT s.k FROM (SELECT customer_id, total FROM ord) AS s(k, t)",
                "SELECT s.k FROM (SELECT customer_id AS k, total AS t FROM ord) AS s",
            ),
            ("SELECT k FROM (SELECT a FROM t) s(k) ORDER BY 1", "SELECT k FROM (SELECT a AS k FROM t) AS s ORDER BY 1"),
            // Fewer names rename the first columns; an alias is replaced.
            (
                "SELECT * FROM (SELECT DISTINCT a AS x, count(*) n, b FROM t GROUP BY a, b) AS d (p, q)",
                "SELECT * FROM (SELECT DISTINCT a AS p, count(*) AS q, b FROM t GROUP BY a, b) AS d",
            ),
            // A set operation is named by its first branch.
            (
                "SELECT * FROM (SELECT 1 UNION SELECT 2) u(n)",
                "SELECT * FROM (SELECT 1 AS n UNION SELECT 2) AS u",
            ),
            (
                "SELECT * FROM t JOIN (SELECT a, b FROM u) AS j(\"X\", y) ON j.y = t.y",
                "SELECT * FROM t JOIN (SELECT a AS \"X\", b AS y FROM u) AS j ON j.y = t.y",
            ),
            (
                "SELECT * FROM (SELECT x IS NULL, CASE WHEN a THEN 1 END FROM t) AS z(n, c)",
                "SELECT * FROM (SELECT x IS NULL AS n, CASE WHEN a THEN 1 END AS c FROM t) AS z",
            ),
            // A clause names the query's own columns.
            (
                "SELECT * FROM (SELECT id AS a, n AS b FROM t ORDER BY a LIMIT 1) AS r(b, a)",
                "SELECT * FROM (SELECT __r.\"a\" AS \"b\", __r.\"b\" AS \"a\" FROM (SELECT id AS a, n AS b FROM t ORDER BY a LIMIT 1) AS __r) AS r",
            ),
            (
                "SELECT * FROM (SELECT id, n + 1 FROM t ORDER BY n) AS r(n)",
                "SELECT * FROM (SELECT __r.\"id\" AS \"n\", __r.__u1 FROM (SELECT id, n + 1 AS __u1 FROM t ORDER BY n) AS __r) AS r",
            ),
            ("SELECT * FROM (SELECT id FROM t ORDER BY n) AS r(x)", "SELECT * FROM (SELECT id AS x FROM t ORDER BY n) AS r"),
        ];
        for (sql, want) in cases {
            assert_eq!(derived_column_lists(sql).as_deref(), Some(want), "{sql}");
        }
    }

    #[test]
    fn what_is_no_derived_column_list_is_left_alone() {
        for sql in [
            "SELECT * FROM (SELECT a FROM t) s",
            "SELECT * FROM (SELECT a FROM t) AS s",
            "SELECT * FROM (SELECT * FROM t) AS s(a, b)",
            "SELECT * FROM (SELECT a FROM t) AS s(a, b)",
            "SELECT 1 WHERE x IN (SELECT a FROM t) AND (y = 1)",
            "SELECT * FROM (VALUES (1, 2)) AS v(a, b)",
            "SELECT '(SELECT a FROM t) s(k)'",
        ] {
            assert_eq!(derived_column_lists(sql), None, "{sql}");
        }
    }
}

#[cfg(test)]
mod statement_shorthand_tests {
    use super::statement_shorthands;

    #[test]
    fn shorthands_are_the_statements_they_stand_for() {
        assert_eq!(statement_shorthands("TABLE t2 ORDER BY id LIMIT 2"), "SELECT * FROM t2 ORDER BY id LIMIT 2");
        assert_eq!(statement_shorthands("CREATE TEMP TABLE c AS TABLE t WITH NO DATA"), "CREATE TEMP TABLE c AS SELECT * FROM t WITH NO DATA");
        assert_eq!(statement_shorthands("INSERT INTO a (x, y) TABLE \"T\""), "INSERT INTO a (x, y) SELECT * FROM \"T\"");
        assert_eq!(statement_shorthands("SELECT 1 UNION ALL TABLE t"), "SELECT 1 UNION ALL SELECT * FROM t");
        assert_eq!(statement_shorthands("SELECT id FROM (TABLE t) s"), "SELECT id FROM (SELECT * FROM t) s");
        for sql in ["SELECT 1 AS table FROM t", "INSERT INTO a SELECT 1 AS table FROM t", "CREATE TABLE t (a int)", "GRANT SELECT ON TABLE t TO r", "SELECT 'AS TABLE t'", "ALTER TABLE t ADD b int"] {
            assert_eq!(statement_shorthands(sql), sql);
        }
        assert_eq!(
            statement_shorthands("SELECT id FROM t WHERE id = ANY('{1,2}'::int[]) AND s <> ALL (ARRAY['a', 'b']::varchar(3)[])"),
            "SELECT id FROM t WHERE id = ANY('{1,2}') AND s <> ALL (ARRAY['a', 'b'])"
        );
        assert_eq!(statement_shorthands("SELECT '{1}'::int[] FROM t"), "SELECT '{1}'::int[] FROM t");
        assert_eq!(statement_shorthands("INSERT INTO t DEFAULT  VALUES RETURNING id"), "INSERT INTO t VALUES (DEFAULT) RETURNING id");
        assert_eq!(statement_shorthands("SELECT 'DEFAULT VALUES' FROM t"), "SELECT 'DEFAULT VALUES' FROM t");
        assert_eq!(statement_shorthands("CREATE UNLOGGED TABLE d (a int)"), "CREATE TABLE d (a int)");
        assert_eq!(
            statement_shorthands("SELECT id INTO TEMP d21 FROM t1 WHERE id < 3"),
            "CREATE TEMP TABLE d21 AS SELECT id FROM t1 WHERE id < 3"
        );
        assert_eq!(statement_shorthands("SELECT 1 INTO x"), "CREATE TABLE x AS SELECT 1");
        for (sql, expected) in [
            ("select a, b into \"My T\" from t order by a;", "CREATE TABLE \"My T\" AS select a, b from t order by a;"),
            ("/* n */ SELECT 1 INTO UNLOGGED TABLE public.x UNION SELECT 2", "/* n */ CREATE TABLE public.x AS SELECT 1 UNION SELECT 2"),
            ("WITH c AS (SELECT 1 a) SELECT * INTO x FROM c", "CREATE TABLE x AS WITH c AS (SELECT 1 a) SELECT * FROM c"),
            (
                "-- made\nWITH q AS (SELECT 1 AS a), w AS (INSERT INTO t VALUES (1) RETURNING a) SELECT q.a INTO TEMP TABLE x FROM q, w",
                "-- made\nCREATE TEMP TABLE x AS WITH q AS (SELECT 1 AS a), w AS (INSERT INTO t VALUES (1) RETURNING a) SELECT q.a FROM q, w",
            ),
            ("SELECT 1 a -- one\nINTO x FROM t", "CREATE TABLE x AS SELECT 1 a -- one\nFROM t"),
            ("SELECT 1 INTO temp FROM t", "CREATE TABLE temp AS SELECT 1 FROM t"),
            ("SELECT arr[1], f(x) INTO LOCAL TEMPORARY TABLE y", "CREATE TEMP TABLE y AS SELECT arr[1], f(x)"),
        ] {
            assert_eq!(super::select_into(sql).as_deref(), Some(expected), "{sql}");
        }
        for sql in [
            "INSERT INTO t SELECT 1",
            "WITH c AS (SELECT 1 a) INSERT INTO t SELECT * FROM c",
            "WITH c AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM c",
            "SELECT 'x INTO y' FROM t",
            "SELECT 1 AS into FROM t",
            "SELECT 1 /* INTO x */ FROM t",
            "SELECT \"into\" FROM t",
            "SELECT 'into'",
            "SELECT a INTO b, c FROM t",
        ] {
            assert_eq!(super::select_into(sql), None, "{sql}");
        }
        assert_eq!(statement_shorthands("SELECT ROW(1,2) < ROW(1,3), row(4)"), "SELECT (1,2) < (1,3), row(4)");
        assert_eq!(statement_shorthands("SELECT t.row FROM t"), "SELECT t.row FROM t");
        assert_eq!(
            statement_shorthands("WITH x AS MATERIALIZED (SELECT 1), y AS NOT MATERIALIZED (SELECT 2) SELECT * FROM x, y"),
            "WITH x AS (SELECT 1), y AS (SELECT 2) SELECT * FROM x, y"
        );
        for same in ["SELECT 'AS MATERIALIZED (' FROM t", "SELECT tablename FROM t", "SELECT 1 AS materialized FROM t", "CREATE MATERIALIZED VIEW v AS SELECT 1"] {
            assert_eq!(statement_shorthands(same), same);
        }
    }
}

#[cfg(test)]
mod row_assignment_tests {
    use super::{row_assignments, row_assignments_in};

    #[test]
    fn a_row_assignment_is_one_per_column() {
        assert_eq!(
            row_assignments("UPDATE d SET (a, b) = (a + 10, upper(b)) WHERE a = 1").unwrap().as_deref(),
            Some("UPDATE d SET a = a + 10, b = upper(b) WHERE a = 1")
        );
        assert_eq!(
            row_assignments("UPDATE d SET c = 1, (a, b) = ROW(2, 'x')").unwrap().as_deref(),
            Some("UPDATE d SET c = 1, a = 2, b = 'x' ")
        );
        assert_eq!(
            row_assignments("UPDATE d SET (a, b) = (SELECT p, q FROM e WHERE e.id = d.id) RETURNING a").unwrap().as_deref(),
            Some("UPDATE d SET a = (SELECT p FROM e WHERE e.id = d.id), b = (SELECT q FROM e WHERE e.id = d.id) RETURNING a")
        );
        assert_eq!(
            row_assignments("UPDATE d SET (a, b) = (SELECT 1, 2 WHERE d.id = 3 LIMIT 1)").unwrap().as_deref(),
            Some("UPDATE d SET a = (SELECT 1 WHERE d.id = 3 LIMIT 1), b = (SELECT 2 WHERE d.id = 3 LIMIT 1) ")
        );
        assert_eq!(
            row_assignments("UPDATE d SET (a, b) = (1)").unwrap_err(),
            "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
        );
        // A list mixing an aggregate with a plain value stays one row.
        assert_eq!(
            row_assignments("UPDATE d SET (a, b) = (SELECT max(n) AS m, 'z' FROM e WHERE e.k > d.id) WHERE id = 1").unwrap().as_deref(),
            Some(
                "UPDATE d SET a = (SELECT __row_value1 FROM (SELECT max(n) AS __row_value1, 'z' AS __row_value2 FROM e WHERE e.k > d.id) AS __row_values), \
                 b = (SELECT __row_value2 FROM (SELECT max(n) AS __row_value1, 'z' AS __row_value2 FROM e WHERE e.k > d.id) AS __row_values) WHERE id = 1"
            )
        );
        // One whose row may be another the next time is written whole, and
        // told as one row by its columns.
        let text = row_assignments("UPDATE d SET (a, b) = (SELECT p, nx() AS z FROM e ORDER BY z DESC, p LIMIT 1), (c, e) = (SELECT p, nx() FROM e)")
            .unwrap()
            .unwrap();
        let row = "FROM (SELECT p AS __row_value1, nx() AS __row_value2 FROM e ORDER BY 2 DESC, p LIMIT 1) AS __row_values)";
        assert!(text.starts_with(&format!("UPDATE d SET a = (SELECT __row_value1 {row}, b = (SELECT __row_value2 {row}, c = ")), "{text}");
        let mut found = Vec::new();
        let mut from = 0;
        while let Some(value) = super::next_row_value(&text, from) {
            from = value.end;
            found.push((value.column, value.row));
        }
        assert_eq!(found.iter().map(|f| f.0).collect::<Vec<_>>(), [1, 2, 1, 2], "{text}");
        assert!(found[0].1 == found[1].1 && found[1].1 != found[2].1 && found[2].1 == found[3].1, "{text}");
        let calls: Vec<usize> = text.match_indices("nx()").map(|(at, _)| at).collect();
        assert_eq!(super::same_in_row_values(&text, &calls), [None, Some(0), None, Some(2)], "{text}");
        assert!(found[0].1.starts_with("SELECT __row_value1, __row_value2 FROM (SELECT p AS"));
        for (query, row) in [
            ("SELECT DISTINCT p, q AS z FROM e ORDER BY z", "SELECT DISTINCT p AS __row_value1, q AS __row_value2 FROM e ORDER BY 2 "),
            (
                "SELECT DISTINCT ON (k) p, q FROM e ORDER BY k, q DESC",
                "SELECT DISTINCT ON (k) p AS __row_value1, q AS __row_value2 FROM e ORDER BY k, q DESC ",
            ),
            ("SELECT ALL p, nx() FROM e", "SELECT p AS __row_value1, nx() AS __row_value2 FROM e"),
            (
                "SELECT e.p, q FROM e UNION SELECT 1, 2 ORDER BY p DESC LIMIT 1",
                "SELECT e.p AS __row_value1, q AS __row_value2 FROM e UNION SELECT 1, 2 ORDER BY 1 DESC LIMIT 1",
            ),
        ] {
            let text = row_assignments(&format!("UPDATE d SET (a, b) = ({query})")).unwrap().unwrap();
            assert!(text.contains(&format!("a = (SELECT __row_value1 FROM ({row}) AS __row_values)")), "{text}");
        }
        assert!(super::next_row_value("SELECT ' AS __row_values (SELECT __row_value1 FROM (', (SELECT p FROM e)", 0).is_none());
        for (query, anew) in [
            ("SELECT nx(), 1", true),
            ("SELECT \"Nx\"(1), 1", true),
            ("SELECT random(), 1", true),
            ("SELECT nextval('s'), 1", true),
            ("SELECT upper(a), count(*), 'nx()' FROM e WHERE a IN (1, 2) AND b = cast(c AS numeric(5, 2))", false),
            ("SELECT to_char(a, 'YY'), string_agg(b, ',') FROM e", false),
            ("SELECT count(*) FROM generate_series(1, 3) g WHERE g < 2", false),
            ("SELECT x FROM unnest(e.a) AS u(x)", false),
            ("SELECT nx() AS u FROM unnest(e.a) AS u(x)", true),
        ] {
            assert_eq!(super::may_answer_anew(query), anew, "{query}");
        }
        assert!(super::contains_aggregate_call("COUNT (*) + 1") && !super::contains_aggregate_call("'max(x)'") && !super::contains_aggregate_call("maxim(x)"));
        assert_eq!(
            row_assignments("UPDATE oc SET (n, s) = 1 WHERE TRUE").unwrap_err(),
            "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
        );
        assert_eq!(
            row_assignments("UPDATE oc SET (n, s) = (1) WHERE TRUE").unwrap_err(),
            "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
        );
        assert_eq!(
            row_assignments("UPDATE d SET (a, b) = ROW(1)").unwrap_err(),
            "number of columns does not match number of values"
        );
        assert_eq!(row_assignments("UPDATE d SET a = (1 + 2) WHERE b = 1").unwrap(), None);
        assert_eq!(row_assignments("SELECT (a, b) = (1, 2) FROM d").unwrap(), None);
        // Behind a WITH, and in one: each part's query is its own.
        assert_eq!(row_assignments_in("UPDATE d SET (a, b) = (1, 2)").unwrap().as_deref(), Some("UPDATE d SET a = 1, b = 2 "));
        assert_eq!(
            row_assignments_in("WITH x AS (UPDATE d SET (a, b) = (1, 2) RETURNING a) UPDATE e SET (p, q) = (SELECT a, 1 FROM x WHERE a > e.p)")
                .unwrap()
                .as_deref(),
            Some(
                "WITH x AS (UPDATE d SET a = 1, b = 2 RETURNING a) \
                 UPDATE e SET p = (SELECT a FROM x WHERE a > e.p), q = (SELECT 1 FROM x WHERE a > e.p) "
            )
        );
        let same = "UPDATE d SET (a, b) = (SELECT random(), 1 FROM e)";
        let text = row_assignments_in(&format!("WITH x AS ({same}) {same}")).unwrap().unwrap();
        assert_eq!((text.matches(" AS __row_values)").count(), text.matches(" AS __row_values_p1_)").count()), (2, 2), "{text}");
        assert_eq!(
            row_assignments_in("WITH x AS (VALUES (1)) UPDATE d SET (a, b) = (1, 2) WHERE c = 1").unwrap().as_deref(),
            Some("WITH x AS (VALUES (1)) UPDATE d SET a = 1, b = 2 WHERE c = 1")
        );
        assert_eq!(row_assignments_in("WITH x AS (SELECT 1) UPDATE d SET a = 1 WHERE (a, b) = (1, 2)").unwrap(), None);
        assert_eq!(row_assignments_in("WITH x AS (SELECT 1) UPDATE d SET (a, b) = (1)"), Err(
            "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression".to_string()
        ));
    }
}

#[cfg(test)]
mod named_window_tests {
    use super::named_windows;

    #[test]
    fn a_named_window_is_written_where_it_is_used() {
        assert_eq!(
            named_windows("SELECT id, rank() OVER w, dense_rank() OVER w FROM t1 WINDOW w AS (ORDER BY sm) ORDER BY id LIMIT 5").unwrap().as_deref(),
            Some("SELECT id, rank() OVER (ORDER BY sm), dense_rank() OVER (ORDER BY sm) FROM t1 ORDER BY id LIMIT 5")
        );
        assert_eq!(
            named_windows("SELECT sum(x) OVER (b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t WINDOW a AS (PARTITION BY p), b AS (a ORDER BY x)").unwrap().as_deref(),
            Some("SELECT sum(x) OVER (PARTITION BY p ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t ")
        );
        assert!(named_windows("SELECT rank() OVER nope FROM t WINDOW w AS (ORDER BY x)").is_err());
        assert_eq!(named_windows("SELECT rank() OVER (ORDER BY x) FROM t").unwrap(), None);
        assert!(named_windows("SELECT rank() OVER nope FROM t").is_err());
        assert_eq!(named_windows("SELECT over AS x FROM t").unwrap(), None);
        assert_eq!(
            named_windows("SELECT sum(k) OVER w FROM a WINDOW w AS (ORDER BY id) UNION ALL SELECT sum(k) OVER w FROM a WINDOW w AS (ORDER BY id DESC) ORDER BY 1").unwrap().as_deref(),
            Some("SELECT sum(k) OVER (ORDER BY id) FROM a UNION ALL SELECT sum(k) OVER (ORDER BY id DESC) FROM a ORDER BY 1")
        );
        assert!(named_windows("SELECT sum(k) OVER w FROM a UNION SELECT sum(k) OVER w FROM a WINDOW w AS (ORDER BY id)").is_err());
    }
}

#[cfg(test)]
mod multibyte_text_tests {
    use super::*;

    #[test]
    fn parts_are_put_in_in_any_order() {
        let put = |edits: Vec<(std::ops::Range<usize>, &str)>| put_in("f() é g()", edits.into_iter().map(|(at, t)| (at, t.to_string())).collect());
        assert_eq!(put(vec![(7..10, "2"), (0..3, "one")]), "one é 2");
        assert_eq!(put(vec![(0..3, "")]), " é g()");
        assert_eq!(put(Vec::new()), "f() é g()");
    }

    /// Statements that wake each pass: quantified array casts, row
    /// assignments, named windows, derived column lists, shorthands,
    /// operators, samples, typed literals, string forms, catalogue casts.
    const TRIGGERS: &[&str] = &[
        "SELECT * FROM t WHERE a = ANY('{1,2}'::int[]) AND b <> ALL(ARRAY[1,2]::bigint[]) OR c = SOME('{x}'::text[])",
        "UPDATE t SET (a, b) = (1, 'x') WHERE c = 'y' RETURNING a",
        "SELECT sum(a) OVER w, rank() OVER (w ORDER BY c) FROM t WINDOW w AS (PARTITION BY b)",
        "SELECT d.x FROM (SELECT a, b FROM t) AS d(x, y)",
        "TABLE t",
        "CREATE UNLOGGED TABLE t (a INT, b TEXT)",
        "SELECT a INTO t2 FROM t WHERE b = 'z'",
        "WITH x AS MATERIALIZED (SELECT 1) SELECT * FROM x",
        "SELECT ROW(1, 'a') = ROW(1, 'a'), (a, b) IN (SELECT 1, 2) FROM t",
        "SELECT a || 'x', a ~ 'b', a !~* 'c', a ^@ 'd' FROM t",
        "SELECT * FROM t TABLESAMPLE BERNOULLI (10) REPEATABLE (1)",
        "SELECT DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00+02', INTERVAL '1 day'",
        "SELECT E'a\\nb', U&'d\\0061t', $$q$$, $t$q$t$ FROM t",
        "SELECT ARRAY(SELECT a FROM t), 't'::regclass, to_regclass('t')",
        "SELECT * FROM t WHERE a > ANY (SELECT b FROM u) AND a < ALL (SELECT c FROM v)",
        "SELECT \"lower\"(\"public\".\"t\".\"a\") FROM \"public\".\"t\" WHERE x IN (WITH c AS (SELECT 1 AS a) SELECT a FROM c)",
        "SELECT (SELECT(count(a) > 0) FROM t), s FROM string_to_array('a,b', ',') s, CAST(format('%I', 't') AS regclass)",
        "SELECT \"MixedCase\", Lower FROM T -- note\nWHERE /* c */ x = 1",
        "UPDATE stores SET name = 'Probe', guest_buttons = '[{\"label\":\"Call the waiter\"}]', basic_guest_buttons = '[]' WHERE id = 's1' RETURNING id",        "SELECT 1 WHERE NOT EXISTS (SELECT 'x' WHERE a = 'y') AND EXISTS (SELECT 1) OR EXISTS (SELECT 2 WHERE b > 3)",
        "WITH q AS (SELECT 1) (SELECT a, (VALUES (b)) FROM LATERAL f(1) t LIMIT 5 FOR SHARE) ORDER BY a FOR UPDATE OF \"t\", u NOWAIT",
        "((SELECT a FROM t OFFSET 1) FETCH FIRST ROW ONLY FOR UPDATE)",
    ];

    /// Every pass over every trigger statement with a 2-, 3- and 4-byte
    /// character put at every position: no pass may slice text inside a
    /// character. One did (`quantified_array_casts`), and the server handler
    /// panicked on an ORM UPDATE of a row with Greek text in it.
    #[test]
    fn a_tests_operand_is_the_whole_comparison() {
        for (sql, grouped) in [
            ("SELECT id FROM t WHERE x LIKE y IS NULL", "SELECT id FROM t WHERE (x LIKE y) IS NULL"),
            ("SELECT id FROM t WHERE EXISTS(SELECT 1) IS NOT NULL AND a", "SELECT id FROM t WHERE (EXISTS(SELECT 1)) IS NOT NULL AND a"),
            ("SELECT id FROM t WHERE NOT EXISTS (SELECT 1) IS NULL", "SELECT id FROM t WHERE NOT ((EXISTS (SELECT 1)) IS NULL)"),
            ("SELECT x NOT LIKE 'a%' is true, b", "SELECT (x NOT LIKE 'a%') is true, b"),
            ("SELECT a, m BETWEEN 1 AND 2 IS NULL FROM t", "SELECT a, (m BETWEEN 1 AND 2) IS NULL FROM t"),
            ("SELECT 1 WHERE a = 1 AND b IN (1, 2) IS UNKNOWN OR c", "SELECT 1 WHERE a = 1 AND (b IN (1, 2)) IS UNKNOWN OR c"),
            ("SELECT a = CASE WHEN b = 1 IS NULL THEN 1 END IS NULL", "SELECT (a = CASE WHEN (b = 1) IS NULL THEN 1 END) IS NULL"),
            ("UPDATE t SET p = x LIKE y IS NULL, q = a > b ISNULL WHERE x ~ 'é' IS NULL", "UPDATE t SET p = (x LIKE y) IS NULL, q = (a > b) IS NULL WHERE (x ~ 'é') IS NULL"),
            ("SELECT id isnull, a.n NotNull FROM t WHERE NOT x = 1 NOTNULL", "SELECT id IS NULL, a.n IS NOT NULL FROM t WHERE NOT ((x = 1) IS NOT NULL)"),
            ("SELECT count(*)ISNULL, 'é'ISNULL", "SELECT count(*) IS NULL, 'é' IS NULL"),
            ("SELECT a <= /* IS */ b -- IS NULL\n IS NULL", "SELECT (a <= /* IS */ b) -- IS NULL\n IS NULL"),
            ("SELECT NOT (1 = 1) IS NULL", "SELECT NOT ((1 = 1) IS NULL)"),
            ("CREATE TABLE c (a text CHECK (a LIKE 'x%' IS NOT FALSE))", "CREATE TABLE c (a text CHECK ((a LIKE 'x%') IS NOT FALSE))"),
            ("SELECT DISTINCT ON (a) a = 1 IS NULL", "SELECT DISTINCT ON (a) (a = 1) IS NULL"),
            ("SELECT a::timestamp with time zone = b IS NULL", "SELECT (a::timestamp with time zone = b) IS NULL"),
        ] {
            assert_eq!(super::tested_conditions_grouped(sql).as_deref(), Some(grouped), "{sql}");
        }
        for sql in [
            "SELECT a IS NULL, NOT b IS NOT NULL, (a = b) IS TRUE, a || b IS NULL FROM t WHERE a = 1 AND b IS NULL",
            "UPDATE t SET p = x IS NULL, q = DEFAULT, r = y IS NULL WHERE id = 1",
            "SELECT a IS NOT DISTINCT FROM b, \"is\" = 1, 'x = 1 IS NULL'",
            "COMMENT ON COLUMN t.c IS NULL",
            "SELECT m BETWEEN 1 AND 2 AND b IS NULL FROM t WHERE a = b OR c IS NULL",
            "SELECT $$ a = b IS NULL $$",
            "CREATE FUNCTION isnull(int) RETURNS boolean",
            "SELECT isnull(a, 0), t.isnull, 1 AS notnull, \"isnull\" FROM t",
        ] {
            assert_eq!(super::tested_conditions_grouped(sql), None, "{sql}");
        }
    }

    #[test]
    fn no_pass_cuts_a_multibyte_character() {
        type Pass = fn(&str);
        let passes: &[(&str, Pass)] = &[
            ("catalog_syntax", |s| drop(catalog_syntax(s))),
            ("array_subqueries", |s| drop(array_subqueries(s))),
            ("row_assignments", |s| drop(row_assignments(s))),
            ("values_operands", |s| drop(super::values_operands(s))),
            ("array_of_columns", |s| { let _ = super::array_of_columns(s); }),
            ("named_windows", |s| drop(named_windows(s))),
            ("derived_column_lists", |s| drop(derived_column_lists(s))),
            ("statement_shorthands", |s| drop(statement_shorthands(s))),
            ("quantifiers_apart", |s| drop(quantifiers_apart(s))),
            ("tested_conditions_grouped", |s| drop(tested_conditions_grouped(s))),
            ("flatten_whitespace", |s| drop(flatten_whitespace(s))),
            ("identifier_with_doubled_quote", |s| { let _ = identifier_with_doubled_quote(s); }),
            ("typed_literals_as_casts", |s| drop(typed_literals_as_casts(s))),
            ("quantified_subqueries", |s| drop(quantified_subqueries(s))),
            ("find_quantified_subquery", |s| drop(find_quantified_subquery(s))),
            ("text_operators", |s| drop(text_operators(s))),
            ("tablesample", |s| drop(tablesample(s))),
            ("fold_core_statement", |s| drop(fold_core_statement(s))),
            ("fold_unquoted_identifiers", |s| drop(fold_unquoted_identifiers(s))),
            ("normalize_string_literals", |s| drop(normalize_string_literals(s))),
            ("zone_free_timestamp_literals", |s| drop(zone_free_timestamp_literals(s))),
            ("from_less_exists", |s| drop(from_less_exists(s))),
            ("plain_branch_parentheses", |s| drop(plain_branch_parentheses(s))),
            ("nested_branch_parentheses", |s| drop(nested_branch_parentheses(s))),
            ("repeated_clause", |s| drop(repeated_clause(s))),
            ("one_locking_clause", |s| drop(one_locking_clause(s))),
            ("locks_inside", |s| drop(locks_inside(s))),
            ("first_laterals", |s| drop(first_laterals(s))),
        ];
        let mut failures = Vec::new();
        for base in TRIGGERS {
            for at in (0..=base.len()).filter(|&i| base.is_char_boundary(i)) {
                for ch in ["Δ", "€", "😀"] {
                    let sql = format!("{}{}{}", &base[..at], ch, &base[at..]);
                    for (name, pass) in passes {
                        if std::panic::catch_unwind(|| pass(&sql)).is_err() {
                            failures.push(format!("{name}: {sql}"));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{} panics, first: {:#?}", failures.len(), &failures[..failures.len().min(10)]);
    }
}

#[cfg(test)]
mod keyword_prefix_tests {
    use super::starts_with_keyword;

    /// A keyword is a whole word. `count(selected_branches)` was a subquery
    /// named "selected_branches" while only the prefix was asked.
    #[test]
    fn a_keyword_is_a_whole_word() {
        for text in ["SELECT 1", "select\n1", "Select(1)", "SELECT", "SELECT*", "select'x'", "SELECT\"a\""] {
            assert!(starts_with_keyword(text, "SELECT"), "{text}");
        }
        for text in ["selected", "selected_branches", "selection = 1", "SELECT_1", "select9", "selecté", "sel", "", " SELECT 1"] {
            assert!(!starts_with_keyword(text, "SELECT"), "{text}");
        }
        assert!(starts_with_keyword("with q AS (SELECT 1)", "WITH"));
        assert!(!starts_with_keyword("with_x + 1", "WITH"));
        assert!(!starts_with_keyword("withdrawn", "WITH"));
        assert!(starts_with_keyword("VALUES (1)", "VALUES"));
        assert!(!starts_with_keyword("values_n", "VALUES"));
    }
}

#[cfg(test)]
mod branch_parentheses_tests {
    use super::*;

    fn plain(sql: &str) -> String {
        plain_branch_parentheses(sql).into_owned()
    }

    #[test]
    fn parentheses_that_group_nothing_are_removed() {
        assert_eq!(plain("(SELECT a FROM t)"), "SELECT a FROM t");
        assert_eq!(plain("(SELECT a FROM t) EXCEPT (SELECT 1) ORDER BY 1"), "SELECT a FROM t EXCEPT SELECT 1 ORDER BY 1");
        assert_eq!(plain("SELECT 9 UNION ALL (SELECT a FROM t WHERE EXISTS (SELECT 1))"), "SELECT 9 UNION ALL SELECT a FROM t WHERE EXISTS (SELECT 1)");
        assert_eq!(plain("((SELECT 1)) UNION ALL ((SELECT 2));"), "SELECT 1 UNION ALL SELECT 2");
        // The whole query alone: the same without them, whatever it ends in.
        assert_eq!(plain("(SELECT a FROM t ORDER BY a LIMIT 1)"), "SELECT a FROM t ORDER BY a LIMIT 1");
        assert_eq!(plain("(SELECT a FROM t) ORDER BY a LIMIT 1"), "SELECT a FROM t ORDER BY a LIMIT 1");
        assert_eq!(plain("(SELECT 1 UNION SELECT 2) ORDER BY 1"), "SELECT 1 UNION SELECT 2 ORDER BY 1");
        assert_eq!(plain("((SELECT a FROM t ORDER BY a LIMIT 1)) FOR UPDATE"), "SELECT a FROM t ORDER BY a LIMIT 1 FOR UPDATE");
        // A clause after them is the query's own, in its place.
        assert_eq!(plain("(SELECT a FROM t LIMIT 5) ORDER BY a FOR UPDATE"), "SELECT a FROM t ORDER BY a LIMIT 5 FOR UPDATE");
        assert_eq!(plain("(SELECT a FROM t ORDER BY a) OFFSET 1 FOR UPDATE"), "SELECT a FROM t ORDER BY a OFFSET 1 FOR UPDATE");
        assert_eq!(plain("(SELECT a FROM t FETCH FIRST 2 ROWS ONLY) OFFSET 1"), "SELECT a FROM t OFFSET 1 FETCH FIRST 2 ROWS ONLY");
        assert_eq!(plain("WITH q AS (SELECT 1) (SELECT a FROM t LIMIT 5) ORDER BY a"), "WITH q AS (SELECT 1) SELECT a FROM t ORDER BY a LIMIT 5");
    }

    #[test]
    fn a_clause_inside_and_after_the_parentheses_is_refused() {
        for (sql, message) in [
            ("(SELECT a FROM t ORDER BY a LIMIT 2) ORDER BY a DESC", Some("multiple ORDER BY clauses not allowed")),
            ("(SELECT a FROM t LIMIT 5) FOR UPDATE LIMIT 1;", Some("multiple LIMIT clauses not allowed")),
            ("(SELECT a FROM t FETCH FIRST ROW ONLY) LIMIT 1", Some("multiple LIMIT clauses not allowed")),
            ("(SELECT a FROM t OFFSET 1) OFFSET 1", Some("multiple OFFSET clauses not allowed")),
            ("WITH q AS (SELECT 1) (WITH r AS (SELECT 2) SELECT * FROM r) LIMIT 1", Some("multiple WITH clauses not allowed")),
            ("WITH q AS (SELECT 1) ((WITH r AS (SELECT 2) SELECT * FROM r))", Some("multiple WITH clauses not allowed")),
            ("WITH q AS (SELECT 1) (WITH r AS (SELECT 2) SELECT * FROM r) UNION SELECT 3", None),
            ("(SELECT a FROM t LIMIT 5) ORDER BY a", None),
            ("(SELECT a FROM t LIMIT 1) UNION ALL (SELECT a FROM t LIMIT 1) LIMIT 1", None),
            ("SELECT a FROM (SELECT a FROM t LIMIT 1) q LIMIT 1", None),
            ("SELECT * FROM ((SELECT 1 LIMIT 1) LIMIT 1) q", Some("multiple LIMIT clauses not allowed")),
            ("SELECT 1 WHERE 1 IN ( ((SELECT 1 ORDER BY 1)) ORDER BY 1 )", Some("multiple ORDER BY clauses not allowed")),
            ("SELECT * FROM ((SELECT 1 LIMIT 1) ORDER BY 1) q", None),
            ("(VALUES (1) LIMIT 1) LIMIT 1", Some("multiple LIMIT clauses not allowed")),
        ] {
            assert_eq!(repeated_clause(sql).as_deref(), message, "{sql}");
        }
        for (sql, refused) in [
            ("SELECT * FROM (WITH q AS (SELECT 1) (WITH r AS (SELECT 2) SELECT * FROM r)) z", true),
            ("WITH q AS (WITH r AS (SELECT 2) SELECT * FROM r) (SELECT * FROM q)", false),
            ("INSERT INTO t (a) WITH q AS (SELECT 1) (WITH r AS (SELECT 2) SELECT * FROM r)", true),
            ("INSERT INTO t WITH q AS (SELECT 1) (SELECT * FROM q)", false),
            ("SELECT ') (WITH' FROM (WITH q AS (SELECT 1 AS a) SELECT a FROM q) z", false),
        ] {
            assert_eq!(repeated_with(sql).is_some(), refused, "{sql}");
        }
    }

    #[test]
    fn locking_clauses_that_follow_one_another_are_one() {
        for (sql, one) in [
            ("SELECT a FROM t FOR SHARE FOR UPDATE", Some("SELECT a FROM t FOR UPDATE")),
            ("SELECT a FROM t FOR UPDATE SKIP LOCKED FOR KEY SHARE NOWAIT", Some("SELECT a FROM t FOR UPDATE NOWAIT")),
            ("SELECT a FROM t FOR SHARE OF t FOR NO KEY UPDATE OF t", Some("SELECT a FROM t FOR NO KEY UPDATE OF t")),
            ("SELECT a FROM t, u FOR UPDATE FOR SHARE OF u", Some("SELECT a FROM t, u FOR UPDATE")),
            // One relation is locked harder than the other: both are kept.
            ("SELECT a FROM t, u FOR SHARE FOR UPDATE OF u", None),
            ("SELECT a FROM t FOR UPDATE", None),
            ("SELECT 'FOR SHARE FOR UPDATE' FROM t FOR UPDATE", None),
        ] {
            assert_eq!(one_locking_clause(sql).as_deref(), one, "{sql}");
        }
        let (clauses, end) = LockingClause::read_all("FOR SHARE FOR UPDATE OF u, \"V w\" NOWAIT LIMIT 1");
        assert_eq!((clauses.len(), end), (2, "FOR SHARE FOR UPDATE OF u, \"V w\" NOWAIT".len()));
        assert_eq!(LockingClause::of_relation(&clauses, "t").as_deref(), Some("FOR SHARE"));
        assert_eq!(LockingClause::of_relation(&clauses, "V w").as_deref(), Some("FOR UPDATE NOWAIT"));
        assert_eq!(LockingClause::of_relation(&clauses[1..], "t"), None);
        assert_eq!(LockingClause::names(&clauses), None);
        assert_eq!(LockingClause::names(&clauses[1..]), Some(vec!["u".to_string(), "V w".to_string()]));
    }

    #[test]
    fn the_first_item_of_a_from_needs_no_lateral() {
        for (sql, plain) in [
            ("SELECT (SELECT max(x) FROM LATERAL (SELECT t.a AS x) l) FROM t", Some("SELECT (SELECT max(x) FROM (SELECT t.a AS x) l) FROM t")),
            ("SELECT * FROM lateral f(1) x, LATERAL g(x) y", Some("SELECT * FROM f(1) x, LATERAL g(x) y")),
            ("SELECT * FROM t, LATERAL (SELECT t.a) l", None),
            ("UPDATE t SET a = 1 FROM LATERAL (SELECT 1) l", None),
            ("SELECT 'FROM LATERAL (SELECT 1)'", None),
        ] {
            assert_eq!(first_laterals(sql).as_deref(), plain, "{sql}");
        }
    }

    #[test]
    fn a_locking_clause_outside_parentheses_goes_into_them() {
        for (sql, inside) in [
            ("(SELECT a FROM t LIMIT 1) FOR SHARE", "SELECT a FROM t LIMIT 1 FOR SHARE"),
            ("((SELECT a FROM t) FOR UPDATE)", "SELECT a FROM t FOR UPDATE"),
            ("(SELECT a FROM t LIMIT 5 FOR UPDATE) ORDER BY a", "SELECT a FROM t ORDER BY a LIMIT 5 FOR UPDATE"),
            ("(SELECT a FROM t FOR SHARE) FOR UPDATE", "SELECT a FROM t FOR SHARE FOR UPDATE"),
            ("WITH q AS (SELECT 1) (SELECT a FROM t) FOR UPDATE", "WITH q AS (SELECT 1) SELECT a FROM t FOR UPDATE"),
            ("WITH q AS ((SELECT a FROM t) FOR UPDATE) SELECT * FROM q", "WITH q AS (SELECT a FROM t FOR UPDATE) SELECT * FROM q"),
            ("SELECT * FROM (((SELECT a FROM t)) ORDER BY a FOR NO KEY UPDATE) q", "SELECT * FROM (SELECT a FROM t ORDER BY a FOR NO KEY UPDATE) q"),
        ] {
            assert_eq!(locks_inside(sql).as_deref(), Some(inside), "{sql}");
        }
        for sql in [
            "SELECT a FROM t WHERE (a = 1) FOR UPDATE",
            "SELECT * FROM (SELECT a FROM t) q FOR UPDATE",
            "SELECT substring((SELECT share FROM t) FOR 2)",
            "(SELECT a FROM t LIMIT 5) FOR UPDATE LIMIT 1",
            "SELECT '((SELECT 1) FOR UPDATE)'",
            "INSERT INTO c (SELECT a FROM t) FOR UPDATE",
        ] {
            assert_eq!(locks_inside(sql), None, "{sql}");
        }
    }

    #[test]
    fn parentheses_that_group_are_kept_or_made_a_derived_table() {
        // A branch's own ORDER BY and LIMIT are its own.
        for sql in [
            "(SELECT a FROM t ORDER BY a LIMIT 1) UNION ALL (SELECT a FROM t ORDER BY a DESC LIMIT 1)",
            "(SELECT a FROM t ORDER BY a LIMIT 2) ORDER BY a DESC",
            "SELECT 1 UNION (SELECT a FROM t LIMIT 1)",
        ] {
            assert!(matches!(plain_branch_parentheses(sql), Cow::Borrowed(_)), "{sql}");
        }
        // A group decides the order of evaluation: a derived table.
        assert_eq!(
            plain("(SELECT 1 UNION SELECT 2) INTERSECT SELECT 2"),
            "SELECT * FROM (SELECT 1 UNION SELECT 2) __set_branch0 INTERSECT SELECT 2"
        );
        assert_eq!(
            plain("((SELECT 1) UNION (SELECT 2)) INTERSECT (SELECT 2)"),
            "SELECT * FROM (SELECT 1 UNION SELECT 2) __set_branch0 INTERSECT SELECT 2"
        );
        assert_eq!(
            plain("SELECT 1 EXCEPT ALL (SELECT 1 UNION SELECT 2)"),
            "SELECT 1 EXCEPT ALL SELECT * FROM (SELECT 1 UNION SELECT 2) __set_branch1"
        );
        // The names these rewrites make are not a catalogue's to the role
        // guard, which reads the rewritten statement: it refused a client's
        // `(SELECT 1 UNION SELECT 2) INTERSECT SELECT 2` as a read of "a
        // system catalog" when the alias began `__rdb_`.
        for sql in [
            plain("(SELECT 1 UNION SELECT 2) INTERSECT SELECT 2"),
            plain("SELECT 1 EXCEPT ALL (SELECT 1 UNION SELECT 2)"),
            row_assignments("UPDATE d SET (a, b) = (SELECT max(n) AS m, 'z' FROM e WHERE e.k > d.id) WHERE id = 1").unwrap().unwrap(),
        ] {
            assert!(!crate::core::rql::privileges::may_name_catalog(&sql), "{sql}");
            assert_eq!(crate::core::rql::privileges::catalog_refusal(&sql), None, "{sql}");
        }
    }

    #[test]
    fn anything_else_is_left_as_written() {
        for sql in [
            "SELECT a FROM t WHERE id = 1",
            "SELECT a FROM t WHERE b IN ('x', 'union') UNION ALL SELECT 7",
            "SELECT '(SELECT 1) UNION (SELECT 2)'",
            "SELECT a FROM (SELECT 1 AS a) d UNION SELECT 2",
            "INSERT INTO t VALUES (1)",
            "(VALUES (1), (2))",
            // Multibyte text beside the parentheses.
            "SELECT 'é(ü' UNION ALL SELECT 'ß)'",
        ] {
            assert!(matches!(plain_branch_parentheses(sql), Cow::Borrowed(_)), "{sql}");
        }
        assert_eq!(plain("(SELECT 'é) UNION (ü' AS t) UNION ALL (SELECT 'ß')"), "SELECT 'é) UNION (ü' AS t UNION ALL SELECT 'ß'");
    }

    #[test]
    fn only_the_parentheses_around_the_whole_are_removed() {
        assert_eq!(without_outer_parentheses(" ((SELECT 1)) "), "SELECT 1");
        assert_eq!(without_outer_parentheses("SELECT 9, round(2.5, 1)"), "SELECT 9, round(2.5, 1)");
        assert_eq!(without_outer_parentheses("(SELECT 9, CAST(NULL AS numeric))"), "SELECT 9, CAST(NULL AS numeric)");
        assert_eq!(without_outer_parentheses("(SELECT 1) UNION (SELECT 2)"), "(SELECT 1) UNION (SELECT 2)");
        assert_eq!(without_outer_parentheses("(SELECT ')'"), "(SELECT ')'");
    }

    #[test]
    fn a_query_inside_parentheses_is_read_the_same_way() {
        let nested = |sql: &str| nested_branch_parentheses(sql).into_owned();
        assert_eq!(nested("SELECT a FROM t WHERE a IN ((SELECT 1) UNION (SELECT 2))"), "SELECT a FROM t WHERE a IN (SELECT 1 UNION SELECT 2)");
        assert_eq!(nested("SELECT EXISTS ((SELECT 1) EXCEPT (SELECT 1))"), "SELECT EXISTS (SELECT 1 EXCEPT SELECT 1)");
        assert_eq!(nested("SELECT ((SELECT 1) UNION (SELECT 1)) AS one"), "SELECT (SELECT 1 UNION SELECT 1) AS one");
        // The parentheses of a call are its own.
        assert_eq!(nested("SELECT sum((SELECT 1 UNION SELECT 1)) FROM t"), "SELECT sum((SELECT 1 UNION SELECT 1)) FROM t");
        assert_eq!(nested("SELECT sum(((SELECT 1) UNION (SELECT 1))) FROM t"), "SELECT sum((SELECT 1 UNION SELECT 1)) FROM t");
        assert_eq!(nested("SELECT 1 IN ((SELECT 1 UNION SELECT 1))"), "SELECT 1 IN (SELECT 1 UNION SELECT 1)");
        assert_eq!(nested("SELECT a FROM t WHERE a IN (SELECT 1 UNION (SELECT b FROM u))"), "SELECT a FROM t WHERE a IN (SELECT 1 UNION SELECT b FROM u)");
        // A group inside a group.
        assert_eq!(
            nested("SELECT a FROM t WHERE a IN ((SELECT 1) EXCEPT ((SELECT 2) UNION (SELECT 3)))"),
            "SELECT a FROM t WHERE a IN (SELECT 1 EXCEPT SELECT * FROM (SELECT 2 UNION SELECT 3) __set_branch1)"
        );
        for sql in [
            "SELECT a FROM t WHERE (a = 1) AND ((b = 2) OR (c = 3))",
            "SELECT ((SELECT 1) + (SELECT 2)) UNION ALL SELECT 3",
            "SELECT ((SELECT 1), (SELECT 2)) UNION ALL SELECT (3, 4)",
            "SELECT '((SELECT 1) UNION (SELECT 2))' UNION ALL SELECT 'x'",
            "SELECT a FROM t WHERE a IN (SELECT b FROM u UNION SELECT c FROM v)",
            "SELECT a FROM t WHERE a IN ((SELECT b FROM u ORDER BY b LIMIT 1) UNION ALL (SELECT c FROM v ORDER BY c LIMIT 1))",
        ] {
            assert!(matches!(nested_branch_parentheses(sql), Cow::Borrowed(_)), "{sql}");
        }
    }

    #[test]
    fn a_source_query_in_parentheses_is_read_as_a_query() {
        let source = |sql: &str| source_query_parentheses(sql).into_owned();
        assert_eq!(source("INSERT INTO t (a, b) (SELECT 1, 2)"), "INSERT INTO t (a, b) SELECT 1, 2");
        assert_eq!(source("INSERT INTO t (SELECT a, b FROM s)"), "INSERT INTO t SELECT a, b FROM s");
        assert_eq!(source("insert into \"T x\" ((SELECT 1))"), "insert into \"T x\" SELECT 1");
        assert_eq!(
            source("INSERT INTO t (a) (SELECT 1) UNION ALL (SELECT 2) ON CONFLICT (a) DO NOTHING RETURNING a"),
            "INSERT INTO t (a) SELECT 1 UNION ALL SELECT 2 ON CONFLICT (a) DO NOTHING RETURNING a"
        );
        assert_eq!(
            source("INSERT INTO t (a) OVERRIDING SYSTEM VALUE (SELECT 1) RETURNING a"),
            "INSERT INTO t (a) OVERRIDING SYSTEM VALUE SELECT 1 RETURNING a"
        );
        assert_eq!(source("CREATE TABLE c AS (SELECT a FROM s) WITH NO DATA"), "CREATE TABLE c AS SELECT a FROM s WITH NO DATA");
        assert_eq!(source("CREATE TABLE c (x) AS (SELECT 1) UNION ALL (SELECT 2)"), "CREATE TABLE c (x) AS SELECT 1 UNION ALL SELECT 2");
        for (sql, expected) in [
            ("INSERT INTO t WITH q AS (SELECT 1) (SELECT * FROM q)", "INSERT INTO t WITH q AS (SELECT 1) SELECT * FROM q"),
            ("INSERT INTO t (a) WITH q AS (SELECT 1) (VALUES (5)) RETURNING a", "INSERT INTO t (a) WITH q AS (SELECT 1) VALUES (5) RETURNING a"),
            ("INSERT INTO t (WITH q AS (SELECT 1) SELECT * FROM q)", "INSERT INTO t WITH q AS (SELECT 1) SELECT * FROM q"),
            ("INSERT INTO t (a) (WITH q AS (SELECT 1) (SELECT * FROM q))", "INSERT INTO t (a) WITH q AS (SELECT 1) SELECT * FROM q"),
            ("INSERT INTO t (VALUES (5, 6))", "INSERT INTO t VALUES (5, 6)"),
            ("WITH q AS (SELECT 1) INSERT INTO t (VALUES (5, 6))", "WITH q AS (SELECT 1) INSERT INTO t VALUES (5, 6)"),
            ("CREATE TABLE c AS WITH q AS (SELECT 1 AS a) (SELECT a FROM q)", "CREATE TABLE c AS WITH q AS (SELECT 1 AS a) SELECT a FROM q"),
        ] {
            assert_eq!(source(sql), expected, "{sql}");
        }
        for sql in [
            "INSERT INTO t (a, b) VALUES (1, (SELECT 2))",
            "INSERT INTO t (a, b) SELECT 1, 2",
            "INSERT INTO t (values) SELECT 1",
            "INSERT INTO t WITH q AS (SELECT 1) SELECT * FROM q",
            "WITH q AS (SELECT 1) INSERT INTO t SELECT * FROM q",
            "INSERT INTO t VALUES ((SELECT 1))",
            "INSERT INTO t (a) VALUES ('(SELECT 1)')",
            "INSERT INTO t DEFAULT VALUES",
            "CREATE TABLE c (a int, b text)",
            "CREATE TABLE c AS SELECT 1",
            "UPDATE t SET a = (SELECT 1)",
        ] {
            assert!(matches!(source_query_parentheses(sql), Cow::Borrowed(_)), "{sql}");
        }
    }
}

#[cfg(test)]
mod from_less_exists_tests {
    use super::from_less_exists;

    #[test]
    fn a_from_less_exists_is_its_condition_and_nothing_else_is_rewritten() {
        for (sql, expected) in [
            ("SELECT EXISTS (SELECT 1)", "SELECT TRUE"),
            ("SELECT 1 WHERE NOT EXISTS (SELECT count(*), max(1) WHERE false)", "SELECT 1 WHERE FALSE"),
            ("SELECT NOT EXISTS (SELECT 1)", "SELECT FALSE"),
            ("SELECT 1 WHERE EXISTS (SELECT 1 WHERE false)", "SELECT 1 WHERE ((false) IS TRUE)"),
            ("SELECT 1 WHERE NOT EXISTS (SELECT 1 WHERE $1 = 2)", "SELECT 1 WHERE (($1 = 2) IS NOT TRUE)"),
            (
                "SELECT id FROM t WHERE exists(select 'é' where t.n > 5) AND n IS NULL",
                "SELECT id FROM t WHERE ((t.n > 5) IS TRUE) AND n IS NULL",
            ),
            (
                "SELECT 1 WHERE EXISTS (SELECT 1 WHERE NOT EXISTS (SELECT 2 WHERE a = 1))",
                "SELECT 1 WHERE ((((a = 1) IS NOT TRUE)) IS TRUE)",
            ),
        ] {
            assert_eq!(from_less_exists(sql).as_deref(), Some(expected), "{sql}");
        }
        // A relation, a clause that changes the count, a call or a subquery
        // in the select list, `*`, or no EXISTS at all: left as written.
        for sql in [
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM t)",
            "SELECT 1 WHERE EXISTS (SELECT 1 LIMIT 0)",
            "SELECT 1 WHERE EXISTS (SELECT 1 WHERE a = 1 OFFSET 1)",
            "SELECT 1 WHERE EXISTS (SELECT count(*), lower('x') WHERE false)",
            "SELECT 1 WHERE EXISTS (SELECT generate_series(1, 0))",
            "SELECT 1 WHERE EXISTS (SELECT (SELECT 1) WHERE true)",
            "SELECT 1 WHERE EXISTS (SELECT 1 UNION SELECT 2)",
            "SELECT 1 WHERE EXISTS (SELECT 1 GROUP BY 1 HAVING false)",
            "SELECT 1 WHERE EXISTS (SELECT *)",
            "SELECT 'EXISTS (SELECT 1)'",
            "SELECT not_exists (SELECT 1)",
            "SELECT exists_x FROM t",
        ] {
            assert_eq!(from_less_exists(sql), None, "{sql}");
        }
        // What the branches leave together is asked of the whole.
        assert_eq!(
            from_less_exists("SELECT a FROM t WHERE EXISTS (SELECT t.a EXCEPT SELECT b FROM u)").as_deref(),
            Some("SELECT a FROM t WHERE EXISTS (SELECT 1 FROM (SELECT t.a EXCEPT SELECT b FROM u) AS __set)")
        );
        assert_eq!(from_less_exists("SELECT EXISTS (SELECT 1 FROM (SELECT 1 INTERSECT SELECT 2) q)"), None);
        // Two columns of one name have names of their own there.
        assert_eq!(
            from_less_exists("SELECT EXISTS (SELECT 1, 1 EXCEPT SELECT a, a FROM t)").as_deref(),
            Some("SELECT EXISTS (SELECT 1 FROM (SELECT 1 AS __c1, 1 AS __c2 EXCEPT SELECT a, a FROM t) AS __set)")
        );
        assert_eq!(
            from_less_exists("SELECT EXISTS (SELECT a, b FROM t EXCEPT SELECT 1, 2 ORDER BY a)").as_deref(),
            Some("SELECT EXISTS (SELECT 1 FROM (SELECT a, b FROM t EXCEPT SELECT 1, 2 ORDER BY a) AS __set)")
        );
    }
}

#[cfg(test)]
mod spaced_identifier_tests {
    use super::*;

    #[test]
    fn a_quoted_names_spaces_are_stood_in_for_and_nothing_else() {
        assert_eq!(
            spaced_identifiers(r#"SELECT "Report Id", 'a "b c" d', $$ "e f" $$ FROM "t" -- "g h""#).as_deref(),
            Some(r#"SELECT "Report_0x20_Id", 'a "b c" d', $$ "e f" $$ FROM "t" -- "g h""#),
        );
        assert_eq!(spaced_identifiers(r#"SELECT "a", 'b c' FROM t"#), None);
        assert_eq!(spaced_identifiers(r#"SET default_transaction_isolation = "repeatable read""#), None);
        assert_eq!(
            spaced_identifiers(r#"SELECT "日本", "a b" FROM "tëst""#).as_deref(),
            Some(r#"SELECT "日本", "a_0x20_b" FROM "tëst""#),
        );
        assert_eq!(
            spaced_identifiers(r#"CREATE TABLE "a b" (c text COLLATE "no such")"#).as_deref(),
            Some(r#"CREATE TABLE "a_0x20_b" (c text COLLATE "no such")"#),
        );
        assert_eq!(shown_spaces("Report_0x20_Id"), "Report Id");
        assert_eq!(shown_spaces("plain"), "plain");
        assert_eq!(shown_spaces("a_0x3b_b"), "a;b");
    }

    #[test]
    fn a_quoted_names_punctuation_is_stood_in_for() {
        let stored = |sql: &str| stored_identifiers(sql, &|_| false);
        assert_eq!(
            stored(r#"SELECT t."a-b", 'x "c-d"', "a""b" FROM "s.t" t -- "e-f""#).as_deref(),
            Some(r#"SELECT t."a_0x2d_b", 'x "c-d"', "a_0x22_b" FROM "s_0x2e_t" t -- "e-f""#),
        );
        assert_eq!(stored(r#"SELECT a$b, "a$b", $1 FROM t LIMIT$2"#).as_deref(), Some(r#"SELECT a_0x24_b, "a_0x24_b", $1 FROM t LIMIT$2"#));
        // Names with none, spaces alone, and statements about no relation.
        for sql in [
            r#"SELECT "Plain", "with space" FROM t"#,
            r#"SELECT "?column?" FROM t"#,
            r#"SET default_transaction_isolation = "repeatable-read""#,
            r#"CREATE ROLE "r-1""#,
            r#"DROP ROLE "r-1", "r-2""#,
            r#"GRANT "r-1" TO "r-2""#,
            "SELECT $$ \"a-b\" $$",
        ] {
            assert_eq!(stored(sql), None, "{sql}");
        }
        // The relation of a GRANT, and not its role.
        assert_eq!(stored(r#"GRANT SELECT ON "t-1" TO "r-1""#).as_deref(), Some(r#"GRANT SELECT ON "t_0x2d_1" TO "r-1""#));
        assert_eq!(stored("GRANT SELECT ON t$1 TO r$1").as_deref(), Some("GRANT SELECT ON t_0x24_1 TO r$1"));
        // The names left as written are so without quotes, too: the statements
        // that look them up (`FETCH`, `CLOSE`, `DEALLOCATE`) are.
        for sql in ["DECLARE d$1 CURSOR FOR SELECT 1", "PREPARE p$1 AS SELECT 1", "EXECUTE p$1", "GRANT r$1 TO r$2", "DROP OWNED BY r$1, r$2"] {
            assert_eq!(stored(sql), None, "{sql}");
        }
        assert_eq!(stored("DECLARE d$1 CURSOR FOR SELECT a$b FROM t").as_deref(), Some("DECLARE d$1 CURSOR FOR SELECT a_0x24_b FROM t"));
        for sql in [
            r#"DROP OWNED BY r, r$2, "r-3""#,
            r#"EXPLAIN (ANALYZE) EXECUTE "p-1""#,
            "CREATE TABLE t AS EXECUTE p$1",
            r#"COMMENT ON ROLE "r-1" IS 'x'"#,
            r#"REINDEX DATABASE "d-1""#,
            r#"DROP PUBLICATION IF EXISTS p, "p-1""#,
            r#"GRANT CONNECT ON DATABASE d, "d-1" TO r"#,
            r#"GRANT CONSUME ON TOPIC "t-1" TO r"#,
            r#"ALTER DEFAULT PRIVILEGES FOR ROLE r, "r-1" GRANT SELECT ON TABLES TO "r-2""#,
            "ALTER TABLE t OWNER TO r$1",
            "ALTER TABLE t SET TABLESPACE s$1",
            "CREATE SCHEMA s AUTHORIZATION r$1",
            "CREATE FUNCTION f(a int) RETURNS int LANGUAGE l$1 AS 'x'",
            "DELETE FROM t WHERE CURRENT OF c$1",
        ] {
            assert_eq!(stored(sql), None, "{sql}");
        }
        // Those words are also names of a table, a column or a type's: every
        // use of the alias after one is stored alike.
        for sql in [
            "SELECT s$1.id FROM server s$1 WHERE s$1.id = 1",
            r#"SELECT "s-1".id FROM server "s-1" WHERE "s-1".id = 1"#,
            "SELECT d$1.id FROM database d$1 JOIN t ON t.id = d$1.id",
            "UPDATE server s$1 SET a = 1 WHERE s$1.id = 1",
            "SELECT role r$1 FROM r ORDER BY r$1",
            "SELECT user u$1 FROM t ORDER BY u$1",
            "EXPLAIN DELETE FROM execute e$1 WHERE e$1.a = 1",
            "CREATE VIEW v AS SELECT s$1.id FROM server s$1",
            "CREATE TABLE t (language a$b)",
            "ALTER TABLE t ADD COLUMN server a$b",
            "ALTER TABLE t RENAME COLUMN owner TO a$b",
            r#"DROP TABLE a, "b-1""#,
        ] {
            let all = sql.replace('$', "_0x24_").replace('-', "_0x2d_");
            assert_eq!(stored(sql).as_deref(), Some(all.as_str()), "{sql}");
        }
        // In a routine's body a variable is one name wherever it stands.
        for body in [
            "DECLARE q$1 text := 'x'; BEGIN EXECUTE q$1; END",
            r#"DECLARE "q-1" text := 'x'; BEGIN EXECUTE "q-1"; END"#,
            "DECLARE c$1 CURSOR FOR SELECT id FROM t; BEGIN OPEN c$1; DELETE FROM t WHERE CURRENT OF c$1; END",
        ] {
            let all = body.replace('$', "_0x24_").replace('-', "_0x2d_");
            assert_eq!(stored_identifiers_of(body, false, &|_| false).as_deref(), Some(all.as_str()), "{body}");
        }
        // A statement of a body is read as it is outside one, and the next
        // by its own words.
        for (body, as_stored) in [
            (r#"BEGIN GRANT SELECT ON "t-1" TO "r-1", "r-2"; SELECT "a-b" FROM t; END"#, r#"BEGIN GRANT SELECT ON "t_0x2d_1" TO "r-1", "r-2"; SELECT "a_0x2d_b" FROM t; END"#),
            (r#"BEGIN IF x THEN REVOKE ALL ON t$1 FROM "r-1"; ELSE GRANT "r-1" TO r$2; END IF; DELETE FROM "t-1" USING u ON a TO "b-1"; END"#, r#"BEGIN IF x THEN REVOKE ALL ON t_0x24_1 FROM "r-1"; ELSE GRANT "r-1" TO r$2; END IF; DELETE FROM "t_0x2d_1" USING u ON a TO "b_0x2d_1"; END"#),
            (r#"GRANT "r-1" TO "r-2"; SELECT 1 FROM t AS u JOIN "t-1" ON true"#, r#"GRANT "r-1" TO "r-2"; SELECT 1 FROM t AS u JOIN "t_0x2d_1" ON true"#),
            (r#"BEGIN ALTER TABLE "t-1" OWNER TO "r-1"; DROP ROLE "r-2", "r-3"; DROP TABLE "t-2", "t-3"; END"#, r#"BEGIN ALTER TABLE "t_0x2d_1" OWNER TO "r-1"; DROP ROLE "r-2", "r-3"; DROP TABLE "t_0x2d_2", "t_0x2d_3"; END"#),
            (r#"BEGIN CREATE POLICY p ON "t-1" TO "r-1" USING ("a-b" = 1); END"#, r#"BEGIN CREATE POLICY p ON "t_0x2d_1" TO "r-1" USING ("a_0x2d_b" = 1); END"#),
        ] {
            assert_eq!(stored_identifiers_of(body, false, &|_| false).as_deref(), Some(as_stored), "{body}");
        }
        for body in [
            r#"BEGIN SET LOCAL ROLE "r-1"; NOTIFY "n-1"; END"#,
            "BEGIN DROP ROLE r$1; END",
            r#"BEGIN GRANT SELECT ON t TO "r-1"; GRANT "r-1" TO "r-2"; CREATE ROLE "r-3" IN ROLE "r-1"; END"#,
            r#"BEGIN ALTER DEFAULT PRIVILEGES FOR ROLE r, "r-1" GRANT SELECT ON TABLES TO "r-2"; END"#,
        ] {
            assert_eq!(stored_identifiers_of(body, false, &|_| false), None, "{body}");
        }
        // A name the database holds as it was written.
        let kept = |name: &str| name == "old-one";
        assert_eq!(stored_identifiers(r#"SELECT "old-one" FROM t"#, &kept), None);
        // Nor is it found under another spelling than its own.
        assert_eq!(
            stored_identifiers(r#"SELECT old_0x2d_one, "old_0x2d_one", 'old_0x2d_one' FROM Old_0x2d_One"#, &kept).as_deref(),
            Some(r#"SELECT "old-one", "old-one", 'old_0x2d_one' FROM "old-one""#),
        );
        // Once stored, a statement is left alone.
        let once = stored(r#"SELECT "a-b" FROM t"#).unwrap();
        assert_eq!(stored(&once), None);
    }

    #[test]
    fn a_stored_name_is_shown_as_it_was_written() {
        for name in ["a]b", "a.b", "a\"b", "a'b", "9x", "ä-b", "a (b), c", "."] {
            let stored = stored_identifier(name);
            assert!(stored.bytes().all(is_identifier_byte), "{stored}");
            assert_eq!(shown_spaces(&stored), name);
        }
        assert_eq!(stored_identifier("_0x1"), "_0x1");
        assert_eq!(shown_spaces("a_0x61_b"), "a_0x61_b");
        // A digit's only where a name starts.
        assert_eq!(shown_spaces("t_0x31_"), "t_0x31_");
        assert_eq!(once_stored("t_0x31_"), "t_0x31_");
        assert!(!same_stored_name("t_0x31_", "t1"));
        assert_eq!(joined_name("_0x39_t__0x39_ab_a_0x2d_b_idx".to_string()), "_0x39_t_9ab_a_0x2d_b_idx");
        assert_eq!(joined_name("plain_idx".to_string()), "plain_idx");
        // In SQL, with the quotes that make it be read again.
        assert_eq!(shown_sql(r#"("a_0x22_b" > 0)"#), r#"("a""b" > 0)"#);
        assert_eq!(shown_sql("(a_0x2d_b > 0) AND c = 'x_0x27_y'"), r#"("a-b" > 0) AND c = 'x_0x27_y'"#);
        assert_eq!(shown_sql("nextval('a_0x20_b_seq') + f('it''s a_0x20_b', a_0x20_b)"), r#"nextval('a b_seq') + f('it''s a_0x20_b', "a b")"#);
        assert_eq!(shown_sql("'t_0x2d_1'::regclass <> 't_0x2d_1'::text"), "'t-1'::regclass <> 't_0x2d_1'::text");
        assert_eq!(shown_sql("a_0x2d_b"), "a-b");
        assert_eq!(shown_sql("Price_0x20_(EUR)"), "Price (EUR)");
        assert_eq!(shown_sql("(a_0x20_b > 0)"), r#"("a b" > 0)"#);
        // Either release's spelling is one name.
        assert!(same_stored_name("a-b_0x20_c", "a_0x2d_b_0x20_c"));
        assert!(!same_stored_name("a_0x2d_b", "a_b"));
    }

    #[test]
    fn a_cast_chain_through_another_type_than_text_is_kept() {
        assert_eq!(quantified_array_operators("SELECT '{1.5,2.5}'::numeric[]::int[]"), None);
        assert_eq!(
            quantified_array_operators("SELECT '{10.0.0.9}'::text[]::inet[]").as_deref(),
            Some("SELECT '{10.0.0.9}'::inet[]"),
        );
    }

    #[test]
    fn a_quantifier_needs_no_space_before_it() {
        assert_eq!(
            quantifiers_apart("SELECT 1=any(ARRAY[1]), 'x=any(' FROM t WHERE id=ANY ('{1}') AND s<>all(b) AND many=1").as_deref(),
            Some("SELECT 1= any(ARRAY[1]), 'x=any(' FROM t WHERE id= ANY ('{1}') AND s<> all(b) AND many=1")
        );
        for none in ["SELECT 1 = ANY(a)", "SELECT x=any_of(a), y=some", "SELECT '=any(' -- =any(1)", "SELECT 1 UNION ALL (SELECT 2)"] {
            assert_eq!(quantifiers_apart(none), None, "{none}");
        }
        assert_eq!(statement_shorthands("SELECT id FROM t WHERE id=ANY(ARRAY[1])"), "SELECT id FROM t WHERE id= ANY(ARRAY[1])");
    }

    #[test]
    fn an_operator_over_any_of_an_array_is_spelled_out() {
        assert_eq!(
            quantified_array_operators("SELECT 1 FROM t WHERE ip <<= ANY('{10.0.0.0/8,192.168.0.0/16}'::inet[]) AND a = 1").as_deref(),
            Some("SELECT 1 FROM t WHERE (ip <<= '10.0.0.0/8'::inet OR ip <<= '192.168.0.0/16'::inet) AND a = 1"),
        );
        assert_eq!(
            quantified_array_operators("SELECT 1 FROM t WHERE t.n >= ANY('{}'::int[])").as_deref(),
            Some("SELECT 1 FROM t WHERE (1 = 0)"),
        );
        assert_eq!(
            quantified_array_operators("SELECT 1 FROM t WHERE ip = ANY('{10.0.0.9}'::text[]::inet[])").as_deref(),
            Some("SELECT 1 FROM t WHERE ip = ANY('{10.0.0.9}'::inet[])"),
        );
        assert_eq!(quantified_array_operators("SELECT 1 FROM t WHERE ip = ANY('{10.0.0.9}'::inet[])"), None);
        // The whole operand, or none of it.
        assert_eq!(
            quantified_array_operators("SELECT 1 FROM t WHERE NOT t.n::text::int < ANY('{7,8}'::int[])").as_deref(),
            Some("SELECT 1 FROM t WHERE NOT (t.n::text::int < '7'::int OR t.n::text::int < '8'::int)"),
        );
        for left in ["'sad'::mood", "a + b", "s || t.s", "f(a)::int", "s COLLATE c", "a::timestamp with time zone", "a::double precision", "5::int"] {
            assert_eq!(quantified_array_operators(&format!("SELECT {left} < ANY('{{8}}'::int[])")), None, "{left}");
        }
        assert_eq!(
            quantified_array_operators("SELECT 1 FROM t WHERE id = ANY(ARRAY(SELECT id FROM u WHERE (a) = 1 LIMIT 3)) AND b").as_deref(),
            Some("SELECT 1 FROM t WHERE id = ANY(SELECT id FROM u WHERE (a) = 1 LIMIT 3) AND b"),
        );
        assert_eq!(quantified_array_operators("SELECT ARRAY(SELECT id FROM u) FROM t"), None);
        for (from, to) in [
            ("k = ANY(((SELECT '{a,\"b)\"}'::bytea[]))::bytea[]) ORDER BY k", "k = ANY('{a,\"b)\"}'::bytea[]) ORDER BY k"),
            ("k = any ((select $1::bytea[])::bytea[])", "k = any ($1::bytea[])"),
            ("k = ANY((SELECT '{1}'::text[])::int[])", "k = ANY('{1}'::int[])"),
            ("k = ANY(('{1}')::int[])", "k = ANY('{1}'::int[])"),
            ("k = ANY(('{1}'::int[]))", "k = ANY('{1}'::int[])"),
        ] {
            assert_eq!(quantified_array_operators(&format!("DELETE FROM t WHERE {from}")), Some(format!("DELETE FROM t WHERE {to}")));
        }
        for kept in ["(SELECT '{1}'::int[] FROM u)", "((SELECT id FROM u))", "(SELECT '{1}'::int[] || '{2}'::int[])"] {
            assert_eq!(quantified_array_operators(&format!("SELECT 1 FROM t WHERE id = ANY({kept}) AND a[] IS NULL")), None, "{kept}");
        }
        assert_eq!(quantified_array_operators("SELECT 'x <<= ANY(''{a}''::inet[])' FROM t WHERE a[] IS NULL"), None);
    }

    #[test]
    fn timezone_is_read_as_at_time_zone() {
        assert_eq!(
            timezone_calls("SELECT timezone('UTC', now())").as_deref(),
            Some("SELECT ((now()) AT TIME ZONE 'UTC')"),
        );
        assert_eq!(timezone_calls("SELECT 'timezone(1, 2)', a.timezone FROM a"), None);
        assert_eq!(timezone_calls("INSERT INTO timezone (a, b) VALUES (1, 2)"), None);
        assert_eq!(
            timezone_calls("SELECT timezone('é', timezone( 'b' , x )), timezone(1), f(timezone(timezone(1, 2), 'timezone(3, 4)')) -- é").as_deref(),
            Some("SELECT ((((x) AT TIME ZONE 'b')) AT TIME ZONE 'é'), timezone(1), f((('timezone(3, 4)') AT TIME ZONE ((2) AT TIME ZONE 1))) -- é"),
        );
        // As many as a client likes, on a small stack.
        let of = |item: &str| format!("SELECT {}", vec![item; 5000].join(","));
        assert_eq!(timezone_calls(&of("timezone(1,2)")), Some(of("((2) AT TIME ZONE 1)")));
    }

    #[test]
    fn the_first_of_a_name_counts() {
        assert_eq!(constant_order_terms("SELECT 1 AS x, a AS x, b FROM t ORDER BY x, b").as_deref(), Some("SELECT 1 AS x, a AS x, b FROM t ORDER BY b"));
        assert_eq!(constant_order_terms("SELECT a AS x, 1 AS x, b FROM t ORDER BY x, b"), None);
        assert_eq!(constant_order_terms("SELECT a, 1, b FROM t ORDER BY 2, b").as_deref(), Some("SELECT a, 1, b FROM t ORDER BY b"));
    }

    #[test]
    fn a_window_is_defined_once_and_extended_by_what_it_has_not() {
        for (over, defined, refusal) in [
            ("OVER w", "w AS (ORDER BY b), w AS (ORDER BY c)", "42P20: window \"w\" is already defined"),
            ("OVER (w PARTITION BY a)", "w AS (ORDER BY b)", "42P20: cannot override PARTITION BY clause of window \"w\""),
            ("OVER (w ORDER BY a)", "w AS (ORDER BY b)", "42P20: cannot override ORDER BY clause of window \"w\""),
            (
                "OVER (w)",
                "w AS (ORDER BY b ROWS 1 PRECEDING)",
                "42P20: cannot copy window \"w\" because it has a frame clause (HINT: Omit the parentheses in this OVER clause.)",
            ),
        ] {
            assert_eq!(named_windows(&format!("SELECT sum(a) {over} FROM t WINDOW {defined}")).unwrap_err(), refusal);
        }
        assert_eq!(
            named_windows("SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY b ROWS 1 PRECEDING)").unwrap().as_deref(),
            Some("SELECT sum(a) OVER (ORDER BY b ROWS 1 PRECEDING) FROM t ")
        );
    }
}

#[cfg(test)]
mod tool_spelling_tests {
    use super::*;

    fn seen(sql: &str) -> String {
        catalog_syntax(sql).into_owned()
    }

    /// Mutation caught: the function name kept in its quotes, or a relation's
    /// name with a column list taken for a call.
    #[test]
    fn a_quoted_call_loses_its_quotes_and_a_relation_keeps_them() {
        assert_eq!(seen("SELECT \"substring\"('abcdef', 3), \"count\" (*) FROM t"), "SELECT substring('abcdef', 3), count (*) FROM t");
        assert_eq!(seen("SELECT 1 FROM t WHERE pg_catalog.\"lower\"(a) = 'x'"), "SELECT 1 FROM t WHERE lower(a) = 'x'");
        assert_eq!(seen("SELECT \"pg_catalog\".\"lower\"(\"a\") FROM t"), "SELECT lower(\"a\") FROM t");
        for kept in [
            "INSERT INTO \"left\"(a) VALUES (1)",
            "INSERT INTO \"public\".\"index\" (a) VALUES (1)",
            "CREATE INDEX i ON \"key\"(a)",
            "SELECT \"user\"(1)",
            "SELECT \"Lower\"('A')",
            "SELECT '\"lower\"(1)', \"a\" FROM t WHERE \"b\" IN (1)",
            "SELECT * FROM (SELECT 1) AS \"x\"(a)",
        ] {
            assert_eq!(seen(kept), kept);
        }
    }

    /// Mutation caught: the row of a table or of an outer join read by its
    /// columns, an implicit alias (`1 a`) not seen, the item losing its name.
    #[test]
    fn a_derived_tables_row_is_its_columns_by_name() {
        assert_eq!(
            seen("SELECT row_to_json(t) FROM (SELECT 1 a, b AS \"B c\" FROM u) t"),
            "SELECT __rdb_record_json('a', t.a, 'B c', t.\"B c\") AS row_to_json FROM (SELECT 1 a, b AS \"B c\" FROM u) t"
        );
        assert_eq!(
            seen("SELECT a, (SELECT row_to_json(x)::text FROM (SELECT c FROM v) AS x) FROM u"),
            "SELECT a, (SELECT __rdb_record_json('c', x.c)::text FROM (SELECT c FROM v) AS x) FROM u"
        );
        for kept in [
            "SELECT row_to_json(t) FROM t",
            "SELECT row_to_json(t) FROM (SELECT * FROM u) t",
            "SELECT row_to_json(t) FROM u LEFT JOIN (SELECT a FROM v) t ON true",
            "SELECT row_to_json(t) FROM (SELECT 1 AS t) t",
            // The second branch would be given the first one's columns.
            "SELECT row_to_json(t) FROM (SELECT 1 AS a, 2 AS b) t UNION ALL SELECT row_to_json(t) FROM (SELECT 3 AS b, 4 AS a) t",
            "SELECT 'row_to_json(t)' FROM (SELECT 1 AS a) t",
            "SELECT row_to_json(row(1, 2))",
        ] {
            assert_eq!(seen(kept), kept);
        }
    }

    /// Mutation caught: the cast kept once a subquery's value stands in its
    /// place, or a NULL array read as an empty one.
    #[test]
    fn a_quantified_array_loses_its_cast() {
        let read = |sql: &str| quantified_array_casts(sql).unwrap_or_else(|| sql.to_string());
        assert_eq!(read("n = ANY('{1,2}'::int2[])"), "n = ANY('{1,2}')");
        assert_eq!(read("n = ANY(NULL::int2[]) AND m <> ALL ( null::int[] )"), "n = ANY('{NULL}') AND m <> ALL ( '{NULL}')");
        assert_eq!(read("n = ANY(nulls::int2[])"), "n = ANY(nulls::int2[])");
        // A cast that changes an element, or gives the left side its type,
        // is the element's.
        for (sql, there) in [
            ("'sad' < ANY (ARRAY[e::text]::mood[])", "'sad' < ANY (ARRAY[(e::text)::mood])"),
            ("n = ANY(ARRAY[1.6, 2, $1, NULL]::int[])", "n = ANY(ARRAY[(1.6)::int, 2, $1, NULL])"),
            ("s = ANY(ARRAY[1, 'b']::text[])", "s = ANY(ARRAY[(1)::text, 'b'])"),
            ("s = ANY(ARRAY['abc', 'ab']::varchar(2)[])", "s = ANY(ARRAY[('abc')::varchar(2), 'ab'])"),
            ("s = ANY(ARRAY['a'::varchar, 'b']::text[])", "s = ANY(ARRAY['a'::varchar, 'b'])"),
            ("n = ANY(ARRAY['1', '2']::int[])", "n = ANY(ARRAY['1', '2'])"),
            ("'10' < ANY (ARRAY['9']::int[])", "'10' < ANY (ARRAY[('9')::int])"),
            ("'10' < ANY ('{9}'::int[])", "'10' < ANY (CAST('{9}' AS int[]))"),
            ("'b' < ANY ('{a}'::text[])", "'b' < ANY ('{a}')"),
            ("s LIKE ANY(ARRAY[E'a%', $1::text]::text[])", "s LIKE ANY(ARRAY[E'a%', $1::text])"),
            ("n = ANY(ARRAY[5::int, 5::text]::int[])", "n = ANY(ARRAY[5::int, (5::text)::int])"),
            (
                "n = ANY(ARRAY[(SELECT 1 WHERE m = ANY('{1}'::int[]))]::int[]) AND k = ANY('{2}'::int[])",
                "n = ANY(ARRAY[((SELECT 1 WHERE m = ANY('{1}')))::int]) AND k = ANY('{2}')",
            ),
            ("n = ANY(ARRAY[]::int[])", "n = ANY(ARRAY[])"),
            // Of an array of arrays each value is compared.
            ("n = ANY(ARRAY[[1,2],[3,4]]::int[])", "n = ANY(ARRAY[1, 2, 3, 4])"),
            ("n = ANY(ARRAY[ARRAY[1, id], ARRAY['3', 4]]::int[])", "n = ANY(ARRAY[1, (id)::int, '3', 4])"),
            ("n = ANY (ARRAY[ARRAY[1, 2], ARRAY[3, 4]]) OR m", "n = ANY (ARRAY[1, 2, 3, 4]) OR m"),
            ("n = ANY(ARRAY[ARRAY[1, 2], ARRAY[3]]::int[])", "n = ANY(ARRAY[ARRAY[1, 2], ARRAY[3]])"),
            // Two hyphens in a value are no comment.
            ("s = ANY(ARRAY['a--b', t]::varchar[])", "s = ANY(ARRAY['a--b', (t)::varchar])"),
            ("s = ANY(ARRAY[t -- the column\n, 'b']::varchar[])", "s = ANY(ARRAY[(t)::varchar, 'b'])"),
            // One value is compared with itself, for its index.
            ("n = ANY(ARRAY[m.k]::int[]) AND x", "n = (m.k)::int AND x"),
            ("n = ANY(ARRAY[m.k]::int[]) IS NULL", "n = ANY(ARRAY[(m.k)::int]) IS NULL"),
            ("n <= ANY(ARRAY[m.k]::int[])", "n <= ANY(ARRAY[(m.k)::int])"),
            ("n = ALL(ARRAY[m.k]::int[])", "n = ALL(ARRAY[(m.k)::int])"),
        ] {
            assert_eq!(read(sql), there, "{sql}");
        }
    }

    /// Mutation caught: the constant compared as text with numbers, a `<>
    /// ANY` or a computed left side read, the array's type forgotten.
    #[test]
    fn a_constant_and_an_arrays_elements() {
        let read = |sql: &str| constant_of_an_array(sql);
        for (sql, right) in [
            ("a = 1 AND 'x' = ANY('{x,\"y z\"}'::text[])", "a = 1 AND ('x' = 'x' OR 'x' = 'y z')"),
            ("NOT '05' = any ( '{5,NULL}'::int[] )", "NOT (05 = 5 OR 05 = NULL)"),
            ("(-1.5 <> ALL('{1,2.50}'::numeric[]))", "((-1.5 <> 1 AND -1.5 <> 2.50))"),
            ("a AND 'x'::text = SOME('{}'::text[])", "a AND (1 = 0)"),
            ("a AND 5 != ALL('{}')", "a AND (1 = 1)"),
            ("a AND 'it''s' = ANY('{it''s}')", "a AND ('it''s' = 'it''s')"),
        ] {
            assert_eq!(read(sql).as_deref(), Some(right), "{sql}");
        }
        for kept in [
            "n = ANY('{1}'::int[])",
            "a AND n + 5 = ANY('{1}'::int[])",
            "a AND f || 'x' = ANY('{x}'::text[])",
            "a AND 5 <> ANY('{1}'::int[])",
            "a AND 5 >= ANY('{1}'::int[])",
            "a AND 'x' = ANY('{{x},{y}}'::text[])",
            "a AND '1' = ANY('{1.0}'::float8[])",
            "a AND 'a' = ANY(tags)",
            "a = '5 = ANY(''{5}'')'",
        ] {
            assert_eq!(read(kept), None, "{kept}");
        }
    }

    /// Mutation caught: a definition's own select list read as the
    /// subquery's, a recursive one losing its `WITH`, a `WITH` in a `FROM`
    /// list rewritten, a random one drawn twice.
    #[test]
    fn a_with_in_a_value_place_is_a_query_over_derived_tables() {
        assert_eq!(seen("SELECT (WITH c AS (SELECT 1 AS a, 2 AS b) SELECT a FROM c)"), "SELECT (SELECT a FROM (SELECT 1 AS a, 2 AS b) c)");
        assert_eq!(seen("SELECT EXISTS (WITH v AS (SELECT 1 AS a) SELECT x.a FROM v AS x)"), "SELECT EXISTS (SELECT x.a FROM (SELECT 1 AS a) AS x)");
        assert_eq!(
            seen("SELECT ARRAY(WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a+1 FROM r WHERE a<3) SELECT a FROM r)"),
            "WITH RECURSIVE r_1 AS (SELECT 1 AS a UNION ALL SELECT a+1 FROM r_1 WHERE a<3) SELECT ARRAY(SELECT a FROM (SELECT * FROM r_1) r)"
        );
        assert_eq!(
            seen("SELECT 1 FROM t WHERE id IN (WITH a AS (SELECT 1 AS n), b (m) AS (SELECT n FROM a) SELECT m FROM b)"),
            "WITH a_1 AS (SELECT 1 AS n), b_2 (m) AS (SELECT n FROM a_1) SELECT 1 FROM t WHERE id IN (SELECT m FROM (SELECT * FROM b_2) b)"
        );
        // An outer column stays where the correlated passes look for it.
        assert_eq!(
            seen("SELECT (WITH c AS (SELECT max(v) AS m FROM u WHERE u.k = t.k) SELECT m FROM c) FROM t"),
            "SELECT (SELECT m FROM (SELECT max(v) AS m FROM u WHERE u.k = t.k) c) FROM t"
        );
        // Where a relation or a branch stands, and one drawn once but read
        // twice: the statement's own, under a name of its own.
        for (sql, moved) in [
            ("SELECT * FROM (WITH c AS (SELECT 1 AS a) SELECT a FROM c) x", "WITH c_1 AS (SELECT 1 AS a) SELECT * FROM (SELECT a FROM c_1) x"),
            ("SELECT * FROM t, (WITH c AS (SELECT 1 AS a) SELECT a FROM c) x", "WITH c_1 AS (SELECT 1 AS a) SELECT * FROM t, (SELECT a FROM c_1) x"),
            ("WITH o AS (WITH c AS (SELECT 1 AS a) SELECT a FROM c) SELECT * FROM o", "WITH c_1 AS (SELECT 1 AS a), o AS (SELECT a FROM c_1) SELECT * FROM o"),
            ("SELECT 1 UNION ALL (WITH c AS (SELECT 1 AS a) SELECT a FROM c)", "WITH c_1 AS (SELECT 1 AS a) SELECT 1 UNION ALL (SELECT a FROM c_1)"),
            ("SELECT (WITH c AS (SELECT random() AS a) SELECT x.a - y.a FROM c x, c y)", "WITH c_1 AS (SELECT random() AS a) SELECT (SELECT x.a - y.a FROM c_1 x, c_1 y)"),
        ] {
            assert_eq!(seen(sql), moved);
        }
        let kept = "CREATE VIEW v AS SELECT (WITH c AS (SELECT 1 AS a) SELECT a FROM c)";
        assert_eq!(seen(kept), kept);
        // Read before the fold: a bare name in any case is the item, a quoted
        // one is only itself, and a schema's table is no item.
        let derived = |sql: &str| with_over_derived_tables(sql);
        assert_eq!(derived("WITH Q AS (SELECT 1 AS a) SELECT a FROM Q").as_deref(), Some("SELECT a FROM (SELECT 1 AS a) q"));
        assert_eq!(
            derived(r#"WITH "Q" AS (SELECT 1 AS a), q AS (SELECT 2 AS a) SELECT 1 FROM "Q" x, Q y, "public"."q" z"#).as_deref(),
            Some(r#"SELECT 1 FROM (SELECT 1 AS a) x, (SELECT 2 AS a) y, "public"."q" z"#)
        );
    }

    /// Mutation caught: the schema part kept (an unknown relation in a
    /// join), a dot inside quotes split, a table's own name cut.
    #[test]
    fn a_column_written_with_its_schema_is_the_relations() {
        assert_eq!(
            seen("SELECT \"public\".\"c\".\"state\" FROM \"public\".\"c\" JOIN o ON public.c.id = o.cid ORDER BY public.c.id"),
            "SELECT \"c\".\"state\" FROM \"public\".\"c\" JOIN o ON c.id = o.cid ORDER BY c.id"
        );
        assert_eq!(seen("SELECT public.c.* FROM public.c"), "SELECT c.* FROM public.c");
        assert_eq!(seen("SELECT app.emp.\"a.b\" FROM app.emp"), "SELECT emp.\"a.b\" FROM app.emp");
        for kept in [
            "SELECT 1 FROM db.public.t",
            "SELECT other.c.id FROM public.c",
            "SELECT \"a.b.c\", '1.2.3' FROM t",
            "INSERT INTO t (a) VALUES ('public.t.a')",
            "SELECT a.t.x, b.t.x FROM a.t, b.t",
        ] {
            assert_eq!(seen(kept), kept);
        }
    }

    /// Mutation caught: `SELECT(` left glued, a FROM inside a call read as a
    /// relation list, a column's cast to `regclass` changed.
    #[test]
    fn the_other_spellings_tools_write() {
        assert_eq!(seen("SELECT (SELECT(count(id) > 0) FROM t)"), "SELECT (SELECT (count(id) > 0) FROM t)");
        assert_eq!(seen("SELECT s FROM string_to_array('a,b', ',') s"), "SELECT s FROM (SELECT string_to_array('a,b', ',') AS s) s");
        assert_eq!(seen("SELECT * FROM upper('a') AS u(x)"), "SELECT * FROM (SELECT upper('a') AS x) u");
        assert_eq!(seen("SELECT * FROM lower('A')"), "SELECT * FROM (SELECT lower('A') AS lower) lower");
        for whole in [
            "SELECT * FROM ROWS FROM (abs(-1), upper('x')) AS r(a, b)",
            "SELECT * FROM t, ROWS FROM (generate_series(1, 3), upper('x'))",
        ] {
            assert_eq!(seen(whole), whole);
        }
        assert_eq!(
            seen("SELECT * FROM ROWS FROM (abs(-1), upper('x')) r, lower('A') l"),
            "SELECT * FROM ROWS FROM (abs(-1), upper('x')) r, (SELECT lower('A') AS l) l"
        );
        assert_eq!(seen("SELECT x FROM t, nextval('s') x WHERE a"), "SELECT x FROM t, (SELECT nextval('s') AS x) x WHERE a");
        // (A column of the query around it, where it stands first.)
        assert_eq!(seen("SELECT * FROM upper(t.a) u"), "SELECT * FROM (SELECT upper(t.a) AS u) u");
        assert_eq!(seen("SELECT x FROM t, upper(t.a) AS x"), "SELECT x FROM t, LATERAL (SELECT upper(t.a) AS x) x");
        assert_eq!(
            seen("SELECT * FROM nextval('s') WITH ORDINALITY AS s(v, n)"),
            "SELECT * FROM (SELECT nextval('s') AS v, 1::bigint AS n) s"
        );
        assert_eq!(seen("SELECT CAST(format('%I.%I', 'public', 'customers') AS regclass)"), "SELECT 'public.customers'::regclass");
        assert_eq!(seen("SELECT CAST('\"' || n || '\"' AS regclass) FROM t"), "SELECT ('\"' || n || '\"')::regclass FROM t");
        assert_eq!(seen("SELECT CAST('r' || 'f' AS regclass)"), "SELECT 'rf'::regclass");
        assert_eq!(seen("SELECT CAST('t'::text AS regclass)"), "SELECT ('t'::text)::regclass");
        for kept in [
            "SELECT * FROM generate_series(1, 3) g",
            "SELECT * FROM unnest(ARRAY[1]) u",
            "SELECT extract(epoch FROM age(a)) FROM t",
            "SELECT trim(both FROM lower(a)) FROM t",
            "SELECT CAST('t' AS regclass), CAST(25 AS regtype), CAST($1 AS regclass) FROM t",
        ] {
            assert_eq!(seen(kept), kept);
        }
        // As `c::oid` is: an oid is held as a bigint.
        assert_eq!(seen("SELECT CAST(c AS oid) FROM t"), "SELECT CAST(c AS bigint) FROM t");
        assert_eq!(
            seen("SELECT CAST(c AS regclass), CAST(CAST('t' AS REGCLASS) AS OID) FROM t"),
            "SELECT c::regclass, 't'::regclass::bigint FROM t"
        );
        // SQLAlchemy's read of an identity column's sequence.
        assert_eq!(
            seen("SELECT CAST(CAST(pg_get_serial_sequence(CAST(CAST(a.r AS REGCLASS) AS TEXT), a.n) AS REGCLASS) AS OID) FROM a"),
            "SELECT pg_get_serial_sequence(a.r::regclass::text, a.n)::regclass::bigint FROM a"
        );
    }

    #[test]
    fn arrays_expanded_in_one_select_share_a_series() {
        let read = |sql: &str| expand_array_calls(sql).unwrap();
        assert_eq!(
            read("SELECT id, unnest(a) FROM t"),
            "SELECT id, (a)[__ea1.__ean + 2305843009213693952] AS unnest FROM t CROSS JOIN LATERAL generate_series(1, cardinality(a)) AS __ea1(__ean) "
        );
        assert_eq!(
            read("SELECT unnest(a) AS x, unnest(b) AS y FROM t WHERE id = 1"),
            "SELECT (a)[__ea1.__ean + 2305843009213693952] AS x, (b)[__ea1.__ean + 2305843009213693952] AS y FROM t CROSS JOIN LATERAL \
             generate_series(1, greatest(cardinality(a), cardinality(b))) AS __ea1(__ean) WHERE id = 1"
        );
        // The subscripts of an index's columns count from 0.
        assert_eq!(
            read("SELECT unnest(i.indkey) AS n, generate_subscripts(i.indkey, 1) AS ord FROM pg_index i"),
            "SELECT (i.indkey)[__ea1.__ean + 2305843009213693952] AS n, (__ea1.__ean - 1) AS ord FROM pg_index i CROSS JOIN LATERAL \
             generate_series(1, greatest(cardinality(i.indkey), array_length(i.indkey, 1))) AS __ea1(__ean) "
        );
        // With no FROM, and as the first item of a DISTINCT.
        assert_eq!(
            read("SELECT unnest(ARRAY[1, 2]) AS a, unnest(ARRAY[3]) AS b ORDER BY 1"),
            "SELECT (ARRAY[1, 2])[__ea1.__ean + 2305843009213693952] AS a, (ARRAY[3])[__ea1.__ean + 2305843009213693952] AS b FROM (SELECT 1 AS __one) AS __eo CROSS JOIN LATERAL \
             generate_series(1, greatest(cardinality(ARRAY[1, 2]), cardinality(ARRAY[3]))) AS __ea1(__ean) ORDER BY 1"
        );
        assert_eq!(expand_array_calls("SELECT unnest(ARRAY[1, 2])"), None);
        assert_eq!(
            read("SELECT generate_subscripts(ARRAY[4, 5], 1)"),
            "SELECT (__ea1.__ean + coalesce(array_lower(ARRAY[4, 5], 1), 1) - 1) AS generate_subscripts FROM (SELECT 1 AS __one) AS __eo CROSS JOIN LATERAL \
             generate_series(1, array_length(ARRAY[4, 5], 1)) AS __ea1(__ean) "
        );
        // The FROM list is the subquery's own.
        assert_eq!(
            read("SELECT x FROM (SELECT generate_subscripts(a, 1) AS x FROM t) q WHERE x > 1"),
            "SELECT x FROM (SELECT (__ea1.__ean + coalesce(array_lower(a, 1), 1) - 1) AS x FROM t CROSS JOIN LATERAL \
             generate_series(1, array_length(a, 1)) AS __ea1(__ean) ) q WHERE x > 1"
        );
        assert!(read("SELECT DISTINCT unnest(a) FROM t").contains("AS unnest FROM t"));
        assert!(read("SELECT unnest(a)::text::int[], id FROM t").contains("]::text::int[] AS unnest, id"));
        assert!(read("SELECT unnest(a) AS x FROM t EXCEPT SELECT 1").ends_with("AS __ea1(__ean) EXCEPT SELECT 1"));
        // Each SELECT has its own.
        let two = read("SELECT unnest(a) AS x FROM t UNION ALL SELECT unnest(b) AS x FROM u");
        assert_eq!(two.matches("CROSS JOIN LATERAL").count(), 2);
        assert_eq!(expand_array_calls("SELECT * FROM unnest(ARRAY[1]) u"), None);
    }

    /// A vector column prints as one where `pg_index` is written with its
    /// schema, as SQLAlchemy writes it, and stays an array in the engine's
    /// own copy.
    #[test]
    fn vector_columns_of_a_qualified_catalogue_are_spaced() {
        assert_eq!(
            vector_outputs("SELECT pg_catalog.pg_index.indoption FROM pg_catalog.pg_index JOIN pg_catalog.pg_class ON true").as_deref(),
            Some("SELECT array_to_string(pg_catalog.pg_index.indoption, ' ') AS indoption FROM pg_catalog.pg_index JOIN pg_catalog.pg_class ON true")
        );
        assert!(vector_outputs("SELECT i.indkey FROM \"pg_catalog\".\"pg_index\" i").is_some());
        assert_eq!(vector_outputs("SELECT i.indkey FROM __cat_pg_index_1 i"), None);
        assert_eq!(vector_outputs("SELECT i.indkey, 'pg_index' FROM t i"), None);
    }
}

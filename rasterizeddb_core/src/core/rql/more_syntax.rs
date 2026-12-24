//! Spellings with no grammar of their own here, read as what they mean
//! before anything parses the statement: `x BETWEEN SYMMETRIC a AND b`,
//! `x IS JSON OBJECT`, `doc #- path`, `JSON_VALUE(doc, '$.a' RETURNING
//! int)`, `rank(5) WITHIN GROUP (ORDER BY v)`, `corr(y, x)`,
//! `ARRAY[[1, 2], [3, 4]]`, `FETCH FIRST 3 ROWS WITH TIES`, `VALUES (1)`.
//!
//! Each is found over the statement's tokens, so nothing inside a literal,
//! a quoted name or a comment is read as one, and replaced by calls of the
//! functions in `pg_functions::more` or by aggregates the fold has. One whose
//! parts are not where its grammar puts them is left as written, for the
//! parser to refuse.

use crate::core::sql_scan::{matching_close, skip_comment, skip_quoted, split_top_level, starts_with_keyword};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Word,
    /// `"name"`.
    Name,
    String,
    Number,
    /// `$1`.
    Parameter,
    Operator,
    Open,
    Close,
    Comma,
    Dot,
    Cast,
    Semicolon,
}

#[derive(Debug, Clone, Copy)]
struct Token {
    kind: Kind,
    start: usize,
    end: usize,
}

struct Text<'a> {
    sql: &'a str,
    tokens: Vec<Token>,
    /// How long the statement may become (`stack_limit::most_text`).
    most: usize,
}

fn tokenize(sql: &str) -> Vec<Token> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        let start = i;
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(end) = skip_quoted(b, i).or_else(|| skip_comment(b, i)) {
            i = end.max(i + 1);
            match c {
                b'"' => out.push(Token { kind: Kind::Name, start, end: i }),
                b'\'' | b'$' => out.push(Token { kind: Kind::String, start, end: i }),
                // A comment.
                _ => {}
            }
            continue;
        }
        let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
        let kind = if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            while i < b.len() && (word(b[i]) || b[i] == b'.' || (matches!(b[i], b'+' | b'-') && matches!(b[i - 1], b'e' | b'E') && i > start)) {
                i += 1;
            }
            Kind::Number
        } else if c == b'$' {
            i += 1;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            Kind::Parameter
        } else if word(c) {
            while i < b.len() && word(b[i]) {
                i += 1;
            }
            // `E'…'`: the prefix belongs to its literal.
            if i - start == 1 && b.get(i) == Some(&b'\'') {
                i = skip_quoted(b, i).unwrap_or(i + 1).max(i + 1);
                Kind::String
            } else {
                Kind::Word
            }
        } else if c == b':' && b.get(i + 1) == Some(&b':') {
            i += 2;
            Kind::Cast
        } else {
            i += 1;
            match c {
                b'(' | b'[' => Kind::Open,
                b')' | b']' => Kind::Close,
                b',' => Kind::Comma,
                b'.' => Kind::Dot,
                b';' => Kind::Semicolon,
                _ => {
                    let operator = |c: u8| b"+-*/<>=~!@#%^&|`?".contains(&c);
                    while i < b.len()
                        && operator(b[i])
                        && !(b[i] == b'-' && b.get(i + 1) == Some(&b'-'))
                        // `a = -1`, `x @>-1`: a sign is its number's, unless
                        // the operator holds one of these.
                        && !(matches!(b[i], b'+' | b'-') && !b[start..i].iter().any(|c| b"~!@#%^&|`?".contains(c)) && b[start..i] != *b"<" && b[start..i] != *b"-")
                    {
                        i += 1;
                    }
                    Kind::Operator
                }
            }
        };
        out.push(Token { kind, start, end: i });
    }
    out
}

/// The words that end an operand.
const ENDS: &[&str] = &[
    "AND", "OR", "NOT", "SELECT", "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION",
    "INTERSECT", "EXCEPT", "FOR", "WINDOW", "RETURNING", "ON", "USING", "WHEN", "THEN", "ELSE", "AS", "IS", "IN",
    "LIKE", "ILIKE", "BETWEEN", "SIMILAR", "ESCAPE", "BY", "SET", "VALUES", "JOIN", "INNER", "LEFT", "RIGHT", "FULL",
    "CROSS", "DISTINCT", "ALL", "ANY", "SOME", "ASC", "DESC", "NULLS", "WITH", "ISNULL", "NOTNULL", "SYMMETRIC", "ASYMMETRIC",
    "FILTER", "OVER", "WITHIN", "INTO", "UPDATE", "CHECK", "DEFAULT",
];

impl<'a> Text<'a> {
    fn of(sql: &'a str) -> Text<'a> {
        Text { sql, tokens: tokenize(sql), most: usize::MAX }
    }

    fn text(&self, i: usize) -> &'a str {
        self.tokens.get(i).map_or("", |t| &self.sql[t.start..t.end])
    }

    fn is(&self, i: usize, word: &str) -> bool {
        self.tokens.get(i).is_some_and(|t| t.kind == Kind::Word) && self.text(i).eq_ignore_ascii_case(word)
    }

    fn are(&self, i: usize, words: &[&str]) -> bool {
        words.iter().enumerate().all(|(k, w)| self.is(i + k, w))
    }

    fn kind(&self, i: usize) -> Option<Kind> {
        self.tokens.get(i).map(|t| t.kind)
    }

    fn opens(&self, i: usize, c: &str) -> bool {
        self.kind(i) == Some(Kind::Open) && self.text(i) == c
    }

    /// The token closing the bracket token `open` opens.
    fn close(&self, open: usize) -> Option<usize> {
        let mut depth = 0;
        for i in open..self.tokens.len() {
            match self.tokens[i].kind {
                Kind::Open => depth += 1,
                Kind::Close => {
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

    fn opened_by(&self, close: usize) -> Option<usize> {
        let mut depth = 0;
        for i in (0..=close).rev() {
            match self.tokens[i].kind {
                Kind::Close => depth += 1,
                Kind::Open => {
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

    fn between(&self, from: usize, to: usize) -> &'a str {
        // Tokens `from` up to but not including `to`.
        if from >= to {
            return "";
        }
        &self.sql[self.tokens[from].start..self.tokens[to - 1].end]
    }

    fn ends_operand(&self, i: usize) -> bool {
        self.kind(i) == Some(Kind::Word) && ENDS.iter().any(|w| self.text(i).eq_ignore_ascii_case(w))
    }

    /// The first token of the primary (a name, a literal, a call, a group,
    /// with its casts and subscripts) whose last is `last`.
    fn primary_back(&self, last: usize) -> Option<usize> {
        crate::core::stack_limit::must();
        let mut i = last;
        loop {
            match self.kind(i)? {
                Kind::Close => {
                    let open = self.opened_by(i)?;
                    i = open;
                    // A call's or a subscript's: what it is of comes before.
                    if open > 0 {
                        let before = open - 1;
                        let of = match self.kind(before)? {
                            Kind::Word => !self.ends_operand(before),
                            Kind::Name => true,
                            Kind::Close => self.text(open) == "[",
                            _ => false,
                        };
                        if of {
                            i = before;
                            if self.kind(before) == Some(Kind::Close) {
                                continue;
                            }
                        }
                    }
                }
                Kind::Word if self.ends_operand(i) => return None,
                Kind::Word | Kind::Name | Kind::String | Kind::Number | Kind::Parameter => {}
                _ => return None,
            }
            // `a.b.c`, `x::int`, `DATE '…'`.
            match i.checked_sub(1).and_then(|p| self.kind(p)) {
                Some(Kind::Dot | Kind::Cast) => i = i.checked_sub(2)?,
                Some(Kind::Word) if self.kind(i) == Some(Kind::String) && !self.ends_operand(i - 1) => return Some(i - 1),
                _ => return Some(i),
            }
        }
    }

    /// The first token of the operand ending at `last`: primaries joined by
    /// operators that bind as tightly as `#-` or tighter.
    fn left_operand(&self, last: usize) -> Option<usize> {
        let mut at = self.primary_back(last)?;
        while at >= 2 && self.kind(at - 1) == Some(Kind::Operator) && !is_comparison(self.text(at - 1)) {
            match self.primary_back(at - 2) {
                Some(p) => at = p,
                // A sign.
                None => return Some(at - 1),
            }
        }
        if at == 1 && matches!(self.text(0), "-" | "+") {
            return Some(0);
        }
        Some(at)
    }

    /// The token after the operand starting at `first`.
    /// `loose`: take any operator that is no comparison; otherwise only
    /// arithmetic, which binds tighter than the operator before `first`.
    fn right_operand(&self, first: usize, loose: bool) -> Option<usize> {
        let mut i = first;
        while matches!(self.text(i), "-" | "+" | "~" | "@") && self.kind(i) == Some(Kind::Operator) {
            i += 1;
        }
        loop {
            i = self.primary_end(i)?;
            let joins = self.kind(i) == Some(Kind::Operator)
                && if loose { !is_comparison(self.text(i)) } else { matches!(self.text(i), "+" | "-" | "*" | "/" | "%" | "^") };
            if !joins {
                return Some(i);
            }
            i += 1;
        }
    }

    fn primary_end(&self, first: usize) -> Option<usize> {
        crate::core::stack_limit::must();
        let mut i = first;
        match self.kind(i)? {
            Kind::Open => i = self.close(i)? + 1,
            Kind::Word if self.ends_operand(i) => return None,
            Kind::Word if self.is(i, "CASE") => {
                let mut depth = 0;
                loop {
                    if self.is(i, "CASE") {
                        depth += 1;
                    } else if self.is(i, "END") {
                        depth -= 1;
                    }
                    i += 1;
                    if depth == 0 {
                        break;
                    }
                    self.kind(i)?;
                }
            }
            Kind::Word | Kind::Name | Kind::String | Kind::Number | Kind::Parameter => i += 1,
            _ => return None,
        }
        loop {
            match self.kind(i) {
                Some(Kind::Open) => i = self.close(i)? + 1,
                Some(Kind::Dot) => i += 2,
                Some(Kind::Cast) => {
                    i += 2;
                    while ["PRECISION", "VARYING"].iter().any(|w| self.is(i, w)) {
                        i += 1;
                    }
                    if self.are(i, &["WITHOUT", "TIME", "ZONE"]) || self.are(i, &["WITH", "TIME", "ZONE"]) {
                        i += 3;
                    }
                }
                // `DATE '…'`.
                Some(Kind::String) if i == first + 1 && self.kind(first) == Some(Kind::Word) => i += 1,
                _ => return Some(i),
            }
        }
    }
}

fn is_comparison(op: &str) -> bool {
    matches!(op, "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=")
}

/// A replacement: the bytes from, to, and what stands there instead.
type Edit = (usize, usize, String);

/// The statement with every spelling here read as what it means; `None`
/// when it has none.
pub fn rewrite(sql: &str) -> Option<String> {
    rewrite_but(sql, &[])
}

/// The aggregates of [`CALLS`] the columnar engine has itself: left as they
/// are in a statement it is the one to answer.
#[cfg(feature = "columnar")]
const COLUMNAR: &[&str] = &[
    "arg_max", "max_by", "arg_min", "min_by", "approx_count_distinct", "corr", "covar_pop", "covar_samp", "regr_slope",
    "regr_intercept", "regr_r2", "regr_count", "regr_avgx", "regr_avgy", "regr_sxx", "regr_syy", "regr_sxy",
];

/// Whether one of the calls [`rewrite_in`] leaves to the columnar engine may
/// be in `sql`.
#[cfg(feature = "columnar")]
pub fn left_for_columnar(sql: &str) -> bool {
    COLUMNAR.iter().any(|c| crate::core::sql_scan::contains_ignore_ascii_case(sql, c.as_bytes()))
}

/// [`rewrite`] for a statement of `database`, whose tables say which engine
/// answers it.
pub fn rewrite_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    #[cfg(feature = "columnar")]
    if left_for_columnar(sql) {
        // A view's query, or the rows of an INSERT, is answered where it
        // would be on its own.
        let head = sql.trim_start().as_bytes();
        let within = head.len() > 6 && (head[..6].eq_ignore_ascii_case(b"CREATE") || head[..6].eq_ignore_ascii_case(b"INSERT"));
        let query = match within {
            true => crate::core::rql::join::find_keyword(sql, "SELECT", 0).map(|at| &sql[at..]),
            false => Some(sql),
        };
        if query.is_some_and(|q| crate::core::columnar::exec::may_answer(q) && crate::core::columnar::exec::wants(database, q)) {
            return rewrite_but(sql, COLUMNAR);
        }
    }
    let _ = database;
    rewrite(sql)
}

/// [`rewrite`], the functions in `kept` left as written.
fn rewrite_but(sql: &str, kept: &[&str]) -> Option<String> {
    if !may_have_one(sql) {
        return None;
    }
    let mut text = sql.to_string();
    let mut changed = false;
    // One at a time, from the start: what a spelling becomes may be inside
    // another. Each replacement takes its spelling away, so this ends; the
    // bound is against one that would not.
    let most = crate::core::stack_limit::most_text(sql.len());
    for _ in 0..4096 {
        crate::core::cancel::text_read(text.len());
        let Some((from, to, with)) = next_edit(&text, kept, most) else { break };
        crate::core::stack_limit::must_fit_text(most, text.len() + with.len());
        text.replace_range(from..to, &with);
        changed = true;
    }
    changed.then_some(text)
}

/// The functions read here, by name.
const CALLS: &[&str] = &[
    "substring", "date_add", "date_subtract", "json_value", "json_query", "json_exists", "json_arrayagg", "json_objectagg",
    "json_agg_strict", "jsonb_agg_strict", "median", "corr", "covar_pop", "covar_samp", "regr_avgx", "regr_avgy",
    "regr_count", "regr_intercept", "regr_r2", "regr_slope", "regr_sxx", "regr_sxy", "regr_syy", "json_object_agg",
    "jsonb_object_agg", "json_object_agg_strict", "jsonb_object_agg_strict", "json_object_agg_unique",
    "jsonb_object_agg_unique", "json_object_agg_unique_strict", "jsonb_object_agg_unique_strict", "arg_max", "max_by",
    "arg_min", "min_by", "approx_count_distinct", "percentile_cont", "percentile_disc", "rank", "dense_rank", "percent_rank",
    "cume_dist", "try_cast", "row_to_json", "array", "extract", "range_intersect_agg", "json_object", "json_array", "json", "regexp_replace", "date_part",
    "regexp_split_to_table", "string_to_table", "json_table", "ts_stat", "string_agg",
];

/// Whether `rest`, the text after a `count`, opens `((`, `(ROW(` or either
/// after a `DISTINCT`.
fn counts_a_row(rest: &str) -> bool {
    let Some(r) = rest.trim_start().strip_prefix('(') else { return false };
    let r = r.trim_start();
    let r = if starts_with_keyword(r, "DISTINCT") { r[8..].trim_start() } else { r };
    r.starts_with('(') || (starts_with_keyword(r, "ROW") && r[3..].trim_start().starts_with('('))
}

/// The row value `item`, `(a, b)` or `ROW(a)`, as a call of `key` over its
/// fields, a row among them the same way; `None` when it is not one.
fn row_as_call(item: &str, key: &str) -> Option<String> {
    let item = item.trim();
    let named = starts_with_keyword(item, "ROW");
    let body = if named { item[3..].trim_start() } else { item };
    if crate::core::stack_limit::low() || !body.starts_with('(') || crate::core::rql::expr::matching_paren(body, 0) != Some(body.len() - 1) {
        return None;
    }
    let inside = &body[1..body.len() - 1];
    // A query's commas part no fields: `count((SELECT max(x) FROM a, b))`.
    if !named && ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|w| starts_with_keyword(inside.trim_start(), w)) {
        return None;
    }
    let fields = if inside.trim().is_empty() { Vec::new() } else { split_top_level(inside, b',') };
    if !named && fields.len() < 2 {
        return None;
    }
    let fields: Vec<String> = fields.iter().map(|f| row_as_call(f, key).unwrap_or_else(|| f.trim().to_string())).collect();
    Some(format!("{key}({})", fields.join(", ")))
}

/// Whether any of it can be in the text, in one pass over its words: a
/// statement of every other kind pays this and nothing more. Literals are
/// stepped over.
fn may_have_one(sql: &str) -> bool {
    let b = sql.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
    let mut i = 0;
    let mut first = true;
    while i < b.len() {
        let c = b[i];
        if matches!(c, b'\'' | b'"' | b'$' | b'-' | b'/') {
            if let Some(end) = skip_quoted(b, i).or_else(|| skip_comment(b, i)) {
                i = end.max(i + 1);
                continue;
            }
        }
        if word(c) {
            let start = i;
            while i < b.len() && word(b[i]) {
                i += 1;
            }
            let w = &sql[start..i];
            if first && w.eq_ignore_ascii_case("VALUES") {
                return true;
            }
            first = false;
            // `count(DISTINCT (a, b))`, a row value counted: looked at only
            // when the words after the name say so, which every other count
            // does not pay for.
            if w.eq_ignore_ascii_case("count") && counts_a_row(&sql[i..]) {
                return true;
            }
            // `generate_series(…)` in a select list ([`srf_in_select_list`]).
            if w.eq_ignore_ascii_case("generate_series") && !first {
                return true;
            }
            let hit = match c.to_ascii_lowercase() {
                b'b' | b'f' | b'g' | b'h' | b'i' | b'k' | b'l' | b'o' | b'q' | b'u' | b'v' | b'x' | b'y' | b'z' | b'0'..=b'9' => false,
                _ if w.eq_ignore_ascii_case("ARRAY") => {
                    let rest = sql[i..].trim_start();
                    rest.strip_prefix('[').is_some_and(|r| r.trim_start().starts_with('['))
                }
                _ => {
                    ["SYMMETRIC", "ASYMMETRIC", "NORMALIZED", "WITHIN", "TIES", "ROWS"].iter().any(|k| w.eq_ignore_ascii_case(k))
                        || (!["rank", "dense_rank", "percent_rank", "cume_dist", "percentile_cont", "percentile_disc"]
                            .iter()
                            .any(|k| w.eq_ignore_ascii_case(k))
                            && CALLS.iter().any(|k| w.eq_ignore_ascii_case(k)))
                }
            };
            if hit {
                return true;
            }
            continue;
        }
        // `@ a`, `|/ a`, `||/ a` ([`prefix_operator`]).
        if (c == b'|' && b.get(i + 1) == Some(&b'/')) || (c == b'@' && !matches!(b.get(i + 1), Some(b'>' | b'@' | b'?')) && (i == 0 || b[i - 1] != b'<')) {
            return true;
        }
        if matches!(c, b'#' | b'@') && matches!((c, b.get(i + 1)), (b'#', Some(b'-')) | (b'@', Some(b'?' | b'@'))) {
            return true;
        }
        i += 1;
    }
    false
}

fn next_edit(sql: &str, kept: &[&str], most: usize) -> Option<Edit> {
    let t = Text { most, ..Text::of(sql) };
    if let Some(edit) = standalone_values(&t) {
        return Some(edit);
    }
    for i in 0..t.tokens.len() {
        let edit = match t.kind(i)? {
            Kind::Word if t.is(i, "BETWEEN") => between(&t, i),
            Kind::Word if t.is(i, "IS") => is_predicate(&t, i),
            Kind::Word if t.is(i, "count") && t.opens(i + 1, "(") && counts_a_row(&t.sql[t.tokens[i].end..]) => {
                call(&t, i, "count")
            }
            Kind::Word if t.opens(i + 1, "(") || t.opens(i + 1, "[") => {
                let qualified = i > 0 && t.kind(i - 1) == Some(Kind::Dot);
                let name = t.text(i);
                (!qualified && CALLS.iter().any(|c| name.eq_ignore_ascii_case(c)) && !kept.iter().any(|c| name.eq_ignore_ascii_case(c)))
                    .then(|| call(&t, i, &name.to_ascii_lowercase()))
                    .flatten()
            }
            Kind::Word if t.are(i, &["ROWS", "FROM"]) && t.opens(i + 2, "(") => {
                Some((t.tokens[i].start, t.tokens[i + 1].end, "__rdb_rows_from".to_string()))
            }
            Kind::Operator => operator(&t, i),
            _ => None,
        };
        if edit.is_some() {
            return edit;
        }
    }
    srf_in_select_list(&t).or_else(|| with_ties(&t))
}

/// `SELECT n, generate_series(a, b) FROM t …`, a set-returning call in the
/// select list, as the row of the FROM it is for each value:
/// `SELECT n, __srf AS generate_series FROM t, generate_series(a, b) AS
/// __srf …` (PostgreSQL's meaning for one such call). With no FROM the call
/// is the FROM. Only a top-level SELECT with one call, at the top of its item,
/// and no aggregate or GROUP BY (where the call runs after the grouping).
fn srf_in_select_list(t: &Text) -> Option<Edit> {
    if !t.is(0, "SELECT") {
        return None;
    }
    // The select list's end, the FROM list's, and the call.
    let (mut from, mut end, mut call) = (None, t.tokens.len(), None);
    let mut depth = 0i32;
    let mut item_start = 1;
    let mut call_item = None;
    for i in 1..t.tokens.len() {
        match t.kind(i)? {
            Kind::Open => depth += 1,
            Kind::Close => depth -= 1,
            Kind::Semicolon if depth == 0 => {
                end = i;
                break;
            }
            Kind::Comma if depth == 0 && from.is_none() => item_start = i + 1,
            Kind::Word if depth == 0 => {
                let w = t.text(i);
                if from.is_none() && w.eq_ignore_ascii_case("generate_series") && t.opens(i + 1, "(") {
                    if call.is_some() {
                        return None;
                    }
                    call = Some(i);
                    call_item = Some(item_start);
                } else if from.is_none() && w.eq_ignore_ascii_case("FROM") {
                    from = Some(i);
                } else if ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FOR", "INTO"]
                    .iter()
                    .any(|k| w.eq_ignore_ascii_case(k))
                {
                    if ["GROUP", "UNION", "INTERSECT", "EXCEPT", "INTO", "WINDOW"].iter().any(|k| w.eq_ignore_ascii_case(k)) {
                        return None;
                    }
                    end = i;
                    break;
                }
            }
            _ => {}
        }
    }
    let (call, item_start) = (call?, call_item?);
    let close = t.close(call + 1)?;
    let list_end = from.unwrap_or(end);
    if close >= list_end {
        return None;
    }
    let list = t.between(1, list_end);
    if !crate::core::rql::lexer_query::find_aggregate_calls(list).is_empty() {
        return None;
    }
    // The item: the call, perhaps a cast after it, perhaps an alias.
    let item_end = (close + 1..list_end).find(|k| t.kind(*k) == Some(Kind::Comma)).unwrap_or(list_end);
    let after = close + 1;
    let named = (after..item_end).any(|k| t.is(k, "AS")) || {
        // A bare alias: a word after the call that no cast reads.
        let mut k = after;
        while k < item_end && t.kind(k) == Some(Kind::Cast) {
            k += 2;
            while k < item_end && t.kind(k) == Some(Kind::Open) {
                k = t.close(k)? + 1;
            }
        }
        k < item_end
    };
    // Only the call heads its item (`generate_series(…)::date`, aliased
    // or not); one inside an expression is left alone.
    if call != item_start {
        return None;
    }
    // `SELECT generate_series(1, 3)` alone is read as it is.
    if from.is_none() && call == 1 && item_end == list_end && after == item_end {
        return None;
    }
    let args = t.between(call + 1, close + 1);
    let item = format!(
        "__srf{}{}",
        match t.between(after, item_end) {
            "" => String::new(),
            cast if cast.starts_with("::") => cast.to_string(),
            r => format!(" {r}"),
        },
        if named { "" } else { " AS generate_series" }
    );
    let before = t.between(1, call);
    let rest_of_list = t.between(item_end, list_end);
    let function = format!("generate_series{args} AS __srf");
    let from_list = match from {
        Some(f) => format!(" FROM {}, {function}", t.between(f + 1, end)),
        None => format!(" FROM {function}"),
    };
    let span_end = if end > 0 { t.tokens[end - 1].end } else { t.sql.len() };
    Some((t.tokens[1].start, span_end, format!("{before} {item}{rest_of_list}{from_list}").trim_start().to_string()))
}

/// `VALUES (1, 'a'), (2, 'b') ORDER BY 1`, the whole statement.
fn standalone_values(t: &Text) -> Option<Edit> {
    if !t.is(0, "VALUES") || !t.opens(1, "(") {
        return None;
    }
    let mut i = 1;
    let mut width = 0;
    loop {
        let close = t.close(i)?;
        if width == 0 {
            width = split_top_level(&t.sql[t.tokens[i].end..t.tokens[close].start], b',').len();
        }
        i = close + 1;
        if t.kind(i) != Some(Kind::Comma) {
            break;
        }
        i += 1;
        if !t.opens(i, "(") {
            return None;
        }
    }
    let names: Vec<String> = (1..=width).map(|n| format!("column{n}")).collect();
    let body = t.between(0, i);
    Some((t.tokens[0].start, t.tokens[i - 1].end, format!("SELECT * FROM ({body}) AS __values({})", names.join(", "))))
}

/// `x [NOT] BETWEEN SYMMETRIC a AND b` as the two ways round it can hold.
fn between(t: &Text, at: usize) -> Option<Edit> {
    let symmetric = t.is(at + 1, "SYMMETRIC");
    if t.is(at + 1, "ASYMMETRIC") {
        return Some((t.tokens[at + 1].start, t.tokens[at + 1].end, String::new()));
    }
    if !symmetric {
        return None;
    }
    let not = at > 0 && t.is(at - 1, "NOT");
    let value_end = if not { at - 2 } else { at.checked_sub(1)? };
    let first = t.left_operand(value_end)?;
    let low_end = t.right_operand(at + 2, true)?;
    if !t.is(low_end, "AND") {
        return None;
    }
    let high_end = t.right_operand(low_end + 1, true)?;
    let (x, a, b) = (t.between(first, value_end + 1), t.between(at + 2, low_end), t.between(low_end + 1, high_end));
    crate::core::stack_limit::must_fit_text(t.most, t.sql.len() + 2 * (x.len() + a.len() + b.len()));
    let either = format!("({x} BETWEEN {a} AND {b} OR {x} BETWEEN {b} AND {a})");
    Some((
        t.tokens[first].start,
        t.tokens[high_end - 1].end,
        if not { format!("(NOT {either})") } else { either },
    ))
}

/// `x IS [NOT] JSON …` and `x IS [NOT] [form] NORMALIZED`.
fn is_predicate(t: &Text, at: usize) -> Option<Edit> {
    let not = t.is(at + 1, "NOT");
    let mut i = at + 1 + not as usize;
    let value_end = at.checked_sub(1)?;
    let first = t.left_operand(value_end)?;
    let x = t.between(first, at);
    let replaced = if t.is(i, "JSON") {
        i += 1;
        let mut kind = "VALUE";
        for k in ["VALUE", "SCALAR", "ARRAY", "OBJECT"] {
            if t.is(i, k) {
                kind = k;
                i += 1;
                break;
            }
        }
        let mut unique = false;
        if (t.is(i, "WITH") || t.is(i, "WITHOUT")) && t.is(i + 1, "UNIQUE") {
            unique = t.is(i, "WITH");
            i += 2 + t.is(i + 2, "KEYS") as usize;
        }
        format!("__rdb_is_json({x}, '{kind}', {unique})")
    } else {
        let form = ["NFC", "NFD", "NFKC", "NFKD"].into_iter().find(|f| t.is(i, f));
        i += form.is_some() as usize;
        if !t.is(i, "NORMALIZED") {
            return None;
        }
        i += 1;
        format!("is_normalized({x}, '{}')", form.unwrap_or("NFC"))
    };
    Some((
        t.tokens[first].start,
        t.tokens[i - 1].end,
        if not { format!("(NOT {replaced})") } else { replaced },
    ))
}

/// The document operators no parser here reads: `#-`, `@?` and, against a
/// path, `@@`.
fn operator(t: &Text, at: usize) -> Option<Edit> {
    let name = match t.text(at) {
        "#-" => "jsonb_delete_path",
        "@?" => "__rdb_path_exists",
        "@@" if is_path(t, at + 1) => "__rdb_path_match",
        "@" | "|/" | "||/" => return prefix_operator(t, at),
        _ => return None,
    };
    let first = t.left_operand(at.checked_sub(1)?)?;
    let end = t.right_operand(at + 1, false)?;
    Some((
        t.tokens[first].start,
        t.tokens[end - 1].end,
        format!("{name}({}, {})", t.between(first, at), t.between(at + 1, end)),
    ))
}

/// `@ a`, `|/ a` and `||/ a`: the absolute value, the square root and the
/// cube root, which take the arithmetic after them (`|/ 16 + 9` is 5).
fn prefix_operator(t: &Text, at: usize) -> Option<Edit> {
    // With an operand before it, it is no operator PostgreSQL has.
    let starts = match at.checked_sub(1) {
        None => true,
        Some(before) => match t.kind(before)? {
            Kind::Operator | Kind::Open | Kind::Comma => true,
            Kind::Word => t.ends_operand(before) || t.is(before, "CASE"),
            _ => false,
        },
    };
    if !starts {
        return None;
    }
    let end = t.right_operand(at + 1, false)?;
    let operand = t.between(at + 1, end);
    let call = match t.text(at) {
        "@" => format!("abs({operand})"),
        "|/" => format!("sqrt(({operand})::float8)"),
        _ => format!("cbrt(({operand})::float8)"),
    };
    // PostgreSQL names no operator's column.
    let name = if names_itself(t, at, end) { " AS \"?column?\"" } else { "" };
    Some((t.tokens[at].start, t.tokens[end - 1].end, format!("{call}{name}")))
}

/// A literal that can only be a jsonpath beside `@@`: cast to one, or
/// reading the document (`'$.a > 1'`), which no `tsquery` starts with.
fn is_path(t: &Text, i: usize) -> bool {
    if t.kind(i) != Some(Kind::String) {
        return false;
    }
    if t.kind(i + 1) == Some(Kind::Cast) {
        return t.is(i + 2, "jsonpath");
    }
    let body = t.text(i).trim_start_matches(['E', 'e']).trim_matches('\'').trim_start();
    body.starts_with('$') || body.starts_with("strict ") || body.starts_with("lax ") || body.starts_with("exists")
}

/// What may follow an aggregate's call and is the aggregate's own: `FILTER
/// (WHERE …)`, `OVER (…)`. The text, and the token after it.
fn tail(t: &Text, mut i: usize) -> (String, usize) {
    let start = i;
    if t.is(i, "FILTER") && t.opens(i + 1, "(") {
        if let Some(close) = t.close(i + 1) {
            i = close + 1;
        }
    }
    if t.is(i, "OVER") {
        if t.opens(i + 1, "(") {
            if let Some(close) = t.close(i + 1) {
                i = close + 1;
            }
        } else {
            i += 2;
        }
    }
    if i == start { (String::new(), i) } else { (format!(" {}", t.between(start, i)), i) }
}

/// `FILTER (WHERE condition)` beside what `tail` holds.
fn filtered(tail: &str, condition: &str) -> String {
    let trimmed = tail.trim_start();
    if trimmed.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("FILTER")) {
        let open = trimmed.find('(').unwrap_or(0);
        if let Some(close) = matching_close(trimmed, open) {
            let inner = trimmed[open + 1..close].trim();
            let given = inner.get(5..).unwrap_or("").trim();
            return format!(" FILTER (WHERE ({given}) AND {condition}){}", &trimmed[close + 1..]);
        }
    }
    format!(" FILTER (WHERE {condition}){tail}")
}

/// Whether token `i` begins a select item and `end` ends one with no name
/// of its own: the item is then named as PostgreSQL names the call. (An
/// aggregate's `DISTINCT` begins no item.)
fn names_itself(t: &Text, i: usize, end: usize) -> bool {
    let begins = i > 0 && (t.is(i - 1, "SELECT") || (i > 1 && t.is(i - 1, "DISTINCT") && t.is(i - 2, "SELECT")) || (t.kind(i - 1) == Some(Kind::Comma) && in_select_list(t, i)));
    let ends = end >= t.tokens.len()
        || matches!(t.kind(end), Some(Kind::Comma | Kind::Semicolon))
        || t.is(end, "FROM")
        || (t.kind(end) == Some(Kind::Close) && t.text(end) == ")")
        || ["WHERE", "UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "GROUP", "HAVING"].iter().any(|w| t.is(end, w));
    begins && ends
}

/// Whether the comma before token `i` parts select items: the clause
/// keyword before it at its depth is `SELECT`.
fn in_select_list(t: &Text, i: usize) -> bool {
    let mut depth = 0;
    for k in (0..i).rev() {
        match t.kind(k) {
            Some(Kind::Close) => depth += 1,
            Some(Kind::Open) if depth == 0 => return false,
            Some(Kind::Open) => depth -= 1,
            Some(Kind::Word) if depth == 0 => {
                if t.is(k, "SELECT") {
                    return true;
                }
                if ["FROM", "WHERE", "BY", "HAVING", "VALUES", "SET", "RETURNING", "LIMIT"].iter().any(|w| t.is(k, w)) {
                    return false;
                }
            }
            _ => {}
        }
    }
    false
}

/// A call of `name` at token `at`.
fn call(t: &Text, at: usize, name: &str) -> Option<Edit> {
    let close = t.close(at + 1)?;
    let inside = t.sql[t.tokens[at + 1].end..t.tokens[close].start].trim();
    // What the call becomes, and the token after what it takes.
    let done = |end: usize, with: String| -> Option<Edit> {
        let label = if names_itself(t, at, end) { format!(" AS {name}") } else { String::new() };
        Some((t.tokens[at].start, t.tokens[end - 1].end, format!("{with}{label}")))
    };
    if name == "array" {
        return nested_array(t, at, close, inside);
    }
    if name == "count" {
        // `count(DISTINCT (a, b))` counts the distinct row values, each by
        // what `=` compares its fields by, a NULL among them (`__RDB_ROW_KEY`).
        // `count((a, b))` counts every row: a row value is never NULL.
        let with = if starts_with_keyword(inside, "DISTINCT") {
            format!("count(DISTINCT {})", row_as_call(&inside[8..], "__rdb_row_key")?)
        } else {
            format!("count({})", row_as_call(inside, "json_build_array")?)
        };
        return done(close + 1, with);
    }
    if t.text(at + 1) != "(" {
        return None;
    }
    let args = || -> Vec<&str> { split_top_level(inside, b',').into_iter().map(str::trim).collect() };
    let scalar = close + 1;
    match name {
        "substring" => {
            let i = at + 2;
            // The one argument's tokens, up to `FROM`, `FOR` or `SIMILAR`.
            let mut depth = 0;
            let mut word = None;
            for k in i..close {
                match t.kind(k)? {
                    Kind::Open => depth += 1,
                    Kind::Close => depth -= 1,
                    Kind::Word if depth == 0 && (t.is(k, "FROM") || t.is(k, "SIMILAR")) => {
                        word = Some(k);
                        break;
                    }
                    Kind::Comma if depth == 0 => {
                        word = Some(k);
                        break;
                    }
                    _ => {}
                }
            }
            let word = word?;
            let value = t.between(i, word);
            let after = (word + 1..close).find(|k| t.is(*k, "FOR") || t.is(*k, "ESCAPE") || t.kind(*k) == Some(Kind::Comma));
            let pattern = t.between(word + 1, after.unwrap_or(close));
            // Text that is no number is a pattern.
            let is_text = t.kind(word + 1) == Some(Kind::String)
                && t.text(word + 1).trim_matches('\'').trim().parse::<i64>().is_err()
                && after.unwrap_or(close) == word + 2;
            if t.is(word, "SIMILAR") {
                let escape = t.between(after? + 1, close);
                return done(scalar, format!("__rdb_substring_similar({value}, {pattern}, {escape})"));
            }
            match after {
                _ if !is_text => None,
                None => done(scalar, format!("__rdb_substring_regex({value}, {pattern})")),
                Some(a) => done(scalar, format!("__rdb_substring_similar({value}, {pattern}, {})", t.between(a + 1, close))),
            }
        }
        "date_add" | "date_subtract" => {
            let args = args();
            let [at, span, zone] = args[..] else { return None };
            done(scalar, format!("__rdb_date_shift({}, {at}, {span}, {zone})", if name == "date_add" { 1 } else { -1 }))
        }
        "regexp_replace" => {
            let args = args();
            // A fourth argument that is a number is a start, not flags.
            let starts = args.get(3).is_some_and(|a| a.parse::<i64>().is_ok());
            (starts && args.len() <= 6).then(|| done(scalar, format!("__rdb_regexp_replace_from({inside})"))).flatten()
        }
        "extract" => {
            let from = (at + 2..close).find(|k| t.is(*k, "FROM"))?;
            if !t.between(at + 2, from).trim_matches('\'').eq_ignore_ascii_case("julian") {
                return None;
            }
            let x = t.between(from + 1, close);
            done(scalar, format!("__rdb_julian({x})"))
        }
        "try_cast" => {
            let as_ = (at + 2..close).rev().find(|k| t.is(*k, "AS"))?;
            let (x, ty) = (t.between(at + 2, as_), t.between(as_ + 1, close));
            let quoted = ty.replace('\'', "''");
            done(
                scalar,
                format!("CAST(__rdb_try_cast({x}, '{quoted}') AS {ty})"),
            )
        }
        "row_to_json" => {
            // `row_to_json(row(1, 'a'))`: fields named f1, f2, ….
            if !(t.is(at + 2, "ROW") && t.opens(at + 3, "(") && t.close(at + 3)? + 1 == close) {
                return None;
            }
            let inner = &t.sql[t.tokens[at + 3].end..t.tokens[close - 1].start];
            let fields: Vec<String> =
                split_top_level(inner, b',').iter().enumerate().map(|(i, e)| format!("'f{}', {}", i + 1, e.trim())).collect();
            done(scalar, format!("__rdb_record_json({})", fields.join(", ")))
        }
        // In a select list; in `FROM` these are items of their own
        // (`table_functions`).
        "regexp_split_to_table" | "string_to_table" if at > 0 && (t.is(at - 1, "SELECT") || (t.kind(at - 1) == Some(Kind::Comma) && in_select_list(t, at))) => {
            let array = if name == "string_to_table" { "string_to_array" } else { "regexp_split_to_array" };
            done(scalar, format!("unnest({array}({inside}))"))
        }
        "regexp_split_to_table" | "string_to_table" => None,
        // The columns are one literal, so that no pass reads their names as
        // columns of the statement.
        "json_table" => {
            let comma = {
                let mut depth = 0;
                (at + 2..close).find(|k| {
                    match t.kind(*k) {
                        Some(Kind::Open) => depth += 1,
                        Some(Kind::Close) => depth -= 1,
                        _ => {}
                    }
                    depth == 0 && t.kind(*k) == Some(Kind::Comma)
                })?
            };
            let path_end = t.right_operand(comma + 1, true)?;
            let columns = (path_end..close).find(|k| t.is(*k, "COLUMNS"))?;
            // `AS name`, the path's, which names nothing here.
            if columns != path_end && !(t.is(path_end, "AS") && columns == path_end + 2) {
                return None;
            }
            let spec = t.between(columns, close).replace('\'', "''");
            done(scalar, format!("__rdb_json_table({}, {}, '{spec}')", t.between(at + 2, comma), t.between(comma + 1, path_end)))
        }
        // `ts_stat('SELECT v FROM t')`: the query is a literal to PostgreSQL
        // too, which runs it.
        "ts_stat" => {
            let query = (close == at + 3 && t.kind(at + 2) == Some(Kind::String)).then(|| t.text(at + 2))?;
            let query = query.strip_prefix('\'')?.strip_suffix('\'')?.replace("''", "'");
            let named = t.is(scalar, "AS") || t.kind(scalar) == Some(Kind::Name) || (t.kind(scalar) == Some(Kind::Word) && !t.ends_operand(scalar));
            let alias = if named { "" } else { " AS ts_stat" };
            done(
                scalar,
                format!(
                    "(SELECT __l.key AS word, count(*)::int AS ndoc, sum(__l.value::int)::int AS nentry FROM (SELECT __rdb_lexeme_counts(__v.v) AS c FROM ({}) AS __v(v)) AS __c CROSS JOIN LATERAL jsonb_each_text(__c.c) AS __l GROUP BY __l.key){alias}",
                    query.trim().trim_end_matches(';')
                ),
            )
        }
        "json_value" | "json_query" | "json_exists" => sql_json(t, at, close, name).and_then(|with| done(scalar, with)),
        // `JSON('…')`, and `JSON_OBJECT('a': 1)` or `('a' VALUE 1)`: the
        // constructor, beside the function of text arrays.
        "json" => {
            let x = inside;
            (!x.is_empty() && t.kind(at + 2) != Some(Kind::Close)).then(|| done(scalar, format!("({x})::json"))).flatten()
        }
        "json_object" => json_constructor(t, at, close).and_then(|with| done(scalar, with)),
        // `JSON_ARRAY(1, 'a' … [NULL | ABSENT ON NULL] [RETURNING type])`;
        // not yet `JSON_ARRAY(SELECT …)`.
        "json_array" => {
            let (body, clauses) = json_clauses(inside, false);
            if Text::of(&body).is(0, "SELECT") {
                return None;
            }
            let of = match (clauses.keeps_nulls, clauses.jsonb) {
                (true, false) => "json_build_array",
                (true, true) => "jsonb_build_array",
                (false, false) => "__rdb_json_array",
                (false, true) => "__rdb_json_array_b",
            };
            done(scalar, clauses.returned(format!("{of}({body})")))
        }
        // The field `date_part` shares with `extract`, as a float.
        "date_part" => {
            let args = split_top_level(inside, b',');
            let [field, x] = args.as_slice() else { return None };
            if !field.trim().trim_matches('\'').eq_ignore_ascii_case("julian") {
                return None;
            }
            done(scalar, format!("__rdb_julian({})::float8", x.trim()))
        }
        _ => aggregate(t, at, close, name, inside),
    }
}

/// The aggregates.
fn aggregate(t: &Text, at: usize, close: usize, name: &str, inside: &str) -> Option<Edit> {
    let args: Vec<&str> = split_top_level(inside, b',').into_iter().map(str::trim).collect();
    let done = |end: usize, with: String| -> Option<Edit> {
        let label = if names_itself(t, at, end) { format!(" AS {name}") } else { String::new() };
        Some((t.tokens[at].start, t.tokens[end - 1].end, format!("{with}{label}")))
    };
    if t.are(close + 1, &["WITHIN", "GROUP"]) && t.opens(close + 3, "(") {
        let order_close = t.close(close + 3)?;
        if !t.are(close + 4, &["ORDER", "BY"]) {
            return None;
        }
        let keys = t.between(close + 6, order_close);
        let (tail, end) = tail(t, order_close + 1);
        if name.starts_with("percentile") {
            // Over an array of fractions, an array of answers.
            let list = fractions(inside)?;
            let each = keys.len() + tail.len() + name.len() + 32;
            crate::core::stack_limit::must_fit_text(t.most, list.len().saturating_mul(each).saturating_add(t.sql.len()));
            let each: Vec<String> =
                list.iter().map(|f| format!("{name}({f}) WITHIN GROUP (ORDER BY {keys}){tail}")).collect();
            return done(end, format!("ARRAY[{}]", each.join(", ")));
        }
        // More than PostgreSQL lets a call have; each key is written again
        // for every one after it.
        if args.len() > 100 {
            return None;
        }
        let written = args.len().saturating_mul(keys.len() + inside.len() + 40 * args.len());
        crate::core::stack_limit::must_fit_text(t.most, written.saturating_add(t.sql.len()));
        return hypothetical(name, &args, keys, &tail).and_then(|with| done(end, with));
    }
    let (tail, end) = tail(t, close + 1);
    let strict = name.ends_with("_strict");
    match name {
        "median" => done(end, format!("percentile_cont({inside}, 0.5 ORDER BY {inside}){tail}")),
        "approx_count_distinct" => done(end, format!("count(DISTINCT {inside}){tail}")),
        "json_agg_strict" | "jsonb_agg_strict" => {
            // (Beside whole rows a second argument says that they are.)
            let (x, _) = ordered(args.first().copied().unwrap_or(inside));
            done(end, format!("{}({inside}){}", name.trim_end_matches("_strict"), filtered(&tail, &format!("({x}) IS NOT NULL"))))
        }
        "json_arrayagg" => {
            let (body, clauses) = json_clauses(inside, false);
            let (x, _) = ordered(split_top_level(&body, b',').first().copied().unwrap_or(&body));
            let tail = if clauses.keeps_nulls { tail } else { filtered(&tail, &format!("({x}) IS NOT NULL")) };
            done(end, clauses.returned(format!("{}({body}){tail}", if clauses.jsonb { "jsonb_agg" } else { "json_agg" })))
        }
        "json_objectagg" => {
            let (body, clauses) = json_clauses(inside, true);
            let (k, v) = key_and_value(&body)?;
            let tail = if clauses.keeps_nulls { tail } else { filtered(&tail, &format!("({v}) IS NOT NULL")) };
            let call = object_agg(clauses.jsonb, clauses.unique, &format!("array_agg({k}){tail}"), &format!("array_agg({}){tail}", json_value(&v)));
            done(end, clauses.returned(call))
        }
        "arg_max" | "max_by" | "arg_min" | "min_by" => {
            let [x, y] = args[..] else { return None };
            let order = if name.contains("max") { "DESC" } else { "ASC" };
            done(
                end,
                format!(
                    "(array_agg({x} ORDER BY {y} {order}){})[{}]",
                    filtered(&tail, &format!("({x}) IS NOT NULL AND ({y}) IS NOT NULL")),
                    crate::core::rql::pg_functions::FIRST_COLLECTED
                ),
            )
        }
        // `string_agg(s, d)`, each value with a delimiter of its own.
        "string_agg" => own_delimiters(inside).and_then(|call| done(end, format!("string_agg({call}){tail}"))),
        "range_intersect_agg" => done(end, format!("__rdb_range_intersect(any_value({inside}){tail}, array_agg({inside}){tail})")),
        _ if name.contains("_object_agg") => {
            let (body, order) = ordered(inside);
            let args = split_top_level(body, b',');
            let [k, v] = args[..] else { return None };
            let (k, v) = (k.trim(), v.trim());
            let tail = if strict { filtered(&tail, &format!("({v}) IS NOT NULL")) } else { tail };
            let unique = name.contains("_unique");
            let (keys, values) = (format!("array_agg({k}{order}){tail}"), format!("array_agg({}{order}){tail}", json_value(v)));
            done(end, object_agg(name.starts_with("jsonb"), unique, &keys, &values))
        }
        "corr" | "covar_pop" | "covar_samp" => regression(name, &args, &tail).and_then(|with| done(end, with)),
        _ if name.starts_with("regr_") => regression(name, &args, &tail).and_then(|with| done(end, with)),
        _ => None,
    }
}

/// The arguments of a `string_agg` whose delimiter is computed for each row:
/// the value and its delimiter as one text (`__rdb_with_delimiter`), and as
/// the delimiter what says that they are. `None` for a constant one, which is
/// read as it is written.
fn own_delimiters(inside: &str) -> Option<String> {
    let distinct = starts_with_keyword(inside, "DISTINCT");
    let (body, order) = ordered(if distinct { inside[8..].trim_start() } else { inside });
    let args = split_top_level(body, b',');
    let [value, delimiter] = args[..] else { return None };
    let (value, delimiter) = (value.trim(), delimiter.trim());
    let of = Text::of(delimiter);
    let constant = match of.kind(0)? {
        Kind::String | Kind::Parameter => of.tokens.len() == 1 || of.kind(1) == Some(Kind::Cast) && !of.tokens.iter().any(|t| t.kind == Kind::Operator),
        Kind::Word => of.is(0, "NULL"),
        // A query of no row's columns is a constant by the time it is read.
        Kind::Open => of.is(1, "SELECT"),
        _ => false,
    };
    if constant {
        return None;
    }
    // Sorted as the pairs are: by the value and then by its delimiter. The
    // other orders of a DISTINCT are left for the reader to refuse.
    let order = if distinct && !order.is_empty() {
        let same = |term: &str, of: &str| {
            let words = |t: &str| t.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
            words(term) == words(of) || words(term) == format!("{} asc", words(of))
        };
        let keys = order.trim_start().get(5..)?.trim_start().get(2..)?;
        let sorted = match split_top_level(keys, b',')[..] {
            [first] => same(first, value),
            [first, second] => same(first, value) && same(second, delimiter),
            _ => false,
        };
        if !sorted {
            return None;
        }
        ""
    } else {
        order
    };
    Some(format!(
        "{}__rdb_with_delimiter({value}, {delimiter}, {distinct}), '{}'{order}",
        if distinct { "DISTINCT " } else { "" },
        crate::core::rql::aggregate::OWN_DELIMITERS
    ))
}

/// The call that makes an object of two arrays; the first argument is what a
/// NULL key is refused with.
fn object_agg(jsonb: bool, unique: bool, keys: &str, values: &str) -> String {
    let (suffix, refusal) = if jsonb { ("_b", "field name must not be null") } else { ("", "null value not allowed for object key") };
    format!("__rdb_object_agg{suffix}('{refusal}', {unique}, {keys}, {values})")
}

/// The value `v` of an object aggregate as `array_agg` collects it: as JSON,
/// which says what an array, a document or a row holds. A condition (`v IS
/// NULL`, `t LIKE 'x%'`) is collected as the boolean it is: no function takes
/// one written bare.
fn json_value(v: &str) -> String {
    use crate::core::rql::join::{find_keyword, in_a_case};
    let condition = ["IS", "LIKE", "ILIKE", "SIMILAR", "IN", "BETWEEN", "NOT"]
        .iter()
        .any(|word| find_keyword(v, word, 0).is_some_and(|at| !in_a_case(v, at)));
    if condition { v.to_string() } else { format!("to_json({v})") }
}

fn regression(name: &str, args: &[&str], tail: &str) -> Option<String> {
    let [y, x] = args[..] else { return None };
    if name == "regr_count" {
        return Some(format!("count(*){}", filtered(tail, &format!("({y}) IS NOT NULL AND ({x}) IS NOT NULL"))));
    }
    Some(format!("__rdb_regression('{name}', array_agg(({y})::float8){tail}, array_agg(({x})::float8){tail})"))
}

/// An aggregate's argument apart from its `ORDER BY`, which keeps its
/// leading space.
fn ordered(inside: &str) -> (&str, &str) {
    match crate::core::rql::join::find_keyword(inside, "ORDER", 0) {
        Some(at) => (inside[..at].trim(), &inside[at - 1..]),
        None => (inside, ""),
    }
}

/// The fractions of `ARRAY[0.25, 0.5]` or `'{0.25,0.5}'`.
fn fractions(text: &str) -> Option<Vec<String>> {
    let text = text.trim();
    if let Some(inner) = crate::core::rql::expr::array_constructor_body(text) {
        return Some(split_top_level(inner, b',').into_iter().map(|f| f.trim().to_string()).collect());
    }
    let list = text.strip_prefix("'{")?.split_once("}'")?.0;
    Some(list.split(',').map(|f| f.trim().to_string()).collect())
}

/// `rank(v) WITHIN GROUP (ORDER BY x)`: where a row holding `v` would come.
fn hypothetical(name: &str, args: &[&str], keys: &str, tail: &str) -> Option<String> {
    let keys = split_top_level(keys, b',');
    if keys.len() != args.len() || args.is_empty() {
        return None;
    }
    // What sorts before the row, and what sorts with it, key by key.
    let (mut before, mut equal) = (String::from("FALSE"), String::from("TRUE"));
    let mut plain = Vec::new();
    for (key, v) in keys.iter().zip(args) {
        let mut x = key.trim();
        let (mut descending, mut nulls_first) = (false, None);
        loop {
            let upper = x.to_ascii_uppercase();
            let ends = |w: &str| upper.len() > w.len() && upper.ends_with(w) && upper[..upper.len() - w.len()].ends_with(char::is_whitespace);
            let cut = if ends("NULLS FIRST") {
                nulls_first = Some(true);
                "NULLS FIRST".len()
            } else if ends("NULLS LAST") {
                nulls_first = Some(false);
                "NULLS LAST".len()
            } else if ends("DESC") {
                descending = true;
                4
            } else if ends("ASC") {
                3
            } else {
                break;
            };
            x = x[..x.len() - cut].trim_end();
        }
        let nulls = if nulls_first.unwrap_or(descending) { format!("({x}) IS NULL") } else { "FALSE".to_string() };
        let op = if descending { ">" } else { "<" };
        before = format!("({before} OR ({equal} AND (({x}) {op} ({v}) OR {nulls})))");
        equal = format!("({equal} AND ({x}) = ({v}))");
        plain.push(x);
    }
    let count = |what: &str, condition: &str| format!("count({what}){}", filtered(tail, condition));
    Some(match name {
        "rank" => format!("({} + 1)", count("*", &before)),
        "dense_rank" => {
            let what = if let [one] = plain[..] { format!("DISTINCT {one}") } else { format!("DISTINCT concat_ws(chr(1), {})", plain.join(", ")) };
            format!("({} + 1)", count(&what, &before))
        }
        "percent_rank" => {
            format!("CASE WHEN count(*){tail} = 0 THEN 0::float8 ELSE {}::float8 / count(*){tail} END", count("*", &before))
        }
        "cume_dist" => format!("(({} + 1)::float8 / (count(*){tail} + 1))", count("*", &format!("({before} OR {equal})"))),
        _ => return None,
    })
}

/// What may end a JSON constructor aggregate's arguments.
struct Clauses {
    keeps_nulls: bool,
    unique: bool,
    jsonb: bool,
    returning: Option<String>,
}

impl Clauses {
    fn returned(&self, call: String) -> String {
        match &self.returning {
            Some(ty) if !ty.eq_ignore_ascii_case("json") && !ty.eq_ignore_ascii_case("jsonb") => format!("({call})::{ty}"),
            _ => call,
        }
    }
}

/// The arguments apart from `NULL | ABSENT ON NULL`, `WITH UNIQUE KEYS` and
/// `RETURNING type`.
fn json_clauses(inside: &str, keeps_nulls: bool) -> (String, Clauses) {
    let t = Text::of(inside);
    let mut out = Clauses { keeps_nulls, unique: false, jsonb: false, returning: None };
    let mut end = t.tokens.len();
    // From the back: each clause takes its words away.
    if let Some(r) = (0..end).rev().find(|k| t.is(*k, "RETURNING")) {
        let ty = t.between(r + 1, end).to_string();
        out.jsonb = ty.eq_ignore_ascii_case("jsonb");
        out.returning = Some(ty);
        end = r;
    }
    loop {
        if end >= 3 && t.are(end - 2, &["ON", "NULL"]) && (t.is(end - 3, "NULL") || t.is(end - 3, "ABSENT")) {
            out.keeps_nulls = t.is(end - 3, "NULL");
            end -= 3;
            continue;
        }
        let keys = (end > 0 && t.is(end - 1, "KEYS")) as usize;
        if end >= 2 + keys && t.is(end - 1 - keys, "UNIQUE") && (t.is(end - 2 - keys, "WITH") || t.is(end - 2 - keys, "WITHOUT")) {
            out.unique = t.is(end - 2 - keys, "WITH");
            end -= 2 + keys;
            continue;
        }
        break;
    }
    (t.between(0, end).to_string(), out)
}

/// `k : v`, `k VALUE v` or `KEY k VALUE v`.
fn key_and_value(text: &str) -> Option<(String, String)> {
    let t = Text::of(text);
    let mut depth = 0;
    for k in 0..t.tokens.len() {
        match t.kind(k)? {
            Kind::Open => depth += 1,
            Kind::Close => depth -= 1,
            _ if depth == 0 && k > 0 && (t.text(k) == ":" || t.is(k, "VALUE")) => {
                let from = t.is(0, "KEY") as usize;
                return Some((t.between(from, k).to_string(), t.between(k + 1, t.tokens.len()).to_string()));
            }
            _ => {}
        }
    }
    None
}

/// `JSON_OBJECT('a': 1, 'b' VALUE 2 …)`.
fn json_constructor(t: &Text, at: usize, close: usize) -> Option<String> {
    let inside = t.sql[t.tokens[at + 1].end..t.tokens[close].start].trim();
    let (body, clauses) = json_clauses(inside, true);
    let pairs: Vec<(String, String)> = split_top_level(&body, b',').into_iter().map(key_and_value).collect::<Option<_>>()?;
    // `NULL ON NULL` is this constructor's default; the other leaves the
    // pair out.
    let of = match (clauses.keeps_nulls, clauses.jsonb) {
        (true, false) => "json_build_object",
        (true, true) => "jsonb_build_object",
        (false, false) => "__rdb_json_object",
        (false, true) => "__rdb_json_object_b",
    };
    if clauses.unique {
        return None;
    }
    let list: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}, {v}")).collect();
    Some(clauses.returned(format!("{of}({})", list.join(", "))))
}

/// What follows a path in `JSON_VALUE`, `JSON_QUERY` and a `JSON_TABLE`
/// column; each behaviour its word and, for `DEFAULT`, its expression.
pub struct Behaviour {
    returning: Option<String>,
    pub on_empty: (String, String),
    pub on_error: (String, String),
    pub wrapper: &'static str,
    pub quotes: &'static str,
}

/// The clauses from token `i` to `close`, and the token after them.
fn behaviour(t: &Text, mut i: usize, close: usize, on_error: &str) -> Option<(Behaviour, usize)> {
    let nothing = || ("NULL".to_string(), "NULL".to_string());
    let mut out =
        Behaviour { returning: None, on_empty: nothing(), on_error: nothing(), wrapper: "WITHOUT", quotes: "KEEP" };
    out.on_error.0 = on_error.to_string();
    while i < close {
        if t.is(i, "RETURNING") {
            let mut end = t.primary_end(i + 1)?;
            while ["PRECISION", "VARYING"].iter().any(|w| t.is(end, w)) {
                end += 1;
            }
            out.returning = Some(t.between(i + 1, end).to_string());
            i = end;
        } else if t.is(i, "WITHOUT") || t.is(i, "WITH") {
            let with = t.is(i, "WITH");
            i += 1;
            out.wrapper = if with { "UNCONDITIONAL" } else { "WITHOUT" };
            if t.is(i, "CONDITIONAL") || t.is(i, "UNCONDITIONAL") {
                if t.is(i, "CONDITIONAL") && with {
                    out.wrapper = "CONDITIONAL";
                }
                i += 1;
            }
            i += t.is(i, "ARRAY") as usize;
            if !t.is(i, "WRAPPER") {
                return None;
            }
            i += 1;
        } else if (t.is(i, "KEEP") || t.is(i, "OMIT")) && t.is(i + 1, "QUOTES") {
            out.quotes = if t.is(i, "OMIT") { "OMIT" } else { "KEEP" };
            i += 2;
            if t.are(i, &["ON", "SCALAR", "STRING"]) {
                i += 3;
            }
        } else {
            let mut value = "NULL".to_string();
            let word = if t.is(i, "DEFAULT") {
                let end = t.right_operand(i + 1, true)?;
                value = t.between(i + 1, end).to_string();
                i = end;
                "DEFAULT"
            } else if t.is(i, "EMPTY") {
                i += 1;
                if t.is(i, "OBJECT") {
                    i += 1;
                    "EMPTY OBJECT"
                } else {
                    i += t.is(i, "ARRAY") as usize;
                    "EMPTY ARRAY"
                }
            } else {
                let word = ["NULL", "ERROR", "TRUE", "FALSE", "UNKNOWN"].into_iter().find(|w| t.is(i, w))?;
                i += 1;
                word
            };
            if !t.is(i, "ON") {
                return None;
            }
            let slot = if t.is(i + 1, "EMPTY") {
                &mut out.on_empty
            } else if t.is(i + 1, "ERROR") {
                &mut out.on_error
            } else {
                return None;
            };
            *slot = (word.to_string(), value);
            i += 2;
        }
    }
    Some((out, i))
}

/// A column of `JSON_TABLE`.
pub enum JsonColumn {
    Ordinality { name: String },
    Read { name: String, ty: String, path: String, wanted: crate::core::rql::pg_functions::more::Wanted, behaviour: Behaviour },
}

impl JsonColumn {
    pub fn name(&self) -> &str {
        match self {
            JsonColumn::Ordinality { name } | JsonColumn::Read { name, .. } => name,
        }
    }

    pub fn ty(&self) -> &str {
        match self {
            JsonColumn::Ordinality { .. } => "int",
            JsonColumn::Read { ty, .. } => ty,
        }
    }
}

/// `COLUMNS (…) [ERROR ON ERROR]`: the columns, and whether an error in the
/// document or its path is one. `NESTED PATH` is not read.
pub fn json_table_columns(spec: &str) -> Option<(Vec<JsonColumn>, bool)> {
    use crate::core::rql::pg_functions::more::Wanted;
    let t = Text::of(spec);
    if !t.is(0, "COLUMNS") || !t.opens(1, "(") {
        return None;
    }
    let close = t.close(1)?;
    let strict = t.are(close + 1, &["ERROR", "ON", "ERROR"]);
    let mut out = Vec::new();
    for text in split_top_level(&spec[t.tokens[1].end..t.tokens[close].start], b',') {
        let c = Text::of(text);
        let name = match c.kind(0)? {
            Kind::Word if !c.is(0, "NESTED") => c.text(0).to_ascii_lowercase(),
            Kind::Name => c.text(0).trim_matches('"').replace("\"\"", "\""),
            _ => return None,
        };
        if c.are(1, &["FOR", "ORDINALITY"]) {
            out.push(JsonColumn::Ordinality { name });
            continue;
        }
        let mut i = c.primary_end(1)?;
        while ["PRECISION", "VARYING"].iter().any(|w| c.is(i, w)) {
            i += 1;
        }
        if c.are(i, &["WITHOUT", "TIME", "ZONE"]) || c.are(i, &["WITH", "TIME", "ZONE"]) {
            i += 3;
        }
        let ty = c.between(1, i).to_string();
        let mut wanted = Wanted::Value;
        if c.is(i, "EXISTS") {
            wanted = Wanted::Exists;
            i += 1;
        } else if c.are(i, &["FORMAT", "JSON"]) {
            wanted = Wanted::Query;
            i += 2;
        } else if ty.eq_ignore_ascii_case("json") || ty.eq_ignore_ascii_case("jsonb") {
            wanted = Wanted::Query;
        }
        let path = if c.is(i, "PATH") && c.kind(i + 1) == Some(Kind::String) {
            i += 2;
            let literal = c.text(i - 1);
            literal.strip_prefix('\'')?.strip_suffix('\'')?.replace("''", "'")
        } else {
            format!("$.{}", serde_json::to_string(&name).ok()?)
        };
        let (behaviour, end) = behaviour(&c, i, c.tokens.len(), if wanted == Wanted::Exists { "FALSE" } else { "NULL" })?;
        if end != c.tokens.len() {
            return None;
        }
        if wanted == Wanted::Value && (behaviour.wrapper != "WITHOUT" || behaviour.quotes != "KEEP") {
            wanted = Wanted::Query;
        }
        out.push(JsonColumn::Read { name, ty, path, wanted, behaviour });
    }
    Some((out, strict))
}

/// `JSON_VALUE(doc, path [RETURNING type] [behaviour ON EMPTY] [behaviour ON
/// ERROR])` and its two like.
fn sql_json(t: &Text, at: usize, close: usize, name: &str) -> Option<String> {
    let comma = {
        let mut depth = 0;
        (at + 2..close).find(|k| {
            match t.kind(*k) {
                Some(Kind::Open) => depth += 1,
                Some(Kind::Close) => depth -= 1,
                _ => {}
            }
            depth == 0 && t.kind(*k) == Some(Kind::Comma)
        })?
    };
    let doc = t.between(at + 2, comma);
    let i = t.right_operand(comma + 1, true)?;
    let path = t.between(comma + 1, i);
    let is_value = name == "json_value";
    let otherwise = if name == "json_exists" { "FALSE" } else { "NULL" };
    let (Behaviour { returning, on_empty, on_error, wrapper, quotes }, end) = behaviour(t, i, close, otherwise)?;
    if end != close {
        return None;
    }
    let cast = |call: String, ty: &Option<String>| match ty {
        Some(ty) => format!("CAST({call} AS {ty})"),
        None => call,
    };
    Some(match name {
        "json_exists" => format!("__rdb_json_exists({doc}, {path}, 'NULL', '{}')", on_error.0),
        _ if is_value => {
            let defaults = format!("({})::text, ({})::text", on_empty.1, on_error.1);
            let call = format!("__rdb_json_value({doc}, {path}, '{}', '{}', {defaults})", on_empty.0, on_error.0);
            // A value that is not of the type is an error as the path's
            // are, answered by `ON ERROR`.
            match &returning {
                Some(ty) if on_error.0 != "ERROR" => {
                    let quoted = ty.replace('\'', "''");
                    let otherwise = if on_error.0 == "DEFAULT" { format!("CAST({} AS {ty})", on_error.1) } else { format!("NULL::{ty}") };
                    format!("CASE WHEN {call} IS NULL OR pg_input_is_valid({call}, '{quoted}') THEN CAST({call} AS {ty}) ELSE {otherwise} END")
                }
                _ => cast(call, &returning),
            }
        }
        _ => {
            let defaults = format!("({})::jsonb, ({})::jsonb", on_empty.1, on_error.1);
            cast(
                format!("__rdb_json_query({doc}, {path}, '{}', '{}', {defaults}, '{wrapper}', '{quotes}')", on_empty.0, on_error.0),
                &returning.filter(|ty| !ty.eq_ignore_ascii_case("jsonb")),
            )
        }
    })
}

/// `ARRAY[[1, 2], [3, 4]]` and `ARRAY[ARRAY[1, 2], …]` as one array of a
/// dimension more.
fn nested_array(t: &Text, at: usize, close: usize, inside: &str) -> Option<Edit> {
    if t.text(at + 1) != "[" {
        return None;
    }
    let parts: Vec<&str> = split_top_level_brackets(inside);
    let rows: Vec<String> = parts
        .iter()
        .map(|p| {
            let p = p.trim();
            if p.starts_with('[') { Some(format!("ARRAY{p}")) } else { None }
        })
        .collect::<Option<_>>()?;
    Some((t.tokens[at].start, t.tokens[close].end, format!("__rdb_array_nested({})", rows.join(", "))))
}

/// Split at commas outside any bracket, square ones too.
fn split_top_level_brackets(text: &str) -> Vec<&str> {
    let t = Text::of(text);
    let (mut depth, mut from) = (0, 0);
    let mut out = Vec::new();
    for token in &t.tokens {
        match token.kind {
            Kind::Open => depth += 1,
            Kind::Close => depth -= 1,
            Kind::Comma if depth == 0 => {
                out.push(&text[from..token.start]);
                from = token.end;
            }
            _ => {}
        }
    }
    out.push(&text[from..]);
    out
}

/// `SELECT a, b FROM … ORDER BY k FETCH FIRST n ROWS WITH TIES`: the rows
/// whose rank by the sort keys is no more than `n`.
fn with_ties(t: &Text) -> Option<Edit> {
    let fetch = (0..t.tokens.len())
        .find(|i| t.is(*i, "FETCH") && (t.is(i + 1, "FIRST") || t.is(i + 1, "NEXT")))?;
    let counted = !(t.is(fetch + 2, "ROW") || t.is(fetch + 2, "ROWS"));
    let after = fetch + 2 + counted as usize;
    if !(t.is(after, "ROW") || t.is(after, "ROWS")) || !t.are(after + 1, &["WITH", "TIES"]) {
        return None;
    }
    let n = if counted { t.text(fetch + 2) } else { "1" };
    // The query's own clauses, at its depth.
    let mut depth = 0;
    let (mut select, mut from, mut order) = (None, None, None);
    for k in (0..fetch).rev() {
        match t.kind(k)? {
            Kind::Close => depth += 1,
            Kind::Open if depth == 0 => break,
            Kind::Open => depth -= 1,
            Kind::Word if depth == 0 => {
                if t.is(k, "ORDER") && order.is_none() {
                    order = Some(k);
                } else if t.is(k, "FROM") {
                    from = Some(k);
                } else if t.is(k, "SELECT") {
                    select = Some(k);
                    break;
                } else if ["UNION", "INTERSECT", "EXCEPT", "GROUP", "DISTINCT"].iter().any(|w| t.is(k, w)) {
                    return None;
                }
            }
            _ => {}
        }
    }
    let (select, from, order) = (select?, from?, order?);
    let mut offset = None;
    let mut keys_end = fetch;
    if let Some(o) = (order..fetch).find(|k| t.is(*k, "OFFSET")) {
        offset = Some(t.text(o + 1));
        keys_end = o;
    }
    // The items' names, which the outer query lists, and what each is.
    let list = t.between(select + 1, from);
    let mut names = Vec::new();
    let mut items = Vec::new();
    for item in split_top_level(list, b',') {
        let item = Text::of(item);
        let last = item.tokens.len().checked_sub(1)?;
        let plain = matches!(item.kind(last), Some(Kind::Word | Kind::Name)) && (last == 0 || item.is(last - 1, "AS") || item.kind(last - 1) == Some(Kind::Dot));
        if !plain {
            return None;
        }
        names.push(item.text(last).to_string());
        let expression = if last > 0 && item.is(last - 1, "AS") { item.between(0, last - 1) } else { item.sql };
        items.push(expression.trim().to_string());
    }
    // A key that is a number is the item at that place, and one that is a
    // name is the item of that name before it is a column. Inside `OVER` both
    // are read otherwise, so the item itself is written there.
    let mut keys = Vec::new();
    for key in split_top_level(t.between(order + 2, keys_end), b',') {
        let key = Text::of(key);
        let alone = key.tokens.len() == 1 || ["ASC", "DESC", "NULLS", "USING"].iter().any(|w| key.is(1, w));
        let item = match key.kind(0)? {
            _ if !alone => None,
            Kind::Word | Kind::Name => names.iter().position(|n| n.eq_ignore_ascii_case(key.text(0))),
            _ => key.text(0).parse::<usize>().ok().map(|place| place.wrapping_sub(1)),
        };
        keys.push(match item {
            Some(at) => format!("({}) {}", items.get(at)?, key.between(1, key.tokens.len())),
            None => key.sql.trim().to_string(),
        });
    }
    let keys = keys.join(", ");
    let limit = match offset {
        Some(o) => format!("__ties.place > ({o}) AND __ties.reach <= ({n}) + ({o})"),
        None => format!("__ties.reach <= ({n})"),
    };
    let place = if offset.is_some() { format!(", row_number() OVER (ORDER BY {keys}) AS place") } else { String::new() };
    Some((
        t.tokens[select].start,
        t.tokens[after + 2].end,
        format!(
            "SELECT {} FROM (SELECT {list}, rank() OVER (ORDER BY {keys}) AS reach{place}, row_number() OVER (ORDER BY {keys}) AS __at {}) AS __ties WHERE {limit} ORDER BY __ties.__at",
            names.iter().map(|n| format!("__ties.{n}")).collect::<Vec<_>>().join(", "),
            t.between(from, order),
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(sql: &str) -> String {
        rewrite(sql).unwrap_or_else(|| sql.to_string())
    }

    #[test]
    fn predicates_and_operators_take_their_operands() {
        assert_eq!(r("SELECT @ a, |/ 16 + 9 FROM t WHERE a = @ -10"), "SELECT abs(a) AS \"?column?\", sqrt((16 + 9)::float8) AS \"?column?\" FROM t WHERE a = abs(-10)");
        assert_eq!(
            r("SELECT * FROM t WHERE a + 1 BETWEEN SYMMETRIC 5 AND 2 AND b = 1"),
            "SELECT * FROM t WHERE (a + 1 BETWEEN 5 AND 2 OR a + 1 BETWEEN 2 AND 5) AND b = 1"
        );
        assert_eq!(
            r("SELECT 3 NOT BETWEEN SYMMETRIC 5 AND 2"),
            "SELECT (NOT (3 BETWEEN 5 AND 2 OR 3 BETWEEN 2 AND 5))"
        );
        assert_eq!(r("SELECT t.doc IS JSON FROM t"), "SELECT __rdb_is_json(t.doc, 'VALUE', false) FROM t");
        assert_eq!(
            r("SELECT '{}' IS NOT JSON OBJECT WITH UNIQUE KEYS AND x"),
            "SELECT (NOT __rdb_is_json('{}', 'OBJECT', true)) AND x"
        );
        assert_eq!(r("SELECT x IS NOT NFD NORMALIZED"), "SELECT (NOT is_normalized(x, 'NFD'))");
        assert_eq!(r("SELECT d -> 'a' #- '{b,1}' FROM t"), "SELECT jsonb_delete_path(d -> 'a', '{b,1}') FROM t");
        assert_eq!(r("SELECT * FROM t WHERE d::jsonb @? '$.a' OR x"), "SELECT * FROM t WHERE __rdb_path_exists(d::jsonb, '$.a') OR x");
        assert_eq!(r("SELECT d @@ '$.a > 1' FROM t"), "SELECT __rdb_path_match(d, '$.a > 1') FROM t");
        // Full text search is left to its own reader.
        for sql in [
            "SELECT 1 FROM t WHERE v @@ 'cat & dog'",
            "SELECT 1 FROM t WHERE v @@ to_tsquery('cat')",
            "SELECT 'a #- b IS JSON', \"x IS JSON\" FROM t",
            "SELECT a IS NULL, b BETWEEN 1 AND 2, jsonb_agg(x) FROM t",
        ] {
            assert_eq!(r(sql), sql);
        }
    }

    #[test]
    fn aggregates_are_written_with_the_ones_the_fold_has() {
        assert_eq!(r("SELECT median(v) FROM t"), "SELECT percentile_cont(v, 0.5 ORDER BY v) AS median FROM t");
        assert_eq!(
            r("SELECT g, corr(y, x) FILTER (WHERE y > 0) AS c FROM t GROUP BY g"),
            "SELECT g, __rdb_regression('corr', array_agg((y)::float8) FILTER (WHERE y > 0), array_agg((x)::float8) FILTER (WHERE y > 0)) AS c FROM t GROUP BY g"
        );
        assert_eq!(
            r("SELECT rank(3) WITHIN GROUP (ORDER BY v) FROM t"),
            "SELECT (count(*) FILTER (WHERE (FALSE OR (TRUE AND ((v) < (3) OR FALSE)))) + 1) AS rank FROM t"
        );
        assert_eq!(
            r("SELECT percentile_cont(ARRAY[0.25, 0.5]) WITHIN GROUP (ORDER BY v) FROM t"),
            "SELECT ARRAY[percentile_cont(0.25) WITHIN GROUP (ORDER BY v), percentile_cont(0.5) WITHIN GROUP (ORDER BY v)] AS percentile_cont FROM t"
        );
        assert_eq!(
            r("SELECT arg_max(name, score) FROM t"),
            "SELECT (array_agg(name ORDER BY score DESC) FILTER (WHERE (name) IS NOT NULL AND (score) IS NOT NULL))[-9223372036854775807] AS arg_max FROM t"
        );
        assert_eq!(
            r("SELECT string_agg(s, d || ' ' ORDER BY id) FILTER (WHERE id > 1) FROM t"),
            "SELECT string_agg(__rdb_with_delimiter(s, d || ' ', false), '__rdb\u{1}own' ORDER BY id) FILTER (WHERE id > 1) AS string_agg FROM t"
        );
        assert_eq!(
            r("SELECT string_agg(DISTINCT s, d ORDER BY s) x FROM t"),
            "SELECT string_agg(DISTINCT __rdb_with_delimiter(s, d, true), '__rdb\u{1}own') x FROM t"
        );
        for sql in [
            "SELECT string_agg(s, ', ' ORDER BY id), string_agg(s, NULL), string_agg(s, ','::text), string_agg(s, $1) FROM t",
            "SELECT string_agg(DISTINCT s, d ORDER BY d) FROM t",
            "SELECT string_agg(s, (SELECT max(d) FROM t)) FROM t",
        ] {
            assert_eq!(r(sql), sql);
        }
        // The window functions of the same names.
        let sql = "SELECT rank() OVER (ORDER BY v), percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM t";
        assert_eq!(r(sql), sql);
    }

    #[test]
    fn a_set_returning_call_in_a_select_list_is_a_row_source() {
        assert_eq!(r("SELECT n, generate_series(a, b) FROM sr ORDER BY 1, 2"), "SELECT n, __srf AS generate_series FROM sr, generate_series(a, b) AS __srf ORDER BY 1, 2");
        assert_eq!(r("SELECT generate_series(1, 3) AS g, 'x'"), "SELECT __srf AS g, 'x' FROM generate_series(1, 3) AS __srf");
        assert_eq!(
            r("SELECT generate_series(TIMESTAMPTZ '2026-01-01', TIMESTAMPTZ '2026-01-03', interval '1 day')::date"),
            "SELECT __srf::date AS generate_series FROM generate_series(TIMESTAMPTZ '2026-01-01', TIMESTAMPTZ '2026-01-03', interval '1 day') AS __srf"
        );
        // Left as they are.
        for sql in [
            "SELECT generate_series(1, 3)",
            "SELECT g FROM generate_series(1, 3) g",
            "SELECT count(*), generate_series(1, 2) FROM t",
            "SELECT a, generate_series(1, 2) FROM t GROUP BY a",
            "SELECT generate_series(1, 2), generate_series(1, 3)",
            "SELECT 1 + generate_series(1, 2)",
        ] {
            assert_eq!(r(sql), sql, "{sql}");
        }
    }

    #[test]
    fn the_rest_is_read_as_what_it_means() {
        assert_eq!(r("SELECT ARRAY[[1,2],[3,4]]"), "SELECT __rdb_array_nested(ARRAY[1,2], ARRAY[3,4])");
        assert_eq!(r("SELECT substring('foobar' from 'o.b')"), "SELECT __rdb_substring_regex('foobar', 'o.b') AS substring");
        assert_eq!(r("SELECT substring(s from 2 for 3) FROM t"), "SELECT substring(s from 2 for 3) FROM t");
        assert_eq!(r("VALUES (1, 'a'), (2, 'b')"), "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS __values(column1, column2)");
        assert_eq!(
            r("SELECT json_exists(d, '$.a') FROM t"),
            "SELECT __rdb_json_exists(d, '$.a', 'NULL', 'FALSE') AS json_exists FROM t"
        );
        assert_eq!(
            r("SELECT a FROM t ORDER BY b FETCH FIRST 2 ROWS WITH TIES"),
            "SELECT __ties.a FROM (SELECT a, rank() OVER (ORDER BY b) AS reach, row_number() OVER (ORDER BY b) AS __at FROM t) AS __ties WHERE __ties.reach <= (2) ORDER BY __ties.__at"
        );
    }
}

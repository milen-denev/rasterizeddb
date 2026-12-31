//! Common table expressions: `WITH name AS (SELECT …) <statement>`.
//!
//! Each CTE is **materialised** into a temporary table and the outer statement
//! rewritten to read from it. That composes machinery that already works —
//! `CREATE TABLE`, multi-row `INSERT`, `DROP TABLE` — instead of adding a
//! second way to produce rows, and it gives PostgreSQL's pre-12 semantics: a
//! CTE is an optimisation fence, evaluated once however many times it is
//! referenced. That is a position worth documenting rather than an accident.
//!
//! `WITH RECURSIVE` is run as PostgreSQL runs it: the non-recursive term
//! once, then the recursive term again and again over the rows the last
//! iteration added (a working table), until an iteration adds none
//! ([`materialize_recursive`]). A definition is recursive only when the
//! clause says `RECURSIVE` and its body names itself; run as a plain CTE it
//! would compute the base case and return a shorter answer with no error.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;
use crate::core::rql::lock_set::{Tok, is_kw, past_parens, tokens_spanned};
use crate::core::rql::row_pieces::HeldRows;

/// The columns of a relation that exists only while one statement is
/// described: a CTE or a derived table, resolved from its own query.
pub(crate) type ScratchFields = smallvec::SmallVec<[SchemaField; 20]>;

/// One `name AS ( body )` definition.
#[derive(Debug)]
pub struct CteDef {
    pub name: String,
    pub body: String,
    /// `name (a, b) AS (…)`: the names its columns take, in order.
    pub columns: Option<Vec<String>>,
    /// Written under `WITH RECURSIVE`: the body may name the definition
    /// itself.
    pub recursive: bool,
}

impl CteDef {
    /// The definition's name and its column list, as a `WITH` clause has them
    /// before `AS`.
    pub(crate) fn head(&self) -> String {
        match &self.columns {
            Some(columns) => {
                format!("{} ({})", written_name(&self.name), columns.iter().map(|c| written_name(c)).collect::<Vec<_>>().join(", "))
            }
            None => written_name(&self.name),
        }
    }
}

/// `name`, which is that name exactly ([`split_with`] reads one so), as it is
/// written to be read as it again: in quotes when a bare word would be folded,
/// cut, or taken for a keyword.
pub(crate) fn written_name(name: &str) -> String {
    let plain = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !name.eq_ignore_ascii_case("RECURSIVE")
        && !crate::core::sql_scan::RESERVED_WORDS.iter().chain(ENDS_ITEM).any(|w| w.eq_ignore_ascii_case(name));
    if plain { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

/// What a fresh name made from `name` begins with: a bare word, whatever
/// `name` holds.
fn bare_stem(name: &str) -> String {
    let stem: String =
        name.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').map(|c| c.to_ascii_lowercase()).collect();
    if stem.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') { stem } else { format!("q{stem}") }
}

/// A statement whose CTEs have been materialised.
#[derive(Debug)]
pub struct Materialized {
    /// The statement with every CTE reference pointing at its temporary table.
    pub rewritten: String,
    /// Tables to drop once the statement is done, however it ends.
    pub temps: Vec<String>,
}

/// True when `sql` starts with the `WITH` keyword as a whole word.
fn starts_with_with(sql: &str) -> bool {
    let t = sql.trim_start();
    t.len() >= 4
        && t.as_bytes()[..4].eq_ignore_ascii_case(b"WITH")
        && t[4..]
            .chars()
            .next()
            .is_some_and(|c| c.is_whitespace() || c == '(')
}

/// Index just past the parenthesis matching the one at `open`, ignoring
/// parentheses inside string literals.
fn matching_paren(s: &str, open: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut i = open;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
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
        i += 1;
    }
    None
}

/// The first word of `text`, past parentheses and comments.
fn opening_word(text: &str) -> &str {
    let mut text = crate::core::sql_scan::after_leading_comments(text);
    while let Some(inner) = text.strip_prefix('(') {
        text = crate::core::sql_scan::after_leading_comments(inner);
    }
    let end = text
        .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
        .unwrap_or(text.len());
    &text[..end]
}

/// PostgreSQL's 42601 for a part of a `WITH`, or the statement after it,
/// that is neither a query nor a change of rows. Both are run as statements,
/// so any other would run too.
fn refuse_other_statements(text: &str) -> Result<(), String> {
    const ALLOWED: [&str; 8] = ["SELECT", "VALUES", "TABLE", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE"];
    let word = opening_word(text);
    if ALLOWED.iter().any(|w| word.eq_ignore_ascii_case(w)) {
        return Ok(());
    }
    if word.is_empty() {
        let next = text.trim_start_matches(|c: char| c == '(' || c.is_whitespace()).chars().next();
        return Err(match next {
            Some(c) => format!("syntax error at or near \"{c}\""),
            None => "syntax error at end of input".to_string(),
        });
    }
    Err(format!("syntax error at or near \"{word}\""))
}

/// The bodies of the `WITH` at `toks[at]`, each by its first token, and the
/// token after them all; `None` for a `WITH` that defines nothing
/// (`WITH (fillfactor = 70)`).
pub(crate) fn bodies_of(toks: &[Tok<'_>], at: usize) -> Option<(Vec<usize>, usize)> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let open = |i: usize| toks.get(i) == Some(&Tok::Punct('('));
    let mut i = at + 1;
    if kw(i, "RECURSIVE") && matches!(toks.get(i + 1), Some(Tok::Word { .. })) && !kw(i + 1, "AS") {
        i += 1;
    }
    let mut bodies = Vec::new();
    loop {
        if !matches!(toks.get(i), Some(Tok::Word { .. })) {
            return None;
        }
        i += 1;
        if open(i) {
            i = past_parens(toks, i);
        }
        if !kw(i, "AS") {
            return None;
        }
        i += 1;
        i += usize::from(kw(i, "NOT"));
        i += usize::from(kw(i, "MATERIALIZED"));
        if !open(i) {
            return None;
        }
        bodies.push(i + 1);
        i = past_parens(toks, i);
        // `SEARCH … SET a`, `CYCLE … USING b`: more definitions may follow.
        for (clause, last) in [("SEARCH", "SET"), ("CYCLE", "USING")] {
            if kw(i, clause) {
                while i < toks.len() && !kw(i, last) {
                    i += 1;
                }
                i = (i + 2).min(toks.len());
            }
        }
        if toks.get(i) != Some(&Tok::Punct(',')) {
            return Some((bodies, i));
        }
        i += 1;
    }
}

/// Whether the statement at `toks[at]` changes rows, itself: past its
/// parentheses and its own `WITH`.
fn changes_rows(toks: &[Tok<'_>], mut at: usize) -> bool {
    loop {
        match toks.get(at) {
            Some(Tok::Punct('(')) => at += 1,
            Some(t) if is_kw(t, "WITH") => match bodies_of(toks, at) {
                Some((_, rest)) => at = rest,
                None => return false,
            },
            t => return t.is_some_and(|t| ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| is_kw(t, w))),
        }
    }
}

/// Whether a `WITH` of `sql` that `asked` for, given the token it stands at
/// and whether a query is around it, has a definition that changes rows.
fn finds_a_write(sql: &str, asked: impl Fn(&[Tok<'_>], usize, bool) -> bool) -> bool {
    let toks = tokens_spanned(sql).0;
    // For each open parenthesis, whether it stands in a query, and not only
    // around one: `(WITH …)`, `COPY (WITH …)`, `CREATE TABLE t AS (WITH …)`.
    let mut within: Vec<bool> = Vec::new();
    let mut in_query = false;
    for (i, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Punct('(') => within.push(in_query),
            Tok::Punct(')') => {
                within.pop();
            }
            t if is_kw(t, "WITH") => {
                if asked(&toks, i, within.last().copied().unwrap_or(false))
                    && let Some((bodies, _)) = bodies_of(&toks, i)
                {
                    if bodies.into_iter().any(|body| changes_rows(&toks, body)) {
                        return true;
                    }
                }
                // (A storage option's `WITH (…)` is none.)
                in_query |= toks.get(i + 1) != Some(&Tok::Punct('('));
            }
            t => {
                const OF_A_QUERY: &[&str] =
                    &["SELECT", "FROM", "VALUES", "UPDATE", "DELETE", "MERGE", "USING", "CHECK", "WHEN", "CALL", "EXECUTE", "SET", "DEFAULT"];
                in_query |= OF_A_QUERY.iter().any(|w| is_kw(t, w));
            }
        }
    }
    false
}

/// Whether `sql` has a `WITH` that changes rows anywhere but at its top level,
/// which PostgreSQL refuses: run where it stands, a derived table's changed
/// them as the query was read.
pub(crate) fn writes_below_the_top(sql: &str) -> bool {
    let opens = |at: usize| crate::core::sql_scan::starts_with_keyword(sql[at + 1..].trim_start(), "WITH");
    memchr::memchr_iter(b'(', sql.as_bytes()).any(opens)
        && finds_a_write(sql, |toks, at, in_query| in_query && at > 0 && toks[at - 1] == Tok::Punct('('))
}

/// Whether `sql` has a `WITH` that changes rows at all.
pub(crate) fn writes_in_a_with(sql: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(sql, b"with") && finds_a_write(sql, |_, _, _| true)
}

/// PostgreSQL's words for [`writes_below_the_top`].
pub(crate) const WITH_BELOW_THE_TOP: &str = "WITH clause containing a data-modifying statement must be at the top level";

/// Splits `WITH a AS (…), b AS (…) <rest>` into its definitions and the rest.
///
/// `Ok(None)` when the statement has no `WITH` at all. `Err` when it has one
/// this cannot honour — including `WITH RECURSIVE`, which is refused rather
/// than approximated.
///
/// A name is given as PostgreSQL has it: a quoted one as written, a bare one
/// in lower case, so that `"Abc"` and `abc` are two. [`CteDef::head`] writes
/// it back.
pub fn split_with(sql: &str) -> Result<Option<(Vec<CteDef>, String)>, String> {
    if !starts_with_with(sql) {
        return Ok(None);
    }
    let trimmed = sql.trim_start();
    let after_with = trimmed[4..].trim_start();

    // `WITH RECURSIVE` applies to every definition of the clause; which of
    // them actually recurse is decided by whether a body names itself.
    let recursive = after_with.len() >= 9
        && after_with.as_bytes()[..9].eq_ignore_ascii_case(b"RECURSIVE")
        && after_with[9..].chars().next().is_some_and(|c| c.is_whitespace());
    let after_with = if recursive { after_with[9..].trim_start() } else { after_with };

    let mut rest = after_with;
    let mut defs: Vec<CteDef> = Vec::new();

    loop {
        // `name [(cols)] AS ( body )`
        let read = if rest.starts_with('"') {
            crate::core::sql_scan::leading_identifier(rest)
        } else {
            rest.find(|c: char| c.is_whitespace() || c == '(').map(|end| (rest[..end].to_ascii_lowercase(), end))
        };
        let (name, name_end) =
            read.filter(|(name, _)| !name.is_empty()).ok_or_else(|| "a WITH clause names no query".to_string())?;
        // Without quotes a name is one plain word.
        if let Some(wrong) = rest[..name_end].chars().find(|c| !(c.is_alphanumeric() || matches!(c, '_' | '$')))
            && !rest.starts_with('"')
        {
            return Err(format!("syntax error at or near \"{wrong}\""));
        }
        let mut after_name = rest[name_end..].trim_start();
        let mut columns = None;
        if after_name.starts_with('(') {
            let open = after_name.as_ptr() as usize - rest.as_ptr() as usize;
            let close = matching_paren(rest, open).ok_or_else(|| format!("unterminated column list for '{}'", name))?;
            let inside = rest[open + 1..close].trim();
            let list: Vec<String> = crate::core::sql_scan::split_top_level(inside, b',')
                .into_iter()
                .map(|c| {
                    let c = c.trim();
                    match c.strip_prefix('"').and_then(|c| c.strip_suffix('"')) {
                        Some(quoted) => quoted.replace("\"\"", "\""),
                        None => c.to_ascii_lowercase(),
                    }
                })
                .collect();
            // (A last one left out is not among them.)
            let readable = |c: &String| !c.is_empty() && c.chars().all(|ch| ch.is_alphanumeric() || ch == '_' || ch == '$');
            if list.is_empty() || inside.ends_with(',') || !list.iter().all(readable) {
                return Err(format!("syntax error in the column list of the WITH clause '{}'", name));
            }
            columns = Some(list);
            after_name = rest[close + 1..].trim_start();
        }
        if after_name.len() < 2 || !after_name.as_bytes()[..2].eq_ignore_ascii_case(b"AS") {
            return Err(format!("expected AS after the WITH name '{}'", name));
        }
        let mut after_as = after_name[2..].trim_start();
        // `AS [NOT] MATERIALIZED`, which says how to run it and not what it
        // gives: dropped, as `sql_scan::statement_shorthands` does.
        let hint = if crate::core::sql_scan::starts_with_keyword(after_as, "NOT") { after_as[3..].trim_start() } else { after_as };
        if crate::core::sql_scan::starts_with_keyword(hint, "MATERIALIZED") {
            after_as = hint["MATERIALIZED".len()..].trim_start();
        }
        if !after_as.starts_with('(') {
            return Err(format!("expected ( after AS in the WITH clause '{}'", name));
        }
        let open = after_as.as_ptr() as usize - rest.as_ptr() as usize;
        let close = matching_paren(rest, open)
            .ok_or_else(|| format!("unterminated WITH body for '{}'", name))?;
        // A body of parenthesised branches, as the top level reads one
        // (`sql_scan::plain_branch_parentheses`): it was "cannot parse".
        let body = crate::core::sql_scan::plain_branch_parentheses(rest[open + 1..close].trim()).into_owned();
        if body.is_empty() {
            return Err(format!("the WITH clause '{}' has an empty body", name));
        }
        refuse_other_statements(&body)?;
        // `WITH m(o, n) AS (VALUES ('x', 'y'))`: the SELECT it means, its
        // columns `column1`… until the column list renames them. Every
        // reader of a body takes a query; a bare `VALUES` was run as a
        // statement ("cannot parse 'values (…)'"). A recursive body starts
        // with its anchor and is not one (`recursive_split` reads that).
        values_of_one_length(&body)?;
        let body = values_as_select(&body).unwrap_or(body);
        defs.push(CteDef { name, body, columns, recursive });

        let after_body = rest[close + 1..].trim_start();
        // PostgreSQL 14's `SEARCH` and `CYCLE` clauses: refused, as running
        // the CTE without them would loop or order differently.
        let next_word = after_body.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
        if next_word.eq_ignore_ascii_case("SEARCH") || next_word.eq_ignore_ascii_case("CYCLE") {
            return Err(format!("the {} clause of a recursive WITH query is not supported yet", next_word.to_ascii_uppercase()));
        }
        if let Some(next) = after_body.strip_prefix(',') {
            rest = next.trim_start();
            continue;
        }
        // A `CREATE TABLE … AS` whose own `WITH` was moved to the front
        // (`hoist_insert_with`) stands here too. Nothing at all is reported
        // by who runs the statement.
        if !after_body.trim().is_empty() && crate::core::rql::ctas::parse(after_body).is_none() {
            refuse_other_statements(after_body)?;
        }
        return Ok(Some((defs, after_body.to_string())));
    }
}

/// The output name of one select-list item, following PostgreSQL: an explicit
/// alias wins, otherwise a column keeps its own name.
///
/// `None` when the item has no name this can determine — refused rather than
/// invented, since the outer query refers to these by name.
pub(crate) fn item_label(item: &str) -> Option<String> {
    let item = item.trim();
    if item.is_empty() {
        return None;
    }
    match split_alias(item) {
        (_, Some(alias)) => Some(alias.to_string()),
        // An alias written without `AS`, as PostgreSQL takes it:
        // `ROW_NUMBER() OVER (…) rn`, `count(*) n`. Refused before ("has a
        // column this cannot name") though it is named.
        (expression, None) if implicit_alias(expression).is_some() => implicit_alias(expression).map(str::to_string),
        // Otherwise the name PostgreSQL gives the item: a cast's type
        // (`'x'::text` is `text`), a call's function (`upper`). Only an
        // item it names `?column?` is left unnamed: refused, and the client
        // told to alias it. These were all refused, so `WITH c AS (SELECT
        // 'x'::text) SELECT * FROM c` failed where PostgreSQL answers.
        (expression, None) => bare_column(expression).or_else(|| {
            // A star names no single column; `select_labels` expands it.
            let star = expression.trim() == "*" || expression.trim().ends_with(".*");
            let name = crate::core::rql::join::pg_column_name(expression);
            (!star && name != "?column?").then_some(name)
        }),
    }
}

/// [`item_label`] as the relation holding the item's column calls it: in
/// lowercase, unless the name is one in quotes.
pub(crate) fn stored_label(item: &str) -> Option<String> {
    let name = item_label(item)?;
    let quoted = item.trim_end().ends_with('"') || item.contains(&format!("\"{name}\""));
    Some(if quoted { name } else { name.to_ascii_lowercase() })
}

/// The alias of an item written `expression name`, without `AS`: a last word
/// that is a plain or quoted identifier, after a `)`, a `]`, a closing quote or
/// a word, and not a keyword an expression can end with (`END`, `NULL`, `TRUE`,
/// a unit, `ZONE`). `None` for anything else.
fn implicit_alias(expression: &str) -> Option<&str> {
    let t = expression.trim_end();
    if crate::core::rql::lexer_query::ends_in_two_word_type(t) {
        return None;
    }
    // A name in quotes may hold a space: it starts at its own quote.
    let start = match t.strip_suffix('"') {
        Some(quoted) => quoted.rfind('"')?,
        None => t.rfind(|c: char| c.is_whitespace() || matches!(c, ')' | ']')).map(|at| at + t[at..].chars().next().map_or(1, char::len_utf8))?,
    };
    let (head, last) = t.split_at(start);
    if last.is_empty() || head.trim().is_empty() {
        return None;
    }
    let quoted = last.len() >= 2 && last.starts_with('"') && last.ends_with('"') && !last[1..last.len() - 1].contains('"');
    let plain = last.chars().next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && last.chars().all(|c| c.is_alphanumeric() || c == '_');
    if !(quoted || plain) {
        return None;
    }
    if plain {
        const ENDINGS: &[&str] = &[
            "END", "NULL", "TRUE", "FALSE", "UNKNOWN", "ASC", "DESC", "ZONE", "YEAR", "MONTH", "DAY", "HOUR",
            "MINUTE", "SECOND", "AND", "OR", "NOT", "IS", "THEN", "ELSE", "WHEN", "DISTINCT", "ALL",
        ];
        if ENDINGS.iter().any(|k| last.eq_ignore_ascii_case(k)) {
            return None;
        }
    }
    // What comes before has to end an expression: a `)`, a closing quote or
    // a word, never an operator (`a - b` is not `a -` aliased `b`).
    let before = head.trim_end();
    let ends_expression = before.ends_with([')', ']'])
        || before.ends_with('\'')
        || before.ends_with('"')
        || before.chars().next_back().is_some_and(|c| c.is_alphanumeric() || c == '_');
    if !ends_expression {
        return None;
    }
    // A word before it must not be an operator keyword (`x IS NULL` is not
    // `x IS` aliased `NULL`, caught above; `a AND b` is not aliased).
    let prev_word = before.rsplit(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("");
    const OPERATOR_WORDS: &[&str] = &["AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE", "BETWEEN", "THEN", "ELSE", "WHEN", "CASE", "AT", "COLLATE", "SIMILAR", "TO", "ESCAPE", "DISTINCT", "SELECT"];
    // `at` and `escape` are no reserved words, and columns are called so
    // (`SELECT at a FROM orders`): alone before the name there is no operand
    // for the operator, and it is the column.
    if before.eq_ignore_ascii_case("AT") || before.eq_ignore_ascii_case("ESCAPE") {
        return Some(last.trim_matches('"'));
    }
    if OPERATOR_WORDS.iter().any(|k| prev_word.eq_ignore_ascii_case(k)) {
        return None;
    }
    Some(last.trim_matches('"'))
}

/// A select list past a leading `DISTINCT`, `DISTINCT ON (…)` or `ALL`,
/// which belong to the statement and not to its first item: `SELECT DISTINCT
/// a` names its column `a`, as PostgreSQL does. Read as part of the item, the
/// first column was `DISTINCT a`, which names nothing, and a derived table or
/// a `WITH` over it was refused as having "a column this cannot name".
pub(crate) fn without_set_quantifier(list: &str) -> &str {
    let trimmed = list.trim_start();
    let word = |w: &str| {
        trimmed.len() > w.len()
            && trimmed.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes())
            && !trimmed.as_bytes()[w.len()].is_ascii_alphanumeric()
            && trimmed.as_bytes()[w.len()] != b'_'
    };
    if word("ALL") {
        return &trimmed[3..];
    }
    if !word("DISTINCT") {
        return list;
    }
    let rest = trimmed["DISTINCT".len()..].trim_start();
    let on = rest.len() > 2
        && rest.as_bytes()[..2].eq_ignore_ascii_case(b"ON")
        && rest[2..].trim_start().starts_with('(');
    if on {
        let open = rest.len() - rest[2..].trim_start().len();
        if let Some(close) = crate::core::rql::expr::matching_paren(rest, open) {
            return &rest[close + 1..];
        }
    }
    rest
}

/// One select-list item as its expression and its ` AS name` alias, if it has
/// one at the top level.
fn split_alias(item: &str) -> (&str, Option<&str>) {
    let upper = item.as_bytes().to_ascii_uppercase();
    let mut depth = 0usize;
    let mut i = 0usize;
    while i + 4 <= upper.len() {
        // Nothing in quotes is an alias or a parenthesis: a value that is a
        // query's text (`pg_get_viewdef(oid)`, put in as a CASE over the
        // views' texts) named its column after an ` AS ` inside it, and the
        // relation built from it was "syntax error in CREATE TABLE".
        if matches!(upper[i], b'\'' | b'"') {
            i = crate::core::sql_scan::quoted_end(&upper, i, upper[i]).max(i + 1);
            continue;
        }
        match upper[i] {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0 && upper[i..].starts_with(b" AS ") {
            let name = item[i + 4..].trim().trim_matches('"');
            if !name.is_empty() {
                return (&item[..i], Some(name));
            }
        }
        i += 1;
    }
    (item, None)
}

/// The column an expression names when it is nothing but a bare or qualified
/// column reference: `d.id` is `id`.
fn bare_column(expression: &str) -> Option<String> {
    let bare = expression.trim().trim_matches('"');
    if bare.contains('(') || bare.contains(' ') || bare == "*" {
        return None;
    }
    let last = crate::core::rql::lexer_query::column_name(expression);
    if last.is_empty() || !last.chars().all(|c| c.is_alphanumeric() || c == '_') {
        return None;
    }
    Some(last.to_string())
}

/// The select-list text of a `SELECT … FROM …`, for naming the columns.
pub(crate) fn select_list_of(body: &str) -> Option<&str> {
    let upper = body.to_ascii_uppercase();
    if !upper.trim_start().starts_with("SELECT") {
        return None;
    }
    let start = upper.find("SELECT")? + "SELECT".len();
    // Whole-word, not the literal `" FROM "`: a CTE body written across lines
    // puts `FROM` at the start of one, preceded by a newline rather than a
    // space, and the literal search then found no `FROM` at all — so the body
    // was reported as "must be a SELECT" when it plainly was one. Every ORM
    // and every Rust raw-string query formats across lines. `find_keyword`
    // already respects quoting and nesting, which is what this used to
    // hand-roll.
    // The list is the first branch's: a `FROM` after a set operator belongs
    // to a later branch. `SELECT 7 AS id UNION ALL SELECT id FROM t` read its
    // list as `7 AS id UNION ALL SELECT id`, and the relation built from it
    // was "syntax error at or near \"ALL\"".
    let set_operator = ["UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|keyword| crate::core::rql::join::find_keyword(body, keyword, start))
        .min();
    if let Some(at) = crate::core::rql::join::find_keyword(body, "FROM", start).filter(|at| set_operator.is_none_or(|op| *at < op)) {
        return Some(&body[start..at]);
    }
    // A `SELECT` with no `FROM` is one row of its items. It was reported as
    // "must be a SELECT", so any FROM-less body that `constant_body` cannot
    // read as bare literals was refused: `SELECT 'x'::text AS d`,
    // `SELECT 1::int AS n`, `SELECT now()::date AS d`. Its list ends at the
    // first clause that can follow it, or at the end of the body.
    let end = [
        "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION",
        "INTERSECT", "EXCEPT", "FOR", "INTO",
    ]
    .iter()
    .filter_map(|keyword| crate::core::rql::join::find_keyword(body, keyword, start))
    .min()
    .unwrap_or_else(|| body.trim_end().trim_end_matches(';').trim_end().len());
    (end > start).then(|| &body[start..end])
}

/// The constant literals a `RETURNING` clause lists, when every item is one.
///
/// `RETURNING 1` publishes one row of that constant per row written — the count
/// is the meaning, and no column of the table is involved. Resolving `1` against
/// the schema fails, so the clause is dropped and the constants are rebuilt
/// from the statement's row count instead.
fn returning_constants(body: &str) -> Option<Vec<String>> {
    let (_, tail) = crate::core::rql::lexer_ir::returning_split(body)?;
    let items = crate::core::rql::lexer_ct::split_definitions(tail);
    if items.is_empty() {
        return None;
    }
    let mut literals = Vec::with_capacity(items.len());
    for item in &items {
        let item = item.trim();
        let is_literal = item.starts_with('\'')
            || item
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit() || c == '-')
            || item.eq_ignore_ascii_case("NULL");
        if !is_literal {
            return None;
        }
        literals.push(item.to_string());
    }
    Some(literals)
}

/// One column of a body made of named constants; see [`constant_body`].
pub(crate) struct ConstantColumn {
    pub label: String,
    pub db_type: DbType,
    /// What the materialised relation declares the column as.
    pub sql_type: String,
    /// The literal as written.
    pub value: String,
}

/// A body with no `FROM` whose items are all named literals —
/// `SELECT 50 AS a, 'x' AS b` — as its columns and their one row of values.
/// `None` for anything else, which then runs as a query.
///
/// Such a body names no relation, so the query path cannot run it and
/// refused it as "cannot parse subquery". It is one row of constants, which
/// is exactly what a `VALUES` tuple is. Each type is the one PostgreSQL gives
/// the literal: an integer that fits is `int4`, then `int8`, then `numeric`,
/// a decimal is `numeric`, and a string is `text`. Shared with the describe
/// path, so the client is told the types the relation is built with.
pub(crate) fn constant_body(body: &str) -> Option<Vec<ConstantColumn>> {
    let trimmed = body.trim().trim_end_matches(';').trim_end();
    if trimmed.len() < "SELECT".len() || !trimmed[.."SELECT".len()].eq_ignore_ascii_case("SELECT") {
        return None;
    }
    let list = &trimmed["SELECT".len()..];
    if !list.starts_with(char::is_whitespace) {
        return None;
    }
    for keyword in ["FROM", "WHERE", "UNION", "GROUP", "ORDER", "LIMIT", "OFFSET"] {
        if crate::core::rql::join::find_keyword(list, keyword, 0).is_some() {
            return None;
        }
    }
    let mut columns = Vec::new();
    for item in crate::core::rql::lexer_ct::split_definitions(list) {
        let (expression, alias) = split_alias(item.trim());
        let label = alias?.to_string();
        let value = expression.trim();
        let (db_type, sql_type) = if value.eq_ignore_ascii_case("NULL") {
            (DbType::STRING, "TEXT".to_string())
        } else if value.eq_ignore_ascii_case("TRUE") || value.eq_ignore_ascii_case("FALSE") {
            (DbType::BOOL, "BOOLEAN".to_string())
        } else if value.len() >= 2
            && value.starts_with('\'')
            && value.ends_with('\'')
            && !value[1..value.len() - 1].replace("''", "").contains('\'')
        {
            (DbType::STRING, "TEXT".to_string())
        } else if let Ok(n) = value.parse::<i64>() {
            if i32::try_from(n).is_ok() {
                (DbType::I32, "INTEGER".to_string())
            } else {
                (DbType::I64, "BIGINT".to_string())
            }
        } else if value.parse::<f64>().is_ok()
            && value.chars().all(|c| c.is_ascii_digit() || matches!(c, '-' | '+' | '.'))
        {
            // A numeric literal keeps the places it was written with, as
            // PostgreSQL's does: `1.5` prints as 1.5, not at the engine's nine.
            let places = value.split_once('.').map_or(0, |(_, places)| places.len());
            if places > crate::core::rql::type_modifier::MAX_DECIMAL_SCALE as usize {
                return None;
            }
            (DbType::DECIMAL, format!("NUMERIC(38,{})", places))
        } else {
            return None;
        };
        columns.push(ConstantColumn {
            label,
            db_type,
            sql_type,
            value: value.to_string(),
        });
    }
    if columns.is_empty() {
        return None;
    }
    Some(columns)
}

/// What PostgreSQL calls a column with no name of its own, which a relation
/// here numbers (`rql::item_names`).
pub(crate) fn unnumbered(name: &str) -> &str {
    const UNNAMED: &str = "?column?";
    match name.strip_prefix(UNNAMED) {
        Some(n) if n.bytes().all(|b| b.is_ascii_digit()) => UNNAMED,
        _ => name,
    }
}

/// The output names of a `SELECT` that is about to be materialised.
///
/// Each item's own name, as PostgreSQL gives it. A list holding a `*` has
/// no name per item, so its names are taken from the query's description,
/// which expands the star the way the outer statement's describe will:
/// `WITH x AS (SELECT * FROM t)` was refused as "a column this cannot name".
async fn select_labels(query: &str, database: &Arc<Database>) -> Option<Vec<String>> {
    let list = without_set_quantifier(select_list_of(query)?);
    let items = crate::core::rql::lexer_ct::split_definitions(list);
    if let Some(labels) = items
        .iter()
        .map(|item| item_label(item))
        .collect::<Option<Vec<String>>>()
    {
        return Some(labels);
    }
    let starred = items.iter().any(|item| {
        let item = item.trim();
        item == "*" || item.ends_with(".*")
    });
    // An item that names nothing is `?column?`, as PostgreSQL calls it; a
    // relation holds a name once, so a second one is numbered.
    if !starred {
        let mut unnamed = 0;
        return Some(
            items
                .iter()
                .map(|item| {
                    item_label(item).unwrap_or_else(|| {
                        unnamed += 1;
                        if unnamed == 1 { "?column?".to_string() } else { format!("?column?{unnamed}") }
                    })
                })
                .collect(),
        );
    }
    match Box::pin(crate::pgwire::describe_query(database, query)).await {
        Ok(Some((fields, true))) if !fields.is_empty() => {
            Some(fields.into_iter().map(|(name, _)| name).collect())
        }
        _ => None,
    }
}

/// The column names a data-modifying CTE exposes, taken from its `RETURNING`
/// clause.
///
/// `WITH x AS (INSERT … RETURNING id)` publishes `id` to the statement that
/// follows, exactly as a SELECT publishes its select list.
fn returning_labels(body: &str, database: &Database) -> Option<Vec<String>> {
    // (A joined write's `*` is its source's columns too.)
    let described = crate::core::rql::executor::returning_as_described(body, database);
    let body: &str = &described;
    let (_, tail) = crate::core::rql::lexer_ir::returning_split(body)?;
    let mut labels = Vec::new();
    for item in crate::core::rql::lexer_ct::split_definitions(tail) {
        let item = item.trim();
        // `RETURNING *` (or `t.*`): the target's columns, in their order,
        // as the rows come back. It had no label to read, so a CTE
        // returning `*` was refused as having no RETURNING clause.
        if item == "*" || item.ends_with(".*") {
            let table = dml_target(body)?;
            let view = database.schema_view(&table)?;
            labels.extend(
                view.schema()
                    .fields
                    .iter()
                    .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                    .map(|f| f.name.clone()),
            );
            continue;
        }
        labels.push(item_label(item)?);
    }
    (!labels.is_empty()).then_some(labels)
}

/// The table an `INSERT INTO t`, `UPDATE [ONLY] t` or `DELETE FROM [ONLY] t`
/// writes, as stored: a quoted name as written, a bare one lowercased, its
/// schema qualifier dropped.
fn dml_target(body: &str) -> Option<String> {
    let mut words = body.split_whitespace();
    let verb = words.next()?.to_ascii_uppercase();
    let mut next = words.next()?;
    if verb == "INSERT" || verb == "DELETE" {
        if !next.eq_ignore_ascii_case(if verb == "INSERT" { "INTO" } else { "FROM" }) {
            return None;
        }
        next = words.next()?;
    } else if verb != "UPDATE" {
        return None;
    }
    if next.eq_ignore_ascii_case("ONLY") {
        next = words.next()?;
    }
    let name = next.split('(').next()?;
    let last = crate::core::sql_scan::last_name_segment(name);
    Some(match last.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.to_string(),
        None => last.to_ascii_lowercase(),
    })
}

/// The SQL type name that reads back as `db_type`, for the temporary table.
///
/// Every type is named as itself. A narrower integer or a `REAL` used to be
/// widened, so the relation advertised `int4` or `float8` where the inner
/// query's description said `int2` or `float4`, and a `REAL` of 0.1 read back
/// as 0.10000000149011612.
fn sql_type_of(db_type: &DbType) -> Option<&'static str> {
    Some(match db_type {
        DbType::I8 => "TINYINT",
        DbType::I16 => "SMALLINT",
        DbType::I32 => "INTEGER",
        DbType::I64 => "BIGINT",
        DbType::U8 => "UTINYINT",
        DbType::U16 => "USMALLINT",
        DbType::U32 => "UINT",
        // Their own widths: as `BIGINT` a `UBIGINT` above `i64::MAX` read
        // back negative, a 16-byte integer was cut to eight, and the column
        // advertised `int8` where the base table's said `numeric`.
        DbType::U64 => "UBIGINT",
        DbType::I128 => "HUGEINT",
        DbType::U128 => "UHUGEINT",
        DbType::F32 => "REAL",
        DbType::F64 => "DOUBLE",
        DbType::DECIMAL => "NUMERIC",
        DbType::BOOL => "BOOLEAN",
        DbType::UUID => "UUID",
        // `TIMESTAMP` alone declares a `timestamp` (without time zone),
        // whose literals drop their zone; a `DATETIME` cell is a
        // `timestamptz`.
        DbType::DATETIME => "TIMESTAMPTZ",
        DbType::TIMESTAMP => "TIMESTAMP",
        DbType::STRING => "TEXT",
        // A `json` value goes in as `json`, its text kept as written.
        DbType::JSONTEXT => "JSON",
        // A legacy `CHAR` goes into the temporary relation as the text it
        // holds. `CHAR` is `character(1)` now, which an older value of two
        // characters does not fit.
        DbType::CHAR => "TEXT",
        // The types stored in PostgreSQL's own layout. Without them a CTE
        // over a date, a time, an interval, a MAC address or any geometry was
        // refused as "a type that cannot be materialised".
        DbType::DATE => "DATE",
        DbType::TIME => "TIME",
        DbType::TIMETZ => "TIMETZ",
        DbType::INTERVAL => "INTERVAL",
        DbType::MACADDR => "MACADDR",
        DbType::MACADDR8 => "MACADDR8",
        // `BIT` alone is one bit in a cast.
        DbType::BIT => "\"bit\"",
        DbType::VARBIT => "VARBIT",
        DbType::POINT => "POINT",
        DbType::LINE => "LINE",
        DbType::LSEG => "LSEG",
        DbType::BOX => "BOX",
        DbType::PATH => "PATH",
        DbType::VECTOR => "VECTOR",
        DbType::HALFVEC => "HALFVEC",
        DbType::SPARSEVEC => "SPARSEVEC",
        DbType::TSVECTOR => "TSVECTOR",
        DbType::RECORD => crate::core::rql::records::TYPE_NAME,
        DbType::POLYGON => "POLYGON",
        DbType::CIRCLE => "CIRCLE",
        DbType::INT4RANGE => "INT4RANGE",
        DbType::INT8RANGE => "INT8RANGE",
        DbType::NUMRANGE => "NUMRANGE",
        DbType::TSRANGE => "TSRANGE",
        DbType::TSTZRANGE => "TSTZRANGE",
        DbType::DATERANGE => "DATERANGE",
        // Every remaining stored type, named as `parse_column_type` accepts it.
        // A materialised subquery has to be able to hold whatever a select list
        // can produce: a `SELECT COUNT(*) FROM (SELECT …) AS sub_query` — which
        // is how a paginated count is written — carries every column of the
        // inner query through a real table, so a type missing here fails the
        // whole statement rather than just that column.
        DbType::JSONB | DbType::JSON => "JSONB",
        DbType::INET => "INET",
        DbType::CIDR => "CIDR",
        DbType::BYTEA => "BYTEA",
        // A catalogue array keeps its element type through the copy, as a
        // declared `smallint[]` column does: as a plain `ARRAY`
        // `pg_constraint.conkey` became text, and `unnest(c.conkey)` over a
        // copy (a correlated subquery run per batch of outer rows) compared
        // text with `pg_attribute.attnum` ("text = smallint").
        DbType::ARRAYOF(code) => match DbType::from_byte(*code) {
            DbType::I16 => "SMALLINT[]",
            DbType::I32 => "INTEGER[]",
            DbType::I64 => "BIGINT[]",
            DbType::BOOL => "BOOLEAN[]",
            DbType::STRING => "TEXT[]",
            DbType::JSONTEXT => "JSON[]",
            DbType::JSONB => "JSONB[]",
            _ => "ARRAY",
        },
        DbType::ARRAY => "ARRAY",
        // `character(n)` keeps its type through the relation: compared
        // without trailing spaces, and shown padded (`relation_columns`
        // declares it with its length).
        DbType::BPCHAR(_) => "BPCHAR",
        // NULL is not a type, it is the absence of a value in the row that was
        // sampled. The caller resolves it by looking at further rows.
        DbType::NULL => return None,
        _ => return None,
    })
}

/// One column of a materialised relation: what it is declared as, and the
/// type its cells are written back as when a scan reports them physically.
struct RelationColumn {
    sql_type: String,
    declared: Option<DbType>,
    /// The scale this column's `DECIMAL` cells arrive at, when known.
    scale: Option<u32>,
}

/// The column types of the relation `query` is materialised into.
///
/// Taken from the query's description, which is what the client is told the
/// columns are and what pgwire renders their cells by — the same source the
/// outer statement's describe resolves a CTE through, so the relation and its
/// description cannot disagree. A scanned row cannot answer this: it reports
/// the *physical* type, which is TEXT for a document, an array, a range, a bit
/// string and a path, so a relation typed from the rows held a document's
/// encoded bytes in a TEXT column. They came back non-NULL and unreadable, and
/// `@>` refused the column as a string.
///
/// A sampled cell still wins where it disagrees physically with the
/// description, because its bytes are what has to be written. The rows decide
/// alone only when the query cannot be described, as before.
async fn relation_columns(
    query: &str,
    labels: &[String],
    rows: &[crate::core::row::row::Row],
    scales: Option<&[u32]>,
    database: &Arc<Database>,
) -> Result<Vec<RelationColumn>, usize> {
    // Described without its row filter first: the types are the select
    // list's and the relations', which a WHERE decides none of, and
    // describing one runs the subqueries it holds. A copy filtered by an
    // EXISTS ran that EXISTS once more to learn its columns' types, each
    // copy. (One SELECT only: a set operation's WHERE is a branch's.)
    let unfiltered = if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| crate::core::rql::join::find_keyword(query, w, 0).is_some()) {
        None
    } else {
        crate::pgwire::without_where(query)
    };
    let mut described: Vec<DbType> = Vec::new();
    for text in unfiltered.as_deref().into_iter().chain(std::iter::once(query)) {
        if let Ok(Some((fields, _))) = Box::pin(crate::pgwire::describe_query(database, text)).await {
            if fields.len() == labels.len() {
                described = fields.into_iter().map(|(_, ty)| ty).collect();
                break;
            }
        }
    }
    // A typed array is described as `DbType::ARRAYOF`, the wire's word for
    // it: here it is the `ARRAY` it is stored as, of that element type. Left
    // as it was, no relation type matched it and the column became `TEXT`,
    // whose rows went out as the array's stored bytes under the array type
    // the statement was described as.
    let described_elements: Vec<Option<DbType>> = described
        .iter()
        .map(|t| match t {
            DbType::ARRAYOF(code) => Some(DbType::from_byte(*code)),
            _ => None,
        })
        .collect();
    let described: Vec<DbType> =
        described.into_iter().map(|t| if matches!(t, DbType::ARRAYOF(_)) { DbType::ARRAY } else { t }).collect();
    let sampled_wide = declared_wide_types(query, labels, database);
    let engine = crate::core::value_codec::DECIMAL_SCALE;
    // A bare `character varying` column keeps that type in the relation, so
    // it compares blank-padded with a `character(n)` one there as it does in
    // its table; declared TEXT, `WHERE a = b` over a CTE compared exactly.
    let declared_fields = declared_fields_among(query, labels, database, &[]);
    // A text column with a nondeterministic collation keeps it in the
    // relation: copied as plain TEXT, `WHERE name = 'BOB'` over the copy
    // compared bytes, and a LATERAL over a CI-filtered table (its outer
    // table is copied to carry the join key) silently lost the row.
    //
    // A body of several relations keeps them as well, each plain column's
    // read from the relation it names (`joined_collations`). That is also a
    // body with a select-list subquery, which is a join by the time it is
    // copied: left plain, `FROM (SELECT d.id, (SELECT …) …) AS q ORDER BY
    // q.id` sorted a SQL Server uniqueidentifier by its bytes, while the
    // same rows through a one-table body sorted in its own order.
    let collations: Vec<Option<&'static str>> = if crate::core::rql::join::statement_has_join(query) {
        joined_collations(query, labels, database)
    } else {
        let source = source_relation_fields(query, database);
        declared_fields
            .iter()
            .map(|f| {
                let (f, fields) = (f.as_ref()?, source.as_deref()?);
                let strength = crate::core::rql::collation::order_of(&f.name, fields);
                (!strength.is_binary()).then(|| strength.name())
            })
            .collect()
    };
    let collations = made_collations(query, collations, database);
    let varying: Vec<Option<u32>> = {
        use crate::core::rql::type_modifier::TextTypmod;
        let computed = varying_items(query, labels.len(), database);
        declared_fields
            .iter()
            .enumerate()
            .map(|(k, f)| {
                if let Some(own) = computed.get(k).copied().flatten() {
                    return own;
                }
                match f.as_ref().and_then(|f| (f.db_type == DbType::STRING).then(|| f.text_typmod()).flatten()) {
                    Some(TextTypmod::Varchar(n)) => Some(n),
                    _ => None,
                }
            })
            .collect()
    };
    // A bare typed-array column's element type, which holds with no rows to
    // sample (`CREATE TABLE … AS SELECT xs FROM t` of an empty `t`).
    let elements: Vec<Option<DbType>> = {
        use crate::core::rql::type_modifier::TextTypmod;
        declared_fields
            .iter()
            .map(|f| match f.as_ref().filter(|f| f.db_type == DbType::ARRAY).and_then(|f| f.text_typmod()) {
                Some(TextTypmod::Element(code)) => crate::core::rql::type_modifier::element_db_type(code),
                _ => None,
            })
            .collect()
    };

    let element_of = |index: usize| -> Option<DbType> {
        elements
            .get(index)
            .cloned()
            .flatten()
            .or_else(|| described_elements.get(index).cloned().flatten())
            .or_else(|| array_cells_element(rows, index))
    };
    // An item that is a scalar subquery (`(SELECT max(v.version) …) AS
    // __v`, the lateral pass's grouped values): its own item's declared
    // type. Over no rows it was described as text, and the relation's
    // column then compared text with an integer (n8n migration 348).
    let subquery_items: Vec<Option<DbType>> = if rows.is_empty() {
        let items: Vec<String> = select_list_of(query)
            .map(|list| crate::core::sql_scan::split_top_level(list, b',').iter().map(|s| s.trim().to_string()).collect())
            .unwrap_or_default();
        (0..labels.len())
            .map(|k| {
                let item = items.get(k).filter(|_| items.len() == labels.len())?;
                let (expr, _) = crate::core::rql::join::split_expr_alias(item);
                let expr = expr.trim();
                let inner = expr.strip_prefix('(')?.strip_suffix(')')?.trim();
                (inner.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
                    && crate::core::rql::expr::matching_paren(expr, 0) == Some(expr.len() - 1))
                .then(|| declared_item_types(inner, database).first().cloned().flatten())
                .flatten()
            })
            .collect()
    } else {
        Vec::new()
    };
    let mut columns = Vec::with_capacity(labels.len());
    for index in 0..labels.len() {
        // The first row that has a value here: a NULL is the absence of a
        // value, not a type.
        let sampled = rows
            .iter()
            .filter_map(|row| row.columns.get(index))
            .map(|c| c.column_type.clone())
            .find(|t| *t != DbType::NULL);
        let described = described
            .get(index)
            .filter(|t| sql_type_of(t).is_some())
            .cloned();
        let described = match (&described, subquery_items.get(index).cloned().flatten()) {
            (Some(DbType::STRING) | None, Some(t)) if sql_type_of(&t).is_some() => Some(t),
            _ => described,
        };
        let declared = match (described, sampled) {
            (Some(d), Some(s)) if s != d && s != d.physical() => Some(s),
            (Some(d), _) => Some(d),
            // Undescribable: the sampled type, with TEXT second-guessed from
            // the schema for the bare-column case `declared_wide_types` reads.
            (None, Some(DbType::STRING)) | (None, None) => sampled_wide
                .get(index)
                .cloned()
                .flatten()
                .or(Some(DbType::STRING)),
            (None, Some(s)) => Some(s),
        };
        let scale = scales.and_then(|s| s.get(index)).copied();
        let sql_type = match &declared {
            // A decimal is declared at the scale its cells were stored at, so
            // it prints the places it was written with rather than nine.
            // Cells carrying their own scale (a column that keeps each
            // value's, an AVG, a quotient): an unconstrained NUMERIC, which
            // keeps each value at its own scale as PostgreSQL's relation
            // does. Declared at the widest of them, the narrower ones printed
            // trailing zeros (1.500000000000 for 1.5).
            Some(DbType::DECIMAL) if self_scaled_width(rows, index, scale).is_some() => "NUMERIC".to_string(),
            Some(DbType::DECIMAL) => match scale {
                Some(scale) if scale != engine => format!("NUMERIC(38,{})", scale),
                _ => "NUMERIC".to_string(),
            },
            Some(DbType::BPCHAR(n)) if *n > 0 => format!("CHAR({n})"),
            // An array whose cells all carry one element type (a typed
            // column's, an `array_agg` of one) is declared of it, so the
            // relation's arrays order as that type, as the source's did.
            // Through an untyped `ARRAY` they were re-read as text and
            // `ORDER BY` over a derived table sorted `{10}` before `{9}`.
            Some(DbType::ARRAY)
                if element_of(index).as_ref().and_then(sql_type_of).is_some() =>
            {
                let element = element_of(index).expect("checked");
                format!("{}[]", sql_type_of(&element).expect("checked"))
            }
            Some(DbType::STRING) if varying.get(index).copied().flatten().is_some() => {
                match varying[index] {
                    Some(0) | None => "VARCHAR".to_string(),
                    Some(n) => format!("VARCHAR({n})"),
                }
            }
            Some(t) => sql_type_of(t).ok_or(index)?.to_string(),
            None => "TEXT".to_string(),
        };
        let sql_type = match collations.get(index).copied().flatten() {
            // A text column's collation, and a `uuid`'s SQL Server order
            // (`rdb_guid_order`): its copy sorted by the bytes.
            Some(name)
                if matches!(declared, Some(DbType::STRING))
                    || (matches!(declared, Some(DbType::UUID)) && name == crate::core::rql::collation::GUID_NAME) =>
            {
                format!("{sql_type} COLLATE {name}")
            }
            _ => sql_type,
        };
        columns.push(RelationColumn {
            sql_type,
            declared,
            scale,
        });
    }
    Ok(columns)
}

/// Each of the `count` items of `query` that is computed: the length it has
/// as a `character varying` (`v::varchar(3)`; 0 for none, `coalesce(v, 'q')`),
/// and `Some(None)` for one that is `text`, as the `max` of such a column is.
/// `None` for a plain column, and for an item this cannot read.
fn varying_items(query: &str, count: usize, database: &Arc<Database>) -> Vec<Option<Option<u32>>> {
    use crate::core::rql::expr;
    use crate::core::rql::type_modifier::TextTypmod;
    use crate::core::sql_scan::contains_ignore_ascii_case;
    const MADE_BY: &[&[u8]] = &[b"::", b"cast", b"coalesce", b"case", b"greatest", b"least", b"max(", b"min("];
    let Some(list) = select_list_of(query) else { return Vec::new() };
    let union = || ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| crate::core::rql::join::find_keyword(query, w, 0).is_some());
    if !MADE_BY.iter().any(|word| contains_ignore_ascii_case(list, word)) || union() {
        return Vec::new();
    }
    let items = crate::core::sql_scan::split_top_level(list, b',');
    if items.len() != count {
        return Vec::new();
    }
    let mut fields = source_relation_fields(query, database).unwrap_or_default();
    fields.retain(|f| !f.is_deleted);
    let varying = |f: &SchemaField| f.db_type == DbType::STRING && matches!(f.text_typmod(), Some(TextTypmod::Varchar(_)));
    if !fields.iter().any(varying) && !contains_ignore_ascii_case(list, b"varchar") && !contains_ignore_ascii_case(list, b"varying") {
        return Vec::new();
    }
    items
        .iter()
        .map(|item| {
            let item = crate::core::rql::join::split_expr_alias(item.trim()).0;
            let item = item.trim();
            if !MADE_BY.iter().any(|word| contains_ignore_ascii_case(item, word)) {
                return None;
            }
            if min_max_argument(item).is_some() {
                return Some(None);
            }
            let read = expr::parse(item, &fields).ok()?;
            let length = match &read {
                expr::Expr::TypmodCast { typmod: expr::CastTypmod::Text(TextTypmod::Varchar(n)), .. } => *n,
                _ => 0,
            };
            expr::yields_varchar(&read).then_some(Some(length))
        })
        .collect()
}

/// The element type every non-empty array cell of column `index` carries,
/// when they all carry the same one and it is not text.
fn array_cells_element(rows: &[crate::core::row::row::Row], index: usize) -> Option<DbType> {
    let mut found: Option<DbType> = None;
    for row in rows {
        let Some(cell) = row.columns.get(index) else { continue };
        if cell.column_type == DbType::NULL {
            continue;
        }
        let raw = cell.data.into_slice();
        let Some((_, elements)) = crate::core::value_codec::decode_array(raw) else { return None };
        if elements.is_empty() {
            continue;
        }
        let element = crate::core::value_codec::array_element_type(raw)?;
        match &found {
            Some(f) if *f != element => return None,
            Some(_) => {}
            None => found = Some(element),
        }
    }
    found
}

/// The scale a `DECIMAL` column has to be declared at to hold every cell of
/// it exactly, when any of those cells carries a scale of its own.
///
/// An `AVG` picks its scale per value, as PostgreSQL's numeric division does:
/// twenty places for an average below 1, twelve from 10^4. The item's column
/// scale is a fixed sixteen, so declaring the relation at it rounded
/// `0.33333333333333333333` to sixteen places and padded `30000.5` to sixteen.
/// The widest scale any cell carries loses nothing. A column holds one scale,
/// so where the values differ the narrower ones print trailing zeros.
///
/// Narrowed to the most places a column may declare, which an average below
/// 10^-12 exceeds, and so the widest integer part still fits the 38 digits a
/// column holds, which only an average far below 1 sharing a column with a
/// large one reaches. `None` when no cell carries its own scale, and the
/// column's is then the item's.
fn self_scaled_width(
    rows: &[crate::core::row::row::Row],
    index: usize,
    column_scale: Option<u32>,
) -> Option<u32> {
    let arrival = column_scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
    let mut self_scaled = false;
    let mut widest = 0u32;
    let mut integer_digits = 0u32;
    for row in rows {
        let Some(cell) = row.columns.get(index) else { continue };
        if cell.column_type != DbType::DECIMAL {
            continue;
        }
        let Some((v, own)) =
            crate::core::value_codec::split_decimal_cell(cell.data.into_slice())
        else {
            // A value past 38 digits has its own scale, and fits no declared
            // one: alone in its column, it was refused as out of range.
            self_scaled |= crate::core::rql::wide_numeric::is_wide_cell(cell.data.into_slice());
            continue;
        };
        self_scaled |= own.is_some();
        let at = own.unwrap_or(arrival);
        widest = widest.max(at);
        let whole = 10u128.checked_pow(at).map_or(0, |f| v.unsigned_abs() / f);
        let digits = if whole == 0 { 0 } else { whole.ilog10() + 1 };
        integer_digits = integer_digits.max(digits);
    }
    let most = u32::from(crate::core::rql::type_modifier::MAX_DECIMAL_SCALE);
    self_scaled.then(|| widest.min(most).min(38u32.saturating_sub(integer_digits)))
}

/// The type one cell of a materialised relation is read as.
///
/// A cell a scan reports as `STRING` is read as the column's declared type
/// when that type is stored as a string: the bytes are a document, an array
/// or a range, and quoting them as text wrote their encoding back.
fn cell_type(column: &RelationColumn, cell: &crate::core::row::row::Column) -> DbType {
    match &column.declared {
        Some(declared)
            if cell.column_type == DbType::STRING && declared.physical() == DbType::STRING =>
        {
            declared.clone()
        }
        _ => cell.column_type.clone(),
    }
}

/// What a cell of a recursive query's column is told apart by: one form for
/// all the values `=` calls equal, a NULL's its own. `literal` is what
/// [`cell_literal`] writes the cell as.
fn cell_identity<'a>(
    column: &RelationColumn,
    cell: &'a crate::core::row::row::Column,
    literal: &'a str,
) -> std::borrow::Cow<'a, [u8]> {
    use crate::core::value_codec;
    // In a column of floats, as the float it is there: 1e+20 is 100000000000000000000.0.
    if let Some(declared @ (DbType::F32 | DbType::F64)) = &column.declared
        && let Ok(v) = literal.trim_matches('\'').parse::<f64>()
    {
        let v = if *declared == DbType::F32 { f64::from(v as f32) } else { v };
        let v = if v == 0.0 { 0.0 } else if v.is_nan() { f64::NAN } else { v };
        return std::borrow::Cow::Owned(v.to_bits().to_le_bytes().to_vec());
    }
    let ty = cell_type(column, cell);
    match ty {
        // As its digits, which an integer of the same column has too.
        DbType::DECIMAL if literal.contains('.') && literal.bytes().all(|b| b.is_ascii_digit() || b == b'.' || b == b'-') => {
            std::borrow::Cow::Borrowed(literal.trim_end_matches('0').trim_end_matches('.').as_bytes())
        }
        // -0 is 0.
        DbType::F32 | DbType::F64 if literal.trim_matches('\'') == "-0" => std::borrow::Cow::Borrowed(b"0"),
        DbType::F32 | DbType::F64 | DbType::DECIMAL => std::borrow::Cow::Borrowed(literal.as_bytes()),
        ty if value_codec::needs_equality_key(&ty) => value_codec::equality_key(&ty, cell.data.into_slice()),
        _ => std::borrow::Cow::Borrowed(literal.as_bytes()),
    }
}

/// The literal one cell is written into a materialised relation as.
fn cell_literal(column: &RelationColumn, cell: &crate::core::row::row::Column) -> Option<String> {
    let as_type = cell_type(column, cell);
    // A decimal is written at the scale it arrived at. Its cells are not
    // brought to the engine scale first (see `run_query_rows_scaled`), so a
    // cell with no scale of its own is at its column's.
    if as_type == DbType::DECIMAL {
        if let (Some((v, None)), Some(scale)) = (
            crate::core::value_codec::split_decimal_cell(cell.data.into_slice()),
            column.scale,
        ) {
            return Some(crate::core::value_codec::format_decimal_scaled(v, scale));
        }
    }
    crate::core::rql::subquery::value_to_literal(&as_type, cell.data.into_slice())
}

/// The type of `query`'s one item as its description gives it, for one
/// [`declared_item_types`] does not tell (a join's column, an expression).
pub(crate) async fn first_item_type(
    query: &str,
    rows: &[crate::core::row::row::Row],
    database: &Arc<Database>,
) -> Option<DbType> {
    let columns = relation_columns(query, &["v".to_string()], rows, None, database).await.ok()?;
    columns.into_iter().next()?.declared
}

/// Refuses a relation that would name one column twice.
///
/// A join's `*`, or `a.id, b.id`, names a shared column twice. The relation
/// is a table and its fill names its columns, and the INSERT maps each name
/// to the first field called that: the second value was never written, or a
/// nullable pair's companion was declared twice and the CREATE failed.
/// Refused rather than renamed, since a renamed column would reach the client
/// under the new name and resolve a reference PostgreSQL calls ambiguous.
///
/// Compared exactly, as the INSERT matches: `id` and `ID` are two columns of
/// the relation and each is written, so refusing them would only turn a right
/// answer into an error.
fn refuse_repeated_labels<S: AsRef<str>>(labels: &[S], subject: &str) -> Result<(), String> {
    for (index, label) in labels.iter().enumerate() {
        let label = label.as_ref();
        if labels[..index].iter().any(|earlier| earlier.as_ref() == label) {
            return Err(format!(
                "{} names the column '{}' twice; alias one of them with AS",
                subject, label
            ));
        }
    }
    Ok(())
}

/// Creates `temp` with one column per label, typed by [`relation_columns`],
/// and writes `rows` into it, one after the other. `subject` names what is
/// being materialised in an error: "the WITH clause 'x'" or "the subquery for
/// 's'".
///
/// `created` is set as soon as the table exists, so a caller can drop it
/// when the fill then fails: DDL is not transactional here.
#[allow(clippy::too_many_arguments)]
async fn build_relation(
    query: &str,
    temp: &str,
    labels: &[String],
    mut rows: HeldRows,
    scales: Option<&[u32]>,
    subject: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
    created: &mut bool,
) -> Result<(), String> {
    refuse_repeated_labels(labels, subject)?;
    // A scan fetches the columns its `WHERE` reads as well as the selected
    // ones, so a row may carry more than the select list names. The visible
    // columns come first, which is what `visible_columns` trims to elsewhere.
    let telling = rows.telling(labels.len())?;
    if let Some(row) = telling.first() {
        if row.columns.len() < labels.len() {
            return Err(format!(
                "{} returned {} columns but names {}",
                subject,
                row.columns.len(),
                labels.len()
            ));
        }
    }
    let columns = relation_columns(query, labels, &telling, scales, database)
        .await
        .map_err(|index| {
            format!(
                "{} returned a type that cannot be materialised in column '{}'",
                subject,
                labels.get(index).map(String::as_str).unwrap_or("?")
            )
        })?;
    drop(telling);

    let definitions: Vec<String> = labels
        .iter()
        .zip(columns.iter())
        .map(|(name, column)| format!("{} {}", name, column.sql_type))
        .collect();
    create_temporary(
        &format!("CREATE TABLE {} ({})", temp, definitions.join(", ")),
        database,
        tx,
    )
    .await
    .map_err(|e| crate::core::notice::within(&format!("could not materialise {}", subject), &e))?;
    *created = true;

    if rows.is_done() {
        return Ok(());
    }
    // The table holds them in memory until it is dropped. (`rows` asks for
    // what they take beside it.)
    let mut stored = crate::core::large_memory::Growth::in_engine();
    let mut stored_bytes = 0u64;
    // Filled in INSERTs of about FILL_CHUNK_BYTES of literal text each, not
    // one INSERT of every row: the single statement held the rows, their
    // literals, the joined text and its parse at once, about six times the
    // rows' size (160 MB of text took the server past a 2 GB machine's
    // memory), and nothing in it looked at the statement's cancel signal, so
    // the memory guard's 53200 came too late to stop it. Between chunks the
    // signal is read, and the text of one chunk is all that is held.
    let head = format!("INSERT INTO {} ({}) VALUES ", temp, labels.join(", "));
    let mut text = String::new();
    let fill = |text: String| async move {
        crate::core::rql::executor::run_statement(&text, database, tx)
            .await
            .map_err(|e| crate::core::notice::within(&format!("could not fill {}", subject), &e))
    };
    // Each row written as its own one-row INSERT would write it, without
    // the statements, when nothing needs them (`direct_fill_target`).
    let direct = crate::core::rql::executor::direct_fill_target(database, temp).await;
    let mut record = direct.as_ref().and_then(|_| FillRecord::new(&head, database));
    let column_list = labels.join(", ");
    let fill_names = crate::core::rql::executor::fill_columns(column_list.split(','));
    let mut n = 0usize;
    while let Some(row) = rows.next_row()? {
        n += 1;
        stored_bytes += crate::core::large_memory::stored_bytes(std::slice::from_ref(&row));
        stored.reach(stored_bytes)?;
        if n % 256 == 1 {
            if let Some(reason) = crate::core::cancel::tripped() {
                return Err(reason.eval_error().as_str().to_string());
            }
        }
        // Naming the type and the column is the difference between a
        // five-minute fix and a hunt.
        let literal = |index: usize| -> Result<String, String> {
            let (cell, column) = (&row.columns[index], &columns[index]);
            cell_literal(column, cell).ok_or_else(|| {
                format!(
                    "{} returned a {:?} value in column '{}' that cannot be stored",
                    subject,
                    column.declared.as_ref().unwrap_or(&cell.column_type),
                    labels.get(index).map(String::as_str).unwrap_or("?"),
                )
            })
        };
        if let Some(target) = &direct
            && row.columns.len() >= columns.len()
        {
            if let Some(record) = record.as_mut() {
                let parts = (0..columns.len()).map(&literal).collect::<Result<Vec<String>, String>>()?;
                record.push(&parts, database, tx, temp);
            }
            crate::core::rql::executor::fill_cells_directly(
                target,
                &head,
                &fill_names,
                &row.columns[..columns.len()],
                &literal,
                database,
                tx,
            )
            .await
            .map_err(|e| crate::core::notice::within(&format!("could not fill {}", subject), &e))?;
            continue;
        }
        let parts = (0..row.columns.len().min(columns.len())).map(literal).collect::<Result<Vec<String>, String>>()?;
        if text.is_empty() {
            text.push_str(&head);
        } else {
            text.push_str(", ");
        }
        text.push('(');
        text.push_str(&parts.join(", "));
        text.push(')');
        if text.len() >= FILL_CHUNK_BYTES {
            fill(std::mem::take(&mut text)).await?;
        }
    }
    if !text.is_empty() {
        if let Some(reason) = crate::core::cancel::tripped() {
            return Err(reason.eval_error().as_str().to_string());
        }
        fill(text).await?;
    }
    if let Some(record) = record.as_mut() {
        record.flush(database, tx, temp);
    }
    crate::core::cancel::temporary_holds(temp, stored);
    Ok(())
}

/// The `INSERT` text of rows a direct fill wrote, kept for replication when it
/// is recording (`executor::note_fill`): the same statements a fill through
/// `INSERT` text would have run, chunked as it chunks them, so a peer
/// replays the relation whole. `None` when nothing records.
struct FillRecord {
    head: String,
    text: String,
}

impl FillRecord {
    fn new(head: &str, database: &Arc<Database>) -> Option<Self> {
        database.replication.is_active().then(|| FillRecord { head: head.to_string(), text: String::new() })
    }

    fn push(&mut self, parts: &[String], database: &Arc<Database>, tx: crate::core::mvcc::transaction::TxId, temp: &str) {
        if self.text.is_empty() {
            self.text.push_str(&self.head);
        } else {
            self.text.push_str(", ");
        }
        self.text.push('(');
        self.text.push_str(&parts.join(", "));
        self.text.push(')');
        if self.text.len() >= FILL_CHUNK_BYTES {
            self.flush(database, tx, temp);
        }
    }

    fn flush(&mut self, database: &Arc<Database>, tx: crate::core::mvcc::transaction::TxId, temp: &str) {
        if !self.text.is_empty() {
            crate::core::rql::executor::note_fill(database, tx, &std::mem::take(&mut self.text), temp);
        }
    }
}

/// The literal text one INSERT of [`build_relation`] carries before the next
/// starts. Large enough that the statements' own cost is lost in the rows'
/// (a 4 MB INSERT is thousands of narrow rows), small enough that a wide
/// relation is never held as text all at once.
const FILL_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// The prefix every materialised CTE and derived table's name carries.
///
/// Public because it is the one thing that identifies a relation as
/// statement-scoped from the outside. `Database::seed_in` reads it to give such
/// a table memory-backed storage instead of files, and `pool_place` reads it to
/// record no placement for one: a relation that is created and dropped inside a
/// single statement can never be read after that statement ends, so nothing it
/// writes has to reach a disk.
pub const TEMP_TABLE_PREFIX: &str = "__cte_";

/// The prefix of a session's temporary table (`pgwire::temp_tables`), one of
/// [`TEMP_TABLE_PREFIX`]'s that lives as long as its session.
pub const SESSION_TABLE_PREFIX: &str = "__cte_tmp_";

/// Whether `name` is a relation a statement made for itself, read by that
/// statement alone: not a session's temporary table, which has the same
/// prefix (`__cte_tmp_<session, 16 digits>_<name>`) and outlives a statement.
pub(crate) fn is_statement_relation(name: &str) -> bool {
    name.starts_with(TEMP_TABLE_PREFIX) && temporary_session(name).is_none()
}

/// The session whose temporary table `name` is the real name of, in any case
/// it is written in: a table is found by its name in another case too.
pub(crate) fn temporary_session(name: &str) -> Option<u64> {
    let head = name.get(..TEMP_TABLE_PREFIX.len()).filter(|head| head.eq_ignore_ascii_case(TEMP_TABLE_PREFIX))?;
    let rest = name[head.len()..].as_bytes();
    let rest = rest.get(4..).filter(|_| rest[..4].eq_ignore_ascii_case(b"tmp_"))?;
    let digits = rest.get(..16).filter(|digits| rest.get(16) == Some(&b'_') && digits.iter().all(u8::is_ascii_hexdigit))?;
    u64::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
}

tokio::task_local! {
    /// Set while this module creates one of its own temporaries, and while a
    /// replica applies a peer's statements (the peer's temporaries arrive as
    /// its `CREATE TABLE __cte_…`): the only creates [`reserved_name_refusal`]
    /// lets take the prefix.
    static CREATING_TEMPORARY: ();
}

/// Runs `create`, a `CREATE TABLE` of a temporary this module named.
pub(crate) async fn create_temporary(create: &str, database: &Arc<Database>, tx: crate::core::mvcc::transaction::TxId) -> Result<(), String> {
    if let Some(name) = create.strip_prefix("CREATE TABLE ").and_then(|rest| rest.split([' ', '(']).next()) {
        crate::core::cancel::note_temporary(database, name);
    }
    CREATING_TEMPORARY
        .scope((), crate::core::rql::executor::run_statement(create, database, tx))
        .await
}

/// Runs `work` with the prefix open, for the replication apply loop: a
/// statement a peer accepted, its temporaries included, must apply here.
pub(crate) async fn allowing_temporaries<F: std::future::Future>(work: F) -> F::Output {
    CREATING_TEMPORARY.scope((), work).await
}

/// Whether `name` is the kind a statement that reads or writes a `.crdb` file
/// gives a table of its own: `crdb_stage_`, perhaps `p_`, and 16 hexadecimal
/// digits. What is written to such a table is sent to no replica and no
/// change stream, so nobody else's may be called that; any other name that
/// begins so is a user's.
pub(crate) fn is_file_stage(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("crdb_stage_") else { return false };
    let digits = rest.strip_prefix("p_").unwrap_or(rest);
    digits.len() == 16 && digits.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Why a table may not be created under, or renamed to, `name`: the
/// [`TEMP_TABLE_PREFIX`] is the statement temporaries', and a user table
/// taking it was treated as one. Memory-backed storage (its rows lost at
/// every restart), no table locks, and reaped at startup: a plain `CREATE
/// TABLE __cte_orders` lost everything it held. Matched ignoring ASCII case,
/// so a later case folding of identifiers cannot let one through. `None`
/// for every other name, and inside [`create_temporary`] or
/// [`allowing_temporaries`].
///
/// The names of [`is_file_stage`] are refused alike.
///
/// The message is the one `pgwire::sqlstate_for` maps to 42939
/// (`reserved_name`), PostgreSQL's code for a name a reserved prefix keeps
/// out (`pg_` for schemas and roles), rather than 42602 (`invalid_name`),
/// which says the name itself is malformed.
pub fn reserved_name_refusal(name: &str) -> Option<String> {
    let reserved = name
        .get(..TEMP_TABLE_PREFIX.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(TEMP_TABLE_PREFIX));
    let of_a_file = is_file_stage(name);
    if !(reserved || of_a_file) || CREATING_TEMPORARY.try_with(|_| ()).is_ok() {
        return None;
    }
    if of_a_file {
        return Some(format!(
            "table name {} is reserved: \"crdb_stage_\" with 16 hexadecimal digits after it is reserved for the \
             temporary tables a statement materialises",
            crate::core::value_codec::double_quoted(name)
        ));
    }
    Some(format!(
        "table name {} is reserved: the prefix {} is reserved for the temporary tables a statement \
         materialises",
        crate::core::value_codec::double_quoted(name),
        crate::core::value_codec::double_quoted(TEMP_TABLE_PREFIX)
    ))
}

/// Whether `old` and `new` are both temporary tables of one session: what a
/// rename of one makes of it (`pgwire::temp_tables`).
pub(crate) fn of_one_session(old: &str, new: &str) -> bool {
    // The prefix, the session's sixteen digits and a `_`.
    let owner = SESSION_TABLE_PREFIX.len() + 17;
    old.starts_with(SESSION_TABLE_PREFIX) && old.get(..owner).is_some_and(|head| new.get(..owner) == Some(head)) && new.len() > owner
}

/// A temporary table name that cannot collide with a user's table or with
/// another execution — including another session running the *same* statement.
///
/// The `__cte_` prefix keeps it out of the user's namespace, which is also what
/// makes a CTE that shadows a real table safe: references are rewritten to this
/// name, so the real table is untouched.
///
/// The name mixes in per-execution entropy as well as the statement text. It
/// used to hash the text alone, which made two sessions running one statement
/// agree on a name: both created the same table, and whichever finished first
/// dropped it out from under the other — "Table not found", then "could not
/// drop the temporary table … does not exist". A paginated count run twice at
/// once is enough to hit it. The name is derived once per execution and carried
/// through the rewrite and the drop, so it does not need to be reproducible.
/// [`temp_name`], for the `LATERAL` items `lateral` materialises.
pub(crate) fn temp_name_for(alias: &str, statement: &str, index: usize) -> String {
    temp_name(alias, statement, index)
}

/// [`sql_type_of`], for the `LATERAL` constants `lateral` casts.
pub(crate) fn sql_type_name(db_type: &DbType) -> Option<&'static str> {
    sql_type_of(db_type)
}

/// The columns of a relation this module created, by name, in order.
pub(crate) fn relation_labels(relation: &str, database: &Arc<Database>) -> Option<Vec<String>> {
    let view = database.schema_view(relation)?;
    let mut fields: Vec<_> = view
        .schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .cloned()
        .collect();
    fields.sort_by_key(|f| f.write_order);
    Some(fields.into_iter().map(|f| f.name).collect())
}

/// The hidden columns of `relation` that a copy of its rows carries with
/// them: each time column's 100 ns digit (`nullable::TICK_DIGIT_PREFIX`),
/// which the SQL Server front end reads beside the column, by name. A copy
/// made of the visible columns alone (the outer item of a `LATERAL` join,
/// a relation with a computed join operand) answered `column
/// d.__t7_saleexpiration does not exist` for a `datetime2` selected beside
/// a correlated subquery. The other hidden columns are the copy's own to
/// make: its NULL flags and collation keys.
pub(crate) fn carried_hidden_columns(relation: &str, database: &Database) -> Vec<String> {
    let Some(view) = database.schema_view(relation) else {
        return Vec::new();
    };
    let mut fields: Vec<_> =
        view.schema()
            .fields
            .iter()
            .filter(|f| {
                !f.is_deleted
                    && (crate::core::rql::nullable::is_tick_digit(&f.name)
                        // A row's version, which `xmin` reads over a copy too
                        // (n8n's guard inside a materialised CTE).
                        || f.name == crate::core::rql::row_version::COLUMN)
            })
            .cloned()
            .collect();
    fields.sort_by_key(|f| f.write_order);
    fields.into_iter().map(|f| f.name).collect()
}

/// [`relation_labels`] and [`carried_hidden_columns`]: every column a copy
/// of `relation` holds.
pub(crate) fn relation_labels_carried(relation: &str, database: &Arc<Database>) -> Option<Vec<String>> {
    let mut labels = relation_labels(relation, database)?;
    labels.extend(carried_hidden_columns(relation, database));
    Some(labels)
}

/// `body`, a derived table that is the whole rows of its one relation
/// (`SELECT a.* FROM t a …`, `SELECT * FROM t …`), naming the hidden columns
/// a copy carries ([`carried_hidden_columns`]) after the star; `None` when
/// it is not that, or the relation has none.
pub(crate) fn whole_rows_with_hidden(body: &str, database: &Database) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    if crate::core::rql::join::statement_has_join(body) {
        return None;
    }
    let star = select_list_of(body)?.trim();
    let from = find_keyword(body, "FROM", 0)?;
    let from_end = crate::core::rql::lateral::clause_end_of_from(body);
    if from_end <= from {
        return None;
    }
    let items = crate::core::rql::lateral::items_before(body, from_end);
    let [(alias, relation)] = items.as_slice() else {
        return None;
    };
    if relation.trim_start().starts_with('(') {
        return None;
    }
    let qualifier = star.strip_suffix(".*").map(|q| q.trim().trim_matches('"'));
    if !(star == "*" || qualifier.is_some_and(|q| q == alias)) {
        return None;
    }
    let mut hidden = carried_hidden_columns(relation.trim().trim_matches('"'), database);
    // Not a row's version: the copy cannot be declared with a column of that
    // name, so once one statement had read the table's `xmin`, every other
    // one that copied its rows failed.
    hidden.retain(|c| c != crate::core::rql::row_version::COLUMN);
    if hidden.is_empty() {
        return None;
    }
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    // Read as a value and named as it was: a hidden column is not a select
    // item by its name ("column d.__t7_at does not exist").
    let kept_as = |name: &str| if name == crate::core::rql::row_version::COLUMN { "bigint" } else { "smallint" };
    let extra: Vec<String> = hidden
        .iter()
        .map(|c| format!("CAST({}.{} AS {}) AS {}", quoted(alias), quoted(c), kept_as(c), quoted(c)))
        .collect();
    Some(format!("{}, {} {}", body[..from].trim_end(), extra.join(", "), &body[from..]))
}

/// A `LATERAL` item's relation (`lateral::materialize`): each of `runs` is the
/// item with one tuple of outer values substituted and those values' keys;
/// its rows are written with the keys after its own columns, as
/// `__lat_k1`, …. Typed as `described` (the item with each outer value a
/// NULL of its type) describes it, so the relation has its columns' types
/// even when no run returns a row. `labels` renames the item's columns.
/// The temporary is named in `temps` as soon as it exists.
///
/// `batch` is the item as one query for every outer value
/// (`lateral::batched_body`): its own columns, then the outer value a row is
/// for, as text; and the most rows it may return. The first row of each
/// value is that value's row. When it cannot be run, or returns more, the
/// runs are made instead. Returns whether the batch filled the relation.
///
/// `keys` are the outer values of each run and `body_of` writes the item with
/// them; `ready` is every row it has for them, where they are known already
/// (`lateral::looked_up`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn build_keyed_relation(
    described: &str,
    temp: &str,
    labels: Option<&[String]>,
    keys: &[Vec<String>],
    body_of: &(dyn Fn(usize) -> String + Sync),
    ready: Option<KeyedRows>,
    batch: Option<(&str, usize)>,
    // An aggregate item as one grouped query for every outer value
    // (`lateral::grouped_body`): its own columns, then each outer column's
    // value as text. A value with no group gets the item over no rows.
    grouped: Option<&str>,
    // How many key columns each run carries: known with no run at all (an
    // outer relation whose WHERE keeps no row), when the relation still
    // needs them for the join back.
    key_count: usize,
    alias: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
    temps: &mut Vec<String>,
) -> Result<bool, String> {
    let subject = format!("the LATERAL item '{alias}'");
    let own = match select_labels(described, database).await {
        Some(own) => own,
        None => match Box::pin(crate::pgwire::describe_query(database, described)).await {
            Ok(Some((fields, true))) if !fields.is_empty() => fields.into_iter().map(|(name, _)| name).collect(),
            _ => return Err(format!("{subject} has a column this cannot name; alias it with AS")),
        },
    };
    let mut names = own.clone();
    if let Some(labels) = labels {
        if labels.len() > names.len() {
            return Err(format!(
                "table \"{alias}\" has {} columns available but {} columns specified",
                names.len(),
                labels.len()
            ));
        }
        for (name, label) in names.iter_mut().zip(labels) {
            *name = label.clone();
        }
    }
    let width = own.len();
    // A run's own computed items and derived tables (`generate_series(…)`
    // with its outer value in place, `(VALUES …)`), materialised as a
    // derived table's are, and dropped once the relation is filled: its rows
    // are copied out.
    let mut nested_temps: Vec<String> = Vec::new();
    let filled = fill_keyed_relation(
        keys, body_of, ready, batch, grouped, key_count, width, &own, &mut names, described, temp, &subject, &mut nested_temps, database, tx,
        temps,
    )
    .await;
    drop_temps(database, &nested_temps, tx).await;
    filled
}

/// The rows of a keyed relation, each with its keys after its own columns, and
/// the scales of the item's columns.
pub(crate) type KeyedRows = (Vec<crate::core::row::row::Row>, Option<Vec<u32>>);

/// The rows of a keyed relation from its item's grouped query
/// (`lateral::grouped_body`): a group's row keyed by its values, and every
/// run whose keys no group has given the item over no rows (`described`, the
/// item with its outer values NULL: an aggregate of nothing).
#[allow(clippy::too_many_arguments)]
async fn grouped_rows(
    body: &str,
    described: &str,
    runs: &[Vec<String>],
    key_count: usize,
    width: usize,
    nested_temps: &mut Vec<String>,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<KeyedRows, String> {
    let run = |text: String| async move { crate::core::rql::executor::run_query_rows_scaled(&text, database, tx).await };
    let nested = Box::pin(materialize_derived(body, database, tx)).await?;
    let text = match nested {
        Some(m) => {
            nested_temps.extend(m.temps);
            m.rewritten
        }
        None => body.to_string(),
    };
    let (got, got_scales) = run(text).await?;
    let nested = Box::pin(materialize_derived(described, database, tx)).await?;
    let text = match nested {
        Some(m) => {
            nested_temps.extend(m.temps);
            m.rewritten
        }
        None => described.to_string(),
    };
    let (mut empty, _) = run(text).await?;
    let [mut empty] = <[_; 1]>::try_from(std::mem::take(&mut empty)).map_err(|rows: Vec<_>| {
        format!("the item over no rows returned {} rows, not one", rows.len())
    })?;
    if empty.columns.len() < width {
        return Err(format!("the item over no rows returned {} columns, not {width}", empty.columns.len()));
    }
    empty.columns.truncate(width);
    let key_column = |text: &[u8]| {
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(text.len());
        block.into_slice_mut().copy_from_slice(text);
        crate::core::row::row::Column { schema_id: 0, data: block, column_type: DbType::STRING }
    };
    let mut rows = Vec::with_capacity(runs.len());
    let mut seen: std::collections::HashSet<Vec<Vec<u8>>> = std::collections::HashSet::with_capacity(got.len());
    for mut row in got {
        if row.columns.len() != width + key_count {
            return Err(format!("the grouped query returned {} columns, not {}", row.columns.len(), width + key_count));
        }
        let values: Vec<crate::core::row::row::Column> = row.columns.drain(width..).collect();
        // A NULL in the item's column equals no outer value.
        if values.iter().any(|v| v.column_type == DbType::NULL) {
            continue;
        }
        let keys: Vec<Vec<u8>> = values
            .iter()
            .map(|v| {
                let mut text = Vec::with_capacity(v.data.into_slice().len() + 1);
                text.push(b'v');
                text.extend_from_slice(v.data.into_slice());
                text
            })
            .collect();
        for key in &keys {
            row.columns.push(key_column(key));
        }
        if seen.insert(keys) {
            rows.push(row);
        }
    }
    for keys in runs {
        let keys: Vec<Vec<u8>> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        if seen.contains(&keys) {
            continue;
        }
        let mut row = empty.clone();
        for key in &keys {
            row.columns.push(key_column(key));
        }
        rows.push(row);
    }
    let scales = got_scales.map(|mut scales| {
        scales.truncate(width);
        scales
    });
    Ok((rows, scales))
}

/// [`build_keyed_relation`]'s runs and fill, the nested temporaries each run
/// creates named in `nested_temps` for the caller to drop.
#[allow(clippy::too_many_arguments)]
async fn fill_keyed_relation(
    runs: &[Vec<String>],
    body_of: &(dyn Fn(usize) -> String + Sync),
    ready: Option<KeyedRows>,
    batch: Option<(&str, usize)>,
    grouped: Option<&str>,
    key_count: usize,
    width: usize,
    own: &[String],
    names: &mut Vec<String>,
    described: &str,
    temp: &str,
    subject: &str,
    nested_temps: &mut Vec<String>,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
    temps: &mut Vec<String>,
) -> Result<bool, String> {
    // With no run there are no keys to count; an empty relation still has
    // its key columns (`Column '__lat_k1' not found` otherwise).
    let key_count = runs.first().map_or(key_count, Vec::len);
    let mut rows: Vec<crate::core::row::row::Row> = Vec::new();
    let mut scales: Option<Vec<u32>> = None;
    // Every outer value's rows at once, the first of each kept. Refused,
    // failed or past its cap, the item is run a value at a time below.
    let mut batched = false;
    if let Some((got, got_scales)) = ready.filter(|(got, _)| got.iter().all(|row| row.columns.len() == width + key_count)) {
        rows = got;
        scales = got_scales;
        batched = true;
    }
    if let Some(body) = grouped.filter(|_| !batched) {
        match grouped_rows(body, described, runs, key_count, width, nested_temps, database, tx).await {
            Ok((got, got_scales)) => {
                rows = got;
                scales = got_scales;
                batched = true;
            }
            Err(e) => log::debug!("{subject}: asked as one grouped query it failed ({e}); run for each"),
        }
    }
    if let Some((body, cap)) = batch.filter(|_| key_count == 1 && !batched) {
        let nested = Box::pin(materialize_derived(body, database, tx)).await.ok().flatten();
        let text = match &nested {
            Some(m) => m.rewritten.as_str(),
            None => body,
        };
        let got = crate::core::rql::executor::run_query_rows_scaled(text, database, tx).await;
        if let Some(m) = nested {
            nested_temps.extend(m.temps);
        }
        match got {
            Ok((got, got_scales)) if got.len() <= cap && got.iter().all(|row| row.columns.len() == width + 1) => {
                let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::with_capacity(got.len());
                for mut row in got {
                    let Some(key) = row.columns.pop() else { continue };
                    // A NULL in the item's column joins no outer value.
                    if key.column_type == DbType::NULL {
                        continue;
                    }
                    let mut text = Vec::with_capacity(key.data.into_slice().len() + 1);
                    text.push(b'v');
                    text.extend_from_slice(key.data.into_slice());
                    if !seen.insert(text.clone()) {
                        continue;
                    }
                    let mut block = crate::memory_pool::MEMORY_POOL.acquire(text.len());
                    block.into_slice_mut().copy_from_slice(&text);
                    row.columns.push(crate::core::row::row::Column { schema_id: 0, data: block, column_type: DbType::STRING });
                    rows.push(row);
                }
                scales = got_scales.map(|mut scales| {
                    scales.truncate(width);
                    scales
                });
                batched = true;
            }
            Ok(_) => {}
            Err(e) => log::debug!("{subject}: asked for every outer value at once it failed ({e}); run for each"),
        }
    }
    // The rows of every run are kept until the table is filled.
    let mut held = crate::core::large_memory::held_by(&rows)?;
    let mut held_bytes = 0u64;
    for (at, keys) in runs.iter().enumerate().filter(|_| !batched) {
        // Asked before each run: one over a small table is too short to ask
        // for itself, and a grouped query or a batch that was stopped above
        // is not one to run a value at a time.
        crate::core::rql::join::cancel_reason()?;
        let before = nested_temps.len();
        // A `WITH` inside that read the outer row (a recursion over it): its
        // value is written in now, so it is built as any other one is. The
        // recursion was read as a table ("Table not found").
        let body = body_of(at);
        let with = hoist_nested_with(&body);
        let body = with.as_deref().unwrap_or(&body);
        let built = Box::pin(materialize(body, database, tx)).await?;
        let body: std::borrow::Cow<'_, str> = match built {
            Some(m) => {
                nested_temps.extend(m.temps);
                std::borrow::Cow::Owned(m.rewritten)
            }
            None => std::borrow::Cow::Borrowed(body),
        };
        let nested = Box::pin(materialize_derived(&body, database, tx)).await?;
        let text = match nested {
            Some(m) => {
                nested_temps.extend(m.temps);
                m.rewritten
            }
            None => body.into_owned(),
        };
        let (mut got, got_scales) = crate::core::rql::executor::run_query_rows_scaled(&text, database, tx)
            .await
            .map_err(|e| match crate::core::rql::join::cancel_reason() {
                Err(stopped) => stopped,
                Ok(()) => crate::core::notice::within(&format!("{subject} failed"), &e),
            })?;
        // (Its rows are its own by now. Kept to the end, the relations of a
        // hundred thousand runs filled the memory and slowed every look-up of
        // a name.)
        let made = nested_temps.split_off(before);
        drop_temps(database, &made, tx).await;
        if scales.is_none() {
            scales = got_scales;
        }
        for row in &mut got {
            if row.columns.len() < width {
                return Err(format!("{subject} returned {} columns but names {}", row.columns.len(), width));
            }
            row.columns.truncate(width);
            for key in keys {
                let mut block = crate::memory_pool::MEMORY_POOL.acquire(key.len());
                block.into_slice_mut().copy_from_slice(key.as_bytes());
                row.columns.push(crate::core::row::row::Column {
                    schema_id: 0,
                    data: block,
                    column_type: DbType::STRING,
                });
            }
        }
        held_bytes += crate::core::large_memory::rows_bytes(&got);
        held.reach(held_bytes)?;
        rows.extend(got);
    }
    refuse_repeated_labels(names, subject)?;
    let mut columns = relation_columns(described, own, &rows, scales.as_deref(), database)
        .await
        .map_err(|index| {
            format!(
                "{subject} returned a type that cannot be materialised in column '{}'",
                names.get(index).map(String::as_str).unwrap_or("?")
            )
        })?;
    for n in 1..=key_count {
        names.push(format!("__lat_k{n}"));
        columns.push(RelationColumn { sql_type: "TEXT".to_string(), declared: Some(DbType::STRING), scale: None });
    }
    let quoted: Vec<String> = names.iter().map(|n| crate::core::rql::ctas::quote_ident(n)).collect();
    let definitions: Vec<String> =
        quoted.iter().zip(columns.iter()).map(|(name, column)| format!("{} {}", name, column.sql_type)).collect();
    create_temporary(&format!("CREATE TABLE {} ({})", temp, definitions.join(", ")), database, tx)
        .await
        .map_err(|e| crate::core::notice::within(&format!("could not materialise {subject}"), &e))?;
    temps.push(temp.to_string());
    let mut stored = crate::core::large_memory::Growth::in_engine();
    stored.reach(crate::core::large_memory::stored_bytes(&rows))?;
    crate::core::cancel::temporary_holds(temp, stored);
    let direct = crate::core::rql::executor::direct_fill_target(database, temp).await;
    let head = format!("INSERT INTO {} ({}) VALUES ", temp, quoted.join(", "));
    let mut record = direct.as_ref().and_then(|_| FillRecord::new(&head, database));
    for chunk in fill_parts(&rows) {
        if let Some(reason) = crate::core::cancel::tripped() {
            return Err(reason.eval_error().as_str().to_string());
        }
        let mut tuples: Vec<String> = Vec::with_capacity(if direct.is_some() { 0 } else { chunk.len() });
        let fill_names = match &direct {
            Some(_) => crate::core::rql::executor::fill_columns(quoted.iter().map(String::as_str)),
            None => Vec::new(),
        };
        for row in chunk {
            let literal = |index: usize| -> Result<String, String> {
                let (cell, column) = (&row.columns[index], &columns[index]);
                cell_literal(column, cell).ok_or_else(|| {
                    format!(
                        "{} returned a {:?} value in column '{}' that cannot be stored",
                        subject,
                        column.declared.as_ref().unwrap_or(&cell.column_type),
                        names.get(index).map(String::as_str).unwrap_or("?"),
                    )
                })
            };
            if let Some(target) = &direct
                && row.columns.len() >= columns.len()
            {
                if let Some(record) = record.as_mut() {
                    let parts = (0..columns.len()).map(&literal).collect::<Result<Vec<String>, String>>()?;
                    record.push(&parts, database, tx, temp);
                }
                crate::core::rql::executor::fill_cells_directly(
                    target,
                    &head,
                    &fill_names,
                    &row.columns[..columns.len()],
                    &literal,
                    database,
                    tx,
                )
                .await
                .map_err(|e| crate::core::notice::within(&format!("could not fill {subject}"), &e))?;
                continue;
            }
            let parts = (0..row.columns.len().min(columns.len())).map(literal).collect::<Result<Vec<String>, String>>()?;
            tuples.push(format!("({})", parts.join(", ")));
        }
        if direct.is_some() {
            continue;
        }
        crate::core::rql::executor::run_statement(&format!("{head}{}", tuples.join(", ")), database, tx)
            .await
            .map_err(|e| crate::core::notice::within(&format!("could not fill {subject}"), &e))?;
    }
    if let Some(record) = record.as_mut() {
        record.flush(database, tx, temp);
    }
    Ok(batched)
}

fn temp_name(cte: &str, statement: &str, index: usize) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in statement.bytes().chain(cte.bytes()) {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash ^= fastrand::u64(..);
    let safe: String = cte
        .chars()
        .filter(|c| c.is_alphanumeric() || *c == '_')
        .take(24)
        .collect();
    let name = format!("{}{}_{}_{:x}", TEMP_TABLE_PREFIX, safe, index, hash);
    // An item a client calls `tmp_<16 digits>_x` is no session's table.
    if temporary_session(&name).is_some() {
        return format!("{TEMP_TABLE_PREFIX}x{safe}_{index}_{hash:x}");
    }
    name
}

/// The name the statement gives the relation that [`temp_name`] named `temp`;
/// `None` for any other name.
pub(crate) fn name_in_statement(temp: &str) -> Option<&str> {
    let rest = temp.strip_prefix(TEMP_TABLE_PREFIX)?;
    let mut parts = rest.strip_suffix(IN_ORDER).unwrap_or(rest).rsplitn(3, '_');
    let (hash, index, name) = (parts.next()?, parts.next()?, parts.next()?);
    let made = !hash.is_empty() && hash.bytes().all(|b| b.is_ascii_hexdigit()) && !index.is_empty() && index.bytes().all(|b| b.is_ascii_digit());
    (made && !name.is_empty()).then_some(name)
}

/// How the name of a temporary whose rows stand in an order ends: a series',
/// or a query's with an `ORDER BY`. It is read in that order
/// ([`keeps_order`]), as PostgreSQL reads one, where a scan otherwise gives a
/// table's rows as its workers finish them.
const IN_ORDER: &str = "__in_order";

/// Whether the rows of the relation `name` are read in the order they stand
/// in.
pub(crate) fn keeps_order(name: &str) -> bool {
    name.ends_with(IN_ORDER) && name.starts_with(TEMP_TABLE_PREFIX)
}

/// `temp`, the name of the relation `query`'s rows go to, marked when they
/// come in an order: the query's own, or that of the one relation it reads.
fn named_by_order(temp: String, query: &str) -> String {
    use crate::core::rql::join::find_keyword;
    let ordered = find_keyword(query, "ORDER", 0).is_some()
        || (query.contains(IN_ORDER) && ["JOIN", "GROUP"].iter().all(|word| find_keyword(query, word, 0).is_none()));
    if ordered { temp + IN_ORDER } else { temp }
}

/// What [`replace_relation_references`] expects of the next name.
#[derive(Clone, Copy)]
enum Reading {
    /// Nothing: a column, a function, a keyword.
    Other,
    /// A relation. `target`: the table a statement writes, which is a table
    /// whatever its `WITH` defines.
    Relation { target: bool },
    /// The alias of the relation just read, if it has one.
    Alias(Named),
}

/// The relation just read, as the name looked for sees it.
#[derive(Clone, Copy)]
enum Named {
    /// It is the one replaced.
    Replaced,
    /// Another one of that name: a table of a named schema, a function, the
    /// table written.
    Kept,
    Other,
}

/// One `SELECT` of a statement: what its `FROM` calls by the name looked for.
#[derive(Clone, Copy, Default)]
struct NameScope {
    /// The query around it.
    outer: Option<usize>,
    replaced: bool,
    hidden: bool,
}

/// One bracket, or the statement around them all.
struct NameLevel {
    scope: usize,
    /// The scope it began with: that of the table an `INSERT` writes, which
    /// the query it stores has no part in.
    first: usize,
    outer: Option<usize>,
    /// A query is in it, so that its `FROM` is a clause and not a word of
    /// `EXTRACT(… FROM …)`.
    query: bool,
    /// In a `FROM` list, where a comma separates relations.
    in_from: bool,
    reading: Reading,
}

impl NameLevel {
    /// The relation read last has no alias: it goes by its own name.
    fn settle(&mut self, scopes: &mut [NameScope]) {
        if let Reading::Alias(named) = self.reading {
            match named {
                Named::Replaced => scopes[self.scope].replaced = true,
                Named::Kept => scopes[self.scope].hidden = true,
                Named::Other => {}
            }
            self.reading = Reading::Other;
        }
    }
}

/// The words that end an item of a `FROM` list: none is its alias.
const ENDS_ITEM: &[&str] = &[
    "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "NATURAL", "ON", "USING", "WHERE", "GROUP", "HAVING", "ORDER",
    "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "QUALIFY", "RETURNING", "SET", "VALUES", "DEFAULT",
    "OVERRIDING", "SELECT", "WITH", "TABLESAMPLE", "WHEN", "FROM",
];

/// Replaces references to a CTE *as a relation*, leaving same-named columns
/// alone.
///
/// A CTE may share its name with a column — `WITH domain_id AS (…) INSERT INTO
/// users (…, domain_id, …) SELECT …, domain_id.id, … FROM domain_id` is real
/// migration SQL. Replacing every occurrence rewrote the **column list** too,
/// shifting the insert's columns and surfacing as "column 'Zapier Integration'
/// not found in schema" — the select list read against the wrong columns.
///
/// A name is a relation where a `FROM` list or a `JOIN` names one, and where it
/// qualifies a column (`domain_id.id`) of that relation. Each bracket has its
/// own `FROM` list: in `FROM (SELECT id, k, d FROM t) x` the commas are the
/// select list's, and `k` its column. A qualifier is another relation's when
/// the nearest `FROM` that has one of the name says so: in `SELECT k.id FROM t
/// k` it is `t`'s alias, before the alias is read. A name *preceded* by a dot
/// is a column of something else and is left as it is.
///
/// `from` is the name exactly, as [`split_with`] gives it: `"Abc"` is not
/// `abc`. A bare word is that name in lower case, or as it stands: a rewrite
/// past the fold writes a stored name so.
pub(crate) fn replace_relation_references(sql: &str, from: &str, to: &str) -> String {
    use crate::core::sql_scan::{
        contains_ignore_ascii_case, is_identifier_byte, quoted_end, skip_comment, skip_quoted, starts_with_keyword,
    };
    // (A quote in a name is written twice.)
    if from.is_empty() || !(from.contains('"') || contains_ignore_ascii_case(sql, from.as_bytes())) {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let upper = sql.to_ascii_uppercase();
    let folded = !from.bytes().any(|b| b.is_ascii_uppercase());
    // Whether the bracket at `open` holds a query.
    let holds_a_query = |open: usize| {
        let inside = crate::core::sql_scan::after_leading_comments(&sql[open + 1..]);
        ["SELECT", "WITH", "VALUES", "TABLE", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| starts_with_keyword(inside, w))
    };
    // The next byte that is no blank, and where.
    let next = |at: usize| bytes[at..].iter().position(|b| !b.is_ascii_whitespace()).map(|n| (bytes[at + n], at + n));

    let mut scopes = vec![NameScope::default()];
    let mut levels = vec![NameLevel { scope: 0, first: 0, outer: None, query: true, in_from: false, reading: Reading::Other }];
    // Where the name is: a relation, or a qualifier read in a scope, which is
    // asked once all of them are known.
    let mut found: Vec<(std::ops::Range<usize>, Option<usize>)> = Vec::new();
    // The two words before, and the first byte of what was read last.
    let (mut last, mut before) = ("", "");
    let mut token = 0u8;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let top = levels.len() - 1;
        let level = &mut levels[top];
        let in_quotes = b == b'"';
        if !in_quotes && let Some(end) = skip_quoted(bytes, i) {
            (before, last, token) = (last, "", b);
            i = end.max(i + 1);
            continue;
        }
        if !in_quotes && !is_identifier_byte(b) {
            match b {
                b'(' => {
                    let query = holds_a_query(i);
                    let relation = matches!(level.reading, Reading::Relation { .. });
                    if relation {
                        level.reading = Reading::Alias(Named::Other);
                    }
                    // `FROM (a JOIN b ON …)`: relations of the list around it.
                    let in_from = relation && !query;
                    let outer = Some(level.scope);
                    let scope = if query {
                        scopes.push(NameScope { outer, ..NameScope::default() });
                        scopes.len() - 1
                    } else {
                        level.scope
                    };
                    let reading = if in_from { Reading::Relation { target: false } } else { Reading::Other };
                    levels.push(NameLevel { scope, first: scope, outer, query, in_from, reading });
                }
                b')' => {
                    level.settle(&mut scopes);
                    if top > 0 {
                        levels.pop();
                    }
                }
                b',' => {
                    level.settle(&mut scopes);
                    if level.in_from {
                        level.reading = Reading::Relation { target: false };
                    }
                }
                b'.' => {}
                _ => level.settle(&mut scopes),
            }
            (before, last, token) = (last, "", b);
            i += 1;
            continue;
        }

        let start = i;
        // A name in quotes stands where a bare one does, and is that name
        // exactly. It is no keyword.
        let (word, is_name) = if in_quotes {
            i = quoted_end(bytes, i, b'"').max(i + 1);
            let name = sql.get(start + 1..i - 1).unwrap_or("").replace("\"\"", "\"");
            ("", name == from)
        } else {
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let written = &sql[start..i];
            (&upper[start..i], written == from || (folded && written.eq_ignore_ascii_case(from)))
        };
        let after_dot = start > 0 && bytes[start - 1] == b'.';
        let qualifies = bytes.get(i) == Some(&b'.');
        // Beside a dot it is a name, whatever it spells.
        let keyword = if after_dot || qualifies { "" } else { word };
        let (previous, one_before, read_before) = (last, before, token);
        (before, last, token) = (last, word, b'a');
        match level.reading {
            Reading::Relation { .. } if matches!(keyword, "ONLY" | "LATERAL") => continue,
            // (Some of those words may name a table: `set` does.)
            Reading::Relation { target } if is_name || !ENDS_ITEM.contains(&keyword) => {
                if !qualifies {
                    let called = next(i).is_some_and(|(b, _)| b == b'(');
                    level.reading = Reading::Alias(if !is_name {
                        Named::Other
                    } else if after_dot || called || target {
                        Named::Kept
                    } else {
                        found.push((start..i, None));
                        Named::Replaced
                    });
                }
                continue;
            }
            Reading::Relation { .. } => level.reading = Reading::Other,
            Reading::Alias(_) if keyword == "AS" => continue,
            Reading::Alias(_) if ENDS_ITEM.contains(&keyword) => level.settle(&mut scopes),
            Reading::Alias(_) => {
                if is_name {
                    scopes[level.scope].hidden = true;
                }
                level.reading = Reading::Other;
                continue;
            }
            Reading::Other => {}
        }
        if is_name && qualifies && !after_dot {
            found.push((start..i, Some(level.scope)));
            continue;
        }
        match keyword {
            // Each branch of a UNION has names of its own.
            "SELECT" => {
                scopes.push(NameScope { outer: level.outer, ..NameScope::default() });
                level.scope = scopes.len() - 1;
                level.query = true;
                level.in_from = false;
            }
            "FROM" if level.query && !(previous == "DISTINCT" && matches!(one_before, "IS" | "NOT")) => {
                level.in_from = true;
                level.reading = Reading::Relation { target: previous == "DELETE" };
            }
            "JOIN" => {
                level.in_from = true;
                level.reading = Reading::Relation { target: false };
            }
            // `USING` names relations too — `DELETE … USING victims v` — but
            // in `JOIN b USING (id)` the bracket holds columns.
            "USING" if next(i).is_some_and(|(b, at)| b != b'(' || holds_a_query(at)) => {
                level.in_from = true;
                level.reading = Reading::Relation { target: false };
            }
            "INTO" => level.reading = Reading::Relation { target: true },
            // The statement's own word: not `FOR UPDATE`, `DO UPDATE SET`.
            "UPDATE" if matches!(read_before, 0 | b'(' | b')' | b';') || matches!(previous, "EXPLAIN" | "ANALYZE" | "VERBOSE") => {
                level.in_from = false;
                level.reading = Reading::Relation { target: true };
            }
            // Behind `INSERT INTO k SELECT … FROM k` these are the written
            // table's again.
            "RETURNING" => {
                level.in_from = false;
                level.scope = level.first;
            }
            "CONFLICT" if previous == "ON" && scopes[level.first].hidden => {
                level.in_from = false;
                level.scope = level.first;
            }
            "ORDINALITY" if previous == "WITH" => level.reading = Reading::Alias(Named::Other),
            "WHERE" | "GROUP" | "HAVING" | "ORDER" | "LIMIT" | "OFFSET" | "FETCH" | "FOR" | "UNION" | "INTERSECT" | "EXCEPT" | "WINDOW"
            | "QUALIFY" | "SET" | "VALUES" => level.in_from = false,
            _ => {}
        }
    }
    for level in &mut levels {
        level.settle(&mut scopes);
    }

    // A qualifier no `FROM` here accounts for is the relation's.
    let means_it = |mut scope: Option<usize>| {
        while let Some(at) = scope {
            if scopes[at].replaced || scopes[at].hidden {
                return scopes[at].replaced;
            }
            scope = scopes[at].outer;
        }
        true
    };
    let mut out = String::with_capacity(sql.len() + found.len() * to.len());
    let mut copied = 0usize;
    for (at, scope) in found {
        if means_it(scope) {
            out.push_str(&sql[copied..at.start]);
            out.push_str(to);
            copied = at.end;
        }
    }
    out.push_str(&sql[copied..]);
    out
}

/// Runs each CTE, stores it in a temporary table, and rewrites the statement to
/// read from those tables.
///
/// `Ok(None)` when there is no `WITH` clause. The caller **must** drop
/// [`Materialized::temps`] on every exit path: DDL is not transactional here,
/// so a failed outer statement leaves the temporary tables behind to collide
/// with the next run.
/// Whether a statement opens with a `WITH` clause.
///
/// Cheap enough to ask before deciding whether a statement needs a transaction
/// of its own, which is the one thing a caller must know before parsing.
pub fn has_with_clause(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    trimmed.len() >= 4
        && trimmed.as_bytes()[..4].eq_ignore_ascii_case(b"WITH")
        && trimmed[4..].starts_with(|c: char| c.is_whitespace() || c == '(')
}

/// A client's statement with its `WITH` clauses as they are run: those a part
/// has of its own in the statement's ([`hoist_own_with`],
/// [`hoist_nested_with`]), under names every reader takes
/// ([`plain_item_names`]). `None` when it stays as written.
///
/// Its bare names are folded first, as the whole statement's are in the end
/// (`sql_scan::fold_core_statement`): `Abc` beside `"Abc"` is `abc`.
pub(crate) fn settle_client_with(sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"with") {
        return None;
    }
    let folded = crate::core::sql_scan::fold_unquoted_identifiers(sql);
    let mut settled: Option<String> = None;
    for pass in [hoist_own_with as fn(&str) -> Option<String>, hoist_nested_with, plain_item_names] {
        if let Some(text) = pass(settled.as_deref().unwrap_or(&folded)) {
            settled = Some(text);
        }
    }
    settled
}

/// The items of the statement's `WITH` whose names have a capital, a dot, a
/// quote or anything else no bare word has, under fresh bare names: `WITH
/// "My CTE" AS (…) … FROM "My CTE"`. Some reader below takes `"Abc"` for
/// `abc`, a table `tn` for an item `"TN"`, or ends a name at its bracket, and
/// one written once more loses its quotes.
///
/// An item whose name stands where it is no relation's (a label, the table
/// written, a row as a value), or which a `WITH` further in gives again,
/// keeps it. `None` when nothing is renamed.
fn plain_item_names(sql: &str) -> Option<String> {
    if !sql.contains('"') {
        return None;
    }
    let sql = sql.trim_start();
    let front = if crate::core::sql_scan::starts_with_keyword(sql, "INSERT") { Some(hoist_insert_with(sql)?) } else { None };
    let sql = front.as_deref().unwrap_or(sql);
    let (mut defs, mut rest) = split_with(sql).ok()??;
    let bare = |name: &str| name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b >= 0x80);
    if defs.iter().all(|d| bare(&d.name)) {
        return None;
    }
    let lower = sql.to_ascii_lowercase();
    let mut count = 0usize;
    let mut renamed = false;
    for k in 0..defs.len() {
        let name = defs[k].name.clone();
        if bare(&name) || defs.iter().filter(|d| d.name == name).count() > 1 {
            continue;
        }
        let key = name.to_ascii_lowercase();
        let given_again = |text: &str| crate::core::rql::views::cte_names(text).contains(&key);
        if given_again(&rest) || defs.iter().any(|d| given_again(&d.body)) {
            continue;
        }
        let new = loop {
            count += 1;
            crate::core::cancel::text_read(lower.len());
            let candidate = format!("rdb_with_{}_{count}", bare_stem(&name));
            if !lower.contains(&candidate) {
                break candidate;
            }
        };
        // One that does not recurse and names itself reads what has that name
        // around it.
        let first = if defs[k].recursive { 0 } else { k + 1 };
        let bodies: Vec<String> = defs[first..].iter().map(|d| replace_relation_references(&d.body, &name, &new)).collect();
        let after = replace_relation_references(&rest, &name, &new);
        let quoted = crate::core::rql::views::quote_ident(&name);
        if after.contains(&quoted) || bodies.iter().any(|b| b.contains(&quoted)) {
            continue;
        }
        for (def, body) in defs[first..].iter_mut().zip(bodies) {
            def.body = body;
        }
        rest = after;
        defs[k].name = new;
        renamed = true;
    }
    if !renamed {
        return None;
    }
    let clauses: Vec<String> = defs.iter().map(|d| format!("{} AS ({})", d.head(), d.body)).collect();
    let recursive = if defs.iter().any(|d| d.recursive) { "RECURSIVE " } else { "" };
    Some(format!("WITH {recursive}{} {rest}", clauses.join(", ")))
}

/// A `WITH` inside a derived table or another definition, `FROM (WITH q AS
/// (…) SELECT … FROM q) x`, moved to the statement's own `WITH` under a name
/// nothing else in the statement has: only that one is run. A derived table
/// with one was "cannot parse subquery", and a recursive one "Table not
/// found". The definitions keep their place in the order, each before the
/// definition it was written in, so what it could name it still can.
///
/// One that reads a row of the query around it, or writes, is left as it is.
/// `None` when nothing is moved.
pub(crate) fn hoist_nested_with(sql: &str) -> Option<String> {
    let opens_a_with = |text: &str| {
        memchr::memchr_iter(b'(', text.as_bytes()).any(|open| starts_with_with(text[open + 1..].trim_start()))
    };
    if !opens_a_with(sql) {
        return None;
    }
    let sql = sql.trim_start();
    if !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql, w)) {
        return None;
    }
    // `INSERT INTO t WITH …` has its own definitions behind the target.
    let moved_front = hoist_insert_with(sql);
    let sql = moved_front.as_deref().unwrap_or(sql);
    let (defs, mut rest) = match split_with(sql).ok()? {
        Some((defs, rest)) => (defs, rest),
        None => (Vec::new(), sql.to_string()),
    };
    let lower = sql.to_ascii_lowercase();
    let mut count = 0usize;
    let mut fresh = |name: &str| loop {
        count += 1;
        crate::core::cancel::text_read(lower.len());
        let candidate = format!("{}_{count}", bare_stem(name));
        if !lower.contains(&candidate) {
            return candidate;
        }
    };
    let recursed = |d: &CteDef| d.recursive && names_itself(&d.body, &d.name);
    // `r AS (WITH RECURSIVE r AS (…) … FROM r)`: the name is the inner one's.
    let given_again = |d: &CteDef| {
        matches!(split_with(&d.body), Ok(Some((own, _))) if own.first().is_some_and(|o| o.name == d.name && (o.recursive || !names_itself(&o.body, &o.name))))
    };
    let mut all: Vec<CteDef> = Vec::new();
    let mut moved = false;
    for mut def in defs {
        // A recursion's own working rows are not there before it.
        let own = (recursed(&def) && !given_again(&def)).then(|| def.name.clone());
        // In its parentheses, so that a body which is a `WITH` itself is
        // found as one inside it is.
        let mut body = format!("({})", def.body);
        while let Some(inner) = take_nested_with(&mut body, own.as_deref(), &mut fresh) {
            all.extend(inner);
            moved = true;
        }
        def.body = body[1..body.len() - 1].to_string();
        all.push(def);
    }
    while let Some(inner) = take_nested_with(&mut rest, None, &mut fresh) {
        all.extend(inner);
        moved = true;
    }
    if !moved {
        return None;
    }
    // `RECURSIVE` is the whole clause's: a definition that reads a table of
    // its own name would read itself by it.
    let recursive = all.iter().any(recursed);
    if recursive && all.iter().any(|d| !d.recursive && names_itself(&d.body, &d.name)) {
        return None;
    }
    let clauses: Vec<String> = all.iter().map(|d| format!("{} AS ({})", d.head(), d.body)).collect();
    Some(format!("WITH {}{} {}", if recursive { "RECURSIVE " } else { "" }, clauses.join(", "), rest))
}

/// The `WITH` a writing part of a `WITH` statement has of its own, `x AS
/// (WITH y AS (…) INSERT INTO t …)` or `x AS (INSERT INTO t WITH y AS (…)
/// SELECT …)`, and that of the `INSERT` after the clause, moved to the
/// statement's: only that one is run, and only a part that starts with its
/// write is seen to be one. The definitions come before the part they were
/// written in, under a fresh name where theirs is used outside it.
///
/// `None` when there is none, and for one this cannot move, which is refused
/// when it is run.
pub(crate) fn hoist_own_with(sql: &str) -> Option<String> {
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    let sql = after_leading_comments(sql).trim_start();
    if !starts_with_with(sql) {
        return None;
    }
    // Two of the word, or none is inside.
    let lower = sql.to_ascii_lowercase();
    if memchr::memmem::find_iter(lower.as_bytes(), b"with").nth(1).is_none() {
        return None;
    }
    let writes = |text: &str| ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| starts_with_keyword(text, w));
    // A writing part's own definitions, and the write.
    let own = |part: &str| -> Option<(Vec<CteDef>, String)> {
        let part = after_leading_comments(part.trim());
        let front = if writes(part) { Some(hoist_insert_with(part)?) } else { None };
        let (own, write) = split_with(front.as_deref().unwrap_or(part)).ok()??;
        let write = after_leading_comments(write.trim()).to_string();
        // PostgreSQL takes a write in the outermost clause only.
        let reads = own.iter().all(|d| !writes(after_leading_comments(d.body.trim())));
        (writes(&write) && reads).then_some((own, write))
    };
    let (defs, rest) = split_with(sql).ok()??;
    let parts: Vec<Option<(Vec<CteDef>, String)>> = defs.iter().map(|d| own(&d.body)).chain(std::iter::once(own(&rest))).collect();
    if parts.iter().all(Option::is_none) {
        return None;
    }
    let mut count = 0usize;
    let mut fresh = |name: &str| loop {
        count += 1;
        crate::core::cancel::text_read(lower.len());
        let candidate = format!("{}_{count}", bare_stem(name));
        if !lower.contains(&candidate) {
            return candidate;
        }
    };
    // Every part's text but the one at `at`.
    let elsewhere = |at: usize, own_name: &str| {
        // (A quote in a name is written twice.)
        let name = own_name.to_ascii_lowercase().replace('"', "\"\"");
        defs.iter().enumerate().any(|(i, d)| {
            d.name.eq_ignore_ascii_case(own_name) || (i != at && d.body.to_ascii_lowercase().contains(&name))
        }) || (at < defs.len() && rest.to_ascii_lowercase().contains(&name))
    };
    let mut moved: Vec<(Vec<CteDef>, Option<String>)> = Vec::new();
    for (at, part) in parts.into_iter().enumerate() {
        let Some((mut own, mut write)) = part else {
            moved.push((Vec::new(), None));
            continue;
        };
        let target = dml_target(&write);
        for k in 0..own.len() {
            let name = own[k].name.clone();
            own[k].recursive = own[k].recursive && names_itself(&own[k].body, &name);
            // One that reads the outer definition of its name needs another.
            if !elsewhere(at, &name) {
                continue;
            }
            // `DELETE FROM t` of a table named as the definition is: which of
            // the two a word means is not told apart here.
            if target.as_deref() == Some(name.as_str()) {
                return None;
            }
            let new = fresh(&name);
            let first = if own[k].recursive { k } else { k + 1 };
            for reader in &mut own[first..] {
                reader.body = replace_relation_references(&reader.body, &name, &new);
            }
            write = replace_relation_references(&write, &name, &new);
            own[k].name = new;
        }
        moved.push((own, Some(write)));
    }
    let mut all: Vec<CteDef> = Vec::new();
    let mut after = rest.clone();
    for (at, (own, write)) in moved.into_iter().enumerate() {
        all.extend(own);
        match defs.get(at) {
            Some(d) => all.push(CteDef {
                name: d.name.clone(),
                body: write.unwrap_or_else(|| d.body.clone()),
                columns: d.columns.clone(),
                recursive: d.recursive && names_itself(&d.body, &d.name),
            }),
            None => after = write.unwrap_or(after),
        }
    }
    // As in `hoist_nested_with`: `RECURSIVE` is the whole clause's.
    let recursive = all.iter().any(|d| d.recursive);
    if recursive && all.iter().any(|d| !d.recursive && names_itself(&d.body, &d.name)) {
        return None;
    }
    let clauses: Vec<String> = all.iter().map(|d| format!("{} AS ({})", d.head(), d.body)).collect();
    Some(format!("WITH {}{} {after}", if recursive { "RECURSIVE " } else { "" }, clauses.join(", ")))
}

/// Takes the innermost `(WITH … SELECT …)` out of `text`, leaving its SELECT
/// in the parentheses, and gives its definitions under fresh names. `None`
/// when there is none [`hoist_nested_with`] may move.
fn take_nested_with(
    text: &mut String,
    within_recursion: Option<&str>,
    fresh: &mut impl FnMut(&str) -> String,
) -> Option<Vec<CteDef>> {
    // The whole text again for each one taken.
    crate::core::cancel::text_read(text.len());
    let mut opens: Vec<usize> = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' && starts_with_with(text[i + 1..].trim_start()) {
            opens.push(i);
        }
        i += 1;
    }
    // The last one opened has none inside it.
    for open in opens.into_iter().rev() {
        let Some(close) = matching_paren(text, open) else { continue };
        let group = text[open + 1..close].trim();
        // Of a `LATERAL` item, whose rows are another item's.
        let before = text[..open].trim_end();
        let lateral = before.len() >= 7 && before.is_char_boundary(before.len() - 7) && before[before.len() - 7..].eq_ignore_ascii_case("LATERAL");
        if lateral || reads_around(group) || within_recursion.is_some_and(|name| names_itself(group, name)) {
            continue;
        }
        let Ok(Some((mut defs, mut query))) = split_with(group) else { continue };
        let reads = |text: &str| {
            let t = text.trim_start();
            t.starts_with('(') || ["SELECT", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(t, w))
        };
        // One left inside, which may give a name again, keeps this one here.
        let holds_one = memchr::memchr_iter(b'(', group.as_bytes()).any(|p| starts_with_with(group[p + 1..].trim_start()));
        if holds_one || !reads(&query) || !defs.iter().all(|d| reads(&d.body)) {
            continue;
        }
        for k in 0..defs.len() {
            let name = defs[k].name.clone();
            let new = fresh(&name);
            // A definition that does not recurse and names itself reads what
            // has that name around it.
            if defs[k].recursive && names_itself(&defs[k].body, &name) {
                defs[k].body = replace_relation_references(&defs[k].body, &name, &new);
            } else {
                defs[k].recursive = false;
            }
            for later in &mut defs[k + 1..] {
                later.body = replace_relation_references(&later.body, &name, &new);
            }
            query = replace_relation_references(&query, &name, &new);
            defs[k].name = new;
        }
        text.replace_range(open + 1..close, &query);
        return Some(defs);
    }
    None
}

/// Whether `group`, a parenthesised query, qualifies a column by a name none
/// of its own relations has: a row of the query around it.
pub(crate) fn reads_around(group: &str) -> bool {
    use crate::core::rql::lock_set::{is_kw, relation_references, tokens_spanned, Tok};
    let references = relation_references(group);
    let (toks, spans) = tokens_spanned(group);
    let word = |i: usize| group[spans[i].clone()].trim_matches('"').to_ascii_lowercase();
    // A relation's name, or a word that stands for itself (an alias does).
    let mut named: ahash::HashSet<String> = references.iter().map(|r| r.name.to_ascii_lowercase()).collect();
    for i in 0..toks.len() {
        let qualified = i > 0 && toks[i - 1] == Tok::Punct('.');
        if toks.get(i + 1) != Some(&Tok::Punct('.')) && !qualified {
            named.insert(word(i));
        }
    }
    (0..toks.len()).any(|i| {
        toks.get(i + 1) == Some(&Tok::Punct('.'))
            && !(i > 0 && toks[i - 1] == Tok::Punct('.'))
            && !(i > 0 && (is_kw(&toks[i - 1], "FROM") || is_kw(&toks[i - 1], "JOIN")))
            && !references.iter().any(|r| r.span.contains(&spans[i].start))
            && word(i).starts_with(|c: char| c.is_alphabetic() || c == '_')
            && !["public", "pg_catalog", "information_schema"].contains(&word(i).as_str())
            && !named.contains(&word(i))
    })
}

/// `INSERT INTO t [(cols)] WITH a AS (…) SELECT …` rewritten as
/// `WITH a AS (…) INSERT INTO t [(cols)] SELECT …`, and `None` for any other
/// statement.
///
/// The two mean the same thing in PostgreSQL: a non-recursive CTE is visible
/// to the query it is attached to, and here that query is the whole row
/// source. Only the leading form was recognised, so the trailing one reached
/// the insert path with its `WITH` intact and ran the CTE body as if it were
/// the row source — "cannot parse subquery", or "a subquery used as a value
/// returned 2 rows". Moving the clause to the front hands it to the
/// materialisation every other CTE goes through, `ON CONFLICT` and
/// `RETURNING` included, since they stay where they were.
///
/// `CREATE TABLE t AS WITH a AS (…) SELECT … [WITH NO DATA]` is moved the
/// same way, for the same reason: left in place its CTE body reached the
/// statement's scalar-subquery pass and was refused as a subquery returning
/// more than one row.
pub fn hoist_insert_with(sql: &str) -> Option<String> {
    let (head, source, tail) = match crate::core::rql::lexer_ir::insert_select_source(sql) {
        Some((head, source)) => (head, source, ""),
        None => {
            let ctas = crate::core::rql::ctas::parse(sql)?;
            let span = ctas.query_span;
            (&sql[..span.start], &sql[span.clone()], &sql[span.end..])
        }
    };
    if !starts_with_with(source) {
        return None;
    }
    let (defs, rest) = split_with(source).ok()??;
    // A table made after a MERGE is made from where its WITH stands
    // (`merge::split_with_merge`): moved, the MERGE was run as a query.
    let merges = |d: &CteDef| crate::core::rql::merge::is_merge(crate::core::sql_scan::after_leading_comments(d.body.trim()));
    if crate::core::sql_scan::starts_with_keyword(head.trim_start(), "CREATE") && defs.iter().any(merges) {
        return None;
    }
    // Rebuilt with what the clause said beyond names and bodies: dropping
    // `RECURSIVE` ran a recursive body as a plain UNION over whatever table
    // shares the CTE's name, and dropping a column list renamed the columns.
    let clauses: Vec<String> = defs.iter().map(|def| format!("{} AS ({})", def.head(), def.body)).collect();
    let recursive = if defs.iter().any(|d| d.recursive) { "RECURSIVE " } else { "" };
    Some(format!("WITH {recursive}{} {} {}{}", clauses.join(", "), head.trim_end(), rest, tail))
}

/// The definitions of `defs` that nothing reads, by place: neither the
/// statement `rest`, nor a part that writes, nor a definition one of these
/// reads. PostgreSQL does not run such a query; a part that writes is always
/// run. A name that may be read counts as read.
pub(crate) fn unread_items(defs: &[CteDef], rest: &str) -> Vec<usize> {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    let reads = |text: &str, name: &str| {
        contains_ignore_ascii_case(text, name.as_bytes())
            && (names_itself(text, name)
                || contains_ignore_ascii_case(text, b"table")
                || super::lock_set::relation_references(text).iter().any(|r| !r.is_written() && r.name.eq_ignore_ascii_case(name)))
    };
    let queries = |def: &CteDef| {
        let body = after_leading_comments(&def.body).trim_start();
        starts_with_keyword(body, "SELECT") || starts_with_keyword(body, "VALUES")
    };
    let mut unread: Vec<usize> = (0..defs.len()).filter(|&k| queries(&defs[k])).collect();
    // A name in quotes in quotes, or given twice: left to its reader.
    if unread.iter().any(|&k| defs[k].name.contains('"') || defs.iter().filter(|d| d.name.eq_ignore_ascii_case(&defs[k].name)).count() > 1) {
        return Vec::new();
    }
    let mut run: Vec<&str> = std::iter::once(rest)
        .chain(defs.iter().filter(|d| !queries(d)).map(|d| d.body.as_str()))
        .collect();
    while let Some(text) = run.pop() {
        if unread.is_empty() {
            break;
        }
        unread.retain(|&k| {
            let read = reads(text, &defs[k].name);
            if read {
                run.push(defs[k].body.as_str());
            }
            !read
        });
    }
    unread
}

pub async fn materialize(
    sql: &str,
    database: &Arc<Database>,
    // The statement's transaction. A data-modifying CTE runs inside it, so its
    // writes stand or fall with the statement rather than committing on their
    // own — `FROZEN_TX` means there is none and each body autocommits.
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<Materialized>, String> {
    let mut temps: Vec<String> = Vec::new();
    // A statement with several CTEs can fail on a later one having already
    // materialised the earlier ones. The caller only drops what it is handed,
    // and an `Err` hands it nothing — so the tables created so far are dropped
    // here before the error propagates. Without this, one failing statement
    // leaks a full table per CTE that had already succeeded.
    match materialize_inner(sql, database, &mut temps, tx).await {
        Ok(result) => Ok(result),
        Err(e) => {
            drop_temps(database, &temps, tx).await;
            Err(e)
        }
    }
}

/// `JOIN … USING` and `NATURAL JOIN` with what was a CTE: it is a relation
/// now, with columns to read (`join_using`). It was "JOIN of 'c' is missing
/// its ON condition".
fn using_over_built(text: &str, database: &Arc<Database>) -> Result<Option<String>, String> {
    crate::core::rql::join_using::rewrite_statement(text, &|name| relation_labels(name, database))
        .transpose()
        .map_err(|(_, message)| message)
}

/// The refusal (25006) of a statement with a definition, `body`, that writes
/// a table in a read-only transaction, worded for the statement `outer` the
/// definitions stand before, as PostgreSQL's is. A temporary table may be
/// written there.
fn read_only_refusal(body: &str, outer: &str) -> Option<String> {
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    const WRITES: [&str; 4] = ["INSERT", "UPDATE", "DELETE", "MERGE"];
    let body = after_leading_comments(body.trim());
    if !WRITES.iter().any(|w| starts_with_keyword(body, w)) || !super::sequence::session::is_read_only() {
        return None;
    }
    let target = body
        .split_whitespace()
        .skip(1)
        .find(|word| !["INTO", "FROM", "ONLY"].iter().any(|k| word.eq_ignore_ascii_case(k)));
    if target.is_some_and(|name| name.trim_start_matches('"').starts_with(TEMP_TABLE_PREFIX)) {
        return None;
    }
    let outer = after_leading_comments(outer.trim());
    let verb = WRITES.iter().find(|w| starts_with_keyword(outer, w)).copied().unwrap_or("SELECT");
    Some(format!("cannot execute {verb} in a read-only transaction"))
}

/// Whether `text` gives a row, or none, for each row of the one relation in
/// its `FROM`, as that is read.
fn reads_one_by_one(text: &str) -> bool {
    use crate::core::rql::distinct_on::{has_word, word_positions};
    // Joined, sorted, grouped or counted, its rows are known with the others.
    const TOGETHER: [&str; 15] = [
        "JOIN", "ORDER", "GROUP", "HAVING", "DISTINCT", "LIMIT", "OFFSET", "FETCH", "WINDOW", "OVER", "UNION", "INTERSECT",
        "EXCEPT", "FOR", "INTO",
    ];
    let text = crate::core::sql_scan::after_leading_comments(text).trim();
    if !crate::core::sql_scan::starts_with_keyword(text, "SELECT") || word_positions(text, "SELECT").count() != 1 {
        return false;
    }
    let mut from = word_positions(text, "FROM");
    let (Some(at), None) = (from.next(), from.next()) else { return false };
    let source = &text[at + 4..word_positions(text, "WHERE").next().filter(|w| *w > at).unwrap_or(text.len())];
    // (A call this does not know may fold the rows, or use them otherwise.)
    !source.contains([',', '('])
        && !TOGETHER.iter().any(|w| has_word(text, w))
        && crate::core::rql::executor::calls_answer_alike(text)
}

/// Whether the rows of the definition at `at` are read by one query alone and
/// come out of the statement one by one ([`reads_one_by_one`]), through any
/// definitions between.
fn read_one_by_one(defs: &[CteDef], at: usize, statement: &str) -> bool {
    let name = &defs[at].name;
    // As a word of its own, in quotes or not: more than names it.
    let may_name = |text: &str| {
        let ident = |b: Option<&u8>| b.is_some_and(|b| crate::core::sql_scan::is_identifier_byte(*b));
        let (text, name) = (text.as_bytes(), name.as_bytes());
        name.is_empty()
            || name.contains(&b'"')
            || text.windows(name.len()).enumerate().any(|(i, w)| {
                w.eq_ignore_ascii_case(name) && !ident(i.checked_sub(1).and_then(|i| text.get(i))) && !ident(text.get(i + name.len()))
            })
    };
    let by = |text: &str| reads_one_by_one(text) && replace_relation_references(text, name, "__rdb_with_item") != text;
    let writes = |def: &CteDef| def.recursive || !crate::core::sql_scan::starts_with_keyword(def.body.trim_start(), "SELECT");
    if defs.iter().any(writes) {
        return false;
    }
    let mut later = (at + 1..defs.len()).filter(|i| may_name(&defs[*i].body));
    match (later.next(), later.next(), may_name(statement)) {
        (None, None, true) => by(statement),
        (Some(next), None, false) => by(&defs[next].body) && read_one_by_one(defs, next, statement),
        _ => false,
    }
}

async fn materialize_inner(
    sql: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<Materialized>, String> {
    let own = crate::core::row::late_error::take_own(sql);
    let Some((mut defs, rest)) = split_with(sql)? else {
        return Ok(None);
    };
    if rest.trim().is_empty() {
        return Err("a WITH clause with no statement after it".to_string());
    }
    // Before any of them runs.
    if let Some(refusal) = defs.iter().find_map(|def| read_only_refusal(&def.body, &rest)) {
        return Err(refusal);
    }
    let unread = unread_items(&defs, &rest);
    if !unread.is_empty() {
        let unread = crate::pgwire::sound_items(database, &defs, unread).await;
        let mut place = 0usize;
        defs.retain(|_| {
            place += 1;
            !unread.contains(&(place - 1))
        });
    }
    crate::owner_probe!(crate::core::mvcc::owner::probe::Site::Cte, tx, database);

    let mut rewritten = rest;

    // Which temporary table each CTE published, by name.
    //
    // Deliberately not `temps` positionally zipped against `defs`: `temps` also
    // holds the tables a *derived table inside a body* needed, and a CTE that
    // publishes nothing pushes none at all — so position `i` is not CTE `i`.
    // It was, until a body containing `FROM (SELECT …) x` added an entry ahead
    // of its own, and every later CTE then read the derived table instead of
    // the CTE it named. The rows were real and the query looked fine.
    let mut published: Vec<(String, String)> = Vec::new();

    for (index, def) in defs.iter().enumerate() {
        // Earlier CTEs are visible to later ones, so rewrite the body too.
        let mut body = def.body.clone();
        for (name, temp) in &published {
            body = replace_relation_references(&body, name, temp);
        }

        if def.recursive && names_itself(&body, &def.name) {
            let temp = materialize_recursive(def, &body, sql, index, database, temps, tx).await?;
            rewritten = replace_relation_references(&rewritten, &def.name, &temp);
            published.push((def.name.clone(), temp));
            continue;
        }
        if let Some(text) = using_over_built(&body, database)? {
            body = text;
        }

        // A CTE body may modify data — `WITH x AS (INSERT … RETURNING id)` —
        // in which case it runs for its effect and publishes the RETURNING
        // rows. PostgreSQL runs such a CTE exactly once, which is what
        // materialising in order already gives.
        let modifies = !matches!(
            body.trim_start()
                .get(..6)
                .map(|w| w.to_ascii_uppercase())
                .as_deref(),
            Some("SELECT")
        );

        // `RETURNING <constants>` names no column of the table, so the clause is
        // dropped and the constants rebuilt from the row count.
        if modifies {
            if let Some(literals) = returning_constants(&body) {
                let (head, _) = crate::core::rql::lexer_ir::returning_split(&body)
                    .ok_or_else(|| format!("the WITH clause '{}' lost its RETURNING", def.name))?;
                let affected =
                    crate::core::rql::executor::run_statement_affected(head, database, tx)
                        .await
                        .map_err(|e| crate::core::notice::within(&format!("the WITH clause '{}' failed", def.name), &e))?;

                let labels: Vec<String> = renamed((0..literals.len()).map(|i| format!("col{}", i + 1)).collect(), def)?;
                let temp = temp_name(&def.name, sql, index);
                let columns: Vec<String> =
                    labels.iter().map(|name| format!("{} TEXT", name)).collect();
                create_temporary(
                    &format!("CREATE TABLE {} ({})", temp, columns.join(", ")),
                    database,
                    tx,
                )
                .await
                .map_err(|e| {
                    crate::core::notice::within(&format!("could not materialise the WITH clause '{}'", def.name), &e)
                })?;
                temps.push(temp.clone());

                if affected > 0 {
                    let tuple = format!("({})", literals.join(", "));
                    let tuples: Vec<String> = (0..affected).map(|_| tuple.clone()).collect();
                    crate::core::rql::executor::run_statement(
                        &format!(
                            "INSERT INTO {} ({}) VALUES {}",
                            temp,
                            labels.join(", "),
                            tuples.join(", ")
                        ),
                        database,
                        tx,
                    )
                    .await
                    .map_err(|e| crate::core::notice::within(&format!("could not fill the WITH clause '{}'", def.name), &e))?;
                }

                rewritten = replace_relation_references(&rewritten, &def.name, &temp);
                // Registered by name so a later CTE referencing this one finds
                // it, exactly as the ordinary path does.
                published.push((def.name.clone(), temp));
                continue;
            }
        }

        // A body of named constants is one `VALUES` row, with no query to run.
        if !modifies {
            if let Some(mut constants) = constant_body(&body) {
                let named = renamed(constants.iter().map(|c| c.label.clone()).collect(), def)?;
                for (c, label) in constants.iter_mut().zip(named) {
                    c.label = label;
                }
                let temp = temp_name(&def.name, sql, index);
                let columns: Vec<String> = constants
                    .iter()
                    .map(|c| format!("{} {}", c.label, c.sql_type))
                    .collect();
                let labels: Vec<&str> = constants.iter().map(|c| c.label.as_str()).collect();
                refuse_repeated_labels(&labels, &format!("the WITH clause '{}'", def.name))?;
                let values: Vec<&str> = constants.iter().map(|c| c.value.as_str()).collect();
                create_temporary(
                    &format!("CREATE TABLE {} ({})", temp, columns.join(", ")),
                    database,
                    tx,
                )
                .await
                .map_err(|e| {
                    crate::core::notice::within(&format!("could not materialise the WITH clause '{}'", def.name), &e)
                })?;
                temps.push(temp.clone());
                crate::core::rql::executor::run_statement(
                    &format!(
                        "INSERT INTO {} ({}) VALUES ({})",
                        temp,
                        labels.join(", "),
                        values.join(", ")
                    ),
                    database,
                    tx,
                )
                .await
                .map_err(|e| crate::core::notice::within(&format!("could not fill the WITH clause '{}'", def.name), &e))?;
                rewritten = replace_relation_references(&rewritten, &def.name, &temp);
                published.push((def.name.clone(), temp));
                continue;
            }
        }

        // `WITH r AS (SELECT …, row_number() OVER (…) AS rn FROM t) SELECT …
        // FROM r WHERE rn = 1`: only the rows the query reads are built
        // (`derived_pushdown`).
        // Not the copy a column-only table is read through
        // (`columnar::exec::fallback`), which is narrowed already by what the
        // engine plans. Given the condition the engine declined, it was
        // declined too, and copied again without end.
        let a_copy = database.schema_view(&def.name).is_some_and(|v| v.schema().special.is_column_only())
            && names_itself(&def.body, &def.name);
        // (With a column list, the body read under the names it gives.)
        let named = match &def.columns {
            _ if modifies || a_copy => None,
            None => Some((body.clone(), 0)),
            Some(columns) => crate::core::rql::derived_pushdown::with_names(&body, columns),
        };
        if let Some((named, listed)) = named {
            const MARKER: &str = "__rdb_with_item";
            let marked = replace_relation_references(&rewritten, &def.name, MARKER);
            let quoted = format!("\"{}\"", def.name).to_ascii_lowercase();
            let elsewhere = defs[index + 1..]
                .iter()
                .any(|later| later.body.to_ascii_lowercase().contains(&def.name.to_ascii_lowercase()))
                || rewritten.to_ascii_lowercase().contains(&quoted);
            if !elsewhere {
                if let Some(cut) = crate::core::rql::derived_pushdown::first_rows_of_with(&marked, MARKER, &named) {
                    body = cut;
                } else if let Some(keyed) = crate::core::rql::derived_pushdown::keyed_with(&marked, MARKER, &named, database) {
                    // Its own select list again: only what follows changed.
                    match keyed.strip_prefix(&named[..listed]) {
                        Some(_) if listed == 0 => body = keyed,
                        Some(rest) => body = format!("{}{rest}", &body[..body.len() - (named.len() - listed)]),
                        None => {}
                    }
                }
            }
        }

        // Nor what the statement reads nothing of (`unread_columns`).
        if !modifies && !a_copy {
            use crate::core::rql::unread_columns::{limited, pruned};
            let later: Vec<_> =
                defs[index + 1..].iter().map(|d| (d.name.as_str(), d.body.as_str(), d.columns.is_some())).collect();
            if let Some(cut) = pruned(&body, &def.name, def.columns.as_deref(), &later, &rewritten, database) {
                body = cut;
            }
            let name = def.name.to_ascii_lowercase();
            if !later.iter().any(|(_, of_later, _)| of_later.to_ascii_lowercase().contains(&name))
                && let Some(cut) = limited(&body, &def.name, &rewritten)
            {
                body = cut;
            }
        }

        // A CTE body may itself select from a derived table. Those are
        // materialised in the statement path, which runs *after* this — so a
        // body reaching the scan with `FROM (SELECT …) x` still in it was
        // reported as `relation '(' does not exist`. Rewriting it here, before
        // the body runs, is the only point at which it can be caught.
        // (An error at a row of it may wait until the statement has read
        // those before, `row::late_error`.)
        let own = own && !modifies && read_one_by_one(&defs, index, &rewritten);
        let derived = if own {
            Box::pin(crate::core::row::late_error::stored(&body, materialize_derived(&body, database, tx))).await?
        } else {
            materialize_derived(&body, database, tx).await?
        };
        let body_owned;
        let body = match &derived {
            Some(d) => {
                body_owned = d.rewritten.clone();
                temps.extend(d.temps.iter().cloned());
                body_owned.as_str()
            }
            None => body.as_str(),
        };

        // A later CTE or the statement itself can still fail after this body
        // wrote, and an in-place overwrite would outlive the abort
        // (`TransactionManager::forbid_in_place`).
        if modifies {
            database.transactions.forbid_in_place(tx);
        }
        // A data-modifying CTE with no `RETURNING` is legal and runs purely for
        // its effect. It publishes no columns, so it cannot be referenced and
        // needs no temporary table — running it is the whole job. Decided
        // before the body runs: it was checked after the run below, which had
        // already executed it, so the body ran twice (`n = n + 1` added 2).
        if modifies && crate::core::rql::lexer_ir::returning_split(body).is_none() {
            crate::core::rql::executor::run_statement(body, database, tx)
                .await
                .map_err(|e| crate::core::notice::within(&format!("the WITH clause '{}' failed", def.name), &e))?;
            continue;
        }
        let (rows, scales) = if modifies {
            // Returned cells are read straight from storage, at the scales
            // the client's copy of them is rendered by.
            let scales = crate::core::rql::lexer_s1::recognize_query_purpose(body)
                .and_then(|purpose| crate::pgwire::purpose_returning_scales(database, &purpose));
            crate::core::rql::executor::run_returning_rows(body, database, tx)
                .await
                .map(|rows| (rows, scales))
        } else if own {
            Box::pin(crate::core::row::late_error::stored(body, rows_to_store(body, sql, true, database, tx))).await
        } else {
            rows_to_store(body, sql, false, database, tx).await
        }
        .map_err(|e| crate::core::notice::within(&format!("the WITH clause '{}' failed", def.name), &e))?;

        let labels: Vec<String> = if modifies {
            renamed(
                returning_labels(&body, database).ok_or_else(|| {
                    format!(
                        "the WITH clause '{}' modifies data but has no RETURNING clause to name \
                         its columns",
                        def.name
                    )
                })?,
                def,
            )?
        } else {
            query_labels(def, body, database).await?
        };

        let temp = named_by_order(temp_name(&def.name, sql, index), body);

        // Timed from here rather than from the top of the loop: the body has
        // already run, and a body containing its own derived table has already
        // materialised that through `materialize_query`, which counts itself.
        // Starting the clock earlier would count the nested relation twice.
        #[cfg(feature = "query_stats")]
        let materialising = std::time::Instant::now();

        // Typed by the body's description rather than by its rows, which also
        // types an empty result: a TEXT placeholder there made `@>` on an
        // empty CTE's document column an error instead of no rows.
        let mut created = false;
        let built = build_relation(
            body,
            &temp,
            &labels,
            rows,
            scales.as_deref(),
            &format!("the WITH clause '{}'", def.name),
            database,
            tx,
            &mut created,
        )
        .await;
        // Recorded whether or not the fill succeeded, so a failure part-way
        // still gets cleaned up.
        if created {
            temps.push(temp.clone());
        }
        built?;

        // One relation built. A CTE that failed part-way is not counted — the
        // `?` above carries the error out — which is the right answer: nothing
        // usable was produced, and the statement is recorded as the failure it
        // was.
        #[cfg(feature = "query_stats")]
        crate::core::query_stats::note_materialised(
            materialising.elapsed().as_micros().min(u64::MAX as u128) as u64,
        );

        rewritten = replace_relation_references(&rewritten, &def.name, &temp);
        published.push((def.name.clone(), temp));
    }
    if let Some(text) = using_over_built(&rewritten, database)? {
        rewritten = text;
    }
    // `k IN (SELECT … WHERE b.id = a.id)` over a join of what was built: whose
    // column `k` is can be told now, and what places the subquery needs it.
    if let Some(text) = crate::core::rql::outer_columns::qualify_columns_in(database, &rewritten) {
        rewritten = text;
    }

    Ok(Some(Materialized {
        rewritten,
        temps: std::mem::take(temps),
    }))
}

/// `labels` with the names a column list gives (`WITH t (a, b) AS …`): the
/// first ones renamed, the rest kept, as PostgreSQL does; more names than
/// columns is its 42P10.
fn renamed(mut labels: Vec<String>, def: &CteDef) -> Result<Vec<String>, String> {
    let Some(columns) = &def.columns else {
        return Ok(labels);
    };
    if columns.len() > labels.len() {
        return Err(format!(
            "WITH query \"{}\" has {} columns available but {} columns specified",
            def.name,
            labels.len(),
            columns.len()
        ));
    }
    for (label, name) in labels.iter_mut().zip(columns) {
        *label = name.clone();
    }
    Ok(labels)
}

/// The column names a `SELECT` body publishes under `def`: its own labels,
/// renamed by a column list; with a column list covering every item, an item
/// that names nothing (`SELECT 1`) takes the list's name.
async fn query_labels(def: &CteDef, body: &str, database: &Arc<Database>) -> Result<Vec<String>, String> {
    let Some(list) = select_list_of(body) else {
        return Err(format!("the WITH clause '{}' must be a SELECT", def.name));
    };
    if let Some(labels) = select_labels(body, database).await {
        return renamed(labels, def);
    }
    let items = crate::core::rql::lexer_ct::split_definitions(without_set_quantifier(list)).len();
    match &def.columns {
        Some(columns) if columns.len() == items => Ok(columns.clone()),
        _ => Err(format!("the WITH clause '{}' has a column this cannot name; alias it with AS", def.name)),
    }
}

/// Whether `body` reads the relation `name` (a recursive reference).
pub(crate) fn names_itself(body: &str, name: &str) -> bool {
    replace_relation_references(body, name, "__cte_self_probe") != body
}

/// A recursive definition's body as its non-recursive term, whether it
/// combines by `UNION ALL` (no deduplication), and its recursive term: split
/// at the last top-level `UNION`, as `a UNION b UNION ALL rec` is `(a UNION
/// b) UNION ALL rec`. `None` for a definition that does not recurse.
pub(crate) fn recursive_split<'a>(def: &CteDef, body: &'a str) -> Option<Result<(&'a str, bool, &'a str), String>> {
    (def.recursive && names_itself(body, &def.name)).then(|| recursive_parts(&def.name, body))
}

pub(crate) fn recursive_parts<'a>(name: &str, body: &'a str) -> Result<(&'a str, bool, &'a str), String> {
    let shape = || format!("recursive query \"{name}\" does not have the form non-recursive-term UNION [ALL] recursive-term");
    let mut split = None;
    let mut from = 0;
    while let Some(at) = crate::core::rql::join::find_keyword(body, "UNION", from) {
        split = Some(at);
        from = at + 5;
    }
    let at = split.ok_or_else(shape)?;
    let anchor = body[..at].trim();
    let mut tail = body[at + 5..].trim_start();
    let all = tail.len() >= 3 && tail.as_bytes()[..3].eq_ignore_ascii_case(b"ALL") && tail[3..].starts_with(char::is_whitespace);
    if all {
        tail = tail[3..].trim_start();
    } else if tail.len() >= 8 && tail.as_bytes()[..8].eq_ignore_ascii_case(b"DISTINCT") {
        tail = tail[8..].trim_start();
    }
    if names_itself(anchor, name) {
        return Err(format!("recursive reference to query \"{name}\" must not appear within its non-recursive term"));
    }
    if !names_itself(tail, name) {
        return Err(shape());
    }
    Ok((anchor, all, tail))
}

/// `VALUES (a, b), (c, d)` as the `SELECT a AS column1, b AS column2 UNION
/// ALL SELECT c, d` it means, for a recursive CTE's non-recursive term, which
/// runs as a subquery and a subquery reads no `VALUES`. `column1`… are
/// PostgreSQL's names for its columns. `None` for anything else.
pub(crate) fn values_as_select(term: &str) -> Option<String> {
    let rest = term.trim();
    if rest.len() < 6 || !rest.as_bytes()[..6].eq_ignore_ascii_case(b"VALUES") {
        return None;
    }
    let mut rest = rest[6..].trim_start();
    let mut selects: Vec<String> = Vec::new();
    loop {
        if !rest.starts_with('(') {
            return None;
        }
        let close = matching_paren(rest, 0)?;
        let items = crate::core::rql::lexer_ct::split_definitions(&rest[1..close]);
        if items.is_empty() {
            return None;
        }
        let list: Vec<String> = if selects.is_empty() {
            items.iter().enumerate().map(|(i, e)| format!("{} AS column{}", e.trim(), i + 1)).collect()
        } else {
            items.iter().map(|e| e.trim().to_string()).collect()
        };
        selects.push(format!("SELECT {}", list.join(", ")));
        rest = rest[close + 1..].trim_start();
        match rest.strip_prefix(',') {
            Some(next) => rest = next.trim_start(),
            None if rest.is_empty() => break,
            None => return None,
        }
    }
    Some(selects.join(" UNION ALL "))
}

/// Refuses `VALUES (a, b), (c)` as PostgreSQL does, before [`values_as_select`]
/// makes branches of a `UNION` of its rows, which are told as such.
fn values_of_one_length(term: &str) -> Result<(), String> {
    let term = term.trim();
    if !crate::core::sql_scan::starts_with_keyword(term, "VALUES") {
        return Ok(());
    }
    let mut rest = term["VALUES".len()..].trim_start();
    let mut first = None;
    while rest.starts_with('(') {
        let Some(close) = matching_paren(rest, 0) else { return Ok(()) };
        let width = crate::core::rql::lexer_ct::split_definitions(&rest[1..close]).len();
        if *first.get_or_insert(width) != width {
            return Err(format!("42601: {}", crate::core::rql::lexer_ir::UNEQUAL_TUPLES));
        }
        rest = rest[close + 1..].trim_start();
        rest = rest.strip_prefix(',').map_or(rest, str::trim_start);
    }
    Ok(())
}

/// `columns` renamed by `def`'s column list, for a description: the first
/// ones take the list's names, as [`renamed`] does for the relation built.
pub(crate) fn described_names<T>(def: &CteDef, columns: Vec<(String, T)>) -> Result<Vec<(String, T)>, String> {
    let labels = renamed(columns.iter().map(|(n, _)| n.clone()).collect(), def)?;
    Ok(labels.into_iter().zip(columns).map(|(n, (_, t))| (n, t)).collect())
}

/// The most rows one recursive CTE may produce. PostgreSQL runs an endless
/// recursion until something stops it; here every row is held in memory, so
/// an unbounded one would take the server down with it. Far past any
/// hierarchy a query walks.
const RECURSIVE_ROW_LIMIT: usize = 10_000_000;

/// The most iterations one recursive CTE may take. PostgreSQL evaluates the
/// recursion lazily, so `… UNION ALL SELECT n + 1 FROM t) SELECT n FROM t
/// LIMIT 5` stops after five rows there; here the CTE is built whole first,
/// and that recursion never ends. Deeper than any hierarchy, and refused
/// loudly rather than running until the statement timeout.
const RECURSIVE_ITERATION_LIMIT: usize = 10_000;

/// The session parameter that says how many levels a recursive CTE may fill
/// with rows, its non-recursive term's the first of them. Unset it is
/// [`RECURSIVE_ITERATION_LIMIT`] alone that ends one, and past that it still
/// does. The SQL Server front end sets it (`MAXRECURSION n` is n + 1 levels)
/// and the MySQL one (`cte_max_recursion_depth`, as many): a setting, for
/// their sessions may run behind a gateway (`proxied::PgBridge`).
pub(crate) const RECURSION_PARAMETER: &str = "rdb.recursion_levels";

/// What the error of a recursion that went past [`RECURSION_PARAMETER`]
/// says before the number: `sqlstate_for` and the front ends know it by this.
pub(crate) const RECURSION_STOPPED: &str = "recursion stopped by rdb.recursion_levels after ";

/// The levels after which the error `message` says a recursion was stopped;
/// `None` for any other error.
#[cfg_attr(not(any(feature = "mysql_wire", feature = "mssql_wire")), allow(dead_code))]
pub(crate) fn recursion_stopped_after(message: &str) -> Option<u32> {
    let rest = &message[message.find(RECURSION_STOPPED)? + RECURSION_STOPPED.len()..];
    rest[..rest.bytes().take_while(u8::is_ascii_digit).count()].parse().ok()
}

/// A recursive definition, `non_recursive UNION [ALL] recursive`, as
/// PostgreSQL evaluates it: the non-recursive term once into the result,
/// then the recursive term over a working table holding the rows the last
/// iteration added, each iteration's rows appended, until one adds none.
/// Under `UNION` a row already in the result (or twice in one iteration) is
/// dropped, the anchor's duplicates too, which is what ends a walk over a
/// cyclic graph. Columns are typed by the non-recursive term, as there.
/// Returns the result's temporary table; every table made is in `temps`.
async fn materialize_recursive(
    def: &CteDef,
    body: &str,
    sql: &str,
    index: usize,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<String, String> {
    let subject = format!("the WITH clause '{}'", def.name);
    let (anchor, all, recursive_term) = recursive_parts(&def.name, body)?;
    let values_anchor = values_as_select(anchor);
    let anchor = values_anchor.as_deref().unwrap_or(anchor);
    let counts = [anchor, recursive_term].map(crate::core::rql::set_ops::column_count);
    if let [Some(a), Some(b)] = counts
        && a != b
    {
        return Err(crate::core::rql::set_ops::unlike_counts("UNION"));
    }

    let (anchor_rows, scales) = crate::core::rql::executor::run_query_rows_scaled(anchor, database, tx)
        .await
        .map_err(|e| crate::core::notice::within(&format!("{subject} failed"), &e))?;
    let labels = query_labels(def, anchor, database).await?;
    refuse_repeated_labels(&labels, &subject)?;
    let columns = relation_columns(anchor, &labels, &anchor_rows, scales.as_deref(), database)
        .await
        .map_err(|i| format!("{subject} returned a type that cannot be materialised in column '{}'", labels.get(i).map(String::as_str).unwrap_or("?")))?;
    // A row as the literals it is stored back with.
    let literals = |row: &crate::core::row::row::Row| -> Result<Vec<String>, String> {
        if row.columns.len() < labels.len() {
            return Err(format!("{subject} returned {} columns but names {}", row.columns.len(), labels.len()));
        }
        row.columns
            .iter()
            .zip(columns.iter())
            .enumerate()
            .map(|(i, (cell, column))| {
                cell_literal(column, cell).ok_or_else(|| {
                    format!("{subject} returned a value in column '{}' that cannot be stored", labels.get(i).map(String::as_str).unwrap_or("?"))
                })
            })
            .collect()
    };
    // What UNION compares a row by: each cell's literal, or its value where
    // equal values have several (`24:00:00` is `1 day`, 1.0 is 1.00).
    let identity = |row: &crate::core::row::row::Row, literals: &[String]| -> Vec<u8> {
        let mut key = Vec::new();
        for ((cell, column), literal) in row.columns.iter().zip(columns.iter()).zip(literals) {
            let value = cell_identity(column, cell, literal);
            key.extend_from_slice(&(value.len() as u32).to_le_bytes());
            key.extend_from_slice(&value);
        }
        key
    };
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut keep = |rows: Vec<crate::core::row::row::Row>| -> Result<Vec<(crate::core::row::row::Row, Vec<String>)>, String> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let key = literals(&row)?;
            if all || seen.insert(identity(&row, &key)) {
                out.push((row, key));
            }
        }
        Ok(out)
    };
    let fill = |temp: &str, rows: &[(crate::core::row::row::Row, Vec<String>)]| {
        let tuples: Vec<String> = rows.iter().map(|(_, key)| format!("({})", key.join(", "))).collect();
        format!("INSERT INTO {} ({}) VALUES {}", temp, labels.join(", "), tuples.join(", "))
    };
    let create = |temp: &str| {
        let definitions: Vec<String> = labels.iter().zip(columns.iter()).map(|(n, c)| format!("{} {}", n, c.sql_type)).collect();
        format!("CREATE TABLE {} ({})", temp, definitions.join(", "))
    };

    let result = temp_name(&def.name, sql, index);
    create_temporary(&create(&result), database, tx).await.map_err(|e| crate::core::notice::within(&format!("could not materialise {subject}"), &e))?;
    temps.push(result.clone());
    let mut working = keep(anchor_rows)?;
    // Asked once `filled` levels have rows.
    let allowed = crate::core::cancel::recursion_levels();
    let stopped = |filled: usize| match allowed {
        Some(levels) if filled > levels as usize => Err(format!("{RECURSION_STOPPED}{levels} levels: {subject} has rows past them")),
        _ => Ok(()),
    };
    if !working.is_empty() {
        stopped(1)?;
    }
    let mut total = working.len();
    // The rows of the step, their literals and the statement made of them,
    // and without ALL every earlier row's literals too.
    let mut held = crate::core::large_memory::Growth::in_engine();
    let mut seen_bytes = 0u64;
    let step_bytes = |step: &[(crate::core::row::row::Row, Vec<String>)]| -> u64 {
        step.iter().map(|(row, _)| row.approx_bytes() as u64).sum()
    };
    held.reach(step_bytes(&working) * 4)?;
    // The rows of every step, which `result` holds in memory.
    let mut stored = crate::core::large_memory::Growth::in_engine();
    let stored_by = |step: &[(crate::core::row::row::Row, Vec<String>)]| -> u64 {
        step.iter().map(|(_, literals)| 64 + literals.iter().map(|l| l.len() as u64).sum::<u64>()).sum()
    };
    let mut stored_bytes = stored_by(&working);
    stored.reach(stored_bytes)?;
    if !working.is_empty() {
        crate::core::rql::executor::run_statement(&fill(&result, &working), database, tx)
            .await
            .map_err(|e| crate::core::notice::within(&format!("could not fill {subject}"), &e))?;
    }
    // A fresh working table each iteration: one table emptied and refilled
    // kept every earlier iteration's rows as dead versions each scan steps
    // over, and a 1000-deep recursion took twice as long.
    let mut iteration = 0usize;
    while !working.is_empty() {
        if let Some(reason) = crate::core::cancel::tripped() {
            return Err(reason.eval_error().as_str().to_string());
        }
        iteration += 1;
        if iteration > RECURSIVE_ITERATION_LIMIT {
            return Err(format!(
                "{subject} recursed more than {RECURSIVE_ITERATION_LIMIT} times; a recursion with no end needs a \
                 condition in its recursive term (an outer LIMIT does not stop it here), and a long series is \
                 generate_series's"
            ));
        }
        let work = temp_name(&format!("{}_w{}", def.name, iteration), sql, index);
        create_temporary(&create(&work), database, tx).await.map_err(|e| crate::core::notice::within(&format!("could not materialise {subject}"), &e))?;
        temps.push(work.clone());
        let filled = crate::core::rql::executor::run_statement(&fill(&work, &working), database, tx).await;
        let produced = match filled {
            Ok(_) => {
                let step = replace_relation_references(recursive_term, &def.name, &work);
                crate::core::rql::executor::run_query_rows_scaled(&step, database, tx).await
            }
            Err(e) => Err(e),
        };
        // The working table is done with either way.
        drop_temps(database, std::slice::from_ref(&work), tx).await;
        temps.retain(|t| t != &work);
        let (rows, _) = produced.map_err(|e| crate::core::notice::within(&format!("{subject} failed"), &e))?;
        working = keep(rows)?;
        if working.is_empty() {
            break;
        }
        stopped(iteration + 1)?;
        total += working.len();
        let step = step_bytes(&working);
        seen_bytes += if all { 0 } else { step };
        held.reach(seen_bytes + step * 4)?;
        stored_bytes += stored_by(&working);
        stored.reach(stored_bytes)?;
        if total > RECURSIVE_ROW_LIMIT {
            return Err(format!(
                "{subject} produced more than {RECURSIVE_ROW_LIMIT} rows; a recursion with no end needs a condition in its recursive term"
            ));
        }
        crate::core::rql::executor::run_statement(&fill(&result, &working), database, tx)
            .await
            .map_err(|e| crate::core::notice::within(&format!("could not fill {subject}"), &e))?;
    }
    crate::core::cancel::temporary_holds(&result, stored);
    Ok(result)
}

/// Materialises one query into a temporary table and returns its name.
///
/// The same mechanism a CTE uses, exposed for `UPDATE … FROM (subquery) alias`,
/// where the derived table has to become a real relation before the join can
/// read it. The caller owns the result and must drop it — see [`drop_temps`].
/// The declared type of each output column, for the columns whose real type a
/// scan cannot report.
///
/// `DbType::physical()` maps `JSONB`, `BYTEA` and `ARRAY` all to `STRING`, and
/// a scan types its cells physically — so sampling the returned rows says
/// `TEXT` for all three. Materialising a derived table on that sample created
/// the temp relation's column as `TEXT`, and the outer select then described
/// the column from the temp relation (text) while the DESCRIBE path resolved
/// the inner query properly and said `jsonb`. The document went out as raw
/// stored bytes under a `jsonb` description: "unsupported JSONB format version
/// 7", 7 being the encoded object's tag. `paginate()` wraps selects in derived
/// tables, so this is an ordinary shape rather than an exotic one.
///
/// Only those three types are recovered, and only when the inner query selects
/// bare columns from one real relation. Anything else keeps the sampled type —
/// in particular a rebuilt (shredded) document, whose declared type is the
/// `UUID` it is stored as and whose sampled `JSON` is the correct answer.
fn declared_wide_types(
    query: &str,
    labels: &[String],
    database: &Arc<Database>,
) -> Vec<Option<DbType>> {
    declared_types(query, labels, database)
        .into_iter()
        .map(|t| t.filter(|t| matches!(t, DbType::JSONB | DbType::BYTEA | DbType::ARRAY)))
        .collect()
}

/// The declared type of each of `labels`, read as a column of the one real
/// relation `query` selects from, and `None` for a label that is not one.
fn declared_types(
    query: &str,
    labels: &[String],
    database: &Arc<Database>,
) -> Vec<Option<DbType>> {
    declared_types_among(query, labels, database, &[])
}

/// [`declared_types`], where the relation may also be one of `relations`:
/// a CTE or a derived table a describe resolved from its own query. Those
/// come first, as the statement reads them once it is materialised: a CTE
/// is renamed to its temporary relation before the statement runs, so it
/// stands in for a table of the same name.
fn declared_types_among(
    query: &str,
    labels: &[String],
    database: &Arc<Database>,
    relations: &[(String, ScratchFields)],
) -> Vec<Option<DbType>> {
    declared_fields_among(query, labels, database, relations)
        .into_iter()
        // `literal_type`: a `timestamp` column is one.
        .map(|f| f.map(|f| f.literal_type()))
        .collect()
}

/// Whether each output column of `query`, by position, compares blank-padded
/// with a `character(n)` value: a bare `character(n)` or `character
/// varying` column, which PostgreSQL resolves to `bpchar` against one, or a
/// value cast to `character(n)`. Any other item — a text column, a column
/// this cannot read — is text, which compares with `character(n)` exactly,
/// trailing spaces kept (`a IN (SELECT t …)` does not take a `t` of `'ab  '`
/// for `'ab'`).
pub(crate) fn blank_padded_columns(query: &str, database: &Arc<Database>) -> Vec<bool> {
    characters_told(query, database).into_iter().map(|told| told.is_some_and(|(padded, _)| padded)).collect()
}

/// [`blank_padded_columns`], and beside each whether it is a `character(n)`
/// itself; `None` for a column whose type is not told here (a join's, a
/// view's, a derived table's).
pub(crate) fn characters_told(query: &str, database: &Arc<Database>) -> Vec<Option<(bool, bool)>> {
    use crate::core::rql::type_modifier::TextTypmod;
    let Some(list) = select_list_of(query) else {
        return Vec::new();
    };
    let list = list.trim_start();
    let list = match list.get(.."DISTINCT ".len()) {
        Some(head) if head.eq_ignore_ascii_case("DISTINCT ") => &list["DISTINCT ".len()..],
        _ => list,
    };
    let labels: Vec<String> = crate::core::rql::lexer_ct::split_definitions(list)
        .iter()
        .map(|item| item.trim())
        .take_while(|item| !(*item == "*" || item.ends_with(".*")))
        .map(|item| bare_column(split_alias(item).0).unwrap_or_default())
        .collect();
    let fields = declared_fields_among(query, &labels, database, &[]);
    // An expression's own length.
    let computed = list.contains('(') || list.contains("::");
    let written = if computed && fields.iter().any(Option::is_none) && crate::core::rql::join::split_union(query).is_none() {
        crate::core::rql::set_ops::branch_bpchar_widths(query, database)
    } else {
        Vec::new()
    };
    fields
        .into_iter()
        .enumerate()
        .map(|(at, f)| match f {
            Some(f) => Some(match f.text_typmod() {
                Some(TextTypmod::Bpchar(_)) if f.db_type == DbType::STRING => (true, true),
                Some(TextTypmod::Varchar(_)) if f.db_type == DbType::STRING => (true, false),
                _ => (false, false),
            }),
            None => written.get(at).copied().flatten().map(|_| (true, true)),
        })
        .collect()
}

/// [`declared_types_among`]'s fields.
/// The fields of the one table `query` selects from (no join, no derived
/// table), as [`declared_fields_among`] finds it.
fn source_relation_fields(query: &str, database: &Arc<Database>) -> Option<Vec<SchemaField>> {
    if crate::core::rql::join::statement_has_join(query) {
        return None;
    }
    let at = crate::core::rql::join::find_keyword(query, "FROM", 0)?;
    let rest = query[at + "FROM".len()..].trim_start();
    let name = rest
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_end_matches(|c: char| c == ';' || c == ',')
        .trim_matches('"');
    if name.is_empty() || name.contains('(') {
        return None;
    }
    Some(database.schema_view(name)?.schema().fields.to_vec())
}

/// The text whose collation the result of the aggregate `call` has: the
/// argument of a `min`, a `max`, a `string_agg`.
pub(crate) fn aggregated_text(call: &str) -> Option<&str> {
    use crate::core::rql::lexer_query::leading_word;
    let open = call.find('(')?;
    if !["MIN", "MAX", "STRING_AGG", "ANY_VALUE"].iter().any(|name| call[..open].trim().eq_ignore_ascii_case(name)) {
        return None;
    }
    let inner = call[open + 1..].trim_end().strip_suffix(')')?.trim();
    let inner = leading_word(inner, "DISTINCT").or_else(|| leading_word(inner, "ALL")).unwrap_or(inner);
    crate::core::rql::aggregate::split_call_arguments(inner).ok().map(|(argument, _, _)| argument)
}

/// `expr` with each aggregate as the text its result is collated as, so what
/// is made of it (`upper(max(n))`) is read as what is made of a column is.
fn aggregates_as_texts(expr: &str) -> std::borrow::Cow<'_, str> {
    use crate::core::rql::lexer_query::{find_aggregate_calls, trailing_filter};
    let calls = find_aggregate_calls(expr);
    // (A window's value is no group's.)
    if calls.is_empty() || crate::core::rql::distinct_on::has_word(expr, "OVER") {
        return expr.into();
    }
    let mut out = String::with_capacity(expr.len());
    let mut cursor = 0usize;
    for (start, end) in calls {
        // (A call in the last one's `FILTER`.)
        if start < cursor {
            continue;
        }
        out.push_str(&expr[cursor..start]);
        match aggregated_text(&expr[start..end]) {
            Some(text) => out.extend(["(", text, ")"]),
            None => out.push('0'),
        }
        cursor = trailing_filter(expr, end).map_or(end, |(_, past)| past);
    }
    out.push_str(&expr[cursor..]);
    out.into()
}

/// `collations`, those of `query`'s outputs that are plain columns, with the
/// ones of a text made of such a column (`n || ''`), or given one by the
/// statement (`collated::given_text`), and those of a set operation's.
fn made_collations(query: &str, mut collations: Vec<Option<&'static str>>, database: &Arc<Database>) -> Vec<Option<&'static str>> {
    use crate::core::rql::{collated, collation};
    let fields = |name: &str| database.schema_view(name).map(|v| v.schema().fields.to_vec());
    let named = |strength: Option<collation::Strength>| strength.filter(|s| !s.is_binary()).map(|s| s.name());
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| crate::core::rql::join::find_keyword(query, w, 0).is_some()) {
        let reads_one = collated::may_compare_in(query, &[])
            || crate::core::rql::row_version::relations_named(query)
                .iter()
                .any(|name| database.schema_view(name).is_some_and(|v| collation::any(&v.schema().fields)));
        if reads_one
            && let Some(Ok(parts)) = crate::core::rql::join::split_union(query)
            && let Ok(strengths) = collation::set_op_collations(&parts.branches, &fields)
        {
            for (own, of_all) in collations.iter_mut().zip(strengths) {
                *own = own.or(named(of_all));
            }
        }
        return collations;
    }
    let source = source_relation_fields(query, database).unwrap_or_default();
    // (The relations of a join.)
    let joined = match source.is_empty() && collations.iter().any(Option::is_none) {
        true => crate::core::rql::collation_given::fields_read(query, database),
        false => Vec::new(),
    };
    if !collated::may_compare_in(query, &source) && !joined.iter().any(|(_, fields)| collation::any(fields)) {
        return collations;
    }
    let labelled: Vec<(&str, &[SchemaField])> = joined.iter().map(|(alias, fields)| (alias.as_str(), fields.as_slice())).collect();
    let Some(list) = select_list_of(query) else { return collations };
    let list = crate::core::rql::lexer_query::leading_word(list.trim(), "DISTINCT").unwrap_or(list);
    let items = crate::core::sql_scan::split_top_level(list, b',');
    if items.len() != collations.len() {
        return collations;
    }
    let from_end = crate::core::rql::lateral::clause_end_of_from(query);
    let aliases: Vec<String> = crate::core::rql::lateral::items_before(query, from_end).into_iter().map(|(alias, _)| alias).collect();
    let aliases: Vec<&str> = aliases.iter().map(String::as_str).collect();
    for (item, own) in items.iter().zip(collations.iter_mut()).filter(|(_, own)| own.is_none()) {
        let (expr, _) = crate::core::rql::join::split_expr_alias(item);
        let expr = aggregates_as_texts(expr);
        let expr = expr.as_ref();
        let of = match source.is_empty() {
            true => collated::strength_given(expr).or_else(|| crate::core::rql::join::strength_over(expr, &labelled)),
            false => collated::strength_of_text(&crate::core::sql_scan::strip_qualifiers(expr, &aliases), &source)
                .or_else(|| collated::strength_given(expr)),
        };
        *own = named(of);
    }
    collations
}

/// The collation of each of `query`'s outputs (`labels`), where it reads
/// several relations: that of the column an item names (`q.c`, `c`, with or
/// without `AS`), in the relation of the `FROM` it belongs to, and of each
/// column a `q.*` or `*` stands for. `None` for anything else: an
/// expression, a relation with no schema here, a name two relations could
/// own, a set operation.
fn joined_collations(query: &str, labels: &[String], database: &Arc<Database>) -> Vec<Option<&'static str>> {
    columns_behind(query, labels, database, |_, field, fields| {
        let strength = crate::core::rql::collation::order_of(&field.name, fields);
        (!strength.is_binary()).then(|| strength.name())
    })
}

/// The enum or domain, by the name a statement writes, of each of `query`'s
/// outputs that is a plain column of one ([`columns_behind`]). Such a column
/// is stored as its base type under a constraint, which is all a description
/// says of it. An enum's name is followed by whether it is one: a column may
/// be an array of an enum.
fn named_types(query: &str, labels: &[String], database: &Arc<Database>) -> Vec<Option<(String, bool)>> {
    let enums = crate::core::rql::user_types::enum_columns(database).into_iter().map(|c| (c, true));
    let domains = crate::core::rql::domains::domain_columns(database).into_iter().map(|c| (c, false));
    let named: Vec<((String, String, String), bool)> = enums.chain(domains).collect();
    if named.is_empty() {
        return vec![None; labels.len()];
    }
    columns_behind(query, labels, database, |relation, field, _| {
        named
            .iter()
            .find(|((table, column, _), _)| table.eq_ignore_ascii_case(relation) && column.eq_ignore_ascii_case(&field.name))
            .map(|((_, _, ty), is_enum)| (crate::core::rql::user_types::display_name(ty), *is_enum))
    })
}

/// What `of` (the relation's name, the column, the relation's columns) says
/// of the column behind each of `query`'s outputs, found as
/// [`joined_collations`] describes.
fn columns_behind<T: Clone>(
    query: &str,
    labels: &[String],
    database: &Arc<Database>,
    of: impl Fn(&str, &SchemaField, &[SchemaField]) -> Option<T>,
) -> Vec<Option<T>> {
    use crate::core::rql::join::find_keyword;
    let none = vec![None; labels.len()];
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|word| find_keyword(query, word, 0).is_some()) {
        return none;
    }
    let Some(list) = select_list_of(query) else {
        return none;
    };
    let items = crate::core::sql_scan::split_top_level(list, b',');
    let Some(from) = find_keyword(query, "FROM", 0) else {
        return none;
    };
    let from_end = crate::core::rql::lateral::clause_end_of_from(query);
    if from_end <= from {
        return none;
    }
    // Every item of the FROM, or an unqualified name is not looked for: one
    // the walk stopped before could own it too.
    let clause = &query[from + "FROM".len()..from_end];
    let expected = crate::core::sql_scan::split_top_level(clause, b',').len().max(1) + {
        let (mut count, mut at) = (0usize, 0usize);
        while let Some(found) = find_keyword(clause, "JOIN", at) {
            count += 1;
            at = found + "JOIN".len();
        }
        count
    };
    let relations: Vec<(String, String, Option<Vec<SchemaField>>)> = crate::core::rql::lateral::items_before(query, from_end)
        .into_iter()
        .map(|(alias, relation)| {
            let name = relation.trim();
            let fields = (!name.starts_with('('))
                .then(|| database.schema_view(name.trim_matches('"')))
                .flatten()
                .map(|view| view.schema().fields.to_vec());
            (alias, name.trim_matches('"').to_string(), fields)
        })
        .collect();
    let whole = relations.len() == expected && relations.iter().all(|(_, _, fields)| fields.is_some());
    let in_fields = |relation: &str, fields: &[SchemaField], column: &str| -> Option<Option<T>> {
        let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
        Some(of(relation, field, fields))
    };
    let owner = |qualifier: &str| -> Option<(&str, &[SchemaField])> {
        let mut owners = relations.iter().filter(|(alias, _, _)| alias.eq_ignore_ascii_case(qualifier));
        let (_, relation, fields) = owners.next()?;
        if owners.next().is_some() {
            return None;
        }
        Some((relation.as_str(), fields.as_deref()?))
    };
    // A star's columns: the relation's own, in its order, each under the
    // name the output has at that place (checked below).
    let starred = |relation: &str, fields: &[SchemaField], out: &mut Vec<(Option<String>, Option<T>)>| {
        let mut visible: Vec<&SchemaField> =
            fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)).collect();
        visible.sort_by_key(|f| f.write_order);
        for field in visible {
            out.push((Some(field.name.clone()), of(relation, field, fields)));
        }
    };
    // Each output: the name a star's column must have there, and what is said
    // of it.
    let mut out: Vec<(Option<String>, Option<T>)> = Vec::with_capacity(labels.len());
    for (index, item) in items.iter().enumerate() {
        let item = item.trim();
        if item == "*" {
            if !whole {
                return none;
            }
            for (_, relation, fields) in &relations {
                starred(relation, fields.as_deref().unwrap_or_default(), &mut out);
            }
            continue;
        }
        if let Some(qualifier) = item.strip_suffix(".*") {
            let Some((relation, fields)) = plain_reference(qualifier.trim()).filter(|(q, _)| q.is_none()).and_then(|(_, name)| owner(&name)) else {
                return none;
            };
            starred(relation, fields, &mut out);
            continue;
        }
        let (expr, _) = crate::core::rql::join::split_expr_alias(item);
        let mut expr = expr.trim();
        if index == 0 {
            // The list's `DISTINCT` / `ALL` before its first item.
            for word in ["DISTINCT ", "ALL "] {
                if expr.get(..word.len()).is_some_and(|head| head.eq_ignore_ascii_case(word)) {
                    expr = expr[word.len()..].trim();
                }
            }
        }
        let said = plain_reference(expr).and_then(|(qualifier, column)| match qualifier {
            Some(qualifier) => {
                let (relation, fields) = owner(&qualifier)?;
                in_fields(relation, fields, &column)?
            }
            None if whole => {
                let mut found = relations.iter().filter_map(|(_, relation, fields)| in_fields(relation, fields.as_deref()?, &column));
                let only = found.next()?;
                if found.next().is_some() {
                    return None;
                }
                only
            }
            None => None,
        });
        out.push((None, said));
    }
    if out.len() != labels.len() {
        return none;
    }
    out.into_iter()
        .zip(labels)
        .map(|((name, said), label)| match name {
            Some(name) if !name.eq_ignore_ascii_case(label) => None,
            _ => said,
        })
        .collect()
}

/// `expr` as a column reference and nothing else: `c` or `q.c`, either
/// part quoted or a plain word. Its qualifier and column, unquoted.
fn plain_reference(expr: &str) -> Option<(Option<String>, String)> {
    let bytes = expr.as_bytes();
    let mut parts: Vec<String> = Vec::new();
    let mut at = 0usize;
    loop {
        match bytes.get(at)? {
            b'"' => {
                let end = crate::core::sql_scan::quoted_end(bytes, at, b'"');
                let inner = expr.get(at + 1..end.checked_sub(1)?)?;
                if inner.is_empty() || inner.contains('"') {
                    return None;
                }
                parts.push(inner.to_string());
                at = end;
            }
            b if b.is_ascii_alphabetic() || *b == b'_' || *b >= 0x80 => {
                let start = at;
                while at < bytes.len() && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_' || bytes[at] >= 0x80) {
                    at += 1;
                }
                parts.push(expr[start..at].to_string());
            }
            _ => return None,
        }
        match bytes.get(at) {
            None => break,
            Some(b'.') => at += 1,
            Some(_) => return None,
        }
    }
    let column = parts.pop()?;
    match parts.len() {
        0 => Some((None, column)),
        1 => Some((parts.pop(), column)),
        _ => None,
    }
}

fn declared_fields_among(
    query: &str,
    labels: &[String],
    database: &Arc<Database>,
    relations: &[(String, ScratchFields)],
) -> Vec<Option<SchemaField>> {
    let none = vec![None; labels.len()];
    // A join has more than one relation behind its columns; this resolves only
    // the single-relation case rather than guessing which one a label meant.
    if crate::core::rql::join::statement_has_join(query) {
        return none;
    }
    let Some(at) = crate::core::rql::join::find_keyword(query, "FROM", 0) else {
        return none;
    };
    let rest = query[at + "FROM".len()..].trim_start();
    let name = rest
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_end_matches(|c: char| c == ';' || c == ',')
        .trim_matches('"');
    if name.is_empty() || name.contains('(') {
        return none;
    }
    // Each output's column: by its label, or the column an alias names
    // (`g AS d`), whose collation the copy keeps (a uniqueidentifier sorted
    // through `FROM (SELECT g AS d …)` sorted by its bytes).
    let items: Vec<String> = select_list_of(query)
        .map(|list| crate::core::sql_scan::split_top_level(list, b',').iter().map(|s| s.trim().to_string()).collect())
        .unwrap_or_default();
    let types_in = |fields: &[SchemaField]| -> Vec<Option<SchemaField>> {
        labels
            .iter()
            .enumerate()
            .map(|(k, label)| {
                let named = |n: &str| fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(n)).cloned();
                // An item under an alias is what its expression is, not the
                // source's column of the alias's name: `array_to_string(
                // answers::text[], ' ') AS answers` over an `inet[]` column
                // was typed inet[] and its text refused (22P02).
                let aliased = items
                    .get(k)
                    .filter(|_| items.len() == labels.len())
                    .is_some_and(|item| crate::core::rql::join::split_expr_alias(item).1.is_some());
                (if aliased { None } else { named(label) }).or_else(|| {
                    let item = items.get(k).filter(|_| items.len() == labels.len())?;
                    let (expr, alias) = crate::core::rql::join::split_expr_alias(item);
                    alias?;
                    // The list's `DISTINCT` / `ALL` before its first item.
                    let expr = expr.trim();
                    let expr = ["DISTINCT ", "ALL "]
                        .iter()
                        .find_map(|w| expr.get(..w.len()).filter(|h| h.eq_ignore_ascii_case(w)).map(|_| expr[w.len()..].trim()))
                        .unwrap_or(expr);
                    // `max(c) AS v` is `c`'s type (an empty correlated
                    // `MAX(v.version)`, n8n migration 348, was typed text).
                    let expr = min_max_argument(expr).map(str::trim).unwrap_or(expr);
                    let column = crate::core::rql::lexer_query::column_name(expr);
                    (!column.is_empty() && column.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80))
                        .then(|| named(column))
                        .flatten()
                })
            })
            .collect()
    };
    if let Some((_, fields)) = relations.iter().find(|(alias, _)| alias.eq_ignore_ascii_case(name)) {
        return types_in(fields);
    }
    let Some(table) = database.schema_view(name) else {
        return none;
    };
    types_in(&table.schema().fields)
}

/// For each output column of `query`, by position, whether a timestamp it
/// yields is a `timestamptz` (`Some(true)`), a `timestamp` without time zone
/// (`Some(false)`), or not known (`None`: not a timestamp, a `*`, a join, an
/// item this cannot parse).
///
/// A scanned row carries a timestamp as the one storage type both are, so
/// the row cannot say how its text is shown; the item's expression does
/// (`expr::yields_timestamp`), read against the one relation the query
/// selects from. What a scalar subquery's or an `INSERT … SELECT`'s value
/// is rendered as for a text column: `(SELECT b …)` of a `timestamptz` into
/// TEXT is '… +00', as PostgreSQL stores it, and was stored bare.
pub(crate) fn zoned_timestamp_items(query: &str, database: &Arc<Database>) -> Vec<Option<bool>> {
    let Some(list) = select_list_of(query) else {
        return Vec::new();
    };
    let list = list.trim_start();
    let list = match list.get(.."DISTINCT ".len()) {
        Some(head) if head.eq_ignore_ascii_case("DISTINCT ") => &list["DISTINCT ".len()..],
        _ => list,
    };
    let fields: Vec<SchemaField> = if crate::core::rql::join::statement_has_join(query) {
        Vec::new()
    } else {
        crate::core::rql::join::find_keyword(query, "FROM", 0)
            .and_then(|at| {
                let name = query[at + "FROM".len()..]
                    .split_whitespace()
                    .next()?
                    .trim_end_matches(|c: char| c == ';' || c == ',')
                    .trim_matches('"')
                    .to_string();
                database.schema_view(&name).map(|t| t.schema().fields.iter().filter(|f| !f.is_deleted).cloned().collect())
            })
            .unwrap_or_default()
    };
    crate::core::rql::lexer_ct::split_definitions(list)
        .iter()
        .map(|item| item.trim())
        .take_while(|item| !(*item == "*" || item.ends_with(".*")))
        .map(|item| {
            let text = split_alias(item).0.trim();
            // `min(x)` and `max(x)` are `x`'s type; the expression parser
            // does not read aggregates.
            let text = min_max_argument(text).unwrap_or(text);
            let expr = crate::core::rql::expr::parse(text, &fields).ok()?;
            (crate::core::rql::expr::static_type(&expr) == DbType::DATETIME)
                .then(|| !crate::core::rql::expr::yields_timestamp(&expr))
        })
        .collect()
}

/// The argument of `min(…)` or `max(…)` when `item` is exactly one such call.
fn min_max_argument(item: &str) -> Option<&str> {
    let head = item.get(..4)?;
    if !(head.eq_ignore_ascii_case("min(") || head.eq_ignore_ascii_case("max(")) || !item.ends_with(')') {
        return None;
    }
    let inner = &item[4..item.len() - 1];
    // The closing parenthesis is the call's own: `max(a) + (b)` is not one.
    let mut depth = 0i32;
    let mut quote = false;
    for c in inner.chars() {
        match c {
            '\'' => quote = !quote,
            '(' if !quote => depth += 1,
            ')' if !quote => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            _ => {}
        }
    }
    (depth == 0 && !inner.trim().is_empty()).then_some(inner.trim())
}

/// Which output columns of `query`, by position, are stored documents, for
/// the callers that compare its rows by value: `UNION`'s duplicate check and
/// `IN (subquery)`. A scan reports a stored document as text, so without this
/// `{"a":1}` and `{"a":1.0}` were two rows to `UNION`, and an `IN` list was
/// built from the stored bytes as if they were text.
///
/// The same resolution as [`declared_wide_types`]: bare columns of one
/// relation. Anything it cannot resolve is `false` and compares as before.
///
/// Each item is looked up by the column it reads, not by its output name. An
/// alias is only a name: `doc->>'tag' AS doc` and `tag AS doc` are text, and
/// looking `doc` up made them documents, so `IN` read text as encoded bytes
/// and refused it, and `UNION` keyed a blob by its first byte and merged rows.
/// `doc AS d`, the other way round, is the document column.
pub(crate) fn document_columns(query: &str, database: &Arc<Database>) -> Vec<bool> {
    declared_item_types(query, database)
        .into_iter()
        .map(|t| t == Some(DbType::JSONB))
        .collect()
}

/// The declared type of each output column of `query`, by position, when the
/// item is a bare column of the one relation it selects from; `None` for
/// anything else. Looked up by the column read, not the output name, for the
/// reason [`document_columns`] gives.
///
/// What a `UNION` widens its integer columns by: PostgreSQL gives a column
/// that is `int` in one branch and `bigint` in another the type `bigint`, and
/// the rows and the description sent to the client have to agree on it.
pub(crate) fn declared_item_types(query: &str, database: &Arc<Database>) -> Vec<Option<DbType>> {
    declared_item_types_among(query, database, &[])
}

/// [`declared_item_types`], where the relation read may also be one of
/// `relations`: the CTEs and derived tables a describe resolved, which are
/// not in `database.tables` until the statement is materialised to run.
pub(crate) fn declared_item_types_among(
    query: &str,
    database: &Arc<Database>,
    relations: &[(String, ScratchFields)],
) -> Vec<Option<DbType>> {
    declared_item_fields_among(query, database, relations).into_iter().map(|f| f.map(|f| f.literal_type())).collect()
}

/// The column behind each output column of `query`, as
/// [`declared_item_types_among`] finds it.
pub(crate) fn declared_item_fields_among(
    query: &str,
    database: &Arc<Database>,
    relations: &[(String, ScratchFields)],
) -> Vec<Option<SchemaField>> {
    let Some(list) = select_list_of(query) else {
        return Vec::new();
    };
    let list = list.trim_start();
    let list = match list.get(.."DISTINCT ".len()) {
        Some(head) if head.eq_ignore_ascii_case("DISTINCT ") => &list["DISTINCT ".len()..],
        _ => list,
    };
    // A `*` is several columns, so no item after it is at the position its
    // place in the list says, as `output_names` notes. `SELECT *, n` was typed
    // `[?, int]`, and a `UNION` widened the column after the `*` by `n`'s
    // type: a text column described as `bigint`. The items before the first
    // `*` are where they say, and are kept.
    let labels: Vec<String> = crate::core::rql::lexer_ct::split_definitions(list)
        .iter()
        .map(|item| item.trim())
        .take_while(|item| !(*item == "*" || item.ends_with(".*")))
        // `min(c)` / `max(c)` are `c`'s type: an empty correlated
        // `MAX(v.version)` (n8n migration 348, the lateral pass's grouped
        // values) was typed text and compared with an integer.
        .map(|item| {
            let text = split_alias(item).0.trim();
            bare_column(min_max_argument(text).unwrap_or(text)).unwrap_or_default()
        })
        .collect();
    declared_fields_among(query, &labels, database, relations)
}

/// The output name of each item in a `SELECT`'s list: its alias, or the
/// column it reads, and `None` for an item this cannot name (an expression,
/// or a `*` that stands for several columns).
///
/// What a `UNION`'s trailing `ORDER BY` resolves a name against: PostgreSQL
/// names the combined columns after the first branch.
pub(crate) fn output_names(query: &str) -> Vec<Option<String>> {
    let Some(list) = select_list_of(query) else {
        return Vec::new();
    };
    let list = list.trim_start();
    let list = match list.get(.."DISTINCT ".len()) {
        Some(head) if head.eq_ignore_ascii_case("DISTINCT ") => &list["DISTINCT ".len()..],
        _ => list,
    };
    let items = crate::core::rql::lexer_ct::split_definitions(list);
    // A `*` is several columns, so no item after it is at the position its
    // place in the list says. Naming none is better than naming the wrong one.
    if items.iter().any(|item| {
        let item = item.trim();
        item == "*" || item.ends_with(".*")
    }) {
        return Vec::new();
    }
    items.iter().map(|item| item_label(item)).collect()
}

/// [`output_names`], each as the item's column is stored; `None` where one has
/// no name of its own, or is a `*`.
pub(crate) fn stored_names(query: &str) -> Option<Vec<String>> {
    let items = crate::core::rql::lexer_ct::split_definitions(without_set_quantifier(select_list_of(query)?));
    let star = |item: &str| item == "*" || item.ends_with(".*");
    items.iter().map(|item| item.trim()).map(|item| if star(item) { None } else { stored_label(item) }).collect()
}

pub async fn materialize_query(
    query: &str,
    alias: &str,
    statement: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<String, String> {
    materialize_item(query, alias, statement, false, database, tx).await
}

/// [`materialize_query`]; `own`: the watched statement gives its rows one by
/// one (`row::late_error::stored`).
async fn materialize_item(
    query: &str,
    alias: &str,
    statement: &str,
    own: bool,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<String, String> {
    // An explicit `return`, matching the same shape in `pgwire`: two cfg'd
    // blocks in tail position depend on cfg-stripping to decide which one is
    // the tail expression, and saying so outright costs nothing.
    #[cfg(not(feature = "query_stats"))]
    {
        return materialize_query_inner(query, alias, statement, own, database, tx).await;
    }

    // A wrapper rather than a timer threaded through the body, because the body
    // returns early through `?` in a dozen places and a count that a failure
    // path could skip is a count nobody can subtract from a duration.
    #[cfg(feature = "query_stats")]
    {
        let started = std::time::Instant::now();
        let result = materialize_query_inner(query, alias, statement, own, database, tx).await;
        // Only a relation that was actually built, which is the same rule the
        // `WITH` path follows: a materialisation that failed produced nothing
        // to have been slow *for*, and the statement carrying it is recorded as
        // the failure it was.
        if result.is_ok() {
            crate::core::query_stats::note_materialised(
                started.elapsed().as_micros().min(u64::MAX as u128) as u64,
            );
        }
        result
    }
}

async fn materialize_query_inner(
    query: &str,
    alias: &str,
    statement: &str,
    own: bool,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<String, String> {
    crate::core::stack_limit::check()?;
    crate::core::cancel::step().await.map_err(|e| e.as_str().to_string())?;
    // A derived table may hold derived tables of its own, to any depth. Those
    // are materialised first, so the query that runs here reads relations
    // only. Without this the inner query reached the scan with `FROM (SELECT`
    // still in it and failed as "Table not found". Each level drops what it
    // built once its own relation is filled: the rows have been copied out.
    // A `WITH` in it that read the row around it (`fill_keyed_relation`), its
    // value written in by now: built first, as any other is. A recursion was
    // read as a table ("relation 'tb' does not exist").
    let with = hoist_nested_with(query);
    let query = with.as_deref().unwrap_or(query);
    if own {
        crate::core::row::late_error::own(query);
    }
    let items = Box::pin(materialize(query, database, tx)).await?;
    let query = items.as_ref().map_or(query, |items| items.rewritten.as_str());
    if own {
        crate::core::row::late_error::own(query);
    }
    let result = match Box::pin(materialize_derived(query, database, tx)).await {
        Ok(Some(inner)) => {
            let built = build_derived(&inner.rewritten, alias, statement, own, database, tx).await;
            drop_temps(database, &inner.temps, tx).await;
            built
        }
        Ok(None) => build_derived(query, alias, statement, own, database, tx).await,
        Err(e) => Err(e),
    };
    if let Some(items) = &items {
        drop_temps(database, &items.temps, tx).await;
    }
    result
}

/// PostgreSQL's 42P10 for an alias's column list longer than its columns.
fn too_many_names(alias: &str, columns: usize, names: usize) -> String {
    format!(
        "table \"{}\" has {columns} columns available but {names} columns specified",
        crate::core::sql_scan::bare_name(alias)
    )
}

/// `sql` with the column list after the derived table at `start..end`
/// ([`next_derived_table`]) written out: `(SELECT * FROM t) x(p, id)` is
/// `(SELECT "id" AS p, "p" AS id FROM (SELECT * FROM t) AS __listed) AS x`.
/// The list was passed by, so that `x.id` read the column so named inside.
/// Only one over a `*` comes here (`sql_scan::derived_column_lists`). `None`
/// without a list, and where the columns are not known or share a name.
pub(crate) async fn with_columns_listed(
    sql: &str,
    start: usize,
    end: usize,
    inner: &str,
    alias: &str,
    database: &Arc<Database>,
) -> Result<Option<String>, String> {
    let (names, after) = crate::core::rql::count_over_derived::past_column_list(&sql[end..]);
    if names.is_empty() {
        return Ok(None);
    }
    let Some(mut columns) = select_labels(inner, database).await else { return Ok(None) };
    columns.retain(|column| !crate::core::rql::nullable::is_hidden(column));
    if names.len() > columns.len() {
        return Err(too_many_names(alias, columns.len(), names.len()));
    }
    if columns.iter().enumerate().any(|(n, column)| columns[..n].contains(column)) {
        return Ok(None);
    }
    Ok(Some(columns_named(&sql[..start], inner, &columns, &names, alias, after)))
}

/// [`with_columns_listed`] for a derived table described already, of
/// `columns`; `None` for a list it is refused for too.
pub(crate) fn columns_listed(
    sql: &str,
    start: usize,
    end: usize,
    inner: &str,
    alias: &str,
    columns: &[(String, DbType)],
) -> Option<String> {
    let (names, after) = crate::core::rql::count_over_derived::past_column_list(&sql[end..]);
    let columns: Vec<String> =
        columns.iter().map(|(name, _)| name.clone()).filter(|name| !crate::core::rql::nullable::is_hidden(name)).collect();
    let twice = columns.iter().enumerate().any(|(n, column)| columns[..n].contains(column));
    (!names.is_empty() && names.len() <= columns.len() && !twice)
        .then(|| columns_named(&sql[..start], inner, &columns, &names, alias, after))
}

/// The text [`with_columns_listed`] gives, between `before` and `after`.
fn columns_named(before: &str, inner: &str, columns: &[String], names: &[&str], alias: &str, after: &str) -> String {
    let items: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(n, column)| {
            let column = crate::core::rql::views::quote_ident(column);
            names.get(n).map_or_else(|| column.clone(), |name| format!("{column} AS {name}"))
        })
        .collect();
    format!("{before}(SELECT {} FROM ({inner}) AS __listed) AS {alias} {after}", items.join(", "))
}

/// A relation holding how many rows `query` gives, and `statement` (which
/// counts them, `count_over_derived::counts_all_of`) reading it from there.
/// `names` is how many columns the list after `alias` names, 0 without one.
async fn count_rows_of(
    query: &str,
    alias: &str,
    names: usize,
    statement: &str,
    start: usize,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<(String, String), String> {
    let nested = Box::pin(materialize_derived(query, database, tx)).await?;
    let body = nested.as_ref().map_or(query, |inner| inner.rewritten.as_str());
    let counted = crate::core::rql::executor::run_query_rows_held(body, database, tx).await;
    // `x(a, b)`: the list is passed by, but not one longer than the columns.
    let labels = if names > 0 && counted.is_ok() { select_labels(body, database).await } else { None };
    if let Some(inner) = &nested {
        drop_temps(database, &inner.temps, tx).await;
    }
    if let Some(labels) = labels {
        let columns = labels.iter().filter(|label| !crate::core::rql::nullable::is_hidden(label)).count();
        if names > columns {
            return Err(too_many_names(alias, columns, names));
        }
    }
    let (rows, _) = counted.map_err(|e| {
        let inner = e.trim_start_matches("subquery failed: ");
        // Nor is a derived table a rewrite made named to a client.
        if crate::core::rql::expr::is_input_error(inner) || alias.starts_with("__") {
            inner.to_string()
        } else {
            crate::core::notice::within(&format!("the subquery for '{}' failed", alias), &e)
        }
    })?;
    let temp = temp_name(alias, statement, 0);
    let rewritten = crate::core::rql::count_over_derived::read_count_from(statement, start, &temp)
        .ok_or_else(|| format!("the count over '{alias}' could not be read"))?;
    create_temporary(&format!("CREATE TABLE {temp} (\"count\" BIGINT)"), database, tx)
        .await
        .map_err(|e| crate::core::notice::within(&format!("could not materialise '{alias}'"), &e))?;
    let filled = crate::core::rql::executor::run_statement(
        &format!("INSERT INTO {temp} (\"count\") VALUES ({})", rows.count()),
        database,
        tx,
    )
    .await;
    if let Err(e) = filled {
        drop_temps(database, std::slice::from_ref(&temp), tx).await;
        return Err(crate::core::notice::within(&format!("could not fill '{alias}'"), &e));
    }
    Ok((temp, rewritten))
}

/// The rows of `query`, a relation of `statement`: in their tables' order
/// where the statement's own are read in parts and one of them may fail
/// (`row::late_error`). `own`: they may end at one that fails, for whom this
/// is watched.
async fn rows_to_store(
    query: &str,
    statement: &str,
    own: bool,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<(HeldRows, Option<Vec<u32>>), String> {
    let read = crate::core::rql::executor::run_query_rows_held(query, database, tx);
    // (Of a query that asks no other: the rows of that one are used whole.)
    if own
        && crate::core::rql::distinct_on::word_positions(query, "SELECT").count() == 1
        && crate::core::rql::executor::may_fail(query)
    {
        crate::core::row::late_error::own_rows();
        return read.await;
    }
    if crate::core::row::late_error::watched() && crate::core::rql::executor::may_fail(statement) {
        // (Apart: an error of the item's own ends the statement, not its rows.)
        let read = crate::core::row::late_error::apart(read);
        return Box::pin(crate::core::row::late_error::in_turn(read)).await;
    }
    read.await
}

/// [`materialize_query`] for a query that reads relations only.
async fn build_derived(
    query: &str,
    alias: &str,
    statement: &str,
    own: bool,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<String, String> {
    let (rows, scales) = rows_to_store(query, statement, own, database, tx)
        .await
        .map_err(|e| {
            // A value's input error is PostgreSQL's own words, unwrapped:
            // a join operand computed by a derived table (`join_on`) is
            // reported as the join reports it there.
            let inner = e.trim_start_matches("subquery failed: ");
            // Nor is a derived table a rewrite made named to a client.
            if crate::core::rql::expr::is_input_error(inner) || alias.starts_with("__") {
                inner.to_string()
            } else {
                crate::core::notice::within(&format!("the subquery for '{}' failed", alias), &e)
            }
        })?;

    if select_list_of(query).is_none() {
        return Err(format!("the subquery for '{}' must be a SELECT", alias));
    }
    let labels = select_labels(query, database).await.ok_or_else(|| {
        format!(
            "the subquery for '{}' has a column this cannot name; alias it with AS",
            alias
        )
    })?;

    let temp = named_by_order(temp_name(alias, statement, 0), query);
    let mut created = false;
    let built = build_relation(
        query,
        &temp,
        &labels,
        rows,
        scales.as_deref(),
        &format!("the subquery for '{}'", alias),
        database,
        tx,
        &mut created,
    )
    .await;
    if let Err(e) = built {
        // The caller is handed a name only on success, so a table created
        // before the fill failed is dropped here.
        if created {
            drop_temps(database, std::slice::from_ref(&temp), tx).await;
        }
        return Err(e);
    }
    Ok(temp)
}

/// Rows per `INSERT` such a relation is filled with: a statement per this many
/// rows rather than one holding every row's text.
const TABLE_AS_FILL_ROWS: usize = 512;

/// `rows` in parts of at most that many, and fewer where they are wide: a
/// part's text is held several times over while it is written.
fn fill_parts(rows: &[crate::core::row::row::Row]) -> Vec<&[crate::core::row::row::Row]> {
    let mut parts = Vec::with_capacity(rows.len() / TABLE_AS_FILL_ROWS + 1);
    let (mut start, mut bytes) = (0, 0);
    for (at, row) in rows.iter().enumerate() {
        bytes += row.approx_bytes();
        if at + 1 - start == TABLE_AS_FILL_ROWS || bytes >= FILL_CHUNK_BYTES {
            parts.push(&rows[start..=at]);
            (start, bytes) = (at + 1, 0);
        }
    }
    if start < rows.len() {
        parts.push(&rows[start..]);
    }
    parts
}

/// `CREATE TABLE … AS` (`ctas`): runs the query once in `tx`, creates the
/// table typed as a CTE's relation over the same query would be (the query's
/// description, so a client reading the new table sees the types it was
/// told), and fills it by `INSERT`s of its own, each of a piece of the rows.
/// `Ok(Some(rows))` written, or `Ok(None)` for `WITH NO DATA`. The caller has checked the name is free.
///
/// DDL is not transactional here: a fill that fails drops the table it
/// created, so a failed statement leaves nothing behind, as in PostgreSQL.
pub(crate) async fn create_table_as(
    statement: &crate::core::rql::ctas::CreateTableAs,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<u64>, String> {
    // The rewrite a top-level SELECT gets in `pgwire` (which saw this
    // statement as a CREATE), so the query runs as it would on its own.
    // `TABLE t` is `SELECT * FROM t`.
    let table_form = crate::core::rql::ctas::table_as_select(&statement.query);
    let query = table_form.as_deref().unwrap_or(&statement.query);
    // `AS VALUES (…), (…)`: the SELECT it means, its columns `column1`… as
    // PostgreSQL names them. It was "over anything but a SELECT or TABLE".
    values_of_one_length(crate::core::sql_scan::without_outer_parentheses(query))?;
    let values_form = values_as_select(query);
    let query = values_form.as_deref().unwrap_or(query);
    // `AS SELECT t COLLATE rdb_ci`: the column has it.
    let given = crate::core::rql::collation_given::given_in_a_query(query)?;
    let query = given.as_deref().unwrap_or(query);
    // `AS (SELECT …) UNION ALL (SELECT …)`, as the top level reads it.
    let unparenthesised = crate::core::sql_scan::plain_branch_parentheses(query);
    let query = unparenthesised.as_ref();
    // `… AS SELECT … FROM a JOIN b USING (id)`, before anything reads the
    // join: it was "JOIN of 'b' is missing its ON condition".
    let joined = using_over_built(query, database)?;
    let query = joined.as_deref().unwrap_or(query);
    let distinct_on = crate::core::rql::distinct_on::rewrite_statement(query);
    let query = distinct_on.as_deref().unwrap_or(query);
    use crate::core::rql::statement_snapshot::of_source;
    let materialized = of_source(Box::pin(materialize(query, database, tx))).await?;
    let after_cte = materialized.as_ref().map(|m| m.rewritten.as_str()).unwrap_or(query);
    let derived = match of_source(Box::pin(materialize_derived(after_cte, database, tx))).await {
        Ok(d) => d,
        Err(e) => {
            if let Some(m) = &materialized {
                drop_temps(database, &m.temps, tx).await;
            }
            return Err(e);
        }
    };
    let query = derived.as_ref().map(|d| d.rewritten.as_str()).unwrap_or(after_cte);
    let result = Box::pin(build_table_as(statement, query, database, tx)).await;
    if let Some(d) = &derived {
        drop_temps(database, &d.temps, tx).await;
    }
    if let Some(m) = &materialized {
        drop_temps(database, &m.temps, tx).await;
    }
    result
}

/// The column names a query's result carries, as PostgreSQL names them
/// (`count`, `upper`, `?column?`): its description's, else the select
/// list's own labels.
async fn result_labels(query: &str, database: &Arc<Database>) -> Option<Vec<String>> {
    match Box::pin(crate::pgwire::describe_query(database, query)).await {
        Ok(Some((fields, _))) if !fields.is_empty() => Some(fields.into_iter().map(|(name, _)| name).collect()),
        _ => select_labels(query, database).await,
    }
}

/// [`create_table_as`] for a query that reads relations only.
async fn build_table_as(
    statement: &crate::core::rql::ctas::CreateTableAs,
    query: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<u64>, String> {
    use crate::core::rql::ctas::quote_ident;
    if !query.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return Err("CREATE TABLE … AS over anything but a SELECT or TABLE is not supported; write it as a SELECT".to_string());
    }
    let named = crate::core::rql::ctas::subquery_items_named(query);
    let query = named.as_deref().unwrap_or(query);
    // The query's own error, as it would be on its own: not the subquery
    // runner's prefix.
    let (mut rows, scales) = crate::core::rql::statement_snapshot::of_source(crate::core::rql::executor::run_query_rows_held(query, database, tx))
        .await
        .map_err(|e| e.strip_prefix("subquery failed: ").map(str::to_string).unwrap_or(e))?;
    let labels = result_labels(query, database)
        .await
        .ok_or_else(|| "CREATE TABLE … AS has a column this cannot name; alias it with AS".to_string())?;
    if statement.columns.len() > labels.len() {
        return Err("too many column names were specified".to_string());
    }
    // A length or a precision that the query's text says a value has
    // (`x::numeric(5,1)`), which its rows do not.
    let told = crate::core::rql::ctas::TOLD.try_with(|told| (told.len() == labels.len()).then(|| told.clone())).ok().flatten();
    let lengths = match told {
        Some(told) => told,
        None => Box::pin(crate::core::rql::wire_types::declared_lengths(database, &statement.query, tx, labels.len())).await,
    };
    // The statement's list names the leading columns; the rest keep theirs.
    // (A stand-in for a name's capitals is the query's alone, `case_marks`.)
    let names: Vec<std::borrow::Cow<'_, str>> = labels
        .iter()
        .enumerate()
        .map(|(index, label)| crate::core::sql_scan::shown_capitals(statement.columns.get(index).unwrap_or(label)))
        .collect();
    let mut names: Vec<&str> = names.iter().map(|n| &**n).collect();
    // `5::oid` is `oid`, which the engine names after its own type. A column's
    // own name, and an alias, stand: `SELECT relname AS text`.
    let items = select_list_of(query).map(|list| crate::core::rql::lexer_ct::split_definitions(without_set_quantifier(list))).unwrap_or_default();
    let of_a_cast = |index: usize| {
        items.len() == labels.len() && items.get(index).is_some_and(|item| {
            let item = item.trim();
            split_alias(item).1.is_none() && implicit_alias(item).is_none() && bare_column(item).is_none() && !item.ends_with(".*")
        })
    };
    for (index, name) in names.iter_mut().enumerate().skip(statement.columns.len()) {
        if matches!(*name, "int8" | "varchar" | "text")
            && of_a_cast(index)
            && let Some(own) = lengths.get(index).copied().flatten().and_then(|(oid, _)| crate::core::rql::wire_types::cast_name_of(oid))
        {
            *name = own;
        }
    }
    // (A statement's own relation keeps the numbers.)
    let table = statement.name.trim_start_matches('"');
    let lasting = !is_statement_relation(table);
    if lasting {
        for name in names.iter_mut().skip(statement.columns.len()) {
            *name = unnumbered(*name);
        }
    }
    let names = names;
    for (index, name) in names.iter().enumerate() {
        if names[..index].contains(name) {
            return Err(format!("column \"{name}\" specified more than once"));
        }
    }
    // (What a statement keeps of a query for itself has one as an empty text.)
    if lasting && let Some(at) = lengths.iter().position(|told| told.is_some_and(|(oid, _)| oid == crate::core::rql::wire_types::VOID)) {
        return Err(format!("column \"{}\" has pseudo-type void", names.get(at).copied().unwrap_or("?")));
    }
    let telling = rows.telling(labels.len())?;
    if let Some(row) = telling.first() {
        if row.columns.len() < labels.len() {
            return Err(format!(
                "CREATE TABLE … AS: the query returned {} columns but names {}",
                row.columns.len(),
                labels.len()
            ));
        }
    }
    // Typed under the query's own labels, which is what the declared-type
    // lookups match against; the table then takes the statement's names.
    let mut columns = relation_columns(query, &labels, &telling, scales.as_deref(), database)
        .await
        .map_err(|index| {
            format!(
                "CREATE TABLE … AS: the query returned a type that cannot be stored in column '{}'",
                names.get(index).copied().unwrap_or("?")
            )
        })?;
    // A record is a value and no column's type.
    for (name, column) in names.iter().zip(&columns) {
        if let Some(rest) = column.sql_type.strip_prefix(crate::core::rql::records::TYPE_NAME) {
            return Err(format!("column \"{name}\" has pseudo-type record{rest}"));
        }
    }
    // (A name is a text to the engine, so a column of `regclass` with no value
    // in it was made one of texts. One with values has the oids.)
    let valueless: Vec<bool> =
        (0..labels.len()).map(|k| !telling.iter().any(|row| row.columns.get(k).is_some_and(|c| c.column_type != DbType::NULL))).collect();
    drop(telling);
    for ((column, length), valueless) in columns.iter_mut().zip(lengths).zip(valueless) {
        let named = |oid: i32| u32::try_from(oid).is_ok_and(|oid| crate::core::rql::type_modifier::reg_name(oid).is_some());
        let told = length.and_then(|length| {
            let numbers = valueless && column.sql_type == "TEXT" && named(length.0);
            crate::core::rql::wire_types::with_length(if numbers { "BIGINT" } else { column.sql_type.as_str() }, length)
        });
        if let Some(sql_type) = told {
            column.sql_type = sql_type;
        } else if lasting && length.is_none() && column.sql_type.starts_with("NUMERIC(38,") {
            // Computed (`n * 2`, `avg(n)`): the scale is that of the values
            // there are, and would round those that are written later.
            column.sql_type = "NUMERIC".to_string();
        }
    }
    // A column of an enum or a domain stays one: as its base type the new
    // table took any value, and sorted an enum by its letters.
    let mut own_types: Vec<Option<(String, bool)>> = match statement.types.len() == labels.len() {
        // As the statement's own text says, its expressions' too.
        true => statement
            .types
            .iter()
            .map(|ty| {
                let (name, array) = ty.as_ref()?;
                let shown = crate::core::rql::user_types::display_name(name);
                Some((if *array { format!("{shown}[]") } else { shown }, false))
            })
            .collect(),
        false => named_types(query, &labels, database),
    };
    // And a computed one (`max(m)`, `'ok'::mood`, a set operation's), as the
    // statement was read before its types were in their stored form.
    if let Some((_, of)) = statement.enum_columns.as_ref().filter(|(count, _)| *count == labels.len()) {
        for (at, name) in of {
            if let Some(own @ None) = own_types.get_mut(*at) {
                *own = Some((crate::core::rql::user_types::display_name(name), true));
            }
        }
    }
    let definitions: Vec<String> = names
        .iter()
        .zip(columns.iter())
        .zip(own_types.iter())
        .map(|((name, column), own)| match own {
            Some((own, true)) if column.declared == Some(DbType::ARRAY) || column.sql_type.ends_with("[]") => {
                format!("{} {own}[]", quote_ident(name))
            }
            Some((own, _)) => format!("{} {own}", quote_ident(name)),
            None => format!("{} {}", quote_ident(name), column.sql_type),
        })
        .collect();
    let storage = if statement.storage.is_empty() { String::new() } else { format!(" {}", statement.storage) };
    let mut create = format!("CREATE TABLE {} ({}){storage}", statement.name, definitions.join(", "));
    if own_types.iter().any(Option::is_some) {
        // The types' stored forms and constraints, as the front ends write
        // them into a `CREATE TABLE` that names one.
        let stored = Box::pin(crate::core::rql::user_types::rewrite(database, &create, Some(tx))).await;
        if let Some(stored) = stored.map_err(|(_, message)| message)? {
            create = stored;
        }
    }
    // From here a failure has a table to drop.
    let _unbroken = crate::core::cancel::unbroken();
    crate::core::rql::executor::run_statement(&create, database, tx).await?;
    if !statement.with_data {
        return Ok(None);
    }
    let column_list: Vec<String> = names.iter().map(|name| quote_ident(name)).collect();
    let column_list = column_list.join(", ");
    let count = rows.count();
    let head = format!("INSERT INTO {} ({column_list})", statement.name);
    let filled: Result<(), String> = async {
        use crate::core::rql::insert_lane::{Cell, Given, Later};
        // The first rows go by the statement (`insert_lane`).
        let mut direct = Later::new(None);
        loop {
            let chunk = rows.next_piece()?;
            if chunk.is_empty() {
                break;
            }
            let whole = chunk.iter().all(|row| row.columns.len() >= columns.len());
            if whole && let Some(lane) = direct.get(columns.len(), database, tx).await {
                let given = |lane: &crate::core::rql::insert_lane::Lane, row: usize, at: usize| {
                    let (cell, column) = (&chunk[row].columns[at], &columns[at]);
                    let scale = column.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
                    let held = Cell { ty: cell_type(column, cell), bytes: cell.data.into_slice(), scale, zoned: None };
                    match lane.stored(at, &held) {
                        Some(stored) => Ok(stored),
                        None => cell_literal(column, cell).map(|text| Given::Literal(text.into())).ok_or_else(String::new),
                    }
                };
                if lane.write(chunk.len(), &given, database, 0, tx).await? {
                    continue;
                }
            }
            let mut tuples: Vec<String> = Vec::with_capacity(chunk.len());
            for row in &chunk {
                let mut parts: Vec<String> = Vec::with_capacity(names.len());
                for (index, (cell, column)) in row.columns.iter().zip(columns.iter()).enumerate() {
                    parts.push(cell_literal(column, cell).ok_or_else(|| {
                        format!(
                            "CREATE TABLE … AS: the query returned a {:?} value in column '{}' that cannot be stored",
                            column.declared.as_ref().unwrap_or(&cell.column_type),
                            names.get(index).copied().unwrap_or("?"),
                        )
                    })?);
                }
                tuples.push(format!("({})", parts.join(", ")));
            }
            crate::core::rql::executor::run_statement(
                &format!("{head} VALUES {}", tuples.join(", ")),
                database,
                tx,
            )
            .await?;
            direct.after(&head);
        }
        Ok(())
    }
    .await;
    if let Err(e) = filled {
        let _ = crate::core::rql::executor::run_statement(&format!("DROP TABLE {}", statement.name), database, tx).await;
        return Err(e);
    }
    Ok(Some(count))
}

/// Drops the temporary tables a statement materialised. Best effort: a failure
/// here must not mask the statement's own result.
pub async fn drop_temps(
    database: &Arc<Database>,
    temps: &[String],
    tx: crate::core::mvcc::transaction::TxId,
) {
    for temp in temps {
        crate::owner_probe!(crate::core::mvcc::owner::probe::Site::DropTemps, tx, database);
        let sql = format!("DROP TABLE {}", temp);
        match crate::core::rql::executor::run_statement(&sql, database, tx).await {
            Ok(()) => crate::core::cancel::temporary_dropped(temp),
            Err(e) => log::warn!("could not drop the temporary table {}: {}", temp, e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `at a` is a column called `at`, `d AT x` is no alias. Breaks when the
    /// column that stands alone is read as the operator again.
    #[test]
    fn a_column_called_at_takes_an_alias() {
        assert_eq!(implicit_alias("at a"), Some("a"));
        assert_eq!(item_label("at a").as_deref(), Some("a"));
        assert_eq!(implicit_alias("d AT x"), None);
    }

    /// Breaks when `split_alias` reads quoted text again: a view's text in a
    /// literal holds ` AS ` and brackets.
    #[test]
    fn an_as_inside_a_literal_is_no_alias() {
        let item = "CASE oid WHEN 5 THEN 'SELECT a AS b FROM t WHERE (a' END AS d";
        assert_eq!(split_alias(item), ("CASE oid WHEN 5 THEN 'SELECT a AS b FROM t WHERE (a' END", Some("d")));
        assert_eq!(split_alias("CASE 1 WHEN 1 THEN 'x AS y' END").1, None);
    }

    /// A statement that ends without dropping its temporary tables, as one
    /// that unwinds does, leaves none behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_that_unwinds_leaves_no_temporary_table() {
        use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
        let db = crate::replication::test_support::in_memory_database().await;
        let statement = std::sync::Arc::new(StatementCancel::new(None));
        let temps = STATEMENT_CANCEL
            .scope(statement, async {
                let sql = "WITH a AS (SELECT 1 AS x) SELECT a.x, b.x FROM a JOIN a b ON a.x = b.x";
                let tx = crate::core::mvcc::transaction::FROZEN_TX;
                let made = Box::pin(materialize(sql, &db, tx)).await.unwrap().expect("a CTE");
                assert!(!made.temps.is_empty() && made.temps.iter().all(|t| db.has_table(t)), "{:?}", made.temps);
                made.temps
            })
            .await;
        for _ in 0..200 {
            if !temps.iter().any(|t| db.has_table(t)) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("{temps:?} were left");
    }

    /// The levels counted are those with rows, the first the non-recursive
    /// term's. Mutation: counted from the iteration that found none, a series
    /// that just fits was stopped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recursion_fills_the_levels_it_may_and_no_more() {
        use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
        let db = crate::replication::test_support::in_memory_database().await;
        let tx = crate::core::mvcc::transaction::FROZEN_TX;
        // A series to `last` has as many levels.
        for (last, levels, stops) in [
            (5, None, false),
            (5, Some(5), false),
            (6, Some(5), true),
            (1, Some(1), false),
            (2, Some(1), true),
            (1, Some(0), true),
            (5, Some(u32::MAX), false),
        ] {
            let sql = format!("WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {last}) SELECT n FROM c");
            let statement = std::sync::Arc::new(StatementCancel::new(None).with_recursion_levels(levels));
            let error = STATEMENT_CANCEL
                .scope(statement, async {
                    match Box::pin(materialize(&sql, &db, tx)).await {
                        Ok(made) => {
                            drop_temps(&db, &made.expect("a CTE").temps, tx).await;
                            None
                        }
                        Err(e) => Some(e),
                    }
                })
                .await;
            assert_eq!(error.is_some(), stops, "{last} in {levels:?}: {error:?}");
            if let Some(e) = error {
                assert_eq!(recursion_stopped_after(&e), levels, "{e}");
                assert_eq!(crate::pgwire::sqlstate_for(&e), "54000", "{e}");
            }
        }
        assert_eq!(recursion_stopped_after("the WITH clause 'c' recursed more than 10000 times"), None);
    }

    /// An alias without `AS` names the item; an expression's last keyword
    /// or operand does not.
    #[test]
    fn an_alias_without_as_names_the_item() {
        assert_eq!(item_label("ROW_NUMBER() OVER (PARTITION BY d ORDER BY c) rn").as_deref(), Some("rn"));
        assert_eq!(item_label("count(*) n").as_deref(), Some("n"));
        assert_eq!(item_label("a.b c").as_deref(), Some("c"));
        assert_eq!(item_label("x + 1 \"Y\"").as_deref(), Some("Y"));
        assert_eq!(implicit_alias("CASE WHEN a THEN 1 ELSE 2 END"), None);
        assert_eq!(implicit_alias("x IS NULL"), None);
        assert_eq!(implicit_alias("a AND b"), None);
        assert_eq!(implicit_alias("NOT b"), None);
        assert_eq!(implicit_alias("a || b"), None);
        assert_eq!(implicit_alias("x COLLATE \"C\""), None);
        for (item, name) in [
            ("ARRAY[1.5] a", Some("a")),
            ("v[1]a", Some("a")),
            ("'{1}'::int[] \"a b\"", Some("a b")),
            ("id \"a b\"", Some("a b")),
            ("t.\"a b\"", None),
            ("ARRAY[a, b]", None),
            ("v[i]", None),
        ] {
            assert_eq!(implicit_alias(item), name, "{item}");
        }
    }

    #[test]
    fn recursive_marks_every_definition_and_only_the_keyword_does() {
        // Run as non-recursive it would return the base case and no error, so
        // the keyword has to reach the materialisation.
        let (defs, rest) = split_with("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3), u AS (SELECT 2) SELECT * FROM t")
            .expect("split")
            .expect("a WITH");
        assert!(defs.iter().all(|d| d.recursive));
        assert_eq!(defs[0].columns.as_deref(), Some(&["n".to_string()][..]));
        assert_eq!(rest, "SELECT * FROM t");
        let (anchor, all, term) = recursive_split(&defs[0], &defs[0].body).expect("recursive").expect("its form");
        assert_eq!((anchor, all, term), ("SELECT 1", true, "SELECT n + 1 FROM t WHERE n < 3"));
        assert!(recursive_split(&defs[1], &defs[1].body).is_none(), "u does not name itself");
        // A CTE merely *named* something starting with "recursive" is not.
        let (defs, _) = split_with("WITH recursive_totals AS (SELECT a FROM b) SELECT a FROM recursive_totals")
            .expect("split")
            .expect("a WITH");
        assert!(!defs[0].recursive);
        // PostgreSQL 14's SEARCH and CYCLE are refused rather than dropped.
        let err = split_with("WITH RECURSIVE t AS (SELECT 1 UNION ALL SELECT 1 FROM t) CYCLE x SET y USING z SELECT * FROM t").unwrap_err();
        assert!(err.contains("CYCLE"), "{err}");
    }

    #[test]
    fn a_statement_without_with_is_left_alone() {
        assert!(split_with("SELECT 1 FROM t").unwrap().is_none());
        // `withdrawals` must not read as the keyword.
        assert!(split_with("SELECT x FROM withdrawals").unwrap().is_none());
    }

    #[test]
    fn splits_one_and_several_definitions() {
        let (defs, rest) = split_with("WITH a AS (SELECT id FROM t) SELECT id FROM a")
            .unwrap()
            .unwrap();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].name, "a");
        assert_eq!(defs[0].body, "SELECT id FROM t");
        assert_eq!(rest, "SELECT id FROM a");

        let (defs, rest) = split_with(
            "WITH a AS (SELECT id FROM t), b AS (SELECT id FROM u) INSERT INTO v (id) SELECT id FROM b",
        )
        .unwrap()
        .unwrap();
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[1].name, "b");
        assert!(rest.starts_with("INSERT INTO v"));
    }

    #[test]
    fn a_nested_paren_in_the_body_does_not_end_it() {
        let (defs, _) = split_with(
            "WITH a AS (SELECT id FROM t WHERE x IN (SELECT y FROM u)) SELECT id FROM a",
        )
        .unwrap()
        .unwrap();
        assert_eq!(defs.len(), 1);
        assert!(defs[0].body.ends_with("(SELECT y FROM u))") || defs[0].body.contains("IN ("));
    }

    #[test]
    fn labels_follow_postgres_naming() {
        assert_eq!(item_label("d.id").as_deref(), Some("id"));
        assert_eq!(item_label("id").as_deref(), Some("id"));
        assert_eq!(item_label("\"id\"").as_deref(), Some("id"));
        assert_eq!(item_label("count(*) AS n").as_deref(), Some("n"));
        // PostgreSQL's own names, not guesses: `WITH c AS (SELECT count(*)
        // FROM t) SELECT count FROM c` and `SELECT 'x'::text` named `text`
        // are what it answers. Refused, every such CTE failed there.
        assert_eq!(item_label("count(*)").as_deref(), Some("count"));
        assert_eq!(item_label("'x'::text").as_deref(), Some("text"));
        assert_eq!(item_label("upper(s)").as_deref(), Some("upper"));
        // Unnameable rather than invented. A star is expanded from the
        // query's description instead (`select_labels`), and an item
        // PostgreSQL itself calls `?column?` has no name to refer to.
        assert_eq!(item_label("*"), None);
        assert_eq!(item_label("t.*"), None);
        assert_eq!(item_label("1 + 2"), None);
    }

    #[test]
    fn only_relation_references_are_replaced() {
        let f = replace_relation_references;
        assert_eq!(f("SELECT a FROM cte", "cte", "__t"), "SELECT a FROM __t");
        assert_eq!(
            f("SELECT a FROM x JOIN cte ON 1", "cte", "__t"),
            "SELECT a FROM x JOIN __t ON 1"
        );
        // Qualifying something is a relation reference too.
        assert_eq!(
            f("SELECT cte.id FROM cte", "cte", "__t"),
            "SELECT __t.id FROM __t"
        );
        // A longer identifier merely starting with the name is untouched.
        assert_eq!(
            f("SELECT a FROM cte_extra", "cte", "__t"),
            "SELECT a FROM cte_extra"
        );
        // Inside a literal it is data.
        assert_eq!(
            f("SELECT 'cte' FROM cte", "cte", "__t"),
            "SELECT 'cte' FROM __t"
        );
    }

    #[test]
    fn a_column_sharing_the_ctes_name_is_left_alone() {
        // Real migration SQL: a CTE named `domain_id` beside a column of the
        // same name. Rewriting the column list shifted the insert's columns and
        // surfaced as a bogus "column not found" about a string literal.
        let sql = "INSERT INTO users (id, domain_id, name) \
                   SELECT domain_id.id, 'x' FROM domain_id";
        let out = replace_relation_references(sql, "domain_id", "__cte_d");
        // Its own name as its alias: `w.x` is the alias's, and stays.
        assert_eq!(
            replace_relation_references("SELECT w.x FROM w AS w, b JOIN w w ON w.x = 1", "w", "__cte_w"),
            "SELECT w.x FROM __cte_w AS w, b JOIN __cte_w w ON w.x = 1"
        );
        assert_eq!(replace_relation_references("SELECT a FROM w w (a)", "w", "__cte_w"), "SELECT a FROM __cte_w w (a)");
        assert!(
            out.contains("(id, domain_id, name)"),
            "column list changed: {}",
            out
        );
        assert!(
            out.contains("__cte_d.id"),
            "qualified ref not rewritten: {}",
            out
        );
        assert!(
            out.contains("FROM __cte_d"),
            "relation not rewritten: {}",
            out
        );
    }

    #[test]
    fn a_column_qualified_by_another_relation_is_left_alone() {
        // `users.domain_id` is a column of `users`, not the CTE.
        let out = replace_relation_references(
            "SELECT users.domain_id FROM domain_id",
            "domain_id",
            "__cte_d",
        );
        assert!(out.contains("users.domain_id"), "{}", out);
        assert!(out.contains("FROM __cte_d"), "{}", out);
    }

    /// Each bracket has a `FROM` list of its own, and an alias hides the
    /// name where it is given.
    #[test]
    fn a_name_is_replaced_where_it_is_the_relation_and_nowhere_else() {
        let same = |sql: &str| assert_eq!(replace_relation_references(sql, "k", "__t"), sql);
        // A column in the select list of a derived table, a function's
        // argument, the FROM of a function.
        same("SELECT * FROM (SELECT id, k, d FROM h) x");
        same("SELECT * FROM a, f(x, k) g WHERE g.k = 1");
        same("SELECT extract(year FROM k), substring(s FROM k), trim(BOTH FROM k) FROM h");
        same("SELECT 1 FROM h WHERE a IS DISTINCT FROM k AND b IS NOT DISTINCT FROM k");
        same("SELECT * FROM a JOIN b USING (k, id) ORDER BY id, k");
        same("SELECT * FROM a JOIN b ON (a.x = b.x), c WHERE c.i IN (1, k)");
        same("SELECT x -- FROM k, k\n FROM h /* , k */, i");
        // An alias, before and after it is read, and in a query inside.
        same("SELECT k.id FROM h k");
        same("SELECT k.id FROM h AS k WHERE EXISTS (SELECT 1 FROM i WHERE i.id = k.id)");
        same("SELECT k.id FROM (SELECT 1 AS id) k");
        same("SELECT k.id FROM f(1) AS k(id)");
        same("SELECT k.v FROM h, unnest(h.a) WITH ORDINALITY k(v, n)");
        same("SELECT k.id FROM h \"k\"");
        same("SELECT k.id FROM public.k");
        // The table a statement writes is no WITH item.
        same("UPDATE k SET a = k.a + 1 WHERE k.id = 1");
        same("UPDATE h k SET a = k.a + 1");
        same("DELETE FROM k WHERE k.id = 1");
        same("INSERT INTO k (a, k) VALUES (1, 2) RETURNING k.a");

        for (sql, out) in [
            ("SELECT * FROM a, k", "SELECT * FROM a, __t"),
            ("SELECT * FROM a x, k y", "SELECT * FROM a x, __t y"),
            ("SELECT * FROM (SELECT id, k FROM h) x, k", "SELECT * FROM (SELECT id, k FROM h) x, __t"),
            ("SELECT * FROM (SELECT id, k FROM k) x", "SELECT * FROM (SELECT id, k FROM __t) x"),
            ("SELECT * FROM (a JOIN k ON a.i = k.i)", "SELECT * FROM (a JOIN __t ON a.i = __t.i)"),
            ("SELECT * FROM (k JOIN a ON a.i = k.i) JOIN b ON b.i = k.i", "SELECT * FROM (__t JOIN a ON a.i = __t.i) JOIN b ON b.i = __t.i"),
            ("SELECT * FROM a JOIN b ON (a.x = b.x), k", "SELECT * FROM a JOIN b ON (a.x = b.x), __t"),
            ("SELECT * FROM a LEFT JOIN b USING (id), k", "SELECT * FROM a LEFT JOIN b USING (id), __t"),
            ("SELECT K.a FROM K WHERE K.a = 'k'", "SELECT __t.a FROM __t WHERE __t.a = 'k'"),
            ("SELECT k.a FROM k k", "SELECT k.a FROM __t k"),
            ("SELECT x.a FROM k AS x", "SELECT x.a FROM __t AS x"),
            ("SELECT count(k.*) FROM h, k", "SELECT count(__t.*) FROM h, __t"),
            ("SELECT extract(year FROM k.d) FROM k", "SELECT extract(year FROM __t.d) FROM __t"),
            ("SELECT 1 FROM h WHERE EXISTS (SELECT 1 FROM i WHERE i.a = k.a)", "SELECT 1 FROM h WHERE EXISTS (SELECT 1 FROM i WHERE i.a = __t.a)"),
            ("SELECT k.a FROM k UNION SELECT k.a FROM h k", "SELECT __t.a FROM __t UNION SELECT k.a FROM h k"),
            (
                "SELECT k.a FROM h k WHERE k.a IN (SELECT k.a FROM k)",
                "SELECT k.a FROM h k WHERE k.a IN (SELECT __t.a FROM __t)",
            ),
            ("SELECT (SELECT max(k.a) FROM k), k FROM h", "SELECT (SELECT max(__t.a) FROM __t), k FROM h"),
            ("DELETE FROM h USING k WHERE h.a = k.a", "DELETE FROM h USING __t WHERE h.a = __t.a"),
            ("DELETE FROM k WHERE a IN (SELECT a FROM k)", "DELETE FROM k WHERE a IN (SELECT a FROM __t)"),
            ("UPDATE h SET a = k.a FROM k WHERE h.i = k.i", "UPDATE h SET a = __t.a FROM __t WHERE h.i = __t.i"),
            ("INSERT INTO h (i, k) SELECT i, k FROM k", "INSERT INTO h (i, k) SELECT i, k FROM __t"),
            ("INSERT INTO k SELECT k.i FROM k", "INSERT INTO k SELECT __t.i FROM __t"),
            ("INSERT INTO k SELECT k.i FROM k RETURNING k.a", "INSERT INTO k SELECT __t.i FROM __t RETURNING k.a"),
            (
                "INSERT INTO k (i, a) SELECT k.i, k.a FROM k WHERE k.i > 1 ON CONFLICT (i) DO UPDATE SET a = k.a + excluded.a",
                "INSERT INTO k (i, a) SELECT __t.i, __t.a FROM __t WHERE __t.i > 1 ON CONFLICT (i) DO UPDATE SET a = k.a + excluded.a",
            ),
            (
                "MERGE INTO h USING k ON h.i = k.i WHEN MATCHED THEN UPDATE SET a = k.a",
                "MERGE INTO h USING __t ON h.i = __t.i WHEN MATCHED THEN UPDATE SET a = __t.a",
            ),
            ("SELECT * FROM h CROSS JOIN LATERAL (SELECT k.a FROM k) x", "SELECT * FROM h CROSS JOIN LATERAL (SELECT __t.a FROM __t) x"),
        ] {
            assert_eq!(replace_relation_references(sql, "k", "__t"), out, "{sql}");
        }
        // A name that is a word of the language, but may be a table's.
        let sql = "SELECT set.a FROM set WHERE set.a = 1";
        assert_eq!(replace_relation_references(sql, "set", "__t"), "SELECT __t.a FROM __t WHERE __t.a = 1");
    }

    /// The statement temporaries' prefix is refused for any other table,
    /// whatever its case, and open only inside this module's own creates
    /// and a replica's apply.
    ///
    /// Mutation: `reserved_name_refusal` ignoring `CREATING_TEMPORARY` (the
    /// scoped calls are refused too).
    #[tokio::test]
    async fn the_temporary_prefix_is_reserved_outside_this_module() {
        let own = temp_name("c", "WITH c AS (SELECT 1) SELECT 1", 0);
        for name in ["__cte_orders", "__CTE_x", "__Cte_", own.as_str(), "crdb_stage_0123456789abcdef", "crdb_stage_p_0123456789abcdef"] {
            let refused = reserved_name_refusal(name).unwrap_or_else(|| panic!("{name} was accepted"));
            assert_eq!(crate::pgwire::sqlstate_for(&refused), "42939", "{refused}");
            assert_eq!(
                crate::pgwire::sqlstate_for(&format!("could not rename t to {name}: {refused}")),
                "42939"
            );
            assert_eq!(allowing_temporaries(async { reserved_name_refusal(name) }).await, None, "{name}");
        }
        for name in ["orders", "_cte_x", "__ct", "my__cte_x", "__cat_tables_1f", "crdb_stage_loads", "crdb_stage_0123456789", "crdb_stage_0123456789ABCDEF"] {
            assert_eq!(reserved_name_refusal(name), None, "{name}");
        }
    }

    /// A CTE called `tmp` is a statement's too.
    #[test]
    fn a_sessions_temporary_table_is_no_statements() {
        for (name, statements) in [
            ("__cte_x_0_ab12", true),
            ("__cte_tmp_0_ab12", true),
            ("__cte_tmp_00000000000000a1_t", false),
            ("t", false),
        ] {
            assert_eq!(is_statement_relation(name), statements, "{name}");
        }
        for (name, session) in [
            ("__cte_tmp_00000000000000a1_t", Some(0xa1)),
            ("__CTE_Tmp_00000000000000A1_t", Some(0xa1)),
            ("__cte_tmp_0_ab12", None),
            ("__cte_tmp_00000000000000a1", None),
            ("__cte_x_0_ab12", None),
            ("__cte_t", None),
            ("t", None),
        ] {
            assert_eq!(temporary_session(name), session, "{name}");
        }
    }

    #[test]
    fn temp_names_are_prefixed_and_never_shared() {
        let named_as_a_table = temp_name("tmp_00000000000000a1_t", "WITH tmp_00000000000000a1_t AS (SELECT 1) SELECT 1", 0);
        assert!(is_statement_relation(&named_as_a_table), "{named_as_a_table}");
        let a = temp_name("roles", "WITH roles AS (SELECT 1) SELECT 1", 0);
        let b = temp_name("roles", "WITH roles AS (SELECT 2) SELECT 2", 0);
        assert!(a.starts_with("__cte_roles_0_"));
        assert_ne!(a, b);

        // The same statement twice must *also* differ. Two sessions running one
        // statement used to agree on a name, so one dropped the table the other
        // was reading — which is how a paginated count run concurrently failed
        // with "Table not found".
        let one = "WITH roles AS (SELECT 1) SELECT 1";
        assert_ne!(temp_name("roles", one, 0), temp_name("roles", one, 0));
    }

    #[test]
    fn a_made_relation_is_told_by_the_name_it_was_given() {
        for name in ["a", "order_items", "a_1_b"] {
            let made = temp_name(name, "SELECT 1", 12);
            assert_eq!(name_in_statement(&made), Some(name));
            assert_eq!(name_in_statement(&(made + IN_ORDER)), Some(name));
        }
        for other in ["a", "orders_0_ab", "__cte_a", "__cte__0_ab"] {
            assert_eq!(name_in_statement(other), None, "{other}");
        }
    }

    #[test]
    fn a_relation_filled_in_an_order_is_named_so() {
        let series = temp_name("g", "SELECT g FROM generate_series(1, 3) g", 100) + IN_ORDER;
        assert!(keeps_order(&series));
        let marked = |query: &str| keeps_order(&named_by_order(temp_name("q", query, 0), query));
        assert!(marked("SELECT a FROM t ORDER BY a"));
        assert!(marked(&format!("SELECT g * 2 AS x FROM {series} g WHERE g > 3")));
        assert!(!marked("SELECT a FROM t"));
        assert!(!marked("SELECT row_number() OVER (ORDER BY a) AS n FROM t"));
        assert!(!marked(&format!("SELECT t.a FROM t JOIN {series} g ON g.g = t.a")));
        assert!(!keeps_order("orders__in_order"));
    }

    #[test]
    fn a_with_clause_after_the_insert_target_is_moved_to_the_front() {
        assert_eq!(
            hoist_insert_with(
                "INSERT INTO t (a, b) WITH w AS (SELECT n FROM d) SELECT n, 'x' FROM w \
                 ON CONFLICT (a) DO NOTHING RETURNING a"
            )
            .as_deref(),
            Some(
                "WITH w AS (SELECT n FROM d) INSERT INTO t (a, b) SELECT n, 'x' FROM w \
                 ON CONFLICT (a) DO NOTHING RETURNING a"
            )
        );
        // No column list, and several definitions.
        assert_eq!(
            hoist_insert_with("INSERT INTO t WITH v AS (SELECT 1 AS a), w AS (SELECT a FROM v) SELECT a FROM w")
                .as_deref(),
            Some("WITH v AS (SELECT 1 AS a), w AS (SELECT a FROM v) INSERT INTO t SELECT a FROM w")
        );
        // Everything else is left as written.
        assert!(hoist_insert_with("INSERT INTO t (a) SELECT a FROM w").is_none());
        assert!(hoist_insert_with("INSERT INTO t (a) VALUES (1)").is_none());
        assert!(hoist_insert_with("WITH w AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM w").is_none());
        assert!(hoist_insert_with("INSERT INTO withdrawals SELECT a FROM w").is_none());
        // CREATE TABLE … AS, its trailing WITH NO DATA kept after the query.
        assert_eq!(
            hoist_insert_with("CREATE TABLE c (x) AS WITH w AS (SELECT n FROM d) SELECT n FROM w WITH NO DATA")
                .as_deref(),
            Some("WITH w AS (SELECT n FROM d) CREATE TABLE c (x) AS SELECT n FROM w WITH NO DATA")
        );
        assert!(hoist_insert_with("CREATE TABLE c AS SELECT n FROM d").is_none());
        assert!(hoist_insert_with("CREATE TABLE c (n INT)").is_none());
        assert!(
            hoist_insert_with("CREATE TABLE c AS WITH m AS (MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE RETURNING t.a) SELECT a FROM m")
                .is_none()
        );
    }

    #[test]
    fn a_body_of_named_constants_is_one_typed_row() {
        let columns =
            constant_body("SELECT 50 AS a, 'it''s' AS b, NULL AS c, true AS d, 1.50 AS e, 3000000000 AS f")
                .expect("constant");
        let labels: Vec<&str> = columns.iter().map(|c| c.label.as_str()).collect();
        let types: Vec<&str> = columns.iter().map(|c| c.sql_type.as_str()).collect();
        assert_eq!(labels, ["a", "b", "c", "d", "e", "f"]);
        assert_eq!(types, ["INTEGER", "TEXT", "TEXT", "BOOLEAN", "NUMERIC(38,2)", "BIGINT"]);
        assert_eq!(columns[1].value, "'it''s'");
        assert_eq!(columns[4].db_type, DbType::DECIMAL);
        // A column, a relation or an unnamed item is a query, not a constant row.
        assert!(constant_body("SELECT n AS a").is_none());
        assert!(constant_body("SELECT 1 AS a FROM t").is_none());
        assert!(constant_body("SELECT 1").is_none());
        assert!(constant_body("SELECT 'a' || 'b' AS c").is_none());
    }

    #[test]
    fn a_with_clause_keeps_its_column_list() {
        let (defs, _) = split_with("WITH a (x, \"y\") AS (SELECT 1, 2) SELECT x FROM a").expect("split").expect("a WITH");
        assert_eq!(defs[0].columns.as_deref(), Some(&["x".to_string(), "y".to_string()][..]));
        assert!(split_with("WITH a (x, ) AS (SELECT 1, 2) SELECT x FROM a").is_err());
        // Fewer names than columns rename the first ones; more is 42P10.
        assert_eq!(renamed(vec!["?column?".into(), "b".into()], &defs[0]).unwrap(), ["x", "y"]);
        let one = CteDef { name: "t".into(), body: String::new(), columns: Some(vec!["k".into()]), recursive: false };
        assert_eq!(renamed(vec!["a".into(), "b".into()], &one).unwrap(), ["k", "b"]);
        assert!(renamed(vec![], &one).unwrap_err().contains("has 0 columns available but 1 columns specified"));
    }

    #[test]
    fn a_quoted_with_name_is_read_to_its_closing_quote() {
        let sql = "WITH \"x\tAS\t(DELETE\tFROM\tt\tRETURNING\tid),\ty\" AS (SELECT 1) SELECT 1";
        let (defs, rest) = split_with(sql).expect("split").expect("a WITH");
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].name, "x\tAS\t(DELETE\tFROM\tt\tRETURNING\tid),\ty");
        assert_eq!((defs[0].body.as_str(), rest.as_str()), ("SELECT 1", "SELECT 1"));
        let (defs, _) = split_with("WITH \"A b\"(\"c\") AS (SELECT 1) SELECT 1").expect("split").expect("a WITH");
        assert_eq!((defs[0].name.as_str(), defs[0].columns.as_deref()), ("A b", Some(&["c".to_string()][..])));
        let (defs, _) = split_with("WITH \"x\"\"y\" AS (SELECT 1) SELECT 1").expect("split").expect("a WITH");
        assert_eq!((defs.len(), defs[0].name.as_str()), (1, "x\"y"));
        for sql in [
            "WITH \"x AS (SELECT 1) SELECT 1",
            "WITH \"\" AS (SELECT 1) SELECT 1",
            "WITH x\"y\" AS (SELECT 1) SELECT 1",
            "WITH x;y AS (SELECT 1) SELECT 1",
            "WITH a (\"x) AS (SELECT 1), b(y\") AS (SELECT 1) SELECT 1",
        ] {
            assert!(split_with(sql).is_err(), "{sql}");
        }
        // Moved to the front, such a name keeps its quotes.
        assert_eq!(
            hoist_insert_with("INSERT INTO t WITH \"a-b\" AS (SELECT 1 AS n) SELECT n FROM \"a-b\"").as_deref(),
            Some("WITH \"a-b\" AS (SELECT 1 AS n) INSERT INTO t SELECT n FROM \"a-b\"")
        );
    }

    #[test]
    fn a_with_that_writes_below_the_top_is_found() {
        let d = "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d";
        for sql in [
            format!("SELECT * FROM ({d}) x"),
            format!("SELECT ( {d})"),
            format!("DELETE FROM t WHERE id IN ({d})"),
            format!("CREATE VIEW v AS SELECT * FROM ({d}) x"),
            format!("CREATE POLICY p ON t USING (id IN ({d}))"),
            format!("EXPLAIN ANALYZE SELECT * FROM ({d}) x"),
            format!("WITH a AS ({d}) SELECT * FROM a"),
            "SELECT * FROM (WITH RECURSIVE a (x) AS (SELECT 1), \"B\" AS MATERIALIZED ((UPDATE t SET v = 1 RETURNING v)) SELECT 1) x".to_string(),
            "SELECT * FROM (WITH a AS (WITH b AS (SELECT 1) INSERT INTO t SELECT * FROM b RETURNING *) SELECT 1) x".to_string(),
            "SELECT * FROM (WITH\"d\" AS (DELETE FROM t RETURNING id) SELECT * FROM d) x".to_string(),
            "SELECT * FROM (WITH RECURSIVE a (x) AS (SELECT 1) SEARCH DEPTH FIRST BY x SET o CYCLE x, y SET c TO 1 DEFAULT 0 USING p, \
             d AS (DELETE FROM t RETURNING id) SELECT * FROM a) x"
                .to_string(),
        ] {
            assert!(writes_below_the_top(&sql), "{sql}");
            assert!(writes_in_a_with(&sql), "{sql}");
        }
        for sql in [
            d.to_string(),
            format!("({d})"),
            format!("(({d})) LIMIT 1"),
            format!("COPY ({d}) TO STDOUT"),
            format!("EXPLAIN (COSTS OFF) ({d})"),
            format!("CREATE TABLE n AS ({d})"),
            format!("INSERT INTO t (id, v) ({d})"),
            "WITH a AS (WITH b AS (SELECT 1) DELETE FROM t RETURNING *) SELECT * FROM a".to_string(),
        ] {
            assert!(!writes_below_the_top(&sql), "{sql}");
            assert!(writes_in_a_with(&sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM (WITH d AS (SELECT 1) SELECT * FROM d) x",
            "SELECT '(WITH d AS (DELETE FROM t) SELECT 1)'",
            "SELECT * FROM (WITH deleted AS (SELECT * FROM delete_log) SELECT * FROM deleted) x",
            "CREATE TABLE t (id int) WITH (fillfactor = 70)",
            "SELECT * FROM generate_series(1, 2) WITH ORDINALITY AS g(a, b), (SELECT 1) x",
        ] {
            assert!(!writes_below_the_top(sql) && !writes_in_a_with(sql), "{sql}");
        }
    }

    #[test]
    fn a_with_holds_queries_and_changes_of_rows_alone() {
        for sql in [
            "WITH q AS (SELECT 1) SELECT 1",
            "WITH q AS ((SELECT 1) UNION (SELECT 2)) (SELECT 1)",
            "WITH q AS (VALUES (1)) VALUES (2)",
            "WITH q AS (/* n */ SELECT 1) SELECT 1",
            "WITH q AS (WITH r AS (SELECT 1) SELECT * FROM r) SELECT 1",
            "WITH q AS (DELETE FROM t RETURNING id) INSERT INTO u SELECT id FROM q",
            "WITH q AS (SELECT 1) UPDATE t SET a = 1",
            "WITH q AS (SELECT 1 AS a) CREATE TABLE n AS SELECT a FROM q",
            "WITH q AS (SELECT 1 AS a) MERGE INTO t USING q ON t.a = q.a WHEN MATCHED THEN DELETE",
        ] {
            assert!(split_with(sql).unwrap_or_else(|e| panic!("{sql}: {e}")).is_some(), "{sql}");
        }
        for (sql, near) in [
            ("WITH q AS (TRUNCATE t) SELECT 1", "TRUNCATE"),
            ("WITH q AS ((DROP TABLE t)) SELECT 1", "DROP"),
            ("WITH q AS (/* n */ ALTER TABLE t ADD z INT) SELECT 1", "ALTER"),
            ("WITH q AS (UPDATEX t SET a = 1) SELECT 1", "UPDATEX"),
            ("WITH q AS (SELECT 1) TRUNCATE t", "TRUNCATE"),
            ("WITH q AS (SELECT 1) DROP TABLE t", "DROP"),
            ("WITH q AS (SELECT 1), r AS (GRANT SELECT ON t TO u) SELECT 1", "GRANT"),
            ("WITH q AS (SELECT 1) CREATE TABLE n (a INT)", "CREATE"),
        ] {
            assert_eq!(split_with(sql).unwrap_err(), format!("syntax error at or near \"{near}\""), "{sql}");
        }
    }

    #[test]
    fn values_anchor_reads_as_a_select() {
        assert_eq!(
            values_as_select("VALUES (1, 'a,b'), (2, (3))").as_deref(),
            Some("SELECT 1 AS column1, 'a,b' AS column2 UNION ALL SELECT 2, (3)")
        );
        assert!(values_as_select("SELECT 1").is_none());
        assert!(values_as_select("VALUES (1) x").is_none());
    }
}

/// Makes `temp` of the next rows of `filling`, `most` at most, and gives how
/// many they were. The table is held in memory, so what it takes is asked
/// for, and charged to the statement until it is dropped.
async fn fill_with(
    filling: &mut crate::core::rql::table_functions::Filling,
    most: u64,
    temp: &str,
    alias: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<u64, String> {
    /// A stored row of one short value, its version and its place. Measured.
    const ROW_BYTES: u64 = 144;
    let names: Vec<String> = filling.columns.iter().map(|(name, _, _)| crate::core::rql::ctas::quote_ident(name)).collect();
    let definitions: Vec<String> = names.iter().zip(&filling.columns).map(|(name, column)| format!("{name} {}", column.2)).collect();
    create_temporary(&format!("CREATE TABLE {} ({})", temp, definitions.join(", ")), database, tx)
        .await
        .map_err(|e| crate::core::notice::within(&format!("could not materialise '{alias}'"), &e))?;
    temps.push(temp.to_string());
    let mut room = crate::core::large_memory::Growth::in_engine();
    let (mut given, mut bytes) = (0u64, 0u64);
    let head = format!("INSERT INTO {temp} ({})", names.join(", "));
    // The first rows go by the statement (`insert_lane`).
    let mut direct = crate::core::rql::insert_lane::Later::new(None);
    while given < most {
        crate::core::cancel::go_on()?;
        let chunk = filling.next_rows(TABLE_AS_FILL_ROWS.min((most - given) as usize))?;
        if chunk.is_empty() {
            break;
        }
        given += chunk.len() as u64;
        bytes += chunk.iter().map(|row| ROW_BYTES + row.iter().map(|v| v.len() as u64).sum::<u64>()).sum::<u64>();
        room.hold(bytes)?;
        if chunk.iter().all(|row| row.len() == names.len())
            && let Some(lane) = direct.get(names.len(), database, tx).await
        {
            let value = |_: &crate::core::rql::insert_lane::Lane, row: usize, at: usize| {
                Ok::<_, String>(crate::core::rql::insert_lane::Given::Literal(chunk[row][at].as_str().into()))
            };
            if lane
                .write(chunk.len(), &value, database, 0, tx)
                .await
                .map_err(|e| crate::core::notice::within(&format!("could not fill '{alias}'"), &e))?
            {
                continue;
            }
        }
        let tuples: Vec<String> = chunk.iter().map(|row| format!("({})", row.join(", "))).collect();
        crate::core::rql::executor::run_statement(
            &format!("{head} VALUES {}", tuples.join(", ")),
            database,
            tx,
        )
        .await
        .map_err(|e| crate::core::notice::within(&format!("could not fill '{alias}'"), &e))?;
        direct.after(&head);
    }
    crate::core::cancel::temporary_holds(temp, room);
    Ok(given)
}

/// The aggregates of `parts` over the rows of `filling`, a part of them in
/// memory at a time: what is left of the statement reads the parts' own.
async fn aggregated_in_parts(
    item: &crate::core::rql::table_functions::Item,
    filling: &mut crate::core::rql::table_functions::Filling,
    parts: crate::core::rql::long_series::Parts,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<String, String> {
    let partial = temp_name("parts", &parts.query, 0);
    create_temporary(&format!("CREATE TABLE {partial} ({})", parts.definitions), database, tx)
        .await
        .map_err(|e| crate::core::notice::within(&format!("could not materialise '{}'", item.alias), &e))?;
    temps.push(partial.clone());
    loop {
        let part = temp_name("part", &parts.query, 1) + IN_ORDER;
        let given = fill_with(filling, crate::core::rql::long_series::part_rows(), &part, &item.alias, database, temps, tx).await?;
        if given > 0 {
            let query = with_relation_at(&parts.query, parts.item.start, parts.item.end, &part, &item.alias);
            crate::core::rql::executor::run_statement(&format!("INSERT INTO {partial} {query}"), database, tx).await?;
        }
        temps.retain(|t| *t != part);
        drop_temps(database, std::slice::from_ref(&part), tx).await;
        if given == 0 {
            break;
        }
    }
    Ok(format!("{} FROM {partial}", parts.whole))
}

/// Materialises every derived table — `FROM (SELECT …) alias` — into a
/// temporary table and points the statement at it.
///
/// The same treatment a CTE gets, for the same reason: the scan reads one
/// relation at a time, so a subquery standing where a relation should be has to
/// become one. Without this the FROM parser took `(SELECT` for a relation name
/// and reported `relation '(SELECT' does not exist`.
///
/// Returns `None` when the statement has no derived table.
pub async fn materialize_derived(
    sql: &str,
    database: &Arc<Database>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<Materialized>, String> {
    let mut temps: Vec<String> = Vec::new();
    match materialize_derived_inner(sql, database, &mut temps, tx).await {
        Ok(result) => Ok(result),
        Err(e) => {
            // Whatever was created before the failure is dropped here: the
            // caller is handed nothing by an `Err` and so cannot clean up.
            drop_temps(database, &temps, tx).await;
            Err(e)
        }
    }
}

/// `sql` with each join of a case-insensitive column and one compared by its
/// bytes on the keys of both, as the top level has its own
/// (`pgwire::joined_operands`): a derived table, a `WITH` item and a
/// subquery's body do not pass there.
pub(crate) fn joined_on_keys(sql: &str, database: &Arc<Database>) -> Option<String> {
    use crate::core::rql::collation;
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"join") {
        return None;
    }
    let reads_one = crate::core::rql::row_version::relations_named(sql)
        .iter()
        .any(|name| database.schema_view(name).is_some_and(|v| collation::any(&v.schema().fields)));
    if !reads_one {
        return None;
    }
    crate::pgwire::joined_operands(database, sql)
}

async fn materialize_derived_inner(
    sql: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: crate::core::mvcc::transaction::TxId,
) -> Result<Option<Materialized>, String> {
    let mut current = sql.to_string();
    let mut found_any = false;
    let own = crate::core::row::late_error::take_own(sql);

    // A correlated scalar subquery, as the `LATERAL` join it means
    // (`rql::correlated`), materialised with the other `LATERAL` items below.
    // The top level rewrites its own before it gets here, but a derived
    // table's or a CTE's body never passed there: its subquery's text reached
    // the select-list parser, which read it as an expression over the outer
    // row and answered `'t'` — or `max(ms.id)` under an aggregate — for
    // every row, without an error.
    if let Some(rewritten) = crate::core::rql::correlated::rewrite_select(&current) {
        current = rewritten?;
        found_any = true;
    }

    // The branches of a set operation, each through all of this alone.
    if let Some(rewritten) = crate::core::rql::set_branches::materialize(&current, database, temps, tx).await? {
        current = rewritten;
        found_any = true;
    }

    // A window over a join, as the window over the join's derived table
    // (`rql::window_join`). The top level rewrites its own here too, and a
    // derived table's or a CTE's body never passed there either: EF Core's
    // `ROW_NUMBER() OVER (PARTITION BY … ORDER BY …)` over joined
    // navigations inside `FROM (…) AS s WHERE s.row <= 1` failed with "could
    // not be read as an expression over this join".
    let columns_of = |name: &str| -> Option<Vec<String>> {
        let view = database.schema_view(name)?;
        Some(
            view.schema()
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                .map(|f| f.name.clone())
                .collect(),
        )
    };
    if let Some(rewritten) = crate::core::rql::window_join::rewrite_statement(&current, &columns_of) {
        current = rewritten;
        found_any = true;
    }
    // A grouped query sorted by what it does not select, as at the top level
    // (`distinct_on::rewrite_grouped_order`).
    if let Some(rewritten) = crate::core::rql::distinct_on::rewrite_grouped_order_in(&current, database) {
        current = rewritten;
        found_any = true;
    }

    // A paginator's `count(*)` over a derived table that only filters and
    // orders: the count of its FROM and WHERE, with nothing materialised
    // (`count_over_derived`). Before the computed items below: the derived
    // table's own (`unnest(…) v(id)`) become this statement's by it, and
    // were left unread ("missing FROM-clause entry for table v").
    let mut unknown_column = None;
    match crate::core::rql::count_over_derived::rewrite_known(&current, &columns_of) {
        Some(Ok(counted)) => {
            // Its WHERE was the derived table's, not folded with this one's.
            current = crate::core::rql::executor::fold_where_constants_checked(&counted)?;
            found_any = true;
        }
        Some(Err(column)) => unknown_column = Some(column),
        None => {}
    }

    // `SELECT generate_series(1, 3)`: the `FROM` form it means.
    if let Some(form) = crate::core::rql::table_functions::select_list_form(&current) {
        current = form;
        found_any = true;
    }
    // A computed `FROM` item — `(VALUES …) v(x)`, `generate_series(…) g`,
    // `unnest(…)` — becomes a temporary filled with its rows, as a constant
    // CTE body does: its arguments are constants, so nothing is run.
    for index in 0..16usize {
        let Some(mut item) = crate::core::rql::table_functions::next_item(&current) else {
            break;
        };
        found_any = true;
        // `unnest(ARRAY[(SELECT …), …])`: a subquery among the arguments is
        // run first, or its text was read as a column named `select`.
        let (start, end) = (item.start, item.end);
        if let Some(text) =
            Box::pin(crate::core::rql::executor::item_subqueries_as_values(&current[start..end], database, tx)).await?
        {
            current.replace_range(start..end, &text);
            match crate::core::rql::table_functions::next_item(&current) {
                Some(again) => item = again,
                None => break,
            }
        }
        let mut filling = match crate::core::rql::table_functions::filling(&item, database).await {
            Ok(filling) => filling,
            // A function over an earlier item's column is a `LATERAL` item,
            // with or without the word.
            Err(e) if crate::core::rql::lateral::is_outer_reference_refusal(&e) => {
                current = crate::core::rql::lateral::mark_implicit(&current, item.start);
                continue;
            }
            Err(e) => return Err(e),
        };
        if let Some(most) = crate::core::rql::long_series::most_rows(&current, &item) {
            filling.stop_after(most);
        }
        // A long series under aggregates: a part of it at a time.
        if filling.is_longer_than(crate::core::rql::long_series::part_rows()).unwrap_or(false)
            && let Some(parts) = crate::core::rql::long_series::parts(&current, &item, database).await
        {
            current = aggregated_in_parts(&item, &mut filling, parts, database, temps, tx).await?;
            continue;
        }
        let temp = temp_name(&item.alias, &current, 100 + index) + IN_ORDER;
        fill_with(&mut filling, u64::MAX, &temp, &item.alias, database, temps, tx).await?;
        current = with_relation_at(&current, item.start, item.end, &temp, &item.alias);
    }

    // Bounded: each pass replaces one derived table with a name, so the count
    // strictly decreases. The cap is a backstop against a rewrite that fails to
    // shrink rather than a real limit on how many a statement may have.
    for index in 0..16usize {
        let Some((mut start, mut end, mut inner, mut alias)) = next_derived_table(&current) else {
            break;
        };
        found_any = true;
        // `(SELECT * …) x(a, b)`: its columns by the list's names. (A count
        // of its rows reads none.)
        if !crate::core::rql::count_over_derived::counts_all_of(&current, start, end)
            && let Some(listed) = with_columns_listed(&current, start, end, &inner, &alias, database).await?
        {
            current = listed;
            let Some(again) = next_derived_table(&current) else { break };
            (start, end, inner, alias) = again;
        }
        crate::owner_probe!(crate::core::mvcc::owner::probe::Site::Derived, tx, database);

        // Built for the rows the statement can use: the keys of a relation
        // it joins that is built already, and its own WHERE over literals
        // (`derived_pushdown`).
        let inner = match crate::core::rql::derived_pushdown::narrowed(&current, start, end, &inner, &alias, temps, database, tx).await {
            Some(narrowed) => narrowed,
            None => inner,
        };
        // A column nothing reads is not worked out, nor a row past a `LIMIT`.
        let reader = with_relation_at(&current, start, end, "__rdb_item", &alias);
        let inner = crate::core::rql::unread_columns::pruned(&inner, "__rdb_item", None, &[], &reader, database).unwrap_or(inner);
        let inner = crate::core::rql::unread_columns::limited(&inner, "__rdb_item", &reader).unwrap_or(inner);
        // A copy of whole rows carries the hidden columns read by name.
        let inner = whole_rows_with_hidden(&inner, database).unwrap_or(inner);
        // And, for a search over its rows, what the search reads beside each
        // column: its lexemes and its vector. Named by the statement around
        // it: a search the derived table makes itself needs none out here.
        let inner = match crate::core::search::sql::named_companions(&current[..start], &current[end..]) {
            named if named.is_empty() => inner,
            named => crate::core::search::sql::carrying(&inner, &named, database).unwrap_or(inner),
        };
        // `SELECT count(*) FROM (…) q`: its rows are counted, not kept.
        if crate::core::rql::count_over_derived::counts_all_of(&current, start, end) {
            let (names, _) = crate::core::rql::count_over_derived::past_column_list(&current[end..]);
            let (temp, rewritten) = count_rows_of(&inner, &alias, names.len(), &current, start, database, tx)
                .await
                .map_err(|e| crate::core::rql::count_over_derived::unknown_column_error(e, unknown_column.as_deref()))?;
            temps.push(temp);
            current = rewritten;
            continue;
        }
        // (An error at a row of it may wait until those before are read.)
        let temp = if own && reads_one_by_one(&with_relation_at(&current, start, end, "__rdb_item", &alias)) {
            let item = materialize_item(&inner, &alias, &current, true, database, tx);
            Box::pin(crate::core::row::late_error::stored(&inner, item)).await?
        } else {
            materialize_query(&inner, &alias, &current, database, tx).await?
        };
        temps.push(temp.clone());
        current = with_relation_at(&current, start, end, &temp, &alias);
        let _ = index;
    }

    // `LATERAL` items last: each reads the items before it, which are
    // relations by now, and its keys join to them (`lateral`). Its body sits
    // in parentheses after `LATERAL`, where neither pass above looks.
    if let Some(rewritten) = crate::core::rql::lateral::materialize_any(&current, database, temps, tx).await? {
        current = rewritten;
        found_any = true;
    }

    // `JOIN … USING` with what was a derived table whose columns its text did
    // not tell (a `*`, a function's): it is a relation now (`join_using`).
    if found_any && let Some(rewritten) = crate::core::rql::join_using::rewrite_statement(&current, &columns_of) {
        current = rewritten.map_err(|(_, message)| message)?;
    }
    if let Some(rewritten) = joined_on_keys(&current, database) {
        found_any = true;
        match Box::pin(materialize_derived(&rewritten, database, tx)).await? {
            Some(inner) => {
                temps.extend(inner.temps);
                current = inner.rewritten;
            }
            None => current = rewritten,
        }
    }

    if !found_any {
        return Ok(None);
    }
    // A window whose keys are computed (`OVER (ORDER BY x / 3)`) over what
    // was a derived table or a function until now: its columns are known, so
    // the keys can be columns of their own (`window_join`, as above).
    if let Some(rewritten) = crate::core::rql::window_join::rewrite_statement(&current, &columns_of) {
        match Box::pin(materialize_derived(&rewritten, database, tx)).await? {
            Some(inner) => {
                temps.extend(inner.temps);
                current = inner.rewritten;
            }
            None => current = rewritten,
        }
    }
    Ok(Some(Materialized {
        rewritten: current,
        temps: std::mem::take(temps),
    }))
}

/// `sql` with what stands at `start..end` as `name alias`: a space before it,
/// where `FROM(SELECT …) x` has none.
pub(crate) fn with_relation_at(sql: &str, start: usize, end: usize, name: &str, alias: &str) -> String {
    let head = &sql[..start];
    let space = if head.ends_with(|c: char| c.is_alphanumeric() || c == '_') { " " } else { "" };
    format!("{head}{space}{name} {alias}{}", &sql[end..])
}

/// Whether the derived table at `start` ([`next_derived_table`]) is a
/// DELETE's `USING (SELECT …) x`, which the engine's own DELETE also reads
/// (`executor::execute_delete_using`).
pub(crate) fn is_a_deletes_source(sql: &str, start: usize) -> bool {
    let head = sql[..start].trim_end();
    crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "DELETE")
        && head.len().checked_sub(5).and_then(|at| head.get(at..)).is_some_and(|w| w.eq_ignore_ascii_case("USING"))
}

/// The alias `tail` begins with (`x`, `AS x`, `"x"`) and where it ends in
/// `tail`; `None` when it begins with none. A quoted alias that is a plain
/// word comes without its quotes, any other as it is written, since the
/// statement is rewritten with it ([`with_relation_at`]).
///
/// It ends where the name does, not at the next space: of `"v", t s` the
/// alias was `v",`, the rest of the statement stood behind one open quote,
/// and `t` was not joined. A view is written with a quoted alias, so
/// `FROM a_view, t` gave the view's rows alone.
fn derived_alias(tail: &str) -> Option<(String, usize)> {
    let bytes = tail.as_bytes();
    let past_space = |at: usize| at + tail[at..].len() - tail[at..].trim_start().len();
    let mut at = past_space(0);
    if crate::core::sql_scan::starts_with_keyword(&tail[at..], "AS") {
        at = past_space(at + "AS".len());
    }
    let word = |name: &str| {
        name.bytes().all(crate::core::sql_scan::is_identifier_byte) && name.bytes().next().is_some_and(|b| !b.is_ascii_digit())
    };
    if bytes.get(at) == Some(&b'"') {
        let end = crate::core::sql_scan::quoted_end(bytes, at, b'"');
        let written = &tail[at..end];
        let inner = written.get(1..written.len() - 1).filter(|inner| !inner.is_empty() && written.ends_with('"'))?;
        let bare = word(inner) && !crate::core::rql::lateral::NOT_ALIASES.iter().any(|w| w.eq_ignore_ascii_case(inner));
        return Some((if bare { inner } else { written }.to_string(), end));
    }
    let end = at + bytes[at..].iter().take_while(|b| crate::core::sql_scan::is_identifier_byte(**b) || **b == b'$').count();
    word(tail[at..end].split('$').next().unwrap_or("")).then(|| (tail[at..end].to_string(), end))
}

/// Finds the first `FROM (SELECT …) alias` or `JOIN (SELECT …) alias`.
///
/// Returns the byte range covering `(…) alias`, the subquery text, and the
/// alias. A parenthesised *expression* is not a derived table, so the group has
/// to begin with `SELECT` to qualify.
/// The next derived table in , as .
///
/// Exposed so the describe path can resolve a derived table's columns without
/// materialising it — describe must have no side effects, and the alias's
/// schema is decided by the inner query's select list alone.
pub fn next_derived_table(sql: &str) -> Option<(usize, usize, String, String)> {
    // `USING (SELECT …) x` is one in a DELETE alone: elsewhere the word opens
    // a policy's condition or a type change's expression.
    let keywords: &[&str] = if crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "DELETE") {
        &["FROM", "JOIN", "USING"]
    } else {
        &["FROM", "JOIN"]
    };
    for &keyword in keywords {
        let mut from = 0usize;
        while let Some(at) = crate::core::rql::join::find_keyword(sql, keyword, from) {
            let after_keyword = at + keyword.len();
            let rest = &sql[after_keyword..];
            let lead = rest.len() - rest.trim_start().len();
            let open = after_keyword + lead;

            if sql.as_bytes().get(open) != Some(&b'(') {
                from = after_keyword;
                continue;
            }
            let inner_start = open + 1;
            let Some(close) = matching_paren(sql, open) else {
                from = after_keyword;
                continue;
            };
            // `FROM ((SELECT …) UNION ALL (SELECT …)) u`: its branches
            // without the parentheses that group nothing, as the top level
            // reads them. It was read as a relation with no name.
            let inner = crate::core::sql_scan::plain_branch_parentheses(sql[inner_start..close].trim());
            let inner = inner.as_ref();
            if !crate::core::sql_scan::starts_with_keyword(inner, "SELECT") && !crate::core::sql_scan::starts_with_keyword(inner, "WITH") {
                from = after_keyword;
                continue;
            }

            // `) alias` or `) AS alias`. PostgreSQL requires one, and guessing
            // a name would make the rewritten statement refer to something the
            // caller never wrote.
            let (alias, alias_end) = derived_alias(&sql[close + 1..])?;

            return Some((
                open,
                close + 1 + alias_end,
                inner.to_string(),
                alias,
            ));
        }
    }
    // After a comma, where it was left one (`subquery::comma_derived_tables`).
    if !sql.contains(',') {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'('
            && crate::core::sql_scan::starts_with_keyword(sql[i + 1..].trim_start(), "SELECT")
            && crate::core::rql::subquery::after_comma_in_from_list(sql, i)
        {
            // Read as the one derived table of its own FROM.
            let (start, end, inner, alias) = next_derived_table(&format!("FROM {}", &sql[i..]))?;
            let shift = "FROM ".len();
            return Some((i + start - shift, i + end - shift, inner, alias));
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod derived_tests {
    use super::*;

    #[test]
    fn a_definition_is_read_one_by_one_through_others() {
        let read = |sql: &str| {
            let (defs, rest) = split_with(sql).unwrap().unwrap();
            read_one_by_one(&defs, 0, &rest)
        };
        assert!(read("WITH l AS (SELECT 1 / v AS q FROM t) SELECT * FROM l WHERE q > 2"));
        assert!(read("WITH l AS (SELECT 1 / v AS q FROM t), m AS (SELECT q + 1 AS r FROM l) SELECT r FROM m"));
        for whole in [
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT sum(q) FROM l",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT corr(q, q) FROM l",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT json_arrayagg(q) FROM l",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT q FROM l ORDER BY q",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT q FROM l LIMIT 2",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT DISTINCT q FROM l",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT u.id FROM u LEFT JOIN l ON l.q = u.id",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT l.q FROM l, u",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT id FROM u WHERE id NOT IN (SELECT q FROM l)",
            "WITH l AS (SELECT 1 / v AS q FROM t) SELECT q FROM l UNION ALL SELECT q FROM l",
            "WITH l AS (SELECT 1 / v AS q FROM t), m AS (SELECT q AS r FROM l) SELECT count(*) FROM m",
            "WITH l AS (SELECT 1 / v AS q FROM t), m AS (SELECT q AS r FROM l) SELECT q FROM l",
            "WITH l AS (SELECT 1 / v AS q FROM t), w AS (INSERT INTO u VALUES (1) RETURNING id) SELECT q FROM l",
        ] {
            assert!(!read(whole), "{whole}");
        }
    }

    #[test]
    fn a_nested_with_moves_to_the_statements_own() {
        let h = |sql: &str| hoist_nested_with(sql);
        assert_eq!(
            h("SELECT * FROM (WITH q AS (SELECT 1 AS a) SELECT q.a FROM q) x").as_deref(),
            Some("WITH q_1 AS (SELECT 1 AS a) SELECT * FROM (SELECT q_1.a FROM q_1) x")
        );
        // The inner `o` is not the outer one, and its body reads the outer.
        assert_eq!(
            h("WITH o AS (SELECT 5 AS v) SELECT * FROM (WITH o AS (SELECT v FROM o) SELECT v FROM o) x, o").as_deref(),
            Some("WITH o AS (SELECT 5 AS v), o_1 AS (SELECT v FROM o) SELECT * FROM (SELECT v FROM o_1) x, o")
        );
        assert_eq!(
            h("WITH a AS (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r) SELECT n FROM a").as_deref(),
            Some("WITH RECURSIVE r_1 (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r_1 WHERE n < 3), a AS (SELECT n FROM r_1) SELECT n FROM a")
        );
        for kept in [
            "SELECT a FROM t WHERE a = '(WITH q AS (SELECT 1) SELECT 1)'",
            "SELECT * FROM t, LATERAL (WITH q AS (SELECT t.a) SELECT * FROM q) x",
            "SELECT 1 FROM t WHERE EXISTS (WITH q AS (SELECT a FROM u WHERE u.a = t.a) SELECT 1 FROM q)",
            "WITH q AS (SELECT 1 AS a) SELECT a FROM q",
            // `t` would read itself under the clause's RECURSIVE.
            "WITH t AS (SELECT a FROM t) SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r) x, t",
        ] {
            assert_eq!(h(kept), None, "{kept}");
        }
    }

    #[test]
    fn a_derived_table_is_found_with_its_alias() {
        let (start, end, inner, alias) =
            next_derived_table("SELECT id FROM (SELECT id FROM t WHERE a = 1) ranked WHERE x")
                .expect("found");
        assert_eq!(inner, "SELECT id FROM t WHERE a = 1");
        assert_eq!(alias, "ranked");
        let sql = "SELECT id FROM (SELECT id FROM t WHERE a = 1) ranked WHERE x";
        assert_eq!(&sql[start..end], "(SELECT id FROM t WHERE a = 1) ranked");
    }

    #[test]
    fn the_as_spelling_is_accepted() {
        let (_, _, _, alias) = next_derived_table("SELECT * FROM (SELECT 1) AS r").expect("found");
        assert_eq!(alias, "r");
        // A name in quotes ends with them.
        for (list, name, left) in [
            ("(SELECT 1 AS a) AS \"v\", t", "v", ", t"),
            ("(SELECT 1 AS a)  as   \"v\"(b), t", "v", "(b), t"),
            ("(SELECT 1 AS a) \"v\") x", "v", ") x"),
            ("(SELECT 1 AS a) AS \"My, v\" JOIN t", "\"My, v\"", " JOIN t"),
        ] {
            let sql = format!("SELECT * FROM {list}");
            let (_, end, _, alias) = next_derived_table(&sql).expect("found");
            assert_eq!((alias.as_str(), &sql[end..]), (name, left), "{list}");
        }
    }

    /// Breaks when the alias is read up to the next space: the comma after it
    /// goes with it, and the item behind the comma is not joined.
    #[test]
    fn an_alias_ends_where_its_name_does() {
        for (written, rewritten) in [
            ("(SELECT 1 AS a) x, t s", "d x, t s"),
            ("(SELECT 1 AS a) \"x\", t s", "d x, t s"),
            ("(SELECT 1 AS a) AS \"x\",t s", "d x,t s"),
            ("(SELECT 1 AS a)\nAS  x,\nt s", "d x,\nt s"),
            ("(SELECT 1 AS a) AS\"X\" JOIN t s ON true", "d X JOIN t s ON true"),
            ("(SELECT 1 AS a) \"my view\", t s", "d \"my view\", t s"),
            ("(SELECT 1 AS a) \"a,\"\"b\" WHERE a = 1", "d \"a,\"\"b\" WHERE a = 1"),
            ("(SELECT 1 AS a) \"order\" JOIN t s ON true", "d \"order\" JOIN t s ON true"),
            ("(SELECT 1 AS a) \"1st\";", "d \"1st\";"),
            ("(SELECT 1 AS a) \"é\", t s", "d é, t s"),
            ("(SELECT 1 AS a) x$1;", "d x$1;"),
            // A column list is no part of the name.
            ("(SELECT 1 AS a) x(b), t s", "d x(b), t s"),
            ("(SELECT 1 AS a) AS \"x\"(b)", "d x(b)"),
            ("(SELECT 1 AS a) \"my x\" (b)", "d \"my x\" (b)"),
        ] {
            let sql = format!("SELECT * FROM {written}");
            let (start, end, _, alias) = next_derived_table(&sql).expect(written);
            assert_eq!(with_relation_at(&sql, start, end, "d", &alias), format!("SELECT * FROM {rewritten}"));
        }
        for none in ["(SELECT 1 AS a)", "(SELECT 1 AS a);", "(SELECT 1 AS a), t s", "(SELECT 1 AS a) \"\"", "(SELECT 1 AS a) \"x", "(SELECT 1 AS a) 1x"] {
            assert!(next_derived_table(&format!("SELECT * FROM {none}")).is_none(), "{none}");
        }
    }

    #[test]
    fn a_column_list_over_a_star_names_the_columns_it_gives() {
        let sql = "SELECT x.id FROM (SELECT * FROM t) \"x\"(p, \"I d\"), s WHERE p = 1";
        let (start, end, inner, alias) = next_derived_table(sql).expect("found");
        let (names, after) = crate::core::rql::count_over_derived::past_column_list(&sql[end..]);
        let columns = ["id", "p", "n"].map(String::from);
        let listed = columns_named(&sql[..start], &inner, &columns, &names, &alias, after);
        assert_eq!(
            listed,
            "SELECT x.id FROM (SELECT \"id\" AS p, \"p\" AS \"I d\", \"n\" FROM (SELECT * FROM t) AS __listed) AS x , s WHERE p = 1"
        );
        // Read again it is one derived table, with no list left.
        let (_, end, _, alias) = next_derived_table(&listed).expect("found");
        assert_eq!((alias.as_str(), &listed[end..]), ("x", " , s WHERE p = 1"));
    }

    #[test]
    fn a_join_against_a_derived_table_is_found() {
        let (_, _, inner, alias) =
            next_derived_table("SELECT * FROM a JOIN (SELECT id FROM b) c ON a.id = c.id")
                .expect("found");
        assert_eq!(inner, "SELECT id FROM b");
        assert_eq!(alias, "c");
    }

    #[test]
    fn a_parenthesised_expression_is_not_a_derived_table() {
        // Only a group that begins with SELECT is one; `WHERE (a OR b)` and a
        // plain relation list must be left alone.
        assert!(next_derived_table("SELECT * FROM t WHERE (a = 1 OR b = 2)").is_none());
        assert!(next_derived_table("SELECT * FROM t").is_none());
    }

    #[test]
    fn a_derived_table_without_an_alias_is_not_rewritten() {
        // PostgreSQL requires one. Inventing a name would point the rewritten
        // statement at something nobody wrote.
        assert!(next_derived_table("SELECT * FROM (SELECT 1)").is_none());
        // After USING in a DELETE alone.
        let sql = "DELETE FROM t USING(SELECT id FROM u) x WHERE t.id = x.id";
        let (start, end, inner, alias) = next_derived_table(sql).expect("found");
        assert_eq!((inner.as_str(), alias.as_str()), ("SELECT id FROM u", "x"));
        assert!(is_a_deletes_source(sql, start));
        assert_eq!(with_relation_at(sql, start, end, "d", &alias), "DELETE FROM t USING d x WHERE t.id = x.id");
        assert!(next_derived_table("CREATE POLICY p ON t USING ((SELECT f()) = id) WITH CHECK (true)").is_none());
        assert!(next_derived_table("ALTER TABLE t ALTER c TYPE int USING (SELECT 1) x").is_none());
    }
    #[test]
    fn a_parts_own_with_moves_to_the_statements() {
        let moved = |sql: &str| hoist_own_with(sql);
        assert_eq!(
            moved("WITH x AS (WITH y AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM y RETURNING a) SELECT a FROM x").as_deref(),
            Some("WITH y AS (SELECT 1 AS a), x AS (INSERT INTO t SELECT a FROM y RETURNING a) SELECT a FROM x")
        );
        // Under a fresh name where its own is used outside.
        let two = moved("WITH y AS (SELECT 2 AS a), x AS (WITH y AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM y RETURNING a) SELECT a FROM y").expect("moved");
        assert!(two.contains("y_1 AS (SELECT 1 AS a)") && two.contains("SELECT a FROM y_1 RETURNING a"), "{two}");
        assert!(two.ends_with("SELECT a FROM y"), "{two}");
        for same in [
            "SELECT 1",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "WITH x AS (INSERT INTO t VALUES (1) RETURNING a) SELECT * FROM x",
            "WITH x AS (WITH y AS (SELECT 1) SELECT * FROM y) SELECT * FROM x",
        ] {
            assert_eq!(moved(same), None, "{same}");
        }
    }

    #[test]
    fn a_quoted_name_of_a_relation_is_replaced() {
        let read = |sql: &str| replace_relation_references(sql, "My CTE", "m");
        assert_eq!(read(r#"SELECT "My CTE".a FROM "My CTE""#), "SELECT m.a FROM m");
        // A label of that name is no relation, nor is text.
        assert_eq!(read(r#"SELECT a AS "My CTE" FROM t WHERE v = '"My CTE"'"#), r#"SELECT a AS "My CTE" FROM t WHERE v = '"My CTE"'"#);
    }

    /// `"Abc"` is not `abc`, which any bare spelling is; past the fold a bare
    /// `Abc` is a stored name.
    #[test]
    fn a_name_is_told_from_one_of_another_case() {
        let sql = r#"SELECT "Abc".a, abc.a, "abc".b FROM "Abc", abc"#;
        assert_eq!(replace_relation_references(sql, "Abc", "m"), r#"SELECT m.a, abc.a, "abc".b FROM m, abc"#);
        assert_eq!(replace_relation_references(sql, "abc", "m"), r#"SELECT "Abc".a, m.a, m.b FROM "Abc", m"#);
        assert_eq!(replace_relation_references("SELECT Abc.a FROM Abc", "abc", "m"), "SELECT m.a FROM m");
        assert_eq!(replace_relation_references("SELECT Abc.a FROM Abc", "Abc", "m"), "SELECT m.a FROM m");
    }

    #[test]
    fn a_definitions_name_is_read_and_written_whole() {
        let sql = r#"WITH "My CTE"AS(SELECT 1), "a""(b" ("Id", Nn) AS NOT MATERIALIZED (SELECT 2, 3), Abc AS MATERIALIZED (SELECT 4), "select" AS (SELECT 5) SELECT 6"#;
        let (defs, rest) = split_with(sql).expect("split").expect("a WITH");
        assert_eq!(defs.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["My CTE", "a\"(b", "abc", "select"]);
        assert_eq!(
            defs.iter().map(CteDef::head).collect::<Vec<_>>(),
            [r#""My CTE""#, r#""a""(b" ("Id", nn)"#, "abc", r#""select""#]
        );
        assert_eq!((defs[1].body.as_str(), rest.as_str()), ("SELECT 2, 3", "SELECT 6"));
        assert!(split_with(r#"WITH "" AS (SELECT 1) SELECT 1"#).is_err());
    }

    /// What no part that runs reads.
    #[test]
    fn the_items_nothing_reads() {
        let unread = |sql: &str| {
            let (defs, rest) = split_with(sql).expect("split").expect("a WITH");
            unread_items(&defs, &rest)
        };
        assert_eq!(unread("WITH a AS (SELECT 1) SELECT 2"), [0]);
        assert_eq!(unread("WITH a AS (SELECT 1), b AS (SELECT * FROM a) SELECT 2"), [0, 1]);
        assert_eq!(unread("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r) SELECT 7"), [0]);
        assert_eq!(unread("WITH a AS (SELECT 1), w AS (DELETE FROM t RETURNING id) SELECT 2"), [0]);
        assert_eq!(unread("WITH a AS (SELECT 1 AS id), b AS (SELECT 2) INSERT INTO b SELECT id FROM t"), [0, 1]);
        for read in [
            "WITH a AS (SELECT 1), b AS (SELECT * FROM a) SELECT * FROM b",
            "WITH a AS (SELECT 1 AS id), w AS (DELETE FROM t USING a WHERE t.id = a.id) SELECT 2",
            "WITH a AS (SELECT 1 AS id) SELECT (SELECT max(id) FROM A)",
            "WITH a AS (SELECT 1 AS id) SELECT * FROM t, a",
            "WITH a AS (SELECT 1 AS id) TABLE a",
            "WITH a AS (SELECT 1 AS id) UPDATE t SET v = 1 FROM a WHERE t.id = a.id",
        ] {
            assert!(unread(read).is_empty(), "{read}");
        }
    }

    /// A client's items go by bare names, but where the name is not a
    /// relation's.
    #[test]
    fn a_clients_quoted_items_get_bare_names() {
        let settled = |sql: &str| settle_client_with(sql);
        assert_eq!(
            settled(r#"with "Abc" as (select 1 as a), abc as (select a from "Abc") select "Abc".a, ABC.a from "Abc", ABC"#).as_deref(),
            Some("WITH rdb_with_abc_1 AS (select 1 as a), abc AS (select a from rdb_with_abc_1) select rdb_with_abc_1.a, abc.a from rdb_with_abc_1, abc")
        );
        assert_eq!(
            settled(r#"insert into t with "a.b" ("Id") as (select 1) select "a.b"."Id" from "a.b""#).as_deref(),
            Some(r#"WITH rdb_with_ab_1 ("Id") AS (select 1) insert into t select rdb_with_ab_1."Id" from rdb_with_ab_1"#)
        );
        assert_eq!(
            settled(r#"select * from (with "Q r" as (select 1 as a) select a from "Q r") x"#).as_deref(),
            Some("WITH qr_1 AS (select 1 as a) select * from (select a from qr_1) x")
        );
        for kept in [
            r#"with "abc" as (select 1 as a) select a from "abc""#,
            r#"with "Abc" as (select 1 as a) select "Abc" from "Abc""#,
            r#"with "Abc" as (select 1 as a) select a as "Abc" from "Abc""#,
            r#"select a from t where v = 'with "Abc"'"#,
        ] {
            assert_eq!(settled(kept), None, "{kept}");
        }
    }
}

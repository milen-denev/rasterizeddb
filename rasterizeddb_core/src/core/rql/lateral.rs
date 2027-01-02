//! `LATERAL`: a `FROM` item that reads the items before it.
//!
//! `CROSS JOIN LATERAL (SELECT … WHERE o.cid = c.id ORDER BY … LIMIT 2) o`,
//! `LEFT JOIN LATERAL (…) o ON true`, `, LATERAL generate_series(1, c.n) g`
//! and `CROSS JOIN LATERAL (VALUES (c.a), (c.b)) v(x)` were all refused — the
//! subquery as "a correlated scalar subquery … is not supported", the
//! function as a relation called `LATERAL`. The top-N-per-group query is the
//! usual reason anyone writes one.
//!
//! The item is materialised, as a derived table is (`cte::materialize_derived`),
//! once per distinct value of the outer columns it reads: those values are
//! substituted into the item as typed constants, the item is run, and its rows
//! are tagged with the values as keys (`__lat_k1`, …). The statement then joins
//! the materialised relation back on the keys, which gives every outer row the
//! rows its own values produce, and none of anyone else's:
//!
//! - `CROSS JOIN LATERAL` and `, LATERAL` become an inner join on the keys;
//! - `JOIN LATERAL … ON c` and `LEFT JOIN LATERAL … ON c` keep `c`, joined to
//!   the keys by `AND`, so a `LEFT` join's outer row whose item has no rows
//!   is kept with NULLs, as PostgreSQL keeps it;
//! - `RIGHT` and `FULL JOIN LATERAL … ON c` take an item that reads nothing
//!   outside itself, joined on `c` alone: its rows are the ones kept, which
//!   no row of the other side may decide ([`refuse_outer_read`]).
//!
//! A key is the value's text, `'v' || x::text`, or `'n'` for NULL, so a NULL
//! outer value still joins back to the rows its item produced (a `count(*)`
//! over nothing is one row, not none) rather than to nothing.
//!
//! What is refused (0A000), rather than answered otherwise than PostgreSQL
//! would: a `RIGHT` or `FULL JOIN LATERAL` item that reads an item before
//! that join (PostgreSQL's own 42P10 for one of the join itself); `*` over a
//! statement that also joins by a `USING` not read before. An outer column the item names without its qualifier is
//! resolved inside the item, as an unqualified name is resolved first there;
//! one the item cannot resolve is an unknown column, where PostgreSQL would
//! have looked outward.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::asked_together::asked_together;
use crate::core::rql::join::find_keyword;
use crate::core::rql::join_on;

/// A statement whose LIMIT keeps fewer rows is asked for those, before the
/// values of its outer item are.
pub(crate) const MAX_TUPLES: usize = 100_000;

/// How a `LATERAL` item is joined to the items before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form {
    /// `, LATERAL …`
    Comma,
    /// `CROSS JOIN LATERAL …`
    Cross,
    /// `[INNER] JOIN LATERAL … ON c`
    Inner,
    /// `LEFT [OUTER] JOIN LATERAL … ON c`
    Left,
    /// `RIGHT [OUTER] JOIN LATERAL … ON c`
    Right,
    /// `FULL [OUTER] JOIN LATERAL … ON c`
    Full,
}

/// One `LATERAL` item as written.
#[derive(Debug, Clone)]
pub(crate) struct Item {
    pub form: Form,
    /// Where the join's own words begin (the `,`, or `CROSS`, `LEFT`, `JOIN`).
    pub start: usize,
    /// Just past the alias and its column list.
    pub end: usize,
    /// The item as a query: the subquery itself, or `SELECT * FROM` over the
    /// `VALUES` list or function call.
    pub body: String,
    pub alias: String,
    /// `v(x, y)`: the item's columns renamed.
    pub columns: Option<Vec<String>>,
    /// All but `Comma` and `Cross`: the condition after `ON`, and where it ends.
    pub on: Option<(String, usize)>,
    /// A function call's or `VALUES` list's arguments, as a span of `body`:
    /// text with no relation of its own, where a bare name can only be an
    /// earlier item's column ([`qualify_outer_columns`]). `None` for a
    /// subquery.
    pub args: Option<(usize, usize)>,
}

pub(super) const NOT_ALIASES: &[&str] = &[
    "ON", "JOIN", "LEFT", "RIGHT", "INNER", "OUTER", "FULL", "CROSS", "NATURAL", "USING", "WHERE", "GROUP", "HAVING",
    "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH", "FOR", "LATERAL", "AS",
];

/// Clause words that end an `ON` condition, or a `FROM` list.
const CLAUSE_ENDS: &[&str] = &[
    "JOIN", "LEFT", "RIGHT", "INNER", "FULL", "CROSS", "NATURAL", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT",
    "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH", "FOR", "RETURNING",
];

pub(super) fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// The identifier at `at` (bare or `"quoted"`) and where it ends.
fn identifier_at(sql: &str, at: usize) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    match bytes.get(at)? {
        b'"' => {
            let end = crate::core::sql_scan::quoted_end(bytes, at, b'"');
            Some((sql[at + 1..end.saturating_sub(1)].to_string(), end))
        }
        b if b.is_ascii_alphabetic() || *b == b'_' => {
            let mut end = at;
            while end < bytes.len() && (is_word(bytes[end]) || bytes[end] == b'.') {
                end += 1;
            }
            Some((sql[at..end].to_string(), end))
        }
        _ => None,
    }
}

/// Whether `word` (ASCII) is spelled at byte `at`, in any case. A
/// multibyte character there is not it, rather than a cut through it.
pub(super) fn word_at(sql: &str, at: usize, word: &str) -> bool {
    sql.get(at..at + word.len()).is_some_and(|t| t.eq_ignore_ascii_case(word))
}

fn skip_ws(sql: &str, at: usize) -> usize {
    at + sql[at..].len() - sql[at..].trim_start().len()
}

fn matching_paren(sql: &str, open: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut depth = 0usize;
    let mut i = open;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                continue;
            }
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

/// The word ending just before `at`, and where it starts.
fn word_before(sql: &str, at: usize) -> Option<(String, usize)> {
    let head = sql[..at].trim_end();
    let bytes = head.as_bytes();
    let mut start = bytes.len();
    while start > 0 && is_word(bytes[start - 1]) {
        start -= 1;
    }
    (start < bytes.len()).then(|| (head[start..].to_ascii_uppercase(), start))
}

/// Where a top-level clause word or `,` first appears in `sql` at or after
/// `from`, else its end.
fn clause_end(sql: &str, from: usize) -> usize {
    let mut end = sql.len();
    for word in CLAUSE_ENDS {
        if let Some(at) = find_keyword(sql, word, from) {
            end = end.min(at);
        }
    }
    let bytes = sql.as_bytes();
    let mut depth = 0usize;
    let mut i = from;
    while i < end {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                continue;
            }
            b'(' => depth += 1,
            b')' if depth == 0 => return i,
            b')' => depth -= 1,
            b',' | b';' if depth == 0 => return i,
            _ => {}
        }
        i += 1;
    }
    end
}

/// `sql` with `LATERAL` written before the `FROM` item at `start`: a
/// function in `FROM` may read the items before it without the word, as
/// PostgreSQL's may (there it is "a noise word"); the table-function pass
/// hands such an item here this way.
pub(crate) fn mark_implicit(sql: &str, start: usize) -> String {
    format!("{}LATERAL {}", &sql[..start], &sql[start..])
}

/// `sql` with each leading `FROM` function item that reads an earlier
/// item's column marked `LATERAL` ([`mark_implicit`]), for a describe, which
/// materialises nothing; `None` when there is none.
pub(crate) fn with_implicit_marked(sql: &str) -> Option<String> {
    let mut text: Option<String> = None;
    for _ in 0..16usize {
        let current = text.as_deref().unwrap_or(sql);
        let Some(item) = crate::core::rql::table_functions::next_item(current) else { break };
        match crate::core::rql::table_functions::columns_of(&item) {
            Err(e) if is_outer_reference_refusal(&e) => text = Some(mark_implicit(current, item.start)),
            _ => break,
        }
    }
    text
}

/// Whether a table function's refusal is for reading another relation's
/// column, which [`mark_implicit`] makes a `LATERAL` item of.
pub(crate) fn is_outer_reference_refusal(message: &str) -> bool {
    message.contains("a LATERAL reference")
}

/// The first top-level `LATERAL` item of `sql`, `None` when it has none.
pub(crate) fn next_item(sql: &str) -> Option<Result<Item, String>> {
    let at = find_keyword(sql, "LATERAL", 0)?;
    Some(parse_item(sql, at))
}

fn parse_item(sql: &str, at: usize) -> Result<Item, String> {
    let unsupported = |what: &str| Err(format!("{what} is not supported yet"));
    // What joins it: `,`, or the words of a JOIN.
    let before = sql[..at].trim_end();
    let mut first = false;
    let (form, start) = if before.ends_with(',') {
        (Form::Comma, before.len() - 1)
    } else if word_before(sql, at).is_some_and(|(w, _)| w == "FROM") {
        // Nothing before it to read. Written so, or marked so (`FROM
        // unnest(r)`, whose argument is no constant): what it names is no
        // relation's (below).
        first = true;
        (Form::Comma, at)
    } else {
        match word_before(sql, at) {
            Some((w, join_at)) if w == "JOIN" => match word_before(sql, join_at) {
                Some((w, s)) if w == "CROSS" => (Form::Cross, s),
                Some((w, s)) if w == "LEFT" => (Form::Left, s),
                Some((w, s)) if w == "RIGHT" => (Form::Right, s),
                Some((w, s)) if w == "FULL" => (Form::Full, s),
                Some((w, s)) if w == "OUTER" => match word_before(sql, s) {
                    Some((w, s)) if w == "LEFT" => (Form::Left, s),
                    Some((w, s)) if w == "RIGHT" => (Form::Right, s),
                    Some((w, s)) if w == "FULL" => (Form::Full, s),
                    _ => return unsupported("this LATERAL join"),
                },
                Some((w, s)) if w == "INNER" => (Form::Inner, s),
                _ => (Form::Inner, join_at),
            },
            _ => return unsupported("LATERAL outside a FROM list"),
        }
    };

    // The item: `( SELECT … )`, `( VALUES … )` or `name(args)`.
    let mut i = skip_ws(sql, at + "LATERAL".len());
    // The arguments' span within `body_text`.
    let mut args_span: Option<(usize, usize)> = None;
    let (body_text, kind) = if sql.as_bytes().get(i) == Some(&b'(') {
        let close = matching_paren(sql, i).ok_or("LATERAL: unbalanced parentheses")?;
        let inner = sql[i + 1..close].trim().to_string();
        i = close + 1;
        let head = inner.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
        match head.as_str() {
            "SELECT" | "WITH" => (inner, 's'),
            "VALUES" => {
                args_span = Some((0, inner.len()));
                (inner, 'v')
            }
            _ => return unsupported("this LATERAL item"),
        }
    } else {
        let (name, after) = identifier_at(sql, i).ok_or("LATERAL needs a subquery or a function call")?;
        let open = skip_ws(sql, after);
        if sql.as_bytes().get(open) != Some(&b'(') {
            return Err(format!("LATERAL {name}: a table is not a LATERAL item; write it without LATERAL"));
        }
        let close = matching_paren(sql, open).ok_or("LATERAL: unbalanced parentheses")?;
        let mut call_end = close + 1;
        // `WITH ORDINALITY` belongs to the call, not to the alias.
        let w = skip_ws(sql, call_end);
        if find_keyword(&sql[..sql.len()], "WITH", w) == Some(w) {
            let o = skip_ws(sql, w + 4);
            if sql.get(o..o + 10).is_some_and(|t| t.eq_ignore_ascii_case("ORDINALITY")) {
                call_end = o + 10;
            }
        }
        let call = sql[i..call_end].to_string();
        args_span = Some((open + 1 - i, close - i));
        i = call_end;
        (call, 'f')
    };

    // `[AS] alias [(columns)]`.
    let mut j = skip_ws(sql, i);
    if word_at(sql, j, "AS") && sql.as_bytes().get(j + 2).is_some_and(|b| !is_word(*b)) {
        j = skip_ws(sql, j + 2);
    }
    let (alias, mut end) = match identifier_at(sql, j) {
        Some((name, e)) if !NOT_ALIASES.iter().any(|w| w.eq_ignore_ascii_case(&name)) => (name, e),
        _ if kind == 'f' => {
            // A function's alias defaults to its name.
            let name = body_text.split('(').next().unwrap_or("").trim().to_string();
            (name, i)
        }
        _ => return Err("subquery in FROM must have an alias".to_string()),
    };
    let mut columns: Option<Vec<String>> = None;
    let k = skip_ws(sql, end);
    if end > i && sql.as_bytes().get(k) == Some(&b'(') {
        let close = matching_paren(sql, k).ok_or("LATERAL: unbalanced parentheses")?;
        columns = Some(sql[k + 1..close].split(',').map(|c| c.trim().trim_matches('"').to_string()).collect());
        end = close + 1;
    }

    // `ON c` for the joins that take one.
    let on = match form {
        Form::Inner | Form::Left | Form::Right | Form::Full => {
            let o = skip_ws(sql, end);
            if !word_at(sql, o, "ON") {
                return Err("JOIN LATERAL needs an ON condition".to_string());
            }
            let from = o + 2;
            let stop = clause_end(sql, from);
            Some((sql[from..stop].trim().to_string(), stop))
        }
        _ => None,
    };

    let alias_list = columns.as_ref().map(|c| format!("({})", c.join(", "))).unwrap_or_default();
    let (body, prefix) = match kind {
        's' => (body_text, 0),
        'v' => (format!("SELECT * FROM ({body_text}) AS {alias}{alias_list}"), "SELECT * FROM (".len()),
        _ => (format!("SELECT * FROM {body_text} AS {alias}{alias_list}"), "SELECT * FROM ".len()),
    };
    let args = args_span.map(|(a, b)| (a + prefix, b + prefix));
    if first {
        // PostgreSQL's answer for the name no relation has.
        let arguments = args.map(|(a, b)| &body[a..b]).unwrap_or_default();
        return Err(match (bare_names(arguments).into_iter().next(), qualified_references(arguments).into_iter().next()) {
            (Some((name, _)), _) => format!("column \"{name}\" does not exist"),
            (None, Some((qualifier, _))) => format!("missing FROM-clause entry for table \"{qualifier}\""),
            (None, None) => "LATERAL as the first FROM item is not supported yet".to_string(),
        });
    }
    // The renaming is in the body's own text for the computed forms.
    let columns = if kind == 's' { columns } else { None };
    Ok(Item { form, start, end, body, alias, columns, on, args })
}

/// The names in `args` (a function's arguments, a `VALUES` list) that can
/// only be columns: bare words outside quotes, not qualified (`x.c`) or a
/// qualifier, not a call (`f(`), not a cast's or a typed literal's type
/// (`::int`, `AS int`, `DATE '…'`), not a keyword. Each with its offset.
pub(crate) fn bare_names(args: &str) -> Vec<(String, usize)> {
    const KEYWORDS: &[&str] = &[
        "AND", "OR", "NOT", "NULL", "TRUE", "FALSE", "IS", "IN", "AS", "CASE", "WHEN", "THEN", "ELSE", "END", "ARRAY",
        "CAST", "DISTINCT", "BETWEEN", "LIKE", "ILIKE", "SIMILAR", "ESCAPE", "ANY", "ALL", "SOME", "VALUES", "WITH",
        "ORDINALITY", "INTERVAL", "COLLATE", "AT", "ZONE", "UNKNOWN", "FROM", "FOR", "SYMMETRIC", "ISNULL", "NOTNULL",
        "LOCAL", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "CURRENT_USER",
        "SESSION_USER", "USER", "DEFAULT", "OVERLAPS", "EXISTS", "ROW",
    ];
    let bytes = args.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    // Inside a cast's type: after `::`, or `AS` within `CAST(`.
    let mut in_type = false;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                in_type = false;
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                in_type = true;
                i += 2;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                let word = &args[start..i];
                let after = skip_ws(args, i);
                let qualified = (start > 0 && bytes[start - 1] == b'.') || bytes.get(i) == Some(&b'.');
                let called = bytes.get(after) == Some(&b'(');
                let typed_literal = bytes.get(after) == Some(&b'\'');
                let preceded_by_digit = start > 0 && bytes[start - 1].is_ascii_digit();
                if word.eq_ignore_ascii_case("AS") {
                    in_type = true;
                } else if !(in_type
                    || qualified
                    || called
                    || typed_literal
                    || preceded_by_digit
                    || KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(word)))
                {
                    out.push((word.to_string(), start));
                }
            }
            b if b.is_ascii_whitespace() || b == b'[' || b == b']' || b.is_ascii_digit() => i += 1,
            b'(' if in_type => {
                // A type modifier: `numeric(10, 2)`.
                i = matching_paren(args, i).map_or(bytes.len(), |c| c + 1);
            }
            _ => {
                in_type = false;
                i += 1;
            }
        }
    }
    out
}

/// `item` with each bare name in its arguments ([`Item::args`]) that is a
/// column of exactly one earlier `FROM` item written `alias.name`, as
/// PostgreSQL resolves it: a function's arguments and a `VALUES` list have no
/// relation of their own, so the name can only be one of those. A name two
/// earlier items have is ambiguous, as there. `item` as it was when it has no
/// arguments, or reads nothing bare.
pub(crate) async fn qualify_outer_columns(sql: &str, item: &Item, database: &Arc<Database>) -> Result<Item, String> {
    let Some((a, b)) = item.args else { return Ok(item.clone()) };
    let names = bare_names(&item.body[a..b]);
    if names.is_empty() {
        return Ok(item.clone());
    }
    let mut outer_columns: Vec<(String, Vec<String>)> = Vec::new();
    for (alias, relation) in items_before(sql, item.start) {
        let probe = format!("SELECT * FROM {relation} {alias}");
        if let Ok(Some((fields, _))) = Box::pin(crate::pgwire::describe_query(database, &probe)).await {
            outer_columns.push((alias, fields.into_iter().map(|(name, _)| name).collect()));
        }
    }
    let mut body = item.body.clone();
    let mut shift = 0usize;
    for (name, offset) in names {
        let owners: Vec<&String> = outer_columns
            .iter()
            .filter(|(_, columns)| columns.iter().any(|c| c.eq_ignore_ascii_case(&name)))
            .map(|(alias, _)| alias)
            .collect();
        match owners.as_slice() {
            [] => {}
            [alias] => {
                let at = a + offset + shift;
                let qualifier = format!("{alias}.");
                body.insert_str(at, &qualifier);
                shift += qualifier.len();
            }
            _ => return Err(format!("column reference \"{name}\" is ambiguous")),
        }
    }
    let args = Some((a, b + shift));
    Ok(Item { body, args, ..item.clone() })
}

/// The `FROM` items before `upto`: each alias (or bare relation name) and the
/// relation text it names.
pub(crate) fn items_before(sql: &str, upto: usize) -> Vec<(String, String)> {
    items_spanned(sql, upto).into_iter().map(|(alias, relation, _)| (alias, relation)).collect()
}

/// [`items_before`], each with the bytes its relation and alias take.
fn items_spanned(sql: &str, upto: usize) -> Vec<(String, String, std::ops::Range<usize>)> {
    let Some(from) = find_keyword(&sql[..upto], "FROM", 0) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut i = from + "FROM".len();
    let bytes = sql.as_bytes();
    loop {
        i = skip_ws(sql, i);
        if i >= upto {
            break;
        }
        // The relation: a name, or a parenthesised derived table.
        let (relation, after) = if bytes[i] == b'(' {
            let Some(close) = matching_paren(sql, i) else { break };
            (sql[i..close + 1].to_string(), close + 1)
        } else if let Some((name, after)) = identifier_at(sql, i) {
            if name.eq_ignore_ascii_case("LATERAL") {
                break;
            }
            (name, after)
        } else {
            break;
        };
        let mut j = skip_ws(sql, after);
        if word_at(sql, j, "AS") && bytes.get(j + 2).is_some_and(|b| !is_word(*b)) {
            j = skip_ws(sql, j + 2);
        }
        let mut written = after;
        let alias = match identifier_at(sql, j) {
            Some((a, e)) if !NOT_ALIASES.iter().any(|w| w.eq_ignore_ascii_case(&a)) && !a.contains('.') => {
                (j, written) = (e, e);
                a
            }
            _ => relation.rsplit('.').next().unwrap_or(&relation).to_string(),
        };
        out.push((alias, relation, i..written));
        // Past an `ON`/`USING` condition to the next item: a `,` or a JOIN.
        let mut k = j;
        let next = loop {
            k = skip_ws(sql, k);
            if k >= upto {
                break None;
            }
            if bytes[k] == b',' {
                break Some(k + 1);
            }
            if let Some(join) = find_keyword(&sql[..upto], "JOIN", k) {
                // Only a JOIN reached before the next `,` at this level.
                let comma = sql[k..join].find(',').filter(|c| {
                    let segment = &sql[k..k + c];
                    segment.matches('(').count() == segment.matches(')').count()
                });
                break Some(match comma {
                    Some(c) => k + c + 1,
                    None => join + "JOIN".len(),
                });
            }
            break None;
        };
        match next {
            Some(n) => i = n,
            None => break,
        }
    }
    out
}

/// The qualified references `X.col` in `body` (outside quotes, not a call,
/// not `X.*`), in order of first appearance, each once. Two spellings of a
/// column that differ in case are both listed: after
/// [`unquote_plain_qualified`] they may be two columns (`o.val`, `o.Val`),
/// which is for [`outer_references`] to refuse, not for this to merge.
pub(super) fn qualified_references(body: &str) -> Vec<(String, String)> {
    let bytes = body.as_bytes();
    let mut out: Vec<(String, String)> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') if q == b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
            }
            b if (b.is_ascii_alphabetic() || b == b'_') && (i == 0 || !(is_word(bytes[i - 1]) || bytes[i - 1] == b'.')) => {
                let start = i;
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                if bytes.get(i) == Some(&b'.') && bytes.get(i + 1).is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') {
                    let qualifier = &body[start..i];
                    let c0 = i + 1;
                    let mut c1 = c0;
                    while c1 < bytes.len() && is_word(bytes[c1]) {
                        c1 += 1;
                    }
                    let called = body[c1..].trim_start().starts_with('(');
                    let column = &body[c0..c1];
                    if !called
                        && !out.iter().any(|(q, c)| q.eq_ignore_ascii_case(qualifier) && c == column)
                    {
                        out.push((qualifier.to_string(), column.to_string()));
                    }
                    i = c1;
                }
            }
            _ => i += 1,
        }
    }
    out
}

/// An item reading two outer relations an INNER JOIN before it keys
/// together (`FROM v d JOIN p d0 ON d.pid = d0.id`, a subquery reading
/// `d0.id` and `d.id`): each reference to one side's key column is the
/// other side's, as every joined row has them equal, so the item reads one
/// relation (EF Core's correlated subqueries over a join). Only keys that
/// compare by their bytes (no text: a case-insensitive key's two sides may
/// differ in case), of one type on both sides, from an `ON` term conjoined
/// at its top level (not under `OR` or `NOT`) of an INNER JOIN (never a
/// LEFT/RIGHT/FULL one, whose NULL-extended rows break the equality), and
/// only when every reference to the dropped relation is such a key;
/// otherwise the item is left as it was (and refused).
pub(crate) fn fold_inner_join_keys(sql: &str, item: Item, database: &Arc<Database>) -> Item {
    let outer = items_before(sql, item.start);
    let inner: Vec<String> = match find_keyword(&item.body, "FROM", 0) {
        Some(_) => items_before(&item.body, clause_end_of_from(&item.body)).into_iter().map(|(a, _)| a).collect(),
        None => Vec::new(),
    };
    let refs: Vec<(String, String)> = qualified_references(&item.body)
        .into_iter()
        .filter(|(q, _)| !inner.iter().any(|a| a.eq_ignore_ascii_case(q)))
        .filter(|(q, _)| outer.iter().any(|(a, _)| a.eq_ignore_ascii_case(q)))
        .collect();
    let mut aliases: Vec<String> = Vec::new();
    for (q, _) in &refs {
        if !aliases.iter().any(|a| a.eq_ignore_ascii_case(q)) {
            aliases.push(q.clone());
        }
    }
    if aliases.len() != 2 {
        return item;
    }
    let equalities = inner_join_equalities(&sql[..item.start]);
    let relation_of = |alias: &str| outer.iter().find(|(a, _)| a.eq_ignore_ascii_case(alias)).map(|(_, r)| r.clone());
    // The column's type, when it compares by its bytes (no text).
    let byte_type = |alias: &str, column: &str| -> Option<crate::core::db_type::DbType> {
        let name = crate::core::sql_scan::bare_name(&relation_of(alias)?);
        let view = database.schema_view(&name)?;
        view.schema()
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))
            .filter(|f| !matches!(f.db_type, crate::core::db_type::DbType::STRING | crate::core::db_type::DbType::BPCHAR(_)))
            .map(|f| f.literal_type())
    };
    // Keep one alias; every reference to the other must map through a key.
    for (keep, drop) in [(0usize, 1usize), (1, 0)] {
        let (keep, drop) = (&aliases[keep], &aliases[drop]);
        let mut mapping: Vec<(String, String)> = Vec::new();
        let mut ok = true;
        for (q, column) in refs.iter().filter(|(q, _)| q.eq_ignore_ascii_case(drop)) {
            let partner = equalities.iter().find_map(|((la, lc), (ra, rc))| {
                if la.eq_ignore_ascii_case(drop) && lc.eq_ignore_ascii_case(column) && ra.eq_ignore_ascii_case(keep) {
                    Some(rc.clone())
                } else if ra.eq_ignore_ascii_case(drop) && rc.eq_ignore_ascii_case(column) && la.eq_ignore_ascii_case(keep) {
                    Some(lc.clone())
                } else {
                    None
                }
            });
            match partner {
                // Both sides one type: an `int = bigint` key would read
                // the other type in the subquery.
                Some(p) if byte_type(q, column).is_some() && byte_type(q, column) == byte_type(keep, &p) => {
                    mapping.push((column.clone(), p))
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if ok && !mapping.is_empty() {
            let mut item = item.clone();
            item.body = replace_qualified(&item.body, drop, keep, &mapping);
            return item;
        }
    }
    item
}

/// The `a.x = b.y` terms of the `ON` conditions of the INNER JOINs in
/// `from_text` (a statement up to an item), each side as (alias, column).
fn inner_join_equalities(from_text: &str) -> Vec<((String, String), (String, String))> {
    let upper = from_text.to_ascii_uppercase();
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(join) = find_keyword(&upper, "JOIN", at) {
        at = join + 4;
        let before = upper[..join].trim_end();
        if ["LEFT", "RIGHT", "FULL", "CROSS", "OUTER", "NATURAL"].iter().any(|k| before.ends_with(k)) {
            continue;
        }
        let Some(on) = find_keyword(&upper, "ON", at) else { continue };
        let end = ["JOIN", "WHERE", "GROUP", "ORDER", "LIMIT", "HAVING", "INNER", "LEFT", "RIGHT", "FULL", "CROSS"]
            .iter()
            .filter_map(|k| find_keyword(&upper, k, on + 2))
            .min()
            .unwrap_or(from_text.len());
        let cond = &from_text[on + 2..end];
        // One beside an `OR` is not true of every row the join makes.
        for piece in crate::core::rql::join::split_conjuncts(cond) {
            let piece = piece.trim().trim_start_matches('(').trim_end_matches(')').trim();
            let Some((l, r)) = piece.split_once('=') else { continue };
            if l.ends_with(['<', '>', '!']) || r.starts_with('=') {
                continue;
            }
            let side = |t: &str| -> Option<(String, String)> {
                let t = t.trim();
                let (a, c) = t.split_once('.')?;
                let clean = |x: &str| x.trim().trim_matches('"').to_string();
                (!a.is_empty() && !c.contains('.') && !c.contains(' ')).then(|| (clean(a), clean(c)))
            };
            if let (Some(l), Some(r)) = (side(l), side(r)) {
                out.push((l, r));
            }
        }
    }
    out
}

/// `body` with each `drop.column` (outside quotes, as a whole reference)
/// written `keep.partner`.
fn replace_qualified(body: &str, drop: &str, keep: &str, mapping: &[(String, String)]) -> String {
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len());
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).filter(|_| bytes[i] == b'\'') {
            i = end.max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(is_word(bytes[i - 1]) || bytes[i - 1] == b'.');
        // By bytes: `i` may sit inside a multibyte character (a dotted
        // name's `․`); a match starts on an ASCII byte of `drop`.
        if boundary
            && bytes.len() - i > drop.len()
            && bytes[i..i + drop.len()].eq_ignore_ascii_case(drop.as_bytes())
            && bytes.get(i + drop.len()) == Some(&b'.')
        {
            let col_start = i + drop.len() + 1;
            let mut col_end = col_start;
            while col_end < bytes.len() && is_word(bytes[col_end]) {
                col_end += 1;
            }
            let column = &body[col_start..col_end];
            if let Some((_, partner)) = mapping.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)) {
                out.push_str(&body[copied..i]);
                out.push_str(&format!("{keep}.{partner}"));
                copied = col_end;
                i = col_end;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(&body[copied..]);
    out
}

/// The outer item the body reads, and the columns it reads of it: `None`
/// when it reads none. Refused when it reads two: the callers that ask this
/// answer an item over one; [`materialize`] asks [`every_outer_reference`]
/// and runs an item over several itself.
pub(crate) fn outer_references(sql: &str, item: &Item) -> Result<Option<(String, String, Vec<String>)>, String> {
    let mut every = every_outer_reference(sql, item)?;
    if let [first, second, ..] = every.as_slice() {
        return Err(format!(
            "a LATERAL item reading two of the items before it ({} and {}) is not supported yet",
            first.0, second.0
        ));
    }
    Ok(every.pop())
}

/// Each outer item the body reads (its alias and relation) with the columns
/// it reads of it, in the order the body first names them. Empty when it
/// reads none.
pub(crate) fn every_outer_reference(sql: &str, item: &Item) -> Result<Vec<(String, String, Vec<String>)>, String> {
    let outer = items_before(sql, item.start);
    // The body's own items shadow an outer alias, as names resolve inside it
    // first.
    let inner: Vec<String> = match find_keyword(&item.body, "FROM", 0) {
        Some(_) => items_before(&item.body, clause_end_of_from(&item.body)).into_iter().map(|(a, _)| a).collect(),
        None => Vec::new(),
    };
    // Two items whose names differ only in case (`"Blog"` beside `blog`) are
    // two relations, and a qualifier is matched to its item without regard to
    // case: a reference to one would read the other.
    let names: Vec<&String> = outer.iter().map(|(a, _)| a).chain(inner.iter()).collect();
    for (n, a) in names.iter().enumerate() {
        if let Some(b) = names[n + 1..].iter().find(|b| b.eq_ignore_ascii_case(a) && b != &a) {
            return Err(format!(
                "a LATERAL item beside {a} and {b}, two FROM items whose names differ only in case, is not supported yet"
            ));
        }
    }
    let mut found: Vec<(String, String, Vec<String>)> = Vec::new();
    // An outer alias the body names as a bare word may be bound again in a
    // nested subquery (`(SELECT … FROM u c WHERE c.n …)`), where `c.n` is
    // that subquery's own column: substituting the outer value there would
    // answer another query. Refused rather than guessed.
    //
    // The outer relation read again under another alias binds nothing:
    // `FROM u7 x WHERE x.g = u7.g` hides no `u7`, and `u7.g` there is the
    // outer row's, as PostgreSQL reads it. It was refused with the rest.
    let rebinds = |alias: &str| binds_name(&item.body, alias);
    for (qualifier, column) in qualified_references(&item.body) {
        if inner.iter().any(|a| a.eq_ignore_ascii_case(&qualifier)) {
            continue;
        }
        let Some((alias, relation)) = outer.iter().find(|(a, _)| a.eq_ignore_ascii_case(&qualifier)) else {
            continue;
        };
        if rebinds(alias) {
            return Err(format!(
                "a LATERAL item that names its outer alias {alias} inside itself is not supported yet; give the \
                 inner relation another alias"
            ));
        }
        match found.iter_mut().find(|(a, _, _)| a.eq_ignore_ascii_case(alias)) {
            None => found.push((alias.clone(), relation.clone(), vec![column])),
            Some((_, _, columns)) => {
                // Two columns that differ only in case (`d."Date"` beside
                // `d.date`) are two columns, and everything from here on
                // tells an outer column from another without regard to case:
                // one's value would be substituted for the other's.
                if let Some(other) = columns.iter().find(|c| c.eq_ignore_ascii_case(&column) && **c != column) {
                    return Err(format!(
                        "a LATERAL item reading {alias}.{other} and {alias}.{column}, two columns that differ only \
                         in case, is not supported yet"
                    ));
                }
                if !columns.iter().any(|c| c.eq_ignore_ascii_case(&column)) {
                    columns.push(column);
                }
            }
        }
    }
    Ok(found)
}

/// Refuses the item of a `RIGHT` or `FULL JOIN` that reads an item before it:
/// PostgreSQL's 42P10 for one of the join itself. An item before that join
/// (`FROM b, a RIGHT JOIN LATERAL (… b.x …)`) may be read there, and is not
/// supported here.
fn refuse_outer_read(sql: &str, item: &Item) -> Result<(), String> {
    if !matches!(item.form, Form::Right | Form::Full) {
        return Ok(());
    }
    let every = every_outer_reference(sql, item)?;
    if every.is_empty() {
        return Ok(());
    }
    // The items of the join itself: those after the list's last comma.
    let from = find_keyword(&sql[..item.start], "FROM", 0).map_or(0, |at| at + "FROM".len());
    let own = match crate::core::sql_scan::split_top_level(&sql[from..item.start], b',').as_slice() {
        [_, .., last] => items_before(sql, last.as_ptr() as usize - sql.as_ptr() as usize).len(),
        _ => 0,
    };
    let outer = items_before(sql, item.start);
    match every.iter().find(|(alias, ..)| outer.iter().skip(own).any(|(a, _)| a == alias)) {
        Some((alias, ..)) => Err(format!(
            "invalid reference to FROM-clause entry for table \"{alias}\" (DETAIL: The combining JOIN type must be INNER or \
             LEFT for a LATERAL reference.)"
        )),
        None => Err(format!(
            "a LATERAL item of a RIGHT or FULL JOIN that reads {}, an item before that join, is not supported yet",
            every[0].0
        )),
    }
}

/// Whether `body` may bind `name` as a relation's name or alias somewhere in
/// itself: any bare use of the word but one, a relation in a `FROM` or a
/// `JOIN` that is given another alias (`FROM name x`, `FROM a, ONLY name AS x`),
/// which leaves `name` unbound there. Anything it cannot place counts as a
/// binding.
pub(super) fn binds_name(body: &str, name: &str) -> bool {
    // What may follow a relation that is no alias for it.
    const AFTER_A_RELATION: &[&str] = &[
        "WHERE", "ON", "JOIN", "LEFT", "RIGHT", "INNER", "CROSS", "FULL", "NATURAL", "GROUP", "ORDER", "LIMIT",
        "OFFSET", "UNION", "INTERSECT", "EXCEPT", "HAVING", "WINDOW", "FETCH", "FOR", "USING", "TABLESAMPLE",
        "LATERAL", "RETURNING", "SET",
    ];
    let bytes = body.as_bytes();
    // The word starting at or after `at`, past whitespace: itself and its end.
    let word_at = |mut at: usize| -> Option<(&str, usize)> {
        while bytes.get(at).is_some_and(|b| b.is_ascii_whitespace()) {
            at += 1;
        }
        let start = at;
        if !bytes.get(at).is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') {
            return None;
        }
        while at < bytes.len() && is_word(bytes[at]) {
            at += 1;
        }
        Some((&body[start..at], at))
    };
    let mut previous: Option<&str> = None;
    // Whether a comma parts relations, at each depth.
    let mut lists = vec![false];
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                previous = None;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                let word = &body[start..i];
                let qualified = (start > 0 && bytes[start - 1] == b'.') || bytes.get(i) == Some(&b'.');
                let after = |w: &str| previous.is_some_and(|p| p.eq_ignore_ascii_case(w));
                if let Some(list) = lists.last_mut() {
                    if word.eq_ignore_ascii_case("FROM") {
                        *list = !after("DISTINCT");
                    } else if CLAUSE_ENDS[7..].iter().any(|w| word.eq_ignore_ascii_case(w)) {
                        *list = false;
                    }
                    if word.eq_ignore_ascii_case("ONLY") && *list {
                        previous = Some("FROM");
                        continue;
                    }
                }
                if !qualified && word.eq_ignore_ascii_case(name) {
                    let a_relation = after("FROM") || after("JOIN");
                    let own_alias = match word_at(i) {
                        Some((w, end)) if w.eq_ignore_ascii_case("AS") => word_at(end).map(|(alias, _)| alias),
                        Some((w, _)) if !AFTER_A_RELATION.iter().any(|k| w.eq_ignore_ascii_case(k)) => Some(w),
                        _ => None,
                    };
                    if !(a_relation && own_alias.is_some_and(|alias| !alias.eq_ignore_ascii_case(name))) {
                        return true;
                    }
                }
                previous = Some(word);
            }
            b if b.is_ascii_whitespace() => i += 1,
            b => {
                match b {
                    b'(' => lists.push(false),
                    b')' if lists.len() > 1 => drop(lists.pop()),
                    _ => {}
                }
                previous = (b == b',' && lists.last() == Some(&true)).then_some("FROM");
                i += 1;
            }
        }
    }
    false
}

/// Where the body's top-level `FROM` list ends.
pub(crate) fn clause_end_of_from(body: &str) -> usize {
    let mut end = body.len();
    for word in ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH"] {
        if let Some(at) = find_keyword(body, word, 0) {
            end = end.min(at);
        }
    }
    end
}

/// `sql` with every quoted part of a qualified reference (`"d"."id"`,
/// `"d".id`, `d."id"`) unquoted where quoting changes nothing: a plain
/// lower-case identifier, which PostgreSQL reads the same either way. A part
/// that needs its quotes (a space, a dot, `""`) keeps them, and so does a
/// lone quoted name (`AS "d"`, a quoted column); string literals are copied
/// as they are.
///
/// A part in mixed case (`d."Id"`, `"Blog"."Id"`: what EF Core writes for a
/// PascalCase property or table) is unquoted too. PostgreSQL would fold a
/// bare `Id`, but this text is past the fold (`sql_scan::fold_core_statement`
/// runs on the client's statement, before any rewrite) and nothing folds it
/// again, so `d.Id` names the column `Id` as `d."Id"` did: a name resolves by
/// its exact spelling first. Left quoted, the reference was invisible to
/// every scan here: a subquery correlated on it was run as an uncorrelated
/// one, and failed with "missing FROM-clause entry for table d". A reserved
/// word keeps its quotes (`d."Order"`): bare, the clause scans would read it
/// as the keyword. Names that then differ only in case are told apart
/// nowhere below, so `outer_references` refuses them.
pub(crate) fn unquote_plain_qualified(sql: &str) -> String {
    unquote_qualified(sql, true)
}

/// [`unquote_plain_qualified`] for lower-case parts only (`"repository".
/// is_private`), which read exactly as their bare spelling: what may run
/// on every statement. A mixed-case part keeps its quotes there, since
/// bare it resolved case-insensitively (`SELECT "T".id FROM t` answered,
/// and `"X".v` beside an `AS "X"` was folded to a missing `x`).
pub(crate) fn unquote_lowercase_qualified(sql: &str) -> String {
    unquote_qualified(sql, false)
}

fn unquote_qualified(sql: &str, mixed: bool) -> String {
    let bytes = sql.as_bytes();
    let plain = |name: &str| {
        let lower = |c: char| c.is_ascii_lowercase() || c == '_';
        let mut chars = name.chars();
        if chars.clone().all(|c| lower(c) || c.is_ascii_digit()) {
            return chars.next().is_some_and(lower)
                && (mixed || !crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(name)));
        }
        mixed
            && chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(name))
    };
    // One part at `i`: its end, its text as it may be written, and whether it
    // was quoted.
    let part = |i: usize| -> Option<(usize, String, bool)> {
        if bytes.get(i) == Some(&b'"') {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            let inner = sql.get(i + 1..end.checked_sub(1)?)?;
            if end > i + 1 && bytes.get(end - 1) == Some(&b'"') && plain(inner) {
                return Some((end, inner.to_string(), true));
            }
            return Some((end, sql[i..end].to_string(), false));
        }
        let mut j = i;
        while j < bytes.len() && is_word(bytes[j]) {
            j += 1;
        }
        (j > i).then(|| (j, sql[i..j].to_string(), false))
    };
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'\'').max(i + 1);
            continue;
        }
        let starts = (b == b'"' || b.is_ascii_alphabetic() || b == b'_')
            && (i == 0 || !(is_word(bytes[i - 1]) || bytes[i - 1] == b'.' || bytes[i - 1] == b'"'));
        if !starts {
            i += 1;
            continue;
        }
        let Some((q_end, q_text, q_unquoted)) = part(i) else {
            i += 1;
            continue;
        };
        if bytes.get(q_end) != Some(&b'.') {
            i = q_end.max(i + 1);
            continue;
        }
        let Some((c_end, c_text, c_unquoted)) = part(q_end + 1) else {
            i = q_end + 1;
            continue;
        };
        let third = matches!(bytes.get(c_end), Some(b'.'));
        // Statement-wide, a qualifier that keeps its quotes (`"case"`, a
        // reserved word) keeps its column's too: `"case".updated_at` is read
        // by neither spelling's path.
        let qualifier_kept = !mixed && bytes[i] == b'"' && !q_unquoted;
        if (q_unquoted || c_unquoted) && !third && !qualifier_kept {
            out.push_str(&sql[copied..i]);
            // (`"pg_catalog".a` is `a`, as `sql_scan::catalog_syntax` has it.
            // Left bare for the next pass over the text to take off, a name was
            // read there as another than the one looked up here.)
            if q_text != "pg_catalog" {
                out.push_str(&q_text);
                out.push('.');
            }
            out.push_str(&c_text);
            copied = c_end;
        }
        i = c_end.max(i + 1);
    }
    out.push_str(&sql[copied..]);
    out
}

/// `body` with every `alias.column` of `columns` replaced by its constant.
pub(crate) fn substitute(body: &str, alias: &str, columns: &[String], constants: &[String]) -> String {
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len() + 32);
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                out.push_str(&body[i..end]);
                i = end;
            }
            b if (b.is_ascii_alphabetic() || b == b'_') && (i == 0 || !(is_word(bytes[i - 1]) || bytes[i - 1] == b'.')) => {
                let start = i;
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                if body[start..i].eq_ignore_ascii_case(alias) && bytes.get(i) == Some(&b'.') {
                    let c0 = i + 1;
                    let mut c1 = c0;
                    while c1 < bytes.len() && is_word(bytes[c1]) {
                        c1 += 1;
                    }
                    if let Some(at) = columns.iter().position(|c| c.eq_ignore_ascii_case(&body[c0..c1])) {
                        if !body[c1..].trim_start().starts_with('(') {
                            out.push_str(&constants[at]);
                            i = c1;
                            continue;
                        }
                    }
                }
                out.push_str(&body[start..i]);
            }
            _ => {
                let ch = body[i..].chars().next().expect("in bounds");
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    out
}

/// `text` as a SQL string literal.
pub(super) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The key a value joins back on: its text marked present, or `'n'`.
fn key_of(text: Option<&str>) -> String {
    match text {
        Some(t) => format!("v{t}"),
        None => "n".to_string(),
    }
}

/// An outer column in the list of the distinct values an item is run for:
/// its text, told apart by its bytes, as the rows are joined back. By a
/// nondeterministic collation `x` and `X` were one value, and the rows of the
/// other had no item.
fn distinct_key(database: &Arc<Database>, relation: &str, alias: &str, column: &str) -> String {
    by_its_bytes(alias, column, is_collated(database, relation, column))
}

/// Whether `relation`'s `column` takes text written otherwise for equal, or
/// may: a derived table's is not told.
fn is_collated(database: &Arc<Database>, relation: &str, column: &str) -> bool {
    let relation = relation.trim();
    relation.starts_with('(')
        || database.schema_view(relation.trim_matches('"')).is_some_and(|view| {
            !crate::core::rql::collation::of(column.trim_matches('"'), &view.schema().fields).is_binary()
        })
}

/// `body` with what it compares with an outer column of a nondeterministic
/// collation compared by its keys (`rql::collation_given`); `None` when there
/// is nothing to change.
fn outer_text_on_keys(body: &str, every: &[(String, String, Vec<String>)], database: &Arc<Database>) -> Option<String> {
    use crate::core::rql::{collation, collation_given};
    let aliases: Vec<String> = every.iter().map(|(alias, _, _)| alias.clone()).collect();
    let mut text: Option<String> = None;
    for (alias, relation, columns) in every {
        let relation = relation.trim();
        // A derived table's columns, by its query's.
        let derived = relation.starts_with('(').then(|| relation[1..relation.len() - 1].trim());
        for column in columns {
            let strength = match derived {
                Some(query) => collation_given::output_strength(query, column.trim_matches('"'), database),
                None => database
                    .schema_view(relation.trim_matches('"'))
                    .map(|view| collation::of(column.trim_matches('"'), &view.schema().fields))
                    .filter(|strength| !strength.is_binary()),
            };
            let Some(strength) = strength else { continue };
            let read = text.as_deref().unwrap_or(body);
            if let Some(next) = collation_given::outer_column_on_keys(read, alias, column, strength, &aliases, database) {
                text = Some(next);
            }
        }
    }
    text
}

/// The text of `alias.column`, compared by its bytes though it is `collated`.
fn by_its_bytes(alias: &str, column: &str, collated: bool) -> String {
    match collated {
        // (As `COLLATE "C"` is written: `rql::collated`.)
        true => format!("(CASE WHEN TRUE THEN {alias}.{column}::text END)"),
        false => format!("{alias}.{column}::text"),
    }
}

/// The SQL type a column of `relation` has, as a cast can name it.
/// The most outer values an item is asked for at once ([`batched_body`]): an
/// `IN` list of them.
const BATCH_TUPLES: usize = 512;

/// [`batched_body`] for an item over `relation`'s `column`, when the join is
/// one this can ask at once: both columns integers, UUIDs or texts of one
/// type, whose text is one value's and no other's (the keys the rows are matched
/// by). The query, and the most rows it may return before the item is run
/// a value at a time instead.
fn batched(
    body: &str,
    alias: &str,
    relation: &str,
    column: &str,
    tuples: &[Vec<Option<String>>],
    database: &Arc<Database>,
) -> Option<(String, usize)> {
    use crate::core::db_type::DbType;
    let type_of = |relation: &str, column: &str| -> Option<DbType> {
        let view = database.schema_view(relation.trim().trim_matches('"'))?;
        let fields = &view.schema().fields;
        let field = fields.iter().find(|f| !f.is_deleted && f.name == column).or_else(|| fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))?;
        Some(field.db_type.clone())
    };
    let outer = type_of(relation, column)?;
    let text = is_plain_text(database, relation, column);
    if !(is_integer(&outer) || outer == DbType::UUID || text) {
        return None;
    }
    // As a client writes them: a number bare, a UUID quoted. (A list of
    // casts is not one an index is read by.)
    let mut constants: Vec<String> = Vec::with_capacity(tuples.len());
    for value in tuples.iter().filter_map(|t| t.first()?.as_ref()) {
        if is_integer(&outer) {
            value.parse::<i128>().ok()?;
            constants.push(value.clone());
        } else if value.len() <= MOST_KEY_BYTES {
            constants.push(quote(value));
        } else {
            return None;
        }
    }
    if constants.is_empty() {
        return None;
    }
    let cap = (tuples.len() * 64).clamp(1024, 20_000);
    let (sql, inner_relation, inner_column) = batched_body(body, alias, column, &constants, Some(cap), false)?;
    let same = type_of(&inner_relation, &inner_column)? == outer && (!text || is_plain_text(database, &inner_relation, &inner_column));
    same.then_some((sql, cap))
}

/// The longest value written into such a list: thousands of long texts were
/// a statement of many megabytes.
const MOST_KEY_BYTES: usize = 256;

/// The most outer values a look-up is asked for at once ([`looked_up`]).
const LOOKUP_TUPLES: usize = 4096;

/// The rows of an item that looks them up by one column
/// (`SELECT b FROM t WHERE t.a = <outer>.a`), each with its key after its own
/// columns, asked for thousands of outer values at a time: a function called
/// for every row of a table was that many statements. `one`: the item is a
/// value, and a second row for an outer value is PostgreSQL's 21000. `None`
/// where it is no such item, or cannot be asked so: it is run a value at a
/// time.
#[allow(clippy::too_many_arguments)]
async fn looked_up(
    body: &str,
    alias: &str,
    relation: &str,
    column: &str,
    tuples: &[Vec<Option<String>>],
    one: bool,
    database: &Arc<Database>,
    tx: TxId,
) -> Result<Option<crate::core::rql::cte::KeyedRows>, String> {
    use crate::core::db_type::DbType;
    let text = is_plain_text(database, relation, column);
    let Some(outer) = column_db_type(database, relation, column).filter(|ty| text || is_integer(ty) || *ty == DbType::UUID) else {
        return Ok(None);
    };
    let mut constants: Vec<String> = Vec::with_capacity(tuples.len());
    for value in tuples.iter().filter_map(|t| t.first()?.as_ref()) {
        if !is_integer(&outer) {
            if value.len() > MOST_KEY_BYTES {
                return Ok(None);
            }
            constants.push(quote(value));
        } else if value.parse::<i128>().is_ok() {
            constants.push(value.clone());
        } else {
            return Ok(None);
        }
    }
    let every = find_keyword(body, "LIMIT", 0).is_none();
    let Some((_, inner_relation, inner_column)) = batched_body(body, alias, column, &constants[..constants.len().min(1)], None, every) else {
        return Ok(None);
    };
    // (A wider integer's text is the same.)
    let same = |inner: DbType| {
        inner == outer
            || matches!((&outer, &inner), (DbType::I16, DbType::I32 | DbType::I64) | (DbType::I32, DbType::I64))
    };
    if !column_db_type(database, &inner_relation, &inner_column).is_some_and(same)
        || text && !is_plain_text(database, &inner_relation, &inner_column)
    {
        return Ok(None);
    }
    let mut rows: Vec<crate::core::row::row::Row> = Vec::new();
    let mut scales: Option<Vec<u32>> = None;
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut held = crate::core::large_memory::held_by(&rows)?;
    let mut held_bytes = 0u64;
    let (mut at, mut size) = (0usize, LOOKUP_TUPLES);
    while at < constants.len() {
        crate::core::rql::join::cancel_reason()?;
        let end = (at + size).min(constants.len());
        let cap = (end - at > 1).then(|| ((end - at) * 64).clamp(1024, 20_000));
        let Some((sql, ..)) = batched_body(body, alias, column, &constants[at..end], cap, every) else { return Ok(None) };
        let (got, got_scales) = match crate::core::rql::executor::run_query_rows_scaled(&sql, database, tx).await {
            Ok(got) => got,
            Err(e) => {
                crate::core::rql::join::cancel_reason()?;
                log::debug!("a look-up of {inner_relation} for many outer values failed ({e}); run for each");
                return Ok(None);
            }
        };
        if cap.is_some_and(|cap| got.len() > cap) {
            size = (end - at) / 2;
            continue;
        }
        if scales.is_none() {
            scales = got_scales.map(|mut scales| {
                scales.pop();
                scales
            });
        }
        let kept = rows.len();
        for mut row in got {
            let Some(key) = row.columns.pop() else { return Ok(None) };
            let mut text = Vec::with_capacity(key.data.into_slice().len() + 1);
            text.push(b'v');
            text.extend_from_slice(key.data.into_slice());
            if (one || !every) && !seen.insert(text.clone()) {
                if every {
                    return Err("more than one row returned by a subquery used as an expression".to_string());
                }
                continue;
            }
            let mut block = crate::memory_pool::MEMORY_POOL.acquire(text.len());
            block.into_slice_mut().copy_from_slice(&text);
            row.columns.push(crate::core::row::row::Column { schema_id: 0, data: block, column_type: DbType::STRING });
            rows.push(row);
        }
        held_bytes += crate::core::large_memory::rows_bytes(&rows[kept..]);
        held.reach(held_bytes)?;
        at = end;
    }
    Ok(Some((rows, scales)))
}

/// The type of `relation`'s `column`.
fn column_db_type(database: &Arc<Database>, relation: &str, column: &str) -> Option<crate::core::db_type::DbType> {
    let view = database.schema_view(relation.trim().trim_matches('"'))?;
    let fields = &view.schema().fields;
    let field = fields.iter().find(|f| !f.is_deleted && f.name == column).or_else(|| fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))?;
    Some(field.db_type.clone())
}

/// Whether `relation`'s `column` is a text two of which are equal when their
/// bytes are: no `character(n)`, no `json`, and by no collation that takes
/// others for equal.
fn is_plain_text(database: &Arc<Database>, relation: &str, column: &str) -> bool {
    use crate::core::rql::type_modifier::TextTypmod;
    let Some(view) = database.schema_view(relation.trim().trim_matches('"')) else { return false };
    let fields = &view.schema().fields;
    let named = |f: &&crate::core::row::schema::SchemaField| !f.is_deleted && f.name.eq_ignore_ascii_case(column);
    let Some(field) = fields.iter().find(|f| !f.is_deleted && f.name == column).or_else(|| fields.iter().find(named)) else {
        return false;
    };
    field.db_type == crate::core::db_type::DbType::STRING
        && !field.json_text
        && matches!(field.text_typmod(), None | Some(TextTypmod::Varchar(_)))
        && crate::core::rql::collation::of(&field.name, fields).is_binary()
}

/// `body` with each outer column that is cast to the type it has, or to a
/// wider integer, written without the cast: an argument of a function put in
/// the statement is cast to its parameter's type, and an equality with a cast
/// is none that [`grouped`] and [`batched_body`] read. They take no item that
/// reads the outer column anywhere else, so only comparisons lose one.
fn without_own_casts(body: &str, alias: &str, relation: &str, columns: &[String], database: &Arc<Database>) -> String {
    use crate::core::db_type::DbType;
    without_casts(body, alias, &|column: &str| -> &'static [&'static str] {
        if !columns.iter().any(|c| c.eq_ignore_ascii_case(column)) {
            return &[];
        }
        match column_db_type(database, relation, column) {
            Some(DbType::I16) => &["smallint", "int2", "integer", "int", "int4", "bigint", "int8"],
            Some(DbType::I32) => &["integer", "int", "int4", "bigint", "int8"],
            Some(DbType::I64) => &["bigint", "int8"],
            Some(DbType::UUID) => &["uuid"],
            // A `character(n)` cast to text loses its blanks.
            Some(DbType::STRING) if is_plain_text(database, relation, column) => &["text"],
            _ => &[],
        }
    })
}

/// [`without_own_casts`], `own` naming the types whose cast a column loses.
pub(super) fn without_casts(body: &str, alias: &str, own: &dyn Fn(&str) -> &'static [&'static str]) -> String {
    let bytes = body.as_bytes();
    // `at..end` with the parentheses around it that only group it.
    let grouped = |mut at: usize, mut end: usize| loop {
        let before = body[..at].trim_end();
        let after = skip_ws(body, end);
        let called = |open: &str| open[..open.len() - 1].trim_end().bytes().last().is_some_and(|b| is_word(b) || b == b'"' || b >= 0x80);
        if !before.ends_with('(') || bytes.get(after) != Some(&b')') || called(before) {
            break (at, end);
        }
        (at, end) = (before.len() - 1, after + 1);
    };
    let mut out = String::with_capacity(body.len());
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'\'').max(i + 1);
            continue;
        }
        if !is_word(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_word(bytes[i]) {
            i += 1;
        }
        let inside = start > 0 && (bytes[start - 1] == b'.' || bytes[start - 1] >= 0x80);
        if inside || !body[start..i].eq_ignore_ascii_case(alias) || bytes.get(i) != Some(&b'.') {
            continue;
        }
        let name = i + 1;
        i = name;
        while i < bytes.len() && is_word(bytes[i]) {
            i += 1;
        }
        let types = own(&body[name..i]);
        let is_own = |ty: &str| types.iter().any(|t| t.eq_ignore_ascii_case(ty.trim()));
        let (at, end) = grouped(start, i);
        let after = skip_ws(body, end);
        let cast = if body[after..].starts_with("::") {
            let ty = skip_ws(body, after + 2);
            let past = ty + body[ty..].bytes().take_while(|b| is_word(*b)).count();
            (is_own(&body[ty..past]) && !matches!(bytes.get(past), Some(b'(' | b'['))).then_some((at, past))
        } else {
            let open = body[..at].trim_end();
            let word = open.strip_suffix('(').map(str::trim_end).filter(|w| w.len() >= 4 && w.is_char_boundary(w.len() - 4));
            let word = word.filter(|w| w[w.len() - 4..].eq_ignore_ascii_case("CAST") && !w[..w.len() - 4].bytes().last().is_some_and(is_word));
            match word {
                Some(word) if word_at(body, after, "AS") => body[after..]
                    .find(')')
                    .filter(|close| is_own(&body[after + 2..after + close]))
                    .map(|close| (word.len() - 4, after + close + 1)),
                _ => None,
            }
        };
        let Some((at, end)) = cast else { continue };
        let (at, end) = grouped(at, end);
        if at < copied {
            continue;
        }
        out.push_str(&body[copied..at]);
        // (`=(CAST(…))AND` had no blanks of its own.)
        if out.bytes().last().is_some_and(is_word) {
            out.push(' ');
        }
        out.push_str(&body[start..i]);
        if bytes.get(end).copied().is_some_and(is_word) {
            out.push(' ');
        }
        copied = end;
        i = end;
    }
    out.push_str(&body[copied..]);
    out
}

fn is_integer(ty: &crate::core::db_type::DbType) -> bool {
    use crate::core::db_type::DbType;
    matches!(ty, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64)
}

/// A correlated item that is the first row of its rows for an outer value,
/// as one query of those rows for every outer value:
///
/// ```text
/// SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id AND p.kind = 1 ORDER BY p.rank DESC LIMIT 1
/// SELECT p.price AS __v, p.product_id::text AS __lat_bk FROM prices p
///  WHERE p.product_id IN (<the outer values>) AND p.kind = 1 ORDER BY p.rank DESC LIMIT <cap + 1>
/// ```
///
/// Its rows come in the item's own order, so the first row with an outer
/// value's key is the row the item is for that value, and a value with no
/// row has none, as its own run has none. The item ran once for each outer
/// value: ten products with two such subqueries each were twenty statements
/// (and half of them joins), two thirds of the statement's time.
///
/// With no `cap` it is asked for one value alone: its first row. `every`: an
/// item that has no `LIMIT`, all of its rows.
///
/// `None` unless it is that: one `SELECT` ending in `LIMIT 1`, no `DISTINCT`,
/// aggregate, window, grouping, set operation or `OFFSET`; the outer item
/// named once in it, in a `WHERE` term of its own that is `outer.column =
/// item.column` (either way round) over a table of the item's `FROM`. Also
/// returned: that table and column, whose type the caller checks.
fn batched_body(body: &str, alias: &str, column: &str, constants: &[String], cap: Option<usize>, every: bool) -> Option<(String, String, String)> {
    let body = body.trim().trim_end_matches(';').trim_end();
    let lead = "SELECT".len();
    if !word_at(body, 0, "SELECT") || body.as_bytes().get(lead).is_some_and(|b| is_word(*b)) {
        return None;
    }
    if ["GROUP", "HAVING", "WINDOW", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "OFFSET", "LATERAL"].iter().any(|w| find_keyword(body, w, 0).is_some()) {
        return None;
    }
    let from = find_keyword(body, "FROM", 0)?;
    let list = body[lead..from].trim();
    if ["DISTINCT", "ALL"].iter().any(|w| word_at(list, 0, w) && list.as_bytes().get(w.len()).is_some_and(|b| !is_word(*b)))
        || find_keyword(list, "OVER", 0).is_some()
        || crate::core::rql::distinct_on::calls_an_aggregate(list)
        || names_word(list, "SELECT")
        || list.ends_with('*')
    {
        return None;
    }
    let from_end = clause_end_of_from(body);
    let where_at = find_keyword(body, "WHERE", 0).filter(|at| *at == from_end)?;
    let limit_at = match every {
        // (What is nested is made for each value, and an aggregate the list
        // above does not name folds the rows of them all.)
        true if find_keyword(body, "LIMIT", where_at).is_some()
            || names_word(&body[from..], "SELECT")
            || crate::core::rql::distinct_on::may_call_an_aggregate(list) =>
        {
            return None;
        }
        true => body.len(),
        false => find_keyword(body, "LIMIT", where_at)?,
    };
    if !every && !body[limit_at..].split_whitespace().map(str::to_ascii_uppercase).eq(["LIMIT".to_string(), "1".to_string()]) {
        return None;
    }
    let order_at = find_keyword(body, "ORDER", where_at).filter(|at| *at < limit_at);
    let clause = body[where_at + "WHERE".len()..order_at.unwrap_or(limit_at)].trim();
    let order = order_at.map(|at| body[at..limit_at].trim()).unwrap_or_default();
    // The outer item, named once: in the term that joins the item to it.
    let named = {
        let (bytes, name) = (body.as_bytes(), alias.as_bytes());
        let mut count = 0usize;
        let mut at = 0usize;
        while at + name.len() <= bytes.len() {
            if bytes[at] == b'\'' {
                at = crate::core::sql_scan::quoted_end(bytes, at, b'\'').max(at + 1);
                continue;
            }
            if bytes[at..at + name.len()].eq_ignore_ascii_case(name)
                && (at == 0 || !(is_word(bytes[at - 1]) || bytes[at - 1] == b'.' || bytes[at - 1] >= 0x80))
                && bytes.get(at + name.len()).is_none_or(|b| !(is_word(*b) || *b >= 0x80))
            {
                count += 1;
            }
            at += 1;
        }
        count
    };
    if named != 1 {
        return None;
    }
    let mut terms = conjuncts(clause);
    let tables = items_before(body, from_end);
    let plain = |text: &str| -> Option<(String, String)> {
        let word = |t: &str| !t.is_empty() && t.bytes().all(is_word) && !t.as_bytes()[0].is_ascii_digit();
        let Some((qualifier, name)) = text.trim().split_once('.') else {
            // A bare name is a column of the item's one table.
            let [(only, _)] = tables.as_slice() else { return None };
            return word(text.trim()).then(|| (only.clone(), text.trim().to_string()));
        };
        (word(qualifier) && word(name)).then(|| (qualifier.to_string(), name.to_string()))
    };
    let mut joined: Option<(usize, String, String)> = None;
    for (index, term) in terms.iter().enumerate() {
        if !names_word(term, alias) {
            continue;
        }
        let (left, right) = term.split_once('=')?;
        if right.contains('=') || left.ends_with(['<', '>', '!']) {
            return None;
        }
        let (left, right) = (plain(left)?, plain(right)?);
        let is_outer = |side: &(String, String)| same_name(&side.0, alias) && side.1.eq_ignore_ascii_case(column);
        let inner = match (is_outer(&left), is_outer(&right)) {
            (true, false) => right,
            (false, true) => left,
            _ => return None,
        };
        joined = Some((index, inner.0, inner.1));
    }
    let (index, qualifier, inner_column) = joined?;
    // The table that column is of.
    let (_, inner_relation) = tables.into_iter().find(|(name, _)| same_name(name, &qualifier))?;
    if inner_relation.trim_start().starts_with('(') {
        return None;
    }
    terms[index] = format!("{qualifier}.{inner_column} IN ({})", constants.join(", "));
    let mut sql = format!(
        "SELECT {list}, {qualifier}.{inner_column}::text AS __lat_bk {} WHERE {}",
        body[from..from_end].trim(),
        crate::core::rql::join::all_of(&terms)
    );
    if !order.is_empty() {
        sql.push(' ');
        sql.push_str(order);
    }
    match cap {
        Some(cap) => sql.push_str(&format!(" LIMIT {}", cap + 1)),
        None if every => {}
        None => sql.push_str(" LIMIT 1"),
    }
    Some((sql, inner_relation, inner_column))
}

/// [`without_casts`] for tests: every column an integer.
#[cfg(test)]
pub(crate) fn without_casts_for_tests(body: &str, alias: &str) -> String {
    without_casts(body, alias, &|_: &str| -> &'static [&'static str] { &["integer", "bigint"] })
}

/// [`batched_body`] for tests.
#[cfg(test)]
pub(crate) fn batched_body_for_tests(body: &str, alias: &str, column: &str, constants: &[String], cap: usize) -> Option<String> {
    batched_body(body, alias, column, constants, Some(cap), false).map(|(sql, _, _)| sql)
}

/// The most distinct outer values an aggregate item is answered for at once
/// ([`grouped_body`]): its one grouped query does the work, whatever their
/// number, so the bound is the keyed relation's memory.
pub(crate) const MAX_GROUPED_TUPLES: usize = 20_000_000;

/// The most outer values a grouped query lists (`IN`) to group only theirs.
const GROUPED_IN_LIST: usize = 4096;

/// A correlated scalar aggregate over the outer item, as one grouped query
/// for every outer value:
///
/// ```text
/// SELECT 0.2 * avg(l_quantity) AS __v FROM lineitem WHERE l_partkey = p.p_partkey
/// SELECT 0.2 * avg(l_quantity) AS __v, l_partkey::text AS __lat_g1 FROM lineitem GROUP BY l_partkey
/// ```
///
/// Each group is an outer value's row; a value with no group (and a NULL
/// outer value, which matches nothing) is the item over no rows, `count`'s 0
/// and everything else's NULL, as its own run gives (`fill_keyed_relation`).
/// TPC-H Q17 and Q20 ran the item once a part.
///
/// `None` unless it is that: one `SELECT` of aggregates with no `DISTINCT`,
/// window, grouping, ordering, limit, set operation or nested `SELECT`; the
/// outer item named only in `WHERE` terms of their own, `outer.column =
/// item.column` (either way round), once for each of `columns`, each over a
/// table of the item's `FROM`. Also returned: each column's table and
/// column, whose types the caller checks.
fn grouped_body(
    body: &str,
    alias: &str,
    columns: &[String],
    first_in: Option<&[String]>,
    typed: bool,
) -> Option<(String, Vec<(String, String)>)> {
    let body = body.trim().trim_end_matches(';').trim_end();
    let lead = "SELECT".len();
    if !word_at(body, 0, "SELECT") || body.as_bytes().get(lead).is_some_and(|b| is_word(*b)) {
        return None;
    }
    if ["GROUP", "HAVING", "WINDOW", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "OFFSET", "LATERAL", "ORDER", "LIMIT"]
        .iter()
        .any(|w| find_keyword(body, w, 0).is_some())
    {
        return None;
    }
    let from = find_keyword(body, "FROM", 0)?;
    let list = body[lead..from].trim();
    if ["DISTINCT", "ALL"].iter().any(|w| word_at(list, 0, w) && list.as_bytes().get(w.len()).is_some_and(|b| !is_word(*b)))
        || find_keyword(list, "OVER", 0).is_some()
        || !crate::core::rql::distinct_on::calls_an_aggregate(list)
        || names_word(list, "SELECT")
        || names_word(list, alias)
    {
        return None;
    }
    let from_end = clause_end_of_from(body);
    let where_at = find_keyword(body, "WHERE", 0).filter(|at| *at == from_end)?;
    let clause = body[where_at + "WHERE".len()..].trim();
    if names_word(clause, "SELECT") {
        return None;
    }
    let mut terms = conjuncts(clause);
    let tables = items_before(body, from_end);
    // A bare name is the item's own column when its FROM is one table
    // (TPC-H writes `l_partkey = p.p_partkey`): read as that table's.
    let only = match tables.as_slice() {
        [(name, _)] => Some(name.clone()),
        _ => None,
    };
    let plain = |text: &str| -> Option<(String, String)> {
        let word = |t: &str| !t.is_empty() && t.bytes().all(is_word) && !t.as_bytes()[0].is_ascii_digit();
        match text.trim().split_once('.') {
            Some((qualifier, name)) => (word(qualifier) && word(name)).then(|| (qualifier.to_string(), name.to_string())),
            None => {
                let name = text.trim();
                (word(name)).then(|| only.clone().map(|q| (q, name.to_string()))).flatten()
            }
        }
    };
    let mut inner: Vec<Option<(String, String)>> = vec![None; columns.len()];
    let mut keep: Vec<String> = Vec::with_capacity(terms.len());
    for term in terms.drain(..) {
        if !names_word(&term, alias) {
            keep.push(term);
            continue;
        }
        let (left, right) = term.split_once('=')?;
        if right.contains('=') || left.ends_with(['<', '>', '!']) {
            return None;
        }
        let (left, right) = (plain(left)?, plain(right)?);
        let outer_at = |side: &(String, String)| {
            same_name(&side.0, alias).then(|| columns.iter().position(|c| side.1.eq_ignore_ascii_case(c))).flatten()
        };
        let (at, other) = match (outer_at(&left), outer_at(&right)) {
            (Some(at), None) if !same_name(&right.0, alias) => (at, right),
            (None, Some(at)) if !same_name(&left.0, alias) => (at, left),
            _ => return None,
        };
        if inner[at].replace(other).is_some() {
            return None;
        }
    }
    let inner: Vec<(String, String)> = inner.into_iter().collect::<Option<Vec<_>>>()?;
    for (qualifier, _) in &inner {
        let (_, relation) = tables.iter().find(|(name, _)| same_name(name, qualifier))?;
        if relation.trim_start().starts_with('(') {
            return None;
        }
    }
    let keys: Vec<String> = inner
        .iter()
        .enumerate()
        .map(|(n, (q, c))| format!("{q}.{c}{} AS __lat_g{}", if typed { "" } else { "::text" }, n + 1))
        .collect();
    let group: Vec<String> = inner.iter().map(|(q, c)| format!("{q}.{c}")).collect();
    // A few outer values: only their groups (any others would join nothing).
    if let Some(values) = first_in {
        keep.push(format!("{} IN ({})", group[0], values.join(", ")));
    }
    let mut sql = format!("SELECT {list}, {} {}", keys.join(", "), body[from..from_end].trim());
    if !keep.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&crate::core::rql::join::all_of(&keep));
    }
    sql.push_str(" GROUP BY ");
    sql.push_str(&group.join(", "));
    let inner = inner
        .into_iter()
        .map(|(q, c)| {
            let relation = tables.iter().find(|(name, _)| same_name(name, &q)).map(|(_, r)| r.clone()).unwrap_or_default();
            (relation, c)
        })
        .collect();
    Some((sql, inner))
}

/// [`grouped_body`] for an item over `relation`'s `columns`, when every
/// outer column and the item's column it equals are integers, UUIDs, dates or
/// timestamps of one type, whose text is one value's and no other's (the keys
/// rows are matched by). Without dates, an item keyed on one read its table
/// once for each date.
fn grouped(
    body: &str,
    alias: &str,
    relation: &str,
    columns: &[String],
    tuples: &[Vec<Option<String>>],
    database: &Arc<Database>,
    // Each key as the column it is, not its text (`grouped_join`).
    typed: bool,
) -> Option<String> {
    use crate::core::db_type::DbType;
    let type_of = |relation: &str, column: &str| -> Option<DbType> {
        let view = database.schema_view(relation.trim().trim_matches('"'))?;
        let fields = &view.schema().fields;
        let field = fields
            .iter()
            .find(|f| !f.is_deleted && f.name == column)
            .or_else(|| fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))?;
        // As declared: a `timestamp`'s text is not a `timestamptz`'s.
        Some(field.literal_type())
    };
    let (_, inner) = grouped_body(body, alias, columns, None, typed)?;
    let mut first: Option<DbType> = None;
    for (column, (inner_relation, inner_column)) in columns.iter().zip(&inner) {
        let outer = type_of(relation, column)?;
        let one_text = is_integer(&outer) || matches!(outer, DbType::UUID | DbType::DATE | DbType::TIMESTAMP | DbType::DATETIME);
        if !one_text || type_of(inner_relation, inner_column)? != outer {
            return None;
        }
        first.get_or_insert(outer);
    }
    // The first column's values as a client writes them, when there are few.
    let values: Option<Vec<String>> = (tuples.len() <= GROUPED_IN_LIST).then(|| {
        let integer = first.as_ref().is_some_and(is_integer);
        let mut seen = std::collections::HashSet::new();
        tuples
            .iter()
            .filter_map(|t| t.first()?.as_ref())
            .filter(|v| seen.insert(v.as_str()))
            .map(|v| if integer { v.parse::<i128>().ok().map(|n| n.to_string()) } else { Some(quote(v)) })
            .collect::<Option<Vec<String>>>()
    })
    .flatten()
    .filter(|v| !v.is_empty());
    grouped_body(body, alias, columns, values.as_deref(), typed).map(|(sql, _)| sql)
}

/// The statement with the item `LEFT JOIN`ed as `relation`, its grouped
/// query with typed keys (`grouped_body`) filled, on each key equal to its
/// outer column: an outer value with no group, or a NULL one, gets NULLs,
/// which is the item over no rows when `nulls_over_no_rows`. `None` unless
/// the item is `LEFT JOIN LATERAL … ON c`.
fn grouped_join(sql: &str, item: &Item, relation: &str, outer_alias: &str, outer_columns: &[String]) -> Option<String> {
    if item.form != Form::Left {
        return None;
    }
    let (condition, stop) = item.on.as_ref()?;
    let keys = outer_columns
        .iter()
        .enumerate()
        .map(|(n, c)| format!("{a}.__lat_g{} = {outer_alias}.{c}", n + 1, a = item.alias))
        .collect::<Vec<_>>()
        .join(" AND ");
    let on = if trivial_condition(condition) { keys } else { format!("{keys} AND ({condition})") };
    Some(format!("{} LEFT JOIN {relation} {} ON {on} {}", &sql[..item.start], item.alias, &sql[*stop..]))
}

/// Whether every column of `body`, `SELECT agg(…) [AS name], … FROM …`, is
/// NULL over no rows: each item calls an aggregate that is (`count` is 0,
/// and so is not), alone or under arithmetic with numeric constants (TPC-H
/// Q20's `0.5 * sum(l_quantity)`), which a NULL makes NULL. Nothing else: no
/// `FILTER`, no other function (`coalesce`), no cast, no column.
fn nulls_over_no_rows(body: &str) -> bool {
    const NULL_OVER_NONE: &[&str] = &["min", "max", "sum", "avg", "bool_and", "bool_or", "every"];
    let body = body.trim();
    if !word_at(body, 0, "SELECT") {
        return false;
    }
    let Some(from) = find_keyword(body, "FROM", 0) else {
        return false;
    };
    let list = &body["SELECT".len()..from];
    let items = crate::core::sql_scan::split_top_level(list, b',');
    !items.is_empty()
        && items.iter().all(|item| {
            // Only an `AS` alias is taken off: a bare word after the
            // expression is refused with the rest, not guessed at.
            let expr = find_keyword(item, "AS", 0).map_or(*item, |at| &item[..at]);
            let bytes = expr.as_bytes();
            let (mut i, mut calls) = (0usize, 0usize);
            while i < bytes.len() {
                let b = bytes[i];
                if b.is_ascii_alphabetic() || b == b'_' {
                    let end = (i..bytes.len()).find(|&j| !is_word(bytes[j])).unwrap_or(bytes.len());
                    let open = skip_ws(expr, end);
                    let aggregate = NULL_OVER_NONE.iter().any(|n| n.eq_ignore_ascii_case(&expr[i..end]));
                    let Some(close) = (aggregate && bytes.get(open) == Some(&b'(')).then(|| matching_paren(expr, open)).flatten() else {
                        return false;
                    };
                    // `FILTER (…)` or `OVER (…)` after it is a word, refused next.
                    calls += 1;
                    i = close + 1;
                    continue;
                }
                if !(b.is_ascii_digit() || b" \t\r\n.+-*/()".contains(&b)) {
                    return false;
                }
                i += 1;
            }
            calls > 0
        })
}

/// [`nulls_over_no_rows`] for tests.
#[cfg(test)]
pub(crate) fn nulls_over_no_rows_for_tests(body: &str) -> bool {
    nulls_over_no_rows(body)
}

/// [`grouped_body`] for tests.
#[cfg(test)]
pub(crate) fn grouped_body_for_tests(body: &str, alias: &str, columns: &[String]) -> Option<String> {
    grouped_body(body, alias, columns, None, false).map(|(sql, _)| sql)
}

/// The probes one statement's items made of its outer item, by their text:
/// the outer values ([`text_rows`]) and the outer columns' types
/// ([`column_types`]). Within a statement the outer item's rows are the same
/// for each item, and each item of a select list reads the same columns of
/// it more often than not.
#[derive(Default)]
struct Probes {
    rows: std::collections::HashMap<String, Vec<Vec<Option<String>>>>,
    types: std::collections::HashMap<String, Vec<String>>,
}

impl Probes {
    async fn rows(&mut self, query: &str, width: usize, database: &Arc<Database>, tx: TxId) -> Result<Vec<Vec<Option<String>>>, String> {
        if let Some(known) = self.rows.get(query) {
            return Ok(known.clone());
        }
        let rows = text_rows(query, width, database, tx).await?;
        self.rows.insert(query.to_string(), rows.clone());
        Ok(rows)
    }

    async fn types(&mut self, database: &Arc<Database>, alias: &str, relation: &str, columns: &[String]) -> Result<Vec<String>, String> {
        let key = format!("{relation}\u{1}{alias}\u{1}{}", columns.join("\u{1}"));
        if let Some(known) = self.types.get(&key) {
            return Ok(known.clone());
        }
        let types = column_types(database, alias, relation, columns).await?;
        self.types.insert(key, types.clone());
        Ok(types)
    }
}

async fn column_types(
    database: &Arc<Database>,
    alias: &str,
    relation: &str,
    columns: &[String],
) -> Result<Vec<String>, String> {
    // A table's row version (`row_version::COLUMN`, what `xmin` reads) is a
    // bigint, and hidden from the describe below.
    let version = crate::core::rql::row_version::COLUMN;
    if columns.iter().any(|c| c.trim_matches('"') == version) {
        let others: Vec<String> = columns.iter().filter(|c| c.trim_matches('"') != version).cloned().collect();
        let mut typed = if others.is_empty() {
            Vec::new()
        } else {
            Box::pin(column_types(database, alias, relation, &others)).await?
        }
        .into_iter();
        return Ok(columns
            .iter()
            .map(|c| if c.trim_matches('"') == version { "BIGINT".to_string() } else { typed.next().unwrap_or_default() })
            .collect());
    }
    let probe = format!(
        "SELECT {} FROM {relation} {alias}",
        columns.iter().map(|c| format!("{alias}.{c}")).collect::<Vec<_>>().join(", ")
    );
    let described = Box::pin(crate::pgwire::describe_query(database, &probe))
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("LATERAL: the columns {} of {alias} cannot be typed", columns.join(", ")))?;
    // An array column's element type, where its declaration keeps one
    // (`smallint[]`, a copy of `pg_constraint.conkey`): as `TEXT[]` the
    // item's `unnest(c.conkey)` was typed text, and a join of its elements
    // with `pg_attribute.attnum` failed "text = smallint".
    use crate::core::rql::type_modifier::TextTypmod;
    let typmod = |column: &str| {
        let view = database.schema_view(relation)?;
        let name = column.trim_matches('"');
        let field = view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))?.clone();
        field.text_typmod()
    };
    let element = |column: &str| match typmod(column) {
        Some(TextTypmod::Element(code)) => crate::core::rql::type_modifier::element_db_type(code),
        _ => None,
    };
    described
        .0
        .iter()
        .zip(columns)
        .map(|((_, ty), column)| {
            if *ty == crate::core::db_type::DbType::ARRAY
                && let Some(name) = element(column).as_ref().and_then(cast_type_name)
            {
                return Ok(format!("{name}[]"));
            }
            // (Its blanks count for nothing beside a `character(n)`; those of a
            // text do.)
            if *ty == crate::core::db_type::DbType::STRING && matches!(typmod(column), Some(TextTypmod::Varchar(_))) {
                return Ok("VARCHAR".to_string());
            }
            cast_type_name(ty).ok_or_else(|| format!("LATERAL: a {ty:?} outer column is not supported yet"))
        })
        .collect()
}

/// The name a `CAST(… AS name)` reads `ty` back as. Not
/// [`cte::sql_type_name`](crate::core::rql::cte::sql_type_name)'s, which
/// declares a column: `DOUBLE` and `ARRAY` declare one, and no cast takes
/// either (`type "double" does not exist`).
pub(crate) fn cast_type_name(ty: &crate::core::db_type::DbType) -> Option<String> {
    use crate::core::db_type::DbType;
    match ty {
        DbType::F64 => Some("DOUBLE PRECISION".to_string()),
        DbType::ARRAY => Some("TEXT[]".to_string()),
        DbType::ARRAYOF(code) => cast_type_name(&DbType::from_byte(*code)).map(|e| format!("{e}[]")),
        other => crate::core::rql::cte::sql_type_name(other).map(str::to_string),
    }
}

/// The body with each outer reference a NULL of its type: what the item's
/// columns are described from, without running it.
pub(crate) async fn null_body(database: &Arc<Database>, item: &Item, outer: &(String, String, Vec<String>)) -> Result<String, String> {
    let (alias, relation, columns) = outer;
    let types = column_types(database, alias, relation, columns).await?;
    let nulls: Vec<String> = types.iter().map(|t| format!("CAST(NULL AS {t})")).collect();
    Ok(substitute(&item.body, alias, columns, &nulls))
}

/// The body with each outer reference a NULL of its type, for an item
/// that reads several outer items ([`every_outer_reference`]).
pub(crate) async fn null_body_over(
    database: &Arc<Database>,
    item: &Item,
    outers: &[(String, String, Vec<String>)],
) -> Result<String, String> {
    let mut body = item.body.clone();
    for (alias, relation, columns) in outers {
        let types = column_types(database, alias, relation, columns).await?;
        let nulls: Vec<String> = types.iter().map(|t| format!("CAST(NULL AS {t})")).collect();
        body = substitute(&body, alias, columns, &nulls);
    }
    Ok(body)
}

/// The statement with the item replaced by `relation` under its alias, joined
/// as it was: on the keys for a materialised one (`keys` > 0), on its own
/// condition alone when it reads nothing outside.
pub(crate) fn rewrite(sql: &str, item: &Item, relation: &str, outer_alias: Option<&str>, outer_columns: &[String]) -> String {
    let keyed: Vec<(&str, &str)> = outer_columns.iter().map(|c| (outer_alias.unwrap_or_default(), c.as_str())).collect();
    rewrite_keyed(sql, item, relation, &keyed, &|_| false, &|_, _| false)
}

/// [`rewrite`] with each key's outer item named beside its column: the keys
/// of an item that reads several outer items are columns of each.
///
/// `padded` says of an outer item whether its columns may be the NULLs of a
/// row that matched nothing. Its key is computed in a copy of the item, which
/// has no such row: there the NULL is asked of the joined row. `collated` says
/// of an outer item's column whether it is to be read by its bytes: a row of
/// `x` would be joined with the item's rows for `X` too.
fn rewrite_keyed(
    sql: &str,
    item: &Item,
    relation: &str,
    keyed: &[(&str, &str)],
    padded: &dyn Fn(&str) -> bool,
    collated: &dyn Fn(&str, &str) -> bool,
) -> String {
    let keys: Vec<String> = keyed
        .iter()
        .enumerate()
        .map(|(n, (o, c))| {
            let key = format!("{}.__lat_k{}", item.alias, n + 1);
            if padded(o) {
                format!("({key} = 'v' || {} OR ({key} = 'n' AND {o}.{c} IS NULL))", by_its_bytes(o, c, collated(o, c)))
            } else {
                format!("{key} = coalesce('v' || {}, 'n')", by_its_bytes(o, c, collated(o, c)))
            }
        })
        .collect();
    let keys = keys.join(" AND ");
    let (end, joined) = match (&item.form, &item.on) {
        // Each ends in a space: what follows may be the next join's word,
        // which the `ON` it replaced ran up to.
        (Form::Comma, _) if keys.is_empty() => (item.end, format!(", {relation} {} ", item.alias)),
        (Form::Cross, _) if keys.is_empty() => (item.end, format!(" CROSS JOIN {relation} {} ", item.alias)),
        (Form::Comma | Form::Cross, _) => (item.end, format!(" JOIN {relation} {} ON {keys} ", item.alias)),
        (form, Some((condition, stop))) => {
            let join = match form {
                Form::Left => "LEFT JOIN",
                Form::Right => "RIGHT JOIN",
                Form::Full => "FULL JOIN",
                _ => "JOIN",
            };
            // `ON true`, the usual LATERAL condition, says nothing the keys do
            // not: the join refuses a term that reads no column.
            let trivial = trivial_condition(condition);
            let on = match (keys.is_empty(), trivial) {
                (false, true) => keys.clone(),
                (false, false) => format!("{keys} AND ({condition})"),
                (true, _) => condition.clone(),
            };
            (*stop, format!(" {join} {relation} {} ON {on} ", item.alias))
        }
        (_, None) => (item.end, String::new()),
    };
    format!("{}{}{}", &sql[..item.start], joined, &sql[end..])
}

/// What a scalar item (`rql::correlated`) gives over NULLs: the name of each
/// of its columns with its value there as a constant, `None` for a NULL.
/// `None` for all of it when the item has more than one row there, or a
/// column whose type no constant here can say (an array).
async fn values_over_nulls(
    item: &Item,
    outer: &(String, String, Vec<String>),
    statement: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: TxId,
) -> Result<Option<Vec<(String, Option<String>)>>, String> {
    let body = null_body(database, item, outer).await?;
    let built = crate::core::rql::cte::materialize_query(&body, &item.alias, statement, database, tx).await?;
    temps.push(built.clone());
    let labels = crate::core::rql::cte::relation_labels(&built, database).unwrap_or_default();
    if labels.is_empty() {
        return Ok(None);
    }
    let types = column_types(database, &item.alias, &built, &labels).await?;
    if types.iter().any(|t| t.ends_with(']')) {
        return Ok(None);
    }
    let shown: Vec<String> = labels.iter().map(|l| format!("{}.{l}::text", item.alias)).collect();
    let rows = text_rows(&format!("SELECT {} FROM {built} {}", shown.join(", "), item.alias), labels.len(), database, tx).await?;
    if rows.len() > 1 {
        return Ok(None);
    }
    let mut cells = rows.into_iter().next().unwrap_or_default().into_iter();
    let mut values = Vec::with_capacity(labels.len());
    for (label, ty) in labels.into_iter().zip(types) {
        let cell = cells.next().flatten();
        values.push((label, cell.map(|v| format!("CAST({} AS {ty})", quote(&v)))));
    }
    Ok(Some(values))
}

/// `sql` with each value it reads of the scalar item `alias` taken where
/// `there` holds, and elsewhere the one of `others`, NULL when it has none.
/// Without `every`, a value whose other is NULL is left as written.
fn read_where(sql: &str, alias: &str, there: &str, others: &[(String, Option<String>)], every: bool) -> String {
    let bytes = sql.as_bytes();
    let value = format!("{alias}.__v");
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if !bytes[i..].starts_with(value.as_bytes()) || (i > 0 && (is_word(bytes[i - 1]) || bytes[i - 1] == b'.')) {
            i += 1;
            continue;
        }
        let mut end = i + value.len();
        while end < bytes.len() && is_word(bytes[end]) {
            end += 1;
        }
        let read = &sql[i..end];
        let column = &read[alias.len() + 1..];
        let other = others.iter().find(|(name, _)| name == column).and_then(|(_, v)| v.as_deref());
        if every || other.is_some() {
            out.push_str(&sql[copied..i]);
            out.push_str(&match other {
                Some(other) => format!("(CASE WHEN {there} THEN {read} ELSE {other} END)"),
                None => format!("(CASE WHEN {there} THEN {read} END)"),
            });
            copied = end;
        }
        i = end;
    }
    out.push_str(&sql[copied..]);
    out
}

/// Whether the item `alias` before `upto` may stand in a joined row as NULLs,
/// matched by nothing: it is `LEFT` joined, or a `RIGHT` or `FULL` join is
/// among the items.
fn may_be_padded(sql: &str, upto: usize, alias: &str) -> bool {
    let Some(from) = find_keyword(&sql[..upto], "FROM", 0) else {
        return false;
    };
    let source = &sql[..upto];
    if ["RIGHT", "FULL"].iter().any(|w| find_keyword(source, w, from).is_some()) {
        return true;
    }
    let mut items: Option<Vec<(String, String)>> = None;
    let mut at = from + "FROM".len();
    while let Some(left) = find_keyword(source, "LEFT", at) {
        at = left + "LEFT".len();
        let items = items.get_or_insert_with(|| items_before(sql, upto));
        if items.get(items_before(sql, left).len()).is_some_and(|(name, _)| same_name(name, alias)) {
            return true;
        }
    }
    false
}

/// Whether an `ON` condition is `true`, which arrives as `(1=1)`
/// (`sql_scan`'s rewrite of a bare boolean).
fn trivial_condition(condition: &str) -> bool {
    let bare: String = condition.chars().filter(|c| !c.is_whitespace() && *c != '(' && *c != ')').collect();
    bare.eq_ignore_ascii_case("true") || bare == "1=1"
}

/// The item as a `CROSS JOIN`, its `ON` dropped, when it is `JOIN … ON true`
/// or `LEFT JOIN … ON true`: a join refuses a term that reads no column, and
/// without outer keys there is nothing else to join on. Not of a `RIGHT` or a
/// `FULL` join, which keeps the item's rows over no outer row.
fn as_cross_join(item: &Item) -> Option<Item> {
    let (condition, stop) = item.on.as_ref()?;
    if !trivial_condition(condition) || matches!(item.form, Form::Right | Form::Full) {
        return None;
    }
    Some(Item { form: Form::Cross, end: *stop, on: None, ..item.clone() })
}

/// [`rewrite`] for a describe: the item a relation of its columns, joined as
/// written but without keys, a trivial `ON` as a `CROSS JOIN`.
pub(crate) fn rewrite_for_describe(sql: &str, item: &Item, relation: &str) -> String {
    match as_cross_join(item) {
        Some(cross) => rewrite(sql, &cross, relation, None, &[]),
        None => rewrite(sql, item, relation, None, &[]),
    }
}

/// Whether the select list of `sql`, which ends at `from`, has a bare `*`.
pub(crate) fn has_bare_star(sql: &str, from: usize) -> bool {
    !bare_stars(sql, from).is_empty()
}

/// Where the select list of `sql`, which ends at `from`, has a bare `*` at
/// its own level.
fn bare_stars(sql: &str, from: usize) -> Vec<usize> {
    let bytes = sql.as_bytes();
    let mut stars = Vec::new();
    let (mut depth, mut i) = (0i32, 0usize);
    while i < from {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                continue;
            }
            b'(' => depth += 1,
            b')' => depth -= 1,
            b'*' if depth == 0 => {
                let before = sql[..i].trim_end();
                let word = before.rsplit(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
                if before.ends_with(',') || ["SELECT", "DISTINCT", "ALL"].iter().any(|w| word.eq_ignore_ascii_case(w)) {
                    stars.push(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    stars
}

/// `sql` with each bare `*` of its select list as one `alias.*` for each
/// item of its FROM list (`from` to `end`), in order, and the items'
/// aliases; `None` when it has no bare `*`, or when an item cannot be named
/// so: `USING` and `NATURAL` show a column once, and two items may have one
/// name.
pub(crate) fn named_stars(sql: &str, from: usize, end: usize) -> Option<(String, Vec<String>)> {
    if find_keyword(&sql[..end], "USING", from).is_some() || find_keyword(&sql[..end], "NATURAL", from).is_some() {
        return None;
    }
    let stars = bare_stars(sql, from);
    if stars.is_empty() {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut depth;
    // Each item's alias: after the list's `FROM`, a `,` or a `JOIN`.
    let mut aliases: Vec<String> = Vec::new();
    let mut at = from + "FROM".len();
    loop {
        at = skip_ws(sql, at);
        if word_at(sql, at, "LATERAL") && bytes.get(at + 7).is_some_and(|b| !is_word(*b)) {
            at = skip_ws(sql, at + 7);
        }
        // The relation: a name, a call with its arguments, or a subquery.
        let mut name = String::new();
        if bytes.get(at) != Some(&b'(') {
            let (relation, after) = identifier_at(sql, at)?;
            name = relation.rsplit('.').next().unwrap_or(&relation).to_string();
            at = skip_ws(sql, after);
            if bytes.get(at) == Some(&b'.') {
                return None;
            }
        }
        if bytes.get(at) == Some(&b'(') {
            at = skip_ws(sql, matching_paren(sql, at)? + 1);
        }
        if word_at(sql, at, "WITH") {
            at = skip_ws(sql, at + 4);
            if !word_at(sql, at, "ORDINALITY") {
                return None;
            }
            at = skip_ws(sql, at + 10);
        }
        if word_at(sql, at, "AS") && bytes.get(at + 2).is_some_and(|b| !is_word(*b)) {
            at = skip_ws(sql, at + 2);
        }
        if at < end
            && let Some((alias, after)) = identifier_at(sql, at)
            && !NOT_ALIASES.iter().any(|w| w.eq_ignore_ascii_case(&alias))
        {
            name = alias;
            at = after;
        }
        let plain = !name.is_empty() && name.bytes().all(is_word);
        if !plain || aliases.iter().any(|a| a.eq_ignore_ascii_case(&name)) {
            return None;
        }
        aliases.push(name);
        // Past its columns and its condition, to the next one.
        depth = 0;
        let mut next = None;
        while at < end {
            match bytes[at] {
                q @ (b'\'' | b'"') => {
                    at = crate::core::sql_scan::quoted_end(bytes, at, q);
                    continue;
                }
                b'(' => depth += 1,
                b')' => depth -= 1,
                b',' if depth == 0 => next = Some(at + 1),
                b'J' | b'j'
                    if depth == 0 && !is_word(bytes[at - 1]) && word_at(sql, at, "JOIN") && bytes.get(at + 4).is_some_and(|b| !is_word(*b)) =>
                {
                    next = Some(at + 4);
                }
                _ => {}
            }
            if next.is_some() {
                break;
            }
            at += 1;
        }
        match next {
            Some(n) => at = n,
            None => break,
        }
    }
    let shown = aliases.iter().map(|a| format!("{a}.*")).collect::<Vec<_>>().join(", ");
    let mut out = sql.to_string();
    for star in stars.into_iter().rev() {
        out.replace_range(star..star + 1, &shown);
    }
    Some((out, aliases))
}

/// The statement with each `alias.*` of its select list as the item's
/// columns by name (`s.a, s.b`); `None` when the list has no `alias.*` (a
/// bare `*` shows other items' columns too: [`star_by_relation`]).
async fn star_as_columns(
    sql: &str,
    item: &Item,
    outers: &[(String, String, Vec<String>)],
    database: &Arc<Database>,
) -> Result<Option<String>, String> {
    let Some(from) = find_keyword(&sql[..item.start], "FROM", 0) else { return Ok(None) };
    let list = &sql[..from];
    let wanted = [format!("{}.*", item.alias.to_ascii_lowercase()), format!("\"{}\".*", item.alias.to_ascii_lowercase())];
    let lowered = list.to_ascii_lowercase();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let bytes = list.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                continue;
            }
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'.' | b'"'))) => {
                // By bytes: `i` may be inside a letter outside ASCII.
                if let Some(star) = wanted.iter().find(|w| lowered.as_bytes()[i..].starts_with(w.as_bytes())) {
                    spans.push((i, i + star.len()));
                    i += star.len();
                    continue;
                }
                if bytes[i] == b'"' {
                    i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }
    if spans.is_empty() {
        return Ok(None);
    }
    let names: Vec<String> = match &item.columns {
        Some(columns) => columns.iter().map(|c| c.to_string()).collect(),
        None => {
            let body = null_body_over(database, item, outers).await?;
            let body = super::kept_rows::asking_for_none(&body);
            Box::pin(crate::pgwire::describe_query(database, &body))
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("LATERAL: the columns of {} cannot be listed", item.alias))?
                .0
                .into_iter()
                .map(|(name, _)| name.to_string())
                .collect()
        }
    };
    // Two columns of one name cannot be told apart by it.
    if names.is_empty() || names.iter().enumerate().any(|(n, a)| names[n + 1..].contains(a)) {
        return Ok(None);
    }
    let shown = names
        .iter()
        .map(|n| format!("{}.\"{}\"", item.alias, n.trim_matches('"').replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut out = sql.to_string();
    for (start, end) in spans.into_iter().rev() {
        out.replace_range(start..end, &shown);
    }
    Ok(Some(out))
}

/// [`materialize`] for a write too: a `RETURNING` with a `*` reads its columns
/// by name, or it would show the keys an item is joined on, and a `DELETE …
/// USING` is read as the `FROM` list it has.
pub(crate) async fn materialize_any(
    sql: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: TxId,
) -> Result<Option<String>, String> {
    let head = sql.trim_start();
    let deletes = crate::core::sql_scan::starts_with_keyword(head, "DELETE");
    if !(deletes || crate::core::sql_scan::starts_with_keyword(head, "UPDATE")) || find_keyword(sql, "LATERAL", 0).is_none() {
        return materialize(sql, database, temps, tx).await;
    }
    let named = Box::pin(returning_by_name(sql, database)).await?;
    let sql = named.as_deref().unwrap_or(sql);
    if !deletes {
        return Box::pin(materialize(sql, database, temps, tx)).await;
    }
    let Some(read) = using_as_from(sql) else { return Err("LATERAL outside a FROM list is not supported yet".to_string()) };
    match Box::pin(materialize(&read, database, temps, tx)).await? {
        Some(done) => match from_as_using(&done) {
            Some(done) => Ok(Some(done)),
            None => Err("a LATERAL item in this DELETE is not supported yet".to_string()),
        },
        None => Ok(None),
    }
}

/// `DELETE FROM t USING a, b …` as `DELETE t FROM a, b …`, whose list the
/// readers here find where an `UPDATE`'s is ([`from_as_using`] is the way
/// back).
fn using_as_from(sql: &str) -> Option<String> {
    let from = find_keyword(sql, "FROM", 0)?;
    let using = find_keyword(sql, "USING", from)?;
    Some(format!("DELETE {} FROM{}", sql[from + "FROM".len()..using].trim(), &sql[using + "USING".len()..]))
}

fn from_as_using(sql: &str) -> Option<String> {
    let from = find_keyword(sql, "FROM", 0)?;
    Some(format!("DELETE FROM {} USING{}", sql["DELETE".len()..from].trim(), &sql[from + "FROM".len()..]))
}

/// The write `sql` with each `*` of its `RETURNING` that shows a `LATERAL`
/// item as columns by name; `None` where it has none.
async fn returning_by_name(sql: &str, database: &Arc<Database>) -> Result<Option<String>, String> {
    let Some((body, list)) = crate::core::rql::lexer_ir::returning_split(sql) else { return Ok(None) };
    if !list.contains('*') {
        return Ok(None);
    }
    // The list as that of a query over what the write reads.
    let Some(mut query) = crate::core::rql::executor::joined_returning_select(sql) else { return Ok(None) };
    let Some(from) = find_keyword(&query, "FROM", 0) else { return Ok(None) };
    if let Some((named, _)) = named_stars(&query, from, query.len()) {
        query = named;
    }
    let mut at = 0;
    while let Some(lateral) = find_keyword(&query, "LATERAL", at) {
        let item = qualify_outer_columns(&query, &parse_item(&query, lateral)?, database).await?;
        let every = every_outer_reference(&query, &item)?;
        at = lateral + "LATERAL".len();
        if every.is_empty() || !selects_star(&query, &item) {
            continue;
        }
        let named = star_as_columns(&query, &item, &every, database).await?;
        let moved = named.as_ref().map_or(0, |named| named.len() - query.len());
        let shown = Item { start: item.start + moved, ..item };
        query = named.unwrap_or(query);
        if selects_star(&query, &shown) {
            return Err(format!("RETURNING * over the LATERAL item {} is not supported yet; name the columns", shown.alias));
        }
        at += moved;
    }
    let Some(from) = find_keyword(&query, "FROM", 0) else { return Ok(None) };
    Ok(Some(format!("{} RETURNING {}", body.trim_end(), query["SELECT".len()..from].trim())))
}

/// The statement with each `*` alone in its select list as one `x.*` for each
/// relation of the `FROM` list, in the order written; `None` when it has no
/// such `*`, or its relations are joined by `USING` or `NATURAL`, whose
/// columns come once and first (`join_using` writes that list).
fn star_by_relation(sql: &str) -> Option<String> {
    let from = find_keyword(sql, "FROM", 0)?;
    let clause = sql.get(from + "FROM".len()..clause_end_of_from(sql))?;
    if ["USING", "NATURAL"].iter().any(|w| find_keyword(clause, w, 0).is_some()) {
        return None;
    }
    let mut stars: Vec<String> = Vec::new();
    for relation in crate::core::rql::join_write::source_relations(clause) {
        if relation.written.is_empty() {
            return None;
        }
        stars.push(format!("{}.*", relation.written));
    }
    if stars.is_empty() {
        return None;
    }
    let head = &sql[..from];
    let select = head.trim_start();
    if !crate::core::sql_scan::starts_with_keyword(select, "SELECT") {
        return None;
    }
    let list = crate::core::rql::cte::without_set_quantifier(&select["SELECT".len()..]);
    let items = crate::core::sql_scan::split_top_level(list, b',');
    if !items.iter().any(|item| *item == "*") {
        return None;
    }
    let stars = stars.join(", ");
    let shown: Vec<&str> = items.into_iter().map(|item| if item == "*" { stars.as_str() } else { item }).collect();
    Some(format!("{} {} {}", head[..head.len() - list.len()].trim_end(), shown.join(", "), &sql[from..]))
}

/// Whether the statement's select list shows every column with `*`: over a
/// materialised item it would show the keys too.
fn selects_star(sql: &str, item: &Item) -> bool {
    let Some(from) = find_keyword(&sql[..item.start], "FROM", 0) else { return false };
    let list = &sql[..from];
    let mut depth = 0usize;
    let bytes = list.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                continue;
            }
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'*' if depth == 0 => {
                let before = list[..i].trim_end();
                let star = before.ends_with(',')
                    || before.to_ascii_uppercase().ends_with("SELECT")
                    || before.to_ascii_uppercase().ends_with("DISTINCT")
                    || before.to_ascii_lowercase().ends_with(&format!("{}.", item.alias.to_ascii_lowercase()))
                    || before.to_ascii_lowercase().ends_with(&format!("\"{}\".", item.alias.to_ascii_lowercase()));
                if star {
                    return true;
                }
            }
            _ => {}
        }
        i += 1;
    }
    false
}

/// Materialises every `LATERAL` item of `sql` (module docs), creating the
/// temporaries it names in `temps`, and returns the statement rewritten to
/// join them; `None` when it has none.
pub(crate) async fn materialize(
    sql: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: TxId,
) -> Result<Option<String>, String> {
    // `"d"."id"` (EF Core, SeaORM) read as `d.id`: the scans below find and
    // substitute outer references only in that spelling, and a quoted one was
    // left in the item, where `d` is unbound ("missing FROM-clause entry for
    // table d", every correlated scalar subquery an ORM sends).
    let mut current = unquote_plain_qualified(sql);
    let mut found = false;
    // Whether the outer rows were cut to the statement's LIMIT already
    // (`limited_outer`): once.
    let mut limited = false;
    // What the statement's items asked of its outer item already: a page's
    // lookup of one row with three subqueries asked which row three times,
    // and typed the same column three times.
    let mut probes: Probes = Probes::default();
    // The key of the outer item, where an item is to be run for each of its
    // rows: the copies made of it below declare none.
    let mut key: Option<(String, Vec<String>)> = None;
    // (An item with a `*` over it takes up to three rounds.)
    for index in 0..48usize {
        let Some(item) = next_item(&current) else { break };
        let item = qualify_outer_columns(&current, &item?, database).await?;
        refuse_outer_read(&current, &item)?;
        let mut item = fold_inner_join_keys(&current, item, database);
        found = true;
        let mut every = every_outer_reference(&current, &item)?;
        if let Some(body) = outer_text_on_keys(&item.body, &every, database) {
            item.body = body;
        }
        // A value that may answer otherwise each time is worked out for each
        // row, so the rows have to be told apart.
        let mut told: Option<Vec<(String, String, Vec<String>)>> = None;
        if !every.is_empty()
            && item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)
            && item.args.is_none()
            && answers_anew(&item.body, database)
            && !super::kept_rows::asks(&item.body)
            && !of_a_group(&current, &item)
        {
            // Only of the rows a LIMIT keeps, where it can be told.
            if let [(alias, relation, _)] = every.as_slice()
                && !limited
                && (row_key(relation, database).is_none() || several_joined(&current, &item))
                && let Some(first) = limited_outer(&current, alias, relation, usize::MAX)
            {
                limited = true;
                if let Some(cut) = cut_outer(first, &current, alias, relation, "", database, temps, tx).await? {
                    current = cut;
                    continue;
                }
            }
            match rows_told_apart(&current, &item, database, temps, tx).await? {
                RowsTold::Numbered(text) => {
                    current = text;
                    continue;
                }
                RowsTold::By(keys) => told = Some(keys),
                RowsTold::Not => {}
            }
        }
        match told.as_deref() {
            Some([(alias, _, columns)]) => key = Some((alias.clone(), columns.clone())),
            // Of a join, by the keys of all it joins.
            Some(all) => {
                for (alias, relation, columns) in all {
                    match every.iter_mut().find(|(name, ..)| same_name(name, alias)) {
                        Some((_, _, read)) => {
                            for column in columns {
                                if !read.iter().any(|c| c.eq_ignore_ascii_case(column)) {
                                    read.push(column.clone());
                                }
                            }
                        }
                        None => every.push((alias.clone(), relation.clone(), columns.clone())),
                    }
                }
            }
            None => {}
        }
        let own = match every.as_mut_slice() {
            [outer] => {
                if key.as_ref().is_none_or(|(alias, _)| *alias != outer.0) && answers_anew(&current, database) {
                    key = key_of_relation(&outer.1, database).map(|columns| (outer.0.clone(), columns));
                }
                let key = key.as_ref().filter(|(alias, _)| *alias == outer.0).map(|(_, columns)| columns.as_slice());
                own_to_each_row(&current, &item, outer, key.unwrap_or_default(), database)
            }
            _ => false,
        };
        // `SELECT s.*` over the item: its columns by name, so the keys it
        // is joined back on are not shown with them.
        if !every.is_empty() && selects_star(&current, &item) {
            if let Some(named) = star_as_columns(&current, &item, &every, database).await? {
                current = named;
                continue;
            }
            // `SELECT *`: every relation's columns, this item's named next.
            if let Some(spelled) = star_by_relation(&current) {
                current = spelled;
                continue;
            }
        }
        if every.len() > 1 {
            if selects_star(&current, &item) {
                return Err(format!(
                    "SELECT * over the LATERAL item {} is not supported yet; name the columns",
                    item.alias
                ));
            }
            current = over_several(&current, &item, &every, index, &mut probes, database, temps, tx).await?;
            continue;
        }
        let outer = every.pop();
        if outer.is_some() && selects_star(&current, &item) {
            return Err(format!(
                "SELECT * over the LATERAL item {} is not supported yet; name the columns",
                item.alias
            ));
        }
        let temp = crate::core::rql::cte::temp_name_for(&item.alias, &current, 200 + index);
        match &outer {
            None => {
                let built = crate::core::rql::cte::materialize_query(&item.body, &item.alias, &current, database, tx).await?;
                temps.push(built.clone());
                let renamed = rename_columns(&item, &built, database, tx).await?;
                if renamed != built {
                    temps.push(renamed.clone());
                }
                // A subquery used as a value is one row at most.
                if item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX) && row_count(&renamed, database, tx).await? > 1 {
                    return Err("more than one row returned by a subquery used as an expression".to_string());
                }
                match as_cross_join(&item) {
                    Some(cross) => {
                        // `LEFT JOIN … ON true` over an item with no rows keeps
                        // every outer row with NULLs: the same item for each, so
                        // one row of NULLs, crossed, is that.
                        if item.form == Form::Left {
                            fill_one_null_row(&renamed, database, tx).await?;
                        }
                        current = rewrite(&current, &cross, &renamed, None, &[]);
                    }
                    None => current = rewrite(&current, &item, &renamed, None, &[]),
                }
            }
            Some(outer) => {
                let (alias, relation, columns) = outer;
                // (As a text that names it, for the copies.)
                let carried: String = key
                    .iter()
                    .filter(|(of, _)| of == alias)
                    .flat_map(|(_, columns)| columns.iter().map(|k| format!(" {alias}.{k}")))
                    .collect();
                // The distinct outer values, as text: what is substituted and
                // what the keys are.
                let key_query = format!(
                    "SELECT DISTINCT {} FROM {relation} {alias}",
                    columns.iter().map(|c| distinct_key(database, relation, alias, c)).collect::<Vec<_>>().join(", ")
                );
                // A statement whose filter holds a subquery (an EXISTS) is
                // cut to the rows it keeps before anything is probed
                // (`limited_outer`): the probe would run the filter, each
                // item's copy of the outer rows again, and the statement
                // once more.
                // (Read once an item: whether it can be cut, and to what.)
                let mut cut = if limited { None } else { limited_outer(&current, alias, relation, usize::MAX) };
                if let Some(first) = cut.take_if(|cut| cut.subquery) {
                    limited = true;
                    if let Some(cut) = cut_outer(first, &current, alias, relation, &carried, database, temps, tx).await? {
                        current = cut;
                        continue;
                    }
                }
                // Only the outer rows the statement can keep need a run. The
                // item ran for every row of the outer relation: one customer
                // of a thousand cost a thousand runs.
                // The filter the probe ran with, when it did: the outer
                // item's copy below takes it too.
                let mut pushed: Option<String> = None;
                let bare = bare_outer_columns(&current, alias, relation, database);
                let filter = outer_only_filter(&current, &item, alias, &bare);
                // A statement its LIMIT may cut (`limited_outer`) is asked
                // for the rows the limit keeps and one more, not for every
                // outer value: more than it keeps is all the cut needs to
                // know, and the probe of a category's two thousand products
                // was half the statement's time once the cut was made. No
                // more than it keeps, and those are every row: the values.
                let mut known: Option<Vec<Vec<Option<String>>>> = None;
                if !limited {
                    if let Some(kept) = cut.as_ref().and_then(|cut| cut.kept).filter(|kept| *kept < MAX_TUPLES) {
                        let capped = format!(
                            "SELECT {} FROM {relation} {alias}{} LIMIT {}",
                            columns.iter().map(|c| format!("{alias}.{c}::text")).collect::<Vec<_>>().join(", "),
                            filter.as_ref().map(|filter| format!(" WHERE {filter}")).unwrap_or_default(),
                            kept + 1
                        );
                        // (Failed: asked again below, as it always was.)
                        if let Ok(rows) = probes.rows(&capped, columns.len(), database, tx).await {
                            if rows.len() > kept {
                                limited = true;
                                if let Some(first) = cut.take() {
                                    if let Some(cut) = cut_outer(first, &current, alias, relation, &carried, database, temps, tx).await? {
                                        current = cut;
                                        continue;
                                    }
                                }
                            } else {
                                let mut distinct: Vec<Vec<Option<String>>> = Vec::with_capacity(rows.len());
                                let mut seen = std::collections::HashSet::with_capacity(rows.len());
                                for row in rows {
                                    if seen.insert(row.clone()) {
                                        distinct.push(row);
                                    }
                                }
                                known = Some(distinct);
                            }
                        }
                    }
                }
                // A correlated scalar aggregate that is NULL over no rows
                // (`nulls_over_no_rows`), and one grouped query
                // (`grouped`): past the values a grouped query lists, it is
                // joined as that query (`grouped_join`), a value with no
                // group given its NULLs by the LEFT join. The outer values
                // are asked only to see whether they are that many. TPC-H
                // Q21 gathered 1.4 million order keys as text (7.8 s) to
                // learn there were more than 4,096, then joined a copy of
                // lineitem to the keyed relation on their text.
                let looks = without_own_casts(&item.body, alias, relation, columns, database);
                let direct = (item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)
                    && item.columns.is_none()
                    && item.form == Form::Left
                    && !own
                    && nulls_over_no_rows(&item.body))
                .then(|| grouped(&looks, alias, relation, columns, &[], database, true))
                .flatten();
                let lazy = direct.is_some();
                let few = if lazy { format!(" LIMIT {}", GROUPED_IN_LIST + 1) } else { String::new() };
                let mut asked_few = false;
                // The outer item joined to others, and nothing said of it
                // alone (`FROM o JOIN big b ON b.id = o.bid WHERE o.id = 7`):
                // the join keeps few of its rows, and the item ran for each
                // of its hundred thousand (15 s for one row).
                let mut of_the_join = false;
                // And rows kept for the arguments the join gives are kept for
                // no other value of the outer item.
                if (known.is_none() && filter.is_none() || super::kept_rows::asks(&item.body)) && !lazy {
                    if let Some(values) = values_of_the_join(&current, &item, alias, columns, &mut probes, database, tx).await? {
                        known = Some(values);
                        of_the_join = true;
                    }
                }
                let tuples = match (known, filter) {
                    (Some(tuples), filter) => {
                        pushed = filter;
                        tuples
                    }
                    (None, Some(filter)) => match probes.rows(&format!("{key_query} WHERE {filter}{few}"), columns.len(), database, tx).await {
                        Ok(tuples) => {
                            pushed = Some(filter);
                            asked_few = lazy;
                            tuples
                        }
                        // Read as written it failed; every outer row is
                        // still a superset of what the statement keeps.
                        Err(e) => {
                            crate::core::rql::join::cancel_reason()?;
                            // Worth a line: the statement then runs its item
                            // for every outer row.
                            log::debug!("LATERAL item {}: the narrowed probe failed ({e}); running for every outer value", item.alias);
                            asked_few = lazy;
                            probes.rows(&format!("{key_query}{few}"), columns.len(), database, tx).await?
                        }
                    },
                    (None, None) => {
                        asked_few = lazy;
                        probes.rows(&format!("{key_query}{few}"), columns.len(), database, tx).await?
                    }
                };
                // A filter that keeps many of them, where a join may keep few.
                let tuples = if !of_the_join && !lazy && pushed.is_some() && tuples.len() > ASK_THE_JOIN {
                    match values_of_the_join(&current, &item, alias, columns, &mut probes, database, tx).await? {
                        Some(fewer) => fewer,
                        None => tuples,
                    }
                } else {
                    tuples
                };
                // Only the first of more values than a grouped query lists:
                // the rest are not known, and the item is joined as its
                // grouped query below.
                let incomplete = asked_few && tuples.len() > GROUPED_IN_LIST;
                // More outer values than the statement's LIMIT keeps rows:
                // the rows it keeps first, the items for those (the item is
                // read again, over them).
                if !limited {
                    if let Some(first) = cut.take_if(|cut| cut.kept.is_some_and(|kept| incomplete || tuples.len() > kept)) {
                        limited = true;
                        if let Some(cut) = cut_outer(first, &current, alias, relation, &carried, database, temps, tx).await? {
                            current = cut;
                            continue;
                        }
                    }
                }
                #[cfg(test)]
                test_hooks::record_runs(relation, tuples.len());
                if let Some(grouped) = direct.as_deref().filter(|_| incomplete && item.form == Form::Left && item.on.is_some()) {
                    // Only the groups of the keys the statement can keep
                    // (`joined_outer_keys`), when it says which.
                    let narrowed = joined_outer_keys(&current, &item, alias, &columns[0], database)
                        .and_then(|keys| grouped_body(&looks, alias, columns, Some(&[keys]), true))
                        .map(|(sql, _)| sql);
                    #[cfg(test)]
                    if narrowed.is_some() {
                        test_hooks::record_narrowed(alias);
                    }
                    let grouped = narrowed.as_deref().unwrap_or(grouped);
                    // A relation, as the join reads relations only here.
                    let built = crate::core::rql::cte::materialize_query(grouped, &item.alias, &current, database, tx).await?;
                    temps.push(built.clone());
                    if let Some(joined) = grouped_join(&current, &item, &built, alias, columns) {
                        #[cfg(test)]
                        test_hooks::record_grouped_join(alias);
                        current = joined;
                        continue;
                    }
                }
                // Not joined so: every outer value, as before.
                let tuples = if incomplete {
                    let every = match &pushed {
                        Some(filter) => format!("{key_query} WHERE {filter}"),
                        None => key_query.clone(),
                    };
                    probes.rows(&every, columns.len(), database, tx).await?
                } else {
                    tuples
                };
                // A correlated scalar aggregate keyed on its outer columns:
                // one grouped query for every value (`grouped_body`).
                let grouped_batch = (item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)
                    && item.columns.is_none()
                    && !own
                    && (2..=MAX_GROUPED_TUPLES).contains(&tuples.len()))
                .then(|| grouped(&looks, alias, relation, columns, &tuples, database, false))
                .flatten();
                let types = probes.types(database, alias, relation, columns).await?;
                // A row whose outer item matched nothing in a join before
                // this one has its NULLs, which no row of the item's
                // relation gives: joined back on the keys it finds no row,
                // which is right only where the item over NULLs has none, or
                // is a NULL a `LEFT` join gives as well. `count(*)` is 0.
                let padded = may_be_padded(&current, item.start, alias);
                // The join's own rows have no other value: the copy of the
                // outer item needs none (`key_list`). Not where a row of it
                // left out would be read as one that matched nothing.
                if of_the_join && !padded && pushed.is_none() {
                    pushed = key_list(alias, columns, &types, &tuples);
                }
                let mut tuples = tuples;
                // A scalar subquery's one value there is known: the
                // statement reads it where the outer item is not (`read_where`)
                // and the join stays one on keys. An aggregate that is NULL
                // over no rows, on an equality, is NULL there.
                let scalar = item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)
                    && item.form == Form::Left
                    && item.columns.is_none();
                let over_nulls = match (padded && scalar, lazy) {
                    (false, _) => None,
                    (true, true) => Some(Vec::new()),
                    (true, false) => values_over_nulls(&item, outer, &current, database, temps, tx).await?,
                };
                let null_matches = padded && over_nulls.is_none() && {
                    let body = null_body(database, &item, outer).await?;
                    let built = crate::core::rql::cte::materialize_query(&body, &item.alias, &current, database, tx).await?;
                    temps.push(built.clone());
                    let labels = crate::core::rql::cte::relation_labels(&built, database).unwrap_or_default();
                    let kept = item.form == Form::Left && item.on.as_ref().is_some_and(|(on, _)| trivial_condition(on));
                    let rows = row_count(&built, database, tx).await?;
                    let nulls = kept && rows == 1 && !labels.is_empty() && {
                        let given: Vec<String> =
                            labels.iter().map(|l| format!("\"{}\" IS NOT NULL", l.trim_matches('"').replace('"', "\"\""))).collect();
                        let query = format!("SELECT * FROM {built} WHERE {}", given.join(" OR "));
                        crate::core::rql::executor::run_query_rows_scaled(&query, database, tx).await?.0.is_empty()
                    };
                    rows > 0 && !nulls
                };
                if null_matches && !tuples.iter().any(|tuple| tuple.iter().all(Option::is_none)) {
                    tuples.push(vec![None; columns.len()]);
                }
                let tuples = tuples;
                // One distinct tuple of the outer values it reads: every
                // outer row the statement can keep has it, so the item is
                // the same rows for each: a constant, built once and joined
                // as an item that reads nothing outside is. No keyed
                // relation, no key expression to join on, and so no copy of
                // the outer item to carry one: a point lookup with a
                // select-list subquery paid 4 ms for those, where the
                // lookup and the subquery take 0.14 ms each.
                if let [tuple] = tuples.as_slice()
                    && (!padded || over_nulls.is_some() || tuple.iter().all(Option::is_none))
                {
                    let constants: Vec<String> = tuple
                        .iter()
                        .zip(&types)
                        .map(|(v, t)| match v {
                            Some(v) => format!("CAST({} AS {t})", quote(v)),
                            None => format!("CAST(NULL AS {t})"),
                        })
                        .collect();
                    let constant = Item { body: substitute(&item.body, alias, columns, &constants), ..item.clone() };
                    let built =
                        crate::core::rql::cte::materialize_query(&constant.body, &constant.alias, &current, database, tx).await?;
                    temps.push(built.clone());
                    let renamed = rename_columns(&constant, &built, database, tx).await?;
                    if renamed != built {
                        temps.push(renamed.clone());
                    }
                    let scalar = item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX);
                    let cross = as_cross_join(&constant);
                    // Its rows counted once, for both: a correlated scalar
                    // subquery's item is one row at most (PostgreSQL's
                    // 21000), and a `LEFT … ON true` over none keeps the
                    // outer rows with NULLs.
                    if scalar || (cross.is_some() && item.form == Form::Left) {
                        let rows = row_count(&renamed, database, tx).await?;
                        if scalar && rows > 1 {
                            return Err("more than one row returned by a subquery used as an expression".to_string());
                        }
                        if rows == 0 && cross.is_some() && item.form == Form::Left {
                            insert_null_row(&renamed, database, tx).await?;
                        }
                    }
                    #[cfg(test)]
                    test_hooks::record_constant(alias);
                    current = match cross {
                        Some(cross) => rewrite(&current, &cross, &renamed, None, &[]),
                        None => rewrite(&current, &constant, &renamed, None, &[]),
                    };
                    if let Some(others) = &over_nulls
                        && let Some(known) = tuple.iter().position(Option::is_some)
                    {
                        let there = format!("{alias}.{} IS NOT NULL", columns[known]);
                        current = read_where(&current, &item.alias, &there, others, true);
                    }
                    continue;
                }
                let described = null_body(database, &item, outer).await?;
                // A first-row item (`… ORDER BY … LIMIT 1`) joined to the
                // outer item on one column: asked once for every outer
                // value (`batched_body`), not once a value.
                let batch = (item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)
                    && item.columns.is_none()
                    && columns.len() == 1
                    && (2..=BATCH_TUPLES).contains(&tuples.len()))
                .then(|| batched(&looks, alias, relation, &columns[0], &tuples, database))
                .flatten();
                let scalar = item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX);
                let ready = if batch.is_none() && grouped_batch.is_none() && columns.len() == 1 && tuples.len() > 1 && !super::kept_rows::asks(&looks) {
                    Box::pin(looked_up(&looks, alias, relation, &columns[0], &tuples, scalar, database, tx)).await?
                } else {
                    None
                };
                let keys: Vec<Vec<String>> = tuples.iter().map(|t| t.iter().map(|v| key_of(v.as_deref())).collect()).collect();
                // Written when it is run: there may be millions.
                let body_of = |at: usize| {
                    let constants: Vec<String> = tuples[at]
                        .iter()
                        .zip(&types)
                        .map(|(v, t)| match v {
                            Some(v) => format!("CAST({} AS {t})", quote(v)),
                            None => format!("CAST(NULL AS {t})"),
                        })
                        .collect();
                    substitute(&item.body, alias, columns, &constants)
                };
                let ready = if ready.is_none() && batch.is_none() && grouped_batch.is_none() && !super::kept_rows::asks(&item.body) {
                    let outers = std::slice::from_ref(outer);
                    Box::pin(asked_together(&item.body, outers, &types, &tuples, &keys, &body_of, scalar, database, tx)).await?
                } else {
                    ready
                };
                let is_ready = ready.is_some();
                let labels = item.columns.clone();
                let batched = crate::core::rql::cte::build_keyed_relation(
                    &described,
                    &temp,
                    labels.as_deref(),
                    &keys,
                    &body_of,
                    ready,
                    batch.as_ref().map(|(body, cap)| (body.as_str(), *cap)),
                    grouped_batch.as_deref(),
                    columns.len(),
                    &item.alias,
                    database,
                    tx,
                    temps,
                )
                .await?;
                #[cfg(test)]
                if batched && !is_ready {
                    test_hooks::record_batched(alias);
                }
                #[cfg(not(test))]
                let _ = is_ready;
                // A correlated scalar subquery's item (`rql::correlated`): one
                // row at most per outer value, or PostgreSQL's 21000.
                // Asked at once, the relation kept the first row of each key
                // already (`fill_keyed_relation`): one each by construction,
                // and the check below was a second pass over it (3 s of
                // Q21's).
                if item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX) && !batched {
                    let keys = (1..=columns.len()).map(|n| format!("__lat_k{n}")).collect::<Vec<_>>().join(" || '|' || ");
                    let counts = text_rows(
                        &format!("SELECT count(*), count(DISTINCT {keys}) FROM {temp}"),
                        2,
                        database,
                        tx,
                    )
                    .await?;
                    if let Some([Some(all), Some(distinct)]) = counts.first().map(|r| [r[0].clone(), r[1].clone()]) {
                        if all != distinct {
                            return Err("more than one row returned by a subquery used as an expression".to_string());
                        }
                    }
                }
                let keyed: Vec<(&str, &str)> = columns.iter().map(|c| (alias.as_str(), c.as_str())).collect();
                current = rewrite_keyed(&current, &item, &temp, &keyed, &|_| null_matches, &|_, column| {
                    is_collated(database, relation, column)
                });
                if let Some(others) = &over_nulls {
                    let there = format!("{}.__lat_k1 IS NOT NULL", item.alias);
                    current = read_where(&current, &item.alias, &there, others, false);
                }
                // The keys are expressions over the outer item, which a join
                // takes as a derived column (`join_on`). The executor's own
                // pass ran before this relation existed.
                // (With the hidden columns a copy carries: a time column's
                // 100 ns digit, read by name beside it.)
                let columns_of = |name: &str| crate::core::rql::cte::relation_labels_carried(name, database);
                let strength_of = |table: &str, column: &str| join_on::strength_in(database, table, column);
                if let Some(joined) = join_on::rewrite_with(&current, &columns_of, &strength_of) {
                    current = joined;
                }
                // That derived table, materialised now: the next item may
                // join to it, and `join_on` reads relations only.
                for _ in 0..16usize {
                    let Some((start, end, inner, derived)) = crate::core::rql::cte::next_derived_table(&current) else {
                        break;
                    };
                    // The outer item, copied to carry its join key: only the
                    // rows the statement can keep, by the filter its probe
                    // ran with. Every row was copied: with one product in
                    // four kept of 10,900 (59 columns each) the copy was
                    // 4.7 s an item, where the probe took 29 ms.
                    // And only the columns the statement reads: a table of
                    // 59 columns was copied whole to answer four of them,
                    // once an item, and typing and filling that copy was a
                    // third of the statement's time.
                    let copy = copies_only(&inner, &derived, alias);
                    let inner = match copy.then(|| pruned_copy(&inner, alias, &current[..start], &format!("{}{carried}", &current[end..]))).flatten() {
                        Some(pruned) => {
                            #[cfg(test)]
                            test_hooks::record_pruned_copy(alias);
                            pruned
                        }
                        None => inner,
                    };
                    let inner = match &pushed {
                        Some(filter) if copy => {
                            #[cfg(test)]
                            test_hooks::record_narrowed_copy(alias);
                            format!("{inner} WHERE {filter}")
                        }
                        _ => inner,
                    };
                    let built = crate::core::rql::cte::materialize_query(&inner, &derived, &current, database, tx).await?;
                    temps.push(built.clone());
                    current = crate::core::rql::cte::with_relation_at(&current, start, end, &built, &derived);
                }
            }
        }
    }
    Ok(found.then_some(current))
}

/// An item that reads columns of two or more of the items before it
/// (`WHERE NOT EXISTS (… x.id = a.id AND x.org = b.id + 5)` under `a JOIN b`,
/// a select-list subquery over both): it was refused ("a LATERAL item
/// reading two of the items before it").
///
/// Run as an item over one outer item is, with the outer rows the join of
/// the items before it: once for each distinct tuple of the values it reads
/// of them, its rows tagged with those values as keys, and joined back on
/// every key. None of the shortcuts an item over one outer item has (the
/// grouped query, the batch, the cut to a LIMIT): each distinct tuple is one
/// run.
#[allow(clippy::too_many_arguments)]
async fn over_several(
    current: &str,
    item: &Item,
    outers: &[(String, String, Vec<String>)],
    index: usize,
    probes: &mut Probes,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: TxId,
) -> Result<String, String> {
    // The items before it, as they are joined: the tuples the statement can
    // pair the item's rows with are the tuples that join produces.
    let from = find_keyword(&current[..item.start], "FROM", 0)
        .ok_or_else(|| format!("the LATERAL item {} has no FROM item before it", item.alias))?;
    let source = current[from + "FROM".len()..item.start].trim();
    let keyed: Vec<(&str, &str)> =
        outers.iter().flat_map(|(alias, _, columns)| columns.iter().map(move |c| (alias.as_str(), c.as_str()))).collect();
    let key_query = format!(
        "SELECT DISTINCT {} FROM {source}",
        outers
            .iter()
            .flat_map(|(alias, relation, columns)| columns.iter().map(move |c| distinct_key(database, relation, alias, c)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    // Only of the rows the statement's own conditions keep.
    let kept = kept_rows_before(current, item, database).filter(|kept| !kept.terms.is_empty());
    let narrowed = match kept {
        Some(kept) => match probes.rows(&format!("{key_query} WHERE {}", kept.terms.join(" AND ")), keyed.len(), database, tx).await {
            Ok(tuples) => Some(tuples),
            // (Failed: asked of every row, as it always was.)
            Err(_) => {
                crate::core::rql::join::cancel_reason()?;
                None
            }
        },
        None => None,
    };
    let tuples = match narrowed {
        Some(tuples) => tuples,
        None => probes.rows(&key_query, keyed.len(), database, tx).await?,
    };
    let mut types: Vec<String> = Vec::with_capacity(keyed.len());
    for (alias, relation, columns) in outers {
        types.extend(probes.types(database, alias, relation, columns).await?);
    }
    // The body with each outer item's columns replaced in turn. A constant
    // is a quoted literal under a cast, which a later turn reads past.
    let with = |constants: &[String]| {
        let mut body = item.body.clone();
        let mut at = 0;
        for (alias, _, columns) in outers {
            body = substitute(&body, alias, columns, &constants[at..at + columns.len()]);
            at += columns.len();
        }
        body
    };
    let nulls: Vec<String> = types.iter().map(|t| format!("CAST(NULL AS {t})")).collect();
    let described = with(&nulls);
    let keys: Vec<Vec<String>> = tuples.iter().map(|t| t.iter().map(|v| key_of(v.as_deref())).collect()).collect();
    let body_of = |at: usize| {
        let constants: Vec<String> = tuples[at]
            .iter()
            .zip(&types)
            .map(|(v, t)| match v {
                Some(v) => format!("CAST({} AS {t})", quote(v)),
                None => format!("CAST(NULL AS {t})"),
            })
            .collect();
        with(&constants)
    };
    let scalar = item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX);
    let ready = if super::kept_rows::asks(&item.body) {
        None
    } else {
        Box::pin(asked_together(&item.body, outers, &types, &tuples, &keys, &body_of, scalar, database, tx)).await?
    };
    let temp = crate::core::rql::cte::temp_name_for(&item.alias, current, 200 + index);
    crate::core::rql::cte::build_keyed_relation(
        &described,
        &temp,
        item.columns.as_deref(),
        &keys,
        &body_of,
        ready,
        None,
        None,
        keyed.len(),
        &item.alias,
        database,
        tx,
        temps,
    )
    .await?;
    // A correlated scalar subquery's item: one row at most per outer tuple,
    // or PostgreSQL's 21000.
    if item.alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX) {
        let keys = (1..=keyed.len()).map(|n| format!("__lat_k{n}")).collect::<Vec<_>>().join(" || '|' || ");
        let counts = text_rows(&format!("SELECT count(*), count(DISTINCT {keys}) FROM {temp}"), 2, database, tx).await?;
        if let Some([Some(all), Some(distinct)]) = counts.first().map(|r| [r[0].clone(), r[1].clone()])
            && all != distinct
        {
            return Err("more than one row returned by a subquery used as an expression".to_string());
        }
    }
    // The NULLs of a row that matched nothing are among the tuples, where
    // there is one: only then does the join look for them.
    let null_of = |alias: &str| {
        let own: Vec<usize> = (0..keyed.len()).filter(|&n| keyed[n].0 == alias).collect();
        tuples.iter().any(|tuple| own.iter().all(|&n| tuple.get(n).is_some_and(Option::is_none)))
    };
    let padded = |alias: &str| null_of(alias) && may_be_padded(current, item.start, alias);
    let collated = |alias: &str, column: &str| {
        outers.iter().any(|(name, relation, _)| name == alias && is_collated(database, relation, column))
    };
    let mut current = rewrite_keyed(current, item, &temp, &keyed, &padded, &collated);
    // The keys are expressions over the outer items, which a join takes as
    // derived columns (`join_on`), each materialised as the join reads
    // relations only.
    let columns_of = |name: &str| crate::core::rql::cte::relation_labels_carried(name, database);
    let strength_of = |table: &str, column: &str| join_on::strength_in(database, table, column);
    if let Some(joined) = join_on::rewrite_with(&current, &columns_of, &strength_of) {
        current = joined;
    }
    for _ in 0..16usize {
        let Some((start, end, inner, derived)) = crate::core::rql::cte::next_derived_table(&current) else {
            break;
        };
        let built = crate::core::rql::cte::materialize_query(&inner, &derived, &current, database, tx).await?;
        temps.push(built.clone());
        current = crate::core::rql::cte::with_relation_at(&current, start, end, &built, &derived);
    }
    Ok(current)
}

/// The statement `current` with its outer item replaced by a copy of the
/// rows `cut` keeps, built here and named in `temps`. `carried`: columns the
/// copy has beside those the statement reads, as a text that names them.
#[allow(clippy::too_many_arguments)]
async fn cut_outer(
    cut: LimitedOuter,
    current: &str,
    alias: &str,
    relation: &str,
    carried: &str,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: TxId,
) -> Result<Option<String>, String> {
    // The columns the statement goes on to read, where that can be told;
    // whole rows otherwise. (Without the alias the copy is given, which is
    // not a read of it.)
    let after = cut.after.trim_start();
    let rest = after.strip_prefix(cut.written.as_str()).unwrap_or(after);
    if !cut.joined.is_empty() {
        // The join's rows: the copy has the columns read of each relation,
        // and the statement reads them of it.
        let labels = |name: &str| crate::core::rql::cte::relation_labels_carried(name, database);
        let Some((list, before, rest)) = joined_cut(&cut.before, rest, carried, alias, relation, &cut.joined, &labels) else {
            return Ok(None);
        };
        let body = cut.body.replacen(&format!("SELECT {}.*", cut.written), &format!("SELECT {list}"), 1);
        let built = crate::core::rql::cte::materialize_query(&body, alias, current, database, tx).await?;
        temps.push(built.clone());
        #[cfg(test)]
        test_hooks::record_limited(alias);
        return Ok(Some(format!("{before}{built} {}{rest}", cut.written)));
    }
    let outside = format!("{} {rest}{carried}", cut.before);
    let body = match needed_columns(relation, alias, &outside, database) {
        Some(list) => cut.body.replacen(&format!("SELECT {}.*", cut.written), &format!("SELECT {list}"), 1),
        None => crate::core::rql::cte::whole_rows_with_hidden(&cut.body, database).unwrap_or(cut.body),
    };
    let built = crate::core::rql::cte::materialize_query(&body, alias, current, database, tx).await?;
    temps.push(built.clone());
    #[cfg(test)]
    test_hooks::record_limited(alias);
    Ok(Some(format!("{}{built}{}", cut.before, cut.after)))
}

/// A cut ([`limited_outer`]) whose outer item is joined to other tables:
/// the copy's select list, and the statement's text before and after the
/// copy, reading of the copy what it read of each table.
///
/// ```text
/// SELECT a.x, b.y, __cs0.__v FROM t a JOIN u b ON b.id = a.u LEFT JOIN LATERAL (…) __cs0 ON true
///     WHERE b.z = 1 ORDER BY a.x, b.id LIMIT 10
/// SELECT a.x, a.rdbj0_y AS "y", __cs0.__v FROM <copy> a LEFT JOIN LATERAL (…) __cs0 ON true ORDER BY a.x, a.rdbj0_id
///     <copy>: SELECT "a"."x", "a"."id", "b"."y" AS "rdbj0_y", "b"."id" AS "rdbj0_id" FROM t a JOIN u b ON b.id = a.u
///             WHERE b.z = 1 ORDER BY a.x, b.id LIMIT 10
/// ```
///
/// The join and the `WHERE` decide rows and the items do not, so the rows
/// the limit keeps are the join's: EF Core's category page (products joined
/// to their category, a first-image subquery in the list, `TOP 9`) ran the
/// subquery for each of the two thousand products of the category, 432 ms
/// against SQL Server's 40.
///
/// `None`, the statement then left as written, unless every read of a
/// joined table outside the join is one this can move:
/// - each table is read by `alias.column` only: no whole row, no `*`, no
///   `NATURAL` join in a subquery, no quoted column that needs its quotes;
/// - none of its columns is named bare outside the join (it may be the
///   table's, and the copy has it under another name);
/// - a select item that reads one has a name of its own, or is the column
///   alone (which keeps the column's name).
fn joined_cut(
    before: &str,
    rest: &str,
    carried: &str,
    alias: &str,
    relation: &str,
    joined: &[(String, String)],
    labels: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Option<(String, String, String)> {
    let outside = format!("{before} {rest}{carried}");
    if may_read_unnamed(&outside, alias) {
        return None;
    }
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    // A hidden column is read as a value: not a select item by its name.
    let item = |owner: &str, column: &str, name: &str| {
        if crate::core::rql::nullable::is_hidden(column) {
            format!("CAST({}.{} AS smallint) AS {}", quoted(owner), quoted(column), quoted(name))
        } else if column == name {
            format!("{}.{}", quoted(owner), quoted(column))
        } else {
            format!("{}.{} AS {}", quoted(owner), quoted(column), quoted(name))
        }
    };
    let own = labels(relation)?;
    let mut list: Vec<String> = own.iter().filter(|c| names_word(&outside, c)).map(|c| item(alias, c, c)).collect();
    if list.is_empty() {
        return None;
    }
    let references = qualified_references(&outside);
    // Each joined table's columns read outside the join, and the name each
    // has in the copy.
    let mut mappings: Vec<(&str, Vec<(String, String)>)> = Vec::with_capacity(joined.len());
    for (index, (name, table)) in joined.iter().enumerate() {
        if may_read_unnamed(&outside, name) {
            return None;
        }
        let columns = labels(table)?;
        if columns.iter().any(|c| names_bare(&outside, c)) {
            return None;
        }
        let mut mapping: Vec<(String, String)> = Vec::new();
        for (_, column) in references.iter().filter(|(qualifier, _)| same_name(qualifier, name)) {
            // By its exact spelling first: two columns may differ in case.
            let real = columns.iter().find(|c| *c == column).or_else(|| columns.iter().find(|c| c.eq_ignore_ascii_case(column)))?;
            let carried = format!("rdbj{index}_{}", real.to_ascii_lowercase());
            if own.iter().any(|c| c.eq_ignore_ascii_case(&carried)) || mapping.iter().any(|(_, other)| *other == carried) {
                return None;
            }
            list.push(item(name, real, &carried));
            mapping.push((column.clone(), carried));
        }
        mappings.push((name.as_str(), mapping));
    }
    // The select list: a joined table's column alone keeps its name.
    let mut before = relabelled(before, alias, &mappings)?;
    let mut rest = rest.to_string();
    for (name, mapping) in &mappings {
        before = replace_qualified(&before, name, alias, mapping);
        rest = replace_qualified(&rest, name, alias, mapping);
        // A read left as it was (`b."Mixed Case"`) has no table to be of.
        if names_word(&before, name) || names_word(&rest, name) {
            return None;
        }
    }
    Some((list.join(", "), before, rest))
}

/// `before` (`SELECT <list> FROM `) with each item that is a joined table's
/// column alone named as that column ([`joined_cut`]); `None` when an item
/// that reads one neither is that nor has a name of its own.
fn relabelled(before: &str, alias: &str, mappings: &[(&str, Vec<(String, String)>)]) -> Option<String> {
    let lead = before.len() - before.trim_start().len();
    if !word_at(before, lead, "SELECT") {
        return None;
    }
    let from = find_keyword(before, "FROM", 0)?;
    let list_at = lead + "SELECT".len();
    let mut changed = false;
    let mut out: Vec<String> = Vec::new();
    for entry in crate::core::sql_scan::split_top_level(before.get(list_at..from)?, b',') {
        let text = entry.trim();
        let references = qualified_references(text);
        let owner = |qualifier: &str| mappings.iter().find(|(name, _)| same_name(qualifier, name));
        if !references.iter().any(|(qualifier, _)| owner(qualifier).is_some()) {
            out.push(text.to_string());
            continue;
        }
        let named = match crate::core::rql::lexer_query::null_test_item(text) {
            Some((_, name)) => name.is_some(),
            None => crate::core::rql::join::split_expr_alias(text).1.is_some(),
        };
        if named {
            out.push(text.to_string());
            continue;
        }
        let [(qualifier, column)] = references.as_slice() else {
            return None;
        };
        if text.split_once('.').is_none_or(|(q, c)| q != qualifier || c != column) {
            return None;
        }
        let (_, mapping) = owner(qualifier)?;
        let (_, carried) = mapping.iter().find(|(c, _)| c.eq_ignore_ascii_case(column))?;
        out.push(format!("{alias}.{carried} AS \"{column}\""));
        changed = true;
    }
    if !changed {
        return Some(before.to_string());
    }
    Some(format!("{}SELECT {} {}", &before[..lead], out.join(", "), &before[from..]))
}

/// Whether `name` is read in `text` as a bare column: not `x.name`, not a
/// name being given (`AS name`), not a type (`::name`), not a call. Outside
/// string literals; a name that is not one word is looked for as text.
fn names_bare(text: &str, name: &str) -> bool {
    let (bytes, word) = (text.as_bytes(), name.as_bytes());
    if word.is_empty() || !word.iter().all(|b| is_word(*b)) {
        return text.contains(name);
    }
    let wide = |b: u8| is_word(b) || b >= 0x80;
    let mut at = 0usize;
    while at + word.len() <= bytes.len() {
        if bytes[at] == b'\'' {
            at = crate::core::sql_scan::quoted_end(bytes, at, b'\'').max(at + 1);
            continue;
        }
        let end = at + word.len();
        if bytes[at..end].eq_ignore_ascii_case(word) && (at == 0 || !wide(bytes[at - 1])) && bytes.get(end).is_none_or(|b| !wide(*b)) {
            let quoted = at > 0 && bytes[at - 1] == b'"' && bytes.get(end) == Some(&b'"');
            let lead = text[..at - usize::from(quoted)].trim_end();
            let tail = text[end + usize::from(quoted)..].trim_start();
            let given = {
                let start = lead.char_indices().rev().find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |(p, c)| p + c.len_utf8());
                lead[start..].eq_ignore_ascii_case("AS")
            };
            let qualified = text[..at - usize::from(quoted)].ends_with('.');
            if !(qualified || given || lead.ends_with("::") || (!quoted && tail.starts_with('('))) {
                return true;
            }
            at = end;
            continue;
        }
        at += 1;
    }
    false
}

/// A statement cut to the rows its `LIMIT` keeps ([`limited_outer`]): the
/// query of those rows, and the statement around the relation they are
/// copied to (`before`, the relation's name, `after`).
struct LimitedOuter {
    /// `SELECT <written>.* FROM …`.
    body: String,
    /// The outer item's alias as the statement spells it.
    written: String,
    /// Whether the statement's `WHERE` holds a subquery.
    subquery: bool,
    /// The rows its `LIMIT` and `OFFSET` keep, when it has a limit.
    kept: Option<usize>,
    before: String,
    after: String,
    /// The relations joined to the outer item, each alias and its table:
    /// the copy is of the join's rows ([`joined_cut`]).
    joined: Vec<(String, String)>,
}

/// `sql`, whose select-list subqueries are `LATERAL` items over the outer
/// item `alias` (`relation`), as the same statement over the rows its
/// `LIMIT` keeps, when its items would run for more outer values (`tuples`)
/// than that:
///
/// ```text
/// SELECT a.x, __cs0.__v FROM t a LEFT JOIN LATERAL (…) __cs0 ON true WHERE w ORDER BY a.x LIMIT 10
/// SELECT a.x, __cs0.__v FROM <copy> a LEFT JOIN LATERAL (…) __cs0 ON true ORDER BY a.x
///     <copy>: SELECT a.* FROM t a WHERE w ORDER BY a.x LIMIT 10
/// ```
///
/// A correlated scalar subquery's item is a value per outer row: it
/// neither adds a row nor drops one (one row at most, 21000 otherwise), so
/// which rows the limit keeps is the outer item's, its `WHERE`'s and its
/// `ORDER BY`'s to decide. Read as written, the items ran for every outer
/// value the `WHERE` kept before the limit dropped all but ten: EF Core's
/// related-items query with a tag most products carry ran its two
/// subqueries hundreds of times for ten rows (330 ms against SQL Server's
/// 7). Decided here, by the count, so a lookup of one row pays for no copy.
///
/// `None` unless all of this holds:
/// - the `FROM` is the outer item, then inner and left joins to tables,
///   then correlated scalar items only (`LEFT JOIN LATERAL (…) __csN ON
///   true`). A join decides rows, so the copy is of the join's
///   ([`joined_cut`], which may still leave the statement as written); a
///   join to anything else, or of another kind, is not cut;
/// - the select list has no `DISTINCT`, aggregate or window, and the
///   statement no `GROUP BY`, `HAVING`, `WINDOW`, `FETCH`, locking clause or
///   set operation: their rows are not the outer item's;
/// - the `WHERE` reads no item's value (a subquery of its own was made one)
///   and holds no parameter;
/// - the `ORDER BY` is qualified columns of the outer item or of a joined
///   table: an output name or an ordinal may be an item's value;
/// - `LIMIT` and `OFFSET` are integers, and `tuples` is more than their sum;
///   or the `WHERE` holds a subquery, with a `LIMIT` or without: an
///   `EXISTS` there was run by each item's probe and again by each item's
///   copy of the outer rows, where the copy made here runs it once and
///   everything after reads the rows it kept.
fn limited_outer(sql: &str, alias: &str, relation: &str, tuples: usize) -> Option<LimitedOuter> {
    use crate::core::rql::correlated::ALIAS_PREFIX;
    let lead = sql.len() - sql.trim_start().len();
    if !word_at(sql, lead, "SELECT") {
        return None;
    }
    if ["GROUP", "HAVING", "WINDOW", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(sql, w, 0).is_some()) {
        return None;
    }
    let from = find_keyword(sql, "FROM", 0)?;
    let list = sql[lead + "SELECT".len()..from].trim_start();
    if ["DISTINCT", "ALL"].iter().any(|w| word_at(list, 0, w) && list.as_bytes().get(w.len()).is_some_and(|b| !is_word(*b))) {
        return None;
    }
    if find_keyword(list, "OVER", 0).is_some() || crate::core::rql::distinct_on::calls_an_aggregate(list) {
        return None;
    }
    let from_end = clause_end_of_from(sql);
    if from_end <= from {
        return None;
    }
    // The outer item, joins to plain relations, then scalar items only.
    let source_at = from + "FROM".len();
    let source = &sql[source_at..from_end];
    let items_at = {
        let mut at = 0usize;
        loop {
            let left = find_keyword(source, "LEFT", at)?;
            let join = skip_ws(source, left + "LEFT".len());
            if word_at(source, join, "JOIN") && word_at(source, skip_ws(source, join + "JOIN".len()), "LATERAL") {
                break left;
            }
            at = left + "LEFT".len();
        }
    };
    let section = &source[..items_at];
    let joins_at = ["JOIN", "INNER", "LEFT", "CROSS", "RIGHT", "FULL", "NATURAL"]
        .iter()
        .filter_map(|w| find_keyword(section, w, 0))
        .min()
        .unwrap_or(section.len());
    let head = section[..joins_at].trim();
    let joins = section[joins_at..].trim();
    // The relations joined: `[INNER] JOIN` and `LEFT JOIN` to a table, on a
    // condition that is neither a subquery nor an item's value.
    let mut joined: Vec<(String, String)> = Vec::new();
    if !joins.is_empty() {
        if ["CROSS", "RIGHT", "FULL", "NATURAL", "USING", "LATERAL"].iter().any(|w| find_keyword(joins, w, 0).is_some())
            || joins.contains(ALIAS_PREFIX)
            || joins.contains('$')
            || names_word(joins, "SELECT")
            || crate::core::sql_scan::split_top_level(joins, b',').len() != 1
        {
            return None;
        }
        let count = {
            let (mut count, mut at) = (0usize, 0usize);
            while let Some(found) = find_keyword(joins, "JOIN", at) {
                count += 1;
                at = found + "JOIN".len();
            }
            count
        };
        let items = items_before(sql, source_at + items_at);
        if items.len() != count + 1 {
            return None;
        }
        for (name, joined_relation) in items.into_iter().skip(1) {
            let joined_relation = joined_relation.trim();
            if joined_relation.starts_with('(') || same_name(&name, alias) || joined.iter().any(|(other, _)| same_name(other, &name)) {
                return None;
            }
            joined.push((name, joined_relation.trim_matches('"').to_string()));
        }
    }
    let words: Vec<&str> = head.split_whitespace().filter(|w| !w.eq_ignore_ascii_case("AS")).collect();
    let written = match words.as_slice() {
        [name] if same_name(name.trim_matches('"'), relation) && same_name(name.trim_matches('"'), alias) => *name,
        [name, written] if same_name(name.trim_matches('"'), relation) && same_name(written.trim_matches('"'), alias) => *written,
        _ => return None,
    };
    let mut at = items_at;
    while at < source.len() {
        for word in ["LEFT", "JOIN", "LATERAL"] {
            at = skip_ws(source, at);
            if !word_at(source, at, word) {
                return None;
            }
            at += word.len();
        }
        at = skip_ws(source, at);
        if source.as_bytes().get(at) != Some(&b'(') {
            return None;
        }
        at = skip_ws(source, matching_paren(source, at)? + 1);
        let (name, after) = identifier_at(source, at)?;
        if !name.starts_with(ALIAS_PREFIX) || !name[ALIAS_PREFIX.len()..].bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        at = after;
        for word in ["ON", "true"] {
            at = skip_ws(source, at);
            if !word_at(source, at, word) || source.as_bytes().get(at + word.len()).is_some_and(|b| is_word(*b)) {
                return None;
            }
            at += word.len();
        }
        at = skip_ws(source, at);
    }
    // WHERE, ORDER BY, LIMIT / OFFSET: in that order, nothing else.
    let rest = &sql[from_end..];
    let rest = rest.trim().trim_end_matches(';').trim_end();
    if rest.contains('$') {
        return None;
    }
    let tail_at = ["LIMIT", "OFFSET"].iter().filter_map(|w| find_keyword(rest, w, 0)).min().unwrap_or(rest.len());
    let order_at = find_keyword(rest, "ORDER", 0);
    if order_at.is_some_and(|o| o > tail_at) {
        return None;
    }
    let filter = rest[..order_at.unwrap_or(tail_at)].trim();
    if !(filter.is_empty() || (word_at(filter, 0, "WHERE") && !filter.contains(ALIAS_PREFIX))) {
        return None;
    }
    let order = order_at.map(|o| rest[o..tail_at].trim()).unwrap_or_default();
    if !order.is_empty() {
        let keys = order["ORDER".len()..].trim_start();
        if !word_at(keys, 0, "BY") {
            return None;
        }
        for key in crate::core::sql_scan::split_top_level(&keys["BY".len()..], b',') {
            let mut key = key.trim();
            for suffix in [" NULLS FIRST", " NULLS LAST", " ASC", " DESC"] {
                if key.len() > suffix.len() && key.is_char_boundary(key.len() - suffix.len()) {
                    let (head, tail) = key.split_at(key.len() - suffix.len());
                    if tail.eq_ignore_ascii_case(suffix) {
                        key = head.trim_end();
                    }
                }
            }
            let (qualifier, column) = key.split_once('.')?;
            let plain = |name: &str| {
                let name = name.trim();
                let inner = name.strip_prefix('"').and_then(|n| n.strip_suffix('"')).unwrap_or(name);
                !inner.is_empty() && !inner.contains('"') && (name.starts_with('"') || inner.bytes().all(is_word))
            };
            let owner = qualifier.trim().trim_matches('"');
            if !(same_name(owner, alias) || joined.iter().any(|(name, _)| same_name(owner, name))) || !plain(qualifier) || !plain(column) {
                return None;
            }
        }
    }
    // `LIMIT n [OFFSET m]` or `OFFSET m LIMIT n`, integers; or neither.
    let tail = rest[tail_at..].trim();
    let words: Vec<&str> = tail.split_whitespace().collect();
    let kept: Option<usize> = match words.as_slice() {
        [] => None,
        [l, n] if l.eq_ignore_ascii_case("LIMIT") => Some(n.parse::<usize>().ok()?),
        [l, n, o, m] if l.eq_ignore_ascii_case("LIMIT") && o.eq_ignore_ascii_case("OFFSET") => {
            Some(n.parse::<usize>().ok()?.checked_add(m.parse::<usize>().ok()?)?)
        }
        [o, m, l, n] if l.eq_ignore_ascii_case("LIMIT") && o.eq_ignore_ascii_case("OFFSET") => {
            Some(n.parse::<usize>().ok()?.checked_add(m.parse::<usize>().ok()?)?)
        }
        _ => return None,
    };
    // A filter holding a subquery is run once for the copy, where each
    // item's probe and each item's copy of the outer rows ran it again.
    let subquery = names_word(filter, "SELECT");
    if !subquery && kept.is_none_or(|kept| tuples <= kept) {
        return None;
    }
    let mut body = format!("SELECT {written}.* FROM {head}");
    for part in [joins, filter, order, tail] {
        if !part.is_empty() {
            body.push(' ');
            body.push_str(part);
        }
    }
    // The statement around the copy: its relation's name in place of the
    // outer item's, the items after it, and the order its rows come in.
    let head_at = source_at + (source.len() - source.trim_start().len());
    let after_head = source_at + items_at;
    let mut after = format!(" {written} {}", sql[after_head..from_end].trim());
    if !order.is_empty() {
        after.push(' ');
        after.push_str(order);
    }
    Some(LimitedOuter { body, written: written.to_string(), before: sql[..head_at].to_string(), after, subquery, joined, kept })
}

/// Whether `text` (a statement, or the parts of one) could read a column of
/// the item `alias` without naming it: a `*`, the item named whole (`alias`
/// not followed by `.`: a whole-row reference, or a second item of the same
/// name), or a `NATURAL` join, whose columns are not written. A string
/// holding one of them reads as it would outside: said to be so, a column is
/// kept that was not needed, never dropped that was.
fn may_read_unnamed(text: &str, alias: &str) -> bool {
    // (At any depth: a subquery's NATURAL join may be to the item.)
    if star_reads(text, alias) || names_word(text, "NATURAL") {
        return true;
    }
    let (bytes, name) = (text.as_bytes(), alias.as_bytes());
    if name.is_empty() {
        return true;
    }
    let mut at = 0usize;
    while at + name.len() <= bytes.len() {
        let here = bytes[at..at + name.len()].eq_ignore_ascii_case(name)
            && (at == 0 || !(is_word(bytes[at - 1]) || bytes[at - 1] >= 0x80))
            && bytes.get(at + name.len()).is_none_or(|b| !(is_word(*b) || *b >= 0x80));
        if here {
            // `alias.`, `"alias".`: a column of it. Anything else names it
            // whole.
            let mut next = at + name.len();
            if bytes.get(next) == Some(&b'"') {
                next += 1;
            }
            if bytes.get(next) != Some(&b'.') {
                return true;
            }
            at = next;
        } else {
            at += 1;
        }
    }
    false
}

/// Whether a `*` of `text` could stand for columns of `alias`: `alias.*`,
/// or a bare `*` in a select list (after `SELECT`, `DISTINCT`, `ALL` or a
/// comma), wherever it is. Not `count(*)`, another item's `x.*`, or a
/// multiplication; anything this cannot tell apart is said to be one.
fn star_reads(text: &str, alias: &str) -> bool {
    let bytes = text.as_bytes();
    let mut at = 0usize;
    while at < bytes.len() {
        match bytes[at] {
            q @ (b'\'' | b'"') => {
                at = crate::core::sql_scan::quoted_end(bytes, at, q);
                continue;
            }
            b'*' => {
                let before = text[..at].trim_end();
                let after = text[at + 1..].trim_start();
                let last = before.as_bytes().last().copied();
                match last {
                    Some(b'(') if after.starts_with(')') => {}
                    Some(b'.') => {
                        let qualifier = before[..before.len() - 1].trim_end();
                        let start = qualifier
                            .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '"' || !c.is_ascii()))
                            .map_or(0, |p| p + 1);
                        if same_name(&qualifier[start..], alias) || qualifier[start..].is_empty() {
                            return true;
                        }
                    }
                    Some(b) if is_word(b) => {
                        let start = before.char_indices().rev().find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |(p, c)| p + c.len_utf8());
                        if ["SELECT", "DISTINCT", "ALL"].iter().any(|w| before[start..].eq_ignore_ascii_case(w)) {
                            return true;
                        }
                    }
                    // An operand before it: a multiplication.
                    Some(b')' | b'\'' | b'"') => {}
                    _ => return true,
                }
            }
            _ => {}
        }
        at += 1;
    }
    false
}

/// Whether `text` holds `name` as a word, in any case: a column the text
/// may read. A name that is not a plain word is looked for as it is.
pub(super) fn names_word(text: &str, name: &str) -> bool {
    let (bytes, word) = (text.as_bytes(), name.as_bytes());
    if word.is_empty() || !word.iter().all(|b| is_word(*b)) {
        return text.contains(name);
    }
    let mut at = 0usize;
    while at + word.len() <= bytes.len() {
        if bytes[at..at + word.len()].eq_ignore_ascii_case(word)
            && (at == 0 || !is_word(bytes[at - 1]))
            && bytes.get(at + word.len()).is_none_or(|b| !is_word(*b))
        {
            return true;
        }
        at += 1;
    }
    false
}

/// The select list of a copy of `relation` (the outer item `alias`) holding
/// only the columns `outside`, the statement around it, names: each as
/// `alias."column"`, a hidden one the copy carries read as a value
/// (`cte::carried_hidden_columns`). `None` when the statement could read a
/// column without naming it ([`may_read_unnamed`]), the relation is not
/// known, or it names every column.
fn needed_columns(relation: &str, alias: &str, outside: &str, database: &Arc<Database>) -> Option<String> {
    if may_read_unnamed(outside, alias) {
        return None;
    }
    let all = crate::core::rql::cte::relation_labels_carried(relation, database)?;
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let kept: Vec<String> = all
        .iter()
        .filter(|c| names_word(outside, c))
        .map(|c| {
            if crate::core::rql::nullable::is_hidden(c) {
                format!("CAST({}.{} AS smallint) AS {}", quoted(alias), quoted(c), quoted(c))
            } else {
                format!("{}.{}", quoted(alias), quoted(c))
            }
        })
        .collect();
    (!kept.is_empty() && kept.len() < all.len()).then(|| kept.join(", "))
}

/// `inner`, the copy `join_on` makes of the outer item `alias` to carry a
/// join key ([`copies_only`]), without the columns the statement around it
/// (`before`, `after`) does not name: its plain columns (`"c"`) and the
/// hidden ones it carries (`CAST(… AS smallint) AS "__t7_c"`). The key and
/// anything else stays. `None` when nothing can be left out
/// ([`may_read_unnamed`]) or nothing is.
fn pruned_copy(inner: &str, alias: &str, before: &str, after: &str) -> Option<String> {
    let outside = format!("{before} {after}");
    if may_read_unnamed(&outside, alias) {
        return None;
    }
    let from = find_keyword(inner, "FROM", 0)?;
    let lead = inner.len() - inner.trim_start().len();
    if !word_at(inner, lead, "SELECT") {
        return None;
    }
    let list = &inner[lead + "SELECT".len()..from];
    let items = crate::core::sql_scan::split_top_level(list, b',');
    let plain = |item: &str| -> Option<String> {
        let name = item.strip_prefix('"')?.strip_suffix('"')?;
        (!name.contains('"')).then(|| name.to_string())
    };
    let carried = |item: &str| -> Option<String> {
        let rest = item.strip_prefix("CAST(")?;
        let (_, name) = rest.rsplit_once(" AS smallint) AS ")?;
        let name = plain(name.trim())?;
        crate::core::rql::nullable::is_hidden(&name).then_some(name)
    };
    let kept: Vec<&str> = items
        .iter()
        .map(|item| item.trim())
        .filter(|item| match plain(item).or_else(|| carried(item)) {
            Some(name) => names_word(&outside, &name),
            None => true,
        })
        .collect();
    (kept.len() < items.len() && !kept.is_empty()).then(|| format!("{}SELECT {} {}", &inner[..lead], kept.join(", "), &inner[from..]))
}

/// Whether `inner` (a derived table's body, aliased `derived`) is the plain
/// copy `join_on` makes of the outer item `alias` to carry a join key:
/// `SELECT … FROM <relation> [AS] alias`, nothing after it. Only such a
/// copy takes the outer item's filter.
fn copies_only(inner: &str, derived: &str, alias: &str) -> bool {
    if !same_name(derived, alias) {
        return false;
    }
    let Some(from) = find_keyword(inner, "FROM", 0) else { return false };
    let tail = inner[from + "FROM".len()..].trim();
    if ["WHERE", "JOIN", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW"]
        .iter()
        .any(|w| find_keyword(tail, w, 0).is_some())
        || tail.contains(',')
        || tail.contains('(')
    {
        return false;
    }
    // `<relation> [AS] <alias>`, or the relation alone, its own alias
    // (TPC-H Q2's `FROM part`: its 200,000 parts were copied whole, every
    // column, where the statement keeps 826 and reads four).
    let words: Vec<&str> = tail.split_whitespace().collect();
    match words.as_slice() {
        [relation] => same_name(relation.rsplit('.').next().unwrap_or(relation), alias),
        [_, a] => same_name(a, alias),
        [_, kw, a] => kw.eq_ignore_ascii_case("AS") && same_name(a, alias),
        _ => false,
    }
}

/// Whether two spellings name one thing: equal ignoring ASCII case, or one
/// quoted and the other its plain lower-case name (`"d0"` and `d0`).
pub(super) fn same_name(a: &str, b: &str) -> bool {
    let plain = |n: &str| -> String {
        let t = n.trim();
        match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
            Some(inner) if inner.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_') => inner.to_string(),
            Some(_) => t.to_string(),
            None => t.to_ascii_lowercase(),
        }
    };
    plain(a) == plain(b)
}

/// The statement's own top-level `WHERE` conjuncts that read nothing but the
/// outer item `alias`'s columns, joined by `AND`: a row of that item they
/// refuse is not in the result, so the `LATERAL` item need not run for its
/// values. `None` when there is none, or when it is not safe to say:
///
/// - the outer item must be the first `FROM` item, and where a `RIGHT` or
///   `FULL` join may pad it with NULLs, a conjunct must refuse that row too
///   ([`refuses_nulls`]);
/// - a conjunct may hold only `alias.column`s, literals, operators, casts
///   and `AND OR NOT IS NULL IN BETWEEN LIKE ILIKE TRUE FALSE DISTINCT FROM`:
///   no call (a volatile one would answer differently twice), no subquery,
///   no bare or other item's column, no quoted name and no parameter.
///
/// Dropping a conjunct only keeps more rows, never fewer, so whatever is
/// left out is still decided by the statement's own `WHERE`.
fn outer_only_filter(sql: &str, item: &Item, alias: &str, bare: &[String]) -> Option<String> {
    let first = items_before(sql, item.start).into_iter().next()?;
    // `AS "d"` and `d` are one alias (a plain lower-case name quoted): an
    // ORM's quoted aliases left every correlated subquery unnarrowed.
    if !same_name(&first.0, alias) {
        return None;
    }
    let from = find_keyword(sql, "FROM", 0)?;
    let padded = ["RIGHT", "FULL"].iter().any(|w| find_keyword(&sql[from..], w, 0).is_some());
    let at = find_keyword(sql, "WHERE", item.end)?;
    let body = at + "WHERE".len();
    let mut end = sql.len();
    for word in ["GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH", "FOR", "RETURNING"] {
        if let Some(found) = find_keyword(sql, word, body) {
            end = end.min(found);
        }
    }
    let clause = sql[body..end].trim().trim_end_matches(';');
    // A bare column that can only be the outer item's is read as it
    // (`bare_outer_columns`): `AND id = 1` narrows as `AND t.id = 1` does.
    let terms: Vec<String> = conjuncts(clause)
        .into_iter()
        .map(|t| qualify_bare(&unquote_lone(&t), alias, bare))
        .filter(|t| !t.is_empty() && (reads_only(t, alias) || exists_reads_only(t, alias)))
        .filter(|t| !padded || refuses_nulls(t))
        .collect();
    (!terms.is_empty()).then(|| terms.join(" AND "))
}

/// The outer item's `column` over the `FROM` items before `item`, as the
/// statement's `WHERE` keeps them: `SELECT l1.k FROM supplier, lineitem l1,
/// orders WHERE <every conjunct reading only those items>`. Every row the
/// statement keeps has its key among these, so a grouped query joined on
/// that key (`grouped_join`) needs no other group. TPC-H Q21 grouped all
/// 1.5 million orders and wrote them to a relation (12 s of its 15) to join
/// the 72 thousand that one nation's late lineitems name.
///
/// `None` unless the statement is a `SELECT` whose `FROM` before the item is
/// plain tables (no derived table, function, `LATERAL`, `RIGHT` or `FULL`
/// join), the outer item among them, and something narrows: a second table
/// or a conjunct. A conjunct is kept by [`reads_only_of`]'s rule over those
/// tables' names, a bare name only when one of them has that column; the
/// rest is left to the statement, which a superset of its rows cannot
/// change. `RDB_GROUPED_NARROW=0` turns it off.
fn joined_outer_keys(sql: &str, item: &Item, alias: &str, column: &str, database: &Arc<Database>) -> Option<String> {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !*ON.get_or_init(|| std::env::var("RDB_GROUPED_NARROW").map_or(true, |v| v != "0")) {
        return None;
    }
    if !column.bytes().all(is_word) {
        return None;
    }
    let KeptRows { list, items, terms } = kept_rows_before(sql, item, database)?;
    if !items.iter().any(|(name, _)| same_name(name, alias)) || (items.len() < 2 && terms.is_empty()) {
        return None;
    }
    let mut keys = format!("SELECT {alias}.{column} FROM {list}");
    if !terms.is_empty() {
        keys.push_str(" WHERE ");
        keys.push_str(&terms.join(" AND "));
    }
    Some(keys)
}

/// More of an outer item's values than this, and a join it stands in is asked
/// whether it keeps fewer ([`values_of_the_join`]).
const ASK_THE_JOIN: usize = 64;

/// The rows a statement keeps of the `FROM` items before a `LATERAL` item,
/// as far as they decide it alone: the list as written, its items, and the
/// conjuncts of the `WHERE` that read only them.
struct KeptRows<'a> {
    list: &'a str,
    items: Vec<(String, String)>,
    terms: Vec<String>,
}

/// The distinct values the outer item `alias` has in the rows the statement
/// keeps of the join before `item`; `None` where the join says nothing about
/// them, or its text is not one to run a second time.
async fn values_of_the_join(
    sql: &str,
    item: &Item,
    alias: &str,
    columns: &[String],
    probes: &mut Probes,
    database: &Arc<Database>,
    tx: TxId,
) -> Result<Option<Vec<Vec<Option<String>>>>, String> {
    let query = {
        let Some(kept) = kept_rows_before(sql, item, database) else { return Ok(None) };
        if kept.items.len() < 2 || !kept.items.iter().any(|(name, _)| same_name(name, alias)) || !joined_by_equality(&kept) {
            return Ok(None);
        }
        // `LEFT` joins and no condition keep every row of the first item.
        let left = find_keyword(kept.list, "LEFT", 0).is_some();
        if kept.terms.is_empty() && left && !super::kept_rows::asks(&item.body) {
            return Ok(None);
        }
        let relation = kept.items.iter().find(|(name, _)| same_name(name, alias)).map_or("", |(_, relation)| relation.as_str());
        let mut query = format!(
            "SELECT DISTINCT {} FROM {}",
            columns.iter().map(|c| distinct_key(database, relation, alias, c)).collect::<Vec<_>>().join(", "),
            kept.list
        );
        if !kept.terms.is_empty() {
            query.push_str(" WHERE ");
            query.push_str(&kept.terms.join(" AND "));
        }
        query
    };
    match probes.rows(&query, columns.len(), database, tx).await {
        Ok(tuples) => Ok(Some(tuples)),
        // Every outer row is still a superset of what the statement keeps.
        Err(e) => {
            crate::core::rql::join::cancel_reason()?;
            log::debug!("LATERAL item {}: the probe of its join failed ({e})", item.alias);
            Ok(None)
        }
    }
}

/// Whether each item of a list with a comma or a `CROSS JOIN` is named in an
/// equality with another one: a pair whose condition was left out would be
/// multiplied out, which the statement never does. A joined scalar subquery's
/// item is one row, or joined on its keys.
fn joined_by_equality(kept: &KeptRows<'_>) -> bool {
    if !kept.list.contains(',') && find_keyword(kept.list, "CROSS", 0).is_none() {
        return true;
    }
    let names = |term: &str, name: &str| qualified_references(term).iter().any(|(q, _)| same_name(q, name));
    let on_or_where: Vec<&str> = kept.terms.iter().map(String::as_str).chain(std::iter::once(kept.list)).collect();
    kept.items.iter().filter(|(name, _)| !name.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)).all(|(name, _)| {
        on_or_where.iter().any(|term| {
            term.contains('=')
                && names(term, name)
                && kept.items.iter().any(|(other, _)| !same_name(other, name) && names(term, other))
        })
    })
}

/// `alias.column IN (…)` over the one key column's values, when they are few
/// integers: a condition an index answers, and one that compares as the join
/// does.
fn key_list(alias: &str, columns: &[String], types: &[String], tuples: &[Vec<Option<String>>]) -> Option<String> {
    let ([column], [ty]) = (columns, types) else { return None };
    if tuples.is_empty() || tuples.len() > 256 || !["SMALLINT", "INTEGER", "INT", "BIGINT"].iter().any(|t| t.eq_ignore_ascii_case(ty)) {
        return None;
    }
    let values: Option<Vec<&str>> = tuples
        .iter()
        .map(|tuple| {
            let text = tuple.first()?.as_deref()?;
            let digits = text.strip_prefix('-').unwrap_or(text);
            (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then_some(text)
        })
        .collect();
    Some(format!("{alias}.{column} IN ({})", values?.join(", ")))
}

/// [`KeptRows`] of the items before `item`; `None` unless the statement is a
/// `SELECT` over plain tables there ([`joined_outer_keys`]).
fn kept_rows_before<'a>(sql: &'a str, item: &Item, database: &Arc<Database>) -> Option<KeptRows<'a>> {
    let head = sql.trim_start();
    if !word_at(head, 0, "SELECT") {
        return None;
    }
    let from = find_keyword(&sql[..item.start], "FROM", 0)?;
    let list = sql[from + "FROM".len()..item.start].trim();
    if list.is_empty()
        || list.contains(['$', ';'])
        || list.contains('(') && !only_conditions_in_parentheses(list)
        || !plain_quotes(list)
        || ["LATERAL", "RIGHT", "FULL", "NATURAL", "USING"].iter().any(|w| find_keyword(list, w, 0).is_some())
    {
        return None;
    }
    let items = items_before(sql, item.start);
    let mut tables = Vec::with_capacity(items.len());
    for (_, relation) in &items {
        tables.push(database.schema_view(relation.trim_matches('"'))?);
    }
    let qualifier = |q: &str| items.iter().any(|(name, _)| same_name(name, q));
    let bare = |w: &str| {
        tables.iter().any(|t| t.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(w)))
    };
    let terms: Vec<String> = match find_keyword(sql, "WHERE", item.end) {
        None => Vec::new(),
        Some(at) => {
            let body = at + "WHERE".len();
            let mut end = sql.len();
            for word in ["GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH", "FOR", "RETURNING"] {
                if let Some(found) = find_keyword(sql, word, body) {
                    end = end.min(found);
                }
            }
            conjuncts(sql[body..end].trim().trim_end_matches(';'))
                .into_iter()
                .map(|t| unquote_lone(&t))
                .filter(|t| !t.is_empty() && reads_only_of(t, &qualifier, &bare))
                .collect()
        }
    };
    // A `RIGHT` or `FULL` join after the item may give a row that these left
    // out as NULLs, for which `o.id IS NULL` holds.
    let mut terms = terms;
    if !terms.is_empty() && ["RIGHT", "FULL"].iter().any(|w| find_keyword(sql, w, item.end).is_some()) {
        terms.retain(|t| refuses_nulls(t));
    }
    Some(KeptRows { list, items, terms })
}

/// Whether every parenthesis of the `FROM` list `list` stands in the `ON` of
/// a join of plain tables, around a part of its condition or the arguments of
/// a function that always answers the same.
fn only_conditions_in_parentheses(list: &str) -> bool {
    use super::whole_rows::{Kind, Text};
    let Some(t) = Text::new(list) else { return false };
    let commas = |nested: bool| (0..t.t.len()).any(|i| t.kind(i) == Some(Kind::Comma) && (t.t[i].up < t.t.len()) == nested);
    // (`items_before` does not tell the two apart.)
    if commas(true) && commas(false) {
        return false;
    }
    (0..t.t.len()).filter(|&i| t.kind(i) == Some(Kind::Open)).all(|i| {
        let within = t.t[i].up < t.t.len();
        let before = i.wrapping_sub(1);
        t.paren(i)
            && !t.is_any(i + 1, &["SELECT", "WITH", "VALUES", "TABLE"])
            && (t.is_any(before, &["ON", "AND", "OR", "NOT", "IN"])
                || within && (t.paren(before) || t.kind(before) == Some(Kind::Comma))
                || t.kind(before) == Some(Kind::Other) && matches!(t.text(before), "=" | "<" | ">" | "+" | "-" | "/")
                || t.kind(before) == Some(Kind::Word) && t.kind(before.wrapping_sub(1)) != Some(Kind::Dot) && is_immutable_function(t.text(before)))
    })
}

/// Whether `term`, which reads only columns, literals and operators, is not
/// true of a row of NULLs: every operator gives NULL for one, but for the
/// words that are asked about it, `||` over arrays, and rows and lists, which
/// other values may decide.
fn refuses_nulls(term: &str) -> bool {
    use super::whole_rows::{Kind, Text};
    const TESTS: &[&str] = &["IS", "OR", "NOT", "DISTINCT", "ISNULL", "NOTNULL", "CASE", "SELECT", "EXISTS"];
    let Some(t) = Text::new(term) else { return false };
    let column = |i: usize| t.kind(i) == Some(Kind::Dot) && !matches!(t.kind(i - 1), Some(Kind::Other));
    (1..t.t.len()).any(column)
        && (0..t.t.len()).all(|i| {
            !t.is_any(i, TESTS)
                && !(t.kind(i) == Some(Kind::Other) && t.text(i).starts_with('|'))
                && !(t.kind(i) == Some(Kind::Comma) && !t.t.get(t.t[i].up).is_some_and(|_| t.is(t.t[i].up.wrapping_sub(1), "IN")))
                && (t.kind(i) != Some(Kind::Open)
                    || i == 0
                    || t.kind(i - 1) != Some(Kind::Word)
                    || t.is_any(i - 1, &["AND", "BETWEEN", "LIKE", "ILIKE"])
                    || t.is(i - 1, "IN") && !(i..t.t[i].mate).any(column))
        })
}

/// Whether every quoted name in `list` is letters, digits and underscores.
fn plain_quotes(list: &str) -> bool {
    let bytes = list.as_bytes();
    let mut i = 0;
    while let Some(open) = memchr::memchr(b'"', &bytes[i..]).map(|p| i + p) {
        let end = crate::core::sql_scan::quoted_end(bytes, open, b'"');
        if end < open + 3 || bytes[end - 1] != b'"' || !bytes[open + 1..end - 1].iter().all(|b| is_word(*b)) {
            return false;
        }
        i = end;
    }
    true
}

/// `term` with each quoted column that stands alone (`"id" = 7`) written
/// bare where that names the same column: lower case, and no reserved word.
fn unquote_lone(term: &str) -> String {
    if !term.contains('"') {
        return term.to_string();
    }
    let bytes = term.as_bytes();
    let mut out = String::with_capacity(term.len());
    let (mut i, mut copied) = (0, 0);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'\'').max(i + 1);
            continue;
        }
        if bytes[i] != b'"' {
            i += 1;
            continue;
        }
        let end = crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
        let name = term.get(i + 1..end - 1).unwrap_or("");
        let lone = i == 0 || !(bytes[i - 1] == b'.' || bytes[i - 1] == b':' || is_word(bytes[i - 1]));
        let plain = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && !crate::core::sql_scan::RESERVED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(name));
        let followed = term[end..].trim_start().starts_with(['.', '(']);
        if lone && plain && !followed {
            out.push_str(&term[copied..i]);
            out.push_str(name);
            copied = end;
        }
        i = end;
    }
    out.push_str(&term[copied..]);
    out
}

/// The columns of the outer item `alias` (the relation `relation`) that a
/// bare name in the statement's `WHERE` can only mean: PostgreSQL resolves a
/// bare name among every `FROM` item, so one is the outer item's alone when
/// no other table in the `FROM` list has a column of that name and the list
/// writes the name nowhere but as `alias.name` (a derived table, a `LATERAL`
/// item or a function there may produce a column called anything its text
/// says). Anything less certain is left out, and its conjunct is then not
/// pushed: the statement's own `WHERE` still decides it.
///
/// Without this only `t.id = 1` narrowed the rows a `LATERAL` item runs for;
/// `id = 1` left it running for every row, and an item that fails on some
/// row the filter refuses (`jsonb_each` of a document that is no object)
/// failed the statement, where PostgreSQL filters first and answers.
fn bare_outer_columns(sql: &str, alias: &str, relation: &str, database: &Arc<Database>) -> Vec<String> {
    let Some(view) = database.schema_view(relation.trim_matches('"')) else {
        return Vec::new();
    };
    let Some(from) = find_keyword(sql, "FROM", 0) else {
        return Vec::new();
    };
    let list_at = from + "FROM".len();
    let list = &sql[list_at..list_at + clause_end_of_from(&sql[list_at..])];
    // Every word of the list: where it is written, and what it is qualified by.
    let bytes = list.as_bytes();
    let mut words: Vec<(&str, Option<&str>)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                continue;
            }
            // A quoted name is a word like any other when it is spelled as
            // one; anything else may be any of this: nothing is certain.
            b'"' => {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                let inner = list.get(i + 1..end.saturating_sub(1)).unwrap_or("");
                if inner.is_empty() || !inner.bytes().all(is_word) {
                    return Vec::new();
                }
                let qualifier = (i > 0 && bytes[i - 1] == b'.').then(|| {
                    let begin = (0..i - 1).rev().take_while(|&k| is_word(bytes[k])).last().unwrap_or(i - 1);
                    &list[begin..i - 1]
                });
                words.push((inner, qualifier));
                i = end.max(i + 1);
                continue;
            }
            // The body of a subquery the statement's own rewrite joined: its
            // names are its own, and it gives no column but a value a client
            // cannot name. Read as the list's, `z.id` in it made `WHERE id =
            // 7` one of two tables' `id`, and the subquery ran for every row
            // of the outer table (100,000 of them, 11 s, for one).
            b'(' if words.last().is_some_and(|(w, q)| q.is_none() && w.eq_ignore_ascii_case("LATERAL")) => {
                if let Some(close) = matching_paren(list, i) {
                    let named = skip_ws(list, close + 1);
                    if list[named..].starts_with(crate::core::rql::correlated::ALIAS_PREFIX) {
                        i = close + 1;
                        continue;
                    }
                }
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                let qualifier = (start > 0 && bytes[start - 1] == b'.').then(|| {
                    let end = start - 1;
                    let begin = (0..end).rev().take_while(|&k| is_word(bytes[k])).last().unwrap_or(end);
                    &list[begin..end]
                });
                words.push((&list[start..i], qualifier));
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    // The other tables the list names, by their own columns.
    let outer_name = relation.trim_matches('"');
    let other_tables: Vec<_> = words
        .iter()
        .filter(|(w, q)| q.is_none() && !w.eq_ignore_ascii_case(outer_name))
        .filter_map(|(w, _)| database.schema_view(w))
        .collect();
    view.schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| f.name.clone())
        .filter(|name| {
            let written_elsewhere = words.iter().any(|(w, q)| w.eq_ignore_ascii_case(name) && !q.is_some_and(|q| same_name(q, alias)));
            let in_another_table = other_tables.iter().any(|t| t.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)));
            !written_elsewhere && !in_another_table
        })
        .collect()
}

/// `term` with each bare word that is one of `columns` written `alias.word`.
/// A word after a `.`, before a `.` or a `(`, in a string, or naming a type
/// after `::` is not a bare column.
fn qualify_bare(term: &str, alias: &str, columns: &[String]) -> String {
    if columns.is_empty() {
        return term.to_string();
    }
    let bytes = term.as_bytes();
    let mut out = String::with_capacity(term.len() + 8);
    let mut i = 0usize;
    let mut after_cast = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&term[i..end]);
            i = end;
            after_cast = false;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && is_word(bytes[i]) {
                i += 1;
            }
            let word = &term[start..i];
            let qualified = (start > 0 && bytes[start - 1] == b'.') || bytes.get(i) == Some(&b'.');
            let called = term[i..].trim_start().starts_with('(');
            let numeric_tail = start > 0 && bytes[start - 1].is_ascii_digit();
            if !qualified && !called && !after_cast && !numeric_tail && columns.iter().any(|c| c.eq_ignore_ascii_case(word)) {
                out.push_str(alias);
                out.push('.');
            }
            out.push_str(word);
            // `CAST(x AS type)`: what follows `AS` names a type.
            after_cast = word.eq_ignore_ascii_case("AS");
            continue;
        }
        if b == b':' && bytes.get(i + 1) == Some(&b':') {
            out.push_str("::");
            i += 2;
            while i < bytes.len() && bytes[i] == b' ' {
                out.push(' ');
                i += 1;
            }
            after_cast = true;
            continue;
        }
        if !b.is_ascii_whitespace() {
            after_cast = false;
        }
        // The whole character: a byte of a multibyte one is not text.
        let ch = term[i..].chars().next().unwrap_or(' ');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `split_conjuncts`, with a `BETWEEN`'s own `AND` kept inside its term:
/// split there, `a BETWEEN 1 AND 2 OR b = 5` became `a BETWEEN 1` and
/// `2 OR b = 5`.
pub(crate) fn conjuncts(clause: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut open = false;
    for part in crate::core::rql::join::split_conjuncts(clause) {
        let part = part.trim().to_string();
        if open {
            if let Some(last) = out.last_mut() {
                last.push_str(" AND ");
                last.push_str(&part);
            }
        } else {
            out.push(part);
        }
        let last = out.last().map(String::as_str).unwrap_or("");
        // Open while the term's last BETWEEN has no AND after it yet.
        let mut at = 0;
        let mut between = None;
        while let Some(found) = find_keyword(last, "BETWEEN", at) {
            between = Some(found);
            at = found + "BETWEEN".len();
        }
        open = between.is_some_and(|b| find_keyword(last, "AND", b).is_none());
    }
    out
}

/// [`limited_outer`] for tests: the copy's query, and the statement around
/// `<copy>`.
#[cfg(test)]
pub(crate) fn limited_outer_for_tests(sql: &str, alias: &str, relation: &str, tuples: usize) -> Option<(String, String)> {
    limited_outer(sql, alias, relation, tuples).map(|cut| (cut.body, format!("{}<copy>{}", cut.before, cut.after)))
}

/// [`limited_outer`] and [`joined_cut`] for tests: the copy's query and the
/// statement around `<copy>`, the tables' columns given; `Ok(None)` when
/// the statement is not cut, `Err` when it would be but for a read of a
/// joined table that cannot move.
#[cfg(test)]
pub(crate) fn joined_cut_for_tests(
    sql: &str,
    alias: &str,
    relation: &str,
    tuples: usize,
    tables: &[(&str, &[&str])],
) -> Result<Option<(String, String)>, ()> {
    let Some(cut) = limited_outer(sql, alias, relation, tuples) else {
        return Ok(None);
    };
    let labels = |name: &str| tables.iter().find(|(table, _)| *table == name).map(|(_, columns)| columns.iter().map(|c| c.to_string()).collect());
    let after = cut.after.trim_start();
    let rest = after.strip_prefix(cut.written.as_str()).unwrap_or(after);
    let (list, before, rest) = joined_cut(&cut.before, rest, "", alias, relation, &cut.joined, &labels).ok_or(())?;
    let body = cut.body.replacen(&format!("SELECT {}.*", cut.written), &format!("SELECT {list}"), 1);
    Ok(Some((body, format!("{before}<copy> {}{rest}", cut.written))))
}

/// [`pruned_copy`] for tests.
#[cfg(test)]
pub(crate) fn pruned_copy_for_tests(inner: &str, alias: &str, before: &str, after: &str) -> Option<String> {
    pruned_copy(inner, alias, before, after)
}

#[cfg(test)]
pub(crate) fn reads_only_for_tests(term: &str, alias: &str) -> bool {
    reads_only(term, alias)
}

/// Whether `term` reads only `alias`'s columns, by [`outer_only_filter`]'s
/// rule.
/// Whether `term` is `[NOT] EXISTS (SELECT …)` reading nothing but the
/// outer item `alias` and the relations it names in its own FROM and JOINs:
/// as deterministic as the statement's own WHERE, so the outer values it
/// refuses need no run. EF Core's filter of a product by a tag
/// (`EXISTS (SELECT 1 FROM tags t … WHERE p.id = t.product …)`) is most
/// of what its `WHERE` keeps out; left out of the filter, a correlated
/// subquery in the select list ran for every product of the table.
///
/// Refused when unsure: a call of any kind, a `$` parameter, a `;`, a
/// nested subquery, a qualifier the body does not bind and is not
/// `alias`, and an unqualified word that is neither a keyword nor a FROM
/// item's name or alias (it could be another item's column).
fn exists_reads_only(term: &str, alias: &str) -> bool {
    const KEYWORDS: &[&str] = &[
        "SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IS", "NULL", "IN", "BETWEEN", "LIKE", "ILIKE", "TRUE",
        "FALSE", "DISTINCT", "JOIN", "INNER", "LEFT", "OUTER", "ON", "AS", "CROSS", "LIMIT", "TOP",
    ];
    let t = term.trim();
    let upper = t.to_ascii_uppercase();
    let rest = upper.strip_prefix("NOT ").map(str::trim_start).unwrap_or(&upper);
    let Some(after) = rest.strip_prefix("EXISTS") else { return false };
    let open = t.len() - after.trim_start().len();
    if !t[open..].starts_with('(') || matching_paren(t, open) != Some(t.len() - 1) {
        return false;
    }
    let body = &t[open + 1..t.len() - 1];
    if !body.trim_start().to_ascii_uppercase().starts_with("SELECT") {
        return false;
    }
    // From its FROM on: an EXISTS's select list decides nothing (the SQL
    // Server front end writes EF Core's `SELECT 1` as `SELECT CAST(1 AS
    // integer)`, whose call refused the whole term).
    let Some(from) = find_keyword(body, "FROM", 0) else { return false };
    let body = &body[from..];
    // Words and quoted names, in order.
    let bytes = body.as_bytes();
    let mut tokens: Vec<(String, bool, usize)> = Vec::new(); // (text, quoted, end)
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => i = crate::core::sql_scan::quoted_end(bytes, i, b'\''),
            b'"' => {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                tokens.push((body[i..end].to_string(), true, end));
                i = end;
            }
            b'$' | b';' => return false,
            _ if b.is_ascii_alphabetic() || b == b'_' || b >= 0x80 => {
                let start = i;
                while i < bytes.len() && (is_word(bytes[i]) || bytes[i] >= 0x80) {
                    i += 1;
                }
                tokens.push((body[start..i].to_string(), false, i));
            }
            _ => i += 1,
        }
    }
    // The names the body binds: each FROM / JOIN item's name and alias.
    let mut bound: Vec<String> = Vec::new();
    for (k, (word, quoted, _)) in tokens.iter().enumerate() {
        if !quoted && (word.eq_ignore_ascii_case("FROM") || word.eq_ignore_ascii_case("JOIN")) {
            if let Some((name, _, _)) = tokens.get(k + 1) {
                bound.push(name.trim_matches('"').to_ascii_lowercase());
                let mut j = k + 2;
                if tokens.get(j).is_some_and(|(w, q, _)| !q && w.eq_ignore_ascii_case("AS")) {
                    j += 1;
                }
                if let Some((a, q, _)) = tokens.get(j) {
                    if *q || !KEYWORDS.iter().any(|kw| kw.eq_ignore_ascii_case(a)) {
                        bound.push(a.trim_matches('"').to_ascii_lowercase());
                    }
                }
            }
        }
    }
    let binds = |name: &str| {
        let n = name.trim_matches('"').to_ascii_lowercase();
        same_name(name, alias) || bound.contains(&n)
    };
    for (word, quoted, end) in &tokens {
        let next = body[*end..].trim_start();
        if next.starts_with('(') {
            // `x IN ('a', 'b')`, a list of values; `IN (SELECT …)` and any
            // call are not vouched for.
            let list = next[1..].trim_start().to_ascii_uppercase();
            if !quoted && word.eq_ignore_ascii_case("IN") && !list.starts_with("SELECT") && !list.starts_with("WITH") {
                continue;
            }
            return false;
        }
        // A qualifier: the outer alias or a name the body binds.
        if next.starts_with('.') {
            if !binds(word) {
                return false;
            }
            continue;
        }
        // A qualified column's name (after a `.`), or a cast's type
        // (after `::`).
        let before = body[..*end - word.len()].trim_end();
        if before.ends_with('.') || before.ends_with("::") {
            continue;
        }
        if *quoted || KEYWORDS.iter().any(|kw| kw.eq_ignore_ascii_case(word)) {
            continue;
        }
        if !binds(word) {
            return false;
        }
    }
    true
}

/// Whether `name` is a function that gives the same answer for the same
/// arguments whenever it is asked, and has no effect: one a condition may be
/// evaluated with an extra time, or for fewer rows. The list is what is
/// allowed, so a function it does not name (`random`, `now`, `nextval`,
/// `clock_timestamp`, a user's own) is never one.
pub(crate) fn is_immutable_function(name: &str) -> bool {
    const IMMUTABLE: &[&str] = &[
        "abs", "ascii", "bit_length", "btrim", "ceil", "ceiling", "char_length", "character_length", "chr", "coalesce",
        "concat", "concat_ws", "floor", "greatest", "initcap", "json_array_length", "json_typeof", "jsonb_array_length",
        "jsonb_typeof", "least", "left", "length", "lower", "lpad", "ltrim", "md5", "mod", "nullif", "octet_length",
        "position", "repeat", "replace", "reverse", "right", "round", "rpad", "rtrim", "sign", "split_part",
        "starts_with", "strpos", "substr", "substring", "translate", "trim", "trunc", "upper",
    ];
    // A key set's test (`rql::key_set`) answers the same for a key while
    // its statement holds the set: TPC-H Q20's inner query, read only for
    // one nation's suppliers (`executor::outer_first_rows`), lost the filter
    // its correlated subquery was narrowed by when this refused it.
    IMMUTABLE.iter().any(|f| f.eq_ignore_ascii_case(name)) || name.eq_ignore_ascii_case(crate::core::rql::key_set::FUNCTION)
}

fn reads_only(term: &str, alias: &str) -> bool {
    reads_only_of(term, &|q| same_name(q, alias), &|_| false)
}

/// [`reads_only`] over any qualifier `qualifier` accepts, and a bare name
/// when `bare` accepts it as a column.
fn reads_only_of(term: &str, qualifier: &dyn Fn(&str) -> bool, bare: &dyn Fn(&str) -> bool) -> bool {
    const WORDS: &[&str] =
        &["AND", "OR", "NOT", "IS", "NULL", "IN", "BETWEEN", "LIKE", "ILIKE", "TRUE", "FALSE", "DISTINCT", "FROM"];
    let bytes = term.as_bytes();
    let mut column = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                continue;
            }
            b'"' | b';' => return false,
            // `$n`: a parameter, one value for the whole statement.
            b'$' => {
                i += 1;
                let digits = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if i == digits {
                    return false;
                }
                continue;
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                // `::type`: the type's one-word name is not a column. A
                // two-word type's second word is refused below, as any
                // unknown word is.
                i += 2;
                while i < bytes.len() && bytes[i] == b' ' {
                    i += 1;
                }
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                continue;
            }
            b'0'..=b'9' => {
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'.' || bytes[i] == b'_') {
                    i += 1;
                }
                continue;
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                }
                let word = &term[start..i];
                if bytes.get(i) == Some(&b'.') {
                    if !qualifier(word) {
                        return false;
                    }
                    i += 1;
                    let c0 = i;
                    while i < bytes.len() && is_word(bytes[i]) {
                        i += 1;
                    }
                    if i == c0 || term[i..].trim_start().starts_with('(') {
                        return false;
                    }
                    column = true;
                    continue;
                }
                let called = term[i..].trim_start().starts_with('(');
                // A call of a function that answers the same every time
                // (`lower(t.k) = 'x'`, `coalesce(t.n, 0) > 1`); its
                // arguments are read as the rest of the term is.
                if called && is_immutable_function(word) {
                    continue;
                }
                // `CAST(x AS type)`: the type's one-word name is not a
                // column, as after `::`.
                if called && word.eq_ignore_ascii_case("CAST") {
                    continue;
                }
                if word.eq_ignore_ascii_case("AS") {
                    while i < bytes.len() && bytes[i] == b' ' {
                        i += 1;
                    }
                    let type_at = i;
                    while i < bytes.len() && is_word(bytes[i]) {
                        i += 1;
                    }
                    if i == type_at {
                        return false;
                    }
                    continue;
                }
                let keyword = WORDS.iter().any(|w| w.eq_ignore_ascii_case(word));
                if keyword && !(called && !word.eq_ignore_ascii_case("IN")) {
                    continue;
                }
                if !keyword && !called && bare(word) {
                    column = true;
                    continue;
                }
                return false;
            }
            _ => {}
        }
        i += 1;
    }
    column
}

/// A row of NULLs in `relation` when it has no rows.
async fn fill_one_null_row(relation: &str, database: &Arc<Database>, tx: TxId) -> Result<(), String> {
    if row_count(relation, database, tx).await? != 0 {
        return Ok(());
    }
    insert_null_row(relation, database, tx).await
}

/// Whether what `text` calls may answer otherwise each time (`random()`,
/// `nextval()`, a function declared so).
fn answers_anew(text: &str, database: &Arc<Database>) -> bool {
    use crate::core::rql::{functions, generated, replicated_values, stored_calls};
    replicated_values::calls_volatile(text)
        || generated::moves_a_sequence(text)
        || text.contains('(')
            && database.has_table(functions::FUNCTION_TABLE)
            && stored_calls::calls_volatile(database.id, text)
}

/// The columns of the key `relation` declares, where they are plain words.
fn key_of_relation(relation: &str, database: &Arc<Database>) -> Option<Vec<String>> {
    let view = database.schema_view(relation.trim().trim_matches('"'))?;
    let key = crate::core::row::identifying_key::declared_key(view.schema())?;
    let names: Vec<String> = key.fields.iter().map(|f| f.name.clone()).collect();
    names.iter().all(|k| k.bytes().all(is_word)).then_some(names)
}

/// What the name of the column that numbers the rows of a copy made to tell
/// them apart begins with ([`rows_told_apart`]). The rest is the copy's, so
/// that no `NATURAL` join is of two of them.
const ROW_NUMBER: &str = "__rdb_rowno_";

/// What tells the rows of `relation` apart: the number a copy gives them, or
/// the key it declares.
fn row_key(relation: &str, database: &Arc<Database>) -> Option<Vec<String>> {
    let labels = crate::core::rql::cte::relation_labels(relation.trim().trim_matches('"'), database)?;
    match labels.into_iter().find(|c| c.starts_with(ROW_NUMBER)) {
        Some(number) => Some(vec![number]),
        None => key_of_relation(relation, database),
    }
}

/// Whether the value of `item`, a scalar subquery's, is one for each group of
/// the statement: `correlated::group_by_values` has put it among the keys. A
/// value for each row would make each a group.
fn of_a_group(current: &str, item: &Item) -> bool {
    let Some(group) = find_keyword(current, "GROUP", item.end) else { return false };
    let end = ["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|word| find_keyword(current, word, group))
        .min()
        .unwrap_or(current.len());
    current[group..end].contains(&format!("{}.", item.alias))
}

/// Whether more than one relation is joined before `item`, the values joined
/// for the statement's own subqueries aside.
fn several_joined(current: &str, item: &Item) -> bool {
    let before = items_before(current, item.start);
    before.iter().filter(|(alias, _)| !alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX)).count() > 1
}

/// What [`rows_told_apart`] found.
enum RowsTold {
    /// Each relation joined before the item, and the columns of its key.
    By(Vec<(String, String, Vec<String>)>),
    /// The statement over a copy of one that has none, its rows numbered.
    Numbered(String),
    /// Not told: an item before it is not read here.
    Not,
}

/// The key of every relation joined before `item`, whose rows are run for one
/// by one. A relation without a key is copied with its rows numbered.
async fn rows_told_apart(
    current: &str,
    item: &Item,
    database: &Arc<Database>,
    temps: &mut Vec<String>,
    tx: TxId,
) -> Result<RowsTold, String> {
    let mut joined = items_spanned(current, item.start);
    // (A value joined before this one has one row for each of theirs.)
    joined.retain(|(alias, ..)| !alias.starts_with(crate::core::rql::correlated::ALIAS_PREFIX));
    // (One in quotes that needs them, a derived table, `x (a, b)`.)
    let unread = |(alias, relation, span): &(String, String, std::ops::Range<usize>)| {
        !alias.bytes().all(is_word)
            || alias.bytes().any(|b| b.is_ascii_uppercase()) && current[span.clone()].contains('"')
            || relation.starts_with('(')
            || alias.eq_ignore_ascii_case("TABLESAMPLE")
            || current[span.end..].trim_start().starts_with('(')
    };
    if joined.is_empty() || joined.iter().any(unread) {
        return Ok(RowsTold::Not);
    }
    let alone = joined.len() == 1;
    let mut keys = Vec::with_capacity(joined.len());
    for (alias, relation, span) in joined {
        if let Some(key) = row_key(&relation, database) {
            keys.push((alias, relation, key));
            continue;
        }
        let bare = relation.trim_matches('"').to_string();
        let Some(labels) = crate::core::rql::cte::relation_labels(&bare, database).filter(|labels| !labels.is_empty()) else {
            return Ok(RowsTold::Not);
        };
        // Its `*` shows the columns it has, not the number.
        let Some(spelled) = star_spelled(current, &alias, &labels) else { return Ok(RowsTold::Not) };
        let moved = |at: usize| spelled.len() - (current.len() - at);
        let hidden = crate::core::rql::cte::carried_hidden_columns(&bare, database);
        let columns: Vec<String> = labels.iter().chain(&hidden).map(|c| column_of(&alias, c)).collect();
        let filter = if alone {
            outer_only_filter(current, item, &alias, &bare_outer_columns(current, &alias, &relation, database))
        } else {
            None
        };
        let kept = filter.map(|filter| format!(" WHERE {filter}")).unwrap_or_default();
        let from = current[span.clone()].to_string();
        let body = format!("SELECT {}, row_number() OVER () AS {ROW_NUMBER}{} FROM {from}{kept}", columns.join(", "), alias.to_ascii_lowercase());
        let built = crate::core::rql::cte::materialize_query(&body, &alias, current, database, tx).await?;
        temps.push(built.clone());
        return Ok(RowsTold::Numbered(crate::core::rql::cte::with_relation_at(
            &spelled,
            moved(span.start),
            moved(span.end),
            &built,
            &alias,
        )));
    }
    Ok(RowsTold::By(keys))
}

/// `alias.column`, in quotes where the name needs them.
fn column_of(alias: &str, column: &str) -> String {
    let plain = column.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !column.starts_with(|c: char| c.is_ascii_digit());
    if plain { format!("{alias}.{column}") } else { format!("{alias}.{}", crate::core::rql::views::quote_ident(column)) }
}

/// `sql` with each `alias.*` of its select list as the columns `labels`.
/// `None` where a `*` alone would show them.
fn star_spelled(sql: &str, alias: &str, labels: &[String]) -> Option<String> {
    let from = find_keyword(sql, "FROM", 0)?;
    let head = &sql[..from];
    let select = head.trim_start();
    if !crate::core::sql_scan::starts_with_keyword(select, "SELECT") {
        return None;
    }
    let list = crate::core::rql::cte::without_set_quantifier(&select["SELECT".len()..]);
    let mut items: Vec<String> = Vec::new();
    let mut changed = false;
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let item = item.trim();
        if item == "*" {
            return None;
        }
        if item.strip_suffix(".*").is_some_and(|name| same_name(name, alias)) {
            changed = true;
            items.push(labels.iter().map(|c| column_of(alias, c)).collect::<Vec<_>>().join(", "));
        } else {
            items.push(item.to_string());
        }
    }
    if !changed {
        return Some(sql.to_string());
    }
    Some(format!("{} {} {}", head[..head.len() - list.len()].trim_end(), items.join(", "), &sql[from..]))
}

/// Whether an item that may answer otherwise each time is run for each row, as
/// PostgreSQL runs it, and not once for the rows that agree in what it reads:
/// the `key` of its outer row is put among the columns `outer` lists. Not for
/// any other item, for an outer item without a key, and where a join may have
/// no row of it.
fn own_to_each_row(current: &str, item: &Item, outer: &mut (String, String, Vec<String>), key: &[String], database: &Arc<Database>) -> bool {
    let (alias, relation, columns) = outer;
    if key.is_empty()
        || item.args.is_some()
        || !answers_anew(&item.body, database)
        || super::kept_rows::asks(&item.body)
        || of_a_group(current, item)
        || may_be_padded(current, item.start, alias)
    {
        return false;
    }
    // (A copy that could not be told what to carry.)
    let labels = crate::core::rql::cte::relation_labels(relation.trim().trim_matches('"'), database).unwrap_or_default();
    let read = |k: &String, columns: &[String]| columns.iter().any(|c| c.eq_ignore_ascii_case(k));
    if key.iter().all(|k| read(k, columns)) || !key.iter().all(|k| read(k, &labels)) {
        return false;
    }
    for k in key {
        if !read(k, columns) {
            columns.push(k.clone());
        }
    }
    true
}

/// The rows `relation` holds.
async fn row_count(relation: &str, database: &Arc<Database>, tx: TxId) -> Result<i64, String> {
    let (rows, _) = crate::core::rql::executor::run_query_rows_scaled(&format!("SELECT count(*) FROM {relation}"), database, tx).await?;
    rows.first()
        .and_then(|r| r.columns.first())
        .and_then(|c| <[u8; 8]>::try_from(c.data.into_slice()).ok())
        .map(i64::from_le_bytes)
        .ok_or_else(|| format!("LATERAL: {relation} cannot be counted"))
}

/// One row of NULLs into `relation`.
async fn insert_null_row(relation: &str, database: &Arc<Database>, tx: TxId) -> Result<(), String> {
    let labels = crate::core::rql::cte::relation_labels(relation, database)
        .ok_or_else(|| format!("LATERAL: {relation} cannot be read"))?;
    let nulls = vec!["NULL"; labels.len()].join(", ");
    crate::core::rql::executor::run_statement(
        &format!("INSERT INTO {relation} ({}) VALUES ({nulls})", labels.join(", ")),
        database,
        tx,
    )
    .await
}

/// The first `width` cells of each row `query` returns, as text: it selects
/// `::text` values only. `None` for a NULL.
pub(crate) async fn text_rows(query: &str, width: usize, database: &Arc<Database>, tx: TxId) -> Result<Vec<Vec<Option<String>>>, String> {
    let (rows, _) = crate::core::rql::executor::run_query_rows_scaled(query, database, tx).await?;
    Ok(rows
        .iter()
        .map(|row| {
            (0..width)
                .map(|i| match row.columns.get(i) {
                    Some(c) if c.column_type != crate::core::db_type::DbType::NULL => {
                        Some(String::from_utf8_lossy(c.data.into_slice()).into_owned())
                    }
                    _ => None,
                })
                .collect()
        })
        .collect())
}

/// A materialised item whose columns the alias renames, `(…) s(a, b)`, read
/// through a relation of its own under the new names. The body's names
/// otherwise.
async fn rename_columns(item: &Item, built: &str, database: &Arc<Database>, tx: TxId) -> Result<String, String> {
    let Some(names) = &item.columns else { return Ok(built.to_string()) };
    let labels = crate::core::rql::cte::relation_labels(built, database)
        .ok_or_else(|| format!("LATERAL item {}: its columns cannot be read", item.alias))?;
    if names.len() > labels.len() {
        return Err(format!(
            "table \"{}\" has {} columns available but {} columns specified",
            item.alias,
            labels.len(),
            names.len()
        ));
    }
    let list: Vec<String> = labels
        .iter()
        .enumerate()
        .map(|(n, l)| match names.get(n) {
            Some(new) => format!("{l} AS {new}"),
            None => l.clone(),
        })
        .collect();
    let query = format!("SELECT {} FROM {built}", list.join(", "));
    crate::core::rql::cte::materialize_query(&query, &item.alias, built, database, tx).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a `*` is left over the materialised item, whose keys it
    /// would show, or a relation is left out of it.
    #[test]
    fn a_star_is_each_relations_in_the_order_written() {
        let spelled = |sql: &str| star_by_relation(sql);
        assert_eq!(
            spelled("SELECT DISTINCT *, a.v * 2 FROM a JOIN \"B\" AS b ON a.id = b.id, LATERAL (SELECT a.v FROM z) AS l (n) WHERE a.id > 1").as_deref(),
            Some("SELECT DISTINCT a.*, b.*, l.*, a.v * 2 FROM a JOIN \"B\" AS b ON a.id = b.id, LATERAL (SELECT a.v FROM z) AS l (n) WHERE a.id > 1")
        );
        assert_eq!(
            spelled("SELECT * FROM a, LATERAL generate_series(1, a.v) g").as_deref(),
            Some("SELECT a.*, g.* FROM a, LATERAL generate_series(1, a.v) g")
        );
        assert_eq!(
            spelled("SELECT * FROM a, unnest(a.v) WITH ORDINALITY k (x, n)").as_deref(),
            Some("SELECT a.*, k.* FROM a, unnest(a.v) WITH ORDINALITY k (x, n)")
        );
        assert_eq!(spelled("SELECT * FROM a JOIN b USING (id), LATERAL (SELECT a.v) l"), None);
        assert_eq!(spelled("SELECT count(*), a.* FROM a, LATERAL (SELECT a.v) l"), None);
    }

    #[test]
    fn a_bare_outer_column_is_qualified_where_it_stands_as_one() {
        let columns = vec!["id".to_string(), "k".to_string(), "text".to_string()];
        let q = |term: &str| qualify_bare(term, "t", &columns);
        assert_eq!(q("id = 1"), "t.id = 1");
        assert_eq!(q("k IN ('id', 'k') AND NOT id > 2"), "t.k IN ('id', 'k') AND NOT t.id > 2");
        // Qualified already, a call, a type, another relation's, a number's tail.
        assert_eq!(q("t.id = 1 OR u.id = 2"), "t.id = 1 OR u.id = 2");
        assert_eq!(q("k(1) = id::text"), "k(1) = t.id::text");
        assert_eq!(q("id = 1e5 AND k = 'é' AND «k» = 2"), "t.id = 1e5 AND t.k = 'é' AND «t.k» = 2");
        assert_eq!(qualify_bare("id = 1", "t", &[]), "id = 1");
        assert_eq!(q("lower(k) = 'x' AND CAST(id AS text) = $1"), "lower(t.k) = 'x' AND CAST(t.id AS text) = $1");
        // What may be pushed: columns of the item, constants, parameters,
        // casts and functions that answer the same every time.
        for term in ["lower(t.k) = 'x'", "coalesce(t.id, 0) + 1 > $1", "CAST(t.id AS text) = '1'", "t.id::text LIKE '1%'", "length(btrim(t.k)) BETWEEN 1 AND 3", "__rdb_in_keys(t.id, 42) = true"] {
            assert!(reads_only(term, "t"), "{term}");
        }
        for term in ["random() < t.id", "t.id = nextval('s')", "now() > t.k", "my_function(t.id) = 1", "lower(u.k) = 'x'", "t.id = $", "lower('x') = 'x'"] {
            assert!(!reads_only(term, "t"), "{term}");
        }
    }

    #[test]
    fn bare_names_are_the_words_that_can_only_be_columns() {
        let names = |t: &str| bare_names(t).into_iter().map(|(n, _)| n).collect::<Vec<_>>();
        assert_eq!(names("r"), ["r"]);
        assert_eq!(names("1, s"), ["s"]);
        assert_eq!(names("t.r, x.y"), Vec::<String>::new());
        assert_eq!(names("ARRAY[f, f * 2]"), ["f", "f"]);
        assert_eq!(names("CAST(s AS double precision), n"), ["s", "n"]);
        assert_eq!(names("s::numeric(10, 2) + n"), ["s", "n"]);
        assert_eq!(names("lower(name), DATE '2026-01-01', 'lit', \"q\""), ["name"]);
        assert_eq!(names("VALUES (a), (b IS NULL)"), ["a", "b"]);
        assert_eq!(names("1e5, 2"), Vec::<String>::new());
    }

    /// Breaks when a condition a padded row passes narrows the outer rows.
    #[test]
    fn a_condition_that_a_row_of_nulls_passes_is_told() {
        for term in ["a.x = 1", "(a.x = 1 AND a.y > 2)", "a.x IN (1, 2)", "a.x BETWEEN 1 AND 2", "a.d::date >= '2026-01-01'", "1.5 < a.x"] {
            assert!(refuses_nulls(term), "{term}");
        }
        for term in ["a.x IS NULL", "a.x = 1 OR a.y = 2", "NOT a.x", "4 IN (4, a.x)", "(1, a.x) < (2, 5)", "a.l || '{1}' = '{1}'", "coalesce(a.x, 1) = 1", "1.5 < 2", "TRUE"] {
            assert!(!refuses_nulls(term), "{term}");
        }
    }

    #[test]
    fn parentheses_of_a_join_condition_are_told_from_others() {
        for list in ["a JOIN b ON (a.x = b.x)", "a JOIN b ON ((a.x = b.x) AND (b.y IN (1, 2)))", "a JOIN b ON a.x = lower(b.x)", "a, b JOIN c ON (b.x = c.x)"] {
            assert!(only_conditions_in_parentheses(list), "{list}");
        }
        for list in [
            "a JOIN (SELECT 1 AS x) b ON (a.x = b.x)",
            "(a JOIN b ON (a.x = b.x))",
            "a, f(1) b",
            "a x(k)",
            "a JOIN b ON (a.x = nextval('s'))",
            "a, b JOIN c ON (b.x IN (1, 2))",
        ] {
            assert!(!only_conditions_in_parentheses(list), "{list}");
        }
    }

    #[test]
    fn an_outer_item_a_join_adds_nulls_for_is_told() {
        let extended = |from: &str, alias: &str| {
            let sql = format!("SELECT 1 FROM {from} LEFT JOIN LATERAL (SELECT count(*) AS __v FROM z WHERE z.a < {alias}.a) __cs0 ON true");
            let item = next_item(&sql).unwrap().unwrap();
            may_be_padded(&sql, item.start, alias)
        };
        for (from, alias) in [
            ("c LEFT JOIN o ON o.c = c.id", "o"),
            ("c x LEFT OUTER JOIN ord AS o ON o.c = x.id JOIN p ON p.id = x.p", "o"),
            ("c RIGHT JOIN o ON o.c = c.id", "c"),
            ("c JOIN p ON p.id = c.p FULL OUTER JOIN o ON o.c = c.id", "p"),
            ("c FULL JOIN o ON o.c = c.id", "o"),
        ] {
            assert!(extended(from, alias), "{alias} in {from}");
        }
        for (from, alias) in [
            ("c", "c"),
            ("c, o", "o"),
            ("c JOIN o ON o.c = c.id", "o"),
            ("c LEFT JOIN o ON o.c = c.id", "c"),
            ("c LEFT JOIN o ON o.c = c.id JOIN p ON p.id = c.p", "p"),
        ] {
            assert!(!extended(from, alias), "{alias} in {from}");
        }
    }

    #[test]
    fn a_function_item_knows_its_arguments_span() {
        let sql = "SELECT id, v FROM tl, LATERAL unnest(r) WITH ORDINALITY AS a(v, n)";
        let item = next_item(sql).unwrap().unwrap();
        let (a, b) = item.args.unwrap();
        assert_eq!(&item.body[a..b], "r");
        let sql = "SELECT x FROM tf, LATERAL (VALUES (f), (s)) v(x)";
        let item = next_item(sql).unwrap().unwrap();
        let (a, b) = item.args.unwrap();
        assert_eq!(&item.body[a..b], "VALUES (f), (s)");
        let sql = "SELECT x FROM tf CROSS JOIN LATERAL (SELECT f AS x) s";
        assert!(next_item(sql).unwrap().unwrap().args.is_none());
        // First in FROM, nothing before it has the name.
        assert_eq!(next_item("SELECT * FROM LATERAL unnest(r) g").unwrap().unwrap_err(), "column \"r\" does not exist");
    }

    #[test]
    fn each_form_is_read_with_its_alias() {
        let sql = "SELECT c.name, o.total FROM lc c CROSS JOIN LATERAL (SELECT total FROM lo WHERE lo.cid = c.id \
                   ORDER BY total DESC LIMIT 2) o ORDER BY 1";
        let item = next_item(sql).unwrap().unwrap();
        assert_eq!(item.form, Form::Cross);
        assert_eq!(item.alias, "o");
        assert!(item.body.starts_with("SELECT total FROM lo"));
        assert_eq!(&sql[item.start..item.start + 5], "CROSS");
        assert_eq!(sql[item.end..].trim_start(), "ORDER BY 1");

        let sql = "SELECT * FROM lc c LEFT OUTER JOIN LATERAL (SELECT 1 AS x) s ON true WHERE c.id > 1";
        let item = next_item(sql).unwrap().unwrap();
        assert_eq!(item.form, Form::Left);
        assert_eq!(item.on.as_ref().map(|(c, _)| c.as_str()), Some("true"));
        assert_eq!(sql[item.on.as_ref().unwrap().1..].trim_start(), "WHERE c.id > 1");

        let sql = "SELECT c.name, x FROM lc c, LATERAL generate_series(1, c.id) x ORDER BY 1";
        let item = next_item(sql).unwrap().unwrap();
        assert_eq!(item.form, Form::Comma);
        assert_eq!(item.body, "SELECT * FROM generate_series(1, c.id) AS x");

        let sql = "SELECT v FROM lc c CROSS JOIN LATERAL (VALUES (c.id * 10), (c.id)) t(v)";
        let item = next_item(sql).unwrap().unwrap();
        assert_eq!(item.body, "SELECT * FROM (VALUES (c.id * 10), (c.id)) AS t(v)");
        assert!(item.columns.is_none());

        for (words, form) in [("RIGHT", Form::Right), ("FULL OUTER", Form::Full)] {
            let sql = format!("SELECT * FROM b, a {words} JOIN LATERAL (SELECT 1 AS k) s ON s.k = a.id WHERE a.id > 0");
            let item = next_item(&sql).unwrap().unwrap();
            assert_eq!((item.form, &item.on.as_ref().unwrap().0[..]), (form, "s.k = a.id"));
            assert!(refuse_outer_read(&sql, &item).is_ok());
            let words = &words[..words.find(' ').unwrap_or(words.len())];
            assert_eq!(rewrite(&sql, &item, "t", None, &[]), format!("SELECT * FROM b, a  {words} JOIN t s ON s.k = a.id WHERE a.id > 0"));
        }
        // A row of the item is kept whatever the other side has: it may not
        // be read. One before the join may, which is not supported.
        for (read, told) in [("a", "invalid reference to FROM-clause entry for table \"a\" (DETAIL: "), ("b", "a LATERAL item of a RIGHT")] {
            let sql = format!("SELECT * FROM b, a RIGHT JOIN LATERAL (SELECT {read}.id AS k) s ON true");
            let refused = refuse_outer_read(&sql, &next_item(&sql).unwrap().unwrap()).unwrap_err();
            assert!(refused.starts_with(told), "{refused}");
        }
        assert!(next_item("SELECT lateral FROM t").is_none() || next_item("SELECT lateral FROM t").unwrap().is_err());
    }

    #[test]
    fn outer_references_are_the_preceding_items_columns() {
        let sql = "SELECT 1 FROM lc AS c JOIN other d ON d.id = c.id CROSS JOIN LATERAL \
                   (SELECT total FROM lo WHERE lo.cid = c.id AND lo.region = c.region AND lo.x = 'c.id') o";
        let item = next_item(sql).unwrap().unwrap();
        let (alias, relation, columns) = outer_references(sql, &item).unwrap().unwrap();
        assert_eq!((alias.as_str(), relation.as_str()), ("c", "lc"));
        assert_eq!(columns, ["id", "region"]);

        // Two outer items: refused.
        let sql = "SELECT 1 FROM a x, b y, LATERAL (SELECT 1 FROM t WHERE t.a = x.a AND t.b = y.b) s";
        let item = next_item(sql).unwrap().unwrap();
        assert!(outer_references(sql, &item).is_err());

        // The body's own alias shadows an outer one.
        let sql = "SELECT 1 FROM t c, LATERAL (SELECT c.n FROM u c) s";
        let item = next_item(sql).unwrap().unwrap();
        assert!(outer_references(sql, &item).unwrap().is_none());

        // Bound again in a nested subquery: refused, not substituted there.
        let sql = "SELECT 1 FROM t c, LATERAL (SELECT x.a FROM u x WHERE x.k = c.k AND EXISTS \
                   (SELECT 1 FROM w c WHERE c.n = x.a)) s";
        let item = next_item(sql).unwrap().unwrap();
        assert!(outer_references(sql, &item).is_err());
    }

    #[test]
    fn substitution_and_rewrite() {
        let body = "SELECT total FROM lo WHERE lo.cid = c.id AND note = 'c.id' AND c.idx = 1";
        assert_eq!(
            substitute(body, "c", &["id".to_string()], &["CAST('7' AS INTEGER)".to_string()]),
            "SELECT total FROM lo WHERE lo.cid = CAST('7' AS INTEGER) AND note = 'c.id' AND c.idx = 1"
        );
        let sql = "SELECT c.name, o.total FROM lc c LEFT JOIN LATERAL (SELECT 1 AS total) o ON o.total > 0 OR c.id = 1 ORDER BY 1";
        let item = next_item(sql).unwrap().unwrap();
        let words = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
        assert_eq!(
            words(&rewrite(sql, &item, "__t", Some("c"), &["id".to_string()])),
            "SELECT c.name, o.total FROM lc c LEFT JOIN __t o ON o.__lat_k1 = coalesce('v' || c.id::text, 'n') AND \
             (o.total > 0 OR c.id = 1) ORDER BY 1"
        );
        assert_eq!(key_of(None), "n");
        assert_eq!(key_of(Some("12")), "v12");
    }
}

#[cfg(test)]
mod binds_name_tests {
    use super::binds_name;

    /// A relation read under another alias leaves its name unbound; every
    /// other bare use of the name may bind it.
    #[test]
    fn a_relation_given_another_alias_does_not_bind_its_name() {
        for body in [
            "SELECT max(x.v) FROM u7 x WHERE x.g = u7.g",
            "SELECT count(*) FROM u7 AS x WHERE x.g = u7.g",
            "SELECT count(*) FROM u7 x JOIN u7 y ON y.id = x.id WHERE x.g = u7.g",
            "SELECT 1 FROM other o WHERE o.g = u7.g",
            "SELECT 'u7' FROM other o WHERE o.g = u7.g",
            "SELECT 1 FROM other o, u7 x WHERE x.g = u7.g",
            "SELECT 1 FROM other o, ONLY u7 AS x WHERE x.g = u7.g",
        ] {
            assert!(!binds_name(body, "u7"), "{body}");
        }
        for body in [
            // Unaliased, the name is the inner relation's.
            "SELECT count(*) FROM u7 WHERE u7.g = 1",
            "SELECT count(*) FROM u7",
            "SELECT 1 FROM other o JOIN u7 ON u7.id = o.id",
            // Bound as an alias, here or deeper.
            "SELECT 1 FROM other u7 WHERE u7.g = 1",
            "SELECT 1 FROM other AS u7",
            "SELECT (SELECT c.n FROM v u7 WHERE u7.n = 1) FROM other o",
            "SELECT 1 FROM u7 u7",
            "SELECT 1 FROM other o, u7 WHERE o.g = u7.g",
            // Not placed: after another comma, or anywhere else.
            "SELECT o.g, u7 x FROM other o",
            "SELECT 1 FROM f(o, u7 x) o",
            "SELECT u7 FROM other o",
        ] {
            assert!(binds_name(body, "u7"), "{body}");
        }
    }
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// The runs each outer relation's `LATERAL` items took, by relation name.
    static RUNS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    /// The outer-item copies narrowed by the statement's filter, by alias.
    static NARROWED: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_narrowed_copy(alias: &str) {
        *NARROWED.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The narrowed copies recorded for `alias`, forgotten.
    pub(crate) fn take_narrowed_copies(alias: &str) -> usize {
        NARROWED.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    /// The items built as a constant (one outer tuple), by outer alias.
    static CONSTANTS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_constant(alias: &str) {
        *CONSTANTS.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The items joined as their grouped query (`grouped_join`), by outer
    /// alias.
    static GROUPED_JOINS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_grouped_join(alias: &str) {
        *GROUPED_JOINS.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The grouped joins narrowed to the statement's keys
    /// (`joined_outer_keys`), by outer alias.
    static NARROWED_GROUPS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_narrowed(alias: &str) {
        *NARROWED_GROUPS.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The narrowed grouped joins recorded for `alias`, forgotten.
    pub(crate) fn take_narrowed_groups(alias: &str) -> usize {
        NARROWED_GROUPS.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    /// The grouped joins recorded for `alias`, forgotten.
    pub(crate) fn take_grouped_joins(alias: &str) -> usize {
        GROUPED_JOINS.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    /// The constant items recorded for `alias`, forgotten.
    pub(crate) fn take_constants(alias: &str) -> usize {
        CONSTANTS.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    /// The items asked once for every outer value (`batched_body`), by
    /// outer alias.
    static BATCHED: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_batched(alias: &str) {
        *BATCHED.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The batched items recorded for `alias`, forgotten.
    pub(crate) fn take_batched(alias: &str) -> usize {
        BATCHED.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    /// The statements whose outer rows were cut to their LIMIT first
    /// (`limited_outer`), by outer alias.
    static LIMITED: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_limited(alias: &str) {
        *LIMITED.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The cuts recorded for `alias`, forgotten.
    pub(crate) fn take_limited(alias: &str) -> usize {
        LIMITED.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    /// The outer-item copies made of the columns the statement names only
    /// (`pruned_copy`), by alias.
    static PRUNED: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub(crate) fn record_pruned_copy(alias: &str) {
        *PRUNED.lock().unwrap().get_or_insert_with(HashMap::new).entry(alias.to_string()).or_default() += 1;
    }

    /// The pruned copies recorded for `alias`, forgotten.
    pub(crate) fn take_pruned_copies(alias: &str) -> usize {
        PRUNED.lock().unwrap().as_mut().and_then(|m| m.remove(alias)).unwrap_or(0)
    }

    pub(crate) fn record_runs(relation: &str, runs: usize) {
        *RUNS.lock().unwrap().get_or_insert_with(HashMap::new).entry(relation.to_string()).or_default() += runs;
    }

    /// The runs recorded so far for `relation`, and for the relations a
    /// statement whose outer item is `alias` materialised in its place (an
    /// item after the first reads the earlier ones' join, `__cte_<alias>_…`),
    /// and forgets them.
    pub(crate) fn take_runs(relation: &str, alias: &str) -> usize {
        let derived = format!("__cte_{alias}_");
        let mut runs = RUNS.lock().unwrap();
        let Some(map) = runs.as_mut() else { return 0 };
        let names: Vec<String> = map.keys().filter(|k| *k == relation || k.starts_with(&derived)).cloned().collect();
        names.iter().filter_map(|k| map.remove(k)).sum()
    }
}

#[cfg(test)]
mod multibyte_tests {
    use super::*;

    /// A multibyte character where `AS` or `ON` would be read — after the
    /// item, after a FROM relation — cut through it ("end byte index 17 is
    /// not a char boundary"). Every position, as the live sweep puts it.
    #[test]
    fn a_multibyte_character_where_a_keyword_is_read_is_not_cut() {
        let base = "SELECT * FROM t AS l LEFT JOIN LATERAL (SELECT b FROM u WHERE u.b = l.b) AS r ON true";
        for at in (0..=base.len()).filter(|&i| base.is_char_boundary(i)) {
            for ch in ["Δ", "😀"] {
                let sql = format!("{}{}{}", &base[..at], ch, &base[at..]);
                if let Some(Ok(item)) = next_item(&sql) {
                    let _ = outer_references(&sql, &item);
                }
            }
        }
        let item = next_item(base).expect("an item").expect("parses");
        assert!(outer_references(base, &item).expect("reads").is_some());
    }
}

#[cfg(test)]
mod unquote_plain_qualified_tests {
    use super::unquote_plain_qualified as u;

    #[test]
    fn plain_quoted_parts_are_unquoted_and_the_rest_kept() {
        assert_eq!(u(r#"SELECT "d"."id", (SELECT "p"."x" FROM pt AS "p" WHERE "d"."id" = "p"."tagsid") FROM tags AS "d""#),
            r#"SELECT d.id, (SELECT p.x FROM pt AS "p" WHERE d.id = p.tagsid) FROM tags AS "d""#);
        assert_eq!(u(r#""d".id + d."id" + d.id"#), "d.id + d.id + d.id");
        // A part in mixed case is unquoted; a reserved word and a name with
        // a space keep their quotes.
        assert_eq!(u(r#""D"."id" + "d"."Id" + "d"."a b""#), r#"D.id + d.Id + d."a b""#);
        assert_eq!(u(r#""Blog"."Id" = "Po"."BlogId" AND "Order"."Id" = 1"#), r#"Blog.Id = Po.BlogId AND "Order".Id = 1"#);
        assert_eq!(u(r#"b."BlogId" = "p"."Id" AND b."Order" > b."Id2" AND b."2x" = 1"#), r#"b.BlogId = p.Id AND b."Order" > b.Id2 AND b."2x" = 1"#);
        assert_eq!(u(r#"'"d"."id"' || "d"."id""#), r#"'"d"."id"' || d.id"#);
        assert_eq!(u(r#""s"."t"."c" + "denevcloud․erp․x"."c""#), r#""s"."t"."c" + "denevcloud․erp․x".c"#);
        assert_eq!(u("no quotes at all"), "no quotes at all");
        // The catalogue's qualifier is left out, as it is without quotes.
        assert_eq!(u(r#""pg_catalog"."id" + "pg_catalog".v + "pg_catalog"."t"."c""#), r#"id + v + "pg_catalog"."t"."c""#);
    }
}

#[cfg(test)]
mod read_where_tests {
    use super::read_where;

    #[test]
    fn a_value_is_read_where_the_outer_item_is() {
        let others = [("__v".to_string(), Some("CAST('0' AS BIGINT)".to_string())), ("__v2".to_string(), None)];
        let sql = "SELECT __cs0.__v AS \"count\", __cs0.__v2, __cs01.__v, '__cs0.__v' FROM t WHERE __cs0.__v = 0";
        assert_eq!(
            read_where(sql, "__cs0", "y.r IS NOT NULL", &others, false),
            "SELECT (CASE WHEN y.r IS NOT NULL THEN __cs0.__v ELSE CAST('0' AS BIGINT) END) AS \"count\", __cs0.__v2, __cs01.__v, \
             '__cs0.__v' FROM t WHERE (CASE WHEN y.r IS NOT NULL THEN __cs0.__v ELSE CAST('0' AS BIGINT) END) = 0"
        );
        assert_eq!(
            read_where("SELECT __cs0.__v2", "__cs0", "y.r IS NOT NULL", &others, true),
            "SELECT (CASE WHEN y.r IS NOT NULL THEN __cs0.__v2 END)"
        );
    }
}

#[cfg(test)]
mod exists_filter_tests {
    use super::exists_reads_only;

    /// An EXISTS over the outer item and its own relations filters which
    /// outer values run; anything it cannot vouch for does not.
    #[test]
    fn an_exists_over_its_own_relations_filters() {
        let tag = "EXISTS (SELECT 1 FROM \"producttags\" AS d0 INNER JOIN \"tags\" AS d1 ON d0.tagsid = d1.id \
                   WHERE d.id = d0.productsid AND d1.content = 'Realme C53')";
        assert!(exists_reads_only(tag, "d"));
        assert!(exists_reads_only("NOT EXISTS (SELECT 1 FROM t x WHERE x.k = d.id AND x.v = '1'::uuid)", "d"));
        // As it reaches the check after `unquote_plain_qualified`: quoted
        // relation names (U+2024 dots) and quoted lone aliases.
        assert!(exists_reads_only(
            "EXISTS (SELECT 1 FROM \"denevcloud\u{2024}erp\u{2024}producttags\" AS \"d0\" INNER JOIN \"denevcloud\u{2024}erp\u{2024}tags\" AS \"d1\" \
             ON d0.tagsid = d1.id WHERE d.id = d0.productsid AND d1.content IN ('Samsung Galaxy A14', 'Samsung Galaxy A14 5G'))",
            "d"
        ));
        assert!(exists_reads_only("EXISTS (SELECT 1 FROM t AS \"x\" WHERE x.k = d.id)", "\"d\""));
        // Its select list is not read: the SQL Server front end's `SELECT
        // CAST(1 AS integer)`.
        assert!(exists_reads_only(
            "EXISTS (SELECT CAST(1 AS integer) FROM \"tags\" AS d0 INNER JOIN \"t\" AS d1 ON d0.tid = d1.id WHERE d.id = d0.pid AND d1.content IN ('a', 'b'))",
            "d"
        ));
        // Another item's column, a call, a nested subquery, a parameter, a
        // bare word that could be any column.
        assert!(!exists_reads_only("EXISTS (SELECT 1 FROM t x WHERE x.k = e.id)", "d"));
        assert!(!exists_reads_only("EXISTS (SELECT 1 FROM t x WHERE x.k = d.id AND random() > 0.5)", "d"));
        assert!(!exists_reads_only("EXISTS (SELECT 1 FROM t x WHERE x.k IN (SELECT y.k FROM u y))", "d"));
        // A list of values is as decided as `=`.
        assert!(exists_reads_only("EXISTS (SELECT 1 FROM t x WHERE x.k = d.id AND x.v IN ('a', 'b'))", "d"));
        assert!(!exists_reads_only("EXISTS (SELECT 1 FROM t x WHERE x.k = $1)", "d"));
        assert!(!exists_reads_only("EXISTS (SELECT 1 FROM t x WHERE x.k = id)", "d"));
        assert!(!exists_reads_only("EXISTS (SELECT 1 FROM t x) OR d.id = 1", "d"));
        assert!(!exists_reads_only("d.id = 1", "d"));
    }
}

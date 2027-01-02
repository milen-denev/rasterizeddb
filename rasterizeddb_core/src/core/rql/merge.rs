//! `MERGE`, as PostgreSQL 17 has it: `MERGE INTO target [AS] alias USING
//! source [AS] alias ON condition`, then `WHEN MATCHED`, `WHEN NOT MATCHED
//! [BY TARGET]` and `WHEN NOT MATCHED BY SOURCE` clauses, each with an
//! optional `AND condition` and an action, and an optional `RETURNING` (with
//! `merge_action()`). Parsed here; run by `pgwire::merge_exec`.

use crate::core::rql::join::find_keyword;
use crate::core::rql::lock_set::{Tok, is_kw, past_parens, reserved, tokens_spanned};

/// A refusal: its SQLSTATE and message.
pub type Refusal = (&'static str, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenKind {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// `UPDATE SET col = expr, …`.
    Update(Vec<(String, String)>),
    Delete,
    /// `INSERT [(cols)] VALUES (exprs)`; `values` `None` for `DEFAULT
    /// VALUES`.
    Insert { columns: Option<Vec<String>>, values: Option<Vec<String>> },
    Nothing,
}

impl Action {
    /// What `merge_action()` reports for it.
    pub fn word(&self) -> &'static str {
        match self {
            Action::Update(_) => "UPDATE",
            Action::Delete => "DELETE",
            Action::Insert { .. } => "INSERT",
            Action::Nothing => "",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WhenClause {
    pub kind: WhenKind,
    pub condition: Option<String>,
    pub action: Action,
}

/// A `MERGE`, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Merge {
    pub target: String,
    pub target_alias: String,
    /// The source as it can follow `FROM` (`src AS s`, `(SELECT …) AS s`,
    /// `(VALUES …) AS s(a, b)`).
    pub source: String,
    pub source_alias: String,
    pub on: String,
    pub clauses: Vec<WhenClause>,
    pub returning: Option<String>,
}

fn ident(word: &str) -> String {
    let w = word.trim();
    if w.starts_with('"') && w.ends_with('"') && w.len() >= 2 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    }
}

/// PostgreSQL's refusal of the token at `at` of `text`, or of its end.
fn near(text: &str, spans: &[std::ops::Range<usize>], at: usize) -> Refusal {
    let message = match spans.get(at).and_then(|span| text.get(span.clone())) {
        Some(word) => format!("syntax error at or near \"{word}\""),
        None => "syntax error at end of input".to_string(),
    };
    ("42601", message)
}

/// `name [*] [[AS] alias]`: the relation and its alias. A word more is no
/// part of either: `MERGE INTO t AS a WHERE a.id = 1 USING …` lost its
/// condition.
fn relation_and_alias(text: &str) -> Result<(String, String), Refusal> {
    let (toks, spans) = tokens_spanned(text);
    let word = |i: usize| matches!(toks.get(i), Some(Tok::Word { .. }));
    if toks.first().is_some_and(|t| is_kw(t, "ONLY")) && word(1) {
        return Err(("0A000", "MERGE INTO ONLY is not supported".to_string()));
    }
    if !word(0) {
        return Err(near(text, &spans, 0));
    }
    let mut at = 0;
    while toks.get(at + 1) == Some(&Tok::Punct('.')) && word(at + 2) {
        at += 2;
    }
    let name = ident(&text[spans[at].clone()]);
    at += 1;
    if toks.get(at) == Some(&Tok::Punct('*')) {
        at += 1;
    }
    let named = toks.get(at).is_some_and(|t| is_kw(t, "AS"));
    at += usize::from(named);
    let mut alias = name.clone();
    match toks.get(at) {
        Some(t @ Tok::Word { .. }) if names_a_relation(t) => {
            alias = ident(&text[spans[at].clone()]);
            at += 1;
        }
        None if !named => {}
        _ => return Err(near(text, &spans, at)),
    }
    if at < toks.len() { Err(near(text, &spans, at)) } else { Ok((name, alias)) }
}

/// Whether the word can be an alias.
fn names_a_relation(word: &Tok<'_>) -> bool {
    !reserved(word) || ["CONFLICT", "SET", "VALUES"].iter().any(|w| is_kw(word, w))
}

/// The refusal of what is written after a source's alias: `USING u AS s WHERE
/// …`. A join is read as it is by who runs it.
fn after_source(text: &str) -> Option<Refusal> {
    let (toks, spans) = tokens_spanned(text);
    let mut depth = 0usize;
    for tok in &toks {
        match tok {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            t if depth == 0 && ["JOIN", "LATERAL", "ORDINALITY", "TABLESAMPLE", "ROWS"].iter().any(|w| is_kw(t, w)) => return None,
            _ => {}
        }
    }
    let is = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let mut at = usize::from(toks.first().is_some_and(|t| is_kw(t, "ONLY")));
    if !is(at, '(') {
        while is(at + 1, '.') {
            at += 2;
        }
        at += 1;
    }
    if is(at, '(') {
        at = past_parens(&toks, at);
    }
    at += usize::from(is(at, '*'));
    let named = toks.get(at).is_some_and(|t| is_kw(t, "AS"));
    at += usize::from(named);
    let alias = matches!(toks.get(at), Some(t @ Tok::Word { .. }) if names_a_relation(t));
    at += usize::from(alias);
    // Its columns, or a function's: `f() AS (a int)`.
    if (alias || named) && is(at, '(') {
        at = past_parens(&toks, at);
    }
    (at < toks.len()).then(|| near(text, &spans, at))
}

/// The refusal of a token at the top level of the expression `text` that
/// belongs to no expression: a comma, a clause's word (`ON t.id = s.id WHERE
/// …`), a `WHEN` of no `CASE`.
fn past_expression(text: &str) -> Option<Refusal> {
    const CLAUSES: &[&str] =
        &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "RETURNING", "WINDOW"];
    // After one of these an operand stands, which may be a column of such a
    // name, or a name for one.
    const BEFORE_AN_OPERAND: &[&str] =
        &["AS", "AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE", "TO", "BETWEEN", "FROM", "ESCAPE", "CASE", "WHEN", "THEN", "ELSE", "WITHIN", "SYMMETRIC"];
    let (toks, spans) = tokens_spanned(text);
    let (mut depth, mut cases) = (0usize, 0usize);
    for (i, tok) in toks.iter().enumerate() {
        let before = i.checked_sub(1).map(|p| &toks[p]);
        match tok {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            _ if depth > 0 || before == Some(&Tok::Punct('.')) => {}
            Tok::Punct(',' | ';') => return Some(near(text, &spans, i)),
            t if is_kw(t, "CASE") => cases += 1,
            t if is_kw(t, "END") => cases = cases.saturating_sub(1),
            t if is_kw(t, "WHEN") && cases == 0 => return Some(near(text, &spans, unknown_when(&toks, i))),
            t if CLAUSES.iter().any(|w| is_kw(t, w)) => {
                let operand = match before {
                    None => !is_kw(t, "WHERE"),
                    Some(Tok::Punct(c)) => !matches!(c, ')' | ']'),
                    Some(Tok::Other) => false,
                    Some(word) => BEFORE_AN_OPERAND.iter().any(|w| is_kw(word, w)),
                };
                if !operand {
                    return Some(near(text, &spans, i));
                }
            }
            _ => {}
        }
    }
    None
}

/// The token of the clause at `at` that PostgreSQL would stop at: in a `WHEN`
/// no reader took for a clause's, the word that is not `MATCHED`.
fn unknown_when(toks: &[Tok<'_>], at: usize) -> usize {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    match (kw(at, "WHEN"), kw(at + 1, "NOT")) {
        (true, true) => at + 2,
        (true, false) => at + 1,
        _ => at,
    }
}

/// The parts of a comma list, none of them empty.
fn listed(text: &str) -> Result<Vec<&str>, Refusal> {
    let parts = crate::core::sql_scan::split_top_level(text, b',');
    // The splitter leaves out an empty last one.
    if parts.is_empty() || tokens_spanned(text).0.last() == Some(&Tok::Punct(',')) {
        return Err(("42601", "syntax error at or near \")\"".to_string()));
    }
    if parts.iter().any(|p| p.is_empty()) {
        return Err(("42601", "syntax error at or near \",\"".to_string()));
    }
    Ok(parts)
}

/// The alias a `USING` source is known by: the word after it (past a column
/// list, `AS s(a, b)`), or a bare table's own name; `None` for a subquery
/// with no alias.
fn source_alias(source: &str) -> Option<String> {
    let mut s = source.trim();
    // A trailing `(…)` after a word is that alias's column list.
    if s.ends_with(')') {
        let bytes = s.as_bytes();
        let mut depth = 0i32;
        let mut open = None;
        for i in (0..bytes.len()).rev() {
            match bytes[i] {
                b')' => depth += 1,
                b'(' => {
                    depth -= 1;
                    if depth == 0 {
                        open = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let open = open?;
        let before = s[..open].trim_end();
        if before.ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '"') {
            s = before;
        } else {
            return None;
        }
    }
    let words: Vec<&str> = s.split_whitespace().collect();
    let last = *words.last()?;
    if last.ends_with(')') {
        return None;
    }
    Some(ident(crate::core::sql_scan::last_name_segment(last)))
}

/// A `WITH` statement that has a `MERGE`, after its definitions or as one of
/// them (`x AS (MERGE … RETURNING …)`).
#[derive(Debug)]
pub struct WithMerge {
    pub defs: Vec<crate::core::rql::cte::CteDef>,
    /// The statement after the definitions.
    pub rest: String,
    /// The table it makes, for a `CREATE TABLE … AS WITH …`.
    pub makes: Option<Makes>,
}

/// The `CREATE TABLE … AS` around a query.
#[derive(Debug, PartialEq, Eq)]
pub struct Makes {
    /// All of it up to the query.
    pub head: String,
    /// False for `WITH NO DATA`, which does not run the query.
    pub with_data: bool,
}

/// Reads a [`WithMerge`]; `None` for any other statement.
pub fn split_with_merge(sql: &str) -> Option<WithMerge> {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    if !crate::core::rql::cte::has_with_clause(sql) {
        // `CREATE TABLE t AS WITH …`.
        if !starts_with_keyword(sql.trim_start(), "CREATE") || !contains_ignore_ascii_case(sql, b"merge") {
            return None;
        }
        let made = crate::core::rql::ctas::parse(sql)?;
        let mut with = split_with_merge(&made.query).filter(|with| with.makes.is_none() && !is_merge(&with.rest))?;
        with.makes = Some(Makes { head: sql[..made.query_span.start].to_string(), with_data: made.with_data });
        return Some(with);
    }
    if !contains_ignore_ascii_case(sql, b"merge") {
        return None;
    }
    let (defs, rest) = crate::core::rql::cte::split_with(sql).ok()??;
    let rest = after_leading_comments(rest.trim()).trim_end().trim_end_matches(';').trim_end().to_string();
    // Only a query or a write follows a WITH.
    let follows = rest.starts_with('(')
        || is_merge(&rest)
        || ["SELECT", "INSERT", "UPDATE", "DELETE", "VALUES", "TABLE"].iter().any(|w| starts_with_keyword(&rest, w));
    if !follows {
        return None;
    }
    let merges = is_merge(&rest) || defs.iter().any(|d| is_merge(after_leading_comments(d.body.trim())));
    merges.then_some(WithMerge { defs, rest, makes: None })
}

/// The tables the `MERGE`s of `sql` write: of a `MERGE`, and of a `WITH`
/// that has one.
pub fn targets(sql: &str) -> Vec<String> {
    let target = |text: &str| parse_merge(text).and_then(Result::ok).map(|merge| merge.target);
    if let Some(target) = target(sql) {
        return vec![target];
    }
    let Some(with) = split_with_merge(sql) else { return Vec::new() };
    let bodies = with.defs.iter().map(|d| crate::core::sql_scan::after_leading_comments(d.body.trim()));
    bodies.chain(std::iter::once(with.rest.as_str())).filter_map(target).collect()
}

/// Whether `text` begins as a `MERGE INTO`.
pub(crate) fn is_merge(text: &str) -> bool {
    let word = |text: &str, word: &str| {
        text.get(..word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word)) && text[word.len()..].starts_with(char::is_whitespace)
    };
    word(text, "MERGE") && word(text[5..].trim_start(), "INTO")
}

/// Parses a `MERGE`; `None` for any other statement.
pub fn parse_merge(sql: &str) -> Option<Result<Merge, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    // PostgreSQL's MERGE is `MERGE INTO`; any other word after MERGE is
    // another statement's (`MERGE BRANCH dev`), which its own handler reads.
    is_merge(text).then(|| parse(text))
}

fn parse(text: &str) -> Result<Merge, Refusal> {
    let syntax = |what: &str| ("42601", format!("syntax error in MERGE: {what}"));
    let into = find_keyword(text, "INTO", 0).ok_or_else(|| syntax("expected INTO"))? + 4;
    let using = find_keyword(text, "USING", into).ok_or_else(|| syntax("expected USING"))?;
    let (target, target_alias) = relation_and_alias(&text[into..using])?;
    let on = find_keyword(text, "ON", using).ok_or_else(|| syntax("expected ON"))?;
    let source = text[using + 5..on].trim().to_string();
    if source.is_empty() {
        return Err(syntax("expected a source"));
    }
    if let Some(refusal) = after_source(&source) {
        return Err(refusal);
    }
    let source_alias = source_alias(&source).ok_or_else(|| {
        // One with a table whose columns are not known where it is read
        // (`rql::merge_join`).
        ("0A000", "the source of this MERGE needs a name: write it as a subquery, USING (SELECT …) AS s".to_string())
    })?;
    let first_when = crate::core::rql::join::find_outside_case(text, "WHEN", on).ok_or_else(|| syntax("expected WHEN"))?;
    let on_cond = text[on + 2..first_when].trim().to_string();
    // Without one every row of the target matched.
    if tokens_spanned(&on_cond).0.is_empty() {
        return Err(("42601", format!("syntax error at or near \"{}\"", &text[first_when..first_when + 4])));
    }
    if let Some(refusal) = past_expression(&on_cond) {
        return Err(refusal);
    }
    let returning_at = find_keyword(text, "RETURNING", first_when);
    let clauses_text = &text[first_when..returning_at.unwrap_or(text.len())];
    let returning = returning_at.map(|at| text[at + 9..].trim().to_string());
    if let Some(list) = &returning {
        let end = |_| ("42601", "syntax error at end of input".to_string());
        if let Some(refusal) = listed(list).map_err(end)?.into_iter().find_map(past_expression) {
            return Err(refusal);
        }
    }

    // Each clause runs from its WHEN to the next top-level WHEN that opens
    // a clause (`WHEN [NOT] MATCHED`), not a CASE's WHEN.
    let mut starts = Vec::new();
    let mut from = 0;
    while let Some(at) = crate::core::rql::join::find_outside_case(clauses_text, "WHEN", from) {
        use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
        let mut after = after_leading_comments(&clauses_text[at + 4..]);
        if starts_with_keyword(after, "NOT") {
            after = after_leading_comments(&after[3..]);
        }
        if starts_with_keyword(after, "MATCHED") {
            starts.push(at);
        }
        from = at + 4;
    }
    // One before the first that is read would be lost.
    if starts.first() != Some(&0) {
        let (toks, spans) = tokens_spanned(clauses_text);
        return Err(near(clauses_text, &spans, unknown_when(&toks, 0)));
    }
    let mut clauses = Vec::new();
    for (i, start) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(clauses_text.len());
        clauses.push(clause(clauses_text[start + 4..end].trim())?);
    }
    Ok(Merge { target, target_alias, source, source_alias, on: on_cond, clauses, returning })
}

/// `(a, b) = (x, y)` or `= ROW(x, y)`: each column with its value.
fn row_assignment(columns: &str, row: &str) -> Result<Vec<(String, String)>, Refusal> {
    use crate::core::sql_scan::{matching_close, split_top_level};
    let list = |text: &str| -> Option<Vec<String>> {
        let whole = text.starts_with('(') && matching_close(text, 0) == Some(text.len() - 1);
        whole.then(|| split_top_level(&text[1..text.len() - 1], b',').into_iter().map(|p| p.trim().to_string()).collect())
    };
    let called = row.get(..3).is_some_and(|w| w.eq_ignore_ascii_case("ROW")) && row[3..].trim_start().starts_with('(');
    let row = if called { row[3..].trim_start() } else { row };
    let refused = || ("0A000", "MERGE UPDATE SET (a, b) = … takes a row of values or a plain SELECT here".to_string());
    let (Some(columns), Some(values)) = (list(columns), list(row)) else { return Err(refused()) };
    let query = |words: &[&str]| values.first().is_some_and(|v| words.iter().any(|w| crate::core::sql_scan::starts_with_keyword(v, w)));
    if !called && query(&["SELECT"]) {
        return query_assignment(&columns, row);
    }
    if !called && query(&["WITH", "VALUES", "TABLE"]) {
        return Err(refused());
    }
    if columns.len() != values.len() {
        return Err(("42601", "number of columns does not match number of values".to_string()));
    }
    Ok(columns.iter().map(|c| ident(crate::core::sql_scan::last_name_segment(c))).zip(values).collect())
}

/// `(a, b) = (SELECT x, y FROM …)`: each column with a query of its own value,
/// as an `UPDATE`'s are written (`sql_scan::row_assignments`).
fn query_assignment(columns: &[String], query: &str) -> Result<Vec<(String, String)>, Refusal> {
    let names: Vec<String> = (1..=columns.len()).map(|n| format!("c{n}")).collect();
    let text = crate::core::sql_scan::row_assignments(&format!("UPDATE t SET ({}) = {query}", names.join(", "))).map_err(|e| ("42601", e))?;
    let unread = || ("0A000", "a query of MERGE UPDATE SET (a, b) = (SELECT …) cannot be read here".to_string());
    let list = text.as_deref().and_then(|text| text.strip_prefix("UPDATE t SET ")).ok_or_else(unread)?;
    let values = crate::core::sql_scan::split_top_level(list, b',');
    if values.len() != columns.len() {
        return Err(unread());
    }
    let mut out = Vec::with_capacity(columns.len());
    for (column, item) in columns.iter().zip(values) {
        let (_, value) = item.split_once('=').ok_or_else(unread)?;
        out.push((ident(crate::core::sql_scan::last_name_segment(column)), value.trim().to_string()));
    }
    Ok(out)
}

fn clause(text: &str) -> Result<WhenClause, Refusal> {
    let syntax = |what: &str| ("42601", format!("syntax error in MERGE: {what}"));
    let upper = text.to_ascii_uppercase();
    let (kind, rest) = if upper.starts_with("MATCHED") {
        (WhenKind::Matched, &text[7..])
    } else if upper.starts_with("NOT") {
        let after = text[3..].trim_start();
        let upper_after = after.to_ascii_uppercase();
        if !upper_after.starts_with("MATCHED") {
            return Err(syntax("expected NOT MATCHED"));
        }
        let after = after[7..].trim_start();
        let (toks, spans) = tokens_spanned(after);
        let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
        if kw(0, "BY") && kw(1, "SOURCE") {
            (WhenKind::NotMatchedBySource, &after[spans[1].end..])
        } else if kw(0, "BY") && kw(1, "TARGET") {
            (WhenKind::NotMatchedByTarget, &after[spans[1].end..])
        } else {
            (WhenKind::NotMatchedByTarget, after)
        }
    } else {
        return Err(syntax("expected MATCHED or NOT MATCHED"));
    };
    let then = crate::core::rql::join::find_outside_case(rest, "THEN", 0).ok_or_else(|| syntax("expected THEN"))?;
    let head = rest[..then].trim();
    let condition = if head.is_empty() {
        None
    } else if head.len() >= 3 && head.as_bytes()[..3].eq_ignore_ascii_case(b"AND") {
        let condition = head[3..].trim();
        if !head[3..].starts_with(|c: char| c.is_whitespace() || !(c.is_alphanumeric() || c == '_')) {
            return Err(syntax(&format!("unexpected \"{head}\"")));
        }
        if tokens_spanned(condition).0.is_empty() {
            return Err(("42601", "syntax error at or near \"THEN\"".to_string()));
        }
        if let Some(refusal) = past_expression(condition) {
            return Err(refusal);
        }
        Some(condition.to_string())
    } else {
        return Err(syntax(&format!("unexpected \"{head}\"")));
    };
    let action_text = rest[then + 4..].trim();
    // Every word of it is read: `DELETE WHERE …`, or a misspelt `WHEN` after
    // it, was left out and the action done to every row that matched.
    let (toks, spans) = tokens_spanned(action_text);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let ends = |at: usize| if at < toks.len() { Err(near(action_text, &spans, unknown_when(&toks, at))) } else { Ok(()) };
    let action = if kw(0, "DO") {
        if !kw(1, "NOTHING") {
            return Err(near(action_text, &spans, 1));
        }
        ends(2)?;
        Action::Nothing
    } else if kw(0, "DELETE") {
        ends(1)?;
        Action::Delete
    } else if kw(0, "UPDATE") {
        if !kw(1, "SET") {
            return Err(near(action_text, &spans, 1));
        }
        let set = spans[1].end;
        let mut assignments = Vec::new();
        for piece in listed(&action_text[set..]).map_err(|_| syntax("SET needs column = expression"))? {
            let (column, expr) = piece.split_once('=').ok_or_else(|| syntax("SET needs column = expression"))?;
            if tokens_spanned(expr).0.is_empty() {
                return Err(syntax("SET needs column = expression"));
            }
            if let Some(refusal) = past_expression(expr) {
                return Err(refusal);
            }
            let column = column.trim();
            if column.starts_with('(') {
                assignments.extend(row_assignment(column, expr.trim())?);
                continue;
            }
            assignments.push((ident(crate::core::sql_scan::last_name_segment(column)), expr.trim().to_string()));
        }
        Action::Update(assignments)
    } else if kw(0, "INSERT") {
        // What stands between the parenthesis at `open` and its own, and the
        // token past that.
        let between = |open: usize| -> Result<(&str, usize), Refusal> {
            let past = past_parens(&toks, open);
            match toks[open + 1..past].last() {
                Some(Tok::Punct(')')) => Ok((&action_text[spans[open].end..spans[past - 1].start], past)),
                _ => Err(syntax("unbalanced parentheses in INSERT")),
            }
        };
        let (columns, at) = if toks.get(1) == Some(&Tok::Punct('(')) {
            let (list, past) = between(1)?;
            (Some(listed(list)?.into_iter().map(ident).collect()), past)
        } else {
            (None, 1)
        };
        if kw(at, "OVERRIDING") {
            return Err(("0A000", "MERGE INSERT OVERRIDING is not supported yet".to_string()));
        }
        if kw(at, "DEFAULT") && kw(at + 1, "VALUES") {
            ends(at + 2)?;
            Action::Insert { columns, values: None }
        } else if kw(at, "VALUES") {
            if toks.get(at + 1) != Some(&Tok::Punct('(')) {
                return Err(near(action_text, &spans, at + 1));
            }
            let (list, past) = between(at + 1)?;
            ends(past)?;
            let values = listed(list)?.into_iter().map(|v| v.trim().to_string()).collect();
            Action::Insert { columns, values: Some(values) }
        } else {
            return Err(syntax("INSERT needs VALUES or DEFAULT VALUES"));
        }
    } else {
        return Err(syntax(&format!("unexpected action \"{action_text}\"")));
    };
    match (&kind, &action) {
        (WhenKind::NotMatchedByTarget, Action::Update(_) | Action::Delete) => {
            return Err(syntax("WHEN NOT MATCHED [BY TARGET] can only INSERT or DO NOTHING"));
        }
        (WhenKind::Matched | WhenKind::NotMatchedBySource, Action::Insert { .. }) => {
            return Err(syntax("INSERT is only allowed in WHEN NOT MATCHED [BY TARGET]"));
        }
        _ => {}
    }
    Ok(WhenClause { kind, condition, action })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Words the clauses do not have: each was left out, and the action done
    /// to every row that matched.
    #[test]
    fn a_word_of_no_clause_is_refused() {
        let refusal = |sql: &str| parse_merge(sql).unwrap().err();
        for (then, word) in [
            ("MATCHED THEN DELETE WHERE t.id = 2", "WHERE"),
            ("MATCHED THEN DELETE LIMIT 1", "LIMIT"),
            ("MATCHED THEN DELETE AND t.id = 2", "AND"),
            ("MATCHED THEN DELETE junk", "junk"),
            ("MATCHED THEN DELETE WHEN MATCHD AND t.id = 3 THEN DO NOTHING", "MATCHD"),
            ("MATCHED THEN DELETE WHEN NOT MATCHD THEN INSERT (id) VALUES (s.id)", "MATCHD"),
            ("MATCHD THEN DO NOTHING WHEN MATCHED THEN DELETE", "MATCHD"),
            ("MATCHED THEN DO NOTHING junk", "junk"),
            ("MATCHED THEN DO junk", "junk"),
            ("MATCHED THEN UPDATE WHERE t.id = 1 SET v = 1", "WHERE"),
            ("MATCHED THEN UPDATE t SET v = 1", "t"),
            ("MATCHED THEN UPDATE SET v = 1 WHERE t.id = 2", "WHERE"),
            ("MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHD THEN DELETE", "MATCHD"),
            ("MATCHED AND t.id = 1 WHERE true THEN DELETE", "WHERE"),
            ("MATCHED AND t.id = 1, THEN DELETE", ","),
            ("NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 1) WHERE s.id > 5", "WHERE"),
            ("NOT MATCHED THEN INSERT (id, v) VALUES (1, 1), (2, 2)", ","),
            ("NOT MATCHED THEN INSERT (id, v) junk VALUES (1, 1)", ""),
            ("NOT MATCHED THEN INSERT VALUES junk (1, 1)", "junk"),
            ("NOT MATCHED THEN INSERT (id,) VALUES (1)", ")"),
            ("MATCHED AND THEN DELETE", ""),
            ("MATCHED THEN UPDATE SET v = 1,", ""),
            ("MATCHED THEN UPDATE SET", ""),
            ("MATCHED THEN UPDATE SET v =", ""),
            ("MATCHED THEN DELETE RETURNING t.id WHERE t.id = 1", "WHERE"),
            ("NOT MATCHED THEN INSERT (id, v) VALUES (1,, 2)", ","),
            ("NOT MATCHED THEN INSERT () VALUES (1)", ")"),
            ("NOT MATCHED THEN INSERT DEFAULT VALUES junk", "junk"),
        ] {
            let sql = format!("MERGE INTO t USING s ON t.id = s.id WHEN {then}");
            let (code, message) = refusal(&sql).unwrap_or_else(|| panic!("{sql}"));
            assert_eq!(code, "42601", "{sql}");
            assert!(word.is_empty() || message == format!("syntax error at or near \"{word}\""), "{sql}: {message}");
        }
        for (head, word) in [
            ("t AS a WHERE a.id = 1 USING s ON a.id = s.id", "WHERE"),
            ("t a junk USING s ON a.id = s.id", "junk"),
            ("t WHERE USING s ON t.id = s.id", "WHERE"),
            ("t AS USING s ON t.id = s.id", ""),
            ("t USING s x junk ON t.id = x.id", "junk"),
            ("t USING s WHERE s.id = 1 ON t.id = s.id", "WHERE"),
            ("t USING (SELECT 1 AS id) x junk ON t.id = x.id", "junk"),
            ("t USING s ON", "WHEN"),
            ("t USING s ON /* n */", "WHEN"),
            ("t USING s ON WHERE t.id = s.id", "WHERE"),
            ("t USING s ON t.id = s.id WHERE s.id = 1", "WHERE"),
            ("t USING s ON t.id = s.id,", ","),
        ] {
            let sql = format!("MERGE INTO {head} WHEN MATCHED THEN DELETE");
            let (code, message) = refusal(&sql).unwrap_or_else(|| panic!("{sql}"));
            assert_eq!(code, "42601", "{sql}");
            assert!(word.is_empty() || message == format!("syntax error at or near \"{word}\""), "{sql}: {message}");
        }
        assert_eq!(refusal("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE RETURNING").unwrap().0, "42601");
        for sql in [
            "MERGE INTO t * AS a USING s ON a.id = s.id WHEN MATCHED THEN DELETE",
            "MERGE INTO public.t \"A b\" USING public.s AS x (k, v) ON \"A b\".id = x.k AND x.v IN (1, 2) WHEN MATCHED THEN DELETE",
            "MERGE INTO t USING generate_series(1, 4) g(id) ON t.id = g.id WHEN NOT MATCHED THEN INSERT VALUES (g.id, DEFAULT)",
            "MERGE INTO t USING s ON t.id = s.id WHEN NOT  MATCHED  BY  TARGET THEN INSERT (id) VALUES (s.id)",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND (t.v > 1 OR s.v IS DISTINCT FROM t.v) THEN DELETE;",
            "MERGE INTO t USING s ON t.id = CASE WHEN s.id > 1 THEN 1 ELSE 2 END WHEN MATCHED THEN DO NOTHING",
            "MERGE INTO t USING s ON t.id = s.id AND t.tags = ARRAY[1, 2] WHEN MATCHED THEN UPDATE SET v = s.limit, w = t.v + limit",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET (a, b) = (SELECT x, y FROM u WHERE u.id = s.id ORDER BY x LIMIT 1)",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN /* gone */ DELETE -- all\n WHEN NOT MATCHED THEN DO NOTHING",
            "MERGE INTO t USING a JOIN b ON a.id = b.id ON t.id = a.id WHEN MATCHED THEN DELETE",
            "MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE RETURNING *",
            "MERGE INTO t set USING s values ON set.id = values.id WHEN MATCHED THEN DELETE",
            "MERGE INTO t USING (SELECT a.id FROM a JOIN b ON a.id = b.id) AS x (id) ON t.id = x.id WHEN MATCHED THEN DELETE RETURNING t.id AS limit, CASE WHEN t.v > 1 THEN 1 END",
        ] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_merge_is_read() {
        let m = parse_merge(
            "MERGE INTO public.stock AS t USING (VALUES (1, 5), (9, 2)) AS s(id, qty) ON t.id = s.id \
             WHEN MATCHED AND s.qty = 0 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty, note = CASE WHEN s.qty > 3 THEN 'big' END \
             WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.qty) \
             WHEN NOT MATCHED BY SOURCE THEN DO NOTHING \
             RETURNING merge_action(), t.*",
        )
        .unwrap()
        .unwrap();
        assert_eq!((m.target.as_str(), m.target_alias.as_str(), m.source_alias.as_str()), ("stock", "t", "s"));
        assert_eq!(m.source, "(VALUES (1, 5), (9, 2)) AS s(id, qty)");
        assert_eq!(m.on, "t.id = s.id");
        assert_eq!(m.clauses.len(), 4);
        assert_eq!(m.clauses[0], WhenClause { kind: WhenKind::Matched, condition: Some("s.qty = 0".into()), action: Action::Delete });
        let Action::Update(set) = &m.clauses[1].action else { panic!() };
        assert_eq!(set[1], ("note".into(), "CASE WHEN s.qty > 3 THEN 'big' END".into()));
        assert_eq!(m.clauses[3].kind, WhenKind::NotMatchedBySource);
        assert_eq!(m.returning.as_deref(), Some("merge_action(), t.*"));
        let m = parse_merge("MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT DEFAULT VALUES").unwrap().unwrap();
        assert_eq!((m.target_alias.as_str(), m.source_alias.as_str()), ("t", "s"));
        assert!(parse_merge("MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN DELETE").unwrap().is_err());
        assert!(parse_merge("SELECT 1").is_none());
        let m = parse_merge("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET (a, b) = ROW(s.a, f(1, 2)), c = 3").unwrap().unwrap();
        let set = [("a", "s.a"), ("b", "f(1, 2)"), ("c", "3")].map(|(c, v)| (c.to_string(), v.to_string()));
        assert_eq!(m.clauses[0].action, Action::Update(set.to_vec()));
        let set = |query: &str| parse_merge(&format!("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET (a, \"B c\") = ({query}), d = 1")).unwrap();
        let read = [("a", "(SELECT x FROM u WHERE u.id = s.id)"), ("B c", "(SELECT round(y, 1) FROM u WHERE u.id = s.id)"), ("d", "1")];
        let read = read.map(|(c, v)| (c.to_string(), v.to_string()));
        assert_eq!(set("SELECT x, round(y, 1) FROM u WHERE u.id = s.id").unwrap().clauses[0].action, Action::Update(read.to_vec()));
        // One that may answer otherwise a second time, or give another row,
        // is the same whole query for each of its columns.
        for (query, row) in [
            ("SELECT x, f(y, 1) FROM u WHERE u.id = s.id", "SELECT x AS __row_value1, f(y, 1) AS __row_value2 FROM u WHERE u.id = s.id"),
            ("SELECT random(), 1", "SELECT random() AS __row_value1, 1 AS __row_value2 "),
            ("SELECT 1, 2 UNION SELECT 1, 2", "SELECT 1 AS __row_value1, 2 AS __row_value2 UNION SELECT 1, 2"),
            ("SELECT DISTINCT 1, 2", "SELECT DISTINCT 1 AS __row_value1, 2 AS __row_value2 "),
        ] {
            let of = |n: usize| format!("(SELECT __row_value{n} FROM ({row}) AS __row_values)");
            let whole = [("a", of(1)), ("B c", of(2)), ("d", "1".to_string())].map(|(c, v)| (c.to_string(), v));
            assert_eq!(set(query).unwrap().clauses[0].action, Action::Update(whole.to_vec()), "{query}");
        }
        for (query, code) in [("SELECT x FROM u", "42601"), ("VALUES (1, 2)", "0A000")] {
            assert_eq!(set(query).unwrap_err().0, code, "{query}");
        }
        // One after a WITH, and one in it.
        let merge = "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE";
        let with = split_with_merge(&format!("WITH s AS (SELECT 1 AS id) {merge};")).unwrap();
        assert_eq!((with.defs.len(), with.rest.as_str()), (1, merge));
        assert_eq!(targets(&format!("WITH s AS (SELECT 1 AS id) {merge}")), ["t"]);
        assert_eq!(targets(&format!("WITH m AS ({merge} RETURNING t.id) SELECT * FROM m")), ["t"]);
        assert!(split_with_merge("WITH merge AS (SELECT 1) SELECT * FROM merge").is_none());
        assert!(split_with_merge(&format!("WITH m AS ({merge}) DROP TABLE t")).is_none());
        let made = split_with_merge(&format!("CREATE TABLE u AS WITH m AS ({merge} RETURNING t.id) SELECT * FROM m WITH NO DATA")).unwrap();
        assert_eq!((made.rest.as_str(), made.makes), ("SELECT * FROM m", Some(Makes { head: "CREATE TABLE u AS ".into(), with_data: false })));
        assert!(split_with_merge(&format!("CREATE TABLE u AS WITH q AS (SELECT 1) {merge}")).is_none());
        assert!(split_with_merge(&format!("WITH m AS ({merge}) CREATE TABLE u AS SELECT 1")).is_none());
        assert!(parse_merge("MERGE BRANCH dev").is_none());
        assert!(parse_merge("merge branch dev INTO main").is_none());
        // A word of several-byte characters after MERGE is no INTO, and no panic.
        assert!(parse_merge("MERGE ab€ x").is_none());
        assert!(parse_merge("MERGE ßßßß x").is_none());
    }
}

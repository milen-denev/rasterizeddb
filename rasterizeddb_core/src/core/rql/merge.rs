//! `MERGE`, as PostgreSQL 17 has it: `MERGE INTO target [AS] alias USING
//! source [AS] alias ON condition`, then `WHEN MATCHED`, `WHEN NOT MATCHED
//! [BY TARGET]` and `WHEN NOT MATCHED BY SOURCE` clauses, each with an
//! optional `AND condition` and an action, and an optional `RETURNING` (with
//! `merge_action()`). Parsed here; run by `pgwire::merge_exec`.

use crate::core::rql::join::find_keyword;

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

/// `name [AS] alias` (or `name`): the relation and its alias.
fn relation_and_alias(text: &str) -> Option<(String, String)> {
    let text = text.trim();
    let mut words: Vec<&str> = text.split_whitespace().collect();
    if words.is_empty() {
        return None;
    }
    let name = ident(crate::core::sql_scan::last_name_segment(words.remove(0)));
    if words.first().is_some_and(|w| w.eq_ignore_ascii_case("AS")) {
        words.remove(0);
    }
    let alias = words.first().map(|a| ident(a)).unwrap_or_else(|| name.clone());
    Some((name, alias))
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
    let (target, target_alias) = relation_and_alias(&text[into..using]).ok_or_else(|| syntax("expected a target table"))?;
    let on = find_keyword(text, "ON", using).ok_or_else(|| syntax("expected ON"))?;
    let source = text[using + 5..on].trim().to_string();
    if source.is_empty() {
        return Err(syntax("expected a source"));
    }
    let source_alias = source_alias(&source).ok_or_else(|| {
        // One with a table whose columns are not known where it is read
        // (`rql::merge_join`).
        ("0A000", "the source of this MERGE needs a name: write it as a subquery, USING (SELECT …) AS s".to_string())
    })?;
    let first_when = crate::core::rql::join::find_outside_case(text, "WHEN", on).ok_or_else(|| syntax("expected WHEN"))?;
    let on_cond = text[on + 2..first_when].trim().to_string();
    let returning_at = find_keyword(text, "RETURNING", first_when);
    let clauses_text = &text[first_when..returning_at.unwrap_or(text.len())];
    let returning = returning_at.map(|at| text[at + 9..].trim().to_string());

    // Each clause runs from its WHEN to the next top-level WHEN that opens
    // a clause (`WHEN [NOT] MATCHED`), not a CASE's WHEN.
    let mut starts = Vec::new();
    let mut from = 0;
    while let Some(at) = crate::core::rql::join::find_outside_case(clauses_text, "WHEN", from) {
        let after = clauses_text[at + 4..].trim_start().to_ascii_uppercase();
        let whole = |word: &str| after.strip_prefix(word).is_some_and(|r| !r.starts_with(|c: char| c.is_alphanumeric() || c == '_'));
        if whole("MATCHED") || after.starts_with("NOT MATCHED") || after.starts_with("NOT\n") {
            starts.push(at);
        }
        from = at + 4;
    }
    let mut clauses = Vec::new();
    for (i, start) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(clauses_text.len());
        clauses.push(clause(clauses_text[start + 4..end].trim())?);
    }
    if clauses.is_empty() {
        return Err(syntax("expected WHEN [NOT] MATCHED"));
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
        let upper_after = after.to_ascii_uppercase();
        if upper_after.starts_with("BY SOURCE") {
            (WhenKind::NotMatchedBySource, &after[9..])
        } else if upper_after.starts_with("BY TARGET") {
            (WhenKind::NotMatchedByTarget, &after[9..])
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
        Some(head[3..].trim().to_string())
    } else {
        return Err(syntax(&format!("unexpected \"{head}\"")));
    };
    let action_text = rest[then + 4..].trim();
    let upper = action_text.to_ascii_uppercase();
    let action = if upper.starts_with("DO NOTHING") {
        Action::Nothing
    } else if upper.starts_with("DELETE") {
        Action::Delete
    } else if upper.starts_with("UPDATE") {
        let set = find_keyword(action_text, "SET", 0).ok_or_else(|| syntax("UPDATE needs SET"))? + 3;
        let mut assignments = Vec::new();
        for piece in crate::core::sql_scan::split_top_level(&action_text[set..], b',') {
            let (column, expr) = piece.split_once('=').ok_or_else(|| syntax("SET needs column = expression"))?;
            let column = column.trim();
            if column.starts_with('(') {
                assignments.extend(row_assignment(column, expr.trim())?);
                continue;
            }
            assignments.push((ident(crate::core::sql_scan::last_name_segment(column)), expr.trim().to_string()));
        }
        Action::Update(assignments)
    } else if upper.starts_with("INSERT") {
        let rest = action_text[6..].trim();
        let (columns, rest) = if rest.starts_with('(') {
            let close = crate::core::sql_scan::matching_close(rest, 0).ok_or_else(|| syntax("unbalanced INSERT column list"))?;
            let columns = crate::core::sql_scan::split_top_level(&rest[1..close], b',').into_iter().map(ident).collect();
            (Some(columns), rest[close + 1..].trim())
        } else {
            (None, rest)
        };
        let upper_rest = rest.to_ascii_uppercase();
        if upper_rest.starts_with("OVERRIDING") {
            return Err(("0A000", "MERGE INSERT OVERRIDING is not supported yet".to_string()));
        }
        if upper_rest.starts_with("DEFAULT VALUES") {
            Action::Insert { columns, values: None }
        } else if upper_rest.starts_with("VALUES") {
            let open = rest.find('(').ok_or_else(|| syntax("VALUES needs a tuple"))?;
            let close = crate::core::sql_scan::matching_close(rest, open).ok_or_else(|| syntax("unbalanced VALUES"))?;
            let values = crate::core::sql_scan::split_top_level(&rest[open + 1..close], b',')
                .into_iter()
                .map(|v| v.trim().to_string())
                .collect();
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

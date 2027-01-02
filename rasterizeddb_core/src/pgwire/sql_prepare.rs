//! `PREPARE name [(types)] AS statement`, `EXECUTE name [(args)]` and
//! `DEALLOCATE [PREPARE] {name | ALL}`: the SQL-level prepared statements,
//! kept per session. Each was a syntax error.
//!
//! `EXECUTE` puts each argument in for its `$n` and runs the statement as if
//! it had been sent (`execute_single_statement`), so it gets every rewrite
//! and check a statement does. A parameter's declared type is the cast its
//! argument is read through, as PostgreSQL coerces it.

use crate::core::sql_scan::{is_identifier_byte, matching_close, skip_comment, skip_quoted, split_top_level};

/// One `PREPARE`d statement.
#[derive(Debug, Clone)]
pub(crate) struct Prepared {
    pub types: Vec<String>,
    pub body: std::sync::Arc<str>,
    /// Its place among what the session keeps, where that is counted.
    pub _kept: Option<std::sync::Arc<crate::core::kept::Kept>>,
    /// What `pg_prepared_statements` tells of it; `None` for one no `PREPARE`
    /// made.
    pub made: Option<Made>,
}

/// How and when a `PREPARE` made its statement.
#[derive(Debug, Clone)]
pub(crate) struct Made {
    /// The `PREPARE`'s text before the statement, and after it.
    around: (Box<str>, Box<str>),
    at: std::time::SystemTime,
    pub runs: u64,
}

impl Made {
    /// Of `sent`, a `PREPARE` of `body`.
    pub(super) fn now(sent: &str, body: &str) -> Self {
        let (before, after) = sent.rfind(body).map_or((sent, ""), |at| (&sent[..at], &sent[at + body.len()..]));
        Made { around: (before.trim_start().into(), after.trim_end().into()), at: std::time::SystemTime::now(), runs: 0 }
    }
}

/// A row of `pg_prepared_statements`.
#[derive(Debug, Clone)]
pub(crate) struct Listed {
    pub name: String,
    pub statement: String,
    pub made: std::time::SystemTime,
    pub parameters: Vec<String>,
    /// `None` for a statement that gives no rows.
    pub results: Option<Vec<String>>,
    pub from_sql: bool,
    /// The runs of a plan for any values, and of one for the values given.
    pub plans: (u64, u64),
}

/// The session's prepared statements: `PREPARE`'s and the protocol's, but for
/// its unnamed one.
pub(super) async fn listed(database: &rclite::Arc<super::Database>, state: &super::SessionState) -> Vec<Listed> {
    use crate::core::rql::catalog_model::{regtype_name, type_oid_by_name};
    // (PostgreSQL makes a plan for the values five times first, and none for
    // a statement without any.)
    let plans = |parameters: usize, runs: u64| if parameters == 0 { (runs, 0) } else { (runs.saturating_sub(5), runs.min(5)) };
    let mut found: Vec<(Listed, String)> = Vec::new();
    for (name, prepared) in &state.sql_prepared {
        let Some(made) = &prepared.made else { continue };
        let declared: Vec<i32> = prepared.types.iter().map(|ty| i32::try_from(type_oid_by_name(ty)).unwrap_or(0)).collect();
        let parameters = super::parameter_types(database, &prepared.body, &declared).into_iter().enumerate().map(|(n, oid)| {
            // (A type of the database's own by the name it was declared with.)
            prepared.types.get(n).filter(|_| declared[n] == 0).cloned().unwrap_or_else(|| regtype_name(oid.into()))
        });
        let parameters: Vec<String> = parameters.collect();
        let one = Listed {
            name: name.clone(),
            statement: format!("{}{}{}", made.around.0, prepared.body, made.around.1),
            made: made.at,
            plans: plans(parameters.len(), made.runs),
            parameters,
            results: None,
            from_sql: true,
        };
        found.push((one, prepared.body.to_string()));
    }
    for (name, info) in state.statements.iter().filter(|(name, _)| !name.is_empty() && !name.starts_with('\0')) {
        let oids = match &info.inferred_oids {
            Some(oids) => oids.clone(),
            None => super::parameter_types(database, &info.sql, &info.param_oids),
        };
        let one = Listed {
            name: name.clone(),
            statement: info.sql.to_string(),
            made: info.made,
            parameters: oids.into_iter().map(|oid| regtype_name(oid.into())).collect(),
            results: None,
            from_sql: false,
            plans: (0, 0),
        };
        found.push((one, info.sql.to_string()));
    }
    let mut all = Vec::with_capacity(found.len());
    for (mut one, body) in found {
        // (A write that returns nothing is described as no columns.)
        if let Ok(Some((fields, reads))) = Box::pin(super::describe_in_session(database, state, &body)).await
            && (reads || !fields.is_empty())
        {
            one.results = Some(fields.iter().map(|(_, ty)| regtype_name(ty.pg_oid().into())).collect());
        }
        all.push(one);
    }
    all.sort_by(|a, b| a.made.cmp(&b.made).then_with(|| a.name.cmp(&b.name)));
    all
}

/// What a statement of this family asks for.
#[derive(Debug, PartialEq)]
pub(crate) enum SqlPrepare {
    Prepare { name: String, types: Vec<String>, body: String },
    Execute { name: String, args: Vec<String> },
    Deallocate { name: Option<String> },
}

fn word_at(text: &str, word: &str) -> Option<usize> {
    let n = word.len();
    (text.len() >= n
        && text.as_bytes()[..n].eq_ignore_ascii_case(word.as_bytes())
        && text.as_bytes().get(n).is_none_or(|b| !is_identifier_byte(*b)))
    .then_some(n)
}

/// A name as PostgreSQL reads it: a quoted one as written, a bare one
/// lowercased; with the rest of the text after it.
fn name(text: &str) -> Option<(String, &str)> {
    let text = text.trim_start();
    if text.starts_with('"') {
        let end = text[1..].find('"')? + 1;
        return Some((text[1..end].to_string(), &text[end + 1..]));
    }
    // `p$1` is one name; `$1` alone is none.
    let len = text.bytes().enumerate().take_while(|(i, b)| is_identifier_byte(*b) || (*i > 0 && *b == b'$')).count();
    (len > 0).then(|| (text[..len].to_ascii_lowercase(), &text[len..]))
}

/// The name in an `EXECUTE name …`; `None` for any other statement.
pub(crate) fn executed(stmt: &str) -> Option<String> {
    let s = stmt.trim_start();
    let n = word_at(s, "EXECUTE")?;
    name(&s[n..]).map(|(name, _)| name)
}

/// `EXPLAIN [options] EXECUTE name [(args)]` as the text before the `EXECUTE`
/// and the text from it on; `None` for any other statement.
pub(crate) fn explained(stmt: &str) -> Option<(&str, &str)> {
    let explain = super::explain::parse_explain(stmt)?.ok()?;
    executed(&explain.statement)?;
    let s = stmt.trim().trim_end_matches(';').trim_end();
    let at = s.len().checked_sub(explain.statement.len())?;
    (s.get(at..)? == explain.statement).then(|| s.split_at(at))
}

/// The first word of a statement that `PREPARE` does not take, as PostgreSQL
/// takes a query or a write alone. One of these may run a prepared statement,
/// so the one being made could be told to run itself.
fn not_prepared(body: &str) -> Option<&str> {
    let s = crate::core::sql_scan::after_leading_comments(body).trim_start();
    ["PREPARE", "EXECUTE", "DEALLOCATE", "EXPLAIN", "COPY", "DECLARE"].iter().find_map(|w| word_at(s, w)).map(|n| &s[..n])
}

/// The statement as one of the three, `None` for any other; a malformed one
/// is 42601's message.
pub(crate) fn parse(stmt: &str) -> Option<Result<SqlPrepare, String>> {
    let s = stmt.trim().trim_end_matches(';').trim_end();
    if let Some(n) = word_at(s, "PREPARE") {
        let rest = &s[n..];
        // `PREPARE TRANSACTION` is two-phase commit, not this.
        if word_at(rest.trim_start(), "TRANSACTION").is_some() {
            return None;
        }
        let Some((name, rest)) = name(rest) else { return Some(Err("PREPARE needs a name".to_string())) };
        let mut rest = rest.trim_start();
        let mut types = Vec::new();
        if rest.starts_with('(') {
            let Some(close) = matching_close(rest, 0) else { return Some(Err("PREPARE: unclosed parameter list".to_string())) };
            types = split_top_level(&rest[1..close], b',').into_iter().map(str::to_string).collect();
            rest = rest[close + 1..].trim_start();
        }
        let Some(n) = word_at(rest, "AS") else { return Some(Err("PREPARE needs AS and a statement".to_string())) };
        let body = rest[n..].trim().to_string();
        if body.is_empty() {
            return Some(Err("PREPARE needs a statement after AS".to_string()));
        }
        if let Some(word) = not_prepared(&body) {
            return Some(Err(format!("syntax error at or near \"{word}\"")));
        }
        return Some(Ok(SqlPrepare::Prepare { name, types, body }));
    }
    if let Some(n) = word_at(s, "EXECUTE") {
        let Some((name, rest)) = name(&s[n..]) else { return Some(Err("EXECUTE needs a name".to_string())) };
        let rest = rest.trim();
        let args = if rest.is_empty() {
            Vec::new()
        } else if rest.starts_with('(') && matching_close(rest, 0) == Some(rest.len() - 1) {
            split_top_level(&rest[1..rest.len() - 1], b',').into_iter().map(str::to_string).collect()
        } else {
            return Some(Err(format!("syntax error at or near \"{}\"", rest.split_whitespace().next().unwrap_or(rest))));
        };
        return Some(Ok(SqlPrepare::Execute { name, args }));
    }
    if let Some(n) = word_at(s, "DEALLOCATE") {
        let mut rest = s[n..].trim_start();
        if let Some(p) = word_at(rest, "PREPARE") {
            rest = rest[p..].trim_start();
        }
        if word_at(rest, "ALL").is_some() && rest.len() == 3 {
            return Some(Ok(SqlPrepare::Deallocate { name: None }));
        }
        let Some((name, after)) = name(rest) else { return Some(Err("DEALLOCATE needs a name or ALL".to_string())) };
        if !after.trim().is_empty() {
            return Some(Err("DEALLOCATE takes one name".to_string()));
        }
        return Some(Ok(SqlPrepare::Deallocate { name: Some(name) }));
    }
    None
}

/// `prepared`'s statement with `args` in for its parameters: 42P02 for a
/// `$n` past the arguments, 42601 for a count that differs from what it
/// declared. What is given to a function `told` of keeps its type.
pub(crate) fn bind(name: &str, prepared: &Prepared, args: &[String], told: Option<crate::pg_params::Told<'_>>) -> Result<String, (&'static str, String)> {
    if !prepared.types.is_empty() && args.len() != prepared.types.len() {
        return Err((
            "42601",
            format!("wrong number of parameters for prepared statement \"{name}\" (expected {}, got {})", prepared.types.len(), args.len()),
        ));
    }
    let body = &prepared.body;
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len() + 32);
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'$' && (i == 0 || !is_identifier_byte(bytes[i - 1])) {
            let digits = bytes[i + 1..].iter().take_while(|b| b.is_ascii_digit()).count();
            if digits > 0 && bytes.get(i + 1 + digits).is_none_or(|b| !is_identifier_byte(*b)) {
                let n: usize = body[i + 1..i + 1 + digits].parse().unwrap_or(0);
                let Some(arg) = n.checked_sub(1).and_then(|k| args.get(k)) else {
                    return Err(("42P02", format!("there is no parameter ${n}")));
                };
                out.push_str(&body[copied..i]);
                let told_by_it = told.is_some_and(|told| crate::pg_params::call_around(&out).is_some_and(told));
                match prepared.types.get(n - 1) {
                    // A row count reads a bare number: `LIMIT CAST(8 AS
                    // bigint)` was cut at its first space and refused.
                    Some(_) if after_row_count_keyword(&out) && is_integer_literal(arg) => out.push_str(arg.trim()),
                    // A string for a text parameter is that text as written:
                    // an untyped string resolves to text anyway, and an
                    // operand such as a JSON key (`doc -> $1 ->> 'k'`) reads
                    // a literal, not `CAST('0' AS text)`, which it refused as
                    // "neither a column nor a value".
                    Some(ty) if is_text_type(ty) && is_string_literal(arg) && !told_by_it => out.push_str(arg.trim()),
                    Some(ty) => out.push_str(&format!("CAST({arg} AS {ty})")),
                    None => out.push_str(&format!("({arg})")),
                }
                i += 1 + digits;
                copied = i;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(&body[copied..]);
    Ok(out)
}

/// Whether `text` ends with `LIMIT` or `OFFSET` (then whitespace), the
/// keywords whose value the planner reads as a bare row count.
fn after_row_count_keyword(text: &str) -> bool {
    let trimmed = text.trim_end();
    if trimmed.len() == text.len() {
        return false;
    }
    ["LIMIT", "OFFSET"].iter().any(|kw| {
        trimmed.len() >= kw.len()
            && trimmed.as_bytes()[trimmed.len() - kw.len()..].eq_ignore_ascii_case(kw.as_bytes())
            && trimmed[..trimmed.len() - kw.len()]
                .bytes()
                .last()
                .is_none_or(|b| !is_identifier_byte(b))
    })
}

/// A plain non-negative integer, as `EXECUTE p (8)` passes one.
/// `text`, `varchar`/`character varying` without a length (a length would
/// cut the value): the types an untyped string becomes as it is.
fn is_text_type(ty: &str) -> bool {
    let ty = ty.trim().to_ascii_lowercase();
    matches!(ty.as_str(), "text" | "varchar" | "character varying" | "pg_catalog.text")
}

/// One complete `'…'` string, doubled quotes inside.
fn is_string_literal(arg: &str) -> bool {
    let arg = arg.trim();
    arg.len() >= 2
        && arg.starts_with('\'')
        && crate::core::sql_scan::quoted_end(arg.as_bytes(), 0, b'\'') == arg.len()
}

fn is_integer_literal(arg: &str) -> bool {
    let arg = arg.trim();
    !arg.is_empty() && arg.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_count_parameter_goes_in_bare() {
        let p = Prepared {
            types: vec!["bigint".into(), "bigint".into(), "bigint".into()],
            body: "SELECT id FROM t WHERE n < $1 ORDER BY id LIMIT $2 OFFSET $3".into(),
            _kept: None,
            made: None,
        };
        assert_eq!(
            bind("p", &p, &["5".into(), "8".into(), "2".into()], None).unwrap(),
            "SELECT id FROM t WHERE n < CAST(5 AS bigint) ORDER BY id LIMIT 8 OFFSET 2"
        );
        // Not a bare integer: the cast stays, and the planner says why.
        assert_eq!(
            bind("p", &p, &["5".into(), "'8'".into(), "2".into()], None).unwrap(),
            "SELECT id FROM t WHERE n < CAST(5 AS bigint) ORDER BY id LIMIT CAST('8' AS bigint) OFFSET 2"
        );
        // A column whose name ends in "limit" is not the keyword.
        let q = Prepared { types: vec!["int".into()], body: "SELECT * FROM t WHERE ratelimit = $1".into(), _kept: None, made: None };
        assert_eq!(after_row_count_keyword("WHERE ratelimit "), false);
        assert_eq!(bind("q", &q, &["3".into()], None).unwrap(), "SELECT * FROM t WHERE ratelimit = CAST(3 AS int)");
    }

    #[test]
    fn the_three_statements_parse() {
        assert_eq!(
            parse("PREPARE p(int, text) AS SELECT $1 + 1, $2").unwrap().unwrap(),
            SqlPrepare::Prepare { name: "p".into(), types: vec!["int".into(), "text".into()], body: "SELECT $1 + 1, $2".into() }
        );
        assert_eq!(parse("EXECUTE P(4, 'x')").unwrap().unwrap(), SqlPrepare::Execute { name: "p".into(), args: vec!["4".into(), "'x'".into()] });
        assert_eq!(parse("EXECUTE p").unwrap().unwrap(), SqlPrepare::Execute { name: "p".into(), args: vec![] });
        assert_eq!(parse("DEALLOCATE PREPARE p").unwrap().unwrap(), SqlPrepare::Deallocate { name: Some("p".into()) });
        assert_eq!(parse("DEALLOCATE ALL").unwrap().unwrap(), SqlPrepare::Deallocate { name: None });
        // A `$` inside a bare name is a part of it, as in a quoted one.
        assert_eq!(
            parse("PREPARE P$1 (int) AS SELECT $1").unwrap().unwrap(),
            SqlPrepare::Prepare { name: "p$1".into(), types: vec!["int".into()], body: "SELECT $1".into() }
        );
        assert_eq!(parse("EXECUTE p$1(5)").unwrap().unwrap(), SqlPrepare::Execute { name: "p$1".into(), args: vec!["5".into()] });
        assert_eq!(parse("EXECUTE \"p$1\"").unwrap().unwrap(), SqlPrepare::Execute { name: "p$1".into(), args: vec![] });
        assert_eq!(parse("DEALLOCATE p$1").unwrap().unwrap(), SqlPrepare::Deallocate { name: Some("p$1".into()) });
        assert!(parse("EXECUTE $1").unwrap().is_err());
        assert_eq!(executed("EXECUTE p$1"), Some("p$1".into()));
        assert_eq!(parse("PREPARE TRANSACTION 'x'"), None);
        assert_eq!(parse("SELECT 1"), None);
    }

    #[test]
    fn a_prepared_statement_is_a_query_or_a_write() {
        for (body, word) in [
            ("EXECUTE p", "EXECUTE"),
            ("/* a */ execute p", "execute"),
            ("-- a\nEXECUTE p", "EXECUTE"),
            ("EXPLAIN EXECUTE p", "EXPLAIN"),
            ("explain (analyze) SELECT 1", "explain"),
            ("PREPARE q AS SELECT 1", "PREPARE"),
            ("DEALLOCATE ALL", "DEALLOCATE"),
            ("COPY (EXECUTE p) TO STDOUT", "COPY"),
            ("DECLARE c CURSOR FOR EXECUTE p", "DECLARE"),
        ] {
            assert_eq!(parse(&format!("PREPARE p AS {body}")), Some(Err(format!("syntax error at or near \"{word}\""))), "{body}");
        }
        for body in ["SELECT 1", "(SELECT 1)", "VALUES (1)", "WITH a AS (SELECT 1) SELECT * FROM a", "INSERT INTO t VALUES ($1)", "SELECT 'EXECUTE p'"] {
            assert!(parse(&format!("PREPARE p AS {body}")).unwrap().is_ok(), "{body}");
        }
    }

    #[test]
    fn an_explained_execute_is_found() {
        assert_eq!(explained("EXPLAIN EXECUTE p(1, ';')"), Some(("EXPLAIN ", "EXECUTE p(1, ';')")));
        assert_eq!(explained(" explain (analyze, format json) execute \"P\" ; "), Some(("explain (analyze, format json) ", "execute \"P\"")));
        assert_eq!(explained("EXPLAIN ANALYZE VERBOSE EXECUTE p"), Some(("EXPLAIN ANALYZE VERBOSE ", "EXECUTE p")));
        for other in ["EXPLAIN SELECT 1", "EXECUTE p", "EXPLAIN", "EXPLAIN (nothing) EXECUTE p", "EXPLAIN SELECT 1 INTO t"] {
            assert_eq!(explained(other), None, "{other}");
        }
    }

    #[test]
    fn arguments_go_in_for_their_parameters() {
        let p = Prepared { types: vec!["int".into(), "text".into()], body: "SELECT $1 + 1, '$1', $2".into(), _kept: None, made: None };
        assert_eq!(bind("p", &p, &["4".into(), "'x'".into()], None).unwrap(), "SELECT CAST(4 AS int) + 1, '$1', 'x'");
        // A string for a text parameter goes in as written, so an operand
        // that reads a literal (a JSON key) takes it; anything else is cast.
        let key = Prepared { types: vec!["text".into(), "varchar(2)".into()], body: "SELECT d -> $1 ->> 'k', $2".into(), _kept: None, made: None };
        assert_eq!(
            bind("k", &key, &["'0'".into(), "'abc'".into()], None).unwrap(),
            "SELECT d -> '0' ->> 'k', CAST('abc' AS varchar(2))"
        );
        assert_eq!(bind("k", &key, &["upper('a')".into(), "'x'".into()], None).unwrap(), "SELECT d -> CAST(upper('a') AS text) ->> 'k', CAST('x' AS varchar(2))");
        assert_eq!(bind("p", &p, &["4".into()], None).unwrap_err().0, "42601");
        // One of two functions of a name is called by the type.
        let call = Prepared { types: vec!["text".into()], body: "SELECT f($1), g($1)".into(), _kept: None, made: None };
        assert_eq!(bind("c", &call, &["'x'".into()], Some(&|name: &str| name == "f")).unwrap(), "SELECT f(CAST('x' AS text)), g('x')");
        let untyped = Prepared { types: vec![], body: "SELECT $2".into(), _kept: None, made: None };
        assert_eq!(bind("u", &untyped, &["1".into()], None).unwrap_err().0, "42P02");
    }
}

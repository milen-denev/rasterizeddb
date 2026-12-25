//! `EXPLAIN [ANALYZE] statement`, as one `QUERY PLAN` text column.
//!
//! The plan is what this engine does with the statement, from its own
//! passes: the CTEs and derived tables it materialises first, a correlated
//! subquery as the lateral join it runs, the relations it scans and the hash
//! joins between them with their keys, then filtering, grouping, sorting and
//! the limit. Whether a scan is answered from an index is decided as it runs,
//! from the predicate and the index's state, so the plan says so rather than
//! naming one it might not use. `ANALYZE` runs the statement (a write too, as
//! PostgreSQL's does) and adds its rows and time. It was "syntax error or
//! unsupported query"; tools ask it before running a slow query.

use std::io;

use rclite::Arc;
use tokio::io::{AsyncRead, AsyncWrite};

use super::policy_paths::run_client_statement;
use super::trigger_exec::query_as_caller;
use super::{SessionState, fail_statement, send_command_complete, send_message, sqlstate_for};
use crate::core::database::Database;
use crate::core::rql::join::find_keyword;

/// `EXPLAIN`'s options and the statement it explains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Explain {
    pub analyze: bool,
    pub verbose: bool,
    pub statement: String,
}

/// `EXPLAIN …`, or `None` for a statement that is not one.
pub(crate) fn parse_explain(sql: &str) -> Option<Result<Explain, (&'static str, String)>> {
    let t = sql.trim().trim_end_matches(';').trim_end();
    if !(t.len() > 7
        && t.get(..7).is_some_and(|h| h.eq_ignore_ascii_case("EXPLAIN"))
        && t.as_bytes()[7].is_ascii_whitespace())
    {
        return None;
    }
    let mut rest = t[7..].trim_start();
    let mut explain = Explain {
        analyze: false,
        verbose: false,
        statement: String::new(),
    };
    if rest.starts_with('(') {
        let Some(close) = rest.find(')') else {
            return Some(Err((
                "42601",
                "syntax error in EXPLAIN options".to_string(),
            )));
        };
        for option in rest[1..close].split(',') {
            let mut words = option.split_whitespace();
            let name = words.next().unwrap_or("").to_ascii_uppercase();
            let value = words
                .next()
                .map(|v| v.trim_matches('\'').to_ascii_uppercase());
            let on = !matches!(value.as_deref(), Some("FALSE" | "OFF" | "0"));
            match name.as_str() {
                "ANALYZE" | "ANALYSE" => explain.analyze = on,
                "VERBOSE" => explain.verbose = on,
                "FORMAT" if value.as_deref() != Some("TEXT") => {
                    return Some(Err((
                        "0A000",
                        "EXPLAIN formats other than TEXT are not supported here".to_string(),
                    )));
                }
                "FORMAT" | "COSTS" | "BUFFERS" | "TIMING" | "SUMMARY" | "SETTINGS" | "WAL"
                | "SERIALIZE" | "MEMORY" | "GENERIC_PLAN" => {}
                "" => {}
                other => {
                    return Some(Err((
                        "42601",
                        format!(
                            "unrecognized EXPLAIN option \"{}\"",
                            other.to_ascii_lowercase()
                        ),
                    )));
                }
            }
        }
        rest = rest[close + 1..].trim_start();
    } else {
        loop {
            let word = rest
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_ascii_uppercase();
            match word.as_str() {
                "ANALYZE" | "ANALYSE" => explain.analyze = true,
                "VERBOSE" => explain.verbose = true,
                _ => break,
            }
            rest = rest[word.len()..].trim_start();
        }
    }
    if rest.is_empty() {
        return Some(Err(("42601", "EXPLAIN needs a statement".to_string())));
    }
    explain.statement = rest.to_string();
    Some(Ok(explain))
}

/// The clause of `sql` starting at `keyword`, to the next clause.
fn clause<'a>(sql: &'a str, keyword: &str, ends: &[&str]) -> Option<&'a str> {
    let at = find_keyword(sql, keyword, 0)?;
    let body = &sql[at + keyword.len()..];
    let end = ends
        .iter()
        .filter_map(|k| find_keyword(body, k, 0))
        .min()
        .unwrap_or(body.len());
    Some(body[..end].trim())
}

const ENDS: &[&str] = &[
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FOR",
    "WINDOW",
    "RETURNING",
    "UNION",
    "INTERSECT",
    "EXCEPT",
];

/// [`plan_lines_with`] from the text alone.
#[cfg(test)]
fn plan_lines(statement: &str) -> Vec<String> {
    plan_lines_with(statement, None)
}

/// The plan's lines, outermost first; a join's read from `planned` when the statement
/// planned (`join::plan_statement`), so they show the keys it hashes on,
/// a comma join's lifted `WHERE` equalities included, and each relation's
/// scan filter with the constants carried across the join.
fn plan_lines_with(statement: &str, planned: Option<&crate::core::rql::join::JoinPlan>) -> Vec<String> {
    let flat = crate::core::sql_scan::flatten_whitespace(statement);
    let sql = flat.trim();
    let head = sql
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    let mut lines: Vec<String> = Vec::new();
    // A search is shown as it is written, not as the engine rewrote it.
    #[cfg(feature = "search")]
    let shown = |text: String| crate::core::search::sql::display(&text);
    #[cfg(not(feature = "search"))]
    let shown = |text: String| text;
    let mut push =
        |depth: usize, text: String| lines.push(format!("{}{}", "  ".repeat(depth), shown(text)));
    // `ORDER BY search_score() DESC LIMIT k` with the search a condition
    // every row meets: the search indexes propose the best rows.
    #[cfg(feature = "search")]
    let ranked = crate::core::search::ranks::enabled()
        && clause(sql, "LIMIT", &["OFFSET", "FOR"]).is_some()
        && clause(sql, "ORDER BY", &["LIMIT", "OFFSET", "FOR"]).is_some_and(|order| {
            let order = order.trim_start();
            order.starts_with("__rdb_search_score(") && order.to_ascii_uppercase().contains(") DESC")
        })
        && clause(sql, "WHERE", &["GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FOR", "WINDOW"])
            .is_some_and(|filter| !crate::core::search::sql::has_or_or_not(&filter));
    #[cfg(not(feature = "search"))]
    let ranked = false;
    let mut depth = 0usize;
    let target = crate::core::rql::lock_set::relation_references(sql)
        .into_iter()
        .find(|r| r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare)
        .map(|r| r.name)
        .unwrap_or_default();
    match head.as_str() {
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" => {
            let verb = match head.as_str() {
                "INSERT" => "Insert",
                "UPDATE" => "Update",
                "DELETE" => "Delete",
                _ => "Merge",
            };
            push(0, format!("{verb} on {target}"));
            depth = 1;
            if head == "INSERT" && find_keyword(sql, "SELECT", 0).is_none() {
                push(depth, "Values".to_string());
                return lines;
            }
        }
        "SELECT" | "WITH" | "VALUES" | "TABLE" => {}
        _ => {
            push(
                0,
                format!("Utility statement: {}", head.to_ascii_lowercase()),
            );
            return lines;
        }
    }
    if crate::core::rql::cte::has_with_clause(sql) {
        push(
            depth,
            "Materialize each CTE first, in order, as a relation".to_string(),
        );
    }
    if find_keyword(sql, "UNION", 0).is_some()
        || find_keyword(sql, "INTERSECT", 0).is_some()
        || find_keyword(sql, "EXCEPT", 0).is_some()
    {
        push(
            depth,
            "Append each branch, then combine (UNION / INTERSECT / EXCEPT)".to_string(),
        );
    }
    if let Some(limit) = clause(sql, "LIMIT", &["OFFSET", "FOR"]) {
        push(depth, format!("Limit: {limit}"));
        depth += 1;
    }
    if let Some(order) = clause(sql, "ORDER BY", &["LIMIT", "OFFSET", "FOR"]) {
        push(depth, "Sort".to_string());
        push(depth + 1, format!("Sort Key: {order}"));
        depth += 1;
    }
    let grouped = clause(
        sql,
        "GROUP BY",
        &["HAVING", "ORDER", "LIMIT", "OFFSET", "WINDOW"],
    );
    let select_list = find_keyword(sql, "FROM", 0)
        .map(|f| &sql[..f])
        .unwrap_or(sql);
    let aggregates = [
        "count(",
        "sum(",
        "avg(",
        "min(",
        "max(",
        "array_agg(",
        "string_agg(",
        "json_agg(",
        "jsonb_agg(",
        "bool_and(",
        "bool_or(",
    ];
    if grouped.is_some()
        || aggregates
            .iter()
            .any(|a| crate::core::sql_scan::contains_ignore_ascii_case(select_list, a.as_bytes()))
    {
        push(
            depth,
            if grouped.is_some() {
                "HashAggregate".to_string()
            } else {
                "Aggregate".to_string()
            },
        );
        if let Some(g) = grouped {
            push(depth + 1, format!("Group Key: {g}"));
        }
        if let Some(having) = clause(sql, "HAVING", &["ORDER", "LIMIT", "OFFSET", "WINDOW"]) {
            push(depth + 1, format!("Filter: ({having})"));
        }
        depth += 1;
    }
    if crate::core::rql::correlated::rewrite_select(sql).is_some() {
        push(
            depth,
            "Correlated subquery: run as a lateral join, once per row".to_string(),
        );
    }
    // An UPDATE scans its target (and joins its FROM, when it has one).
    let from_text = match (head.as_str(), clause(sql, "FROM", ENDS)) {
        ("UPDATE", Some(f)) if !f.is_empty() => format!("{target}, {f}"),
        ("UPDATE", _) => target.clone(),
        (_, Some(f)) => f.to_string(),
        (_, None) => String::new(),
    };
    let from = from_text.as_str();
    let filter = clause(
        sql,
        "WHERE",
        &[
            "GROUP",
            "HAVING",
            "ORDER",
            "LIMIT",
            "OFFSET",
            "FOR",
            "WINDOW",
            "RETURNING",
        ],
    );
    if from.is_empty() {
        push(depth, "Result".to_string());
        return lines;
    }
    if crate::core::rql::cte::next_derived_table(sql).is_some() {
        push(
            depth,
            "Materialize each derived table first, as a relation".to_string(),
        );
    }
    match crate::core::rql::join::parse_from_clause(from) {
        Ok(relations) if relations.len() > 1 => {
            push(depth, "Hash Join".to_string());
            let planned = planned.filter(|p| p.relations.len() == relations.len());
            for (n, r) in relations.iter().enumerate().skip(1) {
                if let Some(join) = &r.join {
                    let (kind, key) = match planned.and_then(|p| p.relations[n].join.as_ref().map(|j| (p, j))) {
                        Some((p, j)) => (
                            format!("{:?}", j.kind),
                            if j.keys.is_empty() {
                                "no equality: every pair is tested".to_string()
                            } else {
                                j.keys
                                    .iter()
                                    .map(|(left, right)| {
                                        format!("{}.{left} = {}.{right}", p.relations[j.left_rel].label, r.label)
                                    })
                                    .collect::<Vec<_>>()
                                    .join(" AND ")
                            },
                        ),
                        None => (
                            format!("{:?}", join.kind),
                            if join.left_qualified.is_empty() {
                                "no equality: every pair is tested".to_string()
                            } else {
                                format!("{} = {}", join.left_qualified, join.right_qualified)
                            },
                        ),
                    };
                    push(depth + 1, format!("{kind} join {}: {key}", r.label));
                    for extra in &join.extra {
                        push(depth + 2, format!("Join Filter: ({extra})"));
                    }
                }
            }
            if let Some(f) = filter {
                push(depth + 1, format!("Filter: ({f})"));
            }
            for (n, r) in relations.iter().enumerate() {
                push(
                    depth + 1,
                    format!(
                        "Scan on {}{}",
                        r.table,
                        if r.label != r.table {
                            format!(" {}", r.label)
                        } else {
                            String::new()
                        }
                    ),
                );
                if let Some(predicate) = planned.map(|p| p.relations[n].predicate.as_str()).filter(|p| !p.is_empty()) {
                    push(depth + 2, format!("Scan Filter: ({predicate})"));
                }
            }
        }
        Ok(relations) if relations.len() == 1 => {
            let r = &relations[0];
            push(
                depth,
                format!(
                    "Scan on {}{}",
                    r.table,
                    if r.label != r.table {
                        format!(" {}", r.label)
                    } else {
                        String::new()
                    }
                ),
            );
            if let Some(f) = filter {
                push(depth + 1, format!("Filter: ({f})"));
                push(
                    depth + 1,
                    "Index use: decided as the scan runs, from the filter and the indexes' state"
                        .to_string(),
                );
                if ranked {
                    push(
                        depth + 1,
                        "Search: the best rows are proposed by the search indexes' ranking, then read, matched and scored"
                            .to_string(),
                    );
                }
            }
        }
        _ => {
            push(depth, format!("Scan: {from}"));
            if let Some(f) = filter {
                push(depth + 1, format!("Filter: ({f})"));
            }
        }
    }
    lines
}

/// Why the session's role may not run `statement`, which EXPLAIN is asked
/// about; `None` when it may, or when the session administers.
async fn rights_refusal(database: &Arc<Database>, state: &SessionState, statement: &str) -> Option<(&'static str, String)> {
    use super::privilege_statements;
    use crate::core::rql::{functions, privileges};

    if state.principal.may_administer() || !state.role_rights() {
        return None;
    }
    let mut text = crate::core::sql_scan::after_leading_comments(statement);
    // A prepared statement is what it was prepared from, whose names are
    // resolved as they are when it runs.
    let body;
    if crate::core::sql_scan::starts_with_keyword(text, "EXECUTE") {
        let Some(Ok(super::sql_prepare::SqlPrepare::Execute { name, .. })) = super::sql_prepare::parse(text) else {
            return None;
        };
        let folded = crate::core::sql_scan::fold_core_statement(&state.sql_prepared.get(&name)?.body).into_owned();
        body = super::temp_tables::rewrite(&state.temp_tables, &folded).unwrap_or(folded);
        text = &body;
    }
    let shorthands = crate::core::sql_scan::statement_shorthands(text);
    let text: &str = &shorthands;
    let asked = match crate::core::rql::merge::parse_merge(text) {
        Some(Ok(merge)) => merge_rights(&merge),
        // (One that does not parse is refused where it is run.)
        _ => vec![text.to_string()],
    };
    for part in &asked {
        if let Some(refusal) = privilege_statements::check(database, state, part).await {
            return Some(refusal);
        }
    }
    let reader = state.principal.name.as_str();
    // The functions it calls.
    if functions::may_call_a_routine(database, text).await {
        let rows = match privileges::load_shared(database, state.current_tx()).await {
            Ok(rows) => rows,
            Err(e) => return Some(("42501", format!("permission denied: the privilege catalogue could not be read ({e})"))),
        };
        let marked = match functions::marked_for(database, text, &state.writers(), state.current_tx()).await {
            Ok(marked) => marked,
            Err(e) => return Some(("42501", format!("permission denied: the routine catalogue could not be read ({e})"))),
        };
        for called in functions::called_with(database, marked.as_deref().unwrap_or(text)) {
            let name = &called.name;
            let routines = match functions::load(database, Some(name), state.current_tx()).await {
                Ok(routines) => routines,
                Err(e) => return Some(("42501", format!("permission denied: the routine catalogue could not be read ({e})"))),
            };
            let Some(routine) = functions::called_function(database, &routines, &called, &rows, state.current_tx()).await else { continue };
            if !privileges::may_execute(&rows, reader, &crate::core::rql::routine_rights::key_for(&rows, routine)) {
                return Some(("42501", format!("permission denied for function {name}")));
            }
        }
    }
    None
}

/// Statements that ask between them for the rights `merge` needs: the read
/// of both sides with every expression it has, and each action's write.
fn merge_rights(merge: &crate::core::rql::merge::Merge) -> Vec<String> {
    use crate::core::rql::ctas::quote_ident;
    use crate::core::rql::merge::Action;

    let target = quote_ident(&merge.target);
    let mut read: Vec<&str> = Vec::new();
    let mut writes = Vec::new();
    let nulls = |n: usize| vec!["NULL"; n].join(", ");
    for clause in &merge.clauses {
        read.extend(clause.condition.as_deref());
        match &clause.action {
            Action::Update(set) => {
                read.extend(set.iter().map(|(_, value)| value.as_str()).filter(|v| !v.trim().eq_ignore_ascii_case("DEFAULT")));
                let set: Vec<String> = set.iter().map(|(column, _)| format!("{} = NULL", quote_ident(column))).collect();
                writes.push(format!("UPDATE {target} SET {}", set.join(", ")));
            }
            Action::Delete => writes.push(format!("DELETE FROM {target}")),
            Action::Insert { columns, values } => {
                let values = values.as_deref().unwrap_or(&[]);
                read.extend(values.iter().map(String::as_str).filter(|v| !v.trim().eq_ignore_ascii_case("DEFAULT")));
                let columns = columns.as_deref().unwrap_or(&[]);
                writes.push(match (columns, values.len()) {
                    ([], 0) => format!("INSERT INTO {target} DEFAULT VALUES"),
                    ([], n) => format!("INSERT INTO {target} VALUES ({})", nulls(n)),
                    (named, _) => {
                        let list: Vec<String> = named.iter().map(|c| quote_ident(c)).collect();
                        format!("INSERT INTO {target} ({}) VALUES ({})", list.join(", "), nulls(named.len()))
                    }
                });
            }
            Action::Nothing => {}
        }
    }
    read.extend(merge.returning.as_deref());
    read.push("1");
    let mut asked = vec![format!(
        "SELECT {} FROM {target} AS {}, {} WHERE {}",
        read.join(", "),
        quote_ident(&merge.target_alias),
        merge.source,
        merge.on
    )];
    asked.append(&mut writes);
    asked
}

/// Runs `EXPLAIN`.
pub(super) async fn run_explain<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    explain: Explain,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // The rights the statement itself asks for, as PostgreSQL's EXPLAIN does:
    // a plan names what is read. ANALYZE runs the statement, which asks.
    if !explain.analyze
        && let Some((code, message)) = Box::pin(rights_refusal(database, state, &explain.statement)).await
    {
        return fail_statement(state, stream, code, &message).await;
    }
    // The statement must be one this engine reads, as PostgreSQL plans only
    // a statement it parses: a SELECT is described, so an unknown column or
    // relation is the error it would be.
    let is_select = explain
        .statement
        .trim_start()
        .get(..6)
        .is_some_and(|w| w.eq_ignore_ascii_case("SELECT"));
    if is_select && !explain.analyze {
        let runs = Box::pin(super::privilege_statements::described_for(database, state, &explain.statement)).await;
        match crate::core::rights::held(runs, Box::pin(super::describe_query(database, &explain.statement))).await {
            Ok(Some(_)) => {}
            Ok(None) => {}
            Err(e) => return fail_statement(state, stream, "XX000", &e.to_string()).await,
        }
    }
    // A join's keys and scan filters as the planner reads them; the text's
    // own reading when it does not plan.
    let planned = if is_select {
        let schema_of = |name: &str| database.schema_view(name).map(|v| v.schema().fields.clone());
        crate::core::rql::join::plan_statement(&explain.statement, &schema_of).ok()
    } else {
        None
    };
    let mut lines = plan_lines_with(&explain.statement, planned.as_ref());
    if explain.analyze {
        let started = std::time::Instant::now();
        // The client's own statement: with its rights and row security.
        // (`SELECT … INTO` makes a table, its role's as any it makes is.)
        let outcome = if is_select && super::privilege_statements::select_into(&explain.statement).is_none() {
            query_as_caller(database, state, &explain.statement, &[])
                .await?
                .map(|rows| format!("{} rows", rows.rows.len()))
        } else {
            Box::pin(run_client_statement(database, state, &explain.statement)).await?
        };
        let elapsed = started.elapsed();
        match outcome {
            Ok(result) => {
                lines.push(format!("Actual: {result}"));
                lines.push(format!(
                    "Execution Time: {:.3} ms",
                    elapsed.as_secs_f64() * 1000.0
                ));
            }
            Err(e) => return fail_statement(state, stream, sqlstate_for(&e), &e).await,
        }
    }
    let mut description = Vec::new();
    description.extend_from_slice(&1i16.to_be_bytes());
    description.extend_from_slice(b"QUERY PLAN\0");
    description.extend_from_slice(&0i32.to_be_bytes());
    description.extend_from_slice(&0i16.to_be_bytes());
    description.extend_from_slice(&25i32.to_be_bytes());
    description.extend_from_slice(&(-1i16).to_be_bytes());
    description.extend_from_slice(&(-1i32).to_be_bytes());
    description.extend_from_slice(&0i16.to_be_bytes());
    // Under the extended protocol the description is `Describe`'s.
    if !omit_description {
        send_message(stream, b'T', &description).await?;
    }
    for line in &lines {
        let mut row = Vec::with_capacity(line.len() + 6);
        row.extend_from_slice(&1i16.to_be_bytes());
        row.extend_from_slice(&(line.len() as i32).to_be_bytes());
        row.extend_from_slice(line.as_bytes());
        send_message(stream, b'D', &row).await?;
    }
    send_command_complete(stream, "EXPLAIN").await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_parse_both_ways() {
        let e = parse_explain("EXPLAIN ANALYZE VERBOSE SELECT 1")
            .unwrap()
            .unwrap();
        assert!(e.analyze && e.verbose);
        assert_eq!(e.statement, "SELECT 1");
        let e = parse_explain("explain (analyze false, costs off, format text) select 1;")
            .unwrap()
            .unwrap();
        assert!(!e.analyze);
        assert_eq!(
            parse_explain("EXPLAIN (FORMAT JSON) SELECT 1")
                .unwrap()
                .unwrap_err()
                .0,
            "0A000"
        );
        assert!(parse_explain("EXPLAINX").is_none());
    }

    #[test]
    fn plans_name_the_engines_passes() {
        let p = plan_lines(
            "SELECT a.x, count(*) FROM a JOIN b ON a.id = b.aid WHERE b.n > 1 GROUP BY a.x ORDER BY 2 LIMIT 5",
        );
        assert_eq!(
            p,
            [
                "Limit: 5",
                "  Sort",
                "    Sort Key: 2",
                "    HashAggregate",
                "      Group Key: a.x",
                "      Hash Join",
                "        Inner join b: a.id = b.aid",
                "        Filter: (b.n > 1)",
                "        Scan on a",
                "        Scan on b",
            ]
        );
        let p = plan_lines("UPDATE t SET v = 1 WHERE id = 3");
        assert_eq!(p[0], "Update on t");
        assert!(
            p.iter()
                .any(|l| l.contains("Index use: decided as the scan runs")),
            "{p:?}"
        );
        assert_eq!(
            plan_lines("INSERT INTO t VALUES (1)"),
            ["Insert on t", "  Values"]
        );
    }
}

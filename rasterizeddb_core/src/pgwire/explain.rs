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
//!
//! `FORMAT JSON` and `FORMAT XML` give the same plan as one value, in
//! PostgreSQL's shape and under its names, for the tools that draw it. A
//! node says only what is known: there are no costs, and `Plan Rows` is on a
//! scan alone, the rows of its table before its filter.

use std::io;

use rclite::Arc;
use tokio::io::{AsyncRead, AsyncWrite};

use super::policy_paths::run_client_statement;
use super::trigger_exec::query_as_caller;
use super::{SessionState, TxId, fail_statement, send_command_complete, send_message, sqlstate_for};
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::rql::join::find_keyword;

/// `EXPLAIN`'s options and the statement it explains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Explain {
    pub format: Format,
    pub analyze: bool,
    pub verbose: bool,
    pub statement: String,
}

/// What `EXPLAIN` answers in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    /// A row per line.
    Text,
    /// One `json` value.
    Json,
    /// One value of text, where PostgreSQL's is of its type `xml`.
    Xml,
}

impl Format {
    /// The type of the `QUERY PLAN` column.
    pub(crate) fn column_type(self) -> DbType {
        match self {
            Format::Json => DbType::JSONTEXT,
            Format::Text | Format::Xml => DbType::STRING,
        }
    }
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
        format: Format::Text,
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
                "FORMAT" => {
                    explain.format = match value.as_deref() {
                        Some("TEXT") => Format::Text,
                        Some("JSON") => Format::Json,
                        Some("XML") => Format::Xml,
                        Some("YAML") => {
                            return Some(Err(("0A000", "EXPLAIN (FORMAT YAML) is not supported".to_string())));
                        }
                        other => {
                            let other = other.unwrap_or("").to_ascii_lowercase();
                            return Some(Err(("22023", format!("unrecognized value for EXPLAIN option \"format\": \"{other}\""))));
                        }
                    };
                }
                "COSTS" | "BUFFERS" | "TIMING" | "SUMMARY" | "SETTINGS" | "WAL"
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
    // A `SELECT … INTO t` makes a table, and is run as what does.
    explain.statement = crate::core::sql_scan::select_into(rest).unwrap_or_else(|| rest.to_string());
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
            .is_some_and(|filter| crate::core::search::sql::search_condition(&filter).is_some());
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
    match crate::core::rql::join::planning_order(from) {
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

/// What a line of a plan that reads a view begins with. Under it stands what
/// the view reads.
const VIEW_SCAN: &str = "Subquery Scan on ";

/// How deep the views under a view are shown.
const VIEWS_SHOWN: usize = 16;

/// `lines`, the plan of `statement`, with the plan of each view's query under
/// the scan of the view, and a write of a view as one of the table it goes to.
/// `hidden` are names that are no view's here (a temporary table's).
///
/// Boxed: a view may read another.
fn with_views<'a>(
    database: &'a Arc<Database>,
    statement: &'a str,
    lines: Vec<String>,
    hidden: &'a [String],
    tx: Option<TxId>,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<String>> + Send + 'a>> {
    use crate::core::rql::views::{self, ViewKind};
    Box::pin(async move {
        let named = |line: &str, start: &str| line.trim_start().strip_prefix(start).map(|r| r.split(' ').next().unwrap_or(r).to_string());
        if depth >= VIEWS_SHOWN || !lines.iter().any(|l| named(l, "Scan on ").is_some_and(|name| database.names_a_view(&name))) {
            return lines;
        }
        let items = views::cte_names(statement);
        let mut out = Vec::with_capacity(lines.len());
        let mut at = 0;
        while at < lines.len() {
            let line = &lines[at];
            at += 1;
            let view = match named(line, "Scan on ").filter(|name| !items.contains(name) && !hidden.contains(name)) {
                Some(name) if database.names_a_view(&name) => views::lookup(database, &name, tx).await.ok().flatten(),
                _ => None,
            };
            let Some(view) = view.filter(|v| v.kind == ViewKind::View) else {
                out.push(line.clone());
                continue;
            };
            let indent = line.len() - line.trim_start().len();
            out.push(format!("{}{VIEW_SCAN}{}", &line[..indent], &line[indent + "Scan on ".len()..]));
            // What is said of the scan, before what it reads.
            while at < lines.len() && lines[at].len() - lines[at].trim_start().len() > indent {
                out.push(lines[at].clone());
                at += 1;
            }
            let query = views::as_read(database, &view.definition, tx).await.unwrap_or_else(|_| view.definition.clone());
            let under = with_views(database, &query, plan_lines_with(&query, None), &[], tx, depth + 1).await;
            out.extend(under.into_iter().map(|line| format!("{}  {line}", " ".repeat(indent))));
        }
        out
    })
}

/// The table a write of the view `name` goes to; `None` for no view, or for a
/// write that triggers of a view do.
async fn table_written(database: &Arc<Database>, name: &str, event: crate::core::rql::triggers::Event, tx: Option<TxId>) -> Option<String> {
    use super::view_writes;
    let mut name = name.to_string();
    for _ in 0..VIEWS_SHOWN {
        let view = match database.names_a_view(&name) {
            true => crate::core::rql::views::lookup(database, &name, tx).await.ok()?,
            false => None,
        };
        let Some(view) = view else { return Some(name) };
        if view_writes::done_instead(database, &name, tx).await.ok()?.contains(&event) {
            return None;
        }
        name = Box::pin(view_writes::target(database, &view, None, tx)).await.ok()?.ok()?.0.relation;
    }
    None
}

/// A plan's step, for the formats a program reads.
#[derive(Debug, Default, PartialEq)]
struct Node {
    /// Its properties, in PostgreSQL's names, `Node Type` first.
    about: Vec<(&'static str, Value)>,
    inputs: Vec<Node>,
}

#[derive(Debug, PartialEq)]
enum Value {
    Text(String),
    Number(u64),
    /// A list of texts.
    List(Vec<String>),
}

impl Node {
    fn new(kind: &str) -> Node {
        Node { about: vec![("Node Type", Value::Text(kind.to_string()))], inputs: Vec::new() }
    }

    fn with(mut self, name: &'static str, value: &str) -> Node {
        self.about.push((name, Value::Text(value.to_string())));
        self
    }

    /// Adds `text` to the list `name`.
    fn list(&mut self, name: &'static str, text: &str) {
        match self.about.iter_mut().find(|(n, _)| *n == name) {
            Some((_, Value::List(items))) => items.push(text.to_string()),
            _ => self.about.push((name, Value::List(vec![text.to_string()]))),
        }
    }

    /// A relation as a plan's line writes it, `table[ label]`.
    fn relation(self, text: &str) -> Node {
        let (table, label) = text.rsplit_once(' ').unwrap_or((text, text));
        self.with("Relation Name", table).with("Alias", label)
    }
}

/// What a line of the plan's text is.
enum Line {
    Node(Node),
    /// Said of the step it stands under.
    About(&'static str, String),
    /// Said of the step after it.
    Note,
}

fn read_line(line: &str) -> Line {
    for (start, kind) in [("Insert on ", "Insert"), ("Update on ", "Update"), ("Delete on ", "Delete"), ("Merge on ", "Merge")] {
        if let Some(target) = line.strip_prefix(start) {
            return Line::Node(Node::new("ModifyTable").with("Operation", kind).relation(target));
        }
    }
    for (start, name) in [
        ("Sort Key: ", "Sort Key"),
        ("Group Key: ", "Group Key"),
        ("Join Filter: ", "Join Filter"),
        ("Scan Filter: ", "Filter"),
        ("Filter: ", "Filter"),
        ("Index use: ", "Index Use"),
        ("Search: ", "Search"),
    ] {
        if let Some(value) = line.strip_prefix(start) {
            return Line::About(name, value.to_string());
        }
    }
    if let Some(count) = line.strip_prefix("Limit: ") {
        return Line::Node(Node::new("Limit").with("Limit", count));
    }
    if let Some(view) = line.strip_prefix(VIEW_SCAN) {
        return Line::Node(Node::new("Subquery Scan").with("Alias", view.rsplit_once(' ').map_or(view, |(_, label)| label)));
    }
    if let Some(relation) = line.strip_prefix("Scan on ") {
        return Line::Node(Node::new("Scan").relation(relation));
    }
    if let Some(from) = line.strip_prefix("Scan: ") {
        return Line::Node(Node::new("Scan").with("From", from));
    }
    if let Some(verb) = line.strip_prefix("Utility statement: ") {
        return Line::Node(Node::new("Utility Statement").with("Statement", verb));
    }
    match line {
        "HashAggregate" => Line::Node(Node::new("Aggregate").with("Strategy", "Hashed")),
        "Aggregate" => Line::Node(Node::new("Aggregate").with("Strategy", "Plain")),
        "Sort" | "Hash Join" | "Result" | "Values" => Line::Node(Node::new(line)),
        _ if line.contains(" join ") => Line::About("Joins", line.to_string()),
        _ => Line::Note,
    }
}

/// The steps the plan's `lines` tell, as the tree their indents make.
fn plan_tree(lines: &[String]) -> Node {
    /// Puts every open step deeper than `depth` under the one above it.
    fn close(open: &mut Vec<(usize, Node)>, depth: usize) {
        while open.len() > 1 && open.last().is_some_and(|(d, _)| *d >= depth) {
            if let Some((_, done)) = open.pop()
                && let Some((_, above)) = open.last_mut()
            {
                above.inputs.push(done);
            }
        }
    }
    let mut open: Vec<(usize, Node)> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    for line in lines {
        let text = line.trim_start();
        let depth = (line.len() - text.len()) / 2;
        match read_line(text) {
            Line::Node(mut node) => {
                for note in notes.drain(..) {
                    node.list("Notes", &note);
                }
                close(&mut open, depth);
                open.push((depth, node));
            }
            Line::About(name, value) => {
                close(&mut open, depth);
                if let Some((_, node)) = open.last_mut() {
                    node.list(name, &value);
                }
            }
            Line::Note => notes.push(text.to_string()),
        }
    }
    close(&mut open, 0);
    let mut root = open.into_iter().next().map_or_else(|| Node::new("Result"), |(_, node)| node);
    settle(&mut root);
    root
}

/// A list PostgreSQL gives as one text, as one.
fn settle(node: &mut Node) {
    crate::core::stack_limit::must();
    for (name, value) in &mut node.about {
        if matches!(*name, "Sort Key" | "Group Key" | "Joins" | "Notes") {
            continue;
        }
        if let Value::List(items) = value {
            *value = Value::Text(items.join(" AND "));
        }
    }
    node.inputs.iter_mut().for_each(settle);
}

/// Puts the rows of each scan's table on it; of one that a view reads only
/// with `views`.
async fn count_rows(database: &Arc<Database>, root: &mut Node, views: bool) {
    let mut left = vec![root];
    while let Some(node) = left.pop() {
        let table = node.about.iter().find_map(|(name, value)| match value {
            Value::Text(table) if *name == "Relation Name" => Some(table.clone()),
            _ => None,
        });
        if node.about.first().is_some_and(|(_, kind)| *kind == Value::Text("Scan".to_string()))
            && let Some(table) = table
            && let Some(view) = database.schema_view(&table)
            && let Ok(totals) = view.stats().totals().await
        {
            // As `pg_class.reltuples` counts them.
            let rows = totals
                .swept_live
                .unwrap_or_else(|| totals.ids_handed_out.saturating_sub(totals.deleted_since_open).min(totals.slots));
            let grouped = crate::core::rql::catalog_views::grouped_rows(database, &table).await.max(0) as u64;
            node.about.push(("Plan Rows", Value::Number(rows.saturating_add(grouped))));
        }
        if views || node.about.first().is_none_or(|(_, kind)| *kind != Value::Text("Subquery Scan".to_string())) {
            left.extend(node.inputs.iter_mut());
        }
    }
}

fn json_text(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

/// `node` as a JSON object, its lines after the first indented by `at`.
fn json_node(node: &Node, at: usize) -> String {
    crate::core::stack_limit::must();
    let pad = " ".repeat(at + 2);
    let mut parts: Vec<String> = node
        .about
        .iter()
        .map(|(name, value)| {
            let value = match value {
                Value::Text(text) => json_text(text),
                Value::Number(n) => n.to_string(),
                Value::List(items) => format!("[{}]", items.iter().map(|i| json_text(i)).collect::<Vec<_>>().join(", ")),
            };
            format!("{pad}{}: {value}", json_text(name))
        })
        .collect();
    if !node.inputs.is_empty() {
        let inputs: Vec<String> = node.inputs.iter().map(|n| format!("{pad}  {}", json_node(n, at + 4))).collect();
        parts.push(format!("{pad}\"Plans\": [\n{}\n{pad}]", inputs.join(",\n")));
    }
    format!("{{\n{}\n{}}}", parts.join(",\n"), " ".repeat(at))
}

fn xml_text(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

fn xml_node(node: &Node, at: usize, out: &mut String) {
    crate::core::stack_limit::must();
    let pad = " ".repeat(at);
    out.push_str(&format!("{pad}<Plan>\n"));
    for (name, value) in &node.about {
        let tag = name.replace(' ', "-");
        match value {
            Value::Text(text) => out.push_str(&format!("{pad}  <{tag}>{}</{tag}>\n", xml_text(text))),
            Value::Number(n) => out.push_str(&format!("{pad}  <{tag}>{n}</{tag}>\n")),
            Value::List(items) => {
                out.push_str(&format!("{pad}  <{tag}>\n"));
                for item in items {
                    out.push_str(&format!("{pad}    <Item>{}</Item>\n", xml_text(item)));
                }
                out.push_str(&format!("{pad}  </{tag}>\n"));
            }
        }
    }
    if !node.inputs.is_empty() {
        out.push_str(&format!("{pad}  <Plans>\n"));
        for input in &node.inputs {
            xml_node(input, at + 4, out);
        }
        out.push_str(&format!("{pad}  </Plans>\n"));
    }
    out.push_str(&format!("{pad}</Plan>\n"));
}

/// The plan as one value in `format`; `took` is how long it ran, in
/// milliseconds, when it was run.
fn plan_value(format: Format, plan: &Node, took: Option<f64>) -> String {
    match format {
        Format::Xml => {
            let mut out = "<explain xmlns=\"http://www.postgresql.org/2009/explain\">\n  <Query>\n".to_string();
            xml_node(plan, 4, &mut out);
            if let Some(ms) = took {
                out.push_str(&format!("    <Execution-Time>{ms:.3}</Execution-Time>\n"));
            }
            out.push_str("  </Query>\n</explain>");
            out
        }
        _ => {
            let took = took.map(|ms| format!(",\n    \"Execution Time\": {ms:.3}")).unwrap_or_default();
            format!("[\n  {{\n    \"Plan\": {}{took}\n  }}\n]", json_node(plan, 4))
        }
    }
}

/// Why the session's role may not run `statement`, which EXPLAIN is asked
/// about; `None` when it may, or when the session administers.
async fn rights_refusal(database: &Arc<Database>, state: &SessionState, statement: &str) -> Option<(&'static str, String)> {
    use super::privilege_statements;
    use crate::core::rql::{functions, privileges, views};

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
    // The functions it calls, and those its views call, which PostgreSQL
    // asks of the role that reads the view.
    if functions::may_call_a_routine(database, text).await {
        let rows = match privileges::load_shared(database, state.current_tx()).await {
            Ok(rows) => rows,
            Err(e) => return Some(privileges::unreadable("privilege", &e.to_string())),
        };
        let marked = match functions::marked_for(database, text, &state.writers(), state.current_tx()).await {
            Ok(marked) => marked,
            Err(e) => return Some(("42501", format!("permission denied: the routine catalogue could not be read ({e})"))),
        };
        let called = match functions::functions_called(database, marked.as_deref().unwrap_or(text), state.current_tx()).await {
            Ok(called) => called,
            Err(e) => return Some(privileges::unreadable("routine", &e)),
        };
        for routine in called {
            if !privileges::may_execute(&rows, reader, &crate::core::rql::routine_rights::key(&routine)) {
                return Some(("42501", format!("permission denied for function {}", routine.name)));
            }
        }
    }
    if views::has_any(database) {
        // Another error of theirs is told when the statement runs.
        return super::view_calls_refusal(database, state, text, Some(reader)).await.filter(|(code, _)| *code == "42501");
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
    if crate::core::rql::views::has_any(database) {
        use crate::core::rql::triggers::Event;
        let hidden: Vec<String> = state.temp_tables.iter().filter(|t| !t.view).map(|t| t.name.clone()).collect();
        let tx = state.current_tx();
        for (start, event) in [("Insert on ", Event::Insert), ("Update on ", Event::Update), ("Delete on ", Event::Delete)] {
            if let Some(name) = lines.first().and_then(|l| l.strip_prefix(start)).filter(|name| !hidden.iter().any(|h| h == name))
                && database.names_a_view(name)
                && let Some(table) = table_written(database, name, event, tx).await
            {
                lines[0] = format!("{start}{table}");
            }
        }
        lines = with_views(database, &explain.statement, lines, &hidden, tx, 0).await;
    }
    let mut plan = None;
    if explain.format != Format::Text {
        let mut root = plan_tree(&lines);
        // How many rows a table has is for whoever may read it.
        if state.principal.may_administer()
            || super::privilege_statements::check(database, state, &explain.statement).await.is_none()
        {
            count_rows(database, &mut root, state.principal.may_administer()).await;
        }
        plan = Some(root);
    }
    let mut took = None;
    // Run, it is held to what the statement alone is (`EXPLAIN ANALYZE EXECUTE q`).
    #[cfg(feature = "sharding")]
    if explain.analyze
        && let Some((code, message)) = super::one_shard::refusal(database, state, &explain.statement).await
    {
        return fail_statement(state, stream, code, &message).await;
    }
    if explain.analyze {
        let started = std::time::Instant::now();
        // The client's own statement: with its rights and row security.
        // (`SELECT … INTO` makes a table, its role's as any it makes is.)
        let outcome = if is_select && super::privilege_statements::select_into(&explain.statement).is_none() {
            query_as_caller(database, state, &explain.statement, &[])
                .await?
                .map(|rows| {
                    if let Some(root) = &mut plan {
                        root.about.push(("Actual Rows", Value::Number(rows.rows.len() as u64)));
                    }
                    format!("{} rows", rows.rows.len())
                })
        } else {
            Box::pin(run_client_statement(database, state, &explain.statement)).await?
        };
        let elapsed = started.elapsed();
        match outcome {
            Ok(result) => {
                took = Some(elapsed.as_secs_f64() * 1000.0);
                lines.push(format!("Actual: {result}"));
                lines.push(format!(
                    "Execution Time: {:.3} ms",
                    elapsed.as_secs_f64() * 1000.0
                ));
            }
            Err(e) => return fail_statement(state, stream, sqlstate_for(&e), &e).await,
        }
    }
    if let Some(plan) = &plan {
        lines = vec![plan_value(explain.format, plan, took)];
    }
    let mut description = Vec::new();
    description.extend_from_slice(&1i16.to_be_bytes());
    description.extend_from_slice(b"QUERY PLAN\0");
    description.extend_from_slice(&0i32.to_be_bytes());
    description.extend_from_slice(&0i16.to_be_bytes());
    description.extend_from_slice(&explain.format.column_type().pg_oid().to_be_bytes());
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
        let format = |sql: &str| parse_explain(sql).unwrap().map(|e| e.format).map_err(|e| e.0);
        assert_eq!(format("EXPLAIN SELECT 1"), Ok(Format::Text));
        assert_eq!(format("EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1"), Ok(Format::Json));
        assert_eq!(format("explain (format 'xml') select 1"), Ok(Format::Xml));
        assert_eq!(format("EXPLAIN (FORMAT YAML) SELECT 1"), Err("0A000"));
        assert_eq!(format("EXPLAIN (FORMAT csv) SELECT 1"), Err("22023"));
        assert!(parse_explain("EXPLAINX").is_none());
    }

    /// Catches a step lost from the tree or put under the wrong one, and a
    /// value written without its escapes.
    #[test]
    fn a_plan_in_json_is_the_text_as_a_tree() {
        let lines = plan_lines(
            "SELECT a.x, count(*) FROM a JOIN b c ON a.id = c.aid WHERE c.n > 1 AND a.x <> 'q\"&' GROUP BY a.x ORDER BY 2 LIMIT 5",
        );
        let tree = plan_tree(&lines);
        let json: serde_json::Value = serde_json::from_str(&plan_value(Format::Json, &tree, Some(1.5))).unwrap();
        assert_eq!(json.as_array().map(Vec::len), Some(1));
        assert_eq!(json[0]["Execution Time"], 1.5);
        let mut node = &json[0]["Plan"];
        for kind in ["Limit", "Sort", "Aggregate", "Hash Join"] {
            assert_eq!(node["Node Type"], kind);
            if kind != "Hash Join" {
                assert_eq!(node["Plans"].as_array().map(Vec::len), Some(1), "{kind}");
                node = &node["Plans"][0];
            }
        }
        assert_eq!(node["Filter"], "(c.n > 1 AND a.x <> 'q\"&')");
        assert_eq!(node["Plans"][0]["Relation Name"], "a");
        assert_eq!((&node["Plans"][1]["Relation Name"], &node["Plans"][1]["Alias"]), (&"b".into(), &"c".into()));
        let xml = plan_value(Format::Xml, &tree, None);
        assert!(xml.contains("<Relation-Name>b</Relation-Name>") && xml.contains("&lt;&gt; 'q\"&amp;'"), "{xml}");
        assert_eq!(xml.matches("<Plan>").count(), xml.matches("</Plan>").count());
        let update = plan_tree(&plan_lines("UPDATE t SET v = 1 WHERE id = 3"));
        assert_eq!(update.about[1], ("Operation", Value::Text("Update".to_string())));
        assert_eq!(update.inputs.len(), 1);
    }

    /// A plan many steps deep is written with a mark closed for each opened;
    /// one deeper than the stack is the statement's error.
    #[test]
    fn a_deep_plan_is_written_or_refused() {
        let chain = |levels: usize| {
            let mut node = Node::new("Scan").relation("t");
            for _ in 0..levels {
                let mut above = Node::new("Hash Join");
                above.inputs.push(node);
                node = above;
            }
            node
        };
        let lines: Vec<String> = (0..30).map(|depth| format!("{}Hash Join", "  ".repeat(depth))).collect();
        let mut tree = plan_tree(&lines);
        assert_eq!(plan_value(Format::Json, &tree, None).matches("\"Node Type\"").count(), 30);
        while let Some(input) = tree.inputs.pop() {
            assert!(tree.inputs.is_empty());
            tree = input;
        }
        let tree = chain(50);
        let mut json: serde_json::Value = serde_json::from_str(&plan_value(Format::Json, &tree, None)).unwrap();
        let mut plan = json[0]["Plan"].take();
        for _ in 0..50 {
            assert_eq!(plan["Node Type"], "Hash Join");
            plan = plan["Plans"][0].take();
        }
        assert_eq!(plan["Relation Name"], "t");
        let xml = plan_value(Format::Xml, &tree, None);
        assert_eq!((xml.matches("<Plan>").count(), xml.matches("</Plan>").count()), (51, 51));

        // (Kept: letting go of it goes as deep.)
        let deep: &'static Node = Box::leak(Box::new(chain(20_000)));
        for json in [true, false] {
            let written = std::thread::Builder::new()
                .stack_size(512 << 10)
                .spawn(move || {
                    let format = if json { Format::Json } else { Format::Xml };
                    std::panic::catch_unwind(|| plan_value(format, deep, None).len())
                        .map_err(|why| crate::core::stack_limit::said(&*why).map(str::to_string))
                })
                .unwrap()
                .join()
                .unwrap();
            assert_eq!(written, Err(Some(crate::core::stack_limit::MESSAGE.to_string())), "json: {json}");
        }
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

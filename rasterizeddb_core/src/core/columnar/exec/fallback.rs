//! A statement the columnar engine does not run, over a column-only table:
//! run by the row executor over a copy of the columns it reads.
//!
//! The row executor reads no column-only table. A statement the engine
//! declines (a function it does not compute, a construct it does not plan)
//! is given a WITH item named like each column-only table it reads,
//! `WITH t AS (SELECT <columns it names> FROM t) <statement>`. The item's
//! body is one the engine answers, and the row executor then runs the
//! statement over the copy, with PostgreSQL's errors.
//!
//! A copy holds the table's rows, so a table of more rows than
//! [`most_rows`] keeps the refusal (`RDB_COLUMN_ONLY_FALLBACK_ROWS`; `0`
//! turns the fallback off).

use crate::core::database::Database;
use std::collections::HashSet;
use rclite::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The marker a refusal of the engine starts with on a column-only table.
pub const REFUSAL: &str = "0A000: this statement is not supported on a column-only table";

static MOST: AtomicU64 = AtomicU64::new(u64::MAX);

/// The most rows a table is copied with (`RDB_COLUMN_ONLY_FALLBACK_ROWS`,
/// default five million).
pub fn most_rows() -> u64 {
    match MOST.load(Ordering::Relaxed) {
        u64::MAX => {
            let n = std::env::var("RDB_COLUMN_ONLY_FALLBACK_ROWS").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(5_000_000);
            MOST.store(n, Ordering::Relaxed);
            n
        }
        n => n,
    }
}

pub fn set_most_rows(n: u64) {
    MOST.store(n.min(u64::MAX - 1), Ordering::Relaxed);
}

/// The words of `sql` outside quotes, folded to lower case, and whether a
/// `*` other than `count(*)`'s is among its tokens.
fn words(sql: &str) -> (HashSet<String>, bool) {
    let b = sql.as_bytes();
    let mut out = HashSet::new();
    let mut star = false;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c == b'\'' || c == b'"' {
            let q = c;
            let start = i + 1;
            i += 1;
            while i < b.len() && b[i] != q {
                i += 1;
            }
            // A quoted identifier is a word too.
            if q == b'"' {
                out.insert(sql[start..i.min(b.len())].to_string());
            }
            i += 1;
            continue;
        }
        if c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80 {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] >= 0x80) {
                i += 1;
            }
            out.insert(sql[start..i].to_lowercase());
            continue;
        }
        if c == b'*' {
            let before = sql[..i].trim_end();
            let after = sql[i + 1..].trim_start();
            if !(before.ends_with('(') && after.starts_with(')')) {
                star = true;
            }
        }
        i += 1;
    }
    (out, star)
}

/// `sql` with `quoted` outside string constants written `bare`.
fn unquoted(sql: &str, quoted: &str, bare: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut in_text = false;
    let mut i = 0;
    while i < sql.len() {
        let rest = &sql[i..];
        if !in_text && rest.starts_with(quoted) {
            out.push_str(bare);
            i += quoted.len();
            continue;
        }
        let c = rest.chars().next().expect("not past the end");
        if c == '\'' {
            in_text = !in_text;
        }
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// The partitions of parent `name`; `None` when it is no parent.
async fn partitions(database: &Arc<Database>, name: &str) -> Option<Vec<String>> {
    use crate::core::rql::declared_partitions as dp;
    if !database.declared_partitions.contains(name) {
        return None;
    }
    let fields = database.schema_view(name)?.schema().fields.clone();
    let kind = |key: &str| fields.iter().find(|f| f.name.eq_ignore_ascii_case(key)).and_then(dp::Kind::of);
    Some(dp::load(database, name, kind, None).await.ok()??.partitions.into_iter().map(|p| p.name).collect())
}

/// Whether `name` is column-only, or a parent with a column-only partition
/// (an analytics table's).
async fn column_only(database: &Arc<Database>, name: &str) -> bool {
    let only = |n: &str| database.schema_view(n).is_some_and(|v| v.schema().special.is_column_only());
    only(name) || partitions(database, name).await.is_some_and(|p| p.iter().any(|p| only(p)))
}

/// The rows of table `name`, or of each partition of it.
async fn rows_of(database: &Arc<Database>, name: &str) -> Option<u64> {
    let mut names = vec![name.to_string()];
    names.extend(partitions(database, name).await.unwrap_or_default());
    let mut rows = 0;
    for n in names {
        let Some(relation) = database.relation(&n) else { continue };
        let crate::core::database::Relation::Plain(table) = relation else { continue };
        if !table.schema.special.is_columnar() {
            continue;
        }
        rows += crate::core::columnar::store::figures(&table).await.ok()?.rows
            + crate::core::columnar::store::waiting(&table).await.unwrap_or(0);
    }
    Some(rows)
}

/// `sql` with a copy of each column-only table it reads, for the row
/// executor; `None` when it reads none, or one the fallback does not take
/// (`Some(Err)`: a table of too many rows, with the reason).
pub async fn rewritten(database: &Arc<Database>, sql: &str, why: &str) -> Option<Result<String, String>> {
    // A query only: a statement that writes would write the copy.
    if !super::may_answer(sql) {
        return None;
    }
    // A table named in quotes (a partition, as a parent's read is written
    // out) without them, where the name needs none: a WITH item takes its
    // place by its plain name.
    let mut plain = String::new();
    let sql: &str = {
        let mut out = sql.to_string();
        for w in words(sql).0 {
            let simple = w.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                && w.chars().next().is_some_and(|c| !c.is_ascii_digit());
            let quoted = format!("\"{w}\"");
            if simple && out.contains(&quoted) && database.schema_view(&w).is_some_and(|v| v.schema().special.is_column_only()) {
                out = unquoted(&out, &quoted, &w);
            }
        }
        plain.push_str(&out);
        &plain
    };
    let (words, star) = words(sql);
    if ["insert", "update", "delete", "merge", "truncate", "into"].iter().any(|w| words.contains(*w)) {
        return None;
    }
    let mut tables: Vec<String> = Vec::new();
    for w in &words {
        if database.schema_view(w).is_none() || crate::core::rql::cte::replace_relation_references(sql, w, "\u{1}") == sql {
            continue;
        }
        if column_only(database, w).await {
            tables.push(w.clone());
        }
    }
    if tables.is_empty() {
        return None;
    }
    tables.sort();
    let most = most_rows();
    if most == 0 {
        return None;
    }
    let upper = sql.to_ascii_uppercase();
    let mut defined: HashSet<String> = HashSet::new();
    if crate::core::rql::cte::has_with_clause(sql) {
        if upper.split_whitespace().any(|w| w == "RECURSIVE") {
            return None;
        }
        let (defs, _) = crate::core::rql::cte::split_with(sql).ok()??;
        defined = defs.iter().map(|d| d.name.to_lowercase()).collect();
    }
    let mut items = Vec::new();
    for t in &tables {
        // A WITH item of the statement's own named like the table: its
        // body may read the table, and two items of one name are refused.
        if defined.contains(t) {
            return None;
        }
        let rows = rows_of(database, t).await?;
        if rows > most {
            return Some(Err(format!(
                "{REFUSAL}: the columnar engine does not run it ({why}), and {t} holds {rows} rows, more than the {most} the row executor is given a copy of (RDB_COLUMN_ONLY_FALLBACK_ROWS)"
            )));
        }
        let labels = crate::core::rql::cte::relation_labels(t, database)?;
        let mut cols: Vec<&String> = if star { labels.iter().collect() } else { labels.iter().filter(|l| words.contains(&l.to_lowercase()) || words.contains(l.as_str())).collect() };
        if cols.is_empty() {
            cols.push(labels.first()?);
        }
        let list: Vec<String> = cols.iter().map(|c| format!("\"{}\"", c.replace('"', "\"\""))).collect();
        items.push(format!("{t} AS (SELECT {} FROM {t})", list.join(", ")));
    }
    let items = items.join(", ");
    // The calls the engine kept for itself (`corr`, `arg_max`, …), as the
    // row executor reads them.
    let sql = crate::core::rql::more_syntax::rewrite(sql).unwrap_or_else(|| sql.to_string());
    let trimmed = sql.trim_start();
    Some(Ok(if crate::core::rql::cte::has_with_clause(&sql) {
        // After the keyword: the copies come first, for every item to read.
        format!("WITH {items}, {}", trimmed[4..].trim_start())
    } else {
        format!("WITH {items} {trimmed}")
    }))
}

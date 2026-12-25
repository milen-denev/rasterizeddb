//! Cluster DDL's shard side (sharding-plan.md B1a.10): the schema
//! fingerprint each shard acks after applying a `DdlApply`.
//!
//! The procedure (lock, apply on every shard idempotently, compare the
//! fingerprints, publish the next schema epoch or mark the table `PARTIAL`)
//! runs from the operator tool; a shard only applies and answers with
//! [`fingerprint`]. Two shards whose fingerprints differ would store the same
//! column under different write orders, and a statement routed by the
//! gateway would read garbage on one of them, so the table is refused until
//! `CLUSTER DDL RESUME` makes them agree.

use crate::core::row::schema::TableSchema;

/// Seeds of the fingerprint's two halves ("RDBFP" 1 and 2).
const SEED_HI: u64 = 0x5244_4246_5000_0001;
const SEED_LO: u64 = 0x5244_4246_5000_0002;

/// A 128-bit fingerprint of `schema`'s stored shape: every column record in
/// order (live and dropped, the engine's `__null_`, `__ci_` and `__cia_`
/// companions included) with its write order, type, size, offset and flags;
/// the primary key; and every unique key's name, columns, predicate and
/// kind. Encoded field by field, never through `Debug`, so caches inside the
/// schema (a unique key's compiled predicate) cannot make two equal schemas
/// differ.
pub fn fingerprint(schema: &TableSchema) -> u128 {
    let mut b = Vec::with_capacity(64 + schema.fields.len() * 48);
    put_str(&mut b, &schema.name);
    b.push(schema.is_immutable as u8);
    put_u64(&mut b, schema.fields.len() as u64);
    for f in schema.fields.iter() {
        put_str(&mut b, &f.name);
        put_str(&mut b, &format!("{}", f.db_type));
        put_u64(&mut b, f.write_order);
        put_u64(&mut b, f.size as u64);
        put_u64(&mut b, f.offset);
        b.push(f.is_unique as u8);
        b.push(f.is_deleted as u8);
        b.push(f.without_time_zone as u8);
        b.push(f.json_text as u8);
        match f.scale {
            Some(sc) => {
                b.push(1);
                put_u64(&mut b, sc as u64);
            }
            None => b.push(0),
        }
        put_str(&mut b, &format!("{:?}", f.typmod_packed));
    }
    match &schema.primary_key {
        Some(pk) => {
            b.push(1);
            put_str(&mut b, pk);
        }
        None => b.push(0),
    }
    put_u64(&mut b, schema.unique_keys.len() as u64);
    for k in &schema.unique_keys {
        put_str(&mut b, &k.name);
        put_u64(&mut b, k.columns.len() as u64);
        for c in &k.columns {
            put_str(&mut b, c);
        }
        b.push(k.is_deleted as u8);
        b.push(k.from_index as u8);
        b.push(k.primary as u8);
        // (Only where it is so: a digest without one is what 1.2.9 makes.)
        if k.nulls_equal {
            b.push(b'N');
        }
        if let Some(exclusion) = &k.exclusion {
            b.push(b'X');
            put_str(&mut b, exclusion.method.name());
            for operator in &exclusion.operators {
                put_str(&mut b, operator.text());
            }
        }
        b.extend_from_slice(k.deferral.sql().as_bytes());
        match &k.predicate {
            Some(p) => {
                b.push(1);
                put_str(&mut b, p);
            }
            None => b.push(0),
        }
    }
    let hi = rasterizeddb_router::xxh64::xxh64(&b, SEED_HI);
    let lo = rasterizeddb_router::xxh64::xxh64(&b, SEED_LO);
    ((hi as u128) << 64) | lo as u128
}

fn put_u64(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}

fn put_str(b: &mut Vec<u8>, s: &str) {
    put_u64(b, s.len() as u64);
    b.extend_from_slice(s.as_bytes());
}

/// The tables a cluster DDL is changing right now (B4.6): set on every
/// shard before the DDL applies anywhere, cleared once every shard's
/// fingerprint agrees and the schema epoch is raised. While a table is
/// fenced, a statement that reads or writes it is refused with a
/// retryable 40001, so no statement runs against one shard's new schema
/// and another's old one. Kept in memory: a restarted shard is unfenced,
/// and the tool sets the fence again when it resumes.
static FENCE: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());
static FENCED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Replaces the fence with `tables` (comma separated; empty lifts it).
pub fn set_fence(tables: &str) {
    let list: Vec<String> = tables
        .split(',')
        .map(|t| t.trim().trim_matches('\'').trim_matches('"').to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .collect();
    FENCED.store(!list.is_empty(), std::sync::atomic::Ordering::Release);
    *FENCE.write().unwrap_or_else(|e| e.into_inner()) = list;
}

/// The fence as `SHOW CONFIG` reports it.
pub fn fence() -> String {
    FENCE.read().unwrap_or_else(|e| e.into_inner()).join(",")
}

/// The refusal for `stmt` while it touches a fenced table; `None` for a
/// statement that does not, and for the DDL and session statements the
/// change itself is made with.
pub fn fenced_refusal(stmt: &str) -> Option<String> {
    if !FENCED.load(std::sync::atomic::Ordering::Acquire) {
        return None;
    }
    let head = stmt.trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("").to_ascii_uppercase();
    if matches!(
        head.as_str(),
        "CREATE" | "ALTER" | "DROP" | "SET" | "SHOW" | "RESET" | "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT"
    ) {
        return None;
    }
    let fence = FENCE.read().unwrap_or_else(|e| e.into_inner());
    crate::core::rql::lock_set::relation_references(stmt).into_iter().find_map(|r| {
        let name = r.name.rsplit('.').next().unwrap_or(&r.name).trim_matches('"').to_ascii_lowercase();
        fence.contains(&name).then(|| {
            format!("40001: table {name} is having its schema changed across the cluster; retry the statement in a moment")
        })
    })
}

/// Whether `stmt` changes what every shard has to hold alike: its tables,
/// indexes, views, sequences, functions, types, triggers, policies, comments,
/// roles, privileges and the list of reference tables. Run on one shard alone
/// it leaves the shards different.
///
/// Not a `CREATE TEMPORARY …`, which is the session's. Nor `TRUNCATE`,
/// `REFRESH`, `VACUUM`, `REINDEX` and `ANALYZE`: they are about rows, and the
/// rows of a table that is not spread are on one shard.
pub fn changes_schema(stmt: &str) -> bool {
    use crate::core::sql_scan::starts_with_keyword;
    let text = first_statement(stmt);
    const HEADS: &[&str] = &[
        "CREATE", "ALTER", "DROP", "COMMENT", "GRANT", "REVOKE", "REASSIGN", "IMPORT", "SECURITY", "SHARD", "SELECT", "WITH", "EXPLAIN",
    ];
    let Some(head) = HEADS.iter().find(|h| starts_with_keyword(text, h)) else { return false };
    match *head {
        // `SELECT … INTO t` is `CREATE TABLE t AS SELECT …`.
        "SELECT" | "WITH" => crate::core::sql_scan::select_into(text).is_some_and(|made| creates_for_good(&made)),
        "CREATE" => creates_for_good(text),
        // (The engine has one namespace and no extensions: nothing is dropped.)
        "DROP" => !matches!(second_word(text).as_str(), "SCHEMA" | "EXTENSION"),
        "SECURITY" => second_word(text) == "LABEL",
        "SHARD" => matches!(second_word(text).as_str(), "REFERENCE" | "UNREFERENCE"),
        // One that is run (`ANALYZE`) makes its table.
        "EXPLAIN" => {
            let (_, rest) = explained(text);
            !starts_with_keyword(rest, "EXPLAIN") && changes_schema(rest)
        }
        _ => true,
    }
}

/// Whether `stmt`, one that [`changes_schema`], is about more than its
/// database: a role, a database or what they are given. The other shards have
/// these whether they have the database or not.
pub(crate) fn of_the_server(stmt: &str) -> bool {
    use crate::core::rql::lock_set::{is_kw, tokens_spanned};
    const WHAT: &[&str] = &["ROLE", "USER", "GROUP", "DATABASE", "TABLESPACE", "BRANCH", "SYSTEM"];
    let text = first_statement(stmt);
    let head = text.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_ascii_uppercase();
    if !matches!(head.as_str(), "CREATE" | "ALTER" | "DROP" | "IMPORT" | "COMMENT" | "GRANT" | "REVOKE") {
        return false;
    }
    let (toks, _) = tokens_spanned(text);
    let what = |i: usize| toks.get(i).is_some_and(|t| WHAT.iter().any(|w| is_kw(t, w)));
    match head.as_str() {
        "COMMENT" => what(2),
        // A role given to a role; a privilege is `ON` something.
        "GRANT" | "REVOKE" => match toks.iter().position(|t| is_kw(t, "ON")) {
            Some(on) => what(on + 1),
            None => true,
        },
        _ => what(1),
    }
}

/// `text` from its first word on: past comments, the `;` of statements with
/// nothing in them, and the parentheses of a query written in some, none of
/// which a server that runs it minds.
pub(crate) fn first_statement(text: &str) -> &str {
    let mut text = crate::core::sql_scan::after_leading_comments(text);
    while let Some(b';') = text.as_bytes().first() {
        text = crate::core::sql_scan::after_leading_comments(&text[1..]);
    }
    if text.starts_with('(')
        && let Some(close) = crate::core::sql_scan::matching_close(text, 0)
    {
        let inside = first_statement(&text[1..close]);
        // `(SELECT 1) UNION …` is the whole of it, whose first word is that.
        let rest = crate::core::sql_scan::after_leading_comments(&text[close + 1..]);
        return if rest.is_empty() || rest.starts_with(';') { inside } else { text[1..].trim_start_matches(|c: char| c == '(' || c.is_whitespace()) };
    }
    text
}

/// Whether an `EXPLAIN` runs its statement, and that statement.
pub(crate) fn explained(text: &str) -> (bool, &str) {
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    let mut run = false;
    let mut rest = after_leading_comments(&text["EXPLAIN".len()..]);
    // (Options in parentheses, and not a query in some.)
    if rest.starts_with('(') && !["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|w| starts_with_keyword(first_statement(rest), w)) {
        let end = rest.find(')').unwrap_or(rest.len());
        run = crate::core::sql_scan::contains_ignore_ascii_case(&rest[..end], b"analy");
        rest = rest.get(end + 1..).unwrap_or("");
    }
    loop {
        rest = after_leading_comments(rest);
        let Some(option) = ["ANALYZE", "ANALYSE", "VERBOSE"].iter().find(|w| starts_with_keyword(rest, w)) else { break };
        run |= *option != "VERBOSE";
        rest = &rest[option.len()..];
    }
    (run, first_statement(rest))
}

/// The word after the first of `text`, in upper case.
fn second_word(text: &str) -> String {
    let after = text.trim_start_matches(|c: char| c.is_ascii_alphanumeric());
    let after = crate::core::sql_scan::after_leading_comments(after);
    after.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').next().unwrap_or("").to_ascii_uppercase()
}

/// Whether `text`, a `CREATE`, makes something that outlives its session.
fn creates_for_good(text: &str) -> bool {
    let mut rest = text.trim_start_matches(|c: char| c.is_ascii_alphanumeric());
    loop {
        rest = crate::core::sql_scan::after_leading_comments(rest);
        let end = rest.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(rest.len());
        let word = rest[..end].to_ascii_uppercase();
        match word.as_str() {
            "OR" | "REPLACE" | "LOCAL" | "GLOBAL" => rest = &rest[end..],
            "TABLE" => return !crate::core::rql::lock_set::made_in_pg_temp(text),
            "SEQUENCE" => return !names_pg_temp(&rest[end..]),
            word => return !matches!(word, "TEMP" | "TEMPORARY" | "SCHEMA" | "EXTENSION"),
        }
    }
}

/// Whether what follows a `CREATE SEQUENCE` is `[IF NOT EXISTS] pg_temp.s`: a
/// temporary one, as PostgreSQL makes it.
fn names_pg_temp(rest: &str) -> bool {
    use crate::core::rql::lock_set::{Tok, is_kw, relation_span_at, tokens_spanned};
    let (toks, _) = tokens_spanned(rest);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t: &Tok<'_>| is_kw(t, w));
    let at = if kw(0, "IF") && kw(1, "NOT") && kw(2, "EXISTS") { 3 } else { 0 };
    kw(at, "pg_temp") && relation_span_at(&toks, at).is_some_and(|(_, first, next)| next - first > 1)
}

#[cfg(test)]
mod changes_schema_tests {
    use super::{changes_schema, of_the_server};

    #[test]
    fn a_role_or_a_database_is_more_than_the_databases() {
        for sql in [
            "CREATE ROLE r",
            "/* c */ alter user r with password 'x'",
            "DROP DATABASE d",
            "CREATE BRANCH b",
            "COMMENT ON ROLE r IS 'x'",
            "GRANT a TO b",
            "REVOKE a FROM b",
            "GRANT CONNECT ON DATABASE d TO r",
        ] {
            assert!(of_the_server(sql), "{sql}");
        }
        for sql in ["CREATE TABLE role (id INT)", "DROP TABLE \"user\"", "GRANT SELECT ON t TO r", "COMMENT ON TABLE t IS 'x'", "SELECT 1 AS x INTO t"] {
            assert!(!of_the_server(sql), "{sql}");
        }
    }

    #[test]
    fn what_every_shard_holds_alike_is_told_from_the_sessions_own() {
        for sql in [
            "ALTER TABLE t DROP COLUMN c",
            "/* v2 */ -- next\n create index i on t (a)",
            "CREATE TABLE t (id INT)",
            "create unlogged table t (id int)",
            "CREATE OR REPLACE VIEW v AS SELECT 1",
            "DROP SEQUENCE s",
            "CREATE SEQUENCE s",
            "CREATE SEQUENCE IF NOT EXISTS pg_temp",
            "CREATE SEQUENCE app.pg_temp",
            "COMMENT ON TABLE t IS 'x'",
            "GRANT SELECT ON t TO r",
            "SELECT 1 AS x INTO t",
            "WITH a AS (SELECT 1 x) SELECT * INTO t FROM a",
            "EXPLAIN ANALYZE CREATE TABLE t AS SELECT 1",
            "explain (analyze, costs off) create table t as select 1",
            "SHARD REFERENCE TABLE t",
            ";create table t (id int)",
            "; /* c */ ;; drop table t",
            "(SELECT 1 AS x INTO t)",
            "( (select 1 as x into t) );",
            "EXPLAIN ANALYZE (SELECT 1 AS x INTO t)",
            "DROP TABLE IF EXISTS t",
        ] {
            assert!(changes_schema(sql), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "SELECT into_col FROM t",
            "INSERT INTO t SELECT 1",
            "CREATE TEMP TABLE t (id INT)",
            "CREATE /* x */ LOCAL TEMPORARY TABLE t (id INT)",
            "create or replace temp view v as select 1",
            "CREATE TEMP SEQUENCE s",
            "CREATE SEQUENCE pg_temp.s START 5",
            "create sequence /* x */ if not exists pg_temp.s",
            "SELECT 1 AS x INTO TEMP t",
            "TRUNCATE t",
            "ANALYZE t",
            "EXPLAIN ANALYZE SELECT 1",
            "SHARD HOST ROLE 'a' 'b'",
            "CREATE TABLE pg_temp.t (id INT)",
            "create table if not exists PG_TEMP.t (id int)",
            "CREATE EXTENSION IF NOT EXISTS pgcrypto",
            "DROP SCHEMA s",
            "(SELECT 1) UNION (SELECT 2)",
            "EXPLAIN (SELECT 1)",
            ";",
            "",
        ] {
            assert!(!changes_schema(sql), "{sql}");
        }
    }
}

#[cfg(test)]
mod fence_tests {
    use super::*;

    #[test]
    fn b46_a_fenced_table_refuses_reads_and_writes_but_not_its_ddl() {
        set_fence("orders, \"Items\"");
        assert!(fenced_refusal("SELECT * FROM orders WHERE id = 1").is_some_and(|e| e.starts_with("40001")));
        assert!(fenced_refusal("UPDATE public.orders SET x = 1").is_some());
        assert!(fenced_refusal("SELECT 1 FROM other").is_none());
        assert!(fenced_refusal("ALTER TABLE orders ADD COLUMN y INT").is_none(), "the DDL itself runs");
        set_fence("");
        assert!(fenced_refusal("SELECT * FROM orders").is_none(), "lifted");
    }
}

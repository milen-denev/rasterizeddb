//! Statements that were refused, or answered otherwise than by PostgreSQL,
//! until 1.2.10. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::feature_round_tests::{db, q};
use super::owner_tests::{Session, session};
use super::type_round_tests::said;
use super::*;

/// Runs `steps` one after another in one session of a database of their own;
/// all that differ are reported.
async fn in_order(steps: &[(&str, &str)]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in steps {
        let got = one(&db, &mut s, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    said(q(db, s, sql).await)
}

/// Breaks when a window without a `FROM` is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_needs_no_from() {
    in_order(&[
        ("SELECT count(*) OVER ()", "1"),
        ("SELECT row_number() OVER (), 5 AS x", "1|5"),
        ("SELECT count(*) OVER () WHERE false", ""),
        ("SELECT * FROM (SELECT sum(3) OVER () AS s) AS t", "3"),
    ])
    .await;
}

/// Breaks when a temporary table has no triggers, policies or grants, or they
/// outlive it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temporary_table_has_triggers_policies_and_grants() {
    in_order(&[
        ("CREATE ROLE gap_r", ""),
        ("CREATE TEMP TABLE tt (a int primary key, b text)", ""),
        (
            "CREATE FUNCTION tgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.b := NEW.b || TG_TABLE_NAME || TG_OP; RETURN NEW; END $$",
            "",
        ),
        ("CREATE TRIGGER g BEFORE INSERT ON tt FOR EACH ROW EXECUTE FUNCTION tgf()", ""),
        ("INSERT INTO tt VALUES (1, 'x') RETURNING b", "xttINSERT"),
        ("SELECT tgname, tgrelid::regclass FROM pg_trigger", "g|tt"),
        (
            "SELECT pg_get_triggerdef(oid) FROM pg_trigger",
            "CREATE TRIGGER g BEFORE INSERT ON pg_temp.tt FOR EACH ROW EXECUTE FUNCTION tgf()",
        ),
        ("SELECT trigger_name, event_object_table FROM information_schema.triggers", "g|tt"),
        ("ALTER TABLE tt DISABLE TRIGGER g", ""),
        ("INSERT INTO tt VALUES (7, 'z') RETURNING b", "z"),
        ("DROP TRIGGER g ON tt", ""),
        ("GRANT SELECT ON tt TO gap_r", ""),
        ("SELECT relacl::text LIKE '%gap_r=r/%' FROM pg_class WHERE relname = 'tt'", "t"),
        ("CREATE POLICY p ON tt USING (a > 5)", ""),
        ("ALTER TABLE tt ENABLE ROW LEVEL SECURITY", ""),
        ("SELECT tablename, policyname FROM pg_policies", "tt|p"),
        ("SET ROLE gap_r", ""),
        ("SELECT a FROM tt", "7"),
        ("RESET ROLE", ""),
        ("DROP TRIGGER g ON tt", "!42704 trigger \"g\" for table \"tt\" does not exist"),
        ("DROP TABLE tt", ""),
        ("SELECT policyname FROM pg_policies", ""),
        ("SELECT count(*) FROM __rdb_acl WHERE relation LIKE '%tt'", "0"),
        ("CREATE TEMP TABLE tt (a int)", ""),
        ("INSERT INTO tt VALUES (1)", ""),
        ("SET ROLE gap_r", ""),
        ("SELECT a FROM tt", "1"),
    ])
    .await;
}

/// Breaks when `REPLICA IDENTITY` is not kept, not shown, or is given an index
/// that cannot be one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_has_the_replica_identity_it_was_given() {
    let shown = "SELECT relreplident FROM pg_class WHERE relname = 'ri'";
    let index = "SELECT indexrelid::regclass FROM pg_index WHERE indisreplident";
    in_order(&[
        ("CREATE TABLE ri (a int primary key, b int not null unique, c int unique, d int not null, e int not null)", ""),
        ("CREATE UNIQUE INDEX ri_part ON ri (d) WHERE d > 0", ""),
        ("CREATE INDEX ri_n ON ri (d)", ""),
        ("CREATE UNIQUE INDEX ri_de ON ri (d, e)", ""),
        (shown, "d"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_part", "!0A000 cannot use partial index \"ri_part\" as replica identity"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_n", "!42809 cannot use non-unique index \"ri_n\" as replica identity"),
        (
            "ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_c_key",
            "!42809 index \"ri_c_key\" cannot be used as replica identity because column \"c\" is nullable",
        ),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX nope", "!42704 index \"nope\" for table \"ri\" does not exist"),
        ("ALTER TABLE ri REPLICA IDENTITY foo", "!42601 syntax error at or near \"foo\""),
        ("ALTER TABLE ONLY ri REPLICA IDENTITY FULL", ""),
        (shown, "f"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_de", ""),
        (shown, "i"),
        ("ALTER INDEX ri_de RENAME TO ri_dex", ""),
        ("ALTER TABLE ri RENAME COLUMN d TO dd", ""),
        (index, "ri_dex"),
        ("ALTER TABLE ri ALTER e DROP NOT NULL", "!42P16 column \"e\" is in index used as replica identity"),
        ("DROP INDEX ri_dex", ""),
        (shown, "i"),
        (index, ""),
        ("BEGIN", ""),
        ("ALTER TABLE ri REPLICA IDENTITY NOTHING", ""),
        (shown, "n"),
        ("ROLLBACK", ""),
        (shown, "i"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_pkey", ""),
        (index, "ri_pkey"),
        ("ALTER TABLE ri REPLICA IDENTITY DEFAULT", ""),
        (shown, "d"),
        (index, ""),
    ])
    .await;
}

/// Breaks when the stream does not name an old row as the table's replica
/// identity says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stream_names_an_old_row_by_the_replica_identity() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ri (a int primary key, b int not null unique, c text)",
        "INSERT INTO ri VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
        "SELECT pg_create_logical_replication_slot('gap_ri', 'test_decoding', true)",
    ] {
        assert!(!one(&db, &mut s, sql).await.starts_with('!'), "{sql}");
    }
    let steps = [
        ("DEFAULT", "DELETE FROM ri WHERE a = 1", "DELETE: a[integer]:1"),
        (
            "FULL",
            "UPDATE ri SET c = 'w' WHERE a = 2",
            "UPDATE: old-key: a[integer]:2 b[integer]:20 c[text]:'y' new-tuple: a[integer]:2 b[integer]:20 c[text]:'w'",
        ),
        ("FULL", "DELETE FROM ri WHERE a = 2", "DELETE: a[integer]:2 b[integer]:20 c[text]:'w'"),
        ("USING INDEX ri_b_key", "DELETE FROM ri WHERE a = 3", "DELETE: b[integer]:30"),
    ];
    for (identity, change, told) in steps {
        assert_eq!(one(&db, &mut s, &format!("ALTER TABLE ri REPLICA IDENTITY {identity}")).await, "", "{identity}");
        assert_eq!(one(&db, &mut s, change).await, "", "{change}");
        let changes = one(&db, &mut s, "SELECT data FROM pg_logical_slot_get_changes('gap_ri', NULL, NULL)").await;
        let lines: Vec<&str> = changes.split(" / ").filter_map(|l| l.strip_prefix("table public.ri: ")).collect();
        assert_eq!(lines, [told], "{identity}: {change}");
    }
    one(&db, &mut s, "SELECT pg_drop_replication_slot('gap_ri')").await;
}

/// Breaks when an error about a temporary table's row does not name the table
/// and its schema, at the statement and at the `COMMIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_names_the_temporary_table_it_is_about() {
    let db = db().await;
    let mut s = session(&db);
    let ok = one(&db, &mut s, "CREATE TEMP TABLE tq (a int primary key, b int check (b > 0), c int unique deferrable initially deferred)").await;
    assert_eq!(ok, "");
    assert_eq!(one(&db, &mut s, "INSERT INTO tq VALUES (1, 1, 1)").await, "");
    for (begin, sql, constraint) in [
        ("", "INSERT INTO tq VALUES (1, 1, 2)", "tq_pkey"),
        ("", "INSERT INTO tq VALUES (2, -1, 2)", "tq_b_check"),
        ("INSERT INTO tq VALUES (2, 1, 1)", "COMMIT", "tq_c_key"),
    ] {
        if !begin.is_empty() {
            assert_eq!(one(&db, &mut s, "BEGIN").await, "");
            assert_eq!(one(&db, &mut s, begin).await, "");
        }
        let error = q(&db, &mut s, sql).await.expect_err(sql);
        let field = |k: char| error.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("").to_string();
        assert_eq!((field('s'), field('t'), field('n')), ("pg_temp_3".to_string(), "tq".to_string(), constraint.to_string()), "{sql}");
    }
}

/// Breaks when a text a collation compares by its key is compared with a
/// number, or the refusal names the key's function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collated_text_is_not_compared_with_a_number() {
    let none = "!42883 operator does not exist: text = integer";
    in_order(&[
        ("CREATE TABLE ci (t text COLLATE rdb_ci, n int)", ""),
        ("INSERT INTO ci VALUES ('5', 5), ('A', 1)", ""),
        ("SELECT n FROM ci WHERE t = 5", none),
        ("SELECT n FROM ci WHERE t IN (1, 2)", none),
        ("SELECT n FROM ci WHERE t LIKE 5", "!42883 operator does not exist: text ~~ integer"),
        ("SELECT n FROM ci WHERE t BETWEEN 1 AND 2", "!42883 operator does not exist: text >= integer"),
        ("SELECT ci.n FROM ci JOIN ci c2 ON ci.t = c2.n", none),
        ("SELECT n FROM ci WHERE t IS DISTINCT FROM 5", none),
        ("UPDATE ci SET n = 1 WHERE t = 5", none),
        ("DELETE FROM ci WHERE t = 5 AND true", none),
        ("SELECT n FROM ci WHERE t = '5'", "5"),
        ("SELECT n FROM ci WHERE t = 'a' AND n = 1", "1"),
        ("SELECT n FROM ci WHERE t LIKE 'a%'", "1"),
        ("SELECT n FROM ci WHERE t = n::text", "5"),
        ("SELECT t || 1 FROM ci WHERE n = 1", "A1"),
        ("SELECT count(*) FROM ci WHERE length(t) = 1", "2"),
    ])
    .await;
}

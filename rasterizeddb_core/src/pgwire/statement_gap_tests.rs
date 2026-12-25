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

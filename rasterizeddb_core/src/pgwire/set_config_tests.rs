//! A session's settings as part of its transaction, and `set_config` in a
//! `SELECT` (`pgwire::set_config`), driven as a session runs statements
//! (`execute_recorded`). The expected values are PostgreSQL 18's; where a
//! statement is refused here that PostgreSQL runs, the test says so.

use super::owner_tests::{Session, ok, send, session};
use super::*;
use tokio::io::AsyncReadExt;

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// The column names and the first row (`NULL` for a null) `sql` returns,
/// or its error's body.
async fn answer(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<(Vec<String>, Vec<String>), String> {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
    let (mut names, mut row) = (Vec::new(), None);
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'T' => {
                names.clear();
                let mut at = 2;
                while at < body.len() {
                    let end = at + body[at..].iter().position(|b| *b == 0).unwrap();
                    names.push(String::from_utf8_lossy(&body[at..end]).to_string());
                    // The terminator, then 18 bytes of the column's type.
                    at = end + 19;
                }
            }
            b'D' if row.is_none() => {
                let mut cells = Vec::new();
                let mut at = 2;
                while at < body.len() {
                    let n = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if n < 0 {
                        cells.push("NULL".to_string());
                        continue;
                    }
                    cells.push(String::from_utf8_lossy(&body[at..at + n as usize]).to_string());
                    at += n as usize;
                }
                row = Some(cells);
            }
            b'C' => return Ok((names, row.unwrap_or_default())),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// The first row of `sql`, its cells joined by `|`.
async fn row(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    answer(db, s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).1.join("|")
}

/// `sql` must fail with `code`.
async fn fails(db: &Arc<Database>, s: &mut Session, sql: &str, code: &str) {
    match send(db, s, sql).await {
        Ok(rows) => panic!("{sql}: expected {code}, got {rows} rows"),
        Err(e) => assert!(e.contains(code), "{sql}: expected {code}, got {e}"),
    }
}

/// The settings the server enforces, each with a value to begin with and
/// another, as `SHOW` prints them.
const ENFORCED: &[(&str, &str, &str)] = &[
    ("app.org", "1", "2"),
    ("application_name", "one", "two"),
    ("synchronous_commit", "off", "on"),
    ("default_transaction_isolation", "read committed", "repeatable read"),
    ("default_transaction_read_only", "on", "off"),
    ("idle_in_transaction_session_timeout", "60000", "70000"),
    ("idle_session_timeout", "60000", "70000"),
    ("statement_timeout", "60000", "70000"),
    ("lock_timeout", "60000", "70000"),
    ("partition_trace", "on", "off"),
    ("rdb.shape_change", "error", "rowdescription"),
];

async fn shown(db: &Arc<Database>, s: &mut Session) -> Vec<String> {
    let mut out = Vec::new();
    for (key, _, _) in ENFORCED {
        out.push(format!("{key}={}", row(db, s, &format!("SHOW {key}")).await));
    }
    out.push(format!("memory={:?}", s.state.statement_memory));
    out
}

/// Sets every setting to its first (`first`) or second value.
async fn set_all(db: &Arc<Database>, s: &mut Session, scope: &str, first: bool) {
    for (key, one, two) in ENFORCED {
        ok(db, s, &format!("SET {scope}{key} = '{}'", if first { one } else { two })).await;
    }
    ok(db, s, &format!("SET {scope}statement_memory = '{}'", if first { "64MB" } else { "128MB" })).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_is_read_back_in_the_same_select() {
    let db = db().await;
    let mut s = session(&db);
    let sql = "select set_config('cmp.tenant','t1',false), current_setting('cmp.tenant', true), current_setting('cmp.none', true) is null;";
    assert_eq!(row(&db, &mut s, sql).await, "t1|t1|t");
    assert_eq!(row(&db, &mut s, "SELECT current_setting('cmp.tenant')").await, "t1");
}

// setconfig-0

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_change_is_made_or_fails() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE bob LOGIN PASSWORD 'pw'").await;
    let who = "SELECT current_user, session_user";
    assert_eq!(row(&db, &mut s, "SHOW role").await, "none");

    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(row(&db, &mut s, "SELECT set_config('role', 'bob', true), set_config('app.org', '2', true)").await, "bob|2");
    assert_eq!(row(&db, &mut s, who).await, "bob|rasterized");
    assert_eq!(row(&db, &mut s, "SHOW role").await, "bob");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(row(&db, &mut s, who).await, "rasterized|rasterized");

    for set in ["SET LOCAL ROLE bob", "SET LOCAL role = 'bob'", "SELECT set_config('role', 'bob', true)"] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, set).await;
        assert_eq!(row(&db, &mut s, "SELECT current_user").await, "bob", "{set}");
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(row(&db, &mut s, "SELECT current_user").await, "rasterized", "{set}");
    }
    // A role set in a block goes with its ROLLBACK and stays after COMMIT.
    for (end, role) in [("ROLLBACK", "rasterized"), ("COMMIT", "bob")] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "SET ROLE bob").await;
        ok(&db, &mut s, end).await;
        assert_eq!(row(&db, &mut s, "SELECT current_user").await, role, "{end}");
    }
    ok(&db, &mut s, "SET role = 'none'").await;
    assert_eq!(row(&db, &mut s, "SELECT current_user").await, "rasterized");
    ok(&db, &mut s, "SELECT set_config('role', 'bob', false), 1").await;
    assert_eq!(row(&db, &mut s, "SELECT current_user").await, "bob");
    ok(&db, &mut s, "DISCARD ALL").await;
    assert_eq!(row(&db, &mut s, "SELECT current_user").await, "rasterized");

    // One that cannot be made fails the block: nothing after it runs as
    // the role before.
    ok(&db, &mut s, "BEGIN").await;
    fails(&db, &mut s, "SET LOCAL ROLE nobody_here", "22023").await;
    fails(&db, &mut s, "SELECT 1", "25P02").await;
    ok(&db, &mut s, "ROLLBACK").await;
    fails(&db, &mut s, "SELECT set_config('role', 'nobody_here', false), 1", "22023").await;
}

/// PostgreSQL lets a superuser take another's authorization; here it is
/// refused, where it was acknowledged and not done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_roles_session_authorization_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE bob LOGIN PASSWORD 'pw'").await;
    for sql in [
        "SET SESSION AUTHORIZATION bob",
        "SET LOCAL SESSION AUTHORIZATION 'bob'",
        "SET session_authorization = 'bob'",
        "SELECT set_config('session_authorization', 'bob', false)",
    ] {
        fails(&db, &mut s, sql, "0A000").await;
    }
    ok(&db, &mut s, "SET ROLE bob").await;
    ok(&db, &mut s, "SET SESSION AUTHORIZATION DEFAULT").await;
    assert_eq!(row(&db, &mut s, "SELECT current_user").await, "rasterized");
    s.state.principal = Principal { name: "bob".to_string(), superuser: false, authenticated: true };
    fails(&db, &mut s, "SET SESSION AUTHORIZATION rasterized", "42501").await;
}

/// A quoted name is the parameter's: acknowledged unread, the old value (or
/// the old role) stayed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_parameter_name_is_set() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE bob LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "SET app.org = '1'").await;
    ok(&db, &mut s, "SET \"app.org\" = '2'").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "2");
    ok(&db, &mut s, "SET app.\"org\" TO '3'").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "3");
    fails(&db, &mut s, "SET app.org", "42601").await;
    ok(&db, &mut s, "SET \"role\" = 'bob'").await;
    assert_eq!(row(&db, &mut s, "SELECT current_user").await, "bob");
}

/// A comment beside a call hides none of the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comment_after_a_call_hides_nothing() {
    let db = db().await;
    let mut s = session(&db);
    let sql = "SELECT set_config('app.org','2',false) -- the tenant\n, current_setting('app.org') AS org -- and again";
    let (names, cells) = answer(&db, &mut s, sql).await.unwrap();
    assert_eq!((names.join("|").as_str(), cells.join("|").as_str()), ("set_config|org", "2|2"));
}

/// MySQL's and SQL Server's session variables outlive a ROLLBACK, and their
/// front ends go on taking them for set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_front_ends_setting_outlives_a_rollback() {
    let db = db().await;
    let mut s = session(&db);
    crate::core::rql::assignment::IMPLICIT_ASSIGNMENT
        .scope(true, async {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, "SET lock_timeout = 5000").await;
            ok(&db, &mut s, "SAVEPOINT a").await;
            ok(&db, &mut s, "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ").await;
            ok(&db, &mut s, "ROLLBACK TO SAVEPOINT a").await;
            assert_eq!(row(&db, &mut s, "SHOW default_transaction_isolation").await, "repeatable read");
            ok(&db, &mut s, "ROLLBACK").await;
        })
        .await;
    assert_eq!(row(&db, &mut s, "SHOW lock_timeout").await, "5s");
    assert_eq!(row(&db, &mut s, "SHOW default_transaction_isolation").await, "repeatable read");
}

// setconfig-1

/// PostgreSQL evaluates these by its own rules (and sets nothing for most of
/// them); here they are refused, with nothing set either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_may_not_be_evaluated_sets_nothing() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET app.org = '1'").await;
    for sql in [
        "SELECT CASE WHEN current_setting('app.org', true) = '1' THEN 'keep' ELSE set_config('app.org', '2', false) END",
        "SELECT coalesce(current_setting('app.org', true), set_config('app.org','2',false))",
        "SELECT set_config('app.org','2',false) LIMIT 0",
    ] {
        fails(&db, &mut s, sql, "0A000").await;
        assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1", "{sql}");
    }
    // PostgreSQL's answer: no row, and nothing set.
    assert_eq!(ok(&db, &mut s, "SELECT set_config('app.org','2',false) WHERE false").await, 0);
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
    assert_eq!(ok(&db, &mut s, "SELECT set_config('app.org','2',false) WHERE 1 = 1").await, 1);
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "2");
}

// setconfig-2

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_select_list_is_evaluated_left_to_right() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET app.org = '1'").await;
    let sql = "SELECT current_setting('app.org', true) AS old, set_config('app.org', '2', false)";
    let (names, cells) = answer(&db, &mut s, sql).await.unwrap();
    assert_eq!((names.join("|").as_str(), cells.join("|").as_str()), ("old|set_config", "1|2"));
    let sql = "SELECT set_config('a.b','1',false), current_setting('a.b'), set_config('a.b','2',false)";
    assert_eq!(row(&db, &mut s, sql).await, "1|1|2");
}

// setconfig-3

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_value_outside_a_block_lasts_for_its_statement() {
    let db = db().await;
    let mut s = session(&db);
    assert_eq!(row(&db, &mut s, "SELECT set_config('app.org', '5', true), current_setting('app.org', true)").await, "5|5");
    assert_eq!(row(&db, &mut s, "SELECT current_setting('app.org', true)").await, "");
    ok(&db, &mut s, "SET app.org = '1'").await;
    assert_eq!(row(&db, &mut s, "SELECT set_config('app.org', '5', true), current_setting('app.org', true)").await, "5|5");
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
    ok(&db, &mut s, "SET LOCAL app.org = '6'").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
}

// setconfig-4

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_statement_sets_nothing() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET app.org = '1'").await;
    fails(&db, &mut s, "SELECT set_config('app.org', '2', false), 1/0", "22012").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
    fails(&db, &mut s, "SELECT set_config('app.org','2',false), set_config(NULL,'x',false)", "22004").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
}

// setconfig-5 and setconfig-6

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_setting_goes_back_with_a_rollback() {
    let db = db().await;
    let mut s = session(&db);
    set_all(&db, &mut s, "", true).await;
    let one = shown(&db, &mut s).await;

    ok(&db, &mut s, "BEGIN").await;
    set_all(&db, &mut s, "", false).await;
    let two = shown(&db, &mut s).await;
    for (a, b) in one.iter().zip(&two) {
        assert_ne!(a, b, "the test changes nothing");
    }
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(shown(&db, &mut s).await, one, "ROLLBACK");

    // A failed block's COMMIT is a ROLLBACK.
    ok(&db, &mut s, "BEGIN").await;
    set_all(&db, &mut s, "", false).await;
    fails(&db, &mut s, "SELECT 1/0", "22012").await;
    let _ = send(&db, &mut s, "COMMIT").await;
    assert!(s.state.transaction.is_none());
    assert_eq!(shown(&db, &mut s).await, one, "COMMIT of a failed block");

    ok(&db, &mut s, "BEGIN").await;
    set_all(&db, &mut s, "LOCAL ", false).await;
    assert_eq!(shown(&db, &mut s).await, two, "SET LOCAL");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(shown(&db, &mut s).await, one, "SET LOCAL after COMMIT");

    ok(&db, &mut s, "BEGIN").await;
    set_all(&db, &mut s, "", false).await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(shown(&db, &mut s).await, two, "COMMIT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_setting_goes_back_to_its_savepoint() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET app.org = '0'").await;
    let begun = shown(&db, &mut s).await;
    for scope in ["", "LOCAL "] {
        ok(&db, &mut s, "BEGIN").await;
        // Before anything was set, and after.
        ok(&db, &mut s, "SAVEPOINT a").await;
        set_all(&db, &mut s, scope, true).await;
        let one = shown(&db, &mut s).await;
        ok(&db, &mut s, "SAVEPOINT b").await;
        set_all(&db, &mut s, scope, false).await;
        ok(&db, &mut s, "ROLLBACK TO SAVEPOINT b").await;
        assert_eq!(shown(&db, &mut s).await, one, "{scope}b");
        // The savepoint is still there, at the same values.
        set_all(&db, &mut s, scope, false).await;
        ok(&db, &mut s, "ROLLBACK TO SAVEPOINT b").await;
        assert_eq!(shown(&db, &mut s).await, one, "{scope}b again");
        ok(&db, &mut s, "ROLLBACK TO SAVEPOINT a").await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(shown(&db, &mut s).await, begun, "{scope}a");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_value_and_a_local_one_in_one_block() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET app.org = '1'").await;
    // The commit keeps the plain SET, not the LOCAL one after it.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SET app.org = '2'").await;
    ok(&db, &mut s, "SET LOCAL app.org = '3'").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "3");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "2");
    // The review's case: a local value of before the savepoint.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SELECT set_config('app.org','1',true)").await;
    ok(&db, &mut s, "SAVEPOINT s").await;
    ok(&db, &mut s, "SELECT set_config('app.org','5',true), 1").await;
    ok(&db, &mut s, "ROLLBACK TO s").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "2");
}

// setconfig-7

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_may_be_an_argument() {
    let db = db().await;
    let mut s = session(&db);
    assert_eq!(row(&db, &mut s, "SELECT concat('x', set_config('a.b', '1', false), 'y')").await, "x1y");
    assert_eq!(row(&db, &mut s, "SHOW a.b").await, "1");
}

// setconfig-8

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_argument_may_read_a_table() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE users (id INT PRIMARY KEY, org INT)").await;
    ok(&db, &mut s, "INSERT INTO users (id, org) VALUES (1, 7), (2, 8)").await;
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(row(&db, &mut s, "SELECT set_config('app.org', (SELECT org::text FROM users WHERE id = 2), true)").await, "8");
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "8");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "");
}

// setconfig-9

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_block_answers_25p02() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET app.org = '1'").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SAVEPOINT s").await;
    fails(&db, &mut s, "SELECT 1/0", "22012").await;
    fails(&db, &mut s, "SELECT set_config('app.org', '2', true), 1", "25P02").await;
    fails(&db, &mut s, "SELECT set_config('app.org', '2', true)", "25P02").await;
    ok(&db, &mut s, "ROLLBACK TO s").await;
    assert_eq!(row(&db, &mut s, "SHOW app.org").await, "1");
    ok(&db, &mut s, "ROLLBACK").await;
}

// setconfig-10

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_native_protocol_answers_set_config() {
    let db = db().await;
    let native = NativeSession::new(db.clone(), "rasterized", true, true, false);
    for sql in ["SELECT set_config('app.org', '1', false), 1", "select SET_CONFIG('app.org', '1', true), current_setting('app.org')"] {
        assert!(native.needs_session_path(sql).await, "{sql}");
        let answer = native.run_alone(sql).await;
        // 3 begins an error.
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
    }
    // The connection's next statement finds the role, as over pgwire.
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE bob LOGIN PASSWORD 'pw'").await;
    let answer = native.run_alone("SELECT set_config('role', 'bob', false)").await;
    assert_ne!(answer.first(), Some(&3), "{}", String::from_utf8_lossy(&answer));
    let answer = native.run_alone("SELECT current_user").await;
    assert!(String::from_utf8_lossy(&answer).contains("bob"), "{}", String::from_utf8_lossy(&answer));
    // A connection many callers share keeps nothing, and says so.
    let shared = NativeSession::new(db.clone(), "rasterized", true, true, true);
    let answer = shared.run_alone("SELECT set_config('role', 'bob', false)").await;
    assert_eq!(answer.first(), Some(&3));
    assert!(String::from_utf8_lossy(&answer).contains("0A000"));
    // One made for the statement alone is no loss: refused when the empty
    // value it leaves behind counted as a setting.
    let answer = shared.run_alone("SELECT set_config('app.org', '7', true), current_setting('app.org')").await;
    assert_ne!(answer.first(), Some(&3), "{}", String::from_utf8_lossy(&answer));
}

// setconfig-11

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_column_is_named_set_config() {
    let db = db().await;
    let mut s = session(&db);
    for (sql, value) in [
        ("SELECT set_config('a.b','1',false)", "1"),
        ("SELECT DISTINCT set_config('a.b','1',false)", "1"),
        ("SELECT set_config('a.b','1',false) WHERE true", "1"),
        ("SELECT set_config('a.b','5',false)::int", "5"),
    ] {
        let (names, cells) = answer(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!((names, cells), (vec!["set_config".to_string()], vec![value.to_string()]), "{sql}");
    }
}

// setconfig-12

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_reports_a_column_that_is_not_there() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE q1 (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "INSERT INTO q1 (id, n) VALUES (1, 1), (2, 2), (3, 3)").await;
    for sql in [
        "SELECT count(*) FROM (SELECT v.nosuch FROM q1 JOIN unnest(array[1,2]) AS v(id) ON v.id = q1.id) x",
        "SELECT count(*) FROM (SELECT nosuch FROM q1) x",
    ] {
        fails(&db, &mut s, sql, "42703").await;
    }
    let sql = "SELECT count(*) FROM (SELECT v.id FROM q1 JOIN unnest(array[1,2]) AS v(id) ON v.id = q1.id) x";
    assert_eq!(row(&db, &mut s, sql).await, "2");
    assert_eq!(row(&db, &mut s, "SELECT count(*) FROM (SELECT id, n FROM q1 WHERE n > 1 ORDER BY n) x").await, "2");
}

/// No way of writing `statement_timeout` lifts what the database's tenant is
/// given; a shorter one holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_setting_lifts_a_tenants_statement_timeout() {
    let db = db().await;
    let mut s = session(&db);
    s.state.tenant_timeout_ms = Some(60_000);
    for sql in [
        "SET statement_timeout = 0",
        "SET statement_timeout = '1h'",
        "SET statement_timeout TO DEFAULT",
        "RESET statement_timeout",
        "SELECT set_config('statement_timeout', '0', false)",
        "RESET ALL",
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(s.state.statement_limit_ms(), Some(60_000), "{sql}");
        assert_eq!(row(&db, &mut s, "SHOW statement_timeout").await, "1min", "{sql}");
    }
    ok(&db, &mut s, "SET statement_timeout = 500").await;
    assert_eq!(s.state.statement_limit_ms(), Some(500));
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SET LOCAL statement_timeout = 0").await;
    assert_eq!(s.state.statement_limit_ms(), Some(60_000));
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(s.state.statement_limit_ms(), Some(500));

    ok(&db, &mut s, "SET statement_timeout = 0").await;
    s.state.tenant_timeout_ms = Some(100);
    fails(&db, &mut s, "SELECT pg_sleep(5)", "57014").await;
}

/// `DateStyle`, `client_encoding` and `work_mem` do nothing here, and a value
/// that is none is refused as PostgreSQL refuses it, however it is set. It
/// was acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_that_is_none_is_refused_for_a_setting_that_does_nothing() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "SET DateStyle = 'ISO, MDY'",
        "SET datestyle TO iso, dmy",
        "SET client_encoding TO 'UTF8'",
        "SET client_encoding = 'utf-8'",
        "SET NAMES 'utf8'",
        "SET work_mem = '64MB'",
        "SELECT set_config('datestyle', 'ISO', false)",
        "RESET client_encoding",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "SET DateStyle = 'bogus'",
        "SET client_encoding TO 'bogus'",
        "SET NAMES 'bogus'",
        "SET work_mem = 'lots'",
        "SET SESSION work_mem = 1",
        // Outside a block, where it sets nothing.
        "SET LOCAL work_mem = 'lots'",
        "SELECT set_config('work_mem', 'lots', false)",
        "SELECT set_config('datestyle', 'bogus', true)",
    ] {
        fails(&db, &mut s, sql, "22023").await;
    }
    assert_eq!(row(&db, &mut s, "SHOW work_mem").await, "64MB");
    ok(&db, &mut s, "BEGIN").await;
    fails(&db, &mut s, "SET LOCAL client_encoding = 'bogus'", "22023").await;
    fails(&db, &mut s, "SELECT 1", "25P02").await;
    ok(&db, &mut s, "ROLLBACK").await;
}

/// `EXPLAIN EXECUTE` shows the plan of the prepared statement with its
/// arguments, and with `ANALYZE` runs it. It said `Utility statement:
/// execute`, and ran nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explained_execute_is_the_prepared_statements() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ex1 (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "PREPARE q(int) AS SELECT n FROM ex1 WHERE id = $1").await;
    ok(&db, &mut s, "PREPARE i(int, int) AS INSERT INTO ex1 VALUES ($1, $2)").await;
    assert_eq!(row(&db, &mut s, "EXPLAIN EXECUTE q(1)").await, "Scan on ex1");
    assert_eq!(row(&db, &mut s, "EXPLAIN EXECUTE i(1, 2)").await, "Insert on ex1");
    assert_eq!(row(&db, &mut s, "SELECT count(*) FROM ex1").await, "0");
    assert_eq!(row(&db, &mut s, "EXPLAIN (ANALYZE) EXECUTE i(1, 2);").await, "Insert on ex1");
    assert_eq!(row(&db, &mut s, "EXECUTE q(1)").await, "2");
    let json = row(&db, &mut s, "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE q(1)").await;
    assert!(json.contains("\"Actual Rows\": 1"), "{json}");
    fails(&db, &mut s, "EXPLAIN EXECUTE nosuch", "26000").await;
    fails(&db, &mut s, "EXPLAIN EXECUTE q", "42601").await;
    // Only a query or a write is prepared, so none runs itself.
    for body in ["EXECUTE own", "EXPLAIN EXECUTE own", "/* a */ EXECUTE own", "COPY (EXECUTE own) TO STDOUT"] {
        fails(&db, &mut s, &format!("PREPARE own AS {body}"), "42601").await;
        fails(&db, &mut s, "EXECUTE own", "26000").await;
        fails(&db, &mut s, "EXPLAIN EXECUTE own", "26000").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_function_whose_name_is_part_of_another_is_not_called() {
    let db = db().await;
    let mut s = session(&db);
    // `nt` is in `current_setting`; the second statement is asyncpg's.
    ok(&db, &mut s, "CREATE FUNCTION nt(a int) RETURNS int LANGUAGE sql AS 'SELECT a'").await;
    ok(&db, &mut s, "SET application_name = 'one'").await;
    assert_eq!(
        row(&db, &mut s, "SELECT current_setting('application_name') AS cur, set_config('application_name', 'two', false) AS new").await,
        "one|two"
    );
    assert_eq!(row(&db, &mut s, "SELECT current_setting('jit') AS cur, set_config('jit', 'off', false) AS new").await, "off|off");
    assert_eq!(row(&db, &mut s, "SELECT 'nt(1)' AS cur, set_config('jit', 'off', false) AS new").await, "nt(1)|off");
}

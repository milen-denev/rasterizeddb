//! A quoted table name holding a space or a parenthesis. The CREATE TABLE
//! lexer cut it at the first space: `"x, y"` was created as `x,` (and
//! `"a b"` as `a`), so GRANT on it said it did not exist, INSERT said "Table
//! not found", and a SELECT answered from `x,` (2026-12-06). The other
//! statements read names the same way, so such a name is refused at CREATE
//! (0A000) until they all take it; a comma alone is fine.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_name_with_a_space_or_parenthesis_is_refused_not_cut() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE app LOGIN").await;
    for name in ["x, y", "a b", "p(q", "IF NOT EXISTS \"m n"] {
        let sql = if name.starts_with("IF") {
            format!("CREATE TABLE {name}\" (id INT)")
        } else {
            format!("CREATE TABLE \"{name}\" (id INT)")
        };
        let err = send(&db, &mut s, &sql).await.expect_err(&sql);
        assert!(err.contains("0A000") && err.contains("space or a parenthesis"), "{sql}: {err}");
    }
    let made = pg_rows(&db, &mut s, "SELECT relname FROM pg_class WHERE relname IN ('x,', 'a', 'p', 'm')").await;
    assert!(made.is_empty(), "a cut-off name was created: {made:?}");

    for name in ["a,b", "Mixed.Case"] {
        let quoted = format!("\"{name}\"");
        ok(&db, &mut s, &format!("CREATE TABLE {quoted} (id INT, note TEXT)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {quoted} (id, note) VALUES (1, 'one'), (2, 'two')")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON {quoted} TO app")).await;
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT id FROM {quoted}")).await.len(), 2, "{name}");
    }
}

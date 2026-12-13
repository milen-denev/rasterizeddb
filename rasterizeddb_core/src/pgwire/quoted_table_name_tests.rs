//! A quoted table name holding a space or a parenthesis. The CREATE TABLE
//! lexer cut it at the first space: `"x, y"` was created as `x,` (and
//! `"a b"` as `a`), so GRANT on it said it did not exist, INSERT said "Table
//! not found", and a SELECT answered from `x,` (2026-12-06). It was refused
//! at CREATE (0A000) until every statement read such a name whole; since
//! 1.2.7 a name with a space is stored with `_0x20_` where the space is and
//! is a table like any other. A parenthesis is still refused, never cut.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_name_with_a_space_is_whole_and_a_parenthesis_is_refused_not_cut() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE app LOGIN").await;
    for name in ["p(q", "IF NOT EXISTS \"m(n"] {
        let sql = if name.starts_with("IF") {
            format!("CREATE TABLE {name}\" (id INT)")
        } else {
            format!("CREATE TABLE \"{name}\" (id INT)")
        };
        let err = send(&db, &mut s, &sql).await.expect_err(&sql);
        assert!(err.contains("0A000"), "{sql}: {err}");
    }
    let made = pg_rows(&db, &mut s, "SELECT relname FROM pg_class WHERE relname IN ('x,', 'a', 'p', 'm')").await;
    assert!(made.is_empty(), "a cut-off name was created: {made:?}");

    for name in ["x, y", "a b", "a,b", "Mixed.Case"] {
        let quoted = format!("\"{name}\"");
        ok(&db, &mut s, &format!("CREATE TABLE {quoted} (id INT, note TEXT)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {quoted} (id, note) VALUES (1, 'one'), (2, 'two')")).await;
        ok(&db, &mut s, &format!("GRANT SELECT ON {quoted} TO app")).await;
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT id FROM {quoted}")).await.len(), 2, "{name}");
    }
    let made = pg_rows(&db, &mut s, "SELECT relname FROM pg_class WHERE relname IN ('x,', 'a', 'x, y', 'a b') ORDER BY relname").await;
    assert_eq!(made.len(), 2, "the spaced names are listed whole, and nothing cut off: {made:?}");
}

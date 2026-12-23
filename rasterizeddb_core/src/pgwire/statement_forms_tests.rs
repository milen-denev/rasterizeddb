//! Forms of statements PostgreSQL takes and this server refused or read
//! another way. Every expected answer is PostgreSQL 18's.

use super::feature_round_tests::{Rows, db, ok, q};
use super::owner_tests::{Session, session};
use super::*;

/// The rows as text, `|` between columns and `;` between rows; an error as
/// its code and message.
pub(super) async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Ok(rows) => text_of(&rows),
        Err(e) => {
            let field = |tag: char| e.split('\0').find_map(|f| f.strip_prefix(tag)).unwrap_or("").to_string();
            format!("{} {}", field('C'), field('M'))
        }
    }
}

pub(super) fn text_of(rows: &Rows) -> String {
    let row = |r: &Vec<Option<String>>| r.iter().map(|v| v.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|");
    rows.iter().map(row).collect::<Vec<_>>().join(";")
}

/// How a table is stored, for tests that run over each kind.
#[cfg(feature = "columnar")]
const STORED: &[&str] = &["", " USING columnar"];
#[cfg(not(feature = "columnar"))]
const STORED: &[&str] = &[""];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_using_needs_no_where() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id int PRIMARY KEY, w text)").await;
    ok(&db, &mut s, "CREATE TABLE none_t (id int PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1, 'x')").await;
    for stored in STORED {
        ok(&db, &mut s, &format!("CREATE TABLE goes (id int PRIMARY KEY, v int){stored}")).await;
        for (sql, answer, left) in [
            ("DELETE FROM goes USING none_t", "", "2"),
            ("DELETE FROM goes g USING src, none_t", "", "2"),
            ("DELETE FROM goes USING src", "", "0"),
            ("DELETE FROM goes g USING src s, src r", "", "0"),
            ("DELETE FROM goes g USING (SELECT id FROM src WHERE id = 9) q", "", "2"),
            ("WITH d AS (DELETE FROM goes USING src RETURNING goes.v) SELECT sum(v) FROM d", "30", "0"),
            ("DELETE FROM goes USING src RETURNING goes.v / 10 * 0 AS n, src.w", "0|x;0|x", "0"),
        ] {
            ok(&db, &mut s, "DELETE FROM goes").await;
            ok(&db, &mut s, "INSERT INTO goes VALUES (1, 10), (2, 20)").await;
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
            assert_eq!(said(&db, &mut s, "SELECT count(*) FROM goes").await, left, "{sql}{stored}");
        }
        ok(&db, &mut s, "DROP TABLE goes").await;
    }
    assert!(said(&db, &mut s, "DELETE FROM src USING nosuch").await.starts_with("42P01 "));
}

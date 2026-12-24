//! Names of catalogue types in a function's body and a table's columns,
//! temporary views, aggregates of an outer query, row locks over joins, and
//! what a value or a condition may be. Every answer is PostgreSQL 18's.

use rclite::Arc;

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

const SETUP: &[&str] = &[
    "CREATE TABLE rt (id INT PRIMARY KEY, g INT, v INT)",
    "INSERT INTO rt VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 2, 40), (5, 3, 50)",
    "CREATE TABLE ru (id INT PRIMARY KEY, rid INT, w INT)",
    "INSERT INTO ru VALUES (1, 1, 5), (2, 1, 25), (3, 3, 30), (4, 9, 99)",
];

/// The storages a table may have, as what follows its columns.
fn storages() -> Vec<&'static str> {
    let mut all = vec!["", " PARTITION BY HASH (id) PARTITIONS 4"];
    if cfg!(feature = "columnar") {
        all.extend([" USING columnar", " USING column_only"]);
    }
    all
}

/// The tables the tests read, with `storage` after their columns.
async fn with_tables(storage: &str) -> (Arc<Database>, Session) {
    let db = db().await;
    let mut s = session(&db);
    for sql in SETUP {
        match sql.starts_with("CREATE TABLE") {
            true => ok(&db, &mut s, &format!("{sql}{storage}")).await,
            false => ok(&db, &mut s, sql).await,
        };
    }
    (db, s)
}

/// The rows of `sql`, each as its cells with commas between.
async fn cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    let shown = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(",");
    ok(db, s, sql).await.iter().map(shown).collect()
}

/// The code and the message `sql` fails with.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> (String, String) {
    match q(db, s, sql).await {
        Err(e) => {
            let field = |of: char| e.split('\0').find_map(|f| f.strip_prefix(of)).unwrap_or("").to_string();
            (field('C'), field('M'))
        }
        Ok(rows) => panic!("{sql}: answered {rows:?}"),
    }
}

async fn all_answer(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &[&str])]) {
    for (sql, rows) in cases {
        assert_eq!(cells(db, s, sql).await, *rows, "{sql}");
    }
}

async fn all_refused(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &str, &str)]) {
    for (sql, code, message) in cases {
        let (c, m) = refused(db, s, sql).await;
        assert_eq!((c.as_str(), m.as_str()), (*code, *message), "{sql}");
    }
}

/// A join with a `LIMIT` locks the rows it gives and no others, and passes on
/// to the next row where one is held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limited_join_locks_what_it_gives() {
    for storage in ["", " PARTITION BY HASH (id) PARTITIONS 4"] {
        let (db, mut s) = with_tables(storage).await;
        let mut other = session(&db);
        for sql in [
            "SELECT rt.id FROM rt JOIN ru ON ru.rid = rt.id ORDER BY ru.id LIMIT 1 FOR UPDATE",
            "SELECT rt.id FROM (rt JOIN ru ON ru.rid = rt.id) ORDER BY ru.id FETCH FIRST 1 ROW ONLY FOR UPDATE",
            "SELECT q.id FROM (SELECT rt.id FROM rt JOIN ru ON ru.rid = rt.id ORDER BY ru.id LIMIT 1 FOR UPDATE) q",
        ] {
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(cells(&db, &mut s, sql).await, ["1"], "{sql}{storage}");
            let (code, _) = refused(&db, &mut other, "SELECT id FROM rt WHERE id = 1 FOR UPDATE NOWAIT").await;
            assert_eq!(code, "55P03", "{sql}{storage}");
            assert_eq!(cells(&db, &mut other, "SELECT id FROM rt WHERE id = 3 FOR UPDATE NOWAIT").await, ["3"], "{sql}{storage}");
            assert_eq!(cells(&db, &mut other, "SELECT id FROM ru WHERE id > 1 ORDER BY id FOR UPDATE NOWAIT").await, ["2", "3", "4"], "{sql}{storage}");
            let next = "SELECT rt.id FROM rt JOIN ru ON ru.rid = rt.id ORDER BY ru.id LIMIT 1 FOR UPDATE SKIP LOCKED";
            assert_eq!(cells(&db, &mut other, next).await, ["3"], "{sql}{storage}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
}

/// Each clause is of the relations it names, and the stronger is taken of one
/// that two name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_clause_locks_its_own_relations() {
    let (db, mut s) = with_tables("").await;
    ok(&db, &mut s, "CREATE VIEW vt AS SELECT id, v FROM rt").await;
    ok(&db, &mut s, "CREATE TABLE nk (a INT, b INT)").await;
    ok(&db, &mut s, "INSERT INTO nk VALUES (1, 0), (2, 0)").await;
    let mut other = session(&db);
    let share_t = "SELECT id FROM rt WHERE id = 1 FOR SHARE NOWAIT";
    let share_u = "SELECT id FROM ru WHERE id = 1 FOR SHARE NOWAIT";
    for (sql, rows) in [
        ("SELECT id FROM rt WHERE id = 1 FOR SHARE FOR UPDATE OF rt", &["1"] as &[&str]),
        ("SELECT id FROM rt WHERE id = 1 FOR SHARE OF rt FOR UPDATE OF rt NOWAIT", &["1"]),
        ("SELECT id FROM rt WHERE id = 1 FOR SHARE FOR UPDATE SKIP LOCKED", &["1"]),
        ("SELECT vt.id FROM vt JOIN ru ON ru.rid = vt.id WHERE ru.id = 1 FOR SHARE FOR UPDATE OF vt", &["1"]),
        ("SELECT rt.id FROM rt JOIN ru ON ru.rid = rt.id WHERE ru.id = 1 FOR UPDATE OF rt FOR SHARE OF ru SKIP LOCKED", &["1"]),
        ("SELECT rt.id FROM (rt JOIN ru ON ru.rid = rt.id) WHERE ru.id = 1 FOR UPDATE OF rt FOR SHARE OF ru", &["1"]),
        ("SELECT rt.id FROM rt JOIN nk ON nk.a = rt.id WHERE rt.id = 1 FOR SHARE FOR UPDATE OF rt", &["1"]),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(cells(&db, &mut s, sql).await, *rows, "{sql}");
        assert_eq!(refused(&db, &mut other, share_t).await.0, "55P03", "{sql}");
        assert_eq!(cells(&db, &mut other, share_u).await, ["1"], "{sql}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(cells(&db, &mut other, share_t).await, ["1"], "{sql}");
    }
}

/// What a locking clause is not over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clause_over_rows_of_no_table_is_refused() {
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        const JOIN: &str = "FROM rt JOIN ru ON ru.rid = rt.id";
        for (sql, what) in [
            (format!("SELECT DISTINCT rt.id {JOIN} FOR UPDATE OF rt"), "FOR UPDATE is not allowed with DISTINCT clause"),
            (format!("SELECT max(rt.id) {JOIN} FOR SHARE"), "FOR SHARE is not allowed with aggregate functions"),
            (format!("SELECT rt.id {JOIN} GROUP BY rt.id FOR KEY SHARE"), "FOR KEY SHARE is not allowed with GROUP BY clause"),
            (format!("SELECT 1 {JOIN} HAVING true FOR UPDATE"), "FOR UPDATE is not allowed with HAVING clause"),
            (format!("SELECT rank() OVER (ORDER BY rt.id) {JOIN} FOR UPDATE OF ru"), "FOR UPDATE is not allowed with window functions"),
            (
                format!("SELECT generate_series(1, 2) {JOIN} FOR UPDATE"),
                "FOR UPDATE is not allowed with set-returning functions in the target list",
            ),
            ("SELECT id FROM rt UNION SELECT id FROM ru FOR UPDATE".into(), "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT"),
            ("SELECT id FROM rt WHERE id IN (SELECT max(rid) FROM ru FOR UPDATE)".into(), "FOR UPDATE is not allowed with aggregate functions"),
            ("CREATE VIEW lv AS SELECT DISTINCT id FROM rt FOR UPDATE".into(), "FOR UPDATE is not allowed with DISTINCT clause"),
            ("VALUES (1) FOR UPDATE".into(), "FOR UPDATE cannot be applied to VALUES"),
        ] {
            assert_eq!(refused(&db, &mut s, &sql).await, ("0A000".to_string(), what.to_string()), "{sql}{storage}");
        }
        let empty = "FOR UPDATE cannot be applied to the nullable side of an outer join";
        for sql in [
            "SELECT rt.id FROM rt LEFT JOIN ru ON ru.rid = rt.id FOR UPDATE",
            "SELECT rt.id FROM rt LEFT JOIN ru ON ru.rid = rt.id WHERE ru.id IS NULL FOR UPDATE OF ru",
            "SELECT rt.id FROM rt RIGHT JOIN ru ON ru.rid = rt.id FOR UPDATE OF rt",
            "SELECT rt.id FROM rt FULL JOIN ru ON ru.rid = rt.id FOR UPDATE OF ru",
            "SELECT rt.id FROM rt LEFT JOIN (SELECT rid FROM ru) d ON d.rid = rt.id FOR UPDATE OF d",
        ] {
            assert_eq!(refused(&db, &mut s, sql).await, ("0A000".to_string(), empty.to_string()), "{sql}{storage}");
        }
    }
}

/// What is let through beside those: a condition that leaves no empty row, a
/// subquery's own aggregate, and a clause with nothing to lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clause_over_a_tables_rows_is_taken() {
    let (db, mut s) = with_tables("").await;
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT rt.id, ru.id FROM rt LEFT JOIN ru ON ru.rid = rt.id ORDER BY 1, 2 FOR UPDATE OF rt", &["1,1", "1,2", "2,NULL", "3,3", "4,NULL", "5,NULL"]),
            ("SELECT rt.id, ru.id FROM rt LEFT JOIN ru ON ru.rid = rt.id WHERE ru.w > 5 ORDER BY 1, 2 FOR UPDATE", &["1,2", "3,3"]),
            ("SELECT ru.id FROM rt RIGHT JOIN ru ON ru.rid = rt.id ORDER BY 1 FOR UPDATE OF ru", &["1", "2", "3", "4"]),
            ("SELECT id, (SELECT max(w) FROM ru) FROM rt WHERE id < 3 ORDER BY id FOR UPDATE", &["1,99", "2,99"]),
            ("SELECT count(*) FROM (SELECT id FROM rt FOR UPDATE) q", &["5"]),
            ("SELECT x.id, y.id FROM (rt x JOIN ru ON ru.rid = x.id) LEFT JOIN rt y ON y.id = ru.w ORDER BY 1, 2 FOR UPDATE OF x", &["1,5", "1,NULL", "3,NULL"]),
            ("SELECT * FROM (VALUES (1), (2)) v(a) FOR UPDATE OF v", &["1", "2"]),
            ("SELECT 1 FOR UPDATE", &["1"]),
        ],
    )
    .await;
}

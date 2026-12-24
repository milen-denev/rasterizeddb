//! Answers that were wrong, and rows a rule was read wrongly for. Every
//! expected answer is PostgreSQL 18's.

use super::feature_round_tests::{db, ok};
use super::owner_tests::session;
use super::statement_forms_tests::said;
use super::*;

/// How a table that takes every statement is stored.
#[cfg(feature = "columnar")]
const STORED: &[&str] = &["", " USING columnar"];
#[cfg(not(feature = "columnar"))]
const STORED: &[&str] = &[""];

#[cfg(feature = "columnar")]
const READ_FROM: &[&str] = &["", " USING columnar", " USING column_only"];
#[cfg(not(feature = "columnar"))]
const READ_FROM: &[&str] = &[""];

/// `rdb_ci` stands for PostgreSQL's `und-u-ks-level2`, nondeterministic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_case_insensitive_column_compares_without_case_everywhere() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE other (k int PRIMARY KEY, a2 text COLLATE rdb_ci)").await;
    ok(&db, &mut s, "INSERT INTO other VALUES (1, 'q'), (2, 'Z')").await;
    for stored in READ_FROM {
        ok(&db, &mut s, &format!("CREATE TABLE ci (id int, a text COLLATE rdb_ci, b text, n int){stored}")).await;
        ok(&db, &mut s, "INSERT INTO ci VALUES (1, 'Q', 'x', 1), (2, 'q', 'Q', 2), (3, 'z', 'Z', 3), (4, NULL, NULL, 4)").await;
        for (sql, answer) in [
            ("SELECT id, a = 'q', a <> 'Q', b = 'q' FROM ci ORDER BY id", "1|t|f|f;2|t|f|f;3|f|t|f;4|NULL|NULL|NULL"),
            (
                "SELECT id, CASE WHEN a = 'q' THEN 1 ELSE 0 END, CASE a WHEN 'Z' THEN 'last' ELSE b END FROM ci ORDER BY id",
                "1|1|x;2|1|Q;3|0|last;4|0|NULL",
            ),
            (
                "SELECT id, a IN ('Q', 'y'), a LIKE 'Q%', a BETWEEN 'P' AND 'R', a IS DISTINCT FROM 'q' FROM ci ORDER BY id",
                "1|t|t|t|f;2|t|t|t|f;3|f|f|f|t;4|NULL|NULL|NULL|t",
            ),
            (
                "SELECT id, coalesce(NULLIF(a, 'q'), 'none'), upper(a) || '!' = 'q!' FROM ci ORDER BY id",
                "1|none|t;2|none|t;3|z|f;4|none|NULL",
            ),
            (
                "SELECT count(*) FILTER (WHERE a = 'q'), sum(CASE WHEN a = 'Q' THEN n ELSE 0 END), max(a) = 'Z', min(b) = 'q' FROM ci",
                "2|3|t|f",
            ),
            ("SELECT count(*), sum(n) FROM ci WHERE a = 'Q'", "2|3"),
            ("SELECT count(DISTINCT a) FROM ci", "2"),
            ("SELECT sum(n) FROM ci GROUP BY a ORDER BY 1", "3;3;4"),
            ("SELECT id FROM ci WHERE CASE WHEN a = 'q' AND n > 1 THEN 1 ELSE 0 END = 1", "2"),
            ("SELECT id FROM ci WHERE (a = 'Q')::int = 1 ORDER BY id", "1;2"),
            ("SELECT id FROM ci ORDER BY CASE WHEN a = 'q' THEN 1 ELSE 0 END DESC, id DESC", "2;1;4;3"),
            (
                "SELECT id, k, c.a = o.a2 FROM ci c CROSS JOIN other o WHERE id < 4 ORDER BY id, k",
                "1|1|t;1|2|f;2|1|t;2|2|f;3|1|f;3|2|t",
            ),
            (
                "SELECT c.id, CASE WHEN o.a2 = 'Q' THEN 'yes' ELSE 'no' END FROM ci c JOIN other o ON c.a = o.a2 ORDER BY c.id",
                "1|yes;2|yes;3|no",
            ),
            // Shown, it is as it was written.
            ("SELECT id, a FROM ci WHERE id < 3 ORDER BY id", "1|Q;2|q"),
            // An explicit collation outranks the column's.
            (r#"SELECT id, a = 'q' COLLATE "C" FROM ci ORDER BY id"#, "1|f;2|t;3|f;4|NULL"),
            (r#"SELECT id FROM ci WHERE a = 'q' COLLATE "C" OR b = 'x' ORDER BY id"#, "1;2"),
            (r#"SELECT id FROM ci ORDER BY a COLLATE "C" NULLS FIRST"#, "4;1;2;3"),
            (
                r#"SELECT a COLLATE "C", count(*) FROM ci GROUP BY a COLLATE "C" ORDER BY 2, 1 NULLS LAST"#,
                "Q|1;q|1;z|1;NULL|1",
            ),
            (r#"SELECT id, a COLLATE "C" FROM ci WHERE id = 1"#, "1|Q"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
        if !stored.contains("only") {
            ok(
                &db,
                &mut s,
                "UPDATE ci SET b = CASE WHEN a = 'Q' THEN 'hit' ELSE b END, n = CASE WHEN a IN ('q') THEN n + 10 ELSE n END WHERE id < 4",
            )
            .await;
            assert_eq!(said(&db, &mut s, "SELECT id, b, n FROM ci ORDER BY id").await, "1|hit|11;2|hit|12;3|Z|3;4|NULL|4", "{stored}");
            ok(&db, &mut s, r#"UPDATE ci SET b = 'bytes' WHERE a = 'q' COLLATE "C""#).await;
            assert_eq!(said(&db, &mut s, "SELECT id, b FROM ci WHERE b = 'bytes'").await, "2|bytes", "{stored}");
        }
        ok(&db, &mut s, "DROP TABLE ci").await;
    }
}

/// Rows in row groups, where the columnar engine computes the condition.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_from_row_groups_compares_without_case() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cd (id int, a text COLLATE rdb_ci) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO cd SELECT g, CASE g % 3 WHEN 0 THEN 'Q' WHEN 1 THEN 'q' ELSE 'z' END FROM generate_series(1, 3000) g").await;
    for (sql, left) in [
        (r#"DELETE FROM cd WHERE a = 'q' COLLATE "C" AND id <= 30"#, "2990"),
        ("DELETE FROM cd WHERE a = 'Q' AND id <= 30", "2980"),
        ("DELETE FROM cd WHERE CASE WHEN a = 'q' THEN 1 ELSE 0 END = 1 AND id <= 60", "2960"),
        ("DELETE FROM cd WHERE a IN ('x', 'Q')", "1000"),
        ("DELETE FROM cd WHERE a LIKE 'Z%'", "0"),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(said(&db, &mut s, "SELECT count(*) FROM cd").await, left, "{sql}");
    }
}

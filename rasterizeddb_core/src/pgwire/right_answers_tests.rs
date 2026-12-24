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

/// An error as its code, rows in no order of their own as sorted: what does
/// not hang on the names the partitions' constraints have.
async fn code_or_rows(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match super::feature_round_tests::q(db, s, sql).await {
        Ok(rows) => {
            let mut rows: Vec<String> = super::statement_forms_tests::text_of(&rows).split(';').map(str::to_string).collect();
            if sql.contains("RETURNING") {
                rows.sort();
            }
            rows.join(";")
        }
        Err(e) => e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or("").to_string(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_key_onto_a_partitioned_table_looks_in_every_partition() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE tn (id int, k int, up int, upk int, v text, PRIMARY KEY (k, id), CONSTRAINT tn_up FOREIGN KEY (upk, up) REFERENCES tn (k, id)) PARTITION BY RANGE (k)",
        "CREATE TABLE tn1 PARTITION OF tn FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE tn2 PARTITION OF tn FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE co (k int PRIMARY KEY, up int REFERENCES co (k) ON DELETE CASCADE ON UPDATE CASCADE) PARTITION BY RANGE (k)",
        "CREATE TABLE co1 PARTITION OF co FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE co2 PARTITION OF co FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE sn (k int PRIMARY KEY, up int REFERENCES sn ON DELETE SET NULL ON UPDATE SET NULL) PARTITION BY RANGE (k)",
        "CREATE TABLE sn1 PARTITION OF sn FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE sn2 PARTITION OF sn FOR VALUES FROM (10) TO (20)",
        "CREATE TABLE ch (id int PRIMARY KEY, r int REFERENCES co ON DELETE CASCADE ON UPDATE CASCADE)",
        "CREATE TABLE de (k int PRIMARY KEY, up int REFERENCES de DEFERRABLE INITIALLY DEFERRED) PARTITION BY RANGE (k)",
        "CREATE TABLE de1 PARTITION OF de FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE de2 PARTITION OF de FOR VALUES FROM (10) TO (20)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("INSERT INTO tn VALUES (1, 1, NULL, NULL, 'root'), (2, 12, 1, 1, 'of tn1'), (3, 2, 2, 12, 'of tn2')", ""),
        ("INSERT INTO tn VALUES (7, 7, 8, 18, 'first'), (8, 18, 7, 7, 'second')", ""),
        ("INSERT INTO tn VALUES (4, 3, 9, 9, 'none')", "23503"),
        ("INSERT INTO tn1 VALUES (5, 5, 2, 12, 'by its name')", ""),
        ("UPDATE tn SET up = 7, upk = 7 WHERE id = 5", ""),
        ("UPDATE tn SET up = 1, upk = 7 WHERE id = 5", "23503"),
        ("DELETE FROM tn WHERE id = 1", "23503"),
        ("UPDATE tn SET id = 100 WHERE id = 2", "23503"),
        ("UPDATE tn SET k = 13 WHERE id = 1", "23503"),
        ("DELETE FROM tn WHERE id = 7", "23503"),
        ("DELETE FROM tn WHERE id IN (5, 7, 8)", ""),
        ("SELECT id, k, up, upk FROM tn ORDER BY id", "1|1|NULL|NULL;2|12|1|1;3|2|2|12"),
        ("TRUNCATE tn1", "0A000"),
        ("DROP TABLE tn1", "2BP01"),
        ("ALTER TABLE tn DETACH PARTITION tn1", "23503"),
        ("DELETE FROM tn RETURNING id", "1;2;3"),
        ("INSERT INTO tn VALUES (1, 1, NULL, NULL, 'root'), (2, 12, 1, 1, 'of tn1')", ""),
        ("TRUNCATE tn", ""),
        ("SELECT count(*) FROM tn", "0"),
        ("INSERT INTO co VALUES (1, NULL), (11, 1), (2, 11), (12, 12)", ""),
        ("INSERT INTO ch VALUES (1, 1), (2, 11), (3, 12)", ""),
        ("INSERT INTO ch VALUES (4, 5)", "23503"),
        ("UPDATE co SET k = 3 WHERE k = 1", ""),
        ("SELECT k, up FROM co ORDER BY k", "2|11;3|NULL;11|3;12|12"),
        ("UPDATE co SET k = 15 WHERE k = 3", ""),
        ("SELECT k, up FROM co ORDER BY k", "2|11;11|15;12|12;15|NULL"),
        ("SELECT id, r FROM ch ORDER BY id", "1|15;2|11;3|12"),
        ("DELETE FROM co WHERE k = 15", ""),
        ("SELECT k, up FROM co ORDER BY k", "12|12"),
        ("SELECT id, r FROM ch ORDER BY id", "3|12"),
        ("INSERT INTO co VALUES (1, NULL), (11, 1), (2, 11)", ""),
        ("DELETE FROM co RETURNING k", "1;11;12;2"),
        ("SELECT count(*) FROM ch", "0"),
        ("INSERT INTO sn VALUES (1, NULL), (11, 1), (2, 1), (12, 2)", ""),
        ("DELETE FROM sn WHERE k = 1", ""),
        ("UPDATE sn SET k = 3 WHERE k = 2", ""),
        ("SELECT k, up FROM sn ORDER BY k", "3|NULL;11|NULL;12|NULL"),
        ("BEGIN", ""),
        ("INSERT INTO de VALUES (1, 11)", ""),
        ("INSERT INTO de VALUES (11, 1)", ""),
        ("COMMIT", ""),
        ("SELECT k, up FROM de ORDER BY k", "1|11;11|1"),
        ("BEGIN", ""),
        ("INSERT INTO de VALUES (2, 12)", ""),
        ("COMMIT", "23503"),
        ("CREATE TABLE co3 (k int PRIMARY KEY, up int)", ""),
        ("INSERT INTO co3 VALUES (21, 99)", ""),
        ("ALTER TABLE co ATTACH PARTITION co3 FOR VALUES FROM (20) TO (30)", "23503"),
        ("UPDATE co3 SET up = 21", ""),
        ("ALTER TABLE co ATTACH PARTITION co3 FOR VALUES FROM (20) TO (30)", ""),
        ("INSERT INTO co VALUES (1, 21)", ""),
        ("INSERT INTO co VALUES (22, 23)", "23503"),
        ("ALTER TABLE co DETACH PARTITION co3", "23503"),
        ("DELETE FROM co WHERE k = 21", ""),
        ("SELECT count(*) FROM co", "0"),
        ("ALTER TABLE co DETACH PARTITION co3", ""),
        ("DROP TABLE co3", ""),
        ("DROP TABLE tn, co, sn, de, ch", ""),
    ] {
        assert_eq!(code_or_rows(&db, &mut s, sql).await, answer, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_without_a_parent_may_be_written_with_the_key_it_has() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE p (id int PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE p2 (a int, b int, PRIMARY KEY (a, b))").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (1)").await;
    ok(&db, &mut s, "INSERT INTO p2 VALUES (1, 1), (1, 2)").await;
    for stored in STORED {
        ok(&db, &mut s, &format!("CREATE TABLE c (id int PRIMARY KEY, pid int, a int, b int, v text){stored}")).await;
        ok(&db, &mut s, "INSERT INTO c VALUES (1, 9, 9, 9, 'orphan'), (2, 1, 1, 1, 'child'), (3, NULL, NULL, 5, 'none')").await;
        ok(&db, &mut s, "ALTER TABLE c ADD CONSTRAINT c_p FOREIGN KEY (pid) REFERENCES p NOT VALID").await;
        ok(&db, &mut s, "ALTER TABLE c ADD CONSTRAINT c_p2 FOREIGN KEY (a, b) REFERENCES p2 NOT VALID").await;
        for (sql, answer) in [
            ("UPDATE c SET pid = pid", ""),
            ("UPDATE c SET pid = 9 WHERE id = 1", ""),
            ("UPDATE c SET pid = 9", "23503"),
            ("UPDATE c SET pid = 8 WHERE id = 1", "23503"),
            ("UPDATE c SET pid = pid + 0", ""),
            ("UPDATE c SET pid = pid + 1 WHERE id = 1", "23503"),
            // No row, no key to look for.
            ("UPDATE c SET pid = 77 WHERE id = 100", ""),
            ("UPDATE c SET a = a, b = b", ""),
            ("UPDATE c SET a = 9 WHERE id = 1", ""),
            ("UPDATE c SET a = 9, b = 9 WHERE id = 1", ""),
            ("UPDATE c SET a = 9, b = 9 WHERE id < 3", "23503"),
            ("UPDATE c SET a = a + 0, b = 9 WHERE id = 1", ""),
            ("UPDATE c SET b = b + 1 WHERE id = 2", ""),
            ("UPDATE c SET b = b + 1 WHERE id = 2", "23503"),
            ("UPDATE c SET b = 8 WHERE id = 1", "23503"),
            ("UPDATE c SET pid = NULL WHERE id = 2", ""),
            ("UPDATE c SET pid = 9 WHERE id IN (1, 2)", "23503"),
            ("UPDATE c SET pid = o.pid FROM (SELECT 1 AS id, 9 AS pid) o WHERE o.id = c.id", ""),
            ("UPDATE c SET pid = o.pid FROM (SELECT 1 AS id, 7 AS pid) o WHERE o.id = c.id", "23503"),
            ("UPDATE c SET pid = (SELECT 9) WHERE id = 1", ""),
            ("INSERT INTO c VALUES (1, 9, 1, 1, 'n') ON CONFLICT (id) DO UPDATE SET pid = EXCLUDED.pid", ""),
            ("INSERT INTO c VALUES (1, 8, 1, 1, 'n') ON CONFLICT (id) DO UPDATE SET pid = EXCLUDED.pid", "23503"),
            ("UPDATE c SET pid = 9, v = 'same' WHERE id = 1 RETURNING id, v", "1|same"),
            ("SELECT id, pid, a, b, v FROM c ORDER BY id", "1|9|9|9|same;2|NULL|1|2|child;3|NULL|NULL|5|none"),
            ("DROP TABLE c", ""),
        ] {
            assert_eq!(code_or_rows(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
    }
    for sql in [
        "CREATE TABLE sr (id int PRIMARY KEY, up int, v text)",
        "INSERT INTO sr VALUES (1, 5, 'a'), (2, 1, 'b')",
        "ALTER TABLE sr ADD CONSTRAINT sr_up FOREIGN KEY (up) REFERENCES sr NOT VALID",
        "CREATE TABLE dg (id int PRIMARY KEY, pid int, a int, b int)",
        "INSERT INTO dg VALUES (1, 9, 9, 9)",
        "ALTER TABLE dg ADD CONSTRAINT dg_p FOREIGN KEY (pid) REFERENCES p DEFERRABLE INITIALLY DEFERRED NOT VALID",
        "ALTER TABLE dg ADD CONSTRAINT dg_p2 FOREIGN KEY (a, b) REFERENCES p2 DEFERRABLE INITIALLY DEFERRED NOT VALID",
        "CREATE TABLE cp (id int, k int, pid int) PARTITION BY RANGE (k)",
        "CREATE TABLE cp1 PARTITION OF cp FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE cp2 PARTITION OF cp FOR VALUES FROM (10) TO (20)",
        "INSERT INTO cp VALUES (1, 1, 9), (2, 11, 9), (3, 12, NULL)",
        "ALTER TABLE cp ADD CONSTRAINT cp_p FOREIGN KEY (pid) REFERENCES p NOT VALID",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("UPDATE sr SET up = up", ""),
        ("UPDATE sr SET up = 5 WHERE id = 1", ""),
        ("UPDATE sr SET up = 6 WHERE id = 1", "23503"),
        ("UPDATE sr SET up = 5 WHERE id = 2", "23503"),
        ("UPDATE dg SET pid = 9, a = 9, b = b", ""),
        ("UPDATE dg SET pid = 8", "23503"),
        ("BEGIN", ""),
        ("UPDATE dg SET pid = 9, a = 9, b = b", ""),
        ("COMMIT", ""),
        ("BEGIN", ""),
        ("UPDATE dg SET pid = 8", ""),
        ("COMMIT", "23503"),
        ("UPDATE cp SET pid = 9 WHERE id < 3", ""),
        ("UPDATE cp SET pid = pid", ""),
        ("UPDATE cp SET pid = 9", "23503"),
        ("UPDATE cp1 SET pid = 9", ""),
        ("SELECT id, k, pid FROM cp ORDER BY id", "1|1|9;2|11|9;3|12|NULL"),
    ] {
        assert_eq!(code_or_rows(&db, &mut s, sql).await, answer, "{sql}");
    }
}

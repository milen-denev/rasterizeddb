//! Answers that were wrong, and rows a rule was read wrongly for. Every
//! expected answer is PostgreSQL 18's.

use super::feature_round_tests::{db, ok};
use super::owner_tests::{Session, session};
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
            // What is looked for in it is found without case too.
            (
                "SELECT id, strpos(a, 'q'), position('Q' IN b), replace(a, 'q', 'xY'), split_part(a || '-r', 'Q-', 2) FROM ci WHERE id < 4 ORDER BY id",
                "1|1|0|xY|r;2|1|1|xY|r;3|0|0|z|",
            ),
            (r#"SELECT id, strpos(a COLLATE "C", 'q'), replace(a, 'q' COLLATE "C", 'x') FROM ci WHERE id < 3 ORDER BY id"#, "1|0|Q;2|1|x"),
            ("SELECT id FROM ci WHERE replace(a, 'q', 'w') = 'W' ORDER BY id", "1;2"),
            ("SELECT id FROM ci WHERE strpos(a, 'q') = 1 ORDER BY id", "1;2"),
            (
                "SELECT regexp_replace(a, 'q', 'x') FROM ci",
                "0A000 nondeterministic collations are not supported for regular expressions",
            ),
            // An array's elements are compared as the column is.
            ("SELECT id FROM ci WHERE a = ANY(ARRAY['Q', 'y']) ORDER BY id", "1;2"),
            ("SELECT id FROM ci WHERE a <> ALL('{Q,y}'::text[]) AND b = ANY(ARRAY['Z', 'x'])", "3"),
            ("SELECT id FROM ci WHERE NOT (id = 1 OR a >= SOME(ARRAY['R', 'zz'])) ORDER BY id", "2"),
            ("SELECT id FROM ci WHERE a = ANY(string_to_array('Q,' || b, ',')) ORDER BY id", "1;2;3"),
            (
                "SELECT id, a = ANY(string_to_array(b || ',Q', ',')), a <> ALL(ARRAY['y', 'Z']), 'Q' = ANY(string_to_array(a || ',w', ',')) FROM ci ORDER BY id",
                "1|t|t|t;2|t|t|t;3|t|f|f;4|NULL|NULL|NULL",
            ),
            (
                "SELECT id, GREATEST(a, 'a', 'B', 'c', 'D', 'e', 'F', 'g', 'H', 'i', 'J', 'k', 'L', 'm', 'N', 'o', 'P'), \
                 LEAST(a, 'r', 'S', 't', 'U', 'v', 'W', 'x', 'Y', 'z', 'R', 's', 'T', 'u', 'V', 'w', 'X') FROM ci ORDER BY id",
                "1|Q|Q;2|q|q;3|z|r;4|P|r",
            ),
            // Shown, it is as it was written.
            ("SELECT id, a FROM ci WHERE id < 3 ORDER BY id", "1|Q;2|q"),
            // An explicit collation outranks the column's.
            (r#"SELECT id, a = 'q' COLLATE "C" FROM ci ORDER BY id"#, "1|f;2|t;3|f;4|NULL"),
            (r#"SELECT id FROM ci WHERE a = 'q' COLLATE "C" OR b = 'x' ORDER BY id"#, "1;2"),
            (r#"SELECT id FROM ci WHERE a IN ('q' COLLATE "C", 'w') ORDER BY id"#, "2"),
            (r#"SELECT id FROM ci WHERE lower(a) = 'q' COLLATE "C" ORDER BY id"#, "1;2"),
            (r#"SELECT id FROM ci WHERE a = chr(113) COLLATE "C" ORDER BY id"#, "2"),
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
            ok(&db, &mut s, r#"DELETE FROM ci WHERE a IN ('Q' COLLATE "C", 'w')"#).await;
            assert_eq!(said(&db, &mut s, "SELECT id FROM ci ORDER BY id").await, "2;3;4", "{stored}");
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

/// Acts as `role`, no superuser, from now on; `None` is the superuser.
fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// Each of `asked`: the role, the statement, and its rows or its error.
async fn asked_as(db: &Arc<Database>, s: &mut Session, asked: &[(Option<&str>, &str, &str)]) {
    for (role, sql, answer) in asked {
        act_as(s, *role);
        assert_eq!(code_or_rows(db, s, sql).await, *answer, "as {role:?}: {sql}");
    }
    act_as(s, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_reads_under_its_owners_policies() {
    let db = db().await;
    let mut s = session(&db);
    let (own, mgr, rd, by) = (Some("own"), Some("mgr"), Some("rd"), Some("by"));
    for sql in [
        "CREATE ROLE own LOGIN PASSWORD 'pw'",
        "CREATE ROLE mgr LOGIN PASSWORD 'pw'",
        "CREATE ROLE rd LOGIN PASSWORD 'pw'",
        "CREATE ROLE by LOGIN PASSWORD 'pw' BYPASSRLS",
        "GRANT CREATE ON SCHEMA public TO own, mgr, by",
    ] {
        ok(&db, &mut s, sql).await;
    }
    asked_as(&db, &mut s, &[
        (own, "CREATE TABLE docs (id int PRIMARY KEY, who text)", ""),
        (own, "INSERT INTO docs VALUES (1, 'rd'), (2, 'mgr'), (3, 'x')", ""),
        (own, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY", ""),
        (own, "CREATE POLICY own_rows ON docs USING (who = current_user)", ""),
        (own, "CREATE POLICY of_mgr ON docs TO mgr USING (id >= 3)", ""),
        (own, "GRANT SELECT ON docs TO mgr, rd, by", ""),
        (own, "CREATE VIEW v_own AS SELECT * FROM docs", ""),
        (own, "CREATE VIEW v_inv WITH (security_invoker = true) AS SELECT * FROM docs", ""),
        (own, "GRANT SELECT ON v_own, v_inv TO mgr, rd, by", ""),
        (mgr, "CREATE VIEW v_mgr AS SELECT * FROM docs", ""),
        (mgr, "CREATE VIEW v_nest AS SELECT * FROM v_own", ""),
        (mgr, "CREATE VIEW v_nest_inv AS SELECT * FROM v_inv", ""),
        (mgr, "CREATE VIEW v_two AS SELECT d.id, (SELECT count(*) FROM docs) AS n FROM docs d", ""),
        (mgr, "CREATE FUNCTION cnt() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'", ""),
        (mgr, "CREATE VIEW v_fn AS SELECT cnt() AS n", ""),
        (mgr, "GRANT SELECT ON v_mgr, v_nest, v_nest_inv, v_two, v_fn TO rd", ""),
        (by, "CREATE VIEW v_by AS SELECT * FROM docs", ""),
        (by, "GRANT SELECT ON v_by TO rd", ""),
    ])
    .await;
    asked_as(&db, &mut s, &[
        (rd, "SELECT id FROM docs ORDER BY 1", "1"),
        (rd, "SELECT id FROM v_own ORDER BY 1", "1;2;3"),
        (rd, "SELECT id FROM v_inv ORDER BY 1", "1"),
        // `current_user` in a policy is the reader, whoever's policy it is.
        (rd, "SELECT id FROM v_mgr ORDER BY 1", "1;3"),
        (mgr, "SELECT id FROM v_mgr ORDER BY 1", "2;3"),
        (rd, "SELECT id FROM v_nest ORDER BY 1", "1;2;3"),
        (rd, "SELECT id FROM v_nest_inv ORDER BY 1", "1"),
        (rd, "SELECT id, n FROM v_two ORDER BY 1", "1|2;3|2"),
        // A function a view calls reads as who calls it.
        (rd, "SELECT n FROM v_fn", "1"),
        (rd, "SELECT id FROM v_by ORDER BY 1", "1;2;3"),
        // Beside the view the reader reads as itself.
        (rd, "SELECT d.id, m.id FROM docs d RIGHT JOIN v_mgr m ON m.id = d.id ORDER BY 2", "1|1;NULL|3"),
        (rd, "SELECT id, (SELECT count(*) FROM docs) FROM v_mgr ORDER BY 1", "1|1;3|1"),
        (rd, "SELECT id FROM v_mgr WHERE id IN (SELECT id + 2 FROM docs)", "3"),
        (rd, "SELECT count(*) FROM (SELECT id FROM docs) view_reads_0_0", "1"),
        // The owner's policies hold a superuser too.
        (None, "SELECT id FROM v_mgr ORDER BY 1", "3"),
        (None, "SELECT id FROM v_inv ORDER BY 1", "1;2;3"),
        (None, "SELECT id FROM v_nest_inv ORDER BY 1", "1;2;3"),
        (None, "SELECT count(*) FROM docs", "3"),
        (mgr, "GRANT SELECT ON v_mgr TO own", ""),
        (own, "SELECT id FROM v_mgr", "3"),
        (own, "ALTER TABLE docs FORCE ROW LEVEL SECURITY", ""),
        (rd, "SELECT id FROM v_own", "1"),
        (None, "SELECT count(*) FROM v_own", "0"),
        (own, "ALTER TABLE docs NO FORCE ROW LEVEL SECURITY", ""),
        // A policy that reads a view reads it as its owner does.
        (None, "CREATE TABLE other (id int, d int)", ""),
        (None, "INSERT INTO other VALUES (1, 1), (2, 2), (3, 3)", ""),
        (None, "GRANT SELECT ON other TO rd", ""),
        (None, "ALTER TABLE other ENABLE ROW LEVEL SECURITY", ""),
        (None, "CREATE POLICY o ON other USING (d IN (SELECT id FROM v_mgr))", ""),
        (rd, "SELECT id FROM other ORDER BY 1", "1;3"),
        // Rights: those of the owner, or of the reader.
        (own, "REVOKE SELECT ON docs FROM rd", ""),
        (rd, "SELECT id FROM v_mgr ORDER BY 1", "1;3"),
        (rd, "SELECT id FROM v_inv", "42501"),
        (rd, "SELECT id FROM v_nest_inv", "42501"),
        (own, "ALTER VIEW v_inv SET (security_invoker = false)", ""),
        (rd, "SELECT id FROM v_inv ORDER BY 1", "1;2;3"),
        (rd, "ALTER VIEW v_inv SET (security_invoker = true)", "42501"),
        (own, "ALTER VIEW v_own SET (security_invoker)", ""),
        (rd, "SELECT id FROM v_own", "42501"),
        (own, "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = 'v_own'", "security_invoker=true"),
        (own, "ALTER VIEW v_own RESET (security_invoker)", ""),
        (own, "SELECT count(*) FROM pg_class WHERE relname = 'v_own' AND reloptions IS NULL", "1"),
        (rd, "SELECT count(*) FROM v_own", "3"),
        (own, "CREATE VIEW v_no WITH (nope = 1) AS SELECT 1 AS a", "22023"),
        (own, "CREATE VIEW v_no WITH (security_invoker = 7) AS SELECT 1 AS a", "22023"),
        (own, "ALTER VIEW v_own SET (nope = 1)", "22023"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_of_a_partitioned_table_reads_under_its_owners_policies() {
    let db = db().await;
    let mut s = session(&db);
    let ra = Some("ra");
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE ROLE rb LOGIN PASSWORD 'pw'",
        "CREATE TABLE pd (id int, who text) PARTITION BY RANGE (id)",
        "CREATE TABLE pd1 PARTITION OF pd FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE pd2 PARTITION OF pd FOR VALUES FROM (10) TO (20)",
        "INSERT INTO pd VALUES (1, 'ra'), (2, 'rb'), (11, 'ra'), (12, 'rb'), (13, 'x')",
        "ALTER TABLE pd ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON pd USING (who = current_user)",
        "CREATE POLICY big ON pd TO rb USING (id > 12)",
        "GRANT SELECT ON pd TO ra, rb",
        "CREATE VIEW vp AS SELECT id, who FROM pd",
        "ALTER VIEW vp OWNER TO rb",
        "GRANT SELECT ON vp TO ra",
        "CREATE TABLE sink (id int) PARTITION BY RANGE (id)",
        "CREATE TABLE s1 PARTITION OF sink FOR VALUES FROM (0) TO (12)",
        "CREATE TABLE s2 PARTITION OF sink FOR VALUES FROM (12) TO (100)",
        "GRANT ALL ON sink TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    asked_as(&db, &mut s, &[
        (ra, "SELECT id FROM vp ORDER BY id", "1;11;13"),
        (ra, "SELECT id FROM vp WHERE id > 5 ORDER BY id", "11;13"),
        (ra, "SELECT p.id, v.id FROM pd p JOIN vp v ON v.id = p.id ORDER BY 1", "1|1;11|11"),
        // A WITH item is not the table a view names.
        (ra, "WITH pd AS (SELECT 99 AS id) SELECT id FROM vp UNION ALL SELECT id FROM pd ORDER BY 1", "1;11;13;99"),
        (ra, "INSERT INTO sink SELECT id FROM vp", ""),
        (ra, "SELECT id FROM sink ORDER BY id", "1;11;13"),
        (None, "SELECT id FROM vp ORDER BY 1", "13"),
        (None, "CREATE MATERIALIZED VIEW mv AS SELECT id FROM vp", ""),
        (None, "SELECT id FROM mv", "13"),
        (None, "REFRESH MATERIALIZED VIEW mv", ""),
        (None, "SELECT id FROM mv", "13"),
        (None, "CREATE TABLE ct AS SELECT id FROM vp", ""),
        (None, "SELECT count(*) FROM ct", "1"),
        // A row lock through it needs UPDATE of its owner.
        (None, "SELECT id FROM vp FOR UPDATE", "42501"),
        (None, "GRANT UPDATE ON pd TO rb", ""),
        (None, "SELECT id FROM vp FOR UPDATE", "13"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_is_reported_before_a_constraint_under_a_savepoint_too() {
    let db = db().await;
    let mut s = session(&db);
    for stored in STORED {
        for sql in [
            format!("CREATE TABLE pt (id int PRIMARY KEY, who text, n int CHECK (n > 0), m int NOT NULL, u int UNIQUE){stored}"),
            format!("CREATE TABLE pp (id int PRIMARY KEY, r int REFERENCES pt){stored}"),
            "INSERT INTO pt VALUES (1, 'rc', 1, 1, 1), (2, 'z', 1, 1, 2)".to_string(),
            "INSERT INTO pp VALUES (1, 1)".to_string(),
            "ALTER TABLE pt ENABLE ROW LEVEL SECURITY".to_string(),
            "ALTER TABLE pp ENABLE ROW LEVEL SECURITY".to_string(),
            "CREATE POLICY a ON pt USING (who = 'rc')".to_string(),
            "CREATE POLICY b ON pp USING (id < 10)".to_string(),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        if stored.is_empty() {
            ok(&db, &mut s, "CREATE ROLE rc LOGIN PASSWORD 'pw'").await;
        }
        ok(&db, &mut s, "GRANT ALL ON pt, pp TO rc").await;
        act_as(&mut s, Some("rc"));
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "INSERT INTO pt VALUES (7, 'rc', 1, 1, 7)").await;
        ok(&db, &mut s, "SAVEPOINT s").await;
        for (sql, code) in [
            ("INSERT INTO pt VALUES (1, 'q', 1, 1, 1)", "42501"),
            // A key that this transaction wrote.
            ("INSERT INTO pt VALUES (7, 'q', 1, 1, 8)", "42501"),
            ("INSERT INTO pt VALUES (3, 'q', -1, 1, 1)", "42501"),
            ("INSERT INTO pt VALUES (3, 'q', 1, NULL, 1)", "42501"),
            ("INSERT INTO pt VALUES (3, 'rc', 1, 1, 2)", "23505"),
            ("INSERT INTO pp VALUES (20, 99)", "42501"),
            ("INSERT INTO pp VALUES (2, 99)", "23503"),
            ("UPDATE pt SET who = 'q', id = 2 WHERE id = 1", "42501"),
            ("UPDATE pt SET who = 'q', n = -1 WHERE id = 1", "42501"),
            ("UPDATE pt SET who = 'q', u = 2 WHERE id = 1", "42501"),
            ("UPDATE pp SET id = 20, r = 99", "42501"),
            ("INSERT INTO pt VALUES (5, 'rc', 1, 1, 5), (1, 'q', 1, 1, 9)", "42501"),
            ("INSERT INTO pt VALUES (1, 'rc', 1, 1, 5), (6, 'q', 1, 1, 9)", "23505"),
        ] {
            assert_eq!(code_or_rows(&db, &mut s, sql).await, code, "{sql}{stored}");
            // The block failed, and goes on from its savepoint.
            assert_eq!(code_or_rows(&db, &mut s, "SELECT 1").await, "25P02", "{sql}{stored}");
            ok(&db, &mut s, "ROLLBACK TO s").await;
        }
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(said(&db, &mut s, "SELECT id FROM pt ORDER BY 1").await, "1;7", "{stored}");
        act_as(&mut s, None);
        ok(&db, &mut s, "DROP TABLE pp, pt").await;
    }
}

/// Few rows kept of a large table: a subquery in the select list runs for
/// those, however the condition names them, and a `WITH` item read by its
/// key is not copied whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_runs_for_the_rows_the_statement_keeps() {
    use crate::core::rql::derived_pushdown::test_hooks::take;
    use crate::core::rql::lateral::test_hooks::take_runs;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rw_o (id int PRIMARY KEY, bid int)").await;
    ok(&db, &mut s, "INSERT INTO rw_o SELECT g, g * 3 FROM generate_series(1, 500) g").await;
    ok(&db, &mut s, "INSERT INTO rw_o VALUES (900, NULL), (901, 9000)").await;
    for stored in READ_FROM {
        // A column-only table takes no key.
        let key = if stored.contains("only") { "" } else { " PRIMARY KEY" };
        ok(&db, &mut s, &format!("CREATE TABLE rw_big (id int{key}, v int){stored}")).await;
        ok(&db, &mut s, "INSERT INTO rw_big SELECT g, g * 2 FROM generate_series(1, 3000) g").await;
        for (sql, answer) in [
            ("SELECT v, (SELECT z.v FROM rw_big z WHERE z.id = b.id) FROM rw_big b WHERE id = 7", "14|14"),
            ("SELECT v, (SELECT z.v FROM rw_big z WHERE z.id = b.id) AS w FROM rw_big b WHERE id < 4 AND v > 2 ORDER BY id", "4|4;6|6"),
            (r#"SELECT "v", (SELECT z.v FROM rw_big z WHERE z.id = "b"."id") AS w FROM rw_big "b" WHERE "id" = 7"#, "14|14"),
            ("SELECT v FROM rw_big b WHERE id = 7 AND (SELECT z.v FROM rw_big z WHERE z.id = b.id) > 3", "14"),
        ] {
            take_runs("rw_big", "b");
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
            let runs = take_runs("rw_big", "b");
            assert!(runs < 10, "{runs} runs: {sql}{stored}");
        }
        for (sql, answer) in [
            ("SELECT o.id, (SELECT z.v FROM rw_big z WHERE z.id = b.id) FROM rw_o o JOIN rw_big b ON b.id = o.bid WHERE o.id = 7", "7|42"),
            ("SELECT o.id, (SELECT z.v FROM rw_big z WHERE z.id = b.id) FROM rw_o o, rw_big b WHERE b.id = o.bid AND o.id IN (7, 8) ORDER BY o.id", "7|42;8|48"),
            ("SELECT o.id, (SELECT z.v FROM rw_big z WHERE z.id = b.id), (SELECT z.id + 1 FROM rw_big z WHERE z.id = b.id) AS n FROM rw_o o LEFT JOIN rw_big b ON b.id = o.bid WHERE o.id > 499 ORDER BY o.id", "500|3000|1501;900|NULL|NULL;901|NULL|NULL"),
            ("SELECT o.id, (SELECT coalesce(max(z.v), -1) FROM rw_big z WHERE z.id = b.id) FROM rw_o o LEFT JOIN rw_big b ON b.id = o.bid WHERE o.id > 499 AND b.v IS NULL ORDER BY o.id", "900|-1;901|-1"),
            // A later RIGHT join gives rows that no value of the item is for.
            (
                "SELECT c.id, b.id FROM rw_o o JOIN rw_big b ON b.id = o.bid CROSS JOIN LATERAL (SELECT z.v AS n FROM rw_big z WHERE z.id = b.id) x \
                 RIGHT JOIN rw_o c ON c.id = x.n WHERE b.v IS NULL AND c.id < 8 ORDER BY c.id",
                "1|NULL;2|NULL;3|NULL;4|NULL;5|NULL;7|NULL",
            ),
            ("SELECT o.id, (SELECT z.v + o.bid FROM rw_big z WHERE z.id = b.id) AS n FROM rw_o o JOIN rw_big b ON b.id = o.bid WHERE o.id = 7", "7|63"),
            ("WITH w AS (SELECT * FROM rw_big) SELECT v FROM w WHERE id = 7", "14"),
            ("WITH w AS (SELECT id, v FROM rw_big WHERE v > 4) SELECT x.v FROM w x WHERE x.id IN (1, 7, 9) ORDER BY x.v", "14;18"),
            ("WITH w AS (SELECT * FROM rw_big) SELECT b.v, w.v AS n FROM rw_big b LEFT JOIN w ON w.id = b.id WHERE b.id = 7", "14|14"),
            ("WITH w AS (SELECT * FROM rw_big) SELECT b.v, (SELECT w.v FROM w WHERE w.id = b.id) AS n FROM rw_big b WHERE b.id = 7", "14|14"),
            ("WITH w AS (SELECT id, v FROM rw_big), x AS (SELECT * FROM w) SELECT v FROM x WHERE id = 7", "14"),
            ("WITH w AS (SELECT * FROM rw_big) SELECT (SELECT v FROM w WHERE id = 7) AS a, count(*) FROM rw_o", "14|502"),
            ("WITH w AS (SELECT * FROM rw_big) SELECT v FROM w WHERE id = 7 UNION ALL SELECT id FROM rw_o WHERE id = 7", "14;7"),
            ("WITH w AS (SELECT id, v, row_number() OVER (ORDER BY id DESC) AS n FROM rw_big) SELECT n FROM w WHERE id = 7", "2994"),
            ("WITH w AS (SELECT id, v FROM rw_big ORDER BY id LIMIT 5) SELECT count(*) FROM w WHERE id = 7", "0"),
            ("SELECT v FROM (SELECT * FROM rw_big) s WHERE id = 7", "14"),
            ("SELECT o.id, s.v FROM rw_o o LEFT JOIN (SELECT * FROM rw_big) s ON s.id = o.bid WHERE o.bid = 9000", "901|NULL"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
        take("rwx:with");
        let sql = "WITH w AS (SELECT * FROM rw_big) SELECT rwx.v FROM w rwx WHERE rwx.id = 7";
        assert_eq!(said(&db, &mut s, sql).await, "14", "{stored}");
        // (The columnar engine makes no copy: it reads the table itself, the
        // condition with it.)
        assert_eq!(take("rwx:with"), stored.is_empty().then_some(1), "{stored}");
        // Its rows are counted by a function that answers otherwise a call.
        let sql = "WITH w AS (SELECT id, nextval('rw_seq') AS n FROM rw_big) SELECT count(*) FROM w rwx WHERE rwx.id = 7";
        ok(&db, &mut s, "CREATE SEQUENCE rw_seq").await;
        assert_eq!(said(&db, &mut s, sql).await, "1", "{stored}");
        assert_eq!(said(&db, &mut s, "SELECT nextval('rw_seq')").await, "3001", "{stored}");
        ok(&db, &mut s, "DROP SEQUENCE rw_seq").await;
        ok(&db, &mut s, "DROP TABLE rw_big").await;
    }
}

/// What a correlated subquery is compared with may be a bare column of one of
/// several relations, an aggregate, or a subquery; its body may read a
/// relation of the outer one's name; and a `*` beside one is the columns of
/// the `FROM` list, not the subquery's value too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correlated_subquery_is_compared_with_any_operand() {
    let db = db().await;
    let mut s = session(&db);
    for stored in READ_FROM {
        // A column-only table takes no key.
        let key = if stored.contains("only") { "" } else { " PRIMARY KEY" };
        for sql in [
            format!("CREATE TABLE ia (id int{key}, k int, t text){stored}"),
            "INSERT INTO ia VALUES (1, 1, 'a'), (2, 2, 'b'), (3, NULL, 'c'), (4, 5, 'd')".to_string(),
            format!("CREATE TABLE ib (id int{key}, k int, aid int, t text){stored}"),
            "INSERT INTO ib VALUES (1, 1, 1, 'a'), (2, 3, 2, 'b'), (3, 2, 2, 'bb'), (4, NULL, 4, NULL), (5, 9, 1, 'xa')".to_string(),
            format!("CREATE TABLE ic (cid int{key}, aid2 int){stored}"),
            "INSERT INTO ic VALUES (10, 1), (11, 2), (12, 4)".to_string(),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        for (sql, answer) in [
            ("SELECT id FROM ia a JOIN ic c ON c.aid2 = a.id WHERE k IN (SELECT b.k FROM ib b WHERE b.aid = a.id) ORDER BY id", "1;2"),
            ("SELECT id FROM ia a, ic c WHERE c.aid2 = a.id AND k NOT IN (SELECT b.k FROM ib b WHERE b.aid = a.id) ORDER BY id", ""),
            ("SELECT id, cid IN (SELECT b.id + 9 FROM ib b WHERE b.aid = a.id) FROM ia a JOIN ic c ON c.aid2 = a.id ORDER BY id", "1|t;2|t;4|f"),
            ("SELECT id FROM ia a JOIN ic c ON c.aid2 = a.id WHERE k + 1 > ANY (SELECT b.k FROM ib b WHERE b.aid = a.id) ORDER BY id", "1;2"),
            ("SELECT ia.id, ia.k IN (SELECT x.k FROM (SELECT * FROM ia) x WHERE x.id = ia.id) FROM ia ORDER BY id", "1|t;2|t;3|NULL;4|t"),
            ("SELECT ia.id, (SELECT max(x.k) FROM (SELECT * FROM ia) x WHERE x.id = ia.id) FROM ia ORDER BY id", "1|1;2|2;3|NULL;4|5"),
            ("SELECT ia.id FROM ia WHERE EXISTS (SELECT 1 FROM ib b WHERE b.aid = ia.id AND b.k IN (SELECT k FROM ia WHERE ia.id > 1)) ORDER BY id", "2"),
            ("SELECT ia.id FROM ia WHERE ia.k IN (SELECT b.k FROM ib b WHERE b.aid = ia.id AND b.k IN (SELECT ia.k FROM ia WHERE ia.id > 1)) ORDER BY id", "2"),
            ("SELECT aid, max(k) IN (SELECT a.k FROM ia a WHERE a.id = b.aid) FROM ib b GROUP BY aid ORDER BY aid", "1|f;2|f;4|NULL"),
            ("SELECT aid, count(*) = ANY (SELECT a.k FROM ia a WHERE a.id = b.aid) FROM ib b GROUP BY aid ORDER BY aid", "1|f;2|t;4|f"),
            ("SELECT aid FROM ib b GROUP BY aid HAVING max(k) IN (SELECT a.k + 8 FROM ia a WHERE a.id = b.aid) ORDER BY aid", "1"),
            ("SELECT aid, sum(k) AS s FROM ib b GROUP BY aid HAVING count(*) > ALL (SELECT a.k FROM ia a WHERE a.id = b.aid) ORDER BY sum(k) DESC, aid LIMIT 5", "1|10"),
            ("SELECT id, (SELECT max(b.k) FROM ib b) IN (SELECT b.k FROM ib b WHERE b.aid = a.id) FROM ia a ORDER BY id", "1|t;2|f;3|f;4|NULL"),
            ("SELECT id, (SELECT max(b.k) FROM ib b WHERE b.aid = a.id) IN (SELECT b.k FROM ib b WHERE b.aid = a.id) FROM ia a ORDER BY id", "1|t;2|t;3|f;4|NULL"),
            ("SELECT id FROM ia a WHERE (SELECT max(b.k) FROM ib b WHERE b.aid = a.id) > ANY (SELECT b.k FROM ib b WHERE b.aid = a.id) ORDER BY id", "1;2"),
            ("SELECT * FROM ia a WHERE (SELECT min(b.id) FROM ib b) NOT IN (SELECT b.id FROM ib b WHERE b.aid = a.id) ORDER BY id", "2|2|b;3|NULL|c;4|5|d"),
            ("SELECT id FROM ia a WHERE (SELECT b.k FROM ib b WHERE b.aid = 2) IN (SELECT b.k FROM ib b WHERE b.aid = a.id)", "21000 more than one row returned by a subquery used as an expression"),
            ("SELECT id, position('a' IN (SELECT max(b.t) FROM ib b WHERE b.aid = a.id)) FROM ia a ORDER BY id", "1|2;2|0;3|NULL;4|NULL"),
            ("SELECT id FROM ia a WHERE position('a' IN (SELECT max(b.t) FROM ib b WHERE b.aid = a.id)) = 2 ORDER BY id", "1"),
            ("SELECT id, position(a.t IN (SELECT b.t FROM ib b WHERE b.id = a.id)) FROM ia a ORDER BY id", "1|1;2|1;3|0;4|NULL"),
            ("SELECT * FROM ia a WHERE (SELECT max(b.k) FROM ib b WHERE b.aid = a.id) > 1 ORDER BY id", "1|1|a;2|2|b"),
            ("SELECT * FROM ia a JOIN ic c ON c.aid2 = a.id WHERE EXISTS (SELECT 1 FROM ib b WHERE b.aid = a.id AND b.k > a.k) ORDER BY id", "1|1|a|10|1;2|2|b|11|2"),
            ("SELECT *, id + 1 AS n FROM ia WHERE id = 2 AND (SELECT max(b.k) FROM ib b WHERE b.aid = ia.id) > 1", "2|2|b|3"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
        ok(&db, &mut s, "DROP TABLE ia, ib, ic").await;
    }
}

/// Two columns of a `*` whose names differ only by case are two columns, and
/// a quoted name is the column it spells and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_is_the_column_it_spells() {
    let db = db().await;
    let mut s = session(&db);
    for stored in READ_FROM {
        // A column-only table takes no key.
        let key = if stored.contains("only") { "" } else { " PRIMARY KEY" };
        for sql in [
            format!("CREATE TABLE cx (\"ID\" int, v int){stored}"),
            "INSERT INTO cx VALUES (1, 10)".to_string(),
            format!("CREATE TABLE ct (id int, w int){stored}"),
            "INSERT INTO ct VALUES (2, 20)".to_string(),
            format!("CREATE TABLE lo (a int{key}, \"B\" int){stored}"),
            "INSERT INTO lo VALUES (5, 6)".to_string(),
            "CREATE VIEW lov AS SELECT a, \"B\" FROM lo".to_string(),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        for (sql, answer) in [
            ("SELECT s.id FROM (SELECT * FROM cx, ct) s", "2"),
            (r#"SELECT s."ID" FROM (SELECT * FROM cx, ct) s"#, "1"),
            (r#"SELECT "ID", id FROM (SELECT * FROM cx, ct) s"#, "1|2"),
            ("SELECT * FROM (SELECT * FROM cx, ct) s", "1|10|2|20"),
            ("SELECT s.v, s.w FROM (SELECT * FROM cx, ct) s WHERE s.id = 2", "10|20"),
            (r#"WITH s AS (SELECT * FROM cx, ct) SELECT "ID" + id FROM s"#, "3"),
            (r#"SELECT q.id, q."ID" FROM (SELECT * FROM (SELECT cx.*, ct.id FROM cx JOIN ct ON true) s) q"#, "2|1"),
            ("SELECT id FROM ct WHERE EXISTS (SELECT * FROM cx, ct b WHERE b.id = ct.id)", "2"),
            (r#"SELECT "A" FROM lo"#, r#"42703 column "A" does not exist"#),
            (r#"SELECT lo."A" FROM lo"#, "42703 column lo.A does not exist"),
            (r#"SELECT 1 FROM lo WHERE "A" = 5"#, r#"42703 column "A" does not exist"#),
            (r#"SELECT a FROM lo ORDER BY "A""#, r#"42703 column "A" does not exist"#),
            (r#"SELECT count(*) FROM lo GROUP BY "A""#, r#"42703 column "A" does not exist"#),
            (r#"SELECT max("A") FROM lo"#, r#"42703 column "A" does not exist"#),
            (r#"SELECT x."A" FROM (SELECT a FROM lo) x"#, "42703 column x.A does not exist"),
            (r#"SELECT "A" FROM lov"#, r#"42703 column "A" does not exist"#),
            (r#"SELECT id FROM ct WHERE EXISTS (SELECT 1 FROM lo WHERE "A" = id)"#, r#"42703 column "A" does not exist"#),
            (r#"UPDATE lo SET "A" = 1"#, r#"42703 column "A" of relation "lo" does not exist"#),
            (r#"INSERT INTO lo ("A") VALUES (1)"#, r#"42703 column "A" of relation "lo" does not exist"#),
            (
                r#"INSERT INTO lo (a) VALUES (5) ON CONFLICT (a) DO UPDATE SET "A" = 1"#,
                r#"42703 column "A" of relation "lo" does not exist"#,
            ),
            (r#"DELETE FROM lo WHERE "A" = 5"#, r#"42703 column "A" does not exist"#),
            (r#"CREATE VIEW lox AS SELECT "A" FROM lo"#, r#"42703 column "A" does not exist"#),
            (r#"CREATE INDEX lo_i ON lo ("A")"#, r#"42703 column "A" does not exist"#),
            (r#"CREATE TABLE lon (a int, UNIQUE ("A"))"#, r#"42703 column "A" named in key does not exist"#),
            (
                r#"CREATE TABLE lon (a int REFERENCES lo ("A"))"#,
                r#"42703 column "A" referenced in foreign key constraint does not exist"#,
            ),
            (r#"ALTER TABLE ct DROP COLUMN "W""#, r#"42703 column "W" of relation "ct" does not exist"#),
            // Not there under that name: nothing goes.
            (r#"ALTER TABLE ct DROP COLUMN IF EXISTS "W""#, ""),
            ("SELECT w FROM ct", "20"),
            (r#"ALTER TABLE ct RENAME COLUMN "W" TO z"#, r#"42703 column "W" does not exist"#),
            (r#"ALTER TABLE ct ADD CONSTRAINT ct_c CHECK ("W" > 0)"#, r#"42703 column "W" does not exist"#),
            (r#"GRANT SELECT ("W") ON ct TO PUBLIC"#, r#"42703 column "W" of relation "ct" does not exist"#),
            (
                r#"MERGE INTO lo USING ct ON a = id WHEN MATCHED THEN UPDATE SET "A" = 1"#,
                r#"42703 column "A" of relation "lo" does not exist"#,
            ),
            (r#"MERGE INTO lo USING ct ON lo."A" = id WHEN MATCHED THEN DELETE"#, "42703 column lo.A does not exist"),
            (r#"SELECT A, "B" FROM lo"#, "5|6"),
            (r#"SELECT a AS "A" FROM lo ORDER BY "A""#, "5"),
            (r#"SELECT "A", "B" FROM (SELECT a AS "A", "B" FROM lo) s WHERE "A" = 5"#, "5|6"),
            (r#"SELECT a "A" FROM lo UNION SELECT id FROM ct ORDER BY "A""#, "2;5"),
            (r#"SELECT "A".a FROM lo "A" WHERE "A"."B" = 6"#, "5"),
            (r#"WITH s AS (SELECT "A" FROM lo) SELECT * FROM s"#, "42703 column \"A\" does not exist"),
            ("SELECT w % 3 AS w, w % 3 + 1 FROM ct GROUP BY w % 3", "2|3"),
            // A key's name in the answer is not the column it hides.
            (
                "SELECT w % 2 AS w, w * 10 FROM ct GROUP BY w % 2",
                "42803 column \"w\" must appear in the GROUP BY clause or be used in an aggregate function",
            ),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
        if !stored.contains("only") {
            assert_eq!(said(&db, &mut s, r#"UPDATE lo SET "B" = 7 WHERE a = 5 RETURNING "B""#).await, "7", "{stored}");
        }
        ok(&db, &mut s, "DROP VIEW lov").await;
        ok(&db, &mut s, "DROP TABLE cx, ct, lo").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_reads_its_own_tables_beside_a_with_clause() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE picked (sid int PRIMARY KEY)",
        "INSERT INTO picked VALUES (1)",
        "CREATE TABLE things (id int PRIMARY KEY, t text)",
        "INSERT INTO things VALUES (1, 'one'), (2, 'two')",
        "CREATE VIEW vs AS SELECT id, t FROM things WHERE id IN (SELECT sid FROM picked)",
        "CREATE VIEW vi AS SELECT id AS q FROM vs",
        "CREATE VIEW vc AS WITH picked AS (SELECT 2 AS sid) SELECT vs.id, sid FROM vs, picked",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("WITH picked AS (SELECT 1 AS sid UNION ALL SELECT 2) SELECT * FROM vs ORDER BY 1", "1|one"),
        ("WITH picked AS (SELECT 2 AS sid) SELECT vi.q, picked.sid FROM vi JOIN picked ON picked.sid <> vi.q", "1|2"),
        ("WITH vs AS (SELECT 77 AS id) SELECT vi.q, vs.id FROM vi JOIN vs ON vs.id > vi.q", "1|77"),
        ("WITH things AS (SELECT 5 AS id, 'x' AS t) SELECT id, t FROM vs UNION ALL SELECT id, t FROM things ORDER BY 1", "1|one;5|x"),
        ("SELECT q FROM (WITH picked AS (SELECT 2 AS sid) SELECT vi.q FROM vi) z", "1"),
        ("SELECT id, sid FROM vc", "1|2"),
        ("WITH picked AS (SELECT 1 AS sid UNION ALL SELECT 2) SELECT * FROM vs ORDER BY 1 FOR UPDATE", "1|one"),
        ("WITH picked AS (SELECT 1 AS sid UNION ALL SELECT 2) SELECT * FROM vi ORDER BY 1 FOR UPDATE", "1"),
    ] {
        assert_eq!(code_or_rows(&db, &mut s, sql).await, answer, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_under_a_superusers_asks_its_readers_rights() {
    let db = db().await;
    let mut s = session(&db);
    let rd = Some("rd");
    for sql in [
        "CREATE ROLE rd LOGIN PASSWORD 'pw'",
        "CREATE TABLE kept (id int PRIMARY KEY)",
        "INSERT INTO kept VALUES (1)",
        "CREATE VIEW v_under WITH (security_invoker) AS SELECT id FROM kept",
        "CREATE VIEW v_top AS SELECT id FROM v_under",
        "GRANT SELECT ON v_top, v_under TO rd",
    ] {
        ok(&db, &mut s, sql).await;
    }
    asked_as(&db, &mut s, &[
        (rd, "SELECT id FROM v_top", "42501"),
        (rd, "SELECT id FROM v_under", "42501"),
        (None, "GRANT SELECT ON kept TO rd", ""),
        (rd, "SELECT id FROM v_top", "1"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_dropped_with_cascade_takes_the_keys_onto_its_parent() {
    let db = db().await;
    let mut s = session(&db);
    for (sql, answer) in [
        ("CREATE TABLE dp (k int PRIMARY KEY, up int CONSTRAINT dp_upf REFERENCES dp) PARTITION BY RANGE (k)", ""),
        ("CREATE TABLE dp1 PARTITION OF dp FOR VALUES FROM (0) TO (10)", ""),
        ("CREATE TABLE dp2 PARTITION OF dp FOR VALUES FROM (10) TO (20)", ""),
        ("CREATE TABLE dc (id int, r int CONSTRAINT dc_r REFERENCES dp)", ""),
        ("INSERT INTO dp VALUES (1, NULL), (11, 1)", ""),
        ("INSERT INTO dc VALUES (1, 1)", ""),
        ("DROP TABLE dp1", "2BP01"),
        ("DROP TABLE dp1 CASCADE", ""),
        ("SELECT * FROM dp", "11|1"),
        ("SELECT * FROM dc", "1|1"),
        ("INSERT INTO dc VALUES (2, 77)", ""),
        ("INSERT INTO dp VALUES (12, 77)", ""),
        ("CREATE TABLE dp3 PARTITION OF dp FOR VALUES FROM (20) TO (30)", ""),
        ("INSERT INTO dp VALUES (22, 77)", ""),
        ("DROP TABLE dp, dc", ""),
    ] {
        assert_eq!(code_or_rows(&db, &mut s, sql).await, answer, "{sql}");
    }
}

/// A partition's rows are its parent's to a foreign key: who empties one with
/// `CASCADE` empties the tables that reference the parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_truncated_with_cascade_asks_for_every_table_it_empties() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE tr LOGIN PASSWORD 'pw'",
        "CREATE TABLE tp (k int PRIMARY KEY) PARTITION BY RANGE (k)",
        "CREATE TABLE tp1 PARTITION OF tp FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE tc (r int REFERENCES tp)",
        "INSERT INTO tp VALUES (1)",
        "INSERT INTO tc VALUES (1)",
        "GRANT TRUNCATE ON tp1 TO tr",
    ] {
        ok(&db, &mut s, sql).await;
    }
    asked_as(&db, &mut s, &[
        (Some("tr"), "TRUNCATE tp1 CASCADE", "42501"),
        (None, "SELECT count(*) FROM tc", "1"),
        (None, "GRANT TRUNCATE ON tc TO tr", ""),
        (Some("tr"), "TRUNCATE tp1 CASCADE", ""),
        (None, "SELECT count(*) FROM tc", "0"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_tables_constraint_is_set_for_its_partitions() {
    let db = db().await;
    let mut s = session(&db);
    for (sql, answer) in [
        ("CREATE TABLE sc (k int PRIMARY KEY, up int CONSTRAINT sc_upf REFERENCES sc DEFERRABLE) PARTITION BY RANGE (k)", ""),
        ("CREATE TABLE sc1 PARTITION OF sc FOR VALUES FROM (0) TO (10)", ""),
        ("CREATE TABLE sc2 PARTITION OF sc FOR VALUES FROM (10) TO (20)", ""),
        ("INSERT INTO sc VALUES (1, 11)", "23503"),
        ("BEGIN", ""),
        ("SET CONSTRAINTS sc_upf DEFERRED", ""),
        ("INSERT INTO sc VALUES (1, 11)", ""),
        ("INSERT INTO sc VALUES (11, 1)", ""),
        ("SET CONSTRAINTS sc_upf IMMEDIATE", ""),
        ("INSERT INTO sc VALUES (2, 12)", "23503"),
        ("ROLLBACK", ""),
        ("BEGIN", ""),
        ("SET CONSTRAINTS sc_upf DEFERRED", ""),
        ("INSERT INTO sc VALUES (1, 11)", ""),
        ("SET CONSTRAINTS sc_upf IMMEDIATE", "23503"),
        ("ROLLBACK", ""),
        ("SELECT count(*) FROM sc", "0"),
    ] {
        assert_eq!(code_or_rows(&db, &mut s, sql).await, answer, "{sql}");
    }
}

/// The roles of the tests below: what `boss` makes, `mgr` has views of, that
/// `rd` and `no` read.
async fn readers(db: &Arc<Database>, s: &mut Session) {
    for sql in [
        "CREATE ROLE boss LOGIN PASSWORD 'pw'",
        "CREATE ROLE mgr LOGIN PASSWORD 'pw'",
        "CREATE ROLE rd LOGIN PASSWORD 'pw'",
        "CREATE ROLE no LOGIN PASSWORD 'pw'",
        "GRANT CREATE ON SCHEMA public TO boss, mgr",
    ] {
        ok(db, s, sql).await;
    }
}

const BOSS: Option<&str> = Some("boss");
const MGR: Option<&str> = Some("mgr");
const RD: Option<&str> = Some("rd");
const NO: Option<&str> = Some("no");

/// The table `f`, two of whose three rows a policy lets be read, and `lines`.
async fn held_table(db: &Arc<Database>, s: &mut Session) {
    readers(db, s).await;
    asked_as(db, s, &[
        (BOSS, "CREATE TABLE f (id int PRIMARY KEY, who text)", ""),
        (BOSS, "INSERT INTO f VALUES (1, 'mgr'), (2, 'rd'), (3, 'mgr')", ""),
        (BOSS, "CREATE TABLE lines (f int, n int)", ""),
        (BOSS, "INSERT INTO lines VALUES (1, 10), (1, 20), (2, 30), (3, 40)", ""),
        (BOSS, "GRANT SELECT, UPDATE ON f, lines TO mgr", ""),
        (BOSS, "GRANT SELECT ON f TO rd", ""),
        (BOSS, "ALTER TABLE f ENABLE ROW LEVEL SECURITY", ""),
        (BOSS, "CREATE POLICY w ON f USING (who = 'mgr')", ""),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_held_for_a_views_owner_calls_functions_as_the_reader() {
    let db = db().await;
    let mut s = session(&db);
    readers(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE TABLE tenants (role text, tenant int, PRIMARY KEY (role, tenant))", ""),
        (BOSS, "INSERT INTO tenants VALUES ('mgr', 1), ('mgr', 2), ('mgr', 3), ('rd', 1)", ""),
        (BOSS, "GRANT SELECT ON tenants TO mgr, rd, no", ""),
        (BOSS, "ALTER TABLE tenants ENABLE ROW LEVEL SECURITY", ""),
        (BOSS, "CREATE POLICY own ON tenants USING (role = current_user)", ""),
        (
            BOSS,
            "CREATE FUNCTION has_tenant(t int) RETURNS boolean LANGUAGE sql STABLE AS \
             'SELECT EXISTS (SELECT 1 FROM tenants WHERE tenant = t)'",
            "",
        ),
        (BOSS, "REVOKE EXECUTE ON FUNCTION has_tenant(int) FROM PUBLIC", ""),
        (BOSS, "GRANT EXECUTE ON FUNCTION has_tenant(int) TO mgr, rd", ""),
        (BOSS, "CREATE TABLE docs (id int PRIMARY KEY, tenant int)", ""),
        (BOSS, "INSERT INTO docs VALUES (1, 1), (2, 2), (3, 3)", ""),
        (BOSS, "GRANT SELECT ON docs TO mgr", ""),
        (BOSS, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY", ""),
        (BOSS, "CREATE POLICY t ON docs USING (has_tenant(tenant))", ""),
        (BOSS, "CREATE TABLE named (id int PRIMARY KEY)", ""),
        (BOSS, "INSERT INTO named VALUES (1), (2), (3)", ""),
        (BOSS, "CREATE TABLE lists (id int PRIMARY KEY)", ""),
        (BOSS, "INSERT INTO lists VALUES (1), (2)", ""),
        (BOSS, "GRANT SELECT ON named, lists TO mgr", ""),
        (BOSS, "ALTER TABLE named ENABLE ROW LEVEL SECURITY", ""),
        (BOSS, "CREATE POLICY l ON named USING (id IN (SELECT id FROM lists))", ""),
        (MGR, "CREATE VIEW mine AS SELECT id FROM docs", ""),
        (MGR, "CREATE VIEW listed AS SELECT id FROM named", ""),
        (MGR, "GRANT SELECT ON mine, listed TO rd, no", ""),
    ])
    .await;
    asked_as(&db, &mut s, &[
        (MGR, "SELECT id FROM docs ORDER BY id", "1;2;3"),
        (MGR, "SELECT id FROM mine ORDER BY id", "1;2;3"),
        // The function reads `tenants` as who reads the view.
        (RD, "SELECT id FROM mine ORDER BY id", "1"),
        (None, "SELECT id FROM mine ORDER BY id", "1;2;3"),
        // And is that role's to be allowed.
        (NO, "SELECT id FROM mine ORDER BY id", "42501"),
        // What the policy names itself is the view's owner's to read.
        (NO, "SELECT id FROM listed ORDER BY id", "1;2"),
        (NO, "SELECT id FROM lists", "42501"),
        (BOSS, "REVOKE SELECT ON tenants FROM rd", ""),
        (RD, "SELECT id FROM mine ORDER BY id", "42501"),
        (MGR, "SELECT id FROM mine ORDER BY id", "1;2;3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_whose_owner_no_policy_holds_reads_the_table_itself() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE VIEW sums AS SELECT f.id, who, sum(n) AS n FROM f JOIN lines ON f.id = lines.f GROUP BY f.id", ""),
        (BOSS, "CREATE VIEW vers AS SELECT id, xmin::text <> '' AS has FROM f", ""),
        (BOSS, "CREATE VIEW oids AS SELECT id, tableoid::regclass::text AS t FROM f", ""),
        (BOSS, "CREATE VIEW onlys AS SELECT x.a, b FROM ONLY (f) AS x(a, b)", ""),
        (BOSS, "CREATE VIEW joined AS SELECT id, n FROM f JOIN (SELECT f AS id, n FROM lines) l USING (id)", ""),
        (BOSS, "CREATE VIEW withs AS WITH f AS (SELECT 9 AS id) SELECT id FROM f", ""),
        (BOSS, "CREATE VIEW lk AS SELECT id FROM f FOR UPDATE", ""),
        (BOSS, "CREATE VIEW alls AS SELECT id FROM f", ""),
        (BOSS, "GRANT SELECT ON sums, vers, oids, onlys, joined, withs, lk, alls TO rd", ""),
    ])
    .await;
    for reader in [RD, None] {
        asked_as(&db, &mut s, &[
            (reader, "SELECT * FROM sums ORDER BY id", "1|mgr|30;2|rd|30;3|mgr|40"),
            (reader, "SELECT count(*) FROM vers WHERE has", "3"),
            (reader, "SELECT * FROM oids ORDER BY id", "1|f;2|f;3|f"),
            (reader, "SELECT * FROM onlys ORDER BY a", "1|mgr;2|rd;3|mgr"),
            (reader, "SELECT * FROM joined ORDER BY id, n", "1|10;1|20;2|30;3|40"),
            (reader, "SELECT * FROM withs", "9"),
            (reader, "SELECT * FROM lk ORDER BY id", "1;2;3"),
            // The reader's own item of the table's name is not the table.
            (reader, "WITH f AS (SELECT 7 AS id) SELECT f.id, v.id FROM f, alls v ORDER BY v.id", "7|1;7|2;7|3"),
        ])
        .await;
    }
    // Read by its name it is held to the reader's policies all the same.
    asked_as(&db, &mut s, &[
        (RD, "SELECT count(*) FROM f", "2"),
        (RD, "SELECT count(*) FROM vers v JOIN f ON f.id = v.id", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_whose_owner_is_held_has_the_tables_key_and_system_columns() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (MGR, "CREATE VIEW hsums AS SELECT f.id, who, sum(n) AS n FROM f JOIN lines ON f.id = lines.f GROUP BY f.id", ""),
        (MGR, "CREATE VIEW hvers AS SELECT id, xmin::text <> '' AS has FROM f", ""),
        (MGR, "CREATE VIEW hoids AS SELECT id, tableoid::regclass::text AS t FROM f", ""),
        (MGR, "CREATE VIEW hlk AS SELECT id FROM f FOR UPDATE", ""),
        (MGR, "GRANT SELECT ON hsums, hvers, hoids, hlk TO rd", ""),
    ])
    .await;
    for reader in [RD, None] {
        asked_as(&db, &mut s, &[
            (reader, "SELECT * FROM hsums ORDER BY id", "1|mgr|30;3|mgr|40"),
            (reader, "SELECT count(*) FROM hvers WHERE has", "2"),
            (reader, "SELECT * FROM hoids ORDER BY id", "1|f;3|f"),
            (reader, "SELECT * FROM hlk ORDER BY id", "1;3"),
        ])
        .await;
    }
    // A column that the key does not name is refused as ever.
    asked_as(&db, &mut s, &[(MGR, "SELECT who, id FROM f GROUP BY who", "42803")]).await;
    // Once a row has a version of its own, more than a smallint holds.
    asked_as(&db, &mut s, &[
        (MGR, "UPDATE f SET who = who", ""),
        (RD, "SELECT count(*) FROM hvers WHERE has", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_of_a_partitioned_table_tells_each_rows_partition() {
    let db = db().await;
    let mut s = session(&db);
    readers(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE TABLE pt (id int, who text, PRIMARY KEY (id)) PARTITION BY RANGE (id)", ""),
        (BOSS, "CREATE TABLE pt1 PARTITION OF pt FOR VALUES FROM (0) TO (10)", ""),
        (BOSS, "CREATE TABLE pt2 PARTITION OF pt FOR VALUES FROM (10) TO (20)", ""),
        (BOSS, "INSERT INTO pt VALUES (1, 'mgr'), (2, 'rd'), (11, 'mgr'), (12, 'rd')", ""),
        (BOSS, "GRANT SELECT ON pt TO mgr, rd", ""),
        (BOSS, "ALTER TABLE pt ENABLE ROW LEVEL SECURITY", ""),
        (BOSS, "CREATE POLICY w ON pt USING (who = 'mgr')", ""),
        (BOSS, "CREATE VIEW po AS SELECT id, tableoid::regclass::text AS t FROM pt", ""),
        (BOSS, "CREATE VIEW pw AS SELECT * FROM pt", ""),
        (BOSS, "GRANT SELECT ON po, pw TO rd", ""),
        (MGR, "CREATE VIEW hpo AS SELECT id, tableoid::regclass::text AS t FROM pt", ""),
        (MGR, "CREATE VIEW hpw AS SELECT * FROM pt", ""),
        (MGR, "GRANT SELECT ON hpo, hpw TO rd", ""),
    ])
    .await;
    for reader in [RD, None] {
        asked_as(&db, &mut s, &[
            (reader, "SELECT * FROM po ORDER BY id", "1|pt1;2|pt1;11|pt2;12|pt2"),
            (reader, "SELECT id FROM pw WHERE id > 5 ORDER BY id", "11;12"),
            (reader, "SELECT * FROM hpo ORDER BY id", "1|pt1;11|pt2"),
            (reader, "SELECT * FROM hpw WHERE id > 5", "11|mgr"),
        ])
        .await;
    }
    asked_as(&db, &mut s, &[(RD, "SELECT count(*) FROM pt", "2")]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_that_locks_its_rows_locks_them_in_the_table() {
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE VIEW lk AS SELECT id FROM f WHERE id < 3 FOR UPDATE", ""),
        (MGR, "CREATE VIEW hlk AS SELECT id FROM f WHERE id < 3 FOR UPDATE", ""),
        (BOSS, "GRANT SELECT ON lk TO rd", ""),
        (MGR, "GRANT SELECT ON hlk TO rd", ""),
        (BOSS, "CREATE VIEW lkj AS SELECT f.id, n FROM f JOIN lines l ON l.f = f.id FOR UPDATE", ""),
        (BOSS, "GRANT SELECT ON lkj TO rd", ""),
        (BOSS, "SELECT * FROM lkj ORDER BY id, n", "1|10;1|20;2|30;3|40"),
        // PostgreSQL answers it: not run here where a policy is held for it.
        (RD, "SELECT * FROM lkj", "0A000"),
        (BOSS, "CREATE VIEW lks AS SELECT id, (SELECT max(n) FROM lines) AS n FROM f WHERE id = 1 FOR UPDATE", ""),
        (BOSS, "SELECT * FROM lks", "1|40"),
    ])
    .await;
    // What each locks: all it gives, and no row that it hides.
    for (view, reader, locked, free) in [
        ("lk", RD, &[1, 2][..], &[3][..]),
        ("hlk", RD, &[1][..], &[2, 3][..]),
        ("lkj", BOSS, &[1, 2, 3][..], &[0; 0][..]),
    ] {
        asked_as(&db, &mut s, &[(reader, "BEGIN", "")]).await;
        act_as(&mut s, reader);
        ok(&db, &mut s, &format!("SELECT id FROM {view}")).await;
        act_as(&mut other, None);
        for (ids, answer) in [(locked, "55P03"), (free, "")] {
            for id in ids {
                let sql = format!("SELECT id FROM f WHERE id = {id} FOR UPDATE NOWAIT");
                let answer = if answer.is_empty() { id.to_string() } else { answer.to_string() };
                assert_eq!(code_or_rows(&db, &mut other, &sql).await, answer, "{view}: {sql}");
            }
        }
        ok(&db, &mut s, "ROLLBACK").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_over_a_view_takes_the_rows_the_policies_show() {
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE TABLE lw (id int PRIMARY KEY, a int, w int)", ""),
        (BOSS, "INSERT INTO lw VALUES (1, 1, 100), (2, 2, 200), (3, 3, 0)", ""),
        (BOSS, "GRANT SELECT, UPDATE ON lw TO mgr", ""),
        (MGR, "CREATE VIEW v1 AS SELECT id FROM f", ""),
        (MGR, "CREATE VIEW vj AS SELECT f.id, lw.w FROM f JOIN lw ON lw.a = f.id", ""),
        (MGR, "GRANT SELECT, UPDATE ON v1, vj TO boss, rd", ""),
    ])
    .await;
    for reader in [RD, MGR, BOSS] {
        asked_as(&db, &mut s, &[
            (reader, "SELECT * FROM v1 ORDER BY id FOR UPDATE", "1;3"),
            (reader, "SELECT * FROM vj ORDER BY id FOR UPDATE", "1|100;3|0"),
            (reader, "SELECT * FROM vj WHERE id = 1 FOR SHARE", "1|100"),
            (reader, "SELECT * FROM v1 JOIN vj USING (id) ORDER BY id FOR UPDATE OF v1", "1|100;3|0"),
            (reader, "SELECT q.id FROM (SELECT id FROM v1 WHERE id > 1) q FOR UPDATE", "3"),
            // The row a policy hides has the value this fails on.
            (reader, "SELECT * FROM v1 WHERE 10 / (id - 2) < 100 ORDER BY id FOR UPDATE", "1;3"),
        ])
        .await;
    }
    // What a lock takes: no row that is hidden, and none of what is not named.
    for (sql, locked, free) in [
        ("SELECT * FROM v1 FOR UPDATE", &[1, 3][..], &[2][..]),
        ("SELECT * FROM vj WHERE id = 1 FOR UPDATE", &[1][..], &[2, 3][..]),
    ] {
        asked_as(&db, &mut s, &[(RD, "BEGIN", "")]).await;
        act_as(&mut s, RD);
        ok(&db, &mut s, sql).await;
        act_as(&mut other, None);
        for (ids, taken) in [(locked, true), (free, false)] {
            for id in ids {
                let probe = format!("SELECT id FROM f WHERE id = {id} FOR UPDATE NOWAIT");
                let answer = if taken { "55P03".to_string() } else { id.to_string() };
                assert_eq!(code_or_rows(&db, &mut other, &probe).await, answer, "{sql}: {probe}");
            }
        }
        ok(&db, &mut s, "ROLLBACK").await;
    }
    // Its reader needs no right to what the view reads, and one to the view.
    asked_as(&db, &mut s, &[
        (BOSS, "REVOKE ALL ON f FROM rd", ""),
        (RD, "SELECT * FROM v1 ORDER BY id FOR UPDATE", "1;3"),
        (RD, "SELECT * FROM vj ORDER BY id FOR UPDATE", "1|100;3|0"),
        (RD, "SELECT id FROM f FOR UPDATE", "42501"),
        (RD, "SELECT * FROM v1 WHERE id IN (SELECT id FROM f) FOR UPDATE", "42501"),
        (NO, "SELECT * FROM v1 FOR UPDATE", "42501"),
        (MGR, "GRANT SELECT ON v1 TO no", ""),
        (NO, "SELECT * FROM v1 FOR UPDATE", "42501"),
    ])
    .await;
    // The policies FOR UPDATE hold what is locked, and not what is read beside.
    asked_as(&db, &mut s, &[
        (BOSS, "DROP POLICY w ON f", ""),
        (BOSS, "CREATE POLICY r ON f FOR SELECT USING (who = 'mgr')", ""),
        (RD, "SELECT * FROM v1 ORDER BY id", "1;3"),
        (RD, "SELECT * FROM v1 ORDER BY id FOR UPDATE", ""),
        (BOSS, "CREATE POLICY u ON f FOR UPDATE USING (id < 3)", ""),
        (RD, "SELECT * FROM v1 ORDER BY id FOR UPDATE", "1"),
        (RD, "SELECT * FROM vj ORDER BY id FOR SHARE", "1|100"),
        (RD, "SELECT * FROM vj WHERE id < (SELECT count(*) + 1 FROM v1) ORDER BY id FOR UPDATE", "1|100"),
        (MGR, "SELECT q.id FROM (SELECT id FROM f) q ORDER BY 1 FOR UPDATE", "1"),
        (MGR, "SELECT id FROM v1 ORDER BY id LIMIT 1 FOR UPDATE", "1"),
        (BOSS, "SELECT * FROM v1 ORDER BY id FOR UPDATE", "1"),
        (RD, "SELECT * FROM v1 ORDER BY id", "1;3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_table_sets_a_views_options() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (MGR, "CREATE VIEW opt AS SELECT id FROM f", ""),
        (MGR, "GRANT SELECT ON opt TO rd", ""),
        (BOSS, "REVOKE SELECT ON f FROM rd", ""),
        (RD, "SELECT count(*) FROM opt", "2"),
        (RD, "ALTER TABLE opt SET (security_invoker = true)", "42501"),
        (RD, "SELECT count(*) FROM opt", "2"),
        (MGR, "ALTER TABLE opt SET (security_invoker = true)", ""),
        (RD, "SELECT count(*) FROM opt", "42501"),
        (MGR, "ALTER TABLE opt SET (fillfactor = 10)", "22023"),
        (MGR, "ALTER TABLE opt RESET (security_invoker)", ""),
        (RD, "SELECT count(*) FROM opt", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_security_definer_function_reads_as_its_owner_wherever_it_is_called() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (MGR, "CREATE FUNCTION sd() RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT count(*) FROM f'", ""),
        (
            MGR,
            "CREATE FUNCTION sdrows() RETURNS TABLE (id int, me text) LANGUAGE sql STABLE SECURITY DEFINER AS \
             'SELECT id, current_user::text FROM f'",
            "",
        ),
        (MGR, "CREATE VIEW vsd AS SELECT sd() AS n", ""),
        (MGR, "CREATE FUNCTION inv() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM f'", ""),
        (MGR, "CREATE VIEW vinv AS SELECT inv() AS n", ""),
        (MGR, "GRANT SELECT ON vsd, vinv TO rd", ""),
        (BOSS, "REVOKE SELECT ON f FROM rd", ""),
    ])
    .await;
    for reader in [RD, None] {
        asked_as(&db, &mut s, &[
            (reader, "SELECT sd()", "2"),
            (reader, "SELECT * FROM sd()", "2"),
            (reader, "SELECT n FROM vsd", "2"),
            (reader, "SELECT * FROM sdrows() ORDER BY id", "1|mgr;3|mgr"),
        ])
        .await;
    }
    // One that is not is its caller's.
    asked_as(&db, &mut s, &[
        (None, "SELECT n FROM vinv", "3"),
        (RD, "SELECT n FROM vinv", "42501"),
        (BOSS, "REVOKE SELECT ON f FROM mgr", ""),
        (None, "SELECT sd()", "42501"),
        (None, "SELECT n FROM vsd", "42501"),
        (None, "SELECT inv()", "3"),
    ])
    .await;
}

/// The value is worked out with the policies, whoever writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_that_reads_a_held_view_reads_it_as_its_owner() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (MGR, "CREATE VIEW hcount AS SELECT count(*) AS n FROM f", ""),
        (BOSS, "CREATE VIEW fcount AS SELECT count(*) AS n FROM f", ""),
        (None, "CREATE FUNCTION seen() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT n FROM hcount'", ""),
        (None, "CREATE FUNCTION seen_d() RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT n FROM hcount'", ""),
        (None, "CREATE FUNCTION all_f() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT n FROM fcount'", ""),
        (None, "CREATE TABLE took (id int, n bigint DEFAULT seen())", ""),
        (None, "CREATE TABLE took_d (id int, n bigint DEFAULT seen_d())", ""),
        (None, "CREATE TABLE took_all (id int, n bigint DEFAULT all_f())", ""),
        (None, "GRANT INSERT, SELECT ON took_d TO rd", ""),
    ])
    .await;
    asked_as(&db, &mut s, &[
        (None, "INSERT INTO took (id) VALUES (1)", ""),
        (None, "INSERT INTO took_d (id) VALUES (1)", ""),
        (RD, "INSERT INTO took_d (id) VALUES (1)", ""),
        (None, "INSERT INTO took VALUES (1, 5)", ""),
        (None, "SELECT * FROM took ORDER BY n", "1|2;1|5"),
        (None, "SELECT * FROM took_d", "1|2;1|2"),
        // No policy holds the owner of this one.
        (None, "INSERT INTO took_all (id) VALUES (1)", ""),
        (None, "SELECT * FROM took_all", "1|3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_superuser_reads_a_view_with_its_owners_privileges() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE VIEW vb AS SELECT id FROM f", ""),
        (MGR, "CREATE VIEW vm AS SELECT id FROM f", ""),
        (MGR, "CREATE VIEW vi WITH (security_invoker = true) AS SELECT id FROM f", ""),
        (None, "CREATE VIEW vs AS SELECT id FROM f", ""),
        (None, "SELECT count(*) FROM vm", "2"),
        (BOSS, "REVOKE SELECT ON f FROM mgr", ""),
        (None, "SELECT count(*) FROM vm", "42501"),
        (None, "SELECT count(*) FROM vb", "3"),
        (None, "SELECT count(*) FROM vi", "3"),
        (None, "SELECT count(*) FROM vs", "3"),
        (None, "SELECT count(*) FROM f", "3"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trust_servers_bootstrap_role_is_a_superuser_and_no_other_name_is() {
    use crate::auth::{is_superuser, trust_login};
    let db = db().await;
    let mut s = session(&db);
    // Nobody logged in without a role: a name alone says nothing.
    assert!(!is_superuser(&db, "boot", None).await);
    assert_eq!(trust_login(&db, "boot", Some("boot")).await, Ok(true));
    assert!(is_superuser(&db, "boot", None).await);
    ok(&db, &mut s, "CREATE ROLE plain LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "CREATE ROLE gone LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "CREATE ROLE chief SUPERUSER LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "DROP ROLE gone").await;
    for (name, is) in [("boot", true), ("chief", true), ("plain", false), ("gone", false), ("nobody", false)] {
        assert_eq!(is_superuser(&db, name, None).await, is, "{name}");
    }
    // A role of the bootstrap role's name is what its row says.
    ok(&db, &mut s, "CREATE ROLE boot LOGIN PASSWORD 'pw'").await;
    assert!(!is_superuser(&db, "boot", None).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_function_called_from_a_view_or_a_function_is_asked_of_who_runs_it() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE TABLE kept (n int)", ""),
        (BOSS, "INSERT INTO kept VALUES (7)", ""),
        (BOSS, "GRANT SELECT ON kept TO mgr", ""),
        (MGR, "CREATE FUNCTION peek() RETURNS int LANGUAGE sql STABLE AS 'SELECT n FROM kept'", ""),
        (MGR, "CREATE FUNCTION above(k int) RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM kept WHERE n > k'", ""),
        (MGR, "CREATE VIEW vpeek AS SELECT peek() AS n", ""),
        (MGR, "CREATE VIEW vabove AS SELECT id, above(id) AS n FROM f", ""),
        (MGR, "GRANT SELECT ON vpeek, vabove TO boss, rd", ""),
        (None, "CREATE FUNCTION all_f() RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT count(*) FROM f'", ""),
        (MGR, "CREATE FUNCTION mgr_f() RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT count(*) FROM f'", ""),
        (MGR, "CREATE FUNCTION calls_all() RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT all_f()'", ""),
        (None, "CREATE FUNCTION calls_mgr() RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT mgr_f()'", ""),
        (BOSS, "CREATE FUNCTION boss_v() RETURNS int LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT n FROM vpeek'", ""),
    ])
    .await;
    // Each body is read as its own owner's, whoever calls that function.
    for reader in [RD, None] {
        asked_as(&db, &mut s, &[
            (reader, "SELECT * FROM calls_all()", "3"),
            (reader, "SELECT * FROM calls_mgr()", "2"),
            (reader, "SELECT id, (SELECT * FROM calls_mgr()) FROM f WHERE id = 1", "1|2"),
            (reader, "SELECT * FROM boss_v()", "7"),
        ])
        .await;
    }
    // What a view's function reads is the reader's to be allowed.
    asked_as(&db, &mut s, &[
        (RD, "SELECT n FROM vpeek", "42501"),
        (RD, "SELECT * FROM vabove", "42501"),
        (MGR, "SELECT n FROM vpeek", "7"),
        (None, "SELECT * FROM vabove ORDER BY id", "1|1;3|1"),
        // And the owner's of a function that reads the view.
        (MGR, "REVOKE EXECUTE ON FUNCTION peek() FROM PUBLIC", ""),
        (RD, "SELECT * FROM boss_v()", "42501"),
        (None, "SELECT * FROM boss_v()", "42501"),
        (None, "REVOKE EXECUTE ON FUNCTION all_f() FROM PUBLIC", ""),
        (RD, "SELECT * FROM calls_all()", "42501"),
        (BOSS, "REVOKE SELECT ON f FROM mgr", ""),
        (RD, "SELECT * FROM calls_mgr()", "42501"),
        (None, "SELECT * FROM calls_mgr()", "42501"),
    ])
    .await;
}

/// PostgreSQL works out the values that are refused with 0A000 here too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_a_table_keeps_is_worked_out_with_the_rights_of_who_reads() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE TABLE kept (n int)", ""),
        (BOSS, "INSERT INTO kept VALUES (7)", ""),
        (BOSS, "CREATE FUNCTION peek() RETURNS int LANGUAGE sql STABLE AS 'SELECT n FROM public.kept'", ""),
        (BOSS, "CREATE FUNCTION peek_i(k int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT n + k FROM public.kept'", ""),
        (BOSS, "CREATE FUNCTION count_f() RETURNS int LANGUAGE sql STABLE AS 'SELECT count(*)::int FROM f'", ""),
        // Volatile: PostgreSQL works it out for each row.
        (BOSS, "CREATE FUNCTION count_v() RETURNS int LANGUAGE sql AS 'SELECT count(*)::int FROM f'", ""),
        (
            BOSS,
            "CREATE FUNCTION steps(k int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \
             'DECLARE n int := 0; BEGIN FOR i IN 1..k LOOP n := n + i; END LOOP; RETURN n; END'",
            "",
        ),
        (MGR, "CREATE FUNCTION mgr_f() RETURNS int LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT count(*)::int FROM f'", ""),
        (None, "CREATE FUNCTION calls_mgr() RETURNS int LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT mgr_f()'", ""),
        (MGR, "CREATE TABLE notes (n int)", ""),
        (MGR, "CREATE SEQUENCE drawn_from", ""),
        (MGR, "CREATE FUNCTION noted(k int) RETURNS int LANGUAGE plpgsql AS 'BEGIN INSERT INTO notes VALUES (k); RETURN k; END'", ""),
        (
            MGR,
            "CREATE FUNCTION drawn(k int) RETURNS int LANGUAGE plpgsql AS \
             'DECLARE n int; BEGIN FOR i IN 1..k LOOP n := nextval(''drawn_from''); END LOOP; RETURN n; END'",
            "",
        ),
        (MGR, "CREATE TABLE mine (id int, j int)", ""),
        (MGR, "INSERT INTO mine VALUES (1, 1)", ""),
        (MGR, "CREATE TABLE parts (id int, j int) PARTITION BY RANGE (id)", ""),
        (MGR, "CREATE TABLE parts1 PARTITION OF parts FOR VALUES FROM (0) TO (10)", ""),
        (MGR, "INSERT INTO parts VALUES (1, 1)", ""),
        (BOSS, "CREATE TABLE bosses (id int, j int)", ""),
        (BOSS, "INSERT INTO bosses VALUES (1, 1)", ""),
        (None, "CREATE TABLE took (id int, n int DEFAULT calls_mgr())", ""),
    ])
    .await;
    for table in ["mine", "parts"] {
        asked_as(&db, &mut s, &[
            (MGR, format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING peek()").as_str(), "42501"),
            (MGR, format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING count_v()").as_str(), "0A000"),
            (MGR, format!("SELECT * FROM {table}").as_str(), "1|1"),
            (MGR, format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING count_f()").as_str(), ""),
            (MGR, format!("SELECT * FROM {table}").as_str(), "1|2"),
            (None, format!("ALTER TABLE {table} ALTER COLUMN j TYPE integer USING mgr_f() + 1").as_str(), ""),
            (MGR, format!("SELECT * FROM {table}").as_str(), "1|3"),
            (MGR, format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING steps(4)").as_str(), ""),
            (MGR, format!("SELECT * FROM {table}").as_str(), "1|10"),
            (None, format!("ALTER TABLE {table} ALTER COLUMN j TYPE integer USING steps(3) + j").as_str(), ""),
            (MGR, format!("SELECT * FROM {table}").as_str(), "1|16"),
            // Not a body that writes, or that another row finds changed.
            (MGR, format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING noted(4)").as_str(), "0A000"),
            (MGR, format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING drawn(4)").as_str(), "0A000"),
            (MGR, "SELECT count(*) FROM notes", "0"),
            // Not worked out once: a DEFAULT is asked for each row.
            (
                None,
                format!("ALTER TABLE {table} ALTER COLUMN j TYPE bigint USING j + 1, ALTER COLUMN id SET DEFAULT steps(4)").as_str(),
                "0A000",
            ),
            (MGR, format!("SELECT * FROM {table}").as_str(), "1|16"),
        ])
        .await;
    }
    asked_as(&db, &mut s, &[
        (MGR, "CREATE INDEX mine_x ON mine ((peek_i(id)))", "42501"),
        // No policy holds the owner of `f`.
        (BOSS, "ALTER TABLE bosses ALTER COLUMN j TYPE bigint USING count_f()", ""),
        (BOSS, "SELECT * FROM bosses", "1|3"),
        (None, "INSERT INTO took (id) VALUES (1)", ""),
        (None, "SELECT * FROM took", "1|2"),
        (MGR, "CREATE TABLE made AS SELECT peek() AS n", "42501"),
        (MGR, "CREATE MATERIALIZED VIEW made AS SELECT peek() AS n", "42501"),
        (MGR, "CREATE TABLE made AS SELECT count_f() AS n", ""),
        (MGR, "SELECT n FROM made", "2"),
        (MGR, "CREATE TABLE made_d AS SELECT * FROM calls_mgr()", ""),
        (MGR, "SELECT * FROM made_d", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_materialized_view_over_anothers_view_is_its_owners_to_refresh() {
    let db = db().await;
    let mut s = session(&db);
    held_table(&db, &mut s).await;
    asked_as(&db, &mut s, &[
        (BOSS, "CREATE VIEW bv AS SELECT id FROM f", ""),
        (BOSS, "GRANT SELECT ON bv TO mgr", ""),
        (MGR, "CREATE MATERIALIZED VIEW mm AS SELECT id FROM bv", ""),
        (MGR, "SELECT count(*) FROM mm", "3"),
        (BOSS, "INSERT INTO f VALUES (4, 'rd')", ""),
        (MGR, "REFRESH MATERIALIZED VIEW mm", ""),
        (MGR, "SELECT count(*) FROM mm", "4"),
        (RD, "SELECT count(*) FROM mm", "42501"),
        (RD, "REFRESH MATERIALIZED VIEW mm", "42501"),
    ])
    .await;
}

/// PostgreSQL runs a volatile function for each row, and so do a whole item of
/// a select list or of RETURNING and what SET gives here. Elsewhere one with constant arguments runs once, so
/// that a body for which it matters is refused there (0A000) and writes
/// nothing. The other answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_writes_is_not_run_once_for_many_rows() {
    let by_row = |name: &str| {
        format!(
            "0A000 PL/pgSQL function {name}: a body that writes or gives another answer each time it is run is not supported \
             where it is run for each row; SELECT it by itself, in parentheses, to run it once"
        )
    };
    let (adds, tries, draws) = (by_row("adds"), by_row("tries"), by_row("draws"));
    let (adds, tries, draws) = (adds.as_str(), tries.as_str(), draws.as_str());
    super::view_write_tests::check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
            "INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)",
            "CREATE TABLE told (n INT)",
            "CREATE SEQUENCE sq",
            "CREATE FUNCTION adds(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN INSERT INTO told VALUES (k); SELECT count(*) INTO n FROM told; RETURN n; END $$",
            "CREATE FUNCTION tries(k int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO told VALUES (k); RETURN 1; EXCEPTION WHEN others THEN RETURN 0; END $$",
            "CREATE FUNCTION draws(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN FOR i IN 1..k LOOP n := nextval('sq'); END LOOP; RETURN n; END $$",
            "CREATE FUNCTION counts(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int := k; BEGIN FOR i IN 1..3 LOOP n := n + 1; END LOOP; RETURN n; END $$",
        ],
        &[
            ("", "SELECT adds(1)", "1; SELECT 1"),
            ("", "SELECT id, (SELECT adds(1)) AS n FROM t ORDER BY id", "1|2; 2|2; 3|2; SELECT 3"),
            ("", "UPDATE t SET a = adds(1) WHERE id = 2 RETURNING id, a", "2|3; UPDATE 1"),
            ("", "SELECT id, adds(1) AS n FROM t WHERE id = 1", "1|4; SELECT 1"),
            // (A call for a row that is not there is none.)
            ("", "SELECT id, adds(1) AS n FROM t WHERE id = 77", "SELECT 0"),
            ("", "INSERT INTO t VALUES (4, adds(1)), (5, adds(1)) RETURNING id, a", "4|5; 5|6; INSERT 0 2"),
            ("", "SELECT n, adds(1) AS m FROM (SELECT 7 AS n) q", "7|7; SELECT 1"),
            ("", "SELECT id, counts(4) AS n FROM t WHERE counts(1) = 4 ORDER BY id LIMIT 2", "1|7; 2|7; SELECT 2"),
            ("", "UPDATE t SET a = counts(0)", "UPDATE 5"),
            ("", "SELECT id, adds(1) FROM t ORDER BY id", "1|8; 2|9; 3|10; 4|11; 5|12; SELECT 5"),
            ("", "SELECT id FROM t WHERE adds(1) > 0", adds),
            ("", "UPDATE t SET a = adds(1) WHERE a = 3", "UPDATE 5"),
            ("", "DELETE FROM t WHERE tries(1) = 0", tries),
            ("", "INSERT INTO t SELECT id + 10, draws(2) FROM t", "INSERT 0 5"),
            ("", "SELECT id FROM t WHERE draws(2) > 0", draws),
            ("", "INSERT INTO t VALUES (8, 1), (9, 1) RETURNING adds(1)", "18; 19; INSERT 0 2"),
            ("", "WITH q AS (SELECT adds(1) AS n FROM t) SELECT max(n) FROM q", adds),
            ("", "SELECT count(*) FROM told", "19; SELECT 1"),
            ("", "SELECT count(*), sum(a) FROM t", "12|107; SELECT 1"),
            ("", "SELECT nextval('sq')", "11; SELECT 1"),
        ],
    )
    .await;
}

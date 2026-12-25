//! Writes through views: which reach the table, what they are held to there,
//! and what is refused. The answers are PostgreSQL 18's for the same
//! statements, run on it one after the other.

use super::owner_tests::{Session, ok, session};
use super::*;

/// Acts as `role` (not a superuser) from now on; `None` is the superuser.
pub(super) fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// The fields of an error, by their letter.
fn field(body: &[u8], letter: u8) -> String {
    let found = body.split(|b| *b == 0).find(|f| f.first() == Some(&letter));
    found.map(|f| String::from_utf8_lossy(&f[1..]).to_string()).unwrap_or_default()
}

/// What `sql` is answered with: its rows, a column apart by `|`, and its
/// tag, or an error's code and message. The
/// rows of a write are sorted: it gives them in no order.
pub(super) async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    use tokio::io::AsyncReadExt;
    // A `COPY … FROM STDIN` that is not refused would wait for its rows.
    let ran = tokio::time::timeout(
        std::time::Duration::from_secs(120),
        Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)),
    );
    ran.await.unwrap_or_else(|_| panic!("{sql}: no answer")).unwrap();
    let mut rows = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let mut at = 2;
                let mut row = Vec::new();
                for _ in 0..u16::from_be_bytes([body[0], body[1]]) {
                    let n = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if n < 0 {
                        row.push("NULL".to_string());
                        continue;
                    }
                    row.push(String::from_utf8_lossy(&body[at..at + n as usize]).to_string());
                    at += n as usize;
                }
                rows.push(row.join("|"));
            }
            b'C' => {
                if !sql.starts_with("SELECT") && !sql.starts_with("WITH") {
                    rows.sort();
                }
                rows.push(String::from_utf8_lossy(&body[..body.len() - 1]).to_string());
                return rows.join("; ");
            }
            b'E' => {
                // A taken key's row and value, which only this engine names.
                let message = field(&body, b'M');
                let message = message.split(" (row ").next().unwrap_or_default();
                return format!("{} {message}", field(&body, b'C'));
            }
            _ => {}
        }
    }
}

/// Runs `made`, then each of `cases` as its role: what does not answer as it
/// should is told together.
pub(super) async fn check(made: &[&str], cases: &[(&str, &str, &str)]) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in made {
        ok(&db, &mut s, sql).await;
    }
    let mut wrong = Vec::new();
    for (role, sql, wanted) in cases {
        act_as(&mut s, (!role.is_empty()).then_some(role));
        let got = said(&db, &mut s, sql).await;
        if got != *wanted {
            wrong.push(format!("[{role}] {sql}\n   got    {got}\n   wanted {wanted}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Renamed and computed columns, the view's condition, `RETURNING`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_of_a_view_is_one_of_its_table() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v AS SELECT id, a AS x, a * 2 AS twice, b FROM t WHERE id < 100 AND a > 10",
        ],
        &[
            ("", "INSERT INTO v (id, x) VALUES (4, 40) RETURNING *", "4|40|80|tb; INSERT 0 1"),
            (
                "",
                "INSERT INTO v (id, x, b) SELECT id + 10, x, 'copy' FROM v WHERE id = 3 RETURNING id, twice, b AS told",
                "13|60|copy; INSERT 0 1",
            ),
            ("", "UPDATE v SET x = x + 1", "UPDATE 4"),
            ("", "UPDATE v SET x = twice WHERE b = 'y' RETURNING id, x, twice, old.x, new.x", "2|42|84|21|42; UPDATE 1"),
            ("", "UPDATE v AS w SET b = w.b || '!' WHERE w.id = 3 RETURNING w.*", "3|31|62|z!; UPDATE 1"),
            ("", "UPDATE v SET (x, b) = (5, DEFAULT) WHERE id = 3 RETURNING id, x, b", "3|5|NULL; UPDATE 1"),
            ("", "DELETE FROM v WHERE id = 1", "DELETE 0"),
            ("", "DELETE FROM v WHERE id > 3 RETURNING id", "13; 4; DELETE 2"),
            ("", "SELECT * FROM t ORDER BY id", "1|10|x; 2|42|y; 3|5|NULL; SELECT 3"),
            ("", "INSERT INTO v VALUES (7, 1) RETURNING id", "7; INSERT 0 1"),
            ("", "SELECT count(*) FROM v", "1; SELECT 1"),
            ("", "DELETE FROM v", "DELETE 1"),
            ("", "SELECT * FROM t ORDER BY id", "1|10|x; 3|5|NULL; 7|1|tb; SELECT 3"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_view_cannot_take_is_refused() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v AS SELECT id, a AS x, a * 2 AS twice FROM t",
            "CREATE VIEW d AS SELECT DISTINCT a FROM t",
            "CREATE VIEW g AS SELECT a, count(*) AS n FROM t GROUP BY a",
            "CREATE VIEW l AS SELECT id FROM t LIMIT 2",
            "CREATE VIEW j AS SELECT t.id FROM t JOIN t u ON u.id = t.id",
            "CREATE VIEW u AS SELECT id FROM t UNION ALL SELECT id FROM t",
            "CREATE VIEW w AS WITH q AS (SELECT 1) SELECT id FROM t",
            "CREATE VIEW wi AS SELECT id, row_number() OVER (ORDER BY id) AS n FROM t",
            "CREATE VIEW se AS SELECT id, generate_series(1, 2) AS n FROM t",
            "CREATE VIEW c AS SELECT a + 1 AS z FROM t",
            "CREATE VIEW ov AS SELECT n FROM g",
            "CREATE VIEW k AS SELECT 1 AS one",
        ],
        &[
            ("", "INSERT INTO v (id, twice) VALUES (9, 1)", "0A000 cannot insert into column \"twice\" of view \"v\""),
            ("", "UPDATE v SET twice = 1", "0A000 cannot update column \"twice\" of view \"v\""),
            ("", "INSERT INTO v (id, a) VALUES (9, 1)", "42703 column \"a\" of relation \"v\" does not exist"),
            ("", "UPDATE v SET a = 1", "42703 column \"a\" of relation \"v\" does not exist"),
            ("", "UPDATE v SET x = 1, x = 2", "42601 multiple assignments to same column \"x\""),
            ("", "INSERT INTO d VALUES (1)", "55000 cannot insert into view \"d\""),
            ("", "UPDATE g SET a = 1", "55000 cannot update view \"g\""),
            ("", "DELETE FROM l", "55000 cannot delete from view \"l\""),
            ("", "DELETE FROM j", "55000 cannot delete from view \"j\""),
            ("", "DELETE FROM u", "55000 cannot delete from view \"u\""),
            ("", "DELETE FROM w", "55000 cannot delete from view \"w\""),
            ("", "DELETE FROM wi", "55000 cannot delete from view \"wi\""),
            ("", "DELETE FROM se", "55000 cannot delete from view \"se\""),
            ("", "DELETE FROM ov", "55000 cannot delete from view \"g\""),
            ("", "DELETE FROM k", "55000 cannot delete from view \"k\""),
            ("", "INSERT INTO c VALUES (1)", "55000 cannot insert into view \"c\""),
            ("", "UPDATE c SET z = 1", "55000 cannot update view \"c\""),
            ("", "TRUNCATE v", "42809 \"v\" is not a table"),
            ("", "DELETE FROM c WHERE z = 11", "DELETE 1"),
            ("", "SELECT * FROM t ORDER BY id", "2|20|y; 3|30|z; SELECT 2"),
        ],
    )
    .await;
}

/// The view's default goes before the table's, and `DROP DEFAULT` gives the
/// table's back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_views_own_defaults_are_used() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v (k, x, told) AS SELECT id, a, b FROM t",
        ],
        &[
            ("", "INSERT INTO v (k) VALUES (4) RETURNING *", "4|NULL|tb; INSERT 0 1"),
            ("", "ALTER VIEW v ALTER COLUMN told SET DEFAULT 'vb'", "ALTER VIEW"),
            ("", "ALTER VIEW v ALTER x SET DEFAULT 7", "ALTER VIEW"),
            ("", "INSERT INTO v (k) VALUES (5) RETURNING *", "5|7|vb; INSERT 0 1"),
            ("", "INSERT INTO v VALUES (6, DEFAULT, DEFAULT), (7, 1, 'own') RETURNING *", "6|7|vb; 7|1|own; INSERT 0 2"),
            ("", "INSERT INTO t (id) VALUES (8) RETURNING *", "8|NULL|tb; INSERT 0 1"),
            ("", "UPDATE v SET told = DEFAULT WHERE k = 1 RETURNING told", "vb; UPDATE 1"),
            ("", "ALTER VIEW v RENAME COLUMN told TO say", "ALTER VIEW"),
            ("", "INSERT INTO v (k) VALUES (9) RETURNING say", "vb; INSERT 0 1"),
            ("", "CREATE OR REPLACE VIEW v (k, x, say) AS SELECT id, a, b FROM t WHERE id > 0", "CREATE VIEW"),
            ("", "INSERT INTO v (k) VALUES (10) RETURNING say", "vb; INSERT 0 1"),
            ("", "ALTER VIEW v ALTER say DROP DEFAULT", "ALTER VIEW"),
            ("", "INSERT INTO v (k) VALUES (11) RETURNING *", "11|7|tb; INSERT 0 1"),
            ("", "ALTER VIEW v ALTER say SET DEFAULT x", "0A000 cannot use column reference in DEFAULT expression"),
            ("", "ALTER VIEW v ALTER nope SET DEFAULT 1", "42703 column \"nope\" of relation \"v\" does not exist"),
            ("", "ALTER VIEW v ALTER x SET DEFAULT 'word'", "22P02 invalid input syntax for type integer: \"word\""),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upserts_and_joined_writes_reach_the_table() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v AS SELECT id AS k, a AS x FROM t WHERE id < 100",
            "CREATE TABLE o (id INT, n INT)",
            "INSERT INTO o VALUES (1, 100), (2, 200), (2000, 1)",
        ],
        &[
            ("", "INSERT INTO v VALUES (1, 5), (4, 5) ON CONFLICT DO NOTHING", "INSERT 0 1"),
            (
                "",
                "INSERT INTO v VALUES (1, 5), (5, 5) ON CONFLICT (k) DO UPDATE SET x = v.x + excluded.x RETURNING k, x",
                "1|15; 5|5; INSERT 0 2",
            ),
            ("", "INSERT INTO v AS w VALUES (1, 5) ON CONFLICT (k) DO UPDATE SET x = 0 WHERE w.x > 1000", "INSERT 0 0"),
            ("", "UPDATE v SET x = o.n FROM o WHERE o.id = v.k RETURNING v.k, v.x, o.n", "1|100|100; 2|200|200; UPDATE 2"),
            ("", "UPDATE v w SET x = w.x + o.n FROM o WHERE o.id = w.k AND w.k = 2 RETURNING w.x", "400; UPDATE 1"),
            ("", "DELETE FROM v USING o WHERE o.id = v.k AND o.n = 200 RETURNING v.*, o.n", "2|400|200; DELETE 1"),
            ("", "WITH gone AS (DELETE FROM v WHERE k = 3 RETURNING k, x) SELECT * FROM gone", "3|30; SELECT 1"),
            ("", "SELECT id, a FROM t ORDER BY id", "1|100; 4|5; 5|5; SELECT 3"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_over_a_view_and_over_a_partitioned_table() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW low AS SELECT id AS k, a, b FROM t WHERE id < 100",
            "CREATE VIEW high AS SELECT a AS y, k AS kk FROM low WHERE a > 10",
            "CREATE TABLE p (id INT, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
            "CREATE TABLE p_a PARTITION OF p FOR VALUES FROM (0) TO (50)",
            "CREATE TABLE p_b PARTITION OF p FOR VALUES FROM (50) TO (100)",
            "CREATE VIEW pv AS SELECT note, id FROM p WHERE id <> 7",
        ],
        &[
            ("", "INSERT INTO high VALUES (40, 4) RETURNING *", "40|4; INSERT 0 1"),
            ("", "UPDATE high SET y = y + 1 RETURNING kk, y", "2|21; 3|31; 4|41; UPDATE 3"),
            ("", "DELETE FROM high WHERE kk = 2", "DELETE 1"),
            ("", "UPDATE high SET y = 0 WHERE kk = 1", "UPDATE 0"),
            ("", "SELECT * FROM t ORDER BY id", "1|10|x; 3|31|z; 4|41|tb; SELECT 3"),
            ("", "INSERT INTO pv VALUES ('a', 1), ('b', 60), ('h', 7) RETURNING id", "1; 60; 7; INSERT 0 3"),
            ("", "UPDATE pv SET id = 61 WHERE id = 1 RETURNING *", "a|61; UPDATE 1"),
            ("", "UPDATE pv SET note = 'all'", "UPDATE 2"),
            ("", "DELETE FROM pv WHERE id = 60", "DELETE 1"),
            ("", "SELECT id, note FROM p ORDER BY id", "7|h; 61|all; SELECT 2"),
            ("", "SELECT id FROM p_b ORDER BY id", "61; SELECT 1"),
        ],
    )
    .await;
}

/// What stands in the partitions of `t`, after a row was moved through a view.
const IN_A: &str = "SELECT id, team, v FROM t_a ORDER BY id";
const IN_B: &str = "SELECT id, team, v FROM t_b ORDER BY id";

/// A partitioned table under row security whose policies let its rows be read
/// and changed, and no more; views of `own` over it, and of the writer's.
const MOVED: &[&str] = &[
    "CREATE ROLE own LOGIN PASSWORD 'pw'",
    "CREATE ROLE wr LOGIN PASSWORD 'pw'",
    "CREATE TABLE t (id INT, team TEXT, v INT, PRIMARY KEY (id, team)) PARTITION BY LIST (team)",
    "CREATE TABLE t_a PARTITION OF t FOR VALUES IN ('a')",
    "CREATE TABLE t_b PARTITION OF t FOR VALUES IN ('b')",
    "INSERT INTO t VALUES (1, 'a', 1), (2, 'a', 2), (3, 'a', 3), (4, 'a', 4), (5, 'b', 5)",
    "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY t_read ON t FOR SELECT USING (true)",
    "CREATE POLICY t_change ON t FOR UPDATE USING (true) WITH CHECK (v < 90)",
    "GRANT SELECT, INSERT, UPDATE, DELETE ON t TO own",
    "GRANT SELECT, UPDATE ON t TO wr",
    "CREATE VIEW plain AS SELECT * FROM t WHERE v < 50",
    "CREATE VIEW checked AS SELECT * FROM t WHERE v < 50 WITH CHECK OPTION",
    "CREATE VIEW asked WITH (security_invoker) AS SELECT * FROM t WHERE v < 50",
    "ALTER VIEW plain OWNER TO own",
    "ALTER VIEW checked OWNER TO own",
    "GRANT SELECT, INSERT, UPDATE ON plain TO wr",
    "GRANT SELECT, INSERT, UPDATE ON checked TO wr",
    "GRANT SELECT, INSERT, UPDATE ON asked TO wr",
];

/// A row that changes its partition is asked what an `UPDATE` is, and the
/// policies for an `INSERT` and a `DELETE` have no say in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_moved_to_another_partition_through_a_view_is_an_update() {
    // With no policy for either, with one for INSERT alone, and with one for
    // DELETE alone: the same answers.
    for more in [None, Some("CREATE POLICY t_add ON t FOR INSERT WITH CHECK (true)"), Some("CREATE POLICY t_go ON t FOR DELETE USING (true)")] {
        let made: Vec<&str> = MOVED.iter().copied().chain(more).collect();
        check(
            &made,
            &[
                ("wr", "UPDATE plain SET team = 'b' WHERE id = 1 RETURNING id, team", "1|b; UPDATE 1"),
                ("", IN_A, "2|a|2; 3|a|3; 4|a|4; SELECT 3"),
                ("", IN_B, "1|b|1; 5|b|5; SELECT 2"),
                // Past the view's condition, which it does not check.
                ("wr", "UPDATE plain SET team = 'b', v = 70 WHERE id = 2", "UPDATE 1"),
                ("wr", "UPDATE plain SET team = 'b', v = 95 WHERE id = 3", "42501 new row violates row-level security policy for table \"t\""),
                ("wr", "UPDATE checked SET team = 'b', v = 70 WHERE id = 3", "44000 new row violates check option for view \"checked\""),
                ("", IN_A, "3|a|3; 4|a|4; SELECT 2"),
                ("wr", "UPDATE checked SET team = 'b' WHERE id = 3", "UPDATE 1"),
                ("wr", "UPDATE asked SET team = 'b' WHERE id = 4", "UPDATE 1"),
                ("", IN_A, "SELECT 0"),
                ("", IN_B, "1|b|1; 2|b|70; 3|b|3; 4|b|4; 5|b|5; SELECT 5"),
                // Two at once, each the other way.
                ("wr", "UPDATE checked SET team = 'a' WHERE id IN (3, 5)", "UPDATE 2"),
                ("wr", "UPDATE checked SET team = CASE team WHEN 'a' THEN 'b' ELSE 'a' END WHERE id IN (1, 3)", "UPDATE 2"),
                ("", IN_A, "1|a|1; 5|a|5; SELECT 2"),
                ("", IN_B, "2|b|70; 3|b|3; 4|b|4; SELECT 3"),
            ],
        )
        .await;
    }
}

/// A refusal names the table whose policies they are, not the partition the
/// row would go to; a partition with its own, written by its name, is named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_tables_policies_refuse_in_its_name() {
    const NEW: &str = "42501 new row violates row-level security policy for table \"t\"";
    const THERE: &str = "42501 new row violates row-level security policy (USING expression) for table \"t\"";
    let more = [
        "CREATE POLICY t_add ON t FOR INSERT WITH CHECK (v < 90)",
        "GRANT INSERT ON t TO wr",
        "ALTER TABLE t_a ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own_one ON t_a USING (v < 80)",
        "GRANT ALL ON t_a TO wr",
    ];
    let made: Vec<&str> = MOVED.iter().copied().chain(more).collect();
    check(
        &made,
        &[
            ("wr", "INSERT INTO t VALUES (9, 'a', 95)", NEW),
            ("wr", "INSERT INTO t VALUES (9, 'b', 95)", NEW),
            ("wr", "INSERT INTO plain VALUES (9, 'b', 95)", NEW),
            ("wr", "UPDATE t SET v = 95 WHERE id = 3", NEW),
            ("wr", "UPDATE t SET v = 95", NEW),
            ("wr", "UPDATE t SET team = 'b', v = 95 WHERE id = 3", NEW),
            ("wr", "INSERT INTO t VALUES (3, 'a', 5) ON CONFLICT (id, team) DO UPDATE SET v = 95", NEW),
            ("wr", "INSERT INTO t_a VALUES (9, 'a', 95)", "42501 new row violates row-level security policy for table \"t_a\""),
            ("", "DROP POLICY t_change ON t", "DROP POLICY"),
            ("", "CREATE POLICY t_change ON t FOR UPDATE USING (v < 3)", "CREATE POLICY"),
            ("wr", "INSERT INTO t VALUES (3, 'a', 5) ON CONFLICT (id, team) DO UPDATE SET v = 1", THERE),
        ],
    )
    .await;
}

/// The same where the partitions have triggers, which write a row at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_moved_through_a_view_past_triggers_is_one_row() {
    let triggers = [
        "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN coalesce(new, old); END $$",
        "CREATE TRIGGER a_first BEFORE INSERT OR UPDATE OR DELETE ON t_a FOR EACH ROW EXECUTE FUNCTION same()",
        "CREATE TRIGGER b_first BEFORE INSERT OR UPDATE OR DELETE ON t_b FOR EACH ROW EXECUTE FUNCTION same()",
    ];
    let made: Vec<&str> = MOVED.iter().copied().chain(triggers).collect();
    check(
        &made,
        &[
            ("wr", "UPDATE plain SET team = 'b' WHERE id = 1", "UPDATE 1"),
            ("wr", "UPDATE plain SET team = 'b', v = 70 WHERE id = 2", "UPDATE 1"),
            ("wr", "UPDATE checked SET team = 'b' WHERE id = 3", "UPDATE 1"),
            ("wr", "UPDATE asked SET team = 'b' WHERE id = 4", "UPDATE 1"),
            ("", IN_A, "SELECT 0"),
            ("", IN_B, "1|b|1; 2|b|70; 3|b|3; 4|b|4; 5|b|5; SELECT 5"),
        ],
    )
    .await;
}

/// `MERGE` moves a row as an `UPDATE` does; `ON CONFLICT DO UPDATE` moves
/// none, and the row stays as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_through_a_view_moves_a_row_and_an_upsert_does_not() {
    check(
        MOVED,
        &[
            (
                "wr",
                "MERGE INTO checked USING (VALUES (1)) AS s(id) ON checked.id = s.id WHEN MATCHED THEN UPDATE SET team = 'b'",
                "MERGE 1",
            ),
            ("wr", "MERGE INTO asked USING (VALUES (2)) AS s(id) ON asked.id = s.id WHEN MATCHED THEN UPDATE SET team = 'b'", "MERGE 1"),
            ("", IN_A, "3|a|3; 4|a|4; SELECT 2"),
            ("", IN_B, "1|b|1; 2|b|2; 5|b|5; SELECT 3"),
        ],
    )
    .await;

    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in MOVED.iter().copied().chain(["CREATE POLICY t_add ON t FOR INSERT WITH CHECK (true)"]) {
        ok(&db, &mut s, sql).await;
    }
    for view in ["plain", "checked", "asked"] {
        act_as(&mut s, None);
        ok(&db, &mut s, "GRANT INSERT ON t TO wr").await;
        act_as(&mut s, Some("wr"));
        let sql = format!("INSERT INTO {view} VALUES (5, 'b', 9) ON CONFLICT (id, team) DO UPDATE SET team = 'a'");
        let refused = said(&db, &mut s, &sql).await;
        assert!(refused.starts_with("23514 ") || refused.starts_with("0A000 "), "{view}: {refused}");
        act_as(&mut s, None);
        assert_eq!(said(&db, &mut s, IN_B).await, "5|b|5; SELECT 1", "{view}");
        assert_eq!(said(&db, &mut s, IN_A).await, "1|a|1; 2|a|2; 3|a|3; 4|a|4; SELECT 4", "{view}");
    }
}

/// Every pair: the writer's right on the view, the owner's on the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_writer_needs_the_view_and_its_owner_the_table() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "ALTER TABLE t OWNER TO ot",
            "CREATE VIEW v AS SELECT id, a FROM t",
            "ALTER VIEW v OWNER TO own",
        ],
        &[
            ("wr", "INSERT INTO v VALUES (5, 5)", "42501 permission denied for view v"),
            ("wr", "UPDATE v SET a = 1", "42501 permission denied for view v"),
            ("wr", "DELETE FROM v", "42501 permission denied for view v"),
            ("", "GRANT INSERT, UPDATE, DELETE, SELECT ON t TO wr", "GRANT"),
            ("wr", "INSERT INTO v VALUES (5, 5)", "42501 permission denied for view v"),
            ("wr", "UPDATE v SET a = 1 WHERE id = 1", "42501 permission denied for view v"),
            ("wr", "DELETE FROM v WHERE id = 1", "42501 permission denied for view v"),
            ("", "REVOKE ALL ON t FROM wr", "REVOKE"),
            ("", "GRANT INSERT, UPDATE, DELETE, SELECT ON v TO wr", "GRANT"),
            ("wr", "INSERT INTO v VALUES (5, 5)", "42501 permission denied for table t"),
            ("wr", "UPDATE v SET a = 1", "42501 permission denied for table t"),
            ("wr", "DELETE FROM v", "42501 permission denied for table t"),
            ("", "GRANT SELECT ON t TO own", "GRANT"),
            ("wr", "INSERT INTO v VALUES (5, 5)", "42501 permission denied for table t"),
            ("wr", "UPDATE v SET a = 1", "42501 permission denied for table t"),
            ("wr", "DELETE FROM v", "42501 permission denied for table t"),
            ("", "GRANT INSERT ON t TO own", "GRANT"),
            ("wr", "INSERT INTO v VALUES (5, 5)", "INSERT 0 1"),
            ("wr", "UPDATE v SET a = 1", "42501 permission denied for table t"),
            ("wr", "DELETE FROM v", "42501 permission denied for table t"),
            ("", "GRANT UPDATE ON t TO own", "GRANT"),
            ("wr", "UPDATE v SET a = 1 WHERE id = 1", "UPDATE 1"),
            ("wr", "DELETE FROM v", "42501 permission denied for table t"),
            ("", "GRANT DELETE ON t TO own", "GRANT"),
            ("wr", "DELETE FROM v WHERE id = 1 RETURNING a", "1; DELETE 1"),
            ("", "REVOKE INSERT ON t FROM own", "REVOKE"),
            ("", "INSERT INTO v VALUES (6, 6)", "42501 permission denied for table t"),
            ("", "REVOKE SELECT ON v FROM wr", "REVOKE"),
            ("wr", "UPDATE v SET a = 1", "UPDATE 3"),
            ("wr", "UPDATE v SET a = 1 WHERE id = 2", "42501 permission denied for view v"),
            ("wr", "DELETE FROM v WHERE id = 2", "42501 permission denied for view v"),
            ("wr", "UPDATE v SET a = 1 RETURNING a", "42501 permission denied for view v"),
            ("", "SELECT * FROM t ORDER BY id", "2|1|y; 3|1|z; 5|1|tb; SELECT 3"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn column_rights_are_asked_on_both_sides() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "ALTER TABLE t OWNER TO ot",
            "CREATE VIEW v AS SELECT id, a AS x, b FROM t",
            "ALTER VIEW v OWNER TO own",
            "GRANT SELECT ON t TO own",
            "GRANT UPDATE (a), INSERT (id, a) ON t TO own",
            "GRANT SELECT ON v TO wr",
            "GRANT UPDATE (x, b), INSERT (id, x, b) ON v TO wr",
        ],
        &[
            ("wr", "UPDATE v SET x = 1 WHERE id = 1", "UPDATE 1"),
            ("wr", "UPDATE v SET b = 'n' WHERE id = 1", "42501 permission denied for table t"),
            ("wr", "UPDATE v SET id = 9 WHERE id = 1", "42501 permission denied for view v"),
            ("wr", "INSERT INTO v (id, x) VALUES (4, 4)", "INSERT 0 1"),
            ("wr", "INSERT INTO v (id, b) VALUES (5, 'n')", "42501 permission denied for table t"),
            ("", "REVOKE UPDATE (x) ON v FROM wr", "REVOKE"),
            ("wr", "UPDATE v SET x = 2 WHERE id = 1", "42501 permission denied for view v"),
            ("", "SELECT * FROM t ORDER BY id", "1|1|x; 2|20|y; 3|30|z; 4|4|tb; SELECT 4"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invokers_view_asks_the_writer_himself() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v WITH (security_invoker = true) AS SELECT id, a FROM t",
            "ALTER VIEW v OWNER TO own",
            "GRANT ALL ON v TO wr",
            "GRANT ALL ON t TO own",
        ],
        &[
            ("wr", "INSERT INTO v VALUES (5, 5)", "42501 permission denied for table t"),
            ("wr", "UPDATE v SET a = 1", "42501 permission denied for table t"),
            ("wr", "DELETE FROM v", "42501 permission denied for table t"),
            ("", "GRANT SELECT, UPDATE ON t TO wr", "GRANT"),
            ("", "REVOKE ALL ON t FROM own", "REVOKE"),
            ("wr", "UPDATE v SET a = 1 WHERE id = 1 RETURNING a", "1; UPDATE 1"),
            ("wr", "DELETE FROM v WHERE id = 1", "42501 permission denied for table t"),
            ("", "SELECT * FROM t ORDER BY id", "1|1|x; 2|20|y; 3|30|z; SELECT 3"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_over_a_view_asks_each_owner() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW low AS SELECT id, a FROM t",
            "ALTER VIEW low OWNER TO ot",
            "CREATE VIEW high AS SELECT id, a FROM low",
            "ALTER VIEW high OWNER TO own",
            "GRANT ALL ON high TO wr",
        ],
        &[
            ("wr", "UPDATE high SET a = 1 WHERE id = 1", "42501 permission denied for view low"),
            ("", "GRANT ALL ON low TO own", "GRANT"),
            ("wr", "UPDATE high SET a = 1 WHERE id = 1", "42501 permission denied for table t"),
            ("", "GRANT ALL ON t TO own", "GRANT"),
            ("wr", "UPDATE high SET a = 1 WHERE id = 1", "42501 permission denied for table t"),
            ("", "GRANT ALL ON t TO ot", "GRANT"),
            ("", "REVOKE ALL ON t FROM own", "REVOKE"),
            ("wr", "UPDATE high SET a = 1 WHERE id = 1", "UPDATE 1"),
            ("", "CREATE VIEW mine AS SELECT id FROM low", "CREATE VIEW"),
            ("", "SELECT id FROM mine ORDER BY id", "1; 2; 3; SELECT 3"),
            ("", "REVOKE SELECT ON t FROM ot", "REVOKE"),
            ("", "SELECT * FROM mine", "42501 permission denied for table t"),
            ("", "SELECT * FROM high", "42501 permission denied for table t"),
            ("", "UPDATE high SET a = 2 WHERE id = 1", "42501 permission denied for table t"),
            ("", "SELECT * FROM t ORDER BY id", "1|1|x; 2|20|y; 3|30|z; SELECT 3"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tables_policies_are_those_of_the_views_owner() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "ALTER TABLE t ADD COLUMN who TEXT",
            "UPDATE t SET who = CASE WHEN id = 2 THEN 'wr' ELSE 'own' END",
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON t USING (who = current_user)",
            "GRANT ALL ON t TO own, wr",
            "CREATE VIEW v AS SELECT id, a, who FROM t",
            "ALTER VIEW v OWNER TO own",
            "GRANT ALL ON v TO wr",
            "CREATE VIEW i WITH (security_invoker = true) AS SELECT id, a, who FROM t",
            "ALTER VIEW i OWNER TO own",
            "GRANT ALL ON i TO wr",
        ],
        &[
            ("wr", "UPDATE v SET a = a + 1 RETURNING id", "2; UPDATE 1"),
            ("wr", "INSERT INTO v VALUES (6, 6, 'own')", "42501 new row violates row-level security policy for table \"t\""),
            ("wr", "INSERT INTO v VALUES (6, 6, 'wr')", "INSERT 0 1"),
            ("wr", "DELETE FROM v WHERE id = 6", "DELETE 1"),
            ("wr", "UPDATE i SET a = 1 RETURNING id", "2; UPDATE 1"),
            ("wr", "INSERT INTO i VALUES (5, 5, 'own')", "42501 new row violates row-level security policy for table \"t\""),
            ("wr", "INSERT INTO i VALUES (5, 5, 'wr') RETURNING id", "5; INSERT 0 1"),
            ("wr", "DELETE FROM i RETURNING id", "2; 5; DELETE 2"),
            ("wr", "SELECT id FROM t ORDER BY id", "SELECT 0"),
            ("", "SELECT id, a FROM t ORDER BY id", "1|10; 3|30; SELECT 2"),
        ],
    )
    .await;
}

/// The rows are those the view's owner may write, whoever writes; the
/// writer's own where the view is `security_invoker`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_for_a_role_is_that_roles_through_a_view() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY po ON t TO own USING (id = 1) WITH CHECK (a < 100)",
            "CREATE POLICY pw ON t TO wr USING (id = 2) WITH CHECK (a < 1000)",
            "GRANT ALL ON t TO own, wr",
            "CREATE VIEW v AS SELECT id, a FROM t",
            "ALTER VIEW v OWNER TO own",
            "GRANT ALL ON v TO wr",
            "CREATE VIEW i WITH (security_invoker = true) AS SELECT id, a FROM t",
            "ALTER VIEW i OWNER TO own",
            "GRANT ALL ON i TO wr",
            "CREATE VIEW oi AS SELECT id, a FROM i",
            "ALTER VIEW oi OWNER TO own",
            "GRANT ALL ON oi TO wr",
            "CREATE VIEW io WITH (security_invoker = true) AS SELECT id, a FROM v",
            "ALTER VIEW io OWNER TO ot",
            "GRANT ALL ON io TO wr",
        ],
        &[
            ("wr", "UPDATE v SET a = 11 RETURNING id", "1; UPDATE 1"),
            ("wr", "UPDATE v SET a = 500", "42501 new row violates row-level security policy for table \"t\""),
            ("wr", "UPDATE i SET a = 500 RETURNING id", "2; UPDATE 1"),
            ("wr", "UPDATE i SET a = 5000", "42501 new row violates row-level security policy for table \"t\""),
            ("wr", "UPDATE oi SET a = 12 RETURNING id", "2; UPDATE 1"),
            ("wr", "UPDATE oi SET a = 501", "UPDATE 1"),
            ("wr", "UPDATE io SET a = 13 RETURNING id", "1; UPDATE 1"),
            ("wr", "UPDATE io SET a = 501", "42501 new row violates row-level security policy for table \"t\""),
            ("wr", "INSERT INTO v VALUES (4, 500)", "42501 new row violates row-level security policy for table \"t\""),
            ("wr", "INSERT INTO i VALUES (4, 500)", "INSERT 0 1"),
            ("", "UPDATE v SET a = 14 RETURNING id", "1; UPDATE 1"),
            ("", "UPDATE v SET a = 500", "42501 new row violates row-level security policy for table \"t\""),
            ("", "UPDATE i SET a = 5000 WHERE id = 3 RETURNING id", "3; UPDATE 1"),
            ("", "SELECT id, a FROM t ORDER BY id", "1|14; 2|501; 3|5000; 4|500; SELECT 4"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policies_of_each_verb_hold_a_write_through_a_view() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE d (id INT PRIMARY KEY, a INT)",
            "INSERT INTO d SELECT g, g FROM generate_series(1, 20) g",
            "ALTER TABLE d OWNER TO own",
            "ALTER TABLE d ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE d FORCE ROW LEVEL SECURITY",
            "CREATE POLICY s ON d FOR SELECT USING (id < 10)",
            "CREATE POLICY x ON d FOR DELETE USING (true)",
            "CREATE POLICY u ON d FOR UPDATE USING (true) WITH CHECK (a < 1000)",
            "CREATE POLICY i ON d FOR INSERT WITH CHECK (a < 500)",
            "CREATE VIEW v AS SELECT id, a FROM d WHERE id < 18",
            "ALTER VIEW v OWNER TO own",
            "GRANT ALL ON v TO wr",
        ],
        &[
            ("wr", "UPDATE v SET a = 2000 WHERE id = 1", "42501 new row violates row-level security policy for table \"d\""),
            ("wr", "INSERT INTO v VALUES (50, 1)", "INSERT 0 1"),
            ("wr", "INSERT INTO v VALUES (51, 1) RETURNING id", "42501 new row violates row-level security policy for table \"d\""),
            ("wr", "INSERT INTO v VALUES (51, 600)", "42501 new row violates row-level security policy for table \"d\""),
            ("wr", "INSERT INTO v VALUES (1, 7) ON CONFLICT (id) DO UPDATE SET a = excluded.a", "INSERT 0 1"),
            (
                "wr",
                "INSERT INTO v VALUES (12, 7) ON CONFLICT (id) DO UPDATE SET a = excluded.a",
                "42501 new row violates row-level security policy for table \"d\"",
            ),
            ("wr", "UPDATE v SET a = 5 WHERE id > 0", "UPDATE 9"),
            ("wr", "UPDATE v SET a = 6", "UPDATE 17"),
            ("wr", "DELETE FROM v WHERE id > 0", "DELETE 9"),
            ("wr", "DELETE FROM v", "DELETE 8"),
            ("wr", "SELECT count(*) FROM v", "0; SELECT 1"),
            ("", "SELECT id, a FROM d ORDER BY id", "18|18; 19|19; 20|20; 50|1; SELECT 4"),
        ],
    )
    .await;
}

/// Local, cascaded, from a view above, and changed later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_check_option_holds_new_rows() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW low AS SELECT id, a FROM t WHERE id < 100",
            "CREATE VIEW loc AS SELECT id, a FROM low WHERE a < 50 WITH LOCAL CHECK OPTION",
            "CREATE VIEW cas AS SELECT id, a FROM low WHERE a < 50 WITH CHECK OPTION",
            "CREATE VIEW top AS SELECT id AS k, a AS x FROM cas WHERE id <> 9",
        ],
        &[
            ("", "INSERT INTO loc VALUES (4, 60)", "44000 new row violates check option for view \"loc\""),
            ("", "INSERT INTO loc VALUES (400, 1) RETURNING id", "400; INSERT 0 1"),
            ("", "INSERT INTO cas VALUES (401, 1)", "44000 new row violates check option for view \"low\""),
            ("", "INSERT INTO cas VALUES (5, 60)", "44000 new row violates check option for view \"cas\""),
            ("", "INSERT INTO cas VALUES (5, 40)", "INSERT 0 1"),
            ("", "UPDATE cas SET a = 70 WHERE id = 5", "44000 new row violates check option for view \"cas\""),
            ("", "UPDATE cas SET a = NULL WHERE id = 5", "44000 new row violates check option for view \"cas\""),
            ("", "UPDATE cas SET a = 41 WHERE id = 5", "UPDATE 1"),
            ("", "INSERT INTO top VALUES (402, 1)", "44000 new row violates check option for view \"low\""),
            ("", "INSERT INTO top VALUES (9, 1)", "INSERT 0 1"),
            ("", "UPDATE top SET x = 90 WHERE k = 1", "44000 new row violates check option for view \"cas\""),
            (
                "",
                "INSERT INTO cas VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = 99",
                "44000 new row violates check option for view \"cas\"",
            ),
            ("", "INSERT INTO cas VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = 11", "INSERT 0 1"),
            ("", "ALTER VIEW cas RESET (check_option)", "ALTER VIEW"),
            ("", "INSERT INTO cas VALUES (403, 60)", "INSERT 0 1"),
            ("", "ALTER VIEW cas SET (check_option = cascaded)", "ALTER VIEW"),
            ("", "INSERT INTO cas VALUES (404, 6)", "44000 new row violates check option for view \"low\""),
            ("", "ALTER VIEW cas SET (check_option = maybe)", "22023 invalid value for enum option \"check_option\": maybe"),
            (
                "",
                "CREATE VIEW bad AS SELECT DISTINCT a FROM t WITH CHECK OPTION",
                "0A000 WITH CHECK OPTION is supported only on automatically updatable views",
            ),
            ("", "CREATE OR REPLACE VIEW cas AS SELECT id, a FROM low WHERE a < 50", "CREATE VIEW"),
            ("", "INSERT INTO cas VALUES (405, 60)", "INSERT 0 1"),
            ("", "SELECT id, a FROM t ORDER BY id", "1|11; 2|20; 3|30; 5|41; 9|1; 400|1; 403|60; 405|60; SELECT 8"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_into_a_view() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v AS SELECT id AS k, a AS x FROM t WHERE id < 100 WITH CHECK OPTION",
            "CREATE TABLE s (k INT, x INT)",
            "INSERT INTO s VALUES (1, 100), (2, 0), (7, 70), (300, 1)",
            "CREATE VIEW g AS SELECT a, count(*) AS n FROM t GROUP BY a",
        ],
        &[
            (
                "",
                "MERGE INTO v USING s ON s.k = v.k WHEN MATCHED AND s.x = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET x = s.x WHEN NOT MATCHED AND s.k < 100 THEN INSERT (k, x) VALUES (s.k, s.x)",
                "MERGE 3",
            ),
            ("", "SELECT id, a, b FROM t ORDER BY id", "1|100|x; 3|30|z; 7|70|tb; SELECT 3"),
            (
                "",
                "MERGE INTO v USING s ON s.k = v.k WHEN NOT MATCHED THEN INSERT (k, x) VALUES (s.k, s.x)",
                "44000 new row violates check option for view \"v\"",
            ),
            (
                "",
                "MERGE INTO v USING s ON s.k = v.k WHEN MATCHED THEN DO NOTHING WHEN NOT MATCHED BY SOURCE THEN UPDATE SET x = -1",
                "MERGE 1",
            ),
            ("", "MERGE INTO g USING s ON s.k = g.a WHEN MATCHED THEN DELETE", "55000 cannot delete from view \"g\""),
            ("", "GRANT SELECT ON s TO wr", "GRANT"),
            ("", "GRANT SELECT, UPDATE ON v TO wr", "GRANT"),
            ("wr", "MERGE INTO v USING s ON s.k = v.k WHEN MATCHED THEN DELETE", "42501 permission denied for view v"),
            ("wr", "MERGE INTO v USING s ON s.k = v.k AND s.k = 7 WHEN MATCHED THEN UPDATE SET x = 8", "MERGE 1"),
            ("", "SELECT id, a, b FROM t ORDER BY id", "1|100|x; 3|-1|z; 7|8|tb; SELECT 3"),
        ],
    )
    .await;
}

/// The views under the one written show the columns under other names, two of
/// them each under the other's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_check_option_reads_the_columns_of_its_own_view() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)",
            "INSERT INTO t VALUES (1, 10, 100)",
            "CREATE VIEW low AS SELECT id AS k, a AS b, b AS a, a + b AS total FROM t WHERE a > 0",
            "CREATE VIEW top AS SELECT k AS n, a AS p, b AS q FROM low WHERE a > 50 AND b < 50 WITH CHECK OPTION",
            "CREATE VIEW sums AS SELECT k, a, b FROM low WHERE total < 200 WITH LOCAL CHECK OPTION",
            "CREATE VIEW plain AS SELECT k, a, b FROM low WHERE a > 50",
            "CREATE TABLE base (id INT, a INT)",
            "CREATE VIEW byt AS SELECT id AS k, a AS id FROM base",
            "CREATE FUNCTION put() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN INSERT INTO base VALUES (NEW.k, NEW.id); RETURN NEW; END'",
            "CREATE TRIGGER put INSTEAD OF INSERT ON byt FOR EACH ROW EXECUTE FUNCTION put()",
            "CREATE VIEW over_it AS SELECT k AS one, id AS two FROM byt WHERE k < id WITH CHECK OPTION",
        ],
        &[
            ("", "INSERT INTO top VALUES (2, 60, 20) RETURNING *", "2|60|20; INSERT 0 1"),
            ("", "INSERT INTO top VALUES (3, 20, 60)", "44000 new row violates check option for view \"top\""),
            ("", "INSERT INTO top VALUES (3, 60, -1)", "44000 new row violates check option for view \"low\""),
            ("", "UPDATE top SET q = 60 WHERE n = 1", "44000 new row violates check option for view \"top\""),
            ("", "UPDATE top SET p = 51, q = 49 WHERE n = 1 RETURNING *", "1|51|49; UPDATE 1"),
            ("", "INSERT INTO sums VALUES (4, 150, 60)", "44000 new row violates check option for view \"sums\""),
            ("", "INSERT INTO sums VALUES (4, 150, 40)", "INSERT 0 1"),
            ("", "INSERT INTO plain VALUES (5, 10, 90)", "INSERT 0 1"),
            (
                "",
                "INSERT INTO plain VALUES (5, 11, 91) ON CONFLICT (k) DO UPDATE SET a = 1",
                "55000 conflicting row is not visible through view \"plain\"",
            ),
            ("", "INSERT INTO plain VALUES (4, 0, 0) ON CONFLICT (k) DO UPDATE SET a = plain.a + 1 RETURNING *", "4|151|40; INSERT 0 1"),
            ("", "SELECT * FROM t ORDER BY id", "1|49|51; 2|20|60; 4|40|151; 5|90|10; SELECT 4"),
            ("", "INSERT INTO over_it VALUES (1, 2)", "INSERT 0 1"),
            ("", "INSERT INTO over_it VALUES (2, 1)", "44000 new row violates check option for view \"over_it\""),
            ("", "SELECT * FROM base", "1|2; SELECT 1"),
        ],
    )
    .await;
}

/// The rows a trigger returned none for are not counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn instead_of_triggers_write_a_view() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE TABLE log (n SERIAL, what TEXT)",
            "CREATE VIEW v AS SELECT id AS a, count(*) AS c, max(b) AS m FROM t GROUP BY id",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF tg_op = 'INSERT' THEN INSERT INTO log (what) VALUES ('INSERT ' || new.a); ELSE INSERT INTO log (what) VALUES (tg_op || ' ' || old.a); END IF; IF tg_op = 'DELETE' THEN IF old.a = 2 THEN RETURN NULL; END IF; RETURN old; END IF; IF new.a = 99 THEN RETURN NULL; END IF; new.m := lower(tg_op); RETURN new; END $$",
        ],
        &[
            ("", "INSERT INTO v (a) VALUES (5)", "55000 cannot insert into view \"v\""),
            ("", "DELETE FROM v", "55000 cannot delete from view \"v\""),
            ("", "CREATE TRIGGER tr INSTEAD OF INSERT OR UPDATE OR DELETE ON v FOR EACH ROW EXECUTE FUNCTION itf()", "CREATE TRIGGER"),
            ("", "INSERT INTO v (a) VALUES (5), (99), (6) RETURNING *", "5|NULL|insert; 6|NULL|insert; INSERT 0 2"),
            ("", "INSERT INTO v (a, c) SELECT id, id FROM t", "INSERT 0 3"),
            ("", "UPDATE v SET c = a + 10 WHERE a > 1 RETURNING a, c, m, old.c, new.c", "2|12|update|1|12; 3|13|update|1|13; UPDATE 2"),
            ("", "UPDATE v SET a = 99 WHERE a = 1", "UPDATE 0"),
            ("", "DELETE FROM v RETURNING *", "1|1|x; 3|1|z; DELETE 2"),
            (
                "",
                "INSERT INTO v (a) VALUES (5) ON CONFLICT (a) DO UPDATE SET c = 1",
                "42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification",
            ),
            ("", "UPDATE v SET nope = 1", "42703 column \"nope\" of relation \"v\" does not exist"),
            (
                "",
                "SELECT what FROM log ORDER BY what",
                "DELETE 1; DELETE 2; DELETE 3; INSERT 1; INSERT 2; INSERT 3; INSERT 5; INSERT 6; INSERT 99; UPDATE 1; UPDATE 2; UPDATE 3; SELECT 12",
            ),
            (
                "",
                "MERGE INTO v USING t ON t.id = v.a WHEN MATCHED AND t.id = 3 THEN UPDATE SET c = 0 WHEN MATCHED THEN DELETE",
                "MERGE 2",
            ),
            ("", "SELECT count(*) FROM log", "15; SELECT 1"),
            ("", "SELECT * FROM t ORDER BY id", "1|10|x; 2|20|y; 3|30|z; SELECT 3"),
            ("", "DROP TRIGGER tr ON v", "DROP TRIGGER"),
            ("", "INSERT INTO v (a) VALUES (5)", "55000 cannot insert into view \"v\""),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn instead_of_triggers_are_a_views_alone() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE TABLE log (n SERIAL, what TEXT)",
            "CREATE VIEW v AS SELECT id AS a, b AS m FROM t",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF tg_op = 'INSERT' THEN INSERT INTO log (what) VALUES ('INSERT ' || new.a); ELSE INSERT INTO log (what) VALUES (tg_op || ' ' || old.a); END IF; IF tg_op = 'DELETE' THEN IF old.a = 2 THEN RETURN NULL; END IF; RETURN old; END IF; IF new.a = 99 THEN RETURN NULL; END IF; new.m := lower(tg_op); RETURN new; END $$",
        ],
        &[
            ("", "CREATE TRIGGER x INSTEAD OF INSERT ON t FOR EACH ROW EXECUTE FUNCTION itf()", "42809 \"t\" is a table"),
            ("", "CREATE TRIGGER x BEFORE INSERT ON v FOR EACH ROW EXECUTE FUNCTION itf()", "42809 \"v\" is a view"),
            (
                "",
                "CREATE TRIGGER x INSTEAD OF INSERT ON v FOR EACH STATEMENT EXECUTE FUNCTION itf()",
                "0A000 INSTEAD OF triggers must be FOR EACH ROW",
            ),
            (
                "",
                "CREATE TRIGGER x INSTEAD OF INSERT ON v FOR EACH ROW WHEN (new.a > 1) EXECUTE FUNCTION itf()",
                "0A000 INSTEAD OF triggers cannot have WHEN conditions",
            ),
            (
                "",
                "CREATE TRIGGER x INSTEAD OF UPDATE OF a ON v FOR EACH ROW EXECUTE FUNCTION itf()",
                "0A000 INSTEAD OF triggers cannot have column lists",
            ),
            ("", "CREATE TRIGGER x INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION itf()", "CREATE TRIGGER"),
            (
                "",
                "CREATE TRIGGER x INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION itf()",
                "42710 trigger \"x\" for relation \"v\" already exists",
            ),
            ("", "INSERT INTO v VALUES (9, 'q') RETURNING m", "insert; INSERT 0 1"),
            ("", "UPDATE v SET m = 'set' WHERE a = 1 RETURNING *", "1|set; UPDATE 1"),
            ("", "SELECT what FROM log", "INSERT 9; SELECT 1"),
            ("", "ALTER TRIGGER x ON v RENAME TO y", "ALTER TRIGGER"),
            ("", "SELECT count(*) FROM pg_trigger WHERE tgname = 'y'", "1; SELECT 1"),
            ("", "ALTER TRIGGER y ON v RENAME TO x", "ALTER TRIGGER"),
            ("", "DROP VIEW v", "DROP VIEW"),
            ("", "SELECT count(*) FROM pg_trigger WHERE tgname = 'x'", "0; SELECT 1"),
            ("", "SELECT * FROM t ORDER BY id", "1|10|set; 2|20|y; 3|30|z; SELECT 3"),
        ],
    )
    .await;
}

/// What such a write reads beside the view has the policies of who writes, or
/// of the owner of the view that reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_write_by_triggers_reads_is_held_to_policies() {
    check(
        &[
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
            "INSERT INTO t VALUES (1, 10), (2, 20)",
            "CREATE TABLE s (id INT PRIMARY KEY, n INT)",
            "INSERT INTO s VALUES (1, 100), (2, 200), (3, 300)",
            "ALTER TABLE s ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON s USING (id <> 2)",
            "GRANT SELECT ON s TO wr",
            "CREATE VIEW v AS SELECT id, a FROM t",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF tg_op = 'DELETE' THEN RETURN old; END IF; RETURN new; END $$",
            "CREATE TRIGGER tr INSTEAD OF INSERT OR UPDATE OR DELETE ON v FOR EACH ROW EXECUTE FUNCTION itf()",
            "GRANT ALL ON v TO wr",
            "CREATE VIEW sv WITH (security_invoker = true) AS SELECT id, n FROM s",
            "CREATE VIEW so AS SELECT id, n FROM s",
            "GRANT SELECT ON sv, so TO wr",
        ],
        &[
            ("wr", "INSERT INTO v SELECT id, n FROM s RETURNING *", "1|100; 3|300; INSERT 0 2"),
            ("wr", "INSERT INTO v SELECT id, n FROM sv RETURNING *", "1|100; 3|300; INSERT 0 2"),
            ("wr", "INSERT INTO v SELECT id, n FROM so RETURNING *", "1|100; 2|200; 3|300; INSERT 0 3"),
            ("wr", "WITH w AS (SELECT id, n FROM s) INSERT INTO v SELECT * FROM w RETURNING *", "1|100; 3|300; INSERT 0 2"),
            ("wr", "INSERT INTO v VALUES ((SELECT count(*) FROM s), 0) RETURNING id, (SELECT sum(n) FROM s)", "2|400; INSERT 0 1"),
            ("wr", "UPDATE v SET a = (SELECT max(n) FROM s WHERE s.id <= 2) RETURNING *", "1|100; 2|100; UPDATE 2"),
            ("wr", "UPDATE v SET a = s.n FROM s WHERE s.id = v.id RETURNING v.id, v.a, s.n", "1|100|100; UPDATE 1"),
            ("wr", "DELETE FROM v USING s WHERE s.id = v.id RETURNING v.id", "1; DELETE 1"),
            ("wr", "DELETE FROM v WHERE id IN (SELECT id FROM s) RETURNING id", "1; DELETE 1"),
            // The rows of the view are found with no right to read it.
            ("", "REVOKE SELECT ON v FROM wr", "REVOKE"),
            ("wr", "DELETE FROM v", "DELETE 2"),
            ("wr", "UPDATE v SET a = 1", "UPDATE 2"),
            ("wr", "UPDATE v SET a = 1 RETURNING id", "42501 permission denied for view v"),
            ("wr", "SELECT id FROM t", "42501 permission denied for table t"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_asks_the_right_on_itself_with_triggers_too() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE TABLE log (n SERIAL, what TEXT)",
            "GRANT ALL ON log TO wr",
            "GRANT ALL ON SEQUENCE log_n_seq TO wr",
            "CREATE VIEW v AS SELECT id AS a, max(b) AS m FROM t GROUP BY id",
            "ALTER VIEW v OWNER TO own",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF tg_op = 'INSERT' THEN INSERT INTO log (what) VALUES ('INSERT ' || new.a); ELSE INSERT INTO log (what) VALUES (tg_op || ' ' || old.a); END IF; IF tg_op = 'DELETE' THEN IF old.a = 2 THEN RETURN NULL; END IF; RETURN old; END IF; IF new.a = 99 THEN RETURN NULL; END IF; new.m := lower(tg_op); RETURN new; END $$",
            "CREATE TRIGGER x INSTEAD OF INSERT OR DELETE ON v FOR EACH ROW EXECUTE FUNCTION itf()",
        ],
        &[
            ("wr", "INSERT INTO v VALUES (5, 'q')", "42501 permission denied for view v"),
            ("", "GRANT INSERT, DELETE, SELECT ON v TO wr", "GRANT"),
            ("wr", "INSERT INTO v VALUES (5, 'q')", "INSERT 0 1"),
            ("wr", "DELETE FROM v", "42501 permission denied for table t"),
            ("", "GRANT SELECT ON t TO own", "GRANT"),
            ("wr", "DELETE FROM v WHERE a = 1 RETURNING *", "1|x; DELETE 1"),
        ],
    )
    .await;
}

/// A division by zero would tell of the row the view hides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_barrier_views_hidden_rows_are_not_asked() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "INSERT INTO t VALUES (4, 0, 'hidden')",
            "CREATE VIEW v WITH (security_barrier = true) AS SELECT id, a FROM t WHERE b <> 'hidden'",
            "GRANT ALL ON v TO wr",
            "CREATE FUNCTION tell(x INT) RETURNS BOOLEAN LANGUAGE sql AS $$ SELECT 10 / x >= 0 $$",
        ],
        &[
            ("wr", "SELECT id FROM v WHERE tell(a) ORDER BY id", "1; 2; 3; SELECT 3"),
            ("wr", "UPDATE v SET a = a WHERE tell(a)", "UPDATE 3"),
            ("wr", "SELECT id FROM v WHERE 10 / a = 1", "1; SELECT 1"),
            ("wr", "UPDATE v SET a = a + 1 WHERE 10 / a = 1 RETURNING a", "11; UPDATE 1"),
            ("wr", "DELETE FROM v WHERE 20 / a = 1 RETURNING id", "1; 2; DELETE 2"),
            ("wr", "UPDATE v SET a = 1 WHERE id IN (SELECT id FROM v WHERE 10 / a >= 0)", "UPDATE 1"),
            ("", "SELECT id, a FROM t ORDER BY id", "3|1; 4|0; SELECT 2"),
        ],
    )
    .await;
}

/// The rows of a write stand behind the view whatever the write computes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_barrier_views_rows_are_read_before_a_query_is_asked_of_them() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z'), (4, 0, 'hidden')",
            "CREATE TABLE u (k INT PRIMARY KEY, w INT)",
            "INSERT INTO u VALUES (1, 100), (2, 200), (3, 300), (4, 400)",
            "CREATE VIEW v WITH (security_barrier = true) AS SELECT id, a AS x FROM t WHERE b <> 'hidden'",
            "CREATE VIEW vs WITH (security_barrier = true) AS SELECT id, a AS x FROM t WHERE (SELECT w FROM u WHERE k = id) < 400",
            "CREATE VIEW vv AS SELECT id AS n, x FROM v WHERE id <> 3",
            "CREATE VIEW vo WITH (security_barrier = true) AS SELECT id, a AS x FROM t WHERE b <> 'hidden' WITH CHECK OPTION",
            "GRANT ALL ON v, vs, vv, vo, u TO wr",
        ],
        &[
            ("wr", "SELECT id FROM v WHERE (SELECT w / v.x FROM u WHERE k = v.id) > 0 ORDER BY id", "1; 2; 3; SELECT 3"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = x WHERE (SELECT w / v.x FROM u WHERE k = v.id) > 0", "UPDATE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = x WHERE EXISTS (SELECT 1 FROM u WHERE w / v.x > 9)", "UPDATE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = (SELECT w / v.x FROM u WHERE k = v.id) RETURNING id, x", "1|10; 2|10; 3|10; UPDATE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = (SELECT w / v.x FROM u WHERE k = v.id) WHERE id = 1 RETURNING id, x", "1|10; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE vs SET x = x + 1 WHERE 10 / x >= 0", "UPDATE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE vs SET x = (SELECT w / vs.x FROM u WHERE k = vs.id) RETURNING id, x", "1|10; 2|10; 3|10; UPDATE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE vv SET x = 5 WHERE (SELECT w / vv.x FROM u WHERE k = vv.n) > 0 RETURNING n, x", "1|5; 2|5; UPDATE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE vo SET x = 7 WHERE (SELECT w / vo.x FROM u WHERE k = vo.id) > 0 RETURNING id, x", "1|7; 2|7; 3|7; UPDATE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE v SET x = 5 FROM u WHERE k = id AND (SELECT o.w / v.x FROM u o WHERE o.k = v.id) > 0 RETURNING id, x",
                "1|5; 2|5; 3|5; UPDATE 3",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM v WHERE (SELECT w / v.x FROM u WHERE k = v.id) > 0 RETURNING id", "1; 2; 3; DELETE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM vs WHERE (SELECT w / vs.x FROM u WHERE k = vs.id) > 0 RETURNING id", "1; 2; 3; DELETE 3"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM vv WHERE EXISTS (SELECT 1 FROM u WHERE w / vv.x > 9) RETURNING n", "1; 2; DELETE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catalogue_tells_what_can_be_written() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE TABLE log (n SERIAL, what TEXT)",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF tg_op = 'INSERT' THEN INSERT INTO log (what) VALUES ('INSERT ' || new.a); ELSE INSERT INTO log (what) VALUES (tg_op || ' ' || old.a); END IF; IF tg_op = 'DELETE' THEN IF old.a = 2 THEN RETURN NULL; END IF; RETURN old; END IF; IF new.a = 99 THEN RETURN NULL; END IF; new.m := lower(tg_op); RETURN new; END $$",
            "CREATE VIEW av AS SELECT id, a AS x, b || '!' AS c FROM t WHERE id > 0 WITH LOCAL CHECK OPTION",
            "CREATE VIEW avc WITH (security_barrier = true, security_invoker = true) AS SELECT id FROM av WITH CASCADED CHECK OPTION",
            "CREATE VIEW gv AS SELECT a, count(*) AS n FROM t GROUP BY a",
            "CREATE VIEW nov AS SELECT a + 1 AS z FROM t",
            "CREATE VIEW iv AS SELECT a, count(*) AS n FROM t GROUP BY a",
            "CREATE VIEW oiv AS SELECT a FROM iv",
            "CREATE TRIGGER i INSTEAD OF INSERT ON iv FOR EACH ROW EXECUTE FUNCTION itf()",
            "CREATE VIEW uv AS SELECT a, count(*) AS n FROM t GROUP BY a",
            "CREATE TRIGGER u INSTEAD OF UPDATE OR DELETE ON uv FOR EACH ROW EXECUTE FUNCTION itf()",
            "ALTER VIEW av ALTER x SET DEFAULT 7",
        ],
        &[
            (
                "",
                "SELECT table_name, check_option, is_updatable, is_insertable_into, is_trigger_updatable, is_trigger_deletable, is_trigger_insertable_into FROM information_schema.views WHERE table_schema = 'public' ORDER BY 1",
                "av|LOCAL|YES|YES|NO|NO|NO; avc|CASCADED|YES|YES|NO|NO|NO; gv|NONE|NO|NO|NO|NO|NO; iv|NONE|NO|NO|NO|NO|YES; nov|NONE|NO|NO|NO|NO|NO; oiv|NONE|NO|NO|NO|NO|NO; uv|NONE|NO|NO|YES|YES|NO; SELECT 7",
            ),
            (
                "",
                "SELECT table_name, is_insertable_into FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1",
                "av|YES; avc|YES; gv|NO; iv|NO; log|YES; nov|NO; oiv|NO; t|YES; uv|NO; SELECT 9",
            ),
            (
                "",
                "SELECT table_name, column_name, is_updatable, column_default FROM information_schema.columns WHERE table_schema = 'public' AND table_name IN ('av', 'avc', 'nov', 'uv') ORDER BY 1, ordinal_position",
                "av|id|YES|NULL; av|x|YES|7; av|c|NO|NULL; avc|id|YES|NULL; nov|z|NO|NULL; uv|a|NO|NULL; uv|n|NO|NULL; SELECT 7",
            ),
            (
                "",
                "SELECT relname, pg_relation_is_updatable(oid, false), pg_relation_is_updatable(oid, true), pg_column_is_updatable(oid, 1::int2, false), pg_column_is_updatable(oid, 1::int2, true) FROM pg_class WHERE relname IN ('t', 'av', 'avc', 'gv', 'nov', 'iv', 'oiv', 'uv', 't_pkey') ORDER BY 1",
                "av|28|28|t|t; avc|28|28|t|t; gv|0|0|f|f; iv|0|8|f|f; nov|16|16|f|f; oiv|0|8|f|f; t|28|28|t|t; t_pkey|0|0|f|f; uv|0|20|f|t; SELECT 9",
            ),
            ("", "SELECT pg_relation_is_updatable('av'::regclass, false)", "28; SELECT 1"),
            ("", "SELECT pg_relation_is_updatable(0, false)", "0; SELECT 1"),
            (
                "",
                "SELECT relname, reloptions FROM pg_class WHERE relname IN ('av', 'avc', 'gv') ORDER BY 1",
                "av|{check_option=local}; avc|{security_barrier=true,security_invoker=true,check_option=cascaded}; gv|NULL; SELECT 3",
            ),
            ("", "SELECT adnum, pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'av'::regclass", "2|7; SELECT 1"),
            (
                "",
                "SELECT tgtype, pg_get_triggerdef(oid) FROM pg_trigger WHERE tgname = 'u'",
                "89|CREATE TRIGGER u INSTEAD OF DELETE OR UPDATE ON public.uv FOR EACH ROW EXECUTE FUNCTION itf(); SELECT 1",
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_changes_no_row_its_view_hides() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'tb')",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "INSERT INTO t VALUES (4, 40, 'hidden'), (5, 500, 'q')",
            "CREATE VIEW v AS SELECT id, a FROM t WHERE b <> 'hidden'",
            "CREATE VIEW over AS SELECT id, a FROM v WHERE a < 100",
            "GRANT ALL ON over, v TO wr",
        ],
        &[
            (
                "wr",
                "INSERT INTO v VALUES (4, 1) ON CONFLICT (id) DO UPDATE SET a = 7 RETURNING *",
                "55000 conflicting row is not visible through view \"v\"",
            ),
            (
                "wr",
                "INSERT INTO v VALUES (4, 1) ON CONFLICT (id) DO UPDATE SET a = 7 WHERE v.id = 0",
                "55000 conflicting row is not visible through view \"v\"",
            ),
            ("wr", "INSERT INTO v VALUES (4, 1) ON CONFLICT (id) DO NOTHING", "INSERT 0 0"),
            (
                "wr",
                "INSERT INTO over VALUES (5, 1) ON CONFLICT (id) DO UPDATE SET a = 7",
                "55000 conflicting row is not visible through view \"over\"",
            ),
            (
                "wr",
                "INSERT INTO over VALUES (4, 1) ON CONFLICT (id) DO UPDATE SET a = 7",
                "55000 conflicting row is not visible through view \"v\"",
            ),
            (
                "wr",
                "INSERT INTO over VALUES (1, 1), (6, 6) ON CONFLICT (id) DO UPDATE SET a = excluded.a RETURNING *",
                "1|1; 6|6; INSERT 0 2",
            ),
            ("", "SELECT * FROM t ORDER BY id", "1|1|x; 2|20|y; 3|30|z; 4|40|hidden; 5|500|q; 6|6|tb; SELECT 6"),
        ],
    )
    .await;
}

/// No DETAIL shows a value the view does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_says_nothing_of_the_table() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL CHECK (a < 100), b TEXT DEFAULT 'dark', u INT UNIQUE)",
            "INSERT INTO t VALUES (1, 1, 'secret', 1)",
            "CREATE VIEW v AS SELECT id, a, u FROM t WHERE b <> 'secret'",
            "GRANT INSERT, UPDATE ON v TO wr",
        ],
        &[
            ("wr", "INSERT INTO v VALUES (1, 5, 9)", "23505 duplicate key value violates unique constraint \"t_pkey\""),
            ("wr", "INSERT INTO v VALUES (2, 500, 9)", "23514 new row for relation \"t\" violates check constraint \"t_a_check\""),
            (
                "wr",
                "INSERT INTO v VALUES (2, NULL, 9)",
                "23502 null value in column \"a\" of relation \"t\" violates not-null constraint",
            ),
            ("wr", "INSERT INTO v VALUES (2, 5, 1)", "23505 duplicate key value violates unique constraint \"t_u_key\""),
        ],
    )
    .await;
}

/// A `Describe` before the first `Execute` gives the view's columns, and a
/// parameter the type of the column it is written to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_write_of_a_view_is_described() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, a BIGINT, b TEXT)",
        "INSERT INTO t VALUES (1, 10, 'x')",
        "CREATE VIEW v AS SELECT id AS k, a AS x, b || '!' AS loud FROM t",
        "CREATE VIEW g AS SELECT id AS k, count(*) AS n FROM t GROUP BY id",
        "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'",
        "CREATE TRIGGER x INSTEAD OF INSERT ON g FOR EACH ROW EXECUTE FUNCTION itf()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, wanted) in [
        ("INSERT INTO v (k, x) VALUES ($1, $2) RETURNING *", &[("k", DbType::I32), ("x", DbType::I64), ("loud", DbType::STRING)][..]),
        ("UPDATE v SET x = $1 WHERE k = $2 RETURNING x AS now, loud", &[("now", DbType::I64), ("loud", DbType::STRING)]),
        ("DELETE FROM v WHERE k = $1 RETURNING k", &[("k", DbType::I32)]),
        ("UPDATE v SET x = $1 WHERE k = $2 RETURNING old.x AS was, new.k", &[("was", DbType::I64), ("k", DbType::I32)]),
        ("DELETE FROM t WHERE id = $1 RETURNING WITH (OLD AS o, NEW AS n) o.a, n.b", &[("a", DbType::I64), ("b", DbType::STRING)]),
        ("INSERT INTO g (k) VALUES ($1) RETURNING n, k", &[("n", DbType::I64), ("k", DbType::I32)]),
    ] {
        let (fields, returns) = describe_query(&db, sql).await.unwrap().unwrap_or_else(|| panic!("{sql}: not described"));
        assert!(returns, "{sql}");
        let got: Vec<(&str, DbType)> = fields.iter().map(|(name, ty)| (name.as_str(), ty.clone())).collect();
        assert_eq!(got, wanted, "{sql}");
    }
}

/// `COPY` needs an `INSTEAD OF INSERT` trigger, as in PostgreSQL, and counts
/// the rows it returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_into_a_view_needs_its_trigger() {
    use tokio::io::AsyncWriteExt;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
        "CREATE TABLE log (what INT)",
        "CREATE VIEW v AS SELECT id, a FROM t",
        "CREATE VIEW g AS SELECT a, count(*) AS n FROM t GROUP BY a",
        "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS \
         'BEGIN IF new.a = 99 THEN RETURN NULL; END IF; INSERT INTO log VALUES (new.a); RETURN new; END'",
        "CREATE TRIGGER x INSTEAD OF INSERT ON g FOR EACH ROW EXECUTE FUNCTION itf()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(said(&db, &mut s, "COPY v FROM STDIN").await, "42809 cannot copy to view \"v\"");
    let data = b"7\n99\n8\n";
    let mut frames = vec![b'd'];
    frames.extend_from_slice(&((data.len() + 4) as i32).to_be_bytes());
    frames.extend_from_slice(data);
    frames.push(b'c');
    frames.extend_from_slice(&4i32.to_be_bytes());
    s.client.write_all(&frames).await.unwrap();
    assert_eq!(said(&db, &mut s, "COPY g (a) FROM STDIN").await, "COPY 2");
    assert_eq!(said(&db, &mut s, "SELECT what FROM log ORDER BY 1").await, "7; 8; SELECT 2");
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM t").await, "0; SELECT 1");
}

/// Each write of a statement is held to its own view and its own owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_of_a_with_are_held_to_their_views() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
            "INSERT INTO t VALUES (1, 10), (2, 0), (3, 30)",
            "CREATE VIEW c AS SELECT id, a FROM t WHERE a < 50 WITH CHECK OPTION",
            "CREATE VIEW b WITH (security_barrier = true) AS SELECT id, a FROM t WHERE id <> 2",
            "CREATE VIEW f AS SELECT id, a FROM t WHERE a > 5",
            "CREATE TABLE r (id INT PRIMARY KEY, a INT, who TEXT DEFAULT 'own')",
            "INSERT INTO r VALUES (1, 1, 'own'), (2, 2, 'wr'), (3, 3, 'own')",
            "CREATE TABLE log (id INT, what TEXT)",
            "ALTER TABLE r OWNER TO own",
            "ALTER TABLE r ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE r FORCE ROW LEVEL SECURITY",
            "CREATE POLICY p ON r TO own USING (who = 'own')",
            "CREATE POLICY q ON r TO wr USING (who = 'wr')",
            "CREATE VIEW ro AS SELECT id, a FROM r",
            "ALTER VIEW ro OWNER TO own",
            "CREATE VIEW ri WITH (security_invoker = true) AS SELECT id, a, who FROM r",
            "GRANT ALL ON t, r, log, c, b, f, ro, ri TO wr",
        ],
        &[
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (INSERT INTO c VALUES (4, 1) RETURNING id, a) SELECT * FROM w", "4|1; SELECT 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (INSERT INTO c VALUES (4, 70) RETURNING id) SELECT * FROM w",
                "44000 new row violates check option for view \"c\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (UPDATE c SET a = a + 1 WHERE id < 3 RETURNING id, a) SELECT * FROM w ORDER BY id", "1|11; 2|1; SELECT 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (UPDATE c SET a = a + 45 RETURNING id) INSERT INTO log SELECT id, 'x' FROM w",
                "44000 new row violates check option for view \"c\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (UPDATE c SET a = 7 WHERE id = 1 RETURNING id, a) INSERT INTO log SELECT id, 'x' || a FROM w RETURNING *",
                "1|x7; INSERT 0 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (SELECT 5 AS k) INSERT INTO c SELECT k, k * 2 FROM w RETURNING id, a", "5|10; INSERT 0 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (SELECT 5 AS k) INSERT INTO c SELECT k, k * 20 FROM w", "44000 new row violates check option for view \"c\""),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (DELETE FROM log RETURNING id) UPDATE c SET a = 60 WHERE id = 1",
                "44000 new row violates check option for view \"c\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (INSERT INTO f VALUES (1, 6) ON CONFLICT (id) DO UPDATE SET a = excluded.a RETURNING id, a) SELECT * FROM w",
                "1|6; SELECT 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (INSERT INTO f VALUES (2, 6) ON CONFLICT (id) DO UPDATE SET a = excluded.a RETURNING id, a) SELECT * FROM w",
                "55000 conflicting row is not visible through view \"f\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (UPDATE b SET a = 100 / a RETURNING id, a) SELECT * FROM w ORDER BY id", "1|10; 3|3; SELECT 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (UPDATE b SET a = 5 WHERE (SELECT 100 / b.a) > 3 RETURNING id, a) SELECT * FROM w ORDER BY id",
                "1|5; SELECT 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (DELETE FROM b WHERE 100 / a > 1 RETURNING id) SELECT * FROM w ORDER BY id", "1; 3; SELECT 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (UPDATE ro SET a = 7 RETURNING id) UPDATE ri SET a = 8 RETURNING id, a", "2|8; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH w AS (UPDATE ri SET a = 7 RETURNING id) UPDATE ro SET a = 8 RETURNING id, a", "1|8; 3|8; UPDATE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (UPDATE ri SET a = 7 RETURNING id), x AS (UPDATE ro SET a = 8 RETURNING id) SELECT (SELECT count(*) FROM w), (SELECT count(*) FROM x)",
                "1|2; SELECT 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (UPDATE ri SET a = 7 RETURNING id), x AS (DELETE FROM ro RETURNING id) SELECT w.id, x.id FROM w, x ORDER BY 1, 2",
                "2|1; 2|3; SELECT 2",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (DELETE FROM ro RETURNING id) INSERT INTO ri SELECT id + 10, id, 'wr' FROM w RETURNING id, a, who",
                "11|1|wr; 13|3|wr; INSERT 0 2",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (DELETE FROM ro RETURNING id) INSERT INTO ri SELECT id + 10, id, 'own' FROM w",
                "42501 new row violates row-level security policy for table \"r\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (INSERT INTO ro VALUES (9, 9) RETURNING id) INSERT INTO log SELECT id, 'n' FROM w RETURNING *",
                "9|n; INSERT 0 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "WITH w AS (UPDATE t SET a = 1 WHERE id = 1 RETURNING id) UPDATE c SET a = 2 WHERE id = 3 RETURNING id, a",
                "3|2; UPDATE 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
        ],
    )
    .await;
}

/// A trigger of the table leaves a row, a policy refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_into_a_view_leaves_a_row_as_a_merge_into_its_table_does() {
    check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
            "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
            "CREATE FUNCTION skip() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF old.id = 2 THEN RETURN NULL; END IF; IF tg_op = 'DELETE' THEN RETURN old; END IF; RETURN new; END $$",
            "CREATE TRIGGER s BEFORE UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION skip()",
            "CREATE VIEW v AS SELECT id AS k, a AS x FROM t",
            "CREATE VIEW vv AS SELECT k, x FROM v WHERE k < 9",
            "CREATE TABLE r (id INT PRIMARY KEY, a INT)",
            "INSERT INTO r VALUES (1, 10), (2, 20), (3, 30)",
            "ALTER TABLE r OWNER TO own",
            "ALTER TABLE r ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE r FORCE ROW LEVEL SECURITY",
            "CREATE POLICY s ON r FOR SELECT USING (true)",
            "CREATE POLICY u ON r FOR UPDATE USING (id <> 2)",
            "CREATE POLICY d ON r FOR DELETE USING (id <> 3)",
            "CREATE VIEW rv AS SELECT id AS k, a AS x FROM r",
            "ALTER VIEW rv OWNER TO own",
            "CREATE TABLE q (id INT PRIMARY KEY, a INT)",
            "INSERT INTO q VALUES (1, 10), (2, 20), (3, 30)",
            "CREATE TRIGGER s BEFORE UPDATE OR DELETE ON q FOR EACH ROW EXECUTE FUNCTION skip()",
            "ALTER TABLE q OWNER TO own",
            "ALTER TABLE q ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE q FORCE ROW LEVEL SECURITY",
            "CREATE POLICY s ON q FOR SELECT USING (true)",
            "CREATE POLICY u ON q FOR UPDATE USING (id <> 3)",
            "CREATE VIEW qv AS SELECT id AS k, a AS x FROM q",
            "ALTER VIEW qv OWNER TO own",
            "CREATE TABLE s (n INT PRIMARY KEY, y INT)",
            "INSERT INTO s VALUES (1, 1), (2, 2), (3, 3)",
            "GRANT ALL ON v, vv, rv, qv, s TO wr",
        ],
        &[
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "MERGE INTO v USING s ON n = k WHEN MATCHED THEN UPDATE SET x = y", "MERGE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "MERGE INTO v USING s ON n = k WHEN MATCHED THEN UPDATE SET x = y RETURNING k, x", "1|1; 3|3; MERGE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO vv USING s ON n = k WHEN MATCHED AND n = 2 THEN DELETE WHEN MATCHED THEN UPDATE SET x = y RETURNING k, x",
                "1|1; 3|3; MERGE 2",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "MERGE INTO v USING s ON n = k AND n < 2 WHEN NOT MATCHED BY SOURCE THEN DELETE", "MERGE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO rv USING s ON n = k WHEN MATCHED THEN UPDATE SET x = y",
                "42501 target row violates row-level security policy (USING expression) for table \"r\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "MERGE INTO rv USING s ON n = k AND n <> 2 WHEN MATCHED THEN UPDATE SET x = y", "MERGE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO rv USING s ON n = k WHEN MATCHED THEN DELETE",
                "42501 target row violates row-level security policy (USING expression) for table \"r\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "MERGE INTO rv USING s ON n = k AND n < 3 WHEN MATCHED THEN DELETE RETURNING k", "1; 2; MERGE 2"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            // A table with both.
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "MERGE INTO qv USING s ON n = k AND n < 3 WHEN MATCHED THEN UPDATE SET x = y RETURNING k, x", "1|1; MERGE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO qv USING s ON n = k WHEN MATCHED THEN UPDATE SET x = y",
                "42501 target row violates row-level security policy (USING expression) for table \"q\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
        ],
    )
    .await;
}

/// `RETURNING WITH (OLD AS o, NEW AS n)`, of tables, views and a MERGE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rows_a_write_returns_go_by_other_names() {
    check(
        &[
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT)",
            "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
            "CREATE VIEW v AS SELECT id AS k, a AS x FROM t",
            "CREATE TABLE u (k INT PRIMARY KEY, w INT)",
            "INSERT INTO u VALUES (1, 100), (4, 400)",
            "CREATE TABLE old (id INT PRIMARY KEY, a INT)",
            "INSERT INTO old VALUES (1, 5)",
            "CREATE VIEW i AS SELECT id AS k, a AS x FROM t",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE t SET a = new.x WHERE id = old.k; RETURN new; END $$",
            "CREATE TRIGGER i INSTEAD OF UPDATE ON i FOR EACH ROW EXECUTE FUNCTION itf()",
            "GRANT ALL ON t, v, u, old, i TO wr",
        ],
        &[
            // A row whole, by the name it is given: of a view, of one with
            // triggers, of a temporary table. A column of that name is first.
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE v SET x = 5 WHERE k = 1 RETURNING WITH (OLD AS o, NEW AS n) o, n, o.x AS was, to_jsonb(o), o::text, n IS NULL AS gone",
                "(1,10)|(1,5)|10|{\"k\": 1, \"x\": 10}|(1,10)|f; UPDATE 1",
            ),
            ("wr", "UPDATE v SET x = 6 WHERE k = 1 RETURNING WITH (OLD AS x, NEW AS n) x, n", "6|(1,6); UPDATE 1"),
            ("wr", "UPDATE i SET x = 7 WHERE k = 1 RETURNING WITH (OLD AS o, NEW AS n) o, n", "(1,6)|(1,7); UPDATE 1"),
            ("wr", "DELETE FROM v WHERE k = 2 RETURNING WITH (OLD AS o, NEW AS n) o, n", "(2,20)|NULL; DELETE 1"),
            ("wr", "WITH q AS (UPDATE v SET x = 8 WHERE k = 1 RETURNING WITH (OLD AS o) o AS r) SELECT r FROM q", "(1,7); SELECT 1"),
            ("wr", "CREATE TEMP TABLE tt (a INT PRIMARY KEY, b TEXT)", "CREATE TABLE"),
            ("wr", "INSERT INTO tt VALUES (1, 'p') RETURNING WITH (OLD AS o, NEW AS n) o, n", "NULL|(1,p); INSERT 0 1"),
            ("wr", "UPDATE tt SET b = 'q' RETURNING WITH (OLD AS o, NEW AS n) o, n, n.b AS now", "(1,p)|(1,q)|q; UPDATE 1"),
            ("wr", "UPDATE tt SET b = 'r' RETURNING WITH (OLD AS b) b", "r; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = a + 1 WHERE id < 3 RETURNING WITH (OLD AS o, NEW AS n) id, o.a, n.a, n.a - o.a AS more",
                "1|10|11|1; 2|20|21|1; UPDATE 2",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = a + 1 WHERE id = 1 RETURNING WITH (old AS o) o.a AS was, new.a AS now", "10|11; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = a + 1 WHERE id = 1 RETURNING WITH (NEW AS n, OLD AS \"O x\") \"O x\".a AS was, n.a AS now, n.b || 'o.a' AS s",
                "10|11|xo.a; UPDATE 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = a + 1 WHERE id = 1 RETURNING WITH (OLD AS o) o.*", "1|10|x; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "INSERT INTO t VALUES (7, 70, 'q') RETURNING WITH (OLD AS o, NEW AS n) o.id, n.id", "NULL|7; INSERT 0 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "INSERT INTO t VALUES (1, 70, 'q') ON CONFLICT (id) DO UPDATE SET a = excluded.a RETURNING WITH (OLD AS o, NEW AS n) o.a AS was, n.a AS now",
                "10|70; INSERT 0 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM t WHERE id = 2 RETURNING WITH (OLD AS o, NEW AS n) o.a, n.a", "20|NULL; DELETE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = w FROM u WHERE k = id RETURNING WITH (OLD AS o, NEW AS n) o.a AS was, n.a AS now, u.w",
                "10|100|100; UPDATE 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO t USING u ON k = id WHEN MATCHED THEN UPDATE SET a = w WHEN NOT MATCHED THEN INSERT VALUES (k, w, 'm') RETURNING WITH (OLD AS o, NEW AS n) merge_action(), o.a AS was, n.a AS now",
                "INSERT|NULL|400; UPDATE|10|100; MERGE 2",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            // A MERGE's rows whole, one that is not there NULL.
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO t USING u s ON k = id WHEN MATCHED THEN UPDATE SET a = w WHEN NOT MATCHED THEN INSERT VALUES (k, w, 'm') \
                 WHEN NOT MATCHED BY SOURCE AND id = 3 THEN DELETE RETURNING merge_action(), s, t, old, new, to_jsonb(old), new IS NULL AS gone",
                "DELETE|NULL|(3,30,z)|(3,30,z)|NULL|{\"a\": 30, \"b\": \"z\", \"id\": 3}|t; INSERT|(4,400)|(4,400,m)|NULL|(4,400,m)|NULL|f; \
                 UPDATE|(1,100)|(1,100,x)|(1,10,x)|(1,100,x)|{\"a\": 10, \"b\": \"x\", \"id\": 1}|f; MERGE 3",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "MERGE INTO v USING u ON u.k = v.k WHEN MATCHED THEN UPDATE SET x = w RETURNING WITH (OLD AS o, NEW AS n) o, n, v, o.x AS was",
                "(1,10)|(1,100)|(1,100)|10; MERGE 1",
            ),
            ("wr", "WITH q AS (MERGE INTO t USING u ON u.k = id WHEN MATCHED THEN DELETE RETURNING old AS r) SELECT r FROM q", "(1,100,x); SELECT 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = 5 WHERE k = 1 RETURNING WITH (OLD AS o, NEW AS n) k, o.x AS was, n.x AS now", "1|10|5; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = 5 WHERE k = 1 RETURNING old.x AS was, new.x AS now", "10|5; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM v WHERE k = 1 RETURNING WITH (OLD AS o) o.*", "1|10; DELETE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH q AS (UPDATE t SET a = 1 WHERE id = 1 RETURNING WITH (OLD AS o) o.a AS was) SELECT * FROM q", "10; SELECT 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = 5 WHERE id = 1 RETURNING WITH (OLD AS o) old.a", "42P01 missing FROM-clause entry for table \"old\""),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = 5 WHERE id = 1 RETURNING WITH (OLD AS o, OLD AS p) o.a",
                "42601 OLD cannot be specified multiple times",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = 5 WHERE id = 1 RETURNING WITH (OLD AS o, NEW AS o) o.a",
                "42712 table name \"o\" specified more than once",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = 5 WHERE id = 1 RETURNING WITH (OLD AS t) t.a", "42712 table name \"t\" specified more than once"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = 5 WHERE id = 1 RETURNING WITH (OLD o) o.a", "42601 syntax error at or near \"o\""),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = 5 WHERE id = 1 RETURNING WITH (OLD AS o) o", "(1,10,x); UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE old SET a = 6 RETURNING WITH (OLD AS o) o.a AS was, old.a AS now",
                "0A000 the name \"o\" of a RETURNING list is not supported beside a relation called \"o\" or \"old\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE old SET a = 6 RETURNING old.a", "6; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = a + 1 WHERE id = 1 RETURNING WITH (OLD AS o) (SELECT o.a + 1) AS s, (SELECT w FROM u WHERE k = o.id) AS w",
                "11|100; UPDATE 1",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            (
                "wr",
                "UPDATE t SET a = a + 1 WHERE id = 1 RETURNING WITH (OLD AS o) (SELECT o.w FROM u o LIMIT 1) AS s",
                "0A000 the name \"o\" of a RETURNING list is not supported beside a relation called \"o\" or \"old\"",
            ),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM t WHERE id = 2 RETURNING WITH (OLD AS o, NEW AS n)", "42601 syntax error at or near \";\""),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v SET x = 5 WHERE k = 1 RETURNING v", "(1,5); UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE v AS w SET x = 5 WHERE k = 1 RETURNING w, to_jsonb(w)", "(1,5)|{\"k\": 1, \"x\": 5}; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "DELETE FROM v WHERE k = 1 RETURNING old, new", "(1,10)|NULL; DELETE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "INSERT INTO v VALUES (9, 90) RETURNING to_jsonb(v), old, new", "{\"k\": 9, \"x\": 90}|NULL|(9,90); INSERT 0 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE t SET a = 11 WHERE id = 1 RETURNING old, new, t", "(1,10,x)|(1,11,x)|(1,11,x); UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "INSERT INTO t VALUES (8, 80, 'r') RETURNING old IS NULL AS was, new", "t|(8,80,r); INSERT 0 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "UPDATE i SET x = 7 WHERE k = 1 RETURNING i, old.x AS was", "(1,7)|10; UPDATE 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
            ("wr", "BEGIN", "BEGIN"),
            ("wr", "WITH q AS (UPDATE v SET x = 5 WHERE k = 1 RETURNING v AS r) SELECT r FROM q", "(1,5); SELECT 1"),
            ("wr", "ROLLBACK", "ROLLBACK"),
        ],
    )
    .await;
}

/// PostgreSQL has no `WHERE CURRENT OF` on a view, whatever the cursor reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_is_not_written_where_a_cursor_is() {
    let refused = "0A000 WHERE CURRENT OF on a view is not implemented";
    for (cursor, sql) in [
        ("SELECT * FROM t", "UPDATE v SET x = 5 WHERE CURRENT OF c"),
        ("SELECT * FROM v", "UPDATE v SET x = 5 WHERE CURRENT OF c RETURNING k"),
        ("SELECT * FROM v", "DELETE FROM v WHERE CURRENT OF c"),
        ("SELECT * FROM t", "UPDATE iv SET x = 7 WHERE CURRENT OF c"),
    ] {
        check(
            &[
                "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
                "INSERT INTO t VALUES (1, 10), (2, 20)",
                "CREATE VIEW v AS SELECT id AS k, a AS x FROM t",
                "CREATE VIEW iv AS SELECT id AS k, a AS x FROM t",
                "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'",
                "CREATE TRIGGER i INSTEAD OF UPDATE ON iv FOR EACH ROW EXECUTE FUNCTION itf()",
            ],
            &[
                ("", "BEGIN", "BEGIN"),
                ("", &format!("DECLARE c CURSOR FOR {cursor}"), "DECLARE CURSOR"),
                ("", sql, refused),
                ("", "ROLLBACK", "ROLLBACK"),
                ("", "SELECT id, a FROM t ORDER BY id", "1|10; 2|20; SELECT 2"),
            ],
        )
        .await;
    }
}

/// The view has a default of its own for what the query does not give.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_with_two_columns_of_one_name_fills_a_view() {
    check(
        &[
            "CREATE TABLE s (id INT, w INT)",
            "INSERT INTO s VALUES (1, 10), (2, 20)",
            "CREATE TABLE t (id INT, a INT, b TEXT, c TEXT DEFAULT 'tc')",
            "CREATE VIEW v AS SELECT id AS k, a AS x, b, c FROM t",
            "ALTER VIEW v ALTER b SET DEFAULT 'vb'",
        ],
        &[
            ("", "INSERT INTO v (k, x) SELECT id, id FROM s RETURNING *", "1|1|vb|tc; 2|2|vb|tc; INSERT 0 2"),
            ("", "INSERT INTO v SELECT count(*), count(*) FROM s", "INSERT 0 1"),
            ("", "INSERT INTO v (k, x) SELECT w, w FROM s ORDER BY id DESC LIMIT 1", "INSERT 0 1"),
            ("", "INSERT INTO v (x, k, c) SELECT i.id, j.id, 'z' FROM s i JOIN s j ON i.id < j.id", "INSERT 0 1"),
            ("", "INSERT INTO v (k, x) SELECT id, id, id FROM s", "42601 INSERT has more expressions than target columns"),
            ("", "INSERT INTO v (k) SELECT id, id FROM s", "42601 INSERT has more expressions than target columns"),
            ("", "SELECT * FROM t ORDER BY id, a, b, c", "1|1|vb|tc; 2|1|vb|z; 2|2|vb|tc; 2|2|vb|tc; 20|20|vb|tc; SELECT 5"),
        ],
    )
    .await;
}

/// A view's column has the length and the precision of the table's it shows, one
/// that is computed has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggers_new_row_fits_the_columns_of_the_view() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, n NUMERIC(5,2), v VARCHAR(3), c CHAR(4), ts TIMESTAMP(0), g NUMERIC, b BIT(4), z TIME(0) WITH TIME ZONE)",
            "INSERT INTO t VALUES (1, 1.5, 'abc', 'ab', '2024-01-01 10:00:00', 1.234, B'1010')",
            "CREATE VIEW low AS SELECT id, n, v, c, ts, g, b, z FROM t",
            "CREATE VIEW v AS SELECT id, n AS m, v, c, ts, g, b, n + 1 AS n1, '' AS seen, z FROM low",
            "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN new.seen := coalesce(new.m::text, '-') || ' ' || coalesce(new.v, '-') || ' ' || coalesce(new.g::text, '-'); RETURN new; END $$",
            "CREATE TRIGGER tr INSTEAD OF INSERT OR UPDATE ON v FOR EACH ROW EXECUTE FUNCTION itf()",
        ],
        &[
            (
                "",
                "INSERT INTO v (id, m, g, n1) VALUES (2, 1.23456, 1.23456, 1.23456) RETURNING m, g, n1, seen",
                "1.23|1.23456|1.23456|1.23 - 1.23456; INSERT 0 1",
            ),
            ("", "INSERT INTO v (id, m) SELECT id, 2.345 FROM t RETURNING m, seen", "2.35|2.35 - -; INSERT 0 1"),
            ("", "INSERT INTO v (id, v) VALUES (2, 'abc   ') RETURNING v, seen", "abc|- abc -; INSERT 0 1"),
            ("", "INSERT INTO v (id, v) VALUES (2, 'abcd')", "22001 value too long for type character varying(3)"),
            ("", "INSERT INTO v (id, c) VALUES (2, 'abcde')", "22001 value too long for type character(4)"),
            ("", "INSERT INTO v (id, m) VALUES (2, 12345.6)", "22003 numeric field overflow"),
            ("", "INSERT INTO v (id, ts) VALUES (2, '2024-01-01 10:00:00.7') RETURNING ts", "2024-01-01 10:00:01; INSERT 0 1"),
            ("", "INSERT INTO v (id, z) VALUES (2, '10:00:00.7+02') RETURNING z", "10:00:01+02; INSERT 0 1"),
            ("", "INSERT INTO v (id, b) VALUES (2, B'101')", "22026 bit string length 3 does not match type bit(4)"),
            ("", "UPDATE v SET m = 9.999, n1 = 9.999 RETURNING m, n1, v, seen", "10.00|9.999|abc|10.00 abc 1.234; UPDATE 1"),
            ("", "UPDATE v SET v = 'abcd'", "22001 value too long for type character varying(3)"),
            ("", "UPDATE v SET m = 1000", "22003 numeric field overflow"),
            ("", "ALTER VIEW v ALTER COLUMN m SET DEFAULT 7.777", "ALTER VIEW"),
            ("", "INSERT INTO v (id) VALUES (9) RETURNING m, seen", "7.78|7.78 - -; INSERT 0 1"),
        ],
    )
    .await;
}

/// A view is planned as what it reads, which stands under it here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_names_the_table_under_a_view() {
    let index_use = "Index use: decided as the scan runs, from the filter and the indexes' state";
    let of_view = format!("Subquery Scan on v;   Filter: (k = 5);   {index_use};   Scan on t;     Filter: (a > 2);     {index_use}");
    let of_update = format!(
        "Update on t;   Subquery Scan on v;     Filter: (k = 5);     {index_use};     Scan on t;       Filter: (a > 2);       {index_use}"
    );
    let db = super::feature_round_tests::db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
        "INSERT INTO t VALUES (5, 5)",
        "CREATE VIEW v AS SELECT id AS k, a FROM t WHERE a > 2",
        "CREATE VIEW vv AS SELECT k FROM v",
    ] {
        said(&db, &mut s, sql).await;
    }
    // (The rows of what is no SELECT are sorted by `said`: as a set here.)
    let set = |text: &str| {
        let mut lines: Vec<String> = text.split(";").map(|l| l.trim().to_string()).collect();
        lines.sort();
        lines
    };
    for (sql, lines) in [
        ("EXPLAIN SELECT * FROM v WHERE k = 5", of_view.as_str()),
        ("EXPLAIN UPDATE v SET a = 5 WHERE k = 5", of_update.as_str()),
        ("EXPLAIN INSERT INTO vv VALUES (1)", "Insert on t; Values"),
        ("EXPLAIN WITH v AS (SELECT 1 AS k) SELECT k FROM v", "Materialize each CTE first, in order, as a relation; Scan on v"),
    ] {
        assert_eq!(set(&said(&db, &mut s, sql).await), set(&format!("{lines}; EXPLAIN")), "{sql}");
    }
    let over = said(&db, &mut s, "EXPLAIN SELECT * FROM vv").await;
    assert!(over.contains("Subquery Scan on vv") && over.contains("Subquery Scan on v;") && over.contains("Scan on t"), "{over}");
    let json = said(&db, &mut s, "EXPLAIN (FORMAT JSON) SELECT * FROM v").await;
    assert!(json.contains("\"Relation Name\": \"t\"") && json.contains("\"Alias\": \"v\""), "{json}");
}

/// What PostgreSQL does and this engine refuses, each leaving its rows as
/// they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_that_cannot_be_held_to_their_view_are_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
        "INSERT INTO t VALUES (1, 10), (2, 0)",
        "CREATE VIEW c AS SELECT id, a FROM t WHERE a < 50 WITH CHECK OPTION",
        "CREATE VIEW b WITH (security_barrier = true) AS SELECT id, a FROM t WHERE id <> 2",
        "CREATE VIEW g AS SELECT a, count(*) AS n FROM t GROUP BY a",
        "CREATE FUNCTION itf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN old; END'",
        "CREATE TRIGGER x INSTEAD OF DELETE ON g FOR EACH ROW EXECUTE FUNCTION itf()",
        "CREATE TABLE r (id INT PRIMARY KEY, a INT)",
        "INSERT INTO r VALUES (1, 1), (2, 2)",
        "ALTER TABLE r ENABLE ROW LEVEL SECURITY",
        "CREATE VIEW ro AS SELECT id, a FROM r",
        "CREATE VIEW ri WITH (security_invoker = true) AS SELECT id, a FROM r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // One that the view's trigger answers is no longer among them.
    assert_eq!(said(&db, &mut s, "WITH w AS (DELETE FROM g RETURNING a) SELECT * FROM w ORDER BY a").await, "0; 10; SELECT 2");
    for (sql, wanted) in [
        ("WITH w AS (UPDATE g SET a = 1 RETURNING a) SELECT * FROM w", "55000 cannot update view \"g\""),
        ("WITH w AS (INSERT INTO g VALUES (1, 1) RETURNING a) SELECT * FROM w", "55000 cannot insert into view \"g\""),
        (
            "WITH w AS (DELETE FROM g RETURNING a), y AS (UPDATE t SET a = 1), z AS (DELETE FROM t) SELECT 1",
            "0A000 a WITH that writes a view by its INSTEAD OF triggers and changes rows of one table in two parts is not supported",
        ),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, wanted, "{sql}");
    }
    assert_eq!(said(&db, &mut s, "SELECT id, a FROM t ORDER BY id").await, "1|10; 2|0; SELECT 2");
    assert_eq!(said(&db, &mut s, "SELECT id, a FROM r ORDER BY id").await, "1|1; 2|2; SELECT 2");
}

/// What the condition, the query and the defaults of a view may be written
/// as, and what is refused of a write of it. As PostgreSQL 18 answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_written_another_way_is_written_the_same() {
    check(
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
            "INSERT INTO t VALUES (1, 10), (2, 20)",
            "CREATE TABLE s (k INT PRIMARY KEY, n INT)",
            "INSERT INTO s VALUES (1, 100), (2, 200)",
            "CREATE VIEW v AS SELECT id, a FROM t",
            "CREATE TABLE ck (id INT PRIMARY KEY, team TEXT)",
            "CREATE FUNCTION f_ok(x text) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT x = 'a' $$",
            "CREATE VIEW ckv AS SELECT id, team FROM ck WHERE f_ok(team) WITH CHECK OPTION",
            "CREATE VIEW wv AS WITH q AS (SELECT * FROM t) SELECT id, a FROM q",
            "CREATE VIEW wvv AS SELECT id, a FROM wv",
            "CREATE TABLE d (id INT PRIMARY KEY, a INT DEFAULT 7, b INT DEFAULT 8)",
            "CREATE VIEW dv AS SELECT id, a, b, a AS a2 FROM d",
            "ALTER VIEW dv ALTER a SET DEFAULT 70",
            "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS x",
            "CREATE SEQUENCE sq",
            "CREATE INDEX d_a ON d (a)",
            "CREATE DOMAIN dd AS INT DEFAULT 42",
            "CREATE TABLE dt (id INT PRIMARY KEY, d dd, a INT DEFAULT 7)",
            "CREATE VIEW dtv AS SELECT id, d, a FROM dt",
        ],
        &[
            // The view first of two, each with columns of its own.
            ("", "SELECT id, n FROM v, s WHERE k = id ORDER BY id", "1|100; 2|200; SELECT 2"),
            ("", "SELECT count(*) FROM v, s", "4; SELECT 1"),
            ("", "UPDATE v SET a = s.n FROM s WHERE k = id", "UPDATE 2"),
            ("", "SELECT * FROM t ORDER BY id", "1|100; 2|200; SELECT 2"),
            // A condition that is a call and no more.
            ("", "INSERT INTO ckv VALUES (1, 'a')", "INSERT 0 1"),
            ("", "INSERT INTO ckv VALUES (2, 'b')", "44000 new row violates check option for view \"ckv\""),
            ("", "UPDATE ckv SET team = 'b'", "44000 new row violates check option for view \"ckv\""),
            ("", "SELECT * FROM ck", "1|a; SELECT 1"),
            // One with a WITH, and a view over it.
            ("", "UPDATE wv SET a = 1", "55000 cannot update view \"wv\""),
            ("", "INSERT INTO wvv VALUES (9, 9)", "55000 cannot insert into view \"wv\""),
            ("", "MERGE INTO wv USING s ON k = id WHEN MATCHED THEN DELETE", "55000 cannot delete from view \"wv\""),
            (
                "",
                "SELECT table_name, is_updatable FROM information_schema.views WHERE table_name IN ('wv', 'wvv') ORDER BY 1",
                "wv|NO; wvv|NO; SELECT 2",
            ),
            // SET ... = DEFAULT is the view's default, or NULL: the table's is
            // for an INSERT alone.
            ("", "INSERT INTO dv (id, a, b) VALUES (1, 5, 5)", "INSERT 0 1"),
            ("", "UPDATE dv SET a = DEFAULT, b = DEFAULT WHERE id = 1", "UPDATE 1"),
            ("", "SELECT * FROM d", "1|70|NULL; SELECT 1"),
            ("", "UPDATE d SET a = 3, b = 3", "UPDATE 1"),
            ("", "INSERT INTO dv (id, a) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET b = DEFAULT, a = DEFAULT", "INSERT 0 1"),
            ("", "SELECT * FROM d", "1|70|NULL; SELECT 1"),
            ("", "UPDATE d SET a = 3, b = 3", "UPDATE 1"),
            ("", "MERGE INTO dv USING s ON k = id WHEN MATCHED THEN UPDATE SET b = DEFAULT", "MERGE 1"),
            ("", "SELECT * FROM d", "1|3|NULL; SELECT 1"),
            // A domain's own default is of the view's column too.
            ("", "INSERT INTO dtv VALUES (1, 1, 1)", "INSERT 0 1"),
            ("", "UPDATE dtv SET d = DEFAULT RETURNING d", "42; UPDATE 1"),
            ("", "UPDATE dt SET d = 1", "UPDATE 1"),
            ("", "INSERT INTO dtv (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET (d, a) = (DEFAULT, DEFAULT) RETURNING d, a", "42|NULL; INSERT 0 1"),
            ("", "UPDATE dv SET a = 1, a2 = 2", "42601 multiple assignments to same column \"a\""),
            // A default is judged when it is given.
            ("", "ALTER VIEW dv ALTER a SET DEFAULT 'word'", "22P02 invalid input syntax for type integer: \"word\""),
            (
                "",
                "ALTER VIEW dv ALTER a SET DEFAULT true",
                "42804 column \"a\" is of type integer but default expression is of type boolean",
            ),
            (
                "",
                "ALTER VIEW dv ALTER a SET DEFAULT (1 = 1)",
                "42804 column \"a\" is of type integer but default expression is of type boolean",
            ),
            (
                "",
                "ALTER TABLE d ALTER a SET DEFAULT (true)",
                "42804 column \"a\" is of type integer but default expression is of type boolean",
            ),
            // (In the words CREATE TABLE has for it.)
            (
                "",
                "ALTER TABLE d ALTER a SET DEFAULT 'word'",
                "22P02 invalid input syntax for type integer: \"word\"",
            ),
            ("", "INSERT INTO d (id) VALUES (2)", "INSERT 0 1"),
            ("", "SELECT * FROM d WHERE id = 2", "2|7|8; SELECT 1"),
            ("", "TRUNCATE mv", "42809 \"mv\" is not a table"),
            ("", "TRUNCATE sq", "42809 \"sq\" is not a table"),
            ("", "TRUNCATE d_a", "42809 \"d_a\" is not a table"),
            ("", "TRUNCATE t, dv", "42809 \"dv\" is not a table"),
            ("", "SELECT count(*) FROM t", "2; SELECT 1"),
        ],
    )
    .await;
}

/// A view made, written and dropped in a block that is rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_of_an_open_transaction_is_written_in_it() {
    check(
        &["CREATE TABLE t (id INT PRIMARY KEY, a INT)"],
        &[
            ("", "BEGIN", "BEGIN"),
            ("", "CREATE VIEW v AS SELECT id AS k, a FROM t WITH CHECK OPTION", "CREATE VIEW"),
            ("", "INSERT INTO v VALUES (1, 1) RETURNING k", "1; INSERT 0 1"),
            ("", "ALTER VIEW v ALTER a SET DEFAULT 5", "ALTER VIEW"),
            ("", "INSERT INTO v (k) VALUES (2) RETURNING a", "5; INSERT 0 1"),
            ("", "ROLLBACK", "ROLLBACK"),
            ("", "SELECT count(*) FROM t", "0; SELECT 1"),
            ("", "INSERT INTO v VALUES (1, 1)", "42P01 relation \"v\" does not exist"),
        ],
    )
    .await;
}

/// The view follows its column to the new name, and so does a write of it that
/// waited for the table meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_waited_reads_its_view_again() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let mut other = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)",
        "INSERT INTO t VALUES (1, 10, 20)",
        "CREATE VIEW v AS SELECT id, a AS x FROM t",
        "BEGIN",
        "ALTER TABLE t RENAME COLUMN a TO c",
        "ALTER TABLE t RENAME COLUMN b TO a",
        "ALTER TABLE t RENAME COLUMN c TO b",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let (wrote, ended) = tokio::join!(said(&db, &mut other, "UPDATE v SET x = 5 WHERE id = 1 RETURNING *"), async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        said(&db, &mut s, "COMMIT").await
    });
    assert_eq!(ended, "COMMIT");
    assert_eq!(wrote, "1|5; UPDATE 1");
    assert_eq!(said(&db, &mut s, "SELECT id, a, b FROM t").await, "1|20|5; SELECT 1");
}

/// A write that a view's triggers do, as a part of a `WITH`: each part reads
/// what was there when the statement began and what another returned, and the
/// statement triggers fire once. As PostgreSQL 18 answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_of_a_with_is_done_by_a_views_triggers() {
    let lg = "SELECT string_agg(m, ', ' ORDER BY n) FROM lg";
    let base = "SELECT string_agg(id || ':' || a, ' ' ORDER BY id) FROM base";
    check(
        &[
            "CREATE TABLE lg (n serial PRIMARY KEY, m text)",
            "CREATE TABLE base (id INT PRIMARY KEY, a INT)",
            "CREATE VIEW v AS SELECT id, a FROM base",
            "CREATE FUNCTION st() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) SELECT tg_op || ' ' || tg_when || ' ' || count(*) FROM base; RETURN NULL; END $$",
            "CREATE FUNCTION io() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF tg_op = 'DELETE' THEN DELETE FROM base WHERE id = old.id; RETURN old; END IF; \
             IF new.a = 99 THEN RETURN NULL; END IF; \
             IF tg_op = 'INSERT' THEN INSERT INTO base VALUES (new.id, new.a); \
             ELSE UPDATE base SET a = new.a WHERE id = old.id; END IF; RETURN new; END $$",
            "CREATE TRIGGER a BEFORE INSERT OR UPDATE OR DELETE ON v FOR EACH STATEMENT EXECUTE FUNCTION st()",
            "CREATE TRIGGER b AFTER INSERT OR UPDATE OR DELETE ON v FOR EACH STATEMENT EXECUTE FUNCTION st()",
            "CREATE TRIGGER c INSTEAD OF INSERT OR UPDATE OR DELETE ON v FOR EACH ROW EXECUTE FUNCTION io()",
            "CREATE TABLE src (id INT PRIMARY KEY, a INT)",
            "INSERT INTO src VALUES (1, 10), (2, 99), (3, 30)",
            "CREATE TABLE o (id INT, a INT)",
        ],
        &[
            (
                "",
                "WITH x AS (INSERT INTO v SELECT * FROM src RETURNING id, a) SELECT sum(id), count(*), (SELECT count(*) FROM v) FROM x",
                "4|2|0; SELECT 1",
            ),
            ("", lg, "INSERT BEFORE 0, INSERT AFTER 2; SELECT 1"),
            ("", base, "1:10 3:30; SELECT 1"),
            ("", "DELETE FROM lg", "DELETE 2"),
            (
                "",
                "WITH x AS (UPDATE v SET a = a + 1 RETURNING id, a), y AS (SELECT * FROM x ORDER BY id) INSERT INTO o SELECT * FROM y RETURNING *",
                "1|11; 3|31; INSERT 0 2",
            ),
            ("", lg, "UPDATE BEFORE 2, UPDATE AFTER 2; SELECT 1"),
            ("", "DELETE FROM lg", "DELETE 2"),
            (
                "",
                "WITH x AS (DELETE FROM v WHERE id = 1 RETURNING id), y AS (INSERT INTO v VALUES (7, 70) RETURNING id) \
                 SELECT (SELECT id FROM x), (SELECT id FROM y), (SELECT count(*) FROM base)",
                "1|7|2; SELECT 1",
            ),
            ("", lg, "DELETE BEFORE 2, INSERT BEFORE 1, DELETE AFTER 2, INSERT AFTER 2; SELECT 1"),
            ("", base, "3:31 7:70; SELECT 1"),
            ("", "DELETE FROM lg", "DELETE 4"),
            ("", "WITH x AS (INSERT INTO src VALUES (8, 80) RETURNING *) INSERT INTO v SELECT * FROM x RETURNING id", "8; INSERT 0 1"),
            // It does not see the row the other part adds.
            ("", "WITH x AS (INSERT INTO src VALUES (9, 90)) INSERT INTO v SELECT id + 100, a FROM src", "INSERT 0 3"),
            ("", base, "3:31 7:70 8:80 101:10 103:30 108:80; SELECT 1"),
            ("", "WITH x AS (INSERT INTO v VALUES (20, 1)), y AS (UPDATE src SET a = 0 WHERE id = 1) SELECT 1", "1; SELECT 1"),
            ("", "SELECT count(*), (SELECT a FROM src WHERE id = 1) FROM base", "7|0; SELECT 1"),
            // Nothing is written of a statement that is refused.
            (
                "",
                "WITH x AS (INSERT INTO v VALUES (21, 1)), y AS (UPDATE src SET a = 1), z AS (DELETE FROM src) SELECT 1",
                "0A000 a WITH that writes a view by its INSTEAD OF triggers and changes rows of one table in two parts is not supported",
            ),
            ("", "SELECT count(*) FROM base", "7; SELECT 1"),
        ],
    )
    .await;
}

/// The name of a view that was dropped is the next table's own: its rows are
/// locked and written as any table's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_with_the_name_of_a_dropped_view() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE zb (id INT PRIMARY KEY, v INT)",
        "INSERT INTO zb VALUES (1, 10)",
        "CREATE FUNCTION zf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (kind, block) in [("VIEW", false), ("MATERIALIZED VIEW", false), ("VIEW", true)] {
        ok(&db, &mut s, &format!("CREATE {kind} zt AS SELECT id, v FROM zb")).await;
        assert_eq!(said(&db, &mut s, "SELECT v FROM zt").await, said(&db, &mut s, "SELECT v FROM zb").await, "{kind}");
        if block {
            ok(&db, &mut s, "BEGIN").await;
        }
        ok(&db, &mut s, &format!("DROP {kind} zt")).await;
        ok(&db, &mut s, "CREATE TABLE zt (id INT PRIMARY KEY, v INT)").await;
        if block {
            ok(&db, &mut s, "COMMIT").await;
        }
        ok(&db, &mut s, "INSERT INTO zt VALUES (1, 1), (2, 2)").await;
        let read = said(&db, &mut s, "SELECT v FROM zt WHERE id = 1 FOR UPDATE").await;
        assert!(read.starts_with('1') && !read.contains("54001"), "{kind} {block}: {read}");
        ok(&db, &mut s, "CREATE TRIGGER zg BEFORE UPDATE ON zt FOR EACH ROW EXECUTE FUNCTION zf()").await;
        ok(&db, &mut s, "UPDATE zt SET v = v + 5 WHERE id = 1").await;
        ok(&db, &mut s, "DELETE FROM zt WHERE id = 2").await;
        let read = said(&db, &mut s, "SELECT id, v FROM zt").await;
        assert!(read.starts_with("1|6"), "{kind} {block}: {read}");
        ok(&db, &mut s, "DROP TABLE zt").await;
    }
    // A block that is undone gives the view its name back.
    ok(&db, &mut s, "CREATE VIEW zt AS SELECT id, v FROM zb").await;
    for sql in ["BEGIN", "DROP VIEW zt", "CREATE TABLE zt (id INT PRIMARY KEY, v INT)", "ROLLBACK"] {
        ok(&db, &mut s, sql).await;
    }
    let read = said(&db, &mut s, "SELECT v FROM zt FOR UPDATE").await;
    assert!(read.starts_with("10"), "{read}");
}

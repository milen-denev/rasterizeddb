//! Which columns a role with column grants reads, wherever a statement reads
//! them. Every answer is PostgreSQL 18's.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use super::roles_tests::{act_as, roles};
use super::untyped_param_tests::{bound, kinds};
use super::*;

/// Runs each statement in a block that is rolled back: refused with 42501
/// where the bool says so, run otherwise.
async fn all(db: &Arc<Database>, s: &mut Session, using: &str, cases: &[(&str, bool)]) {
    let mut wrong = Vec::new();
    for (sql, refused) in cases {
        q(db, s, "BEGIN").await.unwrap();
        let got = q(db, s, sql).await;
        q(db, s, "ROLLBACK").await.unwrap();
        let right = match &got {
            Ok(_) => !refused,
            Err(e) => *refused && e.contains("42501") && e.contains("permission denied for"),
        };
        if !right {
            wrong.push(format!("{sql}: {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "tables{using}:\n{}", wrong.join("\n"));
}

/// `emp` (whose `salary` `r1` may not read), `oth`, a view of it, and `lg`,
/// which `r1` may only add to.
async fn tables(db: &Arc<Database>, s: &mut Session, using: &str) {
    for sql in [
        "DROP VIEW IF EXISTS ov".to_string(),
        "DROP TABLE IF EXISTS emp".to_string(),
        "DROP TABLE IF EXISTS oth".to_string(),
        "DROP TABLE IF EXISTS lg".to_string(),
        format!("CREATE TABLE emp (id int primary key, name text, salary int){using}"),
        format!("CREATE TABLE oth (id int primary key, salary int, e int){using}"),
        format!("CREATE TABLE lg (id int primary key, msg text){using}"),
        "INSERT INTO emp VALUES (1, 'ann', 100), (2, 'bob', 200)".to_string(),
        "INSERT INTO oth VALUES (1, 7, 1), (2, 8, 2)".to_string(),
        "CREATE VIEW ov AS SELECT id FROM oth".to_string(),
        "GRANT SELECT (id, name), INSERT, UPDATE, DELETE ON emp TO r1".to_string(),
        "GRANT SELECT ON ov, oth TO r1".to_string(),
        "GRANT INSERT ON lg TO r1".to_string(),
        "GRANT INSERT, UPDATE, DELETE ON emp TO r2".to_string(),
        "GRANT INSERT ON emp TO r3".to_string(),
        "GRANT SELECT (id, name, salary) ON emp TO r4".to_string(),
        "GRANT INSERT (id, name), SELECT (id), UPDATE (name) ON emp TO r5".to_string(),
    ] {
        ok(db, s, &sql).await;
    }
}

/// EXPLAIN asks what the statement would, though it runs nothing: the plan
/// was shown to a role that may read none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_asks_for_the_rights_of_its_statement() {
    let cases: &[(&str, bool)] = &[
        ("SELECT id, name FROM emp", false),
        ("SELECT salary FROM emp", true),
        ("SELECT * FROM emp", true),
        ("SELECT id FROM emp WHERE salary = 1", true),
        ("SELECT count(*) FROM emp", false),
        ("TABLE emp", true),
        ("SELECT id FROM emp FOR UPDATE", false),
        ("WITH w AS (SELECT * FROM lg) SELECT 1 FROM w", true),
        // A view is read with its owner's rights, once it may be.
        ("SELECT * FROM salaries", false),
        ("SELECT * FROM closed", true),
        ("INSERT INTO lg VALUES (1, 'x')", false),
        ("INSERT INTO oth VALUES (1, 1, 1)", true),
        ("UPDATE emp SET name = 'q' WHERE id = 1", false),
        ("UPDATE emp SET name = salary::text", true),
        ("UPDATE oth SET e = 1", true),
        ("DELETE FROM emp WHERE id = 1", false),
        ("DELETE FROM oth", true),
        ("MERGE INTO emp USING oth ON emp.id = oth.id WHEN MATCHED THEN DELETE", false),
        ("MERGE INTO emp USING oth ON emp.id = oth.id WHEN MATCHED AND emp.salary > 1 THEN DELETE", true),
        ("MERGE INTO oth USING emp ON emp.id = oth.id WHEN MATCHED THEN DELETE", true),
        ("CREATE TABLE copied AS SELECT salary FROM emp", true),
        ("SELECT shut(1)", true),
        ("SELECT shut(id) FROM emp", true),
        ("SELECT open_to_all(1)", false),
        ("EXECUTE paid", true),
        ("EXECUTE named", false),
        ("SELECT 1", false),
        ("VALUES (1)", false),
    ];
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1", "r2", "r3", "r4", "r5"]).await;
    for using in kinds() {
        act_as(&mut s, None);
        for view in ["salaries", "closed"] {
            ok(&db, &mut s, &format!("DROP VIEW IF EXISTS {view}")).await;
        }
        tables(&db, &mut s, using).await;
        for sql in [
            "CREATE VIEW salaries AS SELECT salary FROM emp",
            "CREATE VIEW closed AS SELECT id FROM emp",
            "GRANT SELECT ON salaries TO r1",
            "CREATE OR REPLACE FUNCTION shut(a int) RETURNS int LANGUAGE sql AS 'SELECT a'",
            "REVOKE EXECUTE ON FUNCTION shut(int) FROM PUBLIC",
            "CREATE OR REPLACE FUNCTION open_to_all(a int) RETURNS int LANGUAGE sql AS 'SELECT a'",
            "DEALLOCATE ALL",
            "PREPARE paid AS SELECT salary FROM emp",
            "PREPARE named AS SELECT name FROM emp",
        ] {
            ok(&db, &mut s, sql).await;
        }
        act_as(&mut s, Some("r1"));
        for form in ["EXPLAIN ", "EXPLAIN (FORMAT JSON) "] {
            let explained: Vec<(String, bool)> = cases.iter().map(|(sql, refused)| (format!("{form}{sql}"), *refused)).collect();
            let explained: Vec<(&str, bool)> = explained.iter().map(|(sql, refused)| (sql.as_str(), *refused)).collect();
            all(&db, &mut s, using, &explained).await;
        }
        act_as(&mut s, None);
        ok(&db, &mut s, "EXPLAIN SELECT salary FROM emp").await;
    }
    for sql in [
        "CREATE TABLE parted (id int, secret int) PARTITION BY RANGE (id)",
        "CREATE TABLE parted_1 PARTITION OF parted FOR VALUES FROM (0) TO (10)",
        "GRANT SELECT (id) ON parted TO r1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("r1"));
    let cases = [("EXPLAIN SELECT id FROM parted", false), ("EXPLAIN SELECT secret FROM parted", true), ("EXPLAIN SELECT id FROM parted_1", true)];
    all(&db, &mut s, "", &cases).await;
}

const READS: &[(&str, bool)] = &[
    ("SELECT row_to_json(e) FROM ov v JOIN emp e ON e.id = v.id", true),
    ("SELECT json_agg(e) FROM ov v JOIN emp e ON e.id = v.id", true),
    ("SELECT (SELECT to_jsonb(e) FROM emp e WHERE e.id = v.id) FROM ov v", true),
    ("SELECT v.id FROM ov v WHERE EXISTS (SELECT 1 FROM emp a WHERE a.id = v.id AND to_jsonb(a)->>'salary' = '200')", true),
    ("SELECT v.id, l.j FROM ov v, LATERAL (SELECT to_jsonb(e) AS j FROM emp e WHERE e.id = v.id) l", true),
    ("COPY (SELECT row_to_json(e) FROM ov v JOIN emp e ON e.id = v.id) TO STDOUT", true),
    ("SELECT row_to_json(e) FROM emp e", true),
    ("SELECT * FROM emp", true),
    ("SELECT emp.* FROM emp", true),
    ("SELECT c FROM emp AS x(a, b, c)", true),
    ("SELECT id FROM emp ORDER BY salary", true),
    ("SELECT id FROM emp GROUP BY id HAVING max(salary) > 1", true),
    ("SELECT id, row_number() OVER (ORDER BY salary) FROM emp", true),
    ("SELECT count(*) FROM emp NATURAL JOIN oth", true),
    ("SELECT id FROM oth WHERE EXISTS (SELECT 1 FROM emp WHERE id = salary)", true),
    ("(SELECT id FROM emp) UNION SELECT salary FROM emp", true),
    ("WITH w AS (SELECT * FROM emp) SELECT id FROM w", true),
    // A WITH query of the table's own name reads the table.
    ("WITH emp AS (SELECT * FROM emp) SELECT * FROM emp", true),
    ("WITH emp AS (SELECT id, name FROM emp) SELECT * FROM emp", false),
    ("SELECT 1 AS set, salary = 200 FROM emp", true),
    ("SELECT e.id FROM (emp e JOIN ov o ON salary = 200)", true),
    ("SELECT e.id FROM (emp e JOIN ov o ON name = 'ann')", false),
    // What is read is another relation's, or an alias.
    ("SELECT a FROM emp AS x(a, b, c)", false),
    ("SELECT e.id, o.salary FROM emp e JOIN oth o ON o.id = e.id", false),
    ("SELECT o.* FROM oth o JOIN emp e ON e.id = o.id", false),
    ("SELECT * FROM (SELECT id, name FROM emp) x", false),
    ("WITH w AS (SELECT id, name FROM emp) SELECT * FROM w", false),
    ("WITH w (salary) AS (SELECT id FROM emp) SELECT salary FROM w", false),
    ("SELECT id AS salary FROM emp ORDER BY salary", false),
    ("SELECT id FROM oth WHERE EXISTS (SELECT 1 FROM emp WHERE emp.id = oth.salary)", false),
    ("SELECT emp.id FROM emp, ov WHERE emp.id = ov.id AND ov.id * emp.id > 0", false),
    ("SELECT count(*) FROM emp", false),
    ("COPY (SELECT id FROM emp) TO STDOUT", false),
];

const WRITES: &[(&str, bool)] = &[
    ("UPDATE emp SET name = 'q' WHERE id = 1 RETURNING salary", true),
    ("UPDATE emp SET name = salary::text WHERE id = 2", true),
    ("UPDATE emp SET salary = salary + 1 WHERE id = 2", true),
    ("UPDATE emp SET name = 'q' WHERE salary = 200", true),
    ("UPDATE emp SET salary = 200 WHERE id = 2 RETURNING *", true),
    ("UPDATE emp SET name = 'q' RETURNING to_jsonb(emp)", true),
    ("UPDATE emp SET name = 'q' FROM oth o WHERE o.id = emp.salary", true),
    ("INSERT INTO emp (id, name) VALUES (1, 'n') ON CONFLICT (id) DO UPDATE SET name = 'k' RETURNING to_jsonb(emp)", true),
    ("INSERT INTO emp (id, name, salary) VALUES (1, 'n', 1) ON CONFLICT (id) DO UPDATE SET salary = emp.salary", true),
    ("INSERT INTO emp (id, name, salary) VALUES (1, 'n', 1) ON CONFLICT (id) DO UPDATE SET salary = excluded.salary", true),
    ("INSERT INTO emp (id, name) VALUES (1, 'n') ON CONFLICT (id) DO UPDATE SET name = 'k' WHERE emp.salary > 0", true),
    ("INSERT INTO emp VALUES (9, 'n', 1) RETURNING salary", true),
    ("INSERT INTO lg (id, msg) SELECT id, salary::text FROM emp", true),
    ("INSERT INTO lg (id, msg) VALUES (1, 'x') RETURNING id", true),
    ("DELETE FROM emp WHERE salary = 200", true),
    ("DELETE FROM emp WHERE id = 1 RETURNING salary", true),
    ("DELETE FROM emp e USING oth o WHERE o.id = e.salary", true),
    ("WITH w AS (DELETE FROM emp WHERE id = 1 RETURNING salary) SELECT * FROM w", true),
    ("WITH emp AS (SELECT 1 AS id, 2 AS salary) UPDATE emp SET name = salary::text WHERE id = 1", true),
    ("INSERT INTO lg (id, msg) SELECT e.id, 'x' FROM emp e, ov conflict WHERE salary > 100", true),
    ("UPDATE emp SET salary = 5", false),
    ("UPDATE emp SET salary = 5 WHERE id = 1 RETURNING id, name", false),
    ("UPDATE emp SET (name, salary) = ('bob', 5) WHERE id = 2", false),
    ("UPDATE emp SET salary = o.salary FROM oth o WHERE o.id = emp.id", false),
    ("UPDATE emp SET name = (SELECT max(salary)::text FROM oth) WHERE id = 1", false),
    ("INSERT INTO emp (id, name, salary) VALUES (1, 'n', 1) ON CONFLICT (id) DO UPDATE SET name = excluded.name, salary = 3", false),
    ("INSERT INTO emp SELECT id + 100, 'x', salary FROM oth", false),
    ("INSERT INTO emp (id, salary) SELECT o.id + 100, o.salary FROM oth o RETURNING id", false),
    ("INSERT INTO lg (id, msg) SELECT id, name FROM emp", false),
    ("INSERT INTO lg VALUES (1, 'x')", false),
    ("DELETE FROM emp WHERE id = 1", false),
    ("DELETE FROM emp e USING oth o WHERE o.salary = e.id", false),
    ("WITH w AS (DELETE FROM emp WHERE id = 1 RETURNING id) SELECT * FROM w", false),
];

/// Of roles with rights to the table and none, or few, to read it.
const OTHERS: &[(&str, &[(&str, bool)])] = &[
    (
        "r2",
        &[
            ("UPDATE emp SET name = 'x' WHERE id = 2", true),
            ("DELETE FROM emp WHERE id = 2", true),
            ("INSERT INTO emp VALUES (50, 'z', 1) RETURNING id", true),
            ("INSERT INTO emp VALUES (1, 'z', 1) ON CONFLICT (id) DO NOTHING", true),
            ("INSERT INTO emp VALUES (1, 'z', 1) ON CONFLICT DO NOTHING", false),
            ("INSERT INTO emp VALUES (51, 'z', 1)", false),
            ("UPDATE emp SET salary = 5", false),
            ("DELETE FROM emp", false),
        ],
    ),
    (
        "r3",
        &[
            ("INSERT INTO emp VALUES (1, 'z', 1) ON CONFLICT (id) DO UPDATE SET name = 'z'", true),
            ("INSERT INTO emp VALUES (1, 'z', 1) ON CONFLICT DO NOTHING", false),
        ],
    ),
    ("r4", &[("SELECT * FROM emp", false), ("SELECT row_to_json(emp) FROM emp", false), ("SELECT count(*) FROM emp", false)]),
    (
        "r5",
        &[
            ("INSERT INTO emp (id, name) VALUES (7, 's') ON CONFLICT (id) DO UPDATE SET id = 8", true),
            ("INSERT INTO emp (id, name) VALUES (7, 's') ON CONFLICT (id) DO UPDATE SET name = excluded.name", true),
            ("UPDATE emp SET name = name || 'x' WHERE id = 1", true),
            ("INSERT INTO emp VALUES (9, 's', 1)", true),
            ("INSERT INTO emp (id, name) VALUES (7, 's') ON CONFLICT (id) DO UPDATE SET name = 't'", false),
            ("INSERT INTO emp AS e (id, name) VALUES (8, 's')", false),
            ("INSERT INTO emp VALUES (9, 's')", false),
            ("UPDATE emp AS e SET name = 'x' WHERE e.id = 1", false),
        ],
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_is_read_wherever_a_statement_names_it() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1", "r2", "r3", "r4", "r5"]).await;
    for using in kinds() {
        act_as(&mut s, None);
        tables(&db, &mut s, using).await;
        act_as(&mut s, Some("r1"));
        all(&db, &mut s, using, READS).await;
        all(&db, &mut s, using, WRITES).await;
        for (role, cases) in OTHERS {
            act_as(&mut s, Some(role));
            all(&db, &mut s, using, cases).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_write_asks_for_what_it_reads() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1", "r2", "r3", "r4", "r5"]).await;
    tables(&db, &mut s, "").await;
    act_as(&mut s, Some("r1"));
    for (sql, value) in [
        ("SELECT row_to_json(e) FROM ov v JOIN emp e ON e.id = v.id WHERE e.id = $1", "1"),
        ("UPDATE emp SET name = 'x' WHERE id = $1 RETURNING salary", "1"),
        ("DELETE FROM emp WHERE salary = $1", "200"),
    ] {
        let e = bound(&db, &mut s, sql, &[value]).await.expect_err(sql);
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    let sql = "UPDATE emp SET salary = 100 WHERE id = $1 RETURNING name";
    assert_eq!(bound(&db, &mut s, sql, &["1"]).await.unwrap(), [[Some("ann".to_string())]]);
}

/// A view and a `SECURITY DEFINER` function read with their owner's column
/// grants; what the engine reads for a foreign key or a trigger is asked of
/// nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owners_foreign_keys_and_triggers() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1", "r2", "r3", "r4", "r5", "maker", "reader"]).await;
    tables(&db, &mut s, "").await;
    for sql in [
        "GRANT CREATE ON SCHEMA public TO maker",
        "GRANT SELECT (id, name) ON emp TO maker",
        "CREATE TABLE par (id int primary key, x int)",
        "CREATE TABLE chi (id int primary key, pid int REFERENCES par (id) ON DELETE CASCADE)",
        "INSERT INTO par VALUES (1, 1), (2, 2)",
        "INSERT INTO chi VALUES (1, 1)",
        "GRANT INSERT ON chi TO r2",
        "GRANT DELETE, SELECT (id) ON par TO r2",
        "CREATE FUNCTION trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.name := NEW.salary::text; RETURN NEW; END $$",
        "CREATE TRIGGER tt BEFORE UPDATE ON emp FOR EACH ROW EXECUTE FUNCTION trg()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("maker"));
    ok(&db, &mut s, "CREATE VIEW mv AS SELECT id, name FROM emp").await;
    ok(&db, &mut s, "GRANT SELECT ON mv TO reader").await;
    for (name, column) in [("fname", "count(name)"), ("fsalary", "sum(salary)")] {
        let body = format!("SELECT {column} FROM emp");
        ok(&db, &mut s, &format!("CREATE FUNCTION {name}() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS '{body}'")).await;
    }
    act_as(&mut s, Some("reader"));
    all(&db, &mut s, "", &[("SELECT * FROM mv", false), ("SELECT fname()", false), ("SELECT fsalary()", true)]).await;
    act_as(&mut s, Some("r2"));
    let cases = [
        ("INSERT INTO chi VALUES (2, 2)", false),
        ("DELETE FROM par WHERE id = 1", false),
        ("DELETE FROM par WHERE x = 1", true),
        ("UPDATE emp SET salary = 8", false),
        ("UPDATE emp SET salary = 8 RETURNING name", true),
    ];
    all(&db, &mut s, "", &cases).await;
}

/// A `MERGE` asks for the columns of its source it names, and for those
/// alone: under any clause, with its table's name and without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_reads_the_source_columns_it_names() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1", "r2", "r3", "r4", "r5"]).await;
    tables(&db, &mut s, "").await;
    for sql in [
        "CREATE TABLE tg (id int primary key, v text)",
        "INSERT INTO tg VALUES (1, 'x')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON tg TO r1, r4, r5",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("r1"));
    let named = [
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = e.name WHEN NOT MATCHED THEN INSERT VALUES (e.id, e.name)", false),
        ("MERGE INTO tg USING emp ON tg.id = emp.id WHEN MATCHED THEN UPDATE SET v = name", false),
        ("MERGE INTO tg USING emp AS e ON tg.id = 1 WHEN MATCHED AND e.id = 1 THEN DELETE", false),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = 'salary' RETURNING tg.v, e.name", false),
        ("WITH w AS (SELECT 'q' AS q) MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = (SELECT q FROM w)", false),
        ("MERGE INTO tg USING (SELECT id FROM emp) e ON tg.id = e.id WHEN MATCHED THEN DELETE", false),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = e.salary::text", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = salary::text", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id AND salary > 1 WHEN MATCHED THEN DELETE", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED AND false AND e.salary > 1 THEN DELETE", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN NOT MATCHED THEN INSERT VALUES (e.id, e.salary::text)", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = '1' RETURNING salary", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = '1' RETURNING e.*", true),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = '1' RETURNING *", true),
        ("MERGE INTO tg USING (SELECT * FROM emp) e ON tg.id = e.id WHEN MATCHED THEN DELETE", true),
    ];
    all(&db, &mut s, "", &named).await;
    // Every column by name, and one alone.
    act_as(&mut s, Some("r4"));
    all(&db, &mut s, "", &[("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = '1' RETURNING *", false)]).await;
    act_as(&mut s, Some("r5"));
    let one = [
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN DELETE", false),
        ("MERGE INTO tg USING emp e ON tg.id = e.id WHEN MATCHED THEN UPDATE SET v = e.name", true),
    ];
    all(&db, &mut s, "", &one).await;
}

/// A `MERGE` asks for the columns of its target it reads, and for each right
/// its clauses need, whether or not a row comes to them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_reads_the_target_columns_it_names() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1", "r2", "r3"]).await;
    for sql in [
        "CREATE TABLE mt (id int primary key, a int, b int)",
        "CREATE TABLE ms (id int primary key, x int)",
        "INSERT INTO mt VALUES (1, 1, 1), (2, 2, 2)",
        "INSERT INTO ms VALUES (1, 10), (3, 30)",
        "CREATE FUNCTION top_b() RETURNS int LANGUAGE sql AS 'SELECT max(b) FROM mt'",
        "GRANT SELECT ON ms TO r1, r2, r3",
        "GRANT SELECT (id), UPDATE (a), INSERT (id, a) ON mt TO r1",
        "GRANT UPDATE (a) ON mt TO r2",
        "GRANT SELECT (id), DELETE ON mt TO r3",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("r1"));
    let on = "MERGE INTO mt USING ms ON mt.id = ms.id WHEN";
    let cases: Vec<(String, bool)> = [
        ("MATCHED THEN UPDATE SET a = ms.x", false),
        ("MATCHED THEN UPDATE SET a = ms.x WHEN NOT MATCHED THEN INSERT (id, a) VALUES (ms.id, ms.x)", false),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING mt.id, old.id", false),
        ("MATCHED THEN DO NOTHING", false),
        ("MATCHED THEN UPDATE SET a = (SELECT max(m.id) FROM mt m)", false),
        ("MATCHED AND mt.b = 1 THEN UPDATE SET a = ms.x", true),
        ("MATCHED THEN UPDATE SET b = ms.x", true),
        ("MATCHED THEN UPDATE SET a = mt.a + 1", true),
        ("MATCHED THEN UPDATE SET a = (SELECT max(m.b) FROM mt m)", true),
        ("MATCHED THEN UPDATE SET a = top_b()", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING mt.b", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING old.b", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING *", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING mt", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING old", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING to_json(new)", true),
        ("MATCHED THEN UPDATE SET a = 1 RETURNING ms, new.id", false),
        ("MATCHED AND mt IS NOT NULL THEN UPDATE SET a = 1", true),
        ("MATCHED AND false THEN DELETE", true),
        ("NOT MATCHED THEN INSERT VALUES (ms.id, 1, 1)", true),
        ("NOT MATCHED BY SOURCE THEN UPDATE SET a = 0", false),
        ("NOT MATCHED BY SOURCE AND b = 2 THEN UPDATE SET a = 0", true),
    ]
    .iter()
    .map(|(rest, refused)| (format!("{on} {rest}"), *refused))
    .collect();
    let cases: Vec<(&str, bool)> = cases.iter().map(|(sql, refused)| (sql.as_str(), *refused)).collect();
    all(&db, &mut s, "", &cases).await;
    act_as(&mut s, Some("r2"));
    let none = [
        ("MERGE INTO mt USING ms ON true AND ms.id = 1 WHEN MATCHED THEN UPDATE SET a = 1", false),
        ("MERGE INTO mt USING ms ON ms.id = 1 WHEN MATCHED THEN DO NOTHING", true),
        ("MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET a = 1", true),
    ];
    all(&db, &mut s, "", &none).await;
    act_as(&mut s, Some("r3"));
    all(&db, &mut s, "", &[(&format!("{on} MATCHED THEN DELETE"), false)]).await;
    act_as(&mut s, Some("r1"));
    ok(&db, &mut s, &format!("{on} MATCHED THEN UPDATE SET a = ms.x WHEN NOT MATCHED THEN INSERT (id, a) VALUES (ms.id, ms.x)")).await;
    act_as(&mut s, None);
    let rows = q(&db, &mut s, "SELECT string_agg(id || ':' || a, ',' ORDER BY id) FROM mt").await.unwrap();
    assert_eq!(rows, vec![vec![Some("1:10,2:2,3:30".to_string())]]);
}

/// A row lock asks UPDATE of the tables whose rows it locks, and of no other
/// the statement reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_lock_asks_for_what_it_locks() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1"]).await;
    for sql in [
        "CREATE TABLE la (id int primary key, v int)",
        "CREATE TABLE lb (id int primary key, v int)",
        "CREATE TABLE lc (id int)",
        "INSERT INTO la VALUES (1, 1), (2, 2)",
        "INSERT INTO lb VALUES (1, 1)",
        "GRANT SELECT ON la, lb TO r1",
        "GRANT UPDATE (v) ON la TO r1",
        "GRANT INSERT ON lc TO r1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("r1"));
    let cases = [
        ("SELECT la.id FROM la, lb WHERE la.id = lb.id FOR UPDATE OF la", false),
        ("SELECT id FROM la WHERE id IN (SELECT id FROM lb) FOR UPDATE", false),
        ("SELECT id, (SELECT max(v) FROM lb) FROM la FOR UPDATE", false),
        ("SELECT id FROM la WHERE EXISTS (SELECT 1 FROM lb WHERE lb.id = la.id) FOR SHARE", false),
        ("INSERT INTO lc SELECT id FROM la FOR UPDATE", false),
        ("SELECT la.id FROM la, lb WHERE la.id = lb.id FOR UPDATE", true),
        ("SELECT la.id FROM la, lb WHERE la.id = lb.id FOR UPDATE OF la FOR SHARE OF lb", true),
        ("SELECT q.id FROM (SELECT id FROM lb) q FOR UPDATE", true),
        ("INSERT INTO lc SELECT id FROM lb FOR UPDATE", true),
    ];
    all(&db, &mut s, "", &cases).await;
}

/// An `ALTER … USING f(a)` or an index over `f(a)` by who does not own the
/// table is refused for that, whatever its function is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_is_its_owners_before_a_function_is_looked_at() {
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["r1"]).await;
    for sql in [
        "CREATE TABLE la (id int primary key, v int)",
        "CREATE TABLE lb (id int primary key, v int)",
        "CREATE FUNCTION rf(int) RETURNS int LANGUAGE sql AS 'SELECT max(v) FROM lb'",
        "GRANT SELECT, UPDATE ON la, lb TO r1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("r1"));
    for sql in ["ALTER TABLE la ALTER COLUMN v TYPE bigint USING rf(v)", "CREATE INDEX la_f ON la (rf(v))"] {
        let error = q(&db, &mut s, sql).await.expect_err(sql);
        assert!(error.contains("42501") && error.contains("must be owner of table la"), "{sql}: {error}");
    }
}

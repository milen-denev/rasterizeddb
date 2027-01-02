//! Rights, row security and error details, as PostgreSQL 18 has them.

use super::owner_tests::{Session, ok, session};
use super::policy_paths_tests::{act_as, column, refused};
use super::*;

async fn all(db: &Arc<Database>, s: &mut Session, statements: &[&str]) {
    for sql in statements {
        ok(db, s, sql).await;
    }
}

/// A database with the roles `ra`, a member of `rg`, and `rb`.
async fn with_roles() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &["CREATE ROLE ra LOGIN PASSWORD 'pw'", "CREATE ROLE rb LOGIN PASSWORD 'pw'", "CREATE ROLE rg", "GRANT rg TO ra"],
    )
    .await;
    (db, s)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_asks_what_a_role_is_a_member_of() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE pa (id INT PRIMARY KEY, own TEXT, v INT)",
            "INSERT INTO pa VALUES (1, 'ra', 1), (2, 'rg', 2), (3, 'rb', 3)",
            "ALTER TABLE pa ENABLE ROW LEVEL SECURITY",
            "GRANT ALL ON pa TO ra, rb",
            "CREATE FUNCTION is_in(x TEXT) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT pg_has_role(current_user, x, 'member') $$",
        ],
    )
    .await;
    for (using, seen) in [
        ("pg_has_role(current_user, own, 'member')", vec!["1", "2"]),
        ("pg_has_role(own, 'USAGE')", vec!["1", "2"]),
        ("pg_has_role('rg', 'member')", vec!["1", "2", "3"]),
        ("pg_has_role(session_user, 'rg', 'member') AND v < 3", vec!["1", "2"]),
        ("is_in(own)", vec!["1", "2"]),
        ("has_table_privilege(current_user, 'pa', 'SELECT')", vec!["1", "2", "3"]),
        ("own IN (SELECT rolname FROM pg_roles WHERE pg_has_role(current_user, oid, 'member'))", vec!["1", "2"]),
    ] {
        act_as(&mut s, None);
        ok(&db, &mut s, &format!("CREATE POLICY p ON pa USING ({using})")).await;
        act_as(&mut s, Some("ra"));
        assert_eq!(column(&db, &mut s, "SELECT id FROM pa ORDER BY id").await, seen, "{using}");
        act_as(&mut s, None);
        ok(&db, &mut s, "DROP POLICY p ON pa").await;
    }
    ok(&db, &mut s, "CREATE POLICY p ON pa USING (pg_has_role(current_user, own, 'member'))").await;
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "UPDATE pa SET v = v + 1 RETURNING id").await.len(), 2);
    let e = refused(&db, &mut s, "INSERT INTO pa VALUES (4, 'rb', 1)").await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut s, "INSERT INTO pa VALUES (4, 'rg', 1)").await;
    act_as(&mut s, Some("rb"));
    assert_eq!(column(&db, &mut s, "SELECT id FROM pa").await, ["3"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_sql_functions_body_reads_the_session_of_its_caller() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE cu (id INT, who TEXT)",
            "INSERT INTO cu VALUES (1, 'ra'), (2, 'rb')",
            "CREATE TABLE nu (id INT)",
            "GRANT SELECT ON cu TO ra",
            "CREATE FUNCTION me() RETURNS TEXT LANGUAGE sql STABLE AS $$ SELECT current_user $$",
            "CREATE FUNCTION is_me(x TEXT) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT x = current_user $$",
            "CREATE FUNCTION may(x TEXT) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT has_table_privilege(x, 'SELECT') $$",
            "CREATE FUNCTION owner_is(x TEXT) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER AS $$ SELECT x = current_user $$",
        ],
    )
    .await;
    assert_eq!(column(&db, &mut s, "SELECT me() IS NOT NULL").await, ["t"]);
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "SELECT me() = 'ra'").await, ["t"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM cu WHERE is_me(who)").await, ["1"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM cu WHERE may('cu') ORDER BY id").await, ["1", "2"]);
    assert_eq!(column(&db, &mut s, "SELECT may('nu')").await, ["f"]);
    assert_eq!(column(&db, &mut s, "SELECT may('c' || 'u')").await, ["t"]);
    // A table's name out of a column.
    for asked in [
        "may(relname)",
        "has_table_privilege(relname, 'SELECT')",
        "has_table_privilege('public.' || relname, 'SELECT')",
        "has_table_privilege(oid, 'SELECT')",
    ] {
        let sql = format!("SELECT relname FROM pg_class WHERE relname IN ('cu', 'nu') AND {asked} ORDER BY relname");
        assert_eq!(column(&db, &mut s, &sql).await, ["cu"], "{asked}");
    }
    // One that runs as its owner has the owner for current_user.
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM cu WHERE owner_is(who)").await, ["0"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_item_may_have_the_name_of_a_table_the_role_may_not_read() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE secret (id INT, s TEXT)",
            "INSERT INTO secret VALUES (7, 'x')",
            "CREATE TABLE lk (id INT PRIMARY KEY, v INT)",
            "INSERT INTO lk VALUES (1, 1), (2, 2)",
            "GRANT ALL ON lk TO ra",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    for (sql, answer) in [
        ("WITH secret AS (SELECT 1 AS id) SELECT * FROM secret", vec!["1"]),
        ("WITH secret AS (SELECT 1 AS id) SELECT secret.id FROM secret ORDER BY secret.id", vec!["1"]),
        ("WITH secret AS (SELECT id FROM lk) SELECT z.id FROM (SELECT * FROM secret) z ORDER BY 1", vec!["1", "2"]),
        ("WITH secret AS (SELECT 1 AS id) SELECT (SELECT id FROM secret)", vec!["1"]),
        ("WITH secret AS (TABLE lk) TABLE secret ORDER BY id", vec!["1", "2"]),
        ("WITH RECURSIVE secret(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM secret WHERE id < 3) SELECT id FROM secret ORDER BY id", vec!["1", "2", "3"]),
        ("SELECT id FROM lk WHERE id IN (WITH secret AS (SELECT 2 AS id) SELECT id FROM secret)", vec!["2"]),
        ("WITH secret AS (SELECT id FROM lk WHERE id = 1) UPDATE lk SET v = 5 FROM secret WHERE secret.id = lk.id RETURNING lk.v", vec!["5"]),
        ("WITH secret AS (INSERT INTO lk VALUES (9, 9) RETURNING id) SELECT id FROM secret", vec!["9"]),
        ("COPY (WITH secret AS (SELECT 1 AS id) SELECT * FROM secret) TO STDOUT", vec!["1"]),
    ] {
        assert_eq!(column(&db, &mut s, sql).await, answer, "{sql}");
    }
    // Where the name is the table's, the table's rights are asked.
    for sql in [
        "WITH secret AS (SELECT * FROM secret) SELECT id FROM secret",
        "WITH a AS (SELECT * FROM secret), secret AS (SELECT 1 AS id) SELECT * FROM a",
        "WITH secret AS (SELECT 1 AS id) SELECT * FROM public.secret",
        "WITH a AS (WITH secret AS (SELECT 1 AS id) SELECT id FROM secret) SELECT * FROM a, secret",
        "WITH secret AS (SELECT 1 AS id) INSERT INTO secret SELECT id, 'x' FROM secret",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_locking_clause_outside_the_parentheses_holds_the_rows_to_the_update_policies() {
    let (db, mut s) = with_roles().await;
    for table in ["l1 (id INT PRIMARY KEY, v INT)", "l2 (id INT, v INT)"] {
        let name = &table[..2];
        all(
            &db,
            &mut s,
            &[
                &format!("CREATE TABLE {table}"),
                &format!("INSERT INTO {name} VALUES (1, 1), (2, 2), (3, 3)"),
                &format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
                &format!("CREATE POLICY s ON {name} FOR SELECT USING (true)"),
                &format!("CREATE POLICY u ON {name} FOR UPDATE USING (id < 3)"),
                &format!("GRANT ALL ON {name} TO ra"),
            ],
        )
        .await;
    }
    act_as(&mut s, Some("ra"));
    for (sql, answer) in [
        ("((SELECT id FROM l1) FOR UPDATE)", vec!["1", "2"]),
        ("((SELECT id FROM l1 ORDER BY id)) FOR UPDATE", vec!["1", "2"]),
        ("(SELECT id FROM l1 ORDER BY id DESC LIMIT 1) FOR UPDATE", vec!["2"]),
        ("WITH q AS ((SELECT * FROM l1) FOR UPDATE) SELECT id FROM q ORDER BY id", vec!["1", "2"]),
        ("SELECT id FROM ((SELECT * FROM l1) FOR UPDATE) q ORDER BY id", vec!["1", "2"]),
        ("(SELECT id FROM l2) FOR UPDATE", vec!["1", "2"]),
        ("WITH q AS (SELECT id FROM l1) SELECT id FROM q ORDER BY id FOR UPDATE", vec!["1", "2", "3"]),
    ] {
        assert_eq!(column(&db, &mut s, sql).await, answer, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alias_may_be_a_name_in_the_policy_of_a_table_without_a_key() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE nk (id INT, v INT)",
            "CREATE TABLE o (id INT, w INT)",
            "CREATE TABLE al (who TEXT, id INT)",
            "INSERT INTO nk VALUES (1, 1), (2, 2), (3, 3)",
            "INSERT INTO o VALUES (1, 10), (2, 20), (3, 30)",
            "INSERT INTO al VALUES ('ra', 1), ('ra', 2)",
            "GRANT ALL ON nk, o, al TO ra",
            "ALTER TABLE nk ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON nk USING (EXISTS (SELECT 1 FROM al a WHERE a.id = nk.id AND a.who = current_user))",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    for (sql, answer) in [
        ("UPDATE nk SET v = o.w FROM o WHERE o.id = nk.id RETURNING nk.v", vec!["10", "20"]),
        ("UPDATE nk a SET v = o.w + 1 FROM o WHERE o.id = a.id RETURNING a.v", vec!["11", "21"]),
        ("UPDATE nk a SET v = a.v + 1 RETURNING a.v", vec!["12", "22"]),
        ("DELETE FROM nk a USING o WHERE o.id = a.id AND a.id <> 2 RETURNING a.id", vec!["1"]),
        // The name is the joined table's.
        ("DELETE FROM nk USING o a WHERE a.id = nk.id RETURNING nk.id", vec!["2"]),
    ] {
        let mut got = column(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got, answer, "{sql}");
    }
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM nk").await, ["3"]);
}

/// The fields `kinds` of the error that `sql` is refused with, `-` for one it
/// has not.
async fn told(db: &Arc<Database>, s: &mut Session, sql: &str, kinds: &str) -> String {
    let error = match super::feature_round_tests::q(db, s, sql).await {
        Ok(rows) => panic!("{sql}: {rows:?}"),
        Err(error) => error,
    };
    let field = |kind: char| error.split('\0').find_map(|f| f.strip_prefix(kind)).unwrap_or("-").to_string();
    kinds.chars().map(field).collect::<Vec<_>>().join("|")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_row_of_a_null_is_told_with_its_computed_values() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE n1 (id INT PRIMARY KEY, a INT NOT NULL, b TEXT, c INT, d NUMERIC(6,2))",
            "INSERT INTO n1 VALUES (1, 1, 'q', 5, 1.5)",
            "CREATE TABLE n2 (id INT PRIMARY KEY, a INT NOT NULL, g INT GENERATED ALWAYS AS (id * 2) STORED)",
            "INSERT INTO n2 VALUES (1, 1)",
            "CREATE TABLE n3 (id INT, a INT NOT NULL DEFAULT nullif(1, 1), b TEXT DEFAULT 'd')",
            "CREATE TABLE n5 (id INT PRIMARY KEY, a INT NOT NULL)",
            "INSERT INTO n5 VALUES (1, 1)",
            "CREATE TABLE n6 (id INT, k INT, a INT NOT NULL) PARTITION BY LIST (k)",
            "CREATE TABLE n61 PARTITION OF n6 FOR VALUES IN (1)",
            "INSERT INTO n6 VALUES (1, 1, 3)",
            "GRANT SELECT (id), UPDATE (a, b) ON n1 TO ra",
        ],
    )
    .await;
    for (sql, detail) in [
        ("UPDATE n1 SET a = NULL, b = b || 'z'", "(1, null, qz, 5, 1.50)"),
        ("UPDATE n1 SET c = c + 1, a = NULL, d = d + 1.005 WHERE id = 1", "(1, null, q, 6, 2.51)"),
        ("UPDATE n1 SET a = NULL, b = 'it''s'", "(1, null, it's, 5, 1.50)"),
        ("UPDATE n2 SET a = NULL", "(1, null, 2)"),
        ("UPDATE n2 SET a = NULL, id = id + 1", "(2, null, 4)"),
        ("INSERT INTO n3 (id, b) VALUES (1, 'x')", "(1, null, x)"),
        ("INSERT INTO n3 DEFAULT VALUES", "(null, null, d)"),
        ("INSERT INTO n5 VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = NULL, id = n5.id + 0", "(1, null)"),
        ("UPDATE n6 SET a = NULL, id = id + 1", "(2, 1, null)"),
    ] {
        assert_eq!(told(&db, &mut s, sql, "CD").await, format!("23502|Failing row contains {detail}."), "{sql}");
    }
    act_as(&mut s, Some("ra"));
    let detail = told(&db, &mut s, "UPDATE n1 SET a = NULL, b = 'k' WHERE id = 1", "CD").await;
    assert_eq!(detail, "23502|Failing row contains (id, a, b) = (1, null, k).");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_before_trigger_raises_is_sent() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION lgq() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% % %', tg_name, tg_when, tg_op; \
             IF tg_op = 'DELETE' THEN RETURN old; END IF; RETURN new; END $$",
            "CREATE TABLE qa (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE qb (id INT, v INT)",
            "CREATE TRIGGER b1 BEFORE INSERT OR UPDATE OR DELETE ON qa FOR EACH ROW EXECUTE FUNCTION lgq()",
            "CREATE TRIGGER s1 BEFORE INSERT OR TRUNCATE ON qb FOR EACH STATEMENT EXECUTE FUNCTION lgq()",
            "CREATE TRIGGER s2 AFTER INSERT OR TRUNCATE ON qb FOR EACH STATEMENT EXECUTE FUNCTION lgq()",
        ],
    )
    .await;
    for (sql, raised) in [
        ("INSERT INTO qa VALUES (1, 1), (2, 2)", vec!["b1 BEFORE INSERT", "b1 BEFORE INSERT"]),
        ("UPDATE qa SET v = 5 WHERE id = 1", vec!["b1 BEFORE UPDATE"]),
        ("DELETE FROM qa WHERE id = 1", vec!["b1 BEFORE DELETE"]),
        ("INSERT INTO qb VALUES (1, 1)", vec!["s1 BEFORE INSERT", "s2 AFTER INSERT"]),
        ("TRUNCATE qb", vec!["s1 BEFORE TRUNCATE", "s2 AFTER TRUNCATE"]),
        ("WITH x AS (INSERT INTO qa VALUES (5, 5) RETURNING id) SELECT id FROM x", vec!["b1 BEFORE INSERT"]),
        (
            "MERGE INTO qa USING (VALUES (5), (6)) s(id) ON s.id = qa.id WHEN MATCHED THEN UPDATE SET v = 0 WHEN NOT MATCHED THEN INSERT VALUES (s.id, 1)",
            vec!["b1 BEFORE UPDATE", "b1 BEFORE INSERT"],
        ),
    ] {
        assert_eq!(notices(&db, &mut s, sql).await, raised, "{sql}");
    }
}

/// The messages of the notices sent before the end of `sql`.
async fn notices(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    use tokio::io::AsyncReadExt;
    let ran = Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None));
    crate::core::notice::collect(ran).await.unwrap();
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'N' => out.extend(body.split(|b| *b == 0).filter(|f| f.first() == Some(&b'M')).map(|f| String::from_utf8_lossy(&f[1..]).to_string())),
            b'C' => return out,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_row_is_deleted_and_inserted_to_the_triggers() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE mp (id INT, k INT, v INT, PRIMARY KEY (id, k)) PARTITION BY LIST (k)",
            "CREATE TABLE mp1 PARTITION OF mp FOR VALUES IN (1)",
            "CREATE TABLE mp2 PARTITION OF mp FOR VALUES IN (2)",
            "CREATE FUNCTION lg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% % % % %', tg_table_name, tg_when, tg_op, \
             CASE WHEN tg_op <> 'INSERT' THEN old.k END, CASE WHEN tg_op <> 'DELETE' THEN new.k END; \
             IF tg_op = 'DELETE' THEN RETURN old; END IF; RETURN new; END $$",
            "CREATE TRIGGER a AFTER INSERT OR UPDATE OR DELETE ON mp1 FOR EACH ROW EXECUTE FUNCTION lg()",
            "CREATE TRIGGER b BEFORE INSERT OR UPDATE OR DELETE ON mp1 FOR EACH ROW EXECUTE FUNCTION lg()",
            "INSERT INTO mp VALUES (1, 1, 1), (2, 1, 2), (3, 1, 3), (4, 1, 4)",
            "CREATE TRIGGER a AFTER INSERT OR UPDATE OR DELETE ON mp2 FOR EACH ROW EXECUTE FUNCTION lg()",
            "CREATE TRIGGER b BEFORE INSERT OR UPDATE OR DELETE ON mp2 FOR EACH ROW EXECUTE FUNCTION lg()",
        ],
    )
    .await;
    let moved = ["mp1 BEFORE UPDATE 1 2", "mp1 BEFORE DELETE 1 <NULL>", "mp2 BEFORE INSERT <NULL> 2", "mp1 AFTER DELETE 1 <NULL>", "mp2 AFTER INSERT <NULL> 2"];
    assert_eq!(notices(&db, &mut s, "UPDATE mp SET k = 2 WHERE id = 1").await, moved);
    // What references the row follows it, with a trigger of its own or none.
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE ch (cid INT, id INT, k INT, FOREIGN KEY (id, k) REFERENCES mp ON UPDATE CASCADE ON DELETE CASCADE)",
            "INSERT INTO ch VALUES (2, 2, 1), (3, 3, 1)",
            "UPDATE mp SET k = 2 WHERE id = 2",
            "CREATE TRIGGER a AFTER UPDATE ON ch FOR EACH ROW EXECUTE FUNCTION lg()",
            "UPDATE mp SET k = 2 WHERE id = 3",
        ],
    )
    .await;
    assert_eq!(column(&db, &mut s, "SELECT k FROM ch ORDER BY cid").await, ["2", "2"]);
    // One that a trigger keeps stays as it was, and is not in both.
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION nul() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
            "CREATE TRIGGER c BEFORE DELETE ON mp1 FOR EACH ROW EXECUTE FUNCTION nul()",
        ],
    )
    .await;
    assert!(column(&db, &mut s, "UPDATE mp SET k = 2 WHERE id = 4 RETURNING id").await.is_empty());
    assert_eq!(column(&db, &mut s, "SELECT k FROM mp WHERE id = 4").await, ["1"]);
    // And one that is not taken where it goes is gone, as PostgreSQL has it.
    all(&db, &mut s, &["DROP TRIGGER c ON mp1", "CREATE TRIGGER c BEFORE INSERT ON mp2 FOR EACH ROW EXECUTE FUNCTION nul()"]).await;
    assert!(column(&db, &mut s, "UPDATE mp SET k = 2 WHERE id = 4 RETURNING id").await.is_empty());
    assert!(column(&db, &mut s, "SELECT k FROM mp WHERE id = 4").await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_row_is_judged_as_the_trigger_where_it_goes_leaves_it() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE mv (id INT, k INT, v INT NOT NULL, CONSTRAINT cv CHECK (v < 100)) PARTITION BY LIST (k)",
            "CREATE TABLE mv1 PARTITION OF mv FOR VALUES IN (1)",
            "CREATE TABLE mv2 PARTITION OF mv FOR VALUES IN (2)",
            "INSERT INTO mv VALUES (1, 1, 1), (2, 1, 2), (3, 1, 3)",
            "ALTER TABLE mv ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON mv USING (true) WITH CHECK (v < 50)",
            "GRANT ALL ON mv TO ra",
            "CREATE FUNCTION less() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF new.v > 90 THEN new.v := 7; END IF; RETURN new; END $$",
            "CREATE TRIGGER t BEFORE INSERT ON mv2 FOR EACH ROW EXECUTE FUNCTION less()",
        ],
    )
    .await;
    assert_eq!(column(&db, &mut s, "UPDATE mv SET k = 2, v = 500 WHERE id = 1 RETURNING v").await, ["7"]);
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "UPDATE mv SET k = 2, v = 500 WHERE id = 2 RETURNING v").await, ["7"]);
    let e = refused(&db, &mut s, "UPDATE mv SET k = 2, v = 60 WHERE id = 3").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, None);
    let e = told(&db, &mut s, "UPDATE mv SET k = 2, v = NULL WHERE id = 3", "CMD").await;
    assert_eq!(e, "23502|null value in column \"v\" of relation \"mv2\" violates not-null constraint|Failing row contains (3, 2, null).");
    let e = told(&db, &mut s, "UPDATE mv SET k = 3 WHERE id = 3", "C").await;
    assert_eq!(e, "23514");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_names_the_restrictive_policy() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE yp (id INT PRIMARY KEY, v INT, w INT)",
            "INSERT INTO yp VALUES (1, 1, 1), (9, 1, 1)",
            "ALTER TABLE yp ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY z ON yp USING (id < 100)",
            "CREATE POLICY zi ON yp AS RESTRICTIVE FOR INSERT WITH CHECK (v < 10)",
            "CREATE POLICY zs ON yp AS RESTRICTIVE FOR SELECT USING (w < 10)",
            "CREATE POLICY zu ON yp AS RESTRICTIVE FOR UPDATE USING (id < 5) WITH CHECK (v < 20)",
            "GRANT ALL ON yp TO ra",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    for (sql, says) in [
        ("INSERT INTO yp VALUES (2, 2, 20) RETURNING id", "new row violates row-level security policy \"zs\" for table \"yp\""),
        ("INSERT INTO yp VALUES (2, 20, 20)", "new row violates row-level security policy \"zi\" for table \"yp\""),
        ("INSERT INTO yp VALUES (200, 20, 20)", "new row violates row-level security policy for table \"yp\""),
        ("INSERT INTO yp VALUES (9, 2, 2) ON CONFLICT (id) DO UPDATE SET v = 3", "new row violates row-level security policy \"zu\" (USING expression) for table \"yp\""),
        ("INSERT INTO yp VALUES (1, 2, 2) ON CONFLICT (id) DO UPDATE SET v = 30", "new row violates row-level security policy \"zu\" for table \"yp\""),
        ("INSERT INTO yp VALUES (1, 2, 2) ON CONFLICT (id) DO UPDATE SET w = 30", "new row violates row-level security policy \"zs\" for table \"yp\""),
        ("UPDATE yp SET v = 30", "new row violates row-level security policy \"zu\" for table \"yp\""),
        ("UPDATE yp SET w = 30 WHERE id = 1", "new row violates row-level security policy \"zs\" for table \"yp\""),
        (
            "MERGE INTO yp USING (VALUES (9)) s(id) ON s.id = yp.id WHEN MATCHED THEN UPDATE SET v = 3",
            "target row violates row-level security policy \"zu\" (USING expression) for table \"yp\"",
        ),
        ("WITH x AS (INSERT INTO yp VALUES (4, 30, 3) RETURNING id) SELECT * FROM x", "new row violates row-level security policy \"zi\" for table \"yp\""),
    ] {
        assert_eq!(told(&db, &mut s, sql, "CM").await, format!("42501|{says}"), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_of_an_enum_column_is_a_label() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TYPE ymood AS ENUM ('a', 'b')",
            "CREATE TABLE ye (id INT, m ymood)",
            "CREATE VIEW yev AS SELECT * FROM ye",
            "CREATE VIEW yey (k, w) AS SELECT id, m FROM yev",
        ],
    )
    .await;
    for sql in [
        "ALTER VIEW yev ALTER m SET DEFAULT 'zz'",
        "ALTER VIEW yey ALTER w SET DEFAULT 'zz'",
        "ALTER VIEW yev ALTER m SET DEFAULT ('zz')",
        "ALTER TABLE ye ALTER m SET DEFAULT 'zz'",
        "CREATE TABLE ye2 (id INT, m ymood DEFAULT 'zz')",
        "SELECT ('zz')::ymood",
    ] {
        assert_eq!(told(&db, &mut s, sql, "CM").await, "22P02|invalid input value for enum ymood: \"zz\"", "{sql}");
    }
    all(&db, &mut s, &["ALTER VIEW yev ALTER m SET DEFAULT 'b'", "ALTER TABLE ye ALTER m SET DEFAULT 'a'", "INSERT INTO yev (id) VALUES (1)"]).await;
    let rows = super::feature_round_tests::q(&db, &mut s, "SELECT m FROM ye").await.unwrap();
    assert_eq!(rows, [[Some("b".to_string())]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_called_function_reads_the_temporary_table_a_trigger_hides() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TEMP TABLE ynr (x TEXT)",
            "INSERT INTO ynr VALUES ('temp')",
            "CREATE TABLE ytr (id INT)",
            "CREATE TABLE yout (inner_n BIGINT, sql_n BIGINT, own_n BIGINT)",
            "CREATE FUNCTION yp() RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE c bigint; BEGIN SELECT count(*) INTO c FROM ynr; RETURN c; END $$",
            "CREATE FUNCTION yq() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM ynr $$",
            "CREATE FUNCTION ytf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO yout VALUES (yp(), yq(), (SELECT count(*) FROM ynr)); RETURN NULL; END $$",
            "CREATE TRIGGER s AFTER INSERT ON ytr REFERENCING NEW TABLE AS ynr FOR EACH STATEMENT EXECUTE FUNCTION ytf()",
            "INSERT INTO ytr VALUES (1), (2), (3)",
        ],
    )
    .await;
    let rows = super::feature_round_tests::q(&db, &mut s, "SELECT * FROM yout").await.unwrap();
    assert_eq!(rows, [["1", "1", "3"].map(|v| Some(v.to_string()))]);
    let rows = super::feature_round_tests::q(&db, &mut s, "SELECT x FROM ynr").await.unwrap();
    assert_eq!(rows, [[Some("temp".to_string())]], "the session's own again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_of_a_row_a_with_item_returns() {
    let (db, mut s) = with_roles().await;
    all(&db, &mut s, &["CREATE TABLE yw (a INT, b TEXT)", "INSERT INTO yw VALUES (1, 'x y')"]).await;
    let some = |row: &[&str]| vec![row.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>()];
    for (sql, row) in [
        ("WITH w AS (UPDATE yw SET a = 7 RETURNING yw) SELECT (yw).a, (yw).* FROM w", &["7", "7", "x y"][..]),
        ("WITH w AS (UPDATE yw SET a = 8 RETURNING yw AS r) SELECT (w.r).a, (w.r).b || '!' FROM w WHERE (r).a > 1", &["8", "x y!"]),
        ("WITH w AS (UPDATE yw SET a = 9 RETURNING old, new) SELECT (old).a, (new).a + 1 FROM w", &["8", "10"]),
        ("WITH w AS (SELECT yw AS r FROM yw) SELECT (r).b FROM w", &["x y"]),
        ("SELECT (r).a FROM (SELECT yw AS r FROM yw) q", &["9"]),
    ] {
        assert_eq!(super::feature_round_tests::q(&db, &mut s, sql).await.unwrap(), some(row), "{sql}");
    }
    let sql = "WITH w AS (DELETE FROM yw RETURNING yw AS r) SELECT (r).zz FROM w";
    assert_eq!(told(&db, &mut s, sql, "CM").await, "42703|column \"zz\" not found in data type yw");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_over_a_function_that_reads_a_temporary_table() {
    let (db, mut s) = with_roles().await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE yhid (x INT)",
            "INSERT INTO yhid VALUES (1), (2)",
            "CREATE FUNCTION yhf() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM yhid $$",
            "CREATE FUNCTION yhu() RETURNS text LANGUAGE sql AS $$ SELECT max(x) || current_user::text FROM yhid $$",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    // (No right on the permanent one.)
    assert_eq!(told(&db, &mut s, "CREATE TEMP TABLE yr0 AS SELECT yhf() AS n", "C").await, "42501");
    all(
        &db,
        &mut s,
        &["CREATE TEMP TABLE yhid (x INT)", "INSERT INTO yhid VALUES (5)", "CREATE TEMP TABLE yr1 AS SELECT yhf() AS n"],
    )
    .await;
    let rows = super::feature_round_tests::q(&db, &mut s, "SELECT n FROM yr1").await.unwrap();
    assert_eq!(rows, [[Some("1".to_string())]]);
    ok(&db, &mut s, "CREATE TEMP TABLE yr2 AS SELECT yhu() AS n").await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM yr2").await, ["5ra"]);
}

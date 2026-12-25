//! Names of catalogue types in a function's body and a table's columns,
//! views over temporary tables, aggregates of an outer query, row locks over joins, and
//! what a value or a condition may be. Every answer is PostgreSQL 18's.

use rclite::Arc;

use super::feature_round_tests::{Placed, db_for, ok, q};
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
async fn with_tables(storage: &str) -> (Placed, Session) {
    let db = db_for(storage).await;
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
            "SELECT rt.id FROM rt LEFT JOIN ru ON ru.rid = rt.id WHERE rt.v IS NOT NULL FOR UPDATE OF ru",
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
            ("SELECT rt.id FROM rt LEFT JOIN ru ON ru.rid = rt.id WHERE NOT ru.id IS NULL ORDER BY 1 FOR UPDATE", &["1", "1", "3"]),
            ("SELECT rt.id FROM rt LEFT JOIN ru ON ru.rid = rt.id WHERE NOT (rt.v = 7 OR ru.id IS NULL) ORDER BY 1 FOR UPDATE", &["1", "1", "3"]),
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

/// A condition is a boolean: a number is refused by the clause it stands in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_number_is_no_condition() {
    let (db, mut s) = with_tables("").await;
    all_refused(
        &db,
        &mut s,
        &[
            ("SELECT id FROM rt WHERE (3)", "42804", "argument of WHERE must be type boolean, not type integer"),
            ("SELECT id FROM rt WHERE 1", "42804", "argument of WHERE must be type boolean, not type integer"),
            ("SELECT id FROM rt WHERE (VALUES (3))", "42804", "argument of WHERE must be type boolean, not type integer"),
            ("SELECT id FROM rt WHERE v = 10 AND 1", "42804", "argument of AND must be type boolean, not type integer"),
            ("SELECT id FROM rt WHERE NOT 1", "42804", "argument of NOT must be type boolean, not type integer"),
            ("SELECT count(*) FROM rt HAVING 1", "42804", "argument of HAVING must be type boolean, not type integer"),
        ],
    )
    .await;
}

/// `VALUES` wherever a query may stand.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn values_stand_as_a_query() {
    let (db, mut s) = with_tables("").await;
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT id FROM rt ORDER BY id LIMIT (VALUES (2))", &["1", "2"]),
            ("SELECT id FROM rt ORDER BY id OFFSET (VALUES (3))", &["4", "5"]),
            ("SELECT coalesce((VALUES (1)), 2)", &["1"]),
            ("SELECT id FROM rt WHERE EXISTS (VALUES (1)) ORDER BY id LIMIT 1", &["1"]),
            ("SELECT id FROM rt WHERE id IN (VALUES (1), (4)) ORDER BY id", &["1", "4"]),
        ],
    )
    .await;
}

/// The columns of `unnest(a, b)` are both `unnest`, so the name alone is of
/// neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn several_arrays_unnested_without_names() {
    let (db, mut s) = with_tables("").await;
    all_answer(
        &db,
        &mut s,
        &[
            ("SELECT * FROM unnest(ARRAY[1, 2], ARRAY['x'])", &["1,x", "2,NULL"]),
            ("SELECT * FROM unnest(ARRAY[1, 2], ARRAY['x']) WITH ORDINALITY", &["1,x,1", "2,NULL,2"]),
            ("SELECT count(*) FROM unnest(ARRAY[1, 2], ARRAY['x'])", &["2"]),
        ],
    )
    .await;
    all_refused(
        &db,
        &mut s,
        &[
            ("SELECT unnest FROM unnest(ARRAY[1, 2], ARRAY[3])", "42702", "column reference \"unnest\" is ambiguous"),
            ("SELECT * FROM unnest(ARRAY[1, 2], ARRAY[3]) ORDER BY unnest", "42702", "ORDER BY \"unnest\" is ambiguous"),
            ("CREATE TABLE un AS SELECT * FROM unnest(ARRAY[1], ARRAY[2])", "42701", "column \"unnest\" specified more than once"),
        ],
    )
    .await;
}

/// A value is refused by its type where a column does not take it, in every
/// statement that writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_of_another_type_is_not_assigned() {
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        ok(&db, &mut s, &format!("CREATE TABLE av (id INT PRIMARY KEY, v INT, b BOOLEAN, ia INT[], ta TEXT[]){storage}")).await;
        ok(&db, &mut s, "INSERT INTO av VALUES (1, 1, true, '{1}', '{1}')").await;
        let array = "column \"ia\" is of type integer[] but expression is of type text[]";
        let truth = "column \"v\" is of type integer but expression is of type boolean";
        let number = "column \"b\" is of type boolean but expression is of type integer";
        all_refused(
            &db,
            &mut s,
            &[
                ("UPDATE av SET ia = ta", "42804", array),
                ("UPDATE av SET ia = ARRAY['1']::text[]", "42804", array),
                ("INSERT INTO av (id, ia) SELECT 9, ta FROM av", "42804", array),
                ("INSERT INTO av (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = true", "42804", truth),
                ("INSERT INTO av AS x (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.b", "42804", truth),
                ("INSERT INTO av (id, b) VALUES (1, true) ON CONFLICT (id) DO UPDATE SET b = 1", "42804", number),
                ("INSERT INTO av (id, b) VALUES (2, true), (3, 0)", "42804", number),
                ("INSERT INTO av VALUES (2, 1, (1))", "42804", number),
                ("INSERT INTO av (id, b) SELECT 9, 1", "42804", number),
                ("UPDATE av SET b = 0 WHERE id = 1", "42804", number),
                ("MERGE INTO av USING rt ON av.id = rt.id WHEN MATCHED THEN UPDATE SET b = 1", "42804", number),
            ],
        )
        .await;
        ok(&db, &mut s, "UPDATE av SET ta = ia, b = '0' WHERE id = 1").await;
        assert_eq!(cells(&db, &mut s, "SELECT b, ta FROM av").await, ["f,{1}"], "{storage}");
    }
}

/// An aggregate in a subquery that reads the outer query's columns alone is
/// computed over the outer query's rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aggregate_of_the_outer_query() {
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        ok(&db, &mut s, "CREATE TABLE one (k INT, total INT)").await;
        ok(&db, &mut s, "INSERT INTO one VALUES (1, 100)").await;
        all_answer(
            &db,
            &mut s,
            &[
                ("SELECT (SELECT max(rt.id) FROM one) FROM rt", &["5"]),
                ("SELECT (SELECT max(v) FROM one) FROM rt", &["50"]),
                ("SELECT (SELECT count(rt.*) FROM one) FROM rt", &["5"]),
                ("SELECT (SELECT max(rt.id) FROM one WHERE false) FROM rt", &["NULL"]),
                ("SELECT g, (SELECT max(rt.id) FROM one WHERE one.k = rt.g) FROM rt GROUP BY g ORDER BY g", &["1,2", "2,NULL", "3,NULL"]),
                (
                    "SELECT g, count(*), (SELECT max(rt.id) + one.total FROM one) FROM rt GROUP BY g \
                     HAVING (SELECT max(rt.id) FROM one) > 2 ORDER BY (SELECT min(rt.v) FROM one) DESC",
                    &["3,1,105", "2,2,104"],
                ),
                ("SELECT g + 1, (SELECT max(rt.id) FROM one) FROM rt GROUP BY g + 1 ORDER BY 1", &["2,2", "3,4", "4,5"]),
                ("SELECT DISTINCT (SELECT max(rt.id) FROM one) AS m FROM rt GROUP BY g ORDER BY m DESC LIMIT 1", &["5"]),
                ("SELECT (SELECT max(rt.id + x.k) FROM one) FROM rt JOIN one x ON true", &["6"]),
                ("SELECT (SELECT max(rt.id) FROM one) FROM rt UNION ALL SELECT 5", &["5", "5"]),
                ("SELECT (SELECT (SELECT max(z.k) FROM one) FROM one z)", &["1"]),
                ("SELECT (SELECT max(rt.id) FROM one), sum(count(*)) OVER () FROM rt GROUP BY g ORDER BY 1", &["2,5", "4,5", "5,5"]),
            ],
        )
        .await;
        ok(&db, &mut s, "CREATE VIEW tops AS SELECT g, (SELECT max(rt.id) FROM one) AS top FROM rt GROUP BY g").await;
        assert_eq!(cells(&db, &mut s, "SELECT g, top FROM tops ORDER BY g").await, ["1,2", "2,4", "3,5"], "{storage}");
    }
    let (db, mut s) = with_tables("").await;
    all_refused(
        &db,
        &mut s,
        &[
            ("SELECT (SELECT max(rt.id) FROM ru), rt.v FROM rt", "42803", "column \"rt.v\" must appear in the GROUP BY clause or be used in an aggregate function"),
            ("SELECT (SELECT max(rt.id) FROM ru WHERE rt.v = 1) FROM rt", "42803", "subquery uses ungrouped column \"rt.v\" from outer query"),
            ("SELECT id FROM rt WHERE id = (SELECT max(rt.id) FROM ru)", "42803", "aggregate functions are not allowed in WHERE"),
            ("UPDATE rt SET v = (SELECT max(rt.id) FROM ru)", "42803", "aggregate functions are not allowed in UPDATE"),
            ("SELECT (SELECT max(rt.id) FROM ru) FROM rt", "21000", "more than one row returned by a subquery used as an expression"),
        ],
    )
    .await;
}

/// The notices of `sql`, a body that raises them.
async fn notices(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    Box::pin(super::handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let message = |body: &[u8]| {
        let text = String::from_utf8_lossy(body).to_string();
        text.split('\0').find_map(|f| f.strip_prefix('M')).unwrap_or("").to_string()
    };
    super::param_type_tests::frames(s, b"Z")
        .await
        .iter()
        .filter_map(|(kind, body)| match kind {
            b'N' => Some(message(body)),
            b'E' => Some(format!("!{}", message(body))),
            _ => None,
        })
        .collect()
}

/// An object identifier in a body is shown as its name and compared as its
/// oid, out of a table's column, a variable or a trigger's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_identifiers_in_a_body() {
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        ok(&db, &mut s, &format!("CREATE TABLE rc (id INT PRIMARY KEY, c REGCLASS, t REGTYPE, p REGPROC, pr REGPROCEDURE, n REGNAMESPACE){storage}")).await;
        ok(&db, &mut s, "INSERT INTO rc VALUES (1, 'rt', 'integer', 'now', 'now()', 'public')").await;
        ok(&db, &mut s, "CREATE TABLE lg (m TEXT)").await;
        for (body, said) in [
            ("DECLARE v REGCLASS; BEGIN SELECT c INTO v FROM rc; RAISE NOTICE '% %', v, v = 'rt'::regclass; END", "rt t"),
            ("DECLARE v REGTYPE; BEGIN SELECT t INTO v FROM rc; RAISE NOTICE '%', v; END", "integer"),
            ("DECLARE v REGPROC; BEGIN SELECT p INTO v FROM rc; RAISE NOTICE '% %', v, v = 1299; END", "now t"),
            ("DECLARE v REGPROC := 'now'; BEGIN RAISE NOTICE '% %', v, v::oid; END", "now 1299"),
            ("DECLARE v REGPROCEDURE; BEGIN SELECT pr INTO v FROM rc; RAISE NOTICE '%', v; END", "now()"),
            ("DECLARE v REGNAMESPACE := 'public'; BEGIN RAISE NOTICE '% %', v, v || 'x'; END", "public publicx"),
            ("DECLARE r RECORD; BEGIN SELECT * INTO r FROM rc; RAISE NOTICE '% % % % %', r.c, r.t, r.p, r.pr, r.n; END", "rt integer now now() public"),
            ("DECLARE r rc%ROWTYPE; BEGIN SELECT * INTO r FROM rc; RAISE NOTICE '% % % % %', r.c, r.t, r.p, r.pr, r.n; END", "rt integer now now() public"),
            ("DECLARE v rc.c%TYPE; BEGIN SELECT c INTO v FROM rc; RAISE NOTICE '%', v; END", "rt"),
            ("DECLARE v TEXT; BEGIN SELECT p INTO v FROM rc; RAISE NOTICE '%', v; END", "now"),
            ("DECLARE v REGCLASS; BEGIN SELECT c INTO v FROM rc; INSERT INTO rc (id, c) VALUES (2, v); RAISE NOTICE '%', (SELECT c FROM rc WHERE id = 2); END", "rt"),
        ] {
            assert_eq!(notices(&db, &mut s, &format!("DO $$ {body} $$")).await, [said], "{body}{storage}");
        }
        for sql in [
            "CREATE FUNCTION tf() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN INSERT INTO lg VALUES (NEW.c::text || ' ' || NEW.p); \
             RAISE NOTICE '% % % %', NEW.c, NEW.t, NEW.p, NEW.c = 'rt'::regclass; RETURN NEW; END $$",
            "CREATE FUNCTION tg() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '%', OLD.c; NEW.c := 'ru'; RETURN NEW; END $$",
            "CREATE TRIGGER ta BEFORE INSERT ON rc FOR EACH ROW EXECUTE FUNCTION tf()",
            "CREATE TRIGGER tb BEFORE UPDATE ON rc FOR EACH ROW EXECUTE FUNCTION tg()",
        ] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(notices(&db, &mut s, "INSERT INTO rc (id, c, t, p) VALUES (3, 'rt', 'text', 'now')").await, ["rt text now t"], "{storage}");
        assert_eq!(cells(&db, &mut s, "SELECT m FROM lg").await, ["rt now"], "{storage}");
        assert_eq!(notices(&db, &mut s, "UPDATE rc SET n = 'public' WHERE id = 3").await, ["rt"], "{storage}");
        assert_eq!(cells(&db, &mut s, "SELECT id, c, c = 'ru'::regclass FROM rc ORDER BY id").await, ["1,rt,f", "2,rt,f", "3,ru,t"], "{storage}");
    }
}

/// A DEFAULT that is a name holds its object: it is shown by the name the
/// object has now, and a ROLLBACK of the rename takes it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_that_names_an_object_follows_it() {
    const SHOWN: &str = "SELECT column_name, column_default FROM information_schema.columns WHERE table_name = 'dd' AND column_default IS NOT NULL ORDER BY ordinal_position";
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        ok(&db, &mut s, "CREATE TABLE dx (id INT)").await;
        ok(&db, &mut s, "CREATE TYPE mood1 AS ENUM ('a')").await;
        ok(
            &db,
            &mut s,
            &format!(
                "CREATE TABLE dd (id INT PRIMARY KEY, c REGCLASS DEFAULT 'dx'::regclass, t REGTYPE DEFAULT 'mood1', \
                 p REGPROC DEFAULT 'now'::regproc, o OID DEFAULT 'dx'::regclass, b BIGINT DEFAULT CAST('dx' AS regclass)){storage}"
            ),
        )
        .await;
        ok(&db, &mut s, "INSERT INTO dd (id) VALUES (1)").await;
        assert_eq!(cells(&db, &mut s, "SELECT id, c, t, p, o = 'dx'::regclass, b = 'dx'::regclass::oid FROM dd").await, ["1,dx,mood1,now,t,t"], "{storage}");
        assert_eq!(
            cells(&db, &mut s, SHOWN).await,
            ["c,'dx'::regclass", "t,'mood1'::regtype", "p,'now'::regproc", "o,'dx'::regclass", "b,'dx'::regclass"],
            "{storage}"
        );
        ok(&db, &mut s, "ALTER TABLE dx RENAME TO dy").await;
        ok(&db, &mut s, "ALTER TYPE mood1 RENAME TO mood2").await;
        ok(&db, &mut s, "INSERT INTO dd (id) VALUES (2)").await;
        assert_eq!(cells(&db, &mut s, "SELECT id, c, t, o = 'dy'::regclass FROM dd ORDER BY id").await, ["1,dy,mood2,t", "2,dy,mood2,t"], "{storage}");
        assert_eq!(
            cells(&db, &mut s, SHOWN).await,
            ["c,'dy'::regclass", "t,'mood2'::regtype", "p,'now'::regproc", "o,'dy'::regclass", "b,'dy'::regclass"],
            "{storage}"
        );
        for sql in ["BEGIN", "ALTER TABLE dy RENAME TO dz"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(cells(&db, &mut s, "SELECT c FROM dd WHERE id = 1").await, ["dz"], "{storage}");
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, "INSERT INTO dd (id) VALUES (3)").await;
        assert_eq!(cells(&db, &mut s, "SELECT id, c FROM dd ORDER BY id").await, ["1,dy", "2,dy", "3,dy"], "{storage}");
        ok(&db, &mut s, "ALTER TABLE dd ADD COLUMN e REGCLASS DEFAULT 'dd'").await;
        assert_eq!(cells(&db, &mut s, "SELECT id, e FROM dd ORDER BY id").await, ["1,dd", "2,dd", "3,dd"], "{storage}");
        all_refused(
            &db,
            &mut s,
            &[
                ("ALTER TABLE dd ALTER COLUMN e SET DEFAULT 'nope'::regclass", "42P01", "relation \"nope\" does not exist"),
                ("CREATE TABLE de (c REGCLASS DEFAULT 'nope')", "42P01", "relation \"nope\" does not exist"),
            ],
        )
        .await;
    }
}

/// `ALTER COLUMN … TYPE text` makes a text of the name, in every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_identifier_is_changed_to_a_text() {
    for storage in storages() {
        let (db, mut s) = with_tables(storage).await;
        ok(&db, &mut s, &format!("CREATE TABLE rc (id INT PRIMARY KEY, c REGCLASS, t REGTYPE, p REGPROC DEFAULT 'now'){storage}")).await;
        ok(&db, &mut s, "INSERT INTO rc VALUES (1, 'rt', 'integer', 'now'), (2, 'ru', 'rt', 'now'), (3, NULL, NULL, NULL)").await;
        for sql in ["ALTER TABLE rc ALTER COLUMN c TYPE TEXT", "ALTER TABLE rc ALTER COLUMN t TYPE VARCHAR(20)"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(cells(&db, &mut s, "SELECT id, c || '!', t FROM rc ORDER BY id").await, ["1,rt!,integer", "2,ru!,rt", "3,NULL,NULL"], "{storage}");
        assert_eq!(refused(&db, &mut s, "ALTER TABLE rc ALTER COLUMN p TYPE TEXT").await.0, "0A000", "{storage}");
        ok(&db, &mut s, "ALTER TABLE rc ALTER COLUMN p DROP DEFAULT").await;
        ok(&db, &mut s, "ALTER TABLE rc ALTER COLUMN p TYPE TEXT").await;
        assert_eq!(cells(&db, &mut s, "SELECT p FROM rc ORDER BY id").await, ["now", "now", "NULL"], "{storage}");
    }
}

/// A view is every session's and kept: none is made over a table that is one
/// session's and goes with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_view_is_kept_over_a_temporary_table() {
    let (db, mut s) = with_tables("").await;
    ok(&db, &mut s, "CREATE TEMP TABLE tt (a INT)").await;
    ok(&db, &mut s, "INSERT INTO tt VALUES (7)").await;
    // (Each is a temporary one: `r15_tempview_tests`.)
    for sql in [
        "CREATE VIEW vt AS SELECT a FROM tt",
        "CREATE VIEW vt AS SELECT rt.id FROM rt WHERE id IN (SELECT a FROM tt)",
        "CREATE OR REPLACE VIEW vt AS SELECT a FROM pg_temp.tt",
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(refused(&db, &mut session(&db), "SELECT * FROM vt").await.0, "42P01", "{sql}");
        ok(&db, &mut s, "DROP VIEW vt").await;
    }
    let kept = "CREATE MATERIALIZED VIEW vt AS SELECT a FROM tt";
    let message = "materialized views must not use temporary tables or views".to_string();
    assert_eq!(refused(&db, &mut s, kept).await, ("0A000".to_string(), message));
    let mut other = session(&db);
    assert_eq!(refused(&db, &mut other, "SELECT * FROM vt").await.0, "42P01");
    ok(&db, &mut s, "CREATE VIEW vt AS SELECT id FROM rt").await;
    ok(&db, &mut s, "DROP TABLE tt").await;
    assert_eq!(cells(&db, &mut other, "SELECT count(*) FROM vt").await, ["5"]);
}

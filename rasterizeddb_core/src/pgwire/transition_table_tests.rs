//! The rows a trigger reads by the names of its `REFERENCING` clause, and the
//! triggers that fire once around a `MERGE`. Each answer is PostgreSQL 18's.

use rclite::Arc;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use crate::core::database::Database;

/// A log, and a trigger function that writes to it what it reads in `o` and
/// `n`.
const SEEN: [&str; 2] = [
    "CREATE TABLE lg (n serial PRIMARY KEY, m text)",
    "CREATE FUNCTION seen() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE o_ text; n_ text; BEGIN \
     IF TG_OP <> 'INSERT' THEN \
       SELECT coalesce(string_agg(id || '=' || coalesce(v, '-'), ',' ORDER BY id, v), 'none') INTO o_ FROM o; END IF; \
     IF TG_OP <> 'DELETE' THEN \
       SELECT coalesce(string_agg(id || '=' || coalesce(v, '-'), ',' ORDER BY id, v), 'none') INTO n_ FROM n; END IF; \
     INSERT INTO lg (m) VALUES (TG_NAME || ' ' || TG_OP || ' ' || coalesce(o_, '') || '>' || coalesce(n_, '')); \
     RETURN NULL; END $$",
];

async fn all(db: &Arc<Database>, s: &mut Session, sql: &[&str]) {
    for sql in sql {
        ok(db, s, sql).await;
    }
}

/// What the triggers wrote, and nothing of it left for the next.
async fn logged(db: &Arc<Database>, s: &mut Session) -> String {
    let rows = pg_rows(db, s, "SELECT m FROM lg ORDER BY n").await;
    ok(db, s, "DELETE FROM lg").await;
    rows.into_iter().map(|mut r| r.remove(0).unwrap_or_default()).collect::<Vec<_>>().join(";")
}

/// `sql`, a `COPY … FROM STDIN`, of the text `data`, which waits in the pipe
/// until it is read.
pub(super) async fn load(db: &Arc<Database>, s: &mut Session, sql: &str, data: &str) -> Result<usize, String> {
    use tokio::io::AsyncWriteExt;
    for piece in data.as_bytes().chunks(4000) {
        s.client.write_u8(b'd').await.unwrap();
        s.client.write_i32(piece.len() as i32 + 4).await.unwrap();
        s.client.write_all(piece).await.unwrap();
    }
    s.client.write_u8(b'c').await.unwrap();
    s.client.write_i32(4).await.unwrap();
    send(db, s, sql).await
}

/// The three statement triggers of `t`.
async fn watched(db: &Arc<Database>, s: &mut Session, t: &str) {
    for sql in [
        "CREATE TRIGGER si AFTER INSERT ON {t} REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION seen()",
        "CREATE TRIGGER su AFTER UPDATE ON {t} REFERENCING OLD TABLE o NEW TABLE n FOR EACH STATEMENT EXECUTE FUNCTION seen()",
        "CREATE TRIGGER sd AFTER DELETE ON {t} REFERENCING OLD TABLE AS o FOR EACH STATEMENT EXECUTE FUNCTION seen()",
    ] {
        ok(db, s, &sql.replace("{t}", t)).await;
    }
}

/// How many relations are there, the triggers' own among them.
fn relations(db: &Arc<Database>) -> usize {
    db.table_names().iter().filter(|t| t.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)).count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_trigger_reads_the_rows_of_its_statement() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(&db, &mut s, &SEEN).await;
    let mut kinds = vec![("plain", "(id int PRIMARY KEY, v text)", true), ("keyless", "(id int, v text)", false)];
    if cfg!(feature = "columnar") {
        kinds.push(("columnar", "(id int PRIMARY KEY, v text) USING columnar", true));
        kinds.push(("column_only", "(id int PRIMARY KEY, v text) USING column_only", true));
    }
    for (kind, columns, keyed) in kinds {
        let t = format!("t_{kind}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} {columns}")).await;
        watched(&db, &mut s, &t).await;
        for (sql, seen) in [
            ("INSERT INTO {t} VALUES (1, 'a'), (2, NULL), (3, 'c')", "si INSERT >1=a,2=-,3=c"),
            ("INSERT INTO {t} SELECT 1, 'x' WHERE false", "si INSERT >none"),
            ("UPDATE {t} SET v = coalesce(v, '') || '!' WHERE id < 3", "su UPDATE 1=a,2=->1=a!,2=!"),
            ("UPDATE {t} SET v = 'q' WHERE id > 100", "su UPDATE none>none"),
            (
                "INSERT INTO {t} VALUES (3, 'd'), (4, 'e') ON CONFLICT (id) DO UPDATE SET v = excluded.v",
                "su UPDATE 3=c>3=d;si INSERT >4=e",
            ),
            ("INSERT INTO {t} VALUES (3, 'd') ON CONFLICT DO NOTHING", "si INSERT >none"),
            (
                "MERGE INTO {t} USING (VALUES (1, 'm'), (2, 'del'), (9, 'new')) s(i, w) ON {t}.id = s.i \
                 WHEN MATCHED AND s.w = 'del' THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.w \
                 WHEN NOT MATCHED THEN INSERT VALUES (s.i, s.w)",
                "sd DELETE 2=!>;su UPDATE 1=a!>1=m;si INSERT >9=new",
            ),
            (
                "WITH a AS (INSERT INTO {t} VALUES (10, 'w') RETURNING id), \
                 b AS (UPDATE {t} SET v = 'z' WHERE id = 1 RETURNING id) INSERT INTO {t} SELECT id + 10, 'y' FROM a",
                "si INSERT >10=w,20=y;su UPDATE 1=m>1=z",
            ),
            ("DELETE FROM {t} WHERE id >= 9", "sd DELETE 9=new,10=w,20=y>"),
        ] {
            if !keyed && sql.contains("CONFLICT") {
                continue;
            }
            ok(&db, &mut s, &sql.replace("{t}", &t)).await;
            assert_eq!(logged(&db, &mut s).await, seen, "{kind}: {sql}");
        }
        load(&db, &mut s, &format!("COPY {t} FROM STDIN"), "30\tp\n31\t\\N\n").await.unwrap();
        assert_eq!(logged(&db, &mut s).await, "si INSERT >30=p,31=-", "{kind}");
    }
    assert_eq!(relations(&db), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_trigger_reads_every_row_and_a_cascade_its_own() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(&db, &mut s, &SEEN).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE r (id int PRIMARY KEY, v text)",
            "CREATE TRIGGER ri AFTER INSERT ON r REFERENCING NEW TABLE AS n FOR EACH ROW EXECUTE FUNCTION seen()",
            "CREATE TRIGGER ru AFTER UPDATE ON r REFERENCING OLD TABLE AS o NEW TABLE AS n FOR EACH ROW WHEN (NEW.v <> 'no') \
             EXECUTE FUNCTION seen()",
            "INSERT INTO r VALUES (1, 'a'), (2, 'b')",
        ],
    )
    .await;
    assert_eq!(logged(&db, &mut s).await, "ri INSERT >1=a,2=b;ri INSERT >1=a,2=b");
    ok(&db, &mut s, "UPDATE r SET v = CASE WHEN id = 1 THEN 'no' ELSE 'yes' END").await;
    assert_eq!(logged(&db, &mut s).await, "ru UPDATE 1=a,2=b>1=no,2=yes");
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE pa (id int PRIMARY KEY, v text)",
            "CREATE TABLE ch (id int PRIMARY KEY, v text, p int REFERENCES pa ON DELETE CASCADE)",
            "CREATE TRIGGER pd AFTER DELETE ON pa REFERENCING OLD TABLE AS o FOR EACH STATEMENT EXECUTE FUNCTION seen()",
            "CREATE TRIGGER cd AFTER DELETE ON ch REFERENCING OLD TABLE AS o FOR EACH STATEMENT EXECUTE FUNCTION seen()",
            "INSERT INTO pa VALUES (1, 'p1'), (2, 'p2')",
            "INSERT INTO ch VALUES (11, 'c1', 1), (12, 'c2', 2), (13, 'c3', 2)",
            "DELETE FROM pa",
        ],
    )
    .await;
    assert_eq!(logged(&db, &mut s).await, "pd DELETE 1=p1,2=p2>;cd DELETE 11=c1,12=c2,13=c3>");
    assert_eq!(relations(&db), 0);
}

/// Each column is of its own type there, and its value the one stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rows_are_of_the_tables_types() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE ty (id int PRIMARY KEY, c char(4), nn numeric(6,2), m mood, j jsonb, ts timestamptz, \
             g int GENERATED ALWAYS AS (id * 2) STORED, b bytea)",
            "CREATE TABLE keep (id int, c char(4), nn numeric(6,2), m mood, j jsonb, ts timestamptz, g int, b bytea)",
            "CREATE FUNCTION tyf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO keep (id, c, nn, m, j, ts, g, b) SELECT id, c, nn, m, j, ts, g, b FROM n WHERE m = 'ok' AND c = 'ab'; \
             RETURN NULL; END $$",
            "CREATE TRIGGER tyt AFTER INSERT ON ty REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION tyf()",
            r#"INSERT INTO ty (id, c, nn, m, j, ts, b) VALUES (1, 'ab', 1.5, 'ok', '{"a": 1}', '2026-01-02 03:04:05+00', '\x00ff'),
               (2, 'cd', 2, 'sad', NULL, NULL, NULL)"#,
        ],
    )
    .await;
    let same = "SELECT count(*) FROM keep k JOIN ty t ON t.id = k.id AND t.c = k.c AND t.nn = k.nn AND t.m = k.m AND t.j = k.j \
                AND t.ts = k.ts AND t.g = k.g AND t.b = k.b";
    assert_eq!(pg_rows(&db, &mut s, same).await, [[Some("1".to_string())]]);
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*) FROM keep").await, [[Some("1".to_string())]]);
}

/// The names are the body's own: read there, never written, and unknown to
/// what it calls and to the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_names_are_the_bodys_and_only_read() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE lg (n serial PRIMARY KEY, m text)",
            "CREATE FUNCTION deep() RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM n); END $$",
            "CREATE FUNCTION calls() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM deep(); RETURN NULL; END $$",
            "CREATE FUNCTION w() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN EXECUTE TG_ARGV[0]; RETURN NULL; END $$",
            "CREATE TABLE c1 (id int PRIMARY KEY, v text)",
        ],
    )
    .await;
    for (function, refused) in [
        ("calls()", "relation \"n\" does not exist"),
        ("w('DELETE FROM n')", "relation \"n\" cannot be the target of a modifying statement"),
        ("w('UPDATE n SET id = 1')", "relation \"n\" cannot be the target of a modifying statement"),
        ("w('INSERT INTO n VALUES (1)')", "relation \"n\" cannot be the target of a modifying statement"),
    ] {
        let made = format!("CREATE TRIGGER x AFTER INSERT ON c1 REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION {function}");
        ok(&db, &mut s, &made).await;
        let e = send(&db, &mut s, "INSERT INTO c1 VALUES (1, 'a')").await.expect_err(function);
        assert!(e.contains(refused), "{function}: {e}");
        ok(&db, &mut s, "DROP TRIGGER x ON c1").await;
    }
    // Whatever its body is, and beside the rows themselves.
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION deeper() RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE x bigint; BEGIN SELECT count(*) INTO x FROM n; RETURN x; END $$",
            "CREATE TABLE n (id int, v text)",
            "CREATE FUNCTION deepest() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM n $$",
            "CREATE FUNCTION asks() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) SELECT deep() || '-' || deeper() || '-' || deepest() || '-' || count(*) FROM n; RETURN NULL; END $$",
            "CREATE TRIGGER x AFTER INSERT ON c1 REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION asks()",
            "INSERT INTO c1 VALUES (1, 'a')",
        ],
    )
    .await;
    assert_eq!(logged(&db, &mut s).await, "0-0-0-1");
    all(
        &db,
        &mut s,
        &["DROP TRIGGER x ON c1", "DROP FUNCTION deepest()", "DROP TABLE n", "DELETE FROM lg", "DELETE FROM c1"],
    )
    .await;
    let group = "w('INSERT INTO lg (m) SELECT count(*) || v FROM n GROUP BY v')";
    ok(&db, &mut s, &format!("CREATE TRIGGER x AFTER INSERT ON c1 REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION {group}")).await;
    // A temporary table of the name is hidden while the body runs.
    ok(&db, &mut s, "CREATE TEMP TABLE n (id int, v text)").await;
    ok(&db, &mut s, "INSERT INTO c1 VALUES (1, 'a'), (2, 'a')").await;
    assert_eq!(logged(&db, &mut s).await, "2a");
    ok(&db, &mut s, "INSERT INTO n VALUES (7, 'mine')").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT id FROM n").await, [[Some("7".to_string())]]);
    ok(&db, &mut s, "DROP TABLE n").await;
    let e = send(&db, &mut s, "SELECT count(*) FROM n").await.unwrap_err();
    assert!(e.contains("42P01"), "{e}");
}

/// Which triggers may have a `REFERENCING`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_that_may_not_name_its_rows_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
            "CREATE TABLE t (id int PRIMARY KEY, v text)",
            "CREATE VIEW vw AS SELECT * FROM t",
            "CREATE TABLE pt (id int, v text) PARTITION BY RANGE (id)",
            "CREATE TABLE p1 PARTITION OF pt FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE p2 (id int, v text)",
            "CREATE TRIGGER rr AFTER INSERT ON p2 REFERENCING NEW TABLE AS n FOR EACH ROW EXECUTE FUNCTION f()",
            // One FOR EACH STATEMENT may be a partition's.
            "CREATE TRIGGER ps AFTER INSERT ON p1 REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()",
        ],
    )
    .await;
    for (sql, code) in [
        ("CREATE TRIGGER x BEFORE INSERT ON t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()", "42P17"),
        ("CREATE TRIGGER x AFTER INSERT OR UPDATE ON t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()", "0A000"),
        ("CREATE TRIGGER x AFTER UPDATE OF v ON t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()", "0A000"),
        ("CREATE TRIGGER x AFTER INSERT ON vw REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()", "42809"),
        ("CREATE TRIGGER x AFTER INSERT ON p1 REFERENCING NEW TABLE AS n FOR EACH ROW EXECUTE FUNCTION f()", "0A000"),
        ("ALTER TABLE pt ATTACH PARTITION p2 FOR VALUES FROM (10) TO (20)", "0A000"),
    ] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains(code), "{sql}: {e}");
    }
}

/// A `MERGE` is one statement to its target's triggers: those of a statement
/// fire once for each thing its clauses may do, rows or none, and an `UPDATE
/// OF` asks for the columns of all its clauses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_fires_its_statement_triggers_once() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE lg (n serial PRIMARY KEY, m text)",
            "CREATE TABLE t (id int PRIMARY KEY, a int, b int)",
            "INSERT INTO t VALUES (1, 1, 1), (2, 2, 2)",
            "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) VALUES (TG_NAME); IF TG_LEVEL = 'ROW' THEN RETURN coalesce(NEW, OLD); END IF; RETURN NULL; END $$",
            "CREATE TRIGGER ob AFTER UPDATE OF b ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "CREATE TRIGGER sb AFTER UPDATE OF b ON t FOR EACH STATEMENT EXECUTE FUNCTION f()",
            "CREATE TRIGGER sa BEFORE UPDATE OF a ON t FOR EACH STATEMENT EXECUTE FUNCTION f()",
            "CREATE TRIGGER ra BEFORE UPDATE OF a ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "CREATE TRIGGER bi BEFORE INSERT ON t FOR EACH STATEMENT EXECUTE FUNCTION f()",
            "CREATE TRIGGER ad AFTER DELETE ON t FOR EACH STATEMENT EXECUTE FUNCTION f()",
            "CREATE VIEW v AS SELECT id, a AS aa FROM t",
        ],
    )
    .await;
    for (sql, fired) in [
        (
            "MERGE INTO t USING (VALUES (1), (2)) s(k) ON t.id = s.k WHEN MATCHED AND s.k = 1 THEN UPDATE SET a = 5 \
             WHEN MATCHED THEN UPDATE SET b = 6",
            "sa;ra;ra;ob;ob;sb",
        ),
        (
            "MERGE INTO t USING (VALUES (9)) s(k) ON t.id = s.k WHEN MATCHED AND s.k = 1 THEN UPDATE SET a = 5 \
             WHEN MATCHED THEN UPDATE SET b = 6",
            "sa;sb",
        ),
        ("MERGE INTO t USING (VALUES (1)) s(k) ON t.id = s.k WHEN MATCHED THEN DO NOTHING", ""),
        (
            "MERGE INTO t USING (VALUES (9)) s(k) ON t.id = s.k WHEN MATCHED THEN DELETE \
             WHEN NOT MATCHED AND false THEN INSERT VALUES (1, 1, 1)",
            "bi;ad",
        ),
        ("MERGE INTO v USING (VALUES (9)) s(k) ON v.id = s.k WHEN MATCHED THEN UPDATE SET aa = 5", "sa"),
        ("MERGE INTO v USING (VALUES (1), (2)) s(k) ON v.id = s.k WHEN MATCHED THEN UPDATE SET aa = 5", "sa;ra;ra"),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(logged(&db, &mut s).await, fired, "{sql}");
    }
}

/// A trigger is made once those who write its table have ended: what a
/// statement or a block has begun fires the triggers there were.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_is_made_after_the_writes_under_way() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE t (id int PRIMARY KEY)",
            "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.id = NEW.id + 100; RETURN NEW; END $$",
            "BEGIN",
        ],
    )
    .await;
    load(&db, &mut s, "COPY t FROM STDIN", "1\n2\n").await.unwrap();
    let mut other = session(&db);
    let (_, ended) = tokio::join!(ok(&db, &mut other, "CREATE TRIGGER x BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()"), async {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        ok(&db, &mut s, "INSERT INTO t VALUES (3)").await;
        ok(&db, &mut s, "COMMIT").await;
    });
    let () = ended;
    ok(&db, &mut s, "INSERT INTO t VALUES (4)").await;
    let rows = pg_rows(&db, &mut s, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t").await;
    assert_eq!(rows[0][0].as_deref(), Some("1,2,3,104"));
}

/// The rows a triggered write returns wait in a file past the first MiB, and
/// all come, in their order, before the tag.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_returning_waits_in_a_file() {
    use crate::pgwire::result_rest::FILED;
    use std::sync::atomic::Ordering;
    use tokio::io::AsyncReadExt;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE t (id int PRIMARY KEY)",
            "CREATE VIEW v AS SELECT id FROM t",
            "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE TRIGGER x BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "CREATE TRIGGER y INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION f()",
        ],
    )
    .await;
    for target in ["t", "v"] {
        let sql = format!("INSERT INTO {target} SELECT g FROM generate_series(1, 300) g RETURNING id, repeat('x', 9000)");
        let filed = FILED.load(Ordering::Relaxed);
        let Session { state, server, client, .. } = &mut s;
        let run = Box::pin(crate::pgwire::execute_recorded(&db, state, server, &sql, &[], false, None));
        let read = async {
            let (mut described, mut ids) = (0, Vec::new());
            loop {
                let kind = client.read_u8().await.unwrap();
                let len = client.read_i32().await.unwrap() as usize;
                let mut body = vec![0u8; len - 4];
                client.read_exact(&mut body).await.unwrap();
                match kind {
                    b'T' => described += 1,
                    b'D' => {
                        // (The count of values, a length, the id, a length.)
                        let id = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                        assert_eq!(body.len(), 2 + 4 + id + 4 + 9000);
                        ids.push(String::from_utf8_lossy(&body[6..6 + id]).parse::<usize>().unwrap());
                    }
                    b'C' => return (described, ids, String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
                    b'E' => panic!("{}", String::from_utf8_lossy(&body)),
                    _ => {}
                }
            }
        };
        let (ran, (described, ids, tag)) = tokio::join!(run, read);
        ran.unwrap();
        assert_eq!((described, tag.as_str()), (1, "INSERT 0 300"), "{target}");
        assert!(ids.into_iter().eq(1..=300), "{target}");
        assert!(FILED.load(Ordering::Relaxed) > filed, "{target}: nothing waited in a file");
    }
}

/// A foreign key's action joins the rows of a `MERGE` whose own clause changed
/// none: a row trigger that names the other side of them reads its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_action_adds_to_the_rows_of_a_merge() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE lg (n serial PRIMARY KEY, m text)",
            "CREATE FUNCTION fo() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) SELECT 'old ' || coalesce(string_agg(id || '=' || v, ',' ORDER BY id), 'none') FROM o; RETURN NULL; END $$",
            "CREATE FUNCTION fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) SELECT 'new ' || coalesce(string_agg(id || '=' || v, ',' ORDER BY id), 'none') FROM n; RETURN NULL; END $$",
            "CREATE TABLE self (id int PRIMARY KEY, v text, up int REFERENCES self (id) ON DELETE SET NULL)",
            "INSERT INTO self VALUES (1, 'a', NULL), (2, 'b', 1), (3, 'c', 1)",
            "CREATE TRIGGER s_old AFTER UPDATE ON self REFERENCING OLD TABLE AS o FOR EACH STATEMENT EXECUTE FUNCTION fo()",
            "CREATE TRIGGER r_new AFTER UPDATE ON self REFERENCING NEW TABLE AS n FOR EACH ROW EXECUTE FUNCTION fn()",
        ],
    )
    .await;
    let sql = "MERGE INTO self USING (VALUES (1)) s(k) ON self.id = s.k WHEN MATCHED AND v = 'zz' THEN UPDATE SET v = 'q' WHEN MATCHED THEN DELETE";
    ok(&db, &mut s, sql).await;
    assert_eq!(logged(&db, &mut s).await, "new 2=b,3=c;new 2=b,3=c;old 2=b,3=c");
}

/// A COPY of more rows than one batch is one statement to the triggers of a
/// view and of a partitioned table's partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_by_batches_is_one_statement_to_the_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE lg (n serial PRIMARY KEY, m text)",
            "CREATE TABLE base (id int)",
            "CREATE VIEW v AS SELECT id FROM base",
            "CREATE FUNCTION st() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) SELECT TG_WHEN || ' ' || count(*) FROM base; RETURN NULL; END $$",
            "CREATE FUNCTION ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.id % 2 = 0 THEN RETURN NULL; END IF; INSERT INTO base VALUES (NEW.id); RETURN NEW; END $$",
            "CREATE TRIGGER a BEFORE INSERT ON v FOR EACH STATEMENT EXECUTE FUNCTION st()",
            "CREATE TRIGGER b AFTER INSERT ON v FOR EACH STATEMENT EXECUTE FUNCTION st()",
            "CREATE TRIGGER c INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION ins()",
            "CREATE TABLE pt (id int, v text) PARTITION BY RANGE (id)",
            "CREATE TABLE p1 PARTITION OF pt FOR VALUES FROM (0) TO (700)",
            "CREATE TABLE p2 PARTITION OF pt FOR VALUES FROM (700) TO (5000)",
            "CREATE FUNCTION tot() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO lg (m) SELECT TG_NAME || ' ' || count(*) || ' ' || sum(id) FROM n; RETURN NULL; END $$",
            "CREATE FUNCTION rw() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.id IN (1, 1100) THEN INSERT INTO lg (m) SELECT TG_NAME || ' ' || NEW.id || ' of ' || count(*) FROM pt; END IF; \
             RETURN NULL; END $$",
            "CREATE TRIGGER s1 AFTER INSERT ON p1 REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION tot()",
            "CREATE TRIGGER s2 AFTER INSERT ON p2 REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION tot()",
            "CREATE TRIGGER r1 AFTER INSERT ON p1 FOR EACH ROW EXECUTE FUNCTION rw()",
            "CREATE TRIGGER r2 AFTER INSERT ON p2 FOR EACH ROW EXECUTE FUNCTION rw()",
        ],
    )
    .await;
    let lines = (1..=1100).map(|n| format!("{n}\n")).collect::<String>();
    load(&db, &mut s, "COPY v FROM STDIN", &lines).await.unwrap();
    assert_eq!(logged(&db, &mut s).await, "BEFORE 0;AFTER 550");
    load(&db, &mut s, "COPY v FROM STDIN", "").await.unwrap();
    assert_eq!(logged(&db, &mut s).await, "BEFORE 550;AFTER 550");
    load(&db, &mut s, "COPY pt (id) FROM STDIN", &lines).await.unwrap();
    // (699 * 700 / 2, and the rest of 1100 * 1101 / 2.)
    assert_eq!(logged(&db, &mut s).await, "r1 1 of 1100;r2 1100 of 1100;s1 699 244650;s2 401 360900");
}

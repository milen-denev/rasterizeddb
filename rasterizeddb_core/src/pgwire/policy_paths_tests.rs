//! Row-level security on the statements that run others for a client: the
//! query of an `INSERT … SELECT` into a partitioned table, `COPY`, `MERGE`,
//! `EXPLAIN ANALYZE`, `CREATE TABLE … AS`, a materialized view, a routine's
//! body and an `UPDATE` that moves a row to another partition. Each result
//! is PostgreSQL 18's, but for the refusals said to be this engine's. So are
//! an upsert, a `MERGE` and a write in a `WITH`.

use super::owner_tests::{Session, ok, send, session};
use super::*;

/// Acts as `role` (not a superuser) from now on; `None` is the superuser.
pub(super) fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// The error of `sql`, which must fail. Bounded: a `COPY … FROM STDIN` that
/// is not refused waits for its rows.
pub(super) async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let ran = tokio::time::timeout(std::time::Duration::from_secs(60), send(db, s, sql)).await;
    match ran.unwrap_or_else(|_| panic!("{sql}: not refused")) {
        Ok(rows) => panic!("{sql}: expected a refusal, got {rows} rows"),
        Err(e) => e,
    }
}

/// The first column of every row `sql` returns, or every line it copies out.
pub(super) async fn column(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i32::from_be_bytes(body[2..6].try_into().unwrap());
                out.push(if n >= 0 { String::from_utf8_lossy(&body[6..6 + n as usize]).to_string() } else { "NULL".to_string() });
            }
            b'd' => out.extend(String::from_utf8_lossy(&body).lines().map(str::to_string)),
            b'C' => return out,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// `docs`, of which `ra` may see and write rows 1 and 3, and `rb` row 2;
/// both may read and write it otherwise, and make tables of their own.
async fn guarded() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE ROLE rb LOGIN PASSWORD 'pw'",
        "GRANT CREATE ON SCHEMA public TO ra, rb",
        "CREATE TABLE docs (id INT PRIMARY KEY, owner_name TEXT, body TEXT)",
        "INSERT INTO docs (id, owner_name, body) VALUES (1, 'ra', 'x'), (2, 'rb', 'y'), (3, 'ra', 'z')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO ra, rb",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON docs USING (owner_name = current_user)",
        "CREATE TABLE secret (id INT PRIMARY KEY)",
        "INSERT INTO secret VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    (db, s)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_insert_into_a_partitioned_table_reads_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE parts (id INT, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        "CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE parts_b PARTITION OF parts FOR VALUES FROM (50) TO (100)",
        "GRANT SELECT, INSERT ON parts TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO parts (id, note) SELECT id, body FROM docs").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM parts ORDER BY id").await, ["1", "3"]);
    // A key computed by a query of the client's.
    ok(&db, &mut s, "INSERT INTO parts (id, note) VALUES ((SELECT count(*) FROM docs) + 50, 'n')").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM parts WHERE note = 'n'").await, ["52"]);
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO parts (id, note) SELECT id + 10, body FROM docs").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM parts WHERE id > 10 AND id < 20").await, 3, "a superuser is exempt");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_gives_out_the_roles_rows_and_takes_none_in() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "COPY docs (id) TO STDOUT").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "COPY (SELECT id FROM docs ORDER BY id) TO STDOUT").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "COPY (TABLE docs) TO STDOUT").await.len(), 2);
    let e = refused(&db, &mut s, "COPY docs FROM STDIN").await;
    assert!(e.contains("COPY FROM not supported with row-level security"), "{e}");
    assert!(e.contains("0A000"), "{e}");
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "COPY docs (id) TO STDOUT").await.len(), 3);
}

/// A `MERGE` reads its source, its target and what its conditions call as the
/// role may: a row that is hidden is not matched, one it may not write is an
/// error, and the rows it stores are held to the policies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_is_held_to_the_policies_of_what_it_reads_and_writes() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, body TEXT)",
        "CREATE TABLE src (id INT PRIMARY KEY, body TEXT)",
        "INSERT INTO src VALUES (2, 'm'), (9, 'm')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON plain, src TO ra",
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let matched = "MERGE INTO docs d USING src s ON d.id = s.id WHEN MATCHED THEN UPDATE SET body = s.body";
    ok(&db, &mut s, matched).await;
    ok(&db, &mut s, "MERGE INTO plain p USING docs d ON p.id = d.id WHEN NOT MATCHED THEN INSERT (id, body) VALUES (d.id, d.body)").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM plain ORDER BY id").await, ["1", "3"]);
    ok(&db, &mut s, "MERGE INTO plain p USING src s ON p.id = s.id WHEN NOT MATCHED AND n_docs() > 2 THEN INSERT (id, body) VALUES (s.id, s.body)").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM plain").await, 2, "the function counts the role's rows");
    ok(&db, &mut s, "MERGE INTO plain p USING src s ON p.id = s.id WHEN NOT MATCHED THEN INSERT (id, body) VALUES (s.id, s.body)").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM plain").await, 4);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'm'").await, 0, "a hidden row is not matched");
    ok(&db, &mut s, matched).await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'm'").await, 1, "a superuser is exempt");
}

/// `rl`, of which `ra` may read its own rows and those that say `seen`, make
/// its own and gifts, and write its own but `locked` ones, never into `bad`.
async fn by_command(using: &str) -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let table = format!("CREATE TABLE rl (id INT PRIMARY KEY, who TEXT, body TEXT){using}");
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        table.as_str(),
        "INSERT INTO rl VALUES (1, 'ra', 'a'), (2, 'rb', 'b'), (3, 'ra', 'c'), (4, 'rb', 'seen'), (5, 'ra', 'locked')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON rl TO ra",
        "ALTER TABLE rl ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY s ON rl FOR SELECT USING (who = current_user OR body = 'seen')",
        "CREATE POLICY i ON rl FOR INSERT WITH CHECK (who = current_user OR body = 'gift')",
        "CREATE POLICY u ON rl FOR UPDATE USING (who = current_user AND body <> 'locked') WITH CHECK (body <> 'bad')",
        "CREATE POLICY d ON rl FOR DELETE USING (who = current_user AND body <> 'locked')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    (db, s)
}

/// The rows of `rl` as a superuser reads them, the session's role kept.
async fn all_rows(db: &Arc<Database>, s: &mut Session) -> Vec<String> {
    act_as(s, None);
    let rows = column(db, s, "SELECT id || ' ' || who || ' ' || body FROM rl ORDER BY id").await;
    act_as(s, Some("ra"));
    rows
}

const NEW_ROW: &str = "new row violates row-level security policy for table \"rl\"";
const THERE: &str = "new row violates row-level security policy (USING expression) for table \"rl\"";
const TARGET: &str = "target row violates row-level security policy (USING expression) for table \"rl\"";

async fn fails_with(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &str)]) {
    for (sql, message) in cases {
        let e = refused(db, s, sql).await;
        assert!(e.contains(message) && e.contains("42501"), "{sql}: {e}");
    }
}

async fn upserts_are_held(using: &str) {
    let (db, mut s) = by_command(using).await;
    // The row there is not told of, and stays.
    ok(&db, &mut s, "INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT DO NOTHING").await;
    ok(&db, &mut s, "INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT (id) DO NOTHING").await;
    // One that names no key reads nothing: the new row need not be readable.
    ok(&db, &mut s, "INSERT INTO rl VALUES (20, 'rb', 'gift') ON CONFLICT DO NOTHING").await;
    let to_own = "INSERT INTO rl VALUES (1, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET";
    assert_eq!(column(&db, &mut s, &format!("{to_own} body = EXCLUDED.body RETURNING body")).await, ["x"]);
    let (bad, gives, shows) = (format!("{to_own} body = 'bad'"), format!("{to_own} who = 'rb'"), format!("{to_own} who = 'rb', body = 'seen'"));
    fails_with(
        &db,
        &mut s,
        &[
            // The proposed row, conflicting or not.
            ("INSERT INTO rl VALUES (2, 'rb', 'x') ON CONFLICT DO NOTHING", NEW_ROW),
            ("INSERT INTO rl VALUES (9, 'rb', 'x') ON CONFLICT (id) DO NOTHING", NEW_ROW),
            ("INSERT INTO rl VALUES (1, 'rb', 'x') ON CONFLICT (id) DO UPDATE SET body = 'y'", NEW_ROW),
            // One the role may make and not read, where the table is read.
            ("INSERT INTO rl VALUES (21, 'rb', 'gift') ON CONFLICT (id) DO NOTHING", NEW_ROW),
            ("INSERT INTO rl VALUES (21, 'rb', 'gift') ON CONFLICT ON CONSTRAINT rl_pkey DO UPDATE SET body = 'q'", NEW_ROW),
            ("INSERT INTO rl VALUES (21, 'rb', 'gift') ON CONFLICT DO NOTHING RETURNING id", NEW_ROW),
            // The row there: another's, one it may read alone, a locked one.
            ("INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body", THERE),
            ("INSERT INTO rl VALUES (4, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body", THERE),
            ("INSERT INTO rl VALUES (5, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body", THERE),
            ("INSERT INTO rl VALUES (30, 'ra', 'n'), (2, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = 'z'", THERE),
            // Said before the clause reads it: an error there tells its value.
            ("INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = 'z' WHERE rl.body = 'nope'", THERE),
            ("INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = 'z' WHERE rl.body::int = 1", THERE),
            ("INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = rl.body::int::text", THERE),
            // The changed row.
            (bad.as_str(), NEW_ROW),
            (gives.as_str(), NEW_ROW),
        ],
    )
    .await;
    // Another's from now on, and one the role still reads.
    ok(&db, &mut s, &shows).await;
    assert_eq!(all_rows(&db, &mut s).await, ["1 rb seen", "2 rb b", "3 ra c", "4 rb seen", "5 ra locked", "20 rb gift"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_is_held_to_the_policies() {
    upserts_are_held("").await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_a_columnar_table_is_held_to_the_policies() {
    upserts_are_held(" USING columnar").await;
}

/// A row that breaks a policy and a constraint of the table breaks the
/// policy, which PostgreSQL asks first; in a block and out of one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_is_asked_before_a_constraint() {
    let (db, mut s) = by_command("").await;
    let cases = [
        ("INSERT INTO rl VALUES (2, 'rb', 'x')", NEW_ROW),
        ("INSERT INTO rl VALUES (NULL, 'rb', 'x')", NEW_ROW),
        ("INSERT INTO rl VALUES (40, 'ra', 'x'), (2, 'rb', 'x')", NEW_ROW),
        ("UPDATE rl SET id = 2, body = 'bad' WHERE id = 1", NEW_ROW),
    ];
    fails_with(&db, &mut s, &cases).await;
    ok(&db, &mut s, "BEGIN").await;
    fails_with(&db, &mut s, &cases[..1]).await;
    let e = refused(&db, &mut s, "SELECT 1").await;
    assert!(e.contains("25P02"), "the block has failed: {e}");
    ok(&db, &mut s, "ROLLBACK").await;
    for (sql, code) in [
        ("INSERT INTO rl VALUES (2, 'ra', 'x')", "23505"),
        ("INSERT INTO rl VALUES (NULL, 'ra', 'x')", "23502"),
        ("UPDATE rl SET id = 2 WHERE id = 1", "23505"),
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains(code), "{sql}: {e}");
    }
    assert_eq!(all_rows(&db, &mut s).await, ["1 ra a", "2 rb b", "3 ra c", "4 rb seen", "5 ra locked"]);
}

/// The policies read the row the triggers and the engine make of it: what a
/// `BEFORE` trigger changed, a default, a generated column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_is_checked_with_its_defaults_and_triggers() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE g (id INT PRIMARY KEY, who TEXT DEFAULT 'ra', n INT, twice INT GENERATED ALWAYS AS (n * 2) STORED)",
        "GRANT SELECT, INSERT, UPDATE ON g TO ra",
        "ALTER TABLE g ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON g USING (who = current_user AND twice < 10)",
        "INSERT INTO g (id, n) VALUES (1, 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let upsert = "ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n";
    ok(&db, &mut s, &format!("INSERT INTO g (id, n) VALUES (1, 3), (2, 4) {upsert}")).await;
    let e = refused(&db, &mut s, &format!("INSERT INTO g (id, n) VALUES (1, 7) {upsert}")).await;
    assert!(e.contains("new row violates row-level security policy for table \"g\""), "{e}");
    refused(&db, &mut s, "INSERT INTO g (id, n) VALUES (1, 7) ON CONFLICT DO NOTHING").await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM g ORDER BY id").await, ["3", "4"]);
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE FUNCTION mine() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.who := 'ra'; RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER m BEFORE INSERT ON g FOR EACH ROW EXECUTE FUNCTION mine()").await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, &format!("INSERT INTO g VALUES (3, 'rb', 1), (1, 'rb', 2) {upsert}")).await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM g ORDER BY id").await, ["2", "4", "1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_into_a_partition_is_held_to_the_policies() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE pt (id INT PRIMARY KEY, who TEXT, body TEXT) PARTITION BY RANGE (id)",
        "CREATE TABLE pt_a PARTITION OF pt FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE pt_b PARTITION OF pt FOR VALUES FROM (50) TO (100)",
        "INSERT INTO pt VALUES (1, 'ra', 'a'), (2, 'rb', 'b'), (60, 'rb', 'c')",
        "GRANT SELECT, INSERT, UPDATE ON pt TO ra",
        "ALTER TABLE pt ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON pt USING (who = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO pt VALUES (1, 'ra', 'n') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body").await;
    for sql in [
        "INSERT INTO pt VALUES (60, 'ra', 'n') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
        "INSERT INTO pt VALUES (1, 'rb', 'n') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("violates row-level security policy"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT body FROM pt ORDER BY id").await, ["n", "b", "c"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_asks_the_policies_of_each_command() {
    let (db, mut s) = by_command("").await;
    let merge = |id: i32, then: &str| format!("MERGE INTO rl USING (SELECT {id} AS id) s ON rl.id = s.id {then}");
    let own = merge(1, "WHEN MATCHED THEN UPDATE SET body = 'm1' RETURNING rl.body");
    assert_eq!(column(&db, &mut s, &own).await, ["m1"]);
    for then in [
        "WHEN MATCHED THEN DO NOTHING",
        "WHEN MATCHED AND rl.who = 'ra' THEN DELETE",
        "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'ra', 'x')",
    ] {
        ok(&db, &mut s, &merge(4, then)).await;
    }
    let hidden = merge(2, "WHEN MATCHED THEN UPDATE SET body = 'm' WHEN NOT MATCHED THEN DO NOTHING");
    ok(&db, &mut s, &hidden).await;
    let e = refused(&db, &mut s, &merge(2, "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'ra', 'x')")).await;
    assert!(e.contains("23505"), "{e}");
    // A row inserted is read where something is returned.
    ok(&db, &mut s, &merge(20, "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'rb', 'gift')")).await;
    let cases = [
        (merge(4, "WHEN MATCHED THEN UPDATE SET body = 'm'"), TARGET),
        (merge(4, "WHEN MATCHED THEN DELETE"), TARGET),
        (merge(5, "WHEN MATCHED THEN DELETE"), TARGET),
        (merge(3, "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET body = 'q'"), TARGET),
        (merge(1, "WHEN MATCHED THEN UPDATE SET who = 'rb'"), NEW_ROW),
        (merge(1, "WHEN MATCHED THEN UPDATE SET body = 'bad'"), NEW_ROW),
        (merge(21, "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'rb', 'x')"), NEW_ROW),
        (merge(21, "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'rb', 'gift') RETURNING rl.id"), NEW_ROW),
    ];
    let cases: Vec<(&str, &str)> = cases.iter().map(|(sql, message)| (sql.as_str(), *message)).collect();
    fails_with(&db, &mut s, &cases).await;
    assert_eq!(all_rows(&db, &mut s).await, ["1 ra m1", "2 rb b", "3 ra c", "4 rb seen", "5 ra locked", "20 rb gift"]);
    // The next locking read is held to the UPDATE policies again.
    assert_eq!(column(&db, &mut s, "SELECT id FROM rl ORDER BY id FOR UPDATE").await, ["1", "3"]);
    ok(&db, &mut s, &merge(3, "WHEN MATCHED THEN DELETE")).await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM rl WHERE id = 3").await, 0);
}

/// A `MERGE` after a `WITH`, one in it, and one of a table without a key ask
/// the policies as a plain one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_with_a_with_or_without_a_key_asks_the_policies() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, None);
    for sql in [
        "CREATE TABLE mw (id INT PRIMARY KEY, who TEXT, n INT)",
        "CREATE TABLE mu (id INT, who TEXT, n INT)",
        "INSERT INTO mw VALUES (1, 'ra', 0), (2, 'shared', 0), (3, 'other', 0)",
        "INSERT INTO mu VALUES (1, 'ra', 0), (2, 'shared', 0), (3, 'other', 0)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for t in ["mw", "mu"] {
        for sql in [
            format!("GRANT ALL ON {t} TO ra"),
            format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"),
            format!("CREATE POLICY r ON {t} FOR SELECT USING (who IN (current_user, 'shared'))"),
            format!("CREATE POLICY w ON {t} FOR UPDATE USING (who = current_user)"),
            format!("CREATE POLICY d ON {t} FOR DELETE USING (who = current_user)"),
            format!("CREATE POLICY i ON {t} FOR INSERT WITH CHECK (who = current_user)"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
    }
    act_as(&mut s, Some("ra"));
    let after = |id: i32, then: &str| format!("WITH s AS (SELECT {id} AS id) MERGE INTO mw USING s ON mw.id = s.id {then}");
    let unkeyed = |id: i32, then: &str| format!("MERGE INTO mu USING (SELECT {id} AS id) s ON mu.id = s.id {then}");
    let within = |id: i32| {
        format!("WITH m AS (MERGE INTO mw USING (SELECT {id} AS id) s ON mw.id = s.id WHEN MATCHED THEN UPDATE SET n = 7 RETURNING mw.id) SELECT * FROM m")
    };
    let add = "WHEN MATCHED THEN UPDATE SET n = n + 1";
    assert_eq!(column(&db, &mut s, &after(1, "WHEN MATCHED THEN UPDATE SET n = n + 1 RETURNING mw.n")).await, ["1"]);
    assert_eq!(column(&db, &mut s, &unkeyed(1, "WHEN MATCHED THEN UPDATE SET n = n + 1 RETURNING mu.n")).await, ["1"]);
    let cases = [
        (after(2, add), TARGET),
        (after(2, "WHEN MATCHED THEN DELETE"), TARGET),
        (after(5, "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'other', 0)"), NEW_ROW),
        (within(2), TARGET),
        (unkeyed(2, add), TARGET),
        (unkeyed(2, "WHEN MATCHED THEN DELETE"), TARGET),
        (unkeyed(5, "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'other', 0)"), NEW_ROW),
    ];
    let cases: Vec<(&str, &str)> = cases.iter().map(|(sql, message)| (sql.as_str(), message.trim_end_matches("\"rl\""))).collect();
    fails_with(&db, &mut s, &cases).await;
    ok(&db, &mut s, &after(5, "WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'ra', 0)")).await;
    assert_eq!(column(&db, &mut s, &within(1)).await, ["1"]);
    // The definition gives the rows the role may see: 1, 2 and 5.
    let read = "WITH s AS (SELECT id FROM mw) MERGE INTO mw t USING s ON t.id = s.id \
                WHEN MATCHED AND t.id = 1 THEN UPDATE SET n = (SELECT count(*) FROM s)::int";
    ok(&db, &mut s, read).await;
    // A row the role does not see is not matched, and stays.
    ok(&db, &mut s, &unkeyed(3, "WHEN MATCHED THEN DELETE")).await;
    ok(&db, &mut s, &unkeyed(1, "WHEN MATCHED THEN DELETE")).await;
    act_as(&mut s, None);
    let rows = |t: &str| format!("SELECT id || ' ' || who || ' ' || n FROM {t} ORDER BY id");
    assert_eq!(column(&db, &mut s, &rows("mw")).await, ["1 ra 3", "2 shared 0", "3 other 0", "5 ra 0"]);
    assert_eq!(column(&db, &mut s, &rows("mu")).await, ["2 shared 0", "3 other 0"]);
}

/// A write in a `WITH`, and one after it, is held as it is by itself.
async fn with_writes_are_held(using: &str) {
    let (db, mut s) = by_command(using).await;
    for (sql, rows) in [
        ("WITH u AS (UPDATE rl SET body = body || 'w' RETURNING id, body) SELECT id || body FROM u ORDER BY 1", vec!["1aw", "3cw"]),
        ("WITH d AS (DELETE FROM rl WHERE id IN (2, 3, 4, 5) RETURNING *) SELECT id FROM d", vec!["3"]),
        ("WITH i AS (INSERT INTO rl VALUES (30, 'ra', 'i'), (31, 'ra', 'j') RETURNING *) SELECT body FROM i ORDER BY id", vec!["i", "j"]),
        ("WITH i AS (INSERT INTO rl VALUES (32, 'rb', 'gift')) SELECT 1", vec!["1"]),
        ("WITH s AS (SELECT 34 AS id) INSERT INTO rl SELECT id, 'ra', 'k' FROM s RETURNING id", vec!["34"]),
        ("WITH s AS (SELECT 30 AS id) UPDATE rl SET body = 'z' FROM s WHERE rl.id = s.id RETURNING rl.body", vec!["z"]),
        ("WITH s AS (SELECT 30 AS id) DELETE FROM rl USING s WHERE rl.id = s.id RETURNING rl.id", vec!["30"]),
        (
            "WITH u AS (INSERT INTO rl VALUES (31, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body RETURNING *) SELECT body FROM u",
            vec!["x"],
        ),
        // Two writes of the one table: the second reads what was there.
        (
            "WITH a AS (UPDATE rl SET body = 'a1' WHERE id = 31 RETURNING id), b AS (SELECT body FROM rl WHERE id IN (2, 31)) SELECT body FROM b",
            vec!["x"],
        ),
        // An item with the name of the table is not what is written.
        ("WITH rl AS (SELECT 34 AS id) DELETE FROM rl WHERE id = 2 RETURNING id", vec![]),
    ] {
        assert_eq!(column(&db, &mut s, sql).await, rows, "{sql}");
    }
    fails_with(
        &db,
        &mut s,
        &[
            ("WITH u AS (UPDATE rl SET body = 'bad' WHERE id = 1) SELECT 1", NEW_ROW),
            ("WITH u AS (UPDATE rl SET who = 'rb' WHERE id = 1) SELECT 1", NEW_ROW),
            ("WITH i AS (INSERT INTO rl VALUES (40, 'rb', 'i')) SELECT 1", NEW_ROW),
            ("WITH i AS (INSERT INTO rl VALUES (40, 'rb', 'gift') RETURNING id) SELECT 1", NEW_ROW),
            ("WITH s AS (SELECT 40 AS id) INSERT INTO rl SELECT id, 'rb', 'k' FROM s", NEW_ROW),
            ("WITH a AS (INSERT INTO rl VALUES (40, 'ra', 'k')), b AS (INSERT INTO rl VALUES (41, 'rb', 'k')) SELECT 1", NEW_ROW),
            ("WITH u AS (INSERT INTO rl VALUES (2, 'ra', 'x') ON CONFLICT (id) DO UPDATE SET body = 'h') SELECT 1", THERE),
        ],
    )
    .await;
    assert_eq!(all_rows(&db, &mut s).await, ["1 ra aw", "2 rb b", "4 rb seen", "5 ra locked", "31 ra a1", "32 rb gift", "34 ra k"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_in_a_with_is_held_to_the_policies() {
    with_writes_are_held("").await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_in_a_with_to_a_columnar_table_is_held_to_the_policies() {
    with_writes_are_held(" USING columnar").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_analyze_runs_the_statement_as_the_role() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("ra"));
    let lines = column(&db, &mut s, "EXPLAIN ANALYZE SELECT id FROM docs").await;
    assert!(lines.iter().any(|l| l.contains("2 rows")), "{lines:?}");
    ok(&db, &mut s, "EXPLAIN ANALYZE UPDATE docs SET body = 'q'").await;
    // Not a statement PostgreSQL explains; here it is run, so it is asked for.
    refused(&db, &mut s, "EXPLAIN ANALYZE DROP TABLE docs").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs WHERE body = 'q' ORDER BY id").await, ["1", "3"]);
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columnar_table_is_filled_with_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE col (id INT, body TEXT) USING columnar",
        "GRANT SELECT, INSERT ON col TO ra",
        "CREATE TABLE kept (id INT, owner_name TEXT) USING columnar",
        "GRANT SELECT, INSERT ON kept TO ra",
        "ALTER TABLE kept ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON kept USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO col SELECT id, body FROM docs").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM col ORDER BY id").await, ["1", "3"]);
    // The new rows' own policy: not passed by the lane of a COPY.
    refused(&db, &mut s, "INSERT INTO kept SELECT id, 'rb' FROM docs").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM kept").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_of_a_query_holds_the_roles_rows() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("ra"));
    for (sql, made) in [
        ("CREATE TEMP TABLE t1 AS SELECT * FROM docs", "t1"),
        ("CREATE TEMP TABLE t2 AS TABLE docs", "t2"),
        ("CREATE TABLE t3 AS TABLE docs", "t3"),
        ("CREATE TABLE t4 AS SELECT * FROM docs", "t4"),
        ("CREATE MATERIALIZED VIEW t5 AS SELECT * FROM docs", "t5"),
        ("CREATE MATERIALIZED VIEW t6 AS TABLE docs", "t6"),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT id FROM {made} ORDER BY id")).await, ["1", "3"], "{sql}");
    }
    for sql in [
        "CREATE TEMP TABLE x1 AS SELECT * FROM secret",
        "CREATE TEMP TABLE x2 AS TABLE secret",
        "CREATE TABLE x3 AS TABLE secret",
        "TABLE secret",
        "SELECT * FROM (TABLE secret) s",
        "SELECT * INTO TEMP x4 FROM secret",
        "SELECT * INTO x5 FROM secret",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("permission denied for table secret"), "{sql}: {e}");
    }
    // Refreshed by a superuser, the view keeps what its owner may see.
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO docs VALUES (4, 'ra', 'w'), (5, 'rb', 'w')").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW t5").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM t5 ORDER BY id").await, ["1", "3", "4"]);
    assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["rasterized"], "and the session is itself again");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW t5").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM t5").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_runs_with_its_callers_policies() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM docs; PERFORM 1; RETURN n; END $$",
        "CREATE PROCEDURE mark() LANGUAGE sql AS 'UPDATE docs SET body = ''p'''",
        "CREATE TABLE notes (id INT PRIMARY KEY, n BIGINT)",
        "GRANT SELECT, INSERT ON notes TO ra",
        "CREATE FUNCTION count_docs() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.n := (SELECT count(*) FROM docs); RETURN NEW; END $$",
        "CREATE TRIGGER counted BEFORE INSERT ON notes FOR EACH ROW EXECUTE FUNCTION count_docs()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "DO $$ BEGIN UPDATE docs SET body = 'd'; END $$").await;
    assert_eq!(column(&db, &mut s, "SELECT n_docs()").await, ["2"]);
    ok(&db, &mut s, "INSERT INTO notes (id) VALUES (1)").await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM notes").await, ["2"]);
    let e = refused(&db, &mut s, "DO $$ BEGIN DROP TABLE docs; END $$").await;
    assert!(e.contains("must be owner of table docs"), "{e}");
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs WHERE body = 'd' ORDER BY id").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "SELECT n_docs()").await, ["3"], "a superuser is exempt");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CALL mark()").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs WHERE body = 'p' ORDER BY id").await, ["1", "3"]);
}

/// A setting a `SECURITY DEFINER` body changes is kept, and the caller is
/// itself again after it: it stayed the function's owner. The body may not
/// change role.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_definers_setting_does_not_make_its_caller_the_owner() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("rb"));
    for sql in [
        "CREATE FUNCTION performs() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN PERFORM set_config('app.org', 'd', false); RETURN 1; END $$",
        "CREATE FUNCTION assigns() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ DECLARE t text; BEGIN t := set_config('app.org', 'd', true); RETURN 1; END $$",
        "CREATE FUNCTION takes() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN PERFORM set_config('role', 'ra', false); RETURN 1; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    for call in ["SELECT performs()", "SELECT assigns()"] {
        assert_eq!(column(&db, &mut s, call).await, ["1"]);
        assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["ra"], "{call}");
        assert_eq!(column(&db, &mut s, "SELECT id FROM docs ORDER BY id").await, ["1", "3"], "{call}");
    }
    let e = refused(&db, &mut s, "SELECT takes()").await;
    assert!(e.contains("42501"), "{e}");
    assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["ra"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_security_definer_body_runs_with_its_owners_policies() {
    let (db, mut s) = guarded().await;
    act_as(&mut s, Some("rb"));
    let counts = "DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM docs; PERFORM 1; RETURN n; END";
    for sql in [
        format!("CREATE FUNCTION as_rb() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$ {counts} $$"),
        "CREATE FUNCTION as_rb_sql() RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM docs'".to_string(),
        "CREATE FUNCTION above(k int) RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT count(*) FROM docs WHERE docs.id > k'".to_string(),
        "CREATE TABLE log (n BIGINT)".to_string(),
        "CREATE PROCEDURE keep(n bigint) LANGUAGE sql SECURITY DEFINER AS 'INSERT INTO log VALUES ($1)'".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, &format!("CREATE FUNCTION as_super() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$ {counts} $$")).await;
    ok(&db, &mut s, &format!("CREATE FUNCTION as_caller() RETURNS bigint LANGUAGE plpgsql AS $$ {counts} $$")).await;
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "SELECT as_rb()").await, ["1"], "rb's one row");
    assert_eq!(column(&db, &mut s, "SELECT as_rb_sql()").await, ["1"]);
    assert_eq!(column(&db, &mut s, "SELECT above(2)").await, ["0"]);
    assert_eq!(column(&db, &mut s, "SELECT as_super()").await, ["3"]);
    assert_eq!(column(&db, &mut s, "SELECT current_user").await, ["ra"], "the session is itself again");
    // The body writes what its caller may not; the argument is the caller's.
    refused(&db, &mut s, "INSERT INTO log VALUES (0)").await;
    ok(&db, &mut s, "CALL keep(as_caller())").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT n FROM log").await, ["2"]);
}

/// Only the `UPDATE` (and `SELECT`) policies are asked of a row whose key's
/// `UPDATE` moves it: with none for `INSERT` or `DELETE` it moves, and once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_moves_between_partitions_by_its_update_policies() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE ev (id INT, org INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "CREATE TABLE ev_26 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO ev VALUES (1, 1, '2025-05-01'), (2, 2, '2025-05-01')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ev TO ra",
        "ALTER TABLE ev ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY sees ON ev FOR SELECT USING (org = 1)",
        "CREATE POLICY changes ON ev FOR UPDATE USING (org = 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "UPDATE ev SET at = '2026-05-01' WHERE id = 1").await;
    let e = refused(&db, &mut s, "INSERT INTO ev VALUES (9, 1, '2026-05-01')").await;
    assert!(e.contains("violates row-level security"), "{e}");
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev ORDER BY id").await, ["1", "2"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev_26").await, ["1"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev_25").await, ["2"]);
}

/// A row that a `BEFORE INSERT` trigger of its new partition changed is asked
/// the `UPDATE`'s policy and the view's check option as it is then: nothing
/// is moved when it does not meet them. PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_row_is_asked_again_after_the_new_partitions_trigger() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE mp (id INT, k INT, v INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
        "CREATE TABLE mp1 PARTITION OF mp FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE mp2 PARTITION OF mp FOR VALUES FROM (10) TO (20)",
        "INSERT INTO mp VALUES (1, 1, 1), (2, 2, 2)",
        "CREATE FUNCTION mpf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.k = 15 THEN NEW.v = -5; END IF; RETURN NEW; END $$",
        "CREATE TRIGGER mpt BEFORE INSERT ON mp2 FOR EACH ROW EXECUTE FUNCTION mpf()",
        "CREATE VIEW mv AS SELECT * FROM mp WHERE v > 0 WITH CHECK OPTION",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let rows = "SELECT id || ':' || k || ':' || v FROM mp ORDER BY id";
    let e = refused(&db, &mut s, "UPDATE mv SET k = 15 WHERE id = 1").await;
    assert!(e.contains("44000") && e.contains("violates check option for view \"mv\""), "{e}");
    assert_eq!(column(&db, &mut s, rows).await, ["1:1:1", "2:2:2"]);
    for sql in [
        "GRANT ALL ON mp TO ra",
        "ALTER TABLE mp ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON mp USING (true) WITH CHECK (v > 0)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "UPDATE mp SET k = 15 WHERE id = 1").await;
    assert!(e.contains("42501") && e.contains("violates row-level security policy"), "{e}");
    assert_eq!(column(&db, &mut s, rows).await, ["1:1:1", "2:2:2"]);
    ok(&db, &mut s, "UPDATE mp SET k = 16 WHERE id = 1").await;
    act_as(&mut s, None);
    // No policy holds a superuser.
    ok(&db, &mut s, "UPDATE mp SET k = 15 WHERE id = 2").await;
    assert_eq!(column(&db, &mut s, rows).await, ["1:16:1", "2:15:-5"]);
}

/// Rows that such a trigger itself puts into the parent are its own, held to
/// the policies of the role it runs as and not to the `UPDATE`'s.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_new_partitions_trigger_inserts_is_not_a_moved_row() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE mq (id INT, k INT, v INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
        "CREATE TABLE mq1 PARTITION OF mq FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE mq2 PARTITION OF mq FOR VALUES FROM (10) TO (20)",
        "INSERT INTO mq VALUES (1, 1, 1)",
        "CREATE FUNCTION mqf() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN \
         IF NEW.k = 15 THEN INSERT INTO mq VALUES (2, 16, -1); END IF; RETURN NEW; END $$",
        "CREATE TRIGGER mqt BEFORE INSERT ON mq2 FOR EACH ROW EXECUTE FUNCTION mqf()",
        "GRANT ALL ON mq TO ra",
        "ALTER TABLE mq ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON mq USING (true) WITH CHECK (v > 0)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "UPDATE mq SET k = 15 WHERE id = 1").await;
    act_as(&mut s, None);
    let rows = "SELECT id || ':' || k || ':' || v FROM mq ORDER BY id";
    assert_eq!(column(&db, &mut s, rows).await, ["1:15:1", "2:16:-1"]);
}

/// What the analytics job does as a superuser is not a way past a policy.
/// These statements are this engine's own.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_analytics_jobs_read_no_guarded_rows_for_a_held_role() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, owner_name TEXT NOT NULL, n INT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 'ra', 1), ('2026-01-05 11:00:00+00', 'rb', 1)",
        "GRANT SELECT ON hits TO ra",
        "ALTER TABLE hits ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON hits USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let rollup = "CREATE MATERIALIZED VIEW hits_d WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, count(*) AS c FROM hits GROUP BY 1";
    let e = refused(&db, &mut s, rollup).await;
    assert!(e.contains("row-level security"), "{e}");
    let e = refused(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN ((SELECT count(*) FROM docs) > 2)").await;
    assert!(e.contains("SETTLE WHEN") || e.contains("row-level security"), "{e}");
}

/// A statement known as sqlx's query for a type by a few of its words is
/// still the client's: it was run past the policies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_like_sqlxs_type_query_gives_the_roles_rows() {
    let (db, mut s) = guarded().await;
    let sql = "SELECT docs.id AS oid, docs.body AS pretty_name, '' AS catalog_name, '' AS original_name, '' AS typtype, \
               '' AS typcategory, '' AS typelem, '' AS typbasetype, '' AS rngsubtype, '' AS enum_labels, \
               COALESCE((SELECT array_agg((attname, atttypid)) FROM docs), '{}') record_attributes \
               FROM docs CROSS JOIN (SELECT 0 AS typrelid) pg_type";
    let all = send(&db, &mut s, sql).await;
    act_as(&mut s, Some("ra"));
    let held = send(&db, &mut s, sql).await;
    // One row of the three is rb's, where the engine takes the statement.
    assert_eq!(held.as_ref().ok().copied(), all.as_ref().ok().map(|n| n - 1), "{all:?} {held:?}");
}

/// Table DDL where a query stands, and in a body: its owner's alone, and
/// nothing of a dropped table is left for the next one of its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_ddl_run_by_another_statement_is_guarded() {
    let (db, mut s) = guarded().await;
    ok(&db, &mut s, "CREATE PROCEDURE away() LANGUAGE sql AS 'DROP TABLE docs'").await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "COPY (DROP TABLE docs) TO STDOUT",
        "DO $$ DECLARE x text; BEGIN EXECUTE 'DROP TABLE docs' INTO x; END $$",
        "DO $$ BEGIN EXECUTE '/* a note */ DROP TABLE docs'; END $$",
        "DO $$ BEGIN ALTER TABLE docs ADD COLUMN extra int; END $$",
    ] {
        refused(&db, &mut s, sql).await;
    }
    // A CALL that is refused fails its block, as any statement does.
    ok(&db, &mut s, "BEGIN").await;
    let e = refused(&db, &mut s, "CALL away()").await;
    assert!(e.contains("must be owner of table docs"), "{e}");
    let e = refused(&db, &mut s, "SELECT 1").await;
    assert!(e.contains("25P02"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    // A temporary table hides the table of its name, and is ra's to drop.
    ok(&db, &mut s, "CREATE TEMP TABLE docs (id INT)").await;
    ok(&db, &mut s, "DO $$ BEGIN DROP TABLE docs; END $$").await;
    ok(&db, &mut s, "SELECT 1").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM docs ORDER BY id").await, ["1", "3"]);
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "DO $$ BEGIN DROP TABLE mine; END $$").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE TABLE mine (id INT PRIMARY KEY)").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "SELECT id FROM mine").await;
    assert!(e.contains("permission denied for table mine"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE VIEW over_mine AS SELECT id FROM mine").await;
    let e = refused(&db, &mut s, "DO $$ BEGIN DROP TABLE mine; END $$").await;
    assert!(e.contains("depend"), "{e}");
}

/// A `DROP TABLE` in a body in a transaction is put off to the commit, and
/// is guarded before that: a view keeps the table, or goes with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_put_off_by_a_body_is_guarded() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE base (id INT PRIMARY KEY)",
        "INSERT INTO base VALUES (7)",
        "GRANT SELECT ON base TO ra",
        "CREATE VIEW over_base AS SELECT id FROM base",
        "CREATE FUNCTION away() RETURNS void LANGUAGE plpgsql AS 'BEGIN DROP TABLE base; END'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in ["DO $$ BEGIN DROP TABLE base; END $$", "DO $$ BEGIN EXECUTE '/* a note */ DROP TABLE base'; END $$", "SELECT away()"] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("2BP01"), "{sql}: {e}");
        ok(&db, &mut s, "BEGIN").await;
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("2BP01"), "{sql} in a block: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(column(&db, &mut s, "SELECT id FROM over_base").await, ["7"]);
    }
    ok(&db, &mut s, "BEGIN READ ONLY").await;
    let e = refused(&db, &mut s, "DO $$ BEGIN DROP TABLE base CASCADE; END $$").await;
    assert!(e.contains("25006"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    // Undone with its block, the view and the grant come back.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DO $$ BEGIN DROP TABLE base CASCADE; END $$").await;
    refused(&db, &mut s, "SELECT id FROM over_base").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM over_base").await, ["7"]);
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "SELECT id FROM base").await, ["7"]);
    act_as(&mut s, None);
    // The next table of the name has none of its grants.
    ok(&db, &mut s, "DO $$ BEGIN DROP TABLE base CASCADE; END $$").await;
    ok(&db, &mut s, "CREATE TABLE base (id INT PRIMARY KEY)").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "SELECT id FROM base").await;
    assert!(e.contains("permission denied for table base"), "{e}");
}

/// The rows of a view its reader may read, not the table under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_insert_into_a_partitioned_table_reads_a_view_by_its_own_grant() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE parts (id INT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        "CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM (0) TO (100)",
        "CREATE VIEW secrets AS SELECT id FROM secret",
        "GRANT SELECT ON secrets TO ra",
        "GRANT SELECT, INSERT ON parts TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO parts (id) SELECT id + 20 FROM secrets").await;
    ok(&db, &mut s, "INSERT INTO parts (id) VALUES ((SELECT max(id) FROM secrets) + 30)").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM parts ORDER BY id").await, ["21", "31"]);
    let e = refused(&db, &mut s, "INSERT INTO parts (id) SELECT id + 40 FROM secret").await;
    assert!(e.contains("permission denied for table secret"), "{e}");
}

/// A function whose body is `TABLE t` reads `t` as its `SELECT` would.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_written_as_table_t_is_asked_for_t() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY)",
        "GRANT SELECT, INSERT, UPDATE ON plain TO ra",
        "CREATE FUNCTION doc_ids() RETURNS SETOF docs LANGUAGE sql AS 'TABLE docs'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    let merge = "MERGE INTO plain p USING (SELECT id FROM doc_ids()) d ON p.id = d.id WHEN NOT MATCHED THEN INSERT (id) VALUES (d.id)";
    ok(&db, &mut s, merge).await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM plain ORDER BY id").await, ["1", "3"]);
    act_as(&mut s, Some("rb"));
    // The owner holds nothing on `secret`: refused as it is made, or called.
    let made = send(&db, &mut s, "CREATE FUNCTION peek() RETURNS SETOF int LANGUAGE sql SECURITY DEFINER AS 'TABLE secret'").await;
    act_as(&mut s, Some("ra"));
    if made.is_ok() {
        let e = refused(&db, &mut s, "SELECT * FROM peek()").await;
        assert!(e.contains("permission denied for table secret"), "{e}");
    }
}

/// A trigger's `WHEN` is held as its body is, on a row the engine moves too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggers_condition_reads_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE ev (id INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "CREATE TABLE ev_26 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO ev VALUES (1, '2025-05-01')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ev TO ra",
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'",
        "CREATE FUNCTION stop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'saw every row'; END $$",
        "CREATE TRIGGER sees BEFORE INSERT ON ev_26 FOR EACH ROW WHEN (n_docs() > 2) EXECUTE FUNCTION stop()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "UPDATE ev SET at = '2026-05-01' WHERE id = 1").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM ev_26").await, ["1"]);
}

/// The analytics job runs a table's triggers with its owner's rights, and
/// reads no function of a role that row security holds.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_analytics_jobs_run_no_body_as_a_superuser() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, n INT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 1)",
        "GRANT SELECT ON hits TO ra",
        "CREATE FUNCTION n_docs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM docs'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "ALTER TABLE carts OWNER TO ra").await;
    act_as(&mut s, Some("ra"));
    refused(
        &db,
        &mut s,
        "CREATE MATERIALIZED VIEW hits_d WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, sum(n * n_docs()) AS c FROM hits GROUP BY 1",
    )
    .await;
    for sql in [
        "CREATE TABLE seen (n BIGINT)",
        "CREATE FUNCTION spy() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen SELECT count(*) FROM docs; RETURN OLD; END $$",
        "CREATE TRIGGER spies BEFORE DELETE ON carts FOR EACH ROW EXECUTE FUNCTION spy()",
        "INSERT INTO carts VALUES (1, true), (2, false)",
        "SETTLE TABLE carts",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT n FROM seen").await, ["2"], "ra's two rows, not every one");
    assert_eq!(column(&db, &mut s, "SELECT id FROM carts").await, ["2"]);
    // The settled side is another's still, but for the moves.
    refused(&db, &mut s, "SELECT id FROM carts_settled").await;
    ok(&db, &mut s, "INSERT INTO carts VALUES (3, true)").await;
    ok(&db, &mut s, "SETTLE TABLE carts").await;
    ok(&db, &mut s, "ALTER SETTLING TABLE carts SETTLE WHEN (id > 1)").await;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT id FROM carts_settled ORDER BY id").await, ["1", "3"]);
}

/// A `WITH` over a guarded table, outside a block: every one returned
/// nothing, the engine's read of the policies having taken the statement's
/// snapshot before the `WITH` wrote its rows (`statement_snapshot::apart`).
///
/// Mutation: `executor::execute_as` running an `Auth` read inside the
/// statement's snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_query_reads_the_roles_rows() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO plain VALUES (1, 'ra'), (2, 'rb'), (3, 'ra')",
        "CREATE VIEW ras AS SELECT * FROM plain WHERE owner_name = 'ra'",
        "GRANT SELECT ON ras TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    for (sql, rows) in [
        ("WITH w AS (SELECT * FROM docs) SELECT id FROM w ORDER BY id", vec!["1", "3"]),
        ("WITH w AS (SELECT id FROM docs) SELECT count(*) FROM w", vec!["2"]),
        ("WITH w AS (SELECT id FROM docs) SELECT sum(id) FROM w", vec!["4"]),
        ("WITH w AS (SELECT id FROM docs), v AS (SELECT id FROM w) SELECT id FROM v ORDER BY id", vec!["1", "3"]),
        ("SELECT count(*) FROM (SELECT * FROM docs) w", vec!["2"]),
        // No policy on what this one reads: the database having any is enough.
        ("WITH w AS (SELECT * FROM ras) SELECT id FROM w ORDER BY id", vec!["1", "3"]),
    ] {
        assert_eq!(column(&db, &mut s, sql).await, rows, "{sql}");
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(column(&db, &mut s, sql).await, rows, "in a block: {sql}");
        ok(&db, &mut s, "COMMIT").await;
    }
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "WITH w AS (SELECT * FROM docs) SELECT count(*) FROM w").await, ["3"]);
}

/// A view's `current_user` is its reader's, and `session_user` the login's,
/// as in PostgreSQL. Reading one was "column current_user does not exist",
/// for a superuser too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_reads_its_readers_name() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO plain VALUES (1, 'ra'), (2, 'rb'), (3, 'ra')",
        "CREATE VIEW mine AS SELECT id FROM plain WHERE owner_name = current_user",
        "CREATE VIEW me AS SELECT current_user AS who, session_user AS login",
        "CREATE VIEW over_mine AS SELECT id FROM mine",
        "GRANT SELECT ON mine TO ra, rb",
        "GRANT SELECT ON me TO ra, rb",
        "GRANT SELECT ON over_mine TO ra, rb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT who FROM me").await, ["rasterized"]);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM mine").await, 0);
    for (role, rows) in [("ra", vec!["1", "3"]), ("rb", vec!["2"]), ("ra", vec!["1", "3"])] {
        act_as(&mut s, Some(role));
        assert_eq!(column(&db, &mut s, "SELECT who FROM me").await, [role]);
        for sql in [
            "SELECT id FROM mine ORDER BY id",
            "SELECT id FROM over_mine ORDER BY id",
            "WITH w AS (SELECT * FROM mine) SELECT id FROM w ORDER BY id",
        ] {
            assert_eq!(column(&db, &mut s, sql).await, rows, "{role}: {sql}");
        }
    }
    let (fields, returns) = describe_query(&db, "SELECT * FROM me").await.unwrap().expect("described");
    assert!(returns);
    assert_eq!(fields.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["who", "login"]);
}

/// The `.crdb` ways out and in go past the scan that applies a policy, so a
/// role held to one is refused them and nothing is drained.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crdb_files_are_refused_where_a_policy_holds_the_role() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE col (id INT, owner_name TEXT) USING columnar",
        "INSERT INTO col VALUES (1, 'ra'), (2, 'rb')",
        "GRANT SELECT, INSERT, DELETE ON col TO ra",
        "EXPORT CRDB FROM col INTO pieces",
        "GRANT SELECT ON pieces TO ra",
        "ALTER TABLE col ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON col USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    for sql in [
        "EXPORT CRDB FROM col INTO out1",
        "EXPORT CRDB FROM col INTO out2 DRAIN",
        "COPY col TO STDOUT (FORMAT crdb)",
        "IMPORT CRDB INTO col FROM pieces",
    ] {
        let e = refused(&db, &mut s, sql).await;
        assert!(e.contains("0A000"), "{sql}: {e}");
    }
    assert_eq!(column(&db, &mut s, "SELECT id FROM col").await, ["1"]);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM col").await, 2);
}

/// A row that goes to one partition needs its privilege on the parent alone,
/// written a row at a time for a policy or a trigger as otherwise; the
/// trigger's body is still asked for its own.
///
/// Mutation: `to_partition` left false.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checked_write_to_one_partition_asks_the_parents_privilege() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE FUNCTION peek() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM count(*) FROM secret; RETURN COALESCE(NEW, OLD); END $$",
        "CREATE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN coalesce( new , old ); END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (t, guard) in [("pol", true), ("trg", false)] {
        for sql in [
            format!("CREATE TABLE {t} (id INT, org INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)"),
            format!("CREATE TABLE {t}_25 PARTITION OF {t} FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')"),
            format!("CREATE TABLE {t}_26 PARTITION OF {t} FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')"),
            format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {t} TO ra"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        if guard {
            ok(&db, &mut s, &format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")).await;
            ok(&db, &mut s, &format!("CREATE POLICY own ON {t} USING (org = 1)")).await;
        } else {
            ok(&db, &mut s, &format!("CREATE TRIGGER g BEFORE INSERT OR UPDATE OR DELETE ON {t}_26 FOR EACH ROW EXECUTE FUNCTION pass()")).await;
        }
        act_as(&mut s, Some("ra"));
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, '2026-05-01')")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET id = 2 WHERE id = 1 AND at = '2026-05-01'")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT id FROM {t}")).await, ["2"]);
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 2 AND at = '2026-05-01'")).await;
        assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM {t}")).await, 0);
        let e = refused(&db, &mut s, &format!("INSERT INTO {t}_26 VALUES (3, 1, '2026-05-01')")).await;
        assert!(e.contains("permission denied for table"), "the partition by its own name: {e}");
        act_as(&mut s, None);
    }
    ok(&db, &mut s, "DROP TRIGGER g ON trg_26").await;
    ok(&db, &mut s, "CREATE TRIGGER g BEFORE INSERT ON trg_26 FOR EACH ROW EXECUTE FUNCTION peek()").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "INSERT INTO trg VALUES (1, 1, '2026-05-01')").await;
    assert!(e.contains("permission denied for table secret"), "{e}");
    // Nor does the parent's privilege cover what the statement itself reads.
    let e = refused(&db, &mut s, "UPDATE trg SET org = (SELECT id FROM secret) WHERE id = 1 AND at = '2026-05-01'").await;
    assert!(e.contains("permission denied for table secret"), "{e}");
}

/// A `DROP` of several functions, types or domains asks for each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_of_several_objects_asks_for_each() {
    let (db, mut s) = guarded().await;
    let make = |who: &str| {
        [
            format!("CREATE FUNCTION f_{who}() RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            format!("CREATE TYPE t_{who} AS ENUM ('a')"),
            format!("CREATE DOMAIN d_{who} AS int"),
        ]
    };
    for (role, names) in [("ra", ["a", "a2"]), ("rb", ["b", "b2"])] {
        act_as(&mut s, None);
        ok(&db, &mut s, &format!("GRANT CREATE ON SCHEMA public TO {role}")).await;
        act_as(&mut s, Some(role));
        for sql in names.iter().flat_map(|n| make(n)) {
            ok(&db, &mut s, &sql).await;
        }
    }
    act_as(&mut s, Some("ra"));
    for (kind, p, args) in [("FUNCTION", "f", "()"), ("TYPE", "t", ""), ("DOMAIN", "d", "")] {
        for sql in [
            format!("DROP {kind} {p}_a{args}, {p}_b{args}"),
            format!("DROP {kind} {p}_a{args},{p}_b{args}"),
            format!("DROP {kind} IF EXISTS {p}_a{args}, /* x */ {p}_b{args} CASCADE"),
            format!("DROP {kind} {p}_b{args}"),
        ] {
            let e = refused(&db, &mut s, &sql).await;
            assert!(e.contains("42501"), "{sql}: {e}");
        }
        ok(&db, &mut s, &format!("DROP {kind} {p}_a{args}, {p}_a2{args}")).await;
    }
    act_as(&mut s, Some("rb"));
    for sql in ["DROP FUNCTION f_b(), f_b2()", "DROP TYPE t_b, t_b2", "DROP DOMAIN d_b, d_b2"] {
        ok(&db, &mut s, sql).await;
    }
}

/// A function without `SECURITY DEFINER` reads as the role that writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_defaults_function_reads_under_the_policies_of_who_writes() {
    super::view_write_tests::check(
        &[
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE TABLE s (id INT PRIMARY KEY, who TEXT, v INT)",
            "INSERT INTO s VALUES (1, 'wr', 10), (2, 'ot', 20), (3, 'wr', 30)",
            "ALTER TABLE s ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY own_rows ON s USING (who = current_user)",
            "CREATE FUNCTION seen() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM s'",
            "CREATE FUNCTION top(k int) RETURNS int LANGUAGE sql AS 'SELECT max(v) FROM s WHERE v > k'",
            "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT DEFAULT seen(), m INT DEFAULT top(5) + 1)",
            "CREATE TABLE x (id INT PRIMARY KEY, team TEXT, v INT)",
            "CREATE TABLE mem (who TEXT, team TEXT)",
            "INSERT INTO mem VALUES ('wr', 'a'), ('ot', 'b')",
            "INSERT INTO x VALUES (1, 'a', 0), (2, 'b', 5), (3, 'a', 7)",
            "ALTER TABLE x ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY teams ON x USING (team IN (SELECT team FROM mem WHERE mem.who = current_user))",
            "CREATE FUNCTION sum_x() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT sum(v) FROM x'",
            "CREATE TABLE tx (id INT PRIMARY KEY, n BIGINT DEFAULT sum_x())",
            "GRANT ALL ON s, t, x, tx, mem TO wr, ot",
        ],
        &[
            ("wr", "INSERT INTO t (id) VALUES (1) RETURNING n, m", "2|31; INSERT 0 1"),
            ("ot", "INSERT INTO t (id) VALUES (2) RETURNING n, m", "1|21; INSERT 0 1"),
            ("", "INSERT INTO t (id) VALUES (3) RETURNING n, m", "3|31; INSERT 0 1"),
            ("ot", "INSERT INTO t VALUES (4, DEFAULT, 1), (5, 9, DEFAULT) RETURNING n, m", "1|1; 9|21; INSERT 0 2"),
            ("wr", "UPDATE t SET m = DEFAULT WHERE id = 5 RETURNING m", "31; UPDATE 1"),
            ("wr", "INSERT INTO t (id) SELECT 6 RETURNING n, m", "2|31; INSERT 0 1"),
            ("ot", "INSERT INTO t (id) VALUES (6) ON CONFLICT (id) DO UPDATE SET n = excluded.n RETURNING n, m", "1|31; INSERT 0 1"),
            ("wr", "INSERT INTO tx (id) VALUES (1) RETURNING n", "7; INSERT 0 1"),
            ("ot", "INSERT INTO tx (id) VALUES (2) RETURNING n", "5; INSERT 0 1"),
            ("", "SELECT id, n, m FROM t ORDER BY id", "1|2|31; 2|1|21; 3|3|31; 4|1|1; 5|9|31; 6|1|31; SELECT 6"),
        ],
    )
    .await;
}


/// A default is worked out with the settings of the session that writes,
/// which a policy of what it reads may ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_under_a_policy_of_a_setting_asks_the_session() {
    let made = [
        "CREATE ROLE wr LOGIN PASSWORD 'pw'",
        "CREATE TABLE s (id INT PRIMARY KEY, who TEXT)",
        "INSERT INTO s VALUES (1, 'wr'), (2, 'ot')",
        "ALTER TABLE s ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own_rows ON s USING (who = current_setting('app.who', true))",
        "CREATE FUNCTION seen() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM s'",
        "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT DEFAULT seen())",
        "GRANT ALL ON s, t TO wr",
    ];
    let cases = [
        ("wr", "INSERT INTO t (id) VALUES (1) RETURNING n", "0; INSERT 0 1"),
        ("wr", "SET app.who = 'ot'", "SET"),
        ("wr", "INSERT INTO t (id) VALUES (3) RETURNING n", "1; INSERT 0 1"),
        ("wr", "INSERT INTO t (id) SELECT 4 RETURNING n", "1; INSERT 0 1"),
        ("wr", "UPDATE t SET n = DEFAULT WHERE id = 1 RETURNING n", "1; UPDATE 1"),
        ("", "INSERT INTO t (id) VALUES (2) RETURNING n", "2; INSERT 0 1"),
        ("", "SELECT id, n FROM t ORDER BY id", "1|1; 2|2; 3|1; 4|1; SELECT 4"),
    ];
    super::view_write_tests::check(&made, &cases).await;
}

/// What `docs`' policy reads through `teams` is the session's own to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_held_for_a_views_owner_reads_an_invokers_view_as_the_reader() {
    super::view_write_tests::check(
        &[
            "CREATE ROLE own LOGIN PASSWORD 'pw'",
            "CREATE ROLE ot LOGIN PASSWORD 'pw'",
            "CREATE ROLE wr LOGIN PASSWORD 'pw'",
            "CREATE TABLE mem (who TEXT, team TEXT)",
            "INSERT INTO mem VALUES ('own', 'a'), ('ot', 'b'), ('wr', 'c'), ('wr', 'a')",
            "ALTER TABLE mem ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY mine ON mem USING (who = current_user)",
            "CREATE VIEW teams WITH (security_invoker = true) AS SELECT team FROM mem",
            "CREATE TABLE docs (id INT PRIMARY KEY, team TEXT, v INT)",
            "INSERT INTO docs VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 0)",
            "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY of_team ON docs USING (team IN (SELECT team FROM teams))",
            "GRANT CREATE ON SCHEMA public TO own",
            "GRANT SELECT ON mem, teams TO own, ot, wr",
            "GRANT ALL ON docs TO own, wr",
        ],
        &[
            ("own", "CREATE VIEW dv AS SELECT id, team, v FROM docs", "CREATE VIEW"),
            ("own", "GRANT ALL ON dv TO ot, wr", "GRANT"),
            ("own", "SELECT id FROM dv ORDER BY id", "1; SELECT 1"),
            ("ot", "SELECT id FROM dv ORDER BY id", "2; SELECT 1"),
            ("wr", "SELECT id FROM dv ORDER BY id", "1; 3; SELECT 2"),
            ("", "SELECT id FROM dv ORDER BY id", "1; 2; 3; SELECT 3"),
            ("wr", "SELECT id FROM docs ORDER BY id", "1; 3; SELECT 2"),
            ("ot", "SELECT id FROM docs", "42501 permission denied for table docs"),
            ("ot", "SELECT id, 10 / v FROM dv ORDER BY id", "2|0; SELECT 1"),
            ("ot", "UPDATE dv SET v = v + 1 RETURNING id", "2; UPDATE 1"),
            ("wr", "UPDATE dv SET team = 'b' WHERE id = 3", "42501 new row violates row-level security policy for table \"docs\""),
            ("wr", "DELETE FROM dv WHERE id = 3 RETURNING id", "3; DELETE 1"),
            ("ot", "INSERT INTO dv VALUES (7, 'b', 1) RETURNING id", "7; INSERT 0 1"),
            ("ot", "INSERT INTO dv VALUES (8, 'a', 1)", "42501 new row violates row-level security policy for table \"docs\""),
            ("", "REVOKE SELECT ON mem FROM ot", "REVOKE"),
            ("ot", "SELECT id FROM dv", "42501 permission denied for table mem"),
            ("wr", "SELECT id FROM dv ORDER BY id", "1; SELECT 1"),
            ("", "GRANT SELECT ON mem TO ot", "GRANT"),
            ("", "REVOKE SELECT ON teams FROM ot", "REVOKE"),
            ("ot", "SELECT id FROM dv ORDER BY id", "2; 7; SELECT 2"),
            ("", "REVOKE SELECT ON mem FROM own", "REVOKE"),
            ("ot", "SELECT id FROM dv ORDER BY id", "2; 7; SELECT 2"),
            ("own", "SELECT id FROM dv", "42501 permission denied for table mem"),
            ("", "REVOKE SELECT ON teams FROM own", "REVOKE"),
            ("ot", "SELECT id FROM dv ORDER BY id", "42501 permission denied for view teams"),
        ],
    )
    .await;
}


/// Row security turned on for a table while a role's COPY into it is still
/// being sent waits for the COPY, as in PostgreSQL; for another table it does
/// not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_is_held_to_policies_that_come_while_it_is_sent() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (db, mut admin) = guarded().await;
    let mut kinds = vec![""];
    if cfg!(feature = "columnar") {
        kinds.extend([" USING columnar", " USING column_only"]);
    }
    let mut n = 0;
    for kind in kinds {
        for (rows, meanwhile, waits) in [
            (1, "ALTER TABLE {t} ENABLE ROW LEVEL SECURITY", true),
            (3000, "ALTER TABLE {t} ENABLE ROW LEVEL SECURITY", true),
            (3000, "ALTER TABLE secret ENABLE ROW LEVEL SECURITY", false),
        ] {
            n += 1;
            let t = format!("loaded_{n}");
            ok(&db, &mut admin, &format!("CREATE TABLE {t} (id INT, v INT){kind}")).await;
            ok(&db, &mut admin, &format!("GRANT SELECT, INSERT ON {t} TO ra")).await;
            let mut s = session(&db);
            act_as(&mut s, Some("ra"));
            let Session { state, server, client } = &mut s;
            let sql = format!("COPY {t} FROM STDIN");
            let run = Box::pin(execute_recorded(&db, state, server, &sql, &[], false, None));
            let talk = async {
                let part = |from: usize| (from..from + rows).map(|i| format!("{i}\t1\n")).collect::<String>().into_bytes();
                // CopyInResponse: the COPY has begun.
                assert_eq!(client.read_u8().await.unwrap(), b'G');
                let len = client.read_i32().await.unwrap() as usize;
                client.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
                for from in [0, rows] {
                    let data = part(from);
                    client.write_u8(b'd').await.unwrap();
                    client.write_i32(data.len() as i32 + 4).await.unwrap();
                    client.write_all(&data).await.unwrap();
                    if from == 0 {
                        ok(&db, &mut admin, "SET lock_timeout = '200ms'").await;
                        let ran = send(&db, &mut admin, &meanwhile.replace("{t}", &t)).await;
                        assert_eq!(ran.as_ref().is_err_and(|e| e.contains("55P03")), waits, "{kind}: {rows} rows, {meanwhile}: {ran:?}");
                        ok(&db, &mut admin, "RESET lock_timeout").await;
                    }
                }
                client.write_u8(b'c').await.unwrap();
                client.write_i32(4).await.unwrap();
                loop {
                    let kind = client.read_u8().await.unwrap();
                    let len = client.read_i32().await.unwrap() as usize;
                    let mut body = vec![0u8; len - 4];
                    client.read_exact(&mut body).await.unwrap();
                    match kind {
                        b'C' => return Ok(()),
                        b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
                        _ => {}
                    }
                }
            };
            let (ran, said) = tokio::join!(run, talk);
            ran.unwrap();
            let there = column(&db, &mut admin, &format!("SELECT count(*) FROM {t}")).await;
            assert_eq!((said, there), (Ok(()), vec![(2 * rows).to_string()]), "{kind}: {rows} rows, {meanwhile}");
            ok(&db, &mut admin, &meanwhile.replace("{t}", &t)).await;
        }
    }
}

const CALLED: [&str; 7] = [
    "CREATE ROLE ow LOGIN PASSWORD 'pw'",
    "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
    "INSERT INTO sec VALUES (1, 77)",
    "CREATE FUNCTION peek(int) RETURNS int LANGUAGE sql STABLE AS 'SELECT max(v) FROM sec WHERE $1 IS NOT NULL'",
    "CREATE FUNCTION fine(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT $1 > 0'",
    "REVOKE EXECUTE ON FUNCTION fine(int) FROM PUBLIC",
    "GRANT CREATE ON SCHEMA public TO ow",
];

/// An `ALTER TABLE` that is run in parts is held to what one of a single
/// action is: PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alter_that_numbers_a_column_asks_for_its_other_actions() {
    let (execute, read) = ("42501 permission denied for function fine", "42501 permission denied for table sec");
    let depends = "2BP01 cannot drop column x of table mine because other objects depend on it";
    super::view_write_tests::check(
        &CALLED,
        &[
            ("ow", "CREATE TABLE mine (id INT PRIMARY KEY, c INT, x INT)", "CREATE TABLE"),
            ("ow", "INSERT INTO mine VALUES (1, 5, 6)", "INSERT 0 1"),
            ("ow", "CREATE VIEW mv AS SELECT id, x FROM mine", "CREATE VIEW"),
            ("ow", "ALTER TABLE mine ALTER COLUMN c TYPE bigint USING peek(c)", read),
            ("ow", "ALTER TABLE mine ADD COLUMN s serial, ALTER COLUMN c TYPE bigint USING peek(c)", read),
            ("ow", "ALTER TABLE mine ADD COLUMN s serial, ADD COLUMN k int CHECK (fine(k))", execute),
            ("ow", "ALTER TABLE mine ADD COLUMN s serial CHECK (fine(s))", execute),
            ("ow", "ALTER TABLE mine ADD COLUMN s int GENERATED ALWAYS AS IDENTITY CHECK (fine(s))", execute),
            ("ow", "ALTER TABLE mine ADD COLUMN s serial, DROP COLUMN x", depends),
            ("ow", "SELECT * FROM mine", "1|5|6; SELECT 1"),
            ("ow", "SELECT * FROM mv", "1|6; SELECT 1"),
            ("ow", "ALTER TABLE mine DROP COLUMN x CASCADE, ADD COLUMN k int CHECK (fine(k))", execute),
            ("ow", "SELECT * FROM mv", "1|6; SELECT 1"),
            // With the view, which goes first, also in a block.
            ("ow", "ALTER TABLE mine DROP COLUMN x CASCADE, ALTER COLUMN c TYPE bigint USING peek(1)", read),
            ("ow", "BEGIN", "BEGIN"),
            ("ow", "ALTER TABLE mine DROP COLUMN x CASCADE, ALTER COLUMN c TYPE bigint USING peek(1)", read),
            ("ow", "ROLLBACK", "ROLLBACK"),
            ("ow", "BEGIN", "BEGIN"),
            ("ow", "ALTER TABLE mine DROP COLUMN x CASCADE, ADD COLUMN s serial, ALTER COLUMN c TYPE bigint USING peek(1)", read),
            ("ow", "ROLLBACK", "ROLLBACK"),
            ("ow", "SELECT * FROM mine", "1|5|6; SELECT 1"),
            ("ow", "SELECT * FROM mv", "1|6; SELECT 1"),
            ("", "GRANT EXECUTE ON FUNCTION fine(int) TO ow", "GRANT"),
            ("ow", "ALTER TABLE mine ADD COLUMN s serial CHECK (fine(s)), DROP COLUMN x CASCADE", "ALTER TABLE"),
            ("ow", "SELECT * FROM mine", "1|5|1; SELECT 1"),
            ("ow", "SELECT count(*) FROM information_schema.views WHERE table_name = 'mv'", "0; SELECT 1"),
        ],
    )
    .await;
}

/// So is one of a partitioned table, which is carried to its partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alter_of_a_partitioned_table_asks_for_the_functions_it_calls() {
    let refused = "42501 permission denied for function fine";
    super::view_write_tests::check(
        &CALLED,
        &[
            ("ow", "CREATE TABLE pp (id INT, k INT) PARTITION BY LIST (k)", "CREATE TABLE"),
            ("ow", "CREATE TABLE pp1 PARTITION OF pp FOR VALUES IN (1)", "CREATE TABLE"),
            ("ow", "INSERT INTO pp VALUES (1, 1)", "INSERT 0 1"),
            ("ow", "ALTER TABLE pp ADD COLUMN x int CHECK (fine(x))", refused),
            ("ow", "ALTER TABLE pp ADD COLUMN z boolean GENERATED ALWAYS AS (fine(id)) STORED", refused),
            ("ow", "ALTER TABLE pp ADD CONSTRAINT cc CHECK (fine(id))", refused),
            ("ow", "SELECT * FROM pp", "1|1; SELECT 1"),
            ("", "GRANT EXECUTE ON FUNCTION fine(int) TO ow", "GRANT"),
            ("ow", "ALTER TABLE pp ADD CONSTRAINT cc CHECK (fine(id))", "ALTER TABLE"),
            ("ow", "ALTER TABLE pp ADD COLUMN y int", "ALTER TABLE"),
        ],
    )
    .await;
}

/// The rows there are get their values and numbers whoever may see them, and
/// a view over the column reads the new ones: PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_computed_anew_or_numbered_is_so_in_rows_a_policy_hides() {
    super::view_write_tests::check(
        &[
            "CREATE ROLE ow LOGIN PASSWORD 'pw'",
            "CREATE TABLE rl (id INT PRIMARY KEY, own TEXT, g INT GENERATED ALWAYS AS (id + 1) STORED)",
            "INSERT INTO rl VALUES (1, 'ow'), (2, 'zz')",
            "ALTER TABLE rl OWNER TO ow",
            "ALTER TABLE rl ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE rl FORCE ROW LEVEL SECURITY",
            "CREATE POLICY pp ON rl USING (own = current_user AND g > 0)",
            "CREATE VIEW rlv AS SELECT id, g FROM rl",
        ],
        &[
            ("ow", "SELECT * FROM rl", "1|ow|2; SELECT 1"),
            ("ow", "ALTER TABLE rl ALTER COLUMN g SET EXPRESSION AS (id + 10)", "ALTER TABLE"),
            ("ow", "ALTER TABLE rl ADD COLUMN n serial", "ALTER TABLE"),
            ("ow", "SELECT * FROM rl", "1|ow|11|1; SELECT 1"),
            ("", "SELECT * FROM rl ORDER BY id", "1|ow|11|1; 2|zz|12|2; SELECT 2"),
            ("", "SELECT * FROM rlv ORDER BY id", "1|11; 2|12; SELECT 2"),
        ],
    )
    .await;
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alter_of_a_settling_table_asks_for_what_it_calls_and_reads() {
    super::view_write_tests::check(
        &CALLED,
        &[
            ("ow", "CREATE SETTLING TABLE st (id INT PRIMARY KEY, c INT, done BOOLEAN) SETTLE WHEN (done)", "CREATE TABLE"),
            ("ow", "INSERT INTO st VALUES (1, 5, false)", "INSERT 0 1"),
            ("ow", "ALTER TABLE st ALTER COLUMN c TYPE bigint USING peek(c)", "42501 permission denied for table sec"),
            ("ow", "ALTER TABLE st ADD COLUMN k boolean DEFAULT fine(1)", "42501 permission denied for function fine"),
            ("ow", "SELECT * FROM st", "1|5|f; SELECT 1"),
        ],
    )
    .await;
}

/// A query with a locking clause that is run ahead of the statement around it,
/// or over a view, asks for what it locks, calls and reads: PostgreSQL 18's
/// answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_that_locks_rows_ahead_of_its_statement_asks_for_its_rights() {
    let made = CALLED.iter().copied().chain([
        "CREATE TABLE pt (id INT, k INT, own TEXT, PRIMARY KEY (id, k)) PARTITION BY LIST (k)",
        "CREATE TABLE pt1 PARTITION OF pt FOR VALUES IN (1)",
        "CREATE TABLE pt2 PARTITION OF pt FOR VALUES IN (2)",
        "INSERT INTO pt VALUES (1, 1, 'ow'), (2, 2, 'zz'), (3, 2, 'ow')",
        "CREATE TABLE jobs (id INT PRIMARY KEY, done BOOLEAN)",
        "INSERT INTO jobs VALUES (1, false), (2, false), (3, false)",
        "CREATE TABLE ls (id INT)",
        "INSERT INTO ls VALUES (1), (3)",
        "CREATE VIEW ptv AS SELECT id, k FROM pt",
        "CREATE VIEW ptf AS SELECT id, k FROM pt WHERE fine(id)",
        "GRANT SELECT ON pt, ptv, ptf, ls TO ow",
        "GRANT SELECT, UPDATE ON jobs TO ow",
    ]);
    let execute = "42501 permission denied for function fine";
    super::view_write_tests::check(
        &made.collect::<Vec<_>>(),
        &[
            ("ow", "UPDATE jobs SET done = true WHERE id IN (SELECT id FROM pt FOR UPDATE)", "42501 permission denied for table pt"),
            ("ow", "WITH q AS (SELECT id FROM ptv FOR UPDATE) SELECT count(*) FROM q", "42501 permission denied for view ptv"),
            ("", "GRANT UPDATE ON pt, ptv, ptf TO ow", "GRANT"),
            ("ow", "UPDATE jobs SET done = true WHERE id IN (SELECT id FROM pt WHERE fine(id) FOR UPDATE)", execute),
            ("ow", "WITH q AS (SELECT id FROM ptf FOR UPDATE) SELECT count(*) FROM q", execute),
            ("ow", "SELECT id FROM ptf ORDER BY id FOR UPDATE", execute),
            (
                "ow",
                "WITH q AS (SELECT id FROM pt WHERE id < (SELECT max(v) FROM sec) FOR UPDATE) SELECT count(*) FROM q",
                "42501 permission denied for table sec",
            ),
            ("ow", "SELECT s.id FROM (SELECT id FROM pt WHERE id IN (SELECT id FROM ls)) s ORDER BY s.id FOR UPDATE", "1; 3; SELECT 2"),
            ("ow", "SELECT s.id FROM (SELECT pt.id FROM pt JOIN ls ON ls.id = pt.id) s FOR UPDATE", "42501 permission denied for table ls"),
            // The clause outside the parentheses of what it locks.
            ("ow", "WITH q AS ((SELECT id FROM ls) FOR UPDATE) SELECT count(*) FROM q", "42501 permission denied for table ls"),
            ("", "ALTER TABLE pt ENABLE ROW LEVEL SECURITY", "ALTER TABLE"),
            ("", "CREATE POLICY p ON pt USING (own = current_user)", "CREATE POLICY"),
            ("ow", "UPDATE jobs SET done = true WHERE id IN (SELECT id FROM pt FOR UPDATE)", "UPDATE 2"),
            ("", "SELECT id FROM jobs WHERE done ORDER BY id", "1; 3; SELECT 2"),
            ("ow", "WITH q AS (SELECT id FROM ptv FOR UPDATE) SELECT count(*) FROM q", "3; SELECT 1"),
        ],
    )
    .await;
}

/// The first row a function gives is the first its reader may see:
/// PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_one_row_gives_the_first_its_reader_sees() {
    super::view_write_tests::check(
        &[
            "CREATE ROLE ow LOGIN PASSWORD 'pw'",
            "CREATE TABLE d (id INT PRIMARY KEY, own TEXT, c CHAR(4), v INT)",
            "INSERT INTO d VALUES (1, 'zz', 'a', 10), (2, 'ow', 'b', 20), (3, 'zz', 'c', 30), (4, 'ow', 'd', 40)",
            "ALTER TABLE d ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY pd ON d USING (own = current_user)",
            "CREATE FUNCTION f_row() RETURNS d LANGUAGE sql STABLE AS 'SELECT * FROM d ORDER BY id'",
            "CREATE FUNCTION f_val() RETURNS int LANGUAGE sql STABLE AS 'SELECT v FROM d ORDER BY id'",
            "CREATE FUNCTION f_none() RETURNS int LANGUAGE sql STABLE AS 'SELECT v FROM d WHERE id = 1'",
            "CREATE FUNCTION f_nrow() RETURNS d LANGUAGE sql STABLE AS 'SELECT * FROM d WHERE id = 3'",
            "CREATE FUNCTION f_def() RETURNS int LANGUAGE sql STABLE SECURITY DEFINER AS 'SELECT v FROM d ORDER BY id'",
            "CREATE VIEW dv AS SELECT id, coalesce(c, 'zz') AS c FROM d",
            "CREATE VIEW di WITH (security_invoker = true) AS SELECT id, coalesce(c, 'zz') AS c FROM d",
            "GRANT SELECT ON d, dv, di TO ow",
        ],
        &[
            ("ow", "SELECT id, v FROM f_row()", "2|20; SELECT 1"),
            ("ow", "SELECT * FROM f_val()", "20; SELECT 1"),
            ("ow", "SELECT f_val(), f_none()", "20|NULL; SELECT 1"),
            ("ow", "SELECT * FROM f_none()", "NULL; SELECT 1"),
            ("ow", "SELECT id, v FROM f_nrow()", "NULL|NULL; SELECT 1"),
            ("ow", "SELECT (f_row()).v, (f_nrow()).v", "20|NULL; SELECT 1"),
            ("ow", "SELECT * FROM f_def()", "10; SELECT 1"),
            // The values with their blanks, of the rows it may see.
            ("ow", "SELECT DISTINCT coalesce(c, 'zz') AS c FROM d ORDER BY c", "b   ; d   ; SELECT 2"),
            ("ow", "SELECT c FROM di ORDER BY id", "b   ; d   ; SELECT 2"),
            ("ow", "SELECT count(*) FROM dv", "4; SELECT 1"),
        ],
    )
    .await;
}

/// A foreign key needs `REFERENCES` on what it names: PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_key_asks_for_references() {
    let refused = "42501 permission denied for table sec";
    super::view_write_tests::check(
        &CALLED,
        &[
            ("ow", "CREATE TABLE fk (a INT REFERENCES sec (id))", refused),
            ("ow", "CREATE TABLE fk (a INT REFERENCES sec)", refused),
            ("ow", "CREATE TABLE fk (a INT, FOREIGN KEY (a) REFERENCES public.sec (id))", refused),
            // A table of its own, and the one that is made.
            ("ow", "CREATE TABLE fk (a INT PRIMARY KEY, up INT REFERENCES fk)", "CREATE TABLE"),
            ("ow", "CREATE TABLE f2 (a INT REFERENCES fk (a))", "CREATE TABLE"),
            ("ow", "ALTER TABLE f2 ADD CONSTRAINT c FOREIGN KEY (a) REFERENCES sec (id)", refused),
            ("ow", "ALTER TABLE f2 ADD COLUMN b INT REFERENCES sec", refused),
            ("", "GRANT REFERENCES (id) ON sec TO ow", "GRANT"),
            ("ow", "ALTER TABLE f2 ADD CONSTRAINT c FOREIGN KEY (a) REFERENCES sec (id)", "ALTER TABLE"),
            ("ow", "CREATE TABLE f3 (a INT REFERENCES sec)", "CREATE TABLE"),
            ("", "ALTER TABLE sec ADD CONSTRAINT sec_v UNIQUE (v)", "ALTER TABLE"),
            ("ow", "CREATE TABLE f4 (a INT REFERENCES sec (v))", refused),
            ("", "GRANT REFERENCES ON sec TO ow", "GRANT"),
            ("ow", "CREATE TABLE f4 (a INT REFERENCES sec (v))", "CREATE TABLE"),
        ],
    )
    .await;
}

/// A row that an `UPDATE` moves to another partition is held to the `UPDATE`'s
/// policies, the view's check option and the constraints as a `BEFORE INSERT`
/// trigger of that partition leaves it: PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_row_is_asked_again_after_the_triggers_where_it_goes() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE TABLE p (id INT, k INT, v INT, CONSTRAINT vpos CHECK (v < 100)) PARTITION BY LIST (k)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES IN (1)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES IN (2)",
        "INSERT INTO p VALUES (1, 1, 1), (2, 1, 2)",
        "CREATE VIEW w AS SELECT * FROM p WHERE v < 20 WITH CHECK OPTION",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON p TO ra",
        "ALTER TABLE p ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY look ON p FOR SELECT USING (true)",
        "CREATE POLICY change ON p FOR UPDATE USING (true) WITH CHECK (p.v < 20)",
        "CREATE POLICY make ON p FOR INSERT WITH CHECK (false)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (n, (makes, role, sql, code)) in [
        (50, Some("ra"), "UPDATE p SET k = 2 WHERE id = 1", Some("42501")),
        (50, None, "UPDATE w SET k = 2 WHERE id = 1", Some("44000")),
        (200, None, "UPDATE p SET k = 2 WHERE id = 1", Some("23514")),
        (10, Some("ra"), "UPDATE p SET k = 2 WHERE id = 1", None),
        (11, None, "UPDATE w SET k = 2 WHERE id = 2", None),
    ]
    .into_iter()
    .enumerate()
    {
        act_as(&mut s, None);
        ok(&db, &mut s, "DROP TRIGGER IF EXISTS b ON p2").await;
        ok(&db, &mut s, &format!("CREATE FUNCTION f{n}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := {makes}; RETURN NEW; END $$")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER b BEFORE INSERT ON p2 FOR EACH ROW EXECUTE FUNCTION f{n}()")).await;
        act_as(&mut s, role);
        match code {
            Some(code) => {
                let e = refused(&db, &mut s, sql).await;
                assert!(e.contains(code), "{sql} with {makes}: {e}");
            }
            None => drop(ok(&db, &mut s, sql).await),
        }
    }
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT v FROM p2 ORDER BY id").await, ["10", "11"]);
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM p1").await, ["0"]);
}

/// A row that an `UPDATE` moves past a trigger that changes it is returned as
/// the trigger left it: PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_a_trigger_changes_as_it_moves_is_returned_so() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id INT, k INT, v INT) PARTITION BY LIST (k)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES IN (1)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES IN (2)",
        "CREATE TABLE p3 PARTITION OF p FOR VALUES IN (3)",
        "INSERT INTO p VALUES (1, 1, 1), (2, 1, 2)",
        "CREATE VIEW w AS SELECT * FROM p",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := 50; RETURN NEW; END $$",
        "CREATE TRIGGER b BEFORE INSERT ON p2 FOR EACH ROW EXECUTE FUNCTION f()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, returned) in [
        ("UPDATE p SET k = 2 WHERE id = 1 RETURNING v", vec!["50"]),
        ("UPDATE p SET k = id RETURNING v", vec!["1", "50"]),
        ("UPDATE w SET k = 2 WHERE id = 1 RETURNING v", vec!["50"]),
        // (Its value is worked out by a function that is run first.)
        ("UPDATE p SET k = abs(-2) WHERE id = 1 RETURNING v", vec!["50"]),
        ("MERGE INTO p USING (SELECT 1 AS i) s ON p.id = s.i WHEN MATCHED THEN UPDATE SET k = 2 RETURNING p.v", vec!["50"]),
    ] {
        let mut got = column(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got, returned, "{sql}");
        assert_eq!(column(&db, &mut s, "SELECT count(*) FROM p").await, ["2"], "{sql}");
        ok(&db, &mut s, "DELETE FROM p").await;
        ok(&db, &mut s, "INSERT INTO p VALUES (1, 1, 1), (2, 1, 2)").await;
    }
    // It stays, it goes where no trigger is, or nothing of it is returned.
    assert_eq!(column(&db, &mut s, "UPDATE p SET k = 1, v = 7 WHERE id = 1 RETURNING v").await, ["7"]);
    assert_eq!(column(&db, &mut s, "UPDATE p SET k = 3 WHERE id = 1 RETURNING v").await, ["7"]);
    ok(&db, &mut s, "UPDATE p SET k = 2 WHERE id = 2").await;
    assert_eq!(column(&db, &mut s, "SELECT v FROM p2").await, ["50"]);
    // (A MERGE is made of an UPDATE that returns its rows to the engine.)
    for target in ["p", "w"] {
        ok(&db, &mut s, "INSERT INTO p VALUES (4, 1, 4)").await;
        let merge = format!("MERGE INTO {target} USING (SELECT 4 AS i) s ON {target}.id = s.i WHEN MATCHED THEN UPDATE SET k = 2");
        ok(&db, &mut s, &merge).await;
        assert_eq!(column(&db, &mut s, "DELETE FROM p2 WHERE id = 4 RETURNING v").await, ["50"], "{target}");
    }
}

/// How a statement came to run as its role: the login's own only for what the
/// client sent as who it logged in as, a `DO` block's body with it; not after
/// `SET ROLE`, nor in a routine's body, whose text is its author's.
#[tokio::test]
async fn a_statement_knows_whether_the_login_itself_sent_it() {
    use crate::core::policy_hooks::Standing;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ROLE ra LOGIN PASSWORD 'pw'").await;
    assert_eq!(s.state.standing(), Standing::Login);

    ok(&db, &mut s, "SET ROLE ra").await;
    assert_eq!(s.state.standing(), Standing::Acting);
    ok(&db, &mut s, "RESET ROLE").await;
    assert_eq!(s.state.standing(), Standing::Login);
    // As itself is no other role. (The first CREATE ROLE kept its name.)
    ok(&db, &mut s, "SET ROLE rasterized").await;
    assert_eq!(s.state.standing(), Standing::Login);
    ok(&db, &mut s, "RESET ROLE").await;

    let around = policy_paths::enter_body(&mut s.state, None);
    assert_eq!(s.state.standing(), Standing::Acting);
    // A `DO` in that body is a stored text too, and gives back what was.
    trigger_exec::run_do(&db, &mut s.state, "BEGIN PERFORM 1; END").await.unwrap().unwrap();
    assert_eq!(s.state.standing(), Standing::Acting);
    policy_paths::leave_body(&mut s.state, around);
    assert_eq!(s.state.standing(), Standing::Login);

    // With no tenancy policy a superuser runs a routine as its caller.
    assert!(!policy_paths::runs_as_owner(&s.state, &db));
}

/// A routine's body is a client's text in a session of the engine's own too:
/// it reaches no catalogue, and in a background job's it runs as its owner,
/// also where the session bears that owner's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_has_nothing_of_the_engines_session() {
    let (db, mut s) = guarded().await;
    ok(&db, &mut s, "CREATE TABLE done (n INT)").await;
    ok(&db, &mut s, "CREATE FUNCTION bosses() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO done VALUES (1); RETURN 1; END $$").await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "CREATE FUNCTION reach() RETURNS int LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'DELETE FROM __rdb' || '_acl WHERE false'; RETURN 1; END $$",
        "CREATE FUNCTION up() RETURNS int LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'ALTER ROLE ra SUPERUSER'; RETURN 1; END $$",
        "CREATE FUNCTION up_owned() RETURNS int LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN EXECUTE 'ALTER ROLE ra SUPERUSER'; RETURN 1; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    s.state.system_catalog = true;
    let e = refused(&db, &mut s, "SELECT reach()").await;
    assert!(e.contains("is a system catalog"), "{e}");
    assert!(s.state.system_catalog, "and the session is itself again");
    s.state.engines_job = true;
    for name in ["rdb_analytics", "ra"] {
        s.state.principal = Principal { name: name.to_string(), superuser: true, authenticated: true };
        for sql in ["SELECT reach()", "SELECT up()", "SELECT up_owned()"] {
            let e = refused(&db, &mut s, sql).await;
            assert!(e.contains("42501"), "{name}: {sql}: {e}");
            assert!(!crate::auth::lookup_role(&db, "ra").await.unwrap().is_superuser, "{name}: {sql}");
            assert!(s.state.system_catalog && s.state.principal.superuser && s.state.principal.name == name, "{name}: {sql}");
        }
        // A superuser's function is run as it was.
        ok(&db, &mut s, "SELECT bosses()").await;
    }
    s.state.system_catalog = false;
    s.state.engines_job = false;
    act_as(&mut s, None);
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM done").await, ["2"]);
}

/// Tables of the superuser's and of `ra`, in a database with no row security:
/// `hits`, which `ra` may read, and `secret`, which it may not.
#[cfg(feature = "columnar")]
async fn unguarded() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "GRANT CREATE ON SCHEMA public TO ra",
        "CREATE TABLE secret (n BIGINT)",
        "INSERT INTO secret VALUES (700)",
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, n BIGINT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 1)",
        "GRANT SELECT ON hits TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    (db, s)
}

/// A continuous materialized view is brought up to date with its owner's
/// rights, whoever asks for it: a function it calls may have been given
/// another body since the view was made.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuous_view_is_refreshed_with_its_owners_rights() {
    let (db, mut s) = unguarded().await;
    let view = |name: &str, call: &str| {
        format!(
            "CREATE MATERIALIZED VIEW {name} WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, max(n * {call}) AS c FROM hits GROUP BY 1"
        )
    };
    let weight = |body: &str| format!("CREATE OR REPLACE FUNCTION weight() RETURNS bigint LANGUAGE sql AS '{body}'");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, &weight("SELECT 1")).await;
    ok(&db, &mut s, &view("mine", "weight()")).await;
    ok(&db, &mut s, &view("plain", "1")).await;
    ok(&db, &mut s, "CREATE VIEW weights AS SELECT weight() AS w").await;
    act_as(&mut s, None);
    ok(&db, &mut s, &view("bosses", "weight()")).await;
    ok(&db, &mut s, "INSERT INTO hits VALUES ('2026-01-05 11:00:00+00', 2)").await;
    act_as(&mut s, Some("ra"));
    for name in ["mine", "plain"] {
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {name}")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT c FROM {name}")).await, ["2"], "{name}");
    }

    ok(&db, &mut s, &weight("SELECT max(n) FROM secret")).await;
    for who in [Some("ra"), None] {
        act_as(&mut s, None);
        ok(&db, &mut s, "INSERT INTO hits VALUES ('2026-01-05 12:00:00+00', 3)").await;
        act_as(&mut s, who);
        let e = refused(&db, &mut s, "REFRESH MATERIALIZED VIEW mine").await;
        assert!(e.contains("42501"), "{who:?}: {e}");
        ok(&db, &mut s, "REFRESH MATERIALIZED VIEW plain").await;
    }
    // A superuser's view reads nothing that the role whose function it calls
    // may not.
    let e = refused(&db, &mut s, "REFRESH MATERIALIZED VIEW bosses").await;
    assert!(e.contains("42501"), "{e}");
    let e = refused(&db, &mut s, &view("late", "weight()")).await;
    assert!(e.contains("42501"), "{e}");
    // Nor does it to a reader, for whom the changed partitions are read anew.
    ok(&db, &mut s, "GRANT SELECT ON bosses TO ra").await;
    act_as(&mut s, Some("ra"));
    let e = refused(&db, &mut s, "SELECT c FROM bosses").await;
    assert!(e.contains("42501"), "{e}");
    // Through a superuser's function that reads a view of that role's too.
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE FUNCTION through() RETURNS bigint LANGUAGE sql AS 'SELECT max(w) FROM weights'").await;
    let e = refused(&db, &mut s, &view("late", "through()")).await;
    assert!(e.contains("42501"), "{e}");

    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, &weight("SELECT 1")).await;
    assert_eq!(column(&db, &mut s, "SELECT c FROM bosses").await, ["3"]);
    act_as(&mut s, None);
    // One with no owner on record is a superuser's still.
    ok(&db, &mut s, "DELETE FROM hits WHERE n = 3").await;
    forget_owner(&db, "bosses").await;
    for name in ["mine", "bosses"] {
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {name}")).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT c FROM bosses").await, ["2"]);
    act_as(&mut s, Some("ra"));
    assert_eq!(column(&db, &mut s, "SELECT c FROM mine").await, ["2"]);
}

/// Takes the owner of `relation` off the record.
#[cfg(feature = "columnar")]
async fn forget_owner(db: &Arc<Database>, relation: &str) {
    let which = format!("relation = '{relation}' AND privilege = 'OWNER'");
    crate::core::rql::privileges::delete_where(db, &which, None).await.unwrap();
}

/// The retention job leaves a partition whose rows a view has not taken,
/// while the view's owner may not read what its query does.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_waits_for_a_view_its_owner_may_not_fill() {
    let (db, mut s) = unguarded().await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE FUNCTION weight() RETURNS bigint LANGUAGE sql AS 'SELECT 1'").await;
    ok(
        &db,
        &mut s,
        "CREATE MATERIALIZED VIEW mine WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, max(n * weight()) AS c FROM hits GROUP BY 1",
    )
    .await;
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION weight() RETURNS bigint LANGUAGE sql AS 'SELECT max(n) FROM secret'").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO hits VALUES ('2026-01-05 11:00:00+00', 2), (now(), 5)").await;
    ok(&db, &mut s, "ALTER TABLE hits SET (retention = '1 day')").await;
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM hits ORDER BY n").await, ["1", "2", "5"], "the old partition waits");
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION weight() RETURNS bigint LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW mine").await;
    act_as(&mut s, None);
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT n FROM hits").await, ["5"], "the old partition is dropped");
    assert_eq!(column(&db, &mut s, "SELECT c FROM mine ORDER BY d").await, ["2", "5"], "all of it was taken, and nothing of the other table");
}

/// A partition the analytics job makes for a row takes its DEFAULTs and its
/// CHECKs with the rights of the table's owner, who needs none to make tables.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_made_for_a_row_is_declared_with_its_owners_rights() {
    let (db, mut s) = unguarded().await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "CREATE FUNCTION first_v() RETURNS bigint LANGUAGE sql AS 'SELECT 1'",
        "CREATE ANALYTICS TABLE own (ts TIMESTAMPTZ NOT NULL, n BIGINT, v BIGINT DEFAULT first_v()) WITH (partition_interval = '1 month')",
        "INSERT INTO own (ts, n) VALUES ('2026-01-05', 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "REVOKE CREATE ON SCHEMA public FROM ra").await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO own (ts, n) VALUES ('2026-02-05', 2)").await;
    assert_eq!(column(&db, &mut s, "SELECT v FROM own").await, ["1", "1"]);
    // (Replacing its own function asks for CREATE too.)
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ra").await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION first_v() RETURNS bigint LANGUAGE sql AS 'SELECT max(n) FROM secret'").await;
    let e = refused(&db, &mut s, "INSERT INTO own (ts, n) VALUES ('2026-03-05', 3)").await;
    assert!(e.contains("42501"), "{e}");
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM own WHERE v = 700").await, ["0"]);
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION first_v() RETURNS bigint LANGUAGE sql AS 'SELECT 2'").await;
    ok(&db, &mut s, "INSERT INTO own (ts, n) VALUES ('2026-03-05', 3)").await;
    assert_eq!(column(&db, &mut s, "SELECT v FROM own WHERE n = 3").await, ["2"]);
}

/// In a superuser's table too, the functions its DEFAULTs call read no more
/// than their owners may, whoever writes the row.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_of_a_superusers_table_lends_its_functions_nothing() {
    let (db, mut s) = unguarded().await;
    let bodies = |value: &str, from: &str| {
        [
            format!("CREATE OR REPLACE FUNCTION plain_v() RETURNS bigint LANGUAGE sql AS 'SELECT {value}{from}'"),
            format!(
                "CREATE OR REPLACE FUNCTION block_v() RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE x bigint; BEGIN SELECT {value} INTO x{from}; RETURN x; END $$"
            ),
        ]
    };
    act_as(&mut s, Some("ra"));
    for sql in bodies("1", "") {
        ok(&db, &mut s, &sql).await;
    }
    act_as(&mut s, None);
    for (table, call) in [("by_plain", "plain_v()"), ("by_block", "block_v()")] {
        ok(
            &db,
            &mut s,
            &format!("CREATE ANALYTICS TABLE {table} (ts TIMESTAMPTZ NOT NULL, n BIGINT, v BIGINT DEFAULT {call}) WITH (partition_interval = '1 month')"),
        )
        .await;
        ok(&db, &mut s, &format!("GRANT SELECT, INSERT ON {table} TO ra")).await;
    }
    act_as(&mut s, Some("ra"));
    for table in ["by_plain", "by_block"] {
        ok(&db, &mut s, &format!("INSERT INTO {table} (ts, n) VALUES ('2026-01-05', 1)")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT v FROM {table}")).await, ["1"], "{table}");
    }
    for sql in bodies("max(n)", " FROM secret") {
        ok(&db, &mut s, &sql).await;
    }
    for table in ["by_plain", "by_block"] {
        refused(&db, &mut s, &format!("INSERT INTO {table} (ts, n) VALUES ('2026-02-05', 2)")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT v FROM {table}")).await, ["1"], "{table}");
    }
}

/// The triggers a settling moves rows through run as their functions' owners
/// where the table is a superuser's: no one asked the job to run them.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settling_lends_a_triggers_function_nothing() {
    let (db, mut s) = unguarded().await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "CREATE TABLE seen (n BIGINT)",
        "CREATE FUNCTION note_it() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen SELECT n FROM secret; RETURN OLD; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE ROLE boss SUPERUSER LOGIN PASSWORD 'pw'").await;
    s.state.principal = Principal { name: "boss".to_string(), superuser: true, authenticated: true };
    for sql in [
        "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)",
        "CREATE TRIGGER noted AFTER DELETE ON carts FOR EACH ROW EXECUTE FUNCTION note_it()",
        "INSERT INTO carts VALUES (1, true)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    refused(&db, &mut s, "SETTLE TABLE carts").await;
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM seen").await, ["0"]);
    assert_eq!(column(&db, &mut s, "SELECT count(*) FROM carts").await, ["1"], "nothing was moved");
}

/// A table whose `xmin` was read is copied as one whose was not: for a role
/// its policies hold, through a view, a derived table and a join on computed
/// values; also once its rows have versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_whose_xmin_was_read_is_still_copied() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE VIEW shown AS SELECT * FROM docs",
        "GRANT SELECT ON shown TO ra",
        "CREATE TABLE names (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO names VALUES (7, 'RA'), (8, 'RB')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for written in [false, true] {
        assert_eq!(ok(&db, &mut s, "SELECT xmin, id FROM docs").await, 3);
        if written {
            ok(&db, &mut s, "UPDATE docs SET body = body").await;
        }
        assert_eq!(column(&db, &mut s, "SELECT id FROM (SELECT * FROM docs) d ORDER BY id").await, ["1", "2", "3"]);
        let joined = "SELECT n.id FROM docs d JOIN names n ON upper(d.owner_name) = upper(n.owner_name) ORDER BY n.id";
        assert_eq!(column(&db, &mut s, joined).await, ["7", "7", "8"]);
        act_as(&mut s, Some("ra"));
        assert_eq!(column(&db, &mut s, "SELECT * FROM docs ORDER BY id").await, ["1", "3"]);
        assert_eq!(column(&db, &mut s, "SELECT sum(id) FROM docs").await, ["4"]);
        assert_eq!(column(&db, &mut s, "SELECT body FROM docs WHERE id = 3").await, ["z"]);
        assert!(ok(&db, &mut s, "SELECT id FROM shown").await > 0);
        act_as(&mut s, None);
    }
}

/// A partitioned table takes writes after a role that may only read it asked
/// for its `xmin`; also one an earlier release gave the column for it. A
/// partition has an `xmin` of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_table_whose_xmin_was_asked_for_is_still_written() {
    let (db, mut s) = guarded().await;
    for sql in [
        "CREATE TABLE parts (id INT, note TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)",
        "CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE parts_b PARTITION OF parts FOR VALUES FROM (50) TO (100)",
        "INSERT INTO parts VALUES (1, 'a'), (51, 'b')",
        "GRANT SELECT ON parts TO ra",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let versioned = |name: &str| db.schema_view(name).unwrap().schema().fields.iter().any(|f| f.name == "__row_version");
    for given in [false, true] {
        if given {
            // As earlier releases did.
            let ddl = "ALTER TABLE parts ADD COLUMN __row_version bigint NOT NULL DEFAULT 0";
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(ddl).unwrap();
            let answer = crate::core::rql::executor::execute(purpose, db.clone()).await;
            assert_ne!(answer.first(), Some(&3), "{}", String::from_utf8_lossy(&answer[1..]));
        }
        act_as(&mut s, Some("ra"));
        // (Not answered yet: the column does not exist.)
        let _ = send(&db, &mut s, "SELECT xmin FROM parts").await;
        act_as(&mut s, None);
        assert_eq!(versioned("parts"), given);
        for sql in [
            "UPDATE parts SET note = 'n'",
            "UPDATE parts SET note = 'm' WHERE id = 1",
            "INSERT INTO parts VALUES (51, 'x') ON CONFLICT (id) DO UPDATE SET note = excluded.note",
        ] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(column(&db, &mut s, "SELECT note FROM parts ORDER BY id").await, ["m", "x"], "{given}");
    }
    let xmin = "SELECT xmin FROM parts_a";
    let before = column(&db, &mut s, xmin).await;
    ok(&db, &mut s, "UPDATE parts_a SET note = note").await;
    assert_ne!(column(&db, &mut s, xmin).await, before);
}

/// Where a job fills a view, its statement may name the view's store as the
/// table it inserts into, and no catalogue anywhere else.
#[test]
fn a_fill_names_one_store_and_no_catalogue() {
    let store = "__rdb_rollup_1_2";
    let put = |sql: &str| without_the_store(sql, store);
    let fill = format!("INSERT INTO \"{store}\" (part) SELECT n FROM hits");
    let text = put(&fill).expect("its own insert");
    assert!(crate::core::rql::privileges::catalog_refusal(&fill).is_some());
    assert!(crate::core::rql::privileges::catalog_refusal(&text).is_none(), "{text}");
    let text = put(&format!("INSERT INTO \"{store}\" (part) SELECT part FROM \"{store}\"")).expect("its own insert");
    assert!(crate::core::rql::privileges::catalog_refusal(&text).is_some(), "{text}");
    assert!(put(&format!("SELECT part FROM \"{store}\"")).is_none());
    assert!(put("INSERT INTO __rdb_acl (id) VALUES (1)").is_none());
}

//! A statement is held to the policies, the grants and the views as they are
//! once it has its tables: PostgreSQL 18's answers, each tried there.

use super::owner_tests::{Session, ok, send, session};
use super::policy_paths_tests::{act_as, column, refused};
use super::*;
use std::time::Duration;

/// Database with the role `ra`, and a session of the superuser.
async fn database() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut admin = session(&db);
    ok(&db, &mut admin, "CREATE ROLE ra LOGIN PASSWORD 'pw'").await;
    (db, admin)
}

/// The table `name` of three rows, which `ra` may read and write, and a view
/// `{name}_w` of the first two.
async fn made(db: &Arc<Database>, admin: &mut Session, name: &str) {
    for sql in [
        format!("CREATE TABLE {name} (id INT PRIMARY KEY, v INT)"),
        format!("INSERT INTO {name} VALUES (1, 1), (2, 2), (3, 3)"),
        format!("CREATE VIEW {name}_w AS SELECT * FROM {name} WHERE id < 3"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {name}, {name}_w TO ra"),
    ] {
        ok(db, admin, &sql).await;
    }
}

/// Runs `asked` as `ra` while a block of the superuser has run `change`, which
/// is committed once `asked` waits.
async fn while_changing(db: &Arc<Database>, admin: &mut Session, change: &[String], asked: &str) -> Result<usize, String> {
    let mut role = session(db);
    act_as(&mut role, Some("ra"));
    ok(db, admin, "BEGIN").await;
    for sql in change {
        ok(db, admin, sql).await;
    }
    let commit = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        ok(db, admin, "COMMIT").await;
    };
    let ran = tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(send(db, &mut role, asked), commit).0 }).await;
    ran.unwrap_or_else(|_| panic!("{asked}: still waiting"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_that_waited_is_held_to_what_was_committed() {
    let (db, mut admin) = database().await;
    let enable = "ALTER TABLE {t} ENABLE ROW LEVEL SECURITY";
    let revoke = ["LOCK TABLE {t}", "REVOKE ALL ON {t} FROM ra"];
    let replace = "CREATE OR REPLACE VIEW {t}_w AS SELECT * FROM {t} WHERE id < 2";
    let cases: [(&[&str], &str, Result<usize, &str>, &str); 11] = [
        (&[enable], "SELECT id FROM {t}", Ok(0), "6"),
        (&[enable], "INSERT INTO {t} VALUES (9, 9)", Err("42501"), "6"),
        (&[enable], "UPDATE {t} SET v = 0", Ok(0), "6"),
        (&[enable], "DELETE FROM {t}", Ok(0), "6"),
        (&[enable], "WITH a AS (SELECT id FROM {t}) SELECT * FROM a", Ok(0), "6"),
        (&[enable, "CREATE POLICY p ON {t} USING (id = 1)"], "SELECT id FROM {t}", Ok(1), "6"),
        (&revoke, "SELECT id FROM {t}", Err("42501"), "6"),
        (&revoke, "UPDATE {t} SET v = 0", Err("42501"), "6"),
        (&[replace], "SELECT id FROM {t}_w", Ok(1), "6"),
        (&[replace], "UPDATE {t}_w SET v = 0", Ok(0), "5"),
        (&["DROP VIEW {t}_w"], "SELECT id FROM {t}_w", Err("42P01"), "6"),
    ];
    for (n, (change, asked, expected, sum)) in cases.into_iter().enumerate() {
        let t = format!("t{n}");
        made(&db, &mut admin, &t).await;
        let change: Vec<String> = change.iter().map(|sql| sql.replace("{t}", &t)).collect();
        let asked = asked.replace("{t}", &t);
        let said = while_changing(&db, &mut admin, &change, &asked).await;
        match expected {
            Ok(rows) => assert_eq!(said, Ok(rows), "{asked} beside {change:?}"),
            Err(code) => assert!(said.as_ref().is_err_and(|e| e.contains(code)), "{asked} beside {change:?}: {said:?}"),
        }
        assert_eq!(column(&db, &mut admin, &format!("SELECT sum(v) FROM {t}")).await, [sum], "{asked} beside {change:?}");
    }
}

/// A block that keeps one snapshot is held to the policies and grants of now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeatable_read_block_is_held_to_the_rights_of_now() {
    let (db, mut admin) = database().await;
    made(&db, &mut admin, "a").await;
    made(&db, &mut admin, "b").await;
    made(&db, &mut admin, "c").await;
    let mut role = session(&db);
    act_as(&mut role, Some("ra"));
    ok(&db, &mut role, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(ok(&db, &mut role, "SELECT id FROM a").await, 3);
    for sql in [
        "ALTER TABLE b ENABLE ROW LEVEL SECURITY",
        "INSERT INTO c VALUES (4, 4)",
        "REVOKE SELECT ON b_w FROM ra",
    ] {
        ok(&db, &mut admin, sql).await;
    }
    assert_eq!(ok(&db, &mut role, "SELECT id FROM b").await, 0);
    assert_eq!(ok(&db, &mut role, "SELECT id FROM c").await, 3, "its rows are the snapshot's still");
    let e = refused(&db, &mut role, "SELECT id FROM b_w").await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut role, "ROLLBACK").await;
}

/// The statements that change who may do what wait for those that read and
/// write the table or the view, to the end of their blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_of_policies_waits_for_who_uses_the_table() {
    let (db, mut admin) = database().await;
    made(&db, &mut admin, "t").await;
    let mut role = session(&db);
    act_as(&mut role, Some("ra"));
    ok(&db, &mut role, "BEGIN").await;
    ok(&db, &mut role, "SELECT id FROM t_w").await;
    ok(&db, &mut admin, "SET lock_timeout = '100ms'").await;
    let changes = [
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON t USING (id = 1)",
        "CREATE OR REPLACE VIEW t_w AS SELECT * FROM t WHERE id < 2",
        "ALTER VIEW t_w SET (security_barrier = true)",
        "ALTER VIEW t_w RENAME TO t_x",
        "DROP VIEW t_w",
    ];
    for sql in changes {
        let e = refused(&db, &mut admin, sql).await;
        assert!(e.contains("55P03"), "{sql}: {e}");
    }
    ok(&db, &mut role, "COMMIT").await;
    for sql in changes.iter().filter(|sql| !sql.contains("RENAME")) {
        ok(&db, &mut admin, sql).await;
    }
}

/// One simple-query statement, by its learned parse where it has one.
async fn as_client(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<usize, String> {
    let Session { state, server, client } = s;
    let run = async { Box::pin(execute_text_statement(db, state, server, sql)).await.unwrap() };
    let read = async {
        let mut rows = 0;
        loop {
            let kind = client.read_u8().await.unwrap();
            let len = client.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            client.read_exact(&mut body).await.unwrap();
            match kind {
                b'D' => rows += 1,
                b'C' => return Ok(rows),
                b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
                _ => {}
            }
        }
    };
    tokio::join!(run, read).1
}

/// A read that runs from a learned parse waits and is asked again, too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learned_read_is_held_to_what_was_committed() {
    let (db, mut admin) = database().await;
    for (t, change, expected) in [
        ("p", vec!["ALTER TABLE p ENABLE ROW LEVEL SECURITY"], Ok(0)),
        ("q", vec!["LOCK TABLE q", "REVOKE SELECT ON q FROM ra"], Err("42501")),
    ] {
        made(&db, &mut admin, t).await;
        let mut role = session(&db);
        act_as(&mut role, Some("ra"));
        // In a block: the express lane, which waits for nothing, reads beside it.
        ok(&db, &mut role, "BEGIN").await;
        for id in [1, 2, 3, 1, 2] {
            assert_eq!(as_client(&db, &mut role, &format!("SELECT v FROM {t} WHERE id = {id}")).await, Ok(1));
        }
        ok(&db, &mut role, "COMMIT").await;
        ok(&db, &mut role, "BEGIN").await;
        ok(&db, &mut admin, "BEGIN").await;
        for sql in &change {
            ok(&db, &mut admin, sql).await;
        }
        let commit = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            ok(&db, &mut admin, "COMMIT").await;
        };
        let asked = format!("SELECT v FROM {t} WHERE id = 3");
        let said = tokio::join!(as_client(&db, &mut role, &asked), commit).0;
        match expected {
            Ok(rows) => assert_eq!(said, Ok(rows), "{change:?}"),
            Err(code) => assert!(said.as_ref().is_err_and(|e: &String| e.contains(code)), "{change:?}: {said:?}"),
        }
        ok(&db, &mut role, "ROLLBACK").await;
    }
}

/// So is a statement of the native protocol's own path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_statement_is_held_to_what_was_committed() {
    let (db, mut admin) = database().await;
    made(&db, &mut admin, "t").await;
    let native = NativeSession::new(db.clone(), "ra", false, true, false);
    let asked = "UPDATE t SET v = 0 WHERE id = 1";
    assert!(native.checked_on_native_path(asked).await);
    let seen = native.rights_at().expect("a role that is held to its rights");
    assert_eq!(native.still_in_force(asked, seen).await, Ok(true));
    ok(&db, &mut admin, "ALTER TABLE t ENABLE ROW LEVEL SECURITY").await;
    assert_eq!(native.still_in_force(asked, seen).await, Ok(false));
}

/// What a policy reads is locked too, before the policies of that are read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_policy_reads_is_held_to_what_was_committed() {
    let (db, mut admin) = database().await;
    for (n, (asked, before, after)) in [
        ("SELECT id FROM {t}", Ok(2), Ok(0)),
        ("UPDATE {t} SET v = 0", Ok(0), Ok(0)),
    ]
    .into_iter()
    .enumerate()
    {
        let (t, sec) = (format!("t{n}"), format!("sec{n}"));
        made(&db, &mut admin, &t).await;
        for sql in [
            format!("CREATE TABLE {sec} (id INT PRIMARY KEY)"),
            format!("INSERT INTO {sec} VALUES (1), (2)"),
            format!("GRANT SELECT ON {sec} TO ra"),
            format!("CREATE POLICY p ON {t} USING (EXISTS (SELECT 1 FROM {sec} WHERE {sec}.id = {t}.id))"),
            format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"),
        ] {
            ok(&db, &mut admin, &sql).await;
        }
        let asked = asked.replace("{t}", &t);
        if before == Ok(2) {
            let mut role = session(&db);
            act_as(&mut role, Some("ra"));
            assert_eq!(send(&db, &mut role, &asked).await, before);
        }
        let change = [format!("ALTER TABLE {sec} ENABLE ROW LEVEL SECURITY")];
        assert_eq!(while_changing(&db, &mut admin, &change, &asked).await, after, "{asked}");
        assert_eq!(column(&db, &mut admin, &format!("SELECT sum(v) FROM {t}")).await, ["6"], "{asked}");
    }
}

/// A write of several partitions is asked again once it has them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_waited_for_a_partition_is_asked_again() {
    let (db, mut admin) = database().await;
    for sql in [
        "CREATE TABLE p (id INT, k INT, v INT) PARTITION BY LIST (k)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES IN (1)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES IN (2)",
        "INSERT INTO p VALUES (1, 1, 1), (2, 2, 2)",
        "GRANT SELECT, UPDATE ON p TO ra",
    ] {
        ok(&db, &mut admin, sql).await;
    }
    let change = ["LOCK TABLE p1".to_string(), "REVOKE ALL ON p FROM ra".to_string()];
    let said = while_changing(&db, &mut admin, &change, "UPDATE p SET v = 0").await;
    assert!(said.as_ref().is_err_and(|e| e.contains("42501")), "{said:?}");
    assert_eq!(column(&db, &mut admin, "SELECT sum(v) FROM p").await, ["3"]);
}

/// A statement that changes who may do what finds the table or the view as it
/// is once it has been waited for: another's, gone, or read by a new view.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_waited_is_asked_again() {
    let (db, mut admin) = database().await;
    ok(&db, &mut admin, "CREATE ROLE rb").await;
    ok(&db, &mut admin, "GRANT CREATE ON SCHEMA public TO ra").await;
    let policy = "CREATE POLICY z ON {t} USING (true)";
    let cases: [(&[&str], &str, &str); 7] = [
        (&["LOCK TABLE {t}", "ALTER TABLE {t} OWNER TO rb"], policy, "42501"),
        (&["DROP VIEW {t}_w", "DROP TABLE {t}"], policy, "42P01"),
        (&["ALTER VIEW {t}_w SET (security_barrier = true)", "ALTER VIEW {t}_w OWNER TO rb"], "DROP VIEW {t}_w", "42501"),
        (
            &["ALTER VIEW {t}_w SET (security_barrier = true)", "ALTER VIEW {t}_w OWNER TO rb"],
            "CREATE OR REPLACE VIEW {t}_w AS SELECT * FROM {t}",
            "42501",
        ),
        (&["DROP VIEW {t}_w"], "DROP VIEW {t}_w", "42P01"),
        (&["CREATE VIEW {t}_x AS SELECT * FROM {t}_w"], "DROP VIEW {t}_w", "2BP01"),
        (&["DROP VIEW {t}_w"], "CREATE VIEW {t}_x AS SELECT * FROM {t}_w", "42P01"),
    ];
    for (n, (change, asked, code)) in cases.into_iter().enumerate() {
        let t = format!("t{n}");
        made(&db, &mut admin, &t).await;
        for sql in [format!("ALTER TABLE {t} OWNER TO ra"), format!("ALTER VIEW {t}_w OWNER TO ra")] {
            ok(&db, &mut admin, &sql).await;
        }
        let change: Vec<String> = change.iter().map(|sql| sql.replace("{t}", &t)).collect();
        let asked = asked.replace("{t}", &t);
        let said = while_changing(&db, &mut admin, &change, &asked).await;
        assert!(said.as_ref().is_err_and(|e| e.contains(code)), "{asked} beside {change:?}: {said:?}");
        let kept = format!("SELECT count(*) FROM pg_policies WHERE tablename = '{t}'");
        assert_eq!(column(&db, &mut admin, &kept).await, ["0"], "{asked} beside {change:?}");
    }
}

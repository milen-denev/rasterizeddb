//! Writes to a table with triggers or row-level security, which read the
//! rows first and write each by its key (`trigger_exec::fire_write`).

use rclite::Arc;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use crate::core::database::Database;

async fn one(db: &Arc<Database>, s: &mut super::owner_tests::Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0][0].clone().unwrap_or_else(|| "NULL".into())
}

/// A trigger that writes its own table fires itself without an end: the
/// statement is refused as PostgreSQL refuses it, and the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_that_fires_itself_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE again (id bigserial PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "CREATE FUNCTION again_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO again (n) VALUES (NEW.n + 1); RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER again_t AFTER INSERT ON again FOR EACH ROW EXECUTE FUNCTION again_f()").await;
    let e = send(&db, &mut s, "INSERT INTO again (n) VALUES (1)").await.unwrap_err();
    assert!(e.contains("54001") && e.contains("stack depth limit exceeded"), "{e}");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM again").await, "0");
}

/// A query in `RETURNING` reads the tables as the statement found them,
/// though each row is written by itself; a `VOLATILE` function as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_in_returning_reads_as_the_statement_began() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE tg (a int PRIMARY KEY, n bigint)",
        "CREATE TABLE o (x int)",
        "INSERT INTO o VALUES (1)",
        "CREATE FUNCTION tgs() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM tg'",
        "CREATE FUNCTION tgv() RETURNS bigint LANGUAGE sql VOLATILE AS 'SELECT count(*) FROM tg'",
        "CREATE FUNCTION tgf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN IF tg_op = ''DELETE'' THEN RETURN old; END IF; INSERT INTO o VALUES (new.a); RETURN new; END'",
        "CREATE TRIGGER x BEFORE INSERT OR UPDATE OR DELETE ON tg FOR EACH ROW EXECUTE FUNCTION tgf()",
        "CREATE TABLE held (a int, n int)",
        "CREATE VIEW seen AS SELECT a, n FROM held",
        "CREATE FUNCTION put() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN INSERT INTO held VALUES (new.a, new.n); RETURN new; END'",
        "CREATE TRIGGER y INSTEAD OF INSERT ON seen FOR EACH ROW EXECUTE FUNCTION put()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, expected) in [
        ("INSERT INTO tg (a) VALUES (1), (2), (3) RETURNING (SELECT count(*) FROM tg), tgs()", &["0|0", "0|0", "0|0"][..]),
        ("INSERT INTO tg (a) VALUES (4), (5) RETURNING tgv()", &["4", "5"]),
        ("INSERT INTO tg (a) SELECT g FROM generate_series(6, 7) g RETURNING a, (SELECT count(*) FROM tg), (SELECT count(*) FROM o)", &["6|5|6", "7|5|6"]),
        // (A name in the query is its own relation's first.)
        ("UPDATE tg SET n = 1 WHERE a < 3 RETURNING (SELECT count(*) FROM tg WHERE n = 1), a", &["0|1", "0|2"]),
        ("DELETE FROM tg WHERE a < 3 RETURNING (SELECT count(*) FROM tg), tgs()", &["7|7", "7|7"]),
        ("INSERT INTO seen VALUES (1, 1), (2, 2) RETURNING (SELECT count(*) FROM held)", &["0", "0"]),
        ("INSERT INTO seen VALUES (3, 3) RETURNING a, (SELECT count(*) FROM seen)", &["3|2"]),
        ("SELECT count(*), (SELECT count(*) FROM held) FROM tg", &["5|3"]),
    ] {
        let rows = pg_rows(&db, &mut s, sql).await;
        let rows: Vec<String> = rows.iter().map(|r| r.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|")).collect();
        assert_eq!(rows, expected, "{sql}");
    }
}

/// A name in a query of `RETURNING` is a column of what the query reads, a
/// view, a query, a function or an item of a `WITH`, and else the row's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_in_a_query_of_returning_is_the_querys_first() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE tg (a int PRIMARY KEY, n bigint)",
        "CREATE TABLE o (x int, k int)",
        "INSERT INTO o VALUES (1, 10), (2, 20)",
        "CREATE VIEW vo AS SELECT x, k FROM o",
        "CREATE VIEW va AS SELECT x AS a, k FROM o",
        "CREATE FUNCTION tgf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'",
        "CREATE TRIGGER x BEFORE INSERT OR UPDATE ON tg FOR EACH ROW EXECUTE FUNCTION tgf()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, expected) in [
        ("INSERT INTO tg VALUES (1, 2) RETURNING (SELECT k FROM vo WHERE x = a), (SELECT k FROM vo WHERE vo.x = tg.n)", "10|20"),
        ("INSERT INTO tg VALUES (2, 7) RETURNING (SELECT max(k) FROM va WHERE a = 1), (SELECT sum(g) FROM generate_series(1, n) g)", "10|28"),
        ("INSERT INTO tg VALUES (3, 1) RETURNING (SELECT z.k FROM (SELECT k, x FROM o) z WHERE z.x = n), (SELECT n FROM (SELECT 5 AS n) q)", "10|5"),
        ("INSERT INTO tg VALUES (4, 9) RETURNING (WITH w AS (SELECT x, k FROM o) SELECT k FROM w WHERE x = a - 2)", "20"),
        ("INSERT INTO tg VALUES (5, 9) RETURNING (SELECT a FROM o a LIMIT 1), (SELECT k AS n FROM o ORDER BY n DESC LIMIT 1)", "5|20"),
        ("WITH w AS (SELECT x, k FROM o) INSERT INTO tg VALUES (6, 2) RETURNING (SELECT k FROM w WHERE x = n)", "20"),
    ] {
        let rows = pg_rows(&db, &mut s, sql).await;
        let rows: Vec<String> = rows.iter().map(|r| r.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|")).collect();
        assert_eq!(rows, [expected], "{sql}");
    }
}

/// A cascade that does end runs to its end, the rows of every level kept.
///
/// On a stack of its own size: a level takes some 70 KB as released, where
/// the 32 MB are a worker's, and some 880 KB in a build without optimization.
#[test]
fn a_long_cascade_runs_to_its_end() {
    let stack = if cfg!(debug_assertions) { 256 << 20 } else { 32 << 20 };
    let run = move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(stack)
            .enable_all()
            .build()
            .unwrap();
        // (Polled on this thread, whose stack it is.)
        runtime.block_on(a_long_cascade());
    };
    std::thread::Builder::new().stack_size(stack).spawn(run).unwrap().join().unwrap();
}

async fn a_long_cascade() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let levels = 200;
    for (table, timing) in [("down_b", "BEFORE"), ("down_a", "AFTER")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id int PRIMARY KEY, n int)")).await;
        ok(&db, &mut s, &format!("CREATE FUNCTION {table}_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.n > 0 THEN INSERT INTO {table} VALUES (NEW.id + 1, NEW.n - 1); END IF; RETURN NEW; END $$")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER {table}_t {timing} INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION {table}_f()")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (1, {levels})")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {table}")).await, (levels + 1).to_string());
        // One without an end is an answer, and the session goes on.
        let e = send(&db, &mut s, &format!("INSERT INTO {table} VALUES (10000, 100000)")).await.unwrap_err();
        assert!(e.contains("54001") && e.contains("stack depth limit exceeded"), "{table}: {e}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {table}")).await, (levels + 1).to_string());
    }
}

/// `pg_notify` in a body takes any expression, and one NULL is empty text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_notifies_what_it_computes() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "LISTEN jobs").await;
    ok(&db, &mut s, "CREATE TABLE told (a int, t text)").await;
    ok(&db, &mut s, "CREATE FUNCTION told_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_notify('jobs', NEW.a::text); PERFORM pg_notify('jobs', upper(NEW.t) || '-' || (NEW.a + 1)::text); RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER told_t AFTER INSERT ON told FOR EACH ROW EXECUTE FUNCTION told_f()").await;
    ok(&db, &mut s, "INSERT INTO told VALUES (7, 'x')").await;
    ok(&db, &mut s, "SELECT pg_notify('jobs', NULL::text)").await;
    ok(&db, &mut s, "SELECT pg_notify('jobs', 'a' || 'b')").await;
    let heard = &mut s.state.listener.as_mut().expect("it listens").rx;
    let mut notes = Vec::new();
    while let Ok(note) = heard.try_recv() {
        notes.push(note.payload);
    }
    assert_eq!(notes, ["7", "X-8", "", "ab"]);
    let e = send(&db, &mut s, "SELECT pg_notify('jobs', nosuch::text)").await.unwrap_err();
    assert!(e.contains("nosuch"), "{e}");
}

/// A statement refused inside a body keeps the code it was refused with,
/// where its words do not tell one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_in_a_body_keeps_its_code() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let said = "the listen_notify feature is not enabled for this database".to_string();
    s.state.statement_error = Some(said.clone());
    s.state.statement_sqlstate = Some("0A000".to_string());
    assert_eq!(super::trigger_exec::failed(&s.state, said.clone()), ("0A000".to_string(), said));
    // Another message is not that statement's.
    assert_eq!(super::trigger_exec::failed(&s.state, "something else".to_string()).0, "XX000");
}

/// A failure of a step around a statement, reported without a code, has the
/// one its message leads with, and says it in the code's own field.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_without_a_code_has_its_messages() {
    let db = crate::replication::test_support::in_memory_database().await;
    for (message, code, said) in [
        ("53100: database \"d\" is over its storage limit", "53100", "database \"d\" is over its storage limit"),
        ("the pages are gone", "XX000", "the pages are gone"),
    ] {
        let mut s = session(&db);
        super::fail_statement(&mut s.state, &mut s.server, "XX000", message).await.unwrap();
        assert_eq!(s.state.statement_sqlstate.as_deref(), Some(code), "{message}");
        // Whoever runs it as a step of its own still reads the code there.
        assert_eq!(s.state.statement_error.as_deref(), Some(message));
        drop(s.server);
        let mut answer = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut s.client, &mut answer).await.unwrap();
        assert_eq!(super::view_statements::error_in(&answer), Some((code.to_string(), said.to_string())));
    }
}

/// A loop that never ends, and never waits, ends with its statement's time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_without_an_end_stops_at_the_timeout() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET statement_timeout = 300").await;
    for body in ["BEGIN LOOP NULL; END LOOP; END", "BEGIN WHILE true LOOP NULL; END LOOP; END"] {
        let began = std::time::Instant::now();
        let e = send(&db, &mut s, &format!("DO $$ {body} $$")).await.unwrap_err();
        assert!(e.contains("57014"), "{body}: {e}");
        assert!(began.elapsed() < std::time::Duration::from_secs(20), "{body}");
    }
    assert_eq!(one(&db, &mut s, "SELECT 1 + 1").await, "2");
}

/// A function that wrote and returned answers with what it returned, though
/// its write took longer than the statement had: a failure told of a write
/// that stayed, and the client wrote again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_that_has_written_is_not_failed_for_its_time() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE acc (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "INSERT INTO acc SELECT g, 0 FROM generate_series(1, 3000) g").await;
    ok(&db, &mut s, "CREATE FUNCTION pay() RETURNS int LANGUAGE plpgsql AS $$ DECLARE x int; BEGIN UPDATE acc SET n = n + 1; x := 1; IF x = 1 THEN RETURN x; END IF; RETURN 2; END $$").await;
    // After a loop of many turns as well: what follows its write is no turn.
    ok(&db, &mut s, "CREATE FUNCTION pay_after() RETURNS int LANGUAGE plpgsql AS $$ DECLARE x int; BEGIN FOR i IN 1..120 LOOP NULL; END LOOP; UPDATE acc SET n = n + 1; x := 1; IF x = 1 THEN RETURN x; END IF; RETURN 2; END $$").await;
    for call in ["SELECT pay()", "SELECT pay_after()"] {
        let before: i32 = one(&db, &mut s, "SELECT max(n) FROM acc").await.parse().unwrap();
        let mut kept = before;
        for ms in [1, 5, 10, 20, 40, 80, 160, 0] {
            ok(&db, &mut s, &format!("SET statement_timeout = {ms}")).await;
            let answer = send(&db, &mut s, call).await;
            ok(&db, &mut s, "SET statement_timeout = 0").await;
            let now: i32 = one(&db, &mut s, "SELECT max(n) FROM acc").await.parse().unwrap();
            assert_eq!(answer.is_ok(), now > kept, "{call}, {ms} ms: {answer:?}");
            kept = now;
        }
        assert!(kept > before, "{call}");
    }
}

/// The bodies and the turns of loops a statement runs are asked once there
/// are many of them.
#[tokio::test]
async fn a_body_that_runs_on_is_asked() {
    use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel, body_turn};
    let late = std::sync::Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
    let turns = STATEMENT_CANCEL
        .scope(late, async {
            let mut turns = 0;
            while turns < 1000 && body_turn().await.is_ok() {
                turns += 1;
            }
            turns
        })
        .await;
    assert_eq!(turns, 100);
}

/// A loop that writes outside a transaction block, stopped when its time is
/// up, leaves nothing: half of what it writes stayed, and written again it
/// was there twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_that_has_written_leaves_all_or_nothing_when_its_time_is_up() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE w (k int, v int)").await;
    ok(&db, &mut s, "CREATE FUNCTION fill(b int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE i int := 0; BEGIN WHILE i < 300 LOOP i := i + 1; INSERT INTO w VALUES (b, i); END LOOP; RETURN i; END $$").await;
    for (k, sql) in [
        "DO $$ BEGIN FOR i IN 1..300 LOOP INSERT INTO w VALUES (0, i); END LOOP; END $$",
        "SELECT fill(1)",
        "DO $$ BEGIN FOR i IN 1..300 LOOP EXECUTE 'INSERT INTO w VALUES (2, 1)'; END LOOP; END $$",
        "DO $$ BEGIN FOR i IN 1..299 LOOP INSERT INTO w VALUES (3, i); END LOOP; FOR i IN 1..300 LOOP NULL; END LOOP; INSERT INTO w VALUES (3, 0); END $$",
    ]
    .into_iter()
    .enumerate()
    {
        ok(&db, &mut s, "SET statement_timeout = 5").await;
        let ran = send(&db, &mut s, sql).await;
        ok(&db, &mut s, "SET statement_timeout = 0").await;
        let kept = if ran.is_ok() { "300" } else { "0" };
        assert!(ran.as_ref().err().is_none_or(|e| e.contains("57014")), "{sql}: {ran:?}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM w WHERE k = {k}")).await, kept, "{sql}: {ran:?}");
    }
}

/// What ends the turns of a body that has written: who asks for it, and
/// where customers share the server also that it writes no more.
#[tokio::test]
async fn a_body_that_has_written_is_asked_for_less() {
    use crate::core::cancel::{CancelReason, STATEMENT_CANCEL, StatementCancel, has_written, turn_where};
    let turns = |shared: bool, writes_until: u64, told_at: Option<u64>| {
        let late = std::sync::Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
        STATEMENT_CANCEL.scope(late.clone(), async move {
            let mut turns = 0;
            while turns < 1000 {
                if told_at == Some(turns) {
                    late.flag(CancelReason::UserRequest);
                }
                if turn_where(shared).await.is_err() {
                    break;
                }
                turns += 1;
                if turns <= writes_until {
                    has_written("INSERT INTO w VALUES (1)");
                } else {
                    has_written("SELECT 1");
                }
            }
            turns
        })
    };
    assert_eq!(turns(false, 0, None).await, 100);
    assert_eq!(turns(false, 1, None).await, 1000);
    assert_eq!(turns(false, 1, Some(400)).await, 400);
    assert_eq!(turns(true, 1000, None).await, 1000);
    assert_eq!(turns(true, 300, None).await, 400);
}

/// An expression whose reading doubles at every level ends with its
/// statement as an ordinary error, and writes nothing.
#[test]
fn an_expression_without_an_end_ends_with_its_statement() {
    let run = || {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_stack_size(256 << 20).enable_all().build().unwrap();
        runtime.block_on(async {
            let db = crate::replication::test_support::in_memory_database().await;
            let mut s = session(&db);
            ok(&db, &mut s, "CREATE TABLE deep (id int PRIMARY KEY, b boolean)").await;
            ok(&db, &mut s, "SET statement_timeout = 300").await;
            let e = format!("{}true{}", "(".repeat(40), "::int BETWEEN 0 AND 1)".repeat(40));
            for sql in [
                format!("SELECT {e}"),
                format!("SELECT id FROM deep WHERE {e}"),
                format!("INSERT INTO deep VALUES (1, {e})"),
                format!("DELETE FROM deep WHERE {e}"),
                format!("CREATE TABLE deeper (id int, CHECK ({e}))"),
            ] {
                let began = std::time::Instant::now();
                let said = send(&db, &mut s, &sql).await.unwrap_err();
                assert!(said.contains("57014") && said.contains("statement timeout"), "{}: {said}", &sql[..30]);
                assert!(began.elapsed() < std::time::Duration::from_secs(20), "{}", &sql[..30]);
            }
            assert_eq!(one(&db, &mut s, "SELECT count(*) FROM deep").await, "0");
        });
    };
    // (Polled on this thread, whose stack it is.)
    std::thread::Builder::new().stack_size(256 << 20).spawn(run).unwrap().join().unwrap();
}

/// A cancel that a lookup of the engine's met is reported as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_without_a_code_is_57014() {
    let db = crate::replication::test_support::in_memory_database().await;
    for (given, message, code) in [
        ("XX000", "canceling statement due to user request", "C57014"),
        ("XX000", "canceling statement due to lock timeout", "C55P03"),
        ("XX000", "something else", "CXX000"),
        ("42601", "canceling statement due to user request", "C42601"),
    ] {
        let mut s = session(&db);
        let mut sent = std::io::Cursor::new(Vec::<u8>::new());
        super::fail_statement(&mut s.state, &mut sent, given, message).await.unwrap();
        let sent = String::from_utf8_lossy(sent.get_ref()).into_owned();
        assert!(sent.contains(code), "{given} {message}: {sent}");
    }
}

/// What a client nests past any written statement is one error: of its text,
/// by the look every front end takes at it first, and of a text it computes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_nested_too_deep_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let n = 20_000;
    for sql in [
        format!("SELECT {}1{}", "(".repeat(n), ")".repeat(n)),
        format!("SELECT {}1", "- ".repeat(n)),
        format!("SELECT {}1{}", "(SELECT ".repeat(n), ")".repeat(n)),
        format!("DO $$ BEGIN {}NULL; {}END $$", "BEGIN ".repeat(n), "END; ".repeat(n)),
        format!("DO $$ BEGIN {}NULL; {}END $$", "IF true THEN ".repeat(n), "END IF; ".repeat(n)),
    ] {
        let refused = crate::core::stack_limit::refuse_nesting(sql.as_bytes());
        // A body is looked at where it is read, not in its `$$`.
        if sql.starts_with("DO") {
            assert!(refused.is_none());
            let e = send(&db, &mut s, &sql).await.unwrap_err();
            assert!(e.contains("54001"), "{e}");
        } else {
            assert_eq!(refused.map(|(code, _)| code), Some("54001"), "{}", &sql[..60]);
        }
    }
    for sql in [
        "SELECT 'a' ~ repeat('(', 100000)".to_string(),
        "SELECT 'a' ~ (repeat('(', 100000) || 'a' || repeat(')', 100000))".to_string(),
        "SELECT repeat('!', 100000)::tsquery".to_string(),
        "SELECT to_tsquery('simple', repeat('(', 100000) || 'a' || repeat(')', 100000))".to_string(),
    ] {
        let e = send(&db, &mut s, &sql).await.unwrap_err();
        assert!(e.contains("54001") && e.contains("stack depth limit exceeded"), "{}: {e}", &sql[..60.min(sql.len())]);
        assert_eq!(one(&db, &mut s, "SELECT 1 + 1").await, "2");
    }
}

/// Statements as long as a client likes, of parts no limit counts, end with
/// their time: the passes over the text ask, for nothing else does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_text_ends_with_its_statements_time() {
    use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
    use futures::FutureExt;
    let long = format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(20_000));
    let reading = |deadline| {
        let long = &long;
        std::panic::AssertUnwindSafe(STATEMENT_CANCEL.scope(
            std::sync::Arc::new(StatementCancel::new(deadline)),
            async move {
                // More than any statement reads before it is asked.
                (0..2_000).map(|_| crate::core::rql::join::find_keyword(long, "NOWHERE", 0).map_or(0, |_| 1)).sum::<usize>()
            },
        ))
        .catch_unwind()
    };
    let ended = reading(Some(std::time::Instant::now())).await.unwrap_err();
    let said = crate::core::stack_limit::said(&*ended).expect("a statement's error");
    assert!(said.contains("statement timeout"), "{said}");
    assert_eq!(reading(None).await.ok(), Some(0));
}

/// How `pass` ends for a statement that has read all it may freely: with the
/// statement's error, or not at all. `cancelled`: whether it is to stop.
fn ended(cancelled: bool, pass: &dyn Fn()) -> Option<String> {
    use crate::core::cancel::{CancelReason, STATEMENT_CANCEL, StatementCancel, text_read};
    let signal = std::sync::Arc::new(StatementCancel::new(None));
    let result = STATEMENT_CANCEL.sync_scope(signal.clone(), || {
        text_read(257 << 20);
        if cancelled {
            signal.flag(CancelReason::UserRequest);
        }
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(pass))
    });
    result.err().map(|e| crate::core::stack_limit::said(&*e).expect("a statement's error").to_string())
}

/// The passes that go over a text once for each of its parts count it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn passes_over_a_long_text_hear_a_cancel() {
    use crate::core::rql::{expr, more_syntax, reg_casts, subquery};
    use crate::core::sql_scan as scan;
    let db = crate::replication::test_support::in_memory_database().await;
    let group = format!("({})", "x".repeat(1100 << 10));
    let list = |item: &str, n: usize| format!("SELECT {}", vec![item; n].join(","));
    let casts = list("'1'::regclass", 1000);
    let derived = list("(SELECT 1)", 1000);
    let fields = format!("SELECT _pg_expandarray(a) AS k{}", ",(k).x".repeat(1000));
    let branches = list("((SELECT 1) UNION SELECT 2)", 400);
    let compared = format!("SELECT 1 FROM t JOIN u ON a=(SELECT x.y){}", " AND a=(SELECT x.y)".repeat(500));
    let medians = format!("{},'{}'", list("median(a)", 100), "x".repeat(100_000));
    let returning = format!("SELECT xmax,{}", " insert returning".repeat(600));
    let collated = list("a COLLATE rdb_binary", 500);
    let passes: &[(&str, &dyn Fn())] = &[
        ("matching_close", &|| { let _ = scan::matching_close(&group, 0); }),
        ("matching_paren_at", &|| { let _ = scan::matching_paren_at(group.as_bytes(), 0); }),
        ("matching_paren", &|| { let _ = expr::matching_paren(&group, 0); }),
        ("split_top_level", &|| drop(scan::split_top_level(&group, b','))),
        ("reg_casts", &|| drop(reg_casts::rewrite(&casts, &|_| true, &|_| false))),
        ("comma_derived_tables", &|| drop(subquery::comma_derived_tables(&derived))),
        ("expand_array_calls", &|| drop(scan::expand_array_calls(&fields))),
        ("nested_branch_parentheses", &|| drop(scan::nested_branch_parentheses(&branches))),
        ("scalar_subqueries_in_join_conditions", &|| drop(scan::scalar_subqueries_in_join_conditions(&compared))),
        ("more_syntax", &|| drop(more_syntax::rewrite(&medians))),
        ("upsert_xmax", &|| drop(scan::upsert_xmax(&returning))),
        ("explicit_collations", &|| drop(super::explicit_collations(&db, &collated))),
    ];
    for (name, pass) in passes {
        let said = ended(true, *pass).unwrap_or_else(|| panic!("{name} read on"));
        assert!(said.contains("cancel"), "{name}: {said}");
    }
}

/// A rewrite that writes a part of the text many times is refused before it
/// takes the memory, and an ordinary one is not.
#[test]
fn a_text_that_grows_too_long_is_refused() {
    use crate::core::rql::more_syntax::rewrite;
    use crate::core::sql_scan as scan;
    let long = format!("'{}'", "x".repeat(100_000));
    let of = |item: &str, n: usize| vec![item; n].join(",");
    let nested = |inner: &str, around: &str, n: usize| format!("SELECT {}{inner}{}", "(".repeat(n), format!("{around})").repeat(n));

    let symmetric = nested(&long, " BETWEEN SYMMETRIC true AND true", 30);
    let overlaps = format!("SELECT ((({long}, b) OVERLAPS (c, d), b) OVERLAPS (c, d))");
    let patterns = format!("'{{{}}}'", of("a", 1000));
    let like = format!("SELECT {long} LIKE ANY ({patterns})");
    let like_twice = format!("SELECT (('{}' LIKE ANY ({patterns})) LIKE ANY ({patterns}))", "x".repeat(100));
    let columns = of("a", 1000);
    let rows = format!("UPDATE t SET ({columns}) = (SELECT {} FROM t WHERE x = {long})", of("1", 1000));
    let mixed = format!("UPDATE t SET ({columns}) = (SELECT count(*),{} FROM t WHERE x = {long})", of("1", 999));
    let windows = format!("SELECT {} FROM t WINDOW w AS (ORDER BY {long})", of("sum(a) OVER w", 1000));
    let chained: Vec<String> = (1..1000).map(|n| format!("w{n} AS (w0)")).collect();
    let chained = format!("SELECT sum(a) OVER w1 FROM t WINDOW w0 AS (ORDER BY {long}), {}", chained.join(", "));
    let percentiles = format!("SELECT percentile_cont(ARRAY[{}]) WITHIN GROUP (ORDER BY {long}) FROM t", of("0.1", 1000));
    let refused: &[(&str, &dyn Fn())] = &[
        ("symmetric", &|| drop(rewrite(&symmetric))),
        ("overlaps", &|| drop(scan::text_operators(&overlaps))),
        ("like", &|| drop(scan::like_quantified_arrays(&like))),
        ("like twice", &|| drop(scan::like_quantified_arrays(&like_twice))),
        ("rows", &|| drop(scan::row_assignments(&rows))),
        ("mixed", &|| drop(scan::row_assignments(&mixed))),
        ("windows", &|| drop(scan::named_windows(&windows))),
        ("chained windows", &|| drop(scan::named_windows(&chained))),
        ("percentiles", &|| drop(rewrite(&percentiles))),
    ];
    for (name, pass) in refused {
        let said = ended(false, *pass).unwrap_or_else(|| panic!("{name} was not refused"));
        assert_eq!(super::sqlstate_for(&said), "54000", "{name}: {said}");
    }

    let (long, few) = (format!("'{}'", "x".repeat(1000)), of("a", 20));
    let rank = |n: usize| format!("SELECT rank({}) WITHIN GROUP (ORDER BY {}) FROM t", of("1", n), of("a", n));
    assert!(rewrite(&nested(&long, " BETWEEN SYMMETRIC true AND true", 5)).is_some_and(|t| !t.contains("SYMMETRIC")));
    assert!(scan::text_operators(&format!("SELECT ({long}, b) OVERLAPS (c, d)")).is_some());
    assert!(matches!(scan::like_quantified_arrays(&format!("SELECT {long} LIKE ANY ('{{{few}}}')")), std::borrow::Cow::Owned(_)));
    assert!(matches!(scan::row_assignments(&format!("UPDATE t SET ({few}) = (SELECT {few} FROM t WHERE x = {long})")), Ok(Some(_))));
    assert!(rewrite(&rank(100)).is_some());
    // PostgreSQL's most arguments of a call.
    assert!(rewrite(&rank(101)).is_none());
}

/// Views and functions whose bodies read the one before twice and more are
/// written out whole. (Where that is refused: `growth_limits` of the
/// enterprise crate, whose bound is low enough to reach quickly.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_that_multiply_are_written_out() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE VIEW grows_0 AS SELECT 'x'::text AS a").await;
    for n in 1..=2 {
        let below = vec![format!("SELECT a FROM grows_{}", n - 1); 9].join(" UNION ALL ");
        ok(&db, &mut s, &format!("CREATE VIEW grows_{n} AS {below}")).await;
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM grows_2").await, "81");

    ok(&db, &mut s, "CREATE FUNCTION doubles_0() RETURNS text LANGUAGE sql AS $$ SELECT 'x'::text $$").await;
    for n in 1..=5 {
        let below = format!("doubles_{0}() || doubles_{0}()", n - 1);
        ok(&db, &mut s, &format!("CREATE FUNCTION doubles_{n}() RETURNS text LANGUAGE sql AS $$ SELECT {below} $$")).await;
    }
    assert_eq!(one(&db, &mut s, "SELECT length(doubles_5())").await, "32");
}

/// `x.*, x.*` in a query in another's FROM has twice the columns at each
/// level.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stars_that_double_at_each_level_are_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE stars (a int PRIMARY KEY, b int)").await;
    ok(&db, &mut s, "INSERT INTO stars VALUES (1, 2)").await;
    assert_eq!(cells(&db, &mut s, "SELECT x.*, x.* FROM stars x").await, ["1|2|1|2"]);
    let nested = format!("{}stars x{}", "SELECT x.*, x.* FROM (".repeat(12), ") x".repeat(12));
    let sql = format!("SELECT count(*) FROM ({}) x", nested.replacen("(stars x)", "stars", 1));
    let e = send(&db, &mut s, &sql).await.unwrap_err();
    assert!(e.contains("target lists can have at most 1664 entries"), "{e}");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM stars").await, "1");
}

/// Each row of a long list has a call of its own, put in for itself: that is
/// no text that grows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_list_of_calls_is_run() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION twice(x int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT x * 2 $$").await;
    ok(&db, &mut s, "CREATE TABLE twices (a int)").await;
    let rows = (0..300).map(|n| format!("(twice({n}))")).collect::<Vec<_>>().join(", ");
    ok(&db, &mut s, &format!("INSERT INTO twices VALUES {rows}")).await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(a) FROM twices").await, ["300|89700"]);
    let sql = format!("SELECT count(*), sum(column1) FROM (VALUES {rows}) v");
    assert_eq!(cells(&db, &mut s, &sql).await, ["300|89700"]);
}

/// Sessions adding to one row each add to what the last one stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_increments_all_count() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE b (id int PRIMARY KEY, n int, seen int)").await;
    ok(&db, &mut s, "CREATE TABLE a (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "CREATE TABLE log (id bigserial PRIMARY KEY, was int, now int)").await;
    ok(&db, &mut s, "INSERT INTO b VALUES (1, 0, 0)").await;
    ok(&db, &mut s, "INSERT INTO a VALUES (1, 0)").await;
    ok(&db, &mut s, "CREATE FUNCTION fb() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.seen := OLD.n; RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE FUNCTION fa() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (was, now) VALUES (OLD.n, NEW.n); RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER tb BEFORE UPDATE ON b FOR EACH ROW EXECUTE FUNCTION fb()").await;
    ok(&db, &mut s, "CREATE TRIGGER ta AFTER UPDATE ON a FOR EACH ROW EXECUTE FUNCTION fa()").await;
    const SESSIONS: usize = 6;
    const EACH: usize = 15;
    let mut running = Vec::new();
    for _ in 0..SESSIONS {
        let db = db.clone();
        running.push(tokio::spawn(async move {
            let mut s = session(&db);
            for _ in 0..EACH {
                ok(&db, &mut s, "UPDATE b SET n = n + 1 WHERE id = 1").await;
                ok(&db, &mut s, "UPDATE a SET n = n + 1 WHERE id = 1").await;
            }
        }));
    }
    for r in running {
        r.await.unwrap();
    }
    let all = (SESSIONS * EACH).to_string();
    assert_eq!(one(&db, &mut s, "SELECT n FROM b").await, all);
    assert_eq!(one(&db, &mut s, "SELECT n - seen FROM b").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT n FROM a").await, all);
    // Each trigger run saw the row as its own statement changed it.
    assert_eq!(one(&db, &mut s, "SELECT count(DISTINCT now) FROM log").await, all);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM log WHERE now <> was + 1").await, "0");
}

/// A SET or a WHERE with a subquery that names the row becomes a join, which
/// takes no locks: the rows are locked by key first, and still every
/// increment counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_subquery_is_written_under_the_lock() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE step (id int PRIMARY KEY, by int)").await;
    ok(&db, &mut s, "INSERT INTO step VALUES (1, 1), (2, 5), (3, 0)").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN COALESCE(NEW, OLD); END $$").await;
    for (table, ddl) in [("c1", "id int PRIMARY KEY, n int"), ("c2", "id int, sub text, n int, PRIMARY KEY (id, sub)")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} ({ddl})")).await;
        let rows = if table == "c1" { "(1, 0), (2, 0), (3, 0)" } else { "(1, 'it''s', 0), (2, 'b', 0), (3, 'c', 0)" };
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES {rows}")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER t BEFORE UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION same()")).await;
        let mut running = Vec::new();
        for _ in 0..4 {
            let db = db.clone();
            running.push(tokio::spawn(async move {
                let mut s = session(&db);
                for _ in 0..8 {
                    let q = format!(
                        "UPDATE {table} SET n = n + (SELECT by FROM step WHERE step.id = {table}.id) \
                         WHERE EXISTS (SELECT 1 FROM step WHERE step.id = {table}.id AND step.by > 0);"
                    );
                    ok(&db, &mut s, &q).await;
                }
            }));
        }
        for r in running {
            r.await.unwrap();
        }
        assert_eq!(one(&db, &mut s, &format!("SELECT string_agg(n::text, ',' ORDER BY id) FROM {table}")).await, "32,160,0", "{table}");
        ok(&db, &mut s, &format!("DELETE FROM {table} WHERE id IN (SELECT id FROM step WHERE by = 5)")).await;
        ok(&db, &mut s, &format!("DELETE FROM {table} WHERE NOT EXISTS (SELECT 1 FROM step WHERE step.id = {table}.id AND by > 0)")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT string_agg(id::text, ',') FROM {table}")).await, "1", "{table}");
    }
}

/// The wait for another block's row is bounded by `lock_timeout` alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_wait_for_a_row_is_lock_timeouts() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut other) = (session(&db), session(&db));
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "INSERT INTO w VALUES (1, 0)").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE UPDATE ON w FOR EACH ROW EXECUTE FUNCTION same()").await;
    ok(&db, &mut other, "BEGIN").await;
    ok(&db, &mut other, "UPDATE w SET n = n + 1 WHERE id = 1").await;
    ok(&db, &mut s, "SET lock_timeout = '200ms'").await;
    let e = super::owner_tests::send(&db, &mut s, "UPDATE w SET n = n + 1 WHERE id = 1").await.expect_err("the row is held");
    assert!(e.contains("55P03") && e.contains("lock timeout"), "{e}");
    ok(&db, &mut s, "SET lock_timeout = 0").await;
    let waiting = {
        let db = db.clone();
        tokio::spawn(async move { ok(&db, &mut s, "UPDATE w SET n = n + 1 WHERE id = 1").await })
    };
    // Past the ten seconds the wait was once cut at.
    tokio::time::sleep(std::time::Duration::from_secs(11)).await;
    ok(&db, &mut other, "COMMIT").await;
    waiting.await.unwrap();
    assert_eq!(one(&db, &mut other, "SELECT n FROM w").await, "2");
}

/// Rows only a UNIQUE of nullable columns names cannot be locked one by one:
/// they are still written, and a routine named like a built-in is the one
/// that is called.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_a_key_to_lock_by_is_written() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE u (a int, b int, n int, note text, UNIQUE (a, b))").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1, 1, 0, NULL), (1, 2, 0, 'x')").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE UPDATE ON u FOR EACH ROW EXECUTE FUNCTION same()").await;
    ok(&db, &mut s, "UPDATE u SET n = n + 1, note = 'y'").await;
    ok(&db, &mut s, "UPDATE u SET n = n + 1 WHERE b = 2").await;
    assert_eq!(one(&db, &mut s, "SELECT string_agg(n::text || note, ',' ORDER BY b) FROM u").await, "1y,2y");
}

/// A trigger that changes nothing, on `table`.
async fn passing_trigger(db: &Arc<Database>, s: &mut Session, table: &str) {
    ok(db, s, "CREATE OR REPLACE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN COALESCE(NEW, OLD); END $$").await;
    ok(db, s, &format!("CREATE TRIGGER pass_{table} BEFORE UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION pass()")).await;
}

fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => super::Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => super::Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// Row security on `table` under `USING (using)`, and a role `u` that may do
/// everything the policy lets it.
async fn held_table(db: &Arc<Database>, s: &mut Session, table: &str, using: &str) {
    ok(db, s, "CREATE ROLE u LOGIN PASSWORD 'pw'").await;
    ok(db, s, &format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO u")).await;
    ok(db, s, &format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")).await;
    ok(db, s, &format!("CREATE POLICY p ON {table} USING ({using})")).await;
}

async fn cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    pg_rows(db, s, sql)
        .await
        .into_iter()
        .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
        .collect()
}

/// A partial key's values are shared by rows outside it: a hidden row is not
/// written by the key of a visible one, under an alias or without.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partial_key_names_no_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE d (slug text NOT NULL, org int, gone bool)").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX d_slug ON d (slug) WHERE NOT gone").await;
    ok(&db, &mut s, "INSERT INTO d VALUES ('a', 1, false), ('a', 2, true), ('b', 1, false)").await;
    held_table(&db, &mut s, "d", "org = 1").await;
    ok(&db, &mut s, "CREATE TABLE src (slug text)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES ('a')").await;
    ok(&db, &mut s, "GRANT SELECT ON src TO u").await;
    act_as(&mut s, Some("u"));
    // A joined write names its rows by their place, not by the key.
    for join in ["DELETE FROM d USING src WHERE src.slug = d.slug", "DELETE FROM d AS x USING src WHERE src.slug = x.slug"] {
        ok(&db, &mut s, join).await;
        act_as(&mut s, None);
        assert_eq!(cells(&db, &mut s, "SELECT slug, org, gone FROM d ORDER BY org").await, ["b|1|f", "a|2|t"], "{join}");
        ok(&db, &mut s, "INSERT INTO d VALUES ('a', 1, false)").await;
        act_as(&mut s, Some("u"));
    }
    ok(&db, &mut s, "UPDATE d SET gone = true WHERE slug = 'b'").await;
    ok(&db, &mut s, "DELETE FROM d AS x WHERE x.slug = 'a'").await;
    act_as(&mut s, None);
    assert_eq!(cells(&db, &mut s, "SELECT slug, org, gone FROM d ORDER BY org").await, ["b|1|t", "a|2|t"]);
}

/// An alias a policy's subquery uses too does not take the row's name there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alias_does_not_capture_the_policys_names() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE docs (id int PRIMARY KEY, team int, body text)").await;
    ok(&db, &mut s, "INSERT INTO docs VALUES (1, 1, 'x'), (2, 2, 'x'), (3, 1, 'x')").await;
    ok(&db, &mut s, "CREATE TABLE members (team int, who text)").await;
    ok(&db, &mut s, "INSERT INTO members VALUES (1, 'u')").await;
    held_table(&db, &mut s, "docs", "EXISTS (SELECT 1 FROM members m WHERE m.team = docs.team AND m.who = current_user)").await;
    ok(&db, &mut s, "GRANT SELECT ON members TO u").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, "UPDATE docs AS m SET body = 'm' WHERE m.id > 0").await;
    ok(&db, &mut s, "UPDATE docs AS q SET body = q.body || 'q'").await;
    ok(&db, &mut s, "DELETE FROM docs AS m WHERE m.id >= 2").await;
    act_as(&mut s, None);
    assert_eq!(cells(&db, &mut s, "SELECT id, body FROM docs ORDER BY id").await, ["1|mq", "2|x"]);
}

/// Rows with NULL in the only key are written, by an aliased write too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_with_null_in_the_key_are_written() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE one (email text, n int, UNIQUE (email))").await;
    ok(&db, &mut s, "INSERT INTO one VALUES ('a', 0), (NULL, 0), (NULL, 1), (NULL, 1)").await;
    passing_trigger(&db, &mut s, "one").await;
    // The second row takes the values the others are read with.
    assert_eq!(ok(&db, &mut s, "UPDATE one SET n = n + 1 RETURNING n").await, 4);
    assert_eq!(cells(&db, &mut s, "SELECT email, n FROM one ORDER BY email, n").await, ["a|1", "NULL|1", "NULL|2", "NULL|2"]);
    assert_eq!(ok(&db, &mut s, "UPDATE one SET n = n + 1 WHERE n IN (SELECT 2) RETURNING n").await, 2);
    ok(&db, &mut s, "DELETE FROM one WHERE n = 3").await;
    assert_eq!(cells(&db, &mut s, "SELECT email, n FROM one ORDER BY email, n").await, ["a|1", "NULL|1"]);

    ok(&db, &mut s, "CREATE TABLE two (a int, b int, f double precision, j jsonb, UNIQUE (a, b))").await;
    ok(&db, &mut s, r#"INSERT INTO two VALUES (1, 1, 0.1, '{"k": 1}'), (1, NULL, 0.1, '{"k": 2}'), (1, NULL, 0.3, NULL)"#).await;
    passing_trigger(&db, &mut s, "two").await;
    assert_eq!(ok(&db, &mut s, "UPDATE two SET f = f + 1 RETURNING f").await, 3);
    ok(&db, &mut s, r#"DELETE FROM two WHERE j = '{"k": 2}'"#).await;
    assert_eq!(cells(&db, &mut s, "SELECT b, f FROM two ORDER BY f").await, ["1|1.1", "NULL|1.3"]);

    // Locked and written by one key, whichever is declared first.
    ok(&db, &mut s, "CREATE TABLE m (a int, b int, c int, d int, n int, UNIQUE (c, d), PRIMARY KEY (a, b))").await;
    ok(&db, &mut s, "INSERT INTO m VALUES (1, 1, NULL, NULL, 0), (1, 2, NULL, NULL, 0)").await;
    passing_trigger(&db, &mut s, "m").await;
    ok(&db, &mut s, "CREATE TABLE added (a int, x int)").await;
    ok(&db, &mut s, "INSERT INTO added VALUES (1, 5)").await;
    ok(&db, &mut s, "UPDATE m SET n = added.x FROM added WHERE added.a = m.a").await;
    ok(&db, &mut s, "UPDATE m SET n = n + 1 WHERE a = 1 AND b = 1").await;
    assert_eq!(cells(&db, &mut s, "SELECT n FROM m ORDER BY b").await, ["6", "5"]);

    ok(&db, &mut s, "CREATE TABLE l (u int, owner text, UNIQUE (u))").await;
    ok(&db, &mut s, "INSERT INTO l VALUES (NULL, 'u'), (NULL, 'v')").await;
    held_table(&db, &mut s, "l", "owner = current_user").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, "UPDATE l AS x SET u = 7 WHERE x.owner = 'u'").await;
    ok(&db, &mut s, "UPDATE l AS x SET u = NULL").await;
    ok(&db, &mut s, "DELETE FROM l AS x WHERE x.owner IS NOT NULL").await;
    act_as(&mut s, None);
    assert_eq!(cells(&db, &mut s, "SELECT owner FROM l").await, ["v"]);
}

/// A condition that picks its row is decided once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_picked_row_is_the_one_written() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE jobs (id int PRIMARY KEY, state text)").await;
    ok(&db, &mut s, "INSERT INTO jobs SELECT g, 'new' FROM generate_series(1, 60) g").await;
    passing_trigger(&db, &mut s, "jobs").await;
    for _ in 0..10 {
        assert_eq!(ok(&db, &mut s, "DELETE FROM jobs WHERE id IN (SELECT id FROM jobs ORDER BY random() LIMIT 1) RETURNING id").await, 1);
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM jobs").await, "50");
    // Workers claiming while claims are rolled back: each claims a job of its own.
    let mut running = Vec::new();
    for worker in 0..5 {
        let db = db.clone();
        running.push(tokio::spawn(async move {
            let mut s = session(&db);
            let claim = "UPDATE jobs SET state = 'run' WHERE id = (SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 1 \
                         FOR UPDATE SKIP LOCKED) RETURNING id";
            let mut claimed = Vec::new();
            for n in 0..6 {
                if (n + worker) % 3 == 0 {
                    ok(&db, &mut s, "BEGIN").await;
                    ok(&db, &mut s, claim).await;
                    ok(&db, &mut s, "ROLLBACK").await;
                }
                let got = cells(&db, &mut s, claim).await;
                assert_eq!(got.len(), 1, "a job is free");
                claimed.extend(got);
            }
            claimed
        }));
    }
    let mut claimed = Vec::new();
    for r in running {
        claimed.extend(r.await.unwrap());
    }
    claimed.sort();
    claimed.dedup();
    assert_eq!(claimed.len(), 30, "no job claimed twice");
}

/// A row whose key changed while its lock was waited for is followed; one
/// that no longer meets the condition is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_changed_behind_the_lock_is_read_again() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut other) = (session(&db), session(&db));
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, grp text, n int)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 'x', 0), (2, 'x', 0), (3, 'x', 0)").await;
    ok(&db, &mut s, "CREATE TABLE grps (g text PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO grps VALUES ('x')").await;
    passing_trigger(&db, &mut s, "t").await;
    for q in ["UPDATE t SET n = n + 1 WHERE grp IN (SELECT g FROM grps)", "UPDATE t SET n = t.n + 1 FROM grps WHERE grp = g"] {
        ok(&db, &mut other, "BEGIN").await;
        ok(&db, &mut other, "UPDATE t SET id = id + 10 WHERE id % 10 = 1").await;
        ok(&db, &mut other, "UPDATE t SET grp = 'y' WHERE id = 2").await;
        ok(&db, &mut other, "UPDATE t SET n = n + 5 WHERE id = 3").await;
        let waiting = {
            let db = db.clone();
            tokio::spawn(async move {
                let mut s = session(&db);
                ok(&db, &mut s, q).await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        ok(&db, &mut other, "COMMIT").await;
        waiting.await.unwrap();
    }
    assert_eq!(cells(&db, &mut s, "SELECT id, grp, n FROM t ORDER BY id").await, ["2|y|0", "3|x|12", "21|x|2"]);

    // A pinned snapshot cannot follow it: 40001.
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(&db, &mut s, "SELECT * FROM t").await;
    ok(&db, &mut other, "UPDATE t SET n = n + 1 WHERE id = 3").await;
    let e = send(&db, &mut s, "UPDATE t SET n = n + 1 WHERE grp IN (SELECT g FROM grps)").await.expect_err("changed since");
    assert!(e.contains("40001"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
}

/// Many sessions, every shape of `n = n + 1` over several rows, some naming
/// them in the other order: nothing lost, no deadlock, no 40001.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_increment_is_lost_in_any_shape() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE c (id int PRIMARY KEY, org int, n int)").await;
    ok(&db, &mut s, "INSERT INTO c VALUES (1, 1, 0), (2, 1, 0), (10, 1, 0), (11, 2, 0)").await;
    ok(&db, &mut s, "CREATE TABLE step (id int PRIMARY KEY, by int)").await;
    ok(&db, &mut s, "INSERT INTO step VALUES (1, 1), (2, 1), (10, 1), (11, 1)").await;
    held_table(&db, &mut s, "c", "org = 1").await;
    ok(&db, &mut s, "GRANT SELECT ON step TO u").await;
    passing_trigger(&db, &mut s, "c").await;
    const SHAPES: [&str; 5] = [
        "UPDATE c SET n = n + 1",
        "UPDATE c AS x SET n = x.n + 1 WHERE x.id IN (10, 2, 1)",
        "UPDATE c SET n = c.n + step.by FROM step WHERE step.id = c.id",
        "UPDATE c SET n = c.n + s.by FROM(SELECT id, by FROM step ORDER BY id DESC) s WHERE s.id = c.id",
        "UPDATE c SET n = n + (SELECT by FROM step WHERE step.id = c.id)",
    ];
    let mut running = Vec::new();
    for worker in 0..5usize {
        let db = db.clone();
        running.push(tokio::spawn(async move {
            let mut s = session(&db);
            act_as(&mut s, Some("u"));
            for n in 0..10 {
                ok(&db, &mut s, SHAPES[(worker + n) % SHAPES.len()]).await;
            }
        }));
    }
    for r in running {
        r.await.unwrap();
    }
    assert_eq!(cells(&db, &mut s, "SELECT n FROM c ORDER BY id").await, ["50", "50", "50", "0"]);
}

/// An UPDATE of a whole table goes through while other sessions insert.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inserts_do_not_fail_a_wide_update() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "INSERT INTO w SELECT g, 0 FROM generate_series(1, 300) g").await;
    passing_trigger(&db, &mut s, "w").await;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let inserting = {
        let (db, stop) = (db.clone(), stop.clone());
        tokio::spawn(async move {
            let mut s = session(&db);
            let mut id = 1000;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                ok(&db, &mut s, &format!("INSERT INTO w VALUES ({id}, 0)")).await;
                id += 1;
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        })
    };
    for _ in 0..3 {
        ok(&db, &mut s, "UPDATE w SET n = n + 1").await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    inserting.await.unwrap();
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM w WHERE id <= 300 AND n = 3").await, "300");
}

/// Without a key to lock by, a change behind the read is reported, for a
/// float, a DELETE and a column only the WHERE reads alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_no_lock_could_stop_is_reported() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut other) = (session(&db), session(&db));
    ok(&db, &mut s, "CREATE TABLE u (a int, b int, f double precision, state text, UNIQUE (a, b))").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1, 1, 0, 'old')").await;
    passing_trigger(&db, &mut s, "u").await;
    for (first, second) in [
        ("UPDATE u SET f = f + 1", "UPDATE u SET f = f + 1"),
        ("UPDATE u SET state = 'kept'", "DELETE FROM u WHERE state = 'old'"),
        ("UPDATE u SET state = 'again'", "UPDATE u SET f = 9 WHERE state = 'kept'"),
    ] {
        ok(&db, &mut other, "BEGIN").await;
        ok(&db, &mut other, first).await;
        let waiting = {
            let db = db.clone();
            tokio::spawn(async move {
                let mut s = session(&db);
                send(&db, &mut s, second).await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        ok(&db, &mut other, "COMMIT").await;
        let e = waiting.await.unwrap().expect_err(second);
        assert!(e.contains("40001"), "{second}: {e}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT f, state FROM u").await, ["1|again"]);
}

/// Spellings of a write PostgreSQL takes: ONLY, `*`, a parenthesis straight
/// after FROM, quoted names, DEFAULT; and what RETURNING may name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_as_it_may_be_spelled() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE SEQUENCE sq START 100").await;
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, v int DEFAULT 7, status text DEFAULT 'new', on_ bool DEFAULT true, q int DEFAULT nextval('sq'))").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 1, 'a', false, 1), (2, 2, 'b', false, 2)").await;
    passing_trigger(&db, &mut s, "t").await;
    ok(&db, &mut s, "UPDATE ONLY t SET v = 10 WHERE id = 1").await;
    ok(&db, &mut s, "UPDATE t * SET v = v + 1 WHERE id = 1").await;
    ok(&db, &mut s, "UPDATE ONLY t AS x SET v = x.v + 1 WHERE x.id = 1").await;
    assert_eq!(cells(&db, &mut s, "SELECT v FROM t ORDER BY id").await, ["12", "2"]);
    assert_eq!(
        cells(&db, &mut s, "UPDATE t SET v = s.x FROM(SELECT 1 AS id, 2 AS x) s WHERE s.id = t.id RETURNING t.id, old.v, new.v, v").await,
        ["1|12|2|2"]
    );
    assert_eq!(
        cells(&db, &mut s, r#"UPDATE "t" SET "v" = "s"."x" FROM (SELECT 1 AS id, 3 AS x) "s" WHERE "s"."id" = "t"."id" RETURNING "t"."id""#).await,
        ["1"]
    );
    // The other relation's columns too, as PostgreSQL gives them.
    assert_eq!(
        cells(&db, &mut s, "UPDATE t SET v = s.x FROM (SELECT 1 AS id, 3 AS x) s WHERE s.id = t.id RETURNING s.x").await,
        ["3"]
    );
    ok(&db, &mut s, "UPDATE t SET v = DEFAULT, status = DEFAULT, on_ = DEFAULT, q = DEFAULT").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, v, status, on_ FROM t ORDER BY id").await, ["1|7|new|t", "2|7|new|t"]);
    assert_eq!(cells(&db, &mut s, "SELECT q FROM t ORDER BY q").await, ["100", "101"], "each row draws its own");
    ok(&db, &mut s, "UPDATE t SET q = id").await;
    assert_eq!(cells(&db, &mut s, "UPDATE t AS x SET v = 8 WHERE id = 1 RETURNING old.*, x.v + old.v").await, ["1|7|new|t|1|15"]);
    assert_eq!(cells(&db, &mut s, "DELETE FROM t WHERE id = 1 RETURNING id, old.v, new.v").await, ["1|8|NULL"]);
    for (sql, code) in [
        ("UPDATE t SET v = 1 WHERE id = 2 RETURNING nosuch.v", "42P01"),
        ("UPDATE t AS x SET v = 1 WHERE id = 2 RETURNING t.v", "42P01"),
        ("UPDATE t SET nosuch = 1 WHERE id = 2", "42703"),
    ] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains(code), "{sql}: {e}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT id, v FROM t").await, ["2|7"]);
}

/// A role that may delete and not update deletes through a trigger: the row
/// lock is the write's own, not a client's `FOR UPDATE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_does_not_need_the_update_privilege() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)").await;
    passing_trigger(&db, &mut s, "t").await;
    ok(&db, &mut s, "CREATE ROLE u LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "GRANT SELECT, DELETE ON t TO u").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, "DELETE FROM t WHERE id = 1").await;
    ok(&db, &mut s, "DELETE FROM t WHERE n IN (SELECT 2)").await;
    for sql in ["UPDATE t SET n = 0", "SELECT * FROM t FOR UPDATE"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    assert_eq!(cells(&db, &mut s, "SELECT id, n FROM t").await, ["3|3"]);
}

/// A key on an expression names no row by a column that can be read, and a
/// MERGE still writes a table whose one key may hold NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_that_is_no_plain_column_is_not_written_by() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE x (name text NOT NULL, n int)").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX x_name ON x (lower(name))").await;
    ok(&db, &mut s, "INSERT INTO x VALUES ('A', 1), ('b', 2)").await;
    passing_trigger(&db, &mut s, "x").await;
    ok(&db, &mut s, "UPDATE x SET n = n + 1").await;
    assert_eq!(cells(&db, &mut s, "SELECT name, n FROM x ORDER BY n").await, ["A|2", "b|3"]);

    ok(&db, &mut s, "CREATE TABLE m (email text, n int, UNIQUE (email))").await;
    ok(&db, &mut s, "INSERT INTO m VALUES ('a', 1), ('b', 2)").await;
    ok(
        &db,
        &mut s,
        "MERGE INTO m USING (SELECT 'a' AS email, 5 AS n) s ON m.email = s.email WHEN MATCHED THEN UPDATE SET n = s.n",
    )
    .await;
    assert_eq!(cells(&db, &mut s, "SELECT email, n FROM m ORDER BY email").await, ["a|5", "b|2"]);
}

/// A trigger function that writes each firing to `lg`, `NEW` and `OLD` kept
/// as they are.
async fn logging(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE lg (n serial PRIMARY KEY, m text)").await;
    ok(
        db,
        s,
        "CREATE FUNCTION lgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO lg (m) VALUES (TG_WHEN || ' ' || TG_OP || ' ' || TG_TABLE_NAME); RETURN COALESCE(NEW, OLD); END $$",
    )
    .await;
}

/// What `lg` holds, in order; emptied for the next.
async fn logged(db: &Arc<Database>, s: &mut Session) -> Vec<String> {
    let all = cells(db, s, "SELECT m FROM lg ORDER BY n").await;
    ok(db, s, "DELETE FROM lg").await;
    all
}

/// A foreign key's action is a statement on the child, whose triggers fire,
/// in PostgreSQL's order; one that raises takes the parent's write back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cascade_fires_the_childs_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE p (id int PRIMARY KEY, v text)").await;
    // `mid` has no trigger: the engine cascades through it to `c`.
    ok(&db, &mut s, "CREATE TABLE mid (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE)").await;
    ok(&db, &mut s, "CREATE TABLE c (id int PRIMARY KEY, mid_id int REFERENCES mid (id) ON DELETE CASCADE, pid int REFERENCES p (id) ON DELETE SET NULL ON UPDATE CASCADE)").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;
    ok(&db, &mut s, "INSERT INTO mid VALUES (10, 1)").await;
    ok(&db, &mut s, "INSERT INTO c VALUES (100, 10, NULL), (200, NULL, 2), (300, NULL, 3)").await;
    ok(&db, &mut s, "CREATE TRIGGER b BEFORE UPDATE OR DELETE ON c FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER UPDATE OR DELETE ON c FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "UPDATE p SET v = 'z' WHERE id = 2").await;
    assert!(logged(&db, &mut s).await.is_empty(), "no key moved");
    ok(&db, &mut s, "UPDATE p SET id = 20 WHERE id = 2").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE UPDATE c", "AFTER UPDATE c"]);
    assert_eq!(cells(&db, &mut s, "DELETE FROM p WHERE id = 1 RETURNING id, v").await, ["1|a"]);
    assert_eq!(logged(&db, &mut s).await, ["BEFORE DELETE c", "AFTER DELETE c"]);
    ok(&db, &mut s, "DELETE FROM p WHERE id = 20").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE UPDATE c", "AFTER UPDATE c"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, pid FROM c ORDER BY id").await, ["200|NULL", "300|3"]);

    ok(&db, &mut s, "CREATE FUNCTION no() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'guarded'; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER g BEFORE UPDATE OR DELETE ON c FOR EACH ROW EXECUTE FUNCTION no()").await;
    for sql in ["DELETE FROM p WHERE id = 3", "UPDATE p SET id = 30 WHERE id = 3"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("guarded") && e.contains("P0001"), "{sql}: {e}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT p.id, c.id FROM p JOIN c ON c.pid = p.id").await, ["3|300"]);

    // A row a trigger keeps stays, and references nothing.
    ok(&db, &mut s, "DROP TRIGGER g ON c").await;
    ok(&db, &mut s, "CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER k BEFORE UPDATE OR DELETE ON c FOR EACH ROW EXECUTE FUNCTION keep()").await;
    ok(&db, &mut s, "UPDATE p SET id = 30 WHERE id = 3").await;
    assert_eq!(cells(&db, &mut s, "SELECT p.id, c.pid FROM p, c WHERE c.id = 300").await, ["30|3"]);
    ok(&db, &mut s, "INSERT INTO p VALUES (3, 'c')").await;
    ok(&db, &mut s, "DELETE FROM p").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, pid FROM c WHERE id = 300").await, ["300|3"]);
    // `SET DEFAULT` asks again, as its value may be the key that goes.
    ok(&db, &mut s, "INSERT INTO p VALUES (3, 'c')").await;
    ok(&db, &mut s, "CREATE TABLE sd (id int PRIMARY KEY, pid int DEFAULT 3 REFERENCES p (id) ON DELETE SET DEFAULT)").await;
    ok(&db, &mut s, "INSERT INTO sd VALUES (1, 3)").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER UPDATE ON sd FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    let e = send(&db, &mut s, "DELETE FROM p WHERE id = 3").await.expect_err("the default is gone");
    assert!(e.contains("23503"), "{e}");
}

/// A key of several columns, and one of a table onto itself, whose rows are
/// each deleted once with the triggers fired once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cascades_of_a_composite_key_and_onto_the_table_itself() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE p (a int, b text, PRIMARY KEY (a, b))").await;
    ok(&db, &mut s, "CREATE TABLE c (id int PRIMARY KEY, a int, b text, FOREIGN KEY (a, b) REFERENCES p (a, b) ON DELETE CASCADE ON UPDATE CASCADE)").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (1, 'x'), (1, 'y'), (2, 'x')").await;
    ok(&db, &mut s, "INSERT INTO c VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'x')").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER UPDATE OR DELETE ON c FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "UPDATE p SET a = a + 10 WHERE a = 1").await;
    assert_eq!(logged(&db, &mut s).await, ["AFTER UPDATE c", "AFTER UPDATE c"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, a, b FROM c ORDER BY id").await, ["1|11|x", "2|11|y", "3|2|x"]);
    ok(&db, &mut s, "DELETE FROM p WHERE b = 'x'").await;
    assert_eq!(logged(&db, &mut s).await, ["AFTER DELETE c", "AFTER DELETE c"]);
    assert_eq!(cells(&db, &mut s, "SELECT id FROM c").await, ["2"]);

    ok(&db, &mut s, "CREATE TABLE tree (id int PRIMARY KEY, up int REFERENCES tree (id) ON DELETE CASCADE)").await;
    ok(&db, &mut s, "INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2), (4, NULL)").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER DELETE ON tree FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "DELETE FROM tree WHERE id IN (1, 2)").await;
    assert_eq!(logged(&db, &mut s).await.len(), 3);
    assert_eq!(cells(&db, &mut s, "SELECT id FROM tree").await, ["4"]);
}

/// Every table a TRUNCATE empties fires, however it is named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_truncate_fires_for_each_table_it_empties() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE p (id int PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id))").await;
    ok(&db, &mut s, "CREATE TABLE other (id int PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER TRUNCATE ON p FOR EACH STATEMENT EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "CREATE TRIGGER b BEFORE TRUNCATE ON c FOR EACH STATEMENT EXECUTE FUNCTION lgf()").await;
    for sql in ["TRUNCATE ONLY p CASCADE", "TRUNCATE TABLE other, p, c", "TRUNCATE TABLE ONLY c,p", "truncate other,p cascade;"] {
        ok(&db, &mut s, "INSERT INTO p VALUES (1)").await;
        ok(&db, &mut s, "INSERT INTO c VALUES (1, 1)").await;
        ok(&db, &mut s, sql).await;
        assert_eq!(logged(&db, &mut s).await, ["BEFORE TRUNCATE c", "AFTER TRUNCATE p"], "{sql}");
        assert_eq!(one(&db, &mut s, "SELECT (SELECT count(*) FROM p) + (SELECT count(*) FROM c)").await, "0", "{sql}");
    }
    ok(&db, &mut s, "TRUNCATE other").await;
    assert!(logged(&db, &mut s).await.is_empty());

    // Each of them needs the privilege, those CASCADE reaches too.
    ok(&db, &mut s, "CREATE ROLE u LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "GRANT TRUNCATE ON p TO u").await;
    act_as(&mut s, Some("u"));
    for sql in ["TRUNCATE p,other", "TRUNCATE p CASCADE", "TRUNCATE other"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("42501"), "{sql}: {e}");
    }
}

/// Writes in a WITH, and the statement after it, fire as any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_in_a_with_fire() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n text, b bool)").await;
    ok(&db, &mut s, "CREATE TABLE plain (id int, n text)").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE INSERT OR UPDATE OR DELETE ON w FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    assert_eq!(cells(&db, &mut s, "WITH s AS (SELECT 1 AS id) INSERT INTO w SELECT id, 'a', NULL FROM s RETURNING id, n").await, ["1|a"]);
    assert_eq!(logged(&db, &mut s).await, ["BEFORE INSERT w"]);
    assert_eq!(
        cells(&db, &mut s, "WITH i AS (INSERT INTO w VALUES (2, 'it''s', true) RETURNING id, n) INSERT INTO plain SELECT * FROM i RETURNING id, n").await,
        ["2|it's"]
    );
    assert_eq!(logged(&db, &mut s).await, ["BEFORE INSERT w"]);
    // What the first took is what the second is told, a column of NULLs with
    // its type.
    assert_eq!(
        cells(&db, &mut s, "WITH u (k, was) AS (UPDATE w SET n = 'z' WHERE id = 1 RETURNING id, b) SELECT k + 1 FROM u WHERE was IS NULL").await,
        ["2"]
    );
    assert_eq!(logged(&db, &mut s).await, ["BEFORE UPDATE w"]);
    assert_eq!(cells(&db, &mut s, "WITH d AS (DELETE FROM w WHERE id = 99 RETURNING id) SELECT count(*) FROM d WHERE id > 0").await, ["0"]);
    ok(&db, &mut s, "WITH gone AS (DELETE FROM plain RETURNING id) DELETE FROM w USING gone WHERE w.id = gone.id").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE DELETE w"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, n FROM w").await, ["1|z"]);
    // All of it or none.
    let e = send(&db, &mut s, "WITH i AS (INSERT INTO w VALUES (5, 'x', true) RETURNING id) INSERT INTO w SELECT id, 'y', true FROM i")
        .await
        .expect_err("the key is taken");
    assert!(e.contains("23505"), "{e}");
    assert_eq!(cells(&db, &mut s, "SELECT id FROM w").await, ["1"]);
}

/// A BEFORE INSERT trigger sees the row it is given: defaults, serial and
/// identity values, each number taken once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_before_insert_trigger_sees_the_defaults() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(
        &db,
        &mut s,
        "CREATE TABLE d (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, qty int DEFAULT 5, b bool DEFAULT true, \
         made timestamptz DEFAULT now(), n text, seen text)",
    )
    .await;
    ok(
        &db,
        &mut s,
        "CREATE FUNCTION up() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         NEW.seen := NEW.id::text || ' ' || NEW.qty::text || ' ' || NEW.b::text; NEW.qty := NEW.qty + 1; RETURN NEW; END $$",
    )
    .await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE INSERT ON d FOR EACH ROW EXECUTE FUNCTION up()").await;
    ok(&db, &mut s, "SET TIME ZONE 'America/New_York'").await;
    assert_eq!(cells(&db, &mut s, "INSERT INTO d DEFAULT VALUES RETURNING id, qty, b, seen").await, ["1|6|t|1 5 true"]);
    assert_eq!(
        cells(&db, &mut s, "INSERT INTO d (n, qty) VALUES ('x', DEFAULT), ('y', 1) RETURNING id, qty, n").await,
        ["2|6|x", "3|2|y"]
    );
    // A counter not known any more, as after a crash, goes on past the ids
    // written ahead, as PostgreSQL's does.
    crate::core::rql::sequence::forget(db.id, &[crate::core::rql::sequence::sequence_name("d", "id")]);
    ok(&db, &mut s, "UPDATE d SET n = 'z' WHERE id = 3").await;
    assert_eq!(cells(&db, &mut s, "INSERT INTO d (n) VALUES ('w') RETURNING id, seen").await, ["34|34 5 true"]);
    ok(&db, &mut s, "DELETE FROM d WHERE id = 34").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM d WHERE made BETWEEN now() - interval '1 hour' AND now() + interval '1 hour'").await, "3");
    assert_eq!(cells(&db, &mut s, "INSERT INTO d (id) OVERRIDING SYSTEM VALUE VALUES (9) RETURNING id").await, ["9"]);
    assert_eq!(cells(&db, &mut s, "INSERT INTO d (id) OVERRIDING USER VALUE VALUES (99) RETURNING id").await, ["35"]);
    for sql in ["INSERT INTO d (id) VALUES (9)", "INSERT INTO d (id) SELECT 3", "UPDATE d SET id = 1"] {
        if sql.starts_with("UPDATE") {
            passing_trigger(&db, &mut s, "d").await;
        }
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("428C9"), "{sql}: {e}");
    }
}

/// What a trigger makes of a generated column counts for nothing, and a
/// boolean it sets is read as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generated_column_and_a_boolean_set_by_a_trigger() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE g (id int PRIMARY KEY, q int, twice int GENERATED ALWAYS AS (q * 2) STORED, bo bool, say text)").await;
    ok(
        &db,
        &mut s,
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.twice := 7; NEW.bo := NEW.say; RETURN NEW; END $$",
    )
    .await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE INSERT OR UPDATE ON g FOR EACH ROW EXECUTE FUNCTION f()").await;
    assert_eq!(cells(&db, &mut s, "INSERT INTO g (id, q, say) VALUES (1, 4, 'yes') RETURNING twice, bo").await, ["8|t"]);
    assert_eq!(cells(&db, &mut s, "UPDATE g SET q = 5, twice = DEFAULT, say = 'off' RETURNING twice, bo").await, ["10|f"]);
    let e = send(&db, &mut s, "UPDATE g SET say = 'maybe'").await.expect_err("no boolean");
    assert!(e.contains("22P02"), "{e}");
    for sql in ["UPDATE g SET twice = 1", "INSERT INTO g (id, twice) VALUES (2, 1)"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("428C9"), "{sql}: {e}");
    }
}

/// UPDATE on one column is enough to update it where a trigger reads the
/// row, and to lock it; and only who may run a function makes a trigger of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_grant_and_execute_on_a_trigger_function() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, n int, secret int)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 1, 1)").await;
    passing_trigger(&db, &mut s, "t").await;
    ok(&db, &mut s, "CREATE ROLE u LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "GRANT SELECT (id, n), UPDATE (n), TRIGGER ON t TO u").await;
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION pass() FROM PUBLIC").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, "UPDATE t SET n = n + 1 WHERE id = 1").await;
    ok(&db, &mut s, "SELECT id FROM t WHERE id = 1 FOR UPDATE").await;
    for sql in ["UPDATE t SET secret = 2 WHERE id = 1", "SELECT secret FROM t FOR UPDATE", "UPDATE t SET n = secret WHERE id = 1"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("42501"), "{sql}: {e}");
    }
    let make = "CREATE TRIGGER mine BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION pass()";
    let e = send(&db, &mut s, make).await.expect_err(make);
    assert!(e.contains("42501") && e.contains("permission denied for function pass"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION pass() TO u").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, make).await;
    act_as(&mut s, None);
    assert_eq!(cells(&db, &mut s, "SELECT n, secret FROM t").await, ["2|1"]);
}

/// Triggers on `table`, before and after `events`, once a statement.
async fn statement_triggers(db: &Arc<Database>, s: &mut Session, table: &str, events: &str) {
    for timing in ["BEFORE", "AFTER"] {
        let sql = format!("CREATE TRIGGER st_{timing} {timing} {events} ON {table} FOR EACH STATEMENT EXECUTE FUNCTION lgf()");
        ok(db, s, &sql).await;
    }
}

/// A table's statement triggers fire once for a client's statement, however
/// many of its rows, keys and parts reach the table. The answers are
/// PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statement_triggers_fire_once_a_statement() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE p (id int PRIMARY KEY, v text)").await;
    ok(&db, &mut s, "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE)").await;
    ok(&db, &mut s, "CREATE TABLE g (id int PRIMARY KEY, cid int REFERENCES c (id) ON DELETE CASCADE)").await;
    for i in 1..=9 {
        ok(&db, &mut s, &format!("INSERT INTO p VALUES ({i}, 'x')")).await;
        ok(&db, &mut s, &format!("INSERT INTO c VALUES ({i}0, {i})")).await;
        ok(&db, &mut s, &format!("INSERT INTO g VALUES ({i}00, {i}0)")).await;
    }
    // A row trigger of the parent: it is written row by row.
    passing_trigger(&db, &mut s, "p").await;
    statement_triggers(&db, &mut s, "p", "INSERT OR UPDATE OR DELETE").await;
    statement_triggers(&db, &mut s, "c", "UPDATE OR DELETE").await;

    ok(&db, &mut s, "UPDATE p SET id = id + 100 WHERE id IN (4, 5)").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE UPDATE p", "BEFORE UPDATE c", "AFTER UPDATE p", "AFTER UPDATE c"]);
    ok(&db, &mut s, "UPDATE p SET v = 'y'").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE UPDATE p", "AFTER UPDATE p"]);
    ok(&db, &mut s, "DELETE FROM p WHERE id = 999").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE DELETE p", "AFTER DELETE p"]);

    // Two levels down: the `BEFORE` of `g` comes when an action reaches it.
    statement_triggers(&db, &mut s, "g", "DELETE").await;
    ok(&db, &mut s, "DELETE FROM p WHERE id IN (1, 2, 3)").await;
    assert_eq!(
        logged(&db, &mut s).await,
        ["BEFORE DELETE p", "BEFORE DELETE c", "AFTER DELETE p", "BEFORE DELETE g", "AFTER DELETE c", "AFTER DELETE g"]
    );

    // The parts of a WITH are one statement.
    let with = "WITH a AS (DELETE FROM p WHERE id = 6 RETURNING id), b AS (DELETE FROM c WHERE id = 70 RETURNING id) \
                DELETE FROM p WHERE id = 8 RETURNING id";
    assert_eq!(cells(&db, &mut s, with).await, ["8"]);
    assert_eq!(
        logged(&db, &mut s).await,
        ["BEFORE DELETE p", "BEFORE DELETE c", "BEFORE DELETE g", "AFTER DELETE p", "AFTER DELETE c", "AFTER DELETE g"]
    );
    let left = "SELECT (SELECT count(*) FROM p), (SELECT count(*) FROM c), (SELECT count(*) FROM g)";
    assert_eq!(cells(&db, &mut s, left).await, ["4|3|3"]);

    // What a trigger's body runs are statements of their own.
    ok(&db, &mut s, "CREATE TABLE q (id int)").await;
    ok(&db, &mut s, "CREATE FUNCTION del() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN DELETE FROM g WHERE id = NEW.id; RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER t AFTER INSERT ON q FOR EACH ROW EXECUTE FUNCTION del()").await;
    ok(&db, &mut s, "INSERT INTO q VALUES (900), (901)").await;
    assert_eq!(logged(&db, &mut s).await, ["BEFORE DELETE g", "AFTER DELETE g", "BEFORE DELETE g", "AFTER DELETE g"]);
}

/// An `ON CONFLICT … DO UPDATE` that moves a referenced key fires the
/// child's triggers; one that does not, or that inserts, fires none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_a_referenced_key_fires_the_childs_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE p (id int PRIMARY KEY, v text)").await;
    ok(&db, &mut s, "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON UPDATE CASCADE)").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (1, 'a')").await;
    ok(&db, &mut s, "INSERT INTO c VALUES (1, 1)").await;
    ok(&db, &mut s, "CREATE TRIGGER b BEFORE UPDATE ON c FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER UPDATE ON c FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (1, 'b') ON CONFLICT (id) DO UPDATE SET v = excluded.v").await;
    ok(&db, &mut s, "INSERT INTO p VALUES (7, 'n') ON CONFLICT (id) DO UPDATE SET id = 60").await;
    assert!(logged(&db, &mut s).await.is_empty());
    assert_eq!(
        cells(&db, &mut s, "INSERT INTO p VALUES (1, 'b') ON CONFLICT (id) DO UPDATE SET id = 50 RETURNING id, v").await,
        ["50|b"]
    );
    assert_eq!(logged(&db, &mut s).await, ["BEFORE UPDATE c", "AFTER UPDATE c"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, pid FROM c").await, ["1|50"]);
}

/// A `WITH` around an `INSERT` whose source has one of its own, and writes
/// with a note before them. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_in_a_with_and_a_note_before_a_write() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n text)").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE INSERT OR UPDATE OR DELETE ON w FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    for (sql, expected, fired) in [
        ("WITH x AS (SELECT 1 AS a) INSERT INTO w WITH y AS (SELECT a + 1 AS b FROM x) SELECT b, 'q' FROM y RETURNING id, n", &["2|q"][..], 1),
        // The inner name hides the outer one, which its own body still reads.
        (
            "WITH x AS (SELECT 1 AS a) INSERT INTO w (id, n) WITH x AS (SELECT a + 10 AS a FROM x) SELECT a, 'r' FROM x RETURNING id, n",
            &["11|r"][..],
            1,
        ),
        (
            "WITH x AS (INSERT INTO w VALUES (100, 'k') RETURNING id) INSERT INTO w WITH RECURSIVE r (k) AS (SELECT id FROM x \
             UNION ALL SELECT k + 1 FROM r WHERE k < 102) SELECT k, 'z' FROM r WHERE k > 100 RETURNING id",
            &["101", "102"][..],
            3,
        ),
        ("WITH d AS (/* note */ DELETE FROM w WHERE id = 2 RETURNING id) SELECT * FROM d", &["2"][..], 1),
        (
            "WITH d AS (-- note\n DELETE FROM w WHERE id = 11 RETURNING id) /* and */ INSERT INTO w /* from */ SELECT id + 1, 's' FROM d \
             RETURNING id",
            &["12"][..],
            2,
        ),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, expected, "{sql}");
        assert_eq!(logged(&db, &mut s).await.len(), fired, "{sql}");
    }
}

/// The parts of a `WITH` read what was there when the statement began, and a
/// row two of them change is changed by the first to run: the statement after
/// the `WITH`, then the parts it did not read, the last first. A table with a
/// trigger answers as one without. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_parts_of_a_with_read_what_was_there_when_it_began() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    #[cfg(feature = "columnar")]
    let tables = [("bare", ""), ("fires", ""), ("columns", " USING columnar")];
    #[cfg(not(feature = "columnar"))]
    let tables = [("bare", ""), ("fires", "")];
    for (table, kind) in tables {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id int PRIMARY KEY, n int){kind}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (1, 1), (2, 2), (3, 3)")).await;
        if table == "fires" {
            passing_trigger(&db, &mut s, table).await;
        }
        let rest = "SELECT id, n FROM t ORDER BY id";
        for (sql, expected) in [
            ("WITH u AS (UPDATE t SET n = 10 WHERE id = 1 RETURNING id) SELECT n FROM t WHERE id = 1", Ok(&["1"][..])),
            ("WITH u AS (UPDATE t SET n = 10 WHERE id = 1 RETURNING id, n) SELECT u.n, t.n FROM u JOIN t ON t.id = u.id", Ok(&["10|10"])),
            ("UPDATE t SET n = 1 WHERE id = 1 RETURNING n", Ok(&["1"])),
            ("WITH u AS (UPDATE t SET n = 10 WHERE id = 1 RETURNING id, n) SELECT u.n, t.n FROM u JOIN t ON t.id = u.id", Ok(&["10|1"])),
            ("UPDATE t SET n = 1 WHERE id = 1 RETURNING n", Ok(&["1"])),
            // One row, two parts: the statement's own.
            ("WITH u AS (UPDATE t SET n = n + 1 WHERE id = 1) UPDATE t SET n = n + 100 WHERE id = 1 RETURNING n", Ok(&["101"])),
            // Written with the value it had, it is written all the same.
            ("WITH a AS (UPDATE t SET n = n WHERE id = 2 RETURNING id) UPDATE t SET n = n + 5 FROM a WHERE t.id = 2 RETURNING t.n", Ok(&[])),
            ("WITH a AS (UPDATE t SET n = 7 WHERE id = 2 RETURNING id), b AS (UPDATE t SET n = 8 WHERE id = 2 RETURNING id) SELECT count(*) FROM a, b", Ok(&["0"])),
            (rest, Ok(&["1|101", "2|7", "3|3"])),
            // A new row is no part's to read, but its key is taken.
            ("WITH i AS (INSERT INTO t VALUES (7, 7) RETURNING id) SELECT id FROM i UNION ALL SELECT id FROM t ORDER BY 1", Ok(&["1", "2", "3", "7"])),
            ("WITH i AS (INSERT INTO t VALUES (8, 8) RETURNING id) UPDATE t SET n = 0 FROM i WHERE t.id = i.id RETURNING t.id", Ok(&[])),
            ("WITH i AS (INSERT INTO t VALUES (9, 9) RETURNING id) DELETE FROM t USING i WHERE t.id = i.id RETURNING t.id", Ok(&[])),
            ("DELETE FROM t WHERE id > 7 RETURNING id, n", Ok(&["8|8", "9|9"])),
            ("WITH d AS (DELETE FROM t WHERE id = 3 RETURNING *) INSERT INTO t SELECT id, n + 1 FROM d RETURNING id, n", Ok(&["3|4"])),
            ("WITH d AS (DELETE FROM t WHERE id = 3) INSERT INTO t VALUES (3, 9)", Err("23505")),
            ("WITH i AS (INSERT INTO t VALUES (8, 8) RETURNING id) INSERT INTO t VALUES (8, 9) ON CONFLICT (id) DO UPDATE SET n = excluded.n", Err("23505")),
            (
                "WITH i AS (INSERT INTO t VALUES (8, 8) RETURNING id) INSERT INTO t SELECT id, 9 FROM i ON CONFLICT (id) DO UPDATE SET n = excluded.n",
                Err("21000"),
            ),
            (
                "WITH u AS (UPDATE t SET n = 1 WHERE id = 7 RETURNING id) INSERT INTO t SELECT id, 9 FROM u ON CONFLICT (id) DO UPDATE SET n = excluded.n",
                Err("21000"),
            ),
            (
                "WITH u AS (UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id) INSERT INTO t SELECT id + 9, (SELECT n FROM t WHERE id = 1) FROM u RETURNING id, n",
                Ok(&["10|101"]),
            ),
            ("WITH u AS (UPDATE t SET n = n + 1 WHERE id = 7 RETURNING n) INSERT INTO t VALUES (11, (SELECT u.n + t.n FROM u, t WHERE t.id = 7)) RETURNING n", Ok(&["15"])),
            ("DELETE FROM t WHERE id = 11 RETURNING n", Ok(&["15"])),
            (rest, Ok(&["1|102", "2|7", "3|4", "7|8", "10|101"])),
            ("WITH u AS (UPDATE t SET n = n + 1 RETURNING id) DELETE FROM t USING u WHERE t.id = u.id RETURNING t.id", Ok(&[])),
            ("WITH d AS (DELETE FROM t RETURNING id) SELECT (SELECT count(*) FROM t), (SELECT count(*) FROM d)", Ok(&["5|5"])),
            (rest, Ok(&[])),
        ] {
            let sql = sql.replace(" t ", &format!(" {table} ")).replace(" t.", &format!(" {table}.")).replace(" t)", &format!(" {table})"));
            match expected {
                Ok(rows) => assert_eq!(cells(&db, &mut s, &sql).await, rows, "{sql}"),
                Err(code) => {
                    let e = send(&db, &mut s, &sql).await.expect_err(&sql);
                    assert!(e.contains(code), "{sql}: {e}");
                }
            }
        }
        // In a block it is what the block has written so far, and a savepoint
        // is the client's still.
        for (sql, expected) in [
            ("BEGIN", ""),
            ("INSERT INTO t VALUES (5, 1)", ""),
            ("WITH u AS (UPDATE t SET n = 2 WHERE id = 5 RETURNING id, n) SELECT u.n, t.n FROM u, t WHERE t.id = u.id", "2|1"),
            ("SAVEPOINT a", ""),
            ("WITH u AS (UPDATE t SET n = 3 WHERE id = 5) SELECT n FROM t WHERE id = 5", "2"),
            ("SELECT n FROM t WHERE id = 5", "3"),
            ("ROLLBACK TO a", ""),
            ("SELECT n FROM t WHERE id = 5", "2"),
            ("COMMIT", ""),
            ("BEGIN ISOLATION LEVEL REPEATABLE READ", ""),
            ("WITH u AS (UPDATE t SET n = 4 WHERE id = 5 RETURNING id, n) SELECT u.n, t.n FROM u, t WHERE t.id = u.id", "4|2"),
            ("SELECT n FROM t WHERE id = 5", "4"),
            ("COMMIT", ""),
            ("SELECT n FROM t WHERE id = 5", "4"),
        ] {
            let sql = sql.replace(" t ", &format!(" {table} ")).replace(" t.", &format!(" {table}."));
            if expected.is_empty() {
                ok(&db, &mut s, &sql).await;
            } else {
                assert_eq!(cells(&db, &mut s, &sql).await, [expected], "{sql}");
            }
        }
    }
}

/// The same of a table with no key, whose rows are named by their values.
/// The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_parts_of_a_with_over_a_table_with_no_key() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE k (a int, b int)").await;
    ok(&db, &mut s, "INSERT INTO k VALUES (1, 1), (1, 1), (2, 2)").await;
    let all = "SELECT a, b FROM k ORDER BY a, b";
    for (sql, expected) in [
        ("WITH u AS (UPDATE k SET b = 5 WHERE a = 1 RETURNING b) SELECT u.b, (SELECT sum(b) FROM k) FROM u", &["5|4", "5|4"][..]),
        ("WITH u AS (UPDATE k SET b = 6 WHERE a = 2 RETURNING a) UPDATE k SET b = b + 1 RETURNING a, b", &["1|6", "1|6", "2|3"]),
        (all, &["1|6", "1|6", "2|3"]),
        ("WITH u AS (DELETE FROM k WHERE a = 2 RETURNING a) UPDATE k SET b = (SELECT count(*) FROM k) FROM u WHERE k.a >= 1 RETURNING k.a, k.b", &["1|3", "1|3"]),
        (all, &["1|3", "1|3"]),
    ] {
        let mut got = cells(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got, expected, "{sql}");
    }
}

/// A foreign key is asked, and its action done, once every part has written.
/// The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_parts_of_a_with_and_a_foreign_key() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id int PRIMARY KEY)",
        "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE)",
        "CREATE TABLE r (id int PRIMARY KEY, pid int REFERENCES p (id))",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (1, 1), (2, 2)",
        // The child's row before its parent's.
        "WITH i AS (INSERT INTO c VALUES (3, 3)) INSERT INTO p VALUES (3)",
        "WITH i AS (INSERT INTO p VALUES (4)) INSERT INTO r VALUES (4, 4)",
        // The parent's row before the child's that refuses it.
        "WITH d AS (DELETE FROM p WHERE id = 4) DELETE FROM r WHERE pid = 4",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // The action finds the child with another parent.
    assert_eq!(cells(&db, &mut s, "WITH d AS (DELETE FROM p WHERE id = 1) UPDATE c SET pid = 2 WHERE id = 1 RETURNING id, pid").await, ["1|2"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, pid FROM c ORDER BY id").await, ["1|2", "2|2", "3|3"]);
    assert_eq!(cells(&db, &mut s, "WITH d AS (DELETE FROM p WHERE id = 2 RETURNING id) SELECT d.id, (SELECT count(*) FROM c) FROM d").await, ["2|3"]);
    assert_eq!(cells(&db, &mut s, "SELECT id, pid FROM c").await, ["3|3"]);
    for sql in ["WITH i AS (INSERT INTO r VALUES (9, 9)) INSERT INTO p VALUES (8)", "WITH d AS (DELETE FROM p WHERE id = 3) INSERT INTO r VALUES (3, 3)"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("23503"), "{sql}: {e}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT id FROM p").await, ["3"]);
}

/// The statement triggers of a table two parts write fire once, and its rows'
/// in the order PostgreSQL 18 runs the parts: one not read by another comes
/// after the statement itself, the last first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_parts_of_a_with_fire_in_their_order() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging_rows(&db, &mut s).await;
    for sql in [
        "CREATE TABLE t (id int PRIMARY KEY, n int)",
        "CREATE TRIGGER sb BEFORE INSERT OR UPDATE OR DELETE ON t FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER sa AFTER INSERT OR UPDATE OR DELETE ON t FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER ra AFTER INSERT OR UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION lgf()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, fired) in [
        (
            "WITH a AS (INSERT INTO t VALUES (1), (2)), b AS (INSERT INTO t VALUES (3), (4)) SELECT 1",
            &["BEFORE INSERT all", "AFTER INSERT 3", "AFTER INSERT 4", "AFTER INSERT 1", "AFTER INSERT 2", "AFTER INSERT all"][..],
        ),
        (
            "WITH a AS (UPDATE t SET n = 1 WHERE id = 1), b AS (UPDATE t SET n = 2 WHERE id = 2) UPDATE t SET n = 3 WHERE id = 3",
            &["BEFORE UPDATE all", "AFTER UPDATE 3", "AFTER UPDATE 2", "AFTER UPDATE 1", "AFTER UPDATE all"],
        ),
        (
            "WITH a AS (DELETE FROM t WHERE id = 1 RETURNING id), b AS (DELETE FROM t WHERE id = 2 RETURNING id) SELECT * FROM b, a",
            &["BEFORE DELETE all", "AFTER DELETE 2", "AFTER DELETE 1", "AFTER DELETE all"],
        ),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(logged(&db, &mut s).await, fired, "{sql}");
    }
    // What a trigger's body has written is no part's to write again.
    for sql in [
        "CREATE TABLE u (id int PRIMARY KEY, n int)",
        "INSERT INTO u VALUES (1, 1)",
        "CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE u SET n = 50; RETURN NEW; END $$",
        "CREATE TRIGGER rb BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION touch()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let sql = "WITH i AS (INSERT INTO t VALUES (9) RETURNING id) UPDATE u SET n = n + 1 FROM i WHERE u.id = 1";
    let e = send(&db, &mut s, sql).await.expect_err("written by the trigger");
    assert!(e.contains("27000"), "{e}");
}

/// A block calls the function as it wrote it, reads the functions once for
/// many rows, and goes back with a savepoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_calls_the_function_its_own_block_made() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    ok(&db, &mut s, "CREATE TABLE d (id int PRIMARY KEY, v int DEFAULT f())").await;
    ok(&db, &mut s, "INSERT INTO d (id) VALUES (1)").await;
    let started = std::time::Instant::now();
    ok(&db, &mut s, "INSERT INTO d (id) VALUES (100)").await;
    let read_at = crate::core::rql::stored_calls::own_read_at(db.id);
    assert!(read_at.is_some(), "the block has functions of its own");
    for id in 101..130 {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        ok(&db, &mut s, &format!("INSERT INTO d (id) VALUES ({id})")).await;
    }
    let again = crate::core::rql::stored_calls::own_read_at(db.id);
    // Due again after two seconds, which a busy machine may take.
    if started.elapsed() < std::time::Duration::from_millis(1500) {
        assert_eq!(again, read_at, "nothing was written, and the functions were read again");
    }
    ok(&db, &mut s, "SAVEPOINT a").await;
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 2'").await;
    ok(&db, &mut s, "INSERT INTO d (id) VALUES (2)").await;
    assert_eq!(one(&db, &mut s, "SELECT v FROM d WHERE id = 2").await, "2");
    ok(&db, &mut s, "ROLLBACK TO SAVEPOINT a").await;
    ok(&db, &mut s, "INSERT INTO d (id) VALUES (3)").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, v FROM d WHERE id < 100 ORDER BY id").await, ["1|1", "3|1"]);
}

/// Who writes a row must hold EXECUTE on the function a `DEFAULT` it takes
/// calls; who gives the column a value need not. As PostgreSQL 18 answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_on_a_defaults_function_is_asked_of_the_writer() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION deff() RETURNS int LANGUAGE sql AS 'SELECT 7'").await;
    ok(&db, &mut s, "CREATE TABLE d (id int PRIMARY KEY, v int DEFAULT deff())").await;
    ok(&db, &mut s, "CREATE ROLE u LOGIN PASSWORD 'pw'").await;
    ok(&db, &mut s, "GRANT SELECT, INSERT, UPDATE ON d TO u").await;
    ok(&db, &mut s, "REVOKE EXECUTE ON FUNCTION deff() FROM PUBLIC").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, "INSERT INTO d VALUES (1, 2)").await;
    ok(&db, &mut s, "UPDATE d SET v = 3 WHERE id = 1").await;
    for sql in [
        "INSERT INTO d (id) VALUES (2)",
        "INSERT INTO d (id, v) VALUES (2, 2), (3, DEFAULT)",
        "INSERT INTO d (id) SELECT 2",
        "INSERT INTO d (id) SELECT 2 WHERE false",
        "UPDATE d SET v = DEFAULT",
        "MERGE INTO d USING (SELECT 2 AS k) s ON d.id = s.k WHEN NOT MATCHED THEN INSERT (id) VALUES (s.k)",
    ] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("42501") && e.contains("permission denied for function deff"), "{sql}: {e}");
    }
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT EXECUTE ON FUNCTION deff() TO u").await;
    act_as(&mut s, Some("u"));
    ok(&db, &mut s, "INSERT INTO d (id) VALUES (2)").await;
    act_as(&mut s, None);
    assert_eq!(cells(&db, &mut s, "SELECT id, v FROM d ORDER BY id").await, ["1|3", "2|7"]);
}

/// The triggers below: `st` says it ran, `ru` which row it saw, and adds to
/// the value a `BEFORE` one leaves.
async fn told(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE lg (n serial PRIMARY KEY, m text)").await;
    ok(
        db,
        s,
        "CREATE FUNCTION st() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO lg (m) VALUES (TG_NAME || ' ' || TG_OP); RETURN NULL; END $$",
    )
    .await;
    ok(
        db,
        s,
        "CREATE FUNCTION ru() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO lg (m) VALUES (TG_NAME || ' ' || OLD.id || ':' || OLD.v || '>' || NEW.id || ':' || NEW.v); \
         IF TG_WHEN = 'BEFORE' THEN NEW.v := NEW.v || '!'; END IF; RETURN NEW; END $$",
    )
    .await;
}

/// `ON CONFLICT … DO UPDATE` fires the `UPDATE` triggers: the statement ones
/// whether or not a row conflicts, the row ones for each that does. The
/// answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_fires_the_update_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    told(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, v text, n int DEFAULT 0)").await;
    for sql in [
        "CREATE TRIGGER bs BEFORE UPDATE ON t FOR EACH STATEMENT EXECUTE FUNCTION st()",
        "CREATE TRIGGER br BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION ru()",
        "CREATE TRIGGER ar AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION ru()",
        "CREATE TRIGGER ast AFTER UPDATE ON t FOR EACH STATEMENT EXECUTE FUNCTION st()",
        "INSERT INTO t VALUES (1, 'a')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert!(logged(&db, &mut s).await.is_empty());
    let both = "INSERT INTO t VALUES (1, 'x'), (9, 'new') ON CONFLICT (id) DO UPDATE SET v = excluded.v || t.v, n = t.n + 1 RETURNING *";
    assert_eq!(cells(&db, &mut s, both).await, ["1|xa!|1", "9|new|0"]);
    assert_eq!(logged(&db, &mut s).await, ["bs UPDATE", "br 1:a>1:xa", "ar 1:a>1:xa!", "ast UPDATE"]);
    for (sql, rows, fired) in [
        ("INSERT INTO t VALUES (10, 'y') ON\nCONFLICT (id) DO UPDATE SET v = 'z' RETURNING id", &["10"][..], &["bs UPDATE", "ast UPDATE"][..]),
        ("INSERT INTO t VALUES (1, 'y') ON CONFLICT (id) DO UPDATE SET v = 'z' WHERE false RETURNING id", &[][..], &["bs UPDATE", "ast UPDATE"][..]),
        ("INSERT INTO t VALUES (1, 'y') ON CONFLICT DO NOTHING RETURNING id", &[][..], &[][..]),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, rows, "{sql}");
        assert_eq!(logged(&db, &mut s).await, fired, "{sql}");
    }
    let e = send(&db, &mut s, "INSERT INTO t VALUES (1, 'y'), (1, 'z') ON CONFLICT (id) DO UPDATE SET v = excluded.v").await.expect_err("twice");
    assert!(e.contains("21000"), "{e}");
    assert_eq!(one(&db, &mut s, "SELECT v FROM t WHERE id = 1").await, "xa!");
    logged(&db, &mut s).await;
    // With an INSERT trigger too: its BEFORE comes first.
    ok(&db, &mut s, "CREATE TRIGGER bi BEFORE INSERT ON t FOR EACH STATEMENT EXECUTE FUNCTION st()").await;
    let row = "INSERT INTO t VALUES (1, 'y', 5) ON CONFLICT (id) DO UPDATE SET (v, n) = (excluded.v, excluded.n + 1) RETURNING v, n";
    assert_eq!(cells(&db, &mut s, row).await, ["y!|6"]);
    assert_eq!(logged(&db, &mut s).await, ["bi INSERT", "bs UPDATE", "br 1:xa!>1:y", "ar 1:xa!>1:y!", "ast UPDATE"]);
}

/// An upsert that gives the row it meets another partition's key is refused
/// as in PostgreSQL 18, whatever its `CHECK`s say, and one that keeps the
/// partition is done: through the parent and in the partition, with row
/// triggers and without.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_moves_no_row_to_another_partition() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE op (id int, k int, v int CHECK (v < 100), PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
        "CREATE TABLE op1 PARTITION OF op FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE op2 PARTITION OF op FOR VALUES FROM (10) TO (20)",
        "CREATE FUNCTION opf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.v = 7 THEN NEW.k = 16; END IF; RETURN NEW; END $$",
        "INSERT INTO op VALUES (1, 1, 1), (2, 2, 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for fires in [false, true] {
        let mut sets = vec!["k = 15", "k = 55", "k = 15, v = 500"];
        if fires {
            ok(&db, &mut s, "CREATE TRIGGER opt BEFORE UPDATE ON op1 FOR EACH ROW EXECUTE FUNCTION opf()").await;
            sets.push("v = 7");
        }
        for t in ["op", "op1"] {
            for set in &sets {
                let sql = format!("INSERT INTO {t} VALUES (1, 1, 1) ON CONFLICT (id, k) DO UPDATE SET {set}");
                let e = send(&db, &mut s, &sql).await.expect_err(&sql);
                assert!(e.contains("C0A000\0") && e.contains("Minvalid ON UPDATE specification\0"), "{sql}: {e}");
                assert!(e.contains("DThe result tuple would appear in a different partition than the original tuple.\0"), "{sql}: {e}");
            }
            let from = if t == "op" && !fires { "1" } else { "3" };
            assert_eq!(one(&db, &mut s, "SELECT v FROM op WHERE id = 1").await, from);
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, 1) ON CONFLICT (id, k) DO UPDATE SET k = 1, v = 3")).await;
        }
        // A row that is itself the wrong partition's is another matter.
        let e = send(&db, &mut s, "INSERT INTO op1 VALUES (1, 12, 1) ON CONFLICT (id, k) DO UPDATE SET v = 4").await.expect_err("outside");
        assert!(e.contains("C23514\0"), "{e}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM op ORDER BY id").await, ["1|1|3", "2|2|2"]);
}

/// A statement trigger's `UPDATE OF` and `WHEN` decide whether it fires.
/// The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_trigger_minds_its_columns_and_its_when() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    told(&db, &mut s).await;
    for sql in [
        "CREATE TABLE w (id int PRIMARY KEY, a int, b int)",
        "INSERT INTO w VALUES (1, 1, 1)",
        "CREATE TRIGGER s1 BEFORE UPDATE OF a ON w FOR EACH STATEMENT EXECUTE FUNCTION st()",
        "CREATE TRIGGER s2 AFTER UPDATE OF b ON w FOR EACH STATEMENT EXECUTE FUNCTION st()",
        "CREATE TRIGGER s3 AFTER UPDATE OR INSERT ON w FOR EACH STATEMENT WHEN (1 = 2) EXECUTE FUNCTION st()",
        "CREATE TRIGGER s4 AFTER UPDATE ON w FOR EACH STATEMENT WHEN (1 = 1) EXECUTE FUNCTION st()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, fired) in [
        ("UPDATE w SET a = 2", &["s1 UPDATE", "s4 UPDATE"][..]),
        ("UPDATE w SET b = 2", &["s2 UPDATE", "s4 UPDATE"][..]),
        ("INSERT INTO w VALUES (2, 2, 2)", &[][..]),
        ("INSERT INTO w VALUES (2, 2, 2) ON CONFLICT (id) DO UPDATE SET b = 9", &["s2 UPDATE", "s4 UPDATE"][..]),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(logged(&db, &mut s).await, fired, "{sql}");
    }
}

/// What a function called in a `WHEN` writes is a statement of its own, with
/// the statement triggers of its table. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_in_a_when_fires_its_own_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    for sql in [
        "CREATE TABLE u (id int PRIMARY KEY)",
        "CREATE TABLE t (id int PRIMARY KEY)",
        "CREATE FUNCTION wr(i int) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN INSERT INTO u VALUES (i); RETURN true; END $$",
        "CREATE TRIGGER b BEFORE INSERT ON u FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER a AFTER INSERT ON u FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER w BEFORE INSERT ON t FOR EACH ROW WHEN (wr(NEW.id)) EXECUTE FUNCTION lgf()",
        "WITH a AS (INSERT INTO u VALUES (100) RETURNING id) INSERT INTO t SELECT 2 FROM a",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(
        logged(&db, &mut s).await,
        ["BEFORE INSERT u", "BEFORE INSERT u", "AFTER INSERT u", "BEFORE INSERT t", "AFTER INSERT u"]
    );
}

/// A writing part of a `WITH` that has a `WITH` of its own, before the write
/// or in the `INSERT`'s source: it runs, and fires the triggers. The answers
/// are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_with_its_own_with_writes_and_fires() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    told(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n text)").await;
    ok(&db, &mut s, "CREATE TABLE bare (id int PRIMARY KEY, n text)").await;
    ok(&db, &mut s, "CREATE TRIGGER s AFTER INSERT OR DELETE ON w FOR EACH STATEMENT EXECUTE FUNCTION st()").await;
    for (table, fires) in [("w", true), ("bare", false)] {
        for (sql, rows, fired) in [
            (r#"WITH x AS (WITH "My CTE" AS (SELECT 5 AS a) INSERT INTO w SELECT a, 'q' FROM "My CTE" RETURNING *) SELECT * FROM x"#, "5|q", "s INSERT"),
            ("WITH x AS (INSERT INTO w WITH y AS (SELECT 6 AS a) SELECT a, 'r' FROM y RETURNING id, n) SELECT * FROM x", "6|r", "s INSERT"),
            ("WITH x AS (WITH y AS (SELECT 5 AS a) DELETE FROM w USING y WHERE w.id = y.a RETURNING w.id) SELECT * FROM x", "5", "s DELETE"),
        ] {
            let sql = sql.replace("INTO w ", &format!("INTO {table} ")).replace("FROM w ", &format!("FROM {table} ")).replace("w.id", &format!("{table}.id"));
            assert_eq!(cells(&db, &mut s, &sql).await, [rows], "{sql}");
            let expected: Vec<&str> = fires.then_some(fired).into_iter().collect();
            assert_eq!(logged(&db, &mut s).await, expected, "{sql}");
        }
        assert_eq!(cells(&db, &mut s, &format!("SELECT id, n FROM {table}")).await, ["6|r"]);
    }
}

/// A `WITH` item whose name needs its quotes is read by that name, whether or
/// not the table written has triggers. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_item_whose_name_needs_quotes_is_read() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    told(&db, &mut s).await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    for table in ["bare", "stated", "rowed"] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id int PRIMARY KEY, n text)")).await;
        ok(&db, &mut s, &format!("CREATE TABLE {table}_k (id int PRIMARY KEY, up int REFERENCES {table} ON DELETE CASCADE ON UPDATE CASCADE)")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER k AFTER UPDATE OR DELETE ON {table}_k FOR EACH STATEMENT EXECUTE FUNCTION st()")).await;
    }
    ok(&db, &mut s, "CREATE TRIGGER s AFTER INSERT OR UPDATE OR DELETE ON stated FOR EACH STATEMENT EXECUTE FUNCTION st()").await;
    ok(&db, &mut s, "CREATE TRIGGER r BEFORE INSERT OR UPDATE ON rowed FOR EACH ROW EXECUTE FUNCTION same()").await;
    for table in ["bare", "stated", "rowed"] {
        let cases: [(&str, &[&str]); 10] = [
            (r#"WITH "My CTE" AS (SELECT 11 AS a), x AS (INSERT INTO w SELECT a, 'q' FROM "My CTE" RETURNING *) SELECT x.*, "My CTE".a FROM x, "My CTE""#, &["11|q|11"]),
            (r#"WITH "My CTE" AS (SELECT 13 AS a) INSERT INTO w SELECT "My CTE".a, 'q' FROM "My CTE" RETURNING *"#, &["13|q"]),
            (r#"INSERT INTO w WITH "a.b" ("Id", nn) AS (SELECT 14, 'it''s') SELECT "a.b"."Id", nn FROM "a.b" RETURNING *"#, &["14|it's"]),
            (
                r#"WITH "it's" AS (SELECT 15 AS a), "say ""hi""" AS (SELECT a + 1 AS a FROM "it's") INSERT INTO w SELECT a, 'z' FROM "say ""hi""" RETURNING *"#,
                &["16|z"],
            ),
            // Names that differ by case alone, one of them the table's.
            (
                r#"WITH "Abc" AS (SELECT 1 AS a), abc AS (SELECT 2 AS a), "ABC" AS (SELECT 3 AS a) INSERT INTO w SELECT "Abc".a * 100 + ABC.a * 10 + "ABC".a, 'c' FROM "Abc", Abc, "ABC" RETURNING *"#,
                &["123|c"],
            ),
            (r#"WITH "W" AS (SELECT 17 AS id, 'own' AS n) INSERT INTO w SELECT id, n FROM "W" RETURNING *"#, &["17|own"]),
            (r#"WITH x AS (WITH "Жук" AS NOT MATERIALIZED (SELECT 18 AS a) INSERT INTO w SELECT a, 'u' FROM "Жук" RETURNING *) SELECT * FROM x"#, &["18|u"]),
            (
                r#"WITH "Abc" AS (SELECT 1 AS a), x AS (WITH abc AS (SELECT 19 AS a) INSERT INTO w SELECT abc.a, "Abc".a::text FROM "Abc", ABC RETURNING *) SELECT x.*, "Abc".a FROM x, "Abc""#,
                &["19|1|1"],
            ),
            (
                r#"WITH "My CTE" AS (SELECT 11 AS a, 'c' AS b) INSERT INTO w SELECT a, b FROM "My CTE" ON CONFLICT (id) DO UPDATE SET n = excluded.n || (SELECT b FROM "My CTE") RETURNING *"#,
                &["11|cc"],
            ),
            (
                r#"WITH RECURSIVE "R" (k) AS (SELECT 20 UNION ALL SELECT k + 1 FROM "R" WHERE k < 22) INSERT INTO w SELECT k, 'r' FROM "R" RETURNING *"#,
                &["20|r", "21|r", "22|r"],
            ),
        ];
        for (sql, rows) in cases {
            let sql = sql.replace("INTO w ", &format!("INTO {table} ")).replace("\"W\"", &format!("\"{}\"", table.to_uppercase()));
            assert_eq!(cells(&db, &mut s, &sql).await, rows, "{sql}");
        }
        ok(&db, &mut s, &format!("INSERT INTO {table}_k VALUES (1, 11), (2, 13)")).await;
        ok(&db, &mut s, "DELETE FROM lg").await;
        let fired = |event: &str| match table {
            "stated" => vec![format!("s {event}"), format!("k {event}")],
            _ => vec![format!("k {event}")],
        };
        let sql = format!(r#"WITH "My CTE" AS (SELECT 11 AS a) UPDATE {table} SET id = 12 FROM "My CTE" WHERE {table}.id = "My CTE".a RETURNING {table}.id"#);
        assert_eq!(cells(&db, &mut s, &sql).await, ["12"], "{sql}");
        assert_eq!(logged(&db, &mut s).await, fired("UPDATE"), "{sql}");
        let sql = format!(r#"WITH "a(b" AS (SELECT 12 AS a) DELETE FROM {table} USING "a(b" WHERE {table}.id = "a(b".a RETURNING {table}.id"#);
        assert_eq!(cells(&db, &mut s, &sql).await, ["12"], "{sql}");
        assert_eq!(logged(&db, &mut s).await, fired("DELETE"), "{sql}");
        let sql = format!(r#"WITH "Gone" AS (DELETE FROM {table} WHERE id = 13 RETURNING *) SELECT "Gone".id, n FROM "Gone""#);
        assert_eq!(cells(&db, &mut s, &sql).await, ["13|q"], "{sql}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {table}_k")).await, "0");
        // One of them is not the other.
        for sql in [
            format!(r#"WITH "Abc" AS (SELECT 1 AS a) INSERT INTO {table} SELECT a, 'e' FROM abc"#),
            format!(r#"WITH abc AS (SELECT 1 AS a) INSERT INTO {table} SELECT a, 'e' FROM "Abc""#),
        ] {
            let e = send(&db, &mut s, &sql).await.expect_err(&sql);
            assert!(e.contains("42P01"), "{sql}: {e}");
        }
    }
}

/// A row no key names is found by its values, an address among them, whose
/// cast to text is not what it prints as.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_with_an_address_and_no_key_is_written() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE a (ip inet, net cidr, n int, UNIQUE (ip, n))").await;
    ok(&db, &mut s, "INSERT INTO a VALUES ('10.0.0.1', '10.0.0.1', 1), ('10.0.0.2/24', '10.0.0.0/8', 1)").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE UPDATE ON a FOR EACH ROW EXECUTE FUNCTION same()").await;
    ok(&db, &mut s, "UPDATE a SET n = n + 1").await;
    assert_eq!(cells(&db, &mut s, "SELECT ip, net, n FROM a ORDER BY ip::text").await, ["10.0.0.1|10.0.0.1/32|2", "10.0.0.2/24|10.0.0.0/8|2"]);
}

/// A `DELETE` run a row at a time checks a `NO ACTION` key of the table onto
/// itself after its last row, a cascade's and a client's own. The answers are
/// PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_onto_the_table_itself_is_checked_after_the_last_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging(&db, &mut s).await;
    for sql in [
        "CREATE TABLE proj (id int PRIMARY KEY)",
        "CREATE TABLE task (id int PRIMARY KEY, proj int REFERENCES proj ON DELETE CASCADE, up int REFERENCES task)",
        "CREATE TRIGGER a AFTER DELETE ON task FOR EACH ROW EXECUTE FUNCTION lgf()",
        "INSERT INTO proj VALUES (1), (2)",
        "INSERT INTO task VALUES (1, 1, NULL), (2, 1, 1), (3, 2, NULL), (4, NULL, 3)",
        "DELETE FROM proj WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(logged(&db, &mut s).await, ["AFTER DELETE task", "AFTER DELETE task"]);
    assert_eq!(cells(&db, &mut s, "SELECT id FROM task ORDER BY id").await, ["3", "4"]);
    // One row that stays still references the row that goes.
    for sql in ["DELETE FROM proj WHERE id = 2", "DELETE FROM task WHERE id = 3"] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("23503") && e.contains("on table \"task\""), "{sql}: {e}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT id FROM task ORDER BY id").await, ["3", "4"]);
    ok(&db, &mut s, "DELETE FROM task").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM task").await, "0");

    // A key of two columns.
    ok(&db, &mut s, "CREATE TABLE pair (a int, b int, ua int, ub int, PRIMARY KEY (a, b), FOREIGN KEY (ua, ub) REFERENCES pair (a, b))").await;
    ok(&db, &mut s, "INSERT INTO pair VALUES (1, 1, NULL, NULL), (1, 2, 1, 1), (1, 3, 1, 2)").await;
    ok(&db, &mut s, "CREATE TRIGGER a AFTER DELETE ON pair FOR EACH ROW EXECUTE FUNCTION lgf()").await;
    let e = send(&db, &mut s, "DELETE FROM pair WHERE b < 3").await.expect_err("one is left");
    assert!(e.contains("23503"), "{e}");
    ok(&db, &mut s, "DELETE FROM pair").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pair").await, "0");
}

/// A number with a fraction is rounded into an integer column, as an
/// assignment, before a trigger sees it. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fraction_is_rounded_into_an_integer_column() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE u (id int PRIMARY KEY, v int, s smallint, seen text)",
        "CREATE FUNCTION see() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.seen := NEW.v::text; RETURN NEW; END $$",
        "CREATE TRIGGER t BEFORE UPDATE ON u FOR EACH ROW EXECUTE FUNCTION see()",
        "INSERT INTO u VALUES (1, 3, 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, row) in [
        ("INSERT INTO u VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = u.v * 1.5, s = 2.5::float8 RETURNING v, s, seen", "5|2|5"),
        ("INSERT INTO u VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = u.v + 1.0 RETURNING v, s, seen", "6|2|6"),
        ("UPDATE u SET v = v + 1.0, s = s * 1.5 RETURNING v, s, seen", "7|3|7"),
        ("UPDATE u SET v = v * 1.5 WHERE id = 1 RETURNING v, s, seen", "11|3|11"),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, [row], "{sql}");
    }
    let e = send(&db, &mut s, "UPDATE u SET v = v * 1e12").await.expect_err("out of range");
    assert!(e.contains("22003"), "{e}");
    // Text is not a number.
    let e = send(&db, &mut s, "UPDATE u SET v = '4.5'").await.expect_err("text");
    assert!(e.contains("22P02"), "{e}");
}

/// The words of the clause in a value of its SET list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_that_writes_the_words_do_nothing_is_done() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    told(&db, &mut s).await;
    for table in ["plain", "fired"] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id int PRIMARY KEY, v int, note text)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (1, 1, 'a')")).await;
    }
    ok(&db, &mut s, "CREATE TRIGGER r AFTER UPDATE ON fired FOR EACH ROW EXECUTE FUNCTION ru()").await;
    for table in ["plain", "fired"] {
        let sql = format!("INSERT INTO {table} VALUES (1, 1, 'b') ON CONFLICT (id) DO UPDATE SET v = {table}.v + 1, note = 'do nothing'");
        ok(&db, &mut s, &sql).await;
        assert_eq!(cells(&db, &mut s, &format!("SELECT v, note FROM {table}")).await, ["2|do nothing"], "{table}");
    }
    assert_eq!(logged(&db, &mut s).await, ["r 1:1>1:2"]);
}

/// A trigger function that writes each firing to `lg` with its row.
async fn logging_rows(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE lg (n serial PRIMARY KEY, m text)").await;
    ok(
        db,
        s,
        "CREATE FUNCTION lgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO lg (m) VALUES (TG_WHEN || ' ' || TG_OP || ' ' || CASE WHEN TG_LEVEL = 'STATEMENT' THEN 'all' \
         WHEN TG_OP = 'DELETE' THEN OLD.id::text ELSE NEW.id::text END); RETURN COALESCE(NEW, OLD); END $$",
    )
    .await;
}

/// `AFTER` triggers fire once the statement's rows are written, a row's
/// foreign key actions before its own, and see what PostgreSQL's see. The
/// answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_triggers_wait_for_the_statements_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging_rows(&db, &mut s).await;
    for sql in [
        "CREATE TABLE o (id int PRIMARY KEY, up int REFERENCES o (id) ON DELETE CASCADE)",
        "INSERT INTO o VALUES (1, NULL), (2, 1), (3, 2), (4, 1)",
        "CREATE TRIGGER ra AFTER DELETE ON o FOR EACH ROW EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER sa AFTER DELETE ON o FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER sb BEFORE DELETE ON o FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "DELETE FROM o WHERE id IN (1, 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(
        logged(&db, &mut s).await,
        ["BEFORE DELETE all", "AFTER DELETE 1", "AFTER DELETE 2", "AFTER DELETE 4", "AFTER DELETE 3", "AFTER DELETE all"]
    );
    for sql in [
        "CREATE TABLE q (id int PRIMARY KEY)",
        "CREATE TABLE r (id int PRIMARY KEY, qid int REFERENCES q (id) ON DELETE CASCADE)",
        "CREATE FUNCTION cnt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO lg (m) VALUES \
         (OLD.id::text || ' q ' || (SELECT count(*) FROM q)::text || ' r ' || (SELECT count(*) FROM r)::text); RETURN NULL; END $$",
        "CREATE TRIGGER t AFTER DELETE ON q FOR EACH ROW EXECUTE FUNCTION cnt()",
        "INSERT INTO q VALUES (1), (2), (3)",
        "INSERT INTO r VALUES (1, 1), (2, 2), (3, 3)",
        "DELETE FROM q WHERE id < 3",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(logged(&db, &mut s).await, ["1 q 1 r 2", "2 q 1 r 1"]);
    for sql in [
        "CREATE TABLE u (id int PRIMARY KEY, v int)",
        "INSERT INTO u VALUES (1, 1)",
        "CREATE TRIGGER b BEFORE INSERT OR UPDATE ON u FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER a AFTER INSERT OR UPDATE ON u FOR EACH STATEMENT EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER ar AFTER INSERT OR UPDATE ON u FOR EACH ROW EXECUTE FUNCTION lgf()",
        "INSERT INTO u VALUES (1, 2), (2, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(
        logged(&db, &mut s).await,
        ["BEFORE INSERT all", "BEFORE UPDATE all", "AFTER UPDATE 1", "AFTER INSERT 2", "AFTER UPDATE all", "AFTER INSERT all"]
    );
}

/// Foreign keys are checked once a triggered statement's rows are written: a
/// row may reference one that comes after it. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_one_triggered_statement_reference_each_other() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging_rows(&db, &mut s).await;
    #[cfg(feature = "columnar")]
    let kinds = ["", " USING columnar"];
    #[cfg(not(feature = "columnar"))]
    let kinds = [""];
    for (i, kind) in kinds.into_iter().enumerate() {
        let t = format!("sr{i}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id int PRIMARY KEY, up int REFERENCES {t} (id)){kind}")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER b BEFORE INSERT OR UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION lgf()")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 2), (2, 1), (3, 3)")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET id = id + 10, up = up + 10")).await;
        let all = format!("SELECT * FROM {t} ORDER BY id");
        assert_eq!(cells(&db, &mut s, &all).await, ["11|12", "12|11", "13|13"], "{t}");
        for (sql, said) in [
            (format!("INSERT INTO {t} VALUES (5, 6), (6, 5), (7, 99)"), "is not present in table"),
            (format!("UPDATE {t} SET id = id + 10"), "violates foreign key constraint"),
            (format!("DELETE FROM {t} WHERE id = 11"), "violates foreign key constraint"),
        ] {
            let e = send(&db, &mut s, &sql).await.expect_err(&sql);
            assert!(e.contains("23503") && e.contains(said), "{sql}: {e}");
        }
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id IN (11, 12)")).await;
        assert_eq!(cells(&db, &mut s, &all).await, ["13|13"], "{t}");
    }
    // A key another row of the parent takes is not gone.
    for sql in [
        "CREATE TABLE np (id int PRIMARY KEY)",
        "CREATE TABLE nc (id int PRIMARY KEY, pid int REFERENCES np (id))",
        "INSERT INTO np VALUES (2), (1)",
        "INSERT INTO nc VALUES (1, 2)",
        "CREATE TRIGGER t AFTER UPDATE ON np FOR EACH ROW EXECUTE FUNCTION lgf()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "UPDATE np SET id = id + 1").await;
    assert_eq!(cells(&db, &mut s, "SELECT id FROM np ORDER BY id").await, ["2", "3"]);
    assert_eq!(cells(&db, &mut s, "SELECT pid FROM nc").await, ["2"]);
}

/// A child whose `BEFORE UPDATE` trigger puts back the key the parent's
/// action took from it keeps it, and is written with it from then on. The
/// answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_puts_back_what_an_action_set() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id int PRIMARY KEY)",
        "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON UPDATE CASCADE ON DELETE SET NULL, v int)",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (1, 1, 0), (2, 2, 0)",
        "CREATE FUNCTION back() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.pid := OLD.pid; RETURN NEW; END $$",
        "CREATE TRIGGER b BEFORE UPDATE ON c FOR EACH ROW EXECUTE FUNCTION back()",
        "UPDATE p SET id = 10 WHERE id = 1",
        "DELETE FROM p WHERE id = 2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let all = "SELECT * FROM c ORDER BY id";
    assert_eq!(cells(&db, &mut s, all).await, ["1|1|0", "2|2|0"]);
    ok(&db, &mut s, "UPDATE c SET pid = 5, v = 1").await;
    assert_eq!(cells(&db, &mut s, "UPDATE c SET pid = 6 RETURNING id").await.len(), 2);
    assert_eq!(cells(&db, &mut s, all).await, ["1|1|1", "2|2|1"]);
    // A new value is asked for.
    ok(&db, &mut s, "DROP TRIGGER b ON c").await;
    let e = send(&db, &mut s, "UPDATE c SET pid = 7").await.expect_err("no such parent");
    assert!(e.contains("23503"), "{e}");
}

/// Actions run one after another, however long the chain, and a cycle ends
/// where its rows do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn triggered_actions_of_any_depth() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    logging_rows(&db, &mut s).await;
    for sql in [
        "CREATE TABLE d (id int PRIMARY KEY, up int REFERENCES d (id) ON DELETE CASCADE)",
        "INSERT INTO d SELECT g, nullif(g - 1, 0) FROM generate_series(1, 120) g",
        "CREATE TRIGGER t AFTER DELETE ON d FOR EACH ROW EXECUTE FUNCTION lgf()",
        "DELETE FROM d WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT count(*), (SELECT count(*) FROM d) FROM lg").await, ["120|0"]);
    logged(&db, &mut s).await;
    for sql in [
        "CREATE TABLE ca (id int PRIMARY KEY, b int)",
        "CREATE TABLE cb (id int PRIMARY KEY, a int REFERENCES ca (id) ON DELETE CASCADE)",
        "INSERT INTO ca VALUES (1, 1)",
        "INSERT INTO cb VALUES (1, 1)",
        "ALTER TABLE ca ADD CONSTRAINT back FOREIGN KEY (b) REFERENCES cb (id) ON DELETE CASCADE",
        "CREATE TRIGGER t AFTER DELETE ON ca FOR EACH ROW EXECUTE FUNCTION lgf()",
        "CREATE TRIGGER t AFTER DELETE ON cb FOR EACH ROW EXECUTE FUNCTION lgf()",
        "DELETE FROM ca",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(logged(&db, &mut s).await, ["AFTER DELETE 1", "AFTER DELETE 1"]);
    assert_eq!(one(&db, &mut s, "SELECT (SELECT count(*) FROM ca) + (SELECT count(*) FROM cb)").await, "0");
}
/// What computes for long, wherever it does (a window's frames, pairs of
/// rows, a sort, a document's path, one long value, a scan's workers, the
/// writing out of functions), ends with its statement's time: an ordinary
/// error, after which the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_computation_ends_with_its_statements_time() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE big (id int PRIMARY KEY, v int, t text)").await;
    ok(&db, &mut s, "INSERT INTO big SELECT g, g % 97, md5(g::text) FROM generate_series(1, 20000) g").await;
    // Its pairs with itself are fewer than a join may hold: those of `big` are
    // more, and refused before the first is made.
    ok(&db, &mut s, "CREATE TABLE half (id int PRIMARY KEY, t text)").await;
    ok(&db, &mut s, "INSERT INTO half SELECT g, md5(g::text) FROM generate_series(1, 8000) g").await;
    ok(&db, &mut s, "CREATE FUNCTION fib(n int) RETURNS int LANGUAGE sql AS 'SELECT CASE WHEN n < 2 THEN n ELSE fib(n - 1) + fib(n - 2) END'").await;
    ok(&db, &mut s, "SET statement_timeout = 300").await;
    let within = std::time::Duration::from_secs(30);
    for sql in [
        // Frames with rows taken out are read again for each row. Others
        // slide, and all of these end within the time.
        "SELECT sum(s) FROM (SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 10000 PRECEDING AND 10000 FOLLOWING EXCLUDE CURRENT ROW) AS s FROM big) q",
        "SELECT sum(s) FROM (SELECT count(*) OVER (ORDER BY v RANGE BETWEEN 50 PRECEDING AND 50 FOLLOWING EXCLUDE GROUP) AS s FROM big) q",
        "SELECT count(*) FROM half a JOIN half b ON a.t < b.t",
        "SELECT count(*) FROM (SELECT a.id + b.id FROM half a, half b UNION SELECT 1) q",
        "SELECT count(array_remove(a, g)) FROM (SELECT array_agg(g) AS a FROM generate_series(1, 20000) g) x, generate_series(1, 20000) g",
        "SELECT jsonb_path_exists((SELECT jsonb_agg(id) FROM big), '$[*] ? (exists($[*] ? (@ < -1)))')",
        "SELECT sum(repeat('9', 100000)::numeric) IS NULL FROM big",
        "SELECT count(*) FROM big WHERE repeat(t, 100000) LIKE '%zzz%'",
        "ALTER TABLE big ADD CONSTRAINT ck CHECK (length(repeat(t, 100000)) > 0)",
    ] {
        let began = std::time::Instant::now();
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("57014"), "{sql}: {e}");
        assert!(began.elapsed() < within, "{sql}: {:?}", began.elapsed());
        assert_eq!(one(&db, &mut s, "SELECT 1 + 1").await, "2", "after {sql}");
    }
    // These may meet a limit on their size first: a statement's error too.
    // (Each level doubles the text: fewer where the build is not optimised.)
    let nested = (0..if cfg!(debug_assertions) { 14 } else { 16 }).fold("'a'".to_string(), |x, _| format!("(({x})::text LIKE ANY ('{{x,y}}'))"));
    let phrase = "SELECT to_tsvector('simple', repeat('a ', 16000)) @@ (repeat('a <-> ', 3000) || 'b')::tsquery";
    for sql in ["SELECT fib(40)".to_string(), format!("SELECT {nested}"), phrase.to_string()] {
        let began = std::time::Instant::now();
        let e = send(&db, &mut s, &sql).await.expect_err(&sql);
        assert!(["57014", "54000", "54001"].iter().any(|code| e.contains(code)), "{sql}: {e}");
        assert!(began.elapsed() < within, "{sql}: {:?}", began.elapsed());
        assert_eq!(one(&db, &mut s, "SELECT 1 + 1").await, "2", "after {sql}");
    }

    // In a block it fails the block, which is rolled back as any other.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO big VALUES (-1, 0, 'x')").await;
    let e = send(&db, &mut s, "SELECT count(*) FROM half a JOIN half b ON a.t < b.t").await.unwrap_err();
    assert!(e.contains("57014"), "{e}");
    let e = send(&db, &mut s, "SELECT 1").await.unwrap_err();
    assert!(e.contains("25P02"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM big WHERE id < 0").await, "0");
}

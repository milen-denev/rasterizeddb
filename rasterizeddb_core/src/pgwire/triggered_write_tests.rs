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
    use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel, turn};
    let late = std::sync::Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
    let turns = STATEMENT_CANCEL
        .scope(late, async {
            let mut turns = 0;
            while turns < 1000 && turn().await.is_ok() {
                turns += 1;
            }
            turns
        })
        .await;
    assert_eq!(turns, 100);
}

/// A loop that writes outside a transaction block runs to its end when its
/// time is up: half of what it writes stayed, and written again it was there
/// twice. Inside one it is stopped, and nothing stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_that_has_written_is_not_ended_by_its_time() {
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
        assert!(ran.is_ok(), "{sql}: {ran:?}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM w WHERE k = {k}")).await, "300", "{sql}");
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
    // No key names the rows a join would write.
    let e = send(&db, &mut s, "DELETE FROM d USING src WHERE src.slug = d.slug").await.expect_err("no key");
    assert!(e.contains("0A000"), "{e}");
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
    let e = send(&db, &mut s, "UPDATE t SET v = s.x FROM (SELECT 1 AS id, 3 AS x) s WHERE s.id = t.id RETURNING s.x").await.expect_err("s is not t");
    assert!(e.contains("0A000"), "{e}");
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

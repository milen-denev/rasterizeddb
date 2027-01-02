//! What a query over columnar tables may hold and how long it may go on:
//! joins, EXISTS and windows whose keys repeat or whose frames are long
//! answer as PostgreSQL does, in memory and through files; a sort for its
//! first rows keeps no more than those; a statement stops when its time is
//! up; and one that would hold far more than its room is refused with 53200,
//! while others go on.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;
use crate::core::columnar::exec::{fallback, room};

type Rows = Vec<Vec<Option<String>>>;

async fn rows(db: &Arc<Database>, s: &mut Session, sql: &str) -> Rows {
    pg_rows(db, s, sql).await
}

/// One row's cells, `|` between them.
async fn line(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let got = rows(db, s, sql).await;
    assert_eq!(got.len(), 1, "{sql}: {got:?}");
    got[0].iter().map(|c| c.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|")
}

/// The tables of a column-only kind in `names` answer from their columns or
/// not at all: what the engine declined would fail.
fn only_columns(names: &[&str]) {
    let mut t = fallback::refused_for_tests().lock().unwrap();
    names.iter().for_each(|n| {
        t.insert(n.to_string());
    });
}

fn forced(names: &[&str]) {
    let mut t = room::forced_for_tests().lock().unwrap();
    names.iter().for_each(|n| {
        t.insert(n.to_string());
    });
}

/// Tables of `n` rows (id, a, s): `a` one of a thousand numbers, NULL for
/// every 97th row, `s` one of ten texts. `{p}h` is a row table; `{p}c`, columnar,
/// and `{p}o`, column-only, have most rows in row groups and the last ten in
/// row files.
async fn numbers(db: &Arc<Database>, s: &mut Session, p: &str, n: i64) {
    let columns = "id INT NOT NULL, a INT, s TEXT NOT NULL";
    ok(db, s, &format!("CREATE TABLE {p}h ({columns})")).await;
    let made = "SELECT i, CASE WHEN i % 97 = 0 THEN NULL ELSE (i * 7) % 1000 END, 's' || (i % 10)::text FROM generate_series";
    ok(db, s, &format!("INSERT INTO {p}h {made}(1, {n}) i")).await;
    for (t, using) in [("c", "columnar"), ("o", "column_only")] {
        ok(db, s, &format!("CREATE TABLE {p}{t} ({columns}) USING {using}")).await;
        ok(db, s, &format!("INSERT INTO {p}{t} SELECT * FROM {p}h WHERE id <= {} ORDER BY id", n - 10)).await;
        for i in n - 9..=n {
            let a = if i % 97 == 0 { "NULL".to_string() } else { ((i * 7) % 1000).to_string() };
            ok(db, s, &format!("INSERT INTO {p}{t} VALUES ({i}, {a}, 's{}')", i % 10)).await;
        }
    }
}

/// Every one of `queries` over columnar and column-only tables, in memory
/// and then as if little were left.
async fn answers(db: &Arc<Database>, s: &mut Session, p: &str, queries: &[(&str, &str)]) {
    let names = [format!("{p}c"), format!("{p}o")];
    only_columns(&[&names[1]]);
    for spilled in [false, true] {
        if spilled {
            forced(&[&names[0], &names[1]]);
        }
        for t in &names {
            for (q, want) in queries {
                let got = line(db, s, &q.replace("{t}", t)).await;
                assert_eq!(got, *want, "{t}, through files: {spilled}: {q}");
            }
        }
    }
}

/// IN, NOT IN and EXISTS where a key has thousands of rows on both sides.
#[tokio::test(flavor = "multi_thread")]
async fn keys_that_repeat_are_matched_once() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "ka", 20_000).await;
    let queries = [
        ("SELECT count(*) FROM {t} WHERE a % 2 IN (SELECT a % 2 FROM {t})", "19794"),
        ("SELECT count(*) FROM {t} WHERE a % 2 NOT IN (SELECT a % 2 FROM {t})", "0"),
        ("SELECT count(*) FROM {t} WHERE a % 2 NOT IN (SELECT a % 2 FROM {t} WHERE a IS NOT NULL)", "0"),
        ("SELECT count(*) FROM {t} x WHERE NOT EXISTS (SELECT 1 FROM {t} y WHERE y.a % 2 = x.a % 2)", "206"),
        ("SELECT count(*) FROM {t} WHERE s IN (SELECT s FROM {t} WHERE id % 2 = 0)", "10000"),
        ("SELECT count(*) FROM {t} WHERE s NOT IN (SELECT s FROM {t} WHERE id % 2 = 0)", "10000"),
    ];
    answers(&db, &mut s, "ka", &queries).await;
}

/// EXISTS with more than an equality to meet, and beside another condition.
#[tokio::test(flavor = "multi_thread")]
async fn exists_with_a_further_condition_answers_as_postgresql() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "kb", 2_000).await;
    let queries = [
        ("SELECT count(*) FROM {t} x WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.a % 2 = x.a % 2 AND y.id > x.id + 1900)", "97"),
        ("SELECT count(*) FROM {t} x WHERE NOT EXISTS (SELECT 1 FROM {t} y WHERE y.a % 2 = x.a % 2 AND y.id > x.id + 1900)", "1903"),
        ("SELECT count(*) FROM {t} x WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.s = x.s AND y.id > x.id + 1900)", "90"),
        ("SELECT count(*) FROM {t} x WHERE x.id <= 10 AND EXISTS (SELECT 1 FROM {t} y WHERE y.id <= 3 AND y.id > x.id)", "2"),
    ];
    answers(&db, &mut s, "kb", &queries).await;
}

/// Joins that make many more pairs than they read rows, handed on a lot at a
/// time.
#[tokio::test(flavor = "multi_thread")]
async fn joins_of_many_pairs_answer_as_postgresql() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "kc", 2_000).await;
    let queries = [
        ("SELECT count(*), sum(x.a + y.a) FROM {t} x JOIN {t} y ON x.a % 3 = y.a % 3 AND x.id < y.id", "652414|652025928"),
        ("SELECT count(*), count(x.id), count(y.id) FROM {t} x FULL JOIN {t} y ON x.a % 2 = y.a % 2 AND x.id <= 5 AND y.id <= 5", "4003|2008|2008"),
        ("SELECT count(*), sum(x.id::bigint * y.id) FROM {t} x, {t} y WHERE x.id < y.id", "1999000|2000666166500"),
        ("SELECT count(*), count(y.id) FROM {t} x LEFT JOIN {t} y ON y.id < x.id AND y.id <= 3 WHERE x.id <= 10", "25|24"),
    ];
    answers(&db, &mut s, "kc", &queries).await;
}

/// Frames that move: added to at one end and taken from at the other.
#[tokio::test(flavor = "multi_thread")]
async fn windows_of_long_frames_answer_as_postgresql() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "kd", 20_000).await;
    let queries = [
        (
            "SELECT sum(v), min(v), max(v), count(v) FROM (SELECT sum(a) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS v FROM {t}) z",
            "99103253167|0|9887041|20000",
        ),
        (
            "SELECT sum(v), min(v), max(v), count(v) FROM (SELECT sum(a) OVER (ORDER BY id ROWS BETWEEN 500 PRECEDING AND 3 FOLLOWING) AS v FROM {t}) z",
            "4915507014|70|268364|20000",
        ),
        (
            "SELECT sum(length(v)), min(v), max(v) FROM (SELECT max(s) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING) AS v FROM {t}) z",
            "39998|s1|s9",
        ),
    ];
    answers(&db, &mut s, "kd", &queries).await;
}

/// Every kind of join against a row table of the same rows: keys that are
/// NULL, of numbers and of text, that repeat, that the other side has not,
/// and a side with no rows; from row groups, from row files, from both, and
/// through files.
#[tokio::test(flavor = "multi_thread")]
async fn every_kind_of_join_answers_as_over_row_tables() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id INT NOT NULL, k INT, t TEXT, n INT NOT NULL";
    let made = |from: i64, to: i64, step: i64| -> String {
        let row = |i: i64| {
            let k = if i % 11 == 0 { "NULL".into() } else { (i * step % 7).to_string() };
            let t = if i % 13 == 0 { "NULL".into() } else { format!("'text {}'", i * step % 5) };
            format!("({i}, {k}, {t}, {})", i % 4)
        };
        (from..to).map(row).collect::<Vec<_>>().join(", ")
    };
    // The kinds: a row table, columnar and column-only ones of both, and a
    // column-only one whose few rows are all in row files.
    for (kind, using) in [("h", "heap"), ("c", "columnar"), ("o", "column_only"), ("f", "column_only")] {
        for (side, all, step) in [("l", 420, 1), ("r", 90, 3), ("e", 0, 1)] {
            let t = format!("j{kind}{side}");
            let using = if using == "heap" { String::new() } else { format!(" USING {using}") };
            ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}){using}")).await;
            if all == 0 {
                continue;
            }
            let cut = if kind == "f" { 30 } else { all - 5 };
            let mut from = 0;
            while from < all {
                let to = (from + cut).min(all);
                ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", made(from, to, step))).await;
                from = to;
            }
        }
    }
    only_columns(&["jol", "jor", "joe", "jfl", "jfr", "jfe"]);
    let mut queries = Vec::new();
    for on in ["x.k = y.k", "x.t = y.t", "x.k = y.k AND x.t = y.t", "x.k = y.k AND x.n < y.n", "x.t = y.t AND x.n + 90 < y.n"] {
        for (l, r) in [("l", "r"), ("r", "l"), ("l", "e"), ("e", "l")] {
            for join in ["JOIN", "LEFT JOIN", "FULL JOIN"] {
                queries.push(format!(
                    "SELECT count(*), count(x.id), count(y.id), sum(x.id), sum(y.id), min(x.t), max(y.t), sum(x.id * y.n) FROM {{{l}}} x {join} {{{r}}} y ON {on}"
                ));
            }
            for has in ["EXISTS", "NOT EXISTS"] {
                queries.push(format!("SELECT count(*), sum(x.id), min(x.t) FROM {{{l}}} x WHERE {has} (SELECT 1 FROM {{{r}}} y WHERE {on})"));
            }
        }
    }
    for (l, r) in [("l", "r"), ("r", "l"), ("l", "e"), ("e", "l")] {
        queries.push(format!("SELECT count(*), sum(x.id), sum(y.id), min(y.t), sum(x.n * y.n) FROM {{{l}}} x CROSS JOIN {{{r}}} y"));
        for c in ["k", "t", "n + 2", "coalesce(k, 1)"] {
            for not in ["", "NOT "] {
                queries.push(format!("SELECT count(*), sum(id) FROM {{{l}}} WHERE {c} {not}IN (SELECT {c} FROM {{{r}}})"));
                queries.push(format!("SELECT count(*), sum(id) FROM {{{l}}} WHERE {c} {not}IN (SELECT {c} FROM {{{r}}} WHERE k > 2 AND t IS NOT NULL)"));
            }
        }
    }
    let of = |q: &str, kind: &str| ["l", "r", "e"].iter().fold(q.to_string(), |q, side| q.replace(&format!("{{{side}}}"), &format!("j{kind}{side}")));
    let mut want = Vec::with_capacity(queries.len());
    for q in &queries {
        want.push(line(&db, &mut s, &of(q, "h")).await);
    }
    for spilled in [false, true] {
        if spilled {
            forced(&["jcl", "jcr", "jol", "jor", "jfl", "jfr"]);
        }
        for kind in ["c", "o", "f"] {
            for (q, want) in queries.iter().zip(&want) {
                let q = of(q, kind);
                assert_eq!(line(&db, &mut s, &q).await, *want, "through files: {spilled}: {q}");
            }
        }
    }
}

/// ORDER BY … LIMIT: the first rows, whether every worker keeps its own
/// first or all are put in order, and the ones after an OFFSET.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_rows_of_an_order_are_a_row_tables() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "kt", 20_000).await;
    only_columns(&["kto"]);
    let queries = [
        "SELECT id, a, s FROM {t} ORDER BY s, id DESC LIMIT 7 OFFSET 3",
        "SELECT id, a FROM {t} ORDER BY a NULLS FIRST, id LIMIT 5",
        "SELECT id, a FROM {t} ORDER BY a DESC, id LIMIT 9 OFFSET 200",
        "SELECT a FROM {t} ORDER BY a LIMIT 50 OFFSET 30",
        "SELECT id FROM {t} ORDER BY id LIMIT 0",
        "SELECT id FROM {t} ORDER BY id LIMIT 5 OFFSET 19997",
        "SELECT id FROM {t} ORDER BY id LIMIT 5 OFFSET 30000",
        "SELECT id, s FROM {t} WHERE id < 0 ORDER BY id LIMIT 5",
        "SELECT id, s FROM {t} ORDER BY s DESC, id LIMIT 6 OFFSET 12000",
        "SELECT x.id, y.id, y.s FROM {t} x JOIN {t} y ON x.a = y.a WHERE x.id < 500 ORDER BY y.s, y.id DESC, x.id LIMIT 12",
        "SELECT x.id, y.id FROM {t} x LEFT JOIN {t} y ON x.a = y.id AND y.id < 40 ORDER BY y.id DESC NULLS FIRST, x.id DESC LIMIT 12",
        "SELECT v, id FROM (SELECT a AS v, id FROM {t} UNION ALL SELECT id, a FROM {t}) z ORDER BY v DESC NULLS LAST, id NULLS LAST LIMIT 11",
        "SELECT a, count(*) FROM {t} GROUP BY a ORDER BY 2 DESC, 1 LIMIT 8",
    ];
    for spilled in [false, true] {
        if spilled {
            forced(&["ktc", "kto"]);
        }
        for q in queries {
            let want = rows(&db, &mut s, &q.replace("{t}", "kth")).await;
            for t in ["ktc", "kto"] {
                assert_eq!(rows(&db, &mut s, &q.replace("{t}", t)).await, want, "{t}, through files: {spilled}: {q}");
            }
        }
    }
}

/// A statement whose time is up stops in the middle of a join's pairs, of a
/// cross join and of a window's frames.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_stops_when_its_time_is_up() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "ks", 20_000).await;
    only_columns(&["kso"]);
    ok(&db, &mut s, "SET statement_timeout = '500ms'").await;
    for q in [
        "SELECT sum(x.a + y.a) FROM kso x JOIN kso y ON x.a % 1 = y.a % 1",
        "SELECT count(*), sum(x.a + y.a) FROM kso x FULL JOIN kso y ON x.a % 1 = y.a % 1",
        "SELECT sum(x.a + y.a) FROM kso x CROSS JOIN kso y",
        "SELECT count(*) FROM kso x WHERE EXISTS (SELECT 1 FROM kso y WHERE y.a % 1 = x.a % 1 AND y.id > x.id + 100000)",
        "SELECT sum(v) FROM (SELECT sum(id / 4.0::float8) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS v FROM kso) z",
    ] {
        let began = std::time::Instant::now();
        let e = send(&db, &mut s, q).await.expect_err(q);
        assert!(e.contains("57014"), "{q}: {e}");
        // (Two seconds of its own, and some for the tests beside it.)
        assert!(began.elapsed() < std::time::Duration::from_secs(5), "{q}: {:?}", began.elapsed());
    }
    ok(&db, &mut s, "SET statement_timeout = 0").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*) FROM kso").await, "20000");
}

/// Numbering and running totals over all rows as one partition: through files
/// the rows go by one batch after another.
#[tokio::test(flavor = "multi_thread")]
async fn running_windows_answer_as_postgresql() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    numbers(&db, &mut s, "kr", 20_000).await;
    let queries = [
        ("SELECT sum(n), min(n), max(n) FROM (SELECT row_number() OVER (ORDER BY a DESC, id) * id AS n FROM {t}) z", "1996251856570|97|400000000"),
        (
            "SELECT sum(r), max(r), sum(d), max(d) FROM (SELECT rank() OVER (ORDER BY a) r, dense_rank() OVER (ORDER BY a) d FROM {t}) z",
            "199802799|19795|10113041|1001",
        ),
        ("SELECT sum(v), max(v), count(v) FROM (SELECT sum(a) OVER (ORDER BY a) AS v FROM {t}) z", "67335866080|9887041|20000"),
        (
            "SELECT sum(v), max(v), count(v) FROM (SELECT sum(a) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v FROM {t}) z",
            "98647453874|9887041|20000",
        ),
        ("SELECT count(*), sum(v), count(v) FROM (SELECT lag(a, 3) OVER (ORDER BY id) AS v FROM {t}) z", "20000|9885062|19791"),
        ("SELECT sum(v) FROM (SELECT lag(id, 1000, -1) OVER (ORDER BY id DESC) AS v FROM {t}) z", "199508500"),
        (
            "SELECT min(f), max(f), sum(length(m)), sum(n) FROM (SELECT first_value(id) OVER (ORDER BY a, id) f, max(s) OVER (ORDER BY s) m, min(a) OVER (ORDER BY id) n FROM {t}) z",
            "1000|1000|40000|1851",
        ),
        (
            "SELECT sum(c), sum(k), round(sum(v), 4) FROM (SELECT count(*) OVER (ORDER BY s) c, count(a) OVER (ORDER BY s, id) k, avg(a) OVER (ORDER BY s) v FROM {t}) z",
            "220000000|197950701|9972255.2027",
        ),
        ("SELECT string_agg(v::text, ',') FROM (SELECT id, sum(a) OVER (ORDER BY id) v FROM {t} ORDER BY id LIMIT 5) z", "7,21,42,70,105"),
        ("SELECT count(*) FROM (SELECT id, row_number() OVER (ORDER BY id) n FROM {t}) z WHERE id = n", "20000"),
        ("SELECT sum(length(l)) FROM (SELECT lag(s, 2, 'none') OVER (ORDER BY a, id) l FROM {t}) z", "40004"),
    ];
    answers(&db, &mut s, "kr", &queries).await;
}

/// A statement that would hold far more than there is room for, in an
/// operator that has no file to go to, is refused with 53200; the next one
/// answers, and so does a small one beside it. One that has a file to go to
/// answers, or is refused the same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_holds_too_much_is_refused_alone() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let mut other = session(&db);
    ok(&db, &mut s, "CREATE TABLE kg (id INT NOT NULL, s TEXT NOT NULL) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO kg SELECT i, lpad(i::text, 40, 'x') FROM generate_series(1, 20000) i").await;
    ok(&db, &mut s, "CREATE TABLE kgs (id INT NOT NULL) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO kgs SELECT i FROM generate_series(1, 3000) i").await;
    only_columns(&["kg", "kgs"]);
    room::given_for_tests().lock().unwrap().insert("kg".into(), 4 << 20);
    let from = "FROM kg x CROSS JOIN kg y WHERE y.id <= 60";
    let small = "SELECT count(*), sum(id) FROM kgs";
    for (q, answer) in [
        (format!("SELECT length(string_agg(x.s, ',')) {from}"), None),
        (format!("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x.id + y.id) {from}"), None),
        (format!("SELECT max(v) FROM (SELECT sum(x.id) OVER (ORDER BY x.id, y.id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS v {from}) z"), None),
        (format!("SELECT max(v) FROM (SELECT sum(x.id) OVER (ORDER BY x.id, y.id) AS v {from}) z"), Some("12000600000")),
        (format!("SELECT count(DISTINCT x.id * 100 + y.id) {from}"), Some("1200000")),
    ] {
        let (big, beside) = tokio::join!(send(&db, &mut s, &q), line(&db, &mut other, small));
        assert_eq!(beside, "3000|4501500", "beside {q}");
        match (big, answer) {
            (Err(e), _) => {
                assert!(e.contains("53200") && e.contains("out of memory: this statement held more than"), "{q}: {e}")
            }
            (Ok(_), Some(want)) => assert_eq!(line(&db, &mut s, &q).await, want, "{q}"),
            (Ok(_), None) => panic!("{q}: answered, holding more than its room"),
        }
        assert_eq!(line(&db, &mut s, "SELECT count(*), max(length(s)) FROM kg").await, "20000|40", "after {q}");
    }
}

/// The messages of an extended query of `sql`.
fn asked(sql: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut say = |tag: u8, body: &[u8]| {
        out.push(tag);
        out.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
        out.extend_from_slice(body);
    };
    // Parse, Bind, Execute, Sync: the unnamed statement, with no parameters.
    say(b'P', format!("\0{sql}\0\0\0").as_bytes());
    say(b'B', &[0; 8]);
    say(b'E', &[0; 5]);
    say(b'S', &[]);
    out
}

/// In a block that failed a query over a columnar table is refused in the
/// extended protocol and over native too.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_block_answers_nothing_in_any_protocol() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE kf (id INT NOT NULL) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO kf SELECT i FROM generate_series(1, 100) i").await;

    let Session { mut state, mut server, mut client } = session(&db);
    let mut all = Vec::new();
    for sql in ["BEGIN", "SELECT 1 / 0", "SELECT count(*) FROM kf", "ROLLBACK", "SELECT count(*) FROM kf"] {
        all.extend(asked(sql));
    }
    all.extend_from_slice(&[b'X', 0, 0, 0, 4]);
    client.write_all(&all).await.unwrap();
    Box::pin(run_message_loop_inner(&db, &mut state, &mut server)).await.expect("the session ended cleanly");
    drop(server);
    let mut said = Vec::new();
    client.read_to_end(&mut said).await.unwrap();
    // Each statement's answer: its error's text, or its rows.
    let (mut each, mut now, mut at) = (Vec::new(), String::new(), 0);
    while at < said.len() {
        let len = i32::from_be_bytes(said[at + 1..at + 5].try_into().unwrap()) as usize;
        let body = &said[at + 5..at + 1 + len];
        match said[at] {
            b'E' | b'D' => now.push_str(&String::from_utf8_lossy(body)),
            b'Z' => each.push(std::mem::take(&mut now)),
            _ => {}
        }
        at += 1 + len;
    }
    assert_eq!(each.len(), 5, "{each:?}");
    assert!(each[1].contains("22012"), "{each:?}");
    assert!(each[2].contains("25P02"), "{each:?}");
    assert!(each[4].ends_with("100"), "{each:?}");

    let native = NativeSession::new(db.clone(), "svc", true, false, false);
    let text = |said: &[u8]| String::from_utf8_lossy(said).into_owned();
    let began = native.run("BEGIN").await;
    assert_ne!(began.first(), Some(&3), "{}", text(&began));
    assert_eq!(native.run("SELECT 1 / 0").await.first(), Some(&3));
    let refused = native.run("SELECT count(*) FROM kf").await;
    assert_eq!(refused.first(), Some(&3), "{}", text(&refused));
    assert!(text(&refused).contains("current transaction is aborted"), "{}", text(&refused));
    let ended = native.run("ROLLBACK").await;
    assert_ne!(ended.first(), Some(&3), "{}", text(&ended));
}

/// The rows a COPY sends and those an INSERT … SELECT gives its table's
/// triggers wait in a file: with little memory to a statement each is done
/// whole, or refused where what it runs on needs more, with nothing written.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_and_triggered_rows_under_little_memory_are_whole_or_refused() {
    use super::columnar_crdb_tests::copied;
    use super::columnar_settle_tests::tag;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    // Room for the 4 MB answers: they are read once the statement returns.
    let (server, client) = tokio::io::duplex(64 << 20);
    (s.server, s.client) = (server, client);
    for sql in [
        "CREATE TABLE held_from (id bigint, pad text) USING column_only",
        "INSERT INTO held_from SELECT g, repeat('x', 6997) || lpad(g::text, 3, '0') FROM generate_series(1, 600) g",
        "CREATE TABLE held_into (n bigint GENERATED BY DEFAULT AS IDENTITY, id bigint, pad text) USING column_only",
        "CREATE TABLE held_seen (n bigint, id bigint)",
        "CREATE FUNCTION held_saw() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF NEW.id % 100 = 0 THEN INSERT INTO held_seen VALUES (NEW.n, NEW.id); END IF; RETURN NEW; END $$",
        "CREATE TRIGGER held_t BEFORE INSERT ON held_into FOR EACH ROW EXECUTE FUNCTION held_saw()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let insert = "INSERT INTO held_into (id, pad) SELECT id, pad FROM held_from ORDER BY id";
    let copies = ["COPY (SELECT id, pad FROM held_from ORDER BY pad) TO STDOUT", "COPY held_from TO STDOUT"];

    ok(&db, &mut s, "SET statement_memory = '2MB'").await;
    for sql in copies {
        let (text, done) = copied(&db, &mut s, sql).await;
        match done {
            Ok(tag) => assert_eq!((tag.as_str(), text.iter().filter(|b| **b == b'\n').count()), ("COPY 600", 600), "{sql}"),
            Err(e) => assert!(e.contains("53200"), "{sql}: {e}"),
        }
    }
    let done = super::owner_tests::send(&db, &mut s, insert).await;
    ok(&db, &mut s, "RESET statement_memory").await;
    let there = line(&db, &mut s, "SELECT (SELECT count(*) FROM held_into), (SELECT count(*) FROM held_seen)").await;
    match done {
        Ok(_) => assert_eq!(there, "600|6"),
        Err(e) => assert!(e.contains("53200") && there == "0|0", "{e}: {there}"),
    }
    ok(&db, &mut s, "TRUNCATE held_into, held_seen").await;

    ok(&db, &mut s, "SET statement_memory = '256MB'").await;
    for sql in copies {
        let (text, done) = copied(&db, &mut s, sql).await;
        assert_eq!(done.as_deref(), Ok("COPY 600"), "{sql}");
        assert_eq!(text.iter().filter(|b| **b == b'\n').count(), 600, "{sql}");
    }
    assert_eq!(tag(&db, &mut s, insert).await, "INSERT 0 600");
    ok(&db, &mut s, "RESET statement_memory").await;
    // (The refused statement used numbers of its own.)
    let stored = "SELECT count(*), sum(id), min(length(pad)), max(length(pad)), count(DISTINCT n), max(n - id) - min(n - id) FROM held_into";
    assert_eq!(line(&db, &mut s, stored).await, "600|180300|7000|7000|600|0");
    let seen = "SELECT count(*), sum(id), max(n - id) - min(n - id) FROM held_seen";
    assert_eq!(line(&db, &mut s, seen).await, "6|2100|0");
}

/// The columns an INSERT … SELECT may not give, and those it drops, on a
/// table with triggers, whose rows are read one at a time.
#[tokio::test(flavor = "multi_thread")]
async fn a_querys_rows_for_triggers_keep_their_columns() {
    use super::columnar_settle_tests::{failed, tag};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE given (n int GENERATED ALWAYS AS IDENTITY, a int, b int DEFAULT 7, g int GENERATED ALWAYS AS (a * 2) STORED)",
        "CREATE FUNCTION given_up() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.a := NEW.a + 10; RETURN NEW; END $$",
        "CREATE TRIGGER given_t BEFORE INSERT ON given FOR EACH ROW EXECUTE FUNCTION given_up()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in ["INSERT INTO given (n, a) SELECT i, i FROM generate_series(50, 52) i", "INSERT INTO given (a, g) SELECT i, i FROM generate_series(1, 2) i"] {
        let refused = failed(&db, &mut s, sql).await;
        assert!(refused.contains("428C9"), "{sql}: {refused}");
    }
    let dropped = "INSERT INTO given (n, a) OVERRIDING USER VALUE SELECT i, i FROM generate_series(50, 52) i";
    assert_eq!(tag(&db, &mut s, dropped).await, "INSERT 0 3");
    let kept = "INSERT INTO given (n, a) OVERRIDING SYSTEM VALUE SELECT i, i FROM generate_series(60, 61) i";
    assert_eq!(tag(&db, &mut s, kept).await, "INSERT 0 2");
    assert_eq!(tag(&db, &mut s, "INSERT INTO given (a) SELECT 1 WHERE false").await, "INSERT 0 0");
    assert_eq!(line(&db, &mut s, "SELECT string_agg(concat_ws(' ', a, b, g), ',' ORDER BY a) FROM given").await, "60 7 120,61 7 122,62 7 124,70 7 140,71 7 142");
    assert_eq!(line(&db, &mut s, "SELECT string_agg(n::text, ',' ORDER BY n) FROM given WHERE n >= 50").await, "60,61");
}

/// The defaults of a row are worked out when its turn comes, between the
/// triggers of the rows before and after it.
#[tokio::test(flavor = "multi_thread")]
async fn each_rows_defaults_come_before_its_own_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SEQUENCE os_s",
        "CREATE TABLE od (a int, n bigint DEFAULT nextval('os_s'), t bigint)",
        "CREATE FUNCTION od_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.t := nextval('os_s'); RETURN NEW; END $$",
        "CREATE TRIGGER od_t BEFORE INSERT ON od FOR EACH ROW EXECUTE FUNCTION od_f()",
        "INSERT INTO od (a) SELECT i FROM generate_series(1, 2) i",
        "INSERT INTO od (a) VALUES (3), (4)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(line(&db, &mut s, "SELECT string_agg(concat_ws(' ', a, n, t), ',' ORDER BY a) FROM od").await, "1 1 2,2 3 4,3 5 6,4 7 8");
}

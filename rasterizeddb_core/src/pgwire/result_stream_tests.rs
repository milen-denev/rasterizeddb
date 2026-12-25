//! Rows sent while their scan runs (`result_stream`, `row::row_stream`)
//! are the rows the whole answer would have held.

use std::sync::atomic::Ordering;

use tokio::io::AsyncReadExt;

use super::owner_tests::{Session, ok, session};
use super::*;
use crate::core::row::row_stream;

const ROWS: i64 = 30_000;

struct Reply {
    described: usize,
    rows: Vec<Vec<Option<String>>>,
    tag: Option<String>,
    error: Option<String>,
}

/// Runs `sql`, reading its reply as it is written, `pause` after the first
/// row.
async fn ask(db: &Arc<Database>, s: &mut Session, sql: &str, pause: std::time::Duration) -> Reply {
    let Session { state, server, client, .. } = s;
    let run = Box::pin(execute_recorded(db, state, server, sql, &[], false, None));
    let read = async {
        let mut reply = Reply { described: 0, rows: Vec::new(), tag: None, error: None };
        while reply.tag.is_none() && reply.error.is_none() {
            let kind = client.read_u8().await.unwrap();
            let len = client.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            client.read_exact(&mut body).await.unwrap();
            match kind {
                b'T' => reply.described += 1,
                b'C' => reply.tag = Some(String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()),
                b'E' => reply.error = Some(String::from_utf8_lossy(&body).into_owned()),
                b'D' => {
                    let mut at = 2;
                    let mut row = Vec::new();
                    for _ in 0..i16::from_be_bytes([body[0], body[1]]) {
                        let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                        at += 4;
                        row.push((l >= 0).then(|| {
                            let text = String::from_utf8_lossy(&body[at..at + l as usize]).into_owned();
                            at += l as usize;
                            text
                        }));
                    }
                    reply.rows.push(row);
                    if reply.rows.len() == 1 {
                        tokio::time::sleep(pause).await;
                    }
                }
                _ => {}
            }
        }
        reply
    };
    let (ran, reply) = tokio::join!(run, read);
    ran.unwrap_or_else(|e| panic!("{sql}: {e}"));
    reply
}

async fn filled() -> (Arc<Database>, Session) {
    let db = crate::replication::test_support::in_memory_database().await;
    let s = filled_in(&db).await;
    (db, s)
}

/// The table `big`, made in `db`.
async fn filled_in(db: &Arc<Database>) -> Session {
    row_stream::set_threshold(1);
    let mut s = session(db);
    ok(db, &mut s, "CREATE TABLE big (id INT NOT NULL PRIMARY KEY, note TEXT, pad TEXT NOT NULL, kind INT NOT NULL)").await;
    ok(
        db,
        &mut s,
        &format!(
            "INSERT INTO big (id, note, pad, kind) SELECT n, CASE WHEN n % 3 = 0 THEN NULL ELSE 'n' || n END, \
             repeat('x', 100), n % 2 FROM generate_series(1, {ROWS}) AS g(n)"
        ),
    )
    .await;
    s
}

fn check(reply: &Reply, ids: impl Iterator<Item = i64>) {
    assert_eq!(reply.error, None);
    assert_eq!(reply.described, 1);
    let mut got: Vec<(i64, Option<String>)> = reply
        .rows
        .iter()
        .map(|r| {
            assert_eq!(r.len(), 3, "a column the client did not ask for");
            assert_eq!(r[2].as_deref().map(str::len), Some(100));
            (r[0].as_deref().unwrap().parse().unwrap(), r[1].clone())
        })
        .collect();
    got.sort();
    let want: Vec<(i64, Option<String>)> = ids.map(|n| (n, (n % 3 != 0).then(|| format!("n{n}")))).collect();
    assert!(got == want, "{} rows, wanted {}", got.len(), want.len());
    assert_eq!(reply.tag.as_deref(), Some(format!("SELECT {}", want.len()).as_str()));
}

const NOW: std::time::Duration = std::time::Duration::ZERO;

/// Every row once, NULLs as NULLs, under one description, whichever columns
/// the condition reads; and in a block, with the block's own rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_result_is_the_whole_result() {
    let (db, mut s) = filled().await;
    let before = result_stream::RESULTS.load(Ordering::Relaxed);
    check(&ask(&db, &mut s, "SELECT id, note, pad FROM big", NOW).await, 1..=ROWS);
    check(&ask(&db, &mut s, "SELECT id, note, pad FROM big WHERE kind = 1", NOW).await, (1..=ROWS).filter(|n| n % 2 == 1));
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM big WHERE id > 29990").await;
    check(&ask(&db, &mut s, "SELECT id, note, pad FROM big", NOW).await, 1..=29_990);
    ok(&db, &mut s, "ROLLBACK").await;
    assert!(result_stream::RESULTS.load(Ordering::Relaxed) >= before + 3, "the results were not streamed");
}

/// A client that stops reading for longer than the scan waits gets the rest
/// from memory, and the table is free meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_pauses_gets_every_row() {
    let (db, mut s) = filled().await;
    check(&ask(&db, &mut s, "SELECT id, note, pad FROM big", std::time::Duration::from_secs(2)).await, 1..=ROWS);
}

/// An error met with rows sent ends the result: no completion follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_after_rows_ends_the_result() {
    let (db, mut s) = filled().await;
    let reply = ask(&db, &mut s, "SELECT id, note, pad FROM big WHERE 10 / (id - 29999) < 100", NOW).await;
    assert!(reply.error.as_deref().is_some_and(|e| e.contains("22012")), "{:?} {:?}", reply.error, reply.tag);
    // And the session goes on.
    check(&ask(&db, &mut s, "SELECT id, note, pad FROM big", NOW).await, 1..=ROWS);
}

/// Computed columns, constants and the NULLs in them are worked out for each
/// row as it goes out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn computed_columns_are_streamed() {
    let (db, mut s) = filled().await;
    let before = result_stream::RESULTS.load(Ordering::Relaxed);
    check(&ask(&db, &mut s, "SELECT id + 0 AS id, lower(upper(note)) AS note, repeat('x', 100) AS pad FROM big", NOW).await, 1..=ROWS);
    check(&ask(&db, &mut s, "SELECT id, note || '' AS note, pad FROM big WHERE kind = 1", NOW).await, (1..=ROWS).filter(|n| n % 2 == 1));
    // Slots before, between and after stored columns; the condition reads a
    // column that is not asked for.
    let sql = "SELECT 'k' AS k, id, CASE WHEN note IS NULL THEN -1 ELSE id * 2 END AS c, note, 1.50 AS n, pad FROM big WHERE kind = 0";
    let streamed = ask(&db, &mut s, sql, NOW).await;
    assert!(result_stream::RESULTS.load(Ordering::Relaxed) >= before + 3, "the results were not streamed");
    // A read with a limit is not streamed.
    let whole = ask(&db, &mut s, &format!("{sql} LIMIT 1000000"), NOW).await;
    assert_eq!((streamed.error, streamed.described, streamed.tag), (None, 1, whole.tag));
    let sorted = |mut rows: Vec<Vec<Option<String>>>| {
        rows.sort();
        rows
    };
    let rows = sorted(streamed.rows);
    assert_eq!(rows.len() as i64, ROWS / 2);
    assert!(rows == sorted(whole.rows));
    let six = rows.iter().find(|r| r[1].as_deref() == Some("6")).unwrap();
    assert_eq!(six[..5].iter().map(Option::as_deref).collect::<Vec<_>>(), [Some("k"), Some("6"), Some("-1"), None, Some("1.50")]);
}

/// A value that cannot be computed is the statement's error, whether or not
/// rows went out before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_in_a_computed_column_ends_the_result() {
    let (db, mut s) = filled().await;
    let reply = ask(&db, &mut s, "SELECT id, 10 / (id - 29999) AS q, pad FROM big", NOW).await;
    assert!(reply.error.as_deref().is_some_and(|e| e.contains("22012")), "{:?} {:?}", reply.error, reply.tag);
    check(&ask(&db, &mut s, "SELECT id, note, pad FROM big", NOW).await, 1..=ROWS);
}

/// What has to be worked out over all the rows is not streamed, and is
/// answered as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_that_needs_all_its_rows_keeps_its_order() {
    let (db, mut s) = filled().await;
    let reply = ask(&db, &mut s, "SELECT id, note, pad FROM big ORDER BY id DESC", NOW).await;
    let ids: Vec<i64> = reply.rows.iter().map(|r| r[0].as_deref().unwrap().parse().unwrap()).collect();
    assert!(ids.iter().copied().eq((1..=ROWS).rev()), "{} rows", ids.len());
    let reply = ask(&db, &mut s, "SELECT id, note, pad FROM big LIMIT 20000", NOW).await;
    assert_eq!(reply.rows.len(), 20_000);
    let reply = ask(&db, &mut s, "SELECT DISTINCT kind FROM big", NOW).await;
    assert_eq!(reply.rows.len(), 2);
}

/// The rest of a result whose client stopped reading waits in a file, and
/// every row of it comes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_slow_client_leaves_waits_in_a_file() {
    let (db, mut s) = filled().await;
    ok(&db, &mut s, "CREATE TABLE wide AS SELECT id, repeat('y', 1000) AS pad FROM big WHERE id <= 20000").await;
    let before = result_rest::FILED.load(Ordering::Relaxed);
    for sql in ["SELECT id, pad FROM wide", "SELECT id + 0 AS id, pad || '' AS pad FROM wide"] {
        let reply = ask(&db, &mut s, sql, std::time::Duration::from_secs(2)).await;
        assert_eq!((reply.error, reply.described, reply.tag.as_deref()), (None, 1, Some("SELECT 20000")), "{sql}");
        let ids: std::collections::BTreeSet<i64> = reply.rows.iter().map(|r| r[0].as_deref().unwrap().parse().unwrap()).collect();
        assert!(ids.into_iter().eq(1..=20_000), "{sql}");
        assert!(reply.rows.iter().all(|r| r[1].as_deref().map(str::len) == Some(1000)), "{sql}");
    }
    assert!(result_rest::FILED.load(Ordering::Relaxed) >= before + 2, "nothing waited in a file");
}

/// Runs a `COPY … TO STDOUT`, reading it as it is written: whether it was
/// announced, the lines, and the tag or the error.
pub(super) async fn copy_out(db: &Arc<Database>, s: &mut Session, sql: &str) -> (bool, Vec<String>, Result<String, String>) {
    let Session { state, server, client, .. } = s;
    let run = Box::pin(execute_recorded(db, state, server, sql, &[], false, None));
    let read = async {
        let (mut announced, mut data) = (false, Vec::new());
        loop {
            let kind = client.read_u8().await.unwrap();
            let len = client.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            client.read_exact(&mut body).await.unwrap();
            let text = String::from_utf8_lossy(&body).into_owned();
            match kind {
                b'H' => announced = true,
                b'd' => data.push(text.trim_end_matches('\n').to_string()),
                b'C' => return (announced, data, Ok(text.trim_end_matches('\0').to_string())),
                b'E' => return (announced, data, Err(text)),
                _ => {}
            }
        }
    };
    let (ran, reply) = tokio::join!(run, read);
    ran.unwrap_or_else(|e| panic!("{sql}: {e}"));
    reply
}

/// A copy goes out while its rows are read, every row once; one that fails
/// has no completion, and the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_is_sent_as_it_is_read() {
    let (db, mut s) = filled().await;
    let before = result_stream::RESULTS.load(Ordering::Relaxed);
    for (sql, want) in [
        ("COPY big (id, note) TO STDOUT", ROWS),
        ("COPY (SELECT id, note FROM big WHERE id <= 25000) TO STDOUT", 25_000),
    ] {
        let (announced, mut lines, ended) = copy_out(&db, &mut s, sql).await;
        assert!(announced, "{sql}");
        assert_eq!(ended, Ok(format!("COPY {want}")), "{sql}");
        lines.sort_by_key(|l| l.split('\t').next().unwrap().parse::<i64>().unwrap());
        let made = (1..=want).map(|n| if n % 3 == 0 { format!("{n}\t\\N") } else { format!("{n}\tn{n}") });
        assert!(lines.into_iter().eq(made), "{sql}");
    }
    assert!(result_stream::RESULTS.load(Ordering::Relaxed) >= before + 2, "the copies were not streamed");
    let (_, _, ended) = copy_out(&db, &mut s, "COPY (SELECT id, pad FROM big WHERE 10 / (id - 29999) < 100) TO STDOUT").await;
    assert!(ended.as_ref().is_err_and(|e| e.contains("22012")), "{ended:?}");
    // An order is kept, no rows are announced all the same, and a query that
    // fails at once is its error alone.
    let (_, lines, _) = copy_out(&db, &mut s, "COPY (SELECT id FROM big ORDER BY id DESC LIMIT 3) TO STDOUT").await;
    assert_eq!(lines, ["30000", "29999", "29998"]);
    let (announced, lines, ended) = copy_out(&db, &mut s, "COPY (SELECT id, note FROM big WHERE id < 0) TO STDOUT WITH (FORMAT csv, HEADER)").await;
    assert_eq!((announced, lines, ended), (true, vec!["id,note".to_string()], Ok("COPY 0".to_string())));
    let (announced, lines, ended) = copy_out(&db, &mut s, "COPY (SELECT nothing FROM big) TO STDOUT").await;
    assert!(!announced && lines.is_empty() && ended.as_ref().is_err_and(|e| e.contains("42703")), "{ended:?}");
}

fn sorted(reply: Reply) -> Vec<Vec<Option<String>>> {
    let mut rows = reply.rows;
    rows.sort();
    rows
}

/// A partitioned table's rows go out as its partitions are read: every row
/// once, retyped, trimmed and computed as a plain table's are. (On disk: hash
/// partitions are refused in memory.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_table_is_streamed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "streamed_parts").await);
    let mut s = filled_in(&db).await;
    ok(&db, &mut s, "CREATE TABLE hashed (id INT PRIMARY KEY, note TEXT, pad TEXT NOT NULL, kind INT NOT NULL) PARTITION BY HASH (id) PARTITIONS 6").await;
    ok(&db, &mut s, "CREATE TABLE ranged (id INT, note TEXT, pad TEXT NOT NULL, kind INT NOT NULL) PARTITION BY RANGE (id)").await;
    for (n, (from, to)) in [(0, 10_000), (10_000, 20_000), (20_000, 40_000)].into_iter().enumerate() {
        ok(&db, &mut s, &format!("CREATE TABLE ranged_{n} PARTITION OF ranged FOR VALUES FROM ({from}) TO ({to})")).await;
    }
    for t in ["hashed", "ranged"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT * FROM big")).await;
        let before = result_stream::RESULTS.load(Ordering::Relaxed);
        let mut streamed = 0;
        // More than once: a statement seen before runs from its learned parse.
        for _ in 0..3 {
            check(&ask(&db, &mut s, &format!("SELECT id, note, pad FROM {t}"), NOW).await, 1..=ROWS);
            check(&ask(&db, &mut s, &format!("SELECT id, note, pad FROM {t} WHERE kind = 1"), NOW).await, (1..=ROWS).filter(|n| n % 2 == 1));
            streamed += 2;
        }
        check(&ask(&db, &mut s, &format!("SELECT x.id + 0 AS id, x.note, x.pad FROM {t} x"), NOW).await, 1..=ROWS);
        streamed += 1;
        assert!(result_stream::RESULTS.load(Ordering::Relaxed) >= before + streamed, "{t} was not streamed");
        // One snapshot: the block's own rows, in every partition or in none.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id > 29990")).await;
        check(&ask(&db, &mut s, &format!("SELECT id, note, pad FROM {t}"), NOW).await, 1..=29_990);
        ok(&db, &mut s, "ROLLBACK").await;
        // A client that pauses gets every row all the same.
        check(&ask(&db, &mut s, &format!("SELECT id, note, pad FROM {t}"), std::time::Duration::from_secs(2)).await, 1..=ROWS);
        // Order and limit are what they were, and an error ends it.
        let reply = ask(&db, &mut s, &format!("SELECT id, note, pad FROM {t} ORDER BY id DESC"), NOW).await;
        let ids: Vec<i64> = reply.rows.iter().map(|r| r[0].as_deref().unwrap().parse().unwrap()).collect();
        assert!(ids.iter().copied().eq((1..=ROWS).rev()), "{t}: {} rows", ids.len());
        let reply = ask(&db, &mut s, &format!("SELECT id FROM {t} ORDER BY id LIMIT 2 OFFSET 19999"), NOW).await;
        assert_eq!(sorted(reply), [[Some("20000".to_string())], [Some("20001".to_string())]], "{t}");
        assert_eq!(ask(&db, &mut s, &format!("SELECT id FROM {t} LIMIT 25000"), NOW).await.rows.len(), 25_000, "{t}");
        let reply = ask(&db, &mut s, &format!("SELECT id, note, pad FROM {t} WHERE 10 / (id - 29999) < 100"), NOW).await;
        assert!(reply.error.as_deref().is_some_and(|e| e.contains("22012")), "{t}: {:?} {:?}", reply.error, reply.tag);
        // A copy of the table is the same read.
        let (_, lines, ended) = copy_out(&db, &mut s, &format!("COPY {t} (id, note) TO STDOUT")).await;
        assert_eq!((lines.len() as i64, ended), (ROWS, Ok(format!("COPY {ROWS}"))), "{t}");
    }
}

/// A partition attached with its columns in other places, for the ones it
/// lost, and values that are only right with their type or scale: as
/// PostgreSQL 18 gives them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitions_give_the_parents_columns() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE m (k int, n numeric(8,2), c char(4), b bigint, t timestamptz) PARTITION BY RANGE (k)",
        "CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE m2 (x int, k int, n numeric(8,2), gone text, c char(4), b bigint, t timestamptz)",
        "ALTER TABLE m2 DROP COLUMN x",
        "ALTER TABLE m2 DROP COLUMN gone",
        "ALTER TABLE m ATTACH PARTITION m2 FOR VALUES FROM (10) TO (20)",
        "INSERT INTO m VALUES (1, 1.5, 'ab', 9000000000, '2026-01-02 03:04:05+00'), (11, 20, 'c', NULL, NULL), (12, NULL, NULL, 7, NULL)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, want) in [
        ("SELECT * FROM m", vec!["1|1.50|ab  |9000000000|2026-01-02 03:04:05+00", "11|20.00|c   ||", "12|||7|"]),
        ("SELECT m.*, k FROM m WHERE k > 10", vec!["11|20.00|c   |||11", "12|||7||12"]),
        ("SELECT n * 2, b AS big, 'x' FROM m AS z WHERE z.k <> 12;", vec!["3.00|9000000000|x", "40.00||x"]),
        ("SELECT n FROM m WHERE n IS NOT NULL", vec!["1.50", "20.00"]),
        ("SELECT k FROM m WHERE k > 1 -- all but one", vec!["11", "12"]),
        ("SELECT k /* the key */ FROM m /* all */", vec!["1", "11", "12"]),
        // Nothing of a row alone: read as before.
        ("SELECT DISTINCT c IS NULL FROM m ORDER BY 1", vec!["f", "t"]),
        ("SELECT max(b) FROM m WHERE k > 0", vec!["9000000000"]),
        ("SELECT k FROM m WHERE k > 1 ORDER BY k DESC LIMIT 1", vec!["12"]),
    ] {
        let reply = ask(&db, &mut s, sql, NOW).await;
        assert_eq!(reply.error, None, "{sql}");
        let got: Vec<String> = reply
            .rows
            .into_iter()
            .map(|row| row.into_iter().map(Option::unwrap_or_default).collect::<Vec<_>>().join("|"))
            .collect();
        assert_eq!(got, want, "{sql}");
    }
}

/// Rows that waited for their client in a file when the read failed at a
/// later one: who takes the rows in parts has them all before the error.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_error_comes_after_the_rows_in_the_file() {
    use crate::core::row::late_error;
    use crate::core::row::row::{Column, Row, RowColumns};
    use row_stream::{Offered, RowStream, Statement};

    let row = |n: i32| {
        let mut data = crate::memory_pool::MEMORY_POOL.acquire(4);
        data.into_slice_mut().copy_from_slice(&n.to_le_bytes());
        let mut columns = RowColumns::new();
        columns.push(Column { schema_id: 0, data, column_type: DbType::I32 });
        let mut out = Vec::new();
        Row { position: 0, columns, length: 0 }.extend_serialized(&mut out);
        out
    };
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let (rows, chunks) = RowStream::new(Statement::Learned);
    rows.wait_no_more();
    let scan = rows.clone();
    let read = async {
        for n in 1..=3 {
            assert!(matches!(scan.offer(row(n)).await, Offered::Sent));
        }
        [&[3u8][..], b"division by zero"].concat()
    };
    let under = result_stream::Description { fields: None, scales: None, of: None };
    let mut client = std::io::Cursor::new(Vec::new());
    let sent = result_stream::run(&db, &mut s.state, &mut client, "SELECT 1", (rows, chunks), read, under, &[], false);
    let (sent, late) = late_error::watching(sent).await;
    assert!(matches!(sent.unwrap(), result_stream::Ended::Answered));
    assert_eq!(late.as_deref(), Some("division by zero"));
    let said = client.into_inner();
    let mut kinds = Vec::new();
    let mut at = 0;
    while at < said.len() {
        kinds.push(said[at] as char);
        at += 1 + u32::from_be_bytes(said[at + 1..at + 5].try_into().unwrap()) as usize;
    }
    assert_eq!(kinds, ['T', 'D', 'D', 'D', 'C']);
}

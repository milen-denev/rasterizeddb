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
    row_stream::set_threshold(1);
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE big (id INT NOT NULL PRIMARY KEY, note TEXT, pad TEXT NOT NULL, kind INT NOT NULL)").await;
    ok(
        &db,
        &mut s,
        &format!(
            "INSERT INTO big (id, note, pad, kind) SELECT n, CASE WHEN n % 3 = 0 THEN NULL ELSE 'n' || n END, \
             repeat('x', 100), n % 2 FROM generate_series(1, {ROWS}) AS g(n)"
        ),
    )
    .await;
    (db, s)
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

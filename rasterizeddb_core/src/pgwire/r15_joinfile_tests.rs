//! Cursors and portals over joins whose rows do not stay in memory, arrays
//! made of a case-insensitive column in a `WHERE`, and columns of a `WITH`
//! item beside an aggregate, each with PostgreSQL 18's answer. Driven as a
//! client drives it.

use std::sync::atomic::Ordering;

use rclite::Arc;
use tokio::io::AsyncReadExt;

use super::feature_round_tests::{db, db_for, ok, q};
use super::owner_tests::{Session, session};
use super::{handle_bind, handle_execute, handle_parse};
use crate::core::database::Database;
use crate::core::rql::join_parts;

/// The rows of `sql`, each as its cells with commas between, or `!` and the
/// code it fails with.
async fn answer(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    match q(db, s, sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
            .collect(),
        Err(e) => vec![format!("!{}", e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(""))],
    }
}

/// Runs each statement in turn: `!` before one that has to run, and beside
/// any other PostgreSQL's rows. Says every one that differs.
async fn agree(cases: &[(&str, &[&str])]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        if let Some(sql) = sql.strip_prefix('!') {
            ok(&db, &mut s, sql).await;
            continue;
        }
        let given = answer(&db, &mut s, sql).await;
        if given != *expected {
            wrong.push(format!("{sql}\n  PostgreSQL {expected:?}\n  here       {given:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The storages the same queries are asked of.
fn storages() -> Vec<&'static str> {
    let mut kinds = vec!["", " PARTITION BY HASH (id)"];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.extend([" USING columnar", " USING column_only"]);
    }
    kinds
}

/// `ja`, 40,000 rows and 12 MB of `storage`, and `jb`, 3,000 small ones.
async fn joined_tables(db: &Arc<Database>, s: &mut Session, storage: &str) {
    ok(db, s, &format!("CREATE TABLE ja (id INT PRIMARY KEY, k INT NOT NULL, pad TEXT NOT NULL){storage}")).await;
    if storage.contains("PARTITION") {
        for part in 0..2 {
            ok(db, s, &format!("CREATE TABLE ja{part} PARTITION OF ja FOR VALUES WITH (MODULUS 2, REMAINDER {part})")).await;
        }
    }
    ok(db, s, "CREATE TABLE jb (id INT PRIMARY KEY, w INT NOT NULL)").await;
    ok(db, s, "INSERT INTO ja SELECT g, g % 5000, repeat('x', 300) FROM generate_series(1, 40000) g").await;
    ok(db, s, "INSERT INTO jb SELECT g, g * 2 FROM generate_series(1, 3000) g").await;
}

/// The rows the cursor `c` has left. (As many at a time as the pipe holds.)
async fn all(db: &Arc<Database>, s: &mut Session) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    loop {
        let some = ok(db, s, "FETCH 2000 FROM c").await;
        let last = some.len() < 2000;
        rows.extend(some);
        if last {
            return rows;
        }
    }
}

/// How many rows there are, and the sums of their first two columns.
fn sums(rows: &[Vec<Option<String>>]) -> (usize, i64, i64) {
    let sum = |i: usize| rows.iter().filter_map(|r| r[i].as_ref()).map(|v| v.parse::<i64>().unwrap()).sum();
    (rows.len(), sum(0), sum(1))
}

/// A cursor over a join gives each of its rows once, whatever relation is
/// read in parts, and none its block writes later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_over_a_join_gives_all_of_its_rows() {
    let queries: [(&str, (usize, i64, i64)); 10] = [
        ("SELECT ja.id, jb.w, ja.pad FROM ja JOIN jb ON ja.k = jb.id", (24_000, 456_012_000, 72_024_000)),
        ("SELECT ja.id, jb.w, ja.pad FROM ja LEFT JOIN jb ON ja.k = jb.id", (40_000, 800_020_000, 72_024_000)),
        ("SELECT ja.id, jb.w, ja.pad FROM jb LEFT JOIN ja ON ja.k = jb.id + 4000", (9_993, 175_824_000, 15_996_000)),
        ("SELECT ja.id, jb.w, ja.pad FROM ja JOIN jb ON ja.k = jb.id WHERE ja.id + jb.w > 9000", (19_667, 443_956_389, 61_242_778)),
        ("SELECT ja.id, jb.w, ja.pad FROM ja, jb WHERE ja.k = jb.id AND ja.id % 3 = 0", (8_000, 152_004_000, 24_008_000)),
        ("SELECT ja.id, jb.w, ja.pad FROM ja RIGHT JOIN jb ON ja.k = jb.id + 1000", (24_000, 480_012_000, 72_024_000)),
        ("SELECT ja.id, jb.w, ja.pad FROM ja FULL JOIN jb ON ja.k = jb.id + 4000", (42_001, 800_020_000, 15_996_000)),
        ("SELECT ja.id, jb.w, ja.pad FROM ja CROSS JOIN jb WHERE jb.id <= 2", (80_000, 1_600_040_000, 240_000)),
        ("SELECT x.id, y.id, x.pad FROM ja x JOIN ja y ON x.id = y.id + 1", (39_999, 800_019_999, 799_980_000)),
        (
            "SELECT ja.id, jb.w, ja.pad FROM ja JOIN jb ON ja.k = jb.id \
             UNION ALL SELECT ja.id, 1, 'z' FROM ja LEFT JOIN jb ON ja.k = jb.id WHERE jb.id IS NULL",
            (40_000, 800_020_000, 72_040_000),
        ),
    ];
    for storage in storages() {
        let db = db_for(storage).await;
        let mut s = session(&db);
        joined_tables(&db, &mut s, storage).await;
        // Every form of a plain table, and of the others the first five.
        let asked = if storage.is_empty() { &queries[..] } else { &queries[..5] };
        for (query, want) in asked {
            let (joins, parts) = (join_parts::JOINS.load(Ordering::Relaxed), join_parts::PARTS.load(Ordering::Relaxed));
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("DECLARE c SCROLL CURSOR FOR {query}")).await;
            // (The columnar engine joins its tables itself.)
            if !storage.contains("USING") && query.contains("ja LEFT JOIN jb ON ja.k = jb.id") {
                assert!(join_parts::JOINS.load(Ordering::Relaxed) > joins, "{storage}: {query}: not read in parts");
                assert!(join_parts::PARTS.load(Ordering::Relaxed) > parts + 1, "{storage}: {query}: read as one part");
            }
            ok(&db, &mut s, "INSERT INTO ja VALUES (50000, 1, 'new')").await;
            ok(&db, &mut s, "DELETE FROM jb WHERE id < 100").await;
            let rows = all(&db, &mut s).await;
            assert_eq!(sums(&rows), *want, "{storage}: {query}");
            // Back to rows given before: the same.
            assert_eq!(ok(&db, &mut s, "FETCH BACKWARD 3 FROM c").await, rows[rows.len() - 3..].iter().rev().cloned().collect::<Vec<_>>());
            assert_eq!(ok(&db, &mut s, "FETCH ABSOLUTE 7000 FROM c").await, rows[6999..7000]);
            assert_eq!(ok(&db, &mut s, "FETCH FIRST FROM c").await, rows[..1]);
            assert_eq!(ok(&db, &mut s, "FETCH LAST FROM c").await, rows[rows.len() - 1..]);
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(answer(&db, &mut s, "FETCH FROM c").await, ["!34000"]);
        }
        // Past its block, which wrote what it reads.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c CURSOR WITH HOLD FOR {}", queries[0].0)).await;
        ok(&db, &mut s, "DELETE FROM jb").await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(sums(&all(&db, &mut s).await), queries[0].1, "{storage}: held");
        ok(&db, &mut s, "CLOSE c").await;
    }
}

/// A join of two small tables with many rows is sorted over a file, and a
/// row a joined cursor stands on is written by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joined_cursors_sort_and_write_their_rows() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sa (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO sa SELECT g, g % 7 FROM generate_series(1, 300) g").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c SCROLL CURSOR FOR SELECT x.id, y.id FROM sa x CROSS JOIN sa y ORDER BY y.id DESC, x.id").await;
    assert_eq!(answer(&db, &mut s, "FETCH 2 FROM c").await, ["1,300", "2,300"]);
    assert_eq!(answer(&db, &mut s, "FETCH ABSOLUTE 301 FROM c").await, ["1,299"]);
    assert_eq!(answer(&db, &mut s, "FETCH LAST FROM c").await, ["300,1"]);
    ok(&db, &mut s, "CLOSE c").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT x.id, y.v FROM sa x JOIN sa y ON x.id = y.id WHERE x.id < 4 ORDER BY x.id FOR UPDATE OF x").await;
    assert_eq!(answer(&db, &mut s, "FETCH 2 FROM c").await, ["1,1", "2,2"]);
    ok(&db, &mut s, "UPDATE sa SET v = -1 WHERE CURRENT OF c").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(answer(&db, &mut s, "SELECT id FROM sa WHERE v = -1").await, ["2"]);
}

/// What a join holds is the statement's: past `statement_memory` it is
/// refused, and the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_over_a_join_keeps_to_the_statements_memory() {
    let db = db().await;
    let mut s = session(&db);
    joined_tables(&db, &mut s, "").await;
    ok(&db, &mut s, "SET statement_memory = '1MB'").await;
    ok(&db, &mut s, "BEGIN").await;
    let grouped = "DECLARE c CURSOR FOR SELECT count(*), x.pad FROM ja x JOIN ja y ON x.k = y.k GROUP BY x.pad, x.id";
    let mut said = answer(&db, &mut s, grouped).await;
    if said.is_empty() {
        said = answer(&db, &mut s, "FETCH 1 FROM c").await;
    }
    assert_eq!(said, ["!53200"]);
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "RESET statement_memory").await;
    assert_eq!(answer(&db, &mut s, "SELECT count(*) FROM ja JOIN jb ON ja.k = jb.id").await, ["24000"]);
}

/// The tags of the messages up to one of `ends`, and the rows among them.
async fn page(s: &mut Session, ends: &[u8]) -> (usize, i64, u8) {
    let (mut rows, mut sum) = (0, 0);
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        if kind == b'D' {
            let size = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
            sum += std::str::from_utf8(&body[6..6 + size]).unwrap().parse::<i64>().unwrap();
            rows += 1;
        }
        if ends.contains(&kind) || kind == b'E' {
            return (rows, sum, kind);
        }
    }
}

/// `Execute` with a row limit, as JDBC's `setFetchSize` asks: page after page
/// of one result, none of it lost or given twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_portal_read_in_pages_gives_each_row_once() {
    let db = db().await;
    let mut s = session(&db);
    joined_tables(&db, &mut s, "").await;
    let filed = super::result_rest::FILED.load(Ordering::Relaxed);
    ok(&db, &mut s, "BEGIN").await;
    let read = "SELECT ja.id, jb.w, ja.pad FROM ja JOIN jb ON ja.k = jb.id";
    handle_parse(&db, &mut s.state, &mut s.server, &[&b"\0"[..], read.as_bytes(), &b"\0\0\0"[..]].concat()).await.unwrap();
    page(&mut s, b"1").await;
    handle_bind(&db, &mut s.state, &mut s.server, b"p\0\0\0\0\0\0\0\0".to_vec()).await.unwrap();
    page(&mut s, b"2").await;
    let (mut rows, mut sum) = (0, 0);
    for (limit, want, end) in [(1i32, 1, b's'), (1999, 1999, b's'), (1000, 1000, b's')] {
        let execute = [&b"p\0"[..], &limit.to_be_bytes()[..]].concat();
        Box::pin(handle_execute(&db, &mut s.state, &mut s.server, &execute)).await.unwrap();
        let said = page(&mut s, b"sC").await;
        assert_eq!((said.0, said.2), (want, end));
        rows += said.0;
        sum += said.1;
    }
    assert!(super::result_rest::FILED.load(Ordering::Relaxed) > filed, "the rest of the portal is in memory");
    // The block's own write is not the portal's.
    ok(&db, &mut s, "DELETE FROM ja").await;
    // By its name too.
    assert_eq!(answer(&db, &mut s, "MOVE 0 FROM p").await, Vec::<String>::new());
    let some = ok(&db, &mut s, "FETCH 1000 FROM p").await;
    rows += some.len();
    sum += some.iter().map(|r| r[0].as_ref().unwrap().parse::<i64>().unwrap()).sum::<i64>();
    while rows < 24_000 {
        Box::pin(handle_execute(&db, &mut s.state, &mut s.server, &[&b"p\0"[..], &1000i32.to_be_bytes()[..]].concat())).await.unwrap();
        let said = page(&mut s, b"sC").await;
        rows += said.0;
        sum += said.1;
        if said.2 == b'C' || said.0 == 0 {
            break;
        }
    }
    assert_eq!((rows, sum), (24_000, 456_012_000));
    ok(&db, &mut s, "ROLLBACK").await;
}

/// An array made of a case-insensitive column compares its elements without
/// case in a `WHERE`, as in a select list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arrays_of_a_case_insensitive_column_are_compared_in_a_where() {
    agree(&[
        ("!create table c (id int primary key, n text collate rdb_ci, b text, a text[])", &[]),
        ("!insert into c values (1,'Bob','bob',array['bob','x']),(2,'alice','Q',array['ALICE']),(3,'BOB','BOB',array['al','q']),(4,null,null,null)", &[]),
        ("select id from c where array[n] = array['bob'] order by id", &["1", "3"]),
        ("select id from c where array['bob'] = array[n] order by id", &["1", "3"]),
        ("select id from c where array[n] <> array['bob'] order by id", &["2", "4"]),
        ("select id from c where array[n] < array['bob'] order by id", &["2"]),
        ("select id from c where not (array[n] = array['bob']) order by id", &["2", "4"]),
        ("select id from c where a @> array[n] order by id", &["1", "2"]),
        ("select id from c where array[n] <@ a order by id", &["1", "2"]),
        ("select id from c where a && array[n, 'Q'] order by id", &["1", "2", "3"]),
        ("select id from c where array[n] && array['bob', 'z'] order by id", &["1", "3"]),
        ("select id from c where array[n, b] = array['bob', 'bob'] order by id", &["1", "3"]),
        ("select id from c where array[id] = array[3] and n = 'bob' order by id", &["3"]),
        ("select id from c where id > 1 and (array[n] = array['bob'] or n = 'ALICE') order by id", &["2", "3"]),
        ("select id from c where 'bob' = any(array[n, 'z']) order by id", &["1", "3"]),
        ("select id from c where array[n] = '{bob}' order by id", &["1", "3"]),
        ("select id from c where array[upper(n)] = array['bob'] order by id", &["1", "3"]),
        ("select count(*) from c where array[n] = array['bob']", &["2"]),
        ("select x.id, y.id from c x join c y on x.id = y.id + 2 where array[x.n] = array[y.n] order by 1", &["3,1"]),
        ("select x.id, y.id from c x join c y on array[x.n] = array[y.n] order by 1, 2", &["1,1", "1,3", "2,2", "3,1", "3,3", "4,4"]),
        ("select x.id, y.id from c x join c y on (array[x.n]) = array[y.n] and x.id < 3 order by 1, 2", &["1,1", "1,3", "2,2"]),
        ("select x.id, y.id from c x join c y on array[upper(x.n)] = array[y.n] and x.id < 3 order by 1, 2", &["1,1", "1,3", "2,2"]),
        ("select x.id, y.id from c x join c y on x.n || array[]::text[] = y.n || array[]::text[] and x.id < 3 order by 1, 2", &["1,1", "1,3", "2,2"]),
        ("select x.id, y.id from c x left join c y on array[x.n, 'a'] = array[y.b, 'A'] order by 1, 2", &["1,1", "1,3", "2,NULL", "3,1", "3,3", "4,4"]),
        ("with w as (select id, n from c) select x.id, y.id from w x join w y on array[x.n] = array[y.n] and x.id < 3 order by 1, 2", &["1,1", "1,3", "2,2"]),
        // Beside a `LATERAL` item, which has its own pass over the join.
        (
            "select x.id, z.id from c x join lateral (select y.id, y.n as t from c y where y.id = x.id) s on true \
             join c z on array[s.t] = array[z.b] order by 1, 2",
            &["1,1", "1,3", "3,1", "3,3", "4,4"],
        ),
        (
            "select x.id, z.id from c x join lateral (select y.id from c y where y.id = x.id) s on true \
             join c z on array[upper(x.n)] = array[z.n] order by 1, 2",
            &["1,1", "1,3", "2,2", "3,1", "3,3", "4,4"],
        ),
        ("select x.id, (select count(*) from c y join c z on array[y.n] = array[z.n] where z.id = x.id) from c x order by 1", &["1,2", "2,1", "3,2", "4,1"]),
        ("!update c set b = 'hit' where array[n] = array['bob']", &[]),
        ("!delete from c where a @> array[n]", &[]),
        ("select id, b from c order by id", &["3,hit", "4,NULL"]),
    ])
    .await;
}

/// A column that no aggregate has round it is refused in a `WITH` item or a
/// derived table that has one, though nothing reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_column_beside_an_aggregate_is_refused() {
    agree(&[
        ("!create table t (id int primary key, v int)", &[]),
        ("!insert into t values (1,1),(2,0),(3,5)", &[]),
        ("with l as (select count(*) as c, 10 / v as q from t) select c from l", &["!42803"]),
        ("with l as (select 10 / v as q, sum(v) as c from t) select 1 from l", &["!42803"]),
        ("with l as (select id, 10 / v as q, count(*) as c from t) select id from l", &["!42803"]),
        ("select s.c from (select count(*) as c, 10 / v as q from t) s", &["!42803"]),
        ("with l as (select 10 / v as q, count(*) filter (where v > 0) as c from t) select c from l", &["!42803"]),
        // Those beside a window or a subquery's aggregate are left out still.
        ("with l as (select id, 10 / v as q, sum(v) over () as w from t) select id, w from l order by id", &["1,6", "2,6", "3,6"]),
        ("with l as (select id, 10 / v as q, (select count(*) from t) as n from t) select id, n from l order by id", &["1,3", "2,3", "3,3"]),
    ])
    .await;
}

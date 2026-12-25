//! Text compared under a collation in arrays, windows, `DISTINCT` and joined
//! writes, calls in subqueries of queries without rows, columns of a `WITH`
//! item nothing reads, and cursors that order a large result, each with
//! PostgreSQL 18's answer. Driven as a client drives it.

use rclite::Arc;

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arrays_and_windows_compare_under_the_collation() {
    agree(&[
        ("!create table c (id int primary key, n text collate rdb_ci, b text, a text[])", &[]),
        ("!insert into c values (1,'bob','bob',array['bob','Bob','x']),(2,'Bob','Bob',array['BOB']),(3,'al','al',array['AL','q']),(4,null,null,null)", &[]),
        ("select id, array_remove(a, n) from c order by id", &["1,{x}", "2,{}", "3,{q}", "4,NULL"]),
        ("select id, array_replace(a, n, 'z') from c order by id", &["1,{z,z,x}", "2,{z}", "3,{z,q}", "4,NULL"]),
        ("select id, array_replace(a, 'BOB', n) from c order by id", &["1,{bob,bob,x}", "2,{Bob}", "3,{AL,q}", "4,NULL"]),
        ("select id, array_remove(array[n,'BOB','k'], 'bob') from c order by id", &["1,{k}", "2,{k}", "3,{al,k}", "4,{NULL,k}"]),
        ("select id, array_remove(a, 'BOB' collate rdb_ci) from c order by id", &["1,{x}", "2,{}", "3,{AL,q}", "4,NULL"]),
        ("select id from c where array_remove(a, n) = '{}' order by id", &["2"]),
        ("select id, array_position(a, n) from c order by id", &["1,1", "2,1", "3,1", "4,NULL"]),
        ("select id, array[n, 'x'] = array['BOB', 'x'] from c order by id", &["1,t", "2,t", "3,f", "4,f"]),
        ("select id, rank() over (order by n || '') from c order by id", &["1,2", "2,2", "3,1", "4,4"]),
        ("select id, rank() over (order by upper(n)) from c order by id", &["1,2", "2,2", "3,1", "4,4"]),
        ("select id, rank() over (order by n || '' desc) from c order by id", &["1,2", "2,2", "3,4", "4,1"]),
        ("select id, count(*) over (partition by n || '') from c order by id", &["1,2", "2,2", "3,1", "4,1"]),
        ("select id, rank() over w from c window w as (order by n || '') order by id", &["1,2", "2,2", "3,1", "4,4"]),
        ("select id, rank() over (order by b collate rdb_ci) from c order by id", &["1,2", "2,2", "3,1", "4,4"]),
        ("select c.id, rank() over (order by c.n || d.n) from c join c d on c.id = d.id order by c.id", &["1,2", "2,2", "3,1", "4,4"]),
        ("select id, min(n) over () from c order by id", &["1,al", "2,al", "3,al", "4,al"]),
        ("select id, max(n) over (order by id) from c order by id", &["1,bob", "2,Bob", "3,Bob", "4,Bob"]),
        ("select id, min(b collate rdb_ci) over () from c order by id", &["1,al", "2,al", "3,al", "4,al"]),
        ("select id, max(b collate rdb_ci) over (order by id) from c order by id", &["1,bob", "2,Bob", "3,Bob", "4,Bob"]),
        ("select c.id, max(c.n) over (order by c.id) from c join c d on c.id = d.id order by c.id", &["1,bob", "2,Bob", "3,Bob", "4,Bob"]),
        ("select count(*) from (select distinct b collate rdb_ci from c) q", &["3"]),
        ("select distinct id > 2, b collate rdb_ci as q from c where id > 1 order by 1, 2", &["f,Bob", "t,al", "t,NULL"]),
        ("select distinct on (n) n, id from c order by n, id", &["al,3", "bob,1", "NULL,4"]),
        ("select o.id, (select array_remove(i.a, o.n) from c i where i.id = 1) from c o order by id", &["1,{x}", "2,{x}", "3,{bob,Bob,x}", "4,{bob,Bob,x}"]),
    ])
    .await;
}

/// The same collation given over a columnar table's text.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_collation_given_over_a_columnar_table() {
    agree(&[
        ("!create table cc (id int, t text) using columnar", &[]),
        ("!insert into cc values (1,'bob'),(2,'Bob'),(3,'al')", &[]),
        ("select count(distinct t collate rdb_ci) from cc", &["2"]),
        ("select id, max(t collate rdb_ci) over (order by id) from cc order by id", &["1,bob", "2,Bob", "3,Bob"]),
        ("select count(*) from (select distinct t collate rdb_ci from cc) q", &["2"]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joined_writes_compare_under_the_collation() {
    agree(&[
        ("!create table s (id int primary key, n text collate rdb_ci)", &[]),
        ("!create table d (id int primary key, b text, v int)", &[]),
        ("!insert into s values (1,'bob'),(2,'AL'),(3,'zed')", &[]),
        ("!insert into d values (1,'Bob',0),(2,'al',0),(3,'q',0)", &[]),
        ("!update d set v = (select count(*) from d x where x.b = s.n) from s where s.id = d.id", &[]),
        ("select id, v from d order by id", &["1,1", "2,1", "3,0"]),
        ("!update d set v = 9 from s where s.id = d.id and exists (select 1 from d x where x.b = s.n)", &[]),
        ("select id, v from d order by id", &["1,9", "2,9", "3,0"]),
        ("!update d set v = 2 from s where s.id = d.id and (select count(*) from d x where x.b = s.n) = 1", &[]),
        ("select id, v from d order by id", &["1,2", "2,2", "3,0"]),
        ("!with a as (select id, n from s), e as (select id, n from a) merge into d using e on d.b = e.n when matched then update set v = 20 + e.id", &[]),
        ("select id, v from d order by id", &["1,21", "2,22", "3,0"]),
        ("select id from d where d.b in (select s.n from s where s.id = d.id) order by id", &["1", "2"]),
        ("select id from d where upper(d.b) in (select s.n from s where s.id = d.id) order by id", &["1", "2"]),
        ("!delete from d using s where s.id = d.id and (select count(*) from d x where x.b = s.n) = 0", &[]),
        ("select id from d order by id", &["1", "2"]),
    ])
    .await;
}

/// A function that writes, in a subquery of a query that gives no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_in_a_subquery_is_not_run_for_no_row() {
    agree(&[
        ("!create table lg (v int)", &[]),
        ("!create table em (id int)", &[]),
        ("!create function fw(n int) returns int language plpgsql as $$ begin insert into lg values (n); return n; end $$", &[]),
        ("select (select fw(1)) limit 0", &[]),
        ("select (select fw(2)) from em", &[]),
        ("select (select fw(4)) + (select fw(5)) from em where id > 99", &[]),
        ("select * from (select fw(7)) x limit 0", &[]),
        ("select (select fw(8)), count(*) from em", &["8,0"]),
        ("select 1 from em where id = (select fw(9))", &[]),
        ("select (select (select fw(10))) from em", &[]),
        ("select exists (select fw(11)) from em", &[]),
        ("select v from lg", &["8"]),
        ("select (select fw(12)) limit 1", &["12"]),
        ("select v from lg order by v", &["8", "12"]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_nothing_reads_is_not_worked_out() {
    agree(&[
        ("!create table z (id int primary key, v int)", &[]),
        ("!insert into z values (1,1),(2,0),(3,5)", &[]),
        ("!create view zv as select id, 10/v as q from z", &[]),
        ("with l as (select id, 10/v as q from z) select id from l order by id", &["1", "2", "3"]),
        ("with l as (select id, 10/v as q from z) select a.id from l a join z on z.id = a.id order by 1", &["1", "2", "3"]),
        ("with l as (select id, 10/v as q from z) select count(*) from l", &["3"]),
        ("with l(x, y) as (select id, 10/v from z) select x from l order by x", &["1", "2", "3"]),
        ("with l as (select id, 10/v as q from z), m as (select * from l) select id from m order by id", &["1", "2", "3"]),
        ("select id from (select id, 10/v as q from z) l order by id", &["1", "2", "3"]),
        // Columns without a name are no name given twice.
        ("with l as (select id, 10/v, 20/v from z) select id from l order by id", &["1", "2", "3"]),
        ("select id from (select id, 10/v, 20/v from z) l order by id", &["1", "2", "3"]),
        ("with l as (select id, sqrt(10/v), sqrt(20/v) from z) select id from l order by id", &["1", "2", "3"]),
        ("select l.id from (select id, 10/v as q from z) l join z on z.id = l.id order by 1", &["1", "2", "3"]),
        ("select id from zv order by id", &["1", "2", "3"]),
        ("select count(*) from zv", &["3"]),
        ("with l as (select id, 10/v as q from z order by id) select id, q from l limit 1", &["1,10"]),
        // One that is read still fails.
        ("with l as (select id, 10/v as q from z) select sum(q) from l", &["!22012"]),
        ("with l as (select id, 10/v as q from z) select id from l where q > 0", &["!22012"]),
        ("with l as (select id, 10/v as q from z) select * from l order by id", &["!22012"]),
    ])
    .await;
}

/// Rows with a document are written together as one by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_documents() {
    agree(&[
        ("!create table j (id int primary key, t json, b jsonb, n int)", &[]),
        ("!insert into j values (1,'{\"a\":  1}','{\"a\":  1}',1),(2,'{\"a\":2}','{\"a\":2}',2),(3,null,null,3)", &[]),
        (
            "!insert into j values (1,'{\"c\":  1}','{\"c\":  1}',5),(2,null,null,6),(3,'3','3',7),(4,'[4]','[4]',8) on conflict (id) do update set t = excluded.t, b = coalesce(j.b, '{}') || coalesce(excluded.b, '{}'), n = j.n + excluded.n",
            &[],
        ),
        ("select id, t, b, n from j where id in (1, 2, 4) order by id", &["1,{\"c\":  1},{\"a\": 1, \"c\": 1},6", "2,NULL,{\"a\": 2},8", "4,[4],[4],8"]),
        ("select t, b, n from j where id = 3", &["3,[{}, 3],10"]),
        (
            "!insert into j values (1,'{\"q\": 7}','{\"q\": 7}',0),(2,null,null,0) on conflict (id) do update set b = excluded.b - 'q', n = coalesce((excluded.b ->> 'q')::int, -1) where excluded.t is null or excluded.t ->> 'q' = '7'",
            &[],
        ),
        ("select id, b, n from j where id < 3 order by id", &["1,{},7", "2,NULL,-1"]),
    ])
    .await;
}

/// A cursor over a large result that is sorted or made distinct orders it over
/// its file: the same rows, forwards and backwards, without the block's later
/// writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_cursor_is_ordered_over_its_file() {
    use std::sync::atomic::Ordering;

    use super::cursors::by_file;

    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ca (id INT PRIMARY KEY, k INT, t TEXT, d NUMERIC(10,2))").await;
    ok(&db, &mut s, "CREATE TABLE cb (id INT PRIMARY KEY, w INT NOT NULL)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO ca SELECT g, CASE WHEN g % 1000 = 0 THEN NULL ELSE (g * 7919) % 25000 END, 't' || (g % 300), (g % 700) / 4.0 FROM generate_series(1, 25000) g",
    )
    .await;
    ok(&db, &mut s, "INSERT INTO cb SELECT g, 25001 - g FROM generate_series(1, 25000) g").await;
    // The query, how many rows, its first two and its last.
    let cases: &[(&str, usize, [&str; 2], &str)] = &[
        ("SELECT id, k FROM ca ORDER BY k, id", 25_000, ["17679,1", "10358,2"], "25000,NULL"),
        ("SELECT id FROM ca ORDER BY k DESC, id DESC", 25_000, ["25000", "24000"], "17679"),
        ("SELECT id, k + 1 AS n FROM ca ORDER BY n NULLS FIRST, id", 25_000, ["1000,NULL", "2000,NULL"], "7321,25000"),
        ("SELECT * FROM ca ORDER BY t, d DESC, id", 25_000, ["600,1400,t0,150.00", "2700,6300,t0,150.00"], "23199,12881,t99,24.75"),
        ("SELECT ca.id, w FROM ca JOIN cb ON ca.id = cb.id ORDER BY w", 25_000, ["25000,1", "24999,2"], "1,25000"),
        ("SELECT id, 'a' AS x FROM ca UNION ALL SELECT w, 'b' FROM cb ORDER BY id, x DESC", 50_000, ["1,b", "1,a"], "25000,a"),
        ("SELECT id FROM ca UNION SELECT w + 10 FROM cb ORDER BY 1", 25_010, ["1", "2"], "25010"),
        ("SELECT DISTINCT d, id % 2 AS o FROM ca ORDER BY d DESC, o", 700, ["174.75,1", "174.50,0"], "0.00,0"),
        ("WITH w AS (SELECT id, k FROM ca) SELECT id FROM w WHERE k IS NOT NULL ORDER BY k", 24_975, ["17679", "10358"], "7321"),
    ];
    let before = by_file::SORTED.load(Ordering::Relaxed);
    for hold in ["", "WITH HOLD "] {
        for (query, rows, first, last) in cases {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("DECLARE c SCROLL CURSOR {hold}FOR {query}")).await;
            if hold.is_empty() {
                ok(&db, &mut s, "INSERT INTO ca VALUES (0, 0, '', 0)").await;
                ok(&db, &mut s, "DELETE FROM cb").await;
            } else {
                ok(&db, &mut s, "COMMIT").await;
            }
            assert_eq!(answer(&db, &mut s, "FETCH 2 FROM c").await, first, "{hold}{query}");
            assert_eq!(answer(&db, &mut s, "FETCH LAST FROM c").await, [*last], "{hold}{query}");
            assert_eq!(answer(&db, &mut s, &format!("FETCH ABSOLUTE {rows} FROM c")).await, [*last], "{hold}{query}");
            assert_eq!(answer(&db, &mut s, "FETCH NEXT FROM c").await, Vec::<String>::new(), "{hold}{query}");
            assert_eq!(answer(&db, &mut s, "FETCH ABSOLUTE 2 FROM c").await, [first[1]], "{hold}{query}");
            ok(&db, &mut s, if hold.is_empty() { "ROLLBACK" } else { "CLOSE c" }).await;
        }
    }
    assert!(by_file::SORTED.load(Ordering::Relaxed) >= before + 2 * cases.len() as u64, "a result was sorted whole");
    // The row it is on is written, by a key read beside the one it is
    // ordered by.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT t FROM ca ORDER BY k").await;
    assert_eq!(answer(&db, &mut s, "FETCH 1 FROM c").await, ["t279"]);
    ok(&db, &mut s, "UPDATE ca SET t = 'here' WHERE CURRENT OF c").await;
    assert_eq!(answer(&db, &mut s, "SELECT id FROM ca WHERE t = 'here'").await, ["17679"]);
    ok(&db, &mut s, "ROLLBACK").await;
    // A row that fails fails the sort before its first row.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT id, 1 / (id - 24000) FROM ca ORDER BY k").await;
    assert_eq!(answer(&db, &mut s, "FETCH 1 FROM c").await, ["!22012"]);
    ok(&db, &mut s, "ROLLBACK").await;
    // In the order of a key the rows before it come first.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT id, 1 / (id - 24000) FROM ca ORDER BY id").await;
    ok(&db, &mut s, "MOVE 23998 FROM c").await;
    assert_eq!(answer(&db, &mut s, "FETCH 1 FROM c").await, ["23999,-1"]);
    assert_eq!(answer(&db, &mut s, "FETCH 1 FROM c").await, ["!22012"]);
    ok(&db, &mut s, "ROLLBACK").await;
}

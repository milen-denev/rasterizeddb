//! What a block that keeps its snapshot reads of a table that was emptied or
//! written again, what is undone with a statement that failed, and what a
//! file or a function gives. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::feature_round_tests::{db, q};
use super::owner_tests::{Session, ok, session};
use super::type_round_tests::{said, storages};
use super::*;

async fn read(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    said(q(db, s, sql).await)
}

/// Runs `steps` one after another in one database for each of `storages`; all
/// that differ are reported.
async fn in_order(storages: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = db().await;
        let mut s = session(&db);
        for (sql, expected) in steps {
            let sql = sql.replace("{u}", using);
            let got = read(&db, &mut s, &sql).await;
            if got != *expected {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const ALL: &str = "SELECT * FROM r ORDER BY id";
const OLD: &str = "1|10 / 2|20 / 3|30";

/// `r (id, v)`, and `a` in a block whose snapshot is older than a row `b`
/// added, one it deleted and one it changed.
async fn begun(db: &Arc<Database>, a: &mut Session, b: &mut Session, using: &str) {
    ok(db, b, "DROP TABLE IF EXISTS r").await;
    ok(db, b, &format!("CREATE TABLE r (id INT PRIMARY KEY, v INT){using}")).await;
    ok(db, b, "INSERT INTO r VALUES (1, 10), (2, 20), (3, 30)").await;
    ok(db, a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(db, a, "SELECT 1").await;
    for sql in ["INSERT INTO r VALUES (4, 40)", "DELETE FROM r WHERE id = 1", "UPDATE r SET v = 21 WHERE id = 2"] {
        ok(db, b, sql).await;
    }
    assert_eq!(read(db, a, ALL).await, OLD, "{using}");
}

/// Breaks when rows committed since the snapshot stay in an emptied table, or
/// those deleted since refuse the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_is_emptied_of_the_rows_there_are() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for using in storages() {
        begun(&db, &mut a, &mut b, using).await;
        ok(&db, &mut a, "SAVEPOINT p").await;
        ok(&db, &mut a, "TRUNCATE r").await;
        assert_eq!(read(&db, &mut a, ALL).await, "", "{using}");
        ok(&db, &mut a, "ROLLBACK TO p").await;
        assert_eq!(read(&db, &mut a, ALL).await, OLD, "{using}");
        ok(&db, &mut a, "TRUNCATE r").await;
        ok(&db, &mut a, "INSERT INTO r VALUES (9, 9)").await;
        assert_eq!(read(&db, &mut a, ALL).await, "9|9", "{using}");
        ok(&db, &mut a, "COMMIT").await;
        assert_eq!(read(&db, &mut b, ALL).await, "9|9", "{using}");
        // Undone, it leaves what the others wrote.
        begun(&db, &mut a, &mut b, using).await;
        ok(&db, &mut a, "TRUNCATE r").await;
        ok(&db, &mut a, "ROLLBACK").await;
        assert_eq!(read(&db, &mut a, ALL).await, "2|21 / 3|30 / 4|40", "{using}");
    }
}

/// The same of a partitioned table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_table_is_emptied_of_the_rows_there_are() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut b, "CREATE TABLE p (id INT, v INT) PARTITION BY RANGE (id)").await;
    ok(&db, &mut b, "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut b, "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)").await;
    ok(&db, &mut b, "INSERT INTO p VALUES (1, 1), (11, 11)").await;
    ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(read(&db, &mut a, "SELECT * FROM p ORDER BY id").await, "1|1 / 11|11");
    ok(&db, &mut b, "INSERT INTO p VALUES (2, 2), (12, 12)").await;
    ok(&db, &mut b, "DELETE FROM p WHERE id = 1").await;
    ok(&db, &mut a, "TRUNCATE p").await;
    assert_eq!(read(&db, &mut a, "SELECT * FROM p ORDER BY id").await, "");
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(read(&db, &mut b, "SELECT * FROM p ORDER BY id").await, "");
}

/// Breaks when a block reads its old snapshot of rows that were all written
/// again, or a new one of rows that were not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_reads_the_rows_it_wrote_again() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (change, within, after) in [
        ("ALTER v TYPE BIGINT", "2|21 / 3|30 / 4|40", "2|21 / 3|30 / 4|40"),
        ("ALTER v TYPE BIGINT USING v + 1", "2|22 / 3|31 / 4|41", "2|22 / 3|31 / 4|41"),
        ("ADD w INT GENERATED ALWAYS AS (v * 2) STORED", "2|21|42 / 3|30|60 / 4|40|80", "2|21|42 / 3|30|60 / 4|40|80"),
        ("ADD w INT DEFAULT 7", "1|10|7 / 2|20|7 / 3|30|7", "2|21|7 / 3|30|7 / 4|40|7"),
    ] {
        for using in storages() {
            let case = format!("{change}{using}");
            begun(&db, &mut a, &mut b, using).await;
            ok(&db, &mut a, "SAVEPOINT p").await;
            ok(&db, &mut a, &format!("ALTER TABLE r {change}")).await;
            assert_eq!(read(&db, &mut a, ALL).await, within, "{case}");
            ok(&db, &mut a, "ROLLBACK TO p").await;
            assert_eq!(read(&db, &mut a, ALL).await, OLD, "{case}");
            ok(&db, &mut a, &format!("ALTER TABLE r {change}")).await;
            // The table is the same under another name.
            ok(&db, &mut a, "ALTER TABLE r RENAME TO r9").await;
            assert_eq!(read(&db, &mut a, "SELECT * FROM r9 ORDER BY id").await, within, "{case}");
            ok(&db, &mut a, "ALTER TABLE r9 RENAME TO r").await;
            ok(&db, &mut a, "COMMIT").await;
            assert_eq!(read(&db, &mut b, ALL).await, after, "{case}");
        }
    }
}

/// The same of a time rounded to fewer digits, and of one that keeps them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_reads_the_times_it_rounded() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for using in storages() {
        for (change, within) in [
            ("ALTER v TYPE TIMESTAMP(3)", "2|2024-01-02 00:00:00.5 / 3|2024-01-01 13:00:00.123 / 4|2024-01-04 00:00:01"),
            ("ALTER v TYPE TIMESTAMP(6)", "1|2024-01-01 11:00:00.123456 / 2|2024-01-01 12:00:00.123456 / 3|2024-01-01 13:00:00.123456"),
        ] {
            ok(&db, &mut b, "DROP TABLE IF EXISTS r").await;
            ok(&db, &mut b, &format!("CREATE TABLE r (id INT PRIMARY KEY, v TIMESTAMP){using}")).await;
            let rows = "INSERT INTO r VALUES (1, '2024-01-01 11:00:00.123456'), (2, '2024-01-01 12:00:00.123456'), (3, '2024-01-01 13:00:00.123456')";
            ok(&db, &mut b, rows).await;
            ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
            ok(&db, &mut a, "SELECT 1").await;
            ok(&db, &mut b, "INSERT INTO r VALUES (4, '2024-01-04 00:00:00.9996')").await;
            ok(&db, &mut b, "DELETE FROM r WHERE id = 1").await;
            ok(&db, &mut b, "UPDATE r SET v = '2024-01-02 00:00:00.5' WHERE id = 2").await;
            ok(&db, &mut a, &format!("ALTER TABLE r {change}")).await;
            assert_eq!(read(&db, &mut a, ALL).await, within, "{change}{using}");
            ok(&db, &mut a, "COMMIT").await;
        }
    }
}

/// Breaks when a program that uses the engine without a session keeps the
/// first changes of a statement that failed at a later one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn several_changes_of_an_embedded_statement_are_undone_together() {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let db = db().await;
    let mut s = session(&db);
    for using in storages() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS e").await;
        ok(&db, &mut s, &format!("CREATE TABLE e (a INT, b INT){using}")).await;
        ok(&db, &mut s, "INSERT INTO e VALUES (1, NULL)").await;
        for (sql, done) in [
            ("ALTER TABLE e ADD COLUMN x INT, ADD COLUMN b INT", false),
            ("ALTER TABLE e ADD COLUMN x INT, ALTER COLUMN b SET NOT NULL", false),
            ("ALTER TABLE e ADD COLUMN x INT DEFAULT 3, ADD COLUMN y INT", true),
        ] {
            let out = executor::execute_with_sync(recognize_query_purpose(sql).unwrap(), db.clone(), true).await;
            assert_eq!(out.first() != Some(&3), done, "{sql}{using}: {}", String::from_utf8_lossy(&out[1..]));
            let there = if done { "1|NULL|3|NULL" } else { "1|NULL" };
            assert_eq!(read(&db, &mut s, "SELECT * FROM e").await, there, "{sql}{using}");
        }
    }
}

/// `sql`, a `COPY … FROM STDIN` of `data`, sent in pieces of `piece` bytes:
/// the tag, or the error's code and message.
async fn copy_in(db: &Arc<Database>, s: &mut Session, sql: &str, data: &str, piece: usize) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut frames = Vec::new();
    for part in data.as_bytes().chunks(piece) {
        frames.push(b'd');
        frames.extend_from_slice(&((part.len() + 4) as i32).to_be_bytes());
        frames.extend_from_slice(part);
    }
    frames.push(b'c');
    frames.extend_from_slice(&4i32.to_be_bytes());
    let Session { state, server, client } = s;
    let (mut from, mut to) = tokio::io::split(client);
    let sent = async { to.write_all(&frames).await.unwrap() };
    let ran = async { Box::pin(execute_recorded(db, state, server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}")) };
    let answer = async {
        loop {
            let kind = from.read_u8().await.unwrap();
            let len = from.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            from.read_exact(&mut body).await.unwrap();
            let body = String::from_utf8_lossy(&body).to_string();
            match kind {
                b'C' => return body.trim_end_matches('\0').to_string(),
                b'E' => return said(Err(body)),
                _ => {}
            }
        }
    };
    let (_, _, answer) = tokio::join!(sent, ran, answer);
    answer
}

/// Breaks when a value is cut at a line feed that is one of it, or rows are
/// passed over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_is_read_to_its_end() {
    let db = db().await;
    let mut s = session(&db);
    let shown = "SELECT id, replace(replace(a, chr(10), '<nl>'), chr(13), '<cr>') FROM c ORDER BY id";
    for using in storages() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS c").await;
        ok(&db, &mut s, &format!("CREATE TABLE c (id INT, a TEXT){using}")).await;
        for (options, data, tag, rows) in [
            ("", "1\tx\\\ny\n2\tq\n", "COPY 2", "1|x<nl>y / 2|q"),
            ("", "1\tx\\\\\n2\t\\n\n", "COPY 2", "1|x\\ / 2|<nl>"),
            ("", "1\tx\n\\.\n", "COPY 1", "1|x"),
            (" (FORMAT csv)", "1,\"x\ny\"\n2,\"a\"\"b\"\n", "COPY 2", "1|x<nl>y / 2|a\"b"),
            (" (FORMAT csv, ESCAPE '\\')", "1,\"a\\\\\"\n2,\"b\\\"c\"\n", "COPY 2", "1|a\\ / 2|b\"c"),
        ] {
            for piece in [1, 5, 4096] {
                let case = format!("{using}{options} {data:?} by {piece}");
                ok(&db, &mut s, "TRUNCATE c").await;
                assert_eq!(copy_in(&db, &mut s, &format!("COPY c FROM STDIN{options}"), data, piece).await, tag, "{case}");
                assert_eq!(read(&db, &mut s, shown).await, rows, "{case}");
            }
        }
        // A line of `\.` between others is a value of the first column.
        ok(&db, &mut s, "DROP TABLE IF EXISTS d").await;
        ok(&db, &mut s, &format!("CREATE TABLE d (a TEXT){using}")).await;
        assert_eq!(copy_in(&db, &mut s, "COPY d FROM STDIN (FORMAT csv)", "x\n\\.\ny\n", 4096).await, "COPY 3", "{using}");
        assert_eq!(read(&db, &mut s, "SELECT a FROM d ORDER BY a COLLATE \"C\"").await, "\\. / x / y", "{using}");
    }
}

/// The same of a file large enough to be read in blocks, side by side.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_file_keeps_its_line_feeds() {
    let db = db().await;
    let mut s = session(&db);
    let n = 20_000;
    let text: String = (0..n).map(|i| format!("{i}\ta\\\nb{i}\n")).collect();
    let csv: String = (0..n).map(|i| format!("{i},\"a\nb{i}\"\n")).collect();
    for using in storages() {
        for (options, data) in [("", &text), (" (FORMAT csv)", &csv)] {
            ok(&db, &mut s, "DROP TABLE IF EXISTS c").await;
            ok(&db, &mut s, &format!("CREATE TABLE c (id INT, a TEXT){using}")).await;
            let case = format!("{using}{options}");
            assert_eq!(copy_in(&db, &mut s, &format!("COPY c FROM STDIN{options}"), data, 60_000).await, format!("COPY {n}"), "{case}");
            let whole = "SELECT count(*), count(DISTINCT id), count(*) FILTER (WHERE a = 'a' || chr(10) || 'b' || id::text) FROM c";
            assert_eq!(read(&db, &mut s, whole).await, format!("{n}|{n}|{n}"), "{case}");
        }
    }
}

/// The severity, code and message of each notice sent before the end of `sql`.
pub(super) async fn notices(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    use tokio::io::AsyncReadExt;
    let ran = Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None));
    crate::core::notice::collect(ran).await.unwrap();
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        let field = |k: u8| {
            let found = body.split(|b| *b == 0).find(|f| f.first() == Some(&k));
            found.map(|f| String::from_utf8_lossy(&f[1..]).to_string()).unwrap_or_default()
        };
        match kind {
            b'N' => out.push(format!("{} {} {}", field(b'S'), field(b'C'), field(b'M'))),
            b'C' => return out,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// Breaks when a statement passes over something without a word, or says it
/// once for each partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_statement_skips_is_said_once() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE p (id INT, v INT) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut s, "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)").await;
    ok(&db, &mut s, "CREATE TABLE t (id INT, v INT)").await;
    for block in [false, true] {
        for t in ["p", "t"] {
            ok(&db, &mut s, &format!("CREATE INDEX IF NOT EXISTS {t}_v ON {t} (v)")).await;
            if block {
                ok(&db, &mut s, "BEGIN").await;
            }
            for (sql, said) in [
                ("ALTER TABLE {t} ADD COLUMN IF NOT EXISTS v INT", "NOTICE 42701 column \"v\" of relation \"{t}\" already exists, skipping"),
                ("ALTER TABLE {t} DROP COLUMN IF EXISTS nono", "NOTICE 00000 column \"nono\" of relation \"{t}\" does not exist, skipping"),
                ("ALTER TABLE {t} DROP CONSTRAINT IF EXISTS nocon", "NOTICE 00000 constraint \"nocon\" of relation \"{t}\" does not exist, skipping"),
                ("CREATE INDEX IF NOT EXISTS {t}_v ON {t} (v)", "NOTICE 42P07 relation \"{t}_v\" already exists, skipping"),
            ] {
                assert_eq!(notices(&db, &mut s, &sql.replace("{t}", t)).await, [said.replace("{t}", t)], "{sql} of {t}, block: {block}");
            }
            if block {
                ok(&db, &mut s, "COMMIT").await;
            }
        }
    }
    let gone = "NOTICE 00000 relation \"nop\" does not exist, skipping";
    assert_eq!(notices(&db, &mut s, "ALTER TABLE IF EXISTS nop ADD COLUMN x INT").await, [gone]);
    assert_eq!(notices(&db, &mut s, "DROP INDEX IF EXISTS nix").await, ["NOTICE 00000 index \"nix\" does not exist, skipping"]);
    assert_eq!(notices(&db, &mut s, "ALTER TABLE p ADD COLUMN IF NOT EXISTS w INT").await, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_temporary_schema_makes_a_table_temporary() {
    in_order(&[""], &[
        ("create table pt(id int)", ""),
        ("create table pg_temp.pt(a int default true)", "!42804 column \"a\" is of type integer but default expression is of type boolean"),
        ("create unlogged table pg_temp.pt(a int)", "!42P16 only temporary relations may be created in temporary schemas"),
        ("create table pg_temp.pt(a int default 7)", ""),
        ("create table \"pg_temp\".pt(a int)", "!42P07 relation \"pt\" already exists"),
        ("create table if not exists pg_temp.pt(a int)", ""),
        ("insert into pg_temp.pt default values", ""),
        ("select * from pt", "7"),
        ("select count(*) from public.pt", "0"),
        ("drop table pt", ""),
        ("select count(id) from pt", "0"),
        ("create table pg_temp.pq as select 3 as x", ""),
        ("select x from pg_temp.pq", "3"),
        ("create view pg_temp.pv as select 1 as a", ""),
        ("select * from pv", "1"),
        ("create sequence pg_temp.ps", ""),
        ("select nextval('ps')", "1"),
        ("drop sequence pg_temp.ps", ""),
        ("select nextval('ps')", "!42P01 relation \"ps\" does not exist"),
    ])
    .await;
}

/// Breaks when a function is called for a row whose value does not turn on
/// it, or is not where it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_that_is_passed_over_is_not_called() {
    const BY_ZERO: &str = "!22012 division by zero";
    in_order(&storages(), &[
        ("create table k(id int primary key, v int)", ""),
        ("insert into k values (1, 5), (2, 0), (4, 4)", ""),
        ("create function g(int) returns int language sql stable as 'select 10 / v from k where id = $1'", ""),
        ("create function gi(int) returns int language sql immutable as 'select 10 / v from k where id = $1'", ""),
        ("create table c1(a int, check (a = 0 or a = 2 or g(a) > 1)){u}", ""),
        ("insert into c1 values (0), (1), (2)", ""),
        ("insert into c1 values (3)", ""),
        ("create table c2(a int, check (g(a) > 1 or a = 2)){u}", ""),
        ("insert into c2 values (1)", ""),
        ("insert into c2 values (2)", BY_ZERO),
        ("create table c3(a int, b int generated always as (case when a = 2 then -1 else gi(a) end) stored){u}", ""),
        ("insert into c3(a) values (1), (2), (4)", ""),
        ("select * from c3 order by a", "1|2 / 2|-1 / 4|2"),
        ("create table c4(a int, check (a <> 2 and g(a) > 1)){u}", ""),
        ("insert into c4 values (2)", "!23514 new row for relation \"c4\" violates check constraint \"c4_a_check\""),
        ("insert into c4 values (1)", ""),
        ("update c4 set a = 2", "!23514 new row for relation \"c4\" violates check constraint \"c4_a_check\""),
        // The rows there are.
        ("create table c5(a int){u}", ""),
        ("insert into c5 values (1), (2)", ""),
        ("alter table c5 add constraint c5c check (g(a) > 1 or a = 2)", BY_ZERO),
        ("alter table c5 add constraint c5c check (a = 2 or g(a) > 1)", ""),
        ("insert into c5 values (2)", ""),
        ("select count(*) from c5", "3"),
        // Nor is an operand that raises, by a check that calls nothing.
        ("create table c6(a int){u}", ""),
        ("insert into c6 values (0), (5)", ""),
        ("alter table c6 add constraint c6c check (10 / a > 1 or a = 0)", BY_ZERO),
        ("alter table c6 add constraint c6c check (a = 0 or 10 / a > 1)", ""),
    ])
    .await;
}

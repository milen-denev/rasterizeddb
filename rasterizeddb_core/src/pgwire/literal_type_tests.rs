//! Written constants in the types PostgreSQL 18 gives them: days and times in
//! digits, bit strings, untyped constants beside typed operands, addresses,
//! and the columns of a bare `VALUES`. Every answer is PostgreSQL 18's.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use super::*;

/// The rows of `sql`, cells parted by `|` and rows by ` / `, or the error's
/// SQLSTATE.
async fn answer(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<String, String> {
    match q(db, s, sql).await {
        Ok(rows) => {
            let cell = |c: &Option<String>| c.clone().unwrap_or_else(|| "NULL".to_string());
            Ok(rows.iter().map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|")).collect::<Vec<_>>().join(" / "))
        }
        Err(e) => Err(e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(&e).to_string()),
    }
}

async fn all(db: &Arc<Database>, s: &mut Session, on: &str, cases: &[(&str, Result<&str, &str>)]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = answer(db, s, sql).await;
        if got.as_deref().map_err(String::as_str) != *expected {
            wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{on}:\n{}", wrong.join("\n"));
}

/// What follows a table's columns: a plain table, a columnar one, and one
/// stored by column only.
fn kinds() -> &'static [&'static str] {
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        &["", " USING columnar", " USING column_only"]
    } else {
        &[""]
    }
}

/// `'20240215'` was 20 seconds after 1970: wrong rows, and a wrong day stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn digits_are_a_day_and_a_time_of_day() {
    let db = db().await;
    let mut s = session(&db);
    let partitioned = " PARTITION BY RANGE (ts)";
    for using in kinds().iter().copied().chain([partitioned]) {
        ok(&db, &mut s, "DROP TABLE IF EXISTS dl").await;
        ok(&db, &mut s, &format!("CREATE TABLE dl (id int, ts timestamp, tz timestamptz, d date, tm time){using}")).await;
        if using == partitioned {
            ok(&db, &mut s, "CREATE TABLE dl_1 PARTITION OF dl FOR VALUES FROM ('20240101') TO ('20240201')").await;
            ok(&db, &mut s, "CREATE TABLE dl_2 PARTITION OF dl FOR VALUES FROM ('20240201') TO ('20250601')").await;
        }
        ok(
            &db,
            &mut s,
            "INSERT INTO dl VALUES (1, '20240101', '20240101', '20240101', '1000'), \
             (2, '20240301 101500', '20240301 101500+02', '240301', '100000'), \
             (3, '20240301T1015', '20240301T101500', '20240301', '101500.5')",
        )
        .await;
        let cases = [
            ("SELECT id, ts, d, tm FROM dl ORDER BY id", Ok("1|2024-01-01 00:00:00|2024-01-01|10:00:00 / 2|2024-03-01 10:15:00|2024-03-01|10:00:00 / 3|2024-03-01 10:15:00|2024-03-01|10:15:00.5")),
            ("SELECT id, tz FROM dl WHERE id < 3 ORDER BY id", Ok("1|2024-01-01 00:00:00+00 / 2|2024-03-01 08:15:00+00")),
            ("SELECT id FROM dl WHERE ts > '20240215' ORDER BY id", Ok("2 / 3")),
            ("SELECT id FROM dl WHERE tz BETWEEN '20240101' AND '20240102' ORDER BY id", Ok("1")),
            ("SELECT id FROM dl WHERE d IN ('20240301', '240101') ORDER BY id", Ok("1 / 2 / 3")),
            ("SELECT id FROM dl WHERE tm = '1000' ORDER BY id", Ok("1 / 2")),
            ("SELECT id FROM dl WHERE CASE WHEN ts > '20240215' THEN true ELSE false END ORDER BY id", Ok("2 / 3")),
            ("SELECT a.id, b.id FROM dl a JOIN dl b ON a.id = b.id AND a.ts > '20240215' ORDER BY 1", Ok("2|2 / 3|3")),
            ("SELECT d, max(ts) FROM dl GROUP BY d HAVING max(ts) > '20240215' ORDER BY 1", Ok("2024-03-01|2024-03-01 10:15:00")),
            ("SELECT coalesce(ts, '20240101') FROM dl WHERE id = 1", Ok("2024-01-01 00:00:00")),
            ("SELECT id FROM dl WHERE ts > '2024'", Err("22007")),
            ("SELECT id FROM dl WHERE ts > '20241301'", Err("22008")),
            ("INSERT INTO dl (id, ts) VALUES (9, '2024')", Err("22007")),
            ("INSERT INTO dl (id, ts, tz) VALUES (9, '20240101', '1700000000000000')", Err("22008")),
            ("UPDATE dl SET tz = '20250101 1015+00' WHERE id = 1", Ok("")),
            ("UPDATE dl SET tz = '2024' WHERE id = 1", Err("22007")),
            ("SELECT id, tz FROM dl WHERE id = 1", Ok("1|2025-01-01 10:15:00+00")),
        ];
        all(&db, &mut s, using, &cases).await;
    }
    let cases = [
        ("SELECT '20240101'::timestamp, '240101'::timestamp, '20240101 101500'::timestamp, '20240101T101500'::timestamptz", Ok("2024-01-01 00:00:00|2024-01-01 00:00:00|2024-01-01 10:15:00|2024-01-01 10:15:00+00")),
        ("SELECT '100000'::time, '1000'::time", Ok("10:00:00|10:00:00")),
        ("SELECT '20240101 101500'::time", Err("22007")),
        ("SELECT '2024'::timestamp", Err("22007")),
        ("SELECT '0'::timestamp", Err("22008")),
        ("SELECT '20241301'::timestamp", Err("22008")),
        ("SELECT '{20240101}'::timestamp[], '[20240101,20240201)'::tsrange", Ok("{\"2024-01-01 00:00:00\"}|[\"2024-01-01 00:00:00\",\"2024-02-01 00:00:00\")")),
        ("CREATE TABLE dd (id int, ts timestamp DEFAULT '20240101', tz timestamptz DEFAULT '2024')", Err("22007")),
        ("CREATE TABLE dd (id int, ts timestamp DEFAULT '20240101')", Ok("")),
        ("INSERT INTO dd (id) VALUES (1)", Ok("")),
        ("ALTER TABLE dd ADD COLUMN t2 timestamp DEFAULT '20240102'", Ok("")),
        ("SELECT * FROM dd", Ok("1|2024-01-01 00:00:00|2024-01-02 00:00:00")),
    ];
    all(&db, &mut s, "no table", &cases).await;
}

/// A number without quotes is what it was: a count of microseconds.
#[tokio::test]
async fn a_number_without_quotes_stays_a_count() {
    let db = db().await;
    let mut s = session(&db);
    let cases = [
        ("CREATE TABLE cn (id int, ts timestamptz DEFAULT 1700000000000000)", Ok("")),
        ("INSERT INTO cn (id) VALUES (1)", Ok("")),
        ("INSERT INTO cn VALUES (2, 1700000001000000)", Ok("")),
        ("UPDATE cn SET ts = 0 WHERE id = 1", Ok("")),
        ("SELECT id, ts FROM cn ORDER BY id", Ok("1|1970-01-01 00:00:00+00 / 2|2023-11-14 22:13:21+00")),
    ];
    all(&db, &mut s, "cn", &cases).await;
}

/// A bit string cast to an integer is its bits' number, and to any other
/// number no cast at all; its literals carry a length.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bit_strings_beside_integers_and_as_literals() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS bt").await;
        ok(&db, &mut s, &format!("CREATE TABLE bt (k int, b bit(4), vb bit varying){using}")).await;
        ok(&db, &mut s, "INSERT INTO bt VALUES (1, '1010', '101'), (2, '0101', '1'), (3, NULL, NULL)").await;
        let cases = [
            ("SELECT k, b::int, b::bigint + 1 FROM bt ORDER BY k", Ok("1|10|11 / 2|5|6 / 3|NULL|NULL")),
            ("SELECT k FROM bt WHERE b::int = 10", Ok("1")),
            ("SELECT k FROM bt WHERE b::bigint > 5", Ok("1")),
            ("SELECT b::int, count(*) FROM bt GROUP BY 1 HAVING b::int > 5", Ok("10|1")),
            ("SELECT sum(b::int) FROM bt", Ok("15")),
            ("SELECT x.k FROM bt x JOIN bt y ON x.b::int = y.b::int AND x.b = '1010'::bit(4)", Ok("1")),
            ("SELECT k FROM bt WHERE vb::int = 5", Err("42846")),
            ("SELECT vb::bigint FROM bt", Err("42846")),
            ("SELECT k FROM bt WHERE b = '1010'::bit(4)", Ok("1")),
            ("SELECT k FROM bt WHERE '1010'::bit(3) = vb", Ok("1")),
            ("SELECT k FROM bt WHERE vb = '1010'::bit varying(3)", Ok("1")),
            ("SELECT k FROM bt WHERE vb = '1010'::varbit(3) OR b IN ('0101'::bit(4)) ORDER BY k", Ok("1 / 2")),
            ("SELECT k FROM bt WHERE b = bit '1010'", Ok("1")),
            ("SELECT k FROM bt WHERE b = bit(4) '1010'", Ok("1")),
            ("SELECT k FROM bt WHERE k * 10 = '1010'::bit(4)::int", Ok("1")),
            ("SELECT k, CASE WHEN b = bit(4) '1010' THEN 1 END FROM bt ORDER BY k", Ok("1|1 / 2|NULL / 3|NULL")),
            ("INSERT INTO bt (k, b) VALUES (4, bit '1111'), (5, '1111'::bit(4))", Ok("")),
            ("UPDATE bt SET b = bit(4) '11110' WHERE k = 4", Ok("")),
            ("UPDATE bt SET k = b::int WHERE k = 4", Ok("")),
            ("SELECT k, b FROM bt WHERE k > 3 ORDER BY k", Ok("5|1111 / 15|1111")),
        ];
        all(&db, &mut s, using, &cases).await;
    }
    let cases = [
        ("SELECT '1010'::bit(4)::int, B'1010'::bigint, X'1F'::int", Ok("10|10|31")),
        ("SELECT '1010'::varbit::int", Err("42846")),
        ("SELECT B'1010'::smallint", Err("42846")),
        ("SELECT B'1010'::numeric", Err("42846")),
        ("SELECT B'1010'::float8", Err("42846")),
        ("SELECT B'1010'::text", Ok("1010")),
        ("SELECT bit '1010', bit(3) '1010', bit varying '1010', bit varying(3) '1010', varbit(2) '101'", Ok("1010|101|1010|101|10")),
        ("SELECT CASE WHEN true THEN bit '101' END", Ok("101")),
        ("SELECT varchar(3) 'abcd', char(2) 'abc', numeric(5,2) '1.234', timestamp(0) '2024-01-01 10:00:00.6', interval(0) '1.6 seconds'", Ok("abc|ab|1.23|2024-01-01 10:00:01|00:00:02")),
        ("SELECT character varying '1010', char 'abc'", Ok("1010|abc")),
    ];
    all(&db, &mut s, "no table", &cases).await;
}

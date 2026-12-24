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
        // What follows reads what it would have written.
        if on.contains("column_only") && sql.starts_with("UPDATE") {
            break;
        }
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
        // Read as the same time by a column computed from it.
        ("CREATE TABLE cg (id int, ts timestamp, x timestamp GENERATED ALWAYS AS (ts + interval '1 day') STORED)", Ok("")),
        ("INSERT INTO cg (id, ts) VALUES (1, 1700000001000000), (2, 20240101)", Ok("")),
        ("SELECT ts, x FROM cg ORDER BY id", Ok("2023-11-14 22:13:21|2023-11-15 22:13:21 / 1970-01-01 00:00:20.240101|1970-01-02 00:00:20.240101")),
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

/// An untyped constant beside a typed operand is of the type the operator
/// takes there, and so is one among a numeric function's arguments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untyped_constant_takes_the_operators_type() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS u").await;
        ok(&db, &mut s, &format!("CREATE TABLE u (k int, b bigint, n numeric(8,2), iv interval, ts timestamp, d date, tm time, t text){using}")).await;
        ok(
            &db,
            &mut s,
            "INSERT INTO u VALUES (1, 10, 1.5, '1 day', '2024-01-01 10:00', '2024-01-01', '10:00', 'x'), \
             (2, 20, 2.5, '2 days', '2024-02-01 10:00', '2024-02-01', '11:00', 'y')",
        )
        .await;
        let cases = [
            ("SELECT iv + '5 hours', '5 hours' + iv, iv - '5 hours' FROM u WHERE k = 1", Ok("1 day 05:00:00|1 day 05:00:00|1 day -05:00:00")),
            ("SELECT ts + '5 hours', '5 hours' + ts FROM u WHERE k = 1", Ok("2024-01-01 15:00:00|2024-01-01 15:00:00")),
            ("SELECT ts - '1 day' FROM u", Err("22007")),
            ("SELECT tm + '5 hours', tm - '05:00' FROM u ORDER BY k", Ok("15:00:00|05:00:00 / 16:00:00|06:00:00")),
            ("SELECT tm - '5 hours' FROM u", Err("22007")),
            ("SELECT mod(k, '2'), mod('7', b), mod(n, '2') FROM u ORDER BY k", Ok("1|7|1.50 / 0|7|0.50")),
            ("SELECT round(n, '1'), trunc(n, '1') FROM u ORDER BY k", Ok("1.5|1.5 / 2.5|2.5")),
            ("SELECT k FROM u WHERE iv + '5 hours' > '1 day 6 hours'", Ok("2")),
            ("SELECT k FROM u WHERE ts + '5 hours' > '2024-01-15'", Ok("2")),
            ("SELECT k FROM u WHERE mod(k, '2') = 0", Ok("2")),
            ("SELECT k FROM u WHERE mod(k, '2') = '1'", Ok("1")),
            ("SELECT mod(k, '2'), count(*) FROM u GROUP BY 1 HAVING mod(k, '2') = 1", Ok("1|1")),
            ("SELECT CASE WHEN mod(k, '2') = 1 THEN iv + '1 hour' END FROM u ORDER BY k", Ok("1 day 01:00:00 / NULL")),
            ("SELECT a.k FROM u a JOIN u b ON mod(a.k, '2') = b.k", Ok("1")),
            ("SELECT mod(k, 'x') FROM u", Err("22P02")),
            ("UPDATE u SET k = mod(b, '7'), iv = iv + '1 hour' WHERE k = 1", Ok("")),
            ("SELECT k, iv FROM u WHERE b = 10", Ok("3|1 day 01:00:00")),
        ];
        // (Rows stored by column only are not updated: the last two.)
        let kept = if using.contains("column_only") { cases.len() - 2 } else { cases.len() };
        all(&db, &mut s, using, &cases[..kept]).await;
    }
}

/// `inet` with an integer, and two of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn addresses_are_moved_and_measured() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS a").await;
        ok(&db, &mut s, &format!("CREATE TABLE a (k int, b bigint, i inet){using}")).await;
        ok(&db, &mut s, "INSERT INTO a VALUES (1, 10, '10.0.0.5/24'), (2, 20, '10.0.0.9'), (3, 30, NULL)").await;
        let cases = [
            ("SELECT i - 1, i + 1, 1 + i FROM a ORDER BY k", Ok("10.0.0.4/24|10.0.0.6/24|10.0.0.6/24 / 10.0.0.8|10.0.0.10|10.0.0.10 / NULL|NULL|NULL")),
            ("SELECT i - i, i - '10.0.0.1', i - inet '10.0.0.1' FROM a WHERE k < 3 ORDER BY k", Ok("0|4|4 / 0|8|8")),
            ("SELECT i + b, i + '5' FROM a WHERE k = 1", Ok("10.0.0.15/24|10.0.0.10/24")),
            ("SELECT k FROM a WHERE i + 1 = '10.0.0.6/24'", Ok("1")),
            ("SELECT k FROM a WHERE i - '10.0.0.0'::inet > 5", Ok("2")),
            ("SELECT max(i) + 1 FROM a", Ok("10.0.0.10")),
            ("SELECT host(i + 1), pg_typeof(i + 1), pg_typeof(i - i) FROM a WHERE k = 1", Ok("10.0.0.6|inet|bigint")),
            ("SELECT i + 1.5 FROM a", Err("42883")),
            ("SELECT i * 2 FROM a", Err("42883")),
            ("UPDATE a SET i = i + 1", Ok("")),
            ("SELECT i FROM a ORDER BY k", Ok("10.0.0.6/24 / 10.0.0.10 / NULL")),
        ];
        let kept = if using.contains("column_only") { cases.len() - 2 } else { cases.len() };
        all(&db, &mut s, using, &cases[..kept]).await;
    }
    let cases = [
        ("SELECT inet '10.0.0.5' - 1, inet '10.0.0.5' + 300, inet '10.0.0.5' - inet '10.0.0.9'", Ok("10.0.0.4|10.0.1.49|-4")),
        ("SELECT inet '::1' + 1, inet '::ffff' - inet '::1', cidr '10.0.0.0/24' + 1", Ok("::2|65534|10.0.0.1/24")),
        ("SELECT inet '10.0.0.5' - inet '::1'", Err("22023")),
        ("SELECT inet '0.0.0.0' - 1", Err("22003")),
    ];
    all(&db, &mut s, "no table", &cases).await;
}

/// `f(a := 1)` is `f(a => 1)`, for PostgreSQL's functions and the user's.
#[tokio::test]
async fn arguments_are_given_by_name() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE n (k int, iv interval)").await;
    ok(&db, &mut s, "INSERT INTO n VALUES (1, '2 days'), (2, '1 day')").await;
    ok(&db, &mut s, "CREATE FUNCTION addf(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + 2 * b'").await;
    let cases = [
        ("SELECT make_interval(days := k), make_interval(hours := 5, mins := k) FROM n ORDER BY k", Ok("1 day|05:01:00 / 2 days|05:02:00")),
        ("SELECT k FROM n WHERE iv > make_interval(days := k)", Ok("1")),
        ("SELECT now() - make_interval(days := 3) < now()", Ok("t")),
        ("SELECT make_date(year := 2024, month := 2, day := 3), make_date(day => 3, month => 2, year => 2024)", Ok("2024-02-03|2024-02-03")),
        ("SELECT regexp_replace(string := 'abc', pattern := 'b', replacement := 'x')", Ok("axc")),
        ("SELECT addf(a => 1, b => 2), addf(b := 1, a := 2), addf(1, b := 3)", Ok("5|4|7")),
        ("SELECT addf(b := k, a := 0) FROM n ORDER BY k", Ok("2 / 4")),
        ("SELECT k FROM n WHERE addf(b := k, a := 0) = 4", Ok("2")),
        ("SELECT addf(b := addf(b := 1, a := 0), a := 1)", Ok("5")),
        ("SELECT addf(a := 1, c := 2)", Err("42883")),
        ("SELECT addf(a := 1, 2)", Err("42601")),
        ("SELECT 'a := b', $$x := 1$$", Ok("a := b|x := 1")),
    ];
    all(&db, &mut s, "n", &cases).await;
}

/// `date_trunc` has no form for a time with a zone, a number or text.
#[tokio::test]
async fn date_trunc_refuses_what_has_no_date() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dt (k int, tz timetz, t text)").await;
    ok(&db, &mut s, "INSERT INTO dt VALUES (1, '10:20+02', '2024-01-01')").await;
    let cases = [
        ("SELECT date_trunc('hour', '10:20+02'::timetz)", Err("42883")),
        ("SELECT date_trunc('hour', tz) FROM dt", Err("42883")),
        ("SELECT date_trunc('day', k) FROM dt", Err("42883")),
        ("SELECT date_trunc('day', t) FROM dt", Err("42883")),
        ("SELECT date_trunc('hour', '10:20'::time), date_trunc('hour', '1 day 10:20'::interval)", Ok("10:00:00|1 day 10:00:00")),
        ("SELECT date_trunc('hour', '2024-01-01 10:20'::timestamp)", Ok("2024-01-01 10:00:00")),
    ];
    all(&db, &mut s, "dt", &cases).await;
}

/// A `VALUES` list's columns have the types PostgreSQL gives them, alone and
/// as a `FROM` item: a bare `'…'` takes its column's, and each number keeps
/// its own scale.
#[tokio::test]
async fn a_values_list_has_typed_columns() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE bt (k int, ts timestamp)").await;
    ok(&db, &mut s, "INSERT INTO bt VALUES (1, '2024-05-01'), (2, '2024-06-01')").await;
    let cases = [
        ("VALUES ('2026-01-01 10:00+02'::timestamptz)", Ok("2026-01-01 08:00:00+00")),
        ("VALUES ('2026-01-01 10:00'::timestamp), ('2026-01-02 10:00')", Ok("2026-01-01 10:00:00 / 2026-01-02 10:00:00")),
        ("VALUES ('2026-01-02 10:00+00'), ('2026-01-01 10:00+02'::timestamptz)", Ok("2026-01-02 10:00:00+00 / 2026-01-01 08:00:00+00")),
        (
            "SELECT pg_typeof(a), a FROM (VALUES ('2026-01-01 10:00'::timestamp), ('2026-01-02 10:00')) v(a)",
            Ok("timestamp without time zone|2026-01-01 10:00:00 / timestamp without time zone|2026-01-02 10:00:00"),
        ),
        (
            "SELECT pg_typeof(a), a FROM (VALUES ('2026-01-01'::date), ('2026-01-02 10:00'::timestamp)) v(a)",
            Ok("timestamp without time zone|2026-01-01 00:00:00 / timestamp without time zone|2026-01-02 10:00:00"),
        ),
        ("SELECT pg_typeof(a), a FROM (VALUES (null::date), ('2026-01-02')) v(a)", Ok("date|NULL / date|2026-01-02")),
        ("SELECT pg_typeof(a), a FROM (VALUES ('10:00'::time), ('11:00')) v(a)", Ok("time without time zone|10:00:00 / time without time zone|11:00:00")),
        ("SELECT pg_typeof(a), a FROM (VALUES ('1 day'::interval), ('2 days')) v(a)", Ok("interval|1 day / interval|2 days")),
        ("SELECT pg_typeof(a), a FROM (VALUES ('10.0.0.1'::inet), ('10.0.0.2')) v(a)", Ok("inet|10.0.0.1 / inet|10.0.0.2")),
        ("SELECT pg_typeof(a), a FROM (VALUES ('{\"a\":1}'::jsonb), ('{\"b\": 2}')) v(a)", Ok("jsonb|{\"a\": 1} / jsonb|{\"b\": 2}")),
        ("SELECT a, a[1] FROM (VALUES ('{1,2}'::int[]), ('{3}')) v(a)", Ok("{1,2}|1 / {3}|3")),
        ("VALUES ('10:00+02'::timetz), ('11:00')", Ok("10:00:00+02 / 11:00:00+00")),
        ("SELECT pg_typeof(a), a FROM (VALUES ('5'), (1)) v(a)", Ok("integer|5 / integer|1")),
        ("SELECT pg_typeof(a), a FROM (VALUES (1), (2.5)) v(a)", Ok("numeric|1 / numeric|2.5")),
        ("SELECT pg_typeof(a), a FROM (VALUES (null), ('x')) v(a)", Ok("text|NULL / text|x")),
        ("VALUES (1.50, 'a'), (2, 'b')", Ok("1.50|a / 2|b")),
        ("VALUES (1.50, 'a'), (2, 'b') ORDER BY 1 DESC", Ok("2|b / 1.50|a")),
        ("SELECT n + 1 FROM (VALUES (1.50, 'a'), (2, 'b')) v(n, t) ORDER BY n", Ok("2.50 / 3")),
        ("SELECT sum(n) FROM (VALUES (1.50, 'a'), (2, 'b')) v(n, t)", Ok("3.50")),
        ("VALUES (1.10), (2.2), (-3), (1e3)", Ok("1.10 / 2.2 / -3 / 1000")),
        ("VALUES ('1.50'), (2.5)", Ok("1.50 / 2.5")),
        ("VALUES (1.5::numeric(5,2)), (2)", Ok("1.50 / 2")),
        ("VALUES (now() > '2020-01-01'), (null)", Ok("t / NULL")),
        (
            "SELECT k, v.x FROM bt JOIN (VALUES (1, '2024-01-01 10:00+02'::timestamptz), (2, '2024-01-02')) v(y, x) ON v.y = bt.k ORDER BY k",
            Ok("1|2024-01-01 08:00:00+00 / 2|2024-01-02 00:00:00+00"),
        ),
        ("SELECT k FROM bt JOIN (VALUES ('2024-05-01'::timestamp), ('2024-07-01')) v(x) ON v.x = bt.ts", Ok("1")),
        ("SELECT * FROM (VALUES ('(1,2)'::point), ('(3,4)')) v(a)", Ok("(1,2) / (3,4)")),
        ("SELECT pg_typeof(a), a FROM (VALUES (NULL::numeric(5,2)), ('1.5')) v(a)", Ok("numeric|NULL / numeric|1.5")),
        ("VALUES (1), ('x')", Err("22P02")),
        ("VALUES ('2026-01-01'::date), ('nope')", Err("22007")),
        ("VALUES (1), (true)", Err("42804")),
    ];
    all(&db, &mut s, "VALUES", &cases).await;
}

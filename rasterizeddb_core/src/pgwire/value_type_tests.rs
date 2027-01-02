//! Values in the types they have: integer keys of `mod`, empty byte strings,
//! times of day, arrays, and bit strings of a declared length. Every answer is
//! PostgreSQL 18's.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use super::untyped_param_tests::kinds;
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

async fn all(db: &Arc<Database>, s: &mut Session, using: &str, cases: &[(&str, Result<&str, &str>)]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = answer(db, s, sql).await;
        if got.as_deref().map_err(String::as_str) != *expected {
            wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "table v{using}:\n{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expressions_answer_in_the_type_of_their_values() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS v").await;
        ok(
            &db,
            &mut s,
            &format!(
                "CREATE TABLE v (id int, k int, bo bool, t text, by bytea, ti time, tz timetz, iv interval, ia int[], \
                 ta text[], \"Straße\" text){using}"
            ),
        )
        .await;
        ok(
            &db,
            &mut s,
            r"INSERT INTO v VALUES (1, 1, true, 'b1', '\x', '10:20:30.5', '10:20+02', '1 day 02:03:04', '{3}', '{a,x}', 'aa'), (2, 2, false, 'b2', '\x05', '00:00', '11:00-05:30', '3 mons', '{1,2}', '{b}', 'bb')",
        )
        .await;
        ok(&db, &mut s, "INSERT INTO v (id, k) VALUES (3, 3)").await;
        let cases = [
            (r#"SELECT mod(k, 2), count(*) FROM v GROUP BY 1 ORDER BY 1"#, Ok(r#"0|1 / 1|2"#)),
            (r#"SELECT k % 2, sum(id) FROM v GROUP BY k % 2 ORDER BY 1"#, Ok(r#"0|2 / 1|4"#)),
            (r#"SELECT mod(k, 2::bigint), count(*) FROM v GROUP BY 1 ORDER BY 1"#, Ok(r#"0|1 / 1|2"#)),
            (r#"SELECT id, by = '\x'::bytea, nullif(by, by) IS NULL FROM v ORDER BY id"#, Ok(r#"1|t|t / 2|f|t / 3|NULL|t"#)),
            (r#"SELECT count(*) FILTER (WHERE by = '\x') FROM v"#, Ok(r#"1"#)),
            (r#"SELECT id FROM v ORDER BY coalesce(by, '\x01'::bytea), id"#, Ok(r#"1 / 3 / 2"#)),
            (r#"SELECT count(*) FILTER (WHERE ia @> ARRAY[3]) FROM v"#, Ok(r#"1"#)),
            (r#"SELECT count(*) FILTER (WHERE ta <@ ARRAY['a','x']) FROM v"#, Ok(r#"1"#)),
            (r#"SELECT id, CASE WHEN ia @> ARRAY[3] THEN 'y' ELSE 'n' END FROM v ORDER BY id"#, Ok(r#"1|y / 2|n / 3|n"#)),
            (r#"SELECT id, extract(hour FROM ti), extract(minute FROM ti), extract(second FROM ti) FROM v ORDER BY id"#, Ok(r#"1|10|20|30.500000 / 2|0|0|0.000000 / 3|NULL|NULL|NULL"#)),
            (r#"SELECT extract(epoch FROM ti), extract(milliseconds FROM ti), extract(microseconds FROM ti) FROM v WHERE id = 1"#, Ok(r#"37230.500000|30500.000|30500000"#)),
            (r#"SELECT id, extract(epoch FROM tz), extract(timezone FROM tz), extract(timezone_hour FROM tz), extract(timezone_minute FROM tz) FROM v ORDER BY id"#, Ok(r#"1|30000.000000|7200|2|0 / 2|59400.000000|-19800|-5|-30 / 3|NULL|NULL|NULL|NULL"#)),
            (r#"SELECT date_part('second', ti), date_part('epoch', ti) FROM v WHERE id = 1"#, Ok(r#"30.5|37230.5"#)),
            (r#"SELECT extract(day FROM ti) FROM v"#, Err(r#"0A000"#)),
            (r#"SELECT extract(nonsense FROM ti) FROM v"#, Err(r#"22023"#)),
            (r#"SELECT date_trunc('hour', ti), date_trunc('hour', iv), date_trunc('month', iv) FROM v ORDER BY id"#, Ok(r#"10:00:00|1 day 02:00:00|00:00:00 / 00:00:00|3 mons|3 mons / NULL|NULL|NULL"#)),
            (r#"SELECT id FROM v WHERE CASE WHEN bo THEN 'a' ELSE t END ~ 'a|b' ORDER BY id"#, Ok(r#"1 / 2"#)),
            (r#"SELECT id FROM v WHERE CASE WHEN bo THEN CASE WHEN k = 1 THEN 'c' END ELSE t END ~ '^b' ORDER BY id"#, Ok(r#"2"#)),
            (r#"SELECT id FROM v WHERE "Straße" ~ '^a' ORDER BY id"#, Ok(r#"1"#)),
            (r#"SELECT id FROM v WHERE ta[1] ~ 'a' ORDER BY id"#, Ok(r#"1"#)),
            (r#"SELECT id FROM v WHERE ta[1]::text ~ 'a' ORDER BY id"#, Ok(r#"1"#)),
            (r#"SELECT id FROM v WHERE t::varchar(3) ~ 'b1' ORDER BY id"#, Ok(r#"1"#)),
            (r#"SELECT mod((-9223372036854775808)::bigint, (-1)::bigint)"#, Ok(r#"0"#)),
            (r#"SELECT B'101'::int, 5::bit(3)::int, (-1)::bit(32)::int, B'101'::bigint"#, Ok(r#"5|5|-1|5"#)),
            (r#"SELECT count(DISTINCT substring(t from '[a-z]+')) FROM v"#, Ok(r#"1"#)),
            (r#"SELECT id FROM v ORDER BY ARRAY[-k, id]"#, Ok(r#"3 / 2 / 1"#)),
            (r#"SELECT ARRAY[E'a\tb', E'c\nd', 'e f', 'g']::text"#, Ok(r#"{"a	b","c
d","e f",g}"#)),
            (r#"SELECT length(B'1010'), octet_length(B'101010101'), bit_length('101'::varbit)"#, Ok(r#"4|2|3"#)),
        ];
        all(&db, &mut s, using, &cases).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bit_string_is_held_to_its_declared_length() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS b").await;
        let create = format!("CREATE TABLE b (id int PRIMARY KEY, e bit(3), f bit varying(3), g varbit, a bit(3)[]){using}");
        ok(&db, &mut s, &create).await;
        ok(
            &db,
            &mut s,
            "INSERT INTO b VALUES (1, '101', '10', '10101', '{101,111}'), (2, NULL, NULL, NULL, NULL), (3, '000', '', '', '{}')",
        )
        .await;
        let cases = [
            (r#"INSERT INTO b (id, e) VALUES (4, '1010')"#, Err(r#"22026"#)),
            (r#"INSERT INTO b (id, e) VALUES (4, '10')"#, Err(r#"22026"#)),
            (r#"INSERT INTO b (id, e) VALUES (4, '')"#, Err(r#"22026"#)),
            (r#"INSERT INTO b (id, f) VALUES (4, '1010')"#, Err(r#"22001"#)),
            (r#"INSERT INTO b (id, f) VALUES (4, '1000')"#, Err(r#"22001"#)),
            (r#"INSERT INTO b (id, a) VALUES (4, '{10}')"#, Err(r#"22026"#)),
            (r#"INSERT INTO b (id, e) SELECT 4, g FROM b WHERE id = 1"#, Err(r#"22026"#)),
            (r#"UPDATE b SET e = '1111' WHERE id = 1"#, Err(r#"22026"#)),
            (r#"UPDATE b SET e = f WHERE id = 1"#, Err(r#"22026"#)),
            (r#"UPDATE b SET f = g WHERE id = 1"#, Err(r#"22001"#)),
            (r#"INSERT INTO b (id, e, f) VALUES (5, '1010'::bit(3), '1011'::varbit(3))"#, Ok(r#""#)),
            (r#"UPDATE b SET f = e WHERE id = 5"#, Ok(r#""#)),
            (r#"SELECT id, e, f, g, a FROM b ORDER BY id"#, Ok(r#"1|101|10|10101|{101,111} / 2|NULL|NULL|NULL|NULL / 3|000|||{} / 5|101|101|NULL|NULL"#)),
            (r#"SELECT id FROM b WHERE e = '101' ORDER BY id"#, Ok(r#"1 / 5"#)),
            (r#"SELECT '1010'::bit(3), '1010'::varbit(3), '10'::bit(4), '10'::varbit(4), '101010101'::bit(9), '111111111'::bit(8), B'11'::bit(10)"#, Ok(r#"101|101|1000|10|101010101|11111111|1100000000"#)),
            (r#"SELECT 5::bit(8), (-5)::bit(4), 300::bit(4), 5::bigint::bit(66), (-5)::bigint::bit(66), 1::bit"#, Ok(r#"00000101|1011|1100|000000000000000000000000000000000000000000000000000000000000000101|111111111111111111111111111111111111111111111111111111111111111011|1"#)),
            (r#"SELECT '{1010,1}'::bit(3)[], '{1010,1}'::varbit(3)[]"#, Ok(r#"{101,100}|{101,1}"#)),
            (r#"SELECT CAST('1010' AS bit varying(2)), '101'::"bit""#, Ok(r#"10|101"#)),
            (r#"SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'b'::regclass AND attnum > 1 AND attnum < 5 ORDER BY attnum"#, Ok(r#"bit(3) / bit varying(3) / bit varying"#)),
            (r#"SELECT column_name, data_type, character_maximum_length, character_octet_length FROM information_schema.columns WHERE table_name = 'b' AND column_name IN ('e', 'f', 'g') ORDER BY ordinal_position"#, Ok(r#"e|bit|3|NULL / f|bit varying|3|NULL / g|bit varying|NULL|NULL"#)),
            (r#"ALTER TABLE b ALTER COLUMN e TYPE bit(4)"#, Err(r#"22026"#)),
            (r#"ALTER TABLE b ALTER COLUMN f TYPE bit varying(2)"#, Err(r#"22001"#)),
            (r#"ALTER TABLE b ALTER COLUMN f TYPE bit varying(5)"#, Ok(r#""#)),
            (r#"UPDATE b SET f = '10101' WHERE id = 1"#, Ok(r#""#)),
            (r#"ALTER TABLE b ALTER COLUMN f TYPE bit varying"#, Ok(r#""#)),
            (r#"UPDATE b SET f = '1010101' WHERE id = 1"#, Ok(r#""#)),
            (r#"ALTER TABLE b ADD COLUMN h bit(2) DEFAULT '10'"#, Ok(r#""#)),
            (r#"INSERT INTO b (id, h) VALUES (6, '1')"#, Err(r#"22026"#)),
            (r#"SELECT id, f, h FROM b ORDER BY id"#, Ok(r#"1|1010101|10 / 2|NULL|10 / 3||10 / 5|101|10"#)),
            (r#"CREATE TABLE bad (e bit(0))"#, Err(r#"22023"#)),
            (r#"CREATE TABLE bad (e varbit(83886081))"#, Err(r#"22023"#)),
            (r#"SELECT '1'::bit(0)"#, Err(r#"22023"#)),
        ];
        all(&db, &mut s, using, &cases).await;
    }
}

/// A bare `bit` is what every dump of an older server says for `bit(n)`: it
/// has no length, and a new dump of it says so in a way that PostgreSQL does
/// not read as one bit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bit_column_without_a_length_takes_any() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE b (e bit, f \"bit\")").await;
    ok(&db, &mut s, "INSERT INTO b VALUES ('1010', '101'), ('1', '')").await;
    ok(&db, &mut s, "CREATE TABLE c (LIKE b)").await;
    ok(&db, &mut s, "INSERT INTO c SELECT e, f FROM b").await;
    let cases = [
        ("SELECT e, f FROM c ORDER BY length(e)", Ok("1| / 1010|101")),
        (
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'c'::regclass AND attnum > 0 ORDER BY attnum",
            Ok("\"bit\" / \"bit\""),
        ),
        // Given a length, it is held to it.
        ("ALTER TABLE c ALTER COLUMN e TYPE bit(4)", Err("22026")),
        ("DELETE FROM c WHERE length(e) = 1", Ok("")),
        ("ALTER TABLE c ALTER COLUMN e TYPE bit(4)", Ok("")),
        ("INSERT INTO c (e) VALUES ('1')", Err("22026")),
    ];
    all(&db, &mut s, "", &cases).await;
}

//! Values in the types they have: integer keys of `mod`, empty byte strings,
//! times of day and arrays. Every answer is PostgreSQL 18's.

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
            (r#"SELECT count(DISTINCT substring(t from '[a-z]+')) FROM v"#, Ok(r#"1"#)),
            (r#"SELECT id FROM v ORDER BY ARRAY[-k, id]"#, Ok(r#"3 / 2 / 1"#)),
            (r#"SELECT ARRAY[E'a\tb', E'c\nd', 'e f', 'g']::text"#, Ok(r#"{"a	b","c
d","e f",g}"#)),
        ];
        all(&db, &mut s, using, &cases).await;
    }
}

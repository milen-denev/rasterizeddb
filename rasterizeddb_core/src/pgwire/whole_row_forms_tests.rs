//! Whole rows counted, tested for NULL and read from joins and record
//! functions; arrays of documents; aliases with a dot or a quote in them; a
//! json column beside a call that makes json; rows in triggers; and what a
//! client is told the columns are called. Every answer is PostgreSQL 18's.

use super::correlated_subquery_tests::{native_rows, pg_named};
use super::feature_round_tests::{db, ok};
use super::owner_tests::session;
use super::untyped_param_tests::kinds;
use super::whole_row_tests::{all, described, tables};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_are_counted_tested_and_read_from_functions() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        tables(&db, &mut s, using).await;
        let cases = [
            (r#"SELECT count(b), count(b.*), pg_catalog.count(x) FROM b JOIN (SELECT id AS xid FROM b) x ON x.xid = b.id"#, Ok(r#"3|3|3"#)),
            (r#"SELECT a.id, count(b), count(x) FROM a LEFT JOIN b ON b.a_id = a.id LEFT JOIN (SELECT a_id AS k, label FROM b) x ON x.k = a.id AND b.id = 1 GROUP BY a.id ORDER BY a.id"#, Ok(r#"1|3|2 / 2|1|0 / 3|0|0"#)),
            (r#"SELECT count(DISTINCT x) FROM (SELECT a_id FROM b) x"#, Ok(r#"2"#)),
            (r#"SELECT count(sm) FROM sm"#, Ok(r#"1"#)),
            (r#"SELECT count(label) FROM b"#, Ok(r#"2"#)),
            (r#"SELECT a.id, json_agg(b ORDER BY b.id) FILTER (WHERE b IS NOT NULL) FROM a LEFT JOIN b ON b.a_id = a.id GROUP BY a.id ORDER BY a.id"#, Ok(r#"1|[{"id":1,"a_id":1,"label":"one"}, 
 {"id":2,"a_id":1,"label":"two"}] / 2|NULL / 3|NULL"#)),
            (r#"SELECT a.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE b IS NULL"#, Ok(r#"3"#)),
            (r#"SELECT id FROM b WHERE b IS NOT NULL ORDER BY id"#, Ok(r#"1 / 2"#)),
            (r#"SELECT id, b IS NULL, b.* IS NOT NULL FROM b ORDER BY id"#, Ok(r#"1|f|t / 2|f|t / 3|f|f"#)),
            (r#"SELECT label IS NULL AS b FROM b WHERE label IS NULL"#, Ok(r#"t"#)),
            (r#"SELECT json_object_agg(b.id, b ORDER BY b.id DESC) FROM b WHERE id < 3"#, Ok(r#"{ "2" : {"id":2,"a_id":1,"label":"two"}, "1" : {"id":1,"a_id":1,"label":"one"} }"#)),
            (r#"SELECT jsonb_agg(DISTINCT x) FROM (SELECT a_id FROM b) x"#, Ok(r#"[{"a_id": 1}, {"a_id": 2}]"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT * FROM b JOIN sm USING (id)) x"#, Ok(r#"{"id":1,"a_id":1,"label":"one","sm":7}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT * FROM sm NATURAL LEFT JOIN b) x"#, Ok(r#"{"id":1,"sm":7,"a_id":1,"label":"one"}"#)),
            (r#"SELECT row_to_json(j) FROM jsonb_to_recordset('[{"a":1,"b":"x"},{"a":2}]') AS j(a int, b text)"#, Ok(r#"{"a":1,"b":"x"} / {"a":2,"b":null}"#)),
            (r#"SELECT row_to_json(j) FROM json_to_recordset('[{"a":1,"b":{"z" : 1,"b":null}},{"a":2,"a":3,"b":null}]') AS j(a int, b json)"#, Ok(r#"{"a":1,"b":{"z" : 1,"b":null}} / {"a":3,"b":null}"#)),
            (r#"SELECT * FROM json_to_record('{"a":"5","t":"x y","n":null}') AS r(a int, t text, n text, m text)"#, Ok(r#"5|x y|NULL|NULL"#)),
            (r#"SELECT * FROM json_to_record('[1]') AS r(a int)"#, Err(r#"22023"#)),
            (r#"SELECT * FROM json_to_recordset('{}') AS r(a int)"#, Err(r#"22023"#)),
            (r#"SELECT * FROM json_to_recordset('[1]') AS r(a int)"#, Err(r#"22023"#)),
            (r#"SELECT b.id, (SELECT row_to_json(e) FROM (SELECT b.id, 5 AS k) AS e) FROM b ORDER BY b.id"#, Ok(r#"1|{"id":1,"k":5} / 2|{"id":2,"k":5} / 3|{"id":3,"k":5}"#)),
            (r#"WITH src AS (SELECT b.* FROM b) SELECT null::bigint AS total, pg_catalog.count(t) AS page_total, coalesce(json_agg(t), '[]') AS body FROM (SELECT * FROM src WHERE id = 1) t"#, Ok(r#"NULL|1|[{"id":1,"a_id":1,"label":"one"}]"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT id, label AS "First Name", 2 AS "x-y" FROM b WHERE id = 1) x"#, Ok(r#"{"id":1,"First Name":"one","x-y":2}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT count(*) AS "Total Count" FROM b) x"#, Ok(r#"{"Total Count":3}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT count(*) OVER (), row_number() OVER (ORDER BY id) FROM b WHERE id = 1) x"#, Ok(r#"{"count":1,"row_number":1}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT count(*) FILTER (WHERE id = 1) FROM b) x"#, Ok(r#"{"count":1}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) FROM b) x"#, Ok(r#"{"percentile_cont":2}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT a_id, percentile_disc(0.5) WITHIN GROUP (ORDER BY id) AS p, mode() WITHIN GROUP (ORDER BY id) FROM b GROUP BY a_id) x ORDER BY a_id"#, Ok(r#"{"a_id":1,"p":1,"mode":1} / {"a_id":2,"p":3,"mode":3}"#)),
            (r#"SELECT a.id, (SELECT row_to_json(x) FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) AS p FROM b WHERE b.a_id = a.id) x) FROM a ORDER BY a.id"#, Ok(r#"1|{"p":1.5} / 2|{"p":3} / 3|{"p":null}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT count(*) AS n FROM b AS within GROUP BY a_id HAVING a_id = 1) x"#, Ok(r#"{"n":2}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT id::double precision, DATE '2020-01-01' FROM b WHERE id = 1) x"#, Ok(r#"{"id":1,"date":"2020-01-01"}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT (SELECT 1) FROM sm) x"#, Ok(r#"{"?column?":1}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT NULL FROM sm) x"#, Ok(r#"{"?column?":null}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT -1::int, id FROM sm) x"#, Ok(r#"{"?column?":-1,"id":1}"#)),
            (r#"SELECT row_to_json(x) FROM (SELECT (SELECT id + 1 FROM sm)::text FROM sm) x"#, Ok(r#"{"?column?":"2"}"#)),
            (r#"WITH x AS (SELECT max(id) OVER (), label FROM b WHERE id = 1) SELECT to_jsonb(x) FROM x"#, Ok(r#"{"max": 1, "label": "one"}"#)),
        ];
        all(&db, &mut s, using, &cases).await;
    }
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_a_column_only_table_are_counted_and_tested() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, " USING column_only").await;
    let cases = [
        (r#"SELECT count(b), count(b.*) FROM b"#, Ok("3|3")),
        (r#"SELECT id, b IS NULL, b.* IS NOT NULL FROM b ORDER BY id"#, Ok("1|f|t / 2|f|t / 3|f|f")),
        (r#"SELECT a.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE b IS NULL"#, Ok("3")),
    ];
    all(&db, &mut s, " USING column_only", &cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_a_partitioned_table_are_counted() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id int, k int) PARTITION BY RANGE (id)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
        "INSERT INTO p VALUES (1, 5), (11, NULL)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let cases = [
        ("SELECT count(p), count(p.*) FROM p", Ok("2|2")),
        ("SELECT id FROM p WHERE p IS NOT NULL", Ok("1")),
    ];
    all(&db, &mut s, "", &cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn array_elements_are_documents() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    ok(&db, &mut s, "CREATE TABLE ar (id int, ja jsonb[], ts timestamptz[], jj json[])").await;
    ok(
        &db,
        &mut s,
        r#"INSERT INTO ar VALUES (1, ARRAY['{"k":1}'::jsonb], '{"2024-01-01 00:00:00+00"}', ARRAY['{"k":  1}'::json, NULL])"#,
    )
    .await;
    let cases = [
            (r#"SELECT to_json(ARRAY['{"k":1}'::jsonb]), to_jsonb(ARRAY['{"k":1}'::json])"#, Ok(r#"[{"k": 1}]|[{"k": 1}]"#)),
            (r#"SELECT row_to_json(ar) FROM ar"#, Ok(r#"{"id":1,"ja":[{"k": 1}],"ts":["2024-01-01T00:00:00+00:00"],"jj":[{"k":  1},null]}"#)),
            (r#"SELECT to_json(ts), to_json(ja), to_json(jj) FROM ar"#, Ok(r#"["2024-01-01T00:00:00+00:00"]|[{"k": 1}]|[{"k":  1},null]"#)),
            (r#"SELECT ja, jj, ja[1], jj[1] FROM ar"#, Ok(r#"{"{\"k\": 1}"}|{"{\"k\":  1}",NULL}|{"k": 1}|{"k":  1}"#)),
            (r#"SELECT to_json(ARRAY(SELECT jb FROM a WHERE id = 1))"#, Ok(r#"[{"k": 1}]"#)),
            (r#"SELECT to_json(ARRAY(SELECT label FROM b WHERE id < 3 ORDER BY id))"#, Ok(r#"["one","two"]"#)),
            (r#"SELECT ARRAY(SELECT label FROM b WHERE id < 3 ORDER BY id) || 'z'::text, array_length(ARRAY(SELECT label FROM b), 1)"#, Ok(r#"{one,two,z}|3"#)),
            (r#"SELECT coalesce((SELECT ia FROM a WHERE id = 1), '{}')"#, Ok(r#"{1,NULL}"#)),
    ];
    all(&db, &mut s, "", &cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_json_column_beside_a_call_that_makes_json() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        tables(&db, &mut s, using).await;
        let cases = [
            (r#"SELECT CASE WHEN json_typeof(j) = 'array' THEN j ELSE json_build_array(j) END AS val FROM a WHERE id <> 2 ORDER BY id"#, Ok(r#"[{"k": 1}] / []"#)),
            (r#"SELECT coalesce(j, json_build_array(id)) FROM a ORDER BY id"#, Ok(r#"{"k": 1} / [2] / []"#)),
            (r#"SELECT CASE WHEN id = 1 THEN to_json(id) ELSE j END FROM a ORDER BY id"#, Ok(r#"1 / NULL / []"#)),
            (r#"SELECT id FROM a WHERE coalesce(j, json_build_array(1))::text = '[1]'"#, Ok(r#"2"#)),
            (r#"SELECT coalesce(j, 'x'::text) FROM a"#, Err(r#"42804"#)),
            (r#"SELECT coalesce('x'::text, j) FROM a"#, Err(r#"42804"#)),
            (r#"SELECT CASE WHEN id = 1 THEN j ELSE 'x'::text END FROM a"#, Err(r#"42804"#)),
            (r#"SELECT CASE WHEN id = 1 THEN 'x'::text ELSE j END FROM a"#, Err(r#"42804"#)),
            (r#"SELECT j FROM a UNION ALL SELECT name FROM a"#, Err(r#"42804"#)),
            (r#"SELECT j FROM a WHERE id = 1 UNION ALL SELECT '[1]'"#, Ok(r#"{"k": 1} / [1]"#)),
            (r#"SELECT coalesce(j, 'x') FROM a"#, Err(r#"22P02"#)),
            (r#"SELECT CASE WHEN id = 1 THEN j ELSE 'x' END FROM a"#, Err(r#"22P02"#)),
            (r#"SELECT coalesce(j::text, 'x'::text), coalesce(j, NULL) FROM a ORDER BY id"#, Ok(r#"{"k": 1}|{"k": 1} / x|NULL / []|[]"#)),
            (r#"SELECT coalesce(j, jb) FROM a"#, Err(r#"42846"#)),
            (r#"SELECT coalesce(j, '[7]') FROM a ORDER BY id"#, Ok(r#"{"k": 1} / [7] / []"#)),
            (r#"SELECT coalesce(b.j, json_build_array(1)) FROM a LEFT JOIN a b ON b.id = a.id AND b.id = 1 ORDER BY a.id"#, Ok(r#"{"k": 1} / [1] / [1]"#)),
        ];
        all(&db, &mut s, using, &cases).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aliases_with_a_dot_or_a_quote() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    let cases = [
            (r#"SELECT "x.y"."id" FROM b AS "x.y" ORDER BY "x.y"."id""#, Ok(r#"1 / 2 / 3"#)),
            (r#"SELECT "_root.base"."id" FROM (SELECT * FROM b) AS "_root.base" ORDER BY 1"#, Ok(r#"1 / 2 / 3"#)),
            (r#"SELECT json_agg("root" ORDER BY "root.pg.id" DESC) FROM (SELECT id AS "root.pg.id", json_build_object('id', id) AS "root" FROM b) AS "_root""#, Ok(r#"[{"id" : 3}, {"id" : 2}, {"id" : 1}]"#)),
            (r#"SELECT "a.b" FROM (SELECT id AS "a.b" FROM b) r WHERE "a.b" = 1"#, Ok(r#"1"#)),
            (r#"SELECT id AS "a.b" FROM b ORDER BY "a.b" DESC"#, Ok(r#"3 / 2 / 1"#)),
            (r#"SELECT json_agg(q) FROM (SELECT id AS "it's", label AS "l, (m)" FROM b WHERE id = 1) q"#, Ok(r#"[{"it's":1,"l, (m)":"one"}]"#)),
            (r#"SELECT row_to_json(q) FROM (SELECT id AS "a.b" FROM b WHERE id = 1) q"#, Ok(r#"{"a.b":1}"#)),
            (r#"WITH "w.x" AS (SELECT id FROM b) SELECT count("w.x") FROM "w.x""#, Ok(r#"3"#)),
    ];
    all(&db, &mut s, "", &cases).await;
    let (names, rows) = pg_named(&db, &mut s, r#"SELECT id AS "a.b", label AS "it's" FROM b WHERE id = 1"#).await;
    assert_eq!(names, ["a.b", "it's"]);
    assert_eq!(rows, [[Some("1".to_string()), Some("one".to_string())]]);
    let columns = described(&db, r#"SELECT id AS "a.b" FROM b"#).await;
    assert_eq!(columns.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(), ["a.b"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returned_items_have_postgresqls_names() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rt (id int PRIMARY KEY, name text, j json)").await;
    let cases: [(&str, &[&str], &str); 8] = [
        (
            "INSERT INTO rt VALUES (1, 'a', '3') RETURNING json_build_object('d', j), upper('a'), j::text",
            &["json_build_object", "upper", "j"],
            r#"{"d" : 3}|A|3"#,
        ),
        (
            "UPDATE rt SET name = 'b' RETURNING to_jsonb(name), upper(name), id + 1, name",
            &["to_jsonb", "upper", "?column?", "name"],
            r#""b"|B|2|b"#,
        ),
        (
            "UPDATE rt SET name = 'b' RETURNING lower(name), id::text, CASE WHEN id = 1 THEN 2 END, 5, coalesce(name, 'x')",
            &["lower", "id", "case", "?column?", "coalesce"],
            "b|1|2|5|b",
        ),
        (
            "UPDATE rt SET name = 'b' RETURNING rt.id, id AS q, name || 'a', rt.*",
            &["id", "q", "?column?", "id", "name", "j"],
            "1|1|ba|1|b|3",
        ),
        (
            "UPDATE rt SET name = 'b' FROM (SELECT 1 AS k) x WHERE id = x.k RETURNING upper(name), x.k, x.k + 1",
            &["upper", "k", "?column?"],
            "B|1|2",
        ),
        (
            "INSERT INTO rt VALUES (1, 'a', '3') ON CONFLICT (id) DO UPDATE SET name = 'z' RETURNING upper(name), id + 1",
            &["upper", "?column?"],
            "Z|2",
        ),
        ("SELECT id + 1, 2 FROM rt", &["?column?", "?column?"], "2|2"),
        (
            "DELETE FROM rt WHERE id = 1 RETURNING to_jsonb(name), upper(name), id + 1, name",
            &["to_jsonb", "upper", "?column?", "name"],
            r#""z"|Z|2|z"#,
        ),
    ];
    for (sql, expected, row) in cases {
        let (names, rows) = pg_named(&db, &mut s, sql).await;
        assert_eq!(names, expected, "{sql}");
        let cells: Vec<&str> = rows[0].iter().map(|c| c.as_deref().unwrap_or("NULL")).collect();
        assert_eq!((rows.len(), cells.join("|").as_str()), (1, row), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquerys_value_is_described_by_its_type() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    for (sql, ty) in [
        ("SELECT (SELECT j FROM a WHERE id = 1) AS v", DbType::JSONTEXT),
        ("SELECT (SELECT jb FROM a WHERE id = 1) AS v", DbType::JSONB),
        ("SELECT (ARRAY[1, 2])[1] AS v", DbType::I32),
    ] {
        assert_eq!(described(&db, sql).await, [("v".to_string(), ty)], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggers_rows_as_json_and_compared() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        r#"CREATE TABLE tt (id int PRIMARY KEY, a text, "Up" int, ar int[], n numeric(10,2), ts timestamptz, c char(3))"#,
        "CREATE TABLE au (op text, o jsonb, n jsonb)",
        r#"CREATE TABLE cp (op text, id int, a text, "Up" int, ar int[], n numeric(10,2), ts timestamptz, c char(3))"#,
        "INSERT INTO tt VALUES (1, 'x', 2, '{1,2}', 1.5, '2024-01-01 00:00:00+00', 'ab')",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.* IS DISTINCT FROM NEW.* THEN \
         INSERT INTO au VALUES ('if', NULL, NULL); END IF; RETURN NULL; END $$",
        "CREATE FUNCTION w() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO au VALUES ('when', NULL, NULL); RETURN NULL; END $$",
        "CREATE TRIGGER t1 AFTER UPDATE ON tt FOR EACH ROW EXECUTE FUNCTION f()",
        "UPDATE tt SET a = 'y'",
        "UPDATE tt SET a = 'y'",
        "DROP TRIGGER t1 ON tt",
        "CREATE TRIGGER t1 AFTER UPDATE ON tt FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION w()",
        "UPDATE tt SET a = 'q'",
        "UPDATE tt SET a = 'q'",
        "DROP TRIGGER t1 ON tt",
        "CREATE FUNCTION l() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO cp SELECT 'U', NEW.*; \
         INSERT INTO cp VALUES ('V', OLD.*); RETURN NULL; END $$",
        "CREATE TRIGGER t1 AFTER UPDATE ON tt FOR EACH ROW EXECUTE FUNCTION l()",
        "UPDATE tt SET a = 'r'",
        "DROP TRIGGER t1 ON tt",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let cases = [
        ("SELECT op FROM au ORDER BY op", Ok("if / when")),
        (
            "SELECT * FROM cp ORDER BY op",
            Ok("U|1|r|2|{1,2}|1.50|2024-01-01 00:00:00+00|ab  / V|1|q|2|{1,2}|1.50|2024-01-01 00:00:00+00|ab "),
        ),
    ];
    all(&db, &mut s, "", &cases).await;

    for sql in [
        "DELETE FROM au",
        "CREATE FUNCTION au() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO au VALUES (TG_OP, to_jsonb(OLD), to_jsonb(NEW)); \
         INSERT INTO au VALUES (TG_OP || ' 2', row_to_json(OLD)::jsonb, jsonb_build_object('o', OLD, 'n', NEW)); \
         IF NEW IS NULL THEN INSERT INTO au VALUES (TG_OP || ' new null', NULL, NULL); END IF; \
         IF OLD IS NULL THEN INSERT INTO au VALUES (TG_OP || ' old null', NULL, NULL); END IF; \
         RETURN NULL; END $$",
        "CREATE TRIGGER t1 AFTER INSERT OR UPDATE OR DELETE ON tt FOR EACH ROW EXECUTE FUNCTION au()",
        "INSERT INTO tt VALUES (2, 'x', NULL, NULL, 1.5, NULL, 'ab')",
        "UPDATE tt SET a = 'k' WHERE id = 1",
        "DELETE FROM tt WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let inserted = r#"{"a": "x", "c": "ab ", "n": 1.50, "Up": null, "ar": null, "id": 2, "ts": null}"#;
    let r = r#"{"a": "r", "c": "ab ", "n": 1.50, "Up": 2, "ar": [1, 2], "id": 1, "ts": "2024-01-01T00:00:00+00:00"}"#;
    let k = r.replace(r#""a": "r""#, r#""a": "k""#);
    let expected = [
        format!("DELETE|{k}|NULL"),
        format!(r#"DELETE 2|{k}|{{"n": null, "o": {k}}}"#),
        "DELETE new null|NULL|NULL".to_string(),
        format!("INSERT|NULL|{inserted}"),
        format!(r#"INSERT 2|NULL|{{"n": {inserted}, "o": null}}"#),
        "INSERT old null|NULL|NULL".to_string(),
        format!("UPDATE|{r}|{k}"),
        format!(r#"UPDATE 2|{r}|{{"n": {k}, "o": {r}}}"#),
    ]
    .join(" / ");
    all(&db, &mut s, "", &[("SELECT * FROM au ORDER BY op", Ok(expected.as_str()))]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_variable_as_json() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        r#"CREATE TABLE tt (id int, a text, "Up" int, n numeric(10,2))"#,
        "CREATE TABLE au (op text, j jsonb)",
        "INSERT INTO tt VALUES (2, 'x', NULL, 1.5)",
        r#"DO $$ DECLARE r record; j jsonb; BEGIN
           SELECT id, a, "Up", n FROM tt INTO r;
           j := to_jsonb(r);
           INSERT INTO au VALUES ('1', j);
           INSERT INTO au VALUES ('2', row_to_json(r)::jsonb);
           SELECT id FROM tt WHERE false INTO r;
           INSERT INTO au VALUES ('3', to_jsonb(r));
           IF r IS NULL THEN INSERT INTO au VALUES ('4', NULL); END IF;
           FOR r IN SELECT id, 5 AS "K v" FROM tt LOOP INSERT INTO au VALUES ('5', to_jsonb(r)); END LOOP;
           END $$"#,
    ] {
        ok(&db, &mut s, sql).await;
    }
    let cases = [(
        "SELECT * FROM au ORDER BY op",
        Ok(r#"1|{"a": "x", "n": 1.50, "Up": null, "id": 2} / 2|{"a": "x", "n": 1.50, "Up": null, "id": 2} / 3|{"id": null} / 4|NULL / 5|{"id": 2, "K v": 5}"#),
    )];
    all(&db, &mut s, "", &cases).await;
}

/// Mutation caught: a computed number given to a function at the engine's nine
/// places, without the zeros PostgreSQL shows; integers beside a NUMERIC in an
/// array taken for text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_functions_numbers_keep_their_places() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        ok(&db, &mut s, "DROP TABLE IF EXISTS nt").await;
        ok(&db, &mut s, &format!("CREATE TABLE nt (id int, n numeric(10,2), v numeric(10,2)){using}")).await;
        ok(&db, &mut s, "INSERT INTO nt VALUES (1, 1.5, NULL)").await;
        let cases = [
            ("SELECT to_jsonb('1.50'::numeric), json_build_array('1.50'::numeric, 1.0 / 3)", Ok("1.50|[1.50, 0.33333333333333333333]")),
            ("SELECT concat('1.50'::numeric, 'x'), concat_ws('-', 1.0 / 3, 1.50), format('%s', 7 / 2.0)", Ok("1.50x|0.33333333333333333333-1.50|3.5000000000000000")),
            ("SELECT to_jsonb(0.00001 * 0.00001), quote_literal('1.50'::numeric), scale('1.50'::numeric)", Ok("0.0000000001|'1.50'|2")),
            ("SELECT to_jsonb(n / 3), to_jsonb(coalesce(v, n)), concat(n / 3), to_json(CASE WHEN id = 1 THEN n ELSE 0 END), to_json(greatest(n, 1)) FROM nt", Ok("0.50000000000000000000|1.50|0.50000000000000000000|1.50|1.50")),
            ("SELECT ARRAY['1.50'::numeric, 2.0], array_append(ARRAY[1.10], '1.50'::numeric), to_json(ARRAY[n, 2]), array_position(ARRAY[1.50, 2], '1.5'::numeric) FROM nt", Ok("{1.50,2.0}|{1.10,1.50}|[1.50,2]|1")),
        ];
        all(&db, &mut s, using, &cases).await;
    }
    for sql in [
        "CREATE TABLE cv (c char(4), n numeric)",
        "INSERT INTO cv VALUES ('ab', 1.500)",
        "CREATE TABLE cj (j jsonb, t text)",
        "DO $$ DECLARE r record; v numeric; BEGIN SELECT * FROM cv INTO r; v := r.n; \
         INSERT INTO cj VALUES (to_jsonb(r), concat(v, r.n)); END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    all(&db, &mut s, "", &[("SELECT * FROM cj", Ok(r#"{"c": "ab  ", "n": 1.500}|1.5001.500"#))]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_are_counted_over_the_native_protocol() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    let rows = native_rows(&db, "SELECT count(b) FROM b WHERE b IS NOT NULL").await;
    assert_eq!(rows, [[Some("2".to_string())]]);
}

//! Whole rows as JSON (`row_to_json(t)`, `json_agg(x)`) and the names of
//! unnamed columns. Every answer is PostgreSQL 18's.

use super::correlated_subquery_tests::native_rows;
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

pub(super) async fn all(db: &Arc<Database>, s: &mut Session, using: &str, cases: &[(&str, Result<&str, &str>)]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = answer(db, s, sql).await;
        if got.as_deref().map_err(String::as_str) != *expected {
            wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "tables{using}:\n{}", wrong.join("\n"));
}

/// Tables `a`, `b` and `sm`.
pub(super) async fn tables(db: &Arc<Database>, s: &mut Session, using: &str) {
    for sql in [
        "DROP TABLE IF EXISTS a".to_string(),
        "DROP TABLE IF EXISTS b".to_string(),
        "DROP TABLE IF EXISTS sm".to_string(),
        format!(
            "CREATE TABLE a (id int, name text, ts timestamptz, w timestamp, d date, n numeric(6,2), f float8, bo bool, ia int[], \
             ch char(4), j json, jb jsonb, u uuid, iv interval, by bytea){using}"
        ),
        format!("CREATE TABLE b (id int NOT NULL, a_id int, label text){using}"),
        format!("CREATE TABLE sm (id int, sm int){using}"),
        r#"INSERT INTO a VALUES (1, 'x "q" é', '2024-02-01 10:00:00.5+00', '2024-02-01 10:00', '2024-02-01', 1.50, 'NaN', true, '{1,NULL}', 'ab', '{"k": 1}', '{"k":1}', '7b226122-3a31-4d00-8000-000000000001', '1 day', '\x05')"#.to_string(),
        "INSERT INTO a (id) VALUES (2)".to_string(),
        "INSERT INTO a (id, name, n, f, bo, ia, ch, j, jb) VALUES (3, 'z', 10, 2.5, false, '{}', 'abcd', '[]', '{}')".to_string(),
        "INSERT INTO b VALUES (1, 1, 'one'), (2, 1, 'two'), (3, 2, NULL)".to_string(),
        "INSERT INTO sm VALUES (1, 7)".to_string(),
    ] {
        ok(db, s, &sql).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_row_is_a_json_object() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        tables(&db, &mut s, using).await;
        let cases = [
            (r#"SELECT to_json(sm) FROM sm"#, Ok(r#"7"#)),
            (r#"SELECT row_to_json(a) FROM a ORDER BY id"#, Ok(r#"{"id":1,"name":"x \"q\" é","ts":"2024-02-01T10:00:00.5+00:00","w":"2024-02-01T10:00:00","d":"2024-02-01","n":1.50,"f":"NaN","bo":true,"ia":[1,null],"ch":"ab  ","j":{"k": 1},"jb":{"k": 1},"u":"7b226122-3a31-4d00-8000-000000000001","iv":"1 day","by":"\\x05"} / {"id":2,"name":null,"ts":null,"w":null,"d":null,"n":null,"f":null,"bo":null,"ia":null,"ch":null,"j":null,"jb":null,"u":null,"iv":null,"by":null} / {"id":3,"name":"z","ts":null,"w":null,"d":null,"n":10.00,"f":2.5,"bo":false,"ia":[],"ch":"abcd","j":[],"jb":{},"u":null,"iv":null,"by":null}"#)),
            (r#"SELECT to_jsonb(a) - 'u' FROM a WHERE id = 1"#, Ok(r#"{"d": "2024-02-01", "f": "NaN", "j": {"k": 1}, "n": 1.50, "w": "2024-02-01T10:00:00", "bo": true, "by": "\\x05", "ch": "ab  ", "ia": [1, null], "id": 1, "iv": "1 day", "jb": {"k": 1}, "ts": "2024-02-01T10:00:00.5+00:00", "name": "x \"q\" é"}"#)),
            (r#"SELECT row_to_json(b), to_json(b.*)::text FROM b WHERE id = 3"#, Ok(r#"{"id":3,"a_id":2,"label":null}|{"id":3,"a_id":2,"label":null}"#)),
            (r#"SELECT row_to_json(b, true) FROM b WHERE id = 1"#, Ok(r#"{"id":1,
 "a_id":1,
 "label":"one"}"#)),
            (r#"SELECT json_agg(b ORDER BY id DESC) FROM b"#, Ok(r#"[{"id":3,"a_id":2,"label":null}, 
 {"id":2,"a_id":1,"label":"two"}, 
 {"id":1,"a_id":1,"label":"one"}]"#)),
            (r#"SELECT jsonb_agg(b ORDER BY b.id) FROM b"#, Ok(r#"[{"id": 1, "a_id": 1, "label": "one"}, {"id": 2, "a_id": 1, "label": "two"}, {"id": 3, "a_id": 2, "label": null}]"#)),
            (r#"SELECT json_agg(row_to_json(x) ORDER BY id) FROM (SELECT id, label FROM b) x"#, Ok(r#"[{"id":1,"label":"one"}, {"id":2,"label":"two"}, {"id":3,"label":null}]"#)),
            (r#"SELECT coalesce(json_agg(x), '[]') FROM (SELECT * FROM b WHERE id > 9) x"#, Ok(r#"[]"#)),
            (r#"SELECT coalesce(json_agg(x), '[]') FROM (SELECT b.*, a.name FROM b JOIN a ON a.id = b.a_id WHERE b.id = 1) x"#, Ok(r#"[{"id":1,"a_id":1,"label":"one","name":"x \"q\" é"}]"#)),
            (r#"SELECT a.id, (SELECT json_agg(b ORDER BY b.id) FROM b WHERE b.a_id = a.id) FROM a ORDER BY a.id"#, Ok(r#"1|[{"id":1,"a_id":1,"label":"one"}, 
 {"id":2,"a_id":1,"label":"two"}] / 2|[{"id":3,"a_id":2,"label":null}] / 3|NULL"#)),
            (r#"SELECT a.id, l.bs FROM a LEFT JOIN LATERAL (SELECT json_agg(b ORDER BY b.id) AS bs FROM b WHERE b.a_id = a.id) l ON true ORDER BY a.id"#, Ok(r#"1|[{"id":1,"a_id":1,"label":"one"}, 
 {"id":2,"a_id":1,"label":"two"}] / 2|[{"id":3,"a_id":2,"label":null}] / 3|NULL"#)),
            (r#"SELECT a.id, row_to_json(b) FROM a LEFT JOIN b ON b.a_id = a.id ORDER BY a.id, b.id"#, Ok(r#"1|{"id":1,"a_id":1,"label":"one"} / 1|{"id":2,"a_id":1,"label":"two"} / 2|{"id":3,"a_id":2,"label":null} / 3|NULL"#)),
            (r#"SELECT a.id, json_agg(b ORDER BY b.id) FILTER (WHERE b.id IS NOT NULL) FROM a LEFT JOIN b ON b.a_id = a.id GROUP BY a.id ORDER BY a.id"#, Ok(r#"1|[{"id":1,"a_id":1,"label":"one"}, 
 {"id":2,"a_id":1,"label":"two"}] / 2|[{"id":3,"a_id":2,"label":null}] / 3|NULL"#)),
            (r#"SELECT a.id, json_agg(b ORDER BY b.id) FROM a LEFT JOIN b ON b.a_id = a.id GROUP BY a.id ORDER BY a.id"#, Ok(r#"1|[{"id":1,"a_id":1,"label":"one"}, 
 {"id":2,"a_id":1,"label":"two"}] / 2|[{"id":3,"a_id":2,"label":null}] / 3|[null]"#)),
            (r#"WITH x AS (SELECT id, label FROM b) SELECT jsonb_agg(x ORDER BY id) FROM x"#, Ok(r#"[{"id": 1, "label": "one"}, {"id": 2, "label": "two"}, {"id": 3, "label": null}]"#)),
            (r#"SELECT json_build_object('id', a.id, 'bs', (SELECT json_agg(b ORDER BY b.id) FROM b WHERE b.a_id = a.id)) FROM a ORDER BY a.id"#, Ok(r#"{"id" : 1, "bs" : [{"id":1,"a_id":1,"label":"one"}, 
 {"id":2,"a_id":1,"label":"two"}]} / {"id" : 2, "bs" : [{"id":3,"a_id":2,"label":null}]} / {"id" : 3, "bs" : null}"#)),
            (r#"SELECT json_build_object('b', b) FROM b WHERE id = 1"#, Ok(r#"{"b" : {"id":1,"a_id":1,"label":"one"}}"#)),
            (r#"SELECT row_to_json((SELECT d FROM (SELECT b.id, b.label AS name) d)) FROM b ORDER BY id"#, Ok(r#"{"id":1,"name":"one"} / {"id":2,"name":"two"} / {"id":3,"name":null}"#)),
            (r#"SELECT array_to_json(array_agg(b ORDER BY id)) FROM b"#, Ok(r#"[{"id":1,"a_id":1,"label":"one"},{"id":2,"a_id":1,"label":"two"},{"id":3,"a_id":2,"label":null}]"#)),
            (r#"SELECT row_to_json(b)->>'label' FROM b WHERE to_jsonb(b)->>'label' = 'two'"#, Ok(r#"two"#)),
            (r#"SELECT row_to_json(ROW(1, 'a')), to_json((1, NULL, 1.50))"#, Ok(r#"{"f1":1,"f2":"a"}|{"f1":1,"f2":null,"f3":1.50}"#)),
            (r#"SELECT row_to_json(v) FROM (VALUES (1, 'a'), (2, 'b')) v(k, t) ORDER BY k"#, Ok(r#"{"k":1,"t":"a"} / {"k":2,"t":"b"}"#)),
            (r#"SELECT row_to_json(q) FROM b q WHERE q.id = 1"#, Ok(r#"{"id":1,"a_id":1,"label":"one"}"#)),
            (r#"SELECT row_to_json(x), row_to_json(y) FROM b x JOIN b y ON x.id = y.id WHERE x.id = 2"#, Ok(r#"{"id":2,"a_id":1,"label":"two"}|{"id":2,"a_id":1,"label":"two"}"#)),
            (r#"SELECT json_agg(CASE WHEN id <> 2 THEN ia END ORDER BY id) FROM a"#, Ok("[[1,null], null, \n []]")),
            (r#"SELECT json_agg(b ORDER BY a.id, b.id) FROM a LEFT JOIN b ON b.a_id = a.id AND b.id <> 2"#, Ok("[{\"id\":1,\"a_id\":1,\"label\":\"one\"}, \n {\"id\":3,\"a_id\":2,\"label\":null}, null]")),
            (r#"SELECT row_to_json(x) FROM (SELECT 1 AS a, 2) x"#, Ok(r#"{"a":1,"?column?":2}"#)),
            (r#"SELECT to_json(ch), json_build_array(ch) FROM a WHERE id = 1"#, Ok(r#""ab  "|["ab  "]"#)),
            (r#"SELECT json_agg(ch) FROM a WHERE id = 1"#, Ok(r#"["ab  "]"#)),
        ];
        all(&db, &mut s, using, &cases).await;
        let writes = [
            (r#"UPDATE b SET label = to_jsonb(b)->>'id' WHERE id = 3 RETURNING row_to_json(b)"#, Ok(r#"{"id":3,"a_id":2,"label":"3"}"#)),
            (r#"INSERT INTO b VALUES (4, 3, 'four') RETURNING to_jsonb(b)"#, Ok(r#"{"id": 4, "a_id": 3, "label": "four"}"#)),
            (r#"DELETE FROM b WHERE id = 4 RETURNING row_to_json(b)"#, Ok(r#"{"id":4,"a_id":3,"label":"four"}"#)),
        ];
        all(&db, &mut s, using, &writes).await;
    }
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_only_tables_row() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, " USING column_only").await;
    let cases = [
        (r#"SELECT row_to_json(b) FROM b ORDER BY id"#, Ok(r#"{"id":1,"a_id":1,"label":"one"} / {"id":2,"a_id":1,"label":"two"} / {"id":3,"a_id":2,"label":null}"#)),
        (r#"SELECT row_to_json(a)->'j', to_jsonb(a)->'jb' FROM a WHERE id = 1"#, Ok(r#"{"k": 1}|{"k": 1}"#)),
        (r#"SELECT a.id, (SELECT jsonb_agg(b ORDER BY b.id) FROM b WHERE b.a_id = a.id) FROM a ORDER BY a.id"#, Ok(r#"1|[{"id": 1, "a_id": 1, "label": "one"}, {"id": 2, "a_id": 1, "label": "two"}] / 2|[{"id": 3, "a_id": 2, "label": null}] / 3|NULL"#)),
    ];
    all(&db, &mut s, " USING column_only", &cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_views_partitions_and_temporary_tables() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    for sql in [
        "CREATE VIEW vb AS SELECT id, label FROM b",
        "CREATE VIEW vj AS SELECT id, row_to_json(b) AS j FROM b",
        "CREATE TABLE p (id int, k int) PARTITION BY RANGE (id)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
        "INSERT INTO p VALUES (1, 5), (11, 6)",
        // Another table of the name, with other columns.
        "CREATE TEMP TABLE sm (x int, y text)",
        "INSERT INTO sm VALUES (4, 'temp')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let cases = [
        (r#"SELECT row_to_json(vb) FROM vb WHERE id = 1"#, Ok(r#"{"id":1,"label":"one"}"#)),
        (r#"SELECT jsonb_agg(v ORDER BY v.id) FROM vb v WHERE v.id < 3"#, Ok(r#"[{"id": 1, "label": "one"}, {"id": 2, "label": "two"}]"#)),
        (r#"SELECT j FROM vj WHERE id = 3"#, Ok(r#"{"id":3,"a_id":2,"label":null}"#)),
        (r#"SELECT row_to_json(p) FROM p ORDER BY id"#, Ok(r#"{"id":1,"k":5} / {"id":11,"k":6}"#)),
        (r#"SELECT jsonb_agg(p ORDER BY id) FROM p"#, Ok(r#"[{"k": 5, "id": 1}, {"k": 6, "id": 11}]"#)),
        (r#"SELECT row_to_json(sm) FROM sm"#, Ok(r#"{"x":4,"y":"temp"}"#)),
    ];
    all(&db, &mut s, "", &cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_row_needs_every_column() {
    use super::roles_tests::{act_as, refused, roles};
    let db = db().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["cu"]).await;
    ok(&db, &mut s, "CREATE TABLE ct (id int, pub_col text, secret text)").await;
    ok(&db, &mut s, "INSERT INTO ct VALUES (1, 'p', 's')").await;
    ok(&db, &mut s, "GRANT SELECT (id, pub_col) ON ct TO cu").await;
    act_as(&mut s, Some("cu"));
    refused(&db, &mut s, "SELECT row_to_json(ct) FROM ct").await;
    refused(&db, &mut s, "SELECT json_agg(x) FROM (SELECT * FROM ct) x").await;
    let own = answer(&db, &mut s, "SELECT row_to_json(x) FROM (SELECT id, pub_col FROM ct) x").await;
    assert_eq!(own.as_deref(), Ok(r#"{"id":1,"pub_col":"p"}"#));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_row_over_the_native_protocol() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    let rows = native_rows(&db, "SELECT row_to_json(b) FROM b WHERE id = 1").await;
    assert_eq!(rows, [[Some(r#"{"id":1,"a_id":1,"label":"one"}"#.to_string())]]);
}

/// What the columns of `sql` are described as.
pub(super) async fn described(db: &Arc<Database>, sql: &str) -> Vec<(String, DbType)> {
    describe_query(db, sql).await.unwrap().unwrap_or_else(|| panic!("{sql}: described as nothing")).0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_is_described_as_json() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    for (sql, name, ty) in [
        ("SELECT row_to_json(b) FROM b", "row_to_json", DbType::JSONTEXT),
        ("SELECT to_jsonb(b) FROM b", "to_jsonb", DbType::JSONB),
        ("SELECT json_agg(b) FROM b", "json_agg", DbType::JSONTEXT),
        ("SELECT coalesce(json_agg(x), '[]') FROM (SELECT * FROM b) x", "coalesce", DbType::JSONTEXT),
        ("SELECT l.bs FROM a LEFT JOIN LATERAL (SELECT json_agg(b) AS bs FROM b WHERE b.a_id = a.id) l ON true", "bs", DbType::JSONTEXT),
        ("SELECT coalesce(j, '{}') FROM a", "coalesce", DbType::JSONTEXT),
        ("SELECT coalesce(name, '{}') FROM a", "coalesce", DbType::STRING),
    ] {
        assert_eq!(described(&db, sql).await, [(name.to_string(), ty)], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unnamed_columns_have_postgresqls_names() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s, "").await;
    for (item, name) in [
        ("NOT bo", "?column?"),
        ("not(bo)", "?column?"),
        ("true", "?column?"),
        ("EXISTS (SELECT 1 FROM b)", "exists"),
        ("EXISTS (SELECT 1 FROM b)::int", "exists"),
        ("B'1010'::int", "int4"),
        ("ts AT TIME ZONE 'UTC'", "timezone"),
        ("(ts AT TIME ZONE 'UTC')::date", "timezone"),
        ("ARRAY[1, 2]", "array"),
        ("ARRAY(SELECT id FROM b)", "array"),
        ("ia[1]", "ia"),
        ("ia[1:2]", "ia"),
        ("trim(name)", "btrim"),
        ("trim(leading 'x' from name)", "ltrim"),
        ("name::varchar(3)", "name"),
        ("(id + 1)::text", "text"),
        ("id + 1", "?column?"),
        ("CASE WHEN bo THEN 1 END", "case"),
        ("CASE WHEN bo THEN 1 ELSE id END", "id"),
        ("coalesce(name, 'x')", "coalesce"),
        ("greatest(id, 2)", "greatest"),
        ("(SELECT count(*) FROM b)", "count"),
        ("(SELECT count(*) FROM b)::int", "count"),
        ("(SELECT max(label) FROM b)", "max"),
    ] {
        let sql = format!("SELECT {item} FROM a");
        assert_eq!(described(&db, &sql).await[0].0, name, "{sql}");
    }
    // Names a relation would hold twice, a comma after an item called
    // `exists`, and the outer query reading such a name.
    let cases = [
        ("SELECT * FROM (SELECT ia[1], ia FROM a WHERE id = 1) x", Ok("1|{1,NULL}")),
        ("WITH c AS (SELECT ia[1], ia[2] FROM a WHERE id = 1) SELECT * FROM c", Ok("1|NULL")),
        ("SELECT * FROM (SELECT a.*, ia[1] FROM a WHERE id = 3) x WHERE x.id = 1", Ok("")),
        ("SELECT * FROM (SELECT id, (SELECT max(id) FROM b), (SELECT max(a_id) FROM b) FROM a) x WHERE x.id = 1", Ok("1|3|2")),
        ("SELECT x.max FROM (SELECT id, (SELECT max(id) FROM b) FROM a) x WHERE x.id = 1", Ok("3")),
        (
            "SELECT EXISTS (SELECT 1 FROM b WHERE a_id = a.id), (SELECT count(*) FROM b WHERE a_id = a.id) FROM a ORDER BY a.id",
            Ok("t|2 / t|1 / f|0"),
        ),
        ("SELECT id AS \"exists\", (SELECT count(*) FROM b) FROM a ORDER BY id", Ok("1|3 / 2|3 / 3|3")),
    ];
    all(&db, &mut s, "", &cases).await;
    // A derived table's column has the name too.
    let sql = "SELECT x.\"exists\", x.timezone IS NULL FROM (SELECT EXISTS (SELECT 1 FROM b), ts AT TIME ZONE 'UTC' FROM a WHERE id = 1) x";
    assert_eq!(answer(&db, &mut s, sql).await.as_deref(), Ok("t|f"));
}

//! Constants beside a column in `WHERE`, driven as a client drives it. Every
//! expected answer is PostgreSQL 18's.

use super::feature_round_tests::{column, db, ok, q};
use super::owner_tests::session;

/// Each condition of `cases` over `table`, with the ids it finds in order.
async fn finds(table: &str, setup: &[&str], cases: &[(&str, &str)]) {
    let db = db().await;
    let mut s = session(&db);
    for sql in setup {
        ok(&db, &mut s, sql).await;
    }
    let mut wrong = Vec::new();
    for (condition, want) in cases {
        let sql = format!("SELECT id FROM {table} WHERE {condition} ORDER BY id");
        let got = match q(&db, &mut s, &sql).await {
            Ok(rows) => column(&rows).join(" "),
            Err(e) => e.replace('\0', " "),
        };
        if got != *want {
            wrong.push(format!("{condition}: {got}, not {want}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

const BIG: &[&str] = &[
    "CREATE TABLE big(id int PRIMARY KEY, l bigint, i int, s smallint, x float8, m numeric(20,2))",
    "INSERT INTO big VALUES (1,9007199254740992,4,1,1.5,1.5),(2,9007199254740993,5,2,5,2),(3,9223372036854775807,2147483647,32767,-1,3),(4,-9223372036854775808,-2147483648,-32768,'NaN',4),(5,NULL,NULL,NULL,NULL,NULL),(6,4503599627370497,0,0,0,0),(7,5,-5,-5,-5,-5)",
    "CREATE INDEX big_l ON big(l)",
];

const N: &[&str] = &[
    "CREATE TABLE n(id int, i int, l bigint, s smallint, t text)",
    "INSERT INTO n VALUES (1,16,16,16,'16'),(2,1000,1000,1000,'1000'),(3,1,1,1,'0x10'),(4,NULL,NULL,NULL,NULL),(5,5,5,5,'5')",
];

const A: &[&str] = &[
    "CREATE TABLE a(id int,j jsonb,js json)",
    "INSERT INTO a VALUES (1,'{\"a\":1}','{\"a\":1}'),(2,'{\"b\":1}','{\"b\":1}'),(3,'{\"a\":{\"b\":2}}','{\"a\":{\"b\":2}}'),(4,NULL,NULL),(5,'{\"a\":null}','{\"a\":null}')",
];

const IV: &[&str] = &[
    "CREATE TABLE iv(id int,k int,t text,iv interval,ts timestamp,tz timestamptz,d date,tm time,ia int[],ta text[],f float8,f4 real,bo bool,n numeric(12,3),c char(6),v varchar(6))",
    "INSERT INTO iv VALUES (1,1,'p','10 days','2024-03-01 10:00','2024-03-01 10:00+00','2024-03-01','10:00','{3}','{a}','Infinity','Infinity',true,10,'a','x'),(2,2,'q','2 days','2024-01-15 01:00','2024-01-15 01:00+00','2024-01-15','09:30','{1,2}','{b,c}',1,1,false,2.5,'b','xy'),(3,3,'r','1 mon','2024-12-01','2024-12-01+00','2024-12-01','23:00',NULL,'{x}','NaN',2.5,NULL,-1,'xyz','abc'),(4,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'{}',NULL,NULL,NULL,NULL,NULL,NULL,NULL),(5,-2,'a','-1 days','2024-02-01 00:00','2024-02-01+00','2024-02-01','00:00','{NULL}','{NULL}','-Infinity','-Infinity',false,0,'','')",
];

/// A decimal beside a smallint, integer or bigint column was read as the
/// nearest double: `l = 9007199254740992.5` found 9007199254740992.
#[tokio::test]
async fn an_integer_column_meets_a_decimal_exactly() {
    let cases = [
        ("l = 9007199254740992.5", ""),
        ("l < 9007199254740992.5", "1 4 6 7"),
        ("l <= 9007199254740992.5", "1 4 6 7"),
        ("l > 9007199254740992.5", "2 3"),
        ("l >= 9007199254740992.5", "2 3"),
        ("l <> 9007199254740992.5", "1 2 3 4 6 7"),
        ("l = 9007199254740993.0", "2"),
        ("9007199254740993.0 = l", "2"),
        ("9007199254740992.5 < l", "2 3"),
        ("l IN (9007199254740993.0, 5.0)", "2 7"),
        ("l IN (9007199254740992.5, 9007199254740993)", "2"),
        ("l IN (9007199254740992.5)", ""),
        ("l NOT IN (9007199254740992.5, 5)", "1 2 3 4 6"),
        ("l NOT IN (9007199254740992.5)", "1 2 3 4 6 7"),
        ("l NOT IN (9007199254740992.5, NULL)", ""),
        ("l BETWEEN 9007199254740992.5 AND 9007199254740993.5", "2"),
        ("l NOT BETWEEN 9007199254740992.5 AND 9007199254740993.5", "1 3 4 6 7"),
        ("l BETWEEN 5.0 AND 9007199254740993.0", "1 2 6 7"),
        ("l IS DISTINCT FROM 9007199254740992.5", "1 2 3 4 5 6 7"),
        ("l IS NOT DISTINCT FROM 9007199254740993.0", "2"),
        ("l IS NOT DISTINCT FROM 9007199254740992.5", ""),
        ("l > 9223372036854775806.5", "3"),
        ("l < 9223372036854775807.5", "1 2 3 4 6 7"),
        ("l > 1e30", ""),
        ("l < 1e30", "1 2 3 4 6 7"),
        ("l > -1e30", "1 2 3 4 6 7"),
        ("l >= -9223372036854775808.5", "1 2 3 4 6 7"),
        ("l = 9.007199254740993e15", "2"),
        ("NOT l = 9007199254740992.5", "1 2 3 4 6 7"),
        ("NOT (l < 9007199254740992.5 AND i = 4)", "2 3 4 6 7"),
        ("i <= 4.99999999999999999", "1 4 6 7"),
        ("5.00000000000000001 = i", ""),
        ("i > -5.5", "1 2 3 6 7"),
        ("i = -5.0", "7"),
        ("s = 40000.0 OR s < 32767.5", "1 2 3 4 6 7"),
        ("s >= 32766.5", "3"),
        ("l > .5", "1 2 3 6 7"),
        ("id = 1.99999999999999999999", ""),
        ("(l, id) = (9007199254740993.0, 2)", "2"),
        ("(l, id) > (9007199254740992.5, 0)", "2 3"),
        ("l + 0 = 9007199254740992.5", ""),
        ("l + 0 = 9007199254740993.0", "2"),
        ("l + 0.5 = 9007199254740992.5", "1"),
        ("CASE WHEN id < 5 THEN l END = 9007199254740992.5", ""),
    ];
    finds("big", BIG, &cases).await;
}

/// A term over two tables is read after the join, not by a scan.
#[tokio::test]
async fn a_joined_integer_column_meets_a_decimal_exactly() {
    let cases = [
        ("id IN (SELECT a.id FROM big a JOIN big b ON a.id = b.id WHERE a.l = 9007199254740992.5 OR b.i = -5)", "7"),
        ("id IN (SELECT a.id FROM big a JOIN big b ON a.id = b.id WHERE a.l < 9007199254740992.5 OR b.i = 77)", "1 4 6 7"),
        ("id IN (SELECT a.id FROM big a JOIN big b ON a.id = b.id AND a.l < 9007199254740992.5)", "1 4 6 7"),
        ("i / 2 < 1e5 AND i / 2 > 1e-5", "1 2"),
        ("l * 1 < 1e16 AND l * 1 > 1e15", "1 2 6"),
    ];
    finds("big", BIG, &cases).await;
}

/// `0x10` and `1_000`, as PostgreSQL 16 reads them.
#[tokio::test]
async fn an_integer_in_another_base_is_read() {
    let cases = [
        ("i = '0x10'::int", "1"),
        ("i IN ('1_000'::int, 1)", "2 3"),
        ("i = '0x10'", "1"),
        ("i IN ('0x10', '1_000')", "1 2"),
        ("i = 0x10", "1"),
        ("i = 1_000", "2"),
        ("0x10 = i", "1"),
        ("i > 0x10", "2"),
        ("i IN (0x10, 1_000)", "1 2"),
        ("i BETWEEN '0x1' AND 0x10", "1 3 5"),
        ("s = '0x10' OR l = '-0x5'", "1"),
        ("i + 0 = '5'::int", "5"),
        ("l = '0b101'", "5"),
        ("t = '0x10'", "3"),
    ];
    finds("n", N, &cases).await;
}

/// The `-` of `->` was taken for a subtraction.
#[tokio::test]
async fn a_document_s_part_is_tested_for_null() {
    let cases = [
        ("(j -> 'a') IS NOT NULL", "1 3 5"),
        ("(j -> 'a') IS NULL", "2 4"),
        ("j -> 'a' -> 'b' IS NOT NULL", "3"),
        ("(j - 'a') IS NOT NULL", "1 2 3 5"),
        ("j -> 0 IS NULL", "1 2 3 4 5"),
    ];
    finds("a", A, &cases).await;
}

/// A key named as a `date` or `numeric` column of the table is no column: the
/// path was lifted out of the scan and refused for its type. `#>>` beside
/// such a column is read as `->>` is: `d < (doc #>> '{d}')::date` found the
/// wrong row.
#[tokio::test]
async fn a_document_s_key_may_have_a_column_s_name() {
    let setup = [
        "CREATE TABLE k(id int PRIMARY KEY, doc jsonb, price numeric, d date)",
        "INSERT INTO k VALUES (1,'{\"price\":5,\"d\":\"2024-01-01\"}',5,'2024-01-01'),(2,'{\"price\":6.125,\"d\":\"2024-02-01\"}',6,'2024-01-01'),(3,NULL,NULL,NULL),(4,'{\"price\":null}',1,'2024-01-01')",
    ];
    let cases = [
        ("doc->'price' = '5'", "1"),
        ("doc->'price' <> '5'", "2 4"),
        ("(doc->'price') = '5'", "1"),
        ("'5' = doc->'price'", "1"),
        ("doc #> '{price}' = '5'", "1"),
        ("doc->'price' IS NULL", "3"),
        ("doc->'price' IS NOT NULL", "1 2 4"),
        ("doc #> '{price}' IS NULL", "3"),
        ("doc->'d' = '\"2024-01-01\"'", "1"),
        ("doc->'d' IN ('\"2024-01-01\"', '1')", "1"),
        ("doc->'d' NOT IN ('1')", "1 2"),
        ("doc->'price' @> '5'", "1"),
        ("NOT (doc->'price' = '5' AND price = 5)", "2 4"),
        ("(doc->'price' = '5') IS NOT TRUE", "2 3 4"),
        ("doc->>'price' = '5'", "1"),
        ("(doc->>'d')::date = d", "1"),
        ("d < (doc->>'d')::date", "2"),
        ("(doc #>> '{d}')::date = d", "1"),
        ("d < (doc #>> '{d}')::date", "2"),
        ("(doc #>> '{d}')::date > d", "2"),
        ("d - 1 < (doc #>> '{d}')::date", "1 2"),
        ("(doc #>> '{price}')::numeric > price", "2"),
        ("(doc->>'d')::date - 1 < date '2024-01-31'", "1"),
    ];
    finds("k", &setup, &cases).await;
}

/// A date read from a document was compared with a `date` column in another
/// form: `d < (doc->>'k')::date` found row 1, and `=` was refused.
#[tokio::test]
async fn a_document_s_date_meets_a_date_column() {
    let setup = [
        "CREATE TABLE z(id int PRIMARY KEY, doc jsonb, d date, ts timestamp)",
        "INSERT INTO z VALUES (1,'{\"k\":\"2024-01-01\"}','2024-01-01','2024-01-01'),(2,'{\"k\":\"2024-02-01\"}','2024-01-01','2024-01-01'),(3,NULL,NULL,NULL)",
    ];
    let cases = [
        ("(doc->>'k')::date = d", "1"),
        ("d < (doc->>'k')::date", "2"),
        ("(doc->>'k')::date > d", "2"),
        ("(doc #>> '{k}')::date = d", "1"),
        ("d < (doc #>> '{k}')::date", "2"),
        ("d - 1 < (doc->>'k')::date", "1 2"),
        ("(doc->>'k')::date - 1 < d", "1"),
        ("(doc->>'k')::date = ts", "1"),
        ("(doc->>'k')::date = '2024-01-01'", "1"),
    ];
    finds("z", &setup, &cases).await;
}

/// `f * 2 = 'Infinity'::float8` found nothing.
#[tokio::test]
async fn infinity_beside_a_computed_number() {
    let cases = [
        ("f * 2 = 'Infinity'::float8", "1"),
        ("f * 2 = 'NaN'::float8", "3"),
        ("f * 2 > '-Infinity'::float8", "1 2 3"),
        ("'Infinity'::float8 = f * 2", "1"),
        ("f + 1 <> 'Infinity'::float8", "2 3 5"),
        ("f IN ('Infinity'::float8, 2)", "1"),
        ("f BETWEEN 1 AND 'Infinity'::float8", "1 2"),
        ("abs(f) = 'Infinity'::float8", "1 5"),
        ("k * 2 < 'Infinity'::float8", "1 2 3 5"),
        ("f4 = 'Infinity'::float8", "1"),
        ("f4 < 'Infinity'::float8", "2 3 5"),
        ("f4 IN ('Infinity'::float8, 1)", "1 2"),
        ("f4 BETWEEN 1 AND 'Infinity'::float8", "1 2 3"),
        ("f4 >= '-Infinity'::float8", "1 2 3 5"),
        ("n BETWEEN 0 AND 'Infinity'::float8", "1 2 5"),
        ("k BETWEEN 1 AND 'Infinity'::float8", "1 2 3"),
        ("CASE WHEN k > 0 THEN f END = 'Infinity'::float8", "1"),
    ];
    finds("iv", IV, &cases).await;
}

/// The result of a `-` was compared with the constant as text.
#[tokio::test]
async fn a_quoted_constant_beside_a_subtraction() {
    let cases = [
        ("ts - iv > '2024-02-01'", "1 3 5"),
        ("'2024-02-01' < tz - iv", "1 3 5"),
        ("iv - iv < '1 day'", "1 2 3 5"),
        ("tm - iv > '09:00'", "1 2 3"),
        ("ts - iv BETWEEN '2024-02-01' AND '2024-03-05'", "1 5"),
        ("k - 1 > '0'", "2 3"),
        ("ts - interval '1 day' > '2024-02-01'", "1 3"),
        ("k = '5' - 3", "2"),
        ("make_interval(days => k) > '1 day'", "2 3"),
        ("k + 1 BETWEEN '0' AND '3'", "1 2"),
        ("k * 1 IN ('1', 2)", "1 2"),
        ("2 * k IN (2, 4)", "1 2"),
        ("k * 1 NOT IN ('1', NULL)", ""),
    ];
    finds("iv", IV, &cases).await;
}

/// `'xyz'::varchar(1)` was compared whole.
#[tokio::test]
async fn a_cast_to_a_length_or_a_precision_takes_effect() {
    let cases = [
        ("c = 'a'::char(6)", "1"),
        ("v = 'x'::varchar(6)", "1"),
        ("t = 'p'::varchar(6)", "1"),
        ("n = '10'::numeric(12,3)", "1"),
        ("v = 'xyz'::varchar(1)", "1"),
        ("v = 'xyz'::character varying(1)", "1"),
        ("v = 'xyz'::char", "1"),
        ("v IN ('xyz'::varchar(1), 'abc')", "1 3"),
        ("c IN ('a'::char(6), 'b'::char(6))", "1 2"),
        ("c <> 'a'::char(6)", "2 3 5"),
        ("v LIKE 'xyz'::varchar(1)", "1"),
        ("v BETWEEN 'a'::varchar(2) AND 'x'::varchar(2)", "1 3"),
        ("n > '2.4999'::numeric(3,1)", "1"),
        ("k = '1.6'::numeric(3,0)", "2"),
        ("ts = '2024-12-01 00:00:00.4'::timestamp(0)", "3"),
        ("ts = '2024-12-01 00:00:00.4'::timestamp(0) without time zone", "3"),
        ("v = 'x '::varchar(6)", ""),
        ("c = 'a '::varchar(6)", "1"),
        ("n IN ('10'::numeric(12,3), 2.5)", "1 2"),
        ("v NOT IN ('x'::varchar(3), 'xy'::varchar(1))", "2 3 5"),
        ("t IN (5::text, 'p')", "1"),
        ("t IN ('p'::varchar(3), 77::varchar(1))", "1"),
        ("t NOT IN (5::text, 'p'::text)", "2 3 5"),
    ];
    finds("iv", IV, &cases).await;
}

/// `k IN ((-2), '1')` was refused for a subquery.
#[tokio::test]
async fn a_bracketed_constant_in_a_list() {
    let cases = [
        ("k IN ((-2), '1')", "1 5"),
        ("t IN (('p'), 'q')", "1 2"),
        ("t IN ((('p')), ('q'))", "1 2"),
        ("t IN (('(p'), 'q')", "2"),
        ("n IN ((-1), (2.5))", "2 3"),
        ("t IN ((t), ('p'))", "1 2 3 5"),
        ("t NOT IN (('p'), 'q')", "3 5"),
        ("d IN (('2024-03-01'), '2024-1-15')", "1 2"),
    ];
    finds("iv", IV, &cases).await;
}

/// Arrays compared, tested and searched where a row computes them.
#[tokio::test]
async fn arrays_and_documents_as_operands() {
    let cases = [
        ("ta IS DISTINCT FROM ARRAY['a']", "2 3 4 5"),
        ("ta IS NOT DISTINCT FROM ARRAY['a']", "1"),
        ("ta[1] ~ 'a'", "1"),
        ("ta[1] !~ 'a'", "2 3"),
        ("array_append(ia, 1) IS NOT NULL", "1 2 3 4 5"),
        ("coalesce(ia, ia) IS NULL", "3"),
        ("ia[1:1] IS NOT NULL", "1 2 4 5"),
        ("to_jsonb(k) IS NULL", "4"),
        ("(ta <> ARRAY['x']) IS NOT TRUE", "3 4"),
        ("(ta <> ARRAY['x']) IS TRUE", "1 2 5"),
        ("(ia || 1) @> ARRAY[3]", "1"),
        ("array_append(ia, 1) && ARRAY[3]", "1"),
        ("ARRAY[k] <@ ia", "2"),
    ];
    finds("iv", IV, &cases).await;
}

/// An outer row's value stands in a correlated subquery as `CAST('…' AS
/// type)`; beside a quoted constant both were read as text.
#[tokio::test]
async fn a_constant_cast_keeps_its_type() {
    let cases = [
        ("EXISTS (SELECT 1 FROM iv x WHERE x.id = 1 AND iv.tm > '9:00')", "1 2 3"),
        ("EXISTS (SELECT 1 FROM iv x WHERE x.id = 1 AND iv.d > '2024-1-20')", "1 3 5"),
        ("EXISTS (SELECT 1 FROM iv x WHERE x.id = 1 AND iv.ts > '2024-1-20')", "1 3 5"),
        ("EXISTS (SELECT 1 FROM iv x WHERE x.id = 1 AND iv.iv > '3 days')", "1 3"),
        ("EXISTS (SELECT 1 FROM iv x WHERE x.id = 1 AND iv.ia @> ARRAY[3])", "1"),
        ("EXISTS (SELECT 1 FROM iv x WHERE x.id = 1 AND iv.f > '3')", "1 3"),
        ("CAST('10 days' AS interval) > '3 days'", "1 2 3 4 5"),
        ("CAST('10 days' AS interval) > '3 days' AND id = 1", "1"),
        ("NOT CAST('10:00' AS time) > '9:00'", ""),
    ];
    finds("iv", IV, &cases).await;
}

/// A write asks the same comparison.
#[tokio::test]
async fn a_write_meets_a_decimal_exactly() {
    let db = db().await;
    let mut s = session(&db);
    for sql in BIG {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "UPDATE big SET s = 9 WHERE l = 9007199254740992.5").await;
    ok(&db, &mut s, "DELETE FROM big WHERE l = 9007199254740993.0").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT count(*) FROM big WHERE s = 9").await), ["0"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM big ORDER BY id").await), ["1", "3", "4", "5", "6", "7"]);
}

/// What PostgreSQL refuses stays refused.
#[tokio::test]
async fn a_malformed_constant_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    for sql in N.iter().chain(IV) {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "SELECT id FROM n WHERE i = '0x'",
        "SELECT id FROM n WHERE i = '1__0'",
        "SELECT id FROM iv WHERE n = '99999'::numeric(3,1)",
    ] {
        assert!(q(&db, &mut s, sql).await.is_err(), "{sql}");
    }
}

/// `id=ANY(…)` with no space before the quantifier was a function that does
/// not exist.
#[tokio::test]
async fn a_quantifier_directly_after_its_operator() {
    let cases = [
        ("id=any(array[1,2])", "1 2"),
        ("id=ANY('{1,2}'::int[])", "1 2"),
        ("t<>all(array['p','q'])", "3 5"),
        ("2=any(ia)", "2"),
        ("id>any(array[2]) AND id<=all(array[5,4])", "3 4"),
        ("id=any(SELECT k FROM iv WHERE k<3)", "1 2"),
        ("t like any(array['p%','r'])", "1 3"),
        ("(id=any(array[1]))=true", "1"),
    ];
    finds("iv", IV, &cases).await;
}

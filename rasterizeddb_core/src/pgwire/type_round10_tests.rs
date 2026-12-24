//! `character(n)` where a value is made of it, the catalogue's reference
//! types, and forms of a statement PostgreSQL answers that were refused.
//! Every answer is PostgreSQL 18's, written as in `type_round_tests`.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::session;
use super::type_round_tests::{answers, answers_in, said};
use super::untyped_param_tests::bound;

/// A `character(n)` with no length of its own is given whole to what makes a
/// document, a row or an array of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_keeps_its_blanks_in_what_is_made_of_it() {
    answers(&[
        "CREATE TABLE ch (id int, c char(4), d char(6), v text){u}",
        "INSERT INTO ch VALUES (1, 'ab', 'x', 'q'), (2, NULL, 'yy', 'r'), (3, 'abcd', 'z', 's')",
        "CREATE TABLE cj (id int, c char(4), w char(3)){u}",
        "INSERT INTO cj VALUES (1, 'ab', 'k'), (3, 'abcd', 'm')",
    ], &[
        ("SELECT to_json(coalesce(c, 'zz')), to_json(c), octet_length(coalesce(c, 'zz')) FROM ch ORDER BY id", "\"ab  \"|\"ab  \"|4 / \"zz\"|NULL|2 / \"abcd\"|\"abcd\"|4"),
        ("SELECT json_agg(coalesce(c, d) ORDER BY id), jsonb_agg(c ORDER BY id) FROM ch", "[\"ab  \", \"yy    \", \"abcd\"]|[\"ab  \", null, \"abcd\"]"),
        ("SELECT id, json_agg(coalesce(c, d)), to_json(max(coalesce(c, d))) FROM ch GROUP BY id ORDER BY id", "1|[\"ab  \"]|\"ab  \" / 2|[\"yy    \"]|\"yy    \" / 3|[\"abcd\"]|\"abcd\""),
        ("SELECT concat(c, '|', coalesce(d, 'q'), '|'), concat_ws('-', c, d, v), format('%s|%s', c, id) FROM ch ORDER BY id", "ab  |x     ||ab  -x     -q|ab  |1 / |yy    ||yy    -r||2 / abcd|z     ||abcd-z     -s|abcd|3"),
        ("SELECT lower(concat(c, 'X')), c || '|', upper(c) || '|' FROM ch ORDER BY id", "ab  x|ab||AB| / x|NULL|NULL / abcdx|abcd||ABCD|"),
        ("SELECT to_jsonb(x), jsonb_build_object('x', x, 'n', ARRAY[x]), json_build_array(x, 1) FROM (SELECT coalesce(c, 'zz') AS x, id FROM ch) s ORDER BY id", "\"ab  \"|{\"n\": [\"ab  \"], \"x\": \"ab  \"}|[\"ab  \", 1] / \"zz\"|{\"n\": [\"zz\"], \"x\": \"zz\"}|[\"zz\", 1] / \"abcd\"|{\"n\": [\"abcd\"], \"x\": \"abcd\"}|[\"abcd\", 1]"),
        ("SELECT row(x), row_to_json(row(x)), row_to_json(s) FROM (SELECT coalesce(c, 'zz') AS x, id FROM ch) s ORDER BY id", "(\"ab  \")|{\"f1\":\"ab  \"}|{\"x\":\"ab  \",\"id\":1} / (zz)|{\"f1\":\"zz\"}|{\"x\":\"zz\",\"id\":2} / (abcd)|{\"f1\":\"abcd\"}|{\"x\":\"abcd\",\"id\":3}"),
        ("SELECT to_json(array_agg(c ORDER BY id)) FROM ch", "[\"ab  \",null,\"abcd\"]"),
        ("SELECT (SELECT c FROM ch GROUP BY c ORDER BY c LIMIT 1)", "ab  "),
        ("SELECT * FROM (SELECT id, coalesce(c, 'zz') AS x FROM ch) s NATURAL JOIN cj ORDER BY id", "1|ab  |ab  |k   / 3|abcd|abcd|m  "),
        ("SELECT * FROM cj LEFT JOIN (SELECT id, coalesce(c, 'zz') AS x FROM ch) s USING (id) ORDER BY id", "1|ab  |k  |ab   / 3|abcd|m  |abcd"),
    ])
    .await;
}

/// So is one that comes through a set operation, whatever its branches are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_keeps_its_blanks_through_a_set_operation() {
    answers(&[
        "CREATE TABLE ch (id int, c char(4), d char(6), v text){u}",
        "INSERT INTO ch VALUES (1, 'ab', 'x', 'q'), (2, NULL, 'yy', 'r'), (3, 'abcd', 'z', 's')",
        "CREATE TABLE cj (id int, c char(4), w char(3)){u}",
        "INSERT INTO cj VALUES (1, 'ab', 'k'), (3, 'abcd', 'm')",
    ], &[
        ("SELECT x, octet_length(x) FROM (SELECT c AS x FROM ch EXCEPT SELECT 'q') s ORDER BY 1", "ab  |4 / abcd|4 / NULL|NULL"),
        ("SELECT to_json(x) FROM (SELECT c AS x FROM ch EXCEPT SELECT d FROM ch) s WHERE x = 'ab'", "\"ab  \""),
        ("SELECT concat(x, '|') FROM (SELECT c AS x FROM ch INTERSECT SELECT c FROM cj) s ORDER BY 1", "ab  | / abcd|"),
        ("SELECT x, octet_length(x) FROM (SELECT c AS x FROM ch UNION SELECT d FROM ch UNION ALL SELECT 'q') s ORDER BY 1, 2", "ab  |4 / abcd|4 / q|1 / x     |6 / yy    |6 / z     |6 / NULL|NULL"),
        ("SELECT x, octet_length(x) FROM (SELECT c AS x FROM ch UNION ALL SELECT d FROM ch UNION SELECT 'q') s ORDER BY 1, 2", "ab  |4 / abcd|4 / q|1 / x     |6 / yy    |6 / z     |6 / NULL|NULL"),
        ("SELECT count(*), count(DISTINCT x) FROM (SELECT c AS x FROM ch UNION ALL SELECT c FROM ch UNION SELECT c FROM ch UNION ALL SELECT c FROM cj) s", "5|2"),
        ("SELECT c FROM ch UNION SELECT w FROM cj UNION ALL SELECT d FROM ch ORDER BY 1", "ab   / abcd / k   / m   / x      / yy     / z      / NULL"),
        ("SELECT c FROM ch EXCEPT SELECT d FROM ch ORDER BY 1", "ab   / abcd / NULL"),
    ])
    .await;
}

/// A `VALUES` list of `character(n)` makes a column of the type, of that length
/// where all of its values have it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_of_a_values_list_is_one() {
    answers_in(&[""], &[
    ], &[
        ("VALUES ('ab'::char(4)), ('c'::char(4))", "ab   / c   "),
        ("VALUES ('ab'::char(4)), ('c')", "ab   / c"),
        ("VALUES ('ab'::char(4), 1), ('c'::char(2), 2)", "ab  |1 / c |2"),
        ("SELECT x, octet_length(x), pg_typeof(x), to_json(x) FROM (VALUES ('ab'::char(4)), ('c'::char(4))) v(x)", "ab  |4|character|\"ab  \" / c   |4|character|\"c   \""),
        ("SELECT x, octet_length(x), pg_typeof(x), to_json(x) FROM (VALUES ('ab'::char(4)), ('c'::char(2)), ('d  '::text), ('e '), (NULL)) v(x)", "ab  |4|character|\"ab  \" / c |2|character|\"c \" / d  |3|character|\"d  \" / e |2|character|\"e \" / NULL|NULL|character|NULL"),
        ("SELECT x FROM (VALUES (1, 'ab'::char(4)), (2, 'c'::char(2))) v(n, x) WHERE n = 2 AND x = 'c   '", "c "),
        ("SELECT * FROM (VALUES (1, 'ab'::char(4)), (2, 'c'::char(2))) v ORDER BY column1", "1|ab   / 2|c "),
        ("SELECT json_agg(x) FROM (VALUES ('ab'::char(4)), ('c'::char(2))) v(x)", "[\"ab  \", \"c \"]"),
        ("SELECT x, count(*) FROM (VALUES ('ab'::char(4)), ('ab'::char(2))) v(x) GROUP BY x HAVING count(*) = 3", ""),
        ("SELECT pg_typeof(x) FROM (VALUES ('a'::text), ('b'::char(3))) v(x)", "text / text"),
    ])
    .await;
}

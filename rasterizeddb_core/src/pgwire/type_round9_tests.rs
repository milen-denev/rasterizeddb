//! What a function is given and gives, the values a table is filled with when
//! it gets a serial or an identity column, and the forms PostgreSQL answers
//! that were refused. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::type_round_tests::answers;

const OF_ANY_LENGTH: &[&str] = &[
    "CREATE TABLE c1 (id int, c char(5), v varchar(9), t text){u}",
    "INSERT INTO c1 VALUES (1, 'ab', 'ab', 'ab'), (2, 'abcde', 'abcdefg', 'ab '), (3, 'q', NULL, NULL)",
    "CREATE FUNCTION f1(char(3)) RETURNS text LANGUAGE sql AS $$ SELECT '['||$1||']' $$",
    "CREATE FUNCTION f2(text) RETURNS char(3) LANGUAGE sql AS $$ SELECT $1 $$",
    "CREATE FUNCTION f3(char) RETURNS int LANGUAGE sql AS $$ SELECT octet_length($1) $$",
    "CREATE FUNCTION f4(char) RETURNS char LANGUAGE sql AS $$ SELECT $1 $$",
    "CREATE FUNCTION q6(a character(3)) RETURNS bool LANGUAGE sql AS $$ SELECT a = 'ab' $$",
    "CREATE FUNCTION q7(a char(3)) RETURNS SETOF int LANGUAGE sql AS $$ SELECT id FROM c1 WHERE c = a $$",
    "CREATE FUNCTION p1(a char(3)) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN '['||a||']'||octet_length(a)||'/'||length(a); END $$",
    "CREATE FUNCTION p2(a text) RETURNS char(3) LANGUAGE plpgsql AS $$ BEGIN RETURN a; END $$",
    "CREATE FUNCTION p7(a char(3)) RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT id FROM c1 WHERE c = a; END $$",
    "CREATE FUNCTION p8(a char) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT id INTO r FROM c1 WHERE c = a; RETURN r; END $$",
];

/// A length in a function's declaration is none: the value is kept whole, its
/// blanks are shown and count for nothing in a comparison.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_s_char_has_no_length() {
    answers(OF_ANY_LENGTH, &[
        ("SELECT f1('abcdef'), f1('a'), f1('a   ')", "[abcdef]|[a]|[a]"),
        ("SELECT '['||f2('abcdef')||']', octet_length(f2('a')), octet_length(f2('a   '))", "[abcdef]|1|4"),
        ("SELECT f3('abcdef'), f3('a'), f3('a   '), f3('')", "6|1|4|0"),
        ("SELECT f4('abcdef'), octet_length(f4('a   '))", "abcdef|4"),
        ("SELECT p1('abcdef'), p1('a'), p1('a   ')", "[abcdef]6/6|[a]1/1|[a]4/1"),
        ("SELECT '['||p2('abcdef')||']', octet_length(p2('a')), octet_length(p2('a   '))", "[abcdef]|1|4"),
        ("SELECT f2('ab  '), p2('ab  '), f4('ab  ')", "ab  |ab  |ab  "),
        ("SELECT id, f1(c), f3(c), octet_length(f2(c)) FROM c1 ORDER BY id", "1|[ab]|5|2 / 2|[abcde]|5|5 / 3|[q]|5|1"),
        ("SELECT f4(c) FROM c1 ORDER BY id", "ab    / abcde / q    "),
        ("SELECT q6('ab   '), q6('ab'), q6('abc')", "t|t|f"),
        ("SELECT * FROM q7('ab     ')", "1"),
        ("SELECT * FROM q7('abcde')", "2"),
        ("SELECT * FROM p7('ab     ')", "1"),
        ("SELECT * FROM p7('abcde')", "2"),
        ("SELECT p8('ab       '), p8('abcde'), p8('abcd')", "1|2|NULL"),
        ("SELECT id FROM c1 WHERE f2(v) = c ORDER BY id", "1"),
        ("SELECT id FROM c1 WHERE f2(v) = v ORDER BY id", "1 / 2"),
        ("SELECT id FROM c1 WHERE v = f2('ab  ')", "1"),
        ("SELECT f2(x), count(*) FROM (VALUES ('ab'), ('ab')) t(x) GROUP BY 1", "ab|2"),
        ("SELECT f1(NULL), p1(NULL), f3(NULL)", "NULL|NULL|NULL"),
    ])
    .await;
}

/// A constant cast to `character(n)` beside a column that is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_padded_constant_finds_the_rows_of_another_text_column() {
    let rows = &[
        "CREATE TABLE vt (id int, v varchar(9), t text, c char(5)){u}",
        "INSERT INTO vt VALUES (1, 'ab', 'ab', 'ab'), (2, 'ab ', 'ab ', 'ab '), (3, 'abc', 'abc', 'abc')",
    ];
    answers(rows, &[
        ("SELECT id FROM vt WHERE v = 'ab  '::bpchar ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'ab'::bpchar ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'abcde'::char(3) ORDER BY id", "3"),
        ("SELECT id FROM vt WHERE v <> 'ab  '::bpchar ORDER BY id", "3"),
        ("SELECT id FROM vt WHERE v < 'ab  '::bpchar ORDER BY id", ""),
        ("SELECT id FROM vt WHERE t = 'ab  '::bpchar ORDER BY id", "1"),
        ("SELECT id FROM vt WHERE 'ab  '::char(5) = v ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE c = 'ab  '::bpchar ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'ab  '::varchar ORDER BY id", ""),
        ("SELECT id FROM vt WHERE v IN ('ab  '::bpchar) ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v IN ('ab  '::bpchar, 'abc'::bpchar) ORDER BY id", "1 / 3"),
        ("SELECT id FROM vt WHERE v BETWEEN 'ab  '::bpchar AND 'ab'::bpchar ORDER BY id", "1 / 2"),
    ])
    .await;
}

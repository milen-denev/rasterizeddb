//! Small gaps against PostgreSQL that 1.2.10 closes: a user's own text that
//! looks like the engine's, an enum's name, joins that merge columns, lateral
//! items and `pg_sleep` over rows. Every answer is PostgreSQL 18's, written as
//! in `type_round_tests`.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use super::r14_undo_tests::notices;
use super::type_round_tests::{answers, once_in, said};
use super::*;

/// The DETAIL and the HINT of the error of `sql`.
async fn detail(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let error = q(db, s, sql).await.expect_err(sql);
    let field = |k: char| error.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("-").to_string();
    format!("{}|{}", field('D'), field('H'))
}

/// Breaks when a text a user wrote is shown with `_0x20_` read as the space
/// a stored name has there: in what a `RAISE` says, whose code and fields
/// went with it, a comment, a label, a literal of a definition, a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_user_s_text_is_not_read_as_a_stored_name() {
    let raise = "DO $$ BEGIN RAISE EXCEPTION 'x a_0x20_b' USING DETAIL = 'd_0x20_d', HINT = 'h_0x20_h', ERRCODE = '23514'; END $$";
    let label = "SELECT enumlabel FROM pg_enum WHERE enumtypid = 'lab'::regtype";
    once_in(&[""], &["CREATE TABLE u (t text PRIMARY KEY, n int CHECK (n > 0), \"a b\" text)", "CREATE TYPE lab AS ENUM ('a_0x20_b')"], &[
        (raise, "!23514 x a_0x20_b"),
        ("COMMENT ON TABLE u IS 'a_0x20_b c'", ""),
        ("COMMENT ON COLUMN u.\"a b\" IS 'a_0x20_b'", ""),
        ("SELECT obj_description('u'::regclass), col_description('u'::regclass, 3)", "a_0x20_b c|a_0x20_b"),
        ("SELECT description FROM pg_description WHERE objoid = 'u'::regclass ORDER BY objsubid", "a_0x20_b c / a_0x20_b"),
        (label, "a_0x20_b"),
        ("ALTER TABLE u ADD d text DEFAULT 'a_0x20_b'", ""),
        ("SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'u'::regclass", "'a_0x20_b'::text"),
        ("INSERT INTO u VALUES ('a_0x20_b', 1) RETURNING t, d", "a_0x20_b|a_0x20_b"),
        ("SELECT * FROM \"no t\"", "!42P01 relation \"no t\" does not exist"),
    ])
    .await;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE u (t text PRIMARY KEY, n int CHECK (n > 0))").await;
    ok(&db, &mut s, "INSERT INTO u VALUES ('a_0x20_b', 1)").await;
    for (sql, told) in [
        (raise, "d_0x20_d|h_0x20_h"),
        ("INSERT INTO u VALUES ('a_0x20_b', 1)", "Key (t)=(a_0x20_b) already exists.|-"),
        ("INSERT INTO u VALUES ('x_0x20_y', 0)", "Failing row contains (x_0x20_y, 0).|-"),
        ("SELECT 'a_0x20_b'::json", "Token \"a_0x20_b\" is invalid.|-"),
    ] {
        assert_eq!(detail(&db, &mut s, sql).await, told, "{sql}");
    }
    let said = notices(&db, &mut s, "DO $$ BEGIN RAISE NOTICE 'n a_0x20_b'; END $$").await;
    assert_eq!(said, ["NOTICE 00000 n a_0x20_b"]);
}

const NAMED: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok')",
    "CREATE TYPE \"Mood X\" AS ENUM ('a')",
    "CREATE TYPE \"my mood\" AS ENUM ('a')",
    "CREATE TYPE \"user\" AS ENUM ('a')",
    "CREATE DOMAIN \"my dom\" AS int CHECK (VALUE > 0)",
    "CREATE TABLE en (id int, m mood, x \"Mood X\", y \"my mood\", u \"user\"){u}",
    "INSERT INTO en VALUES (1, 'ok', 'a', 'a', 'a')",
];

/// Breaks when an enum's name that needs quotes is told without them, or a
/// value of the type is said to be a `text`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_enum_is_told_by_its_name() {
    answers(NAMED, &[
        ("SELECT 'x'::mood", "!22P02 invalid input value for enum mood: \"x\""),
        ("SELECT 'x'::\"Mood X\"", "!22P02 invalid input value for enum \"Mood X\": \"x\""),
        ("SELECT 'x'::\"my mood\"", "!22P02 invalid input value for enum \"my mood\": \"x\""),
        ("SELECT 'x'::\"user\"", "!22P02 invalid input value for enum \"user\": \"x\""),
        ("INSERT INTO en (id, y) VALUES (2, 'x')", "!22P02 invalid input value for enum \"my mood\": \"x\""),
        ("UPDATE en SET x = 'zz'", "!22P02 invalid input value for enum \"Mood X\": \"zz\""),
        ("SELECT id FROM en WHERE x = 'zz'", "!22P02 invalid input value for enum \"Mood X\": \"zz\""),
        ("SELECT 0::\"my dom\"", "!23514 value for domain \"my dom\" violates check constraint \"my dom_check\""),
        ("SELECT pg_typeof(m), pg_typeof(x), pg_typeof(y), pg_typeof(u), pg_typeof('ok'::mood), pg_typeof(m::text) FROM en",
            "mood|\"Mood X\"|\"my mood\"|\"user\"|mood|text"),
        ("SELECT pg_typeof(s.y), pg_typeof(array_agg(s.y)) FROM (SELECT y FROM en) s GROUP BY s.y", "\"my mood\"|\"my mood\"[]"),
    ])
    .await;
}

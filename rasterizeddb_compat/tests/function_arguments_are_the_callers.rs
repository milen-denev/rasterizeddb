//! A function's arguments are the caller's names, and its body's names are its
//! own. A call is run by putting the body in its place: `f(id)` over `s`, with
//! a body that reads `s` itself, read the body's `s.id` for the caller's. Every
//! row was given one row's answer or none, and `UPDATE s SET v = f(id)` stored
//! it. The answers here are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    (server, client)
}

/// The rows of `sql`, or its error's code.
async fn ask(client: &Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("")).collect::<Vec<_>>().join("|")),
                _ => None,
            })
            .collect(),
        Err(e) => vec![format!("ERROR {}", e.code().map_or("?", |c| c.code()))],
    }
}

/// Runs each statement on a server of its own, one after another, and holds
/// it to its rows (none for one that answers none), or its error.
async fn holds(statements: &[(&str, &[&str])]) {
    let (_server, client) = started().await;
    let mut wrong = Vec::new();
    for (sql, expected) in statements {
        let got = ask(&client, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n   expected {expected:?}\n   got      {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A body that reads the caller's own table, in each place a call stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_is_given_each_rows_own_value() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int, t text)", &[]),
        ("INSERT INTO s VALUES (1,10,'a'),(2,20,'b'),(3,30,'c')", &[]),
        ("CREATE FUNCTION f_into(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM s WHERE id = k; RETURN r; END $$", &[]),
        ("CREATE FUNCTION f_expr(k int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN k * 2; END $$", &[]),
        ("CREATE FUNCTION f_if(k int) RETURNS text LANGUAGE plpgsql AS $$ BEGIN IF k > 1 THEN RETURN 'big'; ELSE RETURN 'small'; END IF; END $$", &[]),
        ("CREATE FUNCTION f_sql(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE FUNCTION f_stable(k int) RETURNS int LANGUAGE plpgsql STABLE AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM s WHERE id = k; RETURN r; END $$", &[]),
        ("SELECT 'into', id, f_into(id) FROM s ORDER BY id", &["into|1|10", "into|2|20", "into|3|30"]),
        ("SELECT 'expr', id, f_expr(id) FROM s ORDER BY id", &["expr|1|2", "expr|2|4", "expr|3|6"]),
        ("SELECT 'if', id, f_if(id) FROM s ORDER BY id", &["if|1|small", "if|2|big", "if|3|big"]),
        ("SELECT 'sql', id, f_sql(id) FROM s ORDER BY id", &["sql|1|10", "sql|2|20", "sql|3|30"]),
        ("SELECT 'stable', id, f_stable(id) FROM s ORDER BY id", &["stable|1|10", "stable|2|20", "stable|3|30"]),
        ("SELECT 'where', id FROM s WHERE f_into(id) = 20 ORDER BY id", &["where|2"]),
        ("SELECT 'where2', id FROM s WHERE f_expr(id) = 4 ORDER BY id", &["where2|2"]),
        ("SELECT 'two', id, f_into(id) + f_expr(id) FROM s ORDER BY id", &["two|1|12", "two|2|24", "two|3|36"]),
        ("SELECT 'agg', sum(f_into(id)) FROM s", &["agg|60"]),
        ("SELECT 'order', id FROM s ORDER BY f_into(id) DESC", &["order|3", "order|2", "order|1"]),
        ("SELECT 'case', id, CASE WHEN f_into(id) > 15 THEN 'y' ELSE 'n' END FROM s ORDER BY id", &["case|1|n", "case|2|y", "case|3|y"]),
        ("SELECT 'join', a.id, f_into(b.id) FROM s a JOIN s b ON a.id = b.id ORDER BY 2", &["join|1|10", "join|2|20", "join|3|30"]),
        ("UPDATE s SET t = f_if(id)", &[]),
        ("SELECT 'upd', id, t FROM s ORDER BY id", &["upd|1|small", "upd|2|big", "upd|3|big"]),
        ("UPDATE s SET v = f_into(id) + 1", &[]),
        ("SELECT 'upd2', id, v FROM s ORDER BY id", &["upd2|1|11", "upd2|2|21", "upd2|3|31"]),
        ("CREATE TABLE o(id int, r int)", &[]),
        ("INSERT INTO o SELECT id, f_into(id) FROM s", &[]),
        ("SELECT 'ins', * FROM o ORDER BY 2", &["ins|1|11", "ins|2|21", "ins|3|31"]),
        ("DELETE FROM s WHERE f_into(id) = 21", &[]),
        ("SELECT 'del', id FROM s ORDER BY id", &["del|1", "del|3"]),
    ])
    .await;
}

/// The caller's relations and the body's under the same names and aliases.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_and_its_caller_may_use_the_same_names() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int)", &[]),
        ("CREATE TABLE u(id int primary key, v int)", &[]),
        ("INSERT INTO s VALUES (1,10),(2,20),(3,30)", &[]),
        ("INSERT INTO u VALUES (1,100),(2,200),(3,300)", &[]),
        ("CREATE FUNCTION g_u(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM u WHERE id = k; RETURN r; END $$", &[]),
        ("CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM s WHERE id = k; RETURN r; END $$", &[]),
        ("CREATE FUNCTION g_al(k int) RETURNS int LANGUAGE sql AS $$ SELECT x.v FROM u x WHERE x.id = k $$", &[]),
        ("CREATE FUNCTION g_nest(k int) RETURNS int LANGUAGE sql AS $$ SELECT max(v) FROM s WHERE id IN (SELECT id FROM u WHERE u.id <= k) $$", &[]),
        ("SELECT 'other', id, g_u(id) FROM s ORDER BY id", &["other|1|100", "other|2|200", "other|3|300"]),
        ("SELECT 'alias', x.id, g_s(x.id) FROM s x ORDER BY 2", &["alias|1|10", "alias|2|20", "alias|3|30"]),
        ("SELECT 'same', s.id, g_s(s.id) FROM s ORDER BY 2", &["same|1|10", "same|2|20", "same|3|30"]),
        ("SELECT 'aliasclash', x.id, g_al(x.id) FROM s x ORDER BY 2", &["aliasclash|1|100", "aliasclash|2|200", "aliasclash|3|300"]),
        ("SELECT 'nest', s.id, g_nest(s.id) FROM s ORDER BY 2", &["nest|1|10", "nest|2|20", "nest|3|30"]),
        ("SELECT 'nest2', u.id, g_nest(u.id) FROM u ORDER BY 2", &["nest2|1|10", "nest2|2|20", "nest2|3|30"]),
        ("SELECT 'join', s.id, g_u(u.id) FROM s JOIN u ON s.id = u.id ORDER BY 2", &["join|1|100", "join|2|200", "join|3|300"]),
        ("SELECT 'joinq', s.id, g_s(u.id) FROM s JOIN u ON s.id = u.id ORDER BY 2", &["joinq|1|10", "joinq|2|20", "joinq|3|30"]),
        ("SELECT 'insub', id FROM u WHERE id IN (SELECT g_s(s.id) / 10 FROM s WHERE s.id > 1) ORDER BY id", &["insub|2", "insub|3"]),
        ("SELECT 'expr', id, g_s(id + 0) FROM s ORDER BY id", &["expr|1|10", "expr|2|20", "expr|3|30"]),
        (r#"SELECT 'quoted', id, g_s("id") FROM s ORDER BY id"#, &["quoted|1|10", "quoted|2|20", "quoted|3|30"]),
        ("SELECT 'cross', a.id, g_s(id2) FROM (SELECT id AS id2, id FROM s) a ORDER BY 2", &["cross|1|10", "cross|2|20", "cross|3|30"]),
    ])
    .await;
}

/// Joins, subqueries, derived tables, FROM lists, writes, and what a body names.
#[tokio::test(flavor = "multi_thread")]
async fn names_are_kept_apart_wherever_a_call_stands() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int, t text)", &[]),
        ("CREATE TABLE u(id int primary key, v int)", &[]),
        ("CREATE TABLE w(w int primary key, v int)", &[]),
        ("INSERT INTO s VALUES (1,10,'a'),(2,20,'b'),(3,30,'c')", &[]),
        ("INSERT INTO u VALUES (1,100),(2,200),(3,300)", &[]),
        ("INSERT INTO w VALUES (1,2),(2,3),(3,1)", &[]),
        ("CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE FUNCTION g_u(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM u WHERE id = k; RETURN r; END $$", &[]),
        ("CREATE FUNCTION g_w(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM w WHERE w = k $$", &[]),
        (r#"CREATE FUNCTION g_q(k int) RETURNS int LANGUAGE sql AS $$ SELECT "s"."v" FROM public.s WHERE public.s.id = k $$"#, &[]),
        ("CREATE FUNCTION g_with(k int) RETURNS int LANGUAGE sql AS $$ WITH s AS (SELECT id, v + 1 AS v FROM u) SELECT s.v FROM s WHERE s.id = k $$", &[]),
        ("CREATE FUNCTION g_twice(k int) RETURNS int LANGUAGE sql AS $$ SELECT g_s(g_w(w)) FROM w WHERE w = k $$", &[]),
        ("CREATE FUNCTION g_def(k int) RETURNS int LANGUAGE sql SECURITY DEFINER AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE FUNCTION g_row(k int) RETURNS text LANGUAGE sql AS $$ SELECT row_to_json(s) FROM (SELECT id, v FROM s) s WHERE s.id = k $$", &[]),
        ("CREATE FUNCTION upto(k int) RETURNS SETOF s LANGUAGE sql AS $$ SELECT * FROM s WHERE id <= k $$", &[]),
        ("CREATE FUNCTION g_series(k int) RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM generate_series(1, 5) s WHERE s <= k $$", &[]),
        ("CREATE FUNCTION h_u(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM u WHERE id = k $$", &[]),
        ("CREATE VIEW sv AS SELECT id, g_s(id) AS r FROM s", &[]),
        ("SELECT id, r FROM sv ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT id, g_s(id) FROM sv ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT id, h_u(id) FROM (SELECT id FROM s UNION SELECT id FROM u) q ORDER BY id", &["1|100", "2|200", "3|300"]),
        ("SELECT id, g_s(id) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT s.id, g_s(s.id) FROM public.s ORDER BY 1", &["1|10", "2|20", "3|30"]),
        ("SELECT id, g_q(id) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT w, g_w(w) FROM w ORDER BY w", &["1|2", "2|3", "3|1"]),
        ("SELECT id, g_with(id) FROM s ORDER BY id", &["1|101", "2|201", "3|301"]),
        ("SELECT w, g_twice(w) FROM w ORDER BY w", &["1|20", "2|30", "3|10"]),
        ("SELECT id, g_s(g_s(id) / 10) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT id, g_def(id) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT id, g_series(id) FROM s ORDER BY id", &["1|1", "2|2", "3|3"]),
        ("SELECT id, g_row(id) FROM s ORDER BY id", &[r#"1|{"id":1,"v":10}"#, r#"2|{"id":2,"v":20}"#, r#"3|{"id":3,"v":30}"#]),
        ("SELECT x.id, g_u(x.id) + g_s(id) FROM s x ORDER BY 1", &["1|110", "2|220", "3|330"]),
        ("SELECT s.id, g_u(w) FROM s JOIN w ON s.id = w ORDER BY 1", &["1|100", "2|200", "3|300"]),
        ("SELECT s.id, g_u(w.v) FROM s JOIN w ON s.id = w.w ORDER BY 1", &["1|200", "2|300", "3|100"]),
        ("SELECT id, (SELECT max(g_s(w)) FROM w WHERE w <= s.id) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT id FROM s WHERE EXISTS (SELECT 1 FROM w WHERE w.w = s.id AND g_u(w) > 100) ORDER BY id", &["2", "3"]),
        ("SELECT id2, g_s(id2) FROM (SELECT id + 1 AS id2, id FROM s) a WHERE id2 < 4 ORDER BY id2", &["2|20", "3|30"]),
        ("WITH c AS (SELECT id AS k FROM s) SELECT k, g_s(k) FROM c ORDER BY k", &["1|10", "2|20", "3|30"]),
        ("WITH s AS (SELECT 2 AS id, 5 AS v) SELECT id, v, g_s(id) FROM s", &["2|5|20"]),
        ("SELECT g_s((SELECT max(id) FROM u))", &["30"]),
        ("SELECT s.id, x.id, x.v FROM s, upto(s.id) x ORDER BY 1, 2", &["1|1|10", "2|1|10", "2|2|20", "3|1|10", "3|2|20", "3|3|30"]),
        ("SELECT s.id, x.id, x.v FROM s, LATERAL upto(id) x ORDER BY 1, 2", &["1|1|10", "2|1|10", "2|2|20", "3|1|10", "3|2|20", "3|3|30"]),
        ("SELECT s.id, x.id, x.v FROM s JOIN LATERAL upto(s.id - 1) x ON true ORDER BY 1, 2", &["2|1|10", "3|1|10", "3|2|20"]),
        ("SELECT s.id, x.id FROM s LEFT JOIN upto(s.id - 1) x ON true ORDER BY 1, 2", &["1|", "2|1", "3|1", "3|2"]),
        ("SELECT id, upto.v FROM upto(2) ORDER BY 1", &["1|10", "2|20"]),
        ("SELECT g_s(id)", &["ERROR 42703"]),
        ("SELECT g FROM generate_series(1, 3) g WHERE g_s(g) > 10 ORDER BY g", &["2", "3"]),
        ("UPDATE s SET v = g_s(id) + 1", &[]),
        ("SELECT id, v FROM s ORDER BY id", &["1|11", "2|21", "3|31"]),
        ("UPDATE s x SET v = g_s(x.id) + 1 WHERE id > 1", &[]),
        ("SELECT id, v FROM s ORDER BY id", &["1|11", "2|22", "3|32"]),
        ("UPDATE s SET v = g_u(u.id) FROM u WHERE u.id = s.id AND s.id = 3", &[]),
        ("SELECT id, v FROM s ORDER BY id", &["1|11", "2|22", "3|300"]),
        ("UPDATE s SET t = 'z' WHERE g_s(id) = 22", &[]),
        ("SELECT id, t FROM s ORDER BY id", &["1|a", "2|z", "3|c"]),
        ("CREATE TABLE o(id int, v int)", &[]),
        ("INSERT INTO o SELECT id, g_s(id) FROM s", &[]),
        ("SELECT * FROM o ORDER BY id", &["1|11", "2|22", "3|300"]),
        ("INSERT INTO s SELECT id + 3, g_s(id), 'n' FROM u", &[]),
        ("SELECT id, v FROM s ORDER BY id", &["1|11", "2|22", "3|300", "4|11", "5|22", "6|300"]),
        ("DELETE FROM s WHERE g_s(id) = 22", &[]),
        ("SELECT id FROM s ORDER BY id", &["1", "3", "4", "6"]),
        ("CREATE PROCEDURE put(k int, n int) LANGUAGE sql AS $$ UPDATE s SET v = n WHERE id = k $$", &[]),
        ("CALL put(id, 5)", &["ERROR 42703"]),
        ("CALL put(s.id, 5)", &["ERROR 42P01"]),
        ("CALL put(1, 1 + 1)", &[]),
        ("SELECT id, v FROM s ORDER BY id", &["1|2", "3|300", "4|11", "6|300"]),
    ])
    .await;
}

/// A key of a body that is what it answers and not a column it reads, and a
/// parameter with the name a relation of the body would be given.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_ordered_by_what_it_answers_stays_so() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int)", &[]),
        ("CREATE TABLE u(id int primary key, v int)", &[]),
        ("CREATE TABLE w(w int primary key, v int)", &[]),
        ("INSERT INTO s VALUES (1,10),(2,20),(3,30)", &[]),
        ("INSERT INTO u VALUES (1,300),(2,200)", &[]),
        ("INSERT INTO w VALUES (1,3),(2,2),(3,1)", &[]),
        ("CREATE FUNCTION o1(k int) RETURNS int LANGUAGE sql AS $$ SELECT v w FROM w WHERE w >= k ORDER BY w LIMIT 1 $$", &[]),
        ("CREATE FUNCTION o2(k int) RETURNS int LANGUAGE sql AS $$ SELECT v AS s FROM u s WHERE s.id <= k ORDER BY s LIMIT 1 $$", &[]),
        ("CREATE FUNCTION o3(k int) RETURNS int LANGUAGE sql AS $$ SELECT v AS w FROM w WHERE w >= k ORDER BY w DESC LIMIT 1 $$", &[]),
        ("CREATE FUNCTION o4(s_1 int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = $1 $$", &[]),
        ("SELECT w, o1(w) FROM w ORDER BY w", &["1|1", "2|1", "3|1"]),
        ("SELECT id, o2(id) FROM s ORDER BY id", &["1|300", "2|200", "3|200"]),
        ("SELECT w, o3(w) FROM w ORDER BY w", &["1|3", "2|2", "3|1"]),
        ("SELECT id, o4(id) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
    ])
    .await;
}

/// A query in an argument of a CALL is answered before the body runs. In
/// PostgreSQL it is an error (0A000).
#[tokio::test(flavor = "multi_thread")]
async fn a_query_in_an_argument_of_a_call_does_not_see_the_bodys_rows() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int)", &[]),
        ("CREATE TABLE x(xid int primary key, z int)", &[]),
        ("INSERT INTO s VALUES (1,10),(2,20),(3,30)", &[]),
        ("INSERT INTO x VALUES (1,0),(2,0)", &[]),
        ("CREATE PROCEDURE put(k int, n int) LANGUAGE sql AS $$ UPDATE s SET v = n WHERE id = k $$", &[]),
        ("CALL put((SELECT max(xid) FROM x WHERE v = 10), 5)", &["ERROR 42703"]),
        ("SELECT id, v FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("CALL put((SELECT max(xid) FROM x), 5)", &[]),
        ("SELECT id, v FROM s ORDER BY id", &["1|10", "2|5", "3|30"]),
    ])
    .await;
}

/// A SECURITY DEFINER function is put in after the caller's own, for a role
/// that does not administer.
#[tokio::test(flavor = "multi_thread")]
async fn a_security_definer_function_is_given_the_callers_row() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int)", &[]),
        ("INSERT INTO s VALUES (1,10),(2,20),(3,30)", &[]),
        ("CREATE FUNCTION g_def(k int) RETURNS int LANGUAGE sql SECURITY DEFINER AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE ROLE cap_reader", &[]),
        ("GRANT SELECT ON s TO cap_reader", &[]),
        ("SET ROLE cap_reader", &[]),
        ("SELECT id, g_def(id) FROM s ORDER BY id", &["1|10", "2|20", "3|30"]),
        ("SELECT id, g_def(s.id) + g_s(s.id) FROM s ORDER BY id", &["1|20", "2|40", "3|60"]),
        ("RESET ROLE", &[]),
        // Its owner's rights are asked of its own text, where the parameter
        // still stands by its name.
        ("CREATE ROLE cap_owner", &[]),
        ("GRANT CREATE, USAGE ON SCHEMA public TO cap_owner", &[]),
        ("GRANT SELECT ON s TO cap_owner", &[]),
        ("SET ROLE cap_owner", &[]),
        ("CREATE FUNCTION g_in(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE FUNCTION g_out(id int) RETURNS int LANGUAGE sql SECURITY DEFINER AS $$ SELECT g_in(id) + 1 $$", &[]),
        ("RESET ROLE", &[]),
        ("SET ROLE cap_reader", &[]),
        ("SELECT id, g_out(id) FROM s ORDER BY id", &["1|11", "2|21", "3|31"]),
        ("RESET ROLE", &[]),
    ])
    .await;
}

/// The same through the extended protocol, whose statement is described
/// before it runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_statement_is_given_each_rows_own_value() {
    let (_server, client) = started().await;
    client
        .batch_execute(
            "CREATE TABLE s(id int primary key, v int); INSERT INTO s VALUES (1,10),(2,20),(3,30); \
             CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$",
        )
        .await
        .expect("a table and a function");
    let rows = client.query("SELECT id, g_s(id) FROM s WHERE id > $1 ORDER BY id", &[&1i32]).await.expect("rows");
    let rows: Vec<(i32, i32)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(rows, [(2, 20), (3, 30)]);
}

/// What is refused here and is not in PostgreSQL, or with another code: a
/// refusal, and no wrong answer.
#[tokio::test(flavor = "multi_thread")]
async fn what_cannot_be_told_is_refused() {
    holds(&[
        ("CREATE TABLE s(id int primary key, v int)", &[]),
        ("CREATE TABLE u(id int primary key, v int)", &[]),
        ("INSERT INTO s VALUES (1,10),(2,20)", &[]),
        ("INSERT INTO u VALUES (1,100),(2,200)", &[]),
        ("CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        // 42702 in PostgreSQL.
        ("SELECT g_s(id) FROM s JOIN u ON s.id = u.id", &["ERROR 0A000"]),
        // An aggregate or a window call is over the caller's rows, and in the
        // body would be over the body's. PostgreSQL: 30, and 30 and 60.
        ("CREATE FUNCTION ag(k bigint) RETURNS numeric LANGUAGE sql AS $$ SELECT sum(v) * k FROM s $$", &[]),
        ("SELECT ag(count(*)) FROM u WHERE id = 1", &["ERROR 0A000"]),
        ("SELECT id, ag(row_number() OVER (ORDER BY id)) FROM u", &["ERROR 0A000"]),
        ("SELECT id, ag(n) FROM (SELECT id, row_number() OVER (ORDER BY id) AS n FROM u) q ORDER BY id", &["1|30", "2|60"]),
        // `s` is u where the call stands. PostgreSQL: 10.
        ("CREATE TABLE x(xid int, z int)", &[]),
        ("INSERT INTO x VALUES (1, 1)", &[]),
        ("SELECT (SELECT g_s(z) FROM u s LIMIT 1) FROM x s", &["ERROR 0A000"]),
        // What a table keeps is evaluated beside no table: PostgreSQL takes
        // the first two.
        ("CREATE TABLE ck(id int, CHECK (g_s(id) > 0))", &["ERROR 0A000"]),
        ("CREATE TABLE gn(id int, g int GENERATED ALWAYS AS (g_s(id)) STORED)", &["ERROR 0A000"]),
        ("CREATE INDEX ix ON u (g_s(id))", &["ERROR 0A000"]),
        // A constant names nothing.
        ("CREATE TABLE df(id int, v int DEFAULT g_s(2))", &[]),
        ("INSERT INTO df (id) VALUES (1)", &[]),
        ("SELECT id, v FROM df", &["1|20"]),
    ])
    .await;
}

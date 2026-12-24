//! Declarations that call a function which reads a table, or name the session,
//! and what a table must be to become a partition. Every answer is PostgreSQL
//! 18's, written as in `type_round_tests`.

use super::feature_round_tests::{db, q};
use super::owner_tests::{ok, session};
use super::policy_paths_tests::{act_as, column, refused};
use super::type_round_tests::{said, storages};

/// What the functions of these tests read.
const READ: &[(&str, &str)] = &[
    ("create table s(id int primary key, v int)", ""),
    ("insert into s values (1,10),(2,20),(3,30)", ""),
    ("create function g(k int) returns int language sql stable as 'select v from public.s where id = k'", ""),
    ("create function gi(k int) returns int language sql immutable as 'select v from public.s where id = k'", ""),
];

/// Runs [`READ`] and `steps` one after another in one database, once for each
/// of `storages`; all that differ are reported, not the first alone.
async fn in_order(storages: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = db().await;
        let mut s = session(&db);
        for (sql, expected) in READ.iter().chain(steps) {
            let sql = sql.replace("{u}", using);
            let got = said(q(&db, &mut s, &sql).await);
            if got != *expected {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_type_is_changed_by_a_function_that_reads_a_table() {
    in_order(&storages(), &[
        ("create table t1(id int primary key, u int){u}", ""),
        ("insert into t1 values (1,1),(2,2),(3,9),(4,null)", ""),
        ("alter table t1 alter u type bigint using g(u) + 1", ""),
        ("select * from t1 order by id", "1|11 / 2|21 / 3|NULL / 4|NULL"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_calls_a_function_that_reads_a_table() {
    in_order(&storages(), &[
        ("create table c1(id int primary key, u int, n text, constraint c1_u check (g(u) > 15)){u}", ""),
        ("insert into c1 values (2, 2, 'a'), (3, 3, 'b'), (9, 9, null)", ""),
        ("insert into c1 values (1, 1, 'x')", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("insert into c1 select id + 10, id from s where id > 1", ""),
        ("insert into c1 select id + 20, id from s", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("update c1 set u = 1 where id = 2", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("update c1 set u = 5 - u where id in (2, 3) returning id, u", "2|3 / 3|2"),
        ("update s set v = 1 where id = 2", ""),
        ("update c1 set n = 'z' where id = 3", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("update s set v = 20 where id = 2", ""),
        ("update c1 set n = 'z' where id = 3 returning u", "2"),
        ("insert into c1 values (2, 1) on conflict (id) do update set u = 1", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("insert into c1 values (2, 1) on conflict (id) do update set u = 2 returning u", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("insert into c1 values (2, 2) on conflict (id) do update set u = 1", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("merge into c1 using (values (2, 1)) x(i, k) on id = i when matched then update set u = k", "!23514 new row for relation \"c1\" violates check constraint \"c1_u\""),
        ("merge into c1 using (values (2, 3)) x(i, k) on id = i when matched then update set u = k", ""),
        ("update c1 set u = x.k from (values (2, 2), (3, 3)) x(i, k) where id = x.i", ""),
        ("select id, u, n from c1 order by id", "2|2|a / 3|3|z / 9|9|NULL / 12|2|NULL / 13|3|NULL"),
        ("alter table c1 add constraint c1_n check (n is null or g(u) = 30)", "!23514 check constraint \"c1_n\" of relation \"c1\" is violated by some row"),
        ("alter table c1 add constraint c1_n check (n is null or g(u) >= 20)", ""),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_generated_column_calls_a_function_that_reads_a_table() {
    in_order(&storages(), &[
        ("create table g1(id int primary key, u int, w int generated always as (gi(u) + 1) stored){u}", ""),
        ("create table g2(id int, w int generated always as (g(id)) stored){u}", "!42P17 generation expression is not immutable"),
        ("insert into g1 values (1, 1), (2, 2), (9, 9)", ""),
        ("insert into g1 values (3, 3) returning w", "31"),
        ("update g1 set u = u + 1 where id < 3 returning id, w", "1|21 / 2|31"),
        ("select * from g1 order by id", "1|2|21 / 2|3|31 / 3|3|31 / 9|9|NULL"),
        ("update g1 set id = 5 where id = 9 returning id, u, w", "5|9|NULL"),
        ("insert into g1 values (5, 1) on conflict (id) do update set u = excluded.u returning w", "11"),
        ("create table g3(id int primary key, u int){u}", ""),
        ("insert into g3 values (1, 1), (2, 2), (3, null)", ""),
        ("alter table g3 add w int generated always as (gi(u)) stored", ""),
        ("select * from g3 order by id", "1|1|10 / 2|2|20 / 3|NULL|NULL"),
        ("alter table g3 alter w set expression as (gi(u) * 2)", ""),
        ("select * from g3 order by id", "1|1|20 / 2|2|40 / 3|NULL|NULL"),
        ("update g3 set u = 3 where id = 3 returning w", "60"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_calls_a_function_that_reads_a_table() {
    in_order(&[""], &[
        ("create table i1(id int primary key, u int)", ""),
        ("insert into i1 values (1, 1), (2, 2)", ""),
        ("create unique index i1w on i1 (gi(u))", ""),
        ("insert into i1 values (3, 2)", "!23505 duplicate key value violates unique constraint \"i1w\""),
        ("insert into i1 values (3, 3)", ""),
        ("update i1 set u = 1 where id = 3", "!23505 duplicate key value violates unique constraint \"i1w\""),
        ("insert into i1 values (4, 3) on conflict (gi(u)) do update set id = 4 returning id", "4"),
        ("create index i1a on i1 (gi(u))", ""),
        ("create index i1b on i1 (u) where gi(u) > 5", ""),
        ("create unique index i1q on i1 (g(u))", "!42P17 functions in index expression must be marked IMMUTABLE"),
        ("select id from i1 where gi(u) = 20", "2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_names_the_session() {
    in_order(&storages(), &[
        ("create table e7(a int, b text check (b = current_user), c text check (c = current_setting('x.y', true))){u}", ""),
        ("insert into e7 values (1, current_user, 'q')", ""),
        ("set x.y = 'q'", ""),
        ("insert into e7 values (1, current_user, 'q'), (2, current_user, 'q')", ""),
        ("insert into e7 values (1, current_user, 'z')", "!23514 new row for relation \"e7\" violates check constraint \"e7_c_check\""),
        ("insert into e7 values (1, 'nobody', 'q')", "!23514 new row for relation \"e7\" violates check constraint \"e7_b_check\""),
        ("set x.y = 'z'", ""),
        ("update e7 set a = 2 where a = 1", "!23514 new row for relation \"e7\" violates check constraint \"e7_c_check\""),
        ("update e7 set c = 'z', a = a + 5 returning a", "6 / 6 / 7"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_keys_action_meets_such_a_check() {
    in_order(&[""], &[
        ("create table fp(id int primary key)", ""),
        ("create table fc(id int primary key, f int references fp on delete set null on update cascade, constraint fc_f check (coalesce(g(f), 0) < 25))", ""),
        ("insert into fp values (1), (2), (4), (5)", ""),
        ("insert into fc values (1, 1), (2, 1), (3, 2)", ""),
        ("delete from fp where id = 1", ""),
        ("update fp set id = 3 where id = 2", "!23514 new row for relation \"fc\" violates check constraint \"fc_f\""),
        ("update fp set id = 6 where id = 2", ""),
        ("select * from fc order by id", "1|NULL / 2|NULL / 3|6"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attached_partition_is_as_the_others() {
    in_order(&[""], &[
        ("create table ap(id int primary key, a text, b int) partition by range(id)", ""),
        ("create index ap_a on ap(a)", ""),
        ("create index ap_b on ap(b) where b > 3", ""),
        ("create index ap_l on ap(lower(a))", ""),
        ("create table ap1(b int, a text, id int not null)", ""),
        ("insert into ap1 values (5, 'x', 5)", ""),
        ("alter table ap attach partition ap1 for values from (0) to (10)", ""),
        ("select substring(indexdef from 'USING .*') from pg_indexes where tablename = 'ap1' order by 1", "USING btree (a) / USING btree (b) WHERE (b > 3) / USING btree (id) / USING btree (lower(a))"),
        ("alter table ap detach partition ap1", ""),
        ("alter table ap attach partition ap1 for values from (0) to (10)", ""),
        ("select count(*) from pg_indexes where tablename = 'ap1'", "4"),
        ("select ap from ap", "(5,x,5)"),
        ("update ap set b = 6 returning ap, row_to_json(ap)", "(5,x,6)|{\"id\":5,\"a\":\"x\",\"b\":6}"),
        ("update ap set b = o.v from (values (5, 9)) o(k, v) where ap.id = o.k returning *", "5|x|9|5|9"),
        ("create table ai(id int not null, a text, b int generated always as identity)", ""),
        ("alter table ap attach partition ai for values from (20) to (30)", "!55000 table \"ai\" being attached contains an identity column \"b\""),
        ("create table ip(id int primary key, b int generated always as identity) partition by range(id)", ""),
        ("create table ip1 partition of ip for values from (0) to (10)", ""),
        ("insert into ip(id) values (1)", ""),
        ("alter table ip detach partition ip1", ""),
        ("alter table ip attach partition ip1 for values from (0) to (10)", ""),
        ("insert into ip(id) values (2)", ""),
        ("select * from ip order by id", "1|1 / 2|2"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_declaration_is_refused_for() {
    in_order(&[""], &[
        ("create table e2(id int, c int default 99999999999, d smallint default 100000)", ""),
        ("insert into e2(id) values (1)", "!22003 integer out of range"),
        ("insert into e2(id, c, d) values (1, 1, 1)", ""),
        ("alter table e2 add x int default 99999999999", "!22003 integer out of range"),
        ("create table e3(a int default current_user)", "!42804 column \"a\" is of type integer but default expression is of type name"),
        ("create table e3(a bool default current_setting('x.y'))", "!42804 column \"a\" is of type boolean but default expression is of type text"),
        ("create table e3(a int default nosuch(1))", "!42883 function nosuch(integer) does not exist"),
        ("create table e3(a int check (nosuch(a) > 0))", "!42883 function nosuch(integer) does not exist"),
        ("create table e3(a int, b int generated always as (nosuch(a)) stored)", "!42883 function nosuch(integer) does not exist"),
        ("create table e4(a text default inet_client_addr(), c int)", ""),
        ("create table e6(n int, u text, check ((n + 1)::text = u))", ""),
        ("insert into e6 values (1, '2'), (null, '3'), (1, null)", ""),
        ("insert into e6 values (1, '3')", "!23514 new row for relation \"e6\" violates check constraint \"e6_check\""),
        ("create index e6a on e6(n) where n", "!42804 argument of WHERE must be type boolean, not type integer"),
        ("create index e6a on e6(n) where nosuch(n)", "!42883 function nosuch(integer) does not exist"),
        ("create index e6a on e6(n) where nosuch(n) > 1", "!42883 function nosuch(integer) does not exist"),
        ("create index e6a on e6(n) where 'x'", "!22P02 invalid input syntax for type boolean: \"x\""),
    ])
    .await;
}

/// Each writer's own rows of the table the function reads, and no others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_reads_with_the_writers_rights() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE ROLE rb LOGIN PASSWORD 'pw'",
        "CREATE TABLE rs (id INT PRIMARY KEY, o TEXT, v INT)",
        "INSERT INTO rs VALUES (1, 'ra', 10), (2, 'rb', 20)",
        "ALTER TABLE rs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON rs USING (o = current_user)",
        "GRANT SELECT ON rs TO ra, rb",
        "CREATE FUNCTION rsum() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT sum(v) FROM rs'",
        "CREATE TABLE rd (id INT PRIMARY KEY, a BIGINT DEFAULT rsum())",
        "CREATE TABLE rc (id INT PRIMARY KEY, a INT, CONSTRAINT rc_a CHECK (rsum() = a))",
        "GRANT ALL ON rd TO ra, rb",
        "GRANT ALL ON rc TO ra, rb",
    ] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO rd (id) VALUES (1)").await;
    ok(&db, &mut s, "INSERT INTO rc VALUES (1, 10)").await;
    act_as(&mut s, Some("rb"));
    ok(&db, &mut s, "INSERT INTO rd VALUES (2, DEFAULT)").await;
    ok(&db, &mut s, "INSERT INTO rc VALUES (2, 20)").await;
    let e = refused(&db, &mut s, "INSERT INTO rc VALUES (3, 10)").await;
    assert!(e.contains("rc_a"), "{e}");
    let e = refused(&db, &mut s, "UPDATE rc SET id = 4 WHERE id = 1").await;
    assert!(e.contains("rc_a"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "INSERT INTO rd (id) VALUES (3)").await;
    assert_eq!(column(&db, &mut s, "SELECT a FROM rd ORDER BY id").await, ["10", "20", "30"]);
}

/// What the function finds is what the transaction has written, and a write
/// taken back leaves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn such_a_write_is_taken_back() {
    in_order(&storages(), &[
        ("create table tb(id int primary key, u int, w int generated always as (gi(u)) stored, check (g(u) > 5)){u}", ""),
        ("begin", ""),
        ("insert into tb values (1, 1)", ""),
        ("update s set v = 50 where id = 2", ""),
        ("insert into tb values (2, 2) returning w", "50"),
        ("rollback", ""),
        ("select * from tb", ""),
        ("insert into tb values (2, 2) returning w", "20"),
        ("alter table tb drop constraint tb_u_check", ""),
        ("update tb set u = 1 returning w", "10"),
    ])
    .await;
}

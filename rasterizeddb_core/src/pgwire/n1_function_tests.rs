//! Functions, names and what is made under them. Every answer is PostgreSQL
//! 18's.

use super::k1_function_tests::agree;

/// Dropped in a block and made again under its name, a temporary table is the
/// first one again after a rollback, with what `ON COMMIT` said of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_table_is_back_after_the_block_that_replaced_it() {
    agree(&[
        ("create temp table p(a int)", &[]),
        ("insert into p values (1)", &[]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int, c int) on commit drop", &[]),
        ("insert into p values (5, 6)", &[]),
        ("select * from p", &["5,6"]),
        ("rollback", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("savepoint s", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit delete rows", &[]),
        ("insert into p values (7)", &[]),
        ("rollback to s", &[]),
        ("select * from p", &["1"]),
        ("commit", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit drop", &[]),
        ("drop table p", &[]),
        ("create temp table p(d int) on commit delete rows", &[]),
        ("rollback", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("alter table p add column z int", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit drop", &[]),
        ("rollback", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int)", &[]),
        ("insert into p values (8)", &[]),
        ("commit", &[]),
        ("select * from p", &["8"]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit drop", &[]),
        ("commit", &[]),
        ("select * from p", &["!42P01"]),
    ])
    .await;
}

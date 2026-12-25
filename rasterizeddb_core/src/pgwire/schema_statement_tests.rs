//! Statements over the schema that were accepted without acting, or refused
//! where PostgreSQL takes them. Every answer is PostgreSQL 18's; a refusal is
//! compared by its code and as much of its message as is written here.

use super::r15_tempview_tests::in_order;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_is_dropped_by_its_own_name() {
    let left = "A select indexname from pg_indexes where tablename = 'ix' order by 1";
    in_order(&[""], &[
        ("A create table ix (a int, b int, c text)", ""),
        ("A create table ix2 (a int)", ""),
        ("A create view iv as select a from ix", ""),
        ("A create index on ix (a)", ""),
        ("A create index on ix (a)", ""),
        ("A create unique index on ix (a)", ""),
        ("A create index on ix (a) include (b)", ""),
        ("A create index \"MyIdx\" on ix (b)", ""),
        (left, "MyIdx / ix_a_b_idx / ix_a_idx / ix_a_idx1 / ix_a_idx2"),
        ("A drop index nosuch", "!42704 index \"nosuch\" does not exist"),
        ("A drop index \"IX_A_IDX\"", "!42704 index \"IX_A_IDX\" does not exist"),
        ("A drop index \"myidx\"", "!42704 index \"myidx\" does not exist"),
        ("A drop index ix_a_idx, nosuch", "!42704 index \"nosuch\" does not exist"),
        ("A drop index ix", "!42809 \"ix\" is not an index"),
        ("A drop index if exists iv", "!42809 \"iv\" is not an index"),
        ("A drop index if exists nosuch, ix_a_idx1", ""),
        (left, "MyIdx / ix_a_b_idx / ix_a_idx / ix_a_idx2"),
        ("A create index on ix (a)", ""),
        ("A drop index \"MyIdx\", IX_A_IDX, ix_a_idx1", ""),
        (left, "ix_a_b_idx / ix_a_idx2"),
        ("A create index on iv (a)", "!42809 cannot create index on relation \"iv\""),
        ("A create index ix2 on ix (a)", "!42P07 relation \"ix2\" already exists"),
        ("A alter index ix_a_idx2 rename to ix2", "!42P07 relation \"ix2\" already exists"),
        ("A alter index ix_a_idx2 rename to ix_a_b_idx", "!42P07 relation \"ix_a_b_idx\" already exists"),
        ("A alter index ix_a_idx2 rename to ix_u", ""),
        (left, "ix_a_b_idx / ix_u"),
    ])
    .await;
}

/// Two sessions could not each name an index of their own table alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_of_a_temporary_table_is_its_sessions() {
    in_order(&[""], &[
        ("A create table p (a int)", ""),
        ("A create index i on p (a)", ""),
        ("A create temp table t (a int)", ""),
        ("B create temp table t (a int)", ""),
        ("A create index i on t (a)", ""),
        ("B create index i on t (a)", ""),
        ("B create index i on t (a)", "!42P07 relation \"i\" already exists"),
        ("A alter index i rename to j", ""),
        ("A create index i on t (a)", ""),
        ("A drop index j", ""),
        ("A drop index j", "!42704 index \"j\" does not exist"),
        // The temporary table's first, then the permanent one's.
        ("A drop index i", ""),
        ("A select tablename from pg_indexes where indexname = 'i'", "p"),
        ("A drop index i", ""),
        ("A drop index i", "!42704 index \"i\" does not exist"),
        ("B drop index i", ""),
    ])
    .await;
}

//! An UPDATE or DELETE of many rows writes them a run at a time
//! (`row/table_rewrites.rs`). Each table here has a twin changed by statements
//! of few rows, which write them one by one, and has to end as it does: in
//! its rows, through its indexes, after a restart, and with a failure half-way.

use rclite::Arc;

use super::tests::{close, exec, exec_ok, ints, open, path_str, rows};
use crate::core::database::Database;
use crate::core::database::relation::Relation;

/// More than two runs.
const ROWS: i64 = 1300;
/// Rows a statement of the twin changes: too few for a run.
const FEW: i64 = 50;

async fn cells(db: &Arc<Database>, table: &str) -> Vec<Vec<Vec<u8>>> {
    rows(db, &format!("SELECT * FROM {table} ORDER BY id"))
        .await
        .iter()
        .map(|r| r.columns.iter().map(|c| c.data.into_slice().to_vec()).collect())
        .collect()
}

/// Two tables of the same rows, a NULL here and there and every 300th row
/// too long for a run, with an index on `g`.
async fn twins(db: &Arc<Database>) {
    for name in ["many", "few"] {
        exec_ok(db, &format!("CREATE TABLE {name} (id INT PRIMARY KEY, g INT, n NUMERIC(12,2), t TEXT)")).await;
        exec_ok(db, &format!("CREATE INDEX {name}_g ON {name} (g)")).await;
        for from in (1..=ROWS).step_by(100) {
            let values: Vec<String> = (from..(from + 100).min(ROWS + 1))
                .map(|id| {
                    let g = if id % 11 == 0 { "NULL".to_string() } else { (id % 40).to_string() };
                    let t = if id % 300 == 0 { "long ".repeat(5000) } else { format!("row {id}") };
                    format!("({id}, {g}, {id}.25, '{t}')")
                })
                .collect();
            exec_ok(db, &format!("INSERT INTO {name} (id, g, n, t) VALUES {}", values.join(", "))).await;
        }
    }
}

/// `sql`, whose table is `@`, on both; the twin's in ranges of its key.
async fn both(db: &Arc<Database>, sql: &str, condition: &str) {
    exec_ok(db, &format!("{} WHERE {condition}", sql.replace('@', "many"))).await;
    for from in (1..=ROWS).step_by(FEW as usize) {
        let range = format!("id >= {from} AND id < {}", from + FEW);
        exec_ok(db, &format!("{} WHERE {range} AND {condition}", sql.replace('@', "few"))).await;
    }
    same(db, sql).await;
}

async fn same(db: &Arc<Database>, what: &str) {
    let (many, few) = (cells(db, "many").await, cells(db, "few").await);
    assert_eq!(many.len(), few.len(), "{what}");
    for (many, few) in many.iter().zip(&few) {
        assert!(many == few, "{what}: row {:?} differs", many[0]);
    }
    for g in [0, 7, 39, 107] {
        let of = |name: &str| format!("SELECT id::bigint FROM {name} WHERE g = {g} ORDER BY id");
        assert_eq!(ints(db, &of("many")).await, ints(db, &of("few")).await, "{what}: g = {g}");
    }
    let one = |name: &str| format!("SELECT count(*) FROM {name} WHERE id = 777");
    assert_eq!(ints(db, &one("many")).await, ints(db, &one("few")).await, "{what}");
}

/// How many rows of `table` went into room other rows left.
fn reused(db: &Arc<Database>, table: &str) -> u64 {
    match db.relation(table) {
        Some(Relation::Plain(t)) => t.data().unwrap().free_space.reused_rows(),
        _ => panic!("{table} is not a plain table"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_of_rows_is_written_as_its_rows_one_by_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "write_runs").await;
    twins(&db).await;
    // A row alone is three records of the log; in a run, its stamp and its
    // share of two.
    let log = crate::core::wal::wal_for(&path_str(dir.path())).expect("the database's log");
    let logged = log.issued_through();
    exec_ok(&db, "UPDATE many SET t = t || ''").await;
    let logged = log.issued_through() - logged;
    assert!((ROWS as u64..2 * ROWS as u64).contains(&logged), "{logged} log records: the rows were written one by one");
    drop(log);
    both(&db, "UPDATE @ SET t = t || '!', g = g + 100", "id > 0").await;
    both(&db, "UPDATE @ SET n = NULL, t = 'short'", "id % 3 = 0").await;
    both(&db, "DELETE FROM @", "id % 4 = 1").await;
    // Into the room the versions before left.
    exec_ok(&db, "VACUUM many").await;
    exec_ok(&db, "VACUUM few").await;
    let before = reused(&db, "many");
    both(&db, "UPDATE @ SET t = t || '?', n = 7", "id % 2 = 0").await;
    assert!(reused(&db, "many") > before + 64, "no run went into the room");
    both(&db, "UPDATE @ SET g = 7, t = 'last'", "id > 0").await;
    let before = cells(&db, "many").await;
    close(db, dir.path());

    let db = open(dir.path(), "write_runs").await;
    same(&db, "after a restart").await;
    assert!(cells(&db, "many").await == before, "a restart changed the rows");
    close(db, dir.path());
}

/// A row that cannot be computed, after a run was written, fails the
/// statement: none of it stands, and the rows can be written again.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_after_a_run_leaves_every_row_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "write_runs_failure").await;
    twins(&db).await;
    let out = exec(&db, "UPDATE many SET t = t || 'x', g = 100 / (1200 - id) WHERE id > 0").await;
    assert_eq!(out.first(), Some(&3u8), "divided by zero");
    same(&db, "after the failure").await;
    both(&db, "UPDATE @ SET t = t || 'y'", "id > 0").await;
    close(db, dir.path());
}

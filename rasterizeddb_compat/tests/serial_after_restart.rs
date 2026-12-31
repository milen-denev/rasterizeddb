//! A `SERIAL` or identity column never hands out again an id a committed row
//! once held, across a restart: not after the row was deleted, nor after a
//! TRUNCATE. The counter was seeded from the rows still there, so 2000
//! inserts, a delete of the last ten and a restart gave 1991 again.
//!
//! Each test runs twice: with the clean stop's work done before the server
//! goes (`Database::seal_for_shutdown`), which must leave no gap, and
//! without it, as after a kill, which may leave one.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Executor, Row};

/// The most a crash may skip (`row::table::serials`, `MOST_BULK_STEP`).
const WIDEST_GAP: i64 = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    Clean,
    Killed,
}

/// A file-backed server over a folder of its own.
struct Site {
    root: PathBuf,
    stop: Stop,
    server: Option<TestServer>,
    pool: Option<sqlx::PgPool>,
}

impl Site {
    async fn start(name: &str, stop: Stop) -> Site {
        let root = std::env::temp_dir().join(format!("serial_after_restart_{name}_{stop:?}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let mut site = Site { root, stop, server: None, pool: None };
        site.open().await;
        site
    }

    async fn open(&mut self) {
        let server = TestServer::start_file_backed(&self.root.to_string_lossy()).await.expect("server");
        self.pool = Some(server.connect_sqlx().await.expect("connect"));
        self.server = Some(server);
    }

    async fn close(&mut self) {
        if let Some(pool) = self.pool.take() {
            pool.close().await;
        }
        let server = self.server.take().expect("a running server");
        if self.stop == Stop::Clean {
            let _ = server.database().seal_for_shutdown(Duration::from_secs(10)).await;
        } else {
            server.catalog().leave_as_killed();
        }
        drop(server);
    }

    async fn restart(&mut self) {
        self.close().await;
        self.open().await;
    }

    fn pool(&self) -> &sqlx::PgPool {
        self.pool.as_ref().expect("a running server")
    }

    async fn run(&self, sql: &str) {
        self.pool().execute(AssertSqlSafe(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn number(&self, sql: &str) -> i64 {
        sqlx::query(AssertSqlSafe(sql))
            .fetch_one(self.pool())
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .get(0)
    }

    /// The id the next row of `table` gets.
    async fn next(&self, table: &str) -> i64 {
        self.number(&format!("INSERT INTO {table} (v) VALUES (0) RETURNING id")).await
    }

    /// `got` follows `last`, the highest id handed out before a restart: at
    /// once after a clean stop, at most a gap later after a kill.
    fn follows(&self, got: i64, last: i64, what: &str) {
        match self.stop {
            Stop::Clean => assert_eq!(got, last + 1, "{what}, stopped cleanly"),
            Stop::Killed => {
                assert!(got > last, "{what}, killed: {got} was handed out before (up to {last})");
                assert!(got <= last + 1 + WIDEST_GAP, "{what}, killed: a gap from {last} to {got}");
            }
        }
    }

    async fn end(mut self) {
        self.close().await;
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn find(dir: &Path, file: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find(&path, file) {
                return Some(found);
            }
        } else if path.file_name().is_some_and(|n| n == file) {
            return Some(path);
        }
    }
    None
}

async fn deleted_rows(stop: Stop) {
    let mut site = Site::start("deleted", stop).await;
    site.run(
        "CREATE TABLE s (id BIGSERIAL PRIMARY KEY, v BIGINT); \
         CREATE TABLE i (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v BIGINT); \
         CREATE TABLE untouched (id BIGSERIAL PRIMARY KEY, v BIGINT)",
    )
    .await;
    site.run("INSERT INTO s (v) SELECT g FROM generate_series(1, 2000) AS g").await;
    site.run("DELETE FROM s WHERE id > 1990").await;
    for id in 1..=5 {
        assert_eq!(site.next("i").await, id);
    }
    site.run("DELETE FROM i").await;
    site.restart().await;

    if stop == Stop::Clean {
        // Read before any insert has seeded the counter.
        assert_eq!(site.number("SELECT last_value FROM s_id_seq").await, 2000);
    }
    let s = site.next("s").await;
    site.follows(s, 2000, "the last ten of 2000 deleted");
    let i = site.next("i").await;
    site.follows(i, 5, "every row of an identity table deleted");
    assert_eq!(site.next("untouched").await, 1, "a table never written");

    // Once more, over a record this run found and one it wrote.
    site.run("DELETE FROM s").await;
    site.run(&format!("DELETE FROM i WHERE id = {i}")).await;
    site.restart().await;
    let again = site.next("s").await;
    site.follows(again, s, "emptied after a restart");
    let again = site.next("i").await;
    site.follows(again, i, "the newest row deleted after a restart");
    // Moved off its id by an UPDATE, a row leaves it as a delete does.
    let top = site.next("s").await;
    site.run(&format!("UPDATE s SET id = 1 WHERE id = {top}")).await;
    // Untouched by the restarts between which nothing was written to it.
    site.restart().await;
    site.restart().await;
    let after = site.next("s").await;
    site.follows(after, top, "the newest row's id changed");
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ids_of_deleted_rows_are_not_given_out_again_after_a_clean_stop() {
    deleted_rows(Stop::Clean).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ids_of_deleted_rows_are_not_given_out_again_after_a_kill() {
    deleted_rows(Stop::Killed).await;
}

async fn truncated(stop: Stop) {
    let mut site = Site::start("truncated", stop).await;
    for table in ["kept", "again", "used", "undone", "undone_unused"] {
        site.run(&format!("CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, v BIGINT)")).await;
        site.run(&format!("INSERT INTO {table} (v) SELECT g FROM generate_series(1, 10) AS g")).await;
    }
    site.run("TRUNCATE kept").await;
    site.run("TRUNCATE again RESTART IDENTITY").await;
    site.run("TRUNCATE used RESTART IDENTITY").await;
    assert_eq!(site.next("used").await, 1);
    assert_eq!(site.next("used").await, 2);
    site.run("DELETE FROM used").await;
    for table in ["undone", "undone_unused"] {
        site.run(&format!("DELETE FROM {table} WHERE id > 5")).await;
        let mut tx = site.pool().begin().await.expect("begin");
        tx.execute(AssertSqlSafe(format!("TRUNCATE {table} RESTART IDENTITY"))).await.expect("truncate");
        let first: i64 = sqlx::query(AssertSqlSafe(format!("INSERT INTO {table} (v) VALUES (0) RETURNING id")))
            .fetch_one(&mut *tx)
            .await
            .expect("insert in the block")
            .get(0);
        assert_eq!(first, 1);
        tx.rollback().await.expect("rollback");
    }
    // Not 2, nor 6: PostgreSQL's sequence is where it was.
    assert_eq!(site.next("undone").await, 11);
    site.run("DELETE FROM undone WHERE id = 11").await;
    site.restart().await;

    let kept = site.next("kept").await;
    site.follows(kept, 10, "TRUNCATE");
    assert_eq!(site.next("again").await, 1, "TRUNCATE RESTART IDENTITY, {stop:?}");
    let used = site.next("used").await;
    site.follows(used, 2, "TRUNCATE RESTART IDENTITY, then two rows");
    let undone = site.next("undone").await;
    site.follows(undone, 11, "a rolled back RESTART IDENTITY, then a row");
    let undone = site.next("undone_unused").await;
    site.follows(undone, 10, "a rolled back RESTART IDENTITY");
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn truncate_restarts_ids_only_when_told_across_a_clean_stop() {
    truncated(Stop::Clean).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn truncate_restarts_ids_only_when_told_across_a_kill() {
    truncated(Stop::Killed).await;
}

async fn changed(stop: Stop) {
    let mut site = Site::start("changed", stop).await;
    for table in ["a", "col", "retyped", "gone", "undone"] {
        site.run(&format!("CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, v BIGINT)")).await;
        site.run(&format!("INSERT INTO {table} (v) SELECT g FROM generate_series(1, 10) AS g")).await;
        site.run(&format!("DELETE FROM {table} WHERE id > 5")).await;
    }
    site.run("ALTER TABLE a RENAME TO b").await;
    site.run("ALTER TABLE col RENAME COLUMN id TO nr").await;
    // Every row written again, into new files.
    site.run("ALTER TABLE retyped ALTER COLUMN v TYPE TEXT").await;
    site.run("DROP TABLE gone").await;
    site.run("CREATE TABLE gone (id BIGSERIAL PRIMARY KEY, v BIGINT)").await;
    let mut tx = site.pool().begin().await.expect("begin");
    tx.execute("ALTER TABLE undone RENAME TO done").await.expect("rename");
    tx.execute("INSERT INTO done (v) VALUES (0)").await.expect("insert");
    tx.rollback().await.expect("rollback");
    site.restart().await;

    let b = site.next("b").await;
    site.follows(b, 10, "a renamed table");
    let col = site.number("INSERT INTO col (v) VALUES (0) RETURNING nr").await;
    site.follows(col, 10, "a renamed column");
    let retyped = site.number("INSERT INTO retyped (v) VALUES ('x') RETURNING id").await;
    site.follows(retyped, 10, "a rewritten table");
    assert_eq!(site.next("gone").await, 1, "a table dropped and created again");
    // The rolled back row's own value may or may not be passed over.
    let undone = site.next("undone").await;
    assert!(undone > 10 && undone <= 12 + WIDEST_GAP, "a rolled back rename: {undone}");
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_rewritten_or_recreated_table_keeps_its_own_count_across_a_clean_stop() {
    changed(Stop::Clean).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_rewritten_or_recreated_table_keeps_its_own_count_across_a_kill() {
    changed(Stop::Killed).await;
}

async fn placed(stop: Stop) {
    let mut site = Site::start("placed", stop).await;
    site.run("CREATE TABLE p (id BIGSERIAL PRIMARY KEY, v BIGINT)").await;
    assert_eq!(site.next("p").await, 1);
    // Up, then down below what a deleted row held.
    site.number("SELECT setval('p_id_seq', 50)").await;
    assert_eq!(site.next("p").await, 51);
    site.run("DELETE FROM p WHERE id = 51").await;
    site.number("SELECT setval('p_id_seq', 10)").await;
    assert_eq!(site.next("p").await, 11);
    site.run("DELETE FROM p WHERE id = 11").await;
    site.restart().await;

    // A bare nextval comes before any insert has seeded the counter.
    let drawn = site.number("SELECT nextval('p_id_seq')").await;
    site.follows(drawn, 11, "nextval after setval");
    assert_eq!(site.next("p").await, drawn + 1);
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_setval_and_a_bare_nextval_hold_across_a_clean_stop() {
    placed(Stop::Clean).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_setval_and_a_bare_nextval_hold_across_a_kill() {
    placed(Stop::Killed).await;
}

/// A column-only table's rows are in its row groups, which the seeding read
/// did not look at: its ids started again at 1 after every restart, over rows
/// that held them.
async fn column_only(stop: Stop) {
    let mut site = Site::start("column_only", stop).await;
    site.run("CREATE TABLE c (id BIGSERIAL, v BIGINT) USING column_only").await;
    site.run("INSERT INTO c (v) SELECT g FROM generate_series(1, 5000) AS g").await;
    site.restart().await;
    site.run("INSERT INTO c (v) SELECT 0").await;
    let first = site.number("SELECT max(id) FROM c").await;
    site.follows(first, 5000, "a column-only table");
    assert_eq!(site.number("SELECT count(DISTINCT id) FROM c").await, 5001);
    site.run("DELETE FROM c").await;
    site.restart().await;
    let next = site.next("c").await;
    site.follows(next, first, "a column-only table emptied");

    // As an older build left it: no record, so its rows alone say. Opened
    // once more first, which empties the log: replayed, it would write the
    // record again.
    site.restart().await;
    site.close().await;
    let file = find(&site.root, "c_seq.db").expect("c_seq.db");
    let bytes = std::fs::read(&file).expect("read");
    std::fs::write(&file, &bytes[..8]).expect("cut");
    site.open().await;
    let after = site.next("c").await;
    assert_eq!(after, next + 1, "seeded from the rows of a column-only table");
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_goes_on_counting_after_a_clean_stop() {
    column_only(Stop::Clean).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_goes_on_counting_after_a_kill() {
    column_only(Stop::Killed).await;
}

/// A folder an older build wrote has eight bytes in `_seq.db` and no record:
/// it opens as it is, and its first delete, or update, looks at the rows
/// before they go.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_a_record_learns_its_count_from_its_first_delete() {
    let mut site = Site::start("older", Stop::Clean).await;
    site.run("CREATE TABLE old (id BIGSERIAL PRIMARY KEY, v BIGINT)").await;
    site.run("INSERT INTO old (v) SELECT g FROM generate_series(1, 10) AS g").await;
    site.run("CREATE TABLE moved (id BIGSERIAL PRIMARY KEY, v BIGINT)").await;
    site.run("INSERT INTO moved (v) SELECT g FROM generate_series(1, 10) AS g").await;
    // Opened once more, which empties the log: replayed, it would write the
    // records again.
    site.restart().await;
    site.close().await;
    for name in ["old_seq.db", "moved_seq.db"] {
        let file = find(&site.root, name).expect(name);
        let bytes = std::fs::read(&file).expect("read");
        assert!(bytes.len() > 8, "no record behind the row-id reservation of {name}");
        std::fs::write(&file, &bytes[..8]).expect("cut");
    }
    site.stop = Stop::Killed;
    site.open().await;
    assert_eq!(site.number("SELECT count(*) FROM old").await, 10);
    site.run("DELETE FROM old WHERE id > 5").await;
    site.run("UPDATE moved SET id = 0 WHERE id = 10").await;
    site.restart().await;
    let next = site.next("moved").await;
    site.follows(next, 10, "the newest id of an older build changed");
    let next = site.next("old").await;
    site.follows(next, 10, "rows of an older build deleted");
    site.end().await;
}

/// The first insert after a restart, while another session holds a sibling
/// partition: the ids that partition has are not handed out again. It is
/// passed over for its lock, and what it recorded of its ids is read instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_locked_partition_still_says_which_ids_it_has() {
    let mut site = Site::start("locked_sibling", Stop::Killed).await;
    site.run(
        "CREATE TABLE ls (id INT GENERATED ALWAYS AS IDENTITY, k INT) PARTITION BY LIST (k); \
         CREATE TABLE ls_a PARTITION OF ls FOR VALUES IN (1); \
         CREATE TABLE ls_b PARTITION OF ls FOR VALUES IN (2)",
    )
    .await;
    site.run("INSERT INTO ls (k) VALUES (1), (1), (1)").await;
    site.run("INSERT INTO ls (k) SELECT 2 FROM generate_series(1, 500)").await;
    site.restart().await;
    let mut other = site.pool().begin().await.expect("begin");
    other.execute("LOCK TABLE ls_b IN ACCESS EXCLUSIVE MODE").await.expect("lock");
    let mut last = 503;
    for _ in 0..3 {
        let id = site.number("INSERT INTO ls_a (k) VALUES (1) RETURNING id::bigint").await;
        assert!(id > last, "{id} was handed out before (up to {last})");
        last = id;
    }
    other.rollback().await.expect("rollback");
    assert_eq!(site.number("SELECT count(*) - count(DISTINCT id) FROM ls").await, 0);
    site.end().await;
}

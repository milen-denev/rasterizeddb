//! The `SERIAL` and identity counters of column-only tables go on after a
//! restart. The read that seeds a counter was refused by a column-only table,
//! whose rows are in its row groups, and the refusal only logged: ids started
//! again at 1 over rows that held them, silently, as such a table has no key.
//!
//! Each runs after a clean stop (`Database::seal_for_shutdown`) and, without
//! it, as after a kill.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Executor, Row};

/// A file-backed server over a folder of its own.
struct Site {
    root: PathBuf,
    clean: bool,
    open: Option<(TestServer, sqlx::PgPool)>,
}

impl Site {
    async fn start(name: &str, clean: bool) -> Site {
        let root = std::env::temp_dir().join(format!("column_only_serials_{name}_{clean}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let mut site = Site { root, clean, open: None };
        site.open().await;
        site
    }

    async fn open(&mut self) {
        let server = TestServer::start_file_backed(&self.root.to_string_lossy()).await.expect("server");
        let pool = server.connect_sqlx().await.expect("connect");
        self.open = Some((server, pool));
    }

    async fn close(&mut self) {
        let (server, pool) = self.open.take().expect("a running server");
        pool.close().await;
        if self.clean {
            let _ = server.database().seal_for_shutdown(Duration::from_secs(10)).await;
        } else {
            server.catalog().leave_as_killed();
        }
    }

    async fn restart(&mut self) {
        self.close().await;
        self.open().await;
    }

    fn pool(&self) -> &sqlx::PgPool {
        &self.open.as_ref().expect("a running server").1
    }

    async fn run(&self, sql: &str) {
        self.pool().execute(AssertSqlSafe(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn number(&self, sql: &str) -> i64 {
        sqlx::query(AssertSqlSafe(sql)).fetch_one(self.pool()).await.unwrap_or_else(|e| panic!("{sql}: {e}")).get(0)
    }

    /// `table` holds `rows` rows, each with an id of its own.
    async fn distinct(&self, table: &str, rows: i64) {
        assert_eq!(self.number(&format!("SELECT count(*) FROM {table}")).await, rows, "rows of {table}, clean {}", self.clean);
        let ids = self.number(&format!("SELECT count(DISTINCT id) FROM {table}")).await;
        assert_eq!(ids, rows, "ids repeated in {table}, clean {}", self.clean);
    }

    /// The highest number handed out is `exact` after clean stops. A kill
    /// may skip the numbers recorded ahead of use (at most 8192 at a time),
    /// and repeats none.
    async fn highest(&self, sql: &str, exact: i64, restarts: i64) {
        let highest = self.number(sql).await;
        if self.clean {
            assert_eq!(highest, exact, "{sql}");
        } else {
            assert!((exact..=exact + restarts * 8192).contains(&highest), "{sql}: {highest}, not from {exact} on");
        }
    }

    async fn end(mut self) {
        self.close().await;
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// The files of `table`'s row groups: their list, which is empty while all
/// its rows wait.
fn group_list(dir: &Path, table: &str) -> Option<PathBuf> {
    let wanted = format!("{table}_schema_COLMAN.db");
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = group_list(&path, table) {
                return Some(found);
            }
        } else if path.file_name().is_some_and(|n| n == wanted.as_str()) && path.metadata().is_ok_and(|m| m.len() > 0) {
            return Some(path);
        }
    }
    None
}

const ROWS: &str = "(v) SELECT g::int FROM generate_series(1, 20) AS g";

async fn goes_on(clean: bool) {
    let mut site = Site::start("goes_on", clean).await;
    // The table, how it is made and filled, and the rows it then holds.
    let tables: [(&str, String, i64); 9] = [
        ("waiting", format!("CREATE TABLE waiting (id BIGSERIAL, v INT) USING column_only; INSERT INTO waiting {ROWS}"), 20),
        (
            "grouped",
            "CREATE TABLE grouped (id SERIAL, v INT) USING column_only; \
             INSERT INTO grouped (v) SELECT g::int FROM generate_series(1, 5000) AS g"
                .into(),
            5000,
        ),
        ("small", format!("CREATE TABLE small (id SMALLSERIAL, v INT) USING column_only; INSERT INTO small {ROWS}"), 20),
        (
            "ident",
            format!("CREATE TABLE ident (id BIGINT GENERATED ALWAYS AS IDENTITY, v INT) USING column_only; INSERT INTO ident {ROWS}"),
            20,
        ),
        (
            "named",
            format!("CREATE SEQUENCE up; CREATE TABLE named (id BIGINT DEFAULT nextval('up'), v INT) USING column_only; INSERT INTO named {ROWS}"),
            20,
        ),
        (
            "falling",
            format!(
                "CREATE SEQUENCE down INCREMENT BY -1; \
                 CREATE TABLE falling (id BIGINT DEFAULT nextval('down'), v INT) USING column_only; INSERT INTO falling {ROWS}"
            ),
            20,
        ),
        (
            "topless",
            format!(
                "CREATE TABLE topless (id BIGSERIAL, v INT) USING column_only; INSERT INTO topless {ROWS}; \
                 DELETE FROM topless WHERE v > 15"
            ),
            15,
        ),
        (
            "turned",
            format!("CREATE TABLE turned (id BIGSERIAL, v INT); INSERT INTO turned {ROWS}; ALTER TABLE turned SET ACCESS METHOD column_only"),
            20,
        ),
        (
            "aged",
            "CREATE ANALYTICS TABLE aged (ts TIMESTAMPTZ NOT NULL DEFAULT '2026-01-05', id BIGSERIAL, v INT) \
             WITH (partition_interval = '1 month', column_only_after = '0'); \
             INSERT INTO aged (ts, v) SELECT '2026-01-01'::timestamptz + g * interval '1 day', g::int FROM generate_series(1, 60) AS g"
                .into(),
            60,
        ),
    ];
    for (_, sql, _) in &tables {
        for statement in sql.split("; ") {
            site.run(statement).await;
        }
    }
    assert!(group_list(&site.root, "grouped").is_some(), "no row group was written: only waiting rows are tested");

    for round in 1..=2 {
        site.restart().await;
        for (table, _, rows) in &tables {
            site.run(&format!("INSERT INTO {table} (v) VALUES (100), (101), (102)")).await;
            site.distinct(table, rows + 3 * round).await;
        }
    }
    // Upwards from the highest id there, not from somewhere far above it.
    site.highest("SELECT max(id)::bigint FROM grouped", 5006, 2).await;
    site.highest("SELECT max(id) FROM waiting", 26, 2).await;
    site.highest("SELECT max(id) FROM turned", 26, 2).await;
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ids_go_on_after_a_clean_stop() {
    goes_on(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ids_go_on_after_a_kill() {
    goes_on(false).await;
}

/// The first insert after a restart, in a transaction that has deleted the
/// rows and is rolled back: they are there again, and their ids with them.
/// And one that wrote ids of its own first, which the counter passes over no
/// more than an ordinary table's does.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_that_seeds_the_counter_sees_past_its_own_changes() {
    let mut site = Site::start("own_changes", false).await;
    for table in ["undone", "chosen"] {
        site.run(&format!("CREATE TABLE {table} (id BIGSERIAL, v INT) USING column_only")).await;
        site.run(&format!("INSERT INTO {table} {ROWS}")).await;
    }
    site.restart().await;
    let mut tx = site.pool().begin().await.expect("begin");
    for sql in ["DELETE FROM undone", "INSERT INTO undone (v) VALUES (1)"] {
        tx.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    tx.rollback().await.expect("rollback");
    site.run("INSERT INTO undone (v) VALUES (2), (3)").await;
    site.distinct("undone", 22).await;

    let mut tx = site.pool().begin().await.expect("begin");
    for sql in ["INSERT INTO chosen (id, v) VALUES (31, 0), (32, 0)", "INSERT INTO chosen (v) VALUES (1), (2)"] {
        tx.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    tx.commit().await.expect("commit");
    site.distinct("chosen", 24).await;

    // A restart asked for still starts at 1.
    site.run("TRUNCATE undone RESTART IDENTITY").await;
    site.run("INSERT INTO undone (v) VALUES (1)").await;
    assert_eq!(site.number("SELECT max(id) FROM undone").await, 1);
    site.end().await;
}

/// A table whose row groups cannot be read takes no row: its ids are not
/// known, and starting at 1 would repeat them.
#[tokio::test(flavor = "multi_thread")]
async fn an_insert_fails_when_the_ids_cannot_be_read() {
    let mut site = Site::start("unread", true).await;
    site.run("CREATE TABLE lost (id BIGSERIAL, v INT) USING column_only").await;
    // Twice: a damaged record with none behind it is a write a crash cut
    // short, and is passed over.
    for _ in 0..2 {
        site.run("INSERT INTO lost (v) SELECT g::int FROM generate_series(1, 5000) AS g").await;
    }
    site.close().await;
    let list = group_list(&site.root, "lost").expect("the list of row groups");
    let mut bytes = std::fs::read(&list).expect("read");
    bytes[..8].fill(0xFF);
    std::fs::write(&list, &bytes).expect("damage");
    site.open().await;
    let refused = site.pool().execute("INSERT INTO lost (v) VALUES (1)").await.expect_err("an insert with no known id");
    assert!(refused.to_string().contains("to seed its sequences"), "{refused}");
    site.end().await;
}

/// The partitions of a `PARTITION BY` table number their rows from one
/// counter, before a restart and after it, whichever partition the first row
/// then goes to: a restart took the counter from that one partition's rows.
async fn partitions_count_on(clean: bool) {
    let mut site = Site::start("partitions", clean).await;
    let kinds = ["BIGSERIAL", "SERIAL"];
    for (i, kind) in kinds.iter().enumerate() {
        site.run(&format!("CREATE TABLE p{i} (k INT NOT NULL, id {kind}, v INT) PARTITION BY RANGE (k)")).await;
        site.run(&format!("CREATE TABLE p{i}a PARTITION OF p{i} FOR VALUES FROM (0) TO (10)")).await;
        site.run(&format!("CREATE TABLE p{i}b PARTITION OF p{i} FOR VALUES FROM (10) TO (100)")).await;
        site.run(&format!("INSERT INTO p{i} (k, v) SELECT g::int, 0 FROM generate_series(1, 50) AS g")).await;
        site.distinct(&format!("p{i}"), 50).await;
    }
    // An identity column's partitions can be made and written.
    site.run("CREATE TABLE ident (k INT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY) PARTITION BY LIST (k)").await;
    site.run("CREATE TABLE ident1 PARTITION OF ident FOR VALUES IN (1)").await;
    site.run("INSERT INTO ident (k) VALUES (1), (1)").await;
    site.distinct("ident", 2).await;
    // Partitioned by the counter itself.
    site.run("CREATE TABLE own (id BIGSERIAL PRIMARY KEY, v INT) PARTITION BY RANGE (id)").await;
    site.run("CREATE TABLE own1 PARTITION OF own FOR VALUES FROM (0) TO (30)").await;
    site.run("CREATE TABLE own2 PARTITION OF own FOR VALUES FROM (30) TO (100000)").await;
    site.run("INSERT INTO own (v) SELECT g::int FROM generate_series(1, 50) AS g").await;
    site.run("CREATE TABLE plain (id BIGSERIAL PRIMARY KEY, v INT)").await;
    site.run("INSERT INTO plain (v) SELECT g::int FROM generate_series(1, 50) AS g").await;
    for round in 1..=2 {
        site.restart().await;
        for i in 0..kinds.len() {
            site.run(&format!("INSERT INTO p{i} (k, v) VALUES (1, 1), (50, 1)")).await;
            site.distinct(&format!("p{i}"), 50 + 2 * round).await;
            site.highest(&format!("SELECT max(id)::bigint FROM p{i}"), 50 + 2 * round, round).await;
        }
        site.run("INSERT INTO own (v) VALUES (1)").await;
        site.highest("SELECT max(id) FROM own", 50 + round, round).await;
        site.highest("SELECT nextval('plain_id_seq')", 50 + 2 * round - 1, round).await;
        site.run("INSERT INTO plain (v) VALUES (1)").await;
        site.highest("SELECT max(id) FROM plain", 50 + 2 * round, round).await;
    }
    // Two sessions that each refill a partition they emptied wait for neither
    // of the other's, and what follows them counts on.
    site.restart().await;
    let mut one = site.pool().begin().await.expect("begin");
    let mut two = site.pool().begin().await.expect("begin");
    one.execute("SET LOCAL lock_timeout = '5s'; TRUNCATE p1a").await.expect("truncate");
    two.execute("SET LOCAL lock_timeout = '5s'; TRUNCATE p1b").await.expect("truncate");
    one.execute("INSERT INTO p1a (k, v) VALUES (1, 1)").await.expect("the first refill");
    two.execute("INSERT INTO p1b (k, v) VALUES (50, 1)").await.expect("the second refill");
    one.commit().await.expect("commit");
    two.commit().await.expect("commit");
    site.run("INSERT INTO p1 (k, v) VALUES (1, 1), (50, 1)").await;
    site.distinct("p1", 4).await;
    // The first insert after a restart keeps no lock on the partitions it
    // only read.
    site.restart().await;
    let mut tx = site.pool().begin().await.expect("begin");
    tx.execute("INSERT INTO p0a (k, v) VALUES (1, 1)").await.expect("insert");
    let mut other = site.pool().acquire().await.expect("connection");
    other.execute("SET lock_timeout = '5s'").await.expect("set");
    other.execute("ALTER TABLE p0b ADD CONSTRAINT above CHECK (k >= 0)").await.expect("a DDL on a partition only read");
    tx.commit().await.expect("commit");
    drop(other);
    site.distinct("p0", 55).await;
    // A `setval` is the last word.
    site.restart().await;
    site.number("SELECT setval('plain_id_seq', 200)").await;
    site.run("INSERT INTO plain (v) VALUES (1)").await;
    assert_eq!(site.number("SELECT max(id) FROM plain").await, 201);
    site.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partitions_count_on_after_a_clean_stop() {
    partitions_count_on(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partitions_count_on_after_a_kill() {
    partitions_count_on(false).await;
}

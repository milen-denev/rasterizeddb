//! `rdb_verify_table('t')` and `rdb_verify_database()`: reading a table back
//! whole and checking that what serves queries agrees with it, PostgreSQL's
//! `amcheck` for this engine.
//!
//! Two checks per table, each one already trusted on its own:
//!
//! - **Every visible row decodes, every column.** One aggregate statement over
//!   the table that turns each live column of each row into text and adds up
//!   the lengths, so the engine has to read and decode every value. It
//!   streams; nothing is held per row. A value that cannot be decoded fails
//!   the statement, and the failure is the finding. `COUNT(*)` beside it gives
//!   the row count the decode covered.
//! - **Indexes and the filter against the rows** ([`Database::index_check`],
//!   `rdb_index_check`): every visible row's key must be listed in every
//!   index, and its values must keep it a candidate in the filter. A mismatch
//!   there is a query that would miss a row; the check rebuilds in place and
//!   says so.
//!
//! Neither changes data. Both take ACCESS SHARE, so they run beside reads and
//! writes; a write that overlaps the index check makes it report "abandoned"
//! rather than guess.
//!
//! What is not covered, said here so nobody reads more into a clean result:
//! table data files carry no per-page checksum, so a byte flipped inside a
//! value that still decodes to a valid value of its type is not found; and a
//! row that is gone without trace is not either (nothing records it). The
//! write-ahead log's records are CRC'd and checked at every open.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;

/// One table's verdict.
#[derive(Debug, Clone, Default)]
pub struct TableVerdict {
    pub table: String,
    /// Rows the decode pass read, every column of each.
    pub rows_decoded: u64,
    /// Columns decoded per row.
    pub columns: usize,
    /// `rdb_index_check`'s one-line result.
    pub index_result: String,
    /// The row checksums' one-line result (`core::row_checksums`).
    pub checksum_result: String,
    /// What is wrong, one line each; empty when nothing is.
    pub problems: Vec<String>,
    /// Remarks that are not problems (what was not compared, and why).
    pub notes: Vec<String>,
}

impl TableVerdict {
    pub fn ok(&self) -> bool {
        self.problems.is_empty()
    }

    pub fn result(&self) -> String {
        if self.problems.is_empty() {
            "ok".to_string()
        } else {
            format!("FAILED: {}", self.problems.join("; "))
        }
    }
}

/// The columns of a verify row, as `run_verify` sends them and the describe
/// arm announces them.
pub const COLUMNS: [&str; 6] = ["table", "rows_decoded", "columns", "indexes", "checksums", "result"];

/// Verifies `name`. `block` is the caller's open transaction, if any.
pub async fn verify_table(database: &Arc<Database>, name: &str, block: Option<TxId>) -> TableVerdict {
    let mut verdict = TableVerdict {
        table: name.to_string(),
        ..TableVerdict::default()
    };
    let Some(columns) = crate::replication::check::live_columns(database, name) else {
        verdict.problems.push("no such table".to_string());
        return verdict;
    };
    verdict.columns = columns.len();

    // Decode pass.
    let mut select = String::from("SELECT COUNT(*)");
    for (column, _) in &columns {
        // Named as `REPLICATION CHECK` names them: identifiers here are
        // not case-folded, so the stored name is the one to send.
        select.push_str(&format!(", SUM(LENGTH(CAST({column} AS TEXT)))"));
    }
    select.push_str(&format!(" FROM {name}"));
    match crate::replication::check::query(database, &select).await {
        Ok(rows) => {
            verdict.rows_decoded = rows
                .first()
                .and_then(|row| row.columns.first())
                .map(|column| {
                    let bytes = column.data.into_slice();
                    let mut word = [0u8; 8];
                    let n = bytes.len().min(8);
                    word[..n].copy_from_slice(&bytes[..n]);
                    u64::from_le_bytes(word)
                })
                .unwrap_or(0);
        }
        Err(e) => verdict.problems.push(format!("reading every value back failed: {e}")),
    }

    // Indexes and filter against the rows.
    use crate::core::database::index_checkpoint::CheckRefusal;
    match database.index_check(name, block).await {
        Ok(report) => {
            verdict.index_result = report.result();
            for checked in &report.checked {
                match &checked.outcome {
                    crate::core::index_store::audit::Outcome::Mismatch { findings, rebuilt } => {
                        verdict.problems.push(format!(
                            "{}: {} index entr(ies) and {} filter value(s) missing for visible rows{}",
                            checked.name,
                            findings.missing_entries,
                            findings.filter_misses,
                            if *rebuilt { "; rebuilt in place" } else { "; the rebuild did not finish" }
                        ));
                        for e in &findings.examples {
                            verdict.notes.push(format!("{}: {e}", checked.name));
                        }
                    }
                    crate::core::index_store::audit::Outcome::Clean(findings) => {
                        if findings.unreadable > 0 {
                            verdict
                                .problems
                                .push(format!("{}: {} row(s) could not be read", checked.name, findings.unreadable));
                        }
                        for s in &findings.skipped {
                            verdict.notes.push(format!("{}: not compared: {s}", checked.name));
                        }
                    }
                    crate::core::index_store::audit::Outcome::Abandoned(why) => {
                        verdict.notes.push(format!("{}: index check abandoned: {why}", checked.name));
                    }
                }
            }
        }
        Err(CheckRefusal::NotFound(e)) | Err(CheckRefusal::NotATable(e)) | Err(CheckRefusal::Other(e)) => {
            verdict.problems.push(format!("index check: {e}"));
        }
    }
    // Row checksums, where the table keeps them.
    match database.checksum_check(name, block).await {
        Ok(reports) => {
            let (mut enabled, mut matched, mut unchecked, mut bad, mut unreadable) = (false, 0, 0, 0, 0);
            for (label, r) in &reports {
                enabled |= r.enabled;
                matched += r.matched;
                unchecked += r.unchecked;
                bad += r.mismatched;
                unreadable += r.unreadable;
                for e in &r.examples {
                    verdict.notes.push(format!("{label}: {e}"));
                }
            }
            verdict.checksum_result = if !enabled {
                "not kept".to_string()
            } else {
                format!("{matched} matched, {unchecked} unchecked, {bad} mismatched")
            };
            if bad > 0 {
                verdict
                    .problems
                    .push(format!("{bad} row(s) differ from the bytes written (checksum mismatch): the data file is damaged"));
            }
            if unreadable > 0 {
                verdict.problems.push(format!("{unreadable} row(s) could not be read for their checksum"));
            }
        }
        Err(CheckRefusal::NotFound(e)) | Err(CheckRefusal::NotATable(e)) | Err(CheckRefusal::Other(e)) => {
            verdict.checksum_result = format!("not checked: {e}");
        }
    }
    verdict
}

/// Every table a client made in `database`, in name order.
pub async fn verify_database(database: &Arc<Database>, block: Option<TxId>) -> Vec<TableVerdict> {
    let mut names: Vec<String> = database
        .relation_names()
        .into_iter()
        .filter(|name| !name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX))
        .collect();
    names.sort();
    names.dedup();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        out.push(verify_table(database, &name, block).await);
    }
    out
}

/// Opens the database directory `dir` (a restored copy nobody else holds),
/// verifies every table, then closes it and removes the directory, as
/// `DROP DATABASE` tears one down. `VERIFY BACKUP`'s second half.
pub async fn verify_scratch_directory(dir: &std::path::Path) -> Result<Vec<TableVerdict>, String> {
    let key = dir.to_string_lossy().to_string();
    let opened = crate::core::database::Database::try_new_named(&key, false, "__rdb_verify_backup").await;
    let result = match opened {
        Ok(database) => {
            let database = Arc::new(database);
            let id = database.id;
            let verdicts = verify_database(&database, None).await;
            database.stop_replication();
            drop(database);
            crate::core::rql::sequence::forget_database(id);
            Ok(verdicts)
        }
        Err(e) => Err(format!("the restored copy would not open: {e}")),
    };
    // Process-wide records keyed by the directory go before it does.
    let _ = crate::core::wal::remove_for(&key);
    crate::core::storage_providers::file_sync::forget_directory_failure(&key);
    wait_released(dir).await;
    crate::core::database::catalog::remove_eventually(dir);
    result
}

/// Waits (up to five seconds) until this process holds no file under `dir`
/// open: a database just let go closes its files from its own tasks.
async fn wait_released(dir: &std::path::Path) {
    #[cfg(target_os = "linux")]
    {
        let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        for _ in 0..50 {
            let open = std::fs::read_dir("/proc/self/fd").ok().is_some_and(|entries| {
                entries
                    .flatten()
                    .any(|e| std::fs::read_link(e.path()).is_ok_and(|t| t.starts_with(&dir)))
            });
            if !open {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = dir;
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn run(database: &Arc<Database>, sql: &str) {
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
        let r = crate::core::rql::executor::execute(purpose, database.clone()).await;
        assert_ne!(r.first(), Some(&3), "`{sql}`: {}", String::from_utf8_lossy(&r[1..]));
    }

    async fn on_disk(dir: &std::path::Path) -> Arc<Database> {
        Arc::new(Database::try_new_named(&dir.to_string_lossy(), false, "verify_t").await.unwrap())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_healthy_table_reads_back_whole_and_its_index_agrees() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path()).await;
        run(&db, "CREATE TABLE vt (id INT PRIMARY KEY, a INT, s TEXT, c NUMERIC(10,2), d DATE)").await;
        run(&db, "CREATE INDEX vt_a ON vt (a)").await;
        for i in 0..40 {
            let s = if i % 7 == 0 { "NULL".to_string() } else { format!("'s{i}'") };
            run(&db, &format!("INSERT INTO vt (id, a, s, c, d) VALUES ({i}, {}, {s}, {i}.25, '2024-01-{:02}')", i % 5, 1 + i % 28)).await;
        }
        let v = verify_table(&db, "vt", None).await;
        assert!(v.ok(), "{:?}", v);
        assert_eq!(v.rows_decoded, 40);
        assert_eq!(v.columns, 5);
        assert!(!v.index_result.is_empty());

        let all = verify_database(&db, None).await;
        assert!(all.iter().any(|t| t.table == "vt" && t.ok()), "{all:?}");
    }

    async fn checksummed(dir: &std::path::Path) -> Arc<Database> {
        crate::core::row_checksums::TEST_DIRS.lock().push(dir.to_path_buf());
        on_disk(dir).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_checksummed_table_matches_through_inserts_updates_and_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let db = checksummed(dir.path()).await;
        run(&db, "CREATE TABLE ck (id INT PRIMARY KEY, n INT, s TEXT)").await;
        assert!(dir.path().join("ck_crc.db").is_file(), "a new table under checksums gets its file");
        for i in 0..30 {
            run(&db, &format!("INSERT INTO ck (id, n, s) VALUES ({i}, {i}, 'row {i}')")).await;
        }
        run(&db, "UPDATE ck SET n = n + 100 WHERE id < 10").await;
        run(&db, "UPDATE ck SET s = 'a much longer value that relocates the row' WHERE id = 20").await;
        run(&db, "DELETE FROM ck WHERE id >= 25").await;
        let v = verify_table(&db, "ck", None).await;
        assert!(v.ok(), "{v:?}");
        assert!(v.checksum_result.starts_with("25 matched, 0 unchecked, 0 mismatched"), "{}", v.checksum_result);
        run(&db, "VACUUM FULL ck").await;
        let v = verify_table(&db, "ck", None).await;
        assert!(v.ok(), "{v:?}");
        assert!(v.checksum_result.starts_with("25 matched, 0 unchecked, 0 mismatched"), "after compaction: {}", v.checksum_result);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_that_no_longer_matches_its_checksum_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let db = checksummed(dir.path()).await;
        run(&db, "CREATE TABLE ck (id INT PRIMARY KEY, s TEXT)").await;
        run(&db, "INSERT INTO ck (id, s) VALUES (1, 'one'), (2, 'two')").await;
        // Forge slot 0's entry: same row, another CRC, as damage to the
        // row's bytes would look.
        let path = dir.path().join("ck_crc.db");
        let mut bytes = std::fs::read(&path).unwrap();
        let entry = crate::core::row_checksums::Entry::decode(&bytes[..16]).expect("slot 0 has an entry");
        bytes[..16].copy_from_slice(&crate::core::row_checksums::Entry { crc: entry.crc ^ 1, ..entry }.encode());
        std::fs::write(&path, &bytes).unwrap();
        let v = verify_table(&db, "ck", None).await;
        assert!(!v.ok(), "{v:?}");
        assert!(v.result().contains("checksum mismatch"), "{}", v.result());
        assert!(v.checksum_result.contains("1 mismatched"), "{}", v.checksum_result);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_flipped_byte_in_the_rows_file_is_found_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = checksummed(dir.path()).await;
            run(&db, "CREATE TABLE ck (id INT PRIMARY KEY, s TEXT)").await;
            run(&db, "INSERT INTO ck (id, s) VALUES (1, 'needle-in-the-row'), (2, 'other')").await;
            let wal = crate::core::wal::wal_for(&dir.path().to_string_lossy()).expect("a log");
            assert!(matches!(wal.checkpoint(), Ok(true)), "the rows are in the data file, the log cut");
            db.stop_replication();
        }
        let _ = crate::core::wal::remove_for(&dir.path().to_string_lossy());
        let rows = dir.path().join("ck.db");
        let mut bytes = std::fs::read(&rows).unwrap();
        let at = bytes.windows(6).position(|w| w == b"needle").expect("the value is in the rows file");
        bytes[at] ^= 0x20; // 'n' -> 'N': still valid text, so only a checksum can tell
        std::fs::write(&rows, &bytes).unwrap();
        let db = checksummed(dir.path()).await;
        let v = verify_table(&db, "ck", None).await;
        assert!(v.checksum_result.contains("1 mismatched"), "{}; {:?}", v.checksum_result, v.problems);
        assert!(!v.ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_without_checksums_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path()).await;
        run(&db, "CREATE TABLE plain (id INT PRIMARY KEY)").await;
        run(&db, "INSERT INTO plain (id) VALUES (1)").await;
        assert!(!dir.path().join("plain_crc.db").exists());
        let v = verify_table(&db, "plain", None).await;
        assert!(v.ok(), "{v:?}");
        assert_eq!(v.checksum_result, "not kept");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unknown_table_is_a_problem_not_a_pass() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path()).await;
        let v = verify_table(&db, "nope", None).await;
        assert!(!v.ok());
        assert!(v.result().starts_with("FAILED"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scratch_copy_is_verified_and_then_removed() {
        let parent = tempfile::tempdir().unwrap();
        let dir = parent.path().join("copy");
        {
            let db = on_disk(&dir).await;
            run(&db, "CREATE TABLE vs (id INT PRIMARY KEY, v TEXT)").await;
            run(&db, "INSERT INTO vs (id, v) VALUES (1, 'a'), (2, 'b')").await;
            db.stop_replication();
        }
        let _ = crate::core::wal::remove_for(&dir.to_string_lossy());
        let verdicts = verify_scratch_directory(&dir).await.unwrap();
        let vs = verdicts.iter().find(|v| v.table == "vs").expect("the table was verified");
        assert!(vs.ok(), "{vs:?}");
        assert_eq!(vs.rows_decoded, 2);
        assert!(!dir.exists(), "the scratch directory is removed afterwards");
    }
}

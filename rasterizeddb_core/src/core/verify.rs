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
pub const COLUMNS: [&str; 5] = ["table", "rows_decoded", "columns", "indexes", "result"];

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

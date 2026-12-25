//! Names of the catalogues that another node's changes wrote.
//!
//! Whether a statement may name a partitioned table, a view or a routine,
//! and whether a table may have triggers, is asked of names kept in memory
//! (`declared_partitions`, `views`, `functions`, `triggers`). A name this
//! process writes is added as it is written; all are read again every two
//! seconds. What a peer sent was written by neither: for up to two seconds
//! after a partitioned table arrived, a row given to it here was stored in
//! the parent itself, where no query finds it once the name is known, and
//! went to the peers like that. A trigger did not fire, and a view was no
//! relation.
//!
//! Both ways in, replication and a Raft member's log, add the names before
//! they commit: whoever sees the catalogue's rows finds the names.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::{declared_partitions, functions, triggers, views};

/// The catalogue among these that `statement`, one of the engine's own,
/// writes.
pub(crate) fn written_by(statement: &str) -> Option<&'static str> {
    // (A statement may carry megabytes of rows; its table is at its start.)
    let mut words = statement.split_ascii_whitespace();
    let table = match words.next()? {
        w if w.eq_ignore_ascii_case("INSERT") => words.nth(1)?,
        w if w.eq_ignore_ascii_case("UPDATE") => words.next()?,
        _ => return None,
    };
    catalogue(table.split('(').next()?.trim_matches('"'))
}

/// `table`, when it is one of these catalogues.
pub(crate) fn catalogue(table: &str) -> Option<&'static str> {
    [declared_partitions::PART_TABLE, views::VIEW_TABLE, functions::FUNCTION_TABLE, triggers::TRIGGER_TABLE]
        .into_iter()
        .find(|t| *t == table)
}

/// Adds the names that `tx`, which is about to commit, wrote to the
/// catalogues `written`. A name too many is no fault: it is looked up and
/// not found.
pub(crate) async fn add(database: &Arc<Database>, written: &[&'static str], tx: TxId) -> Result<(), String> {
    for table in written {
        if *table == declared_partitions::PART_TABLE {
            declared_partitions::add_names(database, Some(tx)).await?;
        } else if *table == views::VIEW_TABLE {
            views::add_names(database, Some(tx)).await?;
        } else if *table == functions::FUNCTION_TABLE {
            functions::add_names(database, Some(tx)).await?;
        } else if *table == triggers::TRIGGER_TABLE {
            triggers::add_names(database, Some(tx)).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_catalogue_is_known_by_the_statement_that_writes_it() {
        let part = Some(declared_partitions::PART_TABLE);
        assert_eq!(written_by(&format!("INSERT INTO {} (name) VALUES ('a')", declared_partitions::PART_TABLE)), part);
        assert_eq!(written_by(&format!("INSERT INTO \"{}\"(name) VALUES ('a')", declared_partitions::PART_TABLE)), part);
        assert_eq!(written_by(&format!("UPDATE {} SET parent = 'b'", declared_partitions::PART_TABLE)), part);
        assert_eq!(written_by(&format!("INSERT INTO {} (name) VALUES ('v')", views::VIEW_TABLE)), Some(views::VIEW_TABLE));
        assert_eq!(written_by(&format!("DELETE FROM {}", views::VIEW_TABLE)), None, "a name too many is no fault");
        assert_eq!(written_by(&format!("INSERT INTO t VALUES ('{}')", views::VIEW_TABLE)), None);
        assert_eq!(written_by(""), None);
    }
}

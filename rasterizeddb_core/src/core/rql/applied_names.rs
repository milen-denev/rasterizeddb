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
//! relation. The types, domains and collations are read once per process, so
//! a peer's were unknown here until a restart.
//!
//! Both ways in, replication and a Raft member's log, add the names before
//! they commit: whoever sees the catalogue's rows finds the names.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::{collations, declared_partitions, domains, functions, privileges, triggers, user_types, views};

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
    [
        declared_partitions::PART_TABLE,
        views::VIEW_TABLE,
        functions::FUNCTION_TABLE,
        triggers::TRIGGER_TABLE,
        user_types::TYPE_TABLE,
        domains::DOMAIN_TABLE,
        collations::COLLATION_TABLE,
    ]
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
        } else if *table == user_types::TYPE_TABLE {
            user_types::add_names(database, Some(tx)).await?;
        } else if *table == domains::DOMAIN_TABLE {
            domains::add_names(database, Some(tx)).await?;
        } else if *table == collations::COLLATION_TABLE {
            collations::add_names(database, Some(tx)).await?;
        }
    }
    Ok(())
}

/// Notes that `tx`, which is about to commit, wrote rows of `tables`, when one
/// of them says who may do what: what was read of it before is read again.
pub(crate) fn note_rights<'a>(database: &Database, mut tables: impl Iterator<Item = &'a str>, tx: TxId) {
    if tables.any(privileges::is_kept_there) {
        privileges::note_catalogue_write(database.id, tx);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRIGGERS: &str = triggers::TRIGGER_TABLE;

    #[test]
    fn a_catalogue_is_known_by_the_statement_that_writes_it() {
        let part = Some(declared_partitions::PART_TABLE);
        assert_eq!(written_by(&format!("INSERT INTO {} (name) VALUES ('a')", declared_partitions::PART_TABLE)), part);
        assert_eq!(written_by(&format!("INSERT INTO \"{}\"(name) VALUES ('a')", declared_partitions::PART_TABLE)), part);
        assert_eq!(written_by(&format!("UPDATE {} SET parent = 'b'", declared_partitions::PART_TABLE)), part);
        assert_eq!(written_by(&format!("INSERT INTO {} (name) VALUES ('v')", views::VIEW_TABLE)), Some(views::VIEW_TABLE));
        assert_eq!(written_by(&format!("INSERT INTO {} (name) VALUES ('e')", user_types::TYPE_TABLE)), Some(user_types::TYPE_TABLE));
        assert_eq!(written_by(&format!("DELETE FROM {}", views::VIEW_TABLE)), None, "a name too many is no fault");
        assert_eq!(written_by(&format!("INSERT INTO t VALUES ('{}')", views::VIEW_TABLE)), None);
        assert_eq!(written_by(""), None);
    }

    /// What was read of who may do what is read again after an applied entry
    /// that wrote it, and only after one that did.
    #[tokio::test(flavor = "multi_thread")]
    async fn applied_rows_of_rights_are_read_again() {
        let db = crate::replication::test_support::in_memory_database().await;
        let seen = privileges::settled_generation(&db);
        let tx = db.transactions.begin();
        note_rights(&db, ["t", TRIGGERS].into_iter(), tx);
        assert_eq!(privileges::settled_generation(&db), seen, "neither says who may do what");
        for table in [privileges::ACL_TABLE, crate::core::rql::policies::POLICY_TABLE, views::VIEW_TABLE] {
            let seen = privileges::settled_generation(&db);
            note_rights(&db, ["t", table].into_iter(), tx);
            assert_ne!(privileges::settled_generation(&db), seen, "{table}");
        }
        let running = privileges::settled_generation(&db);
        db.transactions.abort(tx);
        assert_ne!(privileges::settled_generation(&db), running, "its end shows what it wrote");
    }
}

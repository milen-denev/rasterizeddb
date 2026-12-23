//! The names with punctuation that a release up to 1.2.9 stored as they were
//! written.
//!
//! A quoted name's punctuation is stored as stand-ins
//! (`sql_scan::stored_identifier`): `"a-b"` is kept as `a_0x2d_b`, which
//! every reader of a statement takes whole. Up to 1.2.9 only spaces were, so
//! a data directory may hold a column `a-b`. Nothing on disk is changed for
//! it: a name found here is left as written in every statement, and reads
//! and fails as it did. `ALTER TABLE … RENAME COLUMN "a-b" TO ab`, and back
//! again after a restart, stores it the new way.
//!
//! Read once per opened database, at its first session. No statement of this
//! release adds to it, so it only ever holds a name too many (a dropped
//! object's), whose namesake is then stored as written, as the next start
//! finds it.

use std::collections::HashSet;

use rclite::Arc;

use super::Database;

/// The catalogue tables that hold objects' names, in a column `name`. A
/// sequence is not among them: it is found under either spelling
/// (`sequence_catalog::load`).
const NAMED: &[&str] = &[
    crate::core::rql::views::VIEW_TABLE,
    crate::core::rql::functions::FUNCTION_TABLE,
    crate::core::rql::domains::DOMAIN_TABLE,
    crate::core::rql::user_types::TYPE_TABLE,
    crate::core::rql::triggers::TRIGGER_TABLE,
    crate::core::rql::policies::POLICY_TABLE,
];

/// Whether `name` would be stored another way now.
fn as_written(name: &str) -> bool {
    matches!(crate::core::sql_scan::stored_identifier(name), std::borrow::Cow::Owned(_))
}

impl Database {
    /// Whether `name`, a quoted name with only its spaces stood in for, is
    /// one this database holds as written.
    pub(crate) fn keeps_name(&self, name: &str) -> bool {
        self.is_exact_key(name) || self.kept_names.get().is_some_and(|kept| kept.contains(name))
    }

    /// Whether [`Self::read_kept_names`] is still to be done.
    pub(crate) fn kept_names_unread(&self) -> bool {
        !self.kept_names.initialized()
    }

    /// Reads the names stored as written. Boxed by its callers: it runs once
    /// for a database.
    pub(crate) async fn read_kept_names(database: &Arc<Database>) {
        database
            .kept_names
            .get_or_init(|| async {
                let mut kept = HashSet::new();
                let mut note = |name: &str| {
                    if as_written(name) {
                        kept.insert(name.to_string());
                    }
                };
                database.each_schema(|name, schema| {
                    // The engine's own tables hold no client's name here.
                    note(name);
                    schema.fields.iter().filter(|f| !f.is_deleted).for_each(|f| note(&f.name));
                    schema.secondary_indexes.iter().for_each(|i| note(&i.name));
                    schema.path_indexes.iter().for_each(|i| note(&i.name));
                    schema.unique_keys.iter().for_each(|k| note(&k.name));
                    schema.checks.iter().for_each(|c| note(&c.name));
                    schema.foreign_keys.iter().for_each(|f| note(&f.name));
                });
                for table in NAMED.iter().filter(|table| database.has_table(table)) {
                    let sql = format!("SELECT name FROM {table}");
                    let rows = match crate::core::rql::views::run(database, &sql, None).await {
                        Ok(answer) if answer.first() == Some(&2) => crate::core::row::row::vec_into_rows(&answer[1..]),
                        Ok(_) => continue,
                        Err(e) => {
                            log::warn!("{}: the names in {table} could not be read: {e}", database.name);
                            continue;
                        }
                    };
                    for row in rows.unwrap_or_default() {
                        if let Some(name) = row.columns.first() {
                            note(&String::from_utf8_lossy(name.data.into_slice()));
                        }
                    }
                }
                kept
            })
            .await;
    }

    /// `sql` with its quoted names as they are stored
    /// (`sql_scan::stored_identifiers`), `None` when that is what it holds.
    pub(crate) fn stored_names_in(&self, sql: &str) -> Option<String> {
        crate::core::sql_scan::stored_identifiers(sql, &|name| self.keeps_name(name))
    }

    /// [`Self::stored_names_in`] of a routine's body.
    pub(crate) fn stored_names_in_body(&self, body: &str) -> Option<String> {
        crate::core::sql_scan::stored_identifiers_of(body, false, &|name| self.keeps_name(name))
    }

    /// The stored name of `name`, a quoted name's text (`"a-b"` without its
    /// quotes) found outside a statement: in a string, a catalogue's row.
    pub(crate) fn stored_name_of(&self, name: &str) -> String {
        let spaced = name.replace(' ', crate::core::sql_scan::SPACE_IN_NAME);
        if self.keeps_name(&spaced) { spaced } else { crate::core::sql_scan::stored_identifier(name).into_owned() }
    }
}

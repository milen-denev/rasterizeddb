//! Partitions that two nodes make, or drop, each by itself.
//!
//! An analytics table's partition is made by the first row that needs it,
//! and dropped by its retention, on every node that writes: at the start of
//! each interval two nodes that load both make the same one before either
//! has heard of the other's, and both drop it at its end. A record that
//! made one that is here was refused (42P07), and so was one that dropped
//! one that is not (42P01): both streams stopped, for work that was done.
//!
//! A partition a record makes is passed over when this node's list has one
//! of its name, under the same parent and with the same bound. One it drops
//! is passed over when it is not here and has a name this node's analytics
//! tables give their partitions. A table of any other name that is missing
//! is still a conflict.

use std::ops::Range;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::declared_partitions::{self as dp, PART_TABLE};
use crate::core::rql::lock_set::{self, Tok};

/// Statements of a record that are not run here.
#[derive(Default)]
pub(super) struct Passed {
    ranges: Vec<Range<usize>>,
    /// What to say when the record fails: a partition it makes is here with
    /// another bound.
    pub(super) hint: String,
}

impl Passed {
    pub(super) fn has(&self, at: usize) -> bool {
        self.ranges.iter().any(|r| r.contains(&at))
    }
}

/// The values of the string literals in `statement`, one of the engine's
/// own.
fn literals(statement: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = statement;
    while let Some(at) = rest.find('\'') {
        rest = &rest[at + 1..];
        let mut value = String::new();
        loop {
            let Some(end) = rest.find('\'') else { return out };
            value.push_str(&rest[..end]);
            rest = &rest[end + 1..];
            if !rest.starts_with('\'') {
                break;
            }
            value.push('\'');
            rest = &rest[1..];
        }
        out.push(value);
    }
    out
}

/// The name, parent and bound of the partition `statement` writes on the
/// list of partitions (`declared_partitions::store_partition`).
fn put_on_list(statement: &str) -> Option<(String, String, String)> {
    let values = statement.strip_prefix("INSERT INTO ")?.strip_prefix(PART_TABLE)?;
    if !values.starts_with(" (name, parent, strategy, key_column, bound, recipe) VALUES (") {
        return None;
    }
    let mut found = literals(values).into_iter();
    let (name, parent, bound) = (found.next()?, found.next()?, found.nth(2)?);
    (!parent.is_empty()).then_some((name, parent, bound))
}

/// Whether two bounds of the list (`declared_partitions::encode_bound`) are
/// one. A `timestamptz` is written there in the time zone of the session that
/// made the partition: the same instant may be spelled two ways.
fn same_bound(ours: &str, theirs: &str) -> bool {
    if ours == theirs {
        return true;
    }
    if !(ours.starts_with("FOR VALUES FROM ") && theirs.starts_with("FOR VALUES FROM ")) {
        return false;
    }
    // The values, one a line, after the bound as it is shown.
    let (ours, theirs): (Vec<&str>, Vec<&str>) = (ours.split('\n').skip(1).collect(), theirs.split('\n').skip(1).collect());
    let instant = |text: &str| text.contains(':').then(|| crate::core::value_codec::parse_timestamp_us(text)).flatten();
    !ours.is_empty()
        && ours.len() == theirs.len()
        && ours.iter().zip(&theirs).all(|(a, b)| a == b || instant(a).is_some_and(|at| instant(b) == Some(at)))
}

/// The table `statement` creates, when it is a `CREATE TABLE`.
fn created(statement: &str) -> Option<String> {
    // (A statement may carry megabytes of rows.)
    if !crate::core::sql_scan::starts_with_keyword(statement.trim_start(), "CREATE") {
        return None;
    }
    let (tokens, _) = lock_set::tokens_spanned(statement);
    let kw = |at: usize, word: &str| tokens.get(at).is_some_and(|t| lock_set::is_kw(t, word));
    let mut at = if kw(1, "UNLOGGED") { 2 } else { 1 };
    if !kw(at, "TABLE") {
        return None;
    }
    at += 1;
    if kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS") {
        at += 3;
    }
    while tokens.get(at + 1) == Some(&Tok::Punct('.')) {
        at += 2;
    }
    match tokens.get(at) {
        Some(Tok::Word { text, quoted }) => Some(lock_set::word_text(text, *quoted)),
        _ => None,
    }
}

/// The one table `statement` drops, and whether it need not be there.
fn dropped(statement: &str) -> Option<(String, bool)> {
    if !crate::core::sql_scan::starts_with_keyword(statement.trim_start(), "DROP") {
        return None;
    }
    crate::core::rql::lexer_alter::parse_drop_table(statement).ok().map(|(name, if_exists)| (name.trim_matches('"').to_string(), if_exists))
}

/// What of a record makes partitions this node has made itself.
pub(super) async fn made_here(database: &Arc<Database>, statements: &[String]) -> Result<Passed, String> {
    let mut passed = Passed::default();
    if !database.has_table(PART_TABLE) {
        return Ok(passed);
    }
    for (at, statement) in statements.iter().enumerate() {
        let statement = crate::core::session_zone::unmarked(statement).0;
        let Some((name, parent, bound)) = put_on_list(statement) else { continue };
        // One it dropped first is made anew.
        let of_name = |found: Option<String>| found.is_some_and(|n| n.eq_ignore_ascii_case(&name));
        if !database.has_table(&name) || statements[..at].iter().any(|s| of_name(dropped(crate::core::session_zone::unmarked(s).0).map(|(n, _)| n))) {
            continue;
        }
        let sql = format!("SELECT parent, bound FROM {PART_TABLE} WHERE name = {}", crate::auth::quote(&name));
        let Some(ours) = dp::rows(database, &sql, None).await?.into_iter().next() else { continue };
        if ours.first() != Some(&parent) || !ours.get(1).is_some_and(|ours| same_bound(ours, &bound)) {
            passed.hint = format!(
                "; this node has \"{name}\" as a partition of \"{}\" with another bound ({} here, {bound} there): \
                 with a partition_interval set, every node cuts a table alike",
                ours.first().map_or("", String::as_str),
                ours.get(1).map_or("", String::as_str),
            );
            continue;
        }
        // From its CREATE TABLE to here: its columns, indexes and settings,
        // which this node's has from the same parent. (An attached table was
        // not made for it.)
        let from = statements[..at].iter().rposition(|s| of_name(created(crate::core::session_zone::unmarked(s).0))).unwrap_or(at);
        passed.ranges.push(from..at + 1);
    }
    Ok(passed)
}

/// The table `statement` drops, when it is not here and that is no
/// conflict: the statement says it need not be, or it is a partition of an
/// analytics table of this node's, which then has dropped it itself. (The
/// record that made it came first, so it was here.) `None` otherwise.
pub(super) async fn dropped_here(database: &Arc<Database>, statement: &str) -> Option<String> {
    let (name, if_exists) = dropped(statement)?;
    if database.has_table(&name) {
        return None;
    }
    if if_exists {
        return Some(name);
    }
    // Its row on the list of partitions went with it: its name tells.
    if !database.has_table(PART_TABLE) {
        return None;
    }
    let sql = format!("SELECT name FROM {PART_TABLE} WHERE parent = ''");
    let parents = dp::rows(database, &sql, None).await.ok()?;
    parents.iter().filter_map(|r| r.first()).any(|parent| made_for(parent, &name.to_ascii_lowercase())).then_some(name)
}

/// Whether `name` is one the partitions of analytics table `parent` are
/// given (`analytics::partition_name`): `<parent>_p20260504`, with its
/// bucket before that and its time or a number after it.
fn made_for(parent: &str, name: &str) -> bool {
    let Some(at) = name.rfind("_p") else { return false };
    let (head, tail) = (&name[..at], &name[at + 2..]);
    let day = tail.split('_').next().unwrap_or("");
    let numbers = tail.split('_').all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()));
    if day.len() < 8 || !numbers {
        return false;
    }
    let bucket = |rest: &str| rest.strip_prefix("_p").is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
    let parent = parent.to_ascii_lowercase();
    head == parent || head.strip_prefix(parent.as_str()).is_some_and(bucket)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_statements_of_a_partition_are_read() {
        let insert = "INSERT INTO __rdb_partitions (name, parent, strategy, key_column, bound, recipe) VALUES \
                      ('ev_p20260504', 'ev', 'range', 'ts', 'FOR VALUES FROM (''2026-05-04'') TO (''2026-05-11'')', '')";
        assert_eq!(
            put_on_list(insert),
            Some(("ev_p20260504".into(), "ev".into(), "FOR VALUES FROM ('2026-05-04') TO ('2026-05-11')".into()))
        );
        // A parent's own row.
        assert_eq!(put_on_list(&insert.replace("'ev',", "'',")), None);
        assert_eq!(put_on_list("INSERT INTO ev VALUES (1)"), None);
        for (sql, name) in [
            ("CREATE TABLE \"ev_p1\" (ts date)", Some("ev_p1")),
            ("create table if not exists public.\"A b\" (ts date)", Some("A b")),
            ("CREATE UNLOGGED TABLE t (a int)", Some("t")),
            ("CREATE INDEX t ON u (a)", None),
            ("INSERT INTO t VALUES ('CREATE TABLE x')", None),
        ] {
            assert_eq!(created(sql).as_deref(), name, "{sql}");
        }
        assert_eq!(dropped("DROP TABLE \"ev_p1\" CASCADE"), Some(("ev_p1".to_string(), false)));
        assert_eq!(dropped("DROP TABLE IF EXISTS ev_p1"), Some(("ev_p1".to_string(), true)));
        assert_eq!(dropped("DROP TABLE a, b"), None);
        assert_eq!(dropped("DROP INDEX a"), None);
    }

    #[test]
    fn a_bound_is_known_in_another_time_zone() {
        let utc = "FOR VALUES FROM (3, '2026-05-04 00:00:00+00') TO (3, '2026-05-11 00:00:00+00')\n3\n2026-05-04 00:00:00+00\n3\n2026-05-11 00:00:00+00";
        let sofia = "FOR VALUES FROM (3, '2026-05-04 03:00:00+03') TO (3, '2026-05-11 03:00:00+03')\n3\n2026-05-04 03:00:00+03\n3\n2026-05-11 03:00:00+03";
        assert!(same_bound(utc, utc) && same_bound(utc, sofia));
        assert!(!same_bound(utc, &sofia.replace("11 03", "11 04")), "another end");
        assert!(!same_bound(utc, &sofia.replace("\n3\n", "\n4\n")), "another bucket");
        assert!(!same_bound("FOR VALUES FROM (1) TO (2)", "FOR VALUES FROM (1) TO (3)"), "no values to compare");
        assert!(!same_bound("DEFAULT", utc));
    }

    #[test]
    fn a_partitions_name_is_known() {
        for name in ["ev_p20260504", "ev_p20260504_1200", "ev_p20260504_2", "ev_p3_p20260504"] {
            assert!(made_for("ev", name), "{name}");
        }
        for name in ["ev", "ev_p", "ev_p1", "ev_parts", "ev_p20260504x", "other_p20260504", "ev_x_p20260504", "ev_p20260504_"] {
            assert!(!made_for("ev", name), "{name}");
        }
    }
}

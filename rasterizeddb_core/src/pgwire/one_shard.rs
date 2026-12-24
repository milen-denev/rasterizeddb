//! Schema changes that would reach one shard of several.
//!
//! A gateway refuses a schema change that names no shard (`classify`), but it
//! sends a `DO` block, a function call and several statements in one request
//! to a shard of its own choice, and a native request without a route key to
//! its home shard. A `CREATE`, `ALTER` or `DROP` in one changed that shard and
//! reported success, and the shards' schemas were no longer the same. The
//! shard refuses it (`RDB02`), as it refuses there the DDL that reads a spread
//! table's rows (`partition::table::on_this_shard_alone`).
//!
//! Not refused: what a client that knows its shard sends (a connection to the
//! shard, `rdb-shard ddl`, a route key), a login kept to one shard, a database
//! the shard holds whole, a cluster of one shard, and temporary tables.

use super::{SessionState, temp_tables};
use crate::core::database::Database;
use crate::core::database::relation::Relation;
use crate::core::rql::cte::TEMP_TABLE_PREFIX;
use crate::core::shard::{ddl, map_state, reference};

/// The refusal of `stmt`, one of a body or of a request of several.
pub(super) fn refusal(database: &Database, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.system_catalog || state.system_statement || !concerns(database, stmt) || of_temporaries(database, state, stmt) {
        return None;
    }
    Some((
        "RDB02",
        "this schema change would be made on one shard of the cluster alone: \
         send it to every shard (rdb-shard ddl), or name the shard with a route key"
            .to_string(),
    ))
}

/// [`refusal`], before the session's temporary tables are looked at.
pub(super) fn concerns(database: &Database, stmt: &str) -> bool {
    // First, as nothing else is a question for any other session.
    super::current_session_cancel().is_some_and(|s| s.roams() && s.sent_by_the_gateways_choice())
        && (ddl::changes_schema(stmt) || empties_every_shards(database, stmt))
        && map_state::current().is_some_and(|m| m.map.shards().len() > 1)
        && !database.held_whole()
}

/// Whether `stmt` is a `TRUNCATE` of a table every shard holds: a reference
/// table, or a spread one, which may have rows on the other shards alone.
fn empties_every_shards(database: &Database, stmt: &str) -> bool {
    let text = crate::core::sql_scan::after_leading_comments(stmt);
    let Some(Ok(truncate)) = crate::core::rql::truncate::parse(text) else { return false };
    truncate.tables.iter().any(|t| {
        matches!(database.relation(t), Some(Relation::Partitioned(_))) || reference::is_reference(&database.name, t)
    })
}

/// Whether all that `stmt` changes is this session's temporary tables.
fn of_temporaries(database: &Database, state: &SessionState, stmt: &str) -> bool {
    if state.temp_tables.is_empty() {
        return false;
    }
    let real = |name: &str| name.starts_with(TEMP_TABLE_PREFIX);
    let plain = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    if let Some(renamed) = temp_tables::rewrite_ddl(&state.temp_tables, &plain) {
        let changed = crate::core::rql::lock_set::changed_tables(&renamed);
        return !changed.is_empty() && changed.iter().all(|t| real(t));
    }
    // An index is dropped or altered by its own name.
    let words: Vec<&str> = plain.split_whitespace().collect();
    let index = match words.as_slice() {
        [verb, what, rest @ ..] if what.eq_ignore_ascii_case("INDEX") && ["DROP", "ALTER"].iter().any(|v| verb.eq_ignore_ascii_case(v)) => {
            match rest {
                [i, e, name, ..] if i.eq_ignore_ascii_case("IF") && e.eq_ignore_ascii_case("EXISTS") => name,
                [name, ..] => name,
                [] => return false,
            }
        }
        _ => return false,
    };
    let name = index.trim_end_matches(';').trim_matches('"');
    !plain.contains(',')
        && state.temp_tables.iter().any(|t| {
            database
                .relation(&t.real)
                .is_some_and(|r| r.schema().secondary_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(name)))
        })
}

/// Whether a native request names its shard (`\x01SIMPLE:route=…;`).
pub(crate) fn names_its_shard(request: &[u8]) -> bool {
    request
        .strip_prefix(b"\x01SIMPLE:")
        .and_then(|rest| rest.split(|b| *b == b';').next())
        .is_some_and(|options| options.split(|b| *b == b',').any(|o| o.starts_with(b"route=")))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_native_request_names_its_shard_by_its_route() {
        assert!(super::names_its_shard(b"\x01SIMPLE:route=i42;DROP TABLE t"));
        assert!(super::names_its_shard(b"\x01SIMPLE:rows=1,route=i42;DROP TABLE t"));
        assert!(!super::names_its_shard(b"\x01SIMPLE:rows=1;SELECT ',route=i42'"));
        assert!(!super::names_its_shard(b"DROP TABLE t"));
    }
}

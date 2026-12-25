//! Changes that would reach one shard of several.
//!
//! A gateway refuses a schema change that names no shard (`classify`), but it
//! sends a `DO` block, a function or a procedure call, an `EXECUTE` and
//! several statements in one request to a shard of its own choice, and a
//! native request without a route key to its home shard. A `CREATE`, `ALTER`
//! or `DROP` in one changed that shard and reported success, and the shards'
//! schemas were no longer the same; an `INSERT` into a reference table there
//! changed one of its copies. The shard refuses both (`RDB02`), as it refuses
//! there the DDL that reads a spread table's rows
//! (`partition::table::on_this_shard_alone`).
//!
//! Not refused: what a client that knows its shard sends (a connection to the
//! shard, `rdb-shard ddl`, a route key), a login kept to one shard, a database
//! the shard holds whole, one a gateway found on no other shard, a cluster of
//! one shard, temporary tables and sequences, and what
//! changes nothing (`DROP TABLE IF EXISTS` of a table that is not there).

use super::{SessionState, temp_sequences, temp_tables};
use crate::core::database::Database;
use crate::core::database::relation::Relation;
use crate::core::rql::cte::TEMP_TABLE_PREFIX;
use crate::core::rql::lock_set::{self, Tok, is_kw};
use crate::core::shard::{classify, ddl, map_state, reference};
use rclite::Arc;

/// How the refusals begin.
const SCHEMA: &str = "this schema change would be made on one shard";
const COPY: &str = "this would change one shard's copy";

/// Whether `message` is one of them, met where only the text is passed on (a
/// function's, in an `EXPLAIN ANALYZE` or a `COPY` of a query).
pub(super) fn is_refusal(message: &str) -> bool {
    [SCHEMA, COPY].iter().any(|m| message.get(..m.len()).is_some_and(|head| head.eq_ignore_ascii_case(m)))
}

/// The refusal of `stmt`, one of a body or of a request of several, or what
/// an `EXECUTE` runs.
pub(super) async fn refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.system_catalog || state.system_statement || !concerns(database, stmt) {
        return None;
    }
    let stmt = ddl::first_statement(stmt);
    let written = classify::reference_written(database, stmt);
    if let Some(table) = &written {
        // (A temporary table of its name comes first.)
        if state.temp_tables.iter().any(|t| t.name == *table) {
            return None;
        }
        return Some((
            "RDB02",
            format!(
                "{COPY} of the reference table {table} alone: \
                 send the write as a statement of its own, or name the shard with a route key"
            ),
        ));
    }
    if of_temporaries(database, state, stmt) || Box::pin(changes_nothing(database, state, stmt)).await {
        return None;
    }
    Some((
        "RDB02",
        format!("{SCHEMA} of the cluster alone: send it to every shard (rdb-shard ddl), or name the shard with a route key"),
    ))
}

/// [`refusal`], before the session's temporary tables and what is there are
/// looked at.
pub(super) fn concerns(database: &Database, stmt: &str) -> bool {
    use std::sync::atomic::Ordering::Acquire;
    // First, as nothing else is a question for any other session.
    let Some(session) = super::current_session_cancel().filter(|s| s.roams()) else { return false };
    let several_shards = || map_state::current().is_some_and(|m| m.map.shards().len() > 1) && !database.held_whole();
    // The database is on no other shard, but a role or another database may be.
    if session.is_for_a_database_alone() {
        return ddl::of_the_server(stmt) && several_shards();
    }
    if !session.sent_by_the_gateways_choice() {
        return false;
    }
    // Part of a write that every shard makes alike: so is what it calls.
    let alike = session.on_every_copy.load(Acquire);
    (ddl::changes_schema(stmt)
        || empties_every_shards(database, stmt, alike)
        || (!alike && classify::reference_written(database, stmt).is_some()))
        && several_shards()
}

/// Whether `stmt` is a `TRUNCATE` of a table every shard holds: a spread one,
/// which may have rows on the other shards alone, or, unless each shard runs
/// it (`alike`), a reference table.
fn empties_every_shards(database: &Database, stmt: &str, alike: bool) -> bool {
    let Some(Ok(truncate)) = crate::core::rql::truncate::parse(ddl::first_statement(stmt)) else { return false };
    truncate.tables.iter().any(|t| {
        matches!(database.relation(t), Some(Relation::Partitioned(_))) || (!alike && reference::is_reference(&database.name, t))
    })
}

/// Whether all that `stmt` changes is this session's temporary tables, or its
/// temporary sequences.
fn of_temporaries(database: &Database, state: &SessionState, stmt: &str) -> bool {
    if temp_sequences::changes_own_alone(database, state.temp_session, &state.temp_tables, stmt) {
        return true;
    }
    if state.temp_tables.is_empty() {
        return false;
    }
    let real = |name: &str| name.starts_with(TEMP_TABLE_PREFIX);
    let plain = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    if let Some(renamed) = temp_tables::rewrite_ddl(&state.temp_tables, &plain) {
        let changed = lock_set::changed_tables(&renamed);
        return !changed.is_empty() && changed.iter().all(|t| real(t));
    }
    // An index is dropped or altered by its own name.
    let (toks, _) = lock_set::tokens_spanned(&plain);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    if !((kw(0, "DROP") || kw(0, "ALTER")) && kw(1, "INDEX")) || toks.contains(&Tok::Punct(',')) {
        return false;
    }
    let at = if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 };
    lock_set::relation_span_at(&toks, at).is_some_and(|(name, _, _)| own_index(database, state, &name))
}

/// Whether `name` is an index of a temporary table of the session's.
fn own_index(database: &Database, state: &SessionState, name: &str) -> bool {
    state.temp_tables.iter().any(|t| {
        database
            .relation(&t.real)
            .is_some_and(|r| r.schema().secondary_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(name)))
    })
}

/// Whether `stmt` finds nothing to do here but in the session's temporary
/// tables: an `IF EXISTS` of what is not there, an `IF NOT EXISTS` of what is.
/// Scripts and functions begin with these. What cannot be told is a change.
async fn changes_nothing(database: &Arc<Database>, state: &SessionState, stmt: &str) -> bool {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table};
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let any = |i: usize, words: &[&'static str]| words.iter().copied().find(|w| kw(i, w));
    let tx = state.current_tx();
    if kw(0, "CREATE") {
        let mut at = 1;
        while any(at, &["UNIQUE", "UNLOGGED", "MATERIALIZED"]).is_some() {
            at += 1;
        }
        let Some(kind) = any(at, &["TABLE", "INDEX", "SEQUENCE", "VIEW"]) else { return false };
        at += 1;
        if kw(at, "CONCURRENTLY") {
            at += 1;
        }
        if !(kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS")) {
            return false;
        }
        let Some((name, _, _)) = lock_set::relation_span_at(&toks, at + 3) else { return false };
        return is_there(database, kind, &name, None, tx).await == Some(true);
    }
    if kw(0, "ALTER") && kw(1, "TABLE") {
        let absent = kw(2, "IF") && kw(3, "EXISTS");
        let Some((name, _, _)) = lock_set::relation_span_at(&toks, if absent { 4 } else { 2 }) else { return false };
        if is_there(database, "TABLE", &name, None, tx).await != Some(true) {
            return absent && is_there(database, "TABLE", &name, None, tx).await == Some(false);
        }
        if crate::core::sql_scan::is_multi_action_alter(stmt) {
            return false;
        }
        let column = |name: &str| {
            database.relation(&name_of(&toks, absent)).is_some_and(|r| {
                r.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
            })
        };
        return match parse_alter_table(stmt).map(|a| a.action) {
            Ok(AlterAction::AddColumn { name, if_not_exists: true, .. }) => column(&name),
            Ok(AlterAction::DropColumn { name, if_exists: true, .. }) => database.relation(&name_of(&toks, absent)).is_some() && !column(&name),
            _ => false,
        };
    }
    if !kw(0, "DROP") {
        return false;
    }
    const KINDS: &[&str] = &[
        "TABLE", "VIEW", "INDEX", "SEQUENCE", "FUNCTION", "PROCEDURE", "ROUTINE", "TYPE", "DOMAIN", "TRIGGER", "POLICY", "ROLE", "USER", "GROUP",
    ];
    let mut at = if kw(1, "MATERIALIZED") { 2 } else { 1 };
    let Some(kind) = any(at, KINDS) else { return false };
    at += 1;
    if kw(at, "CONCURRENTLY") {
        at += 1;
    }
    if !(kw(at, "IF") && kw(at + 1, "EXISTS")) {
        return false;
    }
    at += 2;
    loop {
        let Some((name, _, mut next)) = lock_set::relation_span_at(&toks, at) else { return false };
        // A function's arguments: any of its name counts.
        if toks.get(next) == Some(&Tok::Punct('(')) {
            let mut depth = 0usize;
            while let Some(tok) = toks.get(next) {
                match tok {
                    Tok::Punct('(') => depth += 1,
                    Tok::Punct(')') => depth -= 1,
                    _ => {}
                }
                next += 1;
                if depth == 0 {
                    break;
                }
            }
        }
        let on = if kw(next, "ON") { lock_set::relation_span_at(&toks, next + 1).map(|(t, _, _)| t) } else { None };
        let own = match kind {
            "TABLE" => state.temp_tables.iter().any(|t| t.name == name),
            "INDEX" => own_index(database, state, &name),
            _ => false,
        };
        if !own && is_there(database, kind, &name, on.as_deref(), tx).await != Some(false) {
            return false;
        }
        if toks.get(next) != Some(&Tok::Punct(',')) {
            return true;
        }
        at = next + 1;
    }
}

/// The table an `ALTER TABLE [IF EXISTS] t` names.
fn name_of(toks: &[Tok<'_>], if_exists: bool) -> String {
    lock_set::relation_span_at(toks, if if_exists { 4 } else { 2 }).map(|(name, _, _)| name).unwrap_or_default()
}

/// Whether this shard has a `kind` called `name`; `None` where that cannot be
/// read.
async fn is_there(database: &Arc<Database>, kind: &str, name: &str, on: Option<&str>, tx: Option<crate::core::mvcc::TxId>) -> Option<bool> {
    use crate::core::rql::{declared_partitions as dp, domains, functions, policies, sequence_catalog, triggers, user_types, views};
    let one = [name.to_string()];
    let found = match kind {
        "TABLE" => {
            database.relation(name).is_some()
                || (database.has_table(dp::PART_TABLE)
                    && !dp::rows(database, &format!("SELECT name FROM {} WHERE name = {}", dp::PART_TABLE, crate::auth::quote(name)), tx)
                        .await
                        .ok()?
                        .is_empty())
        }
        "VIEW" => database.relation(name).is_some() || views::lookup(database, name, tx).await.ok()?.is_some(),
        "INDEX" => super::privilege_statements::table_of_index(database, name, tx).await.ok()?.is_some(),
        "SEQUENCE" => {
            !sequence_catalog::load(database, Some(&one), tx).await.ok()?.is_empty()
                || sequence_catalog::implicit_sequences(database).iter().any(|(s, _, _)| s == name)
        }
        "FUNCTION" | "PROCEDURE" | "ROUTINE" => !functions::load(database, Some(name), tx).await.ok()?.is_empty(),
        "TYPE" | "DOMAIN" => {
            !user_types::load(database, Some(&one), tx).await.ok()?.is_empty() || !domains::load(database, Some(&one), tx).await.ok()?.is_empty()
        }
        "TRIGGER" => triggers::load(database, on, tx).await.ok()?.iter().any(|t| t.name == name),
        "POLICY" => policies::load(database, on, tx).await.ok()?.iter().any(|p| p.name == name),
        "ROLE" | "USER" | "GROUP" => crate::auth::lookup_role_in(database, name, tx).await.is_some(),
        _ => return None,
    };
    Some(found)
}

/// Who chose the shard, as a gateway says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Mark {
    /// The gateway.
    Unnamed,
    /// Its client, by a route key.
    Named,
    /// Nobody had to: no other shard has the database.
    Alone,
}

/// A gateway's word whether its client named this shard by a route key, so that
/// DDL of its own runs on this shard's rows: a request of this one text. The
/// gateway passes none of its client's on (`SET rdb.shard_named` is refused
/// there), and any other spelling is refused here.
pub(super) fn mark(query: &str) -> Option<Mark> {
    match query {
        "SET rdb.shard_named = on" => Some(Mark::Named),
        "SET rdb.shard_named = off" => Some(Mark::Unnamed),
        "SET rdb.shard_named = alone" => Some(Mark::Alone),
        _ => None,
    }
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
    /// Only the gateway's own request says that the client named the shard.
    #[test]
    fn the_mark_is_one_text() {
        assert_eq!(super::mark("SET rdb.shard_named = on"), Some(super::Mark::Named));
        assert_eq!(super::mark("SET rdb.shard_named = off"), Some(super::Mark::Unnamed));
        assert_eq!(super::mark("SET rdb.shard_named = alone"), Some(super::Mark::Alone));
        for sql in ["set rdb.shard_named = on", "SET rdb.shard_named = on;", "SET rdb.shard_named = on; SELECT 1", "SELECT 1"] {
            assert_eq!(super::mark(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_refusal_keeps_its_code() {
        for message in [format!("{} of the cluster alone", super::SCHEMA), format!("{} of the reference table t alone", super::COPY)] {
            assert_eq!(crate::pgwire::sqlstate_for(&message), "RDB02", "{message}");
        }
    }

    #[test]
    fn a_native_request_names_its_shard_by_its_route() {
        assert!(super::names_its_shard(b"\x01SIMPLE:route=i42;DROP TABLE t"));
        assert!(super::names_its_shard(b"\x01SIMPLE:rows=1,route=i42;DROP TABLE t"));
        assert!(!super::names_its_shard(b"\x01SIMPLE:rows=1;SELECT ',route=i42'"));
        assert!(!super::names_its_shard(b"DROP TABLE t"));
    }
}

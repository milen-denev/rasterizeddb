//! `SHOW TABLES`, `SHOW … STATS`, `SHOW SCHEMA MAP`, `SHOW/SET CONFIG` — the
//! introspection surface a database console needs.
//!
//! ```text
//! SHOW DATABASE STATS          -- one metric per row, for the whole database
//! SHOW TABLES                  -- a row per table, with its sizes
//! SHOW TABLE STATS <table>     -- one metric per row, for one table
//! SHOW PARTITIONS <table>      -- a row per partition of a partitioned table
//! SHOW COLUMNS FROM <table>    -- a row per column  (also: DESCRIBE <table>)
//! SHOW QUERIES [n]             -- the last n statements, newest first
//! SHOW QUERY STATS             -- one row per statement shape, with its totals
//! RESET QUERY STATS            -- forget both
//! SHOW SCHEMA MAP              -- a row per relationship, for drawing a graph
//! SHOW CHECKS                  -- a row per CHECK constraint, and whether it is enforced
//! SHOW CONFIG                  -- every runtime knob, its value and how to change it
//! SHOW CONFIG KEYS             -- what SET CONFIG accepts
//! SET CONFIG <key> = <value>   -- change one, where the engine can do it live
//! ```
//!
//! # Why this is not `information_schema`
//!
//! PostgreSQL's catalogue is a set of tables, so a client introspects by
//! selecting from them. Nothing here is stored that way: the schema lives in a
//! per-table sidecar, the sizes live in the filesystem, and the tunables live in
//! process memory. Emulating `pg_class` would mean materialising all three into
//! rows a query planner then filters — the whole cost of the catalogue, to
//! answer questions that are a field read each.
//!
//! So these are statements rather than relations. They take no `WHERE`, they
//! return a fixed shape, and the shape is the one a console renders directly.
//! `rdb_studio` speaks this dialect natively and falls back to `pg_catalog`
//! queries when it is pointed at a real PostgreSQL server.
//!
//! # What the sizes mean
//!
//! Every figure here is read from the storage layer rather than counted, so
//! `SHOW TABLES` over a hundred tables is a hundred `stat` calls and not a
//! hundred scans. The consequence is that **`row_slots` counts pointer records,
//! not live rows**: a deleted row keeps its slot until a vacuum reclaims it, and
//! an updated row that had to move leaves one behind. It is an upper bound, and
//! it is named `row_slots` rather than `rows` so nothing reads it as the latter.
//! A console that wants the exact figure runs `SELECT COUNT(*)`, which scans.

use std::sync::atomic::Ordering;

use rclite::Arc;
use smallvec::SmallVec;

use crate::core::database::Database;
use crate::core::database::relation::Relation;
use crate::core::db_type::DbType;
use crate::core::row::row::{Column, Row};
use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
use crate::core::storage_providers::traits::StorageIO;
use crate::memory_pool::MEMORY_POOL;

/// One parsed introspection statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Introspect {
    /// `SHOW PROFILES`: every start-up profile (`crate::profiles`), each
    /// setting a row, and whether this server started with it.
    Profiles,
    DatabaseStats,
    Tables,
    TableStats(String),
    /// One row per partition of a partitioned table.
    Partitions(String),
    /// `SHOW DECLARED PARTITIONS`: every `PARTITION BY RANGE | LIST` parent
    /// (a row with an empty `partition`) and each of its partitions, with
    /// the bound as written. The catalogue behind it is a protected
    /// `__rdb_*` table, so this is how a client reads it.
    DeclaredPartitions,
    /// One row per shard of the cluster map this node serves (sharding-plan.md
    /// B1a.12); no rows on a node that is not a shard.
    Shards,
    /// One row per materialized partition of every partitioned table: its
    /// level-0 block range and stored size, what the auto-balancer plans
    /// from (sharding-plan.md §4.6b).
    ShardLoad,
    /// `SHARD TAKE|GIVE|FENCE|UNFENCE RANGE lo hi` and `SHARD MAP INSTALL
    /// '<map>'`: a shard's side of a move (sharding-plan.md B2). Admin only
    /// (`pgwire::privileged_statement`).
    ShardAdmin(ShardAdmin),
    /// `SHOW DATABASE QUOTA`: this database's storage limit and what it
    /// holds; to the server's administrator, every limited database's
    /// (`core::tenant_quota`).
    DatabaseQuota,
    /// `SHOW PREPARED TRANSACTIONS`: this database's prepared transactions
    /// (sharding-plan.md B5).
    PreparedTransactions,
    /// `SHOW SHARD CLOCK`: the commit timestamps' clock
    /// (`core::shard::clock`).
    ShardClock,
    /// `SHOW SHARD MEMBERS`: this shard's Raft group.
    ShardMembers,
    /// `SHOW SHARD SPLIT`: the clone split this node is a side of.
    ShardSplit,
    /// `SHOW SHARD DECISION 'gid'`: `commit`, `abort` or no row.
    Decision(String),
    /// A table's 128-bit schema fingerprint, as cluster DDL compares them
    /// across shards (sharding-plan.md B1a.10).
    SchemaFingerprint(String),
    Columns(String),
    SchemaMap,
    /// Every CHECK constraint and whether this binary enforces it.
    Checks,
    BackupStatus,
    /// The last `n` statements this server answered, newest first. `None`
    /// takes whatever the ring holds.
    RecentQueries(Option<u64>),
    /// Every statement shape and what it has cost in total.
    QueryStats,
    /// Empties both of the above.
    ResetQueryStats,
    Config,
    ConfigKeys,
    SetConfig {
        key: String,
        value: String,
    },
}

/// One `SHARD …` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum ShardAdmin {
    /// Blocks `[lo, hi)` come in by this shard's move: marked incoming, and
    /// every partitioned table's FOREIGN span there made this shard's.
    Take { lo: u64, hi: u64 },
    /// Blocks `[lo, hi)` were handed off: every table's span there made
    /// FOREIGN (its rows kept, unread, until retired) and the ownership
    /// dropped.
    Give { lo: u64, hi: u64 },
    Fence { lo: u64, hi: u64 },
    Unfence { lo: u64, hi: u64 },
    /// `SHARD DECIDE 'gid' COMMIT|ABORT`: records a two-phase commit's
    /// decision on this (anchor) shard; `SHOW SHARD DECISION 'gid'` reads it.
    Decide { gid: String, commit: bool },
    /// A newer cluster map, in its text form, with the authority's signature
    /// (hex) where shards require one.
    MapInstall { text: String, signature: Option<String> },
    /// `SHARD REFERENCE TABLE t` / `SHARD UNREFERENCE TABLE t` (B5).
    Reference { table: String, on: bool },
    /// `SHARD HOLD COMMITS <ms>`: commit decisions on this (anchor) shard
    /// wait until `SHARD RELEASE COMMITS` or `ms` (at most 5000) pass; sent
    /// again before then, it extends the hold. For a consistent cut of the
    /// cluster (`rdb-shard backup`).
    HoldCommits { ms: u32 },
    ReleaseCommits,
    /// `SHARD HOST ROLE 'db' 'role'` / `SHARD UNHOST ROLE 'db' 'role'`: the
    /// placement hook's list of per-user-shard roles this shard admits.
    HostRole { database: String, role: String, on: bool },
    /// `SHARD FENCE REFERENCE TABLES` / `SHARD UNFENCE REFERENCE TABLES`:
    /// their writes on this shard held, as a range's are.
    FenceReference { on: bool },
    /// `SHARD SPLIT RANGE <lo> <hi> TO <shard> AS '<id>'`: the entry at which
    /// the clone that becomes `<shard>` leaves this shard's Raft group with
    /// those blocks (sharding.md §18). They must be fenced.
    Split { lo: u64, hi: u64, to: u32, id: String },
    /// `SHARD MEMBER ADD <id> AT '<addr:port>'`: a new member of this
    /// shard's Raft group, as a learner; `PROMOTE <id>` makes it a voter,
    /// `REMOVE <id>` takes it out. On the leader.
    MemberAdd { id: u64, address: String },
    MemberPromote { id: u64 },
    MemberRemove { id: u64 },
    /// `SHARD MEMBER ADDRESS <id> AT '<addr:port>'`: where a member is
    /// reached, for every member to keep.
    MemberAddress { id: u64, address: String },
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

fn parse_shard_admin(trimmed: &str, words: &[&str], original: &[&str]) -> Result<Introspect, String> {
    let block = |s: &str| -> Result<u64, String> {
        match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
            Some(h) => u64::from_str_radix(h, 16),
            None => s.parse(),
        }
        .map_err(|_| format!("{s:?} is not a block number"))
    };
    let range = || -> Result<(u64, u64), String> {
        if words.get(2).copied() != Some("RANGE") || original.len() != 5 {
            return Err(format!("the statement is `SHARD {} RANGE <lo> <hi>`", words.get(1).unwrap_or(&"")));
        }
        let (lo, hi) = (block(original[3])?, block(original[4])?);
        if lo >= hi || hi > rasterizeddb_router::shard_map::BLOCKS {
            return Err(format!("[{lo:#x}, {hi:#x}) is not a range of level-0 blocks"));
        }
        Ok((lo, hi))
    };
    let admin = match words.get(1).copied() {
        Some(kind @ ("FENCE" | "UNFENCE")) if words[2..] == ["REFERENCE", "TABLES"] => ShardAdmin::FenceReference { on: kind == "FENCE" },
        Some("SPLIT") => {
            let usage = || "the statement is `SHARD SPLIT RANGE <lo> <hi> TO <shard> AS '<id>'`".to_string();
            if words.len() != 9 || words[2] != "RANGE" || words[5] != "TO" || words[7] != "AS" {
                return Err(usage());
            }
            let (lo, hi) = (block(original[3])?, block(original[4])?);
            if lo >= hi || hi > rasterizeddb_router::shard_map::BLOCKS {
                return Err(format!("[{lo:#x}, {hi:#x}) is not a range of level-0 blocks"));
            }
            let id = original[8].trim_end_matches(';').strip_prefix('\'').and_then(|s| s.strip_suffix('\'')).ok_or_else(usage)?;
            if id.is_empty() || id.len() > 64 || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                return Err("a split's id is 1 to 64 letters, digits and dashes".to_string());
            }
            ShardAdmin::Split { lo, hi, to: original[6].parse().map_err(|_| usage())?, id: id.to_string() }
        }
        Some("MEMBER") => {
            let usage = || "the statement is `SHARD MEMBER ADD|ADDRESS <id> AT '<addr:port>'` or `SHARD MEMBER PROMOTE|REMOVE <id>`".to_string();
            let id = original.get(3).and_then(|s| s.trim_end_matches(';').parse::<u64>().ok()).filter(|id| *id > 0).ok_or_else(usage)?;
            let address = || -> Result<String, String> {
                if words.len() != 6 || words[4] != "AT" {
                    return Err(usage());
                }
                let a = original[5].trim_end_matches(';').strip_prefix('\'').and_then(|s| s.strip_suffix('\'')).ok_or_else(usage)?;
                if a.rsplit_once(':').is_none_or(|(h, p)| h.is_empty() || p.parse::<u16>().is_err()) {
                    return Err(format!("{a:?} is not ADDR:PORT"));
                }
                Ok(a.to_string())
            };
            match words[2] {
                "ADD" => ShardAdmin::MemberAdd { id, address: address()? },
                "ADDRESS" => ShardAdmin::MemberAddress { id, address: address()? },
                "PROMOTE" if words.len() == 4 => ShardAdmin::MemberPromote { id },
                "REMOVE" if words.len() == 4 => ShardAdmin::MemberRemove { id },
                _ => return Err(usage()),
            }
        }
        Some("TAKE") => range().map(|(lo, hi)| ShardAdmin::Take { lo, hi })?,
        Some("GIVE") => range().map(|(lo, hi)| ShardAdmin::Give { lo, hi })?,
        Some("FENCE") => range().map(|(lo, hi)| ShardAdmin::Fence { lo, hi })?,
        Some("UNFENCE") => range().map(|(lo, hi)| ShardAdmin::Unfence { lo, hi })?,
        Some("DECIDE") => {
            let (a, b) = (trimmed.find('\''), trimmed.rfind('\''));
            let (Some(a), Some(b)) = (a, b) else {
                return Err("the statement is `SHARD DECIDE 'gid' COMMIT|ABORT`".to_string());
            };
            let gid = trimmed[a + 1..b].to_string();
            let commit = match trimmed[b + 1..].trim().to_ascii_uppercase().as_str() {
                "COMMIT" => true,
                "ABORT" | "ROLLBACK" => false,
                _ => return Err("the statement is `SHARD DECIDE 'gid' COMMIT|ABORT`".to_string()),
            };
            ShardAdmin::Decide { gid, commit }
        }
        Some(kind @ ("REFERENCE" | "UNREFERENCE")) if words.get(2).copied() == Some("TABLE") && original.len() == 4 => {
            let raw = original[3].trim_end_matches(';');
            let table = if raw.starts_with('"') && raw.ends_with('"') && raw.len() > 1 {
                raw[1..raw.len() - 1].replace("\"\"", "\"")
            } else {
                raw.to_ascii_lowercase()
            };
            ShardAdmin::Reference { table, on: kind == "REFERENCE" }
        }
        Some("MAP") if words.get(2).copied() == Some("INSTALL") => {
            let usage = "the statement is `SHARD MAP INSTALL '<map>' [SIGNATURE '<hex>']`";
            let literal = |from: usize| -> Result<(String, usize), String> {
                let b = trimmed.as_bytes();
                let at = from + trimmed[from..].find('\'').ok_or(usage)?;
                let end = crate::core::sql_scan::string_literal_end(b, at, false);
                if end > b.len() || end < at + 2 || b[end - 1] != b'\'' {
                    return Err(usage.to_string());
                }
                Ok((trimmed[at + 1..end - 1].replace("''", "'"), end))
            };
            let (text, end) = literal(0)?;
            let rest = trimmed[end..].trim();
            let signature = if rest.is_empty() {
                None
            } else if rest.len() > 9 && rest[..9].eq_ignore_ascii_case("SIGNATURE") {
                let (sig, after) = literal(end)?;
                if !trimmed[after..].trim().is_empty() {
                    return Err(usage.to_string());
                }
                Some(sig)
            } else {
                return Err(usage.to_string());
            };
            ShardAdmin::MapInstall { text, signature }
        }
        Some("HOLD") if words.get(2).copied() == Some("COMMITS") && original.len() == 4 => {
            let ms: u32 = original[3].trim_end_matches(';').parse().map_err(|_| "the statement is `SHARD HOLD COMMITS <ms>`".to_string())?;
            if ms == 0 || ms > 5_000 {
                return Err("SHARD HOLD COMMITS takes 1 to 5000 ms; send it again to hold longer".to_string());
            }
            ShardAdmin::HoldCommits { ms }
        }
        Some("RELEASE") if words.get(2).copied() == Some("COMMITS") && words.len() == 3 => ShardAdmin::ReleaseCommits,
        Some(kind @ ("HOST" | "UNHOST")) if words.get(2).copied() == Some("ROLE") => {
            let usage = || format!("the statement is `SHARD {kind} ROLE '<database>' '<role>'`");
            let b = trimmed.as_bytes();
            let mut names = Vec::new();
            let mut at = 0;
            while let Some(off) = trimmed[at..].find('\'') {
                let start = at + off;
                let end = crate::core::sql_scan::string_literal_end(b, start, false);
                if end > b.len() || end < start + 2 || b[end - 1] != b'\'' {
                    return Err(usage());
                }
                names.push(trimmed[start + 1..end - 1].replace("''", "'"));
                at = end;
            }
            if names.len() != 2 || names.iter().any(|n| n.is_empty()) || !trimmed[at..].trim().trim_end_matches(';').trim().is_empty() {
                return Err(usage());
            }
            ShardAdmin::HostRole { database: names[0].clone(), role: names[1].clone(), on: kind == "HOST" }
        }
        _ => return Err("SHARD takes TAKE, GIVE, FENCE or UNFENCE RANGE, FENCE or UNFENCE REFERENCE TABLES, SPLIT, MEMBER, MAP INSTALL, DECIDE, HOLD COMMITS or RELEASE COMMITS".to_string()),
    };
    Ok(Introspect::ShardAdmin(admin))
}

/// Whether this statement belongs to the introspection surface.
///
/// Checked ahead of the DDL and DML prefixes, and *after* the filter,
/// replication and backup surfaces, each of which owns a longer `SHOW` phrase
/// of its own. `SHOW FILTER` must not be read here as a `SHOW` of something
/// called `FILTER`.
pub fn is_introspect_statement(sql: &str) -> bool {
    parse(sql).is_some()
}

/// Recognises an introspection statement, or `None` when it is something else.
///
/// A statement that starts like one of these and then goes wrong returns
/// `Some(Err(..))` rather than `None`, so the caller reports which clause was
/// unusable instead of a bare "unsupported query".
pub fn parse(sql: &str) -> Option<Result<Introspect, String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    // Asked of every statement, whose words may be millions: the first one
    // says whether it can be one of these.
    let first = trimmed.split_whitespace().next()?;
    if !["DESCRIBE", "DESC", "RESET", "SET", "SHARD", "SHOW"].iter().any(|w| first.eq_ignore_ascii_case(w)) {
        return None;
    }
    // A setting's value may be long too.
    if first.eq_ignore_ascii_case("RESET") || first.eq_ignore_ascii_case("SET") {
        let second = trimmed.split_whitespace().nth(1)?;
        if !second.eq_ignore_ascii_case("QUERY") && !second.eq_ignore_ascii_case("CONFIG") {
            return None;
        }
    }
    let upper = trimmed.to_ascii_uppercase();
    let words: Vec<&str> = upper.split_whitespace().collect();
    let original: Vec<&str> = trimmed.split_whitespace().collect();

    // `DESCRIBE t` / `DESC t`, which every console offers and which is the
    // shortest way to ask what a table holds.
    if matches!(words.first().copied(), Some("DESCRIBE") | Some("DESC")) {
        return Some(relation_after(trimmed, 1, words[0]).map(Introspect::Columns));
    }

    // `RESET QUERY STATS`. The only `RESET` this surface owns; every other one
    // is a runtime parameter the wire protocol answers for itself.
    if words.first().copied() == Some("RESET") && words.get(1).copied() == Some("QUERY") {
        return match (words.get(2).copied(), words.len()) {
            (Some("STATS"), 3) => Some(Ok(Introspect::ResetQueryStats)),
            _ => Some(Err("the statement is `RESET QUERY STATS`".to_string())),
        };
    }

    if words.first().copied() == Some("SET") && words.get(1).copied() == Some("CONFIG") {
        // Everything after `SET CONFIG`, from the original so the value keeps
        // its case: a path or a peer address is not case-insensitive.
        // Both keywords are ASCII, and `words` already matched them, so
        // slicing past them cannot land inside a character.
        let rest = trimmed["SET".len()..].trim_start();
        let rest = rest["CONFIG".len()..].trim_start();
        let Some((key, value)) = rest.split_once('=') else {
            return Some(Err("SET CONFIG needs `key = value`".to_string()));
        };
        let key = key.trim().to_ascii_lowercase();
        let value = value
            .trim()
            .trim_matches('\'')
            .trim_matches('"')
            .to_string();
        if key.is_empty() {
            return Some(Err("SET CONFIG names no key".to_string()));
        }
        return Some(Ok(Introspect::SetConfig { key, value }));
    }

    if words.first().copied() == Some("SHARD") {
        return Some(parse_shard_admin(trimmed, &words, &original));
    }

    if words.first().copied() != Some("SHOW") {
        return None;
    }

    match words.get(1).copied() {
        Some("TABLES") => {
            if words.len() > 2 {
                return Some(Err(format!(
                    "SHOW TABLES takes no arguments; unexpected {:?}",
                    original[2]
                )));
            }
            Some(Ok(Introspect::Tables))
        }
        // `SHOW STATS` is the short spelling of `SHOW DATABASE STATS`.
        Some("STATS") if words.len() == 2 => Some(Ok(Introspect::DatabaseStats)),
        Some("PROFILES") if words.len() == 2 => Some(Ok(Introspect::Profiles)),
        Some("DATABASE") if words.get(2).copied() == Some("STATS") => {
            if words.len() > 3 {
                return Some(Err(format!(
                    "SHOW DATABASE STATS takes no arguments; unexpected {:?}",
                    original[3]
                )));
            }
            Some(Ok(Introspect::DatabaseStats))
        }
        Some("DATABASE") if words.get(2).copied() == Some("QUOTA") && words.len() == 3 => Some(Ok(Introspect::DatabaseQuota)),
        Some("TABLE") if words.get(2).copied() == Some("STATS") => {
            Some(relation_after(trimmed, 3, "SHOW TABLE STATS").map(Introspect::TableStats))
        }
        Some("SCHEMA") if words.get(2).copied() == Some("FINGERPRINT") => {
            Some(relation_after(trimmed, 3, "SHOW SCHEMA FINGERPRINT").map(Introspect::SchemaFingerprint))
        }
        Some("SHARD") if words.get(2).copied() == Some("DECISION") => {
            match (trimmed.find('\''), trimmed.rfind('\'')) {
                (Some(a), Some(b)) if b > a => Some(Ok(Introspect::Decision(trimmed[a + 1..b].to_string()))),
                _ => Some(Err("the statement is `SHOW SHARD DECISION 'gid'`".to_string())),
            }
        }
        Some("PREPARED") if words.get(2).copied() == Some("TRANSACTIONS") && words.len() == 3 => {
            Some(Ok(Introspect::PreparedTransactions))
        }
        Some("SHARD") if words.get(2).copied() == Some("CLOCK") && words.len() == 3 => Some(Ok(Introspect::ShardClock)),
        Some("SHARD") if words.get(2).copied() == Some("MEMBERS") && words.len() == 3 => Some(Ok(Introspect::ShardMembers)),
        Some("SHARD") if words.get(2).copied() == Some("SPLIT") && words.len() == 3 => Some(Ok(Introspect::ShardSplit)),
        Some("SHARD") if words.get(2).copied() == Some("LOAD") => {
            if words.len() > 3 {
                return Some(Err("SHOW SHARD LOAD takes no arguments".to_string()));
            }
            Some(Ok(Introspect::ShardLoad))
        }
        Some("SHARDS") => {
            if words.len() > 2 {
                return Some(Err("SHOW SHARDS takes no arguments".to_string()));
            }
            Some(Ok(Introspect::Shards))
        }
        Some("DECLARED") if words.get(2).copied() == Some("PARTITIONS") => {
            if words.len() > 3 {
                return Some(Err("SHOW DECLARED PARTITIONS takes no arguments".to_string()));
            }
            Some(Ok(Introspect::DeclaredPartitions))
        }
        Some("PARTITIONS") => Some(relation_after(trimmed, 2, "SHOW PARTITIONS").map(Introspect::Partitions)),
        Some("COLUMNS") => {
            // `SHOW COLUMNS FROM t`, and the bare `SHOW COLUMNS t`.
            let index = if words.get(2).copied() == Some("FROM") {
                3
            } else {
                2
            };
            Some(relation_after(trimmed, index, "SHOW COLUMNS").map(Introspect::Columns))
        }
        // `SHOW BACKUPS` belongs to the backup surface and is left to it; this
        // is the *status* of that surface, which is a different question and
        // one that has to be answerable even when there is no catalogue to
        // list — including when the server was built without the feature at
        // all. A console cannot tell "no backups yet" from "backups are not
        // configured" from "this binary cannot do backups" otherwise, and those
        // want three different things done about them.
        Some("BACKUP") if words.get(2).copied() == Some("STATUS") => {
            if words.len() > 3 {
                return Some(Err(format!(
                    "SHOW BACKUP STATUS takes no arguments; unexpected {:?}",
                    original[3]
                )));
            }
            Some(Ok(Introspect::BackupStatus))
        }
        // `SHOW QUERIES` and `SHOW QUERIES 50`. The count is a cap on what is
        // returned, not on what is kept — the ring's size is
        // `SET CONFIG query_stats.recent`.
        Some("QUERIES") => match original.get(2) {
            None => Some(Ok(Introspect::RecentQueries(None))),
            Some(count) if original.len() == 3 => match count.parse::<u64>() {
                Ok(n) => Some(Ok(Introspect::RecentQueries(Some(n)))),
                Err(_) => Some(Err(format!(
                    "SHOW QUERIES takes a row count, and `{}` is not one",
                    count
                ))),
            },
            Some(_) => Some(Err("SHOW QUERIES takes at most a row count".to_string())),
        },
        Some("QUERY") if words.get(2).copied() == Some("STATS") => {
            if words.len() > 3 {
                return Some(Err(format!(
                    "SHOW QUERY STATS takes no arguments; unexpected {:?}",
                    original[3]
                )));
            }
            Some(Ok(Introspect::QueryStats))
        }
        Some("CHECKS") => {
            if words.len() > 2 {
                return Some(Err(format!("SHOW CHECKS takes no arguments; unexpected {:?}", original[2])));
            }
            Some(Ok(Introspect::Checks))
        }
        Some("SCHEMA") if words.get(2).copied() == Some("MAP") => {
            if words.len() > 3 {
                return Some(Err(format!(
                    "SHOW SCHEMA MAP takes no arguments; unexpected {:?}",
                    original[3]
                )));
            }
            Some(Ok(Introspect::SchemaMap))
        }
        Some("CONFIG") => match words.get(2).copied() {
            None => Some(Ok(Introspect::Config)),
            Some("KEYS") if words.len() == 3 => Some(Ok(Introspect::ConfigKeys)),
            Some(other) => Some(Err(format!(
                "unknown SHOW CONFIG form `{}`: try SHOW CONFIG or SHOW CONFIG KEYS",
                other
            ))),
        },
        _ => None,
    }
}

/// The one relation a statement names past its first `words` words.
fn relation_after(statement: &str, words: usize, what: &str) -> Result<String, String> {
    let mut rest = statement.trim_start();
    for _ in 0..words {
        rest = rest[rest.find(char::is_whitespace).unwrap_or(rest.len())..].trim_start();
    }
    let rest = rest.trim().trim_end_matches([',', ';']).trim_end();
    if rest.is_empty() {
        return Err(format!("{what} names no table"));
    }
    relation_name(rest).ok_or_else(|| format!("{what} takes one table name"))
}

/// The relation `text` names, without its quotes and its schema; `None` for
/// anything but one name.
///
/// Consoles quote every identifier, so the name arrives as `"users"` or
/// `"public"."users"` rather than `users`. A quoted name may hold a space
/// or a dot: cut at either, `"Mixed Case"` was two names and `"a.b"` was
/// `b"`. It is as a stored name is (`sql_scan::stored_identifier`).
///
/// After `FROM`, a view arrives as the query it is with its name for the
/// alias (`rql::views::expand`): `(SELECT …) AS v`.
fn relation_name(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    if bytes.first() == Some(&b'(') {
        let after = text[crate::core::sql_scan::matching_close(text, 0)? + 1..].trim_start();
        let alias = after.get(..2).filter(|w| w.eq_ignore_ascii_case("AS")).map(|_| after[2..].trim_start())?;
        return if alias.starts_with('(') { None } else { relation_name(alias) };
    }
    let mut at = 0usize;
    loop {
        let (part, end) = if bytes.get(at) == Some(&b'"') {
            let end = crate::core::sql_scan::quoted_end(bytes, at, b'"');
            if end < at + 3 || end > text.len() || bytes[end - 1] != b'"' {
                return None;
            }
            (crate::core::sql_scan::stored_identifier(&text[at + 1..end - 1].replace("\"\"", "\"")).into_owned(), end)
        } else {
            let end = at + text[at..].find(|c: char| c.is_whitespace() || matches!(c, '.' | '"' | '(' | ',' | ';')).unwrap_or(text.len() - at);
            if end == at {
                return None;
            }
            (text[at..end].to_string(), end)
        };
        match bytes.get(end) {
            None => return Some(part),
            Some(b'.') => at = end + 1,
            Some(_) => return None,
        }
    }
}

/// A stored name as it was written, for a console to show.
fn shown(name: &str) -> String {
    crate::core::sql_scan::shown_spaces(name).to_string()
}

/// `name` as the database holds it: as written, or folded when only that is
/// there, as PostgreSQL folds a name with no quotes.
fn stored_name(database: &Database, name: &str) -> String {
    let there = |name: &str| database.relation(name).is_some() || database.names_a_view(name);
    let folded = name.to_ascii_lowercase();
    if !there(name) && there(&folded) { folded } else { name.to_string() }
}

// ---------------------------------------------------------------------------
// Result shapes
// ---------------------------------------------------------------------------

/// The columns each statement's result set carries.
///
/// The wire protocol describes a row before it sends one, and these rows belong
/// to no relation, so their names come from the statement rather than a schema.
pub fn result_fields(statement: &Introspect) -> Option<Vec<(String, DbType)>> {
    let text = |name: &str| (name.to_string(), DbType::STRING);
    let number = |name: &str| (name.to_string(), DbType::I64);
    let flag = |name: &str| (name.to_string(), DbType::BOOL);
    let real = |name: &str| (name.to_string(), DbType::F64);
    let signed = |name: &str| (name.to_string(), DbType::I64);

    Some(match statement {
        // A metric per row rather than a column per metric: the set of metrics
        // grows, and a console that renders `(name, value)` keeps working when
        // it does, where one keyed on a fixed column list does not.
        Introspect::DatabaseStats | Introspect::TableStats(_) | Introspect::BackupStatus => {
            vec![text("metric"), text("value"), text("detail")]
        }
        Introspect::Profiles => vec![
            text("profile"),
            text("title"),
            text("active"),
            text("setting"),
            text("value"),
            text("required"),
            text("why"),
            text("summary"),
            text("tradeoff"),
        ],
        Introspect::Tables => vec![
            text("table_name"),
            // Second, not last: it is an identity, not a measurement, and a
            // console reading the list wants to know what a table *is* before
            // it reads how big it is.
            text("storage"),
            number("row_slots"),
            number("columns"),
            number("data_bytes"),
            number("pointer_bytes"),
            number("index_bytes"),
            number("total_bytes"),
            number("reclaimable_bytes"),
            flag("filters_ready"),
            flag("immutable"),
            text("primary_key"),
        ],
        // `lo` and `hi` are text: the hash space is `[0, 2^64)`, so the last
        // partition's `hi` does not fit a BIGINT, and a `lo` past 2^63 would
        // read as negative. Hex, as the map log and the design write them.
        Introspect::ShardAdmin(_) => vec![text("result")],
        // `limit_bytes` is NULL for a database without a limit; `state` is
        // `ok`, `full` (writes refused) or `unlimited`.
        Introspect::DatabaseQuota => {
            vec![text("database"), number("used_bytes"), number("limit_bytes"), text("state"), number("refused_writes")]
        }
        Introspect::PreparedTransactions => vec![text("gid"), number("transaction")],
        Introspect::Decision(_) => vec![text("decision")],
        Introspect::ShardMembers => vec![
            ("id".to_string(), DbType::I64),
            // `leader`, `voter`, `witness` or `learner`.
            ("role".to_string(), DbType::STRING),
            ("self".to_string(), DbType::BOOL),
            // NULL: this node was not told (its own, or a member's its flags
            // do not name).
            ("address".to_string(), DbType::STRING),
            // How far its log matches, on the leader; its own on any node.
            ("matched".to_string(), DbType::I64),
            ("last_index".to_string(), DbType::I64),
        ],
        Introspect::ShardSplit => vec![
            // `source` or `clone`.
            ("side".to_string(), DbType::STRING),
            // `copying` (a clone not split off), `split` (the source, its
            // blocks fenced) or `detached` (a clone on its own).
            ("state".to_string(), DbType::STRING),
            ("shard".to_string(), DbType::I64),
            ("lo".to_string(), DbType::STRING),
            ("hi".to_string(), DbType::STRING),
            ("id".to_string(), DbType::STRING),
        ],
        // `clock` and `last_commit` are NULL while `stamping` is `off`.
        Introspect::ShardClock => vec![
            text("stamping"),
            number("clock"),
            number("clock_ms"),
            number("last_commit"),
            number("prepared"),
            number("open_snapshots"),
        ],
        Introspect::SchemaFingerprint(_) => vec![text("table_name"), text("fingerprint"), number("schema_epoch")],
        Introspect::ShardLoad => vec![
            text("table_name"),
            number("pid"),
            text("lo_block"),
            text("hi_block"),
            number("row_slots"),
            number("total_bytes"),
            number("statements"),
        ],
        // Block ranges as hex text, as SHOW PARTITIONS writes points.
        Introspect::Shards => vec![
            number("shard_id"),
            flag("this_shard"),
            text("address"),
            text("standbys"),
            number("ranges"),
            number("blocks"),
            number("map_epoch"),
            text("cluster_id"),
            text("map_digest"),
        ],
        Introspect::DeclaredPartitions => vec![
            text("parent"),
            text("partition"),
            text("strategy"),
            text("key_columns"),
            text("bound"),
        ],
        Introspect::Partitions(_) => vec![
            number("pid"),
            text("lo"),
            text("hi"),
            text("location"),
            text("state"),
            number("row_slots"),
            number("total_bytes"),
        ],
        Introspect::Columns(_) => vec![
            number("position"),
            text("column_name"),
            text("data_type"),
            number("size"),
            number("offset"),
            flag("nullable"),
            flag("is_unique"),
            flag("is_primary_key"),
            text("default_expression"),
            flag("is_indexed"),
            flag("zone_bounds"),
            text("json_table"),
            flag("is_dropped"),
            // Whether the scan filters are built for the column (`SET FILTER`),
            // which `is_indexed` said until it was given the indexes.
            flag("filter_indexed"),
        ],
        // What ran, what it cost, and how much of the table it had to read.
        // `rows_scanned` against `rows` is the ratio that says why a statement
        // is slow *when it is scan-bound*; `materialised` is the other cost
        // centre, and a statement can be expensive for either reason or both.
        // They are separate columns rather than one because they are different
        // kinds of number — `rows_scanned` means something against `rows` as a
        // ratio, a materialisation count means something on its own and has no
        // denominator. See `core::query_stats` for what is and is not counted.
        Introspect::RecentQueries(_) => vec![
            text("started_at"),
            real("duration_ms"),
            number("rows"),
            number("rows_scanned"),
            number("materialised"),
            real("materialised_ms"),
            text("status"),
            text("database"),
            text("username"),
            text("statement"),
            text("error"),
        ],
        Introspect::QueryStats => vec![
            signed("queryid"),
            number("calls"),
            real("total_ms"),
            real("mean_ms"),
            real("min_ms"),
            real("max_ms"),
            real("stddev_ms"),
            number("rows"),
            number("rows_scanned"),
            number("materialised"),
            real("materialised_ms"),
            number("errors"),
            text("last_seen"),
            text("statement"),
            // Last, so the columns before it keep their places.
            text("database"),
            // The latest failure's code and message, empty when none: the
            // statements a server refused as unsupported (0A000) or could
            // not parse (42601) are found by these.
            text("last_sqlstate"),
            text("last_error"),
        ],
        Introspect::ResetQueryStats => vec![text("result")],
        Introspect::Checks => vec![text("table_name"), text("constraint_name"), text("status"), text("reason"), text("expression")],
        Introspect::SchemaMap => vec![
            text("kind"),
            text("from_table"),
            text("from_column"),
            text("to_table"),
            text("to_column"),
            text("constraint_name"),
            text("on_delete"),
            text("on_update"),
            text("deferral"),
        ],
        Introspect::Config | Introspect::ConfigKeys => vec![
            text("section"),
            text("key"),
            text("value"),
            flag("hot_reload"),
            text("set_with"),
            text("help"),
            // A startup key's value saved for the next start, when it differs
            // from the running one; empty otherwise.
            text("pending"),
            text("options"),
            // default | command line | saved, for a startup key; empty for a
            // hot one, which SET CONFIG changes in place.
            text("source"),
        ],
        // Reports what it changed, so a console can echo it.
        Introspect::SetConfig { .. } => vec![text("result")],
    })
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

pub async fn execute(statement: &Introspect, database: &Arc<Database>) -> Vec<u8> {
    match statement {
        Introspect::DatabaseStats => match database_stats(database).await {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::Tables => match tables(database).await {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::TableStats(name) => match table_stats(database, name).await {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::DeclaredPartitions => {
            match crate::core::rql::declared_partitions::listing(database).await {
                Ok(list) => rows(
                    list.into_iter()
                        .map(|r| row(&r.map(Cell::Text)))
                        .collect(),
                ),
                Err(e) => failure(&e),
            }
        }
        Introspect::Partitions(name) => match partitions(database, name).await {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::Shards => rows(shards()),
        Introspect::Decision(gid) => match decision_rows(gid) {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::DatabaseQuota => rows(database_quota(database).await),
        Introspect::ShardClock => rows(shard_clock()),
        Introspect::ShardMembers => rows(shard_members()),
        Introspect::ShardSplit => match shard_split() {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::PreparedTransactions => match prepared_transactions(database) {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::ShardAdmin(admin) => match shard_admin(database, admin).await {
            Ok(line) => rows(vec![row(&[Cell::Text(line)])]),
            Err(e) => failure(&e),
        },
        Introspect::SchemaFingerprint(name) => match schema_fingerprint(database, name) {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::ShardLoad => match shard_load(database).await {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::Columns(name) => match columns(database, name).await {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::SchemaMap => match schema_map(database) {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::Checks => rows(checks(database)),
        Introspect::RecentQueries(limit) => match recent_queries(*limit, &database.name) {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::QueryStats => match query_stats(&database.name) {
            Ok(r) => rows(r),
            Err(e) => failure(&e),
        },
        Introspect::ResetQueryStats => match reset_query_stats() {
            Ok(message) => rows(vec![row(&[Cell::Text(message)])]),
            Err(e) => failure(&e),
        },
        Introspect::BackupStatus => rows(backup_status(database).await),
        Introspect::Profiles => rows(profile_rows()),
        Introspect::Config => rows(config(database)),
        Introspect::ConfigKeys => rows(config_keys()),
        Introspect::SetConfig { key, value } => match set_config(database, key, value).await {
            Ok(message) => rows(vec![row(&[Cell::Text(message)])]),
            Err(e) => failure(&e),
        },
    }
}

/// `SHOW PROFILES`: one row per setting of each profile.
fn profile_rows() -> Vec<Row> {
    let active = crate::profiles::active();
    let mut out = Vec::new();
    for p in crate::profiles::PROFILES {
        let on = active.contains(&p.name);
        for s in p.settings {
            out.push(row(&[
                Cell::Text(p.name.to_string()),
                Cell::Text(p.title.to_string()),
                Cell::Text(on.to_string()),
                Cell::Text(format!("--{}", s.flag)),
                Cell::Text(s.value.to_string()),
                Cell::Text(s.hard.to_string()),
                Cell::Text(s.why.to_string()),
                Cell::Text(p.summary.to_string()),
                Cell::Text(p.tradeoff.to_string()),
            ]));
        }
    }
    out
}

/// Every file a table owns, and how large each is.
#[derive(Default)]
struct TableSizes {
    data: u64,
    pointers: u64,
    schema: u64,
    filters: u64,
    sequence: u64,
    /// A partitioned table's map log; 0 for a plain table.
    map: u64,
}

impl TableSizes {
    fn total(&self) -> u64 {
        self.data + self.pointers + self.schema + self.filters + self.sequence + self.map
    }

    /// Pointer records written, which bounds the live rows from above. See the
    /// module docs for why this is not a row count.
    fn row_slots(&self) -> u64 {
        self.pointers / ROW_POINTER_RECORD_LEN as u64
    }
}

/// Errs on a partition shell, whose files are its partitions'.
async fn sizes_of<S: StorageIO>(table: &crate::core::row::table::Table<S>) -> Result<TableSizes, String> {
    let data = table.data().map_err(|e| e.to_string())?;
    Ok(TableSizes {
        data: data.io_rows.get_len().await,
        pointers: data.io_pointers.get_len().await,
        schema: table.io_schema.get_len().await,
        // The index-store files since B14 retired `_flt.db` (§10, RV21).
        filters: table.index_store_bytes().map_err(|e| e.to_string())?,
        sequence: data.ids.io.get_len().await,
        map: 0,
    })
}

/// Every table's name: those in `tables`, and any partitioned table whose
/// schema could not be read, which has no shell there. Leaving it out would
/// list a subset; listed, its figures refuse with the reason.
fn table_names(database: &Database) -> Vec<String> {
    database.relation_names()
}

type DbTable = crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>;

/// What the reclamation service has done, summed over a partitioned table's
/// partitions. Each `last_*` is then the sum of every partition's own most
/// recent run.
#[derive(Default)]
struct VacuumFigures {
    runs: u64,
    compactions: u64,
    deferrals: u64,
    full_untruncated: u64,
    last_live_bytes: u64,
    last_dead_bytes: u64,
    last_reclaimed_bytes: u64,
    total_reclaimed_bytes: u64,
    panics: u64,
}

impl VacuumFigures {
    fn add(&mut self, stats: &crate::core::vacuum::VacuumStats) {
        self.runs += stats.runs.load(Ordering::Relaxed);
        self.compactions += stats.compactions.load(Ordering::Relaxed);
        self.deferrals += stats.deferrals.load(Ordering::Relaxed);
        self.full_untruncated += stats.full_untruncated.load(Ordering::Relaxed);
        self.last_live_bytes += stats.last_live_bytes.load(Ordering::Relaxed);
        self.last_dead_bytes += stats.last_dead_bytes.load(Ordering::Relaxed);
        self.last_reclaimed_bytes += stats.last_reclaimed_bytes.load(Ordering::Relaxed);
        self.total_reclaimed_bytes += stats.total_reclaimed_bytes.load(Ordering::Relaxed);
        self.panics += stats.panics.load(Ordering::Relaxed);
    }
}

/// A partitioned table's own figures, for `SHOW TABLE STATS`.
struct PartitionFigures {
    key: Vec<String>,
    declared: u32,
    materialized: u32,
    epoch: u64,
    route_v: u16,
}

/// Where a table's rows are and what they cost: a plain table's own files
/// and counters, or a partitioned table's summed over its materialized
/// partitions, with its parent files counted once. These are phase 2a's
/// running totals: one atomic load per file per partition, never a scan.
struct RowFigures {
    sizes: TableSizes,
    kind: String,
    location: String,
    last_row_id: u64,
    /// Live rows as a vacuum sweep last measured them, carried forward
    /// (`RelationTotals::swept_live`). `None` until measured.
    swept_live: Option<u64>,
    reclaimable: u64,
    filters_ready: bool,
    vacuum_enabled: bool,
    vacuum: VacuumFigures,
    in_place_updates: u64,
    /// A compaction holds the table, or for a partitioned table any partition.
    hard_locked: bool,
    /// A plain table's rows provider, for what only a provider can say (its
    /// key/value family, its mirrors). `None` for a partitioned table.
    plain_rows: Option<Arc<crate::core::storage_providers::backend::DbStorageProvider>>,
    partitioned: Option<PartitionFigures>,
}

/// The figures of `relation`. Errs when it cannot serve data (a broken
/// partitioned table, or a shell with no partitioned entry) rather than
/// reporting it empty.
/// `(filters_ready, vacuum_enabled)` as `SHOW TABLE` reports them for
/// `name`, for tests.
#[cfg(test)]
pub(crate) async fn row_figures_for_tests(database: &Arc<Database>, name: &str) -> Result<(bool, bool), String> {
    let relation = database.relation(name).ok_or_else(|| format!("no relation {name}"))?;
    let f = figures(&relation).await?;
    Ok((f.filters_ready, f.vacuum_enabled))
}

async fn figures(relation: &Relation) -> Result<RowFigures, String> {
    let e = |e: std::io::Error| e.to_string();
    match relation {
        Relation::Plain(table) => {
            let sizes = sizes_of(table).await?;
            let data = table.data().map_err(e)?;
            let mut vacuum = VacuumFigures::default();
            vacuum.add(&data.vacuum_stats);
            let swept_live = data.vacuum_stats.live_rows().map(|live| live.min(sizes.row_slots()));
            Ok(RowFigures {
                sizes,
                kind: data.io_rows.kind().to_string(),
                location: data.io_rows.location(),
                last_row_id: data.ids.last_row_id.load(Ordering::Relaxed),
                swept_live,
                reclaimable: data.free_space.free_bytes(),
                filters_ready: table.filters_ready().map_err(e)?,
                vacuum_enabled: data.free_space.is_enabled(),
                vacuum,
                in_place_updates: table.in_place_column_updates(),
                hard_locked: table.hard_locked.load(Ordering::Relaxed),
                plain_rows: Some(data.io_rows.clone()),
                partitioned: None,
            })
        }
        Relation::Partitioned(table) => {
            let totals = table.totals().await.map_err(e)?;
            // The open partitions' in-memory figures; a closed one has none
            // (its sizes are in `totals`, from its files).
            let epoch = table.epoch().map_err(e)?;
            let parts = table.open_partitions_now();
            let mut reclaimable = 0;
            let mut filters_ready = true;
            let mut vacuum_enabled = true;
            let mut vacuum = VacuumFigures::default();
            let mut in_place_updates = 0;
            let mut hard_locked = false;
            for (_, part) in &parts {
                in_place_updates += part.in_place_column_updates();
                hard_locked |= part.hard_locked.load(Ordering::Relaxed);
                reclaimable += part.reclaimable_bytes().map_err(e)?;
                filters_ready &= part.filters_ready().map_err(e)?;
                vacuum_enabled &= part.vacuum_enabled().map_err(e)?;
                vacuum.add(part.vacuum_stats().map_err(e)?);
            }
            if parts.is_empty() {
                // What a partition opened or materialized now would get.
                vacuum_enabled = table.vacuum_setting().unwrap_or_else(crate::vacuum_enabled);
            }
            // A closed partition's filter is not loaded (its next open builds
            // or loads it), so it is not ready: never reported ready because
            // nothing open said otherwise (phase 3 P5b).
            if parts.len() < table.materialized_pids().map_err(e)?.len() {
                filters_ready = false;
            }
            let schema = &table.shell().schema;
            let key = table
                .spec()
                .map_err(e)?
                .levels()
                .iter()
                .map(|level| {
                    schema
                        .fields
                        .iter()
                        .find(|f| !f.is_deleted && f.write_order as u32 == level.write_order)
                        .map(|f| f.name.clone())
                        .unwrap_or_else(|| format!("#{}", level.write_order))
                })
                .collect();
            let io_schema = &table.shell().io_schema;
            Ok(RowFigures {
                sizes: TableSizes {
                    data: totals.data,
                    pointers: totals.pointers,
                    schema: totals.schema,
                    filters: totals.filters,
                    sequence: totals.ids,
                    map: totals.map,
                },
                kind: io_schema.kind().to_string(),
                location: io_schema.location(),
                last_row_id: totals.ids_handed_out,
                swept_live: totals.swept_live,
                reclaimable,
                filters_ready,
                vacuum_enabled,
                vacuum,
                in_place_updates,
                hard_locked,
                plain_rows: None,
                partitioned: Some(PartitionFigures {
                    key,
                    declared: totals.declared,
                    materialized: totals.materialized,
                    epoch: epoch.epoch,
                    route_v: table.route_v().await.map_err(e)?,
                }),
            })
        }
    }
}

async fn tables(database: &Arc<Database>) -> Result<Vec<Row>, String> {
    // Names are copied out first so no shard guard is held across the awaits
    // below: a `get_len` on a slow filesystem would otherwise block every
    // CREATE/DROP that hashes to the same shard for as long as it takes.
    // Engine-internal relations are left out. A `__cte_…`/`__cat_…` scratch
    // table exists only while one statement runs, and a `__json_…` shadow
    // table holds the shredded fields of a JSON column — none is a relation
    // anybody wrote or can use. Listed, they appeared and vanished between
    // refreshes of a client's table list, and a client that clicked one
    // queried a table that was already gone.
    let mut names: Vec<String> = table_names(database)
        .into_iter()
        .filter(|name| !name.starts_with("__"))
        .collect();
    names.sort();

    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let Some(relation) = database.relation(&name) else {
            continue;
        };
        let figures = figures(&relation).await?;
        let sizes = &figures.sizes;
        let schema = relation.schema();
        let visible = schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .count();

        out.push(row(&[
            Cell::Text(shown(&name)),
            // The backend holding the row data. Every file of a table is opened
            // from one seed, so this is the table's answer and not just this
            // file's — `SHOW TABLE STATS` reports where it is.
            Cell::Text(figures.kind.clone()),
            Cell::Number(sizes.row_slots()),
            Cell::Number(visible as u64),
            Cell::Number(sizes.data),
            Cell::Number(sizes.pointers),
            Cell::Number(sizes.filters),
            Cell::Number(sizes.total()),
            Cell::Number(figures.reclaimable),
            Cell::Flag(figures.filters_ready),
            Cell::Flag(schema.is_immutable),
            // Every column of the key, comma-separated: a composite key read
            // as the single-column field showed blank, as though it was lost.
            Cell::Text(
                crate::core::rql::unique_key::primary_key_of(&schema)
                    .map(|k| shown(&k.columns.join(", ")))
                    .unwrap_or_default(),
            ),
        ]));
    }
    Ok(out)
}

/// `SHOW DATABASE QUOTA`. The session's own database is measured now, so
/// space just given back shows (and its writes go on) at once.
async fn database_quota(database: &Arc<Database>) -> Vec<Row> {
    use crate::core::tenant_quota;
    let line = |name: &str, used: u64, limit: Option<u64>, refused: u64| {
        let state = match limit {
            Some(limit) if used >= limit => "full",
            Some(_) => "ok",
            None => "unlimited",
        };
        row(&[
            Cell::Text(name.to_string()),
            Cell::Number(used),
            limit.map_or(Cell::Null, Cell::Number),
            Cell::Text(state.to_string()),
            Cell::Number(refused),
        ])
    };
    let policy = crate::core::policy_hooks::tenancy();
    let limit = tenant_quota::enabled().then(|| policy.limits(&database.name).max_bytes).flatten();
    let used = crate::core::tenant_limits::stored_bytes(database).await;
    if let Some(limit) = limit {
        tenant_quota::record(&database.name, used, limit);
    }
    let refused = tenant_quota::usage_of(&database.name).map_or(0, |u| u.refusals);
    let mut out = vec![line(&database.name, used, limit, refused)];
    // Both who logged in and who the statement runs as: neither a SET ROLE nor
    // a function's owner shows a session more than its own database.
    let is_admin = |v: crate::core::cancel::Viewer| {
        policy.is_process_admin(&crate::core::policy_hooks::SessionContext {
            role: &v.user,
            database: &database.name,
            protocol: "",
            superuser: v.superuser,
        })
    };
    let admin = crate::core::cancel::viewer().is_some_and(is_admin) && crate::core::cancel::reader().is_some_and(is_admin);
    if admin {
        for u in tenant_quota::usage().iter().filter(|u| u.database != database.name) {
            out.push(line(&u.database, u.used, Some(u.limit), u.refusals));
        }
    }
    out
}

/// The whole database, as one metric per row.
///
/// # What this deliberately does not report
///
/// **Settings.** `wal_enabled`, `batch_size`, `filter_min_pruning_ratio` and
/// the rest of the knobs used to be here. They are not measurements: they say
/// what this server was told to do, they do not change while it runs, and every
/// one of them is already reported by `SHOW CONFIG` — which is also the only
/// place they can be *changed*. Listed here as well they were most of the rows,
/// which pushed the figures that actually move off the page, and a console
/// showing a constant beside the sizes invites reading it as a statistic.
///
/// **Internal ids and internal relations.** The database's own id and the
/// replication node id name this process to the engine; nothing a client can
/// do depends on either. And the `__…` tables — a JSON column's shadow table, a
/// CTE's temporary relation — are counted by neither `tables` nor `columns`,
/// because `SHOW TABLES` does not list them and a front page that disagreed
/// with the table list about how many tables exist is a front page nobody
/// trusts.
///
/// The byte totals still cover **every** file the database owns, shadow tables
/// included. That is what the disk actually holds, and a size that left them
/// out would be wrong in the direction that matters.
async fn database_stats(database: &Arc<Database>) -> Result<Vec<Row>, String> {
    database_stats_for(database, sees_the_server(database)).await
}

/// Whether the session may be told the server's paths and process-wide
/// counters: anyone without a tenancy policy, and with one its operator.
fn sees_the_server(database: &Database) -> bool {
    crate::core::policy_hooks::session_may_use(
        &database.name,
        crate::core::policy_hooks::ProcessSurface::StoragePaths,
    )
}

/// The statistics that say where the server keeps its files, or count what
/// every database of the process does: one customer's activity to another.
/// The texts among them name files by path.
fn of_the_server(metric: &str) -> bool {
    matches!(
        metric,
        "location"
            | "storage_location"
            | "kv_store"
            | "wal_poison_reason"
            | "wal_last_checkpoint_error"
            | "data_flush_failure"
            | "statements_recorded"
            | "query_cache_hits"
            | "query_cache_misses"
            | "query_cache_entries"
            | "auto_compactions"
            | "auto_compactions_skipped_busy"
    ) || metric.starts_with("wal_location:")
}

/// How many seconds the session of `database` longest in its transaction has
/// been in it, and which session that is.
fn oldest_transaction(database: &str) -> (u64, String) {
    let oldest = crate::core::cancel::activities()
        .into_iter()
        .filter(|(_, a)| a.database == database && a.state != "starting")
        .filter_map(|(pid, a)| Some((a.xact_start?, pid, a.state)))
        .min_by_key(|(start, _, _)| *start);
    match oldest {
        Some((start, pid, state)) => (
            start.elapsed().unwrap_or_default().as_secs(),
            format!("how long the oldest transaction of a session has been open: pid {pid}, {state} (pg_stat_activity)"),
        ),
        None => (0, "how long the oldest transaction of a session has been open; no session is in one".to_string()),
    }
}

async fn database_stats_for(database: &Arc<Database>, operator: bool) -> Result<Vec<Row>, String> {
    let mut names: Vec<String> = table_names(database);
    names.sort();

    let mut total = TableSizes::default();
    let mut reclaimable = 0u64;
    let mut vacuum_panics = 0u64;
    let mut foreign_keys = 0usize;
    let mut unique_keys = 0usize;
    let mut unique_indexes = 0usize;
    let mut json_columns = 0usize;
    let mut column_count = 0usize;
    let mut table_count = 0usize;

    for name in &names {
        let Some(relation) = database.relation(name) else {
            continue;
        };
        let figures = figures(&relation).await?;
        let sizes = &figures.sizes;
        // Bytes are counted for every table; the countable *things* are counted
        // only for the ones a client can name. See the note above the function.
        total.data += sizes.data;
        total.pointers += sizes.pointers;
        total.schema += sizes.schema;
        total.filters += sizes.filters;
        total.sequence += sizes.sequence;
        total.map += sizes.map;
        reclaimable += figures.reclaimable;
        vacuum_panics += figures.vacuum.panics;

        if name.starts_with("__") {
            continue;
        }
        let schema = relation.schema();
        table_count += 1;
        foreign_keys += schema
            .foreign_keys
            .iter()
            .filter(|f| !f.is_deleted)
            .count();
        unique_keys += schema
            .unique_keys
            .iter()
            .filter(|k| !k.is_deleted && !k.is_index() && k.exclusion.is_none())
            .count();
        unique_indexes += schema
            .unique_keys
            .iter()
            .filter(|k| !k.is_deleted && k.is_index())
            .count();
        json_columns += schema
            .json_columns
            .iter()
            .filter(|c| !c.is_deleted)
            .count();
        column_count += schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .count();
    }

    let mut out = Vec::new();
    let mut push = |metric: &str, value: String, detail: &str| {
        if !operator && of_the_server(metric) {
            return;
        }
        out.push(row(&[
            Cell::Text(metric.to_string()),
            Cell::Text(value),
            Cell::Text(detail.to_string()),
        ]));
    };

    push(
        "name",
        database.name.clone(),
        "what clients connect to this database as",
    );
    push(
        "server_version",
        format!("rasterizeddb {}", env!("CARGO_PKG_VERSION")),
        "the build serving this database",
    );
    push(
        "location",
        database
            .location
            .clone()
            .unwrap_or_else(|| "(in memory)".to_string()),
        "directory holding this database's files",
    );
    // What is under the whole database, in the same vocabulary the table list
    // uses. `location` above is the directory it was opened with, which for a
    // key/value database is not where the bytes are.
    push(
        "storage",
        database.db_io_rows.kind().to_string(),
        "memory | file | mirrored | s3 | kv-directory | kv-memory",
    );
    push(
        "storage_location",
        database.db_io_rows.location(),
        "where those bytes actually are",
    );
    push(
        "tables",
        table_count.to_string(),
        "tables a client can name; the same set SHOW TABLES lists",
    );
    push(
        "columns",
        column_count.to_string(),
        "declared columns across those tables",
    );
    push(
        "row_slots",
        (total.pointers / ROW_POINTER_RECORD_LEN as u64).to_string(),
        "pointer records; an upper bound on live rows",
    );

    push("data_bytes", total.data.to_string(), "row data");
    push(
        "pointer_bytes",
        total.pointers.to_string(),
        "row pointer records",
    );
    push(
        "schema_bytes",
        total.schema.to_string(),
        "schemas and their sidecars",
    );
    push(
        "index_bytes",
        total.filters.to_string(),
        "persisted filter checkpoints",
    );
    push(
        "sequence_bytes",
        total.sequence.to_string(),
        "row-id sequences",
    );
    push(
        "partition_map_bytes",
        total.map.to_string(),
        "partitioned tables' map logs",
    );
    push(
        "total_bytes",
        total.total().to_string(),
        "every file the database owns",
    );
    push(
        "reclaimable_bytes",
        reclaimable.to_string(),
        "dead space a VACUUM would return",
    );

    push(
        "foreign_keys",
        foreign_keys.to_string(),
        "enforced references",
    );
    push(
        "unique_constraints",
        unique_keys.to_string(),
        "table-level UNIQUE constraints",
    );
    push(
        "unique_indexes",
        unique_indexes.to_string(),
        "unique indexes CREATE UNIQUE INDEX made",
    );
    push(
        "json_columns",
        json_columns.to_string(),
        "columns mapped onto a shadow table",
    );

    let transactions = &database.transactions;
    push(
        "next_transaction_id",
        transactions.next_id().to_string(),
        "id the next transaction takes",
    );
    push(
        "oldest_active_transaction",
        transactions.oldest_active().to_string(),
        "what pins the reclamation horizon",
    );
    push(
        "transaction_bookkeeping",
        transactions.bookkeeping_entries().to_string(),
        "savepoints of running transactions being tracked, those rolled back among them; 0 when no block holds one",
    );
    push(
        "quiescent",
        transactions.quiescent().to_string(),
        "no transaction is running",
    );
    push(
        "open_transactions",
        transactions.open_count().to_string(),
        "transactions running now: open blocks, statements outside one (this one among them) and prepared transactions",
    );
    let (seconds, detail) = oldest_transaction(&database.name);
    push("oldest_transaction_seconds", seconds.to_string(), &detail);
    push(
        "forgotten_below",
        transactions.status().forgotten_below().to_string(),
        "transaction ids below this read as committed without a lookup",
    );
    push(
        "forgetting_held_by",
        database.partition_maintenance().broken_pins().join(", "),
        "tables that are not open and hold the forgotten horizon where they were left",
    );
    push(
        "partition_compaction_held_by",
        database.partition_maintenance().compaction_held_by().join(", "),
        "partitioned tables whose map log is not compacted while its torn-tail evidence (<map log>.torn) exists",
    );
    push(
        "partition_maintenance_panics",
        database.partition_maintenance().panics().to_string(),
        "partition maintenance rounds or units that panicked and were caught",
    );

    for (metric, value, detail) in durability_metrics(&durability_locations(database)) {
        push(&metric, value, &detail);
    }
    push(
        "vacuum_panics",
        vacuum_panics.to_string(),
        "background reclamation ticks that panicked and were caught",
    );

    // The page cache in front of an object store, which is the difference
    // between a scan that reads memory and one that pays for a request per
    // chunk. Reported for the database because the cache is the family's and is
    // shared by every table in it.
    #[cfg(feature = "kv_storage")]
    if let Some(family) = database.db_io_rows.kv_family() {
        let (hits, misses, resident) = family.cache_stats();
        push(
            "kv_store",
            family.store().describe(),
            "the store behind this database",
        );
        push(
            "kv_cache_hits",
            hits.to_string(),
            "chunks served without a request",
        );
        push(
            "kv_cache_misses",
            misses.to_string(),
            "each one is a request to the store",
        );
        push(
            "kv_cache_bytes",
            resident.to_string(),
            "chunks resident in memory",
        );
    }

    #[cfg(feature = "query_stats")]
    {
        let (recorded, mut shapes) = crate::core::query_stats::counts();
        if !operator {
            shapes = crate::core::query_stats::aggregated_in(&database.name).len();
        }
        push(
            "statements_recorded",
            recorded.to_string(),
            "kept for SHOW QUERIES",
        );
        push(
            "statement_shapes",
            shapes.to_string(),
            "distinct statements in the aggregate",
        );
    }

    let (hits, misses, entries) = crate::cache::query_cache::stats();
    push(
        "query_cache_hits",
        hits.to_string(),
        "queries served from a known offset",
    );
    push(
        "query_cache_misses",
        misses.to_string(),
        "queries that had to scan",
    );
    push(
        "query_cache_entries",
        entries.to_string(),
        "offsets currently remembered",
    );

    push(
        "auto_compactions",
        crate::core::auto_compact::RUNS.load(Ordering::Relaxed).to_string(),
        "tables and partitions compacted automatically, their slots mostly dead (SHOW CONFIG auto_compact.*)",
    );
    push(
        "auto_compactions_skipped_busy",
        crate::core::auto_compact::SKIPPED_BUSY.load(Ordering::Relaxed).to_string(),
        "due compactions put off because the table was in use",
    );

    let replication = &database.replication;
    push(
        "replication_peers",
        replication.peer_count().to_string(),
        "peers this node ships transactions to",
    );

    Ok(out)
}

/// Every directory with a write-ahead log of its own, root first.
///
/// A storage pool gives each extra location its own log (see
/// `StorageManager::prepare_locations`), and a commit that touched a table
/// there is refused when *that* log is poisoned, so reading only the root's
/// reported a healthy database whose second disk refused every commit.
pub(crate) fn durability_locations(database: &Database) -> Vec<String> {
    let mut locations: Vec<String> = database.location.iter().cloned().collect();
    #[cfg(feature = "storage_pools")]
    for path in database.storage.all_paths() {
        let key = crate::core::wal::dir_key(&path);
        if !locations
            .iter()
            .any(|known| crate::core::wal::dir_key(known) == key)
        {
            locations.push(path);
        }
    }
    locations
}

/// Whether this database's commits can still be trusted, for `SHOW STATS`.
///
/// Each of these used to be visible only as one `error!` line at the moment it
/// happened. A poisoned log refuses every commit for the rest of the process,
/// and a log whose checkpoints keep declining or failing never shrinks, so
/// both are states an operator needs to be able to ask about afterwards.
///
/// `locations` is root first. The long-standing metric names are totals over
/// all of them — any poisoned, counts summed — so a client that reads
/// `wal_poisoned` cannot be told "false" while a second disk's log is
/// poisoned. With more than one location the text values name the directory
/// they came from, and a `wal_location:<path>` row per location says which
/// one is in trouble. A single-directory database reports exactly what it
/// always did.
fn durability_metrics(locations: &[String]) -> Vec<(String, String, String)> {
    let labelled = locations.len() > 1;
    let mut poisoned = false;
    let mut declined = 0u64;
    let mut failed = 0u64;
    let mut poison_reasons = Vec::new();
    let mut checkpoint_errors = Vec::new();
    let mut flush_failures = Vec::new();
    let mut per_location = Vec::new();

    let label = |path: &str, text: String| {
        if labelled { format!("{}: {}", path, text) } else { text }
    };

    for (index, path) in locations.iter().enumerate() {
        let wal = crate::core::wal::wal_for(path);
        let here_poisoned = wal.as_ref().is_some_and(|w| w.is_poisoned());
        let (here_declined, here_failed) =
            wal.as_ref().map(|w| w.checkpoint_counts()).unwrap_or((0, 0));
        let flush_failure =
            crate::core::storage_providers::file_sync::directory_flush_failure(path);

        poisoned |= here_poisoned;
        declined += here_declined;
        failed += here_failed;
        if let Some(reason) = wal.as_ref().and_then(|w| w.poison_reason()) {
            poison_reasons.push(label(path, reason));
        }
        if let Some(error) = wal.as_ref().and_then(|w| w.last_checkpoint_error()) {
            checkpoint_errors.push(label(path, error));
        }
        let flush_failed = flush_failure.is_some();
        if let Some(failure) = flush_failure {
            flush_failures.push(label(path, failure));
        }

        if labelled {
            let state = if here_poisoned {
                "poisoned"
            } else if flush_failed {
                "data flush failed"
            } else if wal.is_none() {
                "no log"
            } else {
                "ok"
            };
            per_location.push((
                format!("wal_location:{}", path),
                state.to_string(),
                format!(
                    "{}checkpoints declined {}, failed {}",
                    if index == 0 { "root; " } else { "" },
                    here_declined,
                    here_failed
                ),
            ));
        }
    }

    // Poison is per directory: each location has its own log, and a commit is
    // refused only by the logs it touches, so with several the old wording
    // told an operator the whole database had stopped when one disk had.
    let poisoned_detail = if labelled {
        "a flush, apply or log write failed in at least one location; commits \
         touching that location are refused until restart (see wal_location rows)"
    } else {
        "a flush, apply or log write failed; every commit is refused until restart"
    };
    let mut out = vec![
        (
            "wal_poisoned".to_string(),
            poisoned.to_string(),
            poisoned_detail.to_string(),
        ),
        (
            "wal_poison_reason".to_string(),
            poison_reasons.join("; "),
            String::new(),
        ),
        (
            "wal_checkpoints_declined".to_string(),
            declined.to_string(),
            "skipped while a transaction was open or another checkpoint ran".to_string(),
        ),
        (
            "wal_checkpoint_failures".to_string(),
            failed.to_string(),
            String::new(),
        ),
        (
            "wal_last_checkpoint_error".to_string(),
            checkpoint_errors.join("; "),
            String::new(),
        ),
        (
            "data_flush_failure".to_string(),
            flush_failures.join("; "),
            "a data file here failed a flush; commits here are refused until restart".to_string(),
        ),
    ];
    out.extend(per_location);
    out
}

async fn table_stats(database: &Arc<Database>, name: &str) -> Result<Vec<Row>, String> {
    table_stats_for(database, name, sees_the_server(database)).await
}

async fn table_stats_for(database: &Arc<Database>, name: &str, operator: bool) -> Result<Vec<Row>, String> {
    let name = &stored_name(database, name);
    let relation = database.relation(name).ok_or_else(|| {
        if database.names_a_view(name) {
            format!("`{}` is a view: it stores no rows of its own", shown(name))
        } else {
            format!("relation `{}` does not exist", shown(name))
        }
    })?;
    // A partitioned table's shell carries the schema and the per-table
    // counters below that are not about rows.
    let table = match &relation {
        Relation::Plain(table) => table.clone(),
        Relation::Partitioned(table) => table.shell().clone(),
    };
    let figures = figures(&relation).await?;
    let sizes = &figures.sizes;
    let schema = &table.schema;
    let vacuum = &figures.vacuum;

    let mut out = Vec::new();
    let mut push = |metric: &str, value: String, detail: &str| {
        if !operator && of_the_server(metric) {
            return;
        }
        out.push(row(&[
            Cell::Text(metric.to_string()),
            Cell::Text(value),
            Cell::Text(detail.to_string()),
        ]));
    };

    let visible: Vec<_> = schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .collect();
    let nullable = schema
        .fields
        .iter()
        .filter(|f| crate::core::rql::nullable::is_hidden(&f.name) && !f.is_deleted)
        .count();

    push("table", schema.name.clone(), "");
    // What is holding this table, and where. First, because it changes how
    // every figure below it should be read: a scan of an S3-backed table is a
    // bill, and a memory-backed one does not survive a restart at all.
    push(
        "storage",
        figures.kind.clone(),
        "memory | file | mirrored | s3 | kv-directory | kv-memory",
    );
    push(
        "storage_location",
        figures.location.clone(),
        "where those bytes actually are",
    );
    if let Some(p) = &figures.partitioned {
        push("partition_key", p.key.join(", "), "PARTITION BY HASH columns");
        push(
            "partitions_declared",
            p.declared.to_string(),
            "partitions the map declares",
        );
        push(
            "partitions_materialized",
            p.materialized.to_string(),
            "partitions with files; the figures below sum these",
        );
        push("map_epoch", p.epoch.to_string(), "the partition map's current epoch");
        push("route_v", p.route_v.to_string(), "the routing hash's version");
    }
    // The page cache in front of the store, reported here as well as on the
    // database because a table can be placed on a key/value store while the
    // database it belongs to is on files — `STORAGE PLACE TABLE t AT
    // 'kv:<store>'` — and then the database-level figures do not exist. The
    // counters are the store's, shared by every table placed on it, and the
    // detail says so rather than letting them read as this table's own.
    #[cfg(feature = "kv_storage")]
    if let Some(family) = figures.plain_rows.as_ref().and_then(|rows| rows.kv_family()) {
        let (hits, misses, resident) = family.cache_stats();
        push(
            "kv_store",
            family.store().describe(),
            "shared by every table on this store",
        );
        push(
            "kv_cache_hits",
            hits.to_string(),
            "chunks served without a request",
        );
        push(
            "kv_cache_misses",
            misses.to_string(),
            "each one is a request to the store",
        );
        push(
            "kv_cache_bytes",
            resident.to_string(),
            "chunks resident in memory",
        );
    }
    #[cfg(feature = "storage_pools")]
    if let Some(rows) = &figures.plain_rows {
        let copies = rows.backup_count();
        if copies > 0 {
            push(
                "backup_copies",
                copies.to_string(),
                "extra directories every write also goes to",
            );
        }
    }
    push(
        "columns",
        visible.len().to_string(),
        "declared and not dropped",
    );
    push(
        "nullable_columns",
        nullable.to_string(),
        "each carries a companion flag column",
    );
    push(
        "dropped_columns",
        schema
            .fields
            .iter()
            .filter(|f| f.is_deleted)
            .count()
            .to_string(),
        "slots kept rather than rewritten",
    );
    push(
        "fixed_row_width",
        visible
            .iter()
            .map(|f| f.size as u64)
            .sum::<u64>()
            .to_string(),
        "bytes a row occupies before variable-width columns",
    );

    push(
        "row_slots",
        sizes.row_slots().to_string(),
        "pointer records; an upper bound on live rows",
    );
    push(
        "last_row_id",
        figures.last_row_id.to_string(),
        "highest id handed out",
    );
    // What `row_slots` cannot say: how many of them are rows. An update
    // leaves its old version's slot behind and incremental vacuum never
    // gives slots back, so a heartbeat table reaches thousands of slots per
    // row while `reclaimable_bytes` (row data, not slots) stays near zero.
    //
    // Before a sweep these say `not measured`, never 0: a zero reads as an
    // empty table, and a never-swept table is the one to ask about. Per
    // table only; a database-wide ratio would average one table at 4 000:1
    // into fifty healthy ones and hide it again.
    let (live_rows, slots_per_row) = match figures.swept_live {
        None => ("not measured".to_string(), "not measured".to_string()),
        Some(live) => {
            let slots = sizes.row_slots();
            let ratio = match (live, slots) {
                (0, 0) => "no rows".to_string(),
                (0, _) => "no live rows".to_string(),
                (live, slots) => format!("{:.1}", slots as f64 / live as f64),
            };
            (live.to_string(), ratio)
        }
    };
    push(
        "live_rows",
        live_rows,
        "counted by the last vacuum sweep, plus inserts and less deletes since",
    );
    push(
        "slots_per_live_row",
        slots_per_row,
        "pointer records per live row; VACUUM FULL compacts it toward 1",
    );

    push("data_bytes", sizes.data.to_string(), "row data");
    // The measured average, where `fixed_row_width` above is the declared
    // minimum: the difference between them is what the variable-width columns
    // are actually costing, which is the figure capacity planning needs and the
    // one nothing here reported.
    push(
        "avg_row_bytes",
        (sizes.data / sizes.row_slots().max(1)).to_string(),
        "row data divided by pointer records",
    );
    push(
        "pointer_bytes",
        sizes.pointers.to_string(),
        "row pointer records",
    );
    push(
        "schema_bytes",
        sizes.schema.to_string(),
        "schema and its sidecars",
    );
    // Compression (`core::compression`), for a table that asked for it: what
    // it asks, and what its writes since it opened got from it.
    let policy = &schema.compression;
    if !policy.is_empty() {
        use std::sync::atomic::Ordering::Relaxed;
        let columns: Vec<String> = policy
            .columns
            .iter()
            .filter_map(|c| {
                let field = schema.fields.iter().find(|f| f.write_order == c.write_order && !f.is_deleted)?;
                let method = crate::core::compression::method_name(Some(c.codec.level))?;
                let dictionary = if c.codec.dictionary.is_some() { " +dictionary" } else { "" };
                Some(format!("{}={method}{dictionary}", field.name))
            })
            .collect();
        push("compressed_columns", columns.join(", "), "columns that store their values compressed");
        push(
            "row_compression",
            policy
                .row
                .as_ref()
                .and_then(|c| {
                    crate::core::compression::method_name(Some(c.level))
                        .map(|m| if c.dictionary.is_some() { format!("{m} +dictionary") } else { m })
                })
                .unwrap_or_else(|| "none".to_string()),
            "each row's variable-width values stored as one frame",
        );
        let counters = &policy.counters;
        push(
            "compressed_values",
            counters.values_compressed.load(Relaxed).to_string(),
            "values stored as their own frame since the table opened",
        );
        push(
            "compressed_row_tails",
            counters.tails_compressed.load(Relaxed).to_string(),
            "row tails stored as one frame since the table opened",
        );
        let (raw, stored) = (counters.raw_bytes.load(Relaxed), counters.stored_bytes.load(Relaxed));
        push("compression_raw_bytes", raw.to_string(), "bytes those values and tails held");
        push("compression_stored_bytes", stored.to_string(), "bytes their frames took");
    }
    push(
        "index_bytes",
        sizes.filters.to_string(),
        "persisted filter checkpoint",
    );
    push(
        "sequence_bytes",
        sizes.sequence.to_string(),
        "row-id sequence",
    );
    if figures.partitioned.is_some() {
        push("partition_map_bytes", sizes.map.to_string(), "the partition map log");
    }
    push(
        "total_bytes",
        sizes.total().to_string(),
        "every file this table owns",
    );
    push(
        "reclaimable_bytes",
        figures.reclaimable.to_string(),
        "dead space a VACUUM would return",
    );
    // The ratio rather than the two figures, because the decision it informs —
    // is a VACUUM worth taking — is about the proportion and not the size. A
    // gigabyte of dead space in a terabyte table is noise; the same gigabyte in
    // a two-gigabyte table is half the disk.
    push(
        "dead_ratio",
        format!("{:.1}%", percent(figures.reclaimable, sizes.data)),
        "reclaimable against row data",
    );

    push(
        "vacuum_enabled",
        figures.vacuum_enabled.to_string(),
        "reclamation runs for this table; SHOW CONFIG can only say `per table`",
    );
    push(
        "vacuum_runs",
        vacuum.runs.to_string(),
        "",
    );
    push(
        "vacuum_compactions",
        vacuum.compactions.to_string(),
        "runs that actually reclaimed something",
    );
    push(
        "vacuum_deferrals",
        vacuum.deferrals.to_string(),
        "runs held off by an open snapshot",
    );
    push(
        "vacuum_full_untruncated",
        vacuum.full_untruncated.to_string(),
        "VACUUM FULL runs that compacted but could not return space (log busy)",
    );
    push(
        "vacuum_last_live_bytes",
        vacuum.last_live_bytes.to_string(),
        "",
    );
    push(
        "vacuum_last_dead_bytes",
        vacuum.last_dead_bytes.to_string(),
        "",
    );
    push(
        "vacuum_last_reclaimed_bytes",
        vacuum.last_reclaimed_bytes.to_string(),
        "what the most recent run actually returned",
    );
    push(
        "vacuum_total_reclaimed_bytes",
        vacuum.total_reclaimed_bytes.to_string(),
        "",
    );
    push(
        "vacuum_panics",
        vacuum.panics.to_string(),
        "background ticks that panicked and were caught",
    );

    push(
        "filters_ready",
        figures.filters_ready.to_string(),
        "the index has caught up with the rows",
    );
    push(
        "filter_enabled_for_table",
        crate::filter_settings()
            .table_enabled(&schema.name)
            .to_string(),
        "",
    );
    push(
        "in_place_column_updates",
        figures.in_place_updates.to_string(),
        "updates that rewrote only the assigned columns",
    );
    push(
        "hard_locked",
        figures.hard_locked.to_string(),
        "a compaction holds the table",
    );
    push("immutable", schema.is_immutable.to_string(), "");
    push(
        "primary_key",
        crate::core::rql::unique_key::primary_key_of(&schema)
            .map(|k| k.columns.join(", "))
            .unwrap_or_default(),
        "",
    );

    // The declarations that cost something on every write, counted before they
    // are listed: a table with forty checks is a table whose inserts are doing
    // forty evaluations, and that is worth seeing without counting rows.
    push(
        "check_constraints",
        schema
            .checks
            .iter()
            .filter(|c| !c.is_deleted)
            .count()
            .to_string(),
        "evaluated on every insert and update",
    );
    push(
        "generated_columns",
        schema
            .generated
            .iter()
            .filter(|g| !g.is_deleted)
            .count()
            .to_string(),
        "computed from the row as it is stored",
    );
    push(
        "default_expressions",
        schema
            .defaults
            .iter()
            .filter(|d| !d.is_deleted)
            .count()
            .to_string(),
        "",
    );
    push(
        "path_indexes",
        schema
            .path_indexes
            .iter()
            .filter(|p| !p.is_deleted)
            .count()
            .to_string(),
        "document paths carried by the filter index",
    );

    // A key `CREATE UNIQUE INDEX` made (or a partial one) is an index, as
    // `DROP INDEX` and `pg_constraint` have it (`UniqueKey::is_index`); one
    // `ADD CONSTRAINT … UNIQUE` declared, or stored before the mark, keeps
    // the label it always had.
    for key in schema.unique_keys.iter().filter(|k| !k.is_deleted) {
        push(
            match &key.exclusion {
                Some(_) => "exclusion_constraint",
                None if key.is_index() => "unique_index",
                None => "unique_constraint",
            },
            format!("{} ({})", key.name, key.columns.join(", ")),
            "",
        );
    }
    for fk in schema.foreign_keys.iter().filter(|f| !f.is_deleted) {
        push(
            "foreign_key",
            format!(
                "{} : {} -> {}.{}",
                fk.name,
                key_list(&fk.columns),
                fk.parent_table,
                key_list(&fk.parent_columns)
            ),
            &format!("ON DELETE {}", action_name(&fk.on_delete)),
        );
    }
    for json in schema.json_columns.iter().filter(|c| !c.is_deleted) {
        push(
            "json_column",
            format!("{} -> {}", json.column, json.shadow_table),
            "document fields live in the shadow table",
        );
    }
    for check in schema.checks.iter().filter(|c| !c.is_deleted) {
        push(
            "check_constraint",
            format!("{} : {}", check.name, check.shown()),
            "",
        );
    }
    for generated in schema.generated.iter().filter(|g| !g.is_deleted) {
        push(
            "generated_column",
            format!("{} = {}", generated.column, generated.shown()),
            "",
        );
    }
    for index in schema.path_indexes.iter().filter(|p| !p.is_deleted) {
        push("path_index", format!("{} : {}", index.name, index.path), "");
    }

    Ok(out)
}

/// `SHOW PARTITIONS t`: one row per declared partition, by pid, with its
/// `[lo, hi)` range of the hash space, where its files are, whether it has
/// any, and its sizes (zero until it is materialized). Refused for a plain
/// table, and for a partitioned table that cannot be opened.
#[cfg(feature = "sharding")]
fn decision_rows(gid: &str) -> Result<Vec<Row>, String> {
    Ok(match crate::core::shard::rshard::decision(gid)? {
        Some(c) => vec![row(&[Cell::Text(if c { "commit" } else { "abort" }.to_string())])],
        None => Vec::new(),
    })
}

#[cfg(not(feature = "sharding"))]
fn decision_rows(_gid: &str) -> Result<Vec<Row>, String> {
    Ok(Vec::new())
}

#[cfg(feature = "sharding")]
fn shard_clock() -> Vec<Row> {
    let c = crate::core::shard::clock::shown();
    let stamp = |t: u64| if t == 0 { Cell::Null } else { Cell::Number(t) };
    vec![row(&[
        Cell::Text(if c.active { "on" } else { "off" }.to_string()),
        stamp(c.clock),
        stamp(crate::replication::hlc::physical_ms(c.clock)),
        stamp(c.last_commit),
        Cell::Number(c.prepared as u64),
        Cell::Number(c.open_snapshots as u64),
    ])]
}

#[cfg(not(feature = "sharding"))]
fn shard_clock() -> Vec<Row> {
    Vec::new()
}

/// `SHOW SHARD MEMBERS`: nothing where no Raft group runs.
#[cfg(feature = "sharding_raft")]
fn shard_members() -> Vec<Row> {
    let Some((group, node)) = crate::core::shard::raft_apply::group() else {
        return Vec::new();
    };
    let s = group.status();
    let transport = crate::core::shard::raft_net::transport();
    let mut ids: Vec<(u64, bool)> = s.voters.iter().map(|v| (*v, true)).chain(s.learners.iter().map(|l| (*l, false))).collect();
    if !ids.iter().any(|(id, _)| *id == node) {
        // A node that joins and has no snapshot yet.
        ids.push((node, false));
    }
    ids.sort_unstable();
    let witnesses = group.witnesses();
    ids.into_iter()
        .map(|(id, voter)| {
            let role = match voter {
                _ if s.leader == Some(id) => "leader",
                true if witnesses.contains(&id) => "witness",
                true => "voter",
                false => "learner",
            };
            let matched = if id == node { Some(s.last_index) } else { s.matched.get(&id).copied() };
            row(&[
                Cell::Number(id),
                Cell::Text(role.to_string()),
                Cell::Flag(id == node),
                transport.and_then(|t| t.address(id)).map_or(Cell::Null, Cell::Text),
                matched.map_or(Cell::Null, Cell::Number),
                Cell::Number(s.last_index),
            ])
        })
        .collect()
}

#[cfg(not(feature = "sharding_raft"))]
fn shard_members() -> Vec<Row> {
    Vec::new()
}

/// `SHOW SHARD SPLIT`.
#[cfg(feature = "sharding_raft")]
fn shard_split() -> Result<Vec<Row>, String> {
    use crate::core::shard::{ownership, raft_apply, raft_snapshot};
    let line = |side: &str, state: &str, to: u32, at: Option<&ownership::Split>| {
        let text = |t: Option<String>| t.map_or(Cell::Null, Cell::Text);
        row(&[
            Cell::Text(side.to_string()),
            Cell::Text(state.to_string()),
            Cell::Number(to as u64),
            text(at.map(|s| format!("{:#x}", s.lo))),
            text(at.map(|s| format!("{:#x}", s.hi))),
            text(at.map(|s| s.id.clone())),
        ])
    };
    let mut out = Vec::new();
    if let Some(to) = raft_apply::clone_of_another() {
        out.push(line("clone", "copying", to, None));
    } else if let Some(dir) = ownership::data_dir()
        && let Some(off) = raft_snapshot::SplitOff::load(dir)?
    {
        out.push(line("clone", "detached", off.split.to, Some(&off.split)));
    }
    if let Some(split) = ownership::current().and_then(|o| o.split.clone()) {
        out.push(line("source", "split", split.to, Some(&split)));
    }
    Ok(out)
}

#[cfg(not(feature = "sharding_raft"))]
fn shard_split() -> Result<Vec<Row>, String> {
    Ok(Vec::new())
}

#[cfg(feature = "sharding_2pc")]
fn prepared_transactions(database: &Arc<Database>) -> Result<Vec<Row>, String> {
    Ok(database
        .prepared()?
        .into_iter()
        .map(|(gid, tx)| row(&[Cell::Text(gid), Cell::Number(tx)]))
        .collect())
}

#[cfg(not(feature = "sharding_2pc"))]
fn prepared_transactions(_database: &Arc<Database>) -> Result<Vec<Row>, String> {
    Ok(Vec::new())
}

/// The statement again, where every member of a shard's Raft group has to
/// run it: what decides which rows a shard takes and serves.
#[cfg(feature = "sharding_raft")]
fn shared_text(admin: &ShardAdmin) -> Option<String> {
    let q = |s: &str| s.replace('\'', "''");
    Some(match admin {
        ShardAdmin::Take { lo, hi } => format!("SHARD TAKE RANGE {lo:#x} {hi:#x}"),
        ShardAdmin::Give { lo, hi } => format!("SHARD GIVE RANGE {lo:#x} {hi:#x}"),
        ShardAdmin::Fence { lo, hi } => format!("SHARD FENCE RANGE {lo:#x} {hi:#x}"),
        ShardAdmin::Unfence { lo, hi } => format!("SHARD UNFENCE RANGE {lo:#x} {hi:#x}"),
        ShardAdmin::FenceReference { on } => format!("SHARD {} REFERENCE TABLES", if *on { "FENCE" } else { "UNFENCE" }),
        ShardAdmin::Split { lo, hi, to, id } => format!("SHARD SPLIT RANGE {lo:#x} {hi:#x} TO {to} AS '{id}'"),
        ShardAdmin::MemberAddress { id, address } => format!("SHARD MEMBER ADDRESS {id} AT '{address}'"),
        ShardAdmin::MapInstall { text, signature } => format!(
            "SHARD MAP INSTALL '{}'{}",
            q(text),
            signature.as_ref().map_or(String::new(), |s| format!(" SIGNATURE '{}'", q(s)))
        ),
        ShardAdmin::Reference { table, on } => {
            format!("SHARD {} TABLE \"{}\"", if *on { "REFERENCE" } else { "UNREFERENCE" }, table.replace('"', "\"\""))
        }
        ShardAdmin::MemberAdd { .. }
        | ShardAdmin::MemberPromote { .. }
        | ShardAdmin::MemberRemove { .. }
        | ShardAdmin::Decide { .. }
        | ShardAdmin::HoldCommits { .. }
        | ShardAdmin::ReleaseCommits
        | ShardAdmin::HostRole { .. } => return None,
    })
}

/// Whether a statement carried by a Raft entry is one of these.
#[cfg(feature = "sharding_raft")]
pub(crate) fn is_shard_statement(sql: &str) -> bool {
    sql.starts_with("SHARD ")
}

#[cfg(feature = "sharding_raft")]
fn admin_of(sql: &str) -> Result<ShardAdmin, String> {
    match parse(sql) {
        Some(Ok(Introspect::ShardAdmin(admin))) => Ok(admin),
        Some(Err(e)) => Err(format!("{sql}: {e}")),
        _ => Err(format!("not a SHARD statement: {sql}")),
    }
}

/// The split `sql` makes, if that is what it does.
#[cfg(feature = "sharding_raft")]
pub(crate) fn split_statement(sql: &str) -> Option<crate::core::shard::ownership::Split> {
    if !sql.starts_with("SHARD SPLIT ") {
        return None;
    }
    match admin_of(sql) {
        Ok(ShardAdmin::Split { lo, hi, to, id }) => Some(crate::core::shard::ownership::Split { lo, hi, to, id }),
        _ => None,
    }
}

/// A `SHARD` statement of the group's leader, on another member. A failure
/// halts it: a follower that missed a fence or a span would, leading later,
/// take writes to rows that are moving.
#[cfg(feature = "sharding_raft")]
pub(crate) async fn replay_shard_statement(database: &Arc<Database>, sql: &str) -> Result<(), String> {
    use crate::core::shard::{map_state, ownership, raft_apply};
    let admin = admin_of(sql)?;
    let clone = raft_apply::clone_of_another().is_some();
    match &admin {
        // Which blocks the source serves is not the clone's affair, only
        // which its tables hold.
        ShardAdmin::Take { lo, hi } if clone => change_spans(database, *lo, *hi, true).await.map(drop),
        ShardAdmin::Give { lo, hi } if clone => change_spans(database, *lo, *hi, false).await.map(drop),
        ShardAdmin::Fence { .. }
        | ShardAdmin::Unfence { .. }
        | ShardAdmin::FenceReference { .. }
        | ShardAdmin::Split { .. }
        | ShardAdmin::MapInstall { .. }
            if clone =>
        {
            Ok(())
        }
        ShardAdmin::Split { lo, hi, to, id } => {
            ownership::replay_split(ownership::Split { lo: *lo, hi: *hi, to: *to, id: id.clone() }).map(drop)
        }
        ShardAdmin::MapInstall { text, .. } => {
            let map = rasterizeddb_router::ShardMap::from_text(text)?;
            // One installed here directly may be newer already.
            if map_state::current().is_some_and(|s| s.map.epoch() >= map.epoch()) {
                return Ok(());
            }
            // Behind its map a member is refused by the gateways, not wrong.
            if let Err(e) = shard_admin_here(database, &admin).await {
                log::error!("the cluster map the Raft leader installed was refused here: {e}");
            }
            Ok(())
        }
        _ => shard_admin_here(database, &admin).await.map(drop),
    }
}

/// Runs a `SHARD …` statement (sharding-plan.md B2), on every member of the
/// shard's Raft group where they must agree on it.
#[cfg(feature = "sharding")]
async fn shard_admin(database: &Arc<Database>, admin: &ShardAdmin) -> Result<String, String> {
    #[cfg(feature = "sharding_raft")]
    {
        use crate::core::shard::raft_apply;
        let shared = shared_text(admin);
        // A map or a reference table may still be given to one member alone.
        if shared.is_some()
            && !raft_apply::answers_for_shard()
            && !matches!(admin, ShardAdmin::MapInstall { .. } | ShardAdmin::Reference { .. })
        {
            return Err("25006: this node follows its shard's Raft group; run it on the leader".to_string());
        }
        // Not the leader's to replicate: a clone's own map, before its split.
        let done = shard_admin_here(database, admin).await?;
        if let Some(sql) = shared {
            raft_apply::replicate_statement(database, &sql)?;
        }
        return Ok(done);
    }
    #[cfg(not(feature = "sharding_raft"))]
    shard_admin_here(database, admin).await
}

/// Makes blocks `[lo, hi)` of every partitioned table of `database` this
/// shard's (`take`) or another's; how many tables.
#[cfg(feature = "sharding")]
async fn change_spans(database: &Arc<Database>, lo: u64, hi: u64, take: bool) -> Result<usize, String> {
        let mut names: Vec<String> = table_names(database).into_iter().filter(|n| !n.starts_with("__")).collect();
        names.sort();
        let mut tables = 0;
        for name in names {
            if !matches!(database.relation(&name), Some(Relation::Partitioned(_))) {
                continue;
            }
            // Under ACCESS EXCLUSIVE, as a reshape is: the span change
            // reopens the whole table, and a write to any other span of it
            // made through the old instance meanwhile was acknowledged and
            // then lost to the new one. Writers wait for the lock, then run
            // on the reopened table; given back once the span is changed.
            let release = crate::core::mvcc::table_locks::MoveRelease::before(database, &name);
            database
                .lock_table(&name, crate::core::mvcc::owner::ensure(), crate::core::mvcc::table_locks::TableMode::AccessExclusive)
                .await
                .map_err(|e| format!("{name}: {e}"))?;
            let changed = database.shard_span(&name, lo, hi, take).await.map_err(|e| format!("{name}: {e}"));
            drop(release);
            changed?;
            tables += 1;
        }
        Ok(tables)
}

#[cfg(feature = "sharding")]
async fn shard_admin_here(database: &Arc<Database>, admin: &ShardAdmin) -> Result<String, String> {
    use crate::core::shard::{map_state, ownership, start};
    match *admin {
        ShardAdmin::FenceReference { on } => {
            ownership::fence_reference(on)?;
            Ok(format!("writes to reference tables are {}", if on { "refused here until UNFENCE REFERENCE TABLES" } else { "taken again" }))
        }
        #[cfg(feature = "sharding_raft")]
        ShardAdmin::Split { lo, hi, to, ref id } => {
            if crate::core::shard::raft_apply::group().is_none() {
                return Err("55000: a clone split needs the shard to run a Raft group (--raft-id), of one member at least".to_string());
            }
            if map_state::current().is_some_and(|s| s.shard_id == to) {
                return Err(format!("55000: shard {to} is this shard"));
            }
            ownership::record_split(ownership::Split { lo, hi, to, id: id.clone() })?;
            Ok(format!("blocks [{lo:#x}, {hi:#x}) split off to shard {to}; they stay fenced here"))
        }
        #[cfg(feature = "sharding_raft")]
        ShardAdmin::MemberAddress { id, ref address } => {
            let transport = crate::core::shard::raft_net::transport().ok_or("55000: this node runs no Raft group (--raft-id)")?;
            transport.learn(id, address)?;
            Ok(format!("member {id} is reached at {address}"))
        }
        #[cfg(feature = "sharding_raft")]
        ShardAdmin::MemberAdd { id, ref address } => {
            use crate::core::shard::raft_apply;
            // Checked whole before anything is told to anyone.
            raft_apply::change_members(|_, node| {
                if id == node { Err(format!("55000: {id} is this node's own id")) } else { Ok(false) }
            })
            .await?;
            Box::pin(shard_admin(database, &ShardAdmin::MemberAddress { id, address: address.clone() })).await?;
            crate::core::shard::members::may_join(id).await?;
            raft_apply::change_members(|c, _| Ok(!c.voters.contains(&id) && c.learners.insert(id))).await?;
            crate::core::shard::members::settle();
            Ok(format!("member {id} at {address} follows the group as a learner; SHOW SHARD MEMBERS says how far"))
        }
        #[cfg(feature = "sharding_raft")]
        ShardAdmin::MemberPromote { id } => {
            crate::core::shard::raft_apply::promote(id).await?;
            Ok(format!("member {id} is a voter"))
        }
        #[cfg(feature = "sharding_raft")]
        ShardAdmin::MemberRemove { id } => {
            crate::core::shard::raft_apply::change_members(|c, node| {
                if id == node {
                    return Err("55000: a leader does not remove itself: move the leadership first".to_string());
                }
                Ok(c.learners.remove(&id) || c.voters.remove(&id))
            })
            .await?;
            Ok(format!("member {id} is out of the group"))
        }
        #[cfg(not(feature = "sharding_raft"))]
        ShardAdmin::Split { .. }
        | ShardAdmin::MemberAddress { .. }
        | ShardAdmin::MemberAdd { .. }
        | ShardAdmin::MemberPromote { .. }
        | ShardAdmin::MemberRemove { .. } => Err("0A000: this server was built without Raft groups (sharding_raft)".to_string()),
        ShardAdmin::Reference { ref table, on } => {
            match database.relation(table) {
                Some(Relation::Plain(_)) => {}
                Some(Relation::Partitioned(_)) => return Err(format!("{table} is sharded: a reference table is a global one")),
                None => return Err(format!("relation \"{table}\" does not exist")),
            }
            crate::core::shard::reference::set(&database.name, table, on)?;
            // How statements on it route has changed, as after DDL: a
            // gateway classifies them again.
            database.schema_generation.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Ok(format!(
                "{table} {} on this shard",
                if on { "is a reference table (send this to every shard, and copy its rows)" } else { "is no longer a reference table" }
            ))
        }
        ShardAdmin::Decide { ref gid, commit } => {
            // A commit decision waits out a hold, as one from a gateway does:
            // a consistent cut must not see it land mid-way.
            if commit {
                crate::core::shard::rshard::wait_commit_hold().await;
            }
            crate::core::shard::rshard::decide(gid, commit)?;
            Ok(format!("{gid} decided {}", if commit { "commit" } else { "abort" }))
        }
        ShardAdmin::HoldCommits { ms } => {
            crate::core::shard::rshard::hold_commits_admin(ms);
            Ok(format!("commit decisions held for {ms} ms, or until SHARD RELEASE COMMITS"))
        }
        ShardAdmin::ReleaseCommits => {
            crate::core::shard::rshard::release_commits_admin();
            Ok("commit decisions released".to_string())
        }
        ShardAdmin::HostRole { ref database, ref role, on } => {
            crate::core::policy_hooks::placement().host_role(database, role, on)?;
            Ok(format!("role \"{role}\" of \"{database}\" {} this shard", if on { "is hosted on" } else { "is no longer hosted on" }))
        }
        ShardAdmin::Fence { lo, hi } => {
            ownership::fence(lo, hi)?;
            Ok(format!("blocks [{lo:#x}, {hi:#x}) fenced: their writes are refused until UNFENCE"))
        }
        ShardAdmin::Unfence { lo, hi } => {
            ownership::unfence(lo, hi)?;
            Ok(format!("blocks [{lo:#x}, {hi:#x}) unfenced"))
        }
        ShardAdmin::Take { lo, hi } => {
            // A placement policy may forbid this shard the range (§4.10).
            let shard = map_state::current().map_or(0, |s| s.shard_id);
            crate::core::policy_hooks::placement().may_place(lo, hi, shard, &[])?;
            // Incoming first, so the copy's stamps pass the guard as soon
            // as the spans open.
            ownership::add_incoming(lo, hi)?;
            let n = change_spans(database, lo, hi, true).await?;
            Ok(format!("blocks [{lo:#x}, {hi:#x}) taken in {n} partitioned tables; incoming until the map gives them here"))
        }
        ShardAdmin::Give { lo, hi } => {
            // Ownership first: nothing stamps there from now on, and only
            // then do the spans close.
            ownership::give_up(lo, hi)?;
            let n = change_spans(database, lo, hi, false).await?;
            Ok(format!("blocks [{lo:#x}, {hi:#x}) given up in {n} partitioned tables; their rows stay until retired"))
        }
        ShardAdmin::MapInstall { ref text, ref signature } => {
            let Some(served) = map_state::current() else {
                return Err("this node is not a shard (--role shard)".to_string());
            };
            let map = rasterizeddb_router::ShardMap::from_text(text)?;
            let signature = signature
                .as_deref()
                .map(|h| crate::core::shard::signing::parse_hex(h.trim()))
                .transpose()
                .map_err(|e| format!("the signature: {e}"))?;
            crate::core::shard::signing::check(&map, signature.as_deref())?;
            if map.cluster_id() != served.map.cluster_id() {
                return Err(format!("the map is for cluster {:032x}, this shard is in {:032x}", map.cluster_id(), served.map.cluster_id()));
            }
            if map.shard(served.shard_id).is_none() {
                return Err(format!("the map has no shard {}", served.shard_id));
            }
            // Every range the map gives this shard must be one a placement
            // policy lets it hold: a forged or stale map is refused here.
            for (lo, hi) in map.ranges_of(served.shard_id) {
                crate::core::policy_hooks::placement().may_place(lo, hi, served.shard_id, &[])?;
            }
            // The very map this shard serves, again: installed already. Two
            // gateways making the same edit from the same map (one of them
            // cannot learn the other's: the shard's old address is gone)
            // send the same text at the same epoch; the second is not a
            // conflict.
            if map.epoch() == served.map.epoch() && map.digest() == served.map.digest() {
                return Ok(format!("cluster map epoch {} installed", map.epoch()));
            }
            if map.epoch() <= served.map.epoch() {
                return Err(format!("the map is at epoch {}, this shard is already at {}", map.epoch(), served.map.epoch()));
            }
            let dir = database.location.clone().ok_or("the shard has no data directory")?;
            let dir = std::path::Path::new(&dir);
            start::check_epoch(dir, &map)?;
            // The map itself before its epoch: a restart serves it (start::
            // map_to_serve), not the older --cluster-map the epoch file would
            // then refuse.
            start::keep_installed(dir, &map, signature.as_deref())?;
            start::record_epoch(dir, map.epoch(), map.digest())?;
            #[cfg(feature = "s3_backup")]
            crate::core::backup::marks::map_changed(dir)?;
            ownership::adopt_map(map.ranges_of(served.shard_id), map.epoch())?;
            let epoch = map.epoch();
            map_state::install(map, served.shard_id, signature);
            Ok(format!("cluster map epoch {epoch} installed"))
        }
    }
}

#[cfg(not(feature = "sharding"))]
async fn shard_admin(_database: &Arc<Database>, _admin: &ShardAdmin) -> Result<String, String> {
    Err("SHARD statements need a server built with the sharding feature".to_string())
}

/// `SHOW SCHEMA FINGERPRINT t`.
#[cfg(feature = "sharding")]
fn schema_fingerprint(database: &Arc<Database>, name: &str) -> Result<Vec<Row>, String> {
    let relation = database.relation(name).ok_or_else(|| format!("relation `{}` does not exist", name))?;
    let fp = crate::core::shard::ddl::fingerprint(relation.schema());
    let epoch = crate::core::shard::rshard::SCHEMA_EPOCH.load(Ordering::Acquire);
    Ok(vec![row(&[Cell::Text(name.to_string()), Cell::Text(format!("{fp:032x}")), Cell::Number(epoch)])])
}

#[cfg(not(feature = "sharding"))]
fn schema_fingerprint(_database: &Arc<Database>, _name: &str) -> Result<Vec<Row>, String> {
    Err("SHOW SCHEMA FINGERPRINT needs a server built with the sharding feature".to_string())
}

/// `SHOW SHARD LOAD`: every materialized partition's level-0 block range and
/// size. `statements` is 0 until per-range statement counters exist; the
/// balancer then weighs bytes alone.
async fn shard_load(database: &Arc<Database>) -> Result<Vec<Row>, String> {
    let mut names: Vec<String> = table_names(database).into_iter().filter(|n| !n.starts_with("__")).collect();
    names.sort();
    let mut out = Vec::new();
    for name in names {
        let Some(Relation::Partitioned(table)) = database.relation(&name) else {
            continue;
        };
        let infos = table.partitions().await.map_err(|e| e.to_string())?;
        for p in infos.into_iter().filter(|p| p.state == "materialized") {
            let lo_block = p.lo >> 16;
            let hi_block = ((p.hi + 0xFFFF) >> 16) as u64;
            out.push(row(&[
                Cell::Text(name.clone()),
                Cell::Number(p.pid as u64),
                Cell::Text(format!("{lo_block:#x}")),
                Cell::Text(format!("{hi_block:#x}")),
                Cell::Number(p.slots),
                Cell::Number(p.bytes),
                Cell::Number(0),
            ]));
        }
    }
    Ok(out)
}

/// `SHOW SHARDS`: the served cluster map, one row per shard.
#[cfg(feature = "sharding")]
fn shards() -> Vec<Row> {
    let Some(served) = crate::core::shard::map_state::current() else {
        return Vec::new();
    };
    let map = &served.map;
    map.shards()
        .iter()
        .map(|s| {
            let ranges = map.ranges_of(s.id);
            row(&[
                Cell::Number(s.id as u64),
                Cell::Flag(s.id == served.shard_id),
                Cell::Text(s.addr.clone()),
                Cell::Text(s.standbys.join(",")),
                Cell::Number(ranges.len() as u64),
                Cell::Number(ranges.iter().map(|(lo, hi)| hi - lo).sum()),
                Cell::Number(map.epoch()),
                Cell::Text(format!("{:032x}", map.cluster_id())),
                Cell::Text(format!("{:016x}", map.digest())),
            ])
        })
        .collect()
}

#[cfg(not(feature = "sharding"))]
fn shards() -> Vec<Row> {
    Vec::new()
}

async fn partitions(database: &Arc<Database>, name: &str) -> Result<Vec<Row>, String> {
    let table = match database.relation(name) {
        None => return Err(format!("relation `{}` does not exist", name)),
        Some(Relation::Plain(_)) => return Err(format!("table `{}` is not partitioned", name)),
        Some(Relation::Partitioned(table)) => table,
    };
    let infos = table.partitions().await.map_err(|e| e.to_string())?;
    let paths = sees_the_server(database);
    Ok(infos
        .into_iter()
        .map(|p| {
            row(&[
                Cell::Number(p.pid as u64),
                Cell::Text(format!("{:#018x}", p.lo)),
                Cell::Text(format!("{:#018x}", p.hi)),
                Cell::Text(p.location.filter(|_| paths).unwrap_or_default()),
                Cell::Text(p.state.to_string()),
                Cell::Number(p.slots),
                Cell::Number(p.bytes),
            ])
        })
        .collect())
}

async fn columns(database: &Arc<Database>, name: &str) -> Result<Vec<Row>, String> {
    let name = &stored_name(database, name);
    if database.schema_view(name).is_none()
        && let Some(view) = Box::pin(crate::core::rql::views::load(database, Some(std::slice::from_ref(name)), None)).await?.first()
        && view.kind != crate::core::rql::views::ViewKind::Materialized
    {
        return view_columns(database, view).await;
    }
    let table = database
        .schema_view(name)
        .ok_or_else(|| match database.relation(name) {
            // Its schema could not be read; an empty column list would be a
            // wrong answer.
            Some(Relation::Partitioned(t)) => t.broken().unwrap_or("its schema is unavailable").to_string(),
            _ => format!("relation `{}` does not exist", shown(name)),
        })?;
    let schema = table.schema();
    let settings = crate::filter_settings();
    let index_keys = index_keys(database, name).await?;

    let mut out = Vec::new();
    let mut position = 0u64;

    let primary_key = crate::core::rql::unique_key::primary_key_of(&schema);
    for field in schema.fields.iter() {
        // Companion flag columns are engine-owned. They are reported through
        // the `nullable` flag of the column they belong to rather than as
        // columns of their own, which is what a client declared.
        if crate::core::rql::nullable::is_hidden(&field.name) {
            continue;
        }
        position += 1;

        let nullable =
            crate::core::rql::nullable::flag_field(&field.name, &schema.fields).is_some();
        // A column of the primary key, whatever the key is called and
        // however many columns it has (`unique_key::primary_key_of`). Only
        // the header's column was flagged, so a composite key's columns
        // read as no key at all here, where pg_index flags each.
        let is_primary = primary_key.as_ref().is_some_and(|key| key.columns.iter().any(|c| c.eq_ignore_ascii_case(&field.name)));
        let in_unique_key = schema.unique_keys.iter().any(|k| {
            !k.is_deleted
                && k.exclusion.is_none()
                && k.columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(&field.name))
        });
        let default = schema
            .defaults
            .iter()
            .find(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(&field.name))
            .map(|d| d.shown().into_owned())
            .unwrap_or_default();
        let json_table = schema
            .json_columns
            .iter()
            .find(|c| !c.is_deleted && c.column.eq_ignore_ascii_case(&field.name))
            .map(|c| c.shadow_table.clone())
            .unwrap_or_default();
        let resolved = settings.resolve(&schema.name, &field.name);

        // A JSON column stores a `UUID` referencing the row its document was
        // mapped to. The client declared it `JSONB` and is handed the document
        // back, so reporting the storage type here would name something no
        // statement can use: `WHERE body = <uuid>` is not what anyone means.
        let declared = if json_table.is_empty() {
            declared_type(field, schema)
        } else {
            "JSONB".to_string()
        };

        out.push(row(&[
            Cell::Number(position),
            Cell::Text(shown(&field.name)),
            Cell::Text(declared),
            Cell::Number(field.size as u64),
            Cell::Number(field.offset),
            Cell::Flag(nullable),
            Cell::Flag(field.is_unique || in_unique_key),
            Cell::Flag(is_primary),
            Cell::Text(default),
            Cell::Flag({
                // A name with a space is held apart from how it is written,
                // and an index may be listed with either.
                let written = shown(&field.name);
                !field.is_deleted && index_keys.iter().any(|k| names_column(k, &field.name) || names_column(k, &written))
            }),
            Cell::Flag(resolved.zone_bounds),
            Cell::Text(json_table),
            Cell::Flag(field.is_deleted),
            Cell::Flag(resolved.indexed),
        ]));
    }

    Ok(out)
}

/// What each index of the table `name` is over, as `pg_indexes` lists them:
/// the text between the parentheses after `USING btree`, without a partial
/// index's condition.
async fn index_keys(database: &Arc<Database>, name: &str) -> Result<Vec<String>, String> {
    let Some(relation) = database.relation(name) else { return Ok(Vec::new()) };
    let mut out = Vec::new();
    for (_, definition) in crate::core::rql::catalog_views::index_definitions(name, &relation)? {
        let keys = definition.find(" USING ").and_then(|using| {
            let open = using + definition[using..].find('(')?;
            let close = crate::core::sql_scan::matching_close(&definition, open)?;
            Some(definition[open + 1..close].to_string())
        });
        out.extend(keys);
    }
    let declared = Box::pin(crate::core::rql::declared_indexes::load(database, None)).await;
    out.extend(declared.into_iter().filter(|d| d.table == *name).map(|d| d.items));
    Ok(out)
}

/// Whether the key list `keys` of an index names `column`: as a key, or in
/// an expression (`lower(name)`, `(doc->>'k')`). A string, a type after `::`
/// and a function's name are no columns.
fn names_column(keys: &str, column: &str) -> bool {
    let b = keys.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'"' {
            let end = crate::core::sql_scan::quoted_end(b, i, b'"');
            let quoted = keys[i + 1..end].strip_suffix('"').unwrap_or(&keys[i + 1..end]);
            if quoted.replace("\"\"", "\"") == column {
                return true;
            }
            i = end;
        } else if let Some(end) = crate::core::sql_scan::skip_quoted(b, i) {
            i = end;
        } else if crate::core::sql_scan::is_identifier_byte(b[i]) || b[i] >= 0x80 {
            let start = i;
            while i < b.len() && (crate::core::sql_scan::is_identifier_byte(b[i]) || b[i] >= 0x80) {
                i += 1;
            }
            let called = keys[i..].trim_start().starts_with('(');
            let of_a_type = keys[..start].trim_end().ends_with("::");
            if !called && !of_a_type && keys[start..i].eq_ignore_ascii_case(column) {
                return true;
            }
        } else {
            i += 1;
        }
    }
    false
}

/// A view's columns, as its query describes them. What only a stored column
/// has (a size, an offset, a key, a default) is zero, no or empty.
///
/// Boxed as `dyn … + Send`: describing the query reaches the executor, which
/// answers this statement, so the future would contain itself and its `Send`
/// could not be proven.
fn view_columns(
    database: &Arc<Database>,
    view: &crate::core::rql::views::ViewDef,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Row>, String>> + Send>> {
    let (database, view) = (database.clone(), view.clone());
    Box::pin(async move { described_columns(&database, &view).await })
}

async fn described_columns(database: &Arc<Database>, view: &crate::core::rql::views::ViewDef) -> Result<Vec<Row>, String> {
    use crate::core::rql::catalog_model;
    let types = catalog_model::UserTypes::load(database, None).await;
    let described = catalog_model::view_columns(database, std::slice::from_ref(view), &types).await;
    let columns = described.into_iter().next().map(|(_, columns)| columns).unwrap_or_default();
    if columns.is_empty() {
        return Err(format!("the columns of view `{}` could not be read", shown(&view.name)));
    }
    Ok(columns
        .iter()
        .map(|c| {
            let declared = catalog_model::format_type(c.type_oid, Some(c.typmod)).or_else(|| types.display(c.type_oid));
            row(&[
                Cell::Number(c.attnum as u64),
                Cell::Text(shown(&c.name)),
                Cell::Text(declared.unwrap_or_default().to_ascii_uppercase()),
                Cell::Number(0),
                Cell::Number(0),
                Cell::Flag(true),
                Cell::Flag(false),
                Cell::Flag(false),
                Cell::Text(String::new()),
                Cell::Flag(false),
                Cell::Flag(false),
                Cell::Text(String::new()),
                Cell::Flag(false),
                Cell::Flag(false),
            ])
        })
        .collect())
}

/// Every relationship in the database, as edges a console can draw.
///
/// Two kinds share the shape. A `fk` edge is a declared foreign key. A `json`
/// edge points a column at the shadow table its documents are mapped onto —
/// which is a real relationship here, not an implementation detail, because
/// that table is where a document's fields are queried from.
///
/// Errs on a partitioned table whose schema could not be read: its edges are
/// unknown, and leaving them out would draw a map with them missing.
/// A row per CHECK constraint of every table: `enforced`, `not enforced`
/// (kept, as a pattern outside what is matched as PostgreSQL matches it, or
/// `character(n)` compared blank-padded) or `cannot be compiled` (stored by
/// an older binary in a form this one does not read), with why. An
/// unenforced check was said only to the session that declared it; this is
/// how an operator finds them afterwards.
fn checks(database: &Arc<Database>) -> Vec<Row> {
    let mut names: Vec<String> = table_names(database);
    names.sort();
    let mut out = Vec::new();
    for name in names {
        let Some(table) = database.schema_view(&name) else { continue };
        let schema = table.schema();
        for check in schema.checks.iter().filter(|c| !c.is_deleted) {
            let (status, reason) = crate::core::rql::executor::check_listing(
                &check.current(Some(database.id)).unwrap_or_else(|_| check.shown()),
                &schema.fields,
            );
            out.push(row(&[
                Cell::Text(shown(&schema.name)),
                Cell::Text(shown(&check.name)),
                Cell::Text(status.to_string()),
                Cell::Text(reason),
                Cell::Text(shown(&check.shown())),
            ]));
        }
        // A key over a legacy `CHAR` column holding two rows of one value, as
        // the table's open found it (`executor::scan_legacy_char_keys`).
        for (key, message) in table.legacy_char_duplicates() {
            out.push(row(&[
                Cell::Text(shown(&schema.name)),
                Cell::Text(key.clone()),
                Cell::Text("duplicates".to_string()),
                Cell::Text(message.clone()),
                Cell::Text(String::new()),
            ]));
        }
    }
    out
}

fn schema_map(database: &Arc<Database>) -> Result<Vec<Row>, String> {
    let mut names: Vec<String> = table_names(database);
    names.sort();

    let mut out = Vec::new();
    for name in names {
        let Some(table) = database.schema_view(&name) else {
            if let Some(Relation::Partitioned(t)) = database.relation(&name) {
                return Err(t.broken().unwrap_or("its schema is unavailable").to_string());
            }
            continue;
        };
        let schema = table.schema();

        for fk in schema.foreign_keys.iter().filter(|f| !f.is_deleted) {
            out.push(row(&[
                Cell::Text("fk".to_string()),
                Cell::Text(shown(&schema.name)),
                // A composite key's columns as one list, `a, b`, in key
                // order: the row keeps its positions.
                Cell::Text(shown(&fk.column_list())),
                Cell::Text(shown(&fk.parent_table)),
                Cell::Text(shown(&fk.parent_column_list())),
                Cell::Text(shown(&fk.name)),
                Cell::Text(action_name(&fk.on_delete).to_string()),
                Cell::Text(action_name(&fk.on_update).to_string()),
                // `DEFERRABLE INITIALLY DEFERRED` and the like, as
                // `pg_get_constraintdef` writes it; empty for the default.
                Cell::Text(fk.deferral.sql().trim().to_string()),
            ]));
        }

        for json in schema.json_columns.iter().filter(|c| !c.is_deleted) {
            out.push(row(&[
                Cell::Text("json".to_string()),
                Cell::Text(shown(&schema.name)),
                Cell::Text(shown(&json.column)),
                Cell::Text(json.shadow_table.clone()),
                Cell::Text(String::new()),
                Cell::Text(String::new()),
                Cell::Text(String::new()),
                Cell::Text(String::new()),
                Cell::Text(String::new()),
            ]));
        }
    }
    Ok(out)
}

/// Whether this server can back up at all, where it backs up to, and whether
/// the archiving that makes point-in-time recovery possible is actually
/// running.
///
/// Three states a console has to be able to tell apart, because each wants
/// something different done about it:
///
/// - **not built with the feature** — the binary has no backup code in it, so
///   nothing an operator does at runtime will help.
/// - **built but not configured** — start the server with `--s3-bucket`.
/// - **configured** — and then the interesting question is whether it is
///   *healthy*, which is mostly `archiving_suspended`.
///
/// That last one is the failure this statement exists for. When uploads start
/// failing, segments pile up in the staging directory; past the ceiling the
/// service goes back to discarding the log so a full disk cannot stop the
/// database. Point-in-time coverage is silently gone from that moment, and
/// nothing in `SHOW BACKUPS` says so — the catalogue simply stops growing.
async fn backup_status(database: &Arc<Database>) -> Vec<Row> {
    let mut out = Vec::new();
    let mut push = |metric: &str, value: String, detail: &str| {
        out.push(row(&[
            Cell::Text(metric.to_string()),
            Cell::Text(value),
            Cell::Text(detail.to_string()),
        ]));
    };

    push(
        "feature_compiled",
        cfg!(feature = "s3_backup").to_string(),
        "whether this binary was built with --features s3_backup",
    );

    #[cfg(not(feature = "s3_backup"))]
    {
        let _ = database;
        push(
            "configured",
            "false".to_string(),
            "rebuild with --features s3_backup to back up to S3",
        );
        return out;
    }

    #[cfg(feature = "s3_backup")]
    {
        let _ = database;
        let Some(service) = crate::core::backup::service() else {
            push(
                "configured",
                "false".to_string(),
                "start the server with --s3-bucket (and --s3-region / --s3-endpoint) to enable backups",
            );
            return out;
        };

        let config = service.config();
        push("configured", "true".to_string(), "");
        push("bucket", config.bucket.clone(), "");
        push(
            "prefix",
            config.normalized_prefix(),
            "one database per prefix",
        );
        push("region", config.region.clone(), "");
        push(
            "endpoint",
            format!(
                "{}://{}:{}",
                if config.endpoint.tls { "https" } else { "http" },
                config.endpoint.host,
                config.endpoint.port
            ),
            "S3, or whatever speaks its API",
        );
        push(
            "source_directory",
            service.location().to_string(),
            "the database these backups are of",
        );
        push(
            "instance_id",
            service.instance_id().to_string(),
            "identifies this database in the prefix",
        );

        push(
            "snapshot_interval_secs",
            config.snapshot_interval_secs.to_string(),
            if config.snapshot_interval_secs == 0 {
                "0 means snapshots are taken only when asked for"
            } else {
                ""
            },
        );
        push(
            "rollover_interval_secs",
            config.rollover_interval_secs.to_string(),
            if config.rollover_interval_secs == 0 {
                "0 means the prefix is rolled over only by BACKUP ROLLOVER"
            } else {
                "a fresh full snapshot, then every earlier generation deleted"
            },
        );
        push(
            "wal_flush_secs",
            config.wal_flush_secs.to_string(),
            if config.wal_flush_secs == 0 {
                "0 means the log is archived only when asked for, so there is no automatic point-in-time coverage"
            } else {
                "how far back recovery can reach between flushes"
            },
        );
        push(
            "wal_bundle_bytes",
            config.wal_bundle_bytes.to_string(),
            "staged bytes that trigger a flush without waiting for the interval",
        );
        push(
            "retain_snapshots",
            config.retain_snapshots.to_string(),
            if config.retain_snapshots == 0 {
                "0 keeps every snapshot; BACKUP PRUNE deletes nothing"
            } else {
                "older snapshots, and the segments only they needed, are deleted by BACKUP PRUNE"
            },
        );
        push(
            "retain_change_snapshots",
            // `prune_keeping` removes nothing at all without a count.
            match config.retain_snapshots {
                0 => "0".to_string(),
                _ => config.retain_change_snapshots().to_string(),
            },
            if config.retain_snapshots == 0 {
                "0, as retain_snapshots is, keeps every one of those taken because a table moved or a database was restored or branched"
            } else {
                "kept beside retain_snapshots: those taken because a table moved or a database was restored or branched"
            },
        );

        let staged = service.staged_bytes();
        let suspended = service.archiving_is_suspended();
        push(
            "staged_bytes",
            staged.to_string(),
            &match config.staging_max_bytes {
                0 => "written but not yet uploaded".to_string(),
                ceiling => format!(
                    "written but not yet uploaded; {:.1}% of staging_max_bytes",
                    staged as f64 * 100.0 / ceiling as f64
                ),
            },
        );
        push(
            "staging_max_bytes",
            config.staging_max_bytes.to_string(),
            "0 is unlimited",
        );
        push(
            "archiving_suspended",
            suspended.to_string(),
            if suspended {
                "ARCHIVING IS SUSPENDED: staged log exceeded the ceiling, so the log is being \
                 discarded and point-in-time recovery has a hole in it from now until uploads \
                 work again"
            } else {
                ""
            },
        );

        // Whether the catalogue has been read. Until it has, the rows that come
        // from it would describe the empty placeholder a start without the
        // bucket runs on (--s3-start-offline), so they are left out rather
        // than read as "no backups".
        let catalogue = service.catalogue_state();
        let loaded = catalogue == crate::core::backup::CatalogueState::Loaded;
        match &catalogue {
            crate::core::backup::CatalogueState::Loaded => push("catalogue", "loaded".to_string(), ""),
            crate::core::backup::CatalogueState::Unreachable { since, attempts, last_error } => push(
                "catalogue",
                "unreachable".to_string(),
                &format!(
                    "not read since this server started at {} ({} attempt(s); last: {}); the log is \
                     held locally and nothing is uploaded until the bucket answers",
                    crate::core::backup::timeutil::format_rfc3339(*since),
                    attempts,
                    last_error
                ),
            ),
            crate::core::backup::CatalogueState::Refused { at, reason } => push(
                "catalogue",
                "refused".to_string(),
                &format!(
                    "backups STOPPED at {}: {}",
                    crate::core::backup::timeutil::format_rfc3339(*at),
                    reason
                ),
            ),
        }

        if loaded {
            let manifest = service.manifest_snapshot().await;
            push("snapshots", manifest.snapshots.len().to_string(), "");
            push("wal_bundles", manifest.segments.len().to_string(), "");
            push(
                "catalogue_updated_at",
                crate::core::backup::timeutil::format_rfc3339(manifest.updated_at),
                "",
            );

            match manifest.snapshots_newest_first().first().copied() {
                None => push(
                    "newest_snapshot",
                    "none".to_string(),
                    "nothing to restore from yet; run BACKUP DATABASE",
                ),
                Some(snapshot) => {
                    push(
                        "newest_snapshot",
                        snapshot.id.clone(),
                        &crate::core::backup::timeutil::format_rfc3339(snapshot.finished_at),
                    );
                    push("newest_snapshot_end_lsn", snapshot.end_lsn.to_string(), "");
                    // Whether a restore of it brings every table back. A health
                    // check reading only the rows above saw a snapshot of a
                    // database whose cold tables were in no backup at all.
                    push(
                        "newest_snapshot_complete",
                        snapshot.uncovered.is_empty().to_string(),
                        crate::core::rql::backup_exec::coverage_warning(snapshot).trim_end(),
                    );
                    push(
                        "newest_snapshot_cold_tables",
                        snapshot.cold_tables.len().to_string(),
                        &match snapshot.cold_copied_at {
                            Some(at) => format!(
                                "tables on a key/value store, copied at {}; a restore brings them back as of then",
                                crate::core::backup::timeutil::format_rfc3339(at)
                            ),
                            None => String::new(),
                        },
                    );
                }
            }

            // The furthest a point-in-time restore can currently reach. It is the
            // question `SHOW BACKUPS` makes you work out by reading every row.
            let recoverable = manifest
                .segments
                .iter()
                .map(|segment| segment.last_lsn)
                .max()
                .unwrap_or(0);
            push(
                "recoverable_to_lsn",
                recoverable.to_string(),
                "the highest commit any archived log bundle covers",
            );
        }

        // Off, one row each says so: an operator asks "is it encrypted" of a
        // server where it is not, too.
        match service.encryption_header() {
            Some(header) => {
                let current = header.keys.iter().find(|k| k.id == header.current);
                push(
                    "encryption",
                    header.algorithm.clone(),
                    &format!(
                        "sealed before upload under key {}, wrapped by {}; {} key(s) in the catalogue",
                        header.current,
                        current.map_or("nothing", |k| k.provider.as_str()),
                        header.keys.len()
                    ),
                );
            }
            None => push(
                "encryption",
                "off".to_string(),
                "objects are stored as the bucket stores them; --s3-encryption-key seals them before upload",
            ),
        }
        match &config.options.copy {
            Some(copy) => {
                push(
                    "copy_destination",
                    format!("s3://{}/{}", copy.bucket, copy.prefix.trim_matches('/')),
                    if copy.automatic { "after every change to the backup" } else { "only on BACKUP COPY" },
                );
                match service.copy_status() {
                    Some(last) => push(
                        "copy_last_at",
                        crate::core::backup::timeutil::format_rfc3339(last.copied_at),
                        &format!("{} object(s)", last.objects),
                    ),
                    None => push("copy_last_at", "none".to_string(), "no copy finished since this server started"),
                }
                push(
                    "copy_is_behind",
                    service.copy_is_behind().await.to_string(),
                    "whether the backup changed since its last copy",
                );
            }
            None => push("copy_destination", "none".to_string(), "--s3-copy-bucket keeps a second copy"),
        }

        // What was last tried and how it went. The rows above come from the
        // catalogue, which only records what succeeded: a bucket refusing
        // every upload left them reading like a quiet database.
        for (metric, value, detail) in backup_activity_rows(&service.activity(), config) {
            push(&metric, value, &detail);
        }

        out
    }
}

/// The `SHOW BACKUP STATUS` rows for what the backup service last tried: each
/// operation's last attempt and outcome, the last error, and when each
/// schedule next fires. Metric, value, detail.
#[cfg(feature = "s3_backup")]
pub(crate) fn backup_activity_rows(
    activity: &crate::core::backup::activity::Activity,
    config: &crate::core::backup::BackupConfig,
) -> Vec<(String, String, String)> {
    use crate::core::backup::activity::{Next, Operation};
    use crate::core::backup::timeutil::format_rfc3339;

    let mut out = Vec::new();
    let mut push = |metric: &str, value: String, detail: &str| {
        out.push((metric.to_string(), value, detail.to_string()));
    };

    for operation in [
        Operation::Snapshot,
        Operation::WalFlush,
        Operation::Rollover,
        Operation::Catalogue,
        Operation::Copy,
    ] {
        let name = operation.name();
        // Only a start that could not reach the bucket reads the catalogue
        // again; every other server would carry two rows reading "none".
        if operation == Operation::Catalogue && activity.attempt(operation).is_none() {
            continue;
        }
        if operation == Operation::Copy && config.options.copy.is_none() {
            continue;
        }
        match activity.attempt(operation) {
            None => {
                push(
                    &format!("last_{name}_attempt_at"),
                    "none".to_string(),
                    "nothing attempted since this server started",
                );
                push(&format!("last_{name}_outcome"), "none".to_string(), "");
            }
            Some(attempt) => {
                push(
                    &format!("last_{name}_attempt_at"),
                    format_rfc3339(attempt.started_at),
                    &match attempt.finished_at {
                        Some(at) => format!("finished {}", format_rfc3339(at)),
                        None => "still running".to_string(),
                    },
                );
                match &attempt.outcome {
                    None => push(&format!("last_{name}_outcome"), "running".to_string(), ""),
                    Some(Ok(summary)) => push(&format!("last_{name}_outcome"), "ok".to_string(), summary),
                    Some(Err(message)) => push(&format!("last_{name}_outcome"), "failed".to_string(), message),
                }
            }
        }
    }

    match &activity.last_error {
        None => {
            push(
                "last_error",
                "none".to_string(),
                "no snapshot, log flush or rollover has failed since this server started",
            );
            push("last_error_at", "none".to_string(), "");
        }
        Some(failure) => {
            push("last_error", failure.message.clone(), failure.operation.name());
            push("last_error_at", format_rfc3339(failure.at), failure.operation.name());
        }
    }

    for (operation, interval, knob) in [
        (Operation::Snapshot, config.snapshot_interval_secs, "snapshot_interval_secs"),
        (Operation::WalFlush, config.wal_flush_secs, "wal_flush_secs"),
        (Operation::Rollover, config.rollover_interval_secs, "rollover_interval_secs"),
    ] {
        let (value, detail) = match activity.next(operation) {
            Next::At(at) => (
                format_rfc3339(at),
                match operation {
                    Operation::Snapshot => activity.next_snapshot_reason.clone().unwrap_or_default(),
                    _ => String::new(),
                },
            ),
            Next::Now => ("running now".to_string(), String::new()),
            Next::NotScheduled if interval == 0 => (
                "not scheduled".to_string(),
                format!("{knob} is 0: only when asked for"),
            ),
            Next::NotScheduled => (
                "not scheduled".to_string(),
                "the schedule is not running in this process".to_string(),
            ),
        };
        push(&format!("next_{}_at", operation.name()), value, &detail);
    }
    match activity.next(Operation::Catalogue) {
        Next::At(at) => push("next_catalogue_load_at", format_rfc3339(at), "the bucket has not answered yet"),
        Next::Now => push("next_catalogue_load_at", "running now".to_string(), ""),
        Next::NotScheduled => {}
    }

    out
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// One knob `SHOW CONFIG` reports and `SET CONFIG` may accept.
struct ConfigKey {
    section: &'static str,
    key: &'static str,
    /// Whether a running server can change it. A `false` here is not a missing
    /// feature: the value is read once at start-up into a `OnceLock` that later
    /// code assumes is stable, and making it mutable would mean auditing every
    /// reader for what a mid-flight change does.
    hot: bool,
    /// The statement or flag that changes it, quoted verbatim so a console can
    /// offer it.
    set_with: &'static str,
    /// The values it takes, `|`-separated, for a console's dropdown; `:N`
    /// marks a numeric parameter (`quorum:N`). Empty for a free number or
    /// text.
    options: &'static str,
    help: &'static str,
}

const CONFIG_KEYS: &[ConfigKey] = &[
    ConfigKey {
        section: "server",
        key: "batch_size",
        hot: false,
        set_with: "--batch-size N (restart)",
        options: "",
        help: "row pointers fetched per batch",
    },
    ConfigKey {
        section: "server",
        key: "concurrent_threads",
        hot: false,
        set_with: "--concurrent-threads N (restart)",
        options: "",
        help: "workers a query may use",
    },
    ConfigKey {
        section: "index",
        key: "residency",
        hot: false,
        set_with: "--index-residency memory|hybrid|disk (restart)",
        options: "memory|hybrid|disk",
        help: "where B-tree, hash, path and gin indexes keep their entries: memory, or sorted runs on \
               disk behind a block cache (hybrid: large cache and memory part; disk: small ones)",
    },
    ConfigKey {
        section: "index",
        key: "cache_mb",
        hot: false,
        set_with: "--index-cache-mb N (restart)",
        options: "",
        help: "the paged indexes' block cache in MiB, shared by every table; 0 is the residency's \
               default (1024 hybrid, 64 disk)",
    },
    ConfigKey {
        section: "index",
        key: "delta_mb",
        hot: false,
        set_with: "--index-delta-mb N (restart)",
        options: "",
        help: "the memory part each paged index holds before writing it as a run, in MiB; 0 is the \
               residency's default (256 hybrid, 16 disk)",
    },
    ConfigKey {
        section: "server",
        key: "malloc_arenas",
        hot: false,
        set_with: "--malloc-arenas N (restart)",
        options: "",
        help: "glibc malloc arenas; 0 is glibc's default (8 per core). Fewer saves memory and costs \
               throughput under concurrency: 1 measured -61% point reads and -53% inserts at 16 \
               clients for -11% RSS",
    },
    ConfigKey {
        section: "wal",
        key: "enabled",
        hot: false,
        // No flag sets it: the log-off mode was never reachable or tested,
        // and later durability work (in-place writes, the outcome log)
        // assumes the log. Advertising `--wal` named a flag that does not
        // exist, so a server configured by this row would not start.
        set_with: "fixed: always on",
        options: "true",
        help: "route durable writes through the log",
    },
    ConfigKey {
        section: "wal",
        key: "checkpoint_bytes",
        hot: false,
        set_with: "--wal-checkpoint-bytes N (restart)",
        options: "",
        help: "log bytes between checkpoints",
    },
    ConfigKey {
        section: "wal",
        key: "prealloc_kb",
        hot: false,
        set_with: "--wal-prealloc-kb KB (restart)",
        options: "",
        help: "KiB of zeros the log is extended by ahead of its appends; 0 = off",
    },
    ConfigKey {
        section: "wal",
        key: "synchronous_commit",
        hot: true,
        set_with: "SET CONFIG wal.synchronous_commit = off",
        options: "on|off",
        help: "commits wait for their fdatasync; off risks the last writes, not the database",
    },
    ConfigKey {
        section: "wal",
        key: "writer_delay_ms",
        hot: true,
        set_with: "SET CONFIG wal.writer_delay_ms = 200",
        options: "",
        help: "how long an asynchronous commit may go unsynced",
    },
    ConfigKey {
        section: "cache",
        key: "enabled",
        hot: false,
        set_with: "--enable-cache BOOL (restart)",
        options: "true|false",
        help: "serve repeated queries from a known offset",
    },
    ConfigKey {
        section: "cache",
        key: "size",
        hot: false,
        set_with: "--cache-size N (restart)",
        options: "",
        help: "entries the query cache holds when it is on",
    },
    ConfigKey {
        section: "filter",
        key: "enabled",
        hot: true,
        set_with: "SET CONFIG filter.enabled = on",
        options: "true|false",
        help: "master switch for the filter index",
    },
    ConfigKey {
        section: "filter",
        key: "backfill_on_open",
        hot: true,
        set_with: "SET CONFIG filter.backfill_on_open = on",
        options: "true|false",
        help: "index pre-existing rows at open",
    },
    ConfigKey {
        section: "filter",
        key: "min_pruning_ratio",
        hot: true,
        set_with: "SET CONFIG filter.min_pruning_ratio = 0.9",
        options: "",
        help: "skip the mask when it prunes less than this (0..1)",
    },
    ConfigKey {
        section: "filter",
        key: "checkpoint_interval_secs",
        hot: true,
        set_with: "SET CONFIG filter.checkpoint_interval_secs = 60",
        options: "",
        help: "how often the maintenance task checkpoints",
    },
    ConfigKey {
        section: "filter",
        key: "min_f",
        hot: true,
        set_with: "SET CONFIG filter.min_f = 8",
        options: "",
        help: "floor on fingerprint bits (4..16)",
    },
    ConfigKey {
        section: "filter",
        key: "default_f",
        hot: true,
        set_with: "SET CONFIG filter.default_f = 12",
        options: "",
        help: "fingerprint bits before cardinality is known",
    },
    ConfigKey {
        section: "filter",
        key: "max_f",
        hot: true,
        set_with: "SET CONFIG filter.max_f = 16",
        options: "",
        help: "ceiling on fingerprint bits (4..16)",
    },
    ConfigKey {
        section: "filter",
        key: "min_selectivity",
        hot: true,
        set_with: "SET CONFIG filter.min_selectivity = 0.1",
        options: "",
        help: "largest row fraction a predicate may match and still be indexed",
    },
    ConfigKey {
        section: "filter",
        key: "min_table_rows",
        hot: true,
        set_with: "SET CONFIG filter.min_table_rows = 10000",
        options: "",
        help: "tables smaller than this are scanned without consulting the index",
    },
    ConfigKey {
        section: "filter",
        key: "zone_bounds",
        hot: true,
        set_with: "SET CONFIG filter.zone_bounds = on",
        options: "true|false",
        help: "keep per-zone min/max for range pruning",
    },
    ConfigKey {
        section: "filter",
        key: "bloom",
        hot: true,
        set_with: "SET CONFIG filter.bloom = off",
        options: "true|false",
        help: "keep a per-superzone span summary",
    },
    ConfigKey {
        section: "replication",
        key: "active",
        hot: true,
        set_with: "REPLICATION ENABLE | REPLICATION DISABLE",
        options: "true|false",
        help: "ship committed transactions to the peers",
    },
    ConfigKey {
        section: "replication",
        key: "compression",
        hot: true,
        set_with: "SET CONFIG replication.compression = 'auto:zstd:1'",
        options: "off|zstd:N|auto:zstd:N|always:zstd:N",
        help: "none | zstd[:level] | auto[:zstd[:level]]",
    },
    ConfigKey {
        section: "replication",
        key: "mode",
        hot: true,
        set_with: "SET CONFIG replication.mode = 'quorum:1'",
        options: "async|sync|majority|all|quorum:N",
        help: "async | sync | majority | quorum:N | all",
    },
    ConfigKey {
        section: "replication",
        key: "conflict",
        hot: true,
        set_with: "SET CONFIG replication.conflict = 'last-writer-wins'",
        options: "abort|skip|last-writer-wins",
        help: "abort | skip | last-writer-wins",
    },
    ConfigKey {
        section: "replication",
        key: "ack_timeout_ms",
        hot: true,
        set_with: "SET CONFIG replication.ack_timeout_ms = 2000",
        options: "",
        help: "how long a synchronous commit waits for peers",
    },
    ConfigKey {
        section: "replication",
        key: "batch_max_records",
        hot: true,
        set_with: "SET CONFIG replication.batch_max_records = 256",
        options: "",
        help: "records in one outbound batch",
    },
    ConfigKey {
        section: "replication",
        key: "batch_linger_us",
        hot: true,
        set_with: "SET CONFIG replication.batch_linger_us = 500",
        options: "",
        help: "how long a sender waits for more records",
    },
    ConfigKey {
        section: "query_stats",
        key: "enabled",
        hot: true,
        set_with: "SET CONFIG query_stats.enabled = off",
        options: "on|off",
        help: "record what each statement cost, for SHOW QUERIES and pg_stat_statements",
    },
    ConfigKey {
        section: "query_stats",
        key: "recent",
        hot: true,
        set_with: "SET CONFIG query_stats.recent = 256",
        options: "",
        help: "statements kept for SHOW QUERIES; the per-shape totals are kept regardless",
    },
    ConfigKey {
        section: "query_stats",
        key: "introspection",
        hot: true,
        set_with: "SET CONFIG query_stats.introspection = on",
        options: "on|off",
        help: "record catalogue reads (pg_catalog, information_schema) too; off keeps console polling out",
    },
    ConfigKey {
        section: "foreign_keys",
        key: "deferral",
        hot: true,
        set_with: "SET CONFIG foreign_keys.deferral = off",
        options: "on|off",
        help: "check DEFERRABLE INITIALLY DEFERRED keys (and SET CONSTRAINTS ... DEFERRED) at COMMIT; off checks every key at once",
    },
    ConfigKey {
        section: "mssql",
        key: "batch_transaction",
        hot: true,
        set_with: "SET CONFIG mssql.batch_transaction = off",
        options: "on|off",
        help: "SQL Server front end: a batch ends on an error as SQL Server's does (a compile error runs none of it, so a batch that writes runs as one transaction; 208/245 stop it keeping what ran; 2627/547/8134 fail the statement only); off commits each statement alone and goes on after any error",
    },
    ConfigKey {
        section: "vacuum",
        key: "enabled",
        hot: true,
        set_with: "SET CONFIG vacuum.enabled = on",
        options: "",
        help: "background reclamation, for every table in this database",
    },
    ConfigKey {
        section: "semantic",
        key: "enabled",
        hot: true,
        set_with: "SET CONFIG semantic.enabled = on",
        options: "on|off",
        help: "embed texts for search_text columns declared semantic; off, they are searched by their words and embedded once it is on again",
    },
    ConfigKey {
        section: "semantic",
        key: "threads",
        hot: true,
        set_with: "SET CONFIG semantic.threads = 4",
        options: "",
        help: "texts embedded at once; 0 is half the cores",
    },
    ConfigKey {
        section: "semantic",
        key: "exact",
        hot: true,
        set_with: "SET CONFIG semantic.exact = on",
        options: "on|off",
        help: "the model's products in f32 as it was published; off, the large ones are made from eight-bit numbers, nearly twice as fast, a vector moving by about a thousandth of its length",
    },
    ConfigKey {
        section: "js",
        key: "enabled",
        hot: true,
        set_with: "SET CONFIG js.enabled = on",
        options: "on|off",
        help: "PREVIEW: functions written in JavaScript (CREATE FUNCTION ... LANGUAGE javascript); off, one can be neither created nor called",
    },
    ConfigKey {
        section: "js",
        key: "memory_limit_mb",
        hot: true,
        set_with: "SET CONFIG js.memory_limit_mb = 16",
        options: "",
        help: "PREVIEW: megabytes the JavaScript runtime of one worker process may hold, and its process three times that and 32 MB; 0 is no limit; a change is the next call's",
    },
    ConfigKey {
        section: "js",
        key: "timeout_ms",
        hot: true,
        set_with: "SET CONFIG js.timeout_ms = 5000",
        options: "",
        help: "PREVIEW: milliseconds one call of a JavaScript function may run; 250 past it its worker process is ended; 0 leaves it to statement_timeout",
    },
    ConfigKey {
        section: "js",
        key: "workers",
        hot: true,
        set_with: "SET CONFIG js.workers = 8",
        options: "",
        help: "PREVIEW: worker processes there may be at once for JavaScript functions, one database computing in half of them at most; 0 is twice the cores, from 4 to 64",
    },
    ConfigKey {
        section: "vacuum",
        key: "precise_horizon",
        hot: true,
        set_with: "SET CONFIG vacuum.precise_horizon = on",
        options: "on|off",
        help: "reclaim a version no live snapshot can see, so one long transaction does not hold back the space of every version deleted after it began",
    },
    ConfigKey {
        section: "data_checksums",
        key: "verify",
        hot: true,
        set_with: "SET CONFIG data_checksums.verify = on",
        options: "on|off",
        help: "a scan compares every row it reads with its checksum and fails with XX001 rather than serve a damaged one",
    },
    ConfigKey {
        section: "scrub",
        key: "repair_from_peers",
        hot: true,
        set_with: "SET CONFIG scrub.repair_from_peers = on",
        options: "on|off",
        help: "a damaged row the scrub finds is rewritten from a replication peer's copy with the same checksum",
    },
    ConfigKey {
        section: "analytics",
        key: "job_secs",
        hot: true,
        set_with: "SET CONFIG analytics.job_secs = 60",
        options: "",
        help: "seconds between passes over the analytics tables, which drop partitions past their retention and write settled rows into row groups (0 is off)",
    },
    ConfigKey {
        section: "analytics",
        key: "settle_here",
        hot: true,
        set_with: "SET CONFIG analytics.settle_here = on",
        options: "on, off",
        help: "whether this node's job moves the rows of settling tables while the database replicates: on one node only, whose moves the others receive (without replication the job always does)",
    },
    ConfigKey {
        section: "analytics",
        key: "memory_mb",
        hot: true,
        set_with: "SET CONFIG analytics.memory_mb = 4096",
        options: "",
        help: "MiB columnar statements may hold together before their GROUP BYs and joins go on from temporary files (0 is half of --memory-limit, or of the memory there is)",
    },
    ConfigKey {
        section: "analytics",
        key: "key_reads_by_index",
        hot: true,
        set_with: "SET CONFIG analytics.key_reads_by_index = off",
        options: "on, off",
        help: "whether a query that names rows of a columnar table by its primary or a unique key is answered through the table's index and row copy, and not from its row groups",
    },
    ConfigKey {
        section: "analytics",
        key: "compress_text",
        hot: true,
        set_with: "SET CONFIG analytics.compress_text = off",
        options: "on, off",
        help: "whether new row groups store long text by a table of its most common byte sequences: about half the size, and read a little slower (row groups already written are read either way)",
    },
    ConfigKey {
        section: "analytics",
        key: "delete_marks",
        hot: true,
        set_with: "SET CONFIG analytics.delete_marks = off",
        options: "on, off",
        help: "whether a DELETE with a condition notes the rows it takes out of a column-only table's row groups, which a server before 1.3.0 cannot read, or writes each group that holds one again without them (rows noted already are left out either way; VACUUM FULL takes them away)",
    },
    ConfigKey {
        section: "analytics",
        key: "update_groups",
        hot: true,
        set_with: "SET CONFIG analytics.update_groups = off",
        options: "on, off",
        help: "whether an UPDATE of 4096 rows or more of a column-only table writes them from row group to row group, or takes each through the row files (triggers, RETURNING, CHECK constraints and assigned keys go through those either way)",
    },
    ConfigKey {
        section: "analytics",
        key: "merge_groups",
        hot: true,
        set_with: "SET CONFIG analytics.merge_groups = off",
        options: "on, off",
        help: "whether small row groups of a column-only table are put together in the background, and those that lost a quarter of their rows written again without them",
    },
    ConfigKey {
        section: "analytics",
        key: "row_group_rows",
        hot: true,
        set_with: "SET CONFIG analytics.row_group_rows = 8192",
        options: "1024 to 122880",
        help: "the rows a new row group of a columnar table ends at; a group is built whole in memory before it is written, so fewer rows bound that memory on a small machine, and compress and prune a little worse (row groups already written are read whatever they hold)",
    },
    ConfigKey {
        section: "scrub",
        key: "interval_hours",
        hot: true,
        set_with: "SET CONFIG scrub.interval_hours = 24",
        options: "",
        help: "hours between background scrubs, which read every row back and check it against its checksum (0 is off)",
    },
    ConfigKey {
        section: "scrub",
        key: "rate_mb",
        hot: true,
        set_with: "SET CONFIG scrub.rate_mb = 32",
        options: "",
        help: "the most a scrub reads, in MiB a second (0 is no limit)",
    },
    ConfigKey {
        section: "auto_compact",
        key: "enabled",
        hot: true,
        set_with: "SET CONFIG auto_compact.enabled = on",
        options: "on|off",
        help: "compact (VACUUM FULL) tables and partitions whose pointer slots are mostly dead, without being asked",
    },
    ConfigKey {
        section: "auto_compact",
        key: "interval_secs",
        hot: true,
        set_with: "SET CONFIG auto_compact.interval_secs = 60",
        options: "",
        help: "seconds between two looks at every table and open partition",
    },
    ConfigKey {
        section: "auto_compact",
        key: "min_slots",
        hot: true,
        set_with: "SET CONFIG auto_compact.min_slots = 2048",
        options: "",
        help: "pointer slots a table or partition has before it can be due at all",
    },
    ConfigKey {
        section: "auto_compact",
        key: "ratio",
        hot: true,
        set_with: "SET CONFIG auto_compact.ratio = 8",
        options: "",
        help: "due when the slots are this many times the live rows (an update-heavy table); 0 turns this rule off",
    },
    ConfigKey {
        section: "auto_compact",
        key: "dead_fraction",
        hot: true,
        set_with: "SET CONFIG auto_compact.dead_fraction = 0.25",
        options: "",
        help: "due when this fraction of the slots is dead (a retention table or partition), 0..1; 0 turns this rule off",
    },
    ConfigKey {
        section: "auto_compact",
        key: "dead_fraction_max_slots",
        hot: true,
        set_with: "SET CONFIG auto_compact.dead_fraction_max_slots = 131072",
        options: "",
        help: "the dead_fraction rule applies only up to this many slots, bounding how long it stops a table; 0 is no limit",
    },
    ConfigKey {
        section: "auto_compact",
        key: "cooldown_secs",
        hot: true,
        set_with: "SET CONFIG auto_compact.cooldown_secs = 600",
        options: "",
        help: "seconds between two automatic compactions of one table or partition; with time_share_pct on, the most it waits",
    },
    ConfigKey {
        section: "auto_compact",
        key: "time_share_pct",
        hot: true,
        set_with: "SET CONFIG auto_compact.time_share_pct = 2",
        options: "",
        help: "percent of its time a table may spend stopped by automatic compaction: a run of d waits d * 100 / pct before the next, at most cooldown_secs; 0 always waits cooldown_secs",
    },
    ConfigKey {
        section: "auto_compact",
        key: "checkpoint_wait_ms",
        hot: true,
        set_with: "SET CONFIG auto_compact.checkpoint_wait_ms = 250",
        options: "",
        help: "how long an automatic compaction retries the log checkpoint, its table stopped, before cutting the files without one; 0 never checkpoints and never cuts them, so the pointer file only grows",
    },
    ConfigKey {
        section: "storage",
        key: "max_open_files",
        hot: true,
        set_with: "SET CONFIG storage.max_open_files = 0",
        options: "",
        help: "file handles table files may hold in this process, across databases, two for each file in use; past it \
               the files of idle tables are closed, and opened again by their next use; 0 derives it: three quarters \
               of the process's open-file limit less 2,048, and at most a quarter of the machine's (fs.file-max)",
    },
    ConfigKey {
        section: "partition",
        key: "open_budget",
        hot: true,
        set_with: "SET CONFIG partition.open_budget = 0",
        options: "",
        help: "partitions open at once in this process, across tables; past it an open closes idle ones first; 0 derives it from the descriptor limit",
    },
    ConfigKey {
        section: "partition",
        key: "max_open",
        hot: false,
        set_with: "--partition-max-open N (restart)",
        options: "",
        help: "the most partitions a derived open budget allows (partition.open_budget = 0), across tables; \
               a start raises the open-file limit for it, ten descriptors each over a 2,048 reserve, as far \
               as the hard limit allows; RDB_PARTITION_MAX_OPEN sets it as the flag does",
    },
    ConfigKey {
        section: "partition",
        key: "idle_close_secs",
        hot: true,
        set_with: "SET CONFIG partition.idle_close_secs = 300",
        options: "",
        help: "seconds a partition goes without a routed access before it closes; 0 turns idle close off",
    },
    ConfigKey {
        section: "shard",
        key: "schema_epoch",
        hot: true,
        set_with: "SET CONFIG shard.schema_epoch = 2",
        options: "",
        help: "the schema epoch a shard classifies statements under; cluster DDL raises it on every shard once their \
               fingerprints agree, and gateways drop templates of older epochs; never goes down",
    },
    ConfigKey {
        section: "shard",
        key: "ddl_fence",
        hot: true,
        set_with: "SET CONFIG shard.ddl_fence = 'orders,items'",
        options: "",
        help: "tables a cluster DDL is changing: statements touching them are refused with a retryable 40001 until \
               rdb-shard ddl lifts it (''), so none reads one shard's new schema and another's old",
    },
    ConfigKey {
        section: "partition",
        key: "resident_budget",
        hot: true,
        set_with: "SET CONFIG partition.resident_budget = 0",
        options: "",
        help: "estimated bytes open partitions may hold in memory, across tables; past it an open closes idle ones first, \
               before the count budget is reached; 0 bounds them by count alone",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "idle_checkpoint_secs",
        hot: true,
        set_with: "SET CONFIG index_snapshot.idle_checkpoint_secs = 300",
        options: "",
        help: "seconds a table goes unwritten before its index snapshot is taken; 0 turns the idle checkpoint off",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "seal_timeout_ms",
        hot: true,
        set_with: "SET CONFIG index_snapshot.seal_timeout_ms = 5000",
        options: "",
        help: "how long a mandatory snapshot (shutdown, rdb_index_checkpoint) waits for writers in flight",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "shutdown_deadline_secs",
        hot: true,
        set_with: "SET CONFIG index_snapshot.shutdown_deadline_secs = 120",
        options: "",
        help: "the whole of shutdown's snapshots; keep it below the service manager's stop timeout",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "writeback_mb",
        hot: true,
        set_with: "SET CONFIG index_snapshot.writeback_mb = 64",
        options: "",
        help: "MiB of a snapshot written between two writeback starts",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "parallel_seals",
        hot: true,
        set_with: "SET CONFIG index_snapshot.parallel_seals = 0",
        options: "",
        help: "how many tables a stop, or the prepare before a restart, snapshots at once, within a quarter of the free memory; 0 is by the cores, at most 16; 1 is one after another",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "delta_stop",
        hot: true,
        set_with: "SET CONFIG index_snapshot.delta_stop = on",
        options: "on|off",
        help: "on: a stop keeps a table's last snapshot when at most 10000 row versions, and at most 1% of the table, came after it, and the next open indexes those; off: a stop writes every changed table's snapshot",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "index_storage",
        hot: true,
        set_with: "SET CONFIG index_snapshot.index_storage = snapshot",
        options: "rebuild|snapshot",
        help: "rebuild: indexes are built from rows at every open; snapshot: seals write B-tree, hash and path indexes, and an open loads them",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "max_concurrent_loads",
        hot: true,
        set_with: "SET CONFIG index_snapshot.max_concurrent_loads = 4",
        options: "",
        help: "index loads at open running at once, costliest first; 0 is half the cores",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "load_wait_ms",
        hot: true,
        set_with: "SET CONFIG index_snapshot.load_wait_ms = 600",
        options: "",
        help: "how long a query waits for an index load at open before it scans",
    },
    ConfigKey {
        section: "index_snapshot",
        key: "audit_rate",
        hot: true,
        set_with: "SET CONFIG index_snapshot.audit_rate = 64",
        options: "",
        help: "1 in this many index loads is checked against a copy read from rows in the background; 0 checks none",
    },
    ConfigKey {
        section: "roles",
        key: "create_database_roles",
        hot: true,
        set_with: "SET CONFIG roles.create_database_roles = owner",
        options: "owner|all",
        help: "which roles CREATE DATABASE gives the new database: its creator and its OWNER (owner), or every role of the default database with its verifier (all)",
    },
];

fn config_keys() -> Vec<Row> {
    CONFIG_KEYS
        .iter()
        .map(|k| {
            row(&[
                Cell::Text(k.section.to_string()),
                Cell::Text(k.key.to_string()),
                Cell::Text(String::new()),
                Cell::Flag(k.hot),
                Cell::Text(k.set_with.to_string()),
                Cell::Text(k.help.to_string()),
                Cell::Text(String::new()),
                Cell::Text(k.options.to_string()),
                Cell::Text(String::new()),
            ])
        })
        .collect()
}

fn config(database: &Arc<Database>) -> Vec<Row> {
    let filters = crate::filter_settings();
    let resolved = filters.resolve("", "");
    let replication = database.replication.config();

    let value_of = |section: &str, key: &str| -> String {
        match (section, key) {
            ("server", "batch_size") => crate::batch_size().to_string(),
            ("server", "concurrent_threads") => crate::max_permits_threads().to_string(),
            ("server", "malloc_arenas") => crate::malloc_arenas().to_string(),
            ("index", "residency") => crate::core::index::paged::residency().name().to_string(),
            ("index", "cache_mb") => crate::core::index::paged::cache_mb_setting().to_string(),
            ("index", "delta_mb") => crate::core::index::paged::delta_mb_setting().to_string(),
            ("wal", "enabled") => crate::wal_enabled().to_string(),
            ("wal", "checkpoint_bytes") => crate::wal_checkpoint_bytes().to_string(),
            ("wal", "prealloc_kb") => (crate::wal_prealloc_bytes() / 1024).to_string(),
            // `on`/`off`, not `true`/`false`: it carries a PostgreSQL setting's
            // name, its help and `set_with` both spell it that way, and it is
            // what someone types back into a console's edit box.
            ("wal", "synchronous_commit") => if crate::synchronous_commit() {
                "on"
            } else {
                "off"
            }
            .to_string(),
            ("wal", "writer_delay_ms") => crate::wal_writer_delay_ms().to_string(),
            ("cache", "enabled") => crate::cache::query_cache::enabled().to_string(),
            ("cache", "size") => crate::cache::query_cache::entries().to_string(),
            ("filter", "enabled") => filters.enabled().to_string(),
            ("filter", "backfill_on_open") => filters.backfill_on_open().to_string(),
            ("filter", "min_pruning_ratio") => filters.min_pruning_ratio().to_string(),
            ("filter", "checkpoint_interval_secs") => {
                filters.checkpoint_interval_secs().to_string()
            }
            ("filter", "min_f") => resolved.cfg.min_f.to_string(),
            ("filter", "default_f") => resolved.cfg.default_f.to_string(),
            ("filter", "max_f") => resolved.cfg.max_f.to_string(),
            ("filter", "min_selectivity") => resolved.cfg.min_selectivity.to_string(),
            ("filter", "min_table_rows") => resolved.cfg.min_table_rows.to_string(),
            ("filter", "zone_bounds") => resolved.zone_bounds.to_string(),
            ("filter", "bloom") => resolved.bloom.to_string(),
            ("replication", "active") => database.replication.is_active().to_string(),
            // In SET CONFIG's syntax (`auto:zstd:1`, `quorum:1`), so a console
            // can match the value to its options and copy it back.
            ("replication", "compression") => replication.compression.to_string(),
            ("replication", "mode") => replication.sync_mode.to_string(),
            ("replication", "conflict") => replication.conflict.to_string(),
            ("replication", "ack_timeout_ms") => replication.ack_timeout.as_millis().to_string(),
            ("replication", "batch_max_records") => replication.batch_max_records.to_string(),
            ("replication", "batch_linger_us") => replication.batch_linger.as_micros().to_string(),
            // Reclamation is per table, and the whole point of reporting it
            // here is that a console can turn it off for a database. It reads
            // as on unless every table has it off.
            #[cfg(feature = "query_stats")]
            ("query_stats", "enabled") => if crate::core::query_stats::enabled() {
                "on"
            } else {
                "off"
            }
            .to_string(),
            #[cfg(feature = "query_stats")]
            ("query_stats", "recent") => crate::core::query_stats::capacity().to_string(),
            ("foreign_keys", "deferral") => {
                if crate::core::rql::deferred_constraints::enabled() { "on" } else { "off" }.to_string()
            }
            #[cfg(feature = "mssql_wire")]
            ("mssql", "batch_transaction") => {
                if crate::mssql::conn::batch_transaction() { "on" } else { "off" }.to_string()
            }
            #[cfg(feature = "query_stats")]
            ("query_stats", "introspection") => {
                if crate::core::query_stats::introspection_recorded() { "on" } else { "off" }.to_string()
            }
            #[cfg(not(feature = "query_stats"))]
            ("query_stats", _) => "not built".to_string(),
            ("vacuum", "enabled") => "per table".to_string(),
            ("vacuum", "precise_horizon") => if crate::core::vacuum::precise_horizon() { "on" } else { "off" }.to_string(),
            ("auto_compact", "enabled") => if crate::auto_compact_enabled() { "on" } else { "off" }.to_string(),
            ("semantic", "enabled") => if crate::core::semantic::enabled() { "on" } else { "off" }.to_string(),
            ("semantic", "threads") => crate::core::semantic::threads().to_string(),
            ("semantic", "exact") => if crate::core::semantic::exact() { "on" } else { "off" }.to_string(),
            ("js", "enabled") => if !crate::core::js::built() { "not built" } else if crate::core::js::enabled() { "on" } else { "off" }.to_string(),
            ("js", "memory_limit_mb") => crate::core::js::memory_limit_mb().to_string(),
            ("js", "timeout_ms") => crate::core::js::timeout_ms().to_string(),
            ("js", "workers") => crate::core::js::workers_setting().to_string(),
            ("data_checksums", "verify") => if crate::core::row_checksums::verify_on() { "on" } else { "off" }.to_string(),
            ("analytics", "job_secs") => crate::pgwire::declared_partition_statements::analytics::JOB_SECS.load(Ordering::Relaxed).to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "settle_here") => if crate::pgwire::declared_partition_statements::settling::SETTLE_HERE.load(Ordering::Relaxed) { "on" } else { "off" }.to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "settle_here") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "memory_mb") => (crate::core::columnar::exec::room::limit() >> 20).to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "memory_mb") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "key_reads_by_index") => if crate::core::columnar::exec::by_key_on() { "on" } else { "off" }.to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "key_reads_by_index") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "compress_text") => if crate::core::columnar::symbols::enabled() { "on" } else { "off" }.to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "compress_text") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "delete_marks") => if crate::core::columnar::marks::enabled() { "on" } else { "off" }.to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "delete_marks") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "update_groups") => if crate::core::columnar::store::regroup::enabled() { "on" } else { "off" }.to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "update_groups") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "merge_groups") => if crate::core::columnar::store::rewrite::enabled() { "on" } else { "off" }.to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "merge_groups") => "not built".to_string(),
            #[cfg(feature = "columnar")]
            ("analytics", "row_group_rows") => crate::core::columnar::group::rows_most().to_string(),
            #[cfg(not(feature = "columnar"))]
            ("analytics", "row_group_rows") => "not built".to_string(),
            ("scrub", "interval_hours") => crate::core::scrub::interval_hours().to_string(),
            ("scrub", "rate_mb") => crate::core::scrub::rate_mb().to_string(),
            ("scrub", "repair_from_peers") => if crate::core::scrub::repair_from_peers() { "on" } else { "off" }.to_string(),
            ("auto_compact", "interval_secs") => crate::auto_compact_interval_secs().to_string(),
            ("auto_compact", "min_slots") => crate::auto_compact_min_slots().to_string(),
            ("auto_compact", "ratio") => crate::auto_compact_ratio().to_string(),
            ("auto_compact", "dead_fraction") => crate::auto_compact_dead_fraction().to_string(),
            ("auto_compact", "dead_fraction_max_slots") => crate::auto_compact_dead_fraction_max_slots().to_string(),
            ("auto_compact", "cooldown_secs") => crate::auto_compact_cooldown_secs().to_string(),
            ("auto_compact", "time_share_pct") => crate::auto_compact_time_share_pct().to_string(),
            ("auto_compact", "checkpoint_wait_ms") => crate::auto_compact_checkpoint_wait_ms().to_string(),
            ("roles", "create_database_roles") => crate::auth::create_database_roles().to_string(),
            ("storage", "max_open_files") => crate::core::storage_providers::handles::limit().to_string(),
            ("partition", "open_budget") => crate::core::partition::budget::process_figures().0.to_string(),
            ("partition", "max_open") => crate::core::partition::budget::settings::max_open().to_string(),
            ("partition", "idle_close_secs") => crate::core::partition::budget::settings::idle_close_secs().to_string(),
            ("partition", "resident_budget") => crate::core::partition::budget::settings::resident_budget().to_string(),
            #[cfg(feature = "sharding")]
            ("shard", "schema_epoch") => crate::core::shard::rshard::SCHEMA_EPOCH.load(Ordering::Acquire).to_string(),
            #[cfg(feature = "sharding")]
            ("shard", "ddl_fence") => crate::core::shard::ddl::fence(),
            ("index_snapshot", "idle_checkpoint_secs") => {
                crate::core::index_store::seal::settings::idle_checkpoint_secs().to_string()
            }
            ("index_snapshot", "seal_timeout_ms") => {
                crate::core::index_store::seal::settings::seal_timeout().as_millis().to_string()
            }
            ("index_snapshot", "shutdown_deadline_secs") => {
                crate::core::index_store::seal::settings::shutdown_deadline().as_secs().to_string()
            }
            ("index_snapshot", "writeback_mb") => crate::core::index_store::seal::settings::writeback_mb().to_string(),
            ("index_snapshot", "parallel_seals") => {
                crate::core::index_store::seal::settings::parallel_seals().to_string()
            }
            ("index_snapshot", "delta_stop") => {
                if crate::core::index_store::seal::settings::delta_stop() { "on" } else { "off" }.to_string()
            }
            ("index_snapshot", "index_storage") => {
                crate::core::index_store::load::settings::index_storage().name().to_string()
            }
            ("index_snapshot", "max_concurrent_loads") => {
                crate::core::index_store::load::settings::max_concurrent_loads().to_string()
            }
            ("index_snapshot", "load_wait_ms") => {
                crate::core::index_store::load::settings::load_wait().as_millis().to_string()
            }
            ("index_snapshot", "audit_rate") => crate::core::index_store::audit::settings::audit_rate().to_string(),
            _ => String::new(),
        }
    };

    CONFIG_KEYS
        .iter()
        .map(|k| {
            row(&[
                Cell::Text(k.section.to_string()),
                Cell::Text(k.key.to_string()),
                Cell::Text(value_of(k.section, k.key)),
                Cell::Flag(k.hot),
                Cell::Text(k.set_with.to_string()),
                Cell::Text(k.help.to_string()),
                Cell::Text(pending_of(k)),
                Cell::Text(k.options.to_string()),
                Cell::Text(source_of(k)),
            ])
        })
        .collect()
}

/// The value saved for the next start, when it differs from the running one.
fn pending_of(k: &ConfigKey) -> String {
    if k.hot {
        return String::new();
    }
    crate::configuration::saved::pending(&format!("{}.{}", k.section, k.key)).unwrap_or_default()
}

/// Where a key's running value came from at start-up; empty for a key that
/// acts on a database (`replication.*`, `vacuum.enabled`), which is never
/// saved. A hot key a session changes and saves reads `saved` from then on,
/// unless a flag set it at start-up: that flag wins at the next start, so it
/// stays `command line`.
fn source_of(k: &ConfigKey) -> String {
    if k.hot && !process_wide(k.section, k.key) {
        return String::new();
    }
    crate::configuration::saved::source(&format!("{}.{}", k.section, k.key)).name().to_string()
}

/// A startup key's value, checked and in the spelling SHOW CONFIG shows it
/// in, for saving. `main` reads it back with the parser it uses for the flag.
pub fn startup_value(section: &str, name: &str, value: &str) -> Result<String, String> {
    let v = value.trim().trim_matches('\'');
    let number = |min: u64, max: u64| -> Result<String, String> {
        let n: u64 = v
            .parse()
            .map_err(|_| format!("`{v}` is not a whole number for {section}.{name}"))?;
        if n < min || n > max {
            return Err(format!("{section}.{name} takes {min} to {max}, not {n}"));
        }
        Ok(n.to_string())
    };
    match (section, name) {
        ("server", "batch_size") => number(1, 10_000_000),
        ("server", "concurrent_threads") => number(1, 4096),
        ("server", "malloc_arenas") => number(0, 4096),
        ("wal", "checkpoint_bytes") => number(1, u64::MAX),
        ("wal", "prealloc_kb") => number(0, 1 << 20),
        ("cache", "enabled") => parse_bool(v).map(|b| b.to_string()),
        // The slot array is built whole at start, two slots an entry.
        ("cache", "size") => number(1, 100_000_000),
        ("partition", "max_open") => number(
            crate::core::partition::budget::MIN_OPEN as u64,
            crate::core::partition::budget::MAX_OPEN_LIMIT as u64,
        ),
        ("index", "residency") => crate::core::index::paged::Residency::parse(v)
            .map(|r| r.name().to_string())
            .ok_or_else(|| format!("`{v}` is not a residency (memory, hybrid or disk)")),
        ("index", "cache_mb") | ("index", "delta_mb") => number(0, 1 << 20),
        ("wal", "enabled") => Err("wal.enabled is fixed: the log is always on".to_string()),
        _ => Err(format!("{section}.{name} cannot be saved for the next start")),
    }
}

/// Changes one knob, where the engine can do it without a restart.
///
/// Every hot key is delegated to the subsystem that already owns it — the
/// filter surface, the replication surface, the tables themselves — rather than
/// reimplemented. That is what keeps `SET CONFIG filter.max_f = 20` and
/// `SET FILTER max_f = 20` from drifting into meaning different things.
///
/// A hot key is applied and then saved, so that a restart does not silently
/// undo it ([`save_hot`]).
async fn set_config(database: &Arc<Database>, key: &str, value: &str) -> Result<String, String> {
    let reply = set_config_in(Some(database), key, value).await?;
    Ok(match spec_of(key) {
        Some(spec) if spec.hot => reply + &save_hot(spec, value),
        _ => reply,
    })
}

fn spec_of(key: &str) -> Option<&'static ConfigKey> {
    let (section, name) = key.split_once('.')?;
    CONFIG_KEYS.iter().find(|k| k.section == section && k.key == name)
}

/// Saves a hot key a session just changed, and says what a restart will do
/// with it, as a clause for the reply. The value is saved as given, not as
/// `SHOW CONFIG` shows it: `partition.open_budget = 0` shows the budget it
/// derives, and a start has to derive it again. It already took effect, so a
/// save that fails does not fail the statement; the reply says so.
fn save_hot(spec: &ConfigKey, value: &str) -> String {
    let full = format!("{}.{}", spec.section, spec.key);
    if !process_wide(spec.section, spec.key) {
        return "; not saved: it acts on this database, so a restart returns it to the start-up value".to_string();
    }
    let value = value.trim().trim_matches(|c| c == '\'' || c == '"');
    match crate::configuration::saved::save(&full, value) {
        Err(why) => format!("; applied now but not saved, so a restart undoes it: {why}"),
        Ok(()) if crate::configuration::saved::shadowed_by_flag(&full) => {
            "; saved, but this server was started with a flag for it, which wins over a saved value \
             at the next start, so remove the flag for this to hold"
                .to_string()
        }
        Ok(()) => {
            // What a restart would now report, and so what this one does.
            crate::configuration::saved::record(&full, value, crate::configuration::saved::Source::Saved);
            "; saved, so it holds after a restart".to_string()
        }
    }
}

/// Applies the hot keys a session saved ([`save_hot`]) at a start, under the
/// flags: a key `given` says was set at start-up is left to that value and
/// recorded as the command line's. Records every process-wide hot key's
/// source for `SHOW CONFIG`.
///
/// Synchronous and database-free, so the server can call it before its
/// runtime exists and an embedding application inside its Builder's checks;
/// either way before any database opens, so the opens see the values.
/// Returns a warning for each saved value that was refused: a bad line is
/// reported and skipped, never a reason not to start, and the file is left
/// as it is.
pub fn apply_saved_hot_keys(
    stored: &std::collections::BTreeMap<String, String>,
    given: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    use crate::configuration::saved::{self, Source};
    let mut warnings = Vec::new();
    for k in CONFIG_KEYS.iter().filter(|k| k.hot && process_wide(k.section, k.key)) {
        let full = format!("{}.{}", k.section, k.key);
        let (text, source) = if given(&full) {
            (String::new(), Source::CommandLine)
        } else if let Some(value) = stored.get(&full) {
            match set_process_wide(&full, k.section, k.key, value) {
                Ok(_) => (value.clone(), Source::Saved),
                Err(e) => {
                    warnings.push(format!("{}: `{full} = {value}` was not applied: {e}", saved::FILE_NAME));
                    (String::new(), Source::Default)
                }
            }
        } else {
            (String::new(), Source::Default)
        };
        saved::record(&full, text, source);
    }
    warnings
}

/// `SET CONFIG` for a process that configures the engine in code rather than
/// through a session: an embedding application seeding the hot keys the way
/// the server binary's flags do. With `None` no database is open yet, which
/// is when a starting value belongs, so that the opens see it; the keys that
/// act on a database (`replication.*`, `vacuum.enabled`) then say so.
///
/// A key read once at start-up is refused here, where a session's `SET
/// CONFIG` would save it for the next start: the caller is the start.
pub async fn set_config_at_start(
    database: Option<&Arc<Database>>,
    key: &str,
    value: &str,
) -> Result<String, String> {
    let known = key
        .split_once('.')
        .and_then(|(section, name)| CONFIG_KEYS.iter().find(|k| k.section == section && k.key == name));
    if let Some(spec) = known
        && !spec.hot
    {
        return Err(format!(
            "{key} is read once, before the engine starts ({}); it has no live setter",
            spec.set_with
        ));
    }
    set_config_in(database, key, value).await
}

/// Whether `key` (`section.key`) is one `SET CONFIG` changes on a running
/// engine, `None` when there is no such key. `SHOW CONFIG KEYS`' `hot`.
pub fn config_key_is_hot(key: &str) -> Option<bool> {
    let (section, name) = key.split_once('.')?;
    CONFIG_KEYS.iter().find(|k| k.section == section && k.key == name).map(|k| k.hot)
}

/// What a key that acts on a database answers before one is open.
fn needs_database<'a>(database: Option<&'a Arc<Database>>, key: &str) -> Result<&'a Arc<Database>, String> {
    database.ok_or_else(|| format!("{key} acts on a database, and none is open yet"))
}

/// [`set_config`], with or without an open database
/// ([`set_config_at_start`]).
async fn set_config_in(database: Option<&Arc<Database>>, key: &str, value: &str) -> Result<String, String> {
    let (section, name) = key.split_once('.').ok_or_else(|| {
        format!(
            "`{}` is not a config key; they are `section.key`, and SHOW CONFIG KEYS lists them",
            key
        )
    })?;

    let spec = CONFIG_KEYS
        .iter()
        .find(|k| k.section == section && k.key == name)
        .ok_or_else(|| format!("unknown config key `{}` (try SHOW CONFIG KEYS)", key))?;

    if !spec.hot {
        // Read once at start-up: saved for the next start rather than
        // applied (configuration::saved), in the spelling SHOW CONFIG shows,
        // so `pending` compares like with like.
        let canonical = startup_value(section, name, value)?;
        let full = format!("{section}.{name}");
        crate::configuration::saved::save(&full, &canonical)?;
        let mut reply = format!("{full} = {canonical} is saved and takes effect at the next start");
        if crate::configuration::saved::shadowed_by_flag(&full) {
            reply.push_str(&format!(
                "; but this server was started with a flag for it (`{}`), which wins over a saved value, \
                 so remove the flag for it to take effect",
                spec.set_with
            ));
        }
        return Ok(reply);
    }

    if process_wide(section, name) {
        return set_process_wide(key, section, name, value);
    }
    match section {
        "replication" => {
            let database = needs_database(database, key)?;
            if name == "active" {
                let statement = if parse_bool(value)? {
                    "REPLICATION ENABLE"
                } else {
                    "REPLICATION DISABLE"
                };
                let lines = crate::replication::sql::execute(statement, database).await?;
                return Ok(lines.join("; "));
            }
            let lines = crate::replication::sql::execute(
                &format!("REPLICATION SET {} = '{}'", name, value),
                database,
            )
            .await?;
            Ok(lines.join("; "))
        }
        "vacuum" => {
            let database = needs_database(database, key)?;
            let enabled = parse_bool(value)?;
            // Every target is found before any is changed: a table that cannot
            // serve data refuses the whole statement rather than leave it
            // reported applied to rows it never reached. A partitioned table's
            // targets are its materialized partitions, open or closed (it
            // keeps the value for every partition it opens later); one
            // materialized later takes it too.
            let names = table_names(database);
            let mut targets: Vec<Arc<DbTable>> = Vec::new();
            let mut partitioned: Vec<Arc<crate::core::partition::table::PartitionedTable>> = Vec::new();
            let mut touched = 0usize;
            let mut partitions = 0usize;
            for name in names {
                match database.relation(&name) {
                    None => continue,
                    Some(Relation::Plain(table)) => {
                        table.data().map_err(|e| e.to_string())?;
                        targets.push(table);
                    }
                    Some(Relation::Partitioned(table)) => {
                        table.check().map_err(|e| e.to_string())?;
                        partitioned.push(table);
                    }
                }
                touched += 1;
            }
            for table in &targets {
                table.set_vacuum_enabled(enabled).map_err(|e| e.to_string())?;
            }
            for table in &partitioned {
                partitions += table.set_vacuum_enabled(enabled).map_err(|e| e.to_string())?;
            }
            Ok(format!(
                "background reclamation {} for {} table{}{}",
                if enabled { "enabled" } else { "disabled" },
                touched,
                if touched == 1 { "" } else { "s" },
                if partitions > 0 {
                    format!(" ({} partition{})", partitions, if partitions == 1 { "" } else { "s" })
                } else {
                    String::new()
                }
            ))
        }
        _ => Err(format!("`{}` has no live setter", key)),
    }
}

/// The sections whose hot keys are process-wide state rather than a
/// database's: what a session's `SET CONFIG` saves, and what a start applies
/// from the settings file ([`apply_saved_hot_keys`]). `replication.*` and
/// `vacuum.enabled` act on an open database and are neither.
const PROCESS_WIDE_SECTIONS: &[&str] = &[
    "wal", "storage", "filter", "query_stats", "auto_compact", "partition", "index_snapshot", "shard", "roles", "foreign_keys", "mssql",
    "data_checksums", "scrub",
    "analytics", "semantic", "js",
];

/// Whether `section.name` is process-wide: its section's, or one key of a
/// section that otherwise acts on a database (`vacuum.precise_horizon`
/// beside the per-database `vacuum.enabled`). `data_checksums` and `scrub`
/// were left out of the list when their keys were added, so `SET CONFIG`
/// refused every one of them ("has no live setter"), and
/// `vacuum.precise_horizon` was applied but never saved.
fn process_wide(section: &str, name: &str) -> bool {
    PROCESS_WIDE_SECTIONS.contains(&section) || (section, name) == ("vacuum", "precise_horizon")
}

/// Sets one process-wide hot key. Synchronous, so that a start can apply the
/// saved ones before its runtime exists.
fn set_process_wide(key: &str, section: &str, name: &str, value: &str) -> Result<String, String> {
    match section {
        "roles" => match name {
            "create_database_roles" => {
                crate::auth::set_create_database_roles(value)?;
                Ok(format!(
                    "CREATE DATABASE now gives the new database {}",
                    if crate::auth::create_database_roles() == "all" {
                        "every role of the default database"
                    } else {
                        "its creator and its OWNER"
                    }
                ))
            }
            _ => Err(format!("`{}` has no live setter", key)),
        },
        "wal" => match name {
            "synchronous_commit" => {
                let on = crate::parse_synchronous_commit(value).ok_or_else(|| {
                    format!(
                        "`{}` is not a value for synchronous_commit (use on/off)",
                        value
                    )
                })?;
                crate::set_synchronous_commit(on);
                // Turning it back on says nothing about what was committed while
                // it was off. Flushing that backlog here makes the guarantee
                // start from this statement rather than from the writer's next
                // round, which is what an operator turning it on expects.
                if on {
                    crate::core::log_writer::flush_now();
                }
                Ok(format!(
                    "synchronous_commit is now {}{}",
                    if on { "on" } else { "off" },
                    if on {
                        "; everything committed so far is durable"
                    } else {
                        ""
                    }
                ))
            }
            "writer_delay_ms" => {
                let ms: u64 = value
                    .trim()
                    .parse()
                    .map_err(|_| format!("`{}` is not a number of milliseconds", value))?;
                crate::set_wal_writer_delay_ms(ms);
                Ok(format!(
                    "an asynchronous commit is now at most {} ms from the disk",
                    crate::wal_writer_delay_ms()
                ))
            }
            _ => Err(format!("`{}` has no live setter", key)),
        },
        "filter" => {
            let lines =
                crate::core::filter::sql::execute(&format!("SET FILTER {} = {}", name, value))?;
            Ok(lines.join("; "))
        }
        "mssql" => match name {
            #[cfg(feature = "mssql_wire")]
            "batch_transaction" => {
                let on = parse_bool(value)?;
                crate::mssql::conn::set_batch_transaction(on);
                Ok(format!(
                    "SQL Server batches that write {}",
                    if on { "now run as one transaction" } else { "now commit statement by statement" }
                ))
            }
            _ => Err(format!("`{}` has no live setter", key)),
        },
        "foreign_keys" => match name {
            "deferral" => {
                let on = parse_bool(value)?;
                crate::core::rql::deferred_constraints::set_enabled(on);
                Ok(format!(
                    "deferred foreign keys are {}",
                    if on { "now checked at COMMIT" } else { "now checked at once, like every other key" }
                ))
            }
            _ => Err(format!("`{}` has no live setter", key)),
        },
        "query_stats" => {
            #[cfg(not(feature = "query_stats"))]
            {
                let _ = value;
                Err(NO_QUERY_STATS.to_string())
            }
            #[cfg(feature = "query_stats")]
            match name {
                "enabled" => {
                    let on = parse_bool(value)?;
                    crate::core::query_stats::set_enabled(on);
                    // Turning it off is not the same as forgetting: what was
                    // recorded stays readable, which is what someone turning it
                    // off *because* of what they just saw would expect.
                    Ok(format!(
                        "statement statistics are now {}{}",
                        if on { "on" } else { "off" },
                        if on {
                            ""
                        } else {
                            "; what was already recorded is still readable"
                        }
                    ))
                }
                "introspection" => {
                    let on = parse_bool(value)?;
                    crate::core::query_stats::set_introspection_recorded(on);
                    Ok(format!("catalogue reads are {} recorded", if on { "now" } else { "no longer" }))
                }
                "recent" => {
                    let n: usize = value
                        .trim()
                        .parse()
                        .map_err(|_| format!("`{}` is not a number of statements", value))?;
                    crate::core::query_stats::set_capacity(n);
                    Ok(format!(
                        "SHOW QUERIES now keeps {} statement{}",
                        crate::core::query_stats::capacity(),
                        if crate::core::query_stats::capacity() == 1 {
                            ""
                        } else {
                            "s"
                        }
                    ))
                }
                _ => Err(format!("`{}` has no live setter", key)),
            }
        }
        "semantic" => {
            let v = value.trim().trim_matches('\'');
            match name {
                "enabled" => {
                    let on = parse_bool(v)?;
                    crate::core::semantic::set_enabled(on);
                    Ok(format!("semantic embedding is now {}", if on { "on" } else { "off" }))
                }
                "threads" => {
                    let n: usize = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    crate::core::semantic::set_threads(n);
                    Ok(format!("{key} is now {}", crate::core::semantic::threads()))
                }
                "exact" => {
                    let on = parse_bool(v)?;
                    crate::core::semantic::set_exact(on);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                _ => Err(format!("`{}` has no live setter", key)),
            }
        }
        "js" => {
            let v = value.trim().trim_matches('\'');
            match name {
                "enabled" => {
                    let on = parse_bool(v)?;
                    if on && !crate::core::js::built() {
                        return Err("JavaScript functions are not built into this server (feature js_functions)".to_string());
                    }
                    crate::core::js::set_enabled(on);
                    Ok(format!("JavaScript functions (preview) are now {}", if on { "on" } else { "off" }))
                }
                "memory_limit_mb" => {
                    let n: u64 = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    crate::core::js::set_memory_limit_mb(n);
                    Ok(format!("{key} is now {n}"))
                }
                "timeout_ms" => {
                    let n: u64 = v.parse().map_err(|_| format!("`{}` is not a number of milliseconds", value))?;
                    crate::core::js::set_timeout_ms(n);
                    Ok(format!("{key} is now {n}"))
                }
                "workers" => {
                    let n: u64 = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    if n > 1024 {
                        return Err(format!("{key} is at most 1024"));
                    }
                    crate::core::js::set_workers(n);
                    Ok(format!("{key} is now {n}"))
                }
                _ => Err(format!("`{}` has no live setter", key)),
            }
        }
        "vacuum" => match name {
            "precise_horizon" => {
                let on = parse_bool(value.trim().trim_matches('\''))?;
                crate::core::vacuum::set_precise_horizon(on);
                Ok(format!(
                    "the precise version horizon is now {}{}",
                    if on { "on" } else { "off" },
                    if on { " (for snapshots taken from now; older ones keep the bound until they end)" } else { "" }
                ))
            }
            _ => Err(format!("`{}` has no live setter", key)),
        },
        "data_checksums" => {
            let v = value.trim().trim_matches('\'');
            match name {
                "verify" => {
                    let on = parse_bool(v)?;
                    crate::core::row_checksums::set_verify(on);
                    Ok(format!("checking rows against their checksums on read is now {}", if on { "on" } else { "off" }))
                }
                _ => Err(format!("`{}` has no live setter", key)),
            }
        }
        "analytics" => {
            let v = value.trim().trim_matches('\'');
            match name {
                "job_secs" => {
                    let n: u64 = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    crate::pgwire::declared_partition_statements::analytics::JOB_SECS.store(n, Ordering::Relaxed);
                    Ok(format!("{key} is now {n}"))
                }
                #[cfg(feature = "columnar")]
                "settle_here" => {
                    let on = parse_bool(v)?;
                    crate::pgwire::declared_partition_statements::settling::SETTLE_HERE.store(on, Ordering::Relaxed);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                #[cfg(feature = "columnar")]
                "memory_mb" => {
                    let n: u64 = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    crate::core::columnar::exec::room::set_limit(n << 20);
                    Ok(format!("{key} is now {}", crate::core::columnar::exec::room::limit() >> 20))
                }
                #[cfg(feature = "columnar")]
                "key_reads_by_index" => {
                    let on = match v.to_ascii_lowercase().as_str() {
                        "on" | "true" | "1" => true,
                        "off" | "false" | "0" => false,
                        _ => return Err(format!("`{}` is not on or off for {}", value, key)),
                    };
                    crate::core::columnar::exec::set_by_key(on);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                #[cfg(feature = "columnar")]
                "delete_marks" => {
                    let on = match v.to_ascii_lowercase().as_str() {
                        "on" | "true" | "1" => true,
                        "off" | "false" | "0" => false,
                        _ => return Err(format!("`{}` is not on or off for {}", value, key)),
                    };
                    crate::core::columnar::marks::set_enabled(on);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                #[cfg(feature = "columnar")]
                "update_groups" => {
                    let on = match v.to_ascii_lowercase().as_str() {
                        "on" | "true" | "1" => true,
                        "off" | "false" | "0" => false,
                        _ => return Err(format!("`{}` is not on or off for {}", value, key)),
                    };
                    crate::core::columnar::store::regroup::set_enabled(on);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                #[cfg(feature = "columnar")]
                "merge_groups" => {
                    let on = match v.to_ascii_lowercase().as_str() {
                        "on" | "true" | "1" => true,
                        "off" | "false" | "0" => false,
                        _ => return Err(format!("`{}` is not on or off for {}", value, key)),
                    };
                    crate::core::columnar::store::rewrite::set_enabled(on);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                #[cfg(feature = "columnar")]
                "row_group_rows" => {
                    let n: usize = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    Ok(format!("{key} is now {}", crate::core::columnar::group::set_rows_most(n)))
                }
                #[cfg(feature = "columnar")]
                "compress_text" => {
                    let on = match v.to_ascii_lowercase().as_str() {
                        "on" | "true" | "1" => true,
                        "off" | "false" | "0" => false,
                        _ => return Err(format!("`{}` is not on or off for {}", value, key)),
                    };
                    crate::core::columnar::symbols::set_enabled(on);
                    Ok(format!("{key} is now {}", if on { "on" } else { "off" }))
                }
                _ => Err(format!("`{}` has no live setter", key)),
            }
        }
        "scrub" => {
            let v = value.trim().trim_matches('\'');
            match name {
                "interval_hours" => {
                    let h: f64 = v
                        .parse()
                        .ok()
                        .filter(|h: &f64| h.is_finite() && *h >= 0.0)
                        .ok_or_else(|| format!("`{}` is not a number of hours for {}", value, key))?;
                    crate::core::scrub::set_interval_hours(h);
                    Ok(format!("{key} is now {}", crate::core::scrub::interval_hours()))
                }
                "rate_mb" => {
                    let n: u64 = v.parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
                    crate::core::scrub::set_rate_mb(n);
                    Ok(format!("{key} is now {}", crate::core::scrub::rate_mb()))
                }
                "repair_from_peers" => {
                    let on = parse_bool(v)?;
                    crate::core::scrub::set_repair_from_peers(on);
                    Ok(format!("repairing damaged rows from a peer is now {}", if on { "on" } else { "off" }))
                }
                _ => Err(format!("`{}` has no live setter", key)),
            }
        }
        "auto_compact" => {
            let v = value.trim().trim_matches('\'');
            match name {
                "enabled" => {
                    let on = parse_bool(v)?;
                    crate::set_auto_compact_enabled(on);
                    return Ok(format!("automatic compaction is now {}", if on { "on" } else { "off" }));
                }
                "dead_fraction" => {
                    let f: f64 = v
                        .parse()
                        .map_err(|_| format!("`{}` is not a fraction (0..1) for {}", value, key))?;
                    crate::set_auto_compact_dead_fraction(f)?;
                    return Ok(format!("{key} is now {}", crate::auto_compact_dead_fraction()));
                }
                _ => {}
            }
            let n: u64 = v
                .parse()
                .map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
            let now = match name {
                "interval_secs" => {
                    crate::set_auto_compact_interval_secs(n);
                    crate::auto_compact_interval_secs()
                }
                "min_slots" => {
                    crate::set_auto_compact_min_slots(n);
                    crate::auto_compact_min_slots()
                }
                "ratio" => {
                    crate::set_auto_compact_ratio(n);
                    crate::auto_compact_ratio()
                }
                "dead_fraction_max_slots" => {
                    crate::set_auto_compact_dead_fraction_max_slots(n);
                    crate::auto_compact_dead_fraction_max_slots()
                }
                "cooldown_secs" => {
                    crate::set_auto_compact_cooldown_secs(n);
                    crate::auto_compact_cooldown_secs()
                }
                "time_share_pct" => {
                    crate::set_auto_compact_time_share_pct(n);
                    crate::auto_compact_time_share_pct()
                }
                "checkpoint_wait_ms" => {
                    crate::set_auto_compact_checkpoint_wait_ms(n);
                    crate::auto_compact_checkpoint_wait_ms()
                }
                _ => return Err(format!("`{}` has no live setter", key)),
            };
            Ok(format!("{key} is now {now}"))
        }
        #[cfg(feature = "sharding")]
        "shard" if name == "ddl_fence" => {
            crate::core::shard::ddl::set_fence(value.trim().trim_matches('\''));
            return Ok(format!("{key} is now '{}'", crate::core::shard::ddl::fence()));
        }
        #[cfg(feature = "sharding")]
        "shard" if name == "schema_epoch" => {
            let n: u64 = value.trim().parse().map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
            let was = crate::core::shard::rshard::SCHEMA_EPOCH.fetch_max(n, Ordering::AcqRel);
            if n < was {
                return Err(format!("{key} is {was}; an epoch never goes down"));
            }
            return Ok(format!("{key} is now {n}"));
        }
        "storage" if name == "max_open_files" => {
            use crate::core::storage_providers::handles;
            let n: u64 = value
                .trim()
                .trim_matches('\'')
                .parse()
                .map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
            handles::set_max_open_files(n);
            // The budget in effect, as SHOW CONFIG reports it.
            let in_effect = handles::limit();
            Ok(if n == 0 {
                format!("{key} is now derived from the open-file limits: {in_effect}")
            } else {
                format!("{key} is now {in_effect}")
            })
        }
        "partition" => {
            use crate::core::partition::budget::settings;
            let n: u64 = value
                .trim()
                .trim_matches('\'')
                .parse()
                .map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
            match name {
                "open_budget" => {
                    settings::set_open_budget(n);
                    // The budget in effect, as SHOW CONFIG reports it: 0
                    // derives it from the descriptor limit.
                    let in_effect = crate::core::partition::budget::process_figures().0;
                    return Ok(if n == 0 {
                        format!("{key} is now derived from the descriptor limit: {in_effect}")
                    } else {
                        format!("{key} is now {in_effect}")
                    });
                }
                "idle_close_secs" => settings::set_idle_close_secs(n),
                "resident_budget" => settings::set_resident_budget(n),
                _ => return Err(format!("`{}` has no live setter", key)),
            }
            Ok(format!("{key} is now {n}"))
        }
        "index_snapshot" => {
            use crate::core::index_store::seal::settings;
            if name == "index_storage" {
                use crate::core::index_store::load::settings::{IndexStorage, set_index_storage};
                let s = IndexStorage::parse(value)
                    .ok_or_else(|| format!("`{}` is not rebuild or snapshot for {}", value, key))?;
                set_index_storage(s);
                return Ok(format!("{key} is now {}", s.name()));
            }
            if name == "delta_stop" {
                let on = parse_bool(value.trim().trim_matches('\''))?;
                settings::set_delta_stop(on);
                return Ok(format!("{key} is now {}", if on { "on" } else { "off" }));
            }
            let n: u64 = value
                .trim()
                .trim_matches('\'')
                .parse()
                .map_err(|_| format!("`{}` is not a whole number for {}", value, key))?;
            match name {
                "idle_checkpoint_secs" => settings::set_idle_checkpoint_secs(n),
                "seal_timeout_ms" => settings::set_seal_timeout_ms(n),
                "shutdown_deadline_secs" => settings::set_shutdown_deadline_secs(n),
                "writeback_mb" => settings::set_writeback_mb(n),
                "parallel_seals" => settings::set_parallel_seals(n),
                "max_concurrent_loads" => crate::core::index_store::load::settings::set_max_concurrent_loads(n),
                "load_wait_ms" => crate::core::index_store::load::settings::set_load_wait_ms(n),
                "audit_rate" => crate::core::index_store::audit::settings::set_audit_rate(n),
                _ => return Err(format!("`{}` has no live setter", key)),
            }
            Ok(format!("{key} is now {n}"))
        }
        _ => Err(format!("`{}` has no live setter", key)),
    }
}

/// A boolean as `SET CONFIG` takes one; also what `--query-stats` parses.
pub fn parse_bool(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "yes" | "1" | "t" => Ok(true),
        "false" | "off" | "no" | "0" | "f" => Ok(false),
        other => Err(format!(
            "`{}` is not a boolean (use on/off, true/false, 1/0)",
            other
        )),
    }
}

// ---------------------------------------------------------------------------
// Naming and encoding
// ---------------------------------------------------------------------------

/// The SQL type name a column would be declared with.
///
/// A column's type as it was declared, modifiers included: `VARCHAR(40)`,
/// `CHAR(3)`, `NUMERIC(10,2)`, `TIMESTAMP(3)`, `INTEGER[]`. Each is a name
/// `CREATE TABLE` and `ALTER COLUMN … TYPE` accept, so a console can offer
/// it back unchanged.
///
/// The bare storage name dropped them: a `VARCHAR(40)` column read `TEXT`
/// and a `NUMERIC(10,2)` one `NUMERIC`, so a console editing the column
/// offered a different type than the one it had, and saving the form
/// unchanged would have lifted the length limit.
pub(crate) fn declared_type(
    field: &crate::core::row::schema::SchemaField,
    schema: &crate::core::row::schema::TableSchema,
) -> String {
    use crate::core::rql::type_modifier::TextTypmod;
    match crate::core::rql::type_modifier::catalogue_type_of(field) {
        Some(26) => return "OID".to_string(),
        Some(18) => return "\"char\"".to_string(),
        Some(19) => return "NAME".to_string(),
        Some(oid) => return crate::core::rql::type_modifier::reg_name(oid).unwrap_or("oid").to_ascii_uppercase(),
        None => {}
    }
    // `literal_type`: a `timestamp` column is named as one.
    let base = field.literal_type();
    match (&base, field.text_typmod()) {
        (_, Some(TextTypmod::Varchar(0))) => "VARCHAR".to_string(),
        (_, Some(TextTypmod::Varchar(n))) => format!("VARCHAR({n})"),
        (_, Some(TextTypmod::Bpchar(0))) => "BPCHAR".to_string(),
        (_, Some(TextTypmod::Bpchar(n))) => format!("CHAR({n})"),
        (_, Some(element @ TextTypmod::Element(_))) => element.type_name().to_ascii_uppercase(),
        (DbType::BPCHAR(n), None) if *n > 0 => format!("CHAR({n})"),
        (DbType::DECIMAL, _) => match schema
            .type_modifiers
            .iter()
            .find(|m| !m.is_deleted && m.column == field.name)
        {
            Some(m) => format!("NUMERIC({},{})", m.precision, m.scale),
            None => "NUMERIC".to_string(),
        },
        (
            DbType::TIMESTAMP | DbType::DATETIME | DbType::TIME | DbType::TIMETZ | DbType::INTERVAL,
            Some(TextTypmod::Precision(p)),
        ) => format!("{}({})", sql_type_name(&base), p & crate::core::rql::type_modifier::PRECISION_DIGITS),
        (DbType::BIT | DbType::VARBIT, Some(TextTypmod::Bits(n))) => format!("{}({n})", sql_type_name(&base)),
        _ => sql_type_name(&base).to_string(),
    }
}

/// Fuller than `json_map::sql_type_name`, which only has to name the types JSON
/// inference produces; a console shows whatever the schema actually holds.
pub fn sql_type_name(db_type: &DbType) -> &'static str {
    match db_type {
        DbType::JSONB => "JSONB",
        DbType::JSONTEXT => "JSON",
        DbType::TSVECTOR => "TSVECTOR",
        DbType::RECORD => "RECORD",
        DbType::I8 => "TINYINT",
        DbType::I16 => "SMALLINT",
        DbType::I32 => "INTEGER",
        DbType::I64 => "BIGINT",
        DbType::I128 => "HUGEINT",
        DbType::U8 => "UTINYINT",
        DbType::U16 => "USMALLINT",
        DbType::U32 => "UINTEGER",
        DbType::U64 => "UBIGINT",
        DbType::U128 => "UHUGEINT",
        DbType::F32 => "REAL",
        DbType::F64 => "DOUBLE PRECISION",
        DbType::BOOL => "BOOLEAN",
        DbType::CHAR => "CHAR",
        DbType::STRING => "TEXT",
        DbType::DATETIME => "TIMESTAMPTZ",
        DbType::TIMESTAMP => "TIMESTAMP",
        DbType::UUID => "UUID",
        DbType::INET => "INET",
        DbType::CIDR => "CIDR",
        DbType::BYTEA => "BYTEA",
        DbType::ARRAY => "ARRAY",
        DbType::DECIMAL => "NUMERIC",
        DbType::NULL => "NULL",
        // DATE, TIME, INTERVAL, the network, bit, geometric and range
        // types: each named as a column declares it. They read `UNKNOWN`,
        // which no statement accepts back.
        other => crate::core::rql::cte::sql_type_name(other).unwrap_or("UNKNOWN"),
    }
}

/// A foreign key's columns as a description lists them: `a`, or `(a, b)`
/// for a composite key.
fn key_list(columns: &[String]) -> String {
    match columns {
        [column] => column.clone(),
        _ => format!("({})", columns.join(", ")),
    }
}

fn action_name(action: &crate::core::rql::foreign_key::ReferentialAction) -> &'static str {
    use crate::core::rql::foreign_key::ReferentialAction::*;
    match action {
        NoAction => "NO ACTION",
        Restrict => "RESTRICT",
        Cascade => "CASCADE",
        SetNull => "SET NULL",
        SetDefault => "SET DEFAULT",
    }
}

// ---------------------------------------------------------------------------
// Query statistics
// ---------------------------------------------------------------------------

/// Why there is nothing to report, when the binary cannot report it.
///
/// An error rather than an empty result set, for the same reason `SHOW BACKUP
/// STATUS` says so: "nothing has run yet" and "this build does not record what
/// runs" want two different things done about them.
#[cfg(not(feature = "query_stats"))]
const NO_QUERY_STATS: &str = "this server was built without the `query_stats` feature, so it records nothing about \
     what it runs; rebuild with `--features query_stats`";

#[cfg(not(feature = "query_stats"))]
fn recent_queries(_limit: Option<u64>, _database: &str) -> Result<Vec<Row>, String> {
    Err(NO_QUERY_STATS.to_string())
}

#[cfg(not(feature = "query_stats"))]
fn query_stats(_database: &str) -> Result<Vec<Row>, String> {
    Err(NO_QUERY_STATS.to_string())
}

#[cfg(not(feature = "query_stats"))]
fn reset_query_stats() -> Result<String, String> {
    Err(NO_QUERY_STATS.to_string())
}

/// Whether the running session may see a statement `username` ran in
/// `in_database`, asked from `database`: a superuser sees every one (where a
/// tenancy policy holds it to its database, every role's there); any other
/// role its own, in its own database, as `pg_stat_activity` and
/// `pg_stat_statements` show another role's work to it as nothing. Outside
/// a session (an internal statement), the database's own alone.
#[cfg(feature = "query_stats")]
fn may_see(database: &str, in_database: &str, username: Option<&str>) -> bool {
    match crate::core::cancel::reader() {
        Some(v) => {
            sees(crate::core::policy_hooks::session_is_process_admin(database), &v, database, in_database, username)
        }
        None => in_database == database,
    }
}

/// [`may_see`] for `viewer`; `everywhere`: nothing holds a superuser to its
/// own database.
#[cfg(feature = "query_stats")]
fn sees(everywhere: bool, viewer: &crate::core::cancel::Viewer, database: &str, in_database: &str, username: Option<&str>) -> bool {
    if viewer.superuser {
        return everywhere || in_database == database;
    }
    in_database == database && username.is_none_or(|u| u == viewer.user)
}

/// The last statements this server answered, newest first: those the
/// asking session may see ([`may_see`]).
///
/// The text is what the client sent, minus comments and minus anything after a
/// `PASSWORD` keyword ([`crate::core::query_stats`] redacts before storing
/// rather than before printing). It was shown to any session whatever it
/// was: another role's statements, in another tenant's database too.
#[cfg(feature = "query_stats")]
fn recent_queries(limit: Option<u64>, database: &str) -> Result<Vec<Row>, String> {
    let limit = limit.map(|n| n as usize).unwrap_or(usize::MAX);
    Ok(crate::core::query_stats::recent(usize::MAX)
        .into_iter()
        .filter(|record| may_see(database, &record.database, Some(&record.username)))
        .take(limit)
        .map(|record| {
            let status = if record.error.is_some() {
                "error"
            } else {
                "ok"
            };
            row(&[
                Cell::Text(crate::pg_params::format_timestamp_us(
                    record.started_unix_us,
                )),
                Cell::Real(record.duration_us as f64 / 1_000.0),
                Cell::Number(record.rows),
                Cell::Number(record.rows_scanned),
                Cell::Number(record.materialised),
                Cell::Real(record.materialised_us as f64 / 1_000.0),
                Cell::Text(status.to_string()),
                Cell::Text(record.database),
                Cell::Text(record.username),
                Cell::Text(record.sql),
                Cell::Text(record.error.unwrap_or_default()),
            ])
        })
        .collect())
}

/// `error`, the latest failure of a shape, for the running session: a role
/// that is not a superuser reads that of its own statement alone, and of
/// another's the code beside it.
#[cfg(feature = "query_stats")]
fn error_shown(error: String, of: &str) -> String {
    match crate::core::cancel::reader() {
        Some(v) if !v.superuser && v.user != of => String::new(),
        _ => error,
    }
}

/// One row per statement shape, the most expensive in total first.
#[cfg(feature = "query_stats")]
fn query_stats(database: &str) -> Result<Vec<Row>, String> {
    // Shapes are kept per database, not per role: a role that is not a
    // superuser sees its database's, as `pg_stat_statements` lists them.
    Ok(crate::core::query_stats::aggregated()
        .into_iter()
        .filter(|agg| may_see(database, &agg.database, None))
        .map(|agg| {
            row(&[
                // The hash uses the whole 64-bit range, so it is reported
                // signed — as PostgreSQL reports `queryid` — rather than as a
                // count that happens to be enormous.
                Cell::Signed(agg.queryid as i64),
                Cell::Number(agg.calls),
                Cell::Real(agg.total_us as f64 / 1_000.0),
                Cell::Real(agg.mean_us() / 1_000.0),
                Cell::Real(agg.min_us as f64 / 1_000.0),
                Cell::Real(agg.max_us as f64 / 1_000.0),
                Cell::Real(agg.stddev_us() / 1_000.0),
                Cell::Number(agg.rows),
                Cell::Number(agg.rows_scanned),
                Cell::Number(agg.materialised),
                Cell::Real(agg.materialised_us as f64 / 1_000.0),
                Cell::Number(agg.errors),
                Cell::Text(crate::pg_params::format_timestamp_us(agg.last_seen_unix_us)),
                Cell::Text(agg.query),
                Cell::Text(agg.database),
                Cell::Text(agg.last_sqlstate),
                Cell::Text(error_shown(agg.last_error, &agg.last_error_of)),
            ])
        })
        .collect())
}

#[cfg(feature = "query_stats")]
fn reset_query_stats() -> Result<String, String> {
    let (recent, shapes) = crate::core::query_stats::reset();
    Ok(format!(
        "forgot {} recent statement{} and {} statement shape{}",
        recent,
        if recent == 1 { "" } else { "s" },
        shapes,
        if shapes == 1 { "" } else { "s" }
    ))
}

/// Two of these are only ever constructed by the statement-statistics rows, so
/// a build without that feature has them declared and unused.
#[cfg_attr(not(feature = "query_stats"), allow(dead_code))]
pub(crate) enum Cell {
    Text(String),
    Number(u64),
    Flag(bool),
    /// A duration in milliseconds. Rendered rather than rounded to whole
    /// microseconds: a statement that took 340 µs reads as `0.34`, and a
    /// console that only ever saw `0` could not tell it from an instant one.
    Real(f64),
    /// A signed 64-bit integer, for the one figure here that is a hash rather
    /// than a count and so uses the whole range including the negative half.
    Signed(i64),
    /// Raw bytes, sent as `bytea` (the broker's message keys and values).
    Bytes(Vec<u8>),
    Null,
}

/// One result row of cells; shared with the other surfaces that answer SQL
/// with rows of their own (the broker's `BROKER` statements).
pub(crate) fn row(cells: &[Cell]) -> Row {
    let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
    for (index, cell) in cells.iter().enumerate() {
        let (bytes, column_type): (Vec<u8>, DbType) = match cell {
            Cell::Text(text) => (text.as_bytes().to_vec(), DbType::STRING),
            Cell::Number(n) => (
                crate::core::value_codec::count_as_bigint(*n).to_le_bytes().to_vec(),
                DbType::I64,
            ),
            Cell::Flag(b) => (vec![u8::from(*b)], DbType::BOOL),
            Cell::Real(v) => (v.to_le_bytes().to_vec(), DbType::F64),
            Cell::Signed(v) => (v.to_le_bytes().to_vec(), DbType::I64),
            Cell::Bytes(b) => (b.clone(), DbType::BYTEA),
            Cell::Null => (Vec::new(), DbType::NULL),
        };
        let mut block = MEMORY_POOL.acquire(bytes.len());
        block.into_slice_mut().copy_from_slice(&bytes);
        columns.push(Column {
            schema_id: crate::core::row::row::schema_id_of(index as u64),
            data: block,
            column_type,
        });
    }

    let length = columns.iter().map(|c| c.data.len()).sum::<usize>();
    Row {
        position: 0,
        columns,
        #[cfg(feature = "enable_long_row")]
        length: length as u64,
        #[cfg(not(feature = "enable_long_row"))]
        length: length as u32,
    }
}

/// `part` as a percentage of `whole`, and zero rather than a division by it.
fn percent(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        return 0.0;
    }
    part as f64 * 100.0 / whole as f64
}

pub(crate) fn rows(rows: Vec<Row>) -> Vec<u8> {
    let mut out = vec![2u8];
    for row in &rows {
        row.extend_serialized(&mut out);
    }
    out
}

pub(crate) fn failure(message: &str) -> Vec<u8> {
    let mut out = vec![3u8];
    out.extend_from_slice(message.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `SHOW QUERIES` and `SHOW QUERY STATS` showed every role's statements,
    /// in every database, to any session. A role now sees its own in its
    /// own database; a superuser every one; an internal statement (no
    /// session) its database's alone.
    #[cfg(feature = "query_stats")]
    #[tokio::test]
    async fn statement_history_shows_a_role_its_own() {
        use crate::core::cancel::{VIEWER, Viewer};
        let alice = Viewer { user: "alice".into(), superuser: false };
        VIEWER
            .scope(alice, async {
                assert!(may_see("shop", "shop", Some("alice")));
                assert!(!may_see("shop", "shop", Some("bob")), "another role's statement");
                assert!(!may_see("shop", "other", Some("alice")), "another database's");
                assert!(may_see("shop", "shop", None), "a statement with no role recorded, in its own database");
                assert!(!may_see("shop", "other", None));
                assert_eq!(error_shown("no".into(), "alice"), "no");
                assert_eq!(error_shown("no".into(), "bob"), "", "another role's error");
            })
            .await;
        let root = Viewer { user: "root".into(), superuser: true };
        VIEWER
            .scope(root, async {
                assert!(may_see("shop", "other", Some("bob")), "a superuser sees every one");
                // Held to its database by a tenancy policy: every role's there.
                let root = Viewer { user: "root".into(), superuser: true };
                assert!(sees(false, &root, "shop", "shop", Some("bob")));
                assert!(!sees(false, &root, "shop", "other", Some("bob")));
                assert!(!sees(false, &root, "shop", "other", Some("root")), "its own name elsewhere is another's role");
                assert!(!sees(false, &root, "shop", "other", None));
                assert_eq!(error_shown("no".into(), "bob"), "no");
            })
            .await;
        // After a `SET ROLE`, as the role it names.
        let root = Viewer { user: "root".into(), superuser: true };
        VIEWER
            .scope(root, async {
                use crate::core::cancel::{other_reader, reading_as};
                assert!(other_reader("root", true).is_none());
                let bob = other_reader("bob", false);
                reading_as(bob, async {
                    assert!(may_see("shop", "shop", Some("bob")));
                    assert!(!may_see("shop", "shop", Some("root")) && !may_see("shop", "other", Some("bob")));
                    assert!(other_reader("bob", false).is_none() && other_reader("root", true).is_some());
                })
                .await;
                assert!(may_see("shop", "other", Some("bob")));
            })
            .await;
        assert!(may_see("shop", "shop", Some("bob")));
        assert!(!may_see("shop", "other", Some("bob")), "no session: its own database only");
    }

    fn ok(sql: &str) -> Introspect {
        parse(sql).expect("recognised").expect("parsed")
    }

    #[test]
    fn the_statements_parse() {
        assert_eq!(ok("SHOW TABLES"), Introspect::Tables);
        assert_eq!(ok("show tables;"), Introspect::Tables);
        assert_eq!(ok("SHOW STATS"), Introspect::DatabaseStats);
        assert_eq!(ok("SHOW DATABASE STATS"), Introspect::DatabaseStats);
        assert_eq!(ok("show database quota;"), Introspect::DatabaseQuota);
        assert_eq!(ok("SHOW SCHEMA MAP"), Introspect::SchemaMap);
        assert_eq!(ok("SHOW CHECKS"), Introspect::Checks);
        assert_eq!(ok("SHOW CONFIG"), Introspect::Config);
        assert_eq!(ok("SHOW CONFIG KEYS"), Introspect::ConfigKeys);
        assert_eq!(ok("SHOW BACKUP STATUS"), Introspect::BackupStatus);
        assert_eq!(ok("show backup status;"), Introspect::BackupStatus);
        assert_eq!(
            ok("SHOW TABLE STATS users"),
            Introspect::TableStats("users".into())
        );
        assert_eq!(
            ok("SHOW COLUMNS FROM users"),
            Introspect::Columns("users".into())
        );
        assert_eq!(
            ok("SHOW COLUMNS users"),
            Introspect::Columns("users".into())
        );
        assert_eq!(ok("DESCRIBE users"), Introspect::Columns("users".into()));
        assert_eq!(ok("DESC users"), Introspect::Columns("users".into()));
        assert_eq!(ok("SHOW QUERIES"), Introspect::RecentQueries(None));
        assert_eq!(ok("show queries;"), Introspect::RecentQueries(None));
        assert_eq!(ok("SHOW QUERIES 20"), Introspect::RecentQueries(Some(20)));
        assert_eq!(ok("SHOW QUERY STATS"), Introspect::QueryStats);
        assert_eq!(ok("RESET QUERY STATS"), Introspect::ResetQueryStats);
        assert_eq!(ok("reset query stats;"), Introspect::ResetQueryStats);
    }

    /// A statement that starts like one of these and then goes wrong says which
    /// clause was unusable, rather than falling through to "unsupported query"
    /// — which would send `SHOW QUERIES x` to the engine to be parsed as SQL.
    #[test]
    fn the_statistics_statements_report_their_own_mistakes() {
        let err = |sql: &str| parse(sql).expect("recognised").expect_err("rejected");
        assert!(err("SHOW QUERIES x").contains("row count"));
        assert!(err("SHOW QUERIES 10 20").contains("at most a row count"));
        assert!(err("SHOW QUERY STATS extra").contains("no arguments"));
        assert!(err("RESET QUERY").contains("RESET QUERY STATS"));
        // `RESET` of anything else is not this surface's business: the wire
        // protocol answers `RESET search_path` for itself, and claiming it here
        // would turn a parameter reset into an error.
        assert!(parse("RESET search_path").is_none());
        assert!(parse("RESET ALL").is_none());
    }

    /// A console quotes and schema-qualifies every identifier, so the name
    /// arrives as `"public"."users"` rather than `users`.
    #[test]
    fn a_quoted_and_qualified_name_resolves_to_the_table() {
        assert_eq!(
            ok("SHOW TABLE STATS \"users\""),
            Introspect::TableStats("users".into())
        );
        assert_eq!(
            ok("SHOW COLUMNS FROM \"public\".\"users\""),
            Introspect::Columns("users".into())
        );
    }

    /// Catches a name cut at a space or at a dot inside its quotes.
    #[test]
    fn a_quoted_name_may_hold_a_space_or_a_dot() {
        let stored = "Mixed Case".replace(' ', crate::core::sql_scan::SPACE_IN_NAME);
        for sql in ["SHOW COLUMNS FROM \"Mixed Case\"", "DESCRIBE public.\"Mixed Case\";", "SHOW COLUMNS \"public\".\"Mixed Case\""] {
            assert_eq!(ok(sql), Introspect::Columns(stored.clone()), "{sql}");
        }
        assert_eq!(ok("SHOW TABLE STATS \"Mixed Case\""), Introspect::TableStats(stored));
        // Punctuation is stored as stand-ins, as a space is
        // (`sql_scan::stored_identifier`).
        assert_eq!(ok("SHOW COLUMNS FROM \"a.b\""), Introspect::Columns("a_0x2e_b".into()));
        assert_eq!(ok("SHOW COLUMNS FROM \"a\"\"b\""), Introspect::Columns("a_0x22_b".into()));
        // A view, as the session hands it over.
        assert_eq!(ok("SHOW COLUMNS FROM (SELECT a, ')' FROM t) AS v"), Introspect::Columns("v".into()));
        for sql in ["SHOW COLUMNS FROM a b", "SHOW COLUMNS FROM \"a\" b", "SHOW COLUMNS FROM (SELECT 1)", "SHOW COLUMNS FROM \"a"] {
            assert!(parse(sql).unwrap().is_err(), "{sql}");
        }
    }

    /// A start (an embedding application's Builder) sets hot keys with no
    /// database open. The keys that act on a database say so, a key read
    /// once is refused rather than saved for a start that is this one, and
    /// a process-wide key gets as far as its own check of the value.
    #[tokio::test]
    async fn set_config_at_start_needs_no_database_for_process_wide_keys() {
        for key in ["replication.mode", "replication.active", "vacuum.enabled"] {
            let e = set_config_at_start(None, key, "on").await.unwrap_err();
            assert!(e.contains("acts on a database"), "{key}: {e}");
        }
        for key in ["server.batch_size", "index.residency", "wal.enabled"] {
            let e = set_config_at_start(None, key, "1").await.unwrap_err();
            assert!(e.contains("read once"), "{key}: {e}");
        }
        let e = set_config_at_start(None, "wal.writer_delay_ms", "soon").await.unwrap_err();
        assert!(e.contains("not a number of milliseconds"), "{e}");
        let e = set_config_at_start(None, "auto_compact.ratio", "many").await.unwrap_err();
        assert!(e.contains("not a whole number"), "{e}");
        let e = set_config_at_start(None, "server.no_such", "1").await.unwrap_err();
        assert!(e.contains("unknown config key"), "{e}");
        let e = set_config_at_start(None, "nodot", "1").await.unwrap_err();
        assert!(e.contains("not a config key"), "{e}");

        // A hot key of a process-wide section reaches its setter: these
        // sections were once missing from the list, and every key of theirs
        // was refused as having no live setter.
        for (key, value) in [
            ("data_checksums.verify", "perhaps"),
            ("scrub.repair_from_peers", "perhaps"),
            ("scrub.interval_hours", "often"),
            ("storage.max_open_files", "many"),
            ("scrub.rate_mb", "fast"),
            ("semantic.enabled", "perhaps"),
            ("semantic.threads", "many"),
            ("semantic.exact", "perhaps"),
        ] {
            let e = set_config_at_start(None, key, value).await.unwrap_err();
            assert!(!e.contains("no live setter") && !e.contains("acts on a database"), "{key}: {e}");
        }
        // Every hot key's section is process-wide or one that acts on a
        // database; one that is neither has no way to be set.
        for k in CONFIG_KEYS.iter().filter(|k| k.hot) {
            assert!(
                PROCESS_WIDE_SECTIONS.contains(&k.section) || ["replication", "vacuum"].contains(&k.section),
                "{}.{} is hot and its section is not one SET CONFIG reaches",
                k.section,
                k.key
            );
        }

        assert_eq!(config_key_is_hot("wal.synchronous_commit"), Some(true));
        assert_eq!(config_key_is_hot("server.batch_size"), Some(false));
        assert_eq!(config_key_is_hot("server.no_such"), None);
        assert_eq!(config_key_is_hot("nodot"), None);
        // Every key answers what `SHOW CONFIG KEYS` shows for it.
        for k in CONFIG_KEYS {
            let key = format!("{}.{}", k.section, k.key);
            assert_eq!(config_key_is_hot(&key), Some(k.hot), "{key}");
        }
    }

    #[test]
    fn set_config_keeps_the_value_case_and_strips_quotes() {
        assert_eq!(
            ok("SET CONFIG replication.mode = 'quorum:1'"),
            Introspect::SetConfig {
                key: "replication.mode".into(),
                value: "quorum:1".into()
            }
        );
        assert_eq!(
            ok("SET CONFIG filter.max_f = 20"),
            Introspect::SetConfig {
                key: "filter.max_f".into(),
                value: "20".into()
            }
        );
    }

    /// Three other surfaces own a longer `SHOW` phrase. Reading one of them as
    /// a `SHOW` of something called `FILTER` would take the statement away from
    /// the module that can answer it.
    #[test]
    fn the_other_show_surfaces_are_left_alone() {
        for sql in [
            "SHOW FILTER",
            "SHOW FILTER KEYS",
            "SHOW REPLICATION",
            "SHOW REPLICATION PEERS",
            "SHOW BACKUPS",
            "SHOW DATABASES",
            "SELECT * FROM users",
            "SET FILTER max_f = 20",
        ] {
            assert!(
                parse(sql).is_none(),
                "{:?} should not be an introspection statement",
                sql
            );
        }
    }

    /// A statement that starts like one of these and then goes wrong is
    /// reported as that statement being wrong, not as an unknown query.
    #[test]
    fn a_malformed_statement_says_what_was_wrong() {
        assert!(parse("SHOW TABLE STATS").unwrap().is_err());
        assert!(parse("SHOW COLUMNS").unwrap().is_err());
        assert!(parse("SHOW TABLES extra").unwrap().is_err());
        assert!(parse("SET CONFIG filter.max_f").unwrap().is_err());
        assert!(parse("SHOW CONFIG NONSENSE").unwrap().is_err());
        assert!(parse("SHOW BACKUP STATUS extra").unwrap().is_err());
    }

    /// Every key `SHOW CONFIG` reports has to be one `SET CONFIG` can look up,
    /// or a console would offer a setting that then fails to resolve.
    #[test]
    fn every_config_key_is_addressable() {
        for key in CONFIG_KEYS {
            let qualified = format!("{}.{}", key.section, key.key);
            assert!(
                CONFIG_KEYS
                    .iter()
                    .any(|k| format!("{}.{}", k.section, k.key) == qualified),
                "{} is not addressable",
                qualified
            );
            assert!(
                !key.set_with.is_empty(),
                "{} says nothing about how to change it",
                qualified
            );
        }
    }

    /// The metric names `SHOW DATABASE STATS` reports, in order.
    async fn metrics(database: &Arc<Database>) -> Vec<String> {
        database_stats(database)
            .await
            .expect("database stats")
            .iter()
            .map(|row| {
                String::from_utf8(row.columns[0].data.into_slice().to_vec())
                    .expect("a metric name is text")
            })
            .collect()
    }

    /// Settings live on `SHOW CONFIG`, which is also the only place they can be
    /// changed. Reported here as well they are most of the list, they never
    /// move, and the two surfaces drift the moment one of them is edited.
    ///
    /// Written against `CONFIG_KEYS` rather than against a list of names, so a
    /// knob added to the configuration surface tomorrow is covered without
    /// anybody remembering this test exists. That is the point of it: adding a
    /// setting here would be a reasonable-looking one-line change, and nothing
    /// about the result would look wrong afterwards.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_statistics_report_no_settings_and_no_internal_ids() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let dir = tempfile::tempdir().expect("tempdir");
        let database = Arc::new(Database::new(dir.path().to_str().expect("a UTF-8 path")).await);
        let metrics = metrics(&database).await;

        for key in CONFIG_KEYS {
            // Both spellings a knob could take here: `wal.enabled` was
            // `wal_enabled`, and `server.batch_size` was the bare `batch_size`.
            for spelling in [format!("{}_{}", key.section, key.key), key.key.to_string()] {
                assert!(
                    !metrics.contains(&spelling),
                    "`{}` is a SHOW CONFIG knob and is reported as a statistic",
                    spelling
                );
            }
        }

        for internal in ["database_id", "replication_node_id"] {
            assert!(
                !metrics.contains(&internal.to_string()),
                "`{}` names this process to the engine; no client can act on it",
                internal
            );
        }

        // What a console reads by name. Losing one of these silently empties a
        // tile on the front page.
        for kept in ["name", "tables", "columns", "row_slots", "total_bytes"] {
            assert!(
                metrics.contains(&kept.to_string()),
                "`{}` went missing",
                kept
            );
        }

        // A single-directory database reports what it always did. The pool
        // manager lists the root among its locations too, so without the
        // de-duplication the root is counted twice and every value gains a
        // path prefix.
        assert_eq!(durability_locations(&database).len(), 1);
        assert!(
            !metrics.iter().any(|m| m.starts_with("wal_location:")),
            "a single-directory database grew per-location rows: {:?}",
            metrics
        );
    }

    #[test]
    fn an_index_names_its_columns_and_nothing_else() {
        for (keys, column) in [
            ("a, f", "f"),
            ("lower(b)", "b"),
            ("(c->>'k')", "c"),
            ("to_tsvector('english'::regconfig, COALESCE(d, ''::text))", "d"),
            ("\"Mixed \"\"q\"\"\" DESC", "Mixed \"q\""),
            ("v vector_l2_ops", "v"),
        ] {
            assert!(names_column(keys, column), "{keys}: {column}");
        }
        for (keys, column) in [("lower(b)", "lower"), ("(c->>'k')", "k"), ("COALESCE(d, ''::text)", "text"), ("created_at", "created"), ("\"A\"", "a")] {
            assert!(!names_column(keys, column), "{keys}: {column}");
        }
    }

    /// `is_indexed` said whether the scan filters are built for a column, so
    /// it was true for every column of every table.
    #[tokio::test(flavor = "multi_thread")]
    async fn show_columns_says_which_columns_an_index_has() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let dir = tempfile::tempdir().expect("tempdir");
        let database = Arc::new(Database::new(dir.path().to_str().expect("a UTF-8 path")).await);
        for sql in [
            "CREATE TABLE ixc (id BIGINT PRIMARY KEY, a BIGINT, b TEXT, c BIGINT UNIQUE, d BIGINT)",
            "CREATE INDEX ixc_a ON ixc (a)",
        ] {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).expect("a statement");
            let out = crate::core::rql::executor::execute(purpose, database.clone()).await;
            assert_ne!(out.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&out));
        }
        let statement = Introspect::Columns("ixc".to_string());
        let fields = result_fields(&statement).expect("columns");
        let at = |name: &str| fields.iter().position(|(n, _)| n == name).expect("a column of the answer");
        let rows = columns(&database, "ixc").await.expect("show columns");
        let flag = |row: &Row, name: &str| row.columns[at(name)].data.into_slice()[0] != 0;
        let indexed: Vec<bool> = rows.iter().map(|r| flag(r, "is_indexed")).collect();
        assert_eq!(indexed, [true, true, false, true, false]);
        assert_eq!(fields.len(), rows[0].columns.len());
        assert!(rows.iter().all(|r| flag(r, "filter_indexed")), "the scan filters are on by default");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_statistics_count_open_transactions() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let dir = tempfile::tempdir().expect("tempdir");
        let database = Arc::new(Database::new(dir.path().to_str().expect("a UTF-8 path")).await);
        let transactions = &database.transactions;
        assert_eq!(transactions.open_count(), 0);
        let block = transactions.begin();
        let other = transactions.begin();
        // A savepoint is part of its transaction, not one of its own.
        transactions.begin_savepoint(block);
        assert_eq!(transactions.open_count(), 2);
        let reported = metrics(&database).await;
        for name in ["open_transactions", "oldest_transaction_seconds"] {
            assert!(reported.contains(&name.to_string()), "`{name}` went missing");
        }
        transactions.commit(other);
        transactions.commit(block);
        assert_eq!(transactions.open_count(), 0);
    }

    /// What a customer of a shared server is told: its database's figures,
    /// and nothing of the server's directories or of the other databases.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_customers_statistics_name_no_path_and_count_no_one_else() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().to_str().expect("a UTF-8 path").to_string();
        let database = Arc::new(Database::new(&path).await);
        crate::core::rql::executor::execute(
            crate::core::rql::lexer_s1::recognize_query_purpose("CREATE TABLE stats_mine (id BIGINT)").expect("a statement"),
            database.clone(),
        )
        .await;
        let told = |rows: Vec<Row>| -> Vec<(String, String)> {
            let text = |r: &Row, i: usize| String::from_utf8_lossy(r.columns[i].data.into_slice()).into_owned();
            rows.iter().map(|r| (text(r, 0), text(r, 1))).collect()
        };

        let whole = told(database_stats_for(&database, true).await.expect("stats"));
        assert!(whole.iter().any(|(m, v)| m == "location" && *v == path), "{whole:?}");
        let mut customer = told(database_stats_for(&database, false).await.expect("stats"));
        customer.extend(told(table_stats_for(&database, "stats_mine", false).await.expect("table stats")));
        for (metric, value) in &customer {
            assert!(!value.contains(&path) && !metric.contains(&path), "{metric} = {value}");
            assert!(!metric.starts_with("query_cache") && metric != "statements_recorded", "{metric}");
        }
        for kept in ["name", "tables", "total_bytes", "wal_poisoned", "row_slots"] {
            assert!(customer.iter().any(|(m, _)| m == kept), "`{kept}` went missing");
        }
    }

    /// The count has to be the set `SHOW TABLES` lists, or a console's front
    /// page and its table list disagree about how many tables exist.
    #[tokio::test(flavor = "multi_thread")]
    async fn internal_relations_are_not_counted_as_tables() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let dir = tempfile::tempdir().expect("tempdir");
        let database = Arc::new(Database::new(dir.path().to_str().expect("a UTF-8 path")).await);

        for sql in [
            "CREATE TABLE orders (id INT, amount INT)",
            // The spelling every internal relation uses: a JSON column's
            // shadow table, a CTE's temporary one, a materialised catalogue
            // view.
            "CREATE TABLE __json_orders_doc (id INT, k VARCHAR)",
        ] {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql)
                .unwrap_or_else(|| panic!("unrecognised: {sql}"));
            let response = crate::core::rql::executor::execute(purpose, database.clone()).await;
            assert_ne!(response.first(), Some(&3u8), "{sql} failed");
        }

        let stats = database_stats(&database).await.expect("database stats");
        let value_of = |metric: &str| -> String {
            let index = stats
                .iter()
                .position(|row| row.columns[0].data.into_slice() == metric.as_bytes())
                .unwrap_or_else(|| panic!("no `{}` row", metric));
            String::from_utf8(stats[index].columns[1].data.into_slice().to_vec())
                .expect("a value is text")
        };

        assert_eq!(value_of("tables"), "1", "the shadow table was counted");
        assert!(
            database.table_count() >= 2,
            "the fixture did not actually create the shadow table"
        );
    }

    /// A poisoned log has to show up in `SHOW STATS`, with its reason and the
    /// checkpoint it broke; until it did, the one place it was visible was a
    /// log line from the moment it happened. `/dev/null` fails `fdatasync`.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_poisoned_log_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let location = dir.path().to_str().unwrap().to_string();
        let metric = |name: &str| {
            durability_metrics(std::slice::from_ref(&location))
                .into_iter()
                .find(|(m, _, _)| *m == name)
                .map(|(_, v, _)| v)
                .unwrap_or_else(|| panic!("{} is not reported", name))
        };

        let wal = std::sync::Arc::new(
            crate::core::wal::Wal::open(dir.path().join(crate::core::wal::DEFAULT_WAL_NAME))
                .unwrap(),
        );
        crate::core::wal::install_for(&location, wal.clone());
        assert_eq!(metric("wal_poisoned"), "false");
        assert_eq!(metric("data_flush_failure"), "");

        // A checkpoint syncs the files records name, so one names it.
        wal.register_file(7, "/dev/null").expect("register the file");
        wal.log(wal.begin(), 7, 0, b"x").unwrap();
        assert!(wal.checkpoint().is_err());

        let poisoned = metric("wal_poisoned");
        let reason = metric("wal_poison_reason");
        let failures = metric("wal_checkpoint_failures");
        let last_error = metric("wal_last_checkpoint_error");
        let detail = durability_metrics(std::slice::from_ref(&location))
            .into_iter()
            .find(|(m, _, _)| m == "wal_poisoned")
            .map(|(_, _, d)| d)
            .expect("wal_poisoned is reported");
        crate::core::wal::remove_for(&location);

        assert_eq!(poisoned, "true");
        assert!(reason.contains("/dev/null"), "the reason names the file: {:?}", reason);
        assert_eq!(failures, "1");
        assert!(!last_error.is_empty());
        // One directory, one log: here a poisoned log does stop every commit.
        assert_eq!(detail, "a flush, apply or log write failed; every commit is refused until restart");
    }

    /// Forgets the logs and flush failures a test registered for these
    /// directories, on panic too: both registries are process-global, and a
    /// poisoned entry left behind describes a deleted directory to every test
    /// that runs after.
    struct Registered(Vec<String>);

    impl Drop for Registered {
        fn drop(&mut self) {
            for location in &self.0 {
                crate::core::wal::remove_for(location);
                crate::core::storage_providers::file_sync::forget_directory_failure(location);
            }
        }
    }

    /// Every location's trouble reaches the totals. Each count is summed, not
    /// overwritten or maxed, and each text value collects every location,
    /// labelled with it — a total taken from one location reads healthy while
    /// another disk refuses commits, which is the bug these metrics fix.
    ///
    /// root: poisoned, one decline and a recorded flush failure (poison wins);
    /// `poisoned`: poisoned; `flushed`: two declines and a flush failure;
    /// `bare`: no log at all.
    #[cfg(target_os = "linux")]
    #[test]
    fn every_location_is_summed_and_labelled() {
        let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
        let paths: Vec<String> =
            dirs.iter().map(|d| d.path().to_str().unwrap().to_string()).collect();
        let _registered = Registered(paths.clone());
        let (root, poisoned, flushed, bare) = (&paths[0], &paths[1], &paths[2], &paths[3]);

        let install = |path: &String| {
            let wal = std::sync::Arc::new(
                crate::core::wal::Wal::open(
                    std::path::Path::new(path).join(crate::core::wal::DEFAULT_WAL_NAME),
                )
                .unwrap(),
            );
            crate::core::wal::install_for(path, wal.clone());
            wal
        };
        // `/dev/null` fails `fdatasync`, and a checkpoint syncs what records name.
        let poison = |wal: &crate::core::wal::Wal| {
            wal.register_file(0xDEAD_BEEF, "/dev/null").expect("register the file");
            wal.log(wal.begin(), 0xDEAD_BEEF, 0, b"x").unwrap();
            assert!(wal.checkpoint().is_err());
        };
        // A pending overwrite holds the log, so a checkpoint declines.
        let decline = |wal: &crate::core::wal::Wal, path: &String| {
            let data = std::path::Path::new(path).join("t.db");
            std::fs::write(&data, b"").unwrap();
            let id = crate::core::wal::file_id_for_name("t.db");
            wal.register_file(id, &data).unwrap();
            let txn = wal.begin();
            wal.log_in_place(txn, id, 0, b"held").unwrap();
            assert!(!wal.checkpoint().unwrap(), "the checkpoint was not declined");
            wal.abort_txn(txn);
        };

        let root_wal = install(root);
        decline(&root_wal, root);
        poison(&root_wal);
        poison(&install(poisoned));
        let flushed_wal = install(flushed);
        decline(&flushed_wal, flushed);
        decline(&flushed_wal, flushed);
        use crate::core::storage_providers::file_sync::record_directory_failure;
        record_directory_failure(root, "root flush".to_string());
        record_directory_failure(flushed, "flushed flush".to_string());

        let metrics = durability_metrics(&paths);
        let value_of = |name: &str| {
            metrics
                .iter()
                .find(|(m, _, _)| m == name)
                .map(|(_, v, _)| v.clone())
                .unwrap_or_else(|| panic!("{} is not reported", name))
        };

        assert_eq!(value_of("wal_poisoned"), "true");
        assert_eq!(value_of("wal_checkpoints_declined"), "3");
        assert_eq!(value_of("wal_checkpoint_failures"), "2");

        let reason = value_of("wal_poison_reason");
        let parts: Vec<&str> = reason.split("; ").collect();
        assert_eq!(parts.len(), 2, "one reason per poisoned location: {:?}", reason);
        assert!(parts[0].starts_with(&format!("{}: ", root)), "{:?}", reason);
        assert!(parts[1].starts_with(&format!("{}: ", poisoned)), "{:?}", reason);

        let errors = value_of("wal_last_checkpoint_error");
        assert!(errors.starts_with(&format!("{}: ", root)), "{:?}", errors);
        assert!(errors.contains(&format!("; {}: ", poisoned)), "{:?}", errors);

        assert_eq!(
            value_of("data_flush_failure"),
            format!("{}: root flush; {}: flushed flush", root, flushed)
        );

        assert_eq!(value_of(&format!("wal_location:{}", root)), "poisoned");
        assert_eq!(value_of(&format!("wal_location:{}", poisoned)), "poisoned");
        assert_eq!(value_of(&format!("wal_location:{}", flushed)), "data flush failed");
        assert_eq!(value_of(&format!("wal_location:{}", bare)), "no log");

        // Poison is scoped to a location's log; the summary must not claim the
        // whole database stopped.
        let detail = metrics
            .iter()
            .find(|(m, _, _)| m == "wal_poisoned")
            .map(|(_, _, d)| d.clone())
            .unwrap();
        assert!(!detail.contains("every commit"), "{:?}", detail);
    }

    /// A database with no pool reports its root once. The pool manager seeds
    /// its locations with the root, so without the de-duplication one root
    /// failure is counted twice and every value gains a path prefix — a wrong
    /// number on every database, with nothing looking wrong.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_single_directory_database_reports_its_root_once() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_str().unwrap().to_string();
        let database = Arc::new(Database::new(&root_path).await);
        let _registered = Registered(vec![root_path.clone()]);

        let value_of = |stats: &[Row], metric: &str| -> String {
            let index = stats
                .iter()
                .position(|row| row.columns[0].data.into_slice() == metric.as_bytes())
                .unwrap_or_else(|| panic!("no `{}` row", metric));
            String::from_utf8(stats[index].columns[1].data.into_slice().to_vec())
                .expect("a value is text")
        };

        let wal = crate::core::wal::wal_for(&root_path).expect("the root has a log");
        wal.register_file(0xDEAD_BEEF, "/dev/null").expect("register the file");
        wal.log(wal.begin(), 0xDEAD_BEEF, 0, b"x").unwrap();
        assert!(wal.checkpoint().is_err());

        let stats = database_stats(&database).await.expect("database stats");
        let names: Vec<String> = stats
            .iter()
            .map(|row| String::from_utf8(row.columns[0].data.into_slice().to_vec()).unwrap())
            .collect();
        assert!(
            !names.iter().any(|m| m.starts_with("wal_location:")),
            "a single-directory database grew per-location rows: {:?}",
            names
        );
        assert_eq!(value_of(&stats, "wal_poisoned"), "true");
        assert_eq!(value_of(&stats, "wal_checkpoint_failures"), "1", "the root was counted twice");
        let reason = value_of(&stats, "wal_poison_reason");
        assert!(
            reason.contains("/dev/null") && !reason.contains(&format!("{}: ", root_path)),
            "a single-directory reason is unlabelled: {:?}",
            reason
        );
    }

    /// A storage location has a log of its own, and a commit that touched a
    /// table there is refused when that log is poisoned. `SHOW STATS` read only
    /// the root's, so it reported `wal_poisoned = false` for a database whose
    /// second disk refused every write.
    #[cfg(all(target_os = "linux", feature = "storage_pools"))]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_poisoned_log_on_a_second_location_is_reported() {
        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        let root = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::new(root.path().to_str().unwrap()).await);

        let run = |sql: String| {
            let database = database.clone();
            async move {
                let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(&sql)
                    .unwrap_or_else(|| panic!("unrecognised: {sql}"));
                let response = crate::core::rql::executor::execute(purpose, database).await;
                assert_ne!(response.first(), Some(&3u8), "{sql} failed");
            }
        };
        let second_path = second.path().to_str().unwrap().to_string();
        run(format!("STORAGE ADD LOCATION '{}'", second_path)).await;
        run("CREATE TABLE remote (id INT, label VARCHAR)".to_string()).await;
        run(format!("STORAGE MOVE TABLE remote TO '{}'", second_path)).await;
        for id in 0..8 {
            run(format!("INSERT INTO remote (id, label) VALUES ({id}, 'row {id}')")).await;
        }
        database.sync_durable().expect("sync");

        let located = database
            .storage
            .location_of("remote")
            .expect("the table was placed on the second location");
        assert!(
            std::path::Path::new(&located).join("remote.db").exists(),
            "the writes did not land in {located}"
        );
        let _registered = Registered(vec![root.path().to_str().unwrap().to_string(), located.clone()]);
        let wal = crate::core::wal::wal_for(&located).expect("the second location has a log");
        assert!(
            crate::core::wal::wal_for(root.path().to_str().unwrap()).is_some(),
            "the root has a log of its own"
        );
        // The root once, however the pool manager spells it.
        assert_eq!(durability_locations(&database).len(), 2);

        let stats = || async {
            let stats = database_stats(&database).await.expect("database stats");
            move |metric: &str| -> String {
                let index = stats
                    .iter()
                    .position(|row| row.columns[0].data.into_slice() == metric.as_bytes())
                    .unwrap_or_else(|| panic!("no `{}` row", metric));
                String::from_utf8(stats[index].columns[1].data.into_slice().to_vec())
                    .expect("a value is text")
            }
        };
        let location_row = format!("wal_location:{}", located);
        let healthy = stats().await;
        assert_eq!(healthy("wal_poisoned"), "false");
        assert_eq!(healthy(&location_row), "ok");

        // Poisons only the second location's log; the root's stays healthy.
        // A checkpoint syncs the files records name, and `/dev/null` fails
        // `fdatasync`.
        wal.register_file(0xDEAD_BEEF, "/dev/null").expect("register the file");
        wal.log(wal.begin(), 0xDEAD_BEEF, 0, b"x").unwrap();
        assert!(wal.checkpoint().is_err());

        let value_of = stats().await;
        let poisoned = value_of("wal_poisoned");
        let reason = value_of("wal_poison_reason");
        let failures = value_of("wal_checkpoint_failures");
        let second_state = value_of(&location_row);
        let root_state = value_of(&format!(
            "wal_location:{}",
            crate::core::storage::normalize(root.path().to_str().unwrap())
        ));

        assert_eq!(poisoned, "true", "a poisoned pool log was reported healthy");
        assert!(
            reason.starts_with(&format!("{}: ", located)) && reason.contains("/dev/null"),
            "the reason names the location and the file: {:?}",
            reason
        );
        assert_eq!(failures, "1");
        assert_eq!(second_state, "poisoned");
        assert_eq!(root_state, "ok");
    }

    /// Result metadata is sent before the rows, so a mismatch is a protocol
    /// error rather than a wrong-looking column.
    #[test]
    fn every_statement_describes_its_own_columns() {
        for statement in [
            Introspect::DatabaseStats,
            Introspect::DatabaseQuota,
            Introspect::ShardClock,
            Introspect::Tables,
            Introspect::TableStats("t".into()),
            Introspect::Columns("t".into()),
            Introspect::SchemaMap,
            Introspect::Checks,
            Introspect::BackupStatus,
            Introspect::Config,
            Introspect::ConfigKeys,
            Introspect::SetConfig {
                key: "k".into(),
                value: "v".into(),
            },
            Introspect::RecentQueries(None),
            Introspect::QueryStats,
            Introspect::ResetQueryStats,
        ] {
            let fields = result_fields(&statement).expect("described");
            assert!(!fields.is_empty(), "{:?} describes no columns", statement);
        }
    }
}

#[cfg(test)]
mod shard_hold_tests {
    use super::*;

    fn admin(sql: &str) -> Result<ShardAdmin, String> {
        match parse(sql).expect("an introspection statement") {
            Ok(Introspect::ShardAdmin(a)) => Ok(a),
            Ok(other) => panic!("{sql}: {other:?}"),
            Err(e) => Err(e),
        }
    }

    #[test]
    fn splits_and_members_are_read() {
        assert_eq!(
            admin("SHARD SPLIT RANGE 0x10 0x20 TO 7 AS '65a-1f'"),
            Ok(ShardAdmin::Split { lo: 16, hi: 32, to: 7, id: "65a-1f".into() })
        );
        assert!(admin("SHARD SPLIT RANGE 0x20 0x10 TO 7 AS 'x'").is_err());
        assert!(admin("SHARD SPLIT RANGE 0x10 0x20 TO 7 AS 'x y'").is_err());
        assert!(admin("SHARD SPLIT RANGE 0x10 0x20 TO 7").is_err());
        assert_eq!(admin("SHARD FENCE REFERENCE TABLES"), Ok(ShardAdmin::FenceReference { on: true }));
        assert_eq!(admin("shard unfence reference tables"), Ok(ShardAdmin::FenceReference { on: false }));
        assert_eq!(
            admin("SHARD MEMBER ADD 4 AT 'db4.Example:7000'"),
            Ok(ShardAdmin::MemberAdd { id: 4, address: "db4.Example:7000".into() })
        );
        assert_eq!(admin("SHARD MEMBER PROMOTE 4"), Ok(ShardAdmin::MemberPromote { id: 4 }));
        assert_eq!(admin("SHARD MEMBER REMOVE 4"), Ok(ShardAdmin::MemberRemove { id: 4 }));
        for bad in ["SHARD MEMBER", "SHARD MEMBER ADD 4", "SHARD MEMBER ADD 0 AT 'a:1'", "SHARD MEMBER ADD 4 AT 'a'"] {
            assert!(admin(bad).is_err(), "{bad}");
        }
    }

    /// What the leader puts in the log is what it ran, and nothing that is
    /// one node's own goes there.
    #[cfg(feature = "sharding_raft")]
    #[test]
    fn a_shared_statement_reads_back_as_itself() {
        for a in [
            ShardAdmin::Take { lo: 1, hi: 9 },
            ShardAdmin::Give { lo: 1, hi: 9 },
            ShardAdmin::Fence { lo: 1, hi: 9 },
            ShardAdmin::Unfence { lo: 1, hi: 9 },
            ShardAdmin::FenceReference { on: true },
            ShardAdmin::FenceReference { on: false },
            ShardAdmin::Split { lo: 1, hi: 9, to: 3, id: "a-1".into() },
            ShardAdmin::MemberAddress { id: 4, address: "h:1".into() },
            ShardAdmin::Reference { table: "Odd\"name".into(), on: true },
            ShardAdmin::MapInstall { text: "it's\na map".into(), signature: Some("ab".into()) },
        ] {
            let sql = shared_text(&a).unwrap();
            assert!(is_shard_statement(&sql));
            assert_eq!(admin_of(&sql), Ok(a), "{sql}");
        }
        assert_eq!(shared_text(&ShardAdmin::HoldCommits { ms: 5 }), None);
    }

    #[test]
    fn hold_and_release_commits_are_read() {
        assert_eq!(admin("SHARD HOLD COMMITS 3000"), Ok(ShardAdmin::HoldCommits { ms: 3000 }));
        assert_eq!(admin("shard hold commits 5000;"), Ok(ShardAdmin::HoldCommits { ms: 5000 }));
        assert_eq!(admin("SHARD RELEASE COMMITS"), Ok(ShardAdmin::ReleaseCommits));
        // Capped: a tool that dies must not hold decisions for long.
        assert!(admin("SHARD HOLD COMMITS 5001").is_err());
        assert!(admin("SHARD HOLD COMMITS 0").is_err());
        assert!(admin("SHARD HOLD COMMITS").is_err());
        assert!(admin("SHARD HOLD COMMITS soon").is_err());
    }

    #[test]
    fn host_role_is_read() {
        assert_eq!(
            admin("SHARD HOST ROLE 'acme' 'acme_app'"),
            Ok(ShardAdmin::HostRole { database: "acme".into(), role: "acme_app".into(), on: true })
        );
        assert_eq!(
            admin("shard unhost role 'it''s' 'r';"),
            Ok(ShardAdmin::HostRole { database: "it's".into(), role: "r".into(), on: false })
        );
        assert!(admin("SHARD HOST ROLE 'acme'").is_err());
        assert!(admin("SHARD HOST ROLE 'acme' 'a' 'b'").is_err());
        assert!(admin("SHARD HOST ROLE '' 'a'").is_err());
        assert!(admin("SHARD HOST ROLE 'acme' 'a' extra").is_err());
    }
}

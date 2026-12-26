//! Row-image capture for a shard's Raft group (sharding-plan.md B3).
//!
//! On the leader, every row a writing transaction stamps is recorded as an
//! op at the storage layer (insert: the new image; delete: the old image;
//! update: both), beside `shard_hooks::check_stamp`. At commit
//! ([`take_family`]) the family's ops (its own and every surviving
//! savepoint's, in the order they were stamped) become one command, which
//! the group proposes; the local commit waits for it to apply.
//!
//! Images are the stored values, companions (`__null_`, `__ci_`, `__cia_`)
//! included, so a follower writes what the leader wrote and recomputes
//! nothing. Temp relations are never captured: they are not replicated.
//!
//! Off unless the shard runs a Raft group ([`activate`]); then one relaxed
//! load per stamp when nothing is captured.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dashmap::DashMap;

use crate::core::mvcc::TxId;

/// A row as stored: `(write_order, type byte, bytes)` per column.
pub type Image = Vec<(u32, u8, Vec<u8>)>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Insert { table: String, row: Image },
    Delete { table: String, old: Image },
    Update { table: String, old: Image, new: Image },
    /// A schema change, as its statement: replicas run it in log order, so
    /// their schemas and write orders stay the leader's.
    Ddl { sql: String },
}

/// One committed transaction's effects, as proposed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    /// The node and transaction it came from: the leader commits that
    /// transaction when the entry applies; any other replica, or a leader
    /// restarted since, writes the images.
    pub origin_node: u64,
    pub origin_tx: u64,
    pub database: String,
    pub ops: Vec<Op>,
    /// Certified replication's snapshot and write set
    /// (docs/certified-replication.md); `None` in the leader-only group.
    pub cert: Option<super::certify::Cert>,
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static SEQ: AtomicU64 = AtomicU64::new(0);
/// `(database id, writing transaction)` → its ops with their order.
static BUFFER: std::sync::LazyLock<DashMap<(u64, TxId), Vec<(u64, Op)>>> = std::sync::LazyLock::new(DashMap::new);

/// Turns capture on: this shard replicates through Raft.
pub fn activate() {
    ACTIVE.store(true, Ordering::Release);
}

#[inline]
pub fn active() -> bool {
    ACTIVE.load(Ordering::Relaxed)
}

/// The database id a table's cache scope names (`"<db_id>\0…"`).
pub fn database_of_scope(scope: &str) -> Option<u64> {
    scope.split('\0').next()?.parse().ok()
}

tokio::task_local! {
    /// Set over a `TRUNCATE`'s emptying of a column-only table
    /// ([`truncating`]).
    static TRUNCATING: ();
}

/// Runs `work`, a `TRUNCATE`'s emptying of a column-only table: its rows
/// are not recorded one by one (a follower could not find them: the table
/// has no key), the statement travels instead, and every member empties the
/// table under the ACCESS EXCLUSIVE it takes.
pub async fn truncating<F: std::future::Future>(work: F) -> F::Output {
    TRUNCATING.scope((), work).await
}

fn is_truncating() -> bool {
    TRUNCATING.try_with(|_| ()).is_ok()
}

tokio::task_local! {
    /// Set over a committed block's `DROP TABLE` ([`deferred_drop`]).
    static DEFERRED_DROP: ();
}

/// Runs `work`, a `DROP TABLE` a block deferred to its commit: the entry of
/// the block has it already ([`record_deferred_drop`]).
pub async fn deferred_drop<F: std::future::Future>(work: F) -> F::Output {
    DEFERRED_DROP.scope((), work).await
}

/// Records `sql`, a `DROP TABLE` of one table that a block defers to its
/// commit, where it stands among what the block does: run after the commit,
/// it came too late for the entry, and the other members kept the table.
/// `IF EXISTS`: a member that crashed inside the entry has dropped it already.
pub fn record_deferred_drop(database: u64, tx: TxId, sql: &str) {
    record(database, tx, Op::Ddl { sql: sql.replacen("DROP TABLE ", "DROP TABLE IF EXISTS ", 1) });
}

/// `ops` without the rows of a table that is dropped further on: they are of
/// no use to a member, and one that crashed inside the entry has the table no
/// more. Only where nothing but a `DROP TABLE` is between the two, as any other
/// statement may read the rows, or keep them under another name.
pub fn without_dropped_rows(ops: Vec<Op>) -> Vec<Op> {
    let mut gone: Vec<String> = Vec::new();
    let mut kept: Vec<Op> = Vec::with_capacity(ops.len());
    for op in ops.into_iter().rev() {
        match &op {
            Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } => {
                if gone.contains(table) {
                    continue;
                }
            }
            Op::Ddl { sql } => match crate::core::rql::lexer_alter::parse_drop_table(sql) {
                Ok((table, _)) => gone.push(table),
                Err(_) => gone.clear(),
            },
        }
        kept.push(op);
    }
    kept.reverse();
    kept
}

/// Records `op`, stamped by transaction `tx` of database `database`.
pub fn record(database: u64, tx: TxId, op: Op) {
    if is_temp(&op)
        || DEFERRED_DROP.try_with(|_| ()).is_ok()
        || (is_truncating() && !matches!(op, Op::Ddl { .. }))
        || super::raft_apply::is_applying(database, tx)
        || super::certified::is_uncaptured()
        || crate::replication::Replication::is_local_only()
    {
        return;
    }
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    super::certified::note_first(database, tx);
    BUFFER.entry((database, tx)).or_default().push((seq, op));
}

/// The transactions of `database` with captured ops not yet committed: each
/// with the tables it wrote and a copy of its ops (certified replication's
/// dooming, which runs per applied foreign entry).
pub fn open_transactions(database: u64) -> Vec<(TxId, Vec<String>, Vec<Op>)> {
    BUFFER
        .iter()
        .filter(|e| e.key().0 == database)
        .map(|e| {
            let ops: Vec<Op> = e.value().iter().map(|(_, op)| op.clone()).collect();
            let mut tables: Vec<String> = ops
                .iter()
                .filter_map(|op| match op {
                    Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } => Some(table.clone()),
                    Op::Ddl { .. } => None,
                })
                .collect();
            tables.sort();
            tables.dedup();
            (e.key().1, tables, ops)
        })
        .collect()
}

fn is_temp(op: &Op) -> bool {
    let t = match op {
        Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } => table,
        // Each replica's own bookkeeping table, made where it is first
        // needed: replicated, it would arrive where it already exists.
        Op::Ddl { sql } => return sql.contains("__rdb_shard_applied") || names_temporary(sql),
    };
    // A statement's materialised relation (`__cte_<name>_…`) and a
    // session's temporary table (`__cte_tmp_…`): this node's alone.
    t.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
        || is_stage(t)
        || t.starts_with("__rdb_tmp_")
        || t.starts_with("__cat_")
        // The applied index is each replica's own.
        || t == "__rdb_shard_applied"
}

/// Whether a replica can find the rows an UPDATE or a DELETE of `schema`'s
/// table changes: by a key, or by every column when each compares exactly
/// as stored. Asked before the leader changes a row, so that a statement no
/// follower could apply fails there, alone; captured and sent, it halted
/// every member of the group.
pub fn addressable(schema: &crate::core::row::schema::TableSchema) -> Result<(), String> {
    use crate::core::row::identifying_key::{identifying_key, whole_row_key};
    let name = &schema.name;
    // The engine's own tables and a statement's: not sent, or sent as
    // they always were.
    if name.starts_with("__") || is_stage(name) {
        return Ok(());
    }
    if schema.special.is_column_only() {
        if is_truncating() {
            return Ok(());
        }
        return Err(format!(
            "0A000: DELETE is not supported on column-only table \"{name}\" in a Raft group yet (a drain deletes too): \
             TRUNCATE empties it, and a partition that is dropped takes its rows"
        ));
    }
    if identifying_key(schema).is_some() || whole_row_key(schema).is_some() {
        return Ok(());
    }
    Err(format!(
        "0A000: UPDATE and DELETE on \"{name}\" are not supported in a Raft group: it has no PRIMARY KEY or UNIQUE \
         constraint, and a column whose values a replica cannot match exactly (a float, JSON, an array, bytes); \
         add a key to the table"
    ))
}

/// The table an `EXPORT CRDB` or `IMPORT CRDB` makes for itself and drops
/// before it ends: this node's from start to end.
fn is_stage(table: &str) -> bool {
    #[cfg(feature = "columnar")]
    return table.starts_with(crate::core::columnar::store::STAGE_PREFIX);
    #[cfg(not(feature = "columnar"))]
    {
        let _ = table;
        false
    }
}

/// Whether a schema change is of a relation a statement materialises for
/// itself or of a session's temporary table: the name it changes, which is
/// what stands before its first `(` or `AS`, has the reserved prefix. Such
/// a table is on the node that made it and nowhere else; sent on, every
/// follower refused the reserved name and its group halted. A `DROP INDEX`
/// names it before the index (`Database::index_drop`).
fn names_temporary(sql: &str) -> bool {
    let prefix = crate::core::rql::cte::TEMP_TABLE_PREFIX;
    let head = sql.split('(').next().unwrap_or(sql);
    let mut words = head.split_whitespace();
    let mut is = |word: &str| words.next().is_some_and(|w| w.eq_ignore_ascii_case(word));
    let parts = if is("DROP") && is("INDEX") { 2 } else { 1 };
    let mut named = false;
    for word in head.split_whitespace() {
        if word.eq_ignore_ascii_case("AS") {
            break;
        }
        for name in word.rsplit('.').take(parts) {
            let name = name.trim_matches(|c| c == '"' || c == ';' || c == ',');
            named |= name.starts_with(prefix) || is_stage(name);
        }
    }
    named
}

/// The ops of a committing family, in stamp order: every member's, those of
/// rolled-back members dropped. `members` pairs each id with whether its
/// writes survive. Every member's buffer is emptied either way.
pub fn take_family(database: u64, members: &[(TxId, bool)]) -> Vec<Op> {
    let mut all: Vec<(u64, Op)> = Vec::new();
    for &(tx, survived) in members {
        if let Some((_, ops)) = BUFFER.remove(&(database, tx))
            && survived
        {
            all.extend(ops);
        }
    }
    all.sort_by_key(|(seq, _)| *seq);
    all.into_iter().map(|(_, op)| op).collect()
}

/// [`take_family`] without taking: the ops stay for the commit.
#[cfg(feature = "sharding_2pc")]
pub fn copy_family(database: u64, members: &[(TxId, bool)]) -> Vec<Op> {
    let mut all: Vec<(u64, Op)> = Vec::new();
    for &(tx, _) in members.iter().filter(|(_, survived)| *survived) {
        if let Some(ops) = BUFFER.get(&(database, tx)) {
            all.extend(ops.iter().cloned());
        }
    }
    all.sort_by_key(|(seq, _)| *seq);
    all.into_iter().map(|(_, op)| op).collect()
}

/// Gives prepared transaction `tx` the ops [`copy_family`] read from its
/// family, in their order, instead of what it has.
#[cfg(feature = "sharding_2pc")]
pub fn put_back(database: u64, tx: TxId, ops: Vec<Op>) {
    if ops.is_empty() {
        return;
    }
    let ops = ops.into_iter().map(|op| (SEQ.fetch_add(1, Ordering::Relaxed), op)).collect();
    BUFFER.insert((database, tx), ops);
}

/// Whether anything is captured for one of `members`.
pub fn holds_any(database: u64, members: &[(TxId, bool)]) -> bool {
    members.iter().any(|(tx, _)| BUFFER.contains_key(&(database, *tx)))
}

/// Drops what `tx` captured, keeping its snapshot note: a local-only write
/// inside a transaction that may write replicated rows later.
pub fn drop_ops(database: u64, tx: TxId) {
    BUFFER.remove(&(database, tx));
}

/// Drops an aborted transaction's ops.
pub fn discard(database: u64, tx: TxId) {
    BUFFER.remove(&(database, tx));
    super::certified::forget(database, tx);
}

// ------------------------------------------------------------------ codec

fn put_u32(b: &mut Vec<u8>, v: u32) {
    b.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(b: &mut Vec<u8>, v: &[u8]) {
    put_u32(b, v.len() as u32);
    b.extend_from_slice(v);
}

fn put_image(b: &mut Vec<u8>, img: &Image) {
    put_u32(b, img.len() as u32);
    for (wo, ty, bytes) in img {
        put_u32(b, *wo);
        b.push(*ty);
        put_bytes(b, bytes);
    }
}

/// The command's bytes: `version ‖ origin_node ‖ origin_tx ‖ database ‖
/// n ‖ n × (tag ‖ table ‖ images)`, then for version 2 the certification.
/// Version 1 (no certification) is what the leader-only group writes.
pub fn encode(c: &Command) -> Vec<u8> {
    let mut b = vec![if c.cert.is_some() { 2u8 } else { 1u8 }];
    put_u64(&mut b, c.origin_node);
    put_u64(&mut b, c.origin_tx);
    put_bytes(&mut b, c.database.as_bytes());
    put_u32(&mut b, c.ops.len() as u32);
    for op in &c.ops {
        match op {
            Op::Insert { table, row } => {
                b.push(1);
                put_bytes(&mut b, table.as_bytes());
                put_image(&mut b, row);
            }
            Op::Delete { table, old } => {
                b.push(2);
                put_bytes(&mut b, table.as_bytes());
                put_image(&mut b, old);
            }
            Op::Update { table, old, new } => {
                b.push(3);
                put_bytes(&mut b, table.as_bytes());
                put_image(&mut b, old);
                put_image(&mut b, new);
            }
            Op::Ddl { sql } => {
                b.push(4);
                put_bytes(&mut b, sql.as_bytes());
            }
        }
    }
    if let Some(cert) = &c.cert {
        cert.encode(&mut b);
    }
    b
}

struct R<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> R<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).filter(|&e| e <= self.b.len()).ok_or("a truncated raft command")?;
        let s = &self.b[self.at..end];
        self.at = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }
    fn text(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?).map_err(|_| "a raft command's name is not UTF-8".to_string())
    }
    fn image(&mut self) -> Result<Image, String> {
        let n = self.u32()? as usize;
        let mut img = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            img.push((self.u32()?, self.u8()?, self.bytes()?));
        }
        Ok(img)
    }
}

pub fn decode(bytes: &[u8]) -> Result<Command, String> {
    let mut r = R { b: bytes, at: 0 };
    let version = r.u8()?;
    if version != 1 && version != 2 {
        return Err("a raft command of a version this build does not know".to_string());
    }
    let origin_node = r.u64()?;
    let origin_tx = r.u64()?;
    let database = r.text()?;
    let n = r.u32()? as usize;
    let mut ops = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        ops.push(match r.u8()? {
            1 => Op::Insert { table: r.text()?, row: r.image()? },
            2 => Op::Delete { table: r.text()?, old: r.image()? },
            3 => Op::Update { table: r.text()?, old: r.image()?, new: r.image()? },
            4 => Op::Ddl { sql: r.text()? },
            t => return Err(format!("a raft command op of tag {t}")),
        });
    }
    let cert = if version == 2 {
        let mut at = r.at;
        let c = super::certify::Cert::decode(bytes, &mut at)?;
        r.at = at;
        Some(c)
    } else {
        None
    };
    if r.at != bytes.len() {
        return Err("a raft command has trailing bytes".to_string());
    }
    Ok(Command { origin_node, origin_tx, database, ops, cert })
}

/// Whether `sql` changes the schema (it travels as an [`Op::Ddl`]).
pub fn is_ddl(sql: &str) -> bool {
    let first = sql.trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("");
    ["CREATE", "ALTER", "DROP", "TRUNCATE", "COMMENT", "RENAME"].iter().any(|k| first.eq_ignore_ascii_case(k))
}

/// A stored row as an image.
pub fn image_of_row(row: &crate::core::row::row::Row) -> Image {
    row.columns
        .iter()
        .map(|c| (c.schema_id as u32, c.column_type.to_byte(), c.data.into_slice().to_vec()))
        .collect()
}

/// A write as an image.
pub fn image_of_write(w: &crate::core::row::row::RowWrite) -> Image {
    w.columns_writing_data
        .iter()
        .map(|c| (c.write_order, c.column_type.to_byte(), c.data.into_slice().to_vec()))
        .collect()
}

#[cfg(test)]
mod temporary_tests {
    #[test]
    fn a_statements_own_relation_is_no_schema_change_to_send() {
        for sql in [
            "CREATE TABLE __cte_g_100_7f82dc34b249782b (g BIGINT)",
            "DROP TABLE IF EXISTS \"__cte_g_100_7f82dc34b249782b\"",
            "CREATE TABLE __cte_tmp_00000000000000a1_t (id INT PRIMARY KEY)",
            "CREATE INDEX i ON __cte_tmp_00000000000000a1_t (id)",
            "ALTER TABLE public.__cte_tmp_00000000000000a1_t ADD COLUMN c INT",
            "TRUNCATE __cte_tmp_00000000000000a1_t;",
            "DROP INDEX \"__cte_tmp_00000000000000a1_t\".\"i\"",
            "DROP INDEX IF EXISTS \"__cte_tmp_00000000000000a1_my t\".\"i\" CASCADE",
        ] {
            assert!(super::names_temporary(sql), "{sql}");
            assert!(super::is_temp(&super::Op::Ddl { sql: sql.to_string() }), "{sql}");
        }
        for sql in [
            "CREATE TABLE t (id INT, note TEXT DEFAULT '__cte_x')",
            "CREATE TABLE t AS SELECT * FROM __cte_w_1_ab",
            "ALTER TABLE t ADD COLUMN c INT",
            "CREATE INDEX i ON t (id)",
            "DROP TABLE t",
            "DROP INDEX public.i",
            "CREATE TABLE \"__cte_x\".t (id INT)",
        ] {
            assert!(!super::names_temporary(sql), "{sql}");
        }
    }
}

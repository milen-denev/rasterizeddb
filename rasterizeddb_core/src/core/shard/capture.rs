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
    /// Rows of a column-only table that went, by what they held
    /// (`columnar::digest`): as many as the digest is there times. An
    /// UPDATE's are these and an [`Op::Insert`] of each row it wrote. Where in
    /// the entry they go matters to nobody, short of a schema change: under a
    /// key whoever applies it orders them (`column_rows`).
    DeleteRows { table: String, rows: Vec<RowDigest>, bounds: Vec<RowBound> },
}

/// `columnar::digest::Digest`, in every build.
pub type RowDigest = [u8; 16];

/// `columnar::digest::Bound`, in every build: a whole-number column, and the
/// least and the most the named rows have there.
pub type RowBound = (String, i128, i128);

/// The most rows one transaction may name so: sixteen bytes each, in an
/// entry that is written, sent and kept whole.
pub const ROWS_NAMED_MOST: usize = 16 << 20;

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
    /// The leader's commit clock at the proposal (`shard::clock`), which
    /// every member moves its own past; 0 where commits are not stamped,
    /// and always 0 with `cert`.
    pub clock: u64,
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
    let sql = match sql.starts_with("DROP TABLE IF EXISTS ") {
        true => sql.to_string(),
        false => sql.replacen("DROP TABLE ", "DROP TABLE IF EXISTS ", 1),
    };
    record(database, tx, Op::Ddl { sql });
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
            Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } | Op::DeleteRows { table, .. } => {
                if gone.contains(table) {
                    continue;
                }
            }
            Op::Ddl { sql } => match super::entry_text::dropped_table(sql) {
                Some(table) => gone.push(table),
                None => gone.clear(),
            },
        }
        kept.push(op);
    }
    kept.reverse();
    kept
}

/// Whether rows of `table` that `tx` of `database` writes now are recorded:
/// asked before what is costly to make of them is made.
pub fn records_rows(database: u64, tx: TxId, table: &str) -> bool {
    active() && !is_temp_table(table) && !stays_here(database, tx) && !is_truncating()
}

/// Whether the other members are sent what `tx` of `database` does to the
/// schema of `table`, a table's own name.
pub fn sends(database: u64, tx: TxId, table: &str) -> bool {
    active() && !is_temp_table(table) && !stays_here(database, tx)
}

/// Whether what `tx` writes in this task is this node's alone.
fn stays_here(database: u64, tx: TxId) -> bool {
    super::raft_apply::is_applying(database, tx)
        || super::certified::is_uncaptured()
        || crate::replication::Replication::is_local_only()
}

/// Records `op`, stamped by transaction `tx` of database `database`.
pub fn record(database: u64, tx: TxId, op: Op) {
    if is_temp(&op)
        || DEFERRED_DROP.try_with(|_| ()).is_ok()
        || (is_truncating() && !matches!(op, Op::Ddl { .. }))
        || stays_here(database, tx)
    {
        return;
    }
    if matches!(op, Op::DeleteRows { .. }) {
        NAMED.store(true, Ordering::Relaxed);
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
                    Op::Insert { table, .. }
                    | Op::Delete { table, .. }
                    | Op::Update { table, .. }
                    | Op::DeleteRows { table, .. } => Some(table.clone()),
                    Op::Ddl { .. } => None,
                })
                .collect();
            tables.sort();
            tables.dedup();
            (e.key().1, tables, ops)
        })
        .collect()
}

/// The transactions of `database` with a schema change among their captured
/// ops.
pub fn schema_changers(database: u64) -> Vec<TxId> {
    BUFFER
        .iter()
        .filter(|e| e.key().0 == database && e.value().iter().any(|(_, op)| matches!(op, Op::Ddl { .. })))
        .map(|e| e.key().1)
        .collect()
}

fn is_temp(op: &Op) -> bool {
    match op {
        Op::Insert { table, .. } | Op::Delete { table, .. } | Op::Update { table, .. } | Op::DeleteRows { table, .. } => {
            is_temp_table(table)
        }
        // Each replica's own bookkeeping table, made where it is first
        // needed: replicated, it would arrive where it already exists.
        Op::Ddl { sql } => sql.contains("__rdb_shard_applied") || names_temporary(sql),
    }
}

fn is_temp_table(t: &str) -> bool {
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
/// table changes: by a key, or by every column as it is stored, which 1.2.9
/// can only ask of values that compare exactly so. Asked before the leader
/// changes a row, so that a statement no follower could apply fails there,
/// alone; captured and sent, it halted every member of the group.
pub fn addressable(schema: &crate::core::row::schema::TableSchema) -> Result<(), String> {
    use crate::core::row::identifying_key::{identifying_key, whole_row_key};
    let name = &schema.name;
    // Its rows are named by what they hold ([`Op::DeleteRows`]), once every
    // member can read that. (A row that only changes its place is told to
    // nobody.)
    if schema.special.is_column_only() && !is_temp_table(name) {
        if is_truncating() || super::certified::is_uncaptured() || crate::replication::Replication::is_local_only() {
            return Ok(());
        }
        return super::members::all_know().map_err(|why| {
            format!(
                "0A000: UPDATE, DELETE and row locks are not supported on column-only table \"{name}\" yet (a drain deletes too): {why}; \
                 TRUNCATE empties it, and a partition that is dropped takes its rows"
            )
        });
    }
    // The engine's own tables and a statement's: not sent, or sent as
    // they always were.
    if name.starts_with("__") || is_stage(name) {
        return Ok(());
    }
    if identifying_key(schema).is_some() || whole_row_key(schema).is_some() {
        return Ok(());
    }
    // (What the leader let through is applied.)
    if super::ownership::is_replica() {
        return Ok(());
    }
    super::members::all_know().map_err(|why| {
        format!(
            "0A000: UPDATE and DELETE on \"{name}\" are not supported yet: it has no PRIMARY KEY or UNIQUE constraint, and a column \
             whose values an older release cannot match exactly (a float, JSON, an array, bytes); {why}, or add a key to the table"
        )
    })
}

/// Whether `schema` has a unique key of any kind.
pub(super) fn has_key(schema: &crate::core::row::schema::TableSchema) -> bool {
    schema.fields.iter().any(|f| f.is_unique && !f.is_deleted) || schema.unique_keys.iter().any(|k| !k.is_deleted && k.exclusion.is_none())
}

/// The table an `EXPORT CRDB` or `IMPORT CRDB` makes for itself and drops
/// before it ends: this node's from start to end.
fn is_stage(table: &str) -> bool {
    crate::core::rql::cte::is_file_stage(table)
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
    joined(all.into_iter().map(|(_, op)| op).collect())
}

/// `ops` with the rows of one table that went named together, up to the next
/// schema change: an UPDATE names its rows one at a time.
fn joined(ops: Vec<Op>) -> Vec<Op> {
    if ops.iter().filter(|op| matches!(op, Op::DeleteRows { .. })).nth(1).is_none() {
        return ops;
    }
    let mut out: Vec<Op> = Vec::with_capacity(ops.len());
    // Where each table's are.
    let mut at: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for op in ops {
        match op {
            Op::DeleteRows { table, rows, bounds } => match at.get(&table) {
                Some(&i) => {
                    let Op::DeleteRows { rows: all, bounds: of_all, .. } = &mut out[i] else { unreachable!() };
                    all.extend(rows);
                    of_all.retain_mut(|(column, least, most)| {
                        let Some((_, l, m)) = bounds.iter().find(|(c, _, _)| c == column) else { return false };
                        (*least, *most) = ((*least).min(*l), (*most).max(*m));
                        true
                    });
                }
                None => {
                    at.insert(table.clone(), out.len());
                    out.push(Op::DeleteRows { table, rows, bounds });
                }
            },
            op => {
                if matches!(op, Op::Ddl { .. }) {
                    at.clear();
                }
                out.push(op);
            }
        }
    }
    out
}

/// Whether a row was named by what it held since the start.
static NAMED: AtomicBool = AtomicBool::new(false);

/// Refuses the family `members` (as [`take_family`] takes them) when it
/// names more rows, or takes more bytes, than one entry may: put into the
/// log, it could not be sent. Asked before anything is proposed.
pub fn fits(database: u64, members: &[(TxId, bool)]) -> Result<(), String> {
    if !NAMED.load(Ordering::Relaxed) {
        return Ok(());
    }
    let (mut named, mut bytes) = (0usize, 0usize);
    for &(tx, survived) in members {
        if survived && let Some(ops) = BUFFER.get(&(database, tx)) {
            for (_, op) in ops.iter() {
                if let Op::DeleteRows { rows, .. } = op {
                    named += rows.len();
                }
                bytes += size(op);
            }
        }
    }
    within(named, bytes)
}

/// Whether an entry may name `named` rows of column-only tables and take
/// `bytes` bytes.
fn within(named: usize, bytes: usize) -> Result<(), String> {
    if named > ROWS_NAMED_MOST {
        return Err(format!(
            "54000: a transaction that updates or deletes {named} rows of column-only tables is more than a Raft group takes at once \
             ({ROWS_NAMED_MOST}); do it in parts, or TRUNCATE the table"
        ));
    }
    if named > 0 && bytes > ENTRY_MOST {
        return Err(format!(
            "54000: the changes of this transaction take {bytes} bytes, more than a Raft group sends at once ({ENTRY_MOST}); do it in parts"
        ));
    }
    Ok(())
}

/// The bytes `op` takes in an entry, or a few more: with the keys a certified
/// one names for it, of 9 bytes each.
fn size(op: &Op) -> usize {
    let image = |img: &Image| 4 + img.iter().map(|(_, _, b)| 9 + b.len()).sum::<usize>();
    64 + match op {
        Op::Insert { table, row } => table.len() + image(row),
        Op::Delete { table, old } => table.len() + image(old),
        Op::Update { table, old, new } => table.len() + image(old) + image(new),
        Op::Ddl { sql } => sql.len(),
        Op::DeleteRows { table, rows, .. } => table.len() + 16 * rows.len(),
    }
}

/// The most bytes of an entry that names rows so: below what one message
/// between two members, and one record of the log, may hold (1 GiB).
const ENTRY_MOST: usize = 1000 << 20;

/// What [`take_family`] would take, left where it is.
pub fn ops_of(database: u64, members: &[(TxId, bool)]) -> Vec<Op> {
    let mut all: Vec<(u64, Op)> = Vec::new();
    for &(tx, survived) in members {
        if survived && let Some(ops) = BUFFER.get(&(database, tx)) {
            all.extend(ops.iter().cloned());
        }
    }
    all.sort_by_key(|(seq, _)| *seq);
    joined(all.into_iter().map(|(_, op)| op).collect())
}

/// Gives `tx` the ops `ops`, in their order: a prepared transaction's whose
/// commit was not proposed, or which a restart took from memory.
pub fn put_back(database: u64, tx: TxId, ops: Vec<Op>) {
    if ops.is_empty() {
        return;
    }
    if ops.iter().any(|op| matches!(op, Op::DeleteRows { .. })) {
        NAMED.store(true, Ordering::Relaxed);
    }
    let stamped = ops.into_iter().map(|op| (SEQ.fetch_add(1, Ordering::Relaxed), op)).collect();
    BUFFER.insert((database, tx), stamped);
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
/// Version 1 (no certification) is what the leader-only group writes, and
/// version 3, the same followed by the clock, once commits are stamped: a
/// build that does not know it halts on it, so stamping is turned on when
/// every member has it.
pub fn encode(c: &Command) -> Vec<u8> {
    let mut b = vec![match (&c.cert, c.clock) {
        (Some(_), _) => 2u8,
        (None, 0) => 1,
        (None, _) => 3,
    }];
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
            // (A build that does not know it halts on it: `members`.)
            Op::DeleteRows { table, rows, bounds } => {
                b.push(5);
                put_bytes(&mut b, table.as_bytes());
                put_u32(&mut b, bounds.len() as u32);
                for (column, least, most) in bounds {
                    put_bytes(&mut b, column.as_bytes());
                    b.extend_from_slice(&least.to_le_bytes());
                    b.extend_from_slice(&most.to_le_bytes());
                }
                put_u32(&mut b, rows.len() as u32);
                for digest in rows {
                    b.extend_from_slice(digest);
                }
            }
        }
    }
    if let Some(cert) = &c.cert {
        cert.encode(&mut b);
    } else if c.clock != 0 {
        put_u64(&mut b, c.clock);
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
    fn i128(&mut self) -> Result<i128, String> {
        Ok(i128::from_le_bytes(self.take(16)?.try_into().unwrap()))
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
    if !(1..=3).contains(&version) {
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
            5 => {
                let table = r.text()?;
                let n = r.u32()? as usize;
                let mut bounds = Vec::with_capacity(n.min(64));
                for _ in 0..n {
                    bounds.push((r.text()?, r.i128()?, r.i128()?));
                }
                let n = r.u32()? as usize;
                let all = r.take(n.checked_mul(16).ok_or("a truncated raft command")?)?;
                Op::DeleteRows { table, rows: all.chunks_exact(16).map(|d| d.try_into().unwrap()).collect(), bounds }
            }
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
    let clock = if version == 3 { r.u64()? } else { 0 };
    if r.at != bytes.len() {
        return Err("a raft command has trailing bytes".to_string());
    }
    Ok(Command { origin_node, origin_tx, database, ops, cert, clock })
}

/// Whether `sql` changes the schema (it travels as an [`Op::Ddl`]).
pub fn is_ddl(sql: &str) -> bool {
    let first = crate::core::sql_scan::after_leading_comments(sql);
    let first = first.split(|c: char| c.is_whitespace() || c == '(' || c == '/' || c == '-').next().unwrap_or("");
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
mod named_tests {
    use super::*;

    fn gone(table: &str, rows: &[u8], bounds: &[(&str, i128, i128)]) -> Op {
        Op::DeleteRows {
            table: table.to_string(),
            rows: rows.iter().map(|b| [*b; 16]).collect(),
            bounds: bounds.iter().map(|(c, l, m)| (c.to_string(), *l, *m)).collect(),
        }
    }

    /// Breaks when an entry that names rows is read otherwise than it was
    /// written, or a cut one is taken for whole.
    #[test]
    fn rows_named_by_what_they_held_travel_whole() {
        let command = Command {
            origin_node: 1,
            origin_tx: 9,
            database: "d".into(),
            ops: vec![
                Op::Insert { table: "t".into(), row: vec![(0, 1, vec![1])] },
                gone("t", &[1, 1, 2], &[("a", i128::MIN, 5), ("ü", -1, i128::MAX)]),
                gone("u", &[], &[]),
            ],
            cert: None,
            clock: 7,
        };
        let bytes = encode(&command);
        assert_eq!(decode(&bytes).unwrap(), command);
        for cut in 0..bytes.len() {
            assert!(decode(&bytes[..cut]).is_err(), "cut at {cut}");
        }
    }

    /// Breaks when a bound outlives a row it does not hold for, or when rows
    /// named after a schema change are taken for ones before it.
    #[test]
    fn rows_are_named_together_up_to_a_schema_change() {
        let ddl = Op::Ddl { sql: "ALTER TABLE t ADD COLUMN c INT".into() };
        let got = joined(vec![
            gone("t", &[1], &[("a", 1, 1), ("b", 5, 5)]),
            gone("u", &[9], &[]),
            gone("t", &[2], &[("a", 7, 7)]),
            ddl.clone(),
            gone("t", &[3], &[("a", 3, 3)]),
        ]);
        let want = vec![gone("t", &[1, 2], &[("a", 1, 7)]), gone("u", &[9], &[]), ddl, gone("t", &[3], &[("a", 3, 3)])];
        assert_eq!(got, want);
    }

    /// Breaks when a transaction the log cannot carry is let through, or when
    /// one that names no such row is held to the limit.
    #[test]
    fn an_entry_that_names_too_much_is_refused() {
        assert!(within(0, usize::MAX).is_ok());
        assert!(within(ROWS_NAMED_MOST, 16 * ROWS_NAMED_MOST).is_ok());
        assert!(within(ROWS_NAMED_MOST + 1, 0).unwrap_err().starts_with("54000"));
        assert!(within(1, ENTRY_MOST + 1).unwrap_err().starts_with("54000"));
    }

    /// Breaks when the rows of a column-only table that has a key are not
    /// written in a group, or two nodes that write one key are not told of
    /// each other.
    #[test]
    fn a_column_only_table_is_written_with_a_key_and_without() {
        use crate::core::db_type::DbType;
        use crate::core::row::schema::{SchemaField, SpecialTable, TableSchema};
        let table = |unique: bool| {
            let mut s = TableSchema::new("t".to_string(), false);
            s.special = SpecialTable::ColumnOnly;
            s.fields.push(SchemaField::new("a".into(), DbType::I32, 4, 0, 0, unique));
            s
        };
        assert!(addressable(&table(false)).is_ok());
        assert!(addressable(&table(true)).is_ok());
        let certified = |unique| super::super::certify::TableKeys::of(&table(unique)).unwrap().uniques;
        assert!(certified(false).is_empty());
        assert_eq!(certified(true), [("a".to_string(), vec![0])]);
        // A row table without one has nothing to name its rows by.
        let mut rows = table(false);
        rows.special = SpecialTable::None;
        assert!(super::super::certify::TableKeys::of(&rows).err().is_some_and(|e| e.starts_with("0A000")));
    }

    /// Breaks when a table without a key whose values a predicate cannot match
    /// is refused where every member finds a row by how it is stored.
    #[test]
    fn a_table_without_a_key_is_written_whatever_its_values_are() {
        use crate::core::db_type::DbType;
        use crate::core::row::schema::{SchemaField, TableSchema};
        for of in [DbType::F64, DbType::ARRAY, DbType::JSON, DbType::I32] {
            let mut s = TableSchema::new("t".to_string(), false);
            s.fields.push(SchemaField::new("a".into(), of.clone(), 0, 0, 0, false));
            // (No group: nobody that could not.)
            assert!(addressable(&s).is_ok(), "{of:?}");
            // One that could not is waited for, but for what it can match.
            use crate::core::shard::members::tests::as_leader;
            let refused = as_leader(&[2, 3], &[2], || addressable(&s));
            assert_eq!(refused.is_err(), of != DbType::I32, "{of:?}");
            assert!(refused.err().is_none_or(|e| e.starts_with("0A000: ") && e.contains("member 3")), "{of:?}");
            assert!(as_leader(&[2, 3], &[2, 3], || addressable(&s)).is_ok(), "{of:?}");
        }
    }

    /// Breaks when many small writes are taken for less than they are sent
    /// as, with the keys a certified entry names for them.
    #[test]
    fn small_writes_are_counted_with_their_keys() {
        let row = || vec![(0, 1, vec![1u8; 4]), (1, 1, vec![0u8])];
        let ops: Vec<Op> = (0..100)
            .flat_map(|_| {
                [
                    Op::Insert { table: "t".into(), row: row() },
                    Op::Delete { table: "t".into(), old: row() },
                    Op::Update { table: "t".into(), old: row(), new: row() },
                    gone("t", &[1], &[]),
                ]
            })
            .collect();
        let counted: usize = ops.iter().map(size).sum();
        // One of a key's old value and one of its new.
        let keys = 2 * 9 * ops.len();
        let command = Command { origin_node: 1, origin_tx: 9, database: "d".into(), ops, cert: None, clock: 0 };
        assert!(counted >= encode(&command).len() + keys);
    }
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

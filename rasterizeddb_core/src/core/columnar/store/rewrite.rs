//! Row groups written again without a change to their rows: small ones put
//! together, those that lost many rows made without them, and the manifest
//! made short.
//!
//! None of it is a transaction's work. Only what every snapshot agrees on is
//! put together, so a reader finds the same rows before and after, and a
//! crash leaves either. What some snapshot may still see otherwise, a row
//! noted as deleted by a transaction of late, is carried over as it is.
//!
//! The rows of the groups change their numbers. Whoever holds the table in
//! ROW EXCLUSIVE may have such numbers in hand, so the old groups are
//! exchanged for the new under SHARE, asked for by trying: a request that
//! waits would hold up every writer behind it.

use std::collections::HashMap;
use std::io;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use rclite::Arc;

use super::{
    cut_permit, forget_gone, freeze_lock, held, read_group, rows_most_of, tidy, wasted, State, MAN_SUFFIX,
};
use crate::core::columnar::chunk::{self, ColumnBuilder, Encoding, Stats};
use crate::core::columnar::group::{self, ChunkMeta, GroupMeta, GROUP_BYTES};
use crate::core::columnar::marks::{self, Marks, Rows};
use crate::core::mvcc::row_locks::RowLocks;
use crate::core::mvcc::table_locks::{LockOwner, LockTimeout, TableMode, WaitRole};
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::mvcc::TransactionManager;
use crate::core::row::table::Table;
use crate::core::storage_providers::traits::StorageIO;
use crate::core::torn_tail::{sidecar_name, SidecarWrites};
use crate::core::vacuum::VersionHorizon;

/// 0: not asked yet; 1: on; 2: off.
static ON: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Whether small row groups are put together, and those that lost many rows
/// written again without them (`analytics.merge_groups`,
/// `RDB_COLUMNAR_MERGE=0` at start).
pub fn enabled() -> bool {
    match ON.load(std::sync::atomic::Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = !std::env::var("RDB_COLUMNAR_MERGE").is_ok_and(|v| matches!(v.trim(), "0" | "off" | "false"));
            set_enabled(on);
            on
        }
    }
}

pub fn set_enabled(on: bool) {
    ON.store(if on { 1 } else { 2 }, std::sync::atomic::Ordering::Relaxed);
}

/// As many small groups of about one size are put together at a time.
const TOGETHER: usize = 8;

/// A query that reads more small groups than this asks for them to be put
/// together.
pub const MANY_SMALL: usize = 64;

/// Whether `g` is small for a table whose groups end at `most` rows.
pub fn is_small(g: &GroupMeta, most: usize) -> bool {
    (g.rows as usize) < most / 2 && g.seg_len < GROUP_BYTES as u64 / 2
}

/// The rows a new row group of `table` ends at.
pub fn group_size<S: StorageIO>(table: &Table<S>) -> usize {
    rows_most_of(table)
}

// --------------------------------------------------------------- the lock

/// `table` held in SHARE by nobody's transaction, until it is dropped.
pub struct Share {
    row_locks: std::sync::Arc<RowLocks>,
    manager: std::sync::Arc<TransactionManager>,
    owner: LockOwner,
}

impl Drop for Share {
    fn drop(&mut self) {
        self.row_locks.release_owner(self.owner);
        self.manager.end_owner(self.owner.id());
    }
}

/// Takes `table` in SHARE for a mover, which excludes every writer: by trying
/// for a little more than a second, and then, when `queue`, by one request of
/// a second at most, behind which writers wait.
async fn share<S: StorageIO>(table: &Table<S>, queue: bool) -> Option<Share> {
    let manager = table.transactions()?;
    let row_locks = manager.row_locks()?;
    let id = manager.begin_owner();
    let Some(owner) = LockOwner::autocommit(id) else {
        manager.end_owner(id);
        return None;
    };
    let share = Share { row_locks, manager, owner };
    let name = &table.schema.name;
    let mut wait = Duration::from_millis(5);
    for _ in 0..8 {
        if share.row_locks.table_locks().try_acquire(owner, name, TableMode::Share) {
            return Some(share);
        }
        if table.is_retired() {
            return None;
        }
        tokio::time::sleep(wait).await;
        wait *= 2;
    }
    if !queue {
        return None;
    }
    let bound = LockTimeout::After(Duration::from_secs(1));
    let got = share.row_locks.wait_for_table(owner, name, TableMode::Share, WaitRole::Other, bound, &|| false).await;
    got.is_ok().then_some(share)
}

// ------------------------------------------------------------- the choice

/// Whether every snapshot there is, and every one to come, sees that `tx`
/// committed.
fn settled(horizon: &VersionHorizon, tx: u64) -> bool {
    tx == FROZEN_TX || (tx != NO_TX && horizon.committed(tx) && tx < horizon.oldest_active())
}

/// Whether rows of `g` marked by `tx` are gone for everyone.
fn done(horizon: &VersionHorizon, g: &GroupMeta, tx: u64) -> bool {
    tx == FROZEN_TX || (settled(horizon, g.created_tx) && horizon.is_reclaimable(false, g.created_tx, tx))
}

/// Whether `g` may be written again: every snapshot sees it, and nobody has
/// dropped it.
fn free(horizon: &VersionHorizon, g: &GroupMeta) -> bool {
    settled(horizon, g.created_tx) && g.dropped_tx.is_none_or(|by| horizon.aborted(by))
}

/// The groups (by address) to write again as one: one that lost a quarter of
/// its rows for good, or some small ones of about one size, side by side.
fn next_work(state: &State, horizon: &VersionHorizon, most: usize) -> Option<Vec<u64>> {
    struct Run {
        addrs: Vec<u64>,
        rows: usize,
        bytes: u64,
        fields: Vec<u64>,
    }
    let mut runs: HashMap<u32, Run> = HashMap::new();
    for g in state.live().iter().filter(|g| free(horizon, g)) {
        let gone = state
            .marks
            .get(&g.addr)
            .and_then(|m| m.of_those(g.rows, |tx| done(horizon, g, tx)))
            .map_or(0, |bits| marks::count(&bits));
        if gone > 0 && gone * 4 >= g.rows as usize {
            return Some(vec![g.addr]);
        }
        if !is_small(g, most) || g.rows == 0 || state.alone.contains(&g.addr) {
            continue;
        }
        // Of one size, by eights: a row is written again as often as its
        // group grows eightfold, and no more.
        let run = runs.entry(g.rows.ilog(8)).or_insert_with(|| Run { addrs: Vec::new(), rows: 0, bytes: 0, fields: g.fields.clone() });
        let fits = run.fields == g.fields && run.rows + g.rows as usize <= most && run.bytes + g.seg_len <= GROUP_BYTES as u64;
        if !fits {
            if run.fields == g.fields && run.addrs.len() > 1 {
                return Some(std::mem::take(&mut run.addrs));
            }
            *run = Run { addrs: Vec::new(), rows: 0, bytes: 0, fields: g.fields.clone() };
        }
        run.addrs.push(g.addr);
        run.rows += g.rows as usize;
        run.bytes += g.seg_len;
        if run.addrs.len() == TOGETHER {
            return Some(std::mem::take(&mut run.addrs));
        }
    }
    None
}

/// Whether there will be such work once transactions that run now have ended.
fn work_later(state: &State, horizon: &VersionHorizon, most: usize) -> bool {
    let mut loaded = false;
    for g in state.live() {
        let waits = g.created_tx != FROZEN_TX && !settled(horizon, g.created_tx) && !horizon.aborted(g.created_tx);
        if waits && g.dropped_tx.is_none() && is_small(g, most) {
            loaded = true;
        }
        if g.dropped_tx.is_none()
            && let Some(m) = state.marks.get(&g.addr)
            && m.of_those(g.rows, |tx| !horizon.aborted(tx)).is_some_and(|bits| marks::count(&bits) * 4 >= g.rows as usize)
        {
            return true;
        }
    }
    loaded
}

// ------------------------------------------------------------- the groups

/// One group to be written again: its bytes, and the rows left out for good.
struct Source {
    meta: std::sync::Arc<GroupMeta>,
    bytes: Vec<u8>,
    out: Option<Vec<u64>>,
}

/// The rows the sources leave, as one group.
struct Made {
    bytes: Vec<u8>,
    columns: Vec<ChunkMeta>,
    rows: u32,
    fields: Vec<u64>,
}

/// What came of an attempt to write groups again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Came {
    Done,
    /// Writers did not let go of the table.
    NoLock,
    /// The groups are not what they were.
    Changed,
    /// They do not go together.
    Unlike,
}

/// Makes one group of `sources`, a column at a time. `None` when a column is
/// not stored alike in all of them, or they are too much for one group.
fn encode(sources: &[Source]) -> Result<Option<Made>, String> {
    let Some(first) = sources.first() else { return Ok(None) };
    let fields = first.meta.fields.clone();
    if sources.iter().any(|s| s.meta.fields != fields) {
        return Ok(None);
    }
    if sources.iter().all(|s| s.out.as_ref().is_some_and(|bits| marks::count(bits) == s.meta.rows as usize)) {
        return Ok(Some(Made { bytes: Vec::new(), columns: Vec::new(), rows: 0, fields }));
    }
    let mut bytes = Vec::new();
    let mut columns = Vec::with_capacity(fields.len());
    let mut rows = 0;
    let mut raw = 0usize;
    let mut cell = Vec::new();
    for k in 0..fields.len() {
        let mut class = None;
        for s in sources {
            let m = &s.meta.columns[k];
            let at = m.offset as usize;
            let chunk = s.bytes.get(at..at + m.len as usize).ok_or("a chunk lies outside its row group")?;
            chunk::verify(chunk)?;
            let is = chunk::header(chunk)?.class;
            if *class.get_or_insert(is) != is {
                return Ok(None);
            }
        }
        let class = class.expect("one source at least");
        let mut column = ColumnBuilder::new(class, 0);
        for s in sources {
            let from = group::decode_column(&s.bytes, &s.meta.columns[k])?;
            if from.rows != s.meta.rows as usize {
                return Err(format!("a chunk of {} rows in a row group of {}", from.rows, s.meta.rows));
            }
            for i in 0..from.rows {
                if s.out.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
                    continue;
                }
                cell.clear();
                let present = chunk::cell_bytes(class, &from, i, &mut cell);
                raw += cell.len();
                column.push(present.then_some(cell.as_slice()))?;
            }
            if raw > GROUP_BYTES && sources.len() > 1 {
                return Ok(None);
            }
        }
        let column = column.finish();
        rows = column.rows;
        let made = chunk::encode(class, &column)?;
        let offset = u32::try_from(bytes.len()).map_err(|_| "row group over 4 GiB")?;
        columns.push(ChunkMeta { offset, len: made.bytes.len() as u32, encoding: made.encoding, stats: made.stats });
        bytes.extend_from_slice(&made.bytes);
    }
    Ok(Some(Made { bytes, columns, rows: rows as u32, fields }))
}

/// Group `g` without the rows `gone` names, made for a file that is to have
/// none of them. The caller keeps the table's bytes where they are ([`held`]).
pub async fn without<S: StorageIO>(table: &Table<S>, g: &std::sync::Arc<GroupMeta>, gone: &std::sync::Arc<Vec<u64>>) -> io::Result<super::Encoded> {
    let bytes = read_group(&table.io_schema, g).await?;
    let source = Source { meta: g.clone(), bytes, out: Some(gone.to_vec()) };
    let made = tokio::task::spawn_blocking(move || encode(&[source])).await.map_err(io::Error::other)?;
    let made = made.map_err(|e| io::Error::other(format!("{}: {e}", table.schema.name)))?;
    let made = made.ok_or_else(|| io::Error::other("a row group is unlike itself"))?;
    Ok(super::Encoded::from_parts(made.bytes, made.columns, made.rows, made.fields))
}

/// Writes the groups of the addresses `addrs` again as one, without the rows
/// that are gone for everyone. The caller is the table's one mover
/// ([`freeze_lock`]); `alone`: it holds the table in ACCESS EXCLUSIVE, and no
/// lock is asked for. `queue` as in [`share`].
async fn rewrite_groups<S: StorageIO>(table: &Table<S>, addrs: &[u64], alone: bool, queue: bool) -> io::Result<Came> {
    // The sources are read into memory, and everything is let go of before
    // they are encoded: one that kept the gate would hold up every ALTER, and
    // the file may be cut once its table is retired.
    let (sources, horizon) = {
        let _segment = held(table).await;
        let _gate = table.compaction_gate.read().await;
        if table.is_retired() {
            return Ok(Came::Changed);
        }
        let horizon = table.version_horizon();
        let mut picked = Vec::with_capacity(addrs.len());
        {
            let mut state = table.columnar_changes.state.lock().await;
            state.load(table).await?;
            for addr in addrs {
                let Some(g) = state.live().iter().find(|g| g.addr == *addr && free(&horizon, g)) else {
                    return Ok(Came::Changed);
                };
                let out = state.marks.get(addr).and_then(|m| m.of_those(g.rows, |tx| done(&horizon, g, tx)));
                picked.push((g.clone(), out));
            }
        }
        let mut sources = Vec::with_capacity(picked.len());
        for (meta, out) in picked {
            let bytes = read_group(&table.io_schema, &meta).await?;
            sources.push(Source { meta, bytes, out });
        }
        (sources, horizon)
    };
    let (sources, made) = tokio::task::spawn_blocking(move || {
        let made = encode(&sources);
        (sources, made)
    })
    .await
    .map_err(io::Error::other)?;
    let Some(made) = made.map_err(|e| io::Error::other(format!("{}: {e}", table.schema.name)))? else {
        return Ok(Came::Unlike);
    };
    // The number each row has in the new group; none for one left out.
    const OUT: u32 = u32::MAX;
    let mut next = 0u32;
    let numbers: Vec<Vec<u32>> = sources
        .iter()
        .map(|s| {
            (0..s.meta.rows as usize)
                .map(|i| {
                    if s.out.as_ref().is_some_and(|bits| marks::bit(bits, i)) {
                        return OUT;
                    }
                    next += 1;
                    next - 1
                })
                .collect()
        })
        .collect();
    if next != made.rows && !made.fields.is_empty() {
        return Err(io::Error::other(format!("{}: {} rows made of {next}", table.schema.name, made.rows)));
    }
    #[cfg(test)]
    hooks::before_swap(&table.schema.name).await;
    let _share = if alone {
        None
    } else {
        match share(table, queue).await {
            Some(share) => Some(share),
            None => return Ok(Came::NoLock),
        }
    };
    // That the rows left out were deleted, and that the others were added,
    // is on disk first: the new group has one creator for all of them, and
    // whether that one committed says nothing of the rest after a power cut.
    crate::core::vacuum::outcome_barrier(&**table.io_pointers()?, &horizon)?;
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Ok(Came::Changed);
    }
    let now = table.version_horizon();
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let mut carried = Marks::default();
    let mut ids = Vec::with_capacity(sources.len());
    for (s, numbers) in sources.iter().zip(&numbers) {
        let addr = s.meta.addr;
        let Some(g) = state.live().iter().find(|g| g.addr == addr) else { return Ok(Came::Changed) };
        if g.dropped_tx.is_some_and(|by| !now.aborted(by)) {
            return Ok(Came::Changed);
        }
        // What was noted for a column added since came to nothing.
        if g.fields != s.meta.fields {
            return Ok(Came::Changed);
        }
        ids.push(g.id);
        // The rows noted as deleted meanwhile are among these.
        for (tx, rows) in state.marks.get(&addr).map_or(&[][..], Marks::sets) {
            if now.aborted(*tx) {
                continue;
            }
            let mut again = Vec::with_capacity(rows.len());
            for r in rows.iter() {
                match numbers[r as usize] {
                    OUT if done(&now, g, *tx) => {}
                    // A row that was gone was deleted once more: not so.
                    OUT => return Ok(Came::Changed),
                    n => again.push(n),
                }
            }
            if !again.is_empty() {
                carried.add(*tx, Rows::new(again, next), next);
            }
        }
    }
    let mut records: Vec<u8> = ids.iter().flat_map(|id| group::drop_record(*id, NO_TX)).collect();
    let mut segment = Vec::new();
    let mut added = None;
    if next > 0 {
        let id = state.next_id;
        state.next_id += 1;
        let meta = GroupMeta {
            id,
            addr: id,
            seg_offset: state.segment_end,
            seg_len: made.bytes.len() as u64,
            rows: next,
            // (Every snapshot sees them all, so the last will do for each.)
            created_tx: sources.iter().map(|s| s.meta.created_tx).max().unwrap_or(FROZEN_TX),
            dropped_tx: None,
            first_slot: id,
            slots: next as u64,
            changed: false,
            fields: made.fields,
            columns: made.columns,
            tail: None,
        };
        records.extend(group::whole_records(&meta, Some(&carried)).map_err(io::Error::other)?);
        segment = made.bytes;
        added = Some(meta);
    }
    state.write(&table.io_schema, &records, &segment).await?;
    state.forget(&addrs.iter().copied().collect());
    if let Some(meta) = added {
        if !carried.is_empty() {
            state.marks.insert(meta.addr, carried);
        }
        state.groups.get_or_insert_default().push(std::sync::Arc::new(meta));
    }
    log::debug!("columnar: {} row group(s) of {} written again as one of {next} rows", sources.len(), table.schema.name);
    Ok(Came::Done)
}

/// Writes groups of `table` again while there are such that should be
/// ([`next_work`]). `true` when some are left for another time.
async fn merge<S: StorageIO>(table: &Table<S>, queue: bool) -> io::Result<bool> {
    // One at a time in the process: it takes a row group's memory twice.
    static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let most = rows_most_of(table);
    loop {
        let mut work = {
            let horizon = table.version_horizon();
            let mut state = table.columnar_changes.state.lock().await;
            state.load(table).await?;
            match next_work(&state, &horizon, most) {
                Some(work) => work,
                None => return Ok(work_later(&state, &horizon, most)),
            }
        };
        let Ok(_one) = ONE.try_lock() else { return Ok(true) };
        let Some(_mover) = try_mover(table) else { return Ok(true) };
        loop {
            match rewrite_groups(table, &work, false, queue).await? {
                Came::Done => break,
                // Fewer of them may be alike, or fit.
                Came::Unlike if work.len() > 2 => work.truncate(work.len() / 2),
                Came::Unlike => {
                    table.columnar_changes.state.lock().await.alone.extend(work);
                    break;
                }
                Came::NoLock | Came::Changed => return Ok(true),
            }
        }
    }
}

/// The right to move `table`'s rows, when nobody has it now: held before the
/// table's lock is asked for, so that no writer waits behind a mover that
/// waits for another.
pub fn try_mover<S: StorageIO>(table: &Table<S>) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    freeze_lock(&table.io_schema.get_name()).try_lock_owned().ok()
}

// ----------------------------------------------------------- the manifest

/// A manifest is made short once it is longer than this, and four times what
/// it says.
const LONG: usize = 1 << 20;

/// One longer than this is not: what replaces it goes to the log as one
/// record, which has a most it can carry.
const LONGEST: usize = 96 << 20;

/// The fewest bytes [`filler`] can make, a group with one column; any more
/// can be made too.
pub(super) const LEAST_FILLER: usize = 118;

/// Records of `len` bytes that say nothing: groups without a row, dropped for
/// good, under ids from `next` on.
pub(super) fn filler(len: usize, next: &mut u64) -> Result<Vec<u8>, String> {
    /// A group without a column and its drop, and what a column adds.
    const BARE: usize = 90;
    const COLUMN: usize = 28;
    const COLUMN_MOST: usize = COLUMN + 510;
    /// Far under the most a record may have.
    const PIECE: usize = 4 << 20;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let left = len - out.len();
        if left < LEAST_FILLER {
            return Err(format!("no records of {left} bytes"));
        }
        let piece = if left <= PIECE { left } else { PIECE.min(left - LEAST_FILLER) };
        let rest = piece - BARE;
        let n = rest.div_ceil(COLUMN_MOST);
        let columns: Vec<ChunkMeta> = (0..n)
            .map(|i| {
                let room = rest / n + usize::from(i < rest % n) - COLUMN;
                let low = room.min(255);
                ChunkMeta {
                    offset: 0,
                    len: 0,
                    encoding: Encoding::Const,
                    stats: Stats { byte_range: Some((vec![0; low], vec![0; room - low])), ..Stats::default() },
                }
            })
            .collect();
        let id = *next;
        *next += 1;
        let g = GroupMeta {
            id,
            addr: id,
            seg_offset: 0,
            seg_len: 0,
            rows: 0,
            created_tx: FROZEN_TX,
            dropped_tx: Some(NO_TX),
            first_slot: id,
            slots: 0,
            changed: false,
            fields: vec![0; n],
            columns,
            tail: None,
        };
        let made = group::whole_records(&g, None)?;
        if made.len() != piece {
            return Err(format!("records of {} bytes for {piece}", made.len()));
        }
        out.extend(made);
    }
    Ok(out)
}

/// Writes `table`'s manifest again with what holds now, when it says much
/// that no longer does (or, when `always`, whatever its length), and cuts the
/// rest off. Whether it was.
///
/// The new records and as many that say nothing take the place of the old in
/// one logged write of the same length, so a crash leaves one or the other;
/// the cut behind them is logged too. Not where there is no log, or none that
/// takes both.
///
/// `can_cut`: the caller has what [`cut_permit`] gives.
pub(super) async fn shorten<S: StorageIO>(table: &Table<S>, can_cut: bool, always: bool) -> io::Result<bool> {
    let files = &table.io_schema;
    if !can_cut || files.index_store_dir().is_none() {
        return Ok(false);
    }
    let _gate = table.compaction_gate.read().await;
    if table.is_retired() {
        return Ok(false);
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    let len = state.valid_len;
    if len == 0 || (!always && len < LONG) {
        return Ok(false);
    }
    if len > LONGEST {
        log::info!("columnar: the manifest of {} has {} MB and is left as it is", table.schema.name, len >> 20);
        return Ok(false);
    }
    let mut head = Vec::new();
    for g in state.live() {
        // (Whether rows of it changed is noted beside it.)
        let g = GroupMeta { changed: g.changed || state.changed.contains_key(&g.id), ..(**g).clone() };
        head.extend(group::whole_records(&g, state.marks.get(&g.addr)).map_err(io::Error::other)?);
    }
    let fills = state.fills_needed();
    for fill in &fills {
        head.extend(group::fill_record(fill).map_err(io::Error::other)?);
    }
    let last = state.next_id - 1;
    if last > 0 && state.live().iter().all(|g| g.id != last) {
        // No id is given twice: the last one stays on record.
        let mut end = last;
        head.extend(filler(LEAST_FILLER, &mut end).map_err(io::Error::other)?);
    }
    if !always && head.len() * 4 > len {
        return Ok(false);
    }
    if head.len() + LEAST_FILLER > len {
        return Ok(false);
    }
    // (After a crash before the cut both are read: ids of their own.)
    let mut next = state.next_id;
    let rest = filler(len - head.len(), &mut next).map_err(io::Error::other)?;
    state.next_id = next;
    let short = head.len();
    head.extend(rest);
    let man_name = sidecar_name(&**files, MAN_SUFFIX);
    let mut writes = SidecarWrites::only_logged();
    writes.write_at(man_name.clone(), 0, &head);
    // In a task of its own, as every write of the manifest.
    let turn = state.writing.clone().lock_owned().await;
    let groups = state.groups.take();
    let files = files.clone();
    let work = tokio::spawn(async move {
        let _turn = turn;
        let man = files.try_create_new(man_name).await?;
        if man.get_len().await as usize != len {
            man.truncate(len as u64).await?;
        }
        match writes.commit(&*files).await {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => return Ok(None),
            written => written?,
        }
        match man.truncate_logged(short as u64).await {
            Ok(()) => Ok::<_, io::Error>(Some(short)),
            // What says nothing stays behind it.
            Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(Some(len)),
            Err(e) => Err(e),
        }
    });
    let now = work.await.unwrap_or_else(|e| Err(io::Error::other(e)))?;
    state.groups = groups;
    let Some(now) = now else { return Ok(false) };
    state.valid_len = now;
    state.fills = fills;
    log::info!("columnar: the manifest of {} has {now} bytes of the {len} it had", table.schema.name);
    Ok(true)
}

// ------------------------------------------------------------ when it runs

/// The tables a task is tidying up after, by what they keep of their groups:
/// two databases have tables of one name. `true`: asked for again meanwhile.
static RECLAIMING: LazyLock<parking_lot::Mutex<HashMap<usize, bool>>> = LazyLock::new(Default::default);

/// After row groups of column-only `table` were added, dropped, or lost rows:
/// forgets those no snapshot reads any more, puts small ones together, writes
/// those that lost many rows again without them, and gives the room back, now
/// and then again, less and less often, while a transaction or a query still
/// stands in the way. `RDB_COLUMNAR_RECLAIM=0` leaves it to the sweep.
pub fn reclaim_soon(table: Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>) {
    static ON: LazyLock<bool> = LazyLock::new(|| std::env::var("RDB_COLUMNAR_RECLAIM").map_or(true, |v| v != "0"));
    if !*ON || !table.schema.special.is_column_only() {
        return;
    }
    let key = std::sync::Arc::as_ptr(&table.columnar_changes) as usize;
    match RECLAIMING.lock().entry(key) {
        std::collections::hash_map::Entry::Occupied(mut again) => {
            *again.get_mut() = true;
            return;
        }
        std::collections::hash_map::Entry::Vacant(new) => _ = new.insert(false),
    }
    /// Forgets the task when it ends, however it does, unless it has.
    struct Running {
        key: usize,
        forgotten: bool,
    }
    impl Drop for Running {
        fn drop(&mut self) {
            if !self.forgotten {
                RECLAIMING.lock().remove(&self.key);
            }
        }
    }
    let running = Running { key, forgotten: false };
    tokio::spawn(async move {
        // Whole: only its flag, a copy, went into the task, and it was
        // dropped here, before the first pass.
        let mut running = running;
        let begun = Instant::now();
        let mut queued: Option<Instant> = None;
        let mut wait = Duration::from_millis(200);
        let mut tries = 0;
        while tries < 60 {
            tokio::time::sleep(wait).await;
            // (Held by nobody else: its database is closed, and its files may
            // be another's by now.)
            if table.is_retired() || Arc::strong_count(&table) == 1 {
                return;
            }
            // Once a minute, when trying for the table's lock was in vain.
            let since = queued.unwrap_or(begun);
            let queue = since.elapsed() > Duration::from_secs(60);
            if queue {
                queued = Some(Instant::now());
            }
            match pass(&*table, queue).await {
                Ok(true) => {}
                Ok(false) => {
                    let mut all = RECLAIMING.lock();
                    if all.get(&key) != Some(&true) {
                        // (Under the lock: who asks after this starts anew.)
                        all.remove(&key);
                        running.forgotten = true;
                        return;
                    }
                }
                Err(e) => {
                    log::warn!("columnar: the row groups of {} could not be tidied up: {e}", table.schema.name);
                    return;
                }
            }
            let again = RECLAIMING.lock().insert(key, false) == Some(true);
            if again {
                tries = 0;
                wait = wait.min(Duration::from_millis(500));
            } else {
                tries += 1;
                wait = (wait * 2).min(Duration::from_secs(120));
            }
        }
    });
}

/// One round of [`reclaim_soon`]: whether something is left for later.
pub(crate) async fn pass<S: StorageIO>(table: &Table<S>, queue: bool) -> io::Result<bool> {
    let left = forget_gone(table).await?;
    let later = enabled() && merge(table, queue).await?;
    tidy(table).await?;
    {
        let permit = cut_permit();
        shorten(table, permit.is_some(), false).await?;
    }
    let mut state = table.columnar_changes.state.lock().await;
    state.load(table).await?;
    Ok(left > 0 || later || wasted(&state))
}

/// What [`make_whole`] could not do.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NotWhole {
    /// Rows deleted that some transaction may still see, noted beside their
    /// group.
    pub rows: u64,
    /// Whether the manifest has records a server before 1.2.10 does not read.
    pub closed: bool,
}

/// `VACUUM FULL` of column-only `table`'s row groups, under the statement's
/// ACCESS EXCLUSIVE: every group that rows were deleted from is written again
/// without them, and one a column was added to since with that column, the groups are moved together and the manifest is written
/// anew. An older server reads the table after it, unless rows are left that
/// some transaction may still see.
pub async fn make_whole<S: StorageIO>(table: &Table<S>) -> io::Result<NotWhole> {
    if !table.schema.special.is_column_only() {
        return Ok(NotWhole::default());
    }
    let _mover = freeze_lock(&table.io_schema.get_name()).lock_owned().await;
    // (Waited for, as the compaction of the row files does.)
    #[cfg(feature = "s3_backup")]
    let _permit = crate::core::backup::compaction_permit().await;
    forget_gone(table).await?;
    let marked: Vec<u64> = {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        state.live().iter().filter(|g| g.tail.is_some() || state.marks.contains_key(&g.addr)).map(|g| g.addr).collect()
    };
    for addr in marked {
        rewrite_groups(table, &[addr], true, false).await?;
    }
    super::tidy_with(table, true).await?;
    shorten(table, true, true).await?;
    let horizon = table.version_horizon();
    let rows: u64 = {
        let mut state = table.columnar_changes.state.lock().await;
        state.load(table).await?;
        let of = |g: &GroupMeta| {
            let bits = state.marks.get(&g.addr).and_then(|m| m.of_those(g.rows, |tx| !horizon.aborted(tx)));
            bits.map_or(0, |bits| marks::count(&bits) as u64)
        };
        state.live().iter().map(|g| of(g)).sum()
    };
    let closed = super::manifest(&table.io_schema).await?.marked;
    Ok(NotWhole { rows, closed })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::framed_log::{self, Format};

    /// The records a server before 1.2.10 knows.
    const OLDER: Format = Format { known_kind: |k| matches!(k, 1..=3), ..group::FORMAT };

    /// How many groups `bytes` add, read as such a server reads them: it
    /// refuses an id added twice, and a drop of one never added.
    fn read_by_an_older_server(bytes: &[u8]) -> usize {
        let mut ids = std::collections::HashSet::new();
        let end = framed_log::scan(&OLDER, bytes, |_, kind, payload| {
            let id = u64::from_le_bytes(payload[1..9].try_into().unwrap());
            match kind {
                group::KIND_ADD if !ids.insert(id) => Err(format!("{id} twice")),
                group::KIND_ADD => Ok(()),
                _ if ids.contains(&id) => Ok(()),
                _ => Err(format!("{id} is unknown")),
            }
        })
        .unwrap();
        assert_eq!(end.valid_len, bytes.len());
        ids.len()
    }

    /// Records that say nothing are made for every length asked for, and
    /// leave no group.
    #[test]
    fn records_that_say_nothing_have_the_length_asked_for() {
        for len in (LEAST_FILLER..=3000).chain([65_535, 65_536, (4 << 20) + 5, (16 << 20) + 77]) {
            let mut next = 7;
            let bytes = filler(len, &mut next).unwrap_or_else(|e| panic!("{len}: {e}"));
            assert_eq!(bytes.len(), len);
            let read = group::Manifest::replay(&bytes).unwrap_or_else(|e| panic!("{len}: {e}"));
            assert_eq!(read.valid_len, len);
            assert!(!read.marked);
            assert!(read.groups.iter().all(|g| g.dropped_tx == Some(NO_TX)), "{len}");
            assert_eq!(read.next_id(), next);
            assert_eq!(read_by_an_older_server(&bytes) as u64, next - 7);
        }
        assert!(filler(LEAST_FILLER - 1, &mut 1).is_err());
    }
}

/// Where a test stops a rewrite: between the encoding and the lock.
#[cfg(test)]
pub(crate) mod hooks {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock};
    use tokio::sync::Notify;

    pub struct Stop {
        pub reached: Notify,
        pub go_on: Notify,
    }

    static STOPS: LazyLock<parking_lot::Mutex<HashMap<String, Arc<Stop>>>> = LazyLock::new(Default::default);

    /// The next rewrite of a table of this name stops, once.
    pub fn stop_at(table: &str) -> Arc<Stop> {
        let stop = Arc::new(Stop { reached: Notify::new(), go_on: Notify::new() });
        STOPS.lock().insert(table.to_string(), stop.clone());
        stop
    }

    pub async fn before_swap(table: &str) {
        let stop = STOPS.lock().remove(table);
        if let Some(stop) = stop {
            stop.reached.notify_one();
            stop.go_on.notified().await;
        }
    }
}

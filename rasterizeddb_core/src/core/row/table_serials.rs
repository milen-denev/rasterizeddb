//! A plain table's record of its `SERIAL` and identity counters: how far each
//! may have got, kept on disk ahead of the values, so that a restart never
//! hands out a value a committed row once held, whether or not the row is
//! still there.
//!
//! The counters are `rql::sequence`'s, in memory, seeded once per process.
//! Seeded from the column's largest value alone, they went back over every
//! deleted row above it: 2000 inserts, a delete of the last ten and a restart
//! gave 1991 again. So the seed is the larger of that maximum and this record
//! ([`Table::serial_floor`]).
//!
//! # When it is written
//!
//! Every write path passes `Table::enter_write` before it writes anything,
//! and a statement has taken its values by then. A counter past its record
//! there raises the record to the counter plus a block ([`FIRST_STEP`] values,
//! twice as many each time up to [`MOST_STEP`]), durably, before the row that
//! took the value is written: a committed row's value is never above a durable
//! record. Every other write finds its values covered, at the cost of a look
//! at each counter. So nothing has to be done when a row is deleted, which
//! makes a delete, a cascade, a TRUNCATE and an UPDATE of the column one case.
//! What is left of the block at a crash is a gap, as PostgreSQL's sequences
//! leave one; a clean stop writes the counters exactly
//! ([`Table::record_serials_exact`]), and so does a catalogue that is dropped
//! without one, as far as it can ([`Table::record_serials_at_drop`]).
//!
//! It is written in a transaction of its own. In the statement's, a rollback
//! would take it back while other sessions' values stay covered by it.
//!
//! # Where it is
//!
//! In `<table>_seq.db`, behind the row-id reservation, which is the file's
//! first eight bytes and all that builds before this one read or write. The
//! file goes wherever the table goes (a rename, a move, a branch, a backup,
//! a drop), and an older build opens the folder and ignores the record. What
//! it then does to the table is not in it: seeding still looks at the rows.
//! Columns are named by their write order, which no rename changes.
//!
//! `"RSI1" ‖ len:u32 ‖ crc32:u32 ‖ payload[len]`, padded with zeros to
//! [`LEAST_LEN`], `payload = n:u32 ‖ n × entry`, all little-endian, rewritten
//! whole as one logged write. One that does not read is treated as absent,
//! with a warning: the rows are then the seed, as they were.
//!
//! # `TRUNCATE … RESTART IDENTITY`
//!
//! Takes effect with its transaction. The record keeps the old reservation
//! and, beside it, the new one with the transaction's id; whoever reads it
//! asks how that ended ([`Table::settle_serials`]). So there is nothing to do
//! after the commit, which a crash could cut off. `ALTER … RESTART WITH n` is
//! recorded in the same way, with the value before `n`.
//!
//! A partitioned table keeps its own, one for all partitions
//! (`partition::serial`); an explicit sequence (`CREATE SEQUENCE`) is a row
//! of its own (`rql::sequence_catalog`).

use std::collections::BTreeMap;
use std::io;
use std::sync::OnceLock;

use super::*;
use crate::core::mvcc::TxOutcome;
use crate::core::rql::sequence;
use crate::core::storage_providers::backend::DbStorageProvider;

/// Where the record starts: past the row-id reservation.
const AT: u64 = 8;
const MAGIC: &[u8; 4] = b"RSI1";
const HEADER_LEN: usize = 12;
/// The record is at least this long, so it stays one place and one size for
/// a table of up to eight such columns.
const LEAST_LEN: usize = 504;
const ENTRY_LEN: usize = 56;

/// Values the first raise in a process reserves past the counter.
const FIRST_STEP: i64 = 32;
/// The most a raise reserves, for single rows: a crash's largest gap then.
const MOST_STEP: i64 = 1024;
/// The most it reserves for a table filled by statements of many rows, which
/// would otherwise raise it at every one.
const MOST_BULK_STEP: i64 = 8192;

/// A `RESTART IDENTITY` whose transaction may still end either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Restart {
    tx: TxId,
    /// The reservation of the restarted counter.
    reserved: i64,
    /// The run it was made in ([`run_of`]).
    run: u64,
}

/// One column's record.
#[derive(Debug, Clone, Copy)]
struct Entry {
    /// No value above this one has been stored.
    reserved: i64,
    /// The run that wrote `reserved`: while its counter lives, the counter
    /// itself says more exactly where it is ([`Table::serial_floor`]).
    run: u64,
    restart: Option<Restart>,
    /// What the next raise reserves. In memory only, as the next.
    step: i64,
    /// The `setval`s this record follows (`sequence::times_placed`).
    placed: u64,
}

impl Entry {
    fn new(reserved: i64, run: u64) -> Self {
        Entry { reserved, run, restart: None, step: FIRST_STEP, placed: 0 }
    }

    /// The value up to which the counter is covered now.
    fn limit(&self) -> i64 {
        self.restart.map_or(self.reserved, |r| r.reserved)
    }

    /// Reserves a block past `last`, no further than `max` unless `last` is.
    fn raise(&mut self, last: i64, max: i64, run: u64, known: bool) {
        // How much one statement took: a loader's next one takes as much.
        let taken = if known { last.saturating_sub(self.limit()).clamp(0, MOST_BULK_STEP) } else { 0 };
        let room = self.step.max(taken).min((max / 64).max(1));
        let reserved = last.saturating_add(room).min(max).max(last);
        self.step = (self.step * 2).min(MOST_STEP);
        match &mut self.restart {
            Some(restart) => restart.reserved = reserved,
            None => {
                self.reserved = reserved;
                self.run = run;
            }
        }
    }
}

/// This process's run over `database` (its `Database::id`): what tells a
/// record this process wrote from one it found. A database closed and opened
/// again in one process has another id, and new counters.
fn run_of(database: u64) -> u64 {
    static START: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        now ^ (u64::from(std::process::id()) << 40)
    });
    START.wrapping_add(database)
}

/// A column whose default reads an implicit sequence.
struct Column {
    write_order: u64,
    /// The column's name, and its sequence's.
    column: String,
    name: String,
    /// Where the counter is (`sequence::counter_key`).
    key: String,
    /// The largest value the column holds.
    max: i64,
}

/// The record of one table. In its [`IdSource`], whose file it shares.
#[derive(Default)]
pub(crate) struct SerialRecord {
    /// The table's database (`Database::id`); 0 for a table no database has
    /// taken, which keeps no record.
    database: AtomicU64,
    /// By write order. Written only under `raising`, but for a restart found
    /// ended.
    entries: parking_lot::Mutex<BTreeMap<u64, Entry>>,
    /// Read from the schema at the first write, when it is complete.
    columns: OnceLock<Vec<Column>>,
    /// Whether the file still tells of a restart settled here since: a
    /// clean stop writes it out, so that no later run has to ask for an
    /// outcome that may be forgotten by then.
    settled: AtomicBool,
    /// One writer of the file at a time.
    raising: tokio::sync::Mutex<()>,
}

/// What a rewritten table takes over from the one it replaces, by column
/// name: its columns are numbered afresh.
pub(crate) struct CarriedSerials(Vec<(String, Entry)>);

fn encode(entries: &BTreeMap<u64, Entry>) -> Vec<u8> {
    let mut payload = Vec::with_capacity(4 + entries.len() * ENTRY_LEN);
    payload.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for (write_order, e) in entries {
        let restart = e.restart.unwrap_or(Restart { tx: 0, reserved: 0, run: 0 });
        payload.extend_from_slice(&write_order.to_le_bytes());
        payload.extend_from_slice(&e.reserved.to_le_bytes());
        payload.extend_from_slice(&e.run.to_le_bytes());
        payload.extend_from_slice(&u64::from(e.restart.is_some()).to_le_bytes());
        payload.extend_from_slice(&restart.tx.to_le_bytes());
        payload.extend_from_slice(&restart.reserved.to_le_bytes());
        payload.extend_from_slice(&restart.run.to_le_bytes());
    }
    let mut out = Vec::with_capacity(LEAST_LEN.max(HEADER_LEN + payload.len()));
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    if out.len() < LEAST_LEN {
        out.resize(LEAST_LEN, 0);
    }
    out
}

/// The eight bytes at `at`, or an error naming what is missing.
fn word(buf: &[u8], at: usize) -> std::result::Result<[u8; 8], String> {
    buf.get(at..at + 8)
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .ok_or_else(|| "a truncated entry".to_string())
}

fn half(buf: &[u8], at: usize) -> std::result::Result<u32, String> {
    buf.get(at..at + 4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| "a truncated header".to_string())
}

fn decode(buf: &[u8]) -> std::result::Result<BTreeMap<u64, Entry>, String> {
    let mut entries = BTreeMap::new();
    if buf.iter().all(|b| *b == 0) {
        return Ok(entries);
    }
    if buf.get(..4) != Some(MAGIC.as_slice()) {
        return Err("no RSI1 header".to_string());
    }
    let (len, crc) = (half(buf, 4)? as usize, half(buf, 8)?);
    let payload = buf.get(HEADER_LEN..HEADER_LEN + len).ok_or("shorter than its length")?;
    if crc32fast::hash(payload) != crc {
        return Err("CRC mismatch".to_string());
    }
    for i in 0..half(payload, 0)? as usize {
        let at = 4 + i * ENTRY_LEN;
        let unsigned = |field: usize| word(payload, at + field * 8).map(u64::from_le_bytes);
        let signed = |field: usize| word(payload, at + field * 8).map(i64::from_le_bytes);
        let mut entry = Entry::new(signed(1)?, unsigned(2)?);
        if unsigned(3)? != 0 {
            entry.restart = Some(Restart { tx: unsigned(4)?, reserved: signed(5)?, run: unsigned(6)? });
        }
        entries.insert(unsigned(0)?, entry);
    }
    Ok(entries)
}

impl SerialRecord {
    /// The record in `io`, a table's `_seq.db`; empty when it has none.
    pub(crate) async fn load<S: StorageIO>(io: &Arc<S>) -> Self {
        let len = io.get_len().await;
        if len <= AT {
            return Self::default();
        }
        let mut buf = vec![0u8; (len - AT) as usize];
        let mut at = AT;
        let read = match io.read_data_into_buffer(&mut at, &mut buf).await {
            Ok(()) => decode(&buf),
            Err(e) => Err(e.to_string()),
        };
        let entries = read.unwrap_or_else(|why| {
            log::warn!(
                "the SERIAL record in {} cannot be read ({why}); the table's counters resume from its rows alone",
                io.get_name()
            );
            BTreeMap::new()
        });
        SerialRecord { entries: parking_lot::Mutex::new(entries), ..Self::default() }
    }

    pub(super) fn set_database(&self, database: u64) {
        self.database.store(database, AtomicOrdering::Release);
    }

    fn database(&self) -> u64 {
        self.database.load(AtomicOrdering::Acquire)
    }

    /// The columns of `schema` that draw from an implicit counter.
    fn columns(&self, schema: &TableSchema) -> &[Column] {
        let database = self.database();
        if schema.defaults.is_empty() || database == 0 {
            return &[];
        }
        self.columns.get_or_init(|| {
            schema
                .fields
                .iter()
                .filter(|f| !f.is_deleted)
                .filter_map(|f| {
                    let expression = crate::core::rql::column_default::expression_for(&f.name, &schema.defaults)?;
                    let name = sequence::parse_nextval(expression)?;
                    Some(Column {
                        write_order: f.write_order,
                        column: f.name.to_string(),
                        key: sequence::counter_key(database, &name),
                        name,
                        max: match f.db_type {
                            DbType::I16 => i64::from(i16::MAX),
                            DbType::I32 => i64::from(i32::MAX),
                            _ => i64::MAX,
                        },
                    })
                })
                .collect()
        })
    }

    /// Whether the record is short of `column`'s counter, at `last`, or a
    /// `setval` has moved that since.
    fn is_behind(&self, column: &Column, last: i64) -> bool {
        let placed = sequence::times_placed(&column.key);
        match self.entries.lock().get(&column.write_order) {
            Some(e) => last > e.limit() || placed != e.placed,
            // Seeded from an empty column and not drawn from yet.
            None => last > 0,
        }
    }
}

impl<S: StorageIO> Table<S> {
    /// This table's record and the columns it is of; `None` for a table
    /// that keeps none: a shell, a partition, one with no such column.
    #[inline]
    fn serials(&self) -> Option<(&TableData<S>, &[Column])> {
        if self.schema.defaults.is_empty() {
            return None;
        }
        let d = self.data.as_ref().filter(|d| d.guard.is_none())?;
        let columns = d.ids.serials.columns(&self.schema);
        (!columns.is_empty()).then_some((d, columns))
    }

    /// Makes the record cover every value this table's counters have handed
    /// out, before the caller writes a row holding one (module docs). Before
    /// the write's ticket, under no lock of the table's.
    #[inline]
    pub(crate) async fn cover_serials(&self) -> io::Result<()> {
        let Some((d, columns)) = self.serials() else {
            return Ok(());
        };
        let behind = columns
            .iter()
            .any(|c| sequence::current_at(&c.key).is_some_and(|last| d.ids.serials.is_behind(c, last)));
        if !behind {
            return Ok(());
        }
        // Boxed: it runs once in a block of values, and every write path's
        // future would otherwise carry it.
        Box::pin(self.raise_serials()).await
    }

    async fn raise_serials(&self) -> io::Result<()> {
        let Some((d, columns)) = self.serials() else {
            return Ok(());
        };
        let record = &d.ids.serials;
        // The ticket first, here and wherever `raising` is taken: a block that
        // already keeps one on this table may be waiting for `raising`, and a
        // seal for that block, so its holder must not be waiting for the seal.
        let _ticket = gate::ticket(&self.gate, self.family()).await?;
        let _one = record.raising.lock().await;
        self.settle_serials();
        let run = run_of(record.database());
        let mut next = record.entries.lock().clone();
        let mut raised = false;
        for c in columns {
            // The mark before the counter: a `setval` between the two is
            // then found again by the next write.
            let placed = sequence::times_placed(&c.key);
            let Some(last) = sequence::current_at(&c.key) else {
                continue;
            };
            if !record.is_behind(c, last) {
                continue;
            }
            let known = next.contains_key(&c.write_order);
            let entry = next.entry(c.write_order).or_insert_with(|| Entry::new(0, run));
            entry.raise(last, c.max, run, known);
            entry.placed = placed;
            raised = true;
        }
        if !raised {
            return Ok(());
        }
        self.write_serials(d, &next).await?;
        *record.entries.lock() = next;
        Ok(())
    }

    /// Applies every `RESTART IDENTITY` whose transaction has ended: its
    /// reservation takes the old one's place, or goes. In memory: the file
    /// says the same with or without it, for as long as the transaction's
    /// outcome is known.
    fn settle_serials(&self) {
        let Some(d) = self.data.as_ref() else {
            return;
        };
        let versions = self.versions.load();
        let Some(manager) = versions.as_ref() else {
            return;
        };
        for entry in d.ids.serials.entries.lock().values_mut() {
            let Some(restart) = entry.restart else {
                continue;
            };
            if manager.unfinished(restart.tx) {
                continue;
            }
            // As recorded: the file may tell of a restart long after its
            // transaction ended, and a forgotten outcome reads as committed.
            match manager.recorded_outcome(restart.tx) {
                Ok(TxOutcome::Committed) => {
                    entry.reserved = restart.reserved;
                    entry.run = restart.run;
                }
                Ok(_) => {}
                // Either way covered: at worst a gap.
                Err(_) => entry.reserved = entry.reserved.max(restart.reserved),
            }
            entry.restart = None;
            d.ids.serials.settled.store(true, AtomicOrdering::Release);
        }
    }

    /// The value the counter of `sequence` must be seeded at or above, for
    /// what this table's column `write_order` has held. `None` without a
    /// record, and when this process wrote the record from the counter that
    /// is still there: the counter is then where it should be, and the record
    /// is up to a block past it, which would be a gap for nothing. Nor does
    /// it hold after a `setval`, which may have gone below it.
    pub(crate) fn serial_floor(&self, sequence: &str) -> Option<i64> {
        let (d, columns) = self.serials()?;
        self.settle_serials();
        let record = &d.ids.serials;
        let column = columns.iter().find(|c| c.name.eq_ignore_ascii_case(sequence))?;
        let entry = *record.entries.lock().get(&column.write_order)?;
        // Asked within the block that restarted it: the counter is where the
        // block put it, and the old reservation is for its rollback.
        if entry.restart.is_some() {
            return None;
        }
        let live = sequence::current_at(&column.key).is_some()
            && (entry.run == run_of(record.database()) || sequence::times_placed(&column.key) != 0);
        (!live).then_some(entry.reserved)
    }

    /// Whether nothing says how far one of this table's counters got: it has
    /// no record, and this process has not seeded it. So for a table an older
    /// build wrote, whose first delete or update here must look at its rows
    /// first.
    pub(crate) fn serials_unknown(&self) -> bool {
        let Some((d, columns)) = self.serials() else {
            return false;
        };
        columns.iter().any(|c| {
            sequence::current_at(&c.key).is_none()
                && !sequence::is_explicit_at(&c.key)
                && !d.ids.serials.entries.lock().contains_key(&c.write_order)
        })
    }

    /// Records that `tx` restarts `sequence` after `start` (0: at 1), durably
    /// and to take effect with `tx` (module docs). Before the counter itself
    /// is restarted (`sequence::restart`, `sequence::restart_at`), under the
    /// table's ACCESS EXCLUSIVE or with the sequence held against everybody
    /// else (`sequence_catalog::hold`).
    pub(crate) async fn restart_serial(&self, sequence: &str, start: i64, tx: TxId) -> io::Result<()> {
        let Some((d, columns)) = self.serials() else {
            return Ok(());
        };
        let Some(column) = columns.iter().find(|c| c.name.eq_ignore_ascii_case(sequence)) else {
            return Ok(());
        };
        let record = &d.ids.serials;
        let _ticket = gate::ticket(&self.gate, self.family()).await?;
        let _one = record.raising.lock().await;
        self.settle_serials();
        let run = run_of(record.database());
        let mut next = record.entries.lock().clone();
        // Drawn from, though no write recorded it (a bare `nextval`).
        if let Some(last) = sequence::current_at(&column.key).filter(|last| *last > 0) {
            let entry = next.entry(column.write_order).or_insert_with(|| Entry::new(last, run));
            // By a statement that has yet to write its row, too: it will find
            // its value covered by the restart's count.
            if entry.restart.is_none() {
                entry.reserved = entry.reserved.max(last);
            }
        } else if start > 0 {
            next.entry(column.write_order).or_insert_with(|| Entry::new(0, run));
        }
        let Some(entry) = next.get_mut(&column.write_order) else {
            return Ok(());
        };
        entry.restart = Some(Restart { tx, reserved: start, run });
        entry.step = FIRST_STEP;
        entry.placed = sequence::times_placed(&column.key);
        // Its outcome is asked for after a restart, whether or not it
        // deleted a row.
        self.note_write(tx);
        self.write_serials(d, &next).await?;
        *record.entries.lock() = next;
        Ok(())
    }

    /// The clean stop's write: each record at exactly the last value handed
    /// out, so the next run leaves no gap. Sound with statements still
    /// running: a value taken after the counters are read is above the record
    /// they were given, and its write raises that again.
    pub(crate) async fn record_serials_exact(&self) -> io::Result<()> {
        let Some((d, columns)) = self.serials() else {
            return Ok(());
        };
        self.settle_serials();
        // Asked first without a ticket: one marks the table's index snapshot
        // out of date, and most tables have nothing to write.
        if self.exact_serials(d, columns, false).is_none() {
            return Ok(());
        }
        let _ticket = gate::ticket(&self.gate, self.family()).await?;
        // A raise under way writes first, and one a later value needs waits.
        let _one = d.ids.serials.raising.lock().await;
        match self.exact_serials(d, columns, true) {
            Some(next) => self.write_serials(d, &next).await,
            None => Ok(()),
        }
    }

    /// The record with every entry at its counter, or `None` when it is so
    /// already. `apply` makes it the record in memory too, before the caller
    /// writes the file and under the lock a write asks whether it is covered
    /// under: lowered after the file, a value taken meanwhile would find the
    /// old, high record, and a restart would hand it out again.
    fn exact_serials(&self, d: &TableData<S>, columns: &[Column], apply: bool) -> Option<BTreeMap<u64, Entry>> {
        let record = &d.ids.serials;
        let database = record.database();
        let run = run_of(database);
        let mut entries = record.entries.lock();
        let mut next = entries.clone();
        let mut changed = record.settled.load(AtomicOrdering::Acquire);
        for c in columns {
            // Started again by a block that is open, or whose rollback has
            // not put the counter back yet: no place to go on from.
            if sequence::changed_by(database, &c.name).is_some() {
                continue;
            }
            let placed = sequence::times_placed(&c.key);
            let Some(last) = sequence::current_at(&c.key) else {
                continue;
            };
            match next.get_mut(&c.write_order) {
                // Its transaction has not ended: left to say both.
                Some(e) if e.restart.is_some() => {}
                Some(e) => {
                    // A counter another table seeded can be below what this
                    // one has held.
                    let ours = e.run == run
                        || placed != 0
                        || sequence::is_floored(database, &c.name, &self.schema.name);
                    if last > e.reserved || (last < e.reserved && ours) {
                        e.reserved = last;
                        e.run = run;
                        e.placed = placed;
                        changed = true;
                    }
                }
                None if last > 0 => {
                    let mut entry = Entry::new(last, run);
                    entry.placed = placed;
                    next.insert(c.write_order, entry);
                    changed = true;
                }
                None => {}
            }
        }
        if !changed {
            return None;
        }
        if apply {
            *entries = next.clone();
        }
        Some(next)
    }

    /// The highest value each of this table's counters may have handed out,
    /// by sequence: what a partitioned table made from it goes on from.
    pub(crate) fn serial_highs(&self) -> Vec<(String, i64)> {
        let Some((d, columns)) = self.serials() else {
            return Vec::new();
        };
        self.settle_serials();
        columns
            .iter()
            .filter_map(|c| {
                let stored = d.ids.serials.entries.lock().get(&c.write_order).map(Entry::limit);
                let high = match self.serial_floor(&c.name) {
                    Some(floor) => sequence::current_at(&c.key).map_or(floor, |last| last.max(floor)),
                    // The live counter is the exact one.
                    None => sequence::current_at(&c.key).or(stored)?,
                };
                (high > 0).then(|| (c.name.clone(), high))
            })
            .collect()
    }

    /// What a rewrite of this table's files must take along.
    pub(crate) fn carry_serials(&self) -> CarriedSerials {
        let Some((d, columns)) = self.serials() else {
            return CarriedSerials(Vec::new());
        };
        let entries = d.ids.serials.entries.lock();
        CarriedSerials(
            columns
                .iter()
                .filter_map(|c| entries.get(&c.write_order).map(|e| (c.column.clone(), *e)))
                .collect(),
        )
    }

    /// Records in this table's new files what the old ones held.
    pub(crate) async fn adopt_serials(&self, carried: CarriedSerials) -> io::Result<()> {
        let Some((d, columns)) = self.serials() else {
            return Ok(());
        };
        let record = &d.ids.serials;
        let _ticket = gate::ticket(&self.gate, self.family()).await?;
        let _one = record.raising.lock().await;
        let mut next = record.entries.lock().clone();
        let mut any = false;
        for (column, entry) in carried.0 {
            if let Some(c) = columns.iter().find(|c| c.column.eq_ignore_ascii_case(&column)) {
                next.insert(c.write_order, entry);
                any = true;
            }
        }
        if !any {
            return Ok(());
        }
        self.write_serials(d, &next).await?;
        *record.entries.lock() = next;
        Ok(())
    }

    /// Rewrites the record as `entries`, durably. Under a ticket and
    /// `raising`.
    async fn write_serials(&self, d: &TableData<S>, entries: &BTreeMap<u64, Entry>) -> io::Result<()> {
        let failed = |e: io::Error| {
            io::Error::new(
                e.kind(),
                format!("the SERIAL record of table \"{}\" could not be written: {e}", self.schema.name),
            )
        };
        let ids = &d.ids;
        if ids.io.get_len().await < AT {
            // No row id has been reserved yet. Written past the end, the
            // record would leave zeros where the reservation goes, and they
            // read as one: ids from 0, over a table that may hold rows.
            ids.reserve(ids.last_row_id.load(AtomicOrdering::Acquire) + ID_RESERVATION_CHUNK).await;
            if ids.io.get_len().await < AT {
                return Err(failed(io::Error::other("its row-id reservation could not be written")));
            }
        }
        let txn = ids.io.begin_txn();
        let token = ids.io.write_data_txn(txn, AT, &encode(entries)).await;
        // Every caller settles first, under `raising`, or found nothing to.
        ids.serials.settled.store(false, AtomicOrdering::Release);
        ids.io.commit_durable(token).await.map_err(failed)
    }
}

impl Table<DbStorageProvider> {
    /// [`Table::record_serials_exact`] where nothing can be waited for: the
    /// catalogue is being dropped (`DatabaseCatalog`'s `Drop`). A logged file
    /// is written without waiting. Any other storage, and a table somebody is
    /// writing to, keeps its reservation: a gap, never a value twice.
    pub(crate) fn record_serials_at_drop(&self) -> io::Result<()> {
        let logged = |(d, _): (&TableData<DbStorageProvider>, &[Column])| {
            matches!(&*d.ids.io, DbStorageProvider::File(file) if file.defers_in_place_writes())
        };
        if !self.serials().is_some_and(logged) {
            return Ok(());
        }
        let recorded = tokio::task::unconstrained(self.record_serials_exact());
        futures::FutureExt::now_or_never(recorded)
            .unwrap_or_else(|| Err(io::Error::other("the table is being written to")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plain(entries: &BTreeMap<u64, Entry>) -> Vec<(u64, i64, u64, Option<Restart>)> {
        entries.iter().map(|(w, e)| (*w, e.reserved, e.run, e.restart)).collect()
    }

    #[test]
    fn the_record_round_trips_and_refuses_damage() {
        let mut e = BTreeMap::new();
        assert!(decode(&encode(&e)).unwrap().is_empty());
        assert!(decode(&[]).unwrap().is_empty());
        assert!(decode(&[0u8; 64]).unwrap().is_empty(), "space never written is no record");
        e.insert(0, Entry::new(2000, 7));
        let mut restarted = Entry::new(i64::MAX - 3, u64::MAX);
        restarted.restart = Some(Restart { tx: 99, reserved: -1, run: 3 });
        e.insert(u64::MAX, restarted);
        let buf = encode(&e);
        assert_eq!(buf.len(), LEAST_LEN);
        assert_eq!(plain(&decode(&buf).unwrap()), plain(&e));
        for i in 0..HEADER_LEN + 4 + 2 * ENTRY_LEN {
            let mut bad = buf.clone();
            bad[i] ^= 0x40;
            assert!(decode(&bad).is_err(), "byte {i} flipped and the record read");
        }
        assert!(decode(&buf[..40]).is_err());
        // More columns than the least length holds, and back to fewer over
        // the longer record's tail.
        for w in 0..40 {
            e.insert(w, Entry::new(w as i64, 1));
        }
        let long = encode(&e);
        assert!(long.len() > LEAST_LEN);
        assert_eq!(decode(&long).unwrap().len(), 41);
        let mut over = long.clone();
        over[..buf.len()].copy_from_slice(&buf);
        assert_eq!(decode(&over).unwrap().len(), 2);
    }

    /// A raise reserves more each time up to its most, as much as a loader's
    /// statement took, and never past what the column can hold.
    #[test]
    fn a_raise_reserves_a_growing_block() {
        let mut e = Entry::new(0, 1);
        e.raise(1, i64::MAX, 2, false);
        assert_eq!((e.reserved, e.run), (1 + FIRST_STEP, 2));
        for _ in 0..12 {
            let last = e.reserved + 1;
            e.raise(last, i64::MAX, 2, true);
            assert!(e.reserved - last <= MOST_STEP);
        }
        let last = e.reserved + 1;
        e.raise(last, i64::MAX, 2, true);
        assert_eq!(e.reserved, last + MOST_STEP);
        let last = e.reserved + 5000;
        e.raise(last, i64::MAX, 2, true);
        assert_eq!(e.reserved, last + 5000);
        // A record begun over an older build's rows says nothing of how many
        // a statement takes.
        let mut e = Entry::new(0, 1);
        e.raise(1_000_000, i64::MAX, 2, false);
        assert_eq!(e.reserved, 1_000_000 + FIRST_STEP);

        let small = i64::from(i16::MAX);
        let mut e = Entry::new(0, 1);
        e.raise(small - 3, small, 1, true);
        assert_eq!(e.reserved, small);
        e.raise(small + 1, small, 1, true);
        assert_eq!(e.reserved, small + 1);
    }

    /// While a restart is pending the counter is covered by the restart's own
    /// reservation, and the old one stays for a rollback.
    #[test]
    fn a_pending_restart_keeps_both_reservations() {
        let mut e = Entry::new(500, 1);
        e.restart = Some(Restart { tx: 9, reserved: 0, run: 2 });
        assert_eq!(e.limit(), 0);
        e.raise(1, i64::MAX, 2, true);
        assert_eq!((e.reserved, e.run), (500, 1));
        assert_eq!(e.limit(), 1 + FIRST_STEP);
    }
}

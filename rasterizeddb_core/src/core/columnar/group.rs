//! Row groups and the manifest records that describe them (plan §3.2).
//!
//! A row group is up to [`GROUP_ROWS`] rows, one column chunk per column,
//! written back to back into the segment file and never changed after.
//! Everything needed to find, prune and check a group lives in its manifest
//! record, so planning reads no segment bytes:
//!
//! - `ADD` (kind 1): group id, segment offset and length, rows, the
//!   transaction that created it, and per column the chunk's place,
//!   encoding and stats.
//! - `DROP` (kind 2): group id and the transaction that removed it (a
//!   compaction or a DROP of the data). A group is visible to a snapshot
//!   that sees its creator and does not see its dropper.
//! - `CHANGED` (kind 3): group id. Some of its rows were deleted or updated
//!   since it was frozen, or were dead when it was: the table's pointer file
//!   says which (`super::store::Changes`).
//! - `MARKS` (kind 4): group id, a transaction, and the rows of the group it
//!   deleted ([`super::marks`]). Only a column-only table has them, and only
//!   once some of a group's rows were deleted; a server before 1.2.10
//!   refuses a table with such a record.
//! - `FILL` (kind 5): a schema field's write order, a transaction, and the
//!   value the rows of every group written without that field have in it
//!   ([`Fill`]). Only a column-only table has them, and only once a column
//!   was added with a `DEFAULT` to the rows it had; a server before 1.2.10
//!   refuses a table with such a record.
//!
//! Records are framed by [`crate::core::framed_log`] (length, CRC, torn-tail
//! rule), one append-only file per table.

use std::collections::HashMap;

use super::chunk::{self, Column, Encoding, Stats};
use super::marks::{self, Marks, Rows};
use super::types::Class;
use crate::core::framed_log::{self, Format};

/// Rows per row group: 60 vectors of 2,048.
pub const GROUP_ROWS: usize = 122_880;

/// The fewest rows `analytics.row_group_rows` may ask a group to end at.
pub const GROUP_ROWS_LEAST: usize = 1024;

/// 0: not read yet.
static ROWS_MOST: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The rows a new row group ends at: [`GROUP_ROWS`], or fewer where memory
/// is short (`analytics.row_group_rows`, `RDB_COLUMNAR_GROUP_ROWS` at
/// start): a group is built whole in memory before it is written. Groups
/// already written are read whatever they hold.
pub fn rows_most() -> usize {
    use std::sync::atomic::Ordering::Relaxed;
    match ROWS_MOST.load(Relaxed) {
        0 => {
            let n = std::env::var("RDB_COLUMNAR_GROUP_ROWS").ok().and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(GROUP_ROWS);
            set_rows_most(n)
        }
        n => n,
    }
}

/// Sets [`rows_most`], kept within what a group may hold; what it is now.
pub fn set_rows_most(rows: usize) -> usize {
    let n = rows.clamp(GROUP_ROWS_LEAST, GROUP_ROWS);
    ROWS_MOST.store(n, std::sync::atomic::Ordering::Relaxed);
    n
}
/// A group is cut early past this many encoded bytes, so wide text does not
/// make huge groups (plan §6 idea 11).
pub const GROUP_BYTES: usize = 64 << 20;

pub const KIND_ADD: u8 = 1;
pub const KIND_DROP: u8 = 2;
pub const KIND_CHANGED: u8 = 3;
pub const KIND_MARKS: u8 = 4;
pub const KIND_FILL: u8 = 5;
pub const LAYOUT: u8 = 1;

pub const FORMAT: Format = Format {
    name: "columnar manifest",
    max_record_len: 16 << 20,
    layout: LAYOUT,
    known_kind: |k| matches!(k, KIND_ADD | KIND_DROP | KIND_CHANGED | KIND_MARKS | KIND_FILL),
};

#[derive(Clone, Debug, PartialEq)]
pub struct ChunkMeta {
    /// Offset of the chunk from the group's start, and its length.
    pub offset: u32,
    pub len: u32,
    pub encoding: Encoding,
    pub stats: Stats,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GroupMeta {
    /// What the group's records in the manifest call it now.
    pub id: u64,
    /// What this process calls it: the id it had when it was added, or when
    /// the table was opened. It stays when the group's records are written
    /// again under another id, and only a group made of others has a new one.
    /// Not on disk.
    pub addr: u64,
    pub seg_offset: u64,
    pub seg_len: u64,
    pub rows: u32,
    pub created_tx: u64,
    /// The transaction that dropped the group, once one did.
    pub dropped_tx: Option<u64>,
    /// The table's pointer-file slots the group was frozen from:
    /// `first_slot .. first_slot + slots`. Every live row in that range is
    /// in the group, in slot order; the rows past the last group's range are
    /// the table's unfrozen tail.
    pub first_slot: u64,
    ///
    /// Row `i` is slot `first_slot + i`'s. A slot that held no live row when
    /// the group was frozen has a row all the same, whose values mean
    /// nothing, and the group is then `changed`.
    pub slots: u64,
    /// Whether some rows are not the group's to give any more.
    pub changed: bool,
    /// Per column, the schema field's write order it holds, so an ALTER of
    /// the table never misreads an older group.
    pub fields: Vec<u64>,
    pub columns: Vec<ChunkMeta>,
    /// The chunks of the columns the group was written without and has a
    /// value for all the same ([`Fill`]), as if they lay behind its bytes:
    /// `fields` and `columns` name them last, from offset `seg_len` on. Not
    /// on disk.
    pub tail: Option<std::sync::Arc<Vec<u8>>>,
}

/// What the rows of the groups written without schema field `field` have in
/// it: said by transaction `tx`, which added the column. The last one of a
/// field whose transaction did not come to nothing holds.
#[derive(Clone, Debug, PartialEq)]
pub struct Fill {
    pub field: u64,
    pub tx: u64,
    /// The value, as the chunk of one row; `None` for NULL.
    pub chunk: Option<Vec<u8>>,
}

impl GroupMeta {
    /// One past the last slot the group covers.
    pub fn end_slot(&self) -> u64 {
        self.first_slot + self.slots
    }

    /// How many of `columns` are in the segment file: all but the `tail`'s.
    pub fn stored(&self) -> usize {
        match &self.tail {
            None => self.columns.len(),
            Some(_) => self.columns.iter().take_while(|c| u64::from(c.offset) < self.seg_len).count(),
        }
    }

    /// The chunk of column `c` when it is the `tail`'s.
    pub fn tail_chunk(&self, c: &ChunkMeta) -> Option<&[u8]> {
        let tail = self.tail.as_ref()?;
        let at = u64::from(c.offset).checked_sub(self.seg_len)? as usize;
        tail.get(at..at.checked_add(c.len as usize)?)
    }
}

/// Encodes one group's columns. Returns the segment bytes and each chunk's meta.
pub fn encode_group(classes: &[Class], cols: &[Column]) -> Result<(Vec<u8>, Vec<ChunkMeta>), String> {
    if classes.len() != cols.len() {
        return Err(format!("{} columns for {} classes", cols.len(), classes.len()));
    }
    let rows = cols.first().map_or(0, |c| c.rows);
    let mut bytes = Vec::new();
    let mut metas = Vec::with_capacity(cols.len());
    for (class, col) in classes.iter().zip(cols) {
        if col.rows != rows {
            return Err("columns of one group differ in length".into());
        }
        let enc = chunk::encode(*class, col)?;
        let offset = u32::try_from(bytes.len()).map_err(|_| "row group over 4 GiB")?;
        metas.push(ChunkMeta { offset, len: enc.bytes.len() as u32, encoding: enc.encoding, stats: enc.stats });
        bytes.extend_from_slice(&enc.bytes);
    }
    Ok((bytes, metas))
}

/// Decodes one column of a group from the group's segment bytes.
pub fn decode_column(group: &[u8], meta: &ChunkMeta) -> Result<Column, String> {
    let start = meta.offset as usize;
    let end = start.checked_add(meta.len as usize).filter(|&e| e <= group.len()).ok_or("chunk lies outside its row group")?;
    chunk::decode(&group[start..end])
}

// ---------------------------------------------------------------- records

fn put_u64(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}
fn put_u32(b: &mut Vec<u8>, v: u32) {
    b.extend_from_slice(&v.to_le_bytes());
}

pub fn add_record(g: &GroupMeta) -> Result<Vec<u8>, String> {
    let mut b = framed_log::begin(KIND_ADD, LAYOUT);
    put_u64(&mut b, g.id);
    put_u64(&mut b, g.seg_offset);
    put_u64(&mut b, g.seg_len);
    put_u32(&mut b, g.rows);
    put_u64(&mut b, g.created_tx);
    put_u64(&mut b, g.first_slot);
    put_u64(&mut b, g.slots);
    if g.fields.len() != g.columns.len() {
        return Err(format!("{} field ids for {} columns", g.fields.len(), g.columns.len()));
    }
    let stored = g.stored();
    b.extend_from_slice(&(stored as u16).to_le_bytes());
    for (c, field) in g.columns.iter().zip(&g.fields).take(stored) {
        put_u64(&mut b, *field);
        put_u32(&mut b, c.offset);
        put_u32(&mut b, c.len);
        b.push(c.encoding as u8);
        put_u32(&mut b, c.stats.nulls);
        put_u32(&mut b, c.stats.distinct.unwrap_or(u32::MAX));
        match (&c.stats.int_range, &c.stats.byte_range) {
            (Some((lo, hi)), _) => {
                b.push(1);
                b.extend_from_slice(&lo.to_le_bytes());
                b.extend_from_slice(&hi.to_le_bytes());
            }
            (None, Some((lo, hi))) => {
                b.push(2);
                b.push(lo.len() as u8);
                b.extend_from_slice(lo);
                b.push(hi.len() as u8);
                b.extend_from_slice(hi);
            }
            (None, None) => b.push(0),
        }
    }
    framed_log::finish(&FORMAT, b).map_err(|n| format!("manifest record of {n} bytes"))
}

pub fn drop_record(id: u64, tx: u64) -> Vec<u8> {
    let mut b = framed_log::begin(KIND_DROP, LAYOUT);
    put_u64(&mut b, id);
    put_u64(&mut b, tx);
    framed_log::finish(&FORMAT, b).expect("fixed size")
}

pub fn changed_record(id: u64) -> Vec<u8> {
    let mut b = framed_log::begin(KIND_CHANGED, LAYOUT);
    put_u64(&mut b, id);
    framed_log::finish(&FORMAT, b).expect("fixed size")
}

/// The rows `rows` of group `id`, which has `of`, deleted by `tx`.
pub fn marks_record(id: u64, tx: u64, rows: &Rows, of: u32) -> Vec<u8> {
    let mut b = framed_log::begin(KIND_MARKS, LAYOUT);
    put_u64(&mut b, id);
    put_u64(&mut b, tx);
    marks::encode(rows, of, &mut b);
    framed_log::finish(&FORMAT, b).expect("a bit a row at most")
}

/// What a [`KIND_FILL`] record says after its field and transaction.
const FILL_NULL: u8 = 0;
const FILL_VALUE: u8 = 1;
/// That transaction's word on the field no longer counts.
const FILL_WITHDRAWN: u8 = 2;

pub fn fill_record(fill: &Fill) -> Result<Vec<u8>, String> {
    let mut b = framed_log::begin(KIND_FILL, LAYOUT);
    put_u64(&mut b, fill.field);
    put_u64(&mut b, fill.tx);
    match &fill.chunk {
        None => b.push(FILL_NULL),
        Some(chunk) => {
            b.push(FILL_VALUE);
            b.extend_from_slice(chunk);
        }
    }
    framed_log::finish(&FORMAT, b).map_err(|n| format!("manifest record of {n} bytes"))
}

/// What `tx`, which came to nothing, said of field `field` is not so.
pub fn withdrawn_record(field: u64, tx: u64) -> Vec<u8> {
    let mut b = framed_log::begin(KIND_FILL, LAYOUT);
    put_u64(&mut b, field);
    put_u64(&mut b, tx);
    b.push(FILL_WITHDRAWN);
    framed_log::finish(&FORMAT, b).expect("fixed size")
}

/// The records that say of group `g` all there is to say: that it is there,
/// changed, dropped (as `dropped_tx` tells) and what `marks` has of it.
pub fn whole_records(g: &GroupMeta, marks: Option<&Marks>) -> Result<Vec<u8>, String> {
    let mut b = add_record(g)?;
    if g.changed {
        b.extend(changed_record(g.id));
    }
    if let Some(by) = g.dropped_tx {
        b.extend(drop_record(g.id, by));
    }
    for (tx, rows) in marks.map_or(&[][..], Marks::sets) {
        b.extend(marks_record(g.id, *tx, rows, g.rows));
    }
    Ok(b)
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.0.len() < n {
            return Err("manifest record ends early".into());
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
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
}

/// What a manifest says, replayed in order.
#[derive(Clone, Debug, Default)]
pub struct Manifest {
    /// Every group ever added, by id, with its drop when it has one.
    pub groups: Vec<GroupMeta>,
    /// The rows deleted from them, by group id; not of a group that is
    /// dropped for good.
    pub marks: HashMap<u64, Marks>,
    /// What the groups written without a field have in it, oldest first.
    pub fills: Vec<Fill>,
    /// Whether it has a record a server before 1.2.10 does not read (of
    /// deleted rows, or a [`Fill`]), one that still says something or not.
    pub marked: bool,
    /// Bytes of intact records; a torn tail after it is cut before appending.
    pub valid_len: usize,
}

impl Manifest {
    pub fn next_id(&self) -> u64 {
        self.groups.iter().map(|g| g.id + 1).max().unwrap_or(1)
    }

    /// End of the last live group's bytes in the segment file: where the next
    /// one goes, once no query reads a dropped one's.
    pub fn segment_end(&self) -> u64 {
        self.live().map(|g| g.seg_offset + g.seg_len).max().unwrap_or(0)
    }

    /// The first pointer-file slot no live group covers: where the unfrozen
    /// tail starts.
    pub fn frozen_slots(&self) -> u64 {
        self.groups.iter().filter(|g| g.dropped_tx.is_none()).map(GroupMeta::end_slot).max().unwrap_or(0)
    }

    /// The groups no transaction has dropped, in slot order.
    pub fn live(&self) -> impl Iterator<Item = &GroupMeta> {
        let mut live: Vec<&GroupMeta> = self.groups.iter().filter(|g| g.dropped_tx.is_none()).collect();
        live.sort_by_key(|g| g.first_slot);
        live.into_iter()
    }

    /// Replays a manifest file's bytes. A torn tail (a crash mid-append) is
    /// dropped; damage followed by an intact record is refused.
    pub fn replay(bytes: &[u8]) -> Result<Manifest, String> {
        let mut groups: Vec<GroupMeta> = Vec::new();
        let mut marks: HashMap<u64, Marks> = HashMap::new();
        let mut fills: Vec<Fill> = Vec::new();
        let mut marked = false;
        // Where each id is in `groups`: a record names a group, and a table
        // that lives long has many of both.
        let mut at: HashMap<u64, usize> = HashMap::new();
        let end = framed_log::scan(&FORMAT, bytes, |_, kind, payload| {
            let mut c = Cursor(payload);
            if c.u8()? != LAYOUT {
                return Err("unknown manifest record layout".into());
            }
            match kind {
                KIND_ADD => {
                    let id = c.u64()?;
                    let seg_offset = c.u64()?;
                    let seg_len = c.u64()?;
                    let rows = c.u32()?;
                    let created_tx = c.u64()?;
                    let first_slot = c.u64()?;
                    let slots = c.u64()?;
                    let n = u16::from_le_bytes(c.take(2)?.try_into().unwrap()) as usize;
                    let mut columns = Vec::with_capacity(n);
                    let mut fields = Vec::with_capacity(n);
                    for _ in 0..n {
                        fields.push(c.u64()?);
                        let offset = c.u32()?;
                        let len = c.u32()?;
                        let encoding = Encoding::from_u8(c.u8()?)?;
                        let nulls = c.u32()?;
                        let distinct = Some(c.u32()?).filter(|d| *d != u32::MAX);
                        let mut stats = Stats { nulls, distinct, ..Default::default() };
                        match c.u8()? {
                            0 => {}
                            1 => stats.int_range = Some((c.i128()?, c.i128()?)),
                            2 => {
                                let l = c.u8()? as usize;
                                let lo = c.take(l)?.to_vec();
                                let l = c.u8()? as usize;
                                let hi = c.take(l)?.to_vec();
                                stats.byte_range = Some((lo, hi));
                            }
                            k => return Err(format!("unknown stats kind {k}")),
                        }
                        columns.push(ChunkMeta { offset, len, encoding, stats });
                    }
                    if at.insert(id, groups.len()).is_some() {
                        return Err(format!("row group {id} added twice"));
                    }
                    groups.push(GroupMeta {
                        id,
                        addr: id,
                        seg_offset,
                        seg_len,
                        rows,
                        created_tx,
                        dropped_tx: None,
                        first_slot,
                        slots,
                        changed: false,
                        fields,
                        columns,
                        tail: None,
                    });
                }
                KIND_CHANGED => {
                    let id = c.u64()?;
                    let k = *at.get(&id).ok_or_else(|| format!("change of unknown row group {id}"))?;
                    groups[k].changed = true;
                }
                KIND_DROP => {
                    let id = c.u64()?;
                    let tx = c.u64()?;
                    let k = *at.get(&id).ok_or_else(|| format!("drop of unknown row group {id}"))?;
                    groups[k].dropped_tx = Some(tx);
                    if tx == crate::core::mvcc::transaction::NO_TX {
                        marks.remove(&id);
                    }
                }
                KIND_MARKS => {
                    marked = true;
                    let id = c.u64()?;
                    let tx = c.u64()?;
                    let k = *at.get(&id).ok_or_else(|| format!("deleted rows of unknown row group {id}"))?;
                    if tx == crate::core::mvcc::transaction::NO_TX {
                        return Err(format!("deleted rows of row group {id} name no transaction"));
                    }
                    let of = groups[k].rows;
                    let rows = marks::decode(c.0, of).map_err(|e| format!("row group {id}: {e}"))?;
                    if groups[k].dropped_tx != Some(crate::core::mvcc::transaction::NO_TX) {
                        marks.entry(id).or_default().add(tx, rows, of);
                    }
                }
                KIND_FILL => {
                    marked = true;
                    let field = c.u64()?;
                    let tx = c.u64()?;
                    let chunk = match c.u8()? {
                        FILL_NULL => None,
                        FILL_VALUE => {
                            // (Checked here, where it is read once.)
                            chunk::spread(c.0, 1).map_err(|e| format!("the value of added column {field}: {e}"))?;
                            Some(c.0.to_vec())
                        }
                        FILL_WITHDRAWN => {
                            fills.retain(|f| (f.field, f.tx) != (field, tx));
                            return Ok(());
                        }
                        k => return Err(format!("unknown value {k} of added column {field}")),
                    };
                    fills.push(Fill { field, tx, chunk });
                }
                k => return Err(format!("unknown manifest record kind {k}")),
            }
            Ok(())
        })?;
        Ok(Manifest { groups, marks, fills, marked, valid_len: end.valid_len })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::columnar::chunk::ColumnBuilder;

    #[test]
    fn group_and_manifest_round_trip() {
        let classes = [Class::Int { width: 8, signed: true, big_endian: false }, Class::Var];
        let mut a = ColumnBuilder::new(classes[0], 100);
        let mut b = ColumnBuilder::new(classes[1], 100);
        for i in 0..100i64 {
            a.push(Some(&i.to_le_bytes())).unwrap();
            b.push(if i % 10 == 0 { None } else { Some(b"text".as_slice()) }).unwrap();
        }
        let cols = [a.finish(), b.finish()];
        let (bytes, metas) = encode_group(&classes, &cols).unwrap();
        for (m, c) in metas.iter().zip(&cols) {
            assert_eq!(&decode_column(&bytes, m).unwrap(), c);
        }
        let g = GroupMeta {
            id: 1,
            addr: 1,
            seg_offset: 0,
            seg_len: bytes.len() as u64,
            rows: 100,
            created_tx: 42,
            dropped_tx: None,
            first_slot: 0,
            slots: 100,
            changed: false,
            fields: vec![3, 7],
            columns: metas,
            tail: None,
        };
        let mut log = add_record(&g).unwrap();
        log.extend(drop_record(1, 50));
        let mut g2 = g.clone();
        g2.id = 2;
        g2.addr = 2;
        log.extend(add_record(&g2).unwrap());
        log.extend(changed_record(2));
        g2.changed = true;
        let full = log.len();
        log.extend_from_slice(&[7, 0, 0]); // torn tail
        let m = Manifest::replay(&log).unwrap();
        assert_eq!(m.valid_len, full);
        assert_eq!(m.groups.len(), 2);
        assert_eq!(m.groups[0].dropped_tx, Some(50));
        assert_eq!(m.groups[1], g2);
        assert_eq!(m.next_id(), 3);
        assert_eq!(m.groups[0].columns[0].stats.int_range, Some((0, 99)));
        assert_eq!(m.groups[1].fields, vec![3, 7]);
        // Group 1 is dropped: only group 2 counts toward the frozen slots.
        assert_eq!(m.frozen_slots(), 100);
        assert_eq!(m.live().count(), 1);
    }

    fn group(id: u64, rows: u32) -> GroupMeta {
        GroupMeta {
            id,
            addr: id,
            seg_offset: 0,
            seg_len: 0,
            rows,
            created_tx: 7,
            dropped_tx: None,
            first_slot: id,
            slots: rows as u64,
            changed: false,
            fields: Vec::new(),
            columns: Vec::new(),
            tail: None,
        }
    }

    /// A record of deleted rows is read back; cut anywhere it is a torn end,
    /// and with a good record behind it, damage.
    #[test]
    fn deleted_rows_round_trip_and_damage_is_refused() {
        let add = add_record(&group(3, 1000)).unwrap();
        let rows = |r: &[u32]| Rows::new(r.to_vec(), 1000);
        let mut log = add.clone();
        log.extend(marks_record(3, 9, &rows(&[1, 5]), 1000));
        log.extend(marks_record(3, 11, &rows(&[7]), 1000));
        let before = log.len();
        log.extend(marks_record(3, 9, &rows(&[6, 999]), 1000));
        let m = Manifest::replay(&log).unwrap();
        let mut want = Marks::default();
        want.add(9, rows(&[1, 5, 6, 999]), 1000);
        want.add(11, rows(&[7]), 1000);
        assert_eq!(m.marks[&3], want);
        for cut in before..log.len() {
            assert_eq!(Manifest::replay(&log[..cut]).unwrap().valid_len, before, "{cut}");
            if cut > before {
                let mut damaged = log[..cut].to_vec();
                damaged.extend(changed_record(3));
                assert!(Manifest::replay(&damaged).is_err(), "{cut}");
            }
        }
        // The records of a group written whole say the same of it.
        let mut g = m.groups[0].clone();
        g.dropped_tx = Some(12);
        let again = Manifest::replay(&whole_records(&g, m.marks.get(&3)).unwrap()).unwrap();
        assert_eq!((&again.groups[0], &again.marks[&3]), (&g, &want));
        // Dropped for good: nothing is kept of them, before or after.
        let mut gone = log.clone();
        gone.extend(drop_record(3, 0));
        gone.extend(marks_record(3, 15, &rows(&[8]), 1000));
        assert!(Manifest::replay(&gone).unwrap().marks.is_empty());
        for bad in [marks_record(4, 9, &rows(&[1]), 1000), marks_record(3, 0, &rows(&[1]), 1000), marks_record(3, 9, &Rows::List(vec![1000]), 2000)] {
            let mut log = add.clone();
            log.extend(bad);
            assert!(Manifest::replay(&log).is_err());
        }
    }

    /// What an added column has in older groups is read back, and is not
    /// written as if the groups had it; withdrawn, it is gone.
    #[test]
    fn what_an_added_column_has_round_trips() {
        let int = Class::Int { width: 4, signed: true, big_endian: false };
        let mut b = ColumnBuilder::new(int, 1);
        b.push(Some(&5i32.to_le_bytes())).unwrap();
        let one = chunk::encode(int, &b.finish()).unwrap().bytes;
        let fills = [
            Fill { field: 4, tx: 9, chunk: Some(one.clone()) },
            Fill { field: 4, tx: 11, chunk: None },
            Fill { field: 6, tx: 11, chunk: Some(one.clone()) },
        ];
        let mut log: Vec<u8> = fills.iter().flat_map(|f| fill_record(f).unwrap()).collect();
        let m = Manifest::replay(&log).unwrap();
        assert_eq!(m.fills, fills);
        assert!(m.marked);
        log.extend(withdrawn_record(4, 11));
        assert_eq!(Manifest::replay(&log).unwrap().fills, [fills[0].clone(), fills[2].clone()]);
        // One whose value is no value is refused.
        let bad = Fill { field: 4, tx: 9, chunk: Some(one[..one.len() - 1].to_vec()) };
        assert!(Manifest::replay(&fill_record(&bad).unwrap()).is_err());

        let mut a = ColumnBuilder::new(int, 3);
        (0..3i32).for_each(|i| a.push(Some(&i.to_le_bytes())).unwrap());
        let (bytes, columns) = encode_group(&[int], &[a.finish()]).unwrap();
        let mut g = GroupMeta { seg_len: bytes.len() as u64, fields: vec![0], columns, ..group(1, 3) };
        let without = add_record(&g).unwrap();
        let more = chunk::spread(&one, 3).unwrap();
        g.fields.push(4);
        g.columns.push(ChunkMeta { offset: g.seg_len as u32, len: more.bytes.len() as u32, encoding: more.encoding, stats: more.stats });
        g.tail = Some(std::sync::Arc::new(more.bytes.clone()));
        assert_eq!((g.stored(), g.tail_chunk(&g.columns[1])), (1, Some(&more.bytes[..])));
        assert!(g.tail_chunk(&g.columns[0]).is_none());
        assert_eq!(add_record(&g).unwrap(), without);
    }

    /// Reading a manifest takes time in proportion to its records.
    #[test]
    fn many_records_are_read_in_time() {
        let mut log = Vec::new();
        for id in 1..=50_000u64 {
            log.extend(add_record(&group(id, 10)).unwrap());
            log.extend(drop_record(id, if id % 100 == 0 { 9 } else { 0 }));
        }
        let begun = std::time::Instant::now();
        let m = Manifest::replay(&log).unwrap();
        assert_eq!(m.groups.len(), 50_000);
        assert_eq!(m.groups.iter().filter(|g| g.dropped_tx == Some(9)).count(), 500);
        assert!(begun.elapsed() < std::time::Duration::from_secs(5), "{:?}", begun.elapsed());
    }
}

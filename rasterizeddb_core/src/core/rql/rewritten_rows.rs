//! The row versions an `ALTER TABLE` writes again, held as bytes.
//!
//! Every version is read before the first is written: the old files are
//! given up in between. Taken apart, a version of three numbers takes some
//! 800 bytes, each value beside its column's name; packed here, a hundred.

use super::executor::RewrittenVersion;
use crate::core::db_type::DbType;
use crate::core::large_memory::Growth;
use crate::memory_pool::MEMORY_POOL;

/// The bytes one list of versions holds, about: what is written is let go of
/// list by list.
const CHUNK: usize = 1 << 20;
/// And the first one, for a table of few rows.
const FIRST_CHUNK: usize = 8 << 10;

/// Versions in the order they were read.
pub(super) struct RewrittenVersions {
    /// Of each version its stamps and how many values it has, then per value
    /// its column's place in `names`, its type's in `types`, its length and
    /// its bytes.
    chunks: Vec<Vec<u8>>,
    names: Vec<String>,
    types: Vec<DbType>,
    /// Deleters that have not ended: the statement's own transaction, which
    /// may yet roll back and bring its rows back.
    undecided: Vec<u64>,
    /// Columns whose new values a partial key is over, or its predicate
    /// reads: it is asked of the rows as they are written
    /// (`set_expression::Judged`), where the predicate can be read.
    pub(super) judged_again: Vec<String>,
    held: u64,
    room: Growth,
}

impl Default for RewrittenVersions {
    fn default() -> Self {
        // (A peer's schema change is written here too: it has no statement.)
        Self { chunks: Vec::new(), names: Vec::new(), types: Vec::new(), undecided: Vec::new(), judged_again: Vec::new(), held: 0, room: Growth::in_engine() }
    }
}

fn number<const N: usize>(bytes: &[u8], at: &mut usize) -> [u8; N] {
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes[*at..*at + N]);
    *at += N;
    out
}

/// The version at `at` of `chunk`, and `at` moved past it.
fn unpack(names: &[String], types: &[DbType], chunk: &[u8], at: &mut usize) -> RewrittenVersion {
    let xmin = u64::from_le_bytes(number(chunk, at));
    let xmax = u64::from_le_bytes(number(chunk, at));
    let count = u32::from_le_bytes(number(chunk, at)) as usize;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let name = u32::from_le_bytes(number(chunk, at)) as usize;
        let db_type = u32::from_le_bytes(number(chunk, at)) as usize;
        let len = u64::from_le_bytes(number(chunk, at)) as usize;
        let mut block = MEMORY_POOL.acquire(len);
        if len > 0 {
            block.into_slice_mut().copy_from_slice(&chunk[*at..*at + len]);
        }
        *at += len;
        values.push((names[name].clone(), block, types[db_type].clone()));
    }
    RewrittenVersion { xmin, xmax, values }
}

/// The place of `item` in `list`, looked for at `guess` first.
fn place<T: PartialEq + Clone>(list: &mut Vec<T>, item: &T, guess: usize) -> u32 {
    let at = match list.get(guess) {
        Some(found) if found == item => guess,
        _ => list.iter().position(|i| i == item).unwrap_or_else(|| {
            list.push(item.clone());
            list.len() - 1
        }),
    };
    at as u32
}

impl RewrittenVersions {
    /// Adds a version; `53200` when the server has no room to keep it.
    pub(super) fn push(&mut self, version: RewrittenVersion) -> Result<(), String> {
        let size = 20 + version.values.iter().map(|(_, block, _)| 16 + block.into_slice().len()).sum::<usize>();
        if self.chunks.last().is_none_or(|c| c.capacity() - c.len() < size) {
            // (A small table's list is small.)
            let capacity = (self.held as usize).clamp(FIRST_CHUNK, CHUNK).max(size);
            self.held += capacity as u64;
            self.room.reach(self.held)?;
            self.chunks.push(Vec::with_capacity(capacity));
        }
        let Self { chunks, names, types, .. } = self;
        let Some(out) = chunks.last_mut() else { return Ok(()) };
        out.extend_from_slice(&version.xmin.to_le_bytes());
        out.extend_from_slice(&version.xmax.to_le_bytes());
        out.extend_from_slice(&(version.values.len() as u32).to_le_bytes());
        for (guess, (name, block, db_type)) in version.values.iter().enumerate() {
            let bytes = block.into_slice();
            out.extend_from_slice(&place(names, name, guess).to_le_bytes());
            out.extend_from_slice(&place(types, db_type, 0).to_le_bytes());
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        Ok(())
    }

    /// Notes that `deleter`, of a version in here, has not ended.
    pub(super) fn undecided(&mut self, deleter: u64) {
        if !self.undecided.contains(&deleter) {
            self.undecided.push(deleter);
        }
    }

    /// Adds the versions of `other`.
    pub(super) fn append(&mut self, other: Self) -> Result<(), String> {
        for deleter in &other.undecided {
            self.undecided(*deleter);
        }
        for version in other {
            self.push(version)?;
        }
        Ok(())
    }

    /// Changes every version, in their order. A deleted one that `change`
    /// fails for is left out, as PostgreSQL's rewrite leaves it out: the
    /// statement is of the rows there are, and how many deleted ones a table
    /// still has differs from node to node. One whose deleter has not ended
    /// may come back, and fails the statement as any row does.
    pub(super) fn change(&mut self, mut change: impl FnMut(&mut RewrittenVersion) -> Result<(), String>) -> Result<(), String> {
        self.held = 0;
        for chunk in std::mem::take(&mut self.chunks) {
            crate::core::cancel::go_on()?;
            let mut at = 0;
            while at < chunk.len() {
                crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
                let mut version = unpack(&self.names, &self.types, &chunk, &mut at);
                match change(&mut version) {
                    Ok(()) => self.push(version)?,
                    Err(_) if version.xmax != crate::core::mvcc::transaction::NO_TX && !self.undecided.contains(&version.xmax) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }

    /// Every version, taken apart as it is asked for.
    pub(super) fn iter(&self) -> impl Iterator<Item = RewrittenVersion> {
        self.chunks.iter().flat_map(move |chunk| {
            let mut at = 0;
            std::iter::from_fn(move || (at < chunk.len()).then(|| unpack(&self.names, &self.types, chunk, &mut at)))
        })
    }
}

/// [`RewrittenVersions`] let go of as they are read.
pub(super) struct IntoVersions {
    left: std::vec::IntoIter<Vec<u8>>,
    chunk: Vec<u8>,
    at: usize,
    names: Vec<String>,
    types: Vec<DbType>,
    _room: Growth,
}

impl IntoIterator for RewrittenVersions {
    type Item = RewrittenVersion;
    type IntoIter = IntoVersions;

    fn into_iter(self) -> IntoVersions {
        IntoVersions { left: self.chunks.into_iter(), chunk: Vec::new(), at: 0, names: self.names, types: self.types, _room: self.room }
    }
}

impl Iterator for IntoVersions {
    type Item = RewrittenVersion;

    fn next(&mut self) -> Option<RewrittenVersion> {
        while self.at >= self.chunk.len() {
            self.chunk = self.left.next()?;
            self.at = 0;
        }
        Some(unpack(&self.names, &self.types, &self.chunk, &mut self.at))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What is packed is read back as it was, in its order, over the end of a
    /// list, and as it was changed.
    #[test]
    fn versions_are_read_back_as_they_were() {
        let block = |bytes: &[u8]| {
            let mut block = MEMORY_POOL.acquire(bytes.len());
            block.into_slice_mut().copy_from_slice(bytes);
            block
        };
        let big = vec![7u8; CHUNK / 2 + 1];
        let mut versions = RewrittenVersions::default();
        for n in 0..5u64 {
            let mut values = vec![
                ("a".to_string(), block(&n.to_le_bytes()), DbType::I64),
                ("t".to_string(), block(&big), DbType::BPCHAR(n as u16 + 1)),
            ];
            if n == 3 {
                values.remove(0);
                values.push(("e".to_string(), Default::default(), DbType::STRING));
            }
            versions.push(RewrittenVersion { xmin: n + 10, xmax: n, values }).unwrap();
        }
        let shown = |v: &RewrittenVersion| {
            let values: Vec<_> = v.values.iter().map(|(n, b, t)| (n.clone(), b.into_slice().len(), t.clone())).collect();
            (v.xmin, v.xmax, values)
        };
        let read: Vec<_> = versions.iter().map(|v| shown(&v)).collect();
        assert_eq!(read.len(), 5);
        assert_eq!(read[4], (14, 4, vec![("a".into(), 8, DbType::I64), ("t".into(), big.len(), DbType::BPCHAR(5))]));
        assert_eq!(read[3], (13, 3, vec![("t".into(), big.len(), DbType::BPCHAR(4)), ("e".into(), 0, DbType::STRING)]));
        versions
            .change(|v| {
                v.values.retain(|(name, _, _)| name != "t");
                v.xmax += 1;
                Ok(())
            })
            .unwrap();
        let changed: Vec<_> = versions.iter().map(|v| shown(&v)).collect();
        assert_eq!(changed[1], (11, 2, vec![("a".into(), 8, DbType::I64)]));
        assert_eq!(changed[3], (13, 4, vec![("e".into(), 0, DbType::STRING)]));

        // (Every one has a deleter now.) One that cannot be changed goes, and
        // a row that is there fails the statement.
        versions.change(|v| if v.xmin == 11 { Err("no".into()) } else { Ok(()) }).unwrap();
        assert_eq!(versions.iter().map(|v| v.xmin).collect::<Vec<_>>(), [10, 12, 13, 14]);
        // One whose deleter may yet roll back does not go.
        versions.undecided(3);
        assert!(versions.change(|v| if v.xmax == 3 { Err("no".into()) } else { Ok(()) }).is_err());
        let mut versions = RewrittenVersions::default();
        for n in 0..5u64 {
            versions.push(RewrittenVersion { xmin: n + 10, xmax: n, values: Vec::new() }).unwrap();
        }
        versions
            .change(|v| {
                v.xmax = crate::core::mvcc::transaction::NO_TX;
                Ok(())
            })
            .unwrap();
        assert!(versions.change(|v| if v.xmin == 12 { Err("no".into()) } else { Ok(()) }).is_err());
    }
}

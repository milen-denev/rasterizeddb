//! A snapshot written as its sections are produced
//! (docs/persistent-indexes.md §3 "Written as a stream").
//!
//! [`snapshot::encode`] needs every section whole in memory, and the file's
//! bytes beside them: twice the snapshot, which a server near its memory
//! limit does not have. [`SnapshotFile`] writes each section into
//! `.ixs.tmp` while the index is read out, and the parts known only
//! afterwards into the places left for them: a section's head (its entry
//! count), and the file's header (the sections' lengths and checksums),
//! whose length follows from the number of sections. **The bytes are
//! `encode`'s, to the last one**: same layout, same version.
//!
//! The footer covers the header first, so it is computed at the end, by
//! reading the file back once (from the page cache, where it was just
//! written).

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use super::codec::{crc32c, crc32c_digest};
use super::file_gate::{DirOp, dir_op, failpoint};
use super::identity::Identity;
use super::seal::settings;
use super::snapshot::{FOOTER_LEN, SectionEntry, SectionKind, SnapshotHeader, header_len};
use crate::core::hash::crc32c::{Digest, combine};
use crate::core::hash::Xxh64;
use crate::core::pos_io::FileExt;

/// How many bytes of a section are gathered before they are given to the
/// sink.
pub const PIECE: usize = 256 << 10;
/// How much of the file the footer's read takes at a time.
const READ_BACK: usize = 1 << 20;

/// Where a capture puts its sections, in table order: each one whole, or in
/// pieces with its head last.
pub trait SectionSink: Send {
    /// How many sections come; before the first of them.
    fn expect(&mut self, sections: usize) -> io::Result<()>;
    /// Starts a section whose first `head` bytes are given at its end.
    fn begin(&mut self, kind: SectionKind, ordinal: u16, head: usize) -> io::Result<()>;
    /// The next bytes of the section, after its head.
    fn piece(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// Ends the section with the head [`SectionSink::begin`] left out.
    fn end(&mut self, head: &[u8]) -> io::Result<()>;
    /// A section whose bytes are all here.
    fn whole(&mut self, kind: SectionKind, ordinal: u16, bytes: &[u8]) -> io::Result<()> {
        self.begin(kind, ordinal, 0)?;
        self.piece(bytes)?;
        self.end(&[])
    }
}

/// The sections kept in memory: what a key/value table's snapshot is made
/// of, whose store takes it as one value.
#[derive(Default)]
pub struct Kept {
    pub sections: Vec<(SectionKind, u16, Vec<u8>)>,
}

impl Kept {
    /// As [`super::snapshot::encode`] takes them.
    pub fn slices(&self) -> Vec<(SectionKind, u16, &[u8])> {
        self.sections.iter().map(|(k, o, b)| (*k, *o, b.as_slice())).collect()
    }

    fn current(&mut self) -> io::Result<&mut Vec<u8>> {
        self.sections.last_mut().map(|(_, _, b)| b).ok_or_else(|| io::Error::other("no section was begun (a bug)"))
    }
}

impl SectionSink for Kept {
    fn expect(&mut self, sections: usize) -> io::Result<()> {
        self.sections.reserve(sections);
        Ok(())
    }

    fn begin(&mut self, kind: SectionKind, ordinal: u16, head: usize) -> io::Result<()> {
        self.sections.push((kind, ordinal, vec![0; head]));
        Ok(())
    }

    fn piece(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.current()?.extend_from_slice(bytes);
        Ok(())
    }

    fn end(&mut self, head: &[u8]) -> io::Result<()> {
        self.current()?[..head.len()].copy_from_slice(head);
        Ok(())
    }
}

/// `.ixs.tmp` while it is written. Dropped before [`SnapshotFile::finish`]
/// it leaves a file no log names, which the seal unlinks.
pub struct SnapshotFile {
    path: PathBuf,
    /// Created when the number of sections is known.
    file: Option<File>,
    expected: usize,
    sections: Vec<SectionEntry>,
    /// The section being written: its head's length, and the checksum of
    /// what followed it so far.
    open: Option<(usize, Digest)>,
    /// Where the next byte goes.
    at: u64,
    /// Up to where writeback was started.
    started: u64,
}

/// A finished file: what a `CLEAN` records of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub len: u64,
    pub footer: u64,
}

impl SnapshotFile {
    pub fn new(tmp: &Path) -> SnapshotFile {
        SnapshotFile {
            path: tmp.to_path_buf(),
            file: None,
            expected: 0,
            sections: Vec::new(),
            open: None,
            at: 0,
            started: 0,
        }
    }

    fn file(&self) -> io::Result<&File> {
        self.file.as_ref().ok_or_else(|| io::Error::other("a section before the snapshot was begun (a bug)"))
    }

    /// Starts writeback of what is written, every `writeback_mb`, so the
    /// fdatasync at the end has little left and a large snapshot never queues
    /// gigabytes ahead of a writer's commit fsync on the same device (P12).
    fn writeback(&mut self, all: bool) -> io::Result<()> {
        let step = settings::writeback_mb().saturating_mul(1 << 20);
        if all || self.at - self.started >= step {
            crate::core::wal::start_writeback(self.file()?, self.started, self.at - self.started);
            self.started = self.at;
        }
        Ok(())
    }

    /// The header into its place, the footer after the last section, and
    /// fdatasync (§3 steps 5 and 6). `cancelled` is asked while the file is
    /// read back; an error is returned when it says so.
    pub fn finish(mut self, identity: Identity, cancelled: &dyn Fn() -> bool) -> io::Result<Written> {
        if self.open.is_some() || self.sections.len() != self.expected {
            return Err(io::Error::other(format!(
                "a snapshot of {} section(s) where {} were announced (a bug)",
                self.sections.len(),
                self.expected
            )));
        }
        let header = SnapshotHeader {
            identity,
            sections: std::mem::take(&mut self.sections),
        }
        .encode();
        debug_assert_eq!(header.len() as u64, header_len(self.expected));
        let end = self.at;
        self.file()?.write_all_at(&header, 0)?;
        let mut hash = Xxh64::new(0);
        hash.update(&header);
        let mut buf = vec![0u8; READ_BACK.min((end - header.len() as u64) as usize)];
        let mut at = header.len() as u64;
        while at < end {
            if cancelled() {
                return Err(io::Error::other("the snapshot was cancelled"));
            }
            let n = ((end - at) as usize).min(READ_BACK);
            self.file()?.read_exact_at(&mut buf[..n], at)?;
            hash.update(&buf[..n]);
            at += n as u64;
        }
        let footer = hash.digest();
        self.file()?.write_all_at(&footer.to_le_bytes(), end)?;
        self.at = end + FOOTER_LEN as u64;
        self.writeback(true)?;
        failpoint("snapshot_before_fsync", &self.path)?;
        {
            let _synced = crate::core::sync_audit::note("index_store.snapshot", &self.path);
            self.file()?.sync_data()?;
        }
        failpoint("snapshot_after_fsync", &self.path)?;
        Ok(Written { len: self.at, footer })
    }
}

impl SectionSink for SnapshotFile {
    fn expect(&mut self, sections: usize) -> io::Result<()> {
        dir_op(DirOp::Create(&self.path));
        // Read as well as written: the footer is computed from the file.
        let file = File::options().read(true).write(true).create(true).truncate(true).open(&self.path)?;
        self.file = Some(file);
        self.expected = sections;
        self.sections.reserve(sections);
        self.at = header_len(sections);
        Ok(())
    }

    fn begin(&mut self, kind: SectionKind, ordinal: u16, head: usize) -> io::Result<()> {
        if self.open.is_some() {
            return Err(io::Error::other("a section inside another (a bug)"));
        }
        self.sections.push(SectionEntry {
            kind,
            ordinal,
            offset: self.at,
            len: 0,
            crc32c: 0,
        });
        self.at += head as u64;
        self.open = Some((head, crc32c_digest()));
        Ok(())
    }

    fn piece(&mut self, bytes: &[u8]) -> io::Result<()> {
        failpoint("test.snapshot_piece", &self.path)?;
        self.file()?.write_all_at(bytes, self.at)?;
        let Some((_, crc)) = &mut self.open else {
            return Err(io::Error::other("no section was begun (a bug)"));
        };
        crc.update(bytes);
        self.at += bytes.len() as u64;
        self.writeback(false)
    }

    fn end(&mut self, head: &[u8]) -> io::Result<()> {
        let (Some((left, crc)), Some(mut entry)) = (self.open.take(), self.sections.last().copied()) else {
            return Err(io::Error::other("no section was begun (a bug)"));
        };
        if left != head.len() {
            return Err(io::Error::other("a section's head of another length than its place (a bug)"));
        }
        if !head.is_empty() {
            self.file()?.write_all_at(head, entry.offset)?;
        }
        entry.len = self.at - entry.offset;
        entry.crc32c = combine(crc32c(head), crc.finalize(), entry.len - head.len() as u64);
        *self.sections.last_mut().expect("just read") = entry;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::identity::VersionTuple;
    use super::super::snapshot;
    use super::*;

    fn identity(n: u64) -> Identity {
        Identity {
            incarnation: 0x1234_5678_9abc_def0,
            slot_epoch: n,
            n_slots: n * 3,
            pointers_len: n * 5,
            rows_len: n * 7,
            versions: VersionTuple::current(1),
            shape_hash: n * 11,
            filter_config_hash: n * 13,
        }
    }

    /// A file written in pieces is `encode`'s bytes, whatever the sections,
    /// the pieces and the heads; and what it says of itself is what a
    /// `CLEAN` must record.
    ///
    /// Mutations: the head's bytes left out of the section's checksum; the
    /// footer computed without the header; the sections placed after a
    /// header of another length.
    #[test]
    fn a_file_written_in_pieces_is_encodes_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut rng = fastrand::Rng::with_seed(0x1210);
        for round in 0..60u64 {
            let count = rng.usize(0..5);
            let kinds = [SectionKind::Filter, SectionKind::Index, SectionKind::Gin];
            let sections: Vec<(SectionKind, u16, Vec<u8>)> = (0..count)
                .map(|i| {
                    let len = if round % 10 == 9 { rng.usize(0..3 << 20) } else { rng.usize(0..5_000) };
                    (kinds[i.min(2)], i as u16, (0..len).map(|_| rng.u8(..)).collect())
                })
                .collect();
            let slices: Vec<(SectionKind, u16, &[u8])> =
                sections.iter().map(|(k, o, b)| (*k, *o, b.as_slice())).collect();
            let want = snapshot::encode(identity(round), &slices);

            let path = dir.path().join("t.ixs.tmp");
            let mut file = SnapshotFile::new(&path);
            let mut kept = Kept::default();
            for sink in [&mut file as &mut dyn SectionSink, &mut kept] {
                sink.expect(count).unwrap();
                for (kind, ordinal, bytes) in &sections {
                    if rng.bool() {
                        sink.whole(*kind, *ordinal, bytes).unwrap();
                        continue;
                    }
                    let head = rng.usize(0..=bytes.len().min(12));
                    sink.begin(*kind, *ordinal, head).unwrap();
                    let mut at = head;
                    while at < bytes.len() {
                        let n = rng.usize(1..=(bytes.len() - at).min(PIECE));
                        sink.piece(&bytes[at..at + n]).unwrap();
                        at += n;
                    }
                    sink.end(&bytes[..head]).unwrap();
                }
            }
            let written = file.finish(identity(round), &|| false).unwrap();
            let got = std::fs::read(&path).unwrap();
            assert!(got == want, "round {round}: another file ({} bytes for {})", got.len(), want.len());
            assert_eq!(written.len, want.len() as u64);
            assert_eq!(written.footer, snapshot::decode(&got).unwrap().footer);
            assert_eq!(snapshot::encode(identity(round), &kept.slices()), want, "round {round}: kept in memory");
        }
    }

    /// Fewer sections than announced, or one left open, is an error and no
    /// snapshot; so is a cancel while the file is read back.
    #[test]
    fn a_file_short_of_a_section_is_not_finished() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.ixs.tmp");
        let mut file = SnapshotFile::new(&path);
        file.expect(2).unwrap();
        file.whole(SectionKind::Filter, 0, b"one").unwrap();
        assert!(file.finish(identity(1), &|| false).is_err());
        let mut file = SnapshotFile::new(&path);
        file.expect(1).unwrap();
        file.begin(SectionKind::Filter, 0, 4).unwrap();
        file.piece(b"one").unwrap();
        assert!(file.finish(identity(1), &|| false).is_err());
        let mut file = SnapshotFile::new(&path);
        file.expect(1).unwrap();
        file.whole(SectionKind::Filter, 0, b"one").unwrap();
        assert!(file.finish(identity(1), &|| true).is_err());
    }
}

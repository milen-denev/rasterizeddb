//! Ledger and vault sidecars in the backup (see [`super::manifest::SidecarShipment`]).
//!
//! A ledger keeps files beside a database that the log never carries: its
//! hash chain (`chain.log`), each vault's keyring of wrapped data keys
//! (`vault-<id>.keys`), the vault audit log, the signing key and the anchor
//! marks. A snapshot copied them only when they sat inside the database's
//! directory, and the log shipped every few seconds held none of them, so a
//! restore to a point after the last snapshot had a vault's newer secret rows
//! but not the keys that open them, and its chain lacked the newer rows
//! ("not in the chain: written past the guard").
//!
//! Here each log flush ships, beside a database's bundles, what changed in
//! its sidecar directory since the last shipment, and every snapshot is
//! followed by a whole copy. A file is shipped whole when it is new or was
//! replaced (a keyring a purge or a rotation rewrote, by rename), and
//! otherwise as the bytes appended since the last shipment: these files are
//! only ever appended to or replaced, never edited in place.
//!
//! A shipment is captured after the bundles it follows are cut, and every
//! sidecar change a commit depends on is synced before that commit, so it
//! covers every commit in those bundles. A restore applies every shipment of
//! the database's generation, not only those up to its target
//! ([`shipments_for`]): these files never go back, so the newest copy holds
//! every key the restored rows need and none a purge destroyed. Its chain
//! entries past the target are of transactions the restored database never
//! committed; VERIFY passes over them, and the database starts its ids
//! above them (`ledger_hooks::highest_chained_tx`). A key with no row is
//! never asked for.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use log::warn;

use super::manifest::{SidecarFile, SidecarShipment};

/// What tells a file replaced by a rename from the one it replaced: the
/// device and inode on Unix, the volume serial and file index on Windows.
/// Not the creation time: NTFS tunnelling gives a file renamed over a name
/// the creation time of the file it replaced, so a keyring rewritten by
/// rename would read as the same file (unchanged at the same length, an
/// append when longer, which a restore would splice onto the old bytes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Identity(u64, u64);

#[allow(unused_variables)] // each platform reads one of the two
fn identity(file: &std::fs::File, meta: &std::fs::Metadata) -> io::Result<Identity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(Identity(meta.dev(), meta.ino()))
    }
    #[cfg(windows)]
    {
        let (volume, index) = crate::core::sync_path::volume_and_index_of(file)?;
        Ok(Identity(volume, index))
    }
    #[cfg(not(any(unix, windows)))]
    {
        // No identity to be had: every capture ships each file whole.
        let _ = meta;
        Ok(Identity(u64::MAX, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64)))
    }
}

/// How far a file was shipped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Mark {
    identity: Identity,
    len: u64,
}

/// What was shipped, per database and file. In memory only: after a restart
/// the first shipment of each database is whole, which costs bytes once and
/// needs nothing on disk to be right.
#[derive(Default)]
pub(super) struct Tracker {
    marks: parking_lot::Mutex<HashMap<String, Shipped>>,
}

/// What the last committed shipment of a database covered, and of which of
/// its generations (`crate::core::database::generation`).
#[derive(Clone, Default)]
struct Shipped {
    generation: Option<String>,
    files: BTreeMap<String, Mark>,
}

/// A capture not yet in the catalogue: its marks are taken by
/// [`Tracker::commit`] once it is, so a failed upload ships the same
/// changes again next time.
pub(super) struct Capture {
    pub database: String,
    pub files: Vec<SidecarFile>,
    pub body: Vec<u8>,
    /// A whole copy of the directory: after a snapshot, or the first of a
    /// generation. Applying one removes the files it does not list.
    pub full: bool,
    pub generation: Option<String>,
    marks: BTreeMap<String, Mark>,
}

/// Temporary files a writer renames into place (a keyring's rewrite), and
/// anything else not yet a file of the directory.
fn skipped(name: &str) -> bool {
    name.ends_with(".tmp") || name.ends_with(".partial")
}

/// Every regular file under `dir`, by `/`-separated relative name.
fn files_under(dir: &Path) -> io::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    let mut stack = vec![(dir.to_path_buf(), String::new())];
    while let Some((at, prefix)) = stack.pop() {
        let entries = match std::fs::read_dir(&at) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound && !prefix.is_empty() => continue,
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                warn!("Backup leaves out sidecar file {} (its name is not UTF-8)", entry.path().display());
                continue;
            };
            let rel = if prefix.is_empty() { name.clone() } else { format!("{prefix}/{name}") };
            let kind = entry.file_type()?;
            if kind.is_dir() {
                stack.push((entry.path(), rel));
            } else if kind.is_file() && !skipped(&name) {
                out.push((rel, entry.path()));
            }
        }
    }
    out.sort();
    Ok(out)
}

impl Tracker {
    /// Forgets every mark: the next capture of each database is whole.
    pub(super) fn reset(&self) {
        self.marks.lock().clear();
    }

    /// What changed under `dir`, the sidecar directory of `database`, since
    /// its last committed shipment, or `None` when nothing did. With `full`,
    /// every file whole. `generation` is the database's: a capture of
    /// another generation than the last shipment's is whole too, since its
    /// files are not the ones the marks describe (a file of the new database
    /// can even take a removed one's inode, and read as appended to).
    ///
    /// Each file is read through one handle, its length taken from that
    /// handle: a keyring renamed over during the read is read as the file
    /// that was opened, and the next capture sees the new one.
    pub(super) fn capture(
        &self,
        database: &str,
        dir: &Path,
        full: bool,
        generation: Option<&str>,
    ) -> io::Result<Option<Capture>> {
        let last = self.marks.lock().get(database).cloned();
        let full = full || last.as_ref().is_some_and(|l| l.generation.as_deref() != generation);
        let before: BTreeMap<String, Mark> = match last {
            Some(last) if !full => last.files,
            _ => BTreeMap::new(),
        };
        let mut files = Vec::new();
        let mut body = Vec::new();
        let mut marks = BTreeMap::new();
        for (name, path) in files_under(dir)? {
            let mut file = match std::fs::File::open(&path) {
                Ok(file) => file,
                // Removed between the listing and the open: as if listed after.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(io::Error::new(e.kind(), format!("{}: {e}", path.display()))),
            };
            let meta = file.metadata()?;
            let mark = Mark { identity: identity(&file, &meta)?, len: meta.len() };
            let from = match before.get(&name) {
                Some(was) if *was == mark => {
                    marks.insert(name, mark);
                    continue;
                }
                // Appended to since: only the new bytes.
                Some(was) if was.identity == mark.identity && was.len < mark.len => was.len,
                // New, replaced, or shorter (rewritten in place): whole.
                _ => 0,
            };
            let len = mark.len - from;
            file.seek(SeekFrom::Start(from))?;
            let start = body.len();
            body.reserve(len as usize);
            (&mut file).take(len).read_to_end(&mut body)?;
            let read = (body.len() - start) as u64;
            if read != len {
                // Cut short under the read: ship what was read, and mark it so.
                body.truncate(start + read as usize);
            }
            files.push(SidecarFile {
                name: name.clone(),
                offset: from,
                len: read,
                whole: from == 0,
                removed: false,
            });
            marks.insert(name, Mark { identity: mark.identity, len: from + read });
        }
        for name in before.keys() {
            if !marks.contains_key(name) {
                files.push(SidecarFile {
                    name: name.clone(),
                    offset: 0,
                    len: 0,
                    whole: false,
                    removed: true,
                });
            }
        }
        // A whole copy is shipped even when empty: applied, it clears the
        // files of the generation before.
        if files.is_empty() && !(full && last_generation_differs(&self.marks, database, generation)) {
            return Ok(None);
        }
        Ok(Some(Capture {
            database: database.to_string(),
            files,
            body,
            full,
            generation: generation.map(str::to_string),
            marks,
        }))
    }

    /// The capture is in the catalogue: what it shipped is the base of the
    /// next one.
    pub(super) fn commit(&self, capture: Capture) {
        self.marks.lock().insert(capture.database, Shipped { generation: capture.generation, files: capture.marks });
    }
}

/// Whether `database` was last shipped under another generation than
/// `generation` (never shipped counts as not).
fn last_generation_differs(marks: &parking_lot::Mutex<HashMap<String, Shipped>>, database: &str, generation: Option<&str>) -> bool {
    marks.lock().get(database).is_some_and(|l| l.generation.as_deref() != generation)
}

/// The object key of a shipment.
pub(super) fn object_suffix(database: &str, sequence: u64) -> String {
    if database.is_empty() {
        format!("wal/{sequence:016x}.sidecars.zst")
    } else {
        format!("wal/{database}/{sequence:016x}.sidecars.zst")
    }
}

/// What a sealed shipment is bound to, so it cannot be swapped for another
/// database's or another shipment's.
pub(super) fn seal_context(database: &str, sequence: u64) -> String {
    format!("sidecars/{database}/{sequence:016x}")
}

/// Whether a shipped name may be written under a directory: relative, with
/// no `..`, no root and no drive.
fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('/')
        && !name.contains('\\')
        && !name.contains(':')
        && name.split('/').all(|part| !part.is_empty() && part != "." && part != "..")
}

/// The shipments of `database` a copy taken at `floor` (a snapshot's
/// [`super::manifest::SnapshotEntry::first_segment_sequence`]) is rebuilt
/// from, in sequence order, for a restore whose copy ends as `generation`.
///
/// Every shipment of that generation from the floor on, not only those up
/// to the target: these files never go back. A keyring only gains keys,
/// except by a purge, which destroys them for good, and by a rotation,
/// whose new wrapping is the one the provider still opens; the chain and
/// the audit log are only appended to. So the newest copy holds every key
/// the restored rows need, lacks the purged ones (a restore to before a
/// purge does not bring a destroyed key back), and keeps the audit trail
/// of what happened after the target. Its chain entries past the target are
/// of transactions the restored database never committed: VERIFY passes
/// over them, and the database's ids start above them at its open, so none
/// is reused (`ledger_hooks::highest_chained_tx`). Stopping at the target,
/// as this did, also lost a key whose shipment failed and went out with a
/// later one, or was captured just after its bundle.
///
/// A shipment from a build before generations has none to match: with any
/// of those, the shipments stop at the first bundle that reaches `ceiling`
/// (the restore's commit sequence; all of them for none), as they did.
pub(super) fn shipments_for<'a>(
    shipments: &'a [SidecarShipment],
    database: &str,
    floor: u64,
    generation: Option<&str>,
    segments: &[&super::manifest::SegmentEntry],
    ceiling: Option<u64>,
) -> Vec<&'a SidecarShipment> {
    let mut mine: Vec<&SidecarShipment> =
        shipments.iter().filter(|s| s.database == database && s.sequence >= floor).collect();
    mine.sort_by_key(|s| s.sequence);
    if let Some(generation) = generation {
        if mine.iter().all(|s| s.generation.is_some()) {
            mine.retain(|s| s.generation.as_deref() == Some(generation));
            return mine;
        }
    }
    // The first bundle past the target: shipments from it on describe
    // commits the restore does not reach.
    let mut stop: Option<u64> = None;
    if let Some(ceiling) = ceiling {
        let mut reached = false;
        for segment in segments {
            if reached {
                stop = Some(segment.sequence);
                break;
            }
            if segment.first_lsn != 0 && segment.first_lsn > ceiling {
                stop = Some(segment.sequence);
                break;
            }
            if segment.last_lsn >= ceiling {
                reached = true;
            }
        }
    }
    mine.retain(|s| stop.is_none_or(|stop| s.sequence < stop));
    mine
}

/// Writes one shipment's files under `dir`. Returns what could not be
/// applied, for the caller to report: a tail whose file is shorter than
/// where it starts (a shipment between them is missing) is left out, and
/// that file keeps what it had.
pub(super) fn apply(dir: &Path, shipment: &SidecarShipment, body: &[u8]) -> io::Result<Vec<String>> {
    let mut problems = Vec::new();
    let mut at = 0usize;
    std::fs::create_dir_all(dir)?;
    if shipment.full {
        // The whole directory as it was: what it does not list was not
        // there (a dropped database's keyrings, under a new one's name).
        let listed: std::collections::HashSet<&str> = shipment.files.iter().map(|f| f.name.as_str()).collect();
        for (name, path) in files_under(dir)? {
            if !listed.contains(name.as_str()) {
                match std::fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
    }
    for f in &shipment.files {
        let end = at
            .checked_add(f.len as usize)
            .filter(|end| *end <= body.len())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("sidecar shipment {} is shorter than its file list says", shipment.key),
                )
            })?;
        let bytes = &body[at..end];
        at = end;
        if !safe_name(&f.name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("sidecar shipment {} names {:?}, which is not a file under its directory", shipment.key, f.name),
            ));
        }
        let path = dir.join(f.name.replace('/', std::path::MAIN_SEPARATOR_STR));
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if f.removed {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            continue;
        }
        if f.whole {
            let tmp = path.with_extension("restoring.tmp");
            {
                let mut out = std::fs::File::create(&tmp)?;
                out.write_all(bytes)?;
                out.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            continue;
        }
        let mut out = match std::fs::OpenOptions::new().write(true).open(&path) {
            Ok(out) => out,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                problems.push(format!("{} has no copy to append the bytes from {} onto", f.name, f.offset));
                continue;
            }
            Err(e) => return Err(e),
        };
        let have = out.metadata()?.len();
        if have < f.offset {
            problems.push(format!(
                "{} holds {have} bytes, and the next shipped bytes start at {}: the shipment between is missing",
                f.name, f.offset
            ));
            continue;
        }
        // Over bytes already there (a copy taken later than the last
        // shipment holds more): they are the same bytes, as the file is only
        // appended to. Never shortened, so an older tail cannot cut a newer
        // copy back.
        out.seek(SeekFrom::Start(f.offset))?;
        out.write_all(bytes)?;
        out.sync_all()?;
    }
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(problems)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ship(capture: &Capture, sequence: u64) -> SidecarShipment {
        SidecarShipment {
            database: capture.database.clone(),
            sequence,
            key: format!("k{sequence}"),
            archived_at: 0,
            files: capture.files.clone(),
            compressed_bytes: 0,
            full: capture.full,
            generation: capture.generation.clone(),
        }
    }

    fn read(dir: &Path, name: &str) -> Vec<u8> {
        std::fs::read(dir.join(name)).unwrap_or_default()
    }

    /// Appends, a rename-rewrite and a removal, shipped as tails, a whole
    /// file and a removal, rebuild the directory exactly on a copy that
    /// holds only the full shipment.
    #[test]
    fn sidecar_shipments_rebuild_appends_rewrites_and_removals() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let tracker = Tracker::default();
        let s = src.path();
        std::fs::write(s.join("chain.log"), b"aaaa").unwrap();
        std::fs::write(s.join("vault-1.keys"), b"k1\n").unwrap();
        std::fs::write(s.join("gone.keys"), b"x").unwrap();
        std::fs::write(s.join("vault-1.keys.tmp"), b"half").unwrap();

        let full = tracker.capture("", s, true, None).unwrap().unwrap();
        assert!(full.files.iter().all(|f| f.whole), "{:?}", full.files);
        assert!(!full.files.iter().any(|f| f.name.ends_with(".tmp")));
        let first = (ship(&full, 10), full.body.clone());
        tracker.commit(full);
        assert!(tracker.capture("", s, false, None).unwrap().is_none(), "nothing changed");

        // Appended; rewritten by rename (a purge); removed (a vault dropped).
        std::fs::OpenOptions::new().append(true).open(s.join("chain.log")).unwrap().write_all(b"bb").unwrap();
        std::fs::write(s.join("vault-1.keys.new"), b"k2\n").unwrap();
        std::fs::rename(s.join("vault-1.keys.new"), s.join("vault-1.keys")).unwrap();
        std::fs::remove_file(s.join("gone.keys")).unwrap();
        let delta = tracker.capture("", s, false, None).unwrap().unwrap();
        let chain = delta.files.iter().find(|f| f.name == "chain.log").unwrap();
        assert_eq!((chain.offset, chain.len, chain.whole), (4, 2, false));
        let keys = delta.files.iter().find(|f| f.name == "vault-1.keys").unwrap();
        assert!(keys.whole, "a renamed-over keyring ships whole: {keys:?}");
        assert!(delta.files.iter().any(|f| f.name == "gone.keys" && f.removed));
        let second = (ship(&delta, 12), delta.body.clone());
        tracker.commit(delta);

        std::fs::OpenOptions::new().append(true).open(s.join("chain.log")).unwrap().write_all(b"c").unwrap();
        let third_capture = tracker.capture("", s, false, None).unwrap().unwrap();
        let third = (ship(&third_capture, 14), third_capture.body.clone());

        let d = dst.path();
        for (shipment, body) in [&first, &second, &third] {
            assert!(apply(d, shipment, body).unwrap().is_empty());
        }
        assert_eq!(read(d, "chain.log"), b"aaaabbc");
        assert_eq!(read(d, "vault-1.keys"), b"k2\n");
        assert!(!d.join("gone.keys").exists());

        // A tail applied again over a longer copy changes nothing and never
        // shortens it.
        assert!(apply(d, &second.0, &second.1).unwrap().is_empty());
        assert_eq!(read(d, "chain.log"), b"aaaabbc");

        // A tail with the shipment before it missing is reported, not patched.
        let lone = tempfile::tempdir().unwrap();
        std::fs::write(lone.path().join("chain.log"), b"aa").unwrap();
        let problems = apply(lone.path(), &third.0, &third.1).unwrap();
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert_eq!(read(lone.path(), "chain.log"), b"aa");
    }

    /// Shipments from before generations stop at the first bundle past the
    /// target, and start at the snapshot's floor.
    #[test]
    fn sidecar_shipments_stop_at_the_bundle_past_the_target() {
        let seg = |sequence, first_lsn, last_lsn| super::super::manifest::SegmentEntry {
            sequence,
            database: String::new(),
            key: String::new(),
            archived_at: 0,
            first_lsn,
            last_lsn,
            compressed_bytes: 0,
            uncompressed_bytes: 0,
            segment_count: 1,
            files: Vec::new(),
            last_commit_micros: None,
        };
        let shipment = |sequence| SidecarShipment {
            database: String::new(),
            sequence,
            key: String::new(),
            archived_at: 0,
            files: Vec::new(),
            compressed_bytes: 0,
            full: false,
            generation: None,
        };
        let segments = [seg(10, 1, 5), seg(12, 6, 9), seg(14, 10, 12)];
        let refs: Vec<_> = segments.iter().collect();
        let all = [shipment(9), shipment(11), shipment(13), shipment(15)];
        let seqs = |c: Option<u64>, floor| -> Vec<u64> {
            shipments_for(&all, "", floor, None, &refs, c).iter().map(|s| s.sequence).collect()
        };
        assert_eq!(seqs(None, 10), vec![11, 13, 15]);
        assert_eq!(seqs(Some(7), 10), vec![11, 13], "the bundle reaching LSN 7 is 12; its shipment is 13");
        assert_eq!(seqs(Some(5), 10), vec![11]);
        assert_eq!(seqs(Some(5), 0), vec![9, 11]);
        // A copy with a generation, over shipments without: as before.
        assert_eq!(
            shipments_for(&all, "", 10, Some("g1"), &refs, Some(5)).iter().map(|s| s.sequence).collect::<Vec<_>>(),
            vec![11]
        );
    }

    /// Shipments of the restored copy's generation are taken from the floor
    /// to the newest, whatever the target: the newest keyring holds every
    /// key the restored rows need and none a purge destroyed. Another
    /// generation's (the database dropped and created again) are not.
    /// Mutation: stopping at the target again takes [11] for Some(5).
    #[test]
    fn sidecar_shipments_of_one_generation_run_to_the_newest() {
        let segments = [super::super::manifest::SegmentEntry {
            sequence: 10,
            database: String::new(),
            key: String::new(),
            archived_at: 0,
            first_lsn: 1,
            last_lsn: 5,
            compressed_bytes: 0,
            uncompressed_bytes: 0,
            segment_count: 1,
            files: Vec::new(),
            last_commit_micros: None,
        }];
        let refs: Vec<_> = segments.iter().collect();
        let shipment = |sequence, generation: &str| SidecarShipment {
            database: String::new(),
            sequence,
            key: String::new(),
            archived_at: 0,
            files: Vec::new(),
            compressed_bytes: 0,
            full: false,
            generation: Some(generation.to_string()),
        };
        let all = [shipment(9, "a"), shipment(11, "a"), shipment(13, "a"), shipment(15, "b"), shipment(17, "b")];
        let seqs = |g: &str, c: Option<u64>| -> Vec<u64> {
            shipments_for(&all, "", 10, Some(g), &refs, c).iter().map(|s| s.sequence).collect()
        };
        assert_eq!(seqs("a", Some(5)), vec![11, 13]);
        assert_eq!(seqs("a", None), vec![11, 13]);
        assert_eq!(seqs("b", Some(5)), vec![15, 17]);
    }

    /// A capture under another generation than the last shipment's is whole,
    /// even for a file at the same inode and longer (a new database's file
    /// can take a removed one's inode); applied, it removes the files the
    /// old generation left. Mutation: ignoring the generation ships the
    /// chain as an append, and the old keyring stays.
    #[test]
    fn a_new_generation_ships_and_applies_whole() {
        let base = tempfile::tempdir().unwrap();
        let s = &base.path().join("src");
        std::fs::create_dir_all(s).unwrap();
        std::fs::write(s.join("chain.log"), b"old;").unwrap();
        std::fs::write(s.join("vault-1.keys"), b"old key").unwrap();
        let tracker = Tracker::default();
        let first = tracker.capture("", s, true, Some("a")).unwrap().unwrap();
        let d = &base.path().join("dst");
        apply(d, &ship(&first, 1), &first.body).unwrap();
        tracker.commit(first);
        // Same files, appended to, but now of generation b.
        std::fs::remove_file(s.join("vault-1.keys")).unwrap();
        {
            use std::io::Write;
            std::fs::OpenOptions::new().append(true).open(s.join("chain.log")).unwrap().write_all(b"new;").unwrap();
        }
        let next = tracker.capture("", s, false, Some("b")).unwrap().unwrap();
        assert!(next.full, "a new generation's first capture is whole");
        assert!(next.files.iter().all(|f| f.whole && !f.removed), "{:?}", next.files);
        apply(d, &ship(&next, 2), &next.body).unwrap();
        tracker.commit(next);
        assert_eq!(read(d, "chain.log"), b"old;new;");
        assert!(!d.join("vault-1.keys").exists(), "the old generation's keyring stayed");
        // Then the same generation again: an append.
        {
            use std::io::Write;
            std::fs::OpenOptions::new().append(true).open(s.join("chain.log")).unwrap().write_all(b"more;").unwrap();
        }
        let tail = tracker.capture("", s, false, Some("b")).unwrap().unwrap();
        assert!(!tail.full && !tail.files[0].whole, "{:?}", tail.files);
    }

    #[test]
    fn sidecar_names_stay_under_their_directory() {
        for bad in ["", "/etc/passwd", "../x", "a/../../x", "a//b", "c:\\x", "a\\b", "./a"] {
            assert!(!safe_name(bad), "{bad}");
        }
        for good in ["chain.log", "anchors/s3.ack", "vault-00ab.keys"] {
            assert!(safe_name(good), "{good}");
        }
    }
}

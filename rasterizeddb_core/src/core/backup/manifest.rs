//! The backup catalogue: one small object that describes every snapshot and
//! every archived log segment.
//!
//! # Why a manifest and not a listing
//!
//! `ListObjectsV2` returns 1000 keys per request and tells you nothing about
//! what is inside them, so planning a restore from a listing means one request
//! per thousand objects and then a `GET` per segment just to learn its LSN
//! range. A database that has been archiving for a year would spend hundreds of
//! requests deciding what to download.
//!
//! Keeping the catalogue in one object makes planning exactly one `GET`. The
//! cost is that the manifest is written on every archive flush — but that is a
//! single small `PUT` alongside an upload that was happening anyway, and it is
//! what lets `RESTORE ... AT TIME` answer without touching a segment it does
//! not end up needing.
//!
//! # Concurrency
//!
//! One server owns a prefix and rewrites the manifest under its own lock. Two
//! servers pointed at the same prefix would clobber each other's entries, which
//! is why [`super::BackupService`] refuses to start when the prefix already
//! carries a different instance's id.

use serde::{Deserialize, Serialize};

/// Bumped when a field's meaning changes. A reader that does not recognise the
/// version refuses the manifest rather than restoring from half of it.
///
/// 2: a snapshot may keep some of its files as separate objects, possibly
/// written by an *earlier* snapshot ([`SnapshotEntry::objects`]). A version-1
/// reader would restore only the snapshot's own archive and silently leave
/// those files out — so a catalogue that uses them is written as version 2,
/// which such a reader refuses, and one that does not stays at 1 and remains
/// readable by older builds. See [`Manifest::required_version`].
///
/// 3: a snapshot may carry storage locations outside the database directory
/// ([`SnapshotEntry::locations`]). A version-2 reader would unpack their files
/// into a stray directory and restore a database whose tables on those
/// locations read as missing — reported as a warning, not as a failure.
///
/// 4: a snapshot may carry tables copied off a key/value store
/// ([`SnapshotEntry::cold_tables`]). A version-3 reader would unpack their
/// files but leave their placements naming the store, so a restore in place
/// would answer from the live store rather than the copy, and say nothing.
///
/// 5: the archived logs carry generation fences ([`Manifest::fences`]), where
/// a database's files changed in a way no record describes. A version-4
/// reader would replay across one and restore a database that is quietly
/// wrong; a catalogue with any is written as version 5, which it refuses —
/// except the `created` fence a database's history begins with, which such a
/// reader replays correctly ([`Manifest::fence_is_a_beginning`]).
///
/// 6: a customer-controlled database's file names are sealed
/// ([`SEALED_NAMES_PREFIX`]) and its bundles and snapshot entries are
/// envelopes under its key (docs/customer-keys.md §4). A version-5 reader
/// would create files named after the sealed lists and replay ciphertext.
///
/// 7: a file may be stored in pieces ([`FileObject::pieces`]).
///
/// 8: the catalogue itself is sealed ([`Manifest::sealed`], `backup::crypt`).
/// What is readable of it lists no snapshot, so a version-7 reader has to
/// refuse it by number rather than find the prefix empty.
pub const MANIFEST_VERSION: u32 = 8;

/// A `files` entry of a snapshot or a bundle that stands for a customer-
/// controlled database's file names: `~sealed-names/<db>/<base64>`, the
/// base64 an envelope of the names (newline-separated) under the database's
/// backup key. The names are table names, which are the customer's too.
pub const SEALED_NAMES_PREFIX: &str = "~sealed-names/";

/// The `files` entry that stands for `names` of `database`, sealed.
#[cfg(feature = "tde")]
pub fn seal_names(database: &str, names: &[String], key: &[u8; 32]) -> std::io::Result<String> {
    use base64::Engine;
    let joined = names.join("\n");
    let sealed = crate::core::tde::envelope::seal(
        key,
        crate::core::tde::envelope::Kind::SnapshotEntry,
        &format!("{database}|names"),
        joined.as_bytes(),
    )?;
    Ok(format!(
        "{SEALED_NAMES_PREFIX}{database}/{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sealed)
    ))
}

/// `files` with every sealed list opened, under the key records kept in
/// `records_root` (a restore's staging, which the snapshot filled; a
/// standby's root). An entry that is not sealed is passed through.
///
/// A snapshot's names carry their database's directory (`<db>/<file>`), a
/// bundle's are within its database's directory: `prefixed` says which, and
/// each opened name is checked to be one of that database's.
pub fn open_names(
    files: &[String],
    #[allow(unused_variables)] records_root: &std::path::Path,
    #[allow(unused_variables)] prefixed: bool,
) -> std::io::Result<Vec<String>> {
    let mut out = Vec::with_capacity(files.len());
    for entry in files {
        let Some(rest) = entry.strip_prefix(SEALED_NAMES_PREFIX) else {
            out.push(entry.clone());
            continue;
        };
        #[cfg(not(feature = "tde"))]
        {
            let _ = rest;
            return Err(std::io::Error::other(
                "the backup names files of a customer-controlled database, which this build cannot open (feature tde)",
            ));
        }
        #[cfg(feature = "tde")]
        {
            use base64::Engine;
            let (database, b64) = rest
                .split_once('/')
                .ok_or_else(|| std::io::Error::other("a malformed sealed name list"))?;
            let sealed = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(b64)
                .map_err(|_| std::io::Error::other("a malformed sealed name list"))?;
            let key = crate::core::tde::backup_key_for(records_root, database)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::PermissionDenied, e))?;
            let plain = crate::core::tde::envelope::open(
                &key,
                crate::core::tde::envelope::Kind::SnapshotEntry,
                &format!("{database}|names"),
                &sealed,
            )?;
            let text = String::from_utf8(plain).map_err(|_| std::io::Error::other("a sealed name list is not text"))?;
            for name in text.split('\n').filter(|n| !n.is_empty()) {
                // Each must be the sealed database's own.
                let own = if prefixed {
                    name.split_once('/').map(|(d, _)| d) == Some(database)
                } else {
                    super::archive::is_safe_name(name)
                };
                if !own {
                    return Err(std::io::Error::other(format!("a sealed name list of \"{database}\" names '{name}'")));
                }
                out.push(name.to_string());
            }
        }
    }
    Ok(out)
}

/// Key of the catalogue within the configured prefix.
pub const MANIFEST_KEY: &str = "MANIFEST.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    /// Identifies the database instance that owns this prefix.
    pub instance_id: String,
    /// The directory the snapshots were taken from.
    ///
    /// Recorded because a restore has to tell an in-place restore from a clone,
    /// and because the storage pool file inside a snapshot names absolute paths
    /// that are only true at the source — see
    /// [`crate::core::storage::repoint_pool_config`]. Empty for a catalogue
    /// written before it was recorded.
    #[serde(default)]
    pub source_location: String,
    /// Unix seconds of the last write.
    pub updated_at: u64,
    /// Unix seconds the last rollover finished, or 0 for a catalogue that has
    /// never had one.
    ///
    /// A rollover leaves an ordinary snapshot behind, so nothing in the lists
    /// below tells one apart after the fact — and the schedule has to survive a
    /// restart, or a server restarted more often than the rollover interval
    /// never reaches one. Catalogues written before rollovers were scheduled
    /// have no such field; they read as 0 and the schedule falls back to the
    /// newest snapshot, which is the closest thing to a last rollover they
    /// carry.
    #[serde(default)]
    pub last_rollover_at: u64,
    /// When the last `VERIFY BACKUP` finished (unix seconds, 0 for never),
    /// and whether it passed. Kept here for the reason `last_rollover_at`
    /// is: the scheduled check is measured from it across restarts (a shard
    /// restarted more often than the check's interval never ran one), and
    /// `/metrics` reports the last outcome after a restart instead of "never
    /// verified", which read as a failure.
    #[serde(default)]
    pub last_verify_at: u64,
    #[serde(default)]
    pub last_verify_ok: bool,
    /// The lowest sequence a newly archived bundle may take.
    ///
    /// Retention deletes entries, so deriving the next sequence from
    /// `max(sequence) + 1` over the list alone rewinds once the bundles a
    /// snapshot no longer needs are gone. A rewound counter would hand a *new*
    /// bundle a sequence below the floor a surviving snapshot records, and a
    /// restore would then look straight past it. Kept as a high-water mark
    /// instead: it only ever goes up.
    #[serde(default)]
    pub segment_sequence_high: u64,
    #[serde(default)]
    pub snapshots: Vec<SnapshotEntry>,
    #[serde(default)]
    pub segments: Vec<SegmentEntry>,
    /// Points at which every log was read at one instant, oldest first. Only
    /// recorded while some database keeps tables on a storage location; see
    /// [`LogCut`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cuts: Vec<LogCut>,
    /// Every generation fence the archived bundles hold, in the order they
    /// were archived. See [`ArchivedFence`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fences: Vec<ArchivedFence>,
    /// Each database's ledger and vault sidecar files as shipped beside its
    /// log, oldest first. See [`SidecarShipment`]. An older build ignores
    /// the list and restores without them, as it always did.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sidecars: Vec<SidecarShipment>,
    /// Named points a restore can stop at ([`super::marks`]). An older build
    /// ignores the list, and drops it when it next writes the catalogue.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marks: Vec<super::marks::BackupMark>,
    /// Where this catalogue was copied from, in a second bucket or prefix
    /// (`backup::copy`), and when. `None` for one its own server writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copied_from: Option<CopiedFrom>,
    /// The wrapped keys of an encrypted backup (`backup::crypt`), beside
    /// [`Self::sealed`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<super::crypt::EncryptionHeader>,
    /// The catalogue of an encrypted backup, compressed, sealed, base64. Every
    /// other field but the instance and the time is then empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<String>,
}

/// The origin of a copied catalogue.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CopiedFrom {
    pub source: String,
    pub copied_at: u64,
}

/// One shipment of a database's sidecar directory: the ledger chain, the
/// vault keyrings and audit log, the signing key, the anchor marks
/// (`rdb_ledger/`, or the directory `RDB_LEDGER_DIR` gives). None of it is
/// in the log, which carries only rows: before these existed, a restore to a
/// point after the last snapshot had a vault's newer secrets without their
/// data keys, so they could never be read again (`backup::sidecars`).
///
/// A snapshot is followed by a full shipment of every database; each log
/// flush ships what changed since, under the same lock, so they never
/// interleave. Applied in [`Self::sequence`] order onto the snapshot's copy
/// by a restore and by a standby's promotion.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SidecarShipment {
    /// As in [`SegmentEntry::database`].
    pub database: String,
    /// Allocated from the bundles' counter after the capture, so a shipment
    /// sorts after every bundle whose commits it covers, and one a snapshot's
    /// full shipment made is at or above that snapshot's
    /// [`SnapshotEntry::first_segment_sequence`].
    pub sequence: u64,
    pub key: String,
    pub archived_at: u64,
    /// Every file in the object, in the order their bytes are concatenated.
    pub files: Vec<SidecarFile>,
    pub compressed_bytes: u64,
    /// Whether it is a whole copy of the directory (taken after a snapshot)
    /// rather than the changes since the last shipment: after a snapshot,
    /// or the first of a generation. Applied, it replaces the directory.
    #[serde(default)]
    pub full: bool,
    /// The database's generation when it was captured
    /// (`crate::core::database::generation`): a restore applies only its
    /// copy's own. None from a build before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
}

/// One file of a [`SidecarShipment`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SidecarFile {
    /// Relative to the sidecar directory, `/`-separated.
    pub name: String,
    /// Where its bytes go. A whole file is written from 0 and replaces what
    /// is there; otherwise they are the bytes appended since the last
    /// shipment, from this offset.
    pub offset: u64,
    /// How many bytes of the object are this file's.
    pub len: u64,
    #[serde(default)]
    pub whole: bool,
    /// The file was deleted (a vault dropped); it carries no bytes.
    #[serde(default)]
    pub removed: bool,
}

/// A generation fence in an archived bundle
/// (`crate::core::database::generation`): from here the database's files are
/// of another generation.
///
/// A `created` one starts the database empty and replays like any record. A
/// `replaced` one does not replay: the records before it describe files that
/// are not there after it, so a restore or a standby past it has to start
/// from a snapshot taken after it ([`Manifest::blocking_fence`]).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArchivedFence {
    /// As in [`SegmentEntry::database`].
    pub database: String,
    /// The bundle it is in.
    pub segment_sequence: u64,
    pub archived_at: u64,
    /// `created` or `replaced`.
    pub kind: String,
    /// The generation it starts.
    pub generation: String,
    /// The commit sequence of the marker that committed it.
    pub lsn: u64,
}

impl ArchivedFence {
    pub fn replaced(&self) -> bool {
        self.kind != "created"
    }
}

/// One database's generation as a snapshot copied it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbGeneration {
    pub database: String,
    pub generation: String,
}

impl Manifest {
    pub fn new(instance_id: String) -> Self {
        Self {
            version: MANIFEST_VERSION,
            instance_id,
            source_location: String::new(),
            updated_at: super::timeutil::now_unix(),
            last_rollover_at: 0,
            last_verify_at: 0,
            last_verify_ok: false,
            segment_sequence_high: 0,
            snapshots: Vec::new(),
            segments: Vec::new(),
            cuts: Vec::new(),
            fences: Vec::new(),
            sidecars: Vec::new(),
            copied_from: None,
            encryption: None,
            sealed: None,
            marks: Vec::new(),
        }
    }

    /// Records a cut, unless it says nothing the newest one does not. Returns
    /// whether it did.
    pub fn record_cut(&mut self, cut: LogCut) -> bool {
        if self.cuts.last().is_some_and(|last| last.lsns == cut.lsns) {
            return false;
        }
        self.cuts.push(cut);
        true
    }

    pub fn decode(bytes: &[u8]) -> std::io::Result<Self> {
        Self::decode_understanding(bytes, MANIFEST_VERSION)
    }

    /// `decode` as a build that understands versions up to `understood` would
    /// run it. Separate so a test can play the part of an older reader.
    pub fn decode_understanding(bytes: &[u8], understood: u32) -> std::io::Result<Self> {
        let manifest = Self::decode_outer(bytes, understood)?;
        if manifest.sealed.is_some() || manifest.encryption.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "the backup catalogue is encrypted: give its key provider with --s3-encryption-key",
            ));
        }
        Ok(manifest)
    }

    /// The catalogue as it is stored, which for an encrypted one is only its
    /// envelope: `backup::crypt` opens it.
    pub(super) fn decode_outer(bytes: &[u8], understood: u32) -> std::io::Result<Self> {
        let manifest: Manifest = serde_json::from_slice(bytes)
            .map_err(|e| std::io::Error::other(format!("backup manifest is unreadable: {e}")))?;
        if manifest.version > understood {
            return Err(std::io::Error::other(format!(
                "backup manifest is version {} but this build understands {}",
                manifest.version, understood
            )));
        }
        Ok(manifest)
    }

    /// The lowest version that describes this catalogue faithfully: 2 once any
    /// snapshot keeps files outside its archive, 1 otherwise — so a server that
    /// never takes an incremental snapshot keeps writing catalogues an older
    /// build can still restore from.
    pub fn required_version(&self) -> u32 {
        let sealed = |files: &[String]| files.iter().any(|f| f.starts_with(SEALED_NAMES_PREFIX));
        if self.sealed.is_some() {
            8
        } else if self.snapshots.iter().any(|s| s.objects.iter().any(|o| !o.pieces.is_empty())) {
            7
        } else if self.snapshots.iter().any(|s| sealed(&s.files)) || self.segments.iter().any(|s| sealed(&s.files)) {
            6
        } else if self.fences.iter().any(|f| !self.fence_is_a_beginning(f)) {
            5
        } else if self.snapshots.iter().any(|s| !s.cold_tables.is_empty()) {
            4
        } else if self.snapshots.iter().any(|s| !s.locations.is_empty()) || !self.cuts.is_empty() {
            3
        } else if self.snapshots.iter().any(|s| !s.objects.is_empty()) {
            2
        } else {
            1
        }
    }

    /// Whether `fence` is only where its database's archived history begins:
    /// the `created` fence every database's log opens with, with nothing of
    /// that name archived before it. A version-4 reader replaying from there
    /// starts from the same empty directory the fence would give it, and
    /// skips the fence record itself (file id 0 names no file), so such a
    /// fence alone keeps a catalogue at the version its other contents need.
    /// A `created` fence over a name that held a database before, or any
    /// `replaced` one, needs version 5.
    fn fence_is_a_beginning(&self, fence: &ArchivedFence) -> bool {
        if fence.replaced() {
            return false;
        }
        let db = fence.database.as_str();
        let earlier_fence = self
            .fences
            .iter()
            .any(|f| f.database == db && (f.segment_sequence, f.lsn) < (fence.segment_sequence, fence.lsn));
        let earlier_bundle = self.segments.iter().any(|s| s.database == db && s.sequence < fence.segment_sequence);
        // The fence is the first commit in its bundle.
        let first_in_bundle = self
            .segments
            .iter()
            .find(|s| s.database == db && s.sequence == fence.segment_sequence)
            .is_some_and(|s| s.first_lsn == 0 || s.first_lsn >= fence.lsn);
        // No snapshot copied another generation under this name.
        let other_generation = self
            .snapshots
            .iter()
            .any(|snap| snap.generation_of(db).is_some_and(|g| g != fence.generation));
        !earlier_fence && !earlier_bundle && first_in_bundle && !other_generation
    }

    pub fn encode(&self) -> Vec<u8> {
        // The version is derived, never carried over: a catalogue that gained
        // its first incremental snapshot must stop being readable by a build
        // that would restore it without those files.
        let mut stamped = self.clone();
        stamped.version = self.required_version();
        // Pretty-printed: it is read by operators at least as often as by the
        // engine, and the size difference on an object this small is noise.
        serde_json::to_vec_pretty(&stamped).expect("a manifest is always serialisable")
    }

    /// Every content object any snapshot can reuse, by content hash.
    ///
    /// A snapshot reuses an object only if its bytes hash the same as the file
    /// it is copying *and* have the same length, so an object found here is
    /// byte-for-byte what a fresh upload would have stored.
    pub fn reusable_objects(&self) -> std::collections::HashMap<(String, u64), String> {
        let mut out = std::collections::HashMap::new();
        for snapshot in &self.snapshots {
            for object in &snapshot.objects {
                if object.pieces.is_empty() {
                    out.entry((object.sha256.clone(), object.len))
                        .or_insert_with(|| object.key.clone());
                }
                for piece in &object.pieces {
                    out.entry((piece.sha256.clone(), piece.len))
                        .or_insert_with(|| piece.key.clone());
                }
            }
        }
        out
    }

    /// Every object this catalogue names. One reused by several snapshots
    /// comes once for each.
    pub fn object_keys(&self) -> impl Iterator<Item = &str> {
        self.snapshots
            .iter()
            .flat_map(|s| s.keys())
            .chain(self.segments.iter().map(|s| s.key.as_str()))
            .chain(self.sidecars.iter().map(|s| s.key.as_str()))
    }

    /// This catalogue for its objects under another prefix.
    pub fn rebased(&self, from: &str, to: &str) -> Self {
        let mut out = self.clone();
        let rebase = |key: &mut String| {
            if let Some(rest) = key.strip_prefix(from).filter(|_| !key.is_empty()) {
                *key = format!("{to}{rest}");
            }
        };
        for snapshot in &mut out.snapshots {
            rebase(&mut snapshot.key);
            for object in &mut snapshot.objects {
                rebase(&mut object.key);
                object.pieces.iter_mut().for_each(|p| rebase(&mut p.key));
            }
        }
        out.segments.iter_mut().for_each(|s| rebase(&mut s.key));
        out.sidecars.iter_mut().for_each(|s| rebase(&mut s.key));
        out
    }

    /// Snapshots newest first.
    ///
    /// Ordered by `sequence`, which is monotonic; the timestamp and commit
    /// sequence only break ties among entries written before `sequence`
    /// existed. Sorting on `finished_at` alone is wrong — see
    /// [`SnapshotEntry::sequence`].
    pub fn snapshots_newest_first(&self) -> Vec<&SnapshotEntry> {
        let mut ordered: Vec<&SnapshotEntry> = self.snapshots.iter().collect();
        ordered.sort_by_key(|s| std::cmp::Reverse((s.sequence, s.finished_at, s.end_lsn)));
        ordered
    }

    /// The sequence a new snapshot should take.
    pub fn next_snapshot_sequence(&self) -> u64 {
        self.snapshots
            .iter()
            .map(|s| s.sequence + 1)
            .max()
            .unwrap_or(0)
    }

    /// The sequence a newly archived bundle should take.
    ///
    /// Past the high-water mark as well as past everything still listed, so
    /// pruning cannot make the counter repeat itself.
    pub fn next_segment_sequence(&self) -> u64 {
        self.segments
            .iter()
            .map(|s| s.sequence + 1)
            .max()
            .unwrap_or(0)
            .max(self.segment_sequence_high)
    }

    /// Records an archived bundle and moves the high-water mark past it.
    ///
    /// The only way a segment should enter the catalogue — pushing onto
    /// `segments` directly leaves the counter free to rewind on the next prune.
    pub fn record_segment(&mut self, segment: SegmentEntry) {
        self.segment_sequence_high = self.segment_sequence_high.max(segment.sequence + 1);
        self.segments.push(segment);
    }

    /// Records a sidecar shipment, moving the high-water mark past it as
    /// [`Self::record_segment`] does: it took its sequence from the same
    /// counter.
    pub fn record_sidecars(&mut self, shipment: SidecarShipment) {
        self.segment_sequence_high = self.segment_sequence_high.max(shipment.sequence + 1);
        self.sidecars.push(shipment);
    }

    /// The newest snapshot that is a legal starting point for `target`.
    ///
    /// A snapshot can only serve a recovery target at or after the point it
    /// finished: its files are a fuzzy copy made consistent by replaying the
    /// log through `end_lsn`, so stopping short of that leaves the copy
    /// half-updated. Recovering to an *earlier* point needs an earlier
    /// snapshot, which is the whole reason more than one is retained.
    pub fn snapshot_for(&self, target: &RecoveryTarget) -> Option<&SnapshotEntry> {
        let usable = |s: &&SnapshotEntry| match target {
            RecoveryTarget::Latest => true,
            RecoveryTarget::Lsn(lsn) => s.end_lsn <= *lsn,
            RecoveryTarget::Time(unix) => s.finished_at <= *unix,
            RecoveryTarget::Snapshot(id) => &s.id == id,
            RecoveryTarget::Mark(name) => self.mark(name).is_some_and(|m| m.cut().serves(s)),
        };
        self.snapshots_newest_first()
            .into_iter()
            .find(|s| usable(s))
    }

    /// One log's bundles, in the order they were cut.
    ///
    /// By sequence alone, which is the order the bundles were archived in and
    /// therefore the order their records were written in. Commit sequences
    /// cannot order these: each database counts its own.
    /// The commit sequence `RESTORE … AT TIME unix` replays `database`
    /// through, to be cut there by commit time (`wal::TimeCut`).
    ///
    /// Without commit times a bundle's commits can only be placed by when it
    /// was archived, so the last bundle archived at or before the instant
    /// was the end, and every commit made before the instant but archived
    /// after it was left out ([`RecoveryTarget::Time`]). With them, the
    /// bundles archived after the instant are taken as well, up to the
    /// first holding a commit stamped after it, and the replay's time cut
    /// leaves out what came later. A bundle without stamps (an older build,
    /// `--wal-commit-time off`) ends the walk: its commits cannot be placed.
    pub fn time_ceiling(&self, snapshot: &SnapshotEntry, database: &str, unix: u64) -> Option<u64> {
        let mut ceiling = RecoveryTarget::Time(unix).resolve_lsn_for(self, snapshot, database)?;
        let instant = unix.saturating_mul(1_000_000);
        for segment in self.segments_for(database).into_iter().filter(|s| s.archived_at > unix) {
            if segment.last_lsn == 0 {
                continue;
            }
            let Some(stamp) = segment.last_commit_micros else { break };
            ceiling = ceiling.max(segment.last_lsn);
            if stamp > instant {
                break;
            }
        }
        Some(ceiling)
    }

    pub fn segments_for(&self, database: &str) -> Vec<&SegmentEntry> {
        let mut ordered: Vec<&SegmentEntry> = self
            .segments
            .iter()
            .filter(|s| s.database == database)
            .collect();
        ordered.sort_by_key(|s| s.sequence);
        ordered
    }

    /// Every log the catalogue holds bundles for, root first.
    pub fn databases_with_segments(&self) -> Vec<String> {
        let mut names: Vec<String> = Vec::new();
        for segment in &self.segments {
            if !names.contains(&segment.database) {
                names.push(segment.database.clone());
            }
        }
        names.sort();
        names
    }

    /// Segments in log order.
    pub fn segments_ordered(&self) -> Vec<&SegmentEntry> {
        let mut ordered: Vec<&SegmentEntry> = self.segments.iter().collect();
        // `first_lsn` is assigned by a single monotonic counter, so it totally
        // orders segments. A segment holding no commit at all reports zero for
        // both bounds and is ordered by the sequence it was cut at instead.
        ordered.sort_by_key(|s| (s.first_lsn, s.sequence));
        ordered
    }
}

/// One snapshot: a whole database directory in a single compressed object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub id: String,
    /// Order this snapshot was taken in.
    ///
    /// Wall-clock time cannot order snapshots on its own: `finished_at` has
    /// one-second granularity, so two snapshots taken inside the same second
    /// compare equal, and a stable sort then leaves the *oldest* first — which
    /// would have retention delete the newest and `LATEST` resolve to an older
    /// one. A counter that only ever goes up removes the question, and it also
    /// survives a clock stepped backwards by NTP.
    #[serde(default)]
    pub sequence: u64,
    pub key: String,
    /// Unix seconds when the copy started and when it finished. The window
    /// between them is the span whose log records the restore must replay.
    pub started_at: u64,
    pub finished_at: u64,
    /// Commit sequence at the moment the copy started.
    ///
    /// Of the database at the location itself. Every log's window, that one
    /// included, is in [`Self::windows`]; these two fields stay because they
    /// are what catalogues written before sub-database logs were archived
    /// carry, and what a reader of an older build understands.
    pub start_lsn: u64,
    /// Commit sequence at the moment the copy finished. Replaying the log
    /// through here is what makes the fuzzy copy consistent.
    pub end_lsn: u64,
    /// Sequence of the first archived bundle that can hold anything this
    /// snapshot needs: every bundle in its copy window has `sequence >= this`.
    ///
    /// Recorded because the commit sequence cannot answer the question. See
    /// [`segment_needed_by`]. `None` for catalogues written before this field
    /// existed.
    #[serde(default)]
    pub first_segment_sequence: Option<u64>,
    /// The copy window of every log under the location, the root's included.
    ///
    /// Each database created with `CREATE DATABASE` keeps its own log and its
    /// own commit sequence, so one pair of numbers cannot describe them. Empty
    /// for a catalogue written before they were archived, in which case only
    /// the root's window is known.
    #[serde(default)]
    pub windows: Vec<LogWindow>,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
    pub file_count: u32,
    /// zstd level the object was written at, recorded for diagnosis only —
    /// decompression does not need to be told.
    pub compression_level: i32,
    /// Files the snapshot holds, for `SHOW BACKUPS` and for telling an
    /// operator what a restore is about to produce.
    #[serde(default)]
    pub files: Vec<String>,
    /// Files kept as objects of their own rather than inside `key`'s archive.
    ///
    /// An incremental snapshot stores a large file this way, and a later
    /// snapshot whose copy of the file hashes the same references the same
    /// object instead of uploading it again — so `key` here may name an
    /// object an *earlier* snapshot wrote. Retention therefore deletes an
    /// object only once no surviving snapshot references it
    /// ([`Manifest::plan_retention`]). Empty for a full snapshot, and for
    /// every snapshot written before this existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub objects: Vec<FileObject>,
    /// Storage locations outside the database directory that this snapshot
    /// copied, because tables were placed on them.
    ///
    /// Each location's files are named `<key>/<file>` in [`Self::files`] and in
    /// the archive, and its log is the stream `key` in [`Self::windows`] and
    /// [`SegmentEntry::database`]. Empty for a snapshot of a database with no
    /// such location, and for every snapshot written before they were copied
    /// — whose restores drop those tables, loudly, as they always did.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locations: Vec<PoolLocation>,
    /// Tables on a key/value store that this snapshot copied, as one
    /// crash-consistent cut taken at [`Self::cold_copied_at`].
    ///
    /// They have no log, so a restore brings them back as of that moment
    /// whatever point in time it replays the rest to, and as tables in the
    /// restored directory rather than on the store. Their files are named in
    /// [`Self::files`] like any other table's. Empty for every snapshot
    /// written before they were copied, which left them out.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cold_tables: Vec<ColdTable>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cold_copied_at: Option<u64>,
    /// Tables this snapshot does not contain, and why. A restore brings none
    /// of them back, so a snapshot with any is not a complete backup.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uncovered: Vec<UncoveredTable>,
    /// The generation of each database the snapshot copied, when it had one.
    /// Empty for a snapshot taken before generations.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub generations: Vec<DbGeneration>,
    /// How many snapshots in a row, this one included, could reuse what an
    /// earlier one stored: 0 for a full snapshot, which reuses nothing. What
    /// `--s3-full-every` counts.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub incremental_depth: u32,
    /// When the full snapshot this one builds on finished; 0 for a full one,
    /// and for one taken before this was recorded.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub full_at: u64,
}

fn is_zero<T: Default + PartialEq>(n: &T) -> bool {
    *n == T::default()
}

impl SnapshotEntry {
    /// Every object a restore of this snapshot reads, but the log's.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.key.as_str()).chain(self.objects.iter().flat_map(FileObject::keys))
    }

    /// The snapshots before this one whose objects it reuses: none for a full
    /// one. Told by the object names, `snapshots/<id>/…`.
    pub fn reuses(&self) -> std::collections::BTreeSet<&str> {
        self.objects
            .iter()
            .flat_map(FileObject::keys)
            .filter_map(|key| key.rsplit('/').nth(1))
            .filter(|id| *id != self.id)
            .collect()
    }
}

/// A table on a key/value store, copied into a snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColdTable {
    /// The database's directory relative to the backed-up one; empty for the
    /// root database.
    pub database: String,
    pub table: String,
    pub store: String,
    pub bytes: u64,
}

/// A table a snapshot could not contain.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UncoveredTable {
    pub database: String,
    pub table: String,
    pub reason: String,
}

impl UncoveredTable {
    /// `table`, or `database/table` outside the root database.
    pub fn qualified(&self) -> String {
        if self.database.is_empty() { self.table.clone() } else { format!("{}/{}", self.database, self.table) }
    }
}

/// A storage location outside the database directory, as a snapshot carried it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PoolLocation {
    /// Stream key and archive directory: `~loc-` and a hash of `path`. Never a
    /// relative path, so it cannot be mistaken for a database created inside
    /// the directory.
    pub key: String,
    /// The location's absolute path at the source, which is where an in-place
    /// restore puts its files back.
    pub path: String,
}

/// One file of a snapshot stored as its own compressed object.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileObject {
    /// Relative path in the database directory, as in [`SnapshotEntry::files`].
    pub name: String,
    /// Uncompressed length.
    pub len: u64,
    /// Hex SHA-256 of the uncompressed bytes. Checked on restore.
    pub sha256: String,
    /// The object holding the zstd-compressed bytes. Empty when the file is
    /// stored in [`FileObject::pieces`].
    pub key: String,
    /// The file as consecutive pieces, each its own object, when it was
    /// larger than one piece (`--s3-incremental-chunk-mb`). A later snapshot
    /// then uploads only the pieces whose bytes changed: a table that only
    /// grew costs its last piece and the new ones, not the whole file.
    ///
    /// With pieces, `sha256` is empty and every piece is checked on its own:
    /// together they are exactly the file's `len` bytes. Version 7.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pieces: Vec<Piece>,
}

impl FileObject {
    /// Every object this file is restored from.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        let whole = self.pieces.is_empty().then_some(self.key.as_str());
        whole.into_iter().chain(self.pieces.iter().map(|p| p.key.as_str()))
    }
}

/// One stretch of a [`FileObject`] stored as its own compressed object.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Piece {
    /// Uncompressed length.
    pub len: u64,
    /// Hex SHA-256 of the uncompressed bytes. Checked on restore.
    pub sha256: String,
    /// The object holding the zstd-compressed bytes.
    pub key: String,
}

/// What one log had to be replayed through for a snapshot to be consistent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogWindow {
    /// `""` for the database at the location itself, otherwise the
    /// subdirectory it lives in.
    pub database: String,
    /// Commit sequence when the copy started and when it finished. Replay
    /// through `end_lsn` is what makes this database's files consistent.
    pub start_lsn: u64,
    pub end_lsn: u64,
}

/// Every log's commit sequence at one instant.
///
/// A transaction that writes a table on a storage location logs its rows in
/// the location's log and its outcome in its database's log. Replayed each to
/// its own end, the two can disagree: an outcome whose rows are missing, or
/// rows under an id the restored status never recorded — which the restored
/// database can hand out again, and a commit under it would make those rows
/// visible. A snapshot carrying locations therefore stops every log at one cut
/// (see [`RecoveryTarget::resolve_cut`]). How one is read is in
/// `BackupService::read_cut`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogCut {
    /// Recorded only once every bundle holding records through the cut was,
    /// and those all have a lower sequence than this.
    pub segment_sequence: u64,
    /// Unix seconds it was recorded: what `AT TIME` resolves against.
    pub archived_at: u64,
    pub lsns: Vec<CutLsn>,
}

/// One log's place in a [`LogCut`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CutLsn {
    /// As in [`SegmentEntry::database`].
    pub database: String,
    /// `None` for a log that was not open at the cut: nothing was being written
    /// to it, so everything it archived is before the cut.
    pub lsn: Option<u64>,
}

impl LogCut {
    /// The snapshot's own window ends, which `take_snapshot` reads as a cut.
    pub fn from_windows(snapshot: &SnapshotEntry) -> Self {
        LogCut {
            segment_sequence: snapshot.first_segment_sequence.unwrap_or(0),
            archived_at: snapshot.finished_at,
            lsns: snapshot
                .windows
                .iter()
                .map(|w| CutLsn {
                    database: w.database.clone(),
                    lsn: Some(w.end_lsn),
                })
                .collect(),
        }
    }

    /// Where one log's replay stops at this cut. A log the cut does not name
    /// did not exist yet, so none of it is before the cut.
    pub fn ceiling_for(&self, database: &str) -> Option<u64> {
        match self.lsns.iter().find(|l| l.database == database) {
            Some(l) => l.lsn,
            None => Some(0),
        }
    }

    /// Whether `snapshot` can be replayed to this cut: taken after it, and at
    /// or past every window end, below which its copy is not yet consistent.
    pub fn serves(&self, snapshot: &SnapshotEntry) -> bool {
        self.segment_sequence >= snapshot.first_segment_sequence.unwrap_or(0)
            && snapshot.windows.iter().all(|w| {
                self.lsns
                    .iter()
                    .find(|l| l.database == w.database)
                    .is_some_and(|l| l.lsn.is_none_or(|lsn| lsn >= w.end_lsn))
            })
    }
}

/// A bundle of archived log segments in a single compressed object.
///
/// Segments are bundled rather than uploaded one at a time because a busy
/// database cuts one per checkpoint, and a `PUT` each would make the request
/// count scale with write volume instead of with time.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentEntry {
    /// Order the bundle was cut in, which breaks ties between empty segments.
    ///
    /// Allocated from one counter across every log in the installation, so a
    /// snapshot's [`SnapshotEntry::first_segment_sequence`] bounds all of them
    /// at once.
    pub sequence: u64,
    /// Which log this bundle was cut from: `""` for the database at the
    /// location itself, otherwise the subdirectory of the database created
    /// with `CREATE DATABASE`.
    ///
    /// Bundles are never concatenated across this boundary. Each database has
    /// its own log, its own commit sequence, and — because a file id is a hash
    /// of the file's *name* — its own id space: two databases both holding
    /// `users.db` name it identically, so replaying one's records against the
    /// other's files would write the wrong bytes into the wrong table.
    #[serde(default)]
    pub database: String,
    pub key: String,
    pub archived_at: u64,
    /// Lowest and highest commit sequence any record in the bundle belongs to.
    /// Zero for a bundle that contains no commit marker at all.
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
    /// How many cut segments the bundle holds, concatenated in log order.
    pub segment_count: u32,
    /// The name of every file the bundle's records write to, as the log
    /// derives their ids ([`crate::core::wal::file_id_for_name`]). A record
    /// names its file only by id, and a restore resolved ids against the
    /// files the snapshot holds: a table created after the snapshot had none,
    /// so every record of it was skipped and the table did not come back.
    /// Absent from a catalogue written before it existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// The latest commit time stamped in the bundle, Unix microseconds
    /// (`wal::scan_commit_times`). `None` for a bundle whose log carries no
    /// stamps (written before them, or with `--wal-commit-time off`), whose
    /// commits `AT TIME` can then place only by when the bundle was
    /// archived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit_micros: Option<u64>,
}

/// How the id of a snapshot ends that was taken because a change needed one
/// (a table moved, a database restored, branched or made), rather than by
/// the schedule or on request. Told by the id, which every reader keeps as it
/// is, so the catalogue's format is what it was.
pub const CHANGE_SNAPSHOT: &str = "-change";

impl SnapshotEntry {
    /// Whether it was taken because a change needed one: see
    /// [`CHANGE_SNAPSHOT`].
    pub fn is_for_change(&self) -> bool {
        self.id.ends_with(CHANGE_SNAPSHOT)
    }

    /// Whether it copied `database`.
    fn names(&self, database: &str) -> bool {
        self.windows.iter().any(|w| w.database == database) || self.generation_of(database).is_some()
    }

    /// The generation the snapshot copied of `database`, if it recorded one.
    pub fn generation_of(&self, database: &str) -> Option<&str> {
        self.generations
            .iter()
            .find(|g| g.database == database)
            .map(|g| g.generation.as_str())
    }

    /// This snapshot's copy window for one log.
    ///
    /// The root's window falls back to `start_lsn`/`end_lsn`, which is where a
    /// catalogue written before `windows` existed keeps it.
    pub fn window_for(&self, database: &str) -> Option<LogWindow> {
        if let Some(window) = self.windows.iter().find(|w| w.database == database) {
            return Some(window.clone());
        }
        if database.is_empty() {
            return Some(LogWindow {
                database: String::new(),
                start_lsn: self.start_lsn,
                end_lsn: self.end_lsn,
            });
        }
        None
    }
}

impl Manifest {
    /// `database`'s fences a replay from `snapshot` reaches, in log order:
    /// those in the bundles it replays, past the one that started the
    /// generation it copied.
    pub fn fences_after(&self, snapshot: &SnapshotEntry, database: &str) -> Vec<&ArchivedFence> {
        let needed: std::collections::HashSet<u64> = self
            .segments_for(database)
            .into_iter()
            .filter(|s| segment_needed_by(snapshot, s))
            .map(|s| s.sequence)
            .collect();
        let mut fences: Vec<&ArchivedFence> = self
            .fences
            .iter()
            .filter(|f| f.database == database && needed.contains(&f.segment_sequence))
            .collect();
        fences.sort_by_key(|f| (f.segment_sequence, f.lsn));
        match snapshot
            .generation_of(database)
            .and_then(|g| fences.iter().position(|f| f.generation == g))
        {
            Some(own) => fences.split_off(own + 1),
            None => fences,
        }
    }

    /// The first fence no replay from `snapshot` can cross before reaching
    /// the target, for any database: `ceiling_for` is where each database's
    /// replay stops (`None`: everything archived).
    pub fn blocking_fence(
        &self,
        snapshot: &SnapshotEntry,
        databases: &[String],
        ceiling_for: impl Fn(&str) -> Option<u64>,
    ) -> Option<&ArchivedFence> {
        databases
            .iter()
            .filter_map(|database| {
                let ceiling = ceiling_for(database);
                self.fences_after(snapshot, database)
                    .into_iter()
                    .find(|f| f.replaced() && ceiling.is_none_or(|c| f.lsn <= c))
            })
            .min_by_key(|f| (f.archived_at, f.segment_sequence))
    }

    /// The first snapshot taken after `fence`: one that copied the
    /// generation the fence started, or a later one of that database.
    pub fn first_snapshot_after(&self, fence: &ArchivedFence) -> Option<&SnapshotEntry> {
        let later: std::collections::HashSet<&str> = self
            .fences
            .iter()
            .filter(|f| f.database == fence.database && (f.segment_sequence, f.lsn) >= (fence.segment_sequence, fence.lsn))
            .map(|f| f.generation.as_str())
            .collect();
        self.snapshots_newest_first()
            .into_iter()
            .rev()
            .find(|s| s.generation_of(&fence.database).is_some_and(|g| later.contains(g)))
    }

    /// Why a target past `fence` cannot be restored from `snapshot`, naming
    /// the nearest points that can.
    pub fn describe_fence(&self, snapshot: &SnapshotEntry, fence: &ArchivedFence) -> String {
        let database = if fence.database.is_empty() { "the default database".to_string() } else { format!("database {}", fence.database) };
        let before = fence.archived_at.saturating_sub(1);
        let earlier = if before >= snapshot.finished_at {
            format!(
                "restore to AT TIME '{}' or earlier (from snapshot {})",
                super::timeutil::format_rfc3339(before),
                snapshot.id
            )
        } else {
            format!("restore to snapshot {} itself or to an earlier point", snapshot.id)
        };
        let later = match self.first_snapshot_after(fence) {
            Some(after) => format!(
                "or to AT TIME '{}' or later, which starts from snapshot {} taken after it",
                super::timeutil::format_rfc3339(after.finished_at),
                after.id
            ),
            None => "no snapshot has been taken since it yet (the backup takes one after such a change); a point after it becomes restorable once one has".to_string(),
        };
        format!(
            "{database}'s files changed at LSN {} (archived {}) in a way its log does not describe \
             (generation {}), and snapshot {} is from before it, so no replay from it reaches the \
             target. Restoring across it would produce a database that is quietly wrong. Instead, \
             {earlier}; {later}",
            fence.lsn,
            super::timeutil::format_rfc3339(fence.archived_at),
            fence.generation,
            snapshot.id
        )
    }
}

/// What a retention pass took out of the catalogue ([`Manifest::retire`]).
pub(super) struct Retired {
    pub(super) snapshots: Vec<SnapshotEntry>,
    segments: Vec<SegmentEntry>,
    fences: Vec<ArchivedFence>,
    marks: Vec<super::marks::BackupMark>,
    sidecars: Vec<SidecarShipment>,
    /// Object keys to delete.
    pub(super) doomed: Vec<String>,
}

/// Removes what `keep` declines from `list`, and returns it.
fn take_out<T>(list: &mut Vec<T>, keep: impl Fn(&T) -> bool) -> Vec<T> {
    let (kept, out) = std::mem::take(list).into_iter().partition(keep);
    *list = kept;
    out
}

/// What a retention pass decided.
pub struct RetentionPlan {
    /// Snapshots to keep, newest first.
    pub snapshots: Vec<SnapshotEntry>,
    /// Segment bundles to keep, in log order.
    pub segments: Vec<SegmentEntry>,
    /// Cuts a surviving snapshot can still be restored to.
    pub cuts: Vec<LogCut>,
    /// Object keys to delete.
    pub doomed: Vec<String>,
}

impl Manifest {
    /// Applies [`Self::plan_retention_with`] to this catalogue. `None` when
    /// it removes nothing.
    pub(super) fn retire(
        &mut self,
        keep: usize,
        changes: usize,
        pinned: &std::collections::HashSet<String>,
    ) -> Option<Retired> {
        let plan = self.plan_retention_with(keep, changes, pinned);
        if plan.doomed.is_empty() {
            return None;
        }
        let survives = |s: &SnapshotEntry| plan.snapshots.iter().any(|kept| kept.id == s.id);
        let snapshots = take_out(&mut self.snapshots, survives);
        self.snapshots = plan.snapshots;
        let needed: std::collections::HashSet<String> = plan.segments.iter().map(|s| s.key.clone()).collect();
        let segments = take_out(&mut self.segments, |s| needed.contains(&s.key));
        self.segments = plan.segments;
        // A fence goes with the bundle it is in: one whose bundle no
        // survivor replays is behind every snapshot kept.
        let kept: std::collections::HashSet<u64> = self.segments.iter().map(|s| s.sequence).collect();
        let fences = take_out(&mut self.fences, |f| kept.contains(&f.segment_sequence));
        // A mark no snapshot kept can be restored to goes with them.
        let served: Vec<String> =
            self.marks.iter().filter(|m| self.snapshot_for_mark(m).is_some()).map(|m| m.name.clone()).collect();
        let marks = take_out(&mut self.marks, |m| served.contains(&m.name));
        // A sidecar shipment below every kept snapshot's first sequence
        // is applied by no restore: each starts from its snapshot's
        // full shipment, which is at or above it.
        let floors: Option<Vec<u64>> = self.snapshots.iter().map(|s| s.first_segment_sequence).collect();
        let sidecars = match floors.and_then(|f| f.into_iter().min()) {
            Some(floor) => take_out(&mut self.sidecars, |s| s.sequence >= floor),
            None => Vec::new(),
        };
        let mut doomed = plan.doomed;
        doomed.extend(sidecars.iter().map(|s| s.key.clone()));
        Some(Retired { snapshots, segments, fences, marks, sidecars, doomed })
    }

    /// Undoes [`Self::retire`], whatever was added since.
    pub(super) fn put_back(&mut self, retired: Retired) {
        self.snapshots.extend(retired.snapshots);
        self.snapshots = self.snapshots_newest_first().into_iter().cloned().collect();
        self.segments.extend(retired.segments);
        self.segments = self.segments_ordered().into_iter().cloned().collect();
        self.fences.splice(0..0, retired.fences);
        self.marks.splice(0..0, retired.marks);
        self.sidecars.splice(0..0, retired.sidecars);
    }

    /// Decides what retention would remove, without removing it.
    ///
    /// Separated from the deletion so the rule can be tested without a network:
    /// this is the one function in the feature whose bug is silent. Deleting a
    /// segment that a surviving snapshot still needs does not fail anything at
    /// the time — it produces a catalogue that looks healthy and a restore that
    /// cannot complete, discovered only when someone needs it.
    ///
    /// The rule: keep the `keep` newest snapshots, then keep every segment any
    /// one of them might replay — see [`segment_needed_by`] for which those are
    /// and why the bundle sequence rather than the commit sequence decides it.
    ///
    /// `keep` of 0 means unlimited and removes nothing.
    pub fn plan_retention(&self, keep: usize) -> RetentionPlan {
        self.plan_retention_with(keep, 0, &std::collections::HashSet::new())
    }

    /// [`Self::plan_retention`], with room for `changes` snapshots taken for
    /// a change beside the `keep` others ([`retained`]), and with those in
    /// `pinned`, which a restore is reading, kept whatever their age.
    pub fn plan_retention_with(
        &self,
        keep: usize,
        changes: usize,
        pinned: &std::collections::HashSet<String>,
    ) -> RetentionPlan {
        let ordered: Vec<SnapshotEntry> =
            self.snapshots_newest_first().into_iter().cloned().collect();
        let kept = if keep == 0 { Vec::new() } else { retained(&ordered, keep, changes, pinned) };

        if keep == 0 || kept.iter().all(|kept| *kept) {
            return RetentionPlan {
                snapshots: ordered,
                segments: self.segments_ordered().into_iter().cloned().collect(),
                cuts: self.cuts.clone(),
                doomed: Vec::new(),
            };
        }

        let (mut survivors, mut retired) = (Vec::new(), Vec::new());
        for (snapshot, kept) in ordered.into_iter().zip(kept) {
            if kept { survivors.push(snapshot) } else { retired.push(snapshot) }
        }

        // An object goes only when no survivor references it: a newer
        // incremental snapshot may be built on objects an older one wrote.
        let still_referenced: std::collections::HashSet<&str> = survivors
            .iter()
            .flat_map(|s| s.objects.iter().flat_map(FileObject::keys))
            .collect();
        let mut doomed: Vec<String> = Vec::new();
        for snapshot in &retired {
            for key in snapshot.objects.iter().flat_map(FileObject::keys) {
                if !still_referenced.contains(key) && !doomed.iter().any(|d| d == key) {
                    doomed.push(key.to_string());
                }
            }
        }
        doomed.extend(retired.into_iter().map(|s| s.key));

        let (segments, dropped): (Vec<SegmentEntry>, Vec<SegmentEntry>) = self
            .segments_ordered()
            .into_iter()
            .cloned()
            // Asked of every survivor rather than only the oldest: under the
            // sequence rule the oldest's floor is the lowest anyway, and under
            // the fallback a catalogue whose commit sequences restarted has no
            // one snapshot that reaches furthest back. Keeping what any of them
            // might need is the direction that cannot strand a restore.
            .partition(|s| {
                survivors
                    .iter()
                    .any(|snapshot| segment_needed_by(snapshot, s))
            });

        doomed.extend(dropped.into_iter().map(|s| s.key));

        // A cut no survivor can reach names bundles that just went.
        let cuts = self
            .cuts
            .iter()
            .filter(|cut| {
                survivors.iter().any(|s| {
                    s.first_segment_sequence
                        .is_none_or(|floor| cut.segment_sequence >= floor)
                })
            })
            .cloned()
            .collect();

        RetentionPlan {
            snapshots: survivors,
            segments,
            cuts,
            doomed,
        }
    }
}

/// Which of `ordered` (newest first) retention keeps, for a `keep` above 0.
///
/// The newest `keep` of any kind, and the newest `keep` taken by the schedule
/// or on request. With the first alone, a day of moves, restores or branches
/// in one database retired every older point any database of the location
/// could be restored to. With the second alone, a snapshot taken for a change
/// went from between two kept ones, and with it every point between that
/// change and the next kept snapshot, for every database.
///
/// Snapshots taken for a change that are older than the first and newer than
/// the oldest of the second are kept as well, `changes` of them. So never more
/// than `2 * keep + changes`, but for `pinned`. Past `changes` the one goes
/// that only copied databases for the first time, else the one whose databases
/// have the most such snapshots, the oldest of those first: the changes of one
/// database, or new databases, do not retire the only one another has.
fn retained(
    ordered: &[SnapshotEntry],
    keep: usize,
    changes: usize,
    pinned: &std::collections::HashSet<String>,
) -> Vec<bool> {
    let mut kept = vec![false; ordered.len()];
    // Where the oldest counted one kept is; past the end while fewer exist.
    let mut floor = ordered.len();
    for (n, (at, _)) in ordered.iter().enumerate().filter(|(_, s)| !s.is_for_change()).take(keep).enumerate() {
        kept[at] = true;
        if n + 1 == keep {
            floor = at;
        }
    }

    // Each with the databases that changed since the snapshot before it.
    let mut candidates: Vec<(usize, Changed)> =
        (keep.min(floor)..floor).filter(|at| ordered[*at].is_for_change()).map(|at| (at, changed(ordered, at))).collect();
    while candidates.len() > changes {
        let mut per_database: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
        for database in candidates.iter().flat_map(|(_, changed)| &changed.databases) {
            *per_database.entry(*database).or_default() += 1;
        }
        let victim = candidates
            .iter()
            .enumerate()
            .filter(|(_, (at, _))| !pinned.contains(&ordered[*at].id))
            .max_by_key(|(_, (at, changed))| {
                let most = changed.databases.iter().map(|d| per_database[*d]).min().unwrap_or(usize::MAX);
                (changed.only_new, most, *at)
            })
            .map(|(position, _)| position);
        let Some(victim) = victim else { break };
        candidates.remove(victim);
    }
    for (at, _) in candidates {
        kept[at] = true;
    }

    for (at, snapshot) in ordered.iter().enumerate() {
        kept[at] |= at < keep || pinned.contains(&snapshot.id);
    }
    kept
}

/// What a snapshot copied that the ones before it do not have ([`changed`]).
struct Changed<'a> {
    databases: Vec<&'a str>,
    /// None of them was in an earlier snapshot.
    only_new: bool,
}

/// The databases the snapshot at `at` of `ordered` (newest first) copied in
/// another generation than the snapshot before it, or for the first time.
fn changed(ordered: &[SnapshotEntry], at: usize) -> Changed<'_> {
    let snapshot = &ordered[at];
    let mut only_new = true;
    let databases = snapshot
        .windows
        .iter()
        .map(|w| w.database.as_str())
        .filter(|database| match ordered[at + 1..].iter().find(|earlier| earlier.names(database)) {
            None => true,
            Some(earlier) => {
                let other = earlier.generation_of(database) != snapshot.generation_of(database);
                only_new &= !other;
                other
            }
        })
        .collect();
    Changed { databases, only_new }
}

/// Whether `segment` can hold anything the copy window of `snapshot` needs.
///
/// The one rule both retention and restore ask, so they cannot disagree about
/// which bundles belong to a snapshot — a disagreement here deletes a bundle a
/// restore still downloads, or replays one it should not.
///
/// By bundle sequence, which the catalogue assigns and only ever increases.
/// Deliberately *not* by commit sequence: that counter lives in the log, and a
/// checkpoint discards the log, so a cleanly restarted server begins again at
/// zero. Two things follow, and both were observed in a live catalogue. A
/// snapshot taken before the first commit of a run records `start_lsn` 0, and
/// every bundle ever archived then compares as still needed — which is why a
/// rollover deleted the older snapshots and kept every segment behind them.
/// And a bundle written before the restart compares as *newer* than the
/// snapshot, so a restore replays records from an earlier life of the database
/// over the copy.
///
/// A snapshot written before the sequence was recorded has `None`, and falls
/// back to the commit sequence. That is the rule that over-keeps rather than
/// the one that deletes: those catalogues stay restorable, and the first
/// snapshot taken after an upgrade carries a sequence that lets retention
/// clear what they left behind.
pub fn segment_needed_by(snapshot: &SnapshotEntry, segment: &SegmentEntry) -> bool {
    match snapshot.first_segment_sequence {
        Some(floor) => segment.sequence >= floor,
        // A bundle holding no commit at all reports zero and is kept: it costs
        // almost nothing, and dropping it could strand records whose commit
        // marker landed in a neighbouring bundle.
        None => segment.last_lsn == 0 || segment.last_lsn >= snapshot.start_lsn,
    }
}

/// Where a restore should stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryTarget {
    /// Everything that has been archived.
    Latest,
    /// Through this commit sequence, inclusive. Exact: the cut is taken on the
    /// commit marker, so a transaction is wholly in or wholly out.
    Lsn(u64),
    /// Through the last commit at or before this instant (Unix seconds).
    ///
    /// Exact where the log carries commit times (`wal::FLAG_TIME`): the
    /// restore replays through [`Manifest::time_ceiling`] and cuts there by
    /// time. Where it does not, it resolves here, to the end of the last
    /// bundle archived at or before the instant.
    Time(u64),
    /// This snapshot exactly, with no log replay beyond making it consistent.
    Snapshot(String),
    /// Through a named mark, every log at its own sequence there. Exact.
    Mark(String),
}

impl RecoveryTarget {
    /// The commit sequence a restore should replay the root database through.
    ///
    /// `None` means "no ceiling" — replay everything available.
    pub fn resolve_lsn(&self, manifest: &Manifest, snapshot: &SnapshotEntry) -> Option<u64> {
        self.resolve_lsn_for(manifest, snapshot, "")
    }

    /// The commit sequence a restore should replay one database through.
    ///
    /// Each database counts its own commits, so a target cannot name one number
    /// that means the same thing to all of them. Only the shapes that *are*
    /// shared translate: a snapshot names each database's own window end, and
    /// an instant is an instant everywhere. `AT LSN` names a commit of the
    /// database at the location itself, and reaches the others through the
    /// moment that commit was archived — the same granularity `AT TIME` has,
    /// and the same one PostgreSQL's `recovery_target_time` has.
    pub fn resolve_lsn_for(
        &self,
        manifest: &Manifest,
        snapshot: &SnapshotEntry,
        database: &str,
    ) -> Option<u64> {
        // Below its window end a database's copy is not yet consistent, so a
        // target that lands earlier still has to replay that far.
        let window_end = snapshot
            .window_for(database)
            .map(|w| w.end_lsn)
            .unwrap_or(0);

        match self {
            RecoveryTarget::Latest => None,
            RecoveryTarget::Snapshot(_) => Some(window_end),
            // A restore at a mark takes its cut (`resolve_cut`) instead.
            RecoveryTarget::Mark(name) => manifest.mark(name).and_then(|m| m.cut().ceiling_for(database)),
            RecoveryTarget::Time(unix) => {
                let ceiling = manifest
                    .segments_for(database)
                    .into_iter()
                    .filter(|s| s.archived_at <= *unix)
                    .map(|s| s.last_lsn)
                    .max()
                    .unwrap_or(0);
                Some(ceiling.max(window_end))
            }
            RecoveryTarget::Lsn(lsn) if database.is_empty() => Some(*lsn),
            RecoveryTarget::Lsn(lsn) => {
                // The instant the root's ceiling reached S3. A target past
                // everything the root archived has no instant to stand on and
                // means "as far as this database goes", which is `None`.
                match manifest
                    .segments_for("")
                    .into_iter()
                    .filter(|s| s.last_lsn != 0 && s.last_lsn >= *lsn)
                    .map(|s| s.archived_at)
                    .min()
                {
                    Some(at) => {
                        RecoveryTarget::Time(at).resolve_lsn_for(manifest, snapshot, database)
                    }
                    None => None,
                }
            }
        }
    }

    /// The one cut every log of `snapshot` is replayed to, when they have to
    /// stop together: `None` when each can be resolved on its own, because the
    /// snapshot carries no storage location.
    ///
    /// The databases under a location are independent of each other — each
    /// has its own status and its own ids — but a location's log is not: the
    /// outcome of every transaction that wrote there is in its database's log.
    /// See [`LogCut`].
    ///
    /// `AT LSN` is refused: it names a commit of one log, and no cut was read
    /// at exactly that commit, so honouring it would replay that log past the
    /// point the others stop at — the inconsistency this exists to prevent —
    /// and stopping short instead would leave out commits the operator asked
    /// for.
    pub fn resolve_cut(
        &self,
        manifest: &Manifest,
        snapshot: &SnapshotEntry,
    ) -> std::io::Result<Option<LogCut>> {
        if let RecoveryTarget::Mark(name) = self {
            return Ok(manifest.mark(name).map(|m| m.cut()));
        }
        if snapshot.locations.is_empty() {
            return Ok(None);
        }
        let own = LogCut::from_windows(snapshot);
        let serving = manifest.cuts.iter().filter(|cut| cut.serves(snapshot));
        let chosen = match self {
            RecoveryTarget::Snapshot(_) | RecoveryTarget::Mark(_) => own,
            RecoveryTarget::Latest => serving.last().cloned().unwrap_or(own),
            RecoveryTarget::Time(unix) => serving
                .filter(|cut| cut.archived_at <= *unix)
                .last()
                .cloned()
                .unwrap_or(own),
            RecoveryTarget::Lsn(lsn) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "snapshot {} keeps tables on storage locations, whose logs can only be \
                         stopped together at the points the archive recorded; a restore to LSN \
                         {lsn} of one log cannot be made consistent. Restore to a time or to a \
                         snapshot instead.",
                        snapshot.id
                    ),
                ));
            }
        };
        Ok(Some(chosen))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(id: &str, finished_at: u64, end_lsn: u64) -> SnapshotEntry {
        // Sequence derived from the LSN so the fixtures stay in the order the
        // tests read them as being in.
        SnapshotEntry {
            incremental_depth: 0,
            full_at: 0,
            id: id.to_string(),
            sequence: end_lsn / 100,
            key: format!("snapshots/{id}.rdba.zst"),
            started_at: finished_at - 10,
            finished_at,
            start_lsn: end_lsn.saturating_sub(50),
            end_lsn,
            first_segment_sequence: None,
            windows: Vec::new(),
            compressed_bytes: 1,
            uncompressed_bytes: 2,
            file_count: 1,
            compression_level: 10,
            files: Vec::new(),
            objects: Vec::new(),
            locations: Vec::new(),
            cold_tables: Vec::new(),
            cold_copied_at: None,
            uncovered: Vec::new(),
            generations: Vec::new(),
        }
    }

    fn object(name: &str, key: &str) -> FileObject {
        FileObject {
            name: name.to_string(),
            len: 10,
            sha256: format!("hash-of-{key}"),
            key: key.to_string(),
            pieces: Vec::new(),
        }
    }

    fn pieced(name: &str, keys: &[&str]) -> FileObject {
        FileObject {
            name: name.to_string(),
            len: 10 * keys.len() as u64,
            sha256: String::new(),
            key: String::new(),
            pieces: keys
                .iter()
                .map(|key| Piece { len: 10, sha256: format!("hash-of-{key}"), key: key.to_string() })
                .collect(),
        }
    }

    /// A pieced file's pieces are kept while any survivor restores from them,
    /// and reusable one by one.
    #[test]
    fn retention_and_reuse_see_every_piece() {
        let mut m = manifest();
        let mut old = sequenced("old", 1_000, 0);
        old.objects = vec![pieced("t.db", &["snapshots/old/0.0.zst", "snapshots/old/0.1.zst"])];
        let mut new = sequenced("new", 2_000, 1);
        // The first piece unchanged, the second rewritten.
        new.objects = vec![pieced("t.db", &["snapshots/old/0.0.zst", "snapshots/new/0.1.zst"])];
        m.snapshots = vec![old, new];

        let reusable = m.reusable_objects();
        assert_eq!(
            reusable.get(&("hash-of-snapshots/old/0.0.zst".to_string(), 10)).map(String::as_str),
            Some("snapshots/old/0.0.zst")
        );
        assert!(reusable.contains_key(&("hash-of-snapshots/new/0.1.zst".to_string(), 10)));

        let plan = m.plan_retention(1);
        assert!(plan.doomed.contains(&"snapshots/old/0.1.zst".to_string()), "{:?}", plan.doomed);
        assert!(!plan.doomed.contains(&"snapshots/old/0.0.zst".to_string()), "{:?}", plan.doomed);
        assert!(!plan.doomed.iter().any(|d| d.is_empty()), "{:?}", plan.doomed);
    }

    /// A reader that knows whole-file objects but not pieces would restore a
    /// pieced file from its empty `key`: refused instead.
    #[test]
    fn a_reader_without_pieces_refuses_a_pieced_catalogue() {
        let mut m = manifest();
        m.snapshots[0].objects = vec![object("a.db", "snapshots/s1/0.zst")];
        assert_eq!(m.required_version(), 2);
        m.snapshots[0].objects.push(pieced("t.db", &["snapshots/s1/1.0.zst"]));
        assert_eq!(m.required_version(), 7);
        let bytes = m.encode();
        assert!(Manifest::decode_understanding(&bytes, 6).is_err());
        assert_eq!(Manifest::decode(&bytes).unwrap().snapshots[0].objects, m.snapshots[0].objects);
    }

    /// Retiring a snapshot must not delete an object a survivor still
    /// references — the newer incremental snapshot was built on it.
    #[test]
    fn retention_keeps_objects_a_survivor_references() {
        let mut m = manifest();
        let mut old = sequenced("old", 1_000, 0);
        old.objects = vec![object("a.db", "snapshots/old/0.zst"), object("b.db", "snapshots/old/1.zst")];
        let mut new = sequenced("new", 2_000, 1);
        // `a.db` unchanged: reused. `b.db` changed: uploaded afresh.
        new.objects = vec![object("a.db", "snapshots/old/0.zst"), object("b.db", "snapshots/new/1.zst")];
        m.snapshots = vec![old, new];

        let plan = m.plan_retention(1);
        assert_eq!(plan.snapshots.len(), 1);
        assert!(plan.doomed.contains(&"snapshots/old/1.zst".to_string()));
        assert!(plan.doomed.contains(&"snapshots/old.rdba.zst".to_string()));
        assert!(
            !plan.doomed.contains(&"snapshots/old/0.zst".to_string()),
            "deleted an object the surviving snapshot restores from: {:?}",
            plan.doomed
        );
        assert!(!plan.doomed.contains(&"snapshots/new/1.zst".to_string()));
    }

    /// A catalogue with incremental snapshots must be refused by a reader that
    /// does not know about them; one without stays readable by it.
    #[test]
    fn an_old_reader_refuses_only_catalogues_it_would_misread() {
        let mut m = manifest();
        let plain = m.encode();
        assert!(Manifest::decode_understanding(&plain, 1).is_ok());

        m.snapshots[0].objects = vec![object("a.db", "snapshots/s1/0.zst")];
        let bytes = m.encode();
        let err = Manifest::decode_understanding(&bytes, 1).unwrap_err();
        assert!(err.to_string().contains("version 2"), "{err}");
        let back = Manifest::decode(&bytes).unwrap();
        assert_eq!(back.snapshots[0].objects, m.snapshots[0].objects);
    }

    /// A catalogue carrying a storage location must be refused by a reader
    /// that would restore it without that location's tables. One without stays
    /// at the version it was before, and does not even mention the field.
    /// A catalogue carrying a cold table's copy must be refused by a reader
    /// that would restore it in place with the placement still naming the
    /// store; one without stays at the version it was.
    #[test]
    fn a_reader_that_predates_cold_tables_refuses_a_catalogue_that_has_them() {
        let mut m = manifest();
        let plain = m.encode();
        assert!(!String::from_utf8_lossy(&plain).contains("cold_tables"));
        assert!(Manifest::decode_understanding(&plain, 3).is_ok());

        m.snapshots[0].cold_tables = vec![ColdTable {
            database: String::new(),
            table: "ledger".to_string(),
            store: "archive".to_string(),
            bytes: 4096,
        }];
        m.snapshots[0].cold_copied_at = Some(1_000);
        let bytes = m.encode();
        let err = Manifest::decode_understanding(&bytes, 3).unwrap_err();
        assert!(err.to_string().contains("version 4"), "{err}");
        let back = Manifest::decode(&bytes).unwrap();
        assert_eq!(back.snapshots[0].cold_tables, m.snapshots[0].cold_tables);

        // Uncovered tables alone change nothing a restore does.
        let mut m = manifest();
        m.snapshots[0].uncovered = vec![UncoveredTable {
            database: String::new(),
            table: "scratch".to_string(),
            reason: "an in-memory table".to_string(),
        }];
        assert!(Manifest::decode_understanding(&m.encode(), 1).is_ok());
    }

    #[test]
    fn a_reader_that_predates_locations_refuses_a_catalogue_that_has_them() {
        let mut m = manifest();
        let plain = m.encode();
        assert!(!String::from_utf8_lossy(&plain).contains("locations"));
        assert!(Manifest::decode_understanding(&plain, 2).is_ok());

        m.snapshots[0].locations = vec![PoolLocation {
            key: "~loc-00000000000000ff".to_string(),
            path: "/mnt/disk2".to_string(),
        }];
        let bytes = m.encode();
        let err = Manifest::decode_understanding(&bytes, 2).unwrap_err();
        assert!(err.to_string().contains("version 3"), "{err}");
        let back = Manifest::decode(&bytes).unwrap();
        assert_eq!(back.snapshots[0].locations, m.snapshots[0].locations);
    }

    /// What a build before locations wrote, verbatim in shape: it must still
    /// decode, with no locations, so its snapshots restore as they always did.
    #[test]
    fn a_catalogue_written_before_locations_still_decodes() {
        let json = br#"{
            "version": 2,
            "instance_id": "rdb-old",
            "source_location": "/srv/live",
            "updated_at": 7,
            "snapshots": [{
                "id": "snap-old", "sequence": 0, "key": "snapshots/snap-old.rdba.zst",
                "started_at": 1, "finished_at": 2, "start_lsn": 0, "end_lsn": 0,
                "first_segment_sequence": 0,
                "windows": [{"database": "", "start_lsn": 0, "end_lsn": 0}],
                "compressed_bytes": 1, "uncompressed_bytes": 1, "file_count": 1,
                "compression_level": 3, "files": ["t.db"],
                "objects": [{"name": "big.db", "len": 1, "sha256": "x", "key": "k"}]
            }],
            "segments": []
        }"#;
        let m = Manifest::decode(json).unwrap();
        assert!(m.snapshots[0].locations.is_empty());
        assert_eq!(m.required_version(), 2);
    }

    fn bundle(database: &str, sequence: u64, first_lsn: u64, last_lsn: u64) -> SegmentEntry {
        SegmentEntry {
            sequence,
            database: database.to_string(),
            key: format!("wal/{database}/{sequence}"),
            archived_at: sequence,
            first_lsn,
            last_lsn,
            compressed_bytes: 1,
            uncompressed_bytes: 1,
            segment_count: 1,
            files: Vec::new(),
            last_commit_micros: None,
        }
    }

    /// `AT TIME` with commit times: bundles archived after the instant are
    /// replayed up to the first holding a later commit (the replay cuts it
    /// there); an unstamped bundle ends the walk.
    #[test]
    fn a_time_target_reaches_commits_archived_after_it() {
        let mut m = Manifest::new("test".to_string());
        m.snapshots.push(snapshot("s", 100, 10));
        let mut stamped = |sequence: u64, first: u64, last: u64, at: u64, stamp: Option<u64>| {
            let mut b = bundle("", sequence, first, last);
            b.archived_at = at;
            b.last_commit_micros = stamp;
            m.segments.push(b);
        };
        stamped(1, 11, 20, 150, Some(149_000_000));
        // Holds commits made at 199-201 s, archived at 260.
        stamped(2, 21, 30, 260, Some(201_000_000));
        stamped(3, 31, 40, 320, Some(310_000_000));
        let snap = m.snapshots[0].clone();
        // Coarse: the last bundle archived by 200 s ends at 20.
        assert_eq!(RecoveryTarget::Time(200).resolve_lsn_for(&m, &snap, ""), Some(20));
        // Exact: bundle 2 holds commits at or before 200 s.
        assert_eq!(m.time_ceiling(&snap, "", 200), Some(30));
        // Bundle 3's first commit could be before 300 s: taken, then cut.
        assert_eq!(m.time_ceiling(&snap, "", 300), Some(40));
        // An unstamped bundle cannot be placed: the walk stops before it.
        m.segments[1].last_commit_micros = None;
        assert_eq!(m.time_ceiling(&snap, "", 200), Some(20));
    }

    fn fence(database: &str, segment_sequence: u64, kind: &str, generation: &str, lsn: u64) -> ArchivedFence {
        ArchivedFence {
            database: database.to_string(),
            segment_sequence,
            archived_at: segment_sequence,
            kind: kind.to_string(),
            generation: generation.to_string(),
            lsn,
        }
    }

    /// Every database's log opens with a `created` fence; that alone must not
    /// lock older builds out of the catalogue. Anything a version-4 reader
    /// would replay wrongly still does.
    #[test]
    fn only_a_fence_an_older_reader_would_misreplay_needs_version_5() {
        let mut m = Manifest::new("test".to_string());
        m.segments = vec![bundle("shop", 1, 1, 9), bundle("shop", 2, 10, 20)];
        m.fences = vec![fence("shop", 1, "created", "g1", 1)];
        assert_eq!(m.required_version(), 1, "the fence a database begins with");

        // A snapshot of the same generation changes nothing.
        let mut snap = snapshot("s1", 1_000, 15);
        snap.generations = vec![DbGeneration { database: "shop".into(), generation: "g1".into() }];
        m.snapshots = vec![snap];
        assert_eq!(m.required_version(), 1);

        // A name dropped and made again: a second `created` fence.
        let mut again = m.clone();
        again.fences.push(fence("shop", 2, "created", "g2", 12));
        assert_eq!(again.required_version(), 5);

        // A `created` fence after other commits in its bundle.
        let mut late = m.clone();
        late.fences = vec![fence("shop", 1, "created", "g1", 4)];
        assert_eq!(late.required_version(), 5);

        // A bundle of that name archived before the fence.
        let mut earlier = m.clone();
        earlier.segments.insert(0, bundle("shop", 0, 1, 1));
        assert_eq!(earlier.required_version(), 5);

        // A snapshot holding another generation under the name.
        let mut other = m.clone();
        other.snapshots[0].generations[0].generation = "g0".into();
        assert_eq!(other.required_version(), 5);

        // Any `replaced` fence.
        let mut replaced = m.clone();
        replaced.fences.push(fence("shop", 2, "replaced", "g2", 15));
        assert_eq!(replaced.required_version(), 5);
    }

    fn manifest() -> Manifest {
        let mut m = Manifest::new("test".to_string());
        m.snapshots = vec![
            snapshot("s1", 1_000, 100),
            snapshot("s2", 2_000, 200),
            snapshot("s3", 3_000, 300),
        ];
        m.segments = vec![
            SegmentEntry {
                sequence: 0,
                database: String::new(),
                key: "wal/0.zst".to_string(),
                archived_at: 1_500,
                first_lsn: 101,
                last_lsn: 150,
                compressed_bytes: 1,
                uncompressed_bytes: 2,
                segment_count: 1,
                files: Vec::new(),
                last_commit_micros: None,
            },
            SegmentEntry {
                sequence: 1,
                database: String::new(),
                key: "wal/1.zst".to_string(),
                archived_at: 2_500,
                first_lsn: 151,
                last_lsn: 250,
                compressed_bytes: 1,
                uncompressed_bytes: 2,
                segment_count: 1,
                files: Vec::new(),
                last_commit_micros: None,
            },
        ];
        m
    }

    #[test]
    fn latest_target_picks_the_newest_snapshot() {
        let m = manifest();
        let picked = m.snapshot_for(&RecoveryTarget::Latest).unwrap();
        assert_eq!(picked.id, "s3");
        assert_eq!(RecoveryTarget::Latest.resolve_lsn(&m, picked), None);
    }

    #[test]
    fn lsn_target_picks_a_snapshot_that_finished_before_it() {
        let m = manifest();
        let picked = m.snapshot_for(&RecoveryTarget::Lsn(250)).unwrap();
        assert_eq!(picked.id, "s2");
        assert_eq!(RecoveryTarget::Lsn(250).resolve_lsn(&m, picked), Some(250));
    }

    #[test]
    fn a_target_before_every_snapshot_has_no_starting_point() {
        let m = manifest();
        assert!(m.snapshot_for(&RecoveryTarget::Lsn(50)).is_none());
    }

    #[test]
    fn time_target_resolves_to_a_segment_boundary() {
        let m = manifest();
        let picked = m.snapshot_for(&RecoveryTarget::Time(2_600)).unwrap();
        assert_eq!(picked.id, "s2");
        // Both bundles were archived by 2600, so replay runs to the later one.
        assert_eq!(
            RecoveryTarget::Time(2_600).resolve_lsn(&m, picked),
            Some(250)
        );
    }

    #[test]
    fn time_target_never_stops_before_its_snapshot_is_consistent() {
        let m = manifest();
        // Nothing was archived by 1100, but s1 still needs replay to its own
        // end_lsn for its fuzzy copy to be usable.
        let picked = m.snapshot_for(&RecoveryTarget::Time(1_100)).unwrap();
        assert_eq!(picked.id, "s1");
        assert_eq!(
            RecoveryTarget::Time(1_100).resolve_lsn(&m, picked),
            Some(100)
        );
    }

    #[test]
    fn retention_keeps_the_newest_snapshots() {
        let m = manifest();
        let plan = m.plan_retention(2);
        assert_eq!(
            plan.snapshots
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>(),
            vec!["s3", "s2"]
        );
        assert!(plan.doomed.contains(&"snapshots/s1.rdba.zst".to_string()));
    }

    #[test]
    fn snapshots_taken_in_the_same_second_still_order_newest_first() {
        // The regression this guards: `finished_at` is whole seconds, so a
        // burst of snapshots compares equal on it. Ordering by the timestamp
        // alone left them oldest-first, which made retention delete the newest
        // snapshots and `LATEST` resolve to an older one.
        let mut m = Manifest::new("test".to_string());
        for i in 0..4u64 {
            let mut s = snapshot(&format!("s{i}"), 1_000, 100 + i);
            s.sequence = i;
            m.snapshots.push(s);
        }

        assert_eq!(
            m.snapshots_newest_first()
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>(),
            vec!["s3", "s2", "s1", "s0"]
        );

        let plan = m.plan_retention(2);
        assert_eq!(
            plan.snapshots
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>(),
            vec!["s3", "s2"],
            "retention must keep the newest, not the oldest"
        );

        assert_eq!(m.snapshot_for(&RecoveryTarget::Latest).unwrap().id, "s3");
    }

    #[test]
    fn a_new_snapshot_takes_the_next_sequence() {
        let m = manifest();
        let highest = m.snapshots.iter().map(|s| s.sequence).max().unwrap();
        assert_eq!(m.next_snapshot_sequence(), highest + 1);
        assert_eq!(Manifest::new("t".to_string()).next_snapshot_sequence(), 0);
    }

    /// A snapshot of `databases`, each with its generation, in the order of
    /// `sequence`; one taken for a change says so in its id.
    fn copied(id: &str, sequence: u64, databases: &[(&str, &str)]) -> SnapshotEntry {
        let mut s = sequenced(id, 1_000 + sequence, sequence);
        s.sequence = sequence;
        for (database, generation) in databases {
            s.windows.push(LogWindow { database: database.to_string(), start_lsn: 0, end_lsn: 0 });
            s.generations.push(DbGeneration { database: database.to_string(), generation: generation.to_string() });
        }
        s
    }

    fn kept(m: &Manifest, keep: usize, changes: usize, pinned: &[&str]) -> Vec<String> {
        let pinned = pinned.iter().map(|id| id.to_string()).collect();
        m.plan_retention_with(keep, changes, &pinned).snapshots.iter().map(|s| s.id.clone()).collect()
    }

    /// Moves, restores and branches each take a snapshot. However many come,
    /// the scheduled ones stay, and the whole stays within its bound.
    #[test]
    fn snapshots_taken_for_a_change_do_not_retire_the_scheduled_ones() {
        let mut m = Manifest::new("test".to_string());
        m.snapshots = (0..3).map(|n| copied(&format!("day{n}"), n, &[("a", "g")])).collect();
        for n in 0..20u64 {
            m.snapshots.push(copied(&format!("c{n}-change"), 10 + n, &[("a", &format!("g{n}"))]));
            m.snapshots = m.plan_retention_with(3, 2, &Default::default()).snapshots;
            let ids: Vec<&str> = m.snapshots.iter().map(|s| s.id.as_str()).collect();
            assert!(["day0", "day1", "day2"].iter().all(|day| ids.contains(day)), "{ids:?}");
            assert!(ids.len() <= 8 && ids.contains(&format!("c{n}-change").as_str()), "{ids:?}");
        }
        // One older than every scheduled one kept goes with the days it is of.
        for n in 0..3 {
            m.snapshots.push(copied(&format!("later{n}"), 100 + n, &[("a", "g19")]));
        }
        assert_eq!(kept(&m, 3, 2, &[]), ["later2", "later1", "later0"]);
    }

    #[test]
    fn the_newest_snapshots_of_any_kind_are_kept() {
        let mut m = Manifest::new("test".to_string());
        m.snapshots.push(copied("day0", 0, &[("a", "g")]));
        for n in 0..9u64 {
            m.snapshots.push(copied(&format!("c{n}-change"), 1 + n, &[("a", &format!("g{n}"))]));
        }
        assert_eq!(
            kept(&m, 3, 1, &[]),
            ["c8-change", "c7-change", "c6-change", "c5-change", "day0"],
            "the newest three, one more change, and the counted one"
        );
        assert_eq!(kept(&m, 0, 1, &[]).len(), 10);
    }

    /// One database's changes do not retire the only snapshot past another's.
    #[test]
    fn one_databases_changes_do_not_retire_anothers() {
        let mut m = Manifest::new("test".to_string());
        m.snapshots.push(copied("day0", 0, &[("a", "g"), ("b", "g")]));
        m.snapshots.push(copied("b-change", 1, &[("a", "g"), ("b", "h")]));
        for n in 0..5u64 {
            m.snapshots.push(copied(&format!("a{n}-change"), 2 + n, &[("a", &format!("g{n}")), ("b", "h")]));
        }
        assert_eq!(kept(&m, 1, 2, &[]), ["a4-change", "a3-change", "b-change", "day0"]);
        // Nor do databases made one after the other, each seen once.
        for n in 0..5u64 {
            let made: Vec<String> = (0..=n).map(|n| format!("new{n}")).collect();
            let mut databases = vec![("a", "g4"), ("b", "h")];
            databases.extend(made.iter().map(|name| (name.as_str(), "g")));
            m.snapshots.push(copied(&format!("n{n}-change"), 10 + n, &databases));
        }
        let ids = kept(&m, 1, 2, &[]);
        assert!(ids.contains(&"b-change".to_string()) && ids.len() == 4, "{ids:?}");
    }

    /// No newer snapshot goes while an older one of the newest `keep` stays:
    /// every point past the oldest of them can be restored to.
    #[test]
    fn no_hole_among_the_newest_snapshots() {
        let mut m = Manifest::new("test".to_string());
        m.snapshots = (0..7).map(|n| copied(&format!("day{n}"), n, &[("a", "g"), ("v", "g")])).collect();
        for n in 0..5u64 {
            m.snapshots.push(copied(&format!("a{n}-change"), 10 + n, &[("a", &format!("g{n}")), ("v", "g")]));
            m.snapshots = m.plan_retention_with(7, 3, &Default::default()).snapshots;
        }
        assert_eq!(m.snapshots.len(), 12, "seven days and all five changes");
    }

    /// A restore's own snapshot stays with every bundle it replays until the
    /// restore is done.
    #[test]
    fn a_snapshot_being_restored_is_kept() {
        let mut m = manifest();
        assert_eq!(kept(&m, 1, 0, &[]), ["s3"]);
        let plan = m.plan_retention_with(1, 0, &["s1".to_string()].into_iter().collect());
        let ids: Vec<&str> = plan.snapshots.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, ["s3", "s1"]);
        assert!(plan.doomed.iter().all(|key| !key.starts_with("wal/")), "{:?}", plan.doomed);
        m.snapshots[0].id = "s1-change".to_string();
        assert_eq!(kept(&m, 1, 0, &["s1-change"]), ["s3", "s1-change"]);
    }

    #[test]
    fn retention_of_zero_removes_nothing() {
        let m = manifest();
        let plan = m.plan_retention(0);
        assert!(plan.doomed.is_empty());
        assert_eq!(plan.snapshots.len(), 3);
        assert_eq!(plan.segments.len(), 2);
    }

    #[test]
    fn retention_above_the_count_removes_nothing() {
        let m = manifest();
        assert!(m.plan_retention(10).doomed.is_empty());
    }

    #[test]
    fn retention_drops_only_segments_no_survivor_can_reach() {
        // Keeping just s3, whose window starts at 250: the bundle covering
        // 151..250 reaches it and stays, the one covering 101..150 does not and
        // goes. Getting this backwards is the failure that leaves a
        // healthy-looking catalogue and a restore that cannot complete.
        let m = manifest();
        let plan = m.plan_retention(1);

        assert!(
            plan.segments.iter().any(|s| s.key == "wal/1.zst"),
            "the bundle covering the surviving snapshot's window must be kept"
        );
        assert!(
            plan.doomed.contains(&"wal/0.zst".to_string()),
            "a bundle no survivor can reach should be removed"
        );
    }

    #[test]
    fn retention_keeps_a_bundle_that_ends_exactly_on_the_floor() {
        // s2 survives with start_lsn 150 and wal/0 ends at exactly 150, so it
        // holds a commit inside s2's window. An exclusive comparison here would
        // silently drop the first commit every restore needs.
        let m = manifest();
        let plan = m.plan_retention(2);
        assert!(
            plan.segments.iter().any(|s| s.key == "wal/0.zst"),
            "the boundary bundle is inside the surviving window and must be kept"
        );
        assert!(plan.doomed.iter().all(|k| !k.starts_with("wal/")));
    }

    #[test]
    fn retention_never_strands_a_surviving_snapshot() {
        // The property that matters, stated directly: whatever retention keeps,
        // every surviving snapshot must still find the segments its own copy
        // window needs.
        let m = manifest();
        for keep in 1..=3 {
            let plan = m.plan_retention(keep);
            for snapshot in &plan.snapshots {
                let covered = plan
                    .segments
                    .iter()
                    .any(|seg| seg.last_lsn == 0 || seg.last_lsn >= snapshot.start_lsn);
                assert!(
                    covered || snapshot.end_lsn == snapshot.start_lsn,
                    "keep={keep}: snapshot {} lost the segments it needs",
                    snapshot.id
                );
            }
        }
    }

    #[test]
    fn retention_keeps_a_bundle_that_holds_no_commit() {
        let mut m = manifest();
        m.segments.push(SegmentEntry {
            sequence: 2,
            database: String::new(),
            key: "wal/empty.zst".to_string(),
            archived_at: 400,
            first_lsn: 0,
            last_lsn: 0,
            compressed_bytes: 1,
            uncompressed_bytes: 2,
            segment_count: 1,
            files: Vec::new(),
            last_commit_micros: None,
        });

        let plan = m.plan_retention(1);
        assert!(!plan.doomed.contains(&"wal/empty.zst".to_string()));
    }

    #[test]
    fn retention_leaves_the_catalogue_self_consistent() {
        // Nothing kept may reference an object that was deleted, and nothing
        // deleted may still be listed.
        let m = manifest();
        let plan = m.plan_retention(1);

        for snapshot in &plan.snapshots {
            assert!(
                !plan.doomed.contains(&snapshot.key),
                "{} was kept and deleted",
                snapshot.id
            );
        }
        for segment in &plan.segments {
            assert!(
                !plan.doomed.contains(&segment.key),
                "{} was kept and deleted",
                segment.key
            );
        }
    }

    #[test]
    fn round_trips_through_json() {
        let m = manifest();
        let decoded = Manifest::decode(&m.encode()).unwrap();
        assert_eq!(decoded.snapshots.len(), 3);
        assert_eq!(decoded.segments.len(), 2);
    }

    #[test]
    fn refuses_a_future_version() {
        let mut m = manifest();
        m.version = MANIFEST_VERSION + 1;
        // Serialised directly: `encode` derives the version from the content.
        let err = Manifest::decode(&serde_json::to_vec(&m).unwrap()).unwrap_err();
        assert!(err.to_string().contains("this build understands"), "{err}");
    }

    /// A snapshot whose window is bounded by bundle sequence rather than by
    /// commit sequence.
    fn sequenced(id: &str, finished_at: u64, first_segment: u64) -> SnapshotEntry {
        let mut s = snapshot(id, finished_at, 0);
        s.first_segment_sequence = Some(first_segment);
        s
    }

    #[test]
    fn rollover_removes_the_bundles_behind_the_snapshot_it_keeps() {
        // The live failure this comes from: a rollover kept its new snapshot,
        // deleted the older ones, and left every archived bundle in the bucket.
        // Both snapshots reported `start_lsn` 0 — the log had been checkpointed
        // and the server restarted, so the commit sequence began again — and
        // `last_lsn >= 0` is true of every bundle ever written.
        let mut m = manifest();
        m.snapshots = vec![sequenced("old", 1_000, 0), sequenced("fresh", 3_000, 2)];

        let plan = m.plan_retention(1);

        assert_eq!(plan.snapshots.len(), 1);
        assert_eq!(plan.snapshots[0].id, "fresh");
        assert!(
            plan.segments.is_empty(),
            "every bundle predates the surviving snapshot and should be gone"
        );
        for key in ["wal/0.zst", "wal/1.zst", "snapshots/old.rdba.zst"] {
            assert!(
                plan.doomed.contains(&key.to_string()),
                "{key} should have been removed"
            );
        }
    }

    #[test]
    fn a_sequence_floor_keeps_the_window_it_names() {
        let mut m = manifest();
        // The surviving snapshot's window opens at bundle 1, so bundle 0 goes
        // and bundle 1 stays — regardless of what the commit sequences say,
        // which here would keep both.
        m.snapshots = vec![sequenced("old", 1_000, 0), sequenced("fresh", 3_000, 1)];

        let plan = m.plan_retention(1);

        assert_eq!(
            plan.segments
                .iter()
                .map(|s| s.key.as_str())
                .collect::<Vec<_>>(),
            vec!["wal/1.zst"]
        );
        assert!(plan.doomed.contains(&"wal/0.zst".to_string()));
    }

    #[test]
    fn a_catalogue_without_sequences_still_retains_by_commit() {
        // Snapshots written before the floor existed keep the old rule, so an
        // upgrade cannot delete a bundle their restore would download.
        let m = manifest();
        let plan = m.plan_retention(1);
        assert!(plan.segments.iter().any(|s| s.key == "wal/1.zst"));
        assert!(plan.doomed.contains(&"wal/0.zst".to_string()));
    }

    #[test]
    fn pruning_every_bundle_does_not_rewind_the_sequence() {
        // The trap in bounding a window by sequence: if the counter came from
        // `max(sequence) + 1` over a list retention had just emptied, the next
        // bundle would take 0 again, land below the surviving snapshot's floor,
        // and be invisible to the restore that needs it.
        let mut m = manifest();
        m.snapshots = vec![sequenced("old", 1_000, 0), sequenced("fresh", 3_000, 2)];
        m.segment_sequence_high = 2;

        let plan = m.plan_retention(1);
        assert!(plan.segments.is_empty());

        m.snapshots = plan.snapshots;
        m.segments = plan.segments;
        assert_eq!(
            m.next_segment_sequence(),
            2,
            "the counter must not repeat a sequence"
        );
    }

    #[test]
    fn recording_a_segment_moves_the_high_water_mark() {
        let mut m = Manifest::new("test".to_string());
        m.record_segment(SegmentEntry {
            sequence: 7,
            database: String::new(),
            key: "wal/7.zst".to_string(),
            archived_at: 1,
            first_lsn: 1,
            last_lsn: 2,
            compressed_bytes: 1,
            uncompressed_bytes: 2,
            segment_count: 1,
            files: Vec::new(),
            last_commit_micros: None,
        });
        assert_eq!(m.segment_sequence_high, 8);
        assert_eq!(m.next_segment_sequence(), 8);
    }

    #[test]
    fn a_sequence_floor_survives_a_round_trip_through_json() {
        let mut m = manifest();
        m.snapshots = vec![sequenced("fresh", 3_000, 4)];
        m.segment_sequence_high = 9;

        let back = Manifest::decode(&m.encode()).unwrap();
        assert_eq!(back.snapshots[0].first_segment_sequence, Some(4));
        assert_eq!(back.segment_sequence_high, 9);
    }

    #[test]
    fn a_catalogue_written_before_the_floor_existed_still_decodes() {
        // Exactly what is sitting in a live bucket right now: no
        // `first_segment_sequence`, no `segment_sequence_high`.
        let json = br#"{
            "version": 1,
            "instance_id": "rdb-old",
            "updated_at": 10,
            "snapshots": [{
                "id": "s1", "sequence": 0, "key": "snapshots/s1.rdba.zst",
                "started_at": 1, "finished_at": 2,
                "start_lsn": 0, "end_lsn": 0,
                "compressed_bytes": 1, "uncompressed_bytes": 2,
                "file_count": 1, "compression_level": 10
            }],
            "segments": []
        }"#;

        let m = Manifest::decode(json).unwrap();
        assert_eq!(m.snapshots[0].first_segment_sequence, None);
        assert_eq!(m.segment_sequence_high, 0);
        assert_eq!(m.last_rollover_at, 0);
    }

    /// A catalogue holding two logs: the root's and one created database's.
    fn two_databases() -> Manifest {
        let mut m = Manifest::new("test".to_string());
        let mut snap = snapshot("s1", 3_000, 300);
        snap.first_segment_sequence = Some(0);
        snap.windows = vec![
            LogWindow {
                database: String::new(),
                start_lsn: 250,
                end_lsn: 300,
            },
            LogWindow {
                database: "shop".to_string(),
                start_lsn: 4,
                end_lsn: 6,
            },
        ];
        m.snapshots = vec![snap];
        m.segments = vec![
            SegmentEntry {
                sequence: 0,
                database: String::new(),
                key: "wal/0.zst".to_string(),
                archived_at: 3_010,
                first_lsn: 250,
                last_lsn: 320,
                compressed_bytes: 1,
                uncompressed_bytes: 2,
                segment_count: 1,
                files: Vec::new(),
                last_commit_micros: None,
            },
            SegmentEntry {
                sequence: 1,
                database: "shop".to_string(),
                key: "wal/shop/1.zst".to_string(),
                archived_at: 3_010,
                first_lsn: 4,
                last_lsn: 9,
                compressed_bytes: 1,
                uncompressed_bytes: 2,
                segment_count: 1,
                files: Vec::new(),
                last_commit_micros: None,
            },
            SegmentEntry {
                sequence: 2,
                database: "shop".to_string(),
                key: "wal/shop/2.zst".to_string(),
                archived_at: 4_000,
                first_lsn: 10,
                last_lsn: 12,
                compressed_bytes: 1,
                uncompressed_bytes: 2,
                segment_count: 1,
                files: Vec::new(),
                last_commit_micros: None,
            },
        ];
        m
    }

    #[test]
    fn each_database_sees_only_its_own_bundles() {
        let m = two_databases();
        assert_eq!(
            m.segments_for("")
                .iter()
                .map(|s| s.key.as_str())
                .collect::<Vec<_>>(),
            vec!["wal/0.zst"]
        );
        assert_eq!(
            m.segments_for("shop")
                .iter()
                .map(|s| s.key.as_str())
                .collect::<Vec<_>>(),
            vec!["wal/shop/1.zst", "wal/shop/2.zst"],
            "one database's bundles must come back in the order they were cut"
        );
        assert_eq!(
            m.databases_with_segments(),
            vec!["".to_string(), "shop".to_string()]
        );
    }

    #[test]
    fn a_window_is_read_per_database() {
        let m = two_databases();
        let snap = &m.snapshots[0];
        assert_eq!(snap.window_for("shop").unwrap().end_lsn, 6);
        assert_eq!(snap.window_for("").unwrap().start_lsn, 250);
        assert_eq!(snap.window_for("absent"), None);
    }

    #[test]
    fn a_catalogue_without_windows_still_describes_the_root() {
        // What every catalogue written before sub-database logs were archived
        // looks like: no `windows`, and the root's window in the old fields.
        let m = manifest();
        let snap = &m.snapshots[0];
        assert!(snap.windows.is_empty());
        let window = snap
            .window_for("")
            .expect("the root's window is always known");
        assert_eq!(
            (window.start_lsn, window.end_lsn),
            (snap.start_lsn, snap.end_lsn)
        );
    }

    #[test]
    fn a_time_target_stops_each_database_at_its_own_commit() {
        // 3_500 is after the first flush of both logs and before the shop's
        // second, so each stops at a number that means something only to it.
        let m = two_databases();
        let snap = &m.snapshots[0];
        let at = RecoveryTarget::Time(3_500);
        assert_eq!(at.resolve_lsn_for(&m, snap, ""), Some(320));
        assert_eq!(at.resolve_lsn_for(&m, snap, "shop"), Some(9));
    }

    #[test]
    fn a_time_target_never_stops_before_a_database_is_consistent() {
        let m = two_databases();
        let snap = &m.snapshots[0];
        // Nothing was archived for either log by 3_000, but both still need
        // replay to their own window end for their copies to be usable.
        let at = RecoveryTarget::Time(3_000);
        assert_eq!(at.resolve_lsn_for(&m, snap, ""), Some(300));
        assert_eq!(at.resolve_lsn_for(&m, snap, "shop"), Some(6));
    }

    #[test]
    fn an_lsn_target_reaches_other_databases_through_the_moment_it_was_archived() {
        // `AT LSN 310` names a commit of the root database. The shop counts its
        // own commits, so what it means there is "as far as the shop had got by
        // the time that commit reached S3" — bundle 1 (archived 3_010), not
        // bundle 2 (archived 4_000).
        let m = two_databases();
        let snap = &m.snapshots[0];
        let at = RecoveryTarget::Lsn(310);
        assert_eq!(at.resolve_lsn_for(&m, snap, ""), Some(310));
        assert_eq!(at.resolve_lsn_for(&m, snap, "shop"), Some(9));
    }

    #[test]
    fn an_lsn_target_past_everything_archived_replays_the_others_whole() {
        let m = two_databases();
        let snap = &m.snapshots[0];
        assert_eq!(
            RecoveryTarget::Lsn(9_999).resolve_lsn_for(&m, snap, "shop"),
            None
        );
    }

    #[test]
    fn a_snapshot_target_stops_each_database_at_its_own_window() {
        let m = two_databases();
        let snap = &m.snapshots[0];
        let at = RecoveryTarget::Snapshot("s1".to_string());
        assert_eq!(at.resolve_lsn_for(&m, snap, ""), Some(300));
        assert_eq!(at.resolve_lsn_for(&m, snap, "shop"), Some(6));
    }

    #[test]
    fn retention_bounds_every_database_with_one_sequence() {
        // The sequence counter is installation-wide, so one floor prunes every
        // log at once — and a bundle of a database the snapshot predates is not
        // kept alive by the root's numbers.
        let mut m = two_databases();
        let mut newer = snapshot("s2", 5_000, 400);
        newer.sequence = 9;
        newer.first_segment_sequence = Some(2);
        m.snapshots.push(newer);

        let plan = m.plan_retention(1);
        assert_eq!(
            plan.segments
                .iter()
                .map(|s| s.key.as_str())
                .collect::<Vec<_>>(),
            vec!["wal/shop/2.zst"]
        );
        assert!(plan.doomed.contains(&"wal/0.zst".to_string()));
        assert!(plan.doomed.contains(&"wal/shop/1.zst".to_string()));
    }

    // ---- cuts ---------------------------------------------------------------

    fn cut(segment_sequence: u64, archived_at: u64, lsns: &[(&str, Option<u64>)]) -> LogCut {
        LogCut {
            segment_sequence,
            archived_at,
            lsns: lsns
                .iter()
                .map(|(database, lsn)| CutLsn {
                    database: database.to_string(),
                    lsn: *lsn,
                })
                .collect(),
        }
    }

    /// A snapshot of a root with one location, both windows ending at `end`.
    fn located(first_segment: u64, finished_at: u64, end: u64) -> SnapshotEntry {
        let mut s = sequenced("located", finished_at, first_segment);
        s.windows = vec![
            LogWindow {
                database: String::new(),
                start_lsn: 1,
                end_lsn: end,
            },
            LogWindow {
                database: "~loc-00000000000000ff".to_string(),
                start_lsn: 1,
                end_lsn: end,
            },
        ];
        s.locations = vec![PoolLocation {
            key: "~loc-00000000000000ff".to_string(),
            path: "/mnt/disk2".to_string(),
        }];
        s
    }

    /// Without a location every log is a database of its own and resolves on
    /// its own, exactly as before cuts existed.
    #[test]
    fn a_snapshot_without_locations_has_no_cut() {
        let mut m = manifest();
        m.cuts = vec![cut(5, 9_000, &[("", Some(500))])];
        let s = sequenced("plain", 1_000, 0);
        for target in [
            RecoveryTarget::Latest,
            RecoveryTarget::Lsn(7),
            RecoveryTarget::Time(9_999),
            RecoveryTarget::Snapshot("plain".to_string()),
        ] {
            assert_eq!(target.resolve_cut(&m, &s).unwrap(), None, "{target:?}");
        }
    }

    /// The failure this pins: each log replayed to its own end put the root's
    /// later commit in and the location's earlier one out. Every log has to
    /// stop at the newest cut that can serve the snapshot — never at the end of
    /// its own archive.
    #[test]
    fn latest_stops_every_log_at_the_newest_cut_that_serves_the_snapshot() {
        let mut m = manifest();
        let s = located(3, 1_000, 40);
        m.cuts = vec![
            // Before the snapshot: its copy is not consistent there.
            cut(2, 900, &[("", Some(30)), ("~loc-00000000000000ff", Some(30))]),
            cut(4, 1_100, &[("", Some(60)), ("~loc-00000000000000ff", Some(55))]),
            cut(6, 1_200, &[("", Some(90)), ("~loc-00000000000000ff", Some(70))]),
            // Names no location, so it cannot say where that log stops.
            cut(7, 1_300, &[("", Some(95))]),
        ];
        let chosen = RecoveryTarget::Latest.resolve_cut(&m, &s).unwrap().unwrap();
        assert_eq!(chosen.ceiling_for(""), Some(90));
        assert_eq!(chosen.ceiling_for("~loc-00000000000000ff"), Some(70));
        // A log that did not exist at the cut has nothing before it.
        assert_eq!(chosen.ceiling_for("shop"), Some(0));

        // With no recorded cut at all, the snapshot's own window ends are one.
        m.cuts.clear();
        let own = RecoveryTarget::Latest.resolve_cut(&m, &s).unwrap().unwrap();
        assert_eq!(own.ceiling_for(""), Some(40));
        assert_eq!(own.ceiling_for("~loc-00000000000000ff"), Some(40));
    }

    #[test]
    fn a_time_stops_at_the_newest_cut_recorded_by_then() {
        let mut m = manifest();
        let s = located(3, 1_000, 40);
        m.cuts = vec![
            cut(4, 1_100, &[("", Some(60)), ("~loc-00000000000000ff", Some(55))]),
            cut(6, 1_200, &[("", Some(90)), ("~loc-00000000000000ff", Some(70))]),
        ];
        let at = |unix| {
            RecoveryTarget::Time(unix)
                .resolve_cut(&m, &s)
                .unwrap()
                .unwrap()
                .ceiling_for("~loc-00000000000000ff")
        };
        assert_eq!(at(1_150), Some(55));
        assert_eq!(at(1_200), Some(70));
        assert_eq!(at(1_050), Some(40), "before any cut: the snapshot's own");

        let exact = RecoveryTarget::Snapshot("located".to_string())
            .resolve_cut(&m, &s)
            .unwrap()
            .unwrap();
        assert_eq!(exact.ceiling_for(""), Some(40));
    }

    #[test]
    fn an_lsn_target_is_refused_for_a_snapshot_with_locations() {
        let m = manifest();
        let err = RecoveryTarget::Lsn(50)
            .resolve_cut(&m, &located(3, 1_000, 40))
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
    }

    /// A log that was closed at the cut wrote nothing then: all of it is
    /// before the cut, and it serves any window it names.
    #[test]
    fn a_log_closed_at_the_cut_replays_everything_it_archived() {
        let s = located(3, 1_000, 40);
        let c = cut(4, 1_100, &[("", Some(60)), ("~loc-00000000000000ff", None)]);
        assert!(c.serves(&s));
        assert_eq!(c.ceiling_for("~loc-00000000000000ff"), None);
    }

    #[test]
    fn a_repeated_cut_is_recorded_once_and_retention_drops_unreachable_ones() {
        let mut m = manifest();
        m.record_cut(cut(1, 10, &[("", Some(5))]));
        m.record_cut(cut(2, 20, &[("", Some(5))]));
        assert_eq!(m.cuts.len(), 1, "nothing moved, so nothing new to say");
        m.record_cut(cut(3, 30, &[("", Some(9))]));
        assert_eq!(m.cuts.len(), 2);
        assert_eq!(m.required_version(), 3);

        m.snapshots = vec![sequenced("old", 1_000, 0), sequenced("fresh", 3_000, 2)];
        let plan = m.plan_retention(1);
        assert_eq!(
            plan.cuts.iter().map(|c| c.segment_sequence).collect::<Vec<_>>(),
            vec![3],
            "a cut below the surviving snapshot names bundles that are gone"
        );
    }
}

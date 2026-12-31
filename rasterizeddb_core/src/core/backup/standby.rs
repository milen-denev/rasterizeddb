//! A standby: a closed copy of one database another server owns, kept current
//! from nothing but that server's backup prefix.
//!
//! # Why from the archive, and why physical
//!
//! Statement replication runs each statement again on the replica, and a
//! statement that reads the clock or draws a random number gets another answer
//! there: the copies drift. The archive holds the primary's log as it wrote
//! it — physical redo, "these bytes at this offset of this file" — so
//! replaying it reproduces what the primary committed, byte for byte, up to
//! the last bundle it shipped. The follower needs read access to the prefix
//! and nothing else; the primary does not know it exists.
//!
//! # Seed
//!
//! The newest snapshot whose windows name the database, unpacked for that
//! database only (its entries under `<db>/`), then replayed through the
//! bundles that snapshot needs — the restore's rule ([`manifest::segment_needed_by`]),
//! its copy-start emptying (`copied_at`), its torn-tail cut. The copy is
//! never opened as a database until it is promoted.
//!
//! # Rounds, and the transaction that spans two bundles
//!
//! Each round replays the bundles archived since the last one. Replay applies
//! a record only when its transaction's commit marker is in what it replays,
//! so a transaction whose records are in bundle N and whose commit is in N+1
//! would be thrown away by a round that ends at N, and never applied by one
//! that starts at N+1.
//!
//! So a round keeps a *carry*: the log from the first record of the oldest
//! transaction it left open to the end of what it replayed, and the next
//! round replays the carry followed by the new bundles. That is the whole
//! suffix of the log from that point, in order, so what it produces is what
//! replaying everything from the snapshot at once would: for any byte, the
//! last committed record that writes it is either after the carry's start —
//! and is replayed last again — or before it, in which case nothing the round
//! replays writes that byte at all. Records before the carry's start belong
//! to transactions that already committed (they were applied) or that never
//! will. The committed records inside the carry are applied a second time,
//! which physical redo allows as long as everything after them is applied
//! again too — which it is. Keeping only the open transaction's own records
//! instead would replay them *after* committed records that followed them in
//! the log, and an older write would land over a newer one.
//!
//! A transaction that never commits (a statement that failed, a primary that
//! crashed) would anchor the carry for ever. One still open after
//! [`StandbyConfig::max_open_bundles`] later bundles, or whose carry would
//! pass [`StandbyConfig::max_carry_bytes`], is given up on: dropped from the
//! carry and its id remembered. If a commit for it ever arrives, the records
//! it needed are gone, and the follower stops with `needs reseed` rather than
//! apply half of it.
//!
//! # Gaps
//!
//! Bundles are found by the catalogue's sequence, which only grows, never by
//! LSN, so a snapshot taken on the primary later changes nothing for the
//! follower. Retention on the primary deletes bundles below its oldest kept
//! snapshot. A round records the catalogue's next sequence as it read it;
//! if a later read finds every bundle below some number past that gone, a
//! bundle the follower never saw may have been among them, and it stops with
//! `needs reseed` rather than replay around the hole. Reseeding is explicit.
//!
//! # Layout
//!
//! Everything lives under `<location>/.rdb_standby`: the followed set
//! (`~standby.json`), and per database its copy (`<name>/`), its checksummed
//! progress (`<name>.state`), its carry (`<name>.carry.<n>`) and the round's
//! replay file (`<name>.replay`). A leading dot is not a database name, so the catalogue never
//! discovers a copy, and the backup service's walks skip the directory
//! (`EXCLUDED`): a copy is neither a database here nor this server's data
//! until `STANDBY PROMOTE` moves it into the catalogue.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use log::{error, info, warn};
use rclite::Arc as RcArc;
use serde::{Deserialize, Serialize};

use super::manifest::{self, Manifest, SegmentEntry};
use super::crypt::BackupClient;
use super::pins::ReadPin;
use super::{BackupConfig, restore, timeutil};
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::storage_providers::CRC;

/// The directory under the location that holds every standby copy.
pub const STANDBY_DIR: &str = ".rdb_standby";

/// The followed set, in [`STANDBY_DIR`]. A `~` is in no database name, so
/// no copy's files (`<name>.…`) can be mistaken for it.
const SET_FILE: &str = "~standby.json";

/// First word of a progress file, before its checksum.
const STATE_MAGIC: &str = "RDBSTANDBY1";

/// Source prefixes whose next seed stops after unpacking, as a kill there
/// would.
#[cfg(test)]
pub(super) static FAIL_NEXT_SEED: parking_lot::Mutex<Vec<String>> = parking_lot::Mutex::new(Vec::new());

/// Ids of transactions given up on that a follower keeps watching for.
const PRESUMED_DEAD_KEPT: usize = 4096;

#[derive(Clone, Debug)]
pub struct StandbyConfig {
    /// Seconds between rounds; 0 runs one only when a statement asks.
    pub round_secs: u64,
    /// Later bundles a transaction may stay open across before it is given up
    /// on. 0 never gives up.
    pub max_open_bundles: u64,
    /// Bytes the carry may hold before its oldest transaction is given up on.
    /// 0 is unlimited.
    pub max_carry_bytes: u64,
}

impl Default for StandbyConfig {
    fn default() -> Self {
        Self {
            round_secs: 5,
            // A long statement commits in pieces (`wal::should_break_transaction`),
            // so a storage transaction open across this many archive flushes —
            // hours at the default flush interval — is one that ended without
            // a commit.
            max_open_bundles: 64,
            max_carry_bytes: 1024 * 1024 * 1024,
        }
    }
}

/// Where a followed database stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Rounds run; the copy is `seeding` until it reaches its snapshot's
    /// window end, `following` after.
    Following,
    /// The archive no longer reaches the copy (a gap, a transaction it gave
    /// up on that committed after all, records for a file it does not have).
    /// Rounds stop until `STANDBY RESEED`.
    NeedsReseed,
    /// Something that will not fix itself: a damaged bundle or progress file,
    /// another instance's catalogue at the prefix.
    Failed,
    /// The archive reached a change it cannot replay (a `Replaced`
    /// generation fence): the copy waits for the first snapshot taken after
    /// it and seeds itself again from that one, with no statement needed.
    Reseeding,
    /// Being moved into the catalogue: what start-up finishes.
    Promoting,
    /// A database of this server now; nothing is followed.
    Promoted,
}

/// One followed database in [`SET_FILE`].
#[derive(Clone, Debug, Serialize, Deserialize)]
struct SetEntry {
    name: String,
    prefix: String,
    phase: Phase,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    promoted_at: Option<u64>,
    /// While [`Phase::Reseeding`]: the fence it waits past.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    awaiting: Option<Awaiting>,
}

/// The fence a [`Phase::Reseeding`] copy waits past: a snapshot of this
/// generation, or of one started after it, is what it seeds again from.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Awaiting {
    generation: String,
    lsn: u64,
}

/// How far a copy has been brought, in `<name>.state`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FollowState {
    pub name: String,
    pub prefix: String,
    /// The primary's backup identity at seeding. A prefix that later holds
    /// another one's catalogue is not the log this copy came from.
    pub source_instance: String,
    /// Where the primary's location was, for repointing the pool file.
    pub source_location: String,
    pub snapshot_id: String,
    pub snapshot_finished_at: u64,
    pub seeded_at: u64,
    /// The snapshot's window for this database: replay empties a file at a
    /// barrier committed past `copied_at`, and the copy is consistent once
    /// it has applied through `window_end`.
    pub copied_at: u64,
    pub window_end: u64,
    /// The snapshot's first bundle sequence: where the first round starts.
    pub first_sequence: u64,
    /// The last of this database's bundles applied.
    pub last_sequence: Option<u64>,
    /// The catalogue's next bundle sequence when last read: every bundle
    /// below it was in that read.
    pub seen_high: u64,
    /// Whether any bundle has been replayed onto the snapshot's files yet.
    pub replayed: bool,
    pub applied_lsn: u64,
    pub last_txn: u64,
    pub last_archived_at: u64,
    /// This database's bundles applied so far, which ages open transactions.
    pub bundles_applied: u64,
    pub carry_generation: u64,
    pub carry_len: u64,
    pub carry_crc: u32,
    /// Each transaction the carry holds open, with the count of bundles
    /// applied when its first record arrived.
    pub open_since: Vec<(u64, u64)>,
    /// Transactions given up on; see the module docs.
    pub presumed_dead: Vec<u64>,
    /// Every file name the applied bundles wrote to: what replay creates a
    /// file the copy does not have yet from.
    pub known_files: Vec<String>,
    /// The generation the copy's files are (`crate::core::database::generation`):
    /// only its records are replayed onto them. `None` for a snapshot from
    /// before generations.
    #[serde(default)]
    pub generation: Option<String>,
}

impl FollowState {
    fn consistent(&self) -> bool {
        self.applied_lsn >= self.window_end
    }

    pub(super) fn save(&self, layout: &Layout) -> io::Result<()> {
        let body = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        let mut out = format!("{STATE_MAGIC} {:08x}\n", CRC.checksum(&body)).into_bytes();
        out.extend_from_slice(&body);
        write_atomic(&layout.state(), &out)
    }

    pub(super) fn load(layout: &Layout) -> io::Result<Self> {
        let bytes = std::fs::read(layout.state())?;
        let damaged = |why: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} is damaged ({why})", layout.state().display()),
            )
        };
        let split = bytes.iter().position(|&b| b == b'\n').ok_or_else(|| damaged("no header"))?;
        let header = std::str::from_utf8(&bytes[..split]).map_err(|_| damaged("header"))?;
        let body = &bytes[split + 1..];
        let crc = header
            .strip_prefix(STATE_MAGIC)
            .and_then(|rest| u32::from_str_radix(rest.trim(), 16).ok())
            .ok_or_else(|| damaged("header"))?;
        if CRC.checksum(body) != crc {
            return Err(damaged("checksum"));
        }
        serde_json::from_slice(body).map_err(|e| damaged(&e.to_string()))
    }
}

/// Where one followed database's files are.
#[derive(Clone, Debug)]
pub(super) struct Layout {
    dir: PathBuf,
    name: String,
}

impl Layout {
    pub(super) fn new(root: &Path, name: &str) -> Self {
        Self {
            dir: root.join(STANDBY_DIR),
            name: name.to_string(),
        }
    }

    pub(super) fn copy(&self) -> PathBuf {
        self.dir.join(&self.name)
    }

    fn state(&self) -> PathBuf {
        self.dir.join(format!("{}.state", self.name))
    }

    fn carry(&self, generation: u64) -> PathBuf {
        self.dir.join(format!("{}.carry.{generation}", self.name))
    }

    pub(super) fn replay(&self) -> PathBuf {
        self.dir.join(format!("{}.replay", self.name))
    }

    /// Every file of this name in the directory but the copy: `<name>.…`.
    fn own_files(&self) -> Vec<PathBuf> {
        let prefix = format!("{}.", self.name);
        std::fs::read_dir(&self.dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
                    .map(|e| e.path())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The copy and everything kept about it.
    fn remove_all(&self) {
        remove_quietly(&self.copy());
        self.remove_progress();
    }

    /// Everything kept about the copy, but not the copy.
    fn remove_progress(&self) {
        for path in self.own_files() {
            if let Err(e) = std::fs::remove_file(&path)
                && e.kind() != io::ErrorKind::NotFound
            {
                warn!("could not remove {}: {}", path.display(), e);
            }
        }
    }

    /// What a round that stopped part way left: its replay file, carries the
    /// progress file does not name, unfinished writes.
    fn sweep(&self, state: Option<&FollowState>) {
        let keep = state
            .filter(|s| s.carry_len > 0)
            .map(|s| self.carry(s.carry_generation));
        for path in self.own_files() {
            let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
            let stale = name.ends_with(".tmp")
                || path == self.replay()
                || (name.starts_with(&format!("{}.carry.", self.name)) && Some(&path) != keep.as_ref());
            if stale {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
}

fn remove_quietly(path: &Path) {
    if path.exists()
        && let Err(e) = std::fs::remove_dir_all(path)
    {
        warn!("could not remove {}: {}", path.display(), e);
    }
}

/// Written whole or not at all: to a temporary name, synced, renamed.
fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let temp = path.with_file_name(name);
    {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&temp, path)?;
    crate::core::wal::sync_parent_dir(path)
}

/// One bundle's place in a round's replay file.
#[derive(Clone, Debug)]
pub(super) struct BundleInfo {
    pub sequence: u64,
    pub archived_at: u64,
    pub files: Vec<String>,
    /// Offset of its first byte in the replay file.
    pub start: u64,
}

/// A round's replay file: the carry, then each new bundle in order.
pub(super) struct ReplayFile {
    out: io::BufWriter<std::fs::File>,
    len: u64,
    carry_len: u64,
    bundles: Vec<BundleInfo>,
}

impl ReplayFile {
    /// Starts the file with the carry, checked against what the progress
    /// file recorded of it.
    pub(super) fn begin(layout: &Layout, state: &FollowState) -> Result<Self, RoundError> {
        let file = std::fs::File::create(layout.replay()).map_err(RoundError::retry)?;
        let mut out = io::BufWriter::with_capacity(1024 * 1024, file);
        if state.carry_len > 0 {
            let path = layout.carry(state.carry_generation);
            let damaged = |why: String| {
                RoundError::Stop(
                    Phase::Failed,
                    format!(
                        "the held log of transactions still open ({}) is {why}; STANDBY RESEED {} \
                         starts the copy again",
                        path.display(),
                        state.name
                    ),
                )
            };
            let mut source = std::fs::File::open(&path).map_err(|e| damaged(format!("unreadable: {e}")))?;
            let mut digest = CRC.digest();
            let mut chunk = vec![0u8; 1024 * 1024];
            let mut copied = 0u64;
            loop {
                let n = source.read(&mut chunk).map_err(|e| damaged(format!("unreadable: {e}")))?;
                if n == 0 {
                    break;
                }
                digest.update(&chunk[..n]);
                out.write_all(&chunk[..n]).map_err(RoundError::retry)?;
                copied += n as u64;
            }
            if copied != state.carry_len || digest.finalize() != state.carry_crc {
                return Err(damaged("not what was recorded".to_string()));
            }
        }
        Ok(Self {
            out,
            len: state.carry_len,
            carry_len: state.carry_len,
            bundles: Vec::new(),
        })
    }

    pub(super) fn push(&mut self, segment: &SegmentEntry, bytes: &[u8]) -> io::Result<()> {
        self.bundles.push(BundleInfo {
            sequence: segment.sequence,
            archived_at: segment.archived_at,
            files: segment.files.clone(),
            start: self.len,
        });
        self.out.write_all(bytes)?;
        self.len += bytes.len() as u64;
        Ok(())
    }

    /// Flushed and synced: `(carry length, the bundles)`.
    pub(super) fn finish(self) -> io::Result<(u64, Vec<BundleInfo>)> {
        self.out
            .into_inner()
            .map_err(|e| io::Error::other(e.to_string()))?
            .sync_data()?;
        Ok((self.carry_len, self.bundles))
    }
}

/// Why a round did not complete.
#[derive(Debug)]
pub(super) enum RoundError {
    /// Worth trying again at the next round: the bucket, the network, a disk
    /// that filled. Nothing recorded moved, and the next round replays the
    /// same suffix again.
    Retry(String),
    /// The copy cannot be continued from here; rounds stop in this phase.
    Stop(Phase, String),
}

impl RoundError {
    fn retry(e: io::Error) -> Self {
        RoundError::Retry(e.to_string())
    }

    fn message(&self) -> &str {
        match self {
            RoundError::Retry(m) | RoundError::Stop(_, m) => m,
        }
    }
}

/// What one round did.
#[derive(Clone, Debug, Default)]
pub struct RoundReport {
    pub bundles: u32,
    pub records_applied: u64,
    pub records_discarded: u64,
    /// Bytes of log held for transactions the round left open.
    pub carry_bytes: u64,
    /// The round reached a change the log does not describe and stopped
    /// there: the generation it started.
    pub fenced: Option<(String, u64)>,
    /// The round seeded the copy again past such a change.
    pub reseeded: bool,
}

/// Replays the round's file onto the copy and records how far it got.
///
/// `state` is advanced only when this returns `Ok`, and then it is saved:
/// the new carry first, the progress file naming it next, the old carry
/// last. A stop anywhere before the progress file leaves the old one, whose
/// carry is still there, and the next round replays the same suffix again.
pub(super) fn apply_replay(
    state: &mut FollowState,
    layout: &Layout,
    carry_len: u64,
    bundles: &[BundleInfo],
    seen_high: u64,
    config: &StandbyConfig,
) -> Result<RoundReport, RoundError> {
    let replay = layout.replay();
    let total = std::fs::metadata(&replay).map_err(RoundError::retry)?.len();
    let scan = crate::core::wal::open_transactions(&replay).map_err(RoundError::retry)?;

    // A bundle ends where a record does. Anything else past the last whole
    // record is damage, and carrying on would replay the next bundle as if
    // the records lost here had never been written.
    if scan.valid_bytes < total && !tail_is_zeros(&replay, scan.valid_bytes).map_err(RoundError::retry)? {
        return Err(RoundError::Stop(
            Phase::Failed,
            format!(
                "an archived bundle of {} ends inside a log record ({} of {} bytes are whole \
                 records); the archive is damaged",
                state.name, scan.valid_bytes, total
            ),
        ));
    }

    // Before anything is applied: a transaction given up on whose commit has
    // arrived needs records the carry no longer holds.
    if let Some(txn) = state.presumed_dead.iter().find(|t| scan.committed.contains(t)) {
        return Err(RoundError::Stop(
            Phase::NeedsReseed,
            format!(
                "transaction {txn} of {} stayed open so long that the standby stopped holding its \
                 records, and its commit has now arrived; the copy cannot apply it. STANDBY \
                 RESEED {} starts again from a snapshot",
                state.name, state.name
            ),
        ));
    }

    let mut named: BTreeSet<String> = state.known_files.iter().cloned().collect();
    for bundle in bundles {
        named.extend(bundle.files.iter().cloned());
    }
    let named: Vec<String> = named.into_iter().collect();

    let (stats, span) = restore::replay_into(
        &replay,
        &layout.copy(),
        None,
        state.copied_at,
        &named,
        !state.replayed,
        state.generation.as_deref(),
        None,
    )
    .map_err(|e| {
            if e.kind() == io::ErrorKind::InvalidData {
                RoundError::Stop(Phase::Failed, format!("replaying the archive of {} failed: {e}", state.name))
            } else {
                RoundError::Retry(format!("replaying the archive of {} failed: {e}", state.name))
            }
        })?;
    // A record whose file the copy does not have, and whose start the log
    // does not cover, was written to a file made without a log record — a
    // rename's or a move's copy. The copy is missing that file, so it is not
    // what the primary holds; only a snapshot taken since has it.
    if stats.unresolved > 0 {
        return Err(RoundError::Stop(
            Phase::NeedsReseed,
            format!(
                "{} log record(s) of {} write to a file the copy does not have (made on the \
                 primary without a log record, as RENAME TABLE, STORAGE MOVE and ALTER rewrites \
                 make them). STANDBY RESEED {} once the primary has taken a snapshot since",
                stats.unresolved, state.name, state.name
            ),
        ));
    }

    // The new carry: from the first record of the oldest transaction still
    // open, past the ones given up on.
    let before = state.bundles_applied;
    let after = before + bundles.len() as u64;
    let prior: HashMap<u64, u64> = state.open_since.iter().copied().collect();
    let dead: HashSet<u64> = state.presumed_dead.iter().copied().collect();
    // Past a fence the replay stops at, nothing is carried: the copy waits
    // for a snapshot instead. Before the span (an earlier generation's), a
    // transaction is no business of the copy's.
    let mut open: Vec<(u64, u64, u64)> = scan
        .open
        .iter()
        .filter(|(txn, _, ordinal)| !dead.contains(txn) && span.stopped_at.is_none() && span.contains(*ordinal))
        .map(|&(txn, at, _)| {
            let since = if at < carry_len {
                prior.get(&txn).copied().unwrap_or(before)
            } else {
                before + bundles.iter().rposition(|b| b.start <= at).unwrap_or(0) as u64 + 1
            };
            (txn, at, since)
        })
        .collect();
    let mut given_up: Vec<u64> = Vec::new();
    if config.max_open_bundles > 0 {
        open.retain(|&(txn, _, since)| {
            let keep = after.saturating_sub(since) < config.max_open_bundles;
            if !keep {
                given_up.push(txn);
            }
            keep
        });
    }
    while config.max_carry_bytes > 0
        && let Some(&(txn, at, _)) = open.first()
        && scan.valid_bytes - at > config.max_carry_bytes
    {
        given_up.push(txn);
        open.remove(0);
    }
    for txn in &given_up {
        warn!(
            "Standby {}: transaction {txn} has had no commit for {} bundle(s); its records are \
             no longer held. A commit for it later stops the standby with `needs reseed`.",
            state.name,
            after.saturating_sub(prior.get(txn).copied().unwrap_or(before))
        );
    }
    let anchor = open.first().map(|&(_, at, _)| at);

    let generation = state.carry_generation + 1;
    let (carry_bytes, carry_crc) = match anchor {
        Some(at) => copy_carry(&replay, at, scan.valid_bytes, &layout.carry(generation)).map_err(RoundError::retry)?,
        None => (0, 0),
    };

    let old_carry = (state.carry_len > 0).then(|| layout.carry(state.carry_generation));
    state.carry_generation = generation;
    state.carry_len = carry_bytes;
    state.carry_crc = carry_crc;
    state.open_since = open.iter().map(|&(txn, _, since)| (txn, since)).collect();
    state.presumed_dead.extend(given_up);
    if state.presumed_dead.len() > PRESUMED_DEAD_KEPT {
        let excess = state.presumed_dead.len() - PRESUMED_DEAD_KEPT;
        state.presumed_dead.drain(..excess);
    }
    state.applied_lsn = state.applied_lsn.max(stats.last_commit_lsn);
    state.last_txn = state.last_txn.max(stats.last_txn);
    if let Some(last) = bundles.last() {
        state.last_sequence = Some(last.sequence);
    }
    state.last_archived_at = bundles.iter().map(|b| b.archived_at).fold(state.last_archived_at, u64::max);
    state.bundles_applied = after;
    state.known_files = named;
    state.replayed = true;
    state.generation = span.generation.clone();
    state.seen_high = state.seen_high.max(seen_high);
    state.save(layout).map_err(RoundError::retry)?;

    if let Some(old) = old_carry {
        let _ = std::fs::remove_file(old);
    }
    let _ = std::fs::remove_file(&replay);

    Ok(RoundReport {
        bundles: bundles.len() as u32,
        records_applied: stats.applied,
        records_discarded: stats.rolled_back,
        carry_bytes,
        fenced: span.stopped_at.map(|f| (f.generation, f.lsn)),
        reseeded: false,
    })
}

/// Whether everything in `path` from `from` on is zero.
fn tail_is_zeros(path: &Path, from: u64) -> io::Result<bool> {
    use std::io::Seek;
    let mut file = std::fs::File::open(path)?;
    file.seek(io::SeekFrom::Start(from))?;
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut chunk)?;
        if n == 0 {
            return Ok(true);
        }
        if chunk[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
    }
}

/// Copies `[from, to)` of `replay` into `carry`, durably: `(length, crc)`.
fn copy_carry(replay: &Path, from: u64, to: u64, carry: &Path) -> io::Result<(u64, u32)> {
    use std::io::Seek;
    let mut source = std::fs::File::open(replay)?;
    source.seek(io::SeekFrom::Start(from))?;
    let mut source = source.take(to - from);
    let mut name = carry.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let temp = carry.with_file_name(name);
    let mut digest = CRC.digest();
    {
        let mut out = io::BufWriter::with_capacity(1024 * 1024, std::fs::File::create(&temp)?);
        let mut chunk = vec![0u8; 1024 * 1024];
        loop {
            let n = source.read(&mut chunk)?;
            if n == 0 {
                break;
            }
            digest.update(&chunk[..n]);
            out.write_all(&chunk[..n])?;
        }
        out.into_inner().map_err(|e| io::Error::other(e.to_string()))?.sync_all()?;
    }
    std::fs::rename(&temp, carry)?;
    crate::core::wal::sync_parent_dir(carry)?;
    Ok((to - from, digest.finalize()))
}

/// Progress as `SHOW STANDBY STATUS` reports it, kept outside the round's
/// lock so the status never waits for a round.
#[derive(Clone, Debug, Default)]
struct Progress {
    applied_lsn: u64,
    primary_lsn: u64,
    last_archived_at: u64,
    snapshot_finished_at: u64,
    consistent: bool,
    last_round_at: Option<u64>,
    last_error: Option<String>,
}

/// One followed database.
struct Follower {
    name: String,
    prefix: String,
    /// The progress, under the lock a round holds for its whole run: a
    /// statement that changes the copy takes it, so it never races a round.
    work: tokio::sync::Mutex<Option<FollowState>>,
    phase: parking_lot::Mutex<(Phase, Option<String>)>,
    promoted_at: parking_lot::Mutex<Option<u64>>,
    awaiting: parking_lot::Mutex<Option<Awaiting>>,
    /// The snapshot the copy was seeded from, until a round replayed the log
    /// it needs: the source's retention keeps both.
    seeded_from: parking_lot::Mutex<Option<ReadPin>>,
    progress: parking_lot::Mutex<Progress>,
    halted: AtomicBool,
    looping: AtomicBool,
    wake: tokio::sync::Notify,
}

impl Follower {
    fn new(name: &str, prefix: &str, phase: Phase, reason: Option<String>, state: Option<FollowState>) -> Arc<Self> {
        let progress = state.as_ref().map(progress_of).unwrap_or_default();
        Arc::new(Self {
            name: name.to_string(),
            prefix: prefix.to_string(),
            work: tokio::sync::Mutex::new(state),
            phase: parking_lot::Mutex::new((phase, reason)),
            promoted_at: parking_lot::Mutex::new(None),
            awaiting: parking_lot::Mutex::new(None),
            seeded_from: parking_lot::Mutex::new(None),
            progress: parking_lot::Mutex::new(Progress {
                last_error: None,
                ..progress
            }),
            halted: AtomicBool::new(false),
            looping: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
        })
    }

    fn phase(&self) -> Phase {
        self.phase.lock().0
    }

    fn set_phase(&self, phase: Phase, reason: Option<String>) {
        *self.phase.lock() = (phase, reason);
    }

    fn entry(&self) -> SetEntry {
        let (phase, reason) = self.phase.lock().clone();
        SetEntry {
            name: self.name.clone(),
            prefix: self.prefix.clone(),
            phase,
            reason,
            promoted_at: *self.promoted_at.lock(),
            awaiting: self.awaiting.lock().clone(),
        }
    }

    fn halt(&self) {
        self.halted.store(true, Ordering::Release);
        self.wake.notify_one();
    }
}

fn progress_of(state: &FollowState) -> Progress {
    Progress {
        applied_lsn: state.applied_lsn,
        primary_lsn: 0,
        last_archived_at: state.last_archived_at,
        snapshot_finished_at: state.snapshot_finished_at,
        consistent: state.consistent(),
        last_round_at: None,
        last_error: None,
    }
}

/// One row of `SHOW STANDBY STATUS`.
#[derive(Clone, Debug)]
pub struct StandbyStatus {
    pub name: String,
    pub prefix: String,
    /// `seeding`, `following`, `reseeding`, `needs reseed`, `failed` or
    /// `promoted`.
    pub state: String,
    pub applied_lsn: u64,
    /// The newest commit the prefix holds for the database.
    pub primary_lsn: u64,
    /// Now, less when the last bundle applied was archived (the snapshot's
    /// end before any was).
    pub lag_secs: Option<u64>,
    pub last_round_at: Option<u64>,
    pub last_error: Option<String>,
}

/// Every followed database of one location.
pub struct StandbyService {
    /// This server's own backup configuration: the bucket, endpoint and
    /// credentials every source prefix is read with.
    base: BackupConfig,
    client: BackupClient,
    /// One client per source prefix, each with the keys of that prefix's
    /// catalogue when it is encrypted.
    sources: parking_lot::Mutex<BTreeMap<String, BackupClient>>,
    root: PathBuf,
    catalog: Option<RcArc<DatabaseCatalog>>,
    config: StandbyConfig,
    followers: parking_lot::Mutex<BTreeMap<String, Arc<Follower>>>,
    /// One statement at a time changes the set.
    statements: tokio::sync::Mutex<()>,
    /// Serialises writes of [`SET_FILE`].
    set_file: parking_lot::Mutex<()>,
    background: AtomicBool,
    me: OnceLock<Weak<StandbyService>>,
}

static SERVICE: OnceLock<Arc<StandbyService>> = OnceLock::new();

/// The standby service the server started, if it has one.
pub fn service() -> Option<Arc<StandbyService>> {
    SERVICE.get().cloned()
}

/// Opens the service over `root`, resumes what it followed, and starts the
/// rounds: what the server does at start, after the catalogue and the backup
/// service are up.
pub async fn install(
    base: BackupConfig,
    root: &Path,
    catalog: Option<RcArc<DatabaseCatalog>>,
    config: StandbyConfig,
) -> io::Result<Arc<StandbyService>> {
    let service = StandbyService::open(base, root, catalog, config).await?;
    service.spawn_background();
    let _ = SERVICE.set(service.clone());
    Ok(service)
}

impl StandbyService {
    /// Reads the followed set and every copy's progress. A copy whose progress
    /// cannot be read is kept as `failed` for an operator to reseed or stop;
    /// a promotion a stop interrupted is finished.
    pub async fn open(
        base: BackupConfig,
        root: &Path,
        catalog: Option<RcArc<DatabaseCatalog>>,
        config: StandbyConfig,
    ) -> io::Result<Arc<Self>> {
        let client = BackupClient::new(&base)?;
        let service = Arc::new(Self {
            base,
            client,
            sources: Default::default(),
            root: root.to_path_buf(),
            catalog,
            config,
            followers: parking_lot::Mutex::new(BTreeMap::new()),
            statements: tokio::sync::Mutex::new(()),
            set_file: parking_lot::Mutex::new(()),
            background: AtomicBool::new(false),
            me: OnceLock::new(),
        });
        let _ = service.me.set(Arc::downgrade(&service));

        let dir = root.join(STANDBY_DIR);
        let entries: Vec<SetEntry> = match std::fs::read(dir.join(SET_FILE)) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{} cannot be read ({e}); the standby copies it lists are not resumed", dir.join(SET_FILE).display()),
                )
            })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };

        for entry in entries {
            let layout = Layout::new(root, &entry.name);
            let follower = match entry.phase {
                Phase::Promoted => {
                    let f = Follower::new(&entry.name, &entry.prefix, Phase::Promoted, None, None);
                    *f.promoted_at.lock() = entry.promoted_at;
                    f
                }
                Phase::Promoting => service.resume_promotion(&entry, &layout).await,
                // Its copy is being made again, and may be half made: the
                // next round starts the seed over, whatever is there.
                Phase::Reseeding => {
                    let f = Follower::new(&entry.name, &entry.prefix, Phase::Reseeding, entry.reason.clone(), FollowState::load(&layout).ok());
                    *f.awaiting.lock() = entry.awaiting.clone();
                    f
                }
                phase => match FollowState::load(&layout) {
                    Ok(state) => {
                        layout.sweep(Some(&state));
                        Follower::new(&entry.name, &entry.prefix, phase, entry.reason.clone(), Some(state))
                    }
                    Err(e) => {
                        error!("Standby {}: {e}", entry.name);
                        Follower::new(
                            &entry.name,
                            &entry.prefix,
                            Phase::Failed,
                            Some(format!("its progress cannot be read ({e}); STANDBY RESEED {} starts again", entry.name)),
                            None,
                        )
                    }
                },
            };
            service.followers.lock().insert(entry.name.clone(), follower);
        }

        // A seed that a stop interrupted was never added to the set: what it
        // left is removed, as a restore's half-built directory is.
        if let Ok(listing) = std::fs::read_dir(&dir) {
            let followed: BTreeSet<String> = service.followers.lock().keys().cloned().collect();
            for e in listing.flatten() {
                let file = e.file_name().to_string_lossy().into_owned();
                if file == SET_FILE || file == format!("{SET_FILE}.tmp") {
                    continue;
                }
                let owner = file.split('.').next().unwrap_or_default().to_string();
                if !followed.contains(&owner) {
                    warn!("removing {}: a standby copy nothing follows", e.path().display());
                    if e.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                        remove_quietly(&e.path());
                    } else {
                        let _ = std::fs::remove_file(e.path());
                    }
                }
            }
        }
        service.persist_set()?;
        Ok(service)
    }

    /// Starts a round loop for every database followed, and for those
    /// followed later.
    pub fn spawn_background(self: &Arc<Self>) {
        self.background.store(true, Ordering::Release);
        let followers: Vec<Arc<Follower>> = self.followers.lock().values().cloned().collect();
        for follower in followers {
            self.spawn_loop(&follower);
        }
    }

    /// Whether anything is followed or was promoted.
    pub fn is_empty(&self) -> bool {
        self.followers.lock().is_empty()
    }

    fn spawn_loop(&self, follower: &Arc<Follower>) {
        if !self.background.load(Ordering::Acquire)
            || self.config.round_secs == 0
            || follower.halted.load(Ordering::Acquire)
            || follower.looping.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let Some(me) = self.me.get().cloned() else { return };
        let follower = follower.clone();
        let interval = Duration::from_secs(self.config.round_secs);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {}
                    _ = follower.wake.notified() => {}
                }
                if follower.halted.load(Ordering::Acquire) {
                    break;
                }
                let Some(service) = me.upgrade() else { break };
                if matches!(follower.phase(), Phase::Following | Phase::Reseeding) {
                    let _ = service.run_round(&follower).await;
                }
            }
            follower.looping.store(false, Ordering::Release);
        });
    }

    fn layout(&self, name: &str) -> Layout {
        Layout::new(&self.root, name)
    }

    /// This server's backup configuration, pointed at `prefix`.
    fn source_client(&self, config: &BackupConfig) -> BackupClient {
        let prefix = config.normalized_prefix();
        self.sources
            .lock()
            .entry(prefix.clone())
            .or_insert_with(|| self.client.for_prefix(prefix))
            .clone()
    }

    fn source_config(&self, prefix: &str) -> BackupConfig {
        BackupConfig {
            prefix: prefix.to_string(),
            ..self.base.clone()
        }
    }

    fn persist_set(&self) -> io::Result<()> {
        let _serial = self.set_file.lock();
        let entries: Vec<SetEntry> = self.followers.lock().values().map(|f| f.entry()).collect();
        let dir = self.root.join(STANDBY_DIR);
        if entries.is_empty() && !dir.join(SET_FILE).exists() {
            return Ok(());
        }
        std::fs::create_dir_all(&dir)?;
        write_atomic(
            &dir.join(SET_FILE),
            &serde_json::to_vec_pretty(&entries).map_err(io::Error::other)?,
        )
    }

    fn persist_set_logged(&self) {
        if let Err(e) = self.persist_set() {
            error!("Could not record the standby set in {}: {e}", self.root.join(STANDBY_DIR).display());
        }
    }

    // ---- statements ---------------------------------------------------------

    /// `STANDBY FOLLOW DATABASE name FROM S3 PREFIX 'prefix'`: seeds a copy of
    /// `name` from the newest snapshot at `prefix` that holds it, replays what
    /// that snapshot needs, and follows from there.
    pub async fn follow(&self, name: &str, prefix: &str) -> Result<StandbyStatus, String> {
        crate::core::database::catalog::validate_name(name)?;
        let _serial = self.statements.lock().await;
        let held = self.catalog.as_ref().is_some_and(|c| c.get(name).is_some() || c.default_name() == name)
            || self.root.join(name).exists();
        let existing = self.followers.lock().get(name).cloned();
        if let Some(f) = existing {
            // A promoted entry is only the memory of a promotion. Once that
            // database is gone (dropped after a failover back), the name can
            // be followed again: without this, a shard that was promoted to
            // once could never hold that database's standby again.
            if f.phase() == Phase::Promoted && !held {
                self.followers.lock().remove(name);
                self.persist_set().map_err(|e| format!("could not forget the earlier promotion of {name}: {e}"))?;
                info!("Standby: {name} was promoted here and has since been dropped; following it again");
            } else if f.phase() == Phase::Promoted {
                return Err(format!(
                    "\"{name}\" was promoted here and is a database of this server; drop it before following it again"
                ));
            } else {
                return Err(format!(
                    "\"{name}\" is already followed; STANDBY STOP {name} first to follow it from somewhere else"
                ));
            }
        }
        if let Some(catalog) = &self.catalog
            && (catalog.get(name).is_some() || catalog.default_name() == name)
        {
            return Err(format!("a database named \"{name}\" already exists on this server"));
        }
        if self.root.join(name).exists() {
            return Err(format!(
                "{} already exists; a promoted copy would need its place",
                self.root.join(name).display()
            ));
        }
        if self.source_config(prefix).normalized_prefix() == self.base.normalized_prefix() {
            return Err("that is this server's own backup prefix; a standby follows another server's".to_string());
        }

        let layout = self.layout(name);
        let (state, pin) = match self.seed(&layout, name, prefix, None).await {
            Ok(seeded) => seeded,
            Err(e) => {
                layout.remove_all();
                return Err(e.message().to_string());
            }
        };
        let follower = Follower::new(name, prefix, Phase::Following, None, Some(state));
        *follower.seeded_from.lock() = Some(pin);
        // The first round replays what the snapshot needs. One that cannot is
        // a follow that did not happen.
        if let Err(e) = self.run_round(&follower).await {
            layout.remove_all();
            return Err(format!("{name} was seeded but its archived log could not be replayed: {e}"));
        }
        self.followers.lock().insert(name.to_string(), follower.clone());
        self.persist_set().map_err(|e| {
            format!("{name} is seeded, but the standby set could not be recorded ({e}); it will not resume after a restart")
        })?;
        self.spawn_loop(&follower);
        info!("Standby: following {name} from s3://{}/{}", self.base.bucket, self.source_config(prefix).normalized_prefix());
        Ok(self.status_of(&follower))
    }

    /// `STANDBY STOP name`: stops following and removes the copy. A promoted
    /// database is only forgotten here; it is the catalogue's now.
    pub async fn stop(&self, name: &str) -> Result<(), String> {
        let _serial = self.statements.lock().await;
        let follower = self.follower(name)?;
        follower.halt();
        let mut slot = follower.work.lock().await;
        if follower.phase() != Phase::Promoted {
            self.layout(name).remove_all();
        }
        *slot = None;
        self.followers.lock().remove(name);
        self.persist_set().map_err(|e| format!("could not record that {name} is no longer followed: {e}"))?;
        info!("Standby: stopped following {name}");
        Ok(())
    }

    /// `STANDBY RESEED name`: throws the copy away and seeds it again from
    /// the newest snapshot that holds it.
    pub async fn reseed(&self, name: &str) -> Result<StandbyStatus, String> {
        let _serial = self.statements.lock().await;
        let follower = self.follower(name)?;
        if matches!(follower.phase(), Phase::Promoted | Phase::Promoting) {
            return Err(format!("{name} was promoted; it is a database of this server, not a copy"));
        }
        let mut slot = follower.work.lock().await;
        *slot = None;
        let layout = self.layout(name);
        match self.seed(&layout, name, &follower.prefix, None).await {
            Ok((state, pin)) => {
                *slot = Some(state);
                *follower.seeded_from.lock() = Some(pin);
            }
            Err(e) => {
                let e = e.message().to_string();
                layout.remove_all();
                follower.set_phase(Phase::Failed, Some(format!("reseeding failed: {e}")));
                self.persist_set_logged();
                return Err(e);
            }
        }
        *follower.awaiting.lock() = None;
        follower.set_phase(Phase::Following, None);
        let outcome = self.round_locked(&follower, &mut slot).await;
        self.settle(&follower, &slot, &outcome);
        self.persist_set_logged();
        drop(slot);
        outcome.map_err(|e| e.message().to_string())?;
        follower.halted.store(false, Ordering::Release);
        self.spawn_loop(&follower);
        Ok(self.status_of(&follower))
    }

    /// `STANDBY PROMOTE name`: a last round, then the copy becomes a database
    /// of this server, and nothing is followed any more.
    pub async fn promote(&self, name: &str) -> Result<String, String> {
        let _serial = self.statements.lock().await;
        let Some(catalog) = self.catalog.clone() else {
            return Err("promoting needs the server's catalogue, which this standby service was not given".to_string());
        };
        let follower = self.follower(name)?;
        let mut slot = follower.work.lock().await;
        match follower.phase() {
            Phase::Following => {}
            Phase::Promoted => return Err(format!("{name} is already promoted")),
            phase => {
                return Err(format!(
                    "{name} is {}; only a copy that is following can be promoted",
                    state_word(phase, false)
                ));
            }
        }
        catalog.admits_new(name, "STANDBY PROMOTE")?;
        let outcome = self.round_locked(&follower, &mut slot).await;
        self.settle(&follower, &slot, &outcome);
        if let Err(e) = outcome {
            return Err(format!("the last round before promoting {name} failed, so it was not promoted: {}", e.message()));
        }
        let state = slot.clone().ok_or_else(|| format!("{name} has no copy to promote"))?;
        if !state.consistent() {
            return Err(format!(
                "{name} has replayed through LSN {} of the {} its snapshot needs; it is not consistent yet",
                state.applied_lsn, state.window_end
            ));
        }

        // The ledger and vault files the log does not carry, through what
        // the copy has replayed (`sidecars`). Before anything changes: a
        // promoted vault without its newer keys could never open its newer
        // secrets, so a failure here leaves the copy following.
        let layout = self.layout(name);
        self.promote_sidecars(&catalog, &follower.prefix, &layout, &state)
            .await
            .map_err(|e| format!("{name} was not promoted: its ledger and vault files could not be laid down: {e}"))?;

        follower.halt();
        follower.set_phase(Phase::Promoting, None);
        self.persist_set().map_err(|e| format!("could not record the promotion of {name}: {e}"))?;
        match finish_promotion(&catalog, &layout, &state).await {
            Ok(()) => {
                *slot = None;
                layout.remove_progress();
                follower.set_phase(Phase::Promoted, None);
                *follower.promoted_at.lock() = Some(timeutil::now_unix());
                self.persist_set_logged();
                info!("Standby: promoted {name} at LSN {}", state.applied_lsn);
                Ok(format!("{name} promoted at LSN {}", state.applied_lsn))
            }
            Err(e) => {
                // The copy is where it was (the adopt moves it back), and the
                // leftovers removed were only what a promoted copy must not
                // have: following can go on.
                follower.set_phase(Phase::Following, Some(format!("promotion failed: {e}")));
                follower.progress.lock().last_error = Some(format!("promotion failed: {e}"));
                follower.halted.store(false, Ordering::Release);
                self.persist_set_logged();
                drop(slot);
                self.spawn_loop(&follower);
                Err(format!("{name} could not be promoted: {e}"))
            }
        }
    }

    /// Lays the source's sidecar shipments for this database, from the
    /// seed snapshot's first sequence on, those of the copy's generation
    /// ([`super::sidecars::shipments_for`]), onto the copy (or the directory the ledger names for it once it
    /// is a database here).
    async fn promote_sidecars(
        &self,
        catalog: &DatabaseCatalog,
        prefix: &str,
        layout: &Layout,
        state: &FollowState,
    ) -> io::Result<u32> {
        let config = self.source_config(prefix);
        let client = self.source_client(&config);
        let manifest = read_manifest(&client, &config).await.map_err(|e| io::Error::other(e.message().to_string()))?;
        let segments = manifest.segments_for(&state.name);
        let shipments = super::sidecars::shipments_for(
            &manifest.sidecars,
            &state.name,
            state.first_sequence,
            crate::core::database::generation::read(&layout.copy()).as_deref(),
            &segments,
            Some(state.applied_lsn),
        );
        if shipments.is_empty() {
            return Ok(0);
        }
        let copy = layout.copy();
        let final_store = catalog.root_path().map_or_else(|| copy.clone(), |root| root.join(&state.name));
        let dir = restore::sidecar_destination(&copy, &final_store);
        let mut applied = 0;
        for shipment in shipments {
            let body = client.get_object(&shipment.key).await?;
            let body = tokio::task::spawn_blocking(move || zstd::stream::decode_all(&body[..]))
                .await
                .map_err(|e| io::Error::other(format!("sidecar decompressor panicked: {e}")))??;
            for problem in super::sidecars::apply(&dir, shipment, &body)? {
                warn!("Promoting {}: {problem}", state.name);
            }
            applied += 1;
        }
        Ok(applied)
    }

    /// One round now, whatever the schedule: for `STANDBY PROMOTE`'s own and
    /// for tests that drive rounds themselves.
    pub async fn round_now(&self, name: &str) -> Result<RoundReport, String> {
        let follower = self.follower(name)?;
        self.run_round(&follower).await
    }

    /// `SHOW STANDBY STATUS`, ordered by name.
    pub fn status(&self) -> Vec<StandbyStatus> {
        let followers: Vec<Arc<Follower>> = self.followers.lock().values().cloned().collect();
        followers.iter().map(|f| self.status_of(f)).collect()
    }

    fn follower(&self, name: &str) -> Result<Arc<Follower>, String> {
        self.followers
            .lock()
            .get(name)
            .cloned()
            .ok_or_else(|| format!("\"{name}\" is not followed by a standby here"))
    }

    fn status_of(&self, follower: &Follower) -> StandbyStatus {
        let (phase, reason) = follower.phase.lock().clone();
        let progress = follower.progress.lock().clone();
        let lag_secs = match phase {
            Phase::Promoted => None,
            _ => {
                let since = if progress.last_archived_at > 0 {
                    progress.last_archived_at
                } else {
                    progress.snapshot_finished_at
                };
                (since > 0).then(|| timeutil::now_unix().saturating_sub(since))
            }
        };
        StandbyStatus {
            name: follower.name.clone(),
            prefix: follower.prefix.clone(),
            state: state_word(phase, progress.consistent).to_string(),
            applied_lsn: progress.applied_lsn,
            primary_lsn: progress.primary_lsn,
            lag_secs,
            last_round_at: progress.last_round_at,
            last_error: progress.last_error.or(reason),
        }
    }

    // ---- rounds -------------------------------------------------------------

    async fn run_round(&self, follower: &Follower) -> Result<RoundReport, String> {
        let mut slot = follower.work.lock().await;
        if !matches!(follower.phase(), Phase::Following | Phase::Reseeding) {
            return Err(format!("{} is {}; no round runs", follower.name, state_word(follower.phase(), false)));
        }
        let outcome = self.round_locked(follower, &mut slot).await;
        self.settle(follower, &slot, &outcome);
        outcome.map_err(|e| e.message().to_string())
    }

    /// Records a round's outcome where the status and the set see it.
    fn settle(&self, follower: &Follower, slot: &Option<FollowState>, outcome: &Result<RoundReport, RoundError>) {
        {
            let mut progress = follower.progress.lock();
            if let Some(state) = slot {
                let primary_lsn = progress.primary_lsn;
                *progress = Progress {
                    primary_lsn,
                    last_round_at: progress.last_round_at,
                    last_error: progress.last_error.clone(),
                    ..progress_of(state)
                };
            }
            progress.last_round_at = Some(timeutil::now_unix());
            progress.last_error = match outcome {
                Ok(_) => None,
                Err(e) => Some(e.message().to_string()),
            };
        }
        if !matches!(outcome, Err(RoundError::Retry(_))) {
            *follower.seeded_from.lock() = None;
        }
        match outcome {
            Ok(_) => {}
            Err(RoundError::Retry(m)) => warn!("Standby {}: round failed, retrying: {m}", follower.name),
            Err(RoundError::Stop(phase, m)) => {
                error!("Standby {}: stopped ({}): {m}", follower.name, state_word(*phase, false));
                follower.set_phase(*phase, Some(m.clone()));
                self.persist_set_logged();
            }
        }
    }

    async fn round_locked(&self, follower: &Follower, slot: &mut Option<FollowState>) -> Result<RoundReport, RoundError> {
        if follower.phase() == Phase::Reseeding {
            return self.auto_reseed(follower, slot).await;
        }
        let report = self.follow_round(follower, slot).await?;
        let Some((generation, lsn)) = report.fenced.clone() else {
            return Ok(report);
        };
        // A change the log cannot carry: the copy is good up to it, and is
        // made again from the first snapshot taken after it.
        warn!(
            "Standby {}: the primary's files changed at LSN {lsn} in a way its log does not \
             describe (generation {generation}); seeding again from the first snapshot taken after it",
            follower.name
        );
        *follower.awaiting.lock() = Some(Awaiting { generation, lsn });
        follower.set_phase(Phase::Reseeding, None);
        self.persist_set_logged();
        match self.auto_reseed(follower, slot).await {
            Ok(mut reseeded) => {
                reseeded.bundles += report.bundles;
                Ok(reseeded)
            }
            Err(e) => Err(e),
        }
    }

    /// A [`Phase::Reseeding`] copy's round: when the catalogue holds a
    /// snapshot taken after the fence it waits past, the copy is thrown away
    /// and seeded from that snapshot, then followed as before. A stop part
    /// way leaves the phase recorded, and the next start seeds again.
    async fn auto_reseed(&self, follower: &Follower, slot: &mut Option<FollowState>) -> Result<RoundReport, RoundError> {
        let name = follower.name.clone();
        let Some(awaiting) = follower.awaiting.lock().clone() else {
            return Err(RoundError::Stop(
                Phase::Failed,
                format!("{name} was reseeding with no record of what it waits for; STANDBY RESEED {name}"),
            ));
        };
        let config = self.source_config(&follower.prefix);
        let client = self.source_client(&config);
        let manifest = read_manifest(&client, &config).await?;
        let mut after: HashSet<String> = manifest
            .fences
            .iter()
            .filter(|f| f.database == name && f.lsn >= awaiting.lsn)
            .map(|f| f.generation.clone())
            .collect();
        after.insert(awaiting.generation.clone());
        let ready = manifest
            .snapshots
            .iter()
            .any(|s| s.generation_of(&name).is_some_and(|g| after.contains(g)));
        if !ready {
            return Err(RoundError::Retry(format!(
                "waiting for the primary to take a snapshot after generation {} of {name} (LSN {})",
                awaiting.generation, awaiting.lsn
            )));
        }
        *slot = None;
        let layout = self.layout(&name);
        let (state, pin) = self.seed(&layout, &name, &follower.prefix, Some(&after)).await?;
        *slot = Some(state);
        *follower.seeded_from.lock() = Some(pin);
        *follower.awaiting.lock() = None;
        follower.set_phase(Phase::Following, None);
        self.persist_set_logged();
        info!("Standby {name}: seeded again past generation {}", awaiting.generation);
        let mut report = Box::pin(self.round_locked(follower, slot)).await?;
        report.reseeded = true;
        Ok(report)
    }

    async fn follow_round(&self, follower: &Follower, slot: &mut Option<FollowState>) -> Result<RoundReport, RoundError> {
        let Some(state) = slot.as_mut() else {
            return Err(RoundError::Stop(
                Phase::Failed,
                format!("{} has no copy; STANDBY RESEED {} makes one", follower.name, follower.name),
            ));
        };
        let name = follower.name.clone();
        let layout = self.layout(&name);
        let config = self.source_config(&follower.prefix);
        let client = self.source_client(&config);
        let manifest = read_manifest(&client, &config).await?;
        if manifest.instance_id != state.source_instance {
            return Err(RoundError::Stop(
                Phase::Failed,
                format!(
                    "s3://{}/{} now holds the backups of instance {}, but {name} was seeded from {}",
                    config.bucket,
                    config.normalized_prefix(),
                    manifest.instance_id,
                    state.source_instance
                ),
            ));
        }
        follower.progress.lock().primary_lsn = primary_lsn(&manifest, &name);

        // Every bundle below the lowest the catalogue still lists is gone. A
        // bundle at or past what the last read saw was never read, and may
        // have been this database's.
        let floor = manifest
            .segments
            .iter()
            .map(|s| s.sequence)
            .min()
            .unwrap_or_else(|| manifest.next_segment_sequence());
        if floor > state.seen_high {
            return Err(RoundError::Stop(
                Phase::NeedsReseed,
                format!(
                    "the primary removed archived bundles {}..{} before this standby read them \
                     (retention or a rollover); some may have been {name}'s, so the copy cannot \
                     continue. STANDBY RESEED {name} starts again from the newest snapshot",
                    state.seen_high, floor
                ),
            ));
        }
        let seen_high = manifest.next_segment_sequence().max(state.seen_high);

        let new: Vec<SegmentEntry> = manifest
            .segments_for(&name)
            .into_iter()
            .filter(|s| match state.last_sequence {
                Some(last) => s.sequence > last,
                None => s.sequence >= state.first_sequence,
            })
            .cloned()
            .collect();
        if new.is_empty() {
            state.seen_high = seen_high;
            state.save(&layout).map_err(RoundError::retry)?;
            return Ok(RoundReport::default());
        }

        let mut file = ReplayFile::begin(&layout, state)?;
        for segment in &new {
            let bytes = restore::fetch_segment(&client, &segment.key)
                .await
                .map_err(|e| RoundError::Retry(format!("could not fetch {}: {e}", segment.key)))?;
            file.push(segment, &bytes).map_err(RoundError::retry)?;
        }
        let (carry_len, bundles) = file.finish().map_err(RoundError::retry)?;

        let mut working = state.clone();
        let standby = self.config.clone();
        let (working, outcome) = tokio::task::spawn_blocking(move || {
            let outcome = apply_replay(&mut working, &layout, carry_len, &bundles, seen_high, &standby);
            (working, outcome)
        })
        .await
        .map_err(|e| RoundError::Retry(format!("the replay task panicked: {e}")))?;
        let report = outcome?;
        *state = working;
        Ok(report)
    }

    /// A new copy of `name`, unpacked from the newest snapshot that holds it.
    /// Not replayed yet: the first round does that, and the snapshot stays
    /// pinned at its source until then.
    async fn seed(
        &self,
        layout: &Layout,
        name: &str,
        prefix: &str,
        allowed: Option<&HashSet<String>>,
    ) -> Result<(FollowState, ReadPin), RoundError> {
        let refused = |m: String| RoundError::Stop(Phase::Failed, m);
        let config = self.source_config(prefix);
        let client = self.source_client(&config);
        let newest_with = |manifest: &Manifest| {
            manifest
                .snapshots_newest_first()
                .into_iter()
                .filter(|s| allowed.is_none_or(|a| s.generation_of(name).is_some_and(|g| a.contains(g))))
                .find(|s| s.windows.iter().any(|w| w.database == name))
                .cloned()
        };
        // Pinned, and chosen from a catalogue read after that, as a restore
        // chooses (`pins`).
        let gate = super::retention_gate().read().await;
        let mut pinned: Option<ReadPin> = None;
        let mut waits = super::pins::PUT_BACK_WAITS_MS.into_iter();
        let (manifest, snapshot, pin) = loop {
            let manifest = read_manifest(&client, &config).await?;
            let Some(snapshot) = newest_with(&manifest) else {
                if pinned.is_some()
                    && let Some(ms) = waits.next()
                {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    continue;
                }
                return Err(refused(format!(
                    "no snapshot at s3://{}/{} holds a database named \"{name}\"",
                    config.bucket,
                    config.normalized_prefix()
                )));
            };
            match pinned.take() {
                Some(pin) if pin.is_of(&snapshot.id) => break (manifest, snapshot, pin),
                _ => pinned = Some(ReadPin::new(&client, &config, &snapshot.id).await),
            }
        };
        drop(gate);
        let snapshot = &snapshot;
        let floor = snapshot.first_segment_sequence.ok_or_else(|| {
            format!(
                "snapshot {} predates bundle sequences, which a standby follows by; take a new \
                 snapshot on the primary (BACKUP DATABASE)",
                snapshot.id
            )
        })
        .map_err(refused)?;
        let window = snapshot.window_for(name).expect("found by its window");
        if let Some(table) = snapshot.uncovered.iter().find(|u| u.database == name) {
            return Err(refused(format!(
                "snapshot {} does not hold {} ({}), so a copy of {name} would lack it",
                snapshot.id,
                table.qualified(),
                table.reason
            )));
        }
        if let Some(table) = snapshot.cold_tables.iter().find(|c| c.database == name) {
            return Err(refused(format!(
                "{name} keeps table {} on a key/value store, which has no log to follow",
                table.table
            )));
        }
        // A customer-controlled database (docs/customer-keys.md §6): its
        // copy replays plaintext, so a follower needs its key, and its carry
        // and replay files beside the copy would hold its rows outside any
        // encrypted directory. Refused, never followed in the clear.
        let sealed = format!("{}{name}/", manifest::SEALED_NAMES_PREFIX);
        if snapshot.files.iter().any(|f| f.starts_with(&sealed)) {
            return Err(refused(format!(
                "{name} is customer-controlled: following it needs its key on this node and an encrypted \
                 layout for the standby's files, which this build does not have yet"
            )));
        }
        // The restore's refusal, for one database: a window the archive does
        // not reach yet leaves a copy that is not consistent.
        if window.end_lsn > window.start_lsn {
            let archived = manifest
                .segments_for(name)
                .into_iter()
                .filter(|s| manifest::segment_needed_by(snapshot, s))
                .map(|s| s.last_lsn)
                .max()
                .unwrap_or(0);
            if archived < window.end_lsn {
                return Err(RoundError::Retry(format!(
                    "snapshot {} needs the log of {name} through LSN {}, and the catalogue reaches \
                     LSN {archived}",
                    snapshot.id, window.end_lsn
                )));
            }
        }

        layout.remove_all();
        let copy = layout.copy();
        std::fs::create_dir_all(&copy).map_err(|e| RoundError::Retry(format!("could not create {}: {e}", copy.display())))?;
        let within = format!("{name}/");
        let select = within.clone();
        restore::download_snapshot_selected(&client, snapshot, &copy, move |entry| {
            entry.strip_prefix(select.as_str()).map(str::to_string)
        })
        .await
        .map_err(|e| RoundError::Retry(format!("could not unpack snapshot {}: {e}", snapshot.id)))?;
        #[cfg(test)]
        if {
            let mut failing = FAIL_NEXT_SEED.lock();
            let at = failing.iter().position(|p| p == prefix);
            at.map(|i| failing.remove(i)).is_some()
        } {
            return Err(RoundError::Retry("injected: the seed stopped after unpacking".to_string()));
        }
        for object in &snapshot.objects {
            if let Some(rest) = object.name.strip_prefix(&within) {
                restore::download_object_as(&client, object, &copy, rest)
                    .await
                    .map_err(|e| RoundError::Retry(format!("could not fetch {}: {e}", object.key)))?;
            }
        }
        // The database's own files must be ones the snapshot copied. A
        // database that appeared while it copied (created then, or moved into
        // place by a promotion, a branch or a mode switch) is named in it
        // with no bytes, and the loop below would make every one of its files
        // empty: its storage pool file, which no log carries, then fails to
        // parse, and its tables would be whatever the log since then rebuilt
        // on empty files. Refused as "no snapshot", which a caller answers by
        // taking one (`BACKUP DATABASE`), and retried rather than failed: the
        // next snapshot holds the database whole.
        let mut uncopied: Vec<&str> = vec!["db_data_schema.db"];
        if snapshot.files.iter().any(|f| f.strip_prefix(&within) == Some(crate::core::storage::POOL_FILE)) {
            uncopied.push(crate::core::storage::POOL_FILE);
        }
        uncopied.retain(|file| !copy.join(file).is_file());
        if !uncopied.is_empty() {
            layout.remove_all();
            return Err(RoundError::Retry(format!(
                "no snapshot at s3://{}/{} holds a complete copy of \"{name}\" yet: the newest, {}, names \
                 {} without the bytes, as a snapshot does for a database that appeared while it was being \
                 copied; take a new snapshot on the primary (BACKUP DATABASE)",
                config.bucket,
                config.normalized_prefix(),
                snapshot.id,
                uncopied.join(" and ")
            )));
        }
        // A file created while the copy ran is named with no entry; replay
        // needs it to exist before it writes into it.
        for file in &snapshot.files {
            if let Some(rest) = file.strip_prefix(&within)
                && super::archive::is_safe_name(rest)
            {
                let path = copy.join(rest);
                if !path.exists() {
                    if let Some(parent) = path.parent() {
                        std::fs::create_dir_all(parent).map_err(RoundError::retry)?;
                    }
                    std::fs::File::create(&path).map_err(RoundError::retry)?;
                }
            }
        }
        if !copy.join("db_data_schema.db").is_file() {
            return Err(refused(format!("snapshot {} holds no database files under {within}", snapshot.id)));
        }
        // A table on a storage location has its own log and its own place in
        // the snapshot; following one database's directory would leave it out.
        // A location with nothing of this database's on it is no matter.
        let outside = crate::core::storage::tables_placed_outside(&copy).map_err(|e| refused(e.to_string()))?;
        if !outside.is_empty() {
            return Err(refused(format!(
                "{name} keeps tables outside its directory ({}), which have logs of their own \
                 or none, and a standby does not follow them",
                outside.iter().map(|(t, at)| format!("{t} on {at}")).collect::<Vec<_>>().join(", ")
            )));
        }

        let state = FollowState {
            name: name.to_string(),
            prefix: prefix.to_string(),
            source_instance: manifest.instance_id.clone(),
            source_location: manifest.source_location.clone(),
            snapshot_id: snapshot.id.clone(),
            snapshot_finished_at: snapshot.finished_at,
            seeded_at: timeutil::now_unix(),
            copied_at: window.start_lsn,
            window_end: window.end_lsn,
            first_sequence: floor,
            last_sequence: None,
            seen_high: manifest.next_segment_sequence(),
            replayed: false,
            // A window nothing committed in is consistent as copied, and has
            // no bundle to replay to say so: the copy stands at its end.
            applied_lsn: if window.end_lsn <= window.start_lsn { window.end_lsn } else { 0 },
            last_txn: 0,
            last_archived_at: 0,
            bundles_applied: 0,
            carry_generation: 0,
            carry_len: 0,
            carry_crc: 0,
            open_since: Vec::new(),
            presumed_dead: Vec::new(),
            known_files: Vec::new(),
            generation: crate::core::database::generation::read(&copy)
                .or_else(|| snapshot.generation_of(name).map(str::to_string)),
        };
        state.save(layout).map_err(|e| RoundError::Retry(format!("could not record the copy's progress: {e}")))?;
        info!(
            "Standby: seeded {name} from snapshot {} (taken {})",
            snapshot.id,
            timeutil::format_rfc3339(snapshot.finished_at)
        );
        Ok((state, pin))
    }

    /// A promotion a stop interrupted: finished if the copy is still there,
    /// recorded as done if the catalogue already serves it.
    async fn resume_promotion(&self, entry: &SetEntry, layout: &Layout) -> Arc<Follower> {
        let name = &entry.name;
        let promoted = |follower: Arc<Follower>| {
            follower.set_phase(Phase::Promoted, None);
            *follower.promoted_at.lock() = Some(timeutil::now_unix());
            follower
        };
        if self.catalog.as_ref().is_some_and(|c| c.get(name).is_some()) {
            layout.remove_all();
            return promoted(Follower::new(name, &entry.prefix, Phase::Promoted, None, None));
        }
        let state = FollowState::load(layout);
        match (&self.catalog, state) {
            (Some(catalog), Ok(state)) if layout.copy().is_dir() => {
                warn!("Standby: finishing the promotion of {name} a stop interrupted");
                match finish_promotion(catalog, layout, &state).await {
                    Ok(()) => {
                        layout.remove_progress();
                        promoted(Follower::new(name, &entry.prefix, Phase::Promoted, None, None))
                    }
                    Err(e) => Follower::new(
                        name,
                        &entry.prefix,
                        Phase::Following,
                        Some(format!("promotion failed: {e}")),
                        Some(state),
                    ),
                }
            }
            _ => Follower::new(
                name,
                &entry.prefix,
                Phase::Failed,
                Some("a promotion was interrupted and left no copy to finish it with".to_string()),
                None,
            ),
        }
    }
}

/// The newest commit the catalogue holds for `database`.
fn primary_lsn(manifest: &Manifest, database: &str) -> u64 {
    manifest.segments_for(database).iter().map(|s| s.last_lsn).max().unwrap_or(0)
}

fn state_word(phase: Phase, consistent: bool) -> &'static str {
    match phase {
        Phase::Reseeding => "reseeding",
        Phase::Following | Phase::Promoting if !consistent => "seeding",
        Phase::Following | Phase::Promoting => "following",
        Phase::NeedsReseed => "needs reseed",
        Phase::Failed => "failed",
        Phase::Promoted => "promoted",
    }
}

async fn read_manifest(client: &BackupClient, config: &BackupConfig) -> Result<Manifest, RoundError> {
    let key = config.key(manifest::MANIFEST_KEY);
    match client.get_object(&key).await {
        Ok(bytes) => client.open_catalogue(&bytes).await.map_err(|e| {
            let why = format!("the catalogue at s3://{}/{key} cannot be read: {e}", config.bucket);
            // A key service that does not answer may answer the next round.
            if e.kind() == io::ErrorKind::NotConnected { RoundError::Retry(why) } else { RoundError::Stop(Phase::Failed, why) }
        }),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Err(RoundError::Retry(format!(
            "no backup catalogue at s3://{}/{key}",
            config.bucket
        ))),
        Err(e) => Err(RoundError::Retry(format!("could not read s3://{}/{key}: {e}", config.bucket))),
    }
}

/// Turns the copy into a database of `catalog`: what a restore removes from
/// a restored directory goes, the log's counters are carried past what was
/// replayed, the pool file is pointed at where the database will be, and
/// the directory is adopted.
async fn finish_promotion(catalog: &DatabaseCatalog, layout: &Layout, state: &FollowState) -> Result<(), String> {
    let copy = layout.copy();
    let name = &state.name;
    // The same leftovers a restore removes: a log-shaped file would be
    // replayed a second time at the first open, the staging directory holds
    // nothing of this server's, and the instance id is the primary's.
    for leftover in [
        crate::core::wal::DEFAULT_WAL_NAME,
        super::INSTANCE_FILE,
        "restore_replay.wal",
        "RESTORED.json",
    ] {
        if let Err(e) = std::fs::remove_file(copy.join(leftover))
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(format!("could not remove {leftover} from the copy: {e}"));
        }
    }
    remove_quietly(&copy.join(super::STAGING_DIR));
    // Replication's log and state are the primary node's, as a branch
    // leaves them behind.
    if let Ok(entries) = std::fs::read_dir(&copy) {
        for e in entries.flatten() {
            if e.file_name().to_string_lossy().starts_with("db_replication.") {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }

    // The marks the snapshot copied are the primary's as of the snapshot;
    // the log replayed since went past them. A database opened under the old
    // ones would hand out commit sequences its own backups have already seen
    // from the primary's history.
    let wal = copy.join(crate::core::wal::DEFAULT_WAL_NAME);
    let mark = |suffix: &str, at_least: u64| -> Result<(), String> {
        let mut file = wal.file_name().unwrap_or_default().to_os_string();
        file.push(suffix);
        let path = wal.with_file_name(file);
        let current = std::fs::read_to_string(&path).ok().and_then(|t| t.trim().parse::<u64>().ok()).unwrap_or(0);
        if at_least > current {
            write_atomic(&path, at_least.to_string().as_bytes()).map_err(|e| format!("could not write {}: {e}", path.display()))?;
        }
        Ok(())
    };
    mark(crate::core::wal::LSN_MARK_SUFFIX, state.applied_lsn)?;
    mark(crate::core::wal::TXN_MARK_SUFFIX, state.last_txn + 1)?;

    let final_dir = layout
        .dir
        .parent()
        .map(|root| root.join(name))
        .ok_or_else(|| "the standby directory has no parent".to_string())?;
    let source = (!state.source_location.is_empty())
        .then(|| Path::new(&state.source_location).join(name).to_string_lossy().into_owned());
    match crate::core::storage::repoint_restored_pool(&copy, &final_dir, source.as_deref(), &[]) {
        Ok(dropped) if !dropped.is_empty() => {
            return Err(format!(
                "the copy places tables outside its directory ({}), which it does not hold",
                dropped.join(", ")
            ));
        }
        Ok(_) => {}
        Err(e) => return Err(format!("could not point the copy's storage pool at {}: {e}", final_dir.display())),
    }
    crate::core::database::incompat::fence_restored_directory(&copy).map_err(|e| e.to_string())?;

    catalog.adopt_directory(name, &copy).await.map(|_| ())
}

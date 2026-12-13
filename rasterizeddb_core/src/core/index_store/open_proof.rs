//! The open's proof (docs/persistent-indexes.md §4, slice B14): whether a
//! file set's snapshot may be trusted, checked without writing anything,
//! and the FILTER section it hands the load when it may.
//!
//! # The checks, in order
//!
//! A snapshot is used only if **every** check passes. Each failure is a
//! [`Reject`], logged at info by the caller and counted here
//! ([`rejected_total`]), and the table rebuilds exactly as before B14.
//!
//! | # | Check | [`Reject`] |
//! |---|---|---|
//! | 1 | the file set has a directory (P33) | `Excluded` |
//! | 2 | no `_flt.db` evidence beside `.ixm`, and no legacy pair (§5) | `FltEvidence` |
//! | 3 | the word is `Clean` (the log ends `CLEAN`, nothing wrote since), or `Dirty` with a crash delta's base (below) | `NotClean` |
//! | 4 | the slot epoch is the recovered `rdb.ixe` record's | `EpochUnproven` |
//! | 5 | `.ixm` reads, as this incarnation's log | `NoLog`, `LogUnreadable`, `ForeignLog` |
//! | 6 | its last good record is `CLEAN` with no byte after it (B9's `proven_clean`), or, on a `Dirty` word, `CLEAN` then `DIRTY_TRACKED` with no byte after (`delta_base`) | `LogNotClean`, `TrailingBytes` |
//! | 7 | the `CLEAN`'s identity equals the files and the binary, field by field: incarnation, slot epoch, slot count, pointer and row file lengths, the version tuple (`FILTER_DERIVE_VERSION` and `persist::FORMAT_VER` among it), shape hash, filter configuration hash; for a delta's base the slot count and the two lengths may have grown | `Identity(field)` |
//! | 8 | `.ixs` opens, and its length is the `CLEAN`'s | `NoSnapshot`, `SnapshotUnreadable`, `SnapshotLength` |
//! | 9 | read once as a stream (B17: never held whole), its header crc32c, every section's crc32c and the footer xxh64 verify | `SnapshotCorrupt`, `SnapshotUnreadable` |
//! | 10 | its footer is the `CLEAN`'s, and its header's identity is the `CLEAN`'s | `Footer`, `SnapshotIdentity(field)` |
//! | 11 | it holds a FILTER section exactly when the table has a filter | `NoFilterSection`, `UnexpectedFilterSection` |
//!
//! # A crash delta
//!
//! A log ending `CLEAN`, `DIRTY_TRACKED` (`marker`'s module documentation)
//! with `.ixs` still in place is a snapshot that no write since changed
//! under: every slot it holds still holds what it captured, or a version
//! retired since, which a stale entry tolerates (§0). The proof then hands
//! the load [`Proven::delta_from`], the captured slot count: the filter
//! backfills from there (its sealed image resumes at that slot), and the
//! index load indexes the slots from there before the indexes are ready.
//! Nothing is vouched: the word stays `Dirty`, so the next clean point
//! seals again.
//!
//! The load itself (`TableFilters::load_sealed`) then checks the section's
//! own superblock and column list; a rejection there is `FilterLoad`. The
//! INDEX sections' entries go to the index load ([`super::load`], B17),
//! which reads each again against its crc32c; a failure there rebuilds the
//! indexes and leaves the filter loaded.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};

use super::file_gate::{FileGate, FltAtOpen};
use super::gate_word::GateState;
use super::identity::{Identity, IdentityField};
use super::marker;
use super::snapshot::{self, SectionEntry, SectionKind};

/// Why an open did not trust its snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reject {
    Excluded,
    FltEvidence,
    NotClean(GateState),
    EpochUnproven,
    NoLog,
    LogUnreadable(String),
    ForeignLog,
    LogNotClean,
    TrailingBytes(u64),
    Identity(IdentityField),
    NoSnapshot,
    SnapshotUnreadable(String),
    SnapshotLength { clean: u64, file: u64 },
    SnapshotCorrupt(String),
    Footer,
    SnapshotIdentity(IdentityField),
    NoFilterSection,
    UnexpectedFilterSection,
    FilterLoad(String),
    /// A key/value table's files are not in the states its snapshot
    /// recorded (docs/kv-partitions.md §2).
    StoreState,
}

impl Reject {
    /// The counter's index, one per variant (an identity field counts under
    /// its variant).
    fn code(&self) -> usize {
        match self {
            Reject::Excluded => 0,
            Reject::FltEvidence => 1,
            Reject::NotClean(_) => 2,
            Reject::EpochUnproven => 3,
            Reject::NoLog => 4,
            Reject::LogUnreadable(_) => 5,
            Reject::ForeignLog => 6,
            Reject::LogNotClean => 7,
            Reject::TrailingBytes(_) => 8,
            Reject::Identity(_) => 9,
            Reject::NoSnapshot => 10,
            Reject::SnapshotUnreadable(_) => 11,
            Reject::SnapshotLength { .. } => 12,
            Reject::SnapshotCorrupt(_) => 13,
            Reject::Footer => 14,
            Reject::SnapshotIdentity(_) => 15,
            Reject::NoFilterSection => 16,
            Reject::UnexpectedFilterSection => 17,
            Reject::FilterLoad(_) => 18,
            Reject::StoreState => 19,
        }
    }

    /// A short, stable name, for the counter's label and the log.
    pub fn name(&self) -> &'static str {
        NAMES[self.code()]
    }
}

const NAMES: [&str; 20] = [
    "excluded",
    "flt_evidence",
    "not_clean",
    "epoch_unproven",
    "no_log",
    "log_unreadable",
    "foreign_log",
    "log_not_clean",
    "trailing_bytes",
    "identity",
    "no_snapshot",
    "snapshot_unreadable",
    "snapshot_length",
    "snapshot_corrupt",
    "footer",
    "snapshot_identity",
    "no_filter_section",
    "unexpected_filter_section",
    "filter_load",
    "store_state",
];

static REJECTED: [AtomicU64; 20] = [const { AtomicU64::new(0) }; 20];
static LOADED: AtomicU64 = AtomicU64::new(0);

/// Opens that rejected their snapshot for `reason` (by [`Reject::name`]).
pub fn rejected_total(reason: &str) -> u64 {
    NAMES
        .iter()
        .position(|n| *n == reason)
        .map_or(0, |i| REJECTED[i].load(Ordering::Relaxed))
}

/// `rdb_index_snapshot_loaded_total`: opens that loaded a snapshot's
/// FILTER section instead of rebuilding.
pub fn loaded_total() -> u64 {
    LOADED.load(Ordering::Relaxed)
}

/// Counts and logs a rejection. `Excluded` and `NoLog` are the normal case
/// of a table that never had a snapshot and are counted but logged at
/// debug only.
pub fn note_rejected(stem: &str, why: &Reject) {
    REJECTED[why.code()].fetch_add(1, Ordering::Relaxed);
    match why {
        Reject::Excluded | Reject::NoLog => log::debug!("{stem}: no index snapshot to load ({})", why.name()),
        _ => log::info!("{stem}: the index snapshot is not used ({}: {why:?}); rebuilding", why.name()),
    }
}

/// Test builds: the last refusal of the snapshot at each `.ixm` path, so a
/// test that expected a load can say which check refused it (the counters
/// above are process-wide and the log is not kept).
#[cfg(test)]
static LAST_REJECTED: std::sync::Mutex<Vec<(std::path::PathBuf, String)>> = std::sync::Mutex::new(Vec::new());

/// Notes `why` for the snapshot whose log is `ixm` ([`last_rejected_at`]).
#[cfg(test)]
pub fn note_rejected_at(ixm: Option<std::path::PathBuf>, why: &Reject) {
    let Some(ixm) = ixm else { return };
    let mut last = LAST_REJECTED.lock().unwrap_or_else(|e| e.into_inner());
    last.retain(|(p, _)| *p != ixm);
    if last.len() >= 4096 {
        last.remove(0);
    }
    last.push((ixm, format!("{}: {why:?}", why.name())));
}

/// The last refusal noted for the snapshot whose log is `ixm`.
#[cfg(test)]
pub fn last_rejected_at(ixm: &std::path::Path) -> Option<String> {
    let last = LAST_REJECTED.lock().unwrap_or_else(|e| e.into_inner());
    last.iter().rev().find(|(p, _)| p == ixm).map(|(_, why)| why.clone())
}

/// Counts a load.
pub fn note_loaded() {
    LOADED.fetch_add(1, Ordering::Relaxed);
}

/// What a proven snapshot hands the load.
#[derive(Debug)]
pub struct Proven {
    /// The FILTER section's bytes, verified; `None` when the table has no
    /// filter (and the snapshot, correctly, no section).
    pub filter: Option<Vec<u8>>,
    /// The INDEX sections' entries, checked with the rest of the file; the
    /// index load reads each again against its crc32c (B17).
    pub index: Vec<SectionEntry>,
    /// The GIN sections' entries, one per gin index in `for_schema` order
    /// (phase 3): each item as its eight big-endian bytes, in the INDEX
    /// section layout.
    pub gin: Vec<SectionEntry>,
    /// Where the snapshot is, for that read.
    pub source: snapshot::SnapshotSource,
    /// A crash delta's base (module documentation): the slot count the
    /// snapshot was captured over, from which the load indexes the rest.
    /// `None` for a clean snapshot.
    pub delta_from: Option<u64>,
}

/// Runs the checks of the module documentation against `expected`, the
/// identity the files and this binary have now (the row layer builds it at
/// open, as the seal built it at capture). Reads `.ixm` and `.ixs`; writes
/// nothing. `has_filter` is whether the table will have a filter.
pub fn prove(gate: &FileGate, flt: &FltAtOpen, expected: &Identity, has_filter: bool) -> Result<Proven, Reject> {
    super::file_gate::blocking(|| prove_now(gate, flt, expected, has_filter))
}

fn prove_now(gate: &FileGate, flt: &FltAtOpen, expected: &Identity, has_filter: bool) -> Result<Proven, Reject> {
    let (Some(ixm), Some(ixs)) = (gate.ixm_path(), gate.ixs_path()) else {
        return Err(Reject::Excluded);
    };
    if flt.refuses_snapshot() {
        return Err(Reject::FltEvidence);
    }
    let state = gate.state();
    if !matches!(state, GateState::Clean | GateState::Dirty) {
        return Err(Reject::NotClean(state));
    }
    // A `Dirty` word is refused as `NotClean`, as before the crash delta,
    // unless its log is this incarnation's delta base: what else is wrong
    // with the log only matters to a `Clean` one.
    let dirty = state == GateState::Dirty;
    let not_clean = |r: Reject| if dirty { Reject::NotClean(state) } else { r };
    if !gate.epoch_proven() {
        return Err(not_clean(Reject::EpochUnproven));
    }
    let log = match std::fs::read(&ixm) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(not_clean(Reject::NoLog)),
        Err(e) => return Err(not_clean(Reject::LogUnreadable(e.to_string()))),
    };
    let scan = marker::scan(&log).map_err(|e| not_clean(Reject::LogUnreadable(e.to_string())))?;
    if scan.incarnation != expected.incarnation || scan.incarnation != gate.incarnation() {
        return Err(not_clean(Reject::ForeignLog));
    }
    let (clean, delta_from) = match (state, scan.proven_clean(), scan.delta_base()) {
        (GateState::Clean, Some(c), _) => (*c, None),
        (GateState::Dirty, _, Some(c)) => (*c, Some(c.identity.n_slots)),
        (GateState::Dirty, _, None) => return Err(Reject::NotClean(state)),
        _ if scan.state() == marker::LogState::Clean => return Err(Reject::TrailingBytes(scan.trailing())),
        _ => return Err(Reject::LogNotClean),
    };
    let mismatch = match delta_from {
        None => clean.identity.first_mismatch(expected),
        Some(_) => clean.identity.first_mismatch_grown(expected),
    };
    if let Some(field) = mismatch {
        return Err(Reject::Identity(field));
    }
    // Streamed once, front to back, never held whole (§4 "The load"): only
    // the FILTER section is kept. The INDEX sections are read again, one at
    // a time and each against its crc32c, by the index load (B17).
    let mut file = match std::fs::File::open(&ixs) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(Reject::NoSnapshot),
        Err(e) => return Err(Reject::SnapshotUnreadable(e.to_string())),
    };
    let file_len = file.metadata().map_err(|e| Reject::SnapshotUnreadable(e.to_string()))?.len();
    if file_len != clean.snapshot_len {
        return Err(Reject::SnapshotLength {
            clean: clean.snapshot_len,
            file: file_len,
        });
    }
    let mut reader = io::BufReader::with_capacity(1 << 16, &mut file);
    let streamed = std::time::Instant::now();
    let snap = snapshot::verify_stream(&mut reader, file_len, |e| e.kind == SectionKind::Filter && e.ordinal == 0)
        .map_err(|e| match e {
            snapshot::StreamError::Format(f) => Reject::SnapshotCorrupt(f.to_string()),
            snapshot::StreamError::Io(e) => Reject::SnapshotUnreadable(e.to_string()),
        })?;
    log::debug!("{}: {file_len} snapshot bytes read and checked in {:.3} s", ixs.display(), streamed.elapsed().as_secs_f64());
    if snap.footer != clean.footer {
        return Err(Reject::Footer);
    }
    if let Some(field) = snap.header.identity.first_mismatch(&clean.identity) {
        return Err(Reject::SnapshotIdentity(field));
    }
    let section = snap.kept.into_iter().next().map(|(_, b)| b);
    let index: Vec<SectionEntry> =
        snap.header.sections.iter().filter(|e| e.kind == SectionKind::Index).copied().collect();
    let gin: Vec<SectionEntry> = snap.header.sections.iter().filter(|e| e.kind == SectionKind::Gin).copied().collect();
    let proven = |filter| Proven {
        filter,
        index,
        gin,
        source: snapshot::SnapshotSource::File(ixs.clone()),
        delta_from,
    };
    match (section, has_filter) {
        (Some(b), true) => Ok(proven(Some(b))),
        (None, false) => Ok(proven(None)),
        (None, true) => Err(Reject::NoFilterSection),
        (Some(_), false) => Err(Reject::UnexpectedFilterSection),
    }
}

#[cfg(test)]
#[path = "open_proof_tests.rs"]
mod tests;

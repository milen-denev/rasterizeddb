//! Which level-0 block ranges this node owns (sharding-plan.md B1a.4).
//!
//! Installed once a node starts as a shard; until then every check passes
//! with one relaxed load, so a server built with `sharding` but run as a
//! plain database behaves exactly as one built without it.

use std::sync::atomic::{AtomicBool, Ordering};

use arc_swap::ArcSwapOption;

use crate::core::partition::map::PointRange;
use crate::core::shard_hooks::StampOp;

/// The ranges this node may stamp rows in: what it owns and what its own
/// moves are bringing in. Block ranges `[lo, hi)` over level-0 blocks, sorted
/// and disjoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ownership {
    pub shard_id: u32,
    pub map_epoch: u64,
    pub owned: Vec<(u64, u64)>,
    pub incoming: Vec<(u64, u64)>,
    /// Owned ranges whose writes are held for a move's copy and hand-off
    /// (B2 step 2): read as usual, stamped never (`57P03`, before effect).
    pub fenced: Vec<(u64, u64)>,
    /// Writes to reference tables are held too: a clone split's hand-off,
    /// between the split and the map that names the new shard, would leave
    /// them out of its copy.
    pub reference_fenced: bool,
    /// The clone split this shard is the source of, from its Split entry
    /// until the fence it stands on is lifted.
    pub split: Option<Split>,
}

/// `SHARD SPLIT`: the blocks another shard's clone took over, and the id
/// the hand-off checks on both sides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Split {
    pub lo: u64,
    pub hi: u64,
    pub to: u32,
    pub id: String,
}

/// Whether `s` can name a split: it is written into state files.
pub fn is_split_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl Ownership {
    /// True when every level-0 block `range` reaches is owned or incoming.
    pub fn may_stamp(&self, range: PointRange) -> bool {
        if range.is_empty() {
            return true;
        }
        let lo = range.lo >> 16;
        // The last block the range reaches: hi is exclusive, in points.
        let hi = ((range.hi - 1) >> 16) as u64 + 1;
        covers(&self.owned, &self.incoming, lo, hi)
    }

    /// True when no level-0 block `range` reaches is one the map gives this
    /// shard (`owned`): a partition a fan-out's part must not read. That is
    /// a move's copy still coming in (incoming: a move in flight, one that
    /// failed, or one whose tool died), and a source's span after the map
    /// moved it away but before `SHARD GIVE` made it FOREIGN. Either way
    /// another shard answers for those rows.
    pub fn owns_none_of(&self, range: PointRange) -> bool {
        if range.is_empty() {
            return false;
        }
        let lo = range.lo >> 16;
        let hi = ((range.hi - 1) >> 16) as u64 + 1;
        !self.owned.iter().any(|&(a, b)| a < hi && lo < b)
    }
}

/// True when `[lo, hi)` lies within the union of `a` and `b`.
fn covers(a: &[(u64, u64)], b: &[(u64, u64)], mut lo: u64, hi: u64) -> bool {
    while lo < hi {
        let next = a
            .iter()
            .chain(b)
            .filter(|&&(l, h)| l <= lo && lo < h)
            .map(|&(_, h)| h)
            .max();
        match next {
            Some(h) => lo = h,
            None => return false,
        }
    }
    true
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static OWNERSHIP: ArcSwapOption<Ownership> = ArcSwapOption::const_empty();

/// Installs (or replaces) this node's ownership; from now on every stamp is
/// checked against it.
pub fn install(o: Ownership) {
    OWNERSHIP.store(Some(std::sync::Arc::new(o)));
    ACTIVE.store(true, Ordering::Release);
}

/// The ownership installed, if this node is a shard.
pub fn current() -> Option<std::sync::Arc<Ownership>> {
    if !ACTIVE.load(Ordering::Relaxed) {
        return None;
    }
    OWNERSHIP.load_full()
}

/// [`crate::core::shard_hooks::check_stamp`] with the feature built in.
#[inline]
pub fn check_stamp(range: Option<PointRange>, op: StampOp, table: &str) -> std::io::Result<()> {
    if !ACTIVE.load(Ordering::Relaxed) {
        return Ok(());
    }
    match check_slow(range, op, table) {
        Err(e) if !is_replica() => Err(e),
        _ => Ok(()),
    }
}

#[cfg(feature = "sharding_raft")]
tokio::task_local! {
    static REPLICA: ();
}

/// Runs `work`, the application of an entry of this shard's Raft log: its
/// rows passed the check where they were first written. A transaction that
/// wrote before a fence may commit after it, and a clone of another shard
/// owns nothing yet.
#[cfg(feature = "sharding_raft")]
pub async fn as_replica<F: std::future::Future>(work: F) -> F::Output {
    REPLICA.scope((), work).await
}

/// Whether this is the application of a Raft entry ([`as_replica`]).
pub(crate) fn is_replica() -> bool {
    #[cfg(feature = "sharding_raft")]
    return REPLICA.try_with(|_| ()).is_ok();
    #[cfg(not(feature = "sharding_raft"))]
    false
}

#[cold]
fn check_slow(range: Option<PointRange>, op: StampOp, table: &str) -> std::io::Result<()> {
    let Some(o) = OWNERSHIP.load_full() else {
        return Ok(());
    };
    // A plain table is a global one: its rows live on every shard's copy and
    // are written by the home shard's statements (B1a.8); B1a decides who may
    // write it, so the hook passes it here.
    let Some(range) = range else {
        if o.reference_fenced && super::reference::is_any(table) {
            return Err(std::io::Error::other(format!(
                "57P03: writes to reference table \"{table}\" are fenced on shard {} for a split; retry after it",
                o.shard_id
            )));
        }
        return Ok(());
    };
    if o.may_stamp(range) {
        let lo = range.lo >> 16;
        let hi = ((range.hi - 1) >> 16) as u64 + 1;
        if let Some(&(flo, fhi)) = o.fenced.iter().find(|&&(flo, fhi)| lo < fhi && flo < hi) {
            return Err(std::io::Error::other(format!(
                "57P03: blocks [{flo:#x}, {fhi:#x}) of shard {} are fenced for a move; retry after it",
                o.shard_id
            )));
        }
        return Ok(());
    }
    Err(std::io::Error::other(format!(
        "RDB02: shard {} does not own points {:#018x}..{:#x} ({op:?} refused at map epoch {}); the router's map is stale",
        o.shard_id, range.lo, range.hi, o.map_epoch
    )))
}

/// The file holding a shard's in-flight ownership (incoming and fenced
/// ranges) across restarts: what the map does not say.
pub const STATE_FILE: &str = "rdb_shard_ownership";

static DATA_DIR: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// The shard's data directory, once started.
pub fn data_dir() -> Option<&'static std::path::Path> {
    DATA_DIR.get().map(|p| p.as_path())
}

/// Where [`STATE_FILE`] lives; set once by the shard start.
pub fn set_data_dir(dir: std::path::PathBuf) {
    let _ = DATA_DIR.set(dir);
}

/// Reads the in-flight state `dir` recorded: an [`Ownership`] with nothing
/// else in it.
pub fn read_state(dir: &std::path::Path) -> Result<Ownership, String> {
    let path = dir.join(STATE_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Ownership::default()),
        Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
    };
    let mut o = Ownership::default();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let mut w = line.split_whitespace();
        let kind = w.next();
        let lo = w.next().and_then(|v| u64::from_str_radix(v.trim_start_matches("0x"), 16).ok());
        let hi = w.next().and_then(|v| u64::from_str_radix(v.trim_start_matches("0x"), 16).ok());
        match (kind, lo, hi) {
            (Some("incoming"), Some(lo), Some(hi)) => o.incoming.push((lo, hi)),
            (Some("fenced"), Some(lo), Some(hi)) => o.fenced.push((lo, hi)),
            (Some("reference"), None, None) => o.reference_fenced = true,
            (Some("split"), Some(lo), Some(hi)) => match (w.next().and_then(|v| v.parse().ok()), w.next()) {
                (Some(to), Some(id)) => o.split = Some(Split { lo, hi, to, id: id.to_string() }),
                _ => return Err(format!("{} has a malformed line {line:?}", path.display())),
            },
            _ => return Err(format!("{} has a malformed line {line:?}", path.display())),
        }
    }
    Ok(o)
}

fn write_state(o: &Ownership) -> Result<(), String> {
    use std::io::Write;
    let Some(dir) = DATA_DIR.get() else {
        return Err("internal error: the shard's data directory is not known".to_string());
    };
    let mut text = String::new();
    for (lo, hi) in &o.incoming {
        text.push_str(&format!("incoming {lo:#x} {hi:#x}\n"));
    }
    for (lo, hi) in &o.fenced {
        text.push_str(&format!("fenced {lo:#x} {hi:#x}\n"));
    }
    if o.reference_fenced {
        text.push_str("reference\n");
    }
    if let Some(s) = &o.split {
        text.push_str(&format!("split {:#x} {:#x} {} {}\n", s.lo, s.hi, s.to, s.id));
    }
    let path = dir.join(STATE_FILE);
    let tmp = dir.join(format!("{STATE_FILE}.tmp"));
    let io = |e: std::io::Error| format!("cannot record the shard's ownership in {}: {e}", path.display());
    let mut f = std::fs::File::create(&tmp).map_err(io)?;
    f.write_all(text.as_bytes()).map_err(io)?;
    f.sync_all().map_err(io)?;
    drop(f);
    std::fs::rename(&tmp, &path).map_err(io)?;
    crate::core::sync_path::sync_dir(dir).map_err(io)?;
    Ok(())
}

/// Replaces the ownership with `edit` of it, durably first.
fn update(edit: impl FnOnce(&mut Ownership)) -> Result<Ownership, String> {
    let Some(cur) = current() else {
        return Err("this node is not a shard (--role shard)".to_string());
    };
    let mut next = (*cur).clone();
    edit(&mut next);
    for list in [&mut next.incoming, &mut next.fenced] {
        list.sort_unstable();
        list.dedup();
    }
    write_state(&next)?;
    install(next.clone());
    Ok(next)
}

/// Removes `[lo, hi)` from every range of `list`, splitting where needed.
fn subtract(list: &mut Vec<(u64, u64)>, lo: u64, hi: u64) {
    let mut out = Vec::with_capacity(list.len() + 1);
    for &(a, b) in list.iter() {
        if b <= lo || a >= hi {
            out.push((a, b));
            continue;
        }
        if a < lo {
            out.push((a, lo));
        }
        if b > hi {
            out.push((hi, b));
        }
    }
    *list = out;
}

/// Fences owned blocks `[lo, hi)` for a move: their writes are refused.
pub fn fence(lo: u64, hi: u64) -> Result<Ownership, String> {
    update(|o| o.fenced.push((lo, hi)))
}

pub fn unfence(lo: u64, hi: u64) -> Result<Ownership, String> {
    update(|o| {
        subtract(&mut o.fenced, lo, hi);
        // Writes land there again: the clone no longer has every row.
        if o.split.as_ref().is_some_and(|s| s.lo < hi && lo < s.hi) {
            o.split = None;
        }
    })
}

/// Holds (`on`) or lets go writes to reference tables.
pub fn fence_reference(on: bool) -> Result<Ownership, String> {
    update(|o| {
        o.reference_fenced = on;
        if !on {
            // The rows are the clone's too only while they stand still. Once
            // the map names it, the split has done its work.
            o.split = None;
        }
    })
}

/// Records a split of `[lo, hi)`, which must be fenced, and the reference
/// tables with it.
pub fn record_split(split: Split) -> Result<Ownership, String> {
    let Some(cur) = current() else {
        return Err("this node is not a shard (--role shard)".to_string());
    };
    if !covers(&cur.owned, &[], split.lo, split.hi) {
        return Err(format!("55000: this shard does not own all of blocks [{:#x}, {:#x})", split.lo, split.hi));
    }
    if !covers(&cur.fenced, &[], split.lo, split.hi) || !cur.reference_fenced {
        return Err(format!(
            "55000: a split needs its blocks and the reference tables fenced first: SHARD FENCE RANGE {:#x} {:#x} and \
             SHARD FENCE REFERENCE TABLES, and every transaction older than the fences ended",
            split.lo, split.hi
        ));
    }
    update(|o| o.split = Some(split))
}

/// [`record_split`] from the log, where the leader checked it.
#[cfg(feature = "sharding_raft")]
pub fn replay_split(split: Split) -> Result<Ownership, String> {
    update(|o| o.split = Some(split))
}

/// Marks `[lo, hi)` as coming in by this shard's own move: it may stamp
/// rows there before the map gives it the range.
pub fn add_incoming(lo: u64, hi: u64) -> Result<Ownership, String> {
    update(|o| o.incoming.push((lo, hi)))
}

/// Takes `[lo, hi)` out of this shard's ownership altogether (a move handed
/// it off): neither owned, incoming nor fenced.
pub fn give_up(lo: u64, hi: u64) -> Result<Ownership, String> {
    update(|o| {
        subtract(&mut o.owned, lo, hi);
        subtract(&mut o.incoming, lo, hi);
        subtract(&mut o.fenced, lo, hi);
    })
}

/// A newer map's ranges become what this shard owns; what they now cover
/// stops being incoming.
pub fn adopt_map(owned: Vec<(u64, u64)>, map_epoch: u64) -> Result<Ownership, String> {
    update(|o| {
        for &(lo, hi) in &owned {
            subtract(&mut o.incoming, lo, hi);
        }
        o.owned = owned;
        o.map_epoch = map_epoch;
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn points(lo_block: u64, hi_block: u64) -> PointRange {
        PointRange { lo: lo_block << 16, hi: (hi_block as u128) << 16 }
    }

    /// What a fan-out's part skips: a partition with no block the map gives
    /// this shard, such as a move's copy still incoming. A partition with any
    /// owned block is read.
    #[test]
    fn a_partition_outside_the_owned_ranges_is_another_shards() {
        let o = Ownership { owned: vec![(0, 100), (200, 300)], incoming: vec![(100, 150)], ..Default::default() };
        assert!(o.owns_none_of(points(100, 150)), "an incoming copy");
        assert!(o.owns_none_of(points(150, 200)), "between owned ranges");
        assert!(o.owns_none_of(points(300, 400)), "past the last");
        assert!(!o.owns_none_of(points(0, 100)));
        assert!(!o.owns_none_of(points(250, 260)));
        // Straddling an edge: some of its rows are this shard's.
        assert!(!o.owns_none_of(points(90, 120)));
        assert!(!o.owns_none_of(points(199, 201)));
        // The top block's range ends at 2^64.
        let top = PointRange { lo: 300 << 16, hi: 1u128 << 64 };
        assert!(o.owns_none_of(top));
        let all = Ownership { owned: vec![(0, 1 << 48)], ..Default::default() };
        assert!(!all.owns_none_of(top));
        assert!(!o.owns_none_of(PointRange { lo: 5, hi: 5 }), "an empty range is no partition");
    }

    /// Every line a shard's state file holds is read back.
    #[test]
    fn the_state_file_carries_a_split() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read_state(dir.path()).unwrap(), Ownership::default());
        std::fs::write(dir.path().join(STATE_FILE), "incoming 0x1 0x2\nfenced 0x10 0x20\nreference\nsplit 0x10 0x20 7 a-1\n").unwrap();
        let o = read_state(dir.path()).unwrap();
        assert_eq!((o.incoming, o.fenced, o.reference_fenced), (vec![(1, 2)], vec![(0x10, 0x20)], true));
        assert_eq!(o.split, Some(Split { lo: 0x10, hi: 0x20, to: 7, id: "a-1".into() }));
        std::fs::write(dir.path().join(STATE_FILE), "split 0x10 0x20\n").unwrap();
        assert!(read_state(dir.path()).is_err());
        assert!(is_split_id("65a-1f") && !is_split_id("a b") && !is_split_id(""));
    }
}

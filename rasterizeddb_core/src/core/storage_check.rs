//! The storage check (`--storage-check off|warn|refuse`): at start, what the
//! data directories are mounted on, and whether that can keep a synced write.
//!
//! The engine's durability is an fsync's: a commit returns once the log's
//! `fdatasync` has. That promise is only as good as the layers under it, and
//! those differ more than one expects: the persistence a file system gives
//! varies with its type and its mount options (Pillai et al., "All File
//! Systems Are Not Created Equal", OSDI '14), and a file system mounted with
//! its write barriers off lets the device reorder or drop what an fsync
//! reported durable. None of it is visible from inside a write; all of it is
//! visible in `/proc/self/mountinfo`. So the start reads it once and says.
//!
//! Two kinds of finding:
//! - **unsafe**: an acknowledged commit can be lost while the server did
//!   everything right (a memory file system; barriers off). `refuse` stops the
//!   start on one; the mission-critical profile sets `refuse`.
//! - **caution**: a weaker setting worth knowing about (a network file
//!   system, ext4 `data=writeback` or `errors=continue`, btrfs without data
//!   checksums). Logged, never refused.
//!
//! Linux only: elsewhere, and where `/proc` cannot be read, the check finds
//! nothing and says so at `info`. It runs once, at start: no cost after.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Off,
    Warn,
    Refuse,
}

impl Mode {
    pub fn parse(spec: &str) -> Result<Mode, String> {
        match spec.trim().to_ascii_lowercase().as_str() {
            "off" | "0" | "false" | "no" => Ok(Mode::Off),
            "warn" | "on" | "1" | "true" | "yes" => Ok(Mode::Warn),
            "refuse" | "strict" => Ok(Mode::Refuse),
            other => Err(format!("{other:?} is not off, warn or refuse")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    /// An acknowledged commit can be lost.
    Unsafe,
    /// A weaker setting, worth an operator's look.
    Caution,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Finding {
    pub severity: Severity,
    /// The directory checked, as given.
    pub path: String,
    /// Where it is mounted and as what, e.g. `/var/lib (ext4)`.
    pub mount: String,
    pub what: String,
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self.severity {
            Severity::Unsafe => "unsafe",
            Severity::Caution => "caution",
        };
        write!(f, "{kind}: {} is on {}: {}", self.path, self.mount, self.what)
    }
}

/// Unsafe findings at the last check, for `/metrics`.
static UNSAFE: AtomicU8 = AtomicU8::new(0);
/// Caution findings at the last check, for `/metrics`.
static CAUTION: AtomicU8 = AtomicU8::new(0);
static FINDINGS: OnceLock<Vec<Finding>> = OnceLock::new();

/// `(unsafe, caution)` findings of the start's check.
pub fn counts() -> (u8, u8) {
    (UNSAFE.load(Ordering::Relaxed), CAUTION.load(Ordering::Relaxed))
}

/// What the start's check found, empty if it did not run.
pub fn findings() -> &'static [Finding] {
    FINDINGS.get().map(Vec::as_slice).unwrap_or(&[])
}

/// One mount, as `/proc/self/mountinfo` describes it.
#[derive(Debug, Clone)]
struct Mount {
    point: PathBuf,
    fstype: String,
    /// The per-mount options and the super block's, together.
    options: Vec<String>,
}

/// `\040` and friends: mountinfo escapes space, tab, newline and backslash.
fn unescape(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1..i + 4].iter().all(|b| (b'0'..=b'7').contains(b))
        {
            let v = (bytes[i + 1] - b'0') as u32 * 64 + (bytes[i + 2] - b'0') as u32 * 8 + (bytes[i + 3] - b'0') as u32;
            if v <= 0xFF {
                out.push(v as u8);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_mountinfo(text: &str) -> Vec<Mount> {
    let mut mounts = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        // id parent maj:min root point options [optional…] - fstype source super
        let Some(dash) = fields.iter().position(|f| *f == "-") else {
            continue;
        };
        if dash < 6 || fields.len() < dash + 3 {
            continue;
        }
        let mut options: Vec<String> = fields[5].split(',').map(str::to_string).collect();
        if let Some(sup) = fields.get(dash + 3) {
            options.extend(sup.split(',').map(str::to_string));
        }
        mounts.push(Mount {
            point: PathBuf::from(unescape(fields[4])),
            fstype: fields[dash + 1].to_string(),
            options,
        });
    }
    mounts
}

/// The mount a path lives on: the last listed of the longest matching mount
/// points (a later mount over the same point hides the earlier).
fn mount_of<'a>(mounts: &'a [Mount], path: &Path) -> Option<&'a Mount> {
    let mut best: Option<&Mount> = None;
    for m in mounts {
        if path.starts_with(&m.point)
            && best.is_none_or(|b| m.point.as_os_str().len() >= b.point.as_os_str().len())
        {
            best = Some(m);
        }
    }
    best
}

fn judge(path: &str, m: &Mount) -> Vec<Finding> {
    let mount = format!("{} ({})", m.point.display(), m.fstype);
    let finding = |severity, what: &str| Finding { severity, path: path.to_string(), mount: mount.clone(), what: what.to_string() };
    let has = |opt: &str| m.options.iter().any(|o| o == opt);
    let mut out = Vec::new();
    let fstype = m.fstype.as_str();

    if matches!(fstype, "tmpfs" | "ramfs" | "devtmpfs") {
        out.push(finding(
            Severity::Unsafe,
            "a memory file system: every committed row is lost when the machine stops (use --in-memory if that is meant)",
        ));
    }
    if has("nobarrier") || has("barrier=0") {
        out.push(finding(
            Severity::Unsafe,
            "write barriers are off (nobarrier): the device may reorder or drop writes an fsync reported durable, so a power loss can lose acknowledged commits or tear the log",
        ));
    }
    if matches!(fstype, "nfs" | "nfs4" | "cifs" | "smb3" | "smbfs" | "9p" | "ceph" | "glusterfs" | "virtiofs")
        || fstype.starts_with("fuse")
    {
        out.push(finding(
            Severity::Caution,
            "a network or user-space file system: whether fsync reaches stable storage, and whether the directory lock holds, is the server's or the daemon's promise, not this machine's",
        ));
    }
    if fstype == "ext4" || fstype == "ext3" {
        if has("data=writeback") {
            out.push(finding(
                Severity::Caution,
                "ext4 data=writeback: after a crash a data file may hold stale blocks past what was synced; the log's checks catch it in the log, row checksums (--data-checksums) in the tables",
            ));
        }
        if has("errors=continue") {
            out.push(finding(
                Severity::Caution,
                "errors=continue: a metadata error found by the file system leaves it writable instead of remounting it read-only, so damage spreads before anyone is told",
            ));
        }
    }
    if fstype == "btrfs" && (has("nodatasum") || has("nodatacow")) {
        out.push(finding(
            Severity::Caution,
            "btrfs without data checksums (nodatasum/nodatacow): damage on disk is no longer found by the file system; consider --data-checksums",
        ));
    }
    out
}

/// A path's real place, or its nearest existing ancestor's: on a first start
/// the data directory is not made yet, and it will live on its parent's mount.
fn resolve(path: &str) -> Option<PathBuf> {
    let mut p = Path::new(path);
    loop {
        if let Ok(real) = std::fs::canonicalize(p) {
            return Some(real);
        }
        p = p.parent().filter(|q| !q.as_os_str().is_empty())?;
    }
}

/// What the check finds for `paths`, against a mountinfo text. A relative
/// path with no existing ancestor is skipped.
pub fn findings_for(mountinfo: &str, paths: &[String]) -> Vec<Finding> {
    let mounts = parse_mountinfo(mountinfo);
    let mut out = Vec::new();
    let mut seen_mounts: Vec<PathBuf> = Vec::new();
    for path in paths {
        let Some(real) = resolve(path) else {
            continue;
        };
        let Some(m) = mount_of(&mounts, &real) else {
            continue;
        };
        // One report per mount, however many locations share it.
        if seen_mounts.contains(&m.point) {
            continue;
        }
        seen_mounts.push(m.point.clone());
        out.extend(judge(path, m));
    }
    out
}

/// Checks `paths` at start, logs what it finds, and refuses under
/// [`Mode::Refuse`] when anything is unsafe.
pub fn run(mode: Mode, paths: &[String]) -> Result<(), String> {
    if mode == Mode::Off {
        return Ok(());
    }
    let Ok(text) = std::fs::read_to_string("/proc/self/mountinfo") else {
        log::info!("storage check: /proc/self/mountinfo is not readable here; nothing checked");
        return Ok(());
    };
    let found = findings_for(&text, paths);
    let unsafe_count = found.iter().filter(|f| f.severity == Severity::Unsafe).count();
    UNSAFE.store(unsafe_count.min(255) as u8, Ordering::Relaxed);
    CAUTION.store((found.len() - unsafe_count).min(255) as u8, Ordering::Relaxed);
    for f in &found {
        log::warn!("storage check: {f}");
        eprintln!("storage check: {f}");
    }
    let _ = FINDINGS.set(found.clone());
    if mode == Mode::Refuse && unsafe_count > 0 {
        return Err(format!(
            "--storage-check refuse: {unsafe_count} unsafe storage finding(s) above; fix the mount, or start with --storage-check warn to accept the risk"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(lines: &[&str]) -> String {
        lines.join("\n")
    }

    #[test]
    fn parses_mountinfo_with_optional_fields_and_escapes() {
        let text = info(&[
            "22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw,errors=remount-ro",
            "40 22 0:35 / /mnt/my\\040disk rw,nosuid shared:20 master:3 - xfs /dev/sdb1 rw,nobarrier",
        ]);
        let m = parse_mountinfo(&text);
        assert_eq!(m.len(), 2);
        assert_eq!(m[1].point, PathBuf::from("/mnt/my disk"));
        assert_eq!(m[1].fstype, "xfs");
        assert!(m[1].options.iter().any(|o| o == "nobarrier"));
        assert!(m[0].options.iter().any(|o| o == "errors=remount-ro"));
    }

    #[test]
    fn longest_and_latest_mount_point_wins() {
        let text = info(&[
            "1 0 8:1 / / rw - ext4 /dev/sda1 rw",
            "2 1 0:40 / /var rw - tmpfs tmpfs rw",
            "3 1 8:2 / /var/lib rw - ext4 /dev/sda2 rw",
            "4 1 8:3 / /var/lib rw - xfs /dev/sda3 rw",
        ]);
        let m = parse_mountinfo(&text);
        assert_eq!(mount_of(&m, Path::new("/var/lib/rdb")).unwrap().fstype, "xfs");
        assert_eq!(mount_of(&m, Path::new("/var/log")).unwrap().fstype, "tmpfs");
        assert_eq!(mount_of(&m, Path::new("/home")).unwrap().fstype, "ext4");
        // `/variable` is not under `/var`.
        assert_eq!(mount_of(&m, Path::new("/variable")).unwrap().fstype, "ext4");
    }

    fn judged(line: &str) -> Vec<Finding> {
        let m = parse_mountinfo(line);
        judge("/data", &m[0])
    }

    #[test]
    fn judges_each_setting() {
        let healthy = judged("1 0 8:1 / /data rw,relatime - ext4 /dev/sda1 rw,errors=remount-ro");
        assert!(healthy.is_empty(), "{healthy:?}");
        let tmp = judged("1 0 0:1 / /data rw - tmpfs tmpfs rw,size=1g");
        assert_eq!(tmp.len(), 1);
        assert_eq!(tmp[0].severity, Severity::Unsafe);
        for opts in ["rw,nobarrier", "rw,barrier=0"] {
            let f = judged(&format!("1 0 8:1 / /data rw - ext4 /dev/sda1 {opts}"));
            assert!(f.iter().any(|f| f.severity == Severity::Unsafe), "{opts}: {f:?}");
        }
        // `barrier=1` is the healthy spelling, not a match for `barrier=0`.
        assert!(judged("1 0 8:1 / /data rw - ext4 /dev/sda1 rw,barrier=1").is_empty());
        let wb = judged("1 0 8:1 / /data rw - ext4 /dev/sda1 rw,data=writeback,errors=continue");
        assert_eq!(wb.len(), 2);
        assert!(wb.iter().all(|f| f.severity == Severity::Caution));
        let nfs = judged("1 0 0:50 / /data rw - nfs4 srv:/x rw,vers=4.2");
        assert_eq!(nfs[0].severity, Severity::Caution);
        let fuse = judged("1 0 0:51 / /data rw - fuse.sshfs h:/x rw");
        assert_eq!(fuse[0].severity, Severity::Caution);
        let btrfs = judged("1 0 0:52 / /data rw - btrfs /dev/sdc rw,nodatasum");
        assert_eq!(btrfs[0].severity, Severity::Caution);
        assert!(judged("1 0 0:52 / /data rw - btrfs /dev/sdc rw,ssd").is_empty());
    }

    #[test]
    fn one_report_per_mount_and_a_missing_dir_judged_by_its_parent() {
        let dir = std::env::temp_dir();
        let real = std::fs::canonicalize(&dir).unwrap();
        let text = format!("1 0 0:1 / {} rw - tmpfs tmpfs rw", real.display());
        let not_made = dir.join("rdb-storage-check-not-made").join("data");
        let paths = vec![dir.display().to_string(), dir.display().to_string()];
        let f = findings_for(&text, &paths);
        assert_eq!(f.len(), 1, "{f:?}");
        let f = findings_for(&text, &[not_made.display().to_string()]);
        assert_eq!(f.len(), 1, "a data directory not made yet is on its parent's mount: {f:?}");
        assert_eq!(f[0].severity, Severity::Unsafe);
    }

    #[test]
    fn mode_parses() {
        assert_eq!(Mode::parse("off").unwrap(), Mode::Off);
        assert_eq!(Mode::parse("WARN").unwrap(), Mode::Warn);
        assert_eq!(Mode::parse("refuse").unwrap(), Mode::Refuse);
        assert!(Mode::parse("maybe").is_err());
    }
}

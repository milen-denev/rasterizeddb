//! The host the service runs on: what it locks, what it checks, and what it
//! refuses to run on.
//!
//! At start the service:
//!
//! - turns off core dumps and ptrace attachment (`PR_SET_DUMPABLE`, a zero
//!   `RLIMIT_CORE`);
//! - locks all its memory (`mlockall`, current and future pages): no page of
//!   the process, heap or stack, is ever written to swap. `memory_lock
//!   required` (the default) refuses to start when the kernel will not;
//! - reads the host's posture (below), logs it, writes it into the start's
//!   audit row and answers it to `admin status`, and refuses to start on
//!   what the configuration requires and the host lacks.
//!
//! The posture: whether key pages come from `memfd_secret` (out of the
//! kernel's direct map), whether all memory is locked, each active swap
//! area and whether it is encrypted (dm-crypt below it, or zram), the
//! kernel's lockdown mode, `init_on_free`, `kernel.yama.ptrace_scope`,
//! `kernel.kptr_restrict`, and whether this is a confidential VM (AMD
//! SEV-SNP or Intel TDX), whose memory the hypervisor cannot read.
//!
//! Swap is a refusal only when memory is not locked: locked pages are never
//! swapped, so an unencrypted swap area cannot receive them.

use crate::config::{Config, MemoryLock};

#[derive(Debug, Clone, serde::Serialize)]
pub struct Swap {
    pub area: String,
    /// `dm-crypt` (a CRYPT- device below it), `zram` (memory), or `none`.
    pub protection: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Posture {
    pub secretmem: bool,
    pub memory_locked: bool,
    pub swap: Vec<Swap>,
    pub lockdown: String,
    pub init_on_free: bool,
    pub ptrace_scope: Option<u32>,
    pub kptr_restrict: Option<u32>,
    /// `sev-snp`, `sev-es`, `sev`, `tdx`, or `none`.
    pub confidential_vm: String,
}

impl Posture {
    pub fn summary(&self) -> String {
        let swap = if self.swap.is_empty() {
            "none".to_string()
        } else {
            self.swap.iter().map(|s| format!("{}({})", s.area, s.protection)).collect::<Vec<_>>().join(",")
        };
        format!(
            "secretmem={} memory_locked={} swap={swap} lockdown={} init_on_free={} ptrace_scope={} kptr_restrict={} confidential_vm={}",
            self.secretmem,
            self.memory_locked,
            self.lockdown,
            self.init_on_free,
            self.ptrace_scope.map_or("?".into(), |v| v.to_string()),
            self.kptr_restrict.map_or("?".into(), |v| v.to_string()),
            self.confidential_vm
        )
    }

    pub fn unencrypted_swap(&self) -> Vec<&str> {
        self.swap.iter().filter(|s| s.protection == "none").map(|s| s.area.as_str()).collect()
    }
}

/// `mlockall(MCL_CURRENT | MCL_FUTURE | MCL_ONFAULT)`: every page the
/// process has and will have, locked as it is first touched.
pub fn lock_all_memory() -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let r = unsafe { libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE | libc::MCL_ONFAULT) };
        if r == 0 {
            return Ok(());
        }
        Err(format!(
            "mlockall: {} (raise LimitMEMLOCK / RLIMIT_MEMLOCK, or set memory_lock preferred)",
            std::io::Error::last_os_error()
        ))
    }
    #[cfg(not(target_os = "linux"))]
    Err("locking all memory is supported on Linux only".to_string())
}

/// Overwrites the stack below the caller with zeros: what a cipher's key
/// schedule, a parse or a copy left in frames that have returned. Called
/// after every operation that held key material.
#[inline(never)]
pub fn scrub_stack() {
    let mut area = [0u8; 32 * 1024];
    for b in area.iter_mut() {
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::hint::black_box(&area);
}

fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

fn number(path: &str) -> Option<u32> {
    read(path)?.trim().parse().ok()
}

/// Whether the block device `dev` (major:minor) is, or sits on, a dm-crypt
/// mapping.
#[cfg(target_os = "linux")]
fn on_dm_crypt(dev: &str, depth: u32) -> bool {
    if depth > 8 {
        return false;
    }
    let base = format!("/sys/dev/block/{dev}");
    if read(&format!("{base}/dm/uuid")).is_some_and(|u| u.starts_with("CRYPT-")) {
        return true;
    }
    // A partition's parent, then each device below a mapping.
    let mut below = Vec::new();
    if let Ok(link) = std::fs::canonicalize(&base) {
        if std::path::Path::new(&format!("{}/partition", link.display())).exists() {
            if let Some(parent) = link.parent() {
                if let Some(d) = read(&format!("{}/dev", parent.display())) {
                    below.push(d.trim().to_string());
                }
            }
        }
        if let Ok(entries) = std::fs::read_dir(link.join("slaves")) {
            for e in entries.flatten() {
                if let Some(d) = read(&format!("{}/dev", e.path().display())) {
                    below.push(d.trim().to_string());
                }
            }
        }
    }
    below.iter().any(|d| on_dm_crypt(d, depth + 1))
}

#[cfg(target_os = "linux")]
fn swap_protection(area: &str, kind: &str) -> String {
    use std::os::unix::fs::MetadataExt;
    if area.starts_with("/dev/zram") {
        return "zram".to_string();
    }
    let Ok(meta) = std::fs::metadata(area) else { return "none".to_string() };
    let dev = if kind == "partition" { meta.rdev() } else { meta.dev() };
    let (major, minor) = (libc::major(dev), libc::minor(dev));
    if on_dm_crypt(&format!("{major}:{minor}"), 0) { "dm-crypt".to_string() } else { "none".to_string() }
}

/// What the host offers, read now.
pub fn posture(memory_locked: bool) -> Posture {
    let secretmem = rasterizeddb_enterprise::crypto::secure::SecretBuf::from_slice(&[0]).is_ok_and(|b| b.is_secretmem());
    let mut swap = Vec::new();
    #[cfg(target_os = "linux")]
    if let Some(text) = read("/proc/swaps") {
        for line in text.lines().skip(1) {
            let mut f = line.split_whitespace();
            if let (Some(area), Some(kind)) = (f.next(), f.next()) {
                swap.push(Swap { area: area.to_string(), protection: swap_protection(area, kind) });
            }
        }
    }
    let lockdown = read("/sys/kernel/security/lockdown")
        .and_then(|t| t.split_whitespace().find(|w| w.starts_with('[')).map(|w| w.trim_matches(['[', ']']).to_string()))
        .unwrap_or_else(|| "unknown".to_string());
    let cmdline = read("/proc/cmdline").unwrap_or_default();
    let init_on_free = cmdline.split_whitespace().any(|w| w == "init_on_free=1");
    let flags = read("/proc/cpuinfo")
        .and_then(|t| t.lines().find(|l| l.starts_with("flags")).map(|l| l.to_string()))
        .unwrap_or_default();
    let has = |f: &str| flags.split_whitespace().any(|w| w == f);
    let confidential_vm = if has("tdx_guest") || std::path::Path::new("/dev/tdx_guest").exists() {
        "tdx"
    } else if std::path::Path::new("/dev/sev-guest").exists() || (has("hypervisor") && has("sev_snp")) {
        "sev-snp"
    } else if has("hypervisor") && has("sev_es") {
        "sev-es"
    } else if has("hypervisor") && has("sev") {
        "sev"
    } else {
        "none"
    }
    .to_string();
    Posture {
        secretmem,
        memory_locked,
        swap,
        lockdown,
        init_on_free,
        ptrace_scope: number("/proc/sys/kernel/yama/ptrace_scope"),
        kptr_restrict: number("/proc/sys/kernel/kptr_restrict"),
        confidential_vm,
    }
}

/// Locks memory as configured, reads the posture, and refuses what the
/// configuration does not accept.
pub fn harden(config: &Config) -> Result<Posture, String> {
    rasterizeddb_enterprise::crypto::secure::harden_process();
    let locked = match config.memory_lock {
        MemoryLock::Off => false,
        MemoryLock::Preferred => match lock_all_memory() {
            Ok(()) => true,
            Err(e) => {
                log::warn!("memory is not locked: {e}");
                false
            }
        },
        MemoryLock::Required => {
            lock_all_memory()?;
            true
        }
    };
    let p = posture(locked);
    check(config, &p)?;
    Ok(p)
}

/// The refusals, on a posture already read.
pub fn check(config: &Config, p: &Posture) -> Result<(), String> {
    if config.memory_lock != MemoryLock::Off && !p.memory_locked {
        let bare = p.unencrypted_swap();
        if !bare.is_empty() {
            return Err(format!(
                "memory is not locked and swap is not encrypted ({}): key pages could reach the disk. Lock memory \
                 (LimitMEMLOCK), encrypt the swap, or turn it off",
                bare.join(", ")
            ));
        }
    }
    if config.require_secretmem && !p.secretmem {
        return Err("require_secretmem: the kernel offers no memfd_secret (boot with secretmem.enable=1, Linux 5.14+)".to_string());
    }
    if config.require_kernel_lockdown && p.lockdown != "confidentiality" {
        return Err(format!("require_kernel_lockdown: the kernel's lockdown is {} (boot with lockdown=confidentiality)", p.lockdown));
    }
    if config.require_confidential_vm && p.confidential_vm == "none" {
        return Err("require_confidential_vm: this is not an AMD SEV-SNP or Intel TDX guest".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_posture_reads_and_names_itself() {
        let p = posture(false);
        let s = p.summary();
        assert!(s.contains("secretmem=") && s.contains("confidential_vm="), "{s}");
        scrub_stack();
    }

    #[test]
    fn unlocked_memory_over_bare_swap_is_refused() {
        let config = crate::config::Config::parse(crate::config::tests::BASE).unwrap();
        let mut p = posture(false);
        p.swap = vec![Swap { area: "/swapfile".into(), protection: "none".into() }];
        assert!(check(&config, &p).unwrap_err().contains("swap"));
        p.memory_locked = true;
        assert!(check(&config, &p).is_ok());
        p.memory_locked = false;
        p.swap[0].protection = "dm-crypt".into();
        assert!(check(&config, &p).is_ok());
    }
}

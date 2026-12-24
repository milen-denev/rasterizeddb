//! The files beside a ledger's chain that a member of a Raft group gets with
//! a snapshot of another one's data (`core::shard::raft_snapshot`).
//!
//! The rows alone are not enough: a vault's secrets and an encrypted
//! column's values are sealed with keys that are in no table and in no log,
//! only here, each wrapped by the vault's key provider. They travel as they
//! are, wrapped, over the group's own mTLS link, and are written only where
//! this node keeps its own. The key that signs the anchors is not wrapped and
//! never leaves its node.
//!
//! What this node had itself is not thrown away: a key made while it led may
//! be nowhere else.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};

use rasterizeddb_core::core::ledger_hooks::{SidecarPart, is_key_file};

use super::store::{chain_dir, claim_dir};

const CHAIN: &str = "chain.log";
const AUDIT: &str = "vault-audit.log";
/// What belongs to one chain: another one's replaces them all.
const LOGS: [&str; 3] = [CHAIN, AUDIT, "acks.log"];
const REGISTRY: &str = "encrypted_columns";

fn at(p: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |e| format!("{}: {e}", p.display())
}

fn read_text(p: &Path) -> Result<Option<String>, String> {
    match std::fs::read_to_string(p) {
        Ok(t) => Ok(Some(t)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(at(p)(e)),
    }
}

/// The files of `dir`; none where there is no directory.
fn names(dir: &Path) -> Result<Vec<String>, String> {
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(at(dir)(e)),
    };
    let mut out: Vec<String> =
        rd.flatten().filter(|e| e.path().is_file()).filter_map(|e| e.file_name().into_string().ok()).collect();
    out.sort();
    Ok(out)
}

/// The audit log and the acknowledged rollbacks of `store`, as long as they
/// are now: both are only appended to.
pub fn logs(store: &str) -> Result<Vec<(String, SidecarPart)>, String> {
    let dir = chain_dir(store);
    let mut out = Vec::new();
    for name in &LOGS[1..] {
        let path = dir.join(name);
        match std::fs::metadata(&path) {
            Ok(m) => out.push((name.to_string(), SidecarPart::Start(path, m.len()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(at(&path)(e)),
        }
    }
    Ok(out)
}

/// The wrapped keys of `store`: its vaults' keyrings and the registry of its
/// encrypted columns.
pub fn keys(store: &str) -> Result<Vec<(String, SidecarPart)>, String> {
    let dir = chain_dir(store);
    let mut out = Vec::new();
    for name in names(&dir)?.into_iter().filter(|n| is_key_file(n)) {
        let path = dir.join(&name);
        out.push((name, SidecarPart::Bytes(std::fs::read(&path).map_err(at(&path))?)));
    }
    Ok(out)
}

/// Puts what another member sent (`shipped`, directories) in place for
/// `store`, whose data is a copy of that member's now, and what this node had
/// itself (`own`, directories, the newest last) back beside it. Under
/// `RDB_LEDGER_DIR` its own are where they always were. Cut short, it is run
/// again.
///
/// A key of a secret that was purged meanwhile may be among them. Which those
/// are only the rows say: `vault::settle` destroys them once they are read.
pub fn adopt(store: &str, shipped: &[PathBuf], own: &[PathBuf]) -> Result<(), String> {
    let target = claim_dir(store)?;
    std::fs::create_dir_all(&target).map_err(at(&target))?;
    let elsewhere = !shipped.contains(&target);
    let come = |name: &str| shipped.iter().map(|d| d.join(name)).find(|p| p.is_file());
    let before = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());

    // The chain, with what belongs to it. This node's own chain is of the
    // same rows with stamps of its own: it does not go on after a copy.
    if elsewhere && let Some(chain) = come(CHAIN) {
        // Once the other one is in place nothing here is this node's own.
        let done = same(&chain, &target.join(CHAIN))?;
        // The chain last: until it is there, the rest is done again.
        for name in LOGS.iter().rev() {
            let to = target.join(name);
            let from = come(name);
            if done || !to.is_file() || from.as_ref().is_some_and(|f| same(f, &to).unwrap_or(false)) {
                // Nothing of its own to keep.
            } else {
                aside(&to, &target, before)?;
            }
            if let Some(from) = from {
                put(&target, name, &mut std::fs::File::open(&from).map_err(at(&from))?)?;
            }
        }
    }
    for dir in own {
        for name in names(dir)? {
            let (from, to) = (dir.join(&name), target.join(&name));
            if LOGS.contains(&name.as_str()) {
                aside(&from, &target, before)?;
            } else if !is_key_file(&name) && !name.ends_with(".tmp") && !to.exists() {
                // Its signing key, and what was kept aside before.
                std::fs::rename(&from, &to).map_err(at(&from))?;
            }
        }
    }

    let mut all: BTreeSet<String> = BTreeSet::new();
    for dir in shipped.iter().chain(own).chain([&target]) {
        all.extend(names(dir)?.into_iter().filter(|n| is_key_file(n)));
    }
    for name in all {
        let theirs = come(&name).map(|p| read_text(&p)).transpose()?.flatten();
        let mut mine: Vec<PathBuf> = own.iter().map(|d| d.join(&name)).collect();
        if elsewhere {
            mine.push(target.join(&name));
        }
        let mut now = theirs;
        // The newest first: what an older one has besides comes after.
        for path in mine.iter().rev() {
            let Some(own) = read_text(path)? else { continue };
            now = Some(match now {
                None => own,
                Some(theirs) => {
                    let (whole, left) =
                        if name == REGISTRY { merged_registry(&theirs, &own) } else { merged_ring(&theirs, &own) };
                    if left {
                        let kept = format!("{name}.before-{before}");
                        put(&target, &kept, &mut own.as_bytes())?;
                        log::warn!(
                            "ledger {store}: {name} had keys that do not go together with those of the member this data \
                             was copied from; it is kept as {}",
                            target.join(&kept).display()
                        );
                    }
                    whole
                }
            });
        }
        if let Some(now) = now
            && read_text(&target.join(&name))?.as_deref() != Some(now.as_str())
        {
            put(&target, &name, &mut now.as_bytes())?;
        }
    }
    sync_dir(&target)?;
    if elsewhere {
        for dir in shipped.iter().filter(|d| d.is_dir()) {
            std::fs::remove_dir_all(dir).map_err(at(dir))?;
        }
    }
    Ok(())
}

/// `from` into `dir` as `<name>.before-<time>`.
fn aside(from: &Path, dir: &Path, time: u64) -> Result<(), String> {
    let name = from.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let free = (0..).map(|n| dir.join(if n == 0 { format!("{name}.before-{time}") } else { format!("{name}.before-{time}-{n}") }));
    let to = free.into_iter().find(|p| !p.exists()).expect("a free name");
    std::fs::rename(from, &to).map_err(at(from))?;
    log::warn!("this node's own {name} is kept as {}: its database is a copy of another member's now", to.display());
    Ok(())
}

/// Writes `dir/name` whole: beside it, synced, renamed over it.
fn put(dir: &Path, name: &str, from: &mut dyn Read) -> Result<(), String> {
    let (tmp, to) = (dir.join(format!("{name}.tmp")), dir.join(name));
    let mut f = std::fs::File::create(&tmp).map_err(at(&tmp))?;
    std::io::copy(from, &mut f).and_then(|_| f.flush()).and_then(|()| f.sync_all()).map_err(at(&tmp))?;
    drop(f);
    std::fs::rename(&tmp, &to).map_err(at(&to))?;
    sync_dir(dir)
}

fn sync_dir(dir: &Path) -> Result<(), String> {
    #[cfg(unix)]
    std::fs::File::open(dir).and_then(|d| d.sync_all()).map_err(at(dir))?;
    let _ = dir;
    Ok(())
}

/// Whether two files hold the same bytes.
fn same(a: &Path, b: &Path) -> Result<bool, String> {
    let open = |p: &Path| -> Result<Option<std::fs::File>, String> {
        match std::fs::File::open(p) {
            Ok(f) => Ok(Some(f)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(at(p)(e)),
        }
    };
    let (Some(fa), Some(fb)) = (open(a)?, open(b)?) else { return Ok(false) };
    if fa.metadata().map_err(at(a))?.len() != fb.metadata().map_err(at(b))?.len() {
        return Ok(false);
    }
    let (mut fa, mut fb) = (std::io::BufReader::new(fa), std::io::BufReader::new(fb));
    loop {
        let (x, y) = (fa.fill_buf().map_err(at(a))?, fb.fill_buf().map_err(at(b))?);
        let n = x.len().min(y.len());
        if n == 0 {
            return Ok(x.is_empty() && y.is_empty());
        }
        if x[..n] != y[..n] {
            return Ok(false);
        }
        fa.consume(n);
        fb.consume(n);
    }
}

fn unhex(s: &str) -> Option<String> {
    let b: Option<Vec<u8>> = (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect();
    String::from_utf8(b?).ok()
}

/// A keyring's provider line and its keys, by name and version as written.
fn ring(text: &str) -> (Option<&str>, BTreeMap<(&str, &str), &str>) {
    let mut keys = BTreeMap::new();
    let mut provider = None;
    for line in text.lines() {
        if let Some(uri) = line.strip_prefix("provider ") {
            provider = Some(uri.trim());
            continue;
        }
        let mut f = line.split_whitespace();
        if let (Some(name), Some(version), Some(wrapped)) = (f.next(), f.next(), f.next()) {
            keys.insert((name, version), wrapped);
        }
    }
    (provider, keys)
}

/// The keyring `theirs` with the keys only `own` has, and whether `own` has
/// any that cannot go into it: one another provider wrapped, or another key
/// under the same name and version.
fn merged_ring(theirs: &str, own: &str) -> (String, bool) {
    let ((by, there), (own_by, here)) = (ring(theirs), ring(own));
    let mut whole = theirs.to_string();
    if !whole.is_empty() && !whole.ends_with('\n') {
        whole.push('\n');
    }
    let mut left = false;
    for ((name, version), wrapped) in here {
        match there.get(&(name, version)) {
            Some(w) => left |= *w != wrapped,
            None if by == own_by && unhex(name).is_some() => {
                whole.push_str(&format!("{name} {version} {wrapped}\n"));
            }
            None => left = true,
        }
    }
    (whole, left)
}

/// The registry of encrypted columns `theirs` with the columns of tables only
/// `own` names, and whether `own` has any that cannot go into it.
fn merged_registry(theirs: &str, own: &str) -> (String, bool) {
    fn column(line: &str) -> Option<(&str, String)> {
        let mut f = line.split(' ');
        Some((f.next()?, unhex(f.next()?)?.to_ascii_lowercase()))
    }
    let there: Vec<_> = theirs.lines().filter_map(column).collect();
    let mut whole = theirs.to_string();
    if !whole.is_empty() && !whole.ends_with('\n') {
        whole.push('\n');
    }
    let mut left = false;
    for line in own.lines().filter(|l| !l.trim().is_empty()) {
        match column(line) {
            Some((id, _)) if there.iter().any(|(i, _)| *i == id) => {}
            Some((_, table)) if !there.iter().any(|(_, t)| *t == table) => {
                whole.push_str(line);
                whole.push('\n');
            }
            _ => left = true,
        }
    }
    (whole, left)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RING: &str = "vault-00000000000000000000000000000001.keys";

    fn hex(s: &str) -> String {
        s.bytes().map(|b| format!("{b:02x}")).collect()
    }

    fn line(name: &str, version: u32, wrapped: &str) -> String {
        format!("{} {version} {wrapped}\n", hex(name))
    }

    fn dir_with(at: &Path, files: &[(&str, &str)]) -> PathBuf {
        std::fs::create_dir_all(at).unwrap();
        for (name, text) in files {
            std::fs::write(at.join(name), text).unwrap();
        }
        at.to_path_buf()
    }

    fn read(p: PathBuf) -> String {
        std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
    }

    /// What a leader hands out: the wrapped keys and the logs, never the key
    /// that signs its anchors, which is in clear.
    #[test]
    fn a_member_is_given_wrapped_keys_and_no_other() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().to_str().unwrap();
        assert!(logs(store).unwrap().is_empty() && keys(store).unwrap().is_empty());
        let ring_before = format!("{RING}.before-9");
        dir_with(
            &chain_dir(store),
            &[(RING, "r"), (REGISTRY, "c"), ("signing.key", "clear"), (CHAIN, "x"), (AUDIT, "audit"), (&ring_before, "o")],
        );
        let given: Vec<String> = keys(store).unwrap().into_iter().chain(logs(store).unwrap()).map(|(n, _)| n).collect();
        assert_eq!(given, [REGISTRY, RING, AUDIT]);
    }

    /// Both ways a node keeps its ledger files: in the data directory, where
    /// an install moved its own away, and in `RDB_LEDGER_DIR`, where the
    /// shipped ones have to go. Run again, it changes nothing.
    #[test]
    fn a_copied_database_has_the_leaders_chain_and_every_key() {
        const CHILD: &str = "RDB_TEST_MEMBER_ADOPTS";
        if std::env::var_os(CHILD).is_none() {
            for ledger in [false, true] {
                let mut c = std::process::Command::new(std::env::current_exe().unwrap());
                let dir = tempfile::tempdir().unwrap();
                c.args(["--exact", "ledger::member::tests::a_copied_database_has_the_leaders_chain_and_every_key", "--nocapture"]);
                c.env(CHILD, dir.path()).env_remove("RDB_LEDGER_DIR");
                if ledger {
                    c.env("RDB_LEDGER_DIR", dir.path().join("ledger"));
                }
                let out = c.output().unwrap();
                assert!(out.status.success(), "RDB_LEDGER_DIR {ledger}: {}", String::from_utf8_lossy(&out.stderr));
            }
            return;
        }
        let root = PathBuf::from(std::env::var_os(CHILD).unwrap());
        let store = root.join("data/shop");
        let key = store.to_str().unwrap();
        let elsewhere = std::env::var_os("RDB_LEDGER_DIR").is_some();
        let target = chain_dir(key);
        let theirs = format!("{}{}", line("db", 1, "aa"), line("db", 2, "bb"));
        let mine = format!("{}{}{}", line("db", 1, "aa"), line("db", 2, "ff"), line("made-here", 1, "cc"));
        let col = |id: &str, table: &str| format!("{id} {} {} {} {} ee 0\n", hex(table), hex("c"), hex("v"), hex("k"));
        let shipped = [store.join("rdb_ledger"), root.join("keys-of-the-leader")];
        let keys_in = if elsewhere { &shipped[1] } else { &shipped[0] };
        dir_with(&shipped[0], &[(CHAIN, "their chain"), (AUDIT, "7 GET v 'db' by admin\n")]);
        dir_with(keys_in, &[(RING, &theirs), (REGISTRY, &col("01", "t"))]);
        let was = if elsewhere { target.clone() } else { root.join("was") };
        let registry = format!("{}{}", col("01", "T"), col("02", "only_here"));
        dir_with(&was, &[(CHAIN, "my chain"), (AUDIT, "5 GET v 'db'\n"), (RING, &mine), (REGISTRY, &registry), ("signing.key", "mine")]);
        let own: Vec<PathBuf> = if elsewhere { vec![] } else { vec![was] };

        adopt(key, &shipped, &own).unwrap();
        let check = || {
            assert_eq!(read(target.join(CHAIN)), "their chain");
            assert!(read(target.join(AUDIT)).starts_with("7 GET"));
            // Its own key too, but not another one under the same name.
            assert_eq!(read(target.join(RING)), format!("{theirs}{}", line("made-here", 1, "cc")));
            assert_eq!(read(target.join(REGISTRY)), format!("{}{}", col("01", "t"), col("02", "only_here")));
            assert_eq!(read(target.join("signing.key")), "mine");
            let kept = |of: &str| {
                let all = names(&target).unwrap();
                let one: Vec<_> = all.iter().filter(|n| n.starts_with(&format!("{of}.before-"))).collect();
                assert_eq!(one.len(), 1, "{of}: {all:?}");
                read(target.join(one[0]))
            };
            assert_eq!((kept(CHAIN), kept(AUDIT), kept(RING)), ("my chain".into(), "5 GET v 'db'\n".into(), mine.clone()));
            assert!(!elsewhere || shipped.iter().all(|d| !d.exists()), "nothing of it is left with the data");
        };
        check();
        adopt(key, &shipped, &[]).unwrap();
        check();
    }

    /// Two databases whose paths give one name under `RDB_LEDGER_DIR`: each
    /// has its own chain after both came with one snapshot.
    #[test]
    fn copied_databases_do_not_share_a_ledger_directory() {
        const CHILD: &str = "RDB_TEST_MEMBER_ADOPTS_TWO";
        let Some(root) = std::env::var_os(CHILD).map(PathBuf::from) else {
            let dir = tempfile::tempdir().unwrap();
            let mut c = std::process::Command::new(std::env::current_exe().unwrap());
            c.args(["--exact", "ledger::member::tests::copied_databases_do_not_share_a_ledger_directory", "--nocapture"]);
            let out = c.env(CHILD, dir.path()).env("RDB_LEDGER_DIR", dir.path().join("ledger")).output().unwrap();
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
            return;
        };
        let stores = ["a.b", "a_b"].map(|db| root.join("data").join(db));
        for store in &stores {
            let files = store.join("rdb_ledger");
            dir_with(&files, &[(CHAIN, store.to_str().unwrap()), (REGISTRY, store.to_str().unwrap())]);
            adopt(store.to_str().unwrap(), &[files], &[]).unwrap();
        }
        for store in &stores {
            let dir = chain_dir(store.to_str().unwrap());
            assert_eq!(names(&dir).unwrap(), [CHAIN, REGISTRY], "nothing of another one");
            assert_eq!(read(dir.join(CHAIN)), store.to_str().unwrap());
        }
    }

    /// Keys another provider wrapped, or others under the same name, do not
    /// go into the leader's keyring.
    #[test]
    fn keys_that_do_not_go_together_are_kept_apart() {
        let theirs = format!("provider pkcs11:a\n{}", line("db", 1, "aa"));
        let own = format!("provider pkcs11:b\n{}{}", line("db", 1, "aa"), line("x", 1, "bb"));
        assert_eq!(merged_ring(&theirs, &own), (theirs.clone(), true));
        let other = format!("provider pkcs11:a\n{}", line("db", 1, "ff"));
        assert_eq!(merged_ring(&theirs, &other), (theirs.clone(), true));
        assert_eq!(merged_ring(&theirs, &theirs), (theirs.clone(), false));
    }
}

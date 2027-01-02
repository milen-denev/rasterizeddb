//! What a server writes down so that its next start knows which front-end
//! temporary tables (`left_tables`) an earlier run of its own left, where the
//! tables it sees may be another server's that is alive.
//!
//! - `front_end_runs`: the run ids of this server ([`earlier`]). A table's
//!   name says which run made it.
//! - `front_end_tables`, on a front-end node: the tables its connections have
//!   on the cluster now ([`Tables`]). They are hidden from every catalogue
//!   there, so only their maker can name them, and only their owner's login
//!   can drop them.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// How many earlier runs are kept: enough for the tables of one that could
/// not be dropped for a long while.
const RUNS: usize = 1000;

/// Which file `file` is on its volume. A copy of it is another one: the
/// server a data directory was copied from may be alive, and its runs are not
/// the copy's.
fn which(file: &std::fs::File) -> std::io::Result<String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(format!("{:x}", file.metadata()?.ino()))
    }
    #[cfg(windows)]
    {
        crate::core::sync_path::volume_and_index_of(file).map(|(_, index)| format!("{index:x}"))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = file;
        Ok("0".into())
    }
}

/// The ids of the runs this server had before under `root`, as `node`; and
/// `run`, this one, is written down for the next. The first call of a process
/// for a `root` answers for every later one.
pub(super) fn earlier(root: &Path, run: &str, node: &str) -> Arc<HashSet<String>> {
    static KNOWN: Mutex<BTreeMap<PathBuf, Arc<HashSet<String>>>> = Mutex::new(BTreeMap::new());
    let mut known = KNOWN.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(runs) = known.get(root) {
        return runs.clone();
    }
    let runs = Arc::new(note_run(root, run, node).unwrap_or_else(|e| {
        log::warn!("the runs of the MySQL and SQL Server front ends could not be written down in {}: {e}", root.display());
        HashSet::new()
    }));
    known.insert(root.to_path_buf(), runs.clone());
    runs
}

/// Lines: which file it is, then `<run> <node>` for each run, oldest first.
fn note_run(root: &Path, run: &str, node: &str) -> std::io::Result<HashSet<String>> {
    let path = root.join("front_end_runs");
    let mut lines: Vec<String> = Vec::new();
    match std::fs::File::open(&path) {
        Ok(mut file) => {
            let mut text = String::new();
            std::io::Read::read_to_string(&mut file, &mut text)?;
            let mut all = text.lines();
            if all.next() == Some(which(&file)?.as_str()) {
                lines.extend(all.map(str::to_string));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let earlier = lines
        .iter()
        .filter_map(|l| l.split_once(' '))
        .filter(|(r, n)| *n == node && *r != run)
        .map(|(r, _)| r.to_string())
        .collect();
    lines.push(format!("{run} {node}"));
    lines.drain(..lines.len().saturating_sub(RUNS));

    let temp = root.join("front_end_runs.tmp");
    let mut file = std::fs::File::create(&temp)?;
    writeln!(file, "{}\n{}", which(&file)?, lines.join("\n"))?;
    drop(file);
    // On disk before the first connection makes a table of this run.
    crate::core::sync_path::replace_durably("front_end_runs", &temp, &path)?;
    Ok(earlier)
}

#[cfg(test)]
pub(super) fn note_run_for_tests(root: &Path, run: &str, node: &str) -> HashSet<String> {
    note_run(root, run, node).unwrap()
}

/// The temporary tables of a front-end node's connections, and those that an
/// earlier run of it left. Written as they come and go, never flushed: a
/// killed process leaves what it wrote. The first line says which file it is
/// ([`which`]): in a copied data directory these are the tables of a server
/// that may be alive.
pub(super) struct Tables {
    path: PathBuf,
    file: std::fs::File,
    /// Lines in the file.
    lines: usize,
    /// (database, table) to the user it was made for.
    live: BTreeMap<(String, String), String>,
    /// An earlier run's, by user, until that user logs in.
    left: HashMap<String, BTreeSet<(String, String)>>,
}

impl Tables {
    pub(super) fn open(root: &Path) -> std::io::Result<Tables> {
        let path = root.join("front_end_tables");
        let mut live = BTreeMap::new();
        let (mut bytes, mut id) = (Vec::new(), String::new());
        match std::fs::File::open(&path) {
            Ok(mut file) => {
                std::io::Read::read_to_end(&mut file, &mut bytes)?;
                id = which(&file)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let text = String::from_utf8_lossy(&bytes);
        // The last line may be cut short: it is no whole line then.
        let mut all = text.split_inclusive('\n').filter_map(|l| l.strip_suffix('\n'));
        let ours = all.next() == Some(id.as_str());
        for line in all.filter(|_| ours) {
            match line.split('\t').collect::<Vec<_>>()[..] {
                ["+", database, table, user] => {
                    live.insert((database.to_string(), table.to_string()), user.to_string());
                }
                ["-", database, table] => {
                    live.remove(&(database.to_string(), table.to_string()));
                }
                _ => {}
            }
        }
        let mut left: HashMap<String, BTreeSet<_>> = HashMap::new();
        for (table, user) in &live {
            left.entry(user.clone()).or_default().insert(table.clone());
        }
        let file = Self::written(&path, &live)?;
        Ok(Tables { path, file, lines: live.len(), live, left })
    }

    /// The file anew: which one it is, and the lines of `live` alone.
    fn written(path: &Path, live: &BTreeMap<(String, String), String>) -> std::io::Result<std::fs::File> {
        let temp = path.with_extension("tmp");
        let mut file = std::fs::File::create(&temp)?;
        let mut text = format!("{}\n", which(&file)?);
        for ((database, table), user) in live {
            text.push_str(&format!("+\t{database}\t{table}\t{user}\n"));
        }
        file.write_all(text.as_bytes())?;
        drop(file);
        std::fs::rename(&temp, path)?;
        std::fs::OpenOptions::new().append(true).open(path)
    }

    fn line(&mut self, line: String) {
        self.lines += 1;
        let done = if self.lines > 1000 + 2 * self.live.len() {
            Self::written(&self.path, &self.live).map(|file| {
                self.file = file;
                self.lines = self.live.len();
            })
        } else {
            self.file.write_all(line.as_bytes())
        };
        if let Err(e) = done {
            log::debug!("{}: {e}", self.path.display());
        }
    }

    pub(super) fn made(&mut self, database: &str, table: &str, user: &str) {
        if [database, table, user].iter().any(|s| s.contains(['\t', '\n'])) {
            return;
        }
        self.live.insert((database.to_string(), table.to_string()), user.to_string());
        self.line(format!("+\t{database}\t{table}\t{user}\n"));
    }

    pub(super) fn gone(&mut self, database: &str, table: &str) {
        if self.live.remove(&(database.to_string(), table.to_string())).is_some() {
            self.line(format!("-\t{database}\t{table}\n"));
        }
    }

    /// Those an earlier run left of `user`'s, for the caller to drop: told
    /// once.
    pub(super) fn take_left(&mut self, user: &str) -> Vec<(String, String)> {
        self.left.remove(user).into_iter().flatten().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runs(root: &Path, run: &str, node: &str) -> Vec<String> {
        let mut runs: Vec<String> = note_run(root, run, node).unwrap().into_iter().collect();
        runs.sort();
        runs
    }

    /// A start knows the runs this server had before, as the node it is now.
    #[test]
    fn a_server_knows_its_own_earlier_runs() {
        let dir = tempfile::tempdir().unwrap();
        assert!(runs(dir.path(), "0000000a", "1.0").is_empty());
        assert_eq!(runs(dir.path(), "0000000b", "1.0"), ["0000000a"]);
        assert!(runs(dir.path(), "0000000c", "2.0").is_empty(), "another node's");
        assert_eq!(runs(dir.path(), "0000000d", "1.0"), ["0000000a", "0000000b"]);
        for run in 0..RUNS {
            note_run(dir.path(), &format!("{run:08x}"), "1.0").unwrap();
        }
        let text = std::fs::read_to_string(dir.path().join("front_end_runs")).unwrap();
        assert_eq!(text.lines().count(), RUNS + 1);
    }

    /// A copied data directory has none of the original's runs: that server
    /// may be alive, and its tables with it.
    ///
    /// Mutation: the first line not looked at fails it.
    #[test]
    #[cfg(any(unix, windows))]
    fn a_copy_does_not_take_the_originals_runs_for_its_own() {
        let (dir, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        runs(dir.path(), "0000000a", "1.0");
        std::fs::copy(dir.path().join("front_end_runs"), copy.path().join("front_end_runs")).unwrap();
        assert!(runs(copy.path(), "0000000b", "1.0").is_empty());
        assert_eq!(runs(copy.path(), "0000000c", "1.0"), ["0000000b"]);
        assert_eq!(runs(dir.path(), "0000000d", "1.0"), ["0000000a"]);
    }

    /// Nor the tables its connections have on the cluster now: dropped at the
    /// next login on the copy, they went from under the original's clients.
    ///
    /// Mutation: the first line not looked at fails it.
    #[test]
    #[cfg(any(unix, windows))]
    fn a_copy_does_not_take_the_originals_tables_for_its_own() {
        let (dir, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut tables = Tables::open(dir.path()).unwrap();
        tables.made("app", "t1", "ann");
        std::fs::copy(dir.path().join("front_end_tables"), copy.path().join("front_end_tables")).unwrap();
        let mut copied = Tables::open(copy.path()).unwrap();
        assert!(copied.take_left("ann").is_empty());
        copied.made("app", "t2", "ann");
        drop((tables, copied));
        let pair = |t: &str| ("app".to_string(), t.to_string());
        assert_eq!(Tables::open(copy.path()).unwrap().take_left("ann"), [pair("t2")], "its own from then on");
        assert_eq!(Tables::open(dir.path()).unwrap().take_left("ann"), [pair("t1")]);
    }

    /// A front-end node that was killed knows which tables its connections
    /// had, and whose login can drop them.
    #[test]
    fn a_killed_nodes_tables_are_told_to_their_user_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut tables = Tables::open(dir.path()).unwrap();
        tables.made("app", "t1", "ann");
        tables.made("shop", "t2", "ann");
        tables.made("app", "t3", "bob");
        tables.made("app", "t4", "ann");
        tables.gone("app", "t4");
        assert!(tables.take_left("ann").is_empty(), "alive");
        drop(tables);
        // Killed in the middle of a line.
        let path = dir.path().join("front_end_tables");
        std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(b"+\tapp\tt5").unwrap();

        let mut tables = Tables::open(dir.path()).unwrap();
        let pair = |d: &str, t: &str| (d.to_string(), t.to_string());
        assert_eq!(tables.take_left("ann"), [pair("app", "t1"), pair("shop", "t2")]);
        assert!(tables.take_left("ann").is_empty(), "told once");
        tables.gone("app", "t1");
        for i in 0..5000 {
            tables.made("app", &format!("n{i}"), "ann");
            tables.gone("app", &format!("n{i}"));
        }
        assert!(std::fs::metadata(&path).unwrap().len() < 100_000, "it grows for good");
        drop(tables);

        // What was not dropped is told again after the next start.
        let mut tables = Tables::open(dir.path()).unwrap();
        assert_eq!(tables.take_left("ann"), [pair("shop", "t2")]);
        assert_eq!(tables.take_left("bob"), [pair("app", "t3")]);
    }
}

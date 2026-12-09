//! List-append isolation check after Elle (Kingsbury & Alvaro, "Elle:
//! Inferring Isolation Anomalies from Experimental Observations", VLDB '21).
//!
//! Each key is a list, kept as text in one row (`elle_list.vals`, values
//! joined by commas). A transaction runs a few micro-operations over random
//! keys: an append of a value unique across the run (at most one append per
//! key per transaction), or a read of the whole list. Because every value is
//! written once and a list only grows, the longest list read for a key is that
//! key's version order, and every observation names the transaction that
//! wrote it. From the history:
//!
//! - per key, every read must be a prefix of the longest one (else the store
//!   has no single order for the key: "incompatible-order");
//! - no read holds a value twice ("duplicate"), a value no transaction
//!   appended ("phantom value"), or a value of a transaction that failed
//!   (G1a, aborted read);
//! - a transaction reads its own append at the end of its list
//!   ("internal");
//! - the dependency graph of the committed transactions — ww (next version),
//!   wr (read the version), rw (read before the next version) — has no
//!   cycle the isolation level forbids: G0 (ww only) and G1c (ww+wr) under
//!   any level; G-single (one rw) under snapshot isolation and above; G2
//!   (two or more rw) under serializable.
//!
//! A transaction whose COMMIT got no answer is counted as committed if any
//! read saw one of its values, and otherwise left out.
//!
//!   protocheck elle [--secs N] [--keys N] [--workers N] [--isolation serializable|repeatable-read]

use crate::conn::{Conn, Dialect, Endpoints, Outcome, Target, connect};
use crate::sqlgen::{Rng, Stmt};
use anyhow::{Result, bail};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub struct Opts {
    pub secs: u64,
    pub keys: i64,
    pub workers: u64,
    pub targets: Vec<Target>,
    pub serializable: bool,
}

#[derive(Clone, Debug)]
enum Op {
    Append(i64, i64),
    /// The key and the list read (None until it ran).
    Read(i64, Option<Vec<i64>>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    Ok,
    Failed,
    Unknown,
}

#[derive(Clone, Debug)]
struct Txn {
    target: &'static str,
    ops: Vec<Op>,
    status: Status,
}

fn st(text: &str) -> Stmt {
    Stmt { head: String::new(), body: text.into(), limit: None, ordered: false, kind: "elle" }
}

async fn q(c: &mut Conn, t: Target, text: &str) -> Outcome {
    c.query(&st(text).render(t.dialect(), t.suffix()), Duration::from_secs(30)).await
}

fn parse_list(cell: Option<&str>) -> Vec<i64> {
    cell.unwrap_or("").split(',').filter(|s| !s.trim().is_empty()).filter_map(|s| s.trim().parse().ok()).collect()
}

pub async fn run(ep: &Endpoints, o: Opts) -> Result<()> {
    init(ep, o.keys).await?;
    let history = work(ep, &o).await?;
    let report = check(&history, o.serializable);
    println!(
        "elle: {} txns ({} ok, {} failed, {} unknown), {} reads, {} appends",
        history.len(),
        history.iter().filter(|t| t.status == Status::Ok).count(),
        history.iter().filter(|t| t.status == Status::Failed).count(),
        history.iter().filter(|t| t.status == Status::Unknown).count(),
        report.reads,
        report.appends,
    );
    {
        let mut errors: Vec<(String, u64)> = ERRORS.lock().unwrap().iter().map(|(k, v)| (k.clone(), *v)).collect();
        errors.sort_by(|a, b| b.1.cmp(&a.1));
        for (what, n) in errors.iter().take(8) {
            println!("elle:   {n:>9}  {what}");
        }
    }
    for a in &report.anomalies {
        println!("ANOMALY {a}");
    }
    if !report.anomalies.is_empty() {
        bail!("{} anomal{} found", report.anomalies.len(), if report.anomalies.len() == 1 { "y" } else { "ies" });
    }
    println!("elle: no anomalies ({})", if o.serializable { "serializable" } else { "snapshot isolation" });
    Ok(())
}

async fn init(ep: &Endpoints, keys: i64) -> Result<()> {
    let t = Target::RdbPg;
    let mut c = connect(t, ep).await?;
    let _ = q(&mut c, t, "DROP TABLE IF EXISTS elle_list").await;
    if let Outcome::Error(e) = q(&mut c, t, "CREATE TABLE elle_list (k INT NOT NULL PRIMARY KEY, vals TEXT NOT NULL)").await {
        bail!("create: {e}");
    }
    let rows: Vec<String> = (1..=keys).map(|k| format!("({k}, '')")).collect();
    if let Outcome::Error(e) = q(&mut c, t, &format!("INSERT INTO elle_list VALUES {}", rows.join(", "))).await {
        bail!("load: {e}");
    }
    Ok(())
}

async fn work(ep: &Endpoints, o: &Opts) -> Result<Vec<Txn>> {
    let deadline = Instant::now() + Duration::from_secs(o.secs);
    let next_value = Arc::new(AtomicU64::new(1));
    let mut handles = Vec::new();
    for (ti, &t) in o.targets.iter().enumerate() {
        // Native transactions open at the server's default level (read
        // committed) and cannot ask for another, so their read skew is
        // allowed and would be reported as anomalies here.
        if t == Target::RdbNative {
            println!("elle: rdb-native left out: its transactions cannot ask for an isolation level");
            continue;
        }
        for w in 0..o.workers {
            let ep = ep.clone();
            let next_value = next_value.clone();
            let keys = o.keys;
            let serializable = o.serializable;
            handles.push(tokio::spawn(async move {
                let mut rng = Rng::new(((ti as u64) << 32) ^ w ^ 0x5eed);
                let mut history = Vec::new();
                let mut conn: Option<Conn> = None;
                while Instant::now() < deadline {
                    let c = match &mut conn {
                        Some(c) => c,
                        None => match connect(t, &ep).await {
                            Ok(c) => conn.insert(c),
                            Err(_) => {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                continue;
                            }
                        },
                    };
                    // One to four micro-ops; at most one append per key.
                    let n = rng.range(1, 4) as usize;
                    let mut ops = Vec::with_capacity(n);
                    let mut appended = HashSet::new();
                    for _ in 0..n {
                        let k = rng.range(1, keys);
                        if rng.chance(50) && appended.insert(k) {
                            ops.push(Op::Append(k, next_value.fetch_add(1, Ordering::Relaxed) as i64));
                        } else {
                            ops.push(Op::Read(k, None));
                        }
                    }
                    // The level is the transaction's own: PostgreSQL's
                    // `BEGIN ISOLATION LEVEL`, MySQL's and SQL Server's `SET
                    // TRANSACTION` before the block opens.
                    let level = if serializable { "SERIALIZABLE" } else { "REPEATABLE READ" };
                    let mut failed = false;
                    match t.dialect() {
                        // The native protocol opens a transaction through
                        // its client, at the server's level; it takes no
                        // level of its own (and is left out above).
                        Dialect::Pg if t == Target::RdbNative => {
                            if let Outcome::Error(e) = q(c, t, "«begin»").await {
                                tally(t.name(), "BEGIN", &e);
                                failed = true;
                            }
                        }
                        Dialect::Pg => {
                            if let Outcome::Error(e) = q(c, t, &format!("BEGIN ISOLATION LEVEL {level}")).await {
                                tally(t.name(), "BEGIN", &e);
                                failed = true;
                            }
                        }
                        _ => {
                            let _ = q(c, t, &format!("SET TRANSACTION ISOLATION LEVEL {level}")).await;
                            if let Outcome::Error(e) = q(c, t, "«begin»").await {
                                tally(t.name(), "BEGIN", &e);
                                failed = true;
                            }
                        }
                    }
                    if !failed {
                        for op in ops.iter_mut() {
                            let out = match op {
                                Op::Append(k, v) => q(c, t, &format!("UPDATE elle_list SET vals = CONCAT(vals, ',{v}') WHERE k = {k}")).await,
                                Op::Read(k, _) => q(c, t, &format!("SELECT vals FROM elle_list WHERE k = {k}")).await,
                            };
                            match (op, out) {
                                (_, Outcome::Error(e)) => {
                                    tally(t.name(), "op", &e);
                                    if e.contains("TIMEOUT") || e.contains("closed") || e.contains("connection") {
                                        conn = None;
                                    }
                                    failed = true;
                                    break;
                                }
                                (Op::Read(_, seen), Outcome::Rows(rows)) => {
                                    *seen = Some(parse_list(rows.first().and_then(|r| r.first()).and_then(|c| c.as_deref())));
                                }
                                (Op::Append(..), Outcome::Rows(_)) => {}
                            }
                        }
                    }
                    let status = if failed {
                        if let Some(c) = &mut conn {
                            let _ = q(c, t, "«rollback»").await;
                        }
                        Status::Failed
                    } else {
                        let c = conn.as_mut().expect("still connected");
                        match q(c, t, "«commit»").await {
                            Outcome::Rows(_) => Status::Ok,
                            Outcome::Error(e) => {
                                tally(t.name(), "COMMIT", &e);
                                // A refused COMMIT (40001) aborted; a broken
                                // connection leaves the outcome unknown.
                                if e.contains("TIMEOUT") || e.contains("closed") || e.contains("connection") {
                                    conn = None;
                                    Status::Unknown
                                } else {
                                    Status::Failed
                                }
                            }
                        }
                    };
                    history.push(Txn { target: t.name(), ops, status });
                }
                history
            }));
        }
    }
    let mut all = Vec::new();
    for h in handles {
        all.extend(h.await?);
    }
    Ok(all)
}

pub struct Report {
    pub anomalies: Vec<String>,
    pub reads: usize,
    pub appends: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Edge {
    Ww,
    Wr,
    Rw,
}

fn check(history: &[Txn], serializable: bool) -> Report {
    let mut anomalies = Vec::new();
    let (mut reads, mut appends) = (0, 0);
    // Who appended each value, and with what status.
    let mut writer: HashMap<i64, usize> = HashMap::new();
    for (i, t) in history.iter().enumerate() {
        for op in &t.ops {
            if let Op::Append(_, v) = op {
                writer.insert(*v, i);
                appends += 1;
            }
        }
    }
    // Values any read observed: an unknown transaction seen is committed.
    let mut observed: HashSet<i64> = HashSet::new();
    for t in history {
        if t.status == Status::Failed {
            continue;
        }
        for op in &t.ops {
            if let Op::Read(_, Some(list)) = op {
                observed.extend(list.iter().copied());
            }
        }
    }
    let committed = |i: usize| -> bool {
        let t = &history[i];
        match t.status {
            Status::Ok => true,
            Status::Failed => false,
            Status::Unknown => t.ops.iter().any(|op| matches!(op, Op::Append(_, v) if observed.contains(v))),
        }
    };

    // Version order per key: the longest list read by a committed txn.
    let mut order: HashMap<i64, Vec<i64>> = HashMap::new();
    for (i, t) in history.iter().enumerate() {
        if !committed(i) {
            continue;
        }
        for op in &t.ops {
            if let Op::Read(k, Some(list)) = op {
                reads += 1;
                let e = order.entry(*k).or_default();
                if list.len() > e.len() {
                    *e = list.clone();
                }
            }
        }
    }
    for (i, t) in history.iter().enumerate() {
        if !committed(i) {
            continue;
        }
        let mut own: HashMap<i64, i64> = HashMap::new();
        for op in &t.ops {
            match op {
                Op::Append(k, v) => {
                    own.insert(*k, *v);
                }
                Op::Read(k, Some(list)) => {
                    let longest = &order[k];
                    if list.len() > longest.len() || longest[..list.len()] != list[..] {
                        anomalies.push(format!(
                            "incompatible-order on key {k}: txn {i} ({}) read {list:?}, another read {longest:?}",
                            t.target
                        ));
                    }
                    let mut seen = HashSet::new();
                    for v in list {
                        if !seen.insert(*v) {
                            anomalies.push(format!("duplicate {v} in key {k} read by txn {i} ({}): {list:?}", t.target));
                        }
                        match writer.get(v) {
                            None => anomalies.push(format!("phantom value {v} in key {k} read by txn {i} ({})", t.target)),
                            Some(&w) if w != i && history[w].status == Status::Failed => anomalies.push(format!(
                                "G1a aborted read: txn {i} ({}) read {v} on key {k}, written by failed txn {w} ({})",
                                t.target, history[w].target
                            )),
                            _ => {}
                        }
                    }
                    if let Some(v) = own.get(k)
                        && list.last() != Some(v)
                    {
                        anomalies.push(format!(
                            "internal: txn {i} ({}) appended {v} to key {k} and then read {list:?}",
                            t.target
                        ));
                    }
                }
                Op::Read(_, None) => {}
            }
        }
    }

    // The dependency graph over committed transactions.
    let mut edges: HashMap<usize, Vec<(usize, Edge)>> = HashMap::new();
    let mut add = |from: usize, to: usize, kind: Edge| {
        if from != to {
            edges.entry(from).or_default().push((to, kind));
        }
    };
    for list in order.values() {
        for pair in list.windows(2) {
            if let (Some(&a), Some(&b)) = (writer.get(&pair[0]), writer.get(&pair[1])) {
                add(a, b, Edge::Ww);
            }
        }
    }
    for (i, t) in history.iter().enumerate() {
        if !committed(i) {
            continue;
        }
        for op in &t.ops {
            let Op::Read(k, Some(list)) = op else { continue };
            let Some(full) = order.get(k) else { continue };
            // The version read, if not the initial empty list: its writer
            // precedes this reader (wr).
            if let Some(last) = list.last()
                && let Some(&w) = writer.get(last)
            {
                add(w, i, Edge::Wr);
            }
            // The next version, if any: this reader precedes its writer (rw).
            if let Some(next) = full.get(list.len())
                && let Some(&w) = writer.get(next)
                && committed(w)
            {
                add(i, w, Edge::Rw);
            }
        }
    }

    for cycle in cycles(&edges) {
        let rw = cycle.iter().filter(|(_, _, e)| *e == Edge::Rw).count();
        let wr = cycle.iter().filter(|(_, _, e)| *e == Edge::Wr).count();
        let kind = match (rw, wr) {
            (0, 0) => "G0 (write cycle)",
            (0, _) => "G1c (circular information flow)",
            (1, _) => "G-single (read skew)",
            _ if serializable => "G2 (anti-dependency cycle)",
            _ => continue, // write skew: allowed under snapshot isolation
        };
        let path: Vec<String> = cycle
            .iter()
            .map(|(a, b, e)| format!("{a}({}) -{e:?}-> {b}", history[*a].target))
            .collect();
        anomalies.push(format!("{kind}: {}", path.join(", ")));
    }
    Report { anomalies, reads, appends }
}

/// One cycle per strongly connected component of more than one node (Tarjan),
/// found by a walk inside the component. A cycle preferring ww/wr edges is
/// sought first, so a component that holds a G0/G1c is reported as one.
fn cycles(edges: &HashMap<usize, Vec<(usize, Edge)>>) -> Vec<Vec<(usize, usize, Edge)>> {
    let nodes: Vec<usize> = {
        let mut n: HashSet<usize> = edges.keys().copied().collect();
        for vs in edges.values() {
            n.extend(vs.iter().map(|(v, _)| *v));
        }
        let mut n: Vec<usize> = n.into_iter().collect();
        n.sort_unstable();
        n
    };
    // Iterative Tarjan.
    let mut index: HashMap<usize, usize> = HashMap::new();
    let mut low: HashMap<usize, usize> = HashMap::new();
    let mut on_stack: HashSet<usize> = HashSet::new();
    let mut stack: Vec<usize> = Vec::new();
    let mut sccs: Vec<Vec<usize>> = Vec::new();
    let mut counter = 0;
    let empty = Vec::new();
    for &root in &nodes {
        if index.contains_key(&root) {
            continue;
        }
        let mut work: Vec<(usize, usize)> = vec![(root, 0)];
        while let Some(&mut (v, ref mut next)) = work.last_mut() {
            if *next == 0 && !index.contains_key(&v) {
                index.insert(v, counter);
                low.insert(v, counter);
                counter += 1;
                stack.push(v);
                on_stack.insert(v);
            }
            let out = edges.get(&v).unwrap_or(&empty);
            if *next < out.len() {
                let w = out[*next].0;
                *next += 1;
                if !index.contains_key(&w) {
                    work.push((w, 0));
                } else if on_stack.contains(&w) {
                    let lw = index[&w];
                    let lv = low.get_mut(&v).expect("indexed");
                    *lv = (*lv).min(lw);
                }
                continue;
            }
            work.pop();
            if let Some(&(parent, _)) = work.last() {
                let lv = low[&v];
                let lp = low.get_mut(&parent).expect("indexed");
                *lp = (*lp).min(lv);
            }
            if low[&v] == index[&v] {
                let mut comp = Vec::new();
                while let Some(w) = stack.pop() {
                    on_stack.remove(&w);
                    comp.push(w);
                    if w == v {
                        break;
                    }
                }
                if comp.len() > 1 {
                    sccs.push(comp);
                }
            }
        }
    }
    let mut out = Vec::new();
    for comp in sccs {
        let members: HashSet<usize> = comp.iter().copied().collect();
        let start = comp[0];
        // Shortest cycle back to `start` within the component (BFS),
        // preferring edges that are not rw.
        let mut best: Option<Vec<(usize, usize, Edge)>> = None;
        for allow_rw in [false, true] {
            let mut prev: HashMap<usize, (usize, Edge)> = HashMap::new();
            let mut queue = std::collections::VecDeque::from([start]);
            let mut seen = HashSet::from([start]);
            'bfs: while let Some(v) = queue.pop_front() {
                for &(w, e) in edges.get(&v).unwrap_or(&empty) {
                    if !members.contains(&w) || (!allow_rw && e == Edge::Rw) {
                        continue;
                    }
                    if w == start {
                        let mut path = vec![(v, w, e)];
                        let mut cur = v;
                        while cur != start {
                            let (p, pe) = prev[&cur];
                            path.push((p, cur, pe));
                            cur = p;
                        }
                        path.reverse();
                        best = Some(path);
                        break 'bfs;
                    }
                    if seen.insert(w) {
                        prev.insert(w, (v, e));
                        queue.push_back(w);
                    }
                }
            }
            if best.is_some() {
                break;
            }
        }
        if let Some(c) = best {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn txn(ops: Vec<Op>) -> Txn {
        Txn { target: "t", ops, status: Status::Ok }
    }

    #[test]
    fn a_serial_history_is_clean() {
        let h = vec![
            txn(vec![Op::Append(1, 1)]),
            txn(vec![Op::Read(1, Some(vec![1])), Op::Append(1, 2)]),
            txn(vec![Op::Read(1, Some(vec![1, 2]))]),
        ];
        assert!(check(&h, true).anomalies.is_empty(), "{:?}", check(&h, true).anomalies);
    }

    #[test]
    fn write_skew_is_g2_only_under_serializable() {
        // T0 reads k1 empty, appends k2; T1 reads k2 empty, appends k1.
        let h = vec![
            txn(vec![Op::Read(1, Some(vec![])), Op::Append(2, 10)]),
            txn(vec![Op::Read(2, Some(vec![])), Op::Append(1, 20)]),
            txn(vec![Op::Read(1, Some(vec![20])), Op::Read(2, Some(vec![10]))]),
        ];
        let ser = check(&h, true).anomalies;
        assert!(ser.iter().any(|a| a.starts_with("G2")), "{ser:?}");
        assert!(check(&h, false).anomalies.is_empty());
    }

    #[test]
    fn lost_update_is_g_single() {
        // Both read [1] and append; the order says T1's append came after
        // T0's, yet T1 read the version before it.
        let h = vec![
            txn(vec![Op::Append(1, 1)]),
            txn(vec![Op::Read(1, Some(vec![1])), Op::Append(1, 2)]),
            txn(vec![Op::Read(1, Some(vec![1])), Op::Append(1, 3)]),
            txn(vec![Op::Read(1, Some(vec![1, 2, 3]))]),
        ];
        let a = check(&h, false).anomalies;
        assert!(a.iter().any(|a| a.starts_with("G-single")), "{a:?}");
    }

    #[test]
    fn aborted_reads_duplicates_and_orders_are_reported() {
        let mut failed = txn(vec![Op::Append(1, 7)]);
        failed.status = Status::Failed;
        let h = vec![
            failed,
            txn(vec![Op::Read(1, Some(vec![7]))]),
            txn(vec![Op::Append(2, 8)]),
            txn(vec![Op::Append(2, 9)]),
            txn(vec![Op::Read(2, Some(vec![8, 8]))]),
            txn(vec![Op::Read(2, Some(vec![9]))]),
            txn(vec![Op::Read(2, Some(vec![8, 8, 9]))]),
        ];
        let a = check(&h, false).anomalies;
        assert!(a.iter().any(|a| a.starts_with("G1a")), "{a:?}");
        assert!(a.iter().any(|a| a.starts_with("duplicate")), "{a:?}");
        assert!(a.iter().any(|a| a.starts_with("incompatible-order")), "{a:?}");
    }

    #[test]
    fn own_append_must_be_seen() {
        let h = vec![txn(vec![Op::Append(1, 5), Op::Read(1, Some(vec![]))])];
        let a = check(&h, false).anomalies;
        assert!(a.iter().any(|a| a.starts_with("internal")), "{a:?}");
    }
}

static ERRORS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, u64>>> =
    std::sync::LazyLock::new(Default::default);

/// Counts failures by target, step and the first words of the message, for
/// the report: a run whose failures are not conflicts checks nothing.
fn tally(target: &str, step: &str, error: &str) {
    let head: String = error.chars().take(90).collect();
    *ERRORS.lock().unwrap().entry(format!("{target} {step}: {head}")).or_insert(0) += 1;
}

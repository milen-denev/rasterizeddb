//! Differential check: the same generated statements over every target, each
//! answer normalised to text and compared. A disagreement is reported with the
//! targets grouped by answer, so the odd one out stands out.

use crate::conn::{Conn, Endpoints, Outcome, Target, connect};
use crate::sqlgen::{Gen, Stmt};
use anyhow::Result;
use futures_util::future::join_all;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

pub struct Opts {
    pub seed: u64,
    pub queries: u64,
    pub dml_every: u64,
    pub targets: Vec<Target>,
    pub out: String,
    pub crazy_pct: u64,
}

/// Canonical text of one cell: numbers lose formatting (trailing zeros,
/// `-0`), everything else is kept as sent.
pub fn norm_cell(c: &Option<String>) -> String {
    let Some(s) = c else { return "∅".into() };
    let t = s.trim();
    let bytes = t.as_bytes();
    let numeric = !t.is_empty()
        && t.chars().enumerate().all(|(i, ch)| ch.is_ascii_digit() || ch == '.' || ((ch == '-' || ch == '+') && i == 0))
        && bytes.iter().filter(|b| **b == b'.').count() <= 1
        && bytes.iter().any(|b| b.is_ascii_digit());
    if !numeric {
        return s.clone();
    }
    let (neg, digits) = match t.as_bytes()[0] {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let int = int.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    let int = if int.is_empty() { "0" } else { int };
    let body = if frac.is_empty() { int.to_string() } else { format!("{int}.{frac}") };
    if neg && body != "0" { format!("-{body}") } else { body }
}

/// The comparable form of an outcome: errors are all one answer.
fn canon(o: &Outcome, ordered: bool) -> String {
    match o {
        Outcome::Error(_) => "ERROR".into(),
        Outcome::Rows(rows) => {
            let mut lines: Vec<String> = rows.iter().map(|r| r.iter().map(norm_cell).collect::<Vec<_>>().join(" | ")).collect();
            if !ordered {
                lines.sort();
            }
            format!("{} rows\n{}", lines.len(), lines.join("\n"))
        }
    }
}

fn short(o: &Outcome) -> String {
    match o {
        Outcome::Error(e) => format!("ERROR: {}", e.lines().next().unwrap_or("").chars().take(300).collect::<String>()),
        Outcome::Rows(r) => {
            let mut s = format!("{} rows", r.len());
            for row in r.iter().take(8) {
                let _ = write!(s, "\n      {}", row.iter().map(norm_cell).collect::<Vec<_>>().join(" | "));
            }
            if r.len() > 8 {
                s.push_str("\n      …");
            }
            s
        }
    }
}

pub struct Session {
    pub conns: Vec<(Target, Option<Conn>)>,
    pub ep: Endpoints,
    pub log: String,
}

impl Session {
    pub async fn open(targets: &[Target], ep: &Endpoints) -> Result<Session> {
        let mut conns = Vec::new();
        for &t in targets {
            conns.push((t, Some(connect(t, ep).await?)));
        }
        Ok(Session { conns, ep: ep.clone(), log: String::new() })
    }

    /// Runs `st` on every target at once.
    pub async fn run_all(&mut self, st: &Stmt) -> Vec<(Target, String, Outcome)> {
        let futs = self.conns.iter_mut().map(|(t, c)| {
            let sql = st.render(t.dialect(), t.suffix());
            let t = *t;
            async move {
                let o = match c {
                    Some(c) => c.query(&sql, Duration::from_secs(60)).await,
                    None => Outcome::Error("NO CONNECTION".into()),
                };
                (t, sql, o)
            }
        });
        join_all(futs).await
    }

    /// Checks every connection after a statement; a dead one is reported (the
    /// server may have dropped it after a panic) and replaced.
    pub async fn heal(&mut self, what: &str) -> Vec<Target> {
        let mut lost = Vec::new();
        for (t, c) in self.conns.iter_mut() {
            let ok = match c {
                Some(c) => c.alive().await,
                None => false,
            };
            if !ok {
                lost.push(*t);
                let _ = writeln!(self.log, "!! {} lost its connection after: {what}", t.name());
                *c = connect(*t, &self.ep).await.ok();
            }
        }
        lost
    }
}

/// Groups targets by answer; `None` when all agree.
fn disagreement(res: &[(Target, String, Outcome)], ordered: bool) -> Option<BTreeMap<String, Vec<Target>>> {
    let mut groups: BTreeMap<String, Vec<Target>> = BTreeMap::new();
    for (t, _, o) in res {
        groups.entry(canon(o, ordered)).or_default().push(*t);
    }
    if groups.len() > 1 { Some(groups) } else { None }
}

/// Whether the targets that answered disagree: a WRONG answer even when
/// another target also failed. Counted as an error split whenever any
/// target failed, a front end whose connection had gone out of step (rows
/// for the previous statement) hid among the refusals.
pub(crate) fn answers_disagree<V>(groups: &BTreeMap<String, V>) -> bool {
    groups.keys().filter(|k| k.as_str() != "ERROR").count() > 1
}

fn report(log: &mut String, n: u64, st: &Stmt, res: &[(Target, String, Outcome)], groups: &BTreeMap<String, Vec<Target>>) {
    let kind = if answers_disagree(groups) { "WRONG" } else { "ERROR-SPLIT" };
    let _ = writeln!(log, "== #{n} {kind} [{}]", st.kind);
    let mut seen_sql: Vec<&str> = Vec::new();
    for (t, sql, o) in res {
        if !seen_sql.contains(&sql.as_str()) || t.dialect() != crate::conn::Dialect::Pg {
            seen_sql.push(sql);
        }
        let _ = writeln!(log, "  {:<11} {}", t.name(), sql);
        let _ = writeln!(log, "    -> {}", short(o).replace('\n', "\n    "));
    }
    let _ = writeln!(log, "  groups: {}", groups.values().map(|g| g.iter().map(|t| t.name()).collect::<Vec<_>>().join("+")).collect::<Vec<_>>().join("  /  "));
}

pub async fn run(opts: Opts, ep: Endpoints) -> Result<()> {
    std::fs::create_dir_all(&opts.out)?;
    let mut s = Session::open(&opts.targets, &ep).await?;
    let mut g = Gen::new(opts.seed);
    g.crazy_pct = opts.crazy_pct;
    let mut stats: BTreeMap<&'static str, (u64, u64, u64)> = BTreeMap::new(); // kind -> (run, wrong, error-split)
    let mut all_err = 0u64;
    for st in g.setup() {
        let res = s.run_all(&st).await;
        for (t, sql, o) in &res {
            if let Outcome::Error(e) = o {
                if st.kind != "ddl" || !sql.starts_with("DROP") {
                    let _ = writeln!(s.log, "!! setup failed on {}: {sql}\n   {e}", t.name());
                }
            }
        }
    }
    let dump = Stmt { head: String::new(), body: "SELECT id, a, b, c, s, g FROM «t1» ORDER BY id".into(), limit: None, ordered: true, kind: "dump" };
    for n in 0..opts.queries {
        let write = opts.dml_every > 0 && n % opts.dml_every == opts.dml_every - 1;
        let st = if write {
            if g.rng.chance(25) {
                // A transaction of writes that cannot fail, then commit or roll back.
                let k = g.rng.range(1, 4);
                let mut parts = vec!["«begin»".to_string()];
                for _ in 0..k {
                    parts.push(g.dml(true).body);
                }
                parts.push(if g.rng.chance(50) { "«commit»".into() } else { "«rollback»".into() });
                // Statements run one by one: a batch is not one statement everywhere.
                let mut last = Vec::new();
                for p in &parts {
                    let sub = Stmt { head: String::new(), body: p.clone(), limit: None, ordered: false, kind: "txn" };
                    last = s.run_all(&sub).await;
                    if let Some(gr) = disagreement(&last, false) {
                        report(&mut s.log, n, &sub, &last, &gr);
                    }
                }
                let _ = last;
                dump.clone()
            } else {
                let w = g.dml(false);
                let res = s.run_all(&w).await;
                let e = stats.entry(w.kind).or_default();
                e.0 += 1;
                if let Some(gr) = disagreement(&res, false) {
                    if answers_disagree(&gr) { e.1 += 1 } else { e.2 += 1 }
                    report(&mut s.log, n, &w, &res, &gr);
                }
                dump.clone()
            }
        } else {
            g.query()
        };
        let res = s.run_all(&st).await;
        let e = stats.entry(st.kind).or_default();
        e.0 += 1;
        if res.iter().all(|r| r.2.is_err()) {
            all_err += 1;
        }
        if let Some(gr) = disagreement(&res, st.ordered) {
            if answers_disagree(&gr) { e.1 += 1 } else { e.2 += 1 }
            report(&mut s.log, n, &st, &res, &gr);
            if st.kind == "dump" {
                // Re-sync the copies so one divergence is not reported forever.
                for st in Gen::new(opts.seed.wrapping_add(n)).setup() {
                    s.run_all(&st).await;
                }
            }
        }
        if n % 50 == 49 || res.iter().any(|r| matches!(&r.2, Outcome::Error(e) if e.contains("closed") || e.contains("TIMEOUT") || e.contains("reset") || e.contains("broken pipe") || e.contains("EOF"))) {
            let lost = s.heal(&st.render(crate::conn::Dialect::Pg, "pg")).await;
            if !lost.is_empty() {
                eprintln!("connection lost on {:?} at #{n}", lost);
            }
        }
        if n % 200 == 199 {
            std::fs::write(format!("{}/report.txt", opts.out), &s.log)?;
        }
    }
    let mut summary = format!("seed {} queries {} all-error {}\n", opts.seed, opts.queries, all_err);
    for (k, (r, w, e)) in &stats {
        let _ = writeln!(summary, "  {k:<22} run {r:>5}  wrong {w:>4}  error-split {e:>4}");
    }
    s.log.insert_str(0, &summary);
    std::fs::write(format!("{}/report.txt", opts.out), &s.log)?;
    print!("{summary}");
    Ok(())
}

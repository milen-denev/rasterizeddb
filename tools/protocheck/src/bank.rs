//! Bank invariant over all four protocols at once, made to survive a server
//! killed and restarted underneath it.
//!
//! Every transfer moves money between two accounts and logs itself in
//! `bank_log` in the same transaction. A COMMIT the server acknowledged is
//! appended to the ack log. `verify` then checks:
//!   - the total equals accounts × 1000 (no half transfer is visible),
//!   - each balance equals 1000 plus what `bank_log` says came in minus out,
//!   - every acknowledged transfer is in `bank_log` (no lost commit).
//! Readers during the run check the total in single statements.

use crate::conn::{Conn, Endpoints, Outcome, Target, connect};
use crate::sqlgen::{Rng, Stmt};
use anyhow::{Result, bail};
use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub struct Opts {
    pub secs: u64,
    pub accounts: i64,
    pub workers: u64,
    pub targets: Vec<Target>,
    pub acklog: String,
    pub mode: String,
}

fn st(text: &str) -> Stmt {
    Stmt { head: String::new(), body: text.into(), limit: None, ordered: false, kind: "bank" }
}

async fn q(c: &mut Conn, t: Target, text: &str) -> Outcome {
    c.query(&st(text).render(t.dialect(), t.suffix()), Duration::from_secs(30)).await
}

fn one_i64(o: &Outcome) -> Option<i64> {
    match o {
        Outcome::Rows(r) => r.first()?.first()?.as_ref()?.trim().split('.').next()?.parse().ok(),
        _ => None,
    }
}

#[derive(Default)]
struct Counts {
    committed: AtomicU64,
    aborted: AtomicU64,
    unknown: AtomicU64,
    checks: AtomicU64,
    violations: AtomicU64,
    reconnects: AtomicU64,
}

pub async fn run(ep: &Endpoints, o: Opts) -> Result<()> {
    match o.mode.as_str() {
        "init" => init(ep, o.accounts).await,
        "verify" => verify(ep, o.accounts, &o.acklog).await,
        "run" => work(ep, o).await,
        m => bail!("bank --mode init|run|verify, not {m}"),
    }
}

async fn init(ep: &Endpoints, accounts: i64) -> Result<()> {
    let mut c = connect(Target::RdbPg, ep).await?;
    let t = Target::RdbPg;
    for s in [
        "DROP TABLE IF EXISTS bank_acct",
        "DROP TABLE IF EXISTS bank_log",
        "CREATE TABLE bank_acct (id INT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL)",
        "CREATE TABLE bank_log (tid BIGINT NOT NULL PRIMARY KEY, src INT NOT NULL, dst INT NOT NULL, amt BIGINT NOT NULL)",
    ] {
        if let Outcome::Error(e) = q(&mut c, t, s).await {
            if !s.starts_with("DROP") {
                bail!("{s}: {e}");
            }
        }
    }
    let rows: Vec<String> = (1..=accounts).map(|i| format!("({i}, 1000)")).collect();
    if let Outcome::Error(e) = q(&mut c, t, &format!("INSERT INTO bank_acct VALUES {}", rows.join(", "))).await {
        bail!("load: {e}");
    }
    println!("bank: {accounts} accounts of 1000");
    Ok(())
}

async fn verify(ep: &Endpoints, accounts: i64, acklog: &str) -> Result<()> {
    let t = Target::RdbPg;
    let mut c = connect(t, ep).await?;
    let mut bad = 0;
    let total = one_i64(&q(&mut c, t, "SELECT SUM(bal) FROM bank_acct").await);
    let n = one_i64(&q(&mut c, t, "SELECT COUNT(*) FROM bank_acct").await);
    if total != Some(accounts * 1000) || n != Some(accounts) {
        println!("VIOLATION total {total:?} over {n:?} accounts, want {} over {accounts}", accounts * 1000);
        bad += 1;
    }
    // Each balance against the log.
    let o = q(
        &mut c,
        t,
        "SELECT a.id, a.bal, COALESCE((SELECT SUM(l.amt) FROM bank_log l WHERE l.dst = a.id), 0) - COALESCE((SELECT SUM(l.amt) FROM bank_log l WHERE l.src = a.id), 0) FROM bank_acct a ORDER BY a.id",
    )
    .await;
    match &o {
        Outcome::Rows(rows) => {
            for r in rows {
                let id = r[0].clone().unwrap_or_default();
                let bal: i64 = r[1].as_deref().unwrap_or("0").parse().unwrap_or(i64::MIN);
                let net: i64 = r[2].as_deref().unwrap_or("0").split('.').next().unwrap_or("0").parse().unwrap_or(i64::MIN);
                if bal != 1000 + net {
                    println!("VIOLATION account {id}: balance {bal}, log says {}", 1000 + net);
                    bad += 1;
                }
            }
        }
        Outcome::Error(e) => {
            println!("VIOLATION ledger query failed: {e}");
            bad += 1;
        }
    }
    // Acknowledged commits.
    let acked: Vec<i64> = std::fs::read_to_string(acklog)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.strip_prefix("ok ").and_then(|v| v.parse().ok()))
        .collect();
    let mut have = std::collections::HashSet::new();
    if let Outcome::Rows(rows) = q(&mut c, t, "SELECT tid FROM bank_log").await {
        for r in rows {
            if let Some(v) = r[0].as_deref().and_then(|v| v.parse::<i64>().ok()) {
                have.insert(v);
            }
        }
    }
    let lost: Vec<&i64> = acked.iter().filter(|t| !have.contains(t)).collect();
    if !lost.is_empty() {
        println!("VIOLATION {} acknowledged transfers missing, e.g. {:?}", lost.len(), &lost[..lost.len().min(10)]);
        bad += 1;
    }
    println!("verify: {} acknowledged, {} in log, {} violation(s)", acked.len(), have.len(), bad);
    if bad > 0 {
        bail!("bank verify failed");
    }
    Ok(())
}

async fn work(ep: &Endpoints, o: Opts) -> Result<()> {
    let counts = Arc::new(Counts::default());
    let log = Arc::new(std::sync::Mutex::new(std::fs::OpenOptions::new().create(true).append(true).open(&o.acklog)?));
    let deadline = Instant::now() + Duration::from_secs(o.secs);
    let savepoints = std::env::var("PCK_SAVEPOINTS").is_ok_and(|v| v == "1");
    // Transfer ids never repeat across runs: the start time in ms, high bits.
    let base = (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis() as i64 % 1_000_000_000) * 1_000_000;
    let mut handles = Vec::new();
    for (ti, &t) in o.targets.iter().enumerate() {
        for w in 0..o.workers {
            let ep = ep.clone();
            let counts = counts.clone();
            let log = log.clone();
            let accounts = o.accounts;
            let wid = (ti as u64) * 100 + w;
            handles.push(tokio::spawn(async move {
                let mut rng = Rng::new(base as u64 ^ wid.wrapping_mul(7919));
                let mut seq = 0i64;
                let mut conn: Option<Conn> = None;
                while Instant::now() < deadline {
                    let c = match &mut conn {
                        Some(c) => c,
                        None => match connect(t, &ep).await {
                            Ok(c) => {
                                counts.reconnects.fetch_add(1, Ordering::Relaxed);
                                conn.insert(c)
                            }
                            Err(_) => {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                continue;
                            }
                        },
                    };
                    if rng.chance(10) {
                        let total = one_i64(&q(c, t, "SELECT SUM(bal) FROM bank_acct").await);
                        if let Some(total) = total {
                            counts.checks.fetch_add(1, Ordering::Relaxed);
                            if total != accounts * 1000 {
                                counts.violations.fetch_add(1, Ordering::Relaxed);
                                eprintln!("VIOLATION {} read total {total}", t.name());
                            }
                        } else {
                            conn = None;
                        }
                        continue;
                    }
                    seq += 1;
                    let tid = base + (wid as i64) * 100_000 + seq;
                    let a = rng.range(1, accounts);
                    let mut b = rng.range(1, accounts - 1);
                    if b >= a {
                        b += 1;
                    }
                    let amt = rng.range(1, 50);
                    let (lo, hi) = (a.min(b), a.max(b));
                    let delta = |id: i64| if id == a { -amt } else { amt };
                    let mut steps = vec![
                        "«begin»".to_string(),
                        format!("UPDATE bank_acct SET bal = bal + ({}) WHERE id = {lo}", delta(lo)),
                        format!("UPDATE bank_acct SET bal = bal + ({}) WHERE id = {hi}", delta(hi)),
                        format!("INSERT INTO bank_log (tid, src, dst, amt) VALUES ({tid}, {a}, {b}, {amt})"),
                    ];
                    // PCK_SAVEPOINTS=1: each write under its own savepoint,
                    // released, as the MySQL and TDS front ends run a
                    // statement in a block (statement-level rollback). Not
                    // over native, which refuses transaction control sent as
                    // text (its client's tx.savepoint() is the way): every
                    // native transfer aborted.
                    if savepoints && t.dialect() == crate::conn::Dialect::Pg && t != Target::RdbNative {
                        steps = std::iter::once(steps[0].clone())
                            .chain(steps[1..].iter().flat_map(|s| ["SAVEPOINT s1".to_string(), s.clone(), "RELEASE SAVEPOINT s1".to_string()]))
                            .collect();
                    }
                    let mut failed = false;
                    for s in &steps {
                        if let Outcome::Error(e) = q(c, t, s).await {
                            failed = true;
                            if e.contains("TIMEOUT") || e.contains("closed") || e.contains("connection") {
                                conn = None;
                            }
                            break;
                        }
                    }
                    let Some(c) = &mut conn else {
                        counts.aborted.fetch_add(1, Ordering::Relaxed);
                        continue;
                    };
                    if failed {
                        let _ = q(c, t, "«rollback»").await;
                        counts.aborted.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    match q(c, t, "«commit»").await {
                        Outcome::Rows(_) => {
                            counts.committed.fetch_add(1, Ordering::Relaxed);
                            let mut f = log.lock().unwrap();
                            let _ = writeln!(f, "ok {tid}");
                        }
                        Outcome::Error(e) => {
                            // Unknown outcome if the connection broke at COMMIT.
                            counts.unknown.fetch_add(1, Ordering::Relaxed);
                            let mut f = log.lock().unwrap();
                            let _ = writeln!(f, "maybe {tid} {}", e.lines().next().unwrap_or(""));
                            conn = None;
                        }
                    }
                }
            }));
        }
    }
    for h in handles {
        let _ = h.await;
    }
    println!(
        "bank run: committed {} aborted {} unknown {} checks {} violations {} reconnects {}",
        counts.committed.load(Ordering::Relaxed),
        counts.aborted.load(Ordering::Relaxed),
        counts.unknown.load(Ordering::Relaxed),
        counts.checks.load(Ordering::Relaxed),
        counts.violations.load(Ordering::Relaxed),
        counts.reconnects.load(Ordering::Relaxed),
    );
    if counts.violations.load(Ordering::Relaxed) > 0 {
        bail!("invariant violated during the run");
    }
    Ok(())
}

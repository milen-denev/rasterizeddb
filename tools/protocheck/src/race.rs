//! Races between clients of all four protocols on the same rows.
//!
//! `counter`: read-then-write increments under a row lock (`FOR UPDATE`,
//! T-SQL `WITH (UPDLOCK, ROWLOCK)`), and plain `SET n = n + 1`, from every
//! protocol at once. Each counter must end equal to the increments that were
//! acknowledged: one fewer is a lost update, one more a phantom commit.
//!
//! `unique`: every worker inserts the same keys in the same order. Exactly one
//! insert of each key may succeed.

use crate::conn::{Conn, Dialect, Endpoints, Outcome, Target, connect};
use crate::sqlgen::{Rng, Stmt};
use anyhow::{Result, bail};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn st(text: &str) -> Stmt {
    Stmt { head: String::new(), body: text.into(), limit: None, ordered: false, kind: "race" }
}

async fn q(c: &mut Conn, t: Target, text: &str) -> Outcome {
    c.query(&st(text).render(t.dialect(), t.suffix()), Duration::from_secs(30)).await
}

fn first_i64(o: &Outcome) -> Option<i64> {
    match o {
        Outcome::Rows(r) => r.first()?.first()?.as_ref()?.trim().parse().ok(),
        _ => None,
    }
}

const COUNTERS: i64 = 3;

pub async fn run(ep: &Endpoints, mode: &str, secs: u64, workers: u64, targets: Vec<Target>) -> Result<()> {
    match mode {
        "counter" => counter(ep, secs, workers, targets).await,
        "unique" => unique(ep, workers, targets).await,
        "dirty" => dirty(ep, targets).await,
        m => bail!("race --mode counter|unique|dirty, not {m}"),
    }
}

async fn setup(ep: &Endpoints, stmts: &[String]) -> Result<()> {
    let mut c = connect(Target::RdbPg, ep).await?;
    for s in stmts {
        if let Outcome::Error(e) = q(&mut c, Target::RdbPg, s).await {
            if !s.starts_with("DROP") {
                bail!("{s}: {e}");
            }
        }
    }
    Ok(())
}

async fn counter(ep: &Endpoints, secs: u64, workers: u64, targets: Vec<Target>) -> Result<()> {
    let rows: Vec<String> = (1..=COUNTERS).map(|i| format!("({i}, 0)")).collect();
    setup(
        ep,
        &[
            "DROP TABLE IF EXISTS race_ctr".into(),
            "CREATE TABLE race_ctr (id INT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)".into(),
            format!("INSERT INTO race_ctr VALUES {}", rows.join(", ")),
        ],
    )
    .await?;
    let acked: Arc<Vec<AtomicI64>> = Arc::new((0..=COUNTERS).map(|_| AtomicI64::new(0)).collect());
    let unknown: Arc<Vec<AtomicI64>> = Arc::new((0..=COUNTERS).map(|_| AtomicI64::new(0)).collect());
    let failures = Arc::new(AtomicU64::new(0));
    let refusals = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let deadline = Instant::now() + Duration::from_secs(secs);
    let mut hs = Vec::new();
    for (ti, &t) in targets.iter().enumerate() {
        for w in 0..workers {
            let (ep, acked, unknown, failures, refusals) = (ep.clone(), acked.clone(), unknown.clone(), failures.clone(), refusals.clone());
            hs.push(tokio::spawn(async move {
                let mut rng = Rng::new(ti as u64 * 1000 + w);
                let Ok(mut c) = connect(t, &ep).await else { return };
                while Instant::now() < deadline {
                    let k = rng.range(1, COUNTERS);
                    if rng.chance(30) {
                        // Atomic increment, autocommit.
                        match q(&mut c, t, &format!("UPDATE race_ctr SET n = n + 1 WHERE id = {k}")).await {
                            Outcome::Rows(_) => {
                                acked[k as usize].fetch_add(1, Ordering::Relaxed);
                            }
                            Outcome::Error(e) => {
                                if e.contains("TIMEOUT") || e.contains("closed") {
                                    unknown[k as usize].fetch_add(1, Ordering::Relaxed);
                                }
                                failures.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        continue;
                    }
                    let lock = match t.dialect() {
                        Dialect::Ms => format!("SELECT n FROM race_ctr WITH (UPDLOCK, ROWLOCK) WHERE id = {k}"),
                        _ => format!("SELECT n FROM race_ctr WHERE id = {k} FOR UPDATE"),
                    };
                    if q(&mut c, t, "«begin»").await.is_err() {
                        failures.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    let read = q(&mut c, t, &lock).await;
                    let Some(n) = first_i64(&read) else {
                        if let Outcome::Error(e) = &read {
                            let mut r = refusals.lock().unwrap();
                            if r.len() < 5 {
                                r.push(format!("{}: {}", t.name(), e.lines().next().unwrap_or("")));
                            }
                        }
                        let _ = q(&mut c, t, "«rollback»").await;
                        failures.fetch_add(1, Ordering::Relaxed);
                        continue;
                    };
                    if rng.chance(30) {
                        tokio::time::sleep(Duration::from_millis(rng.range(1, 5) as u64)).await;
                    }
                    if q(&mut c, t, &format!("UPDATE race_ctr SET n = {} WHERE id = {k}", n + 1)).await.is_err() {
                        let _ = q(&mut c, t, "«rollback»").await;
                        failures.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    match q(&mut c, t, "«commit»").await {
                        Outcome::Rows(_) => {
                            acked[k as usize].fetch_add(1, Ordering::Relaxed);
                        }
                        Outcome::Error(_) => {
                            failures.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }));
        }
    }
    for h in hs {
        let _ = h.await;
    }
    let mut c = connect(Target::RdbPg, ep).await?;
    let mut bad = 0;
    for k in 1..=COUNTERS {
        let n = first_i64(&q(&mut c, Target::RdbPg, &format!("SELECT n FROM race_ctr WHERE id = {k}")).await).unwrap_or(-1);
        let a = acked[k as usize].load(Ordering::Relaxed);
        let u = unknown[k as usize].load(Ordering::Relaxed);
        let ok = n >= a && n <= a + u;
        println!("counter {k}: value {n}, acknowledged {a}, unknown {u} {}", if ok { "ok" } else { "<-- VIOLATION" });
        if !ok {
            bad += 1;
        }
    }
    println!("failed/retried attempts: {}", failures.load(Ordering::Relaxed));
    for r in refusals.lock().unwrap().iter() {
        println!("  lock read refused: {r}");
    }
    if bad > 0 {
        bail!("lost or phantom updates");
    }
    Ok(())
}

async fn unique(ep: &Endpoints, workers: u64, targets: Vec<Target>) -> Result<()> {
    const KEYS: i64 = 300;
    setup(
        ep,
        &[
            "DROP TABLE IF EXISTS race_u".into(),
            "CREATE TABLE race_u (id INT NOT NULL PRIMARY KEY, who INT NOT NULL)".into(),
        ],
    )
    .await?;
    let wins: Arc<Vec<AtomicI64>> = Arc::new((0..=KEYS).map(|_| AtomicI64::new(0)).collect());
    let mut hs = Vec::new();
    for (ti, &t) in targets.iter().enumerate() {
        for w in 0..workers {
            let (ep, wins) = (ep.clone(), wins.clone());
            let who = ti as i64 * 100 + w as i64;
            hs.push(tokio::spawn(async move {
                let Ok(mut c) = connect(t, &ep).await else { return };
                for k in 1..=KEYS {
                    if let Outcome::Rows(_) = q(&mut c, t, &format!("INSERT INTO race_u VALUES ({k}, {who})")).await {
                        wins[k as usize].fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
    }
    for h in hs {
        let _ = h.await;
    }
    let mut c = connect(Target::RdbPg, ep).await?;
    let rows = first_i64(&q(&mut c, Target::RdbPg, "SELECT COUNT(*) FROM race_u").await).unwrap_or(-1);
    let distinct = first_i64(&q(&mut c, Target::RdbPg, "SELECT COUNT(DISTINCT id) FROM race_u").await).unwrap_or(-1);
    let multi: Vec<i64> = (1..=KEYS).filter(|k| wins[*k as usize].load(Ordering::Relaxed) != 1).collect();
    println!("unique: {rows} rows, {distinct} distinct keys, keys not won exactly once: {:?}", &multi[..multi.len().min(20)]);
    if rows != KEYS || distinct != KEYS || !multi.is_empty() {
        bail!("unique race violated");
    }
    Ok(())
}

/// `dirty`: each protocol in turn holds an uncommitted change (inside a
/// transaction, then rolled back, then committed) while every protocol reads
/// the row. A reader that sees the uncommitted value is a dirty read; one
/// that misses the committed value after COMMIT is a lost commit.
async fn dirty(ep: &Endpoints, targets: Vec<Target>) -> Result<()> {
    setup(
        ep,
        &[
            "DROP TABLE IF EXISTS race_dirty".into(),
            "CREATE TABLE race_dirty (id INT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)".into(),
            "INSERT INTO race_dirty VALUES (1, 0), (2, 0)".into(),
        ],
    )
    .await?;
    let mut readers = Vec::new();
    for &t in &targets {
        readers.push((t, connect(t, ep).await?));
    }
    let mut bad = 0;
    let mut expected = 0i64;
    for &w in &targets {
        for commit in [false, true] {
            let mut c = connect(w, ep).await?;
            for s in ["«begin»".to_string(), "UPDATE race_dirty SET n = n + 1000 WHERE id = 1".into(), "UPDATE race_dirty SET n = n - 1000 WHERE id = 2".into()] {
                if let Outcome::Error(e) = q(&mut c, w, &s).await {
                    bail!("{} {s}: {e}", w.name());
                }
            }
            // While uncommitted: every reader must see the old values, and
            // the writer its own.
            for (rt, r) in readers.iter_mut() {
                let one = first_i64(&q(r, *rt, "SELECT n FROM race_dirty WHERE id = 1").await);
                let sum = first_i64(&q(r, *rt, "SELECT SUM(n) FROM race_dirty").await);
                if one != Some(expected) || sum != Some(0) {
                    println!("DIRTY READ: {} reads id 1 = {one:?}, sum {sum:?} while {} holds an uncommitted +1000 (expected {expected}, 0)", rt.name(), w.name());
                    bad += 1;
                }
            }
            let own = first_i64(&q(&mut c, w, "SELECT n FROM race_dirty WHERE id = 1").await);
            if own != Some(expected + 1000) {
                println!("OWN WRITE MISSING: {} reads {own:?} inside its transaction, expected {}", w.name(), expected + 1000);
                bad += 1;
            }
            let end = if commit { "«commit»" } else { "«rollback»" };
            if let Outcome::Error(e) = q(&mut c, w, end).await {
                bail!("{} {end}: {e}", w.name());
            }
            if commit {
                expected += 1000;
            }
            for (rt, r) in readers.iter_mut() {
                let one = first_i64(&q(r, *rt, "SELECT n FROM race_dirty WHERE id = 1").await);
                if one != Some(expected) {
                    println!("AFTER {}: {} reads id 1 = {one:?}, expected {expected} ({})", end, rt.name(), w.name());
                    bad += 1;
                }
            }
        }
    }
    println!("dirty: {} writer protocols x (rollback, commit), {} problem(s)", targets.len(), bad);
    if bad > 0 {
        bail!("dirty reads or lost commits");
    }
    Ok(())
}

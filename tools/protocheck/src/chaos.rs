//! Connection abuse on every front end, each scenario followed by a check
//! that the server cleaned up after it:
//!   - a client vanishes holding a row lock: another client must get the row,
//!     and the vanished client's write must be gone;
//!   - a client vanishes after an uncommitted INSERT: the key must be free;
//!   - a client drops mid-answer of a large result;
//!   - raw garbage and half handshakes on every socket;
//!   - a pg cancel of a long statement;
//!   - connect/disconnect churn.
//! At the end, the server's session count must come back to where it started.

use crate::conn::{Conn, Endpoints, Outcome, Target, connect};
use crate::sqlgen::{Rng, Stmt};
use anyhow::{Result, bail};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;

fn st(text: &str) -> Stmt {
    Stmt { head: String::new(), body: text.into(), limit: None, ordered: false, kind: "chaos" }
}

async fn q(c: &mut Conn, t: Target, text: &str, secs: u64) -> Outcome {
    c.query(&st(text).render(t.dialect(), t.suffix()), Duration::from_secs(secs)).await
}

/// Drops a connection without a goodbye message: the socket just closes.
fn vanish(c: Conn) {
    match c {
        Conn::Pg(client, task) => {
            task.abort();
            drop(client);
        }
        other => drop(other),
    }
}

fn first(o: &Outcome) -> Option<String> {
    match o {
        Outcome::Rows(r) => r.first()?.first()?.clone(),
        _ => None,
    }
}

struct Report {
    failures: Vec<String>,
    passes: u64,
}

impl Report {
    fn check(&mut self, ok: bool, what: String) {
        if ok {
            self.passes += 1;
        } else {
            eprintln!("FAIL {what}");
            self.failures.push(what);
        }
    }
}

/// Open sockets of the server process: a session that outlives its client
/// keeps one. (The engine has no pg_stat_activity to ask.)
async fn sessions(_ep: &Endpoints) -> Option<i64> {
    let pid = std::env::var("PCK_SERVER_PID").ok()?;
    let dir = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?;
    Some(
        dir.filter_map(|e| e.ok())
            .filter(|e| std::fs::read_link(e.path()).is_ok_and(|l| l.to_string_lossy().starts_with("socket:")))
            .count() as i64,
    )
}

pub async fn run(ep: &Endpoints, secs: u64, targets: Vec<Target>) -> Result<()> {
    let mut rep = Report { failures: Vec::new(), passes: 0 };
    let mut setup = connect(Target::RdbPg, ep).await?;
    for s in [
        "DROP TABLE IF EXISTS chaos_t",
        "DROP TABLE IF EXISTS chaos_big",
        "CREATE TABLE chaos_t (id INT NOT NULL PRIMARY KEY, v BIGINT NOT NULL)",
        "CREATE TABLE chaos_big (id INT NOT NULL PRIMARY KEY, pad TEXT)",
    ] {
        if let Outcome::Error(e) = q(&mut setup, Target::RdbPg, s, 60).await {
            if !s.starts_with("DROP") {
                bail!("{s}: {e}");
            }
        }
    }
    let rows: Vec<String> = (1..=200).map(|i| format!("({i}, 0)")).collect();
    q(&mut setup, Target::RdbPg, &format!("INSERT INTO chaos_t VALUES {}", rows.join(", ")), 60).await;
    for chunk in 0..20 {
        let rows: Vec<String> = (chunk * 2500 + 1..=chunk * 2500 + 2500).map(|i| format!("({i}, '{}')", "p".repeat(100))).collect();
        q(&mut setup, Target::RdbPg, &format!("INSERT INTO chaos_big VALUES {}", rows.join(", ")), 120).await;
    }
    vanish(setup);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let base_sessions = sessions(ep).await;
    println!("chaos: baseline sessions {base_sessions:?}");

    let mut rng = Rng::new(42);
    let deadline = Instant::now() + Duration::from_secs(secs);
    let mut round = 0u64;
    let mut next_key = 100_000i64;
    while Instant::now() < deadline {
        round += 1;
        let t = *rng.pick(&targets);
        let tn = t.name();
        match rng.below(7) {
            0 => {
                // Lock, then vanish.
                let k = rng.range(1, 200);
                let Ok(mut a) = connect(t, ep).await else { rep.check(false, format!("{tn}: connect")); continue };
                let before = {
                    let mut b = connect(t, ep).await?;
                    let v = first(&q(&mut b, t, &format!("SELECT v FROM chaos_t WHERE id = {k}"), 20).await);
                    vanish(b);
                    v
                };
                let o1 = q(&mut a, t, "«begin»", 20).await;
                let o2 = q(&mut a, t, &format!("UPDATE chaos_t SET v = v + 1 WHERE id = {k}"), 20).await;
                if o1.is_err() || o2.is_err() {
                    rep.check(false, format!("{tn}: begin/update failed: {o1:?} {o2:?}"));
                    vanish(a);
                    continue;
                }
                vanish(a);
                let mut b = connect(t, ep).await?;
                let start = Instant::now();
                let o = q(&mut b, t, &format!("UPDATE chaos_t SET v = v + 100 WHERE id = {k}"), 30).await;
                let waited = start.elapsed();
                rep.check(!o.is_err(), format!("{tn}: row lock of a vanished client blocks others: {o:?}"));
                if waited > Duration::from_secs(5) {
                    eprintln!("note {tn}: waited {waited:?} for a vanished client's lock");
                }
                let after = first(&q(&mut b, t, &format!("SELECT v FROM chaos_t WHERE id = {k}"), 20).await);
                let want = before.as_deref().and_then(|v| v.parse::<i64>().ok()).map(|v| (v + 100).to_string());
                rep.check(after == want, format!("{tn}: vanished client's update survived? before {before:?} after {after:?} want {want:?}"));
                vanish(b);
            }
            1 => {
                // Uncommitted INSERT, then vanish: the key must be free.
                next_key += 1;
                let k = next_key;
                let Ok(mut a) = connect(t, ep).await else { rep.check(false, format!("{tn}: connect")); continue };
                q(&mut a, t, "«begin»", 20).await;
                let o = q(&mut a, t, &format!("INSERT INTO chaos_t VALUES ({k}, 7)"), 20).await;
                rep.check(!o.is_err(), format!("{tn}: insert in txn: {o:?}"));
                vanish(a);
                let mut b = connect(t, ep).await?;
                let n = first(&q(&mut b, t, &format!("SELECT COUNT(*) FROM chaos_t WHERE id = {k}"), 20).await);
                rep.check(n.as_deref() == Some("0"), format!("{tn}: uncommitted insert of a vanished client visible: {n:?}"));
                let o = q(&mut b, t, &format!("INSERT INTO chaos_t VALUES ({k}, 8)"), 30).await;
                rep.check(!o.is_err(), format!("{tn}: key of a vanished client's insert still taken: {o:?}"));
                vanish(b);
            }
            2 => {
                // Drop in the middle of a large answer.
                let Ok(mut a) = connect(t, ep).await else { rep.check(false, format!("{tn}: connect")); continue };
                let ms = rng.range(1, 60) as u64;
                let _ = a.query("SELECT id, pad FROM chaos_big", Duration::from_millis(ms)).await;
                vanish(a);
            }
            3 => {
                // Garbage or a half handshake on a raw socket.
                let path = match t {
                    Target::RdbPg => format!("{}/.s.PGSQL.{}", ep.sock_dir, ep.pg_port),
                    Target::RdbNative => format!("{}/rdb.sock", ep.sock_dir),
                    Target::RdbMy => format!("{}/my.sock", ep.sock_dir),
                    _ => format!("{}/tds.sock", ep.sock_dir),
                };
                let n = rng.range(1, 30);
                let mut socks = Vec::new();
                for _ in 0..n {
                    if let Ok(mut s) = tokio::net::UnixStream::connect(&path).await {
                        let len = rng.below(64) as usize;
                        let junk: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
                        let _ = s.write_all(&junk).await;
                        socks.push(s);
                    }
                }
                tokio::time::sleep(Duration::from_millis(rng.range(0, 300) as u64)).await;
                drop(socks);
            }
            4 => {
                // pg cancel of a long statement.
                if t != Target::RdbPg {
                    continue;
                }
                let (client, conn) = tokio_postgres::Config::new()
                    .host_path(&ep.sock_dir)
                    .port(ep.pg_port)
                    .user(&ep.user)
                    .password(&ep.password)
                    .dbname("postgres")
                    .connect(tokio_postgres::NoTls)
                    .await?;
                let h = tokio::spawn(async move {
                    let _ = conn.await;
                });
                let tok = client.cancel_token();
                let canceller = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    tok.cancel_query(tokio_postgres::NoTls).await
                });
                let start = Instant::now();
                let r = tokio::time::timeout(
                    Duration::from_secs(60),
                    client.simple_query("SELECT pg_sleep(5)"),
                )
                .await;
                let took = start.elapsed();
                let c = canceller.await;
                match r {
                    Ok(Err(e)) => rep.check(
                        e.code().map(|c| c.code()) == Some("57014"),
                        format!("rdb-pg: cancelled statement ended with {:?} (want 57014)", e.as_db_error().map(|d| (d.code().code().to_string(), d.message().to_string()))),
                    ),
                    Ok(Ok(_)) => rep.check(false, format!("rdb-pg: cancel ignored, statement finished in {took:?} (cancel {c:?})")),
                    Err(_) => rep.check(false, "rdb-pg: cancel ignored for 60 s".into()),
                }
                rep.check(took < Duration::from_secs(10), format!("rdb-pg: cancel took {took:?}"));
                let ok = client.simple_query("SELECT 1").await.is_ok();
                rep.check(ok, "rdb-pg: connection unusable after a cancel".into());
                h.abort();
            }
            5 => {
                // Churn.
                for _ in 0..20 {
                    match connect(t, ep).await {
                        Ok(c) => vanish(c),
                        Err(e) => {
                            rep.check(false, format!("{tn}: churn connect: {e}"));
                            break;
                        }
                    }
                }
            }
            _ => {
                // Statement error inside a transaction, then vanish: nothing leaks.
                let Ok(mut a) = connect(t, ep).await else { continue };
                q(&mut a, t, "«begin»", 20).await;
                q(&mut a, t, "UPDATE chaos_t SET v = v + 1 WHERE id = 1", 20).await;
                q(&mut a, t, "INSERT INTO chaos_t VALUES (1, 1)", 20).await; // duplicate key
                vanish(a);
                let mut b = connect(t, ep).await?;
                let o = q(&mut b, t, "UPDATE chaos_t SET v = v + 0 WHERE id = 1", 30).await;
                rep.check(!o.is_err(), format!("{tn}: lock after failed txn of vanished client: {o:?}"));
                vanish(b);
            }
        }
        // The server must still answer every protocol.
        if round % 10 == 0 {
            for &t in &targets {
                match connect(t, ep).await {
                    Ok(mut c) => {
                        let ok = c.alive().await;
                        rep.check(ok, format!("{}: health after round {round}", t.name()));
                        vanish(c);
                    }
                    Err(e) => rep.check(false, format!("{}: connect after round {round}: {e}", t.name())),
                }
            }
        }
    }
    // Sessions must come back to the baseline.
    let start = Instant::now();
    let mut last = None;
    while start.elapsed() < Duration::from_secs(120) {
        last = sessions(ep).await;
        if last.is_some() && last <= base_sessions {
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let took = start.elapsed();
    rep.check(last.is_some() && last <= base_sessions, format!("sessions did not return to baseline {base_sessions:?}: {last:?} after {took:?}"));
    if took > Duration::from_secs(10) {
        eprintln!("note: sessions took {took:?} to return to baseline");
    }
    println!("chaos: {round} rounds, {} checks passed, {} failed", rep.passes, rep.failures.len());
    for f in &rep.failures {
        println!("  FAIL {f}");
    }
    if !rep.failures.is_empty() {
        bail!("chaos failures");
    }
    Ok(())
}

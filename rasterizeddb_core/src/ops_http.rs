//! Liveness, readiness and Prometheus metrics over plain HTTP, for the
//! orchestrator and the pager rather than for clients.
//!
//! Dormant unless `--ops-listen ADDR:PORT` is given: no socket, no task. It
//! answers three paths and nothing else, with a hand-rolled HTTP/1.1
//! responder, as the rest of the server's protocols are hand-rolled; it adds
//! no crate.
//!
//! - `GET /livez`: `200 ok` while the process can answer at all. A liveness
//!   probe that restarts the process on failure should use this one only.
//! - `GET /readyz`: `200` when this node can take writes: it has started and
//!   was not told to stop, every database's log is unpoisoned and, under
//!   strict replication, enough peers are streaming. Otherwise `503` with one
//!   line per reason. A load balancer sending writes here should use this one.
//!   The port opens before the databases do, so a start is seen from outside
//!   (`starting: ...`), and answers to the end of a stop (`stopping: ...`);
//!   in a handover it is left to the new process, whose socket it then is.
//! - `GET /metrics`: Prometheus text format. Counts and states only: never a
//!   statement, a value or a name a client chose other than a database's.
//!
//! What it reads is what `SHOW STATS` and `SHOW REPLICATION STATS` read, so the
//! two never disagree. The listener binds where it is told; put it on a
//! management interface or loopback, since it has no authentication.

use std::fmt::Write as _;
use std::net::SocketAddr;
use rclite::Arc;
use std::sync::{Arc as StdArc, OnceLock};
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::core::database::catalog::DatabaseCatalog;

/// The endpoints of a server that may still be starting ([`open`]).
#[derive(Clone)]
pub struct Ops(StdArc<OnceLock<Served>>);

struct Served {
    catalog: Arc<DatabaseCatalog>,
    /// Not ready before the SQL listeners accept
    /// (`crate::handover::listener_ready`).
    with_listeners: bool,
}

impl Ops {
    /// The databases are open: from here on the answers are about them, and
    /// `/readyz` is 200 once every SQL listener accepts.
    pub fn serves(&self, catalog: Arc<DatabaseCatalog>) {
        let _ = self.0.set(Served { catalog, with_listeners: true });
    }

    /// Why `/readyz` is not 200; empty when it is.
    fn problems(&self, started: Instant) -> Vec<String> {
        // From the stop signal on, `--stop-delay-secs` included.
        if crate::shutdown::leaving() {
            return vec!["stopping: this server was told to stop".to_string()];
        }
        let secs = started.elapsed().as_secs();
        match self.0.get() {
            None => {
                let begun = crate::core::database::OPENS_BEGUN.load(std::sync::atomic::Ordering::Relaxed);
                vec![format!("starting: opening the databases, {begun} begun so far, {secs} s")]
            }
            Some(served) if served.with_listeners && !crate::handover::serves() => {
                vec![format!("starting: the databases are open, the listeners are not yet, {secs} s")]
            }
            Some(served) => readiness(&served.catalog),
        }
    }

    fn metrics(&self, started: Instant) -> String {
        match self.0.get() {
            Some(served) => metrics(&served.catalog, started),
            None => "# HELP rdb_up 1 while the server answers\n# TYPE rdb_up gauge\nrdb_up 0\n".to_string(),
        }
    }
}

/// Starts the listener for databases that are open.
pub async fn spawn(addr: SocketAddr, catalog: Arc<DatabaseCatalog>) -> std::io::Result<()> {
    let ops = open(addr).await?;
    let _ = ops.0.set(Served { catalog, with_listeners: false });
    Ok(())
}

/// Resolves when a new process takes this one's place and its socket: a
/// probe made from then on waits for that one.
async fn left_to_the_next() {
    crate::shutdown::stopping().await;
    if !crate::handover::handing_over() {
        std::future::pending::<()>().await;
    }
}

/// Starts the listener before there is anything to serve: not ready until
/// [`Ops::serves`]. An error only when the address cannot be bound, which
/// the caller reports at start-up rather than running without the probes it
/// was asked for.
pub async fn open(addr: SocketAddr) -> std::io::Result<Ops> {
    let listener = rastcp::bind::tcp(&addr.to_string()).await?;
    let started = Instant::now();
    let ops = Ops(StdArc::new(OnceLock::new()));
    let answers = ops.clone();
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                biased;
                _ = left_to_the_next() => return,
                a = listener.accept() => a,
            };
            let Ok((mut socket, _)) = accepted else {
                continue;
            };
            let answers = answers.clone();
            tokio::spawn(async move {
                // One request per connection, bounded in size and time: a
                // probe never needs more, and a slow client cannot hold a task.
                let mut buf = [0u8; 2048];
                let read = tokio::time::timeout(std::time::Duration::from_secs(5), socket.read(&mut buf)).await;
                let Ok(Ok(n)) = read else {
                    return;
                };
                let request = String::from_utf8_lossy(&buf[..n]);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| {
                        let mut parts = line.split_whitespace();
                        (parts.next() == Some("GET")).then(|| parts.next()).flatten()
                    })
                    .unwrap_or("");
                let (status, content_type, body) = match path.split('?').next().unwrap_or("") {
                    "/livez" | "/healthz" => ("200 OK", "text/plain", "ok\n".to_string()),
                    "/readyz" => {
                        let problems = answers.problems(started);
                        if problems.is_empty() {
                            ("200 OK", "text/plain", "ready\n".to_string())
                        } else {
                            ("503 Service Unavailable", "text/plain", problems.join("\n") + "\n")
                        }
                    }
                    "/metrics" => ("200 OK", "text/plain; version=0.0.4", answers.metrics(started)),
                    _ => ("404 Not Found", "text/plain", "not found\n".to_string()),
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
                     Cache-Control: no-store\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(body.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    Ok(ops)
}

/// Why this node should not be sent writes; empty when it should.
pub fn readiness(catalog: &DatabaseCatalog) -> Vec<String> {
    let mut problems = Vec::new();
    if crate::shutdown::leaving() {
        problems.push("stopping: this server was told to stop".to_string());
    }
    if crate::core::write_floor::disk_is_low() {
        let refusal = crate::core::write_floor::refusal();
        problems.push(refusal.trim_start_matches("53100: ").to_string());
    }
    for name in catalog.names() {
        let Some(database) = catalog.get(&name) else {
            continue;
        };
        for location in crate::core::introspect::durability_locations(&database) {
            if let Some(wal) = crate::core::wal::wal_for(&location) {
                if wal.is_poisoned() {
                    problems.push(format!(
                        "database {name}: the log at {location} is poisoned ({}); commits there are refused until restart",
                        wal.poison_reason().unwrap_or_default()
                    ));
                }
            }
        }
        if database.replication.is_active() {
            if let Err(e) = database.replication.admit_write() {
                problems.push(format!("database {name}: {e}"));
            }
        }
    }
    // A Raft group: a witness never takes writes; under certified
    // replication a halted member, or one with no leader to order its
    // commits, cannot; under leader mode only the serving leader can (so a
    // health check routes writes to the primary of a primary + standby).
    #[cfg(feature = "sharding_raft")]
    if let Some((group, _)) = crate::core::shard::raft_apply::group() {
        let st = group.status();
        if let Some(why) = &st.halted {
            problems.push(format!("raft replica halted: {why}"));
        } else if st.witness {
            problems.push("raft witness: holds no data and takes no writes".to_string());
        } else if crate::core::shard::certified::enabled() {
            if st.leader.is_none() {
                problems.push("certified replication: no Raft leader known; commits wait for an election".to_string());
            }
        } else if !st.serves {
            problems.push(format!(
                "raft follower: writes go to the leader ({})",
                st.leader.map_or("none known yet".to_string(), |l| l.to_string())
            ));
        }
    }
    problems
}

fn metrics(catalog: &DatabaseCatalog, started: Instant) -> String {
    let mut out = String::with_capacity(4096);
    let family = |out: &mut String, name: &str, kind: &str, help: &str| {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} {kind}");
    };
    family(&mut out, "rdb_up", "gauge", "1 while the server answers");
    out.push_str("rdb_up 1\n");
    family(&mut out, "rdb_uptime_seconds", "gauge", "seconds since the metrics listener started");
    let _ = writeln!(out, "rdb_uptime_seconds {}", started.elapsed().as_secs());

    let listing = catalog.listing();
    family(&mut out, "rdb_sessions", "gauge", "open sessions per database");
    for entry in &listing {
        let _ = writeln!(out, "rdb_sessions{{database=\"{}\"}} {}", label(&entry.name), entry.sessions);
    }
    family(&mut out, "rdb_tables", "gauge", "tables per database");
    for entry in &listing {
        let _ = writeln!(out, "rdb_tables{{database=\"{}\"}} {}", label(&entry.name), entry.tables);
    }

    let mut wal_rows = String::new();
    let mut checkpoint_rows = String::new();
    let mut sync_rows = String::new();
    let mut repl_rows = String::new();
    for entry in &listing {
        let Some(database) = catalog.get(&entry.name) else {
            continue;
        };
        let db = label(&entry.name);
        for location in crate::core::introspect::durability_locations(&database) {
            let Some(wal) = crate::core::wal::wal_for(&location) else {
                continue;
            };
            let loc = label(&location);
            let _ = writeln!(
                wal_rows,
                "rdb_wal_poisoned{{database=\"{db}\",location=\"{loc}\"}} {}",
                wal.is_poisoned() as u8
            );
            let sync = wal.sync_stats();
            let _ = writeln!(
                sync_rows,
                "rdb_wal_syncs_total{{database=\"{db}\",location=\"{loc}\"}} {}\n\
                 rdb_wal_sync_seconds_total{{database=\"{db}\",location=\"{loc}\"}} {:.6}\n\
                 rdb_wal_sync_max_seconds{{database=\"{db}\",location=\"{loc}\"}} {:.6}\n\
                 rdb_wal_syncs_slow_total{{database=\"{db}\",location=\"{loc}\"}} {}",
                sync.syncs,
                sync.nanos as f64 / 1e9,
                sync.max_nanos as f64 / 1e9,
                sync.slow,
            );
            let (declined, failed) = wal.checkpoint_counts();
            let _ = writeln!(
                checkpoint_rows,
                "rdb_wal_checkpoints_declined_total{{database=\"{db}\",location=\"{loc}\"}} {declined}\n\
                 rdb_wal_checkpoints_failed_total{{database=\"{db}\",location=\"{loc}\"}} {failed}"
            );
        }
        let replication = &database.replication;
        if replication.is_active() {
            use std::sync::atomic::Ordering::Relaxed;
            let local_seq = replication.local_seq();
            let peers = replication.peers();
            let snapshots: Vec<_> = peers.iter().map(|peer| peer.snapshot(local_seq)).collect();
            let connected = snapshots.iter().filter(|s| s.connected).count();
            let lag = snapshots.iter().map(|s| s.lag).max().unwrap_or(0);
            let stats = replication.stats();
            let _ = writeln!(
                repl_rows,
                "rdb_replication_peers{{database=\"{db}\"}} {}\n\
                 rdb_replication_peers_connected{{database=\"{db}\"}} {connected}\n\
                 rdb_replication_max_lag_records{{database=\"{db}\"}} {lag}\n\
                 rdb_replication_ack_timeouts_total{{database=\"{db}\"}} {}\n\
                 rdb_replication_strict_refusals_total{{database=\"{db}\"}} {}\n\
                 rdb_replication_conflicts_total{{database=\"{db}\"}} {}\n\
                 rdb_replication_failures_total{{database=\"{db}\"}} {}\n\
                 rdb_replication_gaps_total{{database=\"{db}\"}} {}",
                snapshots.len(),
                stats.ack_timeouts.load(Relaxed),
                stats.strict_refusals.load(Relaxed),
                stats.conflicts.load(Relaxed),
                stats.failures.load(Relaxed),
                stats.gaps.load(Relaxed),
            );
        }
    }
    family(&mut out, "rdb_wal_poisoned", "gauge", "1 when a log refuses every commit until restart");
    out.push_str(&wal_rows);
    family(&mut out, "rdb_wal_checkpoints_declined_total", "counter", "checkpoints that declined to cut the log");
    family(&mut out, "rdb_wal_checkpoints_failed_total", "counter", "checkpoints that failed");
    out.push_str(&checkpoint_rows);
    family(&mut out, "rdb_wal_syncs_total", "counter", "log fsyncs timed since start");
    family(&mut out, "rdb_wal_sync_seconds_total", "counter", "time spent in log fsyncs since start");
    family(&mut out, "rdb_wal_sync_max_seconds", "gauge", "the longest log fsync since start");
    family(&mut out, "rdb_wal_syncs_slow_total", "counter", "log fsyncs longer than --slow-sync-warn-ms: a disk failing slowly");
    out.push_str(&sync_rows);
    {
        let (verified, failed) = crate::core::row_checksums::verify_counts();
        family(&mut out, "rdb_rows_checksum_verified_total", "counter", "rows a scan checked against their checksum (--data-checksums-verify)");
        let _ = writeln!(out, "rdb_rows_checksum_verified_total {verified}");
        family(&mut out, "rdb_rows_checksum_failed_total", "counter", "rows a scan refused (XX001) because their bytes no longer match their checksum");
        let _ = writeln!(out, "rdb_rows_checksum_failed_total {failed}");
    }
    family(&mut out, "rdb_vacuum_precise_horizon", "gauge", "1 when reclamation frees versions no live snapshot sees (--vacuum-precise-horizon)");
    let _ = writeln!(out, "rdb_vacuum_precise_horizon {}", crate::core::vacuum::precise_horizon() as u8);
    family(&mut out, "rdb_vacuum_precise_reclaimed_total", "counter", "versions freed that the oldest-snapshot bound alone would have held, each counted once");
    let _ = writeln!(out, "rdb_vacuum_precise_reclaimed_total {}", crate::core::vacuum::precise_freed());
    {
        let (repaired, left) = crate::core::scrub::repair_totals();
        family(&mut out, "rdb_scrub_repaired_rows_total", "counter", "damaged rows rewritten from a peer's copy (--repair-from-peers)");
        let _ = writeln!(out, "rdb_scrub_repaired_rows_total {repaired}");
        family(&mut out, "rdb_scrub_repair_failed_rows_total", "counter", "damaged rows no peer had a matching copy of, or that could not be written");
        let _ = writeln!(out, "rdb_scrub_repair_failed_rows_total {left}");
    }
    {
        let t = crate::core::scrub::totals();
        family(&mut out, "rdb_scrub_passes_total", "counter", "background scrub passes finished");
        let _ = writeln!(out, "rdb_scrub_passes_total {}", t.passes);
        family(&mut out, "rdb_scrub_rows_total", "counter", "rows the scrub has read");
        let _ = writeln!(out, "rdb_scrub_rows_total {}", t.rows);
        family(&mut out, "rdb_scrub_bytes_total", "counter", "bytes the scrub has read");
        let _ = writeln!(out, "rdb_scrub_bytes_total {}", t.bytes);
        family(&mut out, "rdb_scrub_damaged_rows_total", "counter", "rows the scrub found differing from their checksum");
        let _ = writeln!(out, "rdb_scrub_damaged_rows_total {}", t.mismatched);
        family(&mut out, "rdb_scrub_unreadable_rows_total", "counter", "rows the scrub could not read");
        let _ = writeln!(out, "rdb_scrub_unreadable_rows_total {}", t.unreadable);
        family(&mut out, "rdb_scrub_last_ok", "gauge", "1 when the last scrub pass found nothing (1 before any)");
        let _ = writeln!(out, "rdb_scrub_last_ok {}", t.last_ok as u8);
        family(&mut out, "rdb_scrub_last_timestamp_seconds", "gauge", "when the last scrub pass ended, 0 for never");
        let _ = writeln!(out, "rdb_scrub_last_timestamp_seconds {}", t.last_finished);
        family(&mut out, "rdb_scrub_interval_hours", "gauge", "hours between scrub passes, 0 when off");
        let _ = writeln!(out, "rdb_scrub_interval_hours {}", crate::core::scrub::interval_hours());
    }
    {
        let (unsafe_found, caution) = crate::core::storage_check::counts();
        family(&mut out, "rdb_storage_unsafe_findings", "gauge", "storage-check findings at start where an acknowledged commit can be lost");
        let _ = writeln!(out, "rdb_storage_unsafe_findings {unsafe_found}");
        family(&mut out, "rdb_storage_caution_findings", "gauge", "storage-check findings at start worth an operator's look");
        let _ = writeln!(out, "rdb_storage_caution_findings {caution}");
    }
    #[cfg(feature = "s3_backup")]
    {
        use std::sync::atomic::Ordering::Relaxed;
        use crate::core::backup::{VERIFY_FAILED, VERIFY_LAST_AT, VERIFY_LAST_OK, VERIFY_PASSED};
        family(&mut out, "rdb_backup_verify_passed_total", "counter", "VERIFY BACKUP runs that restored and verified");
        let _ = writeln!(out, "rdb_backup_verify_passed_total {}", VERIFY_PASSED.load(Relaxed));
        family(&mut out, "rdb_backup_verify_failed_total", "counter", "VERIFY BACKUP runs that failed");
        let _ = writeln!(out, "rdb_backup_verify_failed_total {}", VERIFY_FAILED.load(Relaxed));
        family(&mut out, "rdb_backup_verify_last_timestamp_seconds", "gauge", "when the last VERIFY BACKUP finished, 0 for never");
        let _ = writeln!(out, "rdb_backup_verify_last_timestamp_seconds {}", VERIFY_LAST_AT.load(Relaxed));
        family(&mut out, "rdb_backup_verify_last_ok", "gauge", "1 when the last VERIFY BACKUP passed");
        let _ = writeln!(out, "rdb_backup_verify_last_ok {}", VERIFY_LAST_OK.load(Relaxed) as u8);
    }
    if !repl_rows.is_empty() {
        family(&mut out, "rdb_replication_max_lag_records", "gauge", "records the furthest-behind peer has yet to take");
        out.push_str(&repl_rows);
    }
    #[cfg(feature = "sharding_raft")]
    if let Some((group, id)) = crate::core::shard::raft_apply::group() {
        let st = group.status();
        family(&mut out, "rdb_raft_leader", "gauge", "1 while this node leads its Raft group and serves");
        let _ = writeln!(out, "rdb_raft_leader {}", st.serves as u8);
        family(&mut out, "rdb_raft_leader_id", "gauge", "the id of the leader this node knows (0: none)");
        let _ = writeln!(out, "rdb_raft_leader_id {}", st.leader.unwrap_or(0));
        family(&mut out, "rdb_raft_node_id", "gauge", "this node's id in its Raft group");
        let _ = writeln!(out, "rdb_raft_node_id {id}");
        family(&mut out, "rdb_raft_witness", "gauge", "1 when this node is a witness (no data)");
        let _ = writeln!(out, "rdb_raft_witness {}", st.witness as u8);
        family(&mut out, "rdb_raft_term", "gauge", "the Raft term (rises with every election)");
        let _ = writeln!(out, "rdb_raft_term {}", st.term);
        family(&mut out, "rdb_raft_commit_index", "gauge", "the log index a majority holds");
        let _ = writeln!(out, "rdb_raft_commit_index {}", st.committed);
        family(&mut out, "rdb_raft_applied_index", "gauge", "the log index applied here");
        let _ = writeln!(out, "rdb_raft_applied_index {}", st.applied);
        family(&mut out, "rdb_raft_snapshot_index", "gauge", "where the log begins (its last compaction or installed snapshot)");
        let _ = writeln!(out, "rdb_raft_snapshot_index {}", st.snapshot_index);
        family(&mut out, "rdb_raft_halted", "gauge", "1 when this node's replica halted");
        let _ = writeln!(out, "rdb_raft_halted {}", st.halted.is_some() as u8);
        family(&mut out, "rdb_raft_lease_ms", "gauge", "what is left of this leader's read lease (0: none, reads ask a quorum)");
        let _ = writeln!(out, "rdb_raft_lease_ms {}", st.lease_ms.unwrap_or(0));
        let relaxed = std::sync::atomic::Ordering::Relaxed;
        family(&mut out, "rdb_raft_lease_reads_total", "counter", "reads served under the lease, asking nobody");
        let _ = writeln!(out, "rdb_raft_lease_reads_total {}", crate::core::shard::raft_apply::LEASE_READS.load(relaxed));
        family(&mut out, "rdb_raft_quorum_reads_total", "counter", "reads that asked the group for a read point (ReadIndex)");
        let _ = writeln!(out, "rdb_raft_quorum_reads_total {}", crate::core::shard::raft_apply::QUORUM_READS.load(relaxed));
    }
    if !crate::profiles::active().is_empty() {
        advisory_samples(&mut out, crate::profiles::advisories());
    }
    if let Some((limit, rss, ended)) = crate::core::memory_guard::stats() {
        family(&mut out, "rdb_memory_limit_bytes", "gauge", "--memory-limit: statements are ended past this resident size");
        let _ = writeln!(out, "rdb_memory_limit_bytes {limit}");
        family(&mut out, "rdb_memory_resident_bytes", "gauge", "the server's resident memory at the guard's last look, without mapped files");
        let _ = writeln!(out, "rdb_memory_resident_bytes {rss}");
        family(&mut out, "rdb_memory_guard_cancels_total", "counter", "statements the memory guard ended");
        let _ = writeln!(out, "rdb_memory_guard_cancels_total {ended}");
    }
    if crate::core::js::built() {
        let js = crate::core::js::worker_stats();
        family(&mut out, "rdb_js_workers", "gauge", "worker processes of JavaScript functions there are now");
        let _ = writeln!(out, "rdb_js_workers {}", js.workers);
        family(&mut out, "rdb_js_calls_total", "counter", "calls of JavaScript functions");
        let _ = writeln!(out, "rdb_js_calls_total {}", crate::core::js::CALLS.load(std::sync::atomic::Ordering::Relaxed));
        family(&mut out, "rdb_js_workers_ended_total", "counter", "JavaScript worker processes ended during a call, by why");
        for (why, ended) in [
            ("time", js.ended_time),
            ("statement", js.ended_statement),
            ("memory", js.ended_memory),
            ("crash", js.ended_crash),
        ] {
            let _ = writeln!(out, "rdb_js_workers_ended_total{{why=\"{why}\"}} {ended}");
        }
    }
    let quotas = crate::core::tenant_quota::usage();
    if !quotas.is_empty() {
        family(&mut out, "rdb_database_quota_bytes", "gauge", "the database's storage limit");
        for q in &quotas {
            let _ = writeln!(out, "rdb_database_quota_bytes{{database=\"{}\"}} {}", label(&q.database), q.limit);
        }
        family(&mut out, "rdb_database_quota_used_bytes", "gauge", "what the limited database holds, less what VACUUM freed for new rows");
        for q in &quotas {
            let _ = writeln!(out, "rdb_database_quota_used_bytes{{database=\"{}\"}} {}", label(&q.database), q.used);
        }
        family(&mut out, "rdb_database_quota_refusals_total", "counter", "writes refused because the database is over its limit");
        for q in &quotas {
            let _ = writeln!(out, "rdb_database_quota_refusals_total{{database=\"{}\"}} {}", label(&q.database), q.refusals);
        }
    }
    if let Some((floor, free, refused)) = crate::core::write_floor::stats() {
        family(&mut out, "rdb_write_floor_bytes", "gauge", "--write-min-free: writes stop below this much free space");
        let _ = writeln!(out, "rdb_write_floor_bytes {floor}");
        family(&mut out, "rdb_write_floor_free_bytes", "gauge", "free bytes on the fullest watched data directory");
        let _ = writeln!(out, "rdb_write_floor_free_bytes {}", if free == u64::MAX { 0 } else { free });
        family(&mut out, "rdb_write_floor_low", "gauge", "1 while writes are refused for lack of disk");
        let _ = writeln!(out, "rdb_write_floor_low {}", crate::core::write_floor::disk_is_low() as u8);
        family(&mut out, "rdb_write_floor_refusals_total", "counter", "writes refused by the write floor");
        let _ = writeln!(out, "rdb_write_floor_refusals_total {refused}");
    }
    {
        // How tables' indexes came to be at open (docs/persistent-indexes.md):
        // a restart after a clean point loads, one after a crash extends the
        // last snapshot, anything else builds from rows.
        use crate::core::index_store::{audit, file_gate, load, seal};
        let counters: [(&str, &str, u64); 9] = [
            ("rdb_index_snapshot_loaded_total", "opens that loaded their indexes from the snapshot", load::loaded_total()),
            ("rdb_index_snapshot_delta_total", "of those, loads after a crash, extended from the rows since", load::delta_total()),
            ("rdb_index_snapshot_built_total", "opens that built their indexes from rows", load::built_total()),
            ("rdb_index_snapshot_load_failed_total", "loads that fell back to a build", load::failed_total()),
            ("rdb_index_snapshot_forfeited_total", "snapshots unlinked before an overwrite in place", file_gate::forfeited_total()),
            ("rdb_index_snapshot_published_total", "snapshots written at a clean point", seal::published_total()),
            ("rdb_index_snapshot_seal_failed_total", "seals that failed", seal::failed_total()),
            ("rdb_index_snapshot_audit_passed_total", "load audits that found the indexes complete", audit::passed_total()),
            ("rdb_index_snapshot_mismatch_total", "audits that found a missing entry and rebuilt", audit::mismatch_total()),
        ];
        for (name, help, v) in counters {
            family(&mut out, name, "counter", help);
            let _ = writeln!(out, "{name} {v}");
        }
    }
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() {
        use crate::core::shard::certified::{DOOMS, FAILED, PASSED};
        use std::sync::atomic::Ordering::Relaxed;
        family(&mut out, "rdb_certified_passed_total", "counter", "this node's commits that passed certification");
        let _ = writeln!(out, "rdb_certified_passed_total {}", PASSED.load(Relaxed));
        family(&mut out, "rdb_certified_failed_total", "counter", "this node's commits that failed certification (40001)");
        let _ = writeln!(out, "rdb_certified_failed_total {}", FAILED.load(Relaxed));
        family(&mut out, "rdb_certified_doomed_total", "counter", "local transactions aborted for a foreign write to the same rows");
        let _ = writeln!(out, "rdb_certified_doomed_total {}", DOOMS.load(Relaxed));
        family(&mut out, "rdb_certified_applied_index", "gauge", "the replication log index applied here");
        let _ = writeln!(out, "rdb_certified_applied_index {}", crate::core::shard::certified::applied());
        if let Some((group, _)) = crate::core::shard::raft_apply::group() {
            let st = group.status();
            family(&mut out, "rdb_certified_commit_index", "gauge", "the replication log index committed by a majority");
            let _ = writeln!(out, "rdb_certified_commit_index {}", st.committed);
            family(&mut out, "rdb_certified_halted", "gauge", "1 when this node's replica halted");
            let _ = writeln!(out, "rdb_certified_halted {}", st.halted.is_some() as u8);
        }
    }
    out
}

/// A Prometheus label value: backslash, quote and newline escaped.
fn label(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// `rdb_profile_advisory{gap=...} 1` per gap a profiled start has that no
/// setting can close, and their count; a separate function so a test can
/// render it without setting the process-wide profile state.
fn advisory_samples(out: &mut String, advisories: &[(&'static str, String)]) {
    let _ = writeln!(
        out,
        "# HELP rdb_profile_advisory 1 for each gap a mission-critical start has that no setting can close (no_backup, no_replica, no_tls, trust_auth, raft_log_unbounded)\n# TYPE rdb_profile_advisory gauge"
    );
    for (code, _) in advisories {
        let _ = writeln!(out, "rdb_profile_advisory{{gap=\"{}\"}} 1", label(code));
    }
    let _ = writeln!(
        out,
        "# HELP rdb_profile_advisories how many such gaps this server started with\n# TYPE rdb_profile_advisories gauge\nrdb_profile_advisories {}",
        advisories.len()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_healthy_server_is_ready_and_its_metrics_parse() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), "postgres").await.unwrap();
        assert!(readiness(&catalog).is_empty(), "{:?}", readiness(&catalog));
        let text = metrics(&catalog, Instant::now());
        assert!(text.contains("\nrdb_up 1\n") || text.starts_with("# HELP rdb_up"), "{text}");
        assert!(text.contains("rdb_sessions{database=\"postgres\"}"), "{text}");
        assert!(text.contains("rdb_wal_poisoned{database=\"postgres\""), "{text}");
        // Every sample line is `name{labels} value` or `name value`.
        for line in text.lines().filter(|l| !l.starts_with('#') && !l.is_empty()) {
            let value = line.rsplit(' ').next().unwrap();
            assert!(value.parse::<f64>().is_ok(), "not a sample: {line}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_listener_answers_the_three_paths_and_nothing_else() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), "postgres").await.unwrap();
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        spawn(addr, catalog).await.unwrap();
        let get = |path: &'static str| async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes()).await.unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).await.unwrap();
            out
        };
        assert!(get("/livez").await.starts_with("HTTP/1.1 200"));
        assert!(get("/readyz").await.starts_with("HTTP/1.1 200"));
        let m = get("/metrics").await;
        assert!(m.starts_with("HTTP/1.1 200") && m.contains("rdb_up 1"), "{m}");
        assert!(get("/nope").await.starts_with("HTTP/1.1 404"));
    }

    /// The port answers before the databases are open: alive, not ready, and
    /// why; still not ready once they are, until the listeners accept, which
    /// no listener of a test process ever says.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_starting_server_is_alive_and_not_ready() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        let ops = open(addr).await.unwrap();
        let get = |path: &'static str| async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes()).await.unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).await.unwrap();
            out
        };
        assert!(get("/livez").await.starts_with("HTTP/1.1 200"));
        let ready = get("/readyz").await;
        assert!(ready.starts_with("HTTP/1.1 503") && ready.contains("starting: opening the databases"), "{ready}");
        assert_eq!(ready.split("\r\n\r\n").nth(1).unwrap().lines().count(), 1, "{ready}");
        let m = get("/metrics").await;
        assert!(m.starts_with("HTTP/1.1 200") && m.contains("\nrdb_up 0\n"), "{m}");

        let dir = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), "postgres").await.unwrap();
        ops.serves(catalog);
        let ready = get("/readyz").await;
        assert!(ready.starts_with("HTTP/1.1 503") && ready.contains("listeners are not yet"), "{ready}");
        assert!(get("/metrics").await.contains("\nrdb_up 1\n"));
    }

    #[test]
    fn profile_gaps_are_one_sample_each() {
        let mut out = String::new();
        advisory_samples(&mut out, &[("no_backup", "x".into()), ("no_replica", "y".into())]);
        assert!(out.contains("rdb_profile_advisory{gap=\"no_backup\"} 1\n"), "{out}");
        assert!(out.contains("rdb_profile_advisory{gap=\"no_replica\"} 1\n"), "{out}");
        assert!(out.contains("\nrdb_profile_advisories 2\n"), "{out}");
        let mut none = String::new();
        advisory_samples(&mut none, &[]);
        assert!(none.contains("\nrdb_profile_advisories 0\n") && !none.contains("gap="), "{none}");
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }
}

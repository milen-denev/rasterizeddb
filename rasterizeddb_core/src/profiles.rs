//! Server profiles: named sets of start-up settings, each a deliberate trade.
//!
//! `--profile NAME[,NAME…]` (or `--mission-critical`) fills every setting a
//! profile names that the operator did not give. Profiles combine: two that
//! set the same flag to different values refuse to start together, and a
//! *hard* setting (one a profile cannot keep its promise without, such as
//! synchronous commit under `mission-critical`) also refuses an explicit flag
//! that contradicts it. Every other explicit flag wins over a profile.
//!
//! This registry is the one description of them: `--list-profiles [--json]`,
//! `SHOW PROFILES` and the hosted portal all render it, so the text an
//! operator reads is the text the server applies.

use std::sync::OnceLock;

/// One setting a profile makes.
#[derive(Debug, Clone, Copy)]
pub struct Setting {
    /// The command-line flag, without `--`.
    pub flag: &'static str,
    /// The value it is given. `majority` for `replication-mode` is resolved
    /// at start-up from the number of peers.
    pub value: &'static str,
    /// Why the profile wants it.
    pub why: &'static str,
    /// Whether an explicit flag that contradicts it is refused rather than
    /// winning.
    pub hard: bool,
}

/// A named profile.
#[derive(Debug, Clone, Copy)]
pub struct Profile {
    pub name: &'static str,
    pub title: &'static str,
    /// What it is for, in a sentence or two.
    pub summary: &'static str,
    /// What it costs.
    pub tradeoff: &'static str,
    pub settings: &'static [Setting],
}

const fn s(flag: &'static str, value: &'static str, why: &'static str) -> Setting {
    Setting { flag, value, why, hard: false }
}

const fn hard(flag: &'static str, value: &'static str, why: &'static str) -> Setting {
    Setting { flag, value, why, hard: true }
}

/// Every profile, in the order they are listed.
pub const PROFILES: &[Profile] = &[
    Profile {
        name: "mission-critical",
        title: "Mission-critical",
        summary: "No silent loss and no silent wrong answer: every best effort becomes a guarantee or a \
                  loud failure. For data whose loss or corruption would be unacceptable. Everything this \
                  server offers for that is on.",
        tradeoff: "One log fsync per commit; with replication, a commit waits for a majority and writes \
                   stop on a node that cannot reach enough peers; runaway statements, abandoned \
                   transactions and idle sessions are cut off; every new table keeps row checksums; a \
                   daily backup restore costs a snapshot's download; writes stop while the data disk has \
                   under 1 GiB free; past 90% of memory the statement holding the most is ended; every row a \
                   query reads is read once more and checked against its checksum; a daily scrub reads \
                   every row back at up to 32 MiB/s; each live snapshot is copied so reclamation can ask it what it sees; a damaged row is fetched from a peer; the start refuses a memory file system or a mount \
                   without write barriers.",
        settings: &[
            hard("synchronous-commit", "on", "an acknowledged commit survives a power loss"),
            hard("wal-truncate-damaged", "off", "a damaged log refuses to open instead of dropping committed history"),
            hard("raft-fsync", "on", "a replication entry is on this node's disk before it acknowledges it (Raft modes)"),
            s("raft-reads", "lease", "a Raft leader serves a read only while a quorum has promised to elect nobody else"),
            s("replication-mode", "majority", "with peers, a commit waits for a majority of the cluster (quorum of half the peers, rounded up)"),
            s("replication-strict", "on", "a commit its peers miss fails (08007) and an isolated node refuses writes (25006)"),
            s("replication-ack-timeout-ms", "2000", "a commit gives up on a slow majority in 2 s and says so (08007)"),
            s("statement-timeout-ms", "30000", "a runaway statement fails instead of holding locks and memory"),
            s("idle-in-transaction-session-timeout", "60000", "an abandoned transaction does not hold its locks for ever"),
            s("idle-session-timeout", "1800000", "a connection idle for 30 minutes is closed"),
            s("data-checksums", "on", "new tables keep a CRC of every row, so damage on disk is found by rdb_verify, VACUUM FULL and VERIFY BACKUP"),
            s("s3-verify-hours", "24", "the backup is restored and read back every day (with S3 backups)"),
            s("data-checksums-verify", "on", "a query that reads a row whose bytes no longer match its checksum fails with XX001 instead of serving it"),
            s("vacuum-precise-horizon", "on", "a long transaction holds back only the versions it can still see, so a report left open does not let the tables grow without bound"),
            s("scrub-interval-hours", "24", "every row is read back daily at up to 32 MiB/s and checked against its checksum, so a damaged or unreadable row is found while a backup still holds it"),
            s("repair-from-peers", "on", "with replication, a row the scrub finds damaged is rewritten from a peer's copy that matches its checksum"),
            s("storage-check", "refuse", "the start refuses data on a memory file system or with write barriers off, where an acknowledged commit can be lost"),
            s("write-min-free", "1GiB", "writes stop with 53100 while the data disk has under 1 GiB free, so the log and the statements that free space never meet a full disk"),
            s("memory-limit", "90%", "past 90% of memory the statement holding the most fails with 53200, then the rest, before the kernel's out-of-memory killer ends the server"),
            s("log-level", "warn", "warnings reach the log"),
            s("log-statement-values", "off", "a failed statement is logged with its literals blanked: the log never holds the data"),
            s("query-stats", "on", "pg_stat_statements and SHOW QUERY STATS show what runs, for audit and tuning"),
            s("ops-listen", "127.0.0.1:9187", "/livez, /readyz and /metrics for a monitor on this host (loopback only)"),
        ],
    },
    Profile {
        name: "high-availability",
        title: "High availability",
        summary: "A replicated cluster that keeps writing through the loss of a minority of its nodes, \
                  with every acknowledged commit on a majority.",
        tradeoff: "A round trip to the nearest majority on every commit; the minority side of a \
                   partition stops taking writes. Needs `--peer`s: with none it changes nothing.",
        settings: &[
            s("replication-mode", "majority", "a commit waits for a majority of the cluster (quorum of half the peers, rounded up)"),
            s("replication-strict", "on", "the minority side of a partition refuses writes instead of forking history"),
            s("replication-ack-timeout-ms", "2000", "a commit gives up on a slow majority in 2 s and says so (08007)"),
            hard("synchronous-commit", "on", "a commit acknowledged by the majority is also on this node's disk"),
        ],
    },
    Profile {
        name: "multi-primary",
        title: "Multi-primary (certified)",
        summary: "Every node of a Raft cluster takes writes, and none can silently diverge: a transaction \
                  that overlaps one committed concurrently on another node fails with 40001 before its \
                  client hears it committed. Needs --raft-id, --raft-listen, --raft-peer and certificates.",
        tradeoff: "Every commit waits for a round trip to the Raft leader and a majority; concurrent writers \
                   of the same rows retry on 40001; only tables with a primary key or unique column can be \
                   written; sequences hand out interleaved values per node (gaps, never duplicates).",
        settings: &[
            hard("raft-mode", "certified", "the Raft group orders every commit and certifies it on every node"),
            hard("synchronous-commit", "on", "a certified commit is also on this node's disk"),
            s("statement-timeout-ms", "30000", "a runaway statement cannot hold rows others are waiting to certify"),
            s("idle-in-transaction-session-timeout", "60000", "an abandoned transaction does not hold rows a foreign write needs"),
        ],
    },
    Profile {
        name: "throughput",
        title: "Throughput",
        summary: "The most writes per second a node can take, for data that can be rebuilt or replayed \
                  (caches, staging, event ingestion).",
        tradeoff: "An operating-system crash or power loss can lose the last 200 ms of acknowledged \
                   commits (never part of one, and never corruption). A process crash loses nothing.",
        settings: &[
            hard("synchronous-commit", "off", "commits return before the log's fsync; the writer flushes every 200 ms"),
            s("wal-writer-delay-ms", "200", "the most an OS crash can lose"),
            s("replication-mode", "async", "a commit does not wait for peers"),
        ],
    },
    Profile {
        name: "analytics",
        title: "Analytics",
        summary: "Long reports and exploratory queries: no statement deadline, generous transaction \
                  idling, statement statistics on.",
        tradeoff: "A runaway query runs until cancelled; keep it off nodes that serve latency-sensitive \
                   traffic.",
        settings: &[
            s("statement-timeout-ms", "0", "reports may run as long as they need"),
            s("idle-in-transaction-session-timeout", "600000", "a notebook may hold a transaction open for ten minutes"),
            s("query-stats", "on", "pg_stat_statements and SHOW QUERY STATS have data"),
        ],
    },
    Profile {
        name: "hosted",
        title: "Hosted / multi-tenant",
        summary: "A server run for someone else: the operator's log keeps no customer values, and no \
                  session can hold resources indefinitely.",
        tradeoff: "Failed statements are logged with their literals blanked, which makes some \
                   debugging harder; idle sessions are closed after 30 minutes.",
        settings: &[
            s("log-statement-values", "off", "the operator's log never holds a customer's values"),
            s("statement-timeout-ms", "60000", "one tenant's runaway query cannot hold the node"),
            s("idle-in-transaction-session-timeout", "60000", "an abandoned transaction releases its locks"),
            s("idle-session-timeout", "1800000", "idle connections are closed after 30 minutes"),
            hard("synchronous-commit", "on", "a customer's acknowledged commit survives a power loss"),
        ],
    },
    Profile {
        name: "development",
        title: "Development",
        summary: "A local or CI server: the log says what happened, statement statistics are on, and \
                  nothing is cut off.",
        tradeoff: "The log is verbose and keeps statement values; not for production.",
        settings: &[
            s("log-level", "info", "the log says what the server did"),
            s("query-stats", "on", "statement statistics for tuning"),
            s("log-statement-values", "on", "failed statements are logged whole"),
        ],
    },
];

/// The profile named `name` (case and `_`/`-` insensitive).
pub fn find(name: &str) -> Option<&'static Profile> {
    let wanted = name.trim().to_ascii_lowercase().replace('_', "-");
    PROFILES.iter().find(|p| p.name == wanted)
}

/// The settings of `names` combined, each with the profile that set it; an
/// error naming the two profiles when they disagree on a flag, or naming an
/// unknown profile.
pub fn combine(names: &[&str]) -> Result<Vec<(&'static Profile, Setting)>, String> {
    let mut out: Vec<(&'static Profile, Setting)> = Vec::new();
    for name in names {
        let Some(profile) = find(name) else {
            return Err(format!(
                "unknown profile \"{}\"; expected one of: {}",
                name.trim(),
                PROFILES.iter().map(|p| p.name).collect::<Vec<_>>().join(", ")
            ));
        };
        for setting in profile.settings {
            match out.iter_mut().find(|(_, s)| s.flag == setting.flag) {
                // Two limits on the same thing: the stricter one serves both
                // profiles. "No limit" (0) against a limit is a real
                // disagreement.
                Some((_, existing))
                    if setting.flag.contains("timeout")
                        && existing.value != setting.value
                        && stricter(existing.value, setting.value).is_some() =>
                {
                    existing.value = stricter(existing.value, setting.value).unwrap_or(existing.value);
                    existing.hard |= setting.hard;
                }
                Some((other, existing)) if existing.value != setting.value => {
                    return Err(format!(
                        "profiles {} and {} disagree on --{} ({} vs {})",
                        other.name, profile.name, setting.flag, existing.value, setting.value
                    ));
                }
                Some((_, existing)) => existing.hard |= setting.hard,
                None => out.push((profile, *setting)),
            }
        }
    }
    Ok(out)
}

/// The smaller of two non-zero limits; `None` when either is 0 (none).
fn stricter(a: &'static str, b: &'static str) -> Option<&'static str> {
    let (x, y) = (a.parse::<u64>().ok()?, b.parse::<u64>().ok()?);
    (x != 0 && y != 0).then_some(if x <= y { a } else { b })
}

/// The profiles this server started with, for `SHOW PROFILES`.
static ACTIVE: OnceLock<Vec<&'static str>> = OnceLock::new();

pub fn set_active(names: Vec<&'static str>) {
    let _ = ACTIVE.set(names);
}

pub fn active() -> &'static [&'static str] {
    ACTIVE.get().map(Vec::as_slice).unwrap_or(&[])
}

/// What a mission-critical start was missing that no setting can give it
/// (`main.rs` `profile_advisories`): a short code for a metric label, and
/// the warning printed at start.
static ADVISORIES: OnceLock<Vec<(&'static str, String)>> = OnceLock::new();

pub fn set_advisories(advisories: Vec<(&'static str, String)>) {
    let _ = ADVISORIES.set(advisories);
}

pub fn advisories() -> &'static [(&'static str, String)] {
    ADVISORIES.get().map(Vec::as_slice).unwrap_or(&[])
}

/// The registry as JSON, for `--list-profiles --json` and the portal.
pub fn to_json() -> String {
    let profiles: Vec<serde_json::Value> = PROFILES
        .iter()
        .map(|p| {
            serde_json::json!({
                "name": p.name,
                "title": p.title,
                "summary": p.summary,
                "tradeoff": p.tradeoff,
                "settings": p.settings.iter().map(|s| serde_json::json!({
                    "flag": format!("--{}", s.flag),
                    "value": s.value,
                    "why": s.why,
                    "hard": s.hard,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    serde_json::to_string_pretty(&serde_json::json!({ "profiles": profiles })).unwrap_or_default()
}

/// The registry as text, for `--list-profiles`.
pub fn to_text() -> String {
    let mut out = String::new();
    for p in PROFILES {
        out.push_str(&format!("{} ({})\n  {}\n  Trade-off: {}\n", p.name, p.title, p.summary, p.tradeoff));
        for s in p.settings {
            out.push_str(&format!(
                "    --{} {}{}  {}\n",
                s.flag,
                s.value,
                if s.hard { " (required)" } else { "" },
                s.why
            ));
        }
        out.push('\n');
    }
    out.push_str("Combine with commas: --profile hosted,mission-critical. A flag given explicitly wins,\n\
                  except against a (required) setting, which refuses to start.\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_profile_is_found_by_its_name_and_its_spelling_variants() {
        for p in PROFILES {
            assert_eq!(find(p.name).map(|f| f.name), Some(p.name));
            assert_eq!(find(&p.name.to_uppercase().replace('-', "_")).map(|f| f.name), Some(p.name));
        }
        assert!(find("nope").is_none());
    }

    #[test]
    fn compatible_profiles_combine_and_conflicting_ones_refuse() {
        let merged = combine(&["hosted", "mission-critical"]).unwrap();
        let sc: Vec<_> = merged.iter().filter(|(_, s)| s.flag == "synchronous-commit").collect();
        assert_eq!(sc.len(), 1, "a flag set by both appears once");
        let timeout = merged.iter().find(|(_, s)| s.flag == "statement-timeout-ms").unwrap();
        assert_eq!(timeout.1.value, "30000", "two limits combine to the stricter");
        let err = combine(&["mission-critical", "throughput"]).unwrap_err();
        assert!(err.contains("synchronous-commit"), "{err}");
        let err = combine(&["analytics", "hosted"]).unwrap_err();
        assert!(err.contains("statement-timeout-ms"), "{err}");
        assert!(combine(&["mission-critical", "nope"]).unwrap_err().contains("unknown profile"));
    }

    #[test]
    fn the_listing_names_every_profile() {
        let json = to_json();
        let text = to_text();
        for p in PROFILES {
            assert!(json.contains(&format!("\"name\": \"{}\"", p.name)), "{json}");
            assert!(text.contains(p.name));
        }
        serde_json::from_str::<serde_json::Value>(&json).unwrap();
    }
}

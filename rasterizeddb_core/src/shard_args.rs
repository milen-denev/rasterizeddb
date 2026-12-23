//! Flags that start a node as a shard (sharding-plan.md B1a.1).
//!
//! Present in every build, so a build without the `sharding` feature refuses
//! `--role` with the reason instead of ignoring it and serving every range.

#[derive(clap::Args, Debug, Clone, Default)]
pub struct ShardArgs {
    /// `shard`: serve only the level-0 ranges the cluster map gives
    /// `--shard-id`, refusing reads and writes anywhere else (RDB02). The
    /// gateway is its own binary, `rasterizeddb_gateway`, not a role.
    #[arg(long = "role", value_name = "ROLE")]
    pub role: Option<String>,

    /// The cluster map, text or binary form (`rdb-shard init` writes one).
    #[arg(long = "cluster-map", value_name = "FILE")]
    pub cluster_map: Option<std::path::PathBuf>,

    /// This shard's id in the cluster map.
    #[arg(long = "shard-id", value_name = "N")]
    pub shard_id: Option<u32>,

    /// When given, the cluster map must name this cluster (32 hex digits).
    #[arg(long = "cluster-id", value_name = "HEX")]
    pub cluster_id: Option<String>,

    /// Where the gateways reach this shard (rshard over rastcp/2, mTLS
    /// only), `ADDR:PORT`. Closed unless given.
    #[arg(long = "shard-listen", value_name = "ADDR:PORT")]
    pub shard_listen: Option<String>,

    /// The certificate chain the rshard listener presents (PEM).
    #[arg(long = "shard-cert", value_name = "PEM")]
    pub shard_cert: Option<String>,

    /// Its private key (PEM).
    #[arg(long = "shard-key", value_name = "PEM")]
    pub shard_key: Option<String>,

    /// A CA every gateway's certificate is signed by.
    #[arg(long = "gateway-ca", value_name = "PEM")]
    pub gateway_ca: Option<String>,

    /// The authority's public key, as `rdb-shard keygen` prints it: maps
    /// must carry its signature (`<map>.sig`, `SHARD MAP INSTALL …
    /// SIGNATURE`). ML-DSA-65 (3904 hex digits), or Ed25519 (64) for a key
    /// made before; hex, or the path of a file holding it.
    #[arg(long = "authority-key", value_name = "HEX|FILE")]
    pub authority_key: Option<String>,

    /// The CA the other shards' certificates are signed by, for coordinating
    /// keyless aggregates across shards; `--gateway-ca` when not given.
    #[arg(long = "peer-ca", value_name = "PEM")]
    pub peer_ca: Option<String>,
    /// Compress this shard's links to the other shards (a coordinator's
    /// parts): `off` (the default), `zstd` or `zstd:LEVEL`. Gateways ask for
    /// compression on their own links (`shard_compression`).
    #[arg(long = "shard-peer-compression", value_name = "off|zstd[:LEVEL]", default_value = "off")]
    pub shard_peer_compression: String,

    /// This replica's id in its shard's Raft group (sharding-plan.md B3;
    /// a build with `sharding_raft`). Unique within the group, non-zero.
    #[arg(long = "raft-id", value_name = "N")]
    pub raft_id: Option<u64>,

    /// Where the group's other replicas reach this one, `ADDR:PORT`.
    #[arg(long = "raft-listen", value_name = "ADDR:PORT")]
    pub raft_listen: Option<String>,

    /// Another replica of the group, `ID=ADDR:PORT`; repeatable. The group's
    /// first configuration is this replica and every peer named, all voters.
    #[arg(long = "raft-peer", value_name = "ID=ADDR")]
    pub raft_peer: Vec<String>,

    /// Join a running group as a learner: its members, `ID=ADDR:PORT`,
    /// repeatable, in place of `--raft-peer`. The data directory starts
    /// empty and takes the group's data by a snapshot once the leader was
    /// told `SHARD MEMBER ADD`; `SHARD MEMBER PROMOTE` then makes this
    /// replica a voter. Keep the flag at later starts.
    #[arg(long = "raft-join", value_name = "ID=ADDR")]
    pub raft_join: Vec<String>,

    /// With `--raft-join`: the group is another shard's, which this node
    /// copies in order to become the new shard `--shard-id`. At the source's
    /// `SHARD SPLIT` it leaves the group and starts again as a group of its
    /// own (`rdb-shard split --clone`).
    #[arg(long = "raft-clone")]
    pub raft_clone: bool,

    /// What the Raft group is for: `leader` (a shard's group: only the
    /// leader serves; the default) or `certified` (multi-primary: every
    /// member takes writes, and overlapping concurrent ones fail with 40001;
    /// docs/certified-replication.md). `certified` needs no `--role shard`.
    #[arg(long = "raft-mode", value_name = "leader|certified", default_value = "leader")]
    pub raft_mode: String,

    /// Certified mode: how many classes sequences are cut into, one per node
    /// at most (each node hands out every `N`th value). At least the number
    /// of members, and fixed for the life of the cluster.
    #[arg(long = "raft-seq-stride", value_name = "N", default_value_t = 16)]
    pub raft_seq_stride: u64,

    /// Certified mode: how long a COMMIT waits for a leader while the group
    /// has none (one stops, the next is not elected yet) before it fails
    /// with `40001`. A commit that was sent to a leader is never sent again:
    /// one whose leader fails is reported as `08007`, as before. 0: no wait.
    #[arg(long = "raft-leader-wait-ms", value_name = "MS", default_value_t = 5_000)]
    pub raft_leader_wait_ms: u64,

    /// Whether the Raft log is synced before this node acknowledges an entry
    /// (default on). Off is faster on a slow disk; an acknowledged commit is
    /// then lost only if a majority of the nodes lose power at once.
    #[arg(long = "raft-fsync", value_name = "on|off", default_value = "on")]
    pub raft_fsync: String,

    /// How the group's leader makes sure it still leads before it serves a
    /// read: `lease` (the default: a quorum has promised to elect nobody
    /// else for the moment, so nothing is asked per read; without a lease,
    /// as `quorum`), `quorum` (every read asks a quorum, one round trip) or
    /// `leader` (not at all: a leader cut off from its group may serve
    /// reads that miss newer commits for about a second).
    #[arg(long = "raft-reads", value_name = "lease|quorum|leader", default_value = "lease")]
    pub raft_reads: String,

    /// How far any member's clock may run fast or slow, in percent, for
    /// `--raft-reads lease` to be safe. A larger bound shortens the lease.
    /// Every member must be given the same.
    #[arg(long = "raft-clock-drift", value_name = "PERCENT", default_value_t = 5)]
    pub raft_clock_drift: u64,

    /// Whether every commit is stamped with a hybrid logical clock, which a
    /// gateway needs for reads across shards at one timestamp
    /// (`consistent_fanout_mode = "hlc"`). `auto` (the default): on for a
    /// shard without a Raft group. In a group it is turned on by hand, once
    /// every member runs a build that knows it: the stamps travel in log
    /// entries an older build halts on.
    #[arg(long = "commit-timestamps", value_name = "auto|on|off", default_value = "auto")]
    pub commit_timestamps: String,

    /// Raft log entries kept behind a compaction point; the log is cut once
    /// it holds twice this many. A follower further behind than what is
    /// kept catches up from a snapshot of the leader's data, fetched over
    /// the group's link. 0 never cuts the log (it then grows for ever, and
    /// a new or rebuilt member replays it from the start).
    #[arg(long = "raft-log-keep", value_name = "N", default_value_t = 50_000)]
    pub raft_log_keep: u64,

    /// A member of the group that votes and keeps the log but holds no data
    /// (this replica's id or a peer's); repeatable. It breaks the tie between
    /// two data nodes in a third place: it leads only to bring a data node
    /// up to date and hands over, and serves no sessions. Every member must
    /// be given the same list. Data nodes must stay a majority.
    #[arg(long = "raft-witness", value_name = "ID")]
    pub raft_witness: Vec<u64>,

    /// The data member that leads whenever it is up and caught up: a leader
    /// elsewhere hands leadership back to it after it recovers (the primary
    /// of a primary + standby pair). Every member must be given the same.
    #[arg(long = "raft-preferred-leader", value_name = "ID")]
    pub raft_preferred_leader: Option<u64>,

    /// A gateway certificate's SHA-256 fingerprint; repeatable.
    #[arg(long = "gateway-pin", value_name = "SHA256")]
    pub gateway_pin: Vec<String>,
}

impl ShardArgs {
    /// `--commit-timestamps`, checked: whether commits are stamped here.
    #[cfg(feature = "sharding")]
    pub fn stamps_commits(&self) -> Result<bool, String> {
        let shard = self.role.as_deref() == Some("shard");
        match self.commit_timestamps.to_ascii_lowercase().as_str() {
            "auto" => Ok(shard && self.raft_id.is_none()),
            "on" if !shard => Err("--commit-timestamps on needs --role shard".to_string()),
            "on" if self.raft_mode == "certified" => Err("--commit-timestamps on: certified members have no one clock to stamp by".to_string()),
            "on" => Ok(true),
            "off" => Ok(false),
            other => Err(format!("--commit-timestamps {other}: write auto, on or off")),
        }
    }

    /// `--raft-reads` and `--raft-clock-drift`, checked: the read mode and,
    /// for a lease, its timing.
    #[cfg(feature = "sharding_raft")]
    pub fn raft_reads(
        &self,
    ) -> Result<(rasterizeddb_core::core::shard::raft_apply::ReadMode, Option<rasterizeddb_raft::LeaseTiming>), String> {
        use rasterizeddb_core::core::shard::raft_apply::ReadMode;
        if self.raft_clock_drift > 40 {
            return Err(format!("--raft-clock-drift {}: write a percentage up to 40", self.raft_clock_drift));
        }
        match self.raft_reads.to_ascii_lowercase().as_str() {
            "lease" => Ok((
                ReadMode::Lease,
                Some(rasterizeddb_raft::LeaseTiming { drift_permille: self.raft_clock_drift * 10, ..Default::default() }),
            )),
            "quorum" => Ok((ReadMode::Quorum, None)),
            "leader" => Ok((ReadMode::Leader, None)),
            other => Err(format!("--raft-reads {other}: write lease, quorum or leader")),
        }
    }

    /// True when any shard flag was given.
    fn given(&self) -> bool {
        self.role.is_some()
            || self.cluster_map.is_some()
            || self.shard_id.is_some()
            || self.cluster_id.is_some()
            || self.shard_listen.is_some()
    }

    /// Starts this node as a shard when `--role shard` was given; `Ok(None)`
    /// when no shard flag was. `location` is the data directory (`None` when
    /// the database is in memory, which a shard cannot be).
    #[cfg(feature = "sharding")]
    pub fn start(
        &self,
        location: Option<&str>,
    ) -> Result<Option<rasterizeddb_core::core::shard::start::ShardStarted>, String> {
        use rasterizeddb_core::core::shard::start::{ShardConfig, start};
        if !self.given() {
            return Ok(None);
        }
        match self.role.as_deref() {
            Some("shard") => {}
            Some(other) => return Err(format!("--role {other}: the only role is `shard`")),
            None => return Err("--cluster-map, --shard-id and --cluster-id need --role shard".to_string()),
        }
        let map_file = self.cluster_map.clone().ok_or("--role shard needs --cluster-map")?;
        let shard_id = self.shard_id.ok_or("--role shard needs --shard-id")?;
        let data_dir = location.ok_or("--role shard needs a data directory; it cannot run in memory")?;
        let cluster_id = match &self.cluster_id {
            None => None,
            Some(h) => Some(
                u128::from_str_radix(h.trim_start_matches("0x"), 16)
                    .map_err(|_| format!("--cluster-id {h}: not a hex cluster id"))?,
            ),
        };
        let authority_key = self
            .authority_key
            .as_deref()
            .map(rasterizeddb_core::core::shard::signing::parse_key)
            .transpose()
            .map_err(|e| format!("--authority-key: {e}"))?;
        start(&ShardConfig {
            data_dir: data_dir.into(),
            map_file,
            shard_id,
            cluster_id,
            authority_key,
        })
        .map(Some)
    }

    /// The rshard listener's configuration when `--shard-listen` was given.
    #[cfg(feature = "sharding")]
    pub fn listener(&self) -> Result<Option<rasterizeddb_core::core::shard::rshard::RshardConfig>, String> {
        let Some(listen) = &self.shard_listen else {
            return Ok(None);
        };
        if self.role.as_deref() != Some("shard") {
            return Err("--shard-listen needs --role shard".to_string());
        }
        let (addr, port) = listen
            .rsplit_once(':')
            .and_then(|(a, p)| p.parse::<u16>().ok().map(|p| (a.trim_matches(['[', ']']).to_string(), p)))
            .ok_or_else(|| format!("--shard-listen {listen}: write ADDR:PORT"))?;
        Ok(Some(rasterizeddb_core::core::shard::rshard::RshardConfig {
            addr,
            port,
            cert: self.shard_cert.clone().ok_or("--shard-listen needs --shard-cert")?,
            key: self.shard_key.clone().ok_or("--shard-listen needs --shard-key")?,
            gateway_ca: self.gateway_ca.clone(),
            gateway_pins: self.gateway_pin.clone(),
            peer_ca: self.peer_ca.clone(),
            peer_compression: rasterizeddb_core::core::shard::rshard::parse_compression(&self.shard_peer_compression)
                .map_err(|e| format!("--shard-peer-compression: {e}"))?,
        }))
    }

    /// The Raft group's configuration when `--raft-id` was given.
    #[cfg(feature = "sharding_raft")]
    pub fn raft(&self) -> Result<Option<(u64, rasterizeddb_core::core::shard::raft_net::RaftNet)>, String> {
        let Some(id) = self.raft_id else {
            if self.raft_listen.is_some() || !self.raft_peer.is_empty() || !self.raft_join.is_empty() {
                return Err("--raft-listen, --raft-peer and --raft-join need --raft-id".to_string());
            }
            return Ok(None);
        };
        if id == 0 {
            return Err("--raft-id must not be 0".to_string());
        }
        let certified = match self.raft_mode.as_str() {
            "leader" => false,
            "certified" => true,
            other => return Err(format!("--raft-mode {other}: write leader or certified")),
        };
        if !self.raft_join.is_empty() {
            if certified {
                return Err("--raft-join: a certified group's members are those it was started with".to_string());
            }
            if !self.raft_peer.is_empty() || !self.raft_witness.is_empty() {
                return Err("--raft-join names the running group's members itself: leave out --raft-peer and --raft-witness".to_string());
            }
        } else if self.raft_clone {
            return Err("--raft-clone needs --raft-join, the group of the shard to copy".to_string());
        }
        if !certified && self.role.as_deref() != Some("shard") {
            return Err("--raft-id needs --role shard (or --raft-mode certified)".to_string());
        }
        if certified && (self.raft_seq_stride as usize) < self.raft_peer.len() + 1 {
            return Err(format!(
                "--raft-seq-stride {} is smaller than the {} members: two would share sequence values",
                self.raft_seq_stride,
                self.raft_peer.len() + 1
            ));
        }
        let listen = self.raft_listen.as_deref().ok_or("--raft-id needs --raft-listen")?;
        let (addr, port) = listen
            .rsplit_once(':')
            .and_then(|(a, p)| p.parse::<u16>().ok().map(|p| (a.trim_matches(['[', ']']).to_string(), p)))
            .ok_or_else(|| format!("--raft-listen {listen}: write ADDR:PORT"))?;
        let mut peers = std::collections::BTreeMap::new();
        let flag = if self.raft_join.is_empty() { "--raft-peer" } else { "--raft-join" };
        for p in self.raft_peer.iter().chain(&self.raft_join) {
            let (pid, paddr) = p.split_once('=').ok_or_else(|| format!("{flag} {p}: write ID=ADDR:PORT"))?;
            let pid: u64 = pid.parse().map_err(|_| format!("{flag} {p}: {pid:?} is not an id"))?;
            if pid == id || pid == 0 || peers.insert(pid, paddr.to_string()).is_some() {
                return Err(format!("{flag} {p}: ids are unique, non-zero and not this replica's"));
            }
        }
        Ok(Some((
            id,
            rasterizeddb_core::core::shard::raft_net::RaftNet {
                listen_addr: addr,
                listen_port: port,
                peers,
                cert: self.shard_cert.clone().ok_or("--raft-id needs --shard-cert")?,
                key: self.shard_key.clone().ok_or("--raft-id needs --shard-key")?,
                ca: self.peer_ca.clone().or_else(|| self.gateway_ca.clone()).ok_or("--raft-id needs --peer-ca")?,
            },
        )))
    }

    /// Who may keep the group's leadership: `--raft-witness` and
    /// `--raft-preferred-leader`, checked against the members.
    #[cfg(feature = "sharding_raft")]
    pub fn raft_leadership(&self, id: u64, peers: &[u64]) -> Result<rasterizeddb_core::core::shard::raft_group::Leadership, String> {
        let members: Vec<u64> = std::iter::once(id).chain(peers.iter().copied()).collect();
        let mut witnesses = self.raft_witness.clone();
        witnesses.sort_unstable();
        witnesses.dedup();
        if let Some(w) = witnesses.iter().find(|w| !members.contains(w)) {
            return Err(format!("--raft-witness {w}: not a member of the group (this replica or a --raft-peer)"));
        }
        if witnesses.len() * 2 >= members.len() {
            return Err(format!(
                "--raft-witness: {} of {} members hold no data; data members must be a majority, or a commit \
                 could be on one data node only",
                witnesses.len(),
                members.len()
            ));
        }
        if let Some(p) = self.raft_preferred_leader {
            if !members.contains(&p) {
                return Err(format!("--raft-preferred-leader {p}: not a member of the group"));
            }
            if witnesses.contains(&p) {
                return Err(format!("--raft-preferred-leader {p}: a witness holds no data and cannot lead"));
            }
        }
        Ok(rasterizeddb_core::core::shard::raft_group::Leadership { witnesses, preferred: self.raft_preferred_leader })
    }

    /// Without the feature: any shard flag is refused.
    #[cfg(not(feature = "sharding"))]
    pub fn start(&self, _location: Option<&str>) -> Result<Option<()>, String> {
        if self.given() {
            return Err("--role, --cluster-map, --shard-id and --cluster-id: this server was built without the sharding feature".to_string());
        }
        Ok(None)
    }
}

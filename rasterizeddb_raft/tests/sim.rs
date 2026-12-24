//! A deterministic simulation of the Raft core (sharding-plan.md B3): nodes
//! driven through `tick`/`step`/`ready`/`advance` over a seeded network
//! that drops, delays and reorders messages and partitions the cluster,
//! with crashes that keep only what `Ready` said to make durable, local
//! log compaction, and snapshots sent to lagging followers.
//!
//! Checked at every step:
//! - **Election safety:** at most one leader per term.
//! - **State-machine safety:** every node's applied commands are a prefix of
//!   every other's, or the other way round.
//! - **Durability of commits:** a command any node applied is applied by
//!   every node that gets that far.
//!
//! - **Reads:** a read served by any node, through ReadIndex or straight
//!   from a leader's lease, sees every command committed before it began.
//!
//! Every node has a clock of its own, running fast or slow within a bound,
//! and may stand still for a while (its loop held up) and then take its
//! ticks and messages in one burst, as a server's does; its lease, as last
//! published, is read meanwhile. Tests that break what a lease rests on
//! (a clock beyond the bound, a restart that forgets its promises) check
//! that this simulation would notice.
//!
//! And at the end, once the network is healed: a leader exists and every
//! node has applied every command acknowledged as committed.

use std::collections::BTreeMap;

use rasterizeddb_raft::*;

/// xorshift64*: reproducible from the seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// What survives a crash: exactly what `Ready` said to persist.
#[derive(Clone, Default)]
struct Disk {
    hard: HardState,
    snap_index: Index,
    snap_term: Term,
    /// The state machine as of `snap_index`.
    snap_data: Vec<u64>,
    entries: Vec<Entry>,
}

struct Node {
    raft: Option<RaftNode>,
    disk: Disk,
    /// Applied commands, in order.
    applied: Vec<u64>,
    /// The index `applied` reflects. The core's own runs ahead of it: it
    /// counts a snapshot the moment it steps one, and the node may be held
    /// up before it installs it.
    applied_index: Index,
    /// This node's clock: where it began, and its rate in thousandths of
    /// true time.
    clock_start: u64,
    clock_rate: u64,
    /// Held up until this step: takes no tick and no message.
    held_until: u64,
    /// Ticks and messages that came meanwhile.
    held_ticks: u32,
    held: Vec<Message>,
    /// The lease as its loop last published it.
    lease: Option<Lease>,
}

/// What of the lease machinery a simulation runs, or breaks.
#[derive(Clone, Copy)]
struct Leases {
    timing: LeaseTiming,
    /// Clocks run at up to this many thousandths off true time.
    drift_permille: u64,
    /// A started node forgets that it may have promised (a bug).
    forget_on_restart: bool,
    /// Nodes are held up now and then: this many steps in a thousand.
    hold_ups: u64,
    /// Each for up to this many steps.
    hold_steps: u64,
    /// Nodes crash and are back at once, while what they promised still
    /// counts: this many steps in a thousand.
    restarts: u64,
    /// True time per step (and tick), in milliseconds.
    step_ms: u64,
}

impl Default for Leases {
    fn default() -> Self {
        Leases { timing: LeaseTiming::default(), drift_permille: 50, forget_on_restart: false, hold_ups: 10, hold_steps: 20, restarts: 5, step_ms: STEP_MS }
    }
}

/// True time per step, in milliseconds (a server's tick).
const STEP_MS: u64 = 100;

fn encode(sm: &[u64]) -> Vec<u8> {
    sm.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn decode(data: &[u8]) -> Vec<u64> {
    data.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect()
}

struct Sim {
    rng: Rng,
    nodes: BTreeMap<NodeId, Node>,
    config: Config,
    timing: Timing,
    /// In flight: (deliver at step, to, message).
    net: Vec<(u64, NodeId, Message)>,
    /// Pairs that cannot talk.
    cut: Vec<(NodeId, NodeId)>,
    step: u64,
    leaders: BTreeMap<Term, NodeId>,
    next_command: u64,
    /// Commands some node applied: they must survive.
    committed: Vec<u64>,
    drop_percent: u64,
    /// Reads issued: (node, ctx) → commands committed when it was issued.
    reads: BTreeMap<(NodeId, u64), usize>,
    /// Read points granted, waiting for the node to apply through them.
    granted: Vec<(NodeId, u64, Index)>,
    next_ctx: u64,
    reads_served: u64,
    /// Forwarded proposals in flight: ctx → command.
    forwarded: BTreeMap<u64, u64>,
    /// Forwarded proposals the leader placed: (index, term) → command. An
    /// entry applied at that index in that term must be that command.
    placed: BTreeMap<(Index, Term), u64>,
    forwarded_applied: u64,
    /// Leadership policy every node is given (`RaftNode::set_leadership`).
    witnesses: Vec<NodeId>,
    preferred: Option<NodeId>,
    leases: Leases,
    /// Reads served straight from a published lease, and those that missed
    /// a command committed before them.
    lease_reads: u64,
    stale_reads: u64,
}

impl Sim {
    fn new(seed: u64, n: u64) -> Sim {
        Sim::with_leases(seed, n, Leases::default(), 10)
    }

    fn with_leases(seed: u64, n: u64, leases: Leases, election: u32) -> Sim {
        let config = Config::new(1..=n);
        let timing = Timing { election, heartbeat: 2, max_append: 16, max_inflight: 64 };
        let mut sim = Sim {
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            nodes: BTreeMap::new(),
            config,
            timing,
            net: Vec::new(),
            cut: Vec::new(),
            step: 0,
            leaders: BTreeMap::new(),
            next_command: 1,
            committed: Vec::new(),
            drop_percent: 5,
            reads: BTreeMap::new(),
            granted: Vec::new(),
            next_ctx: 1,
            reads_served: 0,
            forwarded: BTreeMap::new(),
            placed: BTreeMap::new(),
            forwarded_applied: 0,
            witnesses: Vec::new(),
            preferred: None,
            leases,
            lease_reads: 0,
            stale_reads: 0,
        };
        for id in 1..=n {
            let node = Node {
                raft: None,
                disk: Disk::default(),
                applied: Vec::new(),
                applied_index: 0,
                clock_start: sim.rng.below(1 << 40),
                clock_rate: 1_000 - leases.drift_permille + sim.rng.below(2 * leases.drift_permille + 1),
                held_until: 0,
                held_ticks: 0,
                held: Vec::new(),
                lease: None,
            };
            sim.nodes.insert(id, node);
            sim.start(id);
        }
        sim
    }

    /// (Re)starts `id` from its disk: the state machine from its snapshot,
    /// the log and hard state as persisted.
    fn start(&mut self, id: NodeId) {
        let seed = self.rng.next();
        let now = self.clock(id);
        let leases = self.leases;
        let node = self.nodes.get_mut(&id).unwrap();
        let d = &node.disk;
        let log = RaftLog::restore(d.snap_index, d.snap_term, d.entries.clone(), d.hard.commit.max(d.snap_index))
            .unwrap_or_else(|e| panic!("node {id} could not restore its log: {e}"));
        node.applied = d.snap_data.clone();
        node.applied_index = d.snap_index;
        let mut raft = RaftNode::new(id, d.hard, log, self.config.clone(), self.timing.clone(), seed);
        raft.set_leadership(self.witnesses.clone(), self.preferred);
        raft.set_lease_timing(leases.timing);
        if leases.forget_on_restart {
            raft.set_clock(now.saturating_sub(MAX_LEASE_HOLD_MS));
        }
        raft.set_clock(now);
        node.raft = Some(raft);
    }

    /// What `id`'s clock reads now.
    fn clock(&self, id: NodeId) -> u64 {
        let n = &self.nodes[&id];
        n.clock_start + self.step * self.leases.step_ms * n.clock_rate / 1_000
    }

    /// Reads `id`'s published lease as a session's thread does, whatever
    /// its loop is doing: the clock first, then the lease.
    fn lease_read(&mut self, id: NodeId) {
        let now = self.clock(id);
        let node = &self.nodes[&id];
        if node.raft.is_some() && node.lease.is_some_and(|l| now < l.until_ms) {
            self.lease_reads += 1;
            if node.applied.len() < self.committed.len() {
                self.stale_reads += 1;
            }
        }
    }

    /// A simulation whose nodes all run under this leadership policy.
    fn with_leadership(seed: u64, n: u64, witnesses: &[NodeId], preferred: Option<NodeId>) -> Sim {
        let mut sim = Sim::new(seed, n);
        sim.witnesses = witnesses.to_vec();
        sim.preferred = preferred;
        for id in 1..=n {
            if let Some(r) = sim.nodes.get_mut(&id).unwrap().raft.as_mut() {
                r.set_leadership(witnesses.to_vec(), preferred);
            }
        }
        sim
    }

    fn crash(&mut self, id: NodeId) {
        self.reads.retain(|(n, _), _| *n != id);
        self.granted.retain(|(n, _, _)| *n != id);
        let node = self.nodes.get_mut(&id).unwrap();
        node.raft = None;
        node.applied.clear();
        node.lease = None;
        node.held.clear();
        node.held_ticks = 0;
        node.held_until = 0;
        // What it sent and what was sent to it is lost with it.
        self.net.retain(|(_, to, m)| *to != id && m.from() != id);
    }

    fn connected(&self, a: NodeId, b: NodeId) -> bool {
        !self.cut.iter().any(|&(x, y)| (x == a && y == b) || (x == b && y == a))
    }

    /// Runs `ready`/`advance` on `id` until it has nothing to do.
    fn drain(&mut self, id: NodeId) {
        loop {
            let ready = {
                let Some(raft) = self.nodes.get_mut(&id).unwrap().raft.as_mut() else { return };
                let r = raft.ready();
                // Published before anything the ready sends.
                let lease = raft.lease().filter(|l| raft.log().applied() >= l.from_index);
                let empty = r.is_empty();
                self.nodes.get_mut(&id).unwrap().lease = lease;
                if empty {
                    return;
                }
                r
            };
            let node = self.nodes.get_mut(&id).unwrap();
            // 1. Durable work, in the order the module docs give.
            if let Some((meta, data)) = &ready.snapshot {
                node.disk.snap_index = meta.index;
                node.disk.snap_term = meta.term;
                node.disk.snap_data = decode(data);
                if ready.snapshot_keeps_log {
                    node.disk.entries.retain(|e| e.index > meta.index);
                } else {
                    node.disk.entries.clear();
                }
                node.applied = decode(data);
                node.applied_index = meta.index;
            }
            if let Some(from) = ready.truncate_from {
                node.disk.entries.retain(|e| e.index < from);
            }
            for e in &ready.entries {
                node.disk.entries.retain(|x| x.index < e.index);
                node.disk.entries.push(e.clone());
            }
            if let Some(h) = ready.hard_state {
                node.disk.hard = h;
            }
            // 2. Apply what is committed.
            for e in &ready.committed {
                node.applied_index = e.index;
                if let EntryData::Command(c) = &e.data {
                    let v = u64::from_le_bytes(c[..8].try_into().unwrap());
                    node.applied.push(v);
                    if let Some(&want) = self.placed.get(&(e.index, e.term)) {
                        assert_eq!(v, want, "node {id}: entry {} term {} is not the forwarded proposal placed there", e.index, e.term);
                        self.forwarded_applied += 1;
                    }
                }
            }
            // Forwarded proposals the leader answered.
            for p in &ready.proposed {
                if let Some(c) = self.forwarded.remove(&p.ctx)
                    && p.index != 0
                {
                    if let Some(&other) = self.placed.get(&(p.index, p.term)) {
                        assert_eq!(other, c, "two proposals placed at entry {} term {}", p.index, p.term);
                    }
                    self.placed.insert((p.index, p.term), c);
                }
            }
            // Read points granted here (a leader's own, or a follower's
            // answered by its leader).
            for r in &ready.reads {
                self.granted.push((id, r.ctx, r.index));
            }
            // 3. Messages out.
            for (to, m) in ready.messages.clone() {
                let delay = 1 + self.rng.below(3);
                self.net.push((self.step + delay, to, m));
            }
            // 4. Snapshots for peers that need one: the state machine as
            //    applied now, at the applied index.
            let raft = self.nodes.get_mut(&id).unwrap().raft.as_mut().unwrap();
            raft.advance(&ready).unwrap_or_else(|e| panic!("node {id}: advance: {e}"));
            if !ready.snapshot_wanted.is_empty() {
                let index = raft.log().applied();
                let term = raft.log().term(index).unwrap_or(raft.log().snapshot_term());
                let meta = SnapshotMeta { index, term, config: self.config.clone() };
                let data = encode(&self.nodes[&id].applied);
                let raft = self.nodes.get_mut(&id).unwrap().raft.as_mut().unwrap();
                for peer in ready.snapshot_wanted.clone() {
                    raft.send_snapshot(peer, meta.clone(), data.clone());
                }
            }
        }
    }

    /// Compacts `id`'s log through what it applied, as a snapshot on disk.
    fn compact(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        let Some(raft) = node.raft.as_mut() else { return };
        let index = raft.log().applied();
        if index <= raft.log().snapshot_index() + 2 {
            return;
        }
        let Some(term) = raft.log().term(index) else { return };
        if raft.compact(index).is_ok() {
            node.disk.snap_index = index;
            node.disk.snap_term = term;
            node.disk.snap_data = node.applied.clone();
            node.disk.entries.retain(|e| e.index > index);
        }
    }

    /// Serves every granted read whose node has applied far enough, and
    /// checks it saw every command committed before it was issued.
    fn serve_reads(&mut self) {
        let mut still = Vec::new();
        for (id, ctx, index) in std::mem::take(&mut self.granted) {
            let node = &self.nodes[&id];
            if node.raft.is_none() {
                continue;
            }
            if node.applied_index < index {
                still.push((id, ctx, index));
                continue;
            }
            if let Some(needed) = self.reads.remove(&(id, ctx)) {
                assert!(
                    node.applied.len() >= needed,
                    "a read on node {id} saw {} commands, {needed} were committed before it was issued (step {})",
                    node.applied.len(),
                    self.step
                );
                self.reads_served += 1;
            }
        }
        self.granted = still;
    }

    fn check(&mut self) {
        for (id, node) in &self.nodes {
            if let Some(raft) = &node.raft
                && raft.role() == Role::Leader
            {
                let term = raft.term();
                match self.leaders.get(&term) {
                    Some(other) if other != id => panic!("two leaders in term {term}: {other} and {id} (step {})", self.step),
                    _ => {
                        self.leaders.insert(term, *id);
                    }
                }
            }
        }
        let applied: Vec<(&NodeId, &Vec<u64>)> = self.nodes.iter().filter(|(_, n)| n.raft.is_some()).map(|(i, n)| (i, &n.applied)).collect();
        for (a, x) in &applied {
            for (b, y) in &applied {
                let n = x.len().min(y.len());
                assert_eq!(x[..n], y[..n], "nodes {a} and {b} applied different commands (step {})", self.step);
            }
        }
        // What any node applied is committed: it must stay applied.
        let longest = applied.iter().map(|(_, a)| a.len()).max().unwrap_or(0);
        if longest > self.committed.len() {
            let longest_seq = applied.iter().find(|(_, a)| a.len() == longest).unwrap().1;
            assert_eq!(&longest_seq[..self.committed.len()], &self.committed[..], "a committed command was lost (step {})", self.step);
            self.committed = longest_seq.clone();
        }
    }

    /// The leader of the latest term: one held up or cut off still takes
    /// itself for the leader of an earlier one, and commands sent to it
    /// alone kept the group from committing anything it could miss.
    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .filter_map(|(i, n)| n.raft.as_ref().filter(|r| r.role() == Role::Leader).map(|r| (r.term(), *i)))
            .max()
            .map(|(_, i)| i)
    }

    /// One step: ticks, deliveries, faults, a proposal now and then.
    fn tick(&mut self, faults: bool) {
        self.tick_with(faults, true);
    }

    fn tick_with(&mut self, faults: bool, propose: bool) {
        self.step += 1;
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for &id in &ids {
            let (now, step) = (self.clock(id), self.step);
            let node = self.nodes.get_mut(&id).unwrap();
            let Some(r) = node.raft.as_mut() else { continue };
            if step < node.held_until {
                node.held_ticks += 1;
                continue;
            }
            r.set_clock(now);
            for _ in 0..std::mem::take(&mut node.held_ticks) + 1 {
                r.tick();
            }
            for m in std::mem::take(&mut node.held) {
                let _ = r.step(m);
            }
        }
        // Deliver what is due, in a shuffled order.
        let mut due: Vec<(u64, NodeId, Message)> = Vec::new();
        let mut later = Vec::new();
        for m in self.net.drain(..) {
            if m.0 <= self.step { due.push(m) } else { later.push(m) }
        }
        self.net = later;
        for i in (1..due.len()).rev() {
            let j = self.rng.below(i as u64 + 1) as usize;
            due.swap(i, j);
        }
        for (_, to, m) in due {
            let from = m.from();
            if !self.connected(from, to) || (faults && self.rng.chance(self.drop_percent)) {
                continue;
            }
            let (now, step) = (self.clock(to), self.step);
            let node = self.nodes.get_mut(&to).unwrap();
            if let Some(r) = node.raft.as_mut() {
                if step < node.held_until {
                    node.held.push(m);
                } else {
                    r.set_clock(now);
                    let _ = r.step(m);
                }
            }
        }
        if propose
            && self.rng.chance(30)
            && let Some(l) = self.leader().filter(|l| !self.is_held(*l))
        {
            let c = self.next_command;
            if self.nodes.get_mut(&l).unwrap().raft.as_mut().unwrap().propose(c.to_le_bytes().to_vec()).is_ok() {
                self.next_command += 1;
            }
        }
        // A proposal forwarded from a random node, leader or not.
        if propose && self.rng.chance(15) {
            let pick = ids[self.rng.below(ids.len() as u64) as usize];
            let (ctx, c) = (self.next_ctx, self.next_command);
            if self.nodes[&pick].raft.is_some()
                && self.step >= self.nodes[&pick].held_until
                && self.nodes.get_mut(&pick).unwrap().raft.as_mut().unwrap().propose_forwarded(ctx, c.to_le_bytes().to_vec()).is_ok()
            {
                self.next_ctx += 1;
                self.next_command += 1;
                self.forwarded.insert(ctx, c);
            }
        }
        // A read on a random live node, leader or not.
        if self.rng.chance(20) {
            let pick = ids[self.rng.below(ids.len() as u64) as usize];
            let ctx = self.next_ctx;
            let committed = self.committed.len();
            if self.nodes[&pick].raft.is_some()
                && self.step >= self.nodes[&pick].held_until
                && self.nodes.get_mut(&pick).unwrap().raft.as_mut().unwrap().read_index(ctx).is_ok()
            {
                self.next_ctx += 1;
                self.reads.insert((pick, ctx), committed);
            }
        }
        if faults {
            let pick = ids[self.rng.below(ids.len() as u64) as usize];
            match self.rng.below(1000) {
                0..=3 => self.crash(pick),
                4..=40 if self.nodes[&pick].raft.is_none() => self.start(pick),
                41..=45 => {
                    let other = ids[self.rng.below(ids.len() as u64) as usize];
                    if other != pick {
                        self.cut.push((pick, other));
                    }
                }
                46..=55 => {
                    self.cut.clear();
                }
                56..=60 if !self.is_held(pick) => self.compact(pick),
                // Leadership asked to move, to anyone.
                61..=63 => {
                    if let Some(l) = self.leader().filter(|l| !self.is_held(*l)) {
                        let _ = self.nodes.get_mut(&l).unwrap().raft.as_mut().unwrap().transfer_leader(pick);
                    }
                }
                // Its loop is held up.
                n if (100..100 + self.leases.hold_ups).contains(&n) => {
                    let until = self.step + 1 + self.rng.below(self.leases.hold_steps);
                    self.nodes.get_mut(&pick).unwrap().held_until = until;
                }
                n if (300..300 + self.leases.restarts).contains(&n) && self.nodes[&pick].raft.is_some() => {
                    self.crash(pick);
                    self.start(pick);
                }
                _ => {}
            }
        }
        for &id in &ids {
            if !self.is_held(id) {
                self.drain(id);
            }
            self.lease_read(id);
        }
        self.check();
        for &id in &ids {
            self.lease_read(id);
        }
        self.serve_reads();
    }

    fn is_held(&self, id: NodeId) -> bool {
        self.step < self.nodes[&id].held_until
    }

    fn heal(&mut self) {
        self.cut.clear();
        for n in self.nodes.values_mut() {
            n.held_until = 0;
        }
        // An election timeout near the network's own delays never settles on
        // a leader: such a run ends with a sane one, on every node.
        let retimed = self.timing.election < 10;
        self.timing.election = self.timing.election.max(10);
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            if retimed {
                self.crash(id);
            }
            if self.nodes[&id].raft.is_none() {
                self.start(id);
            }
        }
    }
}

fn run(seed: u64, nodes: u64, steps: u64) {
    run_with(Sim::new(seed, nodes), seed, nodes, steps);
}

fn run_with(mut sim: Sim, seed: u64, nodes: u64, steps: u64) {
    for _ in 0..steps {
        sim.tick(true);
    }
    sim.heal();
    // Liveness: with the faults gone, a leader appears and everything
    // committed reaches every node.
    for _ in 0..1_000 {
        sim.tick(false);
    }
    // Then quiet, so the last command can reach everyone before the check.
    for _ in 0..1_000 {
        sim.tick_with(false, false);
    }
    assert!(sim.leader().is_some(), "seed {seed}: no leader after healing");
    if let Some(p) = sim.preferred {
        assert_eq!(sim.leader(), Some(p), "seed {seed}: the preferred node does not lead after healing");
    }
    assert!(!sim.witnesses.contains(&sim.leader().unwrap()), "seed {seed}: a witness kept leadership");
    let target = sim.committed.len();
    for (id, node) in &sim.nodes {
        if node.applied.len() < target {
            let states: Vec<String> = sim
                .nodes
                .iter()
                .map(|(i, n)| {
                    let r = n.raft.as_ref().unwrap();
                    format!(
                        "{i}: {:?} term {} leader {:?} snap {} last {} commit {} applied {} persisted {} (sm {})",
                        r.role(),
                        r.term(),
                        r.leader(),
                        r.log().snapshot_index(),
                        r.log().last_index(),
                        r.log().committed(),
                        r.log().applied(),
                        r.log().persisted(),
                        n.applied.len()
                    )
                })
                .collect();
            panic!("seed {seed}: node {id} applied {} of {target}\n{}", node.applied.len(), states.join("\n"));
        }
    }
    // And the cluster still takes new commands.
    let before = sim.committed.len();
    for _ in 0..500 {
        sim.tick(false);
    }
    assert!(sim.committed.len() > before, "seed {seed}: no progress after healing");
    assert!(sim.reads_served > 0, "seed {seed}: no read was ever served");
    assert_eq!(sim.stale_reads, 0, "seed {seed}: reads under a lease missed committed commands");
    if sim.leases.timing.hold_ms > 0 {
        assert!(sim.lease_reads > 0, "seed {seed}: no read was ever served under a lease");
    }
    if nodes > 1 {
        assert!(sim.forwarded_applied > 0, "seed {seed}: no forwarded proposal was ever applied");
    }
}

#[test]
fn raft_sim_three_nodes_many_seeds() {
    for seed in 0..400 {
        run(seed, 3, 3_000);
    }
}

#[test]
fn raft_sim_five_nodes_many_seeds() {
    for seed in 1_000..1_150 {
        run(seed, 5, 3_000);
    }
}

/// Leases attacked: elections wanted long before promises run out (an
/// election timeout of 300 ms against promises of 1 s), clocks at both ends
/// of the bound, five nodes and three.
#[test]
fn raft_sim_leases_hold_against_short_elections() {
    let leases = Leases { timing: LeaseTiming { hold_ms: MAX_LEASE_HOLD_MS, drift_permille: 100 }, drift_permille: 100, ..Default::default() };
    for seed in 5_000..5_200 {
        run_with(Sim::with_leases(seed, 3, leases, 3), seed, 3, 3_000);
    }
    for seed in 5_200..5_260 {
        run_with(Sim::with_leases(seed, 5, leases, 3), seed, 5, 3_000);
    }
}

/// Without leases every read goes through ReadIndex, as before.
#[test]
fn raft_sim_without_leases() {
    let leases = Leases { timing: LeaseTiming { hold_ms: 0, ..Default::default() }, ..Default::default() };
    for seed in 6_000..6_050 {
        let mut sim = Sim::with_leases(seed, 3, leases, 10);
        for _ in 0..1_000 {
            sim.tick(true);
        }
        assert_eq!(sim.lease_reads, 0);
        run_with(sim, seed, 3, 0);
    }
}

/// Stale reads under a lease, over many seeds, of a broken setup.
fn stale_reads(leases: Leases, seeds: std::ops::Range<u64>) -> u64 {
    let mut stale = 0;
    for seed in seeds {
        let mut sim = Sim::with_leases(seed, 3, leases, 3);
        for _ in 0..3_000 {
            sim.tick(true);
        }
        stale += sim.stale_reads;
        if stale > 0 {
            break;
        }
    }
    stale
}

/// The simulation notices what a lease does not survive: were these to
/// pass with no stale read, the runs above would prove nothing.
#[test]
fn raft_sim_notices_broken_leases() {
    let hold = LeaseTiming { hold_ms: MAX_LEASE_HOLD_MS, drift_permille: 0 };
    // Held up often, since a leader that takes its ticks steps down by
    // itself, and for long: the others must outlast their promises, elect
    // one of them and commit a command before it is back.
    let sound = Leases { timing: hold, drift_permille: 0, hold_ups: 60, hold_steps: 60, restarts: 30, ..Default::default() };
    assert_eq!(stale_reads(sound, 7_000..7_300), 0, "a sound lease served a stale read");
    let drift = Leases { drift_permille: 900, ..sound };
    assert!(stale_reads(drift, 7_000..7_300) > 0, "clocks far beyond the bound went unnoticed");
    // Promises that last many steps, so an election fits in what is left of
    // them.
    let sound = Leases { step_ms: 20, ..sound };
    assert_eq!(stale_reads(sound, 8_000..8_300), 0, "a sound lease served a stale read");
    let forget = Leases { forget_on_restart: true, ..sound };
    assert!(stale_reads(forget, 8_000..8_300) > 0, "restarts that forget promises went unnoticed");
}

/// A leader that sent `TimeoutNow` has no lease for the rest of its term,
/// arriving or not.
#[test]
fn raft_a_transfer_ends_the_lease() {
    let mut sim = Sim::new(11, 3);
    sim.drop_percent = 0;
    for _ in 0..100 {
        sim.tick(false);
    }
    let l = sim.leader().unwrap();
    let term = sim.nodes[&l].raft.as_ref().unwrap().term();
    assert!(sim.nodes[&l].lease.is_some());
    let to = (1..=3).find(|n| *n != l).unwrap();
    for _ in 0..20 {
        sim.tick_with(false, false);
    }
    sim.nodes.get_mut(&l).unwrap().raft.as_mut().unwrap().transfer_leader(to).unwrap();
    sim.drain(l);
    assert!(sim.nodes[&l].lease.is_none(), "the lease outlived the transfer");
    // The message is lost, and so is each it sends again until it gives
    // up: the leader stays, and ReadIndex serves it.
    for _ in 0..50 {
        sim.net.retain(|(_, _, m)| !matches!(m, Message::TimeoutNow { .. }));
        sim.tick_with(false, false);
        assert!(sim.nodes[&l].lease.is_none());
    }
    let r = sim.nodes[&l].raft.as_ref().unwrap();
    assert!(r.role() == Role::Leader && r.term() == term);
}

/// A follower down while entries commit, back up in an idle cluster: the
/// leader resends what it missed without any new proposal.
#[test]
fn raft_sim_a_restarted_follower_catches_up_while_idle() {
    for seed in 0..50 {
        let mut sim = Sim::new(seed, 3);
        for _ in 0..300 {
            sim.tick_with(false, false);
        }
        let leader = sim.leader().expect("a leader");
        let follower = (1..=3).find(|&n| n != leader).unwrap();
        sim.crash(follower);
        for c in 0..20u64 {
            let _ = sim.nodes.get_mut(&leader).unwrap().raft.as_mut().unwrap().propose((10_000 + c).to_le_bytes().to_vec());
            for _ in 0..3 {
                sim.tick_with(false, false);
            }
        }
        for _ in 0..50 {
            sim.tick_with(false, false);
        }
        sim.start(follower);
        // Idle from here: no proposals.
        for _ in 0..500 {
            sim.tick_with(false, false);
        }
        let want = sim.nodes[&leader].applied.len();
        assert_eq!(sim.nodes[&follower].applied.len(), want, "seed {seed}: the restarted follower stayed behind");
    }
}

#[test]
fn raft_sim_single_node_commits_alone() {
    let mut sim = Sim::new(7, 1);
    for _ in 0..200 {
        sim.tick(false);
    }
    assert!(sim.committed.len() > 10);
}

#[test]
fn raft_codec_round_trips_every_message() {
    let entries = vec![
        Entry { term: 3, index: 7, data: EntryData::Noop },
        Entry { term: 3, index: 8, data: EntryData::Command(vec![1, 2, 3]) },
        Entry { term: 4, index: 9, data: EntryData::Config(Config::new([1, 2, 3])) },
    ];
    let messages = vec![
        Message::RequestVote { term: 5, from: 2, last_index: 9, last_term: 4, pre: true, transfer: false },
        Message::VoteResponse { term: 5, from: 3, granted: true, pre: false },
        Message::Append { term: 5, from: 1, prev_index: 6, prev_term: 3, entries, commit: 8, read: 2 },
        Message::AppendResponse { term: 5, from: 2, success: false, index: 4, read: 2 },
        Message::Snapshot { term: 5, from: 1, meta: SnapshotMeta { index: 9, term: 4, config: Config::new([1, 2]) }, data: vec![9; 40] },
        Message::SnapshotResponse { term: 5, from: 3, index: 9 },
        Message::TimeoutNow { term: 6, from: 1 },
        Message::ReadIndex { term: 6, from: 2, ctx: 77 },
        Message::ReadIndexResp { term: 6, from: 1, ctx: 77, index: 41 },
        Message::Propose { term: 6, from: 3, ctx: 9, data: vec![1, 2, 3, 4] },
        Message::ProposeResp { term: 6, from: 1, ctx: 9, index: 42, entry_term: 6 },
        Message::LeaseRequest { term: 6, from: 1, sent_ms: 123_456, hold_ms: 900 },
        Message::LeaseGrant { term: 6, from: 2, sent_ms: 123_456, hold_ms: 900 },
    ];
    for m in messages {
        let bytes = rasterizeddb_raft::codec::encode_message(&m);
        let back = rasterizeddb_raft::codec::decode_message(&bytes).unwrap();
        assert_eq!(back, m);
        // A cut frame is an error, never a different message.
        for cut in 0..bytes.len() {
            assert!(rasterizeddb_raft::codec::decode_message(&bytes[..cut]).is_err(), "cut at {cut} of {m:?}");
        }
    }
}

/// A witness (node 3) and a preferred leader (node 1): every safety check
/// of the plain runs holds, the cluster heals and makes progress, and once
/// healed it is led by the preferred node, never by the witness.
#[test]
fn raft_sim_witness_and_preferred_leader() {
    for seed in 0..300 {
        let mut sim = Sim::with_leadership(seed, 3, &[3], Some(1));
        let mut witness_led = 0u64;
        for _ in 0..3_000 {
            sim.tick(true);
            if sim.leader() == Some(3) {
                witness_led += 1;
            }
        }
        // A witness leads only to hand over: never for long stretches.
        assert!(witness_led < 1_500, "seed {seed}: the witness led for {witness_led} of 3000 steps");
        run_with(sim, seed, 3, 0);
        // `run_with` healed and settled it; the preferred node leads again.
    }
}

/// Data node 1 has entries node 2 lacks (2 was cut off), with the witness
/// (3) holding them too; then 1 dies. Node 2 cannot win against the
/// witness's longer log, so the witness must win, bring 2 up to date and
/// hand over: without that the cluster stalls until 1 returns.
#[test]
fn raft_sim_a_witness_hands_over_to_the_data_node_that_was_behind() {
    for seed in 0..50 {
        let mut sim = Sim::with_leadership(seed, 3, &[3], Some(1));
        sim.drop_percent = 0;
        for _ in 0..300 {
            sim.tick(false);
        }
        assert_eq!(sim.leader(), Some(1), "seed {seed}: the preferred node leads a healthy cluster");
        sim.cut.push((1, 2));
        sim.cut.push((2, 3));
        for _ in 0..300 {
            sim.tick(false);
        }
        let ahead = sim.committed.len();
        sim.crash(1);
        sim.cut.clear();
        let mut handed = false;
        for _ in 0..2_000 {
            sim.tick(false);
            if sim.leader() == Some(2) && sim.nodes[&2].applied.len() >= ahead {
                handed = true;
                break;
            }
        }
        assert!(handed, "seed {seed}: node 2 never took over with every committed command");
        let before = sim.committed.len();
        for _ in 0..300 {
            sim.tick(false);
        }
        assert!(sim.committed.len() > before, "seed {seed}: no progress under node 2");
    }
}

/// A proposal that reaches a node which has moved on to a later term is
/// refused, not dropped: its proposer would call the outcome unknown. And
/// what an earlier leader answered is still heard under the next one.
#[test]
fn raft_a_proposal_from_an_earlier_term_is_answered() {
    let node = |id: u64, term: u64| {
        let hard = HardState { term, ..Default::default() };
        let log = RaftLog::restore(0, 0, Vec::new(), 0).unwrap();
        RaftNode::new(id, hard, log, Config::new([1, 2, 3]), Timing::default(), id)
    };
    let mut two = node(2, 6);
    two.step(Message::Propose { term: 5, from: 1, ctx: 77, data: b"x".to_vec() }).unwrap();
    let answer = two.ready().messages.into_iter().find(|(to, _)| *to == 1).expect("an answer").1;
    assert!(matches!(answer, Message::ProposeResp { term: 6, from: 2, ctx: 77, index: 0, .. }), "{answer:?}");

    // The refusal is heard, by a node of the earlier term.
    let mut one = node(1, 5);
    one.step(answer).unwrap();
    let ready = one.ready();
    assert_eq!(ready.proposed.iter().map(|p| (p.ctx, p.index)).collect::<Vec<_>>(), vec![(77, 0)]);

    // An earlier leader's placement, heard in a later term.
    let mut one = node(1, 9);
    one.step(Message::ProposeResp { term: 8, from: 3, ctx: 78, index: 4, entry_term: 8 }).unwrap();
    let ready = one.ready();
    assert_eq!(ready.proposed.iter().map(|p| (p.ctx, p.index, p.term)).collect::<Vec<_>>(), vec![(78, 4, 8)]);
}

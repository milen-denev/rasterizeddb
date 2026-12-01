//! A shard's Raft group at run time (sharding-plan.md B3): the core
//! (`rasterizeddb_raft::RaftNode`) driven by one task that owns it.
//!
//! The task's loop, one turn per event (a tick, a peer's message, a
//! proposal, a read):
//! 1. hands the event to the node;
//! 2. takes the node's `Ready` and does what it says in the core's order:
//!    persist through [`RaftStore`] (on a blocking thread, synced), send the
//!    messages through the [`Transport`], apply the committed entries
//!    through the [`StateMachine`], in order;
//! 3. answers the proposals and reads the ready settled.
//!
//! **A proposal is answered only once its entry is applied here**, with the
//! entry's own index and term: an entry replaced by a new leader's (same
//! index, other term) fails its proposer, never succeeds it. On step-down
//! every proposal still waiting fails (`NotLeader`); its entry may still
//! commit under the next leader, and the state machine applies it then,
//! which is why commands carry their origin (the plan's "outcomes are
//! decided by log id, never TxId").

use std::collections::BTreeMap;
use std::sync::Arc;

use rasterizeddb_raft::{Config, Entry, EntryData, Index, Message, NodeId, RaftNode, Ready, Role, SnapshotMeta, Term, Timing};
use tokio::sync::{mpsc, oneshot};

use super::raft_store::RaftStore;

/// Applies committed commands to the shard's tables. Called in log order on
/// every replica (the leader included).
///
/// **Idempotent by index.** After a restart the group applies again every
/// committed entry past its snapshot, so the machine keeps its own durable
/// applied index (the plan's insert-only `__shard_applied`), written in the
/// same storage transaction as each entry's effects, and skips any index at
/// or below it.
pub trait StateMachine: Send + 'static {
    /// Applies one committed command. An error halts the replica: a state
    /// machine that cannot apply what a quorum committed has diverged.
    fn apply(&mut self, index: Index, command: &[u8]) -> Result<(), String>;
    /// The whole state as of the last applied index, for a follower too far
    /// behind for the log.
    fn snapshot(&mut self) -> Result<Vec<u8>, String>;
    /// Replaces the whole state with a snapshot's.
    fn restore(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String>;
}

/// Delivers messages to peers; best effort (Raft retries).
pub trait Transport: Send + Sync + 'static {
    fn send(&self, to: NodeId, message: Message);
}

/// Why a proposal or read did not succeed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupError {
    NotLeader { leader: Option<NodeId> },
    /// Replaced by another leader's entry, or lost on step-down: it may or
    /// may not apply; the caller treats the outcome as unknown.
    Lost,
    Halted(String),
    Other(String),
}

/// What the group reports.
#[derive(Clone, Debug, Default)]
pub struct Status {
    pub id: NodeId,
    pub role: Option<Role>,
    pub term: Term,
    pub leader: Option<NodeId>,
    pub committed: Index,
    pub applied: Index,
    pub last_index: Index,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub halted: Option<String>,
    /// This node is a witness: it votes and keeps the log, holds no data.
    pub witness: bool,
    /// This node leads and takes proposals and reads (a witness leading
    /// only to hand over does not).
    pub serves: bool,
}

/// Who may keep leadership (`RaftNode::set_leadership`): every member must
/// be started with the same.
#[derive(Clone, Debug, Default)]
pub struct Leadership {
    /// Voters that hold no data.
    pub witnesses: Vec<NodeId>,
    /// The voter that leads whenever it is up and caught up.
    pub preferred: Option<NodeId>,
}

enum Event {
    Tick,
    /// The apply task applied this entry (index, term).
    Applied(Index, Term),
    /// The apply task failed: the replica halts.
    ApplyFailed(String),
    Message(Message),
    Propose(Vec<u8>, oneshot::Sender<Result<Index, GroupError>>),
    /// From any member: a follower forwards it to its leader (certified
    /// replication).
    ProposeAny(Vec<u8>, oneshot::Sender<Result<Index, GroupError>>),
    Read(oneshot::Sender<Result<Index, GroupError>>),
    ChangeConfig(Config, oneshot::Sender<Result<Index, GroupError>>),
    Transfer(NodeId, oneshot::Sender<Result<(), GroupError>>),
}

/// A handle on a running group.
#[derive(Clone)]
pub struct Group {
    events: mpsc::Sender<Event>,
    status: Arc<std::sync::Mutex<Status>>,
}

/// How many queued events one turn of the loop takes in before driving.
const BATCH_EVENTS: usize = 1024;

/// How many ticks a forwarded proposal waits for its leader's answer.
const FORWARD_TICKS: u64 = 50;

/// How often the node ticks.
pub const TICK: std::time::Duration = std::time::Duration::from_millis(100);

impl Group {
    /// Starts the group's task over `store`'s restored state.
    pub fn start(
        id: NodeId,
        store: RaftStore,
        restored: super::raft_store::Restored,
        initial: Config,
        timing: Timing,
        machine: Box<dyn StateMachine>,
        transport: Arc<dyn Transport>,
        leadership: Leadership,
    ) -> Group {
        let machine: Arc<std::sync::Mutex<Box<dyn StateMachine>>> = Arc::new(std::sync::Mutex::new(machine));
        let config = restored.snapshot.as_ref().map_or(initial, |(m, _)| m.config.clone());
        let restored_applied = restored.snapshot.as_ref().map_or(0, |(m, _)| m.index);
        let seed = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ std::process::id() as u64;
        let mut node = RaftNode::new(id, restored.hard, restored.log, config, timing, seed);
        node.set_leadership(leadership.witnesses.iter().copied(), leadership.preferred);
        let (tx, rx) = mpsc::channel(4096);
        // Committed entries are applied on a task of their own, in order, so
        // a slow apply (a schema change, a large entry, one waiting for this
        // node's own commit to settle) never stops the node ticking and
        // answering its peers: it held up heartbeats past the election
        // timeout, and leadership changed under load.
        let (apply_tx, mut apply_rx) = mpsc::unbounded_channel::<Entry>();
        {
            let machine = machine.clone();
            let events = tx.clone();
            tokio::spawn(async move {
                while let Some(e) = apply_rx.recv().await {
                    let (index, term) = (e.index, e.term);
                    let result = match &e.data {
                        EntryData::Command(cmd) => {
                            let machine = machine.clone();
                            let cmd = cmd.clone();
                            tokio::task::block_in_place(move || machine.lock().unwrap().apply(index, &cmd))
                        }
                        _ => Ok(()),
                    };
                    let event = match result {
                        Ok(()) => Event::Applied(index, term),
                        Err(e) => Event::ApplyFailed(e),
                    };
                    let failed = matches!(event, Event::ApplyFailed(_));
                    if events.send(event).await.is_err() || failed {
                        return;
                    }
                }
            });
        }
        let status = Arc::new(std::sync::Mutex::new(Status { id, ..Default::default() }));
        let runner = Runner {
            node,
            store: Some(store),
            machine,
            apply_tx,
            machine_applied: restored_applied,
            transport,
            waiting: BTreeMap::new(),
            reads: BTreeMap::new(),
            next_read: 1,
            forwarded: BTreeMap::new(),
            next_forward: 1,
            ticks: 0,
            status: status.clone(),
            halted: None,
            witnesses: leadership.witnesses.clone(),
        };
        log::info!(
            "raft group {id}: starting with voters {:?}{}{}",
            runner.node.config().voters,
            if leadership.witnesses.is_empty() { String::new() } else { format!(", witnesses {:?}", leadership.witnesses) },
            leadership.preferred.map_or(String::new(), |p| format!(", preferred leader {p}"))
        );
        tokio::spawn(runner.run(rx, tx.clone()));
        Group { events: tx, status }
    }

    /// A peer's message.
    pub async fn deliver(&self, m: Message) {
        let _ = self.events.send(Event::Message(m)).await;
    }

    /// Proposes `command`; resolves once it is applied here.
    pub async fn propose(&self, command: Vec<u8>) -> Result<Index, GroupError> {
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::Propose(command, tx)).await.map_err(|_| GroupError::Halted("the group stopped".into()))?;
        rx.await.map_err(|_| GroupError::Lost)?
    }

    /// Proposes `command` from any member, leader or not (certified
    /// replication): a follower forwards it to its leader. Resolves once the
    /// entry is applied here, like [`Self::propose`]. `Lost` means the
    /// outcome is unknown: the entry may still commit and apply.
    pub async fn propose_any(&self, command: Vec<u8>) -> Result<Index, GroupError> {
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::ProposeAny(command, tx)).await.map_err(|_| GroupError::Halted("the group stopped".into()))?;
        rx.await.map_err(|_| GroupError::Lost)?
    }

    /// A linearizable read point: resolves with an index the state machine
    /// has applied through, once a quorum has confirmed this node leads.
    pub async fn read_index(&self) -> Result<Index, GroupError> {
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::Read(tx)).await.map_err(|_| GroupError::Halted("the group stopped".into()))?;
        rx.await.map_err(|_| GroupError::Lost)?
    }

    pub async fn change_config(&self, next: Config) -> Result<Index, GroupError> {
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::ChangeConfig(next, tx)).await.map_err(|_| GroupError::Halted("the group stopped".into()))?;
        rx.await.map_err(|_| GroupError::Lost)?
    }

    pub async fn transfer_leader(&self, to: NodeId) -> Result<(), GroupError> {
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::Transfer(to, tx)).await.map_err(|_| GroupError::Halted("the group stopped".into()))?;
        rx.await.map_err(|_| GroupError::Lost)?
    }

    pub fn status(&self) -> Status {
        self.status.lock().unwrap().clone()
    }
}

struct Runner {
    node: RaftNode,
    store: Option<RaftStore>,
    machine: Arc<std::sync::Mutex<Box<dyn StateMachine>>>,
    /// Committed entries, in order, to the apply task.
    apply_tx: mpsc::UnboundedSender<Entry>,
    /// The highest index the apply task has applied: what proposals and
    /// reads are answered by (the core's own applied index runs ahead of it).
    machine_applied: Index,
    transport: Arc<dyn Transport>,
    /// Proposals by index, with the term their entry was appended in.
    waiting: BTreeMap<Index, (Term, oneshot::Sender<Result<Index, GroupError>>)>,
    /// Reads by context, answered once the machine applied through their index.
    reads: BTreeMap<u64, (Option<Index>, oneshot::Sender<Result<Index, GroupError>>)>,
    next_read: u64,
    /// Proposals forwarded to the leader, by context, until it says where
    /// it appended them; with the tick they were sent at.
    forwarded: BTreeMap<u64, (u64, oneshot::Sender<Result<Index, GroupError>>)>,
    next_forward: u64,
    ticks: u64,
    status: Arc<std::sync::Mutex<Status>>,
    halted: Option<String>,
    /// Members that hold no data: a snapshot for one is its position only.
    witnesses: Vec<NodeId>,
}

fn not_leader(e: rasterizeddb_raft::ProposeError) -> GroupError {
    match e {
        rasterizeddb_raft::ProposeError::NotLeader { leader } => GroupError::NotLeader { leader },
        // Nothing was appended: a leader handing over (a witness, or a
        // transfer to the preferred voter) is about to be another node.
        rasterizeddb_raft::ProposeError::Transferring => GroupError::NotLeader { leader: None },
        other => GroupError::Other(format!("{other:?}")),
    }
}

impl Runner {
    async fn run(mut self, mut rx: mpsc::Receiver<Event>, tx: mpsc::Sender<Event>) {
        let ticker = tx.clone();
        tokio::spawn(async move {
            let mut every = tokio::time::interval(TICK);
            loop {
                every.tick().await;
                if ticker.send(Event::Tick).await.is_err() {
                    return;
                }
            }
        });
        drop(tx);
        while let Some(event) = rx.recv().await {
            if let Some(why) = &self.halted {
                self.refuse(event, why.clone());
                continue;
            }
            self.on_event(event);
            // Everything already queued joins this turn before the node is
            // driven: concurrent proposals then share one append, one fsync
            // and one round trip. One event per turn gave each its own, and
            // commits from many sessions ran one after another.
            for _ in 0..BATCH_EVENTS {
                let Ok(more) = rx.try_recv() else { break };
                if let Some(why) = &self.halted {
                    self.refuse(more, why.clone());
                    continue;
                }
                self.on_event(more);
            }
            if let Err(e) = self.drive().await {
                log::error!("raft group {} halted: {e}", self.node.id());
                self.halted = Some(e.clone());
                for (_, (_, w)) in std::mem::take(&mut self.waiting) {
                    let _ = w.send(Err(GroupError::Halted(e.clone())));
                }
                for (_, (_, w)) in std::mem::take(&mut self.reads) {
                    let _ = w.send(Err(GroupError::Halted(e.clone())));
                }
            }
            self.publish_status();
        }
    }

    fn refuse(&self, event: Event, why: String) {
        let e = GroupError::Halted(why);
        match event {
            Event::Propose(_, w) | Event::ProposeAny(_, w) | Event::Read(w) | Event::ChangeConfig(_, w) => {
                let _ = w.send(Err(e));
            }
            Event::Transfer(_, w) => {
                let _ = w.send(Err(e));
            }
            _ => {}
        }
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::Applied(index, term) => self.applied(index, term),
            Event::ApplyFailed(e) => {
                log::error!("raft group {} halted: {e}", self.node.id());
                self.halted = Some(e.clone());
                for (_, (_, w)) in std::mem::take(&mut self.waiting) {
                    let _ = w.send(Err(GroupError::Halted(e.clone())));
                }
                for (_, (_, w)) in std::mem::take(&mut self.reads) {
                    let _ = w.send(Err(GroupError::Halted(e.clone())));
                }
            }
            Event::Tick => {
                self.node.tick();
                self.ticks += 1;
                if self.ticks % 50 == 1 {
                    log::debug!(
                        "raft group {}: tick {}, {:?} in term {}, leader {:?}, committed {}",
                        self.node.id(),
                        self.ticks,
                        self.node.role(),
                        self.node.term(),
                        self.node.leader(),
                        self.node.log().committed()
                    );
                }
                // A forward the leader never answered (it lost leadership,
                // or the message was lost): the outcome is unknown.
                let expired: Vec<u64> =
                    self.forwarded.iter().filter(|(_, (at, _))| self.ticks.saturating_sub(*at) > FORWARD_TICKS).map(|(c, _)| *c).collect();
                for c in expired {
                    if let Some((_, w)) = self.forwarded.remove(&c) {
                        let _ = w.send(Err(GroupError::Lost));
                    }
                }
            }
            Event::Message(m) => {
                if let Err(e) = self.node.step(m) {
                    // A leader asked to replace a committed entry: a bug or a
                    // forged message. Refused; nothing changed.
                    log::error!("raft group {}: {e}", self.node.id());
                }
            }
            Event::Propose(cmd, w) => match self.node.propose(cmd) {
                Ok(index) => {
                    let term = self.node.term();
                    self.waiting.insert(index, (term, w));
                }
                Err(e) => {
                    let _ = w.send(Err(not_leader(e)));
                }
            },
            Event::ProposeAny(cmd, w) => {
                let ctx = self.next_forward;
                self.next_forward += 1;
                match self.node.propose_forwarded(ctx, cmd) {
                    Ok(()) => {
                        self.forwarded.insert(ctx, (self.ticks, w));
                    }
                    Err(e) => {
                        let _ = w.send(Err(not_leader(e)));
                    }
                }
            }
            Event::ChangeConfig(c, w) => match self.node.change_config(c) {
                Ok(index) => {
                    let term = self.node.term();
                    self.waiting.insert(index, (term, w));
                }
                Err(e) => {
                    let _ = w.send(Err(not_leader(e)));
                }
            },
            Event::Read(w) => {
                let ctx = self.next_read;
                self.next_read += 1;
                match self.node.read_index(ctx) {
                    Ok(()) => {
                        self.reads.insert(ctx, (None, w));
                    }
                    Err(e) => {
                        let _ = w.send(Err(not_leader(e)));
                    }
                }
            }
            Event::Transfer(to, w) => {
                let _ = w.send(self.node.transfer_leader(to).map_err(not_leader));
            }
        }
    }

    /// Handles readies until there is nothing left to do.
    async fn drive(&mut self) -> Result<(), String> {
        loop {
            let ready = self.node.ready();
            if ready.is_empty() {
                return Ok(());
            }
            self.handle(&ready).await?;
            self.node.advance(&ready)?;
        }
    }

    async fn handle(&mut self, ready: &Ready) -> Result<(), String> {
        if let Some(role) = ready.role_changed {
            log::info!("raft group {}: now {role:?} in term {} (leader {:?})", self.node.id(), self.node.term(), self.node.leader());
        }
        if let Some(role) = ready.role_changed
            && role != Role::Leader
        {
            for (_, (_, w)) in std::mem::take(&mut self.waiting) {
                let _ = w.send(Err(GroupError::Lost));
            }
            for (_, (_, w)) in std::mem::take(&mut self.reads) {
                let _ = w.send(Err(GroupError::NotLeader { leader: self.node.leader() }));
            }
        }
        // 1. Durable first, off the runtime's threads.
        if let Some((meta, data)) = &ready.snapshot {
            self.machine.lock().unwrap().restore(meta, data)?;
        }
        let mut store = self.store.take().ok_or("internal: the raft store is gone")?;
        // Only what storage needs crosses to the blocking thread.
        let (snapshot, keeps_log, truncate_from, entries, hard_state) =
            (ready.snapshot.clone(), ready.snapshot_keeps_log, ready.truncate_from, ready.entries.clone(), ready.hard_state);
        let nothing = snapshot.is_none() && truncate_from.is_none() && entries.is_empty() && hard_state.is_none();
        let (store, result) = if nothing {
            (store, Ok(()))
        } else {
            tokio::task::spawn_blocking(move || {
                let r = store.persist_parts(snapshot.as_ref(), keeps_log, truncate_from, &entries, hard_state.as_ref());
                (store, r)
            })
            .await
            .map_err(|e| format!("the raft store's thread failed: {e}"))?
        };
        self.store = Some(store);
        result?;
        // 2. Then the messages.
        for (to, m) in &ready.messages {
            self.transport.send(*to, m.clone());
        }
        // Forwarded proposals the leader placed: they wait for their entry
        // like the leader's own (before the entries below, which may
        // include them).
        for p in &ready.proposed {
            let Some((_, w)) = self.forwarded.remove(&p.ctx) else { continue };
            if p.index == 0 {
                let _ = w.send(Err(GroupError::NotLeader { leader: self.node.leader() }));
            } else if p.index <= self.machine_applied {
                // Already applied here before the answer arrived.
                let ours = self.node.log().term(p.index) == Some(p.term);
                let _ = w.send(if ours { Ok(p.index) } else { Err(GroupError::Lost) });
            } else {
                self.waiting.insert(p.index, (p.term, w));
            }
        }
        // 3. Then the committed entries, in order, to the apply task.
        for e in &ready.committed {
            self.apply_tx.send(e.clone()).map_err(|_| "the apply task stopped".to_string())?;
        }
        // Snapshots peers asked for.
        for to in &ready.snapshot_wanted {
            // A witness holds no data: its snapshot is the position alone.
            if self.witnesses.contains(to) {
                let index = self.machine_applied;
                let term = self.node.log().term(index).unwrap_or(self.node.log().snapshot_term());
                let meta = SnapshotMeta { index, term, config: self.node.config().clone() };
                self.node.send_snapshot(*to, meta, Vec::new());
                continue;
            }
            // A machine that cannot snapshot leaves the follower to be
            // relocated from a backup; the leader goes on.
            let data = match self.machine.lock().unwrap().snapshot() {
                Ok(d) => d,
                Err(e) => {
                    log::warn!("raft group {}: peer {to} needs a snapshot: {e}", self.node.id());
                    continue;
                }
            };
            let index = self.node.log().applied();
            let term = self.node.log().term(index).unwrap_or(self.node.log().snapshot_term());
            let meta = SnapshotMeta { index, term, config: self.node.config().clone() };
            self.node.send_snapshot(*to, meta, data);
        }
        // Reads: their index known now, answered once applied through it.
        for r in &ready.reads {
            if let Some(slot) = self.reads.get_mut(&r.ctx) {
                slot.0 = Some(r.index);
            }
        }
        self.answer_reads();
        Ok(())
    }

    /// Reads whose index the apply task has reached.
    fn answer_reads(&mut self) {
        let applied = self.machine_applied;
        let done: Vec<u64> = self.reads.iter().filter(|(_, (i, _))| i.is_some_and(|i| i <= applied)).map(|(c, _)| *c).collect();
        for c in done {
            if let Some((Some(i), w)) = self.reads.remove(&c) {
                let _ = w.send(Ok(i));
            }
        }
    }

    /// The apply task applied entry `index` of `term`: its proposal (if
    /// it is ours, and the entry is the one we appended) and the reads
    /// waiting for it are answered.
    fn applied(&mut self, index: Index, term: Term) {
        self.machine_applied = self.machine_applied.max(index);
        if let Some((t, w)) = self.waiting.remove(&index) {
            let _ = w.send(if t == term { Ok(index) } else { Err(GroupError::Lost) });
        }
        // Anything waiting below an applied index whose entry was replaced.
        let stale: Vec<Index> = self.waiting.range(..index).map(|(i, _)| *i).collect();
        for i in stale {
            if let Some((_, w)) = self.waiting.remove(&i) {
                let _ = w.send(Err(GroupError::Lost));
            }
        }
        self.answer_reads();
    }

    fn publish_status(&self) {
        let mut s = self.status.lock().unwrap();
        s.role = Some(self.node.role());
        s.term = self.node.term();
        s.leader = self.node.leader();
        s.committed = self.node.log().committed();
        s.applied = self.machine_applied;
        s.last_index = self.node.log().last_index();
        s.voters = self.node.config().voters.iter().copied().collect();
        s.learners = self.node.config().learners.iter().copied().collect();
        s.halted = self.halted.clone();
        s.witness = self.node.is_witness();
        s.serves = self.node.serves();
    }
}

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
//! a proposal still waiting fails (`Lost`); its entry may still commit under
//! the next leader, and the state machine applies it then, which is why
//! commands carry their origin (the plan's "outcomes are decided by log id,
//! never TxId"). One that any member may make ([`Group::propose_any`]) waits
//! through the change instead, for [`FORWARD_TICKS`]: the next leader has
//! the entry after a planned step-down ([`Group::step_down`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use rasterizeddb_raft::{Config, Entry, EntryData, Index, LeaseTiming, Message, NodeId, RaftNode, Ready, Role, SnapshotMeta, Term, Timing};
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
    /// The last index applied and the machine's *point* there: what it
    /// keeps besides the data (certified replication's window), which a
    /// snapshot carries.
    fn point(&mut self) -> (Index, Vec<u8>);
    /// The newest point at or below `at_most` the machine could restart
    /// from with the log cut there, if it has one.
    fn checkpoint(&mut self, at_most: Index) -> Option<(Index, Vec<u8>)>;
    /// Takes a snapshot a leader sent (fetched whole beforehand, through
    /// [`Snapshots::fetch`]); the group restarts the process once it is
    /// persisted ([`Snapshots::restart`]).
    fn restore(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String>;
    /// At start, when the log begins after a snapshot: its point.
    fn resume(&mut self, _meta: &SnapshotMeta, _data: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

/// A boxed future, for the [`Snapshots`] seam.
pub type BoxFuture<T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send>>;

/// What in-band snapshots and compaction need of the node around the
/// group (`raft_snapshot`): the data's copy, its fetch, its durability,
/// and the restart that installs a fetched copy.
pub trait Snapshots: Send + Sync + 'static {
    /// The data as of at least `index` (the machine's `point` there): the
    /// descriptor a `Snapshot` message carries.
    fn build(&self, index: Index, point: Vec<u8>) -> BoxFuture<Result<Vec<u8>, String>>;
    /// Fetches what a descriptor names from `from`, verified.
    fn fetch(&self, from: NodeId, data: Vec<u8>) -> BoxFuture<Result<(), String>>;
    /// Makes everything applied so far durable, so the log may be cut.
    fn make_durable(&self) -> BoxFuture<Result<(), String>>;
    /// Restarts the process to install the snapshot just persisted.
    fn restart(&self);
}

/// How a group runs, besides its members.
#[derive(Clone, Default)]
pub struct Options {
    pub leadership: Leadership,
    /// Entries kept behind a compaction point (and the log is cut once it
    /// holds twice that); 0: the log is never cut.
    pub log_keep: u64,
    /// In-band snapshots; without, a follower the log no longer covers is
    /// relocated by hand.
    pub snapshots: Option<Arc<dyn Snapshots>>,
    /// How this node leases when it leads (`--raft-reads lease`); `None`:
    /// it takes no lease. It promises to other leaders either way.
    pub lease: Option<LeaseTiming>,
    /// This node joins a running group (`--raft-join`): it takes nothing
    /// but a snapshot first. The group's log may begin at 1 and still not
    /// say how its data came to be (a member may have started on a copy).
    pub joining: bool,
    /// Nodes of the group this one split off from: they may go on sending
    /// to it, and what they send is of another log.
    pub refused: Vec<NodeId>,
}

/// The clock leases are measured by, in milliseconds: monotonic, and
/// counting the time the machine was suspended (`Instant` does not on
/// Linux, and a leader that woke up would believe its old lease). A virtual
/// machine whose clock is stopped with it and not moved on when it resumes
/// is beyond this and beyond the drift bound: `--raft-reads quorum` there.
pub fn clock_ms() -> u64 {
    #[cfg(unix)]
    {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        const CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;
        // Counts sleep where `CLOCK_BOOTTIME` is not known (macOS).
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC;
        let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `t` is a valid timespec for the call to fill.
        if unsafe { libc::clock_gettime(CLOCK, &mut t) } == 0 {
            return t.tv_sec as u64 * 1_000 + t.tv_nsec as u64 / 1_000_000;
        }
    }
    static START: std::sync::LazyLock<std::time::Instant> = std::sync::LazyLock::new(std::time::Instant::now);
    START.elapsed().as_millis() as u64 + 1
}

/// What the group's loop publishes for reads that do not go through it.
///
/// The loop writes it before it sends any message of the turn that changed
/// it, so once another node could have learned that this one stepped down,
/// no reader finds the old lease here.
#[derive(Default)]
pub struct ReadView {
    /// The lease's end by [`clock_ms`]; 0: none.
    until: AtomicU64,
    /// This node leads and serves.
    serves: AtomicBool,
    committed: AtomicU64,
    applied: AtomicU64,
    /// This node leads and has applied everything earlier leaders
    /// committed: what a write reads here is current.
    caught_up: AtomicBool,
    /// A follower has asked this node for a read point, so followers serve
    /// reads: one may have shown an entry this node's own commit has not
    /// finished yet, and a read here must then wait for it.
    follower_reads: AtomicBool,
    /// Why this replica halted. Set before the group's loop takes its next
    /// turn ([`Group::halt`]).
    halted: std::sync::OnceLock<String>,
}

impl ReadView {
    /// Why this replica halted, if it did: it takes no proposal and serves
    /// no read until it is restarted.
    pub fn halted(&self) -> Option<&str> {
        self.halted.get().map(String::as_str)
    }

    /// Whether this node holds its lease now. The clock is read before the
    /// lease: a reader held up in between finds a lease that was good when
    /// it was read, which is all a read needs (it began before that).
    pub fn leased(&self) -> bool {
        let now = clock_ms();
        std::sync::atomic::fence(Ordering::SeqCst);
        now < self.until.load(Ordering::SeqCst) && self.halted().is_none()
    }

    pub fn serves(&self) -> bool {
        self.serves.load(Ordering::SeqCst) && self.halted().is_none()
    }

    /// Whether this node leads and has applied what earlier leaders
    /// committed.
    pub fn caught_up(&self) -> bool {
        self.caught_up.load(Ordering::SeqCst)
    }

    /// Whether everything a follower may have shown is visible here too.
    pub fn settled(&self) -> bool {
        if !self.follower_reads.load(Ordering::SeqCst) {
            return true;
        }
        let committed = self.committed.load(Ordering::SeqCst);
        self.applied.load(Ordering::SeqCst) >= committed && super::raft_apply::settled_through(committed)
    }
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
    /// This replica halted while the caller waited: unknown, as `Lost`.
    Halted(String),
    /// This replica had halted already: nothing was appended.
    Refused(String),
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
    /// Where the log begins: the last compaction or installed snapshot.
    pub snapshot_index: Index,
    pub last_index: Index,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    /// On the leader: how far each other member's log is known to match.
    pub matched: BTreeMap<NodeId, Index>,
    pub halted: Option<String>,
    /// This node is a witness: it votes and keeps the log, holds no data.
    pub witness: bool,
    /// This node leads and takes proposals and reads (a witness leading
    /// only to hand over does not).
    pub serves: bool,
    /// Milliseconds left of this leader's lease; `None`: it holds none.
    pub lease_ms: Option<u64>,
    /// Another member holds data: a voter that is no witness, or a learner.
    pub others_hold_data: bool,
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
    /// A snapshot built for followers that need one.
    SnapshotBuilt(Result<(Index, Vec<u8>), String>),
    /// A leader's snapshot fetched whole (the message to hand Raft), or why not.
    SnapshotFetched(Result<Message, String>),
    /// A compaction point, synced and settled (or none this time).
    Compact(Option<(Index, Vec<u8>)>),
}

/// A handle on a running group.
#[derive(Clone)]
pub struct Group {
    events: mpsc::Sender<Event>,
    status: Arc<std::sync::Mutex<Status>>,
    reads: Arc<ReadView>,
    witnesses: Arc<Vec<NodeId>>,
    /// Held by a [`Group::step_down`]: the stop asks from two places, and one
    /// transfer goes on at a time.
    stepping_down: Arc<tokio::sync::Mutex<()>>,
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
        mut machine: Box<dyn StateMachine>,
        transport: Arc<dyn Transport>,
        options: Options,
    ) -> Group {
        let leadership = options.leadership.clone();
        // The log begins after the restored snapshot: the machine's point
        // there (certified replication's window) comes back first.
        let resumed = match &restored.snapshot {
            Some((meta, data)) => machine.resume(meta, data),
            None => Ok(()),
        };
        let machine: Arc<std::sync::Mutex<Box<dyn StateMachine>>> = Arc::new(std::sync::Mutex::new(machine));
        let config = restored.snapshot.as_ref().map_or(initial, |(m, _)| m.config.clone());
        let restored_applied = restored.snapshot.as_ref().map_or(0, |(m, _)| m.index);
        let seed = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ std::process::id() as u64;
        let mut node = RaftNode::new(id, restored.hard, restored.log, config, timing, seed);
        node.set_leadership(leadership.witnesses.iter().copied(), leadership.preferred);
        if let Some(timing) = options.lease {
            node.set_lease_timing(timing);
        }
        // From here this node withholds its vote for a while: it may have
        // promised a leader before it stopped.
        node.set_clock(clock_ms());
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
                    if events.send(event).await.is_err() {
                        return;
                    }
                    if failed {
                        // Nothing after it is applied. Taken all the same: the
                        // group may hand over more before it reads the reason,
                        // and halted with "the apply task stopped" instead.
                        while apply_rx.recv().await.is_some() {}
                        return;
                    }
                }
            });
        }
        let status = Arc::new(std::sync::Mutex::new(Status { id, ..Default::default() }));
        let view = Arc::new(ReadView::default());
        let runner = Runner {
            view: view.clone(),
            settled_term: 0,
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
            // Not from 1 again after a restart: an answer to the process
            // before would be taken for one to this process's proposal.
            next_forward: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64),
            ticks: 0,
            status: status.clone(),
            halted: resumed.err().map(|e| format!("could not resume from the raft snapshot: {e}")),
            witnesses: leadership.witnesses.clone(),
            options,
            events: tx.clone(),
            built: None,
            building: false,
            build_failed_at: None,
            snapshot_peers: std::collections::BTreeSet::new(),
            fetching: None,
            compacting: false,
        };
        if let Some(why) = &runner.halted {
            let _ = view.halted.set(why.clone());
        }
        log::info!(
            "raft group {id}: starting with voters {:?}{}{}",
            runner.node.config().voters,
            if leadership.witnesses.is_empty() { String::new() } else { format!(", witnesses {:?}", leadership.witnesses) },
            leadership.preferred.map_or(String::new(), |p| format!(", preferred leader {p}"))
        );
        tokio::spawn(runner.run(rx, tx.clone()));
        Group { events: tx, status, reads: view, witnesses: Arc::new(leadership.witnesses), stepping_down: Default::default() }
    }

    /// A peer's message.
    pub async fn deliver(&self, m: Message) {
        let _ = self.events.send(Event::Message(m)).await;
    }

    /// Halts this replica: from this call on it takes no proposal and serves
    /// no read, and the group's loop gives up its part in the group at its
    /// next turn, a tick away at most, so that another member leads. Until a
    /// restart.
    pub fn halt(&self, why: String) {
        let _ = self.reads.halted.set(why);
    }

    fn admits(&self) -> Result<(), GroupError> {
        self.reads.halted().map_or(Ok(()), |why| Err(GroupError::Refused(why.to_string())))
    }

    /// Proposes `command`; resolves once it is applied here.
    pub async fn propose(&self, command: Vec<u8>) -> Result<Index, GroupError> {
        self.admits()?;
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::Propose(command, tx)).await.map_err(|_| GroupError::Refused("the group stopped".into()))?;
        rx.await.map_err(|_| GroupError::Lost)?
    }

    /// Proposes `command` from any member, leader or not (certified
    /// replication): a follower forwards it to its leader. Resolves once the
    /// entry is applied here, like [`Self::propose`]. `Lost` means the
    /// outcome is unknown: the entry may still commit and apply.
    pub async fn propose_any(&self, command: Vec<u8>) -> Result<Index, GroupError> {
        self.admits()?;
        let (tx, rx) = oneshot::channel();
        self.events.send(Event::ProposeAny(command, tx)).await.map_err(|_| GroupError::Refused("the group stopped".into()))?;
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

    /// The voters that hold no data, as this node was told.
    pub fn witnesses(&self) -> &[NodeId] {
        &self.witnesses
    }

    /// What this node may serve without a turn of the group's loop.
    pub fn reads(&self) -> &ReadView {
        &self.reads
    }

    pub fn status(&self) -> Status {
        self.status.lock().unwrap().clone()
    }

    /// Hands leadership to another voter before this node stops: to the one
    /// whose log is furthest, and when it does not take it within about a
    /// second (it may be down), to the next. Witnesses hold no data and are
    /// not asked. Returns whether this node does not lead any more, after
    /// `limit` at the latest; at once when it does not lead, or when no
    /// voter can take over.
    pub async fn step_down(&self, limit: std::time::Duration) -> bool {
        /// Raft gives a transfer up after its shortest election timeout, ten
        /// ticks; a little more, so that the next one is taken.
        const ONE_TRY: std::time::Duration = std::time::Duration::from_millis(1_200);

        let deadline = tokio::time::Instant::now() + limit;
        let Ok(_one) = tokio::time::timeout_at(deadline, self.stepping_down.lock()).await else {
            return self.status().role != Some(Role::Leader);
        };
        let mut asked: Vec<NodeId> = Vec::new();
        loop {
            let status = self.status();
            if status.role != Some(Role::Leader) {
                return true;
            }
            let next = successor(&status, self.witnesses(), &asked);
            let Some(next) = next.filter(|_| tokio::time::Instant::now() < deadline) else {
                return false;
            };
            asked.push(next);
            log::info!("raft group {}: this node stops; handing leadership to {next}", status.id);
            match tokio::time::timeout_at(deadline, self.transfer_leader(next)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    log::warn!("raft group {}: leadership could not be handed to {next}: {e:?}", status.id);
                    continue;
                }
                Err(_) => return false,
            }
            let until = deadline.min(tokio::time::Instant::now() + ONE_TRY);
            while tokio::time::Instant::now() < until {
                if self.status().role != Some(Role::Leader) {
                    return true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
    }
}

/// The voter to hand leadership to: of those not asked yet, the one whose
/// log is known to match furthest. Not a witness, and not one nothing is
/// known of (it has not answered this leader).
fn successor(status: &Status, witnesses: &[NodeId], asked: &[NodeId]) -> Option<NodeId> {
    status
        .voters
        .iter()
        .filter(|v| **v != status.id && !witnesses.contains(v) && !asked.contains(v))
        .filter_map(|v| status.matched.get(v).filter(|m| **m > 0).map(|m| (*m, *v)))
        .max()
        .map(|(_, v)| v)
}

/// A proposal whose entry has its place in the log.
struct Waiter {
    /// The term the entry was appended in.
    term: Term,
    /// Waits through a change of leader (`propose_any`).
    stays: bool,
    /// The tick it is given up at; set when this node's role or its term
    /// changed.
    until: Option<u64>,
    answer: oneshot::Sender<Result<Index, GroupError>>,
}

struct Runner {
    view: Arc<ReadView>,
    /// The last term whose earlier entries were all found settled here.
    settled_term: Term,
    node: RaftNode,
    store: Option<RaftStore>,
    machine: Arc<std::sync::Mutex<Box<dyn StateMachine>>>,
    /// Committed entries, in order, to the apply task.
    apply_tx: mpsc::UnboundedSender<Entry>,
    /// The highest index the apply task has applied: what proposals and
    /// reads are answered by (the core's own applied index runs ahead of it).
    machine_applied: Index,
    transport: Arc<dyn Transport>,
    /// Proposals by index.
    waiting: BTreeMap<Index, Waiter>,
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
    options: Options,
    /// For tasks of the runner's own (builds, fetches, compactions).
    events: mpsc::Sender<Event>,
    /// The snapshot built last, offered to every follower that needs one.
    built: Option<(SnapshotMeta, Vec<u8>)>,
    building: bool,
    /// The tick a build last failed at: the next waits a while.
    build_failed_at: Option<u64>,
    /// Followers waiting for a snapshot.
    snapshot_peers: std::collections::BTreeSet<NodeId>,
    /// The snapshot being fetched here, by its descriptor.
    fetching: Option<Vec<u8>>,
    compacting: bool,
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
            self.halt_if_asked();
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
                self.halt_if_asked();
                if let Some(why) = &self.halted {
                    self.refuse(more, why.clone());
                    continue;
                }
                self.on_event(more);
            }
            if self.halted.is_none()
                && let Err(e) = self.drive().await
            {
                self.halt(e);
            }
            self.publish_view();
            self.publish_status();
        }
    }

    fn halt_if_asked(&mut self) {
        if self.halted.is_none()
            && let Some(why) = self.view.halted().map(str::to_string)
        {
            self.halt(why);
        }
    }

    /// Stops this replica's part in the group until a restart, and answers
    /// everyone who waits.
    fn halt(&mut self, why: String) {
        log::error!("raft group {} halted: {why}", self.node.id());
        self.halted = Some(why.clone());
        let _ = self.view.halted.set(why.clone());
        // Before the answers: who gets one must not find this node still
        // leading (`Database::finish_prepared`).
        self.publish_view();
        self.publish_status();
        for (_, w) in std::mem::take(&mut self.waiting) {
            let _ = w.answer.send(Err(GroupError::Halted(why.clone())));
        }
        // No tick gives these up any more.
        for (_, (_, w)) in std::mem::take(&mut self.forwarded) {
            let _ = w.send(Err(GroupError::Halted(why.clone())));
        }
        for (_, (_, w)) in std::mem::take(&mut self.reads) {
            let _ = w.send(Err(GroupError::Halted(why.clone())));
        }
    }

    fn refuse(&self, event: Event, why: String) {
        let e = GroupError::Refused(why);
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
        // Read after the event was received: a promise made to a request in
        // it begins no earlier than the request was sent.
        self.node.set_clock(clock_ms());
        if let Event::Message(Message::ReadIndex { .. }) = &event {
            self.view.follower_reads.store(true, Ordering::SeqCst);
        }
        match event {
            Event::Applied(index, term) => self.applied(index, term),
            Event::ApplyFailed(e) => self.halt(e),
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
                // One that waited for the next leader to commit its entry. A
                // later term is such a change too: a follower that hears of
                // the next leader stays a follower, so no change of its own
                // role tells it, and where that leader's log is shorter
                // nothing may come to the entry's place for ever.
                let (ticks, term) = (self.ticks, self.node.term());
                for w in self.waiting.values_mut().filter(|w| w.term < term) {
                    w.until.get_or_insert(ticks + FORWARD_TICKS);
                }
                // A committed one only waits for the apply, which answers it.
                let committed = self.node.log().committed();
                let expired: Vec<Index> = self
                    .waiting
                    .iter()
                    .filter(|(i, w)| **i > committed && w.until.is_some_and(|t| ticks > t))
                    .map(|(i, _)| *i)
                    .collect();
                for i in expired {
                    if let Some(w) = self.waiting.remove(&i) {
                        let _ = w.answer.send(Err(GroupError::Lost));
                    }
                }
                if self.ticks % 50 == 0 {
                    self.offer_to_joining();
                    self.maybe_compact();
                }
            }
            Event::SnapshotBuilt(result) => {
                self.building = false;
                match result {
                    Ok((index, data)) => {
                        let log = self.node.log();
                        let term = if index == log.snapshot_index() { Some(log.snapshot_term()) } else { log.term(index) };
                        match term {
                            Some(term) => {
                                let meta = SnapshotMeta { index, term, config: self.node.config_at(index).clone() };
                                self.built = Some((meta, data));
                                self.offer_snapshots();
                            }
                            None => log::warn!("raft group {}: a snapshot built at {index} is no longer in the log", self.node.id()),
                        }
                    }
                    Err(e) => {
                        self.build_failed_at = Some(self.ticks);
                        log::warn!("raft group {}: followers {:?} need a snapshot, and it could not be built: {e}", self.node.id(), self.snapshot_peers);
                    }
                }
            }
            Event::SnapshotFetched(result) => {
                self.fetching = None;
                match result {
                    Ok(m) => {
                        if let Err(e) = self.node.step(m) {
                            log::error!("raft group {}: {e}", self.node.id());
                        }
                    }
                    Err(e) => log::warn!("raft group {}: fetching the leader's snapshot failed: {e}; it will be sent again", self.node.id()),
                }
            }
            Event::Compact(point) => {
                self.compacting = false;
                if let Some((index, point)) = point
                    && let Err(e) = self.compact(index, point)
                {
                    self.halt(format!("compacting its log: {e}"));
                }
            }
            Event::Message(m) if self.options.refused.contains(&m.from()) && !self.node.config().contains(m.from()) => {}
            Event::Message(Message::Append { .. }) if self.options.joining && self.node.log().snapshot_index() == 0 => {}
            Event::Message(Message::Snapshot { term, from, meta, data })
                if !data.is_empty() && !self.node.is_witness() && meta.index > self.node.log().committed() =>
            {
                // Fetched whole before Raft sees it: the core installs a
                // snapshot the moment it steps one.
                let Some(snapshots) = self.options.snapshots.clone() else {
                    log::warn!("raft group {}: the leader sent a snapshot and this node cannot take one", self.node.id());
                    return;
                };
                if self.fetching.is_some() {
                    return;
                }
                self.fetching = Some(data.clone());
                let events = self.events.clone();
                tokio::spawn(async move {
                    let m = Message::Snapshot { term, from, meta, data: data.clone() };
                    let result = snapshots.fetch(from, data).await.map(|()| m);
                    let _ = events.send(Event::SnapshotFetched(result)).await;
                });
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
                    self.waiting.insert(index, Waiter { term, stays: false, until: None, answer: w });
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
                    self.waiting.insert(index, Waiter { term, stays: false, until: None, answer: w });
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
            self.publish_view();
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
            let until = self.ticks + FORWARD_TICKS;
            for (index, mut w) in std::mem::take(&mut self.waiting) {
                if w.stays {
                    // Applied under the next leader, or replaced by it: both
                    // are seen here (`applied`).
                    w.until.get_or_insert(until);
                    self.waiting.insert(index, w);
                } else {
                    let _ = w.answer.send(Err(GroupError::Lost));
                }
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
        // A snapshot installed with data: the process restarts to swap it
        // in (`raft_snapshot::finish_install`); nothing more is applied to
        // the old data.
        if ready.snapshot.as_ref().is_some_and(|(_, d)| !d.is_empty())
            && !self.node.is_witness()
            && let Some(snapshots) = &self.options.snapshots
        {
            snapshots.restart();
        }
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
            } else if self.waiting.get(&p.index).is_some_and(|w| w.term > p.term) {
                // A later leader has put another entry there.
                let _ = w.send(Err(GroupError::Lost));
            } else {
                let stays = !super::certified::leader_wait().is_zero();
                self.waiting.insert(p.index, Waiter { term: p.term, stays, until: None, answer: w });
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
                let meta = SnapshotMeta { index, term, config: self.node.config_at(index).clone() };
                self.node.send_snapshot(*to, meta, Vec::new());
                continue;
            }
            self.snapshot_peers.insert(*to);
        }
        if !ready.snapshot_wanted.is_empty() {
            self.offer_snapshots();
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

    /// A learner nothing is known to match yet (it joins, `Options::joining`,
    /// or a snapshot sent to it was lost) is offered a snapshot, whatever
    /// the log still holds.
    fn offer_to_joining(&mut self) {
        if !self.node.serves() {
            return;
        }
        for id in self.behind_from_the_start() {
            self.snapshot_peers.insert(id);
        }
        self.offer_snapshots();
    }

    fn behind_from_the_start(&self) -> Vec<NodeId> {
        let learners = &self.node.config().learners;
        self.node.followers_matched().into_iter().filter(|(id, m)| *m == 0 && learners.contains(id)).map(|(id, _)| id).collect()
    }

    /// Sends the built snapshot to every follower waiting for one, or
    /// starts a build. A built snapshot serves while the log still holds
    /// its index's entry (the follower goes on from there).
    fn offer_snapshots(&mut self) {
        if self.snapshot_peers.is_empty() {
            return;
        }
        if let Some((meta, data)) = &self.built {
            let log = self.node.log();
            let usable = meta.index == log.snapshot_index() || (meta.index > log.snapshot_index() && log.term(meta.index) == Some(meta.term));
            if usable {
                let (meta, data) = (meta.clone(), data.clone());
                for to in std::mem::take(&mut self.snapshot_peers) {
                    self.node.send_snapshot(to, meta.clone(), data.clone());
                }
                return;
            }
            self.built = None;
        }
        // A witness has no data to copy: the follower waits for a data
        // node to lead (the witness hands over as soon as one catches up).
        if self.node.is_witness() {
            log::warn!("raft group {}: followers {:?} need a snapshot, which a witness cannot build", self.node.id(), self.snapshot_peers);
            self.snapshot_peers.clear();
            return;
        }
        let Some(snapshots) = self.options.snapshots.clone() else {
            log::warn!(
                "raft group {}: followers {:?} need a snapshot, which this node cannot build; relocate them from a backup",
                self.node.id(),
                self.snapshot_peers
            );
            self.snapshot_peers.clear();
            return;
        };
        // A failed build is retried after 30 s, not on every ask.
        if self.building || self.build_failed_at.is_some_and(|at| self.ticks < at + 300) {
            return;
        }
        self.building = true;
        let (machine, events) = (self.machine.clone(), self.events.clone());
        tokio::spawn(async move {
            let (index, point) = tokio::task::block_in_place(|| machine.lock().unwrap().point());
            let result = snapshots.build(index, point).await.map(|data| (index, data));
            let _ = events.send(Event::SnapshotBuilt(result)).await;
        });
    }

    /// Starts a compaction when the log holds more than twice what it
    /// keeps: through a machine checkpoint at most `log_keep` entries
    /// behind the end, never past what a follower still needs (unless it
    /// is so far behind it will take a snapshot anyway) or past a snapshot
    /// still being sent.
    fn maybe_compact(&mut self) {
        let keep = if self.node.is_witness() { self.options.log_keep.saturating_mul(4) } else { self.options.log_keep };
        if keep == 0 || self.compacting || self.halted.is_some() {
            return;
        }
        let (snap, last) = (self.node.log().snapshot_index(), self.node.log().last_index());
        if last <= snap + 2 * keep {
            return;
        }
        let mut target = self.machine_applied.min(last - keep);
        for (_, matched) in self.node.followers_matched() {
            if matched.saturating_add(10 * keep) >= last {
                target = target.min(matched);
            }
        }
        if let Some((meta, _)) = &self.built
            && (!self.snapshot_peers.is_empty() || !self.behind_from_the_start().is_empty())
        {
            target = target.min(meta.index);
        }
        if target <= snap {
            return;
        }
        let Some(snapshots) = self.options.snapshots.clone() else {
            return;
        };
        self.compacting = true;
        let (machine, events) = (self.machine.clone(), self.events.clone());
        tokio::spawn(async move {
            let point = tokio::task::block_in_place(|| machine.lock().unwrap().checkpoint(target));
            let point = match point {
                Some((index, point)) => {
                    let mut waited = 0;
                    while !super::raft_apply::settled_through(index) && waited < 10_000 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        waited += 1;
                    }
                    match snapshots.make_durable().await {
                        Ok(()) if waited < 10_000 => Some((index, point)),
                        Ok(()) => None,
                        Err(e) => {
                            log::warn!("raft: the data could not be synced for a log compaction: {e}");
                            None
                        }
                    }
                }
                None => None,
            };
            let _ = events.send(Event::Compact(point)).await;
        });
    }

    /// Cuts the log through `index`, whose point the snapshot file keeps.
    fn compact(&mut self, index: Index, point: Vec<u8>) -> Result<(), String> {
        let log = self.node.log();
        if index <= log.snapshot_index() {
            return Ok(());
        }
        let term = log.term(index).ok_or_else(|| format!("entry {index} is not in the log"))?;
        let meta = SnapshotMeta { index, term, config: self.node.config_at(index).clone() };
        let kept = log.slice(index + 1, log.persisted(), usize::MAX);
        let data = super::raft_snapshot::SnapData::Point { point }.encode();
        let store = self.store.as_mut().ok_or("internal: the raft store is gone")?;
        tokio::task::block_in_place(|| -> Result<(), String> {
            store.write_snapshot(&meta, &data)?;
            store.compact(index, term, &kept)
        })?;
        self.node.compact(index)?;
        log::debug!("raft group {}: log compacted through {index} ({} entries kept)", self.node.id(), kept.len());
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
        if let Some(w) = self.waiting.remove(&index) {
            let _ = w.answer.send(if w.term == term { Ok(index) } else { Err(GroupError::Lost) });
        }
        // Anything waiting below an applied index whose entry was replaced.
        let stale: Vec<Index> = self.waiting.range(..index).map(|(i, _)| *i).collect();
        for i in stale {
            if let Some(w) = self.waiting.remove(&i) {
                let _ = w.answer.send(Err(GroupError::Lost));
            }
        }
        self.answer_reads();
    }

    /// Publishes what reads outside this loop go by ([`ReadView`]). Called
    /// before a ready's messages are sent.
    fn publish_view(&mut self) {
        let lease = if self.halted.is_some() { None } else { self.node.lease() };
        // Everything committed under earlier leaders must be visible here
        // first: applied, and this node's own commits of it finished.
        if self.settled_term != self.node.term()
            && self.node.serves()
            && self.machine_applied >= self.node.term_start()
            && super::raft_apply::settled_through(self.node.term_start())
        {
            self.settled_term = self.node.term();
        }
        let caught_up = self.settled_term == self.node.term();
        let lease = lease.filter(|_| caught_up);
        self.view.caught_up.store(caught_up && self.halted.is_none() && self.node.serves(), Ordering::SeqCst);
        self.view.until.store(lease.map_or(0, |l| l.until_ms), Ordering::SeqCst);
        self.view.serves.store(self.halted.is_none() && self.node.serves(), Ordering::SeqCst);
        self.view.committed.store(self.node.log().committed(), Ordering::SeqCst);
        self.view.applied.store(self.machine_applied, Ordering::SeqCst);
    }

    fn publish_status(&self) {
        let mut s = self.status.lock().unwrap();
        s.role = Some(self.node.role());
        s.term = self.node.term();
        s.leader = self.node.leader();
        s.committed = self.node.log().committed();
        s.applied = self.machine_applied;
        s.snapshot_index = self.node.log().snapshot_index();
        s.last_index = self.node.log().last_index();
        s.voters = self.node.config().voters.iter().copied().collect();
        s.learners = self.node.config().learners.iter().copied().collect();
        s.matched = self.node.followers_matched().into_iter().collect();
        s.halted = self.halted.clone();
        s.witness = self.node.is_witness();
        s.serves = self.halted.is_none() && self.node.serves();
        let config = self.node.config();
        let mut others = config.voters.iter().chain(&config.learners).filter(|id| **id != self.node.id());
        s.others_hold_data = others.any(|id| !self.witnesses.contains(id));
        s.lease_ms = self.view.until.load(Ordering::SeqCst).checked_sub(clock_ms()).filter(|ms| *ms > 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};

    /// The commands a member applied, in order.
    type Applied = Arc<Mutex<Vec<String>>>;

    /// Keeps what it is given.
    struct Keeps(Applied);

    impl StateMachine for Keeps {
        fn apply(&mut self, _index: Index, command: &[u8]) -> Result<(), String> {
            self.0.lock().unwrap().push(String::from_utf8_lossy(command).into_owned());
            Ok(())
        }

        fn point(&mut self) -> (Index, Vec<u8>) {
            (0, Vec::new())
        }

        fn checkpoint(&mut self, _at_most: Index) -> Option<(Index, Vec<u8>)> {
            None
        }

        fn restore(&mut self, _meta: &SnapshotMeta, _data: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }

    /// Delivers in order, on a task per member; a member cut off gets and
    /// sends nothing, and a muted one's appends are lost.
    struct Wire {
        from: NodeId,
        cut: Arc<Vec<AtomicBool>>,
        mute: Arc<Vec<AtomicBool>>,
        to: Arc<OnceLock<Vec<mpsc::UnboundedSender<Message>>>>,
    }

    impl Transport for Wire {
        fn send(&self, to: NodeId, message: Message) {
            let cut = |id: NodeId| self.cut[id as usize - 1].load(Ordering::SeqCst);
            if cut(self.from) || cut(to) {
                return;
            }
            let mute = self.mute[self.from as usize - 1].load(Ordering::SeqCst);
            if mute && matches!(message, Message::Append { .. }) {
                return;
            }
            if let Some(all) = self.to.get() {
                let _ = all[to as usize - 1].send(message);
            }
        }
    }

    struct Three {
        groups: Vec<Group>,
        applied: Vec<Applied>,
        cut: Arc<Vec<AtomicBool>>,
        mute: Arc<Vec<AtomicBool>>,
        _dirs: Vec<tempfile::TempDir>,
    }

    fn three() -> Three {
        three_timed([10; 3])
    }

    /// Each member with its own election timeout, in ticks.
    fn three_timed(election: [u32; 3]) -> Three {
        let cut = Arc::new((0..3).map(|_| AtomicBool::new(false)).collect::<Vec<_>>());
        let mute = Arc::new((0..3).map(|_| AtomicBool::new(false)).collect::<Vec<_>>());
        let wires = Arc::new(OnceLock::new());
        let (mut groups, mut applied, mut dirs, mut senders) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for id in 1..=3u64 {
            let dir = tempfile::tempdir().unwrap();
            let (store, restored) = RaftStore::open(dir.path()).unwrap();
            let kept = Applied::default();
            let group = Group::start(
                id,
                store,
                restored,
                Config::new([1, 2, 3]),
                Timing { election: election[id as usize - 1], ..Default::default() },
                Box::new(Keeps(kept.clone())),
                Arc::new(Wire { from: id, cut: cut.clone(), mute: mute.clone(), to: wires.clone() }),
                Options::default(),
            );
            let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
            let to = group.clone();
            tokio::spawn(async move {
                while let Some(m) = rx.recv().await {
                    to.deliver(m).await;
                }
            });
            senders.push(tx);
            groups.push(group);
            applied.push(kept);
            dirs.push(dir);
        }
        assert!(wires.set(senders).is_ok());
        Three { groups, applied, cut, mute, _dirs: dirs }
    }

    impl Three {
        /// The member every member not cut off follows, which serves.
        async fn leader(&self) -> usize {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let at = |i: usize| self.groups[i].status();
                let live: Vec<usize> = (0..3).filter(|i| !self.cut[*i].load(Ordering::SeqCst)).collect();
                if let Some(&l) = live.iter().find(|i| at(**i).role == Some(Role::Leader) && at(**i).serves)
                    && live.iter().all(|i| at(*i).leader == Some(l as u64 + 1))
                {
                    return l;
                }
                assert!(Instant::now() < deadline, "no leader");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    async fn within<T>(what: &str, secs: u64, f: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(secs), f).await.unwrap_or_else(|_| panic!("{what} took over {secs} s"))
    }

    /// Runs `attempt` until it is `Some`. On a busy machine leadership moves
    /// by itself, a second without the leader's word being enough; an attempt
    /// that this happened to shows nothing and is `None`.
    async fn undisturbed<T, F: Future<Output = Option<T>>>(attempt: impl Fn() -> F) -> T {
        for _ in 0..10 {
            if let Some(done) = attempt().await {
                return done;
            }
        }
        panic!("leadership moved by itself every time, or what is tested never happens");
    }

    /// Whether `g` has led since `term` without a break.
    fn still_leads(g: &Group, term: Term) -> bool {
        let status = g.status();
        status.role == Some(Role::Leader) && status.term == term
    }

    /// Proposals from every member go on while leadership moves. Every one
    /// answered `Ok` is applied once at every member, one answered
    /// `NotLeader` at none, and all apply the same in the same order. `Lost`
    /// promises neither: an election that the old leader did not prepare may
    /// answer it, as on a busy machine.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_leader_that_steps_down_is_followed_and_loses_no_proposal() {
        let three = three();
        let first = three.leader().await;
        let g = &three.groups[first];
        // From here on the leader knows how far a follower came.
        within("a proposal", 60, async {
            for again in 0.. {
                if g.propose_any(format!("one.{again}").into_bytes()).await.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        let mut writers = Vec::new();
        for (member, g) in three.groups.iter().enumerate() {
            let g = g.clone();
            writers.push(tokio::spawn(async move {
                let (mut taken, mut refused) = (Vec::new(), Vec::new());
                for n in 0..40 {
                    for again in 0.. {
                        let command = format!("{member}.{n}.{again}");
                        match g.propose_any(command.clone().into_bytes()).await {
                            Ok(_) => {
                                taken.push(command);
                                break;
                            }
                            Err(GroupError::NotLeader { .. }) => refused.push(command),
                            Err(GroupError::Lost) => {}
                            Err(e) => panic!("{e:?}"),
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                (taken, refused)
            }));
        }
        let term = g.status().term;
        // On a busy machine one it asks may not manage in time.
        within("stepping down", 60, async {
            while !g.step_down(Duration::from_secs(5)).await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        let next = three.leader().await;
        assert!(three.groups[next].status().term > term, "nobody was elected");
        let (mut taken, mut refused) = (Vec::new(), Vec::new());
        for w in writers {
            let (t, r) = within("the writers", 120, w).await.unwrap();
            taken.extend(t);
            refused.extend(r);
        }
        assert_eq!(taken.len(), 120);

        let all = || three.applied.iter().map(|a| a.lock().unwrap().clone()).collect::<Vec<_>>();
        let deadline = Instant::now() + Duration::from_secs(60);
        let applied = loop {
            let applied = all();
            if applied.iter().all(|a| *a == applied[0] && taken.iter().all(|c| a.contains(c))) {
                break applied;
            }
            let missing = applied.iter().map(|a| taken.iter().filter(|c| !a.contains(c)).collect::<Vec<_>>());
            assert!(Instant::now() < deadline, "answered and not applied: {:?}", missing.collect::<Vec<_>>());
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let once: std::collections::HashSet<&String> = applied[0].iter().collect();
        assert_eq!(once.len(), applied[0].len(), "applied twice");
        assert!(refused.iter().all(|c| !once.contains(c)), "refused and applied");
    }

    /// A member that does not lead has nothing to hand over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_follower_has_nothing_to_hand_over() {
        undisturbed(|| async {
            let three = three();
            let g = &three.groups[(three.leader().await + 1) % 3];
            let left = within("a follower", 10, g.step_down(Duration::from_secs(5))).await;
            (g.status().role != Some(Role::Leader)).then(|| assert!(left))
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_voter_that_is_gone_does_not_keep_a_leader_from_stepping_down() {
        let three = three();
        let first = three.leader().await;
        three.cut[(first + 1) % 3].store(true, Ordering::SeqCst);
        let g = &three.groups[first];
        assert!(within("stepping down", 10, g.step_down(Duration::from_secs(5))).await);
        assert_eq!(three.leader().await, (first + 2) % 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_leader_alone_stops_waiting_for_a_successor() {
        let three = three();
        let first = three.leader().await;
        for i in (0..3).filter(|i| *i != first) {
            three.cut[i].store(true, Ordering::SeqCst);
        }
        // It may find by itself that it lost its quorum; bounded either way.
        within("stepping down", 6, three.groups[first].step_down(Duration::from_secs(3))).await;
    }

    /// A leader appends what a follower proposed, says so, and is gone before
    /// anyone has the entries. The next leader's log is shorter, so nothing
    /// comes to the places of most of them: the follower, which stays one,
    /// must still answer every proposer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_forwarded_proposal_the_next_leader_never_had_is_lost_and_does_not_hang() {
        undisturbed(forwarded_and_lost).await;
    }

    async fn forwarded_and_lost() -> Option<()> {
        // The third member campaigns later than the others, so that it
        // follows both leaders.
        let three = three_timed([10, 10, 25]);
        let first = three.leader().await;
        let term = three.groups[first].status().term;
        let asks = if first == 2 { 0 } else { 2 };
        let asker = &three.groups[asks];
        let settled = within("a proposal", 30, asker.propose_any(b"one".to_vec())).await.ok()?;

        const LOST: u64 = 6;
        three.mute[first].store(true, Ordering::SeqCst);
        let waiting: Vec<_> = (0..LOST)
            .map(|_| {
                let g = asker.clone();
                tokio::spawn(async move { g.propose_any(b"lost".to_vec()).await })
            })
            .collect();
        let deadline = Instant::now() + Duration::from_secs(10);
        // Read together: what a log has while its member leads in `term`, it
        // was given by nobody else.
        while three.groups[first].status().last_index < settled + LOST {
            assert!(Instant::now() < deadline || !still_leads(&three.groups[first], term), "the leader never took the proposals");
            if !still_leads(&three.groups[first], term) {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Its answers reach the follower; its entries do not.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let led = still_leads(&three.groups[first], term);
        three.cut[first].store(true, Ordering::SeqCst);
        for w in waiting {
            let answer = within("a proposal of the old leader's", 60, w).await.unwrap();
            assert!(!led || matches!(answer, Err(GroupError::Lost)), "{answer:?}");
        }

        // And the group goes on.
        three.leader().await;
        within("a later proposal", 60, async {
            while let Err(e) = asker.propose_any(b"two".to_vec()).await {
                assert!(matches!(e, GroupError::NotLeader { .. } | GroupError::Lost), "{e:?}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        led.then_some(())
    }

    /// A leader whose data misses an entry halts: at once it takes nothing
    /// more, whoever waits is answered, and another member leads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_leader_told_to_halt_takes_nothing_more_and_is_replaced() {
        undisturbed(halted_while_one_waits).await;
    }

    async fn halted_while_one_waits() -> Option<()> {
        let three = three();
        let first = three.leader().await;
        let g = &three.groups[first];
        let term = g.status().term;
        within("a proposal", 30, g.propose(b"one".to_vec())).await.ok()?;
        // One that waits: its entries reach nobody.
        three.mute[first].store(true, Ordering::SeqCst);
        let last = g.status().last_index;
        let waits = tokio::spawn({
            let g = g.clone();
            async move { g.propose(b"waits".to_vec()).await }
        });
        while g.status().last_index == last {
            if !still_leads(g, term) || waits.is_finished() {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        g.halt("its commit failed".into());
        assert!(!g.reads().serves() && !g.reads().leased());
        assert_eq!(g.propose(b"two".to_vec()).await, Err(GroupError::Refused("its commit failed".into())));
        assert_eq!(g.propose_any(b"two".to_vec()).await, Err(GroupError::Refused("its commit failed".into())));
        let answer = within("the one that waits", 30, waits).await.unwrap();
        // It lost its leadership just before.
        if answer == Err(GroupError::Lost) {
            return None;
        }
        assert_eq!(answer, Err(GroupError::Halted("its commit failed".into())));
        assert_eq!(g.status().halted.as_deref(), Some("its commit failed"));
        assert!(!g.status().serves);
        three.cut[first].store(true, Ordering::SeqCst);
        let next = three.leader().await;
        assert_ne!(next, first);
        within("the next leader's", 30, three.groups[next].propose(b"three".to_vec())).await.ok().map(|_| ())
    }

    #[test]
    fn the_furthest_voter_that_holds_data_succeeds() {
        let status = Status {
            id: 1,
            voters: vec![1, 2, 3, 4, 5],
            matched: [(2, 7), (3, 9), (4, 12), (5, 0), (6, 20)].into(),
            ..Default::default()
        };
        assert_eq!(successor(&status, &[4], &[]), Some(3));
        assert_eq!(successor(&status, &[4], &[3]), Some(2));
        assert_eq!(successor(&status, &[4], &[2, 3]), None);
        assert_eq!(successor(&Status { id: 1, voters: vec![1], ..Default::default() }, &[], &[]), None);
    }
}

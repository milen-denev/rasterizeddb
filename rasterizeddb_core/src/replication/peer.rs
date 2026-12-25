//! One outbound link to one peer.
//!
//! A peer is a handle plus a task. The task owns the connection and does
//! everything: connecting, reading the log, batching, compressing, waiting
//! for the acknowledgement, reconnecting. The commit path does not touch a
//! peer at all. A commit writes its record to the replication log and, once
//! it is durable, moves the node's release mark; each peer's task reads the
//! log from where its peer has got to, up to that mark.
//!
//! ## Why the sender reads the log
//!
//! Records used to reach a peer through a bounded queue filled by the commit
//! path, with the log as the fallback when the queue overflowed. That made
//! two paths with different orders and different failure modes: the queue
//! delivered in arrival order, which is not sequence order; an overflow
//! dropped records and flagged a catch-up from the file; a relayed record
//! that was dropped was never caught up at all. One path cannot disagree with
//! itself. The log is in sequence order, holds everything, and the newest few
//! thousand records are served from memory, so reading it costs what the
//! queue did.
//!
//! ## The peer says where it is
//!
//! What to send next is never this node's guess. Every handshake and every
//! acknowledgement carries the peer's own account of how far it has applied
//! each origin, and the next read starts there. A refused record is therefore
//! sent again, never skipped; a peer that was rewound is followed back.
//!
//! ## Batching
//!
//! Whatever is sendable goes in one frame, up to a record and byte limit,
//! after waiting at most `batch_linger` for more. One TLS record, one round
//! trip and one compression pass are amortised over a batch, and at low load
//! the batch is one record.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use cacheguard::CacheGuard;
use std::time::Duration;

use log::{debug, error, info, warn};
use parking_lot::Mutex;
use rastcp::client::{TcpClient, TcpClientBuilder};

use super::config::{Codec, Compression, NodeId, PeerConfig};
use super::manager::Replication;
use super::protocol::{
    self, ApplyStatus, FrameCodec, FrameKind, Hello, HelloAck, Pull, PushAck, Reader, TxnRecord,
    VectorEntry,
};

/// What a link is doing about its peer's backlog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerState {
    /// Sending, or nothing to send.
    Streaming,
    /// The peer refuses the next transaction (a conflict, a statement that
    /// fails there). Nothing after it can be applied; it is offered again,
    /// less and less often, until someone resolves it.
    Stalled,
    /// The peer needs history this node no longer holds. Nothing is sent:
    /// sending what is left would skip the missing part without a trace.
    NeedsReseed,
}

impl PeerState {
    fn from_wire(byte: u8) -> PeerState {
        match byte {
            1 => PeerState::Stalled,
            2 => PeerState::NeedsReseed,
            _ => PeerState::Streaming,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            PeerState::Streaming => "streaming",
            PeerState::Stalled => "stalled",
            PeerState::NeedsReseed => "needs reseed",
        }
    }
}

/// What the status view shows for one peer.
#[derive(Clone, Debug)]
pub struct PeerSnapshot {
    pub name: String,
    pub address: String,
    pub connected: bool,
    pub paused: bool,
    pub remote_node: NodeId,
    /// Highest locally-originated sequence this peer has confirmed.
    pub acked_seq: u64,
    /// How far behind the local stream that leaves it.
    pub lag: u64,
    /// Records committed here that are not yet free to send to anyone: their
    /// commit is not durable yet.
    pub queued: usize,
    pub records_sent: u64,
    pub batches_sent: u64,
    /// Always zero: nothing is dropped. Kept so the status view's columns do
    /// not move.
    pub dropped: u64,
    pub codec: Codec,
    /// Compressed/uncompressed on the last batch, if it was compressed.
    pub last_ratio: Option<f64>,
    pub last_error: Option<String>,
    pub state: PeerState,
}

/// The handle: what everything other than the peer's own task sees.
pub struct PeerHandle {
    pub name: String,
    address: Mutex<String>,
    paused: AtomicBool,
    connected: AtomicBool,
    stopping: AtomicBool,
    remote_node: AtomicU64,
    /// Padded. This is the one field on the handle written by the ack path and
    /// read by everything else — a genuine cross-thread ping-pong, unlike the
    /// counters below it, which the peer's own task owns outright.
    acked_seq: CacheGuard<AtomicU64>,
    records_sent: AtomicU64,
    batches_sent: AtomicU64,
    /// How many times a link to this peer has been established. One, for a
    /// link that has stayed up since the node started.
    links: AtomicU64,
    state: AtomicU8,
    /// How much of this node's stream the peer reported at the last
    /// handshake that found it ahead of this node's own log. Zero otherwise.
    ahead: AtomicU64,
    /// The statements it knows ([`super::protocol::HelloAck::knows`]), as its
    /// last answer to a greeting said; 0 before the first.
    knows: AtomicU64,
    codec: AtomicU64,
    /// Last observed compression ratio, as `f64` bits. `0` means "not yet".
    last_ratio: AtomicU64,
    last_error: Mutex<Option<String>>,
    compression: Mutex<Option<Compression>>,
    /// Wakes the task out of an idle wait: stopped, resumed, readdressed.
    kick: tokio::sync::Notify,
}

impl std::fmt::Debug for PeerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerHandle")
            .field("name", &self.name)
            .field("address", &*self.address.lock())
            .field("connected", &self.is_connected())
            .finish()
    }
}

impl PeerHandle {
    #[inline]
    pub fn address(&self) -> String {
        self.address.lock().clone()
    }

    /// How many times a link to this peer has been established.
    #[inline]
    pub fn links_established(&self) -> u64 {
        self.links.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
        // Resuming needs no backfill of its own: the task reads the log from
        // where the peer is, and what committed during the pause is there.
        self.kick.notify_waiters();
    }

    #[inline]
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Relaxed)
    }

    /// Ends the peer's task. The handle stays usable but inert.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        self.kick.notify_waiters();
    }

    /// Takes over what the same node has said to another database of this
    /// one: a database that was just made has not greeted it yet.
    pub(super) fn as_known(&self, there: &PeerHandle) {
        // (Its own answer may be there by now.)
        let _ = self.knows.compare_exchange(0, there.knows.load(Ordering::Relaxed), Ordering::Relaxed, Ordering::Relaxed);
    }

    /// Whether it has said that it knows the statements of 1.2.10.
    pub fn knows_1_2_10(&self) -> bool {
        self.knows.load(Ordering::Relaxed) & u64::from(super::protocol::KNOWS_1_2_10) != 0
    }

    pub fn acked_seq(&self) -> u64 {
        self.acked_seq.load(Ordering::Relaxed)
    }

    /// The node id the peer gave in its handshake, or 0 before it has.
    #[inline]
    pub fn remote_node(&self) -> NodeId {
        self.remote_node.load(Ordering::Acquire)
    }

    /// The position a peer reported that this node's own log does not reach,
    /// if the last handshake found one.
    pub fn ahead(&self) -> u64 {
        self.ahead.load(Ordering::Relaxed)
    }

    /// The operator has dealt with [`PeerHandle::ahead`]: try the link again.
    pub fn clear_ahead(&self) {
        self.ahead.store(0, Ordering::Relaxed);
        self.set_state(PeerState::Streaming);
        self.kick.notify_waiters();
    }

    pub fn state(&self) -> PeerState {
        PeerState::from_wire(self.state.load(Ordering::Relaxed))
    }

    fn set_state(&self, state: PeerState) -> bool {
        self.state.swap(state as u8, Ordering::Relaxed) != state as u8
    }

    fn set_error(&self, message: Option<String>) {
        *self.last_error.lock() = message;
    }

    fn set_ratio(&self, ratio: Option<f64>) {
        self.last_ratio
            .store(ratio.map(f64::to_bits).unwrap_or(0), Ordering::Relaxed);
    }

    fn ratio(&self) -> Option<f64> {
        match self.last_ratio.load(Ordering::Relaxed) {
            0 => None,
            bits => Some(f64::from_bits(bits)),
        }
    }

    /// Overrides this link's compression, or clears the override.
    pub fn set_compression(&self, compression: Option<Compression>) {
        *self.compression.lock() = compression;
    }

    pub fn compression_override(&self) -> Option<Compression> {
        *self.compression.lock()
    }

    pub fn set_address(&self, address: String) {
        *self.address.lock() = address;
        // The task reconnects to the new address once the current attempt ends.
        self.kick.notify_waiters();
    }

    pub fn snapshot(&self, local_seq: u64) -> PeerSnapshot {
        let acked = self.acked_seq();
        PeerSnapshot {
            name: self.name.clone(),
            address: self.address(),
            connected: self.is_connected(),
            paused: self.is_paused(),
            remote_node: self.remote_node.load(Ordering::Relaxed),
            acked_seq: acked,
            lag: local_seq.saturating_sub(acked),
            queued: 0,
            records_sent: self.records_sent.load(Ordering::Relaxed),
            batches_sent: self.batches_sent.load(Ordering::Relaxed),
            dropped: 0,
            codec: Codec::from_wire(self.codec.load(Ordering::Relaxed) as u8)
                .unwrap_or(Codec::None),
            last_ratio: self.ratio(),
            last_error: self.last_error.lock().clone(),
            state: self.state(),
        }
    }
}

/// Builds a peer's handle without a task behind it.
fn handle(config: &PeerConfig) -> Arc<PeerHandle> {
    Arc::new(PeerHandle {
        name: config.name.clone(),
        address: Mutex::new(config.address.clone()),
        paused: AtomicBool::new(config.paused),
        connected: AtomicBool::new(false),
        stopping: AtomicBool::new(false),
        remote_node: AtomicU64::new(0),
        acked_seq: AtomicU64::new(0).into(),
        records_sent: AtomicU64::new(0),
        batches_sent: AtomicU64::new(0),
        links: AtomicU64::new(0),
        state: AtomicU8::new(PeerState::Streaming as u8),
        ahead: AtomicU64::new(0),
        knows: AtomicU64::new(0),
        codec: AtomicU64::new(Codec::None.as_wire() as u64),
        last_ratio: AtomicU64::new(0),
        last_error: Mutex::new(None),
        compression: Mutex::new(config.compression),
        kick: tokio::sync::Notify::new(),
    })
}

/// Builds a peer and starts its task.
pub fn spawn(replication: Arc<Replication>, config: &PeerConfig) -> Arc<PeerHandle> {
    let handle = handle(config);
    let task_handle = handle.clone();
    tokio::spawn(async move {
        run(replication, task_handle).await;
    });
    handle
}

/// The peer's task: connect, then stream until told to stop.
async fn run(replication: Arc<Replication>, peer: Arc<PeerHandle>) {
    let mut backoff = replication.config().reconnect_base;
    let mut codec = FrameCodec::new(replication.config().compression.level);

    while !peer.is_stopping() {
        if peer.is_paused() {
            let _ = tokio::time::timeout(Duration::from_millis(200), peer.kick.notified()).await;
            continue;
        }

        match connect(&replication, &peer).await {
            Ok(mut link) => {
                peer.connected.store(true, Ordering::Relaxed);
                peer.links.fetch_add(1, Ordering::Relaxed);
                if peer.state() == PeerState::Streaming {
                    peer.set_error(None);
                }
                let acked_before = peer.acked_seq();
                info!(
                    "Replication link to {} ({}) established, node {}, codec {}",
                    peer.name, link.address, link.remote_node, link.codec
                );

                if let Err(e) = stream(&replication, &peer, &mut link, &mut codec).await {
                    warn!("Replication link to {} ended: {}", peer.name, e);
                    peer.set_error(Some(e));
                }

                // Connecting is not progress. Reset the backoff only when the
                // link actually moved the peer forward, so a link that fails
                // the same way each time decays to `reconnect_max` while a
                // healthy flapping one still recovers immediately.
                if peer.acked_seq() > acked_before {
                    backoff = replication.config().reconnect_base;
                }

                peer.connected.store(false, Ordering::Relaxed);
                // No longer a peer the log holds history for past its budget.
                replication.note_ack();
            }
            Err(e) => {
                peer.connected.store(false, Ordering::Relaxed);
                debug!("Could not reach peer {}: {}", peer.name, e);
                peer.set_error(Some(e));
            }
        }

        if peer.is_stopping() {
            break;
        }

        let _ = tokio::time::timeout(backoff, peer.kick.notified()).await;
        backoff = (backoff * 2).min(replication.config().reconnect_max);
    }

    info!("Replication link to {} stopped", peer.name);
}

/// A connected, handshaken link.
struct Link {
    client: TcpClient,
    address: String,
    remote_node: NodeId,
    codec: Codec,
    /// How far the peer has applied each origin, by its own last account.
    applied: HashMap<NodeId, u64>,
    /// When the peer last answered anything on this link.
    last_exchange: std::time::Instant,
}

impl Link {
    fn take_vector(&mut self, vector: &[VectorEntry]) {
        take_vector(&mut self.applied, vector);
    }

    fn position(&self, origin: NodeId) -> u64 {
        position(&self.applied, origin)
    }
}

/// Replaces what a link knows of the peer's progress with the peer's own
/// latest account of it.
fn take_vector(applied: &mut HashMap<NodeId, u64>, vector: &[VectorEntry]) {
    *applied = vector.iter().map(|entry| (entry.origin, entry.seq)).collect();
}

/// How far the peer has applied `origin`'s stream, by its last account.
fn position(applied: &HashMap<NodeId, u64>, origin: NodeId) -> u64 {
    applied.get(&origin).copied().unwrap_or(0)
}

/// Dials the peer and completes the handshake.
async fn connect(replication: &Arc<Replication>, peer: &Arc<PeerHandle>) -> Result<Link, String> {
    let config = replication.config();
    let address = peer.address();

    let mut builder = TcpClientBuilder::new(&address)
        .timeout(config.request_timeout)
        .max_message_size(protocol::MAX_PAYLOAD + protocol::HEADER_LEN)
        // Who this node will believe is on the other end. Under
        // `AuthMode::Insecure` this is "anything", which is why that mode is
        // only allowed on loopback.
        .trust(config.tls.trust(config.auth)?);

    // The certificate this node presents when the peer asks for one. A peer
    // configured to require client authentication rejects the handshake
    // without it.
    if let Some((certs, key)) = config.tls.identity()? {
        builder = builder.identity(rastcp::tls::ClientIdentity { certs, key });
    }

    let mut client = builder
        .build()
        .await
        .map_err(|e| format!("could not build a client for {}: {}", address, e))?;

    tokio::time::timeout(config.connect_timeout, client.connect())
        .await
        .map_err(|_| format!("connecting to {} timed out", address))?
        .map_err(|e| format!("could not connect to {}: {}", address, e))?;

    let hello = Hello {
        node_id: config.node_id,
        cluster_id: config.cluster_id(),
        codecs: Codec::local_mask(),
        clock: replication.clock().now(),
        token: config.token.clone(),
        database: replication.routed_database(),
        advertised_addr: format!("{}:{}", config.listen_addr, config.listen_port),
    };
    let mut payload = Vec::new();
    hello.encode(&mut payload);

    let response = client
        .send(protocol::plain_frame(FrameKind::Hello, 0, &payload))
        .await
        .map_err(|e| format!("handshake with {} failed: {}", address, e))?;

    let mut scratch = Vec::new();
    let mut codec = FrameCodec::default();
    let (header, body) = codec
        .decode_frame(&response, &mut scratch)
        .map_err(|e| format!("{} answered with an unreadable frame: {}", address, e))?;

    match header.kind {
        FrameKind::HelloAck => {}
        FrameKind::Error => return Err(protocol::decode_error(body)),
        other => return Err(format!("{} answered a HELLO with {}", address, other)),
    }

    let ack = HelloAck::decode(&mut Reader::new(body))
        .map_err(|e| format!("{} sent an unreadable HELLO-ACK: {}", address, e))?;

    if ack.cluster_id != config.cluster_id() {
        return Err(format!(
            "{} belongs to a different cluster; check --replication-cluster on both nodes",
            address
        ));
    }
    if ack.node_id == config.node_id {
        return Err(format!(
            "{} reports node id {}, which is this node's own — every node needs a unique id",
            address, ack.node_id
        ));
    }

    replication.clock().observe(ack.clock);
    peer.codec
        .store(ack.codec.as_wire() as u64, Ordering::Relaxed);
    peer.knows.store(u64::from(ack.knows), Ordering::Relaxed);
    // After what it knows: who reads that it has answered reads that too.
    peer.remote_node.store(ack.node_id, Ordering::Release);

    let mut link = Link {
        client,
        address,
        remote_node: ack.node_id,
        codec: ack.codec,
        applied: HashMap::new(),
        last_exchange: std::time::Instant::now(),
    };
    link.take_vector(&ack.applied);

    // What the peer says it has of ours is where the next send starts.
    let ours = link.position(config.node_id);
    let held = replication.local_seq();
    if ours > held {
        // The peer holds transactions of this node's that this node's own
        // log does not. A commit's record rides the commit's sync, so a crash
        // cannot do this: the node was restored to an earlier point, or its
        // replication log was removed or cut short. Carrying on is wrong in a
        // way that does not show. The peer keeps transactions this node no
        // longer has, and every new one here numbered up to what the peer
        // holds would be taken by it as already applied, and dropped.
        peer.ahead.store(ours, Ordering::Relaxed);
        let message = format!(
            "{} holds this node's stream up to {}, and this node's own log ends at {}: this node \
             was restored to an earlier point or lost its replication log, and {} has transactions \
             of it that it no longer has. Nothing is sent. Reseed {} from this node (or this node \
             from it); or, to keep both as they are and carry on above {}, run \
             REPLICATION ADOPT PEER '{}'",
            peer.name, ours, held, peer.name, peer.name, ours, peer.name
        );
        if peer.set_state(PeerState::NeedsReseed) {
            error!("{}", message);
        }
        return Err(message);
    }
    peer.ahead.store(0, Ordering::Relaxed);
    peer.acked_seq.store(ours, Ordering::Relaxed);
    replication.note_ack();

    Ok(link)
}

/// How long an idle sender waits before looking again without being woken.
///
/// A release wakes it at once. This is for what does not: a commit that did
/// not wait for its sync becomes sendable when the log writer's next round
/// makes it durable, and nothing announces that.
const IDLE_POLL: Duration = Duration::from_millis(200);

/// The same, while commits are waiting on exactly that.
const GATED_POLL: Duration = Duration::from_millis(10);

/// Streams records until the link fails or the peer is stopped.
async fn stream(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link: &mut Link,
    codec: &mut FrameCodec,
) -> Result<(), String> {
    // One buffer for the life of the link.
    let mut frame = Vec::new();
    let node_id = replication.node_id();
    // How long to leave a peer alone after it refused what it was offered.
    let mut refusal_pause = Duration::ZERO;

    loop {
        if peer.is_stopping() || peer.is_paused() {
            return Ok(());
        }

        // Taken before the look, so a release during the look still wakes
        // the wait below.
        let woken = replication.woken();
        tokio::pin!(woken);
        woken.as_mut().enable();

        let config = replication.config();
        let mut outcome = if config.pipeline_depth > 1 {
            send_own_window(replication, peer, link, codec, &mut frame).await?
        } else {
            send_from(
                replication,
                peer,
                link,
                codec,
                &mut frame,
                node_id,
                replication.released_through(),
            )
            .await?
        };

        if config.relay {
            // Everything this node has logged of other origins, for a peer
            // that may not hear them first-hand. Not the peer's own stream,
            // which it has by definition.
            if let Some(log) = replication.log() {
                for origin in log.origins() {
                    if origin == node_id || origin == link.remote_node {
                        continue;
                    }
                    let sent = send_from(
                        replication,
                        peer,
                        link,
                        codec,
                        &mut frame,
                        origin,
                        log.highest(origin),
                    )
                    .await?;
                    outcome = outcome.max(sent);
                }
            }
        }

        match outcome {
            Sent::Advanced => {
                refusal_pause = Duration::ZERO;
                continue;
            }
            Sent::Refused => {
                // Offered again, less and less often: a stalled stream is
                // quiet rather than a spin, and picks up by itself once
                // whatever blocked it is resolved.
                refusal_pause = if refusal_pause.is_zero() {
                    config.reconnect_base
                } else {
                    (refusal_pause * 2).min(config.reconnect_max)
                };

                // The pause is waited out on a link that is still spoken on.
                // It grows to `reconnect_max`, which is as long as the other
                // end waits before closing a link it has not heard from: left
                // silent, a stalled stream would find its link gone at every
                // offer, and be reported down between them although the peer
                // is there and answering.
                //
                // Listening for a kick from before the first keep-alive, so
                // one that lands while a keep-alive is in flight is not lost.
                let kicked = peer.kick.notified();
                tokio::pin!(kicked);
                kicked.as_mut().enable();
                let resume = tokio::time::Instant::now() + refusal_pause;

                loop {
                    let left = resume.saturating_duration_since(tokio::time::Instant::now());
                    if left.is_zero() {
                        break;
                    }

                    let wait = match quiet_allowance(replication, peer, link, codec, &config).await? {
                        Quiet::Pinged => continue,
                        Quiet::For(allowed) => left.min(allowed),
                        Quiet::Unlimited => left,
                    };

                    if tokio::time::timeout(wait, kicked.as_mut()).await.is_ok() {
                        // Stopped, resumed, readdressed: look again now.
                        break;
                    }
                }
            }
            Sent::Nothing => {
                let mut poll = if replication.unreleased() > 0 {
                    GATED_POLL
                } else {
                    IDLE_POLL
                };

                // A link with nothing to carry is spoken on anyway, often
                // enough that the other end does not take it for abandoned.
                match quiet_allowance(replication, peer, link, codec, &config).await? {
                    // Whatever became sendable while that was in flight goes
                    // before any waiting.
                    Quiet::Pinged => continue,
                    Quiet::For(allowed) => poll = poll.min(allowed),
                    Quiet::Unlimited => {}
                }

                tokio::select! {
                    _ = &mut woken => {}
                    _ = peer.kick.notified() => {}
                    _ = tokio::time::sleep(poll) => {}
                }
            }
        }
    }
}

/// How long a link may still be left with nothing said on it.
enum Quiet {
    /// As long as it likes: the keep-alive is off.
    Unlimited,
    /// This much longer before a keep-alive is due.
    For(Duration),
    /// One was due, and has just been answered.
    Pinged,
}

/// Sends the keep-alive if it is due, and otherwise says how long the link may
/// still be left alone. Every wait a link makes with nothing to send — because
/// there is nothing, or because the peer is refusing what there is — asks this
/// first and waits no longer than it says.
async fn quiet_allowance(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link: &mut Link,
    codec: &mut FrameCodec,
    config: &super::config::ReplicationConfig,
) -> Result<Quiet, String> {
    let Some(every) = config.keepalive_interval() else {
        return Ok(Quiet::Unlimited);
    };

    let quiet = link.last_exchange.elapsed();
    if quiet >= every {
        keep_alive(replication, peer, link, codec).await?;
        return Ok(Quiet::Pinged);
    }

    Ok(Quiet::For(every - quiet))
}

/// Asks the peer whether it is there, on a link that has had nothing to carry.
///
/// A `Ping` is as old as the protocol: every build that can receive a stream
/// answers one, so this needs nothing of the peer that a link does not already.
/// The answer carries the peer's clock, which is folded in as it is from any
/// other frame — a quiet pair of nodes otherwise goes without hearing each
/// other's.
///
/// An error ends the link, as a failed send does. That is the other half of
/// what this is for: a peer that has gone is found out within one interval,
/// and reported down then, not when the next transaction happens to need it.
async fn keep_alive(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link: &mut Link,
    codec: &mut FrameCodec,
) -> Result<(), String> {
    let response = link
        .client
        .send(protocol::plain_frame(FrameKind::Ping, 0, &[]))
        .await
        .map_err(|e| format!("{} did not answer a keep-alive: {}", peer.name, e))?;

    let mut scratch = Vec::new();
    let (header, body) = codec
        .decode_frame(&response, &mut scratch)
        .map_err(|e| format!("{} answered with an unreadable frame: {}", peer.name, e))?;

    match header.kind {
        FrameKind::Pong => {}
        FrameKind::Error => return Err(protocol::decode_error(body)),
        other => return Err(format!("{} answered a PING with {}", peer.name, other)),
    }

    if let Some(clock) = body.get(..8).and_then(|bytes| bytes.try_into().ok()) {
        replication.clock().observe(u64::from_le_bytes(clock));
    }

    link.last_exchange = std::time::Instant::now();
    Ok(())
}

/// What one look at one origin's stream came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Sent {
    /// The peer has everything sendable.
    Nothing,
    /// A batch went and the peer took none of it.
    Refused,
    /// The peer moved forward.
    Advanced,
}

/// What [`prepare`] found to send.
enum Prepared {
    /// The next batch, contiguous from where it was asked to start.
    Records(Vec<TxnRecord>),
    /// The peer has everything sendable.
    Nothing,
    /// A compaction swapped the log under the read; look again.
    Retry,
}

/// The batch of `origin`'s stream that starts after `from` and goes no
/// further than `upto`, after the checks that make sending it right: that the
/// peer is not ahead of this node, that the log still holds where the peer
/// is, and that the batch has no holes.
///
/// `linger` lets a short batch wait a moment for the commits right behind it,
/// which is worth it only when nothing else is in flight to hide the wait.
async fn prepare(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    origin: NodeId,
    from: u64,
    upto: u64,
    linger: bool,
) -> Result<Prepared, String> {
    let Some(log) = replication.log() else {
        return Ok(Prepared::Nothing);
    };
    let own = origin == replication.node_id();
    if own && from > replication.local_seq() {
        // As at the handshake: the peer holds more of this node's stream
        // than this node does. Found out here when the peer's position moved
        // while the link was up.
        peer.ahead.store(from, Ordering::Relaxed);
        let message = format!(
            "{} holds this node's stream up to {}, past where this node's own log ends ({}). \
             Nothing is sent; see REPLICATION ADOPT PEER",
            peer.name,
            from,
            replication.local_seq()
        );
        if peer.set_state(PeerState::NeedsReseed) {
            error!("{}", message);
        }
        return Err(message);
    }
    if from >= upto {
        return Ok(Prepared::Nothing);
    }

    if !log.can_serve(origin, from) {
        let message = format!(
            "{} has origin {}'s stream up to {} and this node's log now starts at {}: the \
             transactions between are no longer held here. Nothing more is sent, because sending \
             the rest would skip them. Reseed {} from a backup, or raise \
             --replication-retention-mb before a peer falls this far behind again",
            peer.name,
            origin,
            from,
            log.earliest(origin),
            peer.name
        );
        if peer.set_state(PeerState::NeedsReseed) {
            error!("{}", message);
        }
        // Ends the link: the next handshake finds out whether the peer has
        // been reseeded since.
        return Err(message);
    }

    let config = replication.config();
    // At low load the first record is all there is; a short wait lets the
    // commits right behind it share its frame.
    if linger
        && own
        && !config.batch_linger.is_zero()
        && upto - from < config.batch_max_records as u64
    {
        tokio::time::sleep(config.batch_linger).await;
    }
    let upto = if own { replication.released_through() } else { upto };

    let (records, _more) = match log.read_range(
        origin,
        from,
        upto,
        config.batch_max_records,
        config.batch_max_bytes,
    ) {
        Ok(read) => read,
        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => return Ok(Prepared::Retry),
        Err(e) => return Err(format!("could not read the replication log: {}", e)),
    };
    if records.is_empty() {
        return Ok(Prepared::Nothing);
    }

    // The stream has no holes by construction. One here means the log lost
    // records (a damaged file cut short at open): the peer cannot be given
    // what follows, and must not be told it is in step.
    let mut expected = from + 1;
    for record in &records {
        if record.seq != expected {
            let message = format!(
                "origin {}'s transactions {}..{} are missing from this node's replication log; \
                 {} cannot be brought past {} from here and must be reseeded",
                origin,
                expected,
                record.seq - 1,
                peer.name,
                from
            );
            if peer.set_state(PeerState::NeedsReseed) {
                error!("{}", message);
            }
            return Err(message);
        }
        expected += 1;
    }

    Ok(Prepared::Records(records))
}

/// What the peer's answer to a batch of `origin`'s stream sent from `from`
/// came to, folded into what the link and the node know.
fn settle(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    applied: &mut HashMap<NodeId, u64>,
    origin: NodeId,
    from: u64,
    ack: &PushAck,
) -> Sent {
    take_vector(applied, &ack.applied);
    if origin == replication.node_id() {
        // Stored, not raised: a peer that was rewound (`RESYNC … FROM`) is
        // followed back, or the status view would claim a position the peer
        // no longer has.
        peer.acked_seq.store(position(applied, origin), Ordering::Relaxed);
        replication.note_ack();
    }

    if position(applied, origin) > from {
        if peer.set_state(PeerState::Streaming) {
            info!("Peer {} is applying origin {}'s stream again", peer.name, origin);
        }
        peer.set_error(None);
        return Sent::Advanced;
    }

    // Nothing moved. The first record's outcome says why.
    let first = ack
        .outcomes
        .iter()
        .find(|outcome| outcome.origin == origin && !outcome.status.is_settled());
    match first {
        Some(outcome) if matches!(outcome.status, ApplyStatus::Conflict | ApplyStatus::Failed) => {
            let message = format!(
                "{} cannot apply transaction {}:{}: {}",
                peer.name, outcome.origin, outcome.seq, outcome.message
            );
            if peer.set_state(PeerState::Stalled) {
                error!(
                    "{}. Its stream from origin {} is stalled until that is resolved",
                    message, origin
                );
            }
            peer.set_error(Some(message));
        }
        _ => {}
    }
    Sent::Refused
}

/// Sends the peer the next batch of `origin`'s stream, from where the peer
/// says it is up to `upto`, and waits for the answer.
async fn send_from(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link: &mut Link,
    codec: &mut FrameCodec,
    frame: &mut Vec<u8>,
    origin: NodeId,
    upto: u64,
) -> Result<Sent, String> {
    let from = link.position(origin);
    let records = match prepare(replication, peer, origin, from, upto, true).await? {
        Prepared::Records(records) => records,
        Prepared::Nothing => return Ok(Sent::Nothing),
        Prepared::Retry => return Ok(Sent::Advanced),
    };

    let refs: Vec<&TxnRecord> = records.iter().collect();
    let ack = push(replication, peer, link, codec, &refs, frame).await?;
    Ok(settle(replication, peer, &mut link.applied, origin, from, &ack))
}

/// How many batches a call of [`send_own_window`] has answered before it lets
/// the stream loop look at everything else — a stop, a pause, a relayed
/// origin, a keep-alive — rather than keep the window full for ever.
const WINDOW_ACKS_PER_CALL: usize = 64;

/// Sends this node's own stream with up to `pipeline_depth` batches in flight.
///
/// One batch at a time costs a round trip per batch, and over a link with
/// tens of milliseconds of latency that round trip is the limit, not the
/// peer's apply. The link is plain `rastcp/1`, whose server handles a
/// connection's requests strictly in order, so the batches still apply one
/// after another and in order; only the waiting overlaps.
///
/// Each batch is sent as if the ones before it will apply. When one does not
/// — refused, or applied only in part — the peer answers each batch behind it
/// with a gap and applies nothing of it, because what it is missing comes
/// first. Those answers are drained, and the stream starts again from where
/// the peer says it is, exactly as one batch at a time would.
async fn send_own_window(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link: &mut Link,
    codec: &mut FrameCodec,
    frame: &mut Vec<u8>,
) -> Result<Sent, String> {
    let origin = replication.node_id();
    let link_codec = link.codec;
    let Link {
        client,
        applied,
        last_exchange,
        ..
    } = link;

    let mut next = position(applied, origin);
    let mut in_flight: std::collections::VecDeque<(u64, u64, Encoded, std::time::Instant)> =
        std::collections::VecDeque::new();
    let mut outcome = Sent::Nothing;
    let mut answered = 0usize;

    let mut pipeline = client
        .pipeline()
        .await
        .map_err(|e| format!("sending to {} failed: {}", peer.name, e))?;

    loop {
        // Fill the window. The depth is read each time, so a change made with
        // `REPLICATION SET` applies to the next batch, not the next call.
        while in_flight.len() < replication.config().pipeline_depth
            && answered + in_flight.len() < WINDOW_ACKS_PER_CALL
            && !peer.is_stopping()
            && !peer.is_paused()
        {
            let upto = replication.released_through();
            let records =
                match prepare(replication, peer, origin, next, upto, in_flight.is_empty()).await? {
                    Prepared::Records(records) => records,
                    Prepared::Nothing => break,
                    Prepared::Retry => continue,
                };
            let last = records.last().map(|record| record.seq).unwrap_or(next);
            let refs: Vec<&TxnRecord> = records.iter().collect();
            let encoded = encode_batch(replication, peer, link_codec, codec, &refs, frame)?;
            // Read before the send: the peer can begin applying the batch
            // before this task is resumed, and a round trip measured from
            // then came out shorter than the apply inside it.
            let sent_at = std::time::Instant::now();
            pipeline
                .send(frame)
                .await
                .map_err(|e| format!("sending to {} failed: {}", peer.name, e))?;
            in_flight.push_back((next, last, encoded, sent_at));
            next = last;
        }

        let Some((from, last, encoded, sent_at)) = in_flight.pop_front() else {
            return Ok(outcome);
        };

        let response = pipeline
            .recv()
            .await
            .map_err(|e| format!("sending to {} failed: {}", peer.name, e))?;
        *last_exchange = std::time::Instant::now();
        replication.stats().push_round_trip_us.fetch_add(
            last_exchange.duration_since(sent_at).as_micros() as u64,
            Ordering::Relaxed,
        );
        let ack = settle_push(replication, peer, codec, &response, &encoded)?;
        let settled = settle(replication, peer, applied, origin, from, &ack);
        answered += 1;

        if position(applied, origin) >= last {
            outcome = Sent::Advanced;
            continue;
        }

        // It did not all apply, so nothing behind it can have: drain those
        // answers, keeping only the peer's account of where it is.
        while let Some((_, _, encoded, _)) = in_flight.pop_front() {
            let response = pipeline
                .recv()
                .await
                .map_err(|e| format!("sending to {} failed: {}", peer.name, e))?;
            *last_exchange = std::time::Instant::now();
            let ack = settle_push(replication, peer, codec, &response, &encoded)?;
            take_vector(applied, &ack.applied);
        }

        return Ok(outcome.max(settled));
    }
}

/// Sends one batch and returns what the peer said about it.
/// A batch encoded into a frame, and what its counters need once the peer
/// has answered it.
struct Encoded {
    raw: u64,
    wire: u64,
    compressed: bool,
    records: usize,
}

/// Encodes `records` as a PUSH frame into `frame`, compressed as the peer
/// can decode.
fn encode_batch(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link_codec: Codec,
    codec: &mut FrameCodec,
    records: &[&TxnRecord],
    // Reused across batches. `encode_frame` clears it, so what carries over is
    // the capacity — which is what stops every batch from growing a buffer up
    // to its size from nothing.
    frame: &mut Vec<u8>,
) -> Result<Encoded, String> {
    let config = replication.config();
    let compression = peer.compression_override().unwrap_or(config.compression);
    codec.set_level(compression.level);

    // The peer only advertised what it can decode; sending it something else
    // would be a decode failure at the far end rather than here.
    let compression = if link_codec == Codec::None {
        Compression {
            mode: super::config::CompressionMode::Off,
            codec: Codec::None,
            ..compression
        }
    } else {
        Compression {
            codec: link_codec,
            ..compression
        }
    };

    let mut payload =
        Vec::with_capacity(8 + records.iter().map(|r| r.encoded_size_hint()).sum::<usize>());
    protocol::encode_push(
        config.node_id,
        records.iter().copied(),
        records.len(),
        &mut payload,
    );

    let used = codec
        .encode_frame(
            FrameKind::Push,
            0,
            &payload,
            compression,
            peer.ratio(),
            frame,
        )
        .map_err(|e| format!("could not encode a batch for {}: {}", peer.name, e))?;

    let raw = payload.len() as u64;
    let wire = frame.len() as u64;
    peer.set_ratio(if used == Codec::None {
        None
    } else {
        Some(wire as f64 / raw.max(1) as f64)
    });

    Ok(Encoded {
        raw,
        wire,
        compressed: used != Codec::None,
        records: records.len(),
    })
}

/// Reads the peer's answer to a batch, and counts the batch.
fn settle_push(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    codec: &mut FrameCodec,
    response: &[u8],
    encoded: &Encoded,
) -> Result<PushAck, String> {
    let stats = replication.stats();
    stats.bytes_raw.fetch_add(encoded.raw, Ordering::Relaxed);
    stats.bytes_wire.fetch_add(encoded.wire, Ordering::Relaxed);
    stats.batches_sent.fetch_add(1, Ordering::Relaxed);
    if encoded.compressed {
        stats.compressed_batches.fetch_add(1, Ordering::Relaxed);
    }
    peer.batches_sent.fetch_add(1, Ordering::Relaxed);
    peer.records_sent
        .fetch_add(encoded.records as u64, Ordering::Relaxed);

    let mut scratch = Vec::new();
    let (header, body) = codec
        .decode_frame(response, &mut scratch)
        .map_err(|e| format!("{} answered with an unreadable frame: {}", peer.name, e))?;

    match header.kind {
        FrameKind::PushAck => {}
        FrameKind::Error => return Err(protocol::decode_error(body)),
        other => return Err(format!("{} answered a PUSH with {}", peer.name, other)),
    }

    let ack = PushAck::decode(&mut Reader::new(body))
        .map_err(|e| format!("{} sent an unreadable PUSH-ACK: {}", peer.name, e))?;

    replication.clock().observe(ack.clock);
    count_outcomes(replication, peer, &ack);
    Ok(ack)
}

/// Sends one batch and waits for its answer.
async fn push(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    link: &mut Link,
    codec: &mut FrameCodec,
    records: &[&TxnRecord],
    frame: &mut Vec<u8>,
) -> Result<PushAck, String> {
    let encoded = encode_batch(replication, peer, link.codec, codec, records, frame)?;

    let sent_at = std::time::Instant::now();
    let response = link
        .client
        .send_borrowed(frame)
        .await
        .map_err(|e| format!("sending to {} failed: {}", peer.name, e))?;
    link.last_exchange = std::time::Instant::now();
    replication.stats().push_round_trip_us.fetch_add(
        link.last_exchange.duration_since(sent_at).as_micros() as u64,
        Ordering::Relaxed,
    );

    settle_push(replication, peer, codec, &response, &encoded)
}

/// Folds an acknowledgement into the node's counters.
fn count_outcomes(replication: &Arc<Replication>, peer: &Arc<PeerHandle>, ack: &PushAck) {
    let stats = replication.stats();
    for outcome in &ack.outcomes {
        match outcome.status {
            ApplyStatus::Applied => {
                stats.applied.fetch_add(1, Ordering::Relaxed);
            }
            ApplyStatus::Duplicate => {
                stats.duplicates.fetch_add(1, Ordering::Relaxed);
            }
            ApplyStatus::Conflict => {
                stats.conflicts.fetch_add(1, Ordering::Relaxed);
                debug!(
                    "{} refused transaction {}:{} as a conflict: {}",
                    peer.name, outcome.origin, outcome.seq, outcome.message
                );
            }
            ApplyStatus::Failed => {
                stats.failures.fetch_add(1, Ordering::Relaxed);
                debug!(
                    "{} could not apply transaction {}:{}: {}",
                    peer.name, outcome.origin, outcome.seq, outcome.message
                );
            }
            ApplyStatus::Gap => {
                stats.gaps.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Sends one request on a connection of its own and returns the answer's
/// kind and payload. For requests that are not part of the stream.
pub async fn ask(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    kind: FrameKind,
    payload: &[u8],
) -> Result<(FrameKind, Vec<u8>), String> {
    let mut link = connect(replication, peer).await?;
    let response = link
        .client
        .send(protocol::plain_frame(kind, 0, payload))
        .await
        .map_err(|e| format!("asking {} failed: {}", peer.name, e))?;
    let mut codec = FrameCodec::new(replication.config().compression.level);
    let mut scratch = Vec::new();
    let (header, body) = codec
        .decode_frame(&response, &mut scratch)
        .map_err(|e| format!("{} answered with an unreadable frame: {}", peer.name, e))?;
    match header.kind {
        FrameKind::Error => Err(protocol::decode_error(body)),
        kind => Ok((kind, body.to_vec())),
    }
}

/// Asks a peer for what *this* node is missing of `origin`'s stream.
///
/// The inverse of [`catch_up`], and what `REPLICATION RESYNC` uses: normally a
/// node is told what it missed by the origin pushing it, but after a reset — or
/// when the origin itself is unreachable and a third node has the history —
/// pulling is the only way to close the gap.
pub async fn pull_from(
    replication: &Arc<Replication>,
    peer: &Arc<PeerHandle>,
    origin: NodeId,
    after_seq: u64,
) -> Result<(Vec<TxnRecord>, bool), String> {
    let config = replication.config();
    let mut link = connect(replication, peer).await?;
    let mut codec = FrameCodec::new(config.compression.level);

    let request = Pull {
        node_id: config.node_id,
        origin,
        after_seq,
        max_records: config.batch_max_records as u32,
        max_bytes: config.batch_max_bytes as u32,
    };
    let mut payload = Vec::new();
    request.encode(&mut payload);

    let response = link
        .client
        .send(protocol::plain_frame(FrameKind::Pull, 0, &payload))
        .await
        .map_err(|e| format!("pulling from {} failed: {}", peer.name, e))?;

    let mut scratch = Vec::new();
    let (header, body) = codec
        .decode_frame(&response, &mut scratch)
        .map_err(|e| format!("{} answered with an unreadable frame: {}", peer.name, e))?;

    match header.kind {
        FrameKind::PullAck => {
            let records = protocol::decode_records(&mut Reader::new(body))
                .map_err(|e| format!("{} sent unreadable records: {}", peer.name, e))?;
            // The peer sets this when it had more than one answer's worth. A
            // caller that ignores it resynchronises the first batch and silently
            // stops.
            Ok((records, header.flags & protocol::FLAG_MORE != 0))
        }
        FrameKind::Error => Err(protocol::decode_error(body)),
        other => Err(format!("{} answered a PULL with {}", peer.name, other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::config::ReplicationConfig;
    use crate::replication::protocol::ApplyOutcome;

    fn replication() -> Arc<Replication> {
        let replication = Arc::new(Replication::new());
        replication
            .set_config(ReplicationConfig {
                node_id: 1,
                ..Default::default()
            })
            .unwrap();
        replication.open_storage(None).unwrap();
        replication.set_active(true);
        replication
    }

    #[tokio::test]
    async fn a_snapshot_reports_the_lag_against_the_local_stream() {
        let replication = replication();
        let peer = spawn(
            replication.clone(),
            &PeerConfig::new("behind", "127.0.0.1:1"),
        );
        peer.acked_seq.store(7, Ordering::Relaxed);

        let snapshot = peer.snapshot(10);
        assert_eq!(snapshot.acked_seq, 7);
        assert_eq!(snapshot.lag, 3);
        assert!(!snapshot.connected);

        peer.stop();
    }

    #[tokio::test]
    async fn a_paused_peer_reports_itself_as_such() {
        let replication = replication();
        let peer = spawn(
            replication.clone(),
            &PeerConfig::new("paused", "127.0.0.1:1"),
        );
        peer.set_paused(true);

        assert!(peer.snapshot(0).paused);
        peer.stop();
    }

    /// Every kind of outcome is counted, and none of them moves a position:
    /// only the peer's own account of where it is does that.
    #[tokio::test]
    async fn outcomes_are_counted_by_kind() {
        let replication = replication();
        let peer = handle(&PeerConfig::new("p", "127.0.0.1:1"));
        let outcome = |seq, status| ApplyOutcome {
            origin: 1,
            seq,
            status,
            message: String::new(),
        };
        let ack = PushAck {
            node_id: 2,
            clock: 1,
            outcomes: vec![
                outcome(1, ApplyStatus::Applied),
                outcome(2, ApplyStatus::Duplicate),
                outcome(3, ApplyStatus::Conflict),
                outcome(4, ApplyStatus::Failed),
                outcome(5, ApplyStatus::Gap),
            ],
            applied: Vec::new(),
        };

        count_outcomes(&replication, &peer, &ack);

        let stats = replication.stats();
        assert_eq!(stats.applied.load(Ordering::Relaxed), 1);
        assert_eq!(stats.duplicates.load(Ordering::Relaxed), 1);
        assert_eq!(stats.conflicts.load(Ordering::Relaxed), 1);
        assert_eq!(stats.failures.load(Ordering::Relaxed), 1);
        assert_eq!(stats.gaps.load(Ordering::Relaxed), 1);
        assert_eq!(peer.acked_seq(), 0);
    }
}

//! One connection, many callers.
//!
//! [`crate::client::TcpClient`] carries one request at a time: whoever holds
//! it sends, waits and reads, and anyone else needs a connection of their own.
//! A hundred concurrent callers are then a hundred TLS sessions, and every
//! request is a system call in each direction on each side.
//!
//! [`MuxClient`] is a handle any number of tasks can clone and use at once.
//! It speaks `rastcp/2`, in which every frame carries an id, so all of their
//! requests share one connection and the server answers each when it is done,
//! in whatever order that is. One task owns the socket. It writes everything
//! callers have queued since it last looked in a single write, and hands each
//! response to the caller whose id it carries — so the busier the client, the
//! more requests each system call moves.
//!
//! What a caller can rely on:
//!
//! - A response is the response to its own request, or an error. Ids are not
//!   reused while the server might still answer the request they named.
//! - A request that times out fails alone. The connection is given up only
//!   when the server sent nothing at all for that long.
//! - A lost connection fails every request in flight on it, and the next
//!   request opens a new one. Nothing is sent twice: a request that failed may
//!   or may not have been carried out, and sending it again is the caller's
//!   decision. [`MuxClient::send_tracked`] says when it certainly was not:
//!   the request had not left this process.
//! - Requests from one task are not ordered relative to each other unless that
//!   task waits for each response before sending the next.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use log::{debug, warn};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::client::Dialer;
use crate::error::RastcpError;
use crate::frame::{FrameReader, FrameWriter, KIND_DATA, KIND_FAILED, KIND_TIMED_OUT, Tag};
use crate::interrupt::Deadline;
use crate::net::ClientStream;

/// How many responses the connection's task takes off the wire before it
/// stops to hand them out. Bounds what it holds, not what a connection can
/// carry.
const DELIVER_AT: usize = 256;

/// A client many tasks can use at once over one connection.
///
/// Cheap to clone; every clone is the same client. Built with
/// [`crate::client::TcpClientBuilder::build_multiplexed`]. The connection is
/// opened by the first request and reopened by the first request after it is
/// lost.
pub struct MuxClient {
    shared: Arc<Shared>,
}

struct Shared {
    dialer: Dialer,
    /// One permit per request in flight, so this side never asks the server to
    /// handle more at once than it will, and never queues without bound when
    /// the server falls behind.
    permits: Semaphore,
    /// Held while a connection is being opened, so callers that find it down
    /// together open one between them.
    opening: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    /// Live [`MuxClient`] handles. The connection closes with the last.
    handles: AtomicUsize,
}

/// How far a request that got no answer had come ([`Unanswered`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// There was no connection for it: none could be opened, or the request
    /// itself could not be framed. Nothing of it was sent.
    NotTaken,
    /// It waited to be written when its connection went. Nothing of it was
    /// sent, and it can go out on the next connection.
    NotWritten,
    /// It was handed to the connection, so the server may have carried it
    /// out, whatever became of the answer.
    Sent,
}

/// Why a request has no answer, and whether the server can have seen it.
#[derive(Debug)]
pub struct Unanswered {
    pub error: RastcpError,
    pub stage: Stage,
}

impl Unanswered {
    fn sent(error: RastcpError) -> Self {
        Self { error, stage: Stage::Sent }
    }

    fn not_taken(error: RastcpError) -> Self {
        Self { error, stage: Stage::NotTaken }
    }
}

struct State {
    /// Counts connections opened and closed. The task that owns a connection
    /// carries the number it was started with; once the two differ the
    /// connection is no longer the client's, and the task closes it and
    /// leaves the state alone.
    epoch: u64,
    up: bool,
    /// Requests framed and waiting for the connection's task to write them.
    outbound: FrameWriter,
    /// Counts the times the connection's task took `outbound`. A request
    /// queued since the last time ([`Slot::batch`]) has not left.
    batch: u64,
    /// The connection's task, when it had nothing to write.
    io_waker: Option<Waker>,
    slots: Vec<Slot>,
    free: Vec<u32>,
    /// Requests in flight in the order they were sent, which with one timeout
    /// is also the order in which they give up.
    deadlines: VecDeque<Expiry>,
    /// Frames received on this connection.
    received: u64,
    /// Attempts to open a connection that have finished, and how the last one
    /// failed if it did. Callers that were waiting on an attempt share its
    /// failure instead of each making the same attempt again.
    dials: u64,
    dial_error: Option<RastcpError>,
}

/// One request id and what is known about the request that holds it.
struct Slot {
    /// Counts the requests that have held this id, so a record of an earlier
    /// one cannot be mistaken for the current one.
    turn: u32,
    /// [`State::batch`] when the request was queued.
    batch: u64,
    caller: Caller,
    /// The server was sent this id and has not answered it. Until it does, or
    /// the connection is gone, the id cannot name another request: the answer
    /// would be taken for that one's.
    owed: bool,
}

enum Caller {
    /// The id is not in use.
    Free,
    /// The caller is waiting, and this wakes it.
    Waiting(Option<Waker>),
    /// The outcome is here for the caller to collect.
    Done(Result<Vec<u8>, Unanswered>),
    /// The caller has its outcome or stopped waiting for one.
    Gone,
}

/// When a request in flight gives up.
#[derive(Clone, Copy)]
struct Expiry {
    expires: Instant,
    id: u32,
    turn: u32,
    /// How many frames had been received when it was sent. Unchanged by the
    /// time it expires means the server has been silent for the whole timeout.
    received: u64,
}

/// An error to hand to each of several callers. The original cannot be shared
/// out — an I/O error is not `Clone` — so each gets one of the same kind that
/// reads the same.
///
/// Every variant is spelled out, so that adding one to [`RastcpError`] is a
/// compile error here and not a failure quietly reported as something else.
fn replicate(err: &RastcpError) -> RastcpError {
    match err {
        RastcpError::Io(io) => RastcpError::Io(std::io::Error::new(io.kind(), io.to_string())),
        RastcpError::Tls(tls) => RastcpError::Tls(tls.clone()),
        RastcpError::ConnectionClosed => RastcpError::ConnectionClosed,
        RastcpError::ConnectionTimeout => RastcpError::ConnectionTimeout,
        RastcpError::CertificateLoading(message) => {
            RastcpError::CertificateLoading(message.clone())
        }
        RastcpError::InvalidMessageFormat => RastcpError::InvalidMessageFormat,
        RastcpError::MessageTooLarge { len, max } => RastcpError::MessageTooLarge {
            len: *len,
            max: *max,
        },
        RastcpError::ConnectionLimitReached => RastcpError::ConnectionLimitReached,
        RastcpError::ProtocolError(message) => RastcpError::ProtocolError(message.clone()),
        RastcpError::AuthenticationError(message) => {
            RastcpError::AuthenticationError(message.clone())
        }
        RastcpError::SocketBindingError(message) => {
            RastcpError::SocketBindingError(message.clone())
        }
        RastcpError::SocketListeningError(message) => {
            RastcpError::SocketListeningError(message.clone())
        }
        RastcpError::SocketKeepAliveError(message) => {
            RastcpError::SocketKeepAliveError(message.clone())
        }
        RastcpError::TlsHandshakeTimeout => RastcpError::TlsHandshakeTimeout,
        RastcpError::HandlerTimeout => RastcpError::HandlerTimeout,
        RastcpError::ConnectionBackpressure => RastcpError::ConnectionBackpressure,
        RastcpError::NotConnected => RastcpError::NotConnected,
    }
}

impl State {
    /// Gives `id` back if nothing can refer to it any more.
    fn release(&mut self, id: u32) {
        let slot = &mut self.slots[id as usize];

        if matches!(slot.caller, Caller::Gone) && !slot.owed {
            slot.caller = Caller::Free;
            self.free.push(id);
        }
    }

    /// Takes an id for a request and frames it for sending.
    fn enqueue(
        &mut self,
        request: &[u8],
        timeout: Option<std::time::Duration>,
    ) -> Result<u32, RastcpError> {
        let id = match self.free.pop() {
            Some(id) => id,
            None => {
                let id = u32::try_from(self.slots.len()).map_err(|_| {
                    RastcpError::ProtocolError("too many requests in flight".to_string())
                })?;
                self.slots.push(Slot {
                    turn: 0,
                    batch: 0,
                    caller: Caller::Free,
                    owed: false,
                });
                id
            }
        };

        if let Err(err) = self.outbound.queue_tagged_copy(Tag::data(id), request) {
            self.free.push(id);
            return Err(err);
        }

        let received = self.received;
        let slot = &mut self.slots[id as usize];
        slot.turn = slot.turn.wrapping_add(1);
        slot.batch = self.batch;
        slot.caller = Caller::Waiting(None);
        slot.owed = true;
        let turn = slot.turn;

        if let Some(timeout) = timeout {
            self.deadlines.push_back(Expiry {
                expires: Instant::now() + timeout,
                id,
                turn,
                received,
            });
        }

        Ok(id)
    }

    /// Records the server's answer to `tag.id`. An error means the server is
    /// not following the protocol, and the connection cannot be trusted.
    fn deliver(
        &mut self,
        tag: Tag,
        body: Vec<u8>,
        wakers: &mut Vec<Waker>,
    ) -> Result<(), RastcpError> {
        let owed = self
            .slots
            .get(tag.id as usize)
            .is_some_and(|slot| slot.owed);

        if !owed {
            return Err(RastcpError::ProtocolError(format!(
                "the server answered request {}, which is not in flight",
                tag.id
            )));
        }

        self.received += 1;

        let outcome = match tag.kind {
            KIND_DATA => Ok(body),
            KIND_TIMED_OUT => Err(RastcpError::HandlerTimeout),
            KIND_FAILED => Err(RastcpError::ProtocolError(format!(
                "the server could not handle the request: {}",
                String::from_utf8_lossy(&body)
            ))),
            kind => Err(RastcpError::ProtocolError(format!(
                "the server sent a frame of unknown kind {kind}"
            ))),
        };

        let slot = &mut self.slots[tag.id as usize];
        slot.owed = false;

        if let Caller::Waiting(waker) = &mut slot.caller {
            wakers.extend(waker.take());
            slot.caller = Caller::Done(outcome.map_err(Unanswered::sent));
        }

        // Otherwise the request timed out here before the answer came, or its
        // caller stopped waiting. Either way the answer only frees the id.
        self.release(tag.id);

        Ok(())
    }

    /// Fails request `id` with `err`, if it is in flight: what [`State::lose`]
    /// then does not reach.
    fn refuse(&mut self, id: u32, err: RastcpError, wakers: &mut Vec<Waker>) {
        let Some(slot) = self.slots.get_mut(id as usize) else {
            return;
        };
        if !slot.owed {
            return;
        }
        slot.owed = false;
        if let Caller::Waiting(waker) = &mut slot.caller {
            wakers.extend(waker.take());
            slot.caller = Caller::Done(Err(Unanswered::sent(err)));
        }
        self.release(id);
    }

    /// The earliest request still waiting to give up, dropping records of
    /// those that no longer are.
    fn next_expiry(&mut self) -> Option<Expiry> {
        while let Some(expiry) = self.deadlines.front().copied() {
            let slot = &self.slots[expiry.id as usize];

            if slot.turn == expiry.turn && matches!(slot.caller, Caller::Waiting(_)) {
                return Some(expiry);
            }

            self.deadlines.pop_front();
        }

        None
    }

    /// Fails the request `expiry` names with a timeout, if it is still
    /// waiting. Its id stays taken until the server answers or the connection
    /// goes.
    fn expire(&mut self, expiry: Expiry, wakers: &mut Vec<Waker>) {
        let slot = &mut self.slots[expiry.id as usize];

        if slot.turn != expiry.turn {
            return;
        }

        if let Caller::Waiting(waker) = &mut slot.caller {
            wakers.extend(waker.take());
            // Even one not written yet: its frame stays queued, and may go.
            slot.caller = Caller::Done(Err(Unanswered::sent(RastcpError::ConnectionTimeout)));
        }
    }

    /// The connection is gone: nothing sent on it will be answered.
    fn lose(&mut self, reason: &RastcpError, wakers: &mut Vec<Waker>) {
        self.up = false;
        self.io_waker = None;
        self.outbound.clear();
        self.deadlines.clear();
        self.received = 0;

        for id in 0..self.slots.len() {
            let slot = &mut self.slots[id];

            if !slot.owed {
                continue;
            }
            slot.owed = false;

            if let Caller::Waiting(waker) = &mut slot.caller {
                wakers.extend(waker.take());
                // The queue it was in has just been cleared.
                let stage = if slot.batch == self.batch { Stage::NotWritten } else { Stage::Sent };
                slot.caller = Caller::Done(Err(Unanswered { error: replicate(reason), stage }));
            }

            self.release(id as u32);
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Every update under this lock is finished before anything that could
        // panic runs, so a poisoned lock still guards consistent state.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Makes sure a connection is up, opening one if there is none.
    async fn open(self: &Arc<Self>) -> Result<(), RastcpError> {
        let seen = self.lock().dials;
        let _opening = self.opening.lock().await;

        {
            let state = self.lock();

            if state.up {
                return Ok(());
            }

            // An attempt finished while this caller waited for its turn, and
            // it failed. That attempt was made for this caller too. Making
            // another for each caller in the queue would have a hundred
            // callers wait out a hundred handshake timeouts, one after the
            // other, to be told the same thing.
            if state.dials != seen {
                if let Some(err) = &state.dial_error {
                    return Err(replicate(err));
                }
            }
        }

        let dialled = self.dialer.open().await;

        let mut state = self.lock();
        state.dials += 1;

        let stream = match dialled {
            Ok(stream) => stream,
            Err(err) => {
                state.dial_error = Some(replicate(&err));
                return Err(err);
            }
        };

        state.dial_error = None;
        state.epoch += 1;
        state.up = true;
        state.received = 0;
        let epoch = state.epoch;
        drop(state);

        if self.dialer.local_driver {
            tokio::task::spawn_local(drive(self.clone(), stream, epoch));
        } else {
            tokio::spawn(drive(self.clone(), stream, epoch));
        }

        Ok(())
    }

    /// Gives the connection up: its requests fail now, and its task is left
    /// to notice that the connection is no longer current and close it.
    fn close(&self) {
        let mut wakers = Vec::new();
        {
            let mut state = self.lock();
            if !state.up {
                return;
            }
            wakers.extend(state.io_waker.take());
            state.epoch += 1;
            state.lose(&RastcpError::ConnectionClosed, &mut wakers);
        }

        for waker in wakers {
            waker.wake();
        }
    }
}

/// The task that owns a connection: writes what callers queue, reads what the
/// server answers, and times out what it does not.
async fn drive(shared: Arc<Shared>, mut stream: ClientStream, epoch: u64) {
    let mut link = Link {
        epoch,
        reader: FrameReader::tagged(),
        out: Vec::new(),
        written: 0,
        unflushed: false,
        inbox: Vec::new(),
        wakers: Vec::new(),
        deadline: shared.dialer.timeout.map(Deadline::new),
    };

    // Whatever ends this task, the client is told its connection is gone.
    // Without that a panic in here would leave every caller queueing requests
    // for a task that no longer exists, and nothing to time them out.
    let mut ended = Ended {
        shared: &shared,
        epoch,
        reason: RastcpError::ConnectionClosed,
    };

    match std::future::poll_fn(|cx| link.poll(&shared, &mut stream, cx)).await {
        Ok(()) => {
            debug!("Closing a multiplexed connection that was given up");
            // An orderly end: say so, but do not let a peer that is not
            // listening hold the task.
            let closing = std::time::Duration::from_secs(5);
            let _ = tokio::time::timeout(closing, stream.shutdown()).await;
        }
        Err(err) => {
            match err {
                RastcpError::ConnectionClosed => debug!("The multiplexed connection was closed"),
                ref err => warn!("The multiplexed connection was lost: {err}"),
            }
            ended.reason = err;
        }
    }
}

/// Marks a connection lost when the task that owned it ends.
struct Ended<'a> {
    shared: &'a Shared,
    epoch: u64,
    reason: RastcpError,
}

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        let mut wakers = Vec::new();
        {
            let mut state = self.shared.lock();
            // A newer connection may already be up, or this one may have been
            // given up and its requests failed already; then the state is not
            // this task's to clear.
            if state.epoch == self.epoch {
                state.lose(&self.reason, &mut wakers);
            }
        }
        for waker in wakers {
            waker.wake();
        }
    }
}

/// The largest buffer of written requests a connection keeps for the next.
const KEEP_OUT: usize = 1 << 20;

/// What the connection's task keeps between polls.
struct Link {
    /// The connection this task owns; see [`State::epoch`].
    epoch: u64,
    reader: FrameReader,
    /// Requests taken from the shared queue, being written.
    out: Vec<u8>,
    written: usize,
    unflushed: bool,
    /// Responses read and not yet handed out, so one lock hands out many.
    inbox: Vec<(Tag, Vec<u8>)>,
    wakers: Vec<Waker>,
    deadline: Option<Deadline>,
}

impl Link {
    /// Moves the connection along until neither direction can go further.
    /// Ready when it is over: `Ok` if it was asked to close.
    fn poll(
        &mut self,
        shared: &Shared,
        stream: &mut ClientStream,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), RastcpError>> {
        loop {
            let mut progressed = false;

            // Out: whatever callers have queued since the last look.
            if self.written == self.out.len() {
                let mut state = shared.lock();

                if state.epoch != self.epoch {
                    return Poll::Ready(Ok(()));
                }

                if state.outbound.is_empty() {
                    // Registered under the lock a caller queues under, so a
                    // request cannot slip in unseen between the two.
                    if !state
                        .io_waker
                        .as_ref()
                        .is_some_and(|waker| waker.will_wake(cx.waker()))
                    {
                        state.io_waker = Some(cx.waker().clone());
                    }
                } else {
                    state.outbound.swap(&mut self.out);
                    state.batch += 1;
                    self.written = 0;
                }
            }

            while self.written < self.out.len() {
                match Pin::new(&mut *stream).poll_write(cx, &self.out[self.written..]) {
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(std::io::Error::from(
                            std::io::ErrorKind::WriteZero,
                        )
                        .into()));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.written += n;
                        self.unflushed = true;
                        progressed = true;
                    }
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err.into())),
                    Poll::Pending => break,
                }
            }

            // A large request's buffer goes back once it is written. Kept, as
            // a small one's is, each connection would hold two of the largest
            // it ever sent.
            if self.written == self.out.len() && self.out.capacity() > KEEP_OUT {
                self.out = Vec::new();
                self.written = 0;
            }

            if self.written == self.out.len() && self.unflushed {
                match Pin::new(&mut *stream).poll_flush(cx) {
                    Poll::Ready(Ok(())) => self.unflushed = false,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err.into())),
                    Poll::Pending => {}
                }
            }

            // In: every response that has arrived.
            let mut broken = None;
            let mut oversized = None;
            while self.inbox.len() < DELIVER_AT {
                match self
                    .reader
                    .poll_tagged(stream, cx, shared.dialer.max_message_size)
                {
                    Poll::Ready(Ok(frame)) => self.inbox.push(frame),
                    Poll::Ready(Err(err)) => {
                        oversized = match &err {
                            RastcpError::MessageTooLarge { .. } => self.reader.oversized(),
                            _ => None,
                        };
                        broken = Some(err);
                        break;
                    }
                    Poll::Pending => break,
                }
            }

            // Responses read before the connection broke are still answers.
            let mut next = None;
            {
                let mut state = shared.lock();

                // Given up while this task was reading: what it read answers
                // requests that have already been failed.
                if state.epoch != self.epoch {
                    return Poll::Ready(Ok(()));
                }

                for (tag, body) in self.inbox.drain(..) {
                    progressed = true;
                    if let Err(err) = state.deliver(tag, body, &mut self.wakers) {
                        broken.get_or_insert(err);
                        oversized = None;
                        break;
                    }
                }

                // One answer too long for this client ends the connection
                // (its body is still on the wire), but only its request was
                // too large: that one is told so, every other request in
                // flight only that the connection closed under it.
                if let (Some(tag), Some(RastcpError::MessageTooLarge { len, max })) = (oversized, &broken) {
                    let refused = RastcpError::MessageTooLarge { len: *len, max: *max };
                    state.refuse(tag.id, refused, &mut self.wakers);
                    broken = Some(RastcpError::ConnectionClosed);
                }

                // Down before any caller is woken: one answered here sends
                // its next request at once, and while the connection still
                // counted as up that request went out on it and failed with
                // it, though it was never sent.
                if let Some(reason) = &broken {
                    state.lose(reason, &mut self.wakers);
                }

                if broken.is_none() && self.deadline.is_some() {
                    next = state.next_expiry();
                }
            }
            self.inbox.clear();

            // Woken outside the lock: each of them wants it at once.
            for waker in self.wakers.drain(..) {
                waker.wake();
            }

            if let Some(err) = broken {
                return Poll::Ready(Err(err));
            }

            // Time: the request that has waited longest.
            if let (Some(expiry), Some(deadline)) = (next, self.deadline.as_mut()) {
                if deadline.poll_expired(cx, expiry.expires).is_ready() {
                    let mut state = shared.lock();

                    if state.epoch != self.epoch {
                        return Poll::Ready(Ok(()));
                    }

                    // Not one frame since it was sent, for a whole timeout:
                    // the server is not slow, it is gone.
                    if state.received == expiry.received {
                        return Poll::Ready(Err(RastcpError::ConnectionTimeout));
                    }

                    state.expire(expiry, &mut self.wakers);
                    drop(state);

                    for waker in self.wakers.drain(..) {
                        waker.wake();
                    }
                    progressed = true;
                }
            }

            if !progressed {
                return Poll::Pending;
            }
        }
    }
}

/// One caller's wait for its response.
struct Wait<'a> {
    shared: &'a Shared,
    id: u32,
    collected: bool,
}

impl Wait<'_> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Vec<u8>, Unanswered>> {
        let mut state = self.shared.lock();
        let id = self.id as usize;

        match std::mem::replace(&mut state.slots[id].caller, Caller::Gone) {
            Caller::Done(outcome) => {
                self.collected = true;
                state.release(self.id);
                Poll::Ready(outcome)
            }
            Caller::Waiting(waker) => {
                let waker = match waker {
                    Some(waker) if waker.will_wake(cx.waker()) => waker,
                    _ => cx.waker().clone(),
                };
                state.slots[id].caller = Caller::Waiting(Some(waker));
                Poll::Pending
            }
            // Not reachable while this wait exists: only it moves the slot
            // out of the two states above. If it happens anyway the slot is
            // someone else's now, and is left exactly as it was found.
            other => {
                state.slots[id].caller = other;
                self.collected = true;
                Poll::Ready(Err(Unanswered::sent(RastcpError::NotConnected)))
            }
        }
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if self.collected {
            return;
        }

        // The caller stopped waiting. The server may still answer, so the id
        // is given back only once it has, or the connection is gone.
        let mut state = self.shared.lock();
        state.slots[self.id as usize].caller = Caller::Gone;
        state.release(self.id);
    }
}

impl MuxClient {
    pub(crate) fn new(dialer: Dialer) -> Self {
        let max_in_flight = dialer.max_in_flight;

        Self {
            shared: Arc::new(Shared {
                dialer,
                permits: Semaphore::new(max_in_flight),
                opening: tokio::sync::Mutex::new(()),
                state: Mutex::new(State {
                    epoch: 0,
                    up: false,
                    outbound: FrameWriter::new(),
                    batch: 0,
                    io_waker: None,
                    slots: Vec::new(),
                    free: Vec::new(),
                    deadlines: VecDeque::new(),
                    received: 0,
                    dials: 0,
                    dial_error: None,
                }),
                handles: AtomicUsize::new(1),
            }),
        }
    }

    /// Opens the connection now instead of with the first request.
    pub async fn connect(&self) -> Result<(), RastcpError> {
        self.shared.open().await
    }

    pub fn is_connected(&self) -> bool {
        self.shared.lock().up
    }

    /// The number of the connection that is open now, another for each one
    /// this client opens; `None` without one. What a server keeps for a
    /// connection is gone once the number is not the one it was made under.
    pub fn connection(&self) -> Option<u64> {
        let state = self.shared.lock();
        state.up.then_some(state.epoch)
    }

    /// Sends a request and returns its response.
    ///
    /// Any number of these may be in flight at once, from any number of
    /// tasks; past the client's limit a caller waits its turn here. Dropping
    /// the returned future abandons the wait, not the request: it may already
    /// have reached the server.
    pub async fn send(&self, request: &[u8]) -> Result<Vec<u8>, RastcpError> {
        self.send_tracked(request).await.map_err(|failed| failed.error)
    }

    /// [`MuxClient::send`], whose failure also says whether the request had
    /// left: only one that had not can be sent again without the risk of
    /// being carried out twice.
    pub async fn send_tracked(&self, request: &[u8]) -> Result<Vec<u8>, Unanswered> {
        let _permit = self
            .shared
            .permits
            .acquire()
            .await
            .map_err(|_| Unanswered::not_taken(RastcpError::NotConnected))?;

        let id = loop {
            {
                let mut state = self.shared.lock();

                if state.up {
                    let id = state
                        .enqueue(request, self.shared.dialer.timeout)
                        .map_err(Unanswered::not_taken)?;
                    let waker = state.io_waker.take();
                    drop(state);

                    if let Some(waker) = waker {
                        waker.wake();
                    }
                    break id;
                }
            }

            self.shared.open().await.map_err(Unanswered::not_taken)?;
        };

        let mut wait = Wait {
            shared: &self.shared,
            id,
            collected: false,
        };

        std::future::poll_fn(|cx| wait.poll(cx)).await
    }

    /// Closes the connection. Requests in flight fail; the next request opens
    /// a new connection.
    pub async fn close(&self) {
        self.shared.close();
    }
}

impl Clone for MuxClient {
    fn clone(&self) -> Self {
        self.shared.handles.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl Drop for MuxClient {
    fn drop(&mut self) {
        // The connection's task holds the shared state too, so it would never
        // be dropped on its own: the last handle has to tell the task to go.
        if self.shared.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.close();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request the connection's task had taken may have run; one still in
    /// the queue when the connection went has not, and says so.
    #[test]
    fn a_lost_connection_tells_the_queued_from_the_sent() {
        let mut state = State {
            epoch: 1,
            up: true,
            outbound: FrameWriter::new(),
            batch: 0,
            io_waker: None,
            slots: Vec::new(),
            free: Vec::new(),
            deadlines: VecDeque::new(),
            received: 0,
            dials: 1,
            dial_error: None,
        };
        let stage = |state: &State, id: u32| match &state.slots[id as usize].caller {
            Caller::Done(Err(failed)) => failed.stage,
            _ => panic!("request {id} has no failure"),
        };

        let taken = state.enqueue(b"one", None).unwrap();
        let mut out = Vec::new();
        state.outbound.swap(&mut out);
        state.batch += 1;
        assert!(!out.is_empty());
        let queued = state.enqueue(b"two", None).unwrap();

        state.lose(&RastcpError::ConnectionClosed, &mut Vec::new());
        assert_eq!(stage(&state, taken), Stage::Sent);
        assert_eq!(stage(&state, queued), Stage::NotWritten);
        assert!(state.outbound.is_empty(), "what was not sent is not sent later either");
    }
}

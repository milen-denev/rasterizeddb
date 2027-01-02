//! The few pgwire messages the gateway reads or writes (§4.9 G4).
//!
//! The gateway reads framing (a type byte and a length) for every message,
//! and the contents of only: the startup packet, Query, Parse, Bind,
//! Close, SASL responses, the ReadyForQuery status and an ErrorResponse's
//! SQLSTATE. Everything else, rows included, is copied as bytes.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const SSL_REQUEST: i32 = 80_877_103;
pub const GSSENC_REQUEST: i32 = 80_877_104;
pub const CANCEL_REQUEST: i32 = 80_877_102;
pub const PROTOCOL_3: i32 = 196_608;

/// A buffered reader of frontend messages.
pub struct MsgReader {
    buf: Vec<u8>,
    start: usize,
    end: usize,
    max: usize,
    /// The share of the gateway's large-message memory this reader's buffer
    /// holds (none before the login: `max` is small until then).
    held: Option<Held>,
    /// A refused message being read past: its type, why, and how many of its
    /// bytes are still to come. Kept here, so a cancelled read resumes.
    skipping: Option<(u8, Refused, usize)>,
    /// Until when a large message whose length was read waits for memory.
    /// Kept here for the same reason.
    waiting: Option<std::time::Instant>,
    /// Part of a message is in the buffer: what is held for it stays held
    /// when the read is cancelled and resumed.
    partial: bool,
    /// How long a message under way may go without a byte (`None` before the
    /// login, which has a deadline of its own), since when it has, and when
    /// one that memory is held for has to be here whole.
    stall: Option<std::time::Duration>,
    stalled_from: Option<std::time::Instant>,
    due: Option<std::time::Instant>,
    /// Bytes of that one since the last [`LARGE_MESSAGE`] of them, and until
    /// when the next have to be here.
    step: Option<(usize, std::time::Instant)>,
}

/// The largest message a client may send before it is logged in. A login
/// message is a password or a SCRAM exchange; PostgreSQL bounds it alike.
pub const MAX_LOGIN_MESSAGE: usize = 64 << 10;

/// Messages up to this size are not counted against the gateway's memory for
/// large ones: a statement of ordinary size costs no shared counter.
pub const LARGE_MESSAGE: usize = 1 << 20;

/// What a connection buffers past this counts against its database's
/// [`Share`]; up to it a message costs no shared counter at all.
pub const COUNTED: usize = 64 << 10;

/// The slowest a message may arrive once memory is held for all of it.
pub const LEAST_RATE: usize = 32 << 10;

/// What [`LARGE_MESSAGE`] bytes take at that rate.
const STEP_TIME: std::time::Duration = std::time::Duration::from_secs((LARGE_MESSAGE / LEAST_RATE) as u64);

/// Why a message was read past instead of returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// It is this long, over `max_message_bytes`.
    TooLong(usize),
    /// It would fit, but the gateway's memory for large messages is taken.
    NoMemory(usize),
}

/// What [`MsgReader::next_or_skip`] found.
pub enum Next<'a> {
    Message(u8, &'a [u8]),
    /// One over [`LARGE_MESSAGE`], with what is held for it: handed over, not
    /// lent, as a copy would take its size a second time.
    Large(u8, Vec<u8>, Held),
    /// A message that was not kept; the stream stands at the one after it.
    Refused(u8, Refused),
}

/// Bytes of large messages held by the whole process, and the most it may.
pub struct LargeMemory {
    used: std::sync::atomic::AtomicUsize,
    limit: usize,
    /// How long a message waits for the others to be answered before it is
    /// refused. Its client is not read from meanwhile, so it stops sending.
    wait: std::time::Duration,
    freed: tokio::sync::Notify,
}

/// What one database's clients buffer in this gateway, and the most they may
/// (`Config::database_large_share`): one customer's large messages then wait
/// for one another, not everyone else's for them.
#[derive(Debug)]
pub struct Share {
    used: std::sync::atomic::AtomicUsize,
    limit: std::sync::atomic::AtomicUsize,
    /// How much of the [`LargeMemory`] its holders have.
    whole: std::sync::atomic::AtomicUsize,
}

impl Share {
    pub fn new(limit: usize) -> Share {
        Share { used: Default::default(), limit: limit.into(), whole: Default::default() }
    }

    pub fn set_limit(&self, limit: usize) {
        self.limit.store(limit, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn used(&self) -> usize {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl LargeMemory {
    pub fn new(limit: usize, wait: std::time::Duration) -> std::sync::Arc<LargeMemory> {
        std::sync::Arc::new(LargeMemory { used: Default::default(), limit, wait, freed: Default::default() })
    }

    pub fn used(&self) -> usize {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// One holder's part of a [`LargeMemory`] and of its database's [`Share`],
/// given back when dropped.
pub struct Held {
    of: std::sync::Arc<LargeMemory>,
    share: Option<std::sync::Arc<Share>>,
    /// Counted in `of`: only what is over `from`.
    bytes: usize,
    /// Counted in `share`: what is over [`COUNTED`].
    shared: usize,
    /// [`LARGE_MESSAGE`], or [`COUNTED`] for what may stay for long.
    from: usize,
}

impl Held {
    pub fn new(of: &std::sync::Arc<LargeMemory>) -> Held {
        Held { of: of.clone(), share: None, bytes: 0, shared: 0, from: LARGE_MESSAGE }
    }

    /// Counted in the whole gateway's memory from [`COUNTED`] on: for what is
    /// kept until a client acts, and not for one message's time.
    pub fn lasting(mut self) -> Held {
        self.from = COUNTED;
        self
    }

    /// Another holder of the same memory, with nothing yet.
    fn another(&self) -> Held {
        Held { of: self.of.clone(), share: self.share.clone(), bytes: 0, shared: 0, from: self.from }
    }

    /// Counted in `share` too.
    pub fn sharing(mut self, share: &std::sync::Arc<Share>) -> Held {
        self.share = Some(share.clone());
        self
    }

    /// Whether `bytes` fit when nobody else holds any.
    fn could_hold(&self, bytes: usize) -> bool {
        (bytes <= self.from || bytes <= self.of.limit)
            && self.share.as_ref().is_none_or(|s| bytes <= COUNTED || bytes <= s.limit.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Holds `bytes` from now on (nothing when that is an ordinary size);
    /// `false`, and what was held before stays, when a limit forbids it.
    pub fn hold(&mut self, bytes: usize) -> bool {
        self.hold_part(bytes, bytes)
    }

    /// [`Self::hold`], with `arrived` of the `bytes` here so far: its own
    /// database's share is asked for all of them, so that its messages take
    /// turns, and the memory everybody shares for those alone.
    fn hold_part(&mut self, bytes: usize, arrived: usize) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let whole = if arrived > self.from { arrived } else { 0 };
        let mine = if bytes > COUNTED && self.share.is_some() { bytes } else { 0 };
        if let Some(s) = &self.share
            && mine > self.shared
        {
            let (add, limit) = (mine - self.shared, s.limit.load(Relaxed));
            if s.used.fetch_update(Relaxed, Relaxed, |u| u.checked_add(add).filter(|&n| n <= limit)).is_err() {
                return false;
            }
        }
        if whole > self.bytes && !self.more_of_the_whole(whole - self.bytes) {
            if let Some(s) = &self.share
                && mine > self.shared
            {
                s.used.fetch_sub(mine - self.shared, Relaxed);
            }
            return false;
        }
        let gave = whole < self.bytes || mine < self.shared;
        if whole < self.bytes {
            self.of.used.fetch_sub(self.bytes - whole, Relaxed);
            if let Some(s) = &self.share {
                s.whole.fetch_sub(self.bytes - whole, Relaxed);
            }
        }
        if let Some(s) = &self.share
            && mine < self.shared
        {
            s.used.fetch_sub(self.shared - mine, Relaxed);
        }
        if gave {
            self.of.freed.notify_waiters();
        }
        (self.bytes, self.shared) = (whole, mine);
        true
    }

    /// `add` more of the memory everybody shares. Beside others a database
    /// gets no more than it leaves free, so there is always some for one that
    /// holds none; alone, its share is its only limit.
    fn more_of_the_whole(&self, add: usize) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let limit = self.of.limit;
        let own = self.share.as_ref().map(|s| s.whole.load(Relaxed).saturating_add(add));
        let fits = |n: usize| n <= limit && own.is_none_or(|own| own >= n || own <= limit - n);
        if self.of.used.fetch_update(Relaxed, Relaxed, |u| u.checked_add(add).filter(|&n| fits(n))).is_err() {
            return false;
        }
        if let Some(s) = &self.share {
            s.whole.fetch_add(add, Relaxed);
        }
        true
    }

    /// [`Self::hold`], waiting for others to give back for
    /// `large_message_wait` at most.
    pub async fn hold_in_time(&mut self, bytes: usize) -> bool {
        let of = self.of.clone();
        let until = tokio::time::Instant::now() + of.wait;
        loop {
            let mut freed = std::pin::pin!(of.freed.notified());
            freed.as_mut().enable();
            if self.hold(bytes) {
                return true;
            }
            if !self.could_hold(bytes) || tokio::time::timeout_at(until, freed).await.is_err() {
                return false;
            }
        }
    }

    /// Takes over what `other`, of the same memory, holds.
    pub fn take_over(&mut self, mut other: Held) {
        self.bytes += std::mem::take(&mut other.bytes);
        self.shared += std::mem::take(&mut other.shared);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.hold(0);
    }
}

impl MsgReader {
    pub fn new(capacity: usize, max: usize) -> MsgReader {
        MsgReader {
            buf: vec![0; capacity.max(512)],
            start: 0,
            end: 0,
            max,
            held: None,
            skipping: None,
            waiting: None,
            partial: false,
            stall: None,
            stalled_from: None,
            due: None,
            step: None,
        }
    }

    /// From the login on: messages up to `max`, the large ones counted in
    /// `memory`.
    pub fn logged_in(&mut self, max: usize, memory: &std::sync::Arc<LargeMemory>) {
        self.max = max;
        self.held = Some(Held::new(memory));
    }

    /// The database's share this reader's buffer counts in, and how long a
    /// message under way may stop arriving (zero: for ever).
    pub fn bounded_by(&mut self, share: &std::sync::Arc<Share>, stall: std::time::Duration) {
        self.held = self.held.take().map(|h| h.sharing(share));
        self.stall = (!stall.is_zero()).then_some(stall);
    }

    /// Bytes buffered but not yet taken.
    pub fn buffered(&self) -> usize {
        self.end - self.start
    }

    /// Gives back a buffer a large message grew, while nothing is buffered
    /// (G8): called between batches.
    pub fn trim(&mut self) {
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
            if self.buf.len() > 64 << 10 {
                self.buf.truncate(16 << 10);
                self.buf.shrink_to(16 << 10);
            }
        }
        // What was held for messages handed over since goes back, up to what
        // is still buffered. Never in the middle of one: its memory was
        // waited for.
        if !self.partial
            && let Some(held) = &mut self.held
        {
            held.hold(if self.buf.len() > COUNTED { self.buf.len() } else { 0 });
        }
    }

    /// Until when the next byte has to come: `None` between messages, where a
    /// client may be quiet for as long as it likes.
    fn deadline(&mut self) -> Option<std::time::Instant> {
        let stall = self.stall?;
        if self.start == self.end && self.skipping.is_none() {
            return None;
        }
        // Counted from the first wait for it, not from the last byte: what
        // came in the meantime is in the socket, and a statement may have run
        // since. Kept, so that a cancelled read does not start it again.
        let at = *self.stalled_from.get_or_insert_with(std::time::Instant::now) + stall;
        let at = self.due.map_or(at, |due| due.min(at));
        Some(self.step.map_or(at, |(_, due)| due.min(at)))
    }

    async fn fill<S: AsyncRead + Unpin>(&mut self, s: &mut S, need: usize) -> io::Result<()> {
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        }
        while self.end - self.start < need {
            if self.start > 0 && (self.buf.len() - self.end) < need {
                self.buf.copy_within(self.start..self.end, 0);
                self.end -= self.start;
                self.start = 0;
            }
            // Full, and all of it of what is waited for. The buffer doubles as
            // the bytes come: a length is only what the client says, and five
            // bytes of it must not take a gigabyte here.
            if self.end == self.buf.len() {
                // A large message gets what it needs and no more: the next
                // power of two is up to twice the memory.
                let whole = if need > LARGE_MESSAGE { need } else { need.next_power_of_two() };
                let len = whole.min((self.buf.len() * 2).max(COUNTED));
                self.buf.reserve_exact(len - self.buf.len());
                self.buf.resize(len, 0);
            }
            let n = match self.deadline() {
                None => s.read(&mut self.buf[self.end..]).await?,
                Some(at) => tokio::time::timeout_at(at.into(), s.read(&mut self.buf[self.end..]))
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "a message stopped arriving before its end"))??,
            };
            self.stalled_from = None;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "client closed the connection"));
            }
            self.end += n;
            if let (Some((came, due)), Some(stall)) = (&mut self.step, self.stall) {
                *came += n;
                if *came >= LARGE_MESSAGE {
                    *came = 0;
                    *due = std::time::Instant::now() + stall + STEP_TIME;
                }
            }
        }
        Ok(())
    }

    /// The startup packet: `len:i32 ‖ code:i32 ‖ rest`, returned as
    /// `(code, rest)`.
    pub async fn startup<S: AsyncRead + Unpin>(&mut self, s: &mut S) -> io::Result<(i32, Vec<u8>)> {
        self.fill(s, 8).await?;
        let len = i32::from_be_bytes(self.buf[self.start..self.start + 4].try_into().unwrap());
        if !(8..=10_000).contains(&len) {
            return Err(protocol("invalid startup packet length"));
        }
        let len = len as usize;
        self.fill(s, len).await?;
        let code = i32::from_be_bytes(self.buf[self.start + 4..self.start + 8].try_into().unwrap());
        let rest = self.buf[self.start + 8..self.start + len].to_vec();
        self.start += len;
        Ok((code, rest))
    }

    /// The next message, whole: `(type, the message's bytes including type
    /// and length)`. Valid until the next call. One that is too large is an
    /// error: what a login wants.
    pub async fn next<S: AsyncRead + Unpin>(&mut self, s: &mut S) -> io::Result<(u8, &[u8])> {
        let max = self.max;
        match self.next_or_skip(s).await? {
            Next::Message(t, m) => Ok((t, m)),
            // Only after the login, which reads with `next_or_skip`.
            Next::Large(_, m, _) => Err(protocol(&format!("message of {} bytes refused (the largest here is {max})", m.len()))),
            Next::Refused(_, Refused::TooLong(len) | Refused::NoMemory(len)) => {
                Err(protocol(&format!("message of {len} bytes refused (the largest here is {max})")))
            }
        }
    }

    /// [`Self::next`], except that a message too large to take is read past,
    /// a buffer at a time, so the client can be answered with an error and
    /// keep its connection. May be cancelled and called again.
    pub async fn next_or_skip<S: AsyncRead + Unpin>(&mut self, s: &mut S) -> io::Result<Next<'_>> {
        if self.skipping.is_none() {
            self.fill(s, 5).await?;
            let t = self.buf[self.start];
            let len = i32::from_be_bytes(self.buf[self.start + 1..self.start + 5].try_into().unwrap());
            if len < 4 {
                return Err(protocol(&format!("invalid message length {len}")));
            }
            let len = len as usize;
            let total = 1 + len;
            self.partial = true;
            let refused = if len > self.max {
                Some(Refused::TooLong(len))
            } else if total > COUNTED && !self.arrives(s, total).await? {
                Some(Refused::NoMemory(len))
            } else {
                None
            };
            match refused {
                None => {
                    self.fill(s, total).await?;
                    (self.partial, self.due, self.step) = (false, None, None);
                    let at = self.start;
                    if total > LARGE_MESSAGE
                        && let Some(held) = &mut self.held
                    {
                        // The buffer itself goes, and what came behind the
                        // message stays in a new one.
                        let behind = &self.buf[at + total..self.end];
                        let mut buf = vec![0; behind.len().max(16 << 10)];
                        buf[..behind.len()].copy_from_slice(behind);
                        let left = behind.len();
                        let mut m = std::mem::replace(&mut self.buf, buf);
                        m.truncate(at + total);
                        m.drain(..at);
                        (self.start, self.end) = (0, left);
                        let empty = held.another();
                        return Ok(Next::Large(t, m, std::mem::replace(held, empty)));
                    }
                    self.start += total;
                    return Ok(Next::Message(t, &self.buf[at..at + total]));
                }
                // Before the login there is nobody to keep a connection for.
                Some(_) if self.held.is_none() => {
                    return Err(protocol(&format!("message of {len} bytes refused (the largest here is {})", self.max)));
                }
                Some(why) => {
                    (self.partial, self.due, self.step) = (false, None, None);
                    // What came of it goes at once, and what was held for it:
                    // its rest may be long in coming.
                    let n = total.min(self.end - self.start);
                    self.start += n;
                    self.skipping = Some((t, why, total - n));
                    self.trim();
                }
            }
        }
        loop {
            let (t, why, left) = self.skipping.expect("set above, or by the call this one resumes");
            let n = left.min(self.end - self.start);
            self.start += n;
            if n == left {
                self.skipping = None;
                return Ok(Next::Refused(t, why));
            }
            self.skipping = Some((t, why, left - n));
            self.fill(s, 1).await?;
        }
    }

    /// Reads a message of `total` bytes, over [`COUNTED`], waiting for the
    /// memory of each part before it is read: `false` when there is none. So
    /// what is held is what clients send, not what they announce. One up to
    /// [`LARGE_MESSAGE`] is only asked for, and read by the caller. May be
    /// cancelled and called again: what is held is only ever raised.
    async fn arrives<S: AsyncRead + Unpin>(&mut self, s: &mut S, total: usize) -> io::Result<bool> {
        self.fill(s, COUNTED).await?;
        if total <= LARGE_MESSAGE {
            return Ok(self.memory_for(total, 0).await);
        }
        if self.held.as_ref().is_some_and(|h| !h.could_hold(total)) {
            return Ok(false);
        }
        if self.due.is_none()
            && let Some(stall) = self.stall
        {
            let now = std::time::Instant::now();
            self.due = Some(now + stall + std::time::Duration::from_secs((total / LEAST_RATE) as u64));
            self.step = Some((0, now + stall + STEP_TIME));
        }
        // Its database's share is asked for the whole message once a part of
        // it is here: messages that each held their first half would wait for
        // one another. The memory the databases share is taken as it comes.
        let part = (total / 16).max(LARGE_MESSAGE);
        let mut here = COUNTED;
        while here < total {
            let next = here.saturating_mul(2).min(total);
            let share = if here >= part { total } else { part.max(next) };
            if !self.memory_for(share, next).await {
                return Ok(false);
            }
            self.fill(s, next).await?;
            here = next;
        }
        Ok(true)
    }

    /// Waits until `need` bytes can be held, `arrived` of them here or about
    /// to be, for `large_message_wait` at most.
    async fn memory_for(&mut self, need: usize, arrived: usize) -> bool {
        let Some(held) = self.held.as_mut() else { return true };
        let whole = if arrived > held.from { arrived } else { 0 };
        let mine = if held.share.is_some() { need } else { 0 };
        if mine <= held.shared && whole <= held.bytes {
            return true;
        }
        // Read again from its start after a cancelled wait: never less than
        // is held by now.
        let (need, arrived) = (need.max(held.shared), arrived.max(held.bytes));
        if !held.could_hold(need) {
            return false;
        }
        let of = held.of.clone();
        let until = *self.waiting.get_or_insert_with(|| std::time::Instant::now() + of.wait);
        loop {
            let mut freed = std::pin::pin!(of.freed.notified());
            // Counted as waiting before it looks: what is given back in
            // between wakes it.
            freed.as_mut().enable();
            let got = held.hold_part(need, arrived);
            let now = std::time::Instant::now();
            if got || now >= until {
                self.waiting = None;
                // Nobody read from the client meanwhile: not its delay.
                let waited = (now + of.wait).saturating_duration_since(until);
                self.due = self.due.map(|due| due + waited);
                self.step = self.step.map(|(came, due)| (came, due + waited));
                return got;
            }
            let _ = tokio::time::timeout_at(until.into(), freed).await;
        }
    }

    /// Takes the bytes the client sent after a startup packet that turned
    /// into TLS: none may be pending, or the client sent plaintext early.
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }
}

pub fn protocol(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

/// A message's body (after type and length).
/// The SQL of a batch that is exactly one simple Query message.
pub fn query_text(msg: &[u8]) -> Option<String> {
    let mut it = messages(msg);
    let (t, m) = it.next()?;
    if t != b'Q' || it.next().is_some() {
        return None;
    }
    cstr(body(m)).map(|(s, _)| s.to_string())
}

pub fn body(msg: &[u8]) -> &[u8] {
    &msg[5..]
}

/// A NUL-terminated string at the start of `b`, and what follows it.
pub fn cstr(b: &[u8]) -> Option<(&str, &[u8])> {
    let nul = b.iter().position(|&c| c == 0)?;
    Some((std::str::from_utf8(&b[..nul]).ok()?, &b[nul + 1..]))
}

/// The startup packet's parameters.
pub fn startup_params(rest: &[u8]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut b = rest;
    while let Some((k, r)) = cstr(b) {
        if k.is_empty() {
            break;
        }
        let Some((v, r)) = cstr(r) else { break };
        out.push((k.to_string(), v.to_string()));
        b = r;
    }
    out
}

/// The time zone a StartupMessage asks for, as a shard reads it: `TimeZone`
/// in any case (libpq's `PGTZ` sends `timezone`), or `-c timezone=…` or
/// `--timezone=…` inside `options`.
pub fn startup_time_zone(params: &[(String, String)]) -> Option<&str> {
    let named = |n: &str| params.iter().find(|(k, _)| k.eq_ignore_ascii_case(n)).map(|(_, v)| v.as_str());
    named("timezone").or_else(|| {
        // The first one of several, as the shard takes it.
        named("options")?.split_ascii_whitespace().find_map(|word| {
            let word = word.strip_prefix("--").or_else(|| word.strip_prefix("-c")).unwrap_or(word);
            let (name, value) = word.split_once('=')?;
            (name.eq_ignore_ascii_case("timezone") && !value.is_empty()).then_some(value)
        })
    })
}

/// A Parse message: `(statement name, query text, raw message)`.
pub fn parse_parse(msg: &[u8]) -> Option<(&str, &str)> {
    let (name, rest) = cstr(body(msg))?;
    let (query, _) = cstr(rest)?;
    Some((name, query))
}

/// A Bind message, as much as routing needs.
pub struct Bind<'a> {
    pub statement: &'a str,
    formats: &'a [u8],
    nformats: usize,
    params: &'a [u8],
    nparams: usize,
}

pub fn parse_bind(msg: &[u8]) -> Option<Bind<'_>> {
    let (_portal, rest) = cstr(body(msg))?;
    let (statement, rest) = cstr(rest)?;
    let nformats = u16::from_be_bytes(rest.get(0..2)?.try_into().ok()?) as usize;
    let formats = rest.get(2..2 + 2 * nformats)?;
    let rest = &rest[2 + 2 * nformats..];
    let nparams = u16::from_be_bytes(rest.get(0..2)?.try_into().ok()?) as usize;
    Some(Bind { statement, formats, nformats, params: &rest[2..], nparams })
}

impl<'a> Bind<'a> {
    /// Parameter `i` (0-based): `(binary, bytes)`, `None` bytes for NULL;
    /// `None` when there is no such parameter or the message is malformed.
    pub fn param(&self, i: usize) -> Option<(bool, Option<&'a [u8]>)> {
        if i >= self.nparams {
            return None;
        }
        let mut at = 0usize;
        for j in 0..=i {
            let len = i32::from_be_bytes(self.params.get(at..at + 4)?.try_into().ok()?);
            at += 4;
            let value = if len < 0 {
                None
            } else {
                let v = self.params.get(at..at + len as usize)?;
                at += len as usize;
                Some(v)
            };
            if j == i {
                let fmt = match self.nformats {
                    0 => 0,
                    1 => i16::from_be_bytes(self.formats[0..2].try_into().ok()?),
                    _ => i16::from_be_bytes(self.formats.get(2 * i..2 * i + 2)?.try_into().ok()?),
                };
                return Some((fmt == 1, value));
            }
        }
        None
    }
}

/// A Bind message whole: every parameter with its format code, and the
/// result format codes as sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindAll {
    pub portal: String,
    pub statement: String,
    pub params: Vec<(i16, Option<Vec<u8>>)>,
    pub results: Vec<i16>,
}

pub fn parse_bind_all(msg: &[u8]) -> Option<BindAll> {
    let (portal, rest) = cstr(body(msg))?;
    let (statement, rest) = cstr(rest)?;
    let i16_at = |b: &[u8], at: usize| b.get(at..at + 2).map(|x| i16::from_be_bytes([x[0], x[1]]));
    let nformats = i16_at(rest, 0)? as u16 as usize;
    let mut formats = Vec::with_capacity(nformats);
    for k in 0..nformats {
        formats.push(i16_at(rest, 2 + 2 * k)?);
    }
    let mut at = 2 + 2 * nformats;
    let nparams = i16_at(rest, at)? as u16 as usize;
    at += 2;
    let mut params = Vec::with_capacity(nparams);
    for k in 0..nparams {
        let len = i32::from_be_bytes(rest.get(at..at + 4)?.try_into().ok()?);
        at += 4;
        let value = if len < 0 {
            None
        } else {
            let v = rest.get(at..at + len as usize)?.to_vec();
            at += len as usize;
            Some(v)
        };
        let fmt = match nformats {
            0 => 0,
            1 => formats[0],
            _ => *formats.get(k)?,
        };
        params.push((fmt, value));
    }
    let nresults = i16_at(rest, at)? as u16 as usize;
    at += 2;
    let mut results = Vec::with_capacity(nresults);
    for k in 0..nresults {
        results.push(i16_at(rest, at + 2 * k)?);
    }
    Some(BindAll { portal: portal.to_string(), statement: statement.to_string(), params, results })
}

/// A Bind message for `bind`, each parameter's format code written out.
pub fn encode_bind(out: &mut Vec<u8>, bind: &BindAll) {
    let mut b = Vec::new();
    b.extend_from_slice(bind.portal.as_bytes());
    b.push(0);
    b.extend_from_slice(bind.statement.as_bytes());
    b.push(0);
    b.extend_from_slice(&(bind.params.len() as u16).to_be_bytes());
    for (f, _) in &bind.params {
        b.extend_from_slice(&f.to_be_bytes());
    }
    b.extend_from_slice(&(bind.params.len() as u16).to_be_bytes());
    for (_, v) in &bind.params {
        match v {
            Some(v) => {
                b.extend_from_slice(&(v.len() as i32).to_be_bytes());
                b.extend_from_slice(v);
            }
            None => b.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    b.extend_from_slice(&(bind.results.len() as u16).to_be_bytes());
    for r in &bind.results {
        b.extend_from_slice(&r.to_be_bytes());
    }
    put(out, b'B', &b);
}

/// A Parse message's parameter type OIDs (0 where unspecified).
pub fn parse_types(msg: &[u8]) -> Option<Vec<u32>> {
    let (_, rest) = cstr(body(msg))?;
    let (_, rest) = cstr(rest)?;
    let n = rest.get(0..2).map(|x| u16::from_be_bytes([x[0], x[1]]))? as usize;
    (0..n).map(|k| rest.get(2 + 4 * k..6 + 4 * k).map(|x| u32::from_be_bytes([x[0], x[1], x[2], x[3]]))).collect()
}

pub fn encode_parse(out: &mut Vec<u8>, name: &str, query: &str, types: &[u32]) {
    let mut b = Vec::with_capacity(query.len() + name.len() + 4 + 4 * types.len());
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    b.extend_from_slice(query.as_bytes());
    b.push(0);
    b.extend_from_slice(&(types.len() as u16).to_be_bytes());
    for t in types {
        b.extend_from_slice(&t.to_be_bytes());
    }
    put(out, b'P', &b);
}

/// Describe (`b'S'` statement or `b'P'` portal), Execute (no row limit)
/// and Sync, for the unnamed statement and portal.
pub fn encode_describe(out: &mut Vec<u8>, kind: u8) {
    put(out, b'D', &[kind, 0]);
}

pub fn encode_execute(out: &mut Vec<u8>) {
    put(out, b'E', &[0, 0, 0, 0, 0]);
}

pub fn encode_sync(out: &mut Vec<u8>) {
    put(out, b'S', &[]);
}

/// A Close message: `(b'S' or b'P', name)`.
pub fn parse_close(msg: &[u8]) -> Option<(u8, &str)> {
    let b = body(msg);
    let kind = *b.first()?;
    let (name, _) = cstr(&b[1..])?;
    Some((kind, name))
}

/// A Query message's text.
pub fn parse_query(msg: &[u8]) -> Option<&str> {
    cstr(body(msg)).map(|(q, _)| q)
}

// ------------------------------------------------------------ backend side

/// Appends a backend message `t ‖ len ‖ body`.
pub fn put(out: &mut Vec<u8>, t: u8, body: &[u8]) {
    out.push(t);
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
}

pub fn ready(out: &mut Vec<u8>, status: u8) {
    put(out, b'Z', &[status]);
}

pub fn command_complete(out: &mut Vec<u8>, tag: &str) {
    let mut b = tag.as_bytes().to_vec();
    b.push(0);
    put(out, b'C', &b);
}

/// What a client is told once a connection: `57P03` always means that the
/// statement did not run (docs/gateway.md, Errors).
pub const EXACT_REFUSALS: (&str, &str) = ("rdb.refusals", "exact");

pub fn parameter_status(out: &mut Vec<u8>, k: &str, v: &str) {
    let mut b = Vec::with_capacity(k.len() + v.len() + 2);
    b.extend_from_slice(k.as_bytes());
    b.push(0);
    b.extend_from_slice(v.as_bytes());
    b.push(0);
    put(out, b'S', &b);
}

/// An ErrorResponse (`severity` ERROR or FATAL).
pub fn error(out: &mut Vec<u8>, severity: &str, sqlstate: &str, message: &str) {
    let mut b = Vec::with_capacity(32 + message.len());
    for (f, v) in [(b'S', severity), (b'V', severity), (b'C', sqlstate), (b'M', message)] {
        b.push(f);
        b.extend_from_slice(v.as_bytes());
        b.push(0);
    }
    b.push(0);
    put(out, b'E', &b);
}

pub fn notice(out: &mut Vec<u8>, message: &str) {
    let mut b = Vec::new();
    for (f, v) in [(b'S', "NOTICE"), (b'V', "NOTICE"), (b'C', "00000"), (b'M', message)] {
        b.push(f);
        b.extend_from_slice(v.as_bytes());
        b.push(0);
    }
    b.push(0);
    put(out, b'N', &b);
}

/// A RowDescription of text columns.
pub fn row_description(out: &mut Vec<u8>, names: &[&str]) {
    let mut b = (names.len() as i16).to_be_bytes().to_vec();
    for n in names {
        b.extend_from_slice(n.as_bytes());
        b.push(0);
        b.extend_from_slice(&0i32.to_be_bytes()); // table oid
        b.extend_from_slice(&0i16.to_be_bytes()); // attnum
        b.extend_from_slice(&25i32.to_be_bytes()); // text
        b.extend_from_slice(&(-1i16).to_be_bytes());
        b.extend_from_slice(&(-1i32).to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes()); // text format
    }
    put(out, b'T', &b);
}

/// A DataRow of text values.
pub fn data_row(out: &mut Vec<u8>, values: &[Option<&str>]) {
    let mut b = (values.len() as i16).to_be_bytes().to_vec();
    for v in values {
        match v {
            Some(s) => {
                b.extend_from_slice(&(s.len() as i32).to_be_bytes());
                b.extend_from_slice(s.as_bytes());
            }
            None => b.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    put(out, b'D', &b);
}

/// The backend messages in `b`, as `(type, whole message)`; stops at a
/// partial one.
pub fn messages(b: &[u8]) -> impl Iterator<Item = (u8, &[u8])> {
    let mut at = 0usize;
    std::iter::from_fn(move || {
        let t = *b.get(at)?;
        let len = i32::from_be_bytes(b.get(at + 1..at + 5)?.try_into().ok()?);
        if len < 4 {
            return None;
        }
        let end = at + 1 + len as usize;
        let m = b.get(at..end)?;
        at = end;
        Some((t, m))
    })
}

/// An ErrorResponse's SQLSTATE.
pub fn error_sqlstate(msg: &[u8]) -> Option<&str> {
    let mut b = body(msg);
    while let Some(&f) = b.first() {
        if f == 0 {
            break;
        }
        let (v, rest) = cstr(&b[1..])?;
        if f == b'C' {
            return Some(v);
        }
        b = rest;
    }
    None
}

/// An ErrorResponse's message text.
pub fn error_message(msg: &[u8]) -> Option<String> {
    let mut b = body(msg);
    while let Some(&f) = b.first() {
        if f == 0 {
            break;
        }
        let (v, rest) = cstr(&b[1..])?;
        if f == b'M' {
            return Some(v.to_string());
        }
        b = rest;
    }
    None
}

/// A DataRow's single column value, for COUNT sums: `(binary?, bytes)` is
/// decided by the caller from the RowDescription.
pub fn data_row_first(msg: &[u8]) -> Option<Option<&[u8]>> {
    let b = body(msg);
    let n = i16::from_be_bytes(b.get(0..2)?.try_into().ok()?);
    if n < 1 {
        return None;
    }
    let len = i32::from_be_bytes(b.get(2..6)?.try_into().ok()?);
    if len < 0 {
        return Some(None);
    }
    Some(Some(b.get(6..6 + len as usize)?))
}

/// The format code of a RowDescription's first column.
pub fn row_description_first_format(msg: &[u8]) -> Option<i16> {
    let b = body(msg);
    let (_, rest) = cstr(b.get(2..)?)?;
    // table oid 4, attnum 2, type 4, size 2, modifier 4, format 2
    Some(i16::from_be_bytes(rest.get(16..18)?.try_into().ok()?))
}

/// The row count in a CommandComplete tag (`SELECT 5`, `UPDATE 3`,
/// `INSERT 0 2`), and the tag with it replaced.
pub fn tag_count(msg: &[u8]) -> Option<(String, u64)> {
    let (tag, _) = cstr(body(msg))?;
    let (head, n) = tag.rsplit_once(' ')?;
    Some((head.to_string(), n.parse().ok()?))
}

pub async fn write_all<S: AsyncWrite + Unpin>(s: &mut S, b: &[u8]) -> io::Result<()> {
    s.write_all(b).await?;
    s.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn msg(t: u8, len: usize) -> Vec<u8> {
        let mut m = vec![t];
        m.extend_from_slice(&((len + 4) as i32).to_be_bytes());
        m.resize(5 + len, t);
        m
    }

    #[test]
    fn the_time_zone_a_client_asks_for() {
        let zone = |params: &[(&str, &str)]| {
            let params: Vec<(String, String)> = params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            startup_time_zone(&params).map(str::to_string)
        };
        let athens = Some("Europe/Athens".to_string());
        assert_eq!(zone(&[("user", "a"), ("TimeZone", "Europe/Athens")]), athens);
        assert_eq!(zone(&[("timezone", "Europe/Athens")]), athens);
        assert_eq!(zone(&[("options", "-c timezone=Europe/Athens")]), athens);
        assert_eq!(zone(&[("options", "-c geqo=off -cTimeZone=Europe/Athens")]), athens);
        assert_eq!(zone(&[("options", "--timezone=Europe/Athens --timezone=UTC")]), athens);
        assert_eq!(zone(&[("options", "-c statement_timeout=5"), ("user", "timezone=x")]), None);
        assert_eq!(zone(&[]), None);
    }

    /// Every message of `sent`, as `(type, bytes kept)`, `None` for one read
    /// past, through a pipe far smaller than the messages.
    async fn read(sent: Vec<Vec<u8>>, max: usize, memory: &std::sync::Arc<LargeMemory>) -> Vec<(u8, Result<usize, Refused>)> {
        let (mut client, mut server) = tokio::io::duplex(4096);
        let n = sent.len();
        let writer = tokio::spawn(async move {
            for m in sent {
                client.write_all(&m).await.unwrap();
            }
            client
        });
        let mut r = MsgReader::new(512, MAX_LOGIN_MESSAGE);
        r.logged_in(max, memory);
        let mut out = Vec::new();
        for _ in 0..n {
            // Cancelled and resumed again and again: nothing is lost.
            let got = loop {
                tokio::select! {
                    biased;
                    _ = tokio::task::yield_now() => continue,
                    m = r.next_or_skip(&mut server) => break match m.unwrap() {
                        Next::Message(t, m) => {
                            assert!(m[5..].iter().all(|&b| b == t), "the bytes of a message are its own");
                            (t, Ok(m.len()))
                        }
                        Next::Large(t, m, held) => {
                            assert!(m[5..].iter().all(|&b| b == t), "the bytes of a message are its own");
                            assert!(held.bytes >= m.len(), "it is handed over with its memory");
                            (t, Ok(m.len()))
                        }
                        Next::Refused(t, why) => (t, Err(why)),
                    },
                }
            };
            out.push(got);
            r.trim();
        }
        writer.await.unwrap();
        out
    }

    #[tokio::test]
    async fn a_message_too_large_is_read_past_and_the_next_one_is_whole() {
        let memory = LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let sent = vec![msg(b'P', 20), msg(b'B', 3 << 20), msg(b'E', 5), msg(b'B', 2 << 20), msg(b'S', 0)];
        let got = read(sent, (2 << 20) + 4, &memory).await;
        assert_eq!(
            got,
            vec![
                (b'P', Ok(25)),
                (b'B', Err(Refused::TooLong((3 << 20) + 4))),
                (b'E', Ok(10)),
                (b'B', Ok((2 << 20) + 5)),
                (b'S', Ok(5)),
            ]
        );
        assert_eq!(memory.used(), 0, "what the reader held was given back");
    }

    #[tokio::test]
    async fn large_messages_share_the_gateways_memory() {
        let memory = LargeMemory::new(7 << 20, std::time::Duration::ZERO);
        let mut other = Held::new(&memory);
        assert!(other.hold(3 << 20));
        // 5 MiB more do not fit; 1.5 MiB do, and so does any small one.
        let sent = vec![msg(b'B', 5 << 20), msg(b'B', 3 << 19), msg(b'B', 1000)];
        let got = read(sent.clone(), 64 << 20, &memory).await;
        assert_eq!(got, vec![(b'B', Err(Refused::NoMemory((5 << 20) + 4))), (b'B', Ok((3 << 19) + 5)), (b'B', Ok(1005))]);
        drop(other);
        assert_eq!(memory.used(), 0);
        assert!(read(sent, 64 << 20, &memory).await.iter().all(|(_, r)| r.is_ok()));
    }

    #[tokio::test]
    async fn a_large_message_waits_for_memory_unless_it_can_never_fit() {
        let memory = LargeMemory::new(7 << 20, std::time::Duration::from_secs(30));
        let mut other = Held::new(&memory);
        assert!(other.hold(3 << 20));
        let giving = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            drop(other);
        });
        let began = std::time::Instant::now();
        let got = read(vec![msg(b'B', 5 << 20), msg(b'B', 8 << 20), msg(b'S', 0)], 64 << 20, &memory).await;
        assert_eq!(got, vec![(b'B', Ok((5 << 20) + 5)), (b'B', Err(Refused::NoMemory((8 << 20) + 4))), (b'S', Ok(5))]);
        let took = began.elapsed();
        assert!(took >= std::time::Duration::from_millis(150) && took < std::time::Duration::from_secs(10), "{took:?}");
        giving.await.unwrap();
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_bind_carries_as_many_parameters_as_the_protocol_counts() {
        for n in [1usize, 32_767, 32_768, 40_000, 65_535] {
            let bind = BindAll {
                portal: String::new(),
                statement: "s".into(),
                params: (0..n).map(|i| (1, Some((i as u32).to_be_bytes().to_vec()))).collect(),
                results: vec![0; n],
            };
            let mut m = Vec::new();
            encode_bind(&mut m, &bind);
            assert!(parse_bind_all(&m) == Some(bind), "{n}");
            let one = parse_bind(&m).expect("read");
            assert_eq!(one.param(n - 1), Some((true, Some(&(n as u32 - 1).to_be_bytes()[..]))), "{n}");
            assert!(one.param(n).is_none());
            let mut m = Vec::new();
            encode_parse(&mut m, "s", "SELECT 1", &vec![23; n]);
            assert_eq!(parse_types(&m).map(|t| t.len()), Some(n));
        }
    }

    #[test]
    fn a_holder_counts_only_large_sizes_and_keeps_its_own_when_refused() {
        let memory = LargeMemory::new(10 << 20, std::time::Duration::ZERO);
        let (mut a, mut b) = (Held::new(&memory), Held::new(&memory));
        assert!(a.hold(LARGE_MESSAGE) && memory.used() == 0);
        assert!(a.hold(6 << 20) && b.hold(4 << 20));
        assert!(!a.hold(7 << 20) && memory.used() == 10 << 20);
        assert!(b.hold(2 << 20) && a.hold(7 << 20) && memory.used() == 9 << 20);
        drop((a, b));
        assert_eq!(memory.used(), 0);
    }

    #[tokio::test]
    async fn a_length_alone_takes_no_memory() {
        let memory = LargeMemory::new(1 << 30, std::time::Duration::ZERO);
        let share = std::sync::Arc::new(Share::new(1 << 30));
        let (mut client, mut server) = tokio::io::duplex(4 << 20);
        let mut r = MsgReader::new(512, MAX_LOGIN_MESSAGE);
        r.logged_in(256 << 20, &memory);
        r.bounded_by(&share, std::time::Duration::from_secs(60));
        // The header of a 200 MiB message, and nothing after it.
        client.write_all(&msg(b'Q', 0)[..1]).await.unwrap();
        client.write_all(&(200i32 << 20).to_be_bytes()).await.unwrap();
        let short = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(short, r.next_or_skip(&mut server)).await.is_err());
        assert!(r.buf.len() <= COUNTED && memory.used() == 0 && share.used() == 0, "{} bytes", r.buf.len());
        // 1 MiB of it: about that much, and it is counted.
        client.write_all(&vec![b'Q'; 1 << 20]).await.unwrap();
        assert!(tokio::time::timeout(short, r.next_or_skip(&mut server)).await.is_err());
        assert!(r.buf.len() <= 4 << 20, "{} bytes for 1 MiB", r.buf.len());
        assert!(share.used() >= 1 << 20 && share.used() < 32 << 20, "{}", share.used());
        drop(r);
        assert_eq!((memory.used(), share.used()), (0, 0));
    }

    /// Two databases whose clients sent the start of their largest messages
    /// hold what they sent, and a third one's message is read.
    #[tokio::test]
    async fn the_start_of_a_message_does_not_hold_all_of_it() {
        let memory = LargeMemory::new(1 << 30, std::time::Duration::ZERO);
        let mut open = Vec::new();
        for _ in 0..2 {
            let share = std::sync::Arc::new(Share::new(512 << 20));
            let (mut client, mut server) = tokio::io::duplex(1 << 20);
            let mut r = MsgReader::new(512, MAX_LOGIN_MESSAGE);
            r.logged_in(256 << 20, &memory);
            r.bounded_by(&share, std::time::Duration::from_secs(60));
            let sending = tokio::spawn(async move {
                let mut start = vec![b'Q'; 20 << 20];
                start[1..5].copy_from_slice(&(200i32 << 20).to_be_bytes());
                client.write_all(&start).await.unwrap();
                client
            });
            let mut client = None;
            tokio::select! {
                biased;
                _ = async { client = Some(sending.await.unwrap()); tokio::time::sleep(std::time::Duration::from_millis(100)).await } => {}
                _ = r.next_or_skip(&mut server) => panic!("a part is no message"),
            }
            assert!(share.used() > 200 << 20, "its own database's messages take turns");
            open.push((r, client, server, share));
        }
        assert!(memory.used() >= 40 << 20 && memory.used() <= 80 << 20, "{}", memory.used());
        let got = read(vec![msg(b'B', 100 << 20)], 256 << 20, &memory).await;
        assert_eq!(got, vec![(b'B', Ok((100 << 20) + 5))]);
        drop(open);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_database_that_holds_nothing_always_finds_some() {
        let memory = LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let shares: Vec<_> = (0..4).map(|_| std::sync::Arc::new(Share::new(32 << 20))).collect();
        let mut held = Vec::new();
        // Each takes all it is given, 1 MiB at a time.
        for s in &shares[..3] {
            loop {
                let mut h = Held::new(&memory).sharing(s).lasting();
                if !h.hold(1 << 20) {
                    break;
                }
                held.push(h);
            }
        }
        assert_eq!(shares[0].used(), 32 << 20, "alone, its share is its limit");
        assert!(memory.used() < 60 << 20, "{}", memory.used());
        assert!(Held::new(&memory).sharing(&shares[3]).hold(2 << 20));
        drop(held);
        assert_eq!((memory.used(), shares[0].used(), shares[0].whole.load(std::sync::atomic::Ordering::Relaxed)), (0, 0, 0));
    }

    /// A message that comes a byte now and then does not keep its memory.
    #[tokio::test]
    async fn a_large_message_that_trickles_is_ended() {
        let memory = LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let share = std::sync::Arc::new(Share::new(64 << 20));
        let (mut client, mut server) = tokio::io::duplex(4 << 20);
        let mut r = MsgReader::new(512, MAX_LOGIN_MESSAGE);
        r.logged_in(64 << 20, &memory);
        let stall = std::time::Duration::from_secs(60);
        r.bounded_by(&share, stall);
        client.write_all(&msg(b'Q', 32 << 20)[..2 << 20]).await.unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(100), r.next_or_skip(&mut server)).await.is_err());
        let (came, due) = r.step.expect("it has a pace to keep");
        let most = stall + 2 * STEP_TIME;
        assert!(came < LARGE_MESSAGE && due.saturating_duration_since(std::time::Instant::now()) <= most);
        // That time has come: a byte does not put it off.
        r.step = Some((came, std::time::Instant::now()));
        client.write_all(b"Q").await.unwrap();
        let e = loop {
            match tokio::time::timeout(std::time::Duration::from_secs(5), r.next_or_skip(&mut server)).await.expect("ended") {
                Err(e) => break e,
                Ok(_) => panic!("a part is no message"),
            }
        };
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        drop(r);
        assert_eq!((memory.used(), share.used()), (0, 0));
    }

    #[test]
    fn a_databases_share_bounds_it_and_nobody_else() {
        let memory = LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let (a, b) = (std::sync::Arc::new(Share::new(8 << 20)), std::sync::Arc::new(Share::new(8 << 20)));
        let mut one = Held::new(&memory).sharing(&a);
        let mut two = Held::new(&memory).sharing(&a);
        assert!(one.hold(6 << 20) && !two.hold(3 << 20), "its own share is taken");
        assert_eq!((a.used(), memory.used()), (6 << 20, 6 << 20), "a refused hold leaves nothing counted");
        assert!(Held::new(&memory).sharing(&b).hold(8 << 20), "another database's is not");
        // Under 1 MiB it counts in the share alone.
        assert!(two.hold(1 << 20) && a.used() == 7 << 20 && memory.used() == 6 << 20);
        drop((one, two));
        assert_eq!((a.used(), b.used(), memory.used()), (0, 0, 0));
    }

    #[tokio::test]
    async fn a_message_that_stops_arriving_ends_and_a_quiet_client_does_not() {
        let memory = LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let share = std::sync::Arc::new(Share::new(64 << 20));
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        let mut r = MsgReader::new(512, MAX_LOGIN_MESSAGE);
        r.logged_in(64 << 20, &memory);
        let stall = std::time::Duration::from_millis(100);
        r.bounded_by(&share, stall);
        assert!(tokio::time::timeout(stall * 5, r.next_or_skip(&mut server)).await.is_err(), "quiet between messages: still waited for");
        client.write_all(&msg(b'Q', 20)).await.unwrap();
        assert!(matches!(r.next_or_skip(&mut server).await.unwrap(), Next::Message(b'Q', _)));
        // Half a message; the read is cancelled now and then, as the
        // session's select does.
        client.write_all(&msg(b'Q', 20)[..10]).await.unwrap();
        let began = std::time::Instant::now();
        let e = loop {
            match tokio::time::timeout(stall / 4, r.next_or_skip(&mut server)).await {
                Ok(Err(e)) => break e,
                Ok(Ok(_)) => panic!("half a message is none"),
                Err(_) => assert!(began.elapsed() < stall * 50, "never given up"),
            }
        };
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn before_the_login_a_large_message_ends_the_connection() {
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        client.write_all(&msg(b'p', MAX_LOGIN_MESSAGE)).await.unwrap();
        assert!(MsgReader::new(512, MAX_LOGIN_MESSAGE).next_or_skip(&mut server).await.is_err());
    }
}

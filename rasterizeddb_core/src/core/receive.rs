//! What clients have sent and the server has not read as commands yet.
//!
//! A command arrives in a buffer that grows with it: 512 MB for a Redis
//! value, 100 MB for a Kafka request, 64 MB for a MySQL packet. Any number
//! of connections could each hold one that never becomes a command, and
//! nothing counted them, so one customer's half-sent values were everybody's
//! memory. From [`LARGE`] on a buffer is counted, and the memory guard can
//! close the connections that hold them. Where a tenancy policy is installed
//! one database's buffers have a total, and each takes its room from the
//! ledger large statements take theirs from (`core::large_memory`); without
//! one only a buffer past [`UNASKED`] does.
//!
//! Under a policy the total has every buffer past [`COUNTED`] in it: many
//! connections with just under a megabyte each are as much as one with all
//! of it. A smaller buffer costs a comparison when it grows and nothing when
//! it does not.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::core::large_memory::{self, LARGE, Room};

/// The most one Redis argument, and one command, may be where a tenancy
/// policy is installed: what a single connection can make the server keep.
pub const SHARED_BULK: usize = 64 << 20;
pub const SHARED_QUERY: usize = 128 << 20;

/// Under a tenancy policy a buffer past this size counts in its database's
/// total, this much at a time. Ports start with buffers no larger.
pub const COUNTED: usize = 64 << 10;

/// What a buffer may take without a policy before it asks for room: the
/// largest Redis value (512 MB) with what its buffer grows by. A server of
/// one owner takes what it always took, however full its cache is.
const UNASKED: usize = 640 << 20;

/// What a connection is told when its buffer finds no room.
pub const NO_ROOM: &str = "out of memory: the server has no room for a command of this size now; nothing of it was \
                           done, send it again later, or in smaller parts";
/// And when the memory guard closes it.
const CLOSED: &str = "out of memory: the server passed its memory limit and closed this connection, which was still \
                      sending a large command";

/// One connection's large buffer, as the guard and the totals see it.
struct Held {
    database: String,
    bytes: AtomicU64,
    closed: AtomicBool,
    told: tokio::sync::Notify,
}

static HELD: Mutex<Vec<Arc<Held>>> = Mutex::new(Vec::new());

fn held() -> std::sync::MutexGuard<'static, Vec<Arc<Held>>> {
    HELD.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What each database's buffers past [`COUNTED`] hold together. One nobody
/// counts in is forgotten when the next is made.
static TOTALS: Mutex<BTreeMap<String, Arc<AtomicU64>>> = Mutex::new(BTreeMap::new());

fn total_of(database: &str) -> Arc<AtomicU64> {
    let mut all = TOTALS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(total) = all.get(database) {
        return total.clone();
    }
    all.retain(|_, total| Arc::strong_count(total) > 1);
    let new = Arc::new(AtomicU64::new(0));
    all.insert(database.to_string(), new.clone());
    new
}

/// One buffer's part of its database's total.
struct Counted {
    of: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.of.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// The most one database's buffers may hold together under a tenancy
/// policy: an eighth of what the server may use.
pub(crate) fn database_total() -> u64 {
    large_memory::limit().map_or(256 << 20, |l| (l / 8).max(2 * SHARED_QUERY as u64))
}

/// A connection's receive buffer. Dropped with the connection, which gives
/// its room back.
#[derive(Default)]
pub struct Receiving {
    database: String,
    large: Option<Large>,
    /// Its part of the database's total, under a policy.
    counted: Option<Counted>,
    /// A test's: there is no room for a large buffer.
    #[cfg(test)]
    pub(crate) refuse: bool,
    /// A test's: a policy is installed, and this is a database's total.
    #[cfg(test)]
    total: Option<u64>,
}

struct Large {
    held: Arc<Held>,
    /// Taken a step at a time as the buffer grew.
    rooms: Vec<Room>,
}

impl Drop for Large {
    fn drop(&mut self) {
        held().retain(|h| !Arc::ptr_eq(h, &self.held));
    }
}

impl Receiving {
    /// The database the connection logged in to, whose total it counts in.
    pub fn of(&mut self, database: &str) {
        if self.database != database {
            self.large = None;
            self.counted = None;
            self.database = database.to_string();
        }
    }

    /// Makes place for `more` bytes in `buf`, asking for room when that
    /// makes it large. An error leaves the buffer as it was.
    #[inline]
    pub fn reserve(&mut self, buf: &mut Vec<u8>, more: usize) -> Result<(), &'static str> {
        if buf.capacity() - buf.len() >= more && self.large.is_none() && self.counted.is_none() {
            return Ok(());
        }
        self.reserve_large(buf, more, false)
    }

    /// [`Self::reserve`], waiting for the room as a large statement does.
    pub async fn reserve_soon(&mut self, buf: &mut Vec<u8>, more: usize) -> Result<(), &'static str> {
        if self.reserve(buf, more).is_ok() {
            return Ok(());
        }
        self.soon(buf.len().saturating_add(more), |r| r.reserve(buf, more)).await
    }

    /// [`Self::reserve`] for a copy of one value that is stored already, on
    /// its way to its reader. Refused only for what else its database has in
    /// buffers: neither other statements nor its own size keep a customer
    /// from reading it. (Counted, so the memory guard can close the reader.)
    pub fn reserve_stored(&mut self, buf: &mut Vec<u8>, more: usize) -> Result<(), &'static str> {
        self.reserve_large(buf, more, true)
    }

    /// [`Self::reserve`], in the total of `database`: for a connection that
    /// may move to another between two commands.
    #[inline]
    pub fn reserve_in(&mut self, database: &str, buf: &mut Vec<u8>, more: usize) -> Result<(), &'static str> {
        if buf.capacity() - buf.len() >= more && self.large.is_none() && self.counted.is_none() {
            return Ok(());
        }
        self.of(database);
        self.reserve_large(buf, more, false)
    }

    /// An empty buffer that one large command grew does not stay that size:
    /// past 16 MB, or past twice [`COUNTED`] where customers share the server
    /// and what one keeps counts against its total.
    pub fn shrink(&mut self, buf: &mut Vec<u8>, to: usize) {
        if buf.is_empty()
            && buf.capacity() > 2 * COUNTED.max(to)
            && (buf.capacity() > 16 << 20 || self.database_limit().is_some())
        {
            *buf = Vec::with_capacity(to);
            self.let_go();
        }
    }

    /// The most the database's buffers may hold, under a policy.
    fn database_limit(&self) -> Option<u64> {
        #[cfg(test)]
        if self.total.is_some() {
            return self.total;
        }
        crate::core::policy_hooks::installed().then(database_total)
    }

    /// Makes this buffer's part of its database's total what `bytes` bytes
    /// take. An error leaves it as it was; `stored`: one goes past the total
    /// when the database has no other.
    fn count(&mut self, bytes: u64, total: u64, stored: bool) -> Result<(), &'static str> {
        if bytes <= COUNTED as u64 {
            self.counted = None;
            return Ok(());
        }
        let bytes = bytes.next_multiple_of(COUNTED as u64);
        let database = &self.database;
        let mine = self.counted.get_or_insert_with(|| Counted { of: total_of(database), bytes: 0 });
        if bytes < mine.bytes {
            mine.of.fetch_sub(mine.bytes - bytes, Ordering::Relaxed);
        } else if bytes > mine.bytes {
            // Counted before it is taken, so that two connections do not
            // both find the last of the total.
            let more = bytes - mine.bytes;
            let before = mine.of.fetch_add(more, Ordering::Relaxed);
            if before.saturating_add(more) > total && !(stored && before == mine.bytes) {
                mine.of.fetch_sub(more, Ordering::Relaxed);
                return Err(NO_ROOM);
            }
        }
        mine.bytes = bytes;
        Ok(())
    }

    fn reserve_large(&mut self, buf: &mut Vec<u8>, more: usize, stored: bool) -> Result<(), &'static str> {
        if buf.capacity() - buf.len() < more {
            let need = buf.len().saturating_add(more);
            if need < LARGE {
                if let Some(total) = self.database_limit() {
                    // Twice as large each time, as a `Vec` grows.
                    let to = need.max((buf.capacity() * 2).min(LARGE - 1));
                    if self.count(to as u64, total, stored).is_ok() {
                        buf.reserve_exact(to - buf.len());
                    } else {
                        self.count(need as u64, total, stored)?;
                        buf.reserve_exact(more);
                    }
                } else {
                    buf.reserve(more);
                }
            } else {
                // A quarter more at a time, so that growing to a large
                // command copies it a few times and not once per read.
                let mut to = need.max(buf.capacity().saturating_add(buf.capacity() / 4));
                if self.hold_as(to, stored).is_err() {
                    self.hold_as(need, stored)?;
                    to = need;
                }
                buf.reserve_exact(to - buf.len());
            }
        }
        if buf.capacity() < LARGE {
            self.large = None;
            // The buffer was replaced by a smaller one.
            if self.counted.as_ref().is_some_and(|c| c.bytes > (buf.capacity() as u64).next_multiple_of(COUNTED as u64)) {
                self.count(buf.capacity() as u64, u64::MAX, stored)?;
            }
        }
        Ok(())
    }

    /// Counts a buffer of `bytes` bytes, which a caller that keeps its own
    /// buffer is about to make; one under [`LARGE`] only where a policy is
    /// installed.
    pub fn hold(&mut self, bytes: usize) -> Result<(), &'static str> {
        self.hold_as(bytes, false)
    }

    /// [`Self::hold`], waiting for the room as a large statement does: the
    /// client's bytes stay in its socket meanwhile.
    pub async fn hold_soon(&mut self, bytes: usize) -> Result<(), &'static str> {
        if self.hold(bytes).is_ok() {
            return Ok(());
        }
        self.soon(bytes, |r| r.hold(bytes)).await
    }

    /// Asks again until there is room, for as long as a large statement
    /// waits (`large_memory::WAIT`): shorter with nobody to wait for, and
    /// not at all for `bytes` that never fit.
    async fn soon(
        &mut self,
        bytes: usize,
        mut ask: impl FnMut(&mut Self) -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        #[cfg(test)]
        if self.refuse {
            return Err(NO_ROOM);
        }
        if large_memory::limit().is_some_and(|limit| bytes as u64 > limit) {
            return Err(NO_ROOM);
        }
        let began = std::time::Instant::now();
        let mut looked = 0u32;
        loop {
            // Freed memory the allocator keeps is room too.
            if looked.is_multiple_of(5) {
                crate::release_freed_memory();
            }
            looked += 1;
            let Err(why) = ask(self) else { return Ok(()) };
            let mine: u64 = self.large.as_ref().map_or(0, |l| l.rooms.iter().map(Room::bytes).sum());
            let alone = large_memory::reserved() <= mine;
            if began.elapsed() >= if alone { large_memory::WAIT_ALONE } else { large_memory::WAIT } {
                return Err(why);
            }
            large_memory::next_look().await;
        }
    }

    fn hold_as(&mut self, bytes: usize, stored: bool) -> Result<(), &'static str> {
        let shared = self.database_limit();
        if bytes < LARGE {
            self.large = None;
            return match shared {
                Some(total) => self.count(bytes as u64, total, stored),
                None => Ok(()),
            };
        }
        #[cfg(test)]
        if self.refuse {
            return Err(NO_ROOM);
        }
        let unasked = stored || (bytes <= UNASKED && shared.is_none());
        let bytes = (bytes as u64).next_multiple_of(LARGE as u64);
        let has = self.large.as_ref().map_or(0, |l| l.held.bytes.load(Ordering::Relaxed));
        if bytes <= has {
            return Ok(());
        }
        let more = bytes - has;
        let counted = self.counted.as_ref().map_or(0, |c| c.bytes);
        if let Some(total) = shared {
            self.count(bytes, total, stored)?;
        }
        {
            let mut all = held();
            match &self.large {
                Some(large) => {
                    large.held.bytes.fetch_add(more, Ordering::Relaxed);
                }
                None => {
                    let new = Arc::new(Held {
                        database: self.database.clone(),
                        bytes: AtomicU64::new(more),
                        closed: AtomicBool::new(false),
                        told: tokio::sync::Notify::new(),
                    });
                    all.push(new.clone());
                    self.large = Some(Large { held: new, rooms: Vec::new() });
                }
            }
        }
        if unasked {
            return Ok(());
        }
        let Some(large) = self.large.as_mut() else { return Ok(()) };
        match large_memory::take_now(more) {
            Some(room) => {
                large.rooms.push(room);
                Ok(())
            }
            None => {
                large.held.bytes.fetch_sub(more, Ordering::Relaxed);
                if let Some(total) = shared {
                    self.count(counted, total, stored)?;
                }
                Err(NO_ROOM)
            }
        }
    }

    /// Nothing is held any more.
    pub fn let_go(&mut self) {
        self.large = None;
        self.counted = None;
    }

    /// Waits for `read`, or fails when the memory guard closes the
    /// connection meanwhile. A small buffer is never closed.
    pub async fn wait<T>(&self, read: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        let Some(large) = &self.large else { return read.await };
        tokio::select! {
            biased;
            _ = large.held.told.notified() => Err(io::Error::new(io::ErrorKind::OutOfMemory, CLOSED)),
            r = read => r,
        }
    }
}

/// The databases with large buffers, and how much each holds in them.
pub fn by_database() -> HashMap<String, u64> {
    let mut out = HashMap::new();
    for h in held().iter().filter(|h| !h.closed.load(Ordering::Relaxed)) {
        *out.entry(h.database.clone()).or_insert(0) += h.bytes.load(Ordering::Relaxed);
    }
    out
}

/// The largest buffer of `database` (of any, for `None`) not closed yet.
pub fn largest(database: Option<&str>) -> u64 {
    held().iter().filter(|h| open_in(h, database)).map(|h| h.bytes.load(Ordering::Relaxed)).max().unwrap_or(0)
}

/// Closes the connection with the largest buffer of `database` (of any, for
/// `None`), or `all` of them; how many.
pub fn close(database: Option<&str>, all: bool) -> usize {
    let list = held();
    let mut open: Vec<&Arc<Held>> = list.iter().filter(|h| open_in(h, database)).collect();
    open.sort_by_key(|h| std::cmp::Reverse(h.bytes.load(Ordering::Relaxed)));
    if !all {
        open.truncate(1);
    }
    for h in &open {
        h.closed.store(true, Ordering::Relaxed);
        h.told.notify_one();
    }
    open.len()
}

fn open_in(h: &Held, database: Option<&str>) -> bool {
    !h.closed.load(Ordering::Relaxed) && database.is_none_or(|d| h.database == d)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: usize = 1 << 20;

    #[test]
    fn a_small_buffer_is_not_counted_and_a_large_one_is_until_it_shrinks() {
        let mut r = Receiving::default();
        r.of("receive_small");
        let mut buf = Vec::new();
        r.reserve(&mut buf, 16 * 1024).unwrap();
        assert!(buf.capacity() >= 16 * 1024);
        assert_eq!(largest(Some("receive_small")), 0);
        r.reserve(&mut buf, 3 * MB).unwrap();
        assert!(buf.capacity() >= 3 * MB);
        assert_eq!(largest(Some("receive_small")), 3 * MB as u64);
        // Grown a quarter at a time.
        buf.resize(buf.capacity(), 0);
        r.reserve(&mut buf, 1).unwrap();
        assert_eq!(largest(Some("receive_small")), 4 * MB as u64);
        // The command was read and the buffer replaced.
        buf = Vec::with_capacity(16 * 1024);
        r.reserve(&mut buf, 1024).unwrap();
        assert_eq!(largest(Some("receive_small")), 0);
        r.reserve(&mut buf, 2 * MB).unwrap();
        drop(r);
        assert_eq!(largest(Some("receive_small")), 0, "gone with its connection");
    }

    /// Where customers share the server, many buffers under a megabyte are
    /// as much as a few large ones.
    #[test]
    fn small_buffers_have_a_total_together_under_a_policy() {
        let shared = || {
            let mut r = Receiving { total: Some(4 * MB as u64), ..Default::default() };
            r.of("receive_many");
            r
        };
        let mut all = Vec::new();
        let refused = loop {
            let (mut r, mut buf) = (shared(), Vec::new());
            let made = r.reserve(&mut buf, 900 << 10);
            if made.is_err() {
                break buf;
            }
            all.push((r, buf));
            assert!(all.len() < 10, "never refused");
        };
        assert_eq!((all.len(), refused.capacity()), (4, 0));
        // Another database has its own, and a small buffer asks nothing.
        let mut other = Receiving { total: Some(4 * MB as u64), ..Default::default() };
        other.of("receive_many_other");
        assert_eq!(other.hold(900 << 10), Ok(()));
        let (mut r, mut buf) = (shared(), Vec::new());
        r.reserve(&mut buf, COUNTED).unwrap();
        assert!(r.counted.is_none());
        // A command that was read gives its part back.
        let (first, buf) = &mut all[0];
        first.shrink(buf, 16 * 1024);
        assert!(first.counted.is_none() && buf.capacity() < 900 << 10);
        assert_eq!(r.hold(900 << 10), Ok(()));
        // One that becomes large counts once, in the same total.
        assert_eq!(r.hold(2 * MB), Err(NO_ROOM));
        all.clear();
        assert_eq!(r.hold(2 * MB), Ok(()));
        assert_eq!(total_of("receive_many").load(Ordering::Relaxed), 2 * MB as u64);
        assert_eq!(r.hold(100 << 10), Ok(()));
        assert_eq!(total_of("receive_many").load(Ordering::Relaxed), 128 << 10);
        r.let_go();
        assert_eq!(total_of("receive_many").load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_buffer_there_is_no_room_for_is_refused_and_leaves_nothing_counted() {
        let mut r = Receiving::default();
        r.of("receive_refused");
        if large_memory::limit().is_some() {
            assert_eq!(r.hold(usize::MAX / 4), Err(NO_ROOM));
            assert_eq!(by_database().get("receive_refused").copied().unwrap_or(0), 0);
        }
    }

    /// Without a policy a buffer up to the largest value asks nobody; a
    /// stored value never asks.
    #[test]
    fn a_buffer_asks_for_room_only_past_the_largest_value() {
        let rooms = |r: &Receiving| r.large.as_ref().map_or(0, |l| l.rooms.len());
        let mut r = Receiving::default();
        r.of("receive_unasked");
        if !crate::core::policy_hooks::installed() {
            r.hold(UNASKED).unwrap();
            assert_eq!(rooms(&r), 0);
        }
        assert_eq!(r.hold_as(UNASKED + 3 * MB, true), Ok(()));
        assert_eq!(rooms(&r), 0);
        assert_eq!(largest(Some("receive_unasked")), (UNASKED + 3 * MB) as u64, "counted all the same");
    }

    #[tokio::test]
    async fn one_that_never_fits_is_not_waited_for() {
        let mut r = Receiving::default();
        r.of("receive_never");
        if large_memory::limit().is_some() {
            let began = std::time::Instant::now();
            assert_eq!(r.hold_soon(usize::MAX / 4).await, Err(NO_ROOM));
            assert!(began.elapsed() < std::time::Duration::from_secs(2));
        }
        assert_eq!(r.hold_soon(2 * MB).await, Ok(()));
        let mut buf = Vec::new();
        assert_eq!(r.reserve_soon(&mut buf, 3 * MB).await, Ok(()));
        assert!(buf.capacity() >= 3 * MB);
    }

    #[tokio::test]
    async fn the_guard_closes_the_largest_first_and_only_in_its_database() {
        let (mut a, mut b, mut other) = (Receiving::default(), Receiving::default(), Receiving::default());
        a.of("receive_guard");
        b.of("receive_guard");
        other.of("receive_other");
        a.hold(2 * MB).unwrap();
        b.hold(5 * MB).unwrap();
        other.hold(9 * MB).unwrap();
        assert_eq!(by_database()["receive_guard"], 7 * MB as u64);
        assert_eq!(close(Some("receive_guard"), false), 1);
        let gone = b.wait(std::future::pending::<io::Result<()>>()).await.unwrap_err();
        assert!(gone.to_string().starts_with("out of memory"), "{gone}");
        assert_eq!(largest(Some("receive_guard")), 2 * MB as u64, "the next one");
        assert_eq!(a.wait(async { io::Result::Ok(7) }).await.unwrap(), 7);
        assert_eq!(close(Some("receive_guard"), true), 1);
        assert!(a.wait(std::future::pending::<io::Result<()>>()).await.is_err());
        assert_eq!(other.wait(async { io::Result::Ok(1) }).await.unwrap(), 1);
    }
}

//! Room for large statements.
//!
//! A statement that carries a value of 50 MB holds it several times over
//! while it runs, and a server of 2 GB takes only so many of those at once:
//! past that the kernel ends the process, and every session with it. The
//! memory guard (`memory_guard`) looks ten times a second, which is too late
//! for a message that arrives in less. So a large message first asks here for
//! the memory it will need ([`room`]): it waits, in order of arrival, while
//! others hold it, and fails with `53200 out_of_memory`, having done nothing,
//! when there is none in [`WAIT`].
//!
//! What is there to give is the server's memory limit (`--memory-limit`, else
//! 80% of the memory this process may use) less what the server holds for
//! itself, read from the system when a message asks. Small messages never
//! come here.
//!
//! Off with `RDB_LARGE_MESSAGE_ROOM=0`.

use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use crate::core::cancel::{CancelReason, StatementCancel};

/// A message from this size on asks for room.
pub const LARGE: usize = 1 << 20;
/// How long a message waits for others to finish.
const WAIT: Duration = Duration::from_secs(30);
/// And with no other large message to wait for.
const WAIT_ALONE: Duration = Duration::from_secs(3);
/// How often a waiting message looks again, besides each time one finishes.
const LOOK: Duration = Duration::from_millis(100);

/// What a message's bytes cost while it is read and its values are stored as
/// they are: the message as it arrived, the session's copy, and the row on
/// its way to the log and the table. Measured: 4 for a new row, 6 for an
/// upsert of a large value over another.
pub const PER_BYTE: u64 = 6;
/// What a byte of a stored large value costs while its row is read for a
/// client, or written again with another column changed. Measured: 3.
pub const PER_STORED_BYTE: u64 = 3;
/// What a byte of statement text costs more when the statement is read as
/// text: parsed, rewritten and copied on its way to the executor. Measured,
/// with [`PER_BYTE`]: 8 to 17 for a value stored as written or decoded, 16 to
/// 21 for one other functions read (`upper(replace($1, …))`) or a column is
/// compared with.
pub const PER_TEXT_BYTE: u64 = 16;

#[derive(Default)]
struct Ledger {
    reserved: u64,
    /// What the server held for itself when nothing was reserved last.
    at_rest: u64,
}

impl Ledger {
    /// Whether `need` more fits under `limit` while the process holds `held`
    /// bytes; counted when it does.
    ///
    /// Reserved memory is counted whether it is taken yet or not, and `held`
    /// includes what of it is. The server's own part is therefore what it was
    /// at rest, or `held` less everything reserved when that is more; and
    /// never more than `held`, when what was held at rest was let go of since.
    fn take(&mut self, need: u64, held: u64, limit: u64) -> bool {
        if self.reserved == 0 {
            self.at_rest = held;
        }
        self.at_rest = self.at_rest.min(held);
        let own = self.at_rest.max(held.saturating_sub(self.reserved));
        let fits = own.saturating_add(self.reserved).saturating_add(need) <= limit;
        if fits {
            self.reserved += need;
        }
        fits
    }
}

static LEDGER: Mutex<Ledger> = Mutex::new(Ledger { reserved: 0, at_rest: 0 });

fn ledger() -> std::sync::MutexGuard<'static, Ledger> {
    LEDGER.lock().unwrap_or_else(PoisonError::into_inner)
}

fn freed() -> &'static tokio::sync::Notify {
    static FREED: OnceLock<tokio::sync::Notify> = OnceLock::new();
    FREED.get_or_init(tokio::sync::Notify::new)
}

/// Memory set apart for one statement, given back when dropped.
#[derive(Debug)]
pub struct Room {
    bytes: u64,
}

impl Room {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        if self.bytes > 0 {
            ledger().reserved -= self.bytes;
            freed().notify_waiters();
        }
    }
}

/// The message a statement that found no room fails with (`53200`).
pub const NO_ROOM: &str = "out of memory: the server has no room for a statement of this size now; nothing of it was \
                           done, send it again later, or in smaller parts";

/// The most that may be given out, or `None` when nothing is counted: off, or
/// this system does not say what the process holds.
fn limit() -> Option<u64> {
    static OFF: OnceLock<bool> = OnceLock::new();
    static DEFAULT: OnceLock<Option<u64>> = OnceLock::new();
    if *OFF.get_or_init(|| std::env::var("RDB_LARGE_MESSAGE_ROOM").is_ok_and(|v| v == "0")) {
        return None;
    }
    use crate::core::memory_guard;
    match memory_guard::limit() {
        0 => *DEFAULT.get_or_init(|| memory_guard::available_memory().map(|m| m / 5 * 4)),
        set => Some(set),
    }
}

/// Memory for a message of `bytes` bytes, waiting for it when there is none.
pub async fn room(bytes: u64) -> Result<Room, &'static str> {
    // One at a time, in order of arrival (the mutex is fair).
    static QUEUE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    wait(bytes.saturating_mul(PER_BYTE), 0, Some(&QUEUE), None).await
}

/// More memory, for a statement that has `text` bytes of text to be read as
/// text. In a queue of its own: it may be long to come, and a message that
/// needs little passes it. The text has its [`room`] already.
pub async fn room_for_text(text: u64) -> Result<Room, &'static str> {
    static QUEUE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    wait(text.saturating_mul(PER_TEXT_BYTE), text.saturating_mul(PER_BYTE), Some(&QUEUE), None).await
}

/// Room for `statement` to read a row of `bytes` bytes, held until
/// the statement ends: the row itself, and its way through the result to the
/// client. A statement that keeps the large rows it read asks for them as
/// well. One that finds none ends with `53200`.
///
/// In no queue: the statement may hold room already, which one ahead of it
/// could be waiting for.
pub async fn room_to_read(statement: &std::sync::Arc<StatementCancel>, bytes: u64) -> std::io::Result<()> {
    room_for(statement, bytes.saturating_mul(PER_STORED_BYTE)).await
}

/// Room for `statement` to write a row again that keeps `bytes` bytes of
/// large values: an `UPDATE` of another column reads them, merges them into
/// the new version and encodes it.
pub async fn room_to_rewrite(statement: &std::sync::Arc<StatementCancel>, bytes: u64) -> std::io::Result<()> {
    room_for(statement, bytes.saturating_mul(PER_STORED_BYTE)).await
}

async fn room_for(statement: &std::sync::Arc<StatementCancel>, need: u64) -> std::io::Result<()> {
    let more = statement.more_room_for(need);
    if more == 0 {
        return Ok(());
    }
    match wait(more, 0, None, Some(statement)).await {
        Ok(room) => {
            statement.hold(std::sync::Arc::new(room));
            Ok(())
        }
        Err(e) => {
            statement.flag(CancelReason::OutOfMemory);
            Err(std::io::Error::other(e))
        }
    }
}

/// `mine`: what the statement holds already, which no wait gives back.
async fn wait(
    need: u64,
    mine: u64,
    queue: Option<&tokio::sync::Mutex<()>>,
    statement: Option<&std::sync::Arc<StatementCancel>>,
) -> Result<Room, &'static str> {
    let Some(limit) = limit() else { return Ok(Room { bytes: 0 }) };
    if need.saturating_add(mine) > limit {
        return Err(NO_ROOM);
    }
    let began = Instant::now();
    let _first = match queue {
        None => None,
        Some(queue) => match tokio::time::timeout(WAIT, queue.lock()).await {
            Ok(first) => Some(first),
            Err(_) => return Err(NO_ROOM),
        },
    };
    let mut looked = 0u32;
    loop {
        // Its client left, or cancelled it.
        if statement.is_some_and(|s| s.tripped().is_some()) {
            return Err(NO_ROOM);
        }
        // Made before the look, so one that finishes in between is not missed.
        let next = freed().notified();
        let Some(held) = crate::core::memory_guard::held_bytes() else { return Ok(Room { bytes: 0 }) };
        let alone = {
            let mut l = ledger();
            if l.take(need, held, limit) {
                return Ok(Room { bytes: need });
            }
            l.reserved <= mine
        };
        // Freed memory the allocator keeps, and the cache, are room too.
        if looked.is_multiple_of(5) {
            let cached = crate::cache::query_cache::cached_bytes() > 0;
            if alone && cached && looked > 0 {
                crate::cache::query_cache::clear();
            }
            crate::release_freed_memory();
        }
        looked += 1;
        let waited = began.elapsed();
        if looked > 1 && waited >= if alone { WAIT_ALONE } else { WAIT } {
            log::warn!(
                "a statement that needs {} MB found no room in {} s: the server holds {} MB of its {} MB",
                need >> 20,
                waited.as_secs(),
                held >> 20,
                limit >> 20
            );
            return Err(NO_ROOM);
        }
        if looked > 1 {
            let _ = tokio::time::timeout(LOOK, next).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: u64 = 1 << 20;

    #[test]
    fn what_is_reserved_is_counted_before_and_after_it_is_taken() {
        let mut l = Ledger::default();
        // 600 at rest, 1500 in all: three of 300 fit, not four.
        assert!(l.take(300 * MB, 600 * MB, 1500 * MB));
        // The first has taken none of its part yet, or all of it.
        assert!(l.take(300 * MB, 600 * MB, 1500 * MB));
        assert!(l.take(300 * MB, 1200 * MB, 1500 * MB));
        assert!(!l.take(300 * MB, 600 * MB, 1500 * MB));
        assert_eq!(l.reserved, 900 * MB);
        // One ends.
        l.reserved -= 300 * MB;
        assert!(l.take(300 * MB, 1200 * MB, 1500 * MB));
        // What the server holds besides grew meanwhile.
        l.reserved -= 300 * MB;
        assert!(!l.take(300 * MB, 1400 * MB, 1500 * MB));
        // What it held at rest was a cache, dropped since.
        l.reserved = 0;
        assert!(l.take(300 * MB, 900 * MB, 1500 * MB));
        assert!(!l.take(600 * MB, 900 * MB, 1500 * MB));
        assert!(l.take(600 * MB, 400 * MB, 1500 * MB));
        // Nothing reserved: what is held now is what it holds at rest.
        l.reserved = 0;
        assert!(l.take(300 * MB, 100 * MB, 500 * MB));
    }

    #[tokio::test]
    async fn one_that_can_never_fit_is_refused_at_once() {
        let began = Instant::now();
        assert!(room(u64::MAX / 2).await.is_err());
        assert!(began.elapsed() < Duration::from_secs(1));
        // Nor one whose own room leaves too little for the rest.
        assert!(wait(limit().unwrap_or(u64::MAX / 2), 1 << 20, None, None).await.is_err() || limit().is_none());
        let small = room(LARGE as u64).await.expect("room for a megabyte");
        drop(small);
    }
}

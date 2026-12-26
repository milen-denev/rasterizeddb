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
pub(crate) const WAIT: Duration = Duration::from_secs(30);
/// And with no other large message to wait for.
pub(crate) const WAIT_ALONE: Duration = Duration::from_secs(3);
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

/// What a byte of a statement outside its quotes costs on top of that: its
/// words are read into lists many times as large. Measured, with the others:
/// 42 for the rows of an `INSERT` and for plain words.
const PER_CODE_BYTE: u64 = 20;
/// And each item of a list the statement is to compute (a select list, `IN
/// (…)`): a tree and a column of its own. Measured: 500 to 1000.
const PER_ITEM: u64 = 1000;
/// A text from this size on is looked over for what reading it takes.
const LOOKED_OVER: usize = 64 << 10;

/// What reading `text` as a statement takes besides the message itself
/// ([`PER_BYTE`]), or 0 when that is too little to ask for. A value in quotes
/// costs its size a few times; a text of nothing but items hundreds of times.
pub fn text_need(text: &[u8]) -> u64 {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    text_need_by(text, |text, i| skip_comment(text, i).or_else(|| skip_quoted(text, i)))
}

/// [`text_need`] for a dialect with comments and quotes of its own: `skip`
/// is the end of the one that opens at a byte, if one does.
pub(crate) fn text_need_by(text: &[u8], skip: impl Fn(&[u8], usize) -> Option<usize>) -> u64 {
    if text.len() < LOOKED_OVER {
        return 0;
    }
    let need = reading_cost(text, skip);
    if need < LARGE as u64 * PER_TEXT_BYTE { 0 } else { need }
}

fn reading_cost(text: &[u8], skip: impl Fn(&[u8], usize) -> Option<usize>) -> u64 {
    use crate::core::sql_scan::is_identifier_byte;
    /// One of the text's statements, which run one after the other.
    #[derive(Default)]
    struct Statement {
        code: u64,
        items: u64,
        begun: bool,
        /// An `INSERT` of rows as written.
        rows: bool,
    }
    impl Statement {
        fn cost(&self) -> u64 {
            self.code * PER_CODE_BYTE + if self.rows { 0 } else { self.items * PER_ITEM }
        }
    }
    let mut now = Statement::default();
    let mut most = 0u64;
    let mut i = 0usize;
    while i < text.len() {
        let b = text[i];
        if matches!(b, b'-' | b'/' | b'#' | b'\'' | b'"' | b'$' | b'`' | b'[')
            && let Some(end) = skip(text, i)
        {
            let end = end.max(i + 1);
            // A comment is code: some readers go over it as such.
            if matches!(b, b'-' | b'/' | b'#') {
                now.code += (end - i) as u64;
            }
            i = end;
            continue;
        }
        let start = i;
        i += 1;
        if is_identifier_byte(b) {
            while i < text.len() && is_identifier_byte(text[i]) {
                i += 1;
            }
            let word = &text[start..i];
            if !now.begun {
                now.begun = true;
                now.rows = word.eq_ignore_ascii_case(b"INSERT");
            } else if now.rows && word.eq_ignore_ascii_case(b"SELECT") {
                now.rows = false;
            }
        } else if b == b',' {
            now.items += 1;
        } else if b == b';' {
            most = most.max(now.cost());
            now = Statement::default();
            continue;
        }
        now.code += (i - start) as u64;
    }
    text.len() as u64 * PER_TEXT_BYTE + most.max(now.cost())
}

#[derive(Default)]
struct Ledger {
    reserved: u64,
    /// Given to values and sets as statements make them ([`Growth`]).
    values: u64,
    /// What the server held for itself when nothing was given out last.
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
        let given = self.rest(held);
        let own = self.at_rest.max(held.saturating_sub(given));
        let fits = own.saturating_add(given).saturating_add(need) <= limit;
        if fits {
            self.reserved += need;
        }
        fits
    }

    /// The same for a value a statement makes as it runs, which cannot wait:
    /// judged by what is held, and not by what others reserved and may never
    /// take. (Nor by the statement's own reservation, which was measured
    /// with such values in it.) Values not made yet do count, so that many
    /// at once do not all find the same room.
    fn take_value(&mut self, need: u64, held: u64, limit: u64) -> bool {
        self.rest(held);
        let fits = held.max(self.at_rest.saturating_add(self.values)).saturating_add(need) <= limit;
        if fits {
            self.values += need;
        }
        fits
    }

    /// Notes what the server holds at rest; what is given out.
    fn rest(&mut self, held: u64) -> u64 {
        let given = self.reserved + self.values;
        if given == 0 {
            self.at_rest = held;
        }
        self.at_rest = self.at_rest.min(held);
        given
    }
}

static LEDGER: Mutex<Ledger> = Mutex::new(Ledger { reserved: 0, values: 0, at_rest: 0 });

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
    /// Counted in [`Ledger::values`].
    value: bool,
}

impl Room {
    fn uncounted() -> Self {
        Room { bytes: 0, value: false }
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let mut l = ledger();
            if self.value {
                l.values -= self.bytes;
            } else {
                l.reserved -= self.bytes;
            }
            drop(l);
            freed().notify_waiters();
        }
    }
}

/// The message a statement that found no room fails with (`53200`).
pub const NO_ROOM: &str = "out of memory: the server has no room for a statement of this size now; nothing of it was \
                           done, send it again later, or in smaller parts";

/// The most that may be given out, or `None` when nothing is counted: off, or
/// this system does not say what the process holds.
pub(crate) fn limit() -> Option<u64> {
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

/// More memory, `need` bytes ([`text_need`]), for a statement that has
/// `text` bytes of text to be read as text. In a queue of its own: it may be
/// long to come, and a message that needs little passes it. The text has its
/// [`room`] already when it is [`LARGE`].
pub async fn room_for_text(text: u64, need: u64) -> Result<Room, &'static str> {
    static QUEUE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let mine = if text < LARGE as u64 { 0 } else { text.saturating_mul(PER_BYTE) };
    wait(need, mine, Some(&QUEUE), None).await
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

/// Memory for `bytes` bytes as they are, if there is room now: for what a
/// client is still sending, which waits in its socket and not here. One look:
/// it is asked on the ports' I/O threads, which have others to serve.
pub(crate) fn take_now(bytes: u64) -> Option<Room> {
    let Some(limit) = limit() else { return Some(Room::uncounted()) };
    if bytes > limit {
        return None;
    }
    let Some(held) = crate::core::memory_guard::own_bytes() else { return Some(Room::uncounted()) };
    // Made only when it was taken: a dropped one gives its bytes back.
    let taken = ledger().take(bytes, held, limit);
    taken.then(|| Room { bytes, value: false })
}

/// Memory for `bytes` bytes a statement makes as it runs, if the server has
/// them ([`Ledger::take_value`]).
fn take_value_now(bytes: u64) -> Option<Room> {
    let Some(limit) = limit() else { return Some(Room::uncounted()) };
    if bytes > limit {
        return None;
    }
    let mut looked = 0;
    loop {
        let Some(held) = crate::core::memory_guard::own_bytes() else { return Some(Room::uncounted()) };
        if ledger().take_value(bytes, held, limit) {
            return Some(Room { bytes, value: true });
        }
        // Freed memory the allocator keeps is room too, and then the cache.
        match looked {
            0 => {}
            1 if crate::cache::query_cache::cached_bytes() > 0 => crate::cache::query_cache::clear(),
            _ => return None,
        }
        crate::release_freed_memory();
        looked += 1;
    }
}

/// What large messages have reserved now.
pub(crate) fn reserved() -> u64 {
    ledger().reserved
}

/// Until something is given back, or it is time to look again.
pub(crate) async fn next_look() {
    let _ = tokio::time::timeout(LOOK, freed().notified()).await;
}

/// The most one value a function makes may take: PostgreSQL's 1 GB, or an
/// eighth of the server's memory where customers share it.
pub(crate) fn most_per_value() -> u64 {
    const MOST: u64 = (1 << 30) - 1;
    match limit() {
        Some(limit) if crate::core::policy_hooks::installed() => (limit / 8).clamp(16 << 20, MOST),
        _ => MOST,
    }
}

/// The error for a value past [`most_per_value`] (`54000`).
pub(crate) const TOO_LONG: &str = "requested length too large";

/// Asked before a function makes a value of `value` bytes with `work` bytes
/// beside it (the pieces a text is split into): keeps the memory while the
/// value is made. Nothing is asked for a small one. There is no waiting
/// inside a function, so without room the statement fails with `53200`.
#[inline]
pub(crate) fn room_for_value(value: u64, work: u64) -> Result<Option<Room>, String> {
    if value.saturating_add(work) < LARGE as u64 { Ok(None) } else { room_for_large_value(value, work) }
}

#[cold]
#[inline(never)]
fn room_for_large_value(value: u64, work: u64) -> Result<Option<Room>, String> {
    if value > most_per_value() {
        return Err(TOO_LONG.to_string());
    }
    crate::core::cancel::go_on()?;
    // The value, and the copy its caller makes of it.
    take_value_now(value.saturating_mul(2).saturating_add(work)).map(Some).ok_or_else(|| NO_ROOM.to_string())
}

/// Memory that grows while something is collected (a DISTINCT set, a list of
/// rows), taken in steps ahead of it and given back when dropped.
#[derive(Default, Debug)]
pub(crate) struct Growth {
    rooms: Vec<Room>,
    have: u64,
}

impl Growth {
    /// Asked with what is held now, before it grows further.
    #[inline]
    pub(crate) fn reach(&mut self, bytes: u64) -> Result<(), String> {
        if bytes < self.have || bytes < LARGE as u64 { Ok(()) } else { self.more(bytes) }
    }

    /// [`Self::reach`] for one value being made, which may not pass
    /// [`most_per_value`].
    #[inline]
    pub(crate) fn reach_value(&mut self, bytes: u64) -> Result<(), String> {
        if bytes >= LARGE as u64 && bytes > most_per_value() {
            return Err(TOO_LONG.to_string());
        }
        self.reach(bytes)
    }

    #[cold]
    #[inline(never)]
    fn more(&mut self, bytes: u64) -> Result<(), String> {
        const STEP: u64 = 8 << 20;
        crate::core::cancel::go_on()?;
        let short = bytes - self.have;
        // Half as much again, so a large set asks seldom; near the limit
        // only the next step.
        let room = take_value_now(short + STEP.max(bytes / 2))
            .or_else(|| take_value_now(short + STEP))
            .ok_or_else(|| NO_ROOM.to_string())?;
        self.have += if room.bytes == 0 { short + STEP } else { room.bytes };
        self.rooms.push(room);
        Ok(())
    }
}

/// `mine`: what the statement holds already, which no wait gives back.
async fn wait(
    need: u64,
    mine: u64,
    queue: Option<&tokio::sync::Mutex<()>>,
    statement: Option<&std::sync::Arc<StatementCancel>>,
) -> Result<Room, &'static str> {
    let Some(limit) = limit() else { return Ok(Room::uncounted()) };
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
        let Some(held) = crate::core::memory_guard::own_bytes() else { return Ok(Room::uncounted()) };
        let alone = {
            let mut l = ledger();
            if l.take(need, held, limit) {
                return Ok(Room { bytes: need, value: false });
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

    /// A long value costs its size a few times, a text of items many times:
    /// what is asked for is what reading it takes.
    #[test]
    fn a_text_is_judged_by_what_is_in_it() {
        let per_byte = |text: &str| text_need(text.as_bytes()) / text.len() as u64;
        let value = format!("insert into t values (1, '{}')", "a, b ".repeat(400_000));
        assert_eq!(per_byte(&value), PER_TEXT_BYTE);
        let rows = format!("insert into t values (1,1){}", ",(1,1)".repeat(400_000));
        assert!((30..=40).contains(&per_byte(&rows)), "{}", per_byte(&rows));
        for items in [
            format!("select 1{}", ",1".repeat(400_000)),
            format!("select 1 from t where a in (1{})", ",1".repeat(400_000)),
            format!("insert into t select 1{}", ",1".repeat(400_000)),
        ] {
            assert!(per_byte(&items) > 400, "{}", &items[..30]);
        }
        // Many statements in one text run one after the other.
        let script = "insert into t (a, b) values (1, 2); select 1, 2; ".repeat(20_000);
        assert!(per_byte(&script) <= PER_TEXT_BYTE + 1);
        // A dialect's own quotes: an escaped one does not end the value.
        let escaped = format!("update t set a = '{}'", "\\',".repeat(400_000));
        let skip = |text: &[u8], i: usize| (text[i] == b'\'').then_some(text.len());
        assert_eq!(text_need_by(escaped.as_bytes(), skip) / escaped.len() as u64, PER_TEXT_BYTE);
        // Half a megabyte of items asks, an ordinary statement does not.
        assert!(text_need(format!("select 1{}", ",1".repeat(250_000)).as_bytes()) > 200 * MB);
        assert_eq!(text_need(b"select 1, 2, 3"), 0);
        assert_eq!(text_need(format!("select '{}'", "x".repeat(900_000)).as_bytes()), 0);
    }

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

    /// What another statement reserved and has not taken refuses no value; a
    /// value that is to be made does, and is waited for by messages.
    #[test]
    fn a_value_is_judged_by_what_is_held() {
        let mut l = Ledger::default();
        assert!(l.take(1300 * MB, 200 * MB, 1600 * MB));
        assert!(!l.take(300 * MB, 250 * MB, 1600 * MB), "a message waits");
        assert!(l.take_value(300 * MB, 250 * MB, 1600 * MB));
        assert_eq!((l.reserved, l.values), (1300 * MB, 300 * MB));
        assert!(!l.take_value(1200 * MB, 250 * MB, 1600 * MB), "the first is not made yet");
        assert!(!l.take_value(200 * MB, 1500 * MB, 1600 * MB), "the memory is really in use");
        l.reserved = 0;
        assert!(!l.take(1200 * MB, 250 * MB, 1600 * MB));
        assert!(l.take(1000 * MB, 250 * MB, 1600 * MB));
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
        assert!(take_now(LARGE as u64).is_some());
        assert!(take_now(u64::MAX / 2).is_none() || limit().is_none());
    }

    #[test]
    fn a_value_is_refused_past_its_limit_and_a_growing_set_without_room() {
        assert!(room_for_value(100, 100).expect("small").is_none());
        assert!(room_for_value(LARGE as u64, 0).expect("room for a megabyte").is_some());
        assert_eq!(room_for_value(1 << 30, 0).unwrap_err(), TOO_LONG);
        let mut growth = Growth::default();
        growth.reach(1000).expect("nothing asked");
        assert_eq!(growth.have, 0);
        growth.reach(LARGE as u64).expect("room for a megabyte");
        assert!(growth.have > LARGE as u64);
        assert!(growth.reach(growth.have - 1).is_ok());
        if limit().is_some() {
            assert_eq!(growth.reach(u64::MAX / 4).unwrap_err(), NO_ROOM);
        }
    }
}

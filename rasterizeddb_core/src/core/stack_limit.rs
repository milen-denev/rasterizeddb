//! The stack that is left, asked by everything that calls itself as deep as
//! a client's text or data says.
//!
//! A stack that overflows ends the process, and with it every session of
//! every database; no handler can catch it. PostgreSQL measures its stack in
//! the same places and answers 54001, "stack depth limit exceeded".
//!
//! The same recursion runs on threads of different sizes (32 MB for the
//! server's workers, 2 MB for a thread nobody configured), so what counts is
//! the room left on this thread and not a number of levels. The thread's
//! bounds are asked for once and kept; a check is one thread-local read and
//! one compare.
//!
//! [`refuse_nesting`] is the first look, at the text of a statement: levels
//! no written statement has are refused before any pass reads it.

use std::cell::Cell;

/// PostgreSQL's message for 54001.
pub const MESSAGE: &str = "stack depth limit exceeded";
pub const SQLSTATE: &str = "54001";

/// The largest part of a stack that is kept free: what one level uses
/// between two checks, and what is called at the bottom.
const MOST_KEPT: usize = 4 << 20;
/// What is taken to be usable below the first check where the platform does
/// not say how large the stack is.
const UNKNOWN: usize = 1 << 20;
/// The most one statement run inside another is given above the part kept
/// free ([`low_for_a_statement`]). A trigger's body takes some 170 KB.
const MOST_A_STATEMENT: usize = 1 << 20;

thread_local! {
    /// The address below which this thread's stack is "low"; `usize::MAX`
    /// until it is known.
    static FLOOR: Cell<usize> = const { Cell::new(usize::MAX) };
    /// The address below which no statement begins inside another one here.
    static FLOOR_OF_STATEMENTS: Cell<usize> = const { Cell::new(usize::MAX) };
}

#[inline(always)]
fn here() -> usize {
    let mark = 0u8;
    std::hint::black_box(&mark) as *const u8 as usize
}

/// Whether this thread has used up its stack but for the part kept free.
#[inline]
pub fn low() -> bool {
    let at = here();
    let floor = FLOOR.with(Cell::get);
    if at > floor && floor != usize::MAX {
        return false;
    }
    floor != usize::MAX || at <= measure(at)
}

#[cold]
#[inline(never)]
fn measure(at: usize) -> usize {
    let (floor, size) = match bounds() {
        Some((lowest, size)) if size > 0 && at > lowest && at - lowest <= size => (lowest + (size / 8).min(MOST_KEPT), size),
        _ => (at.saturating_sub(UNKNOWN), UNKNOWN),
    };
    FLOOR.with(|f| f.set(floor));
    // The larger of what one statement may take and half of what is kept.
    // (Frames are some ten times as large in a build without optimization.)
    let kept = (size / 8).min(MOST_KEPT);
    let a_statement = if cfg!(debug_assertions) { kept } else { (size / 8).min(MOST_A_STATEMENT).max(kept / 2) };
    FLOOR_OF_STATEMENTS.with(|f| f.set(floor + a_statement));
    floor
}

/// [`low`] for a statement about to run inside another one, as a trigger's
/// does: it stops while there is still room for what one statement uses, so
/// that the end is this answer and not an unwind out of the middle of it:
/// many walkers inside a statement can only unwind ([`must`]).
/// A level of these takes some 60 to 100 KB of stack.
#[inline]
pub fn low_for_a_statement() -> bool {
    low() || here() <= FLOOR_OF_STATEMENTS.with(Cell::get)
}

/// The lowest address of this thread's stack, and its size.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn bounds() -> Option<(usize, usize)> {
    // SAFETY: the attributes are filled by the call that succeeded, read,
    // and destroyed once.
    unsafe {
        let mut attr: libc::pthread_attr_t = std::mem::zeroed();
        if libc::pthread_getattr_np(libc::pthread_self(), &mut attr) != 0 {
            return None;
        }
        let mut lowest: *mut libc::c_void = std::ptr::null_mut();
        let mut size: libc::size_t = 0;
        let got = libc::pthread_attr_getstack(&attr, &mut lowest, &mut size);
        libc::pthread_attr_destroy(&mut attr);
        if got != 0 {
            return None;
        }
        let (lowest, size) = (lowest as usize, size);
        // The first thread's stack grows as it is used, and musl says how far
        // it has grown. How far it may is the process's limit, as glibc says.
        if cfg!(target_env = "musl") && libc::syscall(libc::SYS_gettid) == libc::c_long::from(libc::getpid()) {
            let mut limit: libc::rlimit = std::mem::zeroed();
            if libc::getrlimit(libc::RLIMIT_STACK, &mut limit) != 0 {
                return None;
            }
            return Some(grown_to(lowest, size, limit.rlim_cur as u64));
        }
        Some((lowest, size))
    }
}

/// The bounds of a stack that takes up `size` bytes from `lowest` and may
/// grow downwards to `limit` bytes; without a limit, to the usual 8 MB.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn grown_to(lowest: usize, size: usize, limit: u64) -> (usize, usize) {
    const USUAL: usize = 8 << 20;
    let limit = usize::try_from(limit).ok().filter(|l| *l <= 1 << 30).unwrap_or(USUAL).max(size);
    let highest = lowest + size;
    let lowest = highest.saturating_sub(limit);
    (lowest, highest - lowest)
}

#[cfg(target_os = "macos")]
fn bounds() -> Option<(usize, usize)> {
    // SAFETY: both only read the calling thread's own record.
    unsafe {
        let me = libc::pthread_self();
        let highest = libc::pthread_get_stackaddr_np(me) as usize;
        let size = libc::pthread_get_stacksize_np(me);
        Some((highest.checked_sub(size)?, size))
    }
}

#[cfg(windows)]
fn bounds() -> Option<(usize, usize)> {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentThreadStackLimits(low: *mut usize, high: *mut usize);
    }
    let (mut low, mut high) = (0usize, 0usize);
    // SAFETY: two valid places to write to.
    unsafe { GetCurrentThreadStackLimits(&mut low, &mut high) };
    (low != 0 && high > low).then(|| (low, high - low))
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos", windows)))]
fn bounds() -> Option<(usize, usize)> {
    None
}

/// `Err` when the stack is [`low`].
#[inline]
pub fn check() -> Result<(), String> {
    if low() { Err(exceeded()) } else { Ok(()) }
}

#[cold]
#[inline(never)]
fn exceeded() -> String {
    MESSAGE.to_string()
}

/// For a walker that has no way to fail: it unwinds to the statement, which
/// the executor and the scan workers catch, and is reported as 54001. The
/// panic hook does not run, so nothing is printed.
#[inline]
pub fn must() {
    if low() {
        unwind();
    }
}

#[cold]
#[inline(never)]
fn unwind() -> ! {
    unwind_with(exceeded())
}

/// What a computation that has no way to fail unwinds with: the statement's
/// error, and no fault of the server's.
struct Unwound(String);

/// Ends the statement with `message` from inside a computation that has no
/// way to fail (see [`must`]).
#[cold]
#[inline(never)]
pub fn unwind_with(message: String) -> ! {
    std::panic::resume_unwind(Box::new(Unwound(message)))
}

/// The longest text a rewrite may make of a statement of `original` bytes. A
/// pass that writes a part of the text more than once grows it by as much
/// again at each level, or for each name in a list. A tree made of a text
/// takes many times its size, so where customers share the server a short
/// statement may grow less.
pub fn most_text(original: usize) -> usize {
    let more = if crate::core::policy_hooks::installed() { 4 << 20 } else { 64 << 20 };
    original.saturating_mul(16).saturating_add(more)
}

/// Ends the statement (54000) when a rewrite is about to make a text of
/// `bytes` bytes, past `most` ([`most_text`]). Asked before it is made.
#[inline]
pub fn must_fit_text(most: usize, bytes: usize) {
    if bytes > most {
        unwind_with(format!("54000: {TOO_LONG}"));
    }
}

const TOO_LONG: &str = "the statement is too long once its shorthands are written out";

/// [`must_fit_text`] for a rewrite that can fail.
#[inline]
pub(crate) fn fits_text(most: usize, bytes: usize) -> Result<(), (&'static str, String)> {
    if bytes > most { Err(("54000", TOO_LONG.to_string())) } else { Ok(()) }
}

/// What a level of a tree costs the walks over it that ask nothing: above
/// all letting go of it, which goes down a chain of boxes on the stack.
const A_LEVEL: usize = 256;

/// Whether a tree of `levels` levels can be made here and let go of again.
/// For a reader that makes one without calling itself: `a & b & c …` is a
/// loop, and a tree as deep as it has terms.
#[inline]
pub fn spare(levels: usize) -> Result<(), String> {
    if low() || here().saturating_sub(FLOOR.with(Cell::get)) / A_LEVEL < levels { Err(exceeded()) } else { Ok(()) }
}

/// [`spare`] for a reader that has no way to fail (see [`must`]).
#[inline]
pub fn must_spare(levels: usize) {
    if spare(levels).is_err() {
        unwind();
    }
}

thread_local! {
    /// How many statements the one being parsed on this thread is inside.
    static BLOCKS: Cell<u32> = const { Cell::new(0) };
}

/// One statement of a program inside another (a block, a branch, a loop's
/// body), left when dropped.
pub(crate) struct Inside(());

/// For the parser of a program's statements, at each: at most `most` of them
/// one inside the other. What runs them takes far more stack a level than
/// what parses them, and lets go of them again.
pub(crate) fn inside(most: u32) -> Result<Inside, String> {
    if BLOCKS.get() >= most || low() {
        return Err(exceeded());
    }
    BLOCKS.set(BLOCKS.get() + 1);
    Ok(Inside(()))
}

impl Drop for Inside {
    fn drop(&mut self) {
        BLOCKS.set(BLOCKS.get() - 1);
    }
}

/// The error a caught panic carries, when it is [`must`]'s or
/// [`unwind_with`]'s; `None` for a real one.
pub fn said(payload: &(dyn std::any::Any + Send)) -> Option<&str> {
    payload.downcast_ref::<Unwound>().map(|u| u.0.as_str())
}

/// What a statement that unwound with `payload` is answered: the error it
/// carries ([`said`]), or that of a real panic.
pub(crate) fn error_of(payload: &(dyn std::any::Any + Send)) -> String {
    match said(payload) {
        Some(message) => message.to_string(),
        None => {
            log::error!("a statement panicked; it is answered as failed");
            crate::core::rql::executor::panic_answer(payload).to_string()
        }
    }
}

/// `work`, with an unwind out of it as its error: for a caller that cleans
/// up on `Err`.
pub(crate) fn caught<T, F: std::future::Future<Output = Result<T, String>>>(work: F) -> Caught<F> {
    Caught(work)
}

/// [`caught`] for a computation that waits for nothing: one made between a
/// storage transaction's begin and its end, which must be given up on every
/// way out.
#[inline]
pub(crate) fn caught_now<T>(work: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|payload| Err(error_of(&*payload)))
}

/// [`caught`] for a work that says its error in another way.
pub(crate) fn answered<F: std::future::Future<Output: Unwinds>>(work: F) -> Caught<F> {
    Caught(work)
}

/// What a work gives back when it unwound with the error `message`.
pub(crate) trait Unwinds {
    fn unwound(message: String) -> Self;
}

impl<T> Unwinds for Result<T, String> {
    fn unwound(message: String) -> Self {
        Err(message)
    }
}

impl<T> Unwinds for std::io::Result<T> {
    fn unwound(message: String) -> Self {
        Err(std::io::Error::other(message))
    }
}

/// See [`caught`]. One type of its own: these futures nest deep, and the
/// compiler's proof that they are `Send` with them.
pub(crate) struct Caught<F>(F);

impl<F: std::future::Future<Output: Unwinds>> std::future::Future for Caught<F> {
    type Output = F::Output;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        // SAFETY: the field is pinned with its struct and never moved out.
        let work = unsafe { self.map_unchecked_mut(|c| &mut c.0) };
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work.poll(cx)))
            .unwrap_or_else(|payload| std::task::Poll::Ready(Unwinds::unwound(error_of(&*payload))))
    }
}

/// How deep a statement's text may nest its expressions, and its subqueries.
/// The larger ones are what the server got through on its 32 MB before; where
/// customers share it the smaller ones hold, for several readers take time
/// that grows with the square of the depth. A chain (`a || b || c …`) is read
/// in a loop, and generated statements have long ones: it counts in `terms`
/// alone, on every server.
const DEEPEST: Depths = Depths { terms: 6000, nested: 6000, queries: 700 };
const DEEPEST_SHARED: Depths = Depths { terms: 6000, nested: 1000, queries: 100 };

#[derive(Clone, Copy)]
struct Depths {
    /// The levels of the tree: what is nested, and the links of the chains
    /// it stands in.
    terms: usize,
    /// Those of them that are no links of a chain.
    nested: usize,
    queries: usize,
}

/// The longest chain of `AND`, `OR`, `UNION` and `JOIN`: some readers make a
/// tree as deep as it is long, which nothing but its own size bounds.
const LONGEST_CHAIN: usize = 100_000;

/// The error of a statement nested deeper than the server reads. A text too
/// short to be is not looked at, which is every point statement.
#[inline]
pub fn refuse_nesting(text: &[u8]) -> Option<(&'static str, String)> {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    refuse_nesting_by(text, &[], |bytes, i| skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)))
}

/// [`refuse_nesting`] for a dialect with comments and quotes of its own:
/// `skip` is the end of the one that opens at a byte, if one does. A quote
/// read by another dialect's rules swaps what is text and what is code from
/// there on. `starts` are the words, of at most ten letters, that begin a
/// statement where none has to end with a semicolon; they are reserved there.
#[inline]
pub(crate) fn refuse_nesting_by(
    text: &[u8],
    starts: &[&str],
    skip: impl Fn(&[u8], usize) -> Option<usize>,
) -> Option<(&'static str, String)> {
    // One level takes a byte at least, a subquery eight: "(select ".
    if text.len() < 800 {
        return None;
    }
    let deepest = if crate::core::policy_hooks::installed() { DEEPEST_SHARED } else { DEEPEST };
    if text.len() < deepest.nested.min(deepest.queries * 8) || !nests_past(text, deepest, starts, skip) {
        return None;
    }
    Some((SQLSTATE, exceeded()))
}

/// Whether the text nests past `deepest`: brackets and `CASE` one inside the
/// other, with the operators of the terms they stand in, each of which is a
/// level of the tree the readers make (`a + b + c`). A link of a chain (`+`,
/// `-`, `*`, `/`, `%` and `||` after a value) ends what binds tighter in the
/// value before it, its signs and casts. `AND`, `OR`, a comma and a clause's
/// keyword start a new term: a long list of conditions or values is flat, up
/// to [`LONGEST_CHAIN`].
fn nests_past(bytes: &[u8], deepest: Depths, starts: &[&str], skip: impl Fn(&[u8], usize) -> Option<usize>) -> bool {
    use crate::core::sql_scan::is_identifier_byte;
    struct Level {
        /// Its operators, but for the next two.
        operators: usize,
        /// The signs and casts of the value read last.
        tight: usize,
        /// The links of its chain.
        links: usize,
        joined: usize,
        case: bool,
        query: bool,
    }
    impl Level {
        /// All its operators, for the end of a term.
        fn take(&mut self) -> Taken {
            let links = std::mem::take(&mut self.links);
            Taken { all: std::mem::take(&mut self.operators) + std::mem::take(&mut self.tight) + links, links }
        }
    }
    struct Taken {
        all: usize,
        links: usize,
    }
    let fresh = |case| Level { operators: 0, tight: 0, links: 0, joined: 0, case, query: false };
    let mut levels = vec![fresh(false)];
    let (mut terms, mut links, mut queries, mut chain) = (0usize, 0usize, 0usize, 0usize);
    // Whether a value ends here, so that an operator is one between two.
    let mut value = false;
    // What the last code was: a semicolon, or the `END` of a statement or a
    // `CASE`. The `CASE` of a routine's `END CASE` opens nothing.
    let (mut semicolon, mut ended) = (false, false);
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() || b.is_ascii_digit() {
            value |= b.is_ascii_digit();
            i += 1;
            continue;
        }
        if let Some(end) = skip(bytes, i) {
            // A quote is a value; a comment is nothing.
            value |= !matches!(b, b'-' | b'/' | b'#');
            i = end.max(i + 1);
            continue;
        }
        let top = levels.len() - 1;
        let (after_semicolon, after_end) = (std::mem::take(&mut semicolon), std::mem::take(&mut ended));
        if is_identifier_byte(b) {
            let start = i;
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &bytes[start..i];
            value = true;
            let longest = if starts.is_empty() { 6 } else { 10 };
            if !(2..=longest).contains(&word.len()) {
                continue;
            }
            let is = |k: &str| word.eq_ignore_ascii_case(k.as_bytes());
            if is("case") {
                value = false;
                if !after_end {
                    levels.push(fresh(true));
                    terms += 1;
                }
            } else if is("end") {
                ended = after_semicolon || levels[top].case;
                if levels[top].case {
                    let taken = levels[top].take();
                    terms -= 1 + taken.all;
                    links -= taken.links;
                    chain -= levels[top].joined;
                    queries -= usize::from(levels[top].query);
                    levels.pop();
                }
            } else if starts.iter().any(|k| is(k)) {
                value = false;
                let taken = levels[top].take();
                terms -= taken.all;
                links -= taken.links;
                chain -= std::mem::take(&mut levels[top].joined);
            } else if ["select", "from", "where", "and", "or", "when", "then", "else", "set", "values", "on", "union", "join", "having"]
                .iter()
                .any(|k| is(k))
            {
                value = false;
                let taken = levels[top].take();
                terms -= taken.all;
                links -= taken.links;
                if is("and") || is("or") || is("union") || is("join") {
                    levels[top].joined += 1;
                    chain += 1;
                } else if is("select") && top > 0 && !levels[top].query {
                    levels[top].query = true;
                    queries += 1;
                }
            } else if is("not") {
                value = false;
            }
        } else {
            let after_value = std::mem::take(&mut value);
            match b {
                b'(' | b'[' => {
                    levels.push(fresh(false));
                    terms += 1;
                }
                b')' | b']' => {
                    value = true;
                    while levels.len() > 1 {
                        let Some(mut closed) = levels.pop() else { break };
                        let taken = closed.take();
                        terms -= 1 + taken.all;
                        links -= taken.links;
                        chain -= closed.joined;
                        queries -= usize::from(closed.query);
                        if !closed.case {
                            break;
                        }
                    }
                }
                b',' | b';' => {
                    semicolon = b == b';';
                    let taken = levels[top].take();
                    terms -= taken.all;
                    links -= taken.links;
                    chain -= std::mem::take(&mut levels[top].joined);
                }
                // MySQL's parameter.
                b'?' => value = true,
                b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'|' | b'&' | b'#' | b'<' | b'>' | b'=' | b'!' | b'~' | b'@' | b':' => {
                    // `||`, `->>` and `::` are one operator; `- - 1` is two.
                    let (first, start) = (b, i);
                    while i + 1 < bytes.len()
                        && matches!(bytes[i + 1], b'>' | b'=' | b'|' | b'&' | b'<' | b'@' | b':' | b'~' | b'*')
                        && !(first == b'-' && bytes[i + 1] == b'-')
                    {
                        i += 1;
                    }
                    let mut op = &bytes[start..=i];
                    // SQL Server's `1 +@a`: the name's sign.
                    while let [rest @ .., b'@'] = op
                        && !rest.is_empty()
                    {
                        op = rest;
                    }
                    let level = &mut levels[top];
                    if after_value && matches!(op, b"+" | b"-" | b"*" | b"/" | b"%" | b"||") {
                        terms -= std::mem::take(&mut level.tight);
                        level.links += 1;
                        links += 1;
                    } else if !after_value || op == b"::" {
                        level.tight += 1;
                    } else {
                        level.operators += 1;
                    }
                    terms += 1;
                }
                _ => {}
            }
            i += 1;
        }
        if terms > deepest.terms || terms - links > deepest.nested || queries > deepest.queries || chain > LONGEST_CHAIN {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deep(level: usize) -> Result<usize, String> {
        check()?;
        let kept = std::hint::black_box([level as u8; 512]);
        let below = deep(level + 1);
        std::hint::black_box(&kept);
        match below {
            Err(_) => Ok(level),
            other => other,
        }
    }

    /// The first thread's stack under musl: what is in use says where it
    /// ends above, the process's limit where it may end below.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_stack_that_grows_is_measured_by_its_limit() {
        const MB: usize = 1 << 20;
        let (lowest, size) = (100 * MB, MB / 8);
        assert_eq!(grown_to(lowest, size, 32 << 20), (lowest + size - 32 * MB, 32 * MB));
        assert_eq!(grown_to(lowest, size, u64::MAX), (lowest + size - 8 * MB, 8 * MB), "no limit");
        assert_eq!(grown_to(lowest, size, 4096), (lowest, size), "never less than is in use");
    }

    /// A recursion without an end stops on its own on a small stack and on
    /// a large one, and goes deeper on the large one.
    #[test]
    fn a_recursion_stops_before_the_stack_does() {
        let on = |size: usize| {
            std::thread::Builder::new().stack_size(size).spawn(|| deep(0).expect("a depth")).unwrap().join().unwrap()
        };
        let (small, large) = (on(1 << 20), on(16 << 20));
        assert!(small > 50, "{small}");
        if cfg!(any(target_os = "linux", target_os = "macos", windows)) {
            assert!(large > small * 4, "{small} {large}");
        }
    }

    /// A statement inside another stops earlier than a walk of its text.
    #[test]
    fn a_statement_inside_another_leaves_room_for_itself() {
        fn deep(level: usize, statement: bool) -> usize {
            if low() || (statement && low_for_a_statement()) {
                return level;
            }
            let kept = std::hint::black_box([level as u8; 512]);
            let below = deep(level + 1, statement);
            std::hint::black_box(&kept);
            below
        }
        let on = |statement: bool| {
            std::thread::Builder::new().stack_size(16 << 20).spawn(move || deep(0, statement)).unwrap().join().unwrap()
        };
        let (walk, statements) = (on(false), on(true));
        assert!(statements > 50 && statements < walk, "{statements} {walk}");
    }

    #[test]
    fn a_walker_that_cannot_fail_unwinds_with_our_message() {
        fn walk(level: usize) -> usize {
            must();
            if level == usize::MAX {
                return 0;
            }
            let kept = std::hint::black_box([level as u8; 512]);
            walk(level + 1) + kept[0] as usize
        }
        let caught = std::thread::Builder::new()
            .stack_size(1 << 20)
            .spawn(|| std::panic::catch_unwind(|| walk(0)).map_err(|p| said(&*p).map(str::to_string)))
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(caught, Err(Some(MESSAGE.to_string())));
        assert!(said(&"something else").is_none());
    }

    #[test]
    fn a_tree_deeper_than_the_stack_can_let_go_of_is_not_made() {
        let on = |size: usize, levels: usize| {
            std::thread::Builder::new().stack_size(size).spawn(move || spare(levels).is_ok()).unwrap().join().unwrap()
        };
        assert!(on(1 << 20, 100));
        assert!(!on(1 << 20, 1 << 20));
    }

    /// Where another statement is refused, what the last one runs still has
    /// room.
    #[test]
    fn another_statement_is_refused_before_the_stack_is_low() {
        fn nest(level: usize) -> (usize, bool) {
            if low_for_a_statement() {
                return (level, low());
            }
            let kept = std::hint::black_box([level as u8; 512]);
            let below = nest(level + 1);
            std::hint::black_box(&kept);
            below
        }
        for size in [2 << 20, 32 << 20] {
            let (levels, was_low) = std::thread::Builder::new().stack_size(size).spawn(|| nest(0)).unwrap().join().unwrap();
            assert!(levels > 50 && !was_low, "{size}: {levels} {was_low}");
        }
    }

    #[test]
    fn nesting_is_counted_and_lists_are_not() {
        use crate::core::sql_scan::{skip_comment, skip_quoted};
        let skip = |bytes: &[u8], i: usize| skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i));
        let shared = |text: &str| nests_past(text.as_bytes(), DEEPEST_SHARED, &[], skip);
        let n = 1200;
        for deep in [
            format!("select {}1{}", "(".repeat(n), ")".repeat(n)),
            format!("select {}1", "- ".repeat(n)),
            format!("select {}1", "-1 - (".repeat(n)),
            format!("select 1{}", " = 1".repeat(n)),
            format!("select '{{}}'::jsonb{}", " -> 'a'".repeat(n)),
            format!("select 1{}", "::int".repeat(n)),
            format!("select 1 + 1{}", "::int".repeat(n)),
            format!("select 1{}", " + 1".repeat(6 * n)),
            format!("select 'a'{}", " || 'a'".repeat(6 * n)),
            format!("select {}1{}", "array[".repeat(n), "]".repeat(n)),
            format!("select {}1{}", "case when true then ".repeat(n), " end".repeat(n)),
            format!("select {}1{}", "(select ".repeat(150), ")".repeat(150)),
            format!("select {}1{}", "case when true then (select ".repeat(150), ") end".repeat(150)),
        ] {
            assert!(shared(&deep), "{}", &deep[..40]);
        }
        for flat in [
            // A chain is read in a loop: nesting is not what it counts as.
            format!("select 1{}", " + 1".repeat(4 * n)),
            format!("select 1{}", "+1".repeat(4 * n)),
            format!("select 'a'{}", " || 'a'".repeat(4 * n)),
            format!("select a{}", " || b::text /* c */ || (c)::text".repeat(2 * n)),
            format!("select a{}", " * -1 - f(b)".repeat(2 * n)),
            format!("insert into t values (1, 'a'{}, 2)", "||chr(10)||'a'".repeat(2 * n)),
            format!("select * from t where a = 1{}", " or a = 1".repeat(20 * n)),
            format!("select * from t where a in (1{})", ", -1".repeat(20 * n)),
            format!("insert into t values (1, 'x'){}", ", (1 + 1, 'x' || 'y')".repeat(20 * n)),
            format!("select 1{}", " union all (select 1)".repeat(n)),
            format!("select '{}'", "(".repeat(20 * n)),
            format!("select 1 /* {} */", "(".repeat(20 * n)),
            format!("select 1{}", ", case when a > 1 then 2 else 3 end".repeat(n)),
            // A routine's CASE statements, one after the other.
            format!("begin {} end", "case v when 1 then select 1; end case; ".repeat(n)),
            format!("begin {} end", "case v when 1 then begin select 1; end; else select 2; end case; ".repeat(n)),
        ] {
            assert!(!shared(&flat), "{}", &flat[..40]);
        }
        assert!(shared(&format!("select 1 where true{}", " and true".repeat(LONGEST_CHAIN + 1))));
        // Closing what was never opened is the reader's error, not ours.
        assert!(!shared(&format!("select {} end end", ")".repeat(n))));
        assert!(refuse_nesting(b"select 1").is_none());
        let far = format!("select {}1{}", "(".repeat(7000), ")".repeat(7000));
        assert_eq!(refuse_nesting(far.as_bytes()).map(|(code, _)| code), Some("54001"));
    }
}

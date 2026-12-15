//! Large bound values kept out of the statement's text.
//!
//! A bound value is written into the statement as a literal, and the text
//! path reads and copies a statement some hundred times on its way to the
//! executor. For a mail of 50 MB (100 MB of hexadecimal digits) that was six
//! seconds and three gigabytes. Such a value is set aside here, and the
//! statement holds a stand-in for it: a `bytea` literal of 32 bytes, the
//! process's own mark and a name made at random for this one value.
//! `value_codec::byteain`, which every `bytea` literal is read by, gives the
//! value for it. Values are found by that name alone, whichever session
//! asks, so a name can not be worked out from another: knowing one's own
//! stand-ins (a client can read back what it sent) tells nothing of those of
//! another session.
//!
//! Which statements may hold one is `pgwire::large_values`'s to decide: only
//! those that hand the value on to a `bytea` column unread.
//!
//! Off with `RDB_SET_ASIDE_VALUES=0`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use crate::pg_params::BoundParam;

/// A stand-in's length: the mark, and the value's name.
const LEN: usize = 32;
/// The mark's, which tells a stand-in whose statement has ended from a value.
const MARK: usize = 8;

type Name = [u8; LEN - MARK];

/// How many values are set aside now: a literal is compared with the mark
/// only while there are any.
static HELD: AtomicUsize = AtomicUsize::new(0);
/// Whether any was ever set aside.
static TAKEN: AtomicBool = AtomicBool::new(false);
/// How many a statement went on to run with, for the tests: one refused after
/// its values were set aside (a trigger reads the row) is not among them.
pub static USED: AtomicU64 = AtomicU64::new(0);

type Values = Mutex<HashMap<Name, (Arc<[BoundParam]>, usize)>>;

fn values() -> &'static Values {
    static VALUES: OnceLock<Values> = OnceLock::new();
    VALUES.get_or_init(Values::default)
}

fn mark() -> &'static [u8; MARK] {
    static VALUE: OnceLock<[u8; MARK]> = OnceLock::new();
    VALUE.get_or_init(|| {
        let mut mark = [0u8; MARK];
        rand::fill(&mut mark);
        mark
    })
}

pub fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_SET_ASIDE_VALUES").map_or(true, |v| v != "0"))
}

/// One value set aside, until this is dropped.
pub struct SetAside {
    name: Name,
}

impl SetAside {
    /// Sets `params[at]` aside, and gives the stand-in for it.
    pub fn new(params: &Arc<[BoundParam]>, at: usize) -> (SetAside, Vec<u8>) {
        let mut name: Name = [0; LEN - MARK];
        rand::fill(&mut name);
        TAKEN.store(true, Ordering::Relaxed);
        values().lock().unwrap_or_else(PoisonError::into_inner).insert(name, (params.clone(), at));
        HELD.fetch_add(1, Ordering::Release);
        let mut stand_in = mark().to_vec();
        stand_in.extend_from_slice(&name);
        (SetAside { name }, stand_in)
    }
}

impl Drop for SetAside {
    fn drop(&mut self) {
        HELD.fetch_sub(1, Ordering::Release);
        values().lock().unwrap_or_else(PoisonError::into_inner).remove(&self.name);
    }
}

/// The value `bytes` stand in for; `None` when they are a value themselves.
/// A stand-in whose statement has ended is refused, never stored.
#[inline]
pub fn resolve(bytes: &[u8]) -> Option<Result<Vec<u8>, String>> {
    // Never taken: no mark was ever handed out.
    if bytes.len() != LEN || !TAKEN.load(Ordering::Relaxed) {
        return None;
    }
    resolve_marked(bytes)
}

#[cold]
fn resolve_marked(bytes: &[u8]) -> Option<Result<Vec<u8>, String>> {
    let name: Name = bytes.strip_prefix(&mark()[..])?.try_into().ok()?;
    let held = match HELD.load(Ordering::Acquire) {
        0 => None,
        _ => values().lock().unwrap_or_else(PoisonError::into_inner).get(&name).cloned(),
    };
    Some(
        held.and_then(|(params, at)| params.get(at)?.value.clone())
            .ok_or_else(|| "a large bound value was read after its statement ended".to_string()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stand_in_reads_as_its_value_until_the_statement_ends() {
        let params: Arc<[BoundParam]> =
            Arc::from(vec![BoundParam { value: Some(vec![7; 100]), format: 1, oid: crate::pg_params::OID_BYTEA }]);
        let (held, stand_in) = SetAside::new(&params, 0);
        let literal = crate::core::value_codec::format_bytea(&stand_in);
        assert_eq!(crate::core::value_codec::byteain(&literal).unwrap(), vec![7; 100]);
        // Another value of the same length is itself.
        let mut other = stand_in.clone();
        other[0] ^= 1;
        let other_literal = crate::core::value_codec::format_bytea(&other);
        assert_eq!(crate::core::value_codec::byteain(&other_literal).unwrap(), other);
        // Nor does it name any other value set aside.
        let (_next, next_stand_in) = SetAside::new(&params, 0);
        let differ = stand_in[MARK..].iter().zip(&next_stand_in[MARK..]).filter(|(a, b)| a != b).count();
        assert!(differ > 12, "two names alike: {stand_in:?} {next_stand_in:?}");
        drop(held);
        assert!(crate::core::value_codec::byteain(&literal).is_err());
    }
}

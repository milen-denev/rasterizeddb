//! The signal a query's expression sends another session: what
//! `pg_cancel_backend(pid)` and `pg_terminate_backend(pid)` are written as
//! where only running the statement tells which rows they are evaluated for
//! (`pgwire::signal`).
//!
//! The front end keeps what a call does ([`hold`]) for as long as its
//! statement runs, under a key no client can guess, and the statement names
//! the key. A call with any other key does nothing and is an error: written
//! by hand, it would signal with another session's rights.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::core::db_type::DbType;
use crate::core::rql::expr::Value;

/// The name a statement calls it by.
pub const FUNCTION: &str = "rdb_signal_backend";

/// Whether `text` has a call: it acts, and is evaluated for the rows it is
/// reached for, never ahead of them.
pub(crate) fn named_in(text: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(text, FUNCTION.as_bytes())
}

/// Signals the session `pid` for the statement's call `n`: whether there was
/// one to signal, or the refusal that ends the statement.
type Signal = dyn Fn(usize, i64) -> Result<bool, String> + Send + Sync;

static HELD: parking_lot::Mutex<BTreeMap<String, Arc<Signal>>> = parking_lot::Mutex::new(BTreeMap::new());

/// A statement's hold on what its calls do: gone with it.
pub(crate) struct Held(String);

impl Held {
    /// The statement's call `n` of the session `pid`, an expression.
    pub(crate) fn call(&self, n: usize, pid: &str) -> String {
        format!("{FUNCTION}('{}', {n}, ({pid})::bigint)", self.0)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        HELD.lock().remove(&self.0);
    }
}

pub(crate) fn hold(signal: Box<Signal>) -> Held {
    let key = format!("{:032x}", rand::random::<u128>());
    HELD.lock().insert(key.clone(), Arc::from(signal));
    Held(key)
}

/// The function's value. Strict: a NULL pid signals nothing.
pub(crate) fn call(args: &[Value]) -> Result<Value, String> {
    use crate::core::rql::pg_functions::text_of;
    let [key, n, pid] = args else { return Err(format!("{FUNCTION} takes three arguments")) };
    if pid.is_null() {
        return Ok(Value::Null);
    }
    let signal = HELD.lock().get(&text_of(key)).cloned();
    let Some(signal) = signal else {
        return Err(format!("permission denied: {FUNCTION} is internal"));
    };
    let number = |v: &Value| text_of(v).parse::<i64>().map_err(|_| "a session's process id is an integer".to_string());
    let n = usize::try_from(number(n)?).unwrap_or(usize::MAX);
    let sent = signal(n, number(pid)?)?;
    Ok(Value::Data { bytes: vec![u8::from(sent)], db_type: DbType::BOOL })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_is_answered_while_its_statement_holds_it() {
        let text = |t: &str| Value::Data { bytes: t.as_bytes().to_vec(), db_type: DbType::STRING };
        let number = |n: i64| Value::Data { bytes: n.to_le_bytes().to_vec(), db_type: DbType::I64 };
        let held = hold(Box::new(|n: usize, pid: i64| Ok(n == 1 && pid == 7)));
        let key = held.0.clone();
        assert!(held.call(1, "pid").starts_with("rdb_signal_backend('"));
        let sent = |n, pid| match call(&[text(&key), number(n), pid]) {
            Ok(Value::Data { bytes, .. }) => Some(bytes == [1]),
            Ok(_) => None,
            Err(e) => panic!("{e}"),
        };
        assert_eq!(sent(1, number(7)), Some(true));
        assert_eq!(sent(0, number(7)), Some(false));
        assert_eq!(sent(1, Value::Null), None);
        assert!(call(&[text("0"), number(1), number(7)]).is_err());
        drop(held);
        assert!(call(&[text(&key), number(1), number(7)]).is_err());
    }
}

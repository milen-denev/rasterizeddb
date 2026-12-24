//! The rows a PL/pgSQL function returned for each of the arguments a statement
//! calls it with, while that statement runs.
//!
//! A body is run by the session, and the statement around it by the engine:
//! where an argument reads a column, the function is run first, once for each
//! different set of arguments there is (`pgwire::set_calls`), and the
//! statement asks for the rows of its own with `__rdb_kept_rows('<key>', a, …)`.

use super::expr::Value;
use std::collections::HashMap;
use std::sync::LazyLock;

type Answers = HashMap<String, Option<String>>;

static KEPT: LazyLock<dashmap::DashMap<String, Answers>> = LazyLock::new(dashmap::DashMap::new);

/// The answers of one call, forgotten when this is dropped.
pub(crate) struct Kept {
    /// What the statement asks for them by. No client can guess it: another
    /// session's rows would be read with it.
    pub(crate) key: String,
}

impl Kept {
    pub(crate) fn new(answers: Answers) -> Self {
        let mut bytes = [0u8; 16];
        crate::auth::fill_random(&mut bytes);
        let key: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        KEPT.insert(key.clone(), answers);
        Kept { key }
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        KEPT.remove(&self.key);
    }
}

/// One text for a set of arguments, each as text.
pub(crate) fn arguments<'v>(values: impl Iterator<Item = Option<&'v str>>) -> String {
    let mut out = String::new();
    for value in values {
        match value {
            Some(value) => out.push_str(&format!("{}:{value}", value.len())),
            None => out.push('n'),
        }
    }
    out
}

const CALL: &str = "__rdb_kept_rows(";

/// Whether `sql` asks for rows kept here.
pub(super) fn asks(sql: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(sql, CALL.as_bytes())
}

/// `sql` asking for none, for its columns: the function was run for the
/// arguments there are, and a description has others.
pub(super) fn asking_for_none(sql: &str) -> std::borrow::Cow<'_, str> {
    let mut text = std::borrow::Cow::Borrowed(sql);
    while let Some(at) = text.to_ascii_lowercase().find(CALL) {
        let Some(close) = crate::core::sql_scan::matching_close(&text, at + CALL.len() - 1) else { break };
        text.to_mut().replace_range(at..=close, "NULL");
    }
    text
}

/// `__rdb_kept_rows('<key>', a, …)`.
pub(super) fn find(args: &[Value]) -> Result<Value, String> {
    let texts: Vec<Option<String>> =
        args.iter().map(|v| if v.is_null() { None } else { Some(super::pg_functions::text_of(v)) }).collect();
    let Some((Some(key), given)) = texts.split_first() else { return Ok(Value::Null) };
    let Some(answers) = KEPT.get(key.as_str()) else {
        return Err("55000: the rows of this function are no longer kept".to_string());
    };
    match answers.get(&arguments(given.iter().map(Option::as_deref))) {
        Some(Some(text)) => Ok(Value::Data { bytes: text.clone().into_bytes(), db_type: crate::core::db_type::DbType::STRING }),
        Some(None) => Ok(Value::Null),
        // The function was run for the rows there were when it was asked.
        None => Err("40001: could not serialize access: the rows a function was called for changed while the statement ran".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;

    #[test]
    fn answers_are_found_by_their_arguments_until_they_are_dropped() {
        let text = |s: &str| Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING };
        let mut answers = HashMap::new();
        answers.insert(arguments([Some("1"), None].into_iter()), Some("[]".to_string()));
        answers.insert(arguments([Some("1"), Some("n")].into_iter()), None);
        let kept = Kept::new(answers);
        let key = text(&kept.key);
        assert!(matches!(find(&[key.clone(), text("1"), Value::Null]), Ok(Value::Data { bytes, .. }) if bytes == b"[]"));
        assert!(matches!(find(&[key.clone(), text("1"), text("n")]), Ok(Value::Null)));
        assert!(find(&[key.clone(), text("2"), Value::Null]).unwrap_err().starts_with("40001: "));
        drop(kept);
        assert!(find(&[key, text("1"), Value::Null]).unwrap_err().starts_with("55000: "));
    }

    #[test]
    fn a_description_asks_for_no_rows() {
        let sql = "SELECT a FROM f(CAST((__rdb_kept_rows('k', CAST(')' AS text), g(1))) AS jsonb)) x, h(__rdb_kept_rows('l', 2))";
        assert!(asks(sql));
        assert_eq!(asking_for_none(sql), "SELECT a FROM f(CAST((NULL) AS jsonb)) x, h(NULL)");
        assert_eq!(asking_for_none("SELECT 1"), "SELECT 1");
    }
}

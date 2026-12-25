//! The rows a PL/pgSQL function returned for each of the arguments a statement
//! calls it with, while that statement runs.
//!
//! A body is run by the session, and the statement around it by the engine:
//! where an argument reads a column, the function is run first, once for each
//! different set of arguments there is (`pgwire::set_calls`), and the
//! statement asks for the rows of its own with `__rdb_kept_rows('<key>', a, …)`.

use super::expr::Value;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

type Answers = HashMap<String, Option<String>>;

/// What a call gave for each set of arguments, and the error it raised for
/// others: one for whoever asks for it, and none where nobody does.
struct Given {
    answers: Answers,
    errors: HashMap<String, String>,
    /// Set while the arguments are being found: those with no answer, which
    /// are NULL meanwhile.
    asked: Option<Mutex<Asked>>,
}

/// Sets of arguments, by their text, each with its place among them.
type Asked = HashMap<String, (usize, Vec<Option<String>>)>;

static KEPT: LazyLock<dashmap::DashMap<String, Given>> = LazyLock::new(dashmap::DashMap::new);

/// The answers of one call, forgotten when this is dropped.
pub(crate) struct Kept {
    /// What the statement asks for them by. No client can guess it: another
    /// session's rows would be read with it.
    pub(crate) key: String,
}

impl Kept {
    pub(crate) fn new(answers: Answers) -> Self {
        Self::with_errors(answers, HashMap::new())
    }

    /// [`Kept::new`], with the error the call raised for each other set.
    pub(crate) fn with_errors(answers: Answers, errors: HashMap<String, String>) -> Self {
        let key = new_key();
        KEPT.insert(key.clone(), Given { answers, errors, asked: None });
        Kept { key }
    }

    /// With no answers yet: a statement that asks notes what it asks for
    /// ([`Kept::asked`]).
    pub(crate) fn asking() -> Self {
        let key = new_key();
        KEPT.insert(key.clone(), Given { answers: Answers::new(), errors: HashMap::new(), asked: Some(Mutex::default()) });
        Kept { key }
    }

    /// The arguments that were asked for since and have no answer, in the
    /// order they were asked for: what the function tells the client is told
    /// in that of the rows.
    pub(crate) fn asked(&self) -> Vec<Vec<Option<String>>> {
        let Some(given) = KEPT.get(&self.key) else { return Vec::new() };
        let Some(asked) = &given.asked else { return Vec::new() };
        let mut sets: Vec<_> = std::mem::take(&mut *asked.lock().unwrap_or_else(|e| e.into_inner())).into_values().collect();
        sets.sort_unstable_by_key(|(place, _)| *place);
        sets.into_iter().map(|(_, set)| set).collect()
    }

    /// What the function gave for `values`.
    pub(crate) fn answer(&self, values: &[Option<String>], answer: Option<String>) {
        if let Some(mut given) = KEPT.get_mut(&self.key) {
            given.answers.insert(arguments(values.iter().map(Option::as_deref)), answer);
        }
    }

    /// The answer there is for `values`.
    pub(crate) fn answered(&self, values: &[Option<String>]) -> Option<String> {
        KEPT.get(&self.key)?.answers.get(&arguments(values.iter().map(Option::as_deref))).cloned().flatten()
    }

    /// Under another key from here on, for a text that is run again: nothing
    /// kept of the last one is of this. `last`: it has every answer it will.
    pub(crate) fn again(&mut self, last: bool) {
        let Some((_, mut given)) = KEPT.remove(&self.key) else { return };
        given.asked = (!last).then(Mutex::default);
        self.key = new_key();
        KEPT.insert(self.key.clone(), given);
    }

    /// The error of the call that `message`, a statement's, speaks of.
    pub(crate) fn raised(&self, message: &str) -> Option<String> {
        KEPT.get(&self.key)?.errors.values().find(|e| message.contains(e.as_str())).cloned()
    }
}

fn new_key() -> String {
    let mut bytes = [0u8; 16];
    crate::auth::fill_random(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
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

/// The most different arguments one function is run for in a statement.
pub(crate) const MOST_ASKED: usize = 100_000;

const CALL: &str = "__rdb_kept_rows(";

/// Whether `sql` asks for rows kept here.
pub(crate) fn asks(sql: &str) -> bool {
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

/// The key of a call that was not run yet ([`not_run`]). No kept one has it.
const NOT_RUN: &str = "unasked";

thread_local! {
    /// The first call an evaluation came to that was not run.
    static CAME_TO: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// What stands for the call `at` of an expression while it is not run.
pub(super) fn not_run(at: usize) -> String {
    format!("{CALL}'{NOT_RUN}', {at})")
}

/// `evaluate`, and the first call it came to that was not run: what it gives
/// then says nothing.
pub(super) fn coming_to<R>(evaluate: impl FnOnce() -> R) -> (R, Option<usize>) {
    CAME_TO.with(|c| c.set(None));
    let given = evaluate();
    (given, CAME_TO.with(|c| c.take()))
}

/// `__rdb_kept_rows('<key>', a, …)`.
pub(super) fn find(args: &[Value]) -> Result<Value, String> {
    let texts: Vec<Option<String>> =
        args.iter().map(|v| if v.is_null() { None } else { Some(super::pg_functions::text_of(v)) }).collect();
    let Some((Some(key), given)) = texts.split_first() else { return Ok(Value::Null) };
    if key == NOT_RUN {
        let at = given.first().and_then(|at| at.as_deref()?.parse().ok());
        CAME_TO.with(|c| c.set(c.get().or(at)));
        return Err("55000: this function was not run".to_string());
    }
    let Some(kept) = KEPT.get(key.as_str()) else {
        return Err("55000: the rows of this function are no longer kept".to_string());
    };
    let arguments = arguments(given.iter().map(Option::as_deref));
    if let Some(asked) = &kept.asked
        && !kept.answers.contains_key(&arguments)
    {
        let mut asked = asked.lock().unwrap_or_else(|e| e.into_inner());
        if asked.len() <= MOST_ASKED {
            let place = asked.len();
            asked.entry(arguments).or_insert_with(|| (place, given.to_vec()));
        }
        return Ok(Value::Null);
    }
    if let Some(error) = kept.errors.get(&arguments) {
        return Err(error.clone());
    }
    match kept.answers.get(&arguments) {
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
    fn an_error_is_for_who_asks() {
        let text = |s: &str| Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING };
        let of = |n: &str| arguments([Some(n)].into_iter());
        let kept = Kept::with_errors(HashMap::from([(of("1"), None)]), HashMap::from([(of("0"), "P0001: boom".to_string())]));
        assert!(matches!(find(&[text(&kept.key), text("1")]), Ok(Value::Null)));
        assert_eq!(find(&[text(&kept.key), text("0")]).unwrap_err(), "P0001: boom");
        assert_eq!(kept.raised("could not check: P0001: boom").as_deref(), Some("P0001: boom"));
        assert_eq!(kept.raised("division by zero"), None);
    }

    #[test]
    fn what_has_no_answer_is_noted_while_arguments_are_found() {
        let text = |s: &str| Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING };
        let mut kept = Kept::asking();
        assert!(matches!(find(&[text(&kept.key), text("1")]), Ok(Value::Null)));
        assert!(matches!(find(&[text(&kept.key), text("0")]), Ok(Value::Null)));
        let asked = kept.asked();
        assert_eq!(asked, [[Some("1".to_string())], [Some("0".to_string())]]);
        kept.answer(&asked[1], None);
        kept.answer(&asked[0], Some("one".to_string()));
        assert_eq!(kept.answered(&asked[0]).as_deref(), Some("one"));
        for n in 0..50 {
            assert!(matches!(find(&[text(&kept.key), text(&format!("n{}", n * 7 % 50))]), Ok(Value::Null)));
        }
        let places: Vec<String> = kept.asked().into_iter().filter_map(|mut set| set.pop().flatten()).collect();
        assert_eq!(places, (0..50).map(|n| format!("n{}", n * 7 % 50)).collect::<Vec<_>>());
        let before = kept.key.clone();
        kept.again(false);
        assert!(find(&[text(&before), text("1")]).unwrap_err().starts_with("55000: "));
        assert!(matches!(find(&[text(&kept.key), text("0")]), Ok(Value::Null)));
        assert!(matches!(find(&[text(&kept.key), text("1")]), Ok(Value::Data { bytes, .. }) if bytes == b"one"));
        assert!(kept.asked().is_empty());
        kept.again(true);
        assert!(matches!(find(&[text(&kept.key), text("0")]), Ok(Value::Null)));
        assert!(find(&[text(&kept.key), text("2")]).unwrap_err().starts_with("40001: "));
    }

    #[test]
    fn an_evaluation_says_which_call_it_came_to() {
        let came = |sql: &str| {
            coming_to(|| {
                let expr = crate::core::rql::expr::parse(sql, &[]).unwrap();
                crate::core::rql::expr::eval_output(&expr, &crate::core::row::row::Row::default(), &[]).is_ok()
            })
        };
        let call = |at| format!("CAST({} AS integer) > 1", not_run(at));
        assert_eq!(came(&format!("(1 = 1 OR {})", call(0))), (true, None));
        assert_eq!(came(&format!("(1 = 2 AND {})", call(0))), (true, None));
        assert_eq!(came(&format!("(1 = 2 OR {} OR {})", call(3), call(4))), (false, Some(3)));
        assert_eq!(came(&format!("(CASE WHEN 1 = 2 THEN {} ELSE {} END)", call(0), call(1))), (false, Some(1)));
    }

    #[test]
    fn a_description_asks_for_no_rows() {
        let sql = "SELECT a FROM f(CAST((__rdb_kept_rows('k', CAST(')' AS text), g(1))) AS jsonb)) x, h(__rdb_kept_rows('l', 2))";
        assert!(asks(sql));
        assert_eq!(asking_for_none(sql), "SELECT a FROM f(CAST((NULL) AS jsonb)) x, h(NULL)");
        assert_eq!(asking_for_none("SELECT 1"), "SELECT 1");
    }
}

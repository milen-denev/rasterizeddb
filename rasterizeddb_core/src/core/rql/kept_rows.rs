//! The rows a PL/pgSQL function returned for each of the arguments a statement
//! calls it with, while that statement runs.
//!
//! A body is run by the session, and the statement around it by the engine:
//! where an argument reads a column, the function is run first, once for each
//! different set of arguments there is (`pgwire::set_calls`), and the
//! statement asks for the rows of its own with `__rdb_kept_rows('<key>', a, …)`.

use super::expr::Value;
use crate::core::database::Database;
use crate::pgwire::result_rest::Rest;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

/// Bytes of texts kept together, in memory or as one piece of the file.
const BLOCK: usize = 1 << 20;
/// What the texts of one call take in memory before the file is begun.
const IN_MEMORY: u64 = 64 << 20;

enum Block {
    Memory(Vec<u8>),
    /// This piece of the file.
    File(usize),
}

/// Where a text lies in [`Texts`]. `len` of a NULL: `u32::MAX`.
#[derive(Clone, Copy)]
struct Place {
    block: u32,
    len: u32,
    at: u64,
}

/// The texts of a call's answers, in memory and then in a file without a
/// name: a statement may call a function for any number of rows.
#[derive(Default)]
struct Texts {
    blocks: Vec<Block>,
    filling: Vec<u8>,
    /// `None`: nothing goes to a file, and nothing is refused.
    rest: Option<Rest>,
    /// Bytes of the blocks in memory, and of what finds the texts.
    held: u64,
    room: crate::core::large_memory::Growth,
}

impl Texts {
    fn add(&mut self, text: Option<&str>) -> Place {
        let block = self.blocks.len() as u32;
        let at = self.filling.len() as u64;
        let Some(text) = text else { return Place { block, len: u32::MAX, at } };
        self.filling.extend_from_slice(text.as_bytes());
        Place { block, len: text.len() as u32, at }
    }

    /// After an [`Self::add`] whose place takes `beside` bytes to keep.
    fn settle(&mut self, beside: u64) -> Result<(), String> {
        let Some(rest) = &self.rest else { return Ok(()) };
        self.held += beside;
        if self.filling.len() >= BLOCK {
            let block = std::mem::take(&mut self.filling);
            if self.held >= IN_MEMORY && rest.put(&block) {
                self.blocks.push(Block::File(rest.len() - 1));
            } else {
                self.held += block.len() as u64;
                self.blocks.push(Block::Memory(block));
            }
        }
        self.room.reach(self.held)
    }

    fn text(&self, place: Place) -> Result<Option<Vec<u8>>, String> {
        if place.len == u32::MAX {
            return Ok(None);
        }
        let (at, len) = (place.at as usize, place.len as usize);
        let block = match self.blocks.get(place.block as usize) {
            None => &self.filling,
            Some(Block::Memory(block)) => block,
            Some(Block::File(i)) => {
                let part = self.rest.as_ref().and_then(|rest| rest.part(*i, place.at, len));
                return part.unwrap_or_else(|| Err("a part of a temporary file is missing".to_string())).map(Some);
            }
        };
        block.get(at..at + len).map(|text| Some(text.to_vec())).ok_or_else(|| "an answer that was kept is missing".to_string())
    }
}

/// What a call gave for each set of arguments, and the error it raised for
/// others: one for whoever asks for it, and none where nobody does.
struct Given {
    texts: Texts,
    /// By the arguments ([`found_by`]).
    answers: HashMap<String, Place>,
    /// Or by row and column, of rows this many columns wide.
    rows: Vec<Place>,
    width: usize,
    errors: HashMap<String, String>,
    /// Set while the arguments are being found: those with no answer, which
    /// are NULL meanwhile.
    asked: Option<Mutex<Asked>>,
}

/// Sets of arguments, by their text, each with its place among them, and
/// the bytes they take.
#[derive(Default)]
struct Asked {
    sets: HashMap<String, (usize, Vec<Option<String>>)>,
    bytes: usize,
    /// More were asked for than are noted at a time.
    more: bool,
}

/// What the sets noted in one reading of a statement's query may take. The
/// others are asked for again in the next.
#[cfg(not(test))]
const MOST_NOTED: usize = 64 << 20;
#[cfg(test)]
const MOST_NOTED: usize = 64 << 10;

static KEPT: LazyLock<dashmap::DashMap<String, Given>> = LazyLock::new(dashmap::DashMap::new);

/// The answers of one call, forgotten when this is dropped.
pub(crate) struct Kept {
    /// What the statement asks for them by. No client can guess it: another
    /// session's rows would be read with it.
    pub(crate) key: String,
}

impl Kept {
    /// The answers by their [`arguments`], and the error the call raised for
    /// each other set.
    pub(crate) fn with_errors(answers: HashMap<String, Option<String>>, errors: HashMap<String, String>) -> Self {
        let mut texts = Texts::default();
        let answers = answers.into_iter().map(|(of, text)| (found_by(of), texts.add(text.as_deref()))).collect();
        Self::kept(Given { texts, answers, rows: Vec::new(), width: 0, errors, asked: None })
    }

    fn kept(given: Given) -> Self {
        let key = new_key();
        KEPT.insert(key.clone(), given);
        Kept { key }
    }

    /// With no answers yet: they are given with [`Kept::answer`].
    pub(crate) fn none_yet(database: &rclite::Arc<Database>) -> Self {
        Self::empty(database, 0, None)
    }

    /// [`Kept::none_yet`], where a statement that asks notes what it asks for
    /// ([`Kept::asked`]).
    pub(crate) fn asking(database: &rclite::Arc<Database>) -> Self {
        Self::empty(database, 0, Some(Mutex::default()))
    }

    /// Of rows `width` columns wide ([`Kept::add_row`]), each value asked for
    /// by the number of its row, from 1, and of its column, from 0.
    pub(crate) fn of_rows(database: &rclite::Arc<Database>, width: usize) -> Self {
        Self::empty(database, width, None)
    }

    fn empty(database: &rclite::Arc<Database>, width: usize, asked: Option<Mutex<Asked>>) -> Self {
        let texts = Texts { rest: Some(Rest::new(database)), ..Texts::default() };
        Self::kept(Given { texts, answers: HashMap::new(), rows: Vec::new(), width, errors: HashMap::new(), asked })
    }

    /// The arguments that were asked for since and have no answer, in the
    /// order they were asked for (what the function tells the client is told
    /// in that of the rows), and whether there are more than these.
    pub(crate) fn asked(&self) -> (Vec<Vec<Option<String>>>, bool) {
        let Some(given) = KEPT.get(&self.key) else { return Default::default() };
        let Some(asked) = &given.asked else { return Default::default() };
        let asked = std::mem::take(&mut *asked.lock().unwrap_or_else(|e| e.into_inner()));
        let mut sets: Vec<_> = asked.sets.into_values().collect();
        sets.sort_unstable_by_key(|(place, _)| *place);
        (sets.into_iter().map(|(_, set)| set).collect(), asked.more)
    }

    /// What the function gave for `values`.
    pub(crate) fn answer(&self, values: &[Option<String>], answer: Option<&str>) -> Result<(), String> {
        let Some(mut given) = KEPT.get_mut(&self.key) else { return Ok(()) };
        let of = found_by(arguments(values.iter().map(Option::as_deref)));
        let beside = 64 + of.len() as u64;
        let place = given.texts.add(answer);
        given.answers.insert(of, place);
        given.texts.settle(beside)
    }

    /// The next row of [`Kept::of_rows`].
    pub(crate) fn add_row<'v>(&self, values: impl Iterator<Item = Option<&'v str>>) -> Result<(), String> {
        let Some(mut given) = KEPT.get_mut(&self.key) else { return Ok(()) };
        let given = &mut *given;
        let before = given.rows.len();
        for value in values {
            given.rows.push(given.texts.add(value));
        }
        let beside = (given.rows.len() - before) * std::mem::size_of::<Place>();
        given.texts.settle(beside as u64)
    }

    /// The value of a row, as it is asked for.
    pub(crate) fn of_row(&self, row: usize, column: usize) -> Result<Option<String>, String> {
        let Some(given) = KEPT.get(&self.key) else { return Ok(None) };
        let text = given.of_row(row, column)?;
        Ok(text.map(|text| String::from_utf8_lossy(&text).into_owned()))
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

impl Given {
    fn of_row(&self, row: usize, column: usize) -> Result<Option<Vec<u8>>, String> {
        let at = row.checked_sub(1).filter(|_| column < self.width).map(|row| row * self.width + column);
        match at.and_then(|at| self.rows.get(at)) {
            Some(place) => self.texts.text(*place),
            None => Err(CHANGED.to_string()),
        }
    }
}

/// What an answer is found by: `arguments`, or where they are long their hash.
fn found_by(arguments: String) -> String {
    if arguments.len() <= 96 {
        return arguments;
    }
    // (No arguments' text begins so.)
    let mut out = String::with_capacity(65);
    out.push('#');
    for byte in crate::core::fips::sha256(arguments.as_bytes()) {
        out.push_str(&format!("{byte:02x}"));
    }
    out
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

/// The function was run for the rows there were when it was asked.
const CHANGED: &str = "40001: could not serialize access: the rows a function was called for changed while the statement ran";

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
    let value = |text: Option<Vec<u8>>| match text {
        Some(bytes) => Value::Data { bytes, db_type: crate::core::db_type::DbType::STRING },
        None => Value::Null,
    };
    if kept.width > 0 {
        let at = |i: usize| given.get(i).and_then(|at| at.as_deref()?.parse::<usize>().ok());
        return match (at(0), at(1)) {
            (Some(row), Some(column)) => kept.of_row(row, column).map(value),
            // (The columns of no row.)
            _ => Ok(Value::Null),
        };
    }
    let arguments = arguments(given.iter().map(Option::as_deref));
    if let Some(error) = kept.errors.get(&arguments) {
        return Err(error.clone());
    }
    let bytes = 96 + 2 * arguments.len();
    let of = found_by(arguments);
    match kept.answers.get(&of) {
        Some(place) => kept.texts.text(*place).map(value),
        None => match &kept.asked {
            Some(asked) => {
                let mut asked = asked.lock().unwrap_or_else(|e| e.into_inner());
                if !asked.sets.contains_key(&of) {
                    if asked.bytes < MOST_NOTED {
                        asked.bytes += bytes;
                        let place = asked.sets.len();
                        asked.sets.insert(of, (place, given.to_vec()));
                    } else {
                        asked.more = true;
                    }
                }
                Ok(Value::Null)
            }
            None => Err(CHANGED.to_string()),
        },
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
        let kept = Kept::with_errors(answers, HashMap::new());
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

    /// Past what is kept in memory the texts are read from the file, and no
    /// more sets are noted at a time than have room.
    #[tokio::test]
    async fn answers_and_rows_may_be_any_number() {
        let database = crate::replication::test_support::in_memory_database().await;
        let text = |s: &str| Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING };
        let pad = "p".repeat(1 << 20);
        let rows = Kept::of_rows(&database, 2);
        for n in 1..=70 {
            rows.add_row([Some(format!("{n}{pad}").as_str()), None].into_iter()).unwrap();
        }
        assert!(matches!(KEPT.get(&rows.key).unwrap().texts.blocks.last(), Some(Block::File(_))));
        for n in [1, 64, 70] {
            let given = find(&[text(&rows.key), text(&n.to_string()), text("0")]);
            assert!(matches!(given, Ok(Value::Data { bytes, .. }) if bytes == format!("{n}{pad}").as_bytes()), "{n}");
            assert_eq!(rows.of_row(n, 1), Ok(None));
        }
        assert!(find(&[text(&rows.key), text("71"), text("0")]).unwrap_err().starts_with("40001: "));

        let kept = Kept::asking(&database);
        let long = "a".repeat(1000);
        let mut found = std::collections::BTreeSet::new();
        let mut readings = 0;
        loop {
            for n in 0..200 {
                find(&[text(&kept.key), text(&format!("{n}{long}"))]).unwrap();
            }
            let (sets, more) = kept.asked();
            readings += 1;
            for set in sets {
                kept.answer(&set, set[0].as_deref()).unwrap();
                assert!(found.insert(set));
            }
            if !more {
                break;
            }
        }
        assert_eq!((found.len(), readings > 1), (200, true));
        let given = find(&[text(&kept.key), text(&format!("7{long}"))]);
        assert!(matches!(given, Ok(Value::Data { bytes, .. }) if bytes == format!("7{long}").as_bytes()));
    }

    #[tokio::test]
    async fn what_has_no_answer_is_noted_while_arguments_are_found() {
        let database = crate::replication::test_support::in_memory_database().await;
        let text = |s: &str| Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING };
        let mut kept = Kept::asking(&database);
        assert!(matches!(find(&[text(&kept.key), text("1")]), Ok(Value::Null)));
        assert!(matches!(find(&[text(&kept.key), text("0")]), Ok(Value::Null)));
        // In the order they were asked for.
        let (asked, more) = kept.asked();
        assert!(!more);
        assert_eq!(asked, [[Some("1".to_string())], [Some("0".to_string())]]);
        kept.answer(&asked[1], None).unwrap();
        kept.answer(&asked[0], Some("one")).unwrap();
        for n in 0..50 {
            assert!(matches!(find(&[text(&kept.key), text(&format!("n{}", n * 7 % 50))]), Ok(Value::Null)));
        }
        let places: Vec<String> = kept.asked().0.into_iter().filter_map(|mut set| set.pop().flatten()).collect();
        assert_eq!(places, (0..50).map(|n| format!("n{}", n * 7 % 50)).collect::<Vec<_>>());
        let before = kept.key.clone();
        kept.again(false);
        assert!(find(&[text(&before), text("1")]).unwrap_err().starts_with("55000: "));
        assert!(matches!(find(&[text(&kept.key), text("0")]), Ok(Value::Null)));
        assert!(matches!(find(&[text(&kept.key), text("1")]), Ok(Value::Data { bytes, .. }) if bytes == b"one"));
        assert!(kept.asked().0.is_empty());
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

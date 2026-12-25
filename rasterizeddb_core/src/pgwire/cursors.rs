//! SQL cursors: `DECLARE … CURSOR`, `FETCH`, `MOVE`, `CLOSE` and the
//! `pg_cursors` view, kept per session. A portal the extended protocol bound
//! is moved, fetched from and closed by its name too ([`fetch_portal`]).
//!
//! The query runs whole at its `DECLARE`, as the same statement would, and its
//! rows are kept: so the cursor sees the snapshot of the `DECLARE` and can go
//! backwards. Its tables are still refused a change while its block is open
//! ([`in_use`]), as in PostgreSQL. They are kept as the engine made them, and put
//! in the format a `FETCH` asks for when it asks. The first [`MOST_HELD`]
//! bytes stay in memory, what is past them goes to a file with no name in the
//! database's directory: a plain read's rows arrive in chunks
//! (`result_stream`), so a large table is not held whole.
//! A large result's order and distinct rows are made over that file
//! ([`by_file`]).

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::*;
use super::portal_rest::Suspended;
use crate::core::cancel;
use crate::core::row::row::{Column, serialized_rows};
use crate::core::sql_scan::{after_leading_comments, is_identifier_byte, skip_comment, starts_with_keyword};

// ---------------------------------------------------------------- the text

/// The order and the distinct rows of a large result.
pub(super) mod by_file;

/// How a `FETCH` or `MOVE` goes; a count of `None` is `ALL`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Way {
    Forward(Option<i64>),
    Backward(Option<i64>),
    Absolute(i64),
    Relative(i64),
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Declare<'a> {
    name: String,
    binary: bool,
    scroll: bool,
    hold: bool,
    query: &'a str,
}

#[derive(Debug, PartialEq)]
pub(super) enum Statement<'a> {
    Declare(Declare<'a>),
    Fetch { name: String, way: Way, moving: bool },
    /// `CLOSE name`, or `CLOSE ALL` (`None`).
    Close(Option<String>),
}

type Refusal = (&'static str, String);

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Word,
    Quoted,
    Number,
    Other,
    End,
}

/// The text of a statement, read a token at a time.
struct Reader<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Reader<'a> {
    fn blanks(&mut self) {
        let bytes = self.text.as_bytes();
        while self.at < bytes.len() {
            if bytes[self.at].is_ascii_whitespace() {
                self.at += 1;
            } else if let Some(end) = skip_comment(bytes, self.at) {
                self.at = end.max(self.at + 1).min(bytes.len());
            } else {
                break;
            }
        }
    }

    /// The next token and its text, not taken yet.
    fn peek(&mut self) -> (Kind, &'a str) {
        self.blanks();
        let rest = &self.text[self.at..];
        let bytes = rest.as_bytes();
        let Some(first) = bytes.first() else { return (Kind::End, "") };
        let run = |from: usize, more: &dyn Fn(u8) -> bool| from + bytes[from..].iter().take_while(|b| more(**b)).count();
        match first {
            b'"' => {
                let mut i = 1;
                while i < bytes.len() {
                    match (bytes[i], bytes.get(i + 1)) {
                        (b'"', Some(b'"')) => i += 2,
                        (b'"', _) => return (Kind::Quoted, &rest[..=i]),
                        _ => i += 1,
                    }
                }
                (Kind::Other, rest)
            }
            b'0'..=b'9' => (Kind::Number, &rest[..run(1, &|b| is_identifier_byte(b) || b == b'.')]),
            b'$' => (Kind::Other, &rest[..run(1, &is_identifier_byte)]),
            b if is_identifier_byte(*b) => (Kind::Word, &rest[..run(1, &|b| is_identifier_byte(b) || b == b'$')]),
            _ => (Kind::Other, &rest[..rest.chars().next().map_or(1, char::len_utf8)]),
        }
    }

    fn take(&mut self) -> (Kind, &'a str) {
        let token = self.peek();
        self.at += token.1.len();
        token
    }

    /// Takes the bare word `word` if it is next.
    fn word(&mut self, word: &str) -> bool {
        let (kind, text) = self.peek();
        let is = kind == Kind::Word && text.eq_ignore_ascii_case(word);
        if is {
            self.at += text.len();
        }
        is
    }

    fn unexpected<T>(&mut self) -> Result<T, Refusal> {
        Err(syntax(self.peek()))
    }

    fn expect(&mut self, word: &str) -> Result<(), Refusal> {
        if self.word(word) { Ok(()) } else { self.unexpected() }
    }

    /// A cursor's name: a bare one lowercased, a quoted one as written.
    fn name(&mut self) -> Result<String, Refusal> {
        let (kind, text) = self.peek();
        let name = match kind {
            Kind::Word => text.to_ascii_lowercase(),
            Kind::Quoted if text.len() > 2 => text[1..text.len() - 1].replace("\"\"", "\""),
            _ => return self.unexpected(),
        };
        self.at += text.len();
        Ok(name)
    }

    fn end(&mut self) -> Result<(), Refusal> {
        if self.peek().0 == Kind::End { Ok(()) } else { self.unexpected() }
    }

    /// A signed `integer`, if one is next.
    fn count(&mut self) -> Result<Option<i64>, Refusal> {
        let (kind, text) = self.peek();
        let negative = match (kind, text) {
            (Kind::Number, _) => false,
            (Kind::Other, "+" | "-") => {
                self.at += 1;
                text == "-"
            }
            _ => return Ok(None),
        };
        let (kind, text) = self.peek();
        let Some(n) = (kind == Kind::Number).then(|| text.parse::<i32>().ok()).flatten() else {
            return self.unexpected();
        };
        self.at += text.len();
        Ok(Some(if negative { -i64::from(n) } else { i64::from(n) }))
    }
}

fn syntax((kind, text): (Kind, &str)) -> Refusal {
    let message = match kind {
        Kind::End => "syntax error at end of input".to_string(),
        _ => format!("syntax error at or near \"{text}\""),
    };
    ("42601", message)
}

/// `stmt` as one of the four, `None` for any other statement. Asked of every
/// statement, so its first letter settles most.
pub(super) fn parse(stmt: &str) -> Option<Result<Statement<'_>, Refusal>> {
    let text = after_leading_comments(stmt);
    if !matches!(text.as_bytes().first()? | 0x20, b'd' | b'f' | b'm' | b'c') {
        return None;
    }
    let verb = ["DECLARE", "FETCH", "MOVE", "CLOSE"].into_iter().find(|w| starts_with_keyword(text, w))?;
    let text = text.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    let mut from = Reader { text, at: verb.len() };
    // `MOVE TENANT a TO 1` is the tenants' own.
    if verb == "MOVE" && from.word("TENANT") && from.peek().0 == Kind::Word {
        return None;
    }
    from.at = verb.len();
    Some(match verb {
        "DECLARE" => read_declare(&mut from).map(Statement::Declare),
        "CLOSE" => read_close(&mut from),
        _ => read_fetch(&mut from, verb == "MOVE"),
    })
}

fn read_close(from: &mut Reader<'_>) -> Result<Statement<'static>, Refusal> {
    let name = if from.word("ALL") { None } else { Some(from.name()?) };
    from.end()?;
    Ok(Statement::Close(name))
}

fn read_fetch(from: &mut Reader<'_>, moving: bool) -> Result<Statement<'static>, Refusal> {
    let start = from.at;
    let (kind, text) = from.peek();
    let mut way = Way::Forward(Some(1));
    if let Some(n) = from.count()? {
        way = Way::Forward(Some(n));
    } else if kind == Kind::Word {
        let word = text.to_ascii_lowercase();
        from.take();
        // `FETCH next`, with nothing after it, is of a cursor named so.
        let last = from.peek().0 == Kind::End && !matches!(word.as_str(), "from" | "in" | "all");
        match word.as_str() {
            _ if last => from.at = start,
            "next" => {}
            "prior" => way = Way::Backward(Some(1)),
            "first" => way = Way::Absolute(1),
            "last" => way = Way::Absolute(-1),
            "all" => way = Way::Forward(None),
            "absolute" | "relative" => {
                let Some(n) = from.count()? else { return from.unexpected() };
                way = if word == "absolute" { Way::Absolute(n) } else { Way::Relative(n) };
            }
            "forward" | "backward" => {
                let count = match from.count()? {
                    Some(n) => Some(n),
                    None if from.word("ALL") => None,
                    None => Some(1),
                };
                way = if word == "forward" { Way::Forward(count) } else { Way::Backward(count) };
            }
            // The name, or `FROM` before it.
            _ => from.at = start,
        }
    }
    let _ = from.word("FROM") || from.word("IN");
    let name = from.name()?;
    from.end()?;
    Ok(Statement::Fetch { name, way, moving })
}

fn read_declare<'a>(from: &mut Reader<'a>) -> Result<Declare<'a>, Refusal> {
    let name = from.name()?;
    let (mut binary, mut scroll, mut no_scroll, mut insensitive, mut asensitive) = (false, false, false, false, false);
    loop {
        if from.word("BINARY") {
            binary = true;
        } else if from.word("INSENSITIVE") {
            insensitive = true;
        } else if from.word("ASENSITIVE") {
            asensitive = true;
        } else if from.word("SCROLL") {
            scroll = true;
        } else if from.word("NO") {
            from.expect("SCROLL")?;
            no_scroll = true;
        } else {
            break;
        }
    }
    from.expect("CURSOR")?;
    let mut hold = false;
    if from.word("WITH") {
        from.expect("HOLD")?;
        hold = true;
    } else if from.word("WITHOUT") {
        from.expect("HOLD")?;
    }
    from.expect("FOR")?;
    from.blanks();
    let query = &from.text[from.at..];
    let refuse = |code: &'static str, message: &str| Err((code, message.to_string()));
    // A query, whatever stands in parentheses around it.
    while from.peek().1 == "(" {
        from.take();
    }
    let first = from.peek();
    let is_query = |(kind, text): (Kind, &str)| {
        kind == Kind::Word && ["SELECT", "VALUES", "WITH", "TABLE"].iter().any(|w| text.eq_ignore_ascii_case(w))
    };
    if !is_query(first) {
        return Err(syntax(first));
    }
    if scroll && no_scroll {
        return refuse("42P11", "cannot specify both SCROLL and NO SCROLL");
    }
    if insensitive && asensitive {
        return refuse("42P11", "cannot specify both ASENSITIVE and INSENSITIVE");
    }
    if starts_with_keyword(query, "WITH")
        && let Ok(Some((items, outer))) = crate::core::rql::cte::split_with(query)
    {
        let writes = |text: &str| {
            let text = after_leading_comments(text);
            ["INSERT", "UPDATE", "DELETE", "MERGE"].into_iter().find(|w| starts_with_keyword(text, w))
        };
        if let Some(verb) = writes(&outer) {
            return Err(syntax((Kind::Word, verb)));
        }
        if items.iter().any(|item| writes(&item.body).is_some()) {
            return refuse("0A000", "DECLARE CURSOR must not contain data-modifying statements in WITH");
        }
    }
    use crate::core::rql::join::find_keyword;
    // A comment's words are no clause's (`/* x into y */`).
    let plain = match query.contains("--") || query.contains("/*") {
        true => std::borrow::Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(query)),
        false => std::borrow::Cow::Borrowed(query),
    };
    if find_keyword(&plain, "INTO", 0).is_some() {
        return refuse("42601", "SELECT ... INTO is not allowed here");
    }
    if let Some(clause) = row_lock(&plain) {
        if hold {
            return refuse("0A000", &format!("DECLARE CURSOR WITH HOLD ... {clause} is not supported"));
        }
        if scroll {
            return refuse("0A000", &format!("DECLARE SCROLL CURSOR ... {clause} is not supported"));
        }
        if insensitive {
            return refuse("42P11", &format!("DECLARE INSENSITIVE CURSOR ... {clause} is not valid"));
        }
        // As PostgreSQL's, which cannot lock its way back.
        no_scroll = true;
    }
    Ok(Declare { name, binary, scroll: !no_scroll, hold, query })
}

/// The locking clause `query` ends in (`FOR UPDATE`), if it has one.
fn row_lock(query: &str) -> Option<&'static str> {
    use crate::core::rql::join::find_keyword;
    let mut from = 0;
    while let Some(at) = find_keyword(query, "FOR", from) {
        let mut rest = Reader { text: query, at: at + 3 };
        if rest.word("UPDATE") {
            return Some("FOR UPDATE");
        } else if rest.word("SHARE") {
            return Some("FOR SHARE");
        } else if rest.word("NO") {
            return Some("FOR NO KEY UPDATE");
        } else if rest.word("KEY") {
            return Some("FOR KEY SHARE");
        }
        from = at + 3;
    }
    None
}

/// The query of a `DECLARE`, which says what its parameters are; any other
/// statement as it is.
pub(super) fn query_of(stmt: &str) -> &str {
    match parse(stmt) {
        Some(Ok(Statement::Declare(d))) => d.query,
        _ => stmt,
    }
}

/// The cursor an `UPDATE` or `DELETE … WHERE CURRENT OF` names.
fn current_of(stmt: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let text = after_leading_comments(stmt);
    if !(starts_with_keyword(text, "UPDATE") || starts_with_keyword(text, "DELETE") || starts_with_keyword(text, "WITH")) {
        return None;
    }
    let mut rest = Reader { text, at: find_keyword(text, "WHERE", 0)? + "WHERE".len() };
    if !(rest.word("CURRENT") && rest.word("OF")) {
        return None;
    }
    rest.name().ok()
}

/// What is said of a write `WHERE CURRENT OF` that was read as one of a column
/// `current`: that no cursor has the name, or that the condition has more to
/// it. `None` where a cursor has it: the error is another.
pub(super) fn no_cursor(state: &SessionState, stmt: &str) -> Option<Refusal> {
    let name = match current_row::place(stmt) {
        Some(Err(message)) => return Some(("42601", message)),
        Some(Ok(place)) => place.cursor,
        None => current_of(stmt)?,
    };
    (!state.cursors.open.contains_key(&name)).then(|| ("34000", format!("cursor \"{name}\" does not exist")))
}

// ------------------------------------------------------------ where it goes

/// What a `FETCH` or `MOVE` does to a cursor of `n` rows: where it is left,
/// and the rows from `lo` up to `hi` (counted from 1), last first if `back`.
#[derive(Debug, PartialEq)]
struct Step {
    at: u64,
    lo: u64,
    hi: u64,
    back: bool,
}

/// PostgreSQL's `DoPortalRunFetch`. A cursor is at 0 before its first row, at
/// a row's number on it, and at `n + 1` past the last. `None`: it would have
/// to go back, and may not.
fn step(way: Way, moving: bool, at: u64, n: u64, scroll: bool) -> Option<Step> {
    let (at, n) = (at as i64, n as i64);
    let end = n + 1;
    let made = |to: i64, lo: i64, hi: i64, back: bool| Step { at: to as u64, lo: lo as u64, hi: hi.max(lo) as u64, back };
    // On one row, or past either end with none.
    let one = |to: i64| if (1..=n).contains(&to) { made(to, to, to + 1, false) } else { made(to, 1, 1, false) };
    let stay = made(at, 1, 1, false);
    let (count, back) = match way {
        Way::Absolute(0) if at == 0 => return Some(stay),
        Way::Absolute(0) => return scroll.then(|| one(0)),
        Way::Absolute(c) if c > 0 => return (scroll || c > at).then(|| one(c.min(end))),
        Way::Absolute(c) => return scroll.then(|| one((end + c).max(0))),
        Way::Relative(c) if c > 0 => return Some(one((at + c).min(end))),
        Way::Relative(c) if c < 0 => return scroll.then(|| one((at + c).max(0))),
        Way::Relative(_) => (Some(0), false),
        Way::Forward(c) => (c.map(i64::abs), c.is_some_and(|c| c < 0)),
        Way::Backward(c) => (c.map(i64::abs), !c.is_some_and(|c| c < 0)),
    };
    // None of them: the row it is on, again.
    if count == Some(0) {
        return match (1..=n).contains(&at) {
            true => (moving || scroll).then(|| one(at)),
            // (PostgreSQL asks this of a `FETCH BACKWARD 0` on no row too.)
            false => (moving || scroll || !back).then_some(stay),
        };
    }
    if !back {
        let to = count.map_or(end, |k| (at + k).min(end));
        return Some(made(to, at + 1, to.min(n) + 1, false));
    }
    if !scroll {
        return (moving && count.is_none() && at == 0).then_some(stay);
    }
    let to = count.map_or(0, |k| (at - k).max(0));
    Some(made(to, to.max(1), at, true))
}

/// Whether a step meets the error that ends a cursor's `n` rows: it goes past
/// the last of them, or counts from the end.
fn meets_the_end(way: Way, step: &Step, n: u64) -> bool {
    step.at > n || matches!(way, Way::Absolute(c) if c < 0)
}

// ---------------------------------------------------------------- the rows

/// Bytes of rows that are kept, written and read together.
const BLOCK: usize = 64 << 10;
/// Bytes of its rows a cursor holds in memory, and all cursors of a session.
const MOST_HELD: u64 = 1 << 20;
const MOST_HELD_BY_SESSION: u64 = 8 << 20;
/// Bytes taken in before the worker's other tasks have a turn.
const TURN: usize = 1 << 20;

enum Place {
    Memory(StdArc<Vec<u8>>),
    File(u64),
}

struct Block {
    /// The rows before it, and its own.
    first: u64,
    rows: u64,
    len: usize,
    place: Place,
}

/// A cursor's rows, serialized as the engine makes them.
#[derive(Default)]
struct Kept {
    fields: Vec<(String, DbType)>,
    scales: Option<Vec<u32>>,
    /// The query's `RowDescription`, whose format codes each reader sets.
    description: Vec<u8>,
    /// The values are text already, whatever type the description says.
    text: bool,
    blocks: Vec<Block>,
    count: u64,
    /// How many of the last columns are the cursor's own ([`RowsOf`]), and
    /// no reader's.
    hidden: usize,
    held: u64,
    file: Option<File>,
    on_files: Option<crate::core::temp_files::OnFiles>,
    /// Bytes written to `file`, and how many may be.
    written: u64,
    most: u64,
    /// Those bytes among its database's, on a shared server.
    on_disk: Option<OnDisk>,
    /// The block of the file read last: small fetches read it many times.
    last: Option<(usize, StdArc<Vec<u8>>)>,
    /// The error the rows end at, with its code (`row::late_error`).
    failure: Option<Refusal>,
}

impl Kept {
    fn block(&mut self, i: usize) -> Result<StdArc<Vec<u8>>, String> {
        let at = match &self.blocks[i].place {
            Place::Memory(bytes) => return Ok(bytes.clone()),
            Place::File(at) => *at,
        };
        if let Some((_, bytes)) = self.last.as_ref().filter(|(read, _)| *read == i) {
            return Ok(bytes.clone());
        }
        let mut bytes = vec![0u8; self.blocks[i].len];
        let file = self.file.as_ref().ok_or("a cursor's temporary file is missing")?;
        read_at(file, &mut bytes, at).map_err(|e| format!("could not read a temporary file: {e}"))?;
        let bytes = StdArc::new(bytes);
        self.last = Some((i, bytes.clone()));
        Ok(bytes)
    }

    /// The next rows of `lo..hi` (counted from 1), as many as lie in one
    /// block, and the bound moved past them.
    fn next(&mut self, step: &mut Step) -> Result<Vec<u8>, String> {
        if let Some(why) = cancel::tripped() {
            return Err(why.eval_error().to_string());
        }
        let row = if step.back { step.hi - 2 } else { step.lo - 1 };
        let i = self.blocks.partition_point(|b| b.first + b.rows <= row);
        let (first, rows) = self.blocks.get(i).map(|b| (b.first, b.rows)).ok_or("a cursor's rows are missing")?;
        let lo = (step.lo - 1).max(first);
        let hi = (step.hi - 1).min(first + rows);
        let bytes = self.block(i)?;
        let mut out = Vec::new();
        let mut spans: Vec<&[u8]> = Vec::new();
        for span in serialized_rows(&bytes).skip((lo - first) as usize).take((hi - lo) as usize) {
            let span = span.map_err(|e| format!("internal error: damaged result ({e})"))?;
            if step.back { spans.push(span) } else { out.extend_from_slice(span) }
        }
        spans.iter().rev().for_each(|span| out.extend_from_slice(span));
        if step.back { step.hi = lo + 1 } else { step.lo = hi + 1 }
        Ok(out)
    }

    /// The columns a reader is sent, and `rows` with no others.
    fn shown(&self, rows: Vec<u8>) -> Result<(&[(String, DbType)], Vec<u8>), String> {
        let shown = self.fields.len().saturating_sub(self.hidden);
        if self.hidden == 0 {
            return Ok((&self.fields, rows));
        }
        let mut out = Vec::with_capacity(rows.len());
        for span in serialized_rows(&rows) {
            span.and_then(|span| crate::core::row::row::extend_retyped(span, &[], shown, true, &mut out))
                .map_err(|e| format!("internal error: damaged result ({e})"))?;
        }
        Ok((&self.fields[..shown], out))
    }

    /// Row `at` (counted from 1), every column as text.
    async fn values(&mut self, at: u64) -> Result<Vec<Option<String>>, String> {
        let row = self.next(&mut Step { at, lo: at, hi: at + 1, back: false })?;
        let mut sent = std::io::Cursor::new(Vec::<u8>::new());
        send_serialized_rows(&mut sent, &self.fields, self.scales.as_deref(), &row, &[]).await.map_err(|e| e.to_string())?;
        let read = trigger_exec::decode(&sent.into_inner());
        read.rows.into_iter().next().ok_or_else(|| "a cursor's rows are missing".to_string())
    }

    /// The columns' types as they are described, where a value of one is
    /// written in other bytes than the engine's own (an `oid` in binary).
    fn told(&self, formats: &[i16]) -> Option<crate::core::rql::wire_types::Told> {
        let number = |at: usize| self.description.get(at..at + 4).and_then(|b| b.try_into().ok()).map(i32::from_be_bytes);
        let told: crate::core::rql::wire_types::Told =
            columns_at(&self.description).into_iter().map(|at| number(at + 6).zip(number(at + 12))).collect();
        written_otherwise(&told, formats.contains(&1)).then_some(told)
    }

    /// The description for a reader that asked for `formats`.
    fn described(&self, formats: &[i16]) -> Vec<u8> {
        let mut out = self.description.clone();
        for (i, at) in columns_at(&self.description).into_iter().enumerate() {
            out[at + 16..at + 18].copy_from_slice(&format_of(formats, i).to_be_bytes());
        }
        out
    }

    /// Whether `formats` asks for a binary form of a value there is only the
    /// text of.
    fn lacks(&self, formats: &[i16]) -> bool {
        self.text
            && columns_at(&self.description).into_iter().enumerate().any(|(i, at)| {
                let oid = u32::from_be_bytes([
                    self.description[at + 6],
                    self.description[at + 7],
                    self.description[at + 8],
                    self.description[at + 9],
                ]);
                // text, name, varchar, bpchar, unknown, json: the same bytes.
                format_of(formats, i) == 1 && !matches!(oid, 25 | 19 | 1043 | 1042 | 705 | 114 | 1790)
            })
    }
}

fn format_of(formats: &[i16], i: usize) -> i16 {
    match formats {
        [] => 0,
        [all] => *all,
        each => each.get(i).copied().unwrap_or(0),
    }
}

/// Where what follows each column's name starts in a `RowDescription`: the
/// table (4 bytes), the column (2), the type (4), its size (2) and modifier
/// (4), and the format (2).
fn columns_at(description: &[u8]) -> Vec<usize> {
    let mut out = Vec::new();
    let mut at = 2;
    while let Some(name) = description.get(at..).and_then(|rest| rest.iter().position(|b| *b == 0)) {
        let fixed = at + name + 1;
        if fixed + 18 > description.len() {
            break;
        }
        out.push(fixed);
        at = fixed + 18;
    }
    out
}

/// How many cursors one session of a shared server has open. PostgreSQL has
/// no number; here a cursor's rows are kept whole.
const MOST_OPEN_SHARED: usize = 100;
/// How many of a database's cursors have a file there: each is a descriptor,
/// of which the server has one number for everybody.
const MOST_FILES_SHARED: u64 = 256;

/// The files, and their bytes, the cursors of each database hold on a shared
/// server, by its id. They have no names, so no measure of a database's
/// directory sees them (`core::tenant_limits`), and one that outlives its
/// block (`WITH HOLD`) stays as long as its session: without a count one
/// customer's cursors filled the disk for all.
static ON_DISK: Mutex<BTreeMap<u64, (u64, u64)>> = Mutex::new(BTreeMap::new());

/// One cursor's part of [`ON_DISK`], given back when dropped.
struct OnDisk {
    database: u64,
    bytes: u64,
}

impl OnDisk {
    /// A place for one more file of `database`.
    fn open(database: u64) -> Result<OnDisk, String> {
        let mut all = ON_DISK.lock().unwrap_or_else(PoisonError::into_inner);
        let held = all.entry(database).or_default();
        if held.0 >= MOST_FILES_SHARED {
            return Err(format!("53400: the cursors of this database have {MOST_FILES_SHARED} temporary files open: close some"));
        }
        held.0 += 1;
        Ok(OnDisk { database, bytes: 0 })
    }

    /// Bytes the cursors of `database` hold.
    fn held(database: u64) -> u64 {
        ON_DISK.lock().unwrap_or_else(PoisonError::into_inner).get(&database).map_or(0, |held| held.1)
    }

    /// `bytes` more, of `most` for the whole database.
    fn grow(&mut self, bytes: u64, most: u64) -> Result<(), String> {
        let mut all = ON_DISK.lock().unwrap_or_else(PoisonError::into_inner);
        let held = all.entry(self.database).or_default();
        if held.1.saturating_add(bytes) > most {
            return Err(format!(
                "53400: the cursors of this database would hold more than {} MB in temporary files: close some, or read fewer rows",
                most >> 20
            ));
        }
        held.1 += bytes;
        self.bytes += bytes;
        Ok(())
    }
}

impl Drop for OnDisk {
    fn drop(&mut self) {
        let mut all = ON_DISK.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(held) = all.get_mut(&self.database) {
            held.0 = held.0.saturating_sub(1);
            held.1 = held.1.saturating_sub(self.bytes);
            if *held == (0, 0) {
                all.remove(&self.database);
            }
        }
    }
}

/// A customer's database on a shared server.
#[derive(Clone, Copy)]
struct Shared {
    database: u64,
    /// Bytes all its cursors may hold in files: its storage limit, and no
    /// more than a quarter of the disk (worked out with the first file).
    most: u64,
}

/// What the rows of the `DECLARE` running now go to.
#[derive(Default)]
struct Fill {
    /// `None` on a server of one's own, and for the operator.
    shared: Option<Shared>,
    kept: Kept,
    waiting: Vec<u8>,
    rows: u64,
    /// Bytes it may hold in memory.
    room: u64,
    dir: Option<PathBuf>,
    /// The rows are ordered before they are kept.
    runs: Option<Box<by_file::Runs>>,
}

impl Fill {
    /// Takes rows of `bytes` from `at` on, a [`TURN`] of them; where it
    /// stopped.
    fn take(&mut self, bytes: &[u8], at: usize) -> Result<usize, String> {
        let mut end = at;
        for span in serialized_rows(&bytes[at..]) {
            let span = span.map_err(|e| format!("internal error: damaged result ({e})"))?;
            match &mut self.runs {
                Some(runs) => runs.add(span)?,
                None => self.add(span)?,
            }
            end += span.len();
            if end - at >= TURN {
                return Ok(end);
            }
        }
        Ok(bytes.len())
    }

    /// Takes one row.
    fn add(&mut self, row: &[u8]) -> Result<(), String> {
        self.waiting.extend_from_slice(row);
        self.rows += 1;
        if self.waiting.len() >= BLOCK { self.put() } else { Ok(()) }
    }

    /// Puts the waiting rows where they stay.
    fn put(&mut self) -> Result<(), String> {
        if self.rows == 0 {
            return Ok(());
        }
        if let Some(why) = cancel::tripped() {
            return Err(why.eval_error().to_string());
        }
        let mut bytes = std::mem::take(&mut self.waiting);
        let rows = std::mem::take(&mut self.rows);
        let len = bytes.len();
        let kept = &mut self.kept;
        let place = if kept.file.is_none() && kept.held + len as u64 <= self.room {
            cancel::charge(len as u64).map_err(|e| e.to_string())?;
            kept.held += len as u64;
            bytes.shrink_to_fit();
            Place::Memory(StdArc::new(bytes))
        } else {
            let failed = |e: io::Error| format!("could not write to a temporary file: {e}");
            if kept.file.is_none() {
                let dir = files_in(self.dir.as_deref());
                kept.most = files_most(&dir);
                if let Some(shared) = &mut self.shared {
                    kept.on_disk = Some(OnDisk::open(shared.database)?);
                    if let Some(free) = crate::core::write_floor::available_bytes(&dir.to_string_lossy()) {
                        shared.most = shared.most.min(free.saturating_add(OnDisk::held(shared.database)) / 4);
                    }
                }
                kept.file = Some(nameless(&dir).map_err(failed)?);
                kept.on_files = Some(crate::core::temp_files::OnFiles::new(dir, self.dir.as_deref(), None));
            }
            let at = kept.written;
            if at + len as u64 > kept.most {
                return Err(format!(
                    "53400: temporary files of this statement would hold more than {} MB (RDB_COLUMNAR_TEMP_BYTES)",
                    kept.most >> 20
                ));
            }
            if let (Some(shared), Some(on_disk)) = (&self.shared, &mut kept.on_disk) {
                on_disk.grow(len as u64, shared.most)?;
            }
            if let Some(on_files) = &kept.on_files {
                on_files.grow(len as u64)?;
            }
            if let Some(file) = &kept.file {
                write_at(file, &bytes, at).map_err(failed)?;
            }
            kept.written += len as u64;
            bytes.clear();
            self.waiting = bytes;
            Place::File(at)
        };
        kept.blocks.push(Block { first: kept.count, rows, len, place });
        kept.count += rows;
        Ok(())
    }
}

tokio::task_local! {
    static FILL: StdArc<Mutex<Fill>>;
}

/// The result format of a `DECLARE`'s query: its rows are not encoded for a
/// client but handed to [`keep`]. No client's: outside a `DECLARE` it is read
/// as any other.
pub(super) const KEEP: &[i16] = &[i16::MIN + 49];

fn locked(fill: &Mutex<Fill>) -> MutexGuard<'_, Fill> {
    fill.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keeps `rows` for the `DECLARE` running now; `None` when there is none.
pub(super) async fn keep(fields: &[(String, DbType)], scales: Option<&[u32]>, rows: &[u8]) -> Option<io::Result<()>> {
    let fill = FILL.try_with(StdArc::clone).ok()?;
    let mut at = 0;
    loop {
        let taken = {
            let mut fill = locked(&fill);
            if fill.kept.fields.is_empty() {
                fill.kept.fields = fields.to_vec();
                fill.kept.scales = scales.map(<[u32]>::to_vec);
            }
            fill.take(rows, at)
        };
        match taken {
            Ok(next) if next >= rows.len() => return Some(Ok(())),
            Ok(next) => at = next,
            Err(message) => return Some(Err(io::Error::other(Refused(message)))),
        }
        tokio::task::yield_now().await;
    }
}

/// Why a `DECLARE`'s rows could not be kept, inside the error their sender
/// returns: the statement's failure, not the connection's.
#[derive(Debug)]
struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

pub(super) fn refused(e: &io::Error) -> Option<Refusal> {
    let why = e.get_ref()?.downcast_ref::<Refused>()?;
    Some((code_of(&why.0), why.0.clone()))
}

/// The SQLSTATE of `message`, a file's failure among them: `disk_full`, or
/// `io_error`.
pub(super) fn code_of(message: &str) -> &'static str {
    if !message.contains(" a temporary file: ") {
        return sqlstate_for(message);
    }
    // ENOSPC, EDQUOT, and Windows's ERROR_DISK_FULL.
    match ["(os error 28)", "(os error 122)", "(os error 112)"].iter().any(|e| message.ends_with(e)) {
        true => "53100",
        false => "58030",
    }
}

/// A `DataRow` as a serialized row of text values.
fn text_row(body: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let mut columns = crate::core::row::row::RowColumns::new();
    let mut at = 2;
    for _ in 0..u16::from_be_bytes([*body.first()?, *body.get(1)?]) {
        let len = i32::from_be_bytes(body.get(at..at + 4)?.try_into().ok()?);
        at += 4;
        let (column_type, value) = match usize::try_from(len) {
            Ok(len) => (DbType::STRING, body.get(at..at + len)?),
            Err(_) => (DbType::NULL, &body[..0]),
        };
        at += value.len();
        let mut data = crate::memory_pool::MEMORY_POOL.acquire(value.len());
        data.into_slice_mut().copy_from_slice(value);
        columns.push(Column { schema_id: 0, data, column_type });
    }
    Row { position: 0, columns, length: 0 }.extend_serialized(out);
    Some(())
}

// ---------------------------------------------------------------- the file

/// Where the files of a database kept at `dir` lie: with it, so what
/// encrypts its files at rest encrypts them; `RDB_SPILL_DIR` says otherwise.
pub(super) fn files_in(dir: Option<&Path>) -> PathBuf {
    match (std::env::var_os("RDB_SPILL_DIR"), dir) {
        (Some(given), _) => given.into(),
        (None, Some(dir)) => dir.to_path_buf(),
        (None, None) => std::env::temp_dir(),
    }
}

/// The most bytes a cursor writes, as the columnar engine's statements:
/// `RDB_COLUMNAR_TEMP_BYTES` (0: no limit), or half of what is free.
pub(super) fn files_most(dir: &Path) -> u64 {
    use crate::core::write_floor::{available_bytes, parse_size};
    match std::env::var("RDB_COLUMNAR_TEMP_BYTES").ok().and_then(|v| parse_size(&v)) {
        Some(0) => u64::MAX,
        Some(most) => most,
        None => available_bytes(&dir.to_string_lossy()).map_or(u64::MAX, |free| free / 2),
    }
}

/// A file with no name in `dir`: gone with the cursor, however that ends.
pub(super) fn nameless(dir: &Path) -> io::Result<File> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut how = std::fs::OpenOptions::new();
        if let Ok(f) = how.read(true).write(true).mode(0o600).custom_flags(libc::O_TMPFILE).open(dir) {
            return Ok(f);
        }
    }
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = dir.join(format!("rdb-spill-{}-c{}.tmp", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    let mut how = std::fs::OpenOptions::new();
    how.read(true).write(true).create_new(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // FILE_FLAG_DELETE_ON_CLOSE
        how.custom_flags(0x0400_0000);
    }
    let f = how.open(&path)?;
    #[cfg(unix)]
    std::fs::remove_file(&path)?;
    Ok(f)
}

#[cfg(unix)]
pub(super) fn write_at(f: &File, b: &[u8], at: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(f, b, at)
}

#[cfg(unix)]
pub(super) fn read_at(f: &File, b: &mut [u8], at: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, b, at)
}

#[cfg(windows)]
pub(super) fn write_at(f: &File, mut b: &[u8], mut at: u64) -> io::Result<()> {
    while !b.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_write(f, b, at)?;
        b = &b[n..];
        at += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn read_at(f: &File, mut b: &mut [u8], mut at: u64) -> io::Result<()> {
    while !b.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_read(f, b, at)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        b = &mut b[n..];
        at += n as u64;
    }
    Ok(())
}

// ------------------------------------------------------------- the session

struct Cursor {
    statement: String,
    hold: bool,
    binary: bool,
    scroll: bool,
    created: std::time::SystemTime,
    /// The transaction block it goes with; `None` once it outlives it.
    block: Option<TxId>,
    /// Its number among the session's, which a savepoint is told by.
    made: u64,
    at: u64,
    kept: Kept,
    /// A `FETCH` met its error: it is not read again.
    failed: bool,
    rows_of: RowsOf,
    /// Rows a `WHERE CURRENT OF` gave another key: what was kept of them
    /// names them no more.
    renamed: std::collections::BTreeSet<u64>,
    /// Its place among what the session keeps, where that is counted.
    _counted: Option<crate::core::kept::Kept>,
}

/// What a cursor's rows are, for `WHERE CURRENT OF`.
enum RowsOf {
    /// None is one row of a table.
    Made,
    /// Not known: the reason.
    Unknown(&'static str),
    /// Each is a row of each of these.
    Tables { tables: Vec<RowOf>, locked: bool },
}

/// Where a cursor's rows hold what names their row of a table: its key's
/// columns, or all of them where it has none.
struct RowOf {
    table: String,
    /// The columns, and their places among the rows'.
    columns: Vec<(String, usize)>,
}

/// The portals the extended protocol bound, as `pg_cursors` lists them: those
/// of the block that is open, and the one that is running. A simple query's
/// own is not listed, and the unnamed one is gone once such a query comes.
pub(super) fn portals_listed(state: &SessionState) -> Vec<Listed> {
    let block = state.transaction.as_ref().map(|t| t.id);
    let running = state.running_portal.as_deref();
    let mut out: Vec<Listed> = state
        .portals
        .iter()
        .filter(|(name, info)| {
            running == Some(name.as_str()) || (block.is_some() && info.block == block && (running.is_some() || !name.is_empty()))
        })
        .filter_map(|(name, info)| {
            Some(Listed {
                name: name.clone(),
                statement: state.statements.get(&info.stmt_name)?.sql.to_string(),
                hold: false,
                binary: false,
                scroll: false,
                created: info.bound_at.unwrap_or_else(std::time::SystemTime::now),
            })
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// The cursors of a session, by name.
#[derive(Default)]
pub(super) struct Cursors {
    open: BTreeMap<String, Cursor>,
    made: u64,
    /// How many a PL/pgSQL body opened without a name.
    unnamed: u64,
}

/// A row of `pg_cursors`.
pub(crate) struct Listed {
    pub name: String,
    pub statement: String,
    pub hold: bool,
    pub binary: bool,
    pub scroll: bool,
    pub created: std::time::SystemTime,
}

impl Cursors {
    pub(super) fn is_empty(&self) -> bool {
        self.open.is_empty()
    }

    /// Whether one is the session's own, its block having committed.
    #[cfg(feature = "sharding")]
    pub(super) fn outlives_its_block(&self) -> bool {
        self.open.values().any(|c| c.block.is_none())
    }

    pub(super) fn clear(&mut self) {
        self.open.clear();
    }

    /// Whether `name` is open.
    pub(super) fn holds(&self, name: &str) -> bool {
        self.open.contains_key(name)
    }

    /// PostgreSQL's name for the next cursor a body opens without one.
    pub(super) fn unnamed(&mut self) -> String {
        loop {
            self.unnamed += 1;
            let name = format!("<unnamed portal {}>", self.unnamed);
            if !self.holds(&name) {
                return name;
            }
        }
    }

    /// Puts `name` on its row `at`, counted from 1.
    pub(super) fn stand_at(&mut self, name: &str, at: u64) {
        if let Some(cursor) = self.open.get_mut(name) {
            cursor.at = at;
        }
    }

    /// Lets go of `name`, if there is one.
    pub(super) fn close(&mut self, name: &str) {
        self.open.remove(name);
    }

    /// Lets go of the cursors whose block has ended, `block` being the one
    /// open now.
    pub(super) fn sweep(&mut self, block: Option<TxId>) {
        self.open.retain(|_, c| c.block.is_none() || c.block == block);
    }

    /// `block` committed: its `WITH HOLD` cursors are the session's now.
    pub(super) fn committed(&mut self, block: TxId) {
        self.open.retain(|_, c| c.block != Some(block) || c.hold);
        self.open.values_mut().filter(|c| c.block == Some(block)).for_each(|c| c.block = None);
    }

    /// Whether `block` made a cursor that is to outlive it.
    #[cfg(feature = "sharding_2pc")]
    pub(super) fn holds_of(&self, block: TxId) -> bool {
        self.open.values().any(|c| c.hold && c.block == Some(block))
    }

    /// Where a savepoint set now stands among them.
    pub(super) fn mark(&self) -> u64 {
        self.made
    }

    /// Lets go of the cursors `block` made after `mark`. One moved or closed
    /// since stays so, as in PostgreSQL.
    pub(super) fn rollback_to(&mut self, block: TxId, mark: u64) {
        self.open.retain(|_, c| c.block != Some(block) || c.made <= mark);
    }

    pub(super) fn listed(&self, block: Option<TxId>) -> Vec<Listed> {
        self.open
            .iter()
            .filter(|(_, c)| c.block.is_none() || c.block == block)
            .map(|(name, c)| Listed {
                name: name.clone(),
                statement: c.statement.clone(),
                hold: c.hold,
                binary: c.binary,
                scroll: c.scroll,
                created: c.created,
            })
            .collect()
    }

    /// What a new cursor may hold in memory.
    fn room(&self) -> u64 {
        let held: u64 = self.open.values().map(|c| c.kept.held).sum();
        MOST_HELD_BY_SESSION.saturating_sub(held).min(MOST_HELD)
    }
}

/// What a `Describe` answers for a cursor statement: the `RowDescription` of
/// a `FETCH`, or `None` for `NoData`. The outer `None`: `sql` is none.
pub(super) fn describe(state: &SessionState, sql: &str, formats: &[i16]) -> Option<Result<Option<Vec<u8>>, Refusal>> {
    Some(parse(sql)?.map(|statement| match statement {
        Statement::Fetch { name, moving: false, .. } => state.cursors.open.get(&name).map(|c| c.kept.described(formats)),
        _ => None,
    }))
}

/// The `RowDescription` of the cursor `name`: PostgreSQL's cursors are
/// portals, and psycopg describes one by its name.
pub(super) fn describe_portal(state: &SessionState, name: &str) -> Option<Vec<u8>> {
    let cursor = state.cursors.open.get(name)?;
    let formats: &[i16] = if cursor.binary { &[1] } else { &[] };
    Some(cursor.kept.described(formats))
}

/// Whether the extended protocol bound a portal `name` in the block open now:
/// in PostgreSQL a cursor and a portal are one thing.
fn names_portal(state: &SessionState, name: &str) -> bool {
    !name.is_empty()
        && !state.native_capture
        && state
            .transaction
            .as_ref()
            .is_some_and(|t| state.portals.get(name).is_some_and(|p| p.block == Some(t.id)))
}

/// The columns the client was told of portal `name`'s statement.
fn portal_fields(state: &SessionState, name: &str) -> Option<statement_intern::Fields> {
    let portal = state.portals.get(name)?;
    let told = state.statements.get(&portal.stmt_name)?.described.as_ref()?;
    Some(told.fields.clone())
}

/// The columns of portal `name`'s statement: those the client was told, or,
/// of a portal that was bound and never described, those a `Describe` of it
/// would tell. That the client was told nothing stays so: what it knows is
/// what a later change of the table's shape is held against.
/// (Its future's type is named, as [`run_query`]'s is.)
pub(super) fn portal_columns<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    name: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Option<statement_intern::Fields>>> + Send + 'a>> {
    Box::pin(async move {
        if let Some(told) = portal_fields(state, name) {
            return Ok(Some(told));
        }
        let Some((stmt_name, params)) = state.portals.get(name).map(|p| (p.stmt_name.clone(), p.params.clone())) else {
            return Ok(None);
        };
        let Some(sql) = state.statements.get(&stmt_name).map(|s| s.sql.clone()) else { return Ok(None) };
        let generation = database.schema_generation.load(std::sync::atomic::Ordering::Acquire);
        let described = description_now(database, state, &stmt_name, b'P', &sql, &params, generation).await?;
        Ok(match described {
            Ok(Some((fields, true))) => Some(fields),
            _ => None,
        })
    })
}

/// Sends the `RowDescription` of `fields`, the columns of the portal `name`:
/// its rows are of the types its own statement says (`oid`, `name`), not of
/// the engine's.
pub(super) async fn send_portal_description<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: &str,
    fields: &statement_intern::Fields,
    formats: &[i16],
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let sql = state.portals.get(name).and_then(|p| state.statements.get(&p.stmt_name)).map(|s| s.sql.clone());
    let Some(sql) = sql else { return send_row_description(stream, fields, formats).await };
    // (A temporary table is described under its real name.)
    let named = temp_tables::rewrite(&state.temp_tables, &sql);
    let read = named.as_deref().unwrap_or(&sql);
    describing(database, read, state.current_tx(), send_row_description(stream, fields, formats)).await
}

/// The protocol portal that `sql` is a `FETCH` from: a `Describe` of it
/// answers with the portal's columns.
pub(super) fn portal_fetched(state: &SessionState, sql: &str) -> Option<String> {
    match parse(sql)? {
        Ok(Statement::Fetch { name, moving: false, .. })
            if !state.cursors.open.contains_key(&name) && names_portal(state, &name) =>
        {
            Some(name)
        }
        _ => None,
    }
}

/// Said of a cursor whose rows are not known to be a table's.
const NOT_READ: &str = "select from one table, its columns and simple expressions of them alone";

/// A cursor's query as it is run, and what is known of its rows.
struct Rows {
    /// The query with what names each row after its own columns.
    query: Option<String>,
    rows_of: RowsOf,
    /// How many columns that is.
    hidden: usize,
}

/// What `query` is run as, so that a row of its cursor can be written by
/// `WHERE CURRENT OF`: a row is named by its table's key, or by every value
/// it holds where there is none.
/// (Its future's type is named, as [`run_query`]'s is.)
fn rows_named<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    query: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Rows>> + Send + 'a>> {
    Box::pin(name_rows(database, state, query))
}

async fn name_rows(database: &Arc<Database>, state: &mut SessionState, query: &str) -> io::Result<Rows> {
    use crate::core::rql::views::quote_ident;
    let as_it_is = |rows_of: RowsOf| Ok(Rows { query: None, rows_of, hidden: 0 });
    let (sources, list_end, star, locked) = match current_row::shape(query) {
        current_row::Shape::Made => return as_it_is(RowsOf::Made),
        current_row::Shape::Unread => return as_it_is(RowsOf::Unknown(NOT_READ)),
        current_row::Shape::Rows { sources, list_end, star, locked } => (sources, list_end, star, locked),
    };
    let mut tables = Vec::with_capacity(sources.len());
    let mut more = String::new();
    let mut hidden = 0;
    for source in sources {
        let table = real_name(database, state, &source.table);
        let columns: Vec<String> = {
            // A view, or a `WITH` item: no table's rows.
            let Some(view) = database.schema_view(&table) else { return as_it_is(RowsOf::Made) };
            let schema = view.schema();
            crate::core::rql::triggers::key_columns(schema)
                .unwrap_or_else(|| crate::core::rql::nullable::visible_fields(&schema.fields).into_iter().map(|f| f.name).collect())
        };
        // Its key is not every reader's to see.
        if !star && !state.principal.may_administer() {
            let asked = format!("SELECT has_table_privilege({}, 'SELECT')", trigger_exec::literal(&Some(quote_ident(&table)), None));
            let may = Box::pin(trigger_exec::query_resolved(database, state, &asked)).await?;
            let may = may.ok().and_then(|found| found.rows.into_iter().flatten().next().flatten()).is_some_and(|v| v == "t" || v == "true");
            if !may {
                return as_it_is(RowsOf::Unknown("its role may not read all of the table"));
            }
        }
        if !star {
            for column in &columns {
                more.push_str(&format!(", {}.{} AS __row_{hidden}", quote_ident(&source.label), quote_ident(column)));
                hidden += 1;
            }
        }
        let first = hidden - if star { 0 } else { columns.len() };
        tables.push(RowOf { table, columns: columns.into_iter().enumerate().map(|(i, c)| (c, first + i)).collect() });
    }
    let query = (!more.is_empty()).then(|| format!("{}{more}{}", &query[..list_end], &query[list_end..]));
    Ok(Rows { query, rows_of: RowsOf::Tables { tables, locked }, hidden })
}

/// The table a statement of this session calls `name`.
fn real_name(database: &Arc<Database>, state: &SessionState, name: &str) -> String {
    let lower = name.to_ascii_lowercase();
    if let Some(table) = state.temp_tables.iter().find(|t| t.name == name || t.name == lower) {
        return table.real.clone();
    }
    if database.has_table(name) { name.to_string() } else { lower }
}

/// `stmt` with each `WHERE CURRENT OF` a cursor as a condition on the row the
/// cursor is on, or why it is refused. `None`: there is none. Asked only of a
/// session that has a cursor. (Its future's type is named, as
/// [`run_query`]'s is.)
pub(super) fn with_current_rows<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    stmt: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<Option<String>, Refusal>>> + Send + 'a>> {
    Box::pin(name_current_rows(database, state, stmt))
}

async fn name_current_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
) -> io::Result<Result<Option<String>, Refusal>> {
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(Ok(None));
    }
    let mut text: Option<String> = None;
    loop {
        let place = match current_row::place(text.as_deref().unwrap_or(stmt)) {
            None => break,
            Some(Ok(place)) => place,
            Some(Err(message)) => return Ok(Err(("42601", message))),
        };
        let condition = match Box::pin(current_condition(database, state, &place)).await? {
            Ok(condition) => condition,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let mut next = text.take().unwrap_or_else(|| stmt.to_string());
        next.replace_range(place.span, &format!("WHERE {condition}"));
        text = Some(next);
    }
    if text.is_some() {
        // The text the statement was prepared with is not what runs.
        crate::core::rql::prepared::note_rewritten();
        if let Some(capture) = state.write_capture.as_mut() {
            capture.hand_off(None);
        }
    }
    Ok(Ok(text))
}

/// The condition that finds the row `place`'s cursor is on.
async fn current_condition(
    database: &Arc<Database>,
    state: &mut SessionState,
    place: &current_row::Place,
) -> io::Result<Result<String, Refusal>> {
    use crate::core::rql::views::quote_ident;
    let name = place.cursor.as_str();
    state.cursors.sweep(state.transaction.as_ref().map(|t| t.id));
    let table = real_name(database, state, &place.table);
    // PostgreSQL has it so too, whatever the cursor reads.
    if database.views.contains(&table) {
        return Ok(Err(("0A000", "WHERE CURRENT OF on a view is not implemented".to_string())));
    }
    let above = crate::core::rql::declared_partitions::parent_of(database, &table, state.current_tx()).await.ok().flatten();
    let not_supported = |why: &str| Ok(Err(("0A000", format!("WHERE CURRENT OF is not supported for cursor \"{name}\": {why}"))));
    let portal = names_portal(state, name);
    let Some(cursor) = state.cursors.open.get_mut(name) else {
        if portal {
            return not_supported("it was not made by DECLARE");
        }
        return Ok(Err(("34000", format!("cursor \"{name}\" does not exist"))));
    };
    if cursor.block.is_none() {
        return Ok(Err(("24000", format!("cursor \"{name}\" is held from a previous transaction"))));
    }
    let not_of_it = format!("cursor \"{name}\" is not a simply updatable scan of table \"{}\"", place.table);
    let columns = match &cursor.rows_of {
        RowsOf::Made => return Ok(Err(("24000", not_of_it))),
        RowsOf::Unknown(why) => return not_supported(why),
        RowsOf::Tables { tables, locked } => {
            let mut of = tables.iter().filter(|t| t.table == table || above.as_ref().is_some_and(|above| t.table == *above));
            match (of.next(), of.next()) {
                (Some(row), None) => row.columns.clone(),
                (Some(_), Some(_)) => {
                    let message = format!("cursor \"{name}\" has multiple FOR UPDATE/SHARE references to table \"{}\"", place.table);
                    return Ok(Err(("24000", message)));
                }
                (None, _) if *locked => {
                    let message = format!("cursor \"{name}\" does not have a FOR UPDATE/SHARE reference to table \"{}\"", place.table);
                    return Ok(Err(("24000", message)));
                }
                (None, _) => return Ok(Err(("24000", not_of_it))),
            }
        }
    };
    if cursor.at == 0 || cursor.at > cursor.kept.count {
        return Ok(Err(("24000", format!("cursor \"{name}\" is not positioned on a row"))));
    }
    if cursor.renamed.contains(&cursor.at) {
        return not_supported("its row was given another key since it was read");
    }
    let values = match cursor.kept.values(cursor.at).await {
        Ok(values) => values,
        Err(message) => return Ok(Err((code_of(&message), message))),
    };
    let at = cursor.at;
    let row: trigger_exec::Values =
        columns.iter().map(|(column, i)| (column.clone(), values.get(*i).cloned().flatten())).collect();
    let (schema, fields) = {
        let Some(view) = database.schema_view(&table) else { return Ok(Err(("24000", not_of_it))) };
        let schema = view.schema().clone();
        let fields = crate::core::rql::nullable::visible_fields(&schema.fields);
        (schema, fields)
    };
    // As the row was read: by the key of the table the cursor reads, which a
    // partition of it has too.
    let keyed = crate::core::rql::triggers::key_columns(&schema);
    if let Some(key) = &keyed
        && !key.iter().all(|k| row.iter().any(|(c, _)| c.eq_ignore_ascii_case(k)))
    {
        return not_supported("the table's key is not its partitioned table's");
    }
    if keyed.is_none() {
        // Named by its values, it has to be the one row that holds them, of
        // those its role sees.
        let count = format!("SELECT count(*) FROM {} WHERE {}", quote_ident(&table), trigger_exec::key_match(&schema, &fields, &row));
        let found = match Box::pin(trigger_exec::query_resolved_as_caller(database, state, &count, &[])).await? {
            Ok(found) => found.rows.into_iter().flatten().next().flatten().unwrap_or_default(),
            Err(e) => return Ok(Err((sqlstate_for(&e), e))),
        };
        match found.as_str() {
            "1" => {}
            "0" => return not_supported("the table has no primary key, and no row holds the values it read any more"),
            _ => return not_supported("the table has no primary key, and several rows hold the values of the one it is on"),
        }
    }
    let renames = match &keyed {
        Some(key) => place.assigned.iter().any(|a| key.iter().any(|k| k.eq_ignore_ascii_case(a))),
        None => !place.assigned.is_empty(),
    };
    if renames && let Some(cursor) = state.cursors.open.get_mut(name) {
        cursor.renamed.insert(at);
    }
    // Beside another table its columns are told apart by its name.
    let qualifier = if place.joined { format!("{}.", quote_ident(&place.label)) } else { String::new() };
    Ok(Ok(trigger_exec::key_match_as(&schema, &fields, &row, &qualifier)))
}

/// A statement that changes tables beside open cursors, for [`in_use`].
pub(super) struct TableChange {
    /// As PostgreSQL names it in the refusal.
    what: &'static str,
    tables: Vec<String>,
    /// The queries of the block's cursors.
    queries: Vec<String>,
    /// The session's temporary tables: their real names, as `tables` and
    /// `queries` have them, and those they are called by.
    temporary: Vec<(String, String)>,
    tx: Option<TxId>,
}

/// What `stmt` changes, if it drops, truncates or alters a table or makes an
/// index while the block has a cursor. Asked only of a session that has one.
pub(super) fn table_change(state: &SessionState, stmt: &str) -> Option<TableChange> {
    use crate::core::rql::lock_set::{Tok, is_kw, relation_span_at, statement_lock_set, tokens_spanned};
    let text = after_leading_comments(stmt);
    if !["DROP", "TRUNCATE", "ALTER", "CREATE"].iter().any(|w| starts_with_keyword(text, w)) {
        return None;
    }
    let block = state.transaction.as_ref().filter(|t| !t.failed)?.id;
    let (toks, _) = tokens_spanned(text);
    let word = |at: usize, kw: &str| toks.get(at).is_some_and(|t| is_kw(t, kw));
    let what = if word(0, "TRUNCATE") {
        "TRUNCATE"
    } else if word(0, "DROP") && word(1, "TABLE") {
        "DROP TABLE"
    } else if word(0, "CREATE") && (word(1, "INDEX") || word(1, "UNIQUE")) {
        "CREATE INDEX"
    } else if word(0, "ALTER") && word(1, "TABLE") {
        // A name is changed under a cursor, as in PostgreSQL.
        let at = if word(2, "IF") { 4 } else { 2 };
        let (_, _, next) = relation_span_at(&toks, at)?;
        let next = if toks.get(next) == Some(&Tok::Punct('*')) { next + 1 } else { next };
        if word(next, "RENAME") || (word(next, "SET") && word(next + 1, "SCHEMA")) {
            return None;
        }
        "ALTER TABLE"
    } else {
        return None;
    };
    let tables = if what == "TRUNCATE" {
        let mut tables = Vec::new();
        let mut at = if word(1, "TABLE") { 2 } else { 1 };
        while let Some((name, _, next)) = relation_span_at(&toks, at) {
            tables.push(name);
            let next = if toks.get(next) == Some(&Tok::Punct('*')) { next + 1 } else { next };
            if toks.get(next) != Some(&Tok::Punct(',')) {
                break;
            }
            at = next + 1;
        }
        tables
    } else {
        statement_lock_set(text).into_iter().map(|(name, _)| name).collect()
    };
    let queries: Vec<String> = state
        .cursors
        .open
        .values()
        .filter(|c| c.block == Some(block))
        .map(|c| {
            let query = query_of(&c.statement);
            temp_tables::rewrite(&state.temp_tables, query).unwrap_or_else(|| query.to_string())
        })
        .collect();
    if tables.is_empty() || queries.is_empty() {
        return None;
    }
    let temporary = state.temp_tables.iter().map(|t| (t.real.clone(), t.name.clone())).collect();
    Some(TableChange { what, tables, queries, temporary, tx: state.current_tx() })
}

/// Why `change` is refused: a cursor's query reads one of its tables, itself
/// through a view or as a partition.
pub(super) async fn in_use(database: &Arc<Database>, change: TableChange) -> Option<Refusal> {
    use crate::core::rql::lock_set::{cte_at, cte_items, relation_references, tokens_spanned};
    let mut read: Vec<String> = Vec::new();
    for query in &change.queries {
        let (toks, spans) = tokens_spanned(query);
        let ctes = cte_items(&toks);
        for relation in relation_references(query) {
            // A `WITH` item of that name is no table.
            let at = spans.iter().position(|s| s.start >= relation.span.start).unwrap_or(0);
            if cte_at(&ctes, &relation.name, at).is_none() && !read.contains(&relation.name) {
                read.push(relation.name);
            }
        }
    }
    // A view reads what its query does; `read` grows as they are followed.
    let mut at = 0;
    while at < read.len() {
        let name = read[at].clone();
        at += 1;
        if database.has_table(&name) {
            // A partitioned table's rows are its partitions'.
            let partitions = crate::core::rql::declared_partitions::partition_names(database, &name, change.tx).await;
            for partition in partitions.unwrap_or_default() {
                if !read.contains(&partition) {
                    read.push(partition);
                }
            }
            continue;
        }
        if let Ok(Some(view)) = crate::core::rql::views::lookup(database, &name, change.tx).await {
            for dep in view.deps {
                if !read.contains(&dep) {
                    read.push(dep);
                }
            }
        }
    }
    let table = change.tables.iter().find(|t| read.iter().any(|r| r == *t || (r.eq_ignore_ascii_case(t) && !database.has_table(r))))?;
    let table = change.temporary.iter().find(|(real, _)| real == table).map_or(table, |(_, name)| name);
    Some(("55006", format!("cannot {} \"{table}\" because it is being used by active queries in this session", change.what)))
}

/// Runs a cursor statement.
pub(super) async fn run<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    parsed: Result<Statement<'_>, Refusal>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // A prepared statement's text path is watched for a parse to run it from:
    // the query's is not the statement's.
    crate::core::rql::prepared::note_rewritten();
    let parsed = match parsed {
        Ok(parsed) => parsed,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        let message = "current transaction is aborted, commands ignored until end of transaction block";
        return fail_statement(state, stream, "25P02", message).await;
    }
    state.cursors.sweep(state.transaction.as_ref().map(|t| t.id));
    match parsed {
        Statement::Declare(what) => {
            let mut by_file = true;
            declare(database, state, stream, stmt, what.clone(), &mut by_file).await?;
            if !by_file {
                Box::pin(declare(database, state, stream, stmt, what, &mut by_file)).await?;
            }
            Ok(())
        }
        Statement::Fetch { name, way, moving }
            if !state.cursors.open.contains_key(&name) && names_portal(state, &name) =>
        {
            fetch_portal(database, state, stream, name, way, moving, result_formats, omit_description).await
        }
        Statement::Fetch { name, way, moving } => {
            fetch(state, stream, name, way, moving, result_formats, omit_description).await
        }
        Statement::Close(None) => {
            state.close_portals();
            send_command_complete(stream, "CLOSE CURSOR ALL").await
        }
        Statement::Close(Some(name)) => {
            let portal = names_portal(state, &name);
            if state.cursors.open.remove(&name).is_none() && !(portal && state.portals.remove(&name).is_some()) {
                return fail_statement(state, stream, "34000", &format!("cursor \"{name}\" does not exist")).await;
            }
            send_command_complete(stream, "CLOSE CURSOR").await
        }
    }
}

/// `message` with its code where it is the fault of a row (a division by
/// zero, a text that is no number, a subquery of two rows): PostgreSQL makes
/// a cursor's rows when they are fetched, and reports it then.
pub(super) fn may_wait(code: &str, message: &str) -> Option<Refusal> {
    if !(code.starts_with("22") || code == "21000") || cancel::tripped().is_some() {
        return None;
    }
    let own = sqlstate_for(message);
    (own == code).then(|| (own, message.to_string()))
}

/// Whether `message` may be the fault of a row `query` reads. PostgreSQL
/// computes what no row is needed for (`1/0`, `'x'::int`) at the `DECLARE`.
fn of_a_row(query: &str, message: &str) -> bool {
    if !crate::core::sql_scan::contains_ignore_ascii_case(query, b"from") {
        return false;
    }
    // A constant of the query is named as it is written there.
    if let Some(value) = message.split_once(": \"").and_then(|(_, rest)| rest.strip_suffix('"'))
        && query.contains(&format!("'{}'", value.replace('\'', "''")))
    {
        return false;
    }
    !divides_a_constant_by_zero(query)
}

/// Whether `1 / 0` or `1 % 0` is written in `query`.
fn divides_a_constant_by_zero(query: &str) -> bool {
    if !query.contains(['/', '%']) {
        return false;
    }
    let mut from = Reader { text: query, at: 0 };
    let zero = |text: &str| text.bytes().all(|b| matches!(b, b'0' | b'.'));
    let mut operand = false;
    loop {
        let (kind, text) = from.take();
        match kind {
            Kind::End => return false,
            // (Not of `v * 1 / 0`, whose left side is a row's.)
            Kind::Number if !operand => {
                let at = from.at;
                if matches!(from.take().1, "/" | "%") && matches!(from.take(), (Kind::Number, by) if zero(by)) {
                    return true;
                }
                from.at = at;
            }
            _ => {}
        }
        operand = matches!(text, "*" | "/" | "%" | "^");
    }
}

/// The columns of a cursor over `query`, and their `RowDescription`, without
/// a run of it; `None` when they are not known.
async fn columns_alone(database: &Arc<Database>, query: &str, tx: Option<TxId>) -> Option<(Vec<(String, DbType)>, Vec<u8>)> {
    let Ok(Some((fields, true))) = describe_query(database, query).await else { return None };
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let sent = internal_run_passed_on(describing(database, query, tx, send_row_description(&mut sink, &fields, &[]))).await;
    let said = sink.into_inner();
    (sent.is_ok() && !fields.is_empty() && said.first() == Some(&b'T')).then(|| (fields, said[5..].to_vec()))
}

/// Runs a cursor's query, its rows to [`FILL`]. Its future's type is named:
/// a statement running a statement is a circle the compiler otherwise walks
/// in the connection's type until its limit (E0275).
fn run_query<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    sink: &'a mut std::io::Cursor<Vec<u8>>,
    query: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'a>> {
    Box::pin(run_statement(database, state, sink, query, KEEP, false, None))
}

/// Opens the cursor `what` says. `may` says whether its rows may be ordered
/// over their file ([`by_file`]); set to `false`, nothing was answered: it is
/// to be asked again so.
async fn declare<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    what: Declare<'_>,
    may: &mut bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let block = state.transaction.as_ref().map(|t| t.id);
    if block.is_none() && !what.hold {
        return fail_statement(state, stream, "25P01", "DECLARE CURSOR can only be used in transaction blocks").await;
    }
    if state.cursors.open.contains_key(&what.name) || names_portal(state, &what.name) {
        return fail_statement(state, stream, "42P03", &format!("cursor \"{}\" already exists", what.name)).await;
    }
    let shared = (crate::core::policy_hooks::installed() && !state.principal.may_administer()).then(|| Shared {
        database: database.id,
        most: crate::core::policy_hooks::tenancy().limits(&database.name).max_bytes.unwrap_or(u64::MAX),
    });
    if shared.is_some() && state.cursors.open.len() >= MOST_OPEN_SHARED {
        let message = format!("a session may have {MOST_OPEN_SHARED} cursors open on this server: close some");
        return fail_statement(state, stream, "53400", &message).await;
    }
    // The statement's text passed this as a `DECLARE`, which it does not read.
    if let Err(e) = crate::core::column_crypto::guard(database, what.query) {
        let code = sqlstate_for(&e);
        return fail_statement(state, stream, code, without_code(&e, code)).await;
    }

    let Rows { query, mut rows_of, hidden } = rows_named(database, state, what.query).await?;
    let ordered = match *may {
        true => Box::pin(by_file::plan(database, state, query.as_deref().unwrap_or(what.query), hidden)).await,
        false => None,
    };
    let mut fill = Fill {
        room: state.cursors.room(),
        dir: database.location.as_ref().map(PathBuf::from),
        shared,
        ..Fill::default()
    };
    fill.runs = ordered.as_ref().map(|plan| Box::new(by_file::Runs::new(plan, &fill)));
    let fill = StdArc::new(Mutex::new(fill));
    // An error's position is found in the query, and counted from the start
    // of the whole.
    let (whole, base) = (std::mem::take(&mut state.error_text), state.error_base);
    let query_at = whole.find(what.query);
    state.error_text = query_at.map_or_else(|| what.query.to_string(), |at| whole[at..].to_string());
    state.error_base = base.zip(query_at).map(|(base, at)| base + whole[..at].chars().count());
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    // Its rows are the client's.
    let query = ordered.as_ref().map(|plan| plan.query.as_str()).or(query.as_deref()).unwrap_or(what.query);
    // An error at a row waits for the `FETCH`, but for a cursor that is kept
    // past its block, and where a function may have written before it: that
    // is undone with the block alone.
    let waits = !what.hold
        && (!crate::core::rql::functions::has_functions(database)
            || crate::core::rql::views::names_no_view(database, what.query)
                && !crate::core::rql::functions::may_call_a_routine(database, what.query).await);
    let with_blanks = crate::core::rql::char_blanks::of_query(database, query, &|name| {
        state.temp_tables.iter().find(|t| t.name == name).map(|t| t.real.clone())
    });
    let query = with_blanks.as_deref().unwrap_or(query);
    state.cursor_failure = waits.then_some(None);
    let (ran, late) = FILL
        .scope(
            fill.clone(),
            internal_run_passed_on(crate::core::row::late_error::watching(run_query(database, state, &mut sink, query))),
        )
        .await;
    let early = std::mem::take(&mut state.cursor_failure).flatten();
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.error_text = whole;
    state.error_base = base;
    if let Err(e) = ran {
        return match refused(&e) {
            Some((code, message)) => fail_statement(state, stream, code, &message).await,
            None => Err(e),
        };
    }

    // The query as it is written may give rows before the one that fails.
    if ordered.is_some() && (early.is_some() || late.is_some()) {
        state.statement_failed = false;
        *may = false;
        return Ok(());
    }
    if let Some((code, message)) = early {
        state.statement_failed = false;
        let columns = match of_a_row(what.query, &message) {
            true => {
                // (A temporary table is described under its real name.)
                let named = temp_tables::rewrite(&state.temp_tables, what.query);
                Box::pin(columns_alone(database, named.as_deref().unwrap_or(what.query), state.current_tx())).await
            }
            false => None,
        };
        let Some((fields, description)) = columns else {
            return fail_statement(state, stream, code, &message).await;
        };
        let kept = Kept { fields, description, failure: Some((code, message)), ..Kept::default() };
        if let Err(full) = open(state, stmt, what, block, kept, rows_of) {
            return fail_statement(state, stream, crate::core::kept::Full::SQLSTATE, full.message()).await;
        }
        return send_command_complete(stream, "DECLARE CURSOR").await;
    }

    let failure = late.map(|message| (sqlstate_in(&message, what.query), message));
    // Its rows outlive the block, which an error at one of them must fail.
    if let Some((code, message)) = failure.as_ref().filter(|(_, message)| what.hold || !of_a_row(what.query, message)) {
        return fail_statement(state, stream, code, message).await;
    }

    // What the query said: its notices and its error are the client's.
    let said = sink.into_inner();
    // Rows sent as text have no values to order by.
    if ordered.is_some() && !state.statement_failed && messages(&said).any(|(tag, _)| tag == b'D') {
        *may = false;
        return Ok(());
    }
    let mut description = None;
    let mut texts: Vec<&[u8]> = Vec::new();
    let mut failed = false;
    let mut at = 0;
    while let Some(&[a, b, c, d]) = said.get(at + 1..at + 5) {
        let end = at + 1 + (u32::from_be_bytes([a, b, c, d]) as usize).max(4);
        let body = said.get(at + 5..end).unwrap_or(&[]);
        match said[at] {
            b'N' => send_message(stream, b'N', body).await?,
            b'E' => {
                failed = true;
                send_message(stream, b'E', &error_for_client(body)).await?;
                stream.flush().await?;
            }
            b'T' => description = Some(body.to_vec()),
            b'D' => texts.push(body),
            _ => {}
        }
        at = end;
    }
    if failed || state.statement_failed {
        if !failed {
            let message = state.statement_error.clone().unwrap_or_else(|| "the query failed".to_string());
            return fail_statement(state, stream, sqlstate_for(&message), &message).await;
        }
        return Ok(());
    }
    let Some(description) = description else {
        return fail_statement(state, stream, "0A000", "the result of this statement cannot be read through a cursor").await;
    };

    let runs = locked(&fill).runs.take();
    if let Some(runs) = runs {
        let mut into = std::mem::take(&mut *locked(&fill));
        if let Err(message) = Box::pin(runs.finish(&mut into)).await {
            return fail_statement(state, stream, code_of(&message), &message).await;
        }
        *locked(&fill) = into;
    }
    let kept = {
        let mut fill = locked(&fill);
        let texts_kept = keep_texts(&mut fill, &texts, said.len(), columns_at(&description).len());
        texts_kept.and_then(|()| fill.put()).map(|()| std::mem::take(&mut fill.kept))
    };
    let mut kept = match kept {
        Ok(kept) => kept,
        Err(message) => return fail_statement(state, stream, code_of(&message), &message).await,
    };
    kept.description = description;
    kept.failure = failure;
    let own = hidden + ordered.as_ref().map_or(0, |plan| plan.added);
    if own > 0 {
        let columns = columns_at(&kept.description);
        let shown = columns.len().saturating_sub(own);
        // (Past the format, the last of what follows a column's name.)
        kept.description.truncate(shown.checked_sub(1).map_or(2, |last| columns[last] + 18));
        kept.description[..2].copy_from_slice(&(shown as u16).to_be_bytes());
        kept.hidden = own;
    }
    // The columns a `*` gave are found by name.
    if let RowsOf::Tables { tables, .. } = &mut rows_of
        && kept.count > 0
    {
        let shown = kept.fields.len().saturating_sub(own);
        for (column, at) in tables.iter_mut().flat_map(|t| &mut t.columns) {
            *at = match hidden {
                0 => kept.fields.iter().position(|(name, _)| name == column).unwrap_or(usize::MAX),
                _ => shown + *at,
            };
        }
        if tables.iter().flat_map(|t| &t.columns).any(|(_, at)| *at >= kept.fields.len()) {
            rows_of = RowsOf::Unknown(NOT_READ);
        }
    }
    if let Err(full) = open(state, stmt, what, block, kept, rows_of) {
        return fail_statement(state, stream, crate::core::kept::Full::SQLSTATE, full.message()).await;
    }
    send_command_complete(stream, "DECLARE CURSOR").await
}

/// Opens the cursor `what` says, over the rows `kept`; or why the session may
/// not keep them.
fn open(state: &mut SessionState, stmt: &str, what: Declare<'_>, block: Option<TxId>, kept: Kept, rows_of: RowsOf) -> Result<(), crate::core::kept::Full> {
    // Bounded for the session by `Cursors::room`, so in its database's total
    // alone.
    let counted = state.kept.keep(&state.database_name, kept.held + stmt.len() as u64, false)?;
    state.cursors.made += 1;
    let cursor = Cursor {
        statement: stmt.trim_end_matches(|c: char| c == ';' || c.is_whitespace()).to_string(),
        hold: what.hold,
        binary: what.binary,
        scroll: what.scroll,
        created: std::time::SystemTime::now(),
        block,
        made: state.cursors.made,
        at: 0,
        kept,
        failed: false,
        rows_of,
        renamed: Default::default(),
        _counted: counted,
    };
    state.cursors.open.insert(what.name, cursor);
    Ok(())
}

/// Keeps the rows a session's own answer (`SELECT version()`, `SHOW`) sent as
/// text, `size` bytes of messages.
fn keep_texts(fill: &mut Fill, texts: &[&[u8]], size: usize, columns: usize) -> Result<(), String> {
    if texts.is_empty() {
        return Ok(());
    }
    if fill.kept.count + fill.rows > 0 {
        return Err("internal error: the query answered in two ways".to_string());
    }
    cancel::charge(size as u64).map_err(|e| e.to_string())?;
    fill.kept.text = true;
    fill.kept.fields = vec![(String::new(), DbType::STRING); columns];
    fill.kept.scales = None;
    for body in texts {
        text_row(body, &mut fill.waiting).ok_or("internal error: a row of the query could not be read")?;
        fill.rows += 1;
        if fill.waiting.len() >= BLOCK {
            fill.put()?;
        }
    }
    Ok(())
}

/// An `ErrorResponse` written for the server's own use, whose message leads
/// with its code, as a client is sent it.
fn error_for_client(body: &[u8]) -> Vec<u8> {
    let fields = || body.split(|b| *b == 0).filter(|f| !f.is_empty());
    let code = fields().find(|f| f[0] == b'C').map(|f| String::from_utf8_lossy(&f[1..]).into_owned()).unwrap_or_default();
    let mut out = Vec::with_capacity(body.len());
    for field in fields() {
        out.push(field[0]);
        match (field[0], std::str::from_utf8(&field[1..])) {
            (b'M', Ok(message)) => out.extend_from_slice(without_code(message, &code).as_bytes()),
            _ => out.extend_from_slice(&field[1..]),
        }
        out.push(0);
    }
    out.push(0);
    out
}

/// Why a `FETCH` stopped.
enum Stopped {
    Said(&'static str, String),
    /// The connection failed.
    Io(io::Error),
}

impl From<String> for Stopped {
    fn from(message: String) -> Self {
        Stopped::Said(code_of(&message), message)
    }
}

#[allow(clippy::too_many_arguments)]
async fn fetch<S>(
    state: &mut SessionState,
    stream: &mut S,
    name: String,
    way: Way,
    moving: bool,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Taken from the session while it is read, and put back below.
    let Some(mut cursor) = state.cursors.open.remove(&name) else {
        return fail_statement(state, stream, "34000", &format!("cursor \"{name}\" does not exist")).await;
    };
    // (Rows kept as text go as a session's own answer does, typed by their
    // description.)
    let native = state.native_capture && !cursor.kept.text;
    let mut answer = None;
    // A `BINARY` cursor's rows are binary to a client that could not say which
    // it wants.
    let formats: &[i16] = if cursor.binary && !omit_description && !state.native_capture { &[1] } else { result_formats };
    let went = step(way, moving, cursor.at, cursor.kept.count, cursor.scroll);
    let failure = went
        .as_ref()
        .filter(|step| meets_the_end(way, step, cursor.kept.count))
        .and_then(|_| cursor.kept.failure.clone());
    let ran = match went {
        _ if cursor.failed => Err(Stopped::Said("55000", format!("portal \"{name}\" cannot be run"))),
        // None of the rows on the way there, as in PostgreSQL.
        _ if failure.is_some() => {
            cursor.failed = true;
            let (code, message) = failure.unwrap_or_default();
            Err(Stopped::Said(code, message))
        }
        None => Err(Stopped::Said("55000", "cursor can only scan forward".to_string())),
        Some(step) if moving => Ok((step.at, step.hi - step.lo)),
        Some(_) if cursor.kept.lacks(formats) => Err(Stopped::Said(
            "0A000",
            "this cursor's values are kept as text: fetch them in the text format".to_string(),
        )),
        Some(step) => {
            let reached = (step.at, step.hi - step.lo);
            let sent = if native {
                gather(&mut cursor.kept, step).map(|rows| answer = Some(rows)).map_err(Stopped::from)
            } else {
                send(&mut cursor.kept, stream, step, formats, omit_description).await
            };
            sent.map(|()| reached)
        }
    };
    if let Ok((at, _)) = &ran {
        cursor.at = *at;
    }
    state.cursors.open.insert(name, cursor);
    match ran {
        Ok((_, rows)) => {
            if answer.is_some() {
                state.native_result = answer;
            }
            send_command_complete(stream, &format!("{} {rows}", if moving { "MOVE" } else { "FETCH" })).await
        }
        Err(Stopped::Said(code, message)) => fail_statement(state, stream, code, &message).await,
        Err(Stopped::Io(e)) => Err(e),
    }
}

/// Each message of `bytes`: its tag, and where it starts and ends.
fn messages(bytes: &[u8]) -> impl Iterator<Item = (u8, std::ops::Range<usize>)> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let &[tag, a, b, c, d] = bytes.get(at..at + 5)? else { return None };
        let from = at;
        at = (at + 1 + (u32::from_be_bytes([a, b, c, d]) as usize).max(4)).min(bytes.len());
        Some((tag, from..at))
    })
}

/// Runs the portal `payload` names, its future's type named as
/// [`run_query`]'s is.
fn run_portal<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    sink: &'a mut std::io::Cursor<Vec<u8>>,
    payload: &'a [u8],
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'a>> {
    Box::pin(handle_execute(database, state, sink, payload))
}

/// `FETCH` or `MOVE` of a portal the extended protocol bound (asyncpg's
/// `cursor.forward()`): over the messages its `Execute`s have left, forward
/// only, as PostgreSQL's go. One that has not run yet runs now.
#[allow(clippy::too_many_arguments)]
async fn fetch_portal<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: String,
    way: Way,
    moving: bool,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // (A `MOVE` sends no row, so asks for no column.)
    let fields = if moving { None } else { portal_columns(database, state, &name).await? };
    if !moving {
        let bound = state.portals.get(&name).map(|p| p.result_formats.clone()).unwrap_or_default();
        let columns = fields.as_ref().map_or(0, |f| f.len());
        if columns == 0 || (0..columns).any(|i| format_of(&bound, i) != format_of(result_formats, i)) {
            let message = "FETCH cannot give this portal's rows in another format than it was bound with: read it with Execute";
            return fail_statement(state, stream, "0A000", message).await;
        }
    }
    let unread = state.portals.get(&name).is_some_and(|p| p.suspended.is_none() && !p.spent);
    if unread {
        let mut payload = name.clone().into_bytes();
        payload.extend_from_slice(&[0; 5]);
        let error_text = std::mem::take(&mut state.error_text);
        let mut sink = std::io::Cursor::new(Vec::<u8>::new());
        state.hold_portal = true;
        let ran = internal_run_passed_on(run_portal(database, state, &mut sink, &payload)).await;
        state.hold_portal = false;
        state.error_text = error_text;
        ran?;
        if state.statement_failed {
            // Its error was written for the portal's reply: it is this one's.
            let said = sink.into_inner();
            for (_, message) in messages(&said).filter(|(tag, _)| matches!(tag, b'N' | b'E')) {
                stream.write_all(&said[message]).await?;
            }
            if let Some(Suspended::Rest(mut held)) = state.portals.get_mut(&name).and_then(|p| p.suspended.take()) {
                held.send_said(stream).await?;
            }
            return Ok(());
        }
    }
    let Some(mut left) = state.portals.get_mut(&name).and_then(|p| p.suspended.take()) else {
        return fail_statement(state, stream, "55000", &format!("portal \"{name}\" cannot be run")).await;
    };
    // Read to its end, there is one place left: past its rows.
    let (at, count) = match &left {
        Suspended::Ended(_) => (1, 0),
        Suspended::Rest(rest) => (rest.read, rest.rows),
    };
    let Some(step) = step(way, moving, at, count, false) else {
        if let Some(p) = state.portals.get_mut(&name) {
            p.suspended = Some(left);
        }
        return fail_statement(state, stream, "55000", "cursor can only scan forward").await;
    };
    if meets_the_end(way, &step, count)
        && let Suspended::Rest(rest) = &mut left
        && let Some((code, message)) = rest.failure.take()
    {
        if let Some(p) = state.portals.get_mut(&name) {
            p.spent = true;
        }
        return fail_statement(state, stream, code, &message).await;
    }
    let rows = step.hi - step.lo;
    if !moving && let Some(fields) = fields.as_ref().filter(|_| !omit_description) {
        Box::pin(send_portal_description(database, state, stream, &name, fields, result_formats)).await?;
    }
    if let Suspended::Rest(rest) = &mut left {
        if let Err(stopped) = pass(rest, stream, &step, moving).await {
            if let Some(p) = state.portals.get_mut(&name) {
                p.spent = true;
            }
            return match stopped {
                Stopped::Said(code, message) => fail_statement(state, stream, code, &message).await,
                Stopped::Io(e) => Err(e),
            };
        }
        if rest.read >= rest.rows && rest.failure.is_none() {
            left = Suspended::Ended(rest.ended());
        }
    }
    if let Some(p) = state.portals.get_mut(&name) {
        p.suspended = Some(left);
    }
    send_command_complete(stream, &format!("{} {rows}", if moving { "MOVE" } else { "FETCH" })).await
}

/// Reads a portal's rows to the one `step` leaves it on, and sends those of
/// the step. (Forward only, so none of them was read before.)
async fn pass<S>(rest: &mut portal_rest::SuspendedResult, stream: &mut S, step: &Step, moving: bool) -> Result<(), Stopped>
where
    S: AsyncWrite + Unpin,
{
    let to = step.at.min(rest.rows);
    while rest.read < to {
        let number = rest.read + 1;
        let row = rest.next_row()?.ok_or_else(|| "a cursor's rows are missing".to_string())?;
        if !moving && (step.lo..step.hi).contains(&number) {
            stream.write_all(row).await.map_err(Stopped::Io)?;
        }
    }
    Ok(())
}

/// Sends the rows of `step`, a block at a time.
async fn send<S>(kept: &mut Kept, stream: &mut S, mut step: Step, formats: &[i16], omit_description: bool) -> Result<(), Stopped>
where
    S: AsyncWrite + Unpin,
{
    if !omit_description {
        send_message(stream, b'T', &kept.described(formats)).await.map_err(Stopped::Io)?;
    }
    let told = kept.told(formats);
    while step.lo < step.hi {
        let rows = kept.next(&mut step)?;
        let (fields, rows) = kept.shown(rows)?;
        if let Err(e) = send_rows_as_told(stream, fields, kept.scales.as_deref(), &rows, formats, told.clone()).await {
            return Err(match CellDecodeError::of(&e) {
                Some(bad) => Stopped::Said(bad.sqlstate(), bad.to_string()),
                None => Stopped::Io(e),
            });
        }
    }
    Ok(())
}

/// The rows of `step` as a native session's answer, which is sent whole.
fn gather(kept: &mut Kept, mut step: Step) -> Result<Vec<u8>, String> {
    let mut answer = vec![2u8];
    while step.lo < step.hi {
        let rows = kept.next(&mut step)?;
        cancel::charge(rows.len() as u64).map_err(|e| e.to_string())?;
        answer.extend_from_slice(&kept.shown(rows)?.1);
    }
    let shown = kept.fields.len().saturating_sub(kept.hidden);
    Ok(native_retag(answer, Some(&kept.fields[..shown]), kept.scales.as_deref()))
}

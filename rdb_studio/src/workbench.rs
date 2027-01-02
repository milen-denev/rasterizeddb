//! What surrounds the SQL editor: its tabs, the snippets and the history kept
//! between sessions, where an error points, the plan of an EXPLAIN, and the
//! value of one cell in full.
//!
//! The tab on screen lives in [`Studio`]'s own fields (`editor`, `results`
//! and the rest), which everything already reads; the others are parked here
//! as [`Doc`]s, and switching swaps the two.
//!
//! # What is written to disk
//!
//! `history.json` and `snippets.json`, beside the profiles and readable by
//! their owner alone, as `psql` keeps its history. A password in a statement
//! is redacted before the statement is filed at all, and other secrets
//! ([`crate::dialect::redact_secrets`]) before it is written. `KEEP` in the history
//! panel turns it off and removes the file. Nothing is written unless the
//! console was started by `main` ([`Studio::launch`]), so a test never
//! touches the files of whoever runs it.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use iced::Task;
use iced::widget::text_editor;
use serde::{Deserialize, Serialize};

use crate::app::{GridSort, Message, Status, Studio};
use crate::conn::ErrorInfo;
use crate::model::{Grid, HistoryEntry, Outcome, RunOutcome};
use crate::sqllex::{self, Kind};

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

/// An editor tab that is not on screen, or the name of the one that is.
#[derive(Debug)]
pub struct Doc {
    pub id: u64,
    pub name: String,
    /// The file it was opened from or saved to.
    pub path: Option<PathBuf>,
    parked: Parked,
}

#[derive(Debug, Default)]
struct Parked {
    editor: text_editor::Content,
    results: Vec<Outcome>,
    error: Option<String>,
    fault: Option<Fault>,
    notices: Vec<String>,
    elapsed: Option<Duration>,
    result: usize,
    plan: bool,
    ran: String,
    undo: Undo,
}

/// What the right-hand panel of the QUERY page shows.
/// The editor's text and cursor before a change.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Mark {
    text: String,
    line: usize,
    column: usize,
}

/// What a tab's text was, to go back to.
#[derive(Debug, Default)]
pub(crate) struct Undo {
    past: Vec<Mark>,
    future: Vec<Mark>,
    /// When the last letter was typed, while typing goes on: a run of letters
    /// is taken back together.
    typing: Option<Instant>,
}

/// Steps and bytes kept for one tab. The oldest go first.
const UNDO_STEPS: usize = 300;
const UNDO_BYTES: usize = 8 * 1024 * 1024;
/// A pause this long ends a run of letters.
const TYPING_PAUSE: Duration = Duration::from_millis(900);

impl Undo {
    fn keep(&mut self, before: Mark, letter: bool) {
        let now = Instant::now();
        let goes_on = letter && self.typing.is_some_and(|last| now - last < TYPING_PAUSE);
        self.typing = letter.then_some(now);
        self.future.clear();
        if goes_on && !self.past.is_empty() {
            return;
        }
        self.past.push(before);
        let mut bytes: usize = self.past.iter().map(|m| m.text.len()).sum();
        while self.past.len() > UNDO_STEPS || (bytes > UNDO_BYTES && self.past.len() > 1) {
            bytes -= self.past.remove(0).text.len();
        }
    }
}

/// A tab that was closed with something in it.
#[derive(Debug, Clone, PartialEq)]
pub struct Closed {
    pub name: String,
    pub path: Option<PathBuf>,
    pub text: String,
}

/// Closed tabs kept to be opened again.
const CLOSED_KEPT: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Side {
    #[default]
    History,
    Snippets,
    Hidden,
}

/// Where a run's text came from in its tab, for reading a position back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    pub doc: u64,
    /// The byte of the tab the statement began at.
    pub origin: usize,
    /// The bytes put in front of it: an `EXPLAIN `.
    pub added: usize,
    pub sql: String,
}

/// A failed run beyond its message: what else the server said, and where in
/// the editor it points.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Fault {
    pub info: ErrorInfo,
    /// Line and byte column in the tab, from 0.
    pub at: Option<(usize, usize)>,
    /// The place was found by looking for the name in the message, not given
    /// by the server.
    pub guessed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snippet {
    pub name: String,
    pub sql: String,
}

/// One value looked at in full.
#[derive(Debug)]
pub struct CellView {
    pub column: String,
    /// Its row and column in the grid, for marking it there.
    pub at: (usize, usize),
    /// Which row of which grid, for the heading.
    pub place: String,
    pub value: Option<String>,
    /// The whole row, column by column.
    pub record: Vec<(String, Option<String>)>,
    pub show: CellShow,
    pub kind: ValueKind,
    /// What is shown, in an editor so that it can be selected and copied.
    pub content: text_editor::Content,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellShow {
    /// Laid out for reading: indented JSON, a hex dump.
    Pretty,
    Raw,
    Record,
}

#[derive(Debug)]
pub struct Workbench {
    pub docs: Vec<Doc>,
    pub active: usize,
    next: u64,
    /// The run in flight.
    pub sent: Option<Sent>,
    pub fault: Option<Fault>,
    /// Which result of the run is on screen.
    pub result: usize,
    /// The EXPLAIN on screen is shown as a plan rather than as a grid.
    pub plan: bool,
    /// How far each result is scrolled, by its index.
    pub viewports: HashMap<usize, (f32, f32)>,
    /// Only the rows holding this are shown.
    pub find: String,
    pub side: Side,
    pub history_filter: String,
    pub failed_only: bool,
    pub snippets: Vec<Snippet>,
    pub snippet_name: String,
    pub cell: Option<CellView>,
    /// Suggestions appear while typing.
    pub suggest: bool,
    /// Which suggestion Tab takes.
    pub suggestion: usize,
    /// Keep the history between sessions.
    pub keep_history: bool,
    /// Where the files are; `None` writes nothing.
    pub files: Option<PathBuf>,
    history_dirty: bool,
    /// Asking whether the history is really to go.
    pub clearing: bool,
    /// Hidden in a small window until it is asked for.
    pub side_asked: bool,
    /// The tab on screen's.
    pub(crate) undo: Undo,
    pub closed: Vec<Closed>,
    /// What the results on screen answered.
    ran: String,
    /// The result on screen, worked out once rather than at every redraw.
    shown: RefCell<Option<(ShownKey, Rc<Shown>)>>,
}

/// What [`Shown`] was worked out for.
#[derive(Debug, Clone, PartialEq)]
struct ShownKey {
    result: usize,
    sort: Option<GridSort>,
    find: String,
}

/// How a result is laid out: the parts that take a walk over every row.
#[derive(Debug, Default)]
pub struct Shown {
    /// The rows on screen, by their place in the result; `None` is all of
    /// them as they came.
    pub order: Option<Rc<[usize]>>,
    /// Each column's width before anybody drags it.
    pub widths: Rc<[f32]>,
    /// Columns that hold figures alone, which read right-aligned.
    pub numeric: Rc<[bool]>,
}

impl Default for Workbench {
    fn default() -> Self {
        Workbench {
            docs: vec![Doc { id: 1, name: "query 1".to_string(), path: None, parked: Parked::default() }],
            active: 0,
            next: 2,
            sent: None,
            fault: None,
            result: 0,
            plan: false,
            viewports: HashMap::new(),
            find: String::new(),
            side: Side::default(),
            history_filter: String::new(),
            failed_only: false,
            snippets: Vec::new(),
            snippet_name: String::new(),
            cell: None,
            suggest: true,
            suggestion: 0,
            keep_history: true,
            files: None,
            history_dirty: false,
            clearing: false,
            side_asked: false,
            undo: Undo::default(),
            closed: Vec::new(),
            ran: String::new(),
            shown: RefCell::new(None),
        }
    }
}

impl Workbench {
    pub fn doc(&self) -> &Doc {
        &self.docs[self.active.min(self.docs.len() - 1)]
    }

    pub fn unwritten(&self) -> bool {
        self.files.is_some() && self.history_dirty
    }

    /// The history changed: written out at the next tick.
    pub fn can_undo(&self) -> bool {
        !self.undo.past.is_empty()
    }

    pub fn touch_history(&mut self) {
        self.history_dirty = true;
    }

    /// Forgets what the last run left on screen, before the next.
    pub fn new_results(&mut self) {
        self.result = 0;
        self.viewports.clear();
        self.find.clear();
        self.cell = None;
        self.plan = true;
        self.shown.replace(None);
    }

    /// The table result `index` read, when it read one.
    pub fn table_of(&self, index: usize) -> Option<String> {
        let span = sqllex::statements(&self.ran).into_iter().nth(index)?;
        read_table(&self.ran[span])
    }

    /// How result `index` is laid out, kept from the last redraw while
    /// nothing it depends on has changed.
    pub fn shown(&self, index: usize, grid: &Grid, sort: Option<&GridSort>) -> Rc<Shown> {
        let key = ShownKey { result: index, sort: sort.cloned(), find: self.find.clone() };
        let mut slot = self.shown.borrow_mut();
        if let Some((kept, shown)) = &*slot
            && *kept == key
        {
            return shown.clone();
        }
        // Widths and kinds do not change with the order.
        let (widths, numeric) = match &*slot {
            Some((kept, shown)) if kept.result == index => (shown.widths.clone(), shown.numeric.clone()),
            _ => (natural_widths(grid), numeric_columns(grid)),
        };
        let sorted = crate::views::order_by(sort, grid);
        let order = match (sorted, matching(grid, &self.find)) {
            (sorted, None) => sorted,
            (None, found) => found,
            (Some(sorted), Some(found)) => {
                let found: std::collections::HashSet<usize> = found.into_iter().collect();
                Some(sorted.into_iter().filter(|row| found.contains(row)).collect())
            }
        };
        let shown = Rc::new(Shown { order: order.map(Rc::from), widths, numeric });
        *slot = Some((key, shown.clone()));
        shown
    }
}

fn natural_widths(grid: &Grid) -> Rc<[f32]> {
    let alone = grid.columns.len() == 1;
    grid.columns
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let widest = grid
                .rows
                .iter()
                .filter_map(|row| row.get(index))
                .map(|value| value.as_deref().map_or(4, str::len))
                .max()
                .unwrap_or(0);
            if alone {
                crate::views::default_width_alone(name, widest)
            } else {
                crate::views::default_width(name, widest)
            }
        })
        .collect()
}

/// The columns whose every value is a number. The wire says each value as
/// text, so this is read from the values.
fn numeric_columns(grid: &Grid) -> Rc<[bool]> {
    (0..grid.columns.len())
        .map(|index| {
            let mut any = false;
            let all = grid.rows.iter().filter_map(|row| row.get(index)?.as_deref()).all(|value| {
                any = true;
                value.starts_with(|c: char| c.is_ascii_digit() || c == '-') && value.parse::<f64>().is_ok()
            });
            any && all
        })
        .collect()
}

#[derive(Debug, Clone)]
pub enum Msg {
    New,
    Switch(usize),
    /// Ctrl+Tab and back.
    Next(bool),
    Close(usize),
    /// The tab on screen.
    CloseThis,
    /// Open the tab closed last again.
    Reopen,
    /// Take the last change of the text back, or put it in again.
    Undo,
    Redo,
    ShowResult(usize),
    Scrolled(iced::widget::scrollable::Viewport),
    Find(String),
    ShowPlan(bool),
    Side(Side),
    HistoryFilter(String),
    FailedOnly(bool),
    KeepHistory(bool),
    /// Writes the history if it changed since it was last written.
    Persist,
    Persisted(Result<(), String>),
    SnippetName(String),
    SaveSnippet,
    InsertSnippet(usize),
    DeleteSnippet(usize),
    /// EXPLAIN the statement under the cursor; `true` runs it too.
    Explain(bool),
    /// A cell of a query result, by result, source row and column.
    QueryCell(usize, usize, usize),
    /// A cell of the DATA page.
    DataCell(usize, usize),
    CellShow(CellShow),
    CellAction(text_editor::Action),
    CopyCell,
    CloseCell,
    Suggest(bool),
    /// Up and down the suggestions.
    MoveSuggestion(isize),
    /// Tab: the marked suggestion, or an indent without any.
    Accept,
    /// Esc: the suggestions, then the cell panel, then the dialog.
    Dismiss,
}

fn send(msg: Msg) -> Message {
    Message::Workbench(msg)
}

// ---------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize, Deserialize, Default)]
struct HistoryFile {
    keep: bool,
    entries: Vec<SavedEntry>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct SavedEntry {
    sql: String,
    /// Seconds since 1970, when it ran.
    at: u64,
    elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(default)]
    statements: usize,
    #[serde(default)]
    rows: usize,
    #[serde(default)]
    affected: u64,
}

fn saved(entry: &HistoryEntry) -> SavedEntry {
    let at = SystemTime::now()
        .checked_sub(entry.at.elapsed())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_secs());
    let (statements, rows, affected, error) = match &entry.outcome {
        RunOutcome::Ok { statements, rows, affected } => (*statements, *rows, *affected, None),
        RunOutcome::Failed(e) => (0, 0, 0, Some(e.clone())),
    };
    SavedEntry {
        sql: crate::dialect::redact_secrets(&entry.sql),
        at,
        elapsed_ms: entry.elapsed.as_millis() as u64,
        error,
        statements,
        rows,
        affected,
    }
}

fn restored(entry: SavedEntry) -> HistoryEntry {
    let ago = SystemTime::now()
        .duration_since(UNIX_EPOCH + Duration::from_secs(entry.at))
        .unwrap_or_default();
    let now = Instant::now();
    HistoryEntry {
        sql: entry.sql,
        elapsed: Duration::from_millis(entry.elapsed_ms),
        // A platform whose clock starts at boot cannot go back past it.
        at: now.checked_sub(ago).unwrap_or(now),
        outcome: match entry.error {
            Some(e) => RunOutcome::Failed(e),
            None => RunOutcome::Ok {
                statements: entry.statements,
                rows: entry.rows,
                affected: entry.affected,
            },
        },
    }
}

const HISTORY: &str = "history.json";
const SNIPPETS: &str = "snippets.json";

fn read<T: for<'a> Deserialize<'a>>(path: PathBuf) -> Option<T> {
    serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()
}

// ---------------------------------------------------------------------------
// Where an error points
// ---------------------------------------------------------------------------

/// The byte of `sql` a character position from 1 is at.
fn byte_of(sql: &str, position: u32) -> usize {
    sql.char_indices().nth((position as usize).saturating_sub(1)).map_or(sql.len(), |(at, _)| at)
}

/// The name a message is about, looked for in what was sent: `column "x"
/// does not exist` is at the first `x`. The native protocol sends no
/// position, and this is right for the errors people make most.
fn named_in(sql: &str, message: &str) -> Option<usize> {
    let quoted = |mark: char| -> Vec<&str> { message.split(mark).skip(1).step_by(2).collect() };
    let lexed = sqllex::lex(sql);
    for name in quoted('"').into_iter().chain(quoted('`')) {
        // `t.x` is about x.
        let name = name.rsplit('.').next().unwrap_or(name);
        if name.is_empty() {
            continue;
        }
        for token in &lexed.tokens {
            if matches!(token.token.kind, Kind::Word | Kind::Quoted | Kind::Punct | Kind::Operator) {
                let text = lexed.text(token);
                if text.eq_ignore_ascii_case(name) || sqllex::identifier(token.token.kind, text) == name {
                    return Some(sqllex::byte_at(sql, token.line, token.token.start));
                }
            }
        }
    }
    None
}

/// The place in the tab a failed run points at.
pub fn locate(doc: &str, sent: &Sent, message: &str, info: ErrorInfo) -> Fault {
    let (byte, guessed) = match info.position {
        Some(position) => (Some(byte_of(&sent.sql, position)), false),
        None => (named_in(&sent.sql, message), true),
    };
    let at = byte
        .and_then(|byte| byte.checked_sub(sent.added))
        .map(|byte| sqllex::position_of(doc, sent.origin + byte));
    Fault { info, guessed: guessed && at.is_some(), at }
}

// ---------------------------------------------------------------------------
// EXPLAIN
// ---------------------------------------------------------------------------

/// Whether a statement only reads, which is what EXPLAIN ANALYZE may run
/// without asking: it executes what it explains.
pub fn reads_only(sql: &str) -> bool {
    // Every statement of it, not only the first.
    let parts = sqllex::statements(sql);
    if parts.len() > 1 {
        return parts.into_iter().all(|part| reads_only(&sql[part]));
    }
    let lexed = sqllex::lex(sql);
    let words: Vec<String> = lexed
        .tokens
        .iter()
        .filter(|t| t.token.kind == Kind::Word)
        .map(|t| lexed.text(t).to_ascii_uppercase())
        .collect();
    match words.first().map(String::as_str) {
        Some("SELECT" | "TABLE" | "VALUES") => !words.iter().any(|w| w == "INTO"),
        // A CTE may write: WITH d AS (DELETE …) SELECT ….
        Some("WITH") => {
            !words.iter().any(|w| matches!(w.as_str(), "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "INTO"))
        }
        _ => false,
    }
}

/// Whether an entry of the history may be run again without being read first:
/// a read, or the EXPLAIN of one as the console sends it.
pub fn safe_again(sql: &str) -> bool {
    let explained = sql.trim_start().strip_prefix("EXPLAIN ").map(|rest| rest.strip_prefix("ANALYZE ").unwrap_or(rest));
    reads_only(explained.unwrap_or(sql))
}

/// One line of a plan.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PlanLine {
    pub depth: usize,
    /// A step of the plan, rather than a detail of the one above.
    pub node: bool,
    /// The step or the detail, without its figures.
    pub text: String,
    /// `cost=0.00..1.05 rows=5 width=36`, as PostgreSQL writes them.
    pub estimate: String,
    pub actual: String,
    /// Total milliseconds of the step with its loops, from an ANALYZE.
    pub ms: Option<f64>,
}

/// Reads an EXPLAIN's one text column into lines. Both servers indent; only
/// PostgreSQL marks a step with `->` and writes figures beside it.
pub fn parse_plan(grid: &Grid) -> Option<Vec<PlanLine>> {
    if grid.columns.len() != 1 || !grid.columns[0].eq_ignore_ascii_case("QUERY PLAN") {
        return None;
    }
    let raw: Vec<&str> = grid.rows.iter().filter_map(|row| row.first()?.as_deref()).collect();
    let arrows = raw.iter().any(|line| line.trim_start().starts_with("->"));
    let mut out: Vec<PlanLine> = Vec::new();
    for (index, line) in raw.iter().enumerate() {
        let body = line.trim_start();
        if body.is_empty() {
            continue;
        }
        let indent = line.len() - body.len();
        let (body, arrow) = match body.strip_prefix("->") {
            Some(rest) => (rest.trim_start(), true),
            None => (body, false),
        };
        // PostgreSQL indents a step by 6 and its details by 6 more less 4;
        // RasterizedDB by 2.
        let depth = if arrows { indent.div_ceil(6) } else { indent / 2 };
        let footer = ["Planning Time", "Execution Time", "Actual:", "Planning:", "Settings:", "JIT:"]
            .iter()
            .any(|f| body.starts_with(f));
        let node = !footer && (arrow || index == 0 || (!arrows && !body.contains(": ")) || (!arrows && body.starts_with("Limit:")));
        let (text, estimate, actual) = figures(body);
        let ms = actual_ms(&actual);
        out.push(PlanLine { depth: if footer { 0 } else { depth }, node, text, estimate, actual, ms });
    }
    Some(out)
}

fn figures(line: &str) -> (String, String, String) {
    let (mut text, mut estimate, mut actual) = (line.to_string(), String::new(), String::new());
    if let Some(at) = text.find("(actual ") {
        actual = text[at..].trim().trim_start_matches("(actual ").trim_end_matches(')').to_string();
        text.truncate(at);
    }
    if let Some(at) = text.find("(cost=") {
        estimate = text[at..].trim().trim_start_matches('(').trim_end_matches(')').to_string();
        text.truncate(at);
    }
    (text.trim_end().to_string(), estimate, actual)
}

/// `time=0.010..0.020 rows=5 loops=3` took 3 × 0.020 ms.
fn actual_ms(actual: &str) -> Option<f64> {
    let field = |name: &str| actual.split_whitespace().find_map(|w| w.strip_prefix(name));
    let last: f64 = field("time=")?.rsplit("..").next()?.parse().ok()?;
    Some(last * field("loops=").and_then(|l| l.parse::<f64>().ok()).unwrap_or(1.0))
}

// ---------------------------------------------------------------------------
// One value in full
// ---------------------------------------------------------------------------

/// What a value turned out to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
    Null,
    Empty,
    Json,
    /// `bytea` in its hex form, and how many bytes.
    Bytes(usize),
    Text,
}

impl ValueKind {
    pub fn of(value: Option<&str>) -> Self {
        let Some(value) = value else { return ValueKind::Null };
        if value.is_empty() {
            return ValueKind::Empty;
        }
        if let Some(hex) = value.strip_prefix("\\x")
            && hex.len() % 2 == 0
            && hex.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return ValueKind::Bytes(hex.len() / 2);
        }
        let trimmed = value.trim_start();
        if trimmed.starts_with(['{', '[']) && serde_json::from_str::<serde::de::IgnoredAny>(value).is_ok() {
            return ValueKind::Json;
        }
        ValueKind::Text
    }

    pub fn label(&self) -> String {
        match self {
            ValueKind::Null => "NULL".to_string(),
            ValueKind::Empty => "EMPTY TEXT".to_string(),
            ValueKind::Json => "JSON".to_string(),
            ValueKind::Bytes(n) => format!("{} BYTE{}", crate::model::count(*n as u64), if *n == 1 { "" } else { "S" }),
            ValueKind::Text => "TEXT".to_string(),
        }
    }
}

/// JSON indented, every token exactly as it was: a number is not read into a
/// float and written back as another one. The text must be valid JSON.
pub fn indent_json(json: &str) -> String {
    let mut out = String::with_capacity(json.len() * 2);
    let mut depth = 0usize;
    let mut chars = json.chars().peekable();
    let newline = |out: &mut String, depth: usize| {
        out.push('\n');
        out.extend(std::iter::repeat_n("  ", depth));
    };
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                out.push('"');
                while let Some(c) = chars.next() {
                    out.push(c);
                    match c {
                        '\\' => out.extend(chars.next()),
                        '"' => break,
                        _ => {}
                    }
                }
            }
            '{' | '[' => {
                out.push(c);
                while chars.peek().is_some_and(|c| c.is_whitespace()) {
                    chars.next();
                }
                if let Some(close) = chars.next_if(|c| matches!(c, '}' | ']')) {
                    out.push(close);
                } else {
                    depth += 1;
                    newline(&mut out, depth);
                }
            }
            '}' | ']' => {
                depth = depth.saturating_sub(1);
                newline(&mut out, depth);
                out.push(c);
            }
            ',' => {
                out.push(',');
                newline(&mut out, depth);
            }
            ':' => out.push_str(": "),
            c if c.is_whitespace() => {}
            c => out.push(c),
        }
    }
    out
}

/// The most of a `bytea` value drawn as a hex dump.
const DUMPED: usize = 16 * 1024;

/// A hex dump of a `\x…` value: offset, sixteen bytes, their characters.
pub fn hex_dump(value: &str) -> String {
    let bytes: Vec<u8> = value
        .trim_start_matches("\\x")
        .as_bytes()
        .chunks_exact(2)
        .take(DUMPED)
        .filter_map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect();
    let total = (value.len() - 2) / 2;
    let mut out = String::new();
    for (line, chunk) in bytes.chunks(16).enumerate() {
        out.push_str(&format!("{:08x}  ", line * 16));
        for at in 0..16 {
            match chunk.get(at) {
                Some(b) => out.push_str(&format!("{b:02x} ")),
                None => out.push_str("   "),
            }
            if at == 7 {
                out.push(' ');
            }
        }
        out.push(' ');
        out.extend(chunk.iter().map(|b| if (0x20..0x7f).contains(b) { *b as char } else { '.' }));
        out.push('\n');
    }
    if total > bytes.len() {
        out.push_str(&format!("… {} more bytes; RAW has them all\n", crate::model::count((total - bytes.len()) as u64)));
    }
    out
}

impl CellView {
    pub fn new(grid: &Grid, row: usize, column: usize, place: String) -> Option<Self> {
        let values = grid.rows.get(row)?;
        let value = values.get(column)?.clone();
        let kind = ValueKind::of(value.as_deref());
        let mut view = CellView {
            column: grid.columns.get(column)?.clone(),
            at: (row, column),
            place,
            record: grid.columns.iter().cloned().zip(values.iter().cloned()).collect(),
            show: CellShow::Pretty,
            kind,
            value,
            content: text_editor::Content::new(),
        };
        view.lay_out();
        Some(view)
    }

    /// What is on screen, as text.
    pub fn text(&self) -> String {
        let raw = self.value.as_deref().unwrap_or_default();
        match (self.show, self.kind) {
            (CellShow::Record, _) => {
                let widest = self.record.iter().map(|(c, _)| c.chars().count()).max().unwrap_or(0);
                self.record
                    .iter()
                    .map(|(column, value)| {
                        let value = value.as_deref().map_or("∅".into(), |v| crate::views::elide(v, 2000));
                        format!("{column:<widest$}  {value}")
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            }
            (CellShow::Pretty, ValueKind::Json) => indent_json(raw),
            (CellShow::Pretty, ValueKind::Bytes(_)) => hex_dump(raw),
            _ => raw.to_string(),
        }
    }

    fn lay_out(&mut self) {
        self.content = text_editor::Content::with_text(&self.text());
    }
}

// ---------------------------------------------------------------------------
// Finding in a result
// ---------------------------------------------------------------------------

/// The rows of a result holding `needle` in any column, in `order`.
pub fn matching(grid: &Grid, needle: &str) -> Option<Vec<usize>> {
    let needle = needle.trim().to_lowercase();
    if needle.is_empty() {
        return None;
    }
    Some(
        grid.rows
            .iter()
            .enumerate()
            .filter(|(_, row)| {
                row.iter().any(|v| match v {
                    None => needle == "null",
                    Some(v) => v.to_lowercase().contains(&needle),
                })
            })
            .map(|(index, _)| index)
            .collect(),
    )
}

/// The table a SELECT reads, when it reads one: what its rows are named for
/// when they are copied as INSERTs or saved to a file.
pub fn read_table(sql: &str) -> Option<String> {
    let lexed = sqllex::lex(sql);
    let tokens: Vec<_> = lexed.tokens.iter().filter(|t| t.token.kind != Kind::Comment).collect();
    let is = |at: usize, word: &str| {
        tokens.get(at).is_some_and(|t| t.token.kind == Kind::Word && lexed.text(t).eq_ignore_ascii_case(word))
    };
    if !is(0, "SELECT") {
        return None;
    }
    let mut depth = 0i32;
    for at in 0..tokens.len() {
        match lexed.text(tokens[at]) {
            "(" => depth += 1,
            ")" => depth -= 1,
            _ if depth == 0 && is(at, "FROM") => {
                let mut name = tokens.get(at + 1).filter(|t| matches!(t.token.kind, Kind::Word | Kind::Quoted))?;
                let mut next = at + 2;
                // schema.table
                while tokens.get(next).is_some_and(|t| lexed.text(t) == ".") {
                    name = tokens.get(next + 1)?;
                    next += 2;
                }
                // A join or a list of tables is no one table.
                let joined = tokens[next..].iter().any(|t| {
                    t.token.kind == Kind::Word && lexed.text(t).eq_ignore_ascii_case("JOIN")
                }) || tokens[next..].iter().take(3).any(|t| lexed.text(t) == ",");
                return (!joined).then(|| sqllex::identifier(name.token.kind, lexed.text(name)));
            }
            _ => {}
        }
    }
    None
}

// ---------------------------------------------------------------------------
// What happens
// ---------------------------------------------------------------------------

impl Studio {
    /// The console as `main` starts it: with the history and the snippets of
    /// earlier sessions, which are written back as they change.
    pub fn launch(opening: Option<String>) -> (Self, Task<Message>) {
        let (mut studio, task) = Self::with_profiles(crate::profiles::path(), opening);
        if let Some(dir) = crate::profiles::path().and_then(|p| p.parent().map(std::path::Path::to_path_buf)) {
            studio.open_work(dir);
        }
        (studio, task)
    }

    /// Reads the saved work in `dir`, and keeps it there from now on.
    pub fn open_work(&mut self, dir: PathBuf) {
        if let Some(file) = read::<HistoryFile>(dir.join(HISTORY)) {
            self.workbench.keep_history = file.keep;
            let mut kept: Vec<HistoryEntry> = file.entries.into_iter().map(restored).collect();
            kept.append(&mut self.history);
            self.history = kept;
        }
        self.workbench.snippets = read(dir.join(SNIPPETS)).unwrap_or_default();
        self.workbench.files = Some(dir);
    }

    fn write_history(&mut self) -> Task<Message> {
        let Some(dir) = self.workbench.files.clone() else { return Task::none() };
        self.workbench.history_dirty = false;
        let keep = self.workbench.keep_history;
        let file = HistoryFile {
            keep,
            entries: if keep { self.history.iter().map(saved).collect() } else { Vec::new() },
        };
        Task::perform(
            async move {
                tokio::task::spawn_blocking(move || {
                    let text = serde_json::to_string(&file).map_err(|e| e.to_string())?;
                    crate::profiles::write_private(&dir.join(HISTORY), &text)
                })
                .await
                .map_err(|e| e.to_string())?
            },
            |written| send(Msg::Persisted(written)),
        )
    }

    fn write_snippets(&self) -> Task<Message> {
        let Some(dir) = self.workbench.files.clone() else { return Task::none() };
        let snippets = self.workbench.snippets.clone();
        Task::perform(
            async move {
                tokio::task::spawn_blocking(move || {
                    let text = serde_json::to_string_pretty(&snippets).map_err(|e| e.to_string())?;
                    crate::profiles::write_private(&dir.join(SNIPPETS), &text)
                })
                .await
                .map_err(|e| e.to_string())?
            },
            |written| send(Msg::Persisted(written)),
        )
    }

    /// Swaps the tab on screen with a parked one.
    fn swap_doc(&mut self, parked: &mut Parked) {
        use std::mem::swap;
        swap(&mut self.editor, &mut parked.editor);
        swap(&mut self.results, &mut parked.results);
        swap(&mut self.query_error, &mut parked.error);
        swap(&mut self.query_notices, &mut parked.notices);
        swap(&mut self.last_elapsed, &mut parked.elapsed);
        swap(&mut self.workbench.fault, &mut parked.fault);
        swap(&mut self.workbench.result, &mut parked.result);
        swap(&mut self.workbench.plan, &mut parked.plan);
        swap(&mut self.workbench.ran, &mut parked.ran);
        swap(&mut self.workbench.undo, &mut parked.undo);
        self.workbench.shown.replace(None);
        self.workbench.viewports.clear();
        self.workbench.find.clear();
        self.workbench.cell = None;
        self.completions.clear();
    }

    fn show_doc(&mut self, index: usize) {
        if index == self.workbench.active || index >= self.workbench.docs.len() {
            return;
        }
        let from = self.workbench.active;
        let mut parked = std::mem::take(&mut self.workbench.docs[from].parked);
        self.swap_doc(&mut parked);
        self.workbench.docs[from].parked = parked;
        let mut parked = std::mem::take(&mut self.workbench.docs[index].parked);
        self.swap_doc(&mut parked);
        self.workbench.active = index;
    }

    /// Opens a tab holding `text` and shows it. An untouched tab is used
    /// rather than left behind.
    pub fn open_doc(&mut self, name: Option<String>, path: Option<PathBuf>, text: &str) {
        let blank = self.editor.text().trim().is_empty() && self.results.is_empty() && self.workbench.doc().path.is_none();
        if !blank {
            let id = self.workbench.next;
            self.workbench.next += 1;
            self.workbench.docs.push(Doc {
                id,
                name: format!("query {id}"),
                path: None,
                parked: Parked::default(),
            });
            self.show_doc(self.workbench.docs.len() - 1);
        }
        self.editor = text_editor::Content::with_text(text);
        let active = self.workbench.active;
        let doc = &mut self.workbench.docs[active];
        if let Some(name) = name {
            doc.name = name;
        }
        doc.path = path;
    }

    /// Files a run's answer with the tab it came from, which may not be the
    /// one on screen any more.
    pub(crate) fn finish_run(
        &mut self,
        sent: Option<Sent>,
        answer: Result<Vec<Outcome>, String>,
        info: ErrorInfo,
        notices: Vec<String>,
        elapsed: Duration,
    ) {
        let (results, error) = match answer {
            Ok(outcomes) => (outcomes, None),
            Err(e) => (Vec::new(), Some(e)),
        };
        let here = sent.as_ref().is_none_or(|s| s.doc == self.workbench.doc().id);
        if here {
            let text = self.editor.text();
            self.workbench.new_results();
            self.workbench.ran = sent.as_ref().map(|s| s.sql.clone()).unwrap_or_default();
            self.workbench.fault =
                error.as_ref().zip(sent.as_ref()).map(|(e, sent)| locate(&text, sent, e, info));
            self.results = results;
            self.query_error = error;
            self.query_notices = notices;
            self.last_elapsed = Some(elapsed);
        } else if let Some(sent) = sent
            && let Some(doc) = self.workbench.docs.iter_mut().find(|d| d.id == sent.doc)
        {
            let text = doc.parked.editor.text();
            doc.parked.fault = error.as_ref().map(|e| locate(&text, &sent, e, info));
            doc.parked.results = results;
            doc.parked.error = error;
            doc.parked.notices = notices;
            doc.parked.elapsed = Some(elapsed);
            doc.parked.result = 0;
            doc.parked.plan = true;
            doc.parked.ran = sent.sql;
        }
    }

    /// Fills the suggestions for the word being typed.
    pub(crate) fn suggest(&mut self) {
        self.completions.clear();
        self.workbench.suggestion = 0;
        let cursor = self.editor.cursor();
        if !self.workbench.suggest || cursor.selection.is_some() {
            return;
        }
        let text = self.editor.text();
        let byte = sqllex::byte_at(&text, cursor.position.line, cursor.position.column);
        let known = self.known_names();
        let prefix = crate::sqledit::word_before_cursor(&self.editor);
        // One letter matches half the schema; a `.` asks for the columns.
        let after_dot = text[..byte].ends_with('.');
        if prefix.chars().count() < 2 && !after_dot {
            return;
        }
        self.completions = crate::complete::suggest(&text, byte, &known);
        // The word is already the only thing it can be.
        if self.completions.len() == 1 && self.completions[0].eq_ignore_ascii_case(&prefix) {
            self.completions.clear();
        }
    }

    /// The panel beside the editor. A small window has no room for one that
    /// nobody asked for.
    pub fn side_shown(&self) -> Side {
        if self.window_width < 1360.0 && !self.workbench.side_asked { Side::Hidden } else { self.workbench.side }
    }

    fn mark(&self) -> Mark {
        let at = self.editor.cursor().position;
        Mark { text: self.editor.text(), line: at.line, column: at.column }
    }

    /// Runs `change`, and keeps what the tab's text was if it was changed.
    pub(crate) fn undoable(&mut self, letter: bool, change: impl FnOnce(&mut Self) -> Task<Message>) -> Task<Message> {
        let (doc, before) = (self.workbench.doc().id, self.mark());
        let task = change(self);
        // Another tab has its own past.
        if self.workbench.doc().id == doc && self.editor.text() != before.text {
            self.workbench.undo.keep(before, letter);
        }
        task
    }

    pub(crate) fn update_workbench(&mut self, msg: Msg) -> Task<Message> {
        match msg {
            Msg::New => {
                let id = self.workbench.next;
                self.workbench.next += 1;
                self.workbench.docs.push(Doc { id, name: format!("query {id}"), path: None, parked: Parked::default() });
                self.show_doc(self.workbench.docs.len() - 1);
                self.tab = crate::app::Tab::Query;
                iced::widget::operation::focus(crate::views::query::editor_id())
            }
            Msg::Switch(index) => {
                self.settle_status();
                self.show_doc(index);
                iced::widget::operation::focus(crate::views::query::editor_id())
            }
            Msg::Next(forward) => {
                let count = self.workbench.docs.len();
                let step = if forward { 1 } else { count - 1 };
                self.show_doc((self.workbench.active + step) % count);
                iced::widget::operation::focus(crate::views::query::editor_id())
            }
            Msg::Reopen => {
                let Some(closed) = self.workbench.closed.pop() else { return Task::none() };
                self.open_doc(Some(closed.name), closed.path, &closed.text);
                self.tab = crate::app::Tab::Query;
                iced::widget::operation::focus(crate::views::query::editor_id())
            }
            Msg::Undo | Msg::Redo => {
                let now = self.mark();
                let undo = &mut self.workbench.undo;
                undo.typing = None;
                let (from, to) = match msg {
                    Msg::Undo => (&mut undo.past, &mut undo.future),
                    _ => (&mut undo.future, &mut undo.past),
                };
                let Some(mark) = from.pop() else { return Task::none() };
                to.push(now);
                self.editor = text_editor::Content::with_text(&mark.text);
                crate::sqledit::place_cursor(&mut self.editor, mark.line, mark.column);
                self.completions.clear();
                iced::widget::operation::focus(crate::views::query::editor_id())
            }
            Msg::CloseThis => self.update_workbench(Msg::Close(self.workbench.active)),
            Msg::Close(index) => {
                if index >= self.workbench.docs.len() {
                    return Task::none();
                }
                let id = self.workbench.docs[index].id;
                if self.workbench.sent.as_ref().is_some_and(|s| s.doc == id) && self.query_cancel.is_some() {
                    self.status = Status::Failed("that tab's run is still in flight: cancel it first".into());
                    return Task::none();
                }
                let text = if index == self.workbench.active {
                    self.editor.text()
                } else {
                    self.workbench.docs[index].parked.editor.text()
                };
                if !text.trim().is_empty() {
                    let doc = &self.workbench.docs[index];
                    self.workbench.closed.push(Closed { name: doc.name.clone(), path: doc.path.clone(), text });
                    if self.workbench.closed.len() > CLOSED_KEPT {
                        self.workbench.closed.remove(0);
                    }
                }
                if self.workbench.docs.len() == 1 {
                    // The last one empties instead: there is always an editor.
                    let mut blank = Parked::default();
                    self.swap_doc(&mut blank);
                    self.workbench.docs[0].path = None;
                    self.workbench.docs[0].name = format!("query {id}");
                    return Task::none();
                }
                if index == self.workbench.active {
                    self.show_doc(if index + 1 < self.workbench.docs.len() { index + 1 } else { index - 1 });
                }
                self.workbench.docs.remove(index);
                if self.workbench.active > index {
                    self.workbench.active -= 1;
                }
                Task::none()
            }
            Msg::ShowResult(index) => {
                self.workbench.result = index;
                self.workbench.cell = None;
                Task::none()
            }
            Msg::Scrolled(viewport) => {
                self.workbench.viewports.insert(
                    self.workbench.result,
                    (viewport.absolute_offset().y, viewport.bounds().height),
                );
                Task::none()
            }
            Msg::Find(needle) => {
                self.workbench.find = needle;
                // The rows under the old offset are other rows now.
                self.workbench.viewports.remove(&self.workbench.result);
                Task::none()
            }
            Msg::ShowPlan(plan) => {
                self.workbench.plan = plan;
                Task::none()
            }
            Msg::Side(side) => {
                let shown = self.side_shown() == side;
                self.workbench.side = if shown { Side::Hidden } else { side };
                self.workbench.side_asked = !shown;
                Task::none()
            }
            Msg::HistoryFilter(v) => {
                self.workbench.history_filter = v;
                Task::none()
            }
            Msg::FailedOnly(v) => {
                self.workbench.failed_only = v;
                Task::none()
            }
            Msg::KeepHistory(keep) => {
                self.workbench.keep_history = keep;
                self.write_history()
            }
            Msg::Persist => {
                if self.workbench.unwritten() { self.write_history() } else { Task::none() }
            }
            Msg::Persisted(written) => {
                if let Err(e) = written {
                    self.status = Status::Failed(e);
                }
                Task::none()
            }
            Msg::SnippetName(v) => {
                self.workbench.snippet_name = v;
                Task::none()
            }
            Msg::SaveSnippet => {
                let sql = self
                    .editor
                    .selection()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| self.editor.text());
                if sql.trim().is_empty() {
                    self.status = Status::Failed("there is nothing in the editor to keep".into());
                    return Task::none();
                }
                // A file on disk: never with a password in it.
                let sql = crate::dialect::redact_secrets(sql.trim());
                let typed = self.workbench.snippet_name.trim();
                let name = if typed.is_empty() {
                    sql.lines().next().unwrap_or_default().chars().take(48).collect()
                } else {
                    typed.to_string()
                };
                let snippets = &mut self.workbench.snippets;
                match snippets.iter_mut().find(|s| s.name == name) {
                    Some(same) => same.sql = sql,
                    None => snippets.push(Snippet { name: name.clone(), sql }),
                }
                snippets.sort_by_key(|s| s.name.to_lowercase());
                self.workbench.snippet_name.clear();
                self.workbench.side = Side::Snippets;
                self.status = Status::Done(format!("kept as `{name}`"));
                self.write_snippets()
            }
            Msg::InsertSnippet(index) => {
                let Some(snippet) = self.workbench.snippets.get(index) else { return Task::none() };
                let sql = snippet.sql.clone();
                self.editor.perform(text_editor::Action::Edit(text_editor::Edit::Paste(std::sync::Arc::new(sql))));
                iced::widget::operation::focus(crate::views::query::editor_id())
            }
            Msg::DeleteSnippet(index) => {
                if index < self.workbench.snippets.len() {
                    self.workbench.snippets.remove(index);
                }
                self.write_snippets()
            }
            Msg::Explain(analyze) => {
                let text = self.editor.text();
                let cursor = self.editor.cursor().position;
                let Some(span) = sqllex::statement_span(&text, cursor.line, cursor.column) else {
                    self.status = Status::Failed("there is no statement under the cursor".into());
                    return Task::none();
                };
                let origin = span.start;
                let sql = &text[span];
                if analyze && !reads_only(sql) {
                    self.status = Status::Failed(
                        "ANALYZE runs what it explains, and this statement writes: use EXPLAIN".into(),
                    );
                    return Task::none();
                }
                let prefix = if analyze { "EXPLAIN ANALYZE " } else { "EXPLAIN " };
                self.run_text(format!("{prefix}{sql}"), origin, prefix.len())
            }
            Msg::QueryCell(result, row, column) => {
                let Some(Outcome::Rows(grid)) = self.results.get(result) else { return Task::none() };
                self.workbench.cell =
                    CellView::new(grid, row, column, format!("result {} · row {}", result + 1, row + 1));
                Task::none()
            }
            Msg::DataCell(row, column) => {
                let first = self.data_shown.page * self.data_shown.size.unwrap_or(self.page_size);
                let place = format!(
                    "{} · row {}",
                    self.selected_table.as_deref().unwrap_or_default(),
                    first + row + 1
                );
                self.workbench.cell = CellView::new(&self.data, row, column, place);
                Task::none()
            }
            Msg::CellShow(show) => {
                if let Some(cell) = &mut self.workbench.cell {
                    cell.show = show;
                    cell.lay_out();
                }
                Task::none()
            }
            Msg::CellAction(action) => {
                // To select and copy from, never to change.
                if let Some(cell) = &mut self.workbench.cell
                    && !action.is_edit()
                {
                    cell.content.perform(action);
                }
                Task::none()
            }
            Msg::CopyCell => {
                let Some(cell) = &self.workbench.cell else { return Task::none() };
                let said = if cell.show == CellShow::Record { "row copied" } else { "value copied" };
                Task::batch([
                    iced::clipboard::write(cell.text()),
                    Task::done(Message::Copied(said.to_string())),
                ])
            }
            Msg::CloseCell => {
                self.workbench.cell = None;
                Task::none()
            }
            Msg::Suggest(on) => {
                self.workbench.suggest = on;
                self.completions.clear();
                Task::none()
            }
            Msg::MoveSuggestion(by) => {
                let count = self.completions.len();
                if count > 0 {
                    let at = self.workbench.suggestion as isize + by;
                    self.workbench.suggestion = at.rem_euclid(count as isize) as usize;
                }
                Task::none()
            }
            Msg::Accept => match self.completions.get(self.workbench.suggestion).cloned() {
                Some(choice) => self.step(Message::ApplyCompletion(choice)),
                None => {
                    self.editor.perform(text_editor::Action::Edit(text_editor::Edit::Indent));
                    Task::none()
                }
            },
            Msg::Dismiss => {
                if self.palette.is_some() {
                    self.palette = None;
                } else if self.modal.is_some() {
                    return self.step(Message::ModalCancel);
                } else if !self.completions.is_empty() {
                    self.completions.clear();
                } else if self.editing.is_some() {
                    self.editing = None;
                } else {
                    self.workbench.cell = None;
                }
                Task::none()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Clearing, formatting and typing can be taken back, tab by tab, and a
    /// closed tab opened again.
    #[test]
    fn what_was_in_the_editor_can_be_had_back() {
        use text_editor::{Action, Edit};
        let (mut studio, _) = Studio::new(None);
        studio.editor = text_editor::Content::with_text("select 1");
        let go = |studio: &mut Studio, msg: Message| {
            let _ = studio.update(msg);
            studio.editor.text().trim_end().to_string()
        };
        assert_eq!(go(&mut studio, Message::ClearEditor), "");
        assert_eq!(go(&mut studio, send(Msg::Undo)), "select 1");
        assert_eq!(go(&mut studio, send(Msg::Redo)), "");
        assert_eq!(go(&mut studio, send(Msg::Undo)), "select 1");

        // Letters typed in one go are one step.
        for c in ['a', 'b', 'c'] {
            go(&mut studio, Message::EditorAction(Action::Edit(Edit::Insert(c))));
        }
        assert!(studio.editor.text().contains("abc"));
        assert_eq!(go(&mut studio, send(Msg::Undo)), "select 1");

        // Each tab has its own.
        go(&mut studio, send(Msg::New));
        assert!(!studio.workbench.can_undo());
        go(&mut studio, send(Msg::Switch(0)));
        assert_eq!(studio.editor.text().trim_end(), "select 1");

        go(&mut studio, send(Msg::CloseThis));
        assert_eq!(go(&mut studio, send(Msg::Reopen)), "select 1");
    }

    fn plan(lines: &[&str]) -> Grid {
        Grid {
            columns: vec!["QUERY PLAN".to_string()],
            rows: lines.iter().map(|l| vec![Some(l.to_string())]).collect(),
            tag: String::new(),
            total: None,
        }
    }

    fn sent(sql: &str, origin: usize) -> Sent {
        Sent { doc: 1, origin, added: 0, sql: sql.to_string() }
    }

    #[test]
    fn an_error_is_placed_in_the_tab_and_not_in_what_was_sent() {
        let doc = "select 1;\nselect é, nope from t";
        let sql = "select é, nope from t";
        // PostgreSQL counts characters: nope is the 11th.
        let info = ErrorInfo { position: Some(11), ..ErrorInfo::default() };
        let fault = locate(doc, &sent(sql, 10), "column \"nope\" does not exist", info);
        assert_eq!(fault.at, Some((1, 11)), "the byte column, past the two-byte é");
        assert!(!fault.guessed);
    }

    #[test]
    fn a_position_the_protocol_leaves_out_is_found_by_name() {
        let sql = "select 'nope', t.nope from t";
        let fault = locate(sql, &sent(sql, 0), "column \"t.nope\" does not exist", ErrorInfo::default());
        assert_eq!(fault.at, Some((0, 17)), "the name, not the string that spells it");
        assert!(fault.guessed);
        let nothing = locate(sql, &sent(sql, 0), "division by zero", ErrorInfo::default());
        assert_eq!((nothing.at, nothing.guessed), (None, false));
    }

    #[test]
    fn analyze_is_only_for_what_reads() {
        for reads in ["select 1", "-- x\nSELECT * FROM t", "with a as (select 1) select * from a", "values (1)"] {
            assert!(reads_only(reads), "{reads}");
        }
        for writes in [
            "delete from t",
            "with d as (delete from t returning *) select * from d",
            "select * into u from t",
            "explain select 1",
            "",
        ] {
            assert!(!reads_only(writes), "{writes}");
        }
        assert!(safe_again("EXPLAIN ANALYZE SELECT 1") && safe_again("EXPLAIN SELECT 1") && safe_again("SELECT 1"));
        assert!(!safe_again("EXPLAIN ANALYZE DELETE FROM t") && !safe_again("EXPLAIN SELECT 1; DROP TABLE t"));
    }

    #[test]
    fn a_plan_of_either_server_is_read() {
        let ours = parse_plan(&plan(&[
            "Limit: 3",
            "  Sort",
            "    Sort Key: c.id",
            "    Hash Join",
            "      Scan on carts c",
            "        Scan Filter: (id > 3)",
            "Actual: 1 rows",
            "Execution Time: 5.401 ms",
        ]))
        .unwrap();
        assert_eq!(
            ours.iter().map(|l| (l.depth, l.node)).collect::<Vec<_>>(),
            [(0, true), (1, true), (2, false), (2, true), (3, true), (4, false), (0, false), (0, false)]
        );

        let theirs = parse_plan(&plan(&[
            "Limit  (cost=0.15..0.25 rows=3 width=8) (actual time=0.010..0.012 rows=3 loops=1)",
            "  ->  Index Scan using t_pkey on t  (cost=0.15..80.00 rows=2550 width=8) (actual time=0.009..0.020 rows=3 loops=2)",
            "        Index Cond: (id > 3)",
            "Planning Time: 0.060 ms",
        ]))
        .unwrap();
        assert_eq!(theirs[0].text, "Limit");
        assert_eq!(theirs[0].estimate, "cost=0.15..0.25 rows=3 width=8");
        assert_eq!((theirs[1].depth, theirs[1].node), (1, true));
        assert_eq!(theirs[1].ms, Some(0.04), "the time is per loop");
        assert_eq!((theirs[2].depth, theirs[2].node), (2, false));
        assert!(!theirs[3].node);
        assert!(parse_plan(&Grid::default()).is_none());
    }

    #[test]
    fn a_value_is_told_by_its_shape() {
        assert_eq!(ValueKind::of(None), ValueKind::Null);
        assert_eq!(ValueKind::of(Some("")), ValueKind::Empty);
        assert_eq!(ValueKind::of(Some(r#"{"a": 1}"#)), ValueKind::Json);
        assert_eq!(ValueKind::of(Some("{1,2,3}")), ValueKind::Text, "an array, not an object");
        assert_eq!(ValueKind::of(Some("\\x00ff")), ValueKind::Bytes(2));
        assert_eq!(ValueKind::of(Some("\\xyz")), ValueKind::Text);
        assert_eq!(ValueKind::of(Some("12")), ValueKind::Text);
    }

    /// Read into a float and written back, the first number is another one.
    #[test]
    fn json_is_indented_without_being_changed() {
        assert_eq!(
            indent_json(r#"{"n":12345678901234567890.10,"s":"a,{\"b","e":[],"o":{ },"l":[1,true]}"#),
            "{\n  \"n\": 12345678901234567890.10,\n  \"s\": \"a,{\\\"b\",\n  \"e\": [],\n  \"o\": {},\n  \"l\": [\n    1,\n    true\n  ]\n}"
        );
    }

    #[test]
    fn bytes_are_dumped_sixteen_a_line() {
        let dump = hex_dump("\\x48656c6c6f00");
        assert_eq!(dump, format!("00000000  48 65 6c 6c 6f 00        {}Hello.\n", " ".repeat(25)));
        let long = format!("\\x{}", "41".repeat(DUMPED + 5));
        assert!(hex_dump(&long).ends_with("… 5 more bytes; RAW has them all\n"));
    }

    #[test]
    fn a_result_is_named_for_the_one_table_it_reads() {
        assert_eq!(read_table("select * from Users where id = 1").as_deref(), Some("users"));
        assert_eq!(read_table("select (select 1 from x) from public.\"My T\" m").as_deref(), Some("My T"));
        assert_eq!(read_table("select * from a join b on true"), None);
        assert_eq!(read_table("select * from a, b"), None);
        assert_eq!(read_table("show tables"), None);
        assert_eq!(read_table("select 1"), None);
    }

    #[test]
    fn a_find_matches_any_column_and_null() {
        let grid = Grid {
            columns: vec!["a".into(), "b".into()],
            rows: vec![
                vec![Some("Alpha".into()), None],
                vec![Some("beta".into()), Some("ALPINE".into())],
                vec![Some("x".into()), Some("y".into())],
            ],
            tag: String::new(),
            total: None,
        };
        assert_eq!(matching(&grid, "alp"), Some(vec![0, 1]));
        assert_eq!(matching(&grid, "null"), Some(vec![0]));
        assert_eq!(matching(&grid, "  "), None);
    }

    /// Each tab keeps its own text, results and error, and a run that ends
    /// after its tab was left is filed there and not on the one on screen.
    #[test]
    fn tabs_keep_their_own_work() {
        let (mut studio, _) = Studio::new(None);
        studio.editor = text_editor::Content::with_text("select 1");
        let first = studio.workbench.doc().id;
        let _ = studio.update_workbench(Msg::New);
        assert_eq!(studio.editor.text().trim(), "");
        studio.editor = text_editor::Content::with_text("select 2");

        studio.finish_run(
            Some(Sent { doc: first, origin: 0, added: 0, sql: "select 1".into() }),
            Err("no".into()),
            ErrorInfo::default(),
            Vec::new(),
            Duration::ZERO,
        );
        assert!(studio.query_error.is_none(), "it is the other tab's");
        let _ = studio.update_workbench(Msg::Switch(0));
        assert_eq!(studio.query_error.as_deref(), Some("no"));
        assert_eq!(studio.editor.text().trim(), "select 1");

        let _ = studio.update_workbench(Msg::Close(0));
        assert_eq!(studio.workbench.docs.len(), 1);
        assert_eq!(studio.editor.text().trim(), "select 2");
        let _ = studio.update_workbench(Msg::Close(0));
        assert_eq!(studio.workbench.docs.len(), 1, "there is always one");
        assert_eq!(studio.editor.text().trim(), "");
    }

    #[test]
    fn the_history_survives_a_restart() {
        let entry = HistoryEntry {
            sql: "select 1".into(),
            elapsed: Duration::from_millis(12),
            at: Instant::now(),
            outcome: RunOutcome::Ok { statements: 1, rows: 3, affected: 0 },
        };
        let failed = HistoryEntry { outcome: RunOutcome::Failed("no".into()), ..entry.clone() };
        for entry in [entry, failed] {
            let text = serde_json::to_string(&saved(&entry)).unwrap();
            let back = restored(serde_json::from_str(&text).unwrap());
            assert_eq!((back.sql, back.elapsed, back.outcome), (entry.sql, entry.elapsed, entry.outcome));
        }
    }

    #[test]
    fn saved_work_is_read_back_and_private() {
        let dir = std::env::temp_dir().join(format!("rdb-studio-work-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = HistoryFile {
            keep: true,
            entries: vec![SavedEntry {
                sql: "select 7".into(),
                at: 0,
                elapsed_ms: 1,
                error: None,
                statements: 1,
                rows: 1,
                affected: 0,
            }],
        };
        crate::profiles::write_private(&dir.join(HISTORY), &serde_json::to_string(&file).unwrap()).unwrap();
        let snippets = vec![Snippet { name: "one".into(), sql: "select 1".into() }];
        crate::profiles::write_private(&dir.join(SNIPPETS), &serde_json::to_string(&snippets).unwrap()).unwrap();

        let (mut studio, _) = Studio::new(None);
        assert!(!studio.workbench.unwritten(), "a console not launched writes nothing");
        studio.open_work(dir.clone());
        assert_eq!(studio.history[0].sql, "select 7");
        assert_eq!(studio.workbench.snippets, snippets);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

//! Logical replication on the wire (docs/logical-replication.md): the
//! publication statements, the slot functions, and the walsender commands
//! (`IDENTIFY_SYSTEM`, `CREATE_REPLICATION_SLOT`, `DROP_REPLICATION_SLOT`,
//! `START_REPLICATION … LOGICAL`), which stream a slot's transactions as
//! `pgoutput` or `test_decoding` messages.
//!
//! The commands and the slot functions are read from a simple query only,
//! on any connection (PostgreSQL wants `replication=database` in the
//! startup packet; here that parameter is accepted and not required).

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use rclite::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use super::{SessionState, fail_statement, send_command_complete, send_data_row, send_message, send_ready_for_query, send_row_description};
use crate::core::cdc;
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::rql::publications::{self, Publication};

/// How often a quiet stream tells its consumer it is alive.
const KEEPALIVE: Duration = Duration::from_secs(10);
/// How long a consumer may take nothing that is sent to it, PostgreSQL's
/// `wal_sender_timeout`. A stream that waited for ever kept its slot
/// `active`, so the consumer could not come back to it.
const STALLED: Duration = Duration::from_secs(60);
/// How long a stream trusts the publications it read.
const PUBLICATION_REFRESH: Duration = Duration::from_secs(5);
/// Microseconds between the Unix epoch and PostgreSQL's (2000-01-01).
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

const SLOT_FUNCTIONS: [&str; 4] = [
    "pg_create_logical_replication_slot",
    "pg_drop_replication_slot",
    "pg_logical_slot_get_changes",
    "pg_logical_slot_peek_changes",
];

/// Whether a simple query is a walsender command or a slot function call.
pub(super) fn is_command(query: &str) -> bool {
    let trimmed = query.trim_start();
    let first = trimmed.split(|c: char| c.is_whitespace() || c == ';').next().unwrap_or("");
    if ["IDENTIFY_SYSTEM", "CREATE_REPLICATION_SLOT", "DROP_REPLICATION_SLOT", "START_REPLICATION", "TIMELINE_HISTORY"]
        .iter()
        .any(|c| first.eq_ignore_ascii_case(c))
    {
        return true;
    }
    first.eq_ignore_ascii_case("SELECT")
        && trimmed.len() < 4096
        // One scan for what all four names share, before the four.
        && crate::core::sql_scan::contains_ignore_ascii_case(trimmed, b"_slot")
        && SLOT_FUNCTIONS.iter().any(|f| crate::core::sql_scan::contains_ignore_ascii_case(trimmed, f.as_bytes()))
}

/// `CREATE | ALTER | DROP PUBLICATION`.
pub(super) async fn handle_publication<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<publications::Statement, String>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err(message) => return fail_statement(state, stream, "42601", &message).await,
    };
    if !state.principal.may_administer() {
        return fail_statement(state, stream, "42501", "permission denied: a publication is created and changed by a superuser").await;
    }
    match publications::apply(database, statement, state.current_tx()).await {
        Ok(tag) => send_command_complete(stream, tag).await,
        Err((code, message)) => fail_statement(state, stream, code, &message).await,
    }
}

/// The words of a command: bare words, quoted strings (their text) and
/// punctuation, each as one item.
fn words(text: &str) -> Vec<String> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'\'' || c == b'"' {
            let mut j = i + 1;
            let mut word = Vec::new();
            while j < b.len() {
                if b[j] == c {
                    if b.get(j + 1) == Some(&c) {
                        word.push(c);
                        j += 2;
                        continue;
                    }
                    break;
                }
                word.push(b[j]);
                j += 1;
            }
            out.push(String::from_utf8_lossy(&word).into_owned());
            i = j + 1;
        } else if c.is_ascii_alphanumeric() || c == b'_' || c == b'/' || c == b'.' {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'/' || b[i] == b'.') {
                i += 1;
            }
            out.push(text[start..i].to_string());
        } else {
            out.push((c as char).to_string());
            i += 1;
        }
    }
    out
}

async fn text_rows<S>(stream: &mut S, columns: &[&str], rows: &[Vec<Option<String>>]) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let fields: Vec<(&str, DbType)> = columns.iter().map(|c| (*c, DbType::STRING)).collect();
    send_row_description(stream, &fields, &[]).await?;
    for row in rows {
        let cells: Vec<Option<&[u8]>> = row.iter().map(|c| c.as_deref().map(str::as_bytes)).collect();
        send_data_row(stream, &cells).await?;
    }
    Ok(())
}

/// Runs a walsender command or a slot function, and ends with
/// `ReadyForQuery`.
pub(super) async fn handle_command<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, query: &str) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let ran = run_command(database, state, stream, query).await?;
    if let Err((code, message)) = ran {
        fail_statement(state, stream, code, &message).await?;
    }
    let status = state.ready_status();
    send_ready_for_query(stream, status).await
}

type Refusal = (&'static str, String);

async fn run_command<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, query: &str) -> io::Result<Result<(), Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let text = query.trim().trim_end_matches(';').trim();
    let w = words(text);
    let word = |i: usize| w.get(i).map(String::as_str).unwrap_or("");
    let is = |i: usize, k: &str| word(i).eq_ignore_ascii_case(k);
    if !state.principal.may_administer() {
        return Ok(Err(("42501", "permission denied: replication slots are used by a superuser".to_string())));
    }
    if is(0, "IDENTIFY_SYSTEM") {
        let row = vec![
            Some(format!("{}", 7_000_000_000_000_000_000u64 + (database.id % 1_000_000))),
            Some("1".to_string()),
            Some(cdc::lsn_text(cdc::position())),
            Some(database.name.clone()),
        ];
        text_rows(stream, &["systemid", "timeline", "xlogpos", "dbname"], &[row]).await?;
        send_command_complete(stream, "IDENTIFY_SYSTEM").await?;
        return Ok(Ok(()));
    }
    if is(0, "TIMELINE_HISTORY") {
        return Ok(Err(("0A000", "TIMELINE_HISTORY is not supported: there is one timeline".to_string())));
    }
    if is(0, "CREATE_REPLICATION_SLOT") {
        let name = word(1).to_string();
        let mut at = 2;
        let temporary = is(at, "TEMPORARY");
        if temporary {
            at += 1;
        }
        if !is(at, "LOGICAL") {
            return Ok(Err(("0A000", "only logical replication slots are supported".to_string())));
        }
        let plugin = word(at + 1).to_string();
        let slot = match make_slot(database, state, text, &name, &plugin, temporary).await {
            Ok(slot) => slot,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let row = vec![Some(slot.name.clone()), Some(cdc::lsn_text(slot.created_at)), None, Some(slot.plugin.clone())];
        text_rows(stream, &["slot_name", "consistent_point", "snapshot_name", "output_plugin"], &[row]).await?;
        send_command_complete(stream, "CREATE_REPLICATION_SLOT").await?;
        return Ok(Ok(()));
    }
    if is(0, "DROP_REPLICATION_SLOT") {
        return Ok(match cdc::drop_slot(database.id, word(1)) {
            Ok(()) => {
                send_command_complete(stream, "DROP_REPLICATION_SLOT").await?;
                Ok(())
            }
            Err(e) => Err((if e.contains("is active") { "55006" } else { "42704" }, e)),
        });
    }
    if is(0, "START_REPLICATION") {
        if !is(1, "SLOT") {
            return Ok(Err(("0A000", "physical replication is not supported: START_REPLICATION SLOT name LOGICAL …".to_string())));
        }
        let name = word(2).to_string();
        if !is(3, "LOGICAL") {
            return Ok(Err(("0A000", "only logical replication is supported".to_string())));
        }
        let Some(from) = cdc::parse_lsn(word(4)) else {
            return Ok(Err(("42601", "START_REPLICATION … LOGICAL is followed by a position, X/X".to_string())));
        };
        // `(name 'value', …)`.
        let mut options: HashMap<String, String> = HashMap::new();
        let mut at = 5;
        if is(at, "(") {
            at += 1;
            while at < w.len() && !is(at, ")") {
                if is(at, ",") {
                    at += 1;
                    continue;
                }
                let key = word(at).to_ascii_lowercase();
                let value = if at + 1 < w.len() && !is(at + 1, ",") && !is(at + 1, ")") {
                    at += 1;
                    word(at).to_string()
                } else {
                    String::new()
                };
                options.insert(key, value);
                at += 1;
            }
        }
        return stream_slot(database, state, stream, &name, from, &options).await;
    }
    // The slot functions.
    slot_function(database, state, stream, text).await
}

/// A slot that is there while another is made, and goes with this.
struct Meanwhile(std::sync::Arc<cdc::Slot>);

impl Meanwhile {
    /// Nobody reads it, and nobody else drops it.
    fn new(database: &Arc<Database>, name: &str, plugin: &str) -> Result<Self, String> {
        let slot = cdc::create_slot(name, plugin, database.id, &database.name, Some(database.transactions.clone()), None)?;
        slot.streaming.store(true, std::sync::atomic::Ordering::Release);
        Ok(Meanwhile(slot))
    }
}

impl Drop for Meanwhile {
    fn drop(&mut self) {
        self.0.streaming.store(false, std::sync::atomic::Ordering::Release);
        let _ = cdc::drop_slot(self.0.database, &self.0.name);
    }
}

/// Creates a slot once every transaction that had written before is over, as
/// PostgreSQL does. What one wrote while the database had no slot was kept
/// nowhere: committed after the slot was there, it was not streamed, nor was
/// it in the tables a consumer had copied by then.
///
/// While it waits, a temporary slot of that name has the changes gathered of
/// whoever writes from now on. The slot itself begins after the wait, so it is
/// given no transaction in part, and a durable one is not left behind half
/// made.
async fn make_slot(
    database: &Arc<Database>,
    state: &SessionState,
    text: &str,
    name: &str,
    plugin: &str,
    temporary: bool,
) -> Result<std::sync::Arc<cdc::Slot>, Refusal> {
    // It would wait for itself.
    if state.transaction.as_ref().is_some_and(|t| database.transactions.wrote_family(t.id)) {
        return Err(("25001", "cannot create logical replication slot in transaction that has performed writes".to_string()));
    }
    let refused = |e: String| (if e.contains("already exists") { "42710" } else { "42602" }, e);
    let first = Meanwhile::new(database, name, plugin).map_err(refused)?;
    writers_ended(database, state, text).await?;
    // From one slot to the other the gathering must not stop.
    static BETWEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let _between = loop {
        let n = BETWEEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match Meanwhile::new(database, &format!("rdb_slot_in_making_{n}"), plugin) {
            Ok(slot) => break slot,
            Err(e) if e.contains("already exists") => {}
            Err(e) => return Err(refused(e)),
        }
    };
    drop(first);
    let transactions = Some(database.transactions.clone());
    let slot = cdc::create_slot(name, plugin, database.id, &database.name, transactions, durable_dir(database, temporary)).map_err(refused)?;
    cdc::earlier_decided(&slot).await;
    Ok(slot)
}

/// Waits until every transaction of `database` that has written is over, a
/// prepared one included; a cancel, `statement_timeout`, `lock_timeout` or the
/// client's leaving ends the wait.
async fn writers_ended(database: &Arc<Database>, state: &SessionState, text: &str) -> Result<(), Refusal> {
    use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel, tripped};
    let transactions = &database.transactions;
    let writers = transactions.open_writers();
    if writers.is_empty() {
        return Ok(());
    }
    let mut signal = StatementCancel::new(super::statement_deadline(state, text));
    if let Some(watch) = super::PEER_WATCH.try_with(|w| w.clone()).ok().flatten() {
        signal = signal.watching(Box::new(move || watch.gone()));
    }
    let signal = std::sync::Arc::new(signal);
    let _published = super::SESSION_CANCEL
        .try_with(|session| {
            session.statement_started(text);
            session.publish(signal.clone())
        })
        .ok();
    let limit = state.lock_timeout_ms.filter(|ms| *ms > 0).map(Duration::from_millis);
    let since = Instant::now();
    let ended = STATEMENT_CANCEL.scope(signal, async {
        let watch = transactions.watch_ends();
        for writer in writers {
            loop {
                let notified = watch.notified();
                tokio::pin!(notified);
                // Before the question, so an end in between is not missed.
                notified.as_mut().enable();
                if !transactions.unfinished(writer) {
                    break;
                }
                if let Some(reason) = tripped() {
                    return Err(reason.eval_error().as_str().to_string());
                }
                if limit.is_some_and(|limit| since.elapsed() >= limit) {
                    return Err(format!("canceling statement due to lock timeout (waiting for transaction {writer} to end)"));
                }
                tokio::select! {
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
        Ok(())
    });
    ended.await.map_err(|e| (super::sqlstate_for(&e), e))
}

/// Where a durable slot of `database` keeps itself; `None` for a temporary
/// one, and for every slot of a database in memory.
fn durable_dir(database: &Arc<Database>, temporary: bool) -> Option<std::path::PathBuf> {
    if temporary {
        return None;
    }
    database.location.as_deref().map(|l| std::path::Path::new(l).join("rdb_cdc"))
}

/// The arguments of the first call of `function` in `text`, as words.
fn call_arguments(text: &str, function: &str) -> Option<Vec<String>> {
    let lower = text.to_ascii_lowercase();
    let at = lower.find(function)?;
    let rest = &text[at + function.len()..];
    let rest = rest.trim_start().strip_prefix('(')?;
    let mut depth = 1;
    let mut end = None;
    let mut quote = false;
    for (i, c) in rest.char_indices() {
        match c {
            '\'' => quote = !quote,
            '(' if !quote => depth += 1,
            ')' if !quote => {
                depth -= 1;
                if depth == 0 {
                    end = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }
    Some(words(&rest[..end?]).into_iter().filter(|w| w != ",").collect())
}

async fn slot_function<S>(database: &Arc<Database>, state: &SessionState, stream: &mut S, text: &str) -> io::Result<Result<(), Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some(args) = call_arguments(text, "pg_create_logical_replication_slot") {
        let (Some(name), Some(plugin)) = (args.first(), args.get(1)) else {
            return Ok(Err(("42883", "pg_create_logical_replication_slot(slot_name, plugin [, temporary])".to_string())));
        };
        let temporary = args.get(2).is_some_and(|t| matches!(t.to_ascii_lowercase().as_str(), "true" | "t" | "on" | "yes" | "1"));
        return Ok(match make_slot(database, state, text, name, plugin, temporary).await {
            Ok(slot) => {
                let row = vec![Some(slot.name.clone()), Some(cdc::lsn_text(slot.created_at))];
                text_rows(stream, &["slot_name", "lsn"], &[row]).await?;
                send_command_complete(stream, "SELECT 1").await?;
                Ok(())
            }
            Err(refusal) => Err(refusal),
        });
    }
    if let Some(args) = call_arguments(text, "pg_drop_replication_slot") {
        let Some(name) = args.first() else {
            return Ok(Err(("42883", "pg_drop_replication_slot(slot_name)".to_string())));
        };
        return Ok(match cdc::drop_slot(database.id, name) {
            Ok(()) => {
                text_rows(stream, &["pg_drop_replication_slot"], &[vec![Some(String::new())]]).await?;
                send_command_complete(stream, "SELECT 1").await?;
                Ok(())
            }
            Err(e) => Err((if e.contains("is active") { "55006" } else { "42704" }, e)),
        });
    }
    let (args, consume) = match call_arguments(text, "pg_logical_slot_get_changes") {
        Some(args) => (args, true),
        None => match call_arguments(text, "pg_logical_slot_peek_changes") {
            Some(args) => (args, false),
            None => return Ok(Err(("42601", "the slot function call could not be read".to_string()))),
        },
    };
    let Some(name) = args.first() else {
        return Ok(Err(("42883", "pg_logical_slot_get_changes(slot_name, upto_lsn, upto_nchanges)".to_string())));
    };
    let Some(slot) = cdc::slot(database.id, name) else {
        return Ok(Err(("42704", format!("replication slot \"{name}\" does not exist"))));
    };
    if slot.streaming.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(Err(("55006", format!("replication slot \"{name}\" is active"))));
    }
    let upto_changes: Option<usize> = args.get(2).and_then(|n| n.parse().ok());
    // The select list: `*`, or the columns by name.
    let lower = text.to_ascii_lowercase();
    let list = lower.strip_prefix("select").and_then(|r| r.split(" from ").next()).unwrap_or("*").trim().to_string();
    let all = ["lsn", "xid", "data"];
    let picked: Vec<usize> = if list == "*" || list.is_empty() {
        vec![0, 1, 2]
    } else {
        let mut picked = Vec::new();
        for item in list.split(',') {
            match all.iter().position(|c| *c == item.trim()) {
                Some(i) => picked.push(i),
                None => {
                    return Ok(Err((
                        "0A000",
                        format!("the select list over a slot's changes is * or of lsn, xid and data; \"{}\" is neither", item.trim()),
                    )));
                }
            }
        }
        picked
    };
    // What is committed now, sent as it is read: a slot may be far behind,
    // and one transaction of it larger than memory.
    let horizon = slot.horizon();
    let mut batch = match slot.pending(0, 64) {
        Ok(t) => t,
        Err(e) => return Ok(Err(("55000", e))),
    };
    let names: Vec<&str> = picked.iter().map(|i| all[*i]).collect();
    text_rows(stream, &names, &[]).await?;
    let mut sent = 0usize;
    let mut confirmed = None;
    'read: while !batch.is_empty() {
        for t in &batch {
            if t.lsn > horizon {
                break 'read;
            }
            let lsn = cdc::lsn_text(t.lsn);
            let xid = t.xid.to_string();
            let begin = [format!("BEGIN {}", t.xid)];
            sent += slot_lines(stream, &picked, &lsn, &xid, &begin).await?;
            let mut changes = t.read();
            loop {
                let block = match changes.next_block() {
                    Ok(Some(block)) => block,
                    Ok(None) => break,
                    Err(e) => return Ok(Err(("58030", unreadable(name, &e)))),
                };
                for some in block.chunks(256) {
                    if let Err(e) = crate::core::cancel::go_on() {
                        return Ok(Err(("57014", e)));
                    }
                    let lines: Vec<String> = some.iter().map(cdc::text_change).collect();
                    sent += slot_lines(stream, &picked, &lsn, &xid, &lines).await?;
                }
            }
            let commit = [format!("COMMIT {}", t.xid)];
            sent += slot_lines(stream, &picked, &lsn, &xid, &commit).await?;
            confirmed = Some(t.lsn + 1);
            if upto_changes.is_some_and(|n| sent >= n) {
                break 'read;
            }
        }
        let Some(from) = confirmed else { break };
        batch = match slot.pending(from, 64) {
            Ok(t) => t,
            Err(e) => return Ok(Err(("55000", e))),
        };
    }
    send_command_complete(stream, &format!("SELECT {sent}")).await?;
    if consume && let Some(position) = confirmed {
        slot.confirm(position);
    }
    Ok(Ok(()))
}

fn unreadable(name: &str, e: &io::Error) -> String {
    format!("replication slot \"{name}\": its change stream spool could not be read: {e}")
}

/// Sends `lines` of one transaction as rows of the `picked` columns, and
/// says how many there were.
async fn slot_lines<S>(stream: &mut S, picked: &[usize], lsn: &str, xid: &str, lines: &[String]) -> io::Result<usize>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    for data in lines {
        let full = [lsn.as_bytes(), xid.as_bytes(), data.as_bytes()];
        let cells: Vec<Option<&[u8]>> = picked.iter().map(|i| Some(full[*i])).collect();
        send_data_row(stream, &cells).await?;
    }
    Ok(lines.len())
}

/// Marks a slot as streaming for as long as it lives.
struct Streaming(std::sync::Arc<cdc::Slot>);

impl Drop for Streaming {
    fn drop(&mut self) {
        self.0.streaming.store(false, std::sync::atomic::Ordering::Release);
    }
}

fn now_pg_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
        - PG_EPOCH_MICROS
}

/// A connection whose writes fail once the other side has taken nothing for
/// `limit`. The clock starts when a write has to wait, and again after each
/// one that got through, so a slow consumer of a large row is not stalled.
struct Unstalled<'a, S> {
    inner: &'a mut S,
    limit: Duration,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<'a, S> Unstalled<'a, S> {
    fn new(inner: &'a mut S, limit: Duration) -> Self {
        Self { inner, limit, deadline: None }
    }

    fn judged<T>(&mut self, cx: &mut Context<'_>, polled: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            self.deadline = None;
            return polled;
        }
        let limit = self.limit;
        match self.deadline.get_or_insert_with(|| Box::pin(tokio::time::sleep(limit))).as_mut().poll(cx) {
            Poll::Ready(()) => {
                Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, "the replication consumer has stopped reading")))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Unstalled<'_, S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Unstalled<'_, S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut *self.inner).poll_write(cx, buf);
        self.judged(cx, polled)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut *self.inner).poll_flush(cx);
        self.judged(cx, polled)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut *self.inner).poll_shutdown(cx);
        self.judged(cx, polled)
    }
}

/// `CopyData('w' ‖ start ‖ end ‖ clock ‖ data)`.
async fn send_wal<S>(stream: &mut S, start: u64, end: u64, data: &[u8]) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::with_capacity(25 + data.len());
    payload.push(b'w');
    payload.extend_from_slice(&start.to_be_bytes());
    payload.extend_from_slice(&end.to_be_bytes());
    payload.extend_from_slice(&now_pg_micros().to_be_bytes());
    payload.extend_from_slice(data);
    send_message(stream, b'd', &payload).await
}

async fn send_keepalive<S>(stream: &mut S, end: u64) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::with_capacity(18);
    payload.push(b'k');
    payload.extend_from_slice(&end.to_be_bytes());
    payload.extend_from_slice(&now_pg_micros().to_be_bytes());
    payload.push(0);
    send_message(stream, b'd', &payload).await?;
    stream.flush().await
}

/// The publications a stream was started over.
async fn wanted_publications(database: &Arc<Database>, names: &[String]) -> Result<Vec<Publication>, Refusal> {
    let all = publications::load(database, None).await.map_err(|e| ("XX000", e))?;
    names
        .iter()
        .map(|n| all.iter().find(|p| p.name == *n).cloned().ok_or_else(|| ("42704", format!("publication \"{n}\" does not exist"))))
        .collect()
}

/// What the consumer sent while the stream ran.
enum FromClient {
    /// A standby status: the position it has flushed, and whether it asks
    /// for a reply.
    Status { flushed: u64, reply: bool },
    Done,
    Terminate,
    Other,
}

/// Takes one whole frame off the front of `buffer`, if one is there.
fn take_frame(buffer: &mut Vec<u8>) -> Option<FromClient> {
    if buffer.len() < 5 {
        return None;
    }
    let len = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;
    if len < 4 || buffer.len() < 1 + len {
        return None;
    }
    let tag = buffer[0];
    let payload: Vec<u8> = buffer[5..1 + len].to_vec();
    buffer.drain(..1 + len);
    Some(match tag {
        b'd' if payload.first() == Some(&b'r') && payload.len() >= 34 => FromClient::Status {
            flushed: u64::from_be_bytes(payload[9..17].try_into().expect("eight bytes")),
            reply: payload[33] != 0,
        },
        b'c' => FromClient::Done,
        b'X' => FromClient::Terminate,
        _ => FromClient::Other,
    })
}

/// `START_REPLICATION SLOT name LOGICAL from (options)`: streams until the
/// consumer ends the copy or the connection.
async fn stream_slot<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: &str,
    from: u64,
    options: &HashMap<String, String>,
) -> io::Result<Result<(), Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let _ = &state;
    let Some(slot) = cdc::slot(database.id, name) else {
        return Ok(Err(("42704", format!("replication slot \"{name}\" does not exist"))));
    };
    let binary = slot.plugin == "pgoutput";
    let publication_names: Vec<String> = options
        .get("publication_names")
        .map(|v| v.split(',').map(|n| n.trim().trim_matches('"').to_string()).filter(|n| !n.is_empty()).collect())
        .unwrap_or_default();
    if binary && publication_names.is_empty() {
        return Ok(Err(("22023", "the publication_names option is missing: (proto_version '1', publication_names 'name')".to_string())));
    }
    let mut published = match wanted_publications(database, &publication_names).await {
        Ok(p) => p,
        Err(e) => return Ok(Err(e)),
    };
    let mut published_at = Instant::now();
    if slot.streaming.swap(true, std::sync::atomic::Ordering::AcqRel) {
        return Ok(Err(("55006", format!("replication slot \"{name}\" is active"))));
    }
    let _streaming = Streaming(slot.clone());

    let stream = &mut Unstalled::new(stream, STALLED);
    // CopyBothResponse: text overall, no columns.
    send_message(stream, b'W', &[0, 0, 0]).await?;
    stream.flush().await?;

    let mut position = from.max(slot.confirmed());
    let mut told: HashMap<u32, std::sync::Arc<cdc::RelationDesc>> = HashMap::new();
    let mut inbox: Vec<u8> = Vec::new();
    let mut last_sent = Instant::now();
    loop {
        // Armed before the queue is read, so a transaction arriving between
        // the read and the wait wakes it.
        let woken = slot.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();

        let batch = match slot.pending(position, 64) {
            Ok(batch) => batch,
            Err(e) => return Ok(Err(("55000", e))),
        };
        if !batch.is_empty() {
            if binary && published_at.elapsed() > PUBLICATION_REFRESH {
                // A dropped publication stops carrying; a changed one
                // carries its new tables.
                if let Ok(all) = publications::load(database, None).await {
                    published = all.into_iter().filter(|p| publication_names.contains(&p.name)).collect();
                }
                published_at = Instant::now();
            }
            for t in &batch {
                let end = t.lsn + 1;
                let mut changes = t.read();
                // A transaction of which nothing is published is not begun.
                let mut begun = false;
                if !binary {
                    send_wal(stream, t.lsn, end, format!("BEGIN {}", t.xid).as_bytes()).await?;
                }
                loop {
                    let block = match changes.next_block() {
                        Ok(Some(block)) => block,
                        Ok(None) => break,
                        // Its end is not sent, so the consumer keeps none of it.
                        Err(e) => return Ok(Err(("58030", unreadable(name, &e)))),
                    };
                    for change in block.iter() {
                        if !binary {
                            send_wal(stream, t.lsn, end, cdc::text_change(change).as_bytes()).await?;
                            continue;
                        }
                        let rel = change.rel();
                        if !published.iter().any(|p| p.carries(&rel.name)) {
                            continue;
                        }
                        if !begun {
                            send_wal(stream, t.lsn, end, &cdc::pgoutput_begin(t)).await?;
                            begun = true;
                        }
                        if told.get(&rel.id).is_none_or(|known| **known != **rel) {
                            send_wal(stream, t.lsn, end, &cdc::pgoutput_relation(rel)).await?;
                            told.insert(rel.id, rel.clone());
                        }
                        send_wal(stream, t.lsn, end, &cdc::pgoutput_change(change)).await?;
                    }
                }
                if !binary {
                    send_wal(stream, end, end, format!("COMMIT {}", t.xid).as_bytes()).await?;
                } else if begun {
                    send_wal(stream, end, end, &cdc::pgoutput_commit(t)).await?;
                }
                position = end;
            }
            stream.flush().await?;
            last_sent = Instant::now();
        }
        // After a batch, what the consumer said meanwhile is read without
        // waiting: a busy stream must still take its confirmations, or the
        // slot would never be trimmed.
        let sent = !batch.is_empty();
        let quiet = if sent { Duration::ZERO } else { KEEPALIVE.saturating_sub(last_sent.elapsed()) };
        let mut chunk = [0u8; 4096];
        tokio::select! {
            biased;
            read = stream.read(&mut chunk) => {
                let n = read?;
                if n == 0 {
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the replication consumer closed the connection"));
                }
                inbox.extend_from_slice(&chunk[..n]);
                // A consumer sends status updates of a few dozen bytes. A
                // frame that never completes (a length under 4, or a huge
                // one) would otherwise be kept and grown for ever.
                if inbox.len() > 1 << 20 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "the replication consumer sent a frame that does not end"));
                }
            }
            _ = &mut woken => {}
            _ = tokio::time::sleep(quiet) => {
                if !sent {
                    send_keepalive(stream, position).await?;
                    last_sent = Instant::now();
                }
            }
        }
        while let Some(frame) = take_frame(&mut inbox) {
            match frame {
                FromClient::Status { flushed, reply } => {
                    // Never past what was sent: a consumer cannot confirm
                    // what it has not been given.
                    slot.confirm(flushed.min(position));
                    if reply {
                        send_keepalive(stream, position).await?;
                        last_sent = Instant::now();
                    }
                }
                FromClient::Done => {
                    send_message(stream, b'c', &[]).await?;
                    send_command_complete(stream, "COPY 0").await?;
                    return Ok(Ok(()));
                }
                FromClient::Terminate => {
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the replication consumer ended the session"));
                }
                FromClient::Other => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_are_recognised() {
        assert!(is_command("IDENTIFY_SYSTEM"));
        assert!(is_command("  start_replication slot s logical 0/0 (proto_version '1')"));
        assert!(is_command("SELECT * FROM pg_logical_slot_get_changes('s', NULL, NULL)"));
        assert!(is_command("select pg_drop_replication_slot('s');"));
        assert!(!is_command("SELECT * FROM pg_replication_slots"));
        assert!(!is_command("INSERT INTO t VALUES ('pg_drop_replication_slot')"));
        assert!(!is_command("CREATE PUBLICATION p"));
    }

    #[test]
    fn command_words_and_arguments() {
        assert_eq!(
            words("START_REPLICATION SLOT \"s1\" LOGICAL 1A/2B (proto_version '1', publication_names '\"a\",\"b\"')"),
            ["START_REPLICATION", "SLOT", "s1", "LOGICAL", "1A/2B", "(", "proto_version", "1", ",", "publication_names", "\"a\",\"b\"", ")"]
        );
        assert_eq!(
            call_arguments("SELECT * FROM pg_logical_slot_get_changes('s', NULL, 10)", "pg_logical_slot_get_changes"),
            Some(vec!["s".to_string(), "NULL".to_string(), "10".to_string()])
        );
        assert_eq!(call_arguments("SELECT 1", "pg_drop_replication_slot"), None);
    }

    #[tokio::test]
    async fn a_consumer_that_stops_reading_ends_the_stream() {
        let limit = Duration::from_millis(300);
        let (mut server, mut consumer) = tokio::io::duplex(1024);
        let mut stream = Unstalled::new(&mut server, limit);
        // Slow, over twice the limit in all, and read to the end.
        let reader = tokio::spawn(async move {
            let mut got = vec![0u8; 1024];
            for _ in 0..8 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                consumer.read_exact(&mut got).await.unwrap();
            }
            consumer
        });
        stream.write_all(&[7u8; 8 * 1024]).await.unwrap();
        let _consumer = reader.await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(20), stream.write_all(&[7u8; 8 * 1024])).await.expect("it waited on");
        assert_eq!(ended.unwrap_err().kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn frames_are_taken_whole() {
        let mut status = vec![b'd'];
        let mut payload = vec![b'r'];
        payload.extend_from_slice(&5u64.to_be_bytes());
        payload.extend_from_slice(&7u64.to_be_bytes());
        payload.extend_from_slice(&7u64.to_be_bytes());
        payload.extend_from_slice(&0i64.to_be_bytes());
        payload.push(1);
        status.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        status.extend_from_slice(&payload);
        let mut buffer = status[..10].to_vec();
        assert!(take_frame(&mut buffer).is_none());
        buffer.extend_from_slice(&status[10..]);
        buffer.extend_from_slice(&[b'c', 0, 0, 0, 4]);
        assert!(matches!(take_frame(&mut buffer), Some(FromClient::Status { flushed: 7, reply: true })));
        assert!(matches!(take_frame(&mut buffer), Some(FromClient::Done)));
        assert!(buffer.is_empty());
    }
}

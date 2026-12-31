//! Transaction blocks over the native protocol, run by this listener's own
//! session machinery.
//!
//! A native connection is one [`NativeSession`] (rastcp's
//! `run_with_session`). Outside a block a plain statement takes the native
//! protocol's autocommit path. `BEGIN` (and
//! the rest of transaction control), and every statement while a block is
//! open, run here instead: through a [`SessionState`] and
//! [`execute_recorded`], the path a PostgreSQL client's simple query takes.
//! So a block over native is the block pgwire runs, with nothing written
//! twice: the aborted state and its 25P02, savepoints, isolation levels,
//! DDL that rolls back, deadlock and lock-timeout codes, and the commit's
//! durability steps (`commit_block`).
//!
//! What the PostgreSQL messages carry is translated back into the native
//! answer: the engine's own rows where the engine produced them
//! (`SessionState::native_capture`), text rows otherwise (`SHOW`), and an
//! error as the message followed by ` (SQLSTATE xxxxx)`, since the native
//! protocol has no field for the code and a client deciding whether to retry
//! needs it.
//!
//! **One request at a time.** A block belongs to a connection, so only a
//! connection that carries one caller may hold one: `rastcp/1`, whose
//! requests the server handles strictly in order. A `rastcp/2` connection is
//! shared by unrelated callers, and a block on it would take in whichever of
//! their statements came next, so transaction control is refused there. The
//! session's state is also only ever taken with `try_lock`: a second request
//! finding it held is refused, never queued into the block.
//!
//! **What a session keeps, a `rastcp/1` connection keeps**: a `SET`, `SET
//! ROLE`, `PREPARE` or session advisory lock made outside a block lasts until
//! it is changed, `DISCARD ALL`, or the connection ends ([`Lasts`]). While
//! one that a plain statement's answer depends on is set (a role, a timeout),
//! every statement runs through the session; otherwise plain ones stay on
//! the autocommit path. A `rastcp/2` connection is shared, so there a
//! statement of its own whose effect would have to last is refused (0A000).
//!
//! **A setting made inside a block ends with the block**, committed or not:
//! it cannot decide a later transaction on the same (pooled) connection.
//!
//! **`pg_terminate_backend`** rolls the session's block back and drops what
//! it kept; every later request of the connection is answered 57P01.
//!
//! **The end of the connection rolls the block back**, as the end of a
//! PostgreSQL session does: when the session is dropped, which rastcp does
//! once the connection has ended and none of its requests is still running.

use std::sync::atomic::{AtomicU8, Ordering};

use super::*;
use crate::core::stack_limit::answered;

/// What a request starts with to be answered in the simple-query form
/// ([`NativeSession::run_simple`]); the statement text follows it.
///
/// Chosen so that a server without this form can never run the text: from
/// 8087ed2e on, the `;` makes the request two statements, which is refused
/// whole before anything reads it; before that, only the first fragment ran,
/// and `\x01SIMPLE` is not a statement. No statement text starts with `\x01`.
/// `rasterizeddb_client` holds the same bytes.
pub(crate) const SIMPLE_QUERY_PREFIX: &[u8] = b"\x01SIMPLE;";

/// The first byte of a simple-query answer: PostgreSQL backend messages
/// follow, ending with `ReadyForQuery`. The native answers are 0 to 3.
pub(crate) const SIMPLE_ANSWER: u8 = 4;

/// The byte every marked request starts with ([`answer_marked`]). No
/// statement text starts with it.
pub(crate) const MARK: u8 = 1;

/// A cancel request: `\x01CANCEL;<token>` stops the statement a simple query
/// of the same user, sent with `cancel=<token>`, is running. Two statements
/// to a server without it, so refused there without anything running.
const CANCEL_PREFIX: &[u8] = b"\x01CANCEL;";

/// A database selection: `\x01DATABASE;<name>` makes `<name>` the database
/// the connection's statements run in. Sent by a client as the first request
/// of every connection it opens (rastcp's connection setup), and honoured
/// only there: a connection's database is fixed once it has run anything, as
/// a PostgreSQL connection's is. On a listener that authenticates, the
/// database is named in the login instead, because its roles are what the
/// login was checked against; this request may then name only that database.
/// Answered in the simple-query form, so a refusal carries its SQLSTATE.
/// Two statements to a server without it, refused there whole, and an
/// unknown marked request to one with marked requests but not this: either
/// way never the default database by accident.
pub(crate) const DATABASE_PREFIX: &[u8] = b"\x01DATABASE;";

/// Names the role a connection runs as, on a listener that asks for no
/// login (`--rdb-socket-auth trust`): `\x01ROLE;<role>`, optionally followed
/// by `\x1f<database>` to select the database in the same request. A trust
/// connection that names none runs as nobody: in a database with roles it is
/// no administrator and has only what PUBLIC is granted (roles plan, R0:
/// `trust` authenticates as the named role, never as an administrator by
/// itself). The role must exist there and be allowed to log in. Sent before
/// the connection's first statement, as a database selection is; refused on
/// a listener that authenticates, whose login names the role.
pub(crate) const ROLE_PREFIX: &[u8] = b"\x01ROLE;";

/// Asks for notices: `\x01NOTICES;` makes every later answer on the
/// connection that has notices carry them ([`with_notices`]). Sent by a
/// client as a setup request of every connection it opens, after any
/// database selection, and answered in the simple-query form (`SET`).
///
/// A connection that never sent it gets every answer exactly as before, so
/// a client that does not know notices never sees one. A server without it
/// refuses it without running anything, and a client then reads its
/// answers as it always did: an unknown marked request on a server with
/// marked requests (0A000), two statements on one before them.
pub(crate) const NOTICES_PREFIX: &[u8] = b"\x01NOTICES;";

/// Names the client's application: `\x01APPLICATION;<name>` is what
/// `pg_stat_activity` and `SHOW application_name` say of the connection until
/// it sets another. Sent by a client that was given a name, as a setup
/// request of every connection it opens, after any database selection, and
/// answered in the simple-query form (`SET`).
///
/// A connection that never sent it is listed as [`APPLICATION_NAME`]. A
/// server without it refuses it without running anything, as with
/// [`NOTICES_PREFIX`], and the client goes on under that name.
pub(crate) const APPLICATION_PREFIX: &[u8] = b"\x01APPLICATION;";

/// The longest application name kept, in bytes, as PostgreSQL's.
const APPLICATION_NAME_LENGTH: usize = 63;

/// An application's name as it is listed: cut to PostgreSQL's length, with
/// `?` for a control character, which would break a line of a log.
pub(crate) fn application_shown(name: &str) -> String {
    let mut end = name.len().min(APPLICATION_NAME_LENGTH);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    name[..end].chars().map(|c| if c.is_control() { '?' } else { c }).collect()
}

/// Asks for a statement's result columns without running it:
/// `\x01DESCRIBE;<statement>`, the statement with its `$n` placeholders as
/// written (no values are needed to name columns). Answered in the
/// simple-query form with the `RowDescription` pgwire would send for the same
/// statement (names, type OIDs, modifiers) and no rows; a statement that
/// returns no rows answers `DESCRIBE`, with no description.
///
/// For a client that reads native (binary) answers, which carry no column
/// names: it describes a statement once and keeps the names. Nothing runs, so
/// a statement with side effects is as safe to describe as any other, and a
/// failed transaction block is neither read nor changed. Two statements to a
/// server before marked requests, and an unknown marked request (0A000) to one
/// without this: a client then has no names, as before.
pub(crate) const DESCRIBE_PREFIX: &[u8] = b"\x01DESCRIBE;";

/// The first byte of an answer that carries notices: a `u32` count (little
/// endian), then each notice as three NUL-terminated strings (severity,
/// SQLSTATE, message), then the answer itself, whose first byte is one of
/// the native answers' (0 to 3). Only ever sent on a connection that asked
/// with [`NOTICES_PREFIX`].
pub(crate) const NOTICES_ANSWER: u8 = 5;

/// One notice for a native client: severity (`NOTICE`, `WARNING`, …),
/// SQLSTATE and message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireNotice {
    pub(crate) severity: String,
    pub(crate) sqlstate: String,
    pub(crate) message: String,
}

tokio::task_local! {
    /// The notices of the request being answered on a connection that asked
    /// for them, as the session's path read them from its messages
    /// ([`translate`]).
    static NATIVE_NOTICES: std::cell::RefCell<Vec<WireNotice>>;
}

/// Runs one request of a connection that asked for notices on the
/// session's path (a block's statement, one run alone), and answers with
/// them: what the session's path read from its messages, then what the
/// engine raised outside it (`core::notice`, which without this scope only
/// goes to the server log). An answer with none is unchanged; one with some
/// is [`NOTICES_ANSWER`]'s form. A simple-query answer carries its notices
/// as messages of its own, and is never wrapped. The autocommit path keeps
/// its notices on the statement's signal instead (`engine_notices_answer`),
/// with no scope of its own.
pub(crate) fn with_notices<F: std::future::Future<Output = Vec<u8>>>(
    request: F,
) -> impl std::future::Future<Output = Vec<u8>> {
    NATIVE_NOTICES.scope(
        std::cell::RefCell::new(Vec::new()),
        crate::core::notice::collect(async move {
            let answer = request.await;
            let mut notices = NATIVE_NOTICES.with(|n| std::mem::take(&mut *n.borrow_mut()));
            notices.extend(crate::core::notice::drain().into_iter().map(|n| WireNotice {
                severity: n.severity.to_string(),
                sqlstate: n.sqlstate.to_string(),
                message: n.message,
            }));
            notices_answer(answer, &notices)
        }),
    )
}

/// `answer` with `notices` in front of it ([`NOTICES_ANSWER`]).
pub(crate) fn notices_answer(answer: Vec<u8>, notices: &[WireNotice]) -> Vec<u8> {
    if notices.is_empty() {
        return answer;
    }
    if answer.first() == Some(&SIMPLE_ANSWER) {
        // Its notices are among its messages already; these came from
        // outside them, and the form has nowhere else to put them.
        for n in notices {
            log::warn!("{} {}: {}", n.severity, n.sqlstate, n.message);
        }
        return answer;
    }
    let size: usize = notices
        .iter()
        .map(|n| n.severity.len() + n.sqlstate.len() + n.message.len() + 3)
        .sum();
    let mut out = Vec::with_capacity(5 + size + answer.len());
    out.push(NOTICES_ANSWER);
    out.extend_from_slice(&(notices.len() as u32).to_le_bytes());
    for n in notices {
        for field in [&n.severity, &n.sqlstate, &n.message] {
            // A NUL inside would end the field early; no notice text holds
            // one, and one that did would be cut, never misread.
            out.extend(field.bytes().filter(|b| *b != 0));
            out.push(0);
        }
    }
    out.extend_from_slice(&answer);
    out
}

/// `answer` with the engine's `notices` in front of it, as
/// [`notices_answer`] puts them.
pub(crate) fn engine_notices_answer(answer: Vec<u8>, notices: Vec<crate::core::notice::Notice>) -> Vec<u8> {
    if notices.is_empty() {
        return answer;
    }
    let wire: Vec<WireNotice> = notices
        .into_iter()
        .map(|n| WireNotice {
            severity: n.severity.to_string(),
            sqlstate: n.sqlstate.to_string(),
            message: n.message,
        })
        .collect();
    notices_answer(answer, &wire)
}

/// Hands notices read from a session statement's messages to the request's
/// collector, when its connection asked for them.
fn pass_on_notices(notices: Vec<WireNotice>) {
    if notices.is_empty() {
        return;
    }
    let _ = NATIVE_NOTICES.try_with(|n| n.borrow_mut().extend(notices));
}

/// What a simple query's header asked for: `\x01SIMPLE:key=value,…;text`.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SimpleOptions {
    /// `cancel=<token>`: registered for the length of the query, so a
    /// `CANCEL` request carrying the token (on any connection of the same
    /// user) stops it.
    pub(crate) cancel: Option<String>,
    /// `rows=<n>`: at most `n` rows of each result are sent. The command tag
    /// still counts them all, so a client can say how many it was not sent.
    pub(crate) rows: Option<u64>,
}

/// A cancelable request: `\x01CANCELABLE:<token>;<request>`, where the request
/// is a statement's text or its `EXEC` form. The statement runs as it would
/// have alone, and for as long as it does a `CANCEL` carrying the token (from
/// the same user, on any connection) stops it: the answer is then an error
/// with SQLSTATE 57014. What `cancel=<token>` is to a simple query, for a
/// statement answered with native rows.
pub(crate) const CANCELABLE_PREFIX: &[u8] = b"\x01CANCELABLE:";

/// Splits a cancelable request into its token and the request it wraps:
/// `None` when `request` is not one, an error for a token no client may
/// choose or a request that wraps another cancelable one.
pub(crate) fn split_cancelable(request: &[u8]) -> Option<Result<(&str, &[u8]), &'static str>> {
    let rest = request.strip_prefix(CANCELABLE_PREFIX)?;
    let Some(end) = rest.iter().position(|b| *b == b';') else {
        return Some(Err("a cancelable request is \\x01CANCELABLE:<token>;<statement>"));
    };
    let inner = &rest[end + 1..];
    Some(match std::str::from_utf8(&rest[..end]) {
        Ok(token) if valid_token(token) => {
            if inner.starts_with(CANCELABLE_PREFIX) {
                Err("a cancelable request cannot wrap another")
            } else {
                Ok((token, inner))
            }
        }
        _ => Err("a cancel token is 1 to 64 letters, digits, '_' or '-'"),
    })
}

/// The statement in a request, as the session list shows it
/// (`rdb_sessions`, `pg_stat_activity`): without the header it was sent
/// under. The header is not part of the statement, a cancel token in it is
/// the client's own, and what hides a secret (`core::redact`) knows a `KV`
/// or `VAULT` statement by its first word. A marked request with no
/// statement in it is shown as its name.
pub(crate) fn statement_shown(request: &[u8]) -> String {
    let request = match split_cancelable(request) {
        Some(Ok((_, inner))) => inner,
        _ => request,
    };
    if let Some(Ok(exec)) = rastcp::exec::decode(request) {
        return exec.sql.to_string();
    }
    let text = match parse_simple(request) {
        Some(Ok((_, text))) => text,
        _ => request.strip_prefix(DESCRIBE_PREFIX).unwrap_or(request),
    };
    match text.strip_prefix(&[MARK]) {
        Some(marked) => {
            let name = marked.iter().take_while(|b| b.is_ascii_uppercase()).count();
            String::from_utf8_lossy(&marked[..name]).into_owned()
        }
        None => String::from_utf8_lossy(text).into_owned(),
    }
}

/// A cancel token as a client may choose it: 1 to 64 of `[A-Za-z0-9_-]`.
fn valid_token(token: &str) -> bool {
    (1..=64).contains(&token.len())
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Splits a simple query's header from its text: `None` when `request` is not
/// in the simple-query form, and an error for a header this server does not
/// understand, so an option a client relies on is never silently ignored.
pub(crate) fn parse_simple(request: &[u8]) -> Option<Result<(SimpleOptions, &[u8]), String>> {
    // The prefix without its `;`, which a header replaces with `:`.
    let rest = request.strip_prefix(&SIMPLE_QUERY_PREFIX[..SIMPLE_QUERY_PREFIX.len() - 1])?;
    if let Some(text) = rest.strip_prefix(b";") {
        return Some(Ok((SimpleOptions::default(), text)));
    }
    let rest = rest.strip_prefix(b":")?;
    let Some(end) = rest.iter().position(|b| *b == b';') else {
        return Some(Err("the simple-query header has no ';' to end it".to_string()));
    };
    let Ok(header) = std::str::from_utf8(&rest[..end]) else {
        return Some(Err("the simple-query header is not valid UTF-8".to_string()));
    };
    let mut options = SimpleOptions::default();
    for option in header.split(',') {
        let Some((key, value)) = option.split_once('=') else {
            return Some(Err(format!("the simple-query option '{option}' has no '='")));
        };
        match key {
            "cancel" if valid_token(value) => {
                if options.cancel.replace(value.to_string()).is_some() {
                    return Some(Err("the cancel option is given twice".to_string()));
                }
            }
            "cancel" => {
                return Some(Err(
                    "a cancel token is 1 to 64 letters, digits, '_' or '-'".to_string(),
                ));
            }
            "rows" => match value.parse::<u64>() {
                Ok(n) if options.rows.is_none() => options.rows = Some(n),
                Ok(_) => return Some(Err("the rows option is given twice".to_string())),
                Err(_) => {
                    return Some(Err(format!(
                        "the rows option takes a count, not '{value}'"
                    )));
                }
            },
            // The gateway's, which has read it; it stands in the request to
            // say that the client named the shard (`one_shard`).
            #[cfg(feature = "sharding")]
            "route" if rasterizeddb_router::rshard::parse_native_route(value).is_some()
                || rasterizeddb_router::rshard::parse_native_text_route(value).is_some() => {}
            other => {
                return Some(Err(format!(
                    "this server does not know the simple-query option '{other}'"
                )));
            }
        }
    }
    Some(Ok((options, &rest[end + 1..])))
}

/// A statement's answer to come, its type hidden: a crate that serves
/// connections proves its own future `Send` up to here, at its own recursion
/// limit, and not through all a statement may run.
type Answering<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send + 'a>>;

/// Answers a request starting with [`MARK`]: a simple query (with or without
/// a header), or a cancel. `user` is who the connection authenticated as, in
/// the database whose id is `database`; `session` is the connection's, which a
/// simple query needs.
pub(crate) async fn answer_marked(
    session: Option<&NativeSession>,
    database: u64,
    user: &str,
    request: &[u8],
) -> Vec<u8> {
    if request.starts_with(DATABASE_PREFIX) {
        // A connection's (`core::database::NativeConnection::select`), which
        // answers it before this is reached; a caller here has none.
        return simple_error(
            "0A000",
            "a database is chosen by a connection, and this caller has none",
            b'I',
        );
    }
    if let Some(token) = request.strip_prefix(CANCEL_PREFIX) {
        let token = String::from_utf8_lossy(token);
        if !valid_token(&token) {
            return simple_error(
                "22023",
                "a cancel token is 1 to 64 letters, digits, '_' or '-'",
                b'I',
            );
        }
        let stopped = crate::core::cancel::cancel_token(database, user, &token);
        log::debug!("native CANCEL for a query of {user}: {stopped}");
        return simple_complete(if stopped { "CANCEL 1" } else { "CANCEL 0" });
    }
    if let Some(text) = request.strip_prefix(DESCRIBE_PREFIX) {
        let Ok(text) = std::str::from_utf8(text) else {
            return simple_error("22021", "the statement is not valid UTF-8", b'I');
        };
        return match session {
            Some(session) => {
                let describing: Answering<'_> = Box::pin(session.describe(text));
                describing.await
            }
            None => simple_error(
                "0A000",
                "describing a statement needs a connection session, which this caller does not have",
                b'I',
            ),
        };
    }
    let Some(parsed) = parse_simple(request) else {
        return simple_error(
            "0A000",
            "this server does not know the marked request (a request starting with byte 1)",
            b'I',
        );
    };
    let (options, text) = match parsed {
        Ok(parsed) => parsed,
        Err(e) => return simple_error("08P01", &e, b'I'),
    };
    let Ok(text) = std::str::from_utf8(text) else {
        return simple_error("22021", "the statement is not valid UTF-8", b'I');
    };
    match session {
        Some(session) => session.run_simple(text, &options).await,
        None => simple_error(
            "0A000",
            "the simple-query form needs a connection session, which this caller does not have",
            b'I',
        ),
    }
}

/// A simple-query answer holding one `CommandComplete` and an idle
/// `ReadyForQuery`.
pub(crate) fn simple_complete(tag: &str) -> Vec<u8> {
    let mut answer = Vec::with_capacity(tag.len() + 13);
    answer.push(SIMPLE_ANSWER);
    answer.push(b'C');
    answer.extend_from_slice(&((tag.len() + 5) as i32).to_be_bytes());
    answer.extend_from_slice(tag.as_bytes());
    answer.push(0);
    answer.push(b'Z');
    answer.extend_from_slice(&5i32.to_be_bytes());
    answer.push(b'I');
    answer
}

/// A simple-query answer holding one `ErrorResponse` and a `ReadyForQuery`
/// with `status`.
pub(crate) fn simple_error(sqlstate: &str, message: &str, status: u8) -> Vec<u8> {
    let message = super::field_text(message);
    let mut body = Vec::with_capacity(message.len() + 24);
    for (field, value) in [
        (b'S', "ERROR"),
        (b'V', "ERROR"),
        (b'C', sqlstate),
        (b'M', &*message),
    ] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut answer = Vec::with_capacity(body.len() + 12);
    answer.push(SIMPLE_ANSWER);
    answer.push(b'E');
    answer.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    answer.extend_from_slice(&body);
    answer.push(b'Z');
    answer.extend_from_slice(&5i32.to_be_bytes());
    answer.push(status);
    answer
}

/// An error whose code is still to be read off its words.
fn native_error_text(message: &str) -> Vec<u8> {
    let mut answer = vec![3u8];
    answer.extend_from_slice(message.as_bytes());
    answer
}

/// What every refusal of this module ends with, so a client can read the code.
fn native_error(sqlstate: &str, message: &str) -> Vec<u8> {
    let mut answer = Vec::with_capacity(1 + message.len() + 18);
    answer.push(3u8);
    answer.extend_from_slice(message.as_bytes());
    answer.extend_from_slice(b" (SQLSTATE ");
    answer.extend_from_slice(sqlstate.as_bytes());
    answer.push(b')');
    answer
}

/// `BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`,
/// `SAVEPOINT`, `RELEASE`: what opens, closes or changes a block, and so is
/// handled by the session even outside one.
pub(crate) fn is_transaction_control(query: &str) -> bool {
    let first = query
        .trim_start()
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    [
        "begin",
        "start",
        "commit",
        "end",
        "rollback",
        "abort",
        "savepoint",
        "release",
    ]
    .iter()
    .any(|w| first.eq_ignore_ascii_case(w))
}

/// [`NativeSession`]'s `mode`: a block is open.
const IN_BLOCK: u8 = 1;
/// The session keeps something a plain statement's answer depends on.
const HELD: u8 = 2;
/// The connection's block was ended by the server, not by the client (an
/// internal error): every later request is refused, so a client that still
/// believes it is inside the block never has a statement autocommit.
const POISONED: u8 = 4;
/// `pg_terminate_backend` ended the session.
const ENDED: u8 = 8;

/// PostgreSQL's message for a session `pg_terminate_backend` ended.
pub(crate) const ENDED_MESSAGE: &str = "terminating connection due to administrator command";

/// The refusal of a statement whose effect a shared connection cannot keep.
const NEEDS_ITS_OWN: &str = "what this statement sets must outlast it, which needs a connection of its own: a multiplexed \
     (rastcp/2) connection is shared by many callers. Send it over a rastcp/1 connection, or in one \
     request with the statements it is for";

/// What a native connection is listed under in `pg_stat_activity` when it
/// gave no name of its own ([`APPLICATION_PREFIX`]), until it sets an `application_name` (`core::database::NativeConnection::activity`).
pub(crate) const APPLICATION_NAME: &str = "rastcp";

/// What of a session's state outlives the request that made it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lasts {
    Nothing,
    /// Something only statements that ask for it read (`application_name`, a
    /// prepared statement, an advisory lock): the state is kept, and plain
    /// statements stay on the native path.
    Kept,
    /// Something any statement's answer depends on (a role, a timeout):
    /// every statement runs through the state.
    Held,
}

/// Rolls back the block `state` has open, if any.
async fn roll_back(database: &Arc<Database>, state: &mut SessionState) -> bool {
    let Some(t) = state.transaction.take() else {
        return false;
    };
    state.end_block_settings(&t);
    database.block_ddl_abort(t.id).await;
    t.abort_unless_aborted(database);
    t.owner.release();
    state.advisory.end_block();
    true
}

/// `SET`, `RESET`, `DISCARD`, `PREPARE`, `EXECUTE`, `DEALLOCATE`, `LISTEN`,
/// `UNLISTEN`, `NOTIFY`, `COPY`, `EXPLAIN` and the cursor statements
/// (`DECLARE`, `FETCH`, `MOVE`, `CLOSE`): statements of a session, which the
/// engine has none of. `SET CONFIG` and the like are the engine's own.
fn is_session_statement(stmt: &str) -> bool {
    let first = stmt.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    [
        "set", "reset", "discard", "prepare", "execute", "deallocate", "listen", "unlisten", "notify", "copy", "explain",
        "declare", "fetch", "move", "close",
    ]
        .iter()
        .any(|w| first.eq_ignore_ascii_case(w))
        && crate::core::rql::lexer_s1::recognize_query_purpose(stmt).is_none()
}

/// Whether a session with this mode ([`NativeSession::with_mode`]) has a
/// transaction block open.
pub(crate) fn block_open(mode: &AtomicU8) -> bool {
    mode.load(Ordering::Acquire) & IN_BLOCK != 0
}

/// Whether the session with this mode was ended.
pub(crate) fn ended(mode: &AtomicU8) -> bool {
    mode.load(Ordering::Acquire) & ENDED != 0
}

/// What `request` is answered once its connection's session was ended and
/// let go of, in the form its kind of request is answered in.
pub(crate) fn ended_answer(request: &[u8]) -> Vec<u8> {
    let simple = request.first() == Some(&MARK) && !request.starts_with(CANCELABLE_PREFIX) && !request.starts_with(rastcp::exec::PREFIX);
    match simple {
        true => simple_error("57P01", ENDED_MESSAGE, b'I'),
        false => native_error("57P01", ENDED_MESSAGE),
    }
}

/// Where a connection keeps its session: empty before its first request, and
/// again once the session was ended ([`NativeSession::in_slot`]).
pub(crate) type SessionSlot = StdArc<arc_swap::ArcSwapOption<NativeSession>>;

/// A connection's places under its role's CONNECTION LIMIT and its
/// database's, given back when it closes or its session is ended.
pub(crate) type Admitted = StdArc<std::sync::Mutex<Option<(crate::auth::RoleSlot, crate::core::tenant_limits::Place)>>>;

/// Marks the connection with this mode as one whose session was ended.
pub(crate) fn end(mode: &AtomicU8) {
    mode.fetch_or(ENDED, Ordering::AcqRel);
}

/// One native-protocol connection's session.
pub(crate) struct NativeSession {
    /// The slot it is kept in, which its end empties.
    slot: std::sync::Weak<arc_swap::ArcSwapOption<NativeSession>>,
    admitted: Admitted,
    database: Arc<Database>,
    /// Who is connected, as pgwire's gates read it.
    user: String,
    superuser: bool,
    authenticated: bool,
    /// For a connection that proved nothing (`authenticated` false): whether
    /// its user is an administrator, as a `trust` login is
    /// (`auth::trust_login`), read once from the database's roles. Not by
    /// itself: a listener that asks for no credential made every caller an
    /// administrator.
    trust_admin: tokio::sync::OnceCell<bool>,
    /// The role's `ALTER ROLE … SET` values (`statement_timeout`,
    /// `lock_timeout`, `statement_memory`, `rdb.shape_change`), read once at
    /// the connection's first request, as PostgreSQL reads them when a
    /// session starts ([`Self::role_settings`]). A native connection
    /// ignored them: a role held to `statement_timeout = 5s` over the
    /// PostgreSQL protocol ran unbounded over this one.
    role_settings: tokio::sync::OnceCell<super::StartupSettings>,
    /// This connection's statements that took the native path as a
    /// non-superuser ([`NATIVE_ROLE_FAST_PATH_TAKEN`] counts the process's).
    /// A test reads its own session's here: the process-wide count also
    /// moves with every other test running beside it.
    fast_path_taken: std::sync::atomic::AtomicU64,
    /// The connection is `rastcp/2`, which may not hold a block.
    multiplexed: bool,
    /// [`IN_BLOCK`], [`HELD`], [`POISONED`], [`ENDED`]: read without the
    /// lock, so a statement with none of them set pays an atomic load and
    /// nothing else. Shared with what ends the session
    /// (`SessionCancel::when_terminated`), as `state` is, and with the
    /// listener, which closes connections outside a block first when it
    /// stops ([`Self::with_mode`]).
    mode: StdArc<AtomicU8>,
    /// What the client calls itself ([`Self::with_application`]).
    application: StdArc<std::sync::OnceLock<String>>,
    /// The session's state, made by the first statement that needs one and
    /// let go once nothing of it lasts. A request takes it with `try_lock`.
    state: StdArc<tokio::sync::Mutex<Option<SessionState>>>,
    /// The catalogue a block's statements resolve against: the server's,
    /// given by [`Self::attach`], or, on a listener serving a database of its
    /// own, a one-database catalogue made the first time a block opens.
    catalog: std::sync::OnceLock<Arc<DatabaseCatalog>>,
    /// The connection counted among its database's sessions in the server's
    /// catalogue, as a pgwire connection is, until it closes or is ended
    /// ([`Self::watch_for_the_end`]).
    attached: StdArc<std::sync::Mutex<Option<crate::core::database::catalog::SessionGuard>>>,
    /// The connection's `nextval` results, for `currval` and `lastval`,
    /// across its statements (each statement's session reads them).
    sequence_values:
        StdArc<std::sync::Mutex<crate::core::rql::sequence::session::SessionSequences>>,
    /// The connection's temporary tables, handed to each statement's session
    /// and taken back after it (`temp_tables`).
    temp_tables: std::sync::Mutex<Vec<super::temp_tables::TempTable>>,
    /// What keeps the connection's temporary views, handed on with them
    /// (`temp_views`).
    temp_views: std::sync::Mutex<Option<StdArc<crate::core::rql::temp_views::Hold>>>,
    temp_session: u64,
    /// What the connection's gateway was told it holds (`gateway_report`).
    #[cfg(feature = "sharding")]
    gateway_told: std::sync::Mutex<super::gateway_report::Told>,
    /// Learned parses of this connection's autocommit `SELECT`s, by template
    /// (`pgwire::text_template`), as a pgwire session keeps them for simple
    /// queries. A lock held only to decide and to learn, never across a
    /// statement: a multiplexed connection's requests run at once.
    text_shapes: std::sync::Mutex<std::collections::HashMap<StdArc<str>, super::TextShape>>,
    /// What each statement's session starts with as its `statement_timeout`,
    /// in milliseconds: the listener's statement timeout
    /// ([`Self::with_statement_timeout`]). A block's `SET statement_timeout`
    /// replaces it until the block ends.
    statement_timeout_ms: Option<u64>,
    /// What the database's tenant allows a statement, in milliseconds,
    /// whatever the listener, the role or a `SET` says: for a test, in place
    /// of what the policy gives now ([`super::tenant_timeout_cap`]).
    tenant_timeout_ms: Option<u64>,
}

/// What [`NativeSession::text_step`] decided for an autocommit statement.
pub(crate) enum NativeTextStep {
    /// The plain native path, with nothing learned.
    Plain,
    /// The learned parse, with this statement's values, and the description
    /// its rows were learned under (what a retag reads).
    Run {
        template: String,
        rows: Box<crate::core::rql::prepared::PreparedRows>,
        fields: Option<super::LearnedFields>,
        scales: Option<super::LearnedScales>,
        /// What the statement is recorded under (`query_stats::note_shape`).
        #[cfg(feature = "query_stats")]
        stats: StdArc<crate::core::query_stats::ShapeStats>,
    },
    /// The plain native path, watched: hand its capture to
    /// [`NativeSession::text_learn`].
    Watch(NativeWatch),
}

/// A watched statement's template and values, for [`NativeSession::text_learn`].
/// A statement's template as an EXEC request carries it: the text with
/// `$n` for each value, and `literals[n - 1]` the SQL literal of `$n`
/// (empty for a parameter the text never names).
pub(crate) struct NativeTemplate {
    pub(crate) sql: String,
    pub(crate) literals: Vec<String>,
}

/// What [`NativeSession::express`] answered.
pub(crate) struct ExpressAnswer {
    /// The statement's answer, as the native path sends it.
    pub(crate) answer: Vec<u8>,
    /// The learned statement's, for `SHOW QUERY STATS`.
    #[cfg(feature = "query_stats")]
    pub(crate) stats: StdArc<crate::core::query_stats::ShapeStats>,
}

pub(crate) struct NativeWatch {
    /// The statement itself, described while it is learned.
    query: String,
    template: String,
    literals: Vec<String>,
    classes: Vec<u8>,
    generation: u64,
}

impl NativeSession {
    pub(crate) fn new(
        database: Arc<Database>,
        user: &str,
        superuser: bool,
        authenticated: bool,
        multiplexed: bool,
    ) -> Self {
        Self {
            slot: std::sync::Weak::new(),
            admitted: Admitted::default(),
            database,
            user: user.to_string(),
            superuser,
            authenticated,
            trust_admin: tokio::sync::OnceCell::new(),
            role_settings: tokio::sync::OnceCell::new(),
            fast_path_taken: std::sync::atomic::AtomicU64::new(0),
            multiplexed,
            mode: StdArc::new(AtomicU8::new(0)),
            application: StdArc::default(),
            state: StdArc::default(),
            catalog: std::sync::OnceLock::new(),
            attached: StdArc::default(),
            sequence_values: StdArc::default(),
            temp_tables: std::sync::Mutex::new(Vec::new()),
            temp_views: std::sync::Mutex::new(None),
            temp_session: fastrand::u64(..),
            #[cfg(feature = "sharding")]
            gateway_told: Default::default(),
            text_shapes: std::sync::Mutex::new(std::collections::HashMap::new()),
            statement_timeout_ms: None,
            tenant_timeout_ms: None,
        }
    }

    /// Bounds every statement this session runs (a block's, a simple
    /// query's, one run alone) by `timeout`, as `statement_timeout` does: a
    /// statement past it fails with 57014, and in a block fails the block.
    /// `None` is no bound.
    pub(crate) fn with_statement_timeout(mut self, timeout: Option<std::time::Duration>) -> Self {
        self.statement_timeout_ms = super::native_statement_limit(timeout).map(|t| (t.as_millis() as u64).max(1));
        self
    }

    /// Keeps what holds the session in `mode`, for the listener to read
    /// ([`block_open`]).
    pub(crate) fn with_mode(mut self, mode: StdArc<AtomicU8>) -> Self {
        self.mode = mode;
        self
    }

    /// Kept in `slot`, which is emptied when the session is ended, as
    /// `admitted` is.
    pub(crate) fn in_slot(mut self, slot: &SessionSlot, admitted: &Admitted) -> Self {
        self.slot = StdArc::downgrade(slot);
        self.admitted = admitted.clone();
        self
    }

    /// Reads the client's name for itself from `application`, which its
    /// connection fills when the client gives one.
    pub(crate) fn with_application(mut self, application: StdArc<std::sync::OnceLock<String>>) -> Self {
        self.application = application;
        self
    }

    /// The connection's `application_name` until a `SET` of another.
    fn application_name(&self) -> &str {
        self.application.get().map_or(APPLICATION_NAME, String::as_str)
    }

    /// Whether a transaction block is open on the connection.
    pub(crate) fn in_block(&self) -> bool {
        self.is(IN_BLOCK)
    }

    fn is(&self, bit: u8) -> bool {
        self.mode.load(Ordering::Acquire) & bit != 0
    }

    /// The database this session's statements run in.
    pub(crate) fn database(&self) -> &Arc<Database> {
        &self.database
    }

    /// How an autocommit statement on the native path runs: from a parse
    /// learned for its template, watched while one is learned, or plainly.
    /// The same rules as a pgwire session's simple query (`watch_step`).
    ///
    /// `given` is the template an EXEC request arrived with
    /// (`rastcp::exec`): its text with `$n` for each value and the values'
    /// literals by parameter number, `query` being that template rendered.
    /// It is learned and run under exactly the rules a template worked out
    /// from `query` would be, as a prepared statement's text is, with the
    /// literals as values; a parameter the text never names arrives as an
    /// empty literal, which no class reads, so such a statement runs as text.
    pub(crate) fn text_step(&self, query: &str, given: Option<NativeTemplate>) -> NativeTextStep {
        use crate::core::rql::prepared as pr;
        if !super::text_shapes_on().load(Ordering::Relaxed) {
            return NativeTextStep::Plain;
        }
        let (template, literals) = match given {
            Some(NativeTemplate { sql, literals }) => (sql, literals),
            None => match super::text_template(query) {
                Some(found) => found,
                None => return NativeTextStep::Plain,
            },
        };
        let generation = self.database.schema_generation.load(Ordering::Acquire);
        let classes: Option<Vec<u8>> =
            literals.iter().map(|x| if x.is_empty() { None } else { pr::literal_class(x) }).collect();
        let literals = Some(literals);
        let mut shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        let prepared = super::text_shape_slot(&mut shapes, &self.database, &template);
        match super::watch_step(prepared, &template, generation, &literals, &classes) {
            super::WatchStep::Text => NativeTextStep::Plain,
            super::WatchStep::Run(run) => {
                NativeTextStep::Run {
                    template,
                    rows: run.rows,
                    fields: run.fields,
                    scales: run.scales,
                    #[cfg(feature = "query_stats")]
                    stats: run.stats,
                }
            }
            super::WatchStep::Watch => match (literals, classes) {
                (Some(literals), Some(classes)) => {
                    NativeTextStep::Watch(NativeWatch { query: query.to_string(), template, literals, classes, generation })
                }
                _ => NativeTextStep::Plain,
            },
        }
    }

    /// [`Self::text_step`] for an EXEC request, answering only when the
    /// learned parse runs (`Ok`, always [`NativeTextStep::Run`]); otherwise
    /// the template is handed back, nothing made or changed for it, and the
    /// caller goes the whole way.
    ///
    /// What it is for: a template that runs from its learned parse was run
    /// as text on this connection before, twice or with these very values,
    /// through every check the native path makes of a statement's text, and
    /// a learned run's values are plain literals of the classes learned
    /// (`watch_step`), so this statement differs from those only inside its
    /// literals. The checks that read nothing but the statement's words
    /// (one statement, not a role statement, not privileged, not transaction
    /// control, no catalogue named, no session value, …) answer for it as
    /// they answered then, and the caller does not make them again. What
    /// depends on anything else is still asked for every statement
    /// ([`Self::learned_needs_session_path`]).
    pub(crate) fn text_ready(&self, given: NativeTemplate) -> Result<NativeTextStep, NativeTemplate> {
        use crate::core::rql::prepared as pr;
        if !super::text_shapes_on().load(Ordering::Relaxed) {
            return Err(given);
        }
        let NativeTemplate { sql: template, literals } = given;
        let generation = self.database.schema_generation.load(Ordering::Acquire);
        let classes: Option<Vec<u8>> =
            literals.iter().map(|x| if x.is_empty() { None } else { pr::literal_class(x) }).collect();
        let literals = Some(literals);
        let mut shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        let step = match shapes.get_mut(template.as_str()) {
            Some(shape) if std::ptr::eq(shape.generations.as_ptr(), StdArc::as_ptr(&self.database.schema_generation)) => {
                super::watch_step(&mut shape.prepared, &template, generation, &literals, &classes)
            }
            _ => super::WatchStep::Text,
        };
        drop(shapes);
        match step {
            super::WatchStep::Run(run) => Ok(NativeTextStep::Run {
                template,
                rows: run.rows,
                fields: run.fields,
                scales: run.scales,
                #[cfg(feature = "query_stats")]
                stats: run.stats,
            }),
            _ => Err(NativeTemplate { sql: template, literals: literals.unwrap_or_default() }),
        }
    }

    /// Answers an EXEC request's statement on the express lane
    /// (`core::rql::express`), on the calling thread, or `None`: the
    /// request then runs as it always did, and nothing was made, changed or
    /// read for it here.
    ///
    /// `sql` is the request's text with `$n` for its values and `literals`
    /// the values as written, by parameter number. `Some` is the statement's
    /// whole answer, retagged as a learned run's is, and what `SHOW QUERY
    /// STATS` records it under.
    ///
    /// What makes a learned run the native path's own is asked here too,
    /// each in a form that reads no catalogue and waits for nothing, and
    /// any of them not certain is `None`:
    ///
    /// * [`Self::idle`]: no block open, the session refusing nothing;
    /// * [`Self::learned_needs_session_path`]'s parts. A database with any
    ///   encrypted column, a session holding any temporary table, a role
    ///   that does not administer (whose privileges are checked per
    ///   statement) are all the statement path's. A view, a routine or a
    ///   partitioned parent the text may name is too; they are judged by
    ///   the text with `$n` for its values, since no value names a relation.
    pub(crate) fn express(&self, sql: &str, literals: &[&str]) -> Option<ExpressAnswer> {
        use crate::core::rql::express::Why;
        if !self.idle() || !super::text_shapes_on().load(Ordering::Relaxed) || !self.effective_superuser() {
            return Why::Session.left();
        }
        let database = &self.database;
        if crate::core::column_crypto::active(database)
            || crate::core::column_crypto::declares(sql)
            || !self.temp_tables.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
        {
            return Why::Database.left();
        }
        if !crate::core::rql::views::names_no_view(database, sql)
            || !crate::core::rql::functions::calls_no_routine(database, sql)
            || !crate::core::rql::declared_partitions::names_no_parent(database, sql)
        {
            return Why::Names.left();
        }
        let generation = database.schema_generation.load(Ordering::Acquire);
        let shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        let Some(shape) = shapes.get(sql) else {
            return Why::Unlearned.left();
        };
        if !std::ptr::eq(shape.generations.as_ptr(), StdArc::as_ptr(&database.schema_generation)) {
            return Why::Unlearned.left();
        }
        let (learned, plan) = super::express_plan(&shape.prepared, database, generation, literals)?;
        let answer = plan.run(database, literals)?;
        #[cfg(test)]
        crate::core::rql::prepared::test_counters::note_learned_run(plan.table(), true);
        let answer = if super::native_answer_needs_retag_given(&answer, plan.text_typed) {
            super::native_retag(answer, learned.fields.as_deref(), learned.scales.as_deref())
        } else {
            answer
        };
        Some(ExpressAnswer {
            answer,
            #[cfg(feature = "query_stats")]
            stats: learned.stats.clone(),
        })
    }

    /// No block is open, the session holds nothing a plain statement reads
    /// and refuses nothing: an autocommit statement is the native path's to
    /// run ([`Self::takes`], without the look at the statement).
    pub(crate) fn idle(&self) -> bool {
        self.mode.load(Ordering::Acquire) == 0
    }

    /// [`Self::needs_session_path_noting`] for a `SELECT` that runs from its learned
    /// parse ([`Self::text_ready`]): the parts of it that depend on something
    /// besides the statement's words, each of which can change between two
    /// executions of one template. An encrypted column on its table, a
    /// temporary table of this session under a name it reads, a view or a
    /// routine it may name, and a role that is checked for privileges.
    ///
    /// What its check allows the role is left in `allowed` (`core::rights`):
    /// the request's, as a multiplexed connection runs many at once.
    pub(crate) async fn learned_needs_session_path(
        &self,
        query: &str,
        allowed: &mut Option<StdArc<crate::core::rights::Rights>>,
    ) -> bool {
        if self.login_needs_session() {
            return true;
        }
        let database = &self.database;
        let stmt = query.trim();
        #[cfg(feature = "columnar")]
        if crate::core::columnar::exec::wants(database, stmt) {
            return true;
        }
        if crate::core::column_crypto::touches(database, stmt) {
            return true;
        }
        {
            let temps = self.temp_tables.lock().unwrap_or_else(|e| e.into_inner());
            if super::temp_tables::rewrite(&temps, stmt).is_some()
                || super::temp_sequences::may_name(&temps, stmt)
                || super::temp_sequences::names_one(database, self.temp_session, stmt)
            {
                return true;
            }
        }
        if crate::core::rql::views::may_name_a_view(database, stmt).await
            || crate::core::rql::functions::may_call_a_routine(database, stmt).await
            || crate::core::rql::declared_partitions::parse_statement(stmt).is_some()
            || crate::core::rql::declared_partitions::may_name_a_parent(database, stmt).await
        {
            return true;
        }
        !self.resolve_admin().await && !self.checked_noting(query, allowed).await
    }

    /// [`Self::checked_noting`], for its answer alone.
    #[cfg(test)]
    pub(crate) async fn checked_on_native_path(&self, query: &str) -> bool {
        self.checked_noting(query, &mut None).await
    }

    /// Whether a statement of this connection's role, which does not
    /// administer, may run on the native path anyway: a plain `SELECT`,
    /// `INSERT`, `UPDATE` or `DELETE` that the role's privileges allow
    /// (`privilege_statements::check_role`, the check pgwire's path makes)
    /// and that no row-level security policy reads (`policies::context`).
    /// Anything else, a refusal included, goes to pgwire's path, which
    /// answers it as it always has.
    ///
    /// Every statement of such a role ran on pgwire's path, in a session
    /// made for it (`run_alone`), just to be checked: three times what the
    /// same statement cost a superuser, so a non-superuser native client was
    /// slower than PostgreSQL's protocol on a point query. pgwire's learned
    /// parses make the same two checks and nothing more
    /// (`watch_step`). Off with `RDB_NATIVE_ROLE_FAST_PATH=0`
    /// ([`set_native_role_fast_path`]).
    ///
    /// Both checks read the text the native path runs, which is not the
    /// client's (`rewrite_statement_text`), as pgwire's path makes them after
    /// that same step. `query` is the request's whole text, cut and rewritten
    /// here as `run_native_query` does it.
    ///
    /// When it may, `allowed` is what the check allowed, by relation.
    async fn checked_noting(&self, query: &str, allowed: &mut Option<StdArc<crate::core::rights::Rights>>) -> bool {
        use crate::core::rql::lexer_s1::QueryPurpose;
        let stmt = query;
        if !native_role_fast_path_on() || !begins_with_data_verb(crate::core::sql_scan::after_leading_comments(stmt)) {
            return false;
        }
        // The functions pgwire's path answers itself, some of them a
        // superuser's alone (`pg_stat_statements_reset()`), and the engine's
        // own catalogues: the session path's.
        if crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_stat")
            || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"rdb_")
            || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_authid")
        {
            return false;
        }
        // A string pgwire's path writes out before it splits a text (`E'…'`,
        // `$$…$$`), which this one leaves as it is, and a comment, a string
        // or a parenthesis left open: not two readings to choose between.
        // (Its comments first, in the form the run reads them in: one inside
        // another changes the text, and is no string.)
        let Ok(settled) = crate::core::sql_scan::settled_comments(stmt) else { return false };
        let stmt = settled.as_ref();
        if !matches!(crate::core::sql_scan::normalize_string_literals(stmt), Ok(std::borrow::Cow::Borrowed(_)))
            || crate::core::rql::lock_set::unclosed(stmt, false).is_some()
        {
            return false;
        }
        let mut alone = if stmt.contains(';') { super::split_statements(stmt) } else { Vec::new() };
        if alone.len() > 1 {
            return false;
        }
        let alone = alone.pop();
        let Ok(rewritten) = super::rewrite_statement_text(&self.database, alone.as_deref().unwrap_or(stmt)) else {
            return false;
        };
        let stmt = rewritten.as_ref();
        if !matches!(
            crate::core::rql::lexer_s1::recognize_query_purpose(stmt),
            Some(QueryPurpose::QueryRows(_) | QueryPurpose::InsertRow(_) | QueryPurpose::UpdateRow(_) | QueryPurpose::DeleteRow(_))
        ) {
            return false;
        }
        let rights = crate::core::rights::Rights::of(&self.user, self.temp_session);
        if super::privilege_statements::check_role_noted(&self.database, &self.user, None, stmt, Some(&rights)).await.is_some() {
            return false;
        }
        let unpoliced = matches!(
            crate::core::rql::policies::context_noted(
                &self.database,
                stmt,
                &crate::core::rql::policies::Actor { role: &self.user, superuser: false },
                None,
                Some(&rights),
            )
            .await,
            Ok(None)
        );
        if unpoliced {
            NATIVE_ROLE_FAST_PATH_TAKEN.fetch_add(1, Ordering::Relaxed);
            self.fast_path_taken.fetch_add(1, Ordering::Relaxed);
            *allowed = Some(rights);
        }
        unpoliced
    }

    /// The generation a statement's rights are about to be asked at, for a
    /// role that is held to them; `None` for one that administers.
    pub(crate) fn rights_at(&self) -> Option<u64> {
        (!self.effective_superuser()).then(|| crate::core::rql::privileges::settled_generation(&self.database))
    }

    /// Whether `stmt`, found to be the native path's at [`Self::rights_at`],
    /// still is once it holds its tables: it may have waited for an `ALTER
    /// TABLE … ENABLE ROW LEVEL SECURITY` of one.
    pub(crate) async fn still_in_force(&self, stmt: &str, seen: u64) -> Result<bool, String> {
        super::rights_in_force::still_native(&self.database, stmt, seen).await
    }

    /// What a statement run on the native path is held to as its relations
    /// are opened (`core::rights`): `allowed`, which its check left, and
    /// nothing at all when none did.
    pub(crate) async fn opens(
        &self,
        database: &Arc<Database>,
        allowed: Option<StdArc<crate::core::rights::Rights>>,
        query: &str,
    ) -> crate::core::rights::Runs {
        use crate::core::rights::{Opens, Rights, Runs, Step, shadowing};
        if self.resolve_admin().await && !shadowing() {
            return Runs::Unasked(Step::Administrator);
        }
        let rights = allowed.unwrap_or_else(|| Rights::of(&self.user, self.temp_session));
        Runs::Asked(Opens::new(rights, database, None, false, true, query))
    }

    /// What a watched statement's plain run teaches its template. The
    /// native path types its rows from the statement's description only
    /// when a cell needs it, so the description is worked out here, once
    /// per watched run, and learned with the parse: a learned run retags
    /// from it rather than describing the statement again every time (a
    /// table with a NUMERIC, a document or a timestamp needs a retag on every
    /// answer). The verifying run compares it as it compares the rest.
    ///
    /// When the statement just became ready with an index derivation to
    /// check, answers it, for the caller to hand to [`Self::text_check_index`]
    /// once the lock is released.
    pub(crate) fn text_learn(
        &self,
        watch: NativeWatch,
        mut capture: crate::core::rql::prepared::Capture,
    ) -> Option<(String, super::IndexCheck)> {
        let Some(purpose) = crate::core::rql::lexer_s1::recognize_query_purpose(&watch.query) else {
            return None;
        };
        let Ok(description) = super::result_description(&self.database, &purpose) else {
            return None;
        };
        capture.description = Some(description);
        let mut shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        let Some(shape) = shapes.get_mut(watch.template.as_str()) else {
            return None;
        };
        if !std::ptr::eq(shape.generations.as_ptr(), StdArc::as_ptr(&self.database.schema_generation)) {
            return None;
        }
        super::learn_into(
            &self.database,
            &mut shape.prepared,
            &watch.template,
            watch.generation,
            watch.literals,
            watch.classes,
            capture,
        );
        super::pending_index(&shape.prepared).map(|check| (watch.template, check))
    }

    /// Checks a template's pending index derivation (`text_learn`'s answer)
    /// with no lock held, and records the answer if the template still
    /// holds that derivation.
    pub(crate) async fn text_check_index(&self, template: String, check: super::IndexCheck) {
        let ok = Box::pin(super::check_index(&self.database, &check)).await;
        let mut shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(shape) = shapes.get_mut(template.as_str()) {
            super::settle_index(&self.database, &mut shape.prepared, &check, ok);
        }
    }

    /// What this connection's learned parses make of a `UNION ALL` of point
    /// reads (`point_unions`), for a statement that has passed the native
    /// path's gates.
    pub(crate) fn point_union(&self, branches: &[super::point_unions::Branch<'_>]) -> super::PointUnion {
        if !self.idle() || !super::text_shapes_on().load(Ordering::Relaxed) {
            return super::PointUnion::Declined;
        }
        let shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        super::point_unions::ask(&self.database, &shapes, branches)
    }

    /// Counts a run of one branch by itself, which teaches its parse.
    pub(crate) fn point_union_lesson(&self, branch: &super::point_unions::Branch<'_>) {
        let mut shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        super::point_unions::note_lesson(&self.database, &mut shapes, branch);
    }

    /// A learned parse met a table reshaped since (`prepared::STALE_PLAN`):
    /// its template is learned again.
    pub(crate) fn text_forget(&self, template: &str) {
        let mut shapes = self.text_shapes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(shape) = shapes.get_mut(template) {
            shape.prepared = super::PreparedSelect::Unknown;
        }
    }

    /// This connection, counted in `catalog` (the server's) among its
    /// database's sessions for as long as it is open, and resolving its
    /// statements against that catalogue, as a pgwire connection does.
    /// Without the count a native connection was never counted: `SHOW
    /// DATABASES` said `sessions` 0 for a database native clients were
    /// using, and `DROP DATABASE` did not see them.
    ///
    /// The server's catalogue itself, not a view of the one database: under
    /// a one-database view `SHOW DATABASES` listed only this connection's
    /// database, and `CREATE DATABASE` answered success having made an
    /// in-memory database inside the view, which nothing else could see and
    /// which was gone when the connection closed.
    pub(crate) fn attach(self, catalog: &Arc<DatabaseCatalog>) -> Self {
        let name = self.database.name.clone();
        if let Some(guard) = catalog.connect(&name) {
            *self.attached.lock().unwrap_or_else(|e| e.into_inner()) = Some(guard);
            let _ = self.catalog.set(catalog.clone());
        }
        self
    }

    /// [`Self::needs_session_path_noting`], for its answer alone.
    #[cfg(test)]
    pub(crate) async fn needs_session_path(&self, query: &str) -> bool {
        self.needs_session_path_noting(query, &mut None).await
    }

    /// Whether `query` needs pgwire's statement path, not the native
    /// autocommit one: a CTE or derived table, a view, a statement of the
    /// objects kept above the engine (views, sequences, routines, triggers,
    /// MERGE, temporary tables, grants), a call of a user's function or a
    /// sequence function, a write to a table with triggers, a temporary
    /// table, or a correlated subquery. Such a statement runs through
    /// [`Self::run_alone`].
    ///
    /// What its check allows the role is left in `allowed`, as
    /// [`Self::learned_needs_session_path`] leaves it.
    pub(crate) async fn needs_session_path_noting(
        &self,
        query: &str,
        allowed: &mut Option<StdArc<crate::core::rights::Rights>>,
    ) -> bool {
        if self.login_needs_session() {
            return true;
        }
        let database = &self.database;
        // From its first word: the checks below read the leading words, and a
        // note before a CREATE hid it (its creator was not made the owner).
        let stmt = crate::core::sql_scan::after_leading_comments(query.trim());
        // A Raft group's member: a schema change runs in a block of its own
        // (`run_alone`), so one that does not commit is undone.
        // So does an `ALTER TABLE` of several changes, whose first stayed
        // when a later one failed.
        if super::certified_ddl(database, stmt) || super::several_changes(stmt).is_some() {
            return true;
        }
        // Refused there (`run_in`), where the temporary tables are known.
        #[cfg(feature = "sharding")]
        if super::one_shard::concerns(database, stmt) {
            return true;
        }
        // A query over columnar tables: the session path hands it to the
        // vectorised engine whole, before anything splits its subqueries.
        #[cfg(feature = "columnar")]
        if crate::core::columnar::exec::wants(database, stmt) {
            return true;
        }
        // Ledger and vault statements: the session path says who runs them
        // (`ledger_hooks::with_session`), which their privileges and a
        // vault's audit need. Making a ledger table or a vault is one of them:
        // who asks decides whether it may name a key or an anchor of the
        // server's own. Read without comments, as the parser reads it.
        let special = |stmt: &str| {
            crate::core::ledger_hooks::is_ledger_statement(stmt) || crate::core::rql::ledger_ddl::split(stmt).is_some()
        };
        if special(stmt)
            || (!begins_with_data_verb(stmt)
                && (stmt.contains("/*") || stmt.contains("--"))
                && special(&crate::core::rql::lexer_s1::strip_sql_comments(stmt)))
        {
            return true;
        }
        // A table with an encrypted column: the session path guards the
        // text and knows whose role may read the plaintext.
        if crate::core::column_crypto::touches(database, stmt) {
            return true;
        }
        // A unique index on an expression: the session path adds the
        // hidden columns it is kept in (`rql::expression_key`).
        if crate::core::rql::expression_key::is_statement(stmt) {
            return true;
        }
        // The schema-object statements below each begin with CREATE, DROP,
        // ALTER, CALL, MERGE, GRANT, REVOKE or COMMENT, so a statement that begins
        // with a reading or writing verb is none of them. Each parser
        // tokenized or uppercased the whole text before it looked at its
        // first word: an eighth of a native point query.
        let schema_object = || {
            // One written with comments among its words is known by them there.
            crate::core::sql_scan::plain_schema_change(stmt).is_some()
                || crate::core::rql::views::parse_view_statement(stmt).is_some()
                // `CREATE | DROP | ALTER DATABASE`: pgwire's path makes the
                // database in the server's catalogue (`attach`), with its roles.
                || crate::core::database::catalog::parse_database_statement(stmt).is_some()
                || crate::core::rql::sequence_catalog::parse_sequence_statement(stmt).is_some()
                || crate::core::rql::functions::parse_routine_statement(stmt).is_some()
                || crate::core::rql::triggers::parse_trigger_statement(stmt).is_some()
                || crate::core::rql::merge::parse_merge(stmt).is_some()
                || crate::core::rql::user_types::parse_type_statement(stmt).is_some()
                || crate::core::rql::domains::parse_domain_statement(stmt).is_some()
                || crate::core::rql::collations::parse(stmt).is_some()
                || crate::core::rql::privileges::parse_privilege_statement(stmt).is_some()
                // `COMMENT ON TABLE | COLUMN …`: stored by pgwire's path
                // (`rql::comments`); the engine has no statement of that name.
                || crate::core::rql::comments::parse(stmt).is_some()
                // Row-level security's statements (`rql::policies`).
                || crate::core::rql::policies::parse_policy_statement(stmt).is_some()
        };
        // The statements of a settling table: the engine has none of them.
        #[cfg(feature = "columnar")]
        if !begins_with_data_verb(stmt) && super::declared_partition_statements::settling::parse(stmt).is_some() {
            return true;
        }
        // A correlated scalar subquery and a derived table are both written
        // in parentheses: a statement with none has neither, and is not
        // searched for them keyword by keyword.
        let parenthesised = stmt.contains('(');
        if (parenthesised && crate::core::rql::correlated::rewrite_select(stmt).is_some())
            || crate::core::rql::cte::has_with_clause(stmt)
            // `VALUES (1), (2)`: the session path writes it out as a SELECT
            // over the list, whose rows it makes a relation of; the engine
            // knows neither text.
            || crate::core::sql_scan::starts_with_keyword(stmt, "VALUES")
            || (parenthesised && crate::core::rql::cte::next_derived_table(stmt).is_some())
            || (!begins_with_data_verb(stmt)
                && (is_session_statement(stmt)
                    || schema_object()
                    || super::alter_objects::parse(stmt).is_some()
                    // Refused there, as over pgwire.
                    || super::trigger_exec::drop_concurrently_refusal(stmt).is_some()))
            // `current_database()`, `current_user`, `current_setting(…)`:
            // read from the session, which the native path has none of.
            || super::session_values::names_any(stmt)
        {
            return true;
        }
        // A locking clause that names what its FROM does not have: refused
        // there, and ignored by the engine.
        if super::view_locks::named(database, stmt).is_some() {
            return true;
        }
        // One of a table without a key, which is locked as a whole there.
        if super::view_locks::of_unkeyed(database, stmt) {
            return true;
        }
        // One of a query that takes `WITH TIES`: as many rows as it gives.
        if super::view_locks::takes_ties(stmt) {
            return true;
        }
        // One of a column-only table: run in a transaction there.
        #[cfg(feature = "columnar")]
        if !matches!(super::view_locks::by_column(database, stmt), Ok(false)) {
            return true;
        }
        // A client's own collation (`rql::collations`).
        if crate::core::rql::collations::may_use_one(database, stmt) {
            return true;
        }
        // The oid of a row's table, which pgwire's path writes in.
        if super::table_oids::mentioned(stmt) {
            return true;
        }
        // `rdb_index_check(…)`, `rdb_verify_table(…)`, `rdb_verify_database()`:
        // pgwire's path answers them (rows, and notices for the remarks); the
        // engine has no such function. The byte search keeps the parse off
        // every other statement.
        if parenthesised
            && crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"rdb_")
            && super::names_admin_function(stmt)
        {
            return true;
        }
        // The first forty bytes, cut back to a character boundary: only its
        // first word and short ASCII prefixes (`CREATE TEMP`) are read.
        let mut head_end = stmt.len().min(40);
        while !stmt.is_char_boundary(head_end) {
            head_end -= 1;
        }
        let upper_head = stmt[..head_end].to_ascii_uppercase();
        // A table's row-level security policies are dropped with it and
        // follow its columns' names (`policies::rename_column`), and so do
        // the views that read it and its partial and expression indexes. A
        // column's change to or from an enum or a domain is several actions
        // (`rql::type_changes`). Its owner and grants, and its columns',
        // follow it too (`rql::privileges`).
        let table_changes = || {
            let mut words = stmt.split(|c: char| !c.is_ascii_alphabetic()).filter(|w| !w.is_empty());
            (upper_head.starts_with("ALTER") || upper_head.starts_with("DROP"))
                && words.nth(1).is_some_and(|w| w.eq_ignore_ascii_case("TABLE"))
        };
        if table_changes()
            && (database.has_table(crate::core::rql::policies::POLICY_TABLE)
                || database.has_table(crate::core::rql::privileges::ACL_TABLE)
                || crate::core::rql::views::has_any(database)
                || database.has_table(crate::core::rql::user_types::TYPE_TABLE)
                || database.has_table(crate::core::rql::domains::DOMAIN_TABLE)
                || database.has_table(crate::core::rql::declared_indexes::DECL_TABLE))
        {
            return true;
        }
        if upper_head.starts_with("CREATE TEMP")
            || upper_head.starts_with("CREATE LOCAL TEMP")
            || upper_head.starts_with("CREATE GLOBAL TEMP")
        {
            return true;
        }
        // A `DO` block is PL/pgSQL, which pgwire's session runs
        // (`trigger_exec`); the engine has no statement of that name.
        if super::trigger_exec::parse_do(stmt).is_some() {
            return true;
        }
        // `SHOW search_path`, `SHOW TimeZone`: a session parameter, which
        // pgwire's session answers. The engine's own SHOW statements (`SHOW
        // BACKUPS`, `SHOW QUERIES`, …) stay on the native path. An
        // autocommit statement has no session of its own (see the module's
        // notes), so the answer is what a fresh session holds: the server's
        // defaults.
        if upper_head.starts_with("SHOW") && self.is_session_show(stmt) {
            return true;
        }
        let has = |needle: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(stmt, needle);
        // The four sequence functions all hold `val`: one scan of a statement
        // that names none of them, where there were five.
        if (has(b"val") && (has(b"nextval") || has(b"currval") || has(b"setval") || has(b"lastval")))
            || has(b"pg_get_serial_sequence")
        {
            return true;
        }
        // `pg_temp.t` may be there for nobody, and is not `public.t`
        // (`temp_views::as_meant`).
        if has(b"pg_temp") {
            return true;
        }
        // `set_config(…)`, an advisory lock, a signal to another session:
        // the session's, which the engine has no function for.
        if parenthesised && (has(b"set_config") || has(b"advisory_") || has(b"cancel_backend") || has(b"terminate_backend")) {
            return true;
        }
        {
            let temps = self.temp_tables.lock().unwrap_or_else(|e| e.into_inner());
            if super::temp_tables::rewrite(&temps, stmt).is_some()
                || super::temp_sequences::may_name(&temps, stmt)
                || super::temp_sequences::names_one(database, self.temp_session, stmt)
            {
                return true;
            }
            // A default's function may read one that a write does not name.
            if !temps.is_empty() && crate::core::rql::functions::has_functions(database) && !crate::core::sql_scan::starts_with_keyword(stmt, "SELECT") {
                return true;
            }
        }
        if crate::core::rql::views::may_name_a_view(database, stmt).await
            || crate::core::rql::functions::may_call_a_routine(database, stmt).await
            || crate::core::rql::declared_partitions::parse_statement(stmt).is_some()
            || crate::core::rql::declared_partitions::may_name_a_parent(database, stmt).await
        {
            return true;
        }
        // A privilege check (a non-superuser's statement), with or without
        // an ACL: without one, every relation is unowned and refused to it
        // (`privilege_statements::check` fails closed), which the native
        // path, checking nothing, would have run. Or the owner a new relation
        // is given. A superuser's other statements stay on the native path.
        if (!self.resolve_admin().await && !self.checked_noting(query, allowed).await)
            || (database.has_table(crate::core::rql::privileges::ACL_TABLE)
                && (upper_head.starts_with("CREATE") || crate::core::sql_scan::select_into(stmt).is_some()))
        {
            return true;
        }
        // A write of a table with a DEFAULT that asks the session, which a
        // native statement runs without; an UPDATE or a DELETE may set it by a
        // foreign key's action, in any table.
        if crate::core::rql::table_defaults::may_ask_the_session() {
            let asks = |table: &str| {
                database.schema_view(table).is_some_and(|view| {
                    let defaults = &view.schema().defaults;
                    crate::core::rql::table_defaults::may_have(defaults)
                        && defaults.iter().any(|d| crate::core::rql::table_defaults::asks_now(database.id, d))
                })
            };
            let written = || {
                crate::core::rql::lock_set::relation_references(stmt)
                    .iter()
                    .any(|r| r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare && asks(&r.name))
            };
            match upper_head.split_whitespace().next().unwrap_or("") {
                "UPDATE" | "DELETE" => return true,
                "INSERT" if written() => return true,
                _ => {}
            }
        }
        // A write of a table whose checks or generated columns ask more than
        // their row, or of one a foreign key's action reaches such a table
        // from: of the session, and a row at a time.
        if crate::core::rql::asked::any_declared() {
            let head = upper_head.split_whitespace().next().unwrap_or("");
            if matches!(head, "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "WITH") {
                for r in crate::core::rql::lock_set::relation_references(stmt) {
                    if r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare
                        && (crate::core::rql::asked::of_table(database, &r.name)
                            || super::trigger_exec::may_fire(database, stmt, &r.name).await)
                    {
                        return true;
                    }
                }
            }
        }
        // A write that fires a trigger, of its own table or of one its foreign
        // keys' actions reach: the engine fires none.
        if database.has_table(crate::core::rql::triggers::TRIGGER_TABLE) {
            let head = upper_head.split_whitespace().next().unwrap_or("");
            if matches!(head, "INSERT" | "UPDATE" | "DELETE" | "TRUNCATE") {
                for r in crate::core::rql::lock_set::relation_references(stmt) {
                    if r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare
                        && super::trigger_exec::may_fire(database, stmt, &r.name).await
                    {
                        return true;
                    }
                }
                if head == "TRUNCATE" {
                    return true;
                }
            }
        }
        false
    }

    /// Whether `stmt` is a `SHOW` the engine has no statement for: a session
    /// parameter (`SHOW search_path`), which pgwire's session answers, or
    /// one it refuses as PostgreSQL does (42704). The engine's own `SHOW`
    /// statements (`SHOW TABLES`, `SHOW BACKUPS`, `SHOW QUERIES`, …) are
    /// recognised by it and stay on the native path.
    fn is_session_show(&self, stmt: &str) -> bool {
        let mut words = stmt.trim_start().split_whitespace();
        words.next().is_some_and(|w| w.eq_ignore_ascii_case("SHOW"))
            && crate::core::rql::lexer_s1::recognize_query_purpose(stmt).is_none()
    }

    /// Whether `query` is this session's to run rather than the native
    /// autocommit path's: a block is open, the session holds a role or a
    /// timeout, the statement is transaction control, or the session refuses
    /// everything.
    pub(crate) fn takes(&self, query: &str) -> bool {
        !self.idle() || is_transaction_control(query)
    }

    /// Whether this connection's user administers: a superuser who
    /// authenticated, or for a connection that proved nothing, what its role
    /// makes it (`auth::trust_login`: no roles at all, or a superuser role).
    /// Resolved once, before the first session state is made.
    pub(crate) async fn resolve_admin(&self) -> bool {
        if self.authenticated {
            return self.superuser;
        }
        *self
            .trust_admin
            .get_or_init(|| async { crate::auth::trust_login(&self.database, &self.user, None).await.unwrap_or(false) })
            .await
    }

    /// What [`Self::resolve_admin`] found, for a session state; false before
    /// it ran (fails closed).
    fn effective_superuser(&self) -> bool {
        if self.authenticated { self.superuser } else { self.trust_admin.get().copied().unwrap_or(false) }
    }

    /// `answer`, an error of the native path's own, with as much of the key or
    /// the row it is about as this connection's role is told (`told_keys`).
    pub(crate) async fn told(&self, answer: Vec<u8>, statement: &crate::core::cancel::StatementCancel, query: &str) -> Vec<u8> {
        use super::told_keys::{Reader, shortened_for, shown_row};
        let row = statement.take_failing_row();
        let Some(message) = answer.get(1..).and_then(|text| std::str::from_utf8(text).ok()) else { return answer };
        if row.is_none() && !message.contains(": key (") {
            return answer;
        }
        let reader = (!self.resolve_admin().await).then(|| Reader::role(&self.user));
        let about = row.as_deref().filter(|row| message.contains(row.message.as_str()));
        let worded = match (&reader, about) {
            (_, Some(row)) if !row.columns.is_empty() => {
                let shown = Box::pin(shown_row(&self.database, reader.as_ref(), row, Some(query))).await;
                shown.map(|shown| format!("{message}: failing row contains {shown}"))
            }
            (Some(reader), about) => Box::pin(shortened_for(&self.database, reader, about, message)).await,
            (None, _) => None,
        };
        match worded {
            Some(message) => native_error_text(&message),
            None => answer,
        }
    }

    /// Why every request of this connection is refused, if it is.
    fn refuses(&self) -> Option<(&'static str, &'static str)> {
        let mode = self.mode.load(Ordering::Acquire);
        if mode & ENDED != 0 {
            return Some(("57P01", ENDED_MESSAGE));
        }
        (mode & POISONED != 0).then_some((
            "08006",
            "this connection's transaction was rolled back by the server after an internal error; \
             open a new connection",
        ))
    }

    /// What of `state` outlives the request it just ran.
    fn lasts(&self, state: &SessionState) -> Lasts {
        // What a session of this connection starts with (`new_state`).
        let (timeout, lock_timeout, shape_change, memory, _, login) = state.startup_settings;
        let has = |key: &str| state.settings.contains_key(key);
        let held = state.session_user.is_some()
            || state.principal.name != self.user
            || state.statement_timeout_ms != timeout
            || state.lock_timeout_ms != lock_timeout
            || state.statement_memory != memory
            || state.synchronous_commit != login.synchronous_commit
            || state.default_isolation != login.isolation.unwrap_or_default()
            || state.default_read_only != login.read_only.unwrap_or(false)
            || state.partition_trace
            || has("default_table_access_method")
            || has("hnsw.ef_search")
            || has(crate::core::rql::assignment::IMPLICIT_PARAMETER)
            || has(crate::core::statement_clock::FRONT_END_PARAMETER)
            || has(crate::core::rql::cte::RECURSION_PARAMETER);
        if held {
            return Lasts::Held;
        }
        // A custom setting made for the statement alone (`set_config(…, true)`)
        // leaves the key behind, empty, as in PostgreSQL. A shared connection
        // has lost nothing with that, so it is no reason to refuse.
        let set = |(key, value): (&String, &String)| !(self.multiplexed && value.is_empty() && key.contains('.'));
        let kept = state.settings.iter().any(set)
            || !state.sql_prepared.is_empty()
            || !state.cursors.is_empty()
            || state.advisory.holds_session_lock()
            || state.shape_change != shape_change.unwrap_or_default()
            || state.idle_session_timeout != login.idle_session.unwrap_or(state.limits.idle_session_timeout)
            || state.idle_in_transaction_timeout
                != login.idle_in_transaction.unwrap_or(state.limits.idle_in_transaction_session_timeout);
        if kept { Lasts::Kept } else { Lasts::Nothing }
    }

    /// After a request: the state is let go unless a block is open in it or
    /// something of it lasts, and the mode says which.
    fn settle(&self, slot: &mut Option<SessionState>) {
        // The cursors of a block that has ended go with it.
        if let Some(state) = slot.as_mut().filter(|s| !s.cursors.is_empty()) {
            state.cursors.sweep(state.transaction.as_ref().map(|t| t.id));
        }
        let Some(state) = slot.as_ref() else {
            return;
        };
        let lasts = self.lasts(state);
        let mut now = 0;
        if state.transaction.is_some() {
            now |= IN_BLOCK;
        }
        if lasts == Lasts::Held {
            now |= HELD;
        }
        if now == 0 && lasts == Lasts::Nothing {
            *slot = None;
        }
        let _ = self
            .mode
            .try_update(Ordering::AcqRel, Ordering::Acquire, |mode| Some((mode & (POISONED | ENDED)) | now));
    }

    /// A state of one request goes with it: an `application_name` it set is
    /// not the connection's.
    fn forget(&self, state: &SessionState) {
        if state.settings.contains_key("application_name")
            && let Some(connection) = super::current_session_cancel()
        {
            connection.set_application_name(self.application_name());
        }
    }

    /// Runs one statement (already known to be one) of this connection.
    pub(crate) async fn run(&self, query: &str) -> Vec<u8> {
        self.resolve_admin().await;
        if let Some((code, message)) = self.refuses() {
            return native_error(code, message);
        }
        if self.multiplexed {
            return native_error(
                "0A000",
                "transaction control needs a connection of its own: a multiplexed (rastcp/2) connection \
                 is shared by many callers, and a transaction on it would take in their statements too. \
                 Open a rastcp/1 connection for the transaction (rasterizeddb_client: Client::begin)",
            );
        }
        let Ok(mut slot) = self.state.try_lock() else {
            return native_error(
                "08P01",
                "another request on this connection is still running inside its transaction: a \
                 transaction's statements must be sent one at a time, each after the answer to the last",
            );
        };

        let state = slot.get_or_insert_with(|| self.new_state());
        let answer = as_its_client(state.front_end, self.run_whole(state, query, false)).await;
        self.settle(&mut slot);
        answer
    }

    /// One statement in `state`, a schema change on a Raft group's member
    /// in a block of its own. `alone` as [`Self::run_in`]'s.
    async fn run_whole(&self, state: &mut SessionState, query: &str, alone: bool) -> Vec<u8> {
        // As pgwire runs one (`open_implicit_block`). Its commit is
        // certified; one that fails (40001, or no leader) undoes the change,
        // which an autocommitted one left on this node alone.
        let block = state.transaction.is_none() && {
            let stmt = crate::core::sql_scan::after_leading_comments(query.trim());
            super::certified_ddl(&self.database, stmt) || super::several_changes(stmt).is_some()
        };
        if block {
            let opening: Answering<'_> = Box::pin(self.run_in(state, "BEGIN", alone));
            let _ = opening.await;
        }
        let answering: Answering<'_> = Box::pin(self.run_in(state, query, alone));
        let mut answer = answering.await;
        if block && state.transaction.is_some() {
            let failed = answer.first() == Some(&3) || state.transaction.as_ref().is_some_and(|t| t.failed);
            let ending: Answering<'_> = Box::pin(self.run_in(state, if failed { "ROLLBACK" } else { "COMMIT" }, alone));
            let end = ending.await;
            if !failed && end.first() == Some(&3) {
                answer = end;
            }
        }
        self.keep_temp_tables(state);
        // Cancelled by the end of the session, not by a caller.
        if answer.first() == Some(&3) && super::current_session_cancel().is_some_and(|s| s.is_terminated()) {
            return native_error("57P01", ENDED_MESSAGE);
        }
        answer
    }

    /// One statement outside a block through pgwire's whole path: for a
    /// statement that needs what the native path does not have (a correlated
    /// subquery's `LATERAL` join, run in the statement transaction pgwire
    /// opens around it, a `SET`, an advisory lock). On `rastcp/1` it runs in
    /// the connection's state, if it keeps one, and what it sets lasts. On
    /// `rastcp/2` it has a state of its own, and one that would have to
    /// outlive it is refused. Never called with a block open (`takes` routes
    /// every statement of one to `run`).
    pub(crate) async fn run_alone(&self, query: &str) -> Vec<u8> {
        self.resolve_admin().await;
        if let Some((code, message)) = self.refuses() {
            return native_error(code, message);
        }
        let mut held = if self.multiplexed { None } else { self.state.try_lock().ok() };
        let Some(slot) = held.as_deref_mut() else {
            let mut state = self.new_state();
            let answer = as_its_client(state.front_end, self.run_whole(&mut state, query, true)).await;
            roll_back(&self.database, &mut state).await;
            self.forget(&state);
            if answer.first() != Some(&3) && self.lasts(&state) != Lasts::Nothing {
                return native_error("0A000", NEEDS_ITS_OWN);
            }
            return answer;
        };
        let state = slot.get_or_insert_with(|| self.new_state());
        let answer = as_its_client(state.front_end, self.run_whole(state, query, false)).await;
        // Not reachable for a statement that is not transaction control, but
        // a block left open here would hold its locks with no client to end
        // it.
        roll_back(&self.database, state).await;
        self.settle(slot);
        answer
    }

    /// A [`DESCRIBE_PREFIX`] request: the columns `query` answers with, as
    /// pgwire describes a prepared statement (`describe_in_session`), and the
    /// transaction status the connection is in. Nothing is run, and the
    /// connection's block, if one is open, is left exactly as it was.
    pub(crate) async fn describe(&self, query: &str) -> Vec<u8> {
        self.resolve_admin().await;
        // As the statement runs (`run_in`).
        if self.database.kept_names_unread() {
            Box::pin(Database::read_kept_names(&self.database)).await;
        }
        let stored = self.database.stored_names_in(query);
        let query = stored.as_deref().unwrap_or(query);
        if self.is(ENDED) {
            return simple_error("57P01", ENDED_MESSAGE, b'I');
        }
        let status = if self.is(POISONED) {
            b'E'
        } else if self.is(IN_BLOCK) {
            b'T'
        } else {
            b'I'
        };
        if let Some((code, message)) = crate::core::stack_limit::refuse_nesting(query.as_bytes()) {
            return simple_error(code, &message, status);
        }
        // The session's: its prepared statements, its temporary tables, what
        // its role is called.
        let held = if self.multiplexed { None } else { self.state.try_lock().ok() };
        let made;
        let state = match held.as_deref().and_then(Option::as_ref) {
            Some(state) => state,
            None => {
                made = self.new_state();
                &made
            }
        };
        let began = std::time::Instant::now();
        let described = until_stopped(text_signal(state, query), as_its_client(state.front_end, Box::pin(describe_in_session(&self.database, state, query))));
        let described = {
            use futures::FutureExt;
            match std::panic::AssertUnwindSafe(described).catch_unwind().await {
                Ok(Ok(Ok(described))) => Ok(described),
                Ok(Ok(Err(reason))) => {
                    let message = reason.eval_error().as_str();
                    note_unrun(state, began, query, message);
                    Err(message.to_string())
                }
                Ok(Err(e)) => Err(e.to_string()),
                Err(payload) => match crate::core::stack_limit::said(&*payload).map(str::to_string) {
                    Some(message) => Err(message),
                    None => std::panic::resume_unwind(payload),
                },
            }
        };
        match described {
            // A statement that is no SELECT and still answers with rows (a write with RETURNING)
            // is described by the columns it names, where it names any.
            Ok(Some((fields, _))) if !fields.is_empty() => {
                let mut answer = vec![SIMPLE_ANSWER];
                // Into the answer's own bytes: a `Vec<u8>` takes every write whole.
                if let Err(e) = describing(&self.database, query, state.current_tx(), send_row_description(&mut answer, &fields, &[])).await {
                    return simple_error("XX000", &e.to_string(), status);
                }
                answer.push(b'Z');
                answer.extend_from_slice(&5i32.to_be_bytes());
                answer.push(status);
                answer
            }
            Ok(_) => {
                let mut answer = simple_complete("DESCRIBE");
                if let Some(last) = answer.last_mut() {
                    *last = status;
                }
                answer
            }
            Err(message) => simple_error(sqlstate_for(&message), &message, status),
        }
    }

    /// [`SIMPLE_ANSWER`], for the native statement tests.
    #[cfg(test)]
    pub(crate) const SIMPLE_ANSWER_FOR_TESTS: u8 = SIMPLE_ANSWER;

    /// A request in the simple-query form ([`SIMPLE_QUERY_PREFIX`]): `query`
    /// runs exactly as a PostgreSQL client's simple query does
    /// (`handle_simple_query`), and the answer is [`SIMPLE_ANSWER`] followed
    /// by the PostgreSQL messages it wrote, `ReadyForQuery` included. So the
    /// caller gets what pgwire would have sent it: each result's column names
    /// and type OIDs, every cell as PostgreSQL's text, each statement's
    /// command tag, errors with their SQLSTATE, notices, and several
    /// statements in one request as one implicit transaction.
    ///
    /// On `rastcp/1` the request is the connection's: a `BEGIN` in it opens
    /// the connection's block, which later requests of either form run in.
    /// On `rastcp/2`, which unrelated callers share, the request gets a
    /// session of its own, so a block must end within it; one left open is
    /// rolled back and the answer ends with an error saying so.
    pub(crate) async fn run_simple(&self, query: &str, options: &SimpleOptions) -> Vec<u8> {
        self.resolve_admin().await;
        if let Some((code, message)) = self.refuses() {
            return simple_error(code, message, b'I');
        }
        // Held to the end of the query, so a CANCEL finds it for exactly that
        // long.
        let registration = match &options.cancel {
            Some(token) => match crate::core::cancel::register_token(self.database.id, &self.user, token) {
                Some(registration) => Some(registration),
                None => {
                    return simple_error(
                        "08P01",
                        "another query of this user is still running under the same cancel token: \
                         choose a fresh token for each query",
                        if self.is(IN_BLOCK) { b'T' } else { b'I' },
                    );
                }
            },
            None => None,
        };
        let run = SimpleRun {
            cancel: registration.as_ref().map(|r| r.session()),
            rows: options.rows,
            alone: self.multiplexed,
        };
        if self.multiplexed {
            let mut state = self.new_state();
            // Of an erased type, as below.
            let answering: Answering<'_> = Box::pin(as_its_client(state.front_end, Box::pin(self.simple_in(&mut state, query, &run))));
            let mut answer = answering.await;
            // The connection's temporary tables outlive the request, as
            // `run_alone` keeps them; without this one made by a simple
            // query was gone by the next ("Table not found").
            self.keep_temp_tables(&mut state);
            self.forget(&state);
            if roll_back(&self.database, &mut state).await {
                answer.extend_from_slice(&simple_error(
                    "0A000",
                    "the transaction was rolled back: a multiplexed (rastcp/2) connection is shared by many \
                     callers, so a transaction must end in the request that began it. Open a rastcp/1 \
                     connection to keep one open between requests",
                    b'I',
                )[1..]);
            } else if self.lasts(&state) != Lasts::Nothing
                && split_statements(query).len() <= 1
                && read_messages(&answer[1..]).is_some_and(|said| said.error.is_none())
            {
                // Alone in its request, it was for the ones after it.
                return simple_error("0A000", NEEDS_ITS_OWN, b'I');
            }
            return answer;
        }
        let Ok(mut slot) = self.state.try_lock() else {
            return simple_error(
                "08P01",
                "another request on this connection is still running inside its transaction: a \
                 transaction's statements must be sent one at a time, each after the answer to the last",
                b'T',
            );
        };
        let state = slot.get_or_insert_with(|| self.new_state());
        // Of an erased type: a connection proves its own future `Send` up to
        // here, and not through every statement's to the compiler's limit.
        let answering: Answering<'_> = Box::pin(as_its_client(state.front_end, Box::pin(self.simple_in(state, query, &run))));
        let answer = answering.await;
        self.keep_temp_tables(state);
        self.settle(&mut slot);
        answer
    }

    async fn simple_in(&self, state: &mut SessionState, query: &str, run: &SimpleRun) -> Vec<u8> {
        // As the message loop sets them for a `Query` message.
        state.message_us = crate::core::statement_clock::wall_us();
        state.error_in_batch = false;
        state.native_capture = false;
        state.native_result = None;
        let mut sink = NativeSink::simple(run.rows);
        // Room to read a long text, as the message loop asks for it.
        state.text_room = 0;
        let _for_text = match crate::core::large_memory::text_need(query.as_bytes()) {
            0 => None,
            need => match Box::pin(crate::core::large_memory::room_for_text(query.len() as u64, need)).await {
                Ok(room) => {
                    state.text_room = room.bytes();
                    Some(room)
                }
                Err(e) => {
                    let _ = fail_statement(state, &mut sink, "53200", e).await;
                    state.error_in_batch = false;
                    state.statement_failed = false;
                    let status = state.ready_status();
                    let _ = send_ready_for_query(&mut sink, status).await;
                    return sink.out;
                }
            },
        };
        // One of several is refused where they run; alone, a gateway takes it
        // to its home shard, whatever it is (as in [`Self::run_in`]).
        #[cfg(feature = "sharding")]
        if super::one_shard::concerns(&self.database, query)
            && split_statements(query).len() == 1
            && !state.transaction.as_ref().is_some_and(|t| t.failed)
            && let Some((code, message)) = super::one_shard::refusal(&self.database, state, query).await
        {
            let _ = fail_statement(state, &mut sink, code, &message).await;
            state.error_in_batch = false;
            state.statement_failed = false;
            let status = state.ready_status();
            let _ = send_ready_for_query(&mut sink, status).await;
            return sink.out;
        }
        let ran = match &run.cancel {
            // Each statement publishes itself in the slot as it starts
            // (`execute_recorded`), as a pgwire session's statements do.
            Some(cancel) => {
                super::SESSION_CANCEL
                    .scope(cancel.clone(), answered(handle_simple_query(&self.database, state, &mut sink, query)))
                    .await
            }
            None => answered(handle_simple_query(&self.database, state, &mut sink, query)).await,
        };
        state.native_result = None;
        state.error_in_batch = false;
        state.statement_failed = false;
        match ran {
            Ok(()) => sink.out,
            Err(e) => {
                // What ends a pgwire session (see `run_in`) poisons this
                // connection, with the messages so far kept and the failure
                // after them.
                self.end_failed(state, &e, run.alone).await;
                let message = e.to_string();
                sink.out
                    .extend_from_slice(&simple_error(sqlstate_for(&message), &message, b'I')[1..]);
                sink.out
            }
        }
    }

    /// A statement ended with `e`, or unwound, in a way that leaves the
    /// block it ran in unknown: the block is rolled back. The connection is
    /// poisoned with it, unless the statement ran in a session of its own
    /// (`alone`), which nothing after it uses. It is poisoned outside a block
    /// too when the session keeps something: an unwind may have left it a
    /// `SECURITY DEFINER` function's owner, and without what it keeps (a
    /// `SET ROLE`) the next statement would run as someone else.
    async fn end_failed(&self, state: &mut SessionState, e: &io::Error, alone: bool) {
        let had_block = roll_back(&self.database, state).await;
        if had_block {
            log::warn!("a native statement failed internally ({e}); its transaction is rolled back");
        }
        if !alone && (had_block || self.lasts(state) != Lasts::Nothing) {
            self.mode.fetch_or(POISONED, Ordering::AcqRel);
        }
    }

    /// `alone`: `state` was made for this statement, not the connection's.
    async fn run_in(&self, state: &mut SessionState, query: &str, alone: bool) -> Vec<u8> {
        state.message_us = crate::core::statement_clock::wall_us();
        state.error_in_batch = false;
        state.native_capture = true;
        state.native_result = None;
        let mut sink = NativeSink::default();

        // Room to read a long text, as a simple query asks for it.
        state.text_room = 0;
        let _for_text = match crate::core::large_memory::text_need(query.as_bytes()) {
            0 => None,
            need => match Box::pin(crate::core::large_memory::room_for_text(query.len() as u64, need)).await {
                Ok(room) => {
                    state.text_room = room.bytes();
                    Some(room)
                }
                Err(e) => {
                    let _ = fail_statement(state, &mut sink, "53200", e).await;
                    state.statement_failed = false;
                    return native_error("53200", e);
                }
            },
        };

        // As a simple query reads its text (`handle_simple_query`): escape
        // and dollar-quoted strings normalised before anything splits it,
        // and a text that cannot be fails the block it was sent in.
        let began = std::time::Instant::now();
        let escapes = state.strings_escape();
        let read = reading(long_text_signal(state, query), || {
            if let Some(refusal) = escapes.then(|| super::unread_escape(query)).flatten() {
                return Err(refusal);
            }
            crate::core::sql_scan::normalize_string_literals(query)
                .map(|text| split_statements(&text))
                .map(|all| all.into_iter().map(|stmt| self.database.stored_names_in(&stmt).unwrap_or(stmt)).collect::<Vec<_>>())
                .map_err(crate::core::sql_scan::text_refusal)
        });
        let read = read.unwrap_or_else(|e| {
            note_unrun(state, began, query, &e);
            Err((sqlstate_for(&e), e))
        });
        let statements = match read {
            Ok(statements) => statements,
            Err((code, e)) => {
                let _ = fail_statement(state, &mut sink, code, &e).await;
                state.statement_failed = false;
                return native_error(code, &e);
            }
        };
        let stmt = match statements.as_slice() {
            [one] => one.as_str(),
            [] => return native_error("42601", "an empty statement"),
            _ => {
                return native_error(
                    "0A000",
                    "the native protocol runs one statement per request: send each statement on its own",
                );
            }
        };

        // A gateway takes a request without a route key to its home shard,
        // whatever the statement is.
        #[cfg(feature = "sharding")]
        let refused = match state.transaction.as_ref().is_some_and(|t| t.failed) {
            true => None,
            false => super::one_shard::refusal(&self.database, state, stmt).await,
        };
        #[cfg(not(feature = "sharding"))]
        let refused: Option<(&'static str, String)> = None;
        if let Some((code, message)) = refused {
            let _ = fail_statement(state, &mut sink, code, &message).await;
            state.statement_failed = false;
            return native_error(code, &message);
        }

        let ran = answered(execute_recorded(&self.database, state, &mut sink, stmt, &[], false, None)).await;
        let engine = state.native_result.take();
        state.statement_failed = false;

        match ran {
            Ok(()) => translate(stmt, &sink.out, engine),
            Err(e) => {
                // pgwire ends the session on such an error (a commit whose
                // durability failed outside a block, a write to the client
                // that failed) and on an unwind: the block goes with it. Here
                // the connection stays, so it is poisoned instead: a client
                // still inside what it thinks is its block must not have its
                // next statement autocommit.
                self.end_failed(state, &e, alone).await;
                let message = e.to_string();
                native_error(sqlstate_for(&message), &message)
            }
        }
    }

    /// The role's settings ([`Self::role_settings`]'s field), read from the
    /// role catalogue the first time.
    pub(crate) async fn role_settings(&self) -> super::StartupSettings {
        *self
            .role_settings
            .get_or_init(|| async {
                self.watch_for_the_end();
                super::role_startup_settings(&crate::auth::role_settings(&self.database, &self.user).await)
            })
            .await
    }

    /// Whether the role's or the database's settings ([`Self::role_settings`])
    /// hold one that the native path does not read: a zone, a read-only or a
    /// stricter transaction, a commit's durability. Every statement of such a
    /// connection runs in a session, which starts with them. A role kept to
    /// `default_transaction_read_only` wrote here otherwise.
    fn login_needs_session(&self) -> bool {
        self.role_settings.get().is_some_and(|(_, _, _, _, zone, login)| {
            zone.is_some_and(|zone| !zone.is_utc())
                || login.read_only == Some(true)
                || login.synchronous_commit.is_some()
                || login.isolation.is_some_and(|level| level != IsolationLevel::default())
        })
    }

    /// Whether the role's or the database's settings make this connection's
    /// transactions read-only.
    pub(crate) async fn starts_read_only(&self) -> bool {
        self.role_settings().await.5.read_only == Some(true)
    }

    /// Has `pg_terminate_backend` end this session. Called once, by the
    /// connection's first request, which runs in its `SESSION_CANCEL`.
    ///
    /// It is none of its database's sessions from then on, though its client
    /// or a gateway keeps the connection: `DROP DATABASE … WITH (FORCE)` ended
    /// it, and then waited for it and was refused.
    fn watch_for_the_end(&self) {
        let Some(connection) = super::current_session_cancel() else {
            return;
        };
        let (mode, state, database) = (self.mode.clone(), self.state.clone(), self.database.clone());
        let (attached, slot, admitted) = (self.attached.clone(), self.slot.clone(), self.admitted.clone());
        connection.when_terminated(Box::new(move || {
            mode.fetch_or(ENDED, Ordering::AcqRel);
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                return;
            };
            runtime.spawn(async move {
                // Behind the request running now, whose statement is
                // cancelled.
                let taken = state.lock().await.take();
                if let Some(mut taken) = taken {
                    roll_back(&database, &mut taken).await;
                }
                // The connection keeps neither the session nor, through it,
                // the database: a dropped one's files stayed open, and the
                // DROP waited for them, until the client went.
                drop(database);
                if let Some(slot) = slot.upgrade() {
                    slot.store(None);
                }
                drop(admitted.lock().unwrap_or_else(|e| e.into_inner()).take());
                drop(attached.lock().unwrap_or_else(|e| e.into_inner()).take());
            });
        }));
    }

    /// The signal of a statement on the native autocommit path under this
    /// role's settings: its `statement_timeout` (else `listener`, the
    /// listener's bound), its `lock_timeout` and its `statement_memory`, as
    /// pgwire's `execute_recorded` builds one from the session's.
    pub(crate) fn statement_cancel(
        &self,
        listener: Option<std::time::Duration>,
    ) -> crate::core::cancel::StatementCancel {
        let (timeout, lock_timeout, _, memory, _, _) = self.role_settings.get().copied().unwrap_or_default();
        let timeout = match timeout {
            Some(0) => None,
            Some(ms) => Some(std::time::Duration::from_millis(ms)),
            None => super::native_statement_limit(listener),
        };
        // Asked for each statement: a limit changed since holds here too.
        let tenant = self.tenant_timeout_ms.or_else(|| super::tenant_timeout_cap(&self.database.name, self.superuser));
        let timeout = match tenant {
            None => timeout,
            cap => super::bounded_timeout(timeout.map(|t| (t.as_millis() as u64).max(1)), cap)
                .filter(|ms| *ms > 0)
                .map(std::time::Duration::from_millis),
        };
        let mut signal = crate::core::cancel::StatementCancel::new(timeout.map(|t| std::time::Instant::now() + t))
            .held_to_limit(!self.superuser)
            .with_lock_timeout(lock_timeout.unwrap_or(0));
        // A client that has gone stops its statement, as a pgwire one does.
        if let Some(gone) = super::native_peer_watch() {
            signal = signal.watching(gone);
        }
        if let Some(bytes) = memory {
            signal = signal.with_memory_budget(bytes);
        }
        signal
    }

    fn new_state(&self) -> SessionState {
        let catalog = self
            .catalog
            .get_or_init(|| DatabaseCatalog::single_unmanaged(self.database.clone()))
            .clone();
        let mut state = SessionState::new(
            catalog,
            self.database.name.clone(),
            AuthConfig::default(),
            Principal {
                name: self.user.clone(),
                superuser: self.effective_superuser(),
                authenticated: self.authenticated,
            },
            ConnectionLimits::default(),
        );
        // Its tenant's bound, which no SET lifts.
        state.tenant_timeout_ms = self.tenant_timeout_ms;
        state.tenant_held = !self.superuser;
        // The listener's bound on a statement; a block's own SET replaces it.
        if self.statement_timeout_ms.is_some() {
            state.statement_timeout_ms = self.statement_timeout_ms;
        }
        // The role's own settings over the listener's, as a PostgreSQL
        // session starts with them; `RESET ALL` comes back to them.
        if let Some(settings) = self.role_settings.get().copied() {
            let (timeout, lock_timeout, shape_change, memory, zone, login) = settings;
            if timeout.is_some() {
                state.statement_timeout_ms = timeout;
            }
            state.lock_timeout_ms = lock_timeout;
            if let Some(mode) = shape_change {
                state.shape_change = mode;
            }
            state.statement_memory = memory;
            state.startup_settings.1 = lock_timeout;
            state.startup_settings.2 = shape_change;
            state.startup_settings.3 = memory;
            state.startup_settings.4 = zone;
            state.startup_settings.5 = login;
            state.start_login_settings();
            state.read_zone();
        }
        state.startup_settings.0 = state.statement_timeout_ms;
        state.native = true;
        // The connection's process id, which `pg_backend_pid()` answers and
        // its advisory locks are listed under.
        if let Some(connection) = super::current_session_cancel() {
            state.backend_pid = connection.pid();
            state.advisory.set_pid(connection.pid());
        }
        state.login_application_name = self.application_name().to_string();
        // The connection's, not the statement's.
        state.sequence_values = self.sequence_values.clone();
        state.temp_tables = self
            .temp_tables
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        state.temp_views = self.temp_views.lock().unwrap_or_else(|e| e.into_inner()).clone();
        state.temp_session = self.temp_session;
        state
    }

    /// Whose JavaScript a statement on the native autocommit path runs.
    pub(crate) fn js_statement(&self, signal: &std::sync::Arc<crate::core::cancel::StatementCancel>) {
        crate::core::js::begin_statement(signal, self.database.id, &self.user);
    }

    /// The connection's sequence values, for a statement on the native
    /// autocommit path.
    pub(crate) fn sequence_scope(&self) -> crate::core::rql::sequence::session::Scope {
        // (A statement that calls a sequence's function is not run on this
        // path, but a column's default may compute the name of one.)
        let asked = (!self.effective_superuser()).then(|| {
            let temporary = self.temp_tables.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|t| t.real.clone()).collect();
            crate::core::rql::sequence_rights::Asked::of(&self.database, &self.user, temporary)
        });
        crate::core::rql::sequence::session::Scope {
            database: self.database.id,
            values: self.sequence_values.clone(),
            // In a read-only block, or with `default_transaction_read_only`
            // on, no statement comes this way (`takes`): it runs in the
            // session's own state, whose scope says so.
            read_only: false,
            computed: Default::default(),
            asker: None,
            asked,
        }
    }

    /// What changed of what the connection holds, for a gateway that asked
    /// (`gateway_report`). Called after each request of it.
    #[cfg(feature = "sharding")]
    pub(crate) fn reports(&self) -> Vec<super::gateway_report::Report> {
        let temporary = {
            let temps = self.temp_tables.lock().unwrap_or_else(|e| e.into_inner());
            temps.iter().any(|t| self.database.has_table(&t.real))
        } || !super::temp_sequences::made(&self.database, self.temp_session).is_empty();
        // (Another request of a shared connection may hold it: told then.)
        let Ok(slot) = self.state.try_lock() else { return Vec::new() };
        self.gateway_told.lock().unwrap_or_else(|e| e.into_inner()).native(slot.as_ref(), temporary)
    }

    /// Takes back the temporary tables a statement's session made or dropped,
    /// and its views, listed as the statement left them: the next one is read
    /// by these names before it has a session of its own.
    fn keep_temp_tables(&self, state: &mut SessionState) {
        {
            let mut kept = self.temp_views.lock().unwrap_or_else(|e| e.into_inner());
            match &state.temp_views {
                Some(hold) => *kept = Some(hold.clone()),
                // (Another request of the connection may have made the first.)
                None => {
                    state.temp_views = kept.clone();
                    state.temp_views_seen = None;
                }
            }
        }
        let mut kept = self.temp_tables.lock().unwrap_or_else(|e| e.into_inner());
        super::temp_views::sync(&self.database, state);
        // One that another request made while this one ran is the
        // connection's too; one that is on neither list any more is gone.
        for table in kept.iter().filter(|t| !t.view && self.database.has_table(&t.real)) {
            if !state.temp_tables.iter().chain(&state.temp_dropped).any(|t| t.real == table.real) {
                state.temp_tables.push(table.clone());
            }
        }
        // (With those its block has dropped, which the next statement sets
        // aside again.)
        *kept = state.temp_tables.iter().chain(&state.temp_dropped).cloned().collect();
        if state.transaction.is_none() {
            // (Dropped by another request meanwhile.)
            kept.retain(|t| t.view || self.database.has_table(&t.real));
        }
    }
}

/// `f`, a request of a connection whose session last said (`rdb.front_end`)
/// that it runs for a MySQL or SQL Server client, or did not. A request may
/// run on any task, so each is told again.
async fn as_its_client<F: std::future::Future>(front_end: bool, f: F) -> F::Output {
    crate::core::statement_clock::session(false, async move {
        crate::core::statement_clock::ask_front_end(front_end);
        f.await
    })
    .await
}

impl Drop for NativeSession {
    /// The connection is gone and nothing of it is running: an open block is
    /// rolled back, as `run_message_loop` rolls back a PostgreSQL session's.
    fn drop(&mut self) {
        // The connection's temporary tables go with it, and its views.
        *self.temp_views.get_mut().unwrap_or_else(|e| e.into_inner()) = None;
        let mut temps = std::mem::take(
            self.temp_tables
                .get_mut()
                .unwrap_or_else(|e| e.into_inner()),
        );
        temps.retain(|t| !t.view);
        if !temps.is_empty()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let database = self.database.clone();
            runtime.spawn(async move {
                let mut ran = Vec::new();
                for t in temps {
                    let sql = format!(
                        "DROP TABLE IF EXISTS {}",
                        crate::core::rql::views::quote_ident(&t.real)
                    );
                    let dropped = crate::core::rql::executor::run_statement(
                        &sql,
                        &database,
                        crate::core::mvcc::transaction::FROZEN_TX,
                    )
                    .await;
                    if dropped.is_ok() {
                        ran.push(sql);
                    }
                    crate::core::rql::own_temporaries::delete_rows(&database, &t.real).await;
                }
                database.tell_peers(&ran);
            });
        }
        super::temp_sequences::forget(&self.database, self.temp_session);
        if !self.database.functions.beginning_with(&crate::core::rql::temp_views::real_name(self.temp_session, "")).is_empty()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (database, session) = (self.database.clone(), self.temp_session);
            runtime.spawn(async move { super::temp_tables::drop_routines(&database, session).await });
        }
        // Held by nothing but a termination, which ends the block itself.
        let Some(mut state) = self.state.try_lock().ok().and_then(|mut slot| slot.take()) else {
            return;
        };
        let Some(t) = state.transaction.take() else {
            return;
        };
        log::info!(
            "native connection closed with transaction {} open; rolling it back",
            t.id
        );
        let database = self.database.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    database.block_ddl_abort(t.id).await;
                    t.abort_unless_aborted(&database);
                    t.owner.release();
                });
            }
            Err(_) => {
                // No runtime to undo the block's DDL on (the process is
                // ending). The rows go with the abort, and the DDL's intent
                // files are what the next open finishes from.
                log::warn!(
                    "no runtime to roll back transaction {}'s DDL; its intents remain for the next start",
                    t.id
                );
                t.abort_unless_aborted(&database);
                t.owner.release();
            }
        }
    }
}

/// Where the statement's PostgreSQL messages go, to be read back.
#[derive(Default)]
pub(super) struct NativeSink {
    pub(super) out: Vec<u8>,
    /// A simple query's row cap: past it, a result's `DataRow`s are dropped
    /// as they are written. `None` keeps everything.
    cap: Option<u64>,
    /// Where the next message not yet looked at starts in `out`.
    scan: usize,
    /// The current result's rows kept so far.
    kept: u64,
    /// Who takes the messages as they are written, instead of `out`.
    onward: Option<tokio::io::DuplexStream>,
    /// The room `out` takes.
    room: crate::core::large_memory::Growth,
}

/// What a simple query was sent with, past its header.
struct SimpleRun {
    cancel: Option<std::sync::Arc<crate::core::cancel::SessionCancel>>,
    rows: Option<u64>,
    /// In a session made for it, as [`NativeSession::run_in`]'s `alone`.
    alone: bool,
}

impl NativeSink {
    /// A sink for a simple-query answer: [`SIMPLE_ANSWER`], then the messages,
    /// with at most `cap` rows kept of each result.
    fn simple(cap: Option<u64>) -> Self {
        NativeSink {
            out: vec![SIMPLE_ANSWER],
            cap,
            scan: 1,
            kept: 0,
            onward: None,
            room: Default::default(),
        }
    }

    /// A sink that keeps nothing: what is written goes to `to`, whose reader
    /// holds up the writer when it is slow.
    pub(super) fn onward(to: tokio::io::DuplexStream) -> Self {
        NativeSink { onward: Some(to), ..Default::default() }
    }

    /// Walks the complete messages written since the last call, dropping the
    /// rows past the cap. A message split across two writes waits for the
    /// rest.
    fn trim(&mut self) {
        let Some(cap) = self.cap else { return };
        while self.out.len() >= self.scan + 5 {
            let tag = self.out[self.scan];
            let len = i32::from_be_bytes(self.out[self.scan + 1..self.scan + 5].try_into().unwrap());
            let total = 1 + len.max(4) as usize;
            if self.out.len() < self.scan + total {
                return;
            }
            match tag {
                b'T' => {
                    self.kept = 0;
                    self.scan += total;
                }
                b'D' if self.kept >= cap => {
                    self.out.drain(self.scan..self.scan + total);
                }
                b'D' => {
                    self.kept += 1;
                    self.scan += total;
                }
                _ => self.scan += total,
            }
        }
    }
}

impl AsyncRead for NativeSink {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        _buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        // Nothing is read on this path; an empty read is the end of input.
        std::task::Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for NativeSink {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        if let Some(to) = &mut self.onward {
            return std::pin::Pin::new(to).poll_write(cx, buf);
        }
        // The answer is kept whole. (A failure is said as the statement's.)
        let bytes = (self.out.len() + buf.len()) as u64;
        if let Err(why) = self.room.reach(bytes) {
            return std::task::Poll::Ready(Err(io::Error::new(io::ErrorKind::OutOfMemory, why)));
        }
        self.out.extend_from_slice(buf);
        self.trim();
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// What one statement's PostgreSQL messages said.
#[derive(Default, Debug)]
pub(super) struct Said {
    pub(super) error: Option<(String, String)>,
    /// The error's DETAIL.
    pub(super) detail: Option<String>,
    pub(super) tag: Option<String>,
    /// Each column's type OID, when the statement described rows.
    pub(super) columns: Option<Vec<i32>>,
    /// Each column's name, alongside `columns`.
    pub(super) names: Vec<String>,
    pub(super) rows: Vec<Vec<Option<Vec<u8>>>>,
    /// Notices and warnings, by message; read by pgwire's own sessions and
    /// tests.
    pub(super) notices: Vec<String>,
    /// The same notices whole, for a native client that asked for them
    /// ([`NOTICES_PREFIX`]).
    pub(super) notice_fields: Vec<WireNotice>,
}

fn cstring(bytes: &[u8], at: &mut usize) -> Option<String> {
    let end = bytes.get(*at..)?.iter().position(|b| *b == 0)? + *at;
    let text = String::from_utf8_lossy(&bytes[*at..end]).into_owned();
    *at = end + 1;
    Some(text)
}

fn be_i16(bytes: &[u8], at: &mut usize) -> Option<i16> {
    let value = i16::from_be_bytes(bytes.get(*at..*at + 2)?.try_into().ok()?);
    *at += 2;
    Some(value)
}

fn be_i32(bytes: &[u8], at: &mut usize) -> Option<i32> {
    let value = i32::from_be_bytes(bytes.get(*at..*at + 4)?.try_into().ok()?);
    *at += 4;
    Some(value)
}

/// Reads the messages back. `None` when they do not parse, which is this
/// module's bug, not the client's.
pub(super) fn read_messages(out: &[u8]) -> Option<Said> {
    let mut said = Said::default();
    let mut at = 0usize;
    while at < out.len() {
        let tag = out[at];
        let len = i32::from_be_bytes(out.get(at + 1..at + 5)?.try_into().ok()?);
        let body = out.get(at + 5..at + 1 + len as usize)?;
        at += 1 + len as usize;
        match tag {
            b'E' if said.error.is_none() => {
                let (mut code, mut message) = (String::new(), String::new());
                let mut p = 0usize;
                while p < body.len() && body[p] != 0 {
                    let field = body[p];
                    p += 1;
                    let value = cstring(body, &mut p)?;
                    match field {
                        b'C' => code = value,
                        b'M' => message = value,
                        b'D' => said.detail = Some(value),
                        _ => {}
                    }
                }
                said.error = Some((code, message));
            }
            b'C' => {
                let mut p = 0usize;
                said.tag = Some(cstring(body, &mut p)?);
            }
            b'T' => {
                let mut p = 0usize;
                let count = be_i16(body, &mut p)?;
                let mut columns = Vec::with_capacity(count.max(0) as usize);
                said.names.clear();
                for _ in 0..count {
                    said.names.push(cstring(body, &mut p)?);
                    be_i32(body, &mut p)?; // table
                    be_i16(body, &mut p)?; // attribute
                    columns.push(be_i32(body, &mut p)?);
                    be_i16(body, &mut p)?; // size
                    be_i32(body, &mut p)?; // modifier
                    be_i16(body, &mut p)?; // format
                }
                said.columns = Some(columns);
            }
            b'D' => {
                let mut p = 0usize;
                let count = be_i16(body, &mut p)?;
                let mut row = Vec::with_capacity(count.max(0) as usize);
                for _ in 0..count {
                    let len = be_i32(body, &mut p)?;
                    if len < 0 {
                        row.push(None);
                    } else {
                        row.push(Some(body.get(p..p + len as usize)?.to_vec()));
                        p += len as usize;
                    }
                }
                said.rows.push(row);
            }
            // Notices (a warning, `there is no transaction in progress`):
            // sent on to a native client that asked for them.
            b'N' => {
                let mut p = 0usize;
                let mut notice = WireNotice {
                    severity: String::new(),
                    sqlstate: String::new(),
                    message: String::new(),
                };
                while p < body.len() && body[p] != 0 {
                    let field = body[p];
                    p += 1;
                    let value = cstring(body, &mut p)?;
                    match field {
                        b'V' => notice.severity = value,
                        b'S' if notice.severity.is_empty() => notice.severity = value,
                        b'C' => notice.sqlstate = value,
                        b'M' => notice.message = value,
                        _ => {}
                    }
                }
                said.notices.push(notice.message.clone());
                said.notice_fields.push(notice);
            }
            _ => {}
        }
    }
    Some(said)
}

/// Whether `stmt` asks for the block to be committed.
fn is_commit(stmt: &str) -> bool {
    let first = stmt
        .trim_start()
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    first.eq_ignore_ascii_case("commit") || first.eq_ignore_ascii_case("end")
}

/// The native answer to one statement run in the session.
fn translate(stmt: &str, out: &[u8], engine: Option<Vec<u8>>) -> Vec<u8> {
    let Some(mut said) = read_messages(out) else {
        log::error!(
            "a native transaction's statement produced messages this module could not read"
        );
        return native_error(
            "XX000",
            "internal error: the statement's answer could not be read",
        );
    };
    pass_on_notices(std::mem::take(&mut said.notice_fields));
    if let Some((code, message)) = said.error {
        // The key or the row of an integrity error, as the autocommit path
        // words it: the native protocol has one text for an error.
        return match said.detail.filter(|_| code.starts_with("23") || code == "44000") {
            Some(detail) => {
                let mut detail = detail.strip_suffix('.').unwrap_or(&detail).to_string();
                if let Some(first) = detail.get(..1).map(str::to_ascii_lowercase) {
                    detail.replace_range(..1, &first);
                }
                native_error(&code, &format!("{message}: {detail}"))
            }
            None => native_error(&code, &message),
        };
    }
    if let Some(engine) = engine {
        return engine;
    }
    if let Some(columns) = said.columns {
        return text_rows(&columns, &said.rows);
    }
    match said.tag.as_deref() {
        // A COMMIT of a block that had failed rolls it back, and PostgreSQL
        // says so only in the command tag, which the native protocol does not
        // carry: answered as success, the client would believe its writes
        // had landed. An error, and the block is closed either way.
        Some("ROLLBACK") if is_commit(stmt) => native_error(
            "25P02",
            "the transaction was rolled back, not committed: a statement in it had failed",
        ),
        Some(tag) => {
            let count = tag
                .rsplit(' ')
                .next()
                .filter(|_| {
                    [
                        "INSERT ", "UPDATE ", "DELETE ", "SELECT ", "MERGE ", "COPY ", "MOVE ",
                    ]
                    .iter()
                    .any(|verb| tag.starts_with(verb))
                })
                .and_then(|n| n.parse::<u64>().ok());
            match count {
                Some(n) => {
                    let mut answer = vec![1u8];
                    answer.extend_from_slice(&n.to_le_bytes());
                    answer
                }
                None => vec![0u8],
            }
        }
        None => native_error("XX000", "internal error: the statement produced no answer"),
    }
}

/// Text rows (`SHOW`, a builtin function) as native rows, each cell typed by
/// its column's OID. A type with no native counterpart here is refused rather
/// than sent as text a client would read as something else.
fn text_rows(columns: &[i32], rows: &[Vec<Option<Vec<u8>>>]) -> Vec<u8> {
    use crate::core::row::row::{Column, Row};

    fn cell(column_type: DbType, bytes: &[u8]) -> Column {
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
        block.into_slice_mut().copy_from_slice(bytes);
        Column {
            schema_id: 0,
            data: block,
            column_type,
        }
    }

    let mut answer = vec![2u8];
    for row in rows {
        let mut out = Row {
            position: 0,
            columns: smallvec::SmallVec::new(),
            length: 0,
        };
        for (index, value) in row.iter().enumerate() {
            let oid = columns.get(index).copied().unwrap_or(25);
            let Some(value) = value else {
                out.columns.push(cell(DbType::NULL, &[]));
                continue;
            };
            let text = String::from_utf8_lossy(value);
            let parsed = match oid {
                // text, varchar, name, char, bpchar, unknown, json
                25 | 1043 | 19 | 18 | 1042 | 705 | 114 | 1790 => Some(cell(DbType::STRING, value)),
                16 => match text.as_ref() {
                    "t" | "true" => Some(cell(DbType::BOOL, &[1])),
                    "f" | "false" => Some(cell(DbType::BOOL, &[0])),
                    _ => None,
                },
                20 => text
                    .parse::<i64>()
                    .ok()
                    .map(|v| cell(DbType::I64, &v.to_le_bytes())),
                23 => text
                    .parse::<i32>()
                    .ok()
                    .map(|v| cell(DbType::I32, &v.to_le_bytes())),
                21 => text
                    .parse::<i16>()
                    .ok()
                    .map(|v| cell(DbType::I16, &v.to_le_bytes())),
                701 => text
                    .parse::<f64>()
                    .ok()
                    .map(|v| cell(DbType::F64, &v.to_le_bytes())),
                700 => text
                    .parse::<f32>()
                    .ok()
                    .map(|v| cell(DbType::F32, &v.to_le_bytes())),
                _ => {
                    return native_error(
                        "0A000",
                        &format!(
                            "this statement's result (a column of type OID {oid}) cannot be sent over the \
                             native protocol inside a transaction; select it as ::text"
                        ),
                    );
                }
            };
            match parsed {
                Some(column) => out.columns.push(column),
                None => {
                    return native_error(
                        "XX000",
                        &format!("internal error: {text:?} is not a value of type OID {oid}"),
                    );
                }
            }
        }
        out.extend_serialized(&mut answer);
    }
    answer
}

static NATIVE_ROLE_FAST_PATH: std::sync::OnceLock<std::sync::atomic::AtomicBool> = std::sync::OnceLock::new();

fn native_role_fast_path_switch() -> &'static std::sync::atomic::AtomicBool {
    NATIVE_ROLE_FAST_PATH.get_or_init(|| {
        std::sync::atomic::AtomicBool::new(std::env::var("RDB_NATIVE_ROLE_FAST_PATH").map_or(true, |v| v != "0" && v != "off"))
    })
}

/// Statements of a non-superuser that ran on the native path
/// ([`NativeSession::checked_noting`]). For tests and diagnostics.
pub static NATIVE_ROLE_FAST_PATH_TAKEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl NativeSession {
    /// How many of this connection's statements took the native path as a
    /// non-superuser. For tests and diagnostics.
    #[cfg(test)]
    pub(crate) fn fast_path_taken(&self) -> u64 {
        self.fast_path_taken.load(Ordering::Relaxed)
    }
}

fn native_role_fast_path_on() -> bool {
    native_role_fast_path_switch().load(Ordering::Relaxed)
}

/// Turns on or off the native path for a non-superuser's checked statements
/// ([`NativeSession::checked_noting`]); off, each runs on pgwire's
/// path in a session of its own, as before.
pub fn set_native_role_fast_path(on: bool) {
    native_role_fast_path_switch().store(on, Ordering::Relaxed);
}

/// Whether `stmt`'s first word is a verb that reads or writes rows
/// (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `WITH`, `VALUES`, `TABLE`), which
/// no schema-object statement begins with. Anything else, a leading comment
/// or parenthesis included, answers false and is looked at in full.
pub(crate) fn begins_with_data_verb(stmt: &str) -> bool {
    let word = stmt
        .trim_start()
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    ["SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "VALUES", "TABLE"]
        .iter()
        .any(|verb| word.eq_ignore_ascii_case(verb))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What lets `needs_session_path` skip the schema-object parsers: none
    /// of them recognises a statement that begins with a data verb, and
    /// every statement one of them recognises is looked at in full.
    #[test]
    fn no_schema_object_statement_begins_with_a_data_verb() {
        let recognised = |sql: &str| {
            crate::core::rql::views::parse_view_statement(sql).is_some()
                || crate::core::rql::sequence_catalog::parse_sequence_statement(sql).is_some()
                || crate::core::rql::functions::parse_routine_statement(sql).is_some()
                || crate::core::rql::triggers::parse_trigger_statement(sql).is_some()
                || crate::core::rql::merge::parse_merge(sql).is_some()
                || crate::core::rql::privileges::parse_privilege_statement(sql).is_some()
        };
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "create or replace view v as select a from t",
            "DROP MATERIALIZED VIEW IF EXISTS v",
            "CREATE SEQUENCE s START 5",
            "ALTER SEQUENCE s RESTART",
            "DROP SEQUENCE s",
            "CREATE FUNCTION f() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql",
            "DROP PROCEDURE p",
            "CALL p(1)",
            "CREATE TRIGGER x BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "DROP TRIGGER IF EXISTS x ON t",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
            "GRANT SELECT ON t TO r",
            "REVOKE ALL ON t FROM r",
            "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO r",
        ] {
            assert!(recognised(sql), "the list is stale: {sql} is not a schema-object statement");
            assert!(!begins_with_data_verb(sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM t WHERE id = 1",
            "select merge, grant from t",
            "  Select(1)",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "VALUES (1), (2)",
            "TABLE t",
        ] {
            assert!(begins_with_data_verb(sql), "{sql}");
            assert!(!recognised(sql), "{sql} is a schema-object statement after all");
        }
        // Anything not plainly a verb is looked at in full.
        for sql in ["/* note */ CREATE VIEW v AS SELECT 1", "(SELECT 1)", "", "SELECTED"] {
            assert!(!begins_with_data_verb(sql), "{sql}");
        }
    }

    /// Making a vault or a ledger table takes the path that knows who asks,
    /// with a comment inside the statement too.
    #[tokio::test]
    async fn making_a_vault_takes_the_session_path() {
        let db = crate::replication::test_support::in_memory_database().await;
        let native = NativeSession::new(db, "rasterized", true, true, false);
        for sql in [
            "CREATE VAULT v (id INT PRIMARY KEY, secret TEXT)",
            "CREATE /* a note */ VAULT v (id INT PRIMARY KEY, secret TEXT)",
            "CREATE LEDGER TABLE l (id INT PRIMARY KEY)",
            "CREATE -- a note\n LEDGER TABLE l (id INT PRIMARY KEY)",
        ] {
            assert!(native.needs_session_path(sql).await, "{sql}");
        }
    }

    /// `rdb.front_end` holds for a native connection's later requests, as
    /// for a PostgreSQL client's, until it is taken back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_native_session_may_run_for_a_front_end() {
        let db = crate::replication::test_support::in_memory_database().await;
        let native = NativeSession::new(db, "rasterized", true, true, false);
        let failed = |answer: &[u8]| answer.first() == Some(&3);
        let compact = "SELECT '1000'::time";
        assert!(!failed(&Box::pin(native.run_alone(compact)).await));
        assert!(!failed(&Box::pin(native.run_alone("SET rdb.front_end = on")).await));
        assert!(native.takes(compact), "every statement is the session's now");
        assert!(failed(&Box::pin(native.run_alone(compact)).await));
        assert!(!failed(&Box::pin(native.run_alone("DISCARD ALL")).await));
        assert!(!failed(&Box::pin(native.run_alone(compact)).await));
    }

    /// A sequence made with `CREATE TEMP SEQUENCE` keeps the session with its
    /// shard as a temporary table does. Breaks when a gateway is not told of
    /// one, or not that it is gone.
    #[cfg(feature = "sharding")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_gateway_is_told_of_a_temporary_sequence() {
        let db = crate::replication::test_support::in_memory_database().await;
        let native = NativeSession::new(db, "rasterized", true, true, false);
        for (sql, told) in [
            ("SELECT 1", &[] as &[&str]),
            ("CREATE TEMP SEQUENCE own", &["t"]),
            ("SELECT nextval('own')", &[]),
            ("DROP SEQUENCE own", &[""]),
            ("CREATE TEMP SEQUENCE own", &["t"]),
            ("DISCARD ALL", &[""]),
        ] {
            let answer = Box::pin(native.run_alone(sql)).await;
            assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
            let said: Vec<String> =
                native.reports().into_iter().filter(|(of, _)| *of == rasterizeddb_router::rshard::SESSION_STATE).map(|(_, holds)| holds).collect();
            assert_eq!(said, told, "{sql}");
        }
    }

    /// Two requests of a shared connection run at once: each one's temporary
    /// tables and views are the connection's after both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn requests_at_once_keep_each_others_temporary_tables() {
        let db = crate::replication::test_support::in_memory_database().await;
        let native = NativeSession::new(db, "rasterized", true, true, true);
        let failed = |answer: &[u8]| answer.first() == Some(&3);
        let (mut first, mut second) = (native.new_state(), native.new_state());
        for (of_first, sql) in [
            (true, "CREATE TEMP TABLE one (id INT)"),
            (false, "CREATE TEMP TABLE two (id INT)"),
            (false, "CREATE TEMP VIEW three AS SELECT 3 AS id"),
        ] {
            let state = if of_first { &mut first } else { &mut second };
            assert!(!failed(&Box::pin(native.run_whole(state, sql, true)).await), "{sql}");
        }
        native.keep_temp_tables(&mut second);
        native.keep_temp_tables(&mut first);
        for name in ["one", "two", "three"] {
            let answer = Box::pin(native.run_alone(&format!("SELECT * FROM {name}"))).await;
            assert!(!failed(&answer), "{name}: {}", String::from_utf8_lossy(&answer));
        }
        // Dropped by one while the other runs, it is not brought back.
        let mut running = native.new_state();
        assert!(!failed(&Box::pin(native.run_alone("DROP TABLE two")).await));
        native.keep_temp_tables(&mut running);
        let left: Vec<String> = native.temp_tables.lock().unwrap().iter().map(|t| t.name.clone()).collect();
        assert!(left.iter().any(|n| n == "one") && !left.iter().any(|n| n == "two"), "{left:?}");
    }

    /// A table's owner and grants follow what a superuser does to it over
    /// the native protocol, in a database with grants and no policy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn grants_follow_a_table_over_the_native_protocol() {
        use crate::core::rql::privileges;
        let db = crate::replication::test_support::in_memory_database().await;
        let native = NativeSession::new(db.clone(), "rasterized", true, true, false);
        let run = async |sql: &str| {
            assert!(native.needs_session_path(sql).await, "{sql}");
            let answer = Box::pin(native.run_alone(sql)).await;
            assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
        };
        for sql in ["CREATE ROLE alice LOGIN PASSWORD 'pw'", "CREATE TABLE t (id INT, a INT, b INT)", "CREATE TABLE u (id INT)"] {
            assert_ne!(Box::pin(native.run_alone(sql)).await.first(), Some(&3), "{sql}");
        }
        for sql in [
            "GRANT SELECT (a, b) ON t TO alice",
            "GRANT SELECT ON u TO alice",
            "ALTER TABLE t DROP COLUMN b",
            "ALTER TABLE t RENAME COLUMN a TO c",
            "ALTER TABLE t RENAME TO w",
            "DROP TABLE u",
            "SELECT 1 AS a INTO made",
        ] {
            run(sql).await;
        }
        assert!(!db.has_table(crate::core::rql::policies::POLICY_TABLE));
        let rows = privileges::load(&db, None).await.unwrap();
        let of = |relation: &str| {
            let mut found: Vec<String> =
                rows.iter().filter(|r| r.relation == relation).map(|r| format!("{} {}", r.grantee, r.privilege)).collect();
            found.sort();
            found
        };
        assert_eq!(of("w"), ["alice SELECT:c", "rasterized OWNER"]);
        assert_eq!(of("made"), ["rasterized OWNER"]);
        assert!(of("t").is_empty() && of("u").is_empty());
        for (sql, session) in [
            ("ALTER  TABLE w ADD COLUMN d INT", true),
            ("DROP /* a note */ TABLE w", true),
            ("SELECT id FROM w", false),
        ] {
            assert_eq!(native.needs_session_path(sql).await, session, "{sql}");
        }
    }

    /// A read of `xmin` is described in the block that made its table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_describe_in_a_block_sees_the_table_the_block_made() {
        use crate::pgwire::owner_tests::{ok, session};
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE ROLE maker LOGIN PASSWORD 'pw'").await;
        ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO maker").await;
        for (user, superuser) in [("maker", false), ("rasterized", true)] {
            let native = NativeSession::new(db.clone(), user, superuser, true, false);
            for sql in ["BEGIN", "CREATE TABLE n (id INT PRIMARY KEY)"] {
                let answer = Box::pin(native.run(sql)).await;
                assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
            }
            let described = Box::pin(native.describe("SELECT xmin, id FROM n"));
            let answer = tokio::time::timeout(std::time::Duration::from_secs(20), described).await.expect("it waits for its own block");
            let said = String::from_utf8_lossy(&answer).into_owned();
            assert_eq!(answer.get(1), Some(&b'T'), "{user}: {said:?}");
            assert!(said.contains("id"), "{user}: {said:?}");
            let answer = Box::pin(native.run("ROLLBACK")).await;
            assert_ne!(answer.first(), Some(&3), "{}", String::from_utf8_lossy(&answer));
        }
    }

    /// A bare VALUES list is answered by the session path, whoever asks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_of_values_is_answered_over_the_native_protocol() {
        let db = crate::replication::test_support::in_memory_database().await;
        let root = NativeSession::new(db.clone(), "rasterized", true, true, false);
        let made = Box::pin(root.run_alone("CREATE ROLE clerk LOGIN PASSWORD 'pw'")).await;
        assert_ne!(made.first(), Some(&3), "{}", String::from_utf8_lossy(&made));
        let clerk = NativeSession::new(db, "clerk", false, true, false);
        for native in [&root, &clerk] {
            for (sql, rows) in [
                ("VALUES (1), (2)", 2),
                ("VALUES (1)", 1),
                ("values(1) ORDER BY 1", 1),
                ("/* a note */ VALUES (3)", 1),
                ("VALUES (2) UNION ALL SELECT 1", 2),
            ] {
                assert!(native.needs_session_path(sql).await, "{sql}");
                let answer = Box::pin(native.run_alone(sql)).await;
                assert_eq!(answer.first(), Some(&2), "{sql}: {}", String::from_utf8_lossy(&answer));
                assert_eq!(crate::core::row::row::vec_into_rows(&answer[1..]).unwrap().len(), rows, "{sql}");
            }
        }
    }

    /// A native session's statement is stopped at its tenant's limit, with
    /// no limit of the listener's or the role's.
    #[tokio::test]
    async fn a_tenants_limit_holds_for_a_native_statement() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut native = NativeSession::new(db, "rasterized", true, true, false);
        native.tenant_timeout_ms = Some(1);
        let statement = native.statement_cancel(None);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(statement.tripped(), Some(crate::core::cancel::CancelReason::Timeout));
    }

    /// A statement that unwinds ends its block: the client is told why,
    /// nothing of the block commits, and its keys and locks are free.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_that_unwinds_ends_its_block() {
        use crate::core::cancel::unwind_tests::ending_at;
        let db = crate::replication::test_support::in_memory_database().await;
        let failed = |answer: &[u8]| answer.first() == Some(&3);
        let free = async |key: i32| {
            let other = NativeSession::new(db.clone(), "rasterized", true, true, false);
            let sql = format!("INSERT INTO u VALUES ({key})");
            let run = tokio::time::timeout(std::time::Duration::from_secs(5), Box::pin(other.run_alone(&sql)));
            let answer = run.await.expect("the ended block's locks are held");
            assert!(!failed(&answer), "{key}: {}", String::from_utf8_lossy(&answer));
        };
        let setup = NativeSession::new(db.clone(), "rasterized", true, true, false);
        assert!(!failed(&Box::pin(setup.run_alone("CREATE TABLE u (id INT PRIMARY KEY)")).await));
        let long = format!("SELECT count(*) FROM u a JOIN u b ON a.id = b.id WHERE '{}' <> ''", "x".repeat(600));
        let (mut blocks, mut requests) = (0, 0);
        for at in 1..=4 {
            let own = NativeSession::new(db.clone(), "rasterized", true, true, false);
            assert!(!failed(&Box::pin(own.run("BEGIN")).await));
            assert!(!failed(&Box::pin(own.run("INSERT INTO u VALUES (1)")).await));
            let (answer, _) = ending_at(at, Box::pin(own.run(&long))).await;
            if failed(&answer) {
                blocks += 1;
                assert!(String::from_utf8_lossy(&answer).contains("57014"), "{}", String::from_utf8_lossy(&answer));
                assert!(failed(&Box::pin(own.run("COMMIT")).await), "an ended block committed");
                free(1).await;
            } else {
                Box::pin(own.run("ROLLBACK")).await;
            }

            // A connection many callers share goes on.
            let shared = NativeSession::new(db.clone(), "rasterized", true, true, true);
            let options = SimpleOptions::default();
            let both = format!("INSERT INTO u VALUES (2); {long}");
            let (answer, _) = ending_at(at, Box::pin(shared.run_simple(&both, &options))).await;
            if String::from_utf8_lossy(&answer).contains("57014") {
                requests += 1;
                free(2).await;
            }
            let next = Box::pin(shared.run_simple("SELECT 1", &options)).await;
            assert!(!String::from_utf8_lossy(&next).contains("08006"), "a shared connection was closed to its callers");
            assert!(!failed(&Box::pin(setup.run_alone("DELETE FROM u")).await));
        }
        assert!(blocks > 0 && requests > 0, "no statement was ended: {blocks} {requests}");
    }

    /// A block dropped with nothing decided about it is rolled back; one
    /// whose commit or PREPARE has begun is not touched.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_block_is_rolled_back_unless_it_was_settled() {
        use crate::core::mvcc::TxOutcome;
        use crate::pgwire::owner_tests::{ok, session};
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE u (id INT PRIMARY KEY)").await;
        for settled in [false, true] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, "INSERT INTO u VALUES (1)").await;
            let t = s.state.transaction.take().expect("a block");
            let id = t.id;
            if settled {
                t.owner.settle();
            }
            drop(t);
            let outcome = db.transactions.outcome(id);
            assert_eq!(outcome, if settled { TxOutcome::InProgress } else { TxOutcome::Aborted });
            if settled {
                db.abort_transaction(id);
            }
            s = session(&db);
        }
        let insert = ok(&db, &mut s, "INSERT INTO u VALUES (1)");
        tokio::time::timeout(std::time::Duration::from_secs(5), insert).await.expect("its key is free");
    }

    /// Every DESCRIBE that is refused says the block it was sent in is still
    /// open: one nested too deep, and one whose time ran out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_describe_that_is_refused_keeps_the_blocks_status() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut native = NativeSession::new(db, "rasterized", true, true, false);
        native.tenant_timeout_ms = Some(1);
        native.mode.fetch_or(IN_BLOCK, Ordering::AcqRel);
        let deep = format!("SELECT {}1{}", "(".repeat(7000), ")".repeat(7000));
        // Passes enough over it that a millisecond has gone in any build.
        let long = format!("SELECT 1 AS a WHERE 1 IN ({}1)", "1, ".repeat(4000));
        for (sql, code) in [(deep, "C54001"), (long, "C57014")] {
            let mut request = DESCRIBE_PREFIX.to_vec();
            request.extend_from_slice(sql.as_bytes());
            let answer = answer_marked(Some(&native), 0, "rasterized", &request).await;
            let said = String::from_utf8_lossy(&answer).into_owned();
            assert!(said.contains(code), "{code}: {said:?}");
            assert_eq!(answer.last(), Some(&b'T'), "{code}: {said:?}");
        }
    }

    #[test]
    fn transaction_control_is_recognised_by_its_first_word() {
        for sql in [
            "BEGIN",
            "  begin isolation level repeatable read",
            "START TRANSACTION",
            "commit",
            "END",
            "ROLLBACK TO SAVEPOINT a",
            "abort",
            "SAVEPOINT a",
            "RELEASE a",
        ] {
            assert!(is_transaction_control(sql), "{sql}");
        }
        for sql in [
            "SELECT begin FROM t",
            "INSERT INTO commits VALUES (1)",
            "LOCK TABLE t",
            "SET x = 1",
        ] {
            assert!(!is_transaction_control(sql), "{sql}");
        }
    }

    #[test]
    fn an_error_carries_its_sqlstate() {
        let answer = native_error("40001", "could not serialize access");
        assert_eq!(answer[0], 3);
        assert_eq!(&answer[1..], b"could not serialize access (SQLSTATE 40001)");
    }

    #[test]
    fn a_commit_answered_rollback_is_an_error() {
        let mut out = Vec::new();
        let tag = b"ROLLBACK\0";
        out.push(b'C');
        out.extend_from_slice(&((4 + tag.len()) as i32).to_be_bytes());
        out.extend_from_slice(tag);
        let answer = translate("COMMIT", &out, None);
        assert_eq!(answer[0], 3, "{}", String::from_utf8_lossy(&answer));
        assert!(String::from_utf8_lossy(&answer).contains("25P02"));
        // A ROLLBACK answered ROLLBACK is what it asked for.
        assert_eq!(translate("ROLLBACK", &out, None), vec![0u8]);
    }

    #[test]
    fn a_write_tag_becomes_a_count() {
        let mut out = Vec::new();
        let tag = b"INSERT 0 3\0";
        out.push(b'C');
        out.extend_from_slice(&((4 + tag.len()) as i32).to_be_bytes());
        out.extend_from_slice(tag);
        let answer = translate("INSERT INTO t VALUES (1), (2), (3)", &out, None);
        assert_eq!(answer[0], 1);
        assert_eq!(u64::from_le_bytes(answer[1..9].try_into().unwrap()), 3);
    }
}

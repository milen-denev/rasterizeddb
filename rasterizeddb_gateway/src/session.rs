//! A client session through the gateway (B1a.7, §4.9 G4–G7).
//!
//! One virtual session per shard, opened lazily on that shard's mux
//! connection. The client's bytes go to the shard unchanged; the replies
//! come back unchanged, except for the replies to messages the gateway
//! itself prepended (a deferred `BEGIN`, a lazy re-Parse), which it strips.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::rc::Rc;

use rasterizeddb_router::rshard::{self, Merge, Refusal, Request, Response, RouteTemplate, Source};
use rasterizeddb_router::shard_map::ShardMap;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::alone::Named;
use crate::config::Consistent;
use crate::config::{Unrouted, UnroutedWrites};
use crate::core::{CallError, Core};
use crate::fanout::query_message;
use crate::pg::{self, MsgReader};
use crate::route::{self, OwnedKey};
use crate::state::CancelTargets;

/// Where a statement goes.
pub(crate) enum Target {
    Shard(u32),
    FanOut { merge: Merge, writes: bool },
    Refuse { sqlstate: &'static str, message: String },
    /// Gather these sharded tables onto the home shard and run there (B4.5).
    Gather { tables: Vec<String> },
    /// Copy these global tables to every shard and fan out with `merge`, or
    /// gather `gather` when they are too large to copy.
    Broadcast { small: Vec<String>, merge: Merge, gather: Vec<String> },
}

/// What a run on a shard came to.
pub(crate) enum Outcome {
    /// Answered (rows or an error) and written to the client.
    Done { error: bool },
    /// Refused before effect: decide the target again and resend.
    Retry,
    /// The client connection must end (a transaction's shard was lost).
    Close,
}

/// A transaction as the gateway tracks it.
pub(crate) struct Txn {
    /// ReadyForQuery's status: `I`, `T` or `E`.
    pub status: u8,
    /// The shard the transaction runs on, once its first statement routed.
    pub shard: Option<u32>,
    /// `BEGIN` and `SET LOCAL` messages recorded before the first routed
    /// statement, prepended to it.
    pub pending: Vec<u8>,
    pub pending_queries: usize,
    /// Under two-phase commit: every shard the transaction has run on, in
    /// order, and the opening messages (BEGIN, SET LOCAL) each new one gets.
    pub shards: Vec<u32>,
    pub opening: Vec<u8>,
    pub opening_queries: usize,
    /// Counted in `Shared::tagged_txns` (it was given a global id).
    pub tagged: bool,
    /// The gateway itself failed the block: its shards do not know yet, and
    /// would go on with it and commit it ([`Session::settle_refusal`]).
    pub refused: bool,
}

/// A virtual session on one shard.
pub(crate) struct VSession {
    pub id: u64,
    /// The link's connection the session was opened on
    /// ([`crate::core::Link::connection`]).
    pub connection: u64,
    /// Statement name → the generation parsed there.
    pub parsed: HashMap<String, u64>,
    /// What a CancelRequest is sent with.
    pub backend_key: u64,
    /// The schema the shard refuses its checked requests by.
    pub pin: Option<crate::schema::Pin>,
    /// What the shard said the session holds, not taken yet.
    pub told: crate::core::Told,
    /// What the shard was told of who chose it ([`Session::tell_named`]).
    named: Named,
}

/// A shard session that holds what no other can be given: a temporary table
/// or sequence, an advisory lock or a cursor.
struct Bound {
    session: u64,
    connection: u64,
    /// Its place in a hold's `pinned`.
    _counted: crate::drain::Counted,
}

/// What a client is told whose [`Bound`] session is gone.
pub(crate) const STATE_LOST: &str =
    "the server behind this connection restarted; its temporary tables and sequences, advisory locks and open cursors are gone";

/// A prepared statement as the client defined it.
pub(crate) struct Stmt {
    pub text: Rc<str>,
    /// What follows the text in its Parse message: the parameter types.
    types: Vec<u8>,
    pub generation: u64,
    /// What it takes of the session's memory ([`parse_cost`]).
    cost: usize,
    /// Where the statement's key is, once a Bind asked: looked up by the
    /// statement's text once, not at every execution.
    route: Option<StmtRoute>,
}

/// A statement's route template and what it was valid under.
struct StmtRoute {
    route: Rc<route::Route>,
    schema_epoch: u64,
    /// [`Core::refuted`] when it was taken: a template a shard refuted
    /// since is looked up again.
    refuted: u64,
}

impl Stmt {
    /// The statement of a Parse message, and its name.
    fn of(parse: &[u8], generation: u64) -> Option<(&str, Stmt)> {
        let (name, rest) = pg::cstr(pg::body(parse))?;
        let (text, types) = pg::cstr(rest)?;
        Some((name, Stmt { text: text.into(), types: types.to_vec(), generation, cost: parse_cost(name, parse), route: None }))
    }

    /// Its Parse message under `name`, put to `out`.
    pub(crate) fn put_parse(&self, name: &str, out: &mut Vec<u8>) {
        let len = 4 + name.len() + 1 + self.text.len() + 1 + self.types.len();
        out.reserve(1 + len);
        out.push(b'P');
        out.extend_from_slice(&(len as i32).to_be_bytes());
        out.extend_from_slice(name.as_bytes());
        out.push(0);
        out.extend_from_slice(self.text.as_bytes());
        out.push(0);
        out.extend_from_slice(&self.types);
    }

    /// [`Self::put_parse`] alone.
    pub(crate) fn parse(&self, name: &str) -> Vec<u8> {
        let mut out = Vec::new();
        self.put_parse(name, &mut out);
        out
    }
}

/// What keeping something takes beside its text: its place in the maps.
const KEPT_COST: usize = 256;

/// What a prepared statement takes: its message, and its name again for each
/// map it is in.
fn parse_cost(name: &str, parse: &[u8]) -> usize {
    parse.len() + 2 * name.len() + KEPT_COST
}

/// A session's own `SET`s, as raw Query messages: the latest of each setting,
/// in the order they were given, so that a client that sets the same ones
/// again and again keeps no more of them.
#[derive(Default)]
pub(crate) struct Settings {
    by_name: HashMap<String, (u64, Vec<u8>)>,
    next: u64,
    bytes: usize,
}

impl Settings {
    pub(crate) fn cost(name: &str, msg: &[u8]) -> usize {
        name.len() + msg.len() + KEPT_COST
    }

    pub(crate) fn put(&mut self, name: String, msg: &[u8]) {
        self.next += 1;
        self.bytes += Self::cost(&name, msg);
        let len = name.len();
        if let Some((_, old)) = self.by_name.insert(name, (self.next, msg.to_vec())) {
            self.bytes = self.bytes.saturating_sub(len + old.len() + KEPT_COST);
        }
    }

    fn clear(&mut self) {
        self.by_name.clear();
        self.bytes = 0;
    }

    fn has(&self, name: &str, msg: &[u8]) -> bool {
        self.by_name.get(name).is_some_and(|(_, m)| m == msg)
    }

    pub(crate) fn remove(&mut self, name: &str) {
        if let Some((_, old)) = self.by_name.remove(name) {
            self.bytes = self.bytes.saturating_sub(Self::cost(name, &old));
        }
    }

    /// Forgets those `gone` names.
    pub(crate) fn forget(&mut self, gone: impl Fn(&str) -> bool) {
        let names: Vec<String> = self.by_name.keys().filter(|n| gone(n)).cloned().collect();
        for name in names {
            self.remove(&name);
        }
    }

    fn is_empty(&self) -> bool {
        self.by_name.is_empty()
    }

    /// What keeping them takes.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// The messages, to be said to a session that opens now.
    pub(crate) fn messages(&self) -> Vec<u8> {
        self.messages_of(|_| true)
    }

    fn messages_of(&self, wanted: impl Fn(&str) -> bool) -> Vec<u8> {
        let mut all: Vec<&(u64, Vec<u8>)> = self.by_name.iter().filter(|(name, _)| wanted(name)).map(|(_, m)| m).collect();
        all.sort_by_key(|(at, _)| *at);
        all.iter().flat_map(|(_, m)| m.iter().copied()).collect()
    }
}

/// The messages that give a new session `settings` and the statements
/// `prepared`. How strings are read is said last: the others were taken as
/// they are read at first.
pub(crate) fn replayed(settings: &Settings, prepared: Option<&Settings>) -> Vec<u8> {
    let mut msgs = settings.messages_of(|name| name != crate::strings::NAME);
    if let Some(prepared) = prepared {
        msgs.extend_from_slice(&prepared.messages());
    }
    msgs.extend_from_slice(&settings.messages_of(|name| name == crate::strings::NAME));
    msgs
}

/// The setting a `SET` or `RESET` is about, in lower case.
fn setting_name(text: &str) -> String {
    let one = crate::split::one(text);
    let t = one.as_deref().unwrap_or_else(|| past_comments(text).trim_end());
    let rest = t.split_once(char::is_whitespace).map_or("", |(_, r)| r).trim_start();
    let rest = match rest.get(..8) {
        Some(w) if w.eq_ignore_ascii_case("session ") => rest[8..].trim_start(),
        _ => rest,
    };
    let end = rest.find(|c: char| c.is_whitespace() || c == '=').unwrap_or(rest.len());
    match rest[..end].replace('"', "").to_ascii_lowercase().as_str() {
        "time" => "timezone".to_string(),
        // Several modes, each of its own.
        "characteristics" => rest.to_ascii_lowercase(),
        name => name.to_string(),
    }
}

/// Whether a `SET` recorded as `name` is one of the setting its shard calls
/// `setting`, which is back to its default: `SET SESSION CHARACTERISTICS` and
/// `SET SESSION AUTHORIZATION` go under other names.
pub(crate) fn says_setting(name: &str, setting: &str) -> bool {
    name == setting
        || match setting {
            "role" => matches!(name, "authorization" | "session_authorization"),
            "default_transaction_isolation" | "default_transaction_read_only" => name.starts_with("characteristics"),
            _ => false,
        }
}

/// The Query message that gives a new shard session the setting `report`
/// names (`name=value`, [`rshard::SESSION_SET`]), and its name; `Err` with the
/// name of one that is back to its default.
pub(crate) fn reported_setting(report: &str) -> Option<Result<(&str, Vec<u8>), &str>> {
    let (name, value) = report.split_once('=').map_or((report, None), |(n, v)| (n, Some(v)));
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.')) {
        return None;
    }
    let Some(value) = value else { return Some(Err(name)) };
    Some(Ok((name, query_message(&format!("SET {name} = '{}'", value.replace('\'', "''"))))))
}

/// What a `DEALLOCATE` ends: a name, or every statement (`Some(None)`).
fn deallocated(text: &str) -> Option<Option<String>> {
    if !begins_with_word(past_comments(text), &["deallocate"]) {
        return None;
    }
    let one = crate::split::one(text)?;
    let mut words = one.split_whitespace().skip(1);
    let mut name = words.next()?;
    if name.eq_ignore_ascii_case("prepare")
        && let Some(next) = words.next()
    {
        name = next;
    }
    if name.eq_ignore_ascii_case("all") {
        return Some(None);
    }
    channel_of(name).map(Some)
}

/// A statement's text in a batch: the batch's own Parse, or the one the
/// client made earlier.
enum BatchText<'a> {
    Parsed(&'a str),
    Stored(Rc<str>),
}

impl BatchText<'_> {
    fn as_str(&self) -> &str {
        match self {
            BatchText::Parsed(t) => t,
            BatchText::Stored(t) => t,
        }
    }

    fn into_rc(self) -> Rc<str> {
        match self {
            BatchText::Parsed(t) => t.into(),
            BatchText::Stored(t) => t,
        }
    }
}

pub struct Login {
    pub database: String,
    pub role: String,
    /// Startup parameters other than `user` and `database`, passed to every
    /// virtual session.
    pub params: Vec<(String, String)>,
    /// G11: locked to this shard.
    pub pinned: Option<u32>,
    pub cancel: CancelTargets,
    /// The route that pinned it, and the version it was read at: an edit
    /// of that route ends the session once it is idle.
    pub route: Option<(std::sync::Arc<crate::hooks::RouteWatch>, tokio::sync::watch::Receiver<u64>)>,
    /// The firewall's changes and the client's address: a rule that no
    /// longer admits it ends the session (firewall.rs).
    #[cfg(feature = "firewall")]
    pub firewall: Option<(tokio::sync::watch::Receiver<u64>, Option<std::net::IpAddr>)>,
    /// The session's place in its database's count (limits.rs), and the
    /// database's statement cap.
    pub slot: crate::limits::SessionSlot,
    /// [`crate::state::Ended::now`] before the login's keys were read: a
    /// drop of the database since ends the session.
    pub since: u64,
    /// The `role_epoch` of the keys the login was proven against, where its
    /// shard checks it again (`Shared::checks_identity`).
    pub epoch: Option<u64>,
}

/// The startup parameter that tells a shard which keys the login was proven
/// against (its `role_epoch`, 16 hex digits). The shard refuses the session
/// when the role of that name has others now, as it does in a database that
/// was dropped and made again; an older shard takes it for a setting nobody
/// reads.
pub(crate) const LOGIN_EPOCH: &str = "rdb.login_epoch";

/// `params` with the login's `epoch`. What a client put under that name, or
/// under the one its gateway asks for reports with, is not passed on.
pub(crate) fn with_epoch(params: &[(String, String)], epoch: Option<u64>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = params
        .iter()
        .filter(|(n, _)| !n.eq_ignore_ascii_case(LOGIN_EPOCH) && !n.eq_ignore_ascii_case(rshard::REPORT_STATE))
        .cloned()
        .collect();
    if let Some(e) = epoch {
        out.push((LOGIN_EPOCH.to_string(), format!("{e:016x}")));
    }
    out
}

/// The names a batch has parsed so far, each with the text of its latest
/// Parse: what a later Bind of the name means. A batch can hold hundreds of
/// thousands of messages, so past a few names they are found by hash.
#[derive(Default)]
struct Parses<'a> {
    few: Vec<(&'a str, &'a str)>,
    many: HashMap<&'a str, &'a str>,
}

impl<'a> Parses<'a> {
    const FEW: usize = 16;

    fn put(&mut self, name: &'a str, text: &'a str) {
        if self.many.is_empty() {
            if let Some(known) = self.few.iter_mut().find(|(n, _)| *n == name) {
                known.1 = text;
                return;
            }
            if self.few.len() < Self::FEW {
                self.few.push((name, text));
                return;
            }
            self.many = self.few.drain(..).collect();
        }
        self.many.insert(name, text);
    }

    fn get(&self, name: &str) -> Option<&'a str> {
        if self.many.is_empty() {
            return self.few.iter().find(|(n, _)| *n == name).map(|(_, t)| *t);
        }
        self.many.get(name).copied()
    }
}

/// What of a client's was too large to take.
#[derive(Clone, Copy)]
enum TooLarge {
    /// One message, of this many bytes.
    Message(usize),
    /// The messages up to one Sync, together.
    Batch,
    /// Within both limits, but the gateway holds its fill of large messages.
    Memory,
}

impl TooLarge {
    fn error(self, cfg: &crate::config::Config) -> (&'static str, String) {
        match self {
            TooLarge::Message(len) => {
                ("54000", format!("a message of {len} bytes exceeds the gateway's max_message_bytes ({})", cfg.max_message_bytes))
            }
            TooLarge::Batch => {
                ("54000", format!("the messages before one Sync exceed the gateway's max_batch_bytes ({})", cfg.max_batch_bytes))
            }
            TooLarge::Memory => {
                ("53200", "the gateway's memory for large messages is in use by other sessions; try again".to_string())
            }
        }
    }
}

/// Messages the gateway strips from a reply, in order.
struct ReplyFilter {
    /// Prepended simple queries: everything through each one's
    /// ReadyForQuery, errors excepted.
    skip_rfq: usize,
    /// Prepended extended messages' replies: ParseComplete (`1`) and
    /// CloseComplete (`3`).
    skip: VecDeque<u8>,
    /// The client's batch ended in Flush and the shard's in Sync: no
    /// ReadyForQuery is passed on.
    no_ready: bool,
}

impl ReplyFilter {
    fn none() -> ReplyFilter {
        ReplyFilter { skip_rfq: 0, skip: VecDeque::new(), no_ready: false }
    }

    /// Nothing is stripped from here on.
    fn passes_all(&self) -> bool {
        self.skip_rfq == 0 && self.skip.is_empty() && !self.no_ready
    }

    fn apply(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        if self.passes_all() {
            out.extend_from_slice(bytes);
            return;
        }
        for (t, m) in pg::messages(bytes) {
            if self.skip_rfq > 0 {
                match t {
                    b'Z' => self.skip_rfq -= 1,
                    b'E' => out.extend_from_slice(m),
                    _ => {}
                }
                continue;
            }
            if let Some(&f) = self.skip.front() {
                if t == f {
                    self.skip.pop_front();
                    continue;
                }
                if t == b'E' {
                    self.skip.clear();
                }
            }
            if t == b'Z' && self.no_ready {
                continue;
            }
            out.extend_from_slice(m);
        }
    }
}

/// A session dropped with shard sessions still open (a panic caught in
/// it): they are closed on their shards, which would otherwise keep them
/// for as long as the gateway's connection lives.
impl Drop for Session {
    fn drop(&mut self) {
        self.untag_txn();
        if self.vs.is_empty() {
            return;
        }
        let core = self.core.clone();
        let open: Vec<(u32, u64)> = self.vs.drain().map(|(shard, vs)| (shard, vs.id)).collect();
        tokio::task::spawn_local(async move {
            for (shard, id) in open {
                if let Ok(link) = core.link(shard) {
                    let _ = link.call(&core, &Request::CloseSession { session: id }.encode()).await;
                }
            }
        });
    }
}

/// Whether the client is still there, asked while a shard runs its
/// statement: nobody reads the client's socket meanwhile, so one that left
/// was noticed when the statement ended, and its locks and its CPU stayed
/// taken until then.
#[derive(Default)]
pub(crate) struct ClientWatch {
    probe: Option<rastcp::peer::PeerProbe>,
    /// One timer for the session, not one for each statement: a short
    /// statement does not wait for its tick.
    every: Option<tokio::time::Interval>,
}

impl ClientWatch {
    pub(crate) fn new(probe: Option<rastcp::peer::PeerProbe>) -> ClientWatch {
        ClientWatch { probe, every: None }
    }

    /// Returns once the client has closed its connection.
    async fn left(&mut self) {
        const EVERY: std::time::Duration = std::time::Duration::from_secs(1);
        let Some(probe) = &self.probe else { return std::future::pending().await };
        let every = self.every.get_or_insert_with(|| {
            let mut every = tokio::time::interval_at(tokio::time::Instant::now() + EVERY, EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            every
        });
        loop {
            every.tick().await;
            if probe.gone() {
                return;
            }
        }
    }
}

pub struct Session {
    pub(crate) core: Rc<Core>,
    /// Whether the client is still there.
    pub(crate) watch: ClientWatch,
    /// An answer is partly written: nothing else can be said to the client.
    pub(crate) writing: bool,
    pub(crate) login: Login,
    pub(crate) route_key: Option<OwnedKey>,
    pub(crate) local_key: Option<OwnedKey>,
    /// What the open block changed of the two.
    pub(crate) keys: crate::route_key::KeyChanges,
    /// The session's route key before statements that no Sync has ended yet
    /// changed it, outside a block ([`Self::keep_key`]).
    pub(crate) key_at_sync: Option<Option<OwnedKey>>,
    pub(crate) unrouted: Unrouted,
    pub(crate) unrouted_writes: UnroutedWrites,
    /// Fan-out reads take one snapshot across shards (B6.1).
    pub(crate) consistent_fanout: Consistent,
    /// `SET rdb.split_bulk_writes = on`: without two-phase commit, a COPY
    /// into a sharded table is split by shard, each shard's part committed
    /// alone (§8.5).
    pub(crate) split_bulk_writes: bool,
    /// A COPY being split by shard (`copysplit`).
    pub(crate) copy_split: Option<crate::copysplit::Split>,
    pub(crate) vs: HashMap<u32, VSession, foldhash::fast::RandomState>,
    pub(crate) txn: Txn,
    /// Session-level `SET`s, replayed to every virtual session that opens
    /// later.
    pub(crate) session_sets: Settings,
    /// How the client's strings are read.
    pub(crate) strings: crate::strings::Strings,
    /// Each shard's SQL `PREPARE`d statements of this client, as Query
    /// messages by name: given again to a session that replaces the one
    /// there.
    sql_prepared: HashMap<u32, Settings>,
    /// The shard sessions of this client that no other can stand in for,
    /// and the mark on the core that there are some.
    bound: HashMap<u32, Bound>,
    with_state: Option<crate::core::WithState>,
    /// There was no memory to keep a setting or a prepared statement: a new
    /// shard session would lack it.
    kept_back: bool,
    /// The shards this session has been on, and that one of them did not
    /// take back what the client's session there had.
    been_on: Vec<u32>,
    not_rebuilt: bool,
    /// The client was told that its session ends.
    ended: bool,
    /// A two-phase commit is past its first phase: every part is told what
    /// became of it, whatever else the session lost. Up to
    /// [`Self::end_txn`].
    settling: bool,
    pub(crate) statements: HashMap<String, Stmt>,
    /// What `statements` take ([`Stmt::cost`]).
    statement_bytes: usize,
    /// What this session keeps between statements, as counted in the
    /// gateway's memory and its database's part, and how much that is.
    kept: pg::Held,
    kept_at: usize,
    /// How many of the client's own Parses the shard answered in the last
    /// [`Self::run_on`].
    parses_done: usize,
    pub(crate) generation: u64,
    /// The shard a session's last routed statement went to: Describe and
    /// Parse-only batches go there (or home).
    pub(crate) last_shard: Option<u32>,
    pub(crate) copy_shard: Option<u32>,
    /// After an error in a batch that ended in Flush: drop messages until
    /// Sync, then ReadyForQuery.
    pub(crate) discard_until_sync: bool,
    /// What the client is owed: checked on every message to it (`flush`).
    owed: crate::answers::Owed,
    /// Answers and requests stopped matching: the session ends, and none of
    /// its shard sessions is kept for another client.
    unsound: bool,
    /// The batch being run ended in Flush: it is owed no ReadyForQuery, not
    /// even after an error.
    no_ready: bool,
    /// The shard holding statements of this client that no Sync has ended
    /// yet: what they did is not committed, and what follows up to the Sync
    /// belongs on the same shard.
    pub(crate) part: Option<u32>,
    /// The COPY under way was started by an Execute: its end is part of the
    /// batch that follows it, as nothing answers it before the next Sync.
    copy_extended: bool,
    /// The statement being run is sent with a Parse the client did not send:
    /// its ParseComplete is not passed on ([`Self::run_on`]).
    pub(crate) unasked_parse: bool,
    /// Counted in the route's `in_transaction` (`RouteWatch`).
    route_busy: bool,
    /// With `shard_hold`: the count of busy sessions this one belongs to
    /// (`state::Holds`), and whether it is in it now.
    hold_busy: std::cell::RefCell<Option<crate::state::Busy>>,
    /// ...and what a hold shows of its work, and may end.
    work: Option<crate::state::Working>,
    /// The channels this session listens on, once it has (B4.3).
    pub(crate) listener: Option<crate::notify::Listener>,
    /// Set by `decide_extended` when the batch's statement fans out: how it
    /// merges, and whether it writes.
    pub(crate) pending_fanout: Option<(Merge, bool)>,
    /// Set by `decide_extended` when the batch's statement gathers.
    pub(crate) pending_gather: Option<Vec<String>>,
    /// A broadcast the extended batch being decided asks for.
    pub(crate) pending_broadcast: Option<(Vec<String>, Merge, Vec<String>)>,
    /// Whether the statement being run was already sent again once because
    /// a shard refuted its template (`refuted_before_effect`): a second
    /// refusal is the client's to see, never another round.
    pub(crate) stale_retried: bool,
    /// A shard refused the login itself: its role is gone, or has other
    /// keys than it was proven against. The session ends after the answer.
    login_over: bool,
    /// The client waits for its login ([`Session::open_at_login`]).
    at_login: bool,
    /// The customer's part of the link to the shard its login is locked to
    /// (`limits::LinkShare`), found at the first statement.
    link_share: Option<std::sync::Arc<crate::limits::LinkShare>>,
    /// The schemas of this session's database, as the shards last told.
    pub(crate) schema: std::sync::Arc<crate::schema::DbSchema>,
    /// The templates the statement being run was routed by.
    pub(crate) decisions: Vec<crate::schema::Decision>,
    /// The statement was not run because a schema had moved: it is routed
    /// again ([`Session::schema_round`]).
    pub(crate) schema_moved: bool,
    /// ...because this shard reads it another way than the home shard.
    pub(crate) schema_differs: Option<u32>,
    pub(crate) schema_rounds: u32,
    /// The one shard that has the session's database, once the others said
    /// that they have not, for the statement or the block being run
    /// (`alone`); and whether they were asked.
    pub(crate) alone: Option<u32>,
    pub(crate) alone_asked: bool,
    /// Who this session is, for an observer (`hooks::Observer`).
    pub client: crate::hooks::ClientInfo,
    /// Bytes written to the client so far, and the first error's SQLSTATE
    /// in the statement being answered (taken only while observed).
    out_total: u64,
    /// The meter a statement's shard calls count into, reused from one
    /// statement to the next when nothing else still holds it.
    meter: std::rc::Rc<crate::meter::Meter>,
    stmt_error: Option<String>,
    pub(crate) out: Vec<u8>,
}

/// What the gateway does with a simple query itself.
pub(crate) enum Local {
    ShowGateway,
    ShowRouteKey,
    /// `SET` or `RESET` of `rdb.shard_named`, which only the gateway says.
    ShardMark,
    ShowSetting(&'static str),
    SetRouteKey { local: bool, value: Option<String> },
    SetUnrouted(String),
    SetUnroutedWrites(String),
    /// `SET rdb.consistent_fanout = on|off|barrier|hlc` (B6.1).
    SetConsistentFanout(String),
    SetSplitBulkWrites(String),
    Begin,
    End { commit: bool },
    SetLocal,
    SessionSet,
    Discard,
    Refused(&'static str),
    Routed,
    /// `LISTEN ch`, answered by the gateway's hub (B4.3).
    Listen(String),
    /// `UNLISTEN ch`, or `UNLISTEN *` (`None`).
    Unlisten(Option<String>),
}

/// A channel name as PostgreSQL reads it: quoted kept, bare lower-cased.
fn channel_of(raw: &str) -> Option<String> {
    let t = raw.trim();
    if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        return Some(t[1..t.len() - 1].replace("\"\"", "\""));
    }
    (!t.is_empty() && t.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80) && !t.as_bytes()[0].is_ascii_digit())
        .then(|| t.to_ascii_lowercase())
}

/// Whether `text` begins, after white space, with one of `words` (lower
/// case) as a whole word, in any case. What decides, without copying the
/// statement, that it is none of the few the gateway answers itself.
pub(crate) fn begins_with_word(text: &str, words: &[&str]) -> bool {
    let t = text.trim_start().as_bytes();
    let n = t.iter().position(|b| !b.is_ascii_alphabetic()).unwrap_or(t.len());
    words.iter().any(|w| w.len() == n && t[..n].eq_ignore_ascii_case(w.as_bytes()))
}

/// `text` from its first word: past the white space and comments a tool puts
/// before a statement.
pub(crate) fn past_comments(text: &str) -> &str {
    crate::split::past(text)
}

/// The first words of every statement [`local_of`] tells apart.
const LOCAL_HEADS: &[&str] =
    &["show", "begin", "start", "commit", "end", "rollback", "abort", "discard", "reset", "listen", "unlisten", "set"];

/// The first `most` words of a statement in lower case. One too long to be a
/// word of the language is given as `?`: a statement can be as large as a
/// message, and what it is shows in its first few words.
pub(crate) fn first_words(text: &str, most: usize) -> Vec<String> {
    text.split_whitespace().take(most).map(|w| if w.len() <= 64 { w.to_ascii_lowercase() } else { "?".to_string() }).collect()
}

fn unanswered(shard: u32) -> String {
    format!("shard {shard} did not answer the login within {} s", crate::login_keys::ANSWERED_IN.as_secs())
}

/// The simple Query message of `sql`.
pub(crate) fn simple_query(sql: &str) -> Vec<u8> {
    let mut q = Vec::with_capacity(sql.len() + 6);
    q.push(b'Q');
    q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
    q.extend_from_slice(sql.as_bytes());
    q.push(0);
    q
}

/// Whether `text` says CHAIN, in any case, and not NO CHAIN.
pub(crate) fn says_chain(text: &str) -> bool {
    let mut no = false;
    sql_words(text).any(|w| {
        let after_no = std::mem::replace(&mut no, w.eq_ignore_ascii_case("no"));
        !after_no && w.eq_ignore_ascii_case("chain")
    })
}

pub(crate) fn local_of(text: &str) -> Local {
    // (A comment before it hid a statement: a `COMMIT` ended the block on one
    // shard alone, a route key was not taken.)
    let text = past_comments(text);
    if !begins_with_word(text, LOCAL_HEADS) {
        return Local::Routed;
    }
    // One statement only: anything with another behind it is forwarded whole.
    let Some(one) = crate::split::one(text) else {
        return Local::Routed;
    };
    let t = &*one;
    let words = first_words(t, 4);
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match words.as_slice() {
        ["show", "gateway"] => return Local::ShowGateway,
        ["show", "rdb.route_key"] => return Local::ShowRouteKey,
        ["show", "rdb.unrouted"] => return Local::ShowSetting("unrouted"),
        ["show", "rdb.unrouted_writes"] => return Local::ShowSetting("unrouted_writes"),
        ["begin", ..] | ["start", "transaction", ..] => return Local::Begin,
        ["commit", ..] | ["end", ..] => return Local::End { commit: true },
        ["rollback"] | ["rollback", "work" | "transaction"] | ["abort", ..] => return Local::End { commit: false },
        ["discard", "all"] | ["reset", "all"] => return Local::Discard,
        // NOTIFY runs where its transaction runs, and is sent at commit
        // there; the hub carries it to every listener (B4.3).
        ["listen", _] => {
            return t[6..].trim().split_whitespace().next().and_then(channel_of).map_or(Local::Refused("LISTEN without a channel"), Local::Listen);
        }
        ["unlisten", "*"] => return Local::Unlisten(None),
        ["unlisten", _] => {
            return t[8..].trim().split_whitespace().next().and_then(channel_of).map_or(Local::Refused("UNLISTEN without a channel"), |c| Local::Unlisten(Some(c)));
        }
        _ => {}
    }
    if let ["reset", name] = words.as_slice() {
        return match name.replace('"', "").as_str() {
            "rdb.route_key" => Local::SetRouteKey { local: false, value: None },
            "rdb.shard_named" => Local::ShardMark,
            "rdb.unrouted" => Local::SetUnrouted(String::new()),
            "rdb.unrouted_writes" => Local::SetUnroutedWrites(String::new()),
            "rdb.consistent_fanout" => Local::SetConsistentFanout(String::new()),
            "rdb.split_bulk_writes" => Local::SetSplitBulkWrites(String::new()),
            _ => Local::SessionSet,
        };
    }
    if words.first() == Some(&"set") {
        let mut rest = &t[3..];
        let mut local = false;
        let r = rest.trim_start();
        if r.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("local ")) {
            local = true;
            rest = &r[6..];
        } else if r.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("session ")) {
            rest = &r[8..];
        }
        let rest = rest.trim_start();
        let name_end = rest.find(|c: char| c.is_whitespace() || c == '=').unwrap_or(rest.len());
        let name = if name_end <= 64 { rest[..name_end].replace('"', "").to_ascii_lowercase() } else { "?".to_string() };
        let after = rest[name_end..].trim_start();
        // Copied for the gateway's own settings alone.
        let value = after
            .strip_prefix('=')
            .or_else(|| begins_with_word(after, &["to"]).then(|| &after[2..]))
            .filter(|_| name.starts_with("rdb."))
            .map(|v| v.trim().to_string());
        match name.as_str() {
            "rdb.route_key" => {
                let value = value.filter(|v| !v.eq_ignore_ascii_case("default"));
                return Local::SetRouteKey { local, value };
            }
            "rdb.shard_named" => return Local::ShardMark,
            "rdb.unrouted" => return Local::SetUnrouted(value.unwrap_or_default()),
            "rdb.unrouted_writes" => return Local::SetUnroutedWrites(value.unwrap_or_default()),
            "rdb.consistent_fanout" => return Local::SetConsistentFanout(value.unwrap_or_default()),
            "rdb.split_bulk_writes" => return Local::SetSplitBulkWrites(value.unwrap_or_default()),
            // `SET TRANSACTION …` belongs to the transaction.
            "transaction" | "constraints" => return if local { Local::SetLocal } else { Local::Routed },
            _ => return if local { Local::SetLocal } else { Local::SessionSet },
        }
    }
    Local::Routed
}

impl Session {
    pub fn new(core: Rc<Core>, login: Login) -> Session {
        let unrouted = core.shared.cfg.unrouted;
        let schema = core.shared.schemas.of(&login.database);
        let kept = pg::Held::new(&core.shared.large).sharing(login.slot.limit().kept()).lasting();
        let cfg = &core.shared.cfg;
        let work = cfg
            .shard_hold
            .then(|| core.shared.holds.work(&login.database, &login.role, login.pinned.or(cfg.fixed_shard), Some(login.cancel.clone())));
        Session {
            core,
            watch: ClientWatch::default(),
            writing: false,
            login,
            route_key: None,
            local_key: None,
            keys: Default::default(),
            key_at_sync: None,
            unrouted,
            unrouted_writes: UnroutedWrites::Refuse,
            consistent_fanout: Consistent::Off,
            split_bulk_writes: false,
            copy_split: None,
            vs: HashMap::default(),
            txn: Txn {
                status: b'I',
                shard: None,
                pending: Vec::new(),
                pending_queries: 0,
                shards: Vec::new(),
                opening: Vec::new(),
                opening_queries: 0,
                tagged: false,
                refused: false,
            },
            session_sets: Settings::default(),
            strings: Default::default(),
            sql_prepared: HashMap::new(),
            bound: HashMap::new(),
            with_state: None,
            kept_back: false,
            been_on: Vec::new(),
            not_rebuilt: false,
            ended: false,
            settling: false,
            statements: HashMap::new(),
            statement_bytes: 0,
            kept,
            kept_at: 0,
            parses_done: 0,
            generation: 0,
            last_shard: None,
            copy_shard: None,
            discard_until_sync: false,
            owed: Default::default(),
            unsound: false,
            no_ready: false,
            part: None,
            copy_extended: false,
            unasked_parse: false,
            route_busy: false,
            hold_busy: std::cell::RefCell::new(None),
            work,
            listener: None,
            pending_fanout: None,
            pending_gather: None,
            pending_broadcast: None,
            stale_retried: false,
            login_over: false,
            at_login: false,
            link_share: None,
            schema,
            decisions: Vec::new(),
            schema_moved: false,
            schema_differs: None,
            schema_rounds: 0,
            alone: None,
            alone_asked: false,
            client: crate::hooks::ClientInfo {
                session: 0,
                database: String::new(),
                role: String::new(),
                address: String::new(),
                application: String::new(),
            },
            out_total: 0,
            meter: std::rc::Rc::default(),
            stmt_error: None,
            out: Vec::with_capacity(8 << 10),
        }
    }

    /// What this session keeps between statements.
    fn kept_bytes(&self) -> usize {
        self.statement_bytes
            + self.session_sets.bytes
            + self.sql_prepared.values().map(|s| s.bytes()).sum::<usize>()
            + self.txn.pending.len()
            + self.txn.opening.len()
            + self.keys.bytes()
            + self.listener.as_ref().map_or(0, |l| l.bytes())
    }

    /// Counts `bytes` as kept. In steps: a session that keeps as little as
    /// most do touches no shared counter.
    fn count_kept(&mut self, bytes: usize) -> bool {
        let at = if bytes > pg::COUNTED { bytes.next_multiple_of(pg::COUNTED) } else { 0 };
        if at == self.kept_at {
            return true;
        }
        let fits = self.kept.hold(at);
        if fits {
            self.kept_at = at;
        }
        fits
    }

    /// Whether this session may keep `more` bytes: the SQLSTATE and the
    /// message when not. Asked before a shard is, so that a refusal leaves
    /// both sides as they were.
    fn room_to_keep(&mut self, more: usize) -> Result<(), (&'static str, String)> {
        if more == 0 {
            return Ok(());
        }
        let all = self.kept_bytes().saturating_add(more);
        // The unnamed statement is replaced by the next, and is as large as a
        // message may be.
        let unnamed = self.statements.get("").map_or(0, |s| s.cost);
        let most = self.core.shared.cfg.session_memory;
        if most > 0 && all - unnamed > most {
            return Err((
                "54000",
                format!("this session's prepared statements and settings would take more than the gateway's session_memory ({most} bytes); close some of them"),
            ));
        }
        if !self.count_kept(all) {
            return Err((
                "53200",
                format!("the gateway's memory for the prepared statements and settings of database \"{}\" is in use; close some of them, or some sessions", self.login.database),
            ));
        }
        Ok(())
    }

    /// Records the statement of `parse`, a Parse message that succeeded, and
    /// returns its generation. An unnamed one there is no room for is not
    /// kept: only a later Bind without its Parse misses it.
    pub(crate) fn keep_statement(&mut self, parse: &[u8]) -> Option<u64> {
        let generation = self.generation + 1;
        let (name, stmt) = Stmt::of(parse, generation)?;
        self.generation = generation;
        self.forget_statement(name);
        self.statement_bytes += stmt.cost;
        self.statements.insert(name.to_string(), stmt);
        let all = self.kept_bytes();
        if !self.count_kept(all) && name.is_empty() {
            self.forget_statement(name);
        }
        Some(generation)
    }

    /// Whether a shard has the prepared statement `name` of this session.
    pub(crate) fn on_a_shard(&self, name: &str) -> bool {
        self.vs.values().any(|vs| vs.parsed.contains_key(name))
    }

    pub(crate) fn forget_statement(&mut self, name: &str) {
        if let Some(old) = self.statements.remove(name) {
            self.statement_bytes = self.statement_bytes.saturating_sub(old.cost);
        }
    }

    /// A `DEALLOCATE` succeeded on `shard`.
    fn deallocate(&mut self, name: Option<String>, shard: Option<u32>) {
        match name {
            Some(name) => {
                self.forget_statement(&name);
                if let Some(vs) = shard.and_then(|s| self.vs.get_mut(&s)) {
                    vs.parsed.remove(&name);
                }
            }
            // The unnamed one stays, as in PostgreSQL. Another shard's names
            // stay noted: it is told to close a statement before the name is
            // used again. Those of `shard` (of every one without it) go, or
            // new names would add up here uncounted.
            None => {
                self.statements.retain(|name, _| name.is_empty());
                self.statements.shrink_to_fit();
                self.statement_bytes = self.statements.values().map(|s| s.cost).sum();
                for (id, vs) in self.vs.iter_mut() {
                    if shard.is_none_or(|s| s == *id) {
                        vs.parsed = HashMap::new();
                    }
                }
            }
        }
    }

    /// Takes what the shards said this client's sessions hold: between two
    /// statements, so that the temporary tables the gateway makes for one of
    /// its own reads are not taken for the client's. A value can be a
    /// customer's own data: none is ever logged.
    fn take_reports(&mut self) {
        if !self.core.has_told() {
            return;
        }
        let said: Vec<(u32, u64, u64, Vec<(String, String)>)> =
            self.vs.iter().map(|(shard, vs)| (*shard, vs.id, vs.connection, vs.told.take())).filter(|(.., r)| !r.is_empty()).collect();
        for (shard, session, connection, reports) in said {
            for (name, value) in reports {
                match name.as_str() {
                    rshard::SESSION_STATE if value.is_empty() && !self.kept_back => {
                        self.bound.remove(&shard);
                    }
                    rshard::SESSION_STATE => {
                        self.bound.insert(shard, Bound { session, connection, _counted: self.core.shared.drain.pinned_session(shard) });
                    }
                    rshard::SESSION_SET => self.setting_reported(&value),
                    rshard::SESSION_PREPARED => self.prepared_reported(shard, &value),
                    _ => {}
                }
            }
            if self.kept_back {
                self.bound.insert(shard, Bound { session, connection, _counted: self.core.shared.drain.pinned_session(shard) });
            }
        }
        self.mark_bound();
    }

    fn mark_bound(&mut self) {
        match (self.bound.is_empty(), self.with_state.is_some()) {
            (false, false) => self.with_state = Some(self.core.with_state()),
            (true, true) => self.with_state = None,
            _ => {}
        }
    }

    /// The value a setting has now, whatever statement gave it that.
    fn setting_reported(&mut self, report: &str) {
        // (In a block it is what the session began with there.)
        let (name, value) = report.split_once('=').unwrap_or((report, ""));
        if name == crate::strings::NAME && self.txn.status == b'I' && self.part.is_none() {
            self.strings_ran(true, b'I', Some(value));
        }
        match reported_setting(report) {
            // An older shard's word on the gateway's own mark
            // ([`Self::tell_named`]), which is no setting of the client's.
            Some(Ok(("rdb.shard_named", _)) | Err("rdb.shard_named")) => {}
            Some(Ok((name, msg))) if !self.session_sets.has(name, &msg) => {
                if self.room_to_keep(Settings::cost(name, &msg)).is_ok() {
                    self.session_sets.put(name.to_string(), &msg);
                } else {
                    self.session_sets.remove(name);
                    self.kept_back = true;
                }
            }
            Some(Err(name)) => self.session_sets.forget(|n| says_setting(n, name)),
            _ => {}
        }
    }

    /// A statement `PREPARE`d on `shard`, or one that ended there.
    fn prepared_reported(&mut self, shard: u32, report: &str) {
        let Some((name, text)) = rshard::read_prepared_report(report) else { return };
        let msg = query_message(text);
        if !text.is_empty() && self.sql_prepared.get(&shard).is_some_and(|p| p.has(name, &msg)) {
            return;
        }
        if text.is_empty() || self.room_to_keep(Settings::cost(name, &msg)).is_err() {
            self.kept_back |= !text.is_empty();
            if let Some(kept) = self.sql_prepared.get_mut(&shard) {
                kept.remove(name);
                if kept.is_empty() {
                    self.sql_prepared.remove(&shard);
                }
            }
            return;
        }
        self.sql_prepared.entry(shard).or_default().put(name.to_string(), &msg);
    }

    /// Whether this session's place on `shard` is still there.
    pub(crate) fn lives_on(&self, shard: u32) -> bool {
        self.vs.get(&shard).is_some_and(|v| self.core.connection_lives(shard, v.connection))
    }

    /// Whether something of the client's went with a shard session that no
    /// other can be given: it has to be told, and not that a table it made
    /// does not exist.
    fn state_lost(&self) -> bool {
        self.not_rebuilt
            || self.bound.iter().any(|(shard, b)| {
                self.vs.get(shard).is_none_or(|v| v.id != b.session) || !self.core.connection_lives(*shard, b.connection)
            })
    }

    /// Ends the session for [`Self::state_lost`]. A client that is not
    /// reading holds this up a few seconds at most, and a shard that is down
    /// not at all: nothing is left there to close.
    async fn end_state_lost<S: AsyncWrite + Unpin>(&mut self, conn: &mut S) {
        if !self.ended {
            self.core.counters.borrow_mut().state_lost += 1;
            pg::error(&mut self.out, "FATAL", "57P01", STATE_LOST);
            self.ended = true;
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.flush(conn)).await;
        let core = self.core.clone();
        self.vs.retain(|shard, v| core.connection_lives(*shard, v.connection));
    }

    /// `DISCARD ALL` was done: nothing of the client's is kept, here either.
    fn discarded(&mut self) {
        self.session_sets.clear();
        self.sql_prepared.clear();
        self.bound.clear();
        self.kept_back = false;
        self.not_rebuilt = false;
        self.mark_bound();
        self.deallocate(None, None);
    }

    /// Gives the session just opened on `shard` what the client's had there:
    /// its settings, and the statements it had `PREPARE`d on that shard.
    async fn replay(&mut self, shard: u32) -> Result<(), (String, String)> {
        let again = self.been_on.contains(&shard);
        if !again {
            self.been_on.push(shard);
        }
        let msgs = replayed(&self.session_sets, self.sql_prepared.get(&shard));
        if msgs.is_empty() {
            return Ok(());
        }
        let Err(e) = self.send_discarding(shard, &msgs).await else { return Ok(()) };
        log::warn!("a session's settings and prepared statements could not be replayed on shard {shard}: {e}");
        if !again || self.settling || !self.core.shared.cfg.end_lost_sessions {
            return Ok(());
        }
        // The client goes on nowhere without what it had: under another
        // role or tenant setting its statements would mean something else.
        if self.lives_on(shard) {
            self.not_rebuilt = true;
            return Err(("57P01".into(), STATE_LOST.into()));
        }
        // The shard is gone again: nothing ran, and the next statement opens
        // another session.
        self.drop_vs(shard);
        Err(("08006".into(), format!("the connection to shard {shard} was lost before the statement was sent; try again")))
    }

    /// A counter for answers the client has not taken.
    fn unread(&self) -> pg::Held {
        pg::Held::new(&self.core.shared.large).sharing(self.login.slot.limit().replies()).lasting()
    }

    /// An answer there is no memory for: its statement is stopped, and the
    /// session ends, as part of the answer may be with the client already.
    async fn too_much_unread(&mut self, link: &crate::core::Link, shard: u32) -> Outcome {
        self.stop_on(link, shard).await;
        pg::error(
            &mut self.out,
            "FATAL",
            "53200",
            &format!(
                "the gateway's memory for answers that clients of database \"{}\" have not read yet is in use; read them, or fetch large values in parts",
                self.login.database
            ),
        );
        Outcome::Close
    }

    pub(crate) async fn flush<S: AsyncWrite + Unpin>(&mut self, conn: &mut S) -> io::Result<()> {
        if !self.out.is_empty() {
            let sound = self.answers_fit();
            self.core.counters.borrow_mut().bytes_out += self.out.len() as u64;
            self.out_total += self.out.len() as u64;
            if self.stmt_error.is_none()
                && self.core.shared.hooks.observer.is_some()
                && let Some((_, m)) = pg::messages(&self.out).find(|(t, _)| *t == b'E')
            {
                self.stmt_error = Some(pg::error_sqlstate(m).unwrap_or("XX000").to_string());
            }
            self.writing = true;
            // Taken first: when the client is gone, or the write is given up,
            // a later flush must not count the same answers again.
            let mut out = std::mem::take(&mut self.out);
            let sent = pg::write_all(conn, &out).await;
            out.clear();
            self.out = out;
            sent?;
            self.writing = false;
            if self.out.capacity() > 256 << 10 {
                self.out.shrink_to(8 << 10);
            }
            if !sound {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "an answer matched no request; the session was ended"));
            }
        }
        Ok(())
    }

    /// Checks that what is about to be written answers what the client asked,
    /// message for message. From the first one that does not, the client
    /// would take every answer for the one before it: that one is not sent,
    /// and an error that ends the session is.
    fn answers_fit(&mut self) -> bool {
        let mut at = 0;
        let mut wrong = None;
        for (t, m) in pg::messages(&self.out) {
            if !self.owed.answer(t) {
                wrong = Some(t);
                break;
            }
            at += m.len();
        }
        let Some(t) = wrong else { return true };
        self.out.truncate(at);
        self.out_of_step(&format!("an answer of type {:?} matched no request", t as char));
        false
    }

    /// Says that this session cannot go on, since its answers no longer
    /// match its requests.
    fn out_of_step(&mut self, why: &str) {
        self.unsound = true;
        log::error!("database {}: {why}; the session is ended", self.login.database);
        pg::error(&mut self.out, "FATAL", "XX000", "internal error in the gateway: answers and requests no longer match; the connection is closed");
    }

    /// A statement's turn under its database's cap (limits.rs). Only work
    /// that starts outside a transaction waits for one: a statement inside
    /// an admitted transaction goes on, since refusing it would fail a
    /// transaction the shard still holds open, and waiting could deadlock
    /// on the locks that transaction holds.
    async fn turn(&self) -> Result<Option<crate::limits::InFlight>, crate::limits::Refused> {
        if self.txn.status != b'I' || self.part.is_some() {
            return Ok(None);
        }
        // A shard held for its restart: work that would start now waits
        // for the hold to end. Counted busy first, then the hold is read
        // (`state::Holds`): the operator's count never misses this session.
        if self.core.shared.cfg.shard_hold && self.hold_busy.borrow().is_none() {
            let busy = self.core.shared.holds.enter(self.login.pinned.or(self.core.shared.cfg.fixed_shard)).await;
            *self.hold_busy.borrow_mut() = Some(busy);
            if let Some(w) = &self.work {
                w.start();
            }
        }
        self.login.slot.limit().statement().await
    }

    /// A statement its shard did not answer within
    /// `shard_statement_timeout_secs`: cancelled there and its virtual
    /// session closed (the shard's late answer is dropped by the mux), so
    /// the statement's turn under the database's cap is given back. Inside
    /// a transaction the session ends, since the transaction's state on the
    /// shard is unknown.
    async fn statement_timed_out(&mut self, link: &crate::core::Link, shard: u32, limit: std::time::Duration) -> Outcome {
        self.core.counters.borrow_mut().lost_08007 += 1;
        self.stop_on(link, shard).await;
        let secs = limit.as_secs();
        log::warn!("database {}: shard {shard} gave no answer in {secs} s; the statement was cancelled there", self.login.database);
        let message = format!("canceling statement: shard {shard} gave no answer within {secs} s (shard_statement_timeout_secs)");
        if self.txn.status != b'I' {
            pg::error(&mut self.out, "FATAL", "57014", &format!("{message}; the transaction's outcome is unknown"));
            return Outcome::Close;
        }
        self.error_ready("57014", &message);
        Outcome::Done { error: true }
    }

    /// Cancels what this session runs on `shard` and closes its virtual
    /// session there.
    async fn stop_on(&mut self, link: &crate::core::Link, shard: u32) {
        if let Some(vs) = self.drop_vs(shard) {
            let grace = std::time::Duration::from_secs(5);
            let cancel = Request::Cancel { backend_key: vs.backend_key }.encode();
            let _ = tokio::time::timeout(grace, link.call(&self.core, &cancel)).await;
            let close = Request::CloseSession { session: vs.id }.encode();
            let _ = tokio::time::timeout(grace, link.call(&self.core, &close)).await;
            if let Ok(mut t) = self.login.cancel.lock() {
                t.retain(|&(s, k)| (s, k) != (shard, vs.backend_key));
            }
        }
    }

    /// The client left while `shard` runs its statement in `vs`: that session
    /// is closed there, which ends a query at once and lets a write finish
    /// within its limits. Waits for that (`answer`), so that the session's
    /// place and the statement's turn are given back when it is over.
    async fn left_running<F>(&self, link: &crate::core::Link, shard: u32, vs: VSession, answer: std::pin::Pin<&mut F>) -> F::Output
    where
        F: Future<Output = Result<Result<Response, CallError>, std::time::Duration>>,
    {
        let grace = std::time::Duration::from_secs(5);
        let close = Request::CloseSession { session: vs.id }.encode();
        let (first, _) = tokio::join!(answer, tokio::time::timeout(grace, link.call(&self.core, &close)));
        if first.is_err() {
            // Past `shard_statement_timeout_secs`: a write ends too.
            let cancel = Request::Cancel { backend_key: vs.backend_key }.encode();
            let _ = tokio::time::timeout(grace, link.call(&self.core, &cancel)).await;
        }
        if let Ok(mut t) = self.login.cancel.lock() {
            t.retain(|&(s, k)| (s, k) != (shard, vs.backend_key));
        }
        first
    }

    /// Whether a statement of the batch `msgs` may be one that writes.
    fn may_write(&self, msgs: &[u8]) -> bool {
        pg::messages(msgs).any(|(t, m)| match t {
            b'Q' => pg::parse_query(m).is_some_and(is_write),
            b'P' => pg::cstr(pg::body(m)).and_then(|(_, rest)| pg::cstr(rest)).is_some_and(|(text, _)| is_write(text)),
            b'B' => pg::cstr(pg::body(m))
                .and_then(|(_, rest)| pg::cstr(rest))
                .and_then(|(name, _)| self.statements.get(name))
                .is_some_and(|s| is_write(&s.text)),
            b'c' => true,
            _ => false,
        })
    }

    pub(crate) fn error_ready(&mut self, sqlstate: &str, message: &str) {
        // Not a failed statement: the session cannot go on ([`Self::ensure_vs`]).
        if sqlstate == "57P01" && !self.ended && self.state_lost() {
            self.core.counters.borrow_mut().state_lost += 1;
            // (It may say more: the shards a write was applied on.)
            let message = if message.contains(STATE_LOST) { message } else { STATE_LOST };
            pg::error(&mut self.out, "FATAL", sqlstate, message);
            self.ended = true;
            return;
        }
        // A shard forgot one of this session's virtual sessions: outside a
        // transaction every one is reopened on next use, so the error is not
        // repeated on each statement that reaches that shard.
        if sqlstate.as_bytes() == rshard::SESSION_GONE && self.txn.status == b'I' {
            self.vs.clear();
            self.part = None;
        }
        // Not an answer yet: the statement did nothing and is routed again
        // (`schema_round`).
        if sqlstate.as_bytes() == rshard::SCHEMA_MOVED {
            self.schema_moved = true;
            return;
        }
        pg::error(&mut self.out, "ERROR", sqlstate, message);
        self.fail_block();
        if self.no_ready {
            // Only a Sync is answered ReadyForQuery: one more here would be
            // taken for the answer to the client's next message.
            self.discard_until_sync = true;
        } else {
            pg::ready(&mut self.out, self.txn.status);
        }
    }

    /// Forgets this session's virtual session on `shard`, and with it what
    /// it had not committed there.
    fn drop_vs(&mut self, shard: u32) -> Option<VSession> {
        if self.part == Some(shard) {
            self.part = None;
        }
        self.vs.remove(&shard)
    }

    /// Ends the statements no Sync has ended yet ([`Self::part`]): committed,
    /// or with `fail` rolled back, as an error before the Sync does. The
    /// first error of the reply; `Err` when the outcome is not known.
    async fn end_part(&mut self, fail: bool) -> Result<Option<(String, String)>, String> {
        let Some(shard) = self.part else { return Ok(None) };
        let mut msgs = Vec::new();
        if fail {
            // No portal has this name. A shard that saw the error itself
            // skips the message.
            let mut body = NO_PORTAL.to_vec();
            body.extend_from_slice(&[0, 0, 0, 0, 0]);
            pg::put(&mut msgs, b'E', &body);
        }
        pg::encode_sync(&mut msgs);
        let reply = match self.send_each_replies(&[(shard, msgs)]).await.pop() {
            Some((_, r)) => r,
            None => Err("not sent".to_string()),
        };
        self.part = None;
        self.copy_extended = false;
        let status = match &reply {
            Ok(bytes) => pg::messages(bytes).filter(|(t, _)| *t == b'Z').last().and_then(|(_, z)| pg::body(z).first().copied()),
            Err(_) => None,
        };
        match (reply, status) {
            (Ok(bytes), Some(status)) => {
                match status {
                    b'I' if self.txn.status != b'I' => self.end_txn(),
                    b'I' => {}
                    s => {
                        self.txn.shard.get_or_insert(shard);
                        if !self.txn.shards.contains(&shard) {
                            self.txn.shards.push(shard);
                        }
                        self.txn.status = s;
                    }
                }
                Ok(first_error(&bytes))
            }
            (reply, _) => {
                // Closing the session there rolls back what it had open.
                self.close_vs(shard).await;
                Err(match reply {
                    Err(e) => format!("shard {shard}: {e}"),
                    Ok(_) => format!("shard {shard} did not end the batch"),
                })
            }
        }
    }

    /// Rolls back what no Sync has ended yet. `false`: a transaction block
    /// was lost with it, and the session has to end (said in `out`).
    async fn fail_part(&mut self) -> bool {
        let in_block = self.txn.status != b'I';
        match self.end_part(true).await {
            Err(e) if in_block => {
                pg::error(&mut self.out, "FATAL", "08006", &format!("the failed transaction could not be kept open, and is rolled back: {e}"));
                false
            }
            _ => true,
        }
    }

    /// An error the gateway answered itself fails the client's block, as any
    /// error does. Its shards are told before the next statement.
    fn fail_block(&mut self) {
        if self.txn.status != b'I' {
            self.txn.status = b'E';
            self.txn.refused = true;
        }
    }

    /// Before the statement after one the gateway refused: the block fails on
    /// its shards too, by a statement that cannot succeed. From there on they
    /// answer as PostgreSQL does: every statement is refused, COMMIT rolls
    /// back, and ROLLBACK TO a savepoint revives the block.
    ///
    /// `text` is the statement about to run, when it is a simple query.
    /// `Ok(true)`: it ended the block, and is answered. `Err`: the block is
    /// gone from a shard, and the session has to end.
    async fn settle_refusal(&mut self, text: Option<&str>) -> Result<bool, String> {
        if !std::mem::take(&mut self.txn.refused) || self.txn.status != b'E' {
            return Ok(false);
        }
        let mut shards = self.txn.shards.clone();
        shards.extend(self.txn.shard.filter(|s| !self.txn.shards.contains(s)));
        let ends = text.is_some_and(|t| matches!(local_of(t), Local::End { .. }) && !says_chain(t));
        if ends {
            let work: Vec<(u32, String)> = shards.iter().map(|s| (*s, "ROLLBACK".to_string())).collect();
            for (s, r) in self.quiet_each(&work).await {
                // A shard that did not answer may still hold its part: its
                // session is closed, which rolls it back.
                if r.is_err() {
                    self.close_vs(s).await;
                }
            }
            self.end_txn();
            pg::command_complete(&mut self.out, "ROLLBACK");
            pg::ready(&mut self.out, b'I');
            return Ok(true);
        }
        if shards.is_empty() {
            // Only the BEGIN was said, and no shard has it yet.
            let shard = self.target_known().unwrap_or_else(|| self.core.shared.home(&self.core.map()));
            self.join_txn(&[shard]).await.map_err(|(_, m)| m)?;
            shards.push(shard);
        }
        let work: Vec<(u32, Vec<u8>)> = query_each(&shards.iter().map(|s| (*s, FAIL_BLOCK.to_string())).collect::<Vec<_>>());
        for (s, r) in self.send_each_replies(&work).await {
            let reply = r.map_err(|e| format!("shard {s}: {e}"))?;
            let status = pg::messages(&reply).filter(|(t, _)| *t == b'Z').last().and_then(|(_, z)| pg::body(z).first().copied());
            if status != Some(b'E') {
                return Err(format!("the transaction is no longer open on shard {s}"));
            }
        }
        Ok(false)
    }

    /// Closes this session's virtual session on `shard`.
    async fn close_vs(&mut self, shard: u32) {
        if let Some(vs) = self.drop_vs(shard)
            && let Ok(link) = self.core.link(shard)
        {
            let _ = link.call(&self.core, &Request::CloseSession { session: vs.id }.encode()).await;
        }
    }

    /// [`Self::settle_refusal`] for the serve loop: `None` to go on and run
    /// the statement, else what the loop does instead.
    async fn settled(&mut self, text: Option<&str>) -> Option<Outcome> {
        if !self.txn.refused {
            return None;
        }
        match self.settle_refusal(text).await {
            Ok(false) => None,
            Ok(true) => {
                self.note_ran(&["ROLLBACK"], b'E', true, true);
                self.strings.ask("ROLLBACK", true);
                self.strings_settled(&Outcome::Done { error: false });
                Some(Outcome::Done { error: false })
            }
            Err(e) => {
                pg::error(&mut self.out, "FATAL", "08006", &format!("the failed transaction could not be kept open, and is rolled back: {e}"));
                Some(Outcome::Close)
            }
        }
    }

    /// Serves the session until the client terminates it or the gateway
    /// drains (§4.9 R10: an idle session is closed with `57P01`).
    pub async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        reader: &mut MsgReader,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> io::Result<()> {
        let observer = self.core.shared.hooks.observer.clone();
        if let Some(o) = &observer {
            o.session_opened(&self.client);
        }
        let watch = self.login.route.as_ref().map(|(w, _)| w.clone());
        if let Some(w) = &watch {
            w.opened();
        }

        // However the loop ends, a failed write to the client included, the
        // shards' sessions are closed and the observer is told.
        let result = self.serve_loop(conn, reader, shutdown).await;
        self.hold_busy.borrow_mut().take();
        self.work = None;
        if let Some(w) = &watch {
            if self.route_busy {
                w.transaction(false);
                self.route_busy = false;
            }
            w.closed();
        }
        match &observer {
            // The shards' sessions closed (or reset for the pool): this
            // session's traffic, though no statement's.
            Some(o) => {
                let meter = std::rc::Rc::new(crate::meter::Meter::default());
                crate::meter::scoped(meter.clone(), self.close_all()).await;
                o.shard_traffic(&self.client.database, &meter.traffic(0));
                o.session_closed(&self.client);
            }
            None => self.close_all().await,
        }
        result
    }

    async fn serve_loop<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        reader: &mut MsgReader,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> io::Result<()> {
        let mut batch: Vec<u8> = self.core.buffer();
        reader.logged_in(self.core.shared.cfg.max_message_bytes, &self.core.shared.large);
        let share = self.login.slot.limit().large().clone();
        reader.bounded_by(&share, self.core.shared.cfg.message_stall);
        let mut batch_held = pg::Held::new(&self.core.shared.large).sharing(&share);
        // A simple query that came behind statements no Sync or Flush has
        // ended: it waits until they have run.
        let mut put_back: Option<(u8, usize, Vec<u8>)> = None;
        // What is held for a large message that is not part of a batch.
        let mut message_held: Option<pg::Held> = None;
        let observer = self.core.shared.hooks.observer.clone();
        // When the batch being collected began, for its latency.
        let mut batch_started: Option<std::time::Instant> = None;
        // The route's version, outside `self`: the select below borrows it
        // beside the session.
        let route_rx = self.login.route.as_ref().map(|(_, rx)| rx.clone());
        // This core wakes the session on its route's changes while it lives.
        let _route_relay = self.login.route.as_ref().map(|(w, _)| self.core.watch_route(w));
        self.core.ensure_relays(&shutdown);
        let core = self.core.clone();
        // The firewall's changes, likewise outside `self`.
        #[cfg(feature = "firewall")]
        let mut firewall = self.login.firewall.clone();
        #[cfg(feature = "firewall")]
        let fw_database = self.login.database.clone();
        let result = loop {
            reader.trim();
            if put_back.is_none() {
                drop(message_held.take());
            }
            // The texts the last statement was routed by are not kept; the
            // rows of a COPY that is split still go by them.
            if self.copy_split.is_none() && !self.decisions.is_empty() {
                self.decisions = Vec::new();
            }
            self.take_reports();
            // What the last statement left to keep, or no longer does.
            let kept = self.kept_bytes();
            self.count_kept(kept);
            let idle = self.txn.status == b'I' && batch.is_empty() && self.part.is_none();
            // Whether this session holds its route's data mid-transaction:
            // what a route edit waits for. One comparison when unchanged.
            if let Some((w, _)) = &self.login.route
                && idle == self.route_busy
            {
                self.route_busy = !idle;
                w.transaction(!idle);
            }
            // Back to idle: no longer what a held shard waits for.
            if idle {
                if self.hold_busy.get_mut().take().is_some()
                    && let Some(w) = &self.work
                {
                    w.stop();
                }
            } else if self.work.as_ref().is_some_and(|w| w.is_ended()) {
                // The operator ended what is open, for the shard's restart
                // (`state::Holds::end`): it is rolled back as the session's
                // shard sessions are closed.
                log::info!("database {}: a transaction of role {} is ended for a restart of its shard", self.login.database, self.login.role);
                pg::error(&mut self.out, "FATAL", "57P01", crate::state::ENDED_FOR_RESTART);
                // It may not be reading at all.
                let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.flush(conn)).await;
                break Ok(());
            }
            let listening = self.listener.is_some();
            // What the session watches, checked here (each a load of a
            // version nobody writes until a change), then waited for on this
            // core's `wake` below. Nothing runs on this core between these
            // checks and the wait's registration (no await between them), so
            // a change cannot slip past.
            if idle && (shutdown.has_changed().unwrap_or(false) || self.core.shared.drain.leaves(self.client.session as u64)) {
                pg::error(&mut self.out, "FATAL", "57P01", "terminating connection: the gateway is shutting down");
                let _ = self.flush(conn).await;
                break Ok(());
            }
            if let Some(l) = &self.listener {
                if l.over() {
                    self.login_over = true;
                } else if idle && l.full() {
                    pg::error(&mut self.out, "FATAL", "54000", "too many notifications waited for this session (listener_queue_memory), and some are lost; connect again");
                    // It may not be reading at all.
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.flush(conn)).await;
                    break Ok(());
                }
            }
            // Its database was dropped, or its login no longer stands: ended
            // at once, whatever is open. The name may be another customer's
            // by now, and the next statement would open a session there.
            if self.login_over || self.core.shared.ended.is_over(&self.login.database, self.login.since) {
                self.core.shared.auth.forget(&self.login.database, &self.login.role);
                pg::error(&mut self.out, "FATAL", "57P01", &crate::state::ended_message(&self.login.database));
                let _ = self.flush(conn).await;
                break Ok(());
            }
            // What it held on a shard went with the shard's restart: ended
            // at once, also when idle, and in a transaction (which was on
            // that shard, or can no longer rely on what it had there).
            if self.ended || self.state_lost() {
                self.end_state_lost(conn).await;
                break Ok(());
            }
            // A firewall rule changed and no longer admits this client:
            // ended at once, a transaction included (its shard sessions are
            // closed, not pooled, so it rolls back).
            #[cfg(feature = "firewall")]
            if let Some((rx, ip)) = firewall.as_mut()
                && rx.has_changed().unwrap_or(false)
            {
                rx.borrow_and_update();
                if !crate::firewall::global().allows(&fw_database, *ip) {
                    log::info!("firewall: closed a PostgreSQL session of database {:?} from {}: a rule changed", self.login.database, self.client.address);
                    pg::error(&mut self.out, "FATAL", "28000", &format!("terminating connection: {}", firewall_refusal(&self.login.database)));
                    let _ = self.flush(conn).await;
                    break Ok(());
                }
            }
            // The operator edited this session's route (and only an edit of
            // it changes this): ended once idle, so it reconnects to wherever
            // the route now says.
            if idle && route_rx.as_ref().is_some_and(|rx| rx.has_changed().unwrap_or(false)) {
                pg::error(
                    &mut self.out,
                    "FATAL",
                    "57P01",
                    &format!("terminating connection: the operator is editing database \"{}\"; reconnect", self.login.database),
                );
                let _ = self.flush(conn).await;
                break Ok(());
            }
            // Biased, the client's next message first: one already read (the
            // rest of a pipelined batch) is taken without polling the others.
            let next = if let Some((t, len, m)) = put_back.take() {
                Ok((t, len, m, None))
            } else { tokio::select! {
                biased;
                // A message of a batch goes straight into the batch: it is
                // copied once, and nothing is allocated for it.
                r = reader.next_or_skip(conn) => r.map(|next| match next {
                    pg::Next::Message(t, m) if matches!(t, b'P' | b'B' | b'D' | b'E' | b'C' | b'S' | b'H') => {
                        if self.discard_until_sync {
                            return (t, m.len(), Vec::new(), None);
                        }
                        if batch.is_empty() {
                            batch_started = Some(std::time::Instant::now());
                        }
                        let len = batch.len() + m.len();
                        // Sync and Flush end a batch; they are never what
                        // passes a limit.
                        let refused = if matches!(t, b'S' | b'H') {
                            None
                        } else if len > self.core.shared.cfg.max_batch_bytes {
                            Some(TooLarge::Batch)
                        } else if len > pg::COUNTED && !batch_held.hold(len.next_multiple_of(pg::COUNTED)) {
                            Some(TooLarge::Memory)
                        } else {
                            None
                        };
                        if matches!(t, b'S' | b'H') {
                            pg::put(&mut batch, t, &[]);
                        } else if refused.is_none() {
                            // Not doubled, as growing it would: a large batch
                            // is mostly one value.
                            if len > pg::LARGE_MESSAGE && len > batch.capacity() {
                                batch.reserve_exact(m.len() + 4096);
                            }
                            batch.extend_from_slice(m);
                        }
                        (t, m.len(), Vec::new(), refused)
                    }
                    pg::Next::Message(t, m) => (t, m.len(), m.to_vec(), None),
                    // A large one of a batch: it comes with its memory.
                    pg::Next::Large(t, m, held) if matches!(t, b'P' | b'B' | b'D' | b'E' | b'C' | b'S' | b'H') => {
                        let size = m.len();
                        if self.discard_until_sync {
                            return (t, size, Vec::new(), None);
                        }
                        if batch.is_empty() {
                            batch_started = Some(std::time::Instant::now());
                        }
                        if matches!(t, b'S' | b'H') {
                            pg::put(&mut batch, t, &[]);
                            return (t, size, Vec::new(), None);
                        }
                        if batch.len() + size > self.core.shared.cfg.max_batch_bytes {
                            return (t, size, Vec::new(), Some(TooLarge::Batch));
                        }
                        batch_held.take_over(held);
                        if batch.is_empty() {
                            batch = m;
                            // For the short messages behind it: growing would
                            // double it.
                            batch.reserve_exact(4096);
                        } else {
                            batch.reserve_exact(size + 4096);
                            batch.extend_from_slice(&m);
                        }
                        (t, size, Vec::new(), None)
                    }
                    pg::Next::Large(t, m, held) => {
                        message_held = Some(held);
                        (t, m.len(), m, None)
                    }
                    pg::Next::Refused(t, why) => {
                        let (len, why) = match why {
                            pg::Refused::TooLong(len) => (len, TooLarge::Message(len)),
                            pg::Refused::NoMemory(len) => (len, TooLarge::Memory),
                        };
                        (t, len, Vec::new(), Some(why))
                    }
                }),
                // A notification while the session waits (B4.3).
                note = async {
                    match self.listener.as_ref() {
                        Some(l) => l.next().await,
                        None => std::future::pending().await,
                    }
                }, if idle && listening => {
                    // None: there will be no more, for a reason found above.
                    if let Some(note) = note {
                        crate::notify::message(&mut self.out, &note);
                        self.flush(conn).await?;
                    }
                    continue;
                }
                // Something the session watches changed: checked above.
                _ = core.wake.notified() => continue,
            } };
            let (mut t, msg_len, mut msg, refused) = match next {
                Ok(v) => v,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break Ok(()),
                Err(e) => {
                    pg::error(&mut self.out, "FATAL", "08P01", &e.to_string());
                    let _ = self.flush(conn).await;
                    break Err(e);
                }
            };
            if matches!(t, b'Q' | b'F') && !batch.is_empty() && refused.is_none() {
                // The statements before it are answered first, as if flushed.
                put_back = Some((t, msg_len, std::mem::take(&mut msg)));
                t = b'H';
                pg::put(&mut batch, t, &[]);
            } else {
                self.core.counters.borrow_mut().bytes_in += msg_len as u64;
                self.owed.ask(t);
            }
            self.no_ready = t == b'H' || (t == b'd' && self.copy_extended);
            if self.discard_until_sync {
                if t == b'S' {
                    self.discard_until_sync = false;
                    // What ran before the error rolls back, on its shard.
                    if self.part.is_some() && !Box::pin(self.fail_part()).await {
                        let _ = self.flush(conn).await;
                        break Ok(());
                    }
                    self.settle_key_at_sync(false, true);
                    let status = self.txn.status;
                    pg::ready(&mut self.out, status);
                    self.flush(conn).await?;
                }
                continue;
            }
            // In a COPY, Sync and Flush are ignored, and only its data and its
            // end are expected.
            if self.owed.copying() && !matches!(t, b'd' | b'X') {
                batch.clear();
                if matches!(t, b'S' | b'H') {
                    continue;
                }
                pg::error(&mut self.out, "FATAL", "08P01", &format!("unexpected message type {:?} during COPY from stdin", t as char));
                let _ = self.flush(conn).await;
                break Ok(());
            }
            // Too large: the statement fails, not the connection. Nothing of
            // it reached a shard, and what a Flush sent before it is rolled
            // back at the Sync. A simple query behind statements still to be
            // answered ends the session: they would never be.
            if let Some(why) = refused {
                let (code, message) = why.error(&self.core.shared.cfg);
                let alone = batch.is_empty() && self.part.is_none();
                batch = self.core.buffer();
                batch_held.hold(0);
                batch_started = None;
                match t {
                    b'Q' | b'F' if alone => self.error_ready(code, &message),
                    b'P' | b'B' | b'D' | b'E' | b'C' => {
                        pg::error(&mut self.out, "ERROR", code, &message);
                        self.fail_block();
                        self.discard_until_sync = true;
                    }
                    _ => {
                        pg::error(&mut self.out, "FATAL", code, &message);
                        let _ = self.flush(conn).await;
                        break Ok(());
                    }
                }
                self.flush(conn).await?;
                continue;
            }
            // A Flush with nothing before it: every answer has been sent.
            if t == b'H' && batch.len() <= 5 {
                batch.clear();
                continue;
            }
            // A simple query ends what a Flush left open, as a Sync does.
            if matches!(t, b'Q' | b'F') && self.part.is_some() {
                let failed = match Box::pin(self.end_part(t == b'F')).await {
                    Ok(e) => e.filter(|_| t == b'Q'),
                    Err(e) => Some(("08007".to_string(), format!("the outcome of the statements before this one is unknown: {e}"))),
                };
                if let Some((code, message)) = failed {
                    self.settle_key_at_sync(false, true);
                    self.error_ready(&code, &message);
                    self.flush(conn).await?;
                    continue;
                }
            }
            if matches!(t, b'Q' | b'F') {
                self.settle_key_at_sync(t == b'Q', true);
            }
            // The gateway failed the block: its shards hear of it first.
            if self.txn.refused && matches!(t, b'Q' | b'S' | b'H') {
                let text = if t == b'Q' { pg::parse_query(&msg) } else { None };
                if let Some(outcome) = self.settled(text).await {
                    self.flush(conn).await?;
                    if let Outcome::Close = outcome {
                        break Ok(());
                    }
                    continue;
                }
            }
            let flow = match t {
                b'Q' => {
                    // The database's statement cap (limits.rs): held to the
                    // statement's end, dropped on every way out.
                    let _turn = match self.turn().await {
                        Ok(t) => t,
                        Err(refused) => {
                            self.error_ready(crate::limits::Refused::SQLSTATE, &refused.message(&self.login.database));
                            self.flush(conn).await?;
                            continue;
                        }
                    };
                    self.core.counters.borrow_mut().statements += 1;
                    let r = match &observer {
                        None => {
                            let r = self.query(conn, &msg).await;
                            self.flush(conn).await?;
                            r
                        }
                        Some(o) => {
                            let start = (std::time::Instant::now(), self.out_total);
                            self.stmt_error = None;
                            let meter = self.fresh_meter();
                            let r = crate::meter::scoped(meter.clone(), self.query(conn, &msg)).await;
                            self.flush(conn).await?;
                            o.statement(&self.client, &self.statement_stats(start, msg.len() as u64, &meter));
                            r
                        }
                    };
                    r?
                }
                b'P' | b'B' | b'D' | b'E' | b'C' => Outcome::Done { error: false },
                b'S' | b'H' => {
                    let _turn = match self.turn().await {
                        Ok(t) => t,
                        Err(refused) => {
                            // The whole batch is refused, before any of it
                            // ran: as an error in an extended batch, the
                            // rest up to Sync is discarded.
                            batch.clear();
                            batch_held.hold(0);
                            batch_started = None;
                            let message = refused.message(&self.login.database);
                            if t == b'S' {
                                self.settle_key_at_sync(false, true);
                                self.error_ready(crate::limits::Refused::SQLSTATE, &message);
                            } else {
                                pg::error(&mut self.out, "ERROR", crate::limits::Refused::SQLSTATE, &message);
                                self.discard_until_sync = true;
                            }
                            self.flush(conn).await?;
                            continue;
                        }
                    };
                    self.core.counters.borrow_mut().statements += 1;
                    let mut b = std::mem::take(&mut batch);
                    let r = match &observer {
                        None => {
                            let r = self.batch(conn, &mut b, t == b'S').await;
                            self.flush(conn).await?;
                            r
                        }
                        Some(o) => {
                            let start = (batch_started.take().unwrap_or_else(std::time::Instant::now), self.out_total);
                            self.stmt_error = None;
                            let meter = self.fresh_meter();
                            let r = crate::meter::scoped(meter.clone(), self.batch(conn, &mut b, t == b'S')).await;
                            self.flush(conn).await?;
                            o.statement(&self.client, &self.statement_stats(start, b.len() as u64, &meter));
                            r
                        }
                    };
                    // A large one is freed, not kept for the next batch.
                    if b.capacity() > 256 << 10 {
                        drop(b);
                        batch = self.core.buffer();
                    } else {
                        batch = b;
                        batch.clear();
                    }
                    batch_held.hold(0);
                    r?
                }
                // The end of a COPY an Execute started is answered with what
                // follows it, up to the Sync.
                b'c' | b'f' if self.copy_extended && self.copy_shard.is_some() => {
                    self.copy_shard = None;
                    batch_started = Some(std::time::Instant::now());
                    batch.extend_from_slice(&msg);
                    Outcome::Done { error: false }
                }
                b'd' | b'c' | b'f' => {
                    // COPY data: the COPY statement's, after its Query.
                    let r = match &observer {
                        None => self.copy_data(conn, t, &msg).await,
                        Some(o) => {
                            let meter = std::rc::Rc::new(crate::meter::Meter::default());
                            let r = crate::meter::scoped(meter.clone(), self.copy_data(conn, t, &msg)).await;
                            o.shard_traffic(&self.client.database, &meter.traffic(0));
                            r
                        }
                    };
                    self.flush(conn).await?;
                    r?
                }
                b'X' => break Ok(()),
                b'F' => {
                    self.error_ready("0A000", "the function-call protocol is not supported through the gateway");
                    self.flush(conn).await?;
                    Outcome::Done { error: true }
                }
                other => {
                    pg::error(&mut self.out, "FATAL", "08P01", &format!("unexpected message type {:?}", other as char));
                    let _ = self.flush(conn).await;
                    break Ok(());
                }
            };
            if let Outcome::Close = flow {
                break Ok(());
            }
            if self.ended {
                self.end_state_lost(conn).await;
                break Ok(());
            }
            // A retry that found no loop to take it: answered, never left
            // for the client to wait on.
            if let Outcome::Retry = flow {
                self.error_ready("57P03", "the statement was refused while the cluster's map changes; try again");
                self.flush(conn).await?;
            }
            // Each of these is answered whole by now. One that is not would
            // leave the client waiting, or taking the next answer for it.
            if matches!(t, b'Q' | b'S' | b'H' | b'F') && !self.owed.settled() {
                self.out_of_step("a request was left without its answer");
                let _ = self.flush(conn).await;
                break Ok(());
            }
            if self.core.shared.draining.load(std::sync::atomic::Ordering::Relaxed) && self.txn.status == b'I' && batch.is_empty() && self.part.is_none() {
                pg::error(&mut self.out, "FATAL", "57P01", "terminating connection: the gateway is shutting down");
                let _ = self.flush(conn).await;
                break Ok(());
            }
        };
        self.core.give_back(batch);
        result
    }

    /// A zeroed meter for the next statement: the session's own, unless a
    /// task the last statement started still holds it (then a new one).
    fn fresh_meter(&mut self) -> std::rc::Rc<crate::meter::Meter> {
        match std::rc::Rc::get_mut(&mut self.meter) {
            Some(m) => *m = crate::meter::Meter::default(),
            None => self.meter = std::rc::Rc::default(),
        }
        self.meter.clone()
    }

    /// One observed statement's measures: from `start` (when it began, and
    /// the bytes written to the client by then), `bytes_in` read, `meter`.
    fn statement_stats(&self, start: (std::time::Instant, u64), bytes_in: u64, meter: &crate::meter::Meter) -> crate::hooks::StatementStats {
        crate::hooks::StatementStats {
            latency_us: start.0.elapsed().as_micros() as u64,
            sqlstate: self.stmt_error.clone(),
            client_bytes_in: bytes_in,
            client_bytes_out: self.out_total - start.1,
            shard_calls: meter.calls.get(),
            shard_bytes_out_plain: meter.out_plain.get(),
            shard_bytes_out_wire: meter.out_wire.get(),
            shard_bytes_in_plain: meter.in_plain.get(),
            shard_bytes_in_wire: meter.in_wire.get(),
        }
    }

    /// Closes every virtual session (best effort: a shard also closes a
    /// session whose connection is lost).
    ///
    /// With `session_pool` set, a session that is between statements and
    /// outside a transaction is reset and kept for the next client instead;
    /// the shard refuses the reset of one that is not, and it is closed.
    pub(crate) async fn close_all(&mut self) {
        // A session whose route was edited is not pooled: its database may
        // be about to move or go.
        let route_kept = self.login.route.as_ref().is_none_or(|(_, rx)| !rx.has_changed().unwrap_or(true));
        // Nor one whose login no longer stands, or whose database was
        // dropped (`Core::keep_idle` looks at that).
        let pool = self.core.shared.cfg.session_pool > 0
            && route_kept
            && !self.login_over
            && !self.unsound
            && self.part.is_none()
            && self.txn.status == b'I'
            && self.copy_shard.is_none()
            && self.copy_split.is_none();
        let all: Vec<(u32, VSession)> = self.vs.drain().collect();
        for (shard, vs) in all {
            let Ok(link) = self.core.link(shard) else { continue };
            if pool
                && vs.connection == link.connection.get()
                && matches!(link.call(&self.core, &Request::ResetSession { session: vs.id }.encode()).await, Ok(Response::Done))
                && self.core.keep_idle(self.session_key(shard), vs.id, vs.connection, vs.backend_key, self.login.route.clone(), self.login.since)
            {
                continue;
            }
            let _ = link.call(&self.core, &Request::CloseSession { session: vs.id }.encode()).await;
        }
    }

    /// What a session on `shard` is opened with (`core::SessionKey`).
    fn session_key(&self, shard: u32) -> crate::core::SessionKey {
        crate::core::SessionKey {
            shard,
            database: self.login.database.clone(),
            role: self.login.role.clone(),
            pinned: self.login.pinned.is_some(),
            params: self.login.params.clone(),
            epoch: self.login.epoch,
        }
    }

    /// The shard whose keys the login was proven against: the one that can
    /// tell whether they are still the role's.
    fn login_shard(&self) -> u32 {
        self.login.pinned.unwrap_or_else(|| self.core.shared.home(&self.core.map()))
    }

    // ------------------------------------------------------------ simple

    /// A simple Query, and what it did to the gateway's own settings.
    async fn query<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8]) -> io::Result<Outcome> {
        let was = self.txn.status;
        if was == b'I' && self.part.is_none() {
            self.look_again();
        }
        let text = pg::parse_query(msg);
        let outcome = match self.unread_escape(text) {
            Ok(()) => {
                if let Some(text) = text {
                    self.strings.ask(text, was == b'E');
                }
                self.run_query(conn, msg).await?
            }
            Err((code, message)) => {
                self.error_ready(code, &message);
                Outcome::Done { error: true }
            }
        };
        if let Some(text) = text {
            self.note_ran(&[text], was, matches!(outcome, Outcome::Done { error: false }), true);
        }
        self.strings_settled(&outcome);
        Ok(outcome)
    }

    async fn run_query<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8]) -> io::Result<Outcome> {
        let Some(text) = pg::parse_query(msg) else {
            self.error_ready("08P01", "malformed Query message");
            return Ok(Outcome::Done { error: true });
        };
        // A statement an observer answers itself (`SHOW CLIENT STATS`): the
        // operator's, never a session locked to its shard (a customer's,
        // whatever its role is called).
        if let Some(o) = self.core.shared.hooks.observer.clone().filter(|_| self.login.pinned.is_none()) {
            let client = self.client.clone();
            if let Some(answer) = o.answer(&client, text) {
                match answer.await {
                    Ok((columns, rows)) => {
                        let names: Vec<&str> = columns.iter().map(String::as_str).collect();
                        pg::row_description(&mut self.out, &names);
                        for row in &rows {
                            let cells: Vec<Option<&str>> = row.iter().map(|c| c.as_deref()).collect();
                            pg::data_row(&mut self.out, &cells);
                        }
                        pg::command_complete(&mut self.out, &format!("SHOW {}", rows.len()));
                        let status = self.txn.status;
                        pg::ready(&mut self.out, status);
                        return Ok(Outcome::Done { error: false });
                    }
                    Err(e) => {
                        let (code, msg) = match e.split_once(": ") {
                            Some((c, m)) if c.len() == 5 => (c.to_string(), m.to_string()),
                            _ => ("XX000".to_string(), e),
                        };
                        self.error_ready(&code, &msg);
                        return Ok(Outcome::Done { error: true });
                    }
                }
            }
        }
        // A SHOW about tables and storage, answered for every shard.
        if let Some(outcome) = self.cluster_show(conn, text).await? {
            return Ok(outcome);
        }
        // The rebalance statements (the studio's Shards tab).
        if let Some(outcome) = self.rebalance_stmt(conn, text).await? {
            return Ok(outcome);
        }
        // Roles and privileges: on every shard, the home shard first.
        if let Some(outcome) = self.role_stmt(conn, text).await? {
            return Ok(outcome);
        }
        if let Some(outcome) = self.answer_own_setting(text) {
            return Ok(outcome);
        }
        match local_of(text) {
            Local::ShowGateway if self.login.pinned.is_some() => {
                self.error_ready("42501", "SHOW GATEWAY is the operator's: this role is locked to its shard");
                return Ok(Outcome::Done { error: true });
            }
            Local::ShowGateway => {
                let rows = crate::admin::show_gateway(&self.core.shared);
                pg::row_description(&mut self.out, &["name", "value"]);
                for (k, v) in &rows {
                    pg::data_row(&mut self.out, &[Some(k), Some(v)]);
                }
                pg::command_complete(&mut self.out, &format!("SHOW {}", rows.len()));
                pg::ready(&mut self.out, self.txn.status);
                return Ok(Outcome::Done { error: false });
            }
            Local::Begin if self.txn.status == b'I' && self.target_known().is_none() => {
                if let Err((code, message)) = self.defer_begin(msg) {
                    self.error_ready(code, &message);
                    return Ok(Outcome::Done { error: true });
                }
                pg::command_complete(&mut self.out, "BEGIN");
                pg::ready(&mut self.out, b'T');
                return Ok(Outcome::Done { error: false });
            }
            Local::End { commit } if self.txn.status != b'I' && self.txn.shard.is_none() => {
                let tag = if commit && self.txn.status == b'T' { "COMMIT" } else { "ROLLBACK" };
                self.end_txn();
                pg::command_complete(&mut self.out, tag);
                pg::ready(&mut self.out, b'I');
                return Ok(Outcome::Done { error: false });
            }
            Local::End { commit } if self.core.shared.cfg.two_phase && self.txn.shards.len() > 1 => {
                return Ok(self.end_two_phase(commit && self.txn.status == b'T').await);
            }
            Local::End { .. } if self.core.shared.cfg.two_phase && self.txn.shards.len() == 1 => {
                let shard = self.txn.shards[0];
                return self.run_on(conn, shard, msg, Vec::new(), None).await;
            }
            Local::SetLocal if self.txn.status == b'T' && self.txn.shard.is_none() => {
                if let Err((code, message)) = self.room_to_keep(2 * msg.len()) {
                    self.error_ready(code, &message);
                    return Ok(Outcome::Done { error: true });
                }
                self.txn.pending.extend_from_slice(msg);
                self.txn.pending_queries += 1;
                self.txn.opening.extend_from_slice(msg);
                self.txn.opening_queries += 1;
                pg::command_complete(&mut self.out, "SET");
                pg::ready(&mut self.out, b'T');
                return Ok(Outcome::Done { error: false });
            }
            Local::Discard if self.txn.status == b'I' && self.listener.is_some() => {
                // DISCARD ALL is UNLISTEN * too.
                self.listener = None;
                return self.everywhere(conn, msg, text, true).await;
            }
            Local::SessionSet | Local::Discard if self.txn.status == b'I' => {
                return self.everywhere(conn, msg, text, matches!(local_of(text), Local::Discard)).await;
            }
            Local::Refused(what) => {
                self.error_ready("0A000", &format!("{what} is not supported through the gateway; connect to a shard directly"));
                return Ok(Outcome::Done { error: true });
            }
            Local::Listen(channel) => {
                let database = self.login.database.clone();
                let who = self.login.epoch.map(|epoch| crate::notify::Who { role: self.login.role.clone(), shard: self.login_shard(), epoch });
                if let Err((code, message)) = self.room_to_keep(crate::notify::channel_cost(&channel)) {
                    self.error_ready(code, &message);
                    return Ok(Outcome::Done { error: true });
                }
                let core = self.core.clone();
                let waiting = pg::Held::new(&core.shared.large).sharing(self.login.slot.limit().kept()).lasting();
                let new = self
                    .listener
                    .get_or_insert_with(|| crate::notify::Listener::new(&database, who).bounded(core.shared.cfg.listener_queue_memory, waiting))
                    .listen(&channel);
                // In force before it is answered: what is sent from then on
                // is delivered.
                let own = self.login_shard();
                if new && let Err((code, message)) = Box::pin(crate::notify::in_force(&self.core, &database, own)).await {
                    if let Some(l) = self.listener.as_mut() {
                        l.unlisten(&channel);
                    }
                    self.error_ready(&code, &message);
                    return Ok(Outcome::Done { error: true });
                }
                pg::command_complete(&mut self.out, "LISTEN");
                let status = self.txn.status;
                pg::ready(&mut self.out, status);
                return Ok(Outcome::Done { error: false });
            }
            Local::Unlisten(channel) => {
                if let Some(l) = self.listener.as_mut() {
                    match channel {
                        Some(c) => l.unlisten(&c),
                        None => l.unlisten_all(),
                    }
                }
                pg::command_complete(&mut self.out, "UNLISTEN");
                let status = self.txn.status;
                pg::ready(&mut self.out, status);
                return Ok(Outcome::Done { error: false });
            }
            _ => {}
        }
        let outcome = self.route_simple(conn, msg, text).await?;
        if matches!(outcome, Outcome::Done { error: false })
            && let Some(name) = deallocated(text)
        {
            self.deallocate(name, self.last_shard);
        }
        Ok(outcome)
    }

    /// Records a `BEGIN`: the first routed statement opens the block on its
    /// shard (B1a.7). `msg` is the simple query.
    pub(crate) fn defer_begin(&mut self, msg: &[u8]) -> Result<(), (&'static str, String)> {
        self.room_to_keep(2 * msg.len())?;
        self.txn.pending.clear();
        self.txn.pending.extend_from_slice(msg);
        self.txn.pending_queries = 1;
        self.txn.opening.clear();
        self.txn.opening.extend_from_slice(msg);
        self.txn.opening_queries = 1;
        // Under two-phase commit every part carries the transaction's one id,
        // so the deadlock detector can follow a cycle of waits across shards
        // (B4.2).
        if self.core.shared.cfg.two_phase {
            let q = simple_query(&format!("SET LOCAL rdb.global_txn = '{}'", self.tag_txn()));
            self.txn.pending.extend_from_slice(&q);
            self.txn.pending_queries += 1;
            self.txn.opening.extend_from_slice(&q);
            self.txn.opening_queries += 1;
        }
        self.txn.status = b'T';
        Ok(())
    }

    pub(crate) fn show_one(&mut self, name: &str, v: &str) {
        pg::row_description(&mut self.out, &[name]);
        pg::data_row(&mut self.out, &[Some(v)]);
        pg::command_complete(&mut self.out, "SHOW");
        pg::ready(&mut self.out, self.txn.status);
    }

    pub(crate) fn end_txn(&mut self) {
        self.txn.status = b'I';
        self.txn.shard = None;
        self.txn.pending.clear();
        self.txn.pending_queries = 0;
        self.txn.shards.clear();
        self.txn.opening.clear();
        self.txn.opening_queries = 0;
        self.txn.refused = false;
        self.settling = false;
        self.local_key = None;
        self.untag_txn();
    }

    /// A new global id for the transaction now opening, which is counted
    /// as open under one until [`Self::end_txn`] (or the session's end).
    pub(crate) fn tag_txn(&mut self) -> String {
        if !self.txn.tagged {
            self.txn.tagged = true;
            self.core.shared.tagged_txns.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        next_global_txn(&self.core.shared.cfg.gateway_name)
    }

    fn untag_txn(&mut self) {
        if self.txn.tagged {
            self.txn.tagged = false;
            self.core.shared.tagged_txns.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }

    /// The shard a statement goes to without looking at it: pinned, the
    /// transaction's, an explicit key's, the only one with the database
    /// (`alone`), or the configured fixed shard.
    pub(crate) fn target_known(&self) -> Option<u32> {
        if let Some(p) = self.login.pinned {
            return Some(p);
        }
        // A transaction's statements route on their own; without two-phase
        // commit, `within_block` then keeps its writes on its first shard.
        let map = self.core.map();
        if let Some(k) = self.local_key.as_ref().or(self.route_key.as_ref()) {
            return Some(map.shard_of_block(k.block()));
        }
        self.alone.or(self.core.shared.cfg.fixed_shard)
    }

    /// A session-level SET (or DISCARD ALL): run on the home shard and on
    /// every open virtual session, recorded for those that open later.
    ///
    /// A refusal before effect goes round again, as a routed statement's
    /// does: a shard that restarted has none of the session it was sent on.
    /// A `DISCARD ALL` whose shard session is gone is done: there is nothing
    /// left to discard, and drivers send it ahead of the next client's first
    /// statement, which it must not fail.
    async fn everywhere<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8], text: &str, discard: bool) -> io::Result<Outcome> {
        let name = if discard { String::new() } else { setting_name(text) };
        if !discard && let Err((code, message)) = self.room_to_keep(Settings::cost(&name, msg)) {
            self.error_ready(code, &message);
            return Ok(Outcome::Done { error: true });
        }
        // `DISCARD ALL`; `RESET ALL` changes settings alone, and is run.
        let all = discard && begins_with_word(text, &["discard"]);
        let retries = self.core.shared.cfg.retries;
        let mut attempt = 0;
        let (first, outcome) = loop {
            self.core.refresh_if_stale().await;
            let map = self.core.map();
            let first = self.login.pinned.or(self.core.shared.cfg.fixed_shard).unwrap_or_else(|| self.core.shared.home(&map));
            let (start, sent) = (self.out.len(), self.out_total);
            let outcome = if all && !self.lives_on(first) { None } else { Some(self.run_on(conn, first, msg, Vec::new(), None).await?) };
            match outcome {
                Some(Outcome::Done { error: false }) => break (first, Outcome::Done { error: false }),
                Some(Outcome::Close) => break (first, Outcome::Close),
                // The session went before the statement, or with it.
                None | Some(_) if all && !self.login_over && self.out_total == sent && !self.lives_on(first) => {
                    self.out.truncate(start);
                    self.drop_vs(first);
                    self.discarded();
                    pg::command_complete(&mut self.out, "DISCARD ALL");
                    pg::ready(&mut self.out, b'I');
                    break (first, Outcome::Done { error: false });
                }
                Some(Outcome::Retry) if attempt < retries => {
                    attempt += 1;
                    self.core.counters.borrow_mut().retries += 1;
                }
                Some(Outcome::Retry) | None => {
                    self.error_ready("57P03", "the statement was refused too many times while its shard restarts or the cluster's map changes, and changed nothing; try again");
                    break (first, Outcome::Done { error: true });
                }
                Some(outcome) => break (first, outcome),
            }
        };
        let failed = matches!(outcome, Outcome::Done { error: true });
        if !failed && matches!(outcome, Outcome::Done { .. }) {
            if all {
                self.discarded();
            } else if discard {
                // RESET ALL leaves the prepared statements, and the role.
                self.session_sets.forget(|n| !says_setting(n, "role"));
            } else {
                self.session_sets.put(name, msg);
            }
            let others: Vec<u32> = self.vs.keys().copied().filter(|&s| s != first).collect();
            for s in others {
                // Gone with its connection: the next one opens with the replay.
                if !self.lives_on(s) {
                    self.drop_vs(s);
                    continue;
                }
                if let Err(e) = self.send_discarding(s, msg).await {
                    log::warn!("a session SET did not reach shard {s}: {e}");
                    // Its virtual session no longer matches the client's:
                    // close it, and the next one opens with the replay.
                    if let Some(vs) = self.vs.remove(&s)
                        && let Ok(link) = self.core.link(s)
                    {
                        let _ = link.call(&self.core, &Request::CloseSession { session: vs.id }.encode()).await;
                    }
                }
            }
        }
        Ok(outcome)
    }

    async fn route_simple<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, msg: &[u8], text: &str) -> io::Result<Outcome> {
        let retries = self.core.shared.cfg.retries;
        // A COPY into a reference table routes as the home shard's (its
        // statement names no key) but its rows belong on every shard. A login
        // locked to its shard has no such table: it is not even read for it.
        self.schema_rounds = 0;
        if let Some(outcome) = self.name_no_more().await {
            return Ok(outcome);
        }
        if self.login.pinned.is_none() && begins_with_word(past_comments(text), &["copy"]) {
            while let Some(outcome) = self.copy_split_start(conn, text).await? {
                match self.schema_round().await {
                    Some(None) => continue,
                    Some(Some(answered)) => return Ok(answered),
                    None => return Ok(outcome),
                }
            }
        }
        if let Err((code, m)) = self.open_clock_block().await {
            self.error_ready(&code, &m);
            return Ok(Outcome::Done { error: true });
        }
        if self.part.is_none() {
            self.ask_before(text).await;
        }
        self.stale_retried = false;
        let mut attempt = 0;
        loop {
            self.core.refresh_if_stale().await;
            let map = self.core.map();
            self.decisions.clear();
            let (target, tkey) = self.decide_simple(&map, text).await;
            let outcome = match target {
                Target::Refuse { sqlstate, message } => {
                    // A schema change that no other shard could miss.
                    if sqlstate == "0A000" && self.part.is_none() && crate::alone::changes(text) && Box::pin(self.ask_alone()).await {
                        continue;
                    }
                    let mut ran = None;
                    if sqlstate == "0A000" {
                        // Refused by a template, which may be of a schema
                        // the home shard has left behind.
                        let home = self.core.shared.home(&map);
                        if !self.schema_ready(&[home]).await {
                            ran = Some(Outcome::Retry);
                        }
                        // A multi-row INSERT is split by the shard each row
                        // goes to; so is a COPY's every row.
                        if ran.is_none() {
                            ran = self.split_insert(conn, msg, text).await?;
                        }
                        if ran.is_none() {
                            ran = self.copy_split_start(conn, text).await?;
                        }
                    }
                    match ran {
                        Some(outcome) => outcome,
                        None => {
                            if sqlstate == "0A000" {
                                self.core.counters.borrow_mut().refused_no_key += 1;
                            }
                            self.error_ready(sqlstate, &message);
                            return Ok(Outcome::Done { error: true });
                        }
                    }
                }
                // Through the retry loop below, as a routed statement: a part
                // refused before effect (a moving range, a shard a map epoch
                // behind) comes back as Retry, which must never reach the
                // client unanswered.
                Target::FanOut { merge, writes } => self.fan_out(conn, msg, merge, writes).await?,
                Target::Gather { tables } => self.gather_run(conn, text, &tables).await?,
                Target::Broadcast { small, merge, gather } => self.broadcast_run(conn, text, &small, merge, &gather, None).await?,
                Target::Shard(s) => {
                    self.core.counters.borrow_mut().routed += 1;
                    self.run_on(conn, s, msg, Vec::new(), tkey.as_ref().map(|t| (Source::Shape, &**t))).await?
                }
            };
            match self.schema_round().await {
                Some(None) => continue,
                Some(Some(answered)) => return Ok(answered),
                None => {}
            }
            match outcome {
                Outcome::Retry if attempt < retries => {
                    attempt += 1;
                    self.core.counters.borrow_mut().retries += 1;
                    continue;
                }
                Outcome::Retry => {
                    self.error_ready("57P03", "the statement was refused for a moving range too many times; try again");
                    return Ok(Outcome::Done { error: true });
                }
                o => return Ok(o),
            }
        }
    }

    /// The target of a simple query, and the template text it was decided
    /// by (for refutation).
    pub(crate) async fn decide_simple(&mut self, map: &ShardMap, text: &str) -> (Target, Option<Rc<str>>) {
        if self.goes_alone() && crate::alone::of_the_server(text) {
            return (needs_key(), None);
        }
        if let Some(s) = self.target_known() {
            return (Target::Shard(s), None);
        }
        let home = self.core.shared.home(map);
        let (shape, slots) = match rasterizeddb_router::literals::shape(text) {
            Some(sh) => (sh.text, sh.slots),
            None => (text.to_string(), Vec::new()),
        };
        let shape: Rc<str> = shape.into();
        let template = match route::template(&self.core, &self.login.database, &self.schema, Source::Shape, &shape, home).await {
            Ok(r) => {
                self.decided_by(Source::Shape, shape.clone(), r.clone());
                r.template.clone()
            }
            Err(e) => {
                return (
                    Target::Refuse { sqlstate: "08006", message: format!("the statement could not be classified: {e}") },
                    None,
                );
            }
        };
        let target = self.within_block_target(self.decided(map, template, &slots, home), text);
        (target, Some(shape))
    }

    /// Without two-phase commit a block runs on its first shard. A plain
    /// read whose key or tables are elsewhere runs there, outside the block,
    /// as READ COMMITTED allows (sharding.md §3.2): a table that lives only
    /// on the home shard read on the block's shard would read as empty. A
    /// statement that names no table (SAVEPOINT, `SELECT 1`) stays with the
    /// block; a write or a locking read reaching another shard is refused.
    fn within_block(&self, shard: u32, text: &str) -> Result<u32, (&'static str, String)> {
        if self.txn.status == b'I' || self.core.shared.cfg.two_phase || self.login.pinned.is_some() {
            return Ok(shard);
        }
        let Some(own) = self.txn.shard else { return Ok(shard) };
        // A failed block's shard refuses whatever comes (25P02).
        if shard == own || self.txn.status == b'E' || !names_a_table(text) {
            return Ok(own);
        }
        // (What a string holds may be run too, and a write is not to run
        // outside the block unseen.)
        if reads_alone(|| crate::split::words_in_quotes_too(text)) {
            return Ok(shard);
        }
        Err((
            "0A000",
            format!(
                "this transaction writes on shard {own}, and this statement writes (or locks rows) on shard {shard}: a transaction over two shards needs the gateway's two_phase = on"
            ),
        ))
    }

    fn within_block_target(&self, target: Target, text: &str) -> Target {
        match target {
            Target::Shard(s) => match self.within_block(s, text) {
                Ok(s) => Target::Shard(s),
                Err((sqlstate, message)) => Target::Refuse { sqlstate, message },
            },
            other => other,
        }
    }

    /// The target a template gives, before the block's rule.
    fn decided(&self, map: &ShardMap, template: RouteTemplate, slots: &[rasterizeddb_router::literals::Literal], home: u32) -> Target {
        match template {
            RouteTemplate::Slot { index, family } => match slots.get(index as usize).and_then(|l| route::literal_block(l, family)) {
                Some(b) => Target::Shard(map.shard_of_block(b)),
                None => needs_key(),
            },
            RouteTemplate::Param { .. } => needs_key(),
            RouteTemplate::Fixed { block } => Target::Shard(map.shard_of_block(block)),
            RouteTemplate::Home => Target::Shard(home),
            RouteTemplate::FanOut { merge, writes } => self.unrouted_target(merge, writes),
            RouteTemplate::NeedsKey => needs_key(),
            RouteTemplate::Gather { tables } => {
                if self.core.shared.cfg.gather && self.login.pinned.is_none() {
                    Target::Gather { tables }
                } else {
                    needs_key()
                }
            }
            // Inside a block the gather keeps what the block can see; outside
            // one the small tables are copied to the shards.
            RouteTemplate::Broadcast { small, merge, gather } => {
                if !self.core.shared.cfg.gather || self.login.pinned.is_some() {
                    needs_key()
                } else if self.txn.status == b'I' && self.core.shared.cfg.broadcast_max_bytes > 0 {
                    Target::Broadcast { small, merge, gather }
                } else {
                    Target::Gather { tables: gather }
                }
            }
        }
    }

    /// B1b: a statement whose shape can fan out, decided by `unrouted`.
    fn unrouted_target(&self, merge: Merge, writes: bool) -> Target {
        if !cfg!(feature = "fanout") {
            return needs_key();
        }
        if self.login.pinned.is_some() {
            return needs_key();
        }
        let two_phase = self.core.shared.cfg.two_phase;
        // Inside a transaction a fan-out joins every shard to it, which only
        // two-phase commit can end; an aggregate the home shard coordinates
        // joins only the home shard (`fan_out` refuses it once the
        // transaction ran elsewhere).
        if self.txn.status != b'I' && !two_phase && merge != Merge::Coordinator {
            return Target::Refuse {
                sqlstate: "0A000",
                message: "a statement without a route key cannot fan out inside a transaction block unless the gateway runs two_phase = on".into(),
            };
        }
        // A reference table's write is atomic under two-phase commit
        // (B5.1), so it needs no each_shard opt-in; nor does a sharded
        // table's, which changes every shard's rows or none there, once
        // fan-out is allowed at all.
        if writes && two_phase && (merge == Merge::Any || matches!(self.unrouted, Unrouted::FanOut)) {
            return Target::FanOut { merge, writes: true };
        }
        if writes {
            return match self.unrouted_writes {
                UnroutedWrites::EachShard => Target::FanOut { merge, writes: true },
                UnroutedWrites::Refuse => needs_key(),
            };
        }
        match self.unrouted {
            Unrouted::FanOut => Target::FanOut { merge, writes: false },
            Unrouted::Refuse => needs_key(),
        }
    }

    // ------------------------------------------------------------ shards

    /// Opens the session of a login pinned to `shard` before the client is
    /// told that it is logged in, so that what the shard refuses it for (its
    /// database's or its role's number of connections) is the login's answer,
    /// as at the shard's own port, and not that of its first statement:
    /// SQLSTATE and message. A shard that is away, or held for its restart,
    /// refuses nobody: the first statement opens the session then.
    pub(crate) async fn open_at_login(&mut self, shard: u32) -> Option<(String, String)> {
        let link = self.core.link(shard).ok().filter(|l| l.is_up())?;
        if self.core.shared.holds.until(Some(shard)).is_some() {
            return None;
        }
        let began = tokio::time::Instant::now();
        self.at_login = true;
        let opened = self.ensure_vs(shard).await;
        self.at_login = false;
        let refused = match opened {
            // One the gateway kept has no place of its database's until its
            // next client is there, which is now: a reservation of nothing.
            Ok(session) if self.core.shared.cfg.session_pool > 0 => {
                let ask = Request::Reserve { session, bytes: 0 }.encode();
                match tokio::time::timeout(crate::login_keys::ANSWERED_IN, link.call_now(&self.core, &ask)).await {
                    Ok(Ok(Response::Refused(r))) => Some((r.sqlstate_str().to_string(), r.message)),
                    Ok(_) => None,
                    Err(_) => Some(("08006".to_string(), unanswered(shard))),
                }
            }
            Ok(_) => None,
            Err(e) => Some(e),
        };
        // One that is there and did not answer in time would not answer the
        // first statement either.
        let mute = began.elapsed() >= crate::login_keys::ANSWERED_IN;
        refused.filter(|(code, _)| crate::login_keys::is_refusal(code) || (mute && code == "08006"))
    }

    /// `ask`, the OpenSession of `session` for a client that waits for its
    /// login: within a bound, past which a session that is opened all the
    /// same is closed.
    async fn open_in_time(&self, link: &Rc<crate::core::Link>, ask: Vec<u8>, session: u64) -> Result<Response, CallError> {
        let (tell, told) = tokio::sync::oneshot::channel();
        let (link, core, shard) = (link.clone(), self.core.clone(), link.shard);
        tokio::task::spawn_local(crate::meter::carry(async move {
            let answer = link.call_now(&core, &ask).await;
            if let Err(Ok(Response::SessionOpened { .. })) = tell.send(answer) {
                let _ = link.call_now(&core, &Request::CloseSession { session }.encode()).await;
            }
        }));
        match tokio::time::timeout(crate::login_keys::ANSWERED_IN, told).await {
            Ok(Ok(answer)) => answer,
            _ => Err(CallError::Down(unanswered(shard))),
        }
    }

    /// What the customer has of the link to `shard`; `None` where the
    /// gateway's owner is the only one.
    fn link_share(&mut self, shard: u32) -> Option<std::sync::Arc<crate::limits::LinkShare>> {
        if self.login.pinned != Some(shard) || self.core.shared.cfg.user_routing == crate::config::UserRoutingMode::Off {
            return None;
        }
        if self.link_share.is_none() {
            self.link_share = Some(self.core.link_shares.of(shard, &self.login.database, self.core.shared.cfg.max_in_flight));
        }
        self.link_share.clone()
    }

    /// The virtual session on `shard`, opened (and the session SETs
    /// replayed) on first use.
    pub(crate) async fn ensure_vs(&mut self, shard: u32) -> Result<u64, (String, String)> {
        // No statement runs, on any shard, once the client has to be told that
        // it lost what it had. (The parts of a transaction that is prepared
        // are ended first: one left prepared keeps its locks.)
        if !self.settling && self.state_lost() {
            return Err(("57P01".into(), STATE_LOST.into()));
        }
        let link = self.core.link(shard).map_err(|e| ("08006".to_string(), e))?;
        if let Some(v) = self.vs.get(&shard) {
            // Opened on a connection the link has since replaced: the shard
            // dropped it with that connection. Outside a transaction a new
            // one stands in; inside one the transaction's work is gone, and
            // the shard's "session is gone" says so.
            // So for statements no Sync has ended.
            if v.connection == link.connection.get() || self.txn.status != b'I' || self.part == Some(shard) {
                return Ok(v.id);
            }
            self.vs.remove(&shard);
        }
        // An idle session the last client of this database, role and
        // parameters left, reset: taken instead of opening one.
        if self.core.shared.cfg.session_pool > 0
            && let Some(idle) = self.core.take_idle(&self.session_key(shard), link.connection.get())
        {
            let told = self.core.told(idle.id);
            self.vs.insert(shard, VSession { id: idle.id, connection: idle.connection, parsed: HashMap::new(), backend_key: idle.backend_key, pin: None, told, named: Named::No });
            if let Ok(mut t) = self.login.cancel.lock() {
                t.push((shard, idle.backend_key));
            }
            self.core.counters.borrow_mut().virtual_sessions_reused += 1;
            self.replay(shard).await?;
            return Ok(idle.id);
        }
        let id = self.core.session_id();
        let epoch = self.login.epoch.filter(|_| self.login_shard() == shard);
        let mut params = with_epoch(&self.login.params, epoch);
        // An older shard takes it for a setting nobody reads, and says
        // nothing: then nothing is known of what the session holds.
        if self.core.shared.cfg.end_lost_sessions {
            params.push((rshard::REPORT_STATE.to_string(), "1".to_string()));
        }
        let req = Request::OpenSession {
            session: id,
            database: self.login.database.clone(),
            role: self.login.role.clone(),
            params,
            gateway: self.core.shared.cfg.gateway_name.clone(),
            pinned: self.login.pinned.is_some(),
        }
        .encode();
        let opened = match self.at_login {
            true => self.open_in_time(&link, req, id).await,
            false => link.call(&self.core, &req).await,
        };
        match opened {
            Ok(Response::SessionOpened { backend_key, .. }) => {
                let told = self.core.told(id);
                self.vs.insert(shard, VSession { id, connection: link.connection.get(), parsed: HashMap::new(), backend_key, pin: None, told, named: Named::No });
                if let Ok(mut t) = self.login.cancel.lock() {
                    t.push((shard, backend_key));
                }
                self.core.counters.borrow_mut().virtual_sessions += 1;
                self.replay(shard).await?;
                Ok(id)
            }
            Ok(Response::Refused(r)) => {
                // Every statement after this one would be refused the same:
                // the client connects again, with its password.
                self.login_over |= epoch.is_some() && crate::login_keys::ends_keys(r.sqlstate_str());
                Err((r.sqlstate_str().to_string(), r.message))
            }
            Ok(other) => Err(("XX000".into(), format!("unexpected reply kind {:#04x} to OpenSession", other.kind()))),
            Err(CallError::Down(e)) => {
                self.core.counters.borrow_mut().down_08006 += 1;
                Err(("08006".into(), e))
            }
            Err(CallError::Lost(e)) | Err(CallError::Bad(e)) => Err(("08006".into(), e)),
        }
    }

    /// Each `(shard, messages)` sent at once on this session's virtual
    /// session there: each shard's first error (`Ok(Some)`), none
    /// (`Ok(None)`), or why it could not be asked (`Err`), in the order given.
    #[allow(clippy::type_complexity)]
    pub(crate) async fn send_each(&mut self, work: &[(u32, Vec<u8>)]) -> Vec<(u32, Result<Option<(String, String)>, String>)> {
        self.send_each_replies(work).await.into_iter().map(|(s, r)| (s, r.map(|bytes| first_error(&bytes)))).collect()
    }

    /// [`Self::send_each`], with each shard's whole reply.
    pub(crate) async fn send_each_replies(&mut self, work: &[(u32, Vec<u8>)]) -> Vec<(u32, Result<Vec<u8>, String>)> {
        enum Asked {
            Sent(tokio::task::JoinHandle<Result<Vec<u8>, (String, String)>>),
            Not(String),
        }
        let epoch = self.core.map().epoch();
        let mut asked = Vec::with_capacity(work.len());
        for (s, msgs) in work {
            match self.ensure_vs(*s).await {
                Ok(id) => {
                    let mut req = Vec::new();
                    Request::encode_pg(&mut req, id, epoch, msgs);
                    let call = crate::fanout::collect_pg(self.core.clone(), *s, id, req);
                    asked.push((*s, Asked::Sent(tokio::task::spawn_local(crate::meter::carry(call)))));
                }
                Err((c, m)) => asked.push((*s, Asked::Not(format!("{c}: {m}")))),
            }
        }
        let mut out = Vec::with_capacity(asked.len());
        for (s, a) in asked {
            let r = match a {
                Asked::Not(e) => Err(e),
                Asked::Sent(h) => match h.await {
                    Ok(Ok(bytes)) => Ok(bytes),
                    Ok(Err((c, m))) => Err(format!("{c}: {m}")),
                    Err(_) => Err("the call panicked".to_string()),
                },
            };
            out.push((s, r));
        }
        out
    }

    /// [`Self::send_each`] with one simple query per shard.
    #[allow(clippy::type_complexity)]
    pub(crate) async fn quiet_each(&mut self, work: &[(u32, String)]) -> Vec<(u32, Result<Option<(String, String)>, String>)> {
        self.send_each(&query_each(work)).await
    }


    /// Sends messages on `shard`'s virtual session and drops the reply.
    async fn send_discarding(&mut self, shard: u32, msgs: &[u8]) -> Result<(), String> {
        let id = self.vs.get(&shard).map(|v| v.id).ok_or("no virtual session")?;
        let link = self.core.link(shard)?;
        let mut req = Vec::new();
        Request::encode_pg(&mut req, id, self.core.map().epoch(), msgs);
        let mut resp = link.call(&self.core, &req).await.map_err(|e| format!("{e:?}"))?;
        loop {
            match resp {
                Response::PgReply { more: true, .. } => {
                    resp = link
                        .call(&self.core, &Request::Continue { session: id }.encode())
                        .await
                        .map_err(|e| format!("{e:?}"))?;
                }
                Response::PgReply { bytes, .. } => {
                    return match pg::messages(&bytes).find(|(t, _)| *t == b'E') {
                        Some((_, m)) => Err(format!("error {}", pg::error_sqlstate(m).unwrap_or("?"))),
                        None => Ok(()),
                    };
                }
                Response::Refused(r) => return Err(format!("{} {}", r.sqlstate_str(), r.message)),
                other => return Err(format!("unexpected reply kind {:#04x}", other.kind())),
            }
        }
    }

    /// Tells `shard`, where it was told otherwise, whether the client named
    /// it by a route key of its own: only then does the shard run DDL that
    /// reads or empties a spread table's rows, on its own part of them. A
    /// client that named none is refused there (`RDB02`), since the other
    /// shards would keep their rows and their schema; not where no other
    /// shard has the database (`alone`), and it is told that. `false`: the shard
    /// could not be told that it is no longer named, and its session is gone.
    ///
    /// Asked for when a statement starts, never between two of one batch or
    /// in a failed block.
    async fn tell_named(&mut self, shard: u32) -> bool {
        let key = self.local_key.as_ref().or(self.route_key.as_ref()).filter(|_| self.login.pinned.is_none());
        let map = self.core.map();
        // `fixed_shard`: the operator gave this gateway's clients one shard.
        let named = match key {
            Some(k) if map.shard_of_block(k.block()) == shard => Named::ByKey,
            None if self.login.pinned.is_none() && self.alone == Some(shard) => Named::Alone,
            None if self.login.pinned.is_none() && self.core.shared.cfg.fixed_shard == Some(shard) && map.shards().len() > 1 => Named::ByKey,
            _ => Named::No,
        };
        if self.part.is_some() || self.txn.status == b'E' || self.vs.get(&shard).is_none_or(|vs| vs.named == named) {
            return true;
        }
        let ask = crate::fanout::query_message(named.told());
        match self.send_discarding(shard, &ask).await {
            Ok(()) => {
                if let Some(vs) = self.vs.get_mut(&shard) {
                    vs.named = named;
                }
                true
            }
            // Its DDL is refused; the statement meets what this one met.
            Err(_) if named != Named::No => true,
            Err(e) => {
                log::warn!("shard {shard} was not told that the client names it no more: {e}");
                if let Some(vs) = self.drop_vs(shard)
                    && let Ok(link) = self.core.link(shard)
                {
                    let _ = link.call(&self.core, &Request::CloseSession { session: vs.id }.encode()).await;
                }
                false
            }
        }
    }

    /// [`Self::tell_named`] of the shards the client named and does no more,
    /// before a statement that may reach one of them without [`Self::run_on`]
    /// (a fan-out). `Some`: a shard could not be told, and the transaction
    /// open there is gone.
    pub(crate) async fn name_no_more(&mut self) -> Option<Outcome> {
        if self.copy_shard.is_some() || !self.vs.values().any(|vs| vs.named != Named::No) {
            return None;
        }
        let named: Vec<u32> = self.vs.iter().filter(|(_, vs)| vs.named != Named::No).map(|(s, _)| *s).collect();
        for shard in named {
            let inside = self.txn.shard == Some(shard) || self.txn.shards.contains(&shard);
            if !self.tell_named(shard).await && inside {
                pg::error(&mut self.out, "FATAL", "08006", &format!("the session on shard {shard} was lost inside a transaction"));
                return Some(Outcome::Close);
            }
        }
        None
    }

    /// Runs `msgs` on `shard` and relays the reply to the client.
    ///
    /// `needs`: statement names the batch uses without parsing them first,
    /// re-Parsed lazily here when this shard's virtual session does not
    /// have the current generation (B1a.7). `tkey`: the template the
    /// target came from, dropped if the shard refutes it.
    pub(crate) async fn run_on<S: AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        shard: u32,
        msgs: &[u8],
        needs: Vec<(String, bool)>,
        tkey: Option<(Source, &str)>,
    ) -> io::Result<Outcome> {
        let routed = tkey.is_some();
        self.run_on_as(conn, shard, msgs, needs, tkey, routed).await
    }

    /// [`Self::run_on`]; `routed`: the template named this shard, so the
    /// shard need not ask whether the statement is one to coordinate.
    pub(crate) async fn run_on_as<S: AsyncWrite + Unpin>(
        &mut self,
        conn: &mut S,
        shard: u32,
        msgs: &[u8],
        needs: Vec<(String, bool)>,
        tkey: Option<(Source, &str)>,
        routed: bool,
    ) -> io::Result<Outcome> {
        // Set again by a reply that is still in one.
        let copying = self.copy_shard.take();
        self.parses_done = 0;
        // A failed block runs nothing on a shard it has not reached: that
        // shard knows no failure, and would run it.
        if self.txn.status == b'E' && self.txn.shard.is_some_and(|s| s != shard) && !self.txn.shards.contains(&shard) {
            self.error_ready("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            return Ok(Outcome::Done { error: true });
        }
        if tkey.is_some() && !self.schema_ready(&[shard]).await {
            return Ok(Outcome::Retry);
        }
        let vs_id = match self.ensure_vs(shard).await {
            Ok(id) => id,
            Err((code, msg)) => {
                if code.as_bytes() == rshard::MOVED || code.as_bytes() == rshard::NOT_OWNED {
                    let _ = self.core.fetch_map(shard).await;
                }
                self.error_ready(&code, &format!("shard {shard}: {msg}"));
                return Ok(Outcome::Done { error: true });
            }
        };
        let link = match self.core.link(shard) {
            Ok(l) => l,
            Err(e) => {
                self.error_ready("08006", &e);
                return Ok(Outcome::Done { error: true });
            }
        };

        if copying.is_none() && !self.tell_named(shard).await {
            if self.txn.shard == Some(shard) || self.txn.shards.contains(&shard) {
                pg::error(&mut self.out, "FATAL", "08006", &format!("the session on shard {shard} was lost inside a transaction"));
                return Ok(Outcome::Close);
            }
            return Ok(Outcome::Retry);
        }

        // Its place among what the customer has in flight on the link.
        let share = self.link_share(shard);
        let _place = match &share {
            None => None,
            Some(share) => {
                // (A COPY that runs outside a block has its locks as well.)
                let inside = self.txn.shard.is_some() || self.part.is_some() || copying == Some(shard);
                match share.place(inside, self.login.slot.limit().wait()).await {
                    Ok(place) => Some(place),
                    Err(refused) => {
                        let (code, message) = (crate::limits::Refused::SQLSTATE, refused.message(&self.login.database));
                        if inside {
                            // The transaction cannot go on without it: rolled
                            // back with the session, which is not kept while
                            // it is in a COPY.
                            self.copy_shard = copying;
                            pg::error(&mut self.out, "FATAL", code, &message);
                            return Ok(Outcome::Close);
                        }
                        self.error_ready(code, &message);
                        return Ok(Outcome::Done { error: true });
                    }
                }
            }
        };

        // The payload: a pending BEGIN, lazy re-Parses, then the client's.
        let mut payload = self.core.buffer();
        let checked = tkey.is_some() && self.checked(shard);
        Request::begin_pg(&mut payload, routed, checked, vs_id, self.core.map().epoch());
        let mut filter = ReplyFilter::none();
        filter.no_ready = self.no_ready;
        let first_of_txn = self.txn.status != b'I' && self.txn.shard.is_none();
        if first_of_txn && !self.txn.pending.is_empty() {
            payload.extend_from_slice(&self.txn.pending);
            filter.skip_rfq = self.txn.pending_queries;
        } else if self.core.shared.cfg.two_phase
            && self.txn.status != b'I'
            && !self.txn.shards.contains(&shard)
            && !self.txn.opening.is_empty()
        {
            // A shard the transaction reaches for the first time opens its
            // own part of it, under the multi-shard lock timeout: a cycle of
            // waits across shards is seen whole by no shard's detector.
            payload.extend_from_slice(&self.txn.opening);
            filter.skip_rfq = self.txn.opening_queries;
            let ms = self.core.shared.cfg.two_phase_lock_timeout_ms;
            if ms > 0 {
                let sql = format!("SET LOCAL lock_timeout = {ms}");
                payload.push(b'Q');
                payload.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
                payload.extend_from_slice(sql.as_bytes());
                payload.push(0);
                filter.skip_rfq += 1;
            }
        }
        let mut parsed_now: Vec<(String, u64)> = Vec::new();
        let mut prepared = Vec::new();
        if let Some(vs) = self.vs.get(&shard) {
            // Each re-Parse once, however often the batch names it: the text
            // sent again for each would be the batch's length squared.
            let mut said = std::collections::HashSet::new();
            for (name, client_parses_it) in &needs {
                if *client_parses_it {
                    // The client's own Parse of a name this backend still
                    // holds from before a Close the gateway did not send
                    // there: close it first.
                    if !name.is_empty() && vs.parsed.contains_key(name) && !self.statements.contains_key(name) {
                        push_close(&mut prepared, name);
                        filter.skip.push_back(b'3');
                    }
                    continue;
                }
                let Some(stmt) = self.statements.get(name) else { continue };
                if vs.parsed.get(name) == Some(&stmt.generation) || !said.insert(name.as_str()) {
                    continue;
                }
                if !name.is_empty() && vs.parsed.contains_key(name) {
                    push_close(&mut prepared, name);
                    filter.skip.push_back(b'3');
                }
                stmt.put_parse(name, &mut prepared);
                filter.skip.push_back(b'1');
                parsed_now.push((name.clone(), stmt.generation));
            }
        }
        if self.unasked_parse {
            filter.skip.push_back(b'1');
        }
        // The ParseCompletes that come before the first of the client's own.
        let ahead = parsed_now.len() + usize::from(self.unasked_parse);
        put_batch(&mut payload, &prepared, msgs);
        Request::finish_pg(&mut payload);
        let req = payload;
        let limit = self.core.shared.cfg.shard_statement_timeout;
        let core = self.core.clone();
        let mut left = false;
        let first = {
            let mut answer = std::pin::pin!(async {
                let call = link.call(&core, &req);
                match limit {
                    None => Ok(call.await),
                    Some(limit) => tokio::time::timeout(limit, call).await.map_err(|_| limit),
                }
            });
            let first = tokio::select! {
                biased;
                first = answer.as_mut() => Some(first),
                _ = self.watch.left() => None,
            };
            // A write whose block is still open is waited for first: the end
            // of the block may have been sent already, and closing the
            // session undoes it.
            let open = self.txn.status != b'I' || self.part.is_some() || msgs.ends_with(&[b'H', 0, 0, 0, 4]);
            let waits = first.is_none() && open && self.may_write(msgs);
            let first = match first {
                None if waits => tokio::time::timeout(LEFT_WRITE_FOR, answer.as_mut()).await.ok(),
                first => first,
            };
            match first {
                Some(first) => first,
                None => {
                    left = true;
                    log::debug!("database {}: a client left while shard {shard} ran its statement", self.login.database);
                    match self.drop_vs(shard) {
                        Some(vs) => {
                            // It had its time, and its block is rolled back.
                            if waits {
                                let cancel = Request::Cancel { backend_key: vs.backend_key }.encode();
                                let _ = tokio::time::timeout(std::time::Duration::from_secs(5), link.call(&core, &cancel)).await;
                            }
                            self.left_running(&link, shard, vs, answer).await
                        }
                        None => answer.await,
                    }
                }
            }
        };
        self.core.give_back(req);
        if left {
            // What the client sent before it left is still run, as at a
            // shard's own port: on a new session, so only where the
            // statement left nothing open.
            let whole = match &first {
                Ok(Ok(Response::PgReply { more, status, .. })) => !more && *status == b'I',
                // The session was closed before the statement reached it, or
                // the schema had moved: nothing ran, and it is sent again on
                // a new one.
                Ok(Ok(Response::Refused(r))) => r.before_effect && (r.sqlstate == rshard::SESSION_GONE || r.sqlstate == rshard::SCHEMA_MOVED),
                _ => false,
            };
            if !whole || self.txn.status != b'I' || self.part.is_some() {
                return Ok(Outcome::Close);
            }
        }
        let first = match first {
            Ok(r) => r,
            Err(limit) => return Ok(self.statement_timed_out(&link, shard, limit).await),
        };

        let mut resp = match first {
            Ok(r) => r,
            Err(CallError::Down(e)) => {
                self.core.counters.borrow_mut().down_08006 += 1;
                self.drop_vs(shard);
                self.error_ready("08006", &e);
                return Ok(Outcome::Done { error: true });
            }
            Err(CallError::Lost(e)) | Err(CallError::Bad(e)) => {
                self.core.counters.borrow_mut().lost_08007 += 1;
                self.drop_vs(shard);
                if self.txn.shard == Some(shard) {
                    pg::error(&mut self.out, "FATAL", "08007", &format!("the connection to shard {shard} was lost inside a transaction; its outcome is unknown: {e}"));
                    return Ok(Outcome::Close);
                }
                self.error_ready("08007", &format!("the connection to shard {shard} was lost after the statement was sent; its outcome is unknown: {e}"));
                return Ok(Outcome::Done { error: true });
            }
        };

        // A statement refused because its range is fenced for a move's last
        // round wrote nothing (the fence refuses before the write): outside
        // a transaction it is retried after the round, as the error asks.
        let left_open = msgs.ends_with(&[b'H', 0, 0, 0, 4]);
        if let Response::PgReply { more: false, bytes, .. } = &resp
            && self.txn.status == b'I'
            && self.txn.shard.is_none()
            && self.part.is_none()
            && self.login.pinned.is_none()
            && fenced_for_a_move(bytes)
        {
            if left_open {
                self.part = Some(shard);
                let _ = Box::pin(self.end_part(true)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            return Ok(Outcome::Retry);
        }
        // A cached template that sent the statement to a shard that does
        // not hold its rows: the shard refused it with RDB02 before it
        // changed anything (it ran alone, outside a block, and completed
        // nothing). The template is dropped and the statement sent once
        // more, to wherever a fresh Classify puts it. A template learned
        // while the table did not exist yet (Home) is what this heals: a
        // table created on the shards directly moves no schema epoch, so
        // nothing else ever drops it, and every statement shape the client
        // sent before the CREATE failed afterwards, once on each gateway
        // core that held it (each core drops only its own copy).
        if let Response::PgReply { more: false, status: b'I' | 0, bytes, .. } = &resp
            && let Some((src, text)) = tkey
            && self.part.is_none()
            && !self.stale_retried
            && self.txn.status == b'I'
            && self.txn.shard.is_none()
            && self.login.pinned.is_none()
            && refuted_before_effect(bytes)
        {
            self.stale_retried = true;
            // What this shard's virtual session now holds: the lazy
            // re-Parses and the client's own Parses ran before the refusal.
            if let Some(vs) = self.vs.get_mut(&shard) {
                for (n, g) in parsed_now {
                    vs.parsed.insert(n, g);
                }
            }
            let done = pg::messages(bytes).filter(|(t, _)| *t == b'1').count().saturating_sub(ahead);
            self.after_extended(msgs, shard, done, false);
            if left_open {
                self.part = Some(shard);
                let _ = Box::pin(self.end_part(true)).await;
            }
            let of_one_shard = crate::alone::refused_on_one_shard(bytes);
            route::refute(&self.core, &self.login.database, src, text);
            // A change to one shard of several, which is all of them for a
            // database the others have not: sent again as such.
            if of_one_shard {
                Box::pin(self.ask_alone()).await;
            }
            return Ok(Outcome::Retry);
        }
        let mut error = false;
        let mut last_type = 0u8;
        let mut refuted = false;
        // Some of the reply has come: the statement ran, whatever comes next.
        let mut begun = false;
        let mut parses = 0usize;
        // What of the reply the client has not taken, once that is more than
        // a little.
        let mut unread: Option<pg::Held> = None;
        // A read run outside the block, on another shard (`within_block`):
        // its ReadyForQuery says the block's status, and it changes none of
        // the block's bookkeeping.
        let outside = self.txn.status != b'I' && !self.core.shared.cfg.two_phase && self.txn.shard.is_some_and(|t| t != shard);
        loop {
            match resp {
                Response::PgReply { more, status, bytes, .. } => {
                    begun = true;
                    for (t, m) in pg::messages(&bytes) {
                        last_type = t;
                        if t == b'1' {
                            parses += 1;
                        }
                        if t == b'E' {
                            error = true;
                            if pg::error_sqlstate(m).is_some_and(|c| c.as_bytes() == rshard::NOT_OWNED) {
                                refuted = true;
                            }
                        }
                    }
                    self.parses_done = parses.saturating_sub(ahead);
                    // Where there is no memory for it a large part goes at
                    // once, and a small one before the next is asked for.
                    let size = self.out.len() + bytes.len();
                    let mut tight = false;
                    if size > pg::COUNTED && !unread.get_or_insert_with(|| self.unread()).hold(size) {
                        if bytes.len() > pg::LARGE_MESSAGE {
                            drop(bytes);
                            return Ok(self.too_much_unread(&link, shard).await);
                        }
                        tight = true;
                    }
                    let before = self.out.len();
                    if before == 0 && bytes.len() > pg::COUNTED && filter.passes_all() {
                        // Not copied: a reply can be one large value.
                        self.out = bytes;
                    } else {
                        filter.apply(&bytes, &mut self.out);
                        drop(bytes);
                    }
                    if outside && !more {
                        let block_status = if error { b'E' } else { self.txn.status };
                        let mut at = before;
                        while at + 5 <= self.out.len() {
                            let len = i32::from_be_bytes(self.out[at + 1..at + 5].try_into().unwrap()) as usize;
                            if self.out[at] == b'Z' && len == 5 {
                                self.out[at + 5] = block_status;
                            }
                            at += 1 + len;
                        }
                    }
                    if more {
                        // The next chunk is asked for while this one is
                        // written to the client: the shard and the client
                        // are waited on together, and the gateway holds at
                        // most one chunk the client has not taken.
                        // One large value is written before the next is asked
                        // for.
                        if tight || self.out.len() > pg::LARGE_MESSAGE {
                            self.flush(conn).await?;
                        }
                        let core = self.core.clone();
                        let ask = Request::Continue { session: vs_id }.encode();
                        let waiting = self.out.len();
                        let mut held = unread.take().unwrap_or_else(|| self.unread());
                        let next = async {
                            let next = link.call(&core, &ask).await;
                            // Counted as it comes: the client may take long
                            // over the part before it.
                            let fits = match &next {
                                Ok(Response::PgReply { bytes, .. }) => held.hold(waiting + bytes.len()) || bytes.len() <= pg::LARGE_MESSAGE,
                                _ => true,
                            };
                            fits.then_some(next)
                        };
                        let (flushed, next) = tokio::join!(self.flush(conn), next);
                        flushed?;
                        unread = Some(held);
                        let Some(next) = next else {
                            return Ok(self.too_much_unread(&link, shard).await);
                        };
                        resp = match next {
                            Ok(r) => r,
                            Err(e) => {
                                self.core.counters.borrow_mut().lost_08007 += 1;
                                self.drop_vs(shard);
                                pg::error(&mut self.out, "FATAL", "08007", &format!("shard {shard} was lost mid-reply: {e:?}"));
                                return Ok(Outcome::Close);
                            }
                        };
                        continue;
                    }
                    if !outside && (error || status != 0) {
                        let said = if status == b'I' { self.vs.get(&shard).and_then(|vs| vs.told.setting(crate::strings::NAME)) } else { None };
                        self.strings_ran(!error, status, said.as_deref());
                    }
                    self.flush(conn).await?;
                    // Done: the bookkeeping that follows the reply.
                    // A re-Parse the shard skipped, as after a COPY that
                    // failed, is not there: it is sent again next time.
                    if let Some(vs) = self.vs.get_mut(&shard) {
                        for (n, g) in parsed_now.into_iter().take(parses) {
                            vs.parsed.insert(n, g);
                        }
                    }
                    self.copy_shard = (last_type == b'G').then_some(shard);
                    if last_type == b'Z' {
                        self.part = None;
                        self.copy_extended = false;
                    } else if last_type != 0
                        && msgs.first().is_some_and(|t| match t {
                            b'Q' | b'd' => false,
                            // The end of a simple Query's COPY, answered with
                            // the start of the next one in the same Query.
                            b'c' | b'f' => self.copy_extended,
                            _ => true,
                        })
                    {
                        // No Sync has ended it: its shard holds it open.
                        self.part = Some(shard);
                        self.copy_extended = last_type == b'G';
                    }
                    // As in PostgreSQL, nothing more is answered up to the Sync.
                    if error && self.no_ready {
                        self.discard_until_sync = true;
                    }
                    if outside {
                        if error {
                            self.fail_block();
                        }
                        self.last_shard = Some(shard);
                        return Ok(Outcome::Done { error });
                    }
                    match status {
                        b'T' | b'E' => {
                            self.txn.shard.get_or_insert(shard);
                            if !self.txn.shards.contains(&shard) {
                                self.txn.shards.push(shard);
                            }
                            self.txn.pending.clear();
                            self.txn.pending_queries = 0;
                            self.txn.status = status;
                        }
                        b'I' => self.end_txn(),
                        // A COPY began: the block is open there already, and
                        // its BEGIN is not sent again with the COPY's data.
                        _ if last_type != 0 && self.txn.status != b'I' => {
                            self.txn.shard.get_or_insert(shard);
                            if !self.txn.shards.contains(&shard) {
                                self.txn.shards.push(shard);
                            }
                            self.txn.pending.clear();
                            self.txn.pending_queries = 0;
                        }
                        _ => {}
                    }
                    self.last_shard = Some(shard);
                    if refuted && let Some((src, text)) = tkey {
                        route::refute(&self.core, &self.login.database, src, text);
                    }
                    return Ok(Outcome::Done { error });
                }
                // The rest of a reply that had begun is gone. The statement
                // ran: it is never sent again, and the client, which has part
                // of its answer, is told on a connection that ends.
                other if begun => {
                    self.core.counters.borrow_mut().lost_08007 += 1;
                    self.drop_vs(shard);
                    let why = match other {
                        Response::Refused(r) => r.message,
                        other => format!("reply kind {:#04x}", other.kind()),
                    };
                    pg::error(&mut self.out, "FATAL", "08007", &format!("shard {shard} was lost mid-reply: {why}"));
                    return Ok(Outcome::Close);
                }
                Response::Refused(r) => return Ok(self.refused(shard, r, tkey).await),
                other => {
                    self.error_ready("XX000", &format!("shard {shard} answered with reply kind {:#04x}", other.kind()));
                    return Ok(Outcome::Done { error: true });
                }
            }
        }
    }

    /// Runs `sql` as one simple query on this session's virtual session on
    /// `shard`, for the gateway's own bookkeeping (nothing reaches the
    /// client): the final ReadyForQuery status, and the first error.
    pub(crate) async fn quiet_query(&mut self, shard: u32, sql: &str) -> Result<(u8, Option<(String, String)>), String> {
        self.tagged_query(shard, sql).await.map(|(status, error, _)| (status, error))
    }

    /// The first column of every row `sql` returns on `shard`.
    pub(crate) async fn first_column(&mut self, shard: u32, sql: &str) -> Result<Vec<Option<String>>, String> {
        let vs_id = self.ensure_vs(shard).await.map_err(|(c, m)| format!("{c}: {m}"))?;
        let link = self.core.link(shard)?;
        let mut q = vec![b'Q'];
        q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
        q.extend_from_slice(sql.as_bytes());
        q.push(0);
        let mut req = Vec::new();
        Request::encode_pg(&mut req, vs_id, self.core.map().epoch(), &q);
        let mut resp = link.call(&self.core, &req).await.map_err(|e| format!("{e:?}"))?;
        let mut out = Vec::new();
        loop {
            match resp {
                Response::PgReply { more, bytes, .. } => {
                    for (t, m) in pg::messages(&bytes) {
                        match t {
                            b'D' => out.push(pg::data_row_first(m).flatten().map(|v| String::from_utf8_lossy(v).into_owned())),
                            b'E' => return Err(pg::error_message(m).unwrap_or_default()),
                            _ => {}
                        }
                    }
                    if more {
                        resp = link.call(&self.core, &Request::Continue { session: vs_id }.encode()).await.map_err(|e| format!("{e:?}"))?;
                        continue;
                    }
                    return Ok(out);
                }
                Response::Refused(r) => return Err(format!("{}: {}", String::from_utf8_lossy(&r.sqlstate), r.message)),
                other => return Err(format!("reply kind {:#04x}", other.kind())),
            }
        }
    }

    /// [`Self::quiet_query`], with the statement's command tag.
    pub(crate) async fn tagged_query(&mut self, shard: u32, sql: &str) -> Result<(u8, Option<(String, String)>, Option<String>), String> {
        let vs_id = self.ensure_vs(shard).await.map_err(|(c, m)| format!("{c}: {m}"))?;
        let link = self.core.link(shard)?;
        let mut q = vec![b'Q'];
        q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
        q.extend_from_slice(sql.as_bytes());
        q.push(0);
        let mut req = Vec::new();
        Request::encode_pg(&mut req, vs_id, self.core.map().epoch(), &q);
        let mut resp = link.call(&self.core, &req).await.map_err(|e| format!("{e:?}"))?;
        let mut error = None;
        let mut tag = None;
        loop {
            match resp {
                Response::PgReply { more, status, bytes, .. } => {
                    for (t, m) in pg::messages(&bytes) {
                        if t == b'E' && error.is_none() {
                            let code = pg::error_sqlstate(m).unwrap_or("XX000").to_string();
                            error = Some((code, pg::error_message(m).unwrap_or_default()));
                        }
                        if t == b'C' {
                            tag = pg::cstr(pg::body(m)).map(|(c, _)| c.to_string());
                        }
                    }
                    if more {
                        resp = link.call(&self.core, &Request::Continue { session: vs_id }.encode()).await.map_err(|e| format!("{e:?}"))?;
                        continue;
                    }
                    return Ok((status, error, tag));
                }
                Response::Refused(r) => return Err(format!("{}: {}", String::from_utf8_lossy(&r.sqlstate), r.message)),
                other => return Err(format!("reply kind {:#04x}", other.kind())),
            }
        }
    }

    /// Ends a transaction that ran on several shards (sharding-plan.md B5):
    /// a rollback on each; or a two-phase commit. Every shard prepares
    /// under one global id; any failure rolls every part back; once all are
    /// prepared, the decision is recorded on the anchor (home) shard, and
    /// only then is each part committed. A part whose COMMIT PREPARED fails
    /// after the decision is left prepared for `rdb-shard resolve`, which
    /// reads the anchor's decision: the transaction is committed.
    async fn end_two_phase(&mut self, commit: bool) -> Outcome {
        self.end_two_phase_tagged(commit, None).await
    }

    /// [`Self::end_two_phase`], answered with `tag` instead of COMMIT: a
    /// statement the gateway ran as its own two-phase transaction.
    pub(crate) async fn end_two_phase_tagged(&mut self, commit: bool, tag: Option<String>) -> Outcome {
        let shards = self.txn.shards.clone();
        if !commit {
            let work: Vec<(u32, String)> = shards.iter().map(|s| (*s, "ROLLBACK".to_string())).collect();
            let _ = self.quiet_each(&work).await;
            self.end_txn();
            pg::command_complete(&mut self.out, "ROLLBACK");
            pg::ready(&mut self.out, b'I');
            return Outcome::Done { error: false };
        }
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let gid = format!(
            "rdb2pc:{}:{nanos:x}:{}",
            self.core.shared.cfg.gateway_name.replace(['\'', ':'], "_"),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        // Every part prepares at once: one round trip, not one per shard. A
        // part that changed nothing and holds no row lock ends at once
        // instead (`OR COMMIT READ ONLY`): it has no outcome to wait for,
        // so it is in neither the decision nor the second phase.
        let mut prepared = Vec::new();
        let mut ended = Vec::new();
        let mut failure: Option<(String, String)> = None;
        // Each part answers with its shard's clock, and the highest is the
        // transaction's commit timestamp on all of them (B6.1). One that
        // gives none (an older shard, or one that stamps nothing) leaves
        // the transaction without.
        let clocked = self.core.shared.cfg.commit_clock;
        let mut commit_at = Some(0u64);
        let with_clock = if clocked { " WITH CLOCK" } else { "" };
        let work: Vec<(u32, String)> =
            shards.iter().map(|s| (*s, format!("PREPARE TRANSACTION '{gid}' OR COMMIT READ ONLY{with_clock}"))).collect();
        for (s, r) in self.send_each_replies(&query_each(&work)).await {
            if let Ok(reply) = &r
                && !has_tag(reply, "COMMIT READ ONLY")
            {
                commit_at = commit_at.zip(prepared_clock(reply)).map(|(a, b)| a.max(b));
            }
            match r.map(|reply| (first_error(&reply), has_tag(&reply, "COMMIT READ ONLY"))) {
                Ok((None, true)) => ended.push(s),
                Ok((None, false)) => prepared.push(s),
                Ok((Some(e), _)) => {
                    failure.get_or_insert((e.0, format!("shard {s} could not prepare: {}", e.1)));
                }
                Err(e) => {
                    failure.get_or_insert(("08006".into(), format!("shard {s} could not prepare: {e}")));
                }
            }
        }
        self.settling = true;
        // Nothing was changed anywhere: every part has ended, and there is
        // nothing to decide.
        if failure.is_none() && prepared.is_empty() {
            self.end_txn();
            pg::command_complete(&mut self.out, tag.as_deref().unwrap_or("COMMIT"));
            pg::ready(&mut self.out, b'I');
            return Outcome::Done { error: false };
        }
        let home = self.core.shared.home(&self.core.map());
        // Marked before the decision exists, cleared once every part is
        // told: reads across shards wait for it (B5.2).
        crate::fanout::committing::begin(&gid);
        let mut decided = false;
        if failure.is_none() {
            decided = true;
            let recorded = match self.core.link(home) {
                Ok(link) => link.call(&self.core, &Request::Decide { gid: gid.clone(), commit: true }.encode()).await,
                Err(e) => Err(CallError::Down(e)),
            };
            if !matches!(recorded, Ok(Response::Done)) {
                failure = Some(("40001".into(), format!("the commit decision could not be recorded on shard {home}: {recorded:?}")));
                // Recorded or not, an abort may still be recorded first.
                if let Ok(link) = self.core.link(home) {
                    let _ = link.call(&self.core, &Request::Decide { gid: gid.clone(), commit: false }.encode()).await;
                }
            }
        }
        if let Some((code, msg)) = failure {
            crate::fanout::committing::end(&gid);
            // A part that ended read-only has nothing to roll back.
            let work: Vec<(u32, String)> = shards
                .iter()
                .filter(|s| !ended.contains(s))
                .map(|s| (*s, if prepared.contains(s) { format!("ROLLBACK PREPARED '{gid}'") } else { "ROLLBACK".to_string() }))
                .collect();
            let undone = self.quiet_each(&work).await;
            if decided && undone.iter().all(|(_, r)| matches!(r, Ok(None))) {
                self.forget_decision(home, &gid);
            }
            self.end_txn();
            self.error_ready(&code, &msg);
            return Outcome::Done { error: true };
        }
        // The decision is recorded: every prepared part commits at once.
        let at = commit_at.map_or(String::new(), |at| format!(" AT '{at}'"));
        let work: Vec<(u32, String)> = prepared.iter().map(|s| (*s, format!("COMMIT PREPARED '{gid}'{at}"))).collect();
        let mut finished = true;
        for (s, r) in self.quiet_each(&work).await {
            match r {
                Ok(None) => {}
                // Committed there, and nothing is left to resolve: under strict
                // replication its peers were too slow.
                Ok(Some((code, said))) if code == "08007" && said.contains("committed on this node, but only") => {
                    log::warn!("transaction {gid} is committed on shard {s}, whose replication peers have not all acknowledged it yet: {said}");
                }
                r => {
                    finished = false;
                    log::warn!("transaction {gid} is decided commit but shard {s} did not finish it ({r:?}); rdb-shard resolve completes it");
                }
            }
        }
        crate::fanout::committing::end(&gid);
        // Every part is told: nothing will ask for the decision again.
        if finished {
            self.forget_decision(home, &gid);
        }
        self.end_txn();
        pg::command_complete(&mut self.out, tag.as_deref().unwrap_or("COMMIT"));
        pg::ready(&mut self.out, b'I');
        Outcome::Done { error: false }
    }

    /// Tells the anchor shard to drop its decision for `gid`, once every
    /// part has been told its outcome. Not waited for: the client's answer
    /// does not depend on it, and a forgetting that is lost leaves only a
    /// line in the anchor's log.
    fn forget_decision(&self, home: u32, gid: &str) {
        let Ok(link) = self.core.link(home) else { return };
        let core = self.core.clone();
        let req = Request::Forget { gid: gid.to_string() }.encode();
        tokio::task::spawn_local(async move {
            let _ = link.call(&core, &req).await;
        });
    }

    /// A shard's refusal: retried when nothing took effect and the
    /// statement may move (autocommit, or a transaction's first statement),
    /// else reported (R2).
    async fn refused(&mut self, shard: u32, r: Refusal, tkey: Option<(Source, &str)>) -> Outcome {
        // The shard's schema is not the one the statement was routed by:
        // nothing ran, wherever the transaction stands.
        if r.before_effect && r.sqlstate == rshard::SCHEMA_MOVED {
            self.schema_moved = true;
            return Outcome::Retry;
        }
        // Not with statements before it that no Sync has ended.
        let first = self.txn.shard.is_none() && self.part.is_none();
        let movable = first && self.login.pinned.is_none();
        if r.sqlstate == rshard::SESSION_GONE {
            self.drop_vs(shard);
            // A new session stands in, on the same shard for a role locked
            // to it: nothing ran, and no transaction was on the old one.
            if first && r.before_effect {
                return Outcome::Retry;
            }
        }
        if r.before_effect && (r.sqlstate == rshard::NOT_OWNED || r.sqlstate == rshard::MOVED) {
            if r.sqlstate == rshard::NOT_OWNED
                && let Some((src, text)) = tkey
            {
                route::refute(&self.core, &self.login.database, src, text);
            }
            let _ = self.core.fetch_map(shard).await;
            if movable {
                return Outcome::Retry;
            }
        }
        if r.before_effect && r.sqlstate == rshard::FENCED && movable {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            return Outcome::Retry;
        }
        self.core.counters.borrow_mut().refusals_other += 1;
        self.error_ready(r.sqlstate_str(), &format!("shard {shard}: {}", r.message));
        Outcome::Done { error: true }
    }

    // ------------------------------------------------------------ extended

    /// One extended-protocol batch, ending in Sync (`sync`) or in Flush.
    ///
    /// A flushed batch that leaves nothing to commit (it runs nothing, or
    /// runs in a transaction block) goes to its shard ending in Sync, whose
    /// ReadyForQuery is not passed on. Any other goes as it is, and its shard
    /// keeps it open up to the client's Sync ([`Self::part`]).
    async fn batch<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &mut [u8], sync: bool) -> io::Result<Outcome> {
        if self.txn.status == b'I' && self.part.is_none() {
            self.look_again();
        }
        let noted = self.noted_in(batch);
        if noted.iter().any(|text| matches!(local_of(text), Local::SetRouteKey { .. } | Local::Discard)) {
            self.keep_key();
        }
        // A COMMIT ends the transaction as a Sync does.
        let ends = noted.last().is_some_and(|text| matches!(local_of(text), Local::End { .. }));
        let failed = self.txn.status == b'E';
        for text in &noted {
            self.strings.ask(text, failed);
        }
        let outcome = self.batch_from(conn, batch, noted, sync).await?;
        self.strings_settled(&outcome);
        // (The Sync behind the start of a COPY ends nothing.)
        let over = ends || (sync && self.copy_shard.is_none() && self.copy_split.is_none());
        self.settle_key_at_sync(matches!(outcome, Outcome::Done { error: false }), over);
        Ok(outcome)
    }

    /// [`Self::batch`] but for what an error takes back of the route key;
    /// `noted`: [`Self::noted_in`] it.
    async fn batch_from<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &mut [u8], noted: Vec<String>, sync: bool) -> io::Result<Outcome> {
        // A route key set ahead of the statement that needs it is known
        // before that one is routed.
        if self.part.is_none()
            && self.copy_shard.is_none()
            && self.copy_split.is_none()
            && noted.iter().any(|text| matches!(local_of(text), Local::SetRouteKey { .. }))
            && self.one_statement(batch).is_none()
            && self.room_to_keep(named_cost(batch)).is_ok()
            && self.unread_escape(parsed_texts(batch)).is_ok()
        {
            if let Some((ahead, failed)) = self.answer_ahead(batch) {
                let rest = &mut batch[ahead..];
                let outcome = if failed {
                    Outcome::Done { error: true }
                } else if matches!(rest.first(), Some(b'S' | b'H')) {
                    if sync {
                        let status = self.txn.status;
                        pg::ready(&mut self.out, status);
                    }
                    Outcome::Done { error: false }
                } else {
                    let noted = self.noted_in(rest);
                    self.batch_of(conn, rest, noted, sync).await?
                };
                return Ok(outcome);
            }
        }
        self.batch_of(conn, batch, noted, sync).await
    }

    /// [`Self::batch`], or what of one the gateway has not answered yet;
    /// `noted`: [`Self::noted_in`] it.
    async fn batch_of<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &mut [u8], noted: Vec<String>, sync: bool) -> io::Result<Outcome> {
        let n = batch.len();
        if !sync && n >= 5 && !self.leaves_open(batch) {
            batch[n - 5] = b'S';
        }
        // The named statements it prepares are kept: refused before any of
        // the batch runs when there is no room for them.
        let new = named_cost(batch);
        let was = self.txn.status;
        let start = self.out.len();
        let fits = self.room_to_keep(new).and_then(|()| self.unread_escape(parsed_texts(batch)));
        let own = if self.part.is_some() || fits.is_err() {
            None
        } else if noted.len() == 1 {
            self.own_setting_prepared(batch)
        } else {
            self.own_setting_parsed(batch).or_else(|| self.unsent_closed(batch))
        };
        let answered = own.is_some();
        let outcome = match fits {
            Ok(()) if answered => {
                if !sync {
                    self.take_back_ready(start);
                }
                own.unwrap_or(Outcome::Done { error: false })
            }
            Ok(()) => self.extended(conn, batch, sync).await?,
            Err((code, message)) => {
                self.error_ready(code, &message);
                Outcome::Done { error: true }
            }
        };
        self.note_ran(&noted, was, matches!(outcome, Outcome::Done { error: false }), answered);
        // The gateway answered the Sync itself, with an error: the shard has
        // yet to hear of both.
        if sync && self.part.is_some() && self.copy_shard.is_none() && !matches!(outcome, Outcome::Close) {
            if !Box::pin(self.fail_part()).await {
                return Ok(Outcome::Close);
            }
            // The answer's ReadyForQuery, not sent yet, was written before
            // the shard said whether a block is open there.
            let n = self.out.len();
            if n >= 6 && self.out[n - 6..n - 1] == [b'Z', 0, 0, 0, 5] {
                self.out[n - 1] = self.txn.status;
            }
        }
        Ok(outcome)
    }

    /// Whether a flushed batch holds something for the client's Sync to end.
    fn leaves_open(&self, batch: &[u8]) -> bool {
        self.part.is_some() || (self.txn.status == b'I' && pg::messages(batch).any(|(t, _)| t == b'E'))
    }

    /// Takes back the ReadyForQuery of an answer written from `start` on, to
    /// a batch that ended in Flush.
    fn take_back_ready(&mut self, start: usize) {
        let answer = self.out.split_off(start);
        for (t, m) in pg::messages(&answer) {
            match t {
                b'Z' => continue,
                b'E' => self.discard_until_sync = true,
                _ => {}
            }
            self.out.extend_from_slice(m);
        }
    }

    async fn extended<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, batch: &[u8], sync: bool) -> io::Result<Outcome> {
        if self.core.shared.cfg.two_phase && self.txn.status != b'I' {
            // In a block nothing is lost by ending the flushed part now, and
            // a COMMIT ends the block on every shard.
            if self.part.is_some() && batch.first() != Some(&b'c') && batch.first() != Some(&b'f') {
                match Box::pin(self.end_part(false)).await {
                    Ok(None) => {}
                    Ok(Some((code, message))) => {
                        self.error_ready(&code, &message);
                        return Ok(Outcome::Done { error: true });
                    }
                    Err(e) => {
                        self.error_ready("08006", &e);
                        return Ok(Outcome::Done { error: true });
                    }
                }
            }
            let start = self.out.len();
            if self.part.is_none()
                && let Some(outcome) = self.end_prepared(batch).await
            {
                if !sync {
                    self.take_back_ready(start);
                }
                return Ok(outcome);
            }
        }
        // What the gateway puts together from several shards ends with its
        // batch, and has nothing before it that is still open.
        let whole = sync && self.part.is_none();
        let retries = self.core.shared.cfg.retries;
        // A flushed batch opens it as well: once its shard has begun a block
        // of its own, the others can no longer join at its timestamp.
        if self.part.is_none() && let Err((code, m)) = self.open_clock_block().await {
            self.error_ready(&code, &m);
            return Ok(Outcome::Done { error: true });
        }
        if self.part.is_none() && let Some(outcome) = self.name_no_more().await {
            return Ok(outcome);
        }
        if self.part.is_none() {
            self.ask_before_batch(batch).await;
        }
        self.stale_retried = false;
        self.schema_rounds = 0;
        let mut attempt = 0;
        loop {
            self.core.refresh_if_stale().await;
            let map = self.core.map();
            self.decisions.clear();
            self.pending_fanout = None;
            self.pending_gather = None;
            self.pending_broadcast = None;
            let (target, needs, tkey) = match self.decide_extended(&map, batch).await {
                Ok(v) => v,
                Err((code, msg)) => {
                    if code == "0A000"
                        && self.part.is_none()
                        && self.batch_has(batch, crate::alone::changes)
                        && Box::pin(self.ask_alone()).await
                    {
                        continue;
                    }
                    // A fan-out whose parts were refused for a moving map
                    // goes again, as a routed statement does.
                    let mut ran = None;
                    // Refused by a template, which may be of a schema the
                    // home shard has left behind.
                    if code == "0A000" {
                        let home = self.core.shared.home(&map);
                        if !self.schema_ready(&[home]).await {
                            ran = Some(Outcome::Retry);
                        }
                    }
                    // A join with small global tables, copied to the shards.
                    if ran.is_none()
                        && let Some((small, merge, gather)) = self.pending_broadcast.take()
                        && whole
                    {
                        ran = self.broadcast_extended(conn, batch, &small, merge, &gather).await?;
                    }
                    // A join with a table on other shards, gathered.
                    if ran.is_none()
                        && let Some(tables) = self.pending_gather.take()
                        && whole
                    {
                        ran = self.gather_extended(conn, batch, &tables).await?;
                    }
                    // A statement without a route key, alone in its batch:
                    // fanned out as a simple query would be.
                    if ran.is_none()
                        && let Some((merge, writes)) = self.pending_fanout.take()
                        && whole
                    {
                        ran = self.fan_out_extended(conn, batch, merge, writes).await?;
                    }
                    // A prepared multi-row INSERT is split by row.
                    if ran.is_none() && code == "0A000" && whole {
                        ran = self.split_extended(conn, batch).await?;
                    }
                    match self.schema_round().await {
                        Some(None) => continue,
                        Some(Some(answered)) => return Ok(answered),
                        None => {}
                    }
                    match ran {
                        Some(Outcome::Retry) if attempt < retries => {
                            attempt += 1;
                            self.core.counters.borrow_mut().retries += 1;
                            continue;
                        }
                        Some(Outcome::Retry) => {
                            self.error_ready("57P03", "the statement was refused for a moving range too many times; try again");
                            return Ok(Outcome::Done { error: true });
                        }
                        Some(outcome) => return Ok(outcome),
                        None => {}
                    }
                    if code == "0A000" {
                        self.core.counters.borrow_mut().refused_no_key += 1;
                    }
                    pg::error(&mut self.out, "ERROR", code, &msg);
                    self.fail_block();
                    if sync {
                        let s = self.txn.status;
                        pg::ready(&mut self.out, s);
                    } else {
                        self.discard_until_sync = true;
                    }
                    return Ok(Outcome::Done { error: true });
                }
            };
            // Up to the Sync, one shard: what it holds open is committed or
            // rolled back as one.
            let target = match self.part {
                Some(open) if open != target && tkey.is_some() => {
                    self.core.counters.borrow_mut().refused_cross_shard += 1;
                    self.error_ready("0A000", "the statements before one Sync reach different shards; send a Sync between them");
                    return Ok(Outcome::Done { error: true });
                }
                Some(open) => open,
                None => target,
            };
            self.core.counters.borrow_mut().routed += 1;
            let outcome = self.run_on(conn, target, batch, needs, tkey.as_deref().map(|t| (Source::Parse, t))).await?;
            match self.schema_round().await {
                Some(None) => continue,
                Some(Some(answered)) => return Ok(answered),
                None => {}
            }
            if let Outcome::Retry = outcome {
                if attempt < retries {
                    attempt += 1;
                    self.core.counters.borrow_mut().retries += 1;
                    continue;
                }
                self.error_ready("57P03", "the statement was refused for a moving range too many times; try again");
                return Ok(Outcome::Done { error: true });
            }
            let done = self.parses_done;
            self.after_extended(batch, target, done, matches!(outcome, Outcome::Done { error: false }));
            return Ok(outcome);
        }
    }

    /// The batch's shard, the statement names it uses without parsing them
    /// (with whether the batch itself parses them later), and the template
    /// text of the Bind that decided it.
    async fn decide_extended(
        &mut self,
        map: &ShardMap,
        batch: &[u8],
    ) -> Result<(u32, Vec<(String, bool)>, Option<Rc<str>>), (&'static str, String)> {
        // Statement texts as of each point in the batch: the last Parse of
        // a name is the one a later Bind means.
        let mut in_batch = Parses::default();
        let mut needs: Vec<(String, bool)> = Vec::new();
        // Each once, however often the batch names it.
        let mut needed: std::collections::HashSet<(&str, bool)> = Default::default();
        let mut routes: Vec<(u32, BatchText)> = Vec::new();
        // The route of each text of the batch's own, by where it is in the
        // batch: looked up, and its text copied for the decision, once,
        // however many Binds name it.
        let mut classified: HashMap<*const u8, Rc<route::Route>> = HashMap::new();
        let known = self.ends_on(batch).or_else(|| self.target_known());
        let home = self.core.shared.home(map);
        for (n, (t, m)) in pg::messages(batch).enumerate() {
            // A batch of many small messages leaves the core to the other
            // sessions on it now and then.
            if n % 1024 == 1023 {
                tokio::task::yield_now().await;
            }
            match t {
                b'P' => {
                    let (name, text) = pg::parse_parse(m).ok_or(("08P01", "malformed Parse message".to_string()))?;
                    if needed.insert((name, true)) {
                        needs.push((name.to_string(), true));
                    }
                    in_batch.put(name, text);
                }
                b'B' => {
                    let bind = pg::parse_bind(m).ok_or(("08P01", "malformed Bind message".to_string()))?;
                    let name = bind.statement;
                    let parsed = in_batch.get(name);
                    if parsed.is_none() {
                        if !self.statements.contains_key(name) {
                            return Err(("26000", format!("prepared statement \"{name}\" does not exist")));
                        }
                        if needed.insert((name, false)) {
                            needs.push((name.to_string(), false));
                        }
                    }
                    if known.is_some() {
                        // What the other shards have too is not one shard's.
                        if self.goes_alone()
                            && parsed.or_else(|| self.statements.get(name).map(|s| &*s.text)).is_some_and(crate::alone::of_the_server)
                        {
                            return Err(no_key());
                        }
                        continue;
                    }
                    let (text, template) = match parsed {
                        Some(t) => {
                            let r = match classified.get(&t.as_ptr()) {
                                Some(r) => r.clone(),
                                None => {
                                    let r = route::template(&self.core, &self.login.database, &self.schema, Source::Parse, t, home)
                                        .await
                                        .map_err(|e| ("08006", format!("the statement could not be classified: {e}")))?;
                                    if self.core.shared.cfg.schema_check {
                                        self.decided_by(Source::Parse, t.into(), r.clone());
                                    }
                                    classified.insert(t.as_ptr(), r.clone());
                                    r
                                }
                            };
                            (BatchText::Parsed(t), r.template.clone())
                        }
                        None => {
                            let (text, r) = self.stored_template(name, home).await?;
                            self.decided_by(Source::Parse, text.clone(), r.clone());
                            (BatchText::Stored(text), r.template.clone())
                        }
                    };
                    let shard = match template {
                        RouteTemplate::Param { index, family } => {
                            let block = bind.param(index as usize).and_then(|(bin, v)| route::param_block(bin, v, family));
                            match block {
                                Some(b) => map.shard_of_block(b),
                                None => return Err(no_key()),
                            }
                        }
                        RouteTemplate::Fixed { block } => map.shard_of_block(block),
                        RouteTemplate::Home => home,
                        RouteTemplate::Gather { tables } if self.core.shared.cfg.gather && self.login.pinned.is_none() => {
                            self.pending_gather = Some(tables);
                            return Err(("0A000", "a statement that gathers runs alone in its batch: Parse, Bind, Describe, Execute, Sync".into()));
                        }
                        RouteTemplate::Broadcast { small, merge, gather } if self.core.shared.cfg.gather && self.login.pinned.is_none() => {
                            if self.txn.status == b'I' && self.core.shared.cfg.broadcast_max_bytes > 0 {
                                self.pending_broadcast = Some((small, merge, gather));
                            } else {
                                self.pending_gather = Some(gather);
                            }
                            return Err(("0A000", "a statement that gathers runs alone in its batch: Parse, Bind, Describe, Execute, Sync".into()));
                        }
                        RouteTemplate::FanOut { merge, writes } => {
                            return match self.unrouted_target(merge, writes) {
                                Target::FanOut { merge, writes } => {
                                    self.pending_fanout = Some((merge, writes));
                                    Err(("0A000", "a statement without a route key fans out only alone in its batch: Parse, Bind, Describe, Execute, Sync".into()))
                                }
                                Target::Refuse { sqlstate, message } => Err((sqlstate, message)),
                                _ => Err(no_key()),
                            };
                        }
                        _ => return Err(no_key()),
                    };
                    routes.push((shard, text));
                }
                b'D' | b'C' => {
                    let b = pg::body(m);
                    if b.first() == Some(&b'S')
                        && let Some((name, _)) = pg::cstr(&b[1..])
                        && in_batch.get(name).is_none()
                        && t == b'D'
                        && self.statements.contains_key(name)
                        && needed.insert((name, false))
                    {
                        needs.push((name.to_string(), false));
                    }
                }
                _ => {}
            }
        }
        if let Some(s) = known {
            return Ok((s, needs, None));
        }
        // The block's rule, statement by statement (`within_block`).
        for (s, text) in routes.iter_mut() {
            *s = self.within_block(*s, text.as_str())?;
        }
        let Some(first) = routes.first().map(|(s, _)| *s) else {
            // A batch that only parses or describes: the block's shard, or
            // where the last statement went.
            let block = if self.txn.status != b'I' && !self.core.shared.cfg.two_phase { self.txn.shard } else { None };
            // ...or the home shard, for a statement on a table only that one
            // has; and wherever it goes, described from the schema there now.
            if let Some((shard, text)) = self.described_on(batch, home, block.or(self.last_shard).unwrap_or(home)).await {
                return Ok((shard, needs, Some(text)));
            }
            return Ok((block.or(self.last_shard).unwrap_or(home), needs, None));
        };
        if routes.iter().any(|(s, _)| *s != first) {
            self.core.counters.borrow_mut().refused_cross_shard += 1;
            return Err(("0A000", "the statements of one batch reach different shards; send a Sync between them".into()));
        }
        let text = routes.swap_remove(0).1.into_rc();
        Ok((first, needs, Some(text)))
    }

    /// Where a batch that only parses or describes goes: `usual`, unless its
    /// statement is one for the home shard. `None` when nothing in the batch
    /// is classified (no statement in it, or the shard could not say).
    async fn described_on(&mut self, batch: &[u8], home: u32, usual: u32) -> Option<(u32, Rc<str>)> {
        if !self.core.shared.cfg.schema_check || self.txn.status == b'E' {
            return None;
        }
        let mut first: Option<(u32, Rc<str>)> = None;
        for (t, m) in pg::messages(batch) {
            let (text, r) = match t {
                b'P' => {
                    let (_, text) = pg::parse_parse(m)?;
                    let text: Rc<str> = text.into();
                    let r = route::template(&self.core, &self.login.database, &self.schema, Source::Parse, &text, home).await.ok()?;
                    (text, r)
                }
                b'D' if pg::body(m).first() == Some(&b'S') => {
                    let (name, _) = pg::cstr(&pg::body(m)[1..])?;
                    if !self.statements.contains_key(name) {
                        continue;
                    }
                    self.stored_template(name, home).await.ok()?
                }
                _ => continue,
            };
            let shard = match r.template {
                RouteTemplate::Home if names_a_table(&text) => self.within_block(home, &text).unwrap_or(usual),
                _ => usual,
            };
            self.decided_by(Source::Parse, text.clone(), r);
            first.get_or_insert((shard, text));
        }
        first
    }

    /// The text and route template of a statement the client prepared
    /// earlier. The template is kept with the statement, so an execution
    /// neither copies nor hashes the text; it is looked up again after a
    /// schema change, or after a shard refuted a template on this core.
    async fn stored_template(&mut self, name: &str, home: u32) -> Result<(Rc<str>, Rc<route::Route>), (&'static str, String)> {
        let schema_epoch = self.core.shared.schema_epoch.load(std::sync::atomic::Ordering::Acquire);
        let refuted = self.core.refuted.get();
        let Some(stmt) = self.statements.get(name) else {
            return Err(("26000", format!("prepared statement \"{name}\" does not exist")));
        };
        if let Some(r) = &stmt.route
            && r.schema_epoch >= schema_epoch
            && r.refuted == refuted
            && r.route.generation == self.schema.generation()
        {
            self.core.counters.borrow_mut().template_hits += 1;
            return Ok((stmt.text.clone(), r.route.clone()));
        }
        let text = stmt.text.clone();
        let generation = stmt.generation;
        let route = route::template(&self.core, &self.login.database, &self.schema, Source::Parse, &text, home)
            .await
            .map_err(|e| ("08006", format!("the statement could not be classified: {e}")))?;
        // The epoch read before the lookup: a template classified under a
        // newer one is only looked up once more than it need be.
        if let Some(stmt) = self.statements.get_mut(name)
            && stmt.generation == generation
        {
            stmt.route = Some(StmtRoute { route: route.clone(), schema_epoch, refuted });
        }
        Ok((text, route))
    }

    /// The gateway's record of the client's statements after a batch ran:
    /// its shard took the first `done` of its Parses, and `ok` says that
    /// nothing of it failed.
    fn after_extended(&mut self, batch: &[u8], shard: u32, done: usize, ok: bool) {
        let mut left = done;
        for (t, m) in pg::messages(batch) {
            match t {
                b'P' => {
                    let Some((name, text)) = pg::parse_parse(m) else { continue };
                    if left == 0 {
                        // Refused, or behind an error: what comes after it was
                        // not done either. The unnamed statement ends with the
                        // attempt; a named one of before stays.
                        if name.is_empty() {
                            self.forget_statement(name);
                        }
                        break;
                    }
                    left -= 1;
                    if let Some(g) = self.keep_statement(m)
                        && let Some(vs) = self.vs.get_mut(&shard)
                    {
                        vs.parsed.insert(name.to_string(), g);
                    }
                    if ok
                        && let Some(ended) = deallocated(text)
                        && pg::messages(batch).any(|(t, _)| t == b'E')
                    {
                        self.deallocate(ended, Some(shard));
                    }
                }
                b'C' => {
                    if let Some((b'S', name)) = pg::parse_close(m) {
                        self.forget_statement(name);
                        if let Some(vs) = self.vs.get_mut(&shard) {
                            vs.parsed.remove(name);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    // ------------------------------------------------------------ copy

    async fn copy_data<S: AsyncWrite + Unpin>(&mut self, conn: &mut S, t: u8, msg: &[u8]) -> io::Result<Outcome> {
        if self.copy_split.is_some() {
            return self.copy_split_data(t, msg).await;
        }
        let Some(shard) = self.copy_shard else {
            // PostgreSQL ignores CopyData outside COPY, and so does this.
            return Ok(Outcome::Done { error: false });
        };
        // Its shard session is gone, and the COPY with it. Never sent to
        // another: that one is in no COPY and answers nothing.
        if !self.lives_on(shard) {
            return Ok(self.copy_lost(shard));
        }
        // Every CopyData is sent as it comes: rastcp frames it, and the
        // shard's reply to each is empty until CopyDone or CopyFail.
        let start = self.out.len();
        let outcome = self.run_on(conn, shard, msg, Vec::new(), None).await?;
        let lost = match outcome {
            Outcome::Retry => true,
            // Without its end, or with one that says it failed, a COPY stores
            // nothing. A CopyDone's outcome is not known.
            Outcome::Done { error: true } => matches!(t, b'd' | b'f') && !self.vs.contains_key(&shard),
            _ => false,
        };
        if lost {
            // One error, in place of the one that knew no better.
            self.out.truncate(start);
            return Ok(self.copy_lost(shard));
        }
        if t == b'd' && matches!(outcome, Outcome::Done { error: false }) {
            self.copy_shard = Some(shard);
        }
        Ok(outcome)
    }

    /// The answer to a COPY whose shard session went before its end.
    fn copy_lost(&mut self, shard: u32) -> Outcome {
        self.copy_shard = None;
        self.copy_extended = false;
        self.drop_vs(shard);
        self.core.counters.borrow_mut().down_08006 += 1;
        self.error_ready("08006", &format!("the connection to shard {shard} was lost during the COPY; nothing of it was stored"));
        Outcome::Done { error: true }
    }
}

/// What fails a block on a shard after the gateway refused a statement of it
/// ([`Session::settle_refusal`]). The comment is for who reads the shard's log.
const FAIL_BLOCK: &str = "SELECT 1/0 /* the gateway refused a statement of this transaction */";

/// The portal an Execute names to fail a batch on its shard: there is none.
const NO_PORTAL: &[u8] = b"rdb gateway: the batch failed";

fn firewall_refusal(database: &str) -> String {
    #[cfg(feature = "firewall")]
    return crate::firewall::refusal(database);
    #[cfg(not(feature = "firewall"))]
    format!("no access to database \"{database}\"")
}

/// One simple Query message per `(shard, sql)`.
fn query_each(work: &[(u32, String)]) -> Vec<(u32, Vec<u8>)> {
    work.iter()
        .map(|(s, sql)| {
            let mut q = vec![b'Q'];
            q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
            q.extend_from_slice(sql.as_bytes());
            q.push(0);
            (*s, q)
        })
        .collect()
}

/// The first error in a reply: its SQLSTATE and message.
fn first_error(reply: &[u8]) -> Option<(String, String)> {
    pg::messages(reply)
        .find(|(t, _)| *t == b'E')
        .map(|(_, m)| (pg::error_sqlstate(m).unwrap_or("XX000").to_string(), pg::error_message(m).unwrap_or_default()))
}

/// The clock in a `PREPARE TRANSACTION <clock>` answer; `None` without one.
fn prepared_clock(reply: &[u8]) -> Option<u64> {
    let (_, m) = pg::messages(reply).find(|(t, _)| *t == b'C')?;
    let (tag, _) = pg::cstr(pg::body(m))?;
    tag.strip_prefix("PREPARE TRANSACTION ")?.parse().ok().filter(|t| *t != 0)
}

/// Whether a reply carries a CommandComplete with exactly `tag`.
fn has_tag(reply: &[u8], tag: &str) -> bool {
    pg::messages(reply).any(|(t, m)| t == b'C' && pg::cstr(pg::body(m)).is_some_and(|(c, _)| c == tag))
}

/// A new global transaction id, `gateway-pid-n`: unique across gateways,
/// numbered in order so the deadlock detector can tell the youngest.
/// A reply that is only a `57P03` "fenced for a move" error (and its
/// ReadyForQuery): the statement was refused before it did anything.
fn fenced_for_a_move(reply: &[u8]) -> bool {
    let mut error = false;
    for (t, m) in pg::messages(reply) {
        match t {
            // The shard's message leads with its code; the code field may
            // carry it or not, depending on the path the error took.
            b'E' if pg::error_message(m).is_some_and(|e| e.contains("fenced for a move; retry after it")) => error = true,
            b'Z' | b'N' | b'S' => {}
            _ => return false,
        }
    }
    error
}

/// The texts that `batch` prepares.
fn parsed_texts(batch: &[u8]) -> impl Iterator<Item = &str> {
    pg::messages(batch).filter(|(t, _)| *t == b'P').filter_map(|(_, m)| pg::parse_parse(m)).map(|(_, text)| text)
}

/// What the named statements that `batch` prepares take of what a session
/// keeps.
fn named_cost(batch: &[u8]) -> usize {
    pg::messages(batch)
        .filter(|(t, _)| *t == b'P')
        .filter_map(|(_, m)| pg::cstr(pg::body(m)).map(|(name, _)| (name, m)))
        .filter(|(name, _)| !name.is_empty())
        .map(|(name, m)| parse_cost(name, m))
        .sum()
}

/// Whether a shard's whole reply is one RDB02 refusal and nothing that took
/// effect or reached the client as data: no CommandComplete, no row, no
/// COPY, no suspended portal. What a statement routed by a stale template
/// gets (`run_on`); safe to send again elsewhere.
fn refuted_before_effect(reply: &[u8]) -> bool {
    let mut refusals = 0;
    for (t, m) in pg::messages(reply) {
        match t {
            b'E' => {
                let coded = pg::error_sqlstate(m).is_some_and(|c| c.as_bytes() == rshard::NOT_OWNED);
                // The code field may carry the code or not, depending on
                // the path the error took; the message leads with it.
                let led = pg::error_message(m).is_some_and(|e| e.starts_with("RDB02:"));
                if !(coded || led) {
                    return false;
                }
                refusals += 1;
            }
            // ReadyForQuery, notices, parameter status; and the extended
            // protocol's ParseComplete, BindComplete, CloseComplete,
            // ParameterDescription, RowDescription and NoData.
            b'Z' | b'N' | b'S' | b'1' | b'2' | b'3' | b't' | b'T' | b'n' => {}
            _ => return false,
        }
    }
    refusals == 1
}

/// Whether `text` names a table (reads or writes one): a word FROM, INTO,
/// UPDATE, JOIN or TABLE outside comments. `SAVEPOINT a`, `SELECT 1` and
/// `SELECT now()` do not. One in quotes counts: a `DO` body is a string, behind
/// another statement too, and so is a query given to a function.
fn names_a_table(text: &str) -> bool {
    crate::split::words_in_quotes_too(text).any(|w| is_one_of(w, &["from", "into", "update", "join", "table"]))
}

/// The words of `text` outside its quotes and comments, read one at a time: a
/// statement can be very long.
fn sql_words(text: &str) -> impl Iterator<Item = &str> {
    crate::split::words(text).map(|(_, w)| w)
}

fn is_one_of(word: &str, words: &[&str]) -> bool {
    words.iter().any(|w| word.eq_ignore_ascii_case(w))
}

/// A read that takes no lock and changes nothing: SELECT, WITH, TABLE,
/// VALUES or SHOW, with no FOR UPDATE/SHARE and no data-changing word.
fn is_plain_read(text: &str) -> bool {
    reads_alone(|| sql_words(text))
}

/// [`is_plain_read`] of a statement's `words`.
fn reads_alone<'a, W: Iterator<Item = &'a str>>(words: impl Fn() -> W) -> bool {
    if !words().next().is_some_and(|w| is_one_of(w, &["select", "with", "table", "values", "show"])) {
        return false;
    }
    let mut after_for = false;
    for w in words() {
        let locks = after_for && is_one_of(w, &["update", "share", "no", "key"]);
        if locks || is_one_of(w, &["insert", "update", "delete", "merge", "truncate"]) {
            return false;
        }
        after_for = w.eq_ignore_ascii_case("for");
    }
    true
}

/// How long the gateway waits for a departed client's write in an open block
/// before it closes the shard's session: what a shard gives one without a
/// limit of its own.
const LEFT_WRITE_FOR: std::time::Duration = std::time::Duration::from_secs(60);

/// Whether `text` is a statement to finish though its client left, as its
/// shard decides it: no read, and nothing that is interpreted.
fn is_write(text: &str) -> bool {
    !is_plain_read(text)
        && sql_words(text)
            .next()
            .is_some_and(|w| !is_one_of(w, &["select", "table", "values", "do", "call", "explain", "fetch", "describe", "desc", "summarize"]))
}

pub(crate) fn next_global_txn(gateway: &str) -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let name: String = gateway.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').take(40).collect();
    format!("{name}-{}-{n}", std::process::id())
}

fn value_is_reset(text: &str) -> bool {
    text.trim_start().get(..5).is_some_and(|w| w.eq_ignore_ascii_case("reset"))
}

fn needs_key() -> Target {
    Target::Refuse { sqlstate: "0A000", message: "statement needs a route key in cluster mode".into() }
}

fn no_key() -> (&'static str, String) {
    ("0A000", "statement needs a route key in cluster mode".into())
}

/// The client's batch with the gateway's own Closes and Parses (`prepared`)
/// before it. The end of a COPY the batch begins with stays first: a shard
/// that is in the COPY takes any other message for the client giving it up.
fn put_batch(out: &mut Vec<u8>, prepared: &[u8], msgs: &[u8]) {
    let copy_end = match pg::messages(msgs).next() {
        Some((b'c' | b'f', m)) if !prepared.is_empty() => m.len(),
        _ => 0,
    };
    out.extend_from_slice(&msgs[..copy_end]);
    out.extend_from_slice(prepared);
    out.extend_from_slice(&msgs[copy_end..]);
}

fn push_close(out: &mut Vec<u8>, name: &str) {
    let mut b = vec![b'S'];
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    pg::put(out, b'C', &b);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A client that closed is noticed while its statement runs, whatever
    /// it sent before; one that is there is waited for. (Bytes left unread
    /// hide the end of the connection anywhere but on Linux.)
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_client_that_left_is_noticed() {
        use std::os::fd::AsFd;
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut watch = ClientWatch::new(rastcp::peer::PeerProbe::of(server.as_fd()));
        let soon = std::time::Duration::from_millis(1500);
        assert!(tokio::time::timeout(soon, watch.left()).await.is_err(), "the client is there");
        client.write_all(b"left unread").await.unwrap();
        drop(client);
        tokio::time::timeout(soon * 4, watch.left()).await.expect("the client left");
        assert!(tokio::time::timeout(soon, ClientWatch::default().left()).await.is_err(), "nobody to ask after");
    }

    /// The end of a COPY is the shard's next message, whatever the gateway
    /// prepares for the statements after it, and the answers to what it
    /// prepared are still told from the client's.
    #[test]
    fn a_parse_of_the_gateways_own_comes_after_the_end_of_a_copy() {
        let tags = |b: &[u8]| pg::messages(b).map(|(t, _)| t as char).collect::<String>();
        let mut prepared = Vec::new();
        push_close(&mut prepared, "s");
        pg::put(&mut prepared, b'P', b"s\0SELECT 1\0\0\0");
        let batch = |first: Option<u8>| {
            let mut b = Vec::new();
            if let Some(t) = first {
                let why: &[u8] = if t == b'f' { b"no\0" } else { b"" };
                pg::put(&mut b, t, why);
            }
            pg::put(&mut b, b'B', b"\0s\0\0\0\0\0\0\0");
            pg::encode_sync(&mut b);
            b
        };
        for (first, prepared, want) in [
            (Some(b'c'), &prepared[..], "cCPBS"),
            (Some(b'f'), &prepared[..], "fCPBS"),
            (None, &prepared[..], "CPBS"),
            (Some(b'c'), &[][..], "cBS"),
        ] {
            let mut out = Vec::new();
            put_batch(&mut out, prepared, &batch(first));
            assert_eq!(tags(&out), want);
        }

        let answered = |tags: &[u8]| {
            let mut filter = ReplyFilter::none();
            filter.skip.extend([b'3', b'1']);
            let mut reply = Vec::new();
            for t in tags {
                pg::put(&mut reply, *t, b"");
            }
            let mut out = Vec::new();
            filter.apply(&reply, &mut out);
            out
        };
        assert_eq!(tags(&answered(b"C312Z")), "C2Z", "the COPY's own answer first");
        assert_eq!(tags(&answered(b"EZ")), "EZ", "a COPY that failed");
    }

    #[test]
    fn a_departed_clients_write_is_told_from_a_query() {
        for text in ["INSERT INTO t VALUES (1)", "with x as (delete from t returning id) select id from x", "COMMIT", "UPDATE t SET a = 1"] {
            assert!(is_write(text), "{text}");
        }
        for text in ["SELECT 1", "SELECT * FROM t FOR UPDATE", "DO $$ BEGIN LOOP END LOOP; END $$", "CALL p()", "EXPLAIN ANALYZE SELECT 1", ""] {
            assert!(!is_write(text), "{text}");
        }
    }

    #[test]
    fn a_batchs_latest_parse_of_a_name_is_the_one_meant() {
        let names: Vec<String> = (0..200).map(|i| format!("s{i}")).collect();
        for n in [3, Parses::FEW, Parses::FEW + 1, 200] {
            let mut p = Parses::default();
            assert_eq!(p.get(""), None);
            p.put("", "unnamed");
            for name in &names[..n] {
                p.put(name, "first");
            }
            assert_eq!((p.get(""), p.get("s0"), p.get("s200")), (Some("unnamed"), Some("first"), None), "{n} names");
            p.put("s0", "again");
            p.put("", "unnamed again");
            assert_eq!((p.get(""), p.get("s0"), p.get("s1")), (Some("unnamed again"), Some("again"), Some("first")), "{n} names");
        }
    }

    #[test]
    fn a_batch_of_very_many_parses_is_read_in_time() {
        let names: Vec<String> = (0..300_000).map(|i| format!("statement_{i}")).collect();
        let began = std::time::Instant::now();
        let mut p = Parses::default();
        for name in &names {
            p.put(name, "x");
            assert!(p.get("never parsed").is_none());
        }
        // Looking through all of them each time took minutes.
        assert!(began.elapsed() < std::time::Duration::from_secs(20), "{:?}", began.elapsed());
    }

    #[test]
    fn a_login_tells_its_shard_whose_keys_it_was_proven_against() {
        let own = |n: &str, v: &str| (n.to_string(), v.to_string());
        let params = [own("application_name", "a"), own("RDB.Login_Epoch", "ffffffffffffffff")];
        assert_eq!(with_epoch(&params, Some(0x2a)), [own("application_name", "a"), own(LOGIN_EPOCH, "000000000000002a")], "the client's own is not passed on");
        assert_eq!(with_epoch(&params, None), [own("application_name", "a")]);
        assert!(with_epoch(&[own("RDB.report_state", "1")], None).is_empty(), "nor its asking for reports");
    }

    #[test]
    fn reads_and_table_statements_are_told_apart() {
        for read in ["SELECT * FROM stores", "with x as (select 1) select * from x", "TABLE t", "SHOW x"] {
            assert!(is_plain_read(read), "{read}");
        }
        for not in ["SELECT * FROM t FOR UPDATE", "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", "INSERT INTO t VALUES (1)", "SAVEPOINT a"] {
            assert!(!is_plain_read(not), "{not}");
        }
        assert!(names_a_table("SELECT * FROM t") && names_a_table("INSERT INTO t VALUES (1)") && names_a_table("update t set a = 1"));
        assert!(is_plain_read("-- update\rSELECT 'delete', \"insert\" FROM t /* /* */ for update */"));
        assert!(!is_plain_read("SELECT * FROM t -- a\rFOR /* b */ UPDATE"));
        assert!(names_a_table("DO $$ BEGIN UPDATE t SET a = 1; END $$") && !names_a_table("SAVEPOINT a /* from b */"));
        assert!(!names_a_table("SAVEPOINT a") && !names_a_table("SELECT 1") && !names_a_table("SELECT now()"));
    }

    /// Without two-phase commit, what a block on shard 2 does with a statement
    /// for the home shard.
    #[test]
    fn a_write_in_a_string_does_not_leave_its_block_unseen() {
        let mut s = session_of(crate::config::Config { two_phase: false, ..Default::default() }, None);
        (s.txn.status, s.txn.shard) = (b'T', Some(2));
        for sql in [
            "SELECT 1; DO $$ BEGIN UPDATE plans SET n = 1; END $$",
            "DO $$ BEGIN UPDATE plans SET n = 1; END $$",
            "SELECT run('UPDATE plans SET n = 1')",
            "UPDATE plans SET n = 1",
        ] {
            assert_eq!(s.within_block(0, sql).unwrap_err().0, "0A000", "{sql}");
        }
        for (sql, on) in [("SELECT n FROM plans -- update\r", 0), ("SELECT count_of('SELECT 1 FROM plans')", 0), ("SAVEPOINT a -- from", 2), ("SELECT 1", 2)] {
            assert_eq!(s.within_block(0, sql).unwrap(), on, "{sql}");
        }
    }

    #[test]
    fn only_a_lone_rdb02_refusal_is_sent_again() {
        let foreign = "RDB02: statement reaches ranges not on this shard: partition 65 of \"orders\" covers [0x5555555555550000, 0x10000000000000000), which this shard does not own (FOREIGN): the statement reached another shard's rows";
        let reply = |build: &dyn Fn(&mut Vec<u8>)| {
            let mut b = Vec::new();
            build(&mut b);
            pg::ready(&mut b, b'I');
            b
        };
        // The refusal alone, by its code field or by its message.
        assert!(refuted_before_effect(&reply(&|b| pg::error(b, "ERROR", "RDB02", foreign))));
        assert!(refuted_before_effect(&reply(&|b| pg::error(b, "ERROR", "XX000", foreign))));
        // An extended batch's Parse and Bind ran before it: still nothing done.
        assert!(refuted_before_effect(&reply(&|b| {
            b.extend_from_slice(&[b'1', 0, 0, 0, 4, b'2', 0, 0, 0, 4]);
            pg::error(b, "ERROR", "RDB02", foreign);
        })));
        // Another error, or something that completed first, is the client's.
        assert!(!refuted_before_effect(&reply(&|b| pg::error(b, "ERROR", "23505", "duplicate key"))));
        assert!(!refuted_before_effect(&reply(&|b| {
            pg::command_complete(b, "INSERT 0 1");
            pg::error(b, "ERROR", "RDB02", foreign);
        })));
        assert!(!refuted_before_effect(&reply(&|_| {})));
    }

    #[test]
    fn gateway_local_statements_are_told_apart() {
        assert!(matches!(local_of("BEGIN"), Local::Begin));
        assert!(matches!(local_of("commit;"), Local::End { commit: true }));
        assert!(matches!(local_of("ROLLBACK"), Local::End { commit: false }));
        // ROLLBACK TO is a savepoint's, not the block's end.
        assert!(matches!(local_of("ROLLBACK TO SAVEPOINT s"), Local::Routed));
        assert!(matches!(local_of("SET LOCAL rdb.route_key = 42"), Local::SetRouteKey { local: true, value: Some(ref v) } if v == "42"));
        assert!(matches!(local_of("SET rdb.route_key TO DEFAULT"), Local::SetRouteKey { local: false, value: None }));
        assert!(matches!(local_of("SET search_path = x"), Local::SessionSet));
        assert!(matches!(local_of("SET LOCAL statement_timeout = 5"), Local::SetLocal));
        assert!(matches!(local_of("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"), Local::Routed));
        assert!(matches!(local_of("LISTEN Ch"), Local::Listen(ref c) if c == "ch"));
        assert!(matches!(local_of("LISTEN \"Ch\""), Local::Listen(ref c) if c == "Ch"));
        assert!(matches!(local_of("UNLISTEN *"), Local::Unlisten(None)));
        assert!(matches!(local_of("NOTIFY ch, 'x'"), Local::Routed), "NOTIFY runs on a shard");
        // Comments, quotes and line ends are read as a shard reads them.
        assert!(matches!(local_of("-- a\rCOMMIT/* /* */ b */; -- c"), Local::End { commit: true }));
        assert!(matches!(local_of("ROLLBACK -- to a"), Local::End { commit: false }));
        assert!(matches!(local_of("-- a COMMIT"), Local::Routed));
        assert!(matches!(local_of("/* /* */ COMMIT */ SELECT 1"), Local::Routed));
        assert!(matches!(local_of("COMMIT /* a"), Local::Routed));
        assert!(matches!(local_of("BEGIN -- a\r; SELECT 1"), Local::Routed));
        assert!(matches!(local_of("SET app.x = 'a;b'"), Local::SessionSet));
        assert!(matches!(local_of("SET LOCAL\tapp.x = 1"), Local::SetLocal));
        assert!(matches!(local_of("SET rdb.route_key = 42 -- it"), Local::SetRouteKey { local: false, value: Some(ref v) } if v == "42"));
        assert!(matches!(local_of("SET \"rdb.route_key\" TO'a;b'"), Local::SetRouteKey { local: false, value: Some(ref v) } if v == "'a;b'"));
        assert_eq!(setting_name("/* a */ SET/**/SESSION\n\"Work_mem\" = 1"), "work_mem");
        // Two statements are forwarded whole, never half answered here.
        assert!(matches!(local_of("BEGIN; SELECT 1"), Local::Routed));
        assert!(matches!(local_of("SELECT 1"), Local::Routed));
    }

    #[test]
    fn a_long_statement_is_told_apart_by_its_first_words() {
        let tail = "x ".repeat(100_000);
        assert!(matches!(local_of(&format!("begin {tail}")), Local::Begin));
        assert!(matches!(local_of(&format!("SET search_path = {tail}")), Local::SessionSet));
        assert!(matches!(local_of(&format!("LISTEN {tail}")), Local::Routed));
        assert!(matches!(local_of(&format!("SHOW gateway {tail}")), Local::Routed));
        assert!(matches!(local_of(&format!("RESET {}", "y".repeat(100_000))), Local::SessionSet));
        assert!(matches!(local_of("SET \u{e9}\u{e9}\u{e9}\u{e9}\u{e9} = 1"), Local::SessionSet));
        let words = first_words(&tail, 4);
        assert!(words.len() == 4 && words.capacity() <= 8, "no more is read than asked for");
        assert_eq!(first_words(&format!("SHOW {}", "z".repeat(1000)), 4), ["show", "?"]);
        assert!(says_chain("COMMIT AND Chain") && !says_chain("COMMIT"));
        assert!(!says_chain("COMMIT AND NO CHAIN") && !says_chain("COMMIT -- chain") && says_chain("COMMIT AND -- no\r CHAIN"));
    }

    #[test]
    fn a_setting_given_again_is_kept_once() {
        let msg = |sql: &str| query_each(&[(0, sql.to_string())]).remove(0).1;
        let mut s = Settings::default();
        let mut most = 0;
        for i in 0..1000 {
            for sql in [format!("SET search_path = s{i:04}"), format!("set session Work_mem to '{i:04}'"), format!("SET TIME ZONE '{i:04}'")] {
                s.put(setting_name(&sql), &msg(&sql));
            }
            if i == 0 {
                most = s.bytes;
            }
        }
        assert_eq!((s.by_name.len(), s.bytes), (3, most));
        s.put(setting_name("RESET work_mem;"), &msg("RESET work_mem;"));
        let all = s.messages();
        let said: Vec<_> = pg::messages(&all).filter_map(|(_, m)| pg::parse_query(m)).collect();
        assert_eq!(said, ["SET search_path = s0999", "SET TIME ZONE '0999'", "RESET work_mem;"]);
        // How strings are read is said behind all that was read before it.
        let mut prepared = Settings::default();
        prepared.put("q".into(), &msg("PREPARE q AS SELECT 'a\\b'"));
        s.put(crate::strings::NAME.into(), &msg("SET standard_conforming_strings = off"));
        s.put(setting_name("SET app.a = 1"), &msg("SET app.a = 1"));
        let all = replayed(&s, Some(&prepared));
        let said: Vec<_> = pg::messages(&all).filter_map(|(_, m)| pg::parse_query(m)).skip(3).collect();
        assert_eq!(said, ["SET app.a = 1", "PREPARE q AS SELECT 'a\\b'", "SET standard_conforming_strings = off"]);
        s.clear();
        assert!(s.is_empty() && s.bytes == 0);
    }

    #[test]
    fn a_kept_statement_gives_its_parse_back() {
        let mut m = Vec::new();
        pg::encode_parse(&mut m, "s1", "SELECT $1", &[23, 25]);
        let (name, stmt) = Stmt::of(&m, 1).expect("a Parse message");
        assert_eq!((name, &*stmt.text), ("s1", "SELECT $1"));
        assert_eq!(stmt.parse(name), m);
        assert!(stmt.cost > m.len());
    }

    #[test]
    fn a_deallocate_names_what_it_ends() {
        assert_eq!(deallocated("DEALLOCATE s1;"), Some(Some("s1".into())));
        assert_eq!(deallocated("deallocate prepare \"S 1\""), None, "not one word: kept, which costs memory alone");
        assert_eq!(deallocated("deallocate PREPARE \"S1\""), Some(Some("S1".into())));
        assert_eq!(deallocated("DEALLOCATE ALL"), Some(None));
        assert_eq!(deallocated("-- a\rDEALLOCATE/* b */s1 -- c"), Some(Some("s1".into())));
        assert_eq!(deallocated("SELECT 1"), None);
    }

    fn session(cfg: crate::config::Config) -> Session {
        session_of(cfg, Some(0))
    }

    pub(crate) fn session_of(cfg: crate::config::Config, pinned: Option<u32>) -> Session {
        let shared = std::sync::Arc::new(crate::probe_shared(cfg));
        shared.hooks.limits.set_shares(crate::limits::Shares { messages: 64 << 20, replies: 4 << 20, kept: 4 << 20 });
        let slot = shared.hooks.limits.of("kept_db").session().unwrap();
        let login = Login {
            database: "kept_db".into(),
            role: "ana".into(),
            params: Vec::new(),
            pinned,
            cancel: Default::default(),
            route: None,
            #[cfg(feature = "firewall")]
            firewall: None,
            slot,
            since: 0,
            epoch: None,
        };
        Session::new(Rc::new(Core::new(0, shared)), login)
    }

    fn parse(name: &str, bytes: usize) -> Vec<u8> {
        let mut m = Vec::new();
        pg::encode_parse(&mut m, name, &format!("SELECT '{}'", "x".repeat(bytes)), &[]);
        m
    }

    #[test]
    fn what_a_session_keeps_is_counted_and_bounded() {
        let mut cfg = crate::config::Config::default();
        cfg.session_memory = 2 << 20;
        let mut s = session(cfg);
        let used = |s: &Session| s.login.slot.limit().kept().used();
        s.after_extended(&parse("small", 100), 0, 1, true);
        assert_eq!(used(&s), 0, "a little is not counted");
        // The shard took the first of two: the second is not kept.
        let mut two = parse("a", 500 << 10);
        two.extend_from_slice(&parse("b", 500 << 10));
        s.after_extended(&two, 0, 1, false);
        assert!(s.statements.contains_key("a") && !s.statements.contains_key("b"));
        assert!(used(&s) >= 500 << 10 && used(&s) < 700 << 10, "{}", used(&s));
        // One more of 2 MiB is over what a session may keep.
        assert_eq!(s.room_to_keep(2 << 20).unwrap_err().0, "54000");
        assert!(s.room_to_keep(1 << 20).is_ok());
        // Its database's part is taken by others.
        let limit = s.login.slot.limit().clone();
        let mut others = pg::Held::new(&s.core.shared.large).sharing(limit.kept()).lasting();
        let kept = s.kept_bytes();
        assert!(s.count_kept(kept) && others.hold(3 << 20));
        assert_eq!(s.room_to_keep(1 << 20).unwrap_err().0, "53200");
        // An unnamed one runs all the same, and is not kept.
        s.after_extended(&parse("", 1 << 20), 0, 1, true);
        assert!(!s.statements.contains_key(""));
        drop(others);
        s.after_extended(&parse("", 1 << 20), 0, 1, true);
        assert!(s.statements.contains_key(""));
        // A failed attempt ends the unnamed statement.
        s.after_extended(&parse("", 10), 0, 0, false);
        assert!(!s.statements.contains_key(""));
        s.vs.insert(0, VSession { id: 1, connection: 0, parsed: HashMap::from([("a".to_string(), 1)]), backend_key: Default::default(), pin: None, told: s.core.told(1), named: Named::No });
        s.after_extended(&parse("", 10), 0, 1, true);
        s.deallocate(None, Some(1));
        assert!(!s.statements.contains_key("a") && s.statements.contains_key(""), "the unnamed one stays");
        assert_eq!(s.vs[&0].parsed.len(), 2, "another shard's names stay noted");
        s.deallocate(None, Some(0));
        assert!(s.vs[&0].parsed.is_empty(), "names that ended are not kept");
        s.forget_statement("");
        let kept = s.kept_bytes();
        assert!(kept == 0 && s.count_kept(kept));
        assert_eq!(used(&s), 0, "all given back");
        // Its drop would close this one on its shard, which takes a runtime.
        s.vs.clear();
    }

    /// What a client that left did not read is counted once: a later flush is
    /// no answer without a request.
    #[tokio::test]
    async fn answers_a_client_left_behind_are_not_counted_again() {
        let mut s = session(Default::default());
        s.owed.ask(b'Q');
        pg::command_complete(&mut s.out, "SELECT 1");
        pg::ready(&mut s.out, b'I');
        let (mut ours, theirs) = tokio::io::duplex(64);
        drop(theirs);
        assert!(s.flush(&mut ours).await.is_err());
        assert!(s.out.is_empty() && s.writing);
        s.flush(&mut ours).await.unwrap();
        assert!(!s.unsound);
    }

    /// `s` on shard 0, which said `reports` of its session there.
    fn on_shard(s: &mut Session, reports: &[(&'static str, String)]) {
        if !s.vs.contains_key(&0) {
            let told = s.core.told(1);
            s.vs.insert(0, VSession { id: 1, connection: 7, parsed: HashMap::new(), backend_key: 0, pin: None, told, named: Named::No });
        }
        s.core.tell(1, reports);
        s.take_reports();
    }

    fn said(settings: &Settings) -> Vec<String> {
        let all = settings.messages();
        pg::messages(&all).map(|(_, m)| pg::parse_query(m).unwrap().to_string()).collect()
    }

    #[test]
    fn a_setting_is_kept_whatever_statement_set_it() {
        let mut s = session(Default::default());
        let set = |v: &str| (rshard::SESSION_SET, v.to_string());
        s.session_sets.put("app.org".into(), &query_message("SET app.org TO 'old'"));
        s.session_sets.put("characteristics as transaction read only".into(), &query_message("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"));
        on_shard(&mut s, &[set("app.org=o'neil=7"), set("role=ana"), set("default_transaction_read_only=on"), set("bad name=1")]);
        assert_eq!(
            said(&s.session_sets),
            [
                "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
                "SET app.org = 'o''neil=7'",
                "SET role = 'ana'",
                "SET default_transaction_read_only = 'on'"
            ]
        );
        // Back to their defaults, under every name they were recorded by.
        s.session_sets.put("authorization".into(), &query_message("SET SESSION AUTHORIZATION bob"));
        on_shard(&mut s, &[set("default_transaction_read_only"), set("role")]);
        assert_eq!(said(&s.session_sets), ["SET app.org = 'o''neil=7'"]);
        assert!(!s.state_lost(), "all of it can be given again");
        on_shard(&mut s, &[set("app.org")]);
        assert_eq!(s.kept_bytes(), 0);
        s.vs.clear();
    }

    /// What a shard says of `standard_conforming_strings` is kept for the
    /// next session there, and passed on to the client.
    #[tokio::test]
    async fn how_strings_are_read_is_kept_and_told() {
        let mut s = session(Default::default());
        on_shard(&mut s, &[(rshard::SESSION_SET, "standard_conforming_strings=off".to_string())]);
        assert_eq!(said(&s.session_sets), ["SET standard_conforming_strings = 'off'"]);
        assert_eq!(s.vs[&0].told.setting(crate::strings::NAME), None, "taken");
        s.core.tell(1, &[(rshard::SESSION_SET, "standard_conforming_strings".to_string())]);
        assert_eq!(s.vs[&0].told.setting(crate::strings::NAME).as_deref(), Some(""));
        s.vs.clear();
        let types = |s: &Session| pg::messages(&s.out).map(|(t, _)| t).collect::<Vec<u8>>();
        assert_eq!(types(&s), [b'S']);
        s.out.clear();
        let mut client = tokio::io::sink();
        // Refused before anything of it runs, in a batch too.
        let asked = "SET rdb.unrouted = 'a\\'; DELETE FROM t WHERE a = '";
        assert!(matches!(s.query(&mut client, &query_message(asked)).await.unwrap(), Outcome::Done { error: true }));
        let (_, e) = pg::messages(&s.out).next().unwrap();
        assert_eq!(pg::error_sqlstate(e), Some("0A000"));
        s.out.clear();
        let mut batch = Vec::new();
        pg::encode_parse(&mut batch, "", "SELECT 'a\\'", &[]);
        pg::put(&mut batch, b'S', &[]);
        assert!(matches!(s.batch(&mut client, &mut batch, true).await.unwrap(), Outcome::Done { error: true }));
        assert_eq!(types(&s), [b'E', b'Z']);
    }

    #[test]
    fn a_prepared_statement_is_kept_for_the_shard_it_is_on() {
        let mut s = session(Default::default());
        let prepared = |name: &str, text: &str| (rshard::SESSION_PREPARED, rshard::prepared_report(name, text));
        on_shard(&mut s, &[prepared("q", "PREPARE \"q\" AS SELECT 1"), prepared("w", "PREPARE \"w\" AS SELECT 2")]);
        assert_eq!(said(&s.sql_prepared[&0]), ["PREPARE \"q\" AS SELECT 1", "PREPARE \"w\" AS SELECT 2"]);
        assert!(s.kept_bytes() > 0);
        on_shard(&mut s, &[prepared("q", "")]);
        assert_eq!(said(&s.sql_prepared[&0]), ["PREPARE \"w\" AS SELECT 2"]);
        on_shard(&mut s, &[prepared("w", "")]);
        assert!(s.sql_prepared.is_empty() && s.kept_bytes() == 0);
        // One there is no room for: a session that lacks it cannot stand in.
        let mut small = crate::config::Config::default();
        small.session_memory = 4096;
        let mut t = session(small);
        on_shard(&mut t, &[prepared("big", &format!("PREPARE big AS SELECT '{}'", "x".repeat(8192)))]);
        assert!(t.sql_prepared.is_empty() && t.bound.contains_key(&0));
        t.discarded();
        assert!(!t.state_lost(), "DISCARD ALL: there is nothing to lose");
        s.vs.clear();
        t.vs.clear();
    }

    #[test]
    fn a_session_whose_state_is_gone_is_told_and_not_answered() {
        let mut s = session(Default::default());
        let state = |v: &str| (rshard::SESSION_STATE, v.to_string());
        on_shard(&mut s, &[state("t")]);
        assert!(s.with_state.is_some());
        // (Shard 0 has no link here: its connection is gone.)
        assert!(s.state_lost());
        s.error_ready("57P01", "anything");
        assert!(s.ended);
        let types: Vec<u8> = pg::messages(&s.out).map(|(t, _)| t).collect();
        assert_eq!(types, [b'E'], "no ReadyForQuery: the session is over");
        let (_, e) = pg::messages(&s.out).next().unwrap();
        assert_eq!((pg::error_sqlstate(e), pg::error_message(e).as_deref()), (Some("57P01"), Some(STATE_LOST)));
        // Dropped by its client before the restart: nothing was lost.
        let mut s2 = session(Default::default());
        on_shard(&mut s2, &[state("tl")]);
        on_shard(&mut s2, &[state("")]);
        assert!(!s2.state_lost() && s2.with_state.is_none());
        s.vs.clear();
        s2.vs.clear();
    }

    /// What a write did on other shards is said along with the loss.
    #[test]
    fn a_loss_does_not_hide_what_was_applied() {
        let mut s = session(Default::default());
        on_shard(&mut s, &[(rshard::SESSION_STATE, "t".to_string())]);
        s.error_ready("57P01", &format!("shard 0: {STATE_LOST}; the write already applied on shards [1] and is not undone there"));
        let (_, e) = pg::messages(&s.out).next().unwrap();
        assert!(pg::error_message(e).is_some_and(|m| m.contains("applied on shards [1]")));
        s.vs.clear();
    }

    /// The parts of a transaction that is prepared are told its outcome,
    /// although the client's state on one shard is gone.
    #[tokio::test]
    async fn a_loss_does_not_keep_a_decided_commit_from_its_parts() {
        let mut s = session(Default::default());
        on_shard(&mut s, &[(rshard::SESSION_STATE, "t".to_string())]);
        s.txn.status = b'T';
        assert_eq!(s.ensure_vs(0).await.unwrap_err().0, "57P01");
        s.settling = true;
        assert!(s.ensure_vs(0).await.is_err_and(|(code, _)| code != "57P01"), "asked of the shard, which is not there");
        s.end_txn();
        assert_eq!(s.ensure_vs(0).await.unwrap_err().0, "57P01");
        s.vs.clear();
    }

    /// Without a shard anywhere: its session is gone, and nothing is left to
    /// discard.
    #[tokio::test]
    async fn a_discard_all_of_a_session_that_is_gone_is_done() {
        let mut s = session(Default::default());
        on_shard(&mut s, &[(rshard::SESSION_SET, "app.org=7".to_string()), (rshard::SESSION_STATE, "l".to_string())]);
        let mut client = tokio::io::sink();
        let text = "DISCARD ALL";
        let outcome = s.everywhere(&mut client, &query_message(text), text, true).await.unwrap();
        assert!(matches!(outcome, Outcome::Done { error: false }));
        let types: Vec<u8> = pg::messages(&s.out).map(|(t, _)| t).collect();
        assert_eq!(types, [b'C', b'Z']);
        assert!(s.session_sets.is_empty() && s.vs.is_empty() && !s.state_lost());
    }

    /// A COPY split by shard is not said to be done without a shard's part.
    #[tokio::test]
    async fn a_split_copy_that_lost_a_shard_is_not_done() {
        let mut s = session(Default::default());
        on_shard(&mut s, &[]);
        s.copy_split = Some(crate::copysplit::Split {
            copy: crate::copysplit::parse("COPY t FROM STDIN").unwrap().unwrap(),
            statement: "COPY t FROM STDIN".into(),
            key: 0,
            family: rasterizeddb_router::KeyFamily::Integer,
            rows: crate::copysplit::Rows::new(),
            header_line: None,
            header_pending: false,
            buffers: Default::default(),
            opened: vec![0],
            atomic: false,
            implicit: false,
            failure: None,
            columns: 1,
            broadcast: false,
        });
        let mut end = Vec::new();
        pg::put(&mut end, b'c', b"");
        s.copy_data(&mut tokio::io::sink(), b'c', &end).await.unwrap();
        let answers: Vec<(u8, Option<&str>)> = pg::messages(&s.out).map(|(t, m)| (t, pg::error_sqlstate(m).filter(|_| t == b'E'))).collect();
        assert_eq!(answers, [(b'E', Some("08006")), (b'Z', None)]);
        s.vs.clear();
    }

    #[tokio::test]
    async fn a_copy_whose_shard_is_gone_is_answered_once() {
        let mut s = session(Default::default());
        on_shard(&mut s, &[]);
        s.copy_shard = Some(0);
        let mut client = tokio::io::sink();
        let mut rows = Vec::new();
        pg::put(&mut rows, b'd', b"1\n");
        for _ in 0..3 {
            s.copy_data(&mut client, b'd', &rows).await.unwrap();
        }
        let mut end = Vec::new();
        pg::put(&mut end, b'c', b"");
        s.copy_data(&mut client, b'c', &end).await.unwrap();
        let answers: Vec<(u8, Option<&str>)> = pg::messages(&s.out).map(|(t, m)| (t, pg::error_sqlstate(m).filter(|_| t == b'E'))).collect();
        assert_eq!(answers, [(b'E', Some("08006")), (b'Z', None)]);
    }
}

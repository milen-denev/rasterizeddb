//! What a session's settings go back to when a transaction ends, and
//! `set_config(name, value, is_local)` in a `SELECT` that reads no
//! relation: beside other items, under an alias, and with any expression or
//! bound parameter as an argument (`SELECT set_config('app.org', $1,
//! true)`, which is how a pool gives a transaction the value a row-level
//! security policy reads: `SET LOCAL` takes no parameter).
//!
//! The settings are part of the transaction, as in PostgreSQL: a `ROLLBACK`
//! undoes every `SET` of the block, `ROLLBACK TO` those after the savepoint,
//! a failed statement its own, and a `SET LOCAL` ends with its block.
//! [`SettingsUndo`] is the record of it, taken at the first change.
//!
//! Each call is run in the order written, as the `SET` it is, and the
//! statement goes on with the value it answered in its place. The arguments
//! are computed by the session's own statement path, with its rights. A call
//! that PostgreSQL might not evaluate (in a `CASE`, …) is refused before
//! anything is set.
//!
//! Over a relation a call runs once per row. With constant arguments every
//! row sets the same value, so it is run once when there is a row at all, and
//! every row answers it ([`Over`]): how pgAdmin sets `bytea_output` and
//! Adminer the `search_path`. With any other argument it is refused.

use super::*;
use crate::core::rql::lock_set::{self, Tok};
use std::ops::Range;

type Failure = (String, String);

/// Every setting of a session that ends or goes back with a transaction,
/// the role `SET ROLE` named included.
#[derive(Clone)]
pub(super) struct Settings {
    values: HashMap<String, String>,
    default_isolation: IsolationLevel,
    default_read_only: bool,
    statement_timeout_ms: Option<u64>,
    lock_timeout_ms: Option<u64>,
    statement_memory: Option<u64>,
    partition_trace: bool,
    synchronous_commit: Option<bool>,
    idle_in_transaction_timeout: Duration,
    idle_session_timeout: Duration,
    shape_change: ShapeChangeMode,
    principal: Principal,
    session_user: Option<Principal>,
}

impl Settings {
    pub(super) fn of(state: &SessionState) -> Self {
        // In a `SECURITY DEFINER` body the session is its owner, which is no
        // setting: put back after it, the caller stayed the owner.
        let (principal, session_user) = match &state.definer_caller {
            Some(caller) => caller.clone(),
            None => (state.principal.clone(), state.session_user.clone()),
        };
        Self {
            values: state.settings.clone(),
            default_isolation: state.default_isolation,
            default_read_only: state.default_read_only,
            statement_timeout_ms: state.statement_timeout_ms,
            lock_timeout_ms: state.lock_timeout_ms,
            statement_memory: state.statement_memory,
            partition_trace: state.partition_trace,
            synchronous_commit: state.synchronous_commit,
            idle_in_transaction_timeout: state.idle_in_transaction_timeout,
            idle_session_timeout: state.idle_session_timeout,
            shape_change: state.shape_change,
            principal,
            session_user,
        }
    }

    /// Whether `key` (as [`change_of`] names it) is the same in both.
    pub(super) fn agrees(&self, other: &Settings, key: &str) -> bool {
        let who = |p: &Option<Principal>| p.as_ref().map(|p| p.name.clone());
        match key {
            "role" | "session_authorization" => {
                self.principal.name == other.principal.name && who(&self.session_user) == who(&other.session_user)
            }
            "default_transaction_isolation" => self.default_isolation == other.default_isolation,
            "default_transaction_read_only" => self.default_read_only == other.default_read_only,
            "statement_timeout" => self.statement_timeout_ms == other.statement_timeout_ms,
            "lock_timeout" => self.lock_timeout_ms == other.lock_timeout_ms,
            "statement_memory" => self.statement_memory == other.statement_memory,
            "partition_trace" => self.partition_trace == other.partition_trace,
            "synchronous_commit" => self.synchronous_commit == other.synchronous_commit,
            "idle_in_transaction_session_timeout" => self.idle_in_transaction_timeout == other.idle_in_transaction_timeout,
            "idle_session_timeout" => self.idle_session_timeout == other.idle_session_timeout,
            ShapeChangeMode::SETTING => self.shape_change == other.shape_change,
            key => self.values.get(key) == other.values.get(key),
        }
    }

    /// Whether every setting is the same in both.
    pub(super) fn same_as(&self, other: &Settings) -> bool {
        const APART: [&str; 11] = [
            "role", "default_transaction_isolation", "default_transaction_read_only", "statement_timeout", "lock_timeout",
            "statement_memory", "partition_trace", "synchronous_commit", "idle_in_transaction_session_timeout",
            "idle_session_timeout", ShapeChangeMode::SETTING,
        ];
        self.values == other.values && APART.iter().all(|key| self.agrees(other, key))
    }

    /// Takes the setting `key` (as [`change_of`] names it) from `from`.
    pub(super) fn take(&mut self, from: Settings, key: &str) {
        match key {
            "discard all" => *self = from,
            // `RESET ALL` leaves the role, as PostgreSQL's does.
            "all" => {
                let role = (self.principal.clone(), self.session_user.clone());
                *self = from;
                (self.principal, self.session_user) = role;
            }
            "role" | "session_authorization" => {
                self.principal = from.principal;
                self.session_user = from.session_user;
            }
            "default_transaction_isolation" => self.default_isolation = from.default_isolation,
            "default_transaction_read_only" => self.default_read_only = from.default_read_only,
            "statement_timeout" => self.statement_timeout_ms = from.statement_timeout_ms,
            "lock_timeout" => self.lock_timeout_ms = from.lock_timeout_ms,
            "statement_memory" => self.statement_memory = from.statement_memory,
            "partition_trace" => self.partition_trace = from.partition_trace,
            "synchronous_commit" => self.synchronous_commit = from.synchronous_commit,
            "idle_in_transaction_session_timeout" => self.idle_in_transaction_timeout = from.idle_in_transaction_timeout,
            "idle_session_timeout" => self.idle_session_timeout = from.idle_session_timeout,
            ShapeChangeMode::SETTING => self.shape_change = from.shape_change,
            key => match from.values.get(key) {
                Some(value) => {
                    self.values.insert(key.to_string(), value.clone());
                }
                None => {
                    self.values.remove(key);
                }
            },
        }
    }
}

/// What the settings go back to at the end of a block, or of a statement
/// outside one: `before` when it is undone, `kept` when it commits, which
/// holds what a plain `SET` changed and not what a `SET LOCAL` did.
pub(super) struct SettingsUndo {
    pub(super) before: Settings,
    kept: Settings,
}

/// The settings at a savepoint, and what a commit kept of them there;
/// `None` when nothing had been changed yet.
pub(super) type SettingsMark = Option<Box<(Settings, Settings)>>;

impl SessionState {
    /// Records the settings as they are, before the first change a block
    /// (or a statement outside one) makes to them.
    pub(super) fn keep_settings(&mut self) {
        if self.settings_scope && self.settings_undo.is_none() {
            let now = Settings::of(self);
            self.settings_undo = Some(Box::new(SettingsUndo { before: now.clone(), kept: now }));
        }
        if self.transaction.as_ref().is_some_and(|t| t.settings.is_none()) {
            let before = Settings::of(self);
            // A block a statement opened for itself goes on from what the
            // statement keeps, so its commit makes no `SET LOCAL` last.
            let kept = self.settings_undo.as_ref().map_or_else(|| before.clone(), |undo| undo.kept.clone());
            if let Some(t) = self.transaction.as_mut() {
                t.settings = Some(Box::new(SettingsUndo { before, kept }));
            }
        }
    }

    /// What a commit keeps of the settings, once one was changed.
    pub(super) fn settings_kept(&self) -> Option<&Settings> {
        let undo = match self.transaction.as_ref() {
            Some(t) => t.settings.as_ref(),
            None => self.settings_undo.as_ref(),
        };
        undo.map(|undo| &undo.kept)
    }

    /// The setting `key` was changed for the session: its value now outlives
    /// the commit. A session variable of MySQL or SQL Server is no part of
    /// the transaction, so for their front ends it outlives a rollback too
    /// (they go on taking it for set).
    pub(super) fn note_session_setting(&mut self, key: &str) {
        let now = Settings::of(self);
        let outlives = crate::core::rql::assignment::IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false)
            || self.settings.get(crate::core::rql::assignment::IMPLICIT_PARAMETER).is_some_and(|v| v == "on");
        if outlives && let Some(t) = self.transaction.as_mut() {
            for mark in t.savepoints.iter_mut().filter_map(|sp| sp.settings.as_deref_mut()) {
                mark.0.take(now.clone(), key);
                mark.1.take(now.clone(), key);
            }
        }
        let undo = match self.transaction.as_mut() {
            Some(t) => t.settings.as_mut(),
            None => self.settings_undo.as_mut(),
        };
        if let Some(undo) = undo {
            if outlives {
                undo.before.take(now.clone(), key);
            }
            undo.kept.take(now, key);
        }
    }

    /// Whether a `SET LOCAL` of `key` just run is there to be read back: in a
    /// block, or in a statement outside one for a parameter that is kept
    /// ([`Settings`]). One that is accepted and not acted on (`DateStyle`)
    /// reads as its fixed value.
    pub(super) fn keeps_local(&self, key: &str) -> bool {
        let fixed = matches!(
            key,
            "log_timezone" | "datestyle" | "intervalstyle" | "client_encoding" | "standard_conforming_strings"
        );
        self.transaction.is_some() || (self.settings_scope && !fixed)
    }

    pub(super) fn put_back_settings(&mut self, to: Settings) {
        let left = std::mem::replace(&mut self.settings, to.values);
        // A custom parameter (`myapp.x`) once set stays defined, as the
        // empty string, as PostgreSQL's placeholder does.
        for key in left.into_keys().filter(|key| key.contains('.')) {
            self.settings.entry(key).or_default();
        }
        self.default_isolation = to.default_isolation;
        self.default_read_only = to.default_read_only;
        self.statement_timeout_ms = to.statement_timeout_ms;
        self.lock_timeout_ms = to.lock_timeout_ms;
        self.statement_memory = to.statement_memory;
        self.partition_trace = to.partition_trace;
        self.synchronous_commit = to.synchronous_commit;
        self.idle_in_transaction_timeout = to.idle_in_transaction_timeout;
        self.idle_session_timeout = to.idle_session_timeout;
        self.shape_change = to.shape_change;
        // (A `SECURITY DEFINER` body stays its owner's to its end.)
        if self.definer_caller.is_none() {
            self.principal = to.principal;
            self.session_user = to.session_user;
        }
        self.settings_changed();
    }

    /// The settings after `t`, which is over: undone when it failed, else
    /// without its `SET LOCAL`s.
    pub(super) fn settle_block_settings(&mut self, t: &SessionTransaction) {
        let Some(undo) = t.settings.as_deref() else { return };
        // Over the native protocol a setting ends with the block that made it
        // (`native_session`): its connections are pooled by the block.
        if t.failed || (self.native && !t.implicit && !self.settings_scope) {
            self.put_back_settings(undo.before.clone());
        } else if self.settings_scope {
            // The block a statement opened for itself: a `SET LOCAL` lasts
            // to the end of the statement, whose transaction it is.
            if let Some(statement) = self.settings_undo.as_mut() {
                statement.kept = undo.kept.clone();
            }
        } else {
            self.put_back_settings(undo.kept.clone());
        }
    }

    /// [`SessionState::end_block_settings`] for a block that is rolled back,
    /// failed or not.
    pub(super) fn undo_block_settings(&mut self, t: &SessionTransaction) {
        self.committing_sync = self.synchronous_commit();
        if let Some(undo) = t.settings.as_deref() {
            self.put_back_settings(undo.before.clone());
        }
    }

    /// A statement outside a block begins: a transaction of its own to the
    /// settings it changes.
    pub(super) fn begin_statement_settings(&mut self) {
        self.settings_scope = true;
        self.settings_undo = None;
    }

    pub(super) fn end_statement_settings(&mut self, ran: bool) {
        self.settings_scope = false;
        if let Some(undo) = self.settings_undo.take() {
            let undo = *undo;
            self.put_back_settings(if ran && !self.statement_failed { undo.kept } else { undo.before });
        }
    }

    /// A `DO` block committed its own transaction and goes on in the next:
    /// what was `SET` so far lasts, whatever comes after, and a `SET LOCAL`
    /// is over.
    pub(super) fn commit_statement_settings(&mut self) {
        if let Some(undo) = self.settings_undo.take() {
            self.put_back_settings(undo.kept);
        }
    }

    /// The running statement is run again from its start.
    pub(super) fn undo_statement_settings(&mut self) {
        if let Some(undo) = self.settings_undo.take() {
            self.put_back_settings(undo.before);
        }
    }

    pub(super) fn settings_mark(&self) -> SettingsMark {
        let undo = match self.transaction.as_ref() {
            Some(t) => t.settings.as_ref(),
            None => self.settings_undo.as_ref(),
        };
        undo.map(|undo| Box::new((Settings::of(self), undo.kept.clone())))
    }

    /// Undoes what was set since `mark`, in the same block (or statement).
    pub(super) fn settings_back_to(&mut self, mark: SettingsMark) {
        let slot = match self.transaction.as_mut() {
            Some(t) => &mut t.settings,
            None => &mut self.settings_undo,
        };
        let to = match mark {
            Some(mark) => {
                let (now, kept) = *mark;
                if let Some(undo) = slot.as_mut() {
                    undo.kept = kept;
                }
                Some(now)
            }
            // Nothing had been set by then.
            None => slot.take().map(|undo| undo.before),
        };
        if let Some(to) = to {
            self.put_back_settings(to);
        }
    }
}

/// The longest text of a statement that names or sets one thing. Each reader
/// that looks whether it is its own takes some multiple of it.
const LONGEST_COMMAND: usize = MOST_PER_SETTING + (64 << 10);
/// Where customers share the server: the most one setting's value may take,
/// and all of a session's together. Each savepoint keeps a copy of them.
const MOST_PER_SETTING: usize = 1 << 20;
const MOST_SETTINGS: usize = 4 << 20;
const MOST_IN_SAVEPOINTS: usize = 64 << 20;
/// What a setting takes besides its name and value.
const SETTING_ITSELF: usize = 64;

/// Why `stmt` is not looked at further: it is one of the session's commands
/// and longer than any of them is. `shared`: customers share the server; a
/// server of one owner takes a setting of any length.
pub(super) fn too_long(stmt: &str, shared: bool) -> Option<(&'static str, String)> {
    if stmt.len() <= LONGEST_COMMAND {
        return None;
    }
    let (first, _) = word(crate::core::sql_scan::after_leading_comments(stmt));
    let first = first.to_ascii_uppercase();
    match first.as_str() {
        "SET" if shared => Some(("54000", format!("a setting's value may take {} MB at most", MOST_PER_SETTING >> 20))),
        "RESET" | "SHOW" | "DISCARD" | "LISTEN" | "UNLISTEN" | "NOTIFY" => Some(("54000", format!("the {first} statement is too long"))),
        _ => None,
    }
}

/// Whether a `SET` of `len` bytes would give the session more settings than
/// it may hold; `key` is the one it replaces.
fn settings_full(settings: &HashMap<String, String>, key: &str, len: usize) -> bool {
    let held: usize = settings.iter().filter(|(k, _)| k.as_str() != key).map(|(k, v)| k.len() + v.len() + SETTING_ITSELF).sum();
    held + len > MOST_SETTINGS
}

impl SessionState {
    /// The refusal of a `SET` of `key` past what a session may hold.
    pub(super) fn no_place_for_setting(&self, stmt: &str, key: &str) -> Option<(&'static str, &'static str)> {
        if !crate::core::policy_hooks::installed() || !crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "SET") {
            return None;
        }
        settings_full(&self.settings, key, stmt.len())
            .then_some(("53400", "this session's settings take all the memory they may: RESET some of them first"))
    }

    /// The refusal of another savepoint, whose copy of the settings would
    /// take the block past what they all may.
    pub(super) fn no_place_for_mark(&self) -> Option<(&'static str, &'static str)> {
        if !crate::core::policy_hooks::installed() {
            return None;
        }
        let marks = self.transaction.as_ref().map_or(0, |t| t.savepoints.len()) + 1;
        let one: usize = self.settings.iter().map(|(k, v)| k.len() + v.len()).sum();
        (one.saturating_mul(2 * marks) > MOST_IN_SAVEPOINTS)
            .then_some(("53400", "this block's savepoints keep too many copies of the session's settings: RESET the long ones first"))
    }
}

/// The identifier (or word) `text` starts with, and what follows it.
pub(super) fn word(text: &str) -> (&str, &str) {
    let end = text.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'.').count();
    (&text[..end], text[end..].trim_start())
}

/// A `SET` or `RESET` whose parameter is written as a quoted identifier
/// (`SET "app.org" = '1'`, `SET app."org" …`, `SET "role" = 'r'`), with the
/// name plain; `None` when it is plain already. Unread, such a statement was
/// acknowledged and nothing set.
pub(super) fn unquoted_name(stmt: &str) -> Option<String> {
    let s = stmt.trim();
    let (verb, rest) = word(s);
    if !verb.eq_ignore_ascii_case("SET") && !verb.eq_ignore_ascii_case("RESET") {
        return None;
    }
    let (scope, after) = word(rest);
    let scoped = scope.eq_ignore_ascii_case("LOCAL") || scope.eq_ignore_ascii_case("SESSION");
    let from = if scoped { after } else { rest };
    let bytes = from.as_bytes();
    let (mut name, mut i, mut quoted) = (String::new(), 0, false);
    while i < bytes.len() {
        if bytes[i] == b'"' {
            // `ROLE"bob"` is two words.
            if !name.is_empty() && !name.ends_with('.') {
                break;
            }
            let end = i + 1 + from[i + 1..].find('"')?;
            name.push_str(&from[i + 1..end]);
            quoted = true;
            i = end + 1;
            if bytes.get(i) != Some(&b'.') {
                break;
            }
        } else if bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.' {
            name.push(bytes[i] as char);
            i += 1;
        } else {
            break;
        }
    }
    (quoted && is_plain_setting_name(&name)).then(|| format!("{}{name} {}", &s[..s.len() - from.len()], from[i..].trim_start()))
}

/// The setting a `SET`, `RESET` or `DISCARD ALL` changes, lowercased, and
/// whether for the block alone (`LOCAL`); `None` for any other statement.
/// `RESET ALL` is `all`, `DISCARD ALL` `discard all`.
pub(super) fn change_of(stmt: &str) -> Option<(bool, String)> {
    let s = stmt.trim().trim_end_matches(';').trim_end();
    let (verb, rest) = word(s);
    if verb.eq_ignore_ascii_case("DISCARD") {
        return rest.eq_ignore_ascii_case("ALL").then(|| (false, "discard all".to_string()));
    }
    let set = verb.eq_ignore_ascii_case("SET");
    if !set && !verb.eq_ignore_ascii_case("RESET") {
        return None;
    }
    let (mut name, mut rest) = word(rest);
    let mut local = false;
    if set && (name.eq_ignore_ascii_case("LOCAL") || name.eq_ignore_ascii_case("SESSION")) {
        local = name.eq_ignore_ascii_case("LOCAL");
        (name, rest) = word(rest);
    }
    let key = match name.to_ascii_lowercase().as_str() {
        "" => return None,
        // `SET [SESSION | LOCAL] SESSION AUTHORIZATION`, `RESET SESSION
        // AUTHORIZATION`.
        "authorization" => "session_authorization".to_string(),
        "session" if word(rest).0.eq_ignore_ascii_case("AUTHORIZATION") => "session_authorization".to_string(),
        // `SET [SESSION | LOCAL] TIME ZONE …`, `RESET TIME ZONE`.
        "time" if word(rest).0.eq_ignore_ascii_case("ZONE") => "timezone".to_string(),
        // A gateway's marks on its connection, not settings.
        "rdb.global_txn" | "rdb.shard_part" | "rdb.shard_named" => return None,
        name => name.to_string(),
    };
    Some((local, key))
}

/// What a `SET ROLE` or `SET SESSION AUTHORIZATION` asks for; `None` within
/// is the role the session logged in as.
pub(super) enum RoleChange {
    Role(Option<String>),
    Authorization(Option<String>),
}

/// Reads `SET [SESSION | LOCAL] {ROLE | SESSION AUTHORIZATION} r`, the same
/// two as parameters (`SET role = 'r'`, which `set_config` is), and their
/// `RESET`; `None` for any other statement.
pub(super) fn role_change(stmt: &str) -> Option<RoleChange> {
    let (_, key) = change_of(stmt)?;
    let authorization = key == "session_authorization";
    if !authorization && key != "role" {
        return None;
    }
    let change = |to| if authorization { RoleChange::Authorization(to) } else { RoleChange::Role(to) };
    let s = stmt.trim().trim_end_matches(';').trim_end();
    let (verb, mut rest) = word(s);
    // Past the setting's name: the words before it are its scope.
    loop {
        let (name, after) = word(rest);
        rest = after;
        if ["ROLE", "AUTHORIZATION", "SESSION_AUTHORIZATION"].iter().any(|w| name.eq_ignore_ascii_case(w)) {
            break;
        }
        if name.is_empty() {
            return None;
        }
    }
    if verb.eq_ignore_ascii_case("RESET") {
        return rest.is_empty().then(|| change(None));
    }
    let value = match rest.strip_prefix('=') {
        Some(value) => value.trim_start(),
        None => match word(rest) {
            (to, value) if to.eq_ignore_ascii_case("TO") && !value.is_empty() => value,
            _ => rest,
        },
    };
    let quoted = |q: char| value.len() > 1 && value.starts_with(q) && value.ends_with(q);
    let name = if quoted('"') {
        value[1..value.len() - 1].replace("\"\"", "\"")
    } else if quoted('\'') {
        value[1..value.len() - 1].replace("''", "'")
    } else if value.is_empty() {
        return None;
    } else if value.eq_ignore_ascii_case("DEFAULT") {
        return Some(change(None));
    } else {
        value.to_ascii_lowercase()
    };
    Some(change((authorization || name != "none").then_some(name)))
}

/// A call's whole text, and its arguments' within the parentheses.
type Call = (Range<usize>, Range<usize>);

/// The calls of `stmt`, in the order written.
fn calls(stmt: &str) -> Vec<Call> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"set_config") {
        return Vec::new();
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let named = lock_set::is_kw(&toks[i], "set_config") && matches!(toks.get(i + 1), Some(Tok::Punct('(')));
        if !named {
            i += 1;
            continue;
        }
        let past = lock_set::past_parens(&toks, i + 1);
        if past < i + 3 || !matches!(toks[past - 1], Tok::Punct(')')) {
            break;
        }
        let qualified = i >= 2 && matches!(toks[i - 1], Tok::Punct('.')) && lock_set::is_kw(&toks[i - 2], "pg_catalog");
        let start = spans[if qualified { i - 2 } else { i }].start;
        out.push((start..spans[past - 1].end, spans[i + 1].end..spans[past - 1].start));
        i = past;
    }
    out
}

/// `stmt[range]` with each of its `calls` replaced by what `with` gives.
fn replaced(stmt: &str, range: &Range<usize>, calls: &[Call], with: impl Fn(usize) -> String) -> String {
    let mut out = String::with_capacity(range.len());
    let mut copied = range.start;
    for (n, (whole, _)) in calls.iter().enumerate() {
        out.push_str(&stmt[copied..whole.start]);
        out.push_str(&with(n));
        copied = whole.end;
    }
    out.push_str(&stmt[copied..range.end]);
    out
}

/// The calls of a `SELECT` that reads no relation but in their arguments
/// (those run once); `None` for any other statement.
fn answered(stmt: &str) -> Option<Vec<Call>> {
    let found = calls(stmt);
    if found.is_empty() || !lock_set::tokens_spanned(stmt).0.first().is_some_and(|t| lock_set::is_kw(t, "SELECT")) {
        return None;
    }
    let without = replaced(stmt, &(0..stmt.len()), &found, |_| "NULL::text".to_string());
    lock_set::relation_references(&without).is_empty().then_some(found)
}

/// One select item, with its calls in the order written.
struct Item {
    text: Range<usize>,
    calls: Vec<Call>,
}

impl Item {
    /// The item with its calls' values, under the name PostgreSQL gives it:
    /// a call keeps its function's, also under a cast.
    fn with(&self, stmt: &str, values: &[String]) -> String {
        let text = replaced(stmt, &self.text, &self.calls, |n| values[n].clone());
        let as_called = replaced(stmt, &self.text, &self.calls, |_| "set_config()".to_string());
        let (expr, alias) = crate::core::rql::lexer_query::split_alias(as_called.trim());
        let named = !self.calls.is_empty() && alias.is_none() && crate::core::rql::join::pg_column_name(expr) == "set_config";
        format!("{}{}", text.trim(), if named { " AS set_config" } else { "" })
    }
}

/// A `SELECT` whose calls are all evaluated once, whatever its data.
struct Select {
    head: &'static str,
    items: Vec<Item>,
    condition: Option<Range<usize>>,
}

/// Clauses that decide how often, or in what order, a call is evaluated.
const CLAUSES: &[&str] = &[
    "FROM", "GROUP", "HAVING", "WINDOW", "UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "INTO",
];

/// Words of an expression that may leave a part of it unevaluated.
const CONDITIONAL: &[&str] = &["CASE", "COALESCE", "AND", "OR", "IN", "SELECT", "EXISTS", "FILTER", "OVER"];

fn refusal(why: &str) -> Failure {
    ("0A000".into(), format!("set_config is not supported {why}: write it as a select item of its own, in a SELECT with no other clause"))
}

fn read(stmt: &str, found: &[Call]) -> Result<Select, Failure> {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    let in_a_call = |at: usize| found.iter().any(|(whole, _)| whole.contains(&at));
    let (mut head, mut first) = ("SELECT ", 1);
    if is(1, "DISTINCT") {
        if is(2, "ON") {
            return Err(refusal("with DISTINCT ON"));
        }
        (head, first) = ("SELECT DISTINCT ", 2);
    } else if is(1, "ALL") {
        first = 2;
    }
    let mut start = spans[first - 1].end;
    let mut end = stmt.len();
    let mut ranges: Vec<Range<usize>> = Vec::new();
    let mut condition_at = None;
    let mut conditional: Vec<usize> = Vec::new();
    let mut depth = 0usize;
    for i in first..toks.len() {
        let at = spans[i].start;
        if in_a_call(at) {
            continue;
        }
        match &toks[i] {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 && condition_at.is_none() => {
                ranges.push(start..at);
                start = spans[i].end;
            }
            Tok::Punct(';') if depth == 0 => {
                end = at;
                break;
            }
            Tok::Word { quoted: false, .. } if !matches!(toks[i - 1], Tok::Punct('.')) && !is(i - 1, "AS") => {
                if CONDITIONAL.iter().any(|w| is(i, w)) {
                    conditional.push(at);
                }
                if depth > 0 {
                    continue;
                }
                if is(i, "WHERE") && condition_at.is_none() {
                    ranges.push(start..at);
                    condition_at = Some(spans[i].end);
                } else if CLAUSES.iter().any(|w| is(i, w)) && !(is(i, "FROM") && is(i - 1, "DISTINCT")) {
                    return Err(refusal("beside another clause of its SELECT"));
                }
            }
            _ => {}
        }
    }
    if condition_at.is_none() {
        ranges.push(start..end);
    }
    let items: Vec<Item> = ranges
        .into_iter()
        .map(|text| Item { calls: found.iter().filter(|(whole, _)| text.contains(&whole.start)).cloned().collect(), text })
        .collect();
    if items.iter().map(|item| item.calls.len()).sum::<usize>() != found.len() {
        return Err(refusal("in a WHERE"));
    }
    if items.iter().any(|item| !item.calls.is_empty() && conditional.iter().any(|at| item.text.contains(at))) {
        return Err(refusal("where it may not be evaluated (CASE, COALESCE, AND, OR, IN, a subquery)"));
    }
    Ok(Select { head, items, condition: condition_at.map(|at| at..end) })
}

/// A `SELECT` of calls with constant arguments over a relation: what is
/// selected, and where its `FROM` begins and its rows end being decided (its
/// `ORDER BY`, or the end).
struct Over {
    select: Select,
    from: usize,
    until: usize,
}

impl Over {
    /// The statement with `values` in place of its calls, one for each.
    fn with(&self, stmt: &str, value: impl Fn(usize) -> String) -> String {
        let mut n = 0;
        let items: Vec<String> = self
            .select
            .items
            .iter()
            .map(|item| {
                let values: Vec<String> = (n..n + item.calls.len()).map(&value).collect();
                n += item.calls.len();
                item.with(stmt, &values)
            })
            .collect();
        format!("{}{} {}", self.select.head, items.join(", "), &stmt[self.from..])
    }
}

/// `stmt` read as [`Over`]; `None` when it has no `FROM` of its own.
fn over(stmt: &str, found: &[Call]) -> Option<Result<Over, Failure>> {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    if !is(0, "SELECT") || found.is_empty() {
        return None;
    }
    let from = lock_set::find_at_depth(&toks, 1..toks.len(), |i| is(i, "FROM") && !is(i - 1, "DISTINCT"))?;
    let at = spans[from].start;
    let refused = |why: &str| {
        Some(Err(("0A000".to_string(), format!("set_config over a relation is not supported {why}: give it constant arguments, in a select item of its own"))))
    };
    if found.iter().any(|(whole, _)| whole.start > at) {
        return refused("in a FROM or WHERE");
    }
    let mut until = stmt.trim_end().trim_end_matches(';').len();
    if let Some(i) = lock_set::find_at_depth(&toks, from + 1..toks.len(), |i| {
        CLAUSES.iter().any(|w| is(i, w)) && !(is(i, "FROM") && is(i - 1, "DISTINCT"))
    }) {
        if !is(i, "ORDER") || lock_set::find_at_depth(&toks, i + 1..toks.len(), |i| CLAUSES.iter().any(|w| is(i, w))).is_some() {
            return refused("beside another clause of its SELECT");
        }
        until = spans[i].start;
    }
    let select = match read(&stmt[..at], found) {
        Ok(select) => select,
        Err(e) => return Some(Err(e)),
    };
    for item in &select.items {
        if item.calls.is_empty() {
            // What it reads of the session is another value before the call
            // than after it.
            if session_values::names_any(&format!("SELECT {}", &stmt[item.text.clone()])) {
                return refused("beside what reads the session");
            }
            continue;
        }
        let as_called = replaced(stmt, &item.text, &item.calls, |_| "set_config()".to_string());
        let (expr, _) = crate::core::rql::lexer_query::split_alias(as_called.trim());
        if crate::core::rql::join::pg_column_name(expr) != "set_config"
            // A subquery has its call's name too.
            || crate::core::sql_scan::contains_ignore_ascii_case(expr, b"select")
        {
            return refused("inside another expression");
        }
        for (_, args) in &item.calls {
            let (toks, _) = lock_set::tokens_spanned(&stmt[args.clone()]);
            let constant = toks.iter().all(|t| match t {
                Tok::Other => true,
                Tok::Punct(c) => matches!(c, ',' | ':'),
                Tok::Word { .. } => ["TRUE", "FALSE", "NULL", "text", "varchar", "bool", "boolean"].iter().any(|w| lock_set::is_kw(t, w)),
            });
            if !constant {
                return refused("with an argument each row may change");
            }
        }
    }
    Some(Ok(Over { select, from: at, until }))
}

/// Runs `stmt`'s calls once if it has a row; the statement with their values
/// in it. What else it reads of the session is read before them.
async fn run_over(database: &Arc<Database>, state: &mut SessionState, stmt: &str, over: &Over) -> io::Result<Result<Option<String>, Failure>> {
    let probe = format!("SELECT 1 {} LIMIT 1", &stmt[over.from..over.until]);
    match trigger_exec::query_as_session(database, state, &probe).await? {
        Ok(rows) if rows.rows.is_empty() => return Ok(Ok(Some(over.with(stmt, |_| "NULL::text".to_string())))),
        Ok(_) => {}
        Err(e) => return Ok(Err((sqlstate_for(&e).to_string(), e))),
    }
    let mark = |n: usize| format!("'\u{1}set_config {n}'::text");
    let marked = over.with(stmt, mark);
    let rights = super::rights_asked(database, state, &marked).await;
    let mut text = match session_rewrite(state, &marked, rights.as_ref(), database) {
        Ok(Some(text)) => text,
        Ok(None) => marked,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    for (n, (_, args)) in over.select.items.iter().flat_map(|item| &item.calls).enumerate() {
        match run_call(database, state, &stmt[args.clone()]).await? {
            Ok(value) => text = text.replace(&mark(n), &value),
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(Some(text)))
}

/// `stmt` without its comments: an item is put before other text, which a
/// `--` in it would take in.
fn uncommented(stmt: &str) -> std::borrow::Cow<'_, str> {
    if stmt.contains("--") || stmt.contains("/*") {
        crate::core::rql::lexer_s1::strip_sql_comments(stmt).into()
    } else {
        stmt.into()
    }
}

/// The statement to describe for one with these calls: each as the text it
/// answers, nothing run.
pub(super) fn described(stmt: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"set_config") {
        return None;
    }
    let plain = uncommented(stmt);
    let stmt = plain.as_ref();
    let null = || "NULL::text".to_string();
    let found = calls(stmt);
    match over(stmt, &found) {
        Some(Ok(over)) => return Some(over.with(stmt, |_| null())),
        Some(Err(_)) => return Some(replaced(stmt, &(0..stmt.len()), &found, |_| null())),
        None => {}
    }
    let found = answered(stmt)?;
    // One that is refused is described all the same: running it says why.
    let Ok(select) = read(stmt, &found) else {
        return Some(replaced(stmt, &(0..stmt.len()), &found, |_| null()));
    };
    let items: Vec<String> = select.items.iter().map(|item| item.with(stmt, &vec![null(); item.calls.len()])).collect();
    Some(format!("{}{}", select.head, items.join(", ")))
}

/// `expr` cast to `ty`. A parenthesised one (a subquery) is not put in
/// parentheses again.
fn cast(expr: &str, ty: &str) -> String {
    let expr = expr.trim();
    match expr.starts_with('(') && crate::core::rql::expr::matching_paren(expr, 0) == Some(expr.len() - 1) {
        true => format!("{expr}::{ty}"),
        false => format!("({expr})::{ty}"),
    }
}

/// `item`, which a call after it is about to outdate, with what it reads of
/// the session put in it now.
async fn settled(database: &Arc<Database>, state: &SessionState, item: String) -> Result<String, Failure> {
    let text = format!("SELECT {item}");
    // What a routine reads is read when the statement runs, after the calls.
    // (The first asks for a name anywhere: `nt` is in `current_setting`.)
    use crate::core::rql::functions::{called_routines, may_call_a_routine};
    if may_call_a_routine(database, &text).await && !called_routines(database, &text).is_empty() {
        return Err(refusal("after an item that calls a function of this database"));
    }
    let rights = super::rights_asked(database, state, &text).await;
    match session_rewrite(state, &text, rights.as_ref(), database) {
        Ok(Some(text)) => Ok(text["SELECT ".len()..].to_string()),
        Ok(None) => Ok(item),
        Err((code, message)) => Err((code.to_string(), message)),
    }
}

/// Runs one call: the value it answers, as a literal.
async fn run_call(database: &Arc<Database>, state: &mut SessionState, args: &str) -> io::Result<Result<String, Failure>> {
    let list = crate::core::sql_scan::split_top_level(args, b',');
    let [name, value, local] = list.as_slice() else {
        return Ok(Err(("42883".into(), "function set_config takes a name, a value and is_local".into())));
    };
    let asked = format!("SELECT {}, {}, {}", cast(name, "text"), cast(value, "text"), cast(local, "boolean"));
    let row = match trigger_exec::query_as_session(database, state, &asked).await? {
        Ok(rows) => rows.rows.into_iter().next().unwrap_or_default(),
        Err(e) => return Ok(Err((sqlstate_for(&e).to_string(), e))),
    };
    let mut cells = row.into_iter();
    let (Some(name), value, local) = (cells.next().flatten(), cells.next().flatten(), cells.next().flatten()) else {
        return Ok(Err(("22004".into(), "SET requires parameter name".into())));
    };
    let key = name.to_ascii_lowercase();
    if !is_plain_setting_name(&key) {
        return Ok(Err(("42602".into(), format!("invalid configuration parameter name \"{name}\""))));
    }
    let local = local.is_some_and(|v| v.starts_with(['t', 'T']));
    // A NULL value is the parameter's default; a custom one's is empty.
    let written = match &value {
        None if !key.contains('.') => "DEFAULT".to_string(),
        value => format!("'{}'", value.as_deref().unwrap_or("").replace('\'', "''")),
    };
    let set = format!("SET {}{name} = {written}", if local { "LOCAL " } else { "" });
    let mut replies: Vec<u8> = Vec::new();
    let handled = internal_run(Box::pin(handle_builtin_query(state, &mut replies, &set, true))).await?;
    if let Some(failure) = view_statements::error_in(&replies) {
        return Ok(Err(failure));
    }
    if !handled {
        return Ok(Err(("0A000".into(), format!("set_config of \"{name}\" is not supported"))));
    }
    // With no block and no statement for a local one to last in, it is
    // still what the call answers.
    let lasts = !local || state.keeps_local(&key);
    // (A NULL is the setting's default, which is what is shown.)
    let now = if lasts || value.is_none() { show_parameter(state, &key).or(value) } else { value };
    Ok(Ok(format!("'{}'::text", now.unwrap_or_default().replace('\'', "''"))))
}

/// Runs the calls of `stmt`; the statement with their values in it, or
/// `None` when it has none this answers.
pub(super) async fn run(database: &Arc<Database>, state: &mut SessionState, stmt: &str) -> io::Result<Result<Option<String>, Failure>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"set_config") {
        return Ok(Ok(None));
    }
    // A failed block's refusal (25P02) is the statement path's to give.
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(Ok(None));
    }
    let plain = uncommented(stmt);
    let stmt = plain.as_ref();
    match over(stmt, &calls(stmt)) {
        Some(Ok(over)) => return run_over(database, state, stmt, &over).await,
        Some(Err(e)) => return Ok(Err(e)),
        None => {}
    }
    let Some(found) = answered(stmt) else { return Ok(Ok(None)) };
    let select = match read(stmt, &found) {
        Ok(select) => select,
        Err(e) => return Ok(Err(e)),
    };
    // The condition first, as PostgreSQL evaluates it: with no row to give,
    // no call is run.
    if let Some(condition) = &select.condition {
        let asked = format!("SELECT 1 WHERE {}", &stmt[condition.clone()]);
        match trigger_exec::query_as_session(database, state, &asked).await? {
            Ok(rows) if rows.rows.is_empty() => return Ok(Ok(described(stmt).map(|text| format!("{text} WHERE false")))),
            Ok(_) => {}
            Err(e) => return Ok(Err((sqlstate_for(&e).to_string(), e))),
        }
    }
    let last = select.items.iter().rposition(|item| !item.calls.is_empty()).unwrap_or(0);
    let mut items = Vec::with_capacity(select.items.len());
    // Left to right, as PostgreSQL evaluates the list: an item before a call
    // reads the settings as they were.
    for (n, item) in select.items.iter().enumerate() {
        let mut values = Vec::with_capacity(item.calls.len());
        let mut read_to = item.text.start;
        for (whole, args) in &item.calls {
            if session_values::names_any(&format!("SELECT {}", &stmt[read_to..whole.start])) {
                return Ok(Err(refusal("after what reads the session in the same item")));
            }
            read_to = whole.end;
            match run_call(database, state, &stmt[args.clone()]).await? {
                Ok(value) => values.push(value),
                Err(e) => return Ok(Err(e)),
            }
        }
        let text = item.with(stmt, &values);
        items.push(match n < last {
            true => match settled(database, state, text).await {
                Ok(text) => text,
                Err(e) => return Ok(Err(e)),
            },
            false => text,
        });
    }
    Ok(Ok(Some(format!("{}{}", select.head, items.join(", ")))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calls_are_found_and_described_in_place() {
        assert_eq!(described("SELECT set_config('a.b', $1, true)").as_deref(), Some("SELECT NULL::text AS set_config"));
        assert_eq!(
            described("select pg_catalog.set_config('a.b', f(1, 2), true) as x, 1, set_config('c', 'é', false);").as_deref(),
            Some("SELECT NULL::text as x, 1, NULL::text AS set_config")
        );
        // An argument may read a table: it is run once.
        assert_eq!(
            described("SELECT set_config('a.b', (SELECT o FROM u WHERE id = $1), true)").as_deref(),
            Some("SELECT NULL::text AS set_config")
        );
        // Not a call.
        assert!(described("SELECT 'set_config(1,2,3)'").is_none());
        // Refused when it runs, which says why; it is described.
        assert_eq!(described("SELECT set_config('a.b', name, true) FROM t").as_deref(), Some("SELECT NULL::text FROM t"));
    }

    /// Catches a call over a relation that is refused whole, and one taken
    /// though its rows would each set another value.
    #[test]
    fn constant_calls_over_a_relation_are_read() {
        let read = |sql: &str| over(sql, &calls(sql)).expect(sql);
        for sql in [
            "SELECT set_config('bytea_output','hex',false) FROM pg_show_all_settings() WHERE name = 'bytea_output'",
            "SELECT set_config('search_path', '\"public\"', false) FROM pg_namespace WHERE nspname = 'public';",
            "SELECT nspname, pg_catalog.set_config('a.b', 'x'::text, true) AS s FROM pg_namespace ORDER BY 1",
            "SELECT set_config('a.b','2',false) FROM generate_series(1, 3)",
        ] {
            assert!(read(sql).is_ok(), "{sql}");
        }
        for sql in [
            "SELECT set_config('a.b', name, true) FROM t",
            "SELECT set_config('a.b', 'x', true) || name FROM t",
            "SELECT count(set_config('a.b', 'x', true)) FROM t",
            "SELECT set_config('a.b', 'x', true), current_setting('a.b') FROM t",
            "SELECT set_config('a.b', 'x', true) FROM t LIMIT 0",
            "SELECT set_config('a.b', 'x', true) FROM t ORDER BY 1 OFFSET 5",
            "SELECT set_config('a.b', 'x', true) FROM t UNION SELECT 'y'",
            "SELECT 1 FROM t WHERE set_config('a.b', 'x', true) = 'x'",
        ] {
            assert!(read(sql).is_err(), "{sql}");
        }
        assert!(over("SELECT set_config('a.b', 'x', true)", &calls("SELECT set_config('a.b', 'x', true)")).is_none());
        let sql = "SELECT id, set_config('a.b', 'x', true), set_config('c.d', 'y', true) AS d FROM t WHERE id > 1";
        let Some(Ok(o)) = over(sql, &calls(sql)) else { panic!("{sql}") };
        assert_eq!(o.with(sql, |n| format!("v{n}")), "SELECT id, v0 AS set_config, v1 AS d FROM t WHERE id > 1");
        assert_eq!(&sql[o.from..o.until], "FROM t WHERE id > 1");
    }

    #[test]
    fn a_call_keeps_its_name_and_an_argument_gets_none() {
        for sql in [
            "SELECT DISTINCT set_config('a.b','1',false)",
            "SELECT set_config('a.b','1',false) WHERE true",
            "SELECT set_config('a.b','5',false)::int",
        ] {
            assert!(described(sql).unwrap().ends_with(" AS set_config"), "{sql}: {:?}", described(sql));
        }
        assert_eq!(
            described("SELECT concat('x', set_config('a.b','1',false), 'y')").as_deref(),
            Some("SELECT concat('x', NULL::text, 'y')")
        );
    }

    #[test]
    fn a_comment_takes_in_no_other_item() {
        assert_eq!(
            described("SELECT set_config('a.b','1',false) -- the tenant\n, 1 /* one */ AS n -- end").as_deref(),
            Some("SELECT NULL::text AS set_config, 1   AS n")
        );
    }

    #[test]
    fn a_quoted_parameter_name_is_read() {
        for (sql, plain) in [
            ("SET \"app.org\" = '2'", "SET app.org = '2'"),
            ("SET LOCAL app.\"org\" TO '2'", "SET LOCAL app.org TO '2'"),
            ("set session \"role\" = \"bob\"", "set session role = \"bob\""),
        ] {
            assert_eq!(unquoted_name(sql).as_deref(), Some(plain), "{sql}");
        }
        for sql in ["SET ROLE \"bob\"", "SET ROLE\"bob\"", "SET app.org = '\"x\"'", "SET TIME ZONE \"UTC\"", "SELECT \"a\"", "RESET ALL", "SET \"a"] {
            assert_eq!(unquoted_name(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_call_that_may_not_be_evaluated_is_refused() {
        let refused = |sql: &str| read(sql, &answered(sql).expect(sql)).is_err();
        for sql in [
            "SELECT CASE WHEN true THEN 'k' ELSE set_config('a.b','2',false) END",
            "SELECT coalesce('k', set_config('a.b','2',false))",
            "SELECT true OR set_config('a.b','2',false) = '2'",
            "SELECT 1 WHERE set_config('a.b','2',false) = '2'",
            "SELECT set_config('a.b','2',false) LIMIT 0",
            "SELECT set_config('a.b','2',false) UNION SELECT 'x'",
            "SELECT (SELECT set_config('a.b','2',false))",
        ] {
            assert!(refused(sql), "{sql}");
        }
        for sql in [
            "SELECT 1, set_config('a.b', CASE WHEN true THEN 'x' END, false), 1 IS DISTINCT FROM 2",
            "SELECT CASE WHEN true THEN 1 END, set_config('a.b','2',false) WHERE 1 = 1 AND true",
        ] {
            assert!(!refused(sql), "{sql}");
        }
    }

    #[test]
    fn the_setting_a_statement_changes_is_named() {
        let of = |sql: &str| change_of(sql);
        assert_eq!(of("SET LOCAL App.Org = '1'"), Some((true, "app.org".into())));
        assert_eq!(of("set  session statement_timeout to 5;"), Some((false, "statement_timeout".into())));
        assert_eq!(of("RESET ALL"), Some((false, "all".into())));
        assert_eq!(of("DISCARD ALL"), Some((false, "discard all".into())));
        assert_eq!(of("DISCARD PLANS"), None);
        assert_eq!(of("SET SESSION AUTHORIZATION bob"), Some((false, "session_authorization".into())));
        assert_eq!(of("SET LOCAL SESSION AUTHORIZATION bob"), Some((true, "session_authorization".into())));
        assert_eq!(of("SELECT 1"), None);
        assert_eq!(of("SETTLE TABLE t"), None);
    }

    #[test]
    fn a_session_command_is_not_read_past_its_length() {
        let long = "x ".repeat(LONGEST_COMMAND / 2 + 1);
        let value = format!("SET app.a = '{long}'");
        assert_eq!(too_long(&value, true).map(|(code, _)| code), Some("54000"));
        assert_eq!(too_long(&format!("/* a */ set app.a = {long}"), true).map(|(code, _)| code), Some("54000"));
        assert!(too_long(&value, false).is_none());
        for command in ["SHOW", "listen", "NOTIFY", "RESET"] {
            assert_eq!(too_long(&format!("{command} {long}"), false).map(|(code, _)| code), Some("54000"), "{command}");
        }
        assert!(too_long(&format!("INSERT INTO t VALUES ('{long}')"), true).is_none());
        assert!(too_long(&format!("SELECT '{long}'"), true).is_none());
        assert!(too_long(&format!("SET app.a = '{}'", "x".repeat(900_000)), true).is_none());
    }

    #[test]
    fn a_sessions_settings_have_a_total() {
        let mut settings = HashMap::new();
        for i in 0..4 {
            assert!(!settings_full(&settings, &format!("app.k{i}"), 1_000_000), "{i}");
            settings.insert(format!("app.k{i}"), "x".repeat(1_000_000));
        }
        assert!(settings_full(&settings, "app.k4", 1_000_000));
        // One already set may be set again.
        assert!(!settings_full(&settings, "app.k0", 1_000_000));
        assert!(!settings_full(&settings, "app.small", 100));
    }

    #[test]
    fn every_spelling_of_a_role_change_is_read() {
        let role = |sql: &str| match role_change(sql) {
            Some(RoleChange::Role(to)) => Some(to),
            _ => None,
        };
        for sql in ["SET ROLE Bob", "SET LOCAL ROLE bob;", "set session role 'bob'", "SET role = 'bob'", "SET LOCAL role TO bob", "SET ROLE \"bob\""] {
            assert_eq!(role(sql), Some(Some("bob".to_string())), "{sql}");
        }
        for sql in ["SET ROLE NONE", "RESET ROLE", "SET role = 'none'", "SET role = DEFAULT", "SET LOCAL ROLE none"] {
            assert_eq!(role(sql), Some(None), "{sql}");
        }
        assert_eq!(role("SET rolex = 1"), None);
        for (sql, want) in [
            ("SET SESSION AUTHORIZATION bob", Some("bob")),
            ("SET LOCAL SESSION AUTHORIZATION 'bob'", Some("bob")),
            ("SET session_authorization = 'bob'", Some("bob")),
            ("SET SESSION AUTHORIZATION DEFAULT", None),
            ("RESET SESSION AUTHORIZATION", None),
        ] {
            match role_change(sql) {
                Some(RoleChange::Authorization(to)) => assert_eq!(to.as_deref(), want, "{sql}"),
                _ => panic!("{sql}"),
            }
        }
    }
}

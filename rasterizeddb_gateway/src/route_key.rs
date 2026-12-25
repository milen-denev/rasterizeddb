//! The settings a client gives the gateway itself (`rdb.route_key`,
//! `rdb.unrouted`, …), whichever protocol it sends them with, and how long
//! they last: as long as PostgreSQL's settings do. A route key also lets a
//! schema change run on its shard alone, so one that outlived its transaction
//! or a `DISCARD ALL` let a later statement change one shard.

use crate::config::{Consistent, Unrouted, UnroutedWrites};
use crate::pg;
use crate::route::OwnedKey;
use crate::session::{Local, Outcome, Session, begins_with_word, first_words, local_of, past_comments, simple_query};

/// The most savepoints of a block that are remembered. The key as of one
/// before them is taken as that of the block's start.
const SAVEPOINTS: usize = 256;

/// A Sync, and the length of the ReadyForQuery that answers it.
const END: &[u8] = &[b'S', 0, 0, 0, 4];
const READY: usize = 6;

/// What the open block changed of the route key.
#[derive(Default)]
pub(crate) struct KeyChanges {
    savepoints: Vec<String>,
    /// The keys (the session's, the block's) before the first change after
    /// each savepoint, and how many savepoints there were.
    before: Vec<(usize, Option<OwnedKey>, Option<OwnedKey>)>,
}

impl KeyChanges {
    pub(crate) fn bytes(&self) -> usize {
        let of = |k: &Option<OwnedKey>| if let Some(OwnedKey::Text(t)) = k { t.len() } else { 0 };
        self.before.iter().map(|(_, a, b)| of(a) + of(b)).sum()
    }
}

/// What the gateway answers to a statement about a setting of its own.
enum Answer {
    Set(&'static str),
    Shown(String, String),
}

/// A savepoint statement: `SAVEPOINT s`, `RELEASE s`, `ROLLBACK TO s`.
#[derive(Debug, PartialEq)]
pub(crate) enum Savepoint {
    Made(String),
    Released(String),
    BackTo(String),
}

pub(crate) fn savepoint_of(text: &str) -> Option<Savepoint> {
    if !begins_with_word(past_comments(text), &["savepoint", "release", "rollback", "abort"]) {
        return None;
    }
    let one = crate::split::one(text)?;
    // A quoted name is one word, whatever is in it.
    let (words, name) = match one.find('"') {
        Some(at) => (first_words(&format!("{}s", &one[..at]), 4), one[at..].trim_matches('"').to_string()),
        None => (first_words(&one, 4), one.split_whitespace().next_back()?.to_ascii_lowercase()),
    };
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match words.as_slice() {
        ["savepoint", _] => Some(Savepoint::Made(name)),
        ["release", _] | ["release", "savepoint", _] => Some(Savepoint::Released(name)),
        ["rollback" | "abort", rest @ ..] if rest.contains(&"to") => Some(Savepoint::BackTo(name)),
        _ => None,
    }
}

/// Whether what `text` does here outlasts it: a setting of the gateway's, the
/// start or end of a block, a savepoint, how strings are read.
fn is_noted(text: &str) -> bool {
    !matches!(local_of(text), Local::Routed | Local::SessionSet | Local::SetLocal | Local::Listen(_) | Local::Unlisten(_))
        || savepoint_of(text).is_some()
        || crate::strings::sets(text)
}

impl Session {
    /// Does what `local` says, when it is about a setting of the gateway's
    /// own. `None` for any other statement.
    fn own_setting(&mut self, local: Local, reset: bool) -> Option<Result<Answer, (&'static str, String)>> {
        let set = Ok(Answer::Set(if reset { "RESET" } else { "SET" }));
        let on = |v: &str| match v.trim_matches('\'').to_ascii_lowercase().as_str() {
            "on" | "true" | "1" => Some(true),
            "off" | "false" | "0" | "default" | "" => Some(false),
            _ => None,
        };
        Some(match local {
            Local::ShowRouteKey => {
                let v = self.local_key.as_ref().or(self.route_key.as_ref()).map(|k| k.show()).unwrap_or_default();
                Ok(Answer::Shown("rdb.route_key".to_string(), v))
            }
            Local::ShowSetting(which) => {
                let v = match which {
                    "unrouted" => match self.unrouted {
                        Unrouted::Refuse => "refuse",
                        Unrouted::FanOut => "fan_out",
                    },
                    _ => match self.unrouted_writes {
                        UnroutedWrites::Refuse => "refuse",
                        UnroutedWrites::EachShard => "each_shard",
                    },
                };
                Ok(Answer::Shown(format!("rdb.{which}"), v.to_string()))
            }
            Local::ShardMark => Err(("42501", "rdb.shard_named is the gateway's own: name a shard with rdb.route_key".to_string())),
            Local::SetRouteKey { local, value } => self.set_route_key(local, value).map(|()| Answer::Set(if reset { "RESET" } else { "SET" })),
            Local::SetUnrouted(v) => match v.trim_matches('\'').to_ascii_lowercase().as_str() {
                "refuse" => {
                    self.unrouted = Unrouted::Refuse;
                    set
                }
                "" | "default" => {
                    self.unrouted = if self.login.pinned.is_some() { Unrouted::Refuse } else { self.core.shared.cfg.unrouted };
                    set
                }
                "fan_out" if self.login.pinned.is_none() => {
                    self.unrouted = Unrouted::FanOut;
                    set
                }
                "fan_out" => Err(("42501", "this role is locked to its shard: it never fans out".to_string())),
                _ => Err(("22023", "rdb.unrouted is refuse or fan_out".to_string())),
            },
            Local::SetUnroutedWrites(v) => match v.trim_matches('\'').to_ascii_lowercase().as_str() {
                "refuse" | "default" | "" => {
                    self.unrouted_writes = UnroutedWrites::Refuse;
                    set
                }
                "each_shard" if self.login.pinned.is_none() => {
                    self.unrouted_writes = UnroutedWrites::EachShard;
                    set
                }
                _ => Err(("22023", "rdb.unrouted_writes is refuse or each_shard (not for a role locked to its shard)".to_string())),
            },
            Local::SetSplitBulkWrites(v) => match on(&v) {
                Some(v) => {
                    self.split_bulk_writes = v;
                    set
                }
                None => Err(("22023", "rdb.split_bulk_writes is on or off".to_string())),
            },
            Local::SetConsistentFanout(v) => {
                self.consistent_fanout = match (on(&v), v.trim_matches('\'').to_ascii_lowercase().as_str()) {
                    (Some(true), _) => self.core.shared.cfg.consistent_fanout_mode,
                    (Some(false), _) => Consistent::Off,
                    (_, "barrier") => Consistent::Barrier,
                    (_, "hlc") => Consistent::Hlc,
                    _ => return Some(Err(("22023", "rdb.consistent_fanout is on, off, barrier or hlc".to_string()))),
                };
                set
            }
            _ => return None,
        })
    }

    fn set_route_key(&mut self, local: bool, value: Option<String>) -> Result<(), (&'static str, String)> {
        if self.login.pinned.is_some() {
            return Err(("42501", "this role is locked to its shard: rdb.route_key cannot be set".to_string()));
        }
        let key = value.map(|v| OwnedKey::parse_setting(&v)).transpose().map_err(|e| ("22023", e))?;
        if !local {
            self.key_changes();
            self.route_key = key;
            self.local_key = None;
            return Ok(());
        }
        if self.txn.status == b'I' {
            pg::notice(&mut self.out, "SET LOCAL can only be used in transaction blocks");
            return Ok(());
        }
        if let (Some(s), Some(k)) = (self.txn.shard, &key)
            && self.core.map().shard_of_block(k.block()) != s
        {
            self.core.counters.borrow_mut().refused_cross_shard += 1;
            return Err(("0A000", "this transaction runs on another shard: a transaction cannot span shards".to_string()));
        }
        self.key_changes();
        self.local_key = key;
        Ok(())
    }

    /// Before the route key changes in a block: what it was is kept.
    fn key_changes(&mut self) {
        let at = self.keys.savepoints.len();
        if self.txn.status != b'I' && self.keys.before.last().is_none_or(|(a, _, _)| *a < at) {
            self.keys.before.push((at, self.route_key.clone(), self.local_key.clone()));
        }
    }

    /// The block is over: what it set stays if it was committed.
    fn settle_key(&mut self, committed: bool) {
        let keys = std::mem::take(&mut self.keys);
        if !committed && let Some((_, route_key, _)) = keys.before.into_iter().next() {
            self.route_key = route_key;
        }
        self.local_key = None;
    }

    /// Before a batch that changes the session's key outside a block. The
    /// statements up to a Sync are one transaction, also those a Flush sent
    /// ahead: what the key was is kept until it ends.
    pub(crate) fn keep_key(&mut self) {
        if self.txn.status == b'I' && self.key_at_sync.is_none() {
            self.key_at_sync = Some(self.route_key.clone());
        }
    }

    /// After a batch, or at the Sync behind one that failed: the key kept by
    /// [`Self::keep_key`] is back if it failed (`ok`), and forgotten once the
    /// transaction is `over`. A block that opened meanwhile has the change in
    /// it, and its end decides.
    pub(crate) fn settle_key_at_sync(&mut self, ok: bool, over: bool) {
        let Some(key) = self.key_at_sync.take() else { return };
        if self.txn.status != b'I' {
            match self.keys.before.first_mut() {
                Some((0, route_key, _)) => *route_key = key,
                _ => self.keys.before.insert(0, (0, key, None)),
            }
        } else if !ok {
            self.route_key = key;
        } else if !over {
            self.key_at_sync = Some(key);
        }
    }

    /// `DISCARD ALL` and `RESET ALL`: the gateway's settings too are as they
    /// were at the login. A pooler sends one between two clients.
    fn forget_own_settings(&mut self) {
        self.key_changes();
        self.route_key = None;
        self.local_key = None;
        self.unrouted = if self.login.pinned.is_some() { Unrouted::Refuse } else { self.core.shared.cfg.unrouted };
        self.unrouted_writes = UnroutedWrites::Refuse;
        self.consistent_fanout = Consistent::Off;
        self.split_bulk_writes = false;
    }

    fn at_savepoint(&mut self, savepoint: Savepoint) {
        let keys = &mut self.keys;
        let place = |keys: &KeyChanges, name: &str| keys.savepoints.iter().rposition(|s| s == name);
        match savepoint {
            Savepoint::Made(name) => {
                if keys.savepoints.len() == SAVEPOINTS {
                    keys.savepoints.remove(0);
                    keys.before.iter_mut().for_each(|b| b.0 = b.0.saturating_sub(1));
                    keys.before.dedup_by_key(|b| b.0);
                }
                keys.savepoints.push(name.chars().take(64).collect());
            }
            Savepoint::Released(name) => {
                let n = place(keys, &name).unwrap_or(0);
                keys.savepoints.truncate(n);
                keys.before.iter_mut().for_each(|b| b.0 = b.0.min(n));
                keys.before.dedup_by_key(|b| b.0);
            }
            Savepoint::BackTo(name) => {
                // One not remembered: before all that are.
                let n = place(keys, &name).map_or(0, |n| n + 1);
                keys.savepoints.truncate(n);
                let from = keys.before.partition_point(|b| if n == 0 { false } else { b.0 < n });
                if let Some((_, route_key, local_key)) = keys.before.drain(from..).next() {
                    self.route_key = route_key;
                    self.local_key = local_key;
                }
            }
        }
    }

    /// Answers a simple query about a setting of the gateway's own; `false`
    /// for any other.
    pub(crate) fn answer_own_setting(&mut self, text: &str) -> Option<Outcome> {
        let answer = self.own_setting(local_of(text), begins_with_word(past_comments(text), &["reset"]))?;
        Some(match answer {
            Ok(Answer::Set(tag)) => {
                pg::command_complete(&mut self.out, tag);
                pg::ready(&mut self.out, self.txn.status);
                Outcome::Done { error: false }
            }
            Ok(Answer::Shown(name, v)) => {
                self.show_one(&name, &v);
                Outcome::Done { error: false }
            }
            Err((code, message)) => {
                self.error_ready(code, &message);
                Outcome::Done { error: true }
            }
        })
    }

    /// [`Self::answer_own_setting`] of a batch that holds one such statement.
    /// Sent to a shard like any other, it changed nothing here: a `RESET
    /// rdb.route_key` was answered, and the key stayed.
    pub(crate) fn own_setting_prepared(&mut self, batch: &[u8]) -> Option<Outcome> {
        self.own_setting_ran(batch, false)
    }

    /// `ahead`: other statements follow in the client's batch. A `BEGIN` is
    /// deferred then though its shard is known: a key set after it may name
    /// another.
    fn own_setting_ran(&mut self, batch: &[u8], ahead: bool) -> Option<Outcome> {
        // A failed block's shard refuses it (25P02).
        if batch.len() > 4096 || self.txn.status == b'E' {
            return None;
        }
        let one = self.one_statement(batch)?;
        let local = local_of(&one.text);
        if matches!(local, Local::Routed) {
            return None;
        }
        let start = self.out.len();
        let answer = if matches!(local, Local::Begin) {
            // As a simple query's: opened by the statement that shows its
            // shard. Sent to the home shard, a route key set in it was refused.
            if self.txn.status != b'I' || (!ahead && self.target_known().is_some()) {
                return None;
            }
            self.defer_begin(&simple_query(&one.text)).map(|()| Answer::Set("BEGIN"))
        } else {
            self.own_setting(local, begins_with_word(past_comments(&one.text), &["reset"]))?
        };
        // (A notice of the statement's comes after the acknowledgements.)
        let notices = self.out.split_off(start);
        if let Some(p) = &one.parse
            && self.keep_statement(p).is_some()
        {
            self.out.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        }
        self.out.extend_from_slice(&[b'2', 0, 0, 0, 4]);
        if one.describe == Some(b'S') {
            self.out.extend_from_slice(&[b't', 0, 0, 0, 6, 0, 0]);
        }
        if one.describe.is_some() {
            match &answer {
                Ok(Answer::Shown(name, _)) => pg::row_description(&mut self.out, &[name]),
                _ => self.out.extend_from_slice(&[b'n', 0, 0, 0, 4]),
            }
        }
        self.out.extend_from_slice(&notices);
        match answer {
            Ok(Answer::Set(tag)) => pg::command_complete(&mut self.out, tag),
            Ok(Answer::Shown(_, v)) => {
                pg::data_row(&mut self.out, &[Some(&v)]);
                pg::command_complete(&mut self.out, "SHOW");
            }
            Err((code, message)) => {
                self.error_ready(code, &message);
                return Some(Outcome::Done { error: true });
            }
        }
        pg::ready(&mut self.out, self.txn.status);
        Some(Outcome::Done { error: false })
    }

    /// Where each of the gateway's own settings ends that `batch` begins with,
    /// when one of them is the route key and the batch goes on after them; a
    /// `BEGIN` may be the first. Nothing is done yet.
    fn settings_ahead(&self, batch: &[u8]) -> Option<Vec<usize>> {
        let mut ends = Vec::new();
        let (mut from, mut at) = (0, 0);
        let mut parsed: Vec<&str> = Vec::new();
        let mut keyed = false;
        for (t, m) in pg::messages(batch) {
            at += m.len();
            // Nothing longer is one of them, nor so many.
            if at > 4096 {
                break;
            }
            match t {
                b'P' if from + m.len() == at => {}
                b'B' | b'D' => {}
                b'E' => {
                    let one = [&batch[from..at], END].concat();
                    let Some(one) = self.one_statement(&one) else { break };
                    match pg::messages(&batch[from..at]).next() {
                        Some((b'P', p)) => parsed.extend(pg::parse_parse(p).map(|(name, _)| name)),
                        // (Which text the name has is not known before the
                        // Parse of it earlier here is taken in.)
                        _ if parsed.contains(&one.bind.statement.as_str()) => break,
                        _ => {}
                    }
                    match local_of(&one.text) {
                        Local::SetRouteKey { .. } => keyed = true,
                        Local::Begin if ends.is_empty() && self.txn.status == b'I' => {}
                        Local::SetUnrouted(_)
                        | Local::SetUnroutedWrites(_)
                        | Local::SetSplitBulkWrites(_)
                        | Local::SetConsistentFanout(_)
                        | Local::ShowRouteKey
                        | Local::ShowSetting(_) => {}
                        _ => break,
                    }
                    ends.push(at);
                    from = at;
                }
                _ => break,
            }
        }
        keyed.then_some(ends)
    }

    /// Answers the gateway's own settings that a batch begins with, so that a
    /// route key is there for the statements behind it: how much of the batch
    /// is answered, and whether the last of it failed. `None` where it begins
    /// with none, or sets no key among them.
    pub(crate) fn answer_ahead(&mut self, batch: &[u8]) -> Option<(usize, bool)> {
        if self.login.pinned.is_some() || self.txn.status == b'E' {
            return None;
        }
        let ends = self.settings_ahead(batch)?;
        let mut from = 0;
        for end in ends {
            let one = [&batch[from..end], END].concat();
            let Some(text) = self.one_statement(&one).map(|one| one.text) else { break };
            let was = self.txn.status;
            let Some(outcome) = self.own_setting_ran(&one, true) else { break };
            let ok = matches!(outcome, Outcome::Done { error: false });
            if ok {
                // The Sync is the client's, behind the rest.
                self.out.truncate(self.out.len() - READY);
            }
            self.note_ran(&[text], was, ok, true);
            from = end;
            if !ok {
                return Some((from, true));
            }
        }
        (from > 0).then_some((from, false))
    }

    /// The answer to a batch that only prepares a statement of the gateway's:
    /// a shard sent it had opened the block a `BEGIN` before it left open,
    /// on another shard than the key's.
    pub(crate) fn own_setting_parsed(&mut self, batch: &[u8]) -> Option<Outcome> {
        if batch.first() != Some(&b'P') || batch.len() > 4096 || self.txn.status == b'E' {
            return None;
        }
        let msgs: Vec<(u8, &[u8])> = pg::messages(batch).take(4).collect();
        let describe = match msgs.as_slice() {
            [(b'P', _), (b'S', _)] => false,
            [(b'P', _), (b'D', d), (b'S', _)] if pg::body(d).first() == Some(&b'S') => true,
            _ => return None,
        };
        let (name, text) = pg::parse_parse(msgs[0].1)?;
        if describe && pg::cstr(&pg::body(msgs[1].1)[1..]).map(|(n, _)| n) != Some(name) {
            return None;
        }
        let shown = match local_of(text) {
            Local::ShowRouteKey => Some("rdb.route_key".to_string()),
            Local::ShowSetting(which) => Some(format!("rdb.{which}")),
            Local::Begin
            | Local::SetRouteKey { .. }
            | Local::SetUnrouted(_)
            | Local::SetUnroutedWrites(_)
            | Local::SetSplitBulkWrites(_)
            | Local::SetConsistentFanout(_) => None,
            _ => return None,
        };
        self.keep_statement(msgs[0].1)?;
        self.out.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        if describe {
            self.out.extend_from_slice(&[b't', 0, 0, 0, 6, 0, 0]);
            match shown {
                Some(name) => pg::row_description(&mut self.out, &[&name]),
                None => self.out.extend_from_slice(&[b'n', 0, 0, 0, 4]),
            }
        }
        pg::ready(&mut self.out, self.txn.status);
        Some(Outcome::Done { error: false })
    }

    /// The answer to a batch that only closes statements no shard has, as
    /// those of the gateway's settings: a driver closes its `BEGIN` before the
    /// next statement, which is the one to say on which shard the block opens.
    pub(crate) fn unsent_closed(&mut self, batch: &[u8]) -> Option<Outcome> {
        if batch.first() != Some(&b'C') || batch.len() > 4096 || self.discard_until_sync {
            return None;
        }
        let mut names = Vec::new();
        let mut synced = false;
        for (t, m) in pg::messages(batch) {
            match (t, pg::parse_close(m)) {
                (b'C', Some((b'S', name))) if !synced && !name.is_empty() && !self.on_a_shard(name) => names.push(name),
                (b'S', _) if !synced => synced = true,
                _ => return None,
            }
        }
        if !synced {
            return None;
        }
        for name in names {
            self.forget_statement(name);
            self.out.extend_from_slice(&[b'3', 0, 0, 0, 4]);
        }
        pg::ready(&mut self.out, self.txn.status);
        Some(Outcome::Done { error: false })
    }

    /// The statements a batch runs that are the gateway's to note.
    pub(crate) fn noted_in(&self, batch: &[u8]) -> Vec<String> {
        let mut noted = Vec::new();
        let mut parsed: Vec<(&str, &str)> = Vec::new();
        for (t, m) in pg::messages(batch) {
            match t {
                b'P' => {
                    let Some((name, text)) = pg::parse_parse(m) else { return noted };
                    parsed.retain(|(n, _)| *n != name);
                    // (Any other text of the name hides an earlier one.)
                    parsed.push((name, if is_noted(text) || self.strings.may_be_set(text) { text } else { "" }));
                    if parsed.len() > 64 {
                        parsed.remove(0);
                    }
                }
                b'B' => {
                    let Some(bind) = pg::parse_bind(m) else { return noted };
                    let text = match parsed.iter().rfind(|(n, _)| *n == bind.statement) {
                        Some((_, text)) => *text,
                        None => self.statements.get(bind.statement).map_or("", |s| &*s.text),
                    };
                    if !text.is_empty() && (is_noted(text) || self.strings.may_be_set(text)) {
                        noted.push(text.to_string());
                    }
                }
                _ => {}
            }
        }
        noted
    }

    /// After the statements `texts` ran, the block being open as `was` says
    /// before them: what they did to the gateway's settings. `answered`: the
    /// gateway did what they set itself.
    pub(crate) fn note_ran(&mut self, texts: &[impl AsRef<str>], was: u8, ok: bool, answered: bool) {
        let mut rolled_back = !ok;
        if ok {
            for text in texts {
                let text = text.as_ref();
                match local_of(text) {
                    Local::Discard => self.forget_own_settings(),
                    Local::End { commit } => {
                        rolled_back = !commit || was != b'T';
                        self.settle_key(!rolled_back);
                    }
                    Local::Routed => {
                        if let Some(savepoint) = savepoint_of(text) {
                            self.at_savepoint(savepoint);
                        }
                    }
                    local if !answered => {
                        let start = self.out.len();
                        let _ = self.own_setting(local, false);
                        self.out.truncate(start);
                    }
                    _ => {}
                }
            }
        }
        if self.txn.status == b'I' && !(self.keys.before.is_empty() && self.keys.savepoints.is_empty()) {
            self.settle_key(!rolled_back);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn savepoint_statements_are_told_apart() {
        for (sql, is) in [
            ("SAVEPOINT s", Some(Savepoint::Made("s".into()))),
            ("savepoint \"S\";", Some(Savepoint::Made("S".into()))),
            ("RELEASE SAVEPOINT S", Some(Savepoint::Released("s".into()))),
            ("release s", Some(Savepoint::Released("s".into()))),
            ("ROLLBACK TO s", Some(Savepoint::BackTo("s".into()))),
            ("rollback transaction to savepoint s;", Some(Savepoint::BackTo("s".into()))),
            ("/* c */ rollback to s", Some(Savepoint::BackTo("s".into()))),
            ("-- c\rrollback to s -- d", Some(Savepoint::BackTo("s".into()))),
            ("SAVEPOINT/* c */\"a; to b\";", Some(Savepoint::Made("a; to b".into()))),
            ("ROLLBACK", None),
            ("ROLLBACK -- to s", None),
            ("SELECT 1", None),
        ] {
            assert_eq!(savepoint_of(sql), is, "{sql}");
        }
    }

    /// The key a session has after `sql`, each statement having run.
    fn after(s: &mut Session, sql: &[&str]) -> String {
        for text in sql {
            let was = s.txn.status;
            match local_of(text) {
                Local::Begin => s.txn.status = b'T',
                Local::End { .. } => s.end_txn(),
                _ => {}
            }
            let ok = !matches!(s.answer_own_setting(text), Some(Outcome::Done { error: true }));
            s.note_ran(&[*text], was, ok, true);
        }
        s.local_key.as_ref().or(s.route_key.as_ref()).map(|k| k.show()).unwrap_or_default()
    }

    #[test]
    fn a_route_key_lasts_as_long_as_a_setting() {
        for (sql, key) in [
            (&["SET rdb.route_key = 1", "RESET rdb.route_key"][..], ""),
            (&["SET rdb.route_key = 1", "DISCARD ALL"], ""),
            (&["/* c */ SET rdb.route_key = 1"], "i:1"),
            (&["SET rdb.route_key = 1", "-- c\nRESET rdb.route_key"], ""),
            (&["SET rdb.route_key = 1 -- c\r", "-- c\rRESET/* d */rdb.route_key"], ""),
            (&["BEGIN -- a", "SET rdb.route_key = 1", "COMMIT/* b */"], "i:1"),
            (&["SET rdb.route_key = 1", "RESET ALL"], ""),
            (&["BEGIN", "SET rdb.route_key = 1", "COMMIT"], "i:1"),
            (&["BEGIN", "SET rdb.route_key = 1", "ROLLBACK"], ""),
            (&["SET rdb.route_key = 1", "BEGIN", "RESET rdb.route_key", "ROLLBACK"], "i:1"),
            (&["BEGIN", "SET LOCAL rdb.route_key = 1"], "i:1"),
            (&["BEGIN", "SET LOCAL rdb.route_key = 1", "RESET rdb.route_key"], ""),
            (&["BEGIN", "SET LOCAL rdb.route_key = 1", "COMMIT"], ""),
            (&["BEGIN", "SAVEPOINT a", "SET LOCAL rdb.route_key = 1", "ROLLBACK TO a"], ""),
            (&["BEGIN", "SET LOCAL rdb.route_key = 1", "SAVEPOINT a", "SET LOCAL rdb.route_key = 2", "ROLLBACK TO a"], "i:1"),
            (&["BEGIN", "SAVEPOINT a", "SET rdb.route_key = 1", "RELEASE a", "SAVEPOINT b", "RESET rdb.route_key", "ROLLBACK TO b", "COMMIT"], "i:1"),
            (&["BEGIN", "SAVEPOINT a", "SAVEPOINT b", "SET rdb.route_key = 1", "ROLLBACK TO a", "COMMIT"], ""),
            (&["BEGIN", "SET rdb.route_key = 1", "SAVEPOINT a", "ROLLBACK TO a", "ROLLBACK"], ""),
        ] {
            let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
            assert_eq!(after(&mut s, sql), key, "{sql:?}");
        }
        // More savepoints than are remembered: back to the block's start.
        let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
        after(&mut s, &["BEGIN", "SAVEPOINT first", "SET rdb.route_key = 1"]);
        for _ in 0..SAVEPOINTS + 5 {
            after(&mut s, &["SAVEPOINT s"]);
        }
        assert_eq!(after(&mut s, &["ROLLBACK TO first"]), "");
    }

    /// A change no Sync has ended yet goes with an error before the Sync, or
    /// with the block that opened behind it.
    #[test]
    fn a_route_key_set_before_a_flush_goes_with_what_fails_behind_it() {
        // (What follows the Flush, and the key then.)
        for (block, ok, key) in [(None, true, "i:2"), (None, false, "i:1"), (Some("COMMIT"), true, "i:2"), (Some("ROLLBACK"), true, "i:1")] {
            let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
            after(&mut s, &["SET rdb.route_key = 1"]);
            s.keep_key();
            assert_eq!(after(&mut s, &["SET rdb.route_key = 2"]), "i:2");
            s.settle_key_at_sync(true, false);
            // The key of the first change is the one that comes back.
            s.keep_key();
            if block.is_some() {
                after(&mut s, &["BEGIN"]);
            }
            s.settle_key_at_sync(ok, true);
            assert!(s.key_at_sync.is_none());
            assert_eq!(after(&mut s, block.as_slice()), key, "{block:?} {ok}");
            // Over: a later failure takes nothing back.
            s.settle_key_at_sync(false, true);
            assert_eq!(after(&mut s, &[]), key, "{block:?} {ok}, later");
        }
    }

    /// Parse, Bind, Describe and Execute of `sql`.
    fn run_of(sql: &str) -> Vec<u8> {
        let mut m = Vec::new();
        pg::encode_parse(&mut m, "", sql, &[]);
        pg::encode_bind(&mut m, &pg::parse_bind_all(&[b'B', 0, 0, 0, 12, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap());
        pg::encode_describe(&mut m, b'P');
        pg::encode_execute(&mut m);
        m
    }

    #[test]
    fn a_route_key_is_there_for_what_follows_it_in_its_batch() {
        let batch = |of: &[&str]| of.iter().flat_map(|sql| run_of(sql)).chain(END.iter().copied()).collect::<Vec<u8>>();
        let tags = |out: &[u8]| pg::messages(out).map(|(t, _)| t as char).collect::<String>();
        let key = |s: &Session| s.local_key.as_ref().or(s.route_key.as_ref()).map(|k| k.show()).unwrap_or_default();
        for (sql, ahead, said, is, status) in [
            (&["SET rdb.route_key = 1", "INSERT INTO t VALUES (1)"][..], 1, "12nC", "i:1", b'I'),
            (&["BEGIN", "SET LOCAL rdb.route_key = 1", "INSERT INTO t VALUES (1)"], 2, "12nC12nC", "i:1", b'T'),
            (&["SET rdb.route_key = 1", "SHOW rdb.route_key"], 2, "12nC12TDC", "i:1", b'I'),
            (&["SET rdb.route_key = 1", "SELECT 1", "RESET rdb.route_key"], 1, "12nC", "i:1", b'I'),
            // No key is set before the first of the others.
            (&["INSERT INTO t VALUES (1)", "SET rdb.route_key = 1"], 0, "", "", b'I'),
            (&["SET rdb.unrouted = 'refuse'", "SELECT 1"], 0, "", "", b'I'),
            (&["BEGIN", "SELECT 1"], 0, "", "", b'I'),
        ] {
            let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
            let until: usize = sql[..ahead].iter().map(|q| run_of(q).len()).sum();
            assert_eq!(s.answer_ahead(&batch(sql)), (ahead > 0).then_some((until, false)), "{sql:?}");
            assert_eq!((tags(&s.out).as_str(), key(&s).as_str(), s.txn.status), (said, is, status), "{sql:?}");
        }
        // A `BEGIN` with a key known already is held back for the next one.
        let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
        after(&mut s, &["SET rdb.route_key = 1"]);
        s.out.clear();
        assert!(s.answer_ahead(&batch(&["BEGIN", "SET LOCAL rdb.route_key = 2", "SELECT 1"])).is_some());
        assert_eq!((key(&s).as_str(), s.txn.pending_queries), ("i:2", 1));
        // One that fails is the last of the batch.
        let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
        let bad = ["SET rdb.route_key = 'i:x'", "SELECT 1"];
        assert_eq!(s.answer_ahead(&batch(&bad)), Some((run_of(bad[0]).len(), true)));
        assert_eq!(tags(&s.out), "12nEZ");
        // A login kept to its shard has no key to set.
        let mut s = crate::session::tests::session_of(crate::config::Config::default(), Some(0));
        assert_eq!(s.answer_ahead(&batch(&["SET rdb.route_key = 1", "SELECT 1"])), None);
    }

    #[test]
    fn the_shards_mark_is_not_the_clients_to_set() {
        let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
        for sql in ["SET rdb.shard_named = on", "set session rdb.shard_named to 'on'", "RESET rdb.shard_named", "SET LOCAL rdb.shard_named = on"] {
            assert!(matches!(s.answer_own_setting(sql), Some(Outcome::Done { error: true })), "{sql}");
        }
    }
}

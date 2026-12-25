//! `standard_conforming_strings`, which says how a client reads the strings it
//! writes: kept as its shard has it, and told to the client, which a session
//! behind a gateway is not told by its shard.
//!
//! The shard's own word ([`crate::core::Told::setting`]) comes with an answer
//! that ended outside a block, and where the shards say anything at all. In a
//! block, the statements that ran say it.

use crate::pg;
use crate::route_key::{Savepoint, savepoint_of};
use crate::session::{Local, Outcome, Session, begins_with_word, local_of, past_comments};
use crate::split;

/// The setting's name.
pub(crate) const NAME: &str = "standard_conforming_strings";

/// How many savepoints are remembered for `ROLLBACK TO`.
const SAVEPOINTS: usize = 64;

/// What a statement does to the setting, once it has run: `true` for off.
#[derive(Debug, PartialEq)]
enum Change {
    Session(bool),
    Local(bool),
    Ends { commit: bool },
    At(Savepoint),
    /// It may have set it, to what is not read here.
    Unread,
}

/// The setting while a block that changed it is open.
#[derive(Debug, Default)]
struct Block {
    /// Before the block.
    before: bool,
    /// Once it is committed. `None` where that is not known: what it was, if
    /// its shard says nothing else.
    session: Option<bool>,
    /// What it is now is not known either.
    unsure: bool,
    /// Each savepoint made since: the value then, [`Self::session`] and
    /// [`Self::unsure`].
    savepoints: Vec<(String, bool, Option<bool>, bool)>,
}

impl Block {
    fn new(off: bool) -> Block {
        Block { before: off, session: Some(off), unsure: false, savepoints: Vec::new() }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Strings {
    /// It is off, and the client was told so.
    off: bool,
    /// What the statements that are being run do.
    asked: Vec<Change>,
    block: Option<Block>,
}

/// Whether `value` is off, as a shard reads it.
fn is_off(value: &str) -> Option<bool> {
    let v = value.to_ascii_lowercase();
    match v.as_str() {
        "" | "o" => None,
        "0" | "of" | "off" => Some(true),
        "1" | "on" | "default" => Some(false),
        v if "false".starts_with(v) || "no".starts_with(v) => Some(true),
        v if "true".starts_with(v) || "yes".starts_with(v) => Some(false),
        _ => None,
    }
}

/// The function that sets as `SET` does.
const SET_CONFIG: &str = "set_config";

/// Where `text` has `word`, a name with a `_` in it, in any case.
fn places<'a>(text: &'a str, word: &'static str) -> impl Iterator<Item = usize> + 'a {
    let before = word.find('_').unwrap_or(0);
    text.match_indices('_').filter_map(move |(at, _)| {
        let from = at.checked_sub(before)?;
        text.as_bytes().get(from..from + word.len())?.eq_ignore_ascii_case(word.as_bytes()).then_some(from)
    })
}

/// Whether `text`, which [`change_of`] does not read, may set it all the same:
/// with `set_config`, unless that names another setting, or in a `DO` body.
fn may_set(text: &str) -> bool {
    if places(text, NAME).next().is_some() {
        return begins_with_word(past_comments(text), &["do"]) || places(text, SET_CONFIG).next().is_some();
    }
    places(text, SET_CONFIG).any(|at| {
        let args = split::past(&text[at + SET_CONFIG.len()..]).strip_prefix('(').map(split::past);
        !args.is_some_and(|args| args.starts_with('\''))
    })
}

/// Whether `text` is `SELECT set_config(…`.
fn is_set_config(text: &str) -> bool {
    if !begins_with_word(text, &["select"]) {
        return false;
    }
    let called = split::past(&text[6..]);
    let called = match called.get(..11) {
        Some(schema) if schema.eq_ignore_ascii_case("pg_catalog.") => &called[11..],
        _ => called,
    };
    called.get(..SET_CONFIG.len()).is_some_and(|f| f.eq_ignore_ascii_case(SET_CONFIG))
}

/// The change a `SET` or `RESET` of the setting by its name makes, or a
/// `SELECT set_config(…)` of it with nothing else.
fn change_of(text: &str) -> Option<Change> {
    let text = past_comments(text);
    let called = is_set_config(text);
    if !called && !begins_with_word(text, &["set", "reset"]) {
        return None;
    }
    let one = split::one(text)?;
    if one.len() > 256 {
        return None;
    }
    let one = one.replace('=', " = ").replace(['\'', '"'], " ").to_ascii_lowercase();
    if called {
        let one = one.replace(['(', ')', ','], " ");
        let words: Vec<&str> = one.split_whitespace().collect();
        return match words.as_slice() {
            ["select", _, NAME, v, local] => match (is_off(v)?, is_off(local)?) {
                (off, true) => Some(Change::Session(off)),
                (off, false) => Some(Change::Local(off)),
            },
            _ => None,
        };
    }
    let words: Vec<&str> = one.split_whitespace().collect();
    match words.as_slice() {
        ["reset", NAME] => Some(Change::Session(false)),
        ["set", "local", NAME, "=" | "to", v] => is_off(v).map(Change::Local),
        ["set", NAME, "=" | "to", v] | ["set", "session", NAME, "=" | "to", v] => is_off(v).map(Change::Session),
        _ => None,
    }
}

/// Whether `text` sets it, for [`Session::noted_in`].
pub(crate) fn sets(text: &str) -> bool {
    change_of(text).is_some()
}

impl Strings {
    /// It is off, was in this block, or may be once what was asked is done.
    fn touched(&self) -> bool {
        self.off || self.block.is_some() || !self.asked.is_empty()
    }

    /// Whether `text` may set it as [`sets`] does not see, where that matters.
    pub(crate) fn may_be_set(&self, text: &str) -> bool {
        self.touched() && may_set(text)
    }

    /// `text`, one statement or several, is about to run.
    /// `failed`: in a block that failed, which `COMMIT` rolls back.
    pub(crate) fn ask(&mut self, text: &str, mut failed: bool) {
        if !self.touched() && places(text, NAME).next().is_none() {
            return;
        }
        for one in split::statements(text) {
            // (The `;` and the END in such a body are the function's.)
            if begins_with_word(past_comments(one), &["create"]) && split::words(one).any(|(_, w)| w.eq_ignore_ascii_case("atomic")) {
                break;
            }
            self.ask_one(one, failed);
            failed &= !matches!(self.asked.last(), Some(Change::Ends { .. }));
        }
    }

    fn ask_one(&mut self, text: &str, failed: bool) {
        let change = match local_of(text) {
            Local::Discard => Some(Change::Session(false)),
            Local::End { commit } => Some(Change::Ends { commit: commit && !failed }),
            Local::SessionSet | Local::SetLocal => change_of(text),
            Local::Routed => savepoint_of(text).map(Change::At).or_else(|| change_of(text)).or_else(|| may_set(text).then_some(Change::Unread)),
            _ => None,
        };
        self.asked.extend(change);
    }

    /// The value once what was asked is done: `ok`, whether it was; `open`,
    /// whether a block is open behind it.
    fn done(&mut self, ok: bool, open: bool) -> bool {
        let mut off = self.off;
        for change in std::mem::take(&mut self.asked) {
            if !ok {
                break;
            }
            match change {
                Change::Session(v) => {
                    let b = self.block.get_or_insert_with(|| Block::new(off));
                    (b.session, b.unsure) = (Some(v), false);
                    off = v;
                }
                Change::Local(v) => {
                    self.block.get_or_insert_with(|| Block::new(off)).unsure = false;
                    off = v;
                }
                Change::Unread => {
                    let b = self.block.get_or_insert_with(|| Block::new(off));
                    (b.session, b.unsure) = (None, true);
                }
                Change::Ends { commit } => {
                    if let Some(b) = self.block.take() {
                        off = b.session.filter(|_| commit).unwrap_or(b.before);
                    }
                }
                Change::At(savepoint) => {
                    let Some(b) = self.block.as_mut() else { continue };
                    match savepoint {
                        Savepoint::Made(name) => {
                            if b.savepoints.len() == SAVEPOINTS {
                                b.savepoints.remove(0);
                            }
                            b.savepoints.push((name, off, b.session, b.unsure));
                        }
                        Savepoint::Released(name) => {
                            let at = b.savepoints.iter().rposition(|(n, ..)| *n == name).unwrap_or(0);
                            b.savepoints.truncate(at);
                        }
                        // One not remembered is older than the change.
                        Savepoint::BackTo(name) => match b.savepoints.iter().rposition(|(n, ..)| *n == name) {
                            Some(at) => {
                                (off, b.session, b.unsure) = (b.savepoints[at].1, b.savepoints[at].2, b.savepoints[at].3);
                                b.savepoints.truncate(at + 1);
                            }
                            None => {
                                (off, b.session, b.unsure) = (b.before, Some(b.before), false);
                                b.savepoints.clear();
                            }
                        },
                    }
                }
            }
        }
        if !open && let Some(b) = self.block.take() {
            off = b.session.filter(|_| ok).unwrap_or(b.before);
        }
        off
    }
}

impl Session {
    /// What was asked ran: `ok`, whether it did, `status` the block's then,
    /// and `said` what its shard says the setting is now (`None`: nothing).
    /// The client is told of a change before the answer ends.
    pub(crate) fn strings_ran(&mut self, ok: bool, status: u8, said: Option<&str>) {
        let off = self.strings.done(ok, status != b'I');
        let off = said.map_or(off, |v| is_off(v).unwrap_or(false));
        if off == self.strings.off {
            return;
        }
        self.strings.off = off;
        let mut told = Vec::new();
        pg::parameter_status(&mut told, NAME, if off { "off" } else { "on" });
        let n = self.out.len();
        let at = if n >= 6 && self.out[n - 6..n - 1] == [b'Z', 0, 0, 0, 5] { n - 6 } else { n };
        drop(self.out.splice(at..at, told));
    }

    /// [`Self::strings_ran`] of a statement whose `outcome` is known. What a
    /// Flush sent is done with its Sync.
    pub(crate) fn strings_settled(&mut self, outcome: &Outcome) {
        if self.part.is_none() {
            let status = self.txn.status;
            self.strings_ran(matches!(outcome, Outcome::Done { error: false }), status, None);
        }
    }

    /// The refusal of a text with a string that a client means otherwise than
    /// it is read, as a shard refuses it: before the gateway reads anything
    /// out of it, or sends a part of it. A batch that changes the setting is
    /// its shard's to judge, and so is a text where it is not known here.
    pub(crate) fn unread_escape<'a>(&self, texts: impl IntoIterator<Item = &'a str>) -> Result<(), (&'static str, String)> {
        let changes = |c: &Change| matches!(c, Change::Session(_) | Change::Local(_) | Change::Unread);
        let unsure = self.strings.block.as_ref().is_some_and(|b| b.unsure);
        if !self.strings.off || unsure || self.strings.asked.iter().any(changes) || !texts.into_iter().any(split::backslash_in_plain_string) {
            return Ok(());
        }
        Err((
            "0A000",
            "a backslash in a string without E is not read as an escape, though standard_conforming_strings is off: \
             write the string as E'...', or SET standard_conforming_strings = on"
                .to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_statements_that_set_it_are_told_apart() {
        for (sql, is) in [
            ("SET standard_conforming_strings = off", Some(Change::Session(true))),
            ("-- a\rset/* b */session Standard_Conforming_Strings TO 'OFF'; -- c", Some(Change::Session(true))),
            ("SET LOCAL \"standard_conforming_strings\"=no", Some(Change::Local(true))),
            ("SET standard_conforming_strings TO DEFAULT", Some(Change::Session(false))),
            ("SET standard_conforming_strings = t", Some(Change::Session(false))),
            ("RESET standard_conforming_strings", Some(Change::Session(false))),
            ("SET standard_conforming_strings = o", None),
            ("SET search_path = off", None),
            ("SET standard_conforming_strings = off; SELECT 1", None),
            ("SELECT 'SET standard_conforming_strings = off'", None),
            ("SELECT set_config('standard_conforming_strings', 'off', true)", Some(Change::Local(true))),
            ("select/* a */PG_CATALOG.set_config( 'Standard_conforming_strings','on',false ) ;", Some(Change::Session(false))),
            ("SELECT set_config('standard_conforming_strings', $1, true)", None),
            ("SELECT set_config('app.org', 'off', true)", None),
        ] {
            assert_eq!(change_of(sql), is, "{sql}");
        }
        for (sql, may) in [
            ("SELECT set_config('standard_conforming_strings', $1, true)", true),
            ("SELECT 1, SET_CONFIG ( $1, $2, true)", true),
            ("DO $$ BEGIN SET standard_conforming_strings = on; END $$", true),
            ("DO $$ BEGIN PERFORM set_config(n, 'on', true); END $$", true),
            ("SELECT set_config( 'app.org', $1, true)", false),
            ("SELECT current_setting('standard_conforming_strings')", false),
            ("SELECT a_b, _set FROM t_é", false),
        ] {
            assert_eq!(may_set(sql), may, "{sql}");
        }
    }

    /// The setting after `sql`, each statement having run.
    fn after(sql: &[&str]) -> bool {
        let mut s = Strings::default();
        let mut open = false;
        for text in sql {
            s.ask(text, false);
            match local_of(text) {
                Local::Begin => open = true,
                Local::End { .. } => open = false,
                _ => {}
            }
            s.off = s.done(true, open);
        }
        s.off
    }

    #[test]
    fn it_lasts_as_long_as_a_setting() {
        const OFF: &str = "SET standard_conforming_strings = off";
        const LOCAL: &str = "SET LOCAL standard_conforming_strings = off";
        const ON: &str = "SET standard_conforming_strings = on";
        for (sql, off) in [
            (&[OFF][..], true),
            (&[OFF, ON], false),
            (&[OFF, "RESET ALL"], false),
            (&[OFF, "DISCARD ALL"], false),
            (&[LOCAL], false),
            (&["BEGIN", LOCAL], true),
            (&["BEGIN", LOCAL, "COMMIT"], false),
            (&["BEGIN", OFF, "COMMIT -- c"], true),
            (&["BEGIN", OFF, "ROLLBACK"], false),
            (&[OFF, "BEGIN", ON, "ROLLBACK"], true),
            (&["BEGIN", OFF, LOCAL, "SELECT 1", "COMMIT"], true),
            (&["BEGIN", "SAVEPOINT a", OFF, "ROLLBACK TO a"], false),
            (&["BEGIN", "SAVEPOINT a", OFF, "ROLLBACK TO a", "COMMIT"], false),
            (&["BEGIN", OFF, "SAVEPOINT a", ON, "ROLLBACK TO a", "COMMIT"], true),
            (&["BEGIN", OFF, "SAVEPOINT a", "RELEASE a", "COMMIT"], true),
        ] {
            assert_eq!(after(sql), off, "{sql:?}");
        }
        let mut s = Strings::default();
        s.ask(OFF, false);
        assert!(!s.done(false, false), "one that failed sets nothing");
        s.ask(OFF, false);
        s.off = s.done(true, true);
        s.ask("COMMIT", true);
        assert!(s.off && !s.done(true, false), "a failed block's COMMIT rolls it back");
    }

    /// What a request of several statements, or `set_config`, does in a block,
    /// where the shard says nothing of it.
    #[test]
    fn it_is_followed_through_several_statements() {
        const OFF: &str = "SET standard_conforming_strings = off";
        // (The requests, whether a block is open behind each, and what is known
        // then: off, on, or neither.)
        for (sql, is) in [
            (&[(OFF, false), ("BEGIN; SET LOCAL standard_conforming_strings = on", true)][..], Some(false)),
            (&[(OFF, false), ("BEGIN", true), ("SELECT set_config('standard_conforming_strings','on',true)", true)], Some(false)),
            (&[(OFF, false), ("BEGIN; SET LOCAL standard_conforming_strings = on", true), ("SELECT 1; COMMIT", false)], Some(true)),
            (&[("BEGIN; SET standard_conforming_strings = off", true)], Some(true)),
            (&[("BEGIN; SET standard_conforming_strings = off;", true), ("ROLLBACK; SELECT 1", false)], Some(false)),
            (&[("BEGIN; SET standard_conforming_strings = off; COMMIT; BEGIN", true), ("ROLLBACK", false)], Some(true)),
            (&[(OFF, false), ("BEGIN", true), ("SELECT set_config($1, $2, true)", true)], None),
            (&[(OFF, false), ("BEGIN", true), ("SELECT set_config($1, $2, true)", true), ("COMMIT", false)], Some(true)),
            (&[(OFF, false), ("BEGIN; SAVEPOINT a", true), ("SELECT set_config($1, $2, true)", true), ("ROLLBACK TO a", true)], Some(true)),
            (&[(OFF, false), ("BEGIN; SELECT set_config($1, $2, true)", true), ("SET LOCAL standard_conforming_strings = on", true)], Some(false)),
            (&[("BEGIN; SET standard_conforming_strings = off", true), ("CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1; END; SELECT 1", true), ("ROLLBACK", false)], Some(false)),
        ] {
            let mut s = Strings::default();
            for (text, open) in sql {
                s.ask(text, false);
                s.off = s.done(true, *open);
            }
            let unsure = s.block.as_ref().is_some_and(|b| b.unsure);
            assert_eq!((!unsure).then_some(s.off), is, "{sql:?}");
        }
        let mut s = Strings::default();
        s.ask("SELECT 'a;b'; INSERT INTO t VALUES (1)", false);
        assert!(s.asked.is_empty(), "nothing is kept of a session that has no use for it");
    }

    fn told(s: &Session) -> Vec<String> {
        pg::messages(&s.out)
            .map(|(t, m)| match t {
                b'S' => String::from_utf8_lossy(pg::body(m)).replace('\0', " ").trim_end().to_string(),
                t => (t as char).to_string(),
            })
            .collect()
    }

    #[test]
    fn the_client_is_told_before_its_answer_ends() {
        let mut s = crate::session::tests::session_of(crate::config::Config::default(), None);
        let texts = |s: &Session, text: &str| s.unread_escape([text]).is_err();
        assert!(!texts(&s, "SELECT 'a\\'"));
        s.strings.ask("SET standard_conforming_strings = off", false);
        pg::command_complete(&mut s.out, "SET");
        pg::ready(&mut s.out, b'I');
        s.strings_ran(true, b'I', None);
        assert_eq!(told(&s), ["C", "standard_conforming_strings off", "Z"]);
        // Said once: the shard's own word on it is the same.
        s.strings_ran(true, b'I', Some("off"));
        assert_eq!(told(&s).len(), 3);
        assert!(texts(&s, "SELECT 'a\\'") && !texts(&s, "SELECT E'a\\''"));
        // A statement in the same batch may change it.
        s.strings.ask("SET standard_conforming_strings = on", false);
        assert!(!texts(&s, "SELECT 'a\\'"));
        s.out.clear();
        s.strings_ran(false, b'I', None);
        assert!(told(&s).is_empty(), "it failed");
        // Whatever set it: the shard's word.
        s.strings_ran(true, b'I', Some(""));
        assert_eq!(told(&s), ["standard_conforming_strings on"]);
        // In a block too, before the request's answer ends.
        s.out.clear();
        s.strings.ask("BEGIN; SET standard_conforming_strings = off", false);
        pg::ready(&mut s.out, b'T');
        s.strings_ran(true, b'T', None);
        assert_eq!(told(&s), ["standard_conforming_strings off", "Z"]);
        assert!(texts(&s, "SELECT 'a\\'"));
        s.strings.ask("SELECT set_config($1, $2, true)", false);
        s.strings_ran(true, b'T', None);
        assert!(!texts(&s, "SELECT 'a\\'"), "its shard knows, and judges it");
    }
}

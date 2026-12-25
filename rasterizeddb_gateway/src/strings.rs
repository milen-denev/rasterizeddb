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
}

/// The setting while a block that changed it is open.
#[derive(Debug, Default)]
struct Block {
    /// Before the block.
    before: bool,
    /// Once it is committed.
    session: bool,
    /// Each savepoint made since: the value then, and [`Self::session`].
    savepoints: Vec<(String, bool, bool)>,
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

/// The change a `SET` or `RESET` of the setting by its name makes.
fn change_of(text: &str) -> Option<Change> {
    let text = past_comments(text);
    if !begins_with_word(text, &["set", "reset"]) {
        return None;
    }
    let one = split::one(text)?;
    if one.len() > 256 {
        return None;
    }
    let one = one.replace('=', " = ").replace(['\'', '"'], " ").to_ascii_lowercase();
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
    /// `text` is about to run.
    /// `failed`: in a block that failed, which `COMMIT` rolls back.
    pub(crate) fn ask(&mut self, text: &str, failed: bool) {
        let change = match local_of(text) {
            Local::Discard => Some(Change::Session(false)),
            Local::End { commit } => Some(Change::Ends { commit: commit && !failed }),
            Local::SessionSet | Local::SetLocal => change_of(text),
            Local::Routed => savepoint_of(text).map(Change::At),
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
                    self.block.get_or_insert(Block { before: off, session: off, savepoints: Vec::new() }).session = v;
                    off = v;
                }
                Change::Local(v) => {
                    self.block.get_or_insert(Block { before: off, session: off, savepoints: Vec::new() });
                    off = v;
                }
                Change::Ends { commit } => {
                    if let Some(b) = self.block.take() {
                        off = if commit { b.session } else { b.before };
                    }
                }
                Change::At(savepoint) => {
                    let Some(b) = self.block.as_mut() else { continue };
                    match savepoint {
                        Savepoint::Made(name) => {
                            if b.savepoints.len() == SAVEPOINTS {
                                b.savepoints.remove(0);
                            }
                            b.savepoints.push((name, off, b.session));
                        }
                        Savepoint::Released(name) => {
                            let at = b.savepoints.iter().rposition(|(n, ..)| *n == name).unwrap_or(0);
                            b.savepoints.truncate(at);
                        }
                        // One not remembered is older than the change.
                        Savepoint::BackTo(name) => match b.savepoints.iter().rposition(|(n, ..)| *n == name) {
                            Some(at) => {
                                (off, b.session) = (b.savepoints[at].1, b.savepoints[at].2);
                                b.savepoints.truncate(at + 1);
                            }
                            None => {
                                (off, b.session) = (b.before, b.before);
                                b.savepoints.clear();
                            }
                        },
                    }
                }
            }
        }
        if !open && let Some(b) = self.block.take() {
            off = if ok { b.session } else { b.before };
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
    /// its shard's to judge.
    pub(crate) fn unread_escape<'a>(&self, texts: impl IntoIterator<Item = &'a str>) -> Result<(), (&'static str, String)> {
        let changes = |c: &Change| matches!(c, Change::Session(_) | Change::Local(_));
        if !self.strings.off || self.strings.asked.iter().any(changes) || !texts.into_iter().any(split::backslash_in_plain_string) {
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
        ] {
            assert_eq!(change_of(sql), is, "{sql}");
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
    }
}

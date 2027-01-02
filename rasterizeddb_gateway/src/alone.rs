//! A database that one shard of several has.
//!
//! A schema change that names no shard is refused where the map has more than
//! one: made on one of them it would leave the shards with different schemas.
//! For a database that no other shard has there is nothing to differ from,
//! but its shard cannot know that. So the gateway asks the others, once for a
//! statement or a transaction block that would be refused, and says to the
//! shard what they answered (`SET rdb.shard_named = alone`). A shard that
//! does not answer may have the database: the change stays refused.
//!
//! What is about more than the database (a role, another database) is still
//! every shard's: refused here, or by the shard in a block or a function.

use std::time::Duration;

use rasterizeddb_router::rshard::{Request, Response, Source};

use crate::pg;
use crate::session::{Session, begins_with_word, past_comments};

/// How long the other shards have to answer.
const ANSWERED_IN: Duration = Duration::from_secs(2);

/// Who chose a shard, as its session was told ([`Session::tell_named`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Named {
    /// The gateway.
    No,
    /// The client, by a route key.
    ByKey,
    /// Nobody had to: no other shard has the database.
    Alone,
}

impl Named {
    pub(crate) fn told(self) -> &'static str {
        match self {
            Named::No => "SET rdb.shard_named = off",
            Named::ByKey => "SET rdb.shard_named = on",
            Named::Alone => "SET rdb.shard_named = alone",
        }
    }
}

/// The first words of what a template refuses for want of a route key and
/// that needs none where one shard has the database.
const CHANGES: &[&str] = &[
    "create", "alter", "drop", "comment", "grant", "revoke", "reassign", "security", "shard", "truncate", "reindex", "vacuum", "refresh",
];

/// ...and of what runs a body the gateway does not see into.
const BODIES: &[&str] = &["do", "call", "execute"];

const QUERIES: &[&str] = &["select", "with", "values", "explain"];

/// `text` from its first word on, past comments and parentheses.
fn first_word_on(text: &str) -> &str {
    let mut t = past_comments(text);
    while let Some(inside) = t.strip_prefix('(') {
        t = past_comments(inside);
    }
    t
}

/// The words of `text`, past what stands between them; a quoted one is `?`.
fn words(text: &str) -> impl Iterator<Item = &str> {
    let mut t = text;
    std::iter::from_fn(move || {
        loop {
            t = past_comments(t);
            let first = t.chars().next()?;
            if first.is_ascii_alphanumeric() || first == '_' {
                let (word, rest) = t.split_at(t.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(t.len()));
                t = rest;
                return Some(word);
            }
            t = &t[first.len_utf8()..];
            if first == '"' {
                t = t.find('"').map_or("", |end| &t[end + 1..]);
                return Some("?");
            }
        }
    })
}

fn has_word(text: &str, words: &[&str]) -> bool {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).any(|w| words.iter().any(|x| x.eq_ignore_ascii_case(w)))
}

/// Whether `text` is about more than the session's database: the other shards
/// have roles and databases of their own.
pub(crate) fn of_the_server(text: &str) -> bool {
    const WHAT: &[&str] = &["role", "user", "group", "database", "tablespace", "branch", "system"];
    let t = first_word_on(text);
    if !begins_with_word(t, CHANGES) {
        return false;
    }
    let what = |w: &str| WHAT.iter().any(|x| x.eq_ignore_ascii_case(w));
    if begins_with_word(t, &["comment"]) {
        return words(t).nth(2).is_some_and(what);
    }
    // A role given to a role; a privilege is `ON` something.
    if begins_with_word(t, &["grant", "revoke"]) {
        let mut on = words(t).skip_while(|w| !w.eq_ignore_ascii_case("on"));
        return on.next().is_none() || on.next().is_some_and(what);
    }
    words(t).nth(1).is_some_and(what)
}

/// Whether `text`, refused for want of a route key, is a schema change (or
/// empties or rebuilds a table) of the session's database.
pub(crate) fn changes(text: &str) -> bool {
    let t = first_word_on(text);
    let made = begins_with_word(t, CHANGES) || (begins_with_word(t, QUERIES) && has_word(t, &["into", "create"]));
    made && !of_the_server(t)
}

/// Whether `text`, where a refusal of its shard would be the client's to see
/// (in a block, beside other statements), may change a schema. A yes too many
/// costs a question.
fn may_change(text: &str) -> bool {
    let t = first_word_on(text);
    // A call: of a function that may.
    let calls = t.contains('(');
    if t.trim_end().trim_end_matches(';').contains(';') {
        return has_word(t, CHANGES) || has_word(t, BODIES) || (calls && has_word(t, &["select", "with"]));
    }
    begins_with_word(t, CHANGES) || begins_with_word(t, BODIES) || (begins_with_word(t, QUERIES) && (calls || has_word(t, &["into", "create"])))
}

/// Whether the refusals in `reply` are those of a change that reaches one
/// shard of several (`rasterizeddb_core`'s `pgwire::one_shard`), not of rows
/// that are elsewhere.
pub(crate) fn refused_on_one_shard(reply: &[u8]) -> bool {
    pg::messages(reply).filter(|(t, _)| *t == b'E').filter_map(|(_, m)| pg::error_message(m)).any(|m| {
        m.contains("this schema change would be made on one shard") || m.contains("this would change one shard's copy")
    })
}

impl Session {
    /// A statement of its own begins, or a block: what was found for the last
    /// one may have changed since.
    pub(crate) fn look_again(&mut self) {
        self.alone = None;
        self.alone_asked = false;
    }

    /// Whether the statement goes to its shard because no other has the
    /// database.
    pub(crate) fn goes_alone(&self) -> bool {
        self.alone.is_some() && self.local_key.is_none() && self.route_key.is_none()
    }

    /// Whether there is something to ask ([`Self::ask_alone`]).
    fn may_be_alone(&self) -> bool {
        !self.alone_asked
            && self.txn.status != b'E'
            && self.target_known().is_none()
            && self.core.map().shards().len() > 1
            && !self.schema.is_elsewhere()
    }

    /// Asks the other shards whether they have the session's database. `true`:
    /// none has, and the statement (the block) goes to the home shard as one
    /// that names it. Asked once, up to [`Self::look_again`].
    pub(crate) async fn ask_alone(&mut self) -> bool {
        if !self.may_be_alone() {
            return false;
        }
        let map = self.core.map();
        let home = self.core.shared.home(&map);
        // A block on another shard: that one has it.
        if self.txn.shard.is_some_and(|s| s != home) {
            return false;
        }
        self.alone_asked = true;
        // The cheapest question that names a database: a shard without it
        // says so before it reads the text.
        let ask = Request::Classify { database: self.login.database.clone(), schema_epoch: 0, source: Source::Shape, text: "SELECT 1".to_string() }.encode();
        let mut asked = Vec::new();
        for shard in map.shards().iter().map(|s| s.id).filter(|s| *s != home) {
            let Ok(link) = self.core.link(shard) else { return false };
            let (core, ask) = (self.core.clone(), ask.clone());
            asked.push(tokio::task::spawn_local(async move { link.call_now(&core, &ask).await }));
        }
        let absent = tokio::time::timeout(ANSWERED_IN, async {
            for answer in asked {
                match answer.await {
                    Ok(Ok(Response::Refused(r))) if r.sqlstate == *b"3D000" => {}
                    _ => return false,
                }
            }
            true
        })
        .await
        .unwrap_or(false);
        if absent {
            self.alone = Some(home);
        } else {
            self.schema.seen_elsewhere();
        }
        absent
    }

    /// Before a simple query that its shard's refusal would fail for good:
    /// one in a block, or of several statements.
    pub(crate) async fn ask_before(&mut self, text: &str) {
        let several = || text.trim_end().trim_end_matches(';').contains(';');
        if self.may_be_alone() && (self.txn.status != b'I' || several()) && may_change(text) {
            Box::pin(self.ask_alone()).await;
        }
    }

    /// [`Self::ask_before`] of an extended-protocol batch.
    pub(crate) async fn ask_before_batch(&mut self, batch: &[u8]) {
        let several = || pg::messages(batch).filter(|(t, _)| *t == b'E').take(2).count() > 1;
        if self.may_be_alone() && (self.txn.status != b'I' || several()) && self.batch_has(batch, may_change) {
            Box::pin(self.ask_alone()).await;
        }
    }

    /// Whether `is` holds of a statement that `batch` parses or binds.
    pub(crate) fn batch_has(&self, batch: &[u8], is: fn(&str) -> bool) -> bool {
        pg::messages(batch).any(|(t, m)| match t {
            b'P' => pg::parse_parse(m).is_some_and(|(_, text)| is(text)),
            b'B' => pg::parse_bind(m).and_then(|b| self.statements.get(b.statement)).is_some_and(|s| is(&s.text)),
            _ => false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_change_of_the_database_is_told_from_the_servers() {
        for sql in [
            "CREATE TABLE t (id INT)",
            "; /* c */ drop table t",
            "SELECT 1 AS x INTO t",
            "(SELECT 1 AS x INTO t)",
            "EXPLAIN ANALYZE CREATE TABLE t AS SELECT 1",
            "GRANT SELECT ON t TO r",
            "COMMENT ON TABLE t IS 'x'",
            "TRUNCATE t",
        ] {
            assert!(changes(sql), "{sql}");
        }
        for sql in ["CREATE ROLE r", "-- c\nDROP DATABASE d;", "GRANT a TO b", "COMMENT ON ROLE r IS 'x'", "GRANT CONNECT ON DATABASE d TO r", "ALTER SYSTEM SET a = 1", "DROP/* c */DATABASE d", "create -- c\n user u"] {
            assert!(of_the_server(sql) && !changes(sql), "{sql}");
        }
        for sql in ["SELECT id FROM t", "INSERT INTO t VALUES (1)", "UPDATE t SET v = 1", "DO $$ BEGIN END $$"] {
            assert!(!changes(sql), "{sql}");
        }
    }

    #[test]
    fn what_may_change_a_schema_unseen_is_asked_about() {
        for sql in ["DO $$ BEGIN END $$", "CALL p()", "EXECUTE q", "SELECT f()", "CREATE TABLE t (id INT)", "INSERT INTO t VALUES (1); DROP TABLE t", "SELECT 1; SELECT f()"] {
            assert!(may_change(sql), "{sql}");
        }
        for sql in ["INSERT INTO t VALUES (1)", "SELECT id FROM t WHERE id = 1", "COMMIT", "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)", "SAVEPOINT s;"] {
            assert!(!may_change(sql), "{sql}");
        }
    }

    #[test]
    fn only_the_refusal_of_one_shards_change_is_asked_about() {
        let reply = |message: &str| {
            let mut out = Vec::new();
            pg::error(&mut out, "ERROR", "RDB02", message);
            pg::ready(&mut out, b'I');
            out
        };
        assert!(refused_on_one_shard(&reply("this schema change would be made on one shard of the cluster alone: send it to every shard")));
        assert!(refused_on_one_shard(&reply("this would change one shard's copy of the reference table t alone")));
        assert!(!refused_on_one_shard(&reply("this shard does not own the row's range")));
    }

    /// Nothing is asked where the answer is known: a map of one shard, a
    /// login kept to its shard.
    #[tokio::test]
    async fn a_map_of_one_shard_asks_nothing() {
        for pinned in [None, Some(0)] {
            let mut s = crate::session::tests::session_of(crate::config::Config::default(), pinned);
            assert!(!s.ask_alone().await);
            assert!(!s.goes_alone() && !s.alone_asked);
        }
    }
}

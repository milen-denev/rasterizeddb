//! A schema change's text in an entry of the Raft log.
//!
//! Every member runs the text again, and what it says may go by more than
//! its words: `now()`, `'today'`, a time without an offset, the protocol it
//! came by. So the statement's clock travels behind it, in a comment (which
//! 1.2.9 passes over), and a member runs it as if it were given then.
//!
//! The mark says one thing more: that the leader chose between a change in
//! place and a rewrite by the rows and the schema alone, as every member of
//! this release does ([`by_the_rows`]).

use crate::core::session_zone;
use crate::core::statement_clock::{self, StatementClock};

const MARK: &str = " /*rdb:at=";

/// `sql`, run just now, as the entry has it.
pub fn marked(sql: &str) -> String {
    let front_end = u8::from(statement_clock::front_end());
    let shipped = u8::from(statement_clock::current().is_some_and(|c| c.shipped));
    let (began, stated) = (statement_clock::transaction_us(), statement_clock::statement_us());
    let sql = sql.trim_end().trim_end_matches(';');
    // (The zone last, where it was before there was this mark.)
    session_zone::marked(&format!("{sql}{MARK}{began},{stated},{front_end},{shipped}*/")).into_owned()
}

/// What [`marked`] made, taken apart: the statement, the clock it ran by, and
/// whether the mark was there. (An entry without it may still have a zone.)
fn unmarked(text: &str) -> (&str, Option<StatementClock>, bool) {
    let (sql, zone) = session_zone::unmarked(text);
    let clock = |mark: &str| {
        let mut parts = mark.split(',');
        let mut next = || parts.next()?.parse::<i64>().ok();
        let (transaction_us, statement_us, front_end, shipped) = (next()?, next()?, next()? != 0, next()? != 0);
        Some(StatementClock { transaction_us, statement_us, zone, front_end, shipped })
    };
    let read = sql.strip_suffix("*/").and_then(|t| t.rsplit_once(MARK)).and_then(|(sql, mark)| Some((sql, clock(mark)?)));
    match read {
        Some((sql, clock)) => (sql, Some(clock), true),
        None if zone.is_utc() => (sql, None, false),
        None => (sql, Some(StatementClock { zone, ..StatementClock::starting(None) }), false),
    }
}

tokio::task_local! {
    /// Set over an entry that has the mark.
    static MARKED: ();
}

/// Whether the entry being applied was chosen by the rows ([`marked`]). One
/// of an older leader went by that node's files, which nobody else knows.
pub fn by_the_rows() -> bool {
    MARKED.try_with(|_| ()).is_ok()
}

/// Runs the statement of `text` with `run`, by the clock that is with it.
pub async fn as_marked<'a, T, F>(text: &'a str, run: impl FnOnce(&'a str) -> F) -> T
where
    F: std::future::Future<Output = T>,
{
    let (sql, clock, has_mark) = unmarked(text);
    // On the heap: a statement's state is large, and stands in each branch.
    let run = Box::pin(run(sql));
    match clock {
        Some(clock) if has_mark => MARKED.scope((), statement_clock::scope(clock, run)).await,
        Some(clock) => statement_clock::scope(clock, run).await,
        None => run.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a member reads another statement, clock or zone than the
    /// leader had, or takes a client's comment for the mark.
    #[tokio::test]
    async fn an_entry_has_the_clock_of_its_statement() {
        let zone = session_zone::parse("Asia/Tokyo").unwrap().0;
        for zone in [Default::default(), zone] {
            for sql in ["ALTER TABLE t ADD COLUMN a INT", "ALTER TABLE t ADD COLUMN a INT /*rdb:at=1,2,0,0*/"] {
                let clock = StatementClock { transaction_us: 5, statement_us: 7, zone, front_end: true, shipped: false };
                let text = statement_clock::scope(clock, async { marked(sql) }).await;
                assert_eq!(unmarked(&text), (sql, Some(clock), true), "{text}");
                as_marked(&text, |given| async move {
                    assert_eq!((given, statement_clock::current(), by_the_rows()), (sql, Some(clock), true));
                })
                .await;
            }
        }
        // An older leader's.
        as_marked("DROP TABLE t", |given| async move {
            assert_eq!((given, statement_clock::current(), by_the_rows()), ("DROP TABLE t", None, false));
        })
        .await;
    }
}

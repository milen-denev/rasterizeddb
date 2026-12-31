//! A schema change's text in an entry of the Raft log.
//!
//! Every member runs the text again, and what it says may go by more than
//! its words: `now()`, `'today'`, a time without an offset, the protocol it
//! came by. So the statement's clock travels behind it, in a comment (which
//! 1.2.9 passes over), and a member runs it as if it were given then.
//!
//! The mark says one thing more: that the leader chose between a change in
//! place and a rewrite by the rows and the schema alone, as every member of
//! this release does ([`by_the_rows`]). And how the leader keeps a JSON
//! column it declares, which is a setting of each node
//! (`json_map::takes_apart`).

use crate::core::session_zone;
use crate::core::statement_clock::{self, StatementClock};

const MARK: &str = " /*rdb:at=";

/// `sql`, run just now, as the entry has it.
pub fn marked(sql: &str) -> String {
    let front_end = u8::from(statement_clock::front_end());
    let shipped = u8::from(statement_clock::current().is_some_and(|c| c.shipped));
    let apart = u8::from(crate::core::rql::json_map::takes_apart());
    let (began, stated) = (statement_clock::transaction_us(), statement_clock::statement_us());
    let sql = sql.trim_end().trim_end_matches(';');
    // (The zone last, where it was before there was this mark.)
    session_zone::marked(&format!("{sql}{MARK}{began},{stated},{front_end},{shipped},{apart}*/")).into_owned()
}

/// What the mark says besides the clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Mark {
    /// Whether the leader takes JSON documents apart; `None` in a mark made
    /// before it was said.
    apart: Option<bool>,
}

/// What [`marked`] made, taken apart: the statement, the clock it ran by, and
/// the mark, if it was there. (An entry without it may still have a zone and
/// a front end: `session_zone::to_run_again`.)
fn unmarked(text: &str) -> (&str, Option<StatementClock>, Option<Mark>) {
    let (sql, zone, came_through) = session_zone::unmarked(text);
    let clock = |mark: &str| {
        let mut parts = mark.split(',');
        let mut next = || parts.next()?.parse::<i64>().ok();
        let (transaction_us, statement_us, front_end, shipped) = (next()?, next()?, next()? != 0, next()? != 0);
        let apart = next().map(|apart| apart != 0);
        Some((StatementClock { transaction_us, statement_us, zone, front_end, shipped }, Mark { apart }))
    };
    let read = sql.strip_suffix("*/").and_then(|t| t.rsplit_once(MARK)).and_then(|(sql, mark)| Some((sql, clock(mark)?)));
    match read {
        Some((sql, (clock, mark))) => (sql, Some(clock), Some(mark)),
        None if zone.is_utc() && !came_through => (sql, None, None),
        None => (sql, Some(StatementClock { zone, front_end: came_through, ..StatementClock::starting(None) }), None),
    }
}

/// The table `text`, a schema change of an entry, drops, if it is a `DROP
/// TABLE` of one: without what [`marked`] put behind it, which no statement of
/// a client's has there.
pub fn dropped_table(text: &str) -> Option<String> {
    crate::core::rql::lexer_alter::parse_drop_table(unmarked(text).0).ok().map(|(table, _)| table)
}

tokio::task_local! {
    /// Set over an entry that has the mark.
    static MARKED: ();
}

/// Whether the entry being applied has the mark of [`marked`]: its leader
/// chose by the rows and the schema.
pub fn by_the_rows() -> bool {
    MARKED.try_with(|_| ()).is_ok()
}

/// Runs the statement of `text` with `run`, by the clock that is with it.
pub async fn as_marked<'a, T, F>(text: &'a str, run: impl FnOnce(&'a str) -> F) -> T
where
    F: std::future::Future<Output = T>,
{
    let (sql, clock, mark) = unmarked(text);
    // On the heap: a statement's state is large, and stands in each branch.
    let run = Box::pin(run(sql));
    let run = match mark.and_then(|m| m.apart) {
        Some(apart) => futures::future::Either::Left(crate::core::rql::json_map::as_taken_apart(apart, run)),
        None => futures::future::Either::Right(run),
    };
    match clock {
        Some(clock) if mark.is_some() => MARKED.scope((), statement_clock::scope(clock, run)).await,
        Some(clock) => statement_clock::scope(clock, run).await,
        None => run.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::json_map;

    /// Breaks when a member reads another statement, clock or zone than the
    /// leader had, or takes a client's comment for the mark.
    #[tokio::test]
    async fn an_entry_has_the_clock_of_its_statement() {
        let zone = session_zone::parse("Asia/Tokyo").unwrap().0;
        for zone in [Default::default(), zone] {
            for sql in ["ALTER TABLE t ADD COLUMN a INT", "ALTER TABLE t ADD COLUMN a INT /*rdb:at=1,2,0,0*/"] {
                let clock = StatementClock { transaction_us: 5, statement_us: 7, zone, front_end: true, shipped: false };
                let text = statement_clock::scope(clock, async { marked(sql) }).await;
                assert_eq!(unmarked(&text), (sql, Some(clock), Some(Mark { apart: Some(json_map::takes_apart()) })), "{text}");
                as_marked(&text, |given| async move {
                    assert_eq!((given, statement_clock::current(), by_the_rows()), (sql, Some(clock), true));
                })
                .await;
            }
        }
        // One that keeps JSON the other way than this node, and one that does
        // not say.
        for (told, wanted) in [(",0", false), (",1", true), ("", json_map::takes_apart())] {
            let text = format!("ALTER TABLE t ADD COLUMN j JSONB{MARK}5,7,1,0{told}*/");
            as_marked(&text, |_| async move { assert_eq!((json_map::takes_apart(), by_the_rows()), (wanted, true), "{told}") }).await;
        }
        // Mutation: `dropped_table` reading the text with its mark.
        let drop = statement_clock::scope(StatementClock::starting(None), async { marked("DROP TABLE t") }).await;
        assert_eq!(dropped_table(&drop).as_deref(), Some("t"), "{drop}");
        assert_eq!(dropped_table("DROP TABLE IF EXISTS t").as_deref(), Some("t"));
        assert_eq!(dropped_table("ALTER TABLE t ADD COLUMN a INT"), None);
        // An older leader's.
        as_marked("DROP TABLE t", |given| async move {
            assert_eq!((given, statement_clock::current(), by_the_rows()), ("DROP TABLE t", None, false));
        })
        .await;
    }
}

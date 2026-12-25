//! What the next leader of a Raft group is told of the counters behind
//! `SERIAL` and identity columns.
//!
//! Such a counter has no row as a `CREATE SEQUENCE` one has. The ids in the
//! rows a leader wrote say how far it counted, and a follower raises its own
//! by them (`sequence_catalog::row_arrived`). Nothing said it of a value that
//! `nextval` gave a client and no row holds, of a `setval`, or of the ids of a
//! prepared transaction: the next leader gave the first and the last again,
//! and went on from before the second.
//!
//! So a leader writes these down in [`RECORD_TABLE`], a table like any other
//! to the group: its rows are sent as rows are, and a 1.2.9 member keeps them
//! without reading them. Not in `__rdb_sequences`: 1.2.9 takes whatever stands
//! there for a sequence of its own, whose values carry no shard id.
//!
//! - A `nextval` past what the record reaches writes it
//!   [`sequence::RESERVE_AHEAD`] values on, before the client is told
//!   ([`settle`]). A default's value costs nothing: its row tells.
//! - A `setval` writes the value itself, and how long the group's log was
//!   before it moved the counter (`since`). Another session's row may take a
//!   value of the moved counter and commit before the record does; a follower
//!   that then put its counter where the record says would give that id again,
//!   so it goes on after the ids that came later in the log than `since`.
//! - A counter that is gone, renamed or started again leaves its record
//!   outdated, which the leader puts right with its next statement. Read
//!   before that, it leaves a gap.
//!
//! A process reads the records once, before its first value of any such
//! counter ([`ensure_loaded`]), and only ever goes further by them.

use std::collections::{HashMap, VecDeque};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use dashmap::{DashMap, DashSet};
use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::sequence::session::Counted;
use crate::core::rql::sequence_catalog::{self, run};
use crate::core::rql::sequence;

/// The system table the records are kept in.
pub const RECORD_TABLE: &str = "__rdb_serials";

pub(crate) const RECORD_TABLE_DDL: &str = "CREATE TABLE __rdb_serials (name TEXT PRIMARY KEY, last_value BIGINT NOT NULL, \
     was_set BOOLEAN NOT NULL, since BIGINT NOT NULL)";

/// How far each counter's record reaches, by `sequence::counter_key`.
/// [`UNKNOWN`] while it is written, and after a write that failed: it may be
/// there all the same.
static REACHES: LazyLock<DashMap<String, i64>> = LazyLock::new(DashMap::new);

const UNKNOWN: i64 = i64::MIN;

/// The counters whose record is outdated, by `sequence::counter_key`.
static OUTDATED: LazyLock<DashSet<String>> = LazyLock::new(DashSet::new);

/// How many [`OUTDATED`] has: a statement's one look.
static OUTDATED_COUNT: AtomicUsize = AtomicUsize::new(0);

/// The databases whose records this process has read.
static LOADED: LazyLock<DashSet<u64>> = LazyLock::new(DashSet::new);

/// Who writes a database's records: one at a time, or an older value could be
/// written over a later one.
static WRITING: LazyLock<DashMap<u64, std::sync::Arc<tokio::sync::Mutex<()>>>> = LazyLock::new(DashMap::new);

/// The entry of the group's log being applied to each database.
static ENTRY: LazyLock<DashMap<u64, u64>> = LazyLock::new(DashMap::new);

/// The ids that came from other leaders, by `sequence::counter_key`: each with
/// its entry, without those that a later and larger one makes needless. In
/// the order of the log, and so from the largest down.
static CAME: LazyLock<DashMap<String, VecDeque<(u64, i64)>>> = LazyLock::new(DashMap::new);

/// How many of [`CAME`] are kept for one counter. Ids mostly rise, and then
/// there is one.
const CAME_MOST: usize = 64;

/// The last entry of the group's log that is this node's own.
static OWN_LAST: AtomicU64 = AtomicU64::new(0);

/// This node's commit went into the group's log as entry `index`.
pub(crate) fn proposed(index: u64) {
    OWN_LAST.fetch_max(index, Ordering::SeqCst);
}

/// No less than every entry a value taken before now went out in, and less
/// than any that one taken later will; 0 without a group.
pub(crate) fn log_end() -> u64 {
    #[cfg(feature = "sharding_raft")]
    if let Some((group, _)) = crate::core::shard::raft_apply::group() {
        return group.status().last_index.max(OWN_LAST.load(Ordering::SeqCst));
    }
    0
}

/// The record of the counter at `at` (`sequence::counter_key`) says what is no
/// more, if there is one.
pub(crate) fn outdated(database: u64, at: &str) {
    if sequence::signs() & sequence::ELSEWHERE == 0 {
        return;
    }
    CAME.remove(at);
    // (Not read yet, there may be one.)
    if REACHES.remove(at).is_some() || !LOADED.contains(&database) {
        mark(at);
    }
}

/// The counter at `from` goes on at `to`.
pub(crate) fn renamed(database: u64, from: &str, to: &str) {
    if sequence::signs() & sequence::ELSEWHERE == 0 || from == to {
        return;
    }
    let recorded = REACHES.contains_key(from) || !LOADED.contains(&database);
    let came = CAME.remove(from);
    outdated(database, from);
    if let Some((_, came)) = came {
        CAME.insert(to.to_string(), came);
    }
    if recorded {
        mark(to);
    }
}

fn mark(at: &str) {
    if OUTDATED.insert(at.to_string()) {
        OUTDATED_COUNT.fetch_add(1, Ordering::SeqCst);
    }
}

fn unmark(at: &str) -> bool {
    let there = OUTDATED.remove(at).is_some();
    if there {
        OUTDATED_COUNT.fetch_sub(1, Ordering::SeqCst);
    }
    there
}

/// Drops what is known of a database that has been dropped.
pub(crate) fn forget_database(database: u64) {
    let other = |at: &str| sequence::name_in_key(database, at).is_none();
    REACHES.retain(|at, _| other(at.as_str()));
    CAME.retain(|at, _| other(at.as_str()));
    for at in OUTDATED.iter().filter(|at| !other(at.key().as_str())).map(|at| at.key().clone()).collect::<Vec<_>>() {
        unmark(&at);
    }
    LOADED.remove(&database);
    ENTRY.remove(&database);
    WRITING.remove(&database);
}

/// Whether some record is outdated: one load.
pub(crate) fn any_outdated() -> bool {
    OUTDATED_COUNT.load(Ordering::SeqCst) != 0
}

/// Whether the records of `database` are to be read before a value is taken
/// of a counter they may be of.
pub(crate) fn is_unread(database: &Database) -> bool {
    sequence_catalog::in_a_led_group() && !LOADED.contains(&database.id)
}

/// Raises the counters to what their records say, once per process and
/// database, before this node hands out a value of one. What comes later
/// comes as an entry ([`entry_applied`]).
///
/// Not for the apply of another member's entry, which hands out none and may
/// hold the table itself.
pub(crate) async fn ensure_loaded(database: &Arc<Database>) -> Result<(), String> {
    if !is_unread(database) {
        return Ok(());
    }
    let _turn = sequence::Reading::of(database.id, RECORD_TABLE).await?;
    if is_unread(database) { load(database).await } else { Ok(()) }
}

async fn load(database: &Arc<Database>) -> Result<(), String> {
    if database.has_table(RECORD_TABLE) {
        // One that a statement has given a row of its own goes by that.
        sequence_catalog::ensure_loaded(database).await?;
        let found = rows(database, &format!("SELECT name, last_value FROM {RECORD_TABLE}")).await?;
        let read: std::collections::HashSet<String> =
            sequence_catalog::implicit_sequences(database).into_iter().map(|(name, _, _)| name).collect();
        for row in found {
            let cell = |i: usize| row.columns.get(i).map(|c| c.data.into_slice()).unwrap_or_default();
            let name = String::from_utf8_lossy(cell(0)).into_owned();
            let name = name.as_str();
            let last = <[u8; 8]>::try_from(cell(1))
                .map(i64::from_le_bytes)
                .map_err(|_| format!("the row of \"{name}\" in {RECORD_TABLE} cannot be read"))?;
            let at = sequence::counter_key(database.id, name);
            // Written since by the leader before, which has been followed.
            if REACHES.contains_key(&at) {
                continue;
            }
            REACHES.insert(at.clone(), last);
            if OUTDATED.contains(&at) {
                continue;
            }
            // Its table went, and the leader with it, before the record did.
            if !read.contains(&name.to_ascii_lowercase()) {
                mark(&at);
                continue;
            }
            if sequence::explicit(database.id, name).is_none() {
                sequence::seed(database.id, name, last);
            }
        }
    }
    LOADED.insert(database.id);
    Ok(())
}

/// The rows of a query of the records.
async fn rows(database: &Arc<Database>, sql: &str) -> Result<Vec<crate::core::row::row::Row>, String> {
    let response = run(database, sql, None).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())
}

/// Before the client of a statement is told of the values `taken`, by
/// counter: the group knows of them, or this is an `Err`. And the outdated
/// records are put right.
pub(crate) async fn settle(database: &Arc<Database>, taken: HashMap<String, Counted>) -> Result<(), String> {
    if !sequence_catalog::in_a_led_group() || (taken.is_empty() && !leads()) {
        return Ok(());
    }
    for name in taken.keys() {
        // Restarted since by a transaction that may roll back: the counter
        // these are of is not the one there is.
        if sequence::is_anothers(database.id, name) == Some(true) {
            return Err(sequence::changed_meanwhile(name));
        }
    }
    ensure_loaded(database).await?;
    if !any_outdated() && taken.iter().all(|(name, counted)| is_covered(database.id, name, counted)) {
        return Ok(());
    }
    let writing = WRITING.entry(database.id).or_default().clone();
    let turn = sequence_catalog::until_stopped(None, writing.lock_owned()).await?;
    // The write goes on when the statement is cancelled, and keeps its turn:
    // who has it next finds what came of it.
    let database = database.clone();
    tokio::spawn(async move {
        let _turn = turn;
        renew(&database).await;
        write(&database, taken).await
    })
    .await
    .unwrap_or_else(|e| Err(format!("the write did not finish: {e}")))
}

fn leads() -> bool {
    #[cfg(feature = "sharding_raft")]
    return crate::core::shard::raft_apply::hands_out_values().is_ok();
    #[cfg(not(feature = "sharding_raft"))]
    true
}

fn is_covered(database: u64, name: &str, counted: &Counted) -> bool {
    counted.set.is_none() && REACHES.get(&sequence::counter_key(database, name)).is_some_and(|reach| counted.value <= *reach)
}

async fn write(database: &Arc<Database>, taken: HashMap<String, Counted>) -> Result<(), String> {
    let mut lost = None;
    for (name, counted) in taken {
        // It has a row of its own by now, which says so; or it is gone.
        if sequence::explicit(database.id, &name).is_some() || is_covered(database.id, &name, &counted) {
            continue;
        }
        let written = match counted.set {
            Some(since) => {
                // First, so that who takes a value from here on finds it
                // not covered and writes it after this.
                REACHES.insert(sequence::counter_key(database.id, &name), UNKNOWN);
                let Some(last) = sequence::current(database.id, &name) else { continue };
                put(database, &name, last, Some(since)).await
            }
            None => {
                // Behind the value: set back by another session since, which
                // writes that.
                let Some(last) = sequence::current(database.id, &name).filter(|last| *last >= counted.value) else { continue };
                put(database, &name, last.saturating_add(sequence::RESERVE_AHEAD), None).await
            }
        };
        if let Err(e) = written {
            log::warn!("the counter \"{name}\": how far it got could not be recorded: {e}");
            lost = Some(name);
        }
    }
    match lost {
        None => Ok(()),
        Some(name) => Err(format!(
            "57P03: a value of the sequence \"{name}\" could not be recorded with this shard's Raft group, and the next leader may \
             not know of it: take or set it again"
        )),
    }
}

/// Writes the outdated records again as their counters stand, or takes them
/// out. One that cannot be written leaves a gap.
async fn renew(database: &Arc<Database>) {
    let names: Vec<String> =
        OUTDATED.iter().filter_map(|at| sequence::name_in_key(database.id, at.key()).map(str::to_string)).collect();
    for name in names {
        // Its block's until that ends.
        if sequence::changed_by(database.id, &name).is_some() || !unmark(&sequence::counter_key(database.id, &name)) {
            continue;
        }
        let last = sequence::current(database.id, &name)
            .filter(|last| *last > 0 && sequence::explicit(database.id, &name).is_none());
        let done = match last {
            Some(last) => put(database, &name, last.saturating_add(sequence::RESERVE_AHEAD), None).await,
            None => remove(database, &name).await,
        };
        if let Err(e) = done {
            log::warn!("the counter \"{name}\": its record could not be renewed: {e}");
        }
    }
}

/// Writes the record of the counter `name`: `last`, `since` when that is where
/// `setval` put it. [`UNKNOWN`] until it is there.
async fn put(database: &Arc<Database>, name: &str, last: i64, since: Option<u64>) -> Result<(), String> {
    use crate::auth::quote;
    let at = sequence::counter_key(database.id, name);
    REACHES.insert(at.clone(), UNKNOWN);
    if !database.has_table(RECORD_TABLE) {
        crate::core::rql::user_types::there_now(database, RECORD_TABLE, run(database, RECORD_TABLE_DDL, None).await)?;
    }
    let (name, was_set) = (quote(name), if since.is_some() { "TRUE" } else { "FALSE" });
    let since = i64::try_from(since.unwrap_or(0)).unwrap_or(0);
    // (Written by one at a time, and by the leader alone.)
    let there = !rows(database, &format!("SELECT name FROM {RECORD_TABLE} WHERE name = {name}")).await?.is_empty();
    let sql = if !there {
        format!("INSERT INTO {RECORD_TABLE} (name, last_value, was_set, since) VALUES ({name}, {last}, {was_set}, {since})")
    } else {
        format!("UPDATE {RECORD_TABLE} SET last_value = {last}, was_set = {was_set}, since = {since} WHERE name = {name}")
    };
    run(database, &sql, None).await?;
    REACHES.insert(at, last);
    Ok(())
}

async fn remove(database: &Arc<Database>, name: &str) -> Result<(), String> {
    if !database.has_table(RECORD_TABLE) {
        return Ok(());
    }
    run(database, &format!("DELETE FROM {RECORD_TABLE} WHERE name = {}", crate::auth::quote(name)), None).await?;
    REACHES.remove(&sequence::counter_key(database.id, name));
    Ok(())
}

/// Before the block `block` is prepared: the ids it took are recorded. It may
/// be committed after another member has led, which knew nothing of them and
/// gave them out again.
#[cfg(all(feature = "sharding_raft", feature = "sharding_2pc"))]
pub(crate) async fn reserve_for_prepare(database: &Arc<Database>, block: crate::core::mvcc::TxId) -> Result<(), String> {
    if !sequence_catalog::in_a_led_group() {
        return Ok(());
    }
    let mut taken = HashMap::new();
    for name in sequence_catalog::drawn_by(database.id, block) {
        // Its own `TRUNCATE … RESTART IDENTITY`: its commit starts the
        // counter again everywhere.
        if name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) || sequence::changed_by(database.id, &name) == Some(block) {
            continue;
        }
        // At or past every id of the block's.
        if let Some(value) = sequence::current(database.id, &name).filter(|last| *last > 0) {
            taken.insert(name, Counted { value, set: None });
        }
    }
    if taken.is_empty() { Ok(()) } else { settle(database, taken).await }
}

/// The entry `index` is about to be applied to `database`.
pub(crate) fn applying(database: u64, index: u64) {
    ENTRY.insert(database, index);
}

/// The id `value` of the counter `name` came in the entry being applied.
pub(crate) fn id_came(database: u64, name: &str, value: i64) {
    let Some(index) = ENTRY.get(&database).map(|index| *index) else { return };
    let mut came = CAME.entry(sequence::counter_key(database, name)).or_default();
    while came.back().is_some_and(|(_, last)| *last <= value) {
        came.pop_back();
    }
    came.push_back((index, value));
    if came.len() > CAME_MOST
        && let Some((_, most)) = came.pop_front()
        && let Some(first) = came.front_mut()
    {
        // As if it had come with the next: too far at most.
        first.1 = most;
    }
}

/// The largest id of the counter at `at` that came after the entry `since`.
fn came_after(at: &str, since: u64) -> Option<i64> {
    CAME.get(at)?.iter().find(|(index, _)| *index > since).map(|(_, id)| *id)
}

/// The entry of another leader's that wrote `ops` is committed here: the
/// counters go on where its records say.
#[cfg(feature = "sharding_raft")]
pub(crate) fn entry_applied(database: &Database, ops: &[crate::core::shard::capture::Op]) {
    use crate::core::shard::capture::{Image, Op};
    let view = std::cell::OnceCell::new();
    let cell = |row: &Image, column: &str| -> Option<Vec<u8>> {
        let view = view.get_or_init(|| database.schema_view(RECORD_TABLE)).as_ref()?;
        let of = view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?.write_order;
        row.iter().find(|(order, _, _)| u64::from(*order) == of).map(|(_, _, bytes)| bytes.clone())
    };
    let name = |row: &Image| String::from_utf8(cell(row, "name")?).ok();
    let number = |row: &Image, column: &str| Some(i64::from_le_bytes(cell(row, column)?.as_slice().try_into().ok()?));
    for op in ops {
        match op {
            Op::Insert { table, row } | Op::Update { table, new: row, .. } if table == RECORD_TABLE => {
                let (Some(name), Some(last)) = (name(row), number(row, "last_value")) else {
                    log::error!("a row of {RECORD_TABLE} that came from this shard's leader cannot be read");
                    continue;
                };
                let since = cell(row, "was_set")
                    .is_some_and(|set| set.first().is_some_and(|b| *b != 0))
                    .then(|| number(row, "since").and_then(|n| u64::try_from(n).ok()).unwrap_or(0));
                follow(database.id, &name, last, since);
            }
            Op::Delete { table, old } if table == RECORD_TABLE => {
                if let Some(name) = name(old) {
                    let at = sequence::counter_key(database.id, &name);
                    REACHES.remove(&at);
                    unmark(&at);
                }
            }
            // Any of them.
            Op::DeleteRows { table, .. } if table == RECORD_TABLE => {
                REACHES.retain(|at, _| sequence::name_in_key(database.id, at).is_none());
            }
            _ => {}
        }
    }
}

/// The record of the counter `name` reaches `last`; `since`: `setval` put it
/// there, when the log was that long.
fn follow(database: u64, name: &str, last: i64, since: Option<u64>) {
    let at = sequence::counter_key(database, name);
    REACHES.insert(at.clone(), last);
    // As the leader has it now.
    unmark(&at);
    // (A sequence with a row of its own goes by that.)
    if sequence::explicit(database, name).is_some() {
        return;
    }
    match since {
        Some(since) => sequence::place(database, name, came_after(&at, since).map_or(last, |id| id.max(last))),
        None => {
            sequence::seed(database, name, last);
        }
    }
    #[cfg(feature = "sharding_raft")]
    sequence_catalog::ids_came();
}

#[cfg(test)]
mod tests {
    use super::*;

    const DB: u64 = u64::MAX - 90;

    /// What comes of a record on a member that follows. Mutations: `follow`
    /// without `came_after` (the id 101 is given twice), with every id that
    /// ever came (the `setval` back is lost), or that raises only.
    #[test]
    fn a_followed_counter_is_where_the_leader_put_it() {
        let now = |name: &str| sequence::current(DB, name);
        let came = |index: u64, name: &str, id: i64| {
            applying(DB, index);
            sequence::seed(DB, name, id);
            id_came(DB, name, id);
        };
        // Taken by `nextval`: never back.
        came(5, "drawn_seq", 40);
        follow(DB, "drawn_seq", 72, None);
        assert_eq!(now("drawn_seq"), Some(72));
        follow(DB, "drawn_seq", 50, None);
        assert_eq!(now("drawn_seq"), Some(72));
        // Set back, with rows of before it and none after.
        came(6, "set_seq", 90);
        follow(DB, "set_seq", 10, Some(6));
        assert_eq!(now("set_seq"), Some(10));
        // Another session's row took 101 of a counter set to 100, and came
        // before the record.
        came(7, "raced_seq", 500);
        came(9, "raced_seq", 101);
        follow(DB, "raced_seq", 100, Some(8));
        assert_eq!(now("raced_seq"), Some(101));
        // Further on, and one no row has come of.
        follow(DB, "new_seq", 1000, Some(9));
        assert_eq!(now("new_seq"), Some(1000));
        forget_database(DB);
        sequence::forget_database(DB);
    }

    /// More ids than are kept: what is answered is too far, never too near.
    #[test]
    fn the_ids_that_came_are_bounded() {
        const DB: u64 = u64::MAX - 91;
        let at = sequence::counter_key(DB, "s");
        for i in 0..500_i64 {
            applying(DB, i as u64 + 1);
            id_came(DB, "s", 10_000 - i);
        }
        assert_eq!(CAME.get(&at).unwrap().len(), CAME_MOST);
        for since in [0_u64, 100, 450, 499] {
            let real = 10_000 - since as i64;
            let found = came_after(&at, since).unwrap();
            assert!(found >= real, "{found} after entry {since}, where {real} came");
        }
        assert_eq!((came_after(&at, 499), came_after(&at, 500)), (Some(9_501), None));
        // Rising ids leave one.
        for i in 0..100_i64 {
            applying(DB, 600 + i as u64);
            id_came(DB, "s", 20_000 + i);
        }
        assert_eq!(CAME.get(&at).unwrap().len(), 1);
        forget_database(DB);
        assert!(CAME.get(&at).is_none());
    }
}

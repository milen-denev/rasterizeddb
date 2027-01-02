//! Implicit sequences behind `SERIAL`, `SMALLSERIAL` and `BIGSERIAL`.
//!
//! PostgreSQL's `SERIAL` is not a type: it is an integer column, `NOT NULL`,
//! whose default calls `nextval` on a sequence created alongside the table.
//! That is exactly how it is built here, which is what lets it reuse the
//! defaults machinery instead of needing a path of its own — the column carries
//! a `DEFAULT nextval('t_c_seq')` in the same sidecar as every other default,
//! and [`crate::core::rql::column_default::evaluate`] resolves it.
//!
//! # Why the counter is seeded, and what is recorded beside it
//!
//! The obvious design writes the counter back on every allocation: a write per
//! inserted row, on the latency path. Instead the counter lives in memory and
//! is seeded, once per process, from two things: the largest value the column
//! holds (`Table::largest_counts`), and the table's own record of how far the
//! counter may have got ([`crate::core::row::table::serials`]).
//!
//! The rows alone were not enough. They say nothing of a row that was deleted,
//! so 2000 inserts, a delete of the last ten and a restart gave 1991 again: an
//! id some other system may still hold. The record is written ahead, a block
//! of values at a time, before the first row that takes one of them: most
//! inserts find their value covered and write nothing more. After a crash the
//! counter resumes past the block, a gap as PostgreSQL's sequences leave one;
//! a clean stop records the exact value and leaves none.
//!
//! A sequence several tables read (a hand-written `DEFAULT nextval('…')` on a
//! second table) is seeded by whichever inserts first, and every other table
//! still raises it to its own floor before its first insert in the process
//! ([`seed`] keeps the larger value, [`is_floored`] records who has). Seeded
//! once per sequence instead, a table whose rows were higher than the first
//! inserter's drew values it already held, silently, on a column with no
//! unique key.
//!
//! Two differences from PostgreSQL are left. The rows still count: a value
//! written explicitly above the counter is passed over after a restart, where
//! PostgreSQL's sequence would run into it. And a `setval` reaches the disk
//! with the next write to the table or the clean stop, whichever is first, so
//! a crash straight after one forgets it. Not in a Raft group, where it is
//! written down for the next leader ([`crate::core::rql::serial_records`]).
//! Peers that replicate the statements are told of it
//! (`sequence_catalog::where_it_is`), and it is no more lasting there.

use std::sync::atomic::{AtomicI64, Ordering};

use dashmap::DashMap;

/// Every sequence this process has issued a value from, by database and name.
///
/// The database is part of the key because a sequence belongs to one: keyed by
/// name alone, every database in the process counted on the same `t_id_seq`, so
/// a `tenant` table in a new database started at 51 because the default
/// database's `tenant` had used 1..50. Nothing failed — the keys were simply
/// another database's numbers, which breaks any foreign key assuming 1..N and
/// tells one database how many rows another holds.
///
/// See [`key`] for the layout.
static SEQUENCES: std::sync::LazyLock<DashMap<String, AtomicI64>> =
    std::sync::LazyLock::new(DashMap::new);

/// Where a database's sequence lives in [`SEQUENCES`].
///
/// `database` is [`crate::core::database::Database::id`]: process-wide and
/// never reused, which is exactly the lifetime of this map — a database dropped
/// and recreated under the same name gets a new id, and so fresh counters,
/// without anything having to retire the old ones first. The separator cannot
/// occur in an identifier, so no database and name pair can spell another's.
///
/// By the name as it is stored now: one from 1.2.9 or older may hold its
/// punctuation as written (`sql_scan::stored_identifier`).
fn key(database: u64, name: &str) -> String {
    format!("{}\u{0}{}", database, crate::core::sql_scan::stored_identifier(name))
}

/// The tables that have raised a sequence to their floor in this process,
/// by [`floor_key`]: `true` once an insert into the table may take values
/// ([`mark_floored`]), `false` while another table that reads the sequence
/// is still to be read ([`mark_read`]). An entry is only meaningful while its
/// sequence has a counter: [`forget`], [`forget_database`] and [`rename`]
/// drop a sequence's entries with its counter, so the next reader seeds
/// afresh.
static FLOORED: std::sync::LazyLock<DashMap<String, bool>> = std::sync::LazyLock::new(DashMap::new);

/// The turn to read a table's rows for its counters, by database and table:
/// see [`Reading`]. Holds the tables being read now and no others.
static READING: std::sync::LazyLock<DashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>> =
    std::sync::LazyLock::new(DashMap::new);

/// How often a wait for a [`Reading`] looks whether its statement was asked
/// to stop.
const READING_LOOK: std::time::Duration = std::time::Duration::from_millis(50);

/// The turn to read one table's rows for its counters. After a restart every
/// session's first insert wants the same number, and each read the whole
/// table for it, all at once; now one reads and the others, once it is done,
/// find what it left ([`is_read`]).
///
/// Taken after the table's lock and never while waiting for one: a session
/// that holds the table exclusively and inserts would otherwise wait here for
/// a `nextval` that waits for that lock, which nothing sees as a deadlock.
pub(crate) struct Reading {
    key: String,
    turn: Option<std::sync::Arc<tokio::sync::Mutex<()>>>,
    held: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Reading {
    /// Waits for the turn to read `database`'s `table`, or for the
    /// statement to be asked to stop.
    pub(crate) async fn of(database: u64, table: &str) -> Result<Reading, String> {
        let key = key(database, &table.to_ascii_lowercase());
        let turn = READING.entry(key.clone()).or_default().value().clone();
        // Before the wait: it takes the entry out again if that is given up.
        let mut reading = Reading { key, turn: Some(turn.clone()), held: turn.clone().try_lock_owned().ok() };
        if reading.held.is_some() {
            return Ok(reading);
        }
        let waiting = turn.lock_owned();
        tokio::pin!(waiting);
        loop {
            match tokio::time::timeout(READING_LOOK, &mut waiting).await {
                Ok(held) => {
                    reading.held = Some(held);
                    return Ok(reading);
                }
                Err(_) => {
                    if let Some(reason) = crate::core::cancel::tripped() {
                        return Err(reason.eval_error().to_string());
                    }
                }
            }
        }
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        // Both hold the lock: what is left is the map's own and any other
        // waiter's.
        self.held = None;
        self.turn = None;
        READING.remove_if(&self.key, |_, turn| std::sync::Arc::strong_count(turn) == 1);
    }
}

/// Where `table`'s floor of `database`'s sequence `name` is recorded in
/// [`FLOORED`]: the sequence's [`key`], a separator, the table. The separator
/// cannot occur in an identifier, so every entry of a sequence starts with
/// its key and a separator.
///
/// The table folded to lowercase: `INSERT INTO ACCT` marks the floor of the
/// table `Acct` (names resolve in any case, `Database::resolve`). Keyed by
/// the spelling, the mark escaped `forget_table_floors("Acct")` at a DROP or
/// RENAME, and a table later taking the name skipped raising its counters to
/// its own rows.
fn floor_key(database: u64, name: &str, table: &str) -> String {
    format!("{}\u{0}{}", key(database, name), table.to_ascii_lowercase())
}

/// Drops every [`FLOORED`] entry of `database`'s sequence `name`.
fn forget_floors(database: u64, name: &str) {
    let prefix = format!("{}\u{0}", key(database, name));
    FLOORED.retain(|k, _| !k.starts_with(&prefix));
}

/// The name PostgreSQL gives the sequence behind `t.c`.
pub fn sequence_name(table: &str, column: &str) -> String {
    let name = format!(
        "{}_{}_seq",
        table.to_ascii_lowercase(),
        column.to_ascii_lowercase()
    );
    crate::core::sql_scan::joined_name(crate::core::sql_scan::stored_identifier(&name).into_owned())
}

/// The sequence a `nextval('…')` expression names, or `None` when the
/// expression is not one.
pub fn parse_nextval(expression: &str) -> Option<String> {
    nextval_name(expression).map(|(name, _)| name)
}

/// The sequence a column's default reads ([`parse_nextval`]), by the name it
/// has: in small letters, but as written in double quotes
/// (`nextval('"T_ID_SEQ"')`), which is another sequence.
pub fn read_by_default(expression: &str) -> Option<String> {
    let (name, quoted) = nextval_name(expression)?;
    Some(if quoted { name } else { name.to_ascii_lowercase() })
}

/// The name [`parse_nextval`] finds, and whether it is in double quotes.
fn nextval_name(expression: &str) -> Option<(String, bool)> {
    let trimmed = expression.trim();
    let open = trimmed.find('(')?;
    if !trimmed[..open].trim().eq_ignore_ascii_case("nextval") {
        return None;
    }
    let close = call_end(trimmed, open)?;
    // `nextval('q') + 100` is computed, as `100 + nextval('q')` is: taken for
    // the sequence alone, it gave the number without the 100. A cast of the
    // number leaves it what it is.
    let after = trimmed[close + 1..].trim();
    if !after.is_empty() && !after.strip_prefix("::").is_some_and(is_one_type) {
        return None;
    }
    let inner = trimmed[open + 1..close].trim();
    // `nextval('t_c_seq'::regclass)` is what a `pg_dump` emits.
    let inner = without_cast(inner);
    let inner = inner.trim_matches('\'').replace("''", "'");
    // And `nextval('public.t_c_seq'::regclass)`, schema-qualified, since a
    // dump runs with an empty `search_path`: the sequence is `t_c_seq`, the
    // one its `CREATE SEQUENCE public.t_c_seq` made, as the `nextval` and
    // `setval` calls read it (`sequence_name_of`). Kept whole, the column
    // counted on a second, empty sequence named `public.t_c_seq`, and the
    // first insert after a restore collided with a restored row.
    let inner = crate::core::sql_scan::last_name_segment(&inner);
    let quoted = inner.starts_with('"');
    let name = inner.trim_matches('"').replace("\"\"", "\"");
    Some((crate::core::sql_scan::stored_identifier(&name).into_owned(), quoted))
}

/// Where the `)` of the `(` at `open` is.
fn call_end(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut i, mut depth) = (open, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            quote @ (b'"' | b'\'') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, quote).max(i + 1);
                continue;
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Whether `text` is the name of a whole number's type and nothing else.
fn is_one_type(text: &str) -> bool {
    ["int", "integer", "int2", "int4", "int8", "smallint", "bigint"].iter().any(|t| text.trim().eq_ignore_ascii_case(t))
}

/// `argument` without the cast that follows it (`'s'::regclass`): cut at
/// the first `::` outside a string and a quoted name.
fn without_cast(argument: &str) -> &str {
    let bytes = argument.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            quote @ (b'"' | b'\'') => i = crate::core::sql_scan::quoted_end(bytes, i, quote).max(i + 1),
            b':' if bytes.get(i + 1) == Some(&b':') => return argument[..i].trim(),
            _ => i += 1,
        }
    }
    argument.trim()
}

/// Whether a type name declares a serial column, and the integer type it means.
///
/// The width matters: `SMALLSERIAL` past 32767 is an error in PostgreSQL rather
/// than a wrap, and the column has to be declared with the type that says so.
pub fn serial_type(type_name: &str) -> Option<crate::core::db_type::DbType> {
    use crate::core::db_type::DbType;
    let base = type_name
        .split(['(', '['])
        .next()
        .unwrap_or(type_name)
        .trim()
        .to_ascii_uppercase();
    Some(match base.as_str() {
        "SERIAL" | "SERIAL4" => DbType::I32,
        "BIGSERIAL" | "SERIAL8" => DbType::I64,
        "SMALLSERIAL" | "SERIAL2" => DbType::I16,
        _ => return None,
    })
}

/// Whether this process has already worked out where `database`'s sequence
/// `name` should resume.
pub fn is_seeded(database: u64, name: &str) -> bool {
    SEQUENCES.contains_key(&key(database, name))
}

/// A sequence's place in the counters, for [`current_at`]: a write path that
/// asks at every statement keeps it instead of building it each time.
pub(crate) fn counter_key(database: u64, name: &str) -> String {
    key(database, name)
}

/// [`current`], by a [`counter_key`].
pub(crate) fn current_at(key: &str) -> Option<i64> {
    SEQUENCES.get(key).map(|v| v.value().load(Ordering::SeqCst))
}

/// Whether `CREATE SEQUENCE` made the sequence at a [`counter_key`]: its
/// values are kept in its own row.
pub(crate) fn is_explicit_at(key: &str) -> bool {
    EXPLICIT.contains_key(key)
}

/// How many times each implicit counter was put somewhere by `setval`, by
/// [`key`]: what tells a table that its record of the counter, which only
/// ever rises otherwise, is to follow it down.
static PLACED: std::sync::LazyLock<DashMap<String, u64>> = std::sync::LazyLock::new(DashMap::new);

/// See [`PLACED`]: 0 for a counter no `setval` has touched. By
/// [`counter_key`].
pub(crate) fn times_placed(key: &str) -> u64 {
    if PLACED.is_empty() {
        return 0;
    }
    PLACED.get(key).map_or(0, |n| *n)
}

/// The implicit counters that were put before a value still to be given
/// (`setval(…, false)`, `RESTART WITH n`), by [`key`], each with where that
/// was: the counter itself says only that the value before it is gone, and a
/// step other than 1 is not counted from there. Of no meaning once the
/// counter has moved.
static UNCALLED: std::sync::LazyLock<DashMap<String, i64>> = std::sync::LazyLock::new(DashMap::new);

/// Whether the next value of `database`'s implicit counter `name` is the one
/// it was put before ([`UNCALLED`]).
pub(crate) fn is_uncalled(database: u64, name: &str) -> bool {
    let at = key(database, name);
    let put = UNCALLED.get(&at).map(|last| *last);
    put.is_some() && put == current_at(&at)
}

/// Puts an implicit counter at `last`, further on or back, and counts that in
/// [`PLACED`].
pub(crate) fn place(database: u64, name: &str, last: i64) {
    UNCALLED.remove(&key(database, name));
    SEQUENCES.insert(key(database, name), AtomicI64::new(last));
    // After the counter: a write that sees the mark records what it finds
    // there.
    *PLACED.entry(key(database, name)).or_insert(0) += 1;
}

/// The name in a [`counter_key`] of `database`'s; `None` for another's.
pub(crate) fn name_in_key(database: u64, at: &str) -> Option<&str> {
    let (of, name) = at.split_once('\u{0}')?;
    (of.parse::<u64>() == Ok(database)).then_some(name)
}

/// Records where a sequence resumes: never below `last`.
///
/// `last` is the largest value a table already stores (its floor), so the next
/// value handed out is at least `last + 1`. A fresh table seeds with `0`.
///
/// One with a row of its own is raised too, when it counts upward: its row may
/// be behind the ids that a crash, or 1.2.9, left. Not once it was put where
/// it is in this process ([`ExplicitSequence::placed`]), nor one that comes
/// round (`CYCLE`), whose largest id may be of the round before; and not for
/// an id past its `MAXVALUE`, which it never gave: at its end, it would give
/// no more.
///
/// Returns whether this call seeded it: `false` when the sequence already had
/// a counter (another table sharing it seeded it first). That counter is
/// raised to `last` if it is below it, and otherwise left as it was: seeded
/// from the other table's rows, it could sit below this table's, and the
/// next values would repeat keys this table holds.
pub fn seed(database: u64, name: &str, last: i64) -> bool {
    if let Some(sequence) = explicit(database, name) {
        if sequence.increment <= 0 || sequence.cycle || last > sequence.max || sequence.placed.load(Ordering::SeqCst) {
            return false;
        }
        if sequence.called.load(Ordering::SeqCst) {
            sequence.last.fetch_max(last, Ordering::SeqCst);
        } else if last >= sequence.last.load(Ordering::SeqCst) {
            sequence.last.store(last, Ordering::SeqCst);
            sequence.called.store(true, Ordering::SeqCst);
        }
        return false;
    }
    raise_before(database, name, last);
    let mut seeded = false;
    SEQUENCES
        .entry(key(database, name))
        .or_insert_with(|| {
            seeded = true;
            AtomicI64::new(last)
        })
        .value()
        .fetch_max(last, Ordering::SeqCst);
    seeded
}

/// Whether `table` has raised `database`'s sequence `name` to its floor in
/// this process ([`mark_floored`]): what an insert into `table` must make
/// true before it takes a value. Not whether the sequence has a counter:
/// another table sharing it may have seeded it from lower rows.
pub fn is_floored(database: u64, name: &str, table: &str) -> bool {
    FLOORED.get(&floor_key(database, name, table)).is_some_and(|floored| *floored)
}

/// Whether `database`'s counter `name` is above the rows of `table`: read in
/// this process, though its inserts may have to wait for the other tables
/// that read the sequence ([`is_floored`]).
pub(crate) fn is_read(database: u64, name: &str, table: &str) -> bool {
    FLOORED.contains_key(&floor_key(database, name, table))
}

/// Records that [`seed`] put `table`'s largest value in `database`'s counter
/// `name`, so its rows need not be read for it again.
pub(crate) fn mark_read(database: u64, name: &str, table: &str) {
    // As in [`mark_floored`].
    if any_changed() && RESTARTED.contains_key(&key(database, name)) {
        return;
    }
    FLOORED.entry(floor_key(database, name, table)).or_insert(false);
}

/// Keeps `table` counted as read ([`is_read`]) across a [`restart`] of
/// `name`: one that was a partition when it got its ids and is none now. A
/// `RESTART IDENTITY` of the parent begins at 1 whatever it holds. Only for
/// one that was read before the restart: the counter a rollback puts back is
/// above its rows then.
pub(crate) fn keep_read(database: u64, name: &str, table: &str) {
    FLOORED.entry(floor_key(database, name, table)).or_insert(false);
}

/// Forgets every floor mark `table` holds in `database`, on any sequence:
/// for a table dropped or renamed. The marks are by name, so a table that
/// later takes the name (created, or renamed onto it) would otherwise find
/// the old table's marks and skip raising the counters to its own rows.
pub fn forget_table_floors(database: u64, table: &str) {
    let (prefix, suffix) = (key(database, ""), format!("\u{0}{}", table.to_ascii_lowercase()));
    FLOORED.retain(|k, _| !(k.starts_with(&prefix) && k.ends_with(&suffix)));
}

/// Records that `table`'s floor is in `database`'s counter `name`. After the
/// [`seed`] that put it there, never before: a concurrent insert that sees
/// the mark takes values straight away.
pub fn mark_floored(database: u64, name: &str, table: &str) {
    // A restart whose transaction may still roll back: seeded again by every
    // insert until it ends (`restart`).
    if any_changed() && RESTARTED.contains_key(&key(database, name)) {
        return;
    }
    FLOORED.insert(floor_key(database, name, table), true);
}

/// The next value of `database`'s sequence `name`.
///
/// An unseeded sequence starts at one, which is what a table created in this
/// process wants and what a reopened one gets only after [`seed`] has run —
/// hence the seeding pass the insert path makes first.
pub fn next(database: u64, name: &str) -> i64 {
    step(SEQUENCES.entry(key(database, name)).or_insert_with(|| AtomicI64::new(0)).value())
}

/// The next value of an implicit counter.
fn step(counter: &AtomicI64) -> i64 {
    // Certified multi-primary: each node takes only its own class of values
    // (docs/certified-replication.md §7), so two nodes never hand out one.
    #[cfg(feature = "sharding_raft")]
    if let Some((stride, slot)) = crate::core::shard::certified::interleave() {
        let mut out = 0;
        let _ = counter.try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
            // The smallest value above `cur` whose class is ours (values
            // start at 1: value v is step v - 1).
            let next = cur + 1;
            let step = next - 1;
            out = next + (slot - step.rem_euclid(stride)).rem_euclid(stride);
            Some(out)
        });
        return out;
    }
    counter.fetch_add(1, Ordering::SeqCst) + 1
}

/// The last value `database`'s sequence `name` handed out (its seed, before
/// any), or `None` while it is unseeded: what a partitioned table's durable
/// reservation is checked against (`partition::serial`).
pub fn current(database: u64, name: &str) -> Option<i64> {
    SEQUENCES
        .get(&key(database, name))
        .map(|v| v.value().load(Ordering::SeqCst))
}

/// What a value taken here has to be held against, in one number: 0 on a
/// server of its own while no open transaction changes a sequence, and an
/// insert or a `nextval` looks no further there. It is looked at before a
/// statement, which may have to wait, and again as each value is taken
/// ([`draw`]): the one cannot stand for the other. [`ELSEWHERE`], and above
/// it, in steps of [`CHANGED`], how many entries [`RESTARTED`] has: whether
/// that map is empty takes the lock of each of its shards.
static SIGNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// In [`signs`], and never taken back: this node is in a Raft group, or
/// another node's change of a sequence has come.
pub(crate) const ELSEWHERE: u64 = 1;

/// In [`signs`]: at least this when an open transaction has changed one.
pub(crate) const CHANGED: u64 = 2;

/// See [`SIGNS`]. (`SeqCst` for [`take`]; it costs what an acquire load does.)
#[inline]
pub(crate) fn signs() -> u64 {
    SIGNS.load(Ordering::SeqCst)
}

/// Notes [`ELSEWHERE`].
pub(crate) fn others_count() {
    SIGNS.fetch_or(ELSEWHERE, Ordering::SeqCst);
}

/// A change of a sequence's counter whose transaction has not been found
/// ended.
struct Restarted {
    /// It, or its savepoint, whose end decides.
    tx: u64,
    /// The transaction itself.
    block: u64,
    /// Whose statement it was (`mvcc::owner`), where that is not `block`: a
    /// block a statement opened for itself.
    owner: Option<u64>,
    /// What was there before it, which a rollback puts back.
    before: Before,
    /// Of an implicit counter: it was put before a value still to be given
    /// ([`UNCALLED`]).
    uncalled: bool,
    /// `RESTART WITH n` put an implicit counter somewhere ([`restart_at`]), the
    /// group's log being this long then (`serial_records`).
    to: Option<u64>,
    /// The sequence was dropped, or took another name.
    gone: bool,
    /// A `nextval` or `setval` of the block has moved the counter since, which
    /// has no row: its commit is to record that ([`moved_in`]).
    moved: bool,
    /// How far the commit's record says the counter got ([`moved_to`]).
    recorded: Option<i64>,
    /// The counter the sequence goes on with under the name it took
    /// ([`rename_explicit`]).
    renamed: Option<std::sync::Arc<ExplicitSequence>>,
}

/// How many times a rollback has put an implicit counter back after a `RESTART
/// WITH`, which may be down: a value drawn before that may be given again by
/// the count that was put back ([`take`]).
static PUT_DOWN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// See [`Restarted::before`].
enum Before {
    /// An implicit counter ([`SEQUENCES`]).
    Counter(i64),
    /// A sequence with a row of its own; `None` when there was none of the
    /// name.
    Row(Option<std::sync::Arc<ExplicitSequence>>),
}

/// The changes open transactions made to sequences, by [`key`]: a `TRUNCATE …
/// RESTART IDENTITY`, and a `CREATE`, `ALTER` or `DROP SEQUENCE`. The oldest
/// first: a savepoint that rolls back undoes its own and leaves the block's.
/// Each stays until its transaction is found ended ([`settle_restarts`]).
/// Meanwhile no floor is marked on the sequence, no session writes its row
/// ahead, none but the block takes a value of it
/// (`sequence_catalog::wait_until_free`), and what other nodes wrote of it is
/// not taken over (`sequence_catalog::ensure_loaded`).
static RESTARTED: std::sync::LazyLock<DashMap<String, Vec<Restarted>>> = std::sync::LazyLock::new(DashMap::new);

/// How many times a change of a sequence was made or settled, by database id:
/// what `sequence_catalog::ensure_loaded` read is of the counters as they were
/// at one such number.
static CHANGES: std::sync::LazyLock<DashMap<u64, u64>> = std::sync::LazyLock::new(DashMap::new);

pub(crate) fn changes(database: u64) -> u64 {
    CHANGES.get(&database).map_or(0, |n| *n)
}

fn count_change(database: u64) {
    *CHANGES.entry(database).or_insert(0) += 1;
}

/// Puts `changes` after those there are at `at` ([`key`]).
fn add_changes(at: String, changes: impl IntoIterator<Item = Restarted>) {
    use dashmap::mapref::entry::Entry;
    match RESTARTED.entry(at) {
        Entry::Occupied(mut there) => there.get_mut().extend(changes),
        Entry::Vacant(free) => {
            // Counted before it is in, and out after it is not.
            SIGNS.fetch_add(CHANGED, Ordering::SeqCst);
            free.insert(changes.into_iter().collect());
        }
    }
}

/// Takes out the changes at `at`.
fn take_changes(at: &str) -> Option<Vec<Restarted>> {
    let (_, changes) = RESTARTED.remove(at)?;
    SIGNS.fetch_sub(CHANGED, Ordering::SeqCst);
    Some(changes)
}

/// Takes the restarts of an implicit counter out of the changes at `at`.
fn forget_restarts(at: &str) {
    if let Some(mut changes) = RESTARTED.get_mut(at) {
        changes.retain(|c| matches!(c.before, Before::Row(_)));
    }
    if RESTARTED.remove_if(at, |_, changes| changes.is_empty()).is_some() {
        SIGNS.fetch_sub(CHANGED, Ordering::SeqCst);
    }
}

/// Keeps the entries of [`RESTARTED`] `keep` says to.
fn retain_changes(mut keep: impl FnMut(&String, &mut Vec<Restarted>) -> bool) {
    let mut out = 0;
    RESTARTED.retain(|at, changes| {
        let kept = keep(at, changes);
        out += u64::from(!kept);
        kept
    });
    if out != 0 {
        SIGNS.fetch_sub(out * CHANGED, Ordering::SeqCst);
    }
}

/// Whose statement this is, on a worker's task of its scan too.
fn asking() -> Option<u64> {
    crate::core::mvcc::owner::current().map(|o| o.owner.id()).or_else(session::asker)
}

/// Starts `database`'s sequence `name` again for transaction `tx`, `block`'s
/// own or one of its savepoints: the next value is 1, as after `TRUNCATE …
/// RESTART IDENTITY`.
///
/// Undoable, as PostgreSQL's is. Its floor marks go, and none is marked
/// while `tx` may still end either way, so every insert seeds the counter
/// again from the rows it can see ([`seed`] only ever raises a counter).
/// After `tx` ends, the next insert seeds it once more and marks it as
/// usual: a TRUNCATE that committed left no rows, so the counter stays where
/// `tx`'s own inserts took it; one that rolled back left the rows, and the
/// counter goes back to where it was, which is above them and above any that
/// were deleted before. A mark made by `tx`'s own insert would have outlived
/// the rollback and handed out a value a restored row holds.
pub fn restart(database: u64, name: &str, tx: u64, block: u64) {
    begin_again(database, name, tx, block, 0, None);
    forget_floors(database, name);
}

/// `RESTART WITH`: the next value of `database`'s implicit counter `name` is
/// the one after `last`, whatever the rows hold, for transaction `tx` of
/// `block`; a rollback of `tx` puts the counter back. `since`: the length of
/// the group's log before (`serial_records::log_end`).
///
/// The caller has the sequence to itself (`sequence_catalog::hold`), and has
/// written how the tables' records are to change. The floor marks are its to
/// keep ([`floors`]): without them the next insert would raise the counter
/// above the rows again.
pub(crate) fn restart_at(database: u64, name: &str, last: i64, since: u64, tx: u64, block: u64) {
    begin_again(database, name, tx, block, last, Some(since));
    UNCALLED.insert(key(database, name), last);
}

fn begin_again(database: u64, name: &str, tx: u64, block: u64, last: i64, to: Option<u64>) {
    let at = key(database, name);
    // Noted before the counter is another ([`take`]), and with what was in it
    // once nobody takes a value of that any more. (Where it was put is the
    // commit's to record, a value taken or not.)
    let change = Restarted {
        tx,
        block,
        owner: asking(),
        before: Before::Counter(i64::MIN),
        uncalled: false,
        to,
        gone: false,
        moved: to.is_some(),
        recorded: None,
        renamed: None,
    };
    add_changes(at.clone(), [change]);
    count_change(database);
    let before = SEQUENCES.insert(at.clone(), AtomicI64::new(last)).map_or(0, AtomicI64::into_inner);
    let uncalled = UNCALLED.remove(&at).is_some_and(|(_, put)| put == before);
    if let Some(mut changes) = RESTARTED.get_mut(&at)
        && let Some(change) = changes.last_mut()
    {
        // (Or further, by an id that came since: [`raise_before`].)
        let came = if let Before::Counter(came) = change.before { came } else { i64::MIN };
        change.before = Before::Counter(before.max(came));
        change.uncalled = uncalled && came <= before;
    }
}

/// The id `last` of `database`'s implicit counter `name` came from another
/// node while a transaction here has a `RESTART WITH` of it open, which can
/// only roll back then: what that puts back is past the id.
pub(crate) fn raise_before(database: u64, name: &str, last: i64) {
    if !any_changed() {
        return;
    }
    if let Some(mut changes) = RESTARTED.get_mut(&key(database, name)) {
        for change in changes.iter_mut().filter(|c| c.to.is_some()) {
            if let Before::Counter(before) = &mut change.before
                && *before < last
            {
                *before = last;
                change.uncalled = false;
            }
        }
    }
}

/// The floor marks of `database`'s sequence `name`, for [`keep_floors`].
pub(crate) fn floors(database: u64, name: &str) -> Vec<(String, bool)> {
    let prefix = format!("{}\u{0}", key(database, name));
    FLOORED.iter().filter(|e| e.key().starts_with(&prefix)).map(|e| (e.key().clone(), *e.value())).collect()
}

/// Puts back the marks that [`note_change`] took: the counter was above the
/// rows of their tables, and is again after a rollback; and a `RESTART WITH`
/// that commits is what the next value goes by.
pub(crate) fn keep_floors(floors: Vec<(String, bool)>) {
    for (at, floored) in floors {
        FLOORED.insert(at, floored);
    }
}

/// [`restart`] of a sequence with a row of its own (`OWNED BY` a column of
/// the table): it begins at its `START` again. The row is the caller's to
/// write.
pub fn restart_explicit(database: u64, name: &str, tx: u64, block: u64) {
    let Some(was) = explicit(database, name) else {
        return;
    };
    // (A temporary one has no row to reserve in: all of it stays covered.)
    let reserved = match crate::core::rql::sequence_catalog::is_temporary(database, &crate::core::sql_scan::stored_identifier(name)) {
        true => was.reserved.load(Ordering::SeqCst),
        false => was.start.saturating_sub(was.increment),
    };
    let again = ExplicitSequence {
        data_type: was.data_type.clone(),
        increment: was.increment,
        min: was.min,
        max: was.max,
        start: was.start,
        cache: was.cache,
        cycle: was.cycle,
        last: AtomicI64::new(was.start),
        called: std::sync::atomic::AtomicBool::new(false),
        reserved: AtomicI64::new(reserved),
        log_cnt: AtomicI64::new(0),
        placed: true.into(),
    };
    change_explicit(database, name, tx, block, Some(again));
}

/// Gives `database`'s sequence `name` the counter `sequence` (`None`: it is
/// dropped, or takes another name) for transaction `tx`, `block`'s own or one
/// of its savepoints. A rollback of `tx` puts back what was there, as the row
/// it goes with is put back.
pub fn change_explicit(database: u64, name: &str, tx: u64, block: u64, sequence: Option<ExplicitSequence>) {
    // Before the counter: who sees the new one finds that it may go back.
    note(database, name, tx, block, sequence.is_none());
    match sequence {
        Some(sequence) => register_explicit(database, name, sequence),
        None => forget_explicit(database, name),
    }
    count_change(database);
}

/// [`change_explicit`] for a sequence `was` that takes the name `name`, and
/// goes on as `sequence` there. A rollback puts the name back and none of the
/// values given meanwhile, as in PostgreSQL ([`raise_renamed`]).
pub(crate) fn rename_explicit(database: u64, was: &str, name: &str, tx: u64, block: u64, sequence: ExplicitSequence) {
    change_explicit(database, was, tx, block, None);
    change_explicit(database, name, tx, block, Some(sequence));
    let now = explicit(database, name);
    if let Some(mut changes) = RESTARTED.get_mut(&key(database, was))
        && let Some(change) = changes.last_mut()
    {
        change.renamed = now;
    }
}

/// Before the changes that rolled back are undone: each counter that a rename
/// put aside goes on after what was given under the other name, or under the
/// one that name was changed to.
fn raise_renamed(prefix: &str, ended: &impl Fn(u64) -> Option<bool>) {
    let mut pairs = Vec::new();
    for entry in RESTARTED.iter().filter(|e| e.key().starts_with(prefix)) {
        let changes = entry.value();
        let Some(first) = changes.iter().position(|c| ended(c.tx) == Some(false)) else { continue };
        for change in &changes[first..] {
            if let (Before::Row(Some(before)), Some(renamed)) = (&change.before, &change.renamed) {
                pairs.push((before.clone(), renamed.clone()));
            }
        }
    }
    // (Of several renames the last is read first, whatever their order here.)
    for _ in 0..pairs.len() {
        for (before, renamed) in pairs.iter().filter(|(before, _)| !before.cycle) {
            if !renamed.called.load(Ordering::SeqCst) {
                continue;
            }
            let last = renamed.last.load(Ordering::SeqCst);
            if before.increment > 0 {
                before.last.fetch_max(last, Ordering::SeqCst);
            } else {
                before.last.fetch_min(last, Ordering::SeqCst);
            }
            before.called.store(true, Ordering::SeqCst);
        }
    }
}

/// Notes that `tx`, `block`'s own or one of its savepoints, is about to put
/// another sequence with a row of its own, or none, in the place of
/// `database`'s `name`: a rollback of `tx` puts back what is there now.
pub fn note_change(database: u64, name: &str, tx: u64, block: u64) {
    note(database, name, tx, block, false);
}

fn note(database: u64, name: &str, tx: u64, block: u64, gone: bool) {
    // Counted before it looks, too: a statement that reads the rows again
    // meanwhile may put another in the place of the one found here.
    count_change(database);
    let before = Before::Row(explicit(database, name));
    let change = Restarted { tx, block, owner: asking(), before, uncalled: false, to: None, gone, moved: false, recorded: None, renamed: None };
    add_changes(key(database, name), [change]);
    forget_floors(database, name);
    count_change(database);
}

/// Whether an open transaction has changed any sequence, as far as is known.
pub fn any_changed() -> bool {
    signs() >= CHANGED
}

/// The transaction whose change of `database`'s sequence `name` has not been
/// found ended.
pub fn changed_by(database: u64, name: &str) -> Option<u64> {
    if !any_changed() {
        return None;
    }
    RESTARTED.get(&key(database, name)).and_then(|changes| changes.last().map(|c| c.block))
}

/// [`changed_by`], of a sequence that has, had or gets a row of its own, or
/// that `RESTART WITH` moved under [`note_change`]. One that a `TRUNCATE`
/// started again is held by its table's lock.
pub(crate) fn row_changed_by(database: u64, name: &str) -> Option<u64> {
    let changes = RESTARTED.get(&key(database, name))?;
    changes.last().filter(|_| changes.iter().any(|c| matches!(c.before, Before::Row(_)))).map(|c| c.block)
}

/// What `database`'s sequence `name` was before the open transactions that
/// have changed it: `None` when none has, `Some(None)` when it had no row of
/// its own.
pub(crate) fn before_changes(database: u64, name: &str) -> Option<Option<std::sync::Arc<ExplicitSequence>>> {
    let changes = RESTARTED.get(&key(database, name))?;
    changes.first().map(|c| match &c.before {
        Before::Row(before) => before.clone(),
        Before::Counter(_) => None,
    })
}

/// Whether `database`'s sequence `name` is changed by a transaction that is
/// not the asking statement's; `None` when it is by none. One whose owner is
/// not known is not refused.
pub(crate) fn is_anothers(database: u64, name: &str) -> Option<bool> {
    let own = asking();
    let changes = RESTARTED.get(&key(database, name))?;
    changes.last().map(|c| own.is_some_and(|own| c.block != own && c.owner != Some(own)))
}

/// Whether the open change of `database`'s sequence `name` is `block`'s or
/// the asking statement's own; `None` when there is none. Unlike
/// [`is_anothers`], one of whom nothing is known is somebody else's.
pub(crate) fn is_own(database: u64, name: &str, block: Option<u64>) -> Option<bool> {
    if !any_changed() {
        return None;
    }
    let own = asking();
    let changes = RESTARTED.get(&key(database, name))?;
    changes.last().map(|c| Some(c.block) == block || own.is_some_and(|own| c.block == own || c.owner == Some(own)))
}

/// Notes [`Restarted::moved`]: in all of the block's changes, as a savepoint's
/// goes with its rollback and the values do not.
fn note_moved(database: u64, name: &str) {
    if let Some(mut changes) = RESTARTED.get_mut(&key(database, name)) {
        changes.iter_mut().for_each(|c| c.moved = true);
    }
}

/// The sequences that the open transaction `block` changed and then moved
/// with `nextval` or `setval`, of those that had no row of their own then.
pub(crate) fn moved_in(database: u64, block: u64) -> Vec<String> {
    if !any_changed() {
        return Vec::new();
    }
    let prefix = key(database, "");
    RESTARTED
        .iter()
        .filter(|e| e.value().last().is_some_and(|c| c.block == block) && e.value().iter().any(|c| c.moved))
        .filter_map(|e| e.key().strip_prefix(&prefix).map(str::to_string))
        .collect()
}

/// A counter that `RESTART WITH` moved in the open transaction `block`, if
/// there is one.
#[cfg(feature = "sharding_2pc")]
pub(crate) fn placed_in(database: u64, block: u64) -> Option<String> {
    if !any_changed() {
        return None;
    }
    let prefix = key(database, "");
    RESTARTED
        .iter()
        .filter(|e| e.value().iter().any(|c| c.block == block && c.to.is_some()))
        .find_map(|e| e.key().strip_prefix(&prefix).map(str::to_string))
}

/// How long the group's log was when the open transaction that changed
/// `database`'s sequence `name` last put it somewhere ([`restart_at`]);
/// `None` when it did not, or has started it again since.
pub(crate) fn placed_since(database: u64, name: &str) -> Option<u64> {
    RESTARTED.get(&key(database, name))?.last()?.to
}

/// The block that changed `database`'s sequence `name` has written how far its
/// counter got, `last`, which is so once it has committed.
pub(crate) fn moved_to(database: u64, name: &str, last: i64) {
    if let Some(mut changes) = RESTARTED.get_mut(&key(database, name))
        && let Some(change) = changes.last_mut()
    {
        change.recorded = Some(last);
    }
}

/// Whether the transaction `block`, or a savepoint of it, restarted
/// `database`'s sequence `name` and has not been found ended since: its own
/// inserts then take values from the restarted counter as they come, without
/// seeding it (the seeding scan reads past
/// `tx`'s own deletes, so it would raise the counter back above the rows
/// the TRUNCATE removed). No other transaction inserts meanwhile: the
/// TRUNCATE holds ACCESS EXCLUSIVE on the table to `tx`'s end.
pub fn restarted_by(database: u64, name: &str, block: u64) -> bool {
    changed_by(database, name) == Some(block)
}

/// Ends the changes of `database`'s sequences whose transaction has `ended`
/// (`Some(committed)`), so they take floor marks again (see [`restart`]); one
/// that rolled back has what was before it put back. One load when nothing is
/// changed.
pub fn settle_restarts(database: u64, ended: impl Fn(u64) -> Option<bool>) {
    if !any_changed() {
        return;
    }
    let prefix = key(database, "");
    raise_renamed(&prefix, &ended);
    retain_changes(|at, changes| {
        if !at.starts_with(&prefix) {
            return true;
        }
        let mut settled = false;
        // Undone from the first that rolled back on: those after it were made
        // inside it. The latest first: what an earlier one found is under it.
        if let Some(first) = changes.iter().position(|c| ended(c.tx) == Some(false)) {
            for change in changes.drain(first..).rev() {
                match change.before {
                    Before::Counter(before) => {
                        // (Not while one is taken: [`draw`] holds it until it
                        // has read the signs.)
                        if let Some(counter) = SEQUENCES.get_mut(at) {
                            if change.to.is_some() {
                                // All that was given since goes with the
                                // block, and so does a `setval` of its, as in
                                // PostgreSQL; but for what a statement has
                                // just drawn, which sees it by this.
                                PUT_DOWN.fetch_add(1, Ordering::SeqCst);
                                counter.store(before, Ordering::SeqCst);
                            } else if counter.fetch_max(before, Ordering::SeqCst) == before && before > 0 {
                                // (Never at the value it is at: [`take`] sees
                                // by that that it was put back.)
                                counter.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        if change.uncalled {
                            UNCALLED.insert(at.clone(), before);
                        } else {
                            UNCALLED.remove(at);
                        }
                    }
                    Before::Row(Some(before)) => {
                        EXPLICIT.insert(at.clone(), before);
                    }
                    Before::Row(None) => {
                        EXPLICIT.remove(at);
                    }
                }
            }
            settled = true;
        }
        // (A savepoint is committed with its block, or when it is released.)
        let mut recorded = None;
        while let Some(change) = changes.pop_if(|c| ended(c.tx) == Some(true)) {
            // Dropped for good. A statement that read the rows before the drop
            // was committed may have put it back.
            if change.gone && !settled {
                EXPLICIT.remove(at);
            }
            // What was written down for the next leader is of before it.
            if matches!(change.before, Before::Counter(_)) {
                crate::core::rql::serial_records::outdated(database, at, None);
            }
            recorded = recorded.or(change.recorded);
            settled = true;
        }
        // But for what the transaction wrote down itself.
        if let Some(last) = recorded {
            crate::core::rql::serial_records::recorded(database, at, last);
        }
        if settled {
            count_change(database);
        }
        !changes.is_empty()
    });
}

/// Forgets `database`'s sequences `names`, for a table that has been dropped.
///
/// Without this a table dropped and recreated under the same name would keep
/// counting from where the old one stopped.
///
/// By exact name rather than by the table's name as a prefix: the prefix
/// `t_` also matches `t_x_id_seq`, so dropping `t` used to forget table
/// `t_x`'s counter too — which then reseeds from the rows it can see, and a
/// row another transaction has inserted and not yet committed is not one of
/// them. See [`owned_by`] for which names a table takes with it.
pub fn forget(database: u64, names: &[String]) {
    forget_in(database, names, asking());
}

/// [`forget`] in the transaction `block`, which may still roll back.
pub(crate) fn forget_in(database: u64, names: &[String], block: Option<u64>) {
    for name in names {
        SEQUENCES.remove(&key(database, name));
        PLACED.remove(&key(database, name));
        UNCALLED.remove(&key(database, name));
        crate::core::rql::serial_records::outdated(database, &key(database, name), block);
        // Found rolled back later, a restart of the old table would put its
        // count into a new one of the name. A sequence with a row of its own
        // is not the table's by its name alone, and one that is goes in a
        // transaction (`sequence_catalog::drop_in`): what is changed of it is
        // still undone.
        forget_restarts(&key(database, name));
        forget_floors(database, name);
    }
}

/// Forgets every sequence of a database that has been dropped.
///
/// Not needed for correctness — a recreated database has a new id and so never
/// reads these — but nothing else would ever release them.
pub fn forget_database(database: u64) {
    let prefix = key(database, "");
    SEQUENCES.retain(|name, _| !name.starts_with(&prefix));
    FLOORED.retain(|name, _| !name.starts_with(&prefix));
    PLACED.retain(|name, _| !name.starts_with(&prefix));
    UNCALLED.retain(|name, _| !name.starts_with(&prefix));
    EXPLICIT.retain(|name, _| !name.starts_with(&prefix));
    if let Some((_, past)) = PAST.remove(&database) {
        PASTS.fetch_sub(past.len(), Ordering::SeqCst);
    }
    // (A session that is still in it reads the rows again.)
    crate::core::rql::sequence_catalog::forget_read(database);
    crate::core::rql::serial_records::forget_database(database);
    retain_changes(|name, _| !name.starts_with(&prefix));
}

/// The sequences a table owns, which go when it does.
///
/// PostgreSQL's rule: the sequence a `SERIAL` column created is `OWNED BY` that
/// column and is dropped with the table, while one a `DEFAULT nextval('…')`
/// merely names lives on. The owned ones are recognisable by name, as
/// `<table>_<column>_seq`.
///
/// Every column the table has ever had is a candidate, not only the ones whose
/// current default still reads that name. The default is not a reliable
/// witness: `DROP COLUMN` tombstones the field, and `DROP DEFAULT` removes the
/// default outright. Asking only live fields whose default reads the name
/// missed both, so the counter outlived the table and the next `CREATE TABLE`
/// of the same name started above 1.
///
/// Nor is a column's *name*: `RENAME COLUMN a TO c` moves the field and its
/// default to `c`, and the default goes on reading `nextval('t_a_seq')`, as it
/// does in PostgreSQL — so no column is called `a` any more. Every sequence of
/// the `<table>_…_seq` shape that one of this table's own defaults reads is a
/// candidate too.
///
/// What keeps a wide candidate set from taking another table's counter is
/// `named_elsewhere`: every sequence a `nextval` default of *another* table in
/// the same database names ([`named_by`], lowercased). Table `t` with a column
/// `x_id` proposes `t_x_id_seq`, which is table `t_x`'s; and a hand-written
/// `DEFAULT nextval('t_id_seq')` on another table makes that sequence shared.
/// Either way something still counts on it, so it stays. A candidate nothing
/// counts on is harmless to forget: a later reader seeds it afresh.
pub fn owned_by(
    table: &str,
    fields: &[crate::core::row::schema::SchemaField],
    defaults: &[crate::core::rql::column_default::ColumnDefault],
    named_elsewhere: &std::collections::HashSet<String>,
) -> Vec<String> {
    let mut owned: Vec<String> = fields
        .iter()
        .map(|f| f.name.as_str())
        .chain(defaults.iter().map(|d| d.column.as_str()))
        .map(|column| sequence_name(table, column))
        .chain(
            defaults
                .iter()
                .filter(|d| !d.is_deleted)
                .filter_map(|d| parse_nextval(&d.expression))
                .map(|name| name.to_ascii_lowercase())
                .filter(|name| serial_column_of(table, name).is_some()),
        )
        .filter(|name| !named_elsewhere.contains(name))
        .collect();
    owned.sort_unstable();
    owned.dedup();
    owned
}

/// The `<column>` of a sequence spelled `<table>_<column>_seq`, the shape a
/// `SERIAL` on `table` creates, or `None` when `name` is not of that shape.
///
/// The column part is whatever the column was called when the `SERIAL` was
/// declared, which a later `RENAME COLUMN` does not change.
pub(crate) fn serial_column_of<'a>(table: &str, name: &'a str) -> Option<&'a str> {
    let table = table.to_ascii_lowercase();
    let rest = name.strip_prefix(&*crate::core::sql_scan::stored_identifier(&table))?;
    let column = rest.strip_prefix('_')?.strip_suffix("_seq")?;
    (!column.is_empty()).then_some(column)
}

/// Every sequence a `nextval` default in `defaults` names, lowercased as
/// [`sequence_name`] spells them.
pub fn named_by(
    defaults: &[crate::core::rql::column_default::ColumnDefault],
) -> impl Iterator<Item = String> + '_ {
    defaults
        .iter()
        .filter_map(|d| parse_nextval(&d.expression))
        .map(|name| name.to_ascii_lowercase())
}

/// The defaults a table renamed from `old_table` to `new_table` rewrites so
/// that its sequences follow it, each with the sequence name it leaves and the
/// one it takes.
///
/// Left as they were, a renamed table's `SERIAL` default went on reading
/// `nextval('<old>_<column>_seq')`, and a new table created under the old name
/// generated that same name: two tables on one counter. In one process their
/// keys interleaved; after a restart whichever table inserted first seeded the
/// counter from its own rows, and the other drew keys above *that* table's
/// maximum — which could be keys it already held, stored without complaint
/// when nothing declares the column unique. (Each table now raises a shared
/// counter to its own floor before its first insert, see [`seed`]; the
/// tables' keys still interleave, which is why the sharing is removed.)
///
/// Only a default of the shape a `SERIAL` creates moves, and only when nothing
/// else names either sequence (`named_elsewhere`, as in [`owned_by`]): a
/// sequence another table also reads is shared on purpose, and a target name
/// already in use would make the rename create the very sharing it removes.
pub fn follow_rename(
    old_table: &str,
    new_table: &str,
    defaults: &[crate::core::rql::column_default::ColumnDefault],
    named_elsewhere: &std::collections::HashSet<String>,
) -> Vec<(
    crate::core::rql::column_default::ColumnDefault,
    String,
    String,
)> {
    defaults
        .iter()
        .filter(|d| !d.is_deleted)
        .filter_map(|d| {
            let from = parse_nextval(&d.expression)?;
            // By the sequence's own spelling, not by the column the default
            // is filed under: a column renamed since its `SERIAL` was declared
            // still reads `<old_table>_<its first name>_seq`.
            let column = serial_column_of(old_table, &from)?;
            if named_elsewhere.contains(&from) {
                return None;
            }
            let to = sequence_name(new_table, column);
            if named_elsewhere.contains(&to) {
                log::warn!(
                    "sequence {} stays with renamed table {}: {} is already in use",
                    from,
                    new_table,
                    to
                );
                return None;
            }
            let rewritten = crate::core::rql::column_default::ColumnDefault {
                column: d.column.clone(),
                expression: format!("nextval('{}')", to),
                written: None,
                is_deleted: false,
                // An identity column stays one under its table's new name.
                identity: d.identity,
            };
            Some((rewritten, from, to))
        })
        .collect()
}

/// Moves `database`'s counter `from` to the name `to`, for a sequence that
/// followed its table through a rename.
///
/// The larger of the two wins if `to` already counts, so no value either has
/// handed out is handed out again.
pub fn rename(database: u64, from: &str, to: &str) {
    rename_in(database, from, to, asking());
}

/// [`rename`] in the transaction `block`, which may still roll back.
pub(crate) fn rename_in(database: u64, from: &str, to: &str, block: Option<u64>) {
    // The tables that floored `from` go with it: a table that later reads
    // the name afresh seeds it from its own rows.
    forget_floors(database, from);
    let Some((_, counter)) = SEQUENCES.remove(&key(database, from)) else {
        return;
    };
    let last = counter.into_inner();
    if let Some((_, times)) = PLACED.remove(&key(database, from)) {
        PLACED.insert(key(database, to), times);
    }
    UNCALLED.remove(&key(database, to));
    if let Some((_, put)) = UNCALLED.remove(&key(database, from)) {
        UNCALLED.insert(key(database, to), put);
    }
    // A restart not found ended yet follows its counter, which its rollback
    // puts back.
    if let Some(changes) = take_changes(&key(database, from)) {
        add_changes(key(database, to), changes);
    }
    SEQUENCES
        .entry(key(database, to))
        .or_insert_with(|| AtomicI64::new(last))
        .value()
        .fetch_max(last, Ordering::SeqCst);
    crate::core::rql::serial_records::renamed(database, &key(database, from), &key(database, to), block);
}

/// The largest value stored in a column, as the seed for its sequence.
///
/// `None` when the column holds no rows, which seeds at zero.
pub fn max_of_column(
    rows: &[crate::core::row::row::Row],
    write_order: u64,
    db_type: &crate::core::db_type::DbType,
) -> Option<i64> {
    let mut max: Option<i64> = None;
    for row in rows {
        let Some(column) = row.columns.iter().find(|c| u64::from(c.schema_id) == write_order) else {
            continue;
        };
        max = max.max(value_in(column.data.into_slice(), db_type).and_then(count_of));
    }
    max
}

/// The whole number in a stored cell of a column of `db_type`; `None` for a
/// type no counter fills.
pub(crate) fn value_in(bytes: &[u8], db_type: &crate::core::db_type::DbType) -> Option<i64> {
    use crate::core::db_type::DbType;
    match db_type {
        DbType::I16 => bytes
            .get(0..2)
            .and_then(|b| b.try_into().ok())
            .map(i16::from_le_bytes)
            .map(i64::from),
        DbType::I32 => bytes
            .get(0..4)
            .and_then(|b| b.try_into().ok())
            .map(i32::from_le_bytes)
            .map(i64::from),
        DbType::I64 => bytes
            .get(0..8)
            .and_then(|b| b.try_into().ok())
            .map(i64::from_le_bytes),
        _ => None,
    }
}

/// The count in a stored value `v`. On a shard, this shard's values carry
/// its id above bit 40 ([`shard_serial`]); the counter is the bits below. A
/// row moved in from another shard carries that shard's id and says nothing
/// about this counter: `None`.
pub(crate) fn count_of(v: i64) -> Option<i64> {
    match shard_prefix() {
        Some(prefix) => (v >> SHARD_SERIAL_BITS == prefix as i64).then_some(v & SHARD_SERIAL_MASK),
        None => Some(v),
    }
}

/// The stored values whose count is this node's ([`count_of`]), lowest and
/// highest: a shard's own; `None` when every value is.
pub(crate) fn own_values() -> Option<(i64, i64)> {
    shard_prefix().map(|prefix| {
        let first = i64::from(prefix) << SHARD_SERIAL_BITS;
        (first, first | SHARD_SERIAL_MASK)
    })
}

/// Bits of a sharded `BIGSERIAL` value its counter fills; the shard id is
/// above them (sharding-plan.md B1a.9): 2⁴⁰ values per shard, and shard ids
/// up to 2²³ keep every value positive.
pub const SHARD_SERIAL_BITS: u32 = 40;
const SHARD_SERIAL_MASK: i64 = (1 << SHARD_SERIAL_BITS) - 1;

/// This node's shard id, when it runs as a shard.
#[cfg(feature = "sharding")]
fn shard_prefix() -> Option<u32> {
    crate::core::shard::map_state::current().map(|s| s.shard_id)
}

#[cfg(not(feature = "sharding"))]
fn shard_prefix() -> Option<u32> {
    None
}

/// The refusal of a `SERIAL`/`SMALLSERIAL` or int4/int2 identity column on a
/// shard, named as SQL spells the type, not the engine's `I32`.
fn narrow_serial_on_a_shard(db_type: &crate::core::db_type::DbType) -> String {
    use crate::core::db_type::DbType;
    let (column, serial) = match db_type {
        DbType::I16 | DbType::U8 | DbType::I8 => ("a smallint", "SMALLSERIAL"),
        _ => ("an integer", "SERIAL"),
    };
    format!(
        "0A000: {column} {serial} or identity column cannot draw values on a shard: each shard counts on its \
         own, so values need the shard id in them; use bigint (BIGSERIAL, or bigint GENERATED … AS IDENTITY) or a \
         UUID key"
    )
}

/// A `SERIAL`-family default's value for a column of `db_type`, from its
/// counter's `next`. On a plain node, the counter itself. On a shard, every
/// shard draws from its own counter, so values must not collide across
/// shards: a `BIGSERIAL` (int8) value is `(shard_id << 40) | counter`, and a
/// `SERIAL`/`SMALLSERIAL` (int4/int2) column is refused, having no room for
/// the shard id. Explicit `CREATE SEQUENCE` sequences live on the home shard
/// and are not prefixed.
pub fn shard_serial(next: i64, db_type: &crate::core::db_type::DbType) -> Result<i64, String> {
    use crate::core::db_type::DbType;
    let Some(shard) = shard_prefix() else {
        return Ok(next);
    };
    if *db_type != DbType::I64 {
        return Err(narrow_serial_on_a_shard(db_type));
    }
    if !(0..=SHARD_SERIAL_MASK).contains(&next) || shard >= (1 << 23) {
        return Err(format!(
            "22003: shard {shard}'s BIGSERIAL counter reached {next}, past the {SHARD_SERIAL_BITS}-bit space a shard draws from"
        ));
    }
    Ok(((shard as i64) << SHARD_SERIAL_BITS) | next)
}

/// The first and the last value of this shard's own for a serial column of
/// `db_type` ([`shard_serial`]), for a sequence that is made with `CREATE
/// SEQUENCE` and counts by itself; `None` on a plain node.
pub fn shard_serial_range(db_type: &crate::core::db_type::DbType) -> Result<Option<(i64, i64)>, String> {
    if shard_prefix().is_none() {
        return Ok(None);
    }
    Ok(Some((shard_serial(1, db_type)?, shard_serial(SHARD_SERIAL_MASK, db_type)?)))
}

// ---------------------------------------------------------------------------
// Sequences created by CREATE SEQUENCE
// ---------------------------------------------------------------------------

/// A sequence `CREATE SEQUENCE` made: its parameters and its counter. Kept
/// apart from the implicit counters above, which a `SERIAL` seeds from its
/// column; one of these counts from its own `START` and keeps to its bounds.
///
/// Values are not transactional, as PostgreSQL's are not: one taken by a
/// transaction that rolls back is gone. The counter is persisted ahead of
/// itself (`reserved`), in the system table `sequence_catalog` keeps, so a
/// crash leaves a gap and never hands a value out twice.
#[derive(Debug)]
pub struct ExplicitSequence {
    pub data_type: String,
    pub increment: i64,
    pub min: i64,
    pub max: i64,
    pub start: i64,
    pub cache: i64,
    pub cycle: bool,
    /// The last value handed out, or `start - increment` before any.
    pub last: AtomicI64,
    /// Whether `last` has been handed out (`setval(…, false)` clears it).
    pub called: std::sync::atomic::AtomicBool,
    /// The value up to which the persisted row covers: a value past it must
    /// be written ahead before the process could lose it.
    pub reserved: AtomicI64,
    /// PostgreSQL's `log_cnt`, as its `nextval` keeps it between checkpoints:
    /// 32 at the first value after a `setval`, a restart or a load (when it
    /// is 0), one less at each value after, 32 again past 0. Shown by the
    /// sequence read as a relation; it governs nothing here (`reserved`
    /// does).
    pub log_cnt: AtomicI64,
    /// It was put where it is in this process, by `setval`, `RESTART` or the
    /// counter it was made of: the rows raise it no more ([`seed`]). Not kept
    /// on disk, so the first insert after a start raises it once, as that of
    /// a serial column's counter.
    pub placed: std::sync::atomic::AtomicBool,
}

impl ExplicitSequence {
    /// Its row reaches as far as `reserved` now, and it goes on after `last`,
    /// or from where it is if that is further.
    pub(crate) fn raise(&self, last: i64, reserved: i64) {
        // The reservation first, or a value past the old one is written ahead.
        if self.increment > 0 {
            self.reserved.fetch_max(reserved, Ordering::SeqCst);
            self.last.fetch_max(last, Ordering::SeqCst);
        } else {
            self.reserved.fetch_min(reserved, Ordering::SeqCst);
            self.last.fetch_min(last, Ordering::SeqCst);
        }
    }

    /// Whether its row says of `value`.
    pub(crate) fn covers(&self, value: i64) -> bool {
        let reserved = self.reserved.load(Ordering::SeqCst);
        if self.increment > 0 { value <= reserved } else { value >= reserved }
    }

    /// Whether its row says of `value`, which was given; or of where the
    /// counter is, when it has been set back since or has come round: the
    /// values after that are given again anyway.
    pub(crate) fn accounts_for(&self, value: i64) -> bool {
        let last = self.last.load(Ordering::SeqCst);
        let at = if self.called.load(Ordering::SeqCst) { last } else { last.saturating_sub(self.increment) };
        self.covers(if self.increment > 0 { value.min(at) } else { value.max(at) })
    }
}

/// See [`ExplicitSequence::log_cnt`]: its value after a `nextval` that found
/// it at `before`, the sequence called (`true`) or not before.
fn log_cnt_after_next(before: i64, called: bool) -> i64 {
    if !called || before < 1 { RESERVE_AHEAD } else { before - 1 }
}

/// Every explicit sequence of every database, by [`key`].
static EXPLICIT: std::sync::LazyLock<DashMap<String, std::sync::Arc<ExplicitSequence>>> =
    std::sync::LazyLock::new(DashMap::new);

/// How many values past the last one handed out a persisted reservation
/// covers.
pub const RESERVE_AHEAD: i64 = 32;

/// Whether any explicit sequence has been registered in this process, ever:
/// one load before [`explicit_mentioned_in`], which a statement in a process
/// without sequences then never pays for.
static ANY_EXPLICIT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether any explicit sequence has been there in this process.
pub(crate) fn any_explicit() -> bool {
    ANY_EXPLICIT.load(Ordering::Acquire)
}

/// A value given past what its sequence's row covers, which is to be written
/// ahead before its statement's transaction commits
/// (`sequence_catalog::cover_taken`).
struct Past {
    name: String,
    /// The counter it is of: another may be in its place by now.
    of: std::sync::Arc<ExplicitSequence>,
    /// The furthest, where the statement took several.
    value: i64,
    /// Whose statement took it (`mvcc::owner`); `None` when that is not known,
    /// and every commit takes it for its own.
    by: Option<u64>,
}

/// See [`Past`], by database id. An entry goes once its value is covered or
/// its statement or block has ended ([`forget_past`]).
static PAST: std::sync::LazyLock<DashMap<u64, Vec<Past>>> = std::sync::LazyLock::new(DashMap::new);

/// How many entries [`PAST`] has, all databases together.
static PASTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Whether a value may have been given that no row says of: one load, for
/// every commit.
#[inline]
pub(crate) fn any_past() -> bool {
    PASTS.load(Ordering::SeqCst) != 0
}

/// Notes a [`Past`]. For a value that its statement keeps, not for one it is
/// refused: that is in no row, and nobody may be able to write it.
fn note_past(database: u64, name: &str, of: &std::sync::Arc<ExplicitSequence>, value: i64) {
    let by = crate::core::mvcc::owner::ensure().map(|o| o.owner.id()).or_else(session::asker);
    let mut past = PAST.entry(database).or_default();
    if let Some(known) = past.iter_mut().find(|p| p.by == by && std::sync::Arc::ptr_eq(&p.of, of)) {
        known.value = if of.increment > 0 { known.value.max(value) } else { known.value.min(value) };
        return;
    }
    PASTS.fetch_add(1, Ordering::SeqCst);
    past.push(Past { name: name.to_string(), of: of.clone(), value, by });
}

/// The sequences of `database` that the transaction `block`, or the asking
/// statement, took values of that no row says of yet, each with the counter
/// they are of.
pub(crate) fn taken_past(database: u64, block: u64) -> Vec<(String, std::sync::Arc<ExplicitSequence>)> {
    let own = asking();
    let Some(past) = PAST.get(&database) else { return Vec::new() };
    past.iter()
        .filter(|p| p.by.is_none_or(|by| by == block || own == Some(by)) && !p.of.accounts_for(p.value))
        .map(|p| (p.name.clone(), p.of.clone()))
        .collect()
}

/// Whether the asking statement, or its block, has taken a value that no row
/// says of yet: such a one is not to be written where it cannot be taken back.
/// `scope`: the cache scope of the table it writes, which begins with the id
/// of its database.
pub(crate) fn took_past(scope: &str) -> bool {
    if !any_past() {
        return false;
    }
    let Some(database) = scope.split_once('\0').and_then(|(id, _)| id.parse::<u64>().ok()) else {
        return false;
    };
    let own = asking();
    PAST.get(&database).is_some_and(|past| past.iter().any(|p| (p.by.is_none() || p.by == own) && !p.of.accounts_for(p.value)))
}

/// Forgets the values of `database` that are covered by now, that were taken
/// by an owner that is not `live`, or whose counter is gone.
pub(crate) fn forget_past(database: u64, live: impl Fn(u64) -> bool) {
    let mut gone = 0;
    if let Some(mut past) = PAST.get_mut(&database) {
        let before = past.len();
        past.retain(|p| !p.of.accounts_for(p.value) && p.by.is_none_or(&live) && std::sync::Arc::strong_count(&p.of) > 1);
        gone = before - past.len();
    }
    PAST.remove_if(&database, |_, past| past.is_empty());
    PASTS.fetch_sub(gone, Ordering::SeqCst);
}

/// Runs `change` on `s`, the counter of `database`'s sequence `name`, while
/// nobody takes a value of it: [`draw`] holds it until it has asked what is
/// covered, and one that comes round lowers that ([`next_explicit`]).
pub(crate) fn alone_with<R>(database: u64, name: &str, s: &ExplicitSequence, change: impl FnOnce(&ExplicitSequence) -> R) -> R {
    let _held = EXPLICIT.get_mut(&key(database, name));
    change(s)
}

/// Registers (or replaces) `database`'s explicit sequence `name`.
pub fn register_explicit(database: u64, name: &str, sequence: ExplicitSequence) {
    EXPLICIT.insert(key(database, name), std::sync::Arc::new(sequence));
    ANY_EXPLICIT.store(true, Ordering::Release);
}

/// Puts `sequence` in the place of `was`, `database`'s explicit sequence
/// `name` as it was found (`None`: there was none; a `sequence` of `None`: it
/// is forgotten). `false` when it is another by now, which is left.
pub(crate) fn put_explicit(
    database: u64,
    name: &str,
    was: Option<&std::sync::Arc<ExplicitSequence>>,
    sequence: Option<ExplicitSequence>,
) -> bool {
    use dashmap::mapref::entry::Entry;
    match (EXPLICIT.entry(key(database, name)), was, sequence) {
        (Entry::Occupied(mut now), Some(was), sequence) if std::sync::Arc::ptr_eq(now.get(), was) => {
            match sequence {
                Some(sequence) => drop(now.insert(std::sync::Arc::new(sequence))),
                None => drop(now.remove()),
            }
            true
        }
        (Entry::Vacant(free), None, Some(sequence)) => {
            free.insert(std::sync::Arc::new(sequence));
            ANY_EXPLICIT.store(true, Ordering::Release);
            true
        }
        _ => false,
    }
}

/// Forgets `database`'s explicit sequence `name`.
pub fn forget_explicit(database: u64, name: &str) {
    EXPLICIT.remove(&key(database, name));
}

/// `database`'s explicit sequence `name`, if there is one.
pub fn explicit(database: u64, name: &str) -> Option<std::sync::Arc<ExplicitSequence>> {
    EXPLICIT.get(&key(database, name)).map(|e| e.value().clone())
}

/// Whether `database`'s explicit sequence `name` is not to be raised above the
/// rows ([`ExplicitSequence::placed`]).
pub(crate) fn is_placed(database: u64, name: &str) -> bool {
    EXPLICIT.get(&key(database, name)).is_some_and(|s| s.placed.load(Ordering::SeqCst))
}

/// Every explicit sequence of `database`, by name.
pub fn explicit_all(database: u64) -> Vec<(String, std::sync::Arc<ExplicitSequence>)> {
    let prefix = key(database, "");
    EXPLICIT
        .iter()
        .filter_map(|e| e.key().strip_prefix(&prefix).map(|name| (name.to_string(), e.value().clone())))
        .collect()
}

/// Whether `sql` mentions the name of one of `database`'s explicit
/// sequences anywhere: the cheap test before a statement is searched for a
/// sequence read as a relation. No allocation.
pub fn explicit_mentioned_in(database: u64, sql: &str) -> bool {
    if !ANY_EXPLICIT.load(Ordering::Acquire) {
        return false;
    }
    let prefix = key(database, "");
    EXPLICIT.iter().any(|e| {
        e.key().strip_prefix(&prefix).is_some_and(|name| {
            let holds = |name: &str| crate::core::sql_scan::contains_ignore_ascii_case(sql, name.as_bytes());
            // A string holds it as it is shown, its quotes doubled.
            let shown = || crate::core::sql_scan::shown_spaces(name).replace('"', "\"\"").replace('\'', "''");
            holds(name) || (name.contains("_0x") && holds(&shown()))
        })
    })
}

/// The explicit sequences of `database` whose reservation a value has
/// passed: what `sequence_catalog::flush` writes ahead.
pub fn explicit_needing_reserve(database: u64) -> Vec<(String, i64)> {
    explicit_all(database)
        .into_iter()
        .filter_map(|(name, s)| {
            reserve_needed(&s).map(|target| (name, target))
        })
        .collect()
}

/// Where the reservation of `s` is to be put, when a value has passed it or
/// soon will.
pub fn reserve_needed(s: &ExplicitSequence) -> Option<i64> {
    let last = s.last.load(Ordering::SeqCst);
    let reserved = s.reserved.load(Ordering::SeqCst);
    let ahead = s.increment.saturating_mul(RESERVE_AHEAD / 2);
    let short = if s.increment > 0 { last.saturating_add(ahead) > reserved } else { last.saturating_add(ahead) < reserved };
    short.then(|| reserve_target(s, last))
}

/// Whether the next value of `database`'s sequence `name`, one with a row of
/// its own, is not covered by that row: it says just where the sequence is
/// after a `setval`, a `CREATE SEQUENCE` or a start. Not when there is no next
/// value, nor for one that begins again at its other end.
///
/// One load in a process without such sequences.
pub(crate) fn is_used_up(database: u64, name: &str) -> bool {
    ANY_EXPLICIT.load(Ordering::Acquire) && EXPLICIT.get(&key(database, name)).is_some_and(|s| next_is_uncovered(&s))
}

fn next_is_uncovered(s: &ExplicitSequence) -> bool {
    let last = s.last.load(Ordering::SeqCst);
    let next = if s.called.load(Ordering::SeqCst) { last.checked_add(s.increment) } else { Some(last) };
    let reserved = s.reserved.load(Ordering::SeqCst);
    next.is_some_and(|next| (s.min..=s.max).contains(&next) && if s.increment > 0 { next > reserved } else { next < reserved })
}

/// The sequences of `database` with a row of their own that the open
/// transaction `block` has changed.
pub fn changed_in(database: u64, block: u64) -> Vec<(String, std::sync::Arc<ExplicitSequence>)> {
    if !any_changed() {
        return Vec::new();
    }
    let prefix = key(database, "");
    RESTARTED
        .iter()
        .filter(|e| e.value().last().is_some_and(|c| c.block == block))
        .filter_map(|e| e.key().strip_prefix(&prefix).map(str::to_string))
        .filter_map(|name| explicit(database, &name).map(|s| (name, s)))
        .collect()
}

/// Where a reservation from `last` reaches: `RESERVE_AHEAD` steps on,
/// clamped to the sequence's bounds.
pub fn reserve_target(sequence: &ExplicitSequence, last: i64) -> i64 {
    last.saturating_add(sequence.increment.saturating_mul(RESERVE_AHEAD)).clamp(sequence.min.min(sequence.max), sequence.max.max(sequence.min))
}

/// The next value of an explicit sequence, as PostgreSQL's `nextval`:
/// `last + increment`, wrapping to the other bound when it cycles, and an
/// error at a bound when it does not (2200H).
fn next_explicit(database: u64, name: &str, sequence: &ExplicitSequence) -> Result<i64, String> {
    loop {
        let called = sequence.called.load(Ordering::SeqCst);
        let last = sequence.last.load(Ordering::SeqCst);
        let candidate = if !called {
            last
        } else {
            match last.checked_add(sequence.increment) {
                Some(v) if v >= sequence.min && v <= sequence.max => v,
                _ if sequence.cycle => {
                    let (first, end) =
                        if sequence.increment > 0 { (sequence.min, sequence.max) } else { (sequence.max, sequence.min) };
                    // Its row is of the round before this one and says of none
                    // of its values: lowered before the first is given. (Not
                    // of a round so short that one row says of all of it; nor
                    // of a temporary one, which has no row to be written.)
                    if reserve_target(sequence, first) != end
                        && !crate::core::rql::sequence_catalog::is_temporary(database, &crate::core::sql_scan::stored_identifier(name))
                    {
                        sequence.reserved.store(first.saturating_sub(sequence.increment), Ordering::SeqCst);
                    }
                    first
                }
                _ => {
                    let (which, bound) =
                        if sequence.increment > 0 { ("maximum", sequence.max) } else { ("minimum", sequence.min) };
                    return Err(format!("nextval: reached {which} value of sequence \"{name}\" ({bound})"));
                }
            }
        };
        // Certified multi-primary: a value of another node's class is
        // stepped over (as if handed out there).
        #[cfg(feature = "sharding_raft")]
        if sequence.increment != 0 && !crate::core::shard::certified::owns_step((candidate - sequence.start) / sequence.increment) {
            let moved = if !called {
                sequence.called.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok()
            } else {
                sequence.last.compare_exchange(last, candidate, Ordering::SeqCst, Ordering::SeqCst).is_ok()
            };
            let _ = moved;
            continue;
        }
        if !called {
            if sequence.called.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                sequence.log_cnt.store(log_cnt_after_next(0, false), Ordering::Relaxed);
                return Ok(candidate);
            }
            continue;
        }
        if sequence.last.compare_exchange(last, candidate, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            // A display value: two racing calls may each count from the same
            // `before`, which only shows one fewer value logged.
            let before = sequence.log_cnt.load(Ordering::Relaxed);
            sequence.log_cnt.store(log_cnt_after_next(before, true), Ordering::Relaxed);
            return Ok(candidate);
        }
    }
}

/// `nextval(name)` for `database`: an explicit sequence's next value, or an
/// implicit (`SERIAL`, identity) counter's. Records the value as this
/// session's `currval`/`lastval` when a session is in scope.
///
/// For a column's default. A statement's own call is [`next_called`].
pub fn next_checked(database: u64, name: &str) -> Result<i64, String> {
    take(database, name, false)
}

/// [`next_checked`], for a `nextval` a statement calls: not on a node that
/// follows, whose leader hands out the same values.
pub fn next_called(database: u64, name: &str) -> Result<i64, String> {
    take(database, name, true)
}

/// A statement waits for whoever is changing the sequence before it begins
/// (`sequence_catalog::wait_until_free`), and takes many values in one go: one
/// that another transaction changes meanwhile would be that one's, and be
/// given again after its rollback, or be of the old count after an `ALTER` has
/// read how far that got. The change is noted before it reads, and this looks
/// after it has taken: one of the two sees the other, and the statement fails.
fn take(database: u64, name: &str, called: bool) -> Result<i64, String> {
    let (mut value, mut signs, mut of, mut down) = draw(database, name)?;
    // An open transaction has changed some sequence. One look says whether it
    // is this one: when it is by now by none, the change may have been undone
    // since the value was taken, which is of a count that is no more then.
    while signs >= CHANGED {
        let before = changes(database);
        match (is_anothers(database, name), &of) {
            (Some(false), _) => break,
            (Some(true), _) => return Err(changed_meanwhile(name)),
            (None, Some(of)) => {
                if explicit(database, name).is_some_and(|now| std::sync::Arc::ptr_eq(&now, of)) {
                    break;
                }
                return Err(changed_meanwhile(name));
            }
            // (Not when a count was put down since: it may have come here
            // again, and given this value to somebody else.)
            (None, None) if current(database, name) == Some(value) && PUT_DOWN.load(Ordering::SeqCst) == down => {
                if changes(database) == before {
                    break;
                }
                // Some sequence of the database was changed during the look:
                // looked at again, as another value would leave a gap.
                continue;
            }
            // Or another session has taken the next one: a gap then.
            (None, None) => {}
        }
        (value, signs, of, down) = draw(database, name)?;
        if changes(database) == before {
            break;
        }
    }
    if let Some(of) = &of
        && !of.covers(value)
    {
        note_past(database, name, of, value);
    }
    session::took(database, name, value, called, signs, of)?;
    Ok(value)
}

/// Takes the next value of `database`'s sequence `name`, with [`signs`] as
/// they were while its counter was held: a change is noted before the counter
/// is another, and its note goes after the counter is put back, so one that
/// this value may be of, or that did not see it, is in them. With the counter
/// too, when it has a row of its own and the signs are not 0 or that row does
/// not cover the value; and with [`PUT_DOWN`] where one without has signs of a change.
#[allow(clippy::type_complexity)]
fn draw(database: u64, name: &str) -> Result<(i64, u64, Option<std::sync::Arc<ExplicitSequence>>, u64), String> {
    let at = key(database, name);
    loop {
        if let Some(sequence) = EXPLICIT.get(&at) {
            let value = next_explicit(database, name, &sequence)?;
            let covered = sequence.covers(value);
            let signs = signs();
            return Ok((value, signs, (signs != 0 || !covered).then(|| sequence.value().clone()), 0));
        }
        if let Some(counter) = SEQUENCES.get(&at) {
            let (value, signs) = (step(&counter), signs());
            let down = if signs >= CHANGED { PUT_DOWN.load(Ordering::SeqCst) } else { 0 };
            return Ok((value, signs, None, down));
        }
        // The first value of a name. Not of a sequence that another
        // transaction has dropped, or has put back since it was looked for.
        let before = changes(database);
        if is_anothers(database, name) == Some(true) {
            return Err(changed_meanwhile(name));
        }
        if !EXPLICIT.contains_key(&at) && changes(database) == before {
            SEQUENCES.entry(at.clone()).or_insert_with(|| AtomicI64::new(0));
        }
    }
}

pub(crate) fn changed_meanwhile(name: &str) -> String {
    format!(
        "40001: could not serialize access: another transaction changed the sequence \"{name}\" while this statement took values of \
         it; retry"
    )
}

/// `setval(name, value, is_called)`. An explicit sequence's bounds hold
/// (22003); an implicit counter is set as it stands.
pub fn set_value(database: u64, name: &str, value: i64, is_called: bool) -> Result<i64, String> {
    session::may_take(database, name, true)?;
    let of = explicit(database, name);
    // Before the counter is moved (`serial_records`).
    let since = if of.is_none() { crate::core::rql::serial_records::log_end() } else { 0 };
    match &of {
        Some(sequence) => {
            if value < sequence.min || value > sequence.max {
                return Err(format!(
                    "setval: value {value} is out of bounds for sequence \"{name}\" ({}..{})",
                    sequence.min, sequence.max
                ));
            }
            sequence.last.store(value, Ordering::SeqCst);
            sequence.called.store(is_called, Ordering::SeqCst);
            // Past the reservation, it is written ahead at the statement's
            // end. (`reserved` is what the row covers, and stays that.)
            sequence.log_cnt.store(0, Ordering::Relaxed);
            sequence.placed.store(true, Ordering::SeqCst);
        }
        None => {
            let last = if is_called { value } else { value.saturating_sub(1) };
            place(database, name, last);
            if !is_called {
                UNCALLED.insert(key(database, name), last);
            }
        }
    }
    // (Changed since it was asked.)
    session::may_take(database, name, false)?;
    match &of {
        Some(of) => {
            session::set(database, name, of);
            if is_called && !of.covers(value) {
                note_past(database, name, of, value);
            }
        }
        None => session::counted(database, name, value, Some(since)),
    }
    if is_called {
        session::record(database, name, value, of);
    } else {
        session::drew(database, name, value, of);
    }
    Ok(value)
}

/// `currval`/`lastval`: what this session's last `nextval` took, per
/// sequence, in a task-local the PostgreSQL listener scopes around each
/// statement (its map lives on the session).
pub mod session {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// One session's `nextval` results.
    #[derive(Debug, Default)]
    pub struct SessionSequences {
        pub by_name: HashMap<String, i64>,
        pub last: Option<i64>,
        /// The last value taken or set of each sequence with a row of its own
        /// since the statement that ran into `sequence_catalog::flush` last,
        /// in a Raft group: what is not to reach a client before the
        /// sequence's row covers it. By where the counter is, which `of`
        /// keeps there.
        pub drawn: HashMap<usize, Drawn>,
        /// The sequences with a row of their own that `setval` moved since
        /// then, by where the counter is: the row is to say so.
        pub set: HashMap<usize, (String, Arc<super::ExplicitSequence>)>,
        /// The counters without one that a `nextval` or `setval` moved since
        /// then, by name, in a Raft group (`serial_records`) and where peers
        /// replicate the statements, which are told of the `setval`s.
        pub counted: HashMap<String, Counted>,
    }

    /// See [`SessionSequences::counted`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Counted {
        /// The last value taken, or set.
        pub value: i64,
        /// It was set, with the group's log as long as this.
        pub set: Option<u64>,
    }

    /// How many entries the `set` of all sessions have, for the statements of
    /// a server on its own that moved none.
    static SET: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// Whether some session moved a sequence that is to be written yet.
    pub(crate) fn any_set() -> bool {
        SET.load(std::sync::atomic::Ordering::SeqCst) != 0
    }

    /// See [`SessionSequences::drawn`].
    #[derive(Debug)]
    pub struct Drawn {
        pub name: String,
        pub value: i64,
        /// The counter it is of: another may be in its place by the end of
        /// the statement, and its row says nothing of this value.
        pub of: Arc<super::ExplicitSequence>,
    }

    impl SessionSequences {
        fn drew(&mut self, name: &str, value: i64, of: Arc<super::ExplicitSequence>) {
            self.drawn
                .entry(Arc::as_ptr(&of) as usize)
                .and_modify(|last| last.value = value)
                .or_insert_with(|| Drawn { name: name.to_string(), value, of });
        }

        /// What the session's statement took and moved, for the write of it.
        #[allow(clippy::type_complexity)]
        pub(crate) fn take_moved(
            &mut self,
        ) -> (HashMap<usize, Drawn>, HashMap<usize, (String, Arc<super::ExplicitSequence>)>, HashMap<String, Counted>) {
            let set = std::mem::take(&mut self.set);
            SET.fetch_sub(set.len(), std::sync::atomic::Ordering::SeqCst);
            (std::mem::take(&mut self.drawn), set, std::mem::take(&mut self.counted))
        }

        /// Leaves `set` to the write after a later statement.
        pub(crate) fn put_back(&mut self, set: HashMap<usize, (String, Arc<super::ExplicitSequence>)>) {
            for (at, moved) in set {
                if self.set.insert(at, moved).is_none() {
                    SET.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
        }
    }

    impl Drop for SessionSequences {
        fn drop(&mut self) {
            SET.fetch_sub(self.set.len(), std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// The calls, by function and sequence, that a statement's role may not
    /// make: set when the statement computes a sequence's name, which is held
    /// to that, and to being a sequence's, when called. The statement's own:
    /// kept with the session's values, one that a trigger or a function ran
    /// inside another would have undone the other's.
    #[derive(Debug, Default)]
    pub struct Computed(Mutex<Option<Arc<std::collections::HashSet<(&'static str, String)>>>>);

    impl Computed {
        fn get(&self) -> Option<Arc<std::collections::HashSet<(&'static str, String)>>> {
            self.0.lock().ok().and_then(|denied| denied.clone())
        }
    }

    impl Clone for Computed {
        fn clone(&self) -> Self {
            Computed(Mutex::new(self.get()))
        }
    }

    /// What a statement's expressions need of a sequence: the database's id
    /// and the session's values.
    #[derive(Debug, Clone)]
    pub struct Scope {
        pub database: u64,
        pub values: Arc<Mutex<SessionSequences>>,
        /// Whether the transaction is read-only, which advances no sequence
        /// but the session's temporary ones, as in PostgreSQL.
        pub read_only: bool,
        pub computed: Computed,
        /// Whose statement it is (`mvcc::owner`), on a task that has no
        /// owner scope: set by [`inherit`].
        pub asker: Option<u64>,
        /// Whose rights the calls are held to; `None` for a superuser and
        /// for the engine's own text.
        pub asked: Option<Arc<crate::core::rql::sequence_rights::Asked>>,
    }

    tokio::task_local! {
        static SCOPE: Scope;
    }

    /// Runs `fut` with `scope` in reach of its expressions.
    pub async fn scoped<F: std::future::Future>(scope: Scope, fut: F) -> F::Output {
        SCOPE.scope(scope, fut).await
    }

    /// `fut`, to be spawned, under the scope of the statement spawning it
    /// (if any), as `statement_clock::inherit` carries the clock: a scan
    /// worker judging `WHERE n < nextval('q')` for its rows draws from the
    /// statement's sequences and records the values in its session. A
    /// task-local does not cross `task::spawn`, so the call failed there
    /// ("not available in this context"). And whose statement it is goes with
    /// it, or a worker took values another transaction is changing.
    pub fn inherit<F: std::future::Future>(fut: F) -> impl std::future::Future<Output = F::Output> {
        let scope = SCOPE.try_with(Scope::clone).ok().map(|scope| Scope { asker: super::asking(), ..scope });
        async move {
            match scope {
                Some(scope) => SCOPE.scope(scope, fut).await,
                None => fut.await,
            }
        }
    }

    /// See [`Scope::asker`].
    pub(super) fn asker() -> Option<u64> {
        SCOPE.try_with(|s| s.asker).ok().flatten()
    }

    /// The scope's database, when a statement set one.
    pub fn database() -> Option<u64> {
        SCOPE.try_with(|s| s.database).ok()
    }

    /// Whether the statement runs in a read-only transaction.
    pub fn is_read_only() -> bool {
        SCOPE.try_with(|s| s.read_only).unwrap_or(false)
    }

    tokio::task_local! {
        static MAKER: Option<String>;
    }

    /// Runs `fut`, a statement of `role`'s and the engine's own steps for it;
    /// `None` for a superuser's and for the engine's jobs.
    pub(crate) async fn made_by<F: std::future::Future>(role: Option<String>, fut: F) -> F::Output {
        MAKER.scope(role, fut).await
    }

    /// Whose tables the statement running makes: [`made_by`]'s, or who its
    /// calls are asked of where no session runs it (the native autocommit path).
    pub(crate) fn maker() -> Option<String> {
        MAKER.try_with(Clone::clone).unwrap_or_else(|_| asked().map(|asked| asked.role().to_string()))
    }

    /// Whose rights the statement's calls are held to, if anyone's.
    pub(crate) fn asked() -> Option<Arc<crate::core::rql::sequence_rights::Asked>> {
        SCOPE.try_with(|s| s.asked.clone()).ok().flatten()
    }

    /// Notes what the statement about to run may not call by a computed name
    /// ([`Computed`]); `None` when it computes none.
    pub fn note_computed(denied: Option<std::collections::HashSet<(&'static str, String)>>) {
        let _ = SCOPE.try_with(|s| {
            if let Ok(mut computed) = s.computed.0.lock() {
                *computed = denied.map(Arc::new);
            }
        });
    }

    /// Whether the statement may call `function` (`nextval`, `currval`,
    /// `setval`) of the sequence `name`. One with a mark this statement made
    /// (`mark`) is another role's call, which `sequence_rights::ask` alone
    /// allows or refuses: what is noted here is of the statement's own role.
    pub fn may_call(function: &'static str, name: &str, mark: Option<&str>) -> Result<(), String> {
        let lent = mark.is_some_and(|mark| asked().is_some_and(|asked| asked.lent(mark)));
        SCOPE
            .try_with(|s| {
                if let Some(denied) = s.computed.get() {
                    if super::explicit(s.database, name).is_none() && super::current(s.database, name).is_none() {
                        return Err(format!("relation \"{name}\" does not exist"));
                    }
                    if !lent && denied.contains(&(function, name.to_string())) {
                        return Err(format!("permission denied for sequence {name}"));
                    }
                }
                if s.read_only && function != "currval" && crate::core::rql::sequence_catalog::name_of_temporary(name).is_none() {
                    return Err(format!("cannot execute {function}() in a read-only transaction"));
                }
                Ok(())
            })
            .unwrap_or(Ok(()))
    }

    /// After a session's statement has taken `value` of `database`'s sequence
    /// `name`: it is the session's `currval`, or the statement fails.
    ///
    /// `signs` and `of`: as [`super::draw`] found them.
    pub(super) fn took(
        database: u64,
        name: &str,
        value: i64,
        called: bool,
        signs: u64,
        of: Option<Arc<super::ExplicitSequence>>,
    ) -> Result<(), String> {
        SCOPE
            .try_with(|s| {
                follows(signs, called)?;
                // (A default's goes to the others in its row.)
                if called && of.is_none() && signs & super::ELSEWHERE != 0 {
                    count(s, signs, database, name, value, None);
                }
                keep(s, signs, database, name, value, true, of);
                Ok(())
            })
            .unwrap_or(Ok(()))
    }

    /// Notes that a statement moved the sequence `of`, whose row is to say so
    /// (`sequence_catalog::flush`).
    pub(super) fn set(database: u64, name: &str, of: &Arc<super::ExplicitSequence>) {
        let _ = SCOPE.try_with(|s| {
            // Its own block's: with its commit (`sequence_catalog::reserve_with`).
            if super::signs() >= super::CHANGED && super::is_anothers(database, name) == Some(false) {
                return;
            }
            if let Ok(mut values) = s.values.lock()
                && values.set.insert(Arc::as_ptr(of) as usize, (name.to_string(), of.clone())).is_none()
            {
                SET.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
    }

    /// Notes a value that `setval` gave a counter without a row
    /// ([`SessionSequences::counted`]).
    pub(super) fn counted(database: u64, name: &str, value: i64, since: Option<u64>) {
        let signs = super::signs();
        if signs & super::ELSEWHERE != 0 {
            let _ = SCOPE.try_with(|s| count(s, signs, database, name, value, since));
        }
    }

    fn count(scope: &Scope, signs: u64, database: u64, name: &str, value: i64, set: Option<u64>) {
        // A temporary table's is this session's alone.
        if name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) {
            return;
        }
        // One the statement's own block started again is written with its
        // commit (`serial_records::record_with`).
        if signs >= super::CHANGED && super::is_anothers(database, name) == Some(false) {
            super::note_moved(database, name);
            return;
        }
        if let Ok(mut values) = scope.values.lock() {
            let now = values.counted.entry(name.to_string()).or_insert(Counted { value, set });
            *now = Counted { value, set: set.or(now.set) };
        }
    }

    /// Whether a session's statement may take or set a value of the sequence
    /// ([`took`]); `called`: by `nextval` or `setval`, not for a default.
    pub(super) fn may_take(database: u64, name: &str, called: bool) -> Result<(), String> {
        SCOPE.try_with(|_| refusal(super::signs(), database, name, called)).unwrap_or(Ok(()))
    }

    fn refusal(signs: u64, database: u64, name: &str, called: bool) -> Result<(), String> {
        follows(signs, called)?;
        if signs >= super::CHANGED && super::is_anothers(database, name) == Some(true) {
            return Err(super::changed_meanwhile(name));
        }
        Ok(())
    }

    /// The refusal of a node that follows, to `nextval` and `setval`.
    fn follows(signs: u64, called: bool) -> Result<(), String> {
        #[cfg(feature = "sharding_raft")]
        if called && signs & super::ELSEWHERE != 0 {
            crate::core::shard::raft_apply::hands_out_values()?;
        }
        #[cfg(not(feature = "sharding_raft"))]
        let _ = (signs, called);
        Ok(())
    }

    fn keep(
        scope: &Scope,
        signs: u64,
        database: u64,
        name: &str,
        value: i64,
        current: bool,
        of: Option<Arc<super::ExplicitSequence>>,
    ) {
        // Not one of a sequence the statement's own block has changed: that
        // is recorded by its commit (`sequence_catalog::reserve_with`).
        let of = of.filter(|_| {
            signs & super::ELSEWHERE != 0 && (signs < super::CHANGED || super::is_anothers(database, name) != Some(false))
        });
        if let Ok(mut values) = scope.values.lock() {
            if current {
                values.by_name.insert(name.to_string(), value);
                values.last = Some(value);
            }
            if let Some(of) = of {
                values.drew(name, value, of);
            }
        }
    }

    pub(super) fn record(database: u64, name: &str, value: i64, of: Option<Arc<super::ExplicitSequence>>) {
        let _ = SCOPE.try_with(|s| keep(s, super::signs(), database, name, value, true, of));
    }

    /// Notes a value that `currval` does not tell of (`setval(…, false)`).
    pub(super) fn drew(database: u64, name: &str, value: i64, of: Option<Arc<super::ExplicitSequence>>) {
        let _ = SCOPE.try_with(|s| keep(s, super::signs(), database, name, value, false, of));
    }

    /// `currval(name)`: 55000 before this session took a value from it.
    pub fn current(name: &str) -> Result<i64, String> {
        SCOPE
            .try_with(|s| s.values.lock().ok().and_then(|v| v.by_name.get(name).copied()))
            .ok()
            .flatten()
            .ok_or_else(|| format!("currval of sequence \"{name}\" is not yet defined in this session"))
    }

    /// `lastval()`: 55000 before this session took any value.
    pub fn last() -> Result<i64, String> {
        SCOPE
            .try_with(|s| s.values.lock().ok().and_then(|v| v.last))
            .ok()
            .flatten()
            .ok_or_else(|| "lastval is not yet defined in this session".to_string())
    }
}

/// The sequence a `nextval`/`currval`/`setval` argument names, as PostgreSQL
/// reads a `regclass` from text: a `::regclass` cast dropped, a schema
/// qualifier dropped, a quoted name kept as written and an unquoted one
/// lowercased. As it is stored (`sql_scan::stored_identifier`).
pub fn sequence_name_of(argument: &str) -> String {
    let last = crate::core::sql_scan::last_name_segment(without_cast(argument));
    let name = if last.starts_with('"') && last.ends_with('"') && last.len() >= 2 {
        last[1..last.len() - 1].replace("\"\"", "\"")
    } else {
        last.to_ascii_lowercase()
    };
    crate::core::sql_scan::stored_identifier(&name).into_owned()
}

/// Reads a `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY [ ( options ) ]`
/// clause out of a column definition: the definition without it, and the
/// kind. `Ok((definition, None))` when the definition has none.
///
/// An identity column is built as a `SERIAL` is: `NOT NULL`, defaulting to
/// `nextval` of the sequence `<table>_<column>_seq`. The sequence options
/// PostgreSQL defaults to are accepted as written; any other is refused by
/// name, as the counter here always starts above the column's largest value
/// and steps by one.
pub fn split_identity_clause(
    definition: &str,
) -> Result<(String, Option<crate::core::rql::column_default::IdentityKind>), String> {
    use crate::core::rql::column_default::IdentityKind;
    use crate::core::rql::join::find_keyword;
    let Some(at) = find_keyword(definition, "GENERATED", 0) else {
        return Ok((definition.to_string(), None));
    };
    let mut words = WordReader { text: definition, at: at + "GENERATED".len() };
    let kind = if words.eat("ALWAYS") {
        IdentityKind::Always
    } else if words.eat("BY") {
        if !words.eat("DEFAULT") {
            return Ok((definition.to_string(), None));
        }
        IdentityKind::ByDefault
    } else {
        return Ok((definition.to_string(), None));
    };
    if !words.eat("AS") || !words.eat("IDENTITY") {
        // `GENERATED ALWAYS AS (…) STORED`, which `generated::split_clause`
        // reads.
        return Ok((definition.to_string(), None));
    }
    let mut end = words.at;
    let rest = &definition[end..];
    let skipped = rest.len() - rest.trim_start().len();
    if rest.trim_start().starts_with('(') {
        let open = end + skipped;
        let close = crate::core::sql_scan::matching_close(definition, open)
            .ok_or_else(|| "syntax error in the identity options".to_string())?;
        identity_options(&definition[open + 1..close])?;
        end = close + 1;
    }
    let mut out = String::with_capacity(definition.len());
    out.push_str(definition[..at].trim_end());
    out.push(' ');
    out.push_str(definition[end..].trim_start());
    Ok((out.trim_end().to_string(), Some(kind)))
}

/// Checks the options of an identity column's sequence: those that restate
/// what this sequence does are accepted, any other is refused by name.
fn identity_options(options: &str) -> Result<(), String> {
    let words: Vec<String> = options.split_whitespace().map(|w| w.to_ascii_uppercase()).collect();
    let refuse = |what: &str| -> Result<(), String> {
        Err(format!(
            "identity option {what} is not supported: an identity column here starts at 1 (above the \
             column's largest value) and increments by 1"
        ))
    };
    let number = |w: Option<&String>| -> Option<i64> { w.and_then(|w| w.parse::<i64>().ok()) };
    let mut i = 0;
    while i < words.len() {
        match words[i].as_str() {
            "START" => {
                i += 1;
                if words.get(i).map(String::as_str) == Some("WITH") {
                    i += 1;
                }
                if number(words.get(i)) != Some(1) {
                    return refuse(&format!("START WITH {}", words.get(i).map(String::as_str).unwrap_or("")));
                }
                i += 1;
            }
            "INCREMENT" => {
                i += 1;
                if words.get(i).map(String::as_str) == Some("BY") {
                    i += 1;
                }
                if number(words.get(i)) != Some(1) {
                    return refuse(&format!("INCREMENT BY {}", words.get(i).map(String::as_str).unwrap_or("")));
                }
                i += 1;
            }
            "MINVALUE" => {
                if number(words.get(i + 1)) != Some(1) {
                    return refuse(&format!("MINVALUE {}", words.get(i + 1).map(String::as_str).unwrap_or("")));
                }
                i += 2;
            }
            "NO" => match words.get(i + 1).map(String::as_str) {
                Some("MINVALUE" | "MAXVALUE" | "CYCLE") => i += 2,
                other => return refuse(&format!("NO {}", other.unwrap_or(""))),
            },
            // Values are handed out one at a time from memory; a cache is
            // only how many PostgreSQL reserves at once.
            "CACHE" if number(words.get(i + 1)).is_some_and(|n| n >= 1) => i += 2,
            "MAXVALUE" if number(words.get(i + 1)).is_some() => i += 2,
            // (Which it is: the column's own.)
            "OWNED" if words[i + 1..].starts_with(&["BY".to_string(), "NONE".to_string()]) => i += 3,
            // Its type is the column's.
            "AS" => return Err("conflicting or redundant options".to_string()),
            other => return refuse(other),
        }
    }
    Ok(())
}

/// Whether a column type can be an identity column's: PostgreSQL allows the
/// three integer widths only.
pub fn identity_type_ok(db_type: &crate::core::db_type::DbType) -> bool {
    use crate::core::db_type::DbType;
    matches!(db_type, DbType::I16 | DbType::I32 | DbType::I64)
}

/// Reads keywords one after another, skipping whitespace.
struct WordReader<'a> {
    text: &'a str,
    at: usize,
}

impl WordReader<'_> {
    fn eat(&mut self, word: &str) -> bool {
        let rest = &self.text[self.at..];
        let start = self.at + (rest.len() - rest.trim_start().len());
        let tail = &self.text[start..];
        let end = start + word.len();
        let fits = tail.len() >= word.len() && tail.as_bytes()[..word.len()].eq_ignore_ascii_case(word.as_bytes());
        let bounded = self
            .text
            .as_bytes()
            .get(end)
            .is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'));
        if fits && bounded {
            self.at = end;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_narrow_serial_on_a_shard_is_named_as_sql_spells_it() {
        use crate::core::db_type::DbType;
        let int = narrow_serial_on_a_shard(&DbType::I32);
        assert!(int.starts_with("0A000: an integer SERIAL or identity column"), "{int}");
        let small = narrow_serial_on_a_shard(&DbType::I16);
        assert!(small.starts_with("0A000: a smallint SMALLSERIAL or identity column"), "{small}");
        for text in [&int, &small] {
            assert!(!text.contains("I32") && !text.contains("I16") && !text.contains(" a I"), "{text}");
            assert!(text.contains("BIGSERIAL") && text.contains("UUID"), "{text}");
        }
    }

    #[test]
    fn a_nextval_expression_yields_its_sequence_name() {
        assert_eq!(
            parse_nextval("nextval('t_id_seq')").as_deref(),
            Some("t_id_seq")
        );
        assert_eq!(
            parse_nextval("nextval('t_id_seq'::regclass)").as_deref(),
            Some("t_id_seq")
        );
        assert_eq!(
            parse_nextval("NEXTVAL(\"t_id_seq\")").as_deref(),
            Some("t_id_seq")
        );
        assert_eq!(
            parse_nextval("nextval('public.t_id_seq'::regclass)").as_deref(),
            Some("t_id_seq")
        );
        assert_eq!(
            parse_nextval("nextval('public.\"T id\"'::regclass)").as_deref(),
            Some("T_0x20_id")
        );
        assert_eq!(read_by_default("nextval('T_id_seq'::regclass)").as_deref(), Some("t_id_seq"));
        assert_eq!(read_by_default("nextval('public.\"T_id_seq\"'::regclass)").as_deref(), Some("T_id_seq"));
        assert_eq!(read_by_default("nextval('\"T id\"')").as_deref(), Some("T_0x20_id"));
        assert_eq!(parse_nextval("nextval('a)b')::int").as_deref(), parse_nextval("nextval('a)b')").as_deref());
        for computed in ["nextval('q') + 100", "nextval('q') * (1 + 1)", "nextval('q')::int + 1", "nextval('q')::text", "nextval('q') || nextval('q')"] {
            assert!(parse_nextval(computed).is_none(), "{computed}");
        }
        assert!(parse_nextval("CURRENT_TIMESTAMP").is_none());
        assert!(parse_nextval("gen_random_uuid()").is_none());
    }

    #[test]
    fn serial_spellings_map_to_their_widths() {
        use crate::core::db_type::DbType;
        assert_eq!(serial_type("SERIAL"), Some(DbType::I32));
        assert_eq!(serial_type("bigserial"), Some(DbType::I64));
        assert_eq!(serial_type("SMALLSERIAL"), Some(DbType::I16));
        assert_eq!(serial_type("INTEGER"), None);
    }

    // Database ids are handed out from 1 upwards, so ids from the top of the
    // range never meet a real database another test in this process opened.
    const DB: u64 = u64::MAX;
    const OTHER_DB: u64 = u64::MAX - 1;

    #[test]
    fn a_sequence_counts_up_from_its_seed() {
        let name = "seed_test_a_seq";
        seed(DB, name, 41);
        assert_eq!(next(DB, name), 42);
        assert_eq!(next(DB, name), 43);
    }

    /// A floor marked under one spelling of a table is that table's in
    /// every spelling, and a forget under another spelling takes it.
    ///
    /// Mutation: `floor_key` or `forget_table_floors` keyed by the spelling
    /// (the forget misses the mark).
    #[test]
    fn a_floor_mark_is_the_tables_in_any_case() {
        let name = "floor_case_seq";
        mark_floored(DB, name, "ACCT");
        assert!(is_floored(DB, name, "Acct"));
        forget_table_floors(DB, "Acct");
        assert!(!is_floored(DB, name, "ACCT"), "a mark under another spelling outlived the table's forget");
    }

    /// A table read for a counter is not yet one whose inserts may take its
    /// values, stays so once they may, and is forgotten with the marks.
    ///
    /// Mutations: `is_floored` asking for any mark (an insert takes a value
    /// while a table that shares the counter is unread); `mark_read`
    /// inserting over a mark (every insert reads again); `mark_read` without
    /// its pending-restart guard.
    #[test]
    fn a_table_that_was_read_is_not_floored_until_all_are() {
        let name = "read_test_seq";
        seed(DB, name, 40);
        mark_read(DB, name, "Rd");
        assert!(is_read(DB, name, "rd") && !is_floored(DB, name, "rd"));
        mark_floored(DB, name, "rd");
        mark_read(DB, name, "rd");
        assert!(is_read(DB, name, "rd") && is_floored(DB, name, "rd"));
        forget_table_floors(DB, "rd");
        assert!(!is_read(DB, name, "rd"));
        // (No other test's: they share the database and end their own.)
        restart(DB, name, 21, 21);
        mark_read(DB, name, "rd");
        assert!(!is_read(DB, name, "rd"), "marked while the restart could still roll back");
        forget(DB, &[name.to_string()]);
    }

    /// One reader of a table at a time, whatever the spelling; another
    /// table's does not wait, a wait given up leaves nothing behind, and
    /// neither does the last reader.
    ///
    /// Mutations: `Reading::of` keyed by the spelling; its `Drop` keeping the
    /// entry, or taking it from under a waiter.
    #[tokio::test]
    async fn one_reader_of_a_table_at_a_time() {
        let short = std::time::Duration::from_millis(120);
        let entry = key(DB, "turns");
        let first = Reading::of(DB, "Turns").await.unwrap();
        let _other = Reading::of(DB, "turns_too").await.unwrap();
        assert!(tokio::time::timeout(short, Reading::of(DB, "TURNS")).await.is_err(), "two readers of one table");
        assert!(READING.contains_key(&entry), "the wait given up took the reader's entry");
        let next = tokio::spawn(async { Reading::of(DB, "turns").await });
        tokio::time::sleep(short).await;
        assert!(!next.is_finished());
        drop(first);
        let second = tokio::time::timeout(std::time::Duration::from_secs(10), next).await.unwrap().unwrap().unwrap();
        assert!(tokio::time::timeout(short, Reading::of(DB, "turns")).await.is_err(), "the entry went from under a reader");
        drop(second);
        assert!(!READING.contains_key(&entry), "an entry outlived its last reader");
    }

    /// A restart is its transaction's until an insert finds that ended: no
    /// floor is marked meanwhile, and afterwards marks are taken again (a
    /// sequence never settled would be seeded by a scan at every insert).
    ///
    /// Mutations: `settle_restarts` that never clears; `mark_floored`
    /// without its pending-restart guard.
    #[test]
    fn a_restart_is_pending_until_its_transaction_ends() {
        let name = "restart_test_seq";
        seed(DB, name, 40);
        mark_floored(DB, name, "rt");
        restart(DB, name, 7, 7);
        assert_eq!(next(DB, name), 1, "the counter did not restart");
        assert!(!is_floored(DB, name, "rt"), "the old floor outlived the restart");
        assert!(restarted_by(DB, name, 7) && !restarted_by(DB, name, 8));
        mark_floored(DB, name, "rt");
        assert!(!is_floored(DB, name, "rt"), "a floor was marked while the restart could still roll back");
        // (No other test's: they share the database.)
        settle_restarts(DB, |_| None);
        assert!(restarted_by(DB, name, 7), "settled while its transaction was still running");
        settle_restarts(DB, |tx| (tx == 7).then_some(true));
        assert!(!restarted_by(DB, name, 7));
        assert_eq!(current(DB, name), Some(1), "a committed restart was undone");
        mark_floored(DB, name, "rt");
        assert!(is_floored(DB, name, "rt"), "no floor is marked after the restart ended");
    }

    /// A restart that rolled back puts the counter where it was, not only
    /// above the rows that came back: the rows above them may have been
    /// deleted long before. Two restarts of one block are both undone.
    ///
    /// Mutations: `settle_restarts` leaving the counter; `restart` keeping
    /// the second restart's `before`.
    #[test]
    fn a_rolled_back_restart_puts_the_counter_back() {
        let name = "restart_undone_seq";
        seed(DB, name, 40);
        restart(DB, name, 9, 9);
        assert_eq!(next(DB, name), 1);
        restart(DB, name, 9, 9);
        assert_eq!(next(DB, name), 1);
        settle_restarts(DB, |tx| (tx == 9).then_some(false));
        assert_eq!(next(DB, name), 41);
    }

    /// A sequence with a row of its own begins at its `START` again, which on
    /// a shard is not 1, and goes back where it was with a rollback.
    ///
    /// Mutations: `settle_restarts` leaving the counter; a restart at 1.
    #[test]
    fn a_restarted_explicit_sequence_begins_at_its_start() {
        let name = "restart_explicit_seq";
        let made = || ExplicitSequence {
            data_type: "bigint".into(),
            increment: 1,
            min: 1000,
            max: 2000,
            start: 1000,
            cache: 1,
            cycle: false,
            last: AtomicI64::new(1040),
            called: true.into(),
            reserved: AtomicI64::new(1050),
            log_cnt: AtomicI64::new(0),
            placed: false.into(),
        };
        register_explicit(DB, name, made());
        mark_floored(DB, name, "re");
        restart_explicit(DB, name, 21, 21);
        assert_eq!(next_checked(DB, name), Ok(1000));
        assert!(!is_floored(DB, name, "re") && restarted_by(DB, name, 21));
        restart_explicit(DB, name, 21, 21);
        assert_eq!(next_checked(DB, name), Ok(1000));
        settle_restarts(DB, |tx| (tx == 21).then_some(false));
        assert_eq!(next_checked(DB, name), Ok(1041));

        // In a savepoint, for the whole block.
        restart_explicit(DB, name, 22, 20);
        assert!(restarted_by(DB, name, 20) && !restarted_by(DB, name, 22));
        settle_restarts(DB, |tx| (tx == 22).then_some(true));
        assert_eq!(next_checked(DB, name), Ok(1000));
        forget_explicit(DB, name);
    }

    /// `ALTER`, `DROP`, `CREATE` and a rename, each put back by a rollback of
    /// what it was made in, and for good once that commits.
    ///
    /// Mutations: `settle_restarts` that leaves `RESTARTED`, that undoes the
    /// last change alone, or that keeps a dropped one.
    #[test]
    fn a_rolled_back_change_puts_the_counter_back() {
        let made = |last: i64| ExplicitSequence {
            data_type: "bigint".into(),
            increment: 1,
            min: 1,
            max: i64::MAX,
            start: 1,
            cache: 1,
            cycle: false,
            last: AtomicI64::new(last),
            called: true.into(),
            reserved: AtomicI64::new(last + 32),
            log_cnt: AtomicI64::new(0),
            placed: false.into(),
        };
        let (name, to) = ("changed_seq", "changed_to_seq");
        let is = |want: Option<i64>, name: &str| assert_eq!(explicit(DB, name).map(|s| s.last.load(Ordering::SeqCst)), want, "{name}");
        register_explicit(DB, name, made(5));
        // Altered in the block and in a savepoint, dropped in another.
        change_explicit(DB, name, 31, 31, Some(made(100)));
        change_explicit(DB, name, 32, 31, Some(made(200)));
        change_explicit(DB, name, 33, 31, None);
        assert_eq!(changed_by(DB, name), Some(31));
        settle_restarts(DB, |tx| (tx == 33).then_some(false));
        is(Some(200), name);
        settle_restarts(DB, |tx| (tx == 32).then_some(false));
        is(Some(100), name);
        settle_restarts(DB, |tx| (tx == 31).then_some(false));
        is(Some(5), name);
        assert_eq!(changed_by(DB, name), None);

        // Renamed, and not.
        for committed in [false, true] {
            change_explicit(DB, name, 34, 34, None);
            change_explicit(DB, to, 34, 34, Some(made(5)));
            settle_restarts(DB, |tx| (tx == 34).then_some(committed));
            is((!committed).then_some(5), name);
            is(committed.then_some(5), to);
        }

        // Dropped, and read back from its row before the drop is committed.
        change_explicit(DB, to, 35, 35, None);
        register_explicit(DB, to, made(5));
        settle_restarts(DB, |_| None);
        is(Some(5), to);
        settle_restarts(DB, |tx| (tx == 35).then_some(true));
        is(None, to);
        // One made again in its place stays.
        change_explicit(DB, to, 36, 36, None);
        change_explicit(DB, to, 36, 36, Some(made(1)));
        settle_restarts(DB, |tx| (tx == 36).then_some(true));
        is(Some(1), to);
        forget_explicit(DB, to);
    }

    /// A savepoint that rolls back undoes its own restart alone: the block's
    /// earlier one stands, and is still the block's.
    ///
    /// Mutations: one entry for a sequence (the counter from before the block
    /// comes back, and nobody's: its own write then waits for itself).
    #[test]
    fn a_savepoints_restart_leaves_the_blocks() {
        let name = "restart_nested_seq";
        let made = || ExplicitSequence {
            data_type: "bigint".into(),
            increment: 1,
            min: 1,
            max: i64::MAX,
            start: 1,
            cache: 1,
            cycle: false,
            last: AtomicI64::new(40),
            called: true.into(),
            reserved: AtomicI64::new(65),
            log_cnt: AtomicI64::new(0),
            placed: false.into(),
        };
        register_explicit(DB, name, made());
        restart_explicit(DB, name, 31, 31);
        assert_eq!(next_checked(DB, name), Ok(1));
        restart_explicit(DB, name, 32, 31);
        assert_eq!(next_checked(DB, name), Ok(1));
        settle_restarts(DB, |tx| (tx == 32).then_some(false));
        assert_eq!(next_checked(DB, name), Ok(2));
        assert_eq!(changed_by(DB, name), Some(31));
        assert_eq!(changed_in(DB, 31).len(), 1);
        settle_restarts(DB, |tx| (tx == 31).then_some(false));
        assert_eq!(next_checked(DB, name), Ok(41));
        assert_eq!(changed_by(DB, name), None);

        // Dropped and made again in one block, which rolls back; and one it
        // made, which goes.
        note_change(DB, name, 33, 33);
        forget_explicit(DB, name);
        note_change(DB, name, 33, 33);
        register_explicit(DB, name, ExplicitSequence { last: AtomicI64::new(7), ..made() });
        note_change(DB, "restart_made_seq", 33, 33);
        register_explicit(DB, "restart_made_seq", made());
        settle_restarts(DB, |tx| (tx == 33).then_some(false));
        assert_eq!(next_checked(DB, name), Ok(42));
        assert!(explicit(DB, "restart_made_seq").is_none());

        // The same of an implicit counter.
        let name = "restart_nested_implicit_seq";
        seed(DB, name, 40);
        restart(DB, name, 34, 34);
        restart(DB, name, 35, 34);
        settle_restarts(DB, |tx| (tx == 35).then_some(false));
        assert_eq!(next(DB, name), 1);
        assert!(restarted_by(DB, name, 34));
        settle_restarts(DB, |tx| (tx == 34).then_some(false));
        assert_eq!(next(DB, name), 41);
        forget_explicit(DB, "restart_nested_seq");
    }

    /// `RESTART WITH` puts an implicit counter below or above, and a rollback
    /// puts back just what was, with the value still to be given if there was
    /// one; the floor marks stay. A commit leaves it.
    ///
    /// Mutations: `settle_restarts` without `to` (501 for 41), without
    /// `uncalled`, or that keeps what a `setval` of the block set (501);
    /// `restart_at` that forgets the floors.
    #[test]
    fn a_rolled_back_restart_with_puts_the_counter_back() {
        let name = "restart_with_seq";
        seed(DB, name, 40);
        mark_floored(DB, name, "rw");
        for to in [6, 499] {
            let marks = floors(DB, name);
            restart_at(DB, name, to, 0, 41, 41);
            keep_floors(marks);
            assert!(is_uncalled(DB, name) && is_floored(DB, name, "rw"));
            assert_eq!(placed_since(DB, name), Some(0));
            assert_eq!(next(DB, name), to + 1);
            assert!(!is_uncalled(DB, name));
            settle_restarts(DB, |tx| (tx == 41).then_some(false));
            assert_eq!(current(DB, name), Some(40), "after {}", to + 1);
            assert_eq!(changed_by(DB, name), None);
        }
        // A `setval` of the block goes with it, wherever that was.
        for (to, set) in [(499, 10), (6, 500)] {
            restart_at(DB, name, to, 0, 42, 42);
            place(DB, name, set);
            settle_restarts(DB, |tx| (tx == 42).then_some(false));
            assert_eq!(current(DB, name), Some(40), "{to}, then {set}");
        }

        // Two of a block, the second in a savepoint.
        restart_at(DB, name, 99, 0, 43, 43);
        restart_at(DB, name, 1, 0, 44, 43);
        assert_eq!(next(DB, name), 2);
        settle_restarts(DB, |tx| (tx == 44).then_some(false));
        assert!(is_uncalled(DB, name));
        settle_restarts(DB, |tx| (tx == 43).then_some(false));
        assert_eq!(current(DB, name), Some(40));

        restart_at(DB, name, 6, 0, 45, 45);
        settle_restarts(DB, |tx| (tx == 45).then_some(true));
        assert!(is_uncalled(DB, name));
        assert_eq!(next(DB, name), 7);
        forget(DB, &[name.to_string()]);
    }

    /// An id that another leader gave while a restart was open here: the
    /// rollback goes on after it.
    ///
    /// Mutation: `seed` without `raise_before` (41, which is given).
    #[test]
    fn an_id_that_came_during_a_restart_is_not_given_after_its_rollback() {
        let name = "restart_overtaken_seq";
        seed(DB, name, 40);
        for (to, came, after) in [(499, 45, 45), (6, 50, 50), (6, 20, 50)] {
            restart_at(DB, name, to, 0, 46, 46);
            seed(DB, name, came);
            settle_restarts(DB, |tx| (tx == 46).then_some(false));
            assert_eq!(current(DB, name), Some(after));
        }
        forget(DB, &[name.to_string()]);
    }

    /// The rows raise a sequence with a row of its own once in a process, for
    /// one that a crash left behind them, and no more once it was set.
    ///
    /// Mutations: `seed` that leaves every such sequence (4 for 41); that
    /// raises one that was placed (91 for 7).
    #[test]
    fn rows_raise_a_sequence_with_a_row_until_it_is_placed() {
        let name = "raised_by_rows_seq";
        let made = |called: bool, increment: i64| ExplicitSequence {
            data_type: "bigint".into(),
            increment,
            min: -1000,
            max: 1000,
            start: 1,
            cache: 1,
            cycle: false,
            last: AtomicI64::new(3),
            called: called.into(),
            reserved: AtomicI64::new(3),
            log_cnt: AtomicI64::new(0),
            placed: false.into(),
        };
        for (called, seeded, next) in [(true, 40, 41), (false, 40, 41), (true, 2, 4), (false, 2, 3), (false, 3, 4)] {
            register_explicit(DB, name, made(called, 1));
            assert!(!seed(DB, name, seeded));
            assert_eq!(next_checked(DB, name), Ok(next), "{called} {seeded}");
        }
        // An id it never gave, and one that may be of the round before.
        register_explicit(DB, name, made(true, 1));
        seed(DB, name, 5000);
        assert_eq!(next_checked(DB, name), Ok(4));
        register_explicit(DB, name, ExplicitSequence { cycle: true, ..made(true, 1) });
        seed(DB, name, 90);
        assert_eq!(next_checked(DB, name), Ok(4));
        register_explicit(DB, name, made(true, -1));
        seed(DB, name, 40);
        assert_eq!(next_checked(DB, name), Ok(2));
        register_explicit(DB, name, made(true, 1));
        set_value(DB, name, 7, false).unwrap();
        seed(DB, name, 90);
        assert_eq!(next_checked(DB, name), Ok(7));
        forget_explicit(DB, name);
    }

    /// A value past what the row covers is found by the commit that is to
    /// write it ahead, up or down, and not one that is covered, nor by the
    /// commit of a statement that did not take it.
    ///
    /// Mutations: `take` or `set_value` without `note_past`; `taken_past` that
    /// gives everybody's; `forget_past` that keeps what is covered.
    #[test]
    fn a_value_past_the_row_is_found() {
        const DB: u64 = u64::MAX - 95;
        let name = "past_seq";
        let of = |block| taken_past(DB, block).into_iter().map(|(name, s)| (name, s.last.load(Ordering::SeqCst))).collect::<Vec<_>>();
        let past = || of(1);
        let entries = || PAST.get(&DB).map_or(0, |past| past.len());
        for step in [1, -1] {
            register_explicit(DB, name, ExplicitSequence {
                data_type: "bigint".into(),
                increment: step,
                min: -1000,
                max: 1000,
                start: 0,
                cache: 1,
                cycle: false,
                last: AtomicI64::new(0),
                called: true.into(),
                reserved: AtomicI64::new(2 * step),
                log_cnt: AtomicI64::new(0),
                placed: false.into(),
            });
            next_checked(DB, name).unwrap();
            next_checked(DB, name).unwrap();
            assert!(past().is_empty());
            next_checked(DB, name).unwrap();
            assert!(any_past());
            assert_eq!(past(), [(name.to_string(), 3 * step)]);
            forget_past(DB, |_| true);
            assert!(any_past() && entries() == 1, "cleared while there is one");
            explicit(DB, name).unwrap().reserved.store(3 * step, Ordering::SeqCst);
            assert!(past().is_empty());
            forget_past(DB, |_| true);
            assert_eq!(entries(), 0);
            set_value(DB, name, 50 * step, true).unwrap();
            assert!(any_past());
            assert_eq!(past(), [(name.to_string(), 50 * step)]);
            // Another takes its place before that is written.
            change_explicit(DB, name, 51, 51, None);
            assert_eq!(past(), [(name.to_string(), 50 * step)]);
            settle_restarts(DB, |tx| (tx == 51).then_some(false));
            assert_eq!(past(), [(name.to_string(), 50 * step)]);
            // Set back: there is nothing to write of what was past that.
            explicit(DB, name).unwrap().last.store(0, Ordering::SeqCst);
            assert!(past().is_empty());
            explicit(DB, name).unwrap().last.store(50 * step, Ordering::SeqCst);
            explicit(DB, name).unwrap().reserved.store(50 * step, Ordering::SeqCst);
            forget_past(DB, |_| true);
            // Of a statement that is known: that one's alone.
            let scope = session::Scope {
                database: DB,
                values: Default::default(),
                read_only: false,
                computed: Default::default(),
                asker: Some(61),
                asked: None,
            };
            futures::executor::block_on(session::scoped(scope, async { next_checked(DB, name).unwrap() }));
            assert_eq!((of(61).len(), of(62).len()), (1, 0));
            forget_past(DB, |by| by == 61);
            assert_eq!(entries(), 1);
            forget_past(DB, |_| false);
            assert_eq!(entries(), 0, "its statement has ended");
        }
        next_checked(DB, name).unwrap();
        assert_eq!(entries(), 1);
        forget_database(DB);
        assert!(explicit(DB, name).is_none() && entries() == 0);
    }

    /// The row of one round says nothing of the next one's values, up or down,
    /// but for a round that one row covers whole.
    ///
    /// Mutation: `next_explicit` that leaves the reservation (nothing is past).
    #[test]
    fn a_sequence_that_comes_round_is_not_covered_by_its_row() {
        const DB: u64 = u64::MAX - 96;
        for (step, max, covered) in [(1, 100, false), (-1, 100, false), (1, 3, true)] {
            let (first, end) = if step > 0 { (1, max) } else { (max, 1) };
            register_explicit(DB, "c", ExplicitSequence {
                data_type: "bigint".into(),
                increment: step,
                min: 1,
                max,
                start: first,
                cache: 1,
                cycle: true,
                last: AtomicI64::new(end),
                called: true.into(),
                reserved: AtomicI64::new(end),
                log_cnt: AtomicI64::new(0),
                placed: false.into(),
            });
            assert_eq!(next_checked(DB, "c"), Ok(first));
            assert_eq!(taken_past(DB, 1).is_empty(), covered, "{step} {max}");
            forget_database(DB);
        }
    }

    /// A restart follows its counter through a rename, and goes with it at a
    /// drop: a new table's counter is not put where the old one's was.
    ///
    /// Mutations: `rename` or `forget` leaving `RESTARTED` as it is.
    #[test]
    fn a_restart_follows_a_rename_and_goes_with_a_drop() {
        let (from, to) = ("restart_from_seq", "restart_to_seq");
        seed(DB, from, 40);
        restart(DB, from, 11, 11);
        rename(DB, from, to);
        settle_restarts(DB, |tx| (tx == 11).then_some(false));
        assert_eq!(next(DB, to), 41);

        restart(DB, to, 12, 12);
        forget(DB, &[to.to_string()]);
        assert_eq!(next(DB, to), 1);
        settle_restarts(DB, |tx| (tx == 12).then_some(false));
        assert_eq!(next(DB, to), 2);
    }

    /// A sequence with a row of its own only shares the name: what an open
    /// transaction changed of it is undone after the drop as well.
    ///
    /// Mutation: `forget` that takes every change out (the counter stays at 1).
    #[test]
    fn a_table_drop_leaves_the_undo_of_a_sequence_with_a_row() {
        let name = "undo_id_seq";
        let of = |last| ExplicitSequence {
            data_type: "bigint".into(),
            increment: 1,
            min: 1,
            max: i64::MAX,
            start: 1,
            cache: 1,
            cycle: false,
            last: AtomicI64::new(last),
            called: std::sync::atomic::AtomicBool::new(true),
            reserved: AtomicI64::new(last + 32),
            log_cnt: AtomicI64::new(0),
            placed: false.into(),
        };
        register_explicit(DB, name, of(100));
        change_explicit(DB, name, 21, 21, Some(of(1)));
        forget(DB, &[name.to_string()]);
        assert_eq!(changed_by(DB, name), Some(21), "others still wait for it");
        settle_restarts(DB, |tx| (tx == 21).then_some(false));
        assert_eq!(next_checked(DB, name), Ok(101));
        forget_explicit(DB, name);
    }

    /// The values given under another name stay given when the rename rolls
    /// back, through a second rename and a savepoint; what is given after
    /// another change of the sequence is not.
    ///
    /// Mutation: `settle_restarts` without `raise_renamed` (4 and 5 come again).
    #[test]
    fn a_rolled_back_rename_keeps_the_values_given_meanwhile() {
        let names = ["renamed_one", "renamed_two", "renamed_three"];
        let of = |last, called: bool| ExplicitSequence {
            data_type: "bigint".into(),
            increment: 1,
            min: 1,
            max: i64::MAX,
            start: 1,
            cache: 1,
            cycle: false,
            last: AtomicI64::new(last),
            called: called.into(),
            reserved: AtomicI64::new(last + 32),
            log_cnt: AtomicI64::new(0),
            placed: false.into(),
        };
        register_explicit(DB, names[0], of(3, true));
        rename_explicit(DB, names[0], names[1], 61, 61, of(3, true));
        assert_eq!(next_checked(DB, names[1]), Ok(4));
        rename_explicit(DB, names[1], names[2], 62, 61, of(4, true));
        assert_eq!(next_checked(DB, names[2]), Ok(5));
        settle_restarts(DB, |tx| (tx == 62).then_some(false));
        assert!(explicit(DB, names[2]).is_none());
        assert_eq!(next_checked(DB, names[1]), Ok(6));
        change_explicit(DB, names[1], 61, 61, Some(of(100, true)));
        assert_eq!(next_checked(DB, names[1]), Ok(101));
        settle_restarts(DB, |tx| (tx == 61).then_some(false));
        assert!(explicit(DB, names[1]).is_none());
        assert_eq!(next_checked(DB, names[0]), Ok(7));

        // No value was taken yet, and none is.
        register_explicit(DB, names[0], of(1, false));
        rename_explicit(DB, names[0], names[1], 63, 63, of(1, false));
        rename_explicit(DB, names[1], names[2], 63, 63, of(1, false));
        settle_restarts(DB, |tx| (tx == 63).then_some(false));
        assert_eq!(next_checked(DB, names[0]), Ok(1));
        forget_explicit(DB, names[0]);
    }

    /// A worker's task has no owner scope: whose statement it works for goes
    /// with the statement's sequences.
    ///
    /// Mutation: `asking` without `session::asker` (a value is handed out).
    #[tokio::test]
    async fn a_worker_takes_no_value_another_transaction_is_changing() {
        let name = "worker_seq";
        restart(DB, name, 31, 31);
        for (asker, refused) in [(30, true), (31, false)] {
            let scope = session::Scope {
                database: DB,
                values: Default::default(),
                read_only: false,
                computed: Default::default(),
                asker: Some(asker),
                asked: None,
            };
            let worker = session::scoped(scope, async {
                tokio::spawn(session::inherit(async move { next_called(DB, name) })).await.unwrap()
            });
            match worker.await {
                Ok(_) => assert!(!refused),
                Err(e) => assert!(refused && e.starts_with("40001"), "{e}"),
            }
        }
        forget(DB, &[name.to_string()]);
    }

    /// `setval` leaves word for the tables' records; nothing else does.
    #[test]
    fn a_setval_is_counted_until_its_sequence_goes() {
        let name = "placed_seq";
        seed(DB, name, 5);
        assert_eq!(times_placed(&counter_key(DB, name)), 0);
        set_value(DB, name, 3, true).unwrap();
        set_value(DB, name, 2, false).unwrap();
        assert_eq!(times_placed(&counter_key(DB, name)), 2);
        assert_eq!(next(DB, name), 2);
        forget(DB, &[name.to_string()]);
        assert_eq!(times_placed(&counter_key(DB, name)), 0);
    }

    #[test]
    fn seeding_twice_does_not_move_a_live_sequence_backwards() {
        let name = "seed_test_b_seq";
        seed(DB, name, 10);
        assert_eq!(next(DB, name), 11);
        // A second seeding pass — a concurrent insert reaching the same table —
        // must not reset the counter and hand out 11 again.
        seed(DB, name, 10);
        assert_eq!(next(DB, name), 12);
    }

    /// A counter another table seeded from lower rows is raised to the
    /// second table's floor, never lowered by a seed, and a forget or a
    /// rename takes every table's floor mark with the counter.
    ///
    /// Mutation: `seed` without the `fetch_max` (`next` hands out 1).
    #[test]
    fn a_second_tables_floor_raises_a_seeded_counter() {
        let name = "floor_test_seq";
        assert!(seed(DB, name, 0));
        mark_floored(DB, name, "sb");
        assert!(is_floored(DB, name, "sb"));
        assert!(!is_floored(DB, name, "sa"), "one table's floor counted as another's");
        assert!(!seed(DB, name, 5), "a seeded counter was reported as seeded again");
        mark_floored(DB, name, "sa");
        assert_eq!(next(DB, name), 6, "the counter stayed below the second table's floor");
        assert!(!seed(DB, name, 2));
        assert_eq!(next(DB, name), 7, "a lower floor moved the counter back");
        assert!(!is_floored(OTHER_DB, name, "sa"));

        rename(DB, name, "floor_test_renamed_seq");
        assert!(!is_floored(DB, name, "sa"), "a renamed-away counter kept its floor marks");
        assert_eq!(next(DB, "floor_test_renamed_seq"), 8);
        mark_floored(DB, "floor_test_renamed_seq", "sa");
        forget(DB, &["floor_test_renamed_seq".to_string()]);
        assert!(!is_floored(DB, "floor_test_renamed_seq", "sa"), "a forgotten counter kept its floor marks");
    }

    /// A dropped or renamed table's floor marks go, on every sequence, and
    /// only its own: not another table's, not one in another database, not
    /// a table whose name ends in its name.
    ///
    /// Mutation: `forget_table_floors` a no-op.
    #[test]
    fn a_tables_floor_marks_go_with_its_name() {
        let (one, two) = ("ftf_one_seq", "ftf_two_seq");
        for (db, seq, table) in [(DB, one, "a"), (DB, two, "a"), (DB, one, "xa"), (DB, one, "b"), (OTHER_DB, one, "a")] {
            seed(db, seq, 0);
            mark_floored(db, seq, table);
        }
        forget_table_floors(DB, "a");
        assert!(!is_floored(DB, one, "a") && !is_floored(DB, two, "a"), "a mark outlived its table's name");
        assert!(is_floored(DB, one, "xa"), "a table whose name ends in the name lost its mark");
        assert!(is_floored(DB, one, "b"));
        assert!(is_floored(OTHER_DB, one, "a"), "another database's table lost its mark");
    }

    #[test]
    fn a_dropped_table_forgets_its_sequences() {
        let name = sequence_name("droppable", "id");
        seed(DB, &name, 5);
        assert_eq!(next(DB, &name), 6);
        forget(DB, &[name.clone()]);
        assert!(!is_seeded(DB, &name));
    }

    /// The same sequence name in two databases is two sequences.
    ///
    /// Keyed by name alone, a `tenant` table created in a new database started
    /// at 51 because the default database's `tenant` had used 1..50.
    #[test]
    fn two_databases_count_a_same_named_sequence_apart() {
        let name = sequence_name("tenant_apart", "id");
        seed(DB, &name, 50);
        assert_eq!(next(DB, &name), 51);
        assert!(
            !is_seeded(OTHER_DB, &name),
            "one database's seed counted as another's"
        );
        assert_eq!(next(OTHER_DB, &name), 1);
        assert_eq!(next(DB, &name), 52);
        assert_eq!(next(OTHER_DB, &name), 2);
    }

    /// Dropping a table forgets its counters in its own database only, and only
    /// its own: not a same-named table's elsewhere, nor a table whose name it
    /// happens to prefix.
    #[test]
    fn a_drop_forgets_only_the_dropped_table_s_sequences() {
        let mine = sequence_name("dropper", "id");
        let prefixed = sequence_name("dropper_x", "id");
        seed(DB, &mine, 3);
        seed(DB, &prefixed, 7);
        seed(OTHER_DB, &mine, 9);

        forget(DB, &[mine.clone()]);

        assert!(!is_seeded(DB, &mine));
        assert!(
            is_seeded(DB, &prefixed),
            "a prefix-sharing table lost its counter"
        );
        assert!(
            is_seeded(OTHER_DB, &mine),
            "another database lost its counter"
        );
        assert_eq!(next(OTHER_DB, &mine), 10);
    }

    #[test]
    fn a_dropped_database_forgets_all_of_its_sequences() {
        let db = u64::MAX - 2;
        let survivor = u64::MAX - 3;
        let name = sequence_name("gone_with_db", "id");
        seed(db, &name, 4);
        seed(survivor, &name, 4);
        forget_database(db);
        assert!(!is_seeded(db, &name));
        assert!(is_seeded(survivor, &name));
    }

    fn field(name: &str, write_order: u64) -> crate::core::row::schema::SchemaField {
        crate::core::row::schema::SchemaField::new(
            name.to_string(),
            crate::core::db_type::DbType::I64,
            8,
            0,
            write_order,
            false,
        )
    }

    fn default(column: &str, expression: &str) -> crate::core::rql::column_default::ColumnDefault {
        crate::core::rql::column_default::ColumnDefault {
            column: column.to_string(),
            expression: expression.to_string(),
            written: None,
            is_deleted: false,
            identity: None,
        }
    }

    fn nothing_elsewhere() -> std::collections::HashSet<String> {
        std::collections::HashSet::new()
    }

    /// Only the sequences a `SERIAL` created go with the table; one a
    /// `DEFAULT nextval('…')` merely names lives on, as in PostgreSQL.
    #[test]
    fn a_table_owns_only_its_serial_sequences() {
        let fields = vec![field("id", 0), field("other", 1), field("n", 2)];
        let defaults = vec![
            default("id", "nextval('t_id_seq')"),
            default("other", "nextval('shared_seq')"),
            default("n", "0"),
        ];
        let owned = owned_by("t", &fields, &defaults, &nothing_elsewhere());
        assert!(owned.contains(&"t_id_seq".to_string()), "{:?}", owned);
        assert!(!owned.contains(&"shared_seq".to_string()), "{:?}", owned);
    }

    /// A `SERIAL` column altered so that no live default reads its sequence
    /// any more still takes the sequence with its table. Each of these used to
    /// leave the counter behind, so the next `CREATE TABLE t (id SERIAL)`
    /// started above 1.
    #[test]
    fn a_serial_column_altered_away_still_owns_its_sequence() {
        // `DROP COLUMN id`: the field is a tombstone, its default untouched.
        let mut dropped = field("id", 0);
        dropped.is_deleted = true;
        let fields = vec![dropped, field("n", 1)];
        let defaults = vec![default("id", "nextval('t_id_seq')")];
        assert!(
            owned_by("t", &fields, &defaults, &nothing_elsewhere())
                .contains(&"t_id_seq".to_string())
        );

        // `RENAME COLUMN id TO ident`: the default moves to `ident` and,
        // as in PostgreSQL, still names `t_id_seq` — which no column is called
        // any more, so only the `nextval` itself says the sequence is `t`'s.
        let fields = vec![field("ident", 0), field("n", 1)];
        let renamed = vec![default("ident", "nextval('t_id_seq')")];
        assert!(
            owned_by("t", &fields, &renamed, &nothing_elsewhere())
                .contains(&"t_id_seq".to_string())
        );

        // `ALTER COLUMN id DROP DEFAULT`: no default at all.
        let fields = vec![field("id", 0), field("n", 1)];
        assert!(
            owned_by("t", &fields, &[], &nothing_elsewhere()).contains(&"t_id_seq".to_string())
        );
    }

    /// A candidate another table still counts on is not this table's to take:
    /// `t`'s column `x_id` spells `t_x_id_seq`, which is table `t_x`'s.
    #[test]
    fn a_sequence_another_table_names_is_not_owned() {
        let fields = vec![field("id", 0), field("x_id", 1)];
        let defaults = vec![default("id", "nextval('t_id_seq')")];
        let elsewhere = named_by(&[default("id", "nextval('t_x_id_seq')")]).collect();
        let owned = owned_by("t", &fields, &defaults, &elsewhere);
        assert!(owned.contains(&"t_id_seq".to_string()), "{:?}", owned);
        assert!(
            !owned.contains(&"t_x_id_seq".to_string()),
            "dropping t would take t_x's counter: {:?}",
            owned
        );
    }

    /// A renamed table's `SERIAL` default follows it, and its counter moves
    /// with it; a hand-named sequence, or one another table shares, stays.
    #[test]
    fn a_renamed_table_takes_its_serial_sequences_along() {
        let defaults = vec![
            default("id", "nextval('t_id_seq')"),
            default("other", "nextval('shared_seq')"),
            default("k", "nextval('t_k_seq')"),
        ];
        let elsewhere = named_by(&[default("k", "nextval('t_k_seq')")]).collect();
        let moved = follow_rename("t", "u", &defaults, &elsewhere);
        assert_eq!(moved.len(), 1, "{:?}", moved);
        let (rewritten, from, to) = &moved[0];
        assert_eq!(rewritten.column, "id");
        assert_eq!(rewritten.expression, "nextval('u_id_seq')");
        assert_eq!((from.as_str(), to.as_str()), ("t_id_seq", "u_id_seq"));

        // A column renamed before the table: the default is filed under the
        // new column name and still reads the sequence its SERIAL created.
        let renamed = vec![default("ident", "nextval('t_id_seq')")];
        let moved = follow_rename("t", "u", &renamed, &nothing_elsewhere());
        assert_eq!(moved.len(), 1, "{:?}", moved);
        let (rewritten, from, to) = &moved[0];
        assert_eq!(rewritten.column, "ident");
        assert_eq!(rewritten.expression, "nextval('u_id_seq')");
        assert_eq!((from.as_str(), to.as_str()), ("t_id_seq", "u_id_seq"));
        // A sequence that only shares the prefix of a *longer* table name is
        // another table's spelling and stays where it is.
        let foreign = vec![default("k", "nextval('tx_k_seq')")];
        assert!(follow_rename("t", "u", &foreign, &nothing_elsewhere()).is_empty());

        let name = sequence_name("renamed_from", "id");
        let target = sequence_name("renamed_to", "id");
        seed(DB, &name, 7);
        rename(DB, &name, &target);
        assert!(!is_seeded(DB, &name), "the old name kept counting");
        assert_eq!(next(DB, &target), 8);
    }
}

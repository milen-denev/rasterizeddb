//! `BROKER PUBLISH` and `BROKER SEND` inside a transaction block: the message
//! is sent when the block commits, and never when it does not.
//!
//! The statement checks the role's grant and the topic at once, builds the
//! batch, and writes it as a row of [`TABLE`] in the block's own transaction.
//! `ROLLBACK`, `ROLLBACK TO` a savepoint, a failed `COMMIT` and a crash
//! before the commit take the row away with the block's other writes. After
//! the commit the session appends the batch to its topic and answers; a task
//! waits for the append to be as durable as the topic promises and then
//! deletes the row. A block with messages is synced at its commit whatever
//! `synchronous_commit` says: a message must not outlive the rows it is about.
//!
//! A server that stopped between the commit and the delete finds the row
//! when it opens the database again ([`drain`]) and sends it then. The batch
//! carries the row's id as its producer ([`TRANSACTION_PRODUCER`]), so a
//! message that had already reached the log is found there and not sent
//! twice.
//!
//! `COMMIT PREPARED` sends its transaction's messages the same way: its rows
//! belong to no session, so [`drain`] takes them.
//!
//! Each row names the node that wrote it. Under replication the rows reach
//! the peers with the transaction, and only their own node sends them: the
//! message itself travels on the broker's stream. A member of a Raft group
//! sends what it left behind once it leads again ([`follow_leadership`]).
//!
//! `SET broker.publish_in_transaction = 'immediate'` sends at the statement,
//! as every release before 1.2.10 did, whatever becomes of the block.

use std::collections::HashSet;
use std::sync::atomic::{AtomicI64, Ordering};

use rasterizeddb_mq::batch::{Batches, TRANSACTION_PRODUCER};
use rclite::Arc;

use super::{SessionState, privilege_statements, show_parameter};
use crate::core::broker::engine::{Broker, Topic};
use crate::core::broker::partition::Partition;
use crate::core::broker::sql::{Deferred, Target};
use crate::core::database::Database;
use crate::core::rql::declared_partitions as dp;

pub(crate) const TABLE: &str = "__rdb_broker_outbox";
const TABLE_DDL: &str = "CREATE TABLE __rdb_broker_outbox (id BIGINT PRIMARY KEY, node TEXT NOT NULL, kind INTEGER NOT NULL, \
                         target TEXT NOT NULL, routing_key TEXT NOT NULL, part BIGINT NOT NULL, batch TEXT NOT NULL)";
/// The parameter that chooses when a block's messages go.
pub(crate) const PARAMETER: &str = "broker.publish_in_transaction";

/// How far before a row's own time its message is looked for: a clock may
/// have been set back between the two.
const CLOCK_SLACK_US: i64 = 5 * 60 * 1_000_000;

/// The rows a session or a [`drain`] of this process is answerable for, by
/// `(database, id)`. No one else sends them.
static HELD: parking_lot::Mutex<Option<HashSet<(u64, i64)>>> = parking_lot::Mutex::new(None);

/// The rows this process tried to send and has not deleted: their messages
/// may be in the log.
static TRIED: parking_lot::Mutex<Option<HashSet<(u64, i64)>>> = parking_lot::Mutex::new(None);

fn tried<R>(f: impl FnOnce(&mut HashSet<(u64, i64)>) -> R) -> R {
    f(TRIED.lock().get_or_insert_with(HashSet::new))
}

fn held<R>(f: impl FnOnce(&mut HashSet<(u64, i64)>) -> R) -> R {
    f(HELD.lock().get_or_insert_with(HashSet::new))
}

/// The outbox rows one block wrote, let go when it is dropped.
#[derive(Default)]
pub(crate) struct Outbox {
    rows: Vec<(u64, i64)>,
}

impl Outbox {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Takes `id` unless another holds it.
    fn take(&mut self, database: u64, id: i64) -> bool {
        let new = held(|h| h.insert((database, id)));
        if new {
            self.rows.push((database, id));
        }
        new
    }
}

impl Drop for Outbox {
    fn drop(&mut self) {
        if !self.rows.is_empty() {
            held(|h| self.rows.iter().for_each(|r| {
                h.remove(r);
            }));
        }
    }
}

/// Rows with an id from before this process's first may have been sent by an
/// earlier one.
static FIRST_ID: AtomicI64 = AtomicI64::new(0);
static LAST_ID: AtomicI64 = AtomicI64::new(0);

/// A new row id: the time in microseconds, then eight bits of the node, so
/// two nodes' ids differ. Ids only grow, which is the order a block's
/// messages are sent in.
fn next_id(node: &str) -> i64 {
    let salt = (crc32fast::hash(node.as_bytes()) & 0xff) as i64;
    let now = crate::core::broker::now_us() << 8;
    let mut last = LAST_ID.load(Ordering::Relaxed);
    loop {
        let id = now.max((last & !0xff) + 0x100) | salt;
        match LAST_ID.compare_exchange_weak(last, id, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => {
                let _ = FIRST_ID.compare_exchange(0, id, Ordering::Relaxed, Ordering::Relaxed);
                return id;
            }
            Err(now_last) => last = now_last,
        }
    }
}

fn time_of(id: i64) -> i64 {
    id >> 8
}

/// The name this database's rows are written under.
fn node(database: &Database) -> String {
    #[cfg(feature = "sharding_raft")]
    if let Some((_, member)) = crate::core::shard::raft_apply::group() {
        return format!("raft:{member}");
    }
    if database.replication.is_active() { database.replication.config().node_id.to_string() } else { String::new() }
}

/// The names whose rows this process sends: its own, and, alone, those it
/// wrote while it had another: none, or the number replication gave it.
fn names(database: &Database) -> Vec<String> {
    let own = node(database);
    if !own.is_empty() {
        return vec![own];
    }
    match database.replication.config().node_id {
        0 => vec![own],
        id => vec![own, id.to_string()],
    }
}

fn immediate(state: &SessionState) -> bool {
    show_parameter(state, PARAMETER).is_some_and(|v| v.trim().eq_ignore_ascii_case("immediate"))
}

/// Runs `sql` if it is a publish that has to wait for the session's block.
/// `None`: it is not one, and runs as any `BROKER` statement does.
pub(super) async fn statement(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> Option<Vec<u8>> {
    let block = state.transaction.as_ref()?;
    if !crate::core::broker::sql::is_publish(sql) {
        return None;
    }
    if block.read_only {
        return Some(crate::core::introspect::failure("cannot execute BROKER PUBLISH in a read-only transaction"));
    }
    if immediate(state) {
        return None;
    }
    Some(match publish(database, state, sql).await {
        Ok(placed) => crate::core::broker::sql::placed_later(&placed),
        Err(e) => crate::core::introspect::failure(&e),
    })
}

/// Writes the publish `sql` into the session's block. Returns the topics it
/// goes to when the block commits.
pub(super) async fn publish(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> Result<Vec<String>, String> {
    let mut access = privilege_statements::broker_access(database, state).await?;
    let node = node(database);
    let id = next_id(&node);
    let deferred = crate::core::broker::sql::defer(sql, &database.broker, &mut access, TRANSACTION_PRODUCER | id as u64)?;
    if !database.has_table(TABLE) {
        // A statement of its own: an empty table outliving a rolled-back
        // block holds nothing. Two sessions may both find it missing.
        if let Err(e) = dp::run(database, TABLE_DDL, None).await
            && !database.has_table(TABLE)
        {
            return Err(e);
        }
    }
    let tx = state.current_tx();
    let Some(block) = state.transaction.as_mut() else {
        return Err("no transaction block to publish the message with".to_string());
    };
    let (kind, target, key, part) = match &deferred.target {
        Target::Topic { name, partition } => (0, name.as_str(), "", *partition as i64),
        Target::Exchange { name, key } => (1, name.as_str(), key.as_str(), 0),
    };
    // The savepoint's own transaction, so a ROLLBACK TO takes the row.
    let sql = format!(
        "INSERT INTO {TABLE} (id, node, kind, target, routing_key, part, batch) VALUES ({id}, {}, {kind}, {}, {}, {part}, '{}')",
        crate::auth::quote(&node),
        crate::auth::quote(target),
        crate::auth::quote(key),
        crate::core::broker::sql::to_hex(&deferred.batch),
    );
    // Held before it is written, so no drain takes it between the commit and
    // this session's own send.
    block.outbox.take(database.id, id);
    dp::run(database, &sql, tx).await?;
    Ok(deferred.topics)
}

/// Sends the messages of a block that has committed, and returns once they
/// are in their topics; that they are durable there, and the rows' deletion,
/// is not waited for: until both, the row is what keeps the message. The
/// commit stands whatever happens here: a message that cannot be sent now
/// stays in the outbox for the next [`drain`].
pub(super) async fn sent_after_commit(database: &Arc<Database>, outbox: Outbox) {
    if outbox.is_empty() {
        return;
    }
    let database = database.clone();
    let (appended, in_topics) = tokio::sync::oneshot::channel::<()>();
    // A task of its own: a client that goes away does not stop it half way.
    tokio::spawn(async move {
        let mut sent = Vec::new();
        for some in outbox.rows.chunks(500) {
            let ids: Vec<String> = some.iter().map(|(_, id)| id.to_string()).collect();
            // A row a ROLLBACK TO took is not found.
            let rows = read(&database, &format!("id IN ({})", ids.join(", "))).await;
            sent.extend(append(&database, rows));
        }
        let _ = appended.send(());
        settle(&database, sent).await;
        // Nothing else may send them until their rows are gone.
        drop(outbox);
    });
    if in_topics.await.is_err() {
        log::error!("broker: sending a committed block's messages did not finish");
    }
}

struct Pending {
    id: i64,
    deferred: Deferred,
}

async fn read(database: &Arc<Database>, filter: &str) -> Vec<Pending> {
    let sql = format!("SELECT id::text, kind::text, target, routing_key, part::text, batch FROM {TABLE} WHERE {filter} ORDER BY id");
    let rows = match dp::rows(database, &sql, None).await {
        Ok(rows) => rows,
        Err(e) => {
            log::error!("broker: the outbox of \"{}\" could not be read, its messages wait: {e}", database.name);
            return Vec::new();
        }
    };
    let mut out: Vec<Pending> = rows
        .into_iter()
        .filter_map(|r| {
            let [id, kind, target, key, part, batch] = <[String; 6]>::try_from(r).ok()?;
            let target = if kind == "1" {
                Target::Exchange { name: target, key }
            } else {
                Target::Topic { name: target, partition: part.parse().ok()? }
            };
            Some(Pending { id: id.parse().ok()?, deferred: Deferred { target, batch: crate::core::broker::sql::from_hex(&batch)?, topics: Vec::new() } })
        })
        .collect();
    out.sort_by_key(|p| p.id);
    out
}

/// Appends each message to its topics. What comes back is each row whose
/// message is in all of them, and how far each log must be durable for it.
fn append(database: &Arc<Database>, rows: Vec<Pending>) -> Vec<(i64, Placed)> {
    if rows.is_empty() {
        return Vec::new();
    }
    let broker = match database.broker.get() {
        Ok(broker) => broker,
        Err(e) => {
            log::error!("broker: could not open it, {} message(s) of \"{}\" wait in the outbox: {e}", rows.len(), database.name);
            return Vec::new();
        }
    };
    let first = FIRST_ID.load(Ordering::Relaxed);
    let mut sent = Vec::with_capacity(rows.len());
    for row in rows {
        let id = row.id;
        // Another process may have sent it, or this one: in part (an
        // exchange with several queues), or to a log that then could not be
        // synced, or without deleting the row.
        let again = !tried(|t| t.insert((database.id, id)));
        match place(&broker, row, again || first == 0 || id < first) {
            Ok(at) => sent.push((id, at)),
            Err(e) => log::error!("broker: a committed message waits in the outbox of \"{}\": {e}", database.name),
        }
    }
    sent
}

/// Waits for what [`append`] placed to be durable, and deletes its rows. One
/// that a log could not make durable stays: the next [`drain`] looks for the
/// message and sends it if the log has lost it.
async fn settle(database: &Arc<Database>, sent: Vec<(i64, Placed)>) {
    let mut upto: Placed = Vec::new();
    for (partition, next) in sent.iter().flat_map(|(_, at)| at) {
        match upto.iter_mut().find(|(p, _)| std::sync::Arc::ptr_eq(p, partition)) {
            Some((_, upto)) => *upto = (*next).max(*upto),
            None => upto.push((partition.clone(), *next)),
        }
    }
    let mut failed: Vec<std::sync::Arc<Partition>> = Vec::new();
    for (partition, upto) in upto {
        if !partition.wait_durable(upto).await {
            failed.push(partition);
        }
    }
    let done: Vec<i64> = sent
        .into_iter()
        .filter(|(_, at)| !at.iter().any(|(p, _)| failed.iter().any(|f| std::sync::Arc::ptr_eq(p, f))))
        .map(|(id, _)| id)
        .collect();
    for some in done.chunks(500) {
        let ids: Vec<String> = some.iter().map(i64::to_string).collect();
        match dp::run(database, &format!("DELETE FROM {TABLE} WHERE id IN ({})", ids.join(", ")), None).await {
            Ok(_) => tried(|t| some.iter().for_each(|id| {
                t.remove(&(database.id, *id));
            })),
            Err(e) => log::warn!("broker: sent messages stay in the outbox of \"{}\" until the next start: {e}", database.name),
        }
    }
}

type Placed = Vec<(std::sync::Arc<Partition>, u64)>;

fn place(broker: &Broker, row: Pending, may_be_sent: bool) -> Result<Placed, String> {
    let Deferred { target, mut batch, .. } = row.deferred;
    let topics: Vec<(std::sync::Arc<Topic>, u32)> = match &target {
        Target::Topic { name, partition } => match broker.topic(name) {
            Some(topic) => vec![(topic, *partition)],
            None => {
                log::warn!("broker: a committed message was dropped: topic \"{name}\" was deleted before it was sent");
                Vec::new()
            }
        },
        Target::Exchange { name, key } => match broker.route(name, key, &batch) {
            Ok(topics) => topics
                .into_iter()
                .filter_map(|t| broker.topic_by_id(t))
                .map(|t| (t, rasterizeddb_mq::wire::BY_KEY))
                .collect(),
            Err(e) => {
                log::warn!("broker: a committed message was dropped: {e}");
                Vec::new()
            }
        },
    };
    let mut out = Vec::with_capacity(topics.len());
    for (topic, partition) in topics {
        if may_be_sent && let Some(found) = already_in(&topic, row.id)? {
            out.push(found);
            continue;
        }
        let (partition, appended) = broker.produce(&topic, partition, &mut batch, false).map_err(|e| e.to_string())?;
        out.push((partition, appended.next_offset));
    }
    Ok(out)
}

/// Whether the topic's log holds the message of outbox row `id` already.
fn already_in(topic: &Topic, id: i64) -> Result<Option<(std::sync::Arc<Partition>, u64)>, String> {
    let producer = TRANSACTION_PRODUCER | id as u64;
    let from = time_of(id) - CLOCK_SLACK_US;
    for p in 0..topic.partition_count() {
        let partition = topic.partition(p).map_err(|e| e.to_string())?;
        // No record that late: it is not in this partition.
        let Some((mut at, _)) = partition.offset_for_time(from).map_err(|e| e.to_string())? else {
            continue;
        };
        loop {
            let read = partition.read(at, 1 << 20).map_err(|e| e.to_string())?;
            if read.bytes.is_empty() {
                break;
            }
            for batch in Batches::trusted(&read.bytes).flatten() {
                if batch.producer_id() == producer {
                    return Ok(Some((partition.clone(), batch.next_offset())));
                }
                at = batch.next_offset();
            }
        }
    }
    Ok(None)
}

/// Sends the messages no session is answerable for: those a stopped server
/// left behind, and those of a transaction just committed with `COMMIT
/// PREPARED`.
pub async fn drain(database: &Arc<Database>) {
    if !database.has_table(TABLE) {
        return;
    }
    // A member that does not lead the Raft group writes nothing, a row's
    // deletion included.
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::raft_apply::group().is_some() && crate::core::shard::raft_apply::serving().is_err() {
        return;
    }
    // Set before the read, so a row this process wrote is never taken for
    // an earlier one's.
    if FIRST_ID.load(Ordering::Relaxed) == 0 {
        next_id(&node(database));
    }
    let names = names(database).iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ");
    let mut mine = Outbox::default();
    let mut rows = read(database, &format!("node IN ({names})")).await;
    rows.retain(|r| mine.take(database.id, r.id));
    if rows.is_empty() {
        return;
    }
    // Read again now that they are held: one whose session finished between
    // the two is gone.
    let ids: Vec<String> = rows.iter().map(|r| r.id.to_string()).collect();
    let rows = read(database, &format!("id IN ({})", ids.join(", "))).await;
    settle(database, append(database, rows)).await;
    drop(mine);
}

/// [`drain`] as the server starts, saying what it finds: messages an earlier
/// process left, and those that are another node's to send.
pub async fn drain_at_start(database: &Arc<Database>) {
    if !database.has_table(TABLE) {
        return;
    }
    let names = names(database);
    match dp::rows(database, &format!("SELECT node, count(*)::text FROM {TABLE} GROUP BY node"), None).await {
        Ok(rows) => {
            for r in rows {
                let [node, count] = r.as_slice() else { continue };
                if names.contains(node) {
                    log::info!("broker: {count} committed message(s) of \"{}\" were not sent before the last stop; sending them", database.name);
                } else {
                    log::warn!(
                        "broker: {count} committed message(s) in {TABLE} of \"{}\" are for node '{node}' to send, and wait for it",
                        database.name
                    );
                }
            }
        }
        Err(e) => log::warn!("broker: the outbox of \"{}\" could not be counted: {e}", database.name),
    }
    drain(database).await;
}

/// Drains the databases `all` gives each time this member of a Raft group
/// begins to lead it. Returns at once without a group.
#[cfg(feature = "sharding_raft")]
pub async fn follow_leadership(all: impl Fn() -> Vec<Arc<Database>>) {
    use crate::core::shard::raft_apply;
    if raft_apply::group().is_none() {
        return;
    }
    let mut led = false;
    loop {
        let leads = raft_apply::serving().is_ok();
        if leads && !led {
            for database in all() {
                drain(&database).await;
            }
        }
        led = leads;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::correlated_subquery_tests::pg_rows;
    use super::super::owner_tests::{ok, send as run, session};
    use super::*;

    async fn on_disk(dir: &std::path::Path, name: &str) -> Arc<Database> {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(512);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
        Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
    }

    fn values(rows: Vec<Vec<Option<String>>>) -> String {
        rows.into_iter().map(|r| r[0].clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(",")
    }

    async fn sent(db: &Arc<Database>, s: &mut super::super::owner_tests::Session, topic: &str) -> String {
        values(pg_rows(db, s, &format!("SELECT value FROM broker_read('{topic}') ORDER BY partition, \"offset\"")).await)
    }

    /// Rows are deleted in the background, once the messages are durable.
    async fn emptied(db: &Arc<Database>) {
        for _ in 0..200 {
            if dp::rows(db, &format!("SELECT id::text FROM {TABLE}"), None).await.unwrap().is_empty() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("the outbox still has rows");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_message_goes_with_its_block() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path(), "outbox_block").await;
        let (mut s, mut other) = (session(&db), session(&db));
        ok(&db, &mut s, "CREATE TABLE o (id int primary key)").await;
        ok(&db, &mut s, "BROKER CREATE TOPIC orders").await;
        ok(&db, &mut s, "BROKER CREATE EXCHANGE ev TYPE fanout").await;
        ok(&db, &mut s, "BROKER CREATE QUEUE mail").await;
        ok(&db, &mut s, "BROKER BIND ev TO mail").await;

        // Outside a block: at once, with its offset.
        assert_eq!(pg_rows(&db, &mut s, "BROKER PUBLISH orders 'now'").await[0][2].as_deref(), Some("0"));

        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "INSERT INTO o VALUES (1)").await;
        let placed = pg_rows(&db, &mut s, "BROKER PUBLISH orders 'one' KEY 'k'").await;
        assert_eq!(placed, [vec![Some("orders".to_string()), None, None]]);
        ok(&db, &mut s, "SAVEPOINT a").await;
        ok(&db, &mut s, "BROKER PUBLISH orders 'undone'").await;
        ok(&db, &mut s, "ROLLBACK TO a").await;
        ok(&db, &mut s, "BROKER PUBLISH orders 'it''s two'").await;
        ok(&db, &mut s, "BROKER SEND ev 'x' 'mailed'").await;
        assert_eq!(sent(&db, &mut other, "orders").await, "now", "nothing is sent before the commit");
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(sent(&db, &mut other, "orders").await, "now,one,it's two");
        assert_eq!(sent(&db, &mut other, "mail").await, "mailed");
        emptied(&db).await;

        // A block that does not commit sends nothing.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "BROKER PUBLISH orders 'rolled back'").await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "BROKER PUBLISH orders 'failed'").await;
        run(&db, &mut s, "INSERT INTO o VALUES (1)").await.expect_err("a duplicate key");
        ok(&db, &mut s, "COMMIT").await;
        // A topic that does not exist is said at once, and fails the block.
        ok(&db, &mut s, "BEGIN").await;
        run(&db, &mut s, "BROKER PUBLISH nowhere 'x'").await.expect_err("no such topic");
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, "BEGIN READ ONLY").await;
        run(&db, &mut s, "BROKER PUBLISH orders 'x'").await.expect_err("a read-only block");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(sent(&db, &mut other, "orders").await, "now,one,it's two");

        // The switch: at the statement, whatever the block does.
        ok(&db, &mut s, "SET broker.publish_in_transaction = 'immediate'").await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "BROKER PUBLISH orders 'early'").await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(sent(&db, &mut other, "orders").await, "now,one,it's two,early");
        assert!(held(|h| !h.iter().any(|(d, _)| *d == db.id)), "nothing is held after the blocks");
        drop((s, other));
        db.broker.shutdown();
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }

    /// What a server that stopped between the commit and the delete leaves:
    /// a row whose message was not sent, and one whose message was.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_left_behind_is_sent_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path(), "outbox_left").await;
        let mut s = session(&db);
        ok(&db, &mut s, "BROKER CREATE TOPIC t PARTITIONS 3").await;
        // Makes the outbox, and this process's first id.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "BROKER PUBLISH t 'first' PARTITION 0").await;
        ok(&db, &mut s, "COMMIT").await;
        emptied(&db).await;
        let id = FIRST_ID.load(Ordering::Relaxed) - (1_000_000 << 8);
        let mut access = crate::core::broker::acl::Access::unrestricted("");
        let left = crate::core::broker::sql::defer("BROKER PUBLISH t 'left' KEY 'k'", &db.broker, &mut access, TRANSACTION_PRODUCER | id as u64).unwrap();
        let row = format!(
            "INSERT INTO {TABLE} (id, node, kind, target, routing_key, part, batch) VALUES ({id}, '', 0, 't', '', {}, '{}')",
            rasterizeddb_mq::wire::BY_KEY,
            crate::core::broker::sql::to_hex(&left.batch)
        );
        for round in 0..2 {
            dp::run(&db, &row, None).await.unwrap();
            drain(&db).await;
            emptied(&db).await;
            let got = values(pg_rows(&db, &mut s, "SELECT value FROM broker_read('t') WHERE key = 'k'").await);
            assert_eq!(got, "left", "round {round}");
        }
        // Tried by this process and not deleted: looked for, not sent twice.
        let again = next_id("");
        let batch = crate::core::broker::sql::defer("BROKER PUBLISH t 'again' KEY 'g'", &db.broker, &mut access, TRANSACTION_PRODUCER | again as u64).unwrap();
        let kept = row.replace(&id.to_string(), &again.to_string()).replace(&crate::core::broker::sql::to_hex(&left.batch), &crate::core::broker::sql::to_hex(&batch.batch));
        dp::run(&db, &kept, None).await.unwrap();
        assert_eq!(append(&db, read(&db, &format!("id = {again}")).await).len(), 1);
        drain(&db).await;
        emptied(&db).await;
        assert_eq!(values(pg_rows(&db, &mut s, "SELECT value FROM broker_read('t') WHERE key = 'g'").await), "again");
        // Another node's row is that node's to send.
        dp::run(&db, &row.replace(", '', 0,", ", '77', 0,").replace(&id.to_string(), &(id - 256).to_string()), None).await.unwrap();
        drain(&db).await;
        assert_eq!(dp::rows(&db, &format!("SELECT node FROM {TABLE}"), None).await.unwrap(), [["77"]]);
        // Its topic gone, a message has nowhere to go: dropped, not kept for ever.
        dp::run(&db, &row.replace("'t'", "'gone'"), None).await.unwrap();
        drain(&db).await;
        assert_eq!(dp::rows(&db, &format!("SELECT node FROM {TABLE}"), None).await.unwrap(), [["77"]]);
        drop(s);
        db.broker.shutdown();
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }

    #[cfg(feature = "sharding_2pc")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_prepared_block_sends_at_its_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path(), "outbox_prepared").await;
        let mut s = session(&db);
        ok(&db, &mut s, "BROKER CREATE TOPIC t").await;
        for (gid, outcome) in [("a", "COMMIT"), ("b", "ROLLBACK")] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("BROKER PUBLISH t '{gid}'")).await;
            ok(&db, &mut s, &format!("PREPARE TRANSACTION '{gid}'")).await;
            assert_eq!(sent(&db, &mut s, "t").await, if gid == "a" { "" } else { "a" });
            ok(&db, &mut s, &format!("{outcome} PREPARED '{gid}'")).await;
        }
        assert_eq!(sent(&db, &mut s, "t").await, "a");
        emptied(&db).await;
        drop(s);
        db.broker.shutdown();
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }

    /// Breaks when the messages go before the transaction's own record is let
    /// go: the deletion of their rows then waits for a peer that is sent
    /// neither, for all of `ack_timeout`.
    #[cfg(feature = "sharding_2pc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_prepared_blocks_messages_do_not_hold_up_its_peers() {
        use crate::replication::test_support::listener;
        use crate::replication::{PeerConfig, ReplicationConfig, SyncMode};
        use std::time::{Duration, Instant};

        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (one, two) = (on_disk(dirs[0].path(), "outbox_peers").await, on_disk(dirs[1].path(), "outbox_peers").await);
        let ((socket_one, port_one), (socket_two, port_two)) = (listener(), listener());
        for (db, node_id, socket, port, peer, sync_mode) in [
            (&one, 1, socket_one, port_one, port_two, SyncMode::Quorum(1)),
            (&two, 2, socket_two, port_two, port_one, SyncMode::Async),
        ] {
            let config = ReplicationConfig {
                node_id,
                listen_port: port,
                listen_addr: "127.0.0.1".to_string(),
                sync_mode,
                strict: true,
                ack_timeout: Duration::from_secs(10),
                reconnect_base: Duration::from_millis(25),
                peers: vec![PeerConfig::new("other", format!("127.0.0.1:{peer}"))],
                ..Default::default()
            };
            db.replication.set_config(config).unwrap();
            db.replication.serve_on(socket);
            Database::start_replication(db.clone()).unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(20);
        while one.replication.admit_write().is_err() {
            assert!(Instant::now() < deadline, "the peer never streamed");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let mut s = session(&one);
        for sql in [
            "CREATE TABLE o (id int primary key)",
            "BROKER CREATE TOPIC t",
            "BEGIN",
            "INSERT INTO o VALUES (1)",
            "BROKER PUBLISH t 'a'",
            "PREPARE TRANSACTION 'g'",
            "COMMIT PREPARED 'g'",
        ] {
            ok(&one, &mut s, sql).await;
        }
        assert_eq!(one.replication.stats().ack_timeouts.load(Ordering::Relaxed), 0, "nothing waited in vain");
        assert_eq!(sent(&one, &mut s, "t").await, "a");
        emptied(&one).await;
        // Acknowledged there, the row's deletion included.
        assert_eq!(dp::rows(&two, "SELECT id::text FROM o", None).await.unwrap(), [["1"]]);
        emptied(&two).await;
        drop(s);
        for db in [&one, &two] {
            db.replication.peers().iter().for_each(|peer| peer.stop());
            db.replication.set_active(false);
            db.broker.shutdown();
        }
        drop((one, two));
        for dir in &dirs {
            crate::core::wal::remove_for(&dir.path().to_string_lossy());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_topic_is_read_with_select() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        ok(&db, &mut s, "BROKER CREATE TOPIC logs PARTITIONS 2 DURABILITY memory").await;
        ok(&db, &mut s, "BROKER PUBLISH logs '{\"n\": 1}' KEY 'a' PARTITION 0 HEADER 'h' 'v''s'").await;
        ok(&db, &mut s, "BROKER PUBLISH logs '{\"n\": 2}' PARTITION 0").await;
        ok(&db, &mut s, "BROKER PUBLISH logs '{\"n\": 5}' KEY 'b' PARTITION 1").await;
        ok(&db, &mut s, "CREATE TABLE names (k text, name text)").await;
        ok(&db, &mut s, "INSERT INTO names VALUES ('a', 'Ann'), ('b', 'Bob')").await;
        let show = |rows: Vec<Vec<Option<String>>>| {
            rows.into_iter()
                .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
                .collect::<Vec<_>>()
        };
        for (q, want) in [
            ("SELECT partition, \"offset\", key, headers ->> 'h' FROM broker_read('logs') ORDER BY 1, 2", vec!["0|0|a|v's", "0|1|NULL|NULL", "1|0|b|NULL"]),
            ("SELECT sum((value::jsonb ->> 'n')::int) FROM broker_read('logs')", vec!["8"]),
            ("SELECT n.name FROM broker_read('logs') m JOIN names n ON n.k = m.key ORDER BY 1", vec!["Ann", "Bob"]),
            ("SELECT count(*) FROM broker_read('logs', 0, 1)", vec!["1"]),
            ("SELECT count(*) FROM broker_read('logs', max_rows => 2)", vec!["2"]),
            ("SELECT count(*) FROM broker_read('logs', partition => 1)", vec!["1"]),
            ("SELECT value FROM broker_read_binary('logs', 0, 1)", vec!["\\x7b226e223a20327d"]),
            ("SELECT count(*) FROM broker_read('logs') WHERE time > now() - interval '1 hour'", vec!["3"]),
        ] {
            assert_eq!(show(pg_rows(&db, &mut s, q).await), want, "{q}");
        }
        for (q, what) in [
            ("SELECT * FROM broker_read('nothing')", "does not exist"),
            ("SELECT * FROM broker_read(names.k)", "constant"),
            ("SELECT * FROM broker_read('logs', 9)", ""),
            ("CREATE VIEW v AS SELECT * FROM broker_read('logs')", "0A000"),
        ] {
            let e = run(&db, &mut s, q).await.expect_err(q);
            assert!(e.contains(what), "{q}: {e}");
        }
        // Only a role that may consume the topic.
        ok(&db, &mut s, "CREATE ROLE reader LOGIN").await;
        ok(&db, &mut s, "SET ROLE reader").await;
        let e = run(&db, &mut s, "SELECT * FROM broker_read('logs')").await.expect_err("no grant");
        assert!(e.contains("42501"), "{e}");
        ok(&db, &mut s, "BEGIN").await;
        let e = run(&db, &mut s, "BROKER PUBLISH logs 'x'").await.expect_err("no grant");
        assert!(e.contains("permission denied"), "{e}");
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, "RESET ROLE").await;
        ok(&db, &mut s, "GRANT CONSUME ON TOPIC logs TO reader").await;
        ok(&db, &mut s, "SET ROLE reader").await;
        assert_eq!(show(pg_rows(&db, &mut s, "SELECT count(*) FROM broker_read('logs')").await), ["3"]);
        ok(&db, &mut s, "RESET ROLE").await;

        // Wherever a query stands; the text is run as it was written.
        for q in [
            "CREATE TABLE c1 AS SELECT value FROM broker_read('logs')",
            "CREATE TEMP TABLE c2 AS SELECT value FROM broker_read('logs')",
            "CREATE UNLOGGED TABLE c3 AS SELECT value FROM broker_read('logs')",
            "INSERT INTO names SELECT 'z', value FROM broker_read('logs', 1)",
        ] {
            ok(&db, &mut s, q).await;
        }
        for t in ["c1", "c2", "c3"] {
            assert_eq!(show(pg_rows(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await), ["3"], "{t}");
        }
        run(&db, &mut s, "EXPLAIN SELECT value FROM broker_read('logs')").await.expect("explained");
        ok(&db, &mut s, "BROKER CREATE TOPIC app::events").await;
        ok(&db, &mut s, "BROKER PUBLISH app::events 'e'").await;
        assert_eq!(show(pg_rows(&db, &mut s, "SELECT value FROM broker_read('app::events'::text)").await), ["e"]);

        // A function's body reads only what its caller's own statement may.
        ok(&db, &mut s, "CREATE FUNCTION peek() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM broker_read('logs') $$").await;
        ok(&db, &mut s, "CREATE ROLE stranger LOGIN").await;
        ok(&db, &mut s, "SET ROLE stranger").await;
        run(&db, &mut s, "SELECT peek()").await.expect_err("no grant");
    }
}
